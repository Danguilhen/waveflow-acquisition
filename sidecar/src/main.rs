use anyhow::{Context, Result};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{Html, Json},
    routing::{get, post},
    Router,
};
use clap::Parser;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// The listen address for the sidecar's HTTP API and ask UI.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Config {
    /// Address to bind the HTTP server to.
    listen: String,
    /// rqbit HTTP API base URL (default http://127.0.0.1:7778).
    rqbit_url: String,
    /// Directory for downloads and session state.
    data_dir: std::path::PathBuf,
}

#[derive(Debug, Clone)]
struct AppState {
    config: Config,
    /// Last search results, keyed by query. In-memory only for now.
    searches: Arc<RwLock<HashMap<String, Vec<TorrentResult>>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TorrentResult {
    indexer: String,
    title: String,
    url: String,
    size: Option<String>,
    seeds: Option<u64>,
    peers: Option<u64>,
    magnet: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SearchParams {
    q: String,
}

#[derive(Debug, Deserialize)]
struct AcquireParams {
    magnet: String,
}

/// The ask UI: a single-page search and acquire interface.
const ASK_UI: &str = include_str!("ask_ui.html");

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(
            std::env::var("WAVEFLOW_ACQ_LOG")
                .unwrap_or_else(|_| "waveflow_acquisition=info,tower_http=info".into()),
        ))
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cli = Cli::parse();
    let config = Config {
        listen: cli.listen.clone(),
        rqbit_url: cli.rqbit_url.clone(),
        data_dir: cli.data_dir.clone(),
    };

    let state = AppState {
        config: config.clone(),
        searches: Arc::new(RwLock::new(HashMap::new())),
    };

    let app = Router::new()
        .route("/", get(ask_ui))
        .route("/search", get(search))
        .route("/acquire", post(acquire))
        .route("/torrents", get(list_torrents))
        .with_state(Arc::new(state));

    let addr: SocketAddr = config.listen.parse().with_context(|| {
        format!("invalid listen address: {}", config.listen)
    })?;

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind to {addr}"))?;

    info!("WaveFlow acquisition sidecar listening on {}", addr);
    info!("rqbit API: {}", config.rqbit_url);
    info!("data dir: {}", config.data_dir.display());

    axum::serve(listener, app.into_make_service())
        .await
        .context("failed to start HTTP server")?;

    Ok(())
}

#[derive(Debug, Clone, Parser)]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:7779", env = "WAVEFLOW_ACQ_LISTEN")]
    listen: String,

    #[arg(long, default_value = "http://127.0.0.1:7778", env = "WAVEFLOW_ACQ_RQBIT_URL")]
    rqbit_url: String,

    #[arg(long, default_value = "/data/waveflow-acquisition", env = "WAVEFLOW_ACQ_DATA_DIR")]
    data_dir: std::path::PathBuf,
}

/// GET / — the local ask UI.
async fn ask_ui() -> Html<&'static str> {
    Html(ASK_UI)
}

/// GET /search?q= — search indexers for a query.
async fn search(
    State(state): State<Arc<AppState>>,
    Query(params): Query<SearchParams>,
) -> Json<Vec<TorrentResult>> {
    let q = params.q.trim().to_string();
    if q.is_empty() {
        return Json(Vec::new());
    }

    // Check the in-memory cache first.
    {
        let cache = state.searches.read().await;
        if let Some(results) = cache.get(&q) {
            return Json(results.clone());
        }
    }

    // Search indexers directly. For now this is a best-effort scrape of a few
    // public indexers; Cardigann/Jackett integration comes next.
    let results = match search_indexers(&q).await {
        Ok(results) => results,
        Err(err) => {
            warn!("search failed for {q:?}: {err}");
            Vec::new()
        }
    };

    state.searches.write().await.insert(q.clone(), results.clone());
    Json(results)
}

/// POST /acquire — add a magnet link to rqbit.
async fn acquire(
    State(state): State<Arc<AppState>>,
    Json(params): Json<AcquireParams>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let client = reqwest::Client::new();
    let url = format!("{}/torrents", state.config.rqbit_url);

    #[derive(Serialize)]
    struct AddTorrent {
        magnet: String,
    }

    let res = client
        .post(&url)
        .json(&AddTorrent { magnet: params.magnet })
        .send()
        .await
        .map_err(|err| {
            warn!("rqbit add failed: {err}");
            StatusCode::BAD_GATEWAY
        })?;

    if !res.status().is_success() {
        warn!("rqbit add returned {}", res.status());
        return Err(StatusCode::BAD_GATEWAY);
    }

    let body: serde_json::Value = res.json().await.map_err(|err| {
        warn!("rqbit add parse failed: {err}");
        StatusCode::BAD_GATEWAY
    })?;

    Ok(Json(body))
}

/// GET /torrents — list torrents from rqbit.
async fn list_torrents(
    State(state): State<Arc<AppState>>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let client = reqwest::Client::new();
    let url = format!("{}/torrents", state.config.rqbit_url);

    let res = client
        .get(&url)
        .send()
        .await
        .map_err(|err| {
            warn!("rqbit list failed: {err}");
            StatusCode::BAD_GATEWAY
        })?;

    if !res.status().is_success() {
        return Err(StatusCode::BAD_GATEWAY);
    }

    let body: serde_json::Value = res.json().await.map_err(|err| {
        warn!("rqbit list parse failed: {err}");
        StatusCode::BAD_GATEWAY
    })?;

    Ok(Json(body))
}

/// Public trackers kept in the magnet for an indexer row that names none.
const PUBLIC_TRACKERS: [&str; 5] = [
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.tracker.cl:1337/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
];

/// Best-effort indexer search across public sources.
///
/// Today this asks The Pirate Bay's JSON API (`apibay.org`), which needs no key
/// and returns structured rows: the one public indexer simple enough to read
/// without a scraper. A Cardigann/Jackett integration replaces this and adds
/// the private trackers; the wire shape of [`TorrentResult`] is what the web
/// client renders, so it stays stable across that change.
async fn search_indexers(q: &str) -> Result<Vec<TorrentResult>> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .user_agent("Mozilla/5.0 (compatible; waveflow-acquisition/0.1)")
        .build()?;

    // Category 100 is apibay's parent "Audio" bucket: music, FLAC, audiobooks.
    let url = format!(
        "https://apibay.org/q.php?q={}&cat=100",
        urlencoding(q)
    );
    let res = client.get(&url).send().await?;
    if !res.status().is_success() {
        anyhow::bail!("apibay returned {}", res.status());
    }
    let rows: Vec<ApibayRow> = res.json().await?;

    let mut results: Vec<TorrentResult> = rows
        .into_iter()
        .filter(|row| row.id != "0" && row.info_hash.len() == 40)
        .map(|row| {
            let size_bytes = row.size.parse::<u64>().unwrap_or(0);
            let seeds = row.seeders.parse::<u64>().unwrap_or(0);
            let peers = row.leechers.parse::<u64>().unwrap_or(0);
            // apibay hands back an infohash and a name, no trackers. rqbit runs
            // with DHT off (the listener is over the tunnel), so a magnet with
            // no `tr=` has no way to find a peer. The public trackers below are
            // the difference between a request that downloads and one that sits
            // at zero forever.
            let trackers = PUBLIC_TRACKERS
                .iter()
                .map(|tracker| format!("&tr={}", urlencoding(tracker)))
                .collect::<String>();
            TorrentResult {
                indexer: "The Pirate Bay".to_string(),
                title: row.name.clone(),
                url: format!("https://thepiratebay.org/description.php?id={}", row.id),
                size: Some(human_size(size_bytes)),
                seeds: Some(seeds),
                peers: Some(peers),
                magnet: Some(format!(
                    "magnet:?xt=urn:btih:{}&dn={}{}",
                    row.info_hash,
                    urlencoding(&row.name),
                    trackers
                )),
            }
        })
        .collect();

    // Best-seeded first: the row a person would pick is nearly always at the top.
    results.sort_by(|a, b| b.seeds.cmp(&a.seeds));
    Ok(results)
}

/// One row of apibay's `q.php` answer. Every field is a string on the wire.
#[derive(Debug, Deserialize)]
struct ApibayRow {
    id: String,
    name: String,
    #[serde(rename = "info_hash")]
    info_hash: String,
    size: String,
    seeders: String,
    leechers: String,
}

/// Percent-encode a query for a URL component, matching what `urlencoding`
/// would do without pulling a crate for one call.
fn urlencoding(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Bytes as the shortest human-readable unit, for the size column.
fn human_size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
