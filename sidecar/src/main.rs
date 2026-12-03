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
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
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
    /// Where finished torrents are filed for the library to scan. `None`
    /// disables importing: files stay in the download directory.
    import_dir: Option<std::path::PathBuf>,
    /// WaveFlow server base URL, for triggering a scan after an import.
    waveflow_url: String,
    /// File holding a WaveFlow admin API token (used to trigger scans).
    waveflow_token_file: Option<std::path::PathBuf>,
    /// How often the importer looks for finished torrents.
    import_interval_secs: u64,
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
        import_dir: cli.import_dir.clone(),
        waveflow_url: cli.waveflow_url.clone(),
        waveflow_token_file: cli.waveflow_token_file.clone(),
        import_interval_secs: cli.import_interval_secs,
    };

    let state = AppState {
        config: config.clone(),
        searches: Arc::new(RwLock::new(HashMap::new())),
    };

    // The importer moves finished torrents into the library's folder and asks
    // WaveFlow to scan it. Off unless a folder is named, so a sidecar with no
    // library keeps behaving as before.
    if let Some(import_dir) = config.import_dir.clone() {
        info!(
            "importing finished torrents into {} (every {}s)",
            import_dir.display(),
            config.import_interval_secs
        );
        let import_state = state.clone();
        tokio::spawn(async move { import_loop(import_state).await });
    }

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

    /// Move finished torrents here and ask WaveFlow to scan it. Unset disables
    /// importing.
    #[arg(long, env = "WAVEFLOW_ACQ_IMPORT_DIR")]
    import_dir: Option<std::path::PathBuf>,

    #[arg(long, default_value = "http://127.0.0.1:4533", env = "WAVEFLOW_ACQ_WAVEFLOW_URL")]
    waveflow_url: String,

    /// File with a WaveFlow admin API token, used to trigger a scan after an
    /// import. Without it the importer still moves files; the library picks
    /// them up on its next scheduled scan.
    #[arg(long, env = "WAVEFLOW_ACQ_WAVEFLOW_TOKEN_FILE")]
    waveflow_token_file: Option<std::path::PathBuf>,

    #[arg(long = "import-interval", default_value_t = 30, env = "WAVEFLOW_ACQ_IMPORT_INTERVAL")]
    import_interval_secs: u64,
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
///
/// rqbit's `POST /torrents` reads the magnet as the **request body**, not as
/// JSON: a `{"magnet": …}` object is parsed as a torrent and rejected. Send
/// the string as `text/plain`, which is what the web UI does too.
async fn acquire(
    State(state): State<Arc<AppState>>,
    Json(params): Json<AcquireParams>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let client = reqwest::Client::new();
    let url = format!("{}/torrents", state.config.rqbit_url);

    let res = client
        .post(&url)
        .header("content-type", "text/plain")
        .body(params.magnet)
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

    // The caller only needs to know it was accepted.
    Ok(Json(serde_json::json!({ "ok": true })))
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

// ---------------------------------------------------------------------------
// Importer: move finished torrents into the library, then ask WaveFlow to scan
// ---------------------------------------------------------------------------

/// The rqbit `/torrents` list, reduced to what the importer reads.
#[derive(Debug, Deserialize)]
struct RqbitTorrentList {
    torrents: Vec<RqbitTorrentLite>,
}

#[derive(Debug, Deserialize)]
struct RqbitTorrentLite {
    info_hash: String,
}

/// The subset of `/torrents/{id}/stats/v1` the importer decides on.
#[derive(Debug, Deserialize)]
struct RqbitStats {
    state: String,
    finished: bool,
}

/// The subset of `/torrents/{id}` (TorrentDetails) the importer moves.
#[derive(Debug, Deserialize)]
struct RqbitDetails {
    output_folder: String,
    files: Vec<RqbitFile>,
}

#[derive(Debug, Deserialize)]
struct RqbitFile {
    components: Vec<String>,
    included: bool,
}

/// A WaveFlow library, reduced to its id for the scan call.
#[derive(Debug, Deserialize)]
struct WaveflowLibrary {
    id: String,
}

/// Poll rqbit forever, filing each finished torrent and rescanning the library.
async fn import_loop(state: AppState) {
    let Some(import_dir) = state.config.import_dir.clone() else {
        return;
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    // Torrents already filed this run. A torrent is forgotten from rqbit after
    // its files move, so this only guards the window between moving and
    // forgetting; across restarts the rqbit list is the source of truth.
    let mut imported: HashSet<String> = HashSet::new();
    let interval = state.config.import_interval_secs.max(5);

    loop {
        tokio::time::sleep(Duration::from_secs(interval)).await;
        match import_once(&client, &state, &import_dir, &mut imported).await {
            Ok(true) => trigger_scan(&client, &state).await,
            Ok(false) => {}
            Err(error) => warn!("import pass failed: {error}"),
        }
    }
}

/// One pass: file every finished torrent, returning whether anything moved.
async fn import_once(
    client: &reqwest::Client,
    state: &AppState,
    import_dir: &PathBuf,
    imported: &mut HashSet<String>,
) -> Result<bool> {
    let list_url = format!("{}/torrents", state.config.rqbit_url);
    let list: RqbitTorrentList = client
        .get(&list_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    let mut moved_any = false;
    for torrent in list.torrents {
        if imported.contains(&torrent.info_hash) {
            continue;
        }

        let stats_url = format!(
            "{}/torrents/{}/stats/v1",
            state.config.rqbit_url, torrent.info_hash
        );
        let stats: RqbitStats = match client.get(&stats_url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json().await {
                    Ok(stats) => stats,
                    Err(_) => continue,
                },
                Err(_) => continue,
            },
            Err(_) => continue,
        };
        if !stats.finished || stats.state == "error" {
            continue;
        }

        let details_url = format!("{}/torrents/{}", state.config.rqbit_url, torrent.info_hash);
        let details: RqbitDetails = client
            .get(&details_url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        // Stop writing before taking the files away from under it.
        let _ = client
            .post(format!(
                "{}/torrents/{}/pause",
                state.config.rqbit_url, torrent.info_hash
            ))
            .send()
            .await;

        let mut moved = 0u32;
        for file in &details.files {
            if !file.included {
                continue;
            }
            let relative: PathBuf = file.components.iter().collect();
            if relative.as_os_str().is_empty() {
                continue;
            }
            let source = PathBuf::from(&details.output_folder).join(&relative);
            if !source.exists() {
                continue;
            }
            let destination = import_dir.join(&relative);
            if let Some(parent) = destination.parent() {
                if let Err(error) = tokio::fs::create_dir_all(parent).await {
                    warn!("import: mkdir {} failed: {error}", parent.display());
                    continue;
                }
            }
            // Same filesystem by design (import dir and downloads both live
            // under the data root), but fall back to copy+remove if not.
            let filed = match tokio::fs::rename(&source, &destination).await {
                Ok(()) => Ok(()),
                Err(rename_error) => match tokio::fs::copy(&source, &destination).await {
                    Ok(_) => {
                        let _ = tokio::fs::remove_file(&source).await;
                        Ok(())
                    }
                    Err(copy_error) => Err(format!(
                        "rename ({rename_error}) and copy ({copy_error}) both failed"
                    )),
                },
            };
            match filed {
                Ok(()) => moved += 1,
                Err(error) => warn!(
                    "import: {} -> {} failed: {error}",
                    source.display(),
                    destination.display()
                ),
            }
        }

        if moved > 0 {
            // Keep the torrent's row out of the way; its files have left the
            // download folder, so it can no longer seed them.
            let _ = client
                .post(format!(
                    "{}/torrents/{}/forget",
                    state.config.rqbit_url, torrent.info_hash
                ))
                .send()
                .await;
            imported.insert(torrent.info_hash.clone());
            moved_any = true;
            info!(
                "imported {moved} file(s) from torrent {}",
                torrent.info_hash
            );
        }
    }

    Ok(moved_any)
}

/// Ask WaveFlow to scan every library, so the files just filed appear at once
/// rather than at the next scheduled scan. Best effort: without a token the
/// files are still filed, and the periodic scan still finds them.
async fn trigger_scan(client: &reqwest::Client, state: &AppState) {
    let Some(token_file) = state.config.waveflow_token_file.as_ref() else {
        return;
    };
    let token = match tokio::fs::read_to_string(token_file).await {
        Ok(token) => token.trim().to_string(),
        Err(error) => {
            warn!("import: could not read WaveFlow token: {error}");
            return;
        }
    };
    if token.is_empty() {
        return;
    }
    let base = state.config.waveflow_url.trim_end_matches('/');
    let libraries: Vec<WaveflowLibrary> = match client
        .get(format!("{base}/api/v2/libraries"))
        .bearer_auth(&token)
        .send()
        .await
    {
        Ok(response) => match response.error_for_status() {
            Ok(response) => match response.json().await {
                Ok(libraries) => libraries,
                Err(error) => {
                    warn!("import: could not parse WaveFlow libraries: {error}");
                    return;
                }
            },
            Err(error) => {
                warn!("import: WaveFlow libraries refused: {error}");
                return;
            }
        },
        Err(error) => {
            warn!("import: WaveFlow unreachable: {error}");
            return;
        }
    };

    let mut scanned = 0;
    for library in &libraries {
        if client
            .post(format!("{base}/api/v2/libraries/{}/scans", library.id))
            .bearer_auth(&token)
            .send()
            .await
            .map(|response| response.status().is_success())
            .unwrap_or(false)
        {
            scanned += 1;
        }
    }
    info!("import: asked WaveFlow to scan {scanned} library(ies)");
}
