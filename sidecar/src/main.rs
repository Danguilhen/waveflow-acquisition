use anyhow::{Context, Result};
use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{header, StatusCode},
    response::{Html, IntoResponse, Json},
    routing::{get, post},
    Router,
};
use clap::Parser;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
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
    /// Last MusicBrainz results, keyed by query. In-memory only.
    searches: Arc<RwLock<HashMap<String, Vec<MusicResult>>>>,
}

/// One MusicBrainz release group, as the web client presents it. No torrent,
/// no indexer, no size: the person is choosing a record, and how it is fetched
/// is the sidecar's business.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct MusicResult {
    mbid: String,
    title: String,
    artist: String,
    year: Option<i32>,
    kind: Option<String>,
}

/// A torrent row from the indexer. Internal: it decides what to grab, never
/// what the UI shows.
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
    /// A magnet pasted by hand (the fallback path). Absent when the request
    /// names a MusicBrainz release instead.
    #[serde(default)]
    magnet: Option<String>,
    #[serde(default)]
    mbid: Option<String>,
    #[serde(default)]
    artist: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    year: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct CoverParams {
    mbid: String,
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
        .route("/cover", get(cover))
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

/// GET /search?q= — resolve a query to MusicBrainz release groups.
async fn search(
    State(state): State<Arc<AppState>>,
    Query(params): Query<SearchParams>,
) -> Json<Vec<MusicResult>> {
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

    let results = match search_musicbrainz(&q).await {
        Ok(results) => results,
        Err(err) => {
            warn!("MusicBrainz search failed for {q:?}: {err}");
            Vec::new()
        }
    };

    state.searches.write().await.insert(q.clone(), results.clone());
    Json(results)
}

/// GET /cover?mbid= — proxy a release group's front cover, so the browser only
/// ever talks to WaveFlow's own origin (the fetch to Cover Art Archive rides
/// the sidecar's tunnel).
async fn cover(
    Query(params): Query<CoverParams>,
) -> Result<impl IntoResponse, StatusCode> {
    if !is_valid_mbid(&params.mbid) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent(MUSICBRAINZ_USER_AGENT)
        .build()
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let url = format!(
        "https://coverartarchive.org/release-group/{}/front-250",
        params.mbid
    );
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if !response.status().is_success() {
        return Err(StatusCode::NOT_FOUND);
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("image/jpeg")
        .to_string();
    let bytes: Bytes = response
        .bytes()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let mut headers = header::HeaderMap::new();
    if let Ok(value) = content_type.parse() {
        headers.insert(header::CONTENT_TYPE, value);
    }
    if let Ok(value) = "public, max-age=86400".parse() {
        headers.insert(header::CACHE_CONTROL, value);
    }
    Ok((headers, bytes))
}

/// A MusicBrainz release-group search answer, reduced to what we present.
#[derive(Debug, Deserialize)]
struct MbResponse {
    #[serde(rename = "release-groups", default)]
    release_groups: Vec<MbReleaseGroup>,
}

#[derive(Debug, Deserialize)]
struct MbReleaseGroup {
    id: String,
    title: String,
    #[serde(rename = "primary-type")]
    primary_type: Option<String>,
    #[serde(rename = "secondary-types", default)]
    secondary_types: Vec<String>,
    #[serde(rename = "first-release-date")]
    first_release_date: Option<String>,
    #[serde(rename = "artist-credit", default)]
    artist_credit: Vec<MbArtistCredit>,
}

#[derive(Debug, Deserialize)]
struct MbArtistCredit {
    name: String,
}

/// MusicBrainz asks clients to identify themselves and to send at most one
/// request a second. Both are honoured here.
const MUSICBRAINZ_USER_AGENT: &str =
    "WaveFlow-Acquisition/0.1.0 (https://github.com/Danguilhen/waveflow-acquisition)";
static MB_LAST_REQUEST: OnceLock<tokio::sync::Mutex<Option<std::time::Instant>>> = OnceLock::new();

/// Wait until at least 1.1 s have passed since the last MusicBrainz call.
async fn musicbrainz_throttle() {
    let gate = MB_LAST_REQUEST.get_or_init(|| tokio::sync::Mutex::new(None));
    let mut last = gate.lock().await;
    if let Some(previous) = *last {
        let since = previous.elapsed();
        let spacing = Duration::from_millis(1100);
        if since < spacing {
            tokio::time::sleep(spacing - since).await;
        }
    }
    *last = Some(std::time::Instant::now());
}

/// Ask MusicBrainz for release groups matching `query`.
async fn search_musicbrainz(query: &str) -> Result<Vec<MusicResult>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent(MUSICBRAINZ_USER_AGENT)
        .build()?;
    let url = format!(
        "https://musicbrainz.org/ws/2/release-group/?query={}&fmt=json&limit=25",
        urlencoding(query)
    );

    // MusicBrainz sheds load with 503/429 under pressure. A couple of spaced
    // retries turn a busy moment into a slightly slower answer rather than an
    // empty search; the 1.1 s gate below still keeps us inside its rate.
    let mut response = None;
    for attempt in 0..4 {
        musicbrainz_throttle().await;
        let candidate = client
            .get(&url)
            .header("accept", "application/json")
            .send()
            .await?;
        let status = candidate.status();
        if status.is_success() {
            response = Some(candidate);
            break;
        }
        if (status == reqwest::StatusCode::SERVICE_UNAVAILABLE
            || status == reqwest::StatusCode::TOO_MANY_REQUESTS)
            && attempt < 3
        {
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        anyhow::bail!("MusicBrainz returned {status}");
    }
    let response = response.ok_or_else(|| anyhow::anyhow!("MusicBrainz stayed busy"))?;
    let body: MbResponse = response.json().await?;

    Ok(body
        .release_groups
        .into_iter()
        .map(|group| {
            let MbReleaseGroup {
                id,
                title,
                primary_type,
                secondary_types,
                first_release_date,
                artist_credit,
            } = group;
            let artist = artist_credit
                .iter()
                .map(|credit| credit.name.trim())
                .filter(|name| !name.is_empty())
                .collect::<Vec<_>>()
                .join(", ");
            let year = first_release_date
                .as_deref()
                .and_then(|date| date.get(0..4))
                .and_then(|year| year.parse::<i32>().ok());
            let kind = primary_type.map(|primary| {
                if secondary_types.is_empty() {
                    primary
                } else {
                    format!("{primary} · {}", secondary_types.join(", "))
                }
            });
            MusicResult {
                mbid: id,
                title,
                artist: if artist.is_empty() {
                    "Unknown artist".to_string()
                } else {
                    artist
                },
                year,
                kind,
            }
        })
        .collect())
}

/// A MusicBrainz mbid is a lowercase hex UUID.
fn is_valid_mbid(value: &str) -> bool {
    value.len() == 36
        && value
            .chars()
            .all(|c| c.is_ascii_hexdigit() || c == '-')
}

/// POST /acquire — hand rqbit the torrent for a request.
///
/// A request names a MusicBrainz release (artist + title). The sidecar finds
/// the best-matching indexer row for it and grabs that; the caller never sees
/// the torrent. A raw `magnet` is still accepted for the manual fallback.
///
/// rqbit's `POST /torrents` reads the magnet as the **request body**, not as
/// JSON, so the string is sent as `text/plain`.
async fn acquire(
    State(state): State<Arc<AppState>>,
    Json(params): Json<AcquireParams>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let magnet = match params
        .magnet
        .as_deref()
        .map(str::trim)
        .filter(|magnet| !magnet.is_empty())
    {
        Some(magnet) => magnet.to_string(),
        None => {
            let artist = params.artist.as_deref().unwrap_or("").trim();
            let title = params.title.as_deref().unwrap_or("").trim();
            if artist.is_empty() || title.is_empty() {
                return Err(StatusCode::BAD_REQUEST);
            }
            let query = format!("{artist} {title}");
            let rows = match search_indexers(&query).await {
                Ok(rows) => rows,
                Err(err) => {
                    warn!("indexer search for request {query:?} failed: {err}");
                    return Err(StatusCode::BAD_GATEWAY);
                }
            };
            let chosen = pick_best_release(&rows, artist, title).ok_or(StatusCode::NOT_FOUND)?;
            chosen.magnet.clone().ok_or(StatusCode::BAD_GATEWAY)?
        }
    };

    let client = reqwest::Client::new();
    let url = format!("{}/torrents", state.config.rqbit_url);
    let res = client
        .post(&url)
        .header("content-type", "text/plain")
        .body(magnet.clone())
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

    info!("acquired a release for a request");
    // The caller only needs to know it was accepted.
    Ok(Json(serde_json::json!({ "ok": true })))
}

/// Pick the indexer row most likely to be the release asked for: those whose
/// title mentions the artist and the album beat those that do not, and seeders
/// break the tie. A row that matches neither still wins if it is the only one.
fn pick_best_release<'a>(
    rows: &'a [TorrentResult],
    artist: &str,
    title: &str,
) -> Option<&'a TorrentResult> {
    let artist_token = first_token(artist);
    let title_token = first_token(title);
    let mut best: Option<&TorrentResult> = None;
    let mut best_score = i64::MIN;
    for row in rows {
        let haystack = normalize(&row.title);
        let mut score = row.seeds.unwrap_or(0) as i64;
        if !artist_token.is_empty() && haystack.contains(&artist_token) {
            score += 10_000;
        }
        if !title_token.is_empty() && haystack.contains(&title_token) {
            score += 5_000;
        }
        if score > best_score {
            best_score = score;
            best = Some(row);
        }
    }
    best
}

/// Lowercase, alphanumerics and single spaces only.
fn normalize(value: &str) -> String {
    value
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn first_token(value: &str) -> String {
    normalize(value)
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_string()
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
    /// The torrent's own name — the album folder it was downloaded into.
    name: Option<String>,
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

        // The importer files a torrent under the folder it was downloaded into
        // (usually the album name), by keeping its path relative to the
        // downloads root. Using rqbit's `output_folder` as the base would drop
        // that folder — it already contains it — and scatter every album's
        // `01 - …` flat into the library.
        let downloads_root = state.config.data_dir.join("downloads");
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
            let destination = match source.strip_prefix(&downloads_root) {
                Ok(under_downloads) => import_dir.join(under_downloads),
                Err(_) => {
                    let folder = details
                        .name
                        .clone()
                        .unwrap_or_else(|| torrent.info_hash.clone());
                    import_dir.join(folder).join(&relative)
                }
            };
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

#[cfg(test)]
mod tests {
    use super::*;

    fn row(title: &str, seeds: u64) -> TorrentResult {
        TorrentResult {
            indexer: "test".to_string(),
            title: title.to_string(),
            url: String::new(),
            size: None,
            seeds: Some(seeds),
            peers: None,
            magnet: Some(format!("magnet:{title}")),
        }
    }

    #[test]
    fn prefers_a_row_naming_the_artist_and_album_over_raw_seeders() {
        let rows = vec![
            row("Unrelated Compilation", 9000),
            row("Burial - Untrue (2007) [FLAC]", 5),
            row("Burial - Untrue EP", 50),
        ];
        let best = pick_best_release(&rows, "Burial", "Untrue").unwrap();
        assert!(best.title.contains("Burial"));
    }

    #[test]
    fn falls_back_to_the_best_seeded_when_nothing_matches() {
        let rows = vec![row("Nope", 3), row("Also nope", 9)];
        assert_eq!(pick_best_release(&rows, "Burial", "Untrue").unwrap().seeds, Some(9));
    }

    #[test]
    fn normalize_keeps_alphanumerics_and_collapses_punctuation() {
        assert_eq!(normalize("Burial - Untrue [FLAC]"), "burial untrue flac");
        assert_eq!(first_token("The Machete - Untrue"), "the");
    }
}
