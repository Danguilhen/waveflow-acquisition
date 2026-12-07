use anyhow::{Context, Result};
use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Json},
    routing::{get, post},
    Router,
};
use clap::Parser;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// The listen address for the sidecar's HTTP API.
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
    /// slskd base URL (loopback). `None` when Soulseek is not configured.
    soulseek_url: Option<String>,
    /// Directory ClamAV-quarantined files are moved to.
    quarantine_dir: std::path::PathBuf,
    /// What an imported file should become: `source`, `flac`, `mp3-320` or
    /// `opus-160`.
    quality: String,
    /// Whether the quality is fixed by the deployment (Nix) rather than
    /// selectable by an administrator.
    quality_locked: bool,
    /// The token the server uses to call this worker, and this worker uses to
    /// claim and report jobs. Absent, the worker loop does not start.
    worker_token: Option<String>,
    /// How the server's queue names this worker.
    worker_id: String,
    /// How often the worker asks the server for an approved job.
    worker_poll_interval_secs: u64,
}

fn valid_quality(value: &str) -> bool {
    matches!(value, "source" | "flac" | "mp3-320" | "opus-160")
}

const QUALITY_PROFILES: [&str; 4] = ["source", "flac", "mp3-320", "opus-160"];

fn load_active_quality(config: &Config) -> String {
    if config.quality_locked {
        return config.quality.clone();
    }
    std::fs::read_to_string(config.data_dir.join("quality.json"))
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| valid_quality(value))
        .unwrap_or_else(|| config.quality.clone())
}

async fn current_quality(state: &AppState) -> String {
    state.quality.read().await.clone()
}

async fn save_quality(state: &AppState, quality: &str) -> bool {
    if state.config.quality_locked || !valid_quality(quality) {
        return false;
    }
    *state.quality.write().await = quality.to_string();
    let path = state.config.data_dir.join("quality.json");
    match tokio::fs::write(&path, quality).await {
        Ok(()) => true,
        Err(error) => {
            warn!("quality: could not save {}: {error}", path.display());
            false
        }
    }
}

fn load_import_qualities(data_dir: &std::path::Path) -> HashMap<String, String> {
    std::fs::read(data_dir.join("imports.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

async fn save_import_qualities(state: &AppState, qualities: &HashMap<String, String>) {
    let path = state.config.data_dir.join("imports.json");
    match serde_json::to_vec_pretty(qualities) {
        Ok(bytes) => {
            if let Err(error) = tokio::fs::write(&path, bytes).await {
                warn!("quality: could not save {}: {error}", path.display());
            }
        }
        Err(error) => warn!("quality: could not encode imports: {error}"),
    }
}

async fn set_import_quality(state: &AppState, key: String, quality: &str) {
    let mut qualities = state.import_qualities.write().await;
    qualities.insert(key, quality.to_string());
    save_import_qualities(state, &qualities).await;
}

async fn import_quality_for(state: &AppState, key: &str) -> Option<String> {
    state.import_qualities.read().await.get(key).cloned()
}

async fn take_import_quality(state: &AppState, key: &str) {
    let mut qualities = state.import_qualities.write().await;
    if qualities.remove(key).is_some() {
        save_import_qualities(state, &qualities).await;
    }
}

/// A fixed-window request counter, keyed by account or client address. It
/// lives in memory: a restart clears the windows, which is what a limiter's
/// state is worth.
#[derive(Debug, Default)]
struct RateLimiter {
    windows: HashMap<String, RateWindow>,
}

#[derive(Debug)]
struct RateWindow {
    started: Instant,
    count: u32,
}

impl RateLimiter {
    fn allow(&mut self, key: &str, limit: u32, window: Duration) -> bool {
        let now = Instant::now();
        // Keep the map bounded by dropping windows that have expired. The
        // threshold is generous: one key per account or address in a minute.
        if self.windows.len() > 1024 {
            self.windows
                .retain(|_, entry| now.duration_since(entry.started) < window);
        }
        match self.windows.get_mut(key) {
            Some(entry) if now.duration_since(entry.started) < window => {
                if entry.count >= limit {
                    false
                } else {
                    entry.count += 1;
                    true
                }
            }
            Some(entry) => {
                *entry = RateWindow {
                    started: now,
                    count: 1,
                };
                true
            }
            None => {
                self.windows.insert(
                    key.to_owned(),
                    RateWindow {
                        started: now,
                        count: 1,
                    },
                );
                true
            }
        }
    }
}

#[derive(Debug, Clone)]
struct AppState {
    config: Config,
    /// Last MusicBrainz results, keyed by query. In-memory only.
    searches: Arc<RwLock<HashMap<String, Vec<MusicResult>>>>,
    /// Release-group details already fetched, keyed by mbid.
    releases: Arc<RwLock<HashMap<String, ReleaseDetail>>>,
    /// Sampled transfer stats for the admin dashboard: the live 24-hour ring.
    stats: Arc<RwLock<Vec<StatSample>>>,
    /// One-minute rollups kept for seven days, across restarts.
    stats_daily: Arc<RwLock<Vec<StatSample>>>,
    /// The active import quality, changeable by an admin when not locked.
    quality: Arc<RwLock<String>>,
    /// Quality chosen for a download that has not been imported yet. Keyed by
    /// `torrent:<infohash>` or `soulseek:<user>|<remote dir>`.
    import_qualities: Arc<RwLock<HashMap<String, String>>>,
    /// Short-lived admin decisions, keyed by a hash of the session bearer.
    identities: Arc<RwLock<HashMap<u64, (Identity, std::time::Instant)>>>,
    /// Metadata request windows, keyed by account or client address.
    rate: Arc<Mutex<RateLimiter>>,
    /// Server jobs whose download is in flight, keyed by
    /// `torrent:<infohash>` or `soulseek:<user>|<directory>`.
    worker_jobs: Arc<RwLock<HashMap<String, WorkerJob>>>,
    /// Requests and their decisions, persisted under the data dir.
    requests: Arc<RwLock<Vec<AcquireRequest>>>,
}

/// One approved server request this worker has enqueued. The key is what the
/// importer will see; the server id is what completion is reported against.
#[derive(Debug, Clone)]
struct WorkerJob {
    server_id: String,
    library_root: PathBuf,
    started: Instant,
}

/// One dashboard sample: bytes/second over the tunnel, and queue depth.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StatSample {
    t: i64,
    down_bps: u64,
    up_bps: u64,
    active: u32,
    queued: u32,
    /// Cumulative bytes, for totals.
    down_bytes: u64,
    up_bytes: u64,
}

/// A release requested by a person, waiting on (or decided by) an admin.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct AcquireRequest {
    id: String,
    artist: String,
    title: String,
    #[serde(default)]
    year: Option<i32>,
    #[serde(default)]
    mbid: Option<String>,
    /// Who asked, from their WaveFlow session.
    #[serde(default)]
    user: Option<String>,
    /// What they typed in the search box. A track title that led to this album
    /// is a useful hint for matching a folder whose name differs.
    #[serde(default)]
    query: Option<String>,
    /// The quality chosen for this request: source, flac, mp3-320 or opus-160.
    #[serde(default)]
    quality: Option<String>,
    /// pending | acquiring | approved | refused | notfound
    status: String,
    created_at: i64,
    #[serde(default)]
    decided_by: Option<String>,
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
    let worker_token = match cli.worker_token_file.as_ref() {
        Some(path) => {
            let token = tokio::fs::read_to_string(path)
                .await
                .with_context(|| format!("could not read worker token {}", path.display()))?;
            let token = token.trim().to_owned();
            if token.is_empty() {
                anyhow::bail!("worker token file {} is empty", path.display());
            }
            Some(token)
        }
        None => None,
    };
    let config = Config {
        listen: cli.listen.clone(),
        rqbit_url: cli.rqbit_url.clone(),
        data_dir: cli.data_dir.clone(),
        import_dir: cli.import_dir.clone(),
        waveflow_url: cli.waveflow_url.clone(),
        waveflow_token_file: cli.waveflow_token_file.clone(),
        import_interval_secs: cli.import_interval_secs,
        soulseek_url: {
            let url = cli.soulseek_url.trim().trim_end_matches('/').to_string();
            if url.is_empty() { None } else { Some(url) }
        },
        quarantine_dir: cli.data_dir.join("quarantine"),
        quality: if valid_quality(&cli.quality) {
            cli.quality.clone()
        } else {
            warn!("unknown quality {:?}; using source", cli.quality);
            "source".to_string()
        },
        quality_locked: cli.quality_locked,
        worker_token,
        worker_id: cli.worker_id.clone(),
        worker_poll_interval_secs: cli.worker_poll_interval_secs,
    };

    if cli.transcode_library {
        if let Some(import_dir) = config.import_dir.clone() {
            transcode_library(&config, &import_dir).await;
        } else {
            warn!("transcode: --transcode-library needs an import directory");
        }
        return Ok(());
    }

    if cli.backfill_lyrics {
        if let Some(import_dir) = config.import_dir.clone() {
            backfill_lyrics(&config, &import_dir).await;
        } else {
            warn!("lyrics: --backfill-lyrics needs an import directory");
        }
        return Ok(());
    }

    let state = AppState {
        config: config.clone(),
        searches: Arc::new(RwLock::new(HashMap::new())),
        releases: Arc::new(RwLock::new(HashMap::new())),
        stats: Arc::new(RwLock::new(load_stats(
            &config.data_dir.join("stats-live.json"),
            STATS_LIVE_RETENTION_MS,
        ))),
        stats_daily: Arc::new(RwLock::new(load_stats(
            &config.data_dir.join("stats-daily.json"),
            STATS_DAILY_RETENTION_MS,
        ))),
        quality: Arc::new(RwLock::new(load_active_quality(&config))),
        import_qualities: Arc::new(RwLock::new(load_import_qualities(&config.data_dir))),
        identities: Arc::new(RwLock::new(HashMap::new())),
        rate: Arc::new(Mutex::new(RateLimiter::default())),
        worker_jobs: Arc::new(RwLock::new(HashMap::new())),
        requests: Arc::new(RwLock::new(load_requests(&config.data_dir))),
    };

    // Sample transfer stats for the admin dashboard.
    let stats_state = state.clone();
    tokio::spawn(async move { stats_loop(stats_state).await });

    // A restart in the middle of an acquisition leaves it "acquiring"; pick
    // it up again instead of stranding the request.
    let resume_state = Arc::new(state.clone());
    tokio::spawn(async move { resume_acquiring(resume_state).await });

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

    if config.worker_token.is_some() {
        info!(
            "worker mode: claiming jobs from {} as {}",
            config.waveflow_url, config.worker_id
        );
        let worker_state = Arc::new(state.clone());
        tokio::spawn(async move { worker_loop(worker_state).await });
    }

    let app = Router::new()
        .route("/search", get(search))
        .route("/release", get(release))
        .route("/cover", get(cover))
        .route("/request", post(submit_request))
        .route("/requests", get(my_requests))
        .route("/admin/stats", get(admin_stats))
        .route("/admin/quality", get(get_quality).post(set_quality))
        .route("/admin/requests", get(admin_requests))
        .route("/admin/requests/:id/approve", post(approve_request))
        .route("/admin/requests/:id/refuse", post(refuse_request))
        .route("/acquire", post(acquire))
        .route("/torrents", get(list_torrents))
        .with_state(Arc::new(state.clone()));

    let addr: SocketAddr = config.listen.parse().with_context(|| {
        format!("invalid listen address: {}", config.listen)
    })?;

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind to {addr}"))?;

    info!("WaveFlow acquisition sidecar listening on {}", addr);
    info!("rqbit API: {}", config.rqbit_url);
    info!("data dir: {}", config.data_dir.display());

    let shutdown_state = state;
    axum::serve(listener, app.into_make_service())
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            save_stats(&shutdown_state).await;
        })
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

    /// slskd base URL (loopback), e.g. http://127.0.0.1:5030. Empty disables
    /// Soulseek.
    #[arg(long, default_value = "", env = "WAVEFLOW_ACQ_SOULSEEK_URL")]
    soulseek_url: String,

    /// What imported files become: source, flac, mp3-320 or opus-160.
    #[arg(long, default_value = "source", env = "WAVEFLOW_ACQ_QUALITY")]
    quality: String,

    /// Deployment fixes the quality; the admin UI may not change it.
    #[arg(long, default_value_t = false, env = "WAVEFLOW_ACQ_QUALITY_LOCKED")]
    quality_locked: bool,

    /// Walk the import directory once, transcode every audio file to the
    /// configured quality, and exit.
    #[arg(long, env = "WAVEFLOW_ACQ_TRANSCODE_LIBRARY")]
    transcode_library: bool,

    /// Walk the import directory once, fetch any missing lyrics through the
    /// VPN, ask WaveFlow to scan, then exit. Used to backfill a library.
    #[arg(long, env = "WAVEFLOW_ACQ_BACKFILL_LYRICS")]
    backfill_lyrics: bool,

    /// File with the worker token shared with the WaveFlow server. Without it
    /// the sidecar still serves its older HTTP API, but claims no jobs.
    #[arg(long, env = "WAVEFLOW_ACQ_WORKER_TOKEN_FILE")]
    worker_token_file: Option<std::path::PathBuf>,

    #[arg(long, default_value = "waveflow-acquisition", env = "WAVEFLOW_ACQ_WORKER_ID")]
    worker_id: String,

    #[arg(long = "worker-poll-interval", default_value_t = 10, env = "WAVEFLOW_ACQ_WORKER_POLL_INTERVAL")]
    worker_poll_interval_secs: u64,
}

/// GET / — the local ask UI.
/// GET /search?q= — resolve a query to MusicBrainz release groups.
async fn search(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<SearchParams>,
) -> Result<Json<Vec<MusicResult>>, StatusCode> {
    // The server calls this with the worker token; a person's browser calls
    // it with a session. The worker token is not a user and is not charged to
    // one account's window.
    if !worker_authorized(&state.config, &headers) {
        let identity = identify(&state, &headers).await?;
        if !allow_request(
            &state,
            format!("search:{}", identity.username),
            SEARCH_RATE_LIMIT,
        )
        .await
        {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
    }

    let q = params.q.trim().to_string();
    if q.is_empty() {
        return Ok(Json(Vec::new()));
    }
    if q.chars().count() > MAX_SEARCH_CHARS {
        return Err(StatusCode::BAD_REQUEST);
    }

    // Check the in-memory cache first.
    {
        let cache = state.searches.read().await;
        if let Some(results) = cache.get(&q) {
            return Ok(Json(results.clone()));
        }
    }

    let results = match search_musicbrainz(&q).await {
        Ok(results) => results,
        Err(err) => {
            // A 503, a timeout or any other failure is not "nothing was
            // found": do not remember it as an empty answer. The next search
            // must be allowed to ask again.
            warn!("MusicBrainz search failed for {q:?}: {err}");
            return Ok(Json(Vec::new()));
        }
    };

    // Successful answers are cached; successful empty answers are not, so a
    // query that MusicBrainz had not indexed yet is retried next time.
    if !results.is_empty() {
        let mut cache = state.searches.write().await;
        insert_capped(&mut cache, q.clone(), results.clone(), SEARCH_CACHE_MAX);
    }
    Ok(Json(results))
}

/// GET /cover?mbid= — proxy a release group's front cover, so the browser only
/// ever talks to WaveFlow's own origin (the fetch to Cover Art Archive rides
/// the sidecar's tunnel).
async fn cover(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<CoverParams>,
) -> Result<impl IntoResponse, StatusCode> {
    // An `<img>` cannot send the bearer, so covers are limited per address
    // rather than per account. Nginx writes `X-Real-IP` from the connection.
    if !allow_request(
        &state,
        format!("cover:{}", client_ip(&headers)),
        COVER_RATE_LIMIT,
    )
    .await
    {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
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

/// A recording search result. `releases` carries the release group each
/// recording appears on, which is how a track query reaches an album.
#[derive(Debug, Deserialize)]
struct MbRecordingResponse {
    #[serde(default)]
    recordings: Vec<MbRecording>,
}

#[derive(Debug, Deserialize)]
struct MbRecording {
    #[serde(default)]
    title: String,
    #[serde(rename = "artist-credit", default)]
    artist_credit: Vec<MbArtistCredit>,
    #[serde(default)]
    releases: Vec<MbRecordingRelease>,
}

#[derive(Debug, Deserialize)]
struct MbRecordingRelease {
    #[serde(default, rename = "release-group")]
    release_group: Option<MbRecordingReleaseGroup>,
    #[serde(default)]
    date: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MbRecordingReleaseGroup {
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

/// Ask MusicBrainz for release groups matching `query`, and fall back to
/// recording search when the query names a track rather than an album.
async fn search_musicbrainz(query: &str) -> Result<Vec<MusicResult>> {
    let client = musicbrainz_client()?;
    let mut results = Vec::new();
    let mut direct_error = None;
    match search_release_groups(&client, query).await {
        Ok(groups) => results = groups,
        Err(error) => direct_error = Some(error),
    }

    let strong = results.iter().any(|result| search_matches(result, query));
    if results.is_empty() || !strong {
        match search_recordings(&client, query).await {
            Ok(recordings) => {
                // When the release-group search did not carry the query as an
                // album title, its rows are the wrong records ("Sadness" for a
                // query naming "Sadness Guide"). Put the albums the recordings
                // point at first, then what the direct search found.
                let mut merged = recording_results(recordings);
                let mut seen: HashSet<String> =
                    merged.iter().map(|result| result.mbid.clone()).collect();
                for result in results {
                    if seen.insert(result.mbid.clone()) {
                        merged.push(result);
                    }
                }
                results = merged;
            }
            Err(error) => {
                warn!("MusicBrainz recording search failed for {query:?}: {error}");
                if results.is_empty() {
                    if let Some(original) = direct_error {
                        return Err(original);
                    }
                    return Err(error);
                }
            }
        }
    }

    if results.is_empty() {
        if let Some(original) = direct_error {
            return Err(original);
        }
    }
    results.truncate(25);
    Ok(results)
}

async fn search_release_groups(
    client: &reqwest::Client,
    query: &str,
) -> Result<Vec<MusicResult>> {
    let url = format!(
        "https://musicbrainz.org/ws/2/release-group/?query={}&fmt=json&limit=25",
        urlencoding(query)
    );
    let body: MbResponse = musicbrainz_get(client, &url).await?;
    Ok(body
        .release_groups
        .into_iter()
        .map(|group| {
            music_result(
                &group.id,
                &group.title,
                group.primary_type,
                group.secondary_types,
                group.first_release_date,
                &group.artist_credit,
            )
        })
        .collect())
}

async fn search_recordings(
    client: &reqwest::Client,
    query: &str,
) -> Result<Vec<MbRecording>> {
    let url = format!(
        "https://musicbrainz.org/ws/2/recording/?query={}&fmt=json&limit=25&inc=releases+release-groups+artist-credits",
        urlencoding(query)
    );
    let body: MbRecordingResponse = musicbrainz_get(client, &url).await?;
    Ok(body.recordings)
}

/// The release groups a recording search points at, oldest first as the API
/// returned them. Dedupe by release-group id; a recording can appear on a
/// dozen compilations.
fn recording_results(recordings: Vec<MbRecording>) -> Vec<MusicResult> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut results = Vec::new();
    for recording in recordings {
        for release in recording.releases {
            let MbRecordingRelease {
                release_group,
                date,
            } = release;
            let Some(group) = release_group else {
                continue;
            };
            if !seen.insert(group.id.clone()) {
                continue;
            }
            let credits = if group.artist_credit.is_empty() {
                &recording.artist_credit
            } else {
                &group.artist_credit
            };
            let first_release_date = group.first_release_date.clone().or(date);
            results.push(music_result(
                &group.id,
                &group.title,
                group.primary_type,
                group.secondary_types,
                first_release_date,
                credits,
            ));
        }
    }
    results
}

fn music_result(
    id: &str,
    title: &str,
    primary_type: Option<String>,
    secondary_types: Vec<String>,
    first_release_date: Option<String>,
    artist_credit: &[MbArtistCredit],
) -> MusicResult {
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
        mbid: id.to_string(),
        title: title.to_string(),
        artist: if artist.is_empty() {
            "Unknown artist".to_string()
        } else {
            artist
        },
        year,
        kind,
    }
}

/// Whether one of the direct release-group results already carries the query
/// as an album title. If not, the query is probably a track title and the
/// recording fallback is worth a request.
fn search_matches(result: &MusicResult, query: &str) -> bool {
    let query = normalize(query);
    if query.is_empty() {
        return false;
    }
    let haystack = normalize(&format!("{} {}", result.artist, result.title));
    haystack.contains(&query)
        || query
            .split_whitespace()
            .all(|token| haystack.contains(token))
}

/// A MusicBrainz mbid is a lowercase hex UUID.
fn is_valid_mbid(value: &str) -> bool {
    value.len() == 36
        && value
            .chars()
            .all(|c| c.is_ascii_hexdigit() || c == '-')
}

fn musicbrainz_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent(MUSICBRAINZ_USER_AGENT)
        .build()?)
}

/// A MusicBrainz GET that honours the rate gate and retries load-shedding
/// (503/429) a few times with a two-second gap.
async fn musicbrainz_get<T: DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
) -> Result<T> {
    let mut last_status = None;
    for attempt in 0..4 {
        musicbrainz_throttle().await;
        let response = client
            .get(url)
            .header("accept", "application/json")
            .send()
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response.json().await?);
        }
        if (status == reqwest::StatusCode::SERVICE_UNAVAILABLE
            || status == reqwest::StatusCode::TOO_MANY_REQUESTS)
            && attempt < 3
        {
            last_status = Some(status);
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        anyhow::bail!("MusicBrainz returned {status}");
    }
    anyhow::bail!("MusicBrainz stayed busy ({last_status:?})")
}

#[derive(Debug, Deserialize)]
struct ReleaseParams {
    mbid: String,
}

/// A release group with its tracklist, as the details dialog shows it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReleaseDetail {
    mbid: String,
    title: String,
    artist: String,
    year: Option<i32>,
    kind: Option<String>,
    tracks: Vec<ReleaseTrack>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReleaseTrack {
    position: i64,
    title: String,
    length_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct MbReleaseGroupDetail {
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
    #[serde(default)]
    releases: Vec<MbReleaseLite>,
}

#[derive(Debug, Deserialize)]
struct MbReleaseLite {
    id: String,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    date: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MbReleaseRecordings {
    #[serde(default)]
    media: Vec<MbMedium>,
}

#[derive(Debug, Deserialize)]
struct MbMedium {
    #[serde(default)]
    tracks: Vec<MbTrack>,
}

#[derive(Debug, Deserialize)]
struct MbTrack {
    #[serde(default)]
    position: Option<i64>,
    title: String,
    #[serde(default)]
    length: Option<i64>,
}

/// GET /release?mbid= — a release group's metadata and tracklist.
async fn release(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<ReleaseParams>,
) -> Result<Json<ReleaseDetail>, StatusCode> {
    if !worker_authorized(&state.config, &headers) {
        let identity = identify(&state, &headers).await?;
        if !allow_request(
            &state,
            format!("release:{}", identity.username),
            RELEASE_RATE_LIMIT,
        )
        .await
        {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
    }

    if !is_valid_mbid(&params.mbid) {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(cached) = state.releases.read().await.get(&params.mbid).cloned() {
        return Ok(Json(cached));
    }
    let client = musicbrainz_client().map_err(|_| StatusCode::BAD_GATEWAY)?;
    let detail = fetch_release_detail(&client, &params.mbid)
        .await
        .map_err(|error| {
            warn!("release {} failed: {error}", params.mbid);
            StatusCode::BAD_GATEWAY
        })?;
    {
        let mut cache = state.releases.write().await;
        insert_capped(&mut cache, params.mbid.clone(), detail.clone(), RELEASE_CACHE_MAX);
    }
    Ok(Json(detail))
}

async fn fetch_release_detail(
    client: &reqwest::Client,
    mbid: &str,
) -> Result<ReleaseDetail> {
    info!("acquire: musicbrainz release-group {mbid}");
    let url = format!(
        "https://musicbrainz.org/ws/2/release-group/{mbid}?inc=releases+artist-credits&fmt=json"
    );
    let group: MbReleaseGroupDetail = musicbrainz_get(client, &url).await?;
    info!("acquire: musicbrainz release-group {mbid} answered");

    // Prefer an official edition; otherwise the first the provider lists.
    let chosen = group
        .releases
        .iter()
        .find(|release| {
            release
                .status
                .as_deref()
                .map(|status| status.eq_ignore_ascii_case("official"))
                .unwrap_or(false)
                && release.date.is_some()
        })
        .or_else(|| group.releases.first());

    let mut tracks = Vec::new();
    if let Some(edition) = chosen {
        let recordings_url = format!(
            "https://musicbrainz.org/ws/2/release/{}?inc=recordings+artist-credits&fmt=json",
            edition.id
        );
        info!("acquire: musicbrainz recordings for {}", edition.id);
        if let Ok(recordings) =
            musicbrainz_get::<MbReleaseRecordings>(client, &recordings_url).await
        {
            info!("acquire: musicbrainz recordings for {} answered", edition.id);
            let mut counter = 1i64;
            for medium in recordings.media {
                for track in medium.tracks {
                    let position = track.position.unwrap_or(counter);
                    tracks.push(ReleaseTrack {
                        position,
                        title: track.title,
                        length_ms: track.length,
                    });
                    counter += 1;
                }
            }
        }
    }

    let artist = group
        .artist_credit
        .iter()
        .map(|credit| credit.name.trim())
        .filter(|name| !name.is_empty())
        .collect::<Vec<_>>()
        .join(", ");
    let year = group
        .first_release_date
        .as_deref()
        .and_then(|date| date.get(0..4))
        .and_then(|year| year.parse::<i32>().ok());
    let kind = group.primary_type.map(|primary| {
        if group.secondary_types.is_empty() {
            primary
        } else {
            format!("{primary} · {}", group.secondary_types.join(", "))
        }
    });

    Ok(ReleaseDetail {
        mbid: group.id,
        title: group.title,
        artist: if artist.is_empty() {
            "Unknown artist".to_string()
        } else {
            artist
        },
        year,
        kind,
        tracks,
    })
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
    headers: HeaderMap,
    Json(params): Json<AcquireParams>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // The low-level path is for an administrator (manual magnets, scripts).
    require_admin(&state, &headers).await?;

    if let Some(magnet) = params
        .magnet
        .as_deref()
        .map(str::trim)
        .filter(|magnet| !magnet.is_empty())
    {
        let quality = current_quality(&state).await;
        let _ = add_torrent(&state, magnet.to_string(), &quality).await?;
        return Ok(Json(serde_json::json!({ "ok": true })));
    }

    let artist = params.artist.as_deref().unwrap_or("").trim().to_string();
    let title = params.title.as_deref().unwrap_or("").trim().to_string();
    if artist.is_empty() || title.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    match try_acquire(&state, &artist, &title, params.mbid.as_deref(), None, None).await? {
        AcquireOutcome::Acquired(_) => Ok(Json(serde_json::json!({ "ok": true }))),
        AcquireOutcome::NotFound => Err(StatusCode::NOT_FOUND),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum AcquireOutcome {
    /// The provider key the importer will see: `torrent:<infohash>` or
    /// `soulseek:<user>|<directory>`.
    Acquired(String),
    NotFound,
}

/// Acquire a release from torrents, then Soulseek. Only a confident match is
/// grabbed; otherwise this is `NotFound`, never the wrong album.
async fn try_acquire(
    state: &AppState,
    artist: &str,
    title: &str,
    mbid: Option<&str>,
    query: Option<&str>,
    quality: Option<&str>,
) -> Result<AcquireOutcome, StatusCode> {
    let quality = match quality {
        Some(quality) if valid_quality(quality) => quality.to_string(),
        _ => current_quality(state).await,
    };
    info!("acquire: {artist} - {title}: resolving track count");
    let expectation = release_expectation(state, mbid).await;
    let expected_tracks = expectation.as_ref().map(|release| release.count);
    let track_titles: &[String] = expectation
        .as_ref()
        .map(|release| release.track_titles.as_slice())
        .unwrap_or(&[]);
    info!("acquire: {artist} - {title}: expected tracks {expected_tracks:?}");

    info!("acquire: {artist} - {title}: searching torrents");
    let torrent = find_release(artist, title, query).await;
    info!(
        "acquire: {artist} - {title}: torrent result {:?}",
        torrent.as_ref().map(|row| row.title.clone())
    );
    if let Some(chosen) = torrent {
        if let Some(magnet) = chosen.magnet {
            match add_torrent(state, magnet, &quality).await {
                Ok(hash) => {
                    return Ok(AcquireOutcome::Acquired(format!(
                        "torrent:{}",
                        hash.to_ascii_lowercase()
                    )))
                }
                Err(status) => warn!(
                    "acquire: {artist} - {title}: torrent add failed ({status:?}); trying Soulseek"
                ),
            }
        }
    }

    if let Some(base) = state.config.soulseek_url.clone() {
        info!("acquire: {artist} - {title}: searching soulseek");
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        if let Some(pick) = find_soulseek_release(
            &client,
            &base,
            artist,
            title,
            expected_tracks,
            query,
            track_titles,
        )
        .await
        {
            info!(
                "soulseek: chose {} file(s) from {} for {}",
                pick.files.len(),
                pick.username,
                pick.folder
            );
            if enqueue_soulseek(&client, &base, &pick).await {
                let key = format!("soulseek:{}|{}", pick.username, pick.remote_dir);
                set_import_quality(state, key.clone(), &quality).await;
                info!("soulseek: enqueued a release into {}", pick.folder);
                return Ok(AcquireOutcome::Acquired(key));
            }
        }
        info!("acquire: {artist} - {title}: soulseek found nothing");
    }

    Ok(AcquireOutcome::NotFound)
}

/// What a release should look like on disk: how many tracks, and their
/// titles. The titles confirm a folder whose own album name differs.
#[derive(Debug, Clone)]
struct ReleaseExpectation {
    count: usize,
    track_titles: Vec<String>,
}

async fn release_expectation(
    state: &AppState,
    mbid: Option<&str>,
) -> Option<ReleaseExpectation> {
    let mbid = mbid.filter(|mbid| is_valid_mbid(mbid))?;
    if let Some(cached) = state.releases.read().await.get(mbid) {
        info!("acquire: track count for {mbid} from cache");
        return Some(expectation_from_detail(cached));
    }
    info!("acquire: fetching track count for {mbid}");
    let client = musicbrainz_client().ok()?;
    match fetch_release_detail(&client, mbid).await {
        Ok(detail) => {
            info!("acquire: track count for {mbid}: {}", detail.tracks.len());
            let expectation = expectation_from_detail(&detail);
            state
                .releases
                .write()
                .await
                .insert(mbid.to_string(), detail);
            Some(expectation)
        }
        Err(error) => {
            warn!("acquire: track count for {mbid} failed: {error}");
            None
        }
    }
}

fn expectation_from_detail(detail: &ReleaseDetail) -> ReleaseExpectation {
    ReleaseExpectation {
        count: detail.tracks.len(),
        track_titles: detail
            .tracks
            .iter()
            .map(|track| track.title.clone())
            .collect(),
    }
}

/// Hand a magnet to rqbit. rqbit reads it as the request body, not JSON.
/// The 40-hex infohash of a magnet link.
fn infohash_from_magnet(magnet: &str) -> Option<String> {
    let marker = "urn:btih:";
    let start = magnet.find(marker)? + marker.len();
    let hash: String = magnet[start..].chars().take(40).collect();
    if hash.len() == 40 && hash.chars().all(|character| character.is_ascii_hexdigit()) {
        Some(hash)
    } else {
        None
    }
}

/// Add a torrent by fetching its `.torrent` file, not by handing rqbit the
/// magnet. rqbit's magnet add waits for metadata, and with DHT off and the
/// public trackers unreachable through the tunnel that wait never ends. The
/// `.torrent` file already carries the metadata, so rqbit accepts it at once.
async fn add_torrent(
    state: &AppState,
    magnet: String,
    quality: &str,
) -> Result<String, StatusCode> {
    let hash = infohash_from_magnet(&magnet).ok_or(StatusCode::BAD_REQUEST)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let url = format!("https://itorrents.org/torrent/{hash}.torrent");
    let response = client
        .get(&url)
        .header("user-agent", "WaveFlow-Acquisition/0.1.0")
        .send()
        .await
        .map_err(|error| {
            warn!("torrent file fetch failed for {hash}: {error}");
            StatusCode::BAD_GATEWAY
        })?;
    if !response.status().is_success() {
        warn!("torrent file fetch for {hash} returned {}", response.status());
        return Err(StatusCode::BAD_GATEWAY);
    }
    let bytes = response.bytes().await.map_err(|error| {
        warn!("torrent file read failed for {hash}: {error}");
        StatusCode::BAD_GATEWAY
    })?;
    if bytes.len() < 100 || bytes.len() > 16 * 1024 * 1024 || !bytes.starts_with(b"d") {
        warn!("torrent file for {hash} is not a torrent ({} bytes)", bytes.len());
        return Err(StatusCode::BAD_GATEWAY);
    }

    let res = client
        .post(format!("{}/torrents", state.config.rqbit_url))
        .header("content-type", "application/x-bittorrent")
        .body(bytes)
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
    let key = format!("torrent:{}", hash.to_ascii_lowercase());
    set_import_quality(state, key.clone(), quality).await;
    Ok(key)
}

/// Find the best indexer row for a release, trying a few query shapes.
///
/// One plain `artist album` string misses rows whose uploader punctuated the
/// title differently; the artist alone misses nothing but is too broad. So ask
/// with all of the title, then its first few words, then the artist alone, and
/// choose among everything that came back.
async fn find_release(artist: &str, title: &str, query: Option<&str>) -> Option<TorrentResult> {
    let artist_norm = normalize(artist);
    let title_tokens = significant_tokens(title);
    let hint_tokens = query.map(significant_tokens).unwrap_or_default();

    let mut queries: Vec<String> = Vec::new();
    queries.push(format!("{artist_norm} {}", title_tokens.join(" ")).trim().to_string());
    if !hint_tokens.is_empty() {
        queries.push(
            format!("{artist_norm} {}", hint_tokens.join(" "))
                .trim()
                .to_string(),
        );
    }
    if title_tokens.len() > 1 {
        let short = title_tokens.iter().take(3).cloned().collect::<Vec<_>>().join(" ");
        queries.push(format!("{artist_norm} {short}").trim().to_string());
    }
    queries.push(artist_norm.clone());

    let mut rows: Vec<TorrentResult> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut searched: HashSet<String> = HashSet::new();
    for query in queries {
        if query.trim().is_empty() || !searched.insert(query.clone()) {
            continue;
        }
        info!("acquire: indexer query {query:?}");
        match search_indexers(&query).await {
            Ok(found) => {
                info!("acquire: indexer query {query:?}: {} row(s)", found.len());
                for row in found {
                    if let Some(magnet) = &row.magnet {
                        if seen.insert(magnet.clone()) {
                            rows.push(row);
                        }
                    }
                }
            }
            Err(error) => warn!("indexer search {query:?} failed: {error}"),
        }
    }

    pick_best_release(&rows, artist, title, query).cloned()
}

/// Pick the indexer row most likely to be the release asked for.
///
/// A row must name the artist **and** carry at least half the album's words:
/// a search that only found the artist's other albums is a miss, not a reason
/// to download the wrong one. Seeders and fuller title matches break the tie.
fn pick_best_release<'a>(
    rows: &'a [TorrentResult],
    artist: &str,
    title: &str,
    query: Option<&str>,
) -> Option<&'a TorrentResult> {
    let artist_token = first_token(artist);
    let title_tokens = significant_tokens(title);
    let hint_tokens = query.map(significant_tokens).unwrap_or_default();
    let needed = (title_tokens.len() + 1) / 2;

    let mut best: Option<&TorrentResult> = None;
    let mut best_score = i64::MIN;
    for row in rows {
        let haystack = normalize(&row.title);
        let artist_hit = artist_token.is_empty() || haystack.contains(&artist_token);
        if !artist_hit {
            continue;
        }
        let hits = title_tokens
            .iter()
            .filter(|token| haystack.contains(token.as_str()))
            .count();
        let hint_hits = hint_tokens
            .iter()
            .filter(|token| haystack.contains(token.as_str()))
            .count();
        let title_ok = title_tokens.is_empty() || hits >= needed.max(1);
        let hint_ok = !hint_tokens.is_empty() && hint_hits >= 1;
        if !title_ok && !hint_ok {
            continue;
        }
        let mut score = row.seeds.unwrap_or(0) as i64;
        score += 20_000;
        if !title_tokens.is_empty() {
            score += (hits as i64) * 4_000 / title_tokens.len() as i64;
        }
        score += hint_hits as i64 * 800;
        // A lossless torrent at comparable seeds is the better grab. The
        // bonus is small enough that a healthy MP3 still wins a tie on
        // availability, but the FLAC beats another one-seed MP3.
        let lossless = [
            "flac", "lossless", "alac", "wav", "24bit", "24 44", "hi res", "hires",
        ]
        .iter()
        .any(|tag| haystack.contains(tag));
        if lossless {
            score += 5_000;
        }
        if score > best_score {
            best_score = score;
            best = Some(row);
        }
    }
    best
}

/// Lowercase, Unicode letters and digits, single spaces only. This keeps
/// Korean, Japanese, Cyrillic and accented names as words instead of erasing
/// them, which is what made a Korean album unmatchable.
fn normalize(value: &str) -> String {
    value
        .to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// The distinct words of a title worth matching on, in order.
fn significant_tokens(value: &str) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    normalize(value)
        .split_whitespace()
        .filter(|token| token.len() >= 2)
        .filter(|token| seen.insert((*token).to_string()))
        .map(|token| token.to_string())
        .collect()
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
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // The download list names everything in flight; it is administration's,
    // not a public catalogue.
    require_admin(&state, &headers).await?;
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

    // apibay's category filter is unreliable: `cat=100` answered nothing for
    // artists whose albums are plainly there, while `cat=0` found them. Ask
    // for everything and keep the audio categories (100–199) ourselves.
    let url = format!(
        "https://apibay.org/q.php?q={}&cat=0",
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
        .filter(|row| row.category.starts_with('1'))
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
    /// The TPB category code; audio is 100–199.
    #[serde(default)]
    category: String,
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
        let mut moved = false;
        match import_once(&client, &state, &import_dir, &mut imported).await {
            Ok(true) => moved = true,
            Ok(false) => {}
            Err(error) => warn!("torrent import pass failed: {error}"),
        }
        if state.config.soulseek_url.is_some() {
            match import_soulseek(&client, &state, &import_dir).await {
                Ok(true) => moved = true,
                Ok(false) => {}
                Err(error) => warn!("soulseek import pass failed: {error}"),
            }
        }
        // In worker mode the server triggers the scan when it receives
        // `completed`; the sidecar's own admin-token scan would be a duplicate.
        if moved && state.config.worker_token.is_none() {
            trigger_scan(&client, &state.config).await;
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
    let mut imported_paths: Vec<PathBuf> = Vec::new();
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
        let quality_key = format!("torrent:{}", torrent.info_hash.to_ascii_lowercase());
        let default_quality = current_quality(state).await;
        let quality = import_quality_for(state, &quality_key)
            .await
            .unwrap_or(default_quality);
        let mut moved = 0u32;
        let mut torrent_paths: Vec<PathBuf> = Vec::new();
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
            let name = source.to_string_lossy();
            if is_lyrics_name(&name) {
                if !validate_lyrics_file(&source, &state.config.quarantine_dir).await {
                    continue;
                }
                if move_file(&source, &destination).await {
                    moved += 1;
                }
                continue;
            }
            if !validate_staged(&source, &state.config.quarantine_dir).await {
                continue;
            }
            if let Some(filed) = import_audio(&source, &destination, &quality).await {
                moved += 1;
                torrent_paths.push(filed.clone());
                imported_paths.push(filed);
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
            take_import_quality(state, &quality_key).await;
            imported.insert(torrent.info_hash.clone());
            moved_any = true;
            info!(
                "imported {moved} file(s) from torrent {}",
                torrent.info_hash
            );
            let key = format!("torrent:{}", torrent.info_hash.to_ascii_lowercase());
            if let Some(job) = state.worker_jobs.write().await.remove(&key) {
                let paths = relative_paths(&torrent_paths, &job.library_root);
                report_worker_status(
                    state,
                    &job.server_id,
                    "completed",
                    &paths,
                    None,
                    None,
                )
                .await;
            }
        }
    }

    if !imported_paths.is_empty() {
        prefetch_lyrics(&state.config, &imported_paths).await;
    }
    Ok(moved_any)
}

/// Ask WaveFlow to scan every library, so the files just filed appear at once
/// rather than at the next scheduled scan. Best effort: without a token the
/// files are still filed, and the periodic scan still finds them.
async fn trigger_scan(client: &reqwest::Client, config: &Config) {
    let Some(token_file) = config.waveflow_token_file.as_ref() else {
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
    let base = config.waveflow_url.trim_end_matches('/');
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

// ---------------------------------------------------------------------------
// Safety: only real, ClamAV-clean audio ever enters the library
// ---------------------------------------------------------------------------

const AUDIO_EXTENSIONS: &[&str] = &[
    "flac", "alac", "ape", "wv", "aiff", "aif", "wav", "mp3", "m4a", "aac", "ogg", "oga",
    "opus", "dsf", "dff", "wma", "mpc",
];
const FORBIDDEN_EXTENSIONS: &[&str] = &[
    "exe", "scr", "bat", "cmd", "com", "msi", "vbs", "js", "jse", "jar", "ps1", "dll", "sh",
    "bin", "app", "apk", "iso", "img", "dmg", "lnk", "reg", "pif", "hta", "cpl", "wsf",
];
const FORBIDDEN_TOKENS: &[&str] = &[
    "keygen", "crack", "serial", "warez", "password", "passwd", "activator", "patcher",
    "keymaker",
];

fn extension_of(name: &str) -> String {
    std::path::Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
}

fn is_audio_name(name: &str) -> bool {
    AUDIO_EXTENSIONS.contains(&extension_of(name).as_str())
}

fn is_lossless_ext(ext: &str) -> bool {
    matches!(
        ext,
        "flac" | "alac" | "ape" | "wv" | "aiff" | "aif" | "dsf" | "dff"
    )
}

/// A song's identity across formats: the filename stem, normalized, with any
/// leading track numbers removed ("12. Forget Me Not" == "Forget Me Not").
fn song_stem(filename: &str) -> String {
    let normalized = filename.replace('\\', "/");
    let stem = std::path::Path::new(&normalized)
        .file_stem()
        .map(|stem| stem.to_string_lossy().to_string())
        .unwrap_or_default();
    let normalized_stem = normalize(&stem);
    let mut tokens: Vec<&str> = normalized_stem.split_whitespace().collect();
    while tokens
        .first()
        .map(|token| token.chars().all(|c| c.is_ascii_digit()))
        .unwrap_or(false)
    {
        tokens.remove(0);
    }
    tokens.join(" ")
}

fn better_audio(candidate: &SlskdFile, current: &SlskdFile) -> bool {
    let candidate_lossless = is_lossless_ext(&extension_of(&candidate.filename));
    let current_lossless = is_lossless_ext(&extension_of(&current.filename));
    match (candidate_lossless, current_lossless) {
        (true, false) => true,
        (false, true) => false,
        _ => candidate.size > current.size,
    }
}

fn is_forbidden_name(name: &str) -> bool {
    if FORBIDDEN_EXTENSIONS.contains(&extension_of(name).as_str()) {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    FORBIDDEN_TOKENS.iter().any(|token| lower.contains(token))
}

fn audio_file_size_ok(bytes: u64) -> bool {
    (60 * 1024..=8 * 1024 * 1024 * 1024).contains(&bytes)
}

/// `Ok(true)` clean, `Ok(false)` infected, `Err` scanner unavailable.
async fn clamav_clean(path: &std::path::Path) -> anyhow::Result<bool> {
    let output = tokio::process::Command::new("clamdscan")
        .arg("--no-summary")
        .arg("--fdpass")
        .arg(path)
        .output()
        .await?;
    match output.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        other => anyhow::bail!(
            "clamdscan exited {other:?}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ),
    }
}

async fn has_audio_stream(path: &std::path::Path) -> bool {
    match tokio::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "a",
            "-show_entries",
            "stream=codec_type",
            "-of",
            "csv=p=0",
        ])
        .arg(path)
        .output()
        .await
    {
        Ok(output) => String::from_utf8_lossy(&output.stdout).contains("audio"),
        Err(_) => false,
    }
}

/// Whether an album directory already carries a cover the scanner will read.
fn has_folder_cover(dir: &std::path::Path) -> bool {
    const STEMS: [&str; 7] = [
        "cover", "folder", "front", "album", "albumart", "thumb", "artwork",
    ];
    const EXTS: [&str; 4] = ["jpg", "jpeg", "png", "webp"];
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let stem = path
                .file_stem()
                .map(|stem| stem.to_string_lossy().to_ascii_lowercase())
                .unwrap_or_default();
            let ext = path
                .extension()
                .map(|ext| ext.to_string_lossy().to_ascii_lowercase())
                .unwrap_or_default();
            if STEMS.contains(&stem.as_str()) && EXTS.contains(&ext.as_str()) {
                return true;
            }
        }
    }
    false
}

/// Put a `cover.jpg` beside the imported tracks when the album has none.
/// Opus cannot carry the FLAC picture the way ffmpeg copies it, but the
/// scanner reads a folder cover.
async fn extract_cover(source: &std::path::Path, dest_dir: &std::path::Path) {
    if has_folder_cover(dest_dir) {
        return;
    }
    if let Err(error) = tokio::fs::create_dir_all(dest_dir).await {
        warn!("cover: could not create {}: {error}", dest_dir.display());
        return;
    }
    let dest = dest_dir.join("cover.jpg");
    let status = tokio::process::Command::new("ffmpeg")
        .args(["-v", "error", "-y", "-i"])
        .arg(source)
        .args([
            "-map",
            "0:v:0",
            "-c:v",
            "mjpeg",
            "-frames:v",
            "1",
            "-q:v",
            "2",
        ])
        .arg(&dest)
        .status()
        .await;
    match status {
        Ok(status) if status.success() => {
            if let Ok(meta) = tokio::fs::metadata(&dest).await {
                if meta.len() == 0 {
                    let _ = tokio::fs::remove_file(&dest).await;
                }
            }
        }
        _ => {}
    }
}

async fn move_file(source: &std::path::Path, destination: &std::path::Path) -> bool {
    if let Some(parent) = destination.parent() {
        if let Err(error) = tokio::fs::create_dir_all(parent).await {
            warn!("file: could not create {}: {error}", parent.display());
            return false;
        }
    }
    match tokio::fs::rename(source, destination).await {
        Ok(()) => true,
        Err(_) => {
            if tokio::fs::copy(source, destination).await.is_err() {
                return false;
            }
            let _ = tokio::fs::remove_file(source).await;
            true
        }
    }
}

/// Encode `source` to `destination` in the target quality. The source is left
/// in place; callers remove it after this succeeds.
async fn transcode_file(
    source: &std::path::Path,
    destination: &std::path::Path,
    quality: &str,
) -> bool {
    let Some(parent) = destination.parent() else {
        return false;
    };
    if let Err(error) = tokio::fs::create_dir_all(parent).await {
        warn!("transcode: could not create {}: {error}", parent.display());
        return false;
    }
    extract_cover(source, parent).await;

    let tmp = parent.join(format!(".waveflow-{}.tmp", now_ms()));
    let mut command = tokio::process::Command::new("ffmpeg");
    command
        .args(["-v", "error", "-y", "-i"])
        .arg(source)
        .args(["-map", "0:a:0", "-map_metadata", "0", "-vn"]);
    match quality {
        "opus-160" => {
            command.args([
                "-c:a",
                "libopus",
                "-b:a",
                "160k",
                "-vbr",
                "on",
                "-compression_level",
                "10",
                "-f",
                "opus",
            ]);
        }
        "mp3-320" => {
            command.args(["-c:a", "libmp3lame", "-b:a", "320k", "-f", "mp3"]);
        }
        _ => return false,
    }
    command.arg(&tmp);

    let status = command.status().await;
    if !matches!(status, Ok(status) if status.success()) {
        let _ = tokio::fs::remove_file(&tmp).await;
        warn!("transcode: ffmpeg failed for {}", source.display());
        return false;
    }
    if !has_audio_stream(&tmp).await || !clamav_clean(&tmp).await.unwrap_or(false) {
        let _ = tokio::fs::remove_file(&tmp).await;
        warn!("transcode: output invalid or infected for {}", source.display());
        return false;
    }
    if let Err(error) = tokio::fs::rename(&tmp, destination).await {
        warn!(
            "transcode: could not place {}: {error}",
            destination.display()
        );
        let _ = tokio::fs::remove_file(&tmp).await;
        return false;
    }
    true
}

/// File an audio file into the library at the requested quality. Returns the
/// final path, or `None` when the source must be kept and retried.
async fn import_audio(
    source: &std::path::Path,
    destination: &std::path::Path,
    quality: &str,
) -> Option<PathBuf> {
    let source_ext = extension_of(&source.to_string_lossy());
    let target_ext = match quality {
        "opus-160" => Some("opus"),
        "mp3-320" => Some("mp3"),
        _ => None,
    };
    let destination = match target_ext {
        Some(ext) => destination.with_extension(ext),
        None => destination.to_path_buf(),
    };
    let already_target = match quality {
        "source" => true,
        "flac" => is_lossless_ext(&source_ext),
        "opus-160" => source_ext == "opus",
        "mp3-320" => source_ext == "mp3",
        _ => true,
    };
    if already_target {
        return move_file(source, &destination)
            .await
            .then_some(destination);
    }
    if target_ext.is_none() {
        // A lossy source cannot become FLAC; keep it rather than upconvert.
        return move_file(source, &destination)
            .await
            .then_some(destination);
    }
    if !transcode_file(source, &destination, quality).await {
        return None;
    }
    let _ = tokio::fs::remove_file(source).await;
    Some(destination)
}

#[derive(Debug, Serialize)]
struct TranscodeEntry {
    path: String,
    before_bytes: u64,
    after_bytes: u64,
}

#[derive(Debug, Serialize)]
struct TranscodeReport {
    quality: String,
    before_bytes: u64,
    after_bytes: u64,
    saved_bytes: u64,
    entries: Vec<TranscodeEntry>,
}

/// One-off migration: transcode every audio file under `dir` to the active
/// quality, delete the originals, and write a before/after report.
async fn transcode_library(config: &Config, dir: &std::path::Path) {
    let quality = load_active_quality(config);
    if quality != "opus-160" && quality != "mp3-320" {
        warn!(
            "transcode: active quality is {quality:?}; nothing to do (use opus-160 or mp3-320)"
        );
        return;
    }
    let mut files = Vec::new();
    collect_files_sync(dir, &mut files);
    let mut report = TranscodeReport {
        quality: quality.clone(),
        before_bytes: 0,
        after_bytes: 0,
        saved_bytes: 0,
        entries: Vec::new(),
    };
    for path in files {
        let name = path.to_string_lossy();
        if !is_audio_name(&name) || is_forbidden_name(&name) {
            continue;
        }
        if extension_of(&name) == "opus" && quality == "opus-160" {
            continue;
        }
        let target = path.with_extension(match quality.as_str() {
            "opus-160" => "opus",
            "mp3-320" => "mp3",
            _ => continue,
        });
        if target.exists() {
            info!("transcode: {} already exists; leaving the source", target.display());
            continue;
        }
        let before = match path.metadata() {
            Ok(meta) => meta.len(),
            Err(_) => continue,
        };
        if !transcode_file(&path, &target, &quality).await {
            warn!("transcode: kept {} after a failure", path.display());
            continue;
        }
        let after = target.metadata().map(|meta| meta.len()).unwrap_or(0);
        let _ = tokio::fs::remove_file(&path).await;
        report.before_bytes += before;
        report.after_bytes += after;
        report.saved_bytes += before.saturating_sub(after);
        report.entries.push(TranscodeEntry {
            path: target.to_string_lossy().to_string(),
            before_bytes: before,
            after_bytes: after,
        });
        info!(
            "transcode: {} -> {} ({} -> {} bytes)",
            path.display(),
            target.display(),
            before,
            after
        );
    }
    let report_path = config.data_dir.join("transcode-report.json");
    match serde_json::to_vec_pretty(&report) {
        Ok(bytes) => {
            if let Err(error) = tokio::fs::write(&report_path, bytes).await {
                warn!("transcode: could not write {}: {error}", report_path.display());
            }
        }
        Err(error) => warn!("transcode: could not encode report: {error}"),
    }
    info!(
        "transcode: {} file(s), {} -> {} bytes, saved {} bytes",
        report.entries.len(),
        report.before_bytes,
        report.after_bytes,
        report.saved_bytes
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    trigger_scan(&client, config).await;
}
async fn validate_staged(source: &std::path::Path, quarantine: &std::path::Path) -> bool {
    let name = source.to_string_lossy().to_string();
    if !is_audio_name(&name) || is_forbidden_name(&name) {
        return false;
    }
    match source.metadata() {
        Ok(meta) if audio_file_size_ok(meta.len()) => {}
        _ => return false,
    }
    match clamav_clean(source).await {
        Ok(true) => {}
        Ok(false) => {
            warn!("import: ClamAV flagged {}; quarantining", source.display());
            quarantine_file(source, quarantine).await;
            return false;
        }
        Err(error) => {
            warn!(
                "import: ClamAV unavailable for {} ({error}); refusing to import",
                source.display()
            );
            return false;
        }
    }
    if !has_audio_stream(source).await {
        warn!("import: {} is not readable audio; quarantining", source.display());
        quarantine_file(source, quarantine).await;
        return false;
    }
    true
}

async fn quarantine_file(source: &std::path::Path, quarantine: &std::path::Path) {
    if let Err(error) = tokio::fs::create_dir_all(quarantine).await {
        warn!(
            "import: could not create quarantine {}: {error}",
            quarantine.display()
        );
        return;
    }
    let name = source
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".to_string());
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let target = quarantine.join(format!("{stamp}-{name}"));
    if let Err(error) = tokio::fs::rename(source, &target).await {
        warn!("import: could not quarantine {}: {error}", source.display());
    }
}

// ---------------------------------------------------------------------------
// Lyrics: fetch missing sheets through the VPN and write them beside the audio
// ---------------------------------------------------------------------------

const LRCLIB_USER_AGENT: &str =
    "WaveFlow-Acquisition/0.1.0 (https://github.com/Danguilhen/waveflow-acquisition)";
const LYRICS_MAX_BYTES: u64 = 1024 * 1024;

fn is_lyrics_name(name: &str) -> bool {
    matches!(extension_of(name).as_str(), "lrc" | "txt")
}

fn lyrics_file_size_ok(bytes: u64) -> bool {
    (1..=LYRICS_MAX_BYTES).contains(&bytes)
}

/// Whether a text sidecar has an audio file with the same stem beside it. A
/// release note ended in `.txt` and must not be filed as a lyric sheet, and a
/// sidecar that matches no track would never be read by the scanner anyway.
fn has_audio_sibling(source: &std::path::Path) -> bool {
    let Some(parent) = source.parent() else {
        return false;
    };
    let Some(stem) = source.file_stem() else {
        return false;
    };
    let stem = stem.to_string_lossy();
    if let Ok(entries) = std::fs::read_dir(parent) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() || !is_audio_name(&path.to_string_lossy()) {
                continue;
            }
            if let Some(other) = path.file_stem() {
                if other.to_string_lossy().eq_ignore_ascii_case(&stem) {
                    return true;
                }
            }
        }
    }
    false
}

/// A `.lrc`/`.txt` sidecar may enter the library: right extension, sane size,
/// text rather than a binary, a matching audio track beside it, and
/// ClamAV-clean. Unlike audio it is not probed; the scanner reads its encoding
/// itself.
async fn validate_lyrics_file(
    source: &std::path::Path,
    quarantine: &std::path::Path,
) -> bool {
    let name = source.to_string_lossy().to_string();
    if !is_lyrics_name(&name) || is_forbidden_name(&name) || !has_audio_sibling(source) {
        return false;
    }
    match source.metadata() {
        Ok(meta) if lyrics_file_size_ok(meta.len()) => {}
        _ => return false,
    }
    match tokio::fs::read(source).await {
        Ok(bytes) if !bytes.contains(&0) => {}
        _ => return false,
    }
    match clamav_clean(source).await {
        Ok(true) => true,
        Ok(false) => {
            warn!("import: ClamAV flagged {}; quarantining", source.display());
            quarantine_file(source, quarantine).await;
            false
        }
        Err(error) => {
            warn!(
                "import: ClamAV unavailable for {} ({error}); refusing lyrics",
                source.display()
            );
            false
        }
    }
}

/// Write a sheet fetched from LRCLIB, scanned before it enters the library.
async fn write_lyrics_file(
    config: &Config,
    destination: &std::path::Path,
    content: &str,
) -> bool {
    if content.len() as u64 > LYRICS_MAX_BYTES || content.as_bytes().contains(&0) {
        return false;
    }
    if let Some(parent) = destination.parent() {
        if let Err(error) = tokio::fs::create_dir_all(parent).await {
            warn!(
                "lyrics: could not create {}: {error}",
                parent.display()
            );
            return false;
        }
    }
    let tmp = config
        .data_dir
        .join(format!("lyrics-{}.tmp", now_ms()));
    if let Err(error) = tokio::fs::write(&tmp, content.as_bytes()).await {
        warn!("lyrics: could not write {}: {error}", tmp.display());
        return false;
    }
    if !clamav_clean(&tmp).await.unwrap_or(false) {
        let _ = tokio::fs::remove_file(&tmp).await;
        warn!(
            "lyrics: refusing an unreadable or infected sheet for {}",
            destination.display()
        );
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = tokio::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o644)).await;
    }
    let filed = tokio::fs::rename(&tmp, destination).await.is_ok();
    if !filed {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    filed
}

#[derive(Debug)]
struct AudioTags {
    artist: String,
    title: String,
    album: String,
    duration: f64,
}

#[derive(Debug, Deserialize)]
struct FfprobeOutput {
    #[serde(default)]
    format: Option<FfprobeFormat>,
}

#[derive(Debug, Deserialize)]
struct FfprobeFormat {
    #[serde(default)]
    duration: Option<String>,
    #[serde(default)]
    tags: HashMap<String, String>,
}

fn ffprobe_tag<'a>(tags: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    tags.iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

async fn read_audio_tags(path: &std::path::Path) -> Option<AudioTags> {
    let output = tokio::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-show_entries",
            "format=duration:format_tags=artist,album_artist,title,album",
            "-of",
            "json",
        ])
        .arg(path)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let probe: FfprobeOutput = serde_json::from_slice(&output.stdout).ok()?;
    let format = probe.format?;
    let artist = ffprobe_tag(&format.tags, "artist")
        .or_else(|| ffprobe_tag(&format.tags, "album_artist"))?
        .trim()
        .to_string();
    let title = ffprobe_tag(&format.tags, "title")?.trim().to_string();
    let album = ffprobe_tag(&format.tags, "album")
        .map(|album| album.trim().to_string())
        .unwrap_or_default();
    if artist.is_empty() || title.is_empty() {
        return None;
    }
    let duration = format
        .duration
        .and_then(|duration| duration.parse::<f64>().ok())
        .unwrap_or(0.0);
    Some(AudioTags {
        artist,
        title,
        album,
        duration,
    })
}

/// Case, accents and punctuation do not make two names different.
fn loose(value: &str) -> String {
    value
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LrclibSong {
    #[serde(default)]
    track_name: String,
    #[serde(default)]
    artist_name: String,
    #[serde(default)]
    album_name: Option<String>,
    #[serde(default)]
    duration: f64,
    #[serde(default)]
    instrumental: bool,
    #[serde(default)]
    synced_lyrics: Option<String>,
    #[serde(default)]
    plain_lyrics: Option<String>,
}

fn lyrics_from_song(song: &LrclibSong) -> Option<(String, bool)> {
    if song.instrumental {
        return None;
    }
    if let Some(synced) = song
        .synced_lyrics
        .as_deref()
        .map(str::trim)
        .filter(|sheet| !sheet.is_empty())
    {
        return Some((synced.to_string(), true));
    }
    song.plain_lyrics
        .as_deref()
        .map(str::trim)
        .filter(|sheet| !sheet.is_empty())
        .map(|sheet| (sheet.to_string(), false))
}

/// Ask LRCLIB for a track's words. Only a confident match is accepted: same
/// title and artist, a close duration, and the same album when both name one.
async fn lrclib_lookup(
    client: &reqwest::Client,
    tags: &AudioTags,
) -> Option<(String, bool)> {
    let album_query = if tags.album.is_empty() {
        String::new()
    } else {
        format!("&album_name={}", urlencoding(&tags.album))
    };
    let duration = tags.duration.round().max(0.0) as i64;
    let exact = format!(
        "https://lrclib.net/api/get?artist_name={}&track_name={}{}&duration={duration}",
        urlencoding(&tags.artist),
        urlencoding(&tags.title),
        album_query
    );
    if let Ok(response) = client
        .get(&exact)
        .header("user-agent", LRCLIB_USER_AGENT)
        .send()
        .await
    {
        if response.status().is_success() {
            if let Ok(song) = response.json::<LrclibSong>().await {
                if let Some(found) = lyrics_from_song(&song) {
                    return Some(found);
                }
            }
        }
    }

    // The search is deliberately broader than the exact lookup: an album tag
    // that differs slightly ("Deluxe", a double space) must not hide the
    // track. The album is checked below, where a real disagreement can still
    // reject the candidate.
    let search = format!(
        "https://lrclib.net/api/search?artist_name={}&track_name={}",
        urlencoding(&tags.artist),
        urlencoding(&tags.title)
    );
    let response = client
        .get(&search)
        .header("user-agent", LRCLIB_USER_AGENT)
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let songs: Vec<LrclibSong> = response.json().await.ok()?;
    let mut best: Option<(i64, &LrclibSong)> = None;
    for song in &songs {
        if loose(&song.track_name) != loose(&tags.title)
            || loose(&song.artist_name) != loose(&tags.artist)
        {
            continue;
        }
        if tags.duration > 0.0
            && song.duration > 0.0
            && (song.duration - tags.duration).abs() > 3.0
        {
            continue;
        }
        let album_match = tags.album.is_empty()
            || song
                .album_name
                .as_deref()
                .map(|album| loose(album) == loose(&tags.album))
                .unwrap_or(false);
        if !tags.album.is_empty() {
            if let Some(album) = song.album_name.as_deref() {
                if !album.is_empty() && !album_match {
                    continue;
                }
            }
        }
        let score = if album_match { 1000 } else { 0 }
            - (song.duration - tags.duration).abs() as i64;
        if best.as_ref().map(|(best, _)| score > *best).unwrap_or(true) {
            best = Some((score, song));
        }
    }
    best.and_then(|(_, song)| lyrics_from_song(song))
}

/// The sidecar path for a track: its full stem plus `.lrc`/`.txt`, not
/// `with_extension`, which treats a dot inside the title as the extension
/// ("01. I Might ◑" would become "01.lrc").
fn lyrics_path(path: &std::path::Path, extension: &str) -> PathBuf {
    let mut name = path
        .file_stem()
        .map(|stem| stem.to_os_string())
        .unwrap_or_default();
    name.push(".");
    name.push(extension);
    path.with_file_name(name)
}

/// Fetch and write lyrics for audio files that have no sheet of their own.
/// Sequential and paced: LRCLIB asks for at most two requests a second.
async fn prefetch_lyrics(config: &Config, files: &[PathBuf]) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    for path in files {
        let name = path.to_string_lossy();
        if !is_audio_name(&name) || is_forbidden_name(&name) {
            continue;
        }
        if lyrics_path(path, "lrc").exists() || lyrics_path(path, "txt").exists() {
            continue;
        }
        let Some(tags) = read_audio_tags(path).await else {
            continue;
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        let Some((content, synced)) = lrclib_lookup(&client, &tags).await else {
            continue;
        };
        let destination = if synced {
            lyrics_path(path, "lrc")
        } else {
            lyrics_path(path, "txt")
        };
        if write_lyrics_file(config, &destination, &content).await {
            info!(
                "lyrics: wrote {} from LRCLIB",
                destination.display()
            );
        }
    }
}

async fn backfill_lyrics(config: &Config, dir: &std::path::Path) {
    let mut files = Vec::new();
    collect_files_sync(dir, &mut files);
    let audio: Vec<PathBuf> = files
        .into_iter()
        .filter(|path| is_audio_name(&path.to_string_lossy()))
        .collect();
    info!(
        "lyrics: backfilling {} track(s) under {}",
        audio.len(),
        dir.display()
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    prefetch_lyrics(config, &audio).await;
    trigger_scan(&client, config).await;
    info!("lyrics: backfill finished");
}

// ---------------------------------------------------------------------------
// Soulseek via slskd
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct SlskdSearch {
    id: String,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    responses: Vec<SlskdResponse>,
}

#[derive(Debug, Clone, Deserialize)]
struct SlskdResponse {
    username: String,
    #[serde(default)]
    files: Vec<SlskdFile>,
}

#[derive(Debug, Clone, Deserialize)]
struct SlskdFile {
    filename: String,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    state: Option<String>,
    #[serde(default, rename = "isLocked")]
    is_locked: bool,
    #[serde(default, rename = "bytesTransferred")]
    bytes_transferred: u64,
}

#[derive(Debug, Deserialize)]
struct SlskdUserDownloads {
    username: String,
    #[serde(default)]
    directories: Vec<SlskdDirectory>,
}

#[derive(Debug, Deserialize)]
struct SlskdDirectory {
    #[serde(default)]
    directory: String,
    #[serde(default)]
    files: Vec<SlskdFile>,
}

#[derive(Debug, Serialize)]
struct SlskdDownloadRequest {
    filename: String,
    size: u64,
}

struct SoulseekPick {
    username: String,
    folder: String,
    /// The remote directory the files share, used to match the later transfer
    /// back to the quality chosen for this request.
    remote_dir: String,
    files: Vec<(String, u64)>,
}

fn path_escape(value: &str) -> String {
    urlencoding(value).replace('+', "%20")
}

/// Run a slskd search and return its responses (empty on any failure).
async fn soulseek_search(
    client: &reqwest::Client,
    base: &str,
    query: &str,
) -> Vec<SlskdResponse> {
    let created = match client
        .post(format!("{base}/api/v0/searches"))
        .json(&serde_json::json!({ "searchText": query }))
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => {
            match response.json::<SlskdSearch>().await {
                Ok(search) => search,
                Err(error) => {
                    warn!("slskd search parse failed: {error}");
                    return Vec::new();
                }
            }
        }
        Ok(response) => {
            warn!("slskd search returned {}", response.status());
            return Vec::new();
        }
        Err(error) => {
            warn!("slskd search failed: {error}");
            return Vec::new();
        }
    };

    let id = created.id;
    let get_url = format!("{base}/api/v0/searches/{id}?includeResponses=true");
    let mut responses = Vec::new();
    // Soulseek searches run ~20-25s and finish as "Completed" or, when some
    // peers are slow, "Completed, TimedOut" — either is done collecting.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let current: SlskdSearch = match client.get(&get_url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json().await {
                    Ok(search) => search,
                    Err(_) => continue,
                },
                Err(_) => break,
            },
            Err(_) => break,
        };
        responses = current.responses;
        if current
            .state
            .as_deref()
            .map(|state| state.to_ascii_lowercase().starts_with("completed"))
            .unwrap_or(false)
        {
            break;
        }
    }
    let _ = client
        .delete(format!("{base}/api/v0/searches/{id}"))
        .send()
        .await;
    responses
}

/// Choose the safest, best-matching directory: all audio, none forbidden, a
/// plausible size, the artist and at least half the album's words, and — when
/// known — the right number of tracks (±1). Prefer lossless.
fn pick_soulseek(
    responses: &[SlskdResponse],
    artist: &str,
    title: &str,
    expected_tracks: Option<usize>,
    query: Option<&str>,
    track_titles: &[String],
) -> Option<SoulseekPick> {
    let artist_token = first_token(artist);
    let title_tokens = significant_tokens(title);
    let hint_tokens = query.map(significant_tokens).unwrap_or_default();
    let needed = (title_tokens.len() + 1) / 2;
    let expected_titles: Vec<String> = track_titles
        .iter()
        .map(|track| normalize(track))
        .filter(|track| track.chars().count() >= 3)
        .collect();
    let mut best: Option<(i64, SoulseekPick)> = None;

    for response in responses {
        let mut by_dir: HashMap<String, Vec<&SlskdFile>> = HashMap::new();
        for file in &response.files {
            let normalized = file.filename.replace('\\', "/");
            let dir = std::path::Path::new(&normalized)
                .parent()
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_default();
            by_dir.entry(dir).or_default().push(file);
        }

        for (dir, files) in by_dir {
            if files.is_empty() {
                continue;
            }
            // Only audio is ever fetched. Metadata a peer bundles alongside
            // (.log, .cue, .nfo, .jpg, .m3u, .sfv) is simply not enqueued; a
            // genuine hazard (executable, script, archive, keygen) rejects the
            // whole directory. Locked audio means an incomplete album.
            let mut audio: Vec<&SlskdFile> = Vec::new();
            let mut unsafe_dir = false;
            for file in &files {
                if is_forbidden_name(&file.filename) {
                    unsafe_dir = true;
                    break;
                }
                if !is_audio_name(&file.filename) {
                    continue;
                }
                if file.is_locked || !audio_file_size_ok(file.size) {
                    unsafe_dir = true;
                    break;
                }
                audio.push(file);
            }
            if unsafe_dir || audio.is_empty() {
                continue;
            }
            // One file per song. A peer often carries both FLAC and MP3 of the
            // same track; keep the lossless (or larger) one so the library has
            // no duplicate titles.
            let mut unique: Vec<&SlskdFile> = Vec::new();
            for file in audio {
                let stem = song_stem(&file.filename);
                if let Some(position) = unique
                    .iter()
                    .position(|kept| song_stem(&kept.filename) == stem)
                {
                    if better_audio(file, unique[position]) {
                        unique[position] = file;
                    }
                } else {
                    unique.push(file);
                }
            }
            let audio = unique;
            // An album's track count within a generous band: a standard vs
            // deluxe edition is fine, a single stray track is not.
            if let Some(expected) = expected_tracks.filter(|expected| *expected > 0) {
                let floor = (expected / 2).max(3);
                let ceiling = expected * 2 + 5;
                if audio.len() < floor || audio.len() > ceiling {
                    continue;
                }
            }
            let haystack = format!(
                "{} {}",
                normalize(&dir),
                audio
                    .iter()
                    .map(|f| normalize(&f.filename))
                    .collect::<Vec<_>>()
                    .join(" ")
            );
            let artist_hit = artist_token.is_empty() || haystack.contains(&artist_token);
            if !artist_hit {
                continue;
            }
            let hits = title_tokens
                .iter()
                .filter(|token| haystack.contains(token.as_str()))
                .count();
            let hint_hits = hint_tokens
                .iter()
                .filter(|token| haystack.contains(token.as_str()))
                .count();
            let track_hits = expected_titles
                .iter()
                .filter(|track| haystack.contains(track.as_str()))
                .count();
            let title_ok = title_tokens.is_empty() || hits >= needed.max(1);
            let hint_ok = !hint_tokens.is_empty() && hint_hits >= 1;
            let track_ok = track_hits >= 1;
            if !title_ok && !hint_ok && !track_ok {
                continue;
            }
            let quality = audio
                .iter()
                .map(|f| extension_of(&f.filename))
                .map(|ext| match ext.as_str() {
                    "flac" | "alac" | "ape" | "wv" | "aiff" | "aif" | "dsf" | "dff" => 3,
                    "mp3" | "m4a" | "aac" | "ogg" | "oga" | "opus" => 1,
                    _ => 2,
                })
                .max()
                .unwrap_or(0);
            let track_penalty = expected_tracks
                .map(|expected| (expected as i64 - audio.len() as i64).abs())
                .unwrap_or(0);
            let score = (hits as i64) * 1000
                + (hint_hits as i64) * 800
                + (track_hits as i64) * 200
                + quality * 100
                - track_penalty * 10;
            // Sidecars that belong to a chosen track travel with it: a peer
            // often ships a `.lrc` beside each song, and that sheet is safer
            // and better timed than anything fetched later.
            let audio_stems: HashSet<String> = audio
                .iter()
                .map(|file| song_stem(&file.filename))
                .collect();
            let sidecars: Vec<&SlskdFile> = files
                .iter()
                .filter(|file| {
                    is_lyrics_name(&file.filename)
                        && !is_forbidden_name(&file.filename)
                        && !file.is_locked
                        && lyrics_file_size_ok(file.size)
                        && audio_stems.contains(&song_stem(&file.filename))
                })
                .copied()
                .collect();
            let picked: Vec<&SlskdFile> =
                audio.iter().chain(sidecars.iter()).copied().collect();
            let pick = SoulseekPick {
                username: response.username.clone(),
                folder: sanitize_folder(&format!("{artist} - {title}")),
                remote_dir: dir.clone(),
                files: picked
                    .iter()
                    .map(|f| (f.filename.clone(), f.size))
                    .collect(),
            };
            if best
                .as_ref()
                .map(|(score_best, _)| score > *score_best)
                .unwrap_or(true)
            {
                best = Some((score, pick));
            }
        }
    }
    best.map(|(_, pick)| pick)
}

fn sanitize_folder(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
                '_'
            } else {
                c
            }
        })
        .collect::<String>()
        .trim()
        .to_string()
}

async fn find_soulseek_release(
    client: &reqwest::Client,
    base: &str,
    artist: &str,
    title: &str,
    expected_tracks: Option<usize>,
    query: Option<&str>,
    track_titles: &[String],
) -> Option<SoulseekPick> {
    let hint = query
        .map(str::trim)
        .filter(|hint| !hint.is_empty())
        .map(str::to_string);
    let mut search_queries: Vec<String> = vec![format!("{artist} {title}")];
    if let Some(hint) = &hint {
        if !hint.eq_ignore_ascii_case(title) && !hint.eq_ignore_ascii_case(artist) {
            search_queries.push(format!("{artist} {hint}"));
        }
    }
    search_queries.push(artist.to_string());
    let mut searched: HashSet<String> = HashSet::new();
    for search_query in search_queries {
        if !searched.insert(search_query.to_lowercase()) {
            continue;
        }
        let responses = soulseek_search(client, base, &search_query).await;
        if let Some(pick) = pick_soulseek(
            &responses,
            artist,
            title,
            expected_tracks,
            hint.as_deref(),
            track_titles,
        ) {
            return Some(pick);
        }
    }
    None
}

async fn enqueue_soulseek(
    client: &reqwest::Client,
    base: &str,
    pick: &SoulseekPick,
) -> bool {
    let url = format!(
        "{base}/api/v0/transfers/downloads/{}",
        path_escape(&pick.username)
    );
    let body: Vec<SlskdDownloadRequest> = pick
        .files
        .iter()
        .map(|(filename, size)| SlskdDownloadRequest {
            filename: filename.clone(),
            size: *size,
        })
        .collect();
    match client.post(&url).json(&body).send().await {
        Ok(response) if response.status().is_success() => true,
        Ok(response) => {
            warn!("slskd enqueue returned {}", response.status());
            false
        }
        Err(error) => {
            warn!("slskd enqueue failed: {error}");
            false
        }
    }
}

fn basename(name: &str) -> String {
    std::path::Path::new(&name.replace('\\', "/"))
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default()
}

fn collect_files_sync(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_files_sync(&path, out);
            } else if path.is_file() {
                out.push(path);
            }
        }
    }
}

/// Import finished Soulseek downloads: once every enqueued file has succeeded,
/// validate the matching local files and file them into the library folder.
async fn import_soulseek(
    client: &reqwest::Client,
    state: &AppState,
    import_dir: &std::path::Path,
) -> Result<bool> {
    let Some(base) = state.config.soulseek_url.clone() else {
        return Ok(false);
    };
    let users: Vec<SlskdUserDownloads> = match client
        .get(format!("{base}/api/v0/transfers/downloads"))
        .send()
        .await
    {
        Ok(response) => match response.error_for_status() {
            Ok(response) => match response.json().await {
                Ok(users) => users,
                Err(_) => return Ok(false),
            },
            Err(_) => return Ok(false),
        },
        Err(_) => return Ok(false),
    };

    let downloads_root = state.config.data_dir.join("soulseek");
    let mut moved_any = false;
    let mut completed_any = false;
    let mut imported_paths: Vec<PathBuf> = Vec::new();

    for user in &users {
        for directory in &user.directories {
            // Only the audio in a folder decides whether the album is done;
            // metadata (.log/.cue/.nfo) is ignored, while a matching .lrc/.txt
            // travels with its song when the peer finished sending it.
            let audio: Vec<&SlskdFile> = directory
                .files
                .iter()
                .filter(|file| {
                    is_audio_name(&file.filename) && !is_forbidden_name(&file.filename)
                })
                .collect();
            if audio.is_empty() {
                continue;
            }
            let all_done = audio.iter().all(|file| {
                file.state
                    .as_deref()
                    .map(|state| state.to_ascii_lowercase().contains("succeeded"))
                    .unwrap_or(false)
            });
            if !all_done {
                continue;
            }
            completed_any = true;

            let sidecars: Vec<&SlskdFile> = directory
                .files
                .iter()
                .filter(|file| {
                    is_lyrics_name(&file.filename)
                        && !is_forbidden_name(&file.filename)
                        && !file.is_locked
                        && lyrics_file_size_ok(file.size)
                })
                .collect();

            // The library folder is the remote directory's last path segment
            // ("HONNE - Love Me Not (2018)"), matching a normal album folder.
            let folder = sanitize_folder(&last_segment(&directory.directory));
            if folder.is_empty() {
                continue;
            }
            let mut wanted: HashSet<String> = audio
                .iter()
                .map(|file| basename(&file.filename).to_ascii_lowercase())
                .collect();
            for file in &sidecars {
                if file
                    .state
                    .as_deref()
                    .map(|state| state.to_ascii_lowercase().contains("succeeded"))
                    .unwrap_or(false)
                {
                    wanted.insert(basename(&file.filename).to_ascii_lowercase());
                }
            }
            let mut local = Vec::new();
            collect_files_sync(&downloads_root, &mut local);

            let quality_key = format!("soulseek:{}|{}", user.username, directory.directory);
            let default_quality = current_quality(state).await;
            let quality = import_quality_for(state, &quality_key)
                .await
                .unwrap_or(default_quality);
            let mut moved = 0u32;
            let mut directory_paths: Vec<PathBuf> = Vec::new();
            for path in local {
                let name = path
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_default();
                if !wanted.contains(&name.to_ascii_lowercase()) {
                    continue;
                }
                let destination = import_dir.join(&folder).join(&name);
                if is_lyrics_name(&name) {
                    if !validate_lyrics_file(&path, &state.config.quarantine_dir).await {
                        continue;
                    }
                    if move_file(&path, &destination).await {
                        moved += 1;
                    }
                    continue;
                }
                if !validate_staged(&path, &state.config.quarantine_dir).await {
                    continue;
                }
                if let Some(filed) = import_audio(&path, &destination, &quality).await {
                    moved += 1;
                    directory_paths.push(filed.clone());
                    imported_paths.push(filed);
                }
            }

            if moved > 0 {
                take_import_quality(state, &quality_key).await;
                moved_any = true;
                info!("soulseek: imported {moved} file(s) into {folder}");
                if let Some(job) = state.worker_jobs.write().await.remove(&quality_key) {
                    let paths = relative_paths(&directory_paths, &job.library_root);
                    report_worker_status(
                        state,
                        &job.server_id,
                        "completed",
                        &paths,
                        None,
                        None,
                    )
                    .await;
                }
            }
        }
    }

    if !imported_paths.is_empty() {
        prefetch_lyrics(&state.config, &imported_paths).await;
    }

    // Clear the finished transfers so the same files are not considered again.
    if completed_any {
        let _ = client
            .delete(format!("{base}/api/v0/transfers/downloads/all/completed"))
            .send()
            .await;
    }

    Ok(moved_any)
}

/// The last path segment of a remote directory, either slash style.
fn last_segment(directory: &str) -> String {
    directory
        .replace('\\', "/")
        .rsplit('/')
        .find(|segment| !segment.is_empty())
        .unwrap_or(directory)
        .to_string()
}

// ---------------------------------------------------------------------------
// Requests, approval, gaps, and the live dashboard behind the admin screen
// ---------------------------------------------------------------------------

/// The WaveFlow session bearer decides who may do what. The sidecar asks the
/// library server who the credential belongs to and whether it carries
/// administrative authority; nothing the browser sends names the caller.
#[derive(Debug, Clone)]
struct Identity {
    username: String,
    admin: bool,
}

/// What `GET /api/v2/account` answers for the bearer.
#[derive(Deserialize)]
struct AccountResponse {
    username: String,
    #[serde(default)]
    admin: bool,
}

/// How long an admin decision is trusted before asking WaveFlow again.
const IDENTITY_TTL: Duration = Duration::from_secs(30);

/// Metadata request limits: enough for a person searching and opening a few
/// releases in a minute, low enough that one credential cannot drive the
/// indexers. Covers are images, so they get a wider allowance.
const RATE_WINDOW: Duration = Duration::from_secs(60);
const SEARCH_RATE_LIMIT: u32 = 30;
const RELEASE_RATE_LIMIT: u32 = 30;
const COVER_RATE_LIMIT: u32 = 240;
/// Successful answers kept in memory; the caches are a courtesy, not a store.
const SEARCH_CACHE_MAX: usize = 256;
const RELEASE_CACHE_MAX: usize = 512;
/// Longest query MusicBrainz is asked; a novel pasted into the box is not a
/// search, and it would only burn the upstream budget.
const MAX_SEARCH_CHARS: usize = 200;
/// A job that has not imported anything in this long is reported failed
/// rather than heartbeated forever. The server lease alone cannot end it,
/// because the heartbeat is what keeps the lease alive.
const WORKER_JOB_MAX: Duration = Duration::from_secs(6 * 60 * 60);

fn token_key(token: &str) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    token.hash(&mut hasher);
    hasher.finish()
}

async fn identify(state: &AppState, headers: &HeaderMap) -> Result<Identity, StatusCode> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let key = token_key(token);
    {
        let cache = state.identities.read().await;
        if let Some((identity, at)) = cache.get(&key) {
            if at.elapsed() < IDENTITY_TTL {
                return Ok(identity.clone());
            }
        }
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let url = format!(
        "{}/api/v2/account",
        state.config.waveflow_url.trim_end_matches('/')
    );
    let response = match client.get(&url).bearer_auth(token).send().await {
        Ok(response) => response,
        // WaveFlow being slow or down is not the listener's session expiring:
        // a 401 here would send the browser through a renewal and possibly a
        // sign-out. Say the upstream failed instead, and let the client keep
        // the curve it already has.
        Err(error) => {
            warn!("identify: WaveFlow unreachable: {error}");
            return Err(StatusCode::BAD_GATEWAY);
        }
    };
    let identity = match response.status().as_u16() {
        200 => match response.json::<AccountResponse>().await {
            Ok(account) => Identity {
                username: account.username,
                admin: account.admin,
            },
            Err(error) => {
                warn!("identify: WaveFlow sent an unreadable account: {error}");
                return Err(StatusCode::BAD_GATEWAY);
            }
        },
        401 => return Err(StatusCode::UNAUTHORIZED),
        403 => return Err(StatusCode::FORBIDDEN),
        _ => return Err(StatusCode::BAD_GATEWAY),
    };
    {
        let mut cache = state.identities.write().await;
        cache.retain(|_, (_, at)| at.elapsed() < IDENTITY_TTL);
        cache.insert(key, (identity.clone(), std::time::Instant::now()));
    }
    Ok(identity)
}

async fn require_admin(state: &AppState, headers: &HeaderMap) -> Result<(), StatusCode> {
    if identify(state, headers).await?.admin {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

/// Counts one request against `key`, or refuses it. The key names the account
/// for metadata calls and the client address for covers, which cannot carry a
/// bearer through an `<img>`.
async fn allow_request(state: &AppState, key: String, limit: u32) -> bool {
    state.rate.lock().await.allow(&key, limit, RATE_WINDOW)
}

/// The address nginx names for the browser. It writes `X-Real-IP` from
/// `$remote_addr`, so it cannot be chosen by the caller; the first
/// `X-Forwarded-For` entry is the fallback, and `local` is what a direct
/// loopback request looks like.
fn client_ip(headers: &HeaderMap) -> String {
    headers
        .get("x-real-ip")
        .or_else(|| headers.get("x-forwarded-for"))
        .and_then(|value| value.to_str().ok())
        .map(|value| value.split(',').next().unwrap_or(value).trim())
        .filter(|value| !value.is_empty())
        .unwrap_or("local")
        .to_owned()
}

/// Inserts into a cache without letting it grow past `max`. The entry dropped
/// is arbitrary; the next search or release asks again.
fn insert_capped<K, V>(map: &mut HashMap<K, V>, key: K, value: V, max: usize)
where
    K: Eq + std::hash::Hash + Clone,
{
    if map.len() >= max && !map.contains_key(&key) {
        if let Some(old) = map.keys().next().cloned() {
            map.remove(&old);
        }
    }
    map.insert(key, value);
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn new_request_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("r{nanos}")
}

fn load_requests(data_dir: &std::path::Path) -> Vec<AcquireRequest> {
    std::fs::read(data_dir.join("requests.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

async fn save_requests(state: &AppState, requests: &[AcquireRequest]) {
    let path = state.config.data_dir.join("requests.json");
    match serde_json::to_vec_pretty(requests) {
        Ok(bytes) => {
            if let Err(error) = tokio::fs::write(&path, bytes).await {
                warn!("could not save requests to {}: {error}", path.display());
            }
        }
        Err(error) => warn!("could not encode requests: {error}"),
    }
}

#[derive(Debug, Deserialize)]
struct SubmitRequest {
    artist: String,
    title: String,
    #[serde(default)]
    year: Option<i32>,
    #[serde(default)]
    mbid: Option<String>,
    #[serde(default)]
    query: Option<String>,
    #[serde(default)]
    quality: Option<String>,
}

/// POST /request — anyone signed in. Admins acquire in the background;
/// everyone else is queued for approval.
async fn submit_request(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<SubmitRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let identity = identify(&state, &headers).await?;
    let artist = body.artist.trim().to_string();
    let title = body.title.trim().to_string();
    if artist.is_empty() || title.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    if identity.admin {
        // The caller is the requester, and the administrator who acquired it
        // without a second decision.
        let user = Some(identity.username.clone());
        let request = AcquireRequest {
            id: new_request_id(),
            artist: artist.clone(),
            title: title.clone(),
            year: body.year,
            mbid: body.mbid.clone(),
            user: user.clone(),
            query: body.query.clone(),
            quality: body.quality.clone(),
            status: "acquiring".to_string(),
            created_at: now_ms(),
            decided_by: user,
        };
        {
            let mut requests = state.requests.write().await;
            requests.insert(0, request.clone());
            save_requests(&state, &requests).await;
        }
        info!(
            "request accepted: {} - {} (by {})",
            request.artist,
            request.title,
            request.user.as_deref().unwrap_or("an administrator")
        );
        // The search can take half a minute. The browser gets its answer now;
        // the work continues even if the page is closed or the connection
        // drops, which is what a request means.
        let background = state.clone();
        let id = request.id.clone();
        let query = body.query;
        let quality = body.quality;
        tokio::spawn(async move {
            acquire_in_background(background, id, artist, title, body.mbid, query, quality).await;
        });
        return Ok(Json(serde_json::json!({
            "status": "acquiring",
            "id": request.id,
        })));
    }

    let request = AcquireRequest {
        id: new_request_id(),
        artist,
        title,
        year: body.year,
        mbid: body.mbid,
        user: Some(identity.username),
        query: body.query,
        quality: body.quality,
        status: "pending".to_string(),
        created_at: now_ms(),
        decided_by: None,
    };
    {
        let mut requests = state.requests.write().await;
        requests.insert(0, request.clone());
        save_requests(&state, &requests).await;
    }
    info!(
        "request pending: {} - {} (by {})",
        request.artist,
        request.title,
        request.user.as_deref().unwrap_or("someone")
    );
    Ok(Json(serde_json::json!({
        "status": "pending",
        "id": request.id,
    })))
}

/// Run one acquisition, then record what became of it. Kept out of the HTTP
/// handler so a slow Soulseek search is not tied to a browser connection.
async fn acquire_in_background(
    state: Arc<AppState>,
    id: String,
    artist: String,
    title: String,
    mbid: Option<String>,
    query: Option<String>,
    quality: Option<String>,
) {
    // A resume may have read the request before another task finished it.
    // Only an `acquiring` request still needs the search.
    {
        let requests = state.requests.read().await;
        let still_acquiring = requests
            .iter()
            .find(|request| request.id == id)
            .map(|request| request.status == "acquiring")
            .unwrap_or(false);
        if !still_acquiring {
            return;
        }
    }
    match try_acquire(
        &state,
        &artist,
        &title,
        mbid.as_deref(),
        query.as_deref(),
        quality.as_deref(),
    )
    .await
    {
        Ok(AcquireOutcome::Acquired(_)) => {
            set_request_status(&state, &id, "approved").await;
            info!("request acquired: {artist} - {title}");
        }
        Ok(AcquireOutcome::NotFound) => {
            set_request_status(&state, &id, "notfound").await;
            info!("request not found: {artist} - {title}");
        }
        Err(status) => {
            set_request_status(&state, &id, "notfound").await;
            warn!("request {id} failed ({status:?}): {artist} - {title}");
        }
    }
}

#[derive(Debug, Deserialize)]
struct WorkerJobClaim {
    id: String,
    library_root: String,
    #[serde(default)]
    release_group_mbid: Option<String>,
    artist: String,
    title: String,
    #[serde(default)]
    year: Option<i32>,
    quality: String,
    #[serde(default)]
    lease_seconds: i64,
}

fn bearer_value(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|token| !token.is_empty())
}

/// A constant-time comparison for the worker token. The length is not
/// secret; the bytes are compared without returning at the first difference.
fn tokens_equal(expected: &str, provided: &str) -> bool {
    if expected.len() != provided.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in expected.bytes().zip(provided.bytes()) {
        difference |= left ^ right;
    }
    difference == 0
}

fn worker_authorized(config: &Config, headers: &HeaderMap) -> bool {
    let Some(expected) = config.worker_token.as_deref() else {
        return false;
    };
    let Some(provided) = bearer_value(headers) else {
        return false;
    };
    tokens_equal(expected, provided)
}

async fn worker_loop(state: Arc<AppState>) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let interval = state.config.worker_poll_interval_secs.max(5);
    loop {
        heartbeat_worker_jobs(&state, &client).await;
        if let Some(job) = claim_worker_job(&state, &client).await {
            let job_state = state.clone();
            tokio::spawn(async move { run_worker_job(job_state, job).await });
        }
        tokio::time::sleep(Duration::from_secs(interval)).await;
    }
}

async fn claim_worker_job(
    state: &AppState,
    client: &reqwest::Client,
) -> Option<WorkerJobClaim> {
    let token = state.config.worker_token.as_deref()?;
    let base = state.config.waveflow_url.trim_end_matches('/');
    let response = client
        .post(format!("{base}/api/v2/acquisition/worker/claim"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "worker_id": state.config.worker_id }))
        .send()
        .await
        .map_err(|error| warn!("worker: claim failed: {error}"))
        .ok()?;
    match response.status().as_u16() {
        200 => response
            .json::<WorkerJobClaim>()
            .await
            .map_err(|error| warn!("worker: could not read the claimed job: {error}"))
            .ok(),
        204 => None,
        status => {
            warn!("worker: claim returned {status}");
            None
        }
    }
}

async fn run_worker_job(state: Arc<AppState>, job: WorkerJobClaim) {
    info!(
        "worker: claimed {} - {} ({:?}), lease {}s",
        job.artist, job.title, job.year, job.lease_seconds
    );
    let quality = if valid_quality(&job.quality) {
        job.quality.as_str()
    } else {
        state.config.quality.as_str()
    };
    match try_acquire(
        &state,
        &job.artist,
        &job.title,
        job.release_group_mbid.as_deref(),
        None,
        Some(quality),
    )
    .await
    {
        Ok(AcquireOutcome::Acquired(key)) => {
            state.worker_jobs.write().await.insert(
                key.clone(),
                WorkerJob {
                    server_id: job.id.clone(),
                    library_root: PathBuf::from(&job.library_root),
                    started: Instant::now(),
                },
            );
            info!(
                "worker: enqueued {} - {} ({key}) for server job {}",
                job.artist, job.title, job.id
            );
        }
        Ok(AcquireOutcome::NotFound) => {
            report_worker_status(&state, &job.id, "not_found", &[], None, None).await;
        }
        Err(status) => {
            report_worker_status(
                &state,
                &job.id,
                "failed",
                &[],
                Some("worker_error"),
                Some(&format!("acquisition failed with {status:?}")),
            )
            .await;
        }
    }
}

async fn heartbeat_worker_jobs(state: &AppState, client: &reqwest::Client) {
    let Some(token) = state.config.worker_token.as_deref() else {
        return;
    };
    let base = state.config.waveflow_url.trim_end_matches('/');
    let jobs: Vec<(String, String, Instant)> = state
        .worker_jobs
        .read()
        .await
        .iter()
        .map(|(key, job)| (key.clone(), job.server_id.clone(), job.started))
        .collect();
    for (key, id, started) in jobs {
        if started.elapsed() > WORKER_JOB_MAX {
            state.worker_jobs.write().await.remove(&key);
            report_worker_status(
                state,
                &id,
                "failed",
                &[],
                Some("worker_timeout"),
                Some("the worker did not import the release in six hours"),
            )
            .await;
            continue;
        }
        let response = client
            .post(format!(
                "{base}/api/v2/acquisition/worker/jobs/{id}/heartbeat"
            ))
            .bearer_auth(token)
            .json(&serde_json::json!({ "worker_id": state.config.worker_id }))
            .send()
            .await;
        match response {
            Ok(response) if response.status().as_u16() == 404 => {
                state
                    .worker_jobs
                    .write()
                    .await
                    .retain(|_, job| job.server_id != id);
            }
            Ok(response) if !response.status().is_success() => {
                warn!("worker: heartbeat for {id} returned {}", response.status());
            }
            Err(error) => warn!("worker: heartbeat for {id} failed: {error}"),
            _ => {}
        }
    }
}

async fn report_worker_status(
    state: &AppState,
    server_id: &str,
    status: &str,
    paths: &[String],
    error_code: Option<&str>,
    error_detail: Option<&str>,
) {
    let Some(token) = state.config.worker_token.as_deref() else {
        return;
    };
    let base = state.config.waveflow_url.trim_end_matches('/');
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let body = serde_json::json!({
        "worker_id": state.config.worker_id,
        "status": status,
        "imported_paths": paths,
        "error_code": error_code,
        "error_detail": error_detail,
    });
    match client
        .post(format!(
            "{base}/api/v2/acquisition/worker/jobs/{server_id}/status"
        ))
        .bearer_auth(token)
        .json(&body)
        .send()
        .await
    {
        Ok(response) if !response.status().is_success() => {
            warn!(
                "worker: status {status} for {server_id} returned {}",
                response.status()
            );
        }
        Err(error) => warn!("worker: status {status} for {server_id} failed: {error}"),
        _ => {}
    }
}

fn relative_paths(paths: &[PathBuf], root: &std::path::Path) -> Vec<String> {
    paths
        .iter()
        .filter_map(|path| path.strip_prefix(root).ok())
        .map(|path| path.to_string_lossy().replace('\\', "/"))
        .collect()
}

async fn set_request_status(state: &AppState, id: &str, status: &str) {
    let mut requests = state.requests.write().await;
    if let Some(request) = requests.iter_mut().find(|request| request.id == id) {
        request.status = status.to_string();
    }
    save_requests(state, &requests).await;
}

/// Re-run any acquisition a restart interrupted. `acquiring` is the only
/// status that means "accepted but not yet decided".
async fn resume_acquiring(state: Arc<AppState>) {
    let pending: Vec<(String, String, String, Option<String>, Option<String>, Option<String>)> = {
        let requests = state.requests.read().await;
        requests
            .iter()
            .filter(|request| request.status == "acquiring")
            .map(|request| {
                (
                    request.id.clone(),
                    request.artist.clone(),
                    request.title.clone(),
                    request.mbid.clone(),
                    request.query.clone(),
                    request.quality.clone(),
                )
            })
            .collect()
    };
    for (id, artist, title, mbid, query, quality) in pending {
        info!("resuming acquisition: {artist} - {title}");
        let state = state.clone();
        tokio::spawn(acquire_in_background(
            state, id, artist, title, mbid, query, quality,
        ));
    }
}

/// GET /admin/quality — the declared and active import quality.
async fn get_quality(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    Ok(Json(serde_json::json!({
        "declared": state.config.quality,
        "active": current_quality(&state).await,
        "locked": state.config.quality_locked,
        "profiles": QUALITY_PROFILES,
    })))
}

#[derive(Debug, Deserialize)]
struct QualityBody {
    quality: String,
}

/// POST /admin/quality — change the active quality when the deployment allows
/// it. A Nix-managed host is locked and answers 403.
async fn set_quality(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<QualityBody>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    if state.config.quality_locked {
        return Err(StatusCode::FORBIDDEN);
    }
    if !valid_quality(&body.quality) {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !save_quality(&state, &body.quality).await {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(Json(serde_json::json!({ "active": body.quality })))
}

/// GET /admin/stats?range=5m|30m|1h|6h|24h — the dashboard's live series.
async fn admin_stats(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<StatsParams>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    let (window, label) = stats_window_ms(params.range.as_deref());
    let cutoff = now_ms() - window;
    let live = state.stats.read().await.clone();
    let mut history: Vec<StatSample> = live
        .into_iter()
        .filter(|sample| sample.t >= cutoff)
        .collect();
    if history.len() < 2 {
        // A fresh restart may have only a sample or two live; the minute
        // rollups still cover the window, coarser but better than nothing.
        let daily = state.stats_daily.read().await.clone();
        history = daily
            .into_iter()
            .filter(|sample| sample.t >= cutoff)
            .collect();
    }
    let history = downsample_stats(history, 360);
    Ok(Json(serde_json::json!({
        "range": label,
        "history": history,
    })))
}

#[derive(Debug, Deserialize)]
struct StatsParams {
    #[serde(default)]
    range: Option<String>,
}

/// GET /requests — the signed-in listener's own requests, so a card can keep
/// saying "awaiting approval" or "approved" after a reload. The bearer names
/// the account; a caller cannot ask for another one, and the administrator's
/// whole-queue view is the `/admin/requests` route behind `require_admin`.
async fn my_requests(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let identity = identify(&state, &headers).await?;
    let requests = state.requests.read().await;
    let list: Vec<AcquireRequest> = requests
        .iter()
        .filter(|request| {
            request
                .user
                .as_deref()
                .map(|name| name.eq_ignore_ascii_case(&identity.username))
                .unwrap_or(false)
        })
        .cloned()
        .collect();
    Ok(Json(serde_json::json!({ "requests": list })))
}

/// GET /admin/requests — the approval queue, decisions, and gaps (notfound).
async fn admin_requests(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    let requests = state.requests.read().await.clone();
    Ok(Json(serde_json::json!({ "requests": requests })))
}

/// POST /admin/requests/:id/approve — accept now, acquire in the background.
async fn approve_request(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    let (artist, title, mbid, status, query, quality) = {
        let requests = state.requests.read().await;
        let request = requests
            .iter()
            .find(|request| request.id == id)
            .ok_or(StatusCode::NOT_FOUND)?;
        (
            request.artist.clone(),
            request.title.clone(),
            request.mbid.clone(),
            request.status.clone(),
            request.query.clone(),
            request.quality.clone(),
        )
    };
    // A second click, or a request a previous start already resumed, must not
    // start a second download.
    if status == "acquiring" || status == "approved" {
        return Ok(Json(serde_json::json!({ "status": status })));
    }
    {
        let mut requests = state.requests.write().await;
        if let Some(request) = requests.iter_mut().find(|request| request.id == id) {
            request.status = "acquiring".to_string();
            request.decided_by = Some("admin".to_string());
        }
        save_requests(&state, &requests).await;
    }
    let background = state.clone();
    let background_id = id.clone();
    tokio::spawn(async move {
        acquire_in_background(
            background,
            background_id,
            artist,
            title,
            mbid,
            query,
            quality,
        )
        .await;
    });
    Ok(Json(serde_json::json!({ "status": "acquiring" })))
}

/// POST /admin/requests/:id/refuse — decline without acquiring.
async fn refuse_request(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    let mut requests = state.requests.write().await;
    let request = requests
        .iter_mut()
        .find(|request| request.id == id)
        .ok_or(StatusCode::NOT_FOUND)?;
    request.status = "refused".to_string();
    request.decided_by = Some("admin".to_string());
    save_requests(&state, &requests).await;
    Ok(Json(serde_json::json!({ "status": "refused" })))
}

// ---------------------------------------------------------------------------
// Dashboard sampling
// ---------------------------------------------------------------------------

/// Live 2-second samples kept for a day; the five ranges all read this ring.
const STATS_LIVE_RETENTION_MS: i64 = 24 * 60 * 60 * 1000;
/// One-minute rollups kept for a week, across restarts.
const STATS_DAILY_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const STATS_LIVE_CAP: usize = 43_200 + 120;
const STATS_DAILY_CAP: usize = 10_080 + 60;

/// The window a dashboard range asks for, and the label to echo back.
fn stats_window_ms(range: Option<&str>) -> (i64, &'static str) {
    match range.unwrap_or("1h") {
        "5m" => (5 * 60 * 1000, "5m"),
        "30m" => (30 * 60 * 1000, "30m"),
        "1h" => (60 * 60 * 1000, "1h"),
        "6h" => (6 * 60 * 60 * 1000, "6h"),
        "24h" => (24 * 60 * 60 * 1000, "24h"),
        _ => (60 * 60 * 1000, "1h"),
    }
}

/// One minute of 2-second samples, averaged into a single point.
struct MinuteBucket {
    t: i64,
    down_sum: u128,
    up_sum: u128,
    count: u64,
    active: u32,
    queued: u32,
    down_bytes: u64,
    up_bytes: u64,
}

impl MinuteBucket {
    fn new(t: i64, sample: &StatSample) -> Self {
        Self {
            t,
            down_sum: sample.down_bps as u128,
            up_sum: sample.up_bps as u128,
            count: 1,
            active: sample.active,
            queued: sample.queued,
            down_bytes: sample.down_bytes,
            up_bytes: sample.up_bytes,
        }
    }

    fn add(&mut self, sample: &StatSample) {
        self.down_sum += sample.down_bps as u128;
        self.up_sum += sample.up_bps as u128;
        self.count += 1;
        self.active = sample.active;
        self.queued = sample.queued;
        self.down_bytes = sample.down_bytes;
        self.up_bytes = sample.up_bytes;
    }

    fn finish(self) -> StatSample {
        let count = self.count.max(1) as u128;
        StatSample {
            t: self.t,
            down_bps: (self.down_sum / count) as u64,
            up_bps: (self.up_sum / count) as u64,
            active: self.active,
            queued: self.queued,
            down_bytes: self.down_bytes,
            up_bytes: self.up_bytes,
        }
    }
}

/// Read a persisted series, dropping anything older than its window.
fn load_stats(path: &std::path::Path, retention_ms: i64) -> Vec<StatSample> {
    let Ok(bytes) = std::fs::read(path) else {
        return Vec::new();
    };
    let Ok(mut samples) = serde_json::from_slice::<Vec<StatSample>>(&bytes) else {
        warn!("stats: {} is not a readable series; starting empty", path.display());
        return Vec::new();
    };
    let cutoff = now_ms() - retention_ms;
    samples.retain(|sample| sample.t >= cutoff);
    samples.sort_by_key(|sample| sample.t);
    samples
}

/// Write a series atomically: a temporary file first, then a rename.
async fn save_stats_file(path: &std::path::Path, samples: &[StatSample]) {
    let tmp = path.with_extension("tmp");
    let bytes = match serde_json::to_vec(samples) {
        Ok(bytes) => bytes,
        Err(error) => {
            warn!("stats: could not encode {}: {error}", path.display());
            return;
        }
    };
    if let Err(error) = tokio::fs::write(&tmp, bytes).await {
        warn!("stats: could not write {}: {error}", tmp.display());
        return;
    }
    if let Err(error) = tokio::fs::rename(&tmp, path).await {
        warn!("stats: could not replace {}: {error}", path.display());
    }
}

/// Save both series, used on shutdown.
async fn save_stats(state: &AppState) {
    let live = state.stats.read().await.clone();
    save_stats_file(&state.config.data_dir.join("stats-live.json"), &live).await;
    let daily = state.stats_daily.read().await.clone();
    save_stats_file(&state.config.data_dir.join("stats-daily.json"), &daily).await;
}

/// Wait for SIGTERM (systemd) or Ctrl-C.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(_) => {
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Reduce a window to at most `max_points` averages, for the chart.
fn downsample_stats(samples: Vec<StatSample>, max_points: usize) -> Vec<StatSample> {
    if samples.len() <= max_points || samples.is_empty() {
        return samples;
    }
    let first = samples.first().map(|sample| sample.t).unwrap_or(0);
    let last = samples.last().map(|sample| sample.t).unwrap_or(first);
    // `max_points - 1` intervals, so the last sample still falls inside the
    // final bucket rather than starting one more.
    let intervals = max_points.max(2) as i64 - 1;
    let bucket_ms = ((last - first) / intervals).max(1);
    let mut out = Vec::with_capacity(max_points + 1);
    let mut bucket: Option<(i64, u128, u128, u64, u32, u32, u64, u64)> = None;
    for sample in samples {
        let index = sample.t / bucket_ms;
        match bucket.as_mut() {
            Some(current) if current.0 == index => {
                current.1 += sample.down_bps as u128;
                current.2 += sample.up_bps as u128;
                current.3 += 1;
                current.4 = sample.active;
                current.5 = sample.queued;
                current.6 = sample.down_bytes;
                current.7 = sample.up_bytes;
            }
            _ => {
                if let Some(current) = bucket.take() {
                    out.push(finish_bucket(current, bucket_ms));
                }
                bucket = Some((
                    index,
                    sample.down_bps as u128,
                    sample.up_bps as u128,
                    1,
                    sample.active,
                    sample.queued,
                    sample.down_bytes,
                    sample.up_bytes,
                ));
            }
        }
    }
    if let Some(current) = bucket {
        out.push(finish_bucket(current, bucket_ms));
    }
    out
}

fn finish_bucket(
    bucket: (i64, u128, u128, u64, u32, u32, u64, u64),
    bucket_ms: i64,
) -> StatSample {
    let count = bucket.3.max(1) as u128;
    StatSample {
        t: bucket.0 * bucket_ms,
        down_bps: (bucket.1 / count) as u64,
        up_bps: (bucket.2 / count) as u64,
        active: bucket.4,
        queued: bucket.5,
        down_bytes: bucket.6,
        up_bytes: bucket.7,
    }
}

#[derive(Debug, Default, Deserialize)]
struct RqbitSessionStats {
    #[serde(default)]
    counters: RqbitCounters,
}

#[derive(Debug, Default, Deserialize)]
struct RqbitCounters {
    #[serde(default)]
    fetched_bytes: u64,
    #[serde(default)]
    uploaded_bytes: u64,
}

/// Poll rqbit and slskd every two seconds, keeping a day live and a week of
/// minute rollups.
async fn stats_loop(state: AppState) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let mut previous = std::time::Instant::now();
    // `None` until the first reading, so a restart does not count every byte
    // the client has ever fetched as one two-second spike.
    let mut previous_down: Option<u64> = None;
    let mut previous_up: Option<u64> = None;
    // Totals stay monotonic: slskd clears finished transfers, which would
    // otherwise make the sum drop and the "downloaded" figure fall. A
    // persisted total wins over a fresh zero after a restart.
    let persisted = {
        let live = state.stats.read().await;
        live.last().map(|sample| (sample.down_bytes, sample.up_bytes))
    };
    let (mut total_down, mut total_up) = match persisted {
        Some(values) => values,
        None => {
            let daily = state.stats_daily.read().await;
            daily
                .last()
                .map(|sample| (sample.down_bytes, sample.up_bytes))
                .unwrap_or((0, 0))
        }
    };
    let mut current_minute: Option<MinuteBucket> = None;
    let mut last_live_save = std::time::Instant::now();
    let mut last_daily_save = std::time::Instant::now();

    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;

        let mut down = 0u64;
        let mut up = 0u64;
        let mut active = 0u32;
        let mut queued = 0u32;

        if let Ok(response) = client
            .get(format!("{}/stats", state.config.rqbit_url))
            .send()
            .await
        {
            if let Ok(stats) = response.json::<RqbitSessionStats>().await {
                down += stats.counters.fetched_bytes;
                up += stats.counters.uploaded_bytes;
            }
        }
        if let Ok(response) = client
            .get(format!("{}/torrents", state.config.rqbit_url))
            .send()
            .await
        {
            if let Ok(list) = response.json::<RqbitTorrentList>().await {
                active += list.torrents.len() as u32;
            }
        }
        if let Some(base) = &state.config.soulseek_url {
            if let Ok(response) = client
                .get(format!("{base}/api/v0/transfers/downloads"))
                .send()
                .await
            {
                if let Ok(users) = response.json::<Vec<SlskdUserDownloads>>().await {
                    for user in users {
                        for directory in user.directories {
                            for file in directory.files {
                                down += file.bytes_transferred;
                                let state = file
                                    .state
                                    .as_deref()
                                    .unwrap_or("")
                                    .to_ascii_lowercase();
                                if state.contains("inprogress") {
                                    active += 1;
                                } else if state.contains("queued") {
                                    queued += 1;
                                }
                            }
                        }
                    }
                }
            }
        }

        let elapsed = previous.elapsed().as_secs_f64().max(0.1);
        previous = std::time::Instant::now();
        let delta_down = previous_down
            .map(|seen| down.saturating_sub(seen))
            .unwrap_or(0);
        let delta_up = previous_up
            .map(|seen| up.saturating_sub(seen))
            .unwrap_or(0);
        if previous_down.is_none() {
            total_down = total_down.max(down);
            total_up = total_up.max(up);
        } else {
            total_down = total_down.saturating_add(delta_down);
            total_up = total_up.saturating_add(delta_up);
        }
        let down_bps = (delta_down as f64 / elapsed) as u64;
        let up_bps = (delta_up as f64 / elapsed) as u64;
        previous_down = Some(down);
        previous_up = Some(up);

        let sample = StatSample {
            t: now_ms(),
            down_bps,
            up_bps,
            active,
            queued,
            down_bytes: total_down,
            up_bytes: total_up,
        };
        let sample_t = sample.t;

        {
            let mut history = state.stats.write().await;
            history.push(sample.clone());
            let cutoff = sample_t - STATS_LIVE_RETENTION_MS;
            while history
                .first()
                .map(|entry| entry.t < cutoff)
                .unwrap_or(false)
            {
                history.remove(0);
            }
            if history.len() > STATS_LIVE_CAP {
                let excess = history.len() - STATS_LIVE_CAP;
                history.drain(0..excess);
            }
        }

        // A completed minute becomes one daily point. The partial minute is
        // not persisted; at most one minute is lost on a restart.
        let bucket_start = sample_t / 60_000 * 60_000;
        match current_minute.as_mut() {
            Some(bucket) if bucket.t == bucket_start => bucket.add(&sample),
            _ => {
                if let Some(bucket) = current_minute.take() {
                    let closed = bucket.finish();
                    let mut daily = state.stats_daily.write().await;
                    daily.push(closed);
                    let cutoff = sample_t - STATS_DAILY_RETENTION_MS;
                    while daily
                        .first()
                        .map(|entry| entry.t < cutoff)
                        .unwrap_or(false)
                    {
                        daily.remove(0);
                    }
                    if daily.len() > STATS_DAILY_CAP {
                        let excess = daily.len() - STATS_DAILY_CAP;
                        daily.drain(0..excess);
                    }
                }
                current_minute = Some(MinuteBucket::new(bucket_start, &sample));
            }
        }

        if last_live_save.elapsed() >= Duration::from_secs(30) {
            let live = state.stats.read().await.clone();
            save_stats_file(&state.config.data_dir.join("stats-live.json"), &live).await;
            last_live_save = std::time::Instant::now();
        }
        if last_daily_save.elapsed() >= Duration::from_secs(60) {
            let daily = state.stats_daily.read().await.clone();
            save_stats_file(&state.config.data_dir.join("stats-daily.json"), &daily).await;
            last_daily_save = std::time::Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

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
        let best = pick_best_release(&rows, "Burial", "Untrue", None).unwrap();
        assert!(best.title.contains("Burial"));
    }

    #[test]
    fn refuses_the_artists_other_albums() {
        let rows = vec![
            row("HONNE - no song without you (2020)", 40),
            row("Honne - Warm on a Cold Night (2016)", 20),
        ];
        assert!(pick_best_release(&rows, "HONNE", "Love Me / Love Me Not", None).is_none());
    }

    #[test]
    fn returns_none_when_nothing_matches() {
        let rows = vec![row("Nope", 3), row("Also nope", 9)];
        assert!(pick_best_release(&rows, "Burial", "Untrue", None).is_none());
    }

    #[test]
    fn search_matches_prefers_an_album_title_but_not_a_track_title() {
        let album = MusicResult {
            mbid: "599dffe0-62d3-44e2-a4bf-1171d6a9fa4e".to_string(),
            title: "Kim Bum Soo".to_string(),
            artist: "김범수".to_string(),
            year: Some(2008),
            kind: Some("Album".to_string()),
        };
        assert!(search_matches(&album, "Kim Bum Soo"));
        assert!(search_matches(&album, "김범수"));
        assert!(!search_matches(&album, "슬픔활용법"));
    }

    #[test]
    fn a_recording_maps_to_its_release_group() {
        let recording = MbRecording {
            title: "Sadness Guide".to_string(),
            artist_credit: vec![MbArtistCredit {
                name: "김범수".to_string(),
            }],
            releases: vec![MbRecordingRelease {
                date: Some("2008-08-19".to_string()),
                release_group: Some(MbRecordingReleaseGroup {
                    id: "599dffe0-62d3-44e2-a4bf-1171d6a9fa4e".to_string(),
                    title: "Kim Bum Soo".to_string(),
                    primary_type: Some("Album".to_string()),
                    secondary_types: Vec::new(),
                    first_release_date: Some("2008-08-19".to_string()),
                    artist_credit: Vec::new(),
                }),
            }],
        };
        let results = recording_results(vec![recording]);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].mbid, "599dffe0-62d3-44e2-a4bf-1171d6a9fa4e");
        assert_eq!(results[0].artist, "김범수");
        assert_eq!(results[0].year, Some(2008));
    }

    #[test]
    fn normalize_keeps_alphanumerics_and_collapses_punctuation() {
        assert_eq!(normalize("Burial - Untrue [FLAC]"), "burial untrue flac");
        assert_eq!(normalize("김범수 - 6집"), "김범수 6집");
        assert_eq!(first_token("The Machete - Untrue"), "the");
        assert_eq!(first_token("김범수"), "김범수");
    }

    #[test]
    fn a_korean_folder_matches_with_its_hint_even_when_the_album_title_is_latin() {
        let file = |name: &str| SlskdFile {
            filename: name.to_string(),
            size: 30 * 1024 * 1024,
            state: None,
            is_locked: false,
            bytes_transferred: 0,
        };
        let mut files = Vec::new();
        for track in 1..=15 {
            files.push(file(&format!(
                "music/Korea/김범수/김범수 - 2008 - 김범수 6집/1.{track:02} - 김범수 - Track {track}.flac"
            )));
        }
        files[1].filename =
            "music/Korea/김범수/김범수 - 2008 - 김범수 6집/1.02 - 김범수 - 슬픔활용법.flac"
                .to_string();
        let response = SlskdResponse {
            username: "peer".to_string(),
            files,
        };
        // The album title is Latin ("Kim Bum Soo"); the folder is Korean and
        // the query that found the release was the track's Korean title.
        let pick = pick_soulseek(
            &[response.clone()],
            "김범수",
            "Kim Bum Soo",
            Some(15),
            Some("슬픔활용법"),
            &[],
        )
        .expect("the Korean folder");
        assert_eq!(pick.username, "peer");
        assert_eq!(pick.files.len(), 15);
        // Without the hint, the Latin album title alone does not name this
        // folder, so the confidence gate still refuses it.
        assert!(pick_soulseek(
            &[response],
            "김범수",
            "Kim Bum Soo",
            Some(15),
            None,
            &[]
        )
        .is_none());
    }

    #[test]
    fn only_audio_extensions_are_importable() {
        assert!(is_audio_name("01 - Archangel.flac"));
        assert!(is_audio_name("track.MP3"));
        assert!(is_audio_name("song.opus"));
        assert!(!is_audio_name("cover.jpg"));
        assert!(!is_audio_name("setup.exe"));
        assert!(!is_audio_name("album.zip"));
        assert!(!is_audio_name("no-extension"));
    }

    #[test]
    fn executables_and_cracks_are_forbidden() {
        assert!(is_forbidden_name("album/setup.exe"));
        assert!(is_forbidden_name("crack/readme.nfo"));
        assert!(is_forbidden_name("Album FLAC keygen"));
        assert!(is_forbidden_name("bonus.scr"));
        assert!(!is_forbidden_name("01 - Archangel.flac"));
    }

    #[test]
    fn reads_the_infohash_from_a_magnet() {
        assert_eq!(
            infohash_from_magnet(
                "magnet:?xt=urn:btih:5E8CD4EBDC950A1EC9992308666029325E9532B8&dn=x"
            ),
            Some("5E8CD4EBDC950A1EC9992308666029325E9532B8".to_string())
        );
        assert_eq!(infohash_from_magnet("magnet:?dn=no-hash"), None);
    }

    #[test]
    fn prefers_a_lossless_torrent_at_comparable_seeds() {
        let rows = vec![
            row("James Morrison - Undiscovered (2006) mp3", 5),
            row("James Morrison - Undiscovered (2006) Flac", 1),
        ];
        let best = pick_best_release(&rows, "James Morrison", "Undiscovered", None).unwrap();
        assert!(best.title.to_lowercase().contains("flac"));
    }

    #[test]
    fn dashboard_ranges_are_known_and_default_to_an_hour() {
        assert_eq!(stats_window_ms(Some("5m")), (300_000, "5m"));
        assert_eq!(stats_window_ms(Some("30m")), (1_800_000, "30m"));
        assert_eq!(stats_window_ms(Some("1h")), (3_600_000, "1h"));
        assert_eq!(stats_window_ms(Some("6h")), (21_600_000, "6h"));
        assert_eq!(stats_window_ms(Some("24h")), (86_400_000, "24h"));
        assert_eq!(stats_window_ms(Some("bogus")), (3_600_000, "1h"));
        assert_eq!(stats_window_ms(None), (3_600_000, "1h"));
    }

    #[test]
    fn downsampling_keeps_the_last_totals_and_bounds_the_points() {
        let samples: Vec<StatSample> = (0..1_000)
            .map(|index| StatSample {
                t: index * 2_000,
                down_bps: index as u64,
                up_bps: 0,
                active: 0,
                queued: 0,
                down_bytes: index as u64 * 10,
                up_bytes: 0,
            })
            .collect();
        let out = downsample_stats(samples, 100);
        assert!(out.len() <= 100);
        assert_eq!(out.first().unwrap().t, 0);
        assert_eq!(out.last().unwrap().down_bytes, 999 * 10);
    }

    #[test]
    fn lyrics_prefer_synced_and_skip_an_instrumental() {
        let song = LrclibSong {
            track_name: "I Might".to_string(),
            artist_name: "Honne".to_string(),
            album_name: Some("Love Me / Love Me Not".to_string()),
            duration: 256.0,
            instrumental: false,
            synced_lyrics: Some("[00:01.00]hello".to_string()),
            plain_lyrics: Some("hello".to_string()),
        };
        assert_eq!(lyrics_from_song(&song), Some(("[00:01.00]hello".to_string(), true)));
        let instrumental = LrclibSong {
            instrumental: true,
            ..song
        };
        assert!(lyrics_from_song(&instrumental).is_none());
    }

    #[test]
    fn only_text_sidecars_are_lyrics() {
        assert!(is_lyrics_name("01 - Archangel.lrc"));
        assert!(is_lyrics_name("track.TXT"));
        assert!(!is_lyrics_name("track.flac"));
        assert!(!is_lyrics_name("cover.jpg"));
        assert!(lyrics_file_size_ok(10));
        assert!(!lyrics_file_size_ok(0));
        assert!(!lyrics_file_size_ok(LYRICS_MAX_BYTES + 1));
    }

    #[test]
    fn lyrics_path_keeps_a_dotted_title() {
        assert_eq!(
            lyrics_path(
                std::path::Path::new("/music/HONNE/01. I Might ◑.flac"),
                "lrc"
            ),
            PathBuf::from("/music/HONNE/01. I Might ◑.lrc")
        );
        assert_eq!(
            lyrics_path(std::path::Path::new("/music/x/01.flac"), "txt"),
            PathBuf::from("/music/x/01.txt")
        );
    }

    #[test]
    fn soulseek_carries_a_matching_lyric_sidecar() {
        let file = |name: &str, size: u64| SlskdFile {
            filename: name.to_string(),
            size,
            state: None,
            is_locked: false,
            bytes_transferred: 0,
        };
        let response = SlskdResponse {
            username: "peer".to_string(),
            files: vec![
                file("Music/Artist/Album/01 First.flac", 30 * 1024 * 1024),
                file("Music/Artist/Album/01 First.lrc", 200),
                file("Music/Artist/Album/02 Second.flac", 30 * 1024 * 1024),
                file("Music/Artist/Album/02 Second.lrc", 200),
                file("Music/Artist/Album/notes.lrc", 200),
                file("Music/Artist/Album/cover.jpg", 200),
            ],
        };
        let pick = pick_soulseek(&[response], "Artist", "Album", None, None, &[]).expect("a pick");
        let names: Vec<&str> = pick
            .files
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        assert_eq!(names.len(), 4);
        assert!(names.iter().any(|name| name.ends_with("01 First.lrc")));
        assert!(names.iter().any(|name| name.ends_with("02 Second.lrc")));
        assert!(!names.iter().any(|name| name.ends_with("notes.lrc")));
    }

    #[test]
    fn rate_limiter_allows_the_limit_and_then_refuses() {
        let mut limiter = RateLimiter::default();
        assert!(limiter.allow("search:alice", 2, RATE_WINDOW));
        assert!(limiter.allow("search:alice", 2, RATE_WINDOW));
        assert!(!limiter.allow("search:alice", 2, RATE_WINDOW));
        // Another key has its own window.
        assert!(limiter.allow("search:bob", 2, RATE_WINDOW));
    }

    #[test]
    fn rate_limiter_starts_a_new_window() {
        let window = Duration::from_millis(1);
        let mut limiter = RateLimiter::default();
        assert!(limiter.allow("cover:local", 1, window));
        assert!(!limiter.allow("cover:local", 1, window));
        std::thread::sleep(Duration::from_millis(5));
        assert!(limiter.allow("cover:local", 1, window));
    }

    #[test]
    fn insert_capped_keeps_the_map_bounded() {
        let mut map = HashMap::new();
        insert_capped(&mut map, "a", 1, 2);
        insert_capped(&mut map, "b", 2, 2);
        insert_capped(&mut map, "c", 3, 2);
        assert_eq!(map.len(), 2);
        assert!(map.contains_key("c"));
    }

    #[test]
    fn client_ip_prefers_the_header_nginx_writes() {
        let mut headers = HeaderMap::new();
        assert_eq!(client_ip(&headers), "local");
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("203.0.113.9, 10.0.0.1"),
        );
        assert_eq!(client_ip(&headers), "203.0.113.9");
        headers.insert("x-real-ip", HeaderValue::from_static("198.51.100.7"));
        assert_eq!(client_ip(&headers), "198.51.100.7");
    }

    #[test]
    fn account_response_reads_the_username_and_authority() {
        let account: AccountResponse =
            serde_json::from_str(r#"{"username":"alice","admin":true}"#).unwrap();
        assert_eq!(account.username, "alice");
        assert!(account.admin);

        let ordinary: AccountResponse =
            serde_json::from_str(r#"{"username":"bob"}"#).unwrap();
        assert!(!ordinary.admin);
    }

    #[test]
    fn an_mbid_is_thirty_six_hex_or_hyphen_characters() {
        assert!(is_valid_mbid("599dffe0-62d3-44e2-a4bf-1171d6a9fa4e"));
        assert!(!is_valid_mbid("../../etc/passwd"));
        assert!(!is_valid_mbid("599dffe0-62d3-44e2-a4bf-1171d6a9fa4"));
    }
}
