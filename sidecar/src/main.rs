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
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::RwLock;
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
}

#[derive(Debug, Clone)]
struct AppState {
    config: Config,
    /// Last MusicBrainz results, keyed by query. In-memory only.
    searches: Arc<RwLock<HashMap<String, Vec<MusicResult>>>>,
    /// Release-group details already fetched, keyed by mbid.
    releases: Arc<RwLock<HashMap<String, ReleaseDetail>>>,
    /// Sampled transfer stats for the admin dashboard (ring buffer).
    stats: Arc<RwLock<Vec<StatSample>>>,
    /// Requests and their decisions, persisted under the data dir.
    requests: Arc<RwLock<Vec<AcquireRequest>>>,
}

/// One dashboard sample: bytes/second over the tunnel, and queue depth.
#[derive(Debug, Clone, Serialize)]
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
    /// pending | approved | refused | notfound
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
    };

    let state = AppState {
        config: config.clone(),
        searches: Arc::new(RwLock::new(HashMap::new())),
        releases: Arc::new(RwLock::new(HashMap::new())),
        stats: Arc::new(RwLock::new(Vec::new())),
        requests: Arc::new(RwLock::new(load_requests(&config.data_dir))),
    };

    // Sample transfer stats for the admin dashboard.
    let stats_state = state.clone();
    tokio::spawn(async move { stats_loop(stats_state).await });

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
        .route("/search", get(search))
        .route("/release", get(release))
        .route("/cover", get(cover))
        .route("/request", post(submit_request))
        .route("/requests", get(my_requests))
        .route("/admin/stats", get(admin_stats))
        .route("/admin/requests", get(admin_requests))
        .route("/admin/requests/:id/approve", post(approve_request))
        .route("/admin/requests/:id/refuse", post(refuse_request))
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

    /// slskd base URL (loopback), e.g. http://127.0.0.1:5030. Empty disables
    /// Soulseek.
    #[arg(long, default_value = "", env = "WAVEFLOW_ACQ_SOULSEEK_URL")]
    soulseek_url: String,
}

/// GET / — the local ask UI.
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
    let client = musicbrainz_client()?;
    let url = format!(
        "https://musicbrainz.org/ws/2/release-group/?query={}&fmt=json&limit=25",
        urlencoding(query)
    );
    let body: MbResponse = musicbrainz_get(&client, &url).await?;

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
    Query(params): Query<ReleaseParams>,
) -> Result<Json<ReleaseDetail>, StatusCode> {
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
    state
        .releases
        .write()
        .await
        .insert(params.mbid.clone(), detail.clone());
    Ok(Json(detail))
}

async fn fetch_release_detail(
    client: &reqwest::Client,
    mbid: &str,
) -> Result<ReleaseDetail> {
    let url = format!(
        "https://musicbrainz.org/ws/2/release-group/{mbid}?inc=releases+artist-credits&fmt=json"
    );
    let group: MbReleaseGroupDetail = musicbrainz_get(client, &url).await?;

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
        if let Ok(recordings) =
            musicbrainz_get::<MbReleaseRecordings>(client, &recordings_url).await
        {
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
        add_torrent(&state, magnet.to_string()).await?;
        return Ok(Json(serde_json::json!({ "ok": true })));
    }

    let artist = params.artist.as_deref().unwrap_or("").trim().to_string();
    let title = params.title.as_deref().unwrap_or("").trim().to_string();
    if artist.is_empty() || title.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    match try_acquire(&state, &artist, &title, params.mbid.as_deref()).await? {
        AcquireOutcome::Acquired => Ok(Json(serde_json::json!({ "ok": true }))),
        AcquireOutcome::NotFound => Err(StatusCode::NOT_FOUND),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcquireOutcome {
    Acquired,
    NotFound,
}

/// Acquire a release from torrents, then Soulseek. Only a confident match is
/// grabbed; otherwise this is `NotFound`, never the wrong album.
async fn try_acquire(
    state: &AppState,
    artist: &str,
    title: &str,
    mbid: Option<&str>,
) -> Result<AcquireOutcome, StatusCode> {
    let expected_tracks = expected_track_count(state, mbid).await;

    if let Some(chosen) = find_release(artist, title).await {
        if let Some(magnet) = chosen.magnet {
            add_torrent(state, magnet).await?;
            return Ok(AcquireOutcome::Acquired);
        }
    }

    if let Some(base) = state.config.soulseek_url.clone() {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        if let Some(pick) =
            find_soulseek_release(&client, &base, artist, title, expected_tracks).await
        {
            info!(
                "soulseek: chose {} audio file(s) from {} for {}",
                pick.files.len(),
                pick.username,
                pick.folder
            );
            if enqueue_soulseek(&client, &base, &pick).await {
                info!("soulseek: enqueued a release into {}", pick.folder);
                return Ok(AcquireOutcome::Acquired);
            }
        }
    }

    Ok(AcquireOutcome::NotFound)
}

/// The track count of a release, from MusicBrainz (cached), for confidence.
async fn expected_track_count(state: &AppState, mbid: Option<&str>) -> Option<usize> {
    let mbid = mbid.filter(|mbid| is_valid_mbid(mbid))?;
    if let Some(cached) = state.releases.read().await.get(mbid) {
        return Some(cached.tracks.len()).filter(|count| *count > 0);
    }
    let client = musicbrainz_client().ok()?;
    match fetch_release_detail(&client, mbid).await {
        Ok(detail) => {
            let count = detail.tracks.len();
            state
                .releases
                .write()
                .await
                .insert(mbid.to_string(), detail);
            Some(count).filter(|count| *count > 0)
        }
        Err(_) => None,
    }
}

/// Hand a magnet to rqbit. rqbit reads it as the request body, not JSON.
async fn add_torrent(
    state: &AppState,
    magnet: String,
) -> Result<(), StatusCode> {
    let client = reqwest::Client::new();
    let url = format!("{}/torrents", state.config.rqbit_url);
    let res = client
        .post(&url)
        .header("content-type", "text/plain")
        .body(magnet)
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
    Ok(())
}

/// Find the best indexer row for a release, trying a few query shapes.
///
/// One plain `artist album` string misses rows whose uploader punctuated the
/// title differently; the artist alone misses nothing but is too broad. So ask
/// with all of the title, then its first few words, then the artist alone, and
/// choose among everything that came back.
async fn find_release(artist: &str, title: &str) -> Option<TorrentResult> {
    let artist_norm = normalize(artist);
    let title_tokens = significant_tokens(title);

    let mut queries: Vec<String> = Vec::new();
    queries.push(format!("{artist_norm} {}", title_tokens.join(" ")).trim().to_string());
    if title_tokens.len() > 1 {
        let short = title_tokens.iter().take(3).cloned().collect::<Vec<_>>().join(" ");
        queries.push(format!("{artist_norm} {short}").trim().to_string());
    }
    queries.push(artist_norm.clone());

    let mut rows: Vec<TorrentResult> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for query in queries {
        if query.trim().is_empty() {
            continue;
        }
        match search_indexers(&query).await {
            Ok(found) => {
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

    pick_best_release(&rows, artist, title).cloned()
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
) -> Option<&'a TorrentResult> {
    let artist_token = first_token(artist);
    let title_tokens = significant_tokens(title);
    let needed = (title_tokens.len() + 1) / 2;

    let mut best: Option<&TorrentResult> = None;
    let mut best_score = i64::MIN;
    for row in rows {
        let haystack = normalize(&row.title);
        let artist_hit = !artist_token.is_empty() && haystack.contains(&artist_token);
        if !artist_hit {
            continue;
        }
        let hits = title_tokens
            .iter()
            .filter(|token| haystack.contains(token.as_str()))
            .count();
        if !title_tokens.is_empty() && hits < needed.max(1) {
            continue;
        }
        let mut score = row.seeds.unwrap_or(0) as i64;
        score += 20_000;
        if !title_tokens.is_empty() {
            score += (hits as i64) * 4_000 / title_tokens.len() as i64;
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
        if moved {
            trigger_scan(&client, &state).await;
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
            // Only audio that passes ClamAV and ffprobe may enter the library.
            // Anything else stays behind (and is never executed or imported).
            if !validate_staged(&source, &state.config.quarantine_dir).await {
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

/// Whether a staged file may be imported. On infection or a non-audio file it
/// is quarantined; when the scanner is unavailable it is refused and left in
/// place, so a missing daemon blocks imports rather than letting them through.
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
) -> Option<SoulseekPick> {
    let artist_token = first_token(artist);
    let title_tokens = significant_tokens(title);
    let needed = (title_tokens.len() + 1) / 2;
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
            if !artist_token.is_empty() && !haystack.contains(&artist_token) {
                continue;
            }
            let hits = title_tokens
                .iter()
                .filter(|token| haystack.contains(token.as_str()))
                .count();
            if !title_tokens.is_empty() && hits < needed.max(1) {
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
            let score = (hits as i64) * 1000 + quality * 100 - track_penalty * 10;
            let pick = SoulseekPick {
                username: response.username.clone(),
                folder: sanitize_folder(&format!("{artist} - {title}")),
                files: audio.iter().map(|f| (f.filename.clone(), f.size)).collect(),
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
) -> Option<SoulseekPick> {
    for query in [format!("{artist} {title}"), artist.to_string()] {
        let responses = soulseek_search(client, base, &query).await;
        if let Some(pick) = pick_soulseek(&responses, artist, title, expected_tracks) {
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

    for user in &users {
        for directory in &user.directories {
            // Only the audio in a folder matters; metadata (.log/.cue/.nfo)
            // is ignored. Every audio file must have finished.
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

            // The library folder is the remote directory's last path segment
            // ("HONNE - Love Me Not (2018)"), matching a normal album folder.
            let folder = sanitize_folder(&last_segment(&directory.directory));
            if folder.is_empty() {
                continue;
            }
            let wanted: HashSet<String> = audio
                .iter()
                .map(|file| basename(&file.filename).to_ascii_lowercase())
                .collect();
            let mut local = Vec::new();
            collect_files_sync(&downloads_root, &mut local);

            let mut moved = 0u32;
            for path in local {
                let name = path
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_default();
                if !wanted.contains(&name.to_ascii_lowercase()) {
                    continue;
                }
                if !validate_staged(&path, &state.config.quarantine_dir).await {
                    continue;
                }
                let destination = import_dir.join(&folder).join(&name);
                if let Some(parent) = destination.parent() {
                    let _ = tokio::fs::create_dir_all(parent).await;
                }
                let filed = match tokio::fs::rename(&path, &destination).await {
                    Ok(()) => true,
                    Err(_) => {
                        tokio::fs::copy(&path, &destination).await.is_ok() && {
                            let _ = tokio::fs::remove_file(&path).await;
                            true
                        }
                    }
                };
                if filed {
                    moved += 1;
                }
            }

            if moved > 0 {
                moved_any = true;
                info!("soulseek: imported {moved} file(s) into {folder}");
            }
        }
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
/// library server: an admin credential can list users, a normal one cannot.
struct Identity {
    admin: bool,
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
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let url = format!(
        "{}/api/v2/admin/users",
        state.config.waveflow_url.trim_end_matches('/')
    );
    let response = client
        .get(&url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    match response.status().as_u16() {
        200 => Ok(Identity { admin: true }),
        403 => Ok(Identity { admin: false }),
        401 => Err(StatusCode::UNAUTHORIZED),
        _ => Err(StatusCode::BAD_GATEWAY),
    }
}

async fn require_admin(state: &AppState, headers: &HeaderMap) -> Result<(), StatusCode> {
    if identify(state, headers).await?.admin {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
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
    user: Option<String>,
}

/// POST /request — anyone signed in. Admins acquire at once; everyone else is
/// queued for approval.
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
        let outcome = try_acquire(&state, &artist, &title, body.mbid.as_deref()).await?;
        let status = match outcome {
            AcquireOutcome::Acquired => "acquired",
            AcquireOutcome::NotFound => "notfound",
        };
        // Keep the request either way: an administrator's own success should
        // still read as requested after a reload, and a miss is a gap the
        // dashboard should show even though it needed no approval.
        let stored = match outcome {
            AcquireOutcome::Acquired => "approved",
            AcquireOutcome::NotFound => "notfound",
        };
        let request = AcquireRequest {
            id: new_request_id(),
            artist,
            title,
            year: body.year,
            mbid: body.mbid,
            user: body.user.clone(),
            status: stored.to_string(),
            created_at: now_ms(),
            decided_by: body.user,
        };
        {
            let mut requests = state.requests.write().await;
            requests.insert(0, request);
            save_requests(&state, &requests).await;
        }
        return Ok(Json(serde_json::json!({ "status": status })));
    }

    let request = AcquireRequest {
        id: new_request_id(),
        artist,
        title,
        year: body.year,
        mbid: body.mbid,
        user: body.user,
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

/// GET /admin/stats — the dashboard's live series and totals.
async fn admin_stats(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    let history = state.stats.read().await.clone();
    Ok(Json(serde_json::json!({ "history": history })))
}

#[derive(Debug, Deserialize)]
struct MyRequestsParams {
    #[serde(default)]
    user: Option<String>,
}

/// GET /requests?user= — the signed-in listener's own requests, so a card can
/// keep saying "awaiting approval" or "approved" after a reload. Any valid
/// session may ask; only the matching rows are returned. Only decisions and
/// statuses are exposed, never another account's library or credentials.
async fn my_requests(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<MyRequestsParams>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let identity = identify(&state, &headers).await?;
    let requests = state.requests.read().await;
    let user = params
        .user
        .as_deref()
        .map(str::trim)
        .filter(|user| !user.is_empty());
    let list: Vec<AcquireRequest> = match user {
        Some(user) => requests
            .iter()
            .filter(|request| {
                request
                    .user
                    .as_deref()
                    .map(|name| name.eq_ignore_ascii_case(user))
                    .unwrap_or(false)
            })
            .cloned()
            .collect(),
        // An administrator without a name sees the whole queue, as on the
        // dashboard; anyone else sees nothing rather than everything.
        None if identity.admin => requests.clone(),
        None => Vec::new(),
    };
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

/// POST /admin/requests/:id/approve — acquire, then record the outcome.
async fn approve_request(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    require_admin(&state, &headers).await?;
    let (artist, title, mbid) = {
        let requests = state.requests.read().await;
        let request = requests
            .iter()
            .find(|request| request.id == id)
            .ok_or(StatusCode::NOT_FOUND)?;
        (request.artist.clone(), request.title.clone(), request.mbid.clone())
    };
    let outcome = try_acquire(&state, &artist, &title, mbid.as_deref()).await?;
    let status = match outcome {
        AcquireOutcome::Acquired => "approved",
        AcquireOutcome::NotFound => "notfound",
    };
    {
        let mut requests = state.requests.write().await;
        if let Some(request) = requests.iter_mut().find(|request| request.id == id) {
            request.status = status.to_string();
            request.decided_by = Some("admin".to_string());
        }
        save_requests(&state, &requests).await;
    }
    Ok(Json(serde_json::json!({ "status": status })))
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

/// Poll rqbit and slskd every two seconds, keeping an hour of history.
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
    // otherwise make the sum drop and the "downloaded" figure fall.
    let mut total_down = 0u64;
    let mut total_up = 0u64;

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
            total_down = down;
            total_up = up;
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
        let mut history = state.stats.write().await;
        history.push(sample);
        if history.len() > 1800 {
            history.remove(0);
        }
    }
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
    fn refuses_the_artists_other_albums() {
        let rows = vec![
            row("HONNE - no song without you (2020)", 40),
            row("Honne - Warm on a Cold Night (2016)", 20),
        ];
        assert!(pick_best_release(&rows, "HONNE", "Love Me / Love Me Not").is_none());
    }

    #[test]
    fn returns_none_when_nothing_matches() {
        let rows = vec![row("Nope", 3), row("Also nope", 9)];
        assert!(pick_best_release(&rows, "Burial", "Untrue").is_none());
    }

    #[test]
    fn normalize_keeps_alphanumerics_and_collapses_punctuation() {
        assert_eq!(normalize("Burial - Untrue [FLAC]"), "burial untrue flac");
        assert_eq!(first_token("The Machete - Untrue"), "the");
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
}
