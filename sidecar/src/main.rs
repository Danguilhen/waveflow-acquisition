use anyhow::{Context, Result};
use clap::Parser;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// The worker's settings. It only ever calls the WaveFlow server; there is
/// no inbound HTTP server.
#[derive(Debug, Clone)]
struct Config {
    /// rqbit HTTP API base URL (default http://127.0.0.1:7778).
    rqbit_url: String,
    /// Directory for downloads, staging and session state.
    data_dir: std::path::PathBuf,
    /// WaveFlow server base URL the worker calls.
    waveflow_url: String,
    /// How often a running job checks its downloader for a finished transfer.
    import_interval_secs: u64,
    /// slskd base URL (loopback). `None` when Soulseek is not configured.
    soulseek_url: Option<String>,
    /// Directory ClamAV-quarantined files are moved to.
    quarantine_dir: std::path::PathBuf,
    /// Fallback quality when a job payload names none.
    quality: String,
    /// The registered worker's `wfw_` token.
    worker_token: String,
}

fn valid_quality(value: &str) -> bool {
    matches!(value, "source" | "flac" | "mp3-320" | "opus-160")
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
struct AppState {
    config: Config,
    /// Local slskd download folders currently owned by a running job. Two
    /// concurrent jobs cannot safely share a folder because slskd stores
    /// downloads by remote directory leaf only.
    soulseek_folders: Arc<Mutex<HashSet<String>>>,
}

struct SoulseekFolderLease {
    folder: String,
    active: Arc<Mutex<HashSet<String>>>,
}

impl Drop for SoulseekFolderLease {
    fn drop(&mut self) {
        let mut active = self.active.lock().unwrap_or_else(|held| held.into_inner());
        active.remove(&self.folder);
    }
}

impl AppState {
    fn claim_soulseek_folder(&self, folder: &str) -> Option<SoulseekFolderLease> {
        let mut active = self
            .soulseek_folders
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        if active.insert(folder.to_owned()) {
            Some(SoulseekFolderLease {
                folder: folder.to_owned(),
                active: self.soulseek_folders.clone(),
            })
        } else {
            None
        }
    }
}

mod worker;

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

/// The worker binary.
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(
            std::env::var("WAVEFLOW_ACQ_LOG")
                .unwrap_or_else(|_| "waveflow_acquisition=info".into()),
        ))
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cli = Cli::parse();
    let token = tokio::fs::read_to_string(&cli.worker_token_file)
        .await
        .with_context(|| {
            format!(
                "could not read worker token {}",
                cli.worker_token_file.display()
            )
        })?;
    let token = token.trim().to_owned();
    if token.is_empty() {
        anyhow::bail!(
            "worker token file {} is empty",
            cli.worker_token_file.display()
        );
    }
    let config = Config {
        rqbit_url: cli.rqbit_url.clone(),
        data_dir: cli.data_dir.clone(),
        waveflow_url: cli.waveflow_url.trim().trim_end_matches('/').to_owned(),
        import_interval_secs: cli.import_interval_secs.max(2),
        soulseek_url: {
            let url = cli.soulseek_url.trim().trim_end_matches('/').to_string();
            if url.is_empty() {
                None
            } else {
                Some(url)
            }
        },
        quarantine_dir: cli.data_dir.join("quarantine"),
        quality: if valid_quality(&cli.quality) {
            cli.quality.clone()
        } else {
            warn!("unknown fallback quality {:?}; using opus-160", cli.quality);
            "opus-160".to_string()
        },
        worker_token: token,
    };
    info!(
        "WaveFlow acquisition worker: server {}, rqbit API {}, data dir {}",
        config.waveflow_url,
        config.rqbit_url,
        config.data_dir.display()
    );
    let state = Arc::new(AppState {
        config,
        soulseek_folders: Arc::new(Mutex::new(HashSet::new())),
    });
    tokio::select! {
        result = worker::worker_loop(state) => result?,
        _ = shutdown_signal() => info!("acquisition worker shutting down"),
    }
    Ok(())
}

#[derive(Debug, Clone, Parser)]
struct Cli {
    /// Base URL of the WaveFlow server this worker calls.
    #[arg(
        long = "server-url",
        alias = "waveflow-url",
        default_value = "http://127.0.0.1:4533",
        env = "WAVEFLOW_ACQ_SERVER_URL"
    )]
    waveflow_url: String,

    #[arg(
        long,
        default_value = "http://127.0.0.1:7778",
        env = "WAVEFLOW_ACQ_RQBIT_URL"
    )]
    rqbit_url: String,

    #[arg(
        long,
        default_value = "/data/waveflow-acquisition",
        env = "WAVEFLOW_ACQ_DATA_DIR"
    )]
    data_dir: std::path::PathBuf,

    #[arg(
        long = "import-interval",
        default_value_t = 30,
        env = "WAVEFLOW_ACQ_IMPORT_INTERVAL"
    )]
    import_interval_secs: u64,

    /// slskd base URL (loopback), e.g. http://127.0.0.1:5030. Empty disables
    /// Soulseek.
    #[arg(long, default_value = "", env = "WAVEFLOW_ACQ_SOULSEEK_URL")]
    soulseek_url: String,

    /// Fallback quality when a server job payload names none: source, flac,
    /// mp3-320 or opus-160.
    #[arg(long, default_value = "opus-160", env = "WAVEFLOW_ACQ_QUALITY")]
    quality: String,

    /// File holding the registered worker token from the WaveFlow
    /// administrative panel or /api/v2/admin/workers.
    #[arg(long, env = "WAVEFLOW_ACQ_WORKER_TOKEN_FILE")]
    worker_token_file: std::path::PathBuf,
}

enum AcquireOutcome {
    /// The provider key the importer will see: `torrent:<infohash>` or
    /// `soulseek:<user>|<directory>`. A Soulseek job keeps its local download
    /// folder leased until the job finishes with that candidate.
    Acquired {
        key: String,
        folder_lease: Option<SoulseekFolderLease>,
    },
    NotFound,
}

/// Acquire a release from torrents, then Soulseek. Only a confident match is
/// grabbed; otherwise this is `NotFound`, never the wrong album.
async fn try_acquire(
    state: &AppState,
    artist: &str,
    title: &str,
    expected_tracks: Option<usize>,
    track_titles: &[String],
    _quality: &str,
    allow_torrent: bool,
    excluded_soulseek: &HashSet<String>,
) -> Result<AcquireOutcome, StatusCode> {
    info!("acquire: {artist} - {title}: expected tracks {expected_tracks:?}");

    if allow_torrent {
        info!("acquire: {artist} - {title}: searching torrents");
        let torrent = find_release(artist, title, None).await;
        info!(
            "acquire: {artist} - {title}: torrent result {:?}",
            torrent.as_ref().map(|row| row.title.clone())
        );
        if let Some(chosen) = torrent {
            if let Some(magnet) = chosen.magnet {
                match add_torrent(state, magnet).await {
                    Ok(key) => {
                        return Ok(AcquireOutcome::Acquired {
                            key,
                            folder_lease: None,
                        })
                    }
                    Err(status) => warn!(
                        "acquire: {artist} - {title}: torrent add failed ({status:?}); trying Soulseek"
                    ),
                }
            }
        }
    } else {
        info!("acquire: {artist} - {title}: skipping torrents after a failed attempt");
    }

    if let Some(base) = state.config.soulseek_url.clone() {
        info!("acquire: {artist} - {title}: searching soulseek");
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        let mut excluded = excluded_soulseek.clone();
        let mut busy_waits = 0u32;
        loop {
            let Some(pick) = find_soulseek_release(
                &client,
                &base,
                artist,
                title,
                expected_tracks,
                None,
                track_titles,
                &excluded,
            )
            .await
            else {
                info!("acquire: {artist} - {title}: soulseek found nothing");
                return Ok(AcquireOutcome::NotFound);
            };
            let local_folder = sanitize_folder(&last_segment(&pick.remote_dir));
            let Some(lease) = state.claim_soulseek_folder(&local_folder) else {
                // Another job is using the same slskd download folder. Wait
                // for it briefly, then try the next candidate.
                busy_waits += 1;
                if busy_waits >= 90 {
                    excluded.insert(soulseek_key(&pick.username, &pick.remote_dir));
                    busy_waits = 0;
                } else {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                continue;
            };
            info!(
                "soulseek: chose {} file(s) from {} for {}",
                pick.files.len(),
                pick.username,
                pick.folder
            );
            if enqueue_soulseek(&client, &base, &pick).await {
                let key = soulseek_key(&pick.username, &pick.remote_dir);
                info!("soulseek: enqueued a release into {}", pick.folder);
                return Ok(AcquireOutcome::Acquired {
                    key,
                    folder_lease: Some(lease),
                });
            }
            drop(lease);
            info!("acquire: {artist} - {title}: soulseek found nothing");
            return Ok(AcquireOutcome::NotFound);
        }
    }

    Ok(AcquireOutcome::NotFound)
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
async fn add_torrent(state: &AppState, magnet: String) -> Result<String, StatusCode> {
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
        warn!(
            "torrent file fetch for {hash} returned {}",
            response.status()
        );
        return Err(StatusCode::BAD_GATEWAY);
    }
    let bytes = response.bytes().await.map_err(|error| {
        warn!("torrent file read failed for {hash}: {error}");
        StatusCode::BAD_GATEWAY
    })?;
    if bytes.len() < 100 || bytes.len() > 16 * 1024 * 1024 || !bytes.starts_with(b"d") {
        warn!(
            "torrent file for {hash} is not a torrent ({} bytes)",
            bytes.len()
        );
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
    Ok(format!("torrent:{}", hash.to_ascii_lowercase()))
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
    queries.push(
        format!("{artist_norm} {}", title_tokens.join(" "))
            .trim()
            .to_string(),
    );
    if !hint_tokens.is_empty() {
        queries.push(
            format!("{artist_norm} {}", hint_tokens.join(" "))
                .trim()
                .to_string(),
        );
    }
    if title_tokens.len() > 1 {
        let short = title_tokens
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join(" ");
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
    let expected_tokens: HashSet<String> = significant_tokens(&format!("{artist} {title}"))
        .into_iter()
        .chain(hint_tokens.iter().cloned())
        .collect();
    let needed = (title_tokens.len() + 1) / 2;

    let mut best: Option<&TorrentResult> = None;
    let mut best_score = i64::MIN;
    for row in rows {
        // A row The Pirate Bay lists with zero seeders has no complete copy
        // available; grabbing it only parks the worker on a dead transfer.
        if row.seeds == Some(0) {
            continue;
        }
        let haystack = normalize(&row.title);
        let artist_hit = artist_token.is_empty() || haystack.contains(&artist_token);
        if !artist_hit {
            continue;
        }
        // An artist's name can also be the album's name ("Florent Pagny -
        // Florent Pagny"), which made every other album by that artist look
        // like a title match. Refuse a row whose title carries words that are
        // neither the requested artist/title nor release metadata.
        if significant_tokens(&row.title)
            .into_iter()
            .any(|token| !expected_tokens.contains(&token) && !is_torrent_noise_token(&token))
        {
            continue;
        }
        let hits = title_tokens
            .iter()
            .filter(|token| {
                haystack
                    .split_whitespace()
                    .any(|word| word == token.as_str())
            })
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

/// Words uploaders put around an artist and album that describe the release
/// rather than name another work.
const TORRENT_NOISE_TOKENS: &[&str] = &[
    "flac",
    "lossless",
    "alac",
    "wav",
    "mp3",
    "v0",
    "v2",
    "320",
    "kbps",
    "vbr",
    "aac",
    "ogg",
    "opus",
    "m4a",
    "web",
    "webrip",
    "rip",
    "cd",
    "disc",
    "disk",
    "vinyl",
    "lp",
    "ep",
    "single",
    "album",
    "deluxe",
    "edition",
    "bonus",
    "track",
    "tracks",
    "explicit",
    "clean",
    "digital",
    "download",
    "retail",
    "promo",
    "official",
    "remaster",
    "remastered",
    "anniversary",
    "special",
    "limited",
    "version",
    "complete",
    "box",
    "set",
    "integrale",
    "intégrale",
    "collector",
    "inclus",
    "france",
    "french",
    "fr",
    "uk",
    "us",
    "eu",
    "xw",
];

fn is_torrent_noise_token(token: &str) -> bool {
    TORRENT_NOISE_TOKENS.contains(&token)
        || token.chars().all(|character| character.is_ascii_digit())
        || token
            .strip_prefix("cd")
            .map(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
            .unwrap_or(false)
        || token
            .strip_prefix("disc")
            .map(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
            .unwrap_or(false)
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
    let url = format!("https://apibay.org/q.php?q={}&cat=0", urlencoding(q));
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
    #[serde(default)]
    progress_bytes: u64,
    #[serde(default)]
    total_bytes: u64,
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

// ---------------------------------------------------------------------------
// Safety: only real, ClamAV-clean audio ever enters the library
// ---------------------------------------------------------------------------

const AUDIO_EXTENSIONS: &[&str] = &[
    "flac", "alac", "ape", "wv", "aiff", "aif", "wav", "mp3", "m4a", "aac", "ogg", "oga", "opus",
    "dsf", "dff", "wma", "mpc",
];
const FORBIDDEN_EXTENSIONS: &[&str] = &[
    "exe", "scr", "bat", "cmd", "com", "msi", "vbs", "js", "jse", "jar", "ps1", "dll", "sh", "bin",
    "app", "apk", "iso", "img", "dmg", "lnk", "reg", "pif", "hta", "cpl", "wsf",
];
const FORBIDDEN_TOKENS: &[&str] = &[
    "keygen",
    "crack",
    "serial",
    "warez",
    "password",
    "passwd",
    "activator",
    "patcher",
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
    command.args(["-v", "error", "-y", "-i"]).arg(source).args([
        "-map",
        "0:a:0",
        "-map_metadata",
        "0",
        "-vn",
    ]);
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
        warn!(
            "transcode: output invalid or infected for {}",
            source.display()
        );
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
        return move_file(source, &destination).await.then_some(destination);
    }
    if target_ext.is_none() {
        // A lossy source cannot become FLAC; keep it rather than upconvert.
        return move_file(source, &destination).await.then_some(destination);
    }
    if !transcode_file(source, &destination, quality).await {
        return None;
    }
    let _ = tokio::fs::remove_file(source).await;
    Some(destination)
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
        warn!(
            "import: {} is not readable audio; quarantining",
            source.display()
        );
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
// Reading a file's title for mapping it to the frozen edition's tracklist
// ---------------------------------------------------------------------------

struct AudioTags {
    title: String,
}

#[derive(Debug, Deserialize)]
struct FfprobeOutput {
    #[serde(default)]
    format: Option<FfprobeFormat>,
}

#[derive(Debug, Deserialize)]
struct FfprobeFormat {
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
            "format_tags=title",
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
    let title = ffprobe_tag(&format.tags, "title")?.trim().to_string();
    if title.is_empty() {
        return None;
    }
    Some(AudioTags { title })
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
    #[serde(default, rename = "hasFreeUploadSlot")]
    has_free_upload_slot: bool,
    #[serde(default, rename = "queueLength")]
    queue_length: u64,
    #[serde(default, rename = "uploadSpeed")]
    upload_speed: u64,
}

#[derive(Debug, Clone, Deserialize)]
struct SlskdFile {
    #[serde(default)]
    id: String,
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

/// The key a Soulseek job is tracked under. slskd reports its directory with
/// backslashes; the acquisition pick may have normalized them, so both sides
/// go through this one spelling.
fn soulseek_key(username: &str, directory: &str) -> String {
    format!("soulseek:{username}|{}", directory.replace('\\', "/"))
}

/// Run a slskd search and return its responses (empty on any failure).
async fn soulseek_search(client: &reqwest::Client, base: &str, query: &str) -> Vec<SlskdResponse> {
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
    let mut completed = false;
    // A broad artist search can draw over a hundred peers and take a minute
    // to collect and persist its responses. Polling for only 30s returned an
    // empty list while slskd was still working, and deleting the in-progress
    // search made slskd fail to finalize it.
    for _ in 0..80 {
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
            completed = true;
            break;
        }
    }
    if completed {
        let _ = client
            .delete(format!("{base}/api/v0/searches/{id}"))
            .send()
            .await;
    } else {
        warn!("slskd search {query:?} did not complete in time");
    }
    responses
}

/// Choose the safest, best-matching directory: all audio, none forbidden, a
/// plausible size, the artist and at least half the album's words, and — when
/// known — the right number of tracks (±1). Prefer lossless.
fn pick_soulseek_filtered(
    responses: &[SlskdResponse],
    artist: &str,
    title: &str,
    expected_tracks: Option<usize>,
    query: Option<&str>,
    track_titles: &[String],
    excluded: &HashSet<String>,
) -> Option<SoulseekPick> {
    let artist_token = first_token(artist);
    let artist_tokens: HashSet<String> = significant_tokens(artist).into_iter().collect();
    let multi_artist = artist.contains(',')
        || artist.contains('&')
        || artist.to_ascii_lowercase().contains(" feat")
        || artist_tokens.len() > 2;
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
            if files.is_empty() || excluded.contains(&soulseek_key(&response.username, &dir)) {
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
            // A soundtrack or collaboration can sit under a different
            // performer's name (or none): for multi-artist credits, let the
            // album folder and tracklist carry the confidence check.
            let artist_hit = multi_artist
                || artist_token.is_empty()
                || artist_tokens
                    .iter()
                    .any(|token| haystack.split_whitespace().any(|word| word == token));
            if !artist_hit {
                continue;
            }
            // Match the album title against the album folder, not the whole
            // path: every folder under "Florent Pagny/" contains the artist's
            // name, which must not make each of their other albums look like
            // a self-titled one.
            let album_scope = album_scope(&dir);
            let album_words: HashSet<&str> = album_scope.split_whitespace().collect();
            let hits = title_tokens
                .iter()
                .filter(|token| album_words.contains(token.as_str()))
                .count();
            let hint_hits = hint_tokens
                .iter()
                .filter(|token| haystack.contains(token.as_str()))
                .count();
            let track_hits = expected_titles
                .iter()
                .filter(|track| haystack.contains(track.as_str()))
                .count();
            let self_titled = !title_tokens.is_empty()
                && title_tokens
                    .iter()
                    .all(|token| artist_tokens.contains(token));
            let title_ok = if title_tokens.is_empty() {
                true
            } else if self_titled {
                let base_ok = hits >= needed.max(1);
                let mut removed = HashSet::new();
                let extra = album_scope.split_whitespace().any(|word| {
                    if artist_tokens.contains(word) && removed.insert(word.to_string()) {
                        false
                    } else {
                        word.len() >= 2
                            && !title_tokens.iter().any(|token| token == word)
                            && !is_torrent_noise_token(word)
                    }
                });
                base_ok && !extra
            } else {
                hits >= needed.max(1)
            };
            let track_ok = expected_titles.is_empty()
                || track_hits >= ((expected_titles.len() + 1) / 2).max(1);
            let strong_tracks =
                !expected_titles.is_empty() && track_hits * 4 >= expected_titles.len() * 3;
            let hint_ok = !hint_tokens.is_empty() && hint_hits >= 1;
            if !((title_ok && track_ok) || hint_ok || strong_tracks) {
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
            let peer_bonus = if response.has_free_upload_slot {
                1_200
            } else {
                0
            } - (response.queue_length.min(50) as i64) * 30
                + (response.upload_speed.min(5_000_000) / 100_000) as i64;
            let score = (hits as i64) * 1000
                + (hint_hits as i64) * 800
                + (track_hits as i64) * 200
                + quality * 100
                - track_penalty * 10
                + peer_bonus;
            let pick = SoulseekPick {
                username: response.username.clone(),
                folder: sanitize_folder(&format!("{artist} - {title}")),
                remote_dir: dir.clone(),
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

#[cfg(test)]
fn pick_soulseek(
    responses: &[SlskdResponse],
    artist: &str,
    title: &str,
    expected_tracks: Option<usize>,
    query: Option<&str>,
    track_titles: &[String],
) -> Option<SoulseekPick> {
    pick_soulseek_filtered(
        responses,
        artist,
        title,
        expected_tracks,
        query,
        track_titles,
        &HashSet::new(),
    )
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

/// The distinctive words of a title for a shorter Soulseek query; long
/// soundtrack titles and strings of small words otherwise return nothing.
fn title_keywords(value: &str) -> Vec<String> {
    const STOP: &[&str] = &[
        "a",
        "an",
        "and",
        "at",
        "de",
        "des",
        "du",
        "et",
        "for",
        "from",
        "ft",
        "feat",
        "in",
        "la",
        "le",
        "les",
        "live",
        "motion",
        "music",
        "of",
        "on",
        "original",
        "picture",
        "soundtrack",
        "the",
        "to",
        "with",
    ];
    significant_tokens(value)
        .into_iter()
        .filter(|token| !STOP.contains(&token.as_str()))
        .collect()
}

async fn find_soulseek_release(
    client: &reqwest::Client,
    base: &str,
    artist: &str,
    title: &str,
    expected_tracks: Option<usize>,
    query: Option<&str>,
    track_titles: &[String],
    excluded: &HashSet<String>,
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
    let short_title = title_keywords(title)
        .into_iter()
        .take(3)
        .collect::<Vec<_>>()
        .join(" ");
    let primary_artist = artist
        .split([',', '&'])
        .next()
        .unwrap_or(artist)
        .trim()
        .to_string();
    let multi_artist = primary_artist.len() < artist.trim().len();
    if !short_title.is_empty()
        && short_title != normalize(title)
        && (multi_artist || significant_tokens(title).len() > 4)
    {
        if multi_artist {
            search_queries.push(format!("{primary_artist} {short_title}"));
        }
        search_queries.push(short_title);
    }
    search_queries.push(artist.to_string());
    let mut searched: HashSet<String> = HashSet::new();
    for search_query in search_queries {
        if !searched.insert(search_query.to_lowercase()) {
            continue;
        }
        let responses = soulseek_search(client, base, &search_query).await;
        if let Some(pick) = pick_soulseek_filtered(
            &responses,
            artist,
            title,
            expected_tracks,
            hint.as_deref(),
            track_titles,
            excluded,
        ) {
            return Some(pick);
        }
    }
    None
}

async fn enqueue_soulseek(client: &reqwest::Client, base: &str, pick: &SoulseekPick) -> bool {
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

/// slskd files downloads under the remote directory's last segment, with
/// characters the filesystem dislikes replaced. Look for that first, then
/// the raw leaf in case slskd kept it unchanged.
fn soulseek_local_dir(downloads_root: &std::path::Path, directory: &str) -> std::path::PathBuf {
    let leaf = last_segment(directory);
    let sanitized = downloads_root.join(sanitize_folder(&leaf));
    if sanitized.is_dir() {
        sanitized
    } else {
        let exact = downloads_root.join(&leaf);
        if exact.is_dir() {
            exact
        } else {
            sanitized
        }
    }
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

/// The last path segment of a remote directory, either slash style.
fn last_segment(directory: &str) -> String {
    directory
        .replace('\\', "/")
        .rsplit('/')
        .find(|segment| !segment.is_empty())
        .unwrap_or(directory)
        .to_string()
}

/// The folder that names the album: the leaf, or the parent when the leaf is
/// a CD/disc segment of a multi-disc share.
fn album_scope(directory: &str) -> String {
    let normalized = directory.replace('\\', "/");
    let mut segments: Vec<&str> = normalized
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    if let Some(last) = segments.last().copied() {
        let leaf = normalize(last);
        let is_disc = leaf
            .split_whitespace()
            .next()
            .map(|word| {
                matches!(word, "cd" | "disc" | "disk" | "disque")
                    || word
                        .strip_prefix("cd")
                        .map(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
                        .unwrap_or(false)
            })
            .unwrap_or(false);
        if is_disc && segments.len() > 1 {
            segments.pop();
        }
    }
    normalize(segments.last().copied().unwrap_or(""))
}

// ---------------------------------------------------------------------------
// Requests, approval, gaps, and the live dashboard behind the admin screen
// ---------------------------------------------------------------------------

/// Bytes moved and total bytes for an in-flight torrent, from rqbit's stats.
async fn torrent_progress(
    client: &reqwest::Client,
    state: &AppState,
    hash: &str,
) -> (Option<i64>, Option<i64>) {
    let url = format!("{}/torrents/{hash}/stats/v1", state.config.rqbit_url);
    let stats: RqbitStats = match client.get(&url).send().await {
        Ok(response) => match response.error_for_status() {
            Ok(response) => match response.json().await {
                Ok(stats) => stats,
                Err(_) => return (None, None),
            },
            Err(_) => return (None, None),
        },
        Err(_) => return (None, None),
    };
    // Until the metadata arrives there is no total to show, and a `0 / 0`
    // bar would be worse than the last known numbers.
    if stats.total_bytes == 0 {
        return (None, None);
    }
    (
        Some(i64::try_from(stats.progress_bytes).unwrap_or(i64::MAX)),
        Some(i64::try_from(stats.total_bytes).unwrap_or(i64::MAX)),
    )
}

/// Fetch every active slskd download in one call.
async fn slskd_downloads(client: &reqwest::Client, state: &AppState) -> Vec<SlskdUserDownloads> {
    let Some(base) = state.config.soulseek_url.as_deref() else {
        return Vec::new();
    };
    match client
        .get(format!("{base}/api/v0/transfers/downloads"))
        .send()
        .await
    {
        Ok(response) => match response.error_for_status() {
            Ok(response) => response.json().await.unwrap_or_default(),
            Err(_) => Vec::new(),
        },
        Err(_) => Vec::new(),
    }
}

/// Bytes moved and total bytes for one Soulseek directory, keyed by the same
/// `user|directory` the importer uses.
fn soulseek_progress(users: &[SlskdUserDownloads], key: &str) -> (Option<i64>, Option<i64>) {
    let Some((wanted_user, directory)) = key.split_once('|') else {
        return (None, None);
    };
    let directory = directory.replace('\\', "/");
    let Some(user) = users.iter().find(|user| user.username == wanted_user) else {
        return (None, None);
    };
    let Some(transfer) = user
        .directories
        .iter()
        .find(|transfer| transfer.directory.replace('\\', "/") == directory)
    else {
        return (None, None);
    };
    let total: u64 = transfer.files.iter().map(|file| file.size).sum();
    if total == 0 {
        return (None, None);
    }
    let moved: u64 = transfer
        .files
        .iter()
        .map(|file| file.bytes_transferred.min(file.size))
        .sum();
    (
        Some(i64::try_from(moved).unwrap_or(i64::MAX)),
        Some(i64::try_from(total).unwrap_or(i64::MAX)),
    )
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
    fn refuses_a_zero_seed_torrent() {
        let rows = vec![row("Burial - Untrue (2007) [FLAC]", 0)];
        assert!(pick_best_release(&rows, "Burial", "Untrue", None).is_none());
    }

    #[test]
    fn refuses_another_album_when_the_artist_name_is_the_album_title() {
        let rows = vec![
            row("Florent Pagny - C'est Comme Ca", 20),
            row("Florent Pagny - 2 Bis (2023)", 10),
        ];
        assert!(pick_best_release(&rows, "Florent Pagny", "Florent Pagny", None).is_none());
        let rows = vec![row("Florent Pagny - Florent Pagny (2008) [FLAC]", 2)];
        let best = pick_best_release(&rows, "Florent Pagny", "Florent Pagny", None).unwrap();
        assert!(best.title.contains("2008"));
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
            id: String::new(),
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
            has_free_upload_slot: true,
            queue_length: 0,
            upload_speed: 0,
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
        assert!(pick_soulseek(&[response], "김범수", "Kim Bum Soo", Some(15), None, &[]).is_none());
    }

    #[test]
    fn soulseek_matches_the_album_folder_not_the_artist_parent() {
        let file = |path: &str| SlskdFile {
            id: String::new(),
            filename: path.to_string(),
            size: 30 * 1024 * 1024,
            state: None,
            is_locked: false,
            bytes_transferred: 0,
        };
        let wrong = SlskdResponse {
            username: "peer".to_string(),
            has_free_upload_slot: true,
            queue_length: 0,
            upload_speed: 0,
            files: (1..=15)
                .map(|track| {
                    file(&format!(
                        "music/Florent Pagny/Grandeur nature (2025)/{track:02} - Song {track}.flac"
                    ))
                })
                .collect(),
        };
        assert!(pick_soulseek(
            &[wrong],
            "Florent Pagny",
            "Florent Pagny",
            Some(15),
            None,
            &[]
        )
        .is_none());
        let right = SlskdResponse {
            username: "peer".to_string(),
            has_free_upload_slot: true,
            queue_length: 0,
            upload_speed: 0,
            files: (1..=15)
                .map(|track| {
                    file(&format!(
                        "music/Florent Pagny/Florent Pagny (2008)/{track:02} - Song {track}.flac"
                    ))
                })
                .collect(),
        };
        assert!(pick_soulseek(
            &[right],
            "Florent Pagny",
            "Florent Pagny",
            Some(15),
            None,
            &[]
        )
        .is_some());
    }

    #[test]
    fn soulseek_rejects_a_wrong_self_titled_compilation() {
        let file = |path: &str| SlskdFile {
            id: String::new(),
            filename: path.to_string(),
            size: 30 * 1024 * 1024,
            state: None,
            is_locked: false,
            bytes_transferred: 0,
        };
        let target: Vec<String> = (1..=15).map(|track| format!("Target {track}")).collect();
        let wrong = SlskdResponse {
            username: "peer".to_string(),
            has_free_upload_slot: true,
            queue_length: 0,
            upload_speed: 0,
            files: (1..=15)
                .map(|track| {
                    file(&format!(
                        "music/Florent Pagny/Florent Pagny (1999)/{track:02} - Other {track}.flac"
                    ))
                })
                .collect(),
        };
        assert!(pick_soulseek(
            &[wrong],
            "Florent Pagny",
            "Florent Pagny",
            Some(15),
            None,
            &target
        )
        .is_none());
        let right = SlskdResponse {
            username: "peer".to_string(),
            has_free_upload_slot: true,
            queue_length: 0,
            upload_speed: 0,
            files: (1..=15)
                .map(|track| {
                    file(&format!(
                        "music/Florent Pagny/Florent Pagny (2008)/{track:02} - Target {track}.flac"
                    ))
                })
                .collect(),
        };
        assert!(pick_soulseek(
            &[right],
            "Florent Pagny",
            "Florent Pagny",
            Some(15),
            None,
            &target
        )
        .is_some());
    }

    #[test]
    fn short_title_query_keeps_distinctive_words() {
        let top_gun = title_keywords("Top Gun: Maverick: Music From the Motion Picture");
        assert_eq!(
            top_gun.into_iter().take(3).collect::<Vec<_>>().join(" "),
            "top gun maverick"
        );
        let live = title_keywords("Live at the Royal Albert Hall");
        assert_eq!(
            live.into_iter().take(3).collect::<Vec<_>>().join(" "),
            "royal albert hall"
        );
    }

    #[test]
    fn multi_artist_soundtrack_matches_without_the_artist_folder_name() {
        let file = |path: &str| SlskdFile {
            id: String::new(),
            filename: path.to_string(),
            size: 30 * 1024 * 1024,
            state: None,
            is_locked: false,
            bytes_transferred: 0,
        };
        let target: Vec<String> = (1..=13).map(|track| format!("Target {track}")).collect();
        let response = SlskdResponse {
            username: "peer".to_string(),
            has_free_upload_slot: true,
            queue_length: 0,
            upload_speed: 0,
            files: (1..=13)
                .map(|track| {
                    file(&format!(
                        "Soundtracks/Top Gun Maverick (2022)/{track:02} - Target {track}.flac"
                    ))
                })
                .collect(),
        };
        assert!(pick_soulseek(
            &[response],
            "Lorne Balfe, Harold Faltermeyer, Lady Gaga & Hans Zimmer",
            "Top Gun: Maverick: Music From the Motion Picture",
            Some(13),
            None,
            &target
        )
        .is_some());
    }

    #[test]
    fn excluded_soulseek_candidate_is_skipped_for_the_next_peer() {
        let file = |path: &str| SlskdFile {
            id: String::new(),
            filename: path.to_string(),
            size: 30 * 1024 * 1024,
            state: None,
            is_locked: false,
            bytes_transferred: 0,
        };
        let make = |username: &str| SlskdResponse {
            username: username.to_string(),
            has_free_upload_slot: true,
            queue_length: 0,
            upload_speed: 0,
            files: (1..=15)
                .map(|track| {
                    file(&format!(
                        "music/Florent Pagny/Florent Pagny (2008)/{track:02} - Target {track}.flac"
                    ))
                })
                .collect(),
        };
        let target: Vec<String> = (1..=15).map(|track| format!("Target {track}")).collect();
        let first = make("first");
        let second = make("second");
        let excluded = HashSet::from([soulseek_key(
            "first",
            "music/Florent Pagny/Florent Pagny (2008)",
        )]);
        let pick = pick_soulseek_filtered(
            &[first, second],
            "Florent Pagny",
            "Florent Pagny",
            Some(15),
            None,
            &target,
            &excluded,
        )
        .unwrap();
        assert_eq!(pick.username, "second");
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
    fn soulseek_keys_normalize_the_directory_separator() {
        assert_eq!(
            soulseek_key("Sugar33", "@@jcbld\\slsk music\\Techno\\Burial"),
            soulseek_key("Sugar33", "@@jcbld/slsk music/Techno/Burial")
        );
    }

    #[test]
    fn soulseek_progress_sums_bytes_and_never_exceeds_the_total() {
        let file = |size: u64, moved: u64| SlskdFile {
            id: String::new(),
            filename: "Music/Album/01.flac".to_string(),
            size,
            state: None,
            is_locked: false,
            bytes_transferred: moved,
        };
        let users = vec![SlskdUserDownloads {
            username: "peer".to_string(),
            directories: vec![SlskdDirectory {
                directory: "Music\\Album".to_string(),
                files: vec![file(100, 80), file(200, 250)],
            }],
        }];
        assert_eq!(
            soulseek_progress(&users, "peer|Music/Album"),
            (Some(280), Some(300))
        );
        assert_eq!(soulseek_progress(&users, "peer|Elsewhere"), (None, None));
    }
}
