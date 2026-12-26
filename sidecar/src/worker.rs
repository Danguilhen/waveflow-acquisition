//! RFC-033 external worker: call the server, claim an `acquire.release` job,
//! fetch it, deliver its files through the server's upload sessions, and
//! report the manifest. The worker never serves HTTP and never writes into a
//! library.

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::task::JoinSet;
use tracing::{info, warn};

use super::*;

const WORKER_PROTOCOL: &str = "1-draft";
const WORKER_CAPABILITIES: [&str; 2] = ["job:acquire.release", "library:deliver"];
const KINDS: [&str; 1] = ["acquire.release"];
/// A download that has not moved a byte for this long is holding up the
/// single-worker queue behind a dead swarm or an unserved Soulseek peer;
/// release the job and try the next.
const DOWNLOAD_STALL_LIMIT: Duration = Duration::from_secs(180);
/// How many different Soulseek peers to try for one job before giving up.
const MAX_SOULSEEK_ATTEMPTS: usize = 3;
/// Upper bound on jobs run at once, even if the server advertises more.
const MAX_WORKER_JOBS: i64 = 16;

#[derive(Debug, Deserialize)]
struct HelloAnswer {
    #[serde(default)]
    worker_name: String,
    protocol: Option<String>,
    #[serde(default)]
    protocols: Vec<String>,
    #[serde(default)]
    recognised: Vec<String>,
    #[serde(default)]
    unknown: Vec<String>,
    #[serde(default)]
    max_jobs: i64,
}

#[derive(Debug, Deserialize)]
struct ClaimAnswer {
    #[serde(default)]
    jobs: Vec<ServerJob>,
}

#[derive(Debug, Clone, Deserialize)]
struct ServerJob {
    job_id: String,
    attempt_id: String,
    kind: String,
    library_id: String,
    payload: serde_json::Value,
    attempt: i64,
    attempt_deadline: i64,
    heartbeat_interval_ms: i64,
}

#[derive(Debug, Clone, Deserialize)]
struct AcquirePayload {
    release: Edition,
    #[serde(default)]
    quality: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct Edition {
    release_mbid: String,
    title: String,
    artist: String,
    tracks: Vec<EditionTrack>,
}

#[derive(Debug, Clone, Deserialize)]
struct EditionTrack {
    track_mbid: String,
    #[serde(default)]
    disc: i64,
    position: i64,
    title: String,
}

#[derive(Debug, Default)]
struct JobControl {
    phase: Mutex<String>,
    key: Mutex<Option<String>>,
    stop: AtomicBool,
}

impl JobControl {
    fn new() -> Self {
        Self {
            phase: Mutex::new("searching".to_owned()),
            key: Mutex::new(None),
            stop: AtomicBool::new(false),
        }
    }
    fn set_phase(&self, phase: &str) {
        *self.phase.lock().unwrap_or_else(|held| held.into_inner()) = phase.to_owned();
    }
    fn set_key(&self, key: Option<String>) {
        *self.key.lock().unwrap_or_else(|held| held.into_inner()) = key;
    }
    fn is_stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
    fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }
    fn snapshot(&self) -> (String, Option<String>) {
        (
            self.phase
                .lock()
                .unwrap_or_else(|held| held.into_inner())
                .clone(),
            self.key
                .lock()
                .unwrap_or_else(|held| held.into_inner())
                .clone(),
        )
    }
}

struct PreparedFile {
    track_mbid: String,
    path: PathBuf,
    full_hash: String,
    size: i64,
    extension: String,
}

#[derive(Debug, Deserialize)]
struct OfferVerdict {
    full_hash: String,
    decision: String,
    #[serde(default)]
    track_id: Option<String>,
    #[serde(default)]
    session: Option<DeliverySession>,
}

#[derive(Debug, Clone, Deserialize)]
struct DeliverySession {
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    next_chunk: i64,
    #[serde(default)]
    received_bytes: i64,
    #[serde(default)]
    chunk_bytes: i64,
}

#[derive(Debug, Deserialize)]
struct DeliveryVerdicts {
    #[serde(default)]
    verdicts: Vec<OfferVerdict>,
}

enum PipelineOutcome {
    Stopped,
    NotFound(String),
    Failed(&'static str, String),
    Delivered(Vec<serde_json::Value>),
}

enum DeliveryError {
    Stopped,
    Failed(&'static str, String),
}

fn log_job_result(result: std::result::Result<Result<()>, tokio::task::JoinError>) {
    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) => warn!("worker: job ended with a worker error: {error:#}"),
        Err(error) if error.is_cancelled() => {}
        Err(error) => warn!("worker: job task failed: {error}"),
    }
}

pub async fn worker_loop(state: Arc<AppState>) -> Result<()> {
    let client = Client::builder()
        .timeout(Duration::from_secs(45))
        .build()
        .context("could not build the worker HTTP client")?;
    let mut greeted = false;
    let mut limit = 1usize;
    let mut jobs: JoinSet<Result<()>> = JoinSet::new();
    loop {
        while let Some(finished) = jobs.try_join_next() {
            log_job_result(finished);
        }
        if !greeted {
            match hello(&state, &client).await {
                Ok(answer) if answer.protocol.as_deref() == Some(WORKER_PROTOCOL) => {
                    limit = answer.max_jobs.clamp(1, MAX_WORKER_JOBS) as usize;
                    info!(
                        "worker: hello accepted as {} (max {} job(s), running up to {limit}, recognised {:?}{})",
                        answer.worker_name,
                        answer.max_jobs,
                        answer.recognised,
                        if answer.unknown.is_empty() {
                            String::new()
                        } else {
                            format!(", unknown {:?}", answer.unknown)
                        }
                    );
                    greeted = true;
                }
                Ok(answer) => {
                    warn!(
                        "worker: server agreed no protocol; it speaks {:?}, this worker offers {:?}",
                        answer.protocols, WORKER_PROTOCOL
                    );
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
                Err(error) => {
                    warn!("worker: hello failed: {error:#}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
            if !greeted {
                continue;
            }
        }
        if jobs.len() < limit {
            match claim_job(&state, &client).await {
                Ok(Some(job)) => {
                    let job_state = state.clone();
                    let job_client = client.clone();
                    jobs.spawn(async move { run_job(job_state, job_client, job).await });
                }
                Ok(None) => {}
                Err(error) => {
                    warn!("worker: claim failed: {error:#}");
                    greeted = false;
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
            continue;
        }
        if let Some(finished) = jobs.join_next().await {
            log_job_result(finished);
        }
    }
}

fn hello_body() -> serde_json::Value {
    json!({
        "protocols": [WORKER_PROTOCOL],
        "software": {
            "name": "waveflow-acquisition",
            "version": env!("CARGO_PKG_VERSION"),
        },
        "capabilities": WORKER_CAPABILITIES,
    })
}

async fn hello(state: &AppState, client: &Client) -> Result<HelloAnswer> {
    let response = client
        .post(format!("{}/api/v2/worker/hello", state.config.waveflow_url))
        .bearer_auth(&state.config.worker_token)
        .json(&hello_body())
        .send()
        .await
        .context("hello request failed")?;
    let status = response.status();
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("hello returned {status}: {}", text.trim()));
    }
    response.json().await.context("hello answer unreadable")
}

async fn claim_job(state: &AppState, client: &Client) -> Result<Option<ServerJob>> {
    let response = client
        .post(format!(
            "{}/api/v2/worker/jobs/claim",
            state.config.waveflow_url
        ))
        .bearer_auth(&state.config.worker_token)
        .json(&json!({ "kinds": KINDS, "count": 1, "wait_seconds": 30 }))
        .send()
        .await
        .context("claim request failed")?;
    let status = response.status();
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        return Err(anyhow!("claim returned {status}: {}", text.trim()));
    }
    let answer: ClaimAnswer = response.json().await.context("claim answer unreadable")?;
    Ok(answer.jobs.into_iter().next())
}

async fn run_job(state: Arc<AppState>, client: Client, job: ServerJob) -> Result<()> {
    info!(
        "worker: claimed {} ({}) in library {}, attempt {}",
        job.job_id, job.kind, job.library_id, job.attempt
    );
    if job.kind != "acquire.release" {
        report_failure(
            &state,
            &client,
            &job,
            "failed",
            "unavailable",
            &format!("unsupported job kind {}", job.kind),
        )
        .await;
        return Ok(());
    }
    let payload: AcquirePayload = match serde_json::from_value(job.payload.clone()) {
        Ok(payload) => payload,
        Err(error) => {
            report_failure(
                &state,
                &client,
                &job,
                "failed",
                "internal",
                &format!("invalid acquire.release payload: {error}"),
            )
            .await;
            return Ok(());
        }
    };
    let quality = payload
        .quality
        .clone()
        .filter(|quality| valid_quality(quality))
        .unwrap_or_else(|| state.config.quality.clone());
    let staging = state.config.data_dir.join("jobs").join(format!(
        "{}-{}",
        safe_id(&job.job_id),
        safe_id(&job.attempt_id)
    ));
    let _ = tokio::fs::remove_dir_all(&staging).await;
    tokio::fs::create_dir_all(&staging).await?;

    let control = Arc::new(JobControl::new());
    let heartbeat_state = state.clone();
    let heartbeat_client = client.clone();
    let heartbeat_job = job.clone();
    let heartbeat_control = control.clone();
    let heartbeat = tokio::spawn(async move {
        heartbeat_loop(
            heartbeat_state,
            &heartbeat_client,
            &heartbeat_job,
            &heartbeat_control,
        )
        .await;
    });

    let outcome = execute_job(
        &state, &client, &job, &payload, &quality, &staging, &control,
    )
    .await;

    match outcome {
        PipelineOutcome::Stopped => {
            info!("worker: job {} stopped by the server", job.job_id);
        }
        PipelineOutcome::NotFound(detail) => {
            report_failure(&state, &client, &job, "not_found", "", &detail).await;
        }
        PipelineOutcome::Failed(code, detail) => {
            report_failure(&state, &client, &job, "failed", code, &detail).await;
        }
        PipelineOutcome::Delivered(manifest) => {
            report_success(&state, &client, &job, manifest, &control).await;
        }
    }

    control.stop();
    heartbeat.abort();
    let _ = tokio::fs::remove_dir_all(&staging).await;
    Ok(())
}

fn safe_id(value: &str) -> String {
    value
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '-')
        .collect()
}

async fn heartbeat_loop(
    state: Arc<AppState>,
    client: &Client,
    job: &ServerJob,
    control: &JobControl,
) {
    let interval = Duration::from_millis(job.heartbeat_interval_ms.max(1_000) as u64);
    loop {
        if control.is_stopped() {
            break;
        }
        let (phase, key) = control.snapshot();
        let (done, total) = progress_for(&state, client, key.as_deref()).await;
        let body = json!({
            "attempt_id": job.attempt_id,
            "phase": phase,
            "done": done,
            "total": total,
        });
        match client
            .post(format!(
                "{}/api/v2/worker/jobs/{}/heartbeat",
                state.config.waveflow_url, job.job_id
            ))
            .bearer_auth(&state.config.worker_token)
            .json(&body)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {}
            Ok(response) if matches!(response.status().as_u16(), 404 | 409 | 410) => {
                if response.status().as_u16() == 409 {
                    let text = response.text().await.unwrap_or_default();
                    if !text.contains("worker_attempt_ended") {
                        warn!(
                            "worker: heartbeat for {} returned 409: {}",
                            job.job_id,
                            text.trim()
                        );
                    }
                }
                control.stop();
                break;
            }
            Ok(response) => {
                warn!(
                    "worker: heartbeat for {} returned {}",
                    job.job_id,
                    response.status()
                );
            }
            Err(error) => warn!("worker: heartbeat for {} failed: {error}", job.job_id),
        }
        tokio::time::sleep(interval).await;
    }
}

async fn progress_for(
    state: &AppState,
    client: &Client,
    key: Option<&str>,
) -> (Option<i64>, Option<i64>) {
    let Some(key) = key else {
        return (None, None);
    };
    if let Some(hash) = key.strip_prefix("torrent:") {
        torrent_progress(client, state, hash).await
    } else if let Some(rest) = key.strip_prefix("soulseek:") {
        let downloads = slskd_downloads(client, state).await;
        soulseek_progress(&downloads, rest)
    } else {
        (None, None)
    }
}

async fn execute_job(
    state: &AppState,
    client: &Client,
    job: &ServerJob,
    payload: &AcquirePayload,
    quality: &str,
    staging: &Path,
    control: &JobControl,
) -> PipelineOutcome {
    let edition = &payload.release;
    let expected_tracks = Some(edition.tracks.len());
    let track_titles: Vec<String> = edition
        .tracks
        .iter()
        .map(|track| track.title.clone())
        .collect();
    control.set_phase("searching");
    if control.is_stopped() {
        return PipelineOutcome::Stopped;
    }
    info!(
        "worker: acquiring {} - {} ({}) for release {} at {}",
        edition.artist, edition.title, job.job_id, edition.release_mbid, quality
    );
    let poll = Duration::from_secs(state.config.import_interval_secs.clamp(1, 5));
    let mut allow_torrent = true;
    let mut excluded_soulseek: HashSet<String> = HashSet::new();
    let mut soulseek_attempts = 0usize;
    let mut last_failure: Option<(&'static str, String)> = None;
    let local_files: Vec<PathBuf> = 'acquire: loop {
        control.set_phase("searching");
        if control.is_stopped() {
            return PipelineOutcome::Stopped;
        }
        let (key, _folder_lease) = match try_acquire(
            state,
            &edition.artist,
            &edition.title,
            expected_tracks,
            &track_titles,
            quality,
            allow_torrent,
            &excluded_soulseek,
        )
        .await
        {
            Ok(AcquireOutcome::Acquired { key, folder_lease }) => (key, folder_lease),
            Ok(AcquireOutcome::NotFound) => {
                if let Some((code, detail)) = last_failure.take() {
                    return PipelineOutcome::Failed(code, detail);
                }
                return PipelineOutcome::NotFound(format!(
                    "no release found for {} - {}",
                    edition.artist, edition.title
                ));
            }
            Err(status) => {
                return PipelineOutcome::Failed(
                    "unavailable",
                    format!("acquirement failed with {status:?}"),
                )
            }
        };
        control.set_key(Some(key.clone()));
        control.set_phase("downloading");
        let mut last_progress = 0u64;
        let mut last_progress_at = Instant::now();
        let (candidate_paths, candidate_failure): (
            Option<Vec<PathBuf>>,
            Option<(&'static str, String)>,
        ) = loop {
            if control.is_stopped() {
                if let Some(hash) = key.strip_prefix("torrent:") {
                    delete_torrent(client, state, hash).await;
                } else if key.starts_with("soulseek:") {
                    cancel_soulseek_downloads(client, state, &key).await;
                }
                return PipelineOutcome::Stopped;
            }
            if now_ms() > job.attempt_deadline {
                return PipelineOutcome::Failed(
                    "timed_out",
                    "the worker ran past the server's attempt deadline".to_owned(),
                );
            }
            let imported = if let Some(hash) = key.strip_prefix("torrent:") {
                import_finished_torrent(client, state, hash, staging, quality, control).await
            } else if let Some(rest) = key.strip_prefix("soulseek:") {
                match import_finished_soulseek(client, state, rest, staging, quality, control).await
                {
                    Ok(SoulseekImport::Pending) => Ok(None),
                    Ok(SoulseekImport::Done(paths)) => Ok(Some(paths)),
                    Ok(SoulseekImport::Rejected(detail)) => {
                        break (None, Some(("rejected_content", detail)));
                    }
                    Err(error) => Err(error),
                }
            } else {
                return PipelineOutcome::Failed(
                    "unavailable",
                    "the downloader returned an unknown job key".to_owned(),
                );
            };
            if imported.is_ok() {
                let (done, _total) = progress_for(state, client, Some(&key)).await;
                if let Some(done) = done.filter(|done| *done > 0) {
                    let done = done.max(0) as u64;
                    if done > last_progress {
                        last_progress = done;
                        last_progress_at = Instant::now();
                    }
                }
                if last_progress_at.elapsed() >= DOWNLOAD_STALL_LIMIT
                    && !matches!(imported, Ok(Some(_)))
                {
                    break (
                        None,
                        Some((
                            "timed_out",
                            format!(
                                "download {key} made no progress for {} seconds",
                                DOWNLOAD_STALL_LIMIT.as_secs()
                            ),
                        )),
                    );
                }
            }
            match imported {
                Ok(Some(paths)) => break (Some(paths), None),
                Ok(None) => {}
                Err(error) => warn!("worker: import check failed: {error}"),
            }
            tokio::time::sleep(poll).await;
        };
        control.set_key(None);
        if let Some(paths) = candidate_paths {
            break 'acquire paths;
        }
        let (code, detail) = candidate_failure
            .unwrap_or_else(|| ("unavailable", "the download ended without files".to_owned()));
        warn!("worker: candidate {key} failed: {detail}");
        if let Some(hash) = key.strip_prefix("torrent:") {
            delete_torrent(client, state, hash).await;
            allow_torrent = false;
            last_failure = Some((code, detail));
            continue 'acquire;
        }
        cancel_soulseek_downloads(client, state, &key).await;
        excluded_soulseek.insert(key);
        soulseek_attempts += 1;
        last_failure = Some((code, detail));
        if soulseek_attempts >= MAX_SOULSEEK_ATTEMPTS {
            if let Some((code, detail)) = last_failure.take() {
                return PipelineOutcome::Failed(code, detail);
            }
        }
    };
    if control.is_stopped() {
        return PipelineOutcome::Stopped;
    }
    if local_files.is_empty() {
        return PipelineOutcome::Failed(
            "rejected_content",
            "the downloaded files could not be validated as audio".to_owned(),
        );
    }
    let matched = match_tracks(&local_files, &edition.tracks).await;
    if matched.is_empty() {
        return PipelineOutcome::Failed(
            "rejected_content",
            "no downloaded file matched a track of the frozen edition".to_owned(),
        );
    }
    info!(
        "worker: {} of {} track(s) matched for job {}; delivering",
        matched.len(),
        edition.tracks.len(),
        job.job_id
    );
    match deliver_files(state, client, job, &matched, control).await {
        Ok(manifest) if !manifest.is_empty() => PipelineOutcome::Delivered(manifest),
        Ok(_) => PipelineOutcome::Failed(
            "rejected_content",
            "the server accepted no delivered track".to_owned(),
        ),
        Err(DeliveryError::Stopped) => PipelineOutcome::Stopped,
        Err(DeliveryError::Failed(code, detail)) => PipelineOutcome::Failed(code, detail),
    }
}

async fn delete_torrent(client: &Client, state: &AppState, hash: &str) {
    let url = format!("{}/torrents/{hash}/delete", state.config.rqbit_url);
    match client.post(&url).send().await {
        Ok(response) if response.status().is_success() => {
            info!("worker: removed torrent {hash} after stopping")
        }
        Ok(response) => warn!(
            "worker: removing torrent {hash} returned {}",
            response.status()
        ),
        Err(error) => warn!("worker: removing torrent {hash} failed: {error}"),
    }
}

#[derive(Debug, Deserialize)]
struct SlskdTransferUser {
    username: String,
    #[serde(default)]
    directories: Vec<SlskdTransferDirectory>,
}

#[derive(Debug, Deserialize)]
struct SlskdTransferDirectory {
    #[serde(default)]
    directory: String,
    #[serde(default)]
    files: Vec<SlskdTransferFile>,
}

#[derive(Debug, Deserialize)]
struct SlskdTransferFile {
    #[serde(default)]
    id: String,
    #[serde(default)]
    filename: String,
}

/// Cancel the slskd transfers of a candidate that was rejected or stalled and
/// clear the files it already put in the shared Soulseek drop folder, so a
/// later peer for another job cannot mix them into its import.
async fn cancel_soulseek_downloads(client: &Client, state: &AppState, key: &str) {
    let Some(base) = state.config.soulseek_url.clone() else {
        return;
    };
    let Some((username, directory)) = key
        .strip_prefix("soulseek:")
        .and_then(|rest| rest.split_once('|'))
    else {
        return;
    };
    let users: Vec<SlskdTransferUser> = match client
        .get(format!("{base}/api/v0/transfers/downloads"))
        .send()
        .await
    {
        Ok(response) => match response.error_for_status() {
            Ok(response) => match response.json().await {
                Ok(users) => users,
                Err(error) => {
                    warn!("slskd cleanup parse failed: {error}");
                    return;
                }
            },
            Err(error) => {
                warn!("slskd cleanup list failed: {error}");
                return;
            }
        },
        Err(error) => {
            warn!("slskd cleanup list failed: {error}");
            return;
        }
    };
    let normalized = directory.replace('\\', "/");
    let mut names = Vec::new();
    for user in users {
        if user.username != username {
            continue;
        }
        for transfer in user.directories {
            if transfer.directory.replace('\\', "/") != normalized {
                continue;
            }
            for file in transfer.files {
                if !file.id.is_empty() {
                    let url = format!(
                        "{base}/api/v0/transfers/downloads/{}/{}?remove=true",
                        path_escape(&username),
                        file.id
                    );
                    let _ = client.delete(url).send().await;
                }
                if !file.filename.is_empty() {
                    names.push(basename(&file.filename));
                }
            }
        }
    }
    let local_dir = soulseek_local_dir(&state.config.data_dir.join("soulseek"), &directory);
    if !names.is_empty() {
        let mut local = Vec::new();
        collect_files_sync(&local_dir, &mut local);
        for path in local {
            let name = path
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default();
            if names
                .iter()
                .any(|wanted| wanted.eq_ignore_ascii_case(&name))
            {
                let _ = tokio::fs::remove_file(&path).await;
            }
        }
    }
}

async fn import_finished_torrent(
    client: &Client,
    state: &AppState,
    hash: &str,
    staging: &Path,
    quality: &str,
    control: &JobControl,
) -> Result<Option<Vec<PathBuf>>, String> {
    let list_url = format!("{}/torrents", state.config.rqbit_url);
    let list: RqbitTorrentList = client
        .get(&list_url)
        .send()
        .await
        .map_err(|error| error.to_string())?
        .error_for_status()
        .map_err(|error| error.to_string())?
        .json()
        .await
        .map_err(|error| error.to_string())?;
    if !list
        .torrents
        .iter()
        .any(|torrent| torrent.info_hash.eq_ignore_ascii_case(hash))
    {
        return Ok(None);
    }
    let stats_url = format!("{}/torrents/{hash}/stats/v1", state.config.rqbit_url);
    let stats: RqbitStats = client
        .get(&stats_url)
        .send()
        .await
        .map_err(|error| error.to_string())?
        .error_for_status()
        .map_err(|error| error.to_string())?
        .json()
        .await
        .map_err(|error| error.to_string())?;
    if stats.state == "error" {
        return Ok(Some(Vec::new()));
    }
    if !stats.finished {
        return Ok(None);
    }
    let details_url = format!("{}/torrents/{hash}", state.config.rqbit_url);
    let details: RqbitDetails = client
        .get(&details_url)
        .send()
        .await
        .map_err(|error| error.to_string())?
        .error_for_status()
        .map_err(|error| error.to_string())?
        .json()
        .await
        .map_err(|error| error.to_string())?;
    let _ = client
        .post(format!("{}/torrents/{hash}/pause", state.config.rqbit_url))
        .send()
        .await;
    control.set_phase("converting");
    let downloads_root = state.config.data_dir.join("downloads");
    let mut paths = Vec::new();
    for file in &details.files {
        if !file.included {
            continue;
        }
        let relative: PathBuf = file.components.iter().collect();
        if relative.as_os_str().is_empty() {
            continue;
        }
        let source = PathBuf::from(&details.output_folder).join(&relative);
        if !source.is_file() {
            continue;
        }
        let destination = match source.strip_prefix(&downloads_root) {
            Ok(under_downloads) => staging.join(under_downloads),
            Err(_) => {
                let folder = details.name.clone().unwrap_or_else(|| hash.to_owned());
                staging.join(folder).join(&relative)
            }
        };
        if !validate_staged(&source, &state.config.quarantine_dir).await {
            continue;
        }
        if let Some(filed) = import_audio(&source, &destination, quality).await {
            paths.push(filed);
        }
    }
    let _ = client
        .post(format!("{}/torrents/{hash}/forget", state.config.rqbit_url))
        .send()
        .await;
    Ok(Some(paths))
}

enum SoulseekImport {
    Pending,
    Done(Vec<PathBuf>),
    Rejected(String),
}

async fn import_finished_soulseek(
    client: &Client,
    state: &AppState,
    key: &str,
    staging: &Path,
    quality: &str,
    control: &JobControl,
) -> Result<SoulseekImport, String> {
    let Some(base) = state.config.soulseek_url.clone() else {
        return Ok(SoulseekImport::Pending);
    };
    let users: Vec<SlskdUserDownloads> = match client
        .get(format!("{base}/api/v0/transfers/downloads"))
        .send()
        .await
    {
        Ok(response) => match response.error_for_status() {
            Ok(response) => response.json().await.map_err(|error| error.to_string())?,
            Err(_) => return Ok(SoulseekImport::Pending),
        },
        Err(_) => return Ok(SoulseekImport::Pending),
    };
    let Some((user, directory)) = key.split_once('|') else {
        return Ok(SoulseekImport::Pending);
    };
    let directory = directory.replace('\\', "/");
    let Some(user_row) = users.iter().find(|row| row.username == user) else {
        return Ok(SoulseekImport::Pending);
    };
    let Some(transfer) = user_row
        .directories
        .iter()
        .find(|row| row.directory.replace('\\', "/") == directory)
    else {
        return Ok(SoulseekImport::Pending);
    };
    let audio: Vec<&SlskdFile> = transfer
        .files
        .iter()
        .filter(|file| is_audio_name(&file.filename) && !is_forbidden_name(&file.filename))
        .collect();
    if audio.is_empty() {
        return Ok(SoulseekImport::Pending);
    }
    // A peer that rejected us (country block, too many megabytes, offline)
    // will not start later; report it now so the worker can pick another peer.
    if let Some(state) = audio
        .iter()
        .filter_map(|file| file.state.as_deref())
        .find(|state| {
            let state = state.to_ascii_lowercase();
            state.contains("rejected") || state.contains("failed") || state.contains("errored")
        })
    {
        return Ok(SoulseekImport::Rejected(format!(
            "soulseek peer {user} rejected the transfer ({state})"
        )));
    }
    let all_done = audio.iter().all(|file| {
        file.state
            .as_deref()
            .map(|state| state.to_ascii_lowercase().contains("succeeded"))
            .unwrap_or(false)
    });
    if !all_done {
        return Ok(SoulseekImport::Pending);
    }
    control.set_phase("converting");
    let folder = sanitize_folder(&last_segment(&transfer.directory));
    let downloads_root = state.config.data_dir.join("soulseek");
    let local_dir = soulseek_local_dir(&downloads_root, &transfer.directory);
    let mut local = Vec::new();
    collect_files_sync(&local_dir, &mut local);
    let wanted: HashSet<String> = audio
        .iter()
        .map(|file| basename(&file.filename).to_ascii_lowercase())
        .collect();
    let mut paths = Vec::new();
    for path in local {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
            .unwrap_or_default();
        if !wanted.contains(&name.to_ascii_lowercase()) {
            continue;
        }
        let destination = staging.join(&folder).join(&name);
        if !validate_staged(&path, &state.config.quarantine_dir).await {
            continue;
        }
        if let Some(filed) = import_audio(&path, &destination, quality).await {
            paths.push(filed);
        }
    }
    // Clear only this job's completed transfer. A global clear would race
    // with the other jobs running in parallel against the same slskd.
    for file in &transfer.files {
        if file.id.is_empty() {
            continue;
        }
        let url = format!(
            "{base}/api/v0/transfers/downloads/{}/{}?remove=true",
            path_escape(user),
            file.id
        );
        let _ = client.delete(url).send().await;
    }
    Ok(SoulseekImport::Done(paths))
}

struct FileFacts {
    path: PathBuf,
    stem: String,
    tag_title: Option<String>,
    disc: Option<i64>,
    number: Option<i64>,
}

async fn match_tracks(files: &[PathBuf], tracks: &[EditionTrack]) -> Vec<(EditionTrack, PathBuf)> {
    let mut facts = Vec::with_capacity(files.len());
    for path in files {
        let file_name = path
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
            .unwrap_or_default();
        let stem = Path::new(&file_name)
            .file_stem()
            .map(|stem| stem.to_string_lossy().to_string())
            .unwrap_or_default();
        let (disc, number) = parse_track_number(&stem);
        let tag_title = read_audio_tags(path)
            .await
            .map(|tags| normalize(&tags.title))
            .filter(|title| !title.is_empty());
        facts.push(FileFacts {
            path: path.clone(),
            stem: normalize(&stem),
            tag_title,
            disc,
            number,
        });
    }
    let mut used = HashSet::new();
    let mut matched = Vec::new();
    for track in tracks {
        let title = normalize(&track.title);
        let mut best: Option<(i64, usize)> = None;
        for (index, fact) in facts.iter().enumerate() {
            if used.contains(&index) {
                continue;
            }
            let mut score = 0i64;
            if let Some(tag) = &fact.tag_title {
                if *tag == title {
                    score += 1_200;
                } else if title.len() >= 3 && tag.contains(&title) {
                    score += 900;
                }
            }
            if !title.is_empty() && title.len() >= 3 {
                if fact.stem == title {
                    score += 1_100;
                } else if fact.stem.contains(&title) {
                    score += 800;
                }
            }
            if fact.number == Some(track.position) {
                score += 400;
                if track.disc > 1 && fact.disc == Some(track.disc) {
                    score += 100;
                }
            }
            if score >= 400 && best.is_none_or(|(best_score, _)| score > best_score) {
                best = Some((score, index));
            }
        }
        if let Some((_, index)) = best {
            used.insert(index);
            matched.push((track.clone(), facts[index].path.clone()));
        }
    }
    matched
}

fn parse_track_number(stem: &str) -> (Option<i64>, Option<i64>) {
    let sentence = stem.replace('_', " ");
    let sentence = sentence.replace('.', " ");
    let mut tokens = sentence.split_whitespace();
    let Some(first) = tokens.next() else {
        return (None, None);
    };
    if let Some((disc, track)) = first.split_once('-') {
        if let (Ok(disc), Ok(track)) = (disc.parse::<i64>(), track.parse::<i64>()) {
            return (Some(disc), Some(track));
        }
    }
    if let Ok(number) = first.trim_matches('-').parse::<i64>() {
        return (None, Some(number));
    }
    for token in tokens {
        let trimmed = token.trim_matches(|character: char| !character.is_ascii_digit());
        if trimmed.len() <= 3 {
            if let Ok(number) = trimmed.parse::<i64>() {
                if (1..=99).contains(&number) {
                    return (None, Some(number));
                }
            }
        }
    }
    (None, None)
}

async fn blake3_file(path: &Path) -> std::io::Result<String> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; 256 * 1024];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn file_extension(path: &Path) -> String {
    path.extension()
        .map(|extension| extension.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default()
}

async fn deliver_files(
    state: &AppState,
    client: &Client,
    job: &ServerJob,
    matched: &[(EditionTrack, PathBuf)],
    control: &JobControl,
) -> Result<Vec<serde_json::Value>, DeliveryError> {
    control.set_phase("delivering");
    if control.is_stopped() {
        return Err(DeliveryError::Stopped);
    }
    let mut prepared: Vec<PreparedFile> = Vec::new();
    let mut seen_hashes = HashSet::new();
    for (track, path) in matched {
        let metadata = tokio::fs::metadata(path).await.map_err(|error| {
            DeliveryError::Failed(
                "internal",
                format!("could not read {}: {error}", path.display()),
            )
        })?;
        let size = i64::try_from(metadata.len()).map_err(|_| {
            DeliveryError::Failed("internal", "delivered file is too large".to_owned())
        })?;
        if size <= 0 {
            continue;
        }
        let full_hash = blake3_file(path).await.map_err(|error| {
            DeliveryError::Failed(
                "internal",
                format!("could not hash {}: {error}", path.display()),
            )
        })?;
        if !seen_hashes.insert(full_hash.clone()) {
            warn!("worker: duplicate track bytes skipped for {}", track.title);
            continue;
        }
        prepared.push(PreparedFile {
            track_mbid: track.track_mbid.clone(),
            path: path.clone(),
            full_hash,
            size,
            extension: file_extension(path),
        });
    }
    if prepared.is_empty() {
        return Ok(Vec::new());
    }
    let offers: Vec<serde_json::Value> = prepared
        .iter()
        .map(|file| {
            json!({
                "full_hash": file.full_hash,
                "size_bytes": file.size,
                "extension": file.extension,
            })
        })
        .collect();
    let response = client
        .post(format!(
            "{}/api/v2/worker/jobs/{}/uploads",
            state.config.waveflow_url, job.job_id
        ))
        .bearer_auth(&state.config.worker_token)
        .json(&json!({ "attempt_id": job.attempt_id, "offers": offers }))
        .send()
        .await
        .map_err(|error| DeliveryError::Failed("unavailable", error.to_string()))?;
    let status = response.status();
    if matches!(status.as_u16(), 409 | 410) {
        return Err(DeliveryError::Stopped);
    }
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        return Err(DeliveryError::Failed(
            "unavailable",
            format!("upload offers returned {status}: {}", text.trim()),
        ));
    }
    let verdicts: DeliveryVerdicts = response
        .json()
        .await
        .map_err(|error| DeliveryError::Failed("internal", error.to_string()))?;
    let by_hash: HashMap<String, OfferVerdict> = verdicts
        .verdicts
        .into_iter()
        .map(|verdict| (verdict.full_hash.clone(), verdict))
        .collect();
    let mut manifest = Vec::new();
    for file in prepared {
        if control.is_stopped() {
            return Err(DeliveryError::Stopped);
        }
        let Some(verdict) = by_hash.get(&file.full_hash) else {
            warn!("worker: no upload verdict for {}", file.full_hash);
            continue;
        };
        match verdict.decision.as_str() {
            "present" => {
                if let Some(track_id) = &verdict.track_id {
                    manifest.push(json!({
                        "track_mbid": file.track_mbid,
                        "track_id": track_id,
                    }));
                }
            }
            "accepted" | "staged" => {
                let Some(session) = &verdict.session else {
                    warn!("worker: {} session missing in verdict", verdict.decision);
                    continue;
                };
                if verdict.decision == "accepted" {
                    upload_session(state, client, job, &file.path, file.size, session, control)
                        .await?;
                }
                manifest.push(json!({
                    "track_mbid": file.track_mbid,
                    "session_id": session.session_id,
                }));
            }
            refused => {
                warn!("worker: server refused {} ({refused})", file.path.display());
            }
        }
    }
    Ok(manifest)
}

async fn upload_session(
    state: &AppState,
    client: &Client,
    job: &ServerJob,
    path: &Path,
    size: i64,
    initial: &DeliverySession,
    control: &JobControl,
) -> Result<(), DeliveryError> {
    let mut session = initial.clone();
    if session.chunk_bytes <= 0 {
        session.chunk_bytes = 1024 * 1024;
    }
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|error| DeliveryError::Failed("internal", error.to_string()))?;
    while session.received_bytes < size {
        if control.is_stopped() {
            return Err(DeliveryError::Stopped);
        }
        let chunk_size = session.chunk_bytes as usize;
        let offset = (session.next_chunk.max(0) as usize) * chunk_size;
        let remaining = usize::try_from(size - (offset as i64)).unwrap_or(0);
        if remaining == 0 {
            break;
        }
        let length = chunk_size.min(remaining);
        let mut bytes = vec![0u8; length];
        file.seek(std::io::SeekFrom::Start(offset as u64))
            .await
            .map_err(|error| DeliveryError::Failed("internal", error.to_string()))?;
        file.read_exact(&mut bytes)
            .await
            .map_err(|error| DeliveryError::Failed("internal", error.to_string()))?;
        let url = format!(
            "{}/api/v2/worker/uploads/{}/chunks/{}",
            state.config.waveflow_url, session.session_id, session.next_chunk
        );
        let response = client
            .put(url)
            .bearer_auth(&state.config.worker_token)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(bytes)
            .send()
            .await
            .map_err(|error| DeliveryError::Failed("unavailable", error.to_string()))?;
        let status = response.status();
        if matches!(status.as_u16(), 409 | 410) {
            return Err(DeliveryError::Stopped);
        }
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(DeliveryError::Failed(
                "unavailable",
                format!("chunk upload returned {status}: {}", text.trim()),
            ));
        }
        session = response
            .json()
            .await
            .map_err(|error| DeliveryError::Failed("internal", error.to_string()))?;
    }
    let response = client
        .post(format!(
            "{}/api/v2/worker/uploads/{}/commit",
            state.config.waveflow_url, session.session_id
        ))
        .bearer_auth(&state.config.worker_token)
        .send()
        .await
        .map_err(|error| DeliveryError::Failed("unavailable", error.to_string()))?;
    let status = response.status();
    if matches!(status.as_u16(), 409 | 410) {
        return Err(DeliveryError::Stopped);
    }
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        return Err(DeliveryError::Failed(
            "unavailable",
            format!(
                "delivery commit for job {} returned {status}: {}",
                job.job_id,
                text.trim()
            ),
        ));
    }
    Ok(())
}

async fn send_report(
    state: &AppState,
    client: &Client,
    job: &ServerJob,
    mut body: serde_json::Value,
    control: Option<&JobControl>,
) -> bool {
    if let Some(object) = body.as_object_mut() {
        object.insert("attempt_id".to_owned(), json!(job.attempt_id));
    }
    for attempt in 0..30u32 {
        if control.is_some_and(JobControl::is_stopped) {
            return false;
        }
        match client
            .post(format!(
                "{}/api/v2/worker/jobs/{}/report",
                state.config.waveflow_url, job.job_id
            ))
            .bearer_auth(&state.config.worker_token)
            .json(&body)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return true,
            Ok(response) if matches!(response.status().as_u16(), 409 | 410 | 422) => {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();
                warn!(
                    "worker: report for {} refused with {}: {}",
                    job.job_id,
                    status,
                    text.trim()
                );
                return false;
            }
            Ok(response) => {
                warn!(
                    "worker: report for {} returned {} (try {})",
                    job.job_id,
                    response.status(),
                    attempt + 1
                );
            }
            Err(error) => warn!(
                "worker: report for {} failed: {error} (try {})",
                job.job_id,
                attempt + 1
            ),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    false
}

async fn report_success(
    state: &AppState,
    client: &Client,
    job: &ServerJob,
    manifest: Vec<serde_json::Value>,
    control: &JobControl,
) {
    let body = json!({ "outcome": "succeeded", "manifest": manifest });
    if send_report(state, client, job, body, Some(control)).await {
        info!(
            "worker: reported completed job {} with {} file(s)",
            job.job_id,
            manifest.len()
        );
    }
}

async fn report_failure(
    state: &AppState,
    client: &Client,
    job: &ServerJob,
    outcome: &str,
    error_code: &str,
    detail: &str,
) {
    let detail: String = detail.chars().take(1000).collect();
    let mut body = json!({ "outcome": outcome, "detail": detail });
    if !error_code.is_empty() {
        body["error_code"] = json!(error_code);
    }
    send_report(state, client, job, body, None).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_track_number_shapes() {
        assert_eq!(parse_track_number("01 - One"), (None, Some(1)));
        assert_eq!(parse_track_number("02. Two"), (None, Some(2)));
        assert_eq!(parse_track_number("1-02 Two"), (Some(1), Some(2)));
        assert_eq!(parse_track_number("Artist - 03 - Three"), (None, Some(3)));
        assert_eq!(parse_track_number("One"), (None, None));
    }

    #[test]
    fn hello_names_the_software_as_the_server_expects() {
        let body = hello_body();
        assert_eq!(body["software"]["name"], "waveflow-acquisition");
        assert_eq!(body["software"]["version"], env!("CARGO_PKG_VERSION"));
        assert!(body.get("software_name").is_none());
        assert_eq!(body["protocols"], json!(["1-draft"]));
        assert_eq!(
            body["capabilities"],
            json!(["job:acquire.release", "library:deliver"])
        );
    }

    #[test]
    fn safe_ids_keep_only_file_name_characters() {
        assert_eq!(safe_id("job/../../attempt"), "jobattempt");
        assert_eq!(
            safe_id("d152e031-5a22-4345-9c65-00ce5645b245"),
            "d152e031-5a22-4345-9c65-00ce5645b245"
        );
    }

    #[tokio::test]
    async fn maps_files_to_the_frozen_tracklist() {
        let dir = std::env::temp_dir().join(format!(
            "waveflow-worker-match-{}-{}",
            std::process::id(),
            now_ms()
        ));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let first = dir.join("01 - First Song.flac");
        let second = dir.join("02 - Second Song.flac");
        tokio::fs::write(&first, b"not really audio").await.unwrap();
        tokio::fs::write(&second, b"not really audio")
            .await
            .unwrap();
        let tracks = vec![
            EditionTrack {
                track_mbid: "track-2".to_owned(),
                disc: 1,
                position: 1,
                title: "First Song".to_owned(),
            },
            EditionTrack {
                track_mbid: "track-1".to_owned(),
                disc: 1,
                position: 2,
                title: "Second Song".to_owned(),
            },
        ];
        let matched = match_tracks(&[second.clone(), first.clone()], &tracks).await;
        assert_eq!(matched.len(), 2);
        assert_eq!(matched[0].0.track_mbid, "track-2");
        assert_eq!(matched[0].1, first);
        assert_eq!(matched[1].0.track_mbid, "track-1");
        assert_eq!(matched[1].1, second);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
