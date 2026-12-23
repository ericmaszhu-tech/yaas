use std::{
    collections::HashMap,
    error::Error,
    io::SeekFrom,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use derive_more::Debug;
use futures::StreamExt as _;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::{
    fs,
    io::{AsyncSeekExt, AsyncWriteExt, DuplexStream},
    sync::{Mutex, mpsc::UnboundedSender},
    time as tokio_time,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};
use yarc::{
    app_list::{AppList, AppRelease},
    container::YarcReader,
    manifest::ReleaseManifest,
};

use super::{RepoAppList, RepoCapabilities, RepoDownloadResult};
use crate::{
    downloader::{AppDownloadProgress, TransferSpeedTracker, TransferStats, http_cache},
    models::{CloudApp, DownloadMode},
};

const YAAS_KEY_HEADER: &str = "x-yaas-key";
const STREAM_PROGRESS_INTERVAL_MILLIS: u128 = 500;
const SPEED_SAMPLE_WINDOW: Duration = Duration::from_secs(4);
const SLOW_NETWORK_WARNING_THRESHOLD: Duration = Duration::from_secs(8);
const LOCAL_DOWNLOAD_METADATA_PATHS: [&str; 2] = ["metadata.json", "release.json"];
const STAGED_MIN_PART_SIZE: u64 = 32 * 1024 * 1024;
const MAX_STAGED_DOWNLOAD_WORKERS: u32 = 32;
const STAGED_RESUME_STATE_VERSION: u32 = 1;
const STAGED_RESUME_STATE_FILE: &str = "resume.json";
const STAGED_EXTRACT_DIR: &str = "extracted";
const STAGED_RESUME_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(1);
const STAGED_MAX_CONSECUTIVE_FAILURES: u32 = 12;

#[derive(Debug, Default)]
struct NewRepoRuntime {
    yarc_key: Option<[u8; 32]>,
    releases_by_full_name: HashMap<String, AppRelease>,
}

#[derive(Debug, Clone)]
pub(in crate::downloader) struct NewRepo {
    base_url: String,
    runtime: Arc<Mutex<NewRepoRuntime>>,
}

impl NewRepo {
    pub(super) fn new(base_url: String) -> Self {
        Self { base_url, runtime: Arc::new(Mutex::new(NewRepoRuntime::default())) }
    }

    fn list_url(&self) -> String {
        format!("{}/list", self.base_url)
    }

    fn manifest_url(&self, manifest_hash: &str) -> String {
        format!("{}/manifest/{manifest_hash}", self.base_url)
    }

    fn blob_url(&self, blob_hash: &str) -> String {
        format!("{}/blob/{blob_hash}", self.base_url)
    }

    async fn update_index(&self, releases: &[AppRelease], yarc_key: [u8; 32]) {
        let mut runtime = self.runtime.lock().await;
        runtime.yarc_key = Some(yarc_key);
        runtime.releases_by_full_name = releases
            .iter()
            .map(|release| (release.release_name.clone(), release.clone()))
            .collect();
    }

    async fn current_key(&self) -> Option<[u8; 32]> {
        self.runtime.lock().await.yarc_key
    }

    async fn release_for_download(&self, app_full_name: &str) -> Option<(AppRelease, [u8; 32])> {
        let runtime = self.runtime.lock().await;
        Some((runtime.releases_by_full_name.get(app_full_name)?.clone(), runtime.yarc_key?))
    }
}

impl NewRepo {
    fn id(&self) -> &'static str {
        "new-repo"
    }

    pub(super) fn capabilities() -> RepoCapabilities {
        RepoCapabilities {
            supports_remote_selection: false,
            supports_bandwidth_limit: false,
            supports_download_mode_selection: true,
            supports_donation_upload: false,
        }
    }

    pub(super) async fn list_remotes(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    #[instrument(
        level = "debug",
        name = "repo.load_app_list",
        skip(self, http_client, cancellation_token),
        fields(layout = %self.id())
    )]
    pub(super) async fn load_app_list(
        &self,
        cache_dir: &Path,
        http_client: &reqwest::Client,
        cancellation_token: CancellationToken,
    ) -> Result<RepoAppList> {
        ensure_not_cancelled(&cancellation_token)?;
        debug!(url = %self.list_url(), "Fetching app list decryption key");
        let yarc_key =
            match fetch_yarc_key(http_client, &self.list_url(), &cancellation_token).await {
                Ok(key) => key,
                Err(error) => {
                    if let Some(existing) = self.current_key().await {
                        warn!(
                            error = error.as_ref() as &dyn Error,
                            "Failed to refresh decryption key, reusing cached key"
                        );
                        existing
                    } else {
                        return Err(error);
                    }
                }
            };

        let list_path = cache_remote_file(
            http_client,
            &self.list_url(),
            cache_dir,
            "newrepo/list.yarc",
            &cancellation_token,
        )
        .await
        .context("Failed to cache app list")?;
        ensure_not_cancelled(&cancellation_token)?;
        debug!(path = %list_path.display(), "Reading cached app list");

        let list_bytes = fs::read(&list_path)
            .await
            .with_context(|| format!("Failed to read {}", list_path.display()))?;
        let (app_list, _) = AppList::from_yarc(list_bytes.as_slice(), yarc_key)
            .await
            .context("Failed to decode app list")?;

        let mut apps = Vec::with_capacity(app_list.releases.len());
        for release in &app_list.releases {
            match cloud_app_from_release(release) {
                Ok(app) => apps.push(app),
                Err(error) => {
                    warn!(
                        release_name = release.release_name,
                        error = error.as_ref() as &dyn Error,
                        "Skipping malformed release"
                    );
                }
            }
        }

        self.update_index(&app_list.releases, yarc_key).await;
        info!(app_count = apps.len(), "Loaded app list");
        Ok(RepoAppList { apps, donation_blacklist: Vec::new() })
    }

    #[instrument(
        level = "debug",
        name = "repo.download_app",
        skip(self, http_client, progress_tx, cancellation_token),
        fields(layout = %self.id(), app_full_name = app_full_name)
    )]
    pub(super) async fn download_app(
        &self,
        app_full_name: &str,
        destination_dir: &Path,
        http_client: &reqwest::Client,
        download_mode: DownloadMode,
        staged_download_workers: u32,
        progress_tx: UnboundedSender<AppDownloadProgress>,
        cancellation_token: CancellationToken,
    ) -> Result<RepoDownloadResult> {
        ensure_not_cancelled(&cancellation_token)?;
        info!(
            app_full_name,
            destination = %destination_dir.display(),
            "Starting app download"
        );
        let (release, yarc_key) =
            self.release_for_download(app_full_name).await.ok_or_else(|| {
                anyhow!(
                    "No release metadata found for `{app_full_name}`. Refresh the cloud app list \
                     and try again."
                )
            })?;
        debug!(
            release_name = %release.release_name,
            manifest_hash = %release.manifest_hash,
            "Resolved release metadata"
        );
        send_status(&progress_tx, "Fetching manifest...");
        debug!(
            manifest_hash = %release.manifest_hash,
            "Fetching manifest"
        );
        let manifest_url = self.manifest_url(&release.manifest_hash);
        let manifest_bytes = send_with_cancellation(
            http_client.get(&manifest_url),
            &manifest_url,
            &cancellation_token,
        )
        .await
        .context("Failed to fetch manifest")?
        .error_for_status()
        .context("Manifest request failed")?
        .bytes()
        .await
        .context("Failed to read manifest response")?;
        let (manifest, _) = ReleaseManifest::from_yarc(manifest_bytes.as_ref(), yarc_key)
            .await
            .context("Failed to decode manifest")?;

        ensure!(
            manifest.release_key == release.release_name,
            "Manifest release key mismatch for `{}`: expected `{}`, got `{}`",
            app_full_name,
            release.release_name,
            manifest.release_key
        );
        debug!(
            blob_id = %manifest.yarc_id,
            entry_count = manifest.entries.len(),
            yarc_size = manifest.yarc_size,
            plaintext_size = manifest.plaintext_size,
            "Decoded manifest"
        );

        if destination_dir.exists() {
            send_status(&progress_tx, "Checking existing files...");
            debug!(
                path = %destination_dir.display(),
                "Checking existing download against manifest"
            );
            match manifest
                .verify_directory_ignoring_paths(destination_dir, &LOCAL_DOWNLOAD_METADATA_PATHS)
                .await
            {
                Ok(true) => {
                    info!(
                        path = %destination_dir.display(),
                        "Skipping download because local files already match the latest manifest"
                    );
                    return Ok(RepoDownloadResult { skipped: true });
                }
                Ok(false) => {
                    debug!(
                        path = %destination_dir.display(),
                        "Existing download does not match the latest manifest, continuing with download"
                    );
                }
                Err(error) => {
                    warn!(
                        path = %destination_dir.display(),
                        error = &error as &dyn Error,
                        "Failed to verify existing download, continuing with download"
                    );
                }
            }
        }

        let destination_parent = destination_dir
            .parent()
            .ok_or_else(|| anyhow!("Download destination must have a parent directory"))?;
        fs::create_dir_all(destination_parent)
            .await
            .with_context(|| format!("Failed to create {}", destination_parent.display()))?;

        let streamed_temp_dir = if download_mode == DownloadMode::Streamed {
            Some(create_temp_dir(destination_parent, app_full_name)?)
        } else {
            None
        };
        let work_dir = if let Some(temp_dir) = &streamed_temp_dir {
            temp_dir.path().to_path_buf()
        } else {
            let dir = staged_resume_dir(destination_parent, app_full_name);
            fs::create_dir_all(&dir)
                .await
                .with_context(|| format!("Failed to create {}", dir.display()))?;
            debug!(path = %dir.display(), "Using persistent staged download directory");
            dir
        };
        let extraction_dir = if download_mode == DownloadMode::Staged {
            work_dir.join(STAGED_EXTRACT_DIR)
        } else {
            work_dir.clone()
        };
        let download_result = async {
            send_status(&progress_tx, "Starting package download...");
            let blob_url = self.blob_url(&manifest.yarc_id);
            match download_mode {
                DownloadMode::Staged => {
                    let package_path = work_dir.join("package.yarc");
                    debug!(
                        blob_id = %manifest.yarc_id,
                        total_bytes = manifest.yarc_size,
                        path = %package_path.display(),
                        "Starting staged package download"
                    );
                    send_status(&progress_tx, "Downloading package...");
                    let mut consecutive_failures = 0_u32;
                    let mut last_completed_bytes: Option<u64> = None;
                    loop {
                        match download_package_staged(
                            http_client,
                            &blob_url,
                            &package_path,
                            &manifest.yarc_id,
                            manifest.yarc_size,
                            staged_download_workers,
                            progress_tx.clone(),
                            cancellation_token.clone(),
                        )
                        .await
                        {
                            Ok(()) => break,
                            Err(error) => {
                                if cancellation_token.is_cancelled() {
                                    return Err(error).context("Failed to download package");
                                }
                                let completed_bytes = read_staged_resume_completed_bytes(
                                    &package_path,
                                    &manifest.yarc_id,
                                    manifest.yarc_size,
                                )
                                .await
                                .unwrap_or_else(|| last_completed_bytes.unwrap_or(0));
                                if last_completed_bytes
                                    .is_some_and(|previous| completed_bytes > previous)
                                {
                                    consecutive_failures = 0;
                                }
                                last_completed_bytes = Some(completed_bytes);
                                consecutive_failures += 1;
                                if consecutive_failures > STAGED_MAX_CONSECUTIVE_FAILURES {
                                    return Err(error).context("Failed to download package");
                                }
                                let delay = staged_retry_delay(consecutive_failures);
                                warn!(
                                    error = error.as_ref() as &dyn Error,
                                    completed_bytes,
                                    retry_in_seconds = delay.as_secs(),
                                    "Staged package download failed; retrying automatically"
                                );
                                send_status(
                                    &progress_tx,
                                    format!(
                                        "Connection interrupted. Retrying in {}s (attempt {}/{})...",
                                        delay.as_secs(),
                                        consecutive_failures,
                                        STAGED_MAX_CONSECUTIVE_FAILURES
                                    ),
                                );
                                tokio::select! {
                                    _ = cancellation_token.cancelled() => {
                                        return Err(error).context("Failed to download package");
                                    }
                                    _ = tokio_time::sleep(delay) => {}
                                }
                            }
                        }
                    }

                    ensure_not_cancelled(&cancellation_token)?;
                    send_status(&progress_tx, "Extracting package...");
                    if extraction_dir.exists() {
                        remove_existing_path(&extraction_dir).await.with_context(|| {
                            format!("Failed to clear {}", extraction_dir.display())
                        })?;
                    }
                    fs::create_dir_all(&extraction_dir).await.with_context(|| {
                        format!("Failed to create {}", extraction_dir.display())
                    })?;
                    debug!(
                        path = %package_path.display(),
                        output = %extraction_dir.display(),
                        "Starting staged package extraction"
                    );
                    let package_file = fs::File::open(&package_path)
                        .await
                        .with_context(|| format!("Failed to open {}", package_path.display()))?;
                    YarcReader::new(yarc_key)
                        .extract_to_directory(package_file, &extraction_dir)
                        .await
                        .context("Failed to extract YARC package")?;
                }
                DownloadMode::Streamed => {
                    download_package_streamed(
                        http_client,
                        &blob_url,
                        &work_dir,
                        yarc_key,
                        manifest.yarc_size,
                        progress_tx.clone(),
                        cancellation_token.clone(),
                    )
                    .await
                    .context("Failed to download package")?;
                }
            }

            ensure_not_cancelled(&cancellation_token)?;
            debug!("Restoring extracted file metadata from manifest");
            manifest
                .apply_metadata_to_directory(&extraction_dir)
                .await
                .context("Failed to restore extracted YARC metadata")?;
            send_status(&progress_tx, "Verifying files...");
            debug!("Verifying extracted directory against manifest");
            ensure!(
                manifest
                    .verify_directory(&extraction_dir)
                    .await
                    .context("Failed to verify extracted YARC package")?,
                "Downloaded package contents did not match the manifest"
            );

            send_status(&progress_tx, "Finalizing download...");
            debug!(
                from = %extraction_dir.display(),
                to = %destination_dir.display(),
                "Replacing destination directory with verified extraction"
            );
            replace_directory(&extraction_dir, destination_dir).await
        }
        .await;

        if download_result.is_ok() || download_mode == DownloadMode::Streamed {
            if work_dir.exists() {
                debug!(path = %work_dir.display(), "Cleaning up temporary directory");
                if let Err(error) = cleanup_temp_dir(&work_dir).await {
                    warn!(
                        path = %work_dir.display(),
                        error = error.as_ref() as &dyn Error,
                        "Failed to clean up temporary directory"
                    );
                } else {
                    debug!(path = %work_dir.display(), "Finished temporary cleanup");
                }
            }
        } else {
            debug!(
                path = %work_dir.display(),
                "Keeping staged download data for resume"
            );
        }

        match &download_result {
            Ok(()) => info!(app_full_name, "Completed download"),
            Err(error) if cancellation_token.is_cancelled() => {
                info!(app_full_name, error = error.as_ref() as &dyn Error, "Download cancelled");
            }
            Err(error) => {
                warn!(app_full_name, error = error.as_ref() as &dyn Error, "Download failed");
            }
        }

        download_result.map(|()| RepoDownloadResult { skipped: false })
    }

    pub(super) async fn upload_donation_archive(
        &self,
        _archive_path: &Path,
        _stats_tx: Option<UnboundedSender<TransferStats>>,
        _cancellation_token: CancellationToken,
    ) -> Result<()> {
        bail!("App donations are not supported for the new-repo repository layout")
    }
}

fn cloud_app_from_release(release: &AppRelease) -> Result<CloudApp> {
    let version_code = release
        .version_code
        .trim()
        .parse::<u32>()
        .with_context(|| format!("Invalid version code: {}", release.version_code))?;
    let size = parse_size_mb_to_bytes(&release.megabytes)?;
    let last_updated = format_last_updated(release.last_modified_time)?;
    Ok(CloudApp::new(
        release.app_name.clone(),
        release.release_name.clone(),
        release.package_name.clone(),
        version_code,
        last_updated,
        size,
    ))
}

fn parse_size_mb_to_bytes(size_mb_str: &str) -> Result<u64> {
    let size_mb =
        size_mb_str.parse::<f64>().with_context(|| format!("Invalid size (MB): {size_mb_str}"))?;
    Ok((size_mb * 1000.0 * 1000.0) as u64)
}

fn format_last_updated(last_modified_time: u64) -> Result<String> {
    let timestamp = time::OffsetDateTime::from_unix_timestamp(last_modified_time as i64)
        .with_context(|| format!("Invalid release timestamp: {last_modified_time}"))?;
    Ok(format!(
        "{:04}-{:02}-{:02} {:02}:{:02} UTC",
        timestamp.year(),
        u8::from(timestamp.month()),
        timestamp.day(),
        timestamp.hour(),
        timestamp.minute()
    ))
}

async fn fetch_yarc_key(
    client: &reqwest::Client,
    url: &str,
    cancellation_token: &CancellationToken,
) -> Result<[u8; 32]> {
    ensure_not_cancelled(cancellation_token)?;
    let response = send_with_cancellation(client.head(url), url, cancellation_token)
        .await
        .with_context(|| format!("Failed to fetch YARC key from {url}"))?;
    let response = response
        .error_for_status()
        .with_context(|| format!("Failed to fetch YARC key from {url}"))?;
    let key_hex = response
        .headers()
        .get(YAAS_KEY_HEADER)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| anyhow!("Worker response is missing `{YAAS_KEY_HEADER}` header"))?;
    parse_yarc_key_hex(key_hex)
}

fn parse_yarc_key_hex(value: &str) -> Result<[u8; 32]> {
    let normalized = value.trim();
    ensure!(normalized.len() == 64, "Invalid YARC key length: expected 64 hex characters");
    let key = const_hex::decode_to_array(normalized).context("Invalid YARC key")?;
    Ok(key)
}

async fn cache_remote_file(
    client: &reqwest::Client,
    url: &str,
    cache_dir: &Path,
    relative_path: &str,
    cancellation_token: &CancellationToken,
) -> Result<PathBuf> {
    let destination = cache_dir.join(relative_path);
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent)
            .await
            .with_context(|| format!("Failed to create {}", parent.display()))?;
    }
    debug!(
        url,
        destination = %destination.display(),
        "Updating cached NewRepo file"
    );
    tokio::select! {
        _ = cancellation_token.cancelled() => {
            info!(url, "Cancelled while waiting to update NewRepo cache");
            bail!("Operation cancelled")
        },
        result = http_cache::update_file_cached(client, url, &destination, cache_dir, None) => {
            result.with_context(|| format!("Failed to update cache for {url}"))?;
        }
    }
    Ok(destination)
}

async fn download_package_streamed(
    client: &reqwest::Client,
    url: &str,
    destination: &Path,
    yarc_key: [u8; 32],
    expected_bytes: u64,
    progress_tx: UnboundedSender<AppDownloadProgress>,
    cancellation_token: CancellationToken,
) -> Result<()> {
    let response = send_with_cancellation(client.get(url), url, &cancellation_token)
        .await
        .context("Failed to download package")?;
    let response = response.error_for_status().context("Package request failed")?;
    debug!(
        content_length = response.content_length(),
        expected_bytes, "Received package response headers"
    );

    let total_bytes = response.content_length().unwrap_or(expected_bytes);
    let (writer, reader) = tokio::io::duplex(256 * 1024);
    send_status(&progress_tx, "Downloading package...");
    let stream_task = tokio::spawn(stream_package_to_pipe(
        response,
        writer,
        progress_tx,
        total_bytes,
        cancellation_token,
    ));

    debug!("Starting streamed package extraction");
    let extract_result = YarcReader::new(yarc_key)
        .extract_to_directory(reader, destination)
        .await
        .context("Failed to extract YARC package");
    let stream_result = join_transfer_task(stream_task).await;

    match (extract_result, stream_result) {
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Ok(_), Ok(())) => Ok(()),
    }
}

async fn download_package_staged(
    client: &reqwest::Client,
    url: &str,
    destination: &Path,
    blob_id: &str,
    total_bytes: u64,
    staged_download_workers: u32,
    progress_tx: UnboundedSender<AppDownloadProgress>,
    cancellation_token: CancellationToken,
) -> Result<()> {
    ensure!(total_bytes > 0, "Package size must be greater than zero");
    let staging_dir = destination
        .parent()
        .ok_or_else(|| anyhow!("Staged package destination has no parent directory"))?;
    let state_path = staging_dir.join(STAGED_RESUME_STATE_FILE);
    let worker_limit = staged_download_workers.clamp(1, MAX_STAGED_DOWNLOAD_WORKERS);
    let existing_len = match fs::metadata(destination).await {
        Ok(metadata) => Some(metadata.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            return Err(error).with_context(|| format!("Failed to read {}", destination.display()));
        }
    };

    let mut previous_state: Option<StagedResumeState> = None;
    if existing_len == Some(total_bytes) {
        match fs::read(&state_path).await {
            Ok(bytes) => match serde_json::from_slice::<StagedResumeState>(&bytes) {
                Ok(state) => match validate_staged_resume_state(&state, blob_id, total_bytes) {
                    Ok(()) => {
                        debug!(
                            blob_id,
                            total_bytes,
                            completed_bytes = staged_resume_completed_bytes(&state),
                            pending_ranges = state.pending.len(),
                            "Loaded staged resume state"
                        );
                        previous_state = Some(state);
                    }
                    Err(error) => warn!(
                        blob_id,
                        error = %error,
                        "Staged resume state does not match this download; starting over"
                    ),
                },
                Err(error) => warn!(
                    blob_id,
                    error = %error,
                    "Failed to parse staged resume state; starting over"
                ),
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => warn!(
                blob_id,
                error = %error,
                "Failed to read staged resume state; starting over"
            ),
        }
    } else if let Some(existing_len) = existing_len {
        warn!(
            blob_id,
            existing_len, total_bytes, "Existing staged package has unexpected size; starting over"
        );
    }

    let mut completed_bytes = 0_u64;
    let ranges = if let Some(state) = previous_state {
        completed_bytes = staged_resume_completed_bytes(&state);
        let ranges = staged_resume_ranges(&state);
        let ranges = rebalance_staged_ranges(ranges, worker_limit);
        info!(
            blob_id,
            total_bytes,
            completed_bytes,
            remaining_bytes = total_bytes - completed_bytes,
            range_count = ranges.len(),
            staged_download_workers = worker_limit,
            "Resuming staged package download"
        );
        ranges
    } else {
        if staging_dir.exists() {
            remove_existing_path(staging_dir)
                .await
                .with_context(|| format!("Failed to reset {}", staging_dir.display()))?;
        }
        fs::create_dir_all(staging_dir)
            .await
            .with_context(|| format!("Failed to create {}", staging_dir.display()))?;
        let file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(destination)
            .await
            .with_context(|| format!("Failed to create {}", destination.display()))?;
        file.set_len(total_bytes)
            .await
            .with_context(|| format!("Failed to preallocate {}", destination.display()))?;
        drop(file);
        let ranges = staged_download_ranges(total_bytes, worker_limit);
        debug!(
            url,
            destination = %destination.display(),
            total_bytes,
            range_count = ranges.len(),
            staged_download_workers = worker_limit,
            "Downloading package with ranged staged transfer"
        );
        ranges
    };
    if completed_bytes > 0 {
        send_status(&progress_tx, "Resuming package download...");
    }

    let range_written: Vec<Arc<AtomicU64>> =
        ranges.iter().map(|_| Arc::new(AtomicU64::new(0))).collect();
    let checkpoint = StagedResumeCheckpoint {
        state_path: state_path.clone(),
        blob_id: blob_id.to_string(),
        total_bytes,
        ranges: ranges.clone(),
        written: range_written.clone(),
    };
    checkpoint.save().await.context("Failed to write staged resume state")?;

    let downloaded_bytes = Arc::new(AtomicU64::new(completed_bytes));
    let transfer_token = cancellation_token.child_token();
    let progress_token = CancellationToken::new();
    let progress_task = tokio::spawn(staged_progress_loop(
        downloaded_bytes.clone(),
        total_bytes,
        completed_bytes,
        progress_tx,
        progress_token.clone(),
        checkpoint.clone(),
    ));

    let mut tasks = Vec::with_capacity(ranges.len());
    for (range, range_written) in ranges.iter().copied().zip(range_written.iter().cloned()) {
        tasks.push(tokio::spawn(download_staged_range(
            client.clone(),
            url.to_string(),
            destination.to_path_buf(),
            range,
            range_written,
            total_bytes,
            downloaded_bytes.clone(),
            transfer_token.clone(),
        )));
    }

    let mut result = Ok(());
    for task in tasks {
        match join_transfer_task(task).await {
            Ok(()) => {}
            Err(error) if result.is_ok() => {
                result = Err(error);
                transfer_token.cancel();
                progress_token.cancel();
            }
            Err(_) => {}
        }
    }

    progress_token.cancel();
    let _ = join_transfer_task(progress_task).await;
    if let Err(error) = checkpoint.save().await {
        warn!(blob_id, error = %error, "Failed to persist final staged resume state");
    }
    result?;

    let actual_len = fs::metadata(destination)
        .await
        .with_context(|| format!("Failed to read {}", destination.display()))?
        .len();
    ensure!(
        actual_len == total_bytes,
        "Downloaded package size mismatch: expected {total_bytes}, got {actual_len}"
    );
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StagedRange {
    index: usize,
    start: u64,
    end: u64,
}

impl StagedRange {
    fn len(self) -> u64 {
        self.end - self.start + 1
    }

    fn header_value(self) -> String {
        format!("bytes={}-{}", self.start, self.end)
    }
}

fn normalized_staged_worker_count(workers: u32) -> usize {
    workers.clamp(1, MAX_STAGED_DOWNLOAD_WORKERS) as usize
}

fn staged_resume_dir(destination_parent: &Path, app_full_name: &str) -> PathBuf {
    destination_parent.join(format!(".{}.yaas-resume", sanitize_filename::sanitize(app_full_name)))
}

fn staged_download_ranges(total_bytes: u64, staged_download_workers: u32) -> Vec<StagedRange> {
    let worker_limit = normalized_staged_worker_count(staged_download_workers);
    let max_parts = total_bytes.div_ceil(STAGED_MIN_PART_SIZE).max(1) as usize;
    let part_count = worker_limit.min(max_parts).max(1);
    let part_size = total_bytes.div_ceil(part_count as u64);

    (0..part_count)
        .map(|index| {
            let start = index as u64 * part_size;
            let end = (start + part_size).min(total_bytes) - 1;
            StagedRange { index, start, end }
        })
        .collect()
}

/// Splits still-missing byte intervals until the requested worker count is reached.
///
/// This never merges intervals: completed bytes are holes in the pending set, so a
/// range request must stay inside one contiguous missing interval.
fn rebalance_staged_ranges(
    mut ranges: Vec<StagedRange>,
    staged_download_workers: u32,
) -> Vec<StagedRange> {
    if ranges.is_empty() {
        return ranges;
    }
    let worker_limit = normalized_staged_worker_count(staged_download_workers);
    let remaining_bytes: u64 = ranges.iter().map(|range| range.len()).sum();
    let max_parts = remaining_bytes.div_ceil(STAGED_MIN_PART_SIZE).max(1) as usize;
    let target_count = worker_limit.min(max_parts).max(1);

    while ranges.len() < target_count {
        let Some((index, range_len)) = ranges
            .iter()
            .enumerate()
            .map(|(index, range)| (index, range.len()))
            .filter(|(_, len)| *len > 1)
            .max_by_key(|(_, len)| *len)
        else {
            break;
        };
        let range = ranges[index];
        let left_len = range_len / 2;
        let left = StagedRange { index: 0, start: range.start, end: range.start + left_len - 1 };
        let right = StagedRange { index: 0, start: range.start + left_len, end: range.end };
        ranges.splice(index..=index, [left, right]);
    }
    ranges.sort_by_key(|range| range.start);
    for (index, range) in ranges.iter_mut().enumerate() {
        range.index = index;
    }
    ranges
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct StagedPendingRange {
    start: u64,
    end: u64,
    written: u64,
}

impl StagedPendingRange {
    fn len(&self) -> u64 {
        self.end - self.start + 1
    }

    fn remaining(&self) -> u64 {
        self.len().saturating_sub(self.written)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct StagedResumeState {
    version: u32,
    blob_id: String,
    total_bytes: u64,
    pending: Vec<StagedPendingRange>,
}

fn validate_staged_resume_state(
    state: &StagedResumeState,
    blob_id: &str,
    total_bytes: u64,
) -> Result<()> {
    ensure!(state.version == STAGED_RESUME_STATE_VERSION, "unsupported resume state version");
    ensure!(state.blob_id == blob_id, "resume state belongs to a different blob");
    ensure!(state.total_bytes == total_bytes, "resume state has a different total size");
    let mut previous_end: Option<u64> = None;
    let mut remaining_bytes = 0_u64;
    for pending in &state.pending {
        ensure!(pending.start <= pending.end, "invalid pending range");
        ensure!(pending.end < total_bytes, "pending range exceeds package size");
        if let Some(previous_end) = previous_end {
            ensure!(pending.start > previous_end, "pending ranges overlap or are unsorted");
        }
        let len = pending.len();
        ensure!(pending.written <= len, "written bytes exceed range length");
        remaining_bytes = remaining_bytes
            .checked_add(len - pending.written)
            .ok_or_else(|| anyhow!("resume remaining byte count overflow"))?;
        previous_end = Some(pending.end);
    }
    ensure!(remaining_bytes <= total_bytes, "resume state covers too many bytes");
    Ok(())
}

fn staged_resume_completed_bytes(state: &StagedResumeState) -> u64 {
    state.total_bytes - state.pending.iter().map(StagedPendingRange::remaining).sum::<u64>()
}

async fn read_staged_resume_completed_bytes(
    package_path: &Path,
    blob_id: &str,
    total_bytes: u64,
) -> Option<u64> {
    let state_path = package_path.parent()?.join(STAGED_RESUME_STATE_FILE);
    let bytes = fs::read(&state_path).await.ok()?;
    let state = serde_json::from_slice::<StagedResumeState>(&bytes).ok()?;
    validate_staged_resume_state(&state, blob_id, total_bytes).ok()?;
    Some(staged_resume_completed_bytes(&state))
}

fn staged_retry_delay(consecutive_failures: u32) -> Duration {
    let exponent = consecutive_failures.saturating_sub(1).min(5);
    Duration::from_secs((1_u64 << exponent).min(30))
}

fn staged_resume_ranges(state: &StagedResumeState) -> Vec<StagedRange> {
    state
        .pending
        .iter()
        .filter_map(|pending| {
            (pending.written < pending.len()).then(|| StagedRange {
                index: 0,
                start: pending.start + pending.written,
                end: pending.end,
            })
        })
        .collect()
}

#[derive(Clone)]
struct StagedResumeCheckpoint {
    state_path: PathBuf,
    blob_id: String,
    total_bytes: u64,
    ranges: Vec<StagedRange>,
    written: Vec<Arc<AtomicU64>>,
}

impl StagedResumeCheckpoint {
    async fn save(&self) -> Result<()> {
        let state = StagedResumeState {
            version: STAGED_RESUME_STATE_VERSION,
            blob_id: self.blob_id.clone(),
            total_bytes: self.total_bytes,
            pending: self
                .ranges
                .iter()
                .zip(self.written.iter())
                .map(|(range, written)| StagedPendingRange {
                    start: range.start,
                    end: range.end,
                    written: written.load(Ordering::Relaxed).min(range.len()),
                })
                .collect(),
        };
        let bytes =
            serde_json::to_vec(&state).context("Failed to serialize staged resume state")?;
        let temporary_path = self.state_path.with_extension("json.tmp");
        fs::write(&temporary_path, &bytes)
            .await
            .with_context(|| format!("Failed to write {}", temporary_path.display()))?;
        fs::rename(&temporary_path, &self.state_path)
            .await
            .with_context(|| format!("Failed to replace {}", self.state_path.display()))?;
        Ok(())
    }
}

async fn download_staged_range(
    client: reqwest::Client,
    url: String,
    destination: PathBuf,
    range: StagedRange,
    range_written: Arc<AtomicU64>,
    total_bytes: u64,
    downloaded_bytes: Arc<AtomicU64>,
    cancellation_token: CancellationToken,
) -> Result<()> {
    ensure_not_cancelled(&cancellation_token)?;
    let response = send_with_cancellation(
        client.get(&url).header(reqwest::header::RANGE, range.header_value()),
        &url,
        &cancellation_token,
    )
    .await
    .with_context(|| format!("Failed to download package range {}", range.index))?;

    ensure!(
        response.status() == reqwest::StatusCode::PARTIAL_CONTENT,
        "Package range {} returned HTTP {}, expected 206 Partial Content",
        range.index,
        response.status()
    );
    validate_content_range(response.headers(), range, total_bytes)
        .with_context(|| format!("Invalid Content-Range for package range {}", range.index))?;

    let mut file = fs::OpenOptions::new()
        .write(true)
        .open(&destination)
        .await
        .with_context(|| format!("Failed to open {}", destination.display()))?;
    file.seek(SeekFrom::Start(range.start))
        .await
        .with_context(|| format!("Failed to seek {}", destination.display()))?;

    let mut written = 0_u64;
    let mut stream = response.bytes_stream();
    loop {
        let maybe_chunk = tokio::select! {
            _ = cancellation_token.cancelled() => {
                info!(range_index = range.index, "Cancelled while downloading staged package range");
                bail!("Operation cancelled")
            },
            chunk = stream.next() => {
                chunk.transpose().context("Failed to stream staged package range")?
            }
        };
        let Some(chunk) = maybe_chunk else {
            break;
        };
        ensure!(
            written + chunk.len() as u64 <= range.len(),
            "Package range {} exceeded requested length",
            range.index
        );
        tokio::select! {
            _ = cancellation_token.cancelled() => {
                info!(range_index = range.index, "Cancelled while writing staged package range");
                bail!("Operation cancelled")
            },
            result = file.write_all(&chunk) => {
                result.with_context(|| format!("Failed to write package range {}", range.index))?;
            }
        }
        written += chunk.len() as u64;
        range_written.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        downloaded_bytes.fetch_add(chunk.len() as u64, Ordering::Relaxed);
    }

    file.shutdown()
        .await
        .with_context(|| format!("Failed to flush package range {}", range.index))?;
    ensure!(
        written == range.len(),
        "Package range {} length mismatch: expected {}, got {}",
        range.index,
        range.len(),
        written
    );
    debug!(
        range_index = range.index,
        start = range.start,
        end = range.end,
        bytes = written,
        "Finished staged package range"
    );
    Ok(())
}

async fn staged_progress_loop(
    downloaded_bytes: Arc<AtomicU64>,
    total_bytes: u64,
    initial_bytes: u64,
    progress_tx: UnboundedSender<AppDownloadProgress>,
    cancellation_token: CancellationToken,
    checkpoint: StagedResumeCheckpoint,
) -> Result<()> {
    let started_at = Instant::now();
    let mut speed_tracker = TransferSpeedTracker::new(SPEED_SAMPLE_WINDOW);
    if initial_bytes > 0 {
        // Seed the trailing window with the already-downloaded bytes so the first
        // displayed speed does not treat the resumed prefix as a burst.
        speed_tracker.record(initial_bytes, 0);
    }
    let mut last_checkpoint = Instant::now();
    loop {
        tokio::select! {
            _ = cancellation_token.cancelled() => break,
            _ = tokio_time::sleep(Duration::from_millis(STREAM_PROGRESS_INTERVAL_MILLIS as u64)) => {
                let bytes = downloaded_bytes.load(Ordering::Relaxed);
                let speed = speed_tracker.record(bytes, started_at.elapsed().as_millis());
                let _ = progress_tx.send(AppDownloadProgress::Transfer(TransferStats {
                    bytes,
                    total_bytes: Some(total_bytes),
                    speed,
                }));
                if last_checkpoint.elapsed() >= STAGED_RESUME_CHECKPOINT_INTERVAL {
                    if let Err(error) = checkpoint.save().await {
                        warn!(error = %error, "Failed to checkpoint staged download");
                    }
                    last_checkpoint = Instant::now();
                }
                if bytes >= total_bytes {
                    break;
                }
            }
        }
    }

    let bytes = downloaded_bytes.load(Ordering::Relaxed);
    let speed = speed_tracker.record(bytes, started_at.elapsed().as_millis());
    let _ = progress_tx.send(AppDownloadProgress::Transfer(TransferStats {
        bytes,
        total_bytes: Some(total_bytes),
        speed,
    }));
    Ok(())
}

fn validate_content_range(
    headers: &reqwest::header::HeaderMap,
    range: StagedRange,
    total_bytes: u64,
) -> Result<()> {
    let Some(value) = headers.get(reqwest::header::CONTENT_RANGE) else {
        return Ok(());
    };
    let value = value.to_str().context("Content-Range header is not valid UTF-8")?;
    let expected = format!("bytes {}-{}/{}", range.start, range.end, total_bytes);
    ensure!(value == expected, "Content-Range mismatch: expected `{expected}`, got `{value}`");
    Ok(())
}

async fn stream_package_to_pipe(
    response: reqwest::Response,
    mut writer: DuplexStream,
    progress_tx: UnboundedSender<AppDownloadProgress>,
    total_bytes: u64,
    cancellation_token: CancellationToken,
) -> Result<()> {
    let mut downloaded_bytes = 0_u64;
    let started_at = Instant::now();
    let mut last_emit = 0_u128;
    let mut speed_tracker = TransferSpeedTracker::new(SPEED_SAMPLE_WINDOW);
    let mut stream = response.bytes_stream();
    let mut seen_first_chunk = false;

    loop {
        let next_chunk = stream.next();
        tokio::pin!(next_chunk);
        let slow_warning = tokio_time::sleep(SLOW_NETWORK_WARNING_THRESHOLD);
        tokio::pin!(slow_warning);
        let mut warned_slow = false;
        let maybe_chunk = loop {
            tokio::select! {
                _ = cancellation_token.cancelled() => {
                    info!(downloaded_bytes, total_bytes, "Cancelled while streaming YARC package");
                    bail!("Operation cancelled")
                },
                _ = &mut slow_warning, if !warned_slow => {
                    warned_slow = true;
                    warn!(
                        downloaded_bytes,
                        total_bytes,
                        waiting_for = if seen_first_chunk { "YARC chunk" } else { "first YARC byte" },
                        wait_ms = SLOW_NETWORK_WARNING_THRESHOLD.as_millis() as u64,
                        "YARC stream is slow"
                    );
                },
                chunk = &mut next_chunk => break chunk,
            }
        };
        let Some(chunk) = maybe_chunk else {
            break;
        };
        let chunk = chunk.context("Failed to stream YARC chunk")?;
        if !seen_first_chunk {
            seen_first_chunk = true;
            debug!(first_chunk_bytes = chunk.len(), total_bytes, "Received first YARC bytes");
        }
        tokio::select! {
            _ = cancellation_token.cancelled() => {
                info!(downloaded_bytes, total_bytes, "Cancelled while piping YARC chunk");
                bail!("Operation cancelled")
            },
            result = writer.write_all(&chunk) => {
                result.context("Failed to pipe YARC chunk")?;
            }
        }
        downloaded_bytes += chunk.len() as u64;

        let elapsed_millis = started_at.elapsed().as_millis();
        if elapsed_millis.saturating_sub(last_emit) >= STREAM_PROGRESS_INTERVAL_MILLIS {
            let speed = speed_tracker.record(downloaded_bytes, elapsed_millis);
            let _ = progress_tx.send(AppDownloadProgress::Transfer(TransferStats {
                bytes: downloaded_bytes,
                total_bytes: Some(total_bytes),
                speed,
            }));
            last_emit = elapsed_millis;
        }
    }

    let final_speed = speed_tracker.record(downloaded_bytes, started_at.elapsed().as_millis());
    let _ = progress_tx.send(AppDownloadProgress::Transfer(TransferStats {
        bytes: downloaded_bytes,
        total_bytes: Some(total_bytes),
        speed: final_speed,
    }));
    debug!(downloaded_bytes, total_bytes, "Finished streaming YARC package");
    writer.shutdown().await.context("Failed to finalize YARC package stream")?;
    Ok(())
}

async fn send_with_cancellation(
    request: reqwest::RequestBuilder,
    url: &str,
    cancellation_token: &CancellationToken,
) -> Result<reqwest::Response> {
    let response = request.send();
    tokio::pin!(response);
    let slow_warning = tokio_time::sleep(SLOW_NETWORK_WARNING_THRESHOLD);
    tokio::pin!(slow_warning);
    let mut warned_slow = false;

    loop {
        tokio::select! {
            _ = cancellation_token.cancelled() => {
                info!(url, "Cancelled while waiting for response headers");
                bail!("Operation cancelled")
            },
            _ = &mut slow_warning, if !warned_slow => {
                warned_slow = true;
                warn!(
                    url,
                    wait_ms = SLOW_NETWORK_WARNING_THRESHOLD.as_millis() as u64,
                    "Still waiting for response headers"
                );
            }
            result = &mut response => break Ok(result?),
        }
    }
}

fn send_status(progress_tx: &UnboundedSender<AppDownloadProgress>, status: impl Into<String>) {
    let _ = progress_tx.send(AppDownloadProgress::Status(status.into()));
}

async fn join_transfer_task(task: tokio::task::JoinHandle<Result<()>>) -> Result<()> {
    task.await.context("Transfer task failed to join")?
}

fn ensure_not_cancelled(cancellation_token: &CancellationToken) -> Result<()> {
    ensure!(!cancellation_token.is_cancelled(), "Operation cancelled");
    Ok(())
}

fn create_temp_dir(destination_parent: &Path, app_full_name: &str) -> Result<TempDir> {
    tempfile::Builder::new()
        .prefix(&format!(".{}.newrepo-", sanitize_filename::sanitize(app_full_name)))
        .tempdir_in(destination_parent)
        .with_context(|| {
            format!("Failed to create temporary directory in {}", destination_parent.display())
        })
}

async fn replace_directory(temp_dir: &Path, destination_dir: &Path) -> Result<()> {
    if destination_dir.exists() {
        remove_existing_path(destination_dir).await?;
    }

    fs::rename(temp_dir, destination_dir).await.with_context(|| {
        format!("Failed to replace {} with {}", destination_dir.display(), temp_dir.display())
    })?;
    Ok(())
}

async fn cleanup_temp_dir(temp_dir: &Path) -> Result<()> {
    if temp_dir.exists() {
        fs::remove_dir_all(temp_dir)
            .await
            .with_context(|| format!("Failed to remove {}", temp_dir.display()))?;
    }
    Ok(())
}

async fn remove_existing_path(path: &Path) -> Result<()> {
    let metadata =
        fs::metadata(path).await.with_context(|| format!("Failed to read {}", path.display()))?;
    if metadata.is_dir() {
        fs::remove_dir_all(path)
            .await
            .with_context(|| format!("Failed to remove {}", path.display()))?;
    } else {
        fs::remove_file(path)
            .await
            .with_context(|| format!("Failed to remove {}", path.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_release() -> AppRelease {
        AppRelease {
            app_name: "Sample App".to_string(),
            release_name: "Sample Release".to_string(),
            package_name: "mr.com.example.sample".to_string(),
            version_code: "123".to_string(),
            megabytes: "321.5".to_string(),
            apk_name: "sample.apk".to_string(),
            apk_size: 123_456,
            last_modified_time: 1_700_000_000,
            manifest_hash: "a".repeat(64),
        }
    }

    #[tokio::test]
    async fn failed_catalog_refresh_retains_key_and_release_index() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .respond_with(
                ResponseTemplate::new(200).insert_header("x-yaas-key", const_hex::encode([8; 32])),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("invalid catalog"))
            .mount(&server)
            .await;
        let repo = NewRepo::new(server.uri());
        let release = sample_release();
        repo.update_index(std::slice::from_ref(&release), [7; 32]).await;
        let dir = tempfile::tempdir().unwrap();
        assert!(
            repo.load_app_list(dir.path(), &reqwest::Client::new(), CancellationToken::new())
                .await
                .is_err()
        );
        assert_eq!(repo.current_key().await, Some([7; 32]));
        assert_eq!(
            repo.release_for_download(&release.release_name).await,
            Some((release, [7; 32]))
        );
    }

    #[test]
    fn maps_app_release_to_cloud_app() {
        let app = cloud_app_from_release(&sample_release()).expect("map release");
        assert_eq!(app.app_name, "Sample App");
        assert_eq!(app.full_name, "Sample Release");
        assert_eq!(app.package_name, "mr.com.example.sample");
        assert_eq!(app.true_package_name, "com.example.sample");
        assert_eq!(app.version_code, 123);
        assert_eq!(app.last_updated, "2023-11-14 22:13 UTC");
        assert_eq!(app.size, 321_500_000);
    }

    #[test]
    fn staged_ranges_use_single_part_below_min_size() {
        let ranges = staged_download_ranges(STAGED_MIN_PART_SIZE - 1, 4);

        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].start, 0);
        assert_eq!(ranges[0].end, STAGED_MIN_PART_SIZE - 2);
    }

    #[test]
    fn staged_ranges_cap_part_count_to_workers() {
        let total_bytes = STAGED_MIN_PART_SIZE * 10;
        let ranges = staged_download_ranges(total_bytes, 4);

        assert_eq!(ranges.len(), 4);
        assert_eq!(ranges[0].start, 0);
        assert_eq!(ranges.last().expect("last range").end, total_bytes - 1);
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].end + 1, pair[1].start);
        }
    }

    #[test]
    fn staged_ranges_use_configured_worker_count() {
        let total_bytes = STAGED_MIN_PART_SIZE * 100;
        for workers in [1_u32, 2, 4, 8, 16, 32] {
            let ranges = staged_download_ranges(total_bytes, workers);
            assert_eq!(ranges.len(), workers as usize);
            assert_ranges_cover(&ranges, total_bytes);
        }
        assert_eq!(staged_download_ranges(total_bytes, 0).len(), 1);
        assert_eq!(staged_download_ranges(total_bytes, 1_000).len(), 32);
    }

    fn assert_ranges_cover(ranges: &[StagedRange], total_bytes: u64) {
        assert_eq!(ranges.first().expect("at least one range").start, 0);
        assert_eq!(ranges.last().expect("at least one range").end, total_bytes - 1);
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].end + 1, pair[1].start);
        }
    }

    #[test]
    fn resume_state_restores_only_missing_bytes() {
        let total_bytes = STAGED_MIN_PART_SIZE * 80;
        let ranges = staged_download_ranges(total_bytes, 4);
        let state = StagedResumeState {
            version: STAGED_RESUME_STATE_VERSION,
            blob_id: "blob".to_string(),
            total_bytes,
            pending: ranges
                .iter()
                .enumerate()
                .map(|(index, range)| StagedPendingRange {
                    start: range.start,
                    end: range.end,
                    written: match index {
                        0 => range.len(),
                        1 => range.len() / 2,
                        3 => range.len() - 1,
                        _ => 0,
                    },
                })
                .collect(),
        };

        validate_staged_resume_state(&state, "blob", total_bytes).unwrap();
        assert_eq!(
            staged_resume_completed_bytes(&state),
            ranges[0].len() + ranges[1].len() / 2 + ranges[3].len() - 1
        );
        let residual = staged_resume_ranges(&state);
        assert_eq!(residual.len(), 3);
        assert_eq!(residual[0].start, ranges[1].start + ranges[1].len() / 2);
        assert_eq!(residual[0].end, ranges[1].end);
        assert_eq!(residual[2].start, ranges[3].end);

        let missing_bytes: u64 = residual.iter().map(|range| range.len()).sum();
        let rebalanced = rebalance_staged_ranges(residual, 16);
        assert_eq!(rebalanced.len(), 16);
        assert_eq!(rebalanced.iter().map(|range| range.len()).sum::<u64>(), missing_bytes);
        for pair in rebalanced.windows(2) {
            assert!(pair[0].end < pair[1].start);
        }

        assert!(validate_staged_resume_state(&state, "other-blob", total_bytes).is_err());
        assert!(validate_staged_resume_state(&state, "blob", total_bytes + 1).is_err());
        let mut invalid = state.clone();
        invalid.pending[1].start = invalid.pending[0].start;
        assert!(validate_staged_resume_state(&invalid, "blob", total_bytes).is_err());
    }

    #[test]
    fn staged_retry_delay_backs_off_and_caps() {
        let delays: Vec<u64> =
            (1..=8).map(|failures| staged_retry_delay(failures).as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30, 30]);
        assert_eq!(staged_retry_delay(100).as_secs(), 30);
    }

    #[tokio::test]
    async fn staged_download_resumes_after_truncated_response() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::TcpListener;

        let total_bytes = 1_000_000_usize;
        let body = std::sync::Arc::new(
            (0..total_bytes).map(|index| (index * 31 + 7) as u8).collect::<Vec<_>>(),
        );
        let seen_ranges = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let request_counter = std::sync::Arc::new(AtomicUsize::new(0));

        let server_seen_ranges = seen_ranges.clone();
        let server_body = body.clone();
        let server_counter = request_counter.clone();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else { break };
                let mut request = Vec::new();
                let mut buffer = [0_u8; 4096];
                loop {
                    let read = socket.read(&mut buffer).await.unwrap_or(0);
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..read]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request_text = String::from_utf8_lossy(&request);
                let Some(range_header) = request_text.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("range").then(|| value.trim().to_string())
                }) else {
                    continue;
                };
                server_seen_ranges.lock().await.push(range_header.clone());
                let spec = range_header.strip_prefix("bytes=").unwrap();
                let (start, end) = spec.split_once('-').unwrap();
                let start: usize = start.parse().unwrap();
                let end: usize = end.parse().unwrap();
                let range_len = end - start + 1;
                let attempt = server_counter.fetch_add(1, Ordering::SeqCst);
                let send_len = if attempt == 0 { (range_len / 3).max(1) } else { range_len };
                let headers = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {range_len}\r\nConnection: close\r\n\r\n",
                    server_body.len()
                );
                let _ = socket.write_all(headers.as_bytes()).await;
                let _ = socket.write_all(&server_body[start..start + send_len]).await;
                let _ = socket.shutdown().await;
                if attempt > 0 {
                    // The single range is complete; keep the listener alive until the test ends.
                }
            }
        });

        let temp = tempfile::tempdir().unwrap();
        let package_path = temp.path().join("package.yarc");
        let url = format!("http://{address}/blob/test-blob");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let (progress_tx, _progress_rx) =
            tokio::sync::mpsc::unbounded_channel::<AppDownloadProgress>();
        let cancellation = CancellationToken::new();

        let first = download_package_staged(
            &client,
            &url,
            &package_path,
            "test-blob",
            total_bytes as u64,
            16,
            progress_tx.clone(),
            cancellation.clone(),
        )
        .await;
        assert!(first.is_err(), "the truncated first response must fail");

        let state_path = temp.path().join(STAGED_RESUME_STATE_FILE);
        let state: StagedResumeState =
            serde_json::from_slice(&fs::read(&state_path).await.unwrap()).unwrap();
        validate_staged_resume_state(&state, "test-blob", total_bytes as u64).unwrap();
        let written = state.pending[0].written;
        assert!(written > 0 && written < total_bytes as u64, "written={written}");
        assert_eq!(state.pending[0].start, 0);
        assert_eq!(state.pending[0].end, total_bytes as u64 - 1);

        download_package_staged(
            &client,
            &url,
            &package_path,
            "test-blob",
            total_bytes as u64,
            16,
            progress_tx,
            cancellation,
        )
        .await
        .unwrap();

        assert_eq!(fs::read(&package_path).await.unwrap(), *body);
        let seen = seen_ranges.lock().await;
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0], format!("bytes=0-{}", total_bytes - 1));
        assert_eq!(seen[1], format!("bytes={written}-{}", total_bytes - 1));
        server.abort();
    }
}
