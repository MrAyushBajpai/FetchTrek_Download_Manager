use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use fetchtrek_core::{
    execute_segmented_transfer, execute_single_stream_transfer, AtomicSegmentCursor,
    BandwidthLimiter, NetworkTransport, SegmentScheduler, SessionContext, TransferCounters,
};
use fetchtrek_ipc::{SegmentProgress, TaskProgress, TelemetrySnapshot};
use fetchtrek_persistence::{
    rewind_cursor_with_bytes, CredentialVault, Database, InMemoryVault, IntervalSet, NewTask,
    PersistenceError, SegmentCheckpoint, TaskRecord, TaskSegmentRecord,
};
use fetchtrek_storage::{AsyncStorage, PositionalStorage, SlabPool};
use fetchtrek_types::{ByteRange, TaskState};
use tokio::sync::{watch, RwLock};
use tokio::task::JoinHandle;

use crate::error::DaemonError;

const HEADER_USER_AGENT_KEY: &str = "__ft_user_agent";
const HEADER_REFERER_KEY: &str = "__ft_referer";

#[derive(Debug)]
pub struct ActiveTaskSession {
    pub task_id: i64,
    pub uuid: String,
    pub total_bytes: Arc<AtomicU64>,
    pub cancel_tx: watch::Sender<bool>,
    pub downloaded_bytes: Arc<AtomicU64>,
    pub bytes_received: Arc<AtomicU64>,
    pub bytes_committed: Arc<AtomicU64>,
    pub speed_bps: Arc<AtomicU64>,
    pub active_connections: Arc<AtomicUsize>,
    pub segment_cursors: Arc<std::sync::RwLock<Vec<Arc<AtomicSegmentCursor>>>>,
    pub context: Arc<SessionContext>,
    pub join_handle: Option<JoinHandle<Result<(), DaemonError>>>,
}

impl ActiveTaskSession {
    pub fn progress_percent(&self, total_bytes: u64) -> f32 {
        if total_bytes == 0 {
            return 0.0;
        }
        let committed = self.bytes_committed.load(Ordering::Acquire);
        ((committed as f64 / total_bytes as f64) * 100.0).clamp(0.0, 100.0) as f32
    }
}

pub fn segments_to_progress(
    total_bytes: u64,
    segments: &[TaskSegmentRecord],
) -> Vec<SegmentProgress> {
    if total_bytes == 0 || segments.is_empty() {
        return Vec::new();
    }
    segments
        .iter()
        .map(|seg| {
            let len = seg.range_end.saturating_sub(seg.range_start) + 1;
            let done = seg.current_cursor.saturating_sub(seg.range_start).min(len);
            SegmentProgress {
                start_ratio: (seg.range_start as f64 / total_bytes as f64).clamp(0.0, 1.0) as f32,
                width_ratio: (done as f64 / total_bytes as f64).clamp(0.0, 1.0) as f32,
                is_verified: seg.current_cursor > seg.range_end || seg.status == 3,
            }
        })
        .collect()
}

fn cursors_to_progress(
    total_bytes: u64,
    cursors: &[Arc<AtomicSegmentCursor>],
) -> Vec<SegmentProgress> {
    if total_bytes == 0 || cursors.is_empty() {
        return Vec::new();
    }
    cursors
        .iter()
        .map(|c| {
            let (cur, limit) = c.current_progress();
            let len = limit.saturating_sub(c.range_start) + 1;
            let done = cur.saturating_sub(c.range_start).min(len);
            SegmentProgress {
                start_ratio: (c.range_start as f64 / total_bytes as f64).clamp(0.0, 1.0) as f32,
                width_ratio: (done as f64 / total_bytes as f64).clamp(0.0, 1.0) as f32,
                is_verified: cur > limit,
            }
        })
        .collect()
}

fn persist_session_context(
    db: &Database,
    vault: &dyn CredentialVault,
    task_id: i64,
    cred_key: Option<&str>,
    context: &SessionContext,
) -> Result<(), DaemonError> {
    if let (Some(key), Some(ref cookies)) = (cred_key, &context.cookies) {
        if !cookies.is_empty() {
            vault.store_secret(key, cookies.as_bytes())?;
        }
    }

    let mut pairs: Vec<(&str, &str)> = Vec::new();
    if let Some(ref ua) = context.user_agent {
        pairs.push((HEADER_USER_AGENT_KEY, ua.as_str()));
    }
    if let Some(ref referer) = context.referer {
        pairs.push((HEADER_REFERER_KEY, referer.as_str()));
    }
    for (k, v) in &context.headers {
        pairs.push((k.as_str(), v.as_str()));
    }
    if !pairs.is_empty() {
        db.save_headers(task_id, &pairs)?;
    }
    Ok(())
}

fn restore_session_context(
    db: &Database,
    vault: &dyn CredentialVault,
    task: &TaskRecord,
) -> SessionContext {
    let mut ctx = SessionContext::default();
    if let Ok(rows) = db.get_headers(task.id) {
        for (name, value) in rows {
            if name == HEADER_USER_AGENT_KEY {
                ctx.user_agent = Some(value);
            } else if name == HEADER_REFERER_KEY {
                ctx.referer = Some(value);
            } else {
                ctx.headers.push((name, value));
            }
        }
    }
    if let Some(ref cred_key) = task.vault_cred_id {
        if let Ok(Some(secret_bytes)) = vault.retrieve_secret(cred_key) {
            if let Ok(cookies) = String::from_utf8(secret_bytes) {
                ctx.cookies = Some(cookies);
            }
        }
    }
    ctx
}

pub fn detect_stream_protocol(url: &str, mime_type: Option<&str>) -> Option<&'static str> {
    let url_lower = url.to_lowercase();
    if url_lower.starts_with("magnet:?") {
        return Some("bittorrent");
    }

    let url_path = url_lower
        .split('?')
        .next()
        .unwrap_or("")
        .split('#')
        .next()
        .unwrap_or("");

    if url_path.ends_with(".torrent") {
        return Some("bittorrent");
    }
    if url_path.ends_with(".m3u8") || url_lower.contains(".m3u8?") || url_lower.contains(".m3u8#") {
        return Some("hls");
    }
    if url_path.ends_with(".mpd") || url_lower.contains(".mpd?") || url_lower.contains(".mpd#") {
        return Some("dash");
    }

    if let Some(mime) = mime_type {
        let mime_lower = mime.to_lowercase();
        if mime_lower.contains("x-bittorrent") {
            return Some("bittorrent");
        }
        if mime_lower.contains("vnd.apple.mpegurl") || mime_lower.contains("x-mpegurl") {
            return Some("hls");
        }
        if mime_lower.contains("dash+xml") {
            return Some("dash");
        }
    }

    None
}

pub fn sanitize_media_filename(filename: &str) -> String {
    let lower = filename.to_lowercase();
    if lower.ends_with(".m3u8") {
        format!("{}.mp4", &filename[..filename.len() - 5])
    } else if lower.ends_with(".mpd") {
        format!("{}.mp4", &filename[..filename.len() - 4])
    } else {
        filename.to_string()
    }
}

/// Returns true if name stem matches Windows reserved device names (case-insensitive).
pub fn is_windows_reserved_device_name(name: &str) -> bool {
    let base = name.split('.').next().unwrap_or(name);
    matches!(
        base.to_ascii_uppercase().as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

/// Validates download URL scheme against allowed protocols (http, https, magnet, or local .torrent).
pub fn validate_download_url(url: &str) -> Result<(), DaemonError> {
    if url.starts_with("http://") || url.starts_with("https://") || url.starts_with("magnet:?") {
        return Ok(());
    }
    let path = std::path::Path::new(url);
    if path.is_absolute()
        && path
            .extension()
            .and_then(|s| s.to_str())
            .map(|ext| ext.eq_ignore_ascii_case("torrent"))
            .unwrap_or(false)
        && path.exists()
    {
        return Ok(());
    }
    Err(DaemonError::Internal(format!(
        "Invalid or rejected URL scheme/path: '{url}'. Allowed: http://, https://, magnet:?, or local absolute .torrent file."
    )))
}

/// Validates that filename is safe, non-empty, contains no path traversal, control chars, or reserved names.
pub fn validate_filename(filename: &str) -> Result<(), DaemonError> {
    if filename.is_empty() {
        return Err(DaemonError::Internal("Filename cannot be empty".into()));
    }
    if filename.contains('/') || filename.contains('\\') {
        return Err(DaemonError::Internal(format!(
            "Filename cannot contain directory separators: '{filename}'"
        )));
    }
    if filename == "." || filename == ".." || filename.contains("..") {
        return Err(DaemonError::Internal(format!(
            "Filename cannot contain traversal sequences: '{filename}'"
        )));
    }
    if filename.chars().any(|c| c.is_control() || c == '\0') {
        return Err(DaemonError::Internal(format!(
            "Filename cannot contain control characters: '{filename}'"
        )));
    }
    if is_windows_reserved_device_name(filename) {
        return Err(DaemonError::Internal(format!(
            "Filename cannot be a Windows reserved device name: '{filename}'"
        )));
    }
    Ok(())
}

/// Validates destination path against path traversal, control characters, and reserved names.
pub fn validate_destination_path(dest: &std::path::Path) -> Result<(), DaemonError> {
    for comp in dest.components() {
        match comp {
            std::path::Component::Normal(os_str) => {
                let s = os_str.to_string_lossy();
                if s == ".." || s.contains("..") {
                    return Err(DaemonError::Internal(format!(
                        "Destination path component contains traversal sequence: '{s}'"
                    )));
                }
                if s.chars().any(|c| c.is_control() || c == '\0') {
                    return Err(DaemonError::Internal(format!(
                        "Destination path component contains control characters: '{s}'"
                    )));
                }
                if is_windows_reserved_device_name(&s) {
                    return Err(DaemonError::Internal(format!(
                        "Destination path component is a Windows reserved device name: '{s}'"
                    )));
                }
            }
            std::path::Component::ParentDir => {
                return Err(DaemonError::Internal(
                    "Destination path cannot contain parent directory traversal ('..')".into(),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Derives task-specific staging file path `.fetchtrek_temp_<task_id>.part` in destination directory.
pub fn task_staging_path(dest: &std::path::Path, task_id: i64) -> PathBuf {
    let parent = dest.parent().unwrap_or_else(|| std::path::Path::new("."));
    parent.join(format!(".fetchtrek_temp_{task_id}.part"))
}

/// Derives backup path `<dest>.fetchtrek_bak` in destination directory.
pub fn task_backup_path(dest: &std::path::Path) -> PathBuf {
    let mut bak = dest.as_os_str().to_os_string();
    bak.push(".fetchtrek_bak");
    PathBuf::from(bak)
}

/// Safely and atomically replaces the destination file with the staging file.
///
/// Implements a transactional backup-and-replace strategy:
/// 1. If destination exists, renames destination to `<dest>.fetchtrek_bak`.
/// 2. Renames staging file to destination.
/// 3. If rename succeeds: unlinks the temporary backup file.
/// 4. If rename fails: restores original destination from backup and returns an error,
///    preserving the staging file for debugging/retry.
pub async fn commit_staging_to_destination(
    staging: &std::path::Path,
    dest: &std::path::Path,
) -> Result<(), DaemonError> {
    commit_staging_to_destination_ext(staging, dest, false).await
}

/// Extended commit with optional simulation hook for testing rename failures.
pub async fn commit_staging_to_destination_ext(
    staging: &std::path::Path,
    dest: &std::path::Path,
    simulate_rename_err: bool,
) -> Result<(), DaemonError> {
    if !staging.exists() {
        return Err(DaemonError::Internal(format!(
            "Staging file {:?} does not exist for commit",
            staging
        )));
    }

    if dest.is_dir() {
        return Err(DaemonError::Internal(format!(
            "Destination path {:?} is a directory; refusing to overwrite directory",
            dest
        )));
    }

    if dest.exists() {
        let backup = task_backup_path(dest);
        if backup.exists() {
            tokio::fs::remove_file(&backup).await.map_err(|e| {
                DaemonError::Internal(format!(
                    "Failed to remove stale backup file {:?}: {}",
                    backup, e
                ))
            })?;
        }

        tokio::fs::rename(dest, &backup).await.map_err(|e| {
            DaemonError::Internal(format!(
                "Failed to backup existing destination file {:?} to {:?}: {}",
                dest, backup, e
            ))
        })?;

        let rename_result = if simulate_rename_err {
            Err(std::io::Error::other(
                "Simulated filesystem failure during staging rename",
            ))
        } else {
            tokio::fs::rename(staging, dest).await
        };

        match rename_result {
            Ok(()) => {
                if let Err(e) = tokio::fs::remove_file(&backup).await {
                    eprintln!(
                        "[fetchtrek-daemon] Warning: Failed to remove temporary backup file {:?}: {}",
                        backup, e
                    );
                }
                Ok(())
            }
            Err(rename_err) => {
                // Immediately restore original destination from backup
                if let Err(restore_err) = tokio::fs::rename(&backup, dest).await {
                    eprintln!(
                        "[fetchtrek-daemon] Critical: Failed to restore destination {:?} from backup {:?}: {}",
                        dest, backup, restore_err
                    );
                    return Err(DaemonError::Internal(format!(
                        "Failed to rename staging file: {}. Additionally, restoring destination from backup failed: {}",
                        rename_err, restore_err
                    )));
                }
                Err(DaemonError::Internal(format!(
                    "Failed to rename staging file: {}",
                    rename_err
                )))
            }
        }
    } else {
        let rename_result = if simulate_rename_err {
            Err(std::io::Error::other(
                "Simulated filesystem failure during staging rename",
            ))
        } else {
            tokio::fs::rename(staging, dest).await
        };

        rename_result
            .map_err(|e| DaemonError::Internal(format!("Failed to rename staging file: {}", e)))
    }
}

pub struct TaskController {
    pub database: Arc<std::sync::Mutex<Database>>,
    pub storage: Arc<PositionalStorage>,
    pub memory_pool: Arc<SlabPool>,
    pub limiter: Arc<BandwidthLimiter>,
    pub transport: Arc<dyn NetworkTransport>,
    pub vault: Arc<std::sync::RwLock<Arc<dyn CredentialVault>>>,
    pub active_sessions: Arc<RwLock<HashMap<i64, ActiveTaskSession>>>,
    pub task_contexts: Arc<RwLock<HashMap<i64, Arc<SessionContext>>>>,
    pub max_concurrent_tasks: AtomicUsize,
    pub cursor_rewind_bytes: AtomicU64,
    pub sparse_preallocation: AtomicBool,
    pub default_download_dir: Arc<std::sync::RwLock<PathBuf>>,
    pub transition_locks: Arc<tokio::sync::Mutex<HashMap<i64, Arc<tokio::sync::Mutex<()>>>>>,
    pub simulate_rename_failure: Arc<AtomicBool>,
    pub session_notify: Arc<tokio::sync::Notify>,
}

impl TaskController {
    pub fn new(
        database: Arc<std::sync::Mutex<Database>>,
        storage: Arc<PositionalStorage>,
        memory_pool: Arc<SlabPool>,
        limiter: Arc<BandwidthLimiter>,
        transport: Arc<dyn NetworkTransport>,
        max_concurrent_tasks: usize,
        default_download_dir: PathBuf,
    ) -> Self {
        let vault: Arc<dyn CredentialVault> = Arc::new(InMemoryVault::new());
        Self {
            database,
            storage,
            memory_pool,
            limiter,
            transport,
            vault: Arc::new(std::sync::RwLock::new(vault)),
            active_sessions: Arc::new(RwLock::new(HashMap::new())),
            task_contexts: Arc::new(RwLock::new(HashMap::new())),
            max_concurrent_tasks: AtomicUsize::new(max_concurrent_tasks.max(1)),
            cursor_rewind_bytes: AtomicU64::new(fetchtrek_persistence::CLUSTER_SIZE),
            sparse_preallocation: AtomicBool::new(true),
            default_download_dir: Arc::new(std::sync::RwLock::new(default_download_dir)),
            transition_locks: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            simulate_rename_failure: Arc::new(AtomicBool::new(false)),
            session_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub fn set_vault(&self, vault: Arc<dyn CredentialVault>) {
        if let Ok(mut guard) = self.vault.write() {
            *guard = vault;
        }
    }

    pub fn vault_handle(&self) -> Arc<dyn CredentialVault> {
        self.vault
            .read()
            .map(|g| Arc::clone(&g))
            .unwrap_or_else(|_| Arc::new(InMemoryVault::new()))
    }

    pub fn get_default_download_dir(&self) -> PathBuf {
        self.default_download_dir
            .read()
            .map(|p| p.clone())
            .unwrap_or_else(|_| PathBuf::from("."))
    }

    pub fn set_default_download_dir(&self, dir: PathBuf) {
        if let Ok(mut guard) = self.default_download_dir.write() {
            *guard = dir;
        }
    }

    pub fn apply_runtime_config(
        &self,
        max_active_tasks: usize,
        cursor_rewind_kb: u32,
        sparse_preallocation: bool,
        default_download_dir: Option<&str>,
    ) {
        self.max_concurrent_tasks
            .store(max_active_tasks.clamp(1, 16), Ordering::Release);
        self.cursor_rewind_bytes
            .store((cursor_rewind_kb as u64) * 1024, Ordering::Release);
        self.sparse_preallocation
            .store(sparse_preallocation, Ordering::Release);
        if let Some(dir) = default_download_dir {
            let trimmed = dir.trim();
            if !trimmed.is_empty() {
                self.set_default_download_dir(PathBuf::from(trimmed));
            }
        }
    }

    pub(crate) async fn run_db<F, R>(&self, f: F) -> Result<R, DaemonError>
    where
        F: FnOnce(&Database) -> Result<R, PersistenceError> + Send + 'static,
        R: Send + 'static,
    {
        let db_arc = Arc::clone(&self.database);
        tokio::task::spawn_blocking(move || {
            let db = db_arc
                .lock()
                .map_err(|e| DaemonError::Internal(format!("Database lock poisoned: {e}")))?;
            f(&db).map_err(DaemonError::from)
        })
        .await
        .map_err(|e| DaemonError::Internal(format!("Database worker panicked: {e}")))?
    }

    pub fn set_simulate_rename_failure(&self, simulate: bool) {
        self.simulate_rename_failure
            .store(simulate, Ordering::Release);
    }

    pub async fn acquire_task_lock(&self, task_id: i64) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.transition_locks.lock().await;
        locks
            .entry(task_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Ensures in-memory session cleanup completes before SQLite publishes a terminal/paused state.
    pub(crate) async fn finish_session_with<F>(self: &Arc<Self>, task_id: i64, db_op: F)
    where
        F: FnOnce(&Database) -> Result<(), PersistenceError> + Send + 'static,
    {
        self.active_sessions.write().await.remove(&task_id);
        let _ = self.run_db(db_op).await;
        self.check_and_start_next_queued().await;
    }

    pub async fn add_task(
        self: &Arc<Self>,
        url: &str,
        destination_path: Option<&str>,
        filename: Option<&str>,
        connections: Option<usize>,
        session_context: Option<SessionContext>,
    ) -> Result<TaskRecord, DaemonError> {
        // 1. Centralized Input Validation Layer (FT-QA-012)
        validate_download_url(url)?;
        let num_connections = connections.unwrap_or(4).clamp(1, 32);

        if let Some(dest_str) = destination_path {
            validate_destination_path(std::path::Path::new(dest_str))?;
        }
        if let Some(fn_str) = filename {
            validate_filename(fn_str)?;
        }

        let context = session_context.unwrap_or_default();
        let initial_proto = detect_stream_protocol(url, None);
        let (probe_res, detected_protocol) = if initial_proto == Some("bittorrent") {
            (
                fetchtrek_core::ProbeResult {
                    supports_ranges: false,
                    total_bytes: None,
                    etag: None,
                    mime_type: Some("application/x-bittorrent".into()),
                    suggested_filename: None,
                },
                Some("bittorrent"),
            )
        } else {
            let probe = self
                .transport
                .probe(url, &context)
                .await
                .map_err(|e| DaemonError::Internal(format!("Probe failed: {}", e)))?;
            let proto = detect_stream_protocol(url, probe.mime_type.as_deref());
            (probe, proto)
        };

        let (total_bytes, protocol_str) = match detected_protocol {
            Some(p) => (0u64, p),
            None => (probe_res.total_bytes.unwrap_or(0), "http"),
        };

        let raw_filename = filename
            .map(|s| s.to_string())
            .or(probe_res.suggested_filename)
            .unwrap_or_else(|| {
                if url.starts_with("magnet:?") {
                    if let Ok(magnet) = fetchtrek_protocols::MagnetLink::parse(url) {
                        if let Some(dn) = magnet.display_name {
                            return dn;
                        }
                    }
                    return "torrent_download".to_string();
                }
                url.split('/')
                    .next_back()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("download.bin")
                    .to_string()
            });

        let resolved_filename = if detected_protocol.is_some() {
            sanitize_media_filename(&raw_filename)
        } else {
            raw_filename
        };
        validate_filename(&resolved_filename)?;

        let resolved_dest = match destination_path {
            Some(dest_str) => {
                let p = PathBuf::from(dest_str);
                if p.is_dir() || dest_str.ends_with('/') || dest_str.ends_with('\\') {
                    p.join(&resolved_filename)
                } else {
                    p
                }
            }
            None => self.get_default_download_dir().join(&resolved_filename),
        };
        validate_destination_path(&resolved_dest)?;

        let uuid = format!(
            "task-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );

        let mut new_task = NewTask::new(
            &uuid,
            url,
            resolved_dest.to_string_lossy(),
            &resolved_filename,
            protocol_str,
            total_bytes,
        );
        new_task.etag = probe_res.etag;
        new_task.mime_type = probe_res.mime_type;
        new_task.supports_ranges = detected_protocol.is_some() || probe_res.supports_ranges;
        new_task.status = TaskState::Queued;
        let cred_key = context
            .cookies
            .as_deref()
            .filter(|c| !c.is_empty())
            .map(|_| format!("task-cookies:{uuid}"));
        new_task.vault_cred_id = cred_key.clone();

        let vault_ref = self.vault_handle();
        let context_for_persist = context.clone();
        let cred_for_persist = cred_key.clone();
        let supports_ranges = new_task.supports_ranges;
        let etag_for_ctx = new_task.etag.clone();
        let task_id = self
            .run_db(move |db| {
                let id = db.create_task(&new_task)?;
                if let Err(e) = persist_session_context(
                    db,
                    vault_ref.as_ref(),
                    id,
                    cred_for_persist.as_deref(),
                    &context_for_persist,
                ) {
                    return Err(PersistenceError::Vault(e.to_string()));
                }
                Ok(id)
            })
            .await?;

        let mut context = context;
        if let Some(ref etag) = etag_for_ctx {
            context.etag = Some(etag.clone());
        }
        if total_bytes > 0 {
            context.expected_total_bytes = Some(total_bytes);
        }

        self.task_contexts
            .write()
            .await
            .insert(task_id, Arc::new(context));

        // Pre-create initial segments only when total_bytes > 0 and ranges are supported
        if total_bytes > 0 && supports_ranges {
            let total_range = ByteRange::new(0, total_bytes - 1);
            let scheduler = SegmentScheduler::new(total_range);
            let initial_ranges = scheduler.split_initial(num_connections);
            let mut db_segments = Vec::with_capacity(initial_ranges.len());
            for (idx, r) in initial_ranges.iter().enumerate() {
                db_segments.push(TaskSegmentRecord::new(
                    task_id, idx as u32, r.start, r.end, r.start, 0,
                ));
            }
            self.run_db(move |db| db.save_segments(task_id, &db_segments))
                .await?;
        }

        // Automatically start download if under concurrency ceiling
        let active_count = self.active_sessions.read().await.len();
        if active_count < self.max_concurrent_tasks.load(Ordering::Acquire) {
            self.start_task(task_id).await?;
        }

        let record = self
            .run_db(move |db| db.get_task_by_id(task_id))
            .await?
            .ok_or_else(|| DaemonError::Internal(format!("Task {} not found", task_id)))?;

        Ok(record)
    }

    pub fn start_task(
        self: &Arc<Self>,
        task_id: i64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), DaemonError>> + Send>> {
        let self_clone = Arc::clone(self);
        Box::pin(async move {
            let task_lock = self_clone.acquire_task_lock(task_id).await;
            let _guard = task_lock.lock().await;

            let vault_handle = self_clone.vault_handle();
            let (task, restored_context) = self_clone
                .run_db(move |db| {
                    let t = db.get_task_by_id(task_id)?;
                    let ctx = t
                        .as_ref()
                        .map(|rec| restore_session_context(db, vault_handle.as_ref(), rec));
                    Ok((t, ctx))
                })
                .await?;
            let task =
                task.ok_or_else(|| DaemonError::Internal(format!("Task {} not found", task_id)))?;

            if task.status == TaskState::Completed {
                return Ok(());
            }

            {
                let sessions = self_clone.active_sessions.read().await;
                if sessions.contains_key(&task_id) {
                    return Ok(());
                }
            }

            // 1. Transition state to Active in DB
            self_clone
                .run_db(move |db| db.update_task_status(task_id, TaskState::Active))
                .await?;

            let dest_path = PathBuf::from(&task.destination_path);
            if let Some(parent) = dest_path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }

            // 2. Session channels and metrics (restoring persisted headers/cookies if evicted)
            let mut task_context_obj = match self_clone.task_contexts.read().await.get(&task_id) {
                Some(cached) => (**cached).clone(),
                None => restored_context.unwrap_or_default(),
            };
            if task_context_obj.etag.is_none() && task.etag.is_some() {
                task_context_obj.etag = task.etag.clone();
            }
            if task_context_obj.expected_total_bytes.is_none() && task.total_bytes > 0 {
                task_context_obj.expected_total_bytes = Some(task.total_bytes);
            }
            let task_context = Arc::new(task_context_obj);
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let use_single_stream = task.total_bytes == 0 || !task.supports_ranges;
            let initial_downloaded = if task.protocol == "http" && use_single_stream {
                0
            } else {
                task.downloaded_bytes
            };
            let downloaded_bytes = Arc::new(AtomicU64::new(initial_downloaded));
            let bytes_received = Arc::new(AtomicU64::new(0));
            let speed_bps = Arc::new(AtomicU64::new(0));
            let active_connections = Arc::new(AtomicUsize::new(0));
            let total_bytes_atomic = Arc::new(AtomicU64::new(task.total_bytes));
            let session_cursors = Arc::new(std::sync::RwLock::new(Vec::new()));

            // Media stream routing (HLS / MPEG-DASH)
            if task.protocol == "hls" || task.protocol == "dash" {
                let mut sessions = self_clone.active_sessions.write().await;
                let join_handle = crate::media_controller::start_media_stream_download(
                    &self_clone,
                    task.clone(),
                    Arc::clone(&task_context),
                    cancel_rx,
                    Arc::clone(&downloaded_bytes),
                    Arc::clone(&speed_bps),
                    Arc::clone(&active_connections),
                );

                let session = ActiveTaskSession {
                    task_id,
                    uuid: task.uuid,
                    total_bytes: total_bytes_atomic,
                    cancel_tx,
                    downloaded_bytes: Arc::clone(&downloaded_bytes),
                    bytes_received: Arc::clone(&downloaded_bytes),
                    bytes_committed: Arc::clone(&downloaded_bytes),
                    speed_bps,
                    active_connections,
                    segment_cursors: session_cursors,
                    context: task_context,
                    join_handle: Some(join_handle),
                };

                sessions.insert(task_id, session);
                self_clone.session_notify.notify_one();
                return Ok(());
            }

            // BitTorrent session routing
            if task.protocol == "bittorrent" {
                let mut sessions = self_clone.active_sessions.write().await;
                let join_handle = crate::torrent_controller::start_torrent_download(
                    &self_clone,
                    task.clone(),
                    cancel_rx,
                    Arc::clone(&downloaded_bytes),
                    Arc::clone(&speed_bps),
                    Arc::clone(&active_connections),
                );

                let session = ActiveTaskSession {
                    task_id,
                    uuid: task.uuid,
                    total_bytes: total_bytes_atomic,
                    cancel_tx,
                    downloaded_bytes: Arc::clone(&downloaded_bytes),
                    bytes_received: Arc::clone(&downloaded_bytes),
                    bytes_committed: Arc::clone(&downloaded_bytes),
                    speed_bps,
                    active_connections,
                    segment_cursors: session_cursors,
                    context: task_context,
                    join_handle: Some(join_handle),
                };

                sessions.insert(task_id, session);
                self_clone.session_notify.notify_one();
                return Ok(());
            }

            // 3. Staging file allocation for HTTP (respecting sparse_preallocation & single-stream reset)
            let staging_path = task_staging_path(&dest_path, task_id);
            if use_single_stream {
                self_clone
                    .storage
                    .allocate_sparse(&staging_path, 0)
                    .await
                    .map_err(DaemonError::Storage)?;
            } else if self_clone.sparse_preallocation.load(Ordering::Acquire) {
                self_clone
                    .storage
                    .allocate_sparse(&staging_path, task.total_bytes)
                    .await
                    .map_err(DaemonError::Storage)?;
            } else {
                if let Some(parent) = staging_path.parent() {
                    let _ = tokio::fs::create_dir_all(parent).await;
                }
                tokio::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(false)
                    .open(&staging_path)
                    .await
                    .map_err(DaemonError::Io)?;
            }

            // 4. Load or create segment scheduler when HTTP ranges & length are known
            let scheduler: Option<Arc<SegmentScheduler>> = if !use_single_stream {
                let mut segments = self_clone
                    .run_db(move |db| db.get_segments(task_id))
                    .await?;

                if segments.is_empty() {
                    let total_range = ByteRange::new(0, task.total_bytes - 1);
                    let init_sched = SegmentScheduler::new(total_range);
                    let initial_ranges = init_sched.split_initial(4);
                    for (idx, r) in initial_ranges.iter().enumerate() {
                        segments.push(TaskSegmentRecord::new(
                            task_id, idx as u32, r.start, r.end, r.start, 0,
                        ));
                    }
                    let segs_to_save = segments.clone();
                    self_clone
                        .run_db(move |db| db.save_segments(task_id, &segs_to_save))
                        .await?;
                }

                let cursors: Vec<Arc<AtomicSegmentCursor>> = segments
                    .iter()
                    .map(|seg| {
                        Arc::new(AtomicSegmentCursor {
                            range_start: seg.range_start,
                            current_cursor: AtomicU64::new(seg.current_cursor),
                            limit_byte: AtomicU64::new(seg.range_end),
                        })
                    })
                    .collect();

                if let Ok(mut guard) = session_cursors.write() {
                    *guard = cursors.clone();
                }

                Some(Arc::new(SegmentScheduler::from_cursors(
                    ByteRange::new(0, task.total_bytes - 1),
                    cursors,
                )))
            } else {
                None
            };

            // 5. Spawn HTTP ingestion task delegating transport loops to shared core executor
            let controller_clone = Arc::clone(&self_clone);
            let staging_clone = staging_path.clone();
            let dest_clone = dest_path.clone();
            let total_bytes = task.total_bytes;
            let total_bytes_clone = Arc::clone(&total_bytes_atomic);
            let url_clone = task.url.clone();
            let downloaded_bytes_clone = Arc::clone(&downloaded_bytes);
            let bytes_received_clone = Arc::clone(&bytes_received);
            let speed_bps_clone = Arc::clone(&speed_bps);
            let active_conns_clone = Arc::clone(&active_connections);
            let cancel_rx_task = cancel_rx.clone();
            let context_for_session = Arc::clone(&task_context);
            let cursors_sync_clone = Arc::clone(&session_cursors);

            let mut http_sessions = self_clone.active_sessions.write().await;
            let join_handle = tokio::spawn(async move {
                // Progress & SQLite checkpoint ticker (1,000ms cadence via spawn_blocking)
                let progress_controller = Arc::clone(&controller_clone);
                let progress_received = Arc::clone(&bytes_received_clone);
                let progress_committed = Arc::clone(&downloaded_bytes_clone);
                let progress_speed = Arc::clone(&speed_bps_clone);
                let progress_scheduler = scheduler.clone();
                let progress_session_cursors = Arc::clone(&cursors_sync_clone);
                let mut progress_cancel = cancel_rx_task.clone();

                let progress_handle = tokio::spawn(async move {
                    let mut interval =
                        tokio::time::interval(tokio::time::Duration::from_millis(1000));
                    let mut last_received = progress_received.load(Ordering::Acquire);
                    let mut last_checkpointed_committed =
                        progress_committed.load(Ordering::Acquire);
                    let mut last_saved_seg_count = progress_scheduler
                        .as_ref()
                        .map(|s| s.active_cursor_count())
                        .unwrap_or(0);

                    loop {
                        tokio::select! {
                            _ = progress_cancel.changed() => {
                                if *progress_cancel.borrow() {
                                    break;
                                }
                            }
                            _ = interval.tick() => {
                                let cur_received = progress_received.load(Ordering::Acquire);
                                let delta = cur_received.saturating_sub(last_received);
                                last_received = cur_received;
                                progress_speed.store(delta, Ordering::Release);

                                let cur_committed = progress_committed.load(Ordering::Acquire);
                                let clamped_committed = if total_bytes > 0 {
                                    cur_committed.min(total_bytes)
                                } else {
                                    cur_committed
                                };
                                let bytes_changed = cur_committed != last_checkpointed_committed;

                                if let Some(ref sched) = progress_scheduler {
                                    let cur_count = sched.active_cursor_count();
                                    let count_changed = cur_count > last_saved_seg_count;
                                    if !bytes_changed && !count_changed {
                                        continue;
                                    }

                                    let live_cursors = sched.cursors();
                                    if let Ok(mut guard) = progress_session_cursors.write() {
                                        *guard = live_cursors.clone();
                                    }

                                    let updated_count = live_cursors.len();
                                    if updated_count > last_saved_seg_count {
                                        last_saved_seg_count = updated_count;
                                        let expanded: Vec<TaskSegmentRecord> = live_cursors
                                            .iter()
                                            .enumerate()
                                            .map(|(i, c)| {
                                                let (cur, limit) = c.current_progress();
                                                let status = if cur > limit { 3 } else { 1 };
                                                TaskSegmentRecord::new(
                                                    task_id, i as u32, c.range_start, limit, cur, status,
                                                )
                                            })
                                            .collect();
                                        if progress_controller
                                            .run_db(move |db| {
                                                db.save_segments(task_id, &expanded)?;
                                                db.checkpoint_progress(task_id, clamped_committed, &[])
                                            })
                                            .await
                                            .is_ok()
                                        {
                                            last_checkpointed_committed = cur_committed;
                                        }
                                    } else {
                                        let checkpoints: Vec<SegmentCheckpoint> = live_cursors
                                            .iter()
                                            .enumerate()
                                            .map(|(i, c)| {
                                                let (cur, limit) = c.current_progress();
                                                let status = if cur > limit { 3 } else { 1 };
                                                SegmentCheckpoint::new(
                                                    i as u32,
                                                    cur,
                                                    status,
                                                    IntervalSet::new(),
                                                )
                                            })
                                            .collect();
                                        if progress_controller
                                            .run_db(move |db| {
                                                db.checkpoint_progress(
                                                    task_id,
                                                    clamped_committed,
                                                    &checkpoints,
                                                )
                                            })
                                            .await
                                            .is_ok()
                                        {
                                            last_checkpointed_committed = cur_committed;
                                        }
                                    }
                                } else if bytes_changed
                                    && progress_controller
                                        .run_db(move |db| {
                                            db.checkpoint_progress(task_id, clamped_committed, &[])
                                        })
                                        .await
                                        .is_ok()
                                {
                                    last_checkpointed_committed = cur_committed;
                                }
                            }
                        }
                    }
                });

                let counters = TransferCounters {
                    bytes_received: Arc::clone(&bytes_received_clone),
                    bytes_committed: Arc::clone(&downloaded_bytes_clone),
                    active_connections: Arc::clone(&active_conns_clone),
                };

                let transfer_result: Result<Option<u64>, DaemonError> =
                    if let Some(ref sched) = scheduler {
                        let worker_count = sched.active_cursor_count().clamp(1, 32);
                        execute_segmented_transfer(
                            Arc::clone(&controller_clone.transport),
                            controller_clone.storage.clone(),
                            Arc::clone(&controller_clone.memory_pool),
                            Arc::clone(sched),
                            url_clone,
                            staging_clone.clone(),
                            (*context_for_session).clone(),
                            worker_count,
                            fetchtrek_persistence::CLUSTER_SIZE,
                            Some(Arc::clone(&controller_clone.limiter)),
                            counters,
                            cancel_rx_task.clone(),
                        )
                        .await
                        .map(|()| None)
                        .map_err(|e| DaemonError::Internal(e.to_string()))
                    } else {
                        execute_single_stream_transfer(
                            Arc::clone(&controller_clone.transport),
                            controller_clone.storage.clone(),
                            Arc::clone(&controller_clone.memory_pool),
                            &url_clone,
                            staging_clone.clone(),
                            &context_for_session,
                            Some(Arc::clone(&controller_clone.limiter)),
                            counters,
                            cancel_rx_task.clone(),
                        )
                        .await
                        .map(Some)
                        .map_err(|e| DaemonError::Internal(e.to_string()))
                    };

                progress_handle.abort();
                let _ = progress_handle.await;

                let was_cancelled = *cancel_rx_task.borrow();

                if let Err(err) = transfer_result {
                    if !was_cancelled {
                        let err_msg = err.to_string();
                        if staging_clone.exists() {
                            let _ = tokio::fs::remove_file(&staging_clone).await;
                        }
                        controller_clone
                            .finish_session_with(task_id, move |db| {
                                db.update_task_failure(task_id, TaskState::Failed, &err_msg)
                            })
                            .await;
                        return Err(err);
                    }
                } else if !was_cancelled {
                    let streamed_len = transfer_result.unwrap_or(None);
                    let final_total = match streamed_len {
                        Some(n) if total_bytes == 0 => n,
                        Some(n) if !task.supports_ranges => n,
                        _ => total_bytes,
                    };

                    let simulate_err = controller_clone
                        .simulate_rename_failure
                        .load(Ordering::Acquire);

                    let finalize_res = async {
                        if final_total > 0 || staging_clone.exists() {
                            controller_clone
                                .storage
                                .finalize_file(&staging_clone, final_total)
                                .await
                                .map_err(DaemonError::Storage)?;
                        }
                        if staging_clone.exists() {
                            commit_staging_to_destination_ext(
                                &staging_clone,
                                &dest_clone,
                                simulate_err,
                            )
                            .await?;
                        }
                        Ok::<(), DaemonError>(())
                    }
                    .await;

                    if let Err(err) = finalize_res {
                        let err_msg = err.to_string();
                        eprintln!(
                            "[fetchtrek-daemon] Task {} finalization failed: {}",
                            task_id, err_msg
                        );
                        controller_clone
                            .finish_session_with(task_id, move |db| {
                                db.update_task_failure(task_id, TaskState::Failed, &err_msg)
                            })
                            .await;
                        return Err(err);
                    }

                    total_bytes_clone.store(final_total, Ordering::Release);
                    downloaded_bytes_clone.store(final_total, Ordering::Release);

                    let final_segments: Option<Vec<TaskSegmentRecord>> =
                        scheduler.as_ref().map(|sched| {
                            sched
                                .cursors()
                                .iter()
                                .enumerate()
                                .map(|(idx, c)| {
                                    let limit = c.limit_byte.load(Ordering::Acquire);
                                    TaskSegmentRecord::new(
                                        task_id,
                                        idx as u32,
                                        c.range_start,
                                        limit,
                                        limit + 1,
                                        3,
                                    )
                                })
                                .collect()
                        });

                    controller_clone
                        .finish_session_with(task_id, move |db| {
                            if let Some(ref segs) = final_segments {
                                db.save_segments(task_id, segs)?;
                            }
                            db.update_task_total_bytes(task_id, final_total, final_total)?;
                            db.update_task_status(task_id, TaskState::Completed)
                        })
                        .await;
                    return Ok(());
                }

                if was_cancelled {
                    let rewind_bytes = controller_clone.cursor_rewind_bytes.load(Ordering::Acquire);
                    if let Some(ref sched) = scheduler {
                        let cursors = sched.cursors();
                        let mut total_rewound_downloaded = 0u64;
                        let updated_segs: Vec<TaskSegmentRecord> = cursors
                            .iter()
                            .enumerate()
                            .map(|(idx, c)| {
                                let (cur, limit) = c.current_progress();
                                let rewound =
                                    rewind_cursor_with_bytes(cur, c.range_start, rewind_bytes);
                                total_rewound_downloaded += rewound.saturating_sub(c.range_start);
                                TaskSegmentRecord::new(
                                    task_id,
                                    idx as u32,
                                    c.range_start,
                                    limit,
                                    rewound,
                                    0,
                                )
                            })
                            .collect();

                        controller_clone
                            .finish_session_with(task_id, move |db| {
                                db.save_segments(task_id, &updated_segs)?;
                                db.checkpoint_progress(task_id, total_rewound_downloaded, &[])?;
                                db.update_task_status(task_id, TaskState::Paused)
                            })
                            .await;
                    } else {
                        controller_clone
                            .finish_session_with(task_id, move |db| {
                                db.checkpoint_progress(task_id, 0, &[])?;
                                db.update_task_status(task_id, TaskState::Paused)
                            })
                            .await;
                    }
                    return Ok(());
                }

                controller_clone
                    .active_sessions
                    .write()
                    .await
                    .remove(&task_id);
                controller_clone.check_and_start_next_queued().await;

                Ok(())
            });

            let session = ActiveTaskSession {
                task_id,
                uuid: task.uuid,
                total_bytes: total_bytes_atomic,
                cancel_tx,
                downloaded_bytes: Arc::clone(&downloaded_bytes),
                bytes_received,
                bytes_committed: downloaded_bytes,
                speed_bps,
                active_connections,
                segment_cursors: session_cursors,
                context: task_context,
                join_handle: Some(join_handle),
            };

            http_sessions.insert(task_id, session);
            drop(http_sessions);
            self_clone.session_notify.notify_one();

            Ok(())
        })
    }

    pub async fn pause_task(self: &Arc<Self>, task_id: i64) -> Result<(), DaemonError> {
        let task_lock = self.acquire_task_lock(task_id).await;
        let _guard = task_lock.lock().await;

        let (cancel_tx, join_handle) = {
            let mut sessions = self.active_sessions.write().await;
            if let Some(session) = sessions.get_mut(&task_id) {
                (Some(session.cancel_tx.clone()), session.join_handle.take())
            } else {
                (None, None)
            }
        };

        if let Some(session_tx) = cancel_tx {
            let _ = session_tx.send(true);
        }

        if let Some(handle) = join_handle {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), handle).await;
        }

        {
            let mut sessions = self.active_sessions.write().await;
            sessions.remove(&task_id);
        }

        // Rewind segment cursors by configured safety window and persist Paused (unless already terminal)
        let rewind_bytes = self.cursor_rewind_bytes.load(Ordering::Acquire);
        self.run_db(move |db| {
            if let Some(current) = db.get_task_by_id(task_id)? {
                if matches!(current.status, TaskState::Completed | TaskState::Failed) {
                    return Ok(());
                }
            }
            let segments = db.get_segments(task_id)?;
            let mut total_rewound_downloaded = 0u64;
            let checkpoints: Vec<SegmentCheckpoint> = segments
                .into_iter()
                .map(|seg| {
                    let rewound_cursor =
                        rewind_cursor_with_bytes(seg.current_cursor, seg.range_start, rewind_bytes);
                    total_rewound_downloaded += rewound_cursor.saturating_sub(seg.range_start);
                    SegmentCheckpoint::new(seg.segment_index, rewound_cursor, 0, IntervalSet::new())
                })
                .collect();

            db.checkpoint_progress(task_id, total_rewound_downloaded, &checkpoints)?;
            db.update_task_status(task_id, TaskState::Paused)
        })
        .await?;

        self.check_and_start_next_queued().await;

        Ok(())
    }

    pub async fn resume_task(self: &Arc<Self>, task_id: i64) -> Result<(), DaemonError> {
        let task_lock = self.acquire_task_lock(task_id).await;
        let _guard = task_lock.lock().await;

        let active_count = self.active_sessions.read().await.len();
        if active_count < self.max_concurrent_tasks.load(Ordering::Acquire) {
            drop(_guard);
            self.start_task(task_id).await?;
        } else {
            self.run_db(move |db| db.update_task_status(task_id, TaskState::Queued))
                .await?;
        }
        Ok(())
    }

    pub async fn cancel_task(
        self: &Arc<Self>,
        task_id: i64,
        delete_file: bool,
    ) -> Result<(), DaemonError> {
        let task_lock = self.acquire_task_lock(task_id).await;
        let _guard = task_lock.lock().await;

        let (cancel_tx, join_handle) = {
            let mut sessions = self.active_sessions.write().await;
            if let Some(session) = sessions.get_mut(&task_id) {
                (Some(session.cancel_tx.clone()), session.join_handle.take())
            } else {
                (None, None)
            }
        };
        self.task_contexts.write().await.remove(&task_id);

        if let Some(session_tx) = cancel_tx {
            let _ = session_tx.send(true);
        }

        if let Some(handle) = join_handle {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), handle).await;
        }

        {
            let mut sessions = self.active_sessions.write().await;
            sessions.remove(&task_id);
        }

        let (dest_path, prev_status, protocol, vault_cred_id) = self
            .run_db(move |db| {
                let task = db.get_task_by_id(task_id)?;
                let status = task.as_ref().map(|t| t.status);
                let path = task.as_ref().map(|t| PathBuf::from(&t.destination_path));
                let proto = task
                    .as_ref()
                    .map(|t| t.protocol.clone())
                    .unwrap_or_default();
                let cred_id = task.and_then(|t| t.vault_cred_id);
                db.delete_task(task_id)?;
                Ok((path, status, proto, cred_id))
            })
            .await?;

        if let Some(ref cred_id) = vault_cred_id {
            let _ = self.vault_handle().delete_secret(cred_id);
        }

        if let Some(ref path) = dest_path {
            let staging_path = task_staging_path(path, task_id);
            if staging_path.exists() {
                let _ = std::fs::remove_file(&staging_path);
            }
            if protocol == "hls" || protocol == "dash" {
                let staging_dir = PathBuf::from(format!(
                    "{}.fetchtrek_parts_{}",
                    path.to_string_lossy(),
                    task_id
                ));
                if staging_dir.exists() {
                    let _ = std::fs::remove_dir_all(&staging_dir);
                }
            }

            if delete_file && prev_status == Some(TaskState::Completed) && path.exists() {
                let _ = std::fs::remove_file(path);
            }
        }

        self.check_and_start_next_queued().await;

        Ok(())
    }

    pub async fn collect_telemetry(&self) -> Result<TelemetrySnapshot, DaemonError> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let sessions = self.active_sessions.read().await;
        let mut tasks = Vec::with_capacity(sessions.len());
        let mut global_speed = 0u64;

        for session in sessions.values() {
            let downloaded = session.downloaded_bytes.load(Ordering::Acquire);
            let total_bytes = session.total_bytes.load(Ordering::Acquire);
            let speed = session.speed_bps.load(Ordering::Acquire);
            let conns = session
                .active_connections
                .load(Ordering::Acquire)
                .min(u16::MAX as usize) as u16;
            global_speed += speed;

            let clamped_downloaded = if total_bytes > 0 {
                downloaded.min(total_bytes)
            } else {
                downloaded
            };

            let segments = session
                .segment_cursors
                .read()
                .map(|c| cursors_to_progress(total_bytes, &c))
                .unwrap_or_default();

            tasks.push(TaskProgress {
                task_id: session.task_id,
                downloaded_bytes: clamped_downloaded,
                total_bytes,
                speed_bps: speed,
                active_connections: conns,
                status: TaskState::Active,
                segments,
            });
        }

        Ok(TelemetrySnapshot {
            timestamp_ms: now_ms,
            global_download_speed_bps: global_speed,
            global_upload_speed_bps: 0,
            active_task_count: tasks.len() as u32,
            tasks,
        })
    }

    pub async fn check_and_start_next_queued(self: &Arc<Self>) {
        let max_active = self.max_concurrent_tasks.load(Ordering::Acquire);
        let active_count = self.active_sessions.read().await.len();
        if active_count < max_active {
            let slots = max_active - active_count;
            let next_tasks = self
                .run_db(move |db| {
                    let list = db.list_tasks(Some(TaskState::Queued))?;
                    Ok(list
                        .into_iter()
                        .take(slots)
                        .map(|t| t.id)
                        .collect::<Vec<_>>())
                })
                .await
                .unwrap_or_default();

            for next_id in next_tasks {
                let self_clone = Arc::clone(self);
                tokio::spawn(async move {
                    let _ = self_clone.start_task(next_id).await;
                });
            }
        }
    }
}
