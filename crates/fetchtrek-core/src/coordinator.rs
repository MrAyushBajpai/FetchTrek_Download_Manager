use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use fetchtrek_storage::{AsyncStorage, LeasedSlab, SlabPool, SLAB_SIZE};
use fetchtrek_types::{
    ByteRange, FetchTrekError, NetworkError, StorageError, TaskEvent, TaskState,
};
use tokio::io::AsyncReadExt;
use tokio::sync::watch;

use crate::scheduler::{AtomicSegmentCursor, SegmentScheduler};
use crate::throttle::BandwidthLimiter;
use crate::transport::{NetworkTransport, SessionContext};

#[derive(Debug, Clone)]
pub struct DownloadConfig {
    pub url: String,
    pub destination: PathBuf,
    pub connections: usize,
    pub context: SessionContext,
    pub min_split_size: u64,
    pub rate_limiter: Option<Arc<BandwidthLimiter>>,
}

impl DownloadConfig {
    pub fn new(url: impl Into<String>, destination: impl Into<PathBuf>) -> Self {
        Self {
            url: url.into(),
            destination: destination.into(),
            connections: 4,
            context: SessionContext::default(),
            min_split_size: 64 * 1024,
            rate_limiter: None,
        }
    }

    pub fn with_connections(mut self, n: usize) -> Self {
        self.connections = n;
        self
    }

    pub fn with_context(mut self, context: SessionContext) -> Self {
        self.context = context;
        self
    }

    pub fn with_min_split_size(mut self, size: u64) -> Self {
        self.min_split_size = size;
        self
    }

    pub fn with_rate_limiter(mut self, limiter: Arc<BandwidthLimiter>) -> Self {
        self.rate_limiter = Some(limiter);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadSummary {
    pub destination: PathBuf,
    pub total_bytes: u64,
    pub final_state: TaskState,
    pub finalization_duration: std::time::Duration,
}

/// An isolated, session-scoped execution context for a single download instance.
/// Holds per-download state and atomic metrics, preventing cross-task state
/// or counter corruption during concurrent downloads (FT-QA-004).
pub struct DownloadSession {
    state: RwLock<TaskState>,
    bytes_ingested: Arc<AtomicU64>,
    active_connections: Arc<AtomicUsize>,
}

impl Default for DownloadSession {
    fn default() -> Self {
        Self::new()
    }
}

impl DownloadSession {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(TaskState::Queued),
            bytes_ingested: Arc::new(AtomicU64::new(0)),
            active_connections: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn state(&self) -> TaskState {
        *self.state.read().unwrap()
    }

    pub fn set_state(&self, new_state: TaskState) {
        *self.state.write().unwrap() = new_state;
    }

    pub fn apply_event(&self, event: TaskEvent) -> Result<TaskState, FetchTrekError> {
        let mut guard = self.state.write().unwrap();
        let next = fetchtrek_types::transition(*guard, event)
            .map_err(FetchTrekError::InvalidStateTransition)?;
        *guard = next;
        Ok(next)
    }

    pub fn bytes_ingested(&self) -> u64 {
        self.bytes_ingested.load(Ordering::Acquire)
    }

    pub fn active_connections(&self) -> usize {
        self.active_connections.load(Ordering::Acquire)
    }
}

#[derive(Debug, Clone)]
pub struct TransferCounters {
    pub bytes_received: Arc<AtomicU64>,
    pub bytes_committed: Arc<AtomicU64>,
    pub active_connections: Arc<AtomicUsize>,
}

async fn write_slab(
    storage: &dyn AsyncStorage,
    handle: Option<&Arc<std::fs::File>>,
    dest: &Path,
    offset: u64,
    slab: LeasedSlab,
) -> Result<usize, FetchTrekError> {
    if let Some(file) = handle {
        storage.write_positional_handle(file, offset, slab).await
    } else {
        storage.write_positional(dest, offset, slab).await
    }
    .map_err(FetchTrekError::Storage)
}

async fn finalize_target(
    storage: &dyn AsyncStorage,
    dest: &Path,
    handle: Option<Arc<std::fs::File>>,
    expected_bytes: u64,
) -> Result<(), FetchTrekError> {
    let res = match handle.as_ref() {
        Some(file) => storage.finalize_handle(file, expected_bytes).await,
        None => storage.finalize_file(dest, expected_bytes).await,
    };
    drop(handle);
    res.map_err(FetchTrekError::Storage)
}

/// Executes concurrent segmented transfers with dynamic work-stealing bisection,
/// shared by both `DownloadCoordinator` and daemon `TaskController`.
#[allow(clippy::too_many_arguments)]
pub async fn execute_segmented_transfer(
    transport: Arc<dyn NetworkTransport>,
    storage: Arc<dyn AsyncStorage>,
    slab_pool: Arc<SlabPool>,
    scheduler: Arc<SegmentScheduler>,
    url: String,
    dest: PathBuf,
    context: SessionContext,
    num_workers: usize,
    min_split_size: u64,
    rate_limiter: Option<Arc<BandwidthLimiter>>,
    counters: TransferCounters,
    cancel_rx: watch::Receiver<bool>,
) -> Result<(), FetchTrekError> {
    let file_handle = storage
        .open_handle(&dest)
        .await
        .map_err(FetchTrekError::Storage)?;
    execute_segmented_transfer_with_handle(
        transport,
        storage,
        slab_pool,
        scheduler,
        url,
        dest,
        context,
        num_workers,
        min_split_size,
        rate_limiter,
        counters,
        cancel_rx,
        file_handle.as_ref(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_segmented_transfer_with_handle(
    transport: Arc<dyn NetworkTransport>,
    storage: Arc<dyn AsyncStorage>,
    slab_pool: Arc<SlabPool>,
    scheduler: Arc<SegmentScheduler>,
    url: String,
    dest: PathBuf,
    context: SessionContext,
    num_workers: usize,
    min_split_size: u64,
    rate_limiter: Option<Arc<BandwidthLimiter>>,
    counters: TransferCounters,
    cancel_rx: watch::Receiver<bool>,
    file_handle: Option<&Arc<std::fs::File>>,
) -> Result<(), FetchTrekError> {
    let initial_cursors = scheduler.cursors();
    let worker_count = num_workers.max(1).min(initial_cursors.len().max(1));
    let mut worker_set = tokio::task::JoinSet::new();

    for worker_idx in 0..worker_count {
        let transport = Arc::clone(&transport);
        let storage = Arc::clone(&storage);
        let file_handle = file_handle.cloned();
        let slab_pool = Arc::clone(&slab_pool);
        let scheduler = Arc::clone(&scheduler);
        let bytes_received = Arc::clone(&counters.bytes_received);
        let bytes_committed = Arc::clone(&counters.bytes_committed);
        let active_connections = Arc::clone(&counters.active_connections);
        let rate_limiter = rate_limiter.clone();
        let mut cancel_rx_worker = cancel_rx.clone();

        let url = url.clone();
        let dest = dest.clone();
        let context = context.clone();
        let initial_cursor = initial_cursors.get(worker_idx).cloned();

        worker_set.spawn(async move {
            struct ConnectionGuard(Arc<AtomicUsize>);
            impl Drop for ConnectionGuard {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            active_connections.fetch_add(1, Ordering::SeqCst);
            let _guard = ConnectionGuard(active_connections);

            let mut current_cursor = initial_cursor;

            loop {
                if *cancel_rx_worker.borrow() {
                    break;
                }

                let cursor: Arc<AtomicSegmentCursor> = match current_cursor.take() {
                    Some(c) => c,
                    None => match scheduler.steal_work_cursor(min_split_size) {
                        Some((_, stolen_cursor)) => stolen_cursor,
                        None => break,
                    },
                };

                let start_offset = cursor.current_cursor.load(Ordering::Acquire);
                let limit_offset = cursor.limit_byte.load(Ordering::Acquire);
                if start_offset > limit_offset {
                    continue;
                }

                let stream_range = ByteRange::new(start_offset, limit_offset);
                let mut stream = transport
                    .open_range_stream(&url, stream_range, &context)
                    .await
                    .map_err(FetchTrekError::Network)?;
                let mut bytes_read_from_stream: u64 = 0;
                let expected_stream_len = stream_range.len();

                loop {
                    if *cancel_rx_worker.borrow() {
                        return Ok(());
                    }

                    let cur_pos = cursor.current_cursor.load(Ordering::Acquire);
                    let cur_limit = cursor.limit_byte.load(Ordering::Acquire);
                    if cur_pos > cur_limit {
                        break;
                    }

                    let remaining = cur_limit - cur_pos + 1;
                    let max_read = (remaining as usize).min(SLAB_SIZE);

                    slab_pool.wait_for_backpressure_relief().await;
                    if *cancel_rx_worker.borrow() {
                        return Ok(());
                    }

                    let mut slab = slab_pool.acquire_async().await;
                    if *cancel_rx_worker.borrow() {
                        return Ok(());
                    }

                    let buf = slab.as_mut_slice();
                    let n = tokio::select! {
                        _ = cancel_rx_worker.changed() => {
                            if *cancel_rx_worker.borrow() {
                                return Ok(());
                            }
                            continue;
                        }
                        res = stream.read(&mut buf[..max_read]) => {
                            match res {
                                Ok(0) => {
                                    if bytes_read_from_stream < expected_stream_len
                                        && cur_pos <= cur_limit
                                    {
                                        return Err(FetchTrekError::Network(
                                            NetworkError::ConnectionReset,
                                        ));
                                    }
                                    break;
                                }
                                Ok(n) => {
                                    bytes_read_from_stream += n as u64;
                                    if bytes_read_from_stream > expected_stream_len {
                                        return Err(FetchTrekError::Network(
                                            NetworkError::ProtocolError,
                                        ));
                                    }
                                    bytes_received.fetch_add(n as u64, Ordering::Relaxed);
                                    n
                                }
                                Err(_) => {
                                    return Err(FetchTrekError::Network(NetworkError::SocketTimeout));
                                }
                            }
                        }
                    };

                    if let Some(ref limiter) = rate_limiter {
                        if !limiter.is_unlimited() {
                            limiter.acquire(n).await;
                        }
                    }

                    slab.valid_bytes = n;
                    write_slab(storage.as_ref(), file_handle.as_ref(), &dest, cur_pos, slab)
                        .await?;

                    cursor.advance_cursor(n as u64);
                    bytes_committed.fetch_add(n as u64, Ordering::Relaxed);
                }
            }

            Ok::<(), FetchTrekError>(())
        });
    }

    while let Some(res) = worker_set.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if !*cancel_rx.borrow() {
                    // Abort sibling workers and await shutdown so file_handle drops before cleanup.
                    worker_set.shutdown().await;
                    return Err(e);
                }
            }
            Err(_) => {
                if !*cancel_rx.borrow() {
                    worker_set.shutdown().await;
                    return Err(FetchTrekError::Storage(StorageError::IoFailure));
                }
            }
        }
    }

    Ok(())
}

/// Streams a transfer sequentially via `open_stream` when server length is unknown
/// or HTTP byte ranges are unsupported. Returns total bytes written to `dest`.
#[allow(clippy::too_many_arguments)]
pub async fn execute_single_stream_transfer(
    transport: Arc<dyn NetworkTransport>,
    storage: Arc<dyn AsyncStorage>,
    slab_pool: Arc<SlabPool>,
    url: &str,
    dest: PathBuf,
    context: &SessionContext,
    rate_limiter: Option<Arc<BandwidthLimiter>>,
    counters: TransferCounters,
    cancel_rx: watch::Receiver<bool>,
) -> Result<u64, FetchTrekError> {
    let file_handle = storage
        .open_handle(&dest)
        .await
        .map_err(FetchTrekError::Storage)?;
    execute_single_stream_transfer_with_handle(
        transport,
        storage,
        slab_pool,
        url,
        dest,
        context,
        rate_limiter,
        counters,
        cancel_rx,
        file_handle.as_ref(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_single_stream_transfer_with_handle(
    transport: Arc<dyn NetworkTransport>,
    storage: Arc<dyn AsyncStorage>,
    slab_pool: Arc<SlabPool>,
    url: &str,
    dest: PathBuf,
    context: &SessionContext,
    rate_limiter: Option<Arc<BandwidthLimiter>>,
    counters: TransferCounters,
    mut cancel_rx: watch::Receiver<bool>,
    file_handle: Option<&Arc<std::fs::File>>,
) -> Result<u64, FetchTrekError> {
    struct ConnectionGuard(Arc<AtomicUsize>);
    impl Drop for ConnectionGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    counters.active_connections.fetch_add(1, Ordering::SeqCst);
    let _guard = ConnectionGuard(Arc::clone(&counters.active_connections));

    let mut stream = transport
        .open_stream(url, context)
        .await
        .map_err(FetchTrekError::Network)?;

    let mut offset = 0u64;
    loop {
        if *cancel_rx.borrow() {
            break;
        }

        tokio::select! {
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break;
                }
            }
            _ = slab_pool.wait_for_backpressure_relief() => {}
        }

        let mut slab = tokio::select! {
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break;
                }
                continue;
            }
            s = slab_pool.acquire_async() => s,
        };

        let buf = slab.as_mut_slice();
        let n = tokio::select! {
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break;
                }
                continue;
            }
            res = stream.read(buf) => match res {
                Ok(0) => break,
                Ok(n) => {
                    counters.bytes_received.fetch_add(n as u64, Ordering::Relaxed);
                    n
                }
                Err(_) => return Err(FetchTrekError::Network(NetworkError::SocketTimeout)),
            }
        };

        if let Some(ref limiter) = rate_limiter {
            if !limiter.is_unlimited() {
                limiter.acquire(n).await;
            }
        }

        slab.valid_bytes = n;
        write_slab(storage.as_ref(), file_handle, &dest, offset, slab).await?;

        offset += n as u64;
        counters
            .bytes_committed
            .fetch_add(n as u64, Ordering::Relaxed);
    }

    Ok(offset)
}

pub struct DownloadCoordinator {
    transport: Arc<dyn NetworkTransport>,
    storage: Arc<dyn AsyncStorage>,
    slab_pool: Arc<SlabPool>,
    last_session: RwLock<Option<Arc<DownloadSession>>>,
}

pub type IngestionEngine = DownloadCoordinator;

impl DownloadCoordinator {
    pub fn new(
        transport: Arc<dyn NetworkTransport>,
        storage: Arc<dyn AsyncStorage>,
        slab_pool: Arc<SlabPool>,
    ) -> Self {
        Self {
            transport,
            storage,
            slab_pool,
            last_session: RwLock::new(None),
        }
    }

    pub fn state(&self) -> TaskState {
        self.last_session
            .read()
            .unwrap()
            .as_ref()
            .map(|s| s.state())
            .unwrap_or(TaskState::Queued)
    }

    pub fn bytes_ingested(&self) -> u64 {
        self.last_session
            .read()
            .unwrap()
            .as_ref()
            .map(|s| s.bytes_ingested())
            .unwrap_or(0)
    }

    pub fn active_connections(&self) -> usize {
        self.last_session
            .read()
            .unwrap()
            .as_ref()
            .map(|s| s.active_connections())
            .unwrap_or(0)
    }

    pub async fn download(
        &self,
        config: DownloadConfig,
    ) -> Result<DownloadSummary, FetchTrekError> {
        let session = Arc::new(DownloadSession::new());
        {
            let mut guard = self.last_session.write().unwrap();
            *guard = Some(Arc::clone(&session));
        }
        self.download_with_session(config, session).await
    }

    pub async fn download_with_session(
        &self,
        config: DownloadConfig,
        session: Arc<DownloadSession>,
    ) -> Result<DownloadSummary, FetchTrekError> {
        // Phase 1: Probe & Plan
        session.apply_event(TaskEvent::StartGranted)?;
        let probe_res = match self.transport.probe(&config.url, &config.context).await {
            Ok(res) => res,
            Err(e) => {
                session.set_state(TaskState::FatalError);
                return Err(FetchTrekError::Network(e));
            }
        };

        // Single-stream fallback when Content-Length is absent or ranges are unsupported
        if probe_res.total_bytes.is_none() || !probe_res.supports_ranges {
            session.apply_event(TaskEvent::ProbeSucceeded)?;
            if let Some(parent) = config.destination.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Err(e) = self.storage.allocate_sparse(&config.destination, 0).await {
                session.set_state(TaskState::FatalError);
                return Err(FetchTrekError::Storage(e));
            }
            session.apply_event(TaskEvent::SparseCreated)?;

            let file_handle = match self.storage.open_handle(&config.destination).await {
                Ok(h) => h,
                Err(e) => {
                    session.set_state(TaskState::FatalError);
                    let _ = std::fs::remove_file(&config.destination);
                    return Err(FetchTrekError::Storage(e));
                }
            };

            let (_tx, cancel_rx) = watch::channel(false);
            let counters = TransferCounters {
                bytes_received: Arc::new(AtomicU64::new(0)),
                bytes_committed: Arc::clone(&session.bytes_ingested),
                active_connections: Arc::clone(&session.active_connections),
            };
            let actual_bytes = match execute_single_stream_transfer_with_handle(
                Arc::clone(&self.transport),
                Arc::clone(&self.storage),
                Arc::clone(&self.slab_pool),
                &config.url,
                config.destination.clone(),
                &config.context,
                config.rate_limiter.clone(),
                counters,
                cancel_rx,
                file_handle.as_ref(),
            )
            .await
            {
                Ok(n) => n,
                Err(e) => {
                    drop(file_handle);
                    session.set_state(TaskState::FatalError);
                    let _ = std::fs::remove_file(&config.destination);
                    return Err(e);
                }
            };

            let finalize_start = std::time::Instant::now();
            session.apply_event(TaskEvent::LastByteFlushed)?;
            if let Err(e) = finalize_target(
                self.storage.as_ref(),
                &config.destination,
                file_handle,
                actual_bytes,
            )
            .await
            {
                session.set_state(TaskState::FatalError);
                let _ = std::fs::remove_file(&config.destination);
                return Err(e);
            }
            session.apply_event(TaskEvent::DirectFinalize)?;
            return Ok(DownloadSummary {
                destination: config.destination,
                total_bytes: actual_bytes,
                final_state: session.state(),
                finalization_duration: finalize_start.elapsed(),
            });
        }

        let total_bytes = probe_res.total_bytes.unwrap_or(0);

        session.apply_event(TaskEvent::ProbeSucceeded)?;

        // Handle empty file case
        if total_bytes == 0 {
            if let Some(parent) = config.destination.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Err(e) = self.storage.allocate_sparse(&config.destination, 0).await {
                session.set_state(TaskState::FatalError);
                return Err(FetchTrekError::Storage(e));
            }
            session.apply_event(TaskEvent::SparseCreated)?;
            session.apply_event(TaskEvent::LastByteFlushed)?;
            if let Err(e) = self.storage.finalize_file(&config.destination, 0).await {
                session.set_state(TaskState::FatalError);
                return Err(FetchTrekError::Storage(e));
            }
            session.apply_event(TaskEvent::DirectFinalize)?;
            return Ok(DownloadSummary {
                destination: config.destination,
                total_bytes: 0,
                final_state: TaskState::Completed,
                finalization_duration: std::time::Duration::ZERO,
            });
        }

        // Phase 2: Direct-to-Disk Pre-Allocation
        if let Some(parent) = config.destination.parent() {
            let _ = std::fs::create_dir_all(parent);
        }

        if let Err(e) = self
            .storage
            .allocate_sparse(&config.destination, total_bytes)
            .await
        {
            session.set_state(TaskState::FatalError);
            let _ = std::fs::remove_file(&config.destination);
            return Err(FetchTrekError::Storage(e));
        }

        session.apply_event(TaskEvent::SparseCreated)?;

        // Partition segments and delegate concurrent workers to shared engine
        let total_range = ByteRange::new(0, total_bytes - 1);
        let scheduler = Arc::new(SegmentScheduler::new(total_range));
        let num_connections = config.connections.max(1);
        let _ = scheduler.split_initial(num_connections);

        let file_handle = match self.storage.open_handle(&config.destination).await {
            Ok(h) => h,
            Err(e) => {
                session.set_state(TaskState::FatalError);
                let _ = std::fs::remove_file(&config.destination);
                return Err(FetchTrekError::Storage(e));
            }
        };

        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let counters = TransferCounters {
            bytes_received: Arc::new(AtomicU64::new(0)),
            bytes_committed: Arc::clone(&session.bytes_ingested),
            active_connections: Arc::clone(&session.active_connections),
        };
        if let Err(e) = execute_segmented_transfer_with_handle(
            Arc::clone(&self.transport),
            Arc::clone(&self.storage),
            Arc::clone(&self.slab_pool),
            scheduler,
            config.url.clone(),
            config.destination.clone(),
            config.context.clone(),
            num_connections,
            config.min_split_size,
            config.rate_limiter.clone(),
            counters,
            cancel_rx,
            file_handle.as_ref(),
        )
        .await
        {
            drop(file_handle);
            session.set_state(TaskState::FatalError);
            let _ = std::fs::remove_file(&config.destination);
            return Err(e);
        }

        // Phase 4: Instant Finalization
        let finalize_start = std::time::Instant::now();
        session.apply_event(TaskEvent::LastByteFlushed)?;

        if let Err(e) = finalize_target(
            self.storage.as_ref(),
            &config.destination,
            file_handle,
            total_bytes,
        )
        .await
        {
            session.set_state(TaskState::FatalError);
            let _ = std::fs::remove_file(&config.destination);
            return Err(e);
        }

        session.apply_event(TaskEvent::DirectFinalize)?;
        let finalization_duration = finalize_start.elapsed();

        Ok(DownloadSummary {
            destination: config.destination,
            total_bytes,
            final_state: session.state(),
            finalization_duration,
        })
    }
}
