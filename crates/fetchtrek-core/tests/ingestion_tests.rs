use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use fetchtrek_core::{
    ByteStream, DownloadConfig, DownloadCoordinator, NetworkTransport, ProbeResult, SessionContext,
};
use fetchtrek_storage::{AsyncStorage, PositionalStorage, SlabPool};
use fetchtrek_types::{ByteRange, NetworkError, TaskState};
use tokio::io::AsyncWriteExt;

struct TempFileGuard {
    path: PathBuf,
}

impl TempFileGuard {
    fn new(name: &str) -> Self {
        let mut path = std::env::temp_dir();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let unique = format!(
            "fetchtrek_ingest_{}_{}_{}.bin",
            std::process::id(),
            timestamp,
            name
        );
        path.push(unique);
        Self { path }
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

struct MockTransport {
    payload: Arc<Vec<u8>>,
    slow_threshold: Option<u64>,
    slow_chunk_delay: Duration,
    slow_chunk_size: usize,
}

impl MockTransport {
    fn new_fast(payload: Arc<Vec<u8>>) -> Self {
        Self {
            payload,
            slow_threshold: None,
            slow_chunk_delay: Duration::ZERO,
            slow_chunk_size: 64 * 1024,
        }
    }

    fn new_unbalanced(
        payload: Arc<Vec<u8>>,
        slow_threshold: u64,
        slow_chunk_delay: Duration,
        slow_chunk_size: usize,
    ) -> Self {
        Self {
            payload,
            slow_threshold: Some(slow_threshold),
            slow_chunk_delay,
            slow_chunk_size,
        }
    }
}

#[async_trait]
impl NetworkTransport for MockTransport {
    async fn probe(
        &self,
        _url: &str,
        _context: &SessionContext,
    ) -> Result<ProbeResult, NetworkError> {
        Ok(ProbeResult {
            total_bytes: Some(self.payload.len() as u64),
            supports_ranges: true,
            etag: Some("\"mock-etag-parity\"".to_string()),
            mime_type: Some("application/octet-stream".to_string()),
            suggested_filename: Some("payload.bin".to_string()),
        })
    }

    async fn open_range_stream(
        &self,
        _url: &str,
        range: ByteRange,
        _context: &SessionContext,
    ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
        let start = range.start as usize;
        let end = range.end as usize;

        if start >= self.payload.len() || start > end {
            return Err(NetworkError::NoRangeSupport);
        }

        let slice_end = (end + 1).min(self.payload.len());
        let data = self.payload[start..slice_end].to_vec();

        // Slow down only initial segments beyond threshold; stolen segments run fast
        let is_slow = self
            .slow_threshold
            .map(|thresh| range.start >= thresh && range.len() >= 1024 * 1024)
            .unwrap_or(false);

        if is_slow && self.slow_chunk_delay > Duration::ZERO {
            let (mut writer, reader) = tokio::io::duplex(64 * 1024);
            let delay = self.slow_chunk_delay;
            let chunk_size = self.slow_chunk_size;

            tokio::spawn(async move {
                let mut offset = 0;
                while offset < data.len() {
                    tokio::time::sleep(delay).await;
                    let len = (data.len() - offset).min(chunk_size);
                    if writer.write_all(&data[offset..offset + len]).await.is_err() {
                        break;
                    }
                    offset += len;
                }
            });

            Ok(Box::pin(reader))
        } else {
            Ok(Box::pin(std::io::Cursor::new(data)))
        }
    }
}

#[tokio::test]
async fn test_multi_connection_parallel_ingestion() {
    const PAYLOAD_SIZE: usize = 4 * 1024 * 1024; // 4 MiB
    let payload: Arc<Vec<u8>> = Arc::new(
        (0..PAYLOAD_SIZE)
            .map(|i| ((i * 31 + 7) & 0xFF) as u8)
            .collect(),
    );

    let transport = Arc::new(MockTransport::new_fast(Arc::clone(&payload)));
    let storage: Arc<dyn AsyncStorage> = Arc::new(PositionalStorage::new());
    let slab_pool = SlabPool::new();

    let coordinator = DownloadCoordinator::new(transport, storage, slab_pool);
    let temp_guard = TempFileGuard::new("parallel_4conn");

    let config = DownloadConfig::new("https://fetchtrek.local/test.bin", &temp_guard.path)
        .with_connections(4)
        .with_min_split_size(64 * 1024);

    let summary = coordinator
        .download(config)
        .await
        .expect("download must succeed");

    assert_eq!(summary.total_bytes, PAYLOAD_SIZE as u64);
    assert_eq!(summary.final_state, TaskState::Completed);
    assert_eq!(coordinator.state(), TaskState::Completed);
    assert_eq!(coordinator.bytes_ingested(), PAYLOAD_SIZE as u64);

    // Verify bit-for-bit parity
    let file_data = std::fs::read(&temp_guard.path).expect("downloaded file must exist");
    assert_eq!(file_data.len(), PAYLOAD_SIZE);
    assert_eq!(file_data, *payload, "Contents must match byte-for-byte");
}

#[tokio::test]
async fn test_backpressure_and_work_stealing_integration() {
    const PAYLOAD_SIZE: usize = 4 * 1024 * 1024; // 4 MiB
    let payload: Arc<Vec<u8>> = Arc::new(
        (0..PAYLOAD_SIZE)
            .map(|i| (((i.wrapping_mul(17)) ^ 0xAA) & 0xFF) as u8)
            .collect(),
    );

    // Connection 0 is fast (< 1 MiB); connections 1..4 (>= 1 MiB) are throttled with 5ms delays
    let transport = Arc::new(MockTransport::new_unbalanced(
        Arc::clone(&payload),
        1024 * 1024,
        Duration::from_millis(5),
        16 * 1024,
    ));
    let storage: Arc<dyn AsyncStorage> = Arc::new(PositionalStorage::new());
    let slab_pool = SlabPool::new();

    let coordinator = DownloadCoordinator::new(transport, storage, slab_pool);
    let temp_guard = TempFileGuard::new("stealing_unbalanced");

    let config = DownloadConfig::new("https://fetchtrek.local/unbalanced.bin", &temp_guard.path)
        .with_connections(4)
        .with_min_split_size(64 * 1024);

    let summary = coordinator
        .download(config)
        .await
        .expect("unbalanced download must succeed with work-stealing");

    assert_eq!(summary.total_bytes, PAYLOAD_SIZE as u64);
    assert_eq!(summary.final_state, TaskState::Completed);
    assert_eq!(coordinator.state(), TaskState::Completed);

    // Verify zero missing ranges and exact byte-for-byte parity
    let file_data = std::fs::read(&temp_guard.path).expect("downloaded file must exist");
    assert_eq!(file_data.len(), PAYLOAD_SIZE);
    assert_eq!(
        file_data, *payload,
        "Zero corrupted offsets and bit-for-bit parity under dynamic work stealing"
    );
}

#[tokio::test]
async fn test_abort_cleanly_on_probe_failure() {
    struct FailingTransport;
    #[async_trait]
    impl NetworkTransport for FailingTransport {
        async fn probe(
            &self,
            _url: &str,
            _context: &SessionContext,
        ) -> Result<ProbeResult, NetworkError> {
            Err(NetworkError::AccessDenied)
        }
        async fn open_range_stream(
            &self,
            _url: &str,
            _range: ByteRange,
            _context: &SessionContext,
        ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
            Err(NetworkError::AccessDenied)
        }
    }

    let storage: Arc<dyn AsyncStorage> = Arc::new(PositionalStorage::new());
    let slab_pool = SlabPool::new();
    let coordinator = DownloadCoordinator::new(Arc::new(FailingTransport), storage, slab_pool);
    let temp_guard = TempFileGuard::new("probe_fail");

    let config = DownloadConfig::new("https://fetchtrek.local/403.bin", &temp_guard.path);
    let err = coordinator.download(config).await.unwrap_err();

    assert_eq!(coordinator.state(), TaskState::FatalError);
    assert!(
        !temp_guard.path.exists(),
        "File must not be created on probe failure"
    );
    assert!(matches!(
        err,
        fetchtrek_types::FetchTrekError::Network(NetworkError::AccessDenied)
    ));
}

#[tokio::test]
async fn test_segmented_failure_releases_file_handle_and_aborts_siblings() {
    struct PartialFailTransport {
        stalled_writers: std::sync::Mutex<Vec<tokio::io::DuplexStream>>,
    }
    #[async_trait]
    impl NetworkTransport for PartialFailTransport {
        async fn probe(
            &self,
            _url: &str,
            _context: &SessionContext,
        ) -> Result<ProbeResult, NetworkError> {
            Ok(ProbeResult {
                total_bytes: Some(1024 * 1024),
                supports_ranges: true,
                etag: None,
                mime_type: Some("application/octet-stream".into()),
                suggested_filename: Some("fail_abort.bin".into()),
            })
        }

        async fn open_range_stream(
            &self,
            _url: &str,
            range: ByteRange,
            _context: &SessionContext,
        ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
            if range.start == 0 {
                // Keep sibling stream stalled indefinitely until aborted on sibling error
                let (writer, reader) = tokio::io::duplex(1024);
                self.stalled_writers.lock().unwrap().push(writer);
                Ok(Box::pin(reader))
            } else {
                Err(NetworkError::ConnectionReset)
            }
        }
    }

    let storage: Arc<dyn AsyncStorage> = Arc::new(PositionalStorage::new());
    let slab_pool = SlabPool::new();
    let coordinator = DownloadCoordinator::new(
        Arc::new(PartialFailTransport {
            stalled_writers: std::sync::Mutex::new(Vec::new()),
        }),
        storage,
        Arc::clone(&slab_pool),
    );
    let temp_guard = TempFileGuard::new("partial_fail_abort");

    let config = DownloadConfig::new("https://fetchtrek.local/partial_fail.bin", &temp_guard.path)
        .with_connections(4)
        .with_min_split_size(64 * 1024);
    let err = coordinator.download(config).await.unwrap_err();

    assert!(matches!(
        err,
        fetchtrek_types::FetchTrekError::Network(NetworkError::ConnectionReset)
    ));
    assert_eq!(coordinator.state(), TaskState::FatalError);
    assert!(
        !temp_guard.path.exists(),
        "Sibling workers and cached file handle must be dropped so cleanup succeeds immediately"
    );
}

#[tokio::test]
async fn test_fallback_when_open_handle_returns_none() {
    struct NoHandleStorage(PositionalStorage);

    #[async_trait]
    impl AsyncStorage for NoHandleStorage {
        async fn allocate_sparse(
            &self,
            destination: &std::path::Path,
            total_bytes: u64,
        ) -> Result<(), fetchtrek_types::StorageError> {
            self.0.allocate_sparse(destination, total_bytes).await
        }

        async fn write_positional(
            &self,
            destination: &std::path::Path,
            offset: u64,
            buffer: fetchtrek_storage::LeasedSlab,
        ) -> Result<usize, fetchtrek_types::StorageError> {
            self.0.write_positional(destination, offset, buffer).await
        }

        async fn sync_data(
            &self,
            destination: &std::path::Path,
        ) -> Result<(), fetchtrek_types::StorageError> {
            self.0.sync_data(destination).await
        }

        async fn finalize_file(
            &self,
            destination: &std::path::Path,
            expected_bytes: u64,
        ) -> Result<(), fetchtrek_types::StorageError> {
            self.0.finalize_file(destination, expected_bytes).await
        }
    }

    let payload: Arc<Vec<u8>> = Arc::new((0..256 * 1024).map(|i| (i & 0xFF) as u8).collect());
    let coordinator = DownloadCoordinator::new(
        Arc::new(MockTransport::new_fast(Arc::clone(&payload))),
        Arc::new(NoHandleStorage(PositionalStorage::new())),
        SlabPool::new(),
    );
    let temp_guard = TempFileGuard::new("no_handle_fallback");
    let config = DownloadConfig::new("https://fetchtrek.local/fallback.bin", &temp_guard.path)
        .with_connections(2);

    let summary = coordinator
        .download(config)
        .await
        .expect("fallback download");
    assert_eq!(summary.total_bytes, payload.len() as u64);
    assert_eq!(std::fs::read(&temp_guard.path).unwrap(), *payload);
}

#[tokio::test]
async fn test_single_stream_transfer_and_failure_cleanup_via_handle() {
    struct SingleStreamTransport {
        payload: Vec<u8>,
        fail_mid_stream: bool,
    }
    #[async_trait]
    impl NetworkTransport for SingleStreamTransport {
        async fn probe(
            &self,
            _url: &str,
            _context: &SessionContext,
        ) -> Result<ProbeResult, NetworkError> {
            Ok(ProbeResult {
                total_bytes: None,
                supports_ranges: false,
                etag: None,
                mime_type: Some("application/octet-stream".into()),
                suggested_filename: Some("single.bin".into()),
            })
        }

        async fn open_range_stream(
            &self,
            _url: &str,
            _range: ByteRange,
            _context: &SessionContext,
        ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
            Err(NetworkError::NoRangeSupport)
        }

        async fn open_stream(
            &self,
            _url: &str,
            _context: &SessionContext,
        ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
            if !self.fail_mid_stream {
                return Ok(Box::pin(std::io::Cursor::new(self.payload.clone())));
            }

            struct FailingAfterChunkStream {
                chunk: Vec<u8>,
                sent: bool,
            }
            impl tokio::io::AsyncRead for FailingAfterChunkStream {
                fn poll_read(
                    mut self: Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                    buf: &mut tokio::io::ReadBuf<'_>,
                ) -> std::task::Poll<std::io::Result<()>> {
                    if !self.sent {
                        self.sent = true;
                        let n = self.chunk.len().min(buf.remaining());
                        buf.put_slice(&self.chunk[..n]);
                        std::task::Poll::Ready(Ok(()))
                    } else {
                        std::task::Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::ConnectionReset,
                            "simulated single stream reset",
                        )))
                    }
                }
            }
            Ok(Box::pin(FailingAfterChunkStream {
                chunk: self.payload[..1024].to_vec(),
                sent: false,
            }))
        }
    }

    let payload: Vec<u8> = (0..128 * 1024).map(|i| ((i * 19) & 0xFF) as u8).collect();
    let ok_coord = DownloadCoordinator::new(
        Arc::new(SingleStreamTransport {
            payload: payload.clone(),
            fail_mid_stream: false,
        }),
        Arc::new(PositionalStorage::new()),
        SlabPool::new(),
    );
    let ok_guard = TempFileGuard::new("single_ok");
    let renamed_guard = TempFileGuard::new("single_ok_renamed");
    let summary = ok_coord
        .download(DownloadConfig::new(
            "https://fetchtrek.local/single.bin",
            &ok_guard.path,
        ))
        .await
        .expect("single stream ok");
    assert_eq!(summary.total_bytes, payload.len() as u64);
    std::fs::rename(&ok_guard.path, &renamed_guard.path)
        .expect("rename right after single-stream finalize must succeed on Windows");
    assert_eq!(std::fs::read(&renamed_guard.path).unwrap(), payload);

    let fail_coord = DownloadCoordinator::new(
        Arc::new(SingleStreamTransport {
            payload,
            fail_mid_stream: true,
        }),
        Arc::new(PositionalStorage::new()),
        SlabPool::new(),
    );
    let fail_guard = TempFileGuard::new("single_fail");
    let err = fail_coord
        .download(DownloadConfig::new(
            "https://fetchtrek.local/single_fail.bin",
            &fail_guard.path,
        ))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        fetchtrek_types::FetchTrekError::Network(NetworkError::SocketTimeout)
    ));
    assert!(
        !fail_guard.path.exists(),
        "Single-stream failure must release open handle so file removal succeeds immediately"
    );
}

#[tokio::test]
async fn test_segmented_retry_resumes_from_committed_cursor_on_transient_faults() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct TransientFaultTransport {
        payload: Arc<Vec<u8>>,
        zero_range_attempts: AtomicUsize,
        resumed_seg0_at_64k: AtomicBool,
    }

    #[async_trait]
    impl NetworkTransport for TransientFaultTransport {
        async fn probe(
            &self,
            _url: &str,
            _context: &SessionContext,
        ) -> Result<ProbeResult, NetworkError> {
            Ok(ProbeResult {
                total_bytes: Some(self.payload.len() as u64),
                supports_ranges: true,
                etag: None,
                mime_type: Some("application/octet-stream".into()),
                suggested_filename: Some("retry_seg.bin".into()),
            })
        }

        async fn open_range_stream(
            &self,
            _url: &str,
            range: ByteRange,
            _context: &SessionContext,
        ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
            let start = range.start as usize;
            let end = (range.end as usize + 1).min(self.payload.len());

            if range.start == 0 {
                let attempt = self.zero_range_attempts.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    return Err(NetworkError::RateLimited);
                }
                if attempt == 1 {
                    return Err(NetworkError::GatewayTimeout);
                }
                if attempt == 2 {
                    // Deliver first 64 KiB then drop mid-stream so coordinator resumes from cursor
                    let partial_end = (start + 64 * 1024).min(end);
                    return Ok(Box::pin(std::io::Cursor::new(
                        self.payload[start..partial_end].to_vec(),
                    )));
                }
            } else if range.start == 64 * 1024 {
                self.resumed_seg0_at_64k.store(true, Ordering::SeqCst);
            }

            Ok(Box::pin(std::io::Cursor::new(
                self.payload[start..end].to_vec(),
            )))
        }
    }

    let payload: Arc<Vec<u8>> = Arc::new(
        (0..512 * 1024)
            .map(|i| ((i * 29 + 3) & 0xFF) as u8)
            .collect(),
    );
    let transport = Arc::new(TransientFaultTransport {
        payload: Arc::clone(&payload),
        zero_range_attempts: AtomicUsize::new(0),
        resumed_seg0_at_64k: AtomicBool::new(false),
    });
    let coordinator = DownloadCoordinator::new(
        transport.clone(),
        Arc::new(PositionalStorage::new()),
        SlabPool::new(),
    );
    let temp_guard = TempFileGuard::new("seg_retry_resume");
    let config = DownloadConfig::new("https://fetchtrek.local/retry_seg.bin", &temp_guard.path)
        .with_connections(4)
        .with_min_split_size(64 * 1024);

    let summary = coordinator
        .download(config)
        .await
        .expect("transient segment errors and mid-stream drop must recover automatically");
    assert_eq!(summary.total_bytes, payload.len() as u64);
    assert_eq!(summary.final_state, TaskState::Completed);
    assert_eq!(
        transport.zero_range_attempts.load(Ordering::SeqCst),
        3,
        "segment 0 must attempt initial tries then recover without re-requesting offset 0 after partial progress"
    );
    assert!(
        transport.resumed_seg0_at_64k.load(Ordering::SeqCst),
        "retry after partial flush must resume from committed cursor at 64 KiB"
    );
    assert_eq!(std::fs::read(&temp_guard.path).unwrap(), *payload);
}

#[tokio::test]
async fn test_single_stream_retries_transient_open_failure() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FlakyOpenSingleTransport {
        payload: Vec<u8>,
        open_attempts: AtomicUsize,
    }

    #[async_trait]
    impl NetworkTransport for FlakyOpenSingleTransport {
        async fn probe(
            &self,
            _url: &str,
            _context: &SessionContext,
        ) -> Result<ProbeResult, NetworkError> {
            Ok(ProbeResult {
                total_bytes: None,
                supports_ranges: false,
                etag: None,
                mime_type: Some("application/octet-stream".into()),
                suggested_filename: Some("single_retry.bin".into()),
            })
        }

        async fn open_range_stream(
            &self,
            _url: &str,
            _range: ByteRange,
            _context: &SessionContext,
        ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
            Err(NetworkError::NoRangeSupport)
        }

        async fn open_stream(
            &self,
            _url: &str,
            _context: &SessionContext,
        ) -> Result<Pin<Box<dyn ByteStream>>, NetworkError> {
            let attempt = self.open_attempts.fetch_add(1, Ordering::SeqCst);
            if attempt < 2 {
                return Err(NetworkError::ConnectionReset);
            }
            Ok(Box::pin(std::io::Cursor::new(self.payload.clone())))
        }
    }

    let payload: Vec<u8> = (0..64 * 1024).map(|i| ((i * 13) & 0xFF) as u8).collect();
    let transport = Arc::new(FlakyOpenSingleTransport {
        payload: payload.clone(),
        open_attempts: AtomicUsize::new(0),
    });
    let coordinator = DownloadCoordinator::new(
        transport.clone(),
        Arc::new(PositionalStorage::new()),
        SlabPool::new(),
    );
    let temp_guard = TempFileGuard::new("single_open_retry");
    let summary = coordinator
        .download(DownloadConfig::new(
            "https://fetchtrek.local/single_retry.bin",
            &temp_guard.path,
        ))
        .await
        .expect("transient open_stream errors must retry cleanly");

    assert_eq!(summary.total_bytes, payload.len() as u64);
    assert_eq!(transport.open_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(std::fs::read(&temp_guard.path).unwrap(), payload);
}
