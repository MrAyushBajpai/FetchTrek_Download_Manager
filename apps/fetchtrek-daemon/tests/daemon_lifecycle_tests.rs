use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fetchtrek_daemon::{DaemonConfig, DaemonEngine};
use fetchtrek_ipc::{
    decode_response, encode_request, endpoint_with_name, IpcClient, IpcRequest, IpcResponse,
    MessageType,
};
use fetchtrek_persistence::{Database, NewTask, TaskSegmentRecord};
use fetchtrek_types::TaskState;

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "fetchtrek_daemon_test_{}_{}_{}",
            prefix,
            std::process::id(),
            timestamp
        ));
        let _ = std::fs::create_dir_all(&path);
        Self { path }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[tokio::test]
async fn test_daemon_startup_and_recovery() {
    let temp_dir = TempDirGuard::new("startup_recovery");
    let db_path = temp_dir.path.join("fetchtrek.db");

    // 1. Seed database with active interrupted tasks prior to daemon start
    let task_id = {
        let db = Database::open(&db_path).expect("open test database failed");

        let mut new_task = NewTask::new(
            "uuid-daemon-rec-001",
            "https://example.com/test.iso",
            temp_dir.path.join("test.iso").to_string_lossy(),
            "test.iso",
            "https",
            10_000_000,
        );
        new_task.status = TaskState::Transferring;
        new_task.downloaded_bytes = 1_000_000;

        let id = db.create_task(&new_task).expect("create_task failed");
        let seg0 = TaskSegmentRecord::new(id, 0, 0, 4_999_999, 100_000, 1);
        let seg1 = TaskSegmentRecord::new(id, 1, 5_000_000, 9_999_999, 5_100_000, 1);
        db.save_segments(id, &[seg0, seg1])
            .expect("save_segments failed");

        id
        // Drop db abruptly simulating daemon kill/crash
    };

    // 2. Boot DaemonEngine and measure startup latency
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_rec_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(unique_endpoint);

    let start_instant = Instant::now();
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");
    let startup_elapsed = start_instant.elapsed();

    // Verify startup completes in < 500ms
    assert!(
        startup_elapsed < Duration::from_millis(500),
        "Daemon startup took {:?}, exceeding 500ms threshold",
        startup_elapsed
    );

    // 3. Verify task is restored to TaskState::Paused
    let task = engine
        .get_task_by_id(task_id)
        .expect("query task failed")
        .expect("task not found");
    assert_eq!(task.status, TaskState::Paused);

    // 4. Verify database passes quick_check
    engine
        .quick_check()
        .expect("database quick_check failed after daemon startup");

    // Clean up
    engine.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn test_daemon_ipc_ping_pong_loopback() {
    let temp_dir = TempDirGuard::new("ping_pong");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_ping_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");

    // Connect client
    let mut client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("IpcClient::connect failed");

    // Send Ping request and measure response latency
    let correlation_id = 999;
    let request_frame =
        encode_request(&IpcRequest::Ping, correlation_id).expect("encode ping request failed");

    let ping_start = Instant::now();
    client
        .write_frame(&request_frame)
        .await
        .expect("write ping frame failed");

    // Read until response frame is received (filter out any 10 Hz telemetry events)
    let response_frame = tokio::time::timeout(Duration::from_millis(2000), async {
        loop {
            let frame = client
                .read_frame()
                .await
                .expect("read response frame failed");
            if frame.header.message_type == MessageType::Response.as_u8() {
                break frame;
            }
        }
    })
    .await
    .expect("ping response timed out");
    let ping_elapsed = ping_start.elapsed();

    let (response, resp_corr) = decode_response(&response_frame).expect("decode response failed");
    assert_eq!(response, IpcResponse::Pong);
    assert_eq!(resp_corr, correlation_id);

    // Latency invariant: < 100ms (generous margin over local loopback < 1ms)
    assert!(
        ping_elapsed < Duration::from_millis(100),
        "Ping-pong round trip took {:?}, exceeding 100ms threshold",
        ping_elapsed
    );

    engine.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn test_daemon_graceful_shutdown() {
    let temp_dir = TempDirGuard::new("graceful_shutdown");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_shut_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");

    // Connect an active client
    let mut client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("IpcClient::connect failed");

    // Initiate graceful shutdown and measure elapsed time
    let shutdown_start = Instant::now();
    engine.shutdown().await.expect("engine.shutdown failed");
    let shutdown_elapsed = shutdown_start.elapsed();

    // Verify shutdown completes in < 500ms
    assert!(
        shutdown_elapsed < Duration::from_millis(500),
        "Daemon shutdown took {:?}, exceeding 500ms threshold",
        shutdown_elapsed
    );

    // Client connection should read EOF / connection closed
    let client_read = tokio::time::timeout(Duration::from_millis(1000), client.read_frame()).await;
    assert!(
        client_read.is_err() || client_read.unwrap().is_err(),
        "Client should encounter disconnected stream upon daemon shutdown"
    );

    // Database WAL should be cleanly checkpointed; reopening succeeds and passes quick_check
    let reopened_db = Database::open(temp_dir.path.join("fetchtrek.db")).expect("reopen db failed");
    reopened_db
        .quick_check()
        .expect("quick_check failed on post-shutdown database");
}

async fn send_ipc_request(
    client: &mut fetchtrek_ipc::IpcStream,
    req: &IpcRequest,
    corr: u32,
) -> IpcResponse {
    let frame = encode_request(req, corr).expect("encode request");
    client.write_frame(&frame).await.expect("write frame");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let resp_frame = client.read_frame().await.expect("read frame");
            if resp_frame.header.message_type == MessageType::Response.as_u8() {
                let (resp, resp_corr) = decode_response(&resp_frame).expect("decode response");
                if resp_corr == corr {
                    return resp;
                }
            }
        }
    })
    .await
    .expect("IPC response timed out")
}

#[tokio::test]
async fn test_ipc_cancel_remove_and_readd_does_not_resurrect_task() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let port = listener.local_addr().unwrap().port();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        let payload = vec![0xCDu8; 4096];
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                Ok((mut socket, _)) = listener.accept() => {
                    let body = payload.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let n = socket.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        if req.starts_with("HEAD ") {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = socket.write_all(hdr.as_bytes()).await;
                        } else {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = socket.write_all(hdr.as_bytes()).await;
                            let _ = socket.write_all(&body).await;
                        }
                        let _ = socket.shutdown().await;
                    });
                }
            }
        }
    });

    let temp_dir = TempDirGuard::new("ipc_remove_readd");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_remove_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");

    let mut client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("IpcClient::connect failed");

    let url = format!("http://127.0.0.1:{port}/archive.dat");
    let downloads_dir = temp_dir.path.join("Downloads");
    std::fs::create_dir_all(&downloads_dir).expect("create Downloads dir");

    let first_id = match send_ipc_request(
        &mut client,
        &IpcRequest::AddTask {
            url: url.clone(),
            destination_path: Some(downloads_dir.to_string_lossy().to_string()),
            filename: Some("archive.dat".to_string()),
            connections: Some(1),
            headers: None,
            cookies: None,
            user_agent: None,
            referer: None,
        },
        1,
    )
    .await
    {
        IpcResponse::TaskCreated { task_id, .. } => task_id,
        other => panic!("Expected TaskCreated, got {other:?}"),
    };

    // Wait briefly so task finishes or settles before user removes it
    tokio::time::sleep(Duration::from_millis(120)).await;

    let cancel_resp = send_ipc_request(
        &mut client,
        &IpcRequest::CancelTask {
            task_id: first_id,
            delete_file: false,
        },
        2,
    )
    .await;
    assert_eq!(
        cancel_resp,
        IpcResponse::TaskCancelled { task_id: first_id }
    );

    match send_ipc_request(
        &mut client,
        &IpcRequest::ListTasks {
            status_filter: None,
        },
        3,
    )
    .await
    {
        IpcResponse::TaskList { tasks } => {
            assert!(
                tasks.is_empty(),
                "Removed task must be absent from TaskList immediately after CancelTask"
            );
        }
        other => panic!("Expected TaskList, got {other:?}"),
    }

    let second_id = match send_ipc_request(
        &mut client,
        &IpcRequest::AddTask {
            url,
            destination_path: Some(downloads_dir.to_string_lossy().to_string()),
            filename: Some("archive.dat".to_string()),
            connections: Some(1),
            headers: None,
            cookies: None,
            user_agent: None,
            referer: None,
        },
        4,
    )
    .await
    {
        IpcResponse::TaskCreated { task_id, .. } => task_id,
        other => panic!("Expected second TaskCreated, got {other:?}"),
    };

    match send_ipc_request(
        &mut client,
        &IpcRequest::ListTasks {
            status_filter: None,
        },
        5,
    )
    .await
    {
        IpcResponse::TaskList { tasks } => {
            assert_eq!(
                tasks.len(),
                1,
                "Re-adding link after removal must list only the new task, not resurrect removed rows"
            );
            assert_eq!(tasks[0].id, second_id);
            assert_ne!(tasks[0].status, TaskState::FatalError);
        }
        other => panic!("Expected TaskList, got {other:?}"),
    }

    let _ = stop_tx.send(());
    engine.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn test_daemon_ipc_set_speed_limit_updates_limiter() {
    let temp_dir = TempDirGuard::new("ipc_speed_limit");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_limit_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");

    let mut client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("IpcClient::connect failed");

    let limit = 5 * 1024 * 1024;
    let resp = send_ipc_request(
        &mut client,
        &IpcRequest::SetSpeedLimit {
            bytes_per_sec: limit,
        },
        10,
    )
    .await;
    assert_eq!(
        resp,
        IpcResponse::SpeedLimitUpdated {
            bytes_per_sec: limit
        }
    );
    assert_eq!(engine.limiter.current_rate_limit(), limit);

    let reset = send_ipc_request(
        &mut client,
        &IpcRequest::SetSpeedLimit { bytes_per_sec: 0 },
        11,
    )
    .await;
    assert_eq!(reset, IpcResponse::SpeedLimitUpdated { bytes_per_sec: 0 });
    assert!(engine.limiter.is_unlimited());

    engine.shutdown().await.expect("daemon shutdown failed");
}
