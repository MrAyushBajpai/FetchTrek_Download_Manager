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

    let cold_config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);

    // Cold shutdown includes first-run SQLite DDL WAL sync and spawn_blocking thread startup.
    let cold_engine = DaemonEngine::start(cold_config)
        .await
        .expect("cold DaemonEngine::start failed");
    let mut cold_client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("cold IpcClient::connect failed");

    let cold_shutdown_start = Instant::now();
    cold_engine
        .shutdown()
        .await
        .expect("cold engine.shutdown failed");
    let cold_shutdown_elapsed = cold_shutdown_start.elapsed();
    assert!(
        cold_shutdown_elapsed < Duration::from_millis(2000),
        "Cold daemon shutdown took {:?}, exceeding 2000ms hang threshold",
        cold_shutdown_elapsed
    );

    let cold_read =
        tokio::time::timeout(Duration::from_millis(1000), cold_client.read_frame()).await;
    assert!(
        cold_read.is_err() || cold_read.unwrap().is_err(),
        "Client should encounter disconnected stream upon cold daemon shutdown"
    );
    drop(cold_client);

    // Warm shutdown on the same initialized DB/pool enforces the strict steady-state SLO (< 500ms release).
    let warm_endpoint = format!("{unique_endpoint}_warm");
    let warm_config = DaemonConfig::new(&temp_dir.path).with_endpoint(&warm_endpoint);
    let engine = DaemonEngine::start(warm_config)
        .await
        .expect("DaemonEngine::start failed");
    let mut client = IpcClient::connect(&warm_endpoint)
        .await
        .expect("IpcClient::connect failed");

    let shutdown_start = Instant::now();
    engine.shutdown().await.expect("engine.shutdown failed");
    let shutdown_elapsed = shutdown_start.elapsed();

    #[cfg(not(debug_assertions))]
    assert!(
        shutdown_elapsed < Duration::from_millis(500),
        "Warm daemon shutdown took {:?}, exceeding 500ms threshold",
        shutdown_elapsed
    );
    #[cfg(debug_assertions)]
    assert!(
        shutdown_elapsed < Duration::from_millis(2000),
        "Warm daemon shutdown (debug) took {:?}, exceeding 2000ms hang threshold",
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

#[tokio::test]
async fn test_daemon_ipc_update_config_wires_runtime_settings() {
    use std::sync::atomic::Ordering;

    let temp_dir = TempDirGuard::new("ipc_update_config");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_cfg_{}_{}",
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

    let resp = send_ipc_request(
        &mut client,
        &IpcRequest::UpdateConfig {
            max_active_tasks: 9,
            cursor_rewind_kb: 128,
            sparse_preallocation: false,
            global_speed_limit_bps: 3 * 1024 * 1024,
            default_download_dir: Some(temp_dir.path.join("custom_dl").to_string_lossy().into()),
            organization_mode: fetchtrek_types::OrganizationMode::ByCategory,
        },
        21,
    )
    .await;
    assert_eq!(resp, IpcResponse::ConfigUpdated);
    assert_eq!(
        engine.controller.get_organization_config().mode,
        fetchtrek_types::OrganizationMode::ByCategory
    );
    assert_eq!(
        engine.controller.get_default_download_dir(),
        temp_dir.path.join("custom_dl")
    );
    assert_eq!(
        engine
            .controller
            .max_concurrent_tasks
            .load(Ordering::Acquire),
        9
    );
    assert_eq!(
        engine
            .controller
            .cursor_rewind_bytes
            .load(Ordering::Acquire),
        128 * 1024
    );
    assert!(!engine
        .controller
        .sparse_preallocation
        .load(Ordering::Acquire));
    assert_eq!(engine.limiter.current_rate_limit(), 3 * 1024 * 1024);

    engine.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn test_single_stream_fallback_for_unknown_length_and_non_range_servers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let temp_dir = TempDirGuard::new("single_stream_fallback");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_fallback_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let payload = vec![0xABu8; 70_000];
    let payload_srv = payload.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local http server");
    let port = listener.local_addr().unwrap().port();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    if let Ok((mut sock, _)) = accepted {
                        let body = payload_srv.clone();
                        tokio::spawn(async move {
                            let mut req_buf = [0u8; 2048];
                            let n = sock.read(&mut req_buf).await.unwrap_or(0);
                            let req = String::from_utf8_lossy(&req_buf[..n]);
                            let is_head = req.starts_with("HEAD ");
                            if req.contains("/unknown-len") {
                                if is_head {
                                    // Unknown Content-Length and no Accept-Ranges header
                                    let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n").await;
                                } else {
                                    let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await;
                                    let hdr = format!("{:X}\r\n", body.len());
                                    let _ = sock.write_all(hdr.as_bytes()).await;
                                    let _ = sock.write_all(&body).await;
                                    let _ = sock.write_all(b"\r\n0\r\n\r\n").await;
                                }
                            } else if is_head {
                                let hdr = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: none\r\nConnection: close\r\n\r\n", body.len());
                                let _ = sock.write_all(hdr.as_bytes()).await;
                            } else {
                                let hdr = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: none\r\nConnection: close\r\n\r\n", body.len());
                                let _ = sock.write_all(hdr.as_bytes()).await;
                                let _ = sock.write_all(&body).await;
                            }
                        });
                    }
                }
            }
        }
    });

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");
    let mut client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("IpcClient::connect failed");

    let downloads_dir = temp_dir.path.join("Downloads");
    std::fs::create_dir_all(&downloads_dir).unwrap();

    for (idx, path_seg, fname) in [
        (1, "unknown-len", "chunked_export.bin"),
        (2, "no-ranges", "single_stream.bin"),
    ] {
        let url = format!("http://127.0.0.1:{port}/{path_seg}");
        let resp = send_ipc_request(
            &mut client,
            &IpcRequest::AddTask {
                url,
                destination_path: Some(downloads_dir.to_string_lossy().to_string()),
                filename: Some(fname.to_string()),
                connections: Some(4),
                headers: None,
                cookies: None,
                user_agent: None,
                referer: None,
            },
            idx,
        )
        .await;
        assert!(matches!(resp, IpcResponse::TaskCreated { .. }));
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let IpcResponse::TaskList { tasks } = send_ipc_request(
            &mut client,
            &IpcRequest::ListTasks {
                status_filter: None,
            },
            99,
        )
        .await
        {
            if tasks.len() == 2 && tasks.iter().all(|t| t.status == TaskState::Completed) {
                assert_eq!(tasks[0].total_bytes, payload.len() as u64);
                assert_eq!(tasks[1].total_bytes, payload.len() as u64);
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "Single-stream fallback tasks did not complete in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(
        std::fs::read(downloads_dir.join("chunked_export.bin")).unwrap(),
        payload
    );
    assert_eq!(
        std::fs::read(downloads_dir.join("single_stream.bin")).unwrap(),
        payload
    );

    let _ = stop_tx.send(());
    engine.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn test_auth_session_persistence_and_failure_reason() {
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let temp_dir = TempDirGuard::new("auth_persist_and_err");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_daemon_test_auth_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let observed_headers: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let observed_srv = Arc::clone(&observed_headers);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind auth mock server");
    let port = listener.local_addr().unwrap().port();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    if let Ok((mut sock, _)) = accepted {
                        let log = Arc::clone(&observed_srv);
                        tokio::spawn(async move {
                            let mut buf = [0u8; 4096];
                            let n = sock.read(&mut buf).await.unwrap_or(0);
                            let req = String::from_utf8_lossy(&buf[..n]).to_string();
                            log.lock().unwrap().push(req.clone());
                            if req.contains("/fail-on-get") {
                                if req.starts_with("HEAD ") {
                                    let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n").await;
                                } else {
                                    let _ = sock.write_all(b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n").await;
                                }
                            } else if req.starts_with("HEAD ") {
                                let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\nAccept-Ranges: none\r\nConnection: close\r\n\r\n").await;
                            } else {
                                let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\nAccept-Ranges: none\r\nConnection: close\r\n\r\n0123456789ABCDEF").await;
                            }
                        });
                    }
                }
            }
        }
    });

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");
    let mut client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("IpcClient::connect failed");

    let downloads_dir = temp_dir.path.join("Downloads");
    std::fs::create_dir_all(&downloads_dir).unwrap();

    // Verify failure message is persisted and exposed on TaskSummary
    let fail_id = match send_ipc_request(
        &mut client,
        &IpcRequest::AddTask {
            url: format!("http://127.0.0.1:{port}/fail-on-get"),
            destination_path: Some(downloads_dir.to_string_lossy().to_string()),
            filename: Some("denied.bin".to_string()),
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

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let IpcResponse::TaskDetail { task } =
            send_ipc_request(&mut client, &IpcRequest::QueryTask { task_id: fail_id }, 2).await
        {
            if task.status == TaskState::Failed {
                assert!(
                    task.last_error
                        .as_deref()
                        .unwrap_or("")
                        .contains("Access denied")
                        || !task.last_error.as_deref().unwrap_or("").is_empty(),
                    "Failed task must capture diagnostic last_error: {:?}",
                    task.last_error
                );
                break;
            }
        }
        assert!(Instant::now() < deadline, "Failed task did not settle");
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Verify cookies/headers survive in-memory cache eviction (daemon restart scenario)
    let auth_id = match send_ipc_request(
        &mut client,
        &IpcRequest::AddTask {
            url: format!("http://127.0.0.1:{port}/auth-file"),
            destination_path: Some(downloads_dir.to_string_lossy().to_string()),
            filename: Some("secret.bin".to_string()),
            connections: Some(1),
            headers: Some(vec![("X-Custom-Token".to_string(), "tok-42".to_string())]),
            cookies: Some("session=abc123xyz".to_string()),
            user_agent: Some("FetchTrekTest/2.0".to_string()),
            referer: Some("https://portal.example/".to_string()),
        },
        3,
    )
    .await
    {
        IpcResponse::TaskCreated { task_id, .. } => task_id,
        other => panic!("Expected TaskCreated, got {other:?}"),
    };

    // Wait for initial completion then evict in-memory task_contexts & re-start task cleanly
    let deadline2 = Instant::now() + Duration::from_secs(5);
    loop {
        if let IpcResponse::TaskDetail { task } =
            send_ipc_request(&mut client, &IpcRequest::QueryTask { task_id: auth_id }, 4).await
        {
            if task.status == TaskState::Completed {
                break;
            }
        }
        assert!(Instant::now() < deadline2);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    observed_headers.lock().unwrap().clear();
    engine.controller.task_contexts.write().await.clear();
    engine
        .database
        .lock()
        .unwrap()
        .update_task_status(auth_id, TaskState::Paused)
        .unwrap();
    engine
        .controller
        .start_task(auth_id)
        .await
        .expect("resume after cache eviction");

    let deadline3 = Instant::now() + Duration::from_secs(5);
    loop {
        if let IpcResponse::TaskDetail { task } =
            send_ipc_request(&mut client, &IpcRequest::QueryTask { task_id: auth_id }, 5).await
        {
            if task.status == TaskState::Completed {
                break;
            }
        }
        assert!(Instant::now() < deadline3);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    let captured = observed_headers.lock().unwrap().join("\n---\n");
    assert!(
        captured.contains("session=abc123xyz"),
        "Vault cookie missing after context cache eviction: {captured}"
    );
    assert!(
        captured.contains("FetchTrekTest/2.0"),
        "Persisted User-Agent missing: {captured}"
    );
    assert!(
        captured.contains("https://portal.example/"),
        "Persisted Referer missing: {captured}"
    );
    assert!(
        captured.contains("x-custom-token: tok-42") || captured.contains("X-Custom-Token: tok-42"),
        "Persisted custom header missing: {captured}"
    );

    // Cancelling deletes vaulted secret cleanly
    let cred_key = engine
        .database
        .lock()
        .unwrap()
        .get_task_by_id(auth_id)
        .unwrap()
        .unwrap()
        .vault_cred_id
        .expect("vault_cred_id present");
    let _ = send_ipc_request(
        &mut client,
        &IpcRequest::CancelTask {
            task_id: auth_id,
            delete_file: true,
        },
        6,
    )
    .await;
    assert!(
        engine.vault.retrieve_secret(&cred_key).unwrap().is_none(),
        "CancelTask must purge vaulted session secret"
    );

    let _ = stop_tx.send(());
    engine.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn test_ipc_shutdown_notifies_and_default_download_dir_resolves() {
    let temp_dir = TempDirGuard::new("ipc_shutdown");
    let unique_endpoint = endpoint_with_name(&format!(
        "fetchtrek_test_shutdown_{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let default_cfg = DaemonConfig::default();
    assert_ne!(
        default_cfg.default_download_dir, default_cfg.data_dir,
        "DaemonConfig::default() must resolve user Downloads/configured folder instead of data_dir"
    );

    let config = DaemonConfig::new(&temp_dir.path).with_endpoint(&unique_endpoint);
    let engine = DaemonEngine::start(config)
        .await
        .expect("DaemonEngine::start failed");
    let mut client = IpcClient::connect(&unique_endpoint)
        .await
        .expect("IpcClient::connect failed");

    let wait_fut = tokio::time::timeout(Duration::from_secs(2), engine.wait_for_shutdown());
    let resp = send_ipc_request(&mut client, &IpcRequest::Shutdown, 99).await;
    assert_eq!(resp, IpcResponse::ShuttingDown);
    wait_fut
        .await
        .expect("wait_for_shutdown must resolve promptly after IpcRequest::Shutdown");

    engine.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn test_idle_daemon_suppresses_telemetry_until_active_and_emits_idle_transition() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let temp_dir = TempDirGuard::new("idle_telemetry_suppression");
    let unique_endpoint = endpoint_with_name(&format!(
        "ft_idle_tele_{}",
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

    // Phase 1: Idle daemon must emit 0 telemetry frames over 350ms (> 3x 10 Hz period).
    let idle_read = tokio::time::timeout(Duration::from_millis(350), client.read_frame()).await;
    assert!(
        idle_read.is_err(),
        "Idle daemon should emit zero telemetry frames, got {:?}",
        idle_read
    );

    // Phase 2: Start an active transfer spanning >200ms so telemetry wakes, streams, then returns idle.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let port = listener.local_addr().unwrap().port();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        let body = vec![0xABu8; 32 * 1024];
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                Ok((mut socket, _)) = listener.accept() => {
                    let data = body.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let n = socket.read(&mut buf).await.unwrap_or(0);
                        let req_str = String::from_utf8_lossy(&buf[..n]);
                        if req_str.starts_with("HEAD ") {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                                data.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                        } else {
                            let resp = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes 0-{}/{}\r\nConnection: close\r\n\r\n",
                                data.len(),
                                data.len() - 1,
                                data.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            // Hold stream open for 220ms before sending body so >= 1 active tick fires.
                            tokio::time::sleep(Duration::from_millis(220)).await;
                            let _ = socket.write_all(&data).await;
                        }
                    });
                }
            }
        }
    });

    let dest = temp_dir.path.join("idle_tele.bin");
    let resp = send_ipc_request(
        &mut client,
        &IpcRequest::AddTask {
            url: format!("http://127.0.0.1:{port}/idle_tele.bin"),
            destination_path: Some(dest.to_string_lossy().into_owned()),
            filename: Some("idle_tele.bin".into()),
            connections: Some(1),
            headers: None,
            cookies: None,
            user_agent: None,
            referer: None,
        },
        77,
    )
    .await;
    assert!(matches!(resp, IpcResponse::TaskCreated { .. }));

    let mut saw_active = false;
    let mut idle_transition_count = 0usize;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(350), client.read_frame()).await {
            Ok(Ok(frame)) if frame.header.message_type == MessageType::Event.as_u8() => {
                let snap = fetchtrek_ipc::decode_telemetry(&frame).expect("decode telemetry");
                if snap.active_task_count > 0 {
                    saw_active = true;
                } else {
                    idle_transition_count += 1;
                }
            }
            Ok(Ok(_)) => {}
            Ok(Err(e)) => panic!("unexpected IPC read error: {e}"),
            Err(_) => {
                if saw_active && idle_transition_count >= 1 {
                    break;
                }
            }
        }
    }

    assert!(saw_active, "Active transfer must wake telemetry emitter");
    assert_eq!(
        idle_transition_count, 1,
        "Daemon must emit exactly 1 transition-to-idle snapshot then return to 0 Hz"
    );

    let _ = stop_tx.send(());
    engine.shutdown().await.expect("daemon shutdown failed");
}
