use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fetchtrek_core::BandwidthLimiter;
use fetchtrek_daemon::{
    commit_staging_to_destination, is_windows_reserved_device_name, task_staging_path,
    validate_destination_path, validate_download_url, validate_filename, TaskController,
};
use fetchtrek_persistence::{Database, NewTask, TaskSegmentRecord};
use fetchtrek_protocols::HttpTransport;
use fetchtrek_storage::{PositionalStorage, SlabPool};
use fetchtrek_types::TaskState;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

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
            "fetchtrek_sec_test_{}_{}_{}",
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

fn create_test_controller(temp_dir: &TempDirGuard, max_concurrent: usize) -> Arc<TaskController> {
    let db_path = temp_dir.path.join("fetchtrek.db");
    let db = Database::open(&db_path).expect("open test db failed");
    let db_arc = Arc::new(std::sync::Mutex::new(db));
    let storage = Arc::new(PositionalStorage::new());
    let memory_pool = SlabPool::new();
    let limiter = BandwidthLimiter::unlimited();
    let transport = Arc::new(HttpTransport::new());

    Arc::new(TaskController::new(
        db_arc,
        storage,
        memory_pool,
        limiter,
        transport,
        max_concurrent,
        temp_dir.path.clone(),
    ))
}

/// Spawns a server whose HEAD succeeds but GET fails immediately.
async fn start_failing_mock_server() -> (String, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let server_url = format!("http://127.0.0.1:{}", addr.port());

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                Ok((mut socket, _)) = listener.accept() => {
                    tokio::spawn(async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let mut buf = vec![0u8; 4096];
                        let n = match socket.read(&mut buf).await {
                            Ok(n) if n > 0 => n,
                            _ => return,
                        };
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let method = req.split_whitespace().next().unwrap_or("");

                        if method == "HEAD" {
                            let resp = "HTTP/1.1 200 OK\r\nContent-Length: 4194304\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n";
                            let _ = socket.write_all(resp.as_bytes()).await;
                            let _ = socket.shutdown().await;
                        } else {
                            // Drop connection / fail immediately on GET
                            let resp = "HTTP/1.1 500 Internal Server Error\r\nConnection: close\r\n\r\n";
                            let _ = socket.write_all(resp.as_bytes()).await;
                            let _ = socket.shutdown().await;
                        }
                    });
                }
            }
        }
    });

    (server_url, shutdown_tx)
}

/// Spawns a slow mock server that serves chunks with artificial delay.
async fn start_slow_mock_server() -> (String, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind slow mock server");
    let addr = listener.local_addr().expect("local addr");
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let server_url = format!("http://127.0.0.1:{}", addr.port());
    let total_size = 4 * 1024 * 1024; // 4 MiB

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                Ok((mut socket, _)) = listener.accept() => {
                    tokio::spawn(async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let mut buf = vec![0u8; 4096];
                        let n = match socket.read(&mut buf).await {
                            Ok(n) if n > 0 => n,
                            _ => return,
                        };
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let method = req.split_whitespace().next().unwrap_or("");

                        if method == "HEAD" {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {total_size}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n"
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            let _ = socket.shutdown().await;
                        } else if method == "GET" {
                            let mut start = 0usize;
                            let mut end = total_size - 1;
                            for line in req.lines() {
                                if let Some(range_val) = line
                                    .strip_prefix("range: bytes=")
                                    .or_else(|| line.strip_prefix("Range: bytes="))
                                {
                                    if let Some(dash_idx) = range_val.find('-') {
                                        if let Ok(s) = range_val[..dash_idx].trim().parse::<usize>()
                                        {
                                            start = s;
                                        }
                                        if let Ok(e) =
                                            range_val[dash_idx + 1..].trim().parse::<usize>()
                                        {
                                            end = e;
                                        }
                                    }
                                }
                            }
                            let chunk_len = end.saturating_sub(start) + 1;
                            let header = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                start, end, total_size, chunk_len
                            );
                            let _ = socket.write_all(header.as_bytes()).await;
                            let chunk = vec![0xAB; 64 * 1024];
                            let mut remaining = chunk_len;
                            while remaining > 0 {
                                let to_write = remaining.min(chunk.len());
                                if socket.write_all(&chunk[..to_write]).await.is_err() {
                                    break;
                                }
                                remaining -= to_write;
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                            let _ = socket.shutdown().await;
                        }
                    });
                }
            }
        }
    });

    (server_url, shutdown_tx)
}

#[tokio::test]
async fn test_preexisting_file_preserved_on_failure() {
    let (server_url, _stop_server) = start_failing_mock_server().await;
    let temp_dir = TempDirGuard::new("preserve_preexisting");
    let controller = create_test_controller(&temp_dir, 4);

    let destination_path = temp_dir.path.join("user_existing_document.pdf");
    let sentinel_data = b"SENTINEL_USER_FILE_DATA_DO_NOT_CORRUPT_2026";
    std::fs::write(&destination_path, sentinel_data).expect("write sentinel file");

    let dest_str = destination_path.to_str().unwrap();
    let download_url = format!("{server_url}/failing.pdf");

    // Add task pointing to pre-existing user file destination
    let record = controller
        .add_task(
            &download_url,
            Some(dest_str),
            Some("user_existing_document.pdf"),
            Some(2),
            None,
        )
        .await
        .expect("add_task should succeed");

    let task_id = record.id;
    let staging_file = task_staging_path(&destination_path, task_id);

    // Wait up to 2 seconds for task to fail
    let start_wait = std::time::Instant::now();
    loop {
        let status = {
            let db = controller.database.lock().unwrap();
            db.get_task_by_id(task_id).unwrap().unwrap().status
        };
        if status == TaskState::Failed {
            break;
        }
        if start_wait.elapsed() > Duration::from_secs(2) {
            panic!("Task did not transition to Failed within 2s, current: {status:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 1. Assert pre-existing destination file is strictly preserved and identical
    let actual_content = std::fs::read(&destination_path).expect("read pre-existing file");
    assert_eq!(
        actual_content, sentinel_data,
        "Pre-existing user file MUST remain untouched on download failure"
    );

    // 2. Assert staging file was deleted and active session removed on failure
    assert!(
        !staging_file.exists(),
        "Staging file (.fetchtrek_temp_*) MUST be deleted on failure"
    );
    assert!(
        !controller
            .active_sessions
            .read()
            .await
            .contains_key(&task_id),
        "Failed task MUST be removed from active sessions before Failed is published"
    );
}

#[tokio::test]
async fn test_daemon_input_validation() {
    let temp_dir = TempDirGuard::new("input_validation");
    let controller = create_test_controller(&temp_dir, 4);

    // 1. Reject invalid URL schemes (FT-QA-012)
    assert!(validate_download_url("file:///etc/shadow").is_err());
    assert!(validate_download_url("ftp://example.com/file.zip").is_err());
    assert!(validate_download_url("gopher://old.net").is_err());
    assert!(validate_download_url("javascript:alert(1)").is_err());
    assert!(validate_download_url("http://example.com/file.zip").is_ok());
    assert!(validate_download_url("https://example.com/file.zip").is_ok());
    assert!(
        validate_download_url("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")
            .is_err()
    );
    assert!(validate_download_url("C:\\downloads\\linux.torrent").is_err());

    assert!(controller
        .add_task("file:///etc/shadow", None, None, None, None)
        .await
        .is_err());
    assert!(controller
        .add_task("ftp://example.com/file.zip", None, None, None, None)
        .await
        .is_err());
    assert!(controller
        .add_task("gopher://old.net", None, None, None, None)
        .await
        .is_err());
    assert!(controller
        .add_task("javascript:alert(1)", None, None, None, None)
        .await
        .is_err());
    assert!(controller
        .add_task(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
            None,
            None,
            None,
            None,
        )
        .await
        .is_err());

    // 2. Reject Windows reserved device names
    assert!(is_windows_reserved_device_name("CON"));
    assert!(is_windows_reserved_device_name("con.txt"));
    assert!(is_windows_reserved_device_name("PRN"));
    assert!(is_windows_reserved_device_name("prn.dat"));
    assert!(is_windows_reserved_device_name("AUX"));
    assert!(is_windows_reserved_device_name("aux.bin"));
    assert!(is_windows_reserved_device_name("NUL"));
    assert!(is_windows_reserved_device_name("nul"));
    assert!(is_windows_reserved_device_name("COM1"));
    assert!(is_windows_reserved_device_name("com9.tar.gz"));
    assert!(is_windows_reserved_device_name("LPT1"));
    assert!(is_windows_reserved_device_name("lpt5.log"));
    assert!(!is_windows_reserved_device_name("normal_file.txt"));

    assert!(validate_filename("CON.txt").is_err());
    assert!(validate_filename("nul").is_err());
    assert!(validate_filename("aux.bin").is_err());
    assert!(validate_filename("COM1.log").is_err());
    assert!(validate_filename("LPT9.dat").is_err());

    // 3. Reject directory traversal sequences and control characters
    assert!(validate_filename("../escape.txt").is_err());
    assert!(validate_filename("sub/file.txt").is_err());
    assert!(validate_filename("sub\\file.txt").is_err());
    assert!(validate_filename("null\0byte.txt").is_err());
    assert!(validate_filename("ctrl\x07bell.txt").is_err());
    assert!(validate_destination_path(&PathBuf::from("/safe/../escape")).is_err());

    // 4. Verify connection bounds clamping [1, 32]
    let (server_url, _stop) = start_failing_mock_server().await;

    // > 32 clamped to 32
    let task_clamped_high = controller
        .add_task(
            &format!("{server_url}/item1.bin"),
            None,
            Some("item1.bin"),
            Some(128),
            None,
        )
        .await
        .expect("add task with 128 connections");
    let segments_high = controller
        .database
        .lock()
        .unwrap()
        .get_segments(task_clamped_high.id)
        .unwrap();
    assert_eq!(
        segments_high.len(),
        32,
        "Connections > 32 must be clamped to 32"
    );

    // < 1 clamped to 1
    let task_clamped_low = controller
        .add_task(
            &format!("{server_url}/item2.bin"),
            None,
            Some("item2.bin"),
            Some(0),
            None,
        )
        .await
        .expect("add task with 0 connections");
    let segments_low = controller
        .database
        .lock()
        .unwrap()
        .get_segments(task_clamped_low.id)
        .unwrap();
    assert_eq!(
        segments_low.len(),
        1,
        "Connections < 1 must be clamped to 1"
    );
}

#[tokio::test]
async fn test_cancel_joins_workers_before_cleanup() {
    let (server_url, _stop) = start_slow_mock_server().await;
    let temp_dir = TempDirGuard::new("cancel_join");
    let controller = create_test_controller(&temp_dir, 4);

    let destination_path = temp_dir.path.join("slow_download.bin");
    let dest_str = destination_path.to_str().unwrap();

    let record = controller
        .add_task(
            &format!("{server_url}/slow_download.bin"),
            Some(dest_str),
            Some("slow_download.bin"),
            Some(4),
            None,
        )
        .await
        .expect("add task");

    let task_id = record.id;
    let staging_file = task_staging_path(&destination_path, task_id);

    // Allow workers to connect and begin streaming
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Verify session is active
    {
        let sessions = controller.active_sessions.read().await;
        assert!(sessions.contains_key(&task_id));
    }

    // Cancel task with delete_file: true
    controller
        .cancel_task(task_id, true)
        .await
        .expect("cancel task should succeed");

    // 1. Verify session was removed and all workers joined cleanly
    {
        let sessions = controller.active_sessions.read().await;
        assert!(
            !sessions.contains_key(&task_id),
            "Active session must be removed"
        );
    }

    // 2. Verify staging file is deleted
    assert!(
        !staging_file.exists(),
        "Staging file must be cleaned up on cancel"
    );

    // 3. Verify task and cascaded segments are cleanly removed from database
    {
        let db = controller.database.lock().unwrap();
        assert!(
            db.get_task_by_id(task_id).unwrap().is_none(),
            "Cancelled task must be removed from tasks table"
        );
        assert!(
            db.get_segments(task_id).unwrap().is_empty(),
            "Cancelled task segments must be cascade-deleted"
        );
        assert!(
            db.list_tasks(None).unwrap().is_empty(),
            "Cancelled task must not reappear in ListTasks"
        );
    }

    // 4. Ensure no lingering worker writes recreate the staging file
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !staging_file.exists(),
        "No dangling worker write may recreate staging file after cancel"
    );
}

#[tokio::test]
async fn test_add_task_with_directory_destination_joins_filename() {
    let (server_url, _stop) = start_slow_mock_server().await;
    let temp_dir = TempDirGuard::new("dir_dest_join");
    let downloads_dir = temp_dir.path.join("Downloads");
    std::fs::create_dir_all(&downloads_dir).expect("create Downloads dir");

    let controller = create_test_controller(&temp_dir, 4);
    let dir_str = downloads_dir.to_str().unwrap();

    let record = controller
        .add_task(
            &format!("{server_url}/sample.bin"),
            Some(dir_str),
            Some("sample.bin"),
            Some(2),
            None,
        )
        .await
        .expect("add_task should succeed");

    let expected_dest = downloads_dir.join("sample.bin");
    assert_eq!(
        PathBuf::from(&record.destination_path),
        expected_dest,
        "Directory destination_path must join filename rather than targeting the directory itself"
    );
    let _ = controller.cancel_task(record.id, true).await;
    assert!(
        downloads_dir.is_dir(),
        "Downloads directory must remain a directory"
    );
}

#[tokio::test]
async fn test_commit_staging_refuses_to_overwrite_directory() {
    let temp_dir = TempDirGuard::new("commit_refuse_dir");
    let target_dir = temp_dir.path.join("Downloads");
    std::fs::create_dir_all(&target_dir).expect("create target dir");
    std::fs::write(target_dir.join("existing.txt"), b"keep me").expect("write existing file");

    let staging = temp_dir.path.join(".fetchtrek_temp_99.part");
    std::fs::write(&staging, b"downloaded bytes").expect("write staging file");

    let res = commit_staging_to_destination(&staging, &target_dir).await;
    assert!(
        res.is_err(),
        "commit_staging_to_destination must refuse to overwrite an existing directory"
    );
    assert!(
        target_dir.is_dir(),
        "Target directory must remain a directory"
    );
    assert!(
        target_dir.join("existing.txt").exists(),
        "Existing files inside target directory must remain intact"
    );
    assert!(
        !temp_dir.path.join("Downloads.fetchtrek_bak").exists(),
        "No backup rename of directory should occur"
    );
}

#[tokio::test]
async fn test_remove_completed_task_does_not_reappear_on_readd() {
    let (server_url, _stop) = start_slow_mock_server().await;
    let temp_dir = TempDirGuard::new("remove_completed");
    let downloads_dir = temp_dir.path.join("Downloads");
    std::fs::create_dir_all(&downloads_dir).expect("create Downloads dir");

    let file_path = downloads_dir.join("sample.bin");
    std::fs::write(&file_path, b"completed payload").expect("write completed file");

    let controller = create_test_controller(&temp_dir, 4);
    let url = format!("{server_url}/sample.bin");

    let completed_id = {
        let db = controller.database.lock().unwrap();
        let new_task = NewTask::new(
            "uuid-completed-1",
            &url,
            file_path.to_str().unwrap(),
            "sample.bin",
            "https",
            17,
        );
        let id = db.create_task(&new_task).unwrap();
        db.update_task_status(id, TaskState::Completed).unwrap();
        id
    };

    // UI Remove sends cancel_task(id, false): deletes DB record, preserves completed file.
    controller
        .cancel_task(completed_id, false)
        .await
        .expect("remove completed task should succeed");

    assert!(
        file_path.exists(),
        "Completed file must remain on disk when delete_file is false"
    );
    {
        let db = controller.database.lock().unwrap();
        assert!(db.list_tasks(None).unwrap().is_empty());
    }

    // Re-adding the same URL must only list the new task, not resurrect removed tasks as Failed.
    let readded = controller
        .add_task(
            &url,
            Some(downloads_dir.to_str().unwrap()),
            Some("sample.bin"),
            Some(2),
            None,
        )
        .await
        .expect("re-add task should succeed");

    let tasks = {
        let db = controller.database.lock().unwrap();
        db.list_tasks(None).unwrap()
    };
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, readded.id);
    assert_ne!(tasks[0].status, TaskState::FatalError);

    let _ = controller.cancel_task(readded.id, true).await;
    assert!(
        db_is_empty(&controller),
        "Removing active task must leave database empty"
    );
}

fn db_is_empty(controller: &TaskController) -> bool {
    let db = controller.database.lock().unwrap();
    db.list_tasks(None).unwrap().is_empty()
}

#[tokio::test]
async fn test_cancel_task_clean_removal_across_states() {
    let temp_dir = TempDirGuard::new("cancel_states");
    let controller = create_test_controller(&temp_dir, 4);
    let sentinel = b"PREEXISTING_USER_FILE_DO_NOT_DELETE";

    let cases = [
        (TaskState::Queued, "http", "queued.bin"),
        (TaskState::Paused, "http", "paused.bin"),
        (TaskState::FatalError, "http", "failed.bin"),
        (TaskState::Paused, "hls", "stream.mp4"),
    ];

    for (idx, (state, protocol, filename)) in cases.into_iter().enumerate() {
        let dest_path = temp_dir.path.join(filename);
        std::fs::write(&dest_path, sentinel).expect("write preexisting sentinel file");

        let task_id = {
            let db = controller.database.lock().unwrap();
            let mut new_task = NewTask::new(
                format!("uuid-state-{idx}"),
                format!("https://example.com/{filename}"),
                dest_path.to_str().unwrap(),
                filename,
                protocol,
                4096,
            );
            new_task.status = state;
            let id = db.create_task(&new_task).unwrap();
            db.save_headers(id, &[("X-Test", "value")]).unwrap();
            db.save_segments(id, &[TaskSegmentRecord::new(id, 0, 0, 4095, 1024, 0)])
                .unwrap();
            id
        };

        let staging_file = task_staging_path(&dest_path, task_id);
        std::fs::write(&staging_file, b"partial").expect("write staging file");

        let parts_dir = PathBuf::from(format!(
            "{}.fetchtrek_parts_{task_id}",
            dest_path.to_string_lossy()
        ));
        if protocol == "hls" {
            std::fs::create_dir_all(&parts_dir).expect("create parts dir");
            std::fs::write(parts_dir.join("seg0.ts"), b"ts").expect("write hls segment");
        }

        controller
            .cancel_task(task_id, true)
            .await
            .unwrap_or_else(|e| panic!("cancel_task failed for state {state:?}: {e}"));

        {
            let db = controller.database.lock().unwrap();
            assert!(
                db.get_task_by_id(task_id).unwrap().is_none(),
                "task in state {state:?} must be deleted from DB"
            );
            assert!(
                db.get_segments(task_id).unwrap().is_empty(),
                "segments for state {state:?} must be deleted"
            );
            assert!(
                db.get_headers(task_id).unwrap().is_empty(),
                "headers for state {state:?} must be deleted"
            );
        }
        assert!(
            !staging_file.exists(),
            "staging file for state {state:?} must be deleted"
        );
        if protocol == "hls" {
            assert!(
                !parts_dir.exists(),
                "HLS parts dir must be deleted on cancel"
            );
        }
        assert_eq!(
            std::fs::read(&dest_path).expect("read preexisting file"),
            sentinel,
            "preexisting file for non-completed state {state:?} must stay intact"
        );
    }

    assert!(db_is_empty(&controller));
    controller
        .cancel_task(999_999, true)
        .await
        .expect("cancelling missing task ID must be idempotent");
}

#[tokio::test]
async fn test_cancel_completed_task_with_delete_file_removes_file_and_record() {
    let temp_dir = TempDirGuard::new("cancel_completed_delete");
    let controller = create_test_controller(&temp_dir, 4);
    let dest_path = temp_dir.path.join("completed_delete.bin");
    std::fs::write(&dest_path, b"done").expect("write completed file");

    let task_id = {
        let db = controller.database.lock().unwrap();
        let new_task = NewTask::new(
            "uuid-completed-del",
            "https://example.com/completed_delete.bin",
            dest_path.to_str().unwrap(),
            "completed_delete.bin",
            "https",
            4,
        );
        let id = db.create_task(&new_task).unwrap();
        db.update_task_status(id, TaskState::Completed).unwrap();
        id
    };

    controller
        .cancel_task(task_id, true)
        .await
        .expect("cancel completed task with delete_file=true should succeed");

    assert!(
        !dest_path.exists(),
        "Completed file must be removed when delete_file is true"
    );
    assert!(db_is_empty(&controller));
}

#[tokio::test]
async fn test_clean_failure_removes_staging_and_advances_queued_task() {
    let (fail_url, _stop_fail) = start_failing_mock_server().await;
    let (slow_url, _stop_slow) = start_slow_mock_server().await;
    let temp_dir = TempDirGuard::new("failure_queue");
    let controller = create_test_controller(&temp_dir, 1);

    let fail_dest = temp_dir.path.join("fail_first.bin");
    let next_dest = temp_dir.path.join("queued_next.bin");

    let fail_task = controller
        .add_task(
            &format!("{fail_url}/fail_first.bin"),
            Some(fail_dest.to_str().unwrap()),
            Some("fail_first.bin"),
            Some(2),
            None,
        )
        .await
        .expect("add failing task");

    let queued_task = controller
        .add_task(
            &format!("{slow_url}/queued_next.bin"),
            Some(next_dest.to_str().unwrap()),
            Some("queued_next.bin"),
            Some(2),
            None,
        )
        .await
        .expect("add queued task");

    let fail_staging = task_staging_path(&fail_dest, fail_task.id);
    let start_wait = std::time::Instant::now();
    loop {
        let fail_status = {
            let db = controller.database.lock().unwrap();
            db.get_task_by_id(fail_task.id).unwrap().unwrap().status
        };
        let next_active = controller
            .active_sessions
            .read()
            .await
            .contains_key(&queued_task.id);
        let fail_active = controller
            .active_sessions
            .read()
            .await
            .contains_key(&fail_task.id);

        if fail_status == TaskState::FatalError && !fail_active && next_active {
            break;
        }
        if start_wait.elapsed() > Duration::from_secs(3) {
            panic!(
                "Expected failing task to transition cleanly and start queued task; fail_status={fail_status:?}, fail_active={fail_active}, next_active={next_active}"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert!(
        !fail_staging.exists(),
        "Staging file of failed task must be cleaned up"
    );
    assert!(
        !fail_dest.exists(),
        "Failed task must not create destination"
    );

    controller
        .cancel_task(fail_task.id, false)
        .await
        .expect("remove failed task");
    controller
        .cancel_task(queued_task.id, true)
        .await
        .expect("cleanup queued task");
    assert!(db_is_empty(&controller));
}
