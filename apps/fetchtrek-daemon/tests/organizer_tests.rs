use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fetchtrek_core::BandwidthLimiter;
use fetchtrek_daemon::organizer::{
    classify_category, format_date_yyyy_mm_dd, resolve_destination, sanitize_extension_folder,
    verify_confined_to_root, ResolveDestinationInput,
};
use fetchtrek_daemon::{DaemonConfig, DaemonEngine, TaskController};
use fetchtrek_ipc::endpoint_with_name;
use fetchtrek_persistence::Database;
use fetchtrek_protocols::HttpTransport;
use fetchtrek_storage::{PositionalStorage, SlabPool};
use fetchtrek_types::{OrganizationConfig, OrganizationMode, TaskState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
            "fetchtrek_org_test_{}_{}_{}",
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

fn create_test_controller(temp_dir: &TempDirGuard, root_dir: PathBuf) -> Arc<TaskController> {
    let db = Database::open(temp_dir.path.join("fetchtrek.db")).expect("open test db");
    Arc::new(TaskController::new(
        Arc::new(std::sync::Mutex::new(db)),
        Arc::new(PositionalStorage::new()),
        SlabPool::new(),
        BandwidthLimiter::unlimited(),
        Arc::new(HttpTransport::new()),
        4,
        root_dir,
    ))
}

async fn start_content_disp_server(
    payload: Arc<Vec<u8>>,
    filename: &'static str,
    content_type: &'static str,
    slow_delay_ms: u64,
) -> (String, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let (mut socket, _) = match accepted {
                        Ok(s) => s,
                        Err(_) => break,
                    };
                    let data = Arc::clone(&payload);
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let n = socket.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req.lines().next().unwrap_or("");
                        let method = first_line.split_whitespace().next().unwrap_or("GET");
                        let total = data.len();

                        if method == "HEAD" {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nContent-Type: {content_type}\r\nContent-Disposition: attachment; filename=\"{filename}\"\r\nAccept-Ranges: bytes\r\nETag: \"org-etag-1\"\r\nConnection: close\r\n\r\n"
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            return;
                        }

                        if slow_delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(slow_delay_ms)).await;
                        }

                        let mut range_start = 0usize;
                        let mut range_end = total.saturating_sub(1);
                        let mut is_partial = false;
                        for line in req.lines() {
                            if let Some(rest) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
                                let parts: Vec<&str> = rest.trim().split('-').collect();
                                if parts.len() == 2 {
                                    range_start = parts[0].parse().unwrap_or(0);
                                    range_end = if parts[1].is_empty() {
                                        total.saturating_sub(1)
                                    } else {
                                        parts[1].parse().unwrap_or(total - 1).min(total - 1)
                                    };
                                    is_partial = true;
                                }
                            }
                        }

                        if is_partial && range_start <= range_end {
                            let slice = &data[range_start..=range_end];
                            let resp = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nContent-Type: {content_type}\r\nETag: \"org-etag-1\"\r\nConnection: close\r\n\r\n",
                                slice.len(), range_start, range_end, total
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            let _ = socket.write_all(slice).await;
                        } else {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nContent-Type: {content_type}\r\nETag: \"org-etag-1\"\r\nConnection: close\r\n\r\n"
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            let _ = socket.write_all(&data).await;
                        }
                    });
                }
            }
        }
    });

    (format!("http://127.0.0.1:{port}"), shutdown_tx)
}

#[test]
fn test_date_formatting_and_category_classification() {
    // 2024-02-29 00:00:00 UTC (leap day)
    assert_eq!(format_date_yyyy_mm_dd(1_709_164_800), "2024-02-29");
    // 2026-12-16 00:00:00 UTC
    assert_eq!(format_date_yyyy_mm_dd(1_797_379_200), "2026-12-16");

    assert_eq!(classify_category("trailer.MP4", None), "Videos");
    assert_eq!(classify_category("album.flac", None), "Music");
    assert_eq!(classify_category("diagram.webp", None), "Images");
    assert_eq!(classify_category("spec.pdf", None), "Documents");
    assert_eq!(classify_category("backup.tar.gz", None), "Archives");
    assert_eq!(classify_category("bundle.zip", None), "Archives");
    assert_eq!(classify_category("installer.msi", None), "Programs");
    assert_eq!(classify_category("unknown.xyz", None), "Others");

    // MIME fallback when filename lacks a known extension
    assert_eq!(
        classify_category("stream_payload", Some("video/mp4; codecs=avc1")),
        "Videos"
    );
    assert_eq!(classify_category("track", Some("audio/mpeg")), "Music");
    assert_eq!(classify_category("pic", Some("image/png")), "Images");
    assert_eq!(
        classify_category("download", Some("application/pdf")),
        "Documents"
    );
    assert_eq!(
        classify_category("blob", Some("application/x-7z-compressed")),
        "Archives"
    );
    assert_eq!(
        classify_category("app", Some("application/x-msdownload")),
        "Programs"
    );

    assert_eq!(sanitize_extension_folder("Report.PDF"), "pdf");
    assert_eq!(sanitize_extension_folder("README"), "others");
    assert_eq!(sanitize_extension_folder(".hidden"), "others");
    assert_eq!(sanitize_extension_folder("device.con"), "others");
}

#[test]
fn test_resolver_modes_collisions_and_security_confinement() {
    let temp = TempDirGuard::new("resolver_unit");
    let root = temp.path.join("Downloads");
    std::fs::create_dir_all(&root).unwrap();

    // 1. None saves directly in root
    let p_none = resolve_destination(
        ResolveDestinationInput {
            configured_root: &root,
            explicit_destination: None,
            resolved_filename: "ubuntu.iso",
            mime_type: Some("application/x-iso9660-image"),
            config: OrganizationConfig {
                mode: OrganizationMode::None,
            },
            timestamp_secs: 1_797_379_200,
        },
        |_| false,
    )
    .unwrap();
    assert_eq!(p_none, root.join("ubuntu.iso"));

    // 2. ByDate
    let p_date = resolve_destination(
        ResolveDestinationInput {
            configured_root: &root,
            explicit_destination: None,
            resolved_filename: "notes.txt",
            mime_type: None,
            config: OrganizationConfig {
                mode: OrganizationMode::ByDate,
            },
            timestamp_secs: 1_797_379_200,
        },
        |_| false,
    )
    .unwrap();
    assert_eq!(p_date, root.join("2026-12-16").join("notes.txt"));

    // 3. ByCategory with MIME fallback
    let p_cat = resolve_destination(
        ResolveDestinationInput {
            configured_root: &root,
            explicit_destination: None,
            resolved_filename: "payload",
            mime_type: Some("application/pdf"),
            config: OrganizationConfig {
                mode: OrganizationMode::ByCategory,
            },
            timestamp_secs: 1_797_379_200,
        },
        |_| false,
    )
    .unwrap();
    assert_eq!(p_cat, root.join("Documents").join("payload"));

    // 4. ByExtension
    let p_ext = resolve_destination(
        ResolveDestinationInput {
            configured_root: &root,
            explicit_destination: None,
            resolved_filename: "CLIP.MP4",
            mime_type: None,
            config: OrganizationConfig {
                mode: OrganizationMode::ByExtension,
            },
            timestamp_secs: 1_797_379_200,
        },
        |_| false,
    )
    .unwrap();
    assert_eq!(p_ext, root.join("mp4").join("CLIP.MP4"));

    // 5. Collision suffixing inside organized folder
    let mut taken = HashSet::new();
    taken.insert(root.join("Documents").join("report.pdf"));
    taken.insert(root.join("Documents").join("report (1).pdf"));
    let p_collide = resolve_destination(
        ResolveDestinationInput {
            configured_root: &root,
            explicit_destination: None,
            resolved_filename: "report.pdf",
            mime_type: Some("application/pdf"),
            config: OrganizationConfig {
                mode: OrganizationMode::ByCategory,
            },
            timestamp_secs: 1_797_379_200,
        },
        |p| taken.contains(p),
    )
    .unwrap();
    assert_eq!(p_collide, root.join("Documents").join("report (2).pdf"));

    // 6. Explicit destination overrides global organization
    let custom_dir = temp.path.join("ExplicitFolder");
    std::fs::create_dir_all(&custom_dir).unwrap();
    let p_explicit = resolve_destination(
        ResolveDestinationInput {
            configured_root: &root,
            explicit_destination: Some(custom_dir.to_str().unwrap()),
            resolved_filename: "movie.mp4",
            mime_type: Some("video/mp4"),
            config: OrganizationConfig {
                mode: OrganizationMode::ByCategory,
            },
            timestamp_secs: 1_797_379_200,
        },
        |_| false,
    )
    .unwrap();
    assert_eq!(p_explicit, custom_dir.join("movie.mp4"));

    // 7. Root confinement rejects escapes and traversal components
    assert!(verify_confined_to_root(&root, &temp.path.join("outside.bin")).is_err());
    assert!(verify_confined_to_root(&root, &root.join("..").join("escape.bin")).is_err());
    assert!(resolve_destination(
        ResolveDestinationInput {
            configured_root: &root,
            explicit_destination: None,
            resolved_filename: "../escape.bin",
            mime_type: None,
            config: OrganizationConfig {
                mode: OrganizationMode::ByCategory,
            },
            timestamp_secs: 1_797_379_200,
        },
        |_| false,
    )
    .is_err());
}

#[tokio::test]
async fn test_daemon_organizes_after_probe_resolves_collisions_and_preserves_resumed_tasks() {
    let payload = Arc::new(vec![0x5Au8; 16_384]);
    let (server_url, _stop) =
        start_content_disp_server(Arc::clone(&payload), "episode.mkv", "video/x-matroska", 0).await;

    let temp = TempDirGuard::new("e2e_org");
    let root_dir = temp.path.join("Downloads");
    std::fs::create_dir_all(&root_dir).unwrap();

    let controller = create_test_controller(&temp, root_dir.clone());
    controller.set_organization_config(OrganizationConfig {
        mode: OrganizationMode::ByCategory,
    });

    // 1. Default destination (`None`, matching UI default, CLI default, and browser extensions)
    //    resolves after probing Content-Disposition ("episode.mkv") + MIME -> <root>/Videos/episode.mkv
    let t1 = controller
        .add_task(
            &format!("{server_url}/download?id=99"),
            None,
            None,
            Some(2),
            None,
        )
        .await
        .expect("add organized task 1");
    let expected1 = root_dir.join("Videos").join("episode.mkv");
    assert_eq!(PathBuf::from(&t1.destination_path), expected1);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = controller
            .database
            .lock()
            .unwrap()
            .get_task_by_id(t1.id)
            .unwrap()
            .unwrap()
            .status;
        if status == TaskState::Completed {
            break;
        }
        assert!(Instant::now() < deadline, "t1 did not complete: {status:?}");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(std::fs::read(&expected1).unwrap(), *payload);

    // 2. Repeating the download avoids collision by naming <root>/Videos/episode (1).mkv
    let t2 = controller
        .add_task(
            &format!("{server_url}/download?id=99"),
            None,
            None,
            Some(2),
            None,
        )
        .await
        .expect("add organized task 2");
    let expected2 = root_dir.join("Videos").join("episode (1).mkv");
    assert_eq!(PathBuf::from(&t2.destination_path), expected2);

    let deadline2 = Instant::now() + Duration::from_secs(5);
    loop {
        let status = controller
            .database
            .lock()
            .unwrap()
            .get_task_by_id(t2.id)
            .unwrap()
            .unwrap()
            .status;
        if status == TaskState::Completed {
            break;
        }
        assert!(
            Instant::now() < deadline2,
            "t2 did not complete: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(std::fs::read(&expected1).unwrap(), *payload);
    assert_eq!(std::fs::read(&expected2).unwrap(), *payload);

    // 3. Explicit destination overrides global organization
    let custom_dir = temp.path.join("CustomExplicit");
    std::fs::create_dir_all(&custom_dir).unwrap();
    let t3 = controller
        .add_task(
            &format!("{server_url}/download?id=99"),
            Some(custom_dir.to_str().unwrap()),
            None,
            Some(2),
            None,
        )
        .await
        .expect("add explicit task 3");
    assert_eq!(
        PathBuf::from(&t3.destination_path),
        custom_dir.join("episode.mkv")
    );
}

#[tokio::test]
async fn test_paused_task_keeps_persisted_destination_when_organization_mode_changes() {
    let payload = Arc::new(vec![0x33u8; 32_768]);
    let (server_url, _stop) =
        start_content_disp_server(Arc::clone(&payload), "track.mp3", "audio/mpeg", 180).await;

    let temp = TempDirGuard::new("pause_preserve_dest");
    let root_dir = temp.path.join("Downloads");
    std::fs::create_dir_all(&root_dir).unwrap();

    let mut cfg = DaemonConfig::new(&temp.path).with_endpoint(endpoint_with_name(&format!(
        "ft_org_resume_{}",
        std::process::id()
    )));
    cfg.default_download_dir = root_dir.clone();
    cfg.organization = OrganizationConfig {
        mode: OrganizationMode::ByCategory,
    };
    let engine = DaemonEngine::start(cfg).await.expect("start daemon");

    let task = engine
        .controller
        .add_task(
            &format!("{server_url}/audio?id=1"),
            None,
            None,
            Some(2),
            None,
        )
        .await
        .expect("add task");
    let original_dest = root_dir.join("Music").join("track.mp3");
    assert_eq!(PathBuf::from(&task.destination_path), original_dest);

    engine
        .controller
        .pause_task(task.id)
        .await
        .expect("pause task");

    // Change organization mode to ByExtension; paused task must still finish in Music/track.mp3
    engine
        .controller
        .apply_runtime_config(4, 64, true, None, OrganizationMode::ByExtension);

    engine
        .controller
        .resume_task(task.id)
        .await
        .expect("resume task");

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let rec = engine
            .get_task_by_id(task.id)
            .unwrap()
            .expect("task present");
        if rec.status == TaskState::Completed {
            assert_eq!(PathBuf::from(&rec.destination_path), original_dest);
            break;
        }
        assert!(Instant::now() < deadline, "resumed task did not finish");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert!(original_dest.is_file());
    assert!(!root_dir.join("mp3").join("track.mp3").exists());
    engine.shutdown().await.expect("shutdown");
}
