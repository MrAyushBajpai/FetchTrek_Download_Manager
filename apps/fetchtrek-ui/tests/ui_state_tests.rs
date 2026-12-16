use std::collections::HashSet;
use std::rc::Rc;

use fetchtrek_ipc::{IpcResponse, SegmentProgress, TaskProgress, TaskSummary, TelemetrySnapshot};
use fetchtrek_types::{OrganizationMode, TaskState};
use fetchtrek_ui::clipboard::{
    inspect_clipboard_for_url, read_clipboard_text, write_clipboard_text,
};
use fetchtrek_ui::config::{
    parse_urls_from_text, resolve_destination_file_path, resolve_submission_destination,
    ColumnWidthsData, UserSettingsData,
};
use fetchtrek_ui::ipc_bridge::{detect_missing_active_tasks, should_refresh_on_response};
use fetchtrek_ui::store::{
    clamp_column_widths, extract_file_type, format_eta, infer_protocol, TaskModelRecord, TaskStore,
    MIN_PROGRESS_WIDTH, MIN_SIZE_WIDTH,
};
use fetchtrek_ui::{DesignTokens, MainWindow, TaskDisplayStatus, TaskRowData};
use slint::platform::software_renderer::{MinimalSoftwareWindow, RepaintBufferType};
use slint::{ComponentHandle, Model, VecModel};

struct HeadlessTestPlatform;

impl slint::platform::Platform for HeadlessTestPlatform {
    fn create_window_adapter(
        &self,
    ) -> Result<Rc<dyn slint::platform::WindowAdapter>, slint::PlatformError> {
        Ok(MinimalSoftwareWindow::new(RepaintBufferType::NewBuffer))
    }
}

fn create_test_window() -> MainWindow {
    std::thread_local! {
        static PLATFORM_INITIALIZED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    PLATFORM_INITIALIZED.with(|ready| {
        if !ready.get() {
            let _ = slint::platform::set_platform(Box::new(HeadlessTestPlatform));
            ready.set(true);
        }
    });
    MainWindow::new().expect("MainWindow::new failed")
}

fn make_test_summaries() -> Vec<TaskSummary> {
    vec![
        TaskSummary {
            id: 1,
            uuid: "task-1".to_string(),
            url: "https://releases.ubuntu.com/24.04/ubuntu-24.04-desktop-amd64.iso".to_string(),
            destination_path: "C:\\Downloads\\ubuntu-24.04-desktop-amd64.iso".to_string(),
            filename: "ubuntu-24.04-desktop-amd64.iso".to_string(),
            total_bytes: 4_800_000_000,
            downloaded_bytes: 3_129_600_000,
            speed_bps: 18_400_000,
            status: TaskState::Transferring,
            progress_percent: 65.2,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
        TaskSummary {
            id: 2,
            uuid: "task-2".to_string(),
            url: "https://download.jetbrains.com/rustrover/RustRover-2024.1.tar.gz".to_string(),
            destination_path: "C:\\Downloads\\RustRover-2024.1.tar.gz".to_string(),
            filename: "RustRover-2024.1.tar.gz".to_string(),
            total_bytes: 850_000_000,
            downloaded_bytes: 238_000_000,
            speed_bps: 0,
            status: TaskState::Paused,
            progress_percent: 28.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
        TaskSummary {
            id: 3,
            uuid: "task-3".to_string(),
            url: "https://archlinux.org/iso/archlinux.iso".to_string(),
            destination_path: "C:\\Downloads\\archlinux.iso".to_string(),
            filename: "archlinux.iso".to_string(),
            total_bytes: 900_000_000,
            downloaded_bytes: 900_000_000,
            speed_bps: 0,
            status: TaskState::Completed,
            progress_percent: 100.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
        TaskSummary {
            id: 4,
            uuid: "task-4".to_string(),
            url: "https://corrupt.source/broken.bin".to_string(),
            destination_path: "C:\\Downloads\\broken.bin".to_string(),
            filename: "broken.bin".to_string(),
            total_bytes: 100_000,
            downloaded_bytes: 0,
            speed_bps: 0,
            status: TaskState::FatalError,
            progress_percent: 0.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
    ]
}

#[test]
fn test_ui_store_filtering_and_selection() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    // 1. Initial tasks verification
    store.set_initial_tasks(make_test_summaries(), &window);
    assert_eq!(model.row_count(), 4, "All tasks visible under 'all' filter");

    // 2. Filter Downloading
    store.set_filter("Downloading", &window);
    assert_eq!(model.row_count(), 1);
    assert_eq!(
        model.row_data(0).unwrap().status,
        TaskDisplayStatus::Downloading
    );

    // 3. Filter Paused
    store.set_filter("Paused", &window);
    assert_eq!(model.row_count(), 1);
    assert_eq!(model.row_data(0).unwrap().status, TaskDisplayStatus::Paused);

    // 4. Filter Completed
    store.set_filter("Completed", &window);
    assert_eq!(model.row_count(), 1);
    assert_eq!(
        model.row_data(0).unwrap().status,
        TaskDisplayStatus::Completed
    );

    // 5. Filter Failed
    store.set_filter("Failed", &window);
    assert_eq!(model.row_count(), 1);
    assert_eq!(model.row_data(0).unwrap().status, TaskDisplayStatus::Failed);

    // 6. Reset filter
    store.set_filter("All Tasks", &window);
    assert_eq!(model.row_count(), 4);

    // 7. Case-insensitive filename search
    store.set_search_query("UBUNTU", &window);
    assert_eq!(model.row_count(), 1);
    assert_eq!(model.row_data(0).unwrap().id.as_str(), "1");

    // 8. URL substring search
    store.set_search_query("jetbrains", &window);
    assert_eq!(model.row_count(), 1);
    assert_eq!(model.row_data(0).unwrap().id.as_str(), "2");

    // 9. No match
    store.set_search_query("nonexistent-file-query", &window);
    assert_eq!(model.row_count(), 0);

    // 10. Clear search
    store.set_search_query("", &window);
    assert_eq!(model.row_count(), 4);

    // 11. Selection preservation
    store.toggle_selection(2, &window);
    assert_eq!(store.selected_task_id, Some(2));

    // When filter is changed to Paused, Task 2 remains selected
    store.set_filter("Paused", &window);
    assert_eq!(store.selected_task_id, Some(2));

    // When filter excludes Task 2 (e.g. Completed), selection moves to visible Task 3
    store.set_filter("Completed", &window);
    assert_eq!(store.selected_task_id, Some(3));
}

#[test]
fn test_clipboard_read_write_roundtrip() {
    let sample_url = "https://fetchtrek.download/releases/v1.0.0/fetchtrek-setup.exe";
    let wrote = write_clipboard_text(sample_url);
    if wrote {
        let read = read_clipboard_text();
        assert_eq!(read.as_deref(), Some(sample_url));

        let detected = inspect_clipboard_for_url();
        assert_eq!(detected.as_deref(), Some(sample_url));
    }
}

#[test]
fn test_resolve_destination_file_path() {
    let existing_dir = std::env::temp_dir();
    let dir_str = existing_dir.to_string_lossy().to_string();
    assert_eq!(
        std::path::PathBuf::from(resolve_destination_file_path(&dir_str, "100Mb.dat", false)),
        existing_dir.join("100Mb.dat"),
        "Existing directory destination must join filename"
    );

    let new_dir = existing_dir.join("fetchtrek_nonexistent_folder_12345");
    let new_dir_str = new_dir.to_string_lossy().to_string();
    assert_eq!(
        std::path::PathBuf::from(resolve_destination_file_path(
            &new_dir_str,
            "movie.mp4",
            true
        )),
        new_dir.join("movie.mp4"),
        "New directory with explicit filename must join filename"
    );

    let explicit_file = existing_dir.join("custom_name.bin");
    let explicit_file_str = explicit_file.to_string_lossy().to_string();
    assert_eq!(
        std::path::PathBuf::from(resolve_destination_file_path(
            &explicit_file_str,
            "custom_name.bin",
            true
        )),
        explicit_file,
        "Full file path must not double-append filename"
    );

    let empty_resolved =
        std::path::PathBuf::from(resolve_destination_file_path("", "100Mb.dat", false));
    assert_eq!(
        empty_resolved.file_name().and_then(|n| n.to_str()),
        Some("100Mb.dat"),
        "Empty destination must fall back to default downloads dir joined with filename"
    );
}

#[test]
fn test_format_eta_unknown_total_bytes_returns_placeholder() {
    assert_eq!(format_eta(0, 500, 100), "--:--:--");
    assert_eq!(format_eta(1000, 1000, 100), "Done");
    assert_eq!(format_eta(1000, 500, 100), "00:00:05");
}

#[test]
fn test_apply_telemetry_updates_total_bytes_progress_eta_and_chunks() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    let mut record = TaskModelRecord::new(
        1,
        "100Mb.dat".to_string(),
        "https://proof.ovh.net/files/100Mb.dat".to_string(),
        "C:\\Downloads\\100Mb.dat".to_string(),
    );
    record.connection_count = 4;
    record.status = TaskState::Transferring;
    store.add_task(record, &window);

    let snapshot = TelemetrySnapshot {
        timestamp_ms: 1_000,
        global_download_speed_bps: 100,
        global_upload_speed_bps: 0,
        active_task_count: 1,
        tasks: vec![TaskProgress {
            task_id: 1,
            downloaded_bytes: 500,
            total_bytes: 1_000,
            speed_bps: 100,
            active_connections: 4,
            status: TaskState::Transferring,
            segments: Vec::new(),
        }],
    };

    store.apply_telemetry(&snapshot, &window);

    let row = model.row_data(0).expect("row 0");
    assert_eq!(row.total_size_formatted.as_str(), "1000 B");
    assert!((row.progress - 0.5).abs() < 0.001);
    assert_eq!(row.progress_percent_formatted.as_str(), "50.0%");
    assert_eq!(row.eta_formatted.as_str(), "00:00:05");

    let inspector = window.get_inspector_details();
    assert_eq!(inspector.total_size_formatted.as_str(), "1000 B");
    assert_eq!(inspector.eta_formatted.as_str(), "00:00:05");
    assert_eq!(inspector.chunks.row_count(), 4);
    assert!(
        inspector.chunks.row_data(0).unwrap().width_ratio > 0.0,
        "Chunk slices must have non-zero width once total_bytes arrives"
    );
}

#[test]
fn test_sync_tasks_reconciles_completion_and_preserves_history_and_selection() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    let mut active_summary = make_test_summaries().into_iter().next().unwrap();
    active_summary.id = 7;
    active_summary.total_bytes = 1_000;
    active_summary.downloaded_bytes = 500;
    active_summary.speed_bps = 2_000_000;
    active_summary.status = TaskState::Transferring;

    store.set_initial_tasks(vec![active_summary.clone()], &window);
    assert_eq!(store.selected_task_id, Some(7));

    let mut completed_summary = active_summary;
    completed_summary.downloaded_bytes = 1_000;
    completed_summary.speed_bps = 0;
    completed_summary.status = TaskState::Completed;
    completed_summary.progress_percent = 100.0;

    store.sync_tasks(vec![completed_summary], &window);

    let row = model.row_data(0).expect("row 0");
    assert_eq!(row.status, TaskDisplayStatus::Completed);
    assert!((row.progress - 1.0).abs() < 0.001);
    assert_eq!(window.get_count_completed(), 1);
    assert_eq!(window.get_count_downloading(), 0);
    assert_eq!(store.selected_task_id, Some(7));
    let inspector = window.get_inspector_details();
    assert_ne!(
        inspector.peak_speed_formatted.as_str(),
        "--",
        "Existing speed history must be preserved across sync_tasks"
    );
}

#[test]
fn test_detect_missing_active_tasks() {
    let mut active_ids = HashSet::from([1_i64]);
    let still_active = TelemetrySnapshot {
        timestamp_ms: 100,
        global_download_speed_bps: 100,
        global_upload_speed_bps: 0,
        active_task_count: 1,
        tasks: vec![TaskProgress {
            task_id: 1,
            downloaded_bytes: 50,
            total_bytes: 100,
            speed_bps: 100,
            active_connections: 4,
            status: TaskState::Transferring,
            segments: Vec::new(),
        }],
    };
    assert!(!detect_missing_active_tasks(&active_ids, &still_active));

    let finished_snapshot = TelemetrySnapshot {
        timestamp_ms: 200,
        global_download_speed_bps: 0,
        global_upload_speed_bps: 0,
        active_task_count: 0,
        tasks: vec![],
    };
    assert!(detect_missing_active_tasks(&active_ids, &finished_snapshot));
    active_ids.clear();
    assert!(!detect_missing_active_tasks(
        &active_ids,
        &finished_snapshot
    ));
}

#[test]
fn test_should_refresh_on_response() {
    assert!(should_refresh_on_response(&IpcResponse::TaskCreated {
        task_id: 42,
        uuid: "u-42".to_string(),
    }));
    assert!(should_refresh_on_response(&IpcResponse::TaskUpdated {
        task_id: 42,
        status: TaskState::Paused,
    }));
    assert!(should_refresh_on_response(&IpcResponse::TaskCancelled {
        task_id: 42,
    }));
    assert!(should_refresh_on_response(&IpcResponse::Error {
        code: 500,
        message: "probe failed".to_string(),
    }));
    assert!(!should_refresh_on_response(&IpcResponse::Pong));
    assert!(!should_refresh_on_response(&IpcResponse::TaskList {
        tasks: vec![],
    }));
}

#[test]
fn test_sync_tasks_drops_stale_ids_and_adopts_daemon_id() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    let stale = TaskModelRecord::new(
        1,
        "100Mb.dat".to_string(),
        "https://proof.ovh.net/files/100Mb.dat".to_string(),
        "C:\\Downloads\\100Mb.dat".to_string(),
    );
    store.add_task(stale, &window);

    let mut daemon_summary = make_test_summaries().into_iter().next().unwrap();
    daemon_summary.id = 42;
    daemon_summary.filename = "100Mb.dat".to_string();

    store.sync_tasks(vec![daemon_summary], &window);

    assert_eq!(model.row_count(), 1);
    assert_eq!(model.row_data(0).unwrap().id.as_str(), "42");
    assert_eq!(store.selected_task_id, Some(42));
}

#[test]
fn test_remove_task_and_post_cancel_sync_drops_stale_telemetry_and_failed_tasks() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    let summaries = make_test_summaries();
    let failed_only = vec![summaries[3].clone()];
    store.set_initial_tasks(vec![summaries[0].clone(), summaries[3].clone()], &window);
    assert_eq!(window.get_count_all(), 2);
    assert_eq!(window.get_count_failed(), 1);

    // User removes active task #1 optimistically, then an in-flight telemetry event arrives for #1
    store.remove_task(1, &window);
    assert_eq!(window.get_count_all(), 1);

    let in_flight_snapshot = TelemetrySnapshot {
        timestamp_ms: 500,
        global_download_speed_bps: 1024,
        global_upload_speed_bps: 0,
        active_task_count: 1,
        tasks: vec![TaskProgress {
            task_id: 1,
            downloaded_bytes: 100,
            total_bytes: 1000,
            speed_bps: 1024,
            active_connections: 4,
            status: TaskState::Transferring,
            segments: Vec::new(),
        }],
    };
    store.apply_telemetry(&in_flight_snapshot, &window);
    assert_eq!(window.get_count_all(), 2);

    // Post-TaskCancelled ListTasks reconciliation drops phantom #1 cleanly
    store.sync_tasks(failed_only, &window);
    assert_eq!(model.row_count(), 1);
    assert_eq!(model.row_data(0).unwrap().id.as_str(), "4");
    assert_eq!(window.get_count_all(), 1);
    assert_eq!(window.get_count_failed(), 1);

    // Removing the remaining failed task clears counts and inspector selection
    store.remove_task(4, &window);
    store.sync_tasks(vec![], &window);
    assert_eq!(model.row_count(), 0);
    assert_eq!(window.get_count_all(), 0);
    assert_eq!(window.get_count_failed(), 0);
    assert!(!window.get_inspector_details().has_selection);
}

#[test]
fn test_focus_task_separates_inspect_from_batch_selection_and_arrow_keys() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());
    store.set_initial_tasks(make_test_summaries(), &window);

    // Focus task 2 without ticking checkbox
    store.focus_task(2, &window);
    assert_eq!(store.selected_task_id, Some(2));
    assert_eq!(window.get_selected_count(), 0);
    assert_eq!(window.get_focused_task_id().as_str(), "2");

    // Keyboard arrow move advances focus cleanly
    store.move_focus(1, &window);
    assert_eq!(store.selected_task_id, Some(3));
    assert_eq!(window.get_selected_count(), 0);

    // Toggling checkbox adds to batch selection independently
    store.toggle_selection(3, &window);
    assert_eq!(window.get_selected_count(), 1);

    // Clear filters resets category & search query
    store.set_filter("Failed", &window);
    store.set_search_query("broken", &window);
    assert_eq!(window.get_search_query().as_str(), "broken");
    assert_eq!(model.row_count(), 1);
    store.clear_filters(&window);
    assert_eq!(model.row_count(), 4);
    assert_eq!(window.get_active_category().as_str(), "All Tasks");
    assert_eq!(window.get_search_query().as_str(), "");
}

#[test]
fn test_protocol_filtering_and_theme_tokens() {
    assert_eq!(infer_protocol("https://cdn.site/live/master.m3u8"), "hls");
    assert_eq!(infer_protocol("https://cdn.site/dash/manifest.mpd"), "dash");
    assert_eq!(infer_protocol("https://cdn.site/file.iso"), "http");
    assert_eq!(infer_protocol("magnet:?xt=urn:btih:1234"), "http");

    assert_eq!(
        parse_urls_from_text("# comment\n  https://a.com/1.zip  \n\nhttps://b.com/2.zip\n"),
        vec![
            "https://a.com/1.zip".to_string(),
            "https://b.com/2.zip".to_string()
        ]
    );

    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    let mut summaries = make_test_summaries();
    summaries[1].protocol = "hls".to_string();
    summaries[2].protocol = "dash".to_string();
    store.set_initial_tasks(summaries, &window);

    store.set_filter("Direct HTTP/S", &window);
    assert_eq!(model.row_count(), 2);
    assert_eq!(model.row_data(0).unwrap().id.as_str(), "1");
    assert_eq!(model.row_data(1).unwrap().id.as_str(), "4");

    store.set_filter("Media Streams", &window);
    assert_eq!(model.row_count(), 2);
    assert_eq!(model.row_data(0).unwrap().id.as_str(), "2");
    assert_eq!(model.row_data(1).unwrap().id.as_str(), "3");

    // Verify reactive theme switching & reduce-motion tokens
    let tokens = window.global::<DesignTokens>();
    tokens.set_theme_mode(2);
    assert!(tokens.get_is_light());
    tokens.set_theme_mode(3);
    assert!(tokens.get_is_amoled());
    tokens.set_reduce_motion(true);
    assert!(tokens.get_reduce_motion());
}

#[test]
fn test_user_settings_deserializes_legacy_without_reduce_motion() {
    let legacy_json = r#"{
        "theme_mode": 1,
        "start_on_boot": false,
        "minimize_to_tray": true,
        "show_notifications": true,
        "default_download_path": "C:\\Downloads",
        "sparse_preallocation": true,
        "cursor_rewind_kb": 64,
        "global_speed_limit_mb": 0,
        "max_active_tasks": 5,
        "default_connections": 4
    }"#;

    let parsed: UserSettingsData =
        serde_json::from_str(legacy_json).expect("legacy settings json must parse cleanly");
    assert_eq!(parsed.theme_mode, 1);
    assert!(!parsed.reduce_motion);
    assert_eq!(parsed.organization_mode, OrganizationMode::None);
    assert_eq!(parsed.column_widths, ColumnWidthsData::default());
    assert!(!should_refresh_on_response(
        &IpcResponse::SpeedLimitUpdated {
            bytes_per_sec: 1_048_576
        }
    ));
}

#[test]
fn test_extract_file_type_whitelist_and_misc_fallback() {
    for (name, expected) in [
        ("ubuntu-24.04.iso", "ISO"),
        ("track.mp3", "MP3"),
        ("clip.MP4", "MP4"),
        ("manual.pdf", "PDF"),
        ("setup.exe", "EXE"),
        ("bundle.7z", "7Z"),
        ("archive.tar.xz", "XZ"),
        ("webfonts.woff2", "WOFF2"),
        ("debian.torrent", "MISC"),
        ("README", "MISC"),
        ("weird.", "MISC"),
        ("data.unknownext99", "MISC"),
        ("temp.qzx", "MISC"),
    ] {
        let tag = extract_file_type(name);
        assert_eq!(tag, expected, "unexpected tag for {name}");
        assert!(tag.len() <= 5, "badge exceeds 5 chars for {name}: {tag}");
    }
}

#[test]
fn test_column_widths_persistence_and_auto_fit() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model);

    let mut summaries = make_test_summaries();
    summaries[0].filename =
        "very-long-ubuntu-24.04.2-live-server-amd64-custom-build.iso".to_string();
    store.set_initial_tasks(summaries, &window);

    let avail_w = 996.0;
    let defaults = ColumnWidthsData::default();
    let initial_fn_w = avail_w
        - (defaults.size
            + defaults.progress
            + defaults.status
            + defaults.speed
            + defaults.eta
            + defaults.actions);

    // Double-clicking FILENAME divider expands FILENAME by trading with adjacent & slack cols
    let fitted = store.auto_fit_column(0, defaults, avail_w);
    let fitted_fn_w = avail_w
        - (fitted.size
            + fitted.progress
            + fitted.status
            + fitted.speed
            + fitted.eta
            + fitted.actions);
    assert!(
        fitted_fn_w > initial_fn_w + 40.0,
        "FILENAME must expand to reveal long name (before={initial_fn_w}, after={fitted_fn_w})"
    );
    assert!(fitted.size >= MIN_SIZE_WIDTH);
    assert!(fitted.progress >= MIN_PROGRESS_WIDTH);

    // Double-clicking an oversized SIZE column tightens SIZE back down cleanly into PROGRESS
    let bloated_size = ColumnWidthsData {
        size: 190.0,
        ..defaults
    };
    let tightened = store.auto_fit_column(1, bloated_size, avail_w);
    assert!(tightened.size < bloated_size.size);
    assert!(tightened.progress > bloated_size.progress);

    // Clamping prevents fixed columns from exceeding avail_w - MIN_FILENAME_WIDTH
    let clamped = clamp_column_widths(
        ColumnWidthsData {
            size: 500.0,
            progress: 500.0,
            ..defaults
        },
        avail_w,
    );
    let sum = clamped.size
        + clamped.progress
        + clamped.status
        + clamped.speed
        + clamped.eta
        + clamped.actions;
    assert!(sum <= avail_w - 160.0 + 0.01);
}

#[test]
fn test_real_segments_and_last_error_inspector_projection() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model);
    store.notifications_enabled = false;

    let mut summaries = make_test_summaries();
    summaries[3].last_error = Some("HTTP 403 Forbidden".to_string());
    summaries[0].segments = vec![
        SegmentProgress {
            start_ratio: 0.0,
            width_ratio: 0.5,
            is_verified: true,
        },
        SegmentProgress {
            start_ratio: 0.5,
            width_ratio: 0.15,
            is_verified: false,
        },
    ];
    store.set_initial_tasks(summaries, &window);

    // Asymmetric segments from telemetry/summary replace uniform synthetic slices
    store.focus_task(1, &window);
    let details = window.get_inspector_details();
    assert_eq!(details.chunks.row_count(), 2);
    assert!((details.chunks.row_data(0).unwrap().width_ratio - 0.5).abs() < 0.001);
    assert!((details.chunks.row_data(1).unwrap().width_ratio - 0.15).abs() < 0.001);
    assert_eq!(details.cursors.row_count(), 1);
    assert!((details.cursors.row_data(0).unwrap().position_ratio - 0.65).abs() < 0.001);

    // Failed task exposes diagnostic error message in Inspector
    store.focus_task(4, &window);
    assert_eq!(
        window.get_inspector_details().last_error.as_str(),
        "HTTP 403 Forbidden"
    );

    // Resuming clears stale last_error immediately upon active telemetry
    let resumed_snap = TelemetrySnapshot {
        timestamp_ms: 999,
        global_download_speed_bps: 1024,
        global_upload_speed_bps: 0,
        active_task_count: 1,
        tasks: vec![TaskProgress {
            task_id: 4,
            downloaded_bytes: 1024,
            total_bytes: 100_000,
            speed_bps: 1024,
            active_connections: 1,
            status: TaskState::Transferring,
            segments: vec![SegmentProgress {
                start_ratio: 0.0,
                width_ratio: 0.01,
                is_verified: false,
            }],
        }],
    };
    store.apply_telemetry(&resumed_snap, &window);
    assert_eq!(window.get_inspector_details().last_error.as_str(), "");
}

#[test]
fn test_apply_telemetry_skips_redundant_inspector_and_idle_updates() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    let mut active_task = TaskModelRecord::new(
        1,
        "active.iso".to_string(),
        "https://example.com/active.iso".to_string(),
        "C:\\Downloads\\active.iso".to_string(),
    );
    active_task.status = TaskState::Transferring;
    active_task.total_bytes = 10_000;
    store.add_task(active_task, &window);

    let mut paused_task = TaskModelRecord::new(
        2,
        "paused.iso".to_string(),
        "https://example.com/paused.iso".to_string(),
        "C:\\Downloads\\paused.iso".to_string(),
    );
    paused_task.status = TaskState::Paused;
    paused_task.total_bytes = 5_000;
    store.add_task(paused_task, &window);

    // Focus paused task #2 so active telemetry for task #1 should not repaint inspector or counts.
    store.focus_task(2, &window);
    window.set_count_all(-999);
    let mut sentinel_details = window.get_inspector_details();
    sentinel_details.speed_formatted = "SENTINEL".into();
    window.set_inspector_details(sentinel_details);

    let active_snap = TelemetrySnapshot {
        timestamp_ms: 100,
        global_download_speed_bps: 2048,
        global_upload_speed_bps: 0,
        active_task_count: 1,
        tasks: vec![TaskProgress {
            task_id: 1,
            downloaded_bytes: 5_000,
            total_bytes: 10_000,
            speed_bps: 2048,
            active_connections: 2,
            status: TaskState::Transferring,
            segments: Vec::new(),
        }],
    };
    store.apply_telemetry(&active_snap, &window);

    assert_eq!(
        model.row_data(0).unwrap().speed_formatted.as_str(),
        "2.0 KB/s"
    );
    assert_eq!(window.get_aggregate_download_speed().as_str(), "2.0 KB/s");
    assert_eq!(window.get_count_all(), -999);
    assert_eq!(
        window.get_inspector_details().speed_formatted.as_str(),
        "SENTINEL"
    );

    // Idle transition updates aggregate speed once; repeated idle snapshots are no-ops.
    let idle_snap = TelemetrySnapshot {
        timestamp_ms: 200,
        global_download_speed_bps: 0,
        global_upload_speed_bps: 0,
        active_task_count: 0,
        tasks: Vec::new(),
    };
    store.apply_telemetry(&idle_snap, &window);
    assert_eq!(window.get_aggregate_download_speed().as_str(), "--");

    window.set_aggregate_download_speed("UNCHANGED".into());
    store.apply_telemetry(&idle_snap, &window);
    assert_eq!(window.get_aggregate_download_speed().as_str(), "UNCHANGED");
}

#[test]
fn test_visible_row_index_map_updates_across_filter_remove_and_telemetry() {
    let window = create_test_window();
    let model = Rc::new(VecModel::<TaskRowData>::default());
    let mut store = TaskStore::new(model.clone());

    let summaries: Vec<TaskSummary> = (1..=200)
        .map(|i| TaskSummary {
            id: i,
            uuid: format!("uuid-{i}"),
            url: format!("https://example.com/file_{i}.bin"),
            destination_path: format!("C:\\Downloads\\file_{i}.bin"),
            filename: format!("file_{i}.bin"),
            total_bytes: 10_000,
            downloaded_bytes: if i == 200 { 10_000 } else { 1_000 },
            status: match i % 3 {
                0 => TaskState::Paused,
                1 => TaskState::Transferring,
                _ => TaskState::Completed,
            },
            speed_bps: 0,
            progress_percent: 10.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        })
        .collect();
    store.set_initial_tasks(summaries, &window);

    assert_eq!(store.find_row_index_in_model(1), Some(0));
    assert_eq!(store.find_row_index_in_model(200), Some(199));

    // Filter to Downloading: only i % 3 == 1 stay visible; id=4 becomes visible index 1.
    store.set_filter("Downloading", &window);
    assert_eq!(store.find_row_index_in_model(1), Some(0));
    assert_eq!(store.find_row_index_in_model(2), None);
    assert_eq!(store.find_row_index_in_model(4), Some(1));

    // Telemetry updates both a visible row (#4) and a filtered-out row (#2) cleanly.
    let snap = TelemetrySnapshot {
        timestamp_ms: 100,
        global_download_speed_bps: 4096,
        global_upload_speed_bps: 0,
        active_task_count: 1,
        tasks: vec![TaskProgress {
            task_id: 4,
            downloaded_bytes: 5_000,
            total_bytes: 10_000,
            speed_bps: 4096,
            active_connections: 4,
            status: TaskState::Transferring,
            segments: Vec::new(),
        }],
    };
    store.apply_telemetry(&snap, &window);
    assert_eq!(model.row_data(1).unwrap().id.as_str(), "4");
    assert_eq!(
        model.row_data(1).unwrap().speed_formatted.as_str(),
        "4.0 KB/s"
    );

    // Removing task #1 shifts #4 to index 0 in O(1) index map.
    store.remove_task(1, &window);
    assert_eq!(store.find_row_index_in_model(1), None);
    assert_eq!(store.find_row_index_in_model(4), Some(0));
    assert_eq!(model.row_data(0).unwrap().id.as_str(), "4");
}

#[test]
fn test_organization_settings_serialization_and_ui_submission_consistency() {
    let default_dir = if cfg!(windows) {
        r"C:\Users\tester\Downloads"
    } else {
        "/home/tester/Downloads"
    };

    // Default directory (including trailing slash / case mismatch on Windows) delegates to daemon (`None`)
    assert_eq!(
        resolve_submission_destination(default_dir, default_dir, None),
        None
    );
    let with_slash = format!("{default_dir}/");
    assert_eq!(
        resolve_submission_destination(&with_slash, default_dir, Some("custom.mp4")),
        None
    );
    assert_eq!(resolve_submission_destination("", default_dir, None), None);

    // Explicit per-download custom directory/file overrides organization
    let custom_dir = std::env::temp_dir().join("fetchtrek_custom_dest_test");
    let custom_dir_str = custom_dir.to_string_lossy().to_string();
    assert_eq!(
        resolve_submission_destination(&custom_dir_str, default_dir, None),
        Some(custom_dir_str.clone())
    );
    assert_eq!(
        resolve_submission_destination(&custom_dir_str, default_dir, Some("renamed.zip")),
        Some(custom_dir.join("renamed.zip").to_string_lossy().to_string())
    );

    // Round-trip all OrganizationMode values in UserSettingsData JSON and Slint struct
    let window = create_test_window();
    for mode in [
        OrganizationMode::None,
        OrganizationMode::ByDate,
        OrganizationMode::ByCategory,
        OrganizationMode::ByExtension,
    ] {
        let settings = UserSettingsData {
            organization_mode: mode,
            ..Default::default()
        };
        let json = serde_json::to_string(&settings).expect("serialize settings");
        let restored: UserSettingsData = serde_json::from_str(&json).expect("deserialize settings");
        assert_eq!(restored.organization_mode, mode);

        let mut slint_settings = window.get_settings_data();
        slint_settings.organization_mode = mode.as_i32();
        window.set_settings_data(slint_settings);
        assert_eq!(
            OrganizationMode::from_i32(window.get_settings_data().organization_mode),
            mode
        );
    }
}
