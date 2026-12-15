#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::rc::Rc;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use fetchtrek_ipc::TaskSummary;
use fetchtrek_types::TaskState;
use fetchtrek_ui::clipboard;
use fetchtrek_ui::config;
use fetchtrek_ui::ipc_bridge::{self, IpcBridgeHandle, UiCommand};
use fetchtrek_ui::store::{init_store, with_store, with_store_mut};
use fetchtrek_ui::tray::{self, TrayAction};
use fetchtrek_ui::*;
use slint::VecModel;

fn perform_clean_shutdown(bridge: &IpcBridgeHandle) {
    bridge.request_shutdown_and_wait(Duration::from_millis(400));
    tray::shutdown_tray();
    let _ = slint::quit_event_loop();
}

fn create_initial_mock_summaries() -> Vec<TaskSummary> {
    vec![
        TaskSummary {
            id: 1,
            uuid: "mock-1".to_string(),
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
            uuid: "mock-2".to_string(),
            url: "https://download.jetbrains.com/rustrover/RustRover-2024.1.tar.gz".to_string(),
            destination_path: "C:\\Downloads\\RustRover-2024.1.tar.gz".to_string(),
            filename: "RustRover-2024.1.tar.gz".to_string(),
            total_bytes: 850_000_000,
            downloaded_bytes: 238_000_000,
            speed_bps: 12_100_000,
            status: TaskState::Transferring,
            progress_percent: 28.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
        TaskSummary {
            id: 3,
            uuid: "mock-3".to_string(),
            url: "https://storage.googleapis.com/models/TensorFlow-Models-v2.zip".to_string(),
            destination_path: "C:\\Downloads\\TensorFlow-Models-v2.zip".to_string(),
            filename: "TensorFlow-Models-v2.zip".to_string(),
            total_bytes: 1_200_000_000,
            downloaded_bytes: 540_000_000,
            speed_bps: 0,
            status: TaskState::Paused,
            progress_percent: 45.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
        TaskSummary {
            id: 4,
            uuid: "mock-4".to_string(),
            url: "https://geo.mirror.pkgbuild.com/iso/latest/archlinux-x86_64.iso".to_string(),
            destination_path: "C:\\Downloads\\archlinux-x86_64.iso".to_string(),
            filename: "archlinux-x86_64.iso".to_string(),
            total_bytes: 980_000_000,
            downloaded_bytes: 0,
            speed_bps: 0,
            status: TaskState::Queued,
            progress_percent: 0.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
        TaskSummary {
            id: 5,
            uuid: "mock-5".to_string(),
            url: "https://github.com/FetchTrek/cli/releases/download/v0.1.0/FetchTrek-CLI.msi"
                .to_string(),
            destination_path: "C:\\Downloads\\FetchTrek-CLI.msi".to_string(),
            filename: "FetchTrek-CLI.msi".to_string(),
            total_bytes: 14_200_000,
            downloaded_bytes: 14_200_000,
            speed_bps: 0,
            status: TaskState::Completed,
            progress_percent: 100.0,
            protocol: "http".to_string(),
            last_error: None,
            segments: Vec::new(),
        },
    ]
}

fn to_slint_settings(s: &config::UserSettingsData) -> UserSettingsData {
    UserSettingsData {
        theme_mode: s.theme_mode,
        reduce_motion: s.reduce_motion,
        minimize_to_tray: s.minimize_to_tray,
        show_notifications: s.show_notifications,
        default_download_path: s.default_download_path.clone().into(),
        sparse_preallocation: s.sparse_preallocation,
        cursor_rewind_kb: s.cursor_rewind_kb,
        global_speed_limit_mb: s.global_speed_limit_mb,
        max_active_tasks: s.max_active_tasks,
        default_connections: s.default_connections,
    }
}

fn to_slint_column_widths(cw: &config::ColumnWidthsData) -> TableColumnWidths {
    TableColumnWidths {
        size: cw.size,
        progress: cw.progress,
        status: cw.status,
        speed: cw.speed,
        eta: cw.eta,
        actions: cw.actions,
    }
}

fn from_slint_column_widths(cw: &TableColumnWidths) -> config::ColumnWidthsData {
    config::ColumnWidthsData {
        size: cw.size,
        progress: cw.progress,
        status: cw.status,
        speed: cw.speed,
        eta: cw.eta,
        actions: cw.actions,
    }
}

fn persist_column_widths(
    settings_ref: &Arc<RwLock<config::UserSettingsData>>,
    cw: config::ColumnWidthsData,
) {
    if let Ok(mut lock) = settings_ref.write() {
        lock.column_widths = cw;
        let _ = config::save_settings(&lock);
    }
}

fn apply_ui_settings(win: &MainWindow, settings: &config::UserSettingsData) {
    win.global::<DesignTokens>()
        .set_theme_mode(settings.theme_mode);
    win.global::<DesignTokens>()
        .set_reduce_motion(settings.reduce_motion);
    win.set_table_column_widths(to_slint_column_widths(&settings.column_widths));
    let notify = settings.show_notifications;
    with_store_mut(|st| {
        st.notifications_enabled = notify;
    });
}

fn non_empty_opt(s: &str) -> Option<String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[derive(Default)]
struct SubmitTaskSpec<'a> {
    url: &'a str,
    dest_dir: &'a str,
    explicit_filename: Option<&'a str>,
    connections: Option<usize>,
    user_agent: Option<String>,
    referer: Option<String>,
    cookies: Option<String>,
}

fn submit_url_task(cmd_tx: &tokio::sync::mpsc::Sender<UiCommand>, spec: SubmitTaskSpec<'_>) {
    let url = spec.url.trim().to_string();
    if url.is_empty() {
        return;
    }

    let explicit = spec
        .explicit_filename
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let filename = if let Some(name) = explicit {
        Some(name.to_string())
    } else if url.starts_with("magnet:?") {
        None
    } else {
        url.rsplit(['/', '\\'])
            .next()
            .filter(|s| !s.is_empty())
            .map(|s| s.split('?').next().unwrap_or(s).to_string())
    };
    let task_name = filename
        .clone()
        .unwrap_or_else(|| "download.bin".to_string());
    let dest_path =
        config::resolve_destination_file_path(spec.dest_dir.trim(), &task_name, explicit.is_some());

    let _ = cmd_tx.try_send(UiCommand::AddTask {
        url,
        destination_path: Some(dest_path),
        filename,
        connections: spec.connections,
        user_agent: spec.user_agent,
        referer: spec.referer,
        cookies: spec.cookies,
    });
}

fn reveal_in_file_manager(path: &str) {
    #[cfg(target_os = "windows")]
    {
        let _ = std::process::Command::new("explorer.exe")
            .arg("/select,")
            .arg(path)
            .spawn();
    }

    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open")
            .arg("-R")
            .arg(path)
            .spawn();
    }

    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        let p = std::path::Path::new(path);
        let dir = p.parent().unwrap_or(p);
        let _ = std::process::Command::new("xdg-open").arg(dir).spawn();
    }
}

fn main() -> Result<(), slint::PlatformError> {
    let args: Vec<String> = std::env::args().collect();
    let load_mock_data = args.iter().any(|a| a == "--mock-data" || a == "--demo");
    let show_modal_flag = args
        .iter()
        .any(|a| a == "--show-add-modal" || a == "--show-settings-modal");

    // Single-instance guard for normal interactive launches (skips screenshot/demo runs)
    let _single_instance_guard = if !load_mock_data && !show_modal_flag {
        match tray::acquire_single_instance() {
            Some(guard) => Some(guard),
            None => return Ok(()),
        }
    } else {
        None
    };

    let main_window = MainWindow::new()?;
    let tasks_model = Rc::new(VecModel::<TaskRowData>::default());

    main_window.set_tasks(tasks_model.clone().into());
    main_window.set_daemon_status("Connecting...".into());
    init_store(tasks_model);

    // Load persisted settings and synchronize Slint tokens + model
    let initial_settings = config::load_settings();
    let current_settings = Arc::new(RwLock::new(initial_settings.clone()));
    main_window.set_settings_data(to_slint_settings(&initial_settings));
    apply_ui_settings(&main_window, &initial_settings);

    let bridge = ipc_bridge::start_ipc_bridge(main_window.as_weak(), current_settings.clone());

    // Intercept window close request for minimize-to-tray or clean full shutdown
    {
        let settings_for_close = current_settings.clone();
        let close_bridge = bridge.clone();
        main_window.window().on_close_requested(move || {
            let minimize = settings_for_close
                .read()
                .map(|s| s.minimize_to_tray)
                .unwrap_or(true);
            if minimize {
                slint::CloseRequestResponse::HideWindow
            } else {
                perform_clean_shutdown(&close_bridge);
                slint::CloseRequestResponse::HideWindow
            }
        });
    }

    if load_mock_data {
        with_store_mut(|st| {
            st.set_initial_tasks(create_initial_mock_summaries(), &main_window);
            if let Some(record) = st.tasks.get_mut(&1) {
                for i in 0..60 {
                    let speed = 12_000_000 + ((i * 350_000) % 8_000_000);
                    record.push_speed(speed);
                }
            }
            st.update_inspector(&main_window);
        });
    }

    if args.iter().any(|a| a == "--show-add-modal") {
        let cur_dest = initial_settings.default_download_path.clone();
        main_window.set_add_form_data(AddTaskFormData {
            url: "https://releases.ubuntu.com/24.04/ubuntu-24.04-desktop-amd64.iso".into(),
            torrent_source: "".into(),
            batch_urls: "".into(),
            import_file_path: "".into(),
            destination_path: cur_dest.into(),
            filename: "ubuntu-24.04-desktop-amd64.iso".into(),
            connections: 4,
            referer: "".into(),
            user_agent: "".into(),
            cookies: "".into(),
            store_in_vault: true,
            active_tab: 0,
        });
        main_window.set_show_add_modal(true);
    } else if args.iter().any(|a| a == "--show-settings-modal") {
        main_window.set_show_settings_modal(true);
    }

    // Initialize System Tray
    {
        let weak_win = main_window.as_weak();
        let tray_bridge = bridge.clone();
        let tray_cmd_tx = bridge.command_tx.clone();
        tray::init_tray(move |action| match action {
            TrayAction::ShowWindow => {
                let weak = weak_win.clone();
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(win) = weak.upgrade() {
                        win.window().set_minimized(false);
                        let _ = win.show();
                    }
                });
            }
            TrayAction::PauseAll => {
                let tx = tray_cmd_tx.clone();
                let _ = slint::invoke_from_event_loop(move || {
                    let active = with_store(|st| st.get_active_ids()).unwrap_or_default();
                    for id in active {
                        let _ = tx.try_send(UiCommand::PauseTask(id));
                    }
                });
            }
            TrayAction::ResumeAll => {
                let tx = tray_cmd_tx.clone();
                let _ = slint::invoke_from_event_loop(move || {
                    let paused = with_store(|st| st.get_paused_or_queued_ids()).unwrap_or_default();
                    for id in paused {
                        let _ = tx.try_send(UiCommand::ResumeTask(id));
                    }
                });
            }
            TrayAction::Quit => {
                perform_clean_shutdown(&tray_bridge);
            }
        });
    }

    // Row click focuses inspector without flipping batch checkbox
    {
        let weak_win = main_window.as_weak();
        main_window.on_row_focused(move |id_str| {
            if let Ok(id) = id_str.parse::<i64>() {
                if let Some(win) = weak_win.upgrade() {
                    with_store_mut(|st| {
                        st.focus_task(id, &win);
                    });
                }
            }
        });
    }

    // Checkbox / Ctrl+Click toggles batch selection
    {
        let weak_win = main_window.as_weak();
        main_window.on_row_selected(move |id_str| {
            if let Ok(id) = id_str.parse::<i64>() {
                if let Some(win) = weak_win.upgrade() {
                    with_store_mut(|st| {
                        st.toggle_selection(id, &win);
                    });
                }
            }
        });
    }

    // Up / Down arrow key navigation
    {
        let weak_win = main_window.as_weak();
        main_window.on_row_move_focus(move |delta| {
            if let Some(win) = weak_win.upgrade() {
                with_store_mut(|st| {
                    st.move_focus(delta, &win);
                });
            }
        });
    }

    // Row toggle pause / resume / retry
    {
        let cmd_tx = bridge.command_tx.clone();
        main_window.on_row_toggle_pause_resume(move |id_str| {
            if let Ok(id) = id_str.parse::<i64>() {
                let is_active = with_store(|st| {
                    st.tasks
                        .get(&id)
                        .map(|t| t.status == fetchtrek_types::TaskState::Transferring)
                        .unwrap_or(false)
                })
                .unwrap_or(false);

                let cmd = if is_active {
                    UiCommand::PauseTask(id)
                } else {
                    UiCommand::ResumeTask(id)
                };
                let _ = cmd_tx.try_send(cmd);
            }
        });
    }

    // Row delete / remove
    {
        let cmd_tx = bridge.command_tx.clone();
        let weak_win = main_window.as_weak();
        main_window.on_row_delete(move |id_str| {
            if let Ok(id) = id_str.parse::<i64>() {
                let _ = cmd_tx.try_send(UiCommand::CancelTask {
                    task_id: id,
                    delete_file: false,
                });
                if let Some(win) = weak_win.upgrade() {
                    with_store_mut(|st| {
                        st.remove_task(id, &win);
                    });
                }
            }
        });
    }

    // Row open folder
    {
        main_window.on_row_open_folder(move |id_str| {
            if let Ok(id) = id_str.parse::<i64>() {
                if let Some(path) = with_store(|st| {
                    st.tasks
                        .get(&id)
                        .map(|t| t.destination_path.clone())
                        .unwrap_or_default()
                }) {
                    reveal_in_file_manager(&path);
                }
            }
        });
    }

    // Inspector open folder & copy URL
    main_window.on_open_folder_clicked(move |path| {
        reveal_in_file_manager(&path);
    });
    main_window.on_copy_url_clicked(move |url| {
        clipboard::write_clipboard_text(&url);
    });

    // Batch actions
    {
        let cmd_tx = bridge.command_tx.clone();
        main_window.on_batch_resume_clicked(move || {
            let selected = with_store(|st| st.get_selected_ids()).unwrap_or_default();
            for id in selected {
                let _ = cmd_tx.try_send(UiCommand::ResumeTask(id));
            }
        });
    }
    {
        let cmd_tx = bridge.command_tx.clone();
        main_window.on_batch_pause_clicked(move || {
            let selected = with_store(|st| st.get_selected_ids()).unwrap_or_default();
            for id in selected {
                let _ = cmd_tx.try_send(UiCommand::PauseTask(id));
            }
        });
    }
    {
        let cmd_tx = bridge.command_tx.clone();
        let weak_win = main_window.as_weak();
        main_window.on_batch_delete_clicked(move || {
            let selected = with_store(|st| st.get_selected_ids()).unwrap_or_default();
            for id in selected {
                let _ = cmd_tx.try_send(UiCommand::CancelTask {
                    task_id: id,
                    delete_file: false,
                });
                if let Some(win) = weak_win.upgrade() {
                    with_store_mut(|st| {
                        st.remove_task(id, &win);
                    });
                }
            }
        });
    }
    {
        let weak_win = main_window.as_weak();
        main_window.on_deselect_all_clicked(move || {
            if let Some(win) = weak_win.upgrade() {
                with_store_mut(|st| {
                    st.deselect_all(&win);
                });
            }
        });
    }

    // Open Add Download Modal
    {
        let weak_win = main_window.as_weak();
        let settings_ref = current_settings.clone();
        main_window.on_add_download_clicked(move || {
            if let Some(win) = weak_win.upgrade() {
                let cur_dest = settings_ref
                    .read()
                    .map(|s| s.default_download_path.clone())
                    .unwrap_or_else(|_| config::get_default_download_dir());
                let cur_conns = settings_ref
                    .read()
                    .map(|s| s.default_connections)
                    .unwrap_or(4);
                let detected_url = clipboard::inspect_clipboard_for_url().unwrap_or_default();
                let form = AddTaskFormData {
                    url: detected_url.into(),
                    torrent_source: "".into(),
                    batch_urls: "".into(),
                    import_file_path: "".into(),
                    destination_path: cur_dest.into(),
                    filename: "".into(),
                    connections: cur_conns,
                    referer: "".into(),
                    user_agent: "".into(),
                    cookies: "".into(),
                    store_in_vault: true,
                    active_tab: 0,
                };
                win.set_import_preview_count(0);
                win.set_add_form_data(form);
                win.set_show_add_modal(true);
            }
        });
    }

    // Modal Paste Clipboard
    {
        let weak_win = main_window.as_weak();
        main_window.on_add_modal_paste_clipboard(move || {
            if let Some(win) = weak_win.upgrade() {
                if let Some(text) = clipboard::read_clipboard_text() {
                    let mut data = win.get_add_form_data();
                    data.url = text.trim().into();
                    win.set_add_form_data(data);
                }
            }
        });
    }

    // Modal Browse Path (native OS folder picker)
    {
        let weak_win = main_window.as_weak();
        main_window.on_add_modal_browse_path(move || {
            if let Some(folder) = config::pick_folder_dialog("Select Save Directory") {
                if let Some(win) = weak_win.upgrade() {
                    let mut data = win.get_add_form_data();
                    data.destination_path = folder.into();
                    win.set_add_form_data(data);
                }
            }
        });
    }

    // Modal Browse .torrent
    {
        let weak_win = main_window.as_weak();
        main_window.on_add_modal_browse_torrent(move || {
            if let Some(file) = config::pick_file_dialog(
                "Select Torrent File",
                "Torrent Files (*.torrent)",
                "*.torrent",
            ) {
                if let Some(win) = weak_win.upgrade() {
                    let mut data = win.get_add_form_data();
                    data.torrent_source = file.into();
                    win.set_add_form_data(data);
                }
            }
        });
    }

    // Modal Browse URL list file
    {
        let weak_win = main_window.as_weak();
        main_window.on_add_modal_browse_import_file(move || {
            if let Some(file) = config::pick_file_dialog(
                "Select URL List File",
                "Text Lists (*.txt;*.urls;*.list)",
                "*.txt;*.urls;*.list",
            ) {
                let count = std::fs::read_to_string(&file)
                    .map(|raw| config::parse_urls_from_text(&raw).len() as i32)
                    .unwrap_or(0);
                if let Some(win) = weak_win.upgrade() {
                    let mut data = win.get_add_form_data();
                    data.import_file_path = file.into();
                    win.set_add_form_data(data);
                    win.set_import_preview_count(count);
                }
            }
        });
    }

    // Modal Cancel
    {
        let weak_win = main_window.as_weak();
        main_window.on_add_modal_cancel(move || {
            if let Some(win) = weak_win.upgrade() {
                win.set_show_add_modal(false);
            }
        });
    }

    // Modal Submit (handles all 4 tabs cleanly)
    {
        let weak_win = main_window.as_weak();
        let cmd_tx = bridge.command_tx.clone();
        main_window.on_add_modal_submit(move |form| {
            if let Some(win) = weak_win.upgrade() {
                win.set_show_add_modal(false);
                let conns = Some(form.connections.max(1) as usize);
                match form.active_tab {
                    0 => submit_url_task(
                        &cmd_tx,
                        SubmitTaskSpec {
                            url: &form.url,
                            dest_dir: &form.destination_path,
                            explicit_filename: Some(&form.filename),
                            connections: conns,
                            user_agent: non_empty_opt(&form.user_agent),
                            referer: non_empty_opt(&form.referer),
                            cookies: non_empty_opt(&form.cookies),
                        },
                    ),
                    1 => submit_url_task(
                        &cmd_tx,
                        SubmitTaskSpec {
                            url: &form.torrent_source,
                            dest_dir: &form.destination_path,
                            connections: conns,
                            ..Default::default()
                        },
                    ),
                    2 => {
                        for url in config::parse_urls_from_text(&form.batch_urls) {
                            submit_url_task(
                                &cmd_tx,
                                SubmitTaskSpec {
                                    url: &url,
                                    dest_dir: &form.destination_path,
                                    connections: conns,
                                    ..Default::default()
                                },
                            );
                        }
                    }
                    3 => {
                        if let Ok(raw) = std::fs::read_to_string(form.import_file_path.trim()) {
                            for url in config::parse_urls_from_text(&raw) {
                                submit_url_task(
                                    &cmd_tx,
                                    SubmitTaskSpec {
                                        url: &url,
                                        dest_dir: &form.destination_path,
                                        connections: conns,
                                        ..Default::default()
                                    },
                                );
                            }
                        }
                    }
                    _ => {}
                }
            }
        });
    }

    // Resume All / Pause All
    {
        let cmd_tx = bridge.command_tx.clone();
        main_window.on_resume_all_clicked(move || {
            let paused = with_store(|st| st.get_paused_or_queued_ids()).unwrap_or_default();
            for id in paused {
                let _ = cmd_tx.try_send(UiCommand::ResumeTask(id));
            }
        });
    }
    {
        let cmd_tx = bridge.command_tx.clone();
        main_window.on_pause_all_clicked(move || {
            let active = with_store(|st| st.get_active_ids()).unwrap_or_default();
            for id in active {
                let _ = cmd_tx.try_send(UiCommand::PauseTask(id));
            }
        });
    }

    // Open Settings Modal
    {
        let weak_win = main_window.as_weak();
        let settings_ref = current_settings.clone();
        main_window.on_settings_clicked(move || {
            if let Some(win) = weak_win.upgrade() {
                if let Ok(saved) = settings_ref.read() {
                    win.set_settings_data(to_slint_settings(&saved));
                }
                win.set_show_settings_modal(true);
            }
        });
    }

    // Live theme & reduce-motion preview inside Settings
    {
        let weak_win = main_window.as_weak();
        main_window.on_settings_live_theme_changed(move |mode| {
            if let Some(win) = weak_win.upgrade() {
                win.global::<DesignTokens>().set_theme_mode(mode);
            }
        });
    }
    {
        let weak_win = main_window.as_weak();
        main_window.on_settings_live_reduce_motion_changed(move |rm| {
            if let Some(win) = weak_win.upgrade() {
                win.global::<DesignTokens>().set_reduce_motion(rm);
            }
        });
    }

    // Settings Modal Cancel (restores saved theme + reduce_motion)
    {
        let weak_win = main_window.as_weak();
        let settings_ref = current_settings.clone();
        main_window.on_settings_modal_cancel(move || {
            if let Some(win) = weak_win.upgrade() {
                win.set_show_settings_modal(false);
                if let Ok(saved) = settings_ref.read() {
                    win.set_settings_data(to_slint_settings(&saved));
                    apply_ui_settings(&win, &saved);
                }
            }
        });
    }

    // Settings Modal Save
    {
        let weak_win = main_window.as_weak();
        let settings_ref = current_settings.clone();
        let cmd_tx = bridge.command_tx.clone();
        main_window.on_settings_modal_save(move |data| {
            if let Some(win) = weak_win.upgrade() {
                win.set_show_settings_modal(false);
                let existing_column_widths = settings_ref
                    .read()
                    .map(|s| s.column_widths)
                    .unwrap_or_default();
                let updated = config::UserSettingsData {
                    theme_mode: data.theme_mode,
                    reduce_motion: data.reduce_motion,
                    minimize_to_tray: data.minimize_to_tray,
                    show_notifications: data.show_notifications,
                    default_download_path: data.default_download_path.to_string(),
                    sparse_preallocation: data.sparse_preallocation,
                    cursor_rewind_kb: data.cursor_rewind_kb,
                    global_speed_limit_mb: data.global_speed_limit_mb.max(0),
                    max_active_tasks: data.max_active_tasks.clamp(1, 16),
                    default_connections: data.default_connections.clamp(1, 32),
                    column_widths: existing_column_widths,
                };
                apply_ui_settings(&win, &updated);
                let _ = cmd_tx.try_send(UiCommand::UpdateConfig {
                    max_active_tasks: updated.max_active_tasks as usize,
                    cursor_rewind_kb: updated.cursor_rewind_kb.max(0) as u32,
                    sparse_preallocation: updated.sparse_preallocation,
                    global_speed_limit_bps: (updated.global_speed_limit_mb as u64) * 1024 * 1024,
                    default_download_dir: Some(updated.default_download_path.clone()),
                });
                let _ = config::save_settings(&updated);
                if let Ok(mut lock) = settings_ref.write() {
                    *lock = updated;
                }
            }
        });
    }

    // Settings Modal Browse Path (native OS folder picker)
    {
        let weak_win = main_window.as_weak();
        main_window.on_settings_modal_browse_path(move || {
            if let Some(folder) = config::pick_folder_dialog("Select Default Download Directory") {
                if let Some(win) = weak_win.upgrade() {
                    let mut data = win.get_settings_data();
                    data.default_download_path = folder.into();
                    win.set_settings_data(data);
                }
            }
        });
    }

    // Search, Sidebar Filters, and Empty State Reset
    {
        let weak_win = main_window.as_weak();
        main_window.on_search_query_changed(move |query| {
            if let Some(win) = weak_win.upgrade() {
                with_store_mut(|st| {
                    st.set_search_query(&query, &win);
                });
            }
        });
    }
    {
        let weak_win = main_window.as_weak();
        main_window.on_filter_category_selected(move |category| {
            if let Some(win) = weak_win.upgrade() {
                with_store_mut(|st| {
                    st.set_filter(&category, &win);
                });
            }
        });
    }
    {
        let weak_win = main_window.as_weak();
        main_window.on_empty_clear_filters_clicked(move || {
            if let Some(win) = weak_win.upgrade() {
                with_store_mut(|st| {
                    st.clear_filters(&win);
                });
            }
        });
    }

    // Explorer/Excel-style column width persistence and double-click auto-fit
    {
        let settings_ref = current_settings.clone();
        main_window.on_table_column_widths_changed(move |cw| {
            persist_column_widths(&settings_ref, from_slint_column_widths(&cw));
        });
    }
    {
        let weak_win = main_window.as_weak();
        let settings_ref = current_settings.clone();
        main_window.on_table_column_auto_fit(move |col_idx, avail_width| {
            if let Some(win) = weak_win.upgrade() {
                let current = from_slint_column_widths(&win.get_table_column_widths());
                if let Some(fitted) =
                    with_store(|st| st.auto_fit_column(col_idx, current, avail_width))
                {
                    win.set_table_column_widths(to_slint_column_widths(&fitted));
                    persist_column_widths(&settings_ref, fitted);
                }
            }
        });
    }

    let res = main_window.run();
    tray::shutdown_tray();
    res
}
