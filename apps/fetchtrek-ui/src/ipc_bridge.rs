use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use fetchtrek_ipc::{
    connect_or_spawn_daemon, decode_response, decode_telemetry, encode_request, IpcClient,
    IpcRequest, IpcResponse, MessageType, TelemetrySnapshot,
};
use fetchtrek_types::OrganizationMode;
use slint::SharedString;
use tokio::sync::mpsc;
use tokio::time::sleep;

use crate::config::UserSettingsData;
use crate::store::with_store_mut;
use crate::MainWindow;

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum UiCommand {
    AddTask {
        url: String,
        destination_path: Option<String>,
        filename: Option<String>,
        connections: Option<usize>,
        user_agent: Option<String>,
        referer: Option<String>,
        cookies: Option<String>,
    },
    PauseTask(i64),
    ResumeTask(i64),
    CancelTask {
        task_id: i64,
        delete_file: bool,
    },
    SetSpeedLimit(u64),
    UpdateConfig {
        max_active_tasks: usize,
        cursor_rewind_kb: u32,
        sparse_preallocation: bool,
        global_speed_limit_bps: u64,
        default_download_dir: Option<String>,
        organization_mode: OrganizationMode,
    },
    ShutdownDaemon,
    PauseAll,
    ResumeAll,
}

#[derive(Clone)]
pub struct IpcBridgeHandle {
    pub command_tx: mpsc::Sender<UiCommand>,
    pub shutting_down: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    worker_done: Arc<AtomicBool>,
}

impl IpcBridgeHandle {
    pub fn request_shutdown_and_wait(&self, max_wait: Duration) {
        self.shutting_down.store(true, Ordering::Release);
        let _ = self.command_tx.try_send(UiCommand::ShutdownDaemon);
        self.shutdown_notify.notify_waiters();
        let deadline = Instant::now() + max_wait;
        while !self.worker_done.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

pub fn start_ipc_bridge(
    weak_window: slint::Weak<MainWindow>,
    settings_ref: Arc<RwLock<UserSettingsData>>,
) -> IpcBridgeHandle {
    let (command_tx, command_rx) = mpsc::channel(64);
    let shutting_down = Arc::new(AtomicBool::new(false));
    let shutdown_notify = Arc::new(tokio::sync::Notify::new());
    let worker_done = Arc::new(AtomicBool::new(false));
    let handle = IpcBridgeHandle {
        command_tx,
        shutting_down: Arc::clone(&shutting_down),
        shutdown_notify: Arc::clone(&shutdown_notify),
        worker_done: Arc::clone(&worker_done),
    };

    std::thread::Builder::new()
        .name("fetchtrek-ipc-worker".to_string())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("Failed to build Tokio runtime for IPC bridge");

            rt.block_on(run_bridge_worker(
                weak_window,
                settings_ref,
                command_rx,
                shutting_down,
                shutdown_notify,
            ));
            worker_done.store(true, Ordering::Release);
        })
        .expect("Failed to spawn IPC bridge background thread");

    handle
}

/// Returns true when any previously active task ID is missing from the latest telemetry snapshot.
pub fn detect_missing_active_tasks(
    prev_active: &HashSet<i64>,
    snapshot: &TelemetrySnapshot,
) -> bool {
    prev_active
        .iter()
        .any(|id| !snapshot.tasks.iter().any(|p| p.task_id == *id))
}

/// Returns true when an IPC response indicates daemon state changed and the task list should refresh.
pub fn should_refresh_on_response(resp: &IpcResponse) -> bool {
    matches!(
        resp,
        IpcResponse::TaskCreated { .. }
            | IpcResponse::TaskUpdated { .. }
            | IpcResponse::TaskCancelled { .. }
            | IpcResponse::Error { .. }
    )
}

async fn request_task_list(
    stream: &mut fetchtrek_ipc::IpcStream,
    correlation_gen: &AtomicU32,
) -> bool {
    let list_req = IpcRequest::ListTasks {
        status_filter: None,
    };
    let corr = correlation_gen.fetch_add(1, Ordering::Relaxed);
    if let Ok(frame) = encode_request(&list_req, corr) {
        return stream.write_frame(&frame).await.is_ok();
    }
    false
}

async fn run_bridge_worker(
    weak_window: slint::Weak<MainWindow>,
    settings_ref: Arc<RwLock<UserSettingsData>>,
    mut command_rx: mpsc::Receiver<UiCommand>,
    shutting_down: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
) {
    let endpoint = fetchtrek_ipc::default_endpoint();
    let correlation_gen = Arc::new(AtomicU32::new(1));
    let mut backoff = Duration::from_millis(500);
    let mut last_spawn_attempt: Option<Instant> = None;

    loop {
        if shutting_down.load(Ordering::Acquire) {
            return;
        }
        set_ui_daemon_status(&weak_window, "Connecting...");

        let connect_res = match IpcClient::try_connect_once(&endpoint).await {
            Ok(stream) => Ok(stream),
            Err(_)
                if !shutting_down.load(Ordering::Acquire)
                    && last_spawn_attempt
                        .map(|t| t.elapsed() >= Duration::from_secs(10))
                        .unwrap_or(true) =>
            {
                last_spawn_attempt = Some(Instant::now());
                connect_or_spawn_daemon(&endpoint).await
            }
            Err(e) => Err(e),
        };

        match connect_res {
            Ok(mut stream) => {
                backoff = Duration::from_millis(500);
                set_ui_daemon_status(&weak_window, "Connected");
                let mut known_active_ids: HashSet<i64> = HashSet::new();

                // Synchronize engine config on each daemon connect/reconnect
                let sync_req = settings_ref.read().ok().map(|s| IpcRequest::UpdateConfig {
                    max_active_tasks: s.max_active_tasks.clamp(1, 16) as usize,
                    cursor_rewind_kb: s.cursor_rewind_kb.max(0) as u32,
                    sparse_preallocation: s.sparse_preallocation,
                    global_speed_limit_bps: (s.global_speed_limit_mb.max(0) as u64) * 1024 * 1024,
                    default_download_dir: Some(s.default_download_path.clone()),
                    organization_mode: s.organization_mode,
                });
                if let Some(req) = sync_req {
                    let corr = correlation_gen.fetch_add(1, Ordering::Relaxed);
                    if let Ok(frame) = encode_request(&req, corr) {
                        if stream.write_frame(&frame).await.is_err() {
                            set_ui_daemon_status(&weak_window, "Disconnected");
                            sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_millis(4000));
                            continue;
                        }
                    }
                }

                // Request initial task list
                if !request_task_list(&mut stream, &correlation_gen).await {
                    set_ui_daemon_status(&weak_window, "Disconnected");
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_millis(4000));
                    continue;
                }

                // Session loop
                loop {
                    tokio::select! {
                        frame_res = stream.read_frame() => {
                            match frame_res {
                                Ok(frame) => {
                                    if frame.header.message_type == MessageType::Event.as_u8() {
                                        if let Ok(snapshot) = decode_telemetry(&frame) {
                                            if detect_missing_active_tasks(&known_active_ids, &snapshot)
                                                && !request_task_list(&mut stream, &correlation_gen).await
                                            {
                                                break;
                                            }
                                            known_active_ids = snapshot
                                                .tasks
                                                .iter()
                                                .filter(|p| p.status.is_active())
                                                .map(|p| p.task_id)
                                                .collect();

                                            let weak = weak_window.clone();
                                            let _ = slint::invoke_from_event_loop(move || {
                                                if let Some(win) = weak.upgrade() {
                                                    with_store_mut(|st| {
                                                        st.apply_telemetry(&snapshot, &win);
                                                    });
                                                }
                                            });
                                        }
                                    } else if frame.header.message_type == MessageType::Response.as_u8() {
                                        if let Ok((resp, _)) = decode_response(&frame) {
                                            if let IpcResponse::Error { code, ref message } = resp {
                                                eprintln!("[fetchtrek-ui] Daemon error ({code}): {message}");
                                            }
                                            if should_refresh_on_response(&resp)
                                                && !request_task_list(&mut stream, &correlation_gen).await
                                            {
                                                break;
                                            }
                                            if let IpcResponse::TaskList { tasks } = resp {
                                                known_active_ids = tasks
                                                    .iter()
                                                    .filter(|t| t.status.is_active())
                                                    .map(|t| t.id)
                                                    .collect();
                                                let weak = weak_window.clone();
                                                let _ = slint::invoke_from_event_loop(move || {
                                                    if let Some(win) = weak.upgrade() {
                                                        with_store_mut(|st| {
                                                            st.sync_tasks(tasks, &win);
                                                        });
                                                    }
                                                });
                                            }
                                        }
                                    }
                                }
                                Err(_) => {
                                    break;
                                }
                            }
                        }
                        cmd_opt = command_rx.recv() => {
                            match cmd_opt {
                                Some(UiCommand::ShutdownDaemon) => {
                                    let _ = handle_ui_command(
                                        UiCommand::ShutdownDaemon,
                                        &mut stream,
                                        &correlation_gen,
                                    )
                                    .await;
                                    let _ = tokio::time::timeout(
                                        Duration::from_millis(250),
                                        stream.read_frame(),
                                    )
                                    .await;
                                    return;
                                }
                                Some(cmd) => {
                                    if !handle_ui_command(cmd, &mut stream, &correlation_gen).await {
                                        break;
                                    }
                                }
                                None => return,
                            }
                        }
                    }
                }

                set_ui_daemon_status(&weak_window, "Disconnected");
            }
            Err(_) => {
                set_ui_daemon_status(&weak_window, "Connecting...");
            }
        }

        tokio::select! {
            _ = shutdown_notify.notified() => {
                if shutting_down.load(Ordering::Acquire) {
                    return;
                }
            }
            _ = sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(Duration::from_millis(4000));
    }
}

async fn handle_ui_command(
    cmd: UiCommand,
    stream: &mut fetchtrek_ipc::IpcStream,
    correlation_gen: &AtomicU32,
) -> bool {
    let requests: Vec<IpcRequest> = match cmd {
        UiCommand::AddTask {
            url,
            destination_path,
            filename,
            connections,
            user_agent,
            referer,
            cookies,
        } => vec![IpcRequest::AddTask {
            url,
            destination_path,
            filename,
            connections,
            headers: None,
            cookies,
            user_agent,
            referer,
        }],
        UiCommand::PauseTask(task_id) => vec![IpcRequest::PauseTask { task_id }],
        UiCommand::ResumeTask(task_id) => vec![IpcRequest::ResumeTask { task_id }],
        UiCommand::CancelTask {
            task_id,
            delete_file,
        } => vec![IpcRequest::CancelTask {
            task_id,
            delete_file,
        }],
        UiCommand::SetSpeedLimit(bytes_per_sec) => {
            vec![IpcRequest::SetSpeedLimit { bytes_per_sec }]
        }
        UiCommand::UpdateConfig {
            max_active_tasks,
            cursor_rewind_kb,
            sparse_preallocation,
            global_speed_limit_bps,
            default_download_dir,
            organization_mode,
        } => vec![IpcRequest::UpdateConfig {
            max_active_tasks,
            cursor_rewind_kb,
            sparse_preallocation,
            global_speed_limit_bps,
            default_download_dir,
            organization_mode,
        }],
        UiCommand::ShutdownDaemon => vec![IpcRequest::Shutdown],
        UiCommand::PauseAll => vec![],
        UiCommand::ResumeAll => vec![],
    };

    for req in requests {
        let corr = correlation_gen.fetch_add(1, Ordering::Relaxed);
        if let Ok(frame) = encode_request(&req, corr) {
            if stream.write_frame(&frame).await.is_err() {
                return false;
            }
        }
    }

    true
}

fn set_ui_daemon_status(weak_window: &slint::Weak<MainWindow>, status: &'static str) {
    let weak = weak_window.clone();
    let _ = slint::invoke_from_event_loop(move || {
        if let Some(win) = weak.upgrade() {
            win.set_daemon_status(SharedString::from(status));
        }
    });
}
