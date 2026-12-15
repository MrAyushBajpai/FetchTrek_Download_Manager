use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use fetchtrek_ipc::{SegmentProgress, TaskProgress, TaskSummary, TelemetrySnapshot};
use fetchtrek_types::TaskState;
use slint::{Model, SharedString, VecModel};

use crate::{
    ChunkSlice, InspectorDetails, MainWindow, TaskDisplayStatus, TaskRowData, WorkerCursor,
};

thread_local! {
    static STORE: RefCell<Option<TaskStore>> = const { RefCell::new(None) };
}

pub fn init_store(slint_model: Rc<VecModel<TaskRowData>>) {
    STORE.with(|s| {
        *s.borrow_mut() = Some(TaskStore::new(slint_model));
    });
}

pub fn with_store_mut<F, R>(f: F) -> Option<R>
where
    F: FnOnce(&mut TaskStore) -> R,
{
    STORE.with(|s| s.borrow_mut().as_mut().map(f))
}

pub fn with_store<F, R>(f: F) -> Option<R>
where
    F: FnOnce(&TaskStore) -> R,
{
    STORE.with(|s| s.borrow().as_ref().map(f))
}

pub fn format_bytes(bytes: u64) -> String {
    if bytes >= 1024 * 1024 * 1024 {
        format!("{:.2} GB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
    } else if bytes >= 1024 * 1024 {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    } else if bytes >= 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{} B", bytes)
    }
}

pub fn format_speed(bps: u64) -> String {
    if bps == 0 {
        "--".to_string()
    } else if bps >= 1024 * 1024 {
        format!("{:.1} MB/s", bps as f64 / (1024.0 * 1024.0))
    } else if bps >= 1024 {
        format!("{:.1} KB/s", bps as f64 / 1024.0)
    } else {
        format!("{} B/s", bps)
    }
}

pub fn format_eta(total_bytes: u64, downloaded_bytes: u64, speed_bps: u64) -> String {
    if total_bytes > 0 && downloaded_bytes >= total_bytes {
        return "Done".to_string();
    }
    if total_bytes == 0 || speed_bps == 0 {
        return "--:--:--".to_string();
    }

    let remaining = total_bytes.saturating_sub(downloaded_bytes);
    let total_secs = remaining / speed_bps;
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;

    if hours > 99 {
        "> 99 hrs".to_string()
    } else {
        format!("{:02}:{:02}:{:02}", hours, mins, secs)
    }
}

const COMMON_FILE_TYPES: &[&str] = &[
    // Archives & Disk Images
    "ZIP", "RAR", "7Z", "TAR", "GZ", "TGZ", "XZ", "TXZ", "ZST", "BZ2", "LZ4", "CAB", "ISO", "IMG",
    "DMG", "VHD", "VHDX", "VMDK", "OVA", // Installers & Executables
    "EXE", "MSI", "MSIX", "APPX", "PKG", "DEB", "RPM", "APK", "AAB", "IPA", "DLL", "SO",
    // Audio
    "MP3", "WAV", "FLAC", "AAC", "M4A", "OGG", "OPUS", "WMA", "ALAC", "AIFF", "MID", "MIDI",
    // Video & Streaming
    "MP4", "MKV", "MOV", "AVI", "WEBM", "M4V", "FLV", "WMV", "MPEG", "MPG", "TS", "M3U8", "MPD",
    "SRT", "VTT", "ASS", // Images & Design
    "PNG", "JPG", "JPEG", "WEBP", "GIF", "SVG", "ICO", "BMP", "TIFF", "TIF", "AVIF", "HEIC", "PSD",
    "RAW", "FIG", "AI", "EPS", // Documents & Ebooks
    "PDF", "DOC", "DOCX", "XLS", "XLSX", "PPT", "PPTX", "CSV", "TSV", "TXT", "MD", "RTF", "ODT",
    "ODS", "ODP", "EPUB", "MOBI", "AZW3", "DJVU", // Fonts & Web / Data / Binary
    "TTF", "OTF", "WOFF", "WOFF2", "JSON", "XML", "YAML", "YML", "TOML", "INI", "CONF", "LOG",
    "SQL", "DB", "BIN", "DAT", "WASM", "HTML", "HTM", "CSS", "JS", "MJS", "JSX", "TSX", "PY", "RS",
    "GO", "JAVA", "C", "CPP", "H", "SH", "PS1", "BAT",
];

/// Returns a short (<= 5 char) uppercase badge tag for common file types, or "MISC" otherwise.
pub fn extract_file_type(filename: &str) -> String {
    let Some((_, raw_ext)) = filename.trim().rsplit_once('.') else {
        return "MISC".to_string();
    };
    let ext = raw_ext.trim().to_ascii_uppercase();
    if ext == "TORRENT" {
        return "TORR".to_string();
    }
    if ext.len() <= 5 && COMMON_FILE_TYPES.contains(&ext.as_str()) {
        ext
    } else {
        "MISC".to_string()
    }
}

pub fn map_task_state_to_display(state: TaskState) -> TaskDisplayStatus {
    match state {
        TaskState::Transferring
        | TaskState::Resolving
        | TaskState::Allocating
        | TaskState::PostProcessing => TaskDisplayStatus::Downloading,
        TaskState::Paused => TaskDisplayStatus::Paused,
        TaskState::Queued | TaskState::Retrying => TaskDisplayStatus::Queued,
        TaskState::Completed => TaskDisplayStatus::Completed,
        TaskState::FatalError => TaskDisplayStatus::Failed,
    }
}

pub fn infer_protocol(url: &str) -> String {
    let lower = url.trim().to_ascii_lowercase();
    if lower.starts_with("magnet:?") || lower.ends_with(".torrent") {
        "bittorrent".to_string()
    } else if lower.contains(".m3u8") {
        "hls".to_string()
    } else if lower.contains(".mpd") {
        "dash".to_string()
    } else {
        "http".to_string()
    }
}

#[derive(Clone, Debug)]
pub struct TaskModelRecord {
    pub id: i64,
    pub filename: String,
    pub file_type: String,
    pub protocol: String,
    pub source_url: String,
    pub destination_path: String,
    pub connection_count: usize,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub speed_bps: u64,
    pub status: TaskState,
    pub is_selected: bool,
    pub speed_history: [u64; 60],
    pub speed_idx: usize,
    pub last_error: Option<String>,
    pub segments: Vec<SegmentProgress>,
}

impl TaskModelRecord {
    pub fn new(id: i64, filename: String, source_url: String, destination_path: String) -> Self {
        let file_type = extract_file_type(&filename);
        let protocol = infer_protocol(&source_url);
        Self {
            id,
            filename,
            file_type,
            protocol,
            source_url,
            destination_path,
            connection_count: 4,
            total_bytes: 0,
            downloaded_bytes: 0,
            speed_bps: 0,
            status: TaskState::Queued,
            is_selected: false,
            speed_history: [0; 60],
            speed_idx: 0,
            last_error: None,
            segments: Vec::new(),
        }
    }

    pub fn push_speed(&mut self, speed: u64) {
        self.speed_history[self.speed_idx] = speed;
        self.speed_idx = (self.speed_idx + 1) % 60;
    }

    pub fn get_normalized_speed_history(&self) -> (Vec<f32>, String) {
        let peak = self.speed_history.iter().copied().max().unwrap_or(0);
        let peak_clamped = peak.max(1);

        let mut ordered = Vec::with_capacity(60);
        for i in 0..60 {
            let idx = (self.speed_idx + i) % 60;
            let val = self.speed_history[idx];
            ordered.push((val as f32 / peak_clamped as f32).clamp(0.0, 1.0));
        }

        (ordered, format_speed(peak))
    }

    pub fn get_chunk_slices_and_cursors(&self) -> (Vec<ChunkSlice>, Vec<WorkerCursor>) {
        if self.status == TaskState::Completed {
            return (
                vec![ChunkSlice {
                    start_ratio: 0.0,
                    width_ratio: 1.0,
                    is_verified: true,
                }],
                Vec::new(),
            );
        }

        if !self.segments.is_empty() {
            let chunks: Vec<ChunkSlice> = self
                .segments
                .iter()
                .map(|s| ChunkSlice {
                    start_ratio: s.start_ratio.clamp(0.0, 1.0),
                    width_ratio: s.width_ratio.clamp(0.0, 1.0),
                    is_verified: s.is_verified,
                })
                .collect();
            let cursors: Vec<WorkerCursor> = if self.status == TaskState::Transferring {
                self.segments
                    .iter()
                    .filter(|s| !s.is_verified)
                    .map(|s| WorkerCursor {
                        position_ratio: (s.start_ratio + s.width_ratio).clamp(0.0, 1.0),
                    })
                    .collect()
            } else {
                Vec::new()
            };
            return (chunks, cursors);
        }

        let num_conns = self.connection_count.max(1);
        let progress = if self.total_bytes > 0 {
            (self.downloaded_bytes as f32 / self.total_bytes as f32).clamp(0.0, 1.0)
        } else {
            0.0
        };

        let mut chunks = Vec::with_capacity(num_conns);
        let mut cursors = Vec::with_capacity(num_conns);

        let segment_width = 1.0 / num_conns as f32;
        for i in 0..num_conns {
            let start = i as f32 * segment_width;
            let filled = segment_width * progress;
            chunks.push(ChunkSlice {
                start_ratio: start,
                width_ratio: filled,
                is_verified: progress >= 1.0,
            });

            if self.status == TaskState::Transferring {
                cursors.push(WorkerCursor {
                    position_ratio: (start + filled).min(1.0),
                });
            }
        }

        (chunks, cursors)
    }

    pub fn to_row_data(&self) -> TaskRowData {
        let progress = if self.total_bytes > 0 {
            (self.downloaded_bytes as f32 / self.total_bytes as f32).clamp(0.0, 1.0)
        } else {
            0.0
        };

        let progress_percent_formatted = format!("{:.1}%", progress * 100.0);
        let speed_formatted = format_speed(self.speed_bps);
        let eta_formatted = format_eta(self.total_bytes, self.downloaded_bytes, self.speed_bps);

        TaskRowData {
            id: SharedString::from(self.id.to_string()),
            filename: SharedString::from(&self.filename),
            file_type: SharedString::from(&self.file_type),
            total_size_formatted: SharedString::from(format_bytes(self.total_bytes)),
            progress,
            progress_percent_formatted: SharedString::from(progress_percent_formatted),
            status: map_task_state_to_display(self.status),
            speed_formatted: SharedString::from(speed_formatted),
            eta_formatted: SharedString::from(eta_formatted),
            is_selected: self.is_selected,
        }
    }
}

pub struct TaskStore {
    pub tasks: HashMap<i64, TaskModelRecord>,
    pub id_order: Vec<i64>,
    pub slint_model: Rc<VecModel<TaskRowData>>,
    visible_row_indices: HashMap<i64, usize>,
    pub selected_task_id: Option<i64>,
    pub active_filter: String,
    pub search_query: String,
    pub notifications_enabled: bool,
    last_global_download_speed_bps: Option<u64>,
}

impl TaskStore {
    pub fn new(slint_model: Rc<VecModel<TaskRowData>>) -> Self {
        Self {
            tasks: HashMap::new(),
            id_order: Vec::new(),
            slint_model,
            visible_row_indices: HashMap::new(),
            selected_task_id: None,
            active_filter: "all".to_string(),
            search_query: String::new(),
            notifications_enabled: true,
            last_global_download_speed_bps: None,
        }
    }

    /// Determines if a given task matches the current active filter and search query.
    pub fn matches_filter(&self, record: &TaskModelRecord) -> bool {
        let cat = self.active_filter.trim().to_lowercase();
        let proto = record.protocol.trim().to_lowercase();
        let matches_cat = match cat.as_str() {
            "" | "all" | "all tasks" => true,
            "downloading" => matches!(
                record.status,
                TaskState::Transferring
                    | TaskState::Resolving
                    | TaskState::Allocating
                    | TaskState::PostProcessing
            ),
            "paused" => matches!(record.status, TaskState::Paused),
            "completed" => matches!(record.status, TaskState::Completed),
            "failed" => matches!(record.status, TaskState::FatalError),
            "queued" => matches!(record.status, TaskState::Queued | TaskState::Retrying),
            "direct http/s" | "http" | "https" => matches!(proto.as_str(), "" | "http" | "https"),
            "media streams" | "media" => matches!(proto.as_str(), "hls" | "dash"),
            "bittorrent" | "torrent" => {
                matches!(proto.as_str(), "bittorrent" | "torrent" | "magnet")
            }
            _ => true,
        };

        if !matches_cat {
            return false;
        }

        let query = self.search_query.trim().to_lowercase();
        if !query.is_empty() {
            let matches_filename = record.filename.to_lowercase().contains(&query);
            let matches_url = record.source_url.to_lowercase().contains(&query);
            if !matches_filename && !matches_url {
                return false;
            }
        }

        true
    }

    /// Rebuilds the Slint visible model based on active filters while preserving valid selection.
    pub fn rebuild_slint_model(&mut self, window: &MainWindow) {
        let mut row_items = Vec::with_capacity(self.id_order.len());
        self.visible_row_indices.clear();
        let mut first_visible_id = None;
        let mut visible_selected = false;

        for id in &self.id_order {
            if let Some(record) = self.tasks.get(id) {
                if self.matches_filter(record) {
                    if first_visible_id.is_none() {
                        first_visible_id = Some(*id);
                    }
                    if self.selected_task_id == Some(*id) {
                        visible_selected = true;
                    }
                    self.visible_row_indices.insert(*id, row_items.len());
                    row_items.push(record.to_row_data());
                }
            }
        }

        if !visible_selected {
            self.selected_task_id = first_visible_id;
        }

        self.slint_model.set_vec(row_items);
        self.refresh_counts(window);
        self.update_inspector(window);
    }

    /// Updates the active sidebar filter category and updates visible rows.
    pub fn set_filter(&mut self, category: &str, window: &MainWindow) {
        self.active_filter = category.to_string();
        window.set_active_category(category.into());
        self.rebuild_slint_model(window);
    }

    /// Updates the search query filter and updates visible rows.
    pub fn set_search_query(&mut self, query: &str, window: &MainWindow) {
        self.search_query = query.to_string();
        window.set_search_query(query.into());
        self.rebuild_slint_model(window);
    }

    pub fn set_initial_tasks(&mut self, summaries: Vec<TaskSummary>, window: &MainWindow) {
        self.tasks.clear();
        self.id_order.clear();
        self.sync_tasks(summaries, window);
    }

    /// Reconciles the UI task store with authoritative daemon summaries while preserving UI state.
    pub fn sync_tasks(&mut self, summaries: Vec<TaskSummary>, window: &MainWindow) {
        let mut new_order = Vec::with_capacity(summaries.len());
        let mut seen = HashSet::with_capacity(summaries.len());

        for summary in summaries {
            seen.insert(summary.id);
            new_order.push(summary.id);
            let file_type = extract_file_type(&summary.filename);

            if let Some(existing) = self.tasks.get_mut(&summary.id) {
                let was_completed = existing.status == TaskState::Completed;
                existing.filename = summary.filename;
                existing.file_type = file_type;
                existing.protocol = if summary.protocol.is_empty() {
                    infer_protocol(&summary.url)
                } else {
                    summary.protocol
                };
                existing.source_url = summary.url;
                existing.destination_path = summary.destination_path;
                if summary.total_bytes > 0 || summary.status == TaskState::Completed {
                    existing.total_bytes = summary.total_bytes;
                }
                existing.downloaded_bytes = summary.downloaded_bytes;
                existing.speed_bps = summary.speed_bps;
                existing.status = summary.status;
                existing.last_error = summary.last_error;
                if !summary.segments.is_empty() || summary.status != TaskState::Transferring {
                    existing.segments = summary.segments;
                    if !existing.segments.is_empty() {
                        existing.connection_count = existing.segments.len();
                    }
                }
                if summary.speed_bps > 0 {
                    existing.push_speed(summary.speed_bps);
                }
                if !was_completed
                    && existing.status == TaskState::Completed
                    && self.notifications_enabled
                {
                    crate::tray::show_completion_toast("Download Complete", &existing.filename);
                }
            } else {
                let protocol = if summary.protocol.is_empty() {
                    infer_protocol(&summary.url)
                } else {
                    summary.protocol
                };
                let conn_count = summary.segments.len().max(4);
                let mut record = TaskModelRecord {
                    id: summary.id,
                    filename: summary.filename,
                    file_type,
                    protocol,
                    source_url: summary.url,
                    destination_path: summary.destination_path,
                    connection_count: conn_count,
                    total_bytes: summary.total_bytes,
                    downloaded_bytes: summary.downloaded_bytes,
                    speed_bps: summary.speed_bps,
                    status: summary.status,
                    is_selected: false,
                    speed_history: [0; 60],
                    speed_idx: 0,
                    last_error: summary.last_error,
                    segments: summary.segments,
                };
                if record.speed_bps > 0 {
                    record.push_speed(record.speed_bps);
                }
                self.tasks.insert(summary.id, record);
            }
        }

        self.tasks.retain(|id, _| seen.contains(id));
        self.id_order = new_order;

        if self
            .selected_task_id
            .is_none_or(|id| !self.tasks.contains_key(&id))
        {
            self.selected_task_id = self.id_order.first().copied();
        }

        if !self.tasks.values().any(|t| t.status.is_active()) {
            self.set_aggregate_speed(0, window);
        }

        self.rebuild_slint_model(window);
    }

    fn set_aggregate_speed(&mut self, bps: u64, window: &MainWindow) {
        if self.last_global_download_speed_bps != Some(bps) {
            if self.last_global_download_speed_bps.is_none() {
                window.set_aggregate_upload_speed(SharedString::from("0.0 B/s"));
            }
            window.set_aggregate_download_speed(SharedString::from(format_speed(bps)));
            self.last_global_download_speed_bps = Some(bps);
        }
    }

    pub fn add_task(&mut self, record: TaskModelRecord, window: &MainWindow) {
        let id = record.id;
        self.tasks.insert(id, record);
        self.id_order.push(id);
        if self.selected_task_id.is_none() {
            self.selected_task_id = Some(id);
        }
        self.rebuild_slint_model(window);
    }

    pub fn find_row_index_in_model(&self, id: i64) -> Option<usize> {
        self.visible_row_indices.get(&id).copied()
    }

    pub fn apply_telemetry(&mut self, snapshot: &TelemetrySnapshot, window: &MainWindow) {
        if snapshot.tasks.is_empty()
            && snapshot.global_download_speed_bps == 0
            && self.last_global_download_speed_bps == Some(0)
        {
            return;
        }

        let mut filter_membership_changed = false;
        let mut selected_touched = false;

        for p in &snapshot.tasks {
            if self.selected_task_id == Some(p.task_id) {
                selected_touched = true;
            }
            if let Some(record) = self.tasks.get_mut(&p.task_id) {
                let old_status = record.status;
                if p.total_bytes > 0 {
                    record.total_bytes = p.total_bytes;
                }
                record.downloaded_bytes = p.downloaded_bytes;
                record.speed_bps = p.speed_bps;
                record.status = p.status;
                if p.active_connections > 0 {
                    record.connection_count = p.active_connections as usize;
                }
                if !p.segments.is_empty() {
                    record.segments = p.segments.clone();
                }
                if matches!(p.status, TaskState::Transferring | TaskState::Completed) {
                    record.last_error = None;
                }
                record.push_speed(p.speed_bps);

                if old_status != p.status {
                    filter_membership_changed = true;
                } else if !filter_membership_changed {
                    if let Some(&pos) = self.visible_row_indices.get(&p.task_id) {
                        let row_data = record.to_row_data();
                        self.slint_model.set_row_data(pos, row_data);
                    }
                }
            } else {
                self.add_or_update_from_progress(p);
                filter_membership_changed = true;
            }
        }

        self.set_aggregate_speed(snapshot.global_download_speed_bps, window);

        if filter_membership_changed {
            self.rebuild_slint_model(window);
        } else if selected_touched {
            self.update_inspector(window);
        }
    }

    fn add_or_update_from_progress(&mut self, p: &TaskProgress) {
        let filename = format!("Task-{}", p.task_id);
        let mut record = TaskModelRecord::new(
            p.task_id,
            filename,
            "https://fetchtrek.download/stream".to_string(),
            format!("C:\\Downloads\\task_{}.bin", p.task_id),
        );
        record.total_bytes = p.total_bytes;
        record.downloaded_bytes = p.downloaded_bytes;
        record.speed_bps = p.speed_bps;
        record.status = p.status;
        if p.active_connections > 0 {
            record.connection_count = p.active_connections as usize;
        }
        record.segments = p.segments.clone();
        record.push_speed(p.speed_bps);

        self.id_order.push(p.task_id);
        self.tasks.insert(p.task_id, record);
    }

    /// Focuses a task row for inspection without toggling its batch checkbox.
    pub fn focus_task(&mut self, id: i64, window: &MainWindow) {
        if self.tasks.contains_key(&id) {
            self.selected_task_id = Some(id);
            self.refresh_counts(window);
            self.update_inspector(window);
        }
    }

    pub fn toggle_selection(&mut self, id: i64, window: &MainWindow) {
        let visible_pos = self.visible_row_indices.get(&id).copied();
        if let Some(record) = self.tasks.get_mut(&id) {
            record.is_selected = !record.is_selected;
            if let Some(pos) = visible_pos {
                let row_data = record.to_row_data();
                self.slint_model.set_row_data(pos, row_data);
            }
        }
        self.selected_task_id = Some(id);
        self.refresh_counts(window);
        self.update_inspector(window);
    }

    /// Moves focus up or down across visible filtered rows for keyboard navigation.
    pub fn move_focus(&mut self, delta: i32, window: &MainWindow) {
        let count = self.slint_model.row_count();
        if count == 0 {
            return;
        }
        let current_idx = self
            .selected_task_id
            .and_then(|id| self.visible_row_indices.get(&id).copied());
        let next_idx = match current_idx {
            Some(idx) => ((idx as i32 + delta).clamp(0, (count - 1) as i32)) as usize,
            None if delta < 0 => count - 1,
            None => 0,
        };
        if let Some(row) = self.slint_model.row_data(next_idx) {
            if let Ok(id) = row.id.parse::<i64>() {
                self.focus_task(id, window);
            }
        }
    }

    /// Resets sidebar category and search query filters back to All Tasks.
    pub fn clear_filters(&mut self, window: &MainWindow) {
        self.active_filter = "All Tasks".to_string();
        self.search_query.clear();
        window.set_active_category("All Tasks".into());
        window.set_search_query("".into());
        self.rebuild_slint_model(window);
    }

    #[allow(dead_code)]
    pub fn select_task_for_inspection(&mut self, id: i64, window: &MainWindow) {
        self.selected_task_id = Some(id);
        self.update_inspector(window);
    }

    pub fn deselect_all(&mut self, window: &MainWindow) {
        for record in self.tasks.values_mut() {
            record.is_selected = false;
        }
        for i in 0..self.slint_model.row_count() {
            if let Some(mut row) = self.slint_model.row_data(i) {
                if row.is_selected {
                    row.is_selected = false;
                    self.slint_model.set_row_data(i, row);
                }
            }
        }
        self.refresh_counts(window);
    }

    pub fn remove_task(&mut self, id: i64, window: &MainWindow) {
        if let Some(pos) = self.id_order.iter().position(|item_id| *item_id == id) {
            self.id_order.remove(pos);
            self.tasks.remove(&id);
            if self.selected_task_id == Some(id) {
                self.selected_task_id = self.id_order.first().copied();
            }
            self.rebuild_slint_model(window);
        }
    }

    pub fn refresh_counts(&self, window: &MainWindow) {
        let mut all = 0;
        let mut downloading = 0;
        let mut paused = 0;
        let mut completed = 0;
        let mut failed = 0;
        let mut selected = 0;

        for record in self.tasks.values() {
            all += 1;
            if record.is_selected {
                selected += 1;
            }
            match record.status {
                TaskState::Transferring
                | TaskState::Resolving
                | TaskState::Allocating
                | TaskState::PostProcessing => downloading += 1,
                TaskState::Paused => paused += 1,
                TaskState::Completed => completed += 1,
                TaskState::FatalError => failed += 1,
                TaskState::Queued | TaskState::Retrying => {}
            }
        }

        window.set_count_all(all);
        window.set_count_downloading(downloading);
        window.set_count_paused(paused);
        window.set_count_completed(completed);
        window.set_count_failed(failed);
        window.set_selected_count(selected);
        window.set_focused_task_id(
            self.selected_task_id
                .map(|id| SharedString::from(id.to_string()))
                .unwrap_or_default(),
        );
    }

    pub fn update_inspector(&self, window: &MainWindow) {
        if let Some(id) = self.selected_task_id {
            if let Some(record) = self.tasks.get(&id) {
                let progress = if record.total_bytes > 0 {
                    (record.downloaded_bytes as f32 / record.total_bytes as f32).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                let progress_percent_formatted = format!("{:.1}%", progress * 100.0);
                let (speed_history, peak_speed_formatted) = record.get_normalized_speed_history();
                let (chunks, cursors) = record.get_chunk_slices_and_cursors();

                let details = InspectorDetails {
                    has_selection: true,
                    task_id: SharedString::from(record.id.to_string()),
                    filename: SharedString::from(&record.filename),
                    total_size_formatted: SharedString::from(format_bytes(record.total_bytes)),
                    downloaded_formatted: SharedString::from(format_bytes(record.downloaded_bytes)),
                    speed_formatted: SharedString::from(format_speed(record.speed_bps)),
                    eta_formatted: SharedString::from(format_eta(
                        record.total_bytes,
                        record.downloaded_bytes,
                        record.speed_bps,
                    )),
                    progress,
                    progress_percent_formatted: SharedString::from(progress_percent_formatted),
                    status: map_task_state_to_display(record.status),
                    source_url: SharedString::from(&record.source_url),
                    destination_path: SharedString::from(&record.destination_path),
                    connection_count: record.connection_count as i32,
                    chunks: Rc::new(VecModel::from(chunks)).into(),
                    cursors: Rc::new(VecModel::from(cursors)).into(),
                    speed_history: Rc::new(VecModel::from(speed_history)).into(),
                    peak_speed_formatted: SharedString::from(peak_speed_formatted),
                    last_error: record
                        .last_error
                        .as_deref()
                        .map(SharedString::from)
                        .unwrap_or_default(),
                };

                window.set_inspector_details(details);
                return;
            }
        }

        // Empty state when no task is selected
        window.set_inspector_details(InspectorDetails {
            has_selection: false,
            task_id: SharedString::default(),
            filename: SharedString::default(),
            total_size_formatted: SharedString::from("0 B"),
            downloaded_formatted: SharedString::from("0 B"),
            speed_formatted: SharedString::from("--"),
            eta_formatted: SharedString::from("--:--:--"),
            progress: 0.0,
            progress_percent_formatted: SharedString::from("0.0%"),
            status: TaskDisplayStatus::Queued,
            source_url: SharedString::default(),
            destination_path: SharedString::default(),
            connection_count: 0,
            chunks: Rc::new(VecModel::default()).into(),
            cursors: Rc::new(VecModel::default()).into(),
            speed_history: Rc::new(VecModel::default()).into(),
            peak_speed_formatted: SharedString::from("--"),
            last_error: SharedString::default(),
        });
    }

    pub fn get_active_ids(&self) -> Vec<i64> {
        self.tasks
            .values()
            .filter(|t| t.status == TaskState::Transferring)
            .map(|t| t.id)
            .collect()
    }

    pub fn get_paused_or_queued_ids(&self) -> Vec<i64> {
        self.tasks
            .values()
            .filter(|t| t.status == TaskState::Paused || t.status == TaskState::Queued)
            .map(|t| t.id)
            .collect()
    }

    pub fn get_selected_ids(&self) -> Vec<i64> {
        self.tasks
            .values()
            .filter(|t| t.is_selected)
            .map(|t| t.id)
            .collect()
    }

    /// Computes Excel-style auto-fit width for column `col_index` (`0..=5`) and trades
    /// space cleanly with its right neighbor (and extra slack columns when needed).
    pub fn auto_fit_column(
        &self,
        col_index: i32,
        current: crate::config::ColumnWidthsData,
        avail_width: f32,
    ) -> crate::config::ColumnWidthsData {
        if !(0..=5).contains(&col_index) {
            return clamp_column_widths(current, avail_width);
        }

        let mins = [
            MIN_FILENAME_WIDTH,
            MIN_SIZE_WIDTH,
            MIN_PROGRESS_WIDTH,
            MIN_STATUS_WIDTH,
            MIN_SPEED_WIDTH,
            MIN_ETA_WIDTH,
            MIN_ACTIONS_WIDTH,
        ];
        let total = avail_width.max(mins.iter().sum::<f32>());
        let clamped = clamp_column_widths(current, total);
        let fixed_sum = clamped.size
            + clamped.progress
            + clamped.status
            + clamped.speed
            + clamped.eta
            + clamped.actions;
        let mut w = [
            (total - fixed_sum).max(MIN_FILENAME_WIDTH),
            clamped.size,
            clamped.progress,
            clamped.status,
            clamped.speed,
            clamped.eta,
            clamped.actions,
        ];

        let target = self
            .measure_ideal_column_width(col_index)
            .max(mins[col_index as usize]);
        let idx = col_index as usize;
        let next = idx + 1;
        let delta = target - w[idx];

        if delta > 0.0 {
            let mut need = delta;
            let give_next = need.min((w[next] - mins[next]).max(0.0));
            w[idx] += give_next;
            w[next] -= give_next;
            need -= give_next;

            // If a double-clicked FILENAME or cell still overflows after exhausting immediate
            // neighbor slack, borrow remaining slack across downstream columns cleanly.
            if need > 0.5 && idx == 0 {
                for other in [2usize, 4, 5, 3, 6] {
                    if need <= 0.5 {
                        break;
                    }
                    let slack = (w[other] - mins[other]).max(0.0);
                    let take = need.min(slack);
                    w[idx] += take;
                    w[other] -= take;
                    need -= take;
                }
            }
        } else if delta < 0.0 {
            let give_back = (-delta).min((w[idx] - mins[idx]).max(0.0));
            w[idx] -= give_back;
            w[next] += give_back;
        }

        clamp_column_widths(
            crate::config::ColumnWidthsData {
                size: w[1],
                progress: w[2],
                status: w[3],
                speed: w[4],
                eta: w[5],
                actions: w[6],
            },
            total,
        )
    }

    fn measure_ideal_column_width(&self, col_index: i32) -> f32 {
        let visible: Vec<&TaskModelRecord> = self
            .id_order
            .iter()
            .filter_map(|id| self.tasks.get(id))
            .filter(|r| self.matches_filter(r))
            .collect();
        let rows: Vec<&TaskModelRecord> = if visible.is_empty() {
            self.tasks.values().collect()
        } else {
            visible
        };

        // 24px accounts for 10px left + 10px right inner padding plus 4px safety clearance.
        match col_index {
            0 => {
                let header_w = estimate_sans_width("FILENAME", 11.0) + 24.0;
                let max_row_w = rows
                    .iter()
                    .map(|r| 52.0 + 10.0 + estimate_sans_width(&r.filename, 13.0) + 28.0)
                    .fold(0.0_f32, f32::max);
                header_w.max(max_row_w)
            }
            1 => {
                let header_w = estimate_sans_width("SIZE", 11.0) + 24.0;
                let max_row_w = rows
                    .iter()
                    .map(|r| estimate_mono_width(&format_bytes(r.total_bytes)) + 24.0)
                    .fold(0.0_f32, f32::max);
                header_w.max(max_row_w)
            }
            2 => 204.0,
            3 => 132.0,
            4 => {
                let header_w = estimate_sans_width("SPEED", 11.0) + 24.0;
                let max_row_w = rows
                    .iter()
                    .map(|r| estimate_mono_width(&format_speed(r.speed_bps)) + 24.0)
                    .fold(0.0_f32, f32::max);
                header_w.max(max_row_w)
            }
            5 => {
                let header_w = estimate_sans_width("ETA", 11.0) + 24.0;
                let max_row_w = rows
                    .iter()
                    .map(|r| {
                        let eta = format_eta(r.total_bytes, r.downloaded_bytes, r.speed_bps);
                        estimate_mono_width(&eta) + 24.0
                    })
                    .fold(0.0_f32, f32::max);
                header_w.max(max_row_w)
            }
            _ => MIN_ACTIONS_WIDTH,
        }
    }
}

pub const MIN_FILENAME_WIDTH: f32 = 160.0;
pub const MIN_SIZE_WIDTH: f32 = 68.0;
pub const MIN_PROGRESS_WIDTH: f32 = 136.0;
pub const MIN_STATUS_WIDTH: f32 = 126.0;
pub const MIN_SPEED_WIDTH: f32 = 72.0;
pub const MIN_ETA_WIDTH: f32 = 72.0;
pub const MIN_ACTIONS_WIDTH: f32 = 114.0;

pub fn clamp_column_widths(
    mut cw: crate::config::ColumnWidthsData,
    avail_width: f32,
) -> crate::config::ColumnWidthsData {
    cw.size = cw.size.max(MIN_SIZE_WIDTH);
    cw.progress = cw.progress.max(MIN_PROGRESS_WIDTH);
    cw.status = cw.status.max(MIN_STATUS_WIDTH);
    cw.speed = cw.speed.max(MIN_SPEED_WIDTH);
    cw.eta = cw.eta.max(MIN_ETA_WIDTH);
    cw.actions = cw.actions.max(MIN_ACTIONS_WIDTH);

    let max_fixed = (avail_width - MIN_FILENAME_WIDTH).max(0.0);
    let sum_fixed = cw.size + cw.progress + cw.status + cw.speed + cw.eta + cw.actions;
    if avail_width > 0.0 && sum_fixed > max_fixed {
        // Trim excess linearly above minimum widths so FILENAME never gets squeezed below min.
        let mut excess = sum_fixed - max_fixed;
        let fields = [
            (&mut cw.progress, MIN_PROGRESS_WIDTH),
            (&mut cw.actions, MIN_ACTIONS_WIDTH),
            (&mut cw.speed, MIN_SPEED_WIDTH),
            (&mut cw.eta, MIN_ETA_WIDTH),
            (&mut cw.status, MIN_STATUS_WIDTH),
            (&mut cw.size, MIN_SIZE_WIDTH),
        ];
        for (val, min_v) in fields {
            if excess <= 0.0 {
                break;
            }
            let slack = (*val - min_v).max(0.0);
            let cut = excess.min(slack);
            *val -= cut;
            excess -= cut;
        }
    }
    cw
}

fn estimate_sans_width(text: &str, font_px: f32) -> f32 {
    let scale = font_px / 13.0;
    text.chars()
        .map(|ch| match ch {
            'M' | 'W' | 'm' | 'w' => 10.2 * scale,
            'i' | 'l' | 't' | 'f' | 'r' | 'j' | 'I' | '.' | ',' | '-' | '_' | ':' | ' ' => {
                4.8 * scale
            }
            'A'..='Z' => 8.4 * scale,
            _ => 7.4 * scale,
        })
        .sum()
}

fn estimate_mono_width(text: &str) -> f32 {
    text.chars().count() as f32 * 7.6
}
