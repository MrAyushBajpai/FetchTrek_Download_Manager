use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use fetchtrek_ipc::{TaskProgress, TaskSummary, TelemetrySnapshot};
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
    pub selected_task_id: Option<i64>,
    pub active_filter: String,
    pub search_query: String,
}

pub fn find_row_index(slint_model: &VecModel<TaskRowData>, id: i64) -> Option<usize> {
    let id_str = id.to_string();
    for i in 0..slint_model.row_count() {
        if let Some(row) = slint_model.row_data(i) {
            if row.id == id_str.as_str() {
                return Some(i);
            }
        }
    }
    None
}

impl TaskStore {
    pub fn new(slint_model: Rc<VecModel<TaskRowData>>) -> Self {
        Self {
            tasks: HashMap::new(),
            id_order: Vec::new(),
            slint_model,
            selected_task_id: None,
            active_filter: "all".to_string(),
            search_query: String::new(),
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
        let mut row_items = Vec::new();
        let mut visible_selected = false;

        for id in &self.id_order {
            if let Some(record) = self.tasks.get(id) {
                if self.matches_filter(record) {
                    if self.selected_task_id == Some(*id) {
                        visible_selected = true;
                    }
                    row_items.push(record.to_row_data());
                }
            }
        }

        if !visible_selected {
            self.selected_task_id = row_items.first().and_then(|r| r.id.parse::<i64>().ok());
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
                if summary.speed_bps > 0 {
                    existing.push_speed(summary.speed_bps);
                }
            } else {
                let protocol = if summary.protocol.is_empty() {
                    infer_protocol(&summary.url)
                } else {
                    summary.protocol
                };
                let mut record = TaskModelRecord {
                    id: summary.id,
                    filename: summary.filename,
                    file_type,
                    protocol,
                    source_url: summary.url,
                    destination_path: summary.destination_path,
                    connection_count: 4,
                    total_bytes: summary.total_bytes,
                    downloaded_bytes: summary.downloaded_bytes,
                    speed_bps: summary.speed_bps,
                    status: summary.status,
                    is_selected: false,
                    speed_history: [0; 60],
                    speed_idx: 0,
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

        self.rebuild_slint_model(window);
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
        find_row_index(&self.slint_model, id)
    }

    pub fn apply_telemetry(&mut self, snapshot: &TelemetrySnapshot, window: &MainWindow) {
        let mut filter_membership_changed = false;

        for p in &snapshot.tasks {
            if let Some(record) = self.tasks.get_mut(&p.task_id) {
                let old_status = record.status;
                if p.total_bytes > 0 {
                    record.total_bytes = p.total_bytes;
                }
                record.downloaded_bytes = p.downloaded_bytes;
                record.speed_bps = p.speed_bps;
                record.status = p.status;
                record.push_speed(p.speed_bps);

                if old_status != p.status {
                    filter_membership_changed = true;
                }

                let row_data = record.to_row_data();
                if let Some(pos) = find_row_index(&self.slint_model, p.task_id) {
                    self.slint_model.set_row_data(pos, row_data);
                }
            } else {
                self.add_or_update_from_progress(p);
                filter_membership_changed = true;
            }
        }

        window.set_aggregate_download_speed(SharedString::from(format_speed(
            snapshot.global_download_speed_bps,
        )));
        window.set_aggregate_upload_speed(SharedString::from("0.0 B/s"));

        if filter_membership_changed {
            self.rebuild_slint_model(window);
        } else {
            self.refresh_counts(window);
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
        if let Some(record) = self.tasks.get_mut(&id) {
            record.is_selected = !record.is_selected;
            let row_data = record.to_row_data();
            if let Some(pos) = find_row_index(&self.slint_model, id) {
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
            .and_then(|id| find_row_index(&self.slint_model, id));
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
}
