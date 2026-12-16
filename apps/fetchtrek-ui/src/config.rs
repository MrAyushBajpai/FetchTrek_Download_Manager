use fetchtrek_types::OrganizationMode;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ColumnWidthsData {
    pub size: f32,
    pub progress: f32,
    pub status: f32,
    pub speed: f32,
    pub eta: f32,
    pub actions: f32,
}

impl Default for ColumnWidthsData {
    fn default() -> Self {
        Self {
            size: 92.0,
            progress: 188.0,
            status: 128.0,
            speed: 96.0,
            eta: 92.0,
            actions: 128.0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserSettingsData {
    pub theme_mode: i32, // 0: Auto, 1: Dark, 2: Light, 3: AMOLED Black
    #[serde(default)]
    pub reduce_motion: bool,
    pub minimize_to_tray: bool,
    pub show_notifications: bool,
    pub default_download_path: String,
    pub sparse_preallocation: bool,
    pub cursor_rewind_kb: i32,
    pub global_speed_limit_mb: i32,
    pub max_active_tasks: i32,
    pub default_connections: i32,
    #[serde(default)]
    pub organization_mode: OrganizationMode,
    #[serde(default)]
    pub column_widths: ColumnWidthsData,
}

impl Default for UserSettingsData {
    fn default() -> Self {
        let default_download_path = get_default_download_dir();
        Self {
            theme_mode: 1, // Dark
            reduce_motion: false,
            minimize_to_tray: true,
            show_notifications: true,
            default_download_path,
            sparse_preallocation: true,
            cursor_rewind_kb: 64,
            global_speed_limit_mb: 0,
            max_active_tasks: 5,
            default_connections: 4,
            organization_mode: OrganizationMode::None,
            column_widths: ColumnWidthsData::default(),
        }
    }
}

pub fn get_default_download_dir() -> String {
    #[cfg(target_os = "windows")]
    {
        if let Ok(userprofile) = std::env::var("USERPROFILE") {
            let p = PathBuf::from(userprofile).join("Downloads");
            return p.to_string_lossy().to_string();
        }
    }

    #[cfg(not(target_os = "windows"))]
    {
        if let Ok(home) = std::env::var("HOME") {
            let p = PathBuf::from(home).join("Downloads");
            return p.to_string_lossy().to_string();
        }
    }

    "C:\\Downloads".to_string()
}

pub fn config_file_path() -> PathBuf {
    #[cfg(target_os = "windows")]
    {
        if let Ok(appdata) = std::env::var("APPDATA") {
            let dir = PathBuf::from(appdata).join("FetchTrek");
            let _ = fs::create_dir_all(&dir);
            return dir.join("settings.json");
        }
    }

    #[cfg(not(target_os = "windows"))]
    {
        if let Ok(home) = std::env::var("HOME") {
            let dir = PathBuf::from(home).join(".config").join("fetchtrek");
            let _ = fs::create_dir_all(&dir);
            return dir.join("settings.json");
        }
    }

    PathBuf::from("fetchtrek_settings.json")
}

pub fn load_settings() -> UserSettingsData {
    let path = config_file_path();
    if let Ok(content) = fs::read_to_string(&path) {
        if let Ok(settings) = serde_json::from_str::<UserSettingsData>(&content) {
            return settings;
        }
    }
    UserSettingsData::default()
}

pub fn save_settings(settings: &UserSettingsData) -> std::io::Result<()> {
    let path = config_file_path();
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let json = serde_json::to_string_pretty(settings).map_err(std::io::Error::other)?;
    fs::write(path, json)
}

/// Resolves a destination input from the Save Directory field into a concrete target file path.
pub fn resolve_destination_file_path(
    raw_dest: &str,
    filename: &str,
    has_explicit_filename: bool,
) -> String {
    let trimmed = raw_dest.trim();
    if trimmed.is_empty() {
        return PathBuf::from(get_default_download_dir())
            .join(filename)
            .to_string_lossy()
            .to_string();
    }

    let path = std::path::Path::new(trimmed);
    let already_matches_filename = path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == filename);

    if path.is_dir()
        || trimmed.ends_with('/')
        || trimmed.ends_with('\\')
        || (has_explicit_filename && !already_matches_filename)
    {
        path.join(filename).to_string_lossy().to_string()
    } else {
        trimmed.to_string()
    }
}

fn normalized_dir_string(raw: &str) -> String {
    let joined: String = Path::new(raw.trim())
        .components()
        .filter(|c| !matches!(c, Component::CurDir))
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/");
    #[cfg(windows)]
    {
        joined.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        joined
    }
}

/// Resolves the UI's Add Download destination input for daemon submission.
/// Returns `None` when using the default download directory so the daemon resolves
/// organization rules after probing the final filename and MIME type.
pub fn resolve_submission_destination(
    raw_dest: &str,
    default_download_dir: &str,
    explicit_filename: Option<&str>,
) -> Option<String> {
    let trimmed = raw_dest.trim();
    if trimmed.is_empty()
        || (!default_download_dir.trim().is_empty()
            && normalized_dir_string(trimmed) == normalized_dir_string(default_download_dir))
    {
        return None;
    }

    if let Some(name) = explicit_filename.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(resolve_destination_file_path(trimmed, name, true));
    }

    Some(trimmed.to_string())
}

/// Opens a native OS folder selection dialog and returns the chosen path if confirmed.
pub fn pick_folder_dialog(title: &str) -> Option<String> {
    #[cfg(target_os = "windows")]
    {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt;
        use windows_sys::Win32::System::Com::{
            CoInitializeEx, CoTaskMemFree, CoUninitialize, COINIT_APARTMENTTHREADED,
        };
        use windows_sys::Win32::UI::Shell::{
            SHBrowseForFolderW, SHGetPathFromIDListW, BIF_NEWDIALOGSTYLE, BIF_RETURNONLYFSDIRS,
            BROWSEINFOW,
        };

        let title_wide: Vec<u16> = title.encode_utf16().chain(std::iter::once(0)).collect();
        let mut display_buf = [0u16; 260];
        let mut path_buf = [0u16; 32768];

        unsafe {
            let co_hr = CoInitializeEx(std::ptr::null(), COINIT_APARTMENTTHREADED as u32);
            let mut bi: BROWSEINFOW = std::mem::zeroed();
            bi.pszDisplayName = display_buf.as_mut_ptr();
            bi.lpszTitle = title_wide.as_ptr();
            bi.ulFlags = BIF_RETURNONLYFSDIRS | BIF_NEWDIALOGSTYLE;

            let pidl = SHBrowseForFolderW(&bi);
            let selected = if !pidl.is_null() {
                let ok = SHGetPathFromIDListW(pidl, path_buf.as_mut_ptr()) != 0;
                CoTaskMemFree(pidl as *const core::ffi::c_void);
                if ok {
                    let len = path_buf
                        .iter()
                        .position(|&c| c == 0)
                        .unwrap_or(path_buf.len());
                    Some(
                        OsString::from_wide(&path_buf[..len])
                            .to_string_lossy()
                            .to_string(),
                    )
                } else {
                    None
                }
            } else {
                None
            };
            if co_hr >= 0 {
                CoUninitialize();
            }
            selected
        }
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = title;
        None
    }
}

/// Opens a native OS file picker dialog with a custom description and semicolon-separated pattern (e.g. "*.txt;*.urls").
pub fn pick_file_dialog(title: &str, filter_label: &str, pattern: &str) -> Option<String> {
    #[cfg(target_os = "windows")]
    {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt;
        use windows_sys::Win32::UI::Controls::Dialogs::{
            GetOpenFileNameW, OFN_FILEMUSTEXIST, OFN_NOCHANGEDIR, OFN_PATHMUSTEXIST, OPENFILENAMEW,
        };

        let title_wide: Vec<u16> = title.encode_utf16().chain(std::iter::once(0)).collect();
        let filter_wide: Vec<u16> = filter_label
            .encode_utf16()
            .chain(std::iter::once(0))
            .chain(pattern.encode_utf16())
            .chain(std::iter::once(0))
            .chain("All Files (*.*)".encode_utf16())
            .chain(std::iter::once(0))
            .chain("*.*".encode_utf16())
            .chain([0u16, 0u16])
            .collect();
        let mut file_buf = [0u16; 4096];

        unsafe {
            let mut ofn: OPENFILENAMEW = std::mem::zeroed();
            ofn.lStructSize = std::mem::size_of::<OPENFILENAMEW>() as u32;
            ofn.lpstrFilter = filter_wide.as_ptr();
            ofn.lpstrFile = file_buf.as_mut_ptr();
            ofn.nMaxFile = file_buf.len() as u32;
            ofn.lpstrTitle = title_wide.as_ptr();
            ofn.Flags = OFN_FILEMUSTEXIST | OFN_PATHMUSTEXIST | OFN_NOCHANGEDIR;

            if GetOpenFileNameW(&mut ofn) != 0 {
                let len = file_buf
                    .iter()
                    .position(|&c| c == 0)
                    .unwrap_or(file_buf.len());
                return Some(
                    OsString::from_wide(&file_buf[..len])
                        .to_string_lossy()
                        .to_string(),
                );
            }
        }
        None
    }

    #[cfg(not(target_os = "windows"))]
    {
        let _ = (title, filter_label, pattern);
        None
    }
}

/// Reads non-empty non-comment lines from a batch URL list file for Import File.
pub fn parse_urls_from_text(raw: &str) -> Vec<String> {
    raw.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(ToString::to_string)
        .collect()
}
