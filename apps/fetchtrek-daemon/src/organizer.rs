use std::path::{Component, Path, PathBuf};

use fetchtrek_types::{OrganizationConfig, OrganizationMode};

use crate::controller::{
    is_windows_reserved_device_name, validate_destination_path, validate_filename,
};
use crate::error::DaemonError;

const MAX_EXTENSION_FOLDER_LEN: usize = 16;
const MAX_COLLISION_ATTEMPTS: usize = 10_000;

/// Inputs for resolving a task's target file path after filename and MIME probing.
pub struct ResolveDestinationInput<'a> {
    pub configured_root: &'a Path,
    pub explicit_destination: Option<&'a str>,
    pub resolved_filename: &'a str,
    pub mime_type: Option<&'a str>,
    pub config: OrganizationConfig,
    pub timestamp_secs: u64,
}

/// Formats UNIX timestamp seconds into `YYYY-MM-DD`.
pub fn format_date_yyyy_mm_dd(unix_secs: u64) -> String {
    // shortcut: uses UTC calendar date from UNIX_EPOCH; switch to local offset if timezone-local folders are requested.
    let days = (unix_secs / 86_400) as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    format!("{year:04}-{m:02}-{d:02}")
}

fn split_extension(filename: &str) -> Option<(&str, &str)> {
    let (stem, ext) = filename.rsplit_once('.')?;
    if stem.is_empty() || ext.is_empty() {
        return None;
    }
    Some((stem, ext))
}

fn lookup_category_by_ext(ext_lower: &str) -> Option<&'static str> {
    match ext_lower {
        "mp4" | "mkv" | "webm" | "avi" | "mov" | "wmv" | "flv" | "m4v" | "mpg" | "mpeg" | "ts"
        | "3gp" | "ogv" => Some("Videos"),
        "mp3" | "flac" | "wav" | "aac" | "ogg" | "opus" | "m4a" | "wma" | "alac" | "aiff"
        | "mid" | "midi" => Some("Music"),
        "png" | "jpg" | "jpeg" | "gif" | "webp" | "svg" | "bmp" | "ico" | "tiff" | "tif"
        | "heic" | "avif" | "psd" | "raw" => Some("Images"),
        "pdf" | "doc" | "docx" | "xls" | "xlsx" | "ppt" | "pptx" | "txt" | "md" | "rtf" | "csv"
        | "odt" | "ods" | "odp" | "epub" | "json" | "xml" | "yaml" | "yml" | "html" | "htm" => {
            Some("Documents")
        }
        "zip" | "7z" | "rar" | "tar" | "gz" | "tgz" | "bz2" | "tbz2" | "xz" | "txz" | "zst"
        | "tzst" | "lz4" | "lzma" | "cab" | "iso" | "img" => Some("Archives"),
        "exe" | "msi" | "dmg" | "pkg" | "deb" | "rpm" | "appimage" | "apk" | "msix" | "appx"
        | "jar" | "bat" | "sh" | "ps1" => Some("Programs"),
        _ => None,
    }
}

fn lookup_category_by_mime(mime_type: &str) -> Option<&'static str> {
    let base = mime_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if base.is_empty() {
        return None;
    }
    if base.starts_with("video/") {
        return Some("Videos");
    }
    if base.starts_with("audio/") {
        return Some("Music");
    }
    if base.starts_with("image/") {
        return Some("Images");
    }
    if base.starts_with("text/")
        || matches!(
            base.as_str(),
            "application/pdf"
                | "application/msword"
                | "application/rtf"
                | "application/json"
                | "application/xml"
                | "application/epub+zip"
        )
        || base.contains("officedocument")
        || base.contains("opendocument")
        || base.contains("ms-excel")
        || base.contains("ms-powerpoint")
    {
        return Some("Documents");
    }
    if matches!(
        base.as_str(),
        "application/zip"
            | "application/x-tar"
            | "application/gzip"
            | "application/x-gzip"
            | "application/x-7z-compressed"
            | "application/x-rar-compressed"
            | "application/vnd.rar"
            | "application/x-bzip2"
            | "application/x-xz"
            | "application/zstd"
            | "application/x-iso9660-image"
    ) {
        return Some("Archives");
    }
    if matches!(
        base.as_str(),
        "application/x-msdownload"
            | "application/x-msdos-program"
            | "application/x-msi"
            | "application/x-executable"
            | "application/x-sharedlib"
            | "application/x-apple-diskimage"
            | "application/vnd.microsoft.portable-executable"
            | "application/vnd.debian.binary-package"
            | "application/vnd.android.package-archive"
    ) {
        return Some("Programs");
    }
    None
}

/// Classifies a download into one of the standard organization category folders.
pub fn classify_category(filename: &str, mime_type: Option<&str>) -> &'static str {
    let lower_name = filename.trim().to_ascii_lowercase();
    if lower_name.ends_with(".tar.gz")
        || lower_name.ends_with(".tar.xz")
        || lower_name.ends_with(".tar.bz2")
        || lower_name.ends_with(".tar.zst")
    {
        return "Archives";
    }

    if let Some((_, ext)) = split_extension(&lower_name) {
        if let Some(category) = lookup_category_by_ext(ext) {
            return category;
        }
    }

    if let Some(mime) = mime_type {
        if let Some(category) = lookup_category_by_mime(mime) {
            return category;
        }
    }

    "Others"
}

/// Derives a safe lowercase extension folder name, falling back to `"others"`.
pub fn sanitize_extension_folder(filename: &str) -> String {
    let Some((_, raw_ext)) = split_extension(filename.trim()) else {
        return "others".to_string();
    };
    let ext = raw_ext.trim().to_ascii_lowercase();
    if ext.is_empty()
        || ext.len() > MAX_EXTENSION_FOLDER_LEN
        || !ext
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        || is_windows_reserved_device_name(&ext)
    {
        return "others".to_string();
    }
    ext
}

/// Computes the organization subfolder name (`None` when `OrganizationMode::None`).
pub fn organization_subfolder(
    mode: OrganizationMode,
    filename: &str,
    mime_type: Option<&str>,
    timestamp_secs: u64,
) -> Option<String> {
    match mode {
        OrganizationMode::None => None,
        OrganizationMode::ByDate => Some(format_date_yyyy_mm_dd(timestamp_secs)),
        OrganizationMode::ByCategory => Some(classify_category(filename, mime_type).to_string()),
        OrganizationMode::ByExtension => Some(sanitize_extension_folder(filename)),
    }
}

fn validate_subfolder_name(subfolder: &str) -> Result<(), DaemonError> {
    validate_filename(subfolder)?;
    let mut comps = Path::new(subfolder).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => Err(DaemonError::Internal(format!(
            "Invalid organization folder component: '{subfolder}'"
        ))),
    }
}

/// Verifies `candidate` stays lexically (and canonically on existing paths) inside `root`.
pub fn verify_confined_to_root(root: &Path, candidate: &Path) -> Result<(), DaemonError> {
    if root.as_os_str().is_empty() {
        return Err(DaemonError::Internal(
            "Configured download root cannot be empty".into(),
        ));
    }
    validate_destination_path(root)?;
    validate_destination_path(candidate)?;

    let root_comps: Vec<Component<'_>> = root
        .components()
        .filter(|c| !matches!(c, Component::CurDir))
        .collect();
    let cand_comps: Vec<Component<'_>> = candidate
        .components()
        .filter(|c| !matches!(c, Component::CurDir))
        .collect();

    if cand_comps.len() <= root_comps.len() || !cand_comps.starts_with(&root_comps) {
        return Err(DaemonError::Internal(format!(
            "Resolved path {:?} escapes configured root {:?}",
            candidate, root
        )));
    }

    for comp in &cand_comps[root_comps.len()..] {
        if !matches!(comp, Component::Normal(_)) {
            return Err(DaemonError::Internal(format!(
                "Resolved path {:?} contains invalid component relative to root {:?}",
                candidate, root
            )));
        }
    }

    // If root exists on disk, ensure no pre-existing symlink ancestor escapes canonical root.
    if let Ok(canon_root) = root.canonicalize() {
        let mut probe = candidate.parent();
        while let Some(dir) = probe {
            if dir.exists() {
                let canon_dir = dir.canonicalize().map_err(DaemonError::Io)?;
                if !canon_dir.starts_with(&canon_root) {
                    return Err(DaemonError::Internal(format!(
                        "Resolved directory {:?} escapes canonical root {:?}",
                        canon_dir, canon_root
                    )));
                }
                break;
            }
            probe = dir.parent();
        }
    }

    Ok(())
}

/// Generates a non-colliding file path inside `dir` by appending ` (N)` before the extension.
pub fn resolve_unique_filename<F>(
    dir: &Path,
    resolved_filename: &str,
    is_taken: F,
) -> Result<PathBuf, DaemonError>
where
    F: Fn(&Path) -> bool,
{
    validate_filename(resolved_filename)?;
    let initial = dir.join(resolved_filename);
    if !is_taken(&initial) {
        return Ok(initial);
    }

    let (stem, ext) = match split_extension(resolved_filename) {
        Some((s, e)) => (s, Some(e)),
        None => (resolved_filename, None),
    };

    for idx in 1..=MAX_COLLISION_ATTEMPTS {
        let name = match ext {
            Some(e) => format!("{stem} ({idx}).{e}"),
            None => format!("{stem} ({idx})"),
        };
        validate_filename(&name)?;
        let candidate = dir.join(&name);
        if !is_taken(&candidate) {
            return Ok(candidate);
        }
    }

    Err(DaemonError::Internal(format!(
        "Exhausted collision resolution attempts for '{resolved_filename}' in {:?}",
        dir
    )))
}

/// Resolves the persisted destination file path for a new download task.
pub fn resolve_destination<F>(
    input: ResolveDestinationInput<'_>,
    is_taken: F,
) -> Result<PathBuf, DaemonError>
where
    F: Fn(&Path) -> bool,
{
    validate_filename(input.resolved_filename)?;

    if let Some(dest_str) = input
        .explicit_destination
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let p = PathBuf::from(dest_str);
        validate_destination_path(&p)?;
        let target = if p.is_dir() || dest_str.ends_with('/') || dest_str.ends_with('\\') {
            p.join(input.resolved_filename)
        } else {
            p
        };
        validate_destination_path(&target)?;
        return Ok(target);
    }

    validate_destination_path(input.configured_root)?;
    let target_dir = match organization_subfolder(
        input.config.mode,
        input.resolved_filename,
        input.mime_type,
        input.timestamp_secs,
    ) {
        Some(subfolder) => {
            validate_subfolder_name(&subfolder)?;
            input.configured_root.join(subfolder)
        }
        None => input.configured_root.to_path_buf(),
    };

    let candidate = resolve_unique_filename(&target_dir, input.resolved_filename, is_taken)?;
    verify_confined_to_root(input.configured_root, &candidate)?;
    Ok(candidate)
}
