//! Reclaim closed `journal-archive-*` / `journal-quarantine-*` trees after
//! verified Parquet+S3 progress. Never touches an active `journal` path.

use crate::{ArchiveCursor, CursorStore, InventoryStore};
use fs2::FileExt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

/// Shared flock path for journal rotate/reclaim coordination with feed heal.
///
/// Lane D (and Lane A's hip3 rotate helper) must take this exclusive lock before
/// moving a live journal aside. Journal reclaim holds it for the whole pass.
pub const JOURNAL_ROTATE_LOCK_PATH: &str = "/run/feed-archive/journal-rotate.lock";

const RECLAIM_PREFIXES: &[&str] = &["journal-archive-", "journal-quarantine-"];

/// Bounds for one journal reclaim pass.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalReclaimConfig {
    pub archive_root: PathBuf,
    pub cursor_directory: PathBuf,
    pub target_id: String,
    pub venue_roots: Vec<PathBuf>,
    pub min_age_ms: u64,
    pub max_delete_bytes: u64,
    pub max_delete_trees: u64,
    pub dry_run: bool,
    pub now_ms: u64,
    /// Override lock path (tests). Production uses [`JOURNAL_ROTATE_LOCK_PATH`].
    pub rotate_lock_path: PathBuf,
}

/// Observable result of one journal reclaim pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct JournalReclaimReport {
    pub examined_trees: u64,
    pub eligible_trees: u64,
    pub deleted_trees: u64,
    pub deleted_bytes: u64,
    pub would_delete_trees: u64,
    pub would_delete_bytes: u64,
    pub skipped_age: u64,
    pub skipped_cursor: u64,
    pub skipped_inventory: u64,
    pub skipped_unsafe: u64,
    pub stopped_at_limit: bool,
}

/// Failure to validate or safely reclaim closed journal trees.
#[derive(Debug, Error)]
pub enum JournalReclaimError {
    #[error("invalid journal reclaim configuration: {0}")]
    InvalidConfig(String),
    #[error("journal reclaim filesystem operation {operation} failed for {path:?}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error(transparent)]
    Inventory(#[from] crate::InventoryError),
    #[error(transparent)]
    Cursor(#[from] crate::CursorError),
}

#[derive(Clone, Debug)]
struct Candidate {
    path: PathBuf,
    venue: String,
    bytes: u64,
    age_ms: u64,
    max_day: Option<u32>,
}

/// Delete closed journal-archive / journal-quarantine trees when safe.
pub fn reclaim_closed_journals(
    config: &JournalReclaimConfig,
) -> Result<JournalReclaimReport, JournalReclaimError> {
    validate_config(config)?;
    let _lock = open_and_lock_rotate(&config.rotate_lock_path)?;
    let mut report = JournalReclaimReport::default();

    let inventory = load_inventory(&config.archive_root, config.dry_run)?;
    if !inventory_allows_reclaim(&inventory, &config.target_id) {
        report.skipped_inventory = 1;
        return Ok(report);
    }

    let mut candidates = Vec::new();
    for root in &config.venue_roots {
        collect_candidates(config, root, &mut candidates, &mut report)?;
    }
    candidates.sort_unstable_by(|left, right| {
        right
            .age_ms
            .cmp(&left.age_ms)
            .then_with(|| left.path.cmp(&right.path))
    });

    let mut deleted_bytes = 0_u64;
    let mut deleted_trees = 0_u64;
    for candidate in candidates {
        report.examined_trees += 1;
        if deleted_trees >= config.max_delete_trees
            || deleted_bytes >= config.max_delete_bytes
            || candidate.bytes > config.max_delete_bytes.saturating_sub(deleted_bytes)
        {
            report.stopped_at_limit = true;
            break;
        }
        if candidate.age_ms < config.min_age_ms {
            report.skipped_age += 1;
            continue;
        }
        if let Some(max_day) = candidate.max_day {
            if !venue_cursors_past_day(config, &candidate.venue, max_day)? {
                report.skipped_cursor += 1;
                continue;
            }
        }

        report.eligible_trees += 1;
        report.would_delete_trees += 1;
        report.would_delete_bytes += candidate.bytes;
        if config.dry_run {
            continue;
        }
        remove_tree_safely(&candidate.path)?;
        deleted_trees += 1;
        deleted_bytes += candidate.bytes;
        report.deleted_trees += 1;
        report.deleted_bytes += candidate.bytes;
    }
    Ok(report)
}

fn validate_config(config: &JournalReclaimConfig) -> Result<(), JournalReclaimError> {
    if config.target_id.is_empty() {
        return Err(JournalReclaimError::InvalidConfig(
            "target_id must not be empty".to_owned(),
        ));
    }
    if config.venue_roots.is_empty() {
        return Err(JournalReclaimError::InvalidConfig(
            "at least one venue root is required".to_owned(),
        ));
    }
    if config.max_delete_bytes == 0 || config.max_delete_trees == 0 {
        return Err(JournalReclaimError::InvalidConfig(
            "max_delete_bytes and max_delete_trees must be nonzero".to_owned(),
        ));
    }
    if config.rotate_lock_path.as_os_str().is_empty() {
        return Err(JournalReclaimError::InvalidConfig(
            "rotate_lock_path must not be empty".to_owned(),
        ));
    }
    Ok(())
}

fn load_inventory(
    archive_root: &Path,
    dry_run: bool,
) -> Result<crate::InventoryState, JournalReclaimError> {
    let inventory = InventoryStore::new(archive_root);
    match fs::symlink_metadata(inventory.path()) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
                return Err(JournalReclaimError::InvalidConfig(format!(
                    "inventory is not a regular file without symlinks: {:?}",
                    inventory.path()
                )));
            }
            Ok(inventory.load()?)
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound && dry_run => {
            Ok(crate::InventoryState::default())
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(inventory.load()?),
        Err(source) => Err(io_error("inspect inventory", inventory.path(), source)),
    }
}

fn inventory_allows_reclaim(state: &crate::InventoryState, target_id: &str) -> bool {
    if state
        .remote_conflicts
        .get(target_id)
        .is_some_and(|conflicts| !conflicts.is_empty())
    {
        return false;
    }
    !state
        .local_parts
        .keys()
        .any(|path| state.is_upload_eligible(target_id, path))
}

fn collect_candidates(
    config: &JournalReclaimConfig,
    venue_root: &Path,
    candidates: &mut Vec<Candidate>,
    report: &mut JournalReclaimReport,
) -> Result<(), JournalReclaimError> {
    let metadata = match fs::symlink_metadata(venue_root) {
        Ok(metadata) => metadata,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(source) => return Err(io_error("inspect venue root", venue_root, source)),
    };
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        report.skipped_unsafe += 1;
        return Ok(());
    }
    let Some(venue) = venue_from_root(venue_root) else {
        report.skipped_unsafe += 1;
        return Ok(());
    };
    let entries = fs::read_dir(venue_root)
        .map_err(|source| io_error("read venue root", venue_root, source))?;
    for entry in entries {
        let entry = entry.map_err(|source| io_error("read venue root entry", venue_root, source))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            report.skipped_unsafe += 1;
            continue;
        };
        if !RECLAIM_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        {
            continue;
        }
        let path = entry.path();
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(source) => return Err(io_error("inspect reclaim candidate", &path, source)),
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            report.skipped_unsafe += 1;
            continue;
        }
        if tree_has_symlink(&path)? {
            report.skipped_unsafe += 1;
            continue;
        }
        let max_day = max_dated_day_in_tree(&path)?;
        let bytes = directory_bytes(&path)?;
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let modified_ms = system_time_ms(modified)?;
        let age_ms = config.now_ms.saturating_sub(modified_ms);
        candidates.push(Candidate {
            path,
            venue: venue.to_owned(),
            bytes,
            age_ms,
            max_day,
        });
    }
    Ok(())
}

fn venue_from_root(path: &Path) -> Option<&str> {
    let name = path.file_name()?.to_str()?;
    name.strip_suffix("-feed").filter(|venue| {
        !venue.is_empty()
            && venue
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    })
}

fn max_dated_day_in_tree(root: &Path) -> Result<Option<u32>, JournalReclaimError> {
    let mut max_day = None;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries =
            fs::read_dir(&dir).map_err(|source| io_error("walk reclaim tree", &dir, source))?;
        for entry in entries {
            let entry = entry.map_err(|source| io_error("walk reclaim tree", &dir, source))?;
            let file_type = entry
                .file_type()
                .map_err(|source| io_error("stat reclaim tree entry", &entry.path(), source))?;
            if file_type.is_symlink() {
                return Err(JournalReclaimError::InvalidConfig(format!(
                    "reclaim tree contains a symlink at {:?}",
                    entry.path()
                )));
            }
            if !file_type.is_dir() {
                continue;
            }
            let name = entry.file_name();
            if let Some(name) = name.to_str() {
                if let Some(day) = parse_iso_day(name) {
                    max_day = Some(max_day.map_or(day, |current: u32| current.max(day)));
                    continue;
                }
            }
            stack.push(entry.path());
        }
    }
    Ok(max_day)
}

fn parse_iso_day(name: &str) -> Option<u32> {
    let mut parts = name.split('-');
    let year: i32 = parts.next()?.parse().ok()?;
    let month: u32 = parts.next()?.parse().ok()?;
    let day: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let date = chrono::NaiveDate::from_ymd_opt(year, month, day)?;
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?;
    u32::try_from((date - epoch).num_days()).ok()
}

fn venue_cursors_past_day(
    config: &JournalReclaimConfig,
    venue: &str,
    max_day: u32,
) -> Result<bool, JournalReclaimError> {
    let cursor_dir_meta = match fs::symlink_metadata(&config.cursor_directory) {
        Ok(meta) => meta,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(source) => {
            return Err(io_error(
                "inspect cursor directory",
                &config.cursor_directory,
                source,
            ))
        }
    };
    if cursor_dir_meta.file_type().is_symlink() || !cursor_dir_meta.file_type().is_dir() {
        return Ok(false);
    }
    let prefix = format!("{venue}--");
    let mut saw_cursor = false;
    let entries = fs::read_dir(&config.cursor_directory).map_err(|source| {
        io_error(
            "read cursor directory",
            &config.cursor_directory,
            source,
        )
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| {
            io_error(
                "read cursor directory entry",
                &config.cursor_directory,
                source,
            )
        })?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with(&prefix) || !name.ends_with(".cursor.json") {
            continue;
        }
        let meta = fs::symlink_metadata(entry.path())
            .map_err(|source| io_error("inspect cursor file", &entry.path(), source))?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Ok(false);
        }
        saw_cursor = true;
        let cursor = CursorStore::new(entry.path()).load(ArchiveCursor::default())?;
        match cursor.day {
            Some(day) if day > max_day => {}
            _ => return Ok(false),
        }
    }
    Ok(saw_cursor)
}

fn tree_has_symlink(root: &Path) -> Result<bool, JournalReclaimError> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries =
            fs::read_dir(&dir).map_err(|source| io_error("scan reclaim tree", &dir, source))?;
        for entry in entries {
            let entry = entry.map_err(|source| io_error("scan reclaim tree", &dir, source))?;
            let file_type = entry
                .file_type()
                .map_err(|source| io_error("stat reclaim tree entry", &entry.path(), source))?;
            if file_type.is_symlink() {
                return Ok(true);
            }
            if file_type.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    Ok(false)
}

fn directory_bytes(root: &Path) -> Result<u64, JournalReclaimError> {
    let mut total = 0_u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries =
            fs::read_dir(&dir).map_err(|source| io_error("measure reclaim tree", &dir, source))?;
        for entry in entries {
            let entry = entry.map_err(|source| io_error("measure reclaim tree", &dir, source))?;
            let meta = fs::symlink_metadata(entry.path())
                .map_err(|source| io_error("measure reclaim tree entry", &entry.path(), source))?;
            if meta.file_type().is_symlink() {
                return Err(JournalReclaimError::InvalidConfig(format!(
                    "reclaim tree contains a symlink at {:?}",
                    entry.path()
                )));
            }
            if meta.is_dir() {
                stack.push(entry.path());
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    Ok(total)
}

fn remove_tree_safely(path: &Path) -> Result<(), JournalReclaimError> {
    validate_reclaim_path(path)?;
    fs::remove_dir_all(path).map_err(|source| io_error("remove reclaim tree", path, source))?;
    Ok(())
}

fn validate_reclaim_path(path: &Path) -> Result<(), JournalReclaimError> {
    if !path.is_absolute() {
        return Err(JournalReclaimError::InvalidConfig(format!(
            "refusing non-absolute reclaim path {path:?}"
        )));
    }
    let name = path.file_name().and_then(|value| value.to_str()).ok_or_else(|| {
        JournalReclaimError::InvalidConfig(format!("reclaim path has no filename: {path:?}"))
    })?;
    if !RECLAIM_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
    {
        return Err(JournalReclaimError::InvalidConfig(format!(
            "refusing to delete non-reclaim path {path:?}"
        )));
    }
    for component in path.components() {
        if matches!(component, Component::ParentDir) {
            return Err(JournalReclaimError::InvalidConfig(format!(
                "refusing reclaim path with parent components: {path:?}"
            )));
        }
    }
    let meta = fs::symlink_metadata(path)
        .map_err(|source| io_error("revalidate reclaim path", path, source))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(JournalReclaimError::InvalidConfig(format!(
            "reclaim path is not a plain directory: {path:?}"
        )));
    }
    Ok(())
}

fn open_and_lock_rotate(path: &Path) -> Result<File, JournalReclaimError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .map_err(|source| io_error("create rotate lock parent", parent, source))?;
        }
    }
    let mut file = fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|source| io_error("open journal rotate lock", path, source))?;
    let meta = file
        .metadata()
        .map_err(|source| io_error("read journal rotate lock metadata", path, source))?;
    if !meta.file_type().is_file() {
        return Err(io_error(
            "validate journal rotate lock",
            path,
            io::Error::new(io::ErrorKind::InvalidData, "rotate lock is not a regular file"),
        ));
    }
    file.lock_exclusive()
        .map_err(|source| io_error("lock journal rotate lock", path, source))?;
    file.set_len(0)
        .map_err(|source| io_error("truncate journal rotate lock", path, source))?;
    file.write_all(b"feed-archive-lifecycle retain-journals\n")
        .map_err(|source| io_error("write journal rotate lock holder", path, source))?;
    file.sync_all()
        .map_err(|source| io_error("sync journal rotate lock", path, source))?;
    Ok(file)
}

fn system_time_ms(time: SystemTime) -> Result<u64, JournalReclaimError> {
    let duration = time.duration_since(UNIX_EPOCH).map_err(|_| {
        JournalReclaimError::InvalidConfig("filesystem mtime is before the Unix epoch".to_owned())
    })?;
    u64::try_from(duration.as_millis()).map_err(|_| {
        JournalReclaimError::InvalidConfig("filesystem mtime overflows milliseconds".to_owned())
    })
}

fn io_error(
    operation: &'static str,
    path: impl AsRef<Path>,
    source: io::Error,
) -> JournalReclaimError {
    JournalReclaimError::Io {
        operation,
        path: path.as_ref().to_path_buf(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_iso_day, venue_from_root};
    use std::path::Path;

    #[test]
    fn venue_names_strip_feed_suffix() {
        assert_eq!(venue_from_root(Path::new("/var/lib/okx-feed")), Some("okx"));
        assert_eq!(
            venue_from_root(Path::new("/var/lib/hip3-feed")),
            Some("hip3")
        );
        assert_eq!(
            venue_from_root(Path::new("/var/lib/binance-feed")),
            Some("binance")
        );
        assert_eq!(venue_from_root(Path::new("/var/lib/journal")), None);
    }

    #[test]
    fn iso_days_match_unix_day_numbers() {
        assert_eq!(parse_iso_day("2026-08-06"), Some(20_671));
        assert_eq!(parse_iso_day("journal-archive-20260806"), None);
    }
}
