use crate::{
    encode_component, ArchiveCursor, CursorError, CursorStore, InventoryError, InventoryEvent,
    InventoryState, InventoryStore, PartIdentity, RemoteIdentity,
};
use fs2::FileExt;
use rustix::fd::AsFd;
use rustix::fs::{
    mkdirat, open, openat, renameat_with, unlinkat, AtFlags, Mode, OFlags, RenameFlags,
};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

const QUARANTINE_DIRECTORY: &str = ".feed-parquet-retention-quarantine";
const RETENTION_LOCK_FILE: &str = ".feed-parquet-retention.lock";

/// Bounds and one-shot observations for local retention.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetentionConfig {
    pub archive_root: PathBuf,
    pub cursor_directory: PathBuf,
    pub target_id: String,
    pub grace_ms: u64,
    pub start_free_bytes: u64,
    pub target_free_bytes: u64,
    pub max_delete_bytes: u64,
    pub max_delete_files: u64,
    pub dry_run: bool,
    pub now_ms: u64,
}

/// Observable result of one retention pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RetentionReport {
    pub initial_free_bytes: u64,
    pub final_free_bytes: u64,
    pub examined_files: u64,
    pub eligible_files: u64,
    pub deleted_files: u64,
    pub deleted_bytes: u64,
    pub would_delete_files: u64,
    pub would_delete_bytes: u64,
    pub recovered_files: u64,
    pub recovered_bytes: u64,
    pub skipped_grace: u64,
    pub skipped_clock_rollback: u64,
    pub skipped_cursor: u64,
    pub skipped_remote: u64,
    pub skipped_conflict: u64,
    pub skipped_local_mismatch: u64,
    pub stopped_at_target: bool,
    pub stopped_at_limit: bool,
}

/// An injectable boundary used to make capacity changes and crash points deterministic.
/// Production callers should use [`retain_verified_parts`].
pub trait RetentionEnvironment {
    fn available_bytes(&mut self, archive_root: &Path) -> io::Result<u64>;

    fn checkpoint(&mut self, _point: RetentionFailurePoint) -> io::Result<()> {
        Ok(())
    }
}

/// Durable transition boundaries exposed for failure-injection tests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetentionFailurePoint {
    BeforeDeleteIntent,
    AfterDeleteIntent,
    BeforeRename,
    AfterRename,
    AfterSourceDirectorySync,
    AfterRenameDirectorySync,
    BeforeUnlink,
    AfterUnlink,
    AfterUnlinkDirectorySync,
    BeforeLocalDeleted,
    AfterLocalDeleted,
}

/// Failure to validate or safely execute a retention pass.
#[derive(Debug, Error)]
pub enum RetentionError {
    #[error("invalid retention configuration: {0}")]
    InvalidConfig(String),
    #[error(transparent)]
    Inventory(#[from] InventoryError),
    #[error(transparent)]
    Cursor(#[from] CursorError),
    #[error("unsafe or noncanonical registered part path {path:?}: {reason}")]
    UnsafePath { path: String, reason: String },
    #[error("retention filesystem operation {operation} failed for {path:?}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("pending deletion state for {0:?} does not match its immutable inventory identity")]
    RecoveryMismatch(String),
}

#[derive(Default)]
struct SystemEnvironment;

impl RetentionEnvironment for SystemEnvironment {
    fn available_bytes(&mut self, archive_root: &Path) -> io::Result<u64> {
        fs2::available_space(archive_root)
    }
}

#[derive(Clone)]
struct Candidate {
    part: PartIdentity,
    remote: RemoteIdentity,
}

struct OpenPart {
    parent: File,
    name: std::ffi::OsString,
    _file: File,
    identity: FileIdentity,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileIdentity {
    device: u64,
    inode: u64,
    bytes: u64,
}

impl FileIdentity {
    fn from_metadata(metadata: &std::fs::Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            bytes: metadata.len(),
        }
    }
}

/// Delete locally published parts only after exact target verification and the configured grace.
pub fn retain_verified_parts(config: &RetentionConfig) -> Result<RetentionReport, RetentionError> {
    retain_verified_parts_with(config, &mut SystemEnvironment)
}

/// The injectable form of [`retain_verified_parts`].
#[doc(hidden)]
pub fn retain_verified_parts_with<E: RetentionEnvironment>(
    config: &RetentionConfig,
    environment: &mut E,
) -> Result<RetentionReport, RetentionError> {
    validate_config(config)?;
    let root = open_archive_root(&config.archive_root)?;
    let _retention_lock = open_and_lock_retention(&root, &config.archive_root)?;
    let inventory = InventoryStore::new(&config.archive_root);
    let mut state = load_inventory(&inventory, config.dry_run)?;
    let initial_free_bytes = environment
        .available_bytes(&config.archive_root)
        .map_err(|source| io_error("query available capacity", &config.archive_root, source))?;
    let mut report = RetentionReport {
        initial_free_bytes,
        final_free_bytes: initial_free_bytes,
        ..RetentionReport::default()
    };

    recover_intents(config, environment, &root, &inventory, &state, &mut report)?;
    if !config.dry_run {
        state = inventory.load()?;
    }
    report.final_free_bytes = if config.dry_run {
        initial_free_bytes
    } else {
        environment
            .available_bytes(&config.archive_root)
            .map_err(|source| io_error("query available capacity", &config.archive_root, source))?
    };

    if report.final_free_bytes >= config.start_free_bytes {
        return Ok(report);
    }

    let mut candidates = collect_candidates(config, &state, &mut report)?;
    candidates.sort_unstable_by(|left, right| {
        left.remote
            .verified_at_ms
            .cmp(&right.remote.verified_at_ms)
            .then_with(|| left.part.relative_path.cmp(&right.part.relative_path))
    });

    let mut logical_free = report.final_free_bytes;
    for candidate in candidates {
        if logical_free >= config.target_free_bytes {
            report.stopped_at_target = true;
            break;
        }
        if report.would_delete_files >= config.max_delete_files
            || report.would_delete_bytes >= config.max_delete_bytes
            || candidate.part.bytes > config.max_delete_bytes - report.would_delete_bytes
        {
            report.stopped_at_limit = true;
            break;
        }

        report.examined_files += 1;
        if !cursor_covers_part(config, &candidate.part)? {
            report.skipped_cursor += 1;
            continue;
        }
        let opened = match open_verified_part(&root, &candidate.part) {
            Ok(opened) => opened,
            Err(RetentionError::RecoveryMismatch(_)) => {
                report.skipped_local_mismatch += 1;
                continue;
            }
            Err(error) => return Err(error),
        };
        report.eligible_files += 1;
        report.would_delete_files += 1;
        report.would_delete_bytes += candidate.part.bytes;
        logical_free = logical_free.saturating_add(candidate.part.bytes);

        if config.dry_run {
            continue;
        }

        environment
            .checkpoint(RetentionFailurePoint::BeforeDeleteIntent)
            .map_err(|source| {
                io_error(
                    "run before-delete-intent checkpoint",
                    &config.archive_root,
                    source,
                )
            })?;
        inventory.append(&InventoryEvent::DeleteIntent {
            relative_path: candidate.part.relative_path.clone(),
            sha256: candidate.part.sha256.clone(),
            target_id: config.target_id.clone(),
            requested_at_ms: config.now_ms,
        })?;
        environment
            .checkpoint(RetentionFailurePoint::AfterDeleteIntent)
            .map_err(|source| {
                io_error(
                    "run after-delete-intent checkpoint",
                    &config.archive_root,
                    source,
                )
            })?;

        let refreshed = inventory.load()?;
        if !intent_source_is_eligible(config, &refreshed, &candidate.part, &mut report)? {
            continue;
        }
        finish_open_deletion(
            config,
            environment,
            &root,
            &inventory,
            &candidate.part,
            opened,
        )?;
        report.deleted_files += 1;
        report.deleted_bytes += candidate.part.bytes;
        report.final_free_bytes = environment
            .available_bytes(&config.archive_root)
            .map_err(|source| io_error("query available capacity", &config.archive_root, source))?;
        logical_free = report.final_free_bytes;
    }

    if config.dry_run {
        report.final_free_bytes = logical_free;
    }
    Ok(report)
}

fn validate_config(config: &RetentionConfig) -> Result<(), RetentionError> {
    if config.target_id.is_empty() {
        return Err(RetentionError::InvalidConfig(
            "target_id must not be empty".to_owned(),
        ));
    }
    if config.target_free_bytes <= config.start_free_bytes {
        return Err(RetentionError::InvalidConfig(
            "target_free_bytes must be greater than start_free_bytes".to_owned(),
        ));
    }
    if config.max_delete_bytes == 0 || config.max_delete_files == 0 {
        return Err(RetentionError::InvalidConfig(
            "max_delete_bytes and max_delete_files must be nonzero".to_owned(),
        ));
    }
    Ok(())
}
fn load_inventory(
    inventory: &InventoryStore,
    dry_run: bool,
) -> Result<InventoryState, RetentionError> {
    match std::fs::symlink_metadata(inventory.path()) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
                return Err(RetentionError::UnsafePath {
                    path: inventory.path().display().to_string(),
                    reason: "inventory is not a regular file without symlinks".to_owned(),
                });
            }
            Ok(inventory.load()?)
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound && dry_run => {
            Ok(InventoryState::default())
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(inventory.load()?),
        Err(source) => Err(io_error("inspect inventory", inventory.path(), source)),
    }
}

fn collect_candidates(
    config: &RetentionConfig,
    state: &InventoryState,
    report: &mut RetentionReport,
) -> Result<Vec<Candidate>, RetentionError> {
    let remote_by_path = state.remote_verifications.get(&config.target_id);
    let conflict_by_path = state.remote_conflicts.get(&config.target_id);
    let mut candidates = Vec::new();

    for publication in state.local_parts.values() {
        let part = &publication.part;
        if state.locally_deleted.contains_key(&part.relative_path)
            || state
                .delete_intents
                .get(&config.target_id)
                .is_some_and(|intents| intents.contains_key(&part.relative_path))
        {
            continue;
        }
        if conflict_by_path.is_some_and(|conflicts| conflicts.contains_key(&part.relative_path)) {
            report.skipped_conflict += 1;
            continue;
        }
        let Some(remote) = remote_by_path.and_then(|remotes| remotes.get(&part.relative_path))
        else {
            report.skipped_remote += 1;
            continue;
        };
        if remote.expected_bytes != part.bytes || remote.expected_sha256 != part.sha256 {
            report.skipped_remote += 1;
            continue;
        }
        if config.now_ms < remote.verified_at_ms {
            report.skipped_clock_rollback += 1;
            continue;
        }
        if config.now_ms - remote.verified_at_ms <= config.grace_ms {
            report.skipped_grace += 1;
            continue;
        }
        if !interval_completed_for_part(state, part) {
            report.skipped_remote += 1;
            continue;
        }
        validate_derived_path(part)?;
        candidates.push(Candidate {
            part: part.clone(),
            remote: remote.clone(),
        });
    }
    Ok(candidates)
}

fn interval_completed_for_part(state: &InventoryState, part: &PartIdentity) -> bool {
    state.completed_intervals.iter().any(|interval| {
        interval.source == part.source
            && interval.start == part.start
            && interval.end == part.end
            && interval
                .part_relative_paths
                .binary_search(&part.relative_path)
                .is_ok()
    })
}

fn cursor_covers_part(
    config: &RetentionConfig,
    part: &PartIdentity,
) -> Result<bool, RetentionError> {
    let (venue, stream) = source_components(part)?;
    let cursor_directory = match std::fs::symlink_metadata(&config.cursor_directory) {
        Ok(metadata) => metadata,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(source) => {
            return Err(io_error(
                "inspect cursor directory",
                &config.cursor_directory,
                source,
            ))
        }
    };
    if cursor_directory.file_type().is_symlink() || !cursor_directory.file_type().is_dir() {
        return Err(unsafe_path(
            &part.relative_path,
            "cursor directory is not a directory without symlinks",
        ));
    }
    let cursor_path = config
        .cursor_directory
        .join(format!("{venue}--{stream}.cursor.json"));
    let metadata = match std::fs::symlink_metadata(&cursor_path) {
        Ok(metadata) => metadata,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(source) => return Err(io_error("inspect durable cursor", &cursor_path, source)),
    };
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        return Err(unsafe_path(
            &part.relative_path,
            "deterministic cursor path is not a regular file without symlinks",
        ));
    }
    let cursor = CursorStore::new(cursor_path).load(ArchiveCursor::default())?;
    Ok(cursor_at_or_beyond(cursor, part.end))
}

fn cursor_at_or_beyond(cursor: ArchiveCursor, boundary: ArchiveCursor) -> bool {
    match (cursor.day, boundary.day) {
        (Some(cursor_day), Some(boundary_day)) => {
            cursor_day > boundary_day
                || (cursor_day == boundary_day && cursor.offset >= boundary.offset)
        }
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => cursor.offset >= boundary.offset,
    }
}

fn source_components(part: &PartIdentity) -> Result<(&str, &str), RetentionError> {
    let (venue, stream) = part.source.split_once(':').ok_or_else(|| {
        unsafe_path(
            &part.relative_path,
            "source is not the canonical venue:stream cursor identity",
        )
    })?;
    if venue != part.venue || !safe_cursor_component(venue) || !safe_cursor_component(stream) {
        return Err(unsafe_path(
            &part.relative_path,
            "source cannot map to a deterministic archive cursor filename",
        ));
    }
    Ok((venue, stream))
}

fn safe_cursor_component(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'-')
}

fn validate_derived_path(part: &PartIdentity) -> Result<(), RetentionError> {
    let path = Path::new(&part.relative_path);
    let components = path
        .components()
        .map(|component| match component {
            Component::Normal(value) => Ok(value),
            _ => Err(unsafe_path(
                &part.relative_path,
                "path contains a non-normal component",
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if components.len() != 5 {
        return Err(unsafe_path(
            &part.relative_path,
            "path is not a canonical partitioned Parquet part path",
        ));
    }
    let venue = encode_component(&part.venue, "venue")
        .map_err(|error| unsafe_path(&part.relative_path, &error.to_string()))?;
    let dataset = encode_component(&part.dataset, "dataset")
        .map_err(|error| unsafe_path(&part.relative_path, &error.to_string()))?;
    let source = encode_component(&part.source, "source")
        .map_err(|error| unsafe_path(&part.relative_path, &error.to_string()))?;
    let expected = [
        format!("venue={venue}"),
        format!("dataset={dataset}"),
        format!("date={}", part.date),
        format!("hour={:02}", part.hour),
    ];
    if components[..4]
        .iter()
        .zip(expected.iter())
        .any(|(actual, expected)| actual.as_bytes() != expected.as_bytes())
    {
        return Err(unsafe_path(
            &part.relative_path,
            "partition components do not match the registered part identity",
        ));
    }
    let filename = components[4]
        .to_str()
        .ok_or_else(|| unsafe_path(&part.relative_path, "filename is not UTF-8"))?;
    let prefix = format!(
        "part-{source}-{}-{}-",
        cursor_token(part.start),
        cursor_token(part.end)
    );
    let Some(index) = filename
        .strip_prefix(&prefix)
        .and_then(|name| name.strip_suffix(".parquet"))
    else {
        return Err(unsafe_path(
            &part.relative_path,
            "filename does not match the registered source interval",
        ));
    };
    let parsed_index = index.parse::<usize>().map_err(|_| {
        unsafe_path(
            &part.relative_path,
            "filename has no canonical partition index",
        )
    })?;
    if format!("{parsed_index:05}") != index {
        return Err(unsafe_path(
            &part.relative_path,
            "filename has no canonical partition index",
        ));
    }
    source_components(part)?;
    Ok(())
}

fn cursor_token(cursor: ArchiveCursor) -> String {
    match cursor.day {
        Some(day) => format!("d{day:08}-o{}", cursor.offset),
        None => format!("dnone-o{}", cursor.offset),
    }
}

fn open_archive_root(path: &Path) -> Result<File, RetentionError> {
    let fd = open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .map_err(|error| {
        io_error(
            "open archive root without following symlinks",
            path,
            error.into(),
        )
    })?;
    Ok(File::from(fd))
}

fn open_and_lock_retention(root: &File, archive_root: &Path) -> Result<File, RetentionError> {
    let lock_path = archive_root.join(RETENTION_LOCK_FILE);
    let fd = openat(
        root.as_fd(),
        RETENTION_LOCK_FILE,
        OFlags::RDWR
            | OFlags::CREATE
            | OFlags::CLOEXEC
            | OFlags::NOFOLLOW
            | OFlags::NONBLOCK,
        Mode::from_raw_mode(0o600),
    )
    .map_err(|error| {
        io_error(
            "open retention lock without following symlinks",
            &lock_path,
            error.into(),
        )
    })?;
    let lock = File::from(fd);
    let metadata = lock
        .metadata()
        .map_err(|source| io_error("read retention lock metadata", &lock_path, source))?;
    if !metadata.file_type().is_file() {
        return Err(io_error(
            "validate retention lock as a regular file",
            &lock_path,
            io::Error::new(
                io::ErrorKind::InvalidData,
                "retention lock is not a regular file",
            ),
        ));
    }
    lock.lock_exclusive()
        .map_err(|source| io_error("lock retention pass", &lock_path, source))?;
    Ok(lock)
}

fn open_part_parent(
    root: &File,
    part: &PartIdentity,
) -> Result<(File, std::ffi::OsString), RetentionError> {
    validate_derived_path(part)?;
    let path = Path::new(&part.relative_path);
    let mut names = path
        .components()
        .map(|component| match component {
            Component::Normal(value) => Ok(value.to_owned()),
            _ => Err(unsafe_path(
                &part.relative_path,
                "path contains a non-normal component",
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let name = names
        .pop()
        .ok_or_else(|| unsafe_path(&part.relative_path, "path has no filename"))?;
    let mut parent = root
        .try_clone()
        .map_err(|source| io_error("clone archive root handle", path, source))?;
    for component in names {
        let fd = openat(
            parent.as_fd(),
            &component,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(|error| {
            io_error(
                "open part parent without following symlinks",
                path,
                error.into(),
            )
        })?;
        parent = File::from(fd);
    }
    Ok((parent, name))
}

fn open_verified_part(root: &File, part: &PartIdentity) -> Result<OpenPart, RetentionError> {
    let path = Path::new(&part.relative_path);
    let (parent, name) = open_part_parent(root, part)?;
    let fd = openat(
        parent.as_fd(),
        &name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(|error| io_error("open part without following symlinks", path, error.into()))?;
    let mut file = File::from(fd);
    let metadata = file
        .metadata()
        .map_err(|source| io_error("read part metadata", path, source))?;
    if !metadata.file_type().is_file() || metadata.len() != part.bytes {
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    let observed =
        sha256_reader(&mut file).map_err(|source| io_error("hash local part", path, source))?;
    if observed != part.sha256 {
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    Ok(OpenPart {
        parent,
        name,
        _file: file,
        identity: FileIdentity::from_metadata(&metadata),
    })
}

fn sha256_reader(reader: &mut File) -> io::Result<String> {
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn intent_source_is_eligible(
    config: &RetentionConfig,
    state: &InventoryState,
    part: &PartIdentity,
    report: &mut RetentionReport,
) -> Result<bool, RetentionError> {
    let has_intent = state
        .delete_intents
        .get(&config.target_id)
        .and_then(|intents| intents.get(&part.relative_path))
        .is_some_and(|intent| intent.sha256 == part.sha256);
    if !has_intent || !interval_completed_for_part(state, part) {
        report.skipped_remote += 1;
        return Ok(false);
    }
    if state
        .remote_conflicts
        .get(&config.target_id)
        .is_some_and(|conflicts| conflicts.contains_key(&part.relative_path))
    {
        report.skipped_conflict += 1;
        return Ok(false);
    }
    let Some(remote) = state
        .remote_verifications
        .get(&config.target_id)
        .and_then(|remotes| remotes.get(&part.relative_path))
    else {
        report.skipped_remote += 1;
        return Ok(false);
    };
    if remote.expected_bytes != part.bytes || remote.expected_sha256 != part.sha256 {
        report.skipped_remote += 1;
        return Ok(false);
    }
    if config.now_ms < remote.verified_at_ms {
        report.skipped_clock_rollback += 1;
        return Ok(false);
    }
    if config.now_ms - remote.verified_at_ms <= config.grace_ms {
        report.skipped_grace += 1;
        return Ok(false);
    }
    if !cursor_covers_part(config, part)? {
        report.skipped_cursor += 1;
        return Ok(false);
    }
    Ok(true)
}

fn finish_open_deletion<E: RetentionEnvironment>(
    config: &RetentionConfig,
    environment: &mut E,
    root: &File,
    inventory: &InventoryStore,
    part: &PartIdentity,
    opened: OpenPart,
) -> Result<(), RetentionError> {
    let quarantine = open_quarantine(root, &config.archive_root, true)?
        .expect("creating quarantine must return a directory");
    let quarantine_name = quarantine_name(config, part);
    environment
        .checkpoint(RetentionFailurePoint::BeforeRename)
        .map_err(|source| io_error("run before-rename checkpoint", &config.archive_root, source))?;
    let refreshed = inventory.load()?;
    if !intent_source_is_eligible(
        config,
        &refreshed,
        part,
        &mut RetentionReport::default(),
    )? {
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    if entry_identity(&opened.parent, opened.name.as_os_str(), part)? != opened.identity {
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    renameat_with(
        opened.parent.as_fd(),
        &opened.name,
        quarantine.as_fd(),
        &quarantine_name,
        RenameFlags::NOREPLACE,
    )
    .map_err(|error| {
        io_error(
            "rename part to quarantine without replacement",
            Path::new(&part.relative_path),
            error.into(),
        )
    })?;
    environment
        .checkpoint(RetentionFailurePoint::AfterRename)
        .map_err(|source| io_error("run after-rename checkpoint", &config.archive_root, source))?;
    opened.parent.sync_all().map_err(|source| {
        io_error(
            "sync source directory",
            Path::new(&part.relative_path),
            source,
        )
    })?;
    environment
        .checkpoint(RetentionFailurePoint::AfterSourceDirectorySync)
        .map_err(|source| {
            io_error(
                "run after-source-sync checkpoint",
                &config.archive_root,
                source,
            )
        })?;
    quarantine.sync_all().map_err(|source| {
        io_error(
            "sync quarantine directory after rename",
            &config.archive_root,
            source,
        )
    })?;
    environment
        .checkpoint(RetentionFailurePoint::AfterRenameDirectorySync)
        .map_err(|source| {
            io_error(
                "run after-rename-sync checkpoint",
                &config.archive_root,
                source,
            )
        })?;
    remove_verified_quarantine(
        config,
        environment,
        root,
        part,
        &quarantine,
        &quarantine_name,
        Some(opened.identity),
    )?;
    append_local_deleted(config, environment, inventory, part)
}

fn remove_verified_quarantine<E: RetentionEnvironment>(
    config: &RetentionConfig,
    environment: &mut E,
    root: &File,
    part: &PartIdentity,
    quarantine: &File,
    quarantine_name: &str,
    expected_identity: Option<FileIdentity>,
) -> Result<(), RetentionError> {
    environment
        .checkpoint(RetentionFailurePoint::BeforeUnlink)
        .map_err(|source| io_error("run before-unlink checkpoint", &config.archive_root, source))?;
    let (verified_file, verified_identity) =
        match verify_quarantine(quarantine, quarantine_name, part) {
            Ok((file, identity))
                if expected_identity.map_or(true, |expected| expected == identity) =>
            {
                (file, identity)
            }
            Ok(_) | Err(RetentionError::RecoveryMismatch(_)) => {
                restore_quarantine(config, root, quarantine, quarantine_name, part)?;
                return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
            }
            Err(error) => return Err(error),
        };
    let descriptor_metadata = verified_file.metadata().map_err(|source| {
        io_error(
            "refresh quarantined part metadata before unlink",
            Path::new(&part.relative_path),
            source,
        )
    })?;
    let descriptor_identity = FileIdentity::from_metadata(&descriptor_metadata);
    if !descriptor_metadata.file_type().is_file()
        || descriptor_identity != verified_identity
        || entry_identity(
            quarantine,
            std::ffi::OsStr::new(quarantine_name),
            part,
        )? != descriptor_identity
    {
        restore_quarantine(config, root, quarantine, quarantine_name, part)?;
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    unlinkat(quarantine.as_fd(), quarantine_name, AtFlags::empty()).map_err(|error| {
        io_error(
            "unlink quarantined part",
            Path::new(&part.relative_path),
            error.into(),
        )
    })?;
    environment
        .checkpoint(RetentionFailurePoint::AfterUnlink)
        .map_err(|source| io_error("run after-unlink checkpoint", &config.archive_root, source))?;
    quarantine.sync_all().map_err(|source| {
        io_error(
            "sync quarantine directory after unlink",
            &config.archive_root,
            source,
        )
    })?;
    environment
        .checkpoint(RetentionFailurePoint::AfterUnlinkDirectorySync)
        .map_err(|source| {
            io_error(
                "run after-unlink-sync checkpoint",
                &config.archive_root,
                source,
            )
        })?;
    Ok(())
}

fn restore_quarantine(
    config: &RetentionConfig,
    root: &File,
    quarantine: &File,
    quarantine_name: &str,
    part: &PartIdentity,
) -> Result<(), RetentionError> {
    let (source_parent, source_name) = open_part_parent(root, part)?;
    renameat_with(
        quarantine.as_fd(),
        quarantine_name,
        source_parent.as_fd(),
        &source_name,
        RenameFlags::NOREPLACE,
    )
    .map_err(|error| {
        io_error(
            "restore mismatching quarantine entry without replacement",
            Path::new(&part.relative_path),
            error.into(),
        )
    })?;
    quarantine.sync_all().map_err(|source| {
        io_error(
            "sync quarantine directory after restore",
            &config.archive_root,
            source,
        )
    })?;
    source_parent.sync_all().map_err(|source| {
        io_error(
            "sync source directory after restore",
            Path::new(&part.relative_path),
            source,
        )
    })
}

fn append_local_deleted<E: RetentionEnvironment>(
    config: &RetentionConfig,
    environment: &mut E,
    inventory: &InventoryStore,
    part: &PartIdentity,
) -> Result<(), RetentionError> {
    environment
        .checkpoint(RetentionFailurePoint::BeforeLocalDeleted)
        .map_err(|source| {
            io_error(
                "run before-local-deleted checkpoint",
                &config.archive_root,
                source,
            )
        })?;
    inventory.append(&InventoryEvent::LocalDeleted {
        relative_path: part.relative_path.clone(),
        sha256: part.sha256.clone(),
        deleted_at_ms: config.now_ms,
    })?;
    environment
        .checkpoint(RetentionFailurePoint::AfterLocalDeleted)
        .map_err(|source| {
            io_error(
                "run after-local-deleted checkpoint",
                &config.archive_root,
                source,
            )
        })?;
    Ok(())
}

fn recover_intents<E: RetentionEnvironment>(
    config: &RetentionConfig,
    environment: &mut E,
    root: &File,
    inventory: &InventoryStore,
    state: &InventoryState,
    report: &mut RetentionReport,
) -> Result<(), RetentionError> {
    let Some(intents) = state.delete_intents.get(&config.target_id) else {
        return Ok(());
    };
    for (relative_path, intent) in intents {
        if state.locally_deleted.contains_key(relative_path) {
            continue;
        }
        let publication = state
            .local_parts
            .get(relative_path)
            .ok_or_else(|| RetentionError::RecoveryMismatch(relative_path.clone()))?;
        let part = &publication.part;
        if intent.sha256 != part.sha256 {
            return Err(RetentionError::RecoveryMismatch(relative_path.clone()));
        }
        validate_derived_path(part)?;
        let quarantine_name = quarantine_name(config, part);
        let quarantine = open_quarantine(root, &config.archive_root, false)?;
        let quarantine_exists = match &quarantine {
            Some(directory) => entry_exists(directory, &quarantine_name, relative_path)?,
            None => false,
        };
        let source = match open_verified_part(root, part) {
            Ok(opened) => Some(opened),
            Err(RetentionError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
                None
            }
            Err(error) => return Err(error),
        };
        report.examined_files += 1;
        if source.is_some() && !intent_source_is_eligible(config, state, part, report)? {
            continue;
        }
        if quarantine_exists {
            verify_quarantine(
                quarantine
                    .as_ref()
                    .expect("an existing quarantine entry has a directory"),
                &quarantine_name,
                part,
            )?;
        }
        if source.is_none() && quarantine.is_none() {
            return Err(RetentionError::RecoveryMismatch(relative_path.clone()));
        }
        report.eligible_files += 1;
        report.would_delete_files += 1;
        report.would_delete_bytes += part.bytes;
        if config.dry_run {
            continue;
        }
        match (source, quarantine) {
            (Some(opened), Some(directory)) if quarantine_exists => {
                remove_verified_quarantine(
                    config,
                    environment,
                    root,
                    part,
                    &directory,
                    &quarantine_name,
                    None,
                )?;
                finish_open_deletion(config, environment, root, inventory, part, opened)?;
            }
            (Some(opened), _) => {
                finish_open_deletion(config, environment, root, inventory, part, opened)?
            }
            (None, Some(directory)) if quarantine_exists => {
                let (source_parent, _) = open_part_parent(root, part)?;
                source_parent.sync_all().map_err(|source| {
                    io_error(
                        "sync source directory while recovering rename",
                        Path::new(&part.relative_path),
                        source,
                    )
                })?;
                directory.sync_all().map_err(|source| {
                    io_error(
                        "sync quarantine directory while recovering rename",
                        &config.archive_root,
                        source,
                    )
                })?;
                remove_verified_quarantine(
                    config,
                    environment,
                    root,
                    part,
                    &directory,
                    &quarantine_name,
                    None,
                )?;
                append_local_deleted(config, environment, inventory, part)?;
            }
            (None, Some(directory)) => {
                directory.sync_all().map_err(|source| {
                    io_error(
                        "sync quarantine directory while recovering unlink",
                        &config.archive_root,
                        source,
                    )
                })?;
                append_local_deleted(config, environment, inventory, part)?;
            }
            (None, None) => {
                return Err(RetentionError::RecoveryMismatch(relative_path.clone()));
            }
        }
        report.recovered_files += 1;
        report.recovered_bytes += part.bytes;
        report.deleted_files += 1;
        report.deleted_bytes += part.bytes;
    }
    Ok(())
}

fn open_quarantine(
    root: &File,
    archive_root: &Path,
    create: bool,
) -> Result<Option<File>, RetentionError> {
    if create {
        match mkdirat(
            root.as_fd(),
            QUARANTINE_DIRECTORY,
            Mode::from_raw_mode(0o700),
        ) {
            Ok(()) => root.sync_all().map_err(|source| {
                io_error(
                    "sync archive root after quarantine creation",
                    archive_root,
                    source,
                )
            })?,
            Err(rustix::io::Errno::EXIST) => {}
            Err(error) => {
                return Err(io_error(
                    "create quarantine directory",
                    archive_root,
                    error.into(),
                ))
            }
        }
    }
    let fd = match openat(
        root.as_fd(),
        QUARANTINE_DIRECTORY,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    ) {
        Ok(fd) => fd,
        Err(rustix::io::Errno::NOENT) if !create => return Ok(None),
        Err(error) => {
            return Err(io_error(
                "open quarantine directory without following symlinks",
                archive_root,
                error.into(),
            ))
        }
    };
    let directory = File::from(fd);
    let metadata = directory.metadata().map_err(|source| {
        io_error(
            "read quarantine directory metadata",
            archive_root.join(QUARANTINE_DIRECTORY),
            source,
        )
    })?;
    if metadata.mode() & 0o7777 != 0o700 {
        return Err(io_error(
            "validate quarantine directory mode",
            archive_root.join(QUARANTINE_DIRECTORY),
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "quarantine directory permissions must be 0700",
            ),
        ));
    }
    Ok(Some(directory))
}

fn entry_exists(directory: &File, name: &str, relative_path: &str) -> Result<bool, RetentionError> {
    match openat(
        directory.as_fd(),
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    ) {
        Ok(fd) => {
            drop(fd);
            Ok(true)
        }
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(error) => Err(io_error(
            "inspect quarantine entry without following symlinks",
            Path::new(relative_path),
            error.into(),
        )),
    }
}

fn entry_identity(
    directory: &File,
    name: &std::ffi::OsStr,
    part: &PartIdentity,
) -> Result<FileIdentity, RetentionError> {
    let fd = openat(
        directory.as_fd(),
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(|error| {
        io_error(
            "reopen selected part without following symlinks",
            Path::new(&part.relative_path),
            error.into(),
        )
    })?;
    let file = File::from(fd);
    let metadata = file.metadata().map_err(|source| {
        io_error(
            "read selected part metadata",
            Path::new(&part.relative_path),
            source,
        )
    })?;
    if !metadata.file_type().is_file() {
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    Ok(FileIdentity::from_metadata(&metadata))
}

fn verify_quarantine(
    directory: &File,
    name: &str,
    part: &PartIdentity,
) -> Result<(File, FileIdentity), RetentionError> {
    let fd = openat(
        directory.as_fd(),
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(|error| {
        io_error(
            "open quarantined part without following symlinks",
            Path::new(&part.relative_path),
            error.into(),
        )
    })?;
    let mut file = File::from(fd);
    let metadata = file.metadata().map_err(|source| {
        io_error(
            "read quarantined part metadata",
            Path::new(&part.relative_path),
            source,
        )
    })?;
    if !metadata.file_type().is_file() || metadata.len() != part.bytes {
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    let sha256 = sha256_reader(&mut file).map_err(|source| {
        io_error(
            "hash quarantined part",
            Path::new(&part.relative_path),
            source,
        )
    })?;
    if sha256 != part.sha256 {
        return Err(RetentionError::RecoveryMismatch(part.relative_path.clone()));
    }
    Ok((file, FileIdentity::from_metadata(&metadata)))
}

fn quarantine_name(config: &RetentionConfig, part: &PartIdentity) -> String {
    let mut digest = Sha256::new();
    digest.update(config.target_id.as_bytes());
    digest.update([0]);
    digest.update(part.relative_path.as_bytes());
    digest.update([0]);
    digest.update(part.sha256.as_bytes());
    format!("{:x}.parquet", digest.finalize())
}

fn unsafe_path(path: &str, reason: &str) -> RetentionError {
    RetentionError::UnsafePath {
        path: path.to_owned(),
        reason: reason.to_owned(),
    }
}

fn io_error(operation: &'static str, path: impl AsRef<Path>, source: io::Error) -> RetentionError {
    RetentionError::Io {
        operation,
        path: path.as_ref().to_path_buf(),
        source,
    }
}
