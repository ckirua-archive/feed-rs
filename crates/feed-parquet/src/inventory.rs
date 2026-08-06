use crate::ArchiveCursor;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;

const INVENTORY_FILENAME: &str = ".feed-parquet-inventory.jsonl";
const INVENTORY_VERSION: u32 = 1;
const MAX_LINE_BYTES: usize = 1024 * 1024;
const MAX_REMOTE_CONFLICT_REASON_BYTES: usize = 512;

/// The immutable identity of one locally published Parquet part.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartIdentity {
    pub relative_path: String,
    pub sha256: String,
    pub bytes: u64,
    pub rows: u64,
    pub venue: String,
    pub dataset: String,
    /// UTC calendar date in `YYYY-MM-DD` form.
    pub date: String,
    /// UTC hour in the inclusive range 0 through 23.
    pub hour: u8,
    pub source: String,
    pub start: ArchiveCursor,
    pub end: ArchiveCursor,
}

/// A source journal interval whose complete local part set was published.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntervalIdentity {
    pub source: String,
    pub start: ArchiveCursor,
    pub end: ArchiveCursor,
    pub compact_manifest_relative_path: String,
    pub compact_manifest_sha256: String,
    /// The strictly sorted, duplicate-free set of part paths in this interval.
    pub part_relative_paths: Vec<String>,
}

/// A target-scoped checksum verification of one immutable part.
///
/// The fields deliberately identify storage rather than carrying a URL or any
/// credentials. `version` is an optional provider-issued immutable version ID.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteIdentity {
    pub target_id: String,
    pub relative_path: String,
    pub expected_bytes: u64,
    pub expected_sha256: String,
    pub backend: String,
    pub container: String,
    pub object: String,
    pub version: Option<String>,
    pub verification_method: String,
    pub verification_evidence: String,
    pub verified_at_ms: u64,
}
/// The first durable evidence that a target does not contain the expected part.
///
/// Conflict evidence is sticky: replay retains this complete first observation
/// and will not replace it with later observations for the same target and path.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteConflict {
    pub target_id: String,
    pub relative_path: String,
    pub expected_sha256: String,
    pub observed_bytes: Option<u64>,
    pub observed_sha256: Option<String>,
    pub reason: String,
    pub observed_at_ms: u64,
}

/// One durable inventory transition.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InventoryEvent {
    LocalPartPublished {
        part: PartIdentity,
        published_at_ms: u64,
    },
    IntervalCompleted {
        interval: IntervalIdentity,
    },
    RemoteVerified {
        remote: RemoteIdentity,
    },
    RemoteConflict {
        target_id: String,
        relative_path: String,
        expected_sha256: String,
        observed_bytes: Option<u64>,
        observed_sha256: Option<String>,
        reason: String,
        observed_at_ms: u64,
    },
    DeleteIntent {
        relative_path: String,
        sha256: String,
        target_id: String,
        requested_at_ms: u64,
    },
    LocalDeleted {
        relative_path: String,
        sha256: String,
        deleted_at_ms: u64,
    },
}

/// The first durable publication observation for one immutable local part.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalPartPublication {
    pub part: PartIdentity,
    pub published_at_ms: u64,
}

/// The first durable target-scoped request to delete one immutable local part.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeleteIntentState {
    pub relative_path: String,
    pub sha256: String,
    pub target_id: String,
    pub requested_at_ms: u64,
}

/// The first durable observation that one immutable local part was deleted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalDeletion {
    pub relative_path: String,
    pub sha256: String,
    pub deleted_at_ms: u64,
}
/// Inventory facts required before filesystem and grace-period retention policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetentionEligibilityInputs<'a> {
    pub publication: &'a LocalPartPublication,
    pub completed_interval: &'a IntervalIdentity,
    pub remote_verification: &'a RemoteIdentity,
}

/// Deterministic effective state reconstructed from the inventory journal.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InventoryState {
    pub local_parts: BTreeMap<String, LocalPartPublication>,
    pub completed_intervals: Vec<IntervalIdentity>,
    /// Target ID, then part relative path.
    pub remote_verifications: BTreeMap<String, BTreeMap<String, RemoteIdentity>>,
    /// Target ID, then part relative path. The first observation is sticky.
    pub remote_conflicts: BTreeMap<String, BTreeMap<String, RemoteConflict>>,
    /// Target ID, then part relative path.
    pub delete_intents: BTreeMap<String, BTreeMap<String, DeleteIntentState>>,
    pub locally_deleted: BTreeMap<String, LocalDeletion>,
}
impl InventoryState {
    /// Return the verification only when every local immutable identity field
    /// represented by the remote record matches exactly.
    pub fn exact_remote_verification(
        &self,
        target_id: &str,
        relative_path: &str,
        expected_bytes: u64,
        expected_sha256: &str,
    ) -> Option<&RemoteIdentity> {
        self.remote_verifications
            .get(target_id)?
            .get(relative_path)
            .filter(|remote| {
                remote.target_id == target_id
                    && remote.relative_path == relative_path
                    && remote.expected_bytes == expected_bytes
                    && remote.expected_sha256 == expected_sha256
            })
    }

    /// Return the sticky first conflict observation for this target and path.
    pub fn remote_conflict(&self, target_id: &str, relative_path: &str) -> Option<&RemoteConflict> {
        self.remote_conflicts.get(target_id)?.get(relative_path)
    }

    pub fn has_remote_conflict(&self, target_id: &str, relative_path: &str) -> bool {
        self.remote_conflict(target_id, relative_path).is_some()
    }

    /// Whether a completed, still-local part may be considered for this target.
    ///
    /// Any existing target/path outcome blocks another upload. This is
    /// deliberately fail-closed even for a manually constructed inconsistent
    /// state whose verification does not match the local immutable identity.
    pub fn is_upload_eligible(&self, target_id: &str, relative_path: &str) -> bool {
        let Some(publication) = self.local_parts.get(relative_path) else {
            return false;
        };
        completed_interval_containing_part(self, &publication.part).is_some()
            && !self.locally_deleted.contains_key(relative_path)
            && !self
                .remote_verifications
                .get(target_id)
                .is_some_and(|parts| parts.contains_key(relative_path))
            && !self
                .remote_conflicts
                .get(target_id)
                .is_some_and(|parts| parts.contains_key(relative_path))
    }

    /// Return durable retention facts; callers still enforce cursor, grace
    /// period, and exact on-disk bytes/checksum policy.
    pub fn retention_eligibility_inputs(
        &self,
        target_id: &str,
        relative_path: &str,
    ) -> Option<RetentionEligibilityInputs<'_>> {
        if self.has_remote_conflict(target_id, relative_path)
            || self.locally_deleted.contains_key(relative_path)
        {
            return None;
        }
        let publication = self.local_parts.get(relative_path)?;
        let completed_interval = completed_interval_containing_part(self, &publication.part)?;
        let remote_verification = self.exact_remote_verification(
            target_id,
            relative_path,
            publication.part.bytes,
            &publication.part.sha256,
        )?;
        Some(RetentionEligibilityInputs {
            publication,
            completed_interval,
            remote_verification,
        })
    }
}

/// Failure to lock, replay, validate, or durably append an inventory event.
#[derive(Debug, Error)]
pub enum InventoryError {
    #[error("inventory path {0:?} has no parent directory")]
    InvalidPath(PathBuf),
    #[error("could not {operation} inventory path {path:?}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("inventory line {line} exceeds the {max_bytes}-byte limit")]
    OversizedLine { line: u64, max_bytes: usize },
    #[error("inventory ends with an unterminated line {line}")]
    TornLine { line: u64 },
    #[error("inventory line {line} is malformed: {source}")]
    MalformedLine {
        line: u64,
        #[source]
        source: serde_json::Error,
    },
    #[error("inventory line {line} is valid JSON but not canonically encoded")]
    NonCanonicalLine { line: u64 },
    #[error("inventory line {line} uses unsupported version {version}")]
    UnsupportedVersion { line: u64, version: u32 },
    #[error("serialized inventory event exceeds the {max_bytes}-byte line limit")]
    EventTooLarge { max_bytes: usize },
    #[error("invalid inventory event: {0}")]
    InvalidEvent(String),
    #[error("part path {path:?} was reused with a different immutable identity")]
    ConflictingPart { path: String },
    #[error("could not serialize inventory event: {0}")]
    Serialize(#[from] serde_json::Error),
}

/// A canonical, append-only inventory journal for one archive root.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InventoryStore {
    path: PathBuf,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    event: InventoryEvent,
}
#[derive(Serialize)]
struct RecordRef<'a> {
    version: u32,
    event: &'a InventoryEvent,
}

impl InventoryStore {
    /// Use the default inventory journal inside `archive_root`.
    pub fn new(archive_root: impl AsRef<Path>) -> Self {
        Self {
            path: Self::default_path(archive_root),
        }
    }

    /// Use an explicitly selected inventory journal path.
    pub fn from_path(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Return `<archive_root>/.feed-parquet-inventory.jsonl`.
    pub fn default_path(archive_root: impl AsRef<Path>) -> PathBuf {
        archive_root.as_ref().join(INVENTORY_FILENAME)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Lock and replay the complete journal into deterministic effective state.
    pub fn load(&self) -> Result<InventoryState, InventoryError> {
        self.with_locked_file(|file| self.replay(file))
    }

    /// Validate and durably append one effective transition.
    ///
    /// An event already reflected in the journal is acknowledged without adding
    /// another line. Success for a new event is returned only after `write_all`,
    /// `flush`, and `sync_all` have completed while holding the exclusive lock.
    pub fn append(&self, event: &InventoryEvent) -> Result<(), InventoryError> {
        self.with_locked_file(|file| {
            let mut state = self.replay(file)?;
            if !apply_event(&mut state, event)? {
                return Ok(());
            }

            let record = RecordRef {
                version: INVENTORY_VERSION,
                event,
            };
            let mut bytes = serde_json::to_vec(&record)?;
            bytes.push(b'\n');
            if bytes.len() > MAX_LINE_BYTES {
                return Err(InventoryError::EventTooLarge {
                    max_bytes: MAX_LINE_BYTES,
                });
            }
            file.seek(SeekFrom::End(0))
                .map_err(|source| self.io_error("seek to inventory end", source))?;
            file.write_all(&bytes)
                .map_err(|source| self.io_error("append inventory event", source))?;
            file.flush()
                .map_err(|source| self.io_error("flush inventory event", source))?;
            file.sync_all()
                .map_err(|source| self.io_error("sync inventory event", source))?;
            let parent = self
                .path
                .parent()
                .ok_or_else(|| InventoryError::InvalidPath(self.path.clone()))?;
            File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(|source| self.io_error("sync inventory parent", source))?;
            Ok(())
        })
    }

    fn with_locked_file<T>(
        &self,
        operation: impl FnOnce(&mut File) -> Result<T, InventoryError>,
    ) -> Result<T, InventoryError> {
        let parent = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .ok_or_else(|| InventoryError::InvalidPath(self.path.clone()))?;
        fs::create_dir_all(parent)
            .map_err(|source| self.io_error("create inventory parent", source))?;
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.path)
            .map_err(|source| self.io_error("open inventory", source))?;
        file.lock_exclusive()
            .map_err(|source| self.io_error("lock inventory", source))?;
        let result = operation(&mut file);
        let unlock_result =
            FileExt::unlock(&file).map_err(|source| self.io_error("unlock inventory", source));
        match (result, unlock_result) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    fn replay(&self, file: &mut File) -> Result<InventoryState, InventoryError> {
        file.seek(SeekFrom::Start(0))
            .map_err(|source| self.io_error("rewind inventory", source))?;
        let mut reader = BufReader::new(file);
        let mut state = InventoryState::default();
        let mut line_number = 0_u64;

        loop {
            let Some(line) = self.read_bounded_line(&mut reader, line_number + 1)? else {
                break;
            };
            line_number += 1;
            let record: Record =
                serde_json::from_slice(&line).map_err(|source| InventoryError::MalformedLine {
                    line: line_number,
                    source,
                })?;
            let canonical = serde_json::to_vec(&record)?;
            if line != canonical {
                return Err(InventoryError::NonCanonicalLine { line: line_number });
            }
            if record.version != INVENTORY_VERSION {
                return Err(InventoryError::UnsupportedVersion {
                    line: line_number,
                    version: record.version,
                });
            }
            apply_event(&mut state, &record.event).map_err(|error| match error {
                InventoryError::InvalidEvent(reason) => {
                    InventoryError::InvalidEvent(format!("line {line_number}: {reason}"))
                }
                other => other,
            })?;
        }
        Ok(state)
    }

    fn read_bounded_line<R: BufRead>(
        &self,
        reader: &mut R,
        line_number: u64,
    ) -> Result<Option<Vec<u8>>, InventoryError> {
        let mut line = Vec::new();
        loop {
            let available = reader
                .fill_buf()
                .map_err(|source| self.io_error("read inventory", source))?;
            if available.is_empty() {
                return if line.is_empty() {
                    Ok(None)
                } else {
                    Err(InventoryError::TornLine { line: line_number })
                };
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let consumed = newline.map_or(available.len(), |index| index + 1);
            if line.len().saturating_add(consumed) > MAX_LINE_BYTES {
                return Err(InventoryError::OversizedLine {
                    line: line_number,
                    max_bytes: MAX_LINE_BYTES,
                });
            }
            let payload_len = newline.unwrap_or(consumed);
            line.extend_from_slice(&available[..payload_len]);
            reader.consume(consumed);
            if newline.is_some() {
                return Ok(Some(line));
            }
        }
    }

    fn io_error(&self, operation: &'static str, source: io::Error) -> InventoryError {
        InventoryError::Io {
            operation,
            path: self.path.clone(),
            source,
        }
    }
}

fn apply_event(state: &mut InventoryState, event: &InventoryEvent) -> Result<bool, InventoryError> {
    match event {
        InventoryEvent::LocalPartPublished {
            part,
            published_at_ms,
        } => {
            validate_part(part)?;
            validate_timestamp(*published_at_ms);
            match state.local_parts.get(&part.relative_path) {
                Some(existing) if existing.part == *part => Ok(false),
                Some(_) => Err(InventoryError::ConflictingPart {
                    path: part.relative_path.clone(),
                }),
                None => {
                    if interval_is_completed_for_part(state, part) {
                        return Err(InventoryError::InvalidEvent(format!(
                            "cannot publish another local part after interval completion for {:?}",
                            part.relative_path
                        )));
                    }
                    state.local_parts.insert(
                        part.relative_path.clone(),
                        LocalPartPublication {
                            part: part.clone(),
                            published_at_ms: *published_at_ms,
                        },
                    );
                    Ok(true)
                }
            }
        }
        InventoryEvent::IntervalCompleted { interval } => {
            validate_interval(interval)?;
            match state
                .completed_intervals
                .binary_search_by(|existing| compare_intervals(existing, interval))
            {
                Ok(index) if state.completed_intervals[index] == *interval => Ok(false),
                Ok(_) => Err(InventoryError::InvalidEvent(format!(
                    "interval {:?} was completed with a different immutable identity",
                    interval.source
                ))),
                Err(index) => {
                    validate_exact_interval_parts(state, interval)?;
                    state.completed_intervals.insert(index, interval.clone());
                    Ok(true)
                }
            }
        }
        InventoryEvent::RemoteVerified { remote } => {
            validate_remote(remote)?;
            let part = known_matching_part(state, &remote.relative_path, &remote.expected_sha256)?;
            if part.bytes != remote.expected_bytes {
                return Err(InventoryError::InvalidEvent(format!(
                    "byte count does not match locally published part {:?}",
                    remote.relative_path
                )));
            }
            if completed_interval_containing_part(state, part).is_none() {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot verify remote copy before interval completion for {:?}",
                    remote.relative_path
                )));
            }
            if state.has_remote_conflict(&remote.target_id, &remote.relative_path) {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot verify target {:?} and part {:?} after a sticky remote conflict",
                    remote.target_id, remote.relative_path
                )));
            }
            if let Some(existing) = state
                .remote_verifications
                .get(&remote.target_id)
                .and_then(|parts| parts.get(&remote.relative_path))
            {
                return if same_remote_verification(existing, remote) {
                    Ok(false)
                } else {
                    Err(InventoryError::InvalidEvent(format!(
                        "remote verification for target {:?} and part {:?} conflicts with its immutable identity",
                        remote.target_id, remote.relative_path
                    )))
                };
            }
            if state.locally_deleted.contains_key(&remote.relative_path) {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot verify remote copy for already deleted local part {:?}",
                    remote.relative_path
                )));
            }
            state
                .remote_verifications
                .entry(remote.target_id.clone())
                .or_default()
                .insert(remote.relative_path.clone(), remote.clone());
            Ok(true)
        }
        InventoryEvent::RemoteConflict {
            target_id,
            relative_path,
            expected_sha256,
            observed_bytes,
            observed_sha256,
            reason,
            observed_at_ms,
        } => {
            validate_remote_conflict(
                target_id,
                relative_path,
                expected_sha256,
                *observed_bytes,
                observed_sha256.as_deref(),
                reason,
                *observed_at_ms,
            )?;
            let part = known_matching_part(state, relative_path, expected_sha256)?;
            if completed_interval_containing_part(state, part).is_none() {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot record remote conflict before interval completion for {relative_path:?}"
                )));
            }
            if state
                .remote_verifications
                .get(target_id)
                .is_some_and(|parts| parts.contains_key(relative_path))
            {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot conflict with an already verified object for target {target_id:?} and part {relative_path:?}"
                )));
            }
            if let Some(existing) = state.remote_conflict(target_id, relative_path) {
                return if same_remote_conflict(
                    existing,
                    expected_sha256,
                    *observed_bytes,
                    observed_sha256.as_deref(),
                    reason,
                ) {
                    Ok(false)
                } else {
                    Err(InventoryError::InvalidEvent(format!(
                        "remote conflict for target {target_id:?} and part {relative_path:?} cannot replace its first sticky evidence"
                    )))
                };
            }
            if state.locally_deleted.contains_key(relative_path) {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot record remote conflict for already deleted local part {relative_path:?}"
                )));
            }
            state
                .remote_conflicts
                .entry(target_id.clone())
                .or_default()
                .insert(
                    relative_path.clone(),
                    RemoteConflict {
                        target_id: target_id.clone(),
                        relative_path: relative_path.clone(),
                        expected_sha256: expected_sha256.clone(),
                        observed_bytes: *observed_bytes,
                        observed_sha256: observed_sha256.clone(),
                        reason: reason.clone(),
                        observed_at_ms: *observed_at_ms,
                    },
                );
            Ok(true)
        }
        InventoryEvent::DeleteIntent {
            relative_path,
            sha256,
            target_id,
            requested_at_ms,
        } => {
            validate_relative_path(relative_path)?;
            validate_sha256(sha256)?;
            validate_nonempty_text("target ID", target_id)?;
            validate_timestamp(*requested_at_ms);
            let part = known_matching_part(state, relative_path, sha256)?;
            if let Some(existing) = state
                .delete_intents
                .get(target_id)
                .and_then(|parts| parts.get(relative_path))
            {
                return if existing.sha256 == *sha256 {
                    Ok(false)
                } else {
                    Err(InventoryError::InvalidEvent(format!(
                        "delete intent for target {target_id:?} and part {relative_path:?} conflicts with its immutable identity"
                    )))
                };
            }
            if state.locally_deleted.contains_key(relative_path) {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot create delete intent for already deleted local part {:?}",
                    relative_path
                )));
            }
            if state
                .exact_remote_verification(target_id, relative_path, part.bytes, &part.sha256)
                .is_none()
            {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot delete local part {relative_path:?} before verification for target {target_id:?}"
                )));
            }
            state
                .delete_intents
                .entry(target_id.clone())
                .or_default()
                .insert(
                    relative_path.clone(),
                    DeleteIntentState {
                        relative_path: relative_path.clone(),
                        sha256: sha256.clone(),
                        target_id: target_id.clone(),
                        requested_at_ms: *requested_at_ms,
                    },
                );
            Ok(true)
        }
        InventoryEvent::LocalDeleted {
            relative_path,
            sha256,
            deleted_at_ms,
        } => {
            validate_relative_path(relative_path)?;
            validate_sha256(sha256)?;
            validate_timestamp(*deleted_at_ms);
            known_matching_part(state, relative_path, sha256)?;
            if let Some(existing) = state.locally_deleted.get(relative_path) {
                return if existing.sha256 == *sha256 {
                    Ok(false)
                } else {
                    Err(InventoryError::InvalidEvent(format!(
                        "local deletion for part {relative_path:?} conflicts with its immutable identity"
                    )))
                };
            }
            if !state
                .delete_intents
                .values()
                .any(|parts| parts.contains_key(relative_path))
            {
                return Err(InventoryError::InvalidEvent(format!(
                    "cannot record local deletion without delete intent for {:?}",
                    relative_path
                )));
            }
            state.locally_deleted.insert(
                relative_path.clone(),
                LocalDeletion {
                    relative_path: relative_path.clone(),
                    sha256: sha256.clone(),
                    deleted_at_ms: *deleted_at_ms,
                },
            );
            Ok(true)
        }
    }
}

fn interval_is_completed_for_part(state: &InventoryState, part: &PartIdentity) -> bool {
    state.completed_intervals.iter().any(|interval| {
        interval.source == part.source && interval.start == part.start && interval.end == part.end
    })
}
fn completed_interval_containing_part<'a>(
    state: &'a InventoryState,
    part: &PartIdentity,
) -> Option<&'a IntervalIdentity> {
    state.completed_intervals.iter().find(|interval| {
        interval.source == part.source
            && interval.start == part.start
            && interval.end == part.end
            && interval
                .part_relative_paths
                .binary_search(&part.relative_path)
                .is_ok()
    })
}

fn compare_intervals(left: &IntervalIdentity, right: &IntervalIdentity) -> std::cmp::Ordering {
    left.source
        .cmp(&right.source)
        .then_with(|| left.start.day.cmp(&right.start.day))
        .then_with(|| left.start.offset.cmp(&right.start.offset))
        .then_with(|| left.end.day.cmp(&right.end.day))
        .then_with(|| left.end.offset.cmp(&right.end.offset))
}

fn known_matching_part<'a>(
    state: &'a InventoryState,
    relative_path: &str,
    sha256: &str,
) -> Result<&'a PartIdentity, InventoryError> {
    match state.local_parts.get(relative_path) {
        None => Err(InventoryError::InvalidEvent(format!(
            "part {:?} has not been locally published",
            relative_path
        ))),
        Some(publication) if publication.part.sha256 != sha256 => {
            Err(InventoryError::InvalidEvent(format!(
                "checksum does not match locally published part {:?}",
                relative_path
            )))
        }
        Some(publication) => Ok(&publication.part),
    }
}
fn validate_exact_interval_parts(
    state: &InventoryState,
    interval: &IntervalIdentity,
) -> Result<(), InventoryError> {
    for relative_path in &interval.part_relative_paths {
        let publication = state.local_parts.get(relative_path).ok_or_else(|| {
            InventoryError::InvalidEvent(format!(
                "interval lists unpublished part {relative_path:?}"
            ))
        })?;
        let part = &publication.part;
        if part.source != interval.source
            || part.start != interval.start
            || part.end != interval.end
        {
            return Err(InventoryError::InvalidEvent(format!(
                "listed part {relative_path:?} does not belong to the completed interval"
            )));
        }
    }

    if let Some(unlisted) = state.local_parts.values().find(|publication| {
        let part = &publication.part;
        part.source == interval.source
            && part.start == interval.start
            && part.end == interval.end
            && interval
                .part_relative_paths
                .binary_search(&part.relative_path)
                .is_err()
    }) {
        return Err(InventoryError::InvalidEvent(format!(
            "published interval part {:?} is absent from the exact part set",
            unlisted.part.relative_path
        )));
    }
    Ok(())
}

fn same_remote_verification(left: &RemoteIdentity, right: &RemoteIdentity) -> bool {
    left.target_id == right.target_id
        && left.relative_path == right.relative_path
        && left.expected_bytes == right.expected_bytes
        && left.expected_sha256 == right.expected_sha256
        && left.backend == right.backend
        && left.container == right.container
        && left.object == right.object
        && left.version == right.version
        && left.verification_method == right.verification_method
        && left.verification_evidence == right.verification_evidence
}
fn same_remote_conflict(
    existing: &RemoteConflict,
    expected_sha256: &str,
    observed_bytes: Option<u64>,
    observed_sha256: Option<&str>,
    reason: &str,
) -> bool {
    existing.expected_sha256 == expected_sha256
        && existing.observed_bytes == observed_bytes
        && existing.observed_sha256.as_deref() == observed_sha256
        && existing.reason == reason
}

/// Every `u64` value is a finite epoch-millisecond observation. Inventory
/// replay intentionally makes no comparison with the current wall clock.
fn validate_timestamp(_timestamp_ms: u64) {}

fn validate_part(part: &PartIdentity) -> Result<(), InventoryError> {
    validate_relative_path(&part.relative_path)?;
    validate_sha256(&part.sha256)?;
    validate_nonempty_text("venue", &part.venue)?;
    validate_nonempty_text("dataset", &part.dataset)?;
    validate_nonempty_text("source", &part.source)?;
    if part.hour > 23 {
        return Err(InventoryError::InvalidEvent(format!(
            "UTC hour {} is outside 0..=23",
            part.hour
        )));
    }
    if part.date.len() != 10
        || part.date.as_bytes()[4] != b'-'
        || part.date.as_bytes()[7] != b'-'
        || part
            .date
            .bytes()
            .enumerate()
            .any(|(index, byte)| !matches!(index, 4 | 7) && !byte.is_ascii_digit())
        || chrono::NaiveDate::parse_from_str(&part.date, "%Y-%m-%d").is_err()
    {
        return Err(InventoryError::InvalidEvent(format!(
            "UTC date {:?} is not canonical YYYY-MM-DD",
            part.date
        )));
    }
    validate_cursor(part.start)?;
    validate_cursor(part.end)?;
    validate_cursor_order(part.start, part.end)
}

fn validate_interval(interval: &IntervalIdentity) -> Result<(), InventoryError> {
    validate_nonempty_text("source", &interval.source)?;
    validate_cursor(interval.start)?;
    validate_cursor(interval.end)?;
    validate_cursor_order(interval.start, interval.end)?;
    validate_relative_path(&interval.compact_manifest_relative_path)?;
    validate_sha256(&interval.compact_manifest_sha256)?;
    for relative_path in &interval.part_relative_paths {
        validate_relative_path(relative_path)?;
    }
    if interval
        .part_relative_paths
        .windows(2)
        .any(|pair| pair[0] >= pair[1])
    {
        return Err(InventoryError::InvalidEvent(
            "interval part paths must be strictly sorted and duplicate-free".to_owned(),
        ));
    }
    Ok(())
}

fn validate_remote(remote: &RemoteIdentity) -> Result<(), InventoryError> {
    validate_nonempty_text("target ID", &remote.target_id)?;
    validate_relative_path(&remote.relative_path)?;
    validate_sha256(&remote.expected_sha256)?;
    validate_nonempty_text("remote backend", &remote.backend)?;
    validate_nonempty_text("remote container", &remote.container)?;
    validate_nonempty_text("remote object", &remote.object)?;
    if let Some(version) = &remote.version {
        validate_nonempty_text("remote version", version)?;
    }
    validate_nonempty_text("verification method", &remote.verification_method)?;
    validate_nonempty_text("verification evidence", &remote.verification_evidence)?;
    validate_timestamp(remote.verified_at_ms);
    Ok(())
}
fn validate_remote_conflict(
    target_id: &str,
    relative_path: &str,
    expected_sha256: &str,
    _observed_bytes: Option<u64>,
    observed_sha256: Option<&str>,
    reason: &str,
    observed_at_ms: u64,
) -> Result<(), InventoryError> {
    validate_nonempty_text("target ID", target_id)?;
    validate_relative_path(relative_path)?;
    validate_sha256(expected_sha256)?;
    if let Some(observed_sha256) = observed_sha256 {
        validate_sha256(observed_sha256)?;
    }
    validate_remote_conflict_reason(reason)?;
    validate_timestamp(observed_at_ms);
    Ok(())
}

fn validate_remote_conflict_reason(reason: &str) -> Result<(), InventoryError> {
    if reason.trim().is_empty()
        || reason.len() > MAX_REMOTE_CONFLICT_REASON_BYTES
        || reason.chars().any(char::is_control)
        || reason.contains("://")
    {
        return Err(InventoryError::InvalidEvent(format!(
            "remote conflict reason must be 1..={MAX_REMOTE_CONFLICT_REASON_BYTES} bytes with no control characters or URLs"
        )));
    }
    let lowercase = reason.to_ascii_lowercase();
    const SECRET_MARKERS: &[&str] = &[
        "authorization",
        "credential",
        "password",
        "secret",
        "access_key",
        "access-key",
        "session_token",
        "session-token",
        "security-token",
        "x-amz-signature",
        "token=",
    ];
    if SECRET_MARKERS
        .iter()
        .any(|marker| lowercase.contains(marker))
        || reason
            .split(|character: char| !character.is_ascii_alphanumeric())
            .any(|word| {
                word.len() >= 20
                    && (word.starts_with("AKIA")
                        || word.starts_with("ASIA")
                        || word.starts_with("akia")
                        || word.starts_with("asia"))
            })
    {
        return Err(InventoryError::InvalidEvent(
            "remote conflict reason must not contain credential-like material".to_owned(),
        ));
    }
    Ok(())
}

fn validate_nonempty_text(field: &str, value: &str) -> Result<(), InventoryError> {
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(InventoryError::InvalidEvent(format!(
            "{field} must be nonempty and contain no control characters"
        )));
    }
    if value.contains("://") {
        return Err(InventoryError::InvalidEvent(format!(
            "{field} must be an identifier, not a URL"
        )));
    }
    Ok(())
}

fn validate_relative_path(path: &str) -> Result<(), InventoryError> {
    let windows_absolute = path.as_bytes().get(1) == Some(&b':')
        && path.as_bytes().first().is_some_and(u8::is_ascii_alphabetic);
    if path.is_empty()
        || Path::new(path).is_absolute()
        || windows_absolute
        || path.contains('\\')
        || path.chars().any(char::is_control)
        || path
            .split('/')
            .any(|component| component.is_empty() || matches!(component, "." | ".."))
    {
        return Err(InventoryError::InvalidEvent(format!(
            "path {path:?} is not a canonical archive-relative path"
        )));
    }
    Ok(())
}

fn validate_sha256(sha256: &str) -> Result<(), InventoryError> {
    if sha256.len() != 64
        || !sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(InventoryError::InvalidEvent(
            "SHA-256 must be exactly 64 lowercase hexadecimal characters".to_owned(),
        ));
    }
    Ok(())
}

fn validate_cursor(cursor: ArchiveCursor) -> Result<(), InventoryError> {
    if cursor.day.is_none() && cursor.offset != 0 {
        return Err(InventoryError::InvalidEvent(
            "a cursor without a day must have offset zero".to_owned(),
        ));
    }
    Ok(())
}

fn validate_cursor_order(start: ArchiveCursor, end: ArchiveCursor) -> Result<(), InventoryError> {
    let ordered = match (start.day, end.day) {
        (None, None) => start.offset <= end.offset,
        (None, Some(_)) => true,
        (Some(_), None) => false,
        (Some(start_day), Some(end_day)) => {
            start_day < end_day || (start_day == end_day && start.offset <= end.offset)
        }
    };
    if ordered {
        Ok(())
    } else {
        Err(InventoryError::InvalidEvent(
            "inventory interval end precedes its start".to_owned(),
        ))
    }
}
