//! Durable publication of bounded journal batches as immutable local Parquet parts.
//!
//! [`ParquetArchive::commit_batch`] writes and synchronizes every part before it
//! advances the associated [`CursorStore`]. A successful cursor therefore means
//! that every row before that cursor is already durable. Part names are
//! deterministic, so retrying the same batch validates and reuses matching parts
//! rather than replacing published data.

mod cursor;
pub mod binance;
pub mod bybit;
pub mod deribit;
pub mod hip3;
mod inventory;
mod journal_reclaim;
pub mod kraken;
pub mod lighter;
mod metrics;
pub mod okx;
mod parquet;
mod retention;
mod s3;

use serde::{Deserialize, Serialize};
use std::io;
use std::path::PathBuf;
use thiserror::Error;

pub use cursor::{CursorError, CursorStore};
pub use inventory::{
    DeleteIntentState, IntervalIdentity, InventoryError, InventoryEvent, InventoryState,
    InventoryStore, LocalDeletion, LocalPartPublication, PartIdentity, RemoteConflict,
    RemoteIdentity, RetentionEligibilityInputs,
};
pub use metrics::{
    render_capacity_prometheus, render_run_prometheus, snapshot_metrics, write_prometheus_atomic,
    DailyMetrics, DatasetMetrics, DiskMetrics, MetricsConfig, MetricsError, MetricsSnapshot,
    RunMetrics, SourceRunMetrics, TargetMetrics, TargetTimestamp,
};
pub use parquet::ParquetArchive;
pub use journal_reclaim::{
    reclaim_closed_journals, JournalReclaimConfig, JournalReclaimError, JournalReclaimReport,
    JOURNAL_ROTATE_LOCK_PATH,
};
pub use retention::{
    retain_verified_parts, retain_verified_parts_with, RetentionConfig, RetentionEnvironment,
    RetentionError, RetentionFailurePoint, RetentionReport,
};
pub use s3::{
    sync_inventory_to_s3, sync_inventory_to_s3_with_client, S3GetObject, S3HeadObject,
    S3ObjectClient, S3PutRequest, S3RemoteError, S3SyncError, S3SyncReport, S3TargetConfig,
    S3UploadConfig, MAX_SINGLE_PUT_BYTES,
};

/// One canonical archive record.
///
/// Parquet files store these fields as columns in precisely this declaration
/// order. Millisecond timestamps are unsigned Unix-epoch values; an absent
/// exchange timestamp is written as null.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveRow {
    pub event_id: String,
    pub venue: String,
    pub dataset: String,
    pub symbol: String,
    pub received_at_ms: u64,
    pub exchange_ts_ms: Option<u64>,
    pub payload_json: String,
}

/// Position immediately after the journal input represented by an archive batch.
///
/// `None` denotes an undated journal or the position before its first dated
/// segment and is valid only with offset zero. A present day is an opaque
/// source-defined segment identifier (shared journals use days since Unix epoch).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveCursor {
    pub day: Option<u32>,
    pub offset: u64,
}

/// A bounded, explicitly acknowledged journal interval.
///
/// `start` is the cursor previously loaded from the store and `end` is the
/// position immediately after `rows`. An empty `rows` vector is still an
/// explicit batch and may advance the cursor without creating a Parquet part.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveBatch {
    pub source: String,
    pub start: ArchiveCursor,
    pub end: ArchiveCursor,
    pub rows: Vec<ArchiveRow>,
}

/// Physical Parquet writer settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveConfig {
    /// Zstandard compression level passed to Arrow's Parquet writer.
    pub compression_level: i32,
    /// Maximum number of records in each Parquet row group.
    pub max_row_group_size: usize,
}

impl Default for ArchiveConfig {
    fn default() -> Self {
        Self {
            compression_level: 3,
            max_row_group_size: 65_536,
        }
    }
}

/// Failure to validate or durably publish an archive batch.
#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error(transparent)]
    Cursor(#[from] CursorError),
    #[error(transparent)]
    Inventory(#[from] InventoryError),
    #[error("archive filesystem operation failed: {0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Parquet(#[from] ::parquet::errors::ParquetError),
    #[error("invalid archive configuration: {0}")]
    InvalidConfig(String),
    #[error("{component} must be a nonempty path component of at most {max_encoded_len} encoded bytes (got {value:?})")]
    InvalidComponent {
        component: &'static str,
        value: String,
        max_encoded_len: usize,
    },
    #[error("received timestamp {0}ms is outside the supported UTC range")]
    InvalidTimestamp(u64),
    #[error("existing deterministic part {path:?} is not the expected immutable part: {reason}")]
    ExistingPartInvalid { path: PathBuf, reason: String },
    #[error("archive batch is invalid: {0}")]
    InvalidBatch(String),
}

/// Maximum encoded length of a venue, dataset, or source component.
pub(crate) const MAX_COMPONENT_LEN: usize = 120;

/// Encode arbitrary UTF-8 as one traversal-safe, deterministic path component.
///
/// RFC 3986 unreserved ASCII bytes are preserved and every other byte is
/// uppercase percent encoded. In particular, `/`, `\\`, `%`, control bytes,
/// and non-ASCII UTF-8 bytes can never become filesystem separators or aliases.
pub(crate) fn encode_component(
    value: &str,
    component: &'static str,
) -> Result<String, ArchiveError> {
    if value.is_empty() {
        return Err(ArchiveError::InvalidComponent {
            component,
            value: value.to_owned(),
            max_encoded_len: MAX_COMPONENT_LEN,
        });
    }

    let mut encoded = String::with_capacity(value.len());
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &byte in value.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }

    if encoded.len() > MAX_COMPONENT_LEN {
        return Err(ArchiveError::InvalidComponent {
            component,
            value: value.to_owned(),
            max_encoded_len: MAX_COMPONENT_LEN,
        });
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::encode_component;

    #[test]
    fn component_encoding_cannot_create_a_path_separator() {
        assert_eq!(
            encode_component("../BTC/USD%", "source").unwrap(),
            "..%2FBTC%2FUSD%25"
        );
        assert_eq!(encode_component("déx", "venue").unwrap(), "d%C3%A9x");
    }
}
