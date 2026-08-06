use crate::{
    ArchiveBatch, ArchiveCursor, ArchiveError, ArchiveRow, CursorError, CursorStore, ParquetArchive,
};
use serde::Deserialize;
use serde_json::Value;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use thiserror::Error;

/// Default maximum complete OKX JSONL record size, including its newline.
pub const DEFAULT_MAX_LINE_SIZE: usize = 64 * 1024 * 1024;

const SOURCE: &str = "okx:journal";
const VENUE: &str = "okx";
const UNDATED_DAY: u32 = 0;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedEvent {
    kind: String,
    symbol: String,
    data: Value,
    received_at_ms: u64,
}

/// Failure to read, decode, or publish one bounded OKX journal batch.
#[derive(Debug, Error)]
pub enum OkxArchiveError {
    #[error("batch_size must be greater than zero")]
    ZeroBatchSize,
    #[error(transparent)]
    Cursor(#[from] CursorError),
    #[error("OKX archive cursor must use day 0, got {0:?}")]
    InvalidCursor(ArchiveCursor),
    #[error("OKX archive boundary must use day 0, got {0:?}")]
    InvalidBoundary(ArchiveCursor),
    #[error("OKX archive boundary {boundary:?} is behind durable cursor {cursor:?}")]
    BoundaryBehindCursor {
        boundary: ArchiveCursor,
        cursor: ArchiveCursor,
    },
    #[error("OKX archive cursor offset {offset} is beyond journal length {journal_len}")]
    CursorPastEnd { offset: u64, journal_len: u64 },
    #[error("OKX archive cursor offset {offset} is not immediately after a newline")]
    CursorNotAtRecordBoundary { offset: u64 },
    #[error(
        "OKX journal record beginning at offset {offset} exceeds the {max_bytes}-byte line limit"
    )]
    LineTooLong { offset: u64, max_bytes: usize },
    #[error("invalid complete OKX journal record beginning at offset {offset}: {source}")]
    Decode {
        offset: u64,
        #[source]
        source: serde_json::Error,
    },
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Archive(#[from] ArchiveError),
}

/// Snapshot the current byte boundary of one undated OKX journal.
pub fn snapshot_tail(journal_path: impl AsRef<Path>) -> Result<ArchiveCursor, OkxArchiveError> {
    let metadata = std::fs::metadata(journal_path)?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "OKX journal path is not a regular file",
        )
        .into());
    }
    Ok(ArchiveCursor {
        day: Some(UNDATED_DAY),
        offset: metadata.len(),
    })
}

/// Exact remaining bytes between a durable cursor and a snapshotted tail.
pub fn journal_byte_distance(
    cursor: ArchiveCursor,
    boundary: ArchiveCursor,
) -> Result<u64, OkxArchiveError> {
    if cursor.day != Some(UNDATED_DAY) {
        return Err(OkxArchiveError::InvalidCursor(cursor));
    }
    if boundary.day != Some(UNDATED_DAY) {
        return Err(OkxArchiveError::InvalidBoundary(boundary));
    }
    boundary
        .offset
        .checked_sub(cursor.offset)
        .ok_or(OkxArchiveError::BoundaryBehindCursor { boundary, cursor })
}

/// Archive at most `batch_size` complete records from an undated OKX JSONL journal.
///
/// An unterminated final record is left for a later call. The independent archive
/// cursor advances only after the corresponding Parquet batch is durably published.
pub fn archive_batch(
    journal_path: impl AsRef<Path>,
    archive: &ParquetArchive,
    cursor_store: &CursorStore,
    batch_size: usize,
) -> Result<usize, OkxArchiveError> {
    let journal_path = journal_path.as_ref();
    let boundary = snapshot_tail(journal_path)?;
    archive_batch_until(journal_path, archive, cursor_store, batch_size, boundary)
}

/// Archive at most `batch_size` complete records ending at or before `boundary`.
pub fn archive_batch_until(
    journal_path: impl AsRef<Path>,
    archive: &ParquetArchive,
    cursor_store: &CursorStore,
    batch_size: usize,
    boundary: ArchiveCursor,
) -> Result<usize, OkxArchiveError> {
    if batch_size == 0 {
        return Err(OkxArchiveError::ZeroBatchSize);
    }

    let start = cursor_store.load(ArchiveCursor {
        day: Some(UNDATED_DAY),
        offset: 0,
    })?;
    if start.day != Some(UNDATED_DAY) {
        return Err(OkxArchiveError::InvalidCursor(start));
    }
    if boundary.day != Some(UNDATED_DAY) {
        return Err(OkxArchiveError::InvalidBoundary(boundary));
    }
    if boundary.offset < start.offset {
        return Err(OkxArchiveError::BoundaryBehindCursor {
            boundary,
            cursor: start,
        });
    }

    let mut file = File::open(journal_path)?;
    let current_len = file.metadata()?.len();
    validate_cursor_boundary(&mut file, start.offset, current_len)?;
    let extent = current_len.min(boundary.offset);
    file.seek(SeekFrom::Start(start.offset))?;
    let mut reader = BufReader::new(file.take(extent - start.offset));
    let mut next_offset = start.offset;
    let mut rows = Vec::with_capacity(batch_size);

    while rows.len() < batch_size {
        let record_start = next_offset;
        let Some(line) = read_complete_line(&mut reader, record_start)? else {
            break;
        };
        next_offset = next_offset.checked_add(line.len() as u64).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "OKX journal offset overflow")
        })?;
        let event: PersistedEvent =
            serde_json::from_slice(&line).map_err(|source| OkxArchiveError::Decode {
                offset: record_start,
                source,
            })?;
        let payload_json =
            serde_json::to_string(&event.data).map_err(|source| OkxArchiveError::Decode {
                offset: record_start,
                source,
            })?;
        rows.push(ArchiveRow {
            event_id: format!("okx:journal-offset-{next_offset}"),
            venue: VENUE.to_owned(),
            dataset: event.kind,
            symbol: event.symbol,
            received_at_ms: event.received_at_ms,
            exchange_ts_ms: exchange_timestamp(&event.data),
            payload_json,
        });
    }

    if rows.is_empty() {
        return Ok(0);
    }

    let row_count = rows.len();
    archive.commit_batch(
        cursor_store,
        ArchiveBatch {
            source: SOURCE.to_owned(),
            start,
            end: ArchiveCursor {
                day: Some(UNDATED_DAY),
                offset: next_offset,
            },
            rows,
        },
    )?;
    Ok(row_count)
}

fn validate_cursor_boundary(
    file: &mut File,
    offset: u64,
    journal_len: u64,
) -> Result<(), OkxArchiveError> {
    if offset > journal_len {
        return Err(OkxArchiveError::CursorPastEnd {
            offset,
            journal_len,
        });
    }
    if offset == 0 {
        return Ok(());
    }

    file.seek(SeekFrom::Start(offset - 1))?;
    let mut preceding = [0_u8; 1];
    file.read_exact(&mut preceding)?;
    if preceding[0] != b'\n' {
        return Err(OkxArchiveError::CursorNotAtRecordBoundary { offset });
    }
    Ok(())
}

fn read_complete_line(
    reader: &mut impl BufRead,
    record_start: u64,
) -> Result<Option<Vec<u8>>, OkxArchiveError> {
    let mut line = Vec::new();
    let mut line_len = 0_usize;

    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            return if line_len > DEFAULT_MAX_LINE_SIZE {
                Err(OkxArchiveError::LineTooLong {
                    offset: record_start,
                    max_bytes: DEFAULT_MAX_LINE_SIZE,
                })
            } else {
                Ok(None)
            };
        }

        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let consumed = newline.map_or(buffer.len(), |index| index + 1);
        line_len = line_len
            .checked_add(consumed)
            .ok_or(OkxArchiveError::LineTooLong {
                offset: record_start,
                max_bytes: DEFAULT_MAX_LINE_SIZE,
            })?;

        if line_len <= DEFAULT_MAX_LINE_SIZE {
            line.extend_from_slice(&buffer[..consumed]);
        }
        reader.consume(consumed);

        if newline.is_some() {
            return if line_len > DEFAULT_MAX_LINE_SIZE {
                Err(OkxArchiveError::LineTooLong {
                    offset: record_start,
                    max_bytes: DEFAULT_MAX_LINE_SIZE,
                })
            } else {
                Ok(Some(line))
            };
        }
    }
}

fn exchange_timestamp(data: &Value) -> Option<u64> {
    match data {
        Value::Object(item) => child_timestamp(item),
        Value::Array(items) => {
            let mut items = items.iter();
            let timestamp = child_timestamp(items.next()?.as_object()?)?;
            items
                .all(|item| item.as_object().and_then(child_timestamp) == Some(timestamp))
                .then_some(timestamp)
        }
        _ => None,
    }
}

fn child_timestamp(item: &serde_json::Map<String, Value>) -> Option<u64> {
    item.get("ts")?.as_str()?.parse().ok()
}
