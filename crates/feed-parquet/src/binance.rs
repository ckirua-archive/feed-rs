use crate::{
    ArchiveBatch, ArchiveCursor, ArchiveError, ArchiveRow, CursorError, CursorStore, ParquetArchive,
};
use binance_types::journal::{FrameReadError, FrameReader, JournalRecord, DEFAULT_MAX_FRAME_LEN};
use binance_types::FeedEvent;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use thiserror::Error;

const SOURCE: &str = "binance:journal";
const VENUE: &str = "binance";
const HEADER_LEN: u64 = 4;

/// Failure to consume or publish a bounded Binance journal batch.
#[derive(Debug, Error)]
pub enum BinanceArchiveError {
    #[error("batch_size must be greater than zero")]
    InvalidBatchSize,
    #[error(transparent)]
    Cursor(#[from] CursorError),
    #[error("Binance archive cursor must use day 0, got {0:?}")]
    InvalidCursor(ArchiveCursor),
    #[error("Binance archive boundary must use day 0, got {0:?}")]
    InvalidBoundary(ArchiveCursor),
    #[error("Binance archive boundary {boundary:?} is behind durable cursor {cursor:?}")]
    BoundaryBehindCursor {
        boundary: ArchiveCursor,
        cursor: ArchiveCursor,
    },
    #[error("Binance archive cursor offset {offset} is beyond journal length {length}")]
    CursorBeyondJournal { offset: u64, length: u64 },
    #[error("Binance journal I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Frame(#[from] FrameReadError),
    #[error("Binance journal record decoding failed: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
    #[error("Binance legacy event at journal offset {offset} has non-finite {field}")]
    NonFiniteLegacyFloat { offset: u64, field: &'static str },
    #[error("Binance event JSON serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    #[error("Binance journal offset overflow")]
    OffsetOverflow,
}

/// Snapshot the current byte boundary of one undated Binance journal.
pub fn snapshot_tail(journal_path: impl AsRef<Path>) -> Result<ArchiveCursor, BinanceArchiveError> {
    let metadata = std::fs::metadata(journal_path)?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Binance journal path is not a regular file",
        )
        .into());
    }
    Ok(ArchiveCursor {
        day: Some(0),
        offset: metadata.len(),
    })
}

/// Exact remaining bytes between a durable cursor and a snapshotted tail.
pub fn journal_byte_distance(
    cursor: ArchiveCursor,
    boundary: ArchiveCursor,
) -> Result<u64, BinanceArchiveError> {
    if cursor.day != Some(0) {
        return Err(BinanceArchiveError::InvalidCursor(cursor));
    }
    if boundary.day != Some(0) {
        return Err(BinanceArchiveError::InvalidBoundary(boundary));
    }
    boundary
        .offset
        .checked_sub(cursor.offset)
        .ok_or(BinanceArchiveError::BoundaryBehindCursor { boundary, cursor })
}

/// Archive at most `batch_size` complete records from one undated Binance journal.
///
/// The file length is snapshotted before reading, so concurrently appended bytes
/// are deferred to a later call. A truncated final header or payload is likewise
/// deferred without advancing the durable cursor.
pub fn archive_batch(
    journal_path: impl AsRef<Path>,
    archive: &ParquetArchive,
    cursor_store: &CursorStore,
    batch_size: usize,
) -> Result<usize, BinanceArchiveError> {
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
) -> Result<usize, BinanceArchiveError> {
    if batch_size == 0 {
        return Err(BinanceArchiveError::InvalidBatchSize);
    }

    let default = ArchiveCursor {
        day: Some(0),
        offset: 0,
    };
    let start = cursor_store.load(default)?;
    if start.day != Some(0) {
        return Err(BinanceArchiveError::InvalidCursor(start));
    }
    if boundary.day != Some(0) {
        return Err(BinanceArchiveError::InvalidBoundary(boundary));
    }
    if boundary.offset < start.offset {
        return Err(BinanceArchiveError::BoundaryBehindCursor {
            boundary,
            cursor: start,
        });
    }

    let mut file = File::open(journal_path)?;
    let current_len = file.metadata()?.len();
    let extent = current_len.min(boundary.offset);
    if start.offset > extent {
        return Err(BinanceArchiveError::CursorBeyondJournal {
            offset: start.offset,
            length: current_len,
        });
    }
    file.seek(SeekFrom::Start(start.offset))?;

    let mut reader = FrameReader::with_max_frame_len(
        file.take(extent - start.offset),
        DEFAULT_MAX_FRAME_LEN,
    );
    let mut rows = Vec::with_capacity(batch_size);
    let mut next_offset = start.offset;

    while rows.len() < batch_size {
        let frame_start = next_offset;
        let payload = match reader.next_frame() {
            Ok(Some(payload)) => payload,
            Ok(None) | Err(FrameReadError::Truncated { .. }) => break,
            Err(error) => return Err(error.into()),
        };
        let record: JournalRecord = rmp_serde::from_slice(&payload)?;
        next_offset = next_offset
            .checked_add(HEADER_LEN)
            .and_then(|offset| offset.checked_add(payload.len() as u64))
            .ok_or(BinanceArchiveError::OffsetOverflow)?;
        rows.push(project_record(frame_start, record)?);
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
                day: Some(0),
                offset: next_offset,
            },
            rows,
        },
    )?;
    Ok(row_count)
}

fn project_record(
    frame_start: u64,
    record: JournalRecord,
) -> Result<ArchiveRow, BinanceArchiveError> {
    validate_legacy_floats(frame_start, &record.event)?;
    let (dataset, exchange_ts_ms) = match &record.event {
        FeedEvent::Trade { timestamp_ms, .. } => ("trade", Some(*timestamp_ms)),
        FeedEvent::Book { timestamp_ms, .. } => ("book", Some(*timestamp_ms)),
        FeedEvent::SymbolsSnapshot { .. } => ("symbols_snapshot", None),
        FeedEvent::SymbolsDiff { .. } => ("symbols_diff", None),
        FeedEvent::Trades(update) => ("trades", update.exchange_ts_ms),
        FeedEvent::BookUpdate(update) => ("book_update", update.exchange_ts_ms),
        FeedEvent::WsStatus(_) => ("ws_status", None),
        FeedEvent::Heartbeat(heartbeat) => ("heartbeat", heartbeat.exchange_ts_ms),
    };

    Ok(ArchiveRow {
        event_id: format!("binance:journal-offset-{frame_start}"),
        venue: VENUE.to_owned(),
        dataset: dataset.to_owned(),
        symbol: record.event.symbol().to_owned(),
        received_at_ms: record.event.timestamp_ms(),
        exchange_ts_ms,
        payload_json: serde_json::to_string(&record.event)?,
    })
}

fn validate_legacy_floats(offset: u64, event: &FeedEvent) -> Result<(), BinanceArchiveError> {
    let non_finite_field = match event {
        FeedEvent::Trade {
            price, quantity, ..
        } => {
            if !price.is_finite() {
                Some("trade price")
            } else if !quantity.is_finite() {
                Some("trade quantity")
            } else {
                None
            }
        }
        FeedEvent::Book { bids, asks, .. } => bids
            .iter()
            .find_map(|(price, quantity)| {
                (!price.is_finite())
                    .then_some("book bid price")
                    .or_else(|| (!quantity.is_finite()).then_some("book bid quantity"))
            })
            .or_else(|| {
                asks.iter().find_map(|(price, quantity)| {
                    (!price.is_finite())
                        .then_some("book ask price")
                        .or_else(|| (!quantity.is_finite()).then_some("book ask quantity"))
                })
            }),
        _ => None,
    };

    if let Some(field) = non_finite_field {
        return Err(BinanceArchiveError::NonFiniteLegacyFloat { offset, field });
    }
    Ok(())
}
