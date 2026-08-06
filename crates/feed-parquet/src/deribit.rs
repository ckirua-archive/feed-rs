use crate::{
    ArchiveBatch, ArchiveCursor, ArchiveError, ArchiveRow, CursorError, CursorStore, ParquetArchive,
};
use deribit_journal::{JournalCursor, JournalReplay, ReplayError};
use deribit_types::{FeedEvent, JournalRecord, JournalSource};
use std::io;
use std::path::Path;
use thiserror::Error;

const VENUE: &str = "deribit";
const FRAME_HEADER_LEN: u64 = 4;

/// Failure to replay or publish one bounded Deribit journal batch.
#[derive(Debug, Error)]
pub enum DeribitArchiveError {
    #[error("batch_size must be greater than zero")]
    InvalidBatchSize,
    #[error("Deribit archive boundary must identify a dated journal position, got {0:?}")]
    InvalidBoundary(ArchiveCursor),
    #[error("Deribit archive boundary {boundary:?} is behind durable cursor {cursor:?}")]
    BoundaryBehindCursor {
        boundary: ArchiveCursor,
        cursor: ArchiveCursor,
    },
    #[error(transparent)]
    Cursor(#[from] CursorError),
    #[error(transparent)]
    Replay(#[from] ReplayError),
    #[error("Deribit journal I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("could not decode Deribit journal record: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
    #[error(
        "Deribit journal record source {actual:?} does not match requested source {expected:?}"
    )]
    SourceMismatch {
        expected: JournalSource,
        actual: JournalSource,
    },
    #[error(
        "Deribit journal cursor overflow at day {day}, offset {offset}, payload length {payload_len}"
    )]
    CursorOverflow {
        day: u32,
        offset: u64,
        payload_len: usize,
    },
    #[error("could not serialize Deribit event payload as JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Archive(#[from] ArchiveError),
}

/// Exact physical journal bytes between two dated replay cursors.
pub fn journal_byte_distance(
    journal_root: impl AsRef<Path>,
    stream: JournalSource,
    cursor: ArchiveCursor,
    boundary: ArchiveCursor,
) -> Result<u64, DeribitArchiveError> {
    dated_journal_byte_distance(journal_root.as_ref(), stream.file_name(), cursor, boundary)
}

/// Snapshot the current replay boundary for one Deribit journal stream.
pub fn snapshot_tail(
    journal_root: impl AsRef<Path>,
    stream: JournalSource,
) -> Result<ArchiveCursor, DeribitArchiveError> {
    let tail = JournalReplay::open(journal_root, stream).tail_cursor()?;
    Ok(ArchiveCursor {
        day: Some(tail.day),
        offset: tail.offset,
    })
}

fn dated_journal_byte_distance(
    journal_root: &Path,
    file_name: &str,
    cursor: ArchiveCursor,
    boundary: ArchiveCursor,
) -> Result<u64, DeribitArchiveError> {
    let end_day = boundary
        .day
        .ok_or(DeribitArchiveError::InvalidBoundary(boundary))?;
    let start_day = cursor.day.unwrap_or(0);
    if (start_day, cursor.offset) > (end_day, boundary.offset) {
        return Err(DeribitArchiveError::BoundaryBehindCursor { boundary, cursor });
    }

    let mut total = 0_u64;
    let entries = match std::fs::read_dir(journal_root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(day) = name.to_str().and_then(parse_journal_day) else {
            continue;
        };
        if day < start_day || day > end_day {
            continue;
        }
        let path = entry.path().join(file_name);
        let metadata = match std::fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => metadata,
            Ok(_) => continue,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let extent = if day == end_day {
            boundary.offset
        } else {
            metadata.len()
        };
        let contribution = if day == start_day {
            extent
                .checked_sub(cursor.offset)
                .ok_or(DeribitArchiveError::BoundaryBehindCursor { boundary, cursor })?
        } else {
            extent
        };
        total = total.checked_add(contribution).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Deribit journal byte distance overflow",
            )
        })?;
    }
    Ok(total)
}

fn parse_journal_day(value: &str) -> Option<u32> {
    if value.len() != 10 || value.as_bytes()[4] != b'-' || value.as_bytes()[7] != b'-' {
        return None;
    }
    if !value
        .bytes()
        .enumerate()
        .filter(|(index, _)| *index != 4 && *index != 7)
        .all(|(_, byte)| byte.is_ascii_digit())
    {
        return None;
    }
    let year = value[0..4].parse::<i64>().ok()?;
    let month = value[5..7].parse::<i64>().ok()?;
    let day = value[8..10].parse::<i64>().ok()?;
    if month == 0 || month > 12 || day == 0 || day > 31 {
        return None;
    }
    let year = year - i64::from(month <= 2);
    let era = if year >= 0 {
        year / 400
    } else {
        (year - 399) / 400
    };
    let year_of_era = year - era * 400;
    let month_prime = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    u32::try_from(era * 146_097 + day_of_era - 719_468).ok()
}

/// Replay and durably archive at most `batch_size` complete frames from one
/// Deribit journal stream up to a fixed boundary.
pub fn archive_batch_until(
    journal_root: impl AsRef<Path>,
    stream: JournalSource,
    archive: &ParquetArchive,
    cursor_store: &CursorStore,
    batch_size: usize,
    boundary: ArchiveCursor,
) -> Result<usize, DeribitArchiveError> {
    if batch_size == 0 {
        return Err(DeribitArchiveError::InvalidBatchSize);
    }
    if boundary.day.is_none() {
        return Err(DeribitArchiveError::InvalidBoundary(boundary));
    }

    let start = cursor_store.load(ArchiveCursor::default())?;
    if (start.day, start.offset) > (boundary.day, boundary.offset) {
        return Err(DeribitArchiveError::BoundaryBehindCursor {
            boundary,
            cursor: start,
        });
    }
    let mut replay_cursor = match start.day {
        Some(day) => JournalCursor {
            stream,
            day,
            offset: start.offset,
        },
        None => JournalCursor::start(stream),
    };
    let replay = JournalReplay::open(journal_root, stream);
    let mut frames = Vec::with_capacity(batch_size);
    let mut end = start;
    while frames.len() < batch_size {
        let read_cursor = ArchiveCursor {
            day: Some(replay_cursor.day),
            offset: replay_cursor.offset,
        };
        if (read_cursor.day, read_cursor.offset) >= (boundary.day, boundary.offset) {
            break;
        }
        let mut next = replay.next_batch(replay_cursor, 1)?;
        let Some(frame) = next.pop() else {
            break;
        };
        let payload_len = u64::try_from(frame.payload.len()).map_err(|_| {
            DeribitArchiveError::CursorOverflow {
                day: frame.cursor.day,
                offset: frame.cursor.offset,
                payload_len: frame.payload.len(),
            }
        })?;
        let next_offset = frame
            .cursor
            .offset
            .checked_add(FRAME_HEADER_LEN)
            .and_then(|offset| offset.checked_add(payload_len))
            .ok_or(DeribitArchiveError::CursorOverflow {
                day: frame.cursor.day,
                offset: frame.cursor.offset,
                payload_len: frame.payload.len(),
            })?;
        let frame_end = ArchiveCursor {
            day: Some(frame.cursor.day),
            offset: next_offset,
        };
        if (frame_end.day, frame_end.offset) > (boundary.day, boundary.offset) {
            break;
        }
        replay_cursor = JournalCursor {
            stream,
            day: frame.cursor.day,
            offset: next_offset,
        };
        end = frame_end;
        frames.push(frame);
    }
    if frames.is_empty() {
        return Ok(0);
    }

    let stream_name = stream.stream_name();
    let dataset = stream_name.strip_prefix("feed-").unwrap_or(stream_name);
    let row_count = frames.len();
    let mut rows = Vec::with_capacity(row_count);
    for frame in frames {
        let record: JournalRecord<FeedEvent> = rmp_serde::from_slice(&frame.payload)?;
        let payload_source = JournalSource::for_event(&record.payload);
        if record.source != stream || payload_source != stream {
            return Err(DeribitArchiveError::SourceMismatch {
                expected: stream,
                actual: if record.source != stream {
                    record.source
                } else {
                    payload_source
                },
            });
        }

        rows.push(ArchiveRow {
            event_id: format!("deribit:{}", frame.event_id),
            venue: VENUE.to_owned(),
            dataset: dataset.to_owned(),
            symbol: record
                .market
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            received_at_ms: record.received_at_ms,
            exchange_ts_ms: record.exchange_ts_ms,
            payload_json: serde_json::to_string(&record.payload)?,
        });
    }

    archive.commit_batch(
        cursor_store,
        ArchiveBatch {
            source: format!("deribit:{stream_name}"),
            start,
            end,
            rows,
        },
    )?;
    Ok(row_count)
}

/// Snapshot the current tail and archive one bounded Deribit journal batch.
pub fn archive_batch(
    journal_root: impl AsRef<Path>,
    stream: JournalSource,
    archive: &ParquetArchive,
    cursor_store: &CursorStore,
    batch_size: usize,
) -> Result<usize, DeribitArchiveError> {
    let journal_root = journal_root.as_ref();
    let boundary = snapshot_tail(journal_root, stream)?;
    archive_batch_until(
        journal_root,
        stream,
        archive,
        cursor_store,
        batch_size,
        boundary,
    )
}
