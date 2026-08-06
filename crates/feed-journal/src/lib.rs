#![forbid(unsafe_code)]

mod queue;
mod writer;

use serde::{de::DeserializeOwned, Serialize};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use thiserror::Error;

use std::fs::File;

pub use queue::{JournalFrame, JournalQueue, QueuePushOutcome, QueueStats};
pub use writer::{JournalConfig, JournalError, JournalStats, JournalWriter};

pub const DEFAULT_MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// Stable on-disk stream identity for multi-stream journals.
///
/// Venues supply their own stream enum (often aligned with `JournalSource`) and
/// implement this trait. `feed-journal` stays free of venue codecs.
pub trait JournalStream:
    Copy
    + Eq
    + std::fmt::Debug
    + std::hash::Hash
    + Ord
    + Send
    + Sync
    + serde::Serialize
    + for<'de> serde::Deserialize<'de>
    + 'static
{
    fn file_name(self) -> &'static str;
    fn stream_name(self) -> &'static str;
}

/// A position in one append-only stream. The offset points at the four-byte
/// frame header, and therefore remains stable across replay and restarts.
#[derive(
    Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, serde::Deserialize,
)]
#[serde(bound = "")]
pub struct JournalCursor<S: JournalStream> {
    pub stream: S,
    pub day: u32,
    pub offset: u64,
}

impl<S: JournalStream> JournalCursor<S> {
    pub const fn start(stream: S) -> Self {
        Self {
            stream,
            day: 0,
            offset: 0,
        }
    }

    pub fn event_id(self) -> String {
        format!(
            "{}:{:08}:{:016x}",
            self.stream.stream_name(),
            self.day,
            self.offset
        )
    }
}

/// One bounded replay result. `cursor` identifies the frame itself; callers
/// acknowledge the next cursor only after their sink has durably accepted it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalReplayFrame<S: JournalStream> {
    pub cursor: JournalCursor<S>,
    pub event_id: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Error)]
pub enum ReplayError<S: JournalStream> {
    #[error("journal replay I/O error: {0}")]
    Io(#[source] io::Error),
    #[error("journal replay frame error: {0}")]
    Frame(#[source] FrameReadError),
    #[error("cursor belongs to {cursor:?}, replay requested {stream:?}")]
    CursorStream { cursor: S, stream: S },
}

impl<S: JournalStream> From<io::Error> for ReplayError<S> {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl<S: JournalStream> From<FrameReadError> for ReplayError<S> {
    fn from(error: FrameReadError) -> Self {
        Self::Frame(error)
    }
}

/// Deterministic, bounded scanner over the existing daily stream files.
pub struct JournalReplay<S: JournalStream> {
    root: PathBuf,
    stream: S,
    maximum: usize,
}

impl<S: JournalStream> JournalReplay<S> {
    pub fn open(root: impl AsRef<Path>, stream: S) -> Self {
        Self {
            root: root.as_ref().to_path_buf(),
            stream,
            maximum: DEFAULT_MAX_FRAME_LEN,
        }
    }

    pub fn with_max_frame_len(mut self, maximum: usize) -> Self {
        self.maximum = maximum.min(u32::MAX as usize);
        self
    }

    pub fn stream(&self) -> S {
        self.stream
    }
    /// Captures the physical end of the latest discovered segment for this
    /// stream. The length includes an incomplete final frame, if present.
    pub fn tail_cursor(&self) -> Result<JournalCursor<S>, ReplayError<S>> {
        let Some(day) = self.days()?.into_iter().max() else {
            return Ok(JournalCursor::start(self.stream));
        };
        let path = self
            .root
            .join(format_day(day))
            .join(self.stream.file_name());
        let offset = std::fs::metadata(path)?.len();
        Ok(JournalCursor {
            stream: self.stream,
            day,
            offset,
        })
    }

    /// Returns at most `limit` complete frames. A torn final frame stops the
    /// entire scan; it is never acknowledged or returned, and later segments
    /// are not inspected.
    pub fn next_batch(
        &self,
        cursor: JournalCursor<S>,
        limit: usize,
    ) -> Result<Vec<JournalReplayFrame<S>>, ReplayError<S>> {
        if cursor.stream != self.stream {
            return Err(ReplayError::CursorStream {
                cursor: cursor.stream,
                stream: self.stream,
            });
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut days = self.days()?;
        days.sort_unstable();
        let mut output = Vec::with_capacity(limit);
        'days: for day in days {
            if day < cursor.day {
                continue;
            }
            let path = self
                .root
                .join(format_day(day))
                .join(self.stream.file_name());
            let mut file = File::open(path)?;
            let start = if day == cursor.day { cursor.offset } else { 0 };
            file.seek(SeekFrom::Start(start))?;
            let mut reader = FrameReader::with_offset(file, start).with_maximum(self.maximum);
            while output.len() < limit {
                match reader.next_frame_with_offset()? {
                    Some((offset, payload)) => {
                        let frame_cursor = JournalCursor {
                            stream: self.stream,
                            day,
                            offset,
                        };
                        output.push(JournalReplayFrame {
                            event_id: frame_cursor.event_id(),
                            cursor: frame_cursor,
                            payload,
                        });
                    }
                    None if reader.stopped_on_incomplete_frame() => break 'days,
                    None => break,
                }
            }
            if output.len() == limit {
                break;
            }
        }
        Ok(output)
    }

    fn days(&self) -> Result<Vec<u32>, ReplayError<S>> {
        let mut days = Vec::new();
        let entries = match std::fs::read_dir(&self.root) {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(days),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(day) = parse_day(name) {
                let path = entry.path().join(self.stream.file_name());
                if path.is_file() {
                    days.push(day);
                }
            }
        }
        Ok(days)
    }
}
#[derive(Debug, Error)]
pub enum EnqueueError {
    #[error("journal record serialization failed: {0}")]
    Serialize(#[source] rmp_serde::encode::Error),
    #[error("journal frame payload is {length} bytes, maximum is {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
    #[error("journal writer is shut down")]
    Closed,
}

/// Encodes one named MessagePack payload and validates its frame size.
pub fn encode_named<T: Serialize>(value: &T, maximum: usize) -> Result<Vec<u8>, EnqueueError> {
    let payload = rmp_serde::to_vec_named(value).map_err(EnqueueError::Serialize)?;
    if payload.is_empty() || payload.len() > maximum || payload.len() > u32::MAX as usize {
        return Err(EnqueueError::FrameTooLarge {
            length: payload.len(),
            maximum: maximum.min(u32::MAX as usize),
        });
    }
    Ok(payload)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FrameReaderStop {
    CleanEof,
    IncompleteHeader,
    IncompletePayload,
}

/// Reads length-prefixed named MessagePack frames from a stream.
/// A truncated final header or payload is treated as a normal end of log.
pub struct FrameReader<R> {
    reader: R,
    maximum: usize,
    position: u64,
    stop: Option<FrameReaderStop>,
}

impl<R> FrameReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            maximum: DEFAULT_MAX_FRAME_LEN,
            position: 0,
            stop: None,
        }
    }
    pub fn with_max_frame_len(reader: R, maximum: usize) -> Self {
        Self {
            reader,
            maximum: maximum.min(u32::MAX as usize),
            position: 0,
            stop: None,
        }
    }
    fn with_offset(reader: R, offset: u64) -> Self {
        Self {
            reader,
            maximum: DEFAULT_MAX_FRAME_LEN,
            position: offset,
            stop: None,
        }
    }
    fn with_maximum(mut self, maximum: usize) -> Self {
        self.maximum = maximum.min(u32::MAX as usize);
        self
    }
    fn stopped_on_incomplete_frame(&self) -> bool {
        matches!(
            self.stop,
            Some(FrameReaderStop::IncompleteHeader | FrameReaderStop::IncompletePayload)
        )
    }
    pub fn into_inner(self) -> R {
        self.reader
    }
}

impl<R: Read> FrameReader<R> {
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameReadError> {
        Ok(self.next_frame_with_offset()?.map(|(_, payload)| payload))
    }

    pub fn next_frame_with_offset(&mut self) -> Result<Option<(u64, Vec<u8>)>, FrameReadError> {
        self.stop = None;
        let frame_offset = self.position;
        let mut header = [0u8; 4];
        let mut read_header = 0;
        while read_header < header.len() {
            match self.reader.read(&mut header[read_header..]) {
                Ok(0) => {
                    self.stop = Some(if read_header == 0 {
                        FrameReaderStop::CleanEof
                    } else {
                        FrameReaderStop::IncompleteHeader
                    });
                    return Ok(None);
                }
                Ok(count) => {
                    read_header += count;
                    self.position = self.position.saturating_add(count as u64);
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(FrameReadError::Io(error)),
            }
        }
        let length = u32::from_be_bytes(header) as usize;
        if length == 0 || length > self.maximum || length > u32::MAX as usize {
            return Err(FrameReadError::InvalidLength {
                length,
                maximum: self.maximum,
            });
        }
        let mut payload = vec![0u8; length];
        let mut offset = 0;
        while offset < length {
            match self.reader.read(&mut payload[offset..]) {
                Ok(0) => {
                    self.stop = Some(FrameReaderStop::IncompletePayload);
                    return Ok(None);
                }
                Ok(count) => {
                    offset += count;
                    self.position = self.position.saturating_add(count as u64);
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(FrameReadError::Io(error)),
            }
        }
        Ok(Some((frame_offset, payload)))
    }

    pub fn frames(mut self) -> Result<Vec<Vec<u8>>, FrameReadError> {
        let mut frames = Vec::new();
        while let Some(frame) = self.next_frame()? {
            frames.push(frame);
        }
        Ok(frames)
    }

    pub fn records<T: DeserializeOwned>(mut self) -> Result<Vec<T>, FrameReadError> {
        let mut records = Vec::new();
        while let Some(frame) = self.next_frame()? {
            records.push(rmp_serde::from_slice(&frame).map_err(FrameReadError::Decode)?);
        }
        Ok(records)
    }
}

#[derive(Debug, Error)]
pub enum FrameReadError {
    #[error("journal frame I/O error: {0}")]
    Io(#[source] io::Error),
    #[error("impossible journal frame length {length} (maximum {maximum})")]
    InvalidLength { length: usize, maximum: usize },
    #[error("invalid MessagePack journal frame: {0}")]
    Decode(#[source] rmp_serde::decode::Error),
}

pub fn read_frames<R: Read>(reader: R) -> Result<Vec<Vec<u8>>, FrameReadError> {
    FrameReader::new(reader).frames()
}
pub fn read_records<R: Read, T: DeserializeOwned>(reader: R) -> Result<Vec<T>, FrameReadError> {
    FrameReader::new(reader).records()
}
pub fn read_frames_from_bytes(bytes: &[u8]) -> Result<Vec<Vec<u8>>, FrameReadError> {
    read_frames(bytes)
}
pub fn read_records_from_path<T: DeserializeOwned>(
    path: impl AsRef<Path>,
) -> Result<Vec<T>, FrameReadError> {
    let file = std::fs::File::open(path).map_err(FrameReadError::Io)?;
    read_records(file)
}

fn parse_day(value: &str) -> Option<u32> {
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
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y / 400 } else { (y - 399) / 400 };
    let yoe = y - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    u32::try_from(era * 146097 + doe - 719468).ok()
}

fn format_day(day: u32) -> String {
    let z = day as i64 + 719_468;
    let era = if z >= 0 {
        z / 146_097
    } else {
        (z - 146_096) / 146_097
    };
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    format!("{year:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
    enum TestStream {
        Trades,
    }

    impl JournalStream for TestStream {
        fn file_name(self) -> &'static str {
            "trades.msgpack"
        }
        fn stream_name(self) -> &'static str {
            "trades"
        }
    }

    fn temp_dir(label: &str) -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "feed-journal-replay-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).expect("create isolated replay test directory");
        path
    }

    fn frame(payload: &[u8]) -> Vec<u8> {
        let mut bytes = (payload.len() as u32).to_be_bytes().to_vec();
        bytes.extend_from_slice(payload);
        bytes
    }

    fn write_segment(root: &Path, date: &str, bytes: &[u8]) {
        let directory = root.join(date);
        std::fs::create_dir(&directory).expect("create journal day");
        std::fs::write(directory.join(TestStream::Trades.file_name()), bytes)
            .expect("write journal segment");
    }

    #[test]
    fn replay_stops_before_later_day_after_incomplete_segment() {
        for (label, torn) in [
            ("header", vec![0, 0]),
            ("payload", {
                let mut bytes = 5u32.to_be_bytes().to_vec();
                bytes.extend_from_slice(b"xy");
                bytes
            }),
        ] {
            let root = temp_dir(label);
            let mut first_day = frame(b"first");
            first_day.extend_from_slice(&torn);
            write_segment(&root, "2024-01-01", &first_day);
            write_segment(&root, "2024-01-02", &frame(b"later"));

            let replay = JournalReplay::open(&root, TestStream::Trades);
            let frames = replay
                .next_batch(JournalCursor::start(TestStream::Trades), 10)
                .expect("replay torn journal");
            assert_eq!(
                frames
                    .iter()
                    .map(|frame| frame.payload.as_slice())
                    .collect::<Vec<_>>(),
                vec![b"first".as_slice()]
            );

            std::fs::remove_dir_all(root).expect("remove replay test directory");
        }
    }

    #[test]
    fn replay_scans_all_clean_days() {
        let root = temp_dir("clean-days");
        write_segment(&root, "2024-01-01", &frame(b"first"));
        write_segment(&root, "2024-01-02", &frame(b"second"));

        let replay = JournalReplay::open(&root, TestStream::Trades);
        let frames = replay
            .next_batch(JournalCursor::start(TestStream::Trades), 10)
            .expect("replay complete journal");
        assert_eq!(
            frames
                .iter()
                .map(|frame| frame.payload.as_slice())
                .collect::<Vec<_>>(),
            vec![b"first".as_slice(), b"second".as_slice()]
        );

        std::fs::remove_dir_all(root).expect("remove replay test directory");
    }

    #[test]
    fn tail_cursor_uses_latest_segment_metadata_length() {
        let root = temp_dir("tail-cursor");
        let replay = JournalReplay::open(&root, TestStream::Trades);
        assert_eq!(
            replay.tail_cursor().expect("empty journal tail"),
            JournalCursor::start(TestStream::Trades)
        );

        write_segment(&root, "2024-01-01", &frame(b"longer-earlier-segment"));
        let mut latest = frame(b"complete");
        latest.extend_from_slice(&[0, 0]);
        write_segment(&root, "2024-01-02", &latest);

        assert_eq!(
            replay.tail_cursor().expect("journal tail"),
            JournalCursor {
                stream: TestStream::Trades,
                day: parse_day("2024-01-02").expect("valid day"),
                offset: latest.len() as u64,
            }
        );

        std::fs::remove_dir_all(root).expect("remove replay test directory");
    }
}
