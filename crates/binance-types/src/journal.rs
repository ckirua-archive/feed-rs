//! Framed MessagePack journal codec for normalized Binance feed events.
//!
//! Each record is one four-byte big-endian length-prefixed frame containing a
//! named-MessagePack [`JournalRecord`]. This mirrors the journal codec used by
//! the other venues so downstream tooling shares one on-disk framing convention.

use crate::FeedEvent;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::io::{self, ErrorKind, Read};
use std::path::Path;
use thiserror::Error;
use tokio::io::AsyncWriteExt;

pub const DEFAULT_MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum JournalSource {
    #[default]
    Futures,
    Spot,
    System,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalRecord {
    pub sequence: u64,
    pub event: FeedEvent,
    #[serde(default)]
    pub source: JournalSource,
}

impl JournalRecord {
    pub fn new(sequence: u64, event: FeedEvent) -> Self {
        Self { sequence, event, source: JournalSource::default() }
    }
    pub fn with_source(sequence: u64, source: JournalSource, event: FeedEvent) -> Self {
        Self { sequence, event, source }
    }
}

#[derive(Debug, Error)]
pub enum JournalError {
    #[error("journal MessagePack encoding failed: {0}")]
    Encode(#[from] rmp_serde::encode::Error),
    #[error("journal MessagePack decoding failed: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
    #[error("journal I/O error: {0}")]
    Io(#[source] io::Error),
    #[error("journal frame payload is {length} bytes, maximum is {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
}

impl From<io::Error> for JournalError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub fn encode_payload(record: &JournalRecord) -> Result<Vec<u8>, JournalError> {
    Ok(rmp_serde::to_vec_named(record)?)
}

/// Encodes one record as a four-byte big-endian length-prefixed frame.
pub fn encode_record(record: &JournalRecord) -> Result<Vec<u8>, JournalError> {
    encode_frame(record, DEFAULT_MAX_FRAME_LEN)
}

pub fn encode_frame(record: &JournalRecord, maximum: usize) -> Result<Vec<u8>, JournalError> {
    let payload = encode_payload(record)?;
    let maximum = maximum.min(u32::MAX as usize);
    if payload.is_empty() || payload.len() > maximum {
        return Err(JournalError::FrameTooLarge {
            length: payload.len(),
            maximum,
        });
    }
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

pub fn decode_payload(bytes: &[u8]) -> Result<JournalRecord, JournalError> {
    Ok(rmp_serde::from_slice(bytes)?)
}

pub fn decode_record(bytes: &[u8]) -> Result<JournalRecord, JournalError> {
    let payload = decode_frame(bytes, DEFAULT_MAX_FRAME_LEN).map_err(|error| match error {
        FrameReadError::Decode(error) => JournalError::Decode(error),
        FrameReadError::InvalidLength { length, maximum } => {
            JournalError::FrameTooLarge { length, maximum }
        }
        FrameReadError::Truncated { .. } | FrameReadError::TrailingBytes { .. } => {
            JournalError::Io(io::Error::new(ErrorKind::UnexpectedEof, "invalid journal frame"))
        }
        FrameReadError::Io(error) => JournalError::Io(error),
    })?;
    decode_payload(&payload)
}

fn decode_frame(bytes: &[u8], maximum: usize) -> Result<Vec<u8>, FrameReadError> {
    if bytes.len() < 4 {
        return Err(FrameReadError::Truncated {
            expected: 4,
            actual: bytes.len(),
        });
    }
    let length = u32::from_be_bytes(bytes[..4].try_into().expect("length checked")) as usize;
    let maximum = maximum.min(u32::MAX as usize);
    if length == 0 || length > maximum {
        return Err(FrameReadError::InvalidLength { length, maximum });
    }
    let expected = 4 + length;
    if bytes.len() < expected {
        return Err(FrameReadError::Truncated {
            expected,
            actual: bytes.len(),
        });
    }
    if bytes.len() != expected {
        return Err(FrameReadError::TrailingBytes {
            expected,
            actual: bytes.len(),
        });
    }
    Ok(bytes[4..expected].to_vec())
}

#[derive(Debug, Error)]
pub enum FrameReadError {
    #[error("journal frame I/O error: {0}")]
    Io(#[source] io::Error),
    #[error("impossible journal frame length {length} (maximum {maximum})")]
    InvalidLength { length: usize, maximum: usize },
    #[error("truncated journal frame: expected {expected} bytes, got {actual}")]
    Truncated { expected: usize, actual: usize },
    #[error("trailing bytes after journal frame: expected {expected}, got {actual}")]
    TrailingBytes { expected: usize, actual: usize },
    #[error("invalid MessagePack journal frame: {0}")]
    Decode(#[source] rmp_serde::decode::Error),
}

pub struct FrameReader<R> {
    reader: R,
    maximum: usize,
    position: u64,
}

impl<R> FrameReader<R> {
    pub fn new(reader: R) -> Self {
        Self::with_max_frame_len(reader, DEFAULT_MAX_FRAME_LEN)
    }

    pub fn with_max_frame_len(reader: R, maximum: usize) -> Self {
        Self {
            reader,
            maximum: maximum.clamp(1, u32::MAX as usize),
            position: 0,
        }
    }

    pub fn into_inner(self) -> R {
        self.reader
    }
}

impl<R: Read> FrameReader<R> {
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameReadError> {
        let mut header = [0; 4];
        let mut count = 0;
        loop {
            match self.reader.read(&mut header[count..]) {
                Ok(0) if count == 0 => return Ok(None),
                Ok(0) => {
                    return Err(FrameReadError::Truncated {
                        expected: 4,
                        actual: count,
                    })
                }
                Ok(n) => {
                    count += n;
                    self.position += n as u64;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(FrameReadError::Io(error)),
            }
            if count == 4 {
                break;
            }
        }
        let length = u32::from_be_bytes(header) as usize;
        if length == 0 || length > self.maximum {
            return Err(FrameReadError::InvalidLength {
                length,
                maximum: self.maximum,
            });
        }
        let mut payload = vec![0; length];
        let mut offset = 0;
        while offset < length {
            match self.reader.read(&mut payload[offset..]) {
                Ok(0) => {
                    return Err(FrameReadError::Truncated {
                        expected: length,
                        actual: offset,
                    })
                }
                Ok(n) => {
                    offset += n;
                    self.position += n as u64;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(FrameReadError::Io(error)),
            }
        }
        Ok(Some(payload))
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

pub fn read_frames<R: Read>(reader: R) -> Result<Vec<Vec<u8>>, FrameReadError> {
    FrameReader::new(reader).frames()
}

pub fn read_records<R: Read, T: DeserializeOwned>(
    reader: R,
) -> Result<Vec<T>, FrameReadError> {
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

/// Returns the next journal sequence after scanning all records in `path`.
///
/// A journal that does not exist yet, or exists but is empty, starts at
/// sequence zero. Existing records are decoded with the same framed reader
/// used by the other journal APIs, so malformed frames retain their usual
/// [`FrameReadError`] behavior.
pub fn next_sequence_from_path(path: impl AsRef<Path>) -> Result<u64, FrameReadError> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(FrameReadError::Io(error)),
    };
    let mut reader = FrameReader::new(file);
    let mut maximum = None;
    while let Some(frame) = reader.next_frame()? {
        let record: JournalRecord =
            rmp_serde::from_slice(&frame).map_err(FrameReadError::Decode)?;
        maximum = Some(maximum.map_or(record.sequence, |value: u64| {
            value.max(record.sequence)
        }));
    }
    maximum
        .map(|sequence| {
            sequence.checked_add(1).ok_or_else(|| {
                FrameReadError::Io(io::Error::new(
                    ErrorKind::InvalidData,
                    "journal sequence overflow",
                ))
            })
        })
        .unwrap_or(Ok(0))
}

pub async fn append_record(
    path: impl AsRef<Path>,
    record: &JournalRecord,
) -> Result<(), JournalError> {
    append_records(path, std::slice::from_ref(record)).await
}

pub async fn append_records(
    path: impl AsRef<Path>,
    records: &[JournalRecord],
) -> Result<(), JournalError> {
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    for record in records {
        file.write_all(&encode_record(record)?).await?;
    }
    file.flush().await?;
    Ok(())
}

pub async fn read_records_from_path_async<T: DeserializeOwned>(
    path: impl AsRef<Path>,
) -> Result<Vec<T>, FrameReadError> {
    let bytes = tokio::fs::read(path).await.map_err(FrameReadError::Io)?;
    read_records(bytes.as_slice())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(sequence: u64) -> JournalRecord {
        JournalRecord::new(
            sequence,
            FeedEvent::Trade {
                symbol: "BTCUSDT".to_owned(),
                price: 12.5,
                quantity: 0.25,
                timestamp_ms: 1_700_000_000_123,
            },
        )
    }

    #[test]
    fn frame_round_trip() {
        let bytes = encode_record(&record(7)).expect("encode");
        assert_eq!(
            u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize,
            bytes.len() - 4
        );
        assert_eq!(decode_record(&bytes).expect("decode"), record(7));
        assert_eq!(read_records::<_, JournalRecord>(bytes.as_slice()).unwrap(), vec![record(7)]);
    }

    fn test_path() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "binance-journal-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn next_sequence_for_missing_and_empty_journals_is_zero() {
        let path = test_path();
        assert_eq!(next_sequence_from_path(&path).unwrap(), 0);
        std::fs::File::create(&path).unwrap();
        assert_eq!(next_sequence_from_path(&path).unwrap(), 0);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn next_sequence_uses_maximum_existing_sequence() {
        let path = test_path();
        append_records(&path, &[record(4), record(9), record(7)])
            .await
            .unwrap();
        assert_eq!(next_sequence_from_path(&path).unwrap(), 10);
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[test]
    fn truncated_and_corrupt_frames_are_rejected() {
        let bytes = encode_record(&record(1)).expect("encode");
        assert!(matches!(
            read_frames(&bytes[..bytes.len() - 1]),
            Err(FrameReadError::Truncated { .. })
        ));
        assert!(matches!(
            read_frames(&[0u8, 0, 0, 0][..]),
            Err(FrameReadError::InvalidLength { .. })
        ));
        let mut corrupt = bytes;
        corrupt[0] = 0x7f;
        assert!(matches!(
            read_frames(corrupt.as_slice()),
            Err(FrameReadError::Truncated { .. } | FrameReadError::InvalidLength { .. })
        ));
    }

    #[tokio::test]
    async fn async_append_is_append_only_and_source_survives_round_trip() {
        let path = test_path();
        append_record(&path, &record(1)).await.unwrap();
        append_record(
            &path,
            &JournalRecord::with_source(2, JournalSource::Spot, record(2).event),
        )
        .await
        .unwrap();
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].source, JournalSource::Futures);
        assert_eq!(records[1].source, JournalSource::Spot);
        tokio::fs::remove_file(path).await.unwrap();
    }
}
