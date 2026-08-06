//! Framed named-MessagePack journal codec for bybit feed events.
//!
//! Frames are four-byte big-endian length prefixes followed by the named
//! MessagePack payload, identical to the other venue journals. Reading reuses
//! the shared `feed-journal` frame reader.

use crate::FeedEvent;
pub use feed_journal::{
    read_frames, read_frames_from_bytes, read_records, read_records_from_path, FrameReadError,
    FrameReader, DEFAULT_MAX_FRAME_LEN,
};
use serde::{Deserialize, Serialize};
use std::io::{self, ErrorKind};
use std::path::Path;
use thiserror::Error;
use tokio::io::AsyncWriteExt;

#[derive(
    Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize,
)]
pub enum JournalSource {
    #[default]
    Linear,
    Spot,
    System,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JournalRecord {
    pub sequence: u64,
    pub event: FeedEvent,
    #[serde(default)]
    pub source: JournalSource,
}

impl JournalRecord {
    pub fn new(sequence: u64, event: FeedEvent) -> Self {
        Self {
            sequence,
            event,
            source: JournalSource::default(),
        }
    }
    pub fn with_source(sequence: u64, source: JournalSource, event: FeedEvent) -> Self {
        Self {
            sequence,
            event,
            source,
        }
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

/// Returns the next journal sequence after scanning all complete records in
/// `path`. A missing or empty journal starts at sequence zero; a torn final
/// frame is treated as a clean end of log.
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
        maximum = Some(maximum.map_or(record.sequence, |value: u64| value.max(record.sequence)));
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

pub async fn read_records_from_path_async<T: serde::de::DeserializeOwned>(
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

    fn test_path() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "bybit-journal-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn frame_round_trip() {
        let bytes = encode_record(&record(7)).expect("encode");
        assert_eq!(
            u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize,
            bytes.len() - 4
        );
        assert_eq!(decode_payload(&bytes[4..]).expect("decode"), record(7));
        assert_eq!(
            read_records::<_, JournalRecord>(bytes.as_slice()).unwrap(),
            vec![record(7)]
        );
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

    #[tokio::test]
    async fn async_append_is_append_only_and_source_survives_round_trip() {
        let path = test_path();
        let spot = JournalRecord::with_source(
            2,
            JournalSource::Spot,
            FeedEvent::Trade {
                symbol: "BTCUSDT".to_owned(),
                price: 1.0,
                quantity: 1.0,
                timestamp_ms: 3,
            },
        );
        append_record(&path, &record(1)).await.unwrap();
        append_record(&path, &spot).await.unwrap();
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(records, vec![record(1), spot]);
        assert_eq!(records[1].source, JournalSource::Spot);
        tokio::fs::remove_file(path).await.unwrap();
    }
}
