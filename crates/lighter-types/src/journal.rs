//! Framed named-MessagePack journal codec shared by the feed writer, replay,
//! and offline tooling. A frame is a four-byte unsigned big-endian payload
//! length followed by the payload; async appends live in `lighter-feed`.

use crate::FeedEvent;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::io::{self, ErrorKind, Read};
use std::path::Path;
use thiserror::Error;

pub const DEFAULT_MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JournalRecord {
    pub sequence: u64,
    pub event: FeedEvent,
}

impl JournalRecord {
    pub fn new(sequence: u64, event: FeedEvent) -> Self { Self { sequence, event } }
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
    fn from(error: io::Error) -> Self { Self::Io(error) }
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
        return Err(JournalError::FrameTooLarge { length: payload.len(), maximum });
    }
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

pub fn decode_payload(bytes: &[u8]) -> Result<JournalRecord, JournalError> {
    Ok(rmp_serde::from_slice(bytes)?)
}

#[derive(Debug, Error)]
pub enum FrameReadError {
    #[error("journal frame I/O error: {0}")]
    Io(#[source] io::Error),
    #[error("impossible journal frame length {length} (maximum {maximum})")]
    InvalidLength { length: usize, maximum: usize },
    #[error("truncated journal frame: expected {expected} bytes, got {actual}")]
    Truncated { expected: usize, actual: usize },
    #[error("invalid MessagePack journal frame: {0}")]
    Decode(#[source] rmp_serde::decode::Error),
}

pub struct FrameReader<R> {
    reader: R,
    maximum: usize,
    position: u64,
}

impl<R> FrameReader<R> {
    pub fn new(reader: R) -> Self { Self::with_max_frame_len(reader, DEFAULT_MAX_FRAME_LEN) }
    pub fn with_max_frame_len(reader: R, maximum: usize) -> Self {
        Self { reader, maximum: maximum.clamp(1, u32::MAX as usize), position: 0 }
    }
    pub fn position(&self) -> u64 { self.position }
    pub fn into_inner(self) -> R { self.reader }
}

impl<R: Read> FrameReader<R> {
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameReadError> {
        let mut header = [0; 4];
        let mut count = 0;
        loop {
            match self.reader.read(&mut header[count..]) {
                Ok(0) if count == 0 => return Ok(None),
                Ok(0) => return Err(FrameReadError::Truncated { expected: 4, actual: count }),
                Ok(n) => {
                    count += n;
                    self.position += n as u64;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(FrameReadError::Io(error)),
            }
            if count == 4 { break; }
        }
        let length = u32::from_be_bytes(header) as usize;
        if length == 0 || length > self.maximum {
            return Err(FrameReadError::InvalidLength { length, maximum: self.maximum });
        }
        let mut payload = vec![0; length];
        let mut offset = 0;
        while offset < length {
            match self.reader.read(&mut payload[offset..]) {
                Ok(0) => return Err(FrameReadError::Truncated { expected: length, actual: offset }),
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

    pub fn records<T: DeserializeOwned>(mut self) -> Result<Vec<T>, FrameReadError> {
        let mut records = Vec::new();
        while let Some(frame) = self.next_frame()? {
            records.push(rmp_serde::from_slice(&frame).map_err(FrameReadError::Decode)?);
        }
        Ok(records)
    }
}

pub fn read_records<R: Read, T: DeserializeOwned>(reader: R) -> Result<Vec<T>, FrameReadError> {
    FrameReader::new(reader).records()
}

pub fn read_records_from_path<T: DeserializeOwned>(path: impl AsRef<Path>) -> Result<Vec<T>, FrameReadError> {
    let file = std::fs::File::open(path).map_err(FrameReadError::Io)?;
    read_records(file)
}

/// Returns the next journal sequence after scanning all records in `path`.
/// A journal that does not exist yet, or is empty, starts at sequence zero.
pub fn next_sequence_from_path(path: impl AsRef<Path>) -> Result<u64, FrameReadError> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(FrameReadError::Io(error)),
    };
    let mut reader = FrameReader::new(file);
    let mut maximum = None;
    while let Some(frame) = reader.next_frame()? {
        let record: JournalRecord = rmp_serde::from_slice(&frame).map_err(FrameReadError::Decode)?;
        maximum = Some(maximum.map_or(record.sequence, |value: u64| value.max(record.sequence)));
    }
    maximum
        .map(|sequence| {
            sequence.checked_add(1).ok_or_else(|| {
                FrameReadError::Io(io::Error::new(ErrorKind::InvalidData, "journal sequence overflow"))
            })
        })
        .unwrap_or(Ok(0))
}
