//! Async append/read helpers over the synchronous framed MessagePack codec in
//! `lighter_types::journal`. The journal file is the authoritative store;
//! ClickHouse is a projection of it.

use lighter_types::journal::{encode_record, read_records, FrameReadError, JournalError, JournalRecord};
use std::path::Path;
use tokio::io::AsyncWriteExt;

/// Append records as length-prefixed frames, creating parent directories and
/// the file on first use. Flushes before returning so a subsequent read
/// observes every submitted frame.
pub async fn append_records(path: impl AsRef<Path>, records: &[JournalRecord]) -> Result<(), JournalError> {
    let path = path.as_ref();
    if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        tokio::fs::create_dir_all(parent).await?;
    }
    let mut file = tokio::fs::OpenOptions::new().create(true).append(true).open(path).await?;
    for record in records {
        file.write_all(&encode_record(record)?).await?;
    }
    file.flush().await?;
    Ok(())
}

pub async fn read_records_from_path_async(path: impl AsRef<Path>) -> Result<Vec<JournalRecord>, FrameReadError> {
    let bytes = tokio::fs::read(path).await.map_err(FrameReadError::Io)?;
    read_records(bytes.as_slice())
}
