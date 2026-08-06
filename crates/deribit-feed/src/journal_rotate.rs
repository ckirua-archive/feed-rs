//! Live-journal rotate helper used on oversized ClickHouse catchup backlogs.
//!
//! Moves day directories out of the live journal root into a sibling
//! `journal-archive-YYYYMMDD/` (or timestamped variant) and optionally resets
//! ClickHouse `journal_checkpoints` so a fresh journal projects from offset 0.
//! Lane D can call the same helpers via the `deribit-journal-rotate` binary.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use deribit_clickhouse::{parse_clickhouse_endpoint, ClickHouseConfig};
use deribit_journal::{JournalCursor, JournalReplay, StreamId};
use reqwest::Client;
use thiserror::Error;

/// Default live-journal size that triggers auto-rotate when the CH cursor is
/// also far behind (512 MiB).
pub const DEFAULT_ROTATE_THRESHOLD_BYTES: u64 = 512 * 1024 * 1024;

/// Default unreplayed byte gap that counts as "far behind".
pub const DEFAULT_FAR_BEHIND_BYTES: u64 = 64 * 1024 * 1024;

const CLICKHOUSE_HTTP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Debug, Error)]
pub enum JournalRotateError {
    #[error("journal rotate I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("ClickHouse checkpoint reset failed: {0}")]
    ClickHouse(String),
    #[error("invalid ClickHouse endpoint: {0}")]
    Endpoint(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RotateOutcome {
    pub archive_path: PathBuf,
    pub bytes_moved: u64,
    pub entries_moved: usize,
    pub checkpoints_reset: bool,
}

/// Recursively sum regular-file sizes under `root`.
pub fn journal_dir_bytes(root: &Path) -> io::Result<u64> {
    if !root.exists() {
        return Ok(0);
    }
    let mut total = 0_u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_dir() {
                stack.push(entry.path());
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    Ok(total)
}

/// Move every entry under `journal_dir` into a sibling archive directory.
///
/// Archive naming matches the ops fix already used in production:
/// `../journal-archive-YYYYMMDD`, falling back to a UTC timestamp suffix when
/// that path already exists.
pub fn rotate_journal_dir(journal_dir: &Path) -> Result<RotateOutcome, JournalRotateError> {
    if !journal_dir.exists() {
        fs::create_dir_all(journal_dir)?;
        return Ok(RotateOutcome {
            archive_path: archive_path_for(journal_dir)?,
            bytes_moved: 0,
            entries_moved: 0,
            checkpoints_reset: false,
        });
    }

    let bytes_moved = journal_dir_bytes(journal_dir)?;
    let archive_path = archive_path_for(journal_dir)?;
    fs::create_dir_all(&archive_path)?;

    let mut entries_moved = 0_usize;
    for entry in fs::read_dir(journal_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let dest = archive_path.join(&name);
        fs::rename(entry.path(), &dest)?;
        entries_moved = entries_moved.saturating_add(1);
    }

    // Keep an empty live root so the writer can reopen immediately.
    fs::create_dir_all(journal_dir)?;

    Ok(RotateOutcome {
        archive_path,
        bytes_moved,
        entries_moved,
        checkpoints_reset: false,
    })
}

fn archive_path_for(journal_dir: &Path) -> io::Result<PathBuf> {
    let parent = journal_dir.parent().unwrap_or_else(|| Path::new("."));
    let day = utc_yyyymmdd();
    let candidate = parent.join(format!("journal-archive-{day}"));
    if !candidate.exists() {
        return Ok(candidate);
    }
    let stamp = utc_yyyymmdd_hhmmss();
    Ok(parent.join(format!("journal-archive-{stamp}")))
}

fn utc_yyyymmdd() -> String {
    let days = unix_days_now();
    format_civil_yyyymmdd(days)
}

fn utc_yyyymmdd_hhmmss() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let days = (secs / 86_400) as i64;
    let tod = secs % 86_400;
    let hh = tod / 3_600;
    let mm = (tod % 3_600) / 60;
    let ss = tod % 60;
    format!(
        "{}T{:02}{:02}{:02}Z",
        format_civil_yyyymmdd(days),
        hh,
        mm,
        ss
    )
}

fn unix_days_now() -> i64 {
    (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        / 86_400) as i64
}

fn format_civil_yyyymmdd(unix_days: i64) -> String {
    // Civil date from Unix day (proleptic Gregorian), matching feed-journal.
    let z = unix_days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}{m:02}{d:02}")
}

/// True when any stream's on-disk tail is ahead of the ClickHouse checkpoint by
/// at least `far_behind_bytes` (or the journal has data and no checkpoint).
pub fn journal_cursor_far_behind(
    journal_dir: &Path,
    checkpoints: &[(StreamId, Option<JournalCursor>)],
    far_behind_bytes: u64,
) -> bool {
    for &(stream, ref checkpoint) in checkpoints {
        let replay = JournalReplay::open(journal_dir, stream);
        let Ok(tail) = replay.tail_cursor() else {
            continue;
        };
        match checkpoint {
            None => {
                if tail.offset > 0 || journal_stream_has_files(journal_dir, stream) {
                    return true;
                }
            }
            Some(cursor) => {
                if tail.day > cursor.day {
                    return true;
                }
                if tail.day == cursor.day
                    && tail.offset.saturating_sub(cursor.offset) >= far_behind_bytes
                {
                    return true;
                }
            }
        }
    }
    false
}

fn journal_stream_has_files(journal_dir: &Path, stream: StreamId) -> bool {
    let Ok(entries) = fs::read_dir(journal_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path().join(stream.file_name());
        if path.is_file() {
            if let Ok(meta) = path.metadata() {
                if meta.len() > 0 {
                    return true;
                }
            }
        }
    }
    false
}

/// Decide whether startup should auto-rotate the live journal.
pub fn should_auto_rotate(
    journal_bytes: u64,
    rotate_threshold_bytes: u64,
    far_behind: bool,
) -> bool {
    journal_bytes >= rotate_threshold_bytes && far_behind
}

/// Truncate `journal_checkpoints` in the configured ClickHouse database.
pub async fn reset_journal_checkpoints(
    config: &ClickHouseConfig,
) -> Result<(), JournalRotateError> {
    let http_port = if config.port == 9000 { 8123 } else { config.port };
    let base_url = parse_clickhouse_endpoint(&config.host, http_port)
        .map_err(|error| JournalRotateError::Endpoint(error.to_string()))?;
    let client = Client::builder()
        .timeout(CLICKHOUSE_HTTP_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| JournalRotateError::ClickHouse(error.to_string()))?;
    let query = format!(
        "TRUNCATE TABLE IF EXISTS `{}`.`journal_checkpoints`",
        config.database
    );
    let response = client
        .post(&base_url)
        .timeout(CLICKHOUSE_HTTP_TIMEOUT)
        .query(&[("query", query.as_str())])
        .basic_auth(&config.user, Some(&config.password))
        .header(reqwest::header::CONTENT_LENGTH, "0")
        .body(Vec::<u8>::new())
        .send()
        .await
        .map_err(|error| JournalRotateError::ClickHouse(error.to_string()))?;
    if response.status().is_success() {
        Ok(())
    } else {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        Err(JournalRotateError::ClickHouse(format!(
            "HTTP {status}: {}",
            body.chars().take(512).collect::<String>()
        )))
    }
}

/// Load per-stream checkpoints for far-behind detection.
pub async fn load_stream_checkpoints(
    config: &ClickHouseConfig,
) -> Result<Vec<(StreamId, Option<JournalCursor>)>, JournalRotateError> {
    let http_port = if config.port == 9000 { 8123 } else { config.port };
    let base_url = parse_clickhouse_endpoint(&config.host, http_port)
        .map_err(|error| JournalRotateError::Endpoint(error.to_string()))?;
    let client = Client::builder()
        .timeout(CLICKHOUSE_HTTP_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| JournalRotateError::ClickHouse(error.to_string()))?;

    let mut out = Vec::with_capacity(StreamId::ALL.len());
    for stream in StreamId::ALL {
        let query = format!(
            "SELECT day, offset FROM `{db}`.`journal_checkpoints` FINAL \
             WHERE stream = '{name}' ORDER BY updated_at_ms DESC LIMIT 1 \
             FORMAT TabSeparated",
            db = config.database,
            name = stream.stream_name()
        );
        let response = client
            .post(&base_url)
            .timeout(CLICKHOUSE_HTTP_TIMEOUT)
            .query(&[("query", query.as_str())])
            .basic_auth(&config.user, Some(&config.password))
            .header(reqwest::header::CONTENT_LENGTH, "0")
            .body(Vec::<u8>::new())
            .send()
            .await
            .map_err(|error| JournalRotateError::ClickHouse(error.to_string()))?;
        if !response.status().is_success() {
            // Missing table / empty DB: treat as no checkpoints (far behind if
            // the journal is large).
            out.push((stream, None));
            continue;
        }
        let body = response
            .text()
            .await
            .map_err(|error| JournalRotateError::ClickHouse(error.to_string()))?;
        let line = body.lines().next().unwrap_or("").trim();
        if line.is_empty() {
            out.push((stream, None));
            continue;
        }
        let mut parts = line.split('\t');
        let day = parts
            .next()
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(0);
        let offset = parts
            .next()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        out.push((
            stream,
            Some(JournalCursor {
                stream,
                day,
                offset,
            }),
        ));
    }
    Ok(out)
}

/// Rotate the live journal and reset ClickHouse checkpoints when configured.
pub async fn rotate_journal_and_reset_checkpoints(
    journal_dir: &Path,
    clickhouse: Option<&ClickHouseConfig>,
) -> Result<RotateOutcome, JournalRotateError> {
    let mut outcome = rotate_journal_dir(journal_dir)?;
    if let Some(config) = clickhouse {
        reset_journal_checkpoints(config).await?;
        outcome.checkpoints_reset = true;
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;

    #[test]
    fn rotate_moves_day_dirs_and_leaves_empty_live_root() {
        let root = std::env::temp_dir().join(format!(
            "deribit-journal-rotate-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let journal = root.join("journal");
        let day = journal.join("2026-08-06");
        fs::create_dir_all(&day).unwrap();
        let mut file = fs::File::create(day.join("feed-mids.msgpack")).unwrap();
        file.write_all(&[1, 2, 3, 4]).unwrap();

        let outcome = rotate_journal_dir(&journal).unwrap();
        assert!(outcome.archive_path.exists());
        assert!(outcome
            .archive_path
            .join("2026-08-06")
            .join("feed-mids.msgpack")
            .exists());
        assert!(journal.exists());
        assert!(fs::read_dir(&journal).unwrap().next().is_none());
        assert_eq!(outcome.bytes_moved, 4);
        assert_eq!(outcome.entries_moved, 1);

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn auto_rotate_requires_size_and_far_behind() {
        assert!(!should_auto_rotate(100, 512, true));
        assert!(!should_auto_rotate(1_000, 512, false));
        assert!(should_auto_rotate(1_000, 512, true));
    }

    #[test]
    fn missing_checkpoint_with_data_is_far_behind() {
        let root = std::env::temp_dir().join(format!(
            "deribit-far-behind-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let journal = root.join("journal");
        let day = journal.join("2026-08-06");
        fs::create_dir_all(&day).unwrap();
        fs::write(day.join(StreamId::Mids.file_name()), vec![0_u8; 8]).unwrap();

        let checkpoints = StreamId::ALL
            .into_iter()
            .map(|stream| (stream, None))
            .collect::<Vec<_>>();
        assert!(journal_cursor_far_behind(&journal, &checkpoints, 1));
        let _ = fs::remove_dir_all(root);
    }
}
