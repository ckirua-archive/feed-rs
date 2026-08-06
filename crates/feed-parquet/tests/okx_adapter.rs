use arrow_array::{Array, StringArray, UInt64Array};
use feed_parquet::okx::{
    archive_batch, archive_batch_until, snapshot_tail, OkxArchiveError, DEFAULT_MAX_LINE_SIZE,
};
use feed_parquet::{ArchiveConfig, ArchiveCursor, ArchiveRow, CursorStore, ParquetArchive};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-okx-adapter-test-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn join(&self, path: impl AsRef<Path>) -> PathBuf {
        self.0.join(path)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn archive_cursor(offset: u64) -> ArchiveCursor {
    ArchiveCursor {
        day: Some(0),
        offset,
    }
}

fn journal_line(kind: &str, symbol: &str, data: Value, received_at_ms: u64) -> Vec<u8> {
    let mut line = serde_json::to_vec(&json!({
        "kind": kind,
        "symbol": symbol,
        "data": data,
        "received_at_ms": received_at_ms,
    }))
    .unwrap();
    line.push(b'\n');
    line
}

fn part_files(root: &Path) -> Vec<PathBuf> {
    fn visit(directory: &Path, paths: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, paths);
            } else if path.extension().and_then(|value| value.to_str()) == Some("parquet") {
                paths.push(path);
            }
        }
    }

    let mut paths = Vec::new();
    if root.exists() {
        visit(root, &mut paths);
    }
    paths.sort();
    paths
}

fn read_rows(root: &Path) -> Vec<ArchiveRow> {
    let mut rows = Vec::new();
    for path in part_files(root) {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let event_ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let venues = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let datasets = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let symbols = batch
                .column(3)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let received_at = batch
                .column(4)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let exchange_ts = batch
                .column(5)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let payloads = batch
                .column(6)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for index in 0..batch.num_rows() {
                rows.push(ArchiveRow {
                    event_id: event_ids.value(index).to_owned(),
                    venue: venues.value(index).to_owned(),
                    dataset: datasets.value(index).to_owned(),
                    symbol: symbols.value(index).to_owned(),
                    received_at_ms: received_at.value(index),
                    exchange_ts_ms: (!exchange_ts.is_null(index)).then(|| exchange_ts.value(index)),
                    payload_json: payloads.value(index).to_owned(),
                });
            }
        }
    }
    rows.sort_by_key(|row| row.received_at_ms);
    rows
}

#[test]
fn tail_snapshot_uses_the_invocation_time_file_length() {
    let directory = TestDir::new();
    let journal_path = directory.join("okx.jsonl");
    fs::write(&journal_path, b"first").unwrap();

    let tail = snapshot_tail(&journal_path).unwrap();
    assert_eq!(tail, archive_cursor(5));

    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(b"-later")
        .unwrap();
    assert_eq!(tail, archive_cursor(5));
    assert_eq!(snapshot_tail(&journal_path).unwrap(), archive_cursor(11));

    assert!(matches!(
        snapshot_tail(directory.join("missing.jsonl")),
        Err(OkxArchiveError::Io(_))
    ));
    assert!(matches!(
        snapshot_tail(&directory.0),
        Err(OkxArchiveError::Io(error))
            if error.kind() == std::io::ErrorKind::InvalidInput
    ));
}

#[test]
fn bounded_batch_does_not_cross_a_tail_captured_before_an_append() {
    let directory = TestDir::new();
    let journal_path = directory.join("okx.jsonl");
    let first = journal_line(
        "trades",
        "BTC-USDT",
        json!({"px": "60000", "ts": "1700000000001"}),
        1,
    );
    let second = journal_line(
        "trades",
        "BTC-USDT",
        json!({"px": "60001", "ts": "1700000000002"}),
        2,
    );
    fs::write(&journal_path, &first).unwrap();
    let boundary = snapshot_tail(&journal_path).unwrap();
    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(&second)
        .unwrap();

    let cursor_store = CursorStore::new(directory.join("okx.cursor"));
    let archive = ParquetArchive::new(directory.join("archive"), ArchiveConfig::default());
    assert_eq!(
        archive_batch_until(&journal_path, &archive, &cursor_store, 10, boundary).unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        archive_cursor(first.len() as u64)
    );
    let rows = read_rows(&directory.join("archive"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].received_at_ms, 1);

    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        archive_cursor((first.len() + second.len()) as u64)
    );
    let rows = read_rows(&directory.join("archive"));
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.iter()
            .map(|row| row.received_at_ms)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[test]
fn oversized_unterminated_record_is_not_treated_as_an_incomplete_tail() {
    let directory = TestDir::new();
    let journal_path = directory.join("okx.jsonl");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let complete = journal_line("tickers", "BTC-USDT", json!([{"ts": "1000"}]), 1_000);
    let oversized_start = complete.len() as u64;
    let mut journal = complete;
    journal.resize(journal.len() + DEFAULT_MAX_LINE_SIZE + 1, b'x');
    fs::write(&journal_path, journal).unwrap();

    assert!(matches!(
        archive_batch(
            &journal_path,
            &ParquetArchive::new(&archive_root, ArchiveConfig::default()),
            &cursor_store,
            10,
        ),
        Err(OkxArchiveError::LineTooLong {
            offset,
            max_bytes: DEFAULT_MAX_LINE_SIZE,
        }) if offset == oversized_start
    ));
    assert_eq!(
        cursor_store.load(archive_cursor(0)).unwrap(),
        archive_cursor(0)
    );
    assert!(!directory.join("cursor.json").exists());
    assert!(part_files(&archive_root).is_empty());
}

#[test]
fn archives_realistic_ticker_book_and_instrument_rows_with_exact_offsets() {
    let directory = TestDir::new();
    let journal_path = directory.join("okx.jsonl");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());

    let ticker_data = json!([{
        "instType": "SPOT", "instId": "BTC-USDT", "last": "60421.1", "ts": "1722816000123"
    }]);
    let book_data = json!([
        {"asks": [["60422.0", "1", "0", "1"]], "bids": [["60421.0", "2", "0", "1"]], "ts": "1722816000220"},
        {"asks": [["60423.0", "1", "0", "1"]], "bids": [["60420.0", "2", "0", "1"]], "ts": "1722816000221"}
    ]);
    let instrument_data = json!({
        "instType": "SPOT", "instId": "ETH-USDT", "baseCcy": "ETH", "quoteCcy": "USDT"
    });
    let lines = [
        journal_line(
            "tickers",
            "BTC-USDT",
            ticker_data.clone(),
            1_722_816_001_000,
        ),
        journal_line("books", "BTC-USDT", book_data.clone(), 1_722_816_001_001),
        journal_line(
            "instrument",
            "ETH-USDT",
            instrument_data.clone(),
            1_722_816_001_002,
        ),
    ];
    let ends = [
        lines[0].len() as u64,
        (lines[0].len() + lines[1].len()) as u64,
        lines.iter().map(Vec::len).sum::<usize>() as u64,
    ];
    fs::write(&journal_path, lines.concat()).unwrap();

    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        3
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        archive_cursor(ends[2])
    );

    let rows = read_rows(&archive_root);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows.iter()
            .map(|row| row.event_id.clone())
            .collect::<Vec<_>>(),
        vec![
            format!("okx:journal-offset-{}", ends[0]),
            format!("okx:journal-offset-{}", ends[1]),
            format!("okx:journal-offset-{}", ends[2]),
        ]
    );
    assert_eq!(rows[0].venue, "okx");
    assert_eq!(rows[0].dataset, "tickers");
    assert_eq!(rows[0].symbol, "BTC-USDT");
    assert_eq!(rows[0].exchange_ts_ms, Some(1_722_816_000_123));
    assert_eq!(
        rows[0].payload_json,
        serde_json::to_string(&ticker_data).unwrap()
    );
    assert_eq!(rows[1].dataset, "books");
    assert_eq!(rows[1].exchange_ts_ms, None);
    assert_eq!(
        rows[1].payload_json,
        serde_json::to_string(&book_data).unwrap()
    );
    assert_eq!(rows[2].dataset, "instrument");
    assert_eq!(rows[2].symbol, "ETH-USDT");
    assert_eq!(rows[2].exchange_ts_ms, None);
    assert_eq!(
        rows[2].payload_json,
        serde_json::to_string(&instrument_data).unwrap()
    );
}

#[test]
fn bounded_calls_replay_each_complete_record_exactly_once() {
    let directory = TestDir::new();
    let journal_path = directory.join("okx.jsonl");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let lines = [
        journal_line("tickers", "BTC-USDT", json!([{"ts": "1000"}]), 1_000),
        journal_line("books5", "BTC-USDT", json!([{"ts": "1001"}]), 1_001),
        journal_line("instruments", "ETH-USDT", json!([{"ts": "1002"}]), 1_002),
    ];
    let first_end = lines[0].len() as u64;
    let second_end = (lines[0].len() + lines[1].len()) as u64;
    let final_end = lines.iter().map(Vec::len).sum::<usize>() as u64;
    fs::write(&journal_path, lines.concat()).unwrap();

    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 2).unwrap(),
        2
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        archive_cursor(second_end)
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 2).unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        archive_cursor(final_end)
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 2).unwrap(),
        0
    );

    let rows = read_rows(&archive_root);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows.iter()
            .map(|row| row.event_id.clone())
            .collect::<Vec<_>>(),
        vec![
            format!("okx:journal-offset-{first_end}"),
            format!("okx:journal-offset-{second_end}"),
            format!("okx:journal-offset-{final_end}"),
        ]
    );
}

#[test]
fn malformed_complete_json_fails_without_publishing_or_advancing() {
    let directory = TestDir::new();
    let journal_path = directory.join("okx.jsonl");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let mut journal = journal_line("tickers", "BTC-USDT", json!([{"ts": "1000"}]), 1_000);
    let malformed_start = journal.len() as u64;
    journal.extend_from_slice(b"{not-json}\n");
    fs::write(&journal_path, journal).unwrap();

    assert!(matches!(
        archive_batch(&journal_path, &archive, &cursor_store, 10),
        Err(OkxArchiveError::Decode { offset, .. }) if offset == malformed_start
    ));
    assert_eq!(
        cursor_store.load(archive_cursor(0)).unwrap(),
        archive_cursor(0)
    );
    assert!(part_files(&archive_root).is_empty());
    assert!(matches!(
        archive_batch(&journal_path, &archive, &cursor_store, 0),
        Err(OkxArchiveError::ZeroBatchSize)
    ));
}

#[test]
fn incomplete_final_line_never_advances_the_cursor() {
    let directory = TestDir::new();
    let journal_path = directory.join("okx.jsonl");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let complete = journal_line("tickers", "BTC-USDT", json!([{"ts": "1000"}]), 1_000);
    let partial = serde_json::to_vec(&json!({
        "kind": "books",
        "symbol": "BTC-USDT",
        "data": [{"ts": "1001"}],
        "received_at_ms": 1001
    }))
    .unwrap();
    let complete_end = complete.len() as u64;
    let mut bytes = complete.clone();
    bytes.extend_from_slice(&partial);
    fs::write(&journal_path, bytes).unwrap();

    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        archive_cursor(complete_end)
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        0
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        archive_cursor(complete_end)
    );

    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(b"\n")
        .unwrap();
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        1
    );
    assert_eq!(read_rows(&archive_root).len(), 2);
}
