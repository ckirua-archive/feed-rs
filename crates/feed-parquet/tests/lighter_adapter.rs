use arrow_array::{Array, StringArray, UInt64Array};
use feed_parquet::lighter::{archive_batch, archive_batch_until, snapshot_tail, LighterArchiveError};
use feed_parquet::{ArchiveConfig, ArchiveCursor, ArchiveRow, CursorStore, ParquetArchive};
use lighter_types::journal::{encode_record, FrameReadError, JournalRecord, DEFAULT_MAX_FRAME_LEN};
use lighter_types::{
    BookLevel, BookUpdate, FeedEvent, FixedPoint, Heartbeat, MarketKey, RegistryDiff,
    RegistrySnapshot, TradeRecord, TradeUpdate, WsConnectionStatus, WsStatus,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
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
            "feed-parquet-lighter-test-{}-{sequence}",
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

fn undated(offset: u64) -> ArchiveCursor {
    ArchiveCursor {
        day: Some(0),
        offset,
    }
}

fn archive(directory: &TestDir) -> ParquetArchive {
    ParquetArchive::new(directory.join("archive"), ArchiveConfig::default())
}

fn cursor_store(directory: &TestDir) -> CursorStore {
    CursorStore::new(directory.join("lighter.parquet.cursor"))
}

fn write_frames(path: &Path, records: &[JournalRecord]) -> Vec<Vec<u8>> {
    let frames: Vec<_> = records
        .iter()
        .map(|record| encode_record(record).unwrap())
        .collect();
    let mut file = File::create(path).unwrap();
    for frame in &frames {
        file.write_all(frame).unwrap();
    }
    file.sync_all().unwrap();
    frames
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

fn archived_rows(root: &Path) -> Vec<ArchiveRow> {
    let mut rows = Vec::new();
    for path in part_files(root) {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let event_ids = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            let venues = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            let datasets = batch.column(2).as_any().downcast_ref::<StringArray>().unwrap();
            let symbols = batch.column(3).as_any().downcast_ref::<StringArray>().unwrap();
            let received = batch.column(4).as_any().downcast_ref::<UInt64Array>().unwrap();
            let exchange = batch.column(5).as_any().downcast_ref::<UInt64Array>().unwrap();
            let payloads = batch.column(6).as_any().downcast_ref::<StringArray>().unwrap();
            for index in 0..batch.num_rows() {
                rows.push(ArchiveRow {
                    event_id: event_ids.value(index).to_owned(),
                    venue: venues.value(index).to_owned(),
                    dataset: datasets.value(index).to_owned(),
                    symbol: symbols.value(index).to_owned(),
                    received_at_ms: received.value(index),
                    exchange_ts_ms: (!exchange.is_null(index)).then(|| exchange.value(index)),
                    payload_json: payloads.value(index).to_owned(),
                });
            }
        }
    }
    rows.sort_by_key(|row| {
        row.event_id
            .strip_prefix("lighter:journal-offset-")
            .unwrap()
            .parse::<u64>()
            .unwrap()
    });
    rows
}

fn sample_trade(sequence: u64, symbol: &str) -> JournalRecord {
    JournalRecord::new(
        sequence,
        FeedEvent::Trades(TradeUpdate {
            market: MarketKey::perp(symbol),
            trades: vec![TradeRecord {
                trade_id: Some(format!("t-{sequence}")),
                price: FixedPoint::new(2_181_83, 2),
                quantity: FixedPoint::new(1336, 4),
                side: Some("buy".to_owned()),
                exchange_ts_ms: Some(1_700_000_000_000 + sequence),
            }],
            exchange_ts_ms: Some(1_700_000_000_000 + sequence),
            received_at_ms: 1_700_000_000_100 + sequence,
        }),
    )
}

#[test]
fn tail_snapshot_uses_the_invocation_time_file_length() {
    let directory = TestDir::new();
    let journal_path = directory.join("lighter.journal");
    fs::write(&journal_path, b"first").unwrap();
    let tail = snapshot_tail(&journal_path).unwrap();
    assert_eq!(tail, undated(5));
    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(b"-later")
        .unwrap();
    assert_eq!(snapshot_tail(&journal_path).unwrap(), undated(11));
    assert!(matches!(
        snapshot_tail(&directory.0),
        Err(LighterArchiveError::Io(error))
            if error.kind() == std::io::ErrorKind::InvalidInput
    ));
}

#[test]
fn bounded_batch_does_not_cross_a_tail_captured_before_an_append() {
    let directory = TestDir::new();
    let journal_path = directory.join("lighter.journal");
    let first = encode_record(&sample_trade(1, "ETH")).unwrap();
    let second = encode_record(&sample_trade(2, "ETH")).unwrap();
    fs::write(&journal_path, &first).unwrap();
    let boundary = snapshot_tail(&journal_path).unwrap();
    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(&second)
        .unwrap();
    let cursor_store = cursor_store(&directory);
    let archive = archive(&directory);
    assert_eq!(
        archive_batch_until(&journal_path, &archive, &cursor_store, 10, boundary).unwrap(),
        1
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        1
    );
    assert_eq!(archived_rows(&directory.join("archive")).len(), 2);
}

#[test]
fn normalized_rows_cover_all_event_variants() {
    let directory = TestDir::new();
    let journal_path = directory.join("lighter.journal");
    let events = vec![
        FeedEvent::Trades(TradeUpdate {
            market: MarketKey::perp("ETH"),
            trades: vec![TradeRecord {
                trade_id: Some("trade-1".to_owned()),
                price: FixedPoint::new(2_181_83, 2),
                quantity: FixedPoint::new(1336, 4),
                side: Some("buy".to_owned()),
                exchange_ts_ms: Some(1_700_000_000_010),
            }],
            exchange_ts_ms: Some(1_700_000_000_000),
            received_at_ms: 1_700_000_000_100,
        }),
        FeedEvent::BookUpdate(BookUpdate {
            market: MarketKey::perp("BTC"),
            bids: vec![BookLevel {
                price: FixedPoint::new(60_000_00, 2),
                quantity: FixedPoint::new(1, 1),
            }],
            asks: vec![BookLevel {
                price: FixedPoint::new(60_001_00, 2),
                quantity: FixedPoint::new(2, 1),
            }],
            sequence: Some(9),
            exchange_ts_ms: Some(1_700_000_001_000),
            received_at_ms: 1_700_000_001_100,
        }),
        FeedEvent::WsStatus(WsStatus {
            status: WsConnectionStatus::Connected,
            received_at_ms: 1_700_000_002_100,
            detail: None,
        }),
        FeedEvent::SymbolsSnapshot {
            snapshot: RegistrySnapshot::default(),
            received_at_ms: 1_700_000_003_100,
        },
        FeedEvent::SymbolsDiff {
            diff: RegistryDiff::default(),
            received_at_ms: 1_700_000_004_100,
        },
        FeedEvent::Heartbeat(Heartbeat {
            received_at_ms: 1_700_000_005_100,
            exchange_ts_ms: Some(1_700_000_005_000),
        }),
    ];
    let records: Vec<_> = events
        .into_iter()
        .enumerate()
        .map(|(sequence, event)| JournalRecord::new(sequence as u64, event))
        .collect();
    write_frames(&journal_path, &records);
    assert_eq!(
        archive_batch(
            &journal_path,
            &archive(&directory),
            &cursor_store(&directory),
            10
        )
        .unwrap(),
        6
    );
    let rows = archived_rows(&directory.join("archive"));
    assert_eq!(
        rows.iter().map(|r| r.dataset.as_str()).collect::<Vec<_>>(),
        vec![
            "trades",
            "book_update",
            "ws_status",
            "symbols_snapshot",
            "symbols_diff",
            "heartbeat"
        ]
    );
}

#[test]
fn zero_and_oversized_frame_lengths_are_hard_failures() {
    for length in [0_u32, DEFAULT_MAX_FRAME_LEN as u32 + 1] {
        let directory = TestDir::new();
        let journal_path = directory.join("lighter.journal");
        fs::write(&journal_path, length.to_be_bytes()).unwrap();
        assert!(matches!(
            archive_batch(
                &journal_path,
                &archive(&directory),
                &cursor_store(&directory),
                1
            ),
            Err(LighterArchiveError::Frame(FrameReadError::InvalidLength {
                length: actual,
                maximum: DEFAULT_MAX_FRAME_LEN,
            })) if actual == length as usize
        ));
    }
}

#[test]
fn partial_tails_never_advance_past_the_last_complete_frame() {
    let complete = sample_trade(1, "ETH");
    let incomplete = encode_record(&sample_trade(2, "ETH")).unwrap();
    for tail in [&incomplete[..2], &incomplete[..incomplete.len() - 1]] {
        let directory = TestDir::new();
        let journal_path = directory.join("lighter.journal");
        let complete_frame = encode_record(&complete).unwrap();
        let mut bytes = complete_frame.clone();
        bytes.extend_from_slice(tail);
        fs::write(&journal_path, bytes).unwrap();
        let cursor_store = cursor_store(&directory);
        let archive = archive(&directory);
        assert_eq!(
            archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
            1
        );
        assert_eq!(
            cursor_store.load(ArchiveCursor::default()).unwrap(),
            undated(complete_frame.len() as u64)
        );
        assert_eq!(
            archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
            0
        );
    }
}

#[test]
fn bounded_calls_restart_at_the_exclusive_frame_offset() {
    let directory = TestDir::new();
    let journal_path = directory.join("lighter.journal");
    let records = [1, 2, 3].map(|sequence| sample_trade(sequence, "ETH"));
    let frames = write_frames(&journal_path, &records);
    let cursor_store = cursor_store(&directory);
    let archive = archive(&directory);
    for _ in 0..3 {
        assert_eq!(
            archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
            1
        );
    }
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
        0
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        undated(frames.iter().map(Vec::len).sum::<usize>() as u64)
    );
    assert!(matches!(
        archive_batch(&journal_path, &archive, &cursor_store, 0),
        Err(LighterArchiveError::InvalidBatchSize)
    ));
}
