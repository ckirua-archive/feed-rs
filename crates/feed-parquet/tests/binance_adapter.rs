use arrow_array::{Array, StringArray, UInt64Array};
use binance_types::journal::{encode_record, FrameReadError, JournalRecord, DEFAULT_MAX_FRAME_LEN};
use binance_types::{
    BookLevel, BookUpdate, FeedEvent, FixedPoint, Heartbeat, MarketKey, RegistryDiff,
    RegistrySnapshot, TradeRecord, TradeUpdate, WsConnectionStatus, WsStatus,
};
use feed_parquet::binance::{archive_batch, archive_batch_until, snapshot_tail, BinanceArchiveError};
use feed_parquet::{ArchiveConfig, ArchiveCursor, ArchiveRow, CursorStore, ParquetArchive};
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
            "feed-parquet-binance-test-{}-{sequence}",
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
    CursorStore::new(directory.join("binance.parquet.cursor"))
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
            .strip_prefix("binance:journal-offset-")
            .unwrap()
            .parse::<u64>()
            .unwrap()
    });
    rows
}

#[test]
fn tail_snapshot_uses_the_invocation_time_file_length() {
    let directory = TestDir::new();
    let journal_path = directory.join("binance.journal");
    fs::write(&journal_path, b"first").unwrap();

    let tail = snapshot_tail(&journal_path).unwrap();
    assert_eq!(tail, undated(5));

    OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap()
        .write_all(b"-later")
        .unwrap();
    assert_eq!(tail, undated(5));
    assert_eq!(snapshot_tail(&journal_path).unwrap(), undated(11));

    assert!(matches!(
        snapshot_tail(directory.join("missing.journal")),
        Err(BinanceArchiveError::Io(_))
    ));
    assert!(matches!(
        snapshot_tail(&directory.0),
        Err(BinanceArchiveError::Io(error))
            if error.kind() == std::io::ErrorKind::InvalidInput
    ));
}

#[test]
fn bounded_batch_does_not_cross_a_tail_captured_before_an_append() {
    let directory = TestDir::new();
    let journal_path = directory.join("binance.journal");
    let records = [1, 2].map(|received_at_ms| {
        JournalRecord::new(
            received_at_ms,
            FeedEvent::Trade {
                symbol: "BTCUSDT".to_owned(),
                price: 60_000.0,
                quantity: 0.1,
                timestamp_ms: 1_700_000_000_000 + received_at_ms,
            },
        )
    });
    let first = encode_record(&records[0]).unwrap();
    let second = encode_record(&records[1]).unwrap();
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
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        undated(first.len() as u64)
    );
    assert_eq!(archived_rows(&directory.join("archive")).len(), 1);

    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        1
    );
    assert_eq!(archived_rows(&directory.join("archive")).len(), 2);
}

#[test]
fn non_finite_legacy_floats_fail_without_advancing_the_cursor() {
    let directory = TestDir::new();
    let journal_path = directory.join("binance.journal");
    write_frames(
        &journal_path,
        &[JournalRecord::new(
            1,
            FeedEvent::Trade {
                symbol: "BTCUSDT".to_owned(),
                price: f64::NAN,
                quantity: 1.0,
                timestamp_ms: 1,
            },
        )],
    );
    let cursor_store = cursor_store(&directory);
    assert!(matches!(
        archive_batch(&journal_path, &archive(&directory), &cursor_store, 1),
        Err(BinanceArchiveError::NonFiniteLegacyFloat {
            offset: 0,
            field: "trade price",
        })
    ));
    assert_eq!(cursor_store.load(undated(0)).unwrap(), undated(0));
    assert!(part_files(&directory.join("archive")).is_empty());
}

#[test]
fn normalized_trade_book_status_rows_use_position_ids() {
    let directory = TestDir::new();
    let journal_path = directory.join("binance.journal");
    let events = vec![
        FeedEvent::Trades(TradeUpdate {
            market: MarketKey::future("BTCUSDT"),
            trades: vec![TradeRecord {
                trade_id: Some("trade-1".to_owned()),
                price: FixedPoint::new(6_012_345, 2),
                quantity: FixedPoint::new(25, 3),
                side: Some("buy".to_owned()),
                exchange_ts_ms: Some(1_700_000_000_010),
            }],
            exchange_ts_ms: Some(1_700_000_000_000),
            received_at_ms: 1_700_000_000_100,
        }),
        FeedEvent::BookUpdate(BookUpdate {
            market: MarketKey::future("ETHUSDT"),
            bids: vec![BookLevel {
                price: FixedPoint::new(321_050, 2),
                quantity: FixedPoint::new(40, 1),
            }],
            asks: vec![BookLevel {
                price: FixedPoint::new(321_075, 2),
                quantity: FixedPoint::new(15, 1),
            }],
            sequence: Some(22),
            exchange_ts_ms: Some(1_700_000_001_000),
            received_at_ms: 1_700_000_001_100,
        }),
        FeedEvent::WsStatus(WsStatus {
            status: WsConnectionStatus::Disconnected,
            received_at_ms: 1_700_000_002_100,
            detail: Some("server restart".to_owned()),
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
        .iter()
        .cloned()
        .enumerate()
        .map(|(sequence, event)| JournalRecord::new(sequence as u64, event))
        .collect();
    write_frames(&journal_path, &records);
    let cursor_store = cursor_store(&directory);
    assert_eq!(
        archive_batch(&journal_path, &archive(&directory), &cursor_store, 10).unwrap(),
        6
    );
    let rows = archived_rows(&directory.join("archive"));
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0].dataset, "trades");
    assert_eq!(rows[0].symbol, "BTCUSDT");
    assert_eq!(rows[1].dataset, "book_update");
    assert_eq!(rows[2].dataset, "ws_status");
    assert_eq!(rows[3].dataset, "symbols_snapshot");
    assert_eq!(rows[4].dataset, "symbols_diff");
    assert_eq!(rows[5].dataset, "heartbeat");
    assert!(rows.iter().all(|row| row.venue == "binance"));
}

#[test]
fn zero_and_oversized_frame_lengths_are_hard_failures() {
    for length in [0_u32, DEFAULT_MAX_FRAME_LEN as u32 + 1] {
        let directory = TestDir::new();
        let journal_path = directory.join("binance.journal");
        fs::write(&journal_path, length.to_be_bytes()).unwrap();
        let cursor_store = cursor_store(&directory);
        assert!(matches!(
            archive_batch(&journal_path, &archive(&directory), &cursor_store, 1),
            Err(BinanceArchiveError::Frame(FrameReadError::InvalidLength {
                length: actual,
                maximum: DEFAULT_MAX_FRAME_LEN,
            })) if actual == length as usize
        ));
        assert!(part_files(&directory.join("archive")).is_empty());
    }
}

#[test]
fn partial_header_and_payload_tails_never_advance_past_the_last_complete_frame() {
    let complete = JournalRecord::new(
        1,
        FeedEvent::Book {
            symbol: "ETHUSDT".to_owned(),
            bids: vec![(3_200.0, 2.0)],
            asks: vec![(3_201.0, 1.0)],
            timestamp_ms: 1_700_000_000_000,
        },
    );
    let incomplete = encode_record(&JournalRecord::new(
        2,
        FeedEvent::Trade {
            symbol: "ETHUSDT".to_owned(),
            price: 3_200.5,
            quantity: 0.2,
            timestamp_ms: 1_700_000_000_100,
        },
    ))
    .unwrap();

    for tail in [&incomplete[..2], &incomplete[..incomplete.len() - 1]] {
        let directory = TestDir::new();
        let journal_path = directory.join("binance.journal");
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
        let committed = undated(complete_frame.len() as u64);
        assert_eq!(
            cursor_store.load(ArchiveCursor::default()).unwrap(),
            committed
        );
        assert_eq!(
            archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
            0
        );
        assert_eq!(
            cursor_store.load(ArchiveCursor::default()).unwrap(),
            committed
        );
    }
}

#[test]
fn bounded_calls_restart_at_the_exclusive_frame_offset() {
    let directory = TestDir::new();
    let journal_path = directory.join("binance.journal");
    let records = [10, 11, 12].map(|timestamp_ms| {
        JournalRecord::new(
            timestamp_ms,
            FeedEvent::Trade {
                symbol: "BTCUSDT".to_owned(),
                price: 60_000.0,
                quantity: 0.1,
                timestamp_ms: 1_700_000_000_000 + timestamp_ms,
            },
        )
    });
    let frames = write_frames(&journal_path, &records);
    let cursor_store = cursor_store(&directory);
    let archive = archive(&directory);

    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
        1
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
        1
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
        1
    );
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
        Err(BinanceArchiveError::InvalidBatchSize)
    ));
}
