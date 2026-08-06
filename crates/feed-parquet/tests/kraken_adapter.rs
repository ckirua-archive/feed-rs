use arrow_array::{Array, StringArray, UInt64Array};
use feed_parquet::kraken::{archive_batch, archive_batch_until, snapshot_tail, KrakenArchiveError};
use feed_parquet::{ArchiveConfig, ArchiveCursor, ArchiveRow, CursorStore, ParquetArchive};
use kraken_journal::{encode_record, FrameReadError, JournalRecord, DEFAULT_MAX_FRAME_LEN};
use kraken_types::{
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
            "feed-parquet-kraken-test-{}-{sequence}",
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
    CursorStore::new(directory.join("kraken.parquet.cursor"))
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
            let received = batch
                .column(4)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let exchange = batch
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
                    received_at_ms: received.value(index),
                    exchange_ts_ms: (!exchange.is_null(index)).then(|| exchange.value(index)),
                    payload_json: payloads.value(index).to_owned(),
                });
            }
        }
    }
    rows.sort_by_key(|row| {
        row.event_id
            .strip_prefix("kraken:journal-offset-")
            .unwrap()
            .parse::<u64>()
            .unwrap()
    });
    rows
}

#[test]
fn tail_snapshot_uses_the_invocation_time_file_length() {
    let directory = TestDir::new();
    let journal_path = directory.join("kraken.journal");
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
        Err(KrakenArchiveError::Io(_))
    ));
    assert!(matches!(
        snapshot_tail(&directory.0),
        Err(KrakenArchiveError::Io(error))
            if error.kind() == std::io::ErrorKind::InvalidInput
    ));
}

#[test]
fn bounded_batch_does_not_cross_a_tail_captured_before_an_append() {
    let directory = TestDir::new();
    let journal_path = directory.join("kraken.journal");
    let records = [1, 2].map(|received_at_ms| {
        JournalRecord::new(
            received_at_ms,
            FeedEvent::Trade {
                symbol: "XBT/USD".to_owned(),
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
    let rows = archived_rows(&directory.join("archive"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].received_at_ms, 1_700_000_000_001);

    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        undated((first.len() + second.len()) as u64)
    );
    let rows = archived_rows(&directory.join("archive"));
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.iter()
            .map(|row| row.received_at_ms)
            .collect::<Vec<_>>(),
        vec![1_700_000_000_001, 1_700_000_000_002]
    );
}

#[test]
fn non_finite_legacy_floats_fail_without_advancing_the_cursor() {
    let cases = [
        (
            FeedEvent::Trade {
                symbol: "XBT/EUR".to_owned(),
                price: f64::NAN,
                quantity: 1.0,
                timestamp_ms: 1,
            },
            "trade price",
        ),
        (
            FeedEvent::Trade {
                symbol: "XBT/EUR".to_owned(),
                price: 1.0,
                quantity: f64::INFINITY,
                timestamp_ms: 1,
            },
            "trade quantity",
        ),
        (
            FeedEvent::Book {
                symbol: "XBT/EUR".to_owned(),
                bids: vec![(f64::NEG_INFINITY, 1.0)],
                asks: Vec::new(),
                timestamp_ms: 1,
            },
            "book bid price",
        ),
        (
            FeedEvent::Book {
                symbol: "XBT/EUR".to_owned(),
                bids: vec![(1.0, f64::NAN)],
                asks: Vec::new(),
                timestamp_ms: 1,
            },
            "book bid quantity",
        ),
        (
            FeedEvent::Book {
                symbol: "XBT/EUR".to_owned(),
                bids: Vec::new(),
                asks: vec![(f64::INFINITY, 1.0)],
                timestamp_ms: 1,
            },
            "book ask price",
        ),
        (
            FeedEvent::Book {
                symbol: "XBT/EUR".to_owned(),
                bids: Vec::new(),
                asks: vec![(1.0, f64::NEG_INFINITY)],
                timestamp_ms: 1,
            },
            "book ask quantity",
        ),
    ];

    for (event, expected_field) in cases {
        let directory = TestDir::new();
        let journal_path = directory.join("kraken.journal");
        write_frames(&journal_path, &[JournalRecord::new(1, event)]);
        let cursor_store = cursor_store(&directory);

        assert!(matches!(
            archive_batch(&journal_path, &archive(&directory), &cursor_store, 1),
            Err(KrakenArchiveError::NonFiniteLegacyFloat {
                offset: 0,
                field,
            }) if field == expected_field
        ));
        assert_eq!(cursor_store.load(undated(0)).unwrap(), undated(0));
        assert!(!directory.join("kraken.parquet.cursor").exists());
        assert!(part_files(&directory.join("archive")).is_empty());
    }
}

#[test]
fn duplicate_sequences_have_position_ids_and_normalized_trade_book_status_rows() {
    let directory = TestDir::new();
    let journal_path = directory.join("kraken.journal");
    let events = vec![
        FeedEvent::Trades(TradeUpdate {
            market: MarketKey::future("PI_XBTUSD"),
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
            market: MarketKey::future("PI_ETHUSD"),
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
    ];
    let records: Vec<_> = events
        .iter()
        .cloned()
        .map(|event| JournalRecord::new(9, event))
        .collect();
    let frames = write_frames(&journal_path, &records);
    let offsets = [
        0,
        frames[0].len() as u64,
        (frames[0].len() + frames[1].len()) as u64,
    ];
    let cursor_store = cursor_store(&directory);

    assert_eq!(
        archive_batch(&journal_path, &archive(&directory), &cursor_store, 10).unwrap(),
        3
    );

    let rows = archived_rows(&directory.join("archive"));
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows.iter()
            .map(|row| row.event_id.clone())
            .collect::<Vec<_>>(),
        offsets
            .iter()
            .map(|offset| format!("kraken:journal-offset-{offset}"))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        rows.iter()
            .map(|row| row.venue.as_str())
            .collect::<Vec<_>>(),
        vec!["kraken"; 3]
    );

    assert_eq!(
        (rows[0].dataset.as_str(), rows[0].symbol.as_str()),
        ("trades", "PI_XBTUSD")
    );
    assert_eq!(
        (rows[0].received_at_ms, rows[0].exchange_ts_ms),
        (1_700_000_000_100, Some(1_700_000_000_000))
    );
    assert_eq!(
        (rows[1].dataset.as_str(), rows[1].symbol.as_str()),
        ("book_update", "PI_ETHUSD")
    );
    assert_eq!(
        (rows[1].received_at_ms, rows[1].exchange_ts_ms),
        (1_700_000_001_100, Some(1_700_000_001_000))
    );
    assert_eq!(
        (rows[2].dataset.as_str(), rows[2].symbol.as_str()),
        ("ws_status", "")
    );
    assert_eq!(
        (rows[2].received_at_ms, rows[2].exchange_ts_ms),
        (1_700_000_002_100, None)
    );
    for (row, event) in rows.iter().zip(&events) {
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.payload_json).unwrap(),
            serde_json::to_value(event).unwrap()
        );
    }
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        undated(frames.iter().map(Vec::len).sum::<usize>() as u64)
    );
}

#[test]
fn bounded_calls_restart_at_the_exclusive_frame_offset() {
    let directory = TestDir::new();
    let journal_path = directory.join("kraken.journal");
    let records = [10, 11, 12].map(|timestamp_ms| {
        JournalRecord::new(
            timestamp_ms,
            FeedEvent::Trade {
                symbol: "XBT/EUR".to_owned(),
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
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        undated(frames[0].len() as u64)
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        undated((frames[0].len() + frames[1].len()) as u64)
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
        1
    );
    let final_cursor = undated(frames.iter().map(Vec::len).sum::<usize>() as u64);
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        final_cursor
    );
    assert_eq!(
        archive_batch(&journal_path, &archive, &cursor_store, 1).unwrap(),
        0
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        final_cursor
    );
    assert_eq!(archived_rows(&directory.join("archive")).len(), 3);

    assert!(matches!(
        archive_batch(&journal_path, &archive, &cursor_store, 0),
        Err(KrakenArchiveError::InvalidBatchSize)
    ));
}

#[test]
fn zero_and_oversized_frame_lengths_are_hard_failures() {
    for length in [0_u32, DEFAULT_MAX_FRAME_LEN as u32 + 1] {
        let directory = TestDir::new();
        let journal_path = directory.join("kraken.journal");
        fs::write(&journal_path, length.to_be_bytes()).unwrap();
        let cursor_store = cursor_store(&directory);

        assert!(matches!(
            archive_batch(&journal_path, &archive(&directory), &cursor_store, 1),
            Err(KrakenArchiveError::Frame(FrameReadError::InvalidLength {
                length: actual,
                maximum: DEFAULT_MAX_FRAME_LEN,
            })) if actual == length as usize
        ));
        assert!(!directory.join("kraken.parquet.cursor").exists());
        assert!(part_files(&directory.join("archive")).is_empty());
    }
}

#[test]
fn partial_header_and_payload_tails_never_advance_past_the_last_complete_frame() {
    let complete = JournalRecord::new(
        1,
        FeedEvent::Book {
            symbol: "ETH/EUR".to_owned(),
            bids: vec![(3_200.0, 2.0)],
            asks: vec![(3_201.0, 1.0)],
            timestamp_ms: 1_700_000_000_000,
        },
    );
    let incomplete = encode_record(&JournalRecord::new(
        2,
        FeedEvent::Trade {
            symbol: "ETH/EUR".to_owned(),
            price: 3_200.5,
            quantity: 0.2,
            timestamp_ms: 1_700_000_000_100,
        },
    ))
    .unwrap();

    for tail in [&incomplete[..2], &incomplete[..incomplete.len() - 1]] {
        let directory = TestDir::new();
        let journal_path = directory.join("kraken.journal");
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
        assert_eq!(part_files(&directory.join("archive")).len(), 1);

        assert_eq!(
            archive_batch(&journal_path, &archive, &cursor_store, 10).unwrap(),
            0
        );
        assert_eq!(
            cursor_store.load(ArchiveCursor::default()).unwrap(),
            committed
        );
        assert_eq!(part_files(&directory.join("archive")).len(), 1);
    }
}

#[test]
fn parquet_failure_does_not_publish_the_exclusive_next_offset() {
    let directory = TestDir::new();
    let journal_path = directory.join("kraken.journal");
    write_frames(
        &journal_path,
        &[JournalRecord::new(
            1,
            FeedEvent::Trade {
                symbol: "XBT/EUR".to_owned(),
                price: 60_000.0,
                quantity: 0.1,
                timestamp_ms: 1_700_000_000_000,
            },
        )],
    );
    let cursor_store = cursor_store(&directory);
    let invalid_archive = ParquetArchive::new(
        directory.join("archive"),
        ArchiveConfig {
            compression_level: 3,
            max_row_group_size: 0,
        },
    );

    assert!(matches!(
        archive_batch(&journal_path, &invalid_archive, &cursor_store, 1),
        Err(KrakenArchiveError::Archive(_))
    ));
    assert!(!directory.join("kraken.parquet.cursor").exists());
}

#[test]
fn every_remaining_event_variant_has_stable_archive_semantics() {
    let directory = TestDir::new();
    let journal_path = directory.join("kraken.journal");
    let events = vec![
        FeedEvent::Trade {
            symbol: "XBT/EUR".to_owned(),
            price: 60_000.0,
            quantity: 0.1,
            timestamp_ms: 1_700_000_010_000,
        },
        FeedEvent::Book {
            symbol: "ETH/EUR".to_owned(),
            bids: vec![(3_200.0, 2.0)],
            asks: vec![(3_201.0, 1.0)],
            timestamp_ms: 1_700_000_011_000,
        },
        FeedEvent::SymbolsSnapshot {
            snapshot: RegistrySnapshot::default(),
            received_at_ms: 1_700_000_012_000,
        },
        FeedEvent::SymbolsDiff {
            diff: RegistryDiff::default(),
            received_at_ms: 1_700_000_013_000,
        },
        FeedEvent::Heartbeat(Heartbeat {
            received_at_ms: 1_700_000_014_000,
            exchange_ts_ms: Some(1_700_000_013_900),
        }),
    ];
    let records: Vec<_> = events
        .iter()
        .cloned()
        .enumerate()
        .map(|(sequence, event)| JournalRecord::new(sequence as u64, event))
        .collect();
    write_frames(&journal_path, &records);

    assert_eq!(
        archive_batch(
            &journal_path,
            &archive(&directory),
            &cursor_store(&directory),
            events.len(),
        )
        .unwrap(),
        events.len()
    );

    let rows = archived_rows(&directory.join("archive"));
    let expected = [
        (
            "trade",
            "XBT/EUR",
            1_700_000_010_000,
            Some(1_700_000_010_000),
        ),
        (
            "book",
            "ETH/EUR",
            1_700_000_011_000,
            Some(1_700_000_011_000),
        ),
        ("symbols_snapshot", "", 1_700_000_012_000, None),
        ("symbols_diff", "", 1_700_000_013_000, None),
        ("heartbeat", "", 1_700_000_014_000, Some(1_700_000_013_900)),
    ];
    assert_eq!(rows.len(), expected.len());
    for ((row, event), (dataset, symbol, received_at_ms, exchange_ts_ms)) in
        rows.iter().zip(&events).zip(expected)
    {
        assert_eq!(
            (
                row.dataset.as_str(),
                row.symbol.as_str(),
                row.received_at_ms,
                row.exchange_ts_ms,
            ),
            (dataset, symbol, received_at_ms, exchange_ts_ms)
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.payload_json).unwrap(),
            serde_json::to_value(event).unwrap()
        );
    }
}
