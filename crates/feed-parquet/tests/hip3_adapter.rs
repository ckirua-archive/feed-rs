use arrow_array::{Array, StringArray, UInt64Array};
use chrono::{TimeZone, Utc};
use feed_parquet::hip3::{archive_batch, archive_batch_until, snapshot_tail, Hip3ArchiveError};
use feed_parquet::{ArchiveConfig, ArchiveCursor, ArchiveRow, CursorStore, ParquetArchive};
use hip3_journal::{encode_named, DEFAULT_MAX_FRAME_LEN};
use hip3_types::{
    BookLevel, FeedEvent, FixedPoint, JournalRecord, JournalSource, L2BookDiff, L2BookSnapshot,
    MarketKey, MidsUpdate,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-hip3-{label}-{}-{sequence}",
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

fn timestamp(hour: u32, minute: u32) -> u64 {
    Utc.with_ymd_and_hms(2026, 8, 5, hour, minute, 0)
        .single()
        .unwrap()
        .timestamp_millis() as u64
}

fn level(price: i128, size: i128) -> BookLevel {
    BookLevel {
        price: FixedPoint::new(price, 2),
        size: FixedPoint::new(size, 3),
    }
}

fn book_records() -> Vec<JournalRecord<FeedEvent>> {
    let market = MarketKey::hip3_perp("xyz", "TSLA");
    vec![
        JournalRecord::from_event(FeedEvent::L2BookSnapshot(L2BookSnapshot {
            market: market.clone(),
            bids: vec![level(12_345, 1_000)],
            asks: vec![level(12_350, 2_000)],
            sequence: Some(40),
            exchange_ts_ms: Some(timestamp(14, 0) - 7),
            received_at_ms: timestamp(14, 0),
        })),
        JournalRecord::from_event(FeedEvent::L2BookDiff(L2BookDiff {
            market: market.clone(),
            base_sequence: 40,
            sequence: 41,
            bids: vec![level(12_346, 1_500)],
            asks: Vec::new(),
            exchange_ts_ms: None,
            received_at_ms: timestamp(14, 1),
        })),
        JournalRecord::from_event(FeedEvent::L2BookSnapshot(L2BookSnapshot {
            market,
            bids: vec![level(12_347, 1_250)],
            asks: vec![level(12_351, 1_750)],
            sequence: Some(42),
            exchange_ts_ms: Some(timestamp(14, 2) - 4),
            received_at_ms: timestamp(14, 2),
        })),
    ]
}

fn append_frame(bytes: &mut Vec<u8>, record: &JournalRecord<FeedEvent>) -> (u64, usize) {
    let offset = bytes.len() as u64;
    let payload = encode_named(record, DEFAULT_MAX_FRAME_LEN).unwrap();
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&payload);
    (offset, payload.len())
}

fn write_book_journal(
    root: &Path,
    records: &[JournalRecord<FeedEvent>],
    incomplete: &JournalRecord<FeedEvent>,
) -> Vec<(u64, usize)> {
    let day_directory = root.join("2026-08-05");
    fs::create_dir_all(&day_directory).unwrap();
    let mut bytes = Vec::new();
    let frames = records
        .iter()
        .map(|record| append_frame(&mut bytes, record))
        .collect::<Vec<_>>();

    let payload = encode_named(incomplete, DEFAULT_MAX_FRAME_LEN).unwrap();
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&payload[..payload.len() / 2]);
    fs::write(day_directory.join(JournalSource::Books.file_name()), bytes).unwrap();
    frames
}

fn part_files(root: &Path) -> Vec<PathBuf> {
    fn visit(directory: &Path, output: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, output);
            } else if path.extension().and_then(|value| value.to_str()) == Some("parquet") {
                output.push(path);
            }
        }
    }

    let mut output = Vec::new();
    if root.exists() {
        visit(root, &mut output);
    }
    output.sort();
    output
}

fn read_rows(paths: &[PathBuf]) -> Vec<ArchiveRow> {
    let mut rows = Vec::new();
    for path in paths {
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
                    exchange_ts_ms: if exchange_ts.is_null(index) {
                        None
                    } else {
                        Some(exchange_ts.value(index))
                    },
                    payload_json: payloads.value(index).to_owned(),
                });
            }
        }
    }
    rows.sort_by_key(|row| row.received_at_ms);
    rows
}

#[test]
fn bounded_replay_archives_complete_frames_once_and_ignores_partial_tail() {
    let temp = TestDir::new("bounded");
    let journal_root = temp.join("journal");
    let archive_root = temp.join("archive");
    let cursor_store = CursorStore::new(temp.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let records = book_records();
    let incomplete = JournalRecord::from_event(FeedEvent::L2BookDiff(L2BookDiff {
        market: MarketKey::hip3_perp("xyz", "TSLA"),
        base_sequence: 42,
        sequence: 43,
        bids: Vec::new(),
        asks: vec![level(12_352, 500)],
        exchange_ts_ms: Some(timestamp(14, 3) - 2),
        received_at_ms: timestamp(14, 3),
    }));
    let frames = write_book_journal(&journal_root, &records, &incomplete);
    let day = (timestamp(0, 0) / 86_400_000) as u32;

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            2
        )
        .unwrap(),
        2
    );
    let second_end = frames[1].0 + 4 + frames[1].1 as u64;
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor {
            day: Some(day),
            offset: second_end,
        }
    );
    assert_eq!(part_files(&archive_root).len(), 1);

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            2
        )
        .unwrap(),
        1
    );
    let final_end = frames[2].0 + 4 + frames[2].1 as u64;
    let final_cursor = ArchiveCursor {
        day: Some(day),
        offset: final_end,
    };
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        final_cursor
    );

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            2
        )
        .unwrap(),
        0
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        final_cursor
    );

    let paths = part_files(&archive_root);
    assert_eq!(paths.len(), 2);
    assert!(paths.iter().all(|path| {
        let path = path.to_string_lossy();
        path.contains("venue=hip3")
            && path.contains("dataset=books")
            && path.contains("date=2026-08-05")
            && path.contains("hour=14")
    }));

    let rows = read_rows(&paths);
    assert_eq!(rows.len(), records.len());
    assert_eq!(
        rows.iter()
            .map(|row| row.event_id.as_str())
            .collect::<BTreeSet<_>>()
            .len(),
        records.len()
    );
    for (index, ((offset, _), record)) in frames.iter().zip(&records).enumerate() {
        let row = &rows[index];
        assert_eq!(
            row.event_id,
            format!("hip3:feed-books:{day:08}:{offset:016x}")
        );
        assert_eq!(row.venue, "hip3");
        assert_eq!(row.dataset, "books");
        assert_eq!(row.symbol, "perp:xyz:TSLA");
        assert_eq!(row.received_at_ms, record.received_at_ms);
        assert_eq!(row.exchange_ts_ms, record.exchange_ts_ms);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.payload_json).unwrap(),
            serde_json::to_value(&record.payload).unwrap()
        );
    }
}

#[test]
fn fixed_boundary_excludes_frames_appended_before_a_spare_capacity_call() {
    let temp = TestDir::new("fixed-boundary");
    let journal_root = temp.join("journal");
    let archive_root = temp.join("archive");
    let cursor_store = CursorStore::new(temp.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let records = book_records();
    let day = (timestamp(0, 0) / 86_400_000) as u32;

    let day_directory = journal_root.join("2026-08-05");
    fs::create_dir_all(&day_directory).unwrap();
    let day_path = day_directory.join(JournalSource::Books.file_name());
    let mut day_bytes = Vec::new();
    append_frame(&mut day_bytes, &records[0]);
    fs::write(&day_path, &day_bytes).unwrap();
    let boundary = snapshot_tail(&journal_root, JournalSource::Books).unwrap();

    append_frame(&mut day_bytes, &records[1]);
    fs::write(&day_path, &day_bytes).unwrap();
    let later_directory = journal_root.join("2026-08-06");
    fs::create_dir_all(&later_directory).unwrap();
    let mut later_bytes = Vec::new();
    append_frame(&mut later_bytes, &records[2]);
    fs::write(
        later_directory.join(JournalSource::Books.file_name()),
        &later_bytes,
    )
    .unwrap();

    assert_eq!(
        archive_batch_until(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            8,
            boundary,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        boundary
    );
    assert_eq!(read_rows(&part_files(&archive_root)).len(), 1);

    assert_eq!(
        archive_batch_until(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            8,
            boundary,
        )
        .unwrap(),
        0
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        boundary
    );
    assert_eq!(read_rows(&part_files(&archive_root)).len(), 1);

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            8,
        )
        .unwrap(),
        2
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor {
            day: Some(day + 1),
            offset: later_bytes.len() as u64,
        }
    );
    assert_eq!(read_rows(&part_files(&archive_root)).len(), 3);
}

#[test]
fn torn_day_blocks_later_days_without_advancing_past_the_gap_and_tail_is_snapshotted() {
    let temp = TestDir::new("torn-day");
    let journal_root = temp.join("journal");
    let archive_root = temp.join("archive");
    let cursor_store = CursorStore::new(temp.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let records = book_records();
    let first_day_frames = write_book_journal(&journal_root, &records[..1], &records[1]);
    let first_day = (timestamp(0, 0) / 86_400_000) as u32;
    let first_day_end = first_day_frames[0].0 + 4 + first_day_frames[0].1 as u64;

    let later_directory = journal_root.join("2026-08-06");
    fs::create_dir_all(&later_directory).unwrap();
    let mut later_bytes = Vec::new();
    append_frame(&mut later_bytes, &records[2]);
    fs::write(
        later_directory.join(JournalSource::Books.file_name()),
        &later_bytes,
    )
    .unwrap();

    assert_eq!(
        snapshot_tail(&journal_root, JournalSource::Books).unwrap(),
        ArchiveCursor {
            day: Some(first_day + 1),
            offset: later_bytes.len() as u64,
        }
    );
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            8,
        )
        .unwrap(),
        1
    );
    let stopped = ArchiveCursor {
        day: Some(first_day),
        offset: first_day_end,
    };
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        stopped
    );
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Books,
            &archive,
            &cursor_store,
            8,
        )
        .unwrap(),
        0
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        stopped
    );
    let rows = read_rows(&part_files(&archive_root));
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].event_id,
        format!("hip3:feed-books:{first_day:08}:0000000000000000")
    );
}

#[test]
fn malformed_or_mislabeled_frames_are_hard_errors_without_cursor_movement() {
    let malformed = TestDir::new("malformed");
    let malformed_journal = malformed.join("journal/2026-08-05");
    fs::create_dir_all(&malformed_journal).unwrap();
    fs::write(
        malformed_journal.join(JournalSource::Books.file_name()),
        [0, 0, 0, 1, 0xc1],
    )
    .unwrap();
    let malformed_cursor = CursorStore::new(malformed.join("cursor.json"));
    let malformed_archive =
        ParquetArchive::new(malformed.join("archive"), ArchiveConfig::default());
    assert!(matches!(
        archive_batch(
            malformed.join("journal"),
            JournalSource::Books,
            &malformed_archive,
            &malformed_cursor,
            1
        ),
        Err(Hip3ArchiveError::Decode { .. })
    ));
    assert_eq!(
        malformed_cursor.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
    assert!(part_files(&malformed.join("archive")).is_empty());

    let mismatch = TestDir::new("payload-source-mismatch");
    let mismatch_journal = mismatch.join("journal/2026-08-05");
    fs::create_dir_all(&mismatch_journal).unwrap();
    let market = MarketKey::hip3_perp("xyz", "TSLA");
    let record = JournalRecord::new(
        timestamp(15, 0),
        None,
        JournalSource::Books,
        Some(market.clone()),
        FeedEvent::Mids(MidsUpdate {
            market,
            mid: FixedPoint::new(12_345, 2),
            exchange_ts_ms: None,
            received_at_ms: timestamp(15, 0),
        }),
    );
    let mut bytes = Vec::new();
    append_frame(&mut bytes, &record);
    fs::write(
        mismatch_journal.join(JournalSource::Books.file_name()),
        bytes,
    )
    .unwrap();
    let mismatch_cursor = CursorStore::new(mismatch.join("cursor.json"));
    let mismatch_archive = ParquetArchive::new(mismatch.join("archive"), ArchiveConfig::default());
    assert!(matches!(
        archive_batch(
            mismatch.join("journal"),
            JournalSource::Books,
            &mismatch_archive,
            &mismatch_cursor,
            1
        ),
        Err(Hip3ArchiveError::SourceMismatch {
            expected: JournalSource::Books,
            actual: JournalSource::Mids,
            ..
        })
    ));
    assert_eq!(
        mismatch_cursor.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
    assert!(part_files(&mismatch.join("archive")).is_empty());

    fs::remove_file(mismatch_journal.join(JournalSource::Books.file_name())).unwrap();
    let envelope_mismatch = JournalRecord::new(
        timestamp(15, 1),
        None,
        JournalSource::Trades,
        Some(MarketKey::hip3_perp("xyz", "TSLA")),
        book_records().remove(0).payload,
    );
    let mut bytes = Vec::new();
    append_frame(&mut bytes, &envelope_mismatch);
    fs::write(
        mismatch_journal.join(JournalSource::Books.file_name()),
        bytes,
    )
    .unwrap();
    assert!(matches!(
        archive_batch(
            mismatch.join("journal"),
            JournalSource::Books,
            &mismatch_archive,
            &mismatch_cursor,
            1
        ),
        Err(Hip3ArchiveError::SourceMismatch {
            expected: JournalSource::Books,
            actual: JournalSource::Trades,
            ..
        })
    ));
    assert_eq!(
        mismatch_cursor.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
    assert!(part_files(&mismatch.join("archive")).is_empty());
    assert!(matches!(
        archive_batch(
            mismatch.join("journal"),
            JournalSource::Books,
            &mismatch_archive,
            &mismatch_cursor,
            0
        ),
        Err(Hip3ArchiveError::InvalidBatchSize)
    ));
}
