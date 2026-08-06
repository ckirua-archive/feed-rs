use arrow_array::{Array, StringArray, UInt64Array};
use deribit_journal::{encode_named, DEFAULT_MAX_FRAME_LEN};
use deribit_types::{
    FeedEvent, JournalRecord, JournalSource, MarketKey, MidsUpdate, Price, PriceIndexUpdate,
};
use feed_parquet::deribit::{
    archive_batch, archive_batch_until, snapshot_tail, DeribitArchiveError,
};
use feed_parquet::{ArchiveConfig, ArchiveCursor, ArchiveRow, CursorStore, ParquetArchive};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const EPOCH_DAY: u32 = 20_670;
const RECEIVED_AT_MS: u64 = 1_775_001_600_000;
static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-deribit-test-{}-{sequence}",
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

fn journal_path(root: &Path, source: JournalSource) -> PathBuf {
    root.join("2026-08-05").join(source.file_name())
}

fn append_payload(root: &Path, source: JournalSource, payload: &[u8]) -> (u64, u64) {
    let path = journal_path(root, source);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    let start = file.metadata().unwrap().len();
    file.write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    file.write_all(payload).unwrap();
    file.flush().unwrap();
    (start, start + 4 + payload.len() as u64)
}

fn append_record<T: Serialize>(root: &Path, source: JournalSource, record: &T) -> (u64, u64) {
    let payload = encode_named(record, DEFAULT_MAX_FRAME_LEN).unwrap();
    append_payload(root, source, &payload)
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

fn read_all_rows(root: &Path) -> Vec<ArchiveRow> {
    let mut rows = Vec::new();
    for path in part_files(root) {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .with_batch_size(2)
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
    rows.sort_by(|left, right| left.event_id.cmp(&right.event_id));
    rows
}

fn cursor(offset: u64) -> ArchiveCursor {
    ArchiveCursor {
        day: Some(EPOCH_DAY),
        offset,
    }
}

fn mids_event(received_at_ms: u64, mid: i128) -> FeedEvent {
    FeedEvent::Mids(MidsUpdate {
        market: MarketKey::btc_perpetual(),
        mid: Price::new(mid, 1),
        exchange_ts_ms: Some(received_at_ms - 7),
        received_at_ms,
    })
}

#[test]
fn maps_multiple_deribit_datasets_and_full_event_payloads() {
    let directory = TestDir::new();
    let journal_root = directory.join("journal");
    let archive_root = directory.join("archive");
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());

    let mids = mids_event(RECEIVED_AT_MS, 1_234_567);
    let mids_record = JournalRecord::from_event(mids.clone());
    let (_, mids_end) = append_record(&journal_root, JournalSource::Mids, &mids_record);
    let mids_cursor = CursorStore::new(directory.join("mids-cursor.json"));
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &mids_cursor,
            8,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        mids_cursor.load(ArchiveCursor::default()).unwrap(),
        cursor(mids_end)
    );

    let price_index = FeedEvent::PriceIndex(PriceIndexUpdate {
        index_name: "btc_usd".to_owned(),
        price: Price::new(6_543_210, 2),
        exchange_ts_ms: None,
        received_at_ms: RECEIVED_AT_MS + 1,
    });
    let price_record = JournalRecord::from_event(price_index.clone());
    let (_, price_end) = append_record(&journal_root, JournalSource::PriceIndex, &price_record);
    let price_cursor = CursorStore::new(directory.join("price-cursor.json"));
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::PriceIndex,
            &archive,
            &price_cursor,
            8,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        price_cursor.load(ArchiveCursor::default()).unwrap(),
        cursor(price_end)
    );

    let rows = read_all_rows(&archive_root);
    assert_eq!(rows.len(), 2);
    let mids_row = rows.iter().find(|row| row.dataset == "mids").unwrap();
    assert_eq!(
        mids_row.event_id,
        "deribit:feed-mids:00020670:0000000000000000"
    );
    assert_eq!(mids_row.venue, "deribit");
    assert_eq!(mids_row.symbol, "future:BTC-PERPETUAL");
    assert_eq!(mids_row.received_at_ms, RECEIVED_AT_MS);
    assert_eq!(mids_row.exchange_ts_ms, Some(RECEIVED_AT_MS - 7));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&mids_row.payload_json).unwrap(),
        serde_json::to_value(&mids).unwrap()
    );

    let price_row = rows
        .iter()
        .find(|row| row.dataset == "price-index")
        .unwrap();
    assert_eq!(
        price_row.event_id,
        "deribit:feed-price-index:00020670:0000000000000000"
    );
    assert_eq!(price_row.symbol, "");
    assert_eq!(price_row.received_at_ms, RECEIVED_AT_MS + 1);
    assert_eq!(price_row.exchange_ts_ms, None);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&price_row.payload_json).unwrap(),
        serde_json::to_value(&price_index).unwrap()
    );
}

#[test]
fn bounded_replay_retry_reuses_parts_and_does_not_duplicate_rows() {
    let directory = TestDir::new();
    let journal_root = directory.join("journal");
    let archive_root = directory.join("archive");
    let cursor_path = directory.join("cursor.json");
    let cursor_store = CursorStore::new(&cursor_path);
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());

    let first = JournalRecord::from_event(mids_event(RECEIVED_AT_MS, 10));
    let second = JournalRecord::from_event(mids_event(RECEIVED_AT_MS + 1, 20));
    let third = JournalRecord::from_event(mids_event(RECEIVED_AT_MS + 2, 30));
    let (_, first_end) = append_record(&journal_root, JournalSource::Mids, &first);
    let (second_start, second_end) = append_record(&journal_root, JournalSource::Mids, &second);
    let (third_start, third_end) = append_record(&journal_root, JournalSource::Mids, &third);
    assert_eq!(second_start, first_end);
    assert_eq!(third_start, second_end);

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            2,
        )
        .unwrap(),
        2
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(second_end)
    );
    let original_parts = part_files(&archive_root);
    assert_eq!(original_parts.len(), 1);
    let original_bytes = fs::read(&original_parts[0]).unwrap();

    fs::remove_file(&cursor_path).unwrap();
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            2,
        )
        .unwrap(),
        2
    );
    assert_eq!(part_files(&archive_root), original_parts);
    assert_eq!(fs::read(&original_parts[0]).unwrap(), original_bytes);
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(second_end)
    );

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            2,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(third_end)
    );
    let rows = read_all_rows(&archive_root);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows.into_iter().map(|row| row.event_id).collect::<Vec<_>>(),
        vec![
            "deribit:feed-mids:00020670:0000000000000000".to_owned(),
            format!("deribit:feed-mids:00020670:{second_start:016x}"),
            format!("deribit:feed-mids:00020670:{third_start:016x}"),
        ]
    );
}

#[test]
fn fixed_boundary_excludes_frames_appended_before_a_spare_capacity_call() {
    let directory = TestDir::new();
    let journal_root = directory.join("journal");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());

    let first = JournalRecord::from_event(mids_event(RECEIVED_AT_MS, 10));
    let second = JournalRecord::from_event(mids_event(RECEIVED_AT_MS + 1, 20));
    let later = JournalRecord::from_event(mids_event(RECEIVED_AT_MS + 2, 30));
    append_record(&journal_root, JournalSource::Mids, &first);
    let boundary = snapshot_tail(&journal_root, JournalSource::Mids).unwrap();

    append_record(&journal_root, JournalSource::Mids, &second);
    let later_payload = encode_named(&later, DEFAULT_MAX_FRAME_LEN).unwrap();
    let later_path = journal_root
        .join("2026-08-06")
        .join(JournalSource::Mids.file_name());
    fs::create_dir_all(later_path.parent().unwrap()).unwrap();
    let mut later_bytes = Vec::new();
    later_bytes.extend_from_slice(&(later_payload.len() as u32).to_be_bytes());
    later_bytes.extend_from_slice(&later_payload);
    fs::write(later_path, &later_bytes).unwrap();

    assert_eq!(
        archive_batch_until(
            &journal_root,
            JournalSource::Mids,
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
    assert_eq!(read_all_rows(&archive_root).len(), 1);

    assert_eq!(
        archive_batch_until(
            &journal_root,
            JournalSource::Mids,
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
    assert_eq!(read_all_rows(&archive_root).len(), 1);

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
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
            day: Some(EPOCH_DAY + 1),
            offset: later_bytes.len() as u64,
        }
    );
    assert_eq!(read_all_rows(&archive_root).len(), 3);
}

#[test]
fn incomplete_final_frame_is_not_archived_or_acknowledged_until_completed() {
    let directory = TestDir::new();
    let journal_root = directory.join("journal");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());

    let complete = JournalRecord::from_event(mids_event(RECEIVED_AT_MS, 10));
    let (_, complete_end) = append_record(&journal_root, JournalSource::Mids, &complete);
    let final_record = JournalRecord::from_event(mids_event(RECEIVED_AT_MS + 1, 20));
    let final_payload = encode_named(&final_record, DEFAULT_MAX_FRAME_LEN).unwrap();
    let split = final_payload.len() / 2;
    let path = journal_path(&journal_root, JournalSource::Mids);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&(final_payload.len() as u32).to_be_bytes())
        .unwrap();
    file.write_all(&final_payload[..split]).unwrap();
    file.flush().unwrap();

    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            8,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(complete_end)
    );
    let parts_before_eof = part_files(&archive_root);
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            8,
        )
        .unwrap(),
        0
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(complete_end)
    );
    assert_eq!(part_files(&archive_root), parts_before_eof);

    file.write_all(&final_payload[split..]).unwrap();
    file.flush().unwrap();
    drop(file);
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            8,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(complete_end + 4 + final_payload.len() as u64)
    );
    assert_eq!(read_all_rows(&archive_root).len(), 2);
}

#[test]
fn torn_day_blocks_later_days_without_advancing_past_the_gap_and_tail_is_snapshotted() {
    let directory = TestDir::new();
    let journal_root = directory.join("journal");
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());

    let complete = JournalRecord::from_event(mids_event(RECEIVED_AT_MS, 10));
    let (_, complete_end) = append_record(&journal_root, JournalSource::Mids, &complete);
    let torn = JournalRecord::from_event(mids_event(RECEIVED_AT_MS + 1, 20));
    let torn_payload = encode_named(&torn, DEFAULT_MAX_FRAME_LEN).unwrap();
    let path = journal_path(&journal_root, JournalSource::Mids);
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(&(torn_payload.len() as u32).to_be_bytes())
        .unwrap();
    file.write_all(&torn_payload[..torn_payload.len() / 2])
        .unwrap();
    file.flush().unwrap();
    drop(file);

    let later = JournalRecord::from_event(mids_event(RECEIVED_AT_MS + 2, 30));
    let later_payload = encode_named(&later, DEFAULT_MAX_FRAME_LEN).unwrap();
    let later_path = journal_root
        .join("2026-08-06")
        .join(JournalSource::Mids.file_name());
    fs::create_dir_all(later_path.parent().unwrap()).unwrap();
    let mut later_bytes = Vec::new();
    later_bytes.extend_from_slice(&(later_payload.len() as u32).to_be_bytes());
    later_bytes.extend_from_slice(&later_payload);
    fs::write(later_path, &later_bytes).unwrap();

    assert_eq!(
        snapshot_tail(&journal_root, JournalSource::Mids).unwrap(),
        ArchiveCursor {
            day: Some(EPOCH_DAY + 1),
            offset: later_bytes.len() as u64,
        }
    );
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            8,
        )
        .unwrap(),
        1
    );
    let stopped = cursor(complete_end);
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        stopped
    );
    assert_eq!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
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
    let rows = read_all_rows(&archive_root);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].event_id,
        "deribit:feed-mids:00020670:0000000000000000"
    );
}

#[test]
fn invalid_batch_decode_and_mislabeled_records_leave_cursor_unmoved() {
    let directory = TestDir::new();
    let journal_root = directory.join("journal");
    let archive_root = directory.join("archive");
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let cursor_store = CursorStore::new(directory.join("cursor.json"));

    assert!(matches!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            0,
        ),
        Err(DeribitArchiveError::InvalidBatchSize)
    ));
    append_payload(&journal_root, JournalSource::Mids, &[0xc1]);
    assert!(matches!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            1,
        ),
        Err(DeribitArchiveError::Decode(_))
    ));
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );

    fs::remove_file(journal_path(&journal_root, JournalSource::Mids)).unwrap();
    let wrong_source = JournalRecord::new(
        RECEIVED_AT_MS,
        None,
        JournalSource::Mids,
        None,
        FeedEvent::PriceIndex(PriceIndexUpdate {
            index_name: "btc_usd".to_owned(),
            price: Price::new(1, 0),
            exchange_ts_ms: None,
            received_at_ms: RECEIVED_AT_MS,
        }),
    );
    append_record(&journal_root, JournalSource::Mids, &wrong_source);
    assert!(matches!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            1,
        ),
        Err(DeribitArchiveError::SourceMismatch {
            expected: JournalSource::Mids,
            actual: JournalSource::PriceIndex,
        })
    ));
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
    assert!(part_files(&archive_root).is_empty());

    fs::remove_file(journal_path(&journal_root, JournalSource::Mids)).unwrap();
    let envelope_mismatch = JournalRecord::from_event(FeedEvent::PriceIndex(PriceIndexUpdate {
        index_name: "btc_usd".to_owned(),
        price: Price::new(2, 0),
        exchange_ts_ms: None,
        received_at_ms: RECEIVED_AT_MS + 1,
    }));
    append_record(&journal_root, JournalSource::Mids, &envelope_mismatch);
    assert!(matches!(
        archive_batch(
            &journal_root,
            JournalSource::Mids,
            &archive,
            &cursor_store,
            1,
        ),
        Err(DeribitArchiveError::SourceMismatch {
            expected: JournalSource::Mids,
            actual: JournalSource::PriceIndex,
        })
    ));
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
    assert!(part_files(&archive_root).is_empty());
}
