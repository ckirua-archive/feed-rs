use arrow_array::{Array, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use chrono::{TimeZone, Utc};
use feed_parquet::{
    ArchiveBatch, ArchiveConfig, ArchiveCursor, ArchiveError, ArchiveRow, CursorStore,
    InventoryError, InventoryEvent, InventoryStore, ParquetArchive, PartIdentity,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-archive-test-{}-{sequence}",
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

fn cursor(offset: u64) -> ArchiveCursor {
    ArchiveCursor {
        day: Some(20260805),
        offset,
    }
}

fn timestamp(hour: u32, minute: u32) -> u64 {
    Utc.with_ymd_and_hms(2026, 8, 5, hour, minute, 0)
        .single()
        .unwrap()
        .timestamp_millis() as u64
}

fn row(event_id: &str, hour: u32, exchange_ts_ms: Option<u64>) -> ArchiveRow {
    ArchiveRow {
        event_id: event_id.to_owned(),
        venue: "okx".to_owned(),
        dataset: "trades".to_owned(),
        symbol: "BTC-USDT".to_owned(),
        received_at_ms: timestamp(hour, 30),
        exchange_ts_ms,
        payload_json: format!(r#"{{"event":"{event_id}"}}"#),
    }
}

fn batch(rows: Vec<ArchiveRow>) -> ArchiveBatch {
    ArchiveBatch {
        source: "journal-a".to_owned(),
        start: cursor(10),
        end: cursor(20),
        rows,
    }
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

fn archive_relative_path(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap()
        .iter()
        .map(|component| component.to_str().unwrap())
        .collect::<Vec<_>>()
        .join("/")
}

fn sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    const LOWER_HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        encoded.push(char::from(LOWER_HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(LOWER_HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

fn read_rows(path: &Path) -> (Schema, Vec<ArchiveRow>) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let schema = builder.schema().as_ref().clone();
    let reader = builder.with_batch_size(2).build().unwrap();
    let mut rows = Vec::new();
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
    (schema, rows)
}

fn expected_schema() -> Schema {
    Schema::new(vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("dataset", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("received_at_ms", DataType::UInt64, false),
        Field::new("exchange_ts_ms", DataType::UInt64, true),
        Field::new("payload_json", DataType::Utf8, false),
    ])
}

#[test]
fn native_arrow_reader_observes_canonical_schema_and_null_exchange_timestamp() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let expected = row("event-null", 0, None);

    ParquetArchive::new(&archive_root, ArchiveConfig::default())
        .commit_batch(&cursor_store, batch(vec![expected.clone()]))
        .unwrap();

    let parts = part_files(&archive_root);
    assert_eq!(parts.len(), 1);
    let (schema, actual) = read_rows(&parts[0]);
    assert_eq!(schema, expected_schema());
    assert_eq!(actual, vec![expected]);
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(20)
    );
}

#[test]
fn one_batch_is_partitioned_by_utc_hour_without_reordering_each_partition() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let hour_one_first = row("hour-one-first", 1, Some(timestamp(1, 29)));
    let hour_zero = row("hour-zero", 0, Some(timestamp(0, 29)));
    let hour_one_second = row("hour-one-second", 1, Some(timestamp(1, 31)));

    ParquetArchive::new(
        &archive_root,
        ArchiveConfig {
            compression_level: 3,
            max_row_group_size: 1,
        },
    )
    .commit_batch(
        &cursor_store,
        batch(vec![
            hour_one_first.clone(),
            hour_zero.clone(),
            hour_one_second.clone(),
        ]),
    )
    .unwrap();

    let parts = part_files(&archive_root);
    assert_eq!(parts.len(), 2);
    assert!(parts.iter().all(|path| {
        let path = path.to_string_lossy();
        path.contains("venue=okx")
            && path.contains("dataset=trades")
            && path.contains("date=2026-08-05")
    }));
    let hour_zero_path = parts
        .iter()
        .find(|path| path.to_string_lossy().contains("hour=00"))
        .unwrap();
    let hour_one_path = parts
        .iter()
        .find(|path| path.to_string_lossy().contains("hour=01"))
        .unwrap();
    assert_eq!(read_rows(hour_zero_path).1, vec![hour_zero]);
    assert_eq!(
        read_rows(hour_one_path).1,
        vec![hour_one_first, hour_one_second]
    );
    let metadata =
        ParquetRecordBatchReaderBuilder::try_new(File::open(hour_one_path).unwrap()).unwrap();
    assert_eq!(metadata.metadata().num_row_groups(), 2);

    let state = InventoryStore::new(&archive_root).load().unwrap();
    assert_eq!(state.local_parts.len(), 2);
    let mut expected_relative_paths = Vec::new();
    for path in &parts {
        let relative_path = archive_relative_path(&archive_root, path);
        let publication = state.local_parts.get(&relative_path).unwrap();
        let physical_bytes = fs::read(path).unwrap();
        assert_eq!(publication.part.relative_path, relative_path);
        assert_eq!(publication.part.sha256, sha256(&physical_bytes));
        assert_eq!(publication.part.bytes, physical_bytes.len() as u64);
        assert_eq!(publication.part.rows, read_rows(path).1.len() as u64);
        assert_eq!(publication.part.venue, "okx");
        assert_eq!(publication.part.dataset, "trades");
        assert_eq!(publication.part.date, "2026-08-05");
        assert_eq!(publication.part.source, "journal-a");
        assert_eq!(publication.part.start, cursor(10));
        assert_eq!(publication.part.end, cursor(20));
        expected_relative_paths.push(relative_path);
    }
    expected_relative_paths.sort();
    assert_eq!(state.completed_intervals.len(), 1);
    let interval = &state.completed_intervals[0];
    assert_eq!(interval.part_relative_paths, expected_relative_paths);
    let manifest_path = archive_root.join(&interval.compact_manifest_relative_path);
    assert!(manifest_path.is_file());
    assert_eq!(
        interval.compact_manifest_sha256,
        sha256(&fs::read(manifest_path).unwrap())
    );
}

#[test]
fn retry_validates_and_reuses_the_same_immutable_part() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let input = batch(vec![row("same-event", 0, Some(timestamp(0, 29)))]);

    archive.commit_batch(&cursor_store, input.clone()).unwrap();
    let first_path = part_files(&archive_root);
    let first_bytes = fs::read(&first_path[0]).unwrap();
    archive.commit_batch(&cursor_store, input).unwrap();

    let second_path = part_files(&archive_root);
    assert_eq!(second_path, first_path);
    assert_eq!(fs::read(&second_path[0]).unwrap(), first_bytes);
}

#[test]
fn inventory_conflict_keeps_cursor_behind_and_repair_retry_is_idempotent() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let inventory = InventoryStore::new(&archive_root);
    let relative_path = concat!(
        "venue=okx/dataset=trades/date=2026-08-05/hour=00/",
        "part-journal-a-d20260805-o10-d20260805-o20-00000.parquet"
    )
    .to_owned();
    inventory
        .append(&InventoryEvent::LocalPartPublished {
            part: PartIdentity {
                relative_path,
                sha256: "0".repeat(64),
                bytes: 1,
                rows: 1,
                venue: "okx".to_owned(),
                dataset: "trades".to_owned(),
                date: "2026-08-05".to_owned(),
                hour: 0,
                source: "journal-a".to_owned(),
                start: cursor(10),
                end: cursor(20),
            },
            published_at_ms: 1,
        })
        .unwrap();
    let expected = row("inventory-conflict", 0, None);
    let input = batch(vec![expected.clone()]);

    let error = archive
        .commit_batch(&cursor_store, input.clone())
        .unwrap_err();
    assert!(matches!(
        error,
        ArchiveError::Inventory(InventoryError::ConflictingPart { .. })
    ));
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
    let published = part_files(&archive_root);
    assert_eq!(published.len(), 1);
    assert_eq!(read_rows(&published[0]).1, vec![expected.clone()]);
    let parquet_bytes = fs::read(&published[0]).unwrap();

    fs::remove_file(inventory.path()).unwrap();
    archive.commit_batch(&cursor_store, input.clone()).unwrap();
    let repaired_inventory = fs::read(inventory.path()).unwrap();
    archive.commit_batch(&cursor_store, input).unwrap();

    assert_eq!(fs::read(inventory.path()).unwrap(), repaired_inventory);
    assert_eq!(part_files(&archive_root), published);
    assert_eq!(fs::read(&published[0]).unwrap(), parquet_bytes);
    assert_eq!(read_rows(&published[0]).1, vec![expected]);
    let state = inventory.load().unwrap();
    assert_eq!(state.local_parts.len(), 1);
    assert_eq!(state.completed_intervals.len(), 1);
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(20)
    );
}

#[test]
fn malformed_or_torn_inventory_keeps_cursor_behind_until_repaired() {
    let corruptions: [&[u8]; 2] = [b"{not-json}\n", b"{\"version\":1"];
    for corruption in corruptions {
        let directory = TestDir::new();
        let archive_root = directory.join("archive");
        let cursor_store = CursorStore::new(directory.join("cursor.json"));
        let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
        let inventory = InventoryStore::new(&archive_root);
        fs::create_dir_all(&archive_root).unwrap();
        fs::write(inventory.path(), corruption).unwrap();
        let expected = row("corrupt-inventory", 0, None);
        let input = batch(vec![expected.clone()]);

        let error = archive
            .commit_batch(&cursor_store, input.clone())
            .unwrap_err();
        assert!(
            matches!(
                &error,
                ArchiveError::Inventory(InventoryError::MalformedLine { .. })
            ) || matches!(
                &error,
                ArchiveError::Inventory(InventoryError::TornLine { .. })
            )
        );
        assert_eq!(
            cursor_store.load(ArchiveCursor::default()).unwrap(),
            ArchiveCursor::default()
        );
        let published = part_files(&archive_root);
        assert_eq!(published.len(), 1);
        assert_eq!(read_rows(&published[0]).1, vec![expected.clone()]);
        let parquet_bytes = fs::read(&published[0]).unwrap();

        fs::write(inventory.path(), b"").unwrap();
        archive.commit_batch(&cursor_store, input.clone()).unwrap();
        let repaired_inventory = fs::read(inventory.path()).unwrap();
        archive.commit_batch(&cursor_store, input).unwrap();

        assert_eq!(fs::read(inventory.path()).unwrap(), repaired_inventory);
        assert_eq!(part_files(&archive_root), published);
        assert_eq!(fs::read(&published[0]).unwrap(), parquet_bytes);
        assert_eq!(read_rows(&published[0]).1, vec![expected]);
        let state = inventory.load().unwrap();
        assert_eq!(state.local_parts.len(), 1);
        assert_eq!(state.completed_intervals.len(), 1);
        assert_eq!(
            cursor_store.load(ArchiveCursor::default()).unwrap(),
            cursor(20)
        );
    }
}

#[test]
fn conflicting_preexisting_deterministic_part_is_a_hard_error() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let original = row("same-event-id", 0, None);
    archive
        .commit_batch(&cursor_store, batch(vec![original.clone()]))
        .unwrap();

    let mut conflicting = original.clone();
    conflicting.payload_json = r#"{"event":"altered"}"#.to_owned();
    let conflict_cursor = CursorStore::new(directory.join("conflict-cursor.json"));
    let error = archive
        .commit_batch(&conflict_cursor, batch(vec![conflicting]))
        .unwrap_err();
    assert!(matches!(error, ArchiveError::ExistingPartInvalid { .. }));
    assert_eq!(read_rows(&part_files(&archive_root)[0]).1, vec![original]);
    assert_eq!(
        conflict_cursor.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
}

#[test]
fn reordered_rows_conflict_with_the_compact_interval_manifest() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let first = row("first", 0, None);
    let second = row("second", 0, None);
    archive
        .commit_batch(&cursor_store, batch(vec![first.clone(), second.clone()]))
        .unwrap();
    let published_path = part_files(&archive_root).pop().unwrap();
    let published_bytes = fs::read(&published_path).unwrap();
    let conflict_cursor = CursorStore::new(directory.join("conflict-cursor.json"));

    let error = archive
        .commit_batch(&conflict_cursor, batch(vec![second, first]))
        .unwrap_err();

    assert!(matches!(error, ArchiveError::ExistingPartInvalid { .. }));
    assert_eq!(fs::read(published_path).unwrap(), published_bytes);
    assert_eq!(
        conflict_cursor.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
}

#[test]
fn explicit_empty_batch_advances_cursor_without_creating_a_part() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));

    ParquetArchive::new(&archive_root, ArchiveConfig::default())
        .commit_batch(&cursor_store, batch(Vec::new()))
        .unwrap();

    assert!(part_files(&archive_root).is_empty());
    let state = InventoryStore::new(&archive_root).load().unwrap();
    assert!(state.local_parts.is_empty());
    assert_eq!(state.completed_intervals.len(), 1);
    let interval = &state.completed_intervals[0];
    assert_eq!(interval.source, "journal-a");
    assert_eq!(interval.start, cursor(10));
    assert_eq!(interval.end, cursor(20));
    assert!(interval.part_relative_paths.is_empty());
    let manifest_path = archive_root.join(&interval.compact_manifest_relative_path);
    assert_eq!(
        interval.compact_manifest_sha256,
        sha256(&fs::read(manifest_path).unwrap())
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(20)
    );
}

#[test]
fn publication_failure_never_advances_cursor_ahead_of_parts() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_path = directory.join("cursor.json");
    let cursor_store = CursorStore::new(&cursor_path);
    let blocked_hour = archive_root
        .join("venue=okx")
        .join("dataset=trades")
        .join("date=2026-08-05")
        .join("hour=01");
    fs::create_dir_all(blocked_hour.parent().unwrap()).unwrap();
    fs::write(&blocked_hour, b"not a directory").unwrap();
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let input = batch(vec![
        row("published-first", 0, None),
        row("blocked", 1, None),
    ]);

    archive
        .commit_batch(&cursor_store, input.clone())
        .unwrap_err();

    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
    let partial = part_files(&archive_root);
    assert_eq!(partial.len(), 1);
    assert!(partial[0].to_string_lossy().contains("hour=00"));

    fs::remove_file(&blocked_hour).unwrap();
    archive.commit_batch(&cursor_store, input).unwrap();
    assert_eq!(part_files(&archive_root).len(), 2);
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(20)
    );
}

#[test]
fn changed_partition_set_after_partial_publication_conflicts_with_interval_manifest() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let blocked_hour = archive_root
        .join("venue=okx")
        .join("dataset=trades")
        .join("date=2026-08-05")
        .join("hour=01");
    fs::create_dir_all(blocked_hour.parent().unwrap()).unwrap();
    fs::write(&blocked_hour, b"not a directory").unwrap();
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());

    archive
        .commit_batch(
            &cursor_store,
            batch(vec![row("hour-zero", 0, None), row("hour-one", 1, None)]),
        )
        .unwrap_err();
    assert_eq!(part_files(&archive_root).len(), 1);
    fs::remove_file(&blocked_hour).unwrap();

    let error = archive
        .commit_batch(&cursor_store, batch(vec![row("hour-zero", 0, None)]))
        .unwrap_err();
    assert!(matches!(error, ArchiveError::ExistingPartInvalid { .. }));
    assert_eq!(part_files(&archive_root).len(), 1);
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        ArchiveCursor::default()
    );
}

#[test]
fn deeply_nested_archive_hierarchy_and_manifest_survive_identical_retry() {
    let directory = TestDir::new();
    let archive_root = directory.join("new/one/two/archive");
    let cursor_store = CursorStore::new(directory.join("state/cursor.json"));
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let mut compact_row = row("nested", 0, None);
    compact_row.payload_json =
        r#"{"private":"payload-sentinel-must-not-appear-in-manifest"}"#.to_owned();
    let input = batch(vec![compact_row]);

    archive.commit_batch(&cursor_store, input.clone()).unwrap();
    archive.commit_batch(&cursor_store, input).unwrap();

    let parts = part_files(&archive_root);
    assert_eq!(parts.len(), 1);
    let manifest_path = archive_root
        .join(".feed-parquet-intents")
        .join("source=journal-a")
        .join("interval-d20260805-o10-d20260805-o20.json");
    assert!(manifest_path.is_file());
    let manifest_text = fs::read_to_string(manifest_path).unwrap();
    assert!(manifest_text.ends_with('\n'));
    assert!(!manifest_text.contains("payload-sentinel-must-not-appear-in-manifest"));
    assert!(!manifest_text.contains("\"payload_json\""));
    assert!(!manifest_text.contains("\"event_id\""));
    assert!(!manifest_text.contains("\"rows\":"));

    let manifest: serde_json::Value = serde_json::from_str(&manifest_text).unwrap();
    assert_eq!(manifest.as_object().unwrap().len(), 5);
    assert_eq!(manifest["version"], 2);
    assert_eq!(manifest["source"], "journal-a");
    assert_eq!(
        manifest["start"],
        serde_json::json!({"day": 20260805, "offset": 10})
    );
    assert_eq!(
        manifest["end"],
        serde_json::json!({"day": 20260805, "offset": 20})
    );
    let manifest_parts = manifest["parts"].as_array().unwrap();
    assert_eq!(manifest_parts.len(), 1);
    let manifest_part = manifest_parts[0].as_object().unwrap();
    assert_eq!(manifest_part.len(), 3);
    assert_eq!(manifest_part["row_count"], 1);
    assert_eq!(
        manifest_part["path"],
        "venue=okx/dataset=trades/date=2026-08-05/hour=00/part-journal-a-d20260805-o10-d20260805-o20-00000.parquet"
    );
    let logical_hash = manifest_part["logical_rows_sha256"].as_str().unwrap();
    assert_eq!(logical_hash.len(), 64);
    assert!(logical_hash
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(20)
    );
}

#[test]
fn invalid_interval_endpoints_have_no_archive_or_cursor_side_effects() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_path = directory.join("cursor.json");
    let cursor_store = CursorStore::new(&cursor_path);
    let archive = ParquetArchive::new(&archive_root, ArchiveConfig::default());
    let invalid_intervals = [
        (
            ArchiveCursor {
                day: None,
                offset: 1,
            },
            cursor(20),
        ),
        (
            cursor(10),
            ArchiveCursor {
                day: None,
                offset: 1,
            },
        ),
        (cursor(20), cursor(10)),
        (
            ArchiveCursor {
                day: Some(20260806),
                offset: 0,
            },
            ArchiveCursor {
                day: Some(20260805),
                offset: 100,
            },
        ),
        (cursor(10), cursor(10)),
    ];

    for (start, end) in invalid_intervals {
        let error = archive
            .commit_batch(
                &cursor_store,
                ArchiveBatch {
                    source: "journal-a".to_owned(),
                    start,
                    end,
                    rows: vec![row("invalid", 0, None)],
                },
            )
            .unwrap_err();
        assert!(matches!(error, ArchiveError::InvalidBatch(_)));
        assert!(!archive_root.exists());
        assert!(!cursor_path.exists());
    }
}

#[test]
fn retry_reclaims_only_deterministically_owned_manifest_and_part_temps() {
    let directory = TestDir::new();
    let archive_root = directory.join("archive");
    let cursor_store = CursorStore::new(directory.join("cursor.json"));
    let part_directory = archive_root
        .join("venue=okx")
        .join("dataset=trades")
        .join("date=2026-08-05")
        .join("hour=00");
    let part_path = part_directory.join("part-journal-a-d20260805-o10-d20260805-o20-00000.parquet");
    let part_temp = part_directory
        .join(".part-journal-a-d20260805-o10-d20260805-o20-00000.parquet.feed-parquet-owned.tmp");
    let intent_directory = archive_root
        .join(".feed-parquet-intents")
        .join("source=journal-a");
    let manifest_path = intent_directory.join("interval-d20260805-o10-d20260805-o20.json");
    let manifest_temp =
        intent_directory.join(".interval-d20260805-o10-d20260805-o20.json.feed-parquet-owned.tmp");
    let unowned_temp = part_directory.join(".unrelated.tmp");
    fs::create_dir_all(&part_directory).unwrap();
    fs::create_dir_all(&intent_directory).unwrap();
    fs::write(&part_temp, b"stale parquet temp").unwrap();
    fs::write(&manifest_temp, b"stale manifest temp").unwrap();
    fs::write(&unowned_temp, b"not owned by feed-parquet").unwrap();

    ParquetArchive::new(&archive_root, ArchiveConfig::default())
        .commit_batch(&cursor_store, batch(vec![row("recovered", 0, None)]))
        .unwrap();

    assert!(part_path.is_file());
    assert!(manifest_path.is_file());
    assert!(!part_temp.exists());
    assert!(!manifest_temp.exists());
    assert_eq!(
        fs::read(unowned_temp).unwrap(),
        b"not owned by feed-parquet"
    );
    assert_eq!(
        cursor_store.load(ArchiveCursor::default()).unwrap(),
        cursor(20)
    );
}
