use crate::{
    encode_component, ArchiveBatch, ArchiveConfig, ArchiveCursor, ArchiveError, ArchiveRow,
    CursorStore, IntervalIdentity, InventoryEvent, InventoryStore, PartIdentity,
};
use arrow_array::builder::{StringBuilder, UInt64Builder};
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use chrono::{DateTime, Datelike, Timelike, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::BTreeMap;
#[cfg(target_os = "linux")]
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(target_os = "linux")]
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct PartitionKey {
    venue: String,
    dataset: String,
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
}

#[derive(Clone, Debug)]
struct PartPlan {
    relative_path: PathBuf,
    rows: Vec<ArchiveRow>,
    utf8_capacities: [usize; 5],
    venue: String,
    dataset: String,
    date: String,
    hour: u8,
}

#[derive(Debug)]
struct PublishedPart {
    sha256: String,
    bytes: u64,
    rows: u64,
}

const MANIFEST_VERSION: u32 = 2;
const LOGICAL_ROWS_HASH_DOMAIN: &[u8] = b"feed-parquet:logical-rows:v1\0";

#[derive(Debug, Serialize)]
struct IntervalManifest<'a> {
    version: u32,
    source: &'a str,
    start: ArchiveCursor,
    end: ArchiveCursor,
    parts: Vec<ManifestPart<'a>>,
}

#[derive(Debug, Serialize)]
struct ManifestPart<'a> {
    path: &'a Path,
    row_count: u64,
    logical_rows_sha256: String,
}

/// Synchronous publisher for immutable, locally partitioned Parquet parts.
///
/// Callers running in an async executor should invoke [`Self::commit_batch`] in
/// a blocking task: Arrow encoding, Zstandard compression, and durability calls
/// are intentionally synchronous.
#[derive(Clone, Debug)]
pub struct ParquetArchive {
    root: PathBuf,
    config: ArchiveConfig,
}

impl ParquetArchive {
    pub fn new(root: impl Into<PathBuf>, config: ArchiveConfig) -> Self {
        Self {
            root: root.into(),
            config,
        }
    }

    /// Publish all parts in `batch`, then and only then durably advance `cursor_store`.
    pub fn commit_batch(
        &self,
        cursor_store: &CursorStore,
        batch: ArchiveBatch,
    ) -> Result<(), ArchiveError> {
        self.validate_config()?;
        validate_interval(batch.start, batch.end, !batch.rows.is_empty())?;
        let source = encode_component(&batch.source, "source")?;
        let start_token = cursor_token(batch.start);
        let end_token = cursor_token(batch.end);

        let mut partitions = BTreeMap::<PartitionKey, Vec<ArchiveRow>>::new();
        for row in batch.rows {
            let timestamp = utc_timestamp(row.received_at_ms)?;
            let key = PartitionKey {
                venue: encode_component(&row.venue, "venue")?,
                dataset: encode_component(&row.dataset, "dataset")?,
                year: timestamp.year(),
                month: timestamp.month(),
                day: timestamp.day(),
                hour: timestamp.hour(),
            };
            partitions.entry(key).or_default().push(row);
        }

        let mut plans = Vec::with_capacity(partitions.len());
        for (partition_index, (key, rows)) in partitions.into_iter().enumerate() {
            let utf8_capacities = validate_utf8_columns(&rows)?;
            let venue = rows[0].venue.clone();
            let dataset = rows[0].dataset.clone();
            let date = format!("{:04}-{:02}-{:02}", key.year, key.month, key.day);
            let hour = u8::try_from(key.hour).map_err(|_| {
                ArchiveError::InvalidBatch(format!("UTC hour {} exceeds u8", key.hour))
            })?;
            let relative_directory = PathBuf::from(format!("venue={}", key.venue))
                .join(format!("dataset={}", key.dataset))
                .join(format!("date={date}"))
                .join(format!("hour={:02}", key.hour));
            let relative_path = relative_directory.join(format!(
                "part-{}-{}-{}-{:05}.parquet",
                source, start_token, end_token, partition_index
            ));
            plans.push(PartPlan {
                relative_path,
                rows,
                utf8_capacities,
                venue,
                dataset,
                date,
                hour,
            });
        }

        let manifest = IntervalManifest {
            version: MANIFEST_VERSION,
            source: &batch.source,
            start: batch.start,
            end: batch.end,
            parts: plans
                .iter()
                .map(manifest_part)
                .collect::<Result<Vec<_>, _>>()?,
        };
        let mut manifest_bytes = serde_json::to_vec(&manifest)
            .map_err(|error| ArchiveError::InvalidBatch(error.to_string()))?;
        manifest_bytes.push(b'\n');
        let intent_directory = self
            .root
            .join(".feed-parquet-intents")
            .join(format!("source={source}"));
        let manifest_path =
            intent_directory.join(format!("interval-{}-{}.json", start_token, end_token));

        ensure_directory_durable(&intent_directory)?;
        publish_manifest(&intent_directory, &manifest_path, &manifest_bytes)?;
        let compact_manifest_relative_path = archive_relative_path(&self.root, &manifest_path)?;
        let compact_manifest_sha256 = file_sha256(&manifest_path)?;

        let inventory = InventoryStore::new(&self.root);
        let schema = canonical_schema();
        let mut part_relative_paths = Vec::with_capacity(plans.len());
        for plan in plans {
            let final_path = self.root.join(&plan.relative_path);
            let directory = final_path.parent().ok_or_else(|| {
                ArchiveError::InvalidBatch("archive part path has no parent".to_owned())
            })?;
            let published = self.publish_part(
                directory,
                &final_path,
                schema.clone(),
                &plan.rows,
                plan.utf8_capacities,
            )?;
            let relative_path = archive_relative_path(&self.root, &final_path)?;
            inventory.append(&InventoryEvent::LocalPartPublished {
                part: PartIdentity {
                    relative_path: relative_path.clone(),
                    sha256: published.sha256,
                    bytes: published.bytes,
                    rows: published.rows,
                    venue: plan.venue,
                    dataset: plan.dataset,
                    date: plan.date,
                    hour: plan.hour,
                    source: batch.source.clone(),
                    start: batch.start,
                    end: batch.end,
                },
                published_at_ms: unix_time_ms()?,
            })?;
            part_relative_paths.push(relative_path);
        }

        part_relative_paths.sort_unstable();
        inventory.append(&InventoryEvent::IntervalCompleted {
            interval: IntervalIdentity {
                source: batch.source,
                start: batch.start,
                end: batch.end,
                compact_manifest_relative_path,
                compact_manifest_sha256,
                part_relative_paths,
            },
        })?;
        cursor_store.commit(&batch.end).map_err(ArchiveError::from)
    }

    fn validate_config(&self) -> Result<(), ArchiveError> {
        if self.config.max_row_group_size == 0 {
            return Err(ArchiveError::InvalidConfig(
                "max_row_group_size must be greater than zero".to_owned(),
            ));
        }
        ZstdLevel::try_new(self.config.compression_level)
            .map(|_| ())
            .map_err(|error| ArchiveError::InvalidConfig(error.to_string()))
    }

    fn publish_part(
        &self,
        directory: &Path,
        final_path: &Path,
        schema: SchemaRef,
        rows: &[ArchiveRow],
        utf8_capacities: [usize; 5],
    ) -> Result<PublishedPart, ArchiveError> {
        ensure_directory_durable(directory)?;
        reclaim_owned_temp(final_path)?;
        if final_path.exists() {
            File::open(final_path)?.sync_all()?;
            sync_directory(directory)?;
            let row_count = validate_existing(final_path, &schema, rows)?;
            return published_part(final_path, row_count);
        }

        let mut temp = create_owned_temp(final_path)?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(
                self.config.compression_level,
            )?))
            .set_max_row_group_row_count(Some(self.config.max_row_group_size))
            .build();
        let record_batch = build_record_batch(schema.clone(), rows, utf8_capacities)?;
        {
            let mut writer =
                ArrowWriter::try_new(temp.file_mut()?, schema.clone(), Some(properties))?;
            writer.write(&record_batch)?;
            writer.close()?;
        }
        temp.sync_and_close()?;

        match rename_no_replace(temp.path(), final_path) {
            Ok(()) => {
                temp.disarm();
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(ArchiveError::Io(error)),
        }
        File::open(final_path)?.sync_all()?;
        sync_directory(directory)?;
        let row_count = validate_existing(final_path, &schema, rows)?;
        published_part(final_path, row_count)
    }
}

fn manifest_part(plan: &PartPlan) -> Result<ManifestPart<'_>, ArchiveError> {
    let row_count = u64::try_from(plan.rows.len())
        .map_err(|_| ArchiveError::InvalidBatch("archive part row count exceeds u64".to_owned()))?;
    Ok(ManifestPart {
        path: &plan.relative_path,
        row_count,
        logical_rows_sha256: logical_rows_sha256(&plan.rows, row_count)?,
    })
}

// Canonical input is the domain, a big-endian row count, then rows in stored
// order. UTF-8 fields are u64-length-prefixed, integers are big endian, and
// the optional timestamp starts with a zero/one presence byte.
fn logical_rows_sha256(rows: &[ArchiveRow], row_count: u64) -> Result<String, ArchiveError> {
    let mut hasher = Sha256::new();
    hasher.update(LOGICAL_ROWS_HASH_DOMAIN);
    hasher.update(row_count.to_be_bytes());
    for row in rows {
        hash_bytes(&mut hasher, row.event_id.as_bytes())?;
        hash_bytes(&mut hasher, row.venue.as_bytes())?;
        hash_bytes(&mut hasher, row.dataset.as_bytes())?;
        hash_bytes(&mut hasher, row.symbol.as_bytes())?;
        hasher.update(row.received_at_ms.to_be_bytes());
        match row.exchange_ts_ms {
            Some(timestamp) => {
                hasher.update([1]);
                hasher.update(timestamp.to_be_bytes());
            }
            None => hasher.update([0]),
        }
        hash_bytes(&mut hasher, row.payload_json.as_bytes())?;
    }

    Ok(encode_sha256(hasher.finalize()))
}

fn published_part(path: &Path, rows: u64) -> Result<PublishedPart, ArchiveError> {
    let metadata = fs::metadata(path)?;
    if !metadata.is_file() {
        return Err(ArchiveError::ExistingPartInvalid {
            path: path.to_path_buf(),
            reason: "published path is not a regular file".to_owned(),
        });
    }
    Ok(PublishedPart {
        sha256: file_sha256(path)?,
        bytes: metadata.len(),
        rows,
    })
}

fn file_sha256(path: &Path) -> Result<String, ArchiveError> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(encode_sha256(hasher.finalize()))
}

fn archive_relative_path(root: &Path, final_path: &Path) -> Result<String, ArchiveError> {
    let relative = final_path.strip_prefix(root).map_err(|_| {
        ArchiveError::InvalidBatch(format!(
            "publication path {final_path:?} is outside archive root {root:?}"
        ))
    })?;
    let mut canonical = String::new();
    for component in relative.iter() {
        let component = component.to_str().ok_or_else(|| {
            ArchiveError::InvalidBatch(format!(
                "publication path {final_path:?} is not valid UTF-8"
            ))
        })?;
        if !canonical.is_empty() {
            canonical.push('/');
        }
        canonical.push_str(component);
    }
    if canonical.is_empty() {
        return Err(ArchiveError::InvalidBatch(format!(
            "publication path {final_path:?} does not name an archive-relative file"
        )));
    }
    Ok(canonical)
}

fn unix_time_ms() -> Result<u64, ArchiveError> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| {
            ArchiveError::InvalidBatch(format!("system clock precedes Unix epoch: {error}"))
        })?
        .as_millis();
    u64::try_from(millis)
        .map_err(|_| ArchiveError::InvalidBatch("system time exceeds u64 milliseconds".to_owned()))
}

fn encode_sha256(digest: impl AsRef<[u8]>) -> String {
    const LOWER_HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = digest.as_ref();
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        encoded.push(char::from(LOWER_HEX[usize::from(*byte >> 4)]));
        encoded.push(char::from(LOWER_HEX[usize::from(*byte & 0x0f)]));
    }
    encoded
}

fn hash_bytes(hasher: &mut Sha256, value: &[u8]) -> Result<(), ArchiveError> {
    let length = u64::try_from(value.len()).map_err(|_| {
        ArchiveError::InvalidBatch("archive row field length exceeds u64".to_owned())
    })?;
    hasher.update(length.to_be_bytes());
    hasher.update(value);
    Ok(())
}

fn validate_interval(
    start: ArchiveCursor,
    end: ArchiveCursor,
    contains_rows: bool,
) -> Result<(), ArchiveError> {
    validate_cursor_semantics(start, "start")?;
    validate_cursor_semantics(end, "end")?;
    let ordering = compare_cursors(start, end);
    if ordering == Ordering::Greater {
        return Err(ArchiveError::InvalidBatch(format!(
            "end cursor {end:?} precedes start cursor {start:?}"
        )));
    }
    if contains_rows && ordering == Ordering::Equal {
        return Err(ArchiveError::InvalidBatch(
            "a nonempty batch must advance its cursor".to_owned(),
        ));
    }
    Ok(())
}

fn validate_cursor_semantics(
    cursor: ArchiveCursor,
    endpoint: &'static str,
) -> Result<(), ArchiveError> {
    if cursor.day.is_none() && cursor.offset != 0 {
        return Err(ArchiveError::InvalidBatch(format!(
            "{endpoint} cursor without a day must have offset zero"
        )));
    }
    Ok(())
}

fn compare_cursors(left: ArchiveCursor, right: ArchiveCursor) -> Ordering {
    match (left.day, right.day) {
        (None, None) => left.offset.cmp(&right.offset),
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(left_day), Some(right_day)) => left_day
            .cmp(&right_day)
            .then_with(|| left.offset.cmp(&right.offset)),
    }
}

fn validate_utf8_columns(rows: &[ArchiveRow]) -> Result<[usize; 5], ArchiveError> {
    Ok([
        utf8_column_capacity("event_id", rows.iter().map(|row| row.event_id.len()))?,
        utf8_column_capacity("venue", rows.iter().map(|row| row.venue.len()))?,
        utf8_column_capacity("dataset", rows.iter().map(|row| row.dataset.len()))?,
        utf8_column_capacity("symbol", rows.iter().map(|row| row.symbol.len()))?,
        utf8_column_capacity(
            "payload_json",
            rows.iter().map(|row| row.payload_json.len()),
        )?,
    ])
}

fn utf8_column_capacity(
    column: &'static str,
    lengths: impl IntoIterator<Item = usize>,
) -> Result<usize, ArchiveError> {
    let mut total = 0usize;
    for length in lengths {
        total = total.checked_add(length).ok_or_else(|| {
            ArchiveError::InvalidBatch(format!(
                "UTF-8 column {column} aggregate byte length overflows usize"
            ))
        })?;
        if total >= i32::MAX as usize {
            return Err(ArchiveError::InvalidBatch(format!(
                "UTF-8 column {column} aggregate byte length {total} must be below i32::MAX"
            )));
        }
    }
    Ok(total)
}

fn publish_manifest(
    directory: &Path,
    final_path: &Path,
    expected: &[u8],
) -> Result<(), ArchiveError> {
    reclaim_owned_temp(final_path)?;
    if final_path.exists() {
        validate_existing_manifest(final_path, expected)?;
        File::open(final_path)?.sync_all()?;
        sync_directory(directory)?;
        return Ok(());
    }

    let mut temp = create_owned_temp(final_path)?;
    temp.file_mut()?.write_all(expected)?;
    temp.sync_and_close()?;
    match rename_no_replace(temp.path(), final_path) {
        Ok(()) => {
            temp.disarm();
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            validate_existing_manifest(final_path, expected)?;
        }
        Err(error) => return Err(ArchiveError::Io(error)),
    }
    File::open(final_path)?.sync_all()?;
    sync_directory(directory)?;
    Ok(())
}

fn validate_existing_manifest(path: &Path, expected: &[u8]) -> Result<(), ArchiveError> {
    let invalid = |reason: String| ArchiveError::ExistingPartInvalid {
        path: path.to_path_buf(),
        reason,
    };
    let metadata = fs::metadata(path).map_err(|error| invalid(error.to_string()))?;
    if metadata.len() != expected.len() as u64 {
        return Err(invalid(format!(
            "interval manifest length mismatch: expected {}, found {}",
            expected.len(),
            metadata.len()
        )));
    }
    let actual = fs::read(path).map_err(|error| invalid(error.to_string()))?;
    if actual != expected {
        return Err(invalid(
            "interval manifest does not describe the requested rows and parts".to_owned(),
        ));
    }
    Ok(())
}

fn ensure_directory_durable(directory: &Path) -> io::Result<()> {
    let exists = match fs::metadata(directory) {
        Ok(metadata) if metadata.is_dir() => true,
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{directory:?} exists but is not a directory"),
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error),
    };
    let parent = directory
        .parent()
        .filter(|path| !path.as_os_str().is_empty() && *path != directory);
    if let Some(parent) = parent {
        ensure_directory_durable(parent)?;
    }
    if !exists {
        match fs::create_dir(directory) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists && directory.is_dir() => {}
            Err(error) => return Err(error),
        }
    }
    sync_directory(directory)?;
    if let Some(parent) = parent {
        sync_directory(parent)?;
    }
    Ok(())
}

fn canonical_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("dataset", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("received_at_ms", DataType::UInt64, false),
        Field::new("exchange_ts_ms", DataType::UInt64, true),
        Field::new("payload_json", DataType::Utf8, false),
    ]))
}

fn build_record_batch(
    schema: SchemaRef,
    rows: &[ArchiveRow],
    utf8_capacities: [usize; 5],
) -> Result<RecordBatch, ArchiveError> {
    let row_count = rows.len();
    let [event_id_capacity, venue_capacity, dataset_capacity, symbol_capacity, payload_capacity] =
        utf8_capacities;
    let mut event_ids = StringBuilder::with_capacity(row_count, event_id_capacity);
    let mut venues = StringBuilder::with_capacity(row_count, venue_capacity);
    let mut datasets = StringBuilder::with_capacity(row_count, dataset_capacity);
    let mut symbols = StringBuilder::with_capacity(row_count, symbol_capacity);
    let mut received_at = UInt64Builder::with_capacity(row_count);
    let mut exchange_ts = UInt64Builder::with_capacity(row_count);
    let mut payloads = StringBuilder::with_capacity(row_count, payload_capacity);

    for row in rows {
        event_ids.append_value(&row.event_id);
        venues.append_value(&row.venue);
        datasets.append_value(&row.dataset);
        symbols.append_value(&row.symbol);
        received_at.append_value(row.received_at_ms);
        match row.exchange_ts_ms {
            Some(timestamp) => exchange_ts.append_value(timestamp),
            None => exchange_ts.append_null(),
        }
        payloads.append_value(&row.payload_json);
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(event_ids.finish()),
        Arc::new(venues.finish()),
        Arc::new(datasets.finish()),
        Arc::new(symbols.finish()),
        Arc::new(received_at.finish()),
        Arc::new(exchange_ts.finish()),
        Arc::new(payloads.finish()),
    ];
    RecordBatch::try_new(schema, columns).map_err(ArchiveError::from)
}

fn validate_existing(
    path: &Path,
    expected_schema: &SchemaRef,
    expected_rows: &[ArchiveRow],
) -> Result<u64, ArchiveError> {
    let invalid = |reason: String| ArchiveError::ExistingPartInvalid {
        path: path.to_path_buf(),
        reason,
    };
    let file = File::open(path).map_err(|error| invalid(error.to_string()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| invalid(error.to_string()))?;
    if builder.schema().as_ref() != expected_schema.as_ref() {
        return Err(invalid(format!(
            "schema mismatch: expected {:?}, found {:?}",
            expected_schema,
            builder.schema()
        )));
    }
    let actual_row_count = builder.metadata().file_metadata().num_rows();
    if actual_row_count != expected_rows.len() as i64 {
        return Err(invalid(format!(
            "row count mismatch: expected {}, found {}",
            expected_rows.len(),
            actual_row_count
        )));
    }

    let reader = builder
        .with_batch_size(expected_rows.len().max(1).min(8_192))
        .build()
        .map_err(|error| invalid(error.to_string()))?;
    let mut row_offset = 0usize;
    for batch in reader {
        let batch = batch.map_err(|error| invalid(error.to_string()))?;
        validate_batch_rows(&batch, expected_rows, &mut row_offset).map_err(invalid)?;
    }
    if row_offset != expected_rows.len() {
        return Err(invalid(format!(
            "reader returned {row_offset} rows, expected {}",
            expected_rows.len()
        )));
    }
    u64::try_from(actual_row_count).map_err(|_| {
        invalid(format!(
            "physical row count {actual_row_count} cannot be represented as u64"
        ))
    })
}

fn validate_batch_rows(
    batch: &RecordBatch,
    expected_rows: &[ArchiveRow],
    row_offset: &mut usize,
) -> Result<(), String> {
    if batch.num_columns() != 7 {
        return Err(format!(
            "column count mismatch: expected 7, found {}",
            batch.num_columns()
        ));
    }
    let strings = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| format!("column {index} was not a UTF-8 string array"))
    };
    let unsigned = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| format!("column {index} was not an unsigned 64-bit array"))
    };
    let event_ids = strings(0)?;
    let venues = strings(1)?;
    let datasets = strings(2)?;
    let symbols = strings(3)?;
    let received_at = unsigned(4)?;
    let exchange_ts = unsigned(5)?;
    let payloads = strings(6)?;

    for index in 0..batch.num_rows() {
        let expected_index = *row_offset + index;
        let Some(expected) = expected_rows.get(expected_index) else {
            return Err(format!("reader returned unexpected row {expected_index}"));
        };
        let actual_exchange = if exchange_ts.is_null(index) {
            None
        } else {
            Some(exchange_ts.value(index))
        };
        let matches = !event_ids.is_null(index)
            && event_ids.value(index) == expected.event_id
            && !venues.is_null(index)
            && venues.value(index) == expected.venue
            && !datasets.is_null(index)
            && datasets.value(index) == expected.dataset
            && !symbols.is_null(index)
            && symbols.value(index) == expected.symbol
            && !received_at.is_null(index)
            && received_at.value(index) == expected.received_at_ms
            && actual_exchange == expected.exchange_ts_ms
            && !payloads.is_null(index)
            && payloads.value(index) == expected.payload_json;
        if !matches {
            return Err(format!(
                "row {expected_index} (event_id {:?}) does not match",
                expected.event_id
            ));
        }
    }
    *row_offset += batch.num_rows();
    Ok(())
}

fn utc_timestamp(received_at_ms: u64) -> Result<DateTime<Utc>, ArchiveError> {
    let milliseconds = i64::try_from(received_at_ms)
        .map_err(|_| ArchiveError::InvalidTimestamp(received_at_ms))?;
    let timestamp = DateTime::<Utc>::from_timestamp_millis(milliseconds)
        .ok_or(ArchiveError::InvalidTimestamp(received_at_ms))?;
    if timestamp.year() > 9_999 {
        return Err(ArchiveError::InvalidTimestamp(received_at_ms));
    }
    Ok(timestamp)
}

fn cursor_token(cursor: ArchiveCursor) -> String {
    match cursor.day {
        Some(day) => format!("d{day:08}-o{}", cursor.offset),
        None => format!("dnone-o{}", cursor.offset),
    }
}

fn owned_temp_path(final_path: &Path) -> io::Result<PathBuf> {
    let file_name = final_path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("archive publication path {final_path:?} has no filename"),
        )
    })?;
    let parent = final_path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("archive publication path {final_path:?} has no parent"),
        )
    })?;
    Ok(parent.join(format!(
        ".{}.feed-parquet-owned.tmp",
        file_name.to_string_lossy()
    )))
}

fn reclaim_owned_temp(final_path: &Path) -> io::Result<()> {
    let path = owned_temp_path(final_path)?;
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn create_owned_temp(final_path: &Path) -> io::Result<OwnedTemp> {
    let path = owned_temp_path(final_path)?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    Ok(OwnedTemp::new(path, file))
}

struct OwnedTemp {
    path: PathBuf,
    file: Option<File>,
    armed: bool,
}

impl OwnedTemp {
    fn new(path: PathBuf, file: File) -> Self {
        Self {
            path,
            file: Some(file),
            armed: true,
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }
    fn file_mut(&mut self) -> io::Result<&mut File> {
        self.file.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "owned temp file is already closed",
            )
        })
    }

    fn sync_and_close(&mut self) -> io::Result<()> {
        self.file_mut()?.sync_all()?;
        drop(self.file.take());
        Ok(())
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for OwnedTemp {
    fn drop(&mut self) {
        drop(self.file.take());
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

#[cfg(target_os = "linux")]
fn rename_no_replace(from: &Path, to: &Path) -> io::Result<()> {
    const AT_FDCWD: i32 = -100;
    const RENAME_NOREPLACE: u32 = 1;

    extern "C" {
        fn renameat2(
            olddirfd: i32,
            oldpath: *const std::os::raw::c_char,
            newdirfd: i32,
            newpath: *const std::os::raw::c_char,
            flags: u32,
        ) -> i32;
    }

    let from = CString::new(from.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "temp path contains NUL"))?;
    let to = CString::new(to.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "final path contains NUL"))?;
    // SAFETY: both C strings are NUL-terminated and remain alive for the call.
    let result = unsafe {
        renameat2(
            AT_FDCWD,
            from.as_ptr(),
            AT_FDCWD,
            to.as_ptr(),
            RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn rename_no_replace(from: &Path, to: &Path) -> io::Result<()> {
    // A same-directory hard link is an atomic no-replace publication. Removing
    // the owned temp name afterward leaves exactly the immutable final name.
    fs::hard_link(from, to)?;
    fs::remove_file(from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utf8_capacity_rejects_i32_offset_limit_without_allocating_column_data() {
        let error = utf8_column_capacity("payload_json", [i32::MAX as usize - 1, 1]).unwrap_err();
        assert!(matches!(error, ArchiveError::InvalidBatch(_)));
        assert_eq!(
            utf8_column_capacity("payload_json", [i32::MAX as usize - 1]).unwrap(),
            i32::MAX as usize - 1
        );
    }
}
