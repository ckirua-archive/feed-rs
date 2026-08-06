use crate::InventoryState;
use chrono::{DateTime, Days, NaiveDate, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use thiserror::Error;

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Settings controlling the bounded snapshot and configured upload targets.
#[derive(Clone, Debug, PartialEq)]
pub struct MetricsConfig {
    /// Number of UTC dates to retain, including the UTC date containing `now_ms`.
    pub history_days: u32,
    /// Fraction of total filesystem capacity unavailable for archive growth.
    pub reserve_ratio: f64,
    /// Explicit remote target IDs for which pending upload metrics are emitted.
    pub targets: Vec<String>,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            history_days: 31,
            reserve_ratio: 0.2,
            targets: Vec::new(),
        }
    }
}

/// One venue/dataset/date aggregate of currently present local parts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DailyMetrics {
    pub venue: String,
    pub dataset: String,
    pub date: String,
    pub bytes: u64,
    pub rows: u64,
    pub parts: u64,
}

/// One venue/dataset aggregate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatasetMetrics {
    pub venue: String,
    pub dataset: String,
    pub bytes: u64,
    pub parts: u64,
}

/// One remote-target aggregate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TargetMetrics {
    pub target: String,
    pub bytes: u64,
    pub parts: u64,
}

/// Last durable verification time for one remote target.
#[derive(Clone, Debug, PartialEq)]
pub struct TargetTimestamp {
    pub target: String,
    pub timestamp_seconds: f64,
}

/// Filesystem capacity used by the retention estimate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DiskMetrics {
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub usable_bytes: u64,
}

impl DiskMetrics {
    /// Calculate capacity after reserving the exact
    /// `floor(total_bytes * reserve_ratio)` for the represented binary ratio.
    pub fn from_capacity(
        total_bytes: u64,
        free_bytes: u64,
        reserve_ratio: f64,
    ) -> Result<Self, MetricsError> {
        validate_reserve_ratio(reserve_ratio)?;
        if free_bytes > total_bytes {
            return Err(MetricsError::InvalidCapacity {
                total_bytes,
                free_bytes,
            });
        }
        let reserved = exact_reserved_bytes(total_bytes, reserve_ratio)?;
        Ok(Self {
            total_bytes,
            free_bytes,
            usable_bytes: free_bytes.saturating_sub(reserved),
        })
    }
}
/// Return `floor(total_bytes * reserve_ratio)` without rounding either operand.
///
/// Every accepted finite binary64 ratio has the exact form `m / 2^s`. For a
/// normal value, `m = 2^52 + fraction` and `s = 1075 - biased_exponent`; for a
/// subnormal value, `m = fraction` and `s = 1074`. Therefore the desired floor
/// is exactly `(u128::from(total_bytes) * u128::from(m)) >> s`. The product is
/// at most 117 bits; when `s >= 128`, its quotient by `2^s` is necessarily zero.
fn exact_reserved_bytes(total_bytes: u64, reserve_ratio: f64) -> Result<u64, MetricsError> {
    const FRACTION_BITS: u32 = 52;
    const FRACTION_MASK: u64 = (1_u64 << FRACTION_BITS) - 1;

    let bits = reserve_ratio.to_bits();
    let biased_exponent = ((bits >> FRACTION_BITS) & 0x7ff) as u32;
    let fraction = bits & FRACTION_MASK;
    let (significand, denominator_shift) = if biased_exponent == 0 {
        (fraction, 1074)
    } else {
        (
            (1_u64 << FRACTION_BITS) | fraction,
            1075 - biased_exponent,
        )
    };
    let numerator = u128::from(total_bytes)
        .checked_mul(u128::from(significand))
        .ok_or(MetricsError::Overflow("reserved filesystem bytes"))?;
    let reserved = if denominator_shift >= u128::BITS {
        0
    } else {
        numerator >> denominator_shift
    };
    u64::try_from(reserved).map_err(|_| MetricsError::Overflow("reserved filesystem bytes"))
}

/// Durable inventory and filesystem state at one instant.
#[derive(Clone, Debug, PartialEq)]
pub struct MetricsSnapshot {
    pub window_start_date: String,
    pub window_end_date: String,
    pub daily_local: Vec<DailyMetrics>,
    pub current_local: Vec<DatasetMetrics>,
    pub remote_verified: Vec<TargetMetrics>,
    pub pending_upload: Vec<TargetMetrics>,
    pub deleted: Vec<DatasetMetrics>,
    pub disk: DiskMetrics,
    pub average_growth_bytes_per_day: f64,
    /// `NaN` when growth is zero/negative or no growth observations are available.
    pub estimated_days_remaining: f64,
    pub last_local_publication_timestamp_seconds: Option<f64>,
    pub last_remote_verification_timestamps: Vec<TargetTimestamp>,
    pub inventory_event_count: u64,
    pub inventory_invalid_state_count: u64,
}

/// Metrics describing the completed one-shot drain.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunMetrics {
    /// Stable low-cardinality venue ID shared by every sample from this run.
    pub venue: String,
    pub rows: u64,
    pub new_physical_bytes: u64,
    pub duration_seconds: f64,
    pub success_timestamp_seconds: f64,
    pub sources: Vec<SourceRunMetrics>,
}

/// Durable cursor lag recomputed for one bounded source after a successful drain.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SourceRunMetrics {
    pub venue: String,
    pub source: String,
    pub cursor_lag_bytes: u64,
}

/// Failure to validate, aggregate, inspect capacity, or replace a metrics file.
#[derive(Debug, Error)]
pub enum MetricsError {
    #[error("invalid metrics configuration: {0}")]
    InvalidConfig(String),
    #[error("timestamp {0}ms is outside the supported UTC range")]
    InvalidTimestamp(u64),
    #[error("filesystem reports free bytes {free_bytes} greater than total bytes {total_bytes}")]
    InvalidCapacity { total_bytes: u64, free_bytes: u64 },
    #[error("metrics arithmetic overflow while calculating {0}")]
    Overflow(&'static str),
    #[error("metrics path {0:?} must have a file name and parent directory")]
    InvalidPath(PathBuf),
    #[error("could not {operation} metrics path {path:?}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

#[derive(Clone, Copy, Debug, Default)]
struct Totals {
    bytes: u64,
    rows: u64,
    parts: u64,
}

/// Derive a bounded, low-cardinality snapshot exclusively from durable inventory.
pub fn snapshot_metrics(
    inventory: &InventoryState,
    archive_root: impl AsRef<Path>,
    now_ms: u64,
    config: &MetricsConfig,
) -> Result<MetricsSnapshot, MetricsError> {
    let targets = validate_config(config)?;
    let now_i64 = i64::try_from(now_ms).map_err(|_| MetricsError::InvalidTimestamp(now_ms))?;
    let today = DateTime::<Utc>::from_timestamp_millis(now_i64)
        .ok_or(MetricsError::InvalidTimestamp(now_ms))?
        .date_naive();
    let history_offset = u64::from(config.history_days - 1);
    let window_start = today
        .checked_sub_days(Days::new(history_offset))
        .ok_or(MetricsError::InvalidTimestamp(now_ms))?;

    let root = archive_root.as_ref();
    let total_bytes = fs2::total_space(root)
        .map_err(|source| io_error("read total capacity for", root, source))?;
    let free_bytes = fs2::available_space(root)
        .map_err(|source| io_error("read available capacity for", root, source))?;
    let disk = DiskMetrics::from_capacity(total_bytes, free_bytes, config.reserve_ratio)?;

    let mut invalid = nested_len(&inventory.remote_conflicts)?;
    let mut deleted_paths = BTreeSet::new();
    let mut deleted_totals: BTreeMap<(String, String), Totals> = BTreeMap::new();
    for (path, deletion) in &inventory.locally_deleted {
        match inventory.local_parts.get(path) {
            Some(publication)
                if deletion.relative_path == *path
                    && deletion.sha256 == publication.part.sha256 =>
            {
                deleted_paths.insert(path.clone());
                add_dataset(
                    &mut deleted_totals,
                    &publication.part.venue,
                    &publication.part.dataset,
                    publication.part.bytes,
                    0,
                    "deleted bytes and parts",
                )?;
            }
            _ => checked_increment(&mut invalid, "invalid inventory state count")?,
        }
    }

    let mut daily: BTreeMap<(String, String, String), Totals> = BTreeMap::new();
    let mut current: BTreeMap<(String, String), Totals> = BTreeMap::new();
    let mut last_local_ms = None;
    let mut observed_growth_event = false;
    let mut net_growth = 0_i128;

    for (path, publication) in &inventory.local_parts {
        if publication.part.relative_path != *path {
            checked_increment(&mut invalid, "invalid inventory state count")?;
            continue;
        }
        last_local_ms = Some(
            last_local_ms.map_or(publication.published_at_ms, |prior: u64| {
                prior.max(publication.published_at_ms)
            }),
        );
        if timestamp_in_window(publication.published_at_ms, window_start, today) {
            observed_growth_event = true;
            net_growth = net_growth
                .checked_add(i128::from(publication.part.bytes))
                .ok_or(MetricsError::Overflow("trailing growth bytes"))?;
        }
        if deleted_paths.contains(path) {
            continue;
        }
        add_dataset(
            &mut current,
            &publication.part.venue,
            &publication.part.dataset,
            publication.part.bytes,
            0,
            "current local bytes and parts",
        )?;
        match NaiveDate::parse_from_str(&publication.part.date, "%Y-%m-%d") {
            Ok(date) if date >= window_start && date <= today => add_daily(
                &mut daily,
                &publication.part.venue,
                &publication.part.dataset,
                &publication.part.date,
                publication.part.bytes,
                publication.part.rows,
            )?,
            Ok(_) => {}
            Err(_) => checked_increment(&mut invalid, "invalid inventory state count")?,
        }
    }

    for (path, deletion) in &inventory.locally_deleted {
        if deleted_paths.contains(path)
            && timestamp_in_window(deletion.deleted_at_ms, window_start, today)
        {
            let publication = &inventory.local_parts[path];
            observed_growth_event = true;
            net_growth = net_growth
                .checked_sub(i128::from(publication.part.bytes))
                .ok_or(MetricsError::Overflow("trailing growth bytes"))?;
        }
    }

    let mut valid_remotes: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut remote_totals: BTreeMap<String, Totals> = BTreeMap::new();
    let mut last_remote_ms: BTreeMap<String, u64> = BTreeMap::new();
    for (target_key, remotes) in &inventory.remote_verifications {
        for (path, remote) in remotes {
            let valid = remote.target_id == *target_key
                && remote.relative_path == *path
                && inventory.local_parts.get(path).is_some_and(|publication| {
                    remote.expected_bytes == publication.part.bytes
                        && remote.expected_sha256 == publication.part.sha256
                });
            if !valid {
                checked_increment(&mut invalid, "invalid inventory state count")?;
                continue;
            }
            valid_remotes
                .entry(target_key.clone())
                .or_default()
                .insert(path.clone());
            let totals = remote_totals.entry(target_key.clone()).or_default();
            totals.bytes = totals
                .bytes
                .checked_add(remote.expected_bytes)
                .ok_or(MetricsError::Overflow("remotely verified bytes"))?;
            checked_increment(&mut totals.parts, "remotely verified parts")?;
            last_remote_ms
                .entry(target_key.clone())
                .and_modify(|prior| *prior = (*prior).max(remote.verified_at_ms))
                .or_insert(remote.verified_at_ms);
        }
    }

    let mut pending_totals: BTreeMap<String, Totals> = targets
        .iter()
        .map(|target| (target.clone(), Totals::default()))
        .collect();
    for (path, publication) in &inventory.local_parts {
        if publication.part.relative_path != *path || deleted_paths.contains(path) {
            continue;
        }
        for target in &targets {
            if !valid_remotes
                .get(target)
                .is_some_and(|paths| paths.contains(path))
            {
                let totals = pending_totals
                    .get_mut(target)
                    .expect("configured target exists");
                totals.bytes = totals
                    .bytes
                    .checked_add(publication.part.bytes)
                    .ok_or(MetricsError::Overflow("pending upload bytes"))?;
                checked_increment(&mut totals.parts, "pending upload parts")?;
            }
        }
    }

    for (target_key, intents) in &inventory.delete_intents {
        for (path, intent) in intents {
            let valid = intent.target_id == *target_key
                && intent.relative_path == *path
                && inventory
                    .local_parts
                    .get(path)
                    .is_some_and(|publication| intent.sha256 == publication.part.sha256);
            if !valid {
                checked_increment(&mut invalid, "invalid inventory state count")?;
            }
        }
    }
    for interval in &inventory.completed_intervals {
        for path in &interval.part_relative_paths {
            if !inventory.local_parts.contains_key(path) {
                checked_increment(&mut invalid, "invalid inventory state count")?;
            }
        }
    }

    let inventory_event_count = effective_event_count(inventory)?;
    let average_growth_bytes_per_day = if observed_growth_event {
        net_growth as f64 / f64::from(config.history_days)
    } else {
        f64::NAN
    };
    let estimated_days_remaining =
        if average_growth_bytes_per_day.is_finite() && average_growth_bytes_per_day > 0.0 {
            disk.usable_bytes as f64 / average_growth_bytes_per_day
        } else {
            f64::NAN
        };

    Ok(MetricsSnapshot {
        window_start_date: window_start.format("%Y-%m-%d").to_string(),
        window_end_date: today.format("%Y-%m-%d").to_string(),
        daily_local: daily
            .into_iter()
            .map(|((venue, dataset, date), totals)| DailyMetrics {
                venue,
                dataset,
                date,
                bytes: totals.bytes,
                rows: totals.rows,
                parts: totals.parts,
            })
            .collect(),
        current_local: dataset_metrics(current),
        remote_verified: target_metrics(remote_totals),
        pending_upload: target_metrics(pending_totals),
        deleted: dataset_metrics(deleted_totals),
        disk,
        average_growth_bytes_per_day,
        estimated_days_remaining,
        last_local_publication_timestamp_seconds: last_local_ms.map(ms_to_seconds),
        last_remote_verification_timestamps: last_remote_ms
            .into_iter()
            .map(|(target, timestamp_ms)| TargetTimestamp {
                target,
                timestamp_seconds: ms_to_seconds(timestamp_ms),
            })
            .collect(),
        inventory_event_count,
        inventory_invalid_state_count: invalid,
    })
}

/// Render durable capacity and inventory metrics as a deterministic Prometheus
/// text exposition format 0.0.4 document.
pub fn render_capacity_prometheus(snapshot: &MetricsSnapshot) -> String {
    let mut output = String::new();
    let mut daily: Vec<_> = snapshot.daily_local.iter().collect();
    daily.sort_by(|left, right| {
        (&left.venue, &left.dataset, &left.date).cmp(&(&right.venue, &right.dataset, &right.date))
    });
    metric_type(&mut output, "feed_parquet_daily_local_part_bytes");
    for value in &daily {
        sample(
            &mut output,
            "feed_parquet_daily_local_part_bytes",
            &[
                ("venue", &value.venue),
                ("dataset", &value.dataset),
                ("date", &value.date),
            ],
            &value.bytes.to_string(),
        );
    }
    metric_type(&mut output, "feed_parquet_daily_local_part_rows");
    for value in &daily {
        sample(
            &mut output,
            "feed_parquet_daily_local_part_rows",
            &[
                ("venue", &value.venue),
                ("dataset", &value.dataset),
                ("date", &value.date),
            ],
            &value.rows.to_string(),
        );
    }
    metric_type(&mut output, "feed_parquet_daily_local_parts");
    for value in &daily {
        sample(
            &mut output,
            "feed_parquet_daily_local_parts",
            &[
                ("venue", &value.venue),
                ("dataset", &value.dataset),
                ("date", &value.date),
            ],
            &value.parts.to_string(),
        );
    }
    render_dataset_totals(
        &mut output,
        "feed_parquet_current_local_bytes",
        &snapshot.current_local,
        |value| value.bytes,
    );
    render_dataset_totals(
        &mut output,
        "feed_parquet_current_local_parts",
        &snapshot.current_local,
        |value| value.parts,
    );
    render_target_totals(
        &mut output,
        "feed_parquet_remote_verified_bytes",
        &snapshot.remote_verified,
        |value| value.bytes,
    );
    render_target_totals(
        &mut output,
        "feed_parquet_remote_verified_parts",
        &snapshot.remote_verified,
        |value| value.parts,
    );
    render_target_totals(
        &mut output,
        "feed_parquet_pending_upload_bytes",
        &snapshot.pending_upload,
        |value| value.bytes,
    );
    render_target_totals(
        &mut output,
        "feed_parquet_pending_upload_parts",
        &snapshot.pending_upload,
        |value| value.parts,
    );
    render_dataset_totals(
        &mut output,
        "feed_parquet_deleted_bytes",
        &snapshot.deleted,
        |value| value.bytes,
    );
    render_dataset_totals(
        &mut output,
        "feed_parquet_deleted_parts",
        &snapshot.deleted,
        |value| value.parts,
    );
    scalar(
        &mut output,
        "feed_parquet_disk_total_bytes",
        snapshot.disk.total_bytes.to_string(),
    );
    scalar(
        &mut output,
        "feed_parquet_disk_free_bytes",
        snapshot.disk.free_bytes.to_string(),
    );
    scalar(
        &mut output,
        "feed_parquet_disk_usable_bytes",
        snapshot.disk.usable_bytes.to_string(),
    );
    scalar(
        &mut output,
        "feed_parquet_average_growth_bytes_per_day",
        prometheus_float(snapshot.average_growth_bytes_per_day),
    );
    scalar(
        &mut output,
        "feed_parquet_estimated_days_remaining",
        prometheus_float(snapshot.estimated_days_remaining),
    );
    metric_type(
        &mut output,
        "feed_parquet_last_local_publication_timestamp_seconds",
    );
    if let Some(timestamp) = snapshot.last_local_publication_timestamp_seconds {
        sample(
            &mut output,
            "feed_parquet_last_local_publication_timestamp_seconds",
            &[],
            &prometheus_float(timestamp),
        );
    }
    metric_type(
        &mut output,
        "feed_parquet_last_remote_verification_timestamp_seconds",
    );
    let mut remote_timestamps: Vec<_> = snapshot
        .last_remote_verification_timestamps
        .iter()
        .collect();
    remote_timestamps.sort_by(|left, right| left.target.cmp(&right.target));
    for value in remote_timestamps {
        sample(
            &mut output,
            "feed_parquet_last_remote_verification_timestamp_seconds",
            &[("target", &value.target)],
            &prometheus_float(value.timestamp_seconds),
        );
    }
    scalar(
        &mut output,
        "feed_parquet_inventory_event_count",
        snapshot.inventory_event_count.to_string(),
    );
    scalar(
        &mut output,
        "feed_parquet_inventory_invalid_state_count",
        snapshot.inventory_invalid_state_count.to_string(),
    );
    output
}

/// Render metrics for one completed venue drain as a deterministic Prometheus
/// text exposition format 0.0.4 document.
///
/// A default value renders no document for compatibility with internal callers
/// which use `RunMetrics::default()` as "no completed run". Normal runs must
/// supply a nonempty venue without control characters.
pub fn render_run_prometheus(run: &RunMetrics) -> String {
    if run.venue.is_empty() || run.venue.chars().any(char::is_control) {
        return String::new();
    }

    let mut output = String::new();
    labeled_scalar(
        &mut output,
        "feed_parquet_run_rows",
        &run.venue,
        run.rows.to_string(),
    );
    labeled_scalar(
        &mut output,
        "feed_parquet_run_new_physical_bytes",
        &run.venue,
        run.new_physical_bytes.to_string(),
    );
    labeled_scalar(
        &mut output,
        "feed_parquet_run_duration_seconds",
        &run.venue,
        prometheus_float(run.duration_seconds),
    );
    labeled_scalar(
        &mut output,
        "feed_parquet_run_success_timestamp_seconds",
        &run.venue,
        prometheus_float(run.success_timestamp_seconds),
    );
    metric_type(&mut output, "feed_parquet_source_cursor_lag_bytes");
    let mut sources: Vec<_> = run.sources.iter().collect();
    sources.sort_by(|left, right| {
        (&left.source, left.cursor_lag_bytes, &left.venue).cmp(&(
            &right.source,
            right.cursor_lag_bytes,
            &right.venue,
        ))
    });
    for value in sources {
        sample(
            &mut output,
            "feed_parquet_source_cursor_lag_bytes",
            &[("venue", &run.venue), ("source", &value.source)],
            &value.cursor_lag_bytes.to_string(),
        );
    }
    output
}

/// Atomically replace a node-exporter textfile and synchronize file and directory.
pub fn write_prometheus_atomic(path: impl AsRef<Path>, text: &str) -> Result<(), MetricsError> {
    let path = path.as_ref();
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        Some(_) => Path::new("."),
        None => return Err(MetricsError::InvalidPath(path.to_path_buf())),
    };
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| MetricsError::InvalidPath(path.to_path_buf()))?;
    fs::create_dir_all(parent).map_err(|source| io_error("create parent for", path, source))?;

    let (temp_path, mut temp_file) = loop {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(
            ".{file_name}.tmp-{}-{sequence}",
            std::process::id()
        ));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => break (candidate, file),
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(source) => return Err(io_error("create temporary file for", path, source)),
        }
    };

    let write_result = (|| {
        temp_file
            .write_all(text.as_bytes())
            .map_err(|source| io_error("write temporary file for", path, source))?;
        temp_file
            .flush()
            .map_err(|source| io_error("flush temporary file for", path, source))?;
        temp_file
            .sync_all()
            .map_err(|source| io_error("synchronize temporary file for", path, source))?;
        drop(temp_file);
        fs::rename(&temp_path, path).map_err(|source| io_error("replace", path, source))?;
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|source| io_error("synchronize parent for", path, source))?;
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    write_result
}

fn validate_config(config: &MetricsConfig) -> Result<BTreeSet<String>, MetricsError> {
    if config.history_days == 0 {
        return Err(MetricsError::InvalidConfig(
            "history_days must be greater than zero".to_owned(),
        ));
    }
    validate_reserve_ratio(config.reserve_ratio)?;
    let mut targets = BTreeSet::new();
    for target in &config.targets {
        if target.is_empty() || target.chars().any(char::is_control) {
            return Err(MetricsError::InvalidConfig(format!(
                "target ID {target:?} must be nonempty and contain no control characters"
            )));
        }
        targets.insert(target.clone());
    }
    Ok(targets)
}

fn validate_reserve_ratio(reserve_ratio: f64) -> Result<(), MetricsError> {
    if !reserve_ratio.is_finite() || !(0.0..1.0).contains(&reserve_ratio) {
        return Err(MetricsError::InvalidConfig(
            "reserve_ratio must be finite and in [0, 1)".to_owned(),
        ));
    }
    Ok(())
}

fn timestamp_in_window(timestamp_ms: u64, start: NaiveDate, end: NaiveDate) -> bool {
    i64::try_from(timestamp_ms)
        .ok()
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .is_some_and(|timestamp| {
            let date = timestamp.date_naive();
            date >= start && date <= end
        })
}

fn add_daily(
    values: &mut BTreeMap<(String, String, String), Totals>,
    venue: &str,
    dataset: &str,
    date: &str,
    bytes: u64,
    rows: u64,
) -> Result<(), MetricsError> {
    let totals = values
        .entry((venue.to_owned(), dataset.to_owned(), date.to_owned()))
        .or_default();
    totals.bytes = totals
        .bytes
        .checked_add(bytes)
        .ok_or(MetricsError::Overflow("daily local bytes"))?;
    totals.rows = totals
        .rows
        .checked_add(rows)
        .ok_or(MetricsError::Overflow("daily local rows"))?;
    checked_increment(&mut totals.parts, "daily local parts")
}

fn add_dataset(
    values: &mut BTreeMap<(String, String), Totals>,
    venue: &str,
    dataset: &str,
    bytes: u64,
    rows: u64,
    operation: &'static str,
) -> Result<(), MetricsError> {
    let totals = values
        .entry((venue.to_owned(), dataset.to_owned()))
        .or_default();
    totals.bytes = totals
        .bytes
        .checked_add(bytes)
        .ok_or(MetricsError::Overflow(operation))?;
    totals.rows = totals
        .rows
        .checked_add(rows)
        .ok_or(MetricsError::Overflow(operation))?;
    checked_increment(&mut totals.parts, operation)
}

fn checked_increment(value: &mut u64, operation: &'static str) -> Result<(), MetricsError> {
    *value = value
        .checked_add(1)
        .ok_or(MetricsError::Overflow(operation))?;
    Ok(())
}

fn effective_event_count(inventory: &InventoryState) -> Result<u64, MetricsError> {
    let mut count = u64::try_from(inventory.local_parts.len())
        .map_err(|_| MetricsError::Overflow("inventory event count"))?;
    count = count
        .checked_add(
            u64::try_from(inventory.completed_intervals.len())
                .map_err(|_| MetricsError::Overflow("inventory event count"))?,
        )
        .ok_or(MetricsError::Overflow("inventory event count"))?;
    count = count
        .checked_add(nested_len(&inventory.remote_verifications)?)
        .ok_or(MetricsError::Overflow("inventory event count"))?;
    count = count
        .checked_add(nested_len(&inventory.remote_conflicts)?)
        .ok_or(MetricsError::Overflow("inventory event count"))?;
    count = count
        .checked_add(nested_len(&inventory.delete_intents)?)
        .ok_or(MetricsError::Overflow("inventory event count"))?;
    count
        .checked_add(
            u64::try_from(inventory.locally_deleted.len())
                .map_err(|_| MetricsError::Overflow("inventory event count"))?,
        )
        .ok_or(MetricsError::Overflow("inventory event count"))
}

fn nested_len<T>(values: &BTreeMap<String, BTreeMap<String, T>>) -> Result<u64, MetricsError> {
    values.values().try_fold(0_u64, |total, values| {
        total
            .checked_add(
                u64::try_from(values.len())
                    .map_err(|_| MetricsError::Overflow("inventory event count"))?,
            )
            .ok_or(MetricsError::Overflow("inventory event count"))
    })
}

fn dataset_metrics(values: BTreeMap<(String, String), Totals>) -> Vec<DatasetMetrics> {
    values
        .into_iter()
        .map(|((venue, dataset), totals)| DatasetMetrics {
            venue,
            dataset,
            bytes: totals.bytes,
            parts: totals.parts,
        })
        .collect()
}

fn target_metrics(values: BTreeMap<String, Totals>) -> Vec<TargetMetrics> {
    values
        .into_iter()
        .map(|(target, totals)| TargetMetrics {
            target,
            bytes: totals.bytes,
            parts: totals.parts,
        })
        .collect()
}

fn ms_to_seconds(timestamp_ms: u64) -> f64 {
    timestamp_ms as f64 / 1_000.0
}

fn metric_type(output: &mut String, name: &str) {
    output.push_str("# TYPE ");
    output.push_str(name);
    output.push_str(" gauge\n");
}

fn scalar(output: &mut String, name: &str, value: String) {
    metric_type(output, name);
    sample(output, name, &[], &value);
}

fn labeled_scalar(output: &mut String, name: &str, venue: &str, value: String) {
    metric_type(output, name);
    sample(output, name, &[("venue", venue)], &value);
}

fn render_dataset_totals(
    output: &mut String,
    name: &str,
    values: &[DatasetMetrics],
    value: impl Fn(&DatasetMetrics) -> u64,
) {
    metric_type(output, name);
    let mut ordered: Vec<_> = values.iter().collect();
    ordered
        .sort_by(|left, right| (&left.venue, &left.dataset).cmp(&(&right.venue, &right.dataset)));
    for item in ordered {
        sample(
            output,
            name,
            &[("venue", &item.venue), ("dataset", &item.dataset)],
            &value(item).to_string(),
        );
    }
}

fn render_target_totals(
    output: &mut String,
    name: &str,
    values: &[TargetMetrics],
    value: impl Fn(&TargetMetrics) -> u64,
) {
    metric_type(output, name);
    let mut ordered: Vec<_> = values.iter().collect();
    ordered.sort_by(|left, right| left.target.cmp(&right.target));
    for item in ordered {
        sample(
            output,
            name,
            &[("target", &item.target)],
            &value(item).to_string(),
        );
    }
}

fn sample(output: &mut String, name: &str, labels: &[(&str, &str)], value: &str) {
    output.push_str(name);
    if !labels.is_empty() {
        output.push('{');
        for (index, (label, label_value)) in labels.iter().enumerate() {
            if index != 0 {
                output.push(',');
            }
            output.push_str(label);
            output.push_str("=\"");
            escape_label(output, label_value);
            output.push('"');
        }
        output.push('}');
    }
    output.push(' ');
    output.push_str(value);
    output.push('\n');
}

fn escape_label(output: &mut String, value: &str) {
    for character in value.chars() {
        match character {
            '\\' => output.push_str("\\\\"),
            '"' => output.push_str("\\\""),
            '\n' => output.push_str("\\n"),
            other => output.push(other),
        }
    }
}

fn prometheus_float(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "+Inf".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        value.to_string()
    }
}

fn io_error(operation: &'static str, path: &Path, source: io::Error) -> MetricsError {
    MetricsError::Io {
        operation,
        path: path.to_path_buf(),
        source,
    }
}
