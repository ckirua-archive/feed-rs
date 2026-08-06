use feed_parquet::{
    render_capacity_prometheus, retain_verified_parts, snapshot_metrics, sync_inventory_to_s3,
    write_prometheus_atomic, InventoryStore, MetricsConfig, RetentionConfig, S3TargetConfig,
    S3UploadConfig, MAX_SINGLE_PUT_BYTES,
};
use std::collections::BTreeSet;
use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

const MILLIS_PER_DAY: u64 = 86_400_000;
const USAGE: &str = "Usage:
  feed-archive-lifecycle sync-s3 --archive PATH --endpoint HTTPS_URL --region REGION --bucket BUCKET [--prefix PREFIX] [--path-style true|false] [--expected-target-id ID] [--max-object-bytes N] [--max-objects N] [--max-bytes N]
  feed-archive-lifecycle target-id --endpoint HTTPS_URL --region REGION --bucket BUCKET [--prefix PREFIX] [--path-style true|false]
  feed-archive-lifecycle retain --archive PATH --cursor-dir PATH --target-id ID --grace-days N --start-free-bytes N --target-free-bytes N --max-delete-bytes N --max-delete-files N [--dry-run]
  feed-archive-lifecycle metrics --archive PATH --output PATH [--target-id ID ...] [--history-days N] [--reserve-ratio FLOAT]

Options:
  --archive PATH             Existing local Parquet archive root
  --endpoint HTTPS_URL       S3-compatible HTTPS origin
  --region REGION            S3 region
  --bucket BUCKET            S3 bucket
  --prefix PREFIX            Object-key prefix [default: empty]
  --path-style true|false    Force path-style S3 requests [default: false]
  --expected-target-id ID    Require sync target identity to match before any I/O
  --max-object-bytes N       Largest object eligible for one PUT [default: 5368709120]
  --max-objects N            Maximum objects selected per run [default: 128]
  --max-bytes N              Maximum bytes selected per run [default: 5368709120]
  --cursor-dir PATH          Existing archive cursor directory
  --target-id ID             Verified remote target ID; repeatable for metrics
  --grace-days N             Whole days after remote verification before deletion
  --start-free-bytes N       Start retention below this available capacity
  --target-free-bytes N      Stop retention at this available capacity
  --max-delete-bytes N       Maximum bytes deleted per run
  --max-delete-files N       Maximum files deleted per run
  --dry-run                  Report eligible retention without deleting
  --output PATH              Prometheus textfile to replace atomically
  --history-days N           UTC dates retained in metrics [default: 31]
  --reserve-ratio FLOAT      Reserved filesystem capacity fraction [default: 0.2]
  -h, --help                 Print help";

struct SyncOptions {
    archive: PathBuf,
    target: S3TargetConfig,
    upload: S3UploadConfig,
    target_id: String,
}

struct RetainOptions {
    archive: PathBuf,
    cursor_dir: PathBuf,
    target_id: String,
    grace_ms: u64,
    start_free_bytes: u64,
    target_free_bytes: u64,
    max_delete_bytes: u64,
    max_delete_files: u64,
    dry_run: bool,
}

struct MetricsOptions {
    archive: PathBuf,
    output: PathBuf,
    config: MetricsConfig,
}

enum Command {
    Sync(SyncOptions),
    TargetId(String),
    Retain(RetainOptions),
    Metrics(MetricsOptions),
}

enum Parsed {
    Help,
    Run(Command),
}

#[tokio::main]
async fn main() -> ExitCode {
    match parse_args(env::args_os().skip(1)) {
        Ok(Parsed::Help) => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Ok(Parsed::Run(command)) => match run(command).await {
            Ok(summary) => {
                println!("{summary}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("error: {error}");
                ExitCode::from(1)
            }
        },
        Err(error) => {
            eprintln!("error: {error}\n\n{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn parse_args(args: impl Iterator<Item = OsString>) -> Result<Parsed, String> {
    let args = args
        .map(|value| {
            value
                .into_string()
                .map_err(|_| "arguments must be valid UTF-8".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;

    if matches!(args.as_slice(), [flag] if is_help(flag)) {
        return Ok(Parsed::Help);
    }
    if let [command, flag] = args.as_slice() {
        if is_help(flag) {
            parse_command_name(command)?;
            return Ok(Parsed::Help);
        }
    }

    let command = args.first().ok_or_else(|| "missing command".to_owned())?;
    if command.starts_with('-') {
        return Err(format!("expected command before option `{command}`"));
    }
    match parse_command_name(command)? {
        "sync-s3" => parse_sync(&args[1..]).map(|value| Parsed::Run(Command::Sync(value))),
        "target-id" => {
            parse_target_id(&args[1..]).map(|value| Parsed::Run(Command::TargetId(value)))
        }
        "retain" => parse_retain(&args[1..]).map(|value| Parsed::Run(Command::Retain(value))),
        "metrics" => parse_metrics(&args[1..]).map(|value| Parsed::Run(Command::Metrics(value))),
        _ => unreachable!(),
    }
}

fn is_help(value: &str) -> bool {
    matches!(value, "-h" | "--help")
}

fn parse_command_name(value: &str) -> Result<&str, String> {
    match value {
        "sync-s3" | "target-id" | "retain" | "metrics" => Ok(value),
        _ => Err(format!(
            "unknown command `{value}`; expected sync-s3, target-id, retain, or metrics"
        )),
    }
}

fn parse_sync(args: &[String]) -> Result<SyncOptions, String> {
    let mut archive = None;
    let mut endpoint = None;
    let mut region = None;
    let mut bucket = None;
    let mut prefix = None;
    let mut path_style = None;
    let mut expected_target_id = None;
    let mut max_object_bytes = None;
    let mut max_objects = None;
    let mut max_bytes = None;
    let mut index = 0;
    while index < args.len() {
        let flag = &args[index];
        let duplicate = match flag.as_str() {
            "--archive" => archive.is_some(),
            "--endpoint" => endpoint.is_some(),
            "--region" => region.is_some(),
            "--bucket" => bucket.is_some(),
            "--prefix" => prefix.is_some(),
            "--path-style" => path_style.is_some(),
            "--expected-target-id" => expected_target_id.is_some(),
            "--max-object-bytes" => max_object_bytes.is_some(),
            "--max-objects" => max_objects.is_some(),
            "--max-bytes" => max_bytes.is_some(),
            _ => return Err(format!("unknown argument `{flag}` for `sync-s3`")),
        };
        if duplicate {
            return Err(format!("duplicate argument `{flag}`"));
        }
        let value = option_value(args, index, flag)?;
        match flag.as_str() {
            "--archive" => archive = Some(parse_path(flag, value)?),
            "--endpoint" => endpoint = Some(parse_text(flag, value, false)?),
            "--region" => region = Some(parse_text(flag, value, false)?),
            "--bucket" => bucket = Some(parse_text(flag, value, false)?),
            "--prefix" => prefix = Some(parse_text(flag, value, true)?),
            "--path-style" => path_style = Some(parse_bool(flag, value)?),
            "--expected-target-id" => expected_target_id = Some(parse_text(flag, value, false)?),
            "--max-object-bytes" => {
                let parsed = parse_positive_u64(flag, value)?;
                if parsed > MAX_SINGLE_PUT_BYTES {
                    return Err(format!(
                        "invalid value for `{flag}`; must not exceed {MAX_SINGLE_PUT_BYTES}"
                    ));
                }
                max_object_bytes = Some(parsed);
            }
            "--max-objects" => max_objects = Some(parse_positive_usize(flag, value)?),
            "--max-bytes" => max_bytes = Some(parse_positive_u64(flag, value)?),
            _ => unreachable!(),
        }
        index += 2;
    }

    let archive = required(archive, "--archive")?;
    let (target, target_id) = parse_s3_target(
        endpoint,
        region,
        bucket,
        prefix.unwrap_or_default(),
        path_style.unwrap_or(false),
    )?;
    if expected_target_id
        .as_deref()
        .is_some_and(|expected| expected != target_id.as_str())
    {
        return Err("configured S3 target does not match `--expected-target-id`".to_owned());
    }
    let defaults = S3UploadConfig::default();
    let upload = S3UploadConfig {
        max_object_bytes: max_object_bytes.unwrap_or(defaults.max_object_bytes),
        max_objects_per_run: max_objects.unwrap_or(defaults.max_objects_per_run),
        max_bytes_per_run: max_bytes.unwrap_or(defaults.max_bytes_per_run),
    };
    Ok(SyncOptions {
        archive,
        target,
        upload,
        target_id,
    })
}

fn parse_target_id(args: &[String]) -> Result<String, String> {
    let mut endpoint = None;
    let mut region = None;
    let mut bucket = None;
    let mut prefix = None;
    let mut path_style = None;
    let mut index = 0;
    while index < args.len() {
        let flag = &args[index];
        let duplicate = match flag.as_str() {
            "--endpoint" => endpoint.is_some(),
            "--region" => region.is_some(),
            "--bucket" => bucket.is_some(),
            "--prefix" => prefix.is_some(),
            "--path-style" => path_style.is_some(),
            _ => return Err(format!("unknown argument `{flag}` for `target-id`")),
        };
        if duplicate {
            return Err(format!("duplicate argument `{flag}`"));
        }
        let value = option_value(args, index, flag)?;
        match flag.as_str() {
            "--endpoint" => endpoint = Some(parse_text(flag, value, false)?),
            "--region" => region = Some(parse_text(flag, value, false)?),
            "--bucket" => bucket = Some(parse_text(flag, value, false)?),
            "--prefix" => prefix = Some(parse_text(flag, value, true)?),
            "--path-style" => path_style = Some(parse_bool(flag, value)?),
            _ => unreachable!(),
        }
        index += 2;
    }

    parse_s3_target(
        endpoint,
        region,
        bucket,
        prefix.unwrap_or_default(),
        path_style.unwrap_or(false),
    )
    .map(|(_, target_id)| target_id)
}

fn parse_s3_target(
    endpoint: Option<String>,
    region: Option<String>,
    bucket: Option<String>,
    prefix: String,
    path_style: bool,
) -> Result<(S3TargetConfig, String), String> {
    let target = S3TargetConfig {
        endpoint: required(endpoint, "--endpoint")?,
        region: required(region, "--region")?,
        bucket: required(bucket, "--bucket")?,
        prefix,
        path_style,
    };
    let target_id = target.target_id().map_err(|error| error.to_string())?;
    Ok((target, target_id))
}

fn parse_retain(args: &[String]) -> Result<RetainOptions, String> {
    let mut archive = None;
    let mut cursor_dir = None;
    let mut target_id = None;
    let mut grace_days = None;
    let mut start_free_bytes = None;
    let mut target_free_bytes = None;
    let mut max_delete_bytes = None;
    let mut max_delete_files = None;
    let mut dry_run = false;
    let mut index = 0;
    while index < args.len() {
        let flag = &args[index];
        if flag == "--dry-run" {
            if dry_run {
                return Err("duplicate argument `--dry-run`".to_owned());
            }
            dry_run = true;
            index += 1;
            continue;
        }
        let duplicate = match flag.as_str() {
            "--archive" => archive.is_some(),
            "--cursor-dir" => cursor_dir.is_some(),
            "--target-id" => target_id.is_some(),
            "--grace-days" => grace_days.is_some(),
            "--start-free-bytes" => start_free_bytes.is_some(),
            "--target-free-bytes" => target_free_bytes.is_some(),
            "--max-delete-bytes" => max_delete_bytes.is_some(),
            "--max-delete-files" => max_delete_files.is_some(),
            _ => return Err(format!("unknown argument `{flag}` for `retain`")),
        };
        if duplicate {
            return Err(format!("duplicate argument `{flag}`"));
        }
        let value = option_value(args, index, flag)?;
        match flag.as_str() {
            "--archive" => archive = Some(parse_path(flag, value)?),
            "--cursor-dir" => cursor_dir = Some(parse_path(flag, value)?),
            "--target-id" => target_id = Some(parse_text(flag, value, false)?),
            "--grace-days" => {
                grace_days = Some(
                    parse_positive_u64(flag, value)?
                        .checked_mul(MILLIS_PER_DAY)
                        .ok_or_else(|| format!("value for `{flag}` overflows milliseconds"))?,
                );
            }
            "--start-free-bytes" => start_free_bytes = Some(parse_positive_u64(flag, value)?),
            "--target-free-bytes" => target_free_bytes = Some(parse_positive_u64(flag, value)?),
            "--max-delete-bytes" => max_delete_bytes = Some(parse_positive_u64(flag, value)?),
            "--max-delete-files" => max_delete_files = Some(parse_positive_u64(flag, value)?),
            _ => unreachable!(),
        }
        index += 2;
    }

    let archive = required(archive, "--archive")?;
    let cursor_dir = required(cursor_dir, "--cursor-dir")?;
    let target_id = required(target_id, "--target-id")?;
    let grace_ms = required(grace_days, "--grace-days")?;
    let start_free_bytes = required(start_free_bytes, "--start-free-bytes")?;
    let target_free_bytes = required(target_free_bytes, "--target-free-bytes")?;
    let max_delete_bytes = required(max_delete_bytes, "--max-delete-bytes")?;
    let max_delete_files = required(max_delete_files, "--max-delete-files")?;
    if target_free_bytes <= start_free_bytes {
        return Err("`--target-free-bytes` must be greater than `--start-free-bytes`".to_owned());
    }
    Ok(RetainOptions {
        archive,
        cursor_dir,
        target_id,
        grace_ms,
        start_free_bytes,
        target_free_bytes,
        max_delete_bytes,
        max_delete_files,
        dry_run,
    })
}

fn parse_metrics(args: &[String]) -> Result<MetricsOptions, String> {
    let mut archive = None;
    let mut output = None;
    let mut targets = Vec::new();
    let mut unique_targets = BTreeSet::new();
    let mut history_days = None;
    let mut reserve_ratio = None;
    let mut index = 0;
    while index < args.len() {
        let flag = &args[index];
        let duplicate = match flag.as_str() {
            "--archive" => archive.is_some(),
            "--output" => output.is_some(),
            "--target-id" => false,
            "--history-days" => history_days.is_some(),
            "--reserve-ratio" => reserve_ratio.is_some(),
            _ => return Err(format!("unknown argument `{flag}` for `metrics`")),
        };
        if duplicate {
            return Err(format!("duplicate argument `{flag}`"));
        }
        let value = option_value(args, index, flag)?;
        match flag.as_str() {
            "--archive" => archive = Some(parse_path(flag, value)?),
            "--output" => output = Some(parse_path(flag, value)?),
            "--target-id" => {
                let target = parse_text(flag, value, false)?;
                if !unique_targets.insert(target.clone()) {
                    return Err("duplicate value for `--target-id`".to_owned());
                }
                targets.push(target);
            }
            "--history-days" => history_days = Some(parse_positive_u32(flag, value)?),
            "--reserve-ratio" => {
                let parsed = value.parse::<f64>().map_err(|_| {
                    format!("invalid value for `{flag}`; expected a finite number in (0, 1)")
                })?;
                if !parsed.is_finite() || !(0.0 < parsed && parsed < 1.0) {
                    return Err(format!(
                        "invalid value for `{flag}`; expected a finite number in (0, 1)"
                    ));
                }
                reserve_ratio = Some(parsed);
            }
            _ => unreachable!(),
        }
        index += 2;
    }
    let defaults = MetricsConfig::default();
    Ok(MetricsOptions {
        archive: required(archive, "--archive")?,
        output: required(output, "--output")?,
        config: MetricsConfig {
            history_days: history_days.unwrap_or(defaults.history_days),
            reserve_ratio: reserve_ratio.unwrap_or(defaults.reserve_ratio),
            targets,
        },
    })
}

fn option_value<'a>(args: &'a [String], index: usize, flag: &str) -> Result<&'a String, String> {
    let value = args
        .get(index + 1)
        .ok_or_else(|| format!("missing value for `{flag}`"))?;
    if value.starts_with("--") {
        return Err(format!("missing value for `{flag}`"));
    }
    Ok(value)
}

fn required<T>(value: Option<T>, flag: &str) -> Result<T, String> {
    value.ok_or_else(|| format!("missing required argument `{flag}`"))
}

fn parse_path(flag: &str, value: &str) -> Result<PathBuf, String> {
    if value.is_empty() {
        return Err(format!("value for `{flag}` must not be empty"));
    }
    Ok(PathBuf::from(value))
}

fn parse_text(flag: &str, value: &str, allow_empty: bool) -> Result<String, String> {
    if (!allow_empty && value.is_empty())
        || value.chars().any(char::is_control)
        || value.trim() != value
    {
        return Err(format!(
            "value for `{flag}` must {}contain no surrounding whitespace or control characters",
            if allow_empty { "" } else { "be nonempty and " }
        ));
    }
    Ok(value.to_owned())
}

fn parse_bool(flag: &str, value: &str) -> Result<bool, String> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!(
            "invalid value for `{flag}`; expected `true` or `false`"
        )),
    }
}

fn parse_positive_u64(flag: &str, value: &str) -> Result<u64, String> {
    let parsed = value
        .parse::<u64>()
        .map_err(|_| format!("invalid value for `{flag}`; expected a positive integer"))?;
    if parsed == 0 {
        return Err(format!(
            "invalid value `0` for `{flag}`; must be greater than zero"
        ));
    }
    Ok(parsed)
}

fn parse_positive_u32(flag: &str, value: &str) -> Result<u32, String> {
    let parsed = value
        .parse::<u32>()
        .map_err(|_| format!("invalid value for `{flag}`; expected a positive integer"))?;
    if parsed == 0 {
        return Err(format!(
            "invalid value `0` for `{flag}`; must be greater than zero"
        ));
    }
    Ok(parsed)
}

fn parse_positive_usize(flag: &str, value: &str) -> Result<usize, String> {
    let parsed = value
        .parse::<usize>()
        .map_err(|_| format!("invalid value for `{flag}`; expected a positive integer"))?;
    if parsed == 0 {
        return Err(format!(
            "invalid value `0` for `{flag}`; must be greater than zero"
        ));
    }
    Ok(parsed)
}

async fn run(command: Command) -> Result<String, String> {
    match command {
        Command::TargetId(target_id) => Ok(format!("target_id={target_id}")),
        Command::Sync(options) => {
            validate_existing_directory("archive", &options.archive)?;
            let report = sync_inventory_to_s3(&options.archive, &options.target, &options.upload)
                .await
                .map_err(|error| error.to_string())?;
            if report.target_id != options.target_id {
                return Err("S3 synchronization returned an inconsistent target ID".to_owned());
            }
            Ok(format!(
                "operation=sync-s3 target_id={} selected={} uploaded={} reconciled={} already_verified={} conflicts={} bytes={}",
                report.target_id,
                report.selected,
                report.uploaded,
                report.reconciled,
                report.already_verified,
                report.conflicts,
                report.bytes
            ))
        }
        Command::Retain(options) => {
            validate_existing_directory("archive", &options.archive)?;
            validate_existing_directory("cursor directory", &options.cursor_dir)?;
            let config = RetentionConfig {
                archive_root: options.archive,
                cursor_directory: options.cursor_dir,
                target_id: options.target_id,
                grace_ms: options.grace_ms,
                start_free_bytes: options.start_free_bytes,
                target_free_bytes: options.target_free_bytes,
                max_delete_bytes: options.max_delete_bytes,
                max_delete_files: options.max_delete_files,
                dry_run: options.dry_run,
                now_ms: system_now_ms()?,
            };
            let report = retain_verified_parts(&config).map_err(|error| error.to_string())?;
            Ok(format!(
                "operation=retain dry_run={} initial_free_bytes={} final_free_bytes={} examined_files={} eligible_files={} deleted_files={} deleted_bytes={} would_delete_files={} would_delete_bytes={} recovered_files={} recovered_bytes={} skipped_grace={} skipped_clock_rollback={} skipped_cursor={} skipped_remote={} skipped_conflict={} skipped_local_mismatch={} stopped_at_target={} stopped_at_limit={}",
                config.dry_run,
                report.initial_free_bytes,
                report.final_free_bytes,
                report.examined_files,
                report.eligible_files,
                report.deleted_files,
                report.deleted_bytes,
                report.would_delete_files,
                report.would_delete_bytes,
                report.recovered_files,
                report.recovered_bytes,
                report.skipped_grace,
                report.skipped_clock_rollback,
                report.skipped_cursor,
                report.skipped_remote,
                report.skipped_conflict,
                report.skipped_local_mismatch,
                report.stopped_at_target,
                report.stopped_at_limit
            ))
        }
        Command::Metrics(options) => {
            validate_existing_directory("archive", &options.archive)?;
            validate_output_parent(&options.output)?;
            let inventory = InventoryStore::new(&options.archive)
                .load()
                .map_err(|error| error.to_string())?;
            let snapshot = snapshot_metrics(
                &inventory,
                &options.archive,
                system_now_ms()?,
                &options.config,
            )
            .map_err(|error| error.to_string())?;
            let text = render_capacity_prometheus(&snapshot);
            write_prometheus_atomic(&options.output, &text).map_err(|error| error.to_string())?;
            Ok(format!(
                "operation=metrics inventory_events={} invalid_states={} daily_series={} current_series={} remote_series={} pending_series={} deleted_series={}",
                snapshot.inventory_event_count,
                snapshot.inventory_invalid_state_count,
                snapshot.daily_local.len(),
                snapshot.current_local.len(),
                snapshot.remote_verified.len(),
                snapshot.pending_upload.len(),
                snapshot.deleted.len()
            ))
        }
    }
}

fn validate_existing_directory(name: &str, path: &Path) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|source| format!("could not access {name} directory: {source}"))?;
    if !metadata.file_type().is_dir() {
        return Err(format!("{name} path is not a directory"));
    }
    Ok(())
}

fn validate_output_parent(path: &Path) -> Result<(), String> {
    if path.file_name().is_none() {
        return Err("metrics output path must have a file name".to_owned());
    }
    let parent = path
        .parent()
        .ok_or_else(|| "metrics output path must have a parent directory".to_owned())?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    validate_existing_directory("metrics output parent", parent)
}

fn system_now_ms() -> Result<u64, String> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_owned())?;
    u64::try_from(duration.as_millis()).map_err(|_| "system time overflows milliseconds".to_owned())
}
