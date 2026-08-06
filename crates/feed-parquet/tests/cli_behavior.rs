use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::json;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};
static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-cli-behavior-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn join(&self, child: impl AsRef<Path>) -> PathBuf {
        self.0.join(child)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn feed_archive(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_feed-archive"))
        .args(args)
        .output()
        .unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn labeled_metric(text: &str, name: &str, labels: &str) -> u64 {
    let prefix = format!("{name}{{{labels}}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("missing labeled metric {name}{{{labels}}}"))
        .parse()
        .unwrap()
}

fn assert_run_metrics_only(text: &str, venue: &str) {
    for line in text.lines().filter(|line| !line.is_empty()) {
        let sample = line
            .strip_prefix("# TYPE ")
            .or_else(|| line.strip_prefix("# HELP "))
            .unwrap_or(line);
        let name_end = sample
            .find(|character| character == '{' || character == ' ')
            .unwrap_or(sample.len());
        let name = &sample[..name_end];
        assert!(
            matches!(
                name,
                "feed_parquet_run_rows"
                    | "feed_parquet_run_new_physical_bytes"
                    | "feed_parquet_run_duration_seconds"
                    | "feed_parquet_run_success_timestamp_seconds"
                    | "feed_parquet_source_cursor_lag_bytes"
            ),
            "run textfile contains capacity metric family {name}"
        );
        if !line.starts_with('#') {
            let expected_prefix = if name == "feed_parquet_source_cursor_lag_bytes" {
                format!("{name}{{venue=\"{venue}\",source=\"")
            } else {
                format!("{name}{{venue=\"{venue}\"}} ")
            };
            assert!(
                line.starts_with(&expected_prefix),
                "run metric sample lacks canonical venue label: {line}"
            );
        }
    }
}

fn required_args(root: &TestDir) -> [String; 6] {
    [
        "--journal".to_owned(),
        root.join("journal").display().to_string(),
        "--archive".to_owned(),
        root.join("archive").display().to_string(),
        "--cursor-dir".to_owned(),
        root.join("cursors").display().to_string(),
    ]
}

fn string_refs(values: &[String]) -> Vec<&str> {
    values.iter().map(String::as_str).collect()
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

fn archived_row_count(paths: &[PathBuf]) -> usize {
    paths
        .iter()
        .map(|path| {
            ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
                .unwrap()
                .build()
                .unwrap()
                .map(|batch| batch.unwrap().num_rows())
                .sum::<usize>()
        })
        .sum()
}

#[test]
fn help_is_successful_and_lists_the_stable_interface() {
    let output = feed_archive(&["--help"]);

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    let stdout = stdout(&output);
    assert!(stdout.starts_with(
        "Usage: feed-archive <hip3|deribit|kraken|okx|binance|bybit|lighter> --journal <path> --archive <path> --cursor-dir <path>"
    ));
    assert!(stdout.contains("--batch-size <N>"));
    assert!(stdout.contains("--compression-level <N>"));
    assert!(stdout.contains("--row-group-size <N>"));
    assert!(stdout.contains("--metrics-file <PATH>"));
    assert!(!stdout.contains("--metrics-history-days"));
    assert!(stdout.contains("canonical feed-* names"));
}

#[test]
fn unknown_and_duplicate_arguments_fail_before_creating_cursor_directory() {
    let root = TestDir::new();
    let required = required_args(&root);
    let mut unknown = vec!["okx"];
    unknown.extend(string_refs(&required));
    unknown.push("--wat");
    unknown.push("value");

    let output = feed_archive(&unknown);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).starts_with("error: unknown argument `--wat`\n\nUsage:"));
    assert!(!root.join("cursors").exists());

    let mut duplicate = vec!["okx"];
    duplicate.extend(string_refs(&required));
    duplicate.extend(["--archive", "other-archive"]);
    let output = feed_archive(&duplicate);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).starts_with("error: duplicate argument `--archive`\n\nUsage:"));
    assert!(!root.join("cursors").exists());
}

#[test]
fn zero_batch_and_row_group_sizes_are_rejected_before_data_access() {
    for flag in ["--batch-size", "--row-group-size"] {
        let root = TestDir::new();
        let required = required_args(&root);
        let mut args = vec!["okx"];
        args.extend(string_refs(&required));
        args.extend([flag, "0"]);

        let output = feed_archive(&args);
        assert_eq!(output.status.code(), Some(2));
        assert!(stderr(&output).starts_with(&format!(
            "error: invalid value `0` for `{flag}`; must be greater than zero\n\nUsage:"
        )));
        assert!(!root.join("cursors").exists());
    }
}

#[test]
fn removed_metrics_history_flag_is_rejected_before_data_access() {
    let root = TestDir::new();
    let required = required_args(&root);
    let metrics = root.join("archive.prom").display().to_string();
    let mut args = vec!["okx"];
    args.extend(string_refs(&required));
    args.extend([
        "--metrics-file",
        metrics.as_str(),
        "--metrics-history-days",
        "7",
    ]);

    let output = feed_archive(&args);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).starts_with("error: unknown argument `--metrics-history-days`\n\nUsage:")
    );
    assert!(!root.join("archive").exists());
    assert!(!root.join("cursors").exists());
    assert!(!root.join("archive.prom").exists());
}

#[test]
fn stream_is_restricted_to_hip3_and_deribit() {
    for venue in ["kraken", "okx", "binance", "bybit", "lighter"] {
        let root = TestDir::new();
        let required = required_args(&root);
        let mut args = vec![venue];
        args.extend(string_refs(&required));
        args.extend(["--stream", "symbols"]);

        let output = feed_archive(&args);
        assert_eq!(output.status.code(), Some(2));
        assert!(stderr(&output).starts_with(&format!(
            "error: `--stream` is not valid for {venue}; it is supported only for hip3 and deribit\n\nUsage:"
        )));
        assert!(!root.join("cursors").exists());
    }
}

#[test]
fn journal_paths_are_validated_before_creating_archive_state() {
    for venue in ["hip3", "deribit", "kraken", "okx", "binance", "bybit", "lighter"] {
        let root = TestDir::new();
        let required = required_args(&root);
        let mut args = vec![venue];
        args.extend(string_refs(&required));

        let output = feed_archive(&args);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(
            stderr(&output).contains("could not access"),
            "{}",
            stderr(&output)
        );
        assert!(!root.join("archive").exists());
        assert!(!root.join("cursors").exists());
    }

    for venue in ["hip3", "deribit", "kraken", "okx", "binance", "bybit", "lighter"] {
        let root = TestDir::new();
        let journal = root.join("journal");
        if matches!(venue, "hip3" | "deribit") {
            File::create(&journal).unwrap();
        } else {
            fs::create_dir(&journal).unwrap();
        }
        let required = required_args(&root);
        let mut args = vec![venue];
        args.extend(string_refs(&required));

        let output = feed_archive(&args);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        let error = stderr(&output);
        let expected_type = if matches!(venue, "hip3" | "deribit") {
            "must be a directory"
        } else {
            "must be a regular file"
        };
        assert!(error.contains(expected_type), "{error}");
        assert!(!root.join("archive").exists());
        assert!(!root.join("cursors").exists());
    }
}

#[test]
fn okx_journal_is_drained_to_readable_parts_and_rerun_is_idempotent() {
    let root = TestDir::new();
    let journal = root.join("okx.jsonl");
    let archive = root.join("archive");
    let cursors = root.join("cursors");
    let mut file = File::create(&journal).unwrap();
    for (kind, symbol, received_at_ms) in [
        ("books", "BTC-USDT", 1_700_000_000_000u64),
        ("trades", "ETH-USDT", 1_700_000_000_001u64),
    ] {
        serde_json::to_writer(
            &mut file,
            &json!({
                "kind": kind,
                "symbol": symbol,
                "data": {"arg": {"channel": kind}, "data": [{"ts": received_at_ms.to_string()}]},
                "received_at_ms": received_at_ms,
            }),
        )
        .unwrap();
        file.write_all(b"\n").unwrap();
    }
    file.sync_all().unwrap();

    let journal_arg = journal.display().to_string();
    let archive_arg = archive.display().to_string();
    let cursors_arg = cursors.display().to_string();
    let args = [
        "okx",
        "--journal",
        journal_arg.as_str(),
        "--archive",
        archive_arg.as_str(),
        "--cursor-dir",
        cursors_arg.as_str(),
        "--batch-size",
        "1",
        "--row-group-size",
        "1",
    ];

    let first = feed_archive(&args);
    assert_eq!(first.status.code(), Some(0), "{}", stderr(&first));
    assert_eq!(stdout(&first), "okx:journal committed 2 rows\n");
    assert!(first.stderr.is_empty());

    let parts = part_files(&archive);
    assert_eq!(parts.len(), 2);
    assert_eq!(archived_row_count(&parts), 2);

    let cursor_path = cursors.join("okx--journal.cursor.json");
    let cursor_before = fs::read(&cursor_path).unwrap();

    let second = feed_archive(&args);
    assert_eq!(second.status.code(), Some(0), "{}", stderr(&second));
    assert_eq!(stdout(&second), "okx:journal committed 0 rows\n");
    assert!(second.stderr.is_empty());
    assert_eq!(part_files(&archive), parts);
    assert_eq!(fs::read(cursor_path).unwrap(), cursor_before);
}

#[test]
fn okx_metrics_report_run_only_durable_progress_and_replace_the_textfile() {
    let root = TestDir::new();
    let journal = root.join("okx.jsonl");
    let archive = root.join("archive");
    let cursors = root.join("cursors");
    let metrics = root.join("feed-parquet.prom");
    let mut file = File::create(&journal).unwrap();
    for (kind, symbol, received_at_ms) in [
        ("books", "BTC-USDT", 1_700_000_000_000u64),
        ("trades", "ETH-USDT", 1_700_000_000_001u64),
    ] {
        serde_json::to_writer(
            &mut file,
            &json!({
                "kind": kind,
                "symbol": symbol,
                "data": {"arg": {"channel": kind}, "data": [{"ts": received_at_ms.to_string()}]},
                "received_at_ms": received_at_ms,
            }),
        )
        .unwrap();
        file.write_all(b"\n").unwrap();
    }
    file.sync_all().unwrap();

    let journal_arg = journal.display().to_string();
    let archive_arg = archive.display().to_string();
    let cursors_arg = cursors.display().to_string();
    let metrics_arg = metrics.display().to_string();
    let args = [
        "okx",
        "--journal",
        journal_arg.as_str(),
        "--archive",
        archive_arg.as_str(),
        "--cursor-dir",
        cursors_arg.as_str(),
        "--batch-size",
        "1",
        "--row-group-size",
        "1",
        "--metrics-file",
        metrics_arg.as_str(),
    ];

    let first = feed_archive(&args);
    assert_eq!(first.status.code(), Some(0), "{}", stderr(&first));
    assert_eq!(stdout(&first), "okx:journal committed 2 rows\n");
    assert!(first.stderr.is_empty());
    let physical_bytes: u64 = part_files(&archive)
        .iter()
        .map(|path| fs::metadata(path).unwrap().len())
        .sum();
    let first_metrics = fs::read_to_string(&metrics).unwrap();
    assert_eq!(
        labeled_metric(&first_metrics, "feed_parquet_run_rows", "venue=\"okx\""),
        2
    );
    assert_eq!(
        labeled_metric(
            &first_metrics,
            "feed_parquet_run_new_physical_bytes",
            "venue=\"okx\""
        ),
        physical_bytes
    );
    assert_eq!(
        labeled_metric(
            &first_metrics,
            "feed_parquet_source_cursor_lag_bytes",
            "venue=\"okx\",source=\"journal\""
        ),
        0
    );
    assert!(first_metrics.contains("feed_parquet_run_duration_seconds{venue=\"okx\"} "));
    assert!(first_metrics.contains("feed_parquet_run_success_timestamp_seconds{venue=\"okx\"} "));
    assert_run_metrics_only(&first_metrics, "okx");

    OpenOptions::new()
        .append(true)
        .open(&metrics)
        .unwrap()
        .write_all(b"stale_tail 1\n")
        .unwrap();
    let second = feed_archive(&args);
    assert_eq!(second.status.code(), Some(0), "{}", stderr(&second));
    assert_eq!(stdout(&second), "okx:journal committed 0 rows\n");
    assert!(second.stderr.is_empty());
    let second_metrics = fs::read_to_string(&metrics).unwrap();
    assert!(!second_metrics.contains("stale_tail"));
    assert_eq!(
        second_metrics
            .matches("# TYPE feed_parquet_run_rows gauge\n")
            .count(),
        1
    );
    assert_eq!(
        labeled_metric(&second_metrics, "feed_parquet_run_rows", "venue=\"okx\""),
        0
    );
    assert_eq!(
        labeled_metric(
            &second_metrics,
            "feed_parquet_run_new_physical_bytes",
            "venue=\"okx\""
        ),
        0
    );
    assert_eq!(
        labeled_metric(
            &second_metrics,
            "feed_parquet_source_cursor_lag_bytes",
            "venue=\"okx\",source=\"journal\""
        ),
        0
    );
    assert_run_metrics_only(&second_metrics, "okx");
}

#[test]
fn okx_invocation_stops_at_the_tail_captured_before_concurrent_append() {
    // Two-row batches leave one invocation-time row and one spare slot in the final batch.
    const INITIAL_ROWS: usize = 129;

    let root = TestDir::new();
    let journal = root.join("okx.jsonl");
    let archive = root.join("archive");
    let cursors = root.join("cursors");
    let cursor = cursors.join("okx--journal.cursor.json");
    let mut file = File::create(&journal).unwrap();
    for index in 0..INITIAL_ROWS {
        serde_json::to_writer(
            &mut file,
            &json!({
                "kind": "books",
                "symbol": "BTC-USDT",
                "data": {"arg": {"channel": "books"}, "data": [{"ts": (1_700_000_000_000u64 + index as u64).to_string()}]},
                "received_at_ms": 1_700_000_000_000u64 + index as u64,
            }),
        )
        .unwrap();
        file.write_all(b"\n").unwrap();
    }
    file.sync_all().unwrap();
    let invocation_tail = file.metadata().unwrap().len();
    drop(file);

    let journal_arg = journal.display().to_string();
    let archive_arg = archive.display().to_string();
    let cursors_arg = cursors.display().to_string();
    let args = [
        "okx",
        "--journal",
        journal_arg.as_str(),
        "--archive",
        archive_arg.as_str(),
        "--cursor-dir",
        cursors_arg.as_str(),
        "--batch-size",
        "2",
        "--row-group-size",
        "1",
    ];
    let mut child = Command::new(env!("CARGO_BIN_EXE_feed-archive"))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while !cursor.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "feed-archive exited before its first durable cursor"
        );
        assert!(
            Instant::now() < deadline,
            "feed-archive did not publish its first durable cursor"
        );
        thread::yield_now();
    }

    let mut file = OpenOptions::new().append(true).open(&journal).unwrap();
    serde_json::to_writer(
        &mut file,
        &json!({
            "kind": "trades",
            "symbol": "ETH-USDT",
            "data": {"arg": {"channel": "trades"}, "data": [{"ts": "1700000009999"}]},
            "received_at_ms": 1_700_000_009_999u64,
        }),
    )
    .unwrap();
    file.write_all(b"\n").unwrap();
    file.sync_all().unwrap();
    let appended_tail = file.metadata().unwrap().len();
    assert!(appended_tail > invocation_tail);
    drop(file);

    let first = child.wait_with_output().unwrap();
    assert_eq!(first.status.code(), Some(0), "{}", stderr(&first));
    assert_eq!(
        stdout(&first),
        format!("okx:journal committed {INITIAL_ROWS} rows\n")
    );
    assert!(first.stderr.is_empty());

    let durable: serde_json::Value = serde_json::from_slice(&fs::read(&cursor).unwrap()).unwrap();
    assert_eq!(durable["offset"].as_u64(), Some(invocation_tail));
    let first_parts = part_files(&archive);
    assert_eq!(archived_row_count(&first_parts), INITIAL_ROWS);
    assert!(first_parts
        .iter()
        .all(|path| !path.to_string_lossy().contains("/dataset=trades/")));

    let second = feed_archive(&args);
    assert_eq!(second.status.code(), Some(0), "{}", stderr(&second));
    assert_eq!(stdout(&second), "okx:journal committed 1 rows\n");
    assert!(second.stderr.is_empty());
    let durable: serde_json::Value = serde_json::from_slice(&fs::read(&cursor).unwrap()).unwrap();
    assert_eq!(durable["offset"].as_u64(), Some(appended_tail));
    let all_parts = part_files(&archive);
    assert_eq!(archived_row_count(&all_parts), INITIAL_ROWS + 1);
    assert!(all_parts
        .iter()
        .any(|path| path.to_string_lossy().contains("/dataset=trades/")));
}
