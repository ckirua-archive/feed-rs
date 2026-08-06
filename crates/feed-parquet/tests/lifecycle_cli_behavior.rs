use std::fs;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-lifecycle-cli-{}-{sequence}",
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

fn lifecycle(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_feed-archive-lifecycle"))
        .args(args)
        .output()
        .unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

fn target_id(output: &Output) -> String {
    assert_eq!(output.status.code(), Some(0), "{}", stderr(output));
    assert!(output.stderr.is_empty());
    let line = stdout(output);
    let value = line
        .strip_prefix("target_id=")
        .and_then(|value| value.strip_suffix('\n'))
        .expect("target-id output must be exactly one assignment");
    assert_eq!(value.len(), 64);
    assert!(value
        .bytes()
        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
    value.to_owned()
}

fn refs(values: &[String]) -> Vec<&str> {
    values.iter().map(String::as_str).collect()
}

fn sync_args(archive: &Path) -> Vec<String> {
    vec![
        "sync-s3".to_owned(),
        "--archive".to_owned(),
        archive.display().to_string(),
        "--endpoint".to_owned(),
        "https://objects.example.test".to_owned(),
        "--region".to_owned(),
        "test-1".to_owned(),
        "--bucket".to_owned(),
        "archive".to_owned(),
    ]
}

fn target_id_args() -> Vec<String> {
    vec![
        "target-id".to_owned(),
        "--endpoint".to_owned(),
        "https://objects.example.test".to_owned(),
        "--region".to_owned(),
        "test-1".to_owned(),
        "--bucket".to_owned(),
        "archive".to_owned(),
    ]
}

fn retain_args(archive: &Path, cursors: &Path) -> Vec<String> {
    vec![
        "retain".to_owned(),
        "--archive".to_owned(),
        archive.display().to_string(),
        "--cursor-dir".to_owned(),
        cursors.display().to_string(),
        "--target-id".to_owned(),
        "target-a".to_owned(),
        "--grace-days".to_owned(),
        "1".to_owned(),
        "--start-free-bytes".to_owned(),
        "1".to_owned(),
        "--target-free-bytes".to_owned(),
        "2".to_owned(),
        "--max-delete-bytes".to_owned(),
        "1".to_owned(),
        "--max-delete-files".to_owned(),
        "1".to_owned(),
    ]
}

fn retain_journals_args(archive: &Path, cursors: &Path, venue_root: &Path) -> Vec<String> {
    vec![
        "retain-journals".to_owned(),
        "--archive".to_owned(),
        archive.display().to_string(),
        "--cursor-dir".to_owned(),
        cursors.display().to_string(),
        "--target-id".to_owned(),
        "target-a".to_owned(),
        "--venue-root".to_owned(),
        venue_root.display().to_string(),
        "--min-age-days".to_owned(),
        "7".to_owned(),
        "--max-delete-bytes".to_owned(),
        "1".to_owned(),
        "--max-delete-trees".to_owned(),
        "1".to_owned(),
    ]
}

fn metrics_args(archive: &Path, output: &Path) -> Vec<String> {
    vec![
        "metrics".to_owned(),
        "--archive".to_owned(),
        archive.display().to_string(),
        "--output".to_owned(),
        output.display().to_string(),
    ]
}

fn assert_parse_error_without_archive(args: &[String], archive: &Path) {
    let output = lifecycle(&refs(args));
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    assert!(output.stdout.is_empty());
    assert!(
        stderr(&output).contains("\n\nUsage:"),
        "{}",
        stderr(&output)
    );
    assert!(!archive.exists());
}

fn replace_value(args: &mut [String], flag: &str, value: &str) {
    let index = args.iter().position(|candidate| candidate == flag).unwrap();
    args[index + 1] = value.to_owned();
}

fn stable_metrics(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| !line.contains("feed_parquet_disk_"))
        .collect()
}

fn with_missing_value(mut args: Vec<String>, flag: &str) -> Vec<String> {
    if let Some(index) = args.iter().position(|candidate| candidate == flag) {
        args.drain(index..=index + 1);
    }
    args.push(flag.to_owned());
    args
}

#[test]
fn help_is_exact_successful_and_available_for_every_command() {
    let expected_start = "Usage:\n  feed-archive-lifecycle sync-s3 --archive PATH --endpoint HTTPS_URL --region REGION --bucket BUCKET";
    for args in [
        vec!["--help"],
        vec!["-h"],
        vec!["sync-s3", "--help"],
        vec!["target-id", "--help"],
        vec!["retain", "-h"],
        vec!["retain-journals", "--help"],
        vec!["metrics", "--help"],
    ] {
        let output = lifecycle(&args);
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stderr.is_empty());
        let text = stdout(&output);
        assert!(text.starts_with(expected_start));
        assert!(text.contains("[--target-id ID ...]"));
        assert!(text.contains("feed-archive-lifecycle target-id --endpoint HTTPS_URL"));
        assert!(text.contains("feed-archive-lifecycle retain-journals --archive PATH"));
        assert!(text.contains("[--expected-target-id ID]"));
        assert!(text.contains("--path-style true|false"));
        assert!(text.ends_with("  -h, --help                 Print help\n"));
    }
}

#[test]
fn missing_unknown_and_mixed_help_arguments_are_parse_errors() {
    for args in [
        vec![],
        vec!["unknown"],
        vec!["--wat"],
        vec!["target-id", "--help", "--endpoint", "unused"],
        vec!["sync-s3", "--help", "--archive", "unused"],
        vec!["metrics", "-h", "extra"],
    ] {
        let output = lifecycle(&args);
        assert_eq!(output.status.code(), Some(2), "args={args:?}");
        assert!(output.stdout.is_empty());
        assert!(stderr(&output).contains("\n\nUsage:"));
    }
}

#[test]
fn every_single_value_option_and_dry_run_reject_duplicates_before_side_effects() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");

    let sync = sync_args(&archive);
    for flag in [
        "--archive",
        "--endpoint",
        "--region",
        "--bucket",
        "--prefix",
        "--expected-target-id",
        "--path-style",
        "--max-object-bytes",
        "--max-objects",
        "--max-bytes",
    ] {
        let mut args = sync.clone();
        let index = args.iter().position(|candidate| candidate == flag);
        let value = index
            .map(|position| args[position + 1].clone())
            .unwrap_or_else(|| match flag {
                "--prefix" => "prefix".to_owned(),
                "--path-style" => "true".to_owned(),
                "--expected-target-id" => "expected".to_owned(),
                "--max-object-bytes" | "--max-objects" | "--max-bytes" => "1".to_owned(),
                _ => unreachable!(),
            });
        args.extend([flag.to_owned(), value]);
        if index.is_none() {
            args.extend([flag.to_owned(), "other".to_owned()]);
        }
        assert_parse_error_without_archive(&args, &archive);
    }

    let target = target_id_args();
    for flag in [
        "--endpoint",
        "--region",
        "--bucket",
        "--prefix",
        "--path-style",
    ] {
        let mut args = target.clone();
        let index = args.iter().position(|candidate| candidate == flag);
        let value = index
            .map(|position| args[position + 1].clone())
            .unwrap_or_else(|| match flag {
                "--prefix" => "prefix".to_owned(),
                "--path-style" => "true".to_owned(),
                _ => unreachable!(),
            });
        args.extend([flag.to_owned(), value]);
        if index.is_none() {
            args.extend([flag.to_owned(), "other".to_owned()]);
        }
        assert_parse_error_without_archive(&args, &archive);
    }

    let cursors = root.join("missing-cursors");
    let retain = retain_args(&archive, &cursors);
    for flag in [
        "--archive",
        "--cursor-dir",
        "--target-id",
        "--grace-days",
        "--start-free-bytes",
        "--target-free-bytes",
        "--max-delete-bytes",
        "--max-delete-files",
    ] {
        let mut args = retain.clone();
        let position = args.iter().position(|candidate| candidate == flag).unwrap();
        args.extend([flag.to_owned(), args[position + 1].clone()]);
        assert_parse_error_without_archive(&args, &archive);
    }
    let mut args = retain;
    args.extend(["--dry-run".to_owned(), "--dry-run".to_owned()]);
    assert_parse_error_without_archive(&args, &archive);

    let venue = root.join("missing-venue");
    let journals = retain_journals_args(&archive, &cursors, &venue);
    for flag in [
        "--archive",
        "--cursor-dir",
        "--target-id",
        "--min-age-days",
        "--max-delete-bytes",
        "--max-delete-trees",
        "--rotate-lock",
    ] {
        let mut args = journals.clone();
        if !args.iter().any(|candidate| candidate == flag) {
            args.extend([flag.to_owned(), "1".to_owned()]);
        }
        let position = args.iter().position(|candidate| candidate == flag).unwrap();
        args.extend([flag.to_owned(), args[position + 1].clone()]);
        assert_parse_error_without_archive(&args, &archive);
    }
    let mut args = journals.clone();
    args.extend([
        "--venue-root".to_owned(),
        venue.display().to_string(),
        "--venue-root".to_owned(),
        venue.display().to_string(),
    ]);
    assert_parse_error_without_archive(&args, &archive);
    let mut args = journals;
    args.extend(["--dry-run".to_owned(), "--dry-run".to_owned()]);
    assert_parse_error_without_archive(&args, &archive);

    let metrics = metrics_args(&archive, &root.join("metrics.prom"));
    for (flag, value) in [
        ("--archive", archive.display().to_string()),
        ("--output", root.join("other.prom").display().to_string()),
        ("--history-days", "1".to_owned()),
        ("--reserve-ratio", "0.1".to_owned()),
    ] {
        let mut args = metrics.clone();
        if !args.iter().any(|candidate| candidate == flag) {
            args.extend([flag.to_owned(), value.clone()]);
        }
        args.extend([flag.to_owned(), value]);
        assert_parse_error_without_archive(&args, &archive);
    }
    let mut args = metrics;
    args.extend([
        "--target-id".to_owned(),
        "same".to_owned(),
        "--target-id".to_owned(),
        "same".to_owned(),
    ]);
    assert_parse_error_without_archive(&args, &archive);
}

#[test]
fn every_command_rejects_options_owned_by_other_commands() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");
    let cursors = root.join("missing-cursors");

    for (flag, has_value) in [
        ("--cursor-dir", true),
        ("--target-id", true),
        ("--grace-days", true),
        ("--start-free-bytes", true),
        ("--target-free-bytes", true),
        ("--max-delete-bytes", true),
        ("--max-delete-files", true),
        ("--venue-root", true),
        ("--min-age-days", true),
        ("--max-delete-trees", true),
        ("--rotate-lock", true),
        ("--dry-run", false),
        ("--output", true),
        ("--history-days", true),
        ("--reserve-ratio", true),
    ] {
        let mut args = sync_args(&archive);
        args.push(flag.to_owned());
        if has_value {
            args.push("1".to_owned());
        }
        assert_parse_error_without_archive(&args, &archive);
    }

    for (flag, has_value) in [
        ("--archive", true),
        ("--expected-target-id", true),
        ("--max-object-bytes", true),
        ("--max-objects", true),
        ("--max-bytes", true),
        ("--cursor-dir", true),
        ("--target-id", true),
        ("--grace-days", true),
        ("--start-free-bytes", true),
        ("--target-free-bytes", true),
        ("--max-delete-bytes", true),
        ("--max-delete-files", true),
        ("--venue-root", true),
        ("--min-age-days", true),
        ("--max-delete-trees", true),
        ("--rotate-lock", true),
        ("--dry-run", false),
        ("--output", true),
        ("--history-days", true),
        ("--reserve-ratio", true),
    ] {
        let mut args = target_id_args();
        args.push(flag.to_owned());
        if has_value {
            args.push("1".to_owned());
        }
        assert_parse_error_without_archive(&args, &archive);
    }

    for (flag, has_value) in [
        ("--endpoint", true),
        ("--region", true),
        ("--bucket", true),
        ("--prefix", true),
        ("--path-style", true),
        ("--max-object-bytes", true),
        ("--max-objects", true),
        ("--expected-target-id", true),
        ("--max-bytes", true),
        ("--output", true),
        ("--history-days", true),
        ("--reserve-ratio", true),
        ("--venue-root", true),
        ("--min-age-days", true),
        ("--max-delete-trees", true),
        ("--rotate-lock", true),
    ] {
        let mut args = retain_args(&archive, &cursors);
        args.push(flag.to_owned());
        if has_value {
            args.push("1".to_owned());
        }
        assert_parse_error_without_archive(&args, &archive);
    }

    let venue = root.join("missing-venue");
    for (flag, has_value) in [
        ("--endpoint", true),
        ("--region", true),
        ("--bucket", true),
        ("--prefix", true),
        ("--path-style", true),
        ("--max-object-bytes", true),
        ("--max-objects", true),
        ("--expected-target-id", true),
        ("--max-bytes", true),
        ("--grace-days", true),
        ("--start-free-bytes", true),
        ("--target-free-bytes", true),
        ("--max-delete-files", true),
        ("--output", true),
        ("--history-days", true),
        ("--reserve-ratio", true),
    ] {
        let mut args = retain_journals_args(&archive, &cursors, &venue);
        args.push(flag.to_owned());
        if has_value {
            args.push("1".to_owned());
        }
        assert_parse_error_without_archive(&args, &archive);
    }

    for (flag, has_value) in [
        ("--endpoint", true),
        ("--region", true),
        ("--bucket", true),
        ("--prefix", true),
        ("--path-style", true),
        ("--max-object-bytes", true),
        ("--max-objects", true),
        ("--expected-target-id", true),
        ("--max-bytes", true),
        ("--cursor-dir", true),
        ("--grace-days", true),
        ("--start-free-bytes", true),
        ("--target-free-bytes", true),
        ("--max-delete-bytes", true),
        ("--max-delete-files", true),
        ("--venue-root", true),
        ("--min-age-days", true),
        ("--max-delete-trees", true),
        ("--rotate-lock", true),
        ("--dry-run", false),
    ] {
        let mut args = metrics_args(&archive, &root.join("metrics.prom"));
        args.push(flag.to_owned());
        if has_value {
            args.push("1".to_owned());
        }
        assert_parse_error_without_archive(&args, &archive);
    }
}

#[test]
fn missing_values_and_required_arguments_are_rejected_before_side_effects() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");
    for flag in [
        "--archive",
        "--endpoint",
        "--region",
        "--bucket",
        "--prefix",
        "--path-style",
        "--max-object-bytes",
        "--max-objects",
        "--max-bytes",
        "--expected-target-id",
    ] {
        let args = with_missing_value(sync_args(&archive), flag);
        assert_parse_error_without_archive(&args, &archive);
    }
    for flag in [
        "--endpoint",
        "--region",
        "--bucket",
        "--prefix",
        "--path-style",
    ] {
        let args = with_missing_value(target_id_args(), flag);
        assert_parse_error_without_archive(&args, &archive);
    }
    for flag in [
        "--archive",
        "--cursor-dir",
        "--target-id",
        "--grace-days",
        "--start-free-bytes",
        "--target-free-bytes",
        "--max-delete-bytes",
        "--max-delete-files",
    ] {
        let args = with_missing_value(retain_args(&archive, &root.join("cursors")), flag);
        assert_parse_error_without_archive(&args, &archive);
    }
    for flag in [
        "--archive",
        "--cursor-dir",
        "--target-id",
        "--min-age-days",
        "--max-delete-bytes",
        "--max-delete-trees",
    ] {
        let args = with_missing_value(
            retain_journals_args(&archive, &root.join("cursors"), &root.join("venue")),
            flag,
        );
        assert_parse_error_without_archive(&args, &archive);
    }
    let mut missing_venue = retain_journals_args(&archive, &root.join("cursors"), &root.join("venue"));
    let index = missing_venue
        .iter()
        .position(|candidate| candidate == "--venue-root")
        .unwrap();
    missing_venue.drain(index..=index + 1);
    assert_parse_error_without_archive(&missing_venue, &archive);
    for flag in ["--endpoint", "--region", "--bucket"] {
        let mut args = target_id_args();
        let index = args.iter().position(|candidate| candidate == flag).unwrap();
        args.drain(index..=index + 1);
        let output = lifecycle(&refs(&args));
        assert_eq!(output.status.code(), Some(2));
        assert!(stderr(&output).starts_with(&format!(
            "error: missing required argument `{flag}`\n\nUsage:"
        )));
        assert!(!archive.exists());
    }
    for flag in [
        "--archive",
        "--output",
        "--target-id",
        "--history-days",
        "--reserve-ratio",
    ] {
        let args = with_missing_value(metrics_args(&archive, &root.join("metrics.prom")), flag);
        assert_parse_error_without_archive(&args, &archive);
    }

    for (args, expected) in [
        (vec!["sync-s3"], "--archive"),
        (vec!["target-id"], "--endpoint"),
        (vec!["retain"], "--archive"),
        (vec!["retain-journals"], "--archive"),
        (vec!["metrics"], "--archive"),
    ] {
        let output = lifecycle(&args);
        assert_eq!(output.status.code(), Some(2));
        assert!(stderr(&output).starts_with(&format!(
            "error: missing required argument `{expected}`\n\nUsage:"
        )));
        assert!(!archive.exists());
    }
}

#[test]
fn zero_malformed_and_overflowing_numbers_are_rejected_before_side_effects() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");
    let cursors = root.join("missing-cursors");

    for flag in ["--max-object-bytes", "--max-objects", "--max-bytes"] {
        for value in ["0", "no", "184467440737095516160"] {
            let mut args = sync_args(&archive);
            args.extend([flag.to_owned(), value.to_owned()]);
            assert_parse_error_without_archive(&args, &archive);
        }
    }
    let mut too_large = sync_args(&archive);
    too_large.extend([
        "--max-object-bytes".to_owned(),
        (MAX_S3_OBJECT_BYTES + 1).to_string(),
    ]);
    assert_parse_error_without_archive(&too_large, &archive);

    for flag in [
        "--grace-days",
        "--start-free-bytes",
        "--target-free-bytes",
        "--max-delete-bytes",
        "--max-delete-files",
    ] {
        for value in ["0", "no", "184467440737095516160"] {
            let mut args = retain_args(&archive, &cursors);
            replace_value(&mut args, flag, value);
            assert_parse_error_without_archive(&args, &archive);
        }
    }
    let mut grace_overflow = retain_args(&archive, &cursors);
    replace_value(&mut grace_overflow, "--grace-days", &u64::MAX.to_string());
    assert_parse_error_without_archive(&grace_overflow, &archive);

    for value in ["0", "no", "4294967296"] {
        let mut args = metrics_args(&archive, &root.join("metrics.prom"));
        args.extend(["--history-days".to_owned(), value.to_owned()]);
        assert_parse_error_without_archive(&args, &archive);
    }
    for value in ["0", "1", "-0.1", "NaN", "inf", "no"] {
        let mut args = metrics_args(&archive, &root.join("metrics.prom"));
        args.extend(["--reserve-ratio".to_owned(), value.to_owned()]);
        assert_parse_error_without_archive(&args, &archive);
    }
}

#[test]
fn target_id_is_network_free_deterministic_and_sensitive_to_every_target_setting() {
    let base_args = target_id_args();
    let expected = target_id(&lifecycle(&refs(&base_args)));
    assert_eq!(target_id(&lifecycle(&refs(&base_args))), expected);

    for (flag, value) in [
        ("--endpoint", "https://other.example.test"),
        ("--region", "test-2"),
        ("--bucket", "other-archive"),
        ("--prefix", "daily/archive"),
        ("--path-style", "true"),
    ] {
        let mut args = base_args.clone();
        if args.iter().any(|candidate| candidate == flag) {
            replace_value(&mut args, flag, value);
        } else {
            args.extend([flag.to_owned(), value.to_owned()]);
        }
        assert_ne!(
            target_id(&lifecycle(&refs(&args))),
            expected,
            "{flag} did not affect the target identity"
        );
    }
}

#[test]
fn expected_target_id_match_reaches_the_normal_archive_boundary() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");
    let expected = target_id(&lifecycle(&refs(&target_id_args())));
    let mut args = sync_args(&archive);
    args.extend(["--expected-target-id".to_owned(), expected]);

    let output = lifecycle(&refs(&args));
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(
        stderr(&output).starts_with("error: could not access archive directory:"),
        "{}",
        stderr(&output)
    );
    assert!(!archive.exists());
}

#[test]
fn expected_target_id_mismatch_precedes_credentials_network_and_filesystem_effects() {
    let root = TestDir::new();
    let archive = root.join("must-not-be-created");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
    let supplied = "operator-supplied-id-must-not-be-echoed";
    let mut args = sync_args(&archive);
    replace_value(&mut args, "--endpoint", &endpoint);
    args.extend(["--expected-target-id".to_owned(), supplied.to_owned()]);

    let output = Command::new(env!("CARGO_BIN_EXE_feed-archive-lifecycle"))
        .args(refs(&args))
        .env("AWS_ACCESS_KEY_ID", "access-key-must-not-be-echoed")
        .env("AWS_SECRET_ACCESS_KEY", "secret-key-must-not-be-echoed")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let error = stderr(&output);
    assert!(error.starts_with(
        "error: configured S3 target does not match `--expected-target-id`\n\nUsage:"
    ));
    for sensitive in [
        supplied,
        endpoint.as_str(),
        "access-key-must-not-be-echoed",
        "secret-key-must-not-be-echoed",
    ] {
        assert!(!error.contains(sensitive));
    }
    assert!(!archive.exists());
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

#[test]
fn sync_and_target_id_reject_credential_options_without_echoing_values() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");
    for flag in [
        "--profile",
        "--access-key-id",
        "--secret-access-key",
        "--session-token",
    ] {
        for mut args in [sync_args(&archive), target_id_args()] {
            let secret = "credential-value-must-not-be-echoed";
            args.extend([flag.to_owned(), secret.to_owned()]);
            let output = lifecycle(&refs(&args));
            assert_eq!(output.status.code(), Some(2));
            assert!(output.stdout.is_empty());
            assert!(stderr(&output).contains(&format!("unknown argument `{flag}`")));
            assert!(!stderr(&output).contains(secret));
            assert!(!archive.exists());
        }
    }
}

const MAX_S3_OBJECT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

#[test]
fn booleans_relations_and_s3_config_are_validated_before_data_access() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");
    let cursors = root.join("missing-cursors");

    let mut boolean = sync_args(&archive);
    boolean.extend(["--path-style".to_owned(), "yes".to_owned()]);
    assert_parse_error_without_archive(&boolean, &archive);

    let mut insecure = sync_args(&archive);
    replace_value(&mut insecure, "--endpoint", "http://objects.example.test");
    assert_parse_error_without_archive(&insecure, &archive);

    let mut credentials = sync_args(&archive);
    replace_value(
        &mut credentials,
        "--endpoint",
        "https://access:secret@objects.example.test",
    );
    let output = lifecycle(&refs(&credentials));
    assert_eq!(output.status.code(), Some(2));
    assert!(!stderr(&output).contains("access"));
    assert!(!stderr(&output).contains("secret"));
    assert!(!archive.exists());

    let mut relation = retain_args(&archive, &cursors);
    replace_value(&mut relation, "--start-free-bytes", "2");
    replace_value(&mut relation, "--target-free-bytes", "2");
    assert_parse_error_without_archive(&relation, &archive);
}

#[test]
fn missing_runtime_paths_fail_without_creating_inventory_or_output() {
    let root = TestDir::new();
    let archive = root.join("missing-archive");

    let output = lifecycle(&refs(&sync_args(&archive)));
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(output.stdout.is_empty());
    assert!(!archive.exists());

    let cursors = root.join("missing-cursors");
    let output_path = root.join("metrics.prom");
    let output = lifecycle(&refs(&retain_args(&archive, &cursors)));
    assert_eq!(output.status.code(), Some(1));
    assert!(!archive.exists());
    assert!(!cursors.exists());

    let output = lifecycle(&refs(&metrics_args(&archive, &output_path)));
    assert_eq!(output.status.code(), Some(1));
    assert!(!archive.exists());
    assert!(!output_path.exists());

    fs::create_dir(&archive).unwrap();
    let output = lifecycle(&refs(&retain_args(&archive, &cursors)));
    assert_eq!(output.status.code(), Some(1));
    assert!(!archive.join(".feed-parquet-inventory.jsonl").exists());
    assert!(!cursors.exists());

    let missing_output = root.join("missing-output-parent").join("metrics.prom");
    let output = lifecycle(&refs(&metrics_args(&archive, &missing_output)));
    assert_eq!(output.status.code(), Some(1));
    assert!(!archive.join(".feed-parquet-inventory.jsonl").exists());
    assert!(!missing_output.exists());
}

#[test]
fn empty_inventory_sync_is_a_network_free_noop_with_sanitized_target_id() {
    let root = TestDir::new();
    let archive = root.join("archive");
    fs::create_dir(&archive).unwrap();
    let mut args = sync_args(&archive);
    args.extend([
        "--prefix".to_owned(),
        "daily/archive".to_owned(),
        "--path-style".to_owned(),
        "true".to_owned(),
    ]);

    let output = lifecycle(&refs(&args));
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(output.stderr.is_empty());
    let line = stdout(&output);
    assert!(line.starts_with("operation=sync-s3 target_id="));
    assert!(line
        .ends_with(" selected=0 uploaded=0 reconciled=0 already_verified=0 conflicts=0 bytes=0\n"));
    let target = line
        .strip_prefix("operation=sync-s3 target_id=")
        .unwrap()
        .split(' ')
        .next()
        .unwrap();
    assert_eq!(target.len(), 64);
    assert!(target
        .bytes()
        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
    assert!(!line.contains("objects.example.test"));
    assert!(!line.contains("daily/archive"));
    assert!(!line.contains("test-1"));
    assert!(!line.contains("archive"));
}

#[test]
fn metrics_renders_explicit_empty_targets_as_capacity_metrics_atomically() {
    let root = TestDir::new();
    let archive = root.join("archive");
    fs::create_dir(&archive).unwrap();
    let output_path = root.join("metrics.prom");
    let mut args = metrics_args(&archive, &output_path);
    args.extend([
        "--target-id".to_owned(),
        "target-b".to_owned(),
        "--target-id".to_owned(),
        "target-a".to_owned(),
        "--history-days".to_owned(),
        "7".to_owned(),
        "--reserve-ratio".to_owned(),
        "0.25".to_owned(),
    ]);

    let first = lifecycle(&refs(&args));
    assert_eq!(first.status.code(), Some(0), "{}", stderr(&first));
    assert!(first.stderr.is_empty());
    assert_eq!(
        stdout(&first),
        "operation=metrics inventory_events=0 invalid_states=0 daily_series=0 current_series=0 remote_series=0 pending_series=2 deleted_series=0\n"
    );
    let first_text = fs::read_to_string(&output_path).unwrap();
    assert!(first_text.contains("feed_parquet_inventory_event_count 0\n"));
    assert!(first_text.contains("feed_parquet_inventory_invalid_state_count 0\n"));
    assert!(!first_text.contains("feed_parquet_run_rows"));
    assert!(!first_text.contains("feed_parquet_run_new_physical_bytes"));
    assert!(!first_text.contains("feed_parquet_run_duration_seconds"));
    assert!(!first_text.contains("feed_parquet_run_success_timestamp_seconds"));
    let target_a = first_text.find("target=\"target-a\"").unwrap();
    let target_b = first_text.find("target=\"target-b\"").unwrap();
    assert!(target_a < target_b);

    let second = lifecycle(&refs(&args));
    assert_eq!(second.status.code(), Some(0), "{}", stderr(&second));
    assert_eq!(stdout(&second), stdout(&first));
    let second_text = fs::read_to_string(&output_path).unwrap();
    assert_eq!(stable_metrics(&first_text), stable_metrics(&second_text));
    assert_eq!(
        fs::read_dir(&root.0)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains(".tmp"))
            .count(),
        0
    );
}

#[test]
fn retention_dry_run_on_empty_archive_is_a_noop_and_creates_no_inventory() {
    let root = TestDir::new();
    let archive = root.join("archive");
    let cursors = root.join("cursors");
    fs::create_dir(&archive).unwrap();
    fs::create_dir(&cursors).unwrap();
    let mut args = retain_args(&archive, &cursors);
    args.push("--dry-run".to_owned());

    let output = lifecycle(&refs(&args));
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(output.stderr.is_empty());
    let line = stdout(&output);
    assert!(line.starts_with("operation=retain dry_run=true initial_free_bytes="));
    assert!(line.contains(" examined_files=0 eligible_files=0 deleted_files=0 deleted_bytes=0 "));
    assert!(line.contains("would_delete_files=0 would_delete_bytes=0"));
    assert!(line.ends_with(" stopped_at_target=false stopped_at_limit=false\n"));
    assert!(!archive.join(".feed-parquet-inventory.jsonl").exists());
}

#[test]
fn retain_journals_dry_run_on_empty_venue_roots_is_a_noop() {
    let root = TestDir::new();
    let archive = root.join("archive");
    let cursors = root.join("cursors");
    let venue = root.join("okx-feed");
    let lock = root.join("rotate.lock");
    fs::create_dir(&archive).unwrap();
    fs::create_dir(&cursors).unwrap();
    fs::create_dir(&venue).unwrap();
    let mut args = retain_journals_args(&archive, &cursors, &venue);
    args.extend([
        "--rotate-lock".to_owned(),
        lock.display().to_string(),
        "--dry-run".to_owned(),
    ]);

    let output = lifecycle(&refs(&args));
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(output.stderr.is_empty());
    let line = stdout(&output);
    assert!(line.starts_with("operation=retain-journals dry_run=true examined_trees=0 "));
    assert!(line.contains(" deleted_trees=0 deleted_bytes=0 would_delete_trees=0 "));
    assert!(!archive.join(".feed-parquet-inventory.jsonl").exists());
}
