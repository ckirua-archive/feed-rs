use feed_parquet::{
    render_capacity_prometheus, render_run_prometheus, snapshot_metrics, write_prometheus_atomic,
    ArchiveCursor, DailyMetrics, DiskMetrics, InventoryState, LocalDeletion, LocalPartPublication,
    MetricsConfig, PartIdentity, RemoteIdentity, RunMetrics, SourceRunMetrics,
};
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn temp_dir() -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "feed-parquet-metrics-{}-{}",
        std::process::id(),
        TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&path).unwrap();
    path
}

fn now_ms(value: &str) -> u64 {
    value
        .parse::<chrono::DateTime<chrono::Utc>>()
        .unwrap()
        .timestamp_millis()
        .try_into()
        .unwrap()
}

fn assert_valid_exposition(text: &str) -> BTreeSet<String> {
    assert!(!text.is_empty());
    assert!(text.ends_with('\n'));
    let mut declared = BTreeSet::new();
    for line in text.lines() {
        if line.starts_with("# TYPE ") {
            let fields: Vec<_> = line.split_whitespace().collect();
            assert_eq!(fields.len(), 4, "malformed TYPE line: {line}");
            assert_eq!(fields[3], "gauge");
            assert!(
                declared.insert(fields[2].to_owned()),
                "duplicate TYPE family {}",
                fields[2]
            );
        } else if !line.starts_with('#') {
            let separator = line
                .find(|character: char| character == '{' || character == ' ')
                .unwrap();
            let family = &line[..separator];
            assert!(
                declared.contains(family),
                "sample precedes TYPE declaration: {line}"
            );
            assert!(line.rsplit_once(' ').is_some(), "malformed sample: {line}");
        }
    }
    declared
}

fn sample_identities(text: &str) -> BTreeSet<String> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| line.rsplit_once(' ').unwrap().0.to_owned())
        .collect()
}

fn publication(
    path: &str,
    sha: char,
    venue: &str,
    dataset: &str,
    date: &str,
    bytes: u64,
    rows: u64,
    published_at: &str,
) -> LocalPartPublication {
    LocalPartPublication {
        part: PartIdentity {
            relative_path: path.to_owned(),
            sha256: sha.to_string().repeat(64),
            bytes,
            rows,
            venue: venue.to_owned(),
            dataset: dataset.to_owned(),
            date: date.to_owned(),
            hour: 0,
            source: "bounded-source".to_owned(),
            start: ArchiveCursor {
                day: Some(1),
                offset: 0,
            },
            end: ArchiveCursor {
                day: Some(1),
                offset: 1,
            },
        },
        published_at_ms: now_ms(published_at),
    }
}

fn remote(target: &str, part: &LocalPartPublication, verified_at: &str) -> RemoteIdentity {
    RemoteIdentity {
        target_id: target.to_owned(),
        relative_path: part.part.relative_path.clone(),
        expected_bytes: part.part.bytes,
        expected_sha256: part.part.sha256.clone(),
        backend: "s3".to_owned(),
        container: "SECRET_BUCKET".to_owned(),
        object: "SECRET_OBJECT".to_owned(),
        version: Some("SECRET_VERSION".to_owned()),
        verification_method: "checksum".to_owned(),
        verification_evidence: "SECRET_EVIDENCE".to_owned(),
        verified_at_ms: now_ms(verified_at),
    }
}

#[test]
fn utc_window_aggregates_datasets_and_inventory_states_without_scanning() {
    let root = temp_dir();
    let mut inventory = InventoryState::default();
    let boundary = publication(
        "venue/trades/2026-07-06/part.parquet",
        'a',
        "venue",
        "trades",
        "2026-07-06",
        10,
        2,
        "2026-07-06T00:00:00Z",
    );
    let today = publication(
        "venue/trades/2026-08-05/part.parquet",
        'b',
        "venue",
        "trades",
        "2026-08-05",
        20,
        3,
        "2026-08-05T10:00:00Z",
    );
    let second_dataset = publication(
        "venue/books/2026-08-05/part.parquet",
        'c',
        "venue",
        "books",
        "2026-08-05",
        30,
        4,
        "2026-08-05T11:00:00Z",
    );
    let old = publication(
        "venue/trades/2026-07-05/part.parquet",
        'd',
        "venue",
        "trades",
        "2026-07-05",
        40,
        5,
        "2026-07-05T23:59:59Z",
    );
    let deleted = publication(
        "venue/trades/2026-08-04/deleted.parquet",
        'e',
        "venue",
        "trades",
        "2026-08-04",
        50,
        6,
        "2026-08-04T12:00:00Z",
    );
    for part in [&boundary, &today, &second_dataset, &old, &deleted] {
        inventory
            .local_parts
            .insert(part.part.relative_path.clone(), part.clone());
    }
    inventory.locally_deleted.insert(
        deleted.part.relative_path.clone(),
        LocalDeletion {
            relative_path: deleted.part.relative_path.clone(),
            sha256: deleted.part.sha256.clone(),
            deleted_at_ms: now_ms("2026-08-05T00:00:00Z"),
        },
    );
    for (target, part) in [
        ("primary", &boundary),
        ("secondary", &boundary),
        ("primary", &deleted),
    ] {
        inventory
            .remote_verifications
            .entry(target.to_owned())
            .or_default()
            .insert(
                part.part.relative_path.clone(),
                remote(target, part, "2026-08-05T11:30:00Z"),
            );
    }

    let snapshot = snapshot_metrics(
        &inventory,
        &root,
        now_ms("2026-08-05T23:59:59Z"),
        &MetricsConfig {
            history_days: 31,
            reserve_ratio: 0.0,
            targets: vec!["primary".to_owned(), "new-target".to_owned()],
        },
    )
    .unwrap();

    assert_eq!(snapshot.window_start_date, "2026-07-06");
    assert_eq!(snapshot.window_end_date, "2026-08-05");
    assert_eq!(
        snapshot.daily_local,
        vec![
            DailyMetrics {
                venue: "venue".to_owned(),
                dataset: "books".to_owned(),
                date: "2026-08-05".to_owned(),
                bytes: 30,
                rows: 4,
                parts: 1
            },
            DailyMetrics {
                venue: "venue".to_owned(),
                dataset: "trades".to_owned(),
                date: "2026-07-06".to_owned(),
                bytes: 10,
                rows: 2,
                parts: 1
            },
            DailyMetrics {
                venue: "venue".to_owned(),
                dataset: "trades".to_owned(),
                date: "2026-08-05".to_owned(),
                bytes: 20,
                rows: 3,
                parts: 1
            },
        ]
    );
    assert_eq!(snapshot.current_local.len(), 2);
    assert_eq!(snapshot.current_local[0].dataset, "books");
    assert_eq!(
        (
            snapshot.current_local[0].bytes,
            snapshot.current_local[0].parts
        ),
        (30, 1)
    );
    assert_eq!(snapshot.current_local[1].dataset, "trades");
    assert_eq!(
        (
            snapshot.current_local[1].bytes,
            snapshot.current_local[1].parts
        ),
        (70, 3)
    );
    assert_eq!(
        (snapshot.deleted[0].bytes, snapshot.deleted[0].parts),
        (50, 1)
    );
    assert_eq!(
        snapshot
            .remote_verified
            .iter()
            .map(|value| (&*value.target, value.bytes, value.parts))
            .collect::<Vec<_>>(),
        vec![("primary", 60, 2), ("secondary", 10, 1)]
    );
    assert_eq!(
        snapshot
            .pending_upload
            .iter()
            .map(|value| (&*value.target, value.bytes, value.parts))
            .collect::<Vec<_>>(),
        vec![("new-target", 100, 4), ("primary", 90, 3)]
    );
    assert_eq!(snapshot.inventory_event_count, 9);
    assert_eq!(snapshot.inventory_invalid_state_count, 0);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn reserve_math_floors_the_exact_binary64_ratio_at_u64_boundaries() {
    const TOTAL: u64 = u64::MAX;
    let half_bits = 0.5_f64.to_bits();
    let below_half = f64::from_bits(half_bits - 1);
    let above_half = f64::from_bits(half_bits + 1);

    assert_eq!(
        DiskMetrics::from_capacity(TOTAL, TOTAL, 0.0).unwrap(),
        DiskMetrics {
            total_bytes: TOTAL,
            free_bytes: TOTAL,
            usable_bytes: TOTAL,
        }
    );
    assert_eq!(
        DiskMetrics::from_capacity(TOTAL, TOTAL, f64::from_bits(1))
            .unwrap()
            .usable_bytes,
        TOTAL
    );
    assert_eq!(
        DiskMetrics::from_capacity(TOTAL, TOTAL, below_half)
            .unwrap()
            .usable_bytes,
        (1_u64 << 63) + 1024
    );
    assert_eq!(
        DiskMetrics::from_capacity(TOTAL, TOTAL, 0.5)
            .unwrap()
            .usable_bytes,
        1_u64 << 63
    );
    assert_eq!(
        DiskMetrics::from_capacity(TOTAL, TOTAL, above_half)
            .unwrap()
            .usable_bytes,
        (1_u64 << 63) - 2048
    );
    assert_eq!(
        DiskMetrics::from_capacity(TOTAL, TOTAL, 0.2)
            .unwrap()
            .usable_bytes,
        14_757_395_258_967_641_088
    );
    assert_eq!(
        DiskMetrics::from_capacity(TOTAL, TOTAL, f64::from_bits(1.0_f64.to_bits() - 1),)
            .unwrap()
            .usable_bytes,
        2048
    );
}

#[test]
fn reserve_math_preserves_binary_decimal_semantics_and_ratio_validation() {
    // The represented 0.3 is just below 3/10, so floor(100 * 0.3) is 29.
    assert_eq!(
        DiskMetrics::from_capacity(100, 30, 0.3).unwrap(),
        DiskMetrics {
            total_bytes: 100,
            free_bytes: 30,
            usable_bytes: 1,
        }
    );
    // The represented 0.2 is just above 1/5, so floor(100 * 0.2) is 20.
    assert_eq!(
        DiskMetrics::from_capacity(100, 20, 0.2)
            .unwrap()
            .usable_bytes,
        0
    );
    assert_eq!(
        DiskMetrics::from_capacity(100, 21, 0.2)
            .unwrap()
            .usable_bytes,
        1
    );
    assert_eq!(
        DiskMetrics::from_capacity(100, 100, -0.0)
            .unwrap()
            .usable_bytes,
        100
    );
    assert!(DiskMetrics::from_capacity(100, 100, -0.01).is_err());
    assert!(DiskMetrics::from_capacity(100, 100, 1.0).is_err());
    assert!(DiskMetrics::from_capacity(100, 100, f64::INFINITY).is_err());
    assert!(DiskMetrics::from_capacity(100, 100, f64::NEG_INFINITY).is_err());
    assert!(DiskMetrics::from_capacity(100, 100, f64::NAN).is_err());
}

#[test]
fn growth_estimate_uses_free_bytes_after_the_exact_reservation() {
    let root = temp_dir();
    let part = publication(
        "part.parquet",
        'e',
        "v",
        "d",
        "2026-08-05",
        10,
        1,
        "2026-08-05T01:00:00Z",
    );
    let mut inventory = InventoryState::default();
    inventory
        .local_parts
        .insert(part.part.relative_path.clone(), part);

    let snapshot = snapshot_metrics(
        &inventory,
        &root,
        now_ms("2026-08-05T12:00:00Z"),
        &MetricsConfig {
            history_days: 1,
            reserve_ratio: 0.2,
            targets: Vec::new(),
        },
    )
    .unwrap();

    // The exact binary64 value of 0.2 is 3_602_879_701_896_397 / 2^54.
    let exact_reserved = (u128::from(snapshot.disk.total_bytes) * 3_602_879_701_896_397_u128) >> 54;
    let exact_reserved = u64::try_from(exact_reserved).unwrap();
    let expected_usable = snapshot.disk.free_bytes.saturating_sub(exact_reserved);
    assert_eq!(snapshot.disk.usable_bytes, expected_usable);
    assert_eq!(snapshot.average_growth_bytes_per_day, 10.0);
    assert_eq!(
        snapshot.estimated_days_remaining,
        expected_usable as f64 / 10.0
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn invalid_history_empty_inventory_and_zero_growth_have_nan_estimates() {
    let root = temp_dir();
    assert!(snapshot_metrics(
        &InventoryState::default(),
        &root,
        now_ms("2026-08-05T12:00:00Z"),
        &MetricsConfig {
            history_days: 0,
            reserve_ratio: 0.0,
            targets: Vec::new()
        },
    )
    .is_err());

    let empty = snapshot_metrics(
        &InventoryState::default(),
        &root,
        now_ms("2026-08-05T12:00:00Z"),
        &MetricsConfig {
            history_days: 31,
            reserve_ratio: 0.0,
            targets: Vec::new(),
        },
    )
    .unwrap();
    assert!(empty.average_growth_bytes_per_day.is_nan());
    assert!(empty.estimated_days_remaining.is_nan());

    let mut zero = InventoryState::default();
    let part = publication(
        "part.parquet",
        'f',
        "v",
        "d",
        "2026-08-05",
        10,
        1,
        "2026-08-05T01:00:00Z",
    );
    zero.local_parts
        .insert(part.part.relative_path.clone(), part.clone());
    zero.locally_deleted.insert(
        part.part.relative_path.clone(),
        LocalDeletion {
            relative_path: part.part.relative_path.clone(),
            sha256: part.part.sha256.clone(),
            deleted_at_ms: now_ms("2026-08-05T02:00:00Z"),
        },
    );
    let zero = snapshot_metrics(
        &zero,
        &root,
        now_ms("2026-08-05T12:00:00Z"),
        &MetricsConfig {
            history_days: 1,
            reserve_ratio: 0.0,
            targets: Vec::new(),
        },
    )
    .unwrap();
    assert_eq!(zero.average_growth_bytes_per_day, 0.0);
    assert!(zero.estimated_days_remaining.is_nan());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn split_renderers_are_disjoint_deterministic_and_multi_venue_safe() {
    let root = temp_dir();
    let mut inventory = InventoryState::default();
    let part = publication(
        "SECRET_PATH",
        'a',
        "z\\venue\nname",
        "data\"set",
        "2026-08-05",
        10,
        1,
        "2026-08-05T01:00:00Z",
    );
    inventory
        .local_parts
        .insert(part.part.relative_path.clone(), part.clone());
    inventory
        .remote_verifications
        .entry("target\"one".to_owned())
        .or_default()
        .insert(
            part.part.relative_path.clone(),
            remote("target\"one", &part, "2026-08-05T02:00:00Z"),
        );
    let snapshot = snapshot_metrics(
        &inventory,
        &root,
        now_ms("2026-08-05T12:00:00Z"),
        &MetricsConfig {
            history_days: 31,
            reserve_ratio: 0.0,
            targets: vec!["target\"one".to_owned()],
        },
    )
    .unwrap();
    let capacity = render_capacity_prometheus(&snapshot);
    let first_run = render_run_prometheus(&RunMetrics {
        venue: "a\"venue".to_owned(),
        rows: 1,
        new_physical_bytes: 10,
        duration_seconds: 0.25,
        success_timestamp_seconds: 1_775_000_000.0,
        sources: vec![
            SourceRunMetrics {
                venue: "ignored-z".to_owned(),
                source: "second".to_owned(),
                cursor_lag_bytes: 2,
            },
            SourceRunMetrics {
                venue: "ignored-a".to_owned(),
                source: "first\\\"\n".to_owned(),
                cursor_lag_bytes: 1,
            },
        ],
    });
    let second_run = render_run_prometheus(&RunMetrics {
        venue: "z\\venue".to_owned(),
        rows: 2,
        new_physical_bytes: 20,
        duration_seconds: 0.5,
        success_timestamp_seconds: 1_775_000_001.0,
        sources: vec![SourceRunMetrics {
            venue: "ignored".to_owned(),
            source: "first\\\"\n".to_owned(),
            cursor_lag_bytes: 3,
        }],
    });

    let capacity_families = assert_valid_exposition(&capacity);
    let first_run_families = assert_valid_exposition(&first_run);
    let second_run_families = assert_valid_exposition(&second_run);
    assert!(capacity_families.is_disjoint(&first_run_families));
    assert_eq!(first_run_families, second_run_families);
    assert!(capacity.contains("# TYPE feed_parquet_daily_local_part_bytes gauge\n"));
    assert!(capacity
        .contains("venue=\"z\\\\venue\\nname\",dataset=\"data\\\"set\",date=\"2026-08-05\""));
    assert!(capacity.contains("target=\"target\\\"one\""));
    assert!(first_run.contains("feed_parquet_run_rows{venue=\"a\\\"venue\"} 1\n"));
    assert!(second_run.contains("feed_parquet_run_rows{venue=\"z\\\\venue\"} 2\n"));
    let first_source = first_run.find("source=\"first").unwrap();
    let second_source = first_run.find("source=\"second").unwrap();
    assert!(first_source < second_source);
    assert!(!first_run.contains("ignored"));
    assert!(sample_identities(&first_run).is_disjoint(&sample_identities(&second_run)));
    for text in [&first_run, &second_run] {
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            assert!(line.contains("{venue=\""), "unlabeled run sample: {line}");
        }
    }

    let all_text = format!("{capacity}{first_run}{second_run}");
    for forbidden in [
        "path=",
        "hash=",
        "bucket=",
        "endpoint=",
        "object=",
        "credentials=",
        "symbol=",
    ] {
        assert!(
            !all_text.contains(forbidden),
            "unexpected sensitive label {forbidden}"
        );
    }
    for secret in [
        "SECRET_PATH",
        "SECRET_BUCKET",
        "SECRET_OBJECT",
        "SECRET_VERSION",
        "SECRET_EVIDENCE",
    ] {
        assert!(
            !all_text.contains(secret),
            "unexpected sensitive value {secret}"
        );
    }

    let capacity_path = root.join("capacity.prom");
    let first_run_path = root.join("run-a.prom");
    let second_run_path = root.join("run-z.prom");
    write_prometheus_atomic(&first_run_path, &first_run).unwrap();
    write_prometheus_atomic(&second_run_path, &second_run).unwrap();
    write_prometheus_atomic(&capacity_path, "stale capacity\n").unwrap();
    write_prometheus_atomic(&capacity_path, &capacity).unwrap();
    assert_eq!(fs::read_to_string(first_run_path).unwrap(), first_run);
    assert_eq!(fs::read_to_string(second_run_path).unwrap(), second_run);
    assert_eq!(fs::read_to_string(capacity_path).unwrap(), capacity);

    assert_eq!(render_run_prometheus(&RunMetrics::default()), "");
    assert_eq!(
        render_run_prometheus(&RunMetrics {
            venue: "unsafe\rvenue".to_owned(),
            ..RunMetrics::default()
        }),
        ""
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn atomic_writer_replaces_complete_textfile_and_leaves_no_temporary_file() {
    let root = temp_dir();
    let path = root.join("feed-parquet.prom");
    write_prometheus_atomic(&path, "old_metric 1\n").unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "old_metric 1\n");
    write_prometheus_atomic(&path, "new_metric 2\nsecond_metric 3\n").unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "new_metric 2\nsecond_metric 3\n"
    );
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn aggregation_fails_instead_of_wrapping() {
    let root = temp_dir();
    let mut inventory = InventoryState::default();
    for part in [
        publication(
            "one.parquet",
            '1',
            "v",
            "d",
            "2026-08-05",
            u64::MAX,
            1,
            "2026-08-05T00:00:00Z",
        ),
        publication(
            "two.parquet",
            '2',
            "v",
            "d",
            "2026-08-05",
            1,
            1,
            "2026-08-05T00:00:01Z",
        ),
    ] {
        inventory
            .local_parts
            .insert(part.part.relative_path.clone(), part);
    }
    assert!(snapshot_metrics(
        &inventory,
        &root,
        now_ms("2026-08-05T12:00:00Z"),
        &MetricsConfig {
            history_days: 1,
            reserve_ratio: 0.0,
            targets: Vec::new()
        },
    )
    .is_err());
    fs::remove_dir_all(root).unwrap();
}
