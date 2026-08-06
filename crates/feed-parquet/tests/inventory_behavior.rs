use feed_parquet::{
    ArchiveCursor, IntervalIdentity, InventoryError, InventoryEvent, InventoryStore, PartIdentity,
    RemoteIdentity,
};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(label: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nonce = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-inventory-{label}-{}-{now}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn part(index: usize) -> PartIdentity {
    PartIdentity {
        relative_path: format!(
            "venue=kraken/dataset=book/date=2026-08-05/hour=07/part-{index:05}.parquet"
        ),
        sha256: format!("{index:064x}"),
        bytes: 4096 + index as u64,
        rows: 10 + index as u64,
        venue: "kraken".to_owned(),
        dataset: "book".to_owned(),
        date: "2026-08-05".to_owned(),
        hour: 7,
        source: "shared-journal".to_owned(),
        start: ArchiveCursor {
            day: Some(20_670),
            offset: index as u64,
        },
        end: ArchiveCursor {
            day: Some(20_670),
            offset: index as u64 + 1,
        },
    }
}

fn local(part: PartIdentity, published_at_ms: u64) -> InventoryEvent {
    InventoryEvent::LocalPartPublished {
        part,
        published_at_ms,
    }
}

fn remote(part: &PartIdentity, target_id: &str, verified_at_ms: u64) -> InventoryEvent {
    InventoryEvent::RemoteVerified {
        remote: RemoteIdentity {
            target_id: target_id.to_owned(),
            relative_path: part.relative_path.clone(),
            expected_bytes: part.bytes,
            expected_sha256: part.sha256.clone(),
            backend: "s3".to_owned(),
            container: format!("feed-archive-{target_id}"),
            object: format!("immutable/{}", part.relative_path),
            version: Some("version-1".to_owned()),
            verification_method: "provider-checksum-sha256".to_owned(),
            verification_evidence: format!("checksum={}", part.sha256),
            verified_at_ms,
        },
    }
}
fn conflict(part: &PartIdentity, target_id: &str, observed_at_ms: u64) -> InventoryEvent {
    InventoryEvent::RemoteConflict {
        target_id: target_id.to_owned(),
        relative_path: part.relative_path.clone(),
        expected_sha256: part.sha256.clone(),
        observed_bytes: Some(part.bytes + 1),
        observed_sha256: Some("f".repeat(64)),
        reason: "remote checksum differs".to_owned(),
        observed_at_ms,
    }
}

fn intent(part: &PartIdentity, target_id: &str, requested_at_ms: u64) -> InventoryEvent {
    InventoryEvent::DeleteIntent {
        relative_path: part.relative_path.clone(),
        sha256: part.sha256.clone(),
        target_id: target_id.to_owned(),
        requested_at_ms,
    }
}

fn deleted(part: &PartIdentity, deleted_at_ms: u64) -> InventoryEvent {
    InventoryEvent::LocalDeleted {
        relative_path: part.relative_path.clone(),
        sha256: part.sha256.clone(),
        deleted_at_ms,
    }
}

fn completion(parts: &[PartIdentity]) -> InventoryEvent {
    assert!(!parts.is_empty());
    let mut part_relative_paths = parts
        .iter()
        .map(|part| part.relative_path.clone())
        .collect::<Vec<_>>();
    part_relative_paths.sort();
    InventoryEvent::IntervalCompleted {
        interval: IntervalIdentity {
            source: parts[0].source.clone(),
            start: parts[0].start,
            end: parts[0].end,
            compact_manifest_relative_path: format!(
                "manifests/compact-{}-{}.json",
                parts[0].start.offset, parts[0].end.offset
            ),
            compact_manifest_sha256: "a".repeat(64),
            part_relative_paths,
        },
    }
}

fn empty_completion(start: u64, end: u64) -> InventoryEvent {
    InventoryEvent::IntervalCompleted {
        interval: IntervalIdentity {
            source: "shared-journal".to_owned(),
            start: ArchiveCursor {
                day: Some(20_670),
                offset: start,
            },
            end: ArchiveCursor {
                day: Some(20_670),
                offset: end,
            },
            compact_manifest_relative_path: format!("manifests/empty-{start}-{end}.json"),
            compact_manifest_sha256: "b".repeat(64),
            part_relative_paths: Vec::new(),
        },
    }
}

#[test]
fn default_path_and_restart_replay_preserve_target_scoped_effective_state() {
    let directory = TestDirectory::new("restart");
    let store = InventoryStore::new(directory.path());
    assert_eq!(
        store.path(),
        directory.path().join(".feed-parquet-inventory.jsonl")
    );

    let published = part(1);
    store.append(&local(published.clone(), 100)).unwrap();
    store
        .append(&completion(std::slice::from_ref(&published)))
        .unwrap();
    store.append(&remote(&published, "primary", 200)).unwrap();
    store.append(&intent(&published, "primary", 300)).unwrap();
    store.append(&deleted(&published, 400)).unwrap();
    let before_restart = store.load().unwrap();

    let after_restart = InventoryStore::from_path(store.path()).load().unwrap();
    assert_eq!(after_restart, before_restart);
    assert_eq!(
        after_restart.local_parts[&published.relative_path].published_at_ms,
        100
    );
    assert_eq!(
        after_restart.remote_verifications["primary"][&published.relative_path].verified_at_ms,
        200
    );
    assert_eq!(
        after_restart.delete_intents["primary"][&published.relative_path].requested_at_ms,
        300
    );
    assert_eq!(
        after_restart.locally_deleted[&published.relative_path].deleted_at_ms,
        400
    );
    assert_eq!(after_restart.completed_intervals.len(), 1);
}

#[test]
fn timestamp_only_retries_are_effectively_idempotent_at_u64_boundaries() {
    let directory = TestDirectory::new("timestamp-retries");
    let store = InventoryStore::new(directory.path());
    let published = part(2);

    store.append(&local(published.clone(), 0)).unwrap();
    let local_len = fs::metadata(store.path()).unwrap().len();
    store.append(&local(published.clone(), u64::MAX)).unwrap();
    assert_eq!(fs::metadata(store.path()).unwrap().len(), local_len);
    store
        .append(&completion(std::slice::from_ref(&published)))
        .unwrap();

    store.append(&remote(&published, "primary", 0)).unwrap();
    let remote_len = fs::metadata(store.path()).unwrap().len();
    store
        .append(&remote(&published, "primary", u64::MAX))
        .unwrap();
    assert_eq!(fs::metadata(store.path()).unwrap().len(), remote_len);
    store.append(&conflict(&published, "secondary", 0)).unwrap();
    let conflict_len = fs::metadata(store.path()).unwrap().len();
    store
        .append(&conflict(&published, "secondary", u64::MAX))
        .unwrap();
    assert_eq!(fs::metadata(store.path()).unwrap().len(), conflict_len);

    store.append(&intent(&published, "primary", 0)).unwrap();
    let intent_len = fs::metadata(store.path()).unwrap().len();
    store
        .append(&intent(&published, "primary", u64::MAX))
        .unwrap();
    assert_eq!(fs::metadata(store.path()).unwrap().len(), intent_len);

    store.append(&deleted(&published, 0)).unwrap();
    let deleted_len = fs::metadata(store.path()).unwrap().len();
    store.append(&deleted(&published, u64::MAX)).unwrap();
    assert_eq!(fs::metadata(store.path()).unwrap().len(), deleted_len);

    let state = store.load().unwrap();
    assert_eq!(
        state.local_parts[&published.relative_path].published_at_ms,
        0
    );
    assert_eq!(
        state.remote_verifications["primary"][&published.relative_path].verified_at_ms,
        0
    );
    assert_eq!(
        state.remote_conflicts["secondary"][&published.relative_path].observed_at_ms,
        0
    );
    assert_eq!(
        state.delete_intents["primary"][&published.relative_path].requested_at_ms,
        0
    );
    assert_eq!(
        state.locally_deleted[&published.relative_path].deleted_at_ms,
        0
    );
}

#[test]
fn immutable_identity_mismatches_are_fatal() {
    let directory = TestDirectory::new("identity-conflicts");
    let store = InventoryStore::new(directory.path());
    let published = part(3);
    store.append(&local(published.clone(), 1)).unwrap();

    let mut conflicting_part = published.clone();
    conflicting_part.rows += 1;
    assert!(matches!(
        store.append(&local(conflicting_part, 2)),
        Err(InventoryError::ConflictingPart { .. })
    ));
    let interval = completion(std::slice::from_ref(&published));
    store.append(&interval).unwrap();

    store.append(&remote(&published, "primary", 3)).unwrap();
    let mut conflicting_remote = match remote(&published, "primary", 4) {
        InventoryEvent::RemoteVerified { remote } => remote,
        _ => unreachable!(),
    };
    conflicting_remote.verification_evidence = "different-evidence".to_owned();
    assert!(matches!(
        store.append(&InventoryEvent::RemoteVerified {
            remote: conflicting_remote
        }),
        Err(InventoryError::InvalidEvent(_))
    ));

    let mut conflicting_interval = match interval {
        InventoryEvent::IntervalCompleted { interval } => interval,
        _ => unreachable!(),
    };
    conflicting_interval.compact_manifest_sha256 = "c".repeat(64);
    assert!(matches!(
        store.append(&InventoryEvent::IntervalCompleted {
            interval: conflicting_interval
        }),
        Err(InventoryError::InvalidEvent(_))
    ));
}
#[test]
fn remote_conflict_requires_a_known_completed_local_part() {
    let directory = TestDirectory::new("conflict-order");
    let store = InventoryStore::new(directory.path());
    let published = part(43);

    assert!(matches!(
        store.append(&conflict(&published, "primary", 1)),
        Err(InventoryError::InvalidEvent(_))
    ));
    store.append(&local(published.clone(), 2)).unwrap();
    assert!(matches!(
        store.append(&conflict(&published, "primary", 3)),
        Err(InventoryError::InvalidEvent(_))
    ));
    store
        .append(&completion(std::slice::from_ref(&published)))
        .unwrap();
    store.append(&conflict(&published, "primary", 4)).unwrap();

    let state = store.load().unwrap();
    assert!(state.has_remote_conflict("primary", &published.relative_path));
    assert_eq!(
        state.remote_conflict("primary", &published.relative_path),
        Some(&state.remote_conflicts["primary"][&published.relative_path])
    );
}

#[test]
fn first_remote_conflict_evidence_is_sticky_across_retries_and_replay() {
    let directory = TestDirectory::new("conflict-sticky");
    let store = InventoryStore::new(directory.path());
    let published = part(44);
    store.append(&local(published.clone(), 1)).unwrap();
    store
        .append(&completion(std::slice::from_ref(&published)))
        .unwrap();

    let first = conflict(&published, "primary", 10);
    store.append(&first).unwrap();
    let first_len = fs::metadata(store.path()).unwrap().len();
    let mut timestamp_retry = first.clone();
    if let InventoryEvent::RemoteConflict { observed_at_ms, .. } = &mut timestamp_retry {
        *observed_at_ms = u64::MAX;
    }
    store.append(&timestamp_retry).unwrap();
    assert_eq!(fs::metadata(store.path()).unwrap().len(), first_len);

    let mut changed_bytes = first.clone();
    if let InventoryEvent::RemoteConflict { observed_bytes, .. } = &mut changed_bytes {
        *observed_bytes = None;
    }
    let mut changed_sha = first.clone();
    if let InventoryEvent::RemoteConflict {
        observed_sha256, ..
    } = &mut changed_sha
    {
        *observed_sha256 = Some("e".repeat(64));
    }
    let mut changed_expected = first.clone();
    if let InventoryEvent::RemoteConflict {
        expected_sha256, ..
    } = &mut changed_expected
    {
        *expected_sha256 = "d".repeat(64);
    }
    let mut changed_reason = first.clone();
    if let InventoryEvent::RemoteConflict { reason, .. } = &mut changed_reason {
        *reason = "remote byte count differs".to_owned();
    }
    for mismatch in [changed_bytes, changed_sha, changed_expected, changed_reason] {
        assert!(matches!(
            store.append(&mismatch),
            Err(InventoryError::InvalidEvent(_))
        ));
        assert_eq!(fs::metadata(store.path()).unwrap().len(), first_len);
    }

    let before_restart = store.load().unwrap();
    let after_restart = InventoryStore::from_path(store.path()).load().unwrap();
    assert_eq!(after_restart, before_restart);
    let retained = &after_restart.remote_conflicts["primary"][&published.relative_path];
    assert_eq!(retained.observed_bytes, Some(published.bytes + 1));
    assert_eq!(retained.observed_sha256.as_deref(), Some(&*"f".repeat(64)));
    assert_eq!(retained.reason, "remote checksum differs");
    assert_eq!(retained.observed_at_ms, 10);
}

#[test]
fn remote_conflicts_are_target_isolated_and_mutually_exclusive_with_verification() {
    let directory = TestDirectory::new("conflict-target-isolation");
    let store = InventoryStore::new(directory.path());
    let conflicted = part(45);
    let verified = part(46);
    for published in [&conflicted, &verified] {
        store.append(&local(published.clone(), 1)).unwrap();
        store
            .append(&completion(std::slice::from_ref(published)))
            .unwrap();
    }

    store.append(&conflict(&conflicted, "primary", 2)).unwrap();
    assert!(matches!(
        store.append(&remote(&conflicted, "primary", 3)),
        Err(InventoryError::InvalidEvent(_))
    ));
    store.append(&remote(&conflicted, "secondary", 4)).unwrap();

    store.append(&remote(&verified, "primary", 5)).unwrap();
    assert!(matches!(
        store.append(&conflict(&verified, "primary", 6)),
        Err(InventoryError::InvalidEvent(_))
    ));

    let state = store.load().unwrap();
    assert!(state.has_remote_conflict("primary", &conflicted.relative_path));
    assert!(!state.has_remote_conflict("secondary", &conflicted.relative_path));
    assert!(state
        .exact_remote_verification(
            "secondary",
            &conflicted.relative_path,
            conflicted.bytes,
            &conflicted.sha256,
        )
        .is_some());
    assert!(state
        .exact_remote_verification(
            "secondary",
            &conflicted.relative_path,
            conflicted.bytes + 1,
            &conflicted.sha256,
        )
        .is_none());
    assert!(!state.is_upload_eligible("primary", &conflicted.relative_path));
    assert!(!state.is_upload_eligible("secondary", &conflicted.relative_path));
    assert!(state.is_upload_eligible("tertiary", &conflicted.relative_path));
    assert!(state
        .retention_eligibility_inputs("primary", &conflicted.relative_path)
        .is_none());
    let retention = state
        .retention_eligibility_inputs("secondary", &conflicted.relative_path)
        .unwrap();
    assert_eq!(retention.publication.part, conflicted);
    assert_eq!(
        retention.completed_interval.part_relative_paths,
        vec![conflicted.relative_path.clone()]
    );
    assert_eq!(retention.remote_verification.target_id, "secondary");
}

#[test]
fn remote_conflict_validation_rejects_bad_checksums_reasons_and_credential_fields() {
    let directory = TestDirectory::new("conflict-validation");
    let store = InventoryStore::new(directory.path());
    let published = part(47);
    store.append(&local(published.clone(), 1)).unwrap();
    store
        .append(&completion(std::slice::from_ref(&published)))
        .unwrap();

    let base = conflict(&published, "primary", 2);
    let mut invalid_observed_sha = base.clone();
    if let InventoryEvent::RemoteConflict {
        observed_sha256, ..
    } = &mut invalid_observed_sha
    {
        *observed_sha256 = Some("A".repeat(64));
    }
    let mut invalid_expected_sha = base.clone();
    if let InventoryEvent::RemoteConflict {
        expected_sha256, ..
    } = &mut invalid_expected_sha
    {
        *expected_sha256 = "A".repeat(64);
    }
    let mut oversized_reason = base.clone();
    if let InventoryEvent::RemoteConflict { reason, .. } = &mut oversized_reason {
        *reason = "x".repeat(513);
    }
    let mut empty_reason = base.clone();
    if let InventoryEvent::RemoteConflict { reason, .. } = &mut empty_reason {
        reason.clear();
    }
    let mut secret_reason = base.clone();
    if let InventoryEvent::RemoteConflict { reason, .. } = &mut secret_reason {
        *reason = "authorization credential was abc".to_owned();
    }
    for invalid in [
        invalid_observed_sha,
        invalid_expected_sha,
        oversized_reason,
        empty_reason,
        secret_reason,
    ] {
        assert!(matches!(
            store.append(&invalid),
            Err(InventoryError::InvalidEvent(_))
        ));
    }

    let no_observation = InventoryEvent::RemoteConflict {
        target_id: "primary".to_owned(),
        relative_path: published.relative_path.clone(),
        expected_sha256: published.sha256.clone(),
        observed_bytes: None,
        observed_sha256: None,
        reason: "remote object is absent".to_owned(),
        observed_at_ms: 3,
    };
    let encoded = serde_json::to_string(&no_observation).unwrap();
    for forbidden_field in [
        "access_key",
        "secret_key",
        "session_token",
        "credential",
        "authorization",
    ] {
        assert!(!encoded.contains(forbidden_field));
    }
    store.append(&no_observation).unwrap();
}

#[test]
fn retention_transitions_require_target_matching_verification_then_intent() {
    let directory = TestDirectory::new("retention-order");
    let store = InventoryStore::new(directory.path());
    let published = part(4);

    assert!(matches!(
        store.append(&remote(&published, "primary", 1)),
        Err(InventoryError::InvalidEvent(_))
    ));
    store.append(&local(published.clone(), 2)).unwrap();
    assert!(matches!(
        store.append(&remote(&published, "secondary", 3)),
        Err(InventoryError::InvalidEvent(_))
    ));
    assert!(matches!(
        store.append(&intent(&published, "primary", 3)),
        Err(InventoryError::InvalidEvent(_))
    ));
    assert!(matches!(
        store.append(&deleted(&published, 4)),
        Err(InventoryError::InvalidEvent(_))
    ));
    store
        .append(&completion(std::slice::from_ref(&published)))
        .unwrap();

    store.append(&remote(&published, "secondary", 5)).unwrap();
    assert!(matches!(
        store.append(&intent(&published, "primary", 6)),
        Err(InventoryError::InvalidEvent(_))
    ));
    store.append(&intent(&published, "secondary", 7)).unwrap();
    store.append(&deleted(&published, 8)).unwrap();
}

#[test]
fn remote_verification_and_pending_metrics_are_isolated_by_target() {
    let directory = TestDirectory::new("target-isolation");
    let store = InventoryStore::new(directory.path());
    let first = part(5);
    let second = part(6);
    store.append(&local(first.clone(), 1)).unwrap();
    store.append(&local(second.clone(), 2)).unwrap();
    store
        .append(&completion(std::slice::from_ref(&first)))
        .unwrap();
    store
        .append(&completion(std::slice::from_ref(&second)))
        .unwrap();
    store.append(&remote(&first, "primary", 3)).unwrap();
    store.append(&remote(&first, "secondary", 4)).unwrap();
    store.append(&remote(&second, "secondary", 5)).unwrap();

    let state = store.load().unwrap();
    let primary_verified = state.remote_verifications["primary"].len();
    let secondary_verified = state.remote_verifications["secondary"].len();
    assert_eq!(
        (primary_verified, state.local_parts.len() - primary_verified),
        (1, 1)
    );
    assert_eq!(
        (
            secondary_verified,
            state.local_parts.len() - secondary_verified
        ),
        (2, 0)
    );

    store.append(&intent(&first, "primary", 6)).unwrap();
    store.append(&intent(&first, "secondary", 7)).unwrap();
    let state = store.load().unwrap();
    assert_eq!(state.delete_intents["primary"].len(), 1);
    assert_eq!(state.delete_intents["secondary"].len(), 1);
}

#[test]
fn interval_completion_requires_the_sorted_exact_matching_part_set() {
    let directory = TestDirectory::new("exact-interval");
    let store = InventoryStore::new(directory.path());
    let first = part(7);
    let mut second = part(8);
    second.start = first.start;
    second.end = first.end;
    store.append(&local(first.clone(), 1)).unwrap();
    store.append(&local(second.clone(), 2)).unwrap();

    assert!(matches!(
        store.append(&completion(std::slice::from_ref(&first))),
        Err(InventoryError::InvalidEvent(_))
    ));
    let wrong_interval = part(9);
    store.append(&local(wrong_interval.clone(), 3)).unwrap();
    assert!(matches!(
        store.append(&completion(&[
            first.clone(),
            second.clone(),
            wrong_interval,
        ])),
        Err(InventoryError::InvalidEvent(_))
    ));

    let mut unpublished = part(12);
    unpublished.start = first.start;
    unpublished.end = first.end;
    assert!(matches!(
        store.append(&completion(&[first.clone(), second.clone(), unpublished])),
        Err(InventoryError::InvalidEvent(_))
    ));

    let mut mismatched = completion(&[first.clone(), second.clone()]);
    if let InventoryEvent::IntervalCompleted { interval } = &mut mismatched {
        interval.part_relative_paths.reverse();
    }
    assert!(matches!(
        store.append(&mismatched),
        Err(InventoryError::InvalidEvent(_))
    ));

    let exact = completion(&[first.clone(), second.clone()]);
    store.append(&exact).unwrap();
    store.append(&exact).unwrap();

    let mut late = part(10);
    late.start = first.start;
    late.end = first.end;
    assert!(matches!(
        store.append(&local(late, 3)),
        Err(InventoryError::InvalidEvent(_))
    ));
    assert_eq!(store.load().unwrap().completed_intervals.len(), 1);
}

#[test]
fn an_advancing_interval_may_complete_with_zero_parts_only_when_genuinely_empty() {
    let directory = TestDirectory::new("empty-interval");
    let store = InventoryStore::new(directory.path());
    let empty = empty_completion(100, 200);
    store.append(&empty).unwrap();
    store.append(&empty).unwrap();

    let mut existing = part(11);
    existing.start = ArchiveCursor {
        day: Some(20_670),
        offset: 300,
    };
    existing.end = ArchiveCursor {
        day: Some(20_670),
        offset: 400,
    };
    store.append(&local(existing, 1)).unwrap();
    assert!(matches!(
        store.append(&empty_completion(300, 400)),
        Err(InventoryError::InvalidEvent(_))
    ));
}

#[test]
fn concurrent_one_shot_appenders_are_serialized_without_lost_events() {
    const WRITERS: usize = 16;
    let directory = TestDirectory::new("concurrent");
    let store = Arc::new(InventoryStore::new(directory.path()));
    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut handles = Vec::new();
    for index in 0..WRITERS {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            store
                .append(&local(part(index + 20), index as u64))
                .unwrap();
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }

    let state = store.load().unwrap();
    assert_eq!(state.local_parts.len(), WRITERS);
    let bytes = fs::read(store.path()).unwrap();
    assert_eq!(bytes.iter().filter(|byte| **byte == b'\n').count(), WRITERS);
    assert_eq!(bytes.last(), Some(&b'\n'));
}

#[test]
fn malformed_torn_oversized_and_noncanonical_lines_are_rejected() {
    let malformed = TestDirectory::new("malformed");
    let malformed_store = InventoryStore::new(malformed.path());
    fs::write(malformed_store.path(), b"{not-json}\n").unwrap();
    assert!(matches!(
        malformed_store.load(),
        Err(InventoryError::MalformedLine { line: 1, .. })
    ));

    let torn = TestDirectory::new("torn");
    let torn_store = InventoryStore::new(torn.path());
    fs::write(torn_store.path(), b"{\"version\":1").unwrap();
    assert!(matches!(
        torn_store.load(),
        Err(InventoryError::TornLine { line: 1 })
    ));

    let oversized = TestDirectory::new("oversized");
    let oversized_store = InventoryStore::new(oversized.path());
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .open(oversized_store.path())
        .unwrap();
    file.write_all(&vec![b'x'; 1024 * 1024]).unwrap();
    file.write_all(b"\n").unwrap();
    drop(file);
    assert!(matches!(
        oversized_store.load(),
        Err(InventoryError::OversizedLine {
            line: 1,
            max_bytes: 1_048_576
        })
    ));

    let noncanonical = TestDirectory::new("noncanonical");
    let noncanonical_store = InventoryStore::new(noncanonical.path());
    noncanonical_store.append(&local(part(40), 1)).unwrap();
    let mut bytes = fs::read(noncanonical_store.path()).unwrap();
    bytes.insert(0, b' ');
    fs::write(noncanonical_store.path(), bytes).unwrap();
    assert!(matches!(
        noncanonical_store.load(),
        Err(InventoryError::NonCanonicalLine { line: 1 })
    ));
}

#[test]
fn invalid_paths_and_checksums_are_rejected_before_append() {
    let directory = TestDirectory::new("validation");
    let store = InventoryStore::new(directory.path());
    for invalid in [
        "../part.parquet",
        "/part.parquet",
        "a\\part.parquet",
        "a//b",
    ] {
        let mut invalid_part = part(41);
        invalid_part.relative_path = invalid.to_owned();
        assert!(matches!(
            store.append(&local(invalid_part, 1)),
            Err(InventoryError::InvalidEvent(_))
        ));
    }
    let mut invalid_sha = part(42);
    invalid_sha.sha256 = "A".repeat(64);
    assert!(matches!(
        store.append(&local(invalid_sha, 1)),
        Err(InventoryError::InvalidEvent(_))
    ));
    assert_eq!(fs::metadata(store.path()).unwrap().len(), 0);
}
