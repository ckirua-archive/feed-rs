#![cfg(unix)]

use feed_parquet::{
    retain_verified_parts_with, ArchiveCursor, CursorStore, IntervalIdentity, InventoryEvent,
    InventoryStore, PartIdentity, RemoteIdentity, RetentionConfig, RetentionEnvironment,
    RetentionFailurePoint,
};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Duration;

const TARGET: &str = "target-1";
static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-retention-{label}-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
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

struct RaceMutation {
    point: RetentionFailurePoint,
    path: PathBuf,
    bytes: Vec<u8>,
}

impl RaceMutation {
    fn replace(self) -> io::Result<()> {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let replacement = self.path.with_extension(format!("race-{sequence}"));
        fs::write(&replacement, self.bytes)?;
        fs::rename(replacement, self.path)
    }
}

#[derive(Default)]
struct Environment {
    free: u64,
    released: VecDeque<u64>,
    fail_at: Option<RetentionFailurePoint>,
    failed: bool,
    race: Option<RaceMutation>,
}

impl RetentionEnvironment for Environment {
    fn available_bytes(&mut self, _archive_root: &Path) -> io::Result<u64> {
        Ok(self.free)
    }

    fn checkpoint(&mut self, point: RetentionFailurePoint) -> io::Result<()> {
        if self
            .race
            .as_ref()
            .is_some_and(|mutation| mutation.point == point)
        {
            self.race.take().expect("checked race mutation").replace()?;
        }
        if point == RetentionFailurePoint::AfterLocalDeleted {
            self.free = self
                .free
                .saturating_add(self.released.pop_front().unwrap_or(0));
        }
        if self.fail_at == Some(point) && !self.failed {
            self.failed = true;
            return Err(io::Error::new(io::ErrorKind::Other, "injected crash"));
        }
        Ok(())
    }
}

struct BlockingBeforeUnlinkEnvironment {
    reached: Sender<()>,
    release: Receiver<()>,
}

impl RetentionEnvironment for BlockingBeforeUnlinkEnvironment {
    fn available_bytes(&mut self, _archive_root: &Path) -> io::Result<u64> {
        Ok(0)
    }

    fn checkpoint(&mut self, point: RetentionFailurePoint) -> io::Result<()> {
        if point == RetentionFailurePoint::BeforeUnlink {
            self.reached
                .send(())
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "test receiver closed"))?;
            self.release
                .recv()
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "test sender closed"))?;
        }
        Ok(())
    }
}

struct ObserveBeforeUnlinkEnvironment {
    reached: Sender<()>,
}

impl RetentionEnvironment for ObserveBeforeUnlinkEnvironment {
    fn available_bytes(&mut self, _archive_root: &Path) -> io::Result<u64> {
        Ok(0)
    }

    fn checkpoint(&mut self, point: RetentionFailurePoint) -> io::Result<()> {
        if point == RetentionFailurePoint::BeforeUnlink {
            let _ = self.reached.send(());
        }
        Ok(())
    }
}

struct Fixture {
    directory: TestDir,
    archive: PathBuf,
    cursors: PathBuf,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let directory = TestDir::new(label);
        let archive = directory.join("archive");
        let cursors = directory.join("cursors");
        fs::create_dir_all(&archive).unwrap();
        fs::create_dir_all(&cursors).unwrap();
        Self {
            directory,
            archive,
            cursors,
        }
    }

    fn config(&self, now_ms: u64) -> RetentionConfig {
        RetentionConfig {
            archive_root: self.archive.clone(),
            cursor_directory: self.cursors.clone(),
            target_id: TARGET.to_owned(),
            grace_ms: 100,
            start_free_bytes: 1_000,
            target_free_bytes: 2_000,
            max_delete_bytes: u64::MAX,
            max_delete_files: u64::MAX,
            dry_run: false,
            now_ms,
        }
    }

    fn cursor(&self, cursor: ArchiveCursor) {
        CursorStore::new(self.cursors.join("okx--journal.cursor.json"))
            .commit(&cursor)
            .unwrap();
    }

    fn publish(&self, index: usize, bytes: &[u8], verified_at_ms: Option<u64>) -> PartIdentity {
        let start = ArchiveCursor {
            day: Some(0),
            offset: (index as u64) * 10,
        };
        let end = ArchiveCursor {
            day: Some(0),
            offset: (index as u64 + 1) * 10,
        };
        let relative_path = format!(
            "venue=okx/dataset=trades/date=2026-08-05/hour=00/part-okx%3Ajournal-d00000000-o{}-d00000000-o{}-{index:05}.parquet",
            start.offset, end.offset
        );
        let path = self.archive.join(&relative_path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = File::create(&path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
        let part_sha256 = sha256(bytes);
        let part = PartIdentity {
            relative_path: relative_path.clone(),
            sha256: part_sha256.clone(),
            bytes: bytes.len() as u64,
            rows: 1,
            venue: "okx".to_owned(),
            dataset: "trades".to_owned(),
            date: "2026-08-05".to_owned(),
            hour: 0,
            source: "okx:journal".to_owned(),
            start,
            end,
        };
        let inventory = InventoryStore::new(&self.archive);
        inventory
            .append(&InventoryEvent::LocalPartPublished {
                part: part.clone(),
                published_at_ms: 1,
            })
            .unwrap();
        inventory
            .append(&InventoryEvent::IntervalCompleted {
                interval: IntervalIdentity {
                    source: part.source.clone(),
                    start,
                    end,
                    compact_manifest_relative_path: format!(
                        ".feed-parquet-intents/source=okx%3Ajournal/interval-{}-{}.json",
                        start.offset, end.offset
                    ),
                    compact_manifest_sha256: sha256(format!("manifest-{index}").as_bytes()),
                    part_relative_paths: vec![relative_path.clone()],
                },
            })
            .unwrap();
        if let Some(verified_at_ms) = verified_at_ms {
            inventory
                .append(&InventoryEvent::RemoteVerified {
                    remote: RemoteIdentity {
                        target_id: TARGET.to_owned(),
                        relative_path,
                        expected_bytes: part.bytes,
                        expected_sha256: part_sha256,
                        backend: "s3".to_owned(),
                        container: "bucket".to_owned(),
                        object: format!("object-{index}"),
                        version: None,
                        verification_method: "full_get_sha256".to_owned(),
                        verification_evidence: "exact".to_owned(),
                        verified_at_ms,
                    },
                })
                .unwrap();
        }
        part
    }
}

fn quarantine_name(part: &PartIdentity) -> String {
    let mut digest = Sha256::new();
    digest.update(TARGET.as_bytes());
    digest.update([0]);
    digest.update(part.relative_path.as_bytes());
    digest.update([0]);
    digest.update(part.sha256.as_bytes());
    format!("{:x}.parquet", digest.finalize())
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[test]
fn validates_hysteresis_and_nonzero_limits() {
    let fixture = Fixture::new("config");
    let mut environment = Environment::default();
    let mut config = fixture.config(1_000);
    config.target_free_bytes = config.start_free_bytes;
    assert!(retain_verified_parts_with(&config, &mut environment).is_err());
    config.target_free_bytes += 1;
    config.max_delete_bytes = 0;
    assert!(retain_verified_parts_with(&config, &mut environment).is_err());
    config.max_delete_bytes = 1;
    config.max_delete_files = 0;
    assert!(retain_verified_parts_with(&config, &mut environment).is_err());
}

#[test]
fn grace_is_strict_and_clock_rollback_never_weakens_it() {
    for (label, now_ms, should_delete, rollback) in [
        ("boundary", 1_100, false, false),
        ("past", 1_101, true, false),
        ("rollback", 999, false, true),
    ] {
        let fixture = Fixture::new(label);
        let part = fixture.publish(0, b"part", Some(1_000));
        fixture.cursor(part.end);
        let mut environment = Environment {
            released: VecDeque::from([part.bytes]),
            ..Environment::default()
        };
        let report = retain_verified_parts_with(&fixture.config(now_ms), &mut environment).unwrap();
        assert_eq!(
            !fixture.archive.join(&part.relative_path).exists(),
            should_delete
        );
        assert_eq!(report.skipped_clock_rollback > 0, rollback);
    }
}

#[test]
fn starts_only_below_low_watermark_orders_oldest_and_stops_at_target() {
    let fixture = Fixture::new("ordering");
    let newest = fixture.publish(0, b"newest", Some(300));
    let oldest = fixture.publish(1, b"oldest", Some(100));
    let middle = fixture.publish(2, b"middle", Some(200));
    fixture.cursor(middle.end);
    let mut config = fixture.config(1_000);
    config.start_free_bytes = 100;
    config.target_free_bytes = 110;
    let mut enough = Environment {
        free: 100,
        ..Environment::default()
    };
    let report = retain_verified_parts_with(&config, &mut enough).unwrap();
    assert_eq!(report.deleted_files, 0);

    let mut low = Environment {
        free: 99,
        released: VecDeque::from([oldest.bytes, middle.bytes]),
        ..Environment::default()
    };
    let report = retain_verified_parts_with(&config, &mut low).unwrap();
    assert_eq!(report.deleted_files, 2);
    assert!(!fixture.archive.join(&oldest.relative_path).exists());
    assert!(!fixture.archive.join(&middle.relative_path).exists());
    assert!(fixture.archive.join(&newest.relative_path).exists());
    assert!(report.stopped_at_target);
}

#[test]
fn file_and_byte_limits_are_hard() {
    let fixture = Fixture::new("limits");
    let first = fixture.publish(0, b"1234", Some(1));
    let second = fixture.publish(1, b"5678", Some(2));
    fixture.cursor(second.end);
    let mut config = fixture.config(1_000);
    config.max_delete_files = 1;
    config.max_delete_bytes = 4;
    let mut environment = Environment {
        released: VecDeque::from([4]),
        ..Environment::default()
    };
    let report = retain_verified_parts_with(&config, &mut environment).unwrap();
    assert_eq!(report.deleted_files, 1);
    assert!(report.stopped_at_limit);
    assert!(!fixture.archive.join(first.relative_path).exists());
    assert!(fixture.archive.join(second.relative_path).exists());
}

#[test]
fn cursor_must_be_at_or_beyond_the_completed_interval_end() {
    let fixture = Fixture::new("cursor-behind");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.start);
    let report =
        retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default()).unwrap();
    assert_eq!(report.skipped_cursor, 1);
    assert!(fixture.archive.join(part.relative_path).exists());
}

#[test]
fn absent_remote_verification_and_sticky_conflict_are_ineligible() {
    let fixture = Fixture::new("remote-state");
    let missing = fixture.publish(0, b"missing", None);
    let conflict = fixture.publish(1, b"conflict", None);
    fixture.cursor(conflict.end);
    InventoryStore::new(&fixture.archive)
        .append(&InventoryEvent::RemoteConflict {
            target_id: TARGET.to_owned(),
            relative_path: conflict.relative_path.clone(),
            expected_sha256: conflict.sha256.clone(),
            observed_bytes: Some(conflict.bytes),
            observed_sha256: Some(sha256(b"different")),
            reason: "different object".to_owned(),
            observed_at_ms: 1,
        })
        .unwrap();
    let report =
        retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default()).unwrap();
    assert_eq!(report.skipped_remote, 1);
    assert_eq!(report.skipped_conflict, 1);
    assert!(fixture.archive.join(missing.relative_path).exists());
    assert!(fixture.archive.join(conflict.relative_path).exists());
}

#[test]
fn exact_bytes_and_sha_are_recomputed_immediately_before_intent() {
    let fixture = Fixture::new("corruption");
    let part = fixture.publish(0, b"original", Some(1));
    fixture.cursor(part.end);
    fs::write(fixture.archive.join(&part.relative_path), b"corrupt!").unwrap();
    let report =
        retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default()).unwrap();
    assert_eq!(report.skipped_local_mismatch, 1);
    assert!(InventoryStore::new(&fixture.archive)
        .load()
        .unwrap()
        .delete_intents
        .is_empty());
}

#[test]
fn symlinks_and_non_files_fail_closed() {
    for label in ["symlink", "directory"] {
        let fixture = Fixture::new(label);
        let part = fixture.publish(0, b"original", Some(1));
        fixture.cursor(part.end);
        let path = fixture.archive.join(&part.relative_path);
        fs::remove_file(&path).unwrap();

        if label == "symlink" {
            let outside = fixture.directory.join("outside");
            fs::write(&outside, b"original").unwrap();
            symlink(&outside, &path).unwrap();
        } else {
            fs::create_dir(&path).unwrap();
        }
        let result =
            retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default());
        if label == "symlink" {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().skipped_local_mismatch, 1);
        }
        assert!(path.exists());
        assert!(InventoryStore::new(&fixture.archive)
            .load()
            .unwrap()
            .delete_intents
            .is_empty());
    }
}
#[test]
fn source_replacement_after_delete_intent_is_never_quarantined() {
    let fixture = Fixture::new("source-race");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);
    let source = fixture.archive.join(&part.relative_path);
    let result = retain_verified_parts_with(
        &fixture.config(1_000),
        &mut Environment {
            race: Some(RaceMutation {
                point: RetentionFailurePoint::BeforeRename,
                path: source.clone(),
                bytes: b"evil".to_vec(),
            }),
            ..Environment::default()
        },
    );
    assert!(result.is_err());
    assert_eq!(fs::read(&source).unwrap(), b"evil");
    assert!(!fixture
        .archive
        .join(".feed-parquet-retention-quarantine")
        .join(quarantine_name(&part))
        .exists());
    assert!(!InventoryStore::new(&fixture.archive)
        .load()
        .unwrap()
        .locally_deleted
        .contains_key(&part.relative_path));
}

#[test]
fn quarantine_replacement_before_unlink_is_restored_and_preserved() {
    let fixture = Fixture::new("quarantine-race");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);
    let quarantine_path = fixture
        .archive
        .join(".feed-parquet-retention-quarantine")
        .join(quarantine_name(&part));
    let result = retain_verified_parts_with(
        &fixture.config(1_000),
        &mut Environment {
            race: Some(RaceMutation {
                point: RetentionFailurePoint::BeforeUnlink,
                path: quarantine_path.clone(),
                bytes: b"evil".to_vec(),
            }),
            ..Environment::default()
        },
    );
    assert!(result.is_err());
    assert_eq!(
        fs::read(fixture.archive.join(&part.relative_path)).unwrap(),
        b"evil"
    );
    assert!(!quarantine_path.exists());
    assert!(!InventoryStore::new(&fixture.archive)
        .load()
        .unwrap()
        .locally_deleted
        .contains_key(&part.relative_path));
}

#[test]
fn retention_lock_serializes_identity_check_and_unlink() {
    let fixture = Fixture::new("serialized");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);

    let (first_reached_tx, first_reached_rx) = mpsc::channel();
    let (release_first_tx, release_first_rx) = mpsc::channel();
    let first_config = fixture.config(1_000);
    let first = thread::spawn(move || {
        retain_verified_parts_with(
            &first_config,
            &mut BlockingBeforeUnlinkEnvironment {
                reached: first_reached_tx,
                release: release_first_rx,
            },
        )
    });
    first_reached_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first pass must reach the protected unlink boundary");

    let (second_started_tx, second_started_rx) = mpsc::channel();
    let (second_unlink_tx, second_unlink_rx) = mpsc::channel();
    let second_config = fixture.config(1_000);
    let second = thread::spawn(move || {
        second_started_tx.send(()).unwrap();
        retain_verified_parts_with(
            &second_config,
            &mut ObserveBeforeUnlinkEnvironment {
                reached: second_unlink_tx,
            },
        )
    });
    second_started_rx.recv().unwrap();
    assert!(
        matches!(
            second_unlink_rx.recv_timeout(Duration::from_secs(1)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "a cooperating second pass reached unlink while the first held the archive lock"
    );

    release_first_tx.send(()).unwrap();
    assert_eq!(first.join().unwrap().unwrap().deleted_files, 1);
    assert_eq!(second.join().unwrap().unwrap().deleted_files, 0);
    assert!(
        second_unlink_rx.try_recv().is_err(),
        "the serialized second pass must observe the completed deletion"
    );
    assert!(InventoryStore::new(&fixture.archive)
        .load()
        .unwrap()
        .locally_deleted
        .contains_key(&part.relative_path));
}

#[test]
fn quarantine_is_owner_only() {
    let fixture = Fixture::new("quarantine-mode");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);
    retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default()).unwrap();

    let mode = fs::metadata(fixture.archive.join(".feed-parquet-retention-quarantine"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o7777, 0o700);
}

#[test]
fn quarantine_with_non_owner_permissions_fails_closed() {
    let fixture = Fixture::new("unsafe-quarantine-mode");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);
    let quarantine = fixture.archive.join(".feed-parquet-retention-quarantine");
    fs::create_dir(&quarantine).unwrap();
    fs::set_permissions(&quarantine, fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default()).is_err()
    );
    assert!(fixture.archive.join(part.relative_path).exists());
    assert_eq!(
        fs::metadata(quarantine).unwrap().permissions().mode() & 0o7777,
        0o755
    );
}

#[test]
fn retention_lock_rejects_symlinks_and_non_files() {
    for kind in ["symlink", "directory"] {
        let fixture = Fixture::new(&format!("unsafe-lock-{kind}"));
        let lock = fixture.archive.join(".feed-parquet-retention.lock");
        if kind == "symlink" {
            let outside = fixture.directory.join("outside-lock");
            fs::write(&outside, b"unchanged").unwrap();
            symlink(&outside, &lock).unwrap();
        } else {
            fs::create_dir(&lock).unwrap();
        }
        assert!(
            retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default())
                .is_err()
        );
    }
}

#[test]
fn traversal_inventory_is_rejected_before_any_filesystem_action() {
    let fixture = Fixture::new("traversal");
    let inventory = InventoryStore::new(&fixture.archive);
    fs::write(
        inventory.path(),
        concat!(
            "{\"version\":1,\"event\":{\"kind\":\"local_part_published\",\"part\":{",
            "\"relative_path\":\"../journal\",\"sha256\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",",
            "\"bytes\":1,\"rows\":1,\"venue\":\"okx\",\"dataset\":\"trades\",\"date\":\"2026-08-05\",",
            "\"hour\":0,\"source\":\"okx:journal\",\"start\":{\"day\":0,\"offset\":0},",
            "\"end\":{\"day\":0,\"offset\":1}},\"published_at_ms\":1}}\n"
        ),
    )
    .unwrap();
    let outside = fixture.directory.join("journal");
    fs::write(&outside, b"x").unwrap();
    assert!(
        retain_verified_parts_with(&fixture.config(1_000), &mut Environment::default()).is_err()
    );
    assert_eq!(fs::read(outside).unwrap(), b"x");
}

#[test]
fn dry_run_performs_checks_without_inventory_or_filesystem_mutation() {
    let fixture = Fixture::new("dry-run");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);
    let inventory_path = InventoryStore::new(&fixture.archive).path().to_owned();
    let inventory_before = fs::read(&inventory_path).unwrap();
    let mut config = fixture.config(1_000);
    config.dry_run = true;
    let report = retain_verified_parts_with(&config, &mut Environment::default()).unwrap();
    assert_eq!(report.would_delete_files, 1);
    assert_eq!(report.deleted_files, 0);
    assert!(fixture.archive.join(part.relative_path).exists());
    assert_eq!(fs::read(inventory_path).unwrap(), inventory_before);
    assert!(!fixture
        .archive
        .join(".feed-parquet-retention-quarantine")
        .exists());

    let empty = Fixture::new("dry-run-empty");
    let mut empty_config = empty.config(1_000);
    empty_config.dry_run = true;
    let empty_inventory = InventoryStore::new(&empty.archive).path().to_owned();
    retain_verified_parts_with(&empty_config, &mut Environment::default()).unwrap();
    assert!(!empty_inventory.exists());
}

#[test]
fn recovery_handles_exact_source_and_quarantine_both_existing() {
    let fixture = Fixture::new("both");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);
    InventoryStore::new(&fixture.archive)
        .append(&InventoryEvent::DeleteIntent {
            relative_path: part.relative_path.clone(),
            sha256: part.sha256.clone(),
            target_id: TARGET.to_owned(),
            requested_at_ms: 1_000,
        })
        .unwrap();
    let quarantine = fixture.archive.join(".feed-parquet-retention-quarantine");
    fs::create_dir(&quarantine).unwrap();
    fs::set_permissions(&quarantine, fs::Permissions::from_mode(0o700)).unwrap();
    fs::copy(
        fixture.archive.join(&part.relative_path),
        quarantine.join(quarantine_name(&part)),
    )
    .unwrap();

    let report = retain_verified_parts_with(
        &fixture.config(1_000),
        &mut Environment {
            released: VecDeque::from([part.bytes]),
            ..Environment::default()
        },
    )
    .unwrap();
    assert_eq!(report.recovered_files, 1);
    assert!(!fixture.archive.join(&part.relative_path).exists());
    assert!(!quarantine.join(quarantine_name(&part)).exists());
}

#[test]
fn source_intent_recovery_rechecks_current_eligibility_before_rename() {
    for condition in ["cursor-removed", "grace-raised", "clock-rollback"] {
        let fixture = Fixture::new(condition);
        let part = fixture.publish(0, b"part", Some(1));
        fixture.cursor(part.end);
        let initial_config = fixture.config(1_000);
        let first = retain_verified_parts_with(
            &initial_config,
            &mut Environment {
                fail_at: Some(RetentionFailurePoint::AfterDeleteIntent),
                ..Environment::default()
            },
        );
        assert!(first.is_err());

        let mut recovery_config = initial_config;
        match condition {
            "cursor-removed" => {
                fs::remove_file(fixture.cursors.join("okx--journal.cursor.json")).unwrap();
            }
            "grace-raised" => recovery_config.grace_ms = 1_000,
            "clock-rollback" => recovery_config.now_ms = 0,
            _ => unreachable!(),
        }
        let report =
            retain_verified_parts_with(&recovery_config, &mut Environment::default()).unwrap();
        assert!(fixture.archive.join(&part.relative_path).exists());
        assert!(!fixture
            .archive
            .join(".feed-parquet-retention-quarantine")
            .join(quarantine_name(&part))
            .exists());
        assert!(!InventoryStore::new(&fixture.archive)
            .load()
            .unwrap()
            .locally_deleted
            .contains_key(&part.relative_path));
        match condition {
            "cursor-removed" => assert_eq!(report.skipped_cursor, 1),
            "grace-raised" => assert_eq!(report.skipped_grace, 1),
            "clock-rollback" => assert_eq!(report.skipped_clock_rollback, 1),
            _ => unreachable!(),
        }
    }
}

#[test]
fn exact_post_rename_intent_finishes_despite_later_eligibility_changes() {
    let fixture = Fixture::new("post-rename-current-state");
    let part = fixture.publish(0, b"part", Some(1));
    fixture.cursor(part.end);
    let initial_config = fixture.config(1_000);
    let first = retain_verified_parts_with(
        &initial_config,
        &mut Environment {
            fail_at: Some(RetentionFailurePoint::AfterRename),
            ..Environment::default()
        },
    );
    assert!(first.is_err());
    assert!(!fixture.archive.join(&part.relative_path).exists());

    fs::remove_file(fixture.cursors.join("okx--journal.cursor.json")).unwrap();
    let mut recovery_config = initial_config;
    recovery_config.now_ms = 0;
    recovery_config.grace_ms = u64::MAX;
    let report = retain_verified_parts_with(
        &recovery_config,
        &mut Environment {
            released: VecDeque::from([part.bytes]),
            ..Environment::default()
        },
    )
    .unwrap();
    assert_eq!(report.recovered_files, 1);
    assert!(!fixture
        .archive
        .join(".feed-parquet-retention-quarantine")
        .join(quarantine_name(&part))
        .exists());
    assert!(InventoryStore::new(&fixture.archive)
        .load()
        .unwrap()
        .locally_deleted
        .contains_key(&part.relative_path));
}

#[test]
fn every_durable_transition_recovers_idempotently_after_an_injected_crash() {
    let points = [
        RetentionFailurePoint::BeforeDeleteIntent,
        RetentionFailurePoint::AfterDeleteIntent,
        RetentionFailurePoint::BeforeRename,
        RetentionFailurePoint::AfterRename,
        RetentionFailurePoint::AfterSourceDirectorySync,
        RetentionFailurePoint::AfterRenameDirectorySync,
        RetentionFailurePoint::BeforeUnlink,
        RetentionFailurePoint::AfterUnlink,
        RetentionFailurePoint::AfterUnlinkDirectorySync,
        RetentionFailurePoint::BeforeLocalDeleted,
        RetentionFailurePoint::AfterLocalDeleted,
    ];
    for point in points {
        let fixture = Fixture::new(&format!("crash-{point:?}"));
        let part = fixture.publish(0, b"part", Some(1));
        fixture.cursor(part.end);
        let config = fixture.config(1_000);
        let first = retain_verified_parts_with(
            &config,
            &mut Environment {
                released: VecDeque::from([part.bytes]),
                fail_at: Some(point),
                ..Environment::default()
            },
        );
        assert!(first.is_err(), "{point:?} did not inject a failure");

        let mut recovery = Environment {
            released: VecDeque::from([part.bytes]),
            ..Environment::default()
        };
        retain_verified_parts_with(&config, &mut recovery).unwrap();
        retain_verified_parts_with(&config, &mut recovery).unwrap();
        assert!(!fixture.archive.join(&part.relative_path).exists());
        let state = InventoryStore::new(&fixture.archive).load().unwrap();
        assert!(state.locally_deleted.contains_key(&part.relative_path));
    }
}
