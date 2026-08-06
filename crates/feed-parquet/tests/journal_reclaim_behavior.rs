#![cfg(unix)]

use feed_parquet::{
    reclaim_closed_journals, ArchiveCursor, CursorStore, IntervalIdentity, InventoryEvent,
    InventoryStore, JournalReclaimConfig, PartIdentity, RemoteIdentity,
};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);
const TARGET: &str = "target-journals";
const DAY_MS: u64 = 86_400_000;

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-journal-reclaim-{label}-{}-{sequence}",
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

struct Fixture {
    directory: TestDir,
    archive: PathBuf,
    cursors: PathBuf,
    lock: PathBuf,
    okx_root: PathBuf,
    hip3_root: PathBuf,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let directory = TestDir::new(label);
        let archive = directory.join("archive");
        let cursors = directory.join("cursors");
        let lock = directory.join("rotate.lock");
        let okx_root = directory.join("okx-feed");
        let hip3_root = directory.join("hip3-feed");
        fs::create_dir_all(&archive).unwrap();
        fs::create_dir_all(&cursors).unwrap();
        fs::create_dir_all(&okx_root).unwrap();
        fs::create_dir_all(okx_root.join("journal")).unwrap();
        fs::create_dir_all(&hip3_root).unwrap();
        fs::create_dir_all(hip3_root.join("journal")).unwrap();
        Self {
            directory,
            archive,
            cursors,
            lock,
            okx_root,
            hip3_root,
        }
    }

    fn config(&self, now_ms: u64, min_age_ms: u64) -> JournalReclaimConfig {
        JournalReclaimConfig {
            archive_root: self.archive.clone(),
            cursor_directory: self.cursors.clone(),
            target_id: TARGET.to_owned(),
            venue_roots: vec![self.okx_root.clone(), self.hip3_root.clone()],
            min_age_ms,
            max_delete_bytes: u64::MAX,
            max_delete_trees: u64::MAX,
            dry_run: false,
            now_ms,
            rotate_lock_path: self.lock.clone(),
        }
    }

    fn seed_clean_inventory(&self) {
        let bytes = b"part";
        let relative_path =
            "venue=okx/dataset=trades/date=2026-08-05/hour=00/part-okx%3Ajournal-d00000000-o0-d00000000-o10-00000.parquet"
                .to_owned();
        let path = self.archive.join(&relative_path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = File::create(&path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
        let sha = format!("{:x}", Sha256::digest(bytes));
        let part = PartIdentity {
            relative_path: relative_path.clone(),
            sha256: sha.clone(),
            bytes: bytes.len() as u64,
            rows: 1,
            venue: "okx".to_owned(),
            dataset: "trades".to_owned(),
            date: "2026-08-05".to_owned(),
            hour: 0,
            source: "okx:journal".to_owned(),
            start: ArchiveCursor {
                day: Some(0),
                offset: 0,
            },
            end: ArchiveCursor {
                day: Some(0),
                offset: 10,
            },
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
                    start: part.start,
                    end: part.end,
                    compact_manifest_relative_path: ".feed-parquet-intents/okx.json".to_owned(),
                    compact_manifest_sha256: sha.clone(),
                    part_relative_paths: vec![relative_path.clone()],
                },
            })
            .unwrap();
        inventory
            .append(&InventoryEvent::RemoteVerified {
                remote: RemoteIdentity {
                    target_id: TARGET.to_owned(),
                    relative_path,
                    expected_bytes: part.bytes,
                    expected_sha256: sha,
                    backend: "s3".to_owned(),
                    container: "bucket".to_owned(),
                    object: "object".to_owned(),
                    version: None,
                    verification_method: "full_get_sha256".to_owned(),
                    verification_evidence: "exact".to_owned(),
                    verified_at_ms: 1,
                },
            })
            .unwrap();
    }
}

fn touch_old(path: &Path, age_ms: u64) {
    let modified = SystemTime::UNIX_EPOCH + Duration::from_millis(1_000_000_000 - age_ms);
    filetime_set(path, modified);
}

fn filetime_set(path: &Path, modified: SystemTime) {
    let file = File::open(path).unwrap_or_else(|_| File::create(path).unwrap());
    file.set_modified(modified).unwrap();
}

#[test]
fn never_touches_live_journal_and_reclaims_aged_quarantine() {
    let fixture = Fixture::new("quarantine");
    fixture.seed_clean_inventory();
    let live = fixture.okx_root.join("journal/events.jsonl");
    fs::write(&live, b"live-journal").unwrap();
    let quarantine = fixture
        .okx_root
        .join("journal-quarantine-20260806T133658Z");
    fs::create_dir_all(&quarantine).unwrap();
    fs::write(quarantine.join("events.jsonl"), b"old-jsonl-bytes").unwrap();
    touch_old(&quarantine, 8 * DAY_MS);

    let report = reclaim_closed_journals(&fixture.config(1_000_000_000, 7 * DAY_MS)).unwrap();
    assert_eq!(report.deleted_trees, 1);
    assert!(!quarantine.exists());
    assert_eq!(fs::read(&live).unwrap(), b"live-journal");
}

#[test]
fn dated_archive_requires_all_venue_cursors_past_archived_day() {
    let fixture = Fixture::new("dated");
    fixture.seed_clean_inventory();
    let archived = fixture.hip3_root.join("journal-archive-20260806");
    let day_dir = archived.join("2026-08-06");
    fs::create_dir_all(&day_dir).unwrap();
    fs::write(day_dir.join("feed-trades.msgpack"), b"archived").unwrap();
    touch_old(&archived, 10 * DAY_MS);

    CursorStore::new(fixture.cursors.join("hip3--feed-trades.cursor.json"))
        .commit(&ArchiveCursor {
            day: Some(20_671),
            offset: 100,
        })
        .unwrap();
    // Age gate disabled so this assertion isolates the dated-cursor rule.
    let blocked = reclaim_closed_journals(&fixture.config(1_000_000_000, 0)).unwrap();
    assert_eq!(blocked.skipped_cursor, 1, "{blocked:?}");
    assert!(archived.exists());

    CursorStore::new(fixture.cursors.join("hip3--feed-trades.cursor.json"))
        .commit(&ArchiveCursor {
            day: Some(20_672),
            offset: 0,
        })
        .unwrap();
    let report = reclaim_closed_journals(&fixture.config(1_000_000_000, 0)).unwrap();
    assert_eq!(report.deleted_trees, 1, "{report:?}");
    assert!(!archived.exists());
}

#[test]
fn inventory_conflicts_or_pending_uploads_block_reclaim() {
    let fixture = Fixture::new("inventory");
    let quarantine = fixture.okx_root.join("journal-quarantine-old");
    fs::create_dir_all(&quarantine).unwrap();
    fs::write(quarantine.join("events.jsonl"), b"bytes").unwrap();
    touch_old(&quarantine, 10 * DAY_MS);

    let bytes = b"part";
    let relative_path =
        "venue=okx/dataset=trades/date=2026-08-05/hour=00/part-okx%3Ajournal-d00000000-o0-d00000000-o10-00000.parquet"
            .to_owned();
    let path = fixture.archive.join(&relative_path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, bytes).unwrap();
    let sha = format!("{:x}", Sha256::digest(bytes));
    let part = PartIdentity {
        relative_path: relative_path.clone(),
        sha256: sha.clone(),
        bytes: bytes.len() as u64,
        rows: 1,
        venue: "okx".to_owned(),
        dataset: "trades".to_owned(),
        date: "2026-08-05".to_owned(),
        hour: 0,
        source: "okx:journal".to_owned(),
        start: ArchiveCursor {
            day: Some(0),
            offset: 0,
        },
        end: ArchiveCursor {
            day: Some(0),
            offset: 10,
        },
    };
    let inventory = InventoryStore::new(&fixture.archive);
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
                start: part.start,
                end: part.end,
                compact_manifest_relative_path: ".feed-parquet-intents/okx.json".to_owned(),
                compact_manifest_sha256: sha.clone(),
                part_relative_paths: vec![relative_path.clone()],
            },
        })
        .unwrap();
    // Pending upload: published + completed, but not remote-verified.
    let pending = reclaim_closed_journals(&fixture.config(1_000_000_000, 7 * DAY_MS)).unwrap();
    assert_eq!(pending.skipped_inventory, 1);
    assert!(quarantine.exists());

    inventory
        .append(&InventoryEvent::RemoteConflict {
            target_id: TARGET.to_owned(),
            relative_path,
            expected_sha256: sha,
            observed_bytes: Some(part.bytes),
            observed_sha256: Some(format!("{:x}", Sha256::digest(b"other"))),
            reason: "mismatch".to_owned(),
            observed_at_ms: 1,
        })
        .unwrap();
    let conflicted = reclaim_closed_journals(&fixture.config(1_000_000_000, 7 * DAY_MS)).unwrap();
    assert_eq!(conflicted.skipped_inventory, 1);
    assert!(quarantine.exists());
}

#[test]
fn dry_run_reports_without_deleting_and_symlinks_are_skipped() {
    let fixture = Fixture::new("dry-run");
    fixture.seed_clean_inventory();
    let quarantine = fixture.okx_root.join("journal-quarantine-old");
    fs::create_dir_all(&quarantine).unwrap();
    fs::write(quarantine.join("events.jsonl"), b"bytes").unwrap();
    touch_old(&quarantine, 10 * DAY_MS);

    let mut config = fixture.config(1_000_000_000, 7 * DAY_MS);
    config.dry_run = true;
    let report = reclaim_closed_journals(&config).unwrap();
    assert_eq!(report.would_delete_trees, 1);
    assert_eq!(report.deleted_trees, 0);
    assert!(quarantine.exists());

    let linked = fixture.okx_root.join("journal-archive-linked");
    let outside = fixture.directory.join("outside-target");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("events.jsonl"), b"bytes").unwrap();
    symlink(&outside, &linked).unwrap();
    let unsafe_report = reclaim_closed_journals(&fixture.config(1_000_000_000, 0)).unwrap();
    assert!(unsafe_report.skipped_unsafe >= 1, "{unsafe_report:?}");
    assert!(linked.exists());
    // The real quarantine is still deleted; the symlink candidate is not followed.
    assert!(!quarantine.exists());
    assert_eq!(fs::read(outside.join("events.jsonl")).unwrap(), b"bytes");
}

#[test]
fn age_gate_and_byte_limits_are_enforced() {
    let fixture = Fixture::new("limits");
    fixture.seed_clean_inventory();
    let young = fixture.okx_root.join("journal-quarantine-young");
    fs::create_dir_all(&young).unwrap();
    fs::write(young.join("events.jsonl"), b"young").unwrap();
    touch_old(&young, DAY_MS);

    let old = fixture.okx_root.join("journal-quarantine-old");
    fs::create_dir_all(&old).unwrap();
    fs::write(old.join("events.jsonl"), b"0123456789").unwrap();
    touch_old(&old, 10 * DAY_MS);

    let mut config = fixture.config(1_000_000_000, 7 * DAY_MS);
    config.max_delete_bytes = 5;
    let limited = reclaim_closed_journals(&config).unwrap();
    assert!(limited.stopped_at_limit);
    assert_eq!(limited.deleted_trees, 0);
    assert!(old.exists());
    assert!(young.exists());

    let aged_out = reclaim_closed_journals(&fixture.config(1_000_000_000, 7 * DAY_MS)).unwrap();
    // Only the aged quarantine is eligible; the young tree remains.
    assert_eq!(aged_out.skipped_age, 1);
    assert_eq!(aged_out.deleted_trees, 1);
    assert!(!old.exists());
    assert!(young.exists());
}
