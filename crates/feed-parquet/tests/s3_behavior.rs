use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use bytes::Bytes;
use feed_parquet::{
    sync_inventory_to_s3_with_client, ArchiveCursor, IntervalIdentity, InventoryEvent,
    InventoryStore, PartIdentity, S3GetObject, S3HeadObject, S3ObjectClient, S3PutRequest,
    S3RemoteError, S3SyncError, S3TargetConfig, S3UploadConfig,
};
use http_body::{Body, Frame};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "feed-parquet-s3-{label}-{}-{now}-{nonce}",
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

#[derive(Clone)]
struct Object {
    bytes: Vec<u8>,
    checksum: Option<String>,
    version: String,
}

#[derive(Clone, Copy)]
enum PutOutcome {
    Normal,
    PreconditionAfterCreate,
    LostResponseAfterCreate,
}

struct FakeState {
    objects: BTreeMap<String, Object>,
    puts: usize,
    gets: usize,
    heads: usize,
    last_key: Option<String>,
    last_metadata: Option<BTreeMap<String, String>>,
    put_outcome: PutOutcome,
}

struct FakeClient(Mutex<FakeState>);

impl FakeClient {
    fn new() -> Self {
        Self(Mutex::new(FakeState {
            objects: BTreeMap::new(),
            puts: 0,
            gets: 0,
            heads: 0,
            last_key: None,
            last_metadata: None,
            put_outcome: PutOutcome::Normal,
        }))
    }

    fn with_object(key: &str, bytes: &[u8], server_checksum: bool) -> Self {
        let client = Self::new();
        client.0.lock().unwrap().objects.insert(
            key.to_owned(),
            Object {
                bytes: bytes.to_vec(),
                checksum: server_checksum.then(|| checksum_base64(bytes)),
                version: "v-existing".to_owned(),
            },
        );
        client
    }
}

impl S3ObjectClient for FakeClient {
    async fn head(&self, key: &str) -> Result<S3HeadObject, S3RemoteError> {
        let mut state = self.0.lock().unwrap();
        state.heads += 1;
        let object = state.objects.get(key).ok_or(S3RemoteError::NotFound)?;
        Ok(S3HeadObject {
            bytes: object.bytes.len() as u64,
            checksum_sha256: object.checksum.clone(),
            version: Some(object.version.clone()),
        })
    }

    async fn put_if_absent(&self, mut request: S3PutRequest) -> Result<(), S3RemoteError> {
        let mut bytes = Vec::new();
        while let Some(chunk) = request
            .body()
            .try_next()
            .await
            .map_err(|_| S3RemoteError::Unknown)?
        {
            bytes.extend_from_slice(&chunk);
        }
        assert_eq!(bytes.len() as u64, request.content_length);
        assert_eq!(checksum_base64(&bytes), request.checksum_sha256);

        let mut state = self.0.lock().unwrap();
        state.puts += 1;
        state.last_key = Some(request.key.clone());
        state.last_metadata = Some(request.metadata.clone());
        if state.objects.contains_key(&request.key) {
            return Err(S3RemoteError::PreconditionFailed);
        }
        state.objects.insert(
            request.key,
            Object {
                bytes,
                checksum: Some(request.checksum_sha256),
                version: "v-created".to_owned(),
            },
        );
        match state.put_outcome {
            PutOutcome::Normal => Ok(()),
            PutOutcome::PreconditionAfterCreate => Err(S3RemoteError::PreconditionFailed),
            PutOutcome::LostResponseAfterCreate => Err(S3RemoteError::Unknown),
        }
    }

    async fn get(&self, key: &str) -> Result<S3GetObject, S3RemoteError> {
        let mut state = self.0.lock().unwrap();
        state.gets += 1;
        let object = state
            .objects
            .get(key)
            .ok_or(S3RemoteError::NotFound)?
            .clone();
        Ok(S3GetObject {
            body: object.bytes.into(),
            version: Some(object.version),
        })
    }
}

#[derive(Clone)]
enum FakeGetBody {
    OneChunk(Vec<u8>),
    Repeating {
        chunk: Bytes,
        chunks_read: Arc<AtomicUsize>,
    },
    Pending,
}

struct BoundedGetClient {
    head_bytes: u64,
    body: FakeGetBody,
    get_body_timeout: Duration,
}

impl BoundedGetClient {
    fn oversized(head_bytes: u64, body: Vec<u8>) -> Self {
        Self {
            head_bytes,
            body: FakeGetBody::OneChunk(body),
            get_body_timeout: Duration::from_secs(15 * 60),
        }
    }

    fn repeating(head_bytes: u64, chunk: &'static [u8], chunks_read: Arc<AtomicUsize>) -> Self {
        Self {
            head_bytes,
            body: FakeGetBody::Repeating {
                chunk: Bytes::from_static(chunk),
                chunks_read,
            },
            get_body_timeout: Duration::from_secs(15 * 60),
        }
    }

    fn pending(head_bytes: u64, get_body_timeout: Duration) -> Self {
        Self {
            head_bytes,
            body: FakeGetBody::Pending,
            get_body_timeout,
        }
    }
}

struct RepeatingBody {
    chunk: Bytes,
    chunks_read: Arc<AtomicUsize>,
    yield_before_chunk: bool,
}

impl Body for RepeatingBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.yield_before_chunk {
            self.yield_before_chunk = false;
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.yield_before_chunk = true;
        self.chunks_read.fetch_add(1, Ordering::Relaxed);
        Poll::Ready(Some(Ok(Frame::data(self.chunk.clone()))))
    }
}

struct PendingBody;

impl Body for PendingBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Poll::Pending
    }
}

impl S3ObjectClient for BoundedGetClient {
    async fn head(&self, _key: &str) -> Result<S3HeadObject, S3RemoteError> {
        Ok(S3HeadObject {
            bytes: self.head_bytes,
            checksum_sha256: None,
            version: Some("v-head".to_owned()),
        })
    }

    async fn put_if_absent(&self, _request: S3PutRequest) -> Result<(), S3RemoteError> {
        Err(S3RemoteError::Unknown)
    }

    async fn get(&self, _key: &str) -> Result<S3GetObject, S3RemoteError> {
        let body = match &self.body {
            FakeGetBody::OneChunk(bytes) => ByteStream::from(bytes.clone()),
            FakeGetBody::Repeating { chunk, chunks_read } => {
                ByteStream::new(SdkBody::from_body_1_x(RepeatingBody {
                    chunk: chunk.clone(),
                    chunks_read: Arc::clone(chunks_read),
                    yield_before_chunk: true,
                }))
            }
            FakeGetBody::Pending => ByteStream::new(SdkBody::from_body_1_x(PendingBody)),
        };
        Ok(S3GetObject {
            body,
            version: Some("v-get".to_owned()),
        })
    }

    fn get_body_verification_timeout(&self) -> Duration {
        self.get_body_timeout
    }
}

fn target(prefix: &str) -> S3TargetConfig {
    S3TargetConfig {
        endpoint: "https://objects.example.test".to_owned(),
        region: "test-1".to_owned(),
        bucket: "archive".to_owned(),
        prefix: prefix.to_owned(),
        path_style: true,
    }
}

fn limits() -> S3UploadConfig {
    S3UploadConfig {
        max_object_bytes: 1024 * 1024,
        max_objects_per_run: 10,
        max_bytes_per_run: 10 * 1024 * 1024,
    }
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn checksum_base64(bytes: &[u8]) -> String {
    BASE64.encode(Sha256::digest(bytes))
}

fn publish(root: &Path, relative_path: &str, bytes: &[u8]) -> PartIdentity {
    let path = root.join(relative_path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, bytes).unwrap();
    let part = PartIdentity {
        relative_path: relative_path.to_owned(),
        sha256: sha256(bytes),
        bytes: bytes.len() as u64,
        rows: 1,
        venue: "kraken".to_owned(),
        dataset: "book".to_owned(),
        date: "2026-08-05".to_owned(),
        hour: 7,
        source: "journal".to_owned(),
        start: ArchiveCursor {
            day: Some(20_670),
            offset: 0,
        },
        end: ArchiveCursor {
            day: Some(20_670),
            offset: 1,
        },
    };
    let store = InventoryStore::new(root);
    store
        .append(&InventoryEvent::LocalPartPublished {
            part: part.clone(),
            published_at_ms: 1,
        })
        .unwrap();
    store
        .append(&InventoryEvent::IntervalCompleted {
            interval: IntervalIdentity {
                source: part.source.clone(),
                start: part.start,
                end: part.end,
                compact_manifest_relative_path: "manifests/compact.json".to_owned(),
                compact_manifest_sha256: "a".repeat(64),
                part_relative_paths: vec![part.relative_path.clone()],
            },
        })
        .unwrap();
    part
}

#[tokio::test]
async fn absence_is_conditionally_created_then_verified_and_retries_converge() {
    let directory = TestDirectory::new("create");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/part-%25.parquet";
    let part = publish(directory.path(), relative, b"immutable parquet bytes");
    let client = FakeClient::new();
    let target = target("daily/");

    let first =
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 100)
            .await
            .unwrap();
    assert_eq!(first.selected, 1);
    assert_eq!(first.uploaded, 1);
    assert_eq!(first.bytes, part.bytes);
    let state = client.0.lock().unwrap();
    assert_eq!(state.puts, 1);
    assert_eq!(
        state.last_key.as_deref(),
        Some(format!("daily/{relative}").as_str())
    );
    assert_eq!(
        state.last_metadata.as_ref().unwrap().get("sha256"),
        Some(&part.sha256)
    );
    drop(state);

    let retry =
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 200)
            .await
            .unwrap();
    assert_eq!(retry.selected, 0);
    assert_eq!(retry.already_verified, 1);
    assert_eq!(client.0.lock().unwrap().puts, 1);
}

#[tokio::test]
async fn existing_without_trustworthy_server_checksum_uses_full_get() {
    let directory = TestDirectory::new("fallback-get");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/part.parquet";
    let bytes = b"exact existing bytes";
    publish(directory.path(), relative, bytes);
    let client = FakeClient::with_object(&format!("archive/{relative}"), bytes, false);

    let report = sync_inventory_to_s3_with_client(
        directory.path(),
        &target("archive"),
        &limits(),
        &client,
        300,
    )
    .await
    .unwrap();
    assert_eq!(report.reconciled, 1);
    let state = client.0.lock().unwrap();
    assert_eq!(state.puts, 0);
    assert_eq!(state.gets, 1);
}

#[tokio::test]
async fn oversized_get_chunk_records_conflict_without_remote_verification() {
    let directory = TestDirectory::new("oversized-get");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/oversized.parquet";
    let part = publish(directory.path(), relative, b"local");
    let client = BoundedGetClient::oversized(part.bytes, vec![b'x'; 1024 * 1024]);
    let target = target("");

    let report =
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 350)
            .await
            .unwrap();
    assert_eq!(report.conflicts, 1);
    assert_eq!(report.reconciled, 0);
    assert_eq!(report.bytes, 0);

    let inventory = InventoryStore::new(directory.path()).load().unwrap();
    let target_id = target.target_id().unwrap();
    let conflict = inventory
        .remote_conflict(&target_id, &part.relative_path)
        .unwrap();
    assert_eq!(conflict.observed_bytes, None);
    assert_eq!(conflict.observed_sha256, None);
    assert_eq!(conflict.reason, "remote GET exceeded inventory byte count");
    assert!(inventory
        .exact_remote_verification(&target_id, &part.relative_path, part.bytes, &part.sha256)
        .is_none());
}

#[tokio::test]
async fn endless_style_get_stream_is_consumed_only_through_first_oversized_chunk() {
    let directory = TestDirectory::new("endless-get");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/endless.parquet";
    let part = publish(directory.path(), relative, b"12345");
    let chunks_read = Arc::new(AtomicUsize::new(0));
    let client = BoundedGetClient::repeating(part.bytes, b"xx", Arc::clone(&chunks_read));
    let target = target("");

    let report = tokio::time::timeout(
        Duration::from_secs(1),
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 375),
    )
    .await
    .expect("GET verification did not stop at the first oversized chunk")
    .unwrap();
    assert_eq!(report.conflicts, 1);
    assert_eq!(report.reconciled, 0);
    assert_eq!(report.bytes, 0);
    assert_eq!(chunks_read.load(Ordering::Relaxed), 3);

    let inventory = InventoryStore::new(directory.path()).load().unwrap();
    let target_id = target.target_id().unwrap();
    assert!(inventory.has_remote_conflict(&target_id, &part.relative_path));
    assert!(inventory
        .exact_remote_verification(&target_id, &part.relative_path, part.bytes, &part.sha256)
        .is_none());
}

#[tokio::test]
async fn zero_length_repeating_get_stream_fails_on_first_chunk_without_remote_verification() {
    let directory = TestDirectory::new("zero-progress-get");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/zero-progress.parquet";
    let part = publish(directory.path(), relative, b"12345");
    let chunks_read = Arc::new(AtomicUsize::new(0));
    let client = BoundedGetClient::repeating(part.bytes, b"", Arc::clone(&chunks_read));
    let target = target("");

    let report = tokio::time::timeout(
        Duration::from_secs(1),
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 390),
    )
    .await
    .expect("GET verification did not stop at the first zero-length chunk")
    .unwrap();
    assert_eq!(report.conflicts, 1);
    assert_eq!(report.reconciled, 0);
    assert_eq!(report.bytes, 0);
    assert_eq!(chunks_read.load(Ordering::Relaxed), 1);

    let inventory = InventoryStore::new(directory.path()).load().unwrap();
    let target_id = target.target_id().unwrap();
    let conflict = inventory
        .remote_conflict(&target_id, &part.relative_path)
        .unwrap();
    assert_eq!(conflict.observed_bytes, None);
    assert_eq!(conflict.observed_sha256, None);
    assert_eq!(conflict.reason, "remote GET made no byte progress");
    assert!(inventory
        .exact_remote_verification(&target_id, &part.relative_path, part.bytes, &part.sha256)
        .is_none());
}

#[tokio::test]
async fn pending_get_body_times_out_without_inventory_acknowledgement() {
    let directory = TestDirectory::new("pending-get");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/pending.parquet";
    let part = publish(directory.path(), relative, b"12345");
    let client = BoundedGetClient::pending(part.bytes, Duration::from_millis(10));
    let target = target("");

    let error = tokio::time::timeout(
        Duration::from_secs(1),
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 395),
    )
    .await
    .expect("application GET body verification timeout did not fire")
    .expect_err("a permanently pending GET body must remain unverified");
    assert_eq!(
        error.to_string(),
        "S3 GET body did not produce a conclusive result"
    );
    assert!(matches!(
        error,
        S3SyncError::Remote {
            operation: "GET body"
        }
    ));

    let inventory = InventoryStore::new(directory.path()).load().unwrap();
    let target_id = target.target_id().unwrap();
    assert!(!inventory.has_remote_conflict(&target_id, &part.relative_path));
    assert!(inventory
        .exact_remote_verification(&target_id, &part.relative_path, part.bytes, &part.sha256)
        .is_none());
    assert!(directory.path().join(relative).is_file());
}

#[tokio::test]
async fn proven_remote_mismatch_is_sticky_and_is_never_overwritten() {
    let directory = TestDirectory::new("mismatch");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/part.parquet";
    let part = publish(directory.path(), relative, b"local identity");
    let client = FakeClient::with_object(relative, b"different remote identity", true);
    let target = target("");

    let report =
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 400)
            .await
            .unwrap();
    assert_eq!(report.conflicts, 1);
    assert_eq!(report.uploaded, 0);
    assert_eq!(client.0.lock().unwrap().puts, 0);
    let inventory = InventoryStore::new(directory.path()).load().unwrap();
    assert!(inventory.has_remote_conflict(&target.target_id().unwrap(), &part.relative_path));

    let retry =
        sync_inventory_to_s3_with_client(directory.path(), &target, &limits(), &client, 500)
            .await
            .unwrap();
    assert_eq!(retry.selected, 0);
    assert_eq!(retry.conflicts, 1);
    assert_eq!(client.0.lock().unwrap().puts, 0);
}

#[tokio::test]
async fn precondition_and_lost_response_are_reconciled_without_a_second_put() {
    for (label, outcome) in [
        ("precondition", PutOutcome::PreconditionAfterCreate),
        ("lost-response", PutOutcome::LostResponseAfterCreate),
    ] {
        let directory = TestDirectory::new(label);
        let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/part.parquet";
        publish(directory.path(), relative, label.as_bytes());
        let client = FakeClient::new();
        client.0.lock().unwrap().put_outcome = outcome;
        let report = sync_inventory_to_s3_with_client(
            directory.path(),
            &target(""),
            &limits(),
            &client,
            600,
        )
        .await
        .unwrap();
        assert_eq!(report.reconciled, 1);
        assert_eq!(client.0.lock().unwrap().puts, 1);
    }
}

#[tokio::test]
async fn local_size_limit_and_symlinks_fail_before_any_remote_operation() {
    let directory = TestDirectory::new("local-guards");
    let relative = "venue=kraken/dataset=book/date=2026-08-05/hour=07/part.parquet";
    publish(directory.path(), relative, b"larger than configured");
    let client = FakeClient::new();
    let mut tiny = limits();
    tiny.max_object_bytes = 1;
    assert!(
        sync_inventory_to_s3_with_client(directory.path(), &target(""), &tiny, &client, 700,)
            .await
            .is_err()
    );
    assert_eq!(client.0.lock().unwrap().heads, 0);

    fs::remove_file(directory.path().join(relative)).unwrap();
    let outside = directory.path().join("outside");
    fs::write(&outside, b"larger than configured").unwrap();
    std::os::unix::fs::symlink(&outside, directory.path().join(relative)).unwrap();
    assert!(sync_inventory_to_s3_with_client(
        directory.path(),
        &target(""),
        &limits(),
        &client,
        800,
    )
    .await
    .is_err());
    assert_eq!(client.0.lock().unwrap().heads, 0);
}

#[test]
fn target_identity_is_sanitized_and_configuration_errors_are_redacted() {
    let canonical = target("archive/");
    let without_slash = target("archive");
    assert_eq!(
        canonical.target_id().unwrap(),
        without_slash.target_id().unwrap()
    );

    let mut hostile = target("");
    hostile.endpoint = "https://access:secret@objects.example.test?token=secret".to_owned();
    let error = hostile.target_id().unwrap_err().to_string();
    assert!(!error.contains("access"));
    assert!(!error.contains("secret"));
}
