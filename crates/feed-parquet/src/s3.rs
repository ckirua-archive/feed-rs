use crate::{
    InventoryError, InventoryEvent, InventoryState, InventoryStore, PartIdentity, RemoteIdentity,
};
use aws_config::{
    retry::RetryConfig, timeout::TimeoutConfig, BehaviorVersion, SdkConfig,
};
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::get_object::GetObjectError;
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::operation::put_object::PutObjectError;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::ChecksumMode;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use rustix::fs::{openat, Mode, OFlags, CWD};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use url::Url;

/// S3's documented hard limit for one non-multipart PUT.
pub const MAX_SINGLE_PUT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// An explicit S3-compatible immutable-copy destination.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct S3TargetConfig {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub path_style: bool,
}

impl S3TargetConfig {
    /// Stable destination identity. Credentials are deliberately not an input.
    pub fn target_id(&self) -> Result<String, S3SyncError> {
        Ok(validate_target(self)?.target_id)
    }
}

/// Per-run selection limits. Uploads are always single PUTs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct S3UploadConfig {
    pub max_object_bytes: u64,
    pub max_objects_per_run: usize,
    pub max_bytes_per_run: u64,
}

impl Default for S3UploadConfig {
    fn default() -> Self {
        Self {
            max_object_bytes: MAX_SINGLE_PUT_BYTES,
            max_objects_per_run: 128,
            max_bytes_per_run: MAX_SINGLE_PUT_BYTES,
        }
    }
}

/// Outcome of one deterministic inventory synchronization pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct S3SyncReport {
    pub target_id: String,
    pub selected: usize,
    pub uploaded: usize,
    pub reconciled: usize,
    pub already_verified: usize,
    pub conflicts: usize,
    /// Bytes newly verified and appended during this pass.
    pub bytes: u64,
}

#[derive(Debug, Error)]
pub enum S3SyncError {
    #[error("invalid S3 synchronization configuration: {0}")]
    InvalidConfig(String),
    #[error(transparent)]
    Inventory(#[from] InventoryError),
    #[error("archive file operation failed for {relative_path:?}: {source}")]
    LocalIo {
        relative_path: String,
        #[source]
        source: io::Error,
    },
    #[error("local archive identity check failed for {relative_path:?}: {reason}")]
    LocalIdentity {
        relative_path: String,
        reason: &'static str,
    },
    #[error("S3 {operation} did not produce a conclusive result")]
    Remote { operation: &'static str },
    #[error("an archive file worker failed")]
    Worker,
}

/// A redacted remote-operation classification used by deterministic clients.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum S3RemoteError {
    #[error("object is absent")]
    NotFound,
    #[error("conditional create lost a race")]
    PreconditionFailed,
    #[error("remote result is unknown")]
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct S3HeadObject {
    pub bytes: u64,
    pub checksum_sha256: Option<String>,
    pub version: Option<String>,
}

pub struct S3GetObject {
    pub body: ByteStream,
    pub version: Option<String>,
}

pub struct S3PutRequest {
    pub key: String,
    pub content_length: u64,
    pub checksum_sha256: String,
    pub metadata: BTreeMap<String, String>,
    body: ByteStream,
}

impl S3PutRequest {
    pub fn into_body(self) -> ByteStream {
        self.body
    }

    pub fn body(&mut self) -> &mut ByteStream {
        &mut self.body
    }
}

/// Minimal object operations required by the fail-closed protocol.
///
/// `put_if_absent` must implement `If-None-Match: *`; it must never overwrite.
#[allow(async_fn_in_trait)]
pub trait S3ObjectClient: Send + Sync {
    async fn head(&self, key: &str) -> Result<S3HeadObject, S3RemoteError>;
    async fn put_if_absent(&self, request: S3PutRequest) -> Result<(), S3RemoteError>;
    async fn get(&self, key: &str) -> Result<S3GetObject, S3RemoteError>;
    /// Application-level budget for consuming a fallback GET body.
    ///
    /// Production clients use the fixed S3 operation budget. Deterministic
    /// clients may override this hidden hook to avoid slow timeout tests.
    #[doc(hidden)]
    fn get_body_verification_timeout(&self) -> Duration {
        S3_OPERATION_TIMEOUT
    }
}

/// Synchronize eligible inventory parts using the standard AWS credential chain.
pub async fn sync_inventory_to_s3(
    archive_root: impl AsRef<Path>,
    target: &S3TargetConfig,
    upload: &S3UploadConfig,
) -> Result<S3SyncReport, S3SyncError> {
    let root = archive_root.as_ref().to_path_buf();
    let validated = validate_target(target)?;
    validate_upload(upload)?;
    let inventory = InventoryStore::new(&root);
    let state = inventory.load()?;
    let plan = build_plan(&state, &validated, upload)?;
    let mut report = plan.report.clone();
    if plan.parts.is_empty() {
        return Ok(report);
    }

    // All endpoint, key, and size validation above intentionally precedes AWS
    // configuration creation (which may consult the credential provider chain).
    let shared = aws_config::defaults(BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new(validated.region.clone()))
        .retry_config(fixed_retry_config())
        .timeout_config(fixed_timeout_config())
        .load()
        .await;
    let sdk_config = build_s3_config(&shared, &validated);
    let client = AwsS3Client {
        client: aws_sdk_s3::Client::from_conf(sdk_config),
        bucket: validated.bucket.clone(),
    };
    run_plan(
        &root,
        &inventory,
        &validated,
        plan.parts,
        &client,
        system_now_ms()?,
        &mut report,
    )
    .await?;
    Ok(report)
}

/// Deterministic entry point for protocol tests and non-network adapters.
#[doc(hidden)]
pub async fn sync_inventory_to_s3_with_client<C: S3ObjectClient>(
    archive_root: impl AsRef<Path>,
    target: &S3TargetConfig,
    upload: &S3UploadConfig,
    client: &C,
    now_ms: u64,
) -> Result<S3SyncReport, S3SyncError> {
    let root = archive_root.as_ref().to_path_buf();
    let validated = validate_target(target)?;
    validate_upload(upload)?;
    let inventory = InventoryStore::new(&root);
    let state = inventory.load()?;
    let plan = build_plan(&state, &validated, upload)?;
    let mut report = plan.report.clone();
    run_plan(
        &root,
        &inventory,
        &validated,
        plan.parts,
        client,
        now_ms,
        &mut report,
    )
    .await?;
    Ok(report)
}

#[derive(Clone)]
struct ValidatedTarget {
    endpoint: String,
    region: String,
    bucket: String,
    prefix: String,
    path_style: bool,
    target_id: String,
}

fn validate_target(target: &S3TargetConfig) -> Result<ValidatedTarget, S3SyncError> {
    let mut endpoint = Url::parse(&target.endpoint)
        .map_err(|_| invalid("endpoint must be an absolute HTTPS URL"))?;
    if endpoint.scheme() != "https"
        || endpoint.host_str().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !matches!(endpoint.path(), "" | "/")
    {
        return Err(invalid(
            "endpoint must be an absolute HTTPS origin without credentials, path, query, or fragment",
        ));
    }
    endpoint.set_path("");
    let endpoint = endpoint.to_string();
    validate_plain("region", &target.region, false)?;
    validate_plain("bucket", &target.bucket, false)?;
    if target.bucket.contains('/') || target.bucket.contains('\\') {
        return Err(invalid("bucket cannot contain a path separator"));
    }
    let prefix = canonical_prefix(&target.prefix)?;

    let mut hasher = Sha256::new();
    for value in [
        endpoint.as_bytes(),
        target.region.as_bytes(),
        if target.path_style { b"1" } else { b"0" },
        target.bucket.as_bytes(),
        prefix.as_bytes(),
    ] {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    let target_id = hex_sha256(&hasher.finalize());
    Ok(ValidatedTarget {
        endpoint,
        region: target.region.clone(),
        bucket: target.bucket.clone(),
        prefix,
        path_style: target.path_style,
        target_id,
    })
}

fn validate_upload(upload: &S3UploadConfig) -> Result<(), S3SyncError> {
    if upload.max_object_bytes == 0 || upload.max_object_bytes > MAX_SINGLE_PUT_BYTES {
        return Err(invalid("max_object_bytes must be in 1..=5 GiB"));
    }
    if upload.max_objects_per_run == 0 {
        return Err(invalid("max_objects_per_run must be nonzero"));
    }
    if upload.max_bytes_per_run == 0 {
        return Err(invalid("max_bytes_per_run must be nonzero"));
    }
    Ok(())
}

fn validate_plain(name: &str, value: &str, allow_empty: bool) -> Result<(), S3SyncError> {
    if (!allow_empty && value.is_empty())
        || value.chars().any(|ch| ch.is_control())
        || value.trim() != value
    {
        return Err(invalid(format!("{name} is empty or contains unsafe text")));
    }
    Ok(())
}

fn canonical_prefix(prefix: &str) -> Result<String, S3SyncError> {
    validate_plain("prefix", prefix, true)?;
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        return Ok(String::new());
    }
    if prefix.contains('\\')
        || prefix
            .split('/')
            .any(|component| component.is_empty() || matches!(component, "." | ".."))
    {
        return Err(invalid("prefix is not a canonical object-key prefix"));
    }
    Ok(prefix.to_owned())
}

fn invalid(message: impl Into<String>) -> S3SyncError {
    S3SyncError::InvalidConfig(message.into())
}

#[derive(Clone)]
struct PlannedPart {
    part: PartIdentity,
    key: String,
}

struct SyncPlan {
    parts: Vec<PlannedPart>,
    report: S3SyncReport,
}

fn build_plan(
    state: &InventoryState,
    target: &ValidatedTarget,
    upload: &S3UploadConfig,
) -> Result<SyncPlan, S3SyncError> {
    let completed: BTreeSet<&str> = state
        .completed_intervals
        .iter()
        .flat_map(|interval| interval.part_relative_paths.iter().map(String::as_str))
        .collect();
    let mut report = S3SyncReport {
        target_id: target.target_id.clone(),
        ..S3SyncReport::default()
    };
    let mut parts = Vec::new();
    let mut selected_bytes = 0_u64;

    for (relative_path, publication) in &state.local_parts {
        if !completed.contains(relative_path.as_str())
            || state.locally_deleted.contains_key(relative_path)
        {
            continue;
        }
        let part = &publication.part;
        let verified = state
            .remote_verifications
            .get(&target.target_id)
            .and_then(|target_parts| target_parts.get(relative_path));
        if verified.is_some_and(|remote| {
            remote.expected_bytes == part.bytes && remote.expected_sha256 == part.sha256
        }) {
            report.already_verified += 1;
            continue;
        }
        if state
            .remote_conflicts
            .get(&target.target_id)
            .is_some_and(|target_parts| target_parts.contains_key(relative_path))
        {
            report.conflicts += 1;
            continue;
        }
        validate_relative_path(relative_path)?;
        if part.bytes > upload.max_object_bytes {
            return Err(invalid(format!(
                "inventory part {relative_path:?} exceeds max_object_bytes"
            )));
        }
        let key = object_key(&target.prefix, relative_path)?;
        if parts.len() >= upload.max_objects_per_run {
            continue;
        }
        let Some(next_bytes) = selected_bytes.checked_add(part.bytes) else {
            return Err(invalid("selected byte count overflows u64"));
        };
        if next_bytes > upload.max_bytes_per_run {
            continue;
        }
        selected_bytes = next_bytes;
        parts.push(PlannedPart {
            part: part.clone(),
            key,
        });
    }
    report.selected = parts.len();
    Ok(SyncPlan { parts, report })
}

fn validate_relative_path(relative_path: &str) -> Result<(), S3SyncError> {
    if relative_path.is_empty()
        || relative_path.len() > 1024
        || relative_path.starts_with('/')
        || relative_path.ends_with('/')
        || relative_path.contains('\\')
        || relative_path.chars().any(|ch| ch.is_control())
        || relative_path
            .split('/')
            .any(|component| component.is_empty() || matches!(component, "." | ".."))
    {
        return Err(invalid(format!(
            "inventory path {relative_path:?} is not canonical and relative"
        )));
    }
    Ok(())
}

fn object_key(prefix: &str, relative_path: &str) -> Result<String, S3SyncError> {
    let key = if prefix.is_empty() {
        relative_path.to_owned()
    } else {
        format!("{prefix}/{relative_path}")
    };
    if key.len() > 1024 {
        return Err(invalid("object key exceeds 1024 UTF-8 bytes"));
    }
    Ok(key)
}

async fn run_plan<C: S3ObjectClient>(
    root: &Path,
    inventory: &InventoryStore,
    target: &ValidatedTarget,
    parts: Vec<PlannedPart>,
    client: &C,
    now_ms: u64,
    report: &mut S3SyncReport,
) -> Result<(), S3SyncError> {
    for planned in parts {
        let part = planned.part.clone();
        let root = root.to_path_buf();
        let prepared = tokio::task::spawn_blocking(move || prepare_local(&root, &part))
            .await
            .map_err(|_| S3SyncError::Worker)??;

        let head = client.head(&planned.key).await;
        let (verified, uploaded) = match head {
            Ok(head) => (
                verify_head_or_get(client, &planned.key, &prepared.part, head).await?,
                false,
            ),
            Err(S3RemoteError::NotFound) => {
                let request = prepared.put_request(planned.key.clone()).await?;
                let put_result = client.put_if_absent(request).await;
                match put_result {
                    Ok(())
                    | Err(S3RemoteError::PreconditionFailed)
                    | Err(S3RemoteError::Unknown) => match client.head(&planned.key).await {
                        Ok(head) => (
                            verify_head_or_get(client, &planned.key, &prepared.part, head).await?,
                            matches!(put_result, Ok(())),
                        ),
                        Err(_) => {
                            return Err(S3SyncError::Remote {
                                operation: "create reconciliation",
                            })
                        }
                    },
                    Err(S3RemoteError::NotFound) => {
                        return Err(S3SyncError::Remote {
                            operation: "conditional create",
                        });
                    }
                }
            }
            Err(_) => return Err(S3SyncError::Remote { operation: "HEAD" }),
        };

        match verified {
            Verification::Mismatch {
                observed_bytes,
                observed_sha256,
                reason,
            } => {
                inventory.append(&InventoryEvent::RemoteConflict {
                    target_id: target.target_id.clone(),
                    relative_path: prepared.part.relative_path.clone(),
                    expected_sha256: prepared.part.sha256.clone(),
                    observed_bytes,
                    observed_sha256,
                    reason: reason.to_owned(),
                    observed_at_ms: now_ms,
                })?;
                report.conflicts += 1;
            }
            Verification::Exact {
                method,
                evidence,
                version,
            } => {
                let prepared = tokio::task::spawn_blocking(move || prepared.recheck())
                    .await
                    .map_err(|_| S3SyncError::Worker)??;
                inventory.append(&InventoryEvent::RemoteVerified {
                    remote: RemoteIdentity {
                        target_id: target.target_id.clone(),
                        relative_path: prepared.part.relative_path.clone(),
                        expected_bytes: prepared.part.bytes,
                        expected_sha256: prepared.part.sha256.clone(),
                        backend: "s3".to_owned(),
                        container: target.bucket.clone(),
                        object: planned.key,
                        version,
                        verification_method: method.to_owned(),
                        verification_evidence: evidence,
                        verified_at_ms: now_ms,
                    },
                })?;
                report.bytes = report
                    .bytes
                    .checked_add(prepared.part.bytes)
                    .ok_or_else(|| invalid("verified byte count overflows u64"))?;
                if uploaded {
                    report.uploaded += 1;
                } else {
                    report.reconciled += 1;
                }
            }
        }
    }
    Ok(())
}

enum Verification {
    Exact {
        method: &'static str,
        evidence: String,
        version: Option<String>,
    },
    Mismatch {
        observed_bytes: Option<u64>,
        observed_sha256: Option<String>,
        reason: &'static str,
    },
}

async fn verify_head_or_get<C: S3ObjectClient>(
    client: &C,
    key: &str,
    part: &PartIdentity,
    head: S3HeadObject,
) -> Result<Verification, S3SyncError> {
    if head.bytes != part.bytes {
        return Ok(Verification::Mismatch {
            observed_bytes: Some(head.bytes),
            observed_sha256: decode_sha256(head.checksum_sha256.as_deref()),
            reason: "remote byte count differs from inventory",
        });
    }
    if let Some(observed) = decode_sha256(head.checksum_sha256.as_deref()) {
        if observed != part.sha256 {
            return Ok(Verification::Mismatch {
                observed_bytes: Some(head.bytes),
                observed_sha256: Some(observed),
                reason: "remote SHA-256 differs from inventory",
            });
        }
        return Ok(Verification::Exact {
            method: "server-checksum-sha256",
            evidence: format!("sha256:{observed}"),
            version: head.version,
        });
    }

    let object = client.get(key).await.map_err(|_| S3SyncError::Remote {
        operation: "GET verification",
    })?;
    tokio::time::timeout(
        client.get_body_verification_timeout(),
        verify_get_body(object, part, head.version),
    )
    .await
    .map_err(|_| S3SyncError::Remote {
        operation: "GET body",
    })?
}

async fn verify_get_body(
    object: S3GetObject,
    part: &PartIdentity,
    head_version: Option<String>,
) -> Result<Verification, S3SyncError> {
    let mut body = object.body;
    let mut hasher = Sha256::new();
    let mut bytes = 0_u64;
    while let Some(chunk) = body.try_next().await.map_err(|_| S3SyncError::Remote {
        operation: "GET body",
    })? {
        if chunk.is_empty() {
            return Ok(Verification::Mismatch {
                observed_bytes: None,
                observed_sha256: None,
                reason: "remote GET made no byte progress",
            });
        }
        let chunk_bytes = u64::try_from(chunk.len()).map_err(|_| S3SyncError::Remote {
            operation: "GET byte count",
        })?;
        let remaining = part
            .bytes
            .checked_sub(bytes)
            .ok_or_else(|| S3SyncError::Remote {
                operation: "GET byte count",
            })?;
        if chunk_bytes > remaining {
            return Ok(Verification::Mismatch {
                observed_bytes: None,
                observed_sha256: None,
                reason: "remote GET exceeded inventory byte count",
            });
        }
        bytes = bytes
            .checked_add(chunk_bytes)
            .ok_or_else(|| S3SyncError::Remote {
                operation: "GET byte count",
            })?;
        hasher.update(&chunk);
    }
    let sha256 = hex_sha256(&hasher.finalize());
    if bytes != part.bytes {
        return Ok(Verification::Mismatch {
            observed_bytes: Some(bytes),
            observed_sha256: Some(sha256),
            reason: "remote byte count differs from inventory",
        });
    }
    if sha256 != part.sha256 {
        return Ok(Verification::Mismatch {
            observed_bytes: Some(bytes),
            observed_sha256: Some(sha256),
            reason: "remote SHA-256 differs from inventory",
        });
    }
    Ok(Verification::Exact {
        method: "full-get-sha256",
        evidence: format!("sha256:{sha256}"),
        version: object.version.or(head_version),
    })
}

fn decode_sha256(value: Option<&str>) -> Option<String> {
    let value = value?;
    if value.contains('-') {
        return None;
    }
    let decoded = BASE64.decode(value).ok()?;
    (decoded.len() == 32).then(|| hex_sha256(&decoded))
}

struct PreparedLocal {
    part: PartIdentity,
    file: File,
    snapshot: FileSnapshot,
}

impl PreparedLocal {
    async fn put_request(&self, key: String) -> Result<S3PutRequest, S3SyncError> {
        let file = self
            .file
            .try_clone()
            .map_err(|source| S3SyncError::LocalIo {
                relative_path: self.part.relative_path.clone(),
                source,
            })?;
        let body = ByteStream::read_from()
            .file(tokio::fs::File::from_std(file))
            .buffer_size(64 * 1024)
            .build()
            .await
            .map_err(|_| S3SyncError::LocalIdentity {
                relative_path: self.part.relative_path.clone(),
                reason: "could not stream the validated file descriptor",
            })?;
        let digest = decode_hex_sha256(&self.part.sha256)
            .ok_or_else(|| invalid("inventory SHA-256 is not canonical"))?;
        let checksum_sha256 = BASE64.encode(digest);
        let metadata = BTreeMap::from([
            ("sha256".to_owned(), self.part.sha256.clone()),
            ("bytes".to_owned(), self.part.bytes.to_string()),
        ]);
        Ok(S3PutRequest {
            key,
            content_length: self.part.bytes,
            checksum_sha256,
            metadata,
            body,
        })
    }

    fn recheck(mut self) -> Result<Self, S3SyncError> {
        let before = FileSnapshot::read(&self.file, &self.part.relative_path)?;
        if before != self.snapshot {
            return Err(S3SyncError::LocalIdentity {
                relative_path: self.part.relative_path.clone(),
                reason: "file changed during remote synchronization",
            });
        }
        self.file
            .seek(SeekFrom::Start(0))
            .map_err(|source| S3SyncError::LocalIo {
                relative_path: self.part.relative_path.clone(),
                source,
            })?;
        let (bytes, sha256) = hash_reader(&mut self.file, &self.part.relative_path)?;
        let after = FileSnapshot::read(&self.file, &self.part.relative_path)?;
        if before != after || bytes != self.part.bytes || sha256 != self.part.sha256 {
            return Err(S3SyncError::LocalIdentity {
                relative_path: self.part.relative_path.clone(),
                reason: "file changed during remote synchronization",
            });
        }
        Ok(self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileSnapshot {
    dev: u64,
    ino: u64,
    mode: u32,
    size: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

impl FileSnapshot {
    fn read(file: &File, relative_path: &str) -> Result<Self, S3SyncError> {
        let metadata = file.metadata().map_err(|source| S3SyncError::LocalIo {
            relative_path: relative_path.to_owned(),
            source,
        })?;
        if !metadata.file_type().is_file() {
            return Err(S3SyncError::LocalIdentity {
                relative_path: relative_path.to_owned(),
                reason: "inventory path is not a regular file",
            });
        }
        Ok(Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            mode: metadata.mode(),
            size: metadata.size(),
            mtime: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec(),
            ctime: metadata.ctime(),
            ctime_nsec: metadata.ctime_nsec(),
        })
    }
}

fn prepare_local(root: &Path, part: &PartIdentity) -> Result<PreparedLocal, S3SyncError> {
    let mut file = open_beneath(root, &part.relative_path)?;
    let before = FileSnapshot::read(&file, &part.relative_path)?;
    if before.size != part.bytes {
        return Err(S3SyncError::LocalIdentity {
            relative_path: part.relative_path.clone(),
            reason: "file byte count differs from inventory",
        });
    }
    let (bytes, sha256) = hash_reader(&mut file, &part.relative_path)?;
    let after = FileSnapshot::read(&file, &part.relative_path)?;
    if before != after {
        return Err(S3SyncError::LocalIdentity {
            relative_path: part.relative_path.clone(),
            reason: "file changed while validating local identity",
        });
    }
    if bytes != part.bytes || sha256 != part.sha256 {
        return Err(S3SyncError::LocalIdentity {
            relative_path: part.relative_path.clone(),
            reason: "file SHA-256 differs from inventory",
        });
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|source| S3SyncError::LocalIo {
            relative_path: part.relative_path.clone(),
            source,
        })?;
    Ok(PreparedLocal {
        part: part.clone(),
        file,
        snapshot: before,
    })
}

fn open_beneath(root: &Path, relative_path: &str) -> Result<File, S3SyncError> {
    validate_relative_path(relative_path)?;
    let mut directory = openat(
        CWD,
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|error| local_open_error(relative_path, error.into()))?;
    let mut components = relative_path.split('/').peekable();
    while let Some(component) = components.next() {
        if components.peek().is_some() {
            directory = openat(
                &directory,
                component,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|error| local_open_error(relative_path, error.into()))?;
        } else {
            let descriptor = openat(
                &directory,
                component,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|error| local_open_error(relative_path, error.into()))?;
            return Ok(File::from(descriptor));
        }
    }
    Err(invalid("inventory path does not name a file"))
}

fn local_open_error(relative_path: &str, source: io::Error) -> S3SyncError {
    S3SyncError::LocalIo {
        relative_path: relative_path.to_owned(),
        source,
    }
}

fn hash_reader(file: &mut File, relative_path: &str) -> Result<(u64, String), S3SyncError> {
    let mut hasher = Sha256::new();
    let mut bytes = 0_u64;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|source| S3SyncError::LocalIo {
                relative_path: relative_path.to_owned(),
                source,
            })?;
        if count == 0 {
            break;
        }
        bytes = bytes
            .checked_add(count as u64)
            .ok_or_else(|| S3SyncError::LocalIdentity {
                relative_path: relative_path.to_owned(),
                reason: "file byte count overflows u64",
            })?;
        hasher.update(&buffer[..count]);
    }
    Ok((bytes, hex_sha256(&hasher.finalize())))
}

fn decode_hex_sha256(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut output = [0_u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        let high = hex_nibble(pair[0])?;
        let low = hex_nibble(pair[1])?;
        output[index] = (high << 4) | low;
    }
    Some(output)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

fn hex_sha256(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

fn system_now_ms() -> Result<u64, S3SyncError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid("system clock is before Unix epoch"))?;
    u64::try_from(duration.as_millis())
        .map_err(|_| invalid("system time does not fit u64 milliseconds"))
}

const S3_MAX_ATTEMPTS: u32 = 3;
const S3_OPERATION_TIMEOUT: Duration = Duration::from_secs(15 * 60);

fn fixed_retry_config() -> RetryConfig {
    RetryConfig::standard().with_max_attempts(S3_MAX_ATTEMPTS)
}

fn fixed_timeout_config() -> TimeoutConfig {
    TimeoutConfig::builder()
        .operation_timeout(S3_OPERATION_TIMEOUT)
        .build()
}

fn build_s3_config(shared: &SdkConfig, target: &ValidatedTarget) -> aws_sdk_s3::Config {
    aws_sdk_s3::config::Builder::from(shared)
        .endpoint_url(target.endpoint.clone())
        .region(aws_sdk_s3::config::Region::new(target.region.clone()))
        .force_path_style(target.path_style)
        .retry_config(fixed_retry_config())
        .timeout_config(fixed_timeout_config())
        .build()
}

struct AwsS3Client {
    client: aws_sdk_s3::Client,
    bucket: String,
}

impl S3ObjectClient for AwsS3Client {
    async fn head(&self, key: &str) -> Result<S3HeadObject, S3RemoteError> {
        let output = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await
            .map_err(classify_head_error)?;
        let bytes = output
            .content_length()
            .and_then(|value| u64::try_from(value).ok())
            .ok_or(S3RemoteError::Unknown)?;
        Ok(S3HeadObject {
            bytes,
            checksum_sha256: output.checksum_sha256().map(ToOwned::to_owned),
            version: output.version_id().map(ToOwned::to_owned),
        })
    }

    async fn put_if_absent(&self, request: S3PutRequest) -> Result<(), S3RemoteError> {
        let content_length =
            i64::try_from(request.content_length).map_err(|_| S3RemoteError::Unknown)?;
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(request.key)
            .body(request.body)
            .content_length(content_length)
            .checksum_sha256(request.checksum_sha256)
            .set_metadata(Some(request.metadata.into_iter().collect()))
            .if_none_match("*")
            .send()
            .await
            .map_err(classify_put_error)?;
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<S3GetObject, S3RemoteError> {
        let output = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await
            .map_err(classify_get_error)?;
        let version = output.version_id().map(ToOwned::to_owned);
        Ok(S3GetObject {
            body: output.body,
            version,
        })
    }
}

fn classify_head_error(error: SdkError<HeadObjectError>) -> S3RemoteError {
    match error {
        SdkError::ServiceError(context) if context.raw().status().as_u16() == 404 => {
            S3RemoteError::NotFound
        }
        _ => S3RemoteError::Unknown,
    }
}

fn classify_put_error(error: SdkError<PutObjectError>) -> S3RemoteError {
    match error {
        SdkError::ServiceError(context) if matches!(context.raw().status().as_u16(), 409 | 412) => {
            S3RemoteError::PreconditionFailed
        }
        _ => S3RemoteError::Unknown,
    }
}

fn classify_get_error(error: SdkError<GetObjectError>) -> S3RemoteError {
    match error {
        SdkError::ServiceError(context) if context.raw().status().as_u16() == 404 => {
            S3RemoteError::NotFound
        }
        _ => S3RemoteError::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_builder_overrides_shared_retry_attempts_and_operation_timeout() {
        let shared = SdkConfig::builder()
            .retry_config(RetryConfig::standard().with_max_attempts(99))
            .timeout_config(
                TimeoutConfig::builder()
                    .operation_timeout(Duration::from_secs(1))
                    .build(),
            )
            .build();
        let target = validate_target(&S3TargetConfig {
            endpoint: "https://objects.example.test".to_owned(),
            region: "test-1".to_owned(),
            bucket: "archive".to_owned(),
            prefix: String::new(),
            path_style: true,
        })
        .unwrap();
        let config = build_s3_config(&shared, &target);

        assert_eq!(fixed_retry_config().max_attempts(), S3_MAX_ATTEMPTS);
        assert_eq!(
            config.retry_config().unwrap().max_attempts(),
            S3_MAX_ATTEMPTS
        );
        assert_eq!(
            fixed_timeout_config().operation_timeout(),
            Some(S3_OPERATION_TIMEOUT)
        );
        assert_eq!(
            config.timeout_config().unwrap().operation_timeout(),
            Some(S3_OPERATION_TIMEOUT)
        );
    }
}
