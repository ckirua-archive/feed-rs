#![allow(clippy::module_name_repetitions)]

//! Non-blocking persistence fanout for normalized feed events.
//!
//! Websocket callbacks use [`FanoutSink::try_submit`] and therefore never wait
//! for disk or HTTP I/O. A full queue is reported to the caller instead of
//! silently dropping an event; callers that must preserve every event can use
//! [`FanoutSink::submit`].

use crate::clickhouse::{
    encode_checkpoint_json_each_row, encode_dead_letter_json_each_row, encode_table_json_each_rows,
    projection_checkpoint, ClickHouseConfig, ClickHouseError, JOURNAL_CHECKPOINTS_TABLE,
    JOURNAL_DEAD_LETTERS_TABLE,
};
use binance_types::journal::{FrameReadError, FrameReader, JournalError, JournalRecord};
use binance_types::FeedEvent;
use std::ffi::OsString;
use std::future::Future;
use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;

const MAX_CLICKHOUSE_RESPONSE_BYTES: usize = 16 * 1024;

/// HTTP transport for ClickHouse's JSONEachRow endpoint.
///
/// The client is configured with a total request timeout and sends every
/// batch using HTTP Basic authentication. Response bodies are consumed with a
/// hard bound so an unexpected server response cannot consume unbounded memory.
#[derive(Clone)]
pub struct ReqwestClickHouseTransport {
    client: reqwest::Client,
    user: String,
    password: String,
    timeout: Duration,
}

impl ReqwestClickHouseTransport {
    pub fn new(
        user: impl Into<String>,
        password: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            client,
            user: user.into(),
            password: password.into(),
            timeout,
        })
    }
}

impl JsonEachRowTransport for ReqwestClickHouseTransport {
    fn send_batch(&self, endpoint: String, body: String) -> TransportFuture {
        let client = self.client.clone();
        let user = self.user.clone();
        let password = self.password.clone();
        let timeout = self.timeout;
        Box::pin(async move {
            let response = client
                .post(endpoint)
                .basic_auth(user, Some(password))
                .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
                .body(body)
                .send()
                .await
                .map_err(|error| {
                    if error.is_timeout() {
                        format!("ClickHouse request timed out after {timeout:?}")
                    } else {
                        format!("ClickHouse HTTP request failed: {error}")
                    }
                })?;
            let status = response.status();
            let response_body = match read_bounded_response(response).await {
                Ok(body) => body,
                Err(error) if !status.is_success() => {
                    return Err(format!("ClickHouse HTTP {status}: {error}"));
                }
                Err(error) => return Err(error),
            };
            if !status.is_success() {
                return Err(format!("ClickHouse HTTP {status}: {response_body}"));
            }
            Ok(())
        })
    }
}

async fn read_bounded_response(mut response: reqwest::Response) -> Result<String, String> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| format!("failed reading ClickHouse response body: {error}"))?
    {
        if body.len().saturating_add(chunk.len()) > MAX_CLICKHOUSE_RESPONSE_BYTES {
            return Err(format!(
                "ClickHouse response body exceeds {MAX_CLICKHOUSE_RESPONSE_BYTES} bytes"
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&body).into_owned())
}

/// Boxed asynchronous ClickHouse transport, deliberately independent of an
/// HTTP client so offline tests can deterministically fail or retry requests.
pub type TransportFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;

/// Transport used by [`FanoutSink`] for JSONEachRow batches.
pub trait JsonEachRowTransport: Send + Sync + 'static {
    fn send_batch(&self, endpoint: String, body: String) -> TransportFuture;
}
struct DisabledTransport;
impl JsonEachRowTransport for DisabledTransport {
    fn send_batch(&self, _endpoint: String, _body: String) -> TransportFuture {
        Box::pin(async { Ok(()) })
    }
}

/// Persistence worker settings. ClickHouse remains disabled unless both a
/// configuration and a transport are supplied to [`FanoutSink::start`].
#[derive(Clone, Debug)]
pub struct PersistenceConfig {
    pub journal_path: PathBuf,
    pub queue_capacity: usize,
    pub batch_size: usize,
    pub clickhouse: Option<ClickHouseConfig>,
    pub clickhouse_retries: usize,
}

impl PersistenceConfig {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            journal_path: path.into(),
            queue_capacity: 1024,
            batch_size: 128,
            clickhouse: None,
            clickhouse_retries: 2,
        }
    }

    pub fn with_queue_capacity(mut self, capacity: usize) -> Self {
        self.queue_capacity = capacity.max(1);
        self
    }

    pub fn with_batch_size(mut self, size: usize) -> Self {
        self.batch_size = size.max(1);
        self
    }

    pub fn with_clickhouse(mut self, config: ClickHouseConfig) -> Self {
        self.clickhouse = Some(config);
        self
    }

    pub fn with_clickhouse_retries(mut self, retries: usize) -> Self {
        self.clickhouse_retries = retries;
        self
    }
}

#[derive(Debug, Error)]
pub enum PersistenceError {
    #[error("journal persistence failed: {0}")]
    Journal(#[from] JournalError),
    #[error("journal replay read failed: {0}")]
    JournalRead(#[from] FrameReadError),
    #[error("ClickHouse projection failed: {0}")]
    ClickHouse(#[from] ClickHouseError),
    #[error("ClickHouse transport failed: {0}")]
    Transport(String),
    #[error("persistence queue is full")]
    QueueFull,
    #[error("persistence worker is closed")]
    Closed,
    #[error("persistence worker failed: {0}")]
    Worker(String),
    #[error("persistence path is empty")]
    InvalidPath,
}

enum Command {
    Record(JournalRecord),
    Flush(oneshot::Sender<Result<(), PersistenceError>>),
    Shutdown(oneshot::Sender<Result<(), PersistenceError>>),
}

#[derive(Default)]
struct PersistenceCounters {
    queue_len: AtomicU64,
    queue_capacity: AtomicU64,
    accepted: AtomicU64,
    backpressure: AtomicU64,
    errors: AtomicU64,
    journal_batches: AtomicU64,
    journal_writes: AtomicU64,
    clickhouse_batch_rows: AtomicU64,
    clickhouse_batch_bytes: AtomicU64,
    clickhouse_batch_latency_ms: AtomicU64,
    clickhouse_retries: AtomicU64,
    clickhouse_backlog_bytes: AtomicU64,
    receive_to_publish_latency_ms: AtomicU64,
    max_receive_to_publish_latency_ms: AtomicU64,
    authoritative_open: AtomicBool,
}

/// Cloneable, allocation-free metrics handle shared by the persistence worker,
/// ingestion callbacks, and health endpoint.
#[derive(Clone, Default)]
pub struct PersistenceMetrics {
    counters: Arc<PersistenceCounters>,
}

/// Point-in-time persistence metrics.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PersistenceSnapshot {
    pub queue_len: u64,
    pub queue_capacity: u64,
    pub accepted: u64,
    pub backpressure: u64,
    pub errors: u64,
    pub journal_batches: u64,
    pub journal_writes: u64,
    pub clickhouse_batch_rows: u64,
    pub clickhouse_batch_bytes: u64,
    pub clickhouse_batch_latency_ms: u64,
    pub clickhouse_retries: u64,
    pub clickhouse_backlog_bytes: u64,
    pub receive_to_publish_latency_ms: u64,
    pub max_receive_to_publish_latency_ms: u64,
    pub authoritative_open: bool,
}

impl PersistenceMetrics {
    fn new(queue_capacity: usize) -> Self {
        let metrics = Self::default();
        metrics
            .counters
            .queue_capacity
            .store(queue_capacity as u64, Ordering::Relaxed);
        metrics
            .counters
            .authoritative_open
            .store(true, Ordering::Release);
        metrics
    }

    pub fn snapshot(&self) -> PersistenceSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        PersistenceSnapshot {
            queue_len: load(&self.counters.queue_len),
            queue_capacity: load(&self.counters.queue_capacity),
            accepted: load(&self.counters.accepted),
            backpressure: load(&self.counters.backpressure),
            errors: load(&self.counters.errors),
            journal_batches: load(&self.counters.journal_batches),
            journal_writes: load(&self.counters.journal_writes),
            clickhouse_batch_rows: load(&self.counters.clickhouse_batch_rows),
            clickhouse_batch_bytes: load(&self.counters.clickhouse_batch_bytes),
            clickhouse_batch_latency_ms: load(&self.counters.clickhouse_batch_latency_ms),
            clickhouse_retries: load(&self.counters.clickhouse_retries),
            clickhouse_backlog_bytes: load(&self.counters.clickhouse_backlog_bytes),
            receive_to_publish_latency_ms: load(&self.counters.receive_to_publish_latency_ms),
            max_receive_to_publish_latency_ms: load(
                &self.counters.max_receive_to_publish_latency_ms,
            ),
            authoritative_open: self.counters.authoritative_open.load(Ordering::Acquire),
        }
    }

    pub fn record_receive_to_publish_latency_ms(&self, latency_ms: u64) {
        self.counters
            .receive_to_publish_latency_ms
            .store(latency_ms, Ordering::Relaxed);
        atomic_max(&self.counters.max_receive_to_publish_latency_ms, latency_ms);
    }

    pub fn render_prometheus(&self) -> String {
        self.snapshot().render_prometheus()
    }
}

impl PersistenceSnapshot {
    pub fn ready(&self, ready_percent: u8) -> bool {
        self.authoritative_open
            && self.queue_capacity > 0
            && u128::from(self.queue_len) * 100
                < u128::from(self.queue_capacity) * u128::from(ready_percent)
    }

    pub fn render_prometheus(&self) -> String {
        use std::fmt::Write;
        let mut output = String::with_capacity(2048);
        let metrics = [
            ("journal_queue_len", self.queue_len, "gauge"),
            ("journal_queue_capacity", self.queue_capacity, "gauge"),
            ("persistence_accepted_total", self.accepted, "counter"),
            (
                "persistence_backpressure_total",
                self.backpressure,
                "counter",
            ),
            ("persistence_errors_total", self.errors, "counter"),
            ("journal_batches_total", self.journal_batches, "counter"),
            ("journal_writes_total", self.journal_writes, "counter"),
            ("clickhouse_batch_rows", self.clickhouse_batch_rows, "gauge"),
            (
                "clickhouse_batch_bytes",
                self.clickhouse_batch_bytes,
                "gauge",
            ),
            (
                "clickhouse_batch_latency_ms",
                self.clickhouse_batch_latency_ms,
                "gauge",
            ),
            (
                "clickhouse_retries_total",
                self.clickhouse_retries,
                "counter",
            ),
            (
                "clickhouse_backlog_bytes",
                self.clickhouse_backlog_bytes,
                "gauge",
            ),
            (
                "receive_to_publish_latency_ms",
                self.receive_to_publish_latency_ms,
                "gauge",
            ),
            (
                "max_receive_to_publish_latency_ms",
                self.max_receive_to_publish_latency_ms,
                "gauge",
            ),
            (
                "persistence_authoritative_open",
                u64::from(self.authoritative_open),
                "gauge",
            ),
        ];
        for (name, value, kind) in metrics {
            let _ = writeln!(output, "# TYPE binance_feed_{name} {kind}");
            let _ = writeln!(output, "binance_feed_{name} {value}");
        }
        output
    }
}

fn atomic_max(counter: &AtomicU64, value: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    while current < value {
        match counter.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => current = observed,
        }
    }
}

/// A bounded, asynchronous fanout sink for journal and optional ClickHouse
/// persistence. Cloning the sink is cheap and preserves one global sequence.
#[derive(Clone)]
pub struct FanoutSink {
    tx: mpsc::Sender<Command>,
    next_sequence: Arc<AtomicU64>,
    worker: Arc<Mutex<Option<JoinHandle<Result<(), PersistenceError>>>>>,
    metrics: PersistenceMetrics,
}

impl FanoutSink {
    /// Start a worker with its sequence continuing after the highest sequence
    /// already present in the journal. Existing records are replayed to
    /// ClickHouse in bounded batches when both ClickHouse settings and a
    /// transport are supplied.
    /// Journals written before monotonic allocation was introduced can retain
    /// reset or duplicate historical sequences; only newer records are
    /// globally unique for ClickHouse event identity.
    pub fn start<T>(
        config: PersistenceConfig,
        transport: Option<Arc<T>>,
    ) -> Result<Self, PersistenceError>
    where
        T: JsonEachRowTransport,
    {
        if config.journal_path.as_os_str().is_empty() {
            return Err(PersistenceError::InvalidPath);
        }
        let next_sequence = binance_types::journal::next_sequence_from_path(&config.journal_path)
            .map_err(PersistenceError::JournalRead)?;
        let queue_capacity = config.queue_capacity.max(1);
        let (tx, rx) = mpsc::channel(queue_capacity);
        let metrics = PersistenceMetrics::new(queue_capacity);
        let clickhouse = config.clickhouse.map(|cfg| {
            let transport = transport
                .as_ref()
                .map(|value| Arc::clone(value) as Arc<dyn JsonEachRowTransport>);
            (cfg, transport, config.clickhouse_retries)
        });
        let worker_metrics = metrics.clone();
        let worker = tokio::spawn(async move {
            let result = run_worker(
                rx,
                config.journal_path,
                config.batch_size.max(1),
                clickhouse,
                worker_metrics.clone(),
            )
            .await;
            if result.is_err() {
                worker_metrics
                    .counters
                    .errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            worker_metrics
                .counters
                .authoritative_open
                .store(false, Ordering::Release);
            result
        });
        Ok(Self {
            tx,
            next_sequence: Arc::new(AtomicU64::new(next_sequence)),
            worker: Arc::new(Mutex::new(Some(worker))),
            metrics,
        })
    }
    /// Start journal persistence with ClickHouse disabled.
    pub fn start_journal(config: PersistenceConfig) -> Result<Self, PersistenceError> {
        Self::start(config, None::<Arc<DisabledTransport>>)
    }

    /// Return the metrics handle shared with this sink.
    pub fn metrics(&self) -> PersistenceMetrics {
        self.metrics.clone()
    }

    pub fn snapshot(&self) -> PersistenceSnapshot {
        self.metrics.snapshot()
    }

    pub fn record_receive_to_publish_latency_ms(&self, latency_ms: u64) {
        self.metrics
            .record_receive_to_publish_latency_ms(latency_ms);
    }

    pub fn is_open(&self) -> bool {
        self.metrics
            .counters
            .authoritative_open
            .load(Ordering::Acquire)
            && !self.tx.is_closed()
    }

    /// Submit an already sequenced record without waiting for the worker.
    pub fn try_submit_record(&self, record: JournalRecord) -> Result<(), PersistenceError> {
        match self.tx.try_reserve() {
            Ok(permit) => {
                self.record_accepted();
                permit.send(Command::Record(record));
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics
                    .counters
                    .backpressure
                    .fetch_add(1, Ordering::Relaxed);
                Err(PersistenceError::QueueFull)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics.counters.errors.fetch_add(1, Ordering::Relaxed);
                Err(PersistenceError::Closed)
            }
        }
    }

    /// Submit an event without waiting for disk or HTTP. Queue saturation is
    /// explicit, allowing the caller to apply its own lossless backpressure.
    pub fn try_submit(&self, event: FeedEvent) -> Result<u64, PersistenceError> {
        let sequence = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        self.try_submit_record(JournalRecord::new(sequence, event))?;
        Ok(sequence)
    }

    /// Lossless asynchronous submission. This waits only for queue capacity,
    /// never for disk or ClickHouse transport completion.
    pub async fn submit_record(&self, record: JournalRecord) -> Result<(), PersistenceError> {
        let permit = match self.tx.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics
                    .counters
                    .backpressure
                    .fetch_add(1, Ordering::Relaxed);
                self.tx.reserve().await.map_err(|_| {
                    self.metrics.counters.errors.fetch_add(1, Ordering::Relaxed);
                    PersistenceError::Closed
                })?
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics.counters.errors.fetch_add(1, Ordering::Relaxed);
                return Err(PersistenceError::Closed);
            }
        };
        self.record_accepted();
        permit.send(Command::Record(record));
        Ok(())
    }

    pub async fn submit(&self, event: FeedEvent) -> Result<u64, PersistenceError> {
        let sequence = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        self.submit_record(JournalRecord::new(sequence, event))
            .await?;
        Ok(sequence)
    }

    fn record_accepted(&self) {
        self.metrics
            .counters
            .queue_len
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .counters
            .accepted
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Wait until all records submitted before this call are durable and, when
    /// enabled, accepted by ClickHouse. A transport failure is returned here.
    pub async fn flush(&self) -> Result<(), PersistenceError> {
        let (reply, response) = oneshot::channel();
        self.tx
            .send(Command::Flush(reply))
            .await
            .map_err(|_| PersistenceError::Closed)?;
        response.await.map_err(|_| PersistenceError::Closed)?
    }

    /// Flush and stop the worker. Calling this more than once is harmless.
    pub async fn shutdown(&self) -> Result<(), PersistenceError> {
        let (reply, response) = oneshot::channel();
        if self.tx.send(Command::Shutdown(reply)).await.is_err() {
            if let Some(worker) = self.worker.lock().await.take() {
                return match worker.await {
                    Ok(result) => result,
                    Err(error) => Err(PersistenceError::Worker(error.to_string())),
                };
            }
            return Ok(());
        }
        let result = response.await.map_err(|_| PersistenceError::Closed)?;
        if let Some(worker) = self.worker.lock().await.take() {
            match worker.await {
                Ok(worker_result) => worker_result.and(result),
                Err(error) => Err(PersistenceError::Worker(error.to_string())),
            }
        } else {
            result
        }
    }
}

async fn run_worker(
    mut rx: mpsc::Receiver<Command>,
    journal_path: PathBuf,
    batch_size: usize,
    clickhouse: Option<(
        ClickHouseConfig,
        Option<Arc<dyn JsonEachRowTransport>>,
        usize,
    )>,
    metrics: PersistenceMetrics,
) -> Result<(), PersistenceError> {
    let mut projection = if matches!(clickhouse, Some((_, Some(_), _))) {
        Some(initialize_projection(&journal_path, &metrics).await)
    } else {
        None
    };
    retry_projection(
        &journal_path,
        batch_size,
        clickhouse.as_ref(),
        projection.as_mut(),
        &metrics,
    )
    .await;

    while let Some(command) = rx.recv().await {
        let first = match command {
            Command::Record(record) => {
                metrics.counters.queue_len.fetch_sub(1, Ordering::Relaxed);
                record
            }
            Command::Flush(reply) => {
                retry_projection(
                    &journal_path,
                    batch_size,
                    clickhouse.as_ref(),
                    projection.as_mut(),
                    &metrics,
                )
                .await;
                let _ = reply.send(Ok(()));
                continue;
            }
            Command::Shutdown(reply) => {
                retry_projection(
                    &journal_path,
                    batch_size,
                    clickhouse.as_ref(),
                    projection.as_mut(),
                    &metrics,
                )
                .await;
                let _ = reply.send(Ok(()));
                return Ok(());
            }
        };
        let mut batch = vec![first];
        let mut control = None;
        while batch.len() < batch_size {
            match rx.try_recv() {
                Ok(Command::Record(record)) => {
                    metrics.counters.queue_len.fetch_sub(1, Ordering::Relaxed);
                    batch.push(record);
                }
                Ok(Command::Flush(reply)) => {
                    control = Some((false, reply));
                    break;
                }
                Ok(Command::Shutdown(reply)) => {
                    control = Some((true, reply));
                    break;
                }
                Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => {
                    break
                }
            }
        }
        let result = persist_batch(
            &journal_path,
            &batch,
            batch_size,
            clickhouse.as_ref(),
            projection.as_mut(),
            &metrics,
        )
        .await;
        if let Some((shutdown, reply)) = control {
            if result.is_ok() {
                retry_projection(
                    &journal_path,
                    batch_size,
                    clickhouse.as_ref(),
                    projection.as_mut(),
                    &metrics,
                )
                .await;
            }
            let _ = reply.send(result.as_ref().map(|_| ()).map_err(clone_error));
            if shutdown {
                return result;
            }
        }
        result?;
    }
    Ok(())
}

struct ProjectionCursor {
    path: PathBuf,
    committed: u64,
}

async fn initialize_projection(path: &Path, metrics: &PersistenceMetrics) -> ProjectionCursor {
    let cursor_path = projection_cursor_path(path);
    let extent = match journal_extent(path).await {
        Ok(extent) => extent,
        Err(error) => {
            record_projection_error(metrics, &error);
            0
        }
    };
    let committed = match load_projection_cursor(&cursor_path, path, extent).await {
        Ok(cursor) => cursor,
        Err(error) => {
            record_projection_error(metrics, &error);
            0
        }
    };
    metrics
        .counters
        .clickhouse_backlog_bytes
        .store(extent.saturating_sub(committed), Ordering::Relaxed);
    ProjectionCursor {
        path: cursor_path,
        committed,
    }
}

fn projection_cursor_path(journal_path: &Path) -> PathBuf {
    let mut name: OsString = journal_path.file_name().unwrap_or_default().to_os_string();
    name.push(".clickhouse.cursor");
    journal_path.with_file_name(name)
}

async fn journal_extent(path: &Path) -> Result<u64, PersistenceError> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
        Err(error) => Err(cursor_io_error("read journal extent", error)),
    }
}

async fn load_projection_cursor(
    cursor_path: &Path,
    journal_path: &Path,
    extent: u64,
) -> Result<u64, PersistenceError> {
    let contents = match tokio::fs::read(cursor_path).await {
        Ok(contents) => contents,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(cursor_io_error("read ClickHouse cursor", error)),
    };
    if contents.len() > 32 {
        return Err(PersistenceError::Worker(
            "ClickHouse cursor is invalid".to_owned(),
        ));
    }
    let text = std::str::from_utf8(&contents)
        .map_err(|_| PersistenceError::Worker("ClickHouse cursor is not UTF-8".to_owned()))?;
    let cursor = text
        .trim()
        .parse::<u64>()
        .map_err(|_| PersistenceError::Worker("ClickHouse cursor is invalid".to_owned()))?;
    if cursor > extent {
        return Err(PersistenceError::Worker(format!(
            "ClickHouse cursor {cursor} is beyond journal extent {extent}"
        )));
    }
    validate_projection_cursor(journal_path, cursor)?;
    Ok(cursor)
}

fn validate_projection_cursor(path: &Path, cursor: u64) -> Result<(), PersistenceError> {
    if cursor == 0 {
        return Ok(());
    }
    let file = std::fs::File::open(path)
        .map_err(|error| FrameReadError::Io(error))
        .map_err(PersistenceError::JournalRead)?;
    let mut reader = FrameReader::new(file.take(cursor));
    let mut position = 0u64;
    while position < cursor {
        let frame = reader.next_frame()?.ok_or_else(|| {
            PersistenceError::Worker(
                "ClickHouse cursor is not at a complete journal frame boundary".to_owned(),
            )
        })?;
        position = position.saturating_add(4 + frame.len() as u64);
    }
    if position != cursor {
        return Err(PersistenceError::Worker(
            "ClickHouse cursor is not at a journal frame boundary".to_owned(),
        ));
    }
    Ok(())
}

async fn retry_projection(
    path: &Path,
    batch_size: usize,
    clickhouse: Option<&(
        ClickHouseConfig,
        Option<Arc<dyn JsonEachRowTransport>>,
        usize,
    )>,
    projection: Option<&mut ProjectionCursor>,
    metrics: &PersistenceMetrics,
) {
    let (Some((config, Some(transport), retries)), Some(projection)) = (clickhouse, projection)
    else {
        return;
    };
    if let Err(error) = project_pending(
        path, batch_size, config, transport, *retries, projection, metrics,
    )
    .await
    {
        record_projection_error(metrics, &error);
    }
}

fn record_projection_error(metrics: &PersistenceMetrics, error: &PersistenceError) {
    metrics.counters.errors.fetch_add(1, Ordering::Relaxed);
    eprintln!(
        "ClickHouse projection failed; records remain durable at the committed cursor: {error}"
    );
}

async fn project_pending(
    path: &Path,
    batch_size: usize,
    config: &ClickHouseConfig,
    transport: &Arc<dyn JsonEachRowTransport>,
    retries: usize,
    projection: &mut ProjectionCursor,
    metrics: &PersistenceMetrics,
) -> Result<(), PersistenceError> {
    let extent = journal_extent(path).await?;
    metrics.counters.clickhouse_backlog_bytes.store(
        extent.saturating_sub(projection.committed),
        Ordering::Relaxed,
    );
    while projection.committed < extent {
        tokio::task::yield_now().await;
        let (batch, end_cursor) =
            read_replay_batch(path, projection.committed, extent, batch_size)?;
        if batch.is_empty() {
            break;
        }
        let tables = encode_table_json_each_rows(&batch)?;
        let batch_start = projection.committed;
        let last_event_id = batch
            .last()
            .map(|record| format!("journal-seq-{}", record.sequence))
            .unwrap_or_else(|| format!("journal-byte-{end_cursor}"));
        if let Err(error) =
            send_clickhouse_batch(config, transport, tables, retries, metrics).await
        {
            let _ = record_projection_dead_letter(
                config,
                transport,
                batch_start,
                &last_event_id,
                &error,
            )
            .await;
            return Err(error);
        }
        let checkpoint = projection_checkpoint(end_cursor, last_event_id, now_ms());
        let checkpoint_body = encode_checkpoint_json_each_row(&checkpoint)?;
        transport
            .send_batch(
                config.insert_url_for(JOURNAL_CHECKPOINTS_TABLE)?,
                checkpoint_body,
            )
            .await
            .map_err(PersistenceError::Transport)?;
        persist_projection_cursor(&projection.path, end_cursor).await?;
        projection.committed = end_cursor;
        metrics
            .counters
            .clickhouse_backlog_bytes
            .store(extent.saturating_sub(end_cursor), Ordering::Relaxed);
    }
    Ok(())
}

async fn record_projection_dead_letter(
    config: &ClickHouseConfig,
    transport: &Arc<dyn JsonEachRowTransport>,
    offset: u64,
    event_id: &str,
    error: &PersistenceError,
) -> Result<(), PersistenceError> {
    let body = encode_dead_letter_json_each_row(
        offset,
        event_id,
        error.to_string(),
        "",
        now_ms(),
    )?;
    transport
        .send_batch(
            config.insert_url_for(JOURNAL_DEAD_LETTERS_TABLE)?,
            body,
        )
        .await
        .map_err(PersistenceError::Transport)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

fn read_replay_batch(
    path: &Path,
    cursor: u64,
    extent: u64,
    batch_size: usize,
) -> Result<(Vec<JournalRecord>, u64), PersistenceError> {
    if cursor >= extent {
        return Ok((Vec::new(), cursor));
    }
    let mut file = std::fs::File::open(path).map_err(FrameReadError::Io)?;
    file.seek(SeekFrom::Start(cursor))
        .map_err(FrameReadError::Io)?;
    let mut reader = FrameReader::new(file.take(extent - cursor));
    let mut batch = Vec::with_capacity(batch_size);
    let mut end_cursor = cursor;
    while batch.len() < batch_size {
        let frame = match reader.next_frame() {
            Ok(Some(frame)) => frame,
            Ok(None) | Err(FrameReadError::Truncated { .. }) => break,
            Err(error) => return Err(error.into()),
        };
        end_cursor = end_cursor.saturating_add(4 + frame.len() as u64);
        batch.push(rmp_serde::from_slice(&frame).map_err(FrameReadError::Decode)?);
    }
    Ok((batch, end_cursor))
}

async fn persist_projection_cursor(path: &Path, cursor: u64) -> Result<(), PersistenceError> {
    let mut temp_name: OsString = path
        .file_name()
        .ok_or_else(|| PersistenceError::Worker("ClickHouse cursor has no file name".to_owned()))?
        .to_os_string();
    temp_name.push(".tmp");
    let temp_path = path.with_file_name(temp_name);
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temp_path)
        .await
        .map_err(|error| cursor_io_error("open temporary ClickHouse cursor", error))?;
    file.write_all(cursor.to_string().as_bytes())
        .await
        .map_err(|error| cursor_io_error("write ClickHouse cursor", error))?;
    file.write_all(b"\n")
        .await
        .map_err(|error| cursor_io_error("write ClickHouse cursor", error))?;
    file.flush()
        .await
        .map_err(|error| cursor_io_error("flush ClickHouse cursor", error))?;
    file.sync_all()
        .await
        .map_err(|error| cursor_io_error("sync ClickHouse cursor", error))?;
    drop(file);
    tokio::fs::rename(&temp_path, path)
        .await
        .map_err(|error| cursor_io_error("commit ClickHouse cursor", error))?;
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::File::open(parent)
            .await
            .map_err(|error| cursor_io_error("open ClickHouse cursor directory", error))?
            .sync_all()
            .await
            .map_err(|error| cursor_io_error("sync ClickHouse cursor directory", error))?;
    }
    Ok(())
}

fn cursor_io_error(operation: &str, error: std::io::Error) -> PersistenceError {
    PersistenceError::Worker(format!("{operation} failed: {error}"))
}

async fn persist_batch(
    path: &Path,
    records: &[JournalRecord],
    batch_size: usize,
    clickhouse: Option<&(
        ClickHouseConfig,
        Option<Arc<dyn JsonEachRowTransport>>,
        usize,
    )>,
    projection: Option<&mut ProjectionCursor>,
    metrics: &PersistenceMetrics,
) -> Result<(), PersistenceError> {
    binance_types::journal::append_records(path, records).await?;
    metrics
        .counters
        .journal_batches
        .fetch_add(1, Ordering::Relaxed);
    metrics
        .counters
        .journal_writes
        .fetch_add(records.len() as u64, Ordering::Relaxed);
    retry_projection(path, batch_size, clickhouse, projection, metrics).await;
    Ok(())
}

async fn send_clickhouse_batch(
    config: &ClickHouseConfig,
    transport: &Arc<dyn JsonEachRowTransport>,
    tables: std::collections::BTreeMap<&'static str, String>,
    retries: usize,
    metrics: &PersistenceMetrics,
) -> Result<(), PersistenceError> {
    let mut tables = tables;
    let raw = tables.remove("feed_events").ok_or_else(|| {
        PersistenceError::Worker("ClickHouse projection omitted raw feed_events rows".to_owned())
    })?;
    if raw.is_empty() {
        return Err(PersistenceError::Worker(
            "ClickHouse projection produced an empty raw feed_events request".to_owned(),
        ));
    }
    let mut ordered_tables = Vec::with_capacity(tables.len() + 1);
    ordered_tables.push(("feed_events", raw));
    ordered_tables.extend(tables);
    let requests = ordered_tables
        .into_iter()
        .filter(|(_, body)| !body.is_empty())
        .map(|(table, body)| config.insert_url_for(table).map(|url| (table, url, body)))
        .collect::<Result<Vec<_>, _>>()?;
    let rows = requests
        .iter()
        .map(|(_, _, body)| body.lines().count())
        .sum::<usize>();
    let bytes = requests
        .iter()
        .map(|(_, _, body)| body.len())
        .sum::<usize>();
    metrics
        .counters
        .clickhouse_batch_rows
        .store(rows as u64, Ordering::Relaxed);
    metrics
        .counters
        .clickhouse_batch_bytes
        .store(bytes as u64, Ordering::Relaxed);

    let attempts = retries.saturating_add(1);
    let started = Instant::now();
    let mut last_error = None;
    for attempt in 0..attempts {
        let mut attempt_error = None;
        for (table, url, body) in &requests {
            if let Err(error) = transport.send_batch(url.clone(), body.clone()).await {
                attempt_error = Some(format!("{table}: {error}"));
                break;
            }
        }
        match attempt_error {
            None => {
                metrics.counters.clickhouse_batch_latency_ms.store(
                    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
                    Ordering::Relaxed,
                );
                return Ok(());
            }
            Some(error) => {
                last_error = Some(error);
                if attempt + 1 < attempts {
                    metrics
                        .counters
                        .clickhouse_retries
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
    metrics.counters.clickhouse_batch_latency_ms.store(
        started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
        Ordering::Relaxed,
    );
    Err(PersistenceError::Transport(
        last_error.unwrap_or_else(|| "unknown transport failure".to_owned()),
    ))
}

fn clone_error(error: &PersistenceError) -> PersistenceError {
    match error {
        PersistenceError::Journal(error) => PersistenceError::Worker(error.to_string()),
        PersistenceError::JournalRead(error) => PersistenceError::Worker(error.to_string()),
        PersistenceError::ClickHouse(error) => PersistenceError::Worker(error.to_string()),
        PersistenceError::Transport(error) => PersistenceError::Transport(error.clone()),
        PersistenceError::QueueFull => PersistenceError::QueueFull,
        PersistenceError::Closed => PersistenceError::Closed,
        PersistenceError::Worker(error) => PersistenceError::Worker(error.clone()),
        PersistenceError::InvalidPath => PersistenceError::InvalidPath,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use binance_types::journal::read_records_from_path_async;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;

    fn event(sequence: u64) -> FeedEvent {
        FeedEvent::Trade {
            symbol: "BTCUSDT".to_owned(),
            price: sequence as f64,
            quantity: 1.0,
            timestamp_ms: sequence,
        }
    }

    async fn read_request(stream: &mut TcpStream) -> Vec<u8> {
        let mut request = Vec::new();
        let header_end;
        let content_length;
        loop {
            let mut chunk = [0_u8; 1024];
            let count = stream.read(&mut chunk).await.unwrap();
            assert!(count > 0, "mock server received an incomplete request");
            request.extend_from_slice(&chunk[..count]);
            if let Some(offset) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                header_end = offset + 4;
                let headers = String::from_utf8_lossy(&request[..offset]);
                content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                break;
            }
        }
        while request.len() < header_end + content_length {
            let mut chunk = [0_u8; 1024];
            let count = stream.read(&mut chunk).await.unwrap();
            assert!(count > 0, "mock server received an incomplete request body");
            request.extend_from_slice(&chunk[..count]);
        }
        request.truncate(header_end + content_length);
        request
    }

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("binance-feed-{name}-{}", std::process::id()))
    }

    struct FailingTransport {
        calls: AtomicUsize,
        fail: usize,
    }

    impl JsonEachRowTransport for FailingTransport {
        fn send_batch(&self, _endpoint: String, _body: String) -> TransportFuture {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let fail = self.fail;
            Box::pin(async move {
                if call < fail {
                    Err(format!("offline-{call}"))
                } else {
                    Ok(())
                }
            })
        }
    }
    struct BlockingTransport {
        calls: AtomicUsize,
        started: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl JsonEachRowTransport for BlockingTransport {
        fn send_batch(&self, _endpoint: String, _body: String) -> TransportFuture {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let started = Arc::clone(&self.started);
            let release = Arc::clone(&self.release);
            Box::pin(async move {
                if call == 0 {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    }

    struct RecordingTransport {
        calls: AtomicUsize,
        bodies: std::sync::Mutex<Vec<String>>,
        fail: usize,
    }

    impl JsonEachRowTransport for RecordingTransport {
        fn send_batch(&self, _endpoint: String, body: String) -> TransportFuture {
            self.bodies.lock().unwrap().push(body);
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let fail = self.fail;
            Box::pin(async move {
                if call < fail {
                    Err(format!("offline-{call}"))
                } else {
                    Ok(())
                }
            })
        }
    }

    #[tokio::test]
    async fn fanout_roundtrip_and_disabled_clickhouse() {
        let path = temp_path("roundtrip");
        let sink = FanoutSink::start(
            PersistenceConfig::new(&path).with_batch_size(8),
            None::<Arc<FailingTransport>>,
        )
        .unwrap();
        assert_eq!(sink.submit(event(1)).await.unwrap(), 0);
        sink.submit(event(2)).await.unwrap();
        sink.flush().await.unwrap();
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(records.len(), 2);
        sink.record_receive_to_publish_latency_ms(7);
        sink.record_receive_to_publish_latency_ms(3);
        let snapshot = sink.snapshot();
        assert_eq!(snapshot.accepted, 2);
        assert_eq!(snapshot.queue_len, 0);
        assert_eq!(snapshot.queue_capacity, 1024);
        assert_eq!(snapshot.journal_batches, 1);
        assert_eq!(snapshot.journal_writes, 2);
        assert_eq!(snapshot.receive_to_publish_latency_ms, 3);
        assert_eq!(snapshot.max_receive_to_publish_latency_ms, 7);
        let rendered = snapshot.render_prometheus();
        assert!(rendered.contains("binance_feed_journal_queue_capacity 1024"));
        assert!(rendered.contains("binance_feed_journal_writes_total 2"));
        assert!(rendered.contains("binance_feed_receive_to_publish_latency_ms 3"));
        sink.shutdown().await.unwrap();
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn bounded_try_submit_reports_saturation() {
        let path = temp_path("bounded");
        let sink = FanoutSink::start(
            PersistenceConfig::new(&path).with_queue_capacity(1),
            None::<Arc<FailingTransport>>,
        )
        .unwrap();
        sink.try_submit(event(1)).unwrap();
        assert!(matches!(
            sink.try_submit(event(2)),
            Err(PersistenceError::QueueFull)
        ));
        let snapshot = sink.snapshot();
        assert_eq!(snapshot.queue_len, 1);
        assert_eq!(snapshot.accepted, 1);
        assert_eq!(snapshot.backpressure, 1);
        assert!(!snapshot.ready(100));
        sink.shutdown().await.unwrap();
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn submit_waits_for_queue_capacity_and_persists_after_worker_drains() {
        let path = temp_path("submit-backpressure");
        let transport = Arc::new(BlockingTransport {
            calls: AtomicUsize::new(0),
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        });
        let config = PersistenceConfig::new(&path)
            .with_queue_capacity(1)
            .with_batch_size(1)
            .with_clickhouse(ClickHouseConfig::binance("http://offline"))
            .with_clickhouse_retries(0);
        let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();

        let first_request_started = transport.started.notified();
        assert_eq!(sink.submit(event(1)).await.unwrap(), 0);
        first_request_started.await;

        assert_eq!(sink.submit(event(2)).await.unwrap(), 1);
        let third_submit = sink.submit(event(3));
        tokio::pin!(third_submit);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut third_submit)
                .await
                .is_err(),
            "submit should wait while the bounded queue is full"
        );

        transport.release.notify_one();
        assert_eq!(third_submit.await.unwrap(), 2);
        sink.flush().await.unwrap();

        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.sequence)
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(transport.calls.load(Ordering::SeqCst), 9);
        sink.shutdown().await.unwrap();
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn transport_failure_is_retried_without_losing_journal_records() {
        let path = temp_path("failure");
        let transport = Arc::new(FailingTransport {
            calls: AtomicUsize::new(0),
            fail: usize::MAX,
        });
        let config = PersistenceConfig::new(&path)
            .with_clickhouse(ClickHouseConfig::binance("http://offline"))
            .with_clickhouse_retries(2);
        let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();
        sink.submit(event(1)).await.unwrap();
        sink.flush().await.unwrap();
        // Two projection passes (post-append + flush) × (3 failed feed_events attempts + 1 dead letter).
        assert_eq!(transport.calls.load(Ordering::SeqCst), 8);
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(records.len(), 1);
        let snapshot = sink.snapshot();
        assert_eq!(snapshot.clickhouse_retries, 4);
        assert_eq!(snapshot.clickhouse_batch_rows, 2);
        assert!(snapshot.clickhouse_batch_bytes > 0);
        assert!(snapshot.clickhouse_backlog_bytes > 0);
        assert_eq!(snapshot.errors, 2);
        assert!(sink.shutdown().await.is_ok());
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn sequence_continues_after_existing_journal_records() {
        let path = temp_path("sequence-continuation");
        binance_types::journal::append_records(
            &path,
            &[
                JournalRecord::new(41, event(41)),
                JournalRecord::new(44, event(44)),
            ],
        )
        .await
        .unwrap();
        let sink = FanoutSink::start_journal(PersistenceConfig::new(&path)).unwrap();
        assert_eq!(sink.submit(event(45)).await.unwrap(), 45);
        sink.flush().await.unwrap();
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.sequence)
                .collect::<Vec<_>>(),
            vec![41, 44, 45]
        );
        sink.shutdown().await.unwrap();
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn replay_is_batched_and_transport_failure_is_nonfatal() {
        let path = temp_path("replay");
        let initial: Vec<_> = (0..5)
            .map(|sequence| JournalRecord::new(sequence, event(sequence)))
            .collect();
        binance_types::journal::append_records(&path, &initial)
            .await
            .unwrap();
        let transport = Arc::new(RecordingTransport {
            calls: AtomicUsize::new(0),
            bodies: std::sync::Mutex::new(Vec::new()),
            fail: 1,
        });
        let config = PersistenceConfig::new(&path)
            .with_batch_size(2)
            .with_clickhouse(ClickHouseConfig::binance("http://offline"))
            .with_clickhouse_retries(0);
        let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();
        sink.flush().await.unwrap();
        assert_eq!(transport.calls.load(Ordering::SeqCst), 11);
        let batches = transport.bodies.lock().unwrap();
        assert_eq!(
            batches
                .iter()
                .map(|body| body.lines().count())
                .collect::<Vec<_>>(),
            [2, 1, 2, 2, 1, 2, 2, 1, 1, 1, 1]
        );
        drop(batches);
        assert_eq!(
            read_records_from_path_async::<JournalRecord>(&path)
                .await
                .unwrap()
                .len(),
            5
        );
        assert_eq!(sink.submit(event(5)).await.unwrap(), 5);
        sink.flush().await.unwrap();
        assert_eq!(transport.calls.load(Ordering::SeqCst), 14);
        assert_eq!(
            read_records_from_path_async::<JournalRecord>(&path)
                .await
                .unwrap()
                .len(),
            6
        );
        sink.shutdown().await.unwrap();
        let _ = tokio::fs::remove_file(path).await;
    }
    #[tokio::test]
    async fn reqwest_transport_posts_basic_auth_and_json_each_row() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();

        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_request(&mut stream).await;
            let request_text = String::from_utf8(request).unwrap();
            assert!(request_text.contains("authorization: Basic dXNlcjpwYXNz"));
            assert!(request_text.contains("content-type: application/x-ndjson"));
            assert!(request_text.ends_with("{\"event\":\"trade\"}\n"));
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        });

        let transport =
            ReqwestClickHouseTransport::new("user", "pass", Duration::from_secs(5)).unwrap();
        transport
            .send_batch(endpoint, "{\"event\":\"trade\"}\n".to_owned())
            .await
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn reqwest_transport_bounds_non_success_response_body() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_request(&mut stream).await;
            let _ = stream
                .write_all(
                    format!(
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\r\n",
                        MAX_CLICKHOUSE_RESPONSE_BYTES + 1
                    )
                    .as_bytes(),
                )
                .await;
            let _ = stream
                .write_all(&vec![b'x'; MAX_CLICKHOUSE_RESPONSE_BYTES + 1])
                .await;
        });

        let transport =
            ReqwestClickHouseTransport::new("user", "pass", Duration::from_secs(5)).unwrap();
        let error = transport
            .send_batch(endpoint, "{}\n".to_owned())
            .await
            .unwrap_err();
        assert!(error.contains("ClickHouse HTTP 500"));
        assert!(error.contains("exceeds"));
        server.await.unwrap();
    }
}
