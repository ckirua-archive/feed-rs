use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::ffi::OsString;
use std::hash::{Hash, Hasher};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;

use crate::ingest::PersistedEvent;
use futures_util::FutureExt;
use reqwest::{Client, Request};
use tokio::fs::{File, OpenOptions};
use tokio::io::{
    AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, BufWriter, SeekFrom,
};
use tokio::sync::{mpsc, oneshot, watch, RwLock};
use tokio::task::JoinHandle;
use tokio::time::{interval_at, sleep, sleep_until, timeout, Instant, MissedTickBehavior};

use crate::projection::project_event;
use crate::{ensure_clickhouse, ClickHouseConfig, Error, Event};

#[cfg(not(test))]
const PROJECTOR_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(test)]
const PROJECTOR_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Default)]
pub(crate) struct Metrics {
    inner: Arc<MetricValues>,
}

#[derive(Default)]
struct MetricValues {
    journal_queue_len: AtomicU64,
    journal_queue_capacity: AtomicU64,
    persistence_accepted_total: AtomicU64,
    persistence_backpressure_total: AtomicU64,
    persistence_errors_total: AtomicU64,
    committed_journal_bytes: AtomicU64,
    projector_cursor_bytes: AtomicU64,
    clickhouse_backlog_bytes: AtomicU64,
    clickhouse_retries_total: AtomicU64,
    clickhouse_dead_letters_total: AtomicU64,
    clickhouse_batch_rows: AtomicU64,
    clickhouse_batch_bytes: AtomicU64,
    clickhouse_batch_latency_ms: AtomicU64,
    receive_to_publish_latency_ms: AtomicU64,
    max_receive_to_publish_latency_ms: AtomicU64,
    sink_open: AtomicBool,
    journal_worker_failed: AtomicBool,
    clickhouse_enabled: AtomicBool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MetricsSnapshot {
    pub(crate) journal_queue_len: u64,
    pub(crate) journal_queue_capacity: u64,
    pub(crate) persistence_accepted_total: u64,
    pub(crate) persistence_backpressure_total: u64,
    pub(crate) persistence_errors_total: u64,
    pub(crate) committed_journal_bytes: u64,
    pub(crate) projector_cursor_bytes: u64,
    pub(crate) clickhouse_backlog_bytes: u64,
    pub(crate) clickhouse_retries_total: u64,
    pub(crate) clickhouse_dead_letters_total: u64,
    pub(crate) clickhouse_batch_rows: u64,
    pub(crate) clickhouse_batch_bytes: u64,
    pub(crate) clickhouse_batch_latency_ms: u64,
    pub(crate) receive_to_publish_latency_ms: u64,
    pub(crate) max_receive_to_publish_latency_ms: u64,
    pub(crate) sink_open: bool,
    pub(crate) journal_worker_failed: bool,
}

impl Metrics {
    fn store_queue_state(&self, capacity: usize, available: usize) {
        self.inner
            .journal_queue_len
            .store(capacity.saturating_sub(available) as u64, Ordering::Relaxed);
    }

    fn set_committed_journal_bytes(&self, bytes: u64) {
        if !self.inner.clickhouse_enabled.load(Ordering::Relaxed) {
            self.inner
                .projector_cursor_bytes
                .store(bytes, Ordering::Relaxed);
        }
        self.inner
            .committed_journal_bytes
            .store(bytes, Ordering::Relaxed);
        self.update_clickhouse_backlog();
    }

    fn set_projector_cursor_bytes(&self, bytes: u64) {
        self.inner
            .projector_cursor_bytes
            .store(bytes, Ordering::Relaxed);
        self.update_clickhouse_backlog();
    }

    fn update_clickhouse_backlog(&self) {
        let committed = self.inner.committed_journal_bytes.load(Ordering::Relaxed);
        let cursor = self.inner.projector_cursor_bytes.load(Ordering::Relaxed);
        self.inner
            .clickhouse_backlog_bytes
            .store(committed.saturating_sub(cursor), Ordering::Relaxed);
    }

    fn record_receive_to_publish_latency(&self, latency_ms: u64) {
        self.inner
            .receive_to_publish_latency_ms
            .store(latency_ms, Ordering::Relaxed);
        self.inner
            .max_receive_to_publish_latency_ms
            .fetch_max(latency_ms, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> MetricsSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        MetricsSnapshot {
            journal_queue_len: load(&self.inner.journal_queue_len),
            journal_queue_capacity: load(&self.inner.journal_queue_capacity),
            persistence_accepted_total: load(&self.inner.persistence_accepted_total),
            persistence_backpressure_total: load(&self.inner.persistence_backpressure_total),
            persistence_errors_total: load(&self.inner.persistence_errors_total),
            committed_journal_bytes: load(&self.inner.committed_journal_bytes),
            projector_cursor_bytes: load(&self.inner.projector_cursor_bytes),
            clickhouse_backlog_bytes: load(&self.inner.clickhouse_backlog_bytes),
            clickhouse_retries_total: load(&self.inner.clickhouse_retries_total),
            clickhouse_dead_letters_total: load(&self.inner.clickhouse_dead_letters_total),
            clickhouse_batch_rows: load(&self.inner.clickhouse_batch_rows),
            clickhouse_batch_bytes: load(&self.inner.clickhouse_batch_bytes),
            clickhouse_batch_latency_ms: load(&self.inner.clickhouse_batch_latency_ms),
            receive_to_publish_latency_ms: load(&self.inner.receive_to_publish_latency_ms),
            max_receive_to_publish_latency_ms: load(&self.inner.max_receive_to_publish_latency_ms),
            sink_open: self.inner.sink_open.load(Ordering::Acquire),
            journal_worker_failed: self.inner.journal_worker_failed.load(Ordering::Acquire),
        }
    }

    pub(crate) fn render_prometheus(&self) -> String {
        let snapshot = self.snapshot();
        format!(
            concat!(
                "# TYPE okx_feed_journal_queue_len gauge\nokx_feed_journal_queue_len {}\n",
                "# TYPE okx_feed_journal_queue_capacity gauge\nokx_feed_journal_queue_capacity {}\n",
                "# TYPE okx_feed_persistence_accepted_total counter\nokx_feed_persistence_accepted_total {}\n",
                "# TYPE okx_feed_persistence_backpressure_total counter\nokx_feed_persistence_backpressure_total {}\n",
                "# TYPE okx_feed_persistence_errors_total counter\nokx_feed_persistence_errors_total {}\n",
                "# TYPE okx_feed_journal_committed_bytes gauge\nokx_feed_journal_committed_bytes {}\n",
                "# TYPE okx_feed_projector_cursor_bytes gauge\nokx_feed_projector_cursor_bytes {}\n",
                "# TYPE okx_feed_clickhouse_backlog_bytes gauge\nokx_feed_clickhouse_backlog_bytes {}\n",
                "# TYPE okx_feed_clickhouse_retries_total counter\nokx_feed_clickhouse_retries_total {}\n",
                "# TYPE okx_feed_clickhouse_dead_letters_total counter\nokx_feed_clickhouse_dead_letters_total {}\n",
                "# TYPE okx_feed_clickhouse_batch_rows gauge\nokx_feed_clickhouse_batch_rows {}\n",
                "# TYPE okx_feed_clickhouse_batch_bytes gauge\nokx_feed_clickhouse_batch_bytes {}\n",
                "# TYPE okx_feed_clickhouse_batch_latency_ms gauge\nokx_feed_clickhouse_batch_latency_ms {}\n",
                "# TYPE okx_feed_receive_to_publish_latency_ms gauge\nokx_feed_receive_to_publish_latency_ms {}\n",
                "# TYPE okx_feed_max_receive_to_publish_latency_ms gauge\nokx_feed_max_receive_to_publish_latency_ms {}\n",
                "# TYPE okx_feed_persistence_sink_open gauge\nokx_feed_persistence_sink_open {}\n",
                "# TYPE okx_feed_journal_worker_failed gauge\nokx_feed_journal_worker_failed {}\n"
            ),
            snapshot.journal_queue_len,
            snapshot.journal_queue_capacity,
            snapshot.persistence_accepted_total,
            snapshot.persistence_backpressure_total,
            snapshot.persistence_errors_total,
            snapshot.committed_journal_bytes,
            snapshot.projector_cursor_bytes,
            snapshot.clickhouse_backlog_bytes,
            snapshot.clickhouse_retries_total,
            snapshot.clickhouse_dead_letters_total,
            snapshot.clickhouse_batch_rows,
            snapshot.clickhouse_batch_bytes,
            snapshot.clickhouse_batch_latency_ms,
            snapshot.receive_to_publish_latency_ms,
            snapshot.max_receive_to_publish_latency_ms,
            u8::from(snapshot.sink_open),
            u8::from(snapshot.journal_worker_failed),
        )
    }
}

pub(crate) struct Settings {
    pub(crate) journal_path: PathBuf,
    pub(crate) queue_capacity: usize,
    pub(crate) journal_flush_bytes: usize,
    pub(crate) journal_flush_interval: Duration,
    pub(crate) clickhouse: Option<ClickHouseConfig>,
    pub(crate) clickhouse_batch_rows: usize,
    pub(crate) clickhouse_batch_bytes: usize,
    pub(crate) clickhouse_flush_interval: Duration,
    pub(crate) clickhouse_cursor_path: PathBuf,
    pub(crate) clickhouse_retry_initial: Duration,
    pub(crate) clickhouse_retry_max: Duration,
    /// Total ClickHouse insert attempts before poison-skip (dead-letter + advance).
    pub(crate) clickhouse_max_attempts: usize,
}

struct SinkState {
    accepting: RwLock<bool>,
}

#[derive(Clone)]
pub(crate) struct Sink {
    sender: mpsc::Sender<Event>,
    state: Arc<SinkState>,
    metrics: Metrics,
}

impl Sink {
    pub(crate) async fn submit(&self, event: Event) -> Result<(), Error> {
        let accepting = self.state.accepting.read().await;
        if !*accepting {
            self.metrics
                .inner
                .persistence_errors_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(Error::PersistenceClosed);
        }

        let result = match self.sender.try_send(event) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(event)) => {
                self.metrics
                    .inner
                    .persistence_backpressure_total
                    .fetch_add(1, Ordering::Relaxed);
                self.sender
                    .send(event)
                    .await
                    .map_err(|_| Error::PersistenceClosed)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Error::PersistenceClosed),
        };
        match result {
            Ok(()) => {
                self.metrics
                    .inner
                    .persistence_accepted_total
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .store_queue_state(self.sender.max_capacity(), self.sender.capacity());
                Ok(())
            }
            Err(error) => {
                self.metrics
                    .inner
                    .persistence_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics.inner.sink_open.store(false, Ordering::Release);
                Err(error)
            }
        }
    }

    pub(crate) fn record_receive_to_publish_latency(&self, latency_ms: u64) {
        self.metrics.record_receive_to_publish_latency(latency_ms);
    }
}

pub(crate) struct Runtime {
    sink: Sink,
    journal_shutdown: oneshot::Sender<()>,
    journal_task: JoinHandle<Result<(), Error>>,
    projector_task: Option<JoinHandle<Result<(), Error>>>,
    metrics: Metrics,
}

impl Runtime {
    pub(crate) async fn start(settings: Settings, client: Client) -> Result<Self, Error> {
        validate_settings(&settings)?;
        create_parent(&settings.journal_path).await?;
        if settings.clickhouse.is_some() {
            create_parent(&settings.clickhouse_cursor_path).await?;
        }

        let journal_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&settings.journal_path)
            .await?;
        let initial_extent = validate_journal_tail(&journal_file).await?;
        let initial_cursor = if settings.clickhouse.is_some() {
            let cursor = load_cursor(&settings.clickhouse_cursor_path).await?;
            validate_cursor(&journal_file, cursor, initial_extent).await?;
            cursor
        } else {
            0
        };

        let writer = BufWriter::with_capacity(settings.journal_flush_bytes, journal_file);
        let (sender, receiver) = mpsc::channel(settings.queue_capacity);
        let (journal_shutdown, shutdown_receiver) = oneshot::channel();
        let (committed_sender, committed_receiver) = watch::channel(JournalState {
            extent: initial_extent,
            closed: false,
        });
        let metrics = Metrics::default();
        metrics
            .inner
            .journal_queue_capacity
            .store(settings.queue_capacity as u64, Ordering::Relaxed);
        metrics
            .inner
            .clickhouse_enabled
            .store(settings.clickhouse.is_some(), Ordering::Relaxed);
        metrics.inner.sink_open.store(true, Ordering::Release);
        metrics.set_committed_journal_bytes(initial_extent);
        if settings.clickhouse.is_some() {
            metrics.set_projector_cursor_bytes(initial_cursor);
        }
        let state = Arc::new(SinkState {
            accepting: RwLock::new(true),
        });
        let sink = Sink {
            sender,
            state,
            metrics: metrics.clone(),
        };

        let journal_flush_bytes = settings.journal_flush_bytes;
        let journal_flush_interval = settings.journal_flush_interval;
        let journal_metrics = metrics.clone();
        let journal_task = tokio::spawn(async move {
            let outcome = AssertUnwindSafe(run_journal(
                receiver,
                shutdown_receiver,
                writer,
                initial_extent,
                journal_flush_bytes,
                journal_flush_interval,
                committed_sender,
                journal_metrics.clone(),
            ))
            .catch_unwind()
            .await;
            journal_metrics
                .inner
                .sink_open
                .store(false, Ordering::Release);
            match outcome {
                Ok(result) if result.is_ok() => result,
                Ok(result) => {
                    journal_metrics
                        .inner
                        .journal_worker_failed
                        .store(true, Ordering::Release);
                    journal_metrics
                        .inner
                        .persistence_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    result
                }
                Err(payload) => {
                    journal_metrics
                        .inner
                        .journal_worker_failed
                        .store(true, Ordering::Release);
                    journal_metrics
                        .inner
                        .persistence_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    std::panic::resume_unwind(payload)
                }
            }
        });

        let projector_metrics = metrics.clone();
        let projector_task = settings.clickhouse.clone().map(|clickhouse| {
            tokio::spawn(async move {
                let outcome = AssertUnwindSafe(run_projector(
                    settings.journal_path,
                    settings.clickhouse_cursor_path,
                    initial_cursor,
                    committed_receiver,
                    ClickHouseWriter::new(client, clickhouse),
                    settings.clickhouse_batch_rows,
                    settings.clickhouse_batch_bytes,
                    settings.clickhouse_flush_interval,
                    settings.clickhouse_retry_initial,
                    settings.clickhouse_retry_max,
                    settings.clickhouse_max_attempts,
                    projector_metrics.clone(),
                ))
                .catch_unwind()
                .await;
                match outcome {
                    Ok(result) if result.is_ok() => result,
                    Ok(result) => {
                        projector_metrics
                            .inner
                            .persistence_errors_total
                            .fetch_add(1, Ordering::Relaxed);
                        result
                    }
                    Err(payload) => {
                        projector_metrics
                            .inner
                            .persistence_errors_total
                            .fetch_add(1, Ordering::Relaxed);
                        std::panic::resume_unwind(payload)
                    }
                }
            })
        });

        Ok(Self {
            sink,
            journal_shutdown,
            journal_task,
            projector_task,
            metrics,
        })
    }

    pub(crate) fn sink(&self) -> Sink {
        self.sink.clone()
    }

    pub(crate) fn metrics(&self) -> Metrics {
        self.metrics.clone()
    }

    pub(crate) async fn shutdown(self) -> Result<(), Error> {
        let Self {
            sink,
            journal_shutdown,
            journal_task,
            projector_task,
            metrics: _,
        } = self;

        let mut accepting = sink.state.accepting.write().await;
        *accepting = false;
        drop(accepting);
        sink.metrics.inner.sink_open.store(false, Ordering::Release);
        let _ = journal_shutdown.send(());

        let journal_result = join_result("journal", journal_task).await;
        let projector_result = match projector_task {
            None => Ok(()),
            Some(task) if journal_result.is_err() => {
                task.abort();
                join_aborted(task).await;
                Ok(())
            }
            Some(mut task) => match timeout(PROJECTOR_SHUTDOWN_TIMEOUT, &mut task).await {
                Ok(joined) => flatten_join("ClickHouse projector", joined),
                Err(_) => {
                    task.abort();
                    join_aborted(task).await;
                    Err(Error::Config(format!(
                        "ClickHouse projector did not catch up within {:?}",
                        PROJECTOR_SHUTDOWN_TIMEOUT
                    )))
                }
            },
        };

        journal_result.and(projector_result)
    }
}

fn validate_settings(settings: &Settings) -> Result<(), Error> {
    if settings.queue_capacity == 0
        || settings.journal_flush_bytes == 0
        || settings.clickhouse_batch_rows == 0
        || settings.clickhouse_batch_bytes == 0
    {
        return Err(Error::Config(
            "persistence capacities and batch limits must be greater than zero".into(),
        ));
    }
    if settings.journal_flush_interval.is_zero()
        || settings.clickhouse_flush_interval.is_zero()
        || settings.clickhouse_retry_initial.is_zero()
        || settings.clickhouse_retry_max.is_zero()
    {
        return Err(Error::Config(
            "persistence intervals and retry delays must be greater than zero".into(),
        ));
    }
    if settings.clickhouse_retry_initial > settings.clickhouse_retry_max {
        return Err(Error::Config(
            "ClickHouse initial retry delay must not exceed its maximum".into(),
        ));
    }
    if settings.clickhouse_max_attempts == 0 {
        return Err(Error::Config(
            "ClickHouse max attempts must be greater than zero".into(),
        ));
    }
    Ok(())
}

async fn create_parent(path: &Path) -> Result<(), Error> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    Ok(())
}

async fn validate_journal_tail(file: &File) -> Result<u64, Error> {
    let extent = file.metadata().await?.len();
    if extent != 0 {
        let mut readable = file.try_clone().await?;
        readable.seek(SeekFrom::Start(extent - 1)).await?;
        let mut last = [0u8; 1];
        readable.read_exact(&mut last).await?;
        if last[0] != b'\n' {
            return Err(Error::Config(
                "journal ends with an incomplete JSONL record".into(),
            ));
        }
    }
    Ok(extent)
}

async fn load_cursor(path: &Path) -> Result<u64, Error> {
    let contents = match tokio::fs::read(path).await {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    if contents.len() > 32 {
        return Err(Error::Config("ClickHouse cursor is invalid".into()));
    }
    let text = std::str::from_utf8(&contents)
        .map_err(|_| Error::Config("ClickHouse cursor is not UTF-8".into()))?;
    text.trim()
        .parse::<u64>()
        .map_err(|_| Error::Config("ClickHouse cursor is invalid".into()))
}

async fn validate_cursor(file: &File, cursor: u64, extent: u64) -> Result<(), Error> {
    if cursor > extent {
        return Err(Error::Config(format!(
            "ClickHouse cursor {cursor} is beyond journal extent {extent}"
        )));
    }
    if cursor != 0 {
        let mut readable = file.try_clone().await?;
        readable.seek(SeekFrom::Start(cursor - 1)).await?;
        let mut byte = [0u8; 1];
        readable.read_exact(&mut byte).await?;
        if byte[0] != b'\n' {
            return Err(Error::Config(
                "ClickHouse cursor is not at a journal record boundary".into(),
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct JournalState {
    extent: u64,
    closed: bool,
}

async fn commit_journal(
    writer: &mut BufWriter<File>,
    pending_bytes: &mut usize,
    extent: u64,
    committed: &watch::Sender<JournalState>,
    metrics: &Metrics,
) -> Result<(), Error> {
    if *pending_bytes == 0 {
        return Ok(());
    }
    writer.flush().await?;
    writer.get_ref().sync_data().await?;
    *pending_bytes = 0;
    committed.send_replace(JournalState {
        extent,
        closed: false,
    });
    metrics.set_committed_journal_bytes(extent);
    Ok(())
}

async fn append_event(
    writer: &mut BufWriter<File>,
    event: &Event,
    extent: &mut u64,
    pending_bytes: &mut usize,
) -> Result<(), Error> {
    let line = journal_line(event).map_err(|error| Error::Config(error.to_string()))?;
    writer.write_all(&line).await?;
    *extent = extent.saturating_add(line.len() as u64);
    *pending_bytes = pending_bytes.saturating_add(line.len());
    Ok(())
}

async fn run_journal(
    mut receiver: mpsc::Receiver<Event>,
    mut shutdown: oneshot::Receiver<()>,
    mut writer: BufWriter<File>,
    mut extent: u64,
    flush_bytes: usize,
    flush_interval: Duration,
    committed: watch::Sender<JournalState>,
    metrics: Metrics,
) -> Result<(), Error> {
    let start = Instant::now();
    let mut ticker = interval_at(start + flush_interval, flush_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut pending_bytes = 0usize;

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => {
                receiver.close();
                while let Some(event) = receiver.recv().await {
                    metrics.store_queue_state(receiver.max_capacity(), receiver.capacity());
                    append_event(&mut writer, &event, &mut extent, &mut pending_bytes).await?;
                }
                commit_journal(&mut writer, &mut pending_bytes, extent, &committed, &metrics).await?;
                committed.send_replace(JournalState { extent, closed: true });
                return Ok(());
            }
            event = receiver.recv() => {
                let Some(event) = event else {
                    commit_journal(&mut writer, &mut pending_bytes, extent, &committed, &metrics).await?;
                    committed.send_replace(JournalState { extent, closed: true });
                    return Ok(());
                };
                metrics.store_queue_state(receiver.max_capacity(), receiver.capacity());
                append_event(&mut writer, &event, &mut extent, &mut pending_bytes).await?;
                if pending_bytes >= flush_bytes {
                    commit_journal(&mut writer, &mut pending_bytes, extent, &committed, &metrics).await?;
                }
            }
            _ = ticker.tick() => {
                commit_journal(&mut writer, &mut pending_bytes, extent, &committed, &metrics).await?;
            }
        }
    }
}

fn journal_line(event: &Event) -> Result<Vec<u8>, serde_json::Error> {
    let mut line = serde_json::to_vec(event)?;
    line.push(b'\n');
    Ok(line)
}

struct ClickHouseBatch {
    tables: BTreeMap<&'static str, Vec<u8>>,
    rows: usize,
    bytes: usize,
    max_rows: usize,
    max_bytes: usize,
    /// Byte offset of the first journal record contributing to this batch.
    start_cursor: u64,
    end_cursor: u64,
    started_at: Option<Instant>,
}

impl ClickHouseBatch {
    fn new(max_rows: usize, max_bytes: usize) -> Self {
        Self {
            tables: BTreeMap::new(),
            rows: 0,
            bytes: 0,
            max_rows,
            max_bytes,
            start_cursor: 0,
            end_cursor: 0,
            started_at: None,
        }
    }

    fn is_empty(&self) -> bool {
        self.rows == 0
    }

    fn would_exceed(&self, rows: usize, bytes: usize) -> bool {
        !self.is_empty()
            && (self.rows.saturating_add(rows) > self.max_rows
                || self.bytes.saturating_add(bytes) > self.max_bytes)
    }

    fn push(
        &mut self,
        projection: crate::projection::ProjectionRow,
        record_start: u64,
        end_cursor: u64,
    ) {
        if self.is_empty() {
            self.started_at = Some(Instant::now());
            self.start_cursor = record_start;
        }
        let body = self.tables.entry(projection.table).or_default();
        body.extend_from_slice(projection.row.as_bytes());
        body.push(b'\n');
        self.rows += 1;
        self.bytes = self
            .bytes
            .saturating_add(projection.row.len().saturating_add(1));
        self.end_cursor = end_cursor;
    }

    fn is_full(&self) -> bool {
        self.rows >= self.max_rows || self.bytes >= self.max_bytes
    }

    fn clear(&mut self) {
        self.tables.clear();
        self.rows = 0;
        self.bytes = 0;
        self.start_cursor = 0;
        self.end_cursor = 0;
        self.started_at = None;
    }
}

struct ClickHouseWriter {
    client: Client,
    config: ClickHouseConfig,
    base_url: String,
}

impl ClickHouseWriter {
    fn new(client: Client, config: ClickHouseConfig) -> Self {
        let base_url = format!("http://{}:{}/", config.host, config.port);
        Self {
            client,
            config,
            base_url,
        }
    }

    fn request(&self, table: &'static str, body: Vec<u8>) -> Result<Request, Error> {
        let query = format!("INSERT INTO {table} FORMAT JSONEachRow");
        Ok(self
            .client
            .post(&self.base_url)
            .basic_auth(&self.config.user, Some(&self.config.password))
            .query(&[
                ("database", self.config.database.as_str()),
                ("query", query.as_str()),
            ])
            .body(body)
            .build()?)
    }

    async fn ensure_schema(&self) -> Result<(), Error> {
        ensure_clickhouse(&self.client, &self.config).await
    }

    async fn send(&self, request: &Request) -> Result<(), Error> {
        let request = request
            .try_clone()
            .ok_or_else(|| Error::Config("ClickHouse request body is not reusable".into()))?;
        self.client.execute(request).await?.error_for_status()?;
        Ok(())
    }
}

struct JournalReader {
    reader: BufReader<File>,
    position: u64,
}

impl JournalReader {
    async fn open(path: &Path, position: u64) -> Result<Self, Error> {
        let mut file = OpenOptions::new().read(true).open(path).await?;
        file.seek(SeekFrom::Start(position)).await?;
        Ok(Self {
            reader: BufReader::new(file),
            position,
        })
    }

    async fn read_line(&mut self, committed_extent: u64) -> Result<Vec<u8>, Error> {
        let mut line = Vec::new();
        while self.position < committed_extent {
            let available = self.reader.fill_buf().await?;
            if available.is_empty() {
                return Err(Error::Config(
                    "journal is shorter than its committed extent".into(),
                ));
            }
            let limit = available
                .len()
                .min((committed_extent - self.position) as usize);
            let newline = available[..limit].iter().position(|byte| *byte == b'\n');
            let consumed = newline.map_or(limit, |index| index + 1);
            line.extend_from_slice(&available[..consumed]);
            self.reader.consume(consumed);
            self.position += consumed as u64;
            if newline.is_some() {
                return Ok(line);
            }
        }
        Err(Error::Config(
            "committed journal extent ends inside a JSONL record".into(),
        ))
    }
}

async fn run_projector(
    journal_path: PathBuf,
    cursor_path: PathBuf,
    cursor: u64,
    mut committed: watch::Receiver<JournalState>,
    clickhouse: ClickHouseWriter,
    batch_rows: usize,
    batch_bytes: usize,
    flush_interval: Duration,
    retry_initial: Duration,
    retry_max: Duration,
    max_attempts: usize,
    metrics: Metrics,
) -> Result<(), Error> {
    let mut reader = JournalReader::open(&journal_path, cursor).await?;
    let mut batch = ClickHouseBatch::new(batch_rows, batch_bytes);
    let mut state = *committed.borrow_and_update();
    let mut schema_ready = false;

    loop {
        while reader.position < state.extent {
            let source_cursor = reader.position;
            let journal_line = reader.read_line(state.extent).await?;
            let event: PersistedEvent = match serde_json::from_slice(&journal_line) {
                Ok(event) => event,
                Err(error) => {
                    // Flush any pending healthy batch before skipping the poison record.
                    project_batch(
                        &clickhouse,
                        &cursor_path,
                        &mut batch,
                        &mut schema_ready,
                        retry_initial,
                        retry_max,
                        max_attempts,
                        &metrics,
                    )
                    .await?;
                    let error_text = format!("invalid journal event: {error}");
                    let payload = payload_snippet_bytes(&journal_line);
                    let mut delay = retry_initial;
                    loop {
                        match poison_skip_record(
                            &clickhouse,
                            &cursor_path,
                            &mut schema_ready,
                            source_cursor,
                            reader.position,
                            error_text.clone(),
                            payload.clone(),
                            retry_initial,
                            retry_max,
                            max_attempts,
                            &metrics,
                        )
                        .await
                        {
                            Ok(()) => break,
                            Err(dead_letter_error) => {
                                eprintln!(
                                    "okx ClickHouse poison-skip deferred for corrupt journal \
                                     record at {source_cursor}: {dead_letter_error}"
                                );
                                sleep(delay).await;
                                delay = delay.saturating_mul(2).min(retry_max);
                            }
                        }
                    }
                    continue;
                }
            };
            let source_event_id = format!("journal-offset-{}", reader.position);
            let projected = project_event(&event, &source_event_id);
            let projection_count = projected.len();
            for (index, projection) in projected.into_iter().enumerate() {
                let projection_bytes = projection.row.len().saturating_add(1);
                if batch.would_exceed(1, projection_bytes) {
                    project_batch(
                        &clickhouse,
                        &cursor_path,
                        &mut batch,
                        &mut schema_ready,
                        retry_initial,
                        retry_max,
                        max_attempts,
                        &metrics,
                    )
                    .await?;
                }

                let completes_source = index + 1 == projection_count;
                let safe_cursor = if completes_source {
                    reader.position
                } else {
                    source_cursor
                };
                batch.push(projection, source_cursor, safe_cursor);
                if batch.is_full() {
                    project_batch(
                        &clickhouse,
                        &cursor_path,
                        &mut batch,
                        &mut schema_ready,
                        retry_initial,
                        retry_max,
                        max_attempts,
                        &metrics,
                    )
                    .await?;
                }
            }
        }

        if state.closed {
            project_batch(
                &clickhouse,
                &cursor_path,
                &mut batch,
                &mut schema_ready,
                retry_initial,
                retry_max,
                max_attempts,
                &metrics,
            )
            .await?;
            persist_cursor(&cursor_path, reader.position).await?;
            metrics.set_projector_cursor_bytes(reader.position);
            return Ok(());
        }

        if let Some(started_at) = batch.started_at {
            tokio::select! {
                changed = committed.changed() => {
                    changed.map_err(|_| Error::Config("journal task ended without closing committed state".into()))?;
                    state = *committed.borrow_and_update();
                }
                _ = sleep_until(started_at + flush_interval) => {
                    project_batch(
                        &clickhouse,
                        &cursor_path,
                        &mut batch,
                        &mut schema_ready,
                        retry_initial,
                        retry_max,
                        max_attempts,
                        &metrics,
                    ).await?;
                }
            }
        } else {
            committed.changed().await.map_err(|_| {
                Error::Config("journal task ended without closing committed state".into())
            })?;
            state = *committed.borrow_and_update();
        }
    }
}

async fn project_batch(
    clickhouse: &ClickHouseWriter,
    cursor_path: &Path,
    batch: &mut ClickHouseBatch,
    schema_ready: &mut bool,
    retry_initial: Duration,
    retry_max: Duration,
    max_attempts: usize,
    metrics: &Metrics,
) -> Result<(), Error> {
    if batch.is_empty() {
        return Ok(());
    }

    let rows = batch.rows as u64;
    let bytes = batch.bytes as u64;
    let start_cursor = batch.start_cursor;
    let end_cursor = batch.end_cursor;
    let payload = batch_payload_snippet(&batch.tables, rows, bytes);
    let started_at = Instant::now();
    let requests = std::mem::take(&mut batch.tables)
        .into_iter()
        .map(|(table, body)| clickhouse.request(table, body))
        .collect::<Result<Vec<_>, _>>()?;
    let mut delay = retry_initial;
    let mut attempts = 0usize;
    loop {
        let result = if *schema_ready {
            send_all(clickhouse, &requests).await
        } else {
            match clickhouse.ensure_schema().await {
                Ok(()) => {
                    *schema_ready = true;
                    send_all(clickhouse, &requests).await
                }
                Err(error) => Err(error),
            }
        };

        match result {
            Ok(()) => break,
            Err(error) => {
                attempts = attempts.saturating_add(1);
                metrics
                    .inner
                    .clickhouse_retries_total
                    .fetch_add(1, Ordering::Relaxed);
                *schema_ready = false;
                let error_text = error.to_string();
                if attempts >= max_attempts {
                    match poison_skip_batch(
                        clickhouse,
                        cursor_path,
                        schema_ready,
                        start_cursor,
                        end_cursor,
                        error_text,
                        payload.clone(),
                        retry_initial,
                        retry_max,
                        max_attempts,
                        metrics,
                    )
                    .await
                    {
                        Ok(()) => {
                            batch.clear();
                            return Ok(());
                        }
                        Err(dead_letter_error) => {
                            eprintln!(
                                "okx ClickHouse poison-skip deferred; dead letter not durable yet \
                                 (offset {start_cursor}..{end_cursor}): {dead_letter_error}"
                            );
                        }
                    }
                }
                sleep(delay).await;
                delay = delay.saturating_mul(2).min(retry_max);
            }
        }
    }

    metrics
        .inner
        .clickhouse_batch_rows
        .store(rows, Ordering::Relaxed);
    metrics
        .inner
        .clickhouse_batch_bytes
        .store(bytes, Ordering::Relaxed);
    metrics.inner.clickhouse_batch_latency_ms.store(
        started_at.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
        Ordering::Relaxed,
    );
    // Mirror the JSONL byte cursor into ClickHouse for ops parity with
    // hip3/deribit. The local cursor file remains authoritative for resume.
    acknowledge_projection(
        clickhouse,
        cursor_path,
        schema_ready,
        end_cursor,
        retry_initial,
        retry_max,
        max_attempts,
    )
    .await?;
    metrics.set_projector_cursor_bytes(end_cursor);
    batch.clear();
    Ok(())
}

fn batch_payload_snippet(
    tables: &BTreeMap<&'static str, Vec<u8>>,
    rows: u64,
    bytes: u64,
) -> String {
    let mut hasher = DefaultHasher::new();
    for (table, body) in tables {
        table.hash(&mut hasher);
        body.hash(&mut hasher);
    }
    let tables = tables.keys().copied().collect::<Vec<_>>().join(",");
    format!(
        "tables={tables}; rows={rows}; bytes={bytes}; digest={:016x}",
        hasher.finish()
    )
}

fn payload_snippet_bytes(bytes: &[u8]) -> String {
    const MAX: usize = 256;
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    let preview = if bytes.len() <= MAX {
        String::from_utf8_lossy(bytes).into_owned()
    } else {
        format!(
            "{}…(+{} bytes)",
            String::from_utf8_lossy(&bytes[..MAX]),
            bytes.len() - MAX
        )
    };
    format!("digest={:016x}; preview={preview}", hasher.finish())
}

async fn poison_skip_batch(
    clickhouse: &ClickHouseWriter,
    cursor_path: &Path,
    schema_ready: &mut bool,
    start_cursor: u64,
    end_cursor: u64,
    error: String,
    payload: String,
    retry_initial: Duration,
    retry_max: Duration,
    max_attempts: usize,
    metrics: &Metrics,
) -> Result<(), Error> {
    let event_id = format!("journal-offset-{end_cursor}");
    insert_dead_letter(
        clickhouse,
        schema_ready,
        start_cursor,
        &event_id,
        &error,
        &payload,
        retry_initial,
        retry_max,
        max_attempts,
    )
    .await?;
    acknowledge_projection(
        clickhouse,
        cursor_path,
        schema_ready,
        end_cursor,
        retry_initial,
        retry_max,
        max_attempts,
    )
    .await?;
    metrics.set_projector_cursor_bytes(end_cursor);
    metrics
        .inner
        .clickhouse_dead_letters_total
        .fetch_add(1, Ordering::Relaxed);
    eprintln!(
        "okx ClickHouse poison-skip: dead-lettered batch offset {start_cursor}..{end_cursor} \
         event_id={event_id} error={error}"
    );
    Ok(())
}

async fn poison_skip_record(
    clickhouse: &ClickHouseWriter,
    cursor_path: &Path,
    schema_ready: &mut bool,
    start_cursor: u64,
    end_cursor: u64,
    error: String,
    payload: String,
    retry_initial: Duration,
    retry_max: Duration,
    max_attempts: usize,
    metrics: &Metrics,
) -> Result<(), Error> {
    poison_skip_batch(
        clickhouse,
        cursor_path,
        schema_ready,
        start_cursor,
        end_cursor,
        error,
        payload,
        retry_initial,
        retry_max,
        max_attempts,
        metrics,
    )
    .await
}

async fn insert_dead_letter(
    clickhouse: &ClickHouseWriter,
    schema_ready: &mut bool,
    offset: u64,
    event_id: &str,
    error: &str,
    payload: &str,
    retry_initial: Duration,
    retry_max: Duration,
    max_attempts: usize,
) -> Result<(), Error> {
    let row = serde_json::json!({
        "event_id": event_id,
        "stream": "okx-feed",
        "day": 0,
        "offset": offset,
        "error": error,
        "payload": payload,
        "failed_at_ms": now_ms(),
    });
    let body = format!("{row}\n").into_bytes();
    let request = clickhouse.request("journal_dead_letters", body)?;
    send_with_retry(
        clickhouse,
        schema_ready,
        &request,
        retry_initial,
        retry_max,
        max_attempts,
    )
    .await
}

async fn acknowledge_projection(
    clickhouse: &ClickHouseWriter,
    cursor_path: &Path,
    schema_ready: &mut bool,
    end_cursor: u64,
    retry_initial: Duration,
    retry_max: Duration,
    max_attempts: usize,
) -> Result<(), Error> {
    let checkpoint = serde_json::json!({
        "stream": "okx-feed",
        "day": 0,
        "offset": end_cursor,
        "event_id": format!("journal-offset-{end_cursor}"),
        "updated_at_ms": now_ms(),
    });
    let checkpoint_body = format!("{checkpoint}\n").into_bytes();
    let checkpoint_request = clickhouse.request("journal_checkpoints", checkpoint_body)?;
    send_with_retry(
        clickhouse,
        schema_ready,
        &checkpoint_request,
        retry_initial,
        retry_max,
        max_attempts,
    )
    .await?;
    persist_cursor(cursor_path, end_cursor).await
}

async fn send_with_retry(
    clickhouse: &ClickHouseWriter,
    schema_ready: &mut bool,
    request: &Request,
    retry_initial: Duration,
    retry_max: Duration,
    max_attempts: usize,
) -> Result<(), Error> {
    let mut delay = retry_initial;
    let mut attempts = 0usize;
    let mut last_error = None;
    while attempts < max_attempts {
        attempts = attempts.saturating_add(1);
        let result = if *schema_ready {
            clickhouse.send(request).await
        } else {
            match clickhouse.ensure_schema().await {
                Ok(()) => {
                    *schema_ready = true;
                    clickhouse.send(request).await
                }
                Err(error) => Err(error),
            }
        };
        match result {
            Ok(()) => return Ok(()),
            Err(error) => {
                *schema_ready = false;
                last_error = Some(error);
                if attempts >= max_attempts {
                    break;
                }
                sleep(delay).await;
                delay = delay.saturating_mul(2).min(retry_max);
            }
        }
    }
    Err(last_error.unwrap_or_else(|| {
        Error::Config("ClickHouse request failed without an error".into())
    }))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

async fn send_all(clickhouse: &ClickHouseWriter, requests: &[Request]) -> Result<(), Error> {
    for request in requests {
        clickhouse.send(request).await?;
    }
    Ok(())
}

async fn persist_cursor(path: &Path, cursor: u64) -> Result<(), Error> {
    let mut temp_name: OsString = path
        .file_name()
        .ok_or_else(|| Error::Config("ClickHouse cursor path has no file name".into()))?
        .to_os_string();
    temp_name.push(".tmp");
    let temp_path = path.with_file_name(temp_name);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temp_path)
        .await?;
    file.write_all(cursor.to_string().as_bytes()).await?;
    file.write_all(b"\n").await?;
    file.flush().await?;
    file.sync_all().await?;
    drop(file);
    tokio::fs::rename(&temp_path, path).await?;
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        File::open(parent).await?.sync_all().await?;
    }
    Ok(())
}

async fn join_result(name: &str, task: JoinHandle<Result<(), Error>>) -> Result<(), Error> {
    flatten_join(name, task.await)
}

fn flatten_join(
    name: &str,
    result: Result<Result<(), Error>, tokio::task::JoinError>,
) -> Result<(), Error> {
    result.unwrap_or_else(|error| Err(Error::Config(format!("{name} task failed: {error}"))))
}

async fn join_aborted(task: JoinHandle<Result<(), Error>>) {
    let _ = task.await;
}

#[cfg(test)]
mod tests {
    use std::future::{poll_fn, Future};
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::Poll;

    use super::{Metrics, Runtime, Settings};
    use crate::{ClickHouseConfig, Event};
    use serde_json::{json, Value};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::time::{timeout, Duration};

    static NEXT_TEST_DIR: AtomicUsize = AtomicUsize::new(0);

    struct TestDir(std::path::PathBuf);

    impl TestDir {
        fn new() -> Self {
            let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("okx-persistence-{}-{id}", std::process::id()));
            std::fs::create_dir_all(&path).expect("create test directory");
            Self(path)
        }

        fn join(&self, name: &str) -> std::path::PathBuf {
            self.0.join(name)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn event(kind: &str, received_at_ms: u64) -> Event {
        Event {
            kind: kind.into(),
            symbol: "BTC-USDT".into(),
            data: json!([{"px":"123.4"}]),
            received_at_ms,
            received_at: std::time::Instant::now(),
        }
    }

    fn typed_event(kind: &str, data: Value, received_at_ms: u64) -> Event {
        Event {
            kind: kind.into(),
            symbol: "BTC-USDT".into(),
            data,
            received_at_ms,
            received_at: std::time::Instant::now(),
        }
    }

    fn inserted_rows(server: &TestServer, table: &str) -> Vec<Value> {
        server
            .inserts
            .lock()
            .expect("captured inserts")
            .iter()
            .filter(|insert| insert.table == table)
            .flat_map(|insert| insert.rows.clone())
            .collect()
    }

    fn settings(dir: &TestDir, clickhouse: Option<ClickHouseConfig>) -> Settings {
        Settings {
            journal_path: dir.join("events.jsonl"),
            queue_capacity: 2,
            journal_flush_bytes: 128,
            journal_flush_interval: Duration::from_millis(10),
            clickhouse,
            clickhouse_batch_rows: 2,
            clickhouse_batch_bytes: 4096,
            clickhouse_flush_interval: Duration::from_millis(10),
            clickhouse_cursor_path: dir.join("clickhouse.cursor"),
            clickhouse_retry_initial: Duration::from_millis(5),
            clickhouse_retry_max: Duration::from_millis(20),
            // High enough that existing retry/recovery tests are not poisoned mid-outage.
            clickhouse_max_attempts: 10_000,
        }
    }

    async fn journal_kinds(path: &std::path::Path) -> Vec<String> {
        let contents = tokio::fs::read(path).await.expect("read journal");
        contents
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| {
                serde_json::from_slice::<Value>(line).expect("valid JSONL")["kind"]
                    .as_str()
                    .expect("kind string")
                    .to_owned()
            })
            .collect()
    }

    #[derive(Clone, Debug)]
    struct CapturedInsert {
        table: String,
        rows: Vec<Value>,
        bytes: usize,
    }

    struct TestServer {
        address: SocketAddr,
        accepted: Arc<Mutex<Vec<String>>>,
        inserts: Arc<Mutex<Vec<CapturedInsert>>>,
        schema_requests: Arc<Mutex<Vec<String>>>,
        attempted_tables: Arc<Mutex<Vec<String>>>,
        blocked_table: Arc<Mutex<Option<String>>>,
        insert_attempts: Arc<AtomicUsize>,
        inserts_enabled: Arc<AtomicBool>,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<()>,
    }

    impl TestServer {
        async fn start(fail_inserts: usize, fail_schema: bool) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind test server");
            let address = listener.local_addr().expect("test server address");
            let accepted = Arc::new(Mutex::new(Vec::new()));
            let inserts = Arc::new(Mutex::new(Vec::new()));
            let schema_requests = Arc::new(Mutex::new(Vec::new()));
            let attempted_tables = Arc::new(Mutex::new(Vec::new()));
            let blocked_table = Arc::new(Mutex::new(None));
            let insert_attempts = Arc::new(AtomicUsize::new(0));
            let inserts_enabled = Arc::new(AtomicBool::new(true));
            let (stop, mut stopped) = oneshot::channel();
            let task_accepted = accepted.clone();
            let task_inserts = inserts.clone();
            let task_schema_requests = schema_requests.clone();
            let task_attempted_tables = attempted_tables.clone();
            let task_blocked_table = blocked_table.clone();
            let task_attempts = insert_attempts.clone();
            let task_inserts_enabled = inserts_enabled.clone();
            let task = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut stopped => return,
                        connection = listener.accept() => {
                            let (stream, _) = connection.expect("accept request");
                            serve_request(
                                stream,
                                &task_accepted,
                                &task_inserts,
                                &task_schema_requests,
                                &task_attempted_tables,
                                &task_blocked_table,
                                &task_attempts,
                                &task_inserts_enabled,
                                fail_inserts,
                                fail_schema,
                            ).await;
                        }
                    }
                }
            });
            Self {
                address,
                accepted,
                inserts,
                schema_requests,
                attempted_tables,
                blocked_table,
                insert_attempts,
                inserts_enabled,
                stop,
                task,
            }
        }

        fn config(&self) -> ClickHouseConfig {
            ClickHouseConfig {
                host: self.address.ip().to_string(),
                port: self.address.port(),
                database: "test".into(),
                user: "default".into(),
                password: String::new(),
            }
        }

        async fn stop(self) {
            let _ = self.stop.send(());
            self.task.await.expect("join test server");
        }
    }

    async fn serve_request(
        mut stream: TcpStream,
        accepted: &Mutex<Vec<String>>,
        inserts: &Mutex<Vec<CapturedInsert>>,
        schema_requests: &Mutex<Vec<String>>,
        attempted_tables: &Mutex<Vec<String>>,
        blocked_table: &Mutex<Option<String>>,
        insert_attempts: &AtomicUsize,
        inserts_enabled: &AtomicBool,
        fail_inserts: usize,
        fail_schema: bool,
    ) {
        let mut request = Vec::new();
        let header_end = loop {
            let mut buffer = [0u8; 4096];
            let read = stream.read(&mut buffer).await.expect("read request");
            assert_ne!(read, 0, "complete HTTP request");
            request.extend_from_slice(&buffer[..read]);
            if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break index + 4;
            }
        };
        let headers = std::str::from_utf8(&request[..header_end]).expect("HTTP headers");
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().expect("content length"))
            })
            .unwrap_or(0);
        let table = headers.lines().next().and_then(|line| {
            [
                "book_snapshots",
                "feed_events",
                "feed_status",
                "instruments",
                "journal_checkpoints",
                "journal_dead_letters",
                "tickers",
                "trades",
            ]
            .into_iter()
            .find(|table| line.contains(table))
            .map(str::to_owned)
        });
        while request.len() - header_end < content_length {
            let mut buffer = [0u8; 4096];
            let read = stream.read(&mut buffer).await.expect("read request body");
            assert_ne!(read, 0, "complete HTTP body");
            request.extend_from_slice(&buffer[..read]);
        }

        let body = &request[header_end..header_end + content_length];
        if table.is_none() {
            schema_requests
                .lock()
                .expect("schema requests lock")
                .push(String::from_utf8(body.to_vec()).expect("schema UTF-8"));
        }

        let should_fail = if let Some(table) = &table {
            attempted_tables
                .lock()
                .expect("attempted tables lock")
                .push(table.clone());
            let attempt = insert_attempts.fetch_add(1, Ordering::SeqCst);
            let table_blocked =
                blocked_table.lock().expect("blocked table lock").as_deref() == Some(table);
            attempt < fail_inserts || !inserts_enabled.load(Ordering::SeqCst) || table_blocked
        } else {
            fail_schema
        };
        if let Some(table) = table.filter(|_| !should_fail) {
            let body = body;
            let rows = body
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice(line).expect("JSONEachRow"))
                .collect::<Vec<Value>>();
            if table == "feed_events" {
                accepted.lock().expect("accepted rows lock").extend(
                    rows.iter()
                        .filter_map(|row| row["event"].as_str().map(str::to_owned)),
                );
            }
            inserts
                .lock()
                .expect("captured inserts lock")
                .push(CapturedInsert {
                    table,
                    rows,
                    bytes: body.len(),
                });
        }
        let status = if should_fail {
            "503 Service Unavailable"
        } else {
            "200 OK"
        };
        stream
            .write_all(
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .expect("write response");
    }

    #[tokio::test]
    async fn shutdown_drains_accepted_events_in_order() {
        let dir = TestDir::new();
        let runtime = Runtime::start(settings(&dir, None), reqwest::Client::new())
            .await
            .expect("start persistence");
        let sink = runtime.sink();
        for index in 0..20 {
            sink.submit(event(&format!("event-{index}"), index))
                .await
                .expect("accept event");
        }
        runtime.shutdown().await.expect("shutdown persistence");

        let expected = (0..20)
            .map(|index| format!("event-{index}"))
            .collect::<Vec<_>>();
        assert_eq!(journal_kinds(&dir.join("events.jsonl")).await, expected);
        assert!(sink.submit(event("late", 21)).await.is_err());
    }

    #[tokio::test]
    async fn clickhouse_disabled_journal_keeps_flat_four_field_schema() {
        let dir = TestDir::new();
        let runtime = Runtime::start(settings(&dir, None), reqwest::Client::new())
            .await
            .expect("start persistence");
        runtime
            .sink()
            .submit(typed_event(
                "instrument",
                json!({"instId":"BTC-USDT","instType":"SPOT","state":"live"}),
                42,
            ))
            .await
            .expect("journal instrument");
        runtime.shutdown().await.expect("shutdown persistence");

        let contents = tokio::fs::read(dir.join("events.jsonl"))
            .await
            .expect("read journal");
        let row: serde_json::Map<String, Value> =
            serde_json::from_slice(contents.strip_suffix(b"\n").expect("newline"))
                .expect("flat journal object");
        assert_eq!(
            row.keys()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>(),
            ["data", "kind", "received_at_ms", "symbol"]
                .into_iter()
                .map(str::to_owned)
                .collect()
        );
        assert_eq!(row["kind"], "instrument");
        assert_eq!(row["data"]["state"], "live");
    }

    #[tokio::test]
    async fn routes_raw_and_typed_rows_with_cursor_derived_source_ids() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        let mut test_settings = settings(&dir, Some(server.config()));
        test_settings.journal_flush_bytes = 1024 * 1024;
        test_settings.journal_flush_interval = Duration::from_secs(60);
        test_settings.clickhouse_batch_rows = 100;
        test_settings.clickhouse_batch_bytes = 1024 * 1024;
        test_settings.clickhouse_flush_interval = Duration::from_secs(60);
        let runtime = Runtime::start(test_settings, reqwest::Client::new())
            .await
            .expect("start persistence");
        let metrics = runtime.metrics();
        let sink = runtime.sink();
        sink.submit(typed_event(
            "tickers",
            json!([{"instId":"BTC-USDT","instType":"SPOT","ts":"1000","last":"1"}]),
            11,
        ))
        .await
        .expect("ticker");
        sink.submit(typed_event(
            "trades",
            json!([{"instId":"BTC-USDT","ts":"1001","tradeId":"t1","px":"1","sz":"2","side":"buy"}]),
            12,
        ))
        .await
        .expect("trade");
        sink.submit(typed_event(
            "books",
            json!([{"instId":"BTC-USDT","ts":"1002","action":"snapshot","bids":[["1","2"]],"asks":[["3","4"]],"seqId":"8","prevSeqId":"7"}]),
            13,
        ))
        .await
        .expect("book");
        sink.submit(typed_event(
            "instrument",
            json!({"instId":"BTC-USDT","instType":"SPOT","state":"live","tickSz":"0.1","lotSz":"0.01","minSz":"0.01"}),
            14,
        ))
        .await
        .expect("instrument");
        runtime.shutdown().await.expect("project all tables");
        let schema_requests = server
            .schema_requests
            .lock()
            .expect("schema requests")
            .clone();
        assert_eq!(schema_requests.len(), 11);
        assert!(schema_requests[0].contains("CREATE DATABASE IF NOT EXISTS `test`"));
        assert!(schema_requests
            .iter()
            .any(|statement| statement.contains("ADD COLUMN IF NOT EXISTS event_id")));
        assert!(schema_requests
            .iter()
            .any(|statement| statement.contains("ADD COLUMN IF NOT EXISTS source")));
        assert!(schema_requests
            .iter()
            .any(|statement| statement.contains("CREATE TABLE IF NOT EXISTS `test`.`feed_status`")));
        assert!(schema_requests.iter().any(|statement| {
            statement.contains("CREATE TABLE IF NOT EXISTS `test`.`journal_checkpoints`")
        }));
        assert!(schema_requests.iter().any(|statement| {
            statement.contains("CREATE TABLE IF NOT EXISTS `test`.`journal_dead_letters`")
        }));
        assert!(schema_requests
            .iter()
            .all(|statement| !statement.trim_end().ends_with(';')));

        let table_order = server
            .inserts
            .lock()
            .expect("captured inserts")
            .iter()
            .map(|insert| insert.table.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            table_order,
            [
                "book_snapshots",
                "feed_events",
                "instruments",
                "tickers",
                "trades",
                "journal_checkpoints"
            ]
        );
        for table in ["book_snapshots", "instruments", "tickers", "trades"] {
            assert_eq!(inserted_rows(&server, table).len(), 1, "{table}");
        }
        assert_eq!(inserted_rows(&server, "feed_events").len(), 4);
        assert_eq!(inserted_rows(&server, "journal_checkpoints").len(), 1);
        let captured_bytes = server
            .inserts
            .lock()
            .expect("captured inserts")
            .iter()
            .filter(|insert| insert.table != "journal_checkpoints")
            .map(|insert| insert.bytes)
            .sum::<usize>();
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.clickhouse_batch_rows, 8);
        assert_eq!(snapshot.clickhouse_batch_bytes, captured_bytes as u64);

        let journal = tokio::fs::read(dir.join("events.jsonl"))
            .await
            .expect("read journal");
        let mut ending_offset = 0usize;
        let expected_ids = journal
            .split_inclusive(|byte| *byte == b'\n')
            .map(|line| {
                ending_offset += line.len();
                format!("journal-offset-{ending_offset}")
            })
            .collect::<Vec<_>>();
        let raw_ids = inserted_rows(&server, "feed_events")
            .into_iter()
            .map(|row| row["event_id"].as_str().expect("raw event id").to_owned())
            .collect::<Vec<_>>();
        assert_eq!(raw_ids, expected_ids);
        for (table, expected_index) in [
            ("tickers", 0usize),
            ("trades", 1),
            ("book_snapshots", 2),
            ("instruments", 3),
        ] {
            let rows = inserted_rows(&server, table);
            assert_eq!(rows[0]["source_event_id"], expected_ids[expected_index]);
        }
        server.stop().await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn saturated_journal_sink_waits_then_shutdown_drains_every_accepted_event() {
        let dir = TestDir::new();
        let mut test_settings = settings(&dir, None);
        test_settings.queue_capacity = 1;
        assert!(test_settings.clickhouse.is_none());

        // On a current-thread runtime, the spawned journal task cannot consume until this
        // test yields. Fill the sole queue slot, then poll the next submission in place.
        let runtime = Runtime::start(test_settings, reqwest::Client::new())
            .await
            .expect("start persistence");
        let sink = runtime.sink();
        let metrics = runtime.metrics();
        sink.submit(event("first", 1))
            .await
            .expect("accept first event");

        let later_sink = sink.clone();
        let mut later_submit = Box::pin(later_sink.submit(event("second", 2)));
        poll_fn(|context| match later_submit.as_mut().poll(context) {
            Poll::Pending => Poll::Ready(()),
            Poll::Ready(_) => panic!("submission completed while the bounded queue was full"),
        })
        .await;
        let saturated = metrics.snapshot();
        assert_eq!(saturated.journal_queue_len, 1);
        assert_eq!(saturated.persistence_accepted_total, 1);
        assert_eq!(saturated.persistence_backpressure_total, 1);

        // Awaiting releases the scheduling barrier: the journal consumes the first event,
        // making capacity for the still-pending second submission without dropping it.
        later_submit.await.expect("accept waiting event");
        sink.submit(event("third", 3))
            .await
            .expect("accept third event");

        runtime.shutdown().await.expect("shutdown persistence");
        assert!(sink.submit(event("late", 4)).await.is_err());
        let stopped = metrics.snapshot();
        assert_eq!(stopped.persistence_accepted_total, 3);
        assert!(stopped.persistence_backpressure_total >= 1);
        assert_eq!(stopped.persistence_errors_total, 1);
        assert!(!stopped.sink_open);
        assert_eq!(
            journal_kinds(&dir.join("events.jsonl")).await,
            ["first", "second", "third"]
        );
    }

    #[tokio::test]
    async fn restart_resumes_at_cursor_without_duplicate_projection() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        let first = Runtime::start(
            settings(&dir, Some(server.config())),
            reqwest::Client::new(),
        )
        .await
        .expect("start first runtime");
        let sink = first.sink();
        sink.submit(event("first", 1)).await.expect("first event");
        sink.submit(event("second", 2)).await.expect("second event");
        first.shutdown().await.expect("first shutdown");

        let second = Runtime::start(
            settings(&dir, Some(server.config())),
            reqwest::Client::new(),
        )
        .await
        .expect("start second runtime");
        second
            .sink()
            .submit(event("third", 3))
            .await
            .expect("third event");
        second.shutdown().await.expect("second shutdown");

        assert_eq!(
            *server.accepted.lock().expect("accepted rows"),
            ["first", "second", "third"]
        );
        let raw_event_ids = inserted_rows(&server, "feed_events")
            .into_iter()
            .map(|row| row["event_id"].as_str().expect("event id").to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(raw_event_ids.len(), 3);
        let journal_len = tokio::fs::metadata(dir.join("events.jsonl"))
            .await
            .expect("journal metadata")
            .len();
        let cursor = tokio::fs::read_to_string(dir.join("clickhouse.cursor"))
            .await
            .expect("cursor")
            .trim()
            .parse::<u64>()
            .expect("cursor offset");
        assert_eq!(cursor, journal_len);
        server.stop().await;
    }

    #[tokio::test]
    async fn one_source_event_is_chunked_before_exceeding_the_row_limit() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        let mut test_settings = settings(&dir, Some(server.config()));
        test_settings.clickhouse_batch_rows = 2;
        test_settings.clickhouse_batch_bytes = 1024 * 1024;
        let runtime = Runtime::start(test_settings, reqwest::Client::new())
            .await
            .expect("start persistence");
        runtime
            .sink()
            .submit(typed_event(
                "trades",
                json!([
                    {"instId":"BTC-USDT","ts":"1","tradeId":"a","px":"1","sz":"1","side":"buy"},
                    {"instId":"BTC-USDT","ts":"2","tradeId":"b","px":"2","sz":"1","side":"buy"},
                    {"instId":"BTC-USDT","ts":"3","tradeId":"c","px":"3","sz":"1","side":"buy"},
                    {"instId":"BTC-USDT","ts":"4","tradeId":"d","px":"4","sz":"1","side":"buy"},
                    {"instId":"BTC-USDT","ts":"5","tradeId":"e","px":"5","sz":"1","side":"buy"}
                ]),
                1,
            ))
            .await
            .expect("journal accepts trade burst");
        runtime.shutdown().await.expect("project every chunk");

        let inserts = server.inserts.lock().expect("captured inserts").clone();
        assert!(inserts.iter().all(|insert| insert.rows.len() <= 2));
        let trade_request_rows = inserts
            .iter()
            .filter(|insert| insert.table == "trades")
            .map(|insert| insert.rows.len())
            .collect::<Vec<_>>();
        assert_eq!(trade_request_rows, [1, 2, 2]);
        let trade_ids = inserted_rows(&server, "trades")
            .into_iter()
            .map(|row| row["event_id"].as_str().expect("event id").to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(trade_ids.len(), 5);
        server.stop().await;
    }

    #[tokio::test]
    async fn one_source_event_is_chunked_before_exceeding_the_aggregate_byte_limit() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        let source = typed_event(
            "trades",
            json!([
                {"instId":"BTC-USDT","ts":"1","tradeId":"aaaaaaaa","px":"1","sz":"1","side":"buy"},
                {"instId":"BTC-USDT","ts":"2","tradeId":"bbbbbbbb","px":"2","sz":"1","side":"buy"},
                {"instId":"BTC-USDT","ts":"3","tradeId":"cccccccc","px":"3","sz":"1","side":"buy"},
                {"instId":"BTC-USDT","ts":"4","tradeId":"dddddddd","px":"4","sz":"1","side":"buy"},
                {"instId":"BTC-USDT","ts":"5","tradeId":"eeeeeeee","px":"5","sz":"1","side":"buy"},
                {"instId":"BTC-USDT","ts":"6","tradeId":"ffffffff","px":"6","sz":"1","side":"buy"}
            ]),
            1,
        );
        let encoded = super::journal_line(&source).expect("encode journal event");
        let persisted: crate::ingest::PersistedEvent =
            serde_json::from_slice(&encoded).expect("decode persisted event");
        let projected = crate::projection::project_event(
            &persisted,
            &format!("journal-offset-{}", encoded.len()),
        );
        let row_bytes = projected
            .iter()
            .map(|row| row.row.len() + 1)
            .collect::<Vec<_>>();
        let max_bytes = row_bytes[0] - 1;
        assert!(row_bytes[1..].iter().sum::<usize>() > max_bytes);
        assert!(row_bytes[1..].iter().all(|bytes| *bytes <= max_bytes));

        let mut test_settings = settings(&dir, Some(server.config()));
        test_settings.clickhouse_batch_rows = 100;
        test_settings.clickhouse_batch_bytes = max_bytes;
        let runtime = Runtime::start(test_settings, reqwest::Client::new())
            .await
            .expect("start persistence");
        runtime
            .sink()
            .submit(source)
            .await
            .expect("journal accepts byte-heavy event");
        runtime.shutdown().await.expect("project every chunk");

        let inserts = server.inserts.lock().expect("captured inserts").clone();
        assert!(inserts
            .iter()
            .all(|insert| insert.bytes <= max_bytes || insert.rows.len() == 1));
        let oversize = inserts
            .iter()
            .filter(|insert| insert.bytes > max_bytes)
            .collect::<Vec<_>>();
        assert_eq!(oversize.len(), 1);
        assert_eq!(oversize[0].table, "feed_events");
        assert_eq!(oversize[0].rows.len(), 1);
        assert!(
            inserts
                .iter()
                .filter(|insert| insert.table == "trades")
                .count()
                >= 2
        );
        assert_eq!(inserted_rows(&server, "trades").len(), 6);
        server.stop().await;
    }

    #[tokio::test]
    async fn intermediate_chunk_failure_keeps_source_cursor_restart_safe() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        *server.blocked_table.lock().expect("blocked table lock") = Some("trades".into());
        let mut first_settings = settings(&dir, Some(server.config()));
        first_settings.clickhouse_batch_rows = 1;
        first_settings.clickhouse_batch_bytes = 1024 * 1024;
        let first = Runtime::start(first_settings, reqwest::Client::new())
            .await
            .expect("start first persistence runtime");
        first
            .sink()
            .submit(typed_event(
                "trades",
                json!([
                    {"instId":"BTC-USDT","ts":"1","tradeId":"a","px":"1","sz":"1","side":"buy"},
                    {"instId":"BTC-USDT","ts":"2","tradeId":"b","px":"2","sz":"1","side":"sell"},
                    {"instId":"BTC-USDT","ts":"3","tradeId":"c","px":"3","sz":"1","side":"buy"}
                ]),
                1,
            ))
            .await
            .expect("journal accepts trade burst");
        timeout(Duration::from_secs(2), async {
            loop {
                let raw_succeeded = !inserted_rows(&server, "feed_events").is_empty();
                let child_failed = server
                    .attempted_tables
                    .lock()
                    .expect("attempted tables")
                    .iter()
                    .any(|table| table == "trades");
                if raw_succeeded && child_failed {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("observe intermediate chunk failure");
        assert_eq!(
            tokio::fs::read_to_string(dir.join("clickhouse.cursor"))
                .await
                .expect("intermediate cursor")
                .trim(),
            "0"
        );
        assert_eq!(first.metrics().snapshot().projector_cursor_bytes, 0);

        first
            .projector_task
            .as_ref()
            .expect("projector task")
            .abort();
        assert!(first.shutdown().await.is_err());
        *server.blocked_table.lock().expect("blocked table lock") = None;

        let mut second_settings = settings(&dir, Some(server.config()));
        second_settings.clickhouse_batch_rows = 1;
        second_settings.clickhouse_batch_bytes = 1024 * 1024;
        let second = Runtime::start(second_settings, reqwest::Client::new())
            .await
            .expect("restart persistence");
        second
            .shutdown()
            .await
            .expect("replay complete source event");

        let raw_rows = inserted_rows(&server, "feed_events");
        assert_eq!(raw_rows.len(), 2);
        assert_eq!(raw_rows[0]["event_id"], raw_rows[1]["event_id"]);
        let trade_rows = inserted_rows(&server, "trades");
        assert_eq!(trade_rows.len(), 3);
        let trade_ids = trade_rows
            .iter()
            .map(|row| row["event_id"].as_str().expect("event id"))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(trade_ids.len(), 3);
        assert!(server
            .inserts
            .lock()
            .expect("captured inserts")
            .iter()
            .all(|insert| insert.rows.len() == 1));
        let journal_len = tokio::fs::metadata(dir.join("events.jsonl"))
            .await
            .expect("journal metadata")
            .len();
        let cursor = tokio::fs::read_to_string(dir.join("clickhouse.cursor"))
            .await
            .expect("final cursor")
            .trim()
            .parse::<u64>()
            .expect("cursor offset");
        assert_eq!(cursor, journal_len);
        server.stop().await;
    }

    #[tokio::test]
    async fn partial_table_failure_retries_the_entire_batch_before_cursor_advance() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        *server.blocked_table.lock().expect("blocked table lock") = Some("tickers".into());
        let runtime = Runtime::start(
            settings(&dir, Some(server.config())),
            reqwest::Client::new(),
        )
        .await
        .expect("start persistence");
        let metrics = runtime.metrics();
        runtime
            .sink()
            .submit(typed_event(
                "tickers",
                json!([{"instId":"BTC-USDT","ts":"1000","last":"1"}]),
                1,
            ))
            .await
            .expect("journal accepts ticker");
        timeout(Duration::from_secs(2), async {
            loop {
                let attempts = server
                    .attempted_tables
                    .lock()
                    .expect("attempted tables")
                    .clone();
                if attempts
                    .windows(2)
                    .any(|tables| tables == ["feed_events".to_owned(), "tickers".to_owned()])
                    && metrics.snapshot().clickhouse_retries_total > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("observe partial table failure");
        assert!(!dir.join("clickhouse.cursor").exists());
        assert_eq!(metrics.snapshot().projector_cursor_bytes, 0);

        *server.blocked_table.lock().expect("blocked table lock") = None;
        runtime.shutdown().await.expect("retry all tables");
        let attempts = server
            .attempted_tables
            .lock()
            .expect("attempted tables")
            .clone();
        assert!(attempts.len() >= 4);
        assert!(attempts
            .chunks_exact(2)
            .all(|tables| tables == ["feed_events", "tickers"]));
        let raw_rows = inserted_rows(&server, "feed_events");
        assert!(raw_rows.len() >= 2);
        assert!(raw_rows
            .iter()
            .all(|row| row["event_id"] == raw_rows[0]["event_id"]));
        assert_eq!(inserted_rows(&server, "tickers").len(), 1);
        let journal_len = tokio::fs::metadata(dir.join("events.jsonl"))
            .await
            .expect("journal metadata")
            .len();
        let cursor = tokio::fs::read_to_string(dir.join("clickhouse.cursor"))
            .await
            .expect("cursor");
        assert_eq!(
            cursor.trim().parse::<u64>().expect("cursor offset"),
            journal_len
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn temporary_clickhouse_outage_retries_without_advancing_failed_batch() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        server.inserts_enabled.store(false, Ordering::SeqCst);
        let runtime = Runtime::start(
            settings(&dir, Some(server.config())),
            reqwest::Client::new(),
        )
        .await
        .expect("start persistence");
        let metrics = runtime.metrics();
        runtime
            .sink()
            .submit(event("recovered", 1))
            .await
            .expect("journal accepts event");
        timeout(Duration::from_secs(2), async {
            while metrics.snapshot().clickhouse_retries_total == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("observe failed insert");
        assert!(!dir.join("clickhouse.cursor").exists());
        let failed = metrics.snapshot();
        assert!(failed.clickhouse_retries_total >= 1);
        assert!(failed.clickhouse_backlog_bytes > 0);
        assert_eq!(failed.projector_cursor_bytes, 0);
        server.inserts_enabled.store(true, Ordering::SeqCst);
        runtime.shutdown().await.expect("shutdown after recovery");
        let recovered = metrics.snapshot();
        assert_eq!(
            recovered.projector_cursor_bytes,
            recovered.committed_journal_bytes
        );
        assert_eq!(recovered.clickhouse_backlog_bytes, 0);
        assert_eq!(recovered.clickhouse_batch_rows, 1);
        assert!(recovered.clickhouse_batch_bytes > 0);

        assert!(server.insert_attempts.load(Ordering::SeqCst) >= 2);
        assert_eq!(
            *server.accepted.lock().expect("accepted rows"),
            ["recovered"]
        );
        let journal_len = tokio::fs::metadata(dir.join("events.jsonl"))
            .await
            .expect("journal metadata")
            .len();
        let cursor = tokio::fs::read_to_string(dir.join("clickhouse.cursor"))
            .await
            .expect("cursor")
            .trim()
            .parse::<u64>()
            .expect("cursor offset");
        assert_eq!(cursor, journal_len);
        server.stop().await;
    }

    #[tokio::test]
    async fn permanent_clickhouse_failure_does_not_block_journal_acceptance() {
        let dir = TestDir::new();
        let server = TestServer::start(usize::MAX, true).await;
        let runtime = Runtime::start(
            settings(&dir, Some(server.config())),
            reqwest::Client::new(),
        )
        .await
        .expect("start persistence");
        let sink = runtime.sink();
        timeout(Duration::from_secs(2), async {
            for index in 0..50 {
                sink.submit(event(&format!("event-{index}"), index))
                    .await
                    .expect("journal remains available");
            }
        })
        .await
        .expect("submissions are independent of ClickHouse");

        assert!(runtime.shutdown().await.is_err());
        assert_eq!(journal_kinds(&dir.join("events.jsonl")).await.len(), 50);
        assert!(!dir.join("clickhouse.cursor").exists());
        server.stop().await;
    }

    #[tokio::test]
    async fn exhausted_retries_dead_letter_and_advance_cursor_past_poison() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        *server.blocked_table.lock().expect("blocked table lock") = Some("feed_events".into());
        let mut test_settings = settings(&dir, Some(server.config()));
        test_settings.clickhouse_max_attempts = 2;
        test_settings.clickhouse_batch_rows = 10;
        let runtime = Runtime::start(test_settings, reqwest::Client::new())
            .await
            .expect("start persistence");
        let metrics = runtime.metrics();
        runtime
            .sink()
            .submit(typed_event(
                "tickers",
                json!([{"instId":"BTC-USDT","ts":"1000","last":"1"}]),
                1,
            ))
            .await
            .expect("journal accepts poison candidate");

        timeout(Duration::from_secs(2), async {
            loop {
                if metrics.snapshot().clickhouse_dead_letters_total >= 1
                    && dir.join("clickhouse.cursor").exists()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("poison-skip completes");

        let dead = inserted_rows(&server, "journal_dead_letters");
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0]["stream"], "okx-feed");
        assert_eq!(dead[0]["offset"], 0);
        assert!(dead[0]["error"].as_str().unwrap_or("").contains("error"));
        assert!(dead[0]["payload"].as_str().unwrap_or("").contains("tables="));
        assert_eq!(inserted_rows(&server, "feed_events").len(), 0);
        assert_eq!(inserted_rows(&server, "tickers").len(), 0);
        assert_eq!(metrics.snapshot().clickhouse_dead_letters_total, 1);
        assert!(metrics.snapshot().clickhouse_retries_total >= 2);

        let journal_len = tokio::fs::metadata(dir.join("events.jsonl"))
            .await
            .expect("journal metadata")
            .len();
        let cursor = tokio::fs::read_to_string(dir.join("clickhouse.cursor"))
            .await
            .expect("cursor")
            .trim()
            .parse::<u64>()
            .expect("cursor offset");
        assert_eq!(cursor, journal_len);
        assert_eq!(
            journal_kinds(&dir.join("events.jsonl")).await,
            ["tickers"]
        );

        *server.blocked_table.lock().expect("blocked table lock") = None;
        runtime
            .sink()
            .submit(typed_event(
                "tickers",
                json!([{"instId":"BTC-USDT","ts":"2000","last":"2"}]),
                2,
            ))
            .await
            .expect("journal accepts healthy event");
        runtime.shutdown().await.expect("project healthy follow-up");

        let raw = inserted_rows(&server, "feed_events");
        assert_eq!(raw.len(), 1);
        assert_eq!(raw[0]["event"], "tickers");
        assert!(raw[0]["payload"]
            .as_str()
            .unwrap_or("")
            .contains("\"last\":\"2\""));
        assert_eq!(inserted_rows(&server, "tickers").len(), 1);
        assert_eq!(inserted_rows(&server, "journal_dead_letters").len(), 1);
        assert_eq!(
            journal_kinds(&dir.join("events.jsonl")).await,
            ["tickers", "tickers"]
        );
        let final_len = tokio::fs::metadata(dir.join("events.jsonl"))
            .await
            .expect("journal metadata")
            .len();
        let final_cursor = tokio::fs::read_to_string(dir.join("clickhouse.cursor"))
            .await
            .expect("final cursor")
            .trim()
            .parse::<u64>()
            .expect("cursor offset");
        assert_eq!(final_cursor, final_len);
        assert_eq!(metrics.snapshot().clickhouse_backlog_bytes, 0);
        server.stop().await;
    }

    #[tokio::test]
    async fn corrupt_journal_record_is_dead_lettered_without_blocking_later_events() {
        let dir = TestDir::new();
        let server = TestServer::start(0, false).await;
        let mut test_settings = settings(&dir, Some(server.config()));
        test_settings.clickhouse_max_attempts = 3;
        // Seed a corrupt JSONL line ahead of a healthy event.
        tokio::fs::write(
            dir.join("events.jsonl"),
            b"{\"not\":\"a-persisted-event\"}\n",
        )
        .await
        .expect("seed corrupt journal");
        let runtime = Runtime::start(test_settings, reqwest::Client::new())
            .await
            .expect("start persistence");
        let metrics = runtime.metrics();
        runtime
            .sink()
            .submit(typed_event(
                "tickers",
                json!([{"instId":"ETH-USDT","ts":"9","last":"3"}]),
                9,
            ))
            .await
            .expect("journal accepts healthy event");

        timeout(Duration::from_secs(2), async {
            loop {
                if metrics.snapshot().clickhouse_dead_letters_total >= 1
                    && !inserted_rows(&server, "feed_events").is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("corrupt record skipped and healthy projected");

        runtime.shutdown().await.expect("shutdown after skip");
        let dead = inserted_rows(&server, "journal_dead_letters");
        assert_eq!(dead.len(), 1);
        assert!(dead[0]["error"]
            .as_str()
            .unwrap_or("")
            .contains("invalid journal event"));
        let raw = inserted_rows(&server, "feed_events");
        assert_eq!(raw.len(), 1);
        assert_eq!(raw[0]["event"], "tickers");
        server.stop().await;
    }

    #[test]
    fn atomic_metrics_snapshot_and_prometheus_output_are_stable() {
        let metrics = Metrics::default();
        let clone = metrics.clone();
        metrics
            .inner
            .journal_queue_capacity
            .store(10, Ordering::Relaxed);
        metrics.store_queue_state(10, 7);
        metrics
            .inner
            .persistence_accepted_total
            .fetch_add(4, Ordering::Relaxed);
        metrics
            .inner
            .persistence_backpressure_total
            .fetch_add(2, Ordering::Relaxed);
        metrics
            .inner
            .persistence_errors_total
            .fetch_add(1, Ordering::Relaxed);
        metrics
            .inner
            .clickhouse_enabled
            .store(true, Ordering::Relaxed);
        metrics.set_committed_journal_bytes(100);
        metrics.set_projector_cursor_bytes(40);
        metrics
            .inner
            .clickhouse_retries_total
            .fetch_add(3, Ordering::Relaxed);
        metrics
            .inner
            .clickhouse_dead_letters_total
            .fetch_add(1, Ordering::Relaxed);
        metrics
            .inner
            .clickhouse_batch_rows
            .store(12, Ordering::Relaxed);
        metrics
            .inner
            .clickhouse_batch_bytes
            .store(345, Ordering::Relaxed);
        metrics
            .inner
            .clickhouse_batch_latency_ms
            .store(8, Ordering::Relaxed);
        metrics.record_receive_to_publish_latency(7);
        metrics.record_receive_to_publish_latency(3);
        metrics.inner.sink_open.store(true, Ordering::Release);

        let snapshot = clone.snapshot();
        assert_eq!(snapshot.journal_queue_len, 3);
        assert_eq!(snapshot.journal_queue_capacity, 10);
        assert_eq!(snapshot.persistence_accepted_total, 4);
        assert_eq!(snapshot.persistence_backpressure_total, 2);
        assert_eq!(snapshot.persistence_errors_total, 1);
        assert_eq!(snapshot.committed_journal_bytes, 100);
        assert_eq!(snapshot.projector_cursor_bytes, 40);
        assert_eq!(snapshot.clickhouse_backlog_bytes, 60);
        assert_eq!(snapshot.clickhouse_retries_total, 3);
        assert_eq!(snapshot.clickhouse_dead_letters_total, 1);
        assert_eq!(snapshot.clickhouse_batch_rows, 12);
        assert_eq!(snapshot.clickhouse_batch_bytes, 345);
        assert_eq!(snapshot.clickhouse_batch_latency_ms, 8);
        assert_eq!(snapshot.receive_to_publish_latency_ms, 3);
        assert_eq!(snapshot.max_receive_to_publish_latency_ms, 7);
        assert!(snapshot.sink_open);

        let rendered = clone.render_prometheus();
        assert!(rendered.contains("okx_feed_journal_queue_len 3\n"));
        assert!(rendered.contains("okx_feed_persistence_accepted_total 4\n"));
        assert!(rendered.contains("okx_feed_clickhouse_backlog_bytes 60\n"));
        assert!(rendered.contains("okx_feed_clickhouse_dead_letters_total 1\n"));
        assert!(rendered.contains("okx_feed_max_receive_to_publish_latency_ms 7\n"));
    }

    #[tokio::test]
    async fn journal_transitions_update_authoritative_metrics() {
        let dir = TestDir::new();
        let runtime = Runtime::start(settings(&dir, None), reqwest::Client::new())
            .await
            .expect("start persistence");
        let metrics = runtime.metrics();
        runtime
            .sink()
            .submit(event("persisted", 1))
            .await
            .expect("submit event");
        assert_eq!(metrics.snapshot().persistence_accepted_total, 1);

        runtime.shutdown().await.expect("shutdown");
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.journal_queue_len, 0);
        assert!(snapshot.committed_journal_bytes > 0);
        assert_eq!(
            snapshot.projector_cursor_bytes,
            snapshot.committed_journal_bytes
        );
        assert_eq!(snapshot.clickhouse_backlog_bytes, 0);
        assert!(!snapshot.sink_open);
        assert!(!snapshot.journal_worker_failed);
        assert_eq!(snapshot.persistence_errors_total, 0);
    }
}
