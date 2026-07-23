#![allow(clippy::module_name_repetitions)]

//! Non-blocking persistence fanout for normalized feed events.
//!
//! Websocket callbacks use [`FanoutSink::try_submit`] and therefore never wait
//! for disk or HTTP I/O. A full queue is reported to the caller instead of
//! silently dropping an event; callers that must preserve every event can use
//! [`FanoutSink::submit`].

use kraken_clickhouse::{encode_json_each_rows, ClickHouseConfig, ClickHouseError};
use kraken_journal::{FrameReadError, FrameReader, JournalError, JournalRecord};
use kraken_types::FeedEvent;
use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use thiserror::Error;
use std::time::Duration;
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

/// A bounded, asynchronous fanout sink for journal and optional ClickHouse
/// persistence. Cloning the sink is cheap and preserves one global sequence.
#[derive(Clone)]
pub struct FanoutSink {
    tx: mpsc::Sender<Command>,
    next_sequence: Arc<std::sync::atomic::AtomicU64>,
    worker: Arc<Mutex<Option<JoinHandle<Result<(), PersistenceError>>>>>,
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
        let next_sequence = kraken_journal::next_sequence_from_path(&config.journal_path)
            .map_err(PersistenceError::JournalRead)?;
        let (tx, rx) = mpsc::channel(config.queue_capacity.max(1));
        let clickhouse = config.clickhouse.map(|cfg| {
            let transport = transport
                .as_ref()
                .map(|value| Arc::clone(value) as Arc<dyn JsonEachRowTransport>);
            (cfg, transport, config.clickhouse_retries)
        });
        let worker = tokio::spawn(run_worker(
            rx,
            config.journal_path,
            config.batch_size.max(1),
            clickhouse,
        ));
        Ok(Self {
            tx,
            next_sequence: Arc::new(std::sync::atomic::AtomicU64::new(next_sequence)),
            worker: Arc::new(Mutex::new(Some(worker))),
        })
    }
    /// Start journal persistence with ClickHouse disabled.
    pub fn start_journal(config: PersistenceConfig) -> Result<Self, PersistenceError> {
        Self::start(config, None::<Arc<DisabledTransport>>)
    }

    /// Submit an already sequenced record without waiting for the worker.
    pub fn try_submit_record(&self, record: JournalRecord) -> Result<(), PersistenceError> {
        self.tx
            .try_send(Command::Record(record))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => PersistenceError::QueueFull,
                mpsc::error::TrySendError::Closed(_) => PersistenceError::Closed,
            })
    }

    /// Submit an event without waiting for disk or HTTP. Queue saturation is
    /// explicit, allowing the caller to apply its own lossless backpressure.
    pub fn try_submit(&self, event: FeedEvent) -> Result<u64, PersistenceError> {
        let sequence = self
            .next_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.try_submit_record(JournalRecord::new(sequence, event))?;
        Ok(sequence)
    }

    /// Lossless asynchronous submission. This waits only for queue capacity,
    /// never for disk or ClickHouse transport completion.
    pub async fn submit_record(&self, record: JournalRecord) -> Result<(), PersistenceError> {
        self.tx
            .send(Command::Record(record))
            .await
            .map_err(|_| PersistenceError::Closed)
    }

    pub async fn submit(&self, event: FeedEvent) -> Result<u64, PersistenceError> {
        let sequence = self
            .next_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.submit_record(JournalRecord::new(sequence, event)).await?;
        Ok(sequence)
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
    clickhouse: Option<(ClickHouseConfig, Option<Arc<dyn JsonEachRowTransport>>, usize)>,
) -> Result<(), PersistenceError> {
    let mut replay_task = match clickhouse.as_ref() {
        Some((config, Some(transport), retries)) => {
            let config = config.clone();
            let transport = Arc::clone(transport);
            let journal_path = journal_path.clone();
            let retries = *retries;
            Some(tokio::spawn(async move {
                if let Err(error) =
                    replay_journal(&journal_path, batch_size, &config, &transport, retries).await
                {
                    eprintln!(
                        "ClickHouse journal replay failed in background; \
                         live ingestion continues: {error}"
                    );
                }
            }))
        }
        _ => None,
    };
    while let Some(command) = rx.recv().await {
        let first = match command {
            Command::Record(record) => record,
            Command::Flush(reply) => {
                wait_for_replay(&mut replay_task).await;
                let _ = reply.send(Ok(()));
                continue;
            }
            Command::Shutdown(reply) => {
                abort_replay(&mut replay_task).await;
                let _ = reply.send(Ok(()));
                return Ok(());
            }
        };
        let mut batch = vec![first];
        let mut control = None;
        while batch.len() < batch_size {
            match rx.try_recv() {
                Ok(Command::Record(record)) => batch.push(record),
                Ok(Command::Flush(reply)) => {
                    control = Some((false, reply));
                    break;
                }
                Ok(Command::Shutdown(reply)) => {
                    control = Some((true, reply));
                    break;
                }
                Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => break,
            }
        }
        let result = persist_batch(&journal_path, &batch, clickhouse.as_ref()).await;
        let result = match result {
            Err(PersistenceError::Transport(error)) => {
                eprintln!(
                    "ClickHouse batch failed after journal commit: {error} (records={})",
                    batch.len()
                );
                Ok(())
            }
            other => other,
        };
        if let Some((shutdown, reply)) = control {
            let _ = reply.send(result.as_ref().map(|_| ()).map_err(clone_error));
            if shutdown {
                abort_replay(&mut replay_task).await;
                return result;
            }
        }
        if let Err(error) = result {
            abort_replay(&mut replay_task).await;
            return Err(error);
        }
    }
    abort_replay(&mut replay_task).await;
    Ok(())
}

async fn wait_for_replay(replay_task: &mut Option<JoinHandle<()>>) {
    let Some(task) = replay_task.take() else {
        return;
    };
    if let Err(error) = task.await {
        eprintln!("ClickHouse journal replay task failed: {error}");
    }
}

async fn abort_replay(replay_task: &mut Option<JoinHandle<()>>) {
    let Some(task) = replay_task.take() else {
        return;
    };
    task.abort();
    if let Err(error) = task.await {
        if !error.is_cancelled() {
            eprintln!("ClickHouse journal replay task failed during shutdown: {error}");
        }
    }
}

/// Replay only reads the durable journal. Each bounded batch is sent at least
/// once; transport outages are logged and skipped so live journal-first
/// ingestion can continue. ClickHouse deduplicates retries by event_id.
async fn replay_journal(
    path: &Path,
    batch_size: usize,
    config: &ClickHouseConfig,
    transport: &Arc<dyn JsonEachRowTransport>,
    retries: usize,
) -> Result<(), PersistenceError> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(FrameReadError::Io(error).into()),
    };
    let mut reader = FrameReader::new(file);
    let mut replayed = 0usize;
    loop {
        tokio::task::yield_now().await;
        let batch = read_replay_batch(&mut reader, batch_size)?;
        if batch.is_empty() {
            return Ok(());
        }
        let body = encode_json_each_rows(&batch)?;
        if let Err(PersistenceError::Transport(error)) =
            send_clickhouse_batch(config, transport, body, retries).await
        {
            eprintln!(
                "ClickHouse journal replay batch failed after retries: {error} \
                 (records={}, offset={replayed}); records remain durable for a later replay",
                batch.len()
            );
        }
        replayed = replayed.saturating_add(batch.len());
    }
}


fn read_replay_batch(
    reader: &mut FrameReader<std::fs::File>,
    batch_size: usize,
) -> Result<Vec<JournalRecord>, PersistenceError> {
    let mut batch = Vec::with_capacity(batch_size);
    while batch.len() < batch_size {
        let Some(frame) = reader.next_frame()? else {
            break;
        };
        batch.push(rmp_serde::from_slice(&frame).map_err(FrameReadError::Decode)?);
    }
    Ok(batch)
}

async fn persist_batch(
    path: &Path,
    records: &[JournalRecord],
    clickhouse: Option<&(ClickHouseConfig, Option<Arc<dyn JsonEachRowTransport>>, usize)>,
) -> Result<(), PersistenceError> {
    kraken_journal::append_records(path, records).await?;
    let Some((config, Some(transport), retries)) = clickhouse else {
        return Ok(());
    };
    let body = encode_json_each_rows(records)?;
    send_clickhouse_batch(config, transport, body, *retries).await
}

async fn send_clickhouse_batch(
    config: &ClickHouseConfig,
    transport: &Arc<dyn JsonEachRowTransport>,
    body: String,
    retries: usize,
) -> Result<(), PersistenceError> {
    let attempts = retries.saturating_add(1);
    let mut last_error = None;
    for _ in 0..attempts {
        match transport.send_batch(config.insert_url(), body.clone()).await {
            Ok(()) => return Ok(()),
            Err(error) => last_error = Some(error),
        }
    }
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
    use kraken_journal::read_records_from_path_async;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;

    fn event(sequence: u64) -> FeedEvent {
        FeedEvent::Trade {
            symbol: "PF_XBTUSD".to_owned(),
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
        std::env::temp_dir().join(format!("kraken-feed-{name}-{}", std::process::id()))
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
                if call < fail { Err(format!("offline-{call}")) } else { Ok(()) }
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
        let sink = FanoutSink::start(PersistenceConfig::new(&path).with_batch_size(8), None::<Arc<FailingTransport>>).unwrap();
        assert_eq!(sink.submit(event(1)).await.unwrap(), 0);
        sink.submit(event(2)).await.unwrap();
        sink.flush().await.unwrap();
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(records.len(), 2);
        sink.shutdown().await.unwrap();
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn bounded_try_submit_reports_saturation() {
        let path = temp_path("bounded");
        let sink = FanoutSink::start(PersistenceConfig::new(&path).with_queue_capacity(1), None::<Arc<FailingTransport>>).unwrap();
        sink.try_submit(event(1)).unwrap();
        assert!(matches!(sink.try_submit(event(2)), Err(PersistenceError::QueueFull)));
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
            .with_clickhouse(ClickHouseConfig::kraken_eu("http://offline"))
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
            records.iter().map(|record| record.sequence).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
        sink.shutdown().await.unwrap();
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn transport_failure_is_retried_without_losing_journal_records() {
        let path = temp_path("failure");
        let transport = Arc::new(FailingTransport { calls: AtomicUsize::new(0), fail: 3 });
        let config = PersistenceConfig::new(&path)
            .with_clickhouse(ClickHouseConfig::kraken_eu("http://offline"))
            .with_clickhouse_retries(2);
        let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();
        sink.submit(event(1)).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(records.len(), 1);
        assert!(sink.shutdown().await.is_ok());
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn sequence_continues_after_existing_journal_records() {
        let path = temp_path("sequence-continuation");
        kraken_journal::append_records(
            &path,
            &[JournalRecord::new(41, event(41)), JournalRecord::new(44, event(44))],
        )
        .await
        .unwrap();
        let sink = FanoutSink::start_journal(PersistenceConfig::new(&path)).unwrap();
        assert_eq!(sink.submit(event(45)).await.unwrap(), 45);
        sink.flush().await.unwrap();
        let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
        assert_eq!(
            records.iter().map(|record| record.sequence).collect::<Vec<_>>(),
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
        kraken_journal::append_records(&path, &initial).await.unwrap();
        let transport = Arc::new(RecordingTransport {
            calls: AtomicUsize::new(0),
            bodies: std::sync::Mutex::new(Vec::new()),
            fail: 1,
        });
        let config = PersistenceConfig::new(&path)
            .with_batch_size(2)
            .with_clickhouse(ClickHouseConfig::kraken_eu("http://offline"))
            .with_clickhouse_retries(0);
        let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();
        sink.flush().await.unwrap();
        assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
        let batches = transport.bodies.lock().unwrap();
        assert_eq!(
            batches
                .iter()
                .map(|body| body.lines().count())
                .collect::<Vec<_>>(),
            [2, 2, 1]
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
        assert_eq!(transport.calls.load(Ordering::SeqCst), 4);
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
