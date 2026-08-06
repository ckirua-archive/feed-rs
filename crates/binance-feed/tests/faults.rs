use binance_feed::clickhouse::ClickHouseConfig;
use binance_feed::{
    persistence::{
        FanoutSink, JsonEachRowTransport, PersistenceConfig, PersistenceError, TransportFuture,
    },
    read_frame, DiscoveryError, DiscoveryFixtures, FeedCore, MetadataDiscovery, RestRequest,
    RestTransport,
};
use binance_types::journal::{append_records, read_records_from_path_async, JournalRecord};
use binance_types::{
    FeedEvent, MetadataSymbol, RegistrySnapshot, SymbolRegistry, WsConnectionStatus, WsStatus,
};
use serde_json::json;
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll, Waker},
};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, Notify},
};

type RestResult<'a> =
    Pin<Box<dyn Future<Output = Result<serde_json::Value, DiscoveryError>> + Send + 'a>>;

#[derive(Clone)]
struct FailingRest {
    error: DiscoveryError,
}

impl RestTransport for FailingRest {
    fn request<'a>(&'a self, _request: RestRequest) -> RestResult<'a> {
        let error = self.error.clone();
        Box::pin(async move { Err(error) })
    }
}

fn futures_registry() -> SymbolRegistry {
    SymbolRegistry::from_metadata([MetadataSymbol::future("BTCUSDT", "PERPETUAL")]).unwrap()
}

fn event(value: u64) -> FeedEvent {
    FeedEvent::Trade {
        symbol: "BTCUSDT".to_owned(),
        price: value as f64,
        quantity: 1.0,
        timestamp_ms: value,
    }
}

fn book(value: u64) -> FeedEvent {
    FeedEvent::Book {
        symbol: "BTCUSDT".to_owned(),
        bids: vec![(value as f64, 2.0)],
        asks: vec![(value as f64 + 1.0, 3.0)],
        timestamp_ms: value,
    }
}

fn registry(value: u64) -> FeedEvent {
    FeedEvent::SymbolsSnapshot {
        snapshot: RegistrySnapshot::default(),
        received_at_ms: value,
    }
}

fn status(value: u64) -> FeedEvent {
    FeedEvent::WsStatus(WsStatus {
        status: WsConnectionStatus::Connected,
        received_at_ms: value,
        detail: None,
    })
}

fn persistence_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("binance-feed-faults-{name}-{}", std::process::id()))
}

fn cursor_path(journal_path: &std::path::Path) -> PathBuf {
    let mut name = journal_path.file_name().unwrap().to_os_string();
    name.push(".clickhouse.cursor");
    journal_path.with_file_name(name)
}

async fn remove_persistence_files(journal_path: &std::path::Path) {
    let cursor = cursor_path(journal_path);
    let mut temp_name = cursor.file_name().unwrap().to_os_string();
    temp_name.push(".tmp");
    let _ = tokio::fs::remove_file(journal_path).await;
    let _ = tokio::fs::remove_file(&cursor).await;
    let _ = tokio::fs::remove_file(cursor.with_file_name(temp_name)).await;
}

struct BlockingTransport {
    calls: AtomicUsize,
    started: mpsc::Sender<usize>,
    release: Arc<Notify>,
}

impl JsonEachRowTransport for BlockingTransport {
    fn send_batch(&self, _endpoint: String, _body: String) -> TransportFuture {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let started = self.started.clone();
        let release = Arc::clone(&self.release);
        Box::pin(async move {
            let _ = started.send(call).await;
            if call == 0 {
                release.notified().await;
            }
            Ok(())
        })
    }
}

fn blocking_transport() -> (Arc<BlockingTransport>, mpsc::Receiver<usize>) {
    // Capacity must absorb feed_events + typed + journal_checkpoints sends for
    // in-flight batches while the test awaits other futures.
    let (started, started_rx) = mpsc::channel(32);
    (
        Arc::new(BlockingTransport {
            calls: AtomicUsize::new(0),
            started,
            release: Arc::new(Notify::new()),
        }),
        started_rx,
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CapturedRequest {
    endpoint: String,
    body: String,
}

struct CapturingTransport {
    calls: AtomicUsize,
    fail_on: Option<usize>,
    requests: Mutex<Vec<CapturedRequest>>,
}

impl CapturingTransport {
    fn new(fail_on: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            fail_on,
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<CapturedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl JsonEachRowTransport for CapturingTransport {
    fn send_batch(&self, endpoint: String, body: String) -> TransportFuture {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(CapturedRequest { endpoint, body });
        let fail = self.fail_on == Some(call);
        Box::pin(async move {
            if fail {
                Err(format!("injected failure at request {call}"))
            } else {
                Ok(())
            }
        })
    }
}

struct TypedGateTransport {
    fail_typed: AtomicBool,
    requests: Mutex<Vec<CapturedRequest>>,
}

impl TypedGateTransport {
    fn failing() -> Arc<Self> {
        Arc::new(Self {
            fail_typed: AtomicBool::new(true),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn allow_typed(&self) {
        self.fail_typed.store(false, Ordering::SeqCst);
    }

    fn requests(&self) -> Vec<CapturedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl JsonEachRowTransport for TypedGateTransport {
    fn send_batch(&self, endpoint: String, body: String) -> TransportFuture {
        let table = routed_table(&endpoint);
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(CapturedRequest { endpoint, body });
        let fail = !matches!(
            table,
            "feed_events" | "journal_checkpoints" | "journal_dead_letters"
        ) && self.fail_typed.load(Ordering::SeqCst);
        Box::pin(async move {
            if fail {
                Err(format!("injected typed-table failure for {table}"))
            } else {
                Ok(())
            }
        })
    }
}

fn routed_table(endpoint: &str) -> &'static str {
    for table in [
        "book_snapshots",
        "feed_events",
        "feed_status",
        "journal_checkpoints",
        "journal_dead_letters",
        "trades",
    ] {
        let encoded = format!("%60{table}%60");
        if endpoint.contains(&encoded) {
            return table;
        }
    }
    panic!("request did not route to a known table: {endpoint}");
}

#[test]
fn readiness_is_fail_closed_across_connection_and_subscription_faults() {
    let mut core = FeedCore::from_registry(futures_registry()).unwrap();
    assert_eq!(core.readiness(), binance_feed::Readiness::WaitingConnection);
    core.on_connected();
    assert_eq!(
        core.readiness(),
        binance_feed::Readiness::WaitingSubscriptions
    );
    core.acknowledge_all();
    assert!(core.is_ready());

    core.on_disconnected();
    assert_eq!(core.readiness(), binance_feed::Readiness::WaitingConnection);
    core.on_connected();
    assert_eq!(
        core.readiness(),
        binance_feed::Readiness::WaitingSubscriptions
    );
    core.acknowledge_all();
    core.set_metadata_ready(false);
    assert_eq!(core.readiness(), binance_feed::Readiness::WaitingMetadata);
    assert!(!core.is_ready());
}

#[tokio::test]
async fn futures_rest_transport_error_is_returned_without_fallback() {
    let discovery = MetadataDiscovery::from_transport(FailingRest {
        error: DiscoveryError::Transport("fixture unavailable".into()),
    });
    let result = discovery.discover().await;
    assert!(matches!(
        result,
        Err(DiscoveryError::Transport(message)) if message == "fixture unavailable"
    ));
}

#[tokio::test]
async fn malformed_futures_fixture_is_rejected() {
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(json!({
        "symbols": [{"contractType": "PERPETUAL"}],
    })));
    let error = discovery.discover().await.unwrap_err();
    assert!(
        matches!(error, DiscoveryError::Malformed(message) if message.contains("missing field `symbol`")),
    );
}

#[tokio::test]
async fn malformed_spot_fixture_is_rejected_when_spot_discovery_is_enabled() {
    let fixtures = DiscoveryFixtures::new(json!({"symbols": [{
        "symbol": "BTCUSDT",
        "contractType": "PERPETUAL",
        "status": "TRADING",
        "baseAsset": "BTC",
        "quoteAsset": "USDT",
    }]}))
    .with_spot(json!({"symbols": "not an array"}));
    let discovery = MetadataDiscovery::from_fixtures(fixtures)
        .with_spot_filter(binance_types::SpotFilter::new(1));
    let error = discovery.discover().await.unwrap_err();
    assert!(
        matches!(error, DiscoveryError::Malformed(message) if message.contains("spot exchangeInfo"))
    );
}

#[tokio::test]
async fn truncated_tcp_frame_from_disconnected_client_is_rejected() {
    let (mut reader, mut writer) = tokio::io::duplex(32);
    writer.write_all(&[0, 0, 0]).await.unwrap();
    writer.shutdown().await.unwrap();
    let error = read_frame(&mut reader).await.unwrap_err();
    assert!(matches!(
        error,
        binance_feed::FrameError::UnexpectedEof { .. }
    ));
}

#[tokio::test]
async fn clean_tcp_client_disconnect_is_end_of_stream() {
    let (mut reader, writer) = tokio::io::duplex(32);
    drop(writer);
    assert!(read_frame(&mut reader).await.unwrap().is_none());
}

#[tokio::test]
async fn lossless_submit_waits_for_capacity_then_preserves_sequence_and_order() {
    let path = persistence_path("lossless-backpressure");
    remove_persistence_files(&path).await;
    let (transport, mut started) = blocking_transport();
    let sink = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_queue_capacity(1)
            .with_batch_size(1)
            .with_clickhouse(ClickHouseConfig::binance("http://blocked.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&transport)),
    )
    .unwrap();
    sink.flush().await.unwrap();

    assert_eq!(sink.submit(event(10)).await.unwrap(), 0);
    assert_eq!(started.recv().await, Some(0));
    assert_eq!(sink.submit(event(11)).await.unwrap(), 1);

    let third_submit = sink.submit(event(12));
    tokio::pin!(third_submit);
    let mut context = Context::from_waker(Waker::noop());
    assert!(
        matches!(third_submit.as_mut().poll(&mut context), Poll::Pending),
        "lossless submit completed while the capacity-one queue was full"
    );

    transport.release.notify_one();
    assert_eq!(started.recv().await, Some(1));
    assert_eq!(third_submit.await.unwrap(), 2);
    for expected in 2..9 {
        assert_eq!(started.recv().await, Some(expected));
    }
    sink.flush().await.unwrap();

    let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.sequence)
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(
        records
            .iter()
            .map(|record| match &record.event {
                FeedEvent::Trade { timestamp_ms, .. } => *timestamp_ms,
                other => panic!("unexpected persisted event: {other:?}"),
            })
            .collect::<Vec<_>>(),
        vec![10, 11, 12]
    );
    assert_eq!(transport.calls.load(Ordering::SeqCst), 9);

    sink.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn nonblocking_try_submit_reports_full_while_worker_is_blocked() {
    let path = persistence_path("nonblocking-saturation");
    remove_persistence_files(&path).await;
    let (transport, mut started) = blocking_transport();
    let sink = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_queue_capacity(1)
            .with_batch_size(1)
            .with_clickhouse(ClickHouseConfig::binance("http://blocked.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&transport)),
    )
    .unwrap();
    sink.flush().await.unwrap();

    assert_eq!(sink.submit(event(20)).await.unwrap(), 0);
    assert_eq!(started.recv().await, Some(0));
    assert_eq!(sink.try_submit(event(21)).unwrap(), 1);
    assert!(matches!(
        sink.try_submit(event(22)),
        Err(PersistenceError::QueueFull)
    ));

    transport.release.notify_one();
    assert_eq!(started.recv().await, Some(1));
    assert_eq!(started.recv().await, Some(2));
    assert_eq!(started.recv().await, Some(3));
    assert_eq!(started.recv().await, Some(4));
    assert_eq!(started.recv().await, Some(5));
    sink.flush().await.unwrap();
    let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.sequence)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(transport.calls.load(Ordering::SeqCst), 6);

    sink.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn live_projection_routes_raw_and_typed_rows_with_source_event_joins() {
    let path = persistence_path("typed-live-routing");
    remove_persistence_files(&path).await;
    let transport = CapturingTransport::new(None);
    let sink = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_batch_size(8)
            .with_clickhouse(ClickHouseConfig::binance("http://capture.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&transport)),
    )
    .unwrap();
    sink.flush().await.unwrap();

    assert_eq!(sink.try_submit(event(10)).unwrap(), 0);
    assert_eq!(sink.try_submit(book(11)).unwrap(), 1);
    assert_eq!(sink.try_submit(registry(12)).unwrap(), 2);
    assert_eq!(sink.try_submit(status(13)).unwrap(), 3);
    sink.flush().await.unwrap();

    let requests = transport.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| routed_table(&request.endpoint))
            .collect::<Vec<_>>(),
        [
            "feed_events",
            "book_snapshots",
            "feed_status",
            "trades",
            "journal_checkpoints"
        ]
    );
    let raw = requests
        .iter()
        .find(|request| routed_table(&request.endpoint) == "feed_events")
        .unwrap();
    let raw_rows = raw
        .body
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(raw_rows.len(), 4);
    let raw_ids = raw_rows
        .iter()
        .map(|row| row["event_id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        raw_ids,
        [
            "journal-seq-0",
            "journal-seq-1",
            "journal-seq-2",
            "journal-seq-3"
        ]
    );

    let mut typed_sources = Vec::new();
    for request in requests.iter().filter(|request| {
        !matches!(
            routed_table(&request.endpoint),
            "feed_events" | "journal_checkpoints" | "journal_dead_letters"
        )
    }) {
        for line in request.body.lines() {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            typed_sources.push((
                routed_table(&request.endpoint),
                row["source_event_id"].as_str().unwrap().to_owned(),
            ));
        }
    }
    assert_eq!(
        typed_sources,
        [
            ("book_snapshots", "journal-seq-1".to_owned()),
            ("feed_status", "journal-seq-3".to_owned()),
            ("trades", "journal-seq-0".to_owned()),
        ]
    );
    assert!(
        typed_sources
            .iter()
            .all(|(_, source)| source != "journal-seq-2"),
        "registry snapshots must remain raw-only"
    );

    let data_requests: Vec<_> = requests
        .iter()
        .filter(|request| {
            !matches!(
                routed_table(&request.endpoint),
                "journal_checkpoints" | "journal_dead_letters"
            )
        })
        .collect();
    let snapshot = sink.snapshot();
    assert_eq!(snapshot.clickhouse_batch_rows, 7);
    assert_eq!(
        snapshot.clickhouse_batch_bytes,
        data_requests
            .iter()
            .map(|request| request.body.len() as u64)
            .sum::<u64>()
    );
    let checkpoint = requests
        .iter()
        .find(|request| routed_table(&request.endpoint) == "journal_checkpoints")
        .expect("checkpoint mirror after successful projection");
    let checkpoint_row: serde_json::Value =
        serde_json::from_str(checkpoint.body.lines().next().unwrap()).unwrap();
    assert_eq!(checkpoint_row["stream"], "binance-feed");
    assert_eq!(checkpoint_row["event_id"], "journal-seq-3");
    sink.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn committed_cursor_prevents_replay_after_restart() {
    let path = persistence_path("typed-replay-committed");
    remove_persistence_files(&path).await;
    append_records(
        &path,
        &[
            JournalRecord::new(20, event(20)),
            JournalRecord::new(21, book(21)),
            JournalRecord::new(22, registry(22)),
            JournalRecord::new(23, status(23)),
        ],
    )
    .await
    .unwrap();
    let extent = tokio::fs::metadata(&path).await.unwrap().len();

    let first_transport = CapturingTransport::new(None);
    let first = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_batch_size(8)
            .with_clickhouse(ClickHouseConfig::binance("http://capture.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&first_transport)),
    )
    .unwrap();
    first.flush().await.unwrap();
    first.shutdown().await.unwrap();

    assert_eq!(
        first_transport
            .requests()
            .iter()
            .map(|request| routed_table(&request.endpoint))
            .collect::<Vec<_>>(),
        [
            "feed_events",
            "book_snapshots",
            "feed_status",
            "trades",
            "journal_checkpoints"
        ]
    );
    assert_eq!(
        tokio::fs::read_to_string(cursor_path(&path))
            .await
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap(),
        extent
    );

    let second_transport = CapturingTransport::new(None);
    let second = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_batch_size(8)
            .with_clickhouse(ClickHouseConfig::binance("http://capture.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&second_transport)),
    )
    .unwrap();
    second.flush().await.unwrap();
    assert!(second_transport.requests().is_empty());
    assert_eq!(second.snapshot().clickhouse_backlog_bytes, 0);
    second.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn typed_table_failure_retries_full_set_without_dropping_later_tables() {
    let path = persistence_path("typed-safe-resend");
    remove_persistence_files(&path).await;
    let transport = CapturingTransport::new(Some(1));
    let sink = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_batch_size(8)
            .with_clickhouse(ClickHouseConfig::binance("http://capture.invalid"))
            .with_clickhouse_retries(1),
        Some(Arc::clone(&transport)),
    )
    .unwrap();
    sink.flush().await.unwrap();

    assert_eq!(sink.try_submit(event(30)).unwrap(), 0);
    assert_eq!(sink.try_submit(book(31)).unwrap(), 1);
    sink.flush().await.unwrap();

    let requests = transport.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| routed_table(&request.endpoint))
            .collect::<Vec<_>>(),
        [
            "feed_events",
            "book_snapshots",
            "feed_events",
            "book_snapshots",
            "trades",
            "journal_checkpoints"
        ]
    );
    assert_eq!(requests[0].body, requests[2].body);
    assert_eq!(requests[1].body, requests[3].body);
    assert_eq!(requests[4].body.lines().count(), 1);

    let snapshot = sink.snapshot();
    assert_eq!(snapshot.clickhouse_retries, 1);
    assert_eq!(snapshot.clickhouse_batch_rows, 4);
    assert_eq!(
        snapshot.clickhouse_batch_bytes,
        requests[2..=4]
            .iter()
            .map(|request| request.body.len() as u64)
            .sum::<u64>()
    );
    let journal: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
    assert_eq!(journal.len(), 2);
    assert_eq!(
        journal
            .iter()
            .map(|record| record.sequence)
            .collect::<Vec<_>>(),
        [0, 1]
    );

    sink.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn older_failed_batch_blocks_newer_cursor_and_backlog_tracks_journal_bytes() {
    let path = persistence_path("durable-cursor-ordering");
    remove_persistence_files(&path).await;
    let transport = TypedGateTransport::failing();
    let sink = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_batch_size(1)
            .with_clickhouse(ClickHouseConfig::binance("http://capture.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&transport)),
    )
    .unwrap();
    sink.flush().await.unwrap();

    sink.submit(book(40)).await.unwrap();
    sink.flush().await.unwrap();
    let first_extent = tokio::fs::metadata(&path).await.unwrap().len();
    assert_eq!(sink.snapshot().clickhouse_backlog_bytes, first_extent);
    assert!(!tokio::fs::try_exists(cursor_path(&path)).await.unwrap());
    let first_attempts = transport
        .requests()
        .iter()
        .map(|request| routed_table(&request.endpoint))
        .collect::<Vec<_>>();
    assert!(!first_attempts.is_empty());
    assert!(
        first_attempts.windows(3).any(|window| {
            window == ["feed_events", "book_snapshots", "journal_dead_letters"]
        }),
        "permanent typed failure should dead-letter without advancing: {first_attempts:?}"
    );
    assert!(
        first_attempts
            .iter()
            .filter(|table| **table != "journal_dead_letters")
            .collect::<Vec<_>>()
            .chunks_exact(2)
            .all(|attempt| attempt == [&"feed_events", &"book_snapshots"]),
        "failed attempts should only touch the blocked book batch: {first_attempts:?}"
    );

    sink.submit(event(41)).await.unwrap();
    sink.flush().await.unwrap();
    let second_extent = tokio::fs::metadata(&path).await.unwrap().len();
    assert!(second_extent > first_extent);
    assert_eq!(sink.snapshot().clickhouse_backlog_bytes, second_extent);
    let failed_requests = transport.requests();
    let failed_tables = failed_requests
        .iter()
        .map(|request| routed_table(&request.endpoint))
        .collect::<Vec<_>>();
    assert!(
        !failed_tables.contains(&"trades"),
        "the newer trade batch must not be attempted while the older book batch fails: {failed_tables:?}"
    );
    let recovery_start = failed_requests.len();

    transport.allow_typed();
    sink.flush().await.unwrap();
    let requests = transport.requests();
    assert_eq!(
        requests[recovery_start..]
            .iter()
            .map(|request| routed_table(&request.endpoint))
            .collect::<Vec<_>>(),
        [
            "feed_events",
            "book_snapshots",
            "journal_checkpoints",
            "feed_events",
            "trades",
            "journal_checkpoints"
        ]
    );
    let replayed_raw_ids = requests[recovery_start..]
        .iter()
        .filter(|request| routed_table(&request.endpoint) == "feed_events")
        .map(|request| {
            serde_json::from_str::<serde_json::Value>(request.body.lines().next().unwrap()).unwrap()
                ["event_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    assert_eq!(replayed_raw_ids, ["journal-seq-0", "journal-seq-1"]);
    assert_eq!(sink.snapshot().clickhouse_backlog_bytes, 0);
    assert_eq!(
        tokio::fs::read_to_string(cursor_path(&path))
            .await
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap(),
        second_extent
    );

    sink.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn restart_recovers_from_same_cursor_after_typed_failure() {
    let path = persistence_path("durable-cursor-restart");
    remove_persistence_files(&path).await;
    let failing_transport = TypedGateTransport::failing();
    let first = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_batch_size(1)
            .with_clickhouse(ClickHouseConfig::binance("http://capture.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&failing_transport)),
    )
    .unwrap();
    first.submit(book(50)).await.unwrap();
    first.flush().await.unwrap();
    let extent = tokio::fs::metadata(&path).await.unwrap().len();
    assert_eq!(first.snapshot().clickhouse_backlog_bytes, extent);
    assert!(!tokio::fs::try_exists(cursor_path(&path)).await.unwrap());
    first.shutdown().await.unwrap();

    let recovering_transport = CapturingTransport::new(None);
    let second = FanoutSink::start(
        PersistenceConfig::new(&path)
            .with_batch_size(1)
            .with_clickhouse(ClickHouseConfig::binance("http://capture.invalid"))
            .with_clickhouse_retries(0),
        Some(Arc::clone(&recovering_transport)),
    )
    .unwrap();
    second.flush().await.unwrap();
    assert_eq!(
        recovering_transport
            .requests()
            .iter()
            .map(|request| routed_table(&request.endpoint))
            .collect::<Vec<_>>(),
        ["feed_events", "book_snapshots", "journal_checkpoints"]
    );
    assert_eq!(second.snapshot().clickhouse_backlog_bytes, 0);
    assert_eq!(
        tokio::fs::read_to_string(cursor_path(&path))
            .await
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap(),
        extent
    );

    second.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}
