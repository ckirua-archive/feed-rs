//! Offline fault-injection tests: discovery transport failure, torn journal
//! frames, worker shutdown, and ClickHouse checkpoint/dead-letter routing.
//! No live network is ever used.

use bybit_feed::{
    persistence::{
        FanoutSink, JsonEachRowTransport, PersistenceConfig, PersistenceError, TransportFuture,
    },
    projection::ClickHouseConfig,
    DiscoveryError, MetadataDiscovery, RestRequest, RestTransport,
};
use bybit_types::journal::{append_records, read_records_from_path_async};
use bybit_types::{FeedEvent, JournalRecord};
use serde_json::Value;
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::io::AsyncWriteExt;

type RestResult<'a> = Pin<Box<dyn Future<Output = Result<Value, DiscoveryError>> + Send + 'a>>;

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

struct RecordingTransport {
    calls: AtomicUsize,
    requests: Mutex<Vec<(String, String)>>,
    fail: usize,
}

impl RecordingTransport {
    fn new(fail: usize) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            fail,
        })
    }
    fn requests(&self) -> Vec<(String, String)> {
        self.requests.lock().unwrap().clone()
    }
}

impl JsonEachRowTransport for RecordingTransport {
    fn send_batch(&self, endpoint: String, body: String) -> TransportFuture {
        self.requests.lock().unwrap().push((endpoint, body));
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

fn event(value: u64) -> FeedEvent {
    FeedEvent::Trade {
        symbol: "BTCUSDT".to_owned(),
        price: value as f64,
        quantity: 1.0,
        timestamp_ms: value,
    }
}

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "bybit-feed-faults-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

async fn remove_persistence_files(journal_path: &std::path::Path) {
    let mut cursor_name = journal_path.file_name().unwrap().to_os_string();
    cursor_name.push(".clickhouse.cursor");
    let cursor = journal_path.with_file_name(cursor_name);
    let mut temp_name = cursor.file_name().unwrap().to_os_string();
    temp_name.push(".tmp");
    let _ = tokio::fs::remove_file(journal_path).await;
    let _ = tokio::fs::remove_file(&cursor).await;
    let _ = tokio::fs::remove_file(cursor.with_file_name(temp_name)).await;
}

#[tokio::test]
async fn discovery_transport_failure_is_surfaced_not_swallowed() {
    for error in [
        DiscoveryError::Transport("connection refused".into()),
        DiscoveryError::HttpStatus {
            status: 503,
            body: "unavailable".into(),
        },
        DiscoveryError::RetCode {
            code: 10006,
            message: "rate limited".into(),
        },
    ] {
        let discovery = MetadataDiscovery::from_transport(FailingRest {
            error: error.clone(),
        });
        assert_eq!(discovery.discover().await.unwrap_err(), error);
        assert_eq!(discovery.refresh(None).await.unwrap_err(), error);
    }
}

#[tokio::test]
async fn torn_final_frame_does_not_block_restart_or_replay() {
    let path = temp_path("torn-frame");
    append_records(&path, &[JournalRecord::new(7, event(7))])
        .await
        .unwrap();
    // Simulate a crash mid-write: a frame header promising more bytes than exist.
    let mut file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .await
        .unwrap();
    file.write_all(&[0, 0, 0, 64, 0xde, 0xad]).await.unwrap();
    file.flush().await.unwrap();
    drop(file);

    // Restart scans only complete frames: the next sequence continues after 7.
    assert_eq!(
        bybit_types::journal::next_sequence_from_path(&path).unwrap(),
        8
    );

    // Replay projects the complete frame and stops cleanly at the torn tail.
    let transport = RecordingTransport::new(0);
    let config = PersistenceConfig::new(&path)
        .with_clickhouse(ClickHouseConfig::bybit("http://offline"))
        .with_clickhouse_retries(0);
    let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();
    sink.flush().await.unwrap();
    let ids = transport
        .requests()
        .iter()
        .filter(|(url, _)| url.contains("feed_events"))
        .flat_map(|(_, body)| body.lines().map(str::to_owned).collect::<Vec<_>>())
        .map(|line| {
            serde_json::from_str::<Value>(&line).unwrap()["event_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, vec!["journal-seq-7".to_owned()]);
    // The durable cursor never advances into the torn region.
    let mut cursor_name = path.file_name().unwrap().to_os_string();
    cursor_name.push(".clickhouse.cursor");
    let cursor: u64 = std::fs::read_to_string(path.with_file_name(cursor_name))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(cursor < std::fs::metadata(&path).unwrap().len());
    sink.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn closed_worker_reports_closed_instead_of_losing_events() {
    let path = temp_path("closed");
    let sink = FanoutSink::start_journal(PersistenceConfig::new(&path)).unwrap();
    sink.submit(event(1)).await.unwrap();
    sink.shutdown().await.unwrap();
    assert!(!sink.is_open());
    assert!(matches!(
        sink.submit(event(2)).await.unwrap_err(),
        PersistenceError::Closed
    ));
    assert!(matches!(
        sink.try_submit(event(3)).unwrap_err(),
        PersistenceError::Closed
    ));
    // The journal retains exactly the accepted record.
    let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].sequence, 0);
    let _ = tokio::fs::remove_file(path).await;
}

#[tokio::test]
async fn successful_projection_writes_checkpoint_rows() {
    let path = temp_path("checkpoint");
    let transport = RecordingTransport::new(0);
    let config = PersistenceConfig::new(&path)
        .with_clickhouse(ClickHouseConfig::bybit("http://offline"))
        .with_clickhouse_retries(0);
    let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();
    sink.submit(event(1)).await.unwrap();
    sink.flush().await.unwrap();
    let requests = transport.requests();
    let checkpoint = requests
        .iter()
        .find(|(url, _)| url.contains("journal_checkpoints"))
        .expect("checkpoint row is written after a projected batch");
    let row: Value = serde_json::from_str(&checkpoint.1).unwrap();
    assert_eq!(row["stream"], "bybit-feed");
    assert_eq!(row["event_id"], "journal-seq-0");
    assert!(requests
        .iter()
        .all(|(url, _)| !url.contains("journal_dead_letters")));
    sink.shutdown().await.unwrap();
    remove_persistence_files(&path).await;
}

#[tokio::test]
async fn exhausted_retries_write_a_dead_letter_and_keep_the_journal() {
    let path = temp_path("dead-letter");
    let transport = RecordingTransport::new(usize::MAX);
    let config = PersistenceConfig::new(&path)
        .with_clickhouse(ClickHouseConfig::bybit("http://offline"))
        .with_clickhouse_retries(1);
    let sink = FanoutSink::start(config, Some(transport.clone())).unwrap();
    sink.submit(event(1)).await.unwrap();
    sink.flush().await.unwrap();
    let requests = transport.requests();
    let dead_letter = requests
        .iter()
        .find(|(url, _)| url.contains("journal_dead_letters"))
        .expect("dead letter row is attempted after retry exhaustion");
    let row: Value = serde_json::from_str(&dead_letter.1).unwrap();
    assert_eq!(row["stream"], "bybit-feed");
    assert_eq!(row["event_id"], "journal-seq-0");
    assert!(row["error"].as_str().unwrap().contains("offline"));
    // No checkpoint may advance past a failed batch.
    assert!(requests
        .iter()
        .all(|(url, _)| !url.contains("journal_checkpoints")));
    // The journal remains authoritative and intact.
    let records: Vec<JournalRecord> = read_records_from_path_async(&path).await.unwrap();
    assert_eq!(records.len(), 1);
    assert!(sink.shutdown().await.is_ok());
    remove_persistence_files(&path).await;
}
