#![forbid(unsafe_code)]
mod ingest;
mod persistence;
mod projection;
use ingest::{encode_event, parse_text, Event};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Instant;

use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use std::{
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};
use thiserror::Error;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::broadcast,
    task::JoinSet,
    time::{sleep, Duration},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const WS_URL: &str = "wss://ws.okx.com:8443/ws/v5/public";

#[derive(Debug, Error)]
enum Error {
    #[error("configuration: {0}")]
    Config(String),
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    #[error("websocket: {0}")]
    Ws(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("persistence worker is unavailable")]
    PersistenceClosed,
}

#[derive(Clone)]
struct Config {
    feed_addr: SocketAddr,
    health_addr: SocketAddr,
    symbols: Vec<String>,
    inst_types: Vec<String>,
    channels: Vec<String>,
    max_symbols: Option<usize>,
    subscribe_delay_ms: u64,
    reconnect_delay_secs: u64,
    journal: PathBuf,
    persistence_queue_capacity: usize,
    persistence_ready_percent: u8,
    journal_flush_bytes: usize,
    journal_flush_interval: Duration,
    clickhouse_batch_rows: usize,
    clickhouse_batch_bytes: usize,
    clickhouse_flush_interval: Duration,
    clickhouse: Option<ClickHouseConfig>,
    clickhouse_cursor_path: PathBuf,
    clickhouse_retry_initial: Duration,
    clickhouse_retry_max: Duration,
    clickhouse_max_attempts: usize,
}

#[derive(Clone)]
struct ClickHouseConfig {
    host: String,
    port: u16,
    database: String,
    user: String,
    password: String,
}

fn parse_persistence_ready_percent(value: &str) -> Result<u8, Error> {
    let percent = value
        .parse::<u8>()
        .map_err(|_| Error::Config("OKX_PERSISTENCE_READY_PERCENT invalid".into()))?;
    if !(1..=100).contains(&percent) {
        return Err(Error::Config(
            "OKX_PERSISTENCE_READY_PERCENT must be between 1 and 100".into(),
        ));
    }
    Ok(percent)
}

impl Config {
    fn from_env() -> Result<Self, Error> {
        let get = |key: &str, default: &str| env::var(key).unwrap_or_else(|_| default.to_string());
        let positive_usize = |key: &str, default: &str| {
            let value = get(key, default)
                .parse::<usize>()
                .map_err(|_| Error::Config(format!("{key} invalid")))?;
            if value == 0 {
                return Err(Error::Config(format!("{key} must be greater than zero")));
            }
            Ok(value)
        };
        let positive_duration_ms = |key: &str, default: &str| {
            let value = get(key, default)
                .parse::<u64>()
                .map_err(|_| Error::Config(format!("{key} invalid")))?;
            if value == 0 {
                return Err(Error::Config(format!("{key} must be greater than zero")));
            }
            Ok(Duration::from_millis(value))
        };
        let symbols = get("OKX_SYMBOLS", "")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        let inst_types = get("OKX_INST_TYPES", "SPOT,SWAP,FUTURES")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        let channels = get("OKX_CHANNELS", "tickers,books5,trades")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        if inst_types.is_empty() || channels.is_empty() {
            return Err(Error::Config(
                "OKX_INST_TYPES and OKX_CHANNELS must not be empty".into(),
            ));
        }
        let max_symbols = match get("OKX_MAX_SYMBOLS", "").as_str() {
            "" => None,
            value => Some(
                value
                    .parse()
                    .map_err(|_| Error::Config("OKX_MAX_SYMBOLS invalid".into()))?,
            ),
        };
        let subscribe_delay_ms = get("OKX_SUBSCRIBE_DELAY_MS", "250")
            .parse()
            .map_err(|_| Error::Config("OKX_SUBSCRIBE_DELAY_MS invalid".into()))?;
        let reconnect_delay_secs = get("OKX_RECONNECT_DELAY_SECS", "30")
            .parse()
            .map_err(|_| Error::Config("OKX_RECONNECT_DELAY_SECS invalid".into()))?;
        let journal = PathBuf::from(get(
            "OKX_JOURNAL_PATH",
            "/var/lib/okx-feed/journal/events.jsonl",
        ));
        let clickhouse_cursor_path = match env::var("OKX_CLICKHOUSE_CURSOR_PATH") {
            Ok(path) if path.is_empty() => {
                return Err(Error::Config(
                    "OKX_CLICKHOUSE_CURSOR_PATH must not be empty".into(),
                ));
            }
            Ok(path) => PathBuf::from(path),
            Err(env::VarError::NotPresent) => {
                let mut path = journal.as_os_str().to_os_string();
                path.push(".clickhouse.cursor");
                PathBuf::from(path)
            }
            Err(env::VarError::NotUnicode(_)) => {
                return Err(Error::Config("OKX_CLICKHOUSE_CURSOR_PATH invalid".into()));
            }
        };
        let clickhouse_retry_initial =
            positive_duration_ms("OKX_CLICKHOUSE_RETRY_INITIAL_MS", "250")?;
        let clickhouse_retry_max = positive_duration_ms("OKX_CLICKHOUSE_RETRY_MAX_MS", "30000")?;
        if clickhouse_retry_initial > clickhouse_retry_max {
            return Err(Error::Config(
                "OKX_CLICKHOUSE_RETRY_INITIAL_MS must not exceed OKX_CLICKHOUSE_RETRY_MAX_MS"
                    .into(),
            ));
        }
        let clickhouse_max_attempts = positive_usize("OKX_CLICKHOUSE_MAX_ATTEMPTS", "5")?;
        let clickhouse = if get("OKX_CLICKHOUSE_ENABLED", "false") == "true" {
            Some(ClickHouseConfig {
                host: get("CLICKHOUSE_HOST", "127.0.0.1"),
                port: get("CLICKHOUSE_HTTP_PORT", "8123")
                    .parse()
                    .map_err(|_| Error::Config("CLICKHOUSE_HTTP_PORT invalid".into()))?,
                database: get("CLICKHOUSE_DATABASE", "okx"),
                user: env::var("CLICKHOUSE_USER")
                    .map_err(|_| Error::Config("CLICKHOUSE_USER missing".into()))?,
                password: env::var("CLICKHOUSE_PASSWORD")
                    .map_err(|_| Error::Config("CLICKHOUSE_PASSWORD missing".into()))?,
            })
        } else {
            None
        };
        Ok(Self {
            feed_addr: format!(
                "{}:{}",
                get("OKX_FEED_HOST", "127.0.0.1"),
                get("OKX_FEED_PORT", "6303")
            )
            .parse()
            .map_err(|_| Error::Config("OKX_FEED address invalid".into()))?,
            health_addr: format!(
                "{}:{}",
                get("OKX_HEALTH_HOST", "127.0.0.1"),
                get("OKX_HEALTH_PORT", "6304")
            )
            .parse()
            .map_err(|_| Error::Config("OKX_HEALTH address invalid".into()))?,
            symbols,
            inst_types,
            channels,
            max_symbols,
            subscribe_delay_ms,
            reconnect_delay_secs,
            journal,
            persistence_queue_capacity: positive_usize("OKX_PERSISTENCE_QUEUE_CAPACITY", "16384")?,
            persistence_ready_percent: parse_persistence_ready_percent(&get(
                "OKX_PERSISTENCE_READY_PERCENT",
                "90",
            ))?,
            journal_flush_bytes: positive_usize("OKX_JOURNAL_FLUSH_BYTES", "1048576")?,
            journal_flush_interval: positive_duration_ms("OKX_JOURNAL_FLUSH_INTERVAL_MS", "250")?,
            clickhouse_batch_rows: positive_usize("OKX_CLICKHOUSE_BATCH_ROWS", "1000")?,
            clickhouse_batch_bytes: positive_usize("OKX_CLICKHOUSE_BATCH_BYTES", "1048576")?,
            clickhouse_flush_interval: positive_duration_ms(
                "OKX_CLICKHOUSE_FLUSH_INTERVAL_MS",
                "250",
            )?,
            clickhouse,
            clickhouse_cursor_path,
            clickhouse_retry_initial,
            clickhouse_retry_max,
            clickhouse_max_attempts,
        })
    }
}

#[derive(Clone)]
struct State {
    ready: Arc<AtomicBool>,
    events: Arc<AtomicU64>,
    unknown: Arc<AtomicU64>,
    discovered_symbols: Arc<AtomicU64>,
    subscription_batches: Arc<AtomicU64>,
    subscription_ops: Arc<Mutex<VecDeque<Instant>>>,
    persistence_metrics: persistence::Metrics,
    persistence_ready_percent: u8,
}

impl State {
    fn new(persistence_metrics: persistence::Metrics, persistence_ready_percent: u8) -> Self {
        Self {
            ready: Arc::default(),
            events: Arc::default(),
            unknown: Arc::default(),
            discovered_symbols: Arc::default(),
            subscription_batches: Arc::default(),
            subscription_ops: Arc::default(),
            persistence_metrics,
            persistence_ready_percent,
        }
    }

    fn readiness(&self) -> Readiness {
        readiness(
            self.ready.load(Ordering::Acquire),
            self.persistence_metrics.snapshot(),
            self.persistence_ready_percent,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Readiness {
    ready: bool,
    upstream_ready: bool,
    sink_open: bool,
    journal_worker_failed: bool,
    journal_saturated: bool,
}

fn readiness(
    upstream_ready: bool,
    persistence: persistence::MetricsSnapshot,
    ready_percent: u8,
) -> Readiness {
    let threshold = ((u128::from(persistence.journal_queue_capacity) * u128::from(ready_percent))
        .saturating_add(99)
        / 100) as u64;
    let journal_saturated = threshold == 0 || persistence.journal_queue_len >= threshold;
    Readiness {
        ready: upstream_ready
            && persistence.sink_open
            && !persistence.journal_worker_failed
            && !journal_saturated,
        upstream_ready,
        sink_open: persistence.sink_open,
        journal_worker_failed: persistence.journal_worker_failed,
        journal_saturated,
    }
}

#[derive(Deserialize)]
struct InstrumentResponse {
    data: Vec<serde_json::Value>,
}

struct DiscoveredInstrument {
    symbol: String,
    metadata: serde_json::Value,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn schema_statements(schema: &str) -> Vec<&str> {
    let bytes = schema.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0usize;
    let mut index = 0usize;
    let mut quote = None;
    let mut line_comment = false;
    let mut block_comment = false;

    while index < bytes.len() {
        if line_comment {
            line_comment = bytes[index] != b'\n';
            index += 1;
            continue;
        }
        if block_comment {
            if bytes[index..].starts_with(b"*/") {
                block_comment = false;
                index += 2;
            } else {
                index += 1;
            }
            continue;
        }
        if let Some(delimiter) = quote {
            if bytes[index] == b'\\' {
                index = (index + 2).min(bytes.len());
            } else if bytes[index] == delimiter && bytes.get(index + 1).copied() == Some(delimiter)
            {
                index += 2;
            } else {
                if bytes[index] == delimiter {
                    quote = None;
                }
                index += 1;
            }
            continue;
        }
        if bytes[index..].starts_with(b"--") {
            line_comment = true;
            index += 2;
        } else if bytes[index..].starts_with(b"/*") {
            block_comment = true;
            index += 2;
        } else if matches!(bytes[index], b'\'' | b'"' | b'`') {
            quote = Some(bytes[index]);
            index += 1;
        } else if bytes[index] == b';' {
            let statement = schema[start..index].trim();
            if !statement.is_empty() {
                statements.push(statement);
            }
            start = index + 1;
            index += 1;
        } else {
            index += 1;
        }
    }
    let statement = schema[start..].trim();
    if !statement.is_empty() {
        statements.push(statement);
    }
    statements
}

async fn ensure_clickhouse(client: &Client, cfg: &ClickHouseConfig) -> Result<(), Error> {
    let base = format!("http://{}:{}/", cfg.host, cfg.port);
    let configured_database = format!("`{}`", cfg.database.replace('`', "``"));
    let schema = include_str!("../schema.sql").replace("`okx`", &configured_database);
    for statement in schema_statements(&schema) {
        client
            .post(&base)
            .basic_auth(&cfg.user, Some(&cfg.password))
            .body(statement.to_owned())
            .send()
            .await?
            .error_for_status()?;
    }
    Ok(())
}

async fn fetch_symbols(client: &Client, cfg: &Config) -> Result<Vec<DiscoveredInstrument>, Error> {
    let mut available = std::collections::BTreeMap::new();
    for inst_type in &cfg.inst_types {
        let url = format!("https://www.okx.com/api/v5/public/instruments?instType={inst_type}");
        let response: InstrumentResponse = client
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        for metadata in response.data {
            let Some(symbol) = metadata
                .get("instId")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
            else {
                continue;
            };
            if metadata.get("state").and_then(serde_json::Value::as_str) == Some("live") {
                available.insert(symbol, metadata);
            }
        }
    }
    let selected_symbols = if cfg.symbols.is_empty() {
        available.keys().cloned().collect::<Vec<_>>()
    } else {
        cfg.symbols
            .iter()
            .filter(|symbol| available.contains_key(*symbol))
            .cloned()
            .collect::<Vec<_>>()
    };
    let mut selected = selected_symbols
        .into_iter()
        .filter_map(|symbol| {
            available
                .remove(&symbol)
                .map(|metadata| DiscoveredInstrument { symbol, metadata })
        })
        .collect::<Vec<_>>();
    if let Some(max) = cfg.max_symbols {
        selected.truncate(max);
    }
    if selected.is_empty() {
        return Err(Error::Config("none of OKX symbols are live".into()));
    }
    Ok(selected)
}

async fn upstream(
    cfg: Config,
    state: State,
    tx: broadcast::Sender<Vec<u8>>,
    client: Client,
    persistence: persistence::Sink,
) -> Result<(), Error> {
    let instruments = fetch_symbols(&client, &cfg).await?;
    state
        .discovered_symbols
        .store(instruments.len() as u64, Ordering::Relaxed);
    for instrument in &instruments {
        persistence
            .submit(Event {
                kind: "instrument".into(),
                symbol: instrument.symbol.clone(),
                data: instrument.metadata.clone(),
                received_at_ms: now_ms(),
                received_at: Instant::now(),
            })
            .await?;
    }
    let symbols = instruments
        .iter()
        .map(|instrument| instrument.symbol.clone())
        .collect::<Vec<_>>();
    let (mut ws, _) = connect_async(WS_URL).await?;
    let args = symbols
        .iter()
        .flat_map(|symbol| {
            cfg.channels
                .iter()
                .map(move |channel| json!({"channel":channel,"instId":symbol}))
        })
        .collect::<Vec<_>>();
    for batch in args.chunks(100) {
        loop {
            let wait = {
                let mut operations = state
                    .subscription_ops
                    .lock()
                    .expect("subscription limiter poisoned");
                while operations
                    .front()
                    .is_some_and(|instant| instant.elapsed() >= Duration::from_secs(3600))
                {
                    operations.pop_front();
                }
                if operations.len() >= 480 {
                    operations
                        .front()
                        .map(|instant| Duration::from_secs(3600) - instant.elapsed())
                } else {
                    None
                }
            };
            if let Some(duration) = wait {
                sleep(duration).await;
            } else {
                break;
            }
        }
        ws.send(Message::Text(
            json!({"op":"subscribe","args":batch}).to_string().into(),
        ))
        .await?;
        state.subscription_batches.fetch_add(1, Ordering::Relaxed);
        state
            .subscription_ops
            .lock()
            .expect("subscription limiter poisoned")
            .push_back(Instant::now());
        sleep(Duration::from_millis(cfg.subscribe_delay_ms)).await;
    }
    state.ready.store(true, Ordering::Release);
    while let Some(message) = ws.next().await {
        match message? {
            Message::Text(text) => {
                let Some(event) = parse_text(&text, now_ms()) else {
                    continue;
                };
                let received_at = event.received_at;
                state.events.fetch_add(1, Ordering::Relaxed);
                let encoded = encode_event(&event).map_err(|e| Error::Config(e.to_string()))?;
                persistence.submit(event).await?;
                let _ = tx.send(encoded);
                persistence.record_receive_to_publish_latency(
                    received_at.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
                );
            }
            Message::Ping(payload) => {
                ws.send(Message::Pong(payload)).await?;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
    state.ready.store(false, Ordering::Release);
    Ok(())
}

async fn tcp_client(mut stream: TcpStream, mut rx: broadcast::Receiver<Vec<u8>>) {
    while let Ok(payload) = rx.recv().await {
        if feed_tcp::write_frame(&mut stream, &payload).await.is_err() {
            break;
        }
    }
}

async fn tcp_server(listener: TcpListener, tx: broadcast::Sender<Vec<u8>>) -> Result<(), Error> {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, _) = result?;
                clients.spawn(tcp_client(stream, tx.subscribe()));
            }
            Some(_) = clients.join_next(), if !clients.is_empty() => {}
        }
    }
}

async fn health_client(mut stream: TcpStream, state: State) {
    let mut buf = [0u8; 1024];
    let n = match stream
        .readable()
        .await
        .and_then(|_| stream.try_read(&mut buf))
    {
        Ok(n) => n,
        Err(_) => return,
    };
    let request = String::from_utf8_lossy(&buf[..n]).into_owned();
    let path = request.split_whitespace().nth(1).unwrap_or("/");
    let readiness = state.readiness();
    let status = if path == "/readyz" && !readiness.ready {
        "503 Service Unavailable"
    } else {
        "200 OK"
    };
    let body = if path == "/metrics" {
        let mut body = format!(
            concat!(
                "okx_feed_events_total {}\n",
                "okx_feed_unknown_events_total {}\n",
                "okx_feed_ready {}\n",
                "okx_feed_upstream_ready {}\n",
                "okx_feed_discovered_symbols {}\n",
                "okx_feed_subscription_batches_total {}\n",
                "okx_feed_subscription_limit_per_hour 480\n"
            ),
            state.events.load(Ordering::Relaxed),
            state.unknown.load(Ordering::Relaxed),
            u8::from(readiness.ready),
            u8::from(readiness.upstream_ready),
            state.discovered_symbols.load(Ordering::Relaxed),
            state.subscription_batches.load(Ordering::Relaxed)
        );
        body.push_str(&state.persistence_metrics.render_prometheus());
        body
    } else if path == "/readyz" {
        format!(
            concat!(
                "{{\"ready\":{},\"upstream_ready\":{},\"persistence_sink_open\":{},",
                "\"journal_worker_failed\":{},\"journal_saturated\":{}}}"
            ),
            readiness.ready,
            readiness.upstream_ready,
            readiness.sink_open,
            readiness.journal_worker_failed,
            readiness.journal_saturated,
        )
    } else {
        "{\"status\":\"ok\"}".into()
    };
    let content_type = if path == "/metrics" {
        "text/plain; version=0.0.4"
    } else {
        "application/json"
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn health_server(listener: TcpListener, state: State) -> Result<(), Error> {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, _) = result?;
                clients.spawn(health_client(stream, state.clone()));
            }
            Some(_) = clients.join_next(), if !clients.is_empty() => {}
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let cfg = Config::from_env()?;
    let client = Client::new();
    let tcp = TcpListener::bind(cfg.feed_addr).await?;
    let health = TcpListener::bind(cfg.health_addr).await?;
    let runtime = persistence::Runtime::start(
        persistence::Settings {
            journal_path: cfg.journal.clone(),
            queue_capacity: cfg.persistence_queue_capacity,
            journal_flush_bytes: cfg.journal_flush_bytes,
            journal_flush_interval: cfg.journal_flush_interval,
            clickhouse: cfg.clickhouse.clone(),
            clickhouse_batch_rows: cfg.clickhouse_batch_rows,
            clickhouse_batch_bytes: cfg.clickhouse_batch_bytes,
            clickhouse_flush_interval: cfg.clickhouse_flush_interval,
            clickhouse_cursor_path: cfg.clickhouse_cursor_path.clone(),
            clickhouse_retry_initial: cfg.clickhouse_retry_initial,
            clickhouse_retry_max: cfg.clickhouse_retry_max,
            clickhouse_max_attempts: cfg.clickhouse_max_attempts,
        },
        client.clone(),
    )
    .await?;
    let state = State::new(runtime.metrics(), cfg.persistence_ready_percent);
    let (tx, _) = broadcast::channel(1024);
    let tcp_task = tokio::spawn(tcp_server(tcp, tx.clone()));
    let health_task = tokio::spawn(health_server(health, state.clone()));
    let upstream_cfg = cfg.clone();
    let upstream_state = state.clone();
    let upstream_tx = tx.clone();
    let upstream_client = client.clone();
    let persistence = runtime.sink();
    let upstream_task = tokio::spawn(async move {
        loop {
            match upstream(
                upstream_cfg.clone(),
                upstream_state.clone(),
                upstream_tx.clone(),
                upstream_client.clone(),
                persistence.clone(),
            )
            .await
            {
                Ok(()) => {}
                Err(error) => eprintln!("okx upstream error: {error}"),
            }
            upstream_state.ready.store(false, Ordering::Release);
            sleep(Duration::from_secs(upstream_cfg.reconnect_delay_secs)).await;
        }
    });

    tokio::signal::ctrl_c().await?;
    upstream_task.abort();
    let _ = upstream_task.await;
    state.ready.store(false, Ordering::Release);
    tcp_task.abort();
    health_task.abort();
    let _ = tcp_task.await;
    let _ = health_task.await;
    drop(tx);
    runtime.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::{parse_persistence_ready_percent, readiness, schema_statements};
    use crate::persistence::MetricsSnapshot;

    fn healthy_persistence() -> MetricsSnapshot {
        MetricsSnapshot {
            journal_queue_capacity: 100,
            sink_open: true,
            ..MetricsSnapshot::default()
        }
    }

    #[test]
    fn schema_splitter_ignores_semicolons_in_comments_and_quoted_values() {
        let statements = schema_statements(
            "CREATE DATABASE x; -- compatibility; note\nALTER TABLE x ADD COLUMN y String DEFAULT ';'; /* block; comment */ CREATE TABLE z (v String);",
        );
        assert_eq!(statements.len(), 3);
        assert!(statements[1].contains("ALTER TABLE"));
        assert!(statements[2].contains("CREATE TABLE"));
    }

    #[test]
    fn persistence_ready_percent_is_bounded() {
        assert_eq!(parse_persistence_ready_percent("90").expect("valid"), 90);
        assert_eq!(parse_persistence_ready_percent("1").expect("valid"), 1);
        assert_eq!(parse_persistence_ready_percent("100").expect("valid"), 100);
        assert!(parse_persistence_ready_percent("0").is_err());
        assert!(parse_persistence_ready_percent("101").is_err());
        assert!(parse_persistence_ready_percent("invalid").is_err());
    }

    #[test]
    fn readiness_distinguishes_upstream_failure_and_journal_pressure() {
        let persistence = healthy_persistence();
        assert!(readiness(true, persistence, 90).ready);

        let upstream_down = readiness(false, persistence, 90);
        assert!(!upstream_down.ready);
        assert!(!upstream_down.upstream_ready);
        assert!(!upstream_down.journal_saturated);

        let below_threshold = MetricsSnapshot {
            journal_queue_len: 89,
            ..persistence
        };
        assert!(readiness(true, below_threshold, 90).ready);

        let at_threshold = MetricsSnapshot {
            journal_queue_len: 90,
            ..persistence
        };
        let saturated = readiness(true, at_threshold, 90);
        assert!(!saturated.ready);
        assert!(saturated.journal_saturated);
    }

    #[test]
    fn journal_health_gates_readiness_but_clickhouse_lag_does_not() {
        let clickhouse_lag = MetricsSnapshot {
            clickhouse_backlog_bytes: u64::MAX,
            clickhouse_retries_total: u64::MAX,
            ..healthy_persistence()
        };
        assert!(readiness(true, clickhouse_lag, 90).ready);

        let closed = MetricsSnapshot {
            sink_open: false,
            ..healthy_persistence()
        };
        assert!(!readiness(true, closed, 90).ready);

        let failed = MetricsSnapshot {
            journal_worker_failed: true,
            ..healthy_persistence()
        };
        assert!(!readiness(true, failed, 90).ready);
    }
}
