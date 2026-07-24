#![forbid(unsafe_code)]
use std::collections::VecDeque;
use std::time::Instant;
use std::sync::Mutex;

use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{env, net::SocketAddr, path::PathBuf, sync::{Arc, atomic::{AtomicBool, AtomicU64, Ordering}}};
use tokio::{io::AsyncWriteExt, net::{TcpListener, TcpStream}, sync::broadcast, time::{sleep, Duration}};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use thiserror::Error;

const WS_URL: &str = "wss://ws.okx.com:8443/ws/v5/public";

#[derive(Debug, Error)]
enum Error {
    #[error("configuration: {0}")] Config(String),
    #[error("http: {0}")] Http(#[from] reqwest::Error),
    #[error("websocket: {0}")] Ws(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("io: {0}")] Io(#[from] std::io::Error),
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
    clickhouse: Option<ClickHouseConfig>,
}

#[derive(Clone)]
struct ClickHouseConfig { host: String, port: u16, database: String, user: String, password: String }

impl Config {
    fn from_env() -> Result<Self, Error> {
        let get = |key: &str, default: &str| env::var(key).unwrap_or_else(|_| default.to_string());
        let symbols = get("OKX_SYMBOLS", "").split(',').map(str::trim).filter(|s| !s.is_empty()).map(ToOwned::to_owned).collect::<Vec<_>>();
        let inst_types = get("OKX_INST_TYPES", "SPOT,SWAP,FUTURES").split(',').map(str::trim).filter(|s| !s.is_empty()).map(ToOwned::to_owned).collect::<Vec<_>>();
        let channels = get("OKX_CHANNELS", "tickers,books5,trades").split(',').map(str::trim).filter(|s| !s.is_empty()).map(ToOwned::to_owned).collect::<Vec<_>>();
        if inst_types.is_empty() || channels.is_empty() { return Err(Error::Config("OKX_INST_TYPES and OKX_CHANNELS must not be empty".into())); }
        let max_symbols = match get("OKX_MAX_SYMBOLS", "").as_str() { "" => None, value => Some(value.parse().map_err(|_| Error::Config("OKX_MAX_SYMBOLS invalid".into()))?) };
        let subscribe_delay_ms = get("OKX_SUBSCRIBE_DELAY_MS", "250").parse().map_err(|_| Error::Config("OKX_SUBSCRIBE_DELAY_MS invalid".into()))?;
        let reconnect_delay_secs = get("OKX_RECONNECT_DELAY_SECS", "30").parse().map_err(|_| Error::Config("OKX_RECONNECT_DELAY_SECS invalid".into()))?;
        let clickhouse = if get("OKX_CLICKHOUSE_ENABLED", "false") == "true" {
            Some(ClickHouseConfig { host: get("CLICKHOUSE_HOST", "127.0.0.1"), port: get("CLICKHOUSE_HTTP_PORT", "8123").parse().map_err(|_| Error::Config("CLICKHOUSE_HTTP_PORT invalid".into()))?, database: get("CLICKHOUSE_DATABASE", "okx"), user: env::var("CLICKHOUSE_USER").map_err(|_| Error::Config("CLICKHOUSE_USER missing".into()))?, password: env::var("CLICKHOUSE_PASSWORD").map_err(|_| Error::Config("CLICKHOUSE_PASSWORD missing".into()))? })
        } else { None };
        Ok(Self { feed_addr: format!("{}:{}", get("OKX_FEED_HOST", "127.0.0.1"), get("OKX_FEED_PORT", "6303")).parse().map_err(|_| Error::Config("OKX_FEED address invalid".into()))?, health_addr: format!("{}:{}", get("OKX_HEALTH_HOST", "127.0.0.1"), get("OKX_HEALTH_PORT", "6304")).parse().map_err(|_| Error::Config("OKX_HEALTH address invalid".into()))?, symbols, inst_types, channels, max_symbols, subscribe_delay_ms, reconnect_delay_secs, journal: PathBuf::from(get("OKX_JOURNAL_PATH", "/var/lib/okx-feed/journal/events.jsonl")), clickhouse })
    }
}

#[derive(Clone, Debug, Serialize)]
struct Event { kind: String, symbol: String, data: Value, received_at_ms: u64 }

#[derive(Clone, Default)]
struct State {
    ready: Arc<AtomicBool>,
    events: Arc<AtomicU64>,
    unknown: Arc<AtomicU64>,
    discovered_symbols: Arc<AtomicU64>,
    subscription_batches: Arc<AtomicU64>,
    subscription_ops: Arc<Mutex<VecDeque<Instant>>>,
}

#[derive(Deserialize)]
struct InstrumentResponse { data: Vec<Instrument> }
#[derive(Deserialize)]
struct Instrument { #[serde(rename = "instId")] inst_id: String, state: String }

fn now_ms() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as u64 }

async fn ensure_clickhouse(cfg: &ClickHouseConfig) -> Result<(), Error> {
    let client = Client::new();
    let base = format!("http://{}:{}/", cfg.host, cfg.port);
    let sql = format!("CREATE DATABASE IF NOT EXISTS `{}`", cfg.database);
    client.post(&base).basic_auth(&cfg.user, Some(&cfg.password)).body(sql).send().await?.error_for_status()?;
    let table = format!("CREATE TABLE IF NOT EXISTS `{}`.`feed_events` (received_at_ms UInt64, timestamp DateTime64(3, 'UTC'), symbol LowCardinality(String), event LowCardinality(String), payload String) ENGINE=MergeTree PARTITION BY toDate(timestamp) ORDER BY (symbol, received_at_ms) TTL timestamp + INTERVAL 365 DAY", cfg.database);
    client.post(&base).basic_auth(&cfg.user, Some(&cfg.password)).body(table).send().await?.error_for_status()?;
    Ok(())
}

async fn persist(event: &Event, journal: &PathBuf, clickhouse: &Option<ClickHouseConfig>) -> Result<(), Error> {
    if let Some(parent) = journal.parent() { tokio::fs::create_dir_all(parent).await?; }
    let line = serde_json::to_vec(event).map_err(|e| Error::Config(e.to_string()))?;
    let mut file = tokio::fs::OpenOptions::new().create(true).append(true).open(journal).await?;
    file.write_all(&line).await?; file.write_all(b"\n").await?; file.flush().await?;
    if let Some(ch) = clickhouse {
        let client = Client::new();
        let row = json!({"received_at_ms":event.received_at_ms,"timestamp":format_timestamp(event.received_at_ms),"symbol":event.symbol,"event":event.kind,"payload":serde_json::to_string(&event.data).unwrap_or_default()});
        let url = format!("http://{}:{}/?database={}&query=INSERT%20INTO%20feed_events%20FORMAT%20JSONEachRow", ch.host, ch.port, ch.database);
        client.post(url).basic_auth(&ch.user, Some(&ch.password)).body(format!("{}\n", row)).send().await?.error_for_status()?;
    }
    Ok(())
}

fn format_timestamp(ms: u64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp((ms / 1000) as i64, ((ms % 1000) * 1_000_000) as u32)
        .map(|value| value.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .unwrap_or_else(|| "1970-01-01 00:00:00.000".into())
}
async fn fetch_symbols(client: &Client, cfg: &Config) -> Result<Vec<String>, Error> {
    let mut available = std::collections::BTreeSet::new();
    for inst_type in &cfg.inst_types {
        let url = format!("https://www.okx.com/api/v5/public/instruments?instType={inst_type}");
        let response: InstrumentResponse = client.get(url).send().await?.error_for_status()?.json().await?;
        available.extend(response.data.into_iter().filter(|i| i.state == "live").map(|i| i.inst_id));
    }
    let mut selected = if cfg.symbols.is_empty() {
        available.into_iter().collect::<Vec<_>>()
    } else {
        cfg.symbols.iter().filter(|s| available.contains(*s)).cloned().collect::<Vec<_>>()
    };
    if let Some(max) = cfg.max_symbols { selected.truncate(max); }
    if selected.is_empty() { return Err(Error::Config("none of OKX symbols are live".into())); }
    Ok(selected)
}


async fn upstream(cfg: Config, state: State, tx: broadcast::Sender<Vec<u8>>) -> Result<(), Error> {
    let client = Client::new();
    let symbols = fetch_symbols(&client, &cfg).await?;
    state.discovered_symbols.store(symbols.len() as u64, Ordering::Relaxed);
    let (mut ws, _) = connect_async(WS_URL).await?;
    let args = symbols.iter().flat_map(|symbol| cfg.channels.iter().map(move |channel| json!({"channel":channel,"instId":symbol}))).collect::<Vec<_>>();
    for batch in args.chunks(100) {
        loop {
            let wait = {
                let mut operations = state.subscription_ops.lock().expect("subscription limiter poisoned");
                while operations.front().is_some_and(|instant| instant.elapsed() >= Duration::from_secs(3600)) {
                    operations.pop_front();
                }
                if operations.len() >= 480 {
                    operations.front().map(|instant| Duration::from_secs(3600) - instant.elapsed())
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
        ws.send(Message::Text(json!({"op":"subscribe","args":batch}).to_string().into())).await?;
        state.subscription_batches.fetch_add(1, Ordering::Relaxed);
        state.subscription_ops.lock().expect("subscription limiter poisoned").push_back(Instant::now());
        sleep(Duration::from_millis(cfg.subscribe_delay_ms)).await;
    }
    state.ready.store(true, Ordering::Release);
    while let Some(message) = ws.next().await {
        match message? {
            Message::Text(text) => {
                let value: Value = match serde_json::from_str(&text) { Ok(v) => v, Err(_) => continue };
                if value.get("event").is_some() { continue; }
                let arg = value.get("arg").cloned().unwrap_or_default();
                let kind = arg.get("channel").and_then(Value::as_str).unwrap_or("unknown").to_string();
                let symbol = arg.get("instId").and_then(Value::as_str).unwrap_or("").to_string();
                if symbol.is_empty() { continue; }
                let event = Event { kind, symbol, data:value.get("data").cloned().unwrap_or(Value::Null), received_at_ms:now_ms() };
                state.events.fetch_add(1, Ordering::Relaxed);
                let encoded = rmp_serde::to_vec_named(&event).map_err(|e| Error::Config(e.to_string()))?;
                let _ = tx.send(encoded);
                persist(&event, &cfg.journal, &cfg.clickhouse).await?;
            }
            Message::Ping(payload) => { ws.send(Message::Pong(payload)).await?; }
            Message::Close(_) => break,
            _ => {}
        }
    }
    state.ready.store(false, Ordering::Release);
    Ok(())
}

async fn tcp_client(mut stream: TcpStream, mut rx: broadcast::Receiver<Vec<u8>>) {
    while let Ok(payload) = rx.recv().await { if feed_tcp::write_frame(&mut stream, &payload).await.is_err() { break; } }
}

async fn tcp_server(listener: TcpListener, tx: broadcast::Sender<Vec<u8>>) -> Result<(), Error> { loop { let (stream, _) = listener.accept().await?; tokio::spawn(tcp_client(stream, tx.subscribe())); } }

async fn health_server(listener: TcpListener, state: State) -> Result<(), Error> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        let state = state.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let n = match stream.readable().await.and_then(|_| stream.try_read(&mut buf)) {
                Ok(n) => n,
                Err(_) => return,
            };
            let request = String::from_utf8_lossy(&buf[..n]).into_owned();
            let path = request.split_whitespace().nth(1).unwrap_or("/");
            let ready = state.ready.load(Ordering::Acquire);
            let status = if path == "/readyz" && !ready {
                "503 Service Unavailable"
            } else {
                "200 OK"
            };
            let body = if path == "/metrics" {
                format!(
                    "okx_feed_events_total {}\nokx_feed_unknown_events_total {}\nokx_feed_ready {}\nokx_feed_discovered_symbols {}\nokx_feed_subscription_batches_total {}\nokx_feed_subscription_limit_per_hour 480\n",
                    state.events.load(Ordering::Relaxed),
                    state.unknown.load(Ordering::Relaxed),
                    u8::from(ready),
                    state.discovered_symbols.load(Ordering::Relaxed),
                    state.subscription_batches.load(Ordering::Relaxed)
                )
            } else if path == "/readyz" {
                format!("{{\"ready\":{ready}}}")
            } else {
                "{\"status\":\"ok\"}".into()
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        });
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let cfg=Config::from_env()?; if let Some(ch)=&cfg.clickhouse { ensure_clickhouse(ch).await?; }
    let state=State::default(); let (tx,_)=broadcast::channel(1024);
    let tcp=TcpListener::bind(cfg.feed_addr).await?; let health=TcpListener::bind(cfg.health_addr).await?;
    tokio::spawn(tcp_server(tcp,tx.clone())); tokio::spawn(health_server(health,state.clone()));
    loop { match upstream(cfg.clone(),state.clone(),tx.clone()).await { Ok(())=>{}, Err(e)=>eprintln!("okx upstream error: {e}") }; state.ready.store(false,Ordering::Release); sleep(Duration::from_secs(cfg.reconnect_delay_secs)).await; }
}
