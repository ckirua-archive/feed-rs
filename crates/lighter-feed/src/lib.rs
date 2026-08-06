#![forbid(unsafe_code)]

//! Lighter public market-data feed service: REST market discovery, websocket
//! ingestion (trades + top-of-book ticker), journal-first persistence with
//! optional ClickHouse fanout, MessagePack TCP fanout on 127.0.0.1:6603, and
//! HTTP health on 127.0.0.1:6604.

pub mod clickhouse;
pub mod config;
pub mod core;
pub mod health;
pub mod journal;
pub mod metadata;
pub mod normalize;
pub mod persistence;
pub mod server;

pub use config::{ConfigError, FeedConfig, DEFAULT_FEED_PORT, DEFAULT_HEALTH_PORT, DEFAULT_MAX_SYMBOLS};
pub use core::{FeedCore, FeedCoreError, FeedHealth, Readiness};
pub use health::HealthServer;
pub use metadata::{
    cap_markets, parse_order_books, DiscoveryError, DiscoveryFixtures, FixtureTransport, LighterRestClient,
    MetadataDiscovery, RestRequest, RestTransport,
};
pub use normalize::{normalize_ticker, normalize_trades, normalize_update, NormalizeError};
pub use persistence::{
    FanoutSink, JsonEachRowTransport, PersistenceConfig, PersistenceError, PersistenceMetrics,
    PersistenceSnapshot, ReqwestClickHouseTransport,
};
pub use server::FeedServer;

use crate::clickhouse::{encode_instruments_json_each_rows, ClickHouseConfig};
use lighter_feed_ws::{LighterUpdate, LighterWsConfig, LighterWsSession};
use lighter_types::{FeedEvent, SymbolRegistry, WsStatus};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{watch, RwLock};

/// Compose loopback servers with the websocket ingestion task. Live mode is
/// deliberately explicit; callers must pass `LIGHTER_FEED_LIVE=true` before
/// any network transport is used.
pub async fn run_live(config: FeedConfig, registry: SymbolRegistry) -> Result<(), std::io::Error> {
    let core = Arc::new(RwLock::new(
        FeedCore::from_registry(registry.clone()).map_err(|e| std::io::Error::other(e.to_string()))?,
    ));
    let persistence = PersistenceConfig::new(config.journal_path.clone())
        .with_queue_capacity(config.persistence_queue_capacity)
        .with_batch_size(config.persistence_batch_size);
    let (sink, clickhouse, clickhouse_transport) = if config.clickhouse_enabled {
        let endpoint = format!("http://{}:{}", config.clickhouse_host, config.clickhouse_http_port);
        let clickhouse = ClickHouseConfig::new(endpoint, config.clickhouse_database.clone(), clickhouse::DEFAULT_TABLE);
        let transport = Arc::new(
            ReqwestClickHouseTransport::new(
                config.clickhouse_user.clone(),
                config.clickhouse_password.clone(),
                Duration::from_secs(30),
            )
            .map_err(|e| std::io::Error::other(format!("ClickHouse transport setup failed: {e}")))?,
        );
        let sink = FanoutSink::start(persistence.with_clickhouse(clickhouse.clone()), Some(transport.clone()))
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        (sink, Some(clickhouse), Some(transport))
    } else {
        (
            FanoutSink::start_journal(persistence).map_err(|e| std::io::Error::other(e.to_string()))?,
            None,
            None,
        )
    };
    if let (Some(clickhouse), Some(transport)) = (&clickhouse, &clickhouse_transport) {
        let body = match encode_instruments_json_each_rows(&registry.snapshot(), now_ms()) {
            Ok(body) => body,
            Err(error) => {
                let _ = sink.shutdown().await;
                return Err(std::io::Error::other(format!("ClickHouse instruments projection failed: {error}")));
            }
        };
        if let Err(error) = transport.send_batch(clickhouse.instruments_insert_url(), body).await {
            let _ = sink.shutdown().await;
            return Err(std::io::Error::other(format!("ClickHouse instruments startup insert failed: {error}")));
        }
    }

    let feed_listener = tokio::net::TcpListener::bind((config.feed_host.as_str(), config.feed_port)).await?;
    let health_listener = tokio::net::TcpListener::bind((config.health_host.as_str(), config.health_port)).await?;
    let feed = FeedServer::new(core.clone()).with_max_frame(config.tcp_max_frame_bytes);
    let health = HealthServer::new(core.clone()).with_persistence(sink.metrics(), config.persistence_ready_percent);

    let ws_config =
        LighterWsConfig::new(config.ws_url.clone()).map_err(|e| std::io::Error::other(e.to_string()))?;
    let mut ws_session = LighterWsSession::new(ws_config).map_err(|e| std::io::Error::other(e.to_string()))?;
    ws_session.set_desired(core.read().await.desired_subscriptions().iter().copied());

    let startup_snapshot = FeedEvent::SymbolsSnapshot { snapshot: registry.snapshot(), received_at_ms: now_ms() };
    sink.submit(startup_snapshot.clone()).await.map_err(|e| std::io::Error::other(e.to_string()))?;
    feed.publish(&startup_snapshot);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut ws_task = tokio::spawn(run_ws_ingestion(
        ws_session,
        core.clone(),
        feed.clone(),
        sink.clone(),
        shutdown_rx,
        shutdown_tx.clone(),
    ));
    let mut feed_task = tokio::spawn(feed.clone().serve(feed_listener));
    let mut health_task = tokio::spawn(health.serve(health_listener));

    let outcome = tokio::select! {
        result = &mut ws_task => join_result("websocket ingestion", result),
        result = &mut feed_task => join_result("feed TCP server", result),
        result = &mut health_task => join_result("health server", result),
        result = tokio::signal::ctrl_c() => result.map_err(|e| std::io::Error::other(format!("shutdown signal: {e}"))),
    };
    let _ = shutdown_tx.send(true);
    for task in [&mut ws_task, &mut feed_task, &mut health_task] {
        if !task.is_finished() {
            task.abort();
            let _ = task.await;
        }
    }
    if let Err(error) = sink.shutdown().await {
        return Err(std::io::Error::other(format!("persistence shutdown failed: {error}")));
    }
    outcome
}

fn join_result<T>(
    name: &str,
    result: Result<Result<T, std::io::Error>, tokio::task::JoinError>,
) -> Result<(), std::io::Error> {
    match result {
        Ok(Ok(_)) => Err(std::io::Error::other(format!("{name} stopped unexpectedly"))),
        Ok(Err(error)) => Err(std::io::Error::other(format!("{name} failed: {error}"))),
        Err(error) => Err(std::io::Error::other(format!("{name} task failed: {error}"))),
    }
}

async fn run_ws_ingestion(
    session: LighterWsSession,
    core: Arc<RwLock<FeedCore>>,
    feed: FeedServer,
    sink: FanoutSink,
    shutdown: watch::Receiver<bool>,
    shutdown_tx: watch::Sender<bool>,
) -> Result<(), std::io::Error> {
    let adapter_error = Arc::new(Mutex::new(None::<String>));
    let callback_error = adapter_error.clone();
    let callback_core = core.clone();
    let callback_feed = feed.clone();
    let callback_sink = sink.clone();
    let callback_shutdown = shutdown_tx.clone();
    let result = session
        .run(shutdown.clone(), move |update| {
            let callback_error = callback_error.clone();
            let callback_core = callback_core.clone();
            let callback_feed = callback_feed.clone();
            let callback_sink = callback_sink.clone();
            let callback_shutdown = callback_shutdown.clone();
            async move {
                match &update {
                    LighterUpdate::Subscribed { key, .. } => {
                        let mut state = callback_core.write().await;
                        state.mark_connected();
                        if let Some(key) = key {
                            state.acknowledge([*key]);
                        }
                        return;
                    }
                    LighterUpdate::Error { message } => {
                        // Rate-limit / transient server errors should tear the
                        // socket down for reconnect rather than kill the process.
                        let transient = message.contains("Too Many Inflight")
                            || message.contains("30010");
                        if transient {
                            let mut state = callback_core.write().await;
                            state.mark_disconnected();
                            return;
                        }
                        *callback_error.lock().expect("adapter error mutex poisoned") =
                            Some(format!("Lighter websocket error: {message}"));
                        let _ = callback_shutdown.send(true);
                        return;
                    }
                    LighterUpdate::Unknown { .. } => return,
                    LighterUpdate::Trades(_) | LighterUpdate::Ticker(_) => {}
                }
                let received_at_ms = update_received_at_ms(&update);
                let mut state = callback_core.write().await;
                state.mark_connected();
                let normalized = normalize_update(&update, state.registry());
                match normalized {
                    Ok(Some(event)) => {
                        state.apply_event(&event);
                        drop(state);
                        if let Err(error) = callback_sink.submit(event.clone()).await {
                            *callback_error.lock().expect("adapter error mutex poisoned") =
                                Some(format!("persistence submission failed: {error}"));
                            let _ = callback_shutdown.send(true);
                            return;
                        }
                        callback_feed.publish(&event);
                        if let Some(received_at_ms) = received_at_ms {
                            callback_sink
                                .record_receive_to_publish_latency_ms(now_ms().saturating_sub(received_at_ms));
                        }
                    }
                    Ok(None) => {}
                    // Updates for market indices outside the capped launch
                    // registry are skipped rather than fatal.
                    Err(NormalizeError::UnknownMarket(_)) => {}
                    Err(error) => {
                        *callback_error.lock().expect("adapter error mutex poisoned") = Some(error.to_string());
                        let _ = callback_shutdown.send(true);
                    }
                }
            }
        })
        .await;
    if let Some(error) = adapter_error.lock().expect("adapter error mutex poisoned").take() {
        return Err(std::io::Error::other(error));
    }
    match result {
        Ok(()) if *shutdown.borrow() => Ok(()),
        Ok(()) => Err(std::io::Error::other("websocket ingestion stopped unexpectedly")),
        Err(error) => {
            let mut state = core.write().await;
            state.mark_disconnected();
            drop(state);
            let status = FeedEvent::WsStatus(WsStatus {
                status: lighter_types::WsConnectionStatus::Failed,
                received_at_ms: now_ms(),
                detail: Some(error.to_string()),
            });
            let _ = sink.submit(status.clone()).await;
            feed.publish(&status);
            Err(std::io::Error::other(error.to_string()))
        }
    }
}

fn update_received_at_ms(update: &LighterUpdate) -> Option<u64> {
    match update {
        LighterUpdate::Trades(value) => Some(value.received_at_ms),
        LighterUpdate::Ticker(value) => Some(value.received_at_ms),
        LighterUpdate::Subscribed { .. } | LighterUpdate::Error { .. } | LighterUpdate::Unknown { .. } => None,
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as u64)
        .unwrap_or_default()
}
