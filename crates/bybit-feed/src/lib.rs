#![forbid(unsafe_code)]

//! Bybit v5 public market-data feed service: journal-first persistence,
//! loopback MessagePack TCP fanout, HTTP observability, and one public
//! websocket ingestion task per category (linear, spot).

pub mod config;
pub mod core;
pub mod health;
pub mod normalize;
pub mod persistence;
pub mod projection;
pub mod server;
pub mod tcp;

pub use bybit_feed_ws::{
    parse_instruments_info, BybitRestClient, DiscoveryError, DiscoveryFixtures, DiscoverySnapshot,
    FixtureTransport, MetadataDiscovery, RestRequest, RestTransport,
};
use bybit_feed_ws::{PublicUpdate, PublicWsConfig, PublicWsSession};
use bybit_types::{JournalSource, MarketKind, SymbolRegistry};
pub use config::{ConfigError, FeedConfig, DEFAULT_FEED_PORT, DEFAULT_HEALTH_PORT};
pub use core::{FeedCore, FeedCoreError, FeedHealth, Readiness};
pub use health::HealthServer;
pub use normalize::{
    normalize_orderbook, normalize_public_update, normalize_ticker, normalize_trades, NormalizeError,
};
use persistence::{FanoutSink, PersistenceConfig, ReqwestClickHouseTransport};
use projection::{encode_instruments_json_each_rows, ClickHouseConfig};
pub use server::FeedServer;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
pub use tcp::*;
use tokio::sync::{watch, RwLock};

/// Compose loopback servers with per-category websocket ingestion tasks. Live
/// mode is deliberately explicit; callers must pass `BYBIT_FEED_LIVE=true`
/// before any network transport is used.
pub async fn run_live(config: FeedConfig, registry: SymbolRegistry) -> Result<(), std::io::Error> {
    let core = Arc::new(RwLock::new(
        FeedCore::from_registry(registry.clone())
            .map_err(|e| std::io::Error::other(e.to_string()))?,
    ));
    let persistence = PersistenceConfig::new(config.journal_path.clone())
        .with_queue_capacity(config.persistence_queue_capacity)
        .with_batch_size(config.persistence_batch_size);
    let (sink, clickhouse, clickhouse_transport) = if config.clickhouse_enabled {
        for (key, value) in [
            ("CLICKHOUSE_HOST", &config.clickhouse_host),
            ("CLICKHOUSE_USER", &config.clickhouse_user),
            ("CLICKHOUSE_PASSWORD", &config.clickhouse_password),
        ] {
            if value.trim().is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("{key} is required when ClickHouse is enabled"),
                ));
            }
        }
        let endpoint = format!(
            "http://{}:{}",
            config.clickhouse_host, config.clickhouse_http_port
        );
        let clickhouse =
            ClickHouseConfig::new(endpoint, config.clickhouse_database.clone(), "feed_events");
        let transport = Arc::new(
            ReqwestClickHouseTransport::new(
                config.clickhouse_user.clone(),
                config.clickhouse_password.clone(),
                Duration::from_secs(30),
            )
            .map_err(|e| {
                std::io::Error::other(format!("ClickHouse transport setup failed: {e}"))
            })?,
        );
        let sink = FanoutSink::start(
            persistence.with_clickhouse(clickhouse.clone()),
            Some(transport.clone()),
        )
        .map_err(|e| std::io::Error::other(e.to_string()))?;
        (sink, Some(clickhouse), Some(transport))
    } else {
        (
            FanoutSink::start_journal(persistence)
                .map_err(|e| std::io::Error::other(e.to_string()))?,
            None,
            None,
        )
    };
    if let (Some(clickhouse), Some(transport)) = (&clickhouse, &clickhouse_transport) {
        let body = match encode_instruments_json_each_rows(&registry.snapshot(), now_ms()) {
            Ok(body) => body,
            Err(error) => {
                let _ = sink.shutdown().await;
                return Err(std::io::Error::other(format!(
                    "ClickHouse instruments projection failed: {error}"
                )));
            }
        };
        if let Err(error) = crate::persistence::JsonEachRowTransport::send_batch(
            transport.as_ref(),
            clickhouse.instruments_insert_url(),
            body,
        )
        .await
        {
            let _ = sink.shutdown().await;
            return Err(std::io::Error::other(format!(
                "ClickHouse instruments startup insert failed: {error}"
            )));
        }
    }
    let feed_listener =
        tokio::net::TcpListener::bind((config.feed_host.as_str(), config.feed_port)).await?;
    let health_listener =
        tokio::net::TcpListener::bind((config.health_host.as_str(), config.health_port)).await?;
    let feed = FeedServer::new(core.clone()).with_max_frame(config.tcp_max_frame_bytes);
    let health = HealthServer::new(core.clone())
        .with_persistence(sink.metrics(), config.persistence_ready_percent);

    let linear_session = category_session(&config.linear_ws_url, &registry, MarketKind::Linear)?;
    let spot_session = category_session(&config.spot_ws_url, &registry, MarketKind::Spot)?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut linear_task = linear_session.map(|session| {
        tokio::spawn(run_ingestion(
            session,
            MarketKind::Linear,
            core.clone(),
            feed.clone(),
            sink.clone(),
            shutdown_rx.clone(),
            shutdown_tx.clone(),
        ))
    });
    let mut spot_task = spot_session.map(|session| {
        tokio::spawn(run_ingestion(
            session,
            MarketKind::Spot,
            core.clone(),
            feed.clone(),
            sink.clone(),
            shutdown_rx.clone(),
            shutdown_tx.clone(),
        ))
    });
    let mut feed_task = tokio::spawn(feed.clone().serve(feed_listener));
    let mut health_task = tokio::spawn(health.serve(health_listener));

    let outcome = tokio::select! {
        result = wait_optional(&mut linear_task), if linear_task.is_some() => join_result("linear websocket", result),
        result = wait_optional(&mut spot_task), if spot_task.is_some() => join_result("spot websocket", result),
        result = &mut feed_task => join_result("feed TCP server", result),
        result = &mut health_task => join_result("health server", result),
        result = tokio::signal::ctrl_c() => result.map_err(|e| std::io::Error::other(format!("shutdown signal: {e}"))),
    };
    let _ = shutdown_tx.send(true);
    for task in [Some(feed_task), Some(health_task), linear_task, spot_task]
        .into_iter()
        .flatten()
    {
        if !task.is_finished() {
            task.abort();
            let _ = task.await;
        }
    }
    if let Err(error) = sink.shutdown().await {
        return Err(std::io::Error::other(format!(
            "persistence shutdown failed: {error}"
        )));
    }
    outcome
}

type IngestionTask = tokio::task::JoinHandle<Result<(), std::io::Error>>;

async fn wait_optional(
    task: &mut Option<IngestionTask>,
) -> Result<Result<(), std::io::Error>, tokio::task::JoinError> {
    match task.as_mut() {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}

fn category_session(
    endpoint: &str,
    registry: &SymbolRegistry,
    kind: MarketKind,
) -> Result<Option<PublicWsSession>, std::io::Error> {
    let has_markets = registry
        .symbols()
        .iter()
        .any(|symbol| symbol.is_active() && symbol.key.kind == kind);
    if !has_markets {
        return Ok(None);
    }
    let config = PublicWsConfig::new(endpoint).map_err(|e| std::io::Error::other(e.to_string()))?;
    let mut session =
        PublicWsSession::new(config).map_err(|e| std::io::Error::other(e.to_string()))?;
    session.reconcile(registry, kind);
    Ok(Some(session))
}

fn journal_source(kind: MarketKind) -> JournalSource {
    match kind {
        MarketKind::Linear => JournalSource::Linear,
        MarketKind::Spot => JournalSource::Spot,
    }
}

fn join_result<T>(
    name: &str,
    result: Result<Result<T, std::io::Error>, tokio::task::JoinError>,
) -> Result<(), std::io::Error> {
    match result {
        Ok(Ok(_)) => Err(std::io::Error::other(format!(
            "{name} stopped unexpectedly"
        ))),
        Ok(Err(error)) => Err(std::io::Error::other(format!("{name} failed: {error}"))),
        Err(error) => Err(std::io::Error::other(format!(
            "{name} task failed: {error}"
        ))),
    }
}

async fn run_ingestion(
    session: PublicWsSession,
    kind: MarketKind,
    core: Arc<RwLock<FeedCore>>,
    feed: FeedServer,
    sink: FanoutSink,
    shutdown: watch::Receiver<bool>,
    shutdown_tx: watch::Sender<bool>,
) -> Result<(), std::io::Error> {
    let desired = session.desired().clone();
    let adapter_error = Arc::new(Mutex::new(None::<String>));
    let callback_error = adapter_error.clone();
    let callback_core = core.clone();
    let callback_feed = feed.clone();
    let callback_sink = sink.clone();
    let callback_shutdown = shutdown_tx.clone();
    let source = journal_source(kind);
    let result = session
        .run(shutdown.clone(), move |update| {
            let callback_error = callback_error.clone();
            let callback_core = callback_core.clone();
            let callback_feed = callback_feed.clone();
            let callback_sink = callback_sink.clone();
            let callback_shutdown = callback_shutdown.clone();
            let desired = desired.clone();
            async move {
                if let PublicUpdate::Subscription(ack) = &update {
                    if !ack.success {
                        let reason = ack
                            .ret_msg
                            .clone()
                            .unwrap_or_else(|| "subscription rejected".into());
                        *callback_error.lock().expect("adapter error mutex poisoned") =
                            Some(reason);
                        let _ = callback_shutdown.send(true);
                        return;
                    }
                    // Bybit acks echo only the request ID, never the topics;
                    // this runtime subscribes its full per-category set on
                    // connect, so a successful ack covers that set.
                    let mut state = callback_core.write().await;
                    state.mark_connected();
                    state.acknowledge(desired.iter().cloned());
                    return;
                }
                let received_at_ms = public_received_at_ms(&update);
                match normalize_public_update(&update, kind) {
                    Ok(Some(event)) => {
                        let mut state = callback_core.write().await;
                        state.mark_connected();
                        state.apply_event(event.clone());
                        drop(state);
                        if let Err(error) = callback_sink.submit_from(source, event.clone()).await {
                            *callback_error.lock().expect("adapter error mutex poisoned") =
                                Some(format!("persistence submission failed: {error}"));
                            let _ = callback_shutdown.send(true);
                            return;
                        }
                        callback_feed.publish(event);
                        if let Some(received_at_ms) = received_at_ms {
                            callback_sink.record_receive_to_publish_latency_ms(
                                now_ms().saturating_sub(received_at_ms),
                            );
                        }
                    }
                    Ok(None) => {
                        if !matches!(update, PublicUpdate::Unknown { .. }) {
                            callback_core.write().await.mark_connected();
                        }
                    }
                    Err(error) => {
                        *callback_error.lock().expect("adapter error mutex poisoned") =
                            Some(error.to_string());
                        let _ = callback_shutdown.send(true);
                    }
                }
            }
        })
        .await;
    if let Some(error) = adapter_error
        .lock()
        .expect("adapter error mutex poisoned")
        .take()
    {
        return Err(std::io::Error::other(error));
    }
    match result {
        Ok(()) if *shutdown.borrow() => Ok(()),
        Ok(()) => Err(std::io::Error::other(format!(
            "{} websocket stopped unexpectedly",
            kind.category()
        ))),
        Err(error) => {
            core.write().await.mark_disconnected();
            Err(std::io::Error::other(error.to_string()))
        }
    }
}

fn public_received_at_ms(update: &PublicUpdate) -> Option<u64> {
    match update {
        PublicUpdate::Trades(value) => Some(value.received_at_ms),
        PublicUpdate::Ticker(value) => Some(value.received_at_ms),
        PublicUpdate::Orderbook(value) => Some(value.received_at_ms),
        PublicUpdate::Subscription(_) | PublicUpdate::Pong | PublicUpdate::Unknown { .. } => None,
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bybit_types::MetadataSymbol;

    #[test]
    fn category_sessions_cover_only_active_markets_of_their_kind() {
        let registry = SymbolRegistry::from_metadata([
            MetadataSymbol::linear("BTCUSDT", "linear"),
            MetadataSymbol::linear("ETHUSDT", "linear"),
            MetadataSymbol::spot("BTCUSDT", "BTC", "USDT"),
        ])
        .unwrap();
        let linear = category_session(
            bybit_feed_ws::LINEAR_WS_ENDPOINT,
            &registry,
            MarketKind::Linear,
        )
        .unwrap()
        .expect("linear markets exist");
        // Three channels (publicTrade + tickers + orderbook.1) per market.
        assert_eq!(linear.desired().len(), 6);
        assert!(linear
            .desired()
            .iter()
            .all(|key| key.market.kind == MarketKind::Linear));
        let topics = linear
            .desired()
            .iter()
            .map(bybit_types::SubscriptionKey::topic)
            .collect::<Vec<_>>();
        assert!(topics.contains(&"publicTrade.BTCUSDT".to_owned()));
        assert!(topics.contains(&"tickers.ETHUSDT".to_owned()));
        assert!(topics.contains(&"orderbook.1.BTCUSDT".to_owned()));
        assert!(topics.iter().all(|topic| {
            topic.starts_with("publicTrade.")
                || topic.starts_with("tickers.")
                || topic.starts_with("orderbook.1.")
        }));

        let spot = category_session(bybit_feed_ws::SPOT_WS_ENDPOINT, &registry, MarketKind::Spot)
            .unwrap()
            .expect("spot markets exist");
        assert_eq!(spot.desired().len(), 3);

        let linear_only =
            SymbolRegistry::from_metadata([MetadataSymbol::linear("BTCUSDT", "linear")]).unwrap();
        assert!(category_session(
            bybit_feed_ws::SPOT_WS_ENDPOINT,
            &linear_only,
            MarketKind::Spot
        )
        .unwrap()
        .is_none());
    }
}
