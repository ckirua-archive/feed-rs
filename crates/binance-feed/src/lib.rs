#![forbid(unsafe_code)]

pub mod clickhouse;
pub mod config;
pub mod core;
pub mod health;
pub mod normalize;
pub mod persistence;
pub mod server;
pub mod tcp;

pub use binance_feed_ws::{
    parse_futures_exchange_info, parse_spot_exchange_info, BinanceRestClient, DiscoveryError,
    DiscoveryFixtures, DiscoverySnapshot, FixtureTransport, MetadataDiscovery, RestRequest,
    RestTransport,
};
pub use config::{
    ConfigError, FeedConfig, DEFAULT_DEPTH5_MAX_SYMBOLS, DEFAULT_FEED_PORT, DEFAULT_HEALTH_PORT,
    DEFAULT_MAX_SYMBOLS,
};
pub use core::{FeedCore, FeedCoreError, FeedHealth, Readiness};
pub use health::HealthServer;
pub use normalize::{
    normalize_book_ticker, normalize_depth, normalize_trade, normalize_update, NormalizeError,
};
pub use server::FeedServer;
pub use tcp::*;

use crate::clickhouse::{encode_instruments_json_each_rows, ClickHouseConfig};
use binance_feed_ws::{BinanceUpdate, CombinedWsConfig, CombinedWsSession};
use binance_types::{MarketKind, SubscriptionKey, SymbolRegistry};
use persistence::{
    FanoutSink, JsonEachRowTransport, PersistenceConfig, ReqwestClickHouseTransport,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{watch, RwLock};

/// Compose loopback servers with the combined-stream ingestion tasks. Live
/// mode is deliberately explicit; callers must pass `BINANCE_FEED_LIVE=true`
/// before any network transport is used.
pub async fn run_live(config: FeedConfig, registry: SymbolRegistry) -> Result<(), std::io::Error> {
    let core = Arc::new(RwLock::new(
        FeedCore::from_registry_with_depth(registry.clone(), config.depth5_max_symbols)
            .map_err(|e| std::io::Error::other(e.to_string()))?,
    ));
    let persistence = PersistenceConfig::new(config.journal_path.clone())
        .with_queue_capacity(config.persistence_queue_capacity)
        .with_batch_size(config.persistence_batch_size);
    let (sink, clickhouse, clickhouse_transport) = if config.clickhouse_enabled {
        if config.clickhouse_host.trim().is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CLICKHOUSE_HOST is required when ClickHouse is enabled",
            ));
        }
        if config.clickhouse_user.trim().is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CLICKHOUSE_USER is required when ClickHouse is enabled",
            ));
        }
        if config.clickhouse_password.trim().is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "CLICKHOUSE_PASSWORD is required when ClickHouse is enabled",
            ));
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
        let snapshot = registry.snapshot();
        let body = match encode_instruments_json_each_rows(&snapshot, now_ms()) {
            Ok(body) => body,
            Err(error) => {
                let _ = sink.shutdown().await;
                return Err(std::io::Error::other(format!(
                    "ClickHouse instruments projection failed: {error}"
                )));
            }
        };
        if let Err(error) = transport
            .send_batch(clickhouse.instruments_insert_url(), body)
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

    let desired = core.read().await.desired_subscriptions().clone();
    let futures_keys: Vec<SubscriptionKey> = desired
        .iter()
        .filter(|key| key.market.is_future())
        .cloned()
        .collect();
    let spot_keys: Vec<SubscriptionKey> = desired
        .iter()
        .filter(|key| key.market.is_spot())
        .cloned()
        .collect();
    let futures_session = market_session(&config.futures_ws_url, &futures_keys)?;
    let spot_session = market_session(&config.spot_ws_url, &spot_keys)?;
    if futures_session.is_none() && spot_session.is_none() {
        let _ = sink.shutdown().await;
        return Err(std::io::Error::other(
            "no subscribable markets after discovery",
        ));
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut futures_task = futures_session.map(|session| {
        tokio::spawn(run_market_ingestion(
            session,
            MarketKind::Future,
            futures_keys,
            core.clone(),
            feed.clone(),
            sink.clone(),
            shutdown_rx.clone(),
            shutdown_tx.clone(),
        ))
    });
    let mut spot_task = spot_session.map(|session| {
        tokio::spawn(run_market_ingestion(
            session,
            MarketKind::Spot,
            spot_keys,
            core.clone(),
            feed.clone(),
            sink.clone(),
            shutdown_rx.clone(),
            shutdown_tx.clone(),
        ))
    });
    let mut feed_task = tokio::spawn(feed.clone().serve(feed_listener));
    let mut health_task = tokio::spawn(health.serve(health_listener));

    let outcome = match (futures_task.as_mut(), spot_task.as_mut()) {
        (Some(futures_task), Some(spot_task)) => tokio::select! {
            result = &mut *futures_task => join_result("futures websocket", result),
            result = &mut *spot_task => join_result("spot websocket", result),
            result = &mut feed_task => join_result("feed TCP server", result),
            result = &mut health_task => join_result("health server", result),
            result = tokio::signal::ctrl_c() => result.map_err(|e| std::io::Error::other(format!("shutdown signal: {e}"))),
        },
        (Some(futures_task), None) => tokio::select! {
            result = &mut *futures_task => join_result("futures websocket", result),
            result = &mut feed_task => join_result("feed TCP server", result),
            result = &mut health_task => join_result("health server", result),
            result = tokio::signal::ctrl_c() => result.map_err(|e| std::io::Error::other(format!("shutdown signal: {e}"))),
        },
        (None, Some(spot_task)) => tokio::select! {
            result = &mut *spot_task => join_result("spot websocket", result),
            result = &mut feed_task => join_result("feed TCP server", result),
            result = &mut health_task => join_result("health server", result),
            result = tokio::signal::ctrl_c() => result.map_err(|e| std::io::Error::other(format!("shutdown signal: {e}"))),
        },
        (None, None) => unreachable!("at least one market session exists"),
    };
    let _ = shutdown_tx.send(true);
    for task in [futures_task, spot_task, Some(feed_task), Some(health_task)]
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

fn market_session(
    endpoint: &str,
    keys: &[SubscriptionKey],
) -> Result<Option<CombinedWsSession>, std::io::Error> {
    if keys.is_empty() {
        return Ok(None);
    }
    let config =
        CombinedWsConfig::new(endpoint).map_err(|e| std::io::Error::other(e.to_string()))?;
    let mut session =
        CombinedWsSession::new(config).map_err(|e| std::io::Error::other(e.to_string()))?;
    session
        .set_desired(keys.iter())
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    Ok(Some(session))
}

#[allow(clippy::too_many_arguments)]
async fn run_market_ingestion(
    session: CombinedWsSession,
    kind: MarketKind,
    keys: Vec<SubscriptionKey>,
    core: Arc<RwLock<FeedCore>>,
    feed: FeedServer,
    sink: FanoutSink,
    shutdown: watch::Receiver<bool>,
    shutdown_tx: watch::Sender<bool>,
) -> Result<(), std::io::Error> {
    let market = match kind {
        MarketKind::Future => "futures",
        MarketKind::Spot => "spot",
    };
    let adapter_error = Arc::new(Mutex::new(None::<String>));
    // Combined-stream subscriptions live in the connection URL, so the first
    // decoded frame proves the whole stream set is active.
    let acknowledged = Arc::new(AtomicBool::new(false));
    let callback_error = adapter_error.clone();
    let callback_core = core.clone();
    let callback_feed = feed.clone();
    let callback_sink = sink.clone();
    let callback_shutdown = shutdown_tx.clone();
    let callback_keys = Arc::new(keys);
    let result = session
        .run(shutdown.clone(), move |update| {
            let callback_error = callback_error.clone();
            let callback_core = callback_core.clone();
            let callback_feed = callback_feed.clone();
            let callback_sink = callback_sink.clone();
            let callback_shutdown = callback_shutdown.clone();
            let callback_keys = callback_keys.clone();
            let acknowledged = acknowledged.clone();
            async move {
                if let BinanceUpdate::Error { code, message } = &update {
                    *callback_error.lock().expect("adapter error mutex poisoned") = Some(format!(
                        "{market} stream rejected (code {code:?}): {message}"
                    ));
                    let _ = callback_shutdown.send(true);
                    return;
                }
                {
                    let mut state = callback_core.write().await;
                    state.mark_connected();
                    if !acknowledged.swap(true, Ordering::SeqCst) {
                        state.acknowledge(callback_keys.iter().cloned());
                    }
                }
                let received_at_ms = update_received_at_ms(&update);
                match normalize_update(&update, kind) {
                    Ok(Some(event)) => {
                        callback_core.write().await.apply_event(event.clone());
                        if let Err(error) = callback_sink.submit(event.clone()).await {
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
                    Ok(None) => {}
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
            "{market} websocket stopped unexpectedly"
        ))),
        Err(error) => {
            core.write().await.mark_disconnected();
            Err(std::io::Error::other(error.to_string()))
        }
    }
}

fn update_received_at_ms(update: &BinanceUpdate) -> Option<u64> {
    match update {
        BinanceUpdate::Trade(value) => Some(value.received_at_ms),
        BinanceUpdate::BookTicker(value) => Some(value.received_at_ms),
        BinanceUpdate::Depth(value) => Some(value.received_at_ms),
        BinanceUpdate::SubscriptionAck { .. }
        | BinanceUpdate::Error { .. }
        | BinanceUpdate::Unknown { .. } => None,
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use binance_feed_ws::stream_name;
    use binance_types::{FeedChannel, MetadataSymbol, QuoteCurrency};

    #[test]
    fn desired_subscriptions_split_into_market_bound_stream_sets() {
        let registry = SymbolRegistry::from_metadata([
            MetadataSymbol::future("BTCUSDT", "PERPETUAL"),
            MetadataSymbol::spot("ETHUSDT", "ETH", QuoteCurrency::Usdt),
        ])
        .unwrap();
        let core = FeedCore::from_registry_with_depth(registry, 1).unwrap();
        let desired = core.desired_subscriptions();
        // Futures BTC gets trades+ticker+depth5; spot ETH gets trades+ticker only (depth budget=1).
        assert_eq!(desired.len(), 5);
        let futures_streams: Vec<String> = desired
            .iter()
            .filter(|key| key.market.is_future())
            .map(|key| stream_name(key).unwrap())
            .collect();
        let spot_streams: Vec<String> = desired
            .iter()
            .filter(|key| key.market.is_spot())
            .map(|key| stream_name(key).unwrap())
            .collect();
        assert_eq!(
            futures_streams,
            [
                "btcusdt@aggTrade",
                "btcusdt@bookTicker",
                "btcusdt@depth5@100ms"
            ]
        );
        assert_eq!(spot_streams, ["ethusdt@trade", "ethusdt@bookTicker"]);
        assert!(desired.iter().any(|key| key.channel == FeedChannel::Depth5));
    }

    #[test]
    fn market_sessions_are_created_only_for_populated_markets() {
        let registry =
            SymbolRegistry::from_metadata([MetadataSymbol::future("BTCUSDT", "PERPETUAL")])
                .unwrap();
        let core = FeedCore::from_registry_with_depth(registry, 1).unwrap();
        let desired = core.desired_subscriptions();
        let futures_keys: Vec<SubscriptionKey> = desired
            .iter()
            .filter(|key| key.market.is_future())
            .cloned()
            .collect();
        let spot_keys: Vec<SubscriptionKey> = desired
            .iter()
            .filter(|key| key.market.is_spot())
            .cloned()
            .collect();
        let futures_session =
            market_session(binance_feed_ws::FUTURES_COMBINED_ENDPOINT, &futures_keys)
                .unwrap()
                .expect("futures session");
        assert_eq!(
            futures_session.connection_url().unwrap(),
            "wss://fstream.binance.com/stream?streams=btcusdt@aggTrade/btcusdt@bookTicker/btcusdt@depth5@100ms"
        );
        assert!(market_session(binance_feed_ws::SPOT_COMBINED_ENDPOINT, &spot_keys)
            .unwrap()
            .is_none());
    }
}
