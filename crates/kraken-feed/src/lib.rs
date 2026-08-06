#![forbid(unsafe_code)]

pub mod config;
pub mod core;
pub mod health;
pub mod metadata;
pub mod normalize;
pub mod persistence;
pub mod server;
pub mod tcp;

pub use config::{ConfigError, FeedConfig, DEFAULT_FEED_PORT, DEFAULT_HEALTH_PORT};
pub use core::{FeedCore, FeedCoreError, FeedHealth, Readiness};
pub use health::HealthServer;
use kraken_clickhouse::{encode_instruments_json_each_rows, ClickHouseConfig};
use kraken_feed_ws::{
    FuturesUpdate, FuturesWsConfig, FuturesWsSession, SpotFeed, SpotSubscription, SpotUpdate,
    SpotWsV2Config, SpotWsV2Session,
};
use kraken_types::{FeedChannel, MarketKind, RegistrySnapshot, SubscriptionKey, SymbolRegistry};
pub use metadata::{
    parse_futures_instruments, parse_spot_asset_pairs, DiscoveryError, DiscoveryFixtures,
    DiscoverySnapshot, FixtureTransport, KrakenRestClient, MetadataDiscovery, RestRequest,
    RestTransport,
};
pub use normalize::{
    normalize_futures, normalize_futures_update, normalize_json, normalize_spot, NormalizeError,
};
use persistence::{
    FanoutSink, JsonEachRowTransport, PersistenceConfig, ReqwestClickHouseTransport,
};
use serde_json::Value;
pub use server::FeedServer;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
pub use tcp::*;
use tokio::sync::{watch, RwLock};

/// Compose loopback servers with the futures websocket ingestion task. Live mode
/// is deliberately explicit; callers must pass `KRAKEN_FEED_LIVE=true` before
/// any network transport is used.
pub async fn run_live(config: FeedConfig, registry: SymbolRegistry) -> Result<(), std::io::Error> {
    let spot_symbols = spot_runtime_symbols(&registry, config.spot_enabled, config.spot_max_pairs);
    let futures_registry =
        futures_runtime_registry(registry.clone(), config.futures_max_instruments)?;
    let instrument_snapshot = if config.clickhouse_enabled {
        Some(runtime_registry_snapshot(
            &registry,
            &futures_registry,
            &spot_symbols,
        )?)
    } else {
        None
    };
    let core = Arc::new(RwLock::new(
        FeedCore::from_registry(futures_registry)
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
    if let (Some(instrument_snapshot), Some(clickhouse), Some(transport)) =
        (&instrument_snapshot, &clickhouse, &clickhouse_transport)
    {
        let body = match encode_instruments_json_each_rows(instrument_snapshot, now_ms()) {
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
    let ws_config = FuturesWsConfig::new(config.futures_ws_url.clone())
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    let mut ws_session =
        FuturesWsSession::new(ws_config).map_err(|e| std::io::Error::other(e.to_string()))?;
    let desired = core.read().await.desired_subscriptions().clone();
    ws_session.set_desired(desired);
    let spot_session = if spot_symbols.is_empty() || !config.spot_enabled {
        None
    } else {
        Some(
            SpotWsV2Session::new(
                SpotWsV2Config::new(config.spot_ws_url.clone())
                    .map_err(|e| std::io::Error::other(e.to_string()))?,
            )
            .map_err(|e| std::io::Error::other(e.to_string()))?,
        )
    };
    let spot_subscriptions =
        spot_subscriptions(&spot_symbols).map_err(|e| std::io::Error::other(e.to_string()))?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut ws_task = tokio::spawn(run_futures_ingestion(
        ws_session,
        core.clone(),
        feed.clone(),
        sink.clone(),
        shutdown_rx.clone(),
        shutdown_tx.clone(),
    ));
    let mut feed_task = tokio::spawn(feed.clone().serve(feed_listener));
    let mut health_task = tokio::spawn(health.serve(health_listener));
    let mut spot_task = spot_session.map(|session| {
        tokio::spawn(run_spot_ingestion(
            session,
            spot_subscriptions,
            feed.clone(),
            sink.clone(),
            shutdown_rx,
            shutdown_tx.clone(),
        ))
    });

    let outcome = if let Some(task) = spot_task.as_mut() {
        tokio::select! {
            result = &mut ws_task => join_result("futures websocket", result),
            result = &mut *task => join_result("spot websocket", result),
            result = &mut feed_task => join_result("feed TCP server", result),
            result = &mut health_task => join_result("health server", result),
            result = tokio::signal::ctrl_c() => result.map_err(|e| std::io::Error::other(format!("shutdown signal: {e}"))),
        }
    } else {
        tokio::select! {
            result = &mut ws_task => join_result("futures websocket", result),
            result = &mut feed_task => join_result("feed TCP server", result),
            result = &mut health_task => join_result("health server", result),
            result = tokio::signal::ctrl_c() => result.map_err(|e| std::io::Error::other(format!("shutdown signal: {e}"))),
        }
    };
    let _ = shutdown_tx.send(true);
    if !ws_task.is_finished() {
        ws_task.abort();
        let _ = ws_task.await;
    }
    if !feed_task.is_finished() {
        feed_task.abort();
        let _ = feed_task.await;
    }
    if !health_task.is_finished() {
        health_task.abort();
        let _ = health_task.await;
    }
    if let Some(task) = spot_task {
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
fn futures_runtime_registry(
    registry: SymbolRegistry,
    max: Option<usize>,
) -> Result<SymbolRegistry, std::io::Error> {
    let symbols = registry
        .snapshot()
        .symbols
        .into_iter()
        .filter(|symbol| symbol.key.is_future())
        .take(max.unwrap_or(usize::MAX))
        .collect::<Vec<_>>();
    SymbolRegistry::new(symbols).map_err(|error| std::io::Error::other(error.to_string()))
}
fn runtime_registry_snapshot(
    registry: &SymbolRegistry,
    futures_registry: &SymbolRegistry,
    spot_symbols: &[String],
) -> Result<RegistrySnapshot, std::io::Error> {
    let mut symbols = futures_registry.snapshot().symbols;
    symbols.extend(
        spot_symbols
            .iter()
            .filter_map(|symbol| registry.lookup_symbol(symbol))
            .cloned(),
    );
    SymbolRegistry::new(symbols)
        .map(|registry| registry.snapshot())
        .map_err(|error| std::io::Error::other(error.to_string()))
}

fn spot_runtime_symbols(registry: &SymbolRegistry, enabled: bool, max_pairs: usize) -> Vec<String> {
    if !enabled || max_pairs == 0 {
        return Vec::new();
    }
    registry
        .symbols()
        .iter()
        .filter(|symbol| symbol.key.kind == MarketKind::Spot && symbol.is_active())
        .map(|symbol| symbol.key.symbol.clone())
        .take(max_pairs)
        .collect()
}

fn spot_subscriptions(
    symbols: &[String],
) -> Result<Vec<SpotSubscription>, kraken_feed_ws::SessionError> {
    if symbols.is_empty() {
        return Ok(Vec::new());
    }
    [SpotFeed::Book, SpotFeed::Trades, SpotFeed::Ticker]
        .into_iter()
        .map(|feed| {
            SpotSubscription::new(feed, symbols.iter().cloned())
                .map_err(|e| kraken_feed_ws::SessionError::Config(e))
        })
        .collect()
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

async fn run_futures_ingestion(
    session: FuturesWsSession,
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
                if let FuturesUpdate::Subscription(ack) = &update {
                    if ack.event == "error" {
                        let reason = ack
                            .message
                            .clone()
                            .unwrap_or_else(|| "futures subscription rejected".into());
                        *callback_error.lock().expect("adapter error mutex poisoned") =
                            Some(reason);
                        let _ = callback_shutdown.send(true);
                        return;
                    }
                    if ack.event == "subscribed" {
                        let keys = acknowledged_keys(ack.feed.as_deref(), &ack.product_ids);
                        let mut state = callback_core.write().await;
                        state.mark_connected();
                        state.acknowledge(keys);
                        return;
                    }
                }
                let received_at_ms = futures_received_at_ms(&update);
                match normalize_futures_update(&update) {
                    Ok(Some(event)) => {
                        let mut state = callback_core.write().await;
                        state.mark_connected();
                        state.apply_event(event.clone());
                        drop(state);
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
                    Ok(None) => {
                        if !matches!(update, FuturesUpdate::Unknown { .. }) {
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
        Ok(()) => Err(std::io::Error::other(
            "futures websocket stopped unexpectedly",
        )),
        Err(error) => {
            core.write().await.mark_disconnected();
            Err(std::io::Error::other(error.to_string()))
        }
    }
}
async fn run_spot_ingestion(
    session: SpotWsV2Session,
    subscriptions: Vec<SpotSubscription>,
    feed: FeedServer,
    sink: FanoutSink,
    shutdown: watch::Receiver<bool>,
    shutdown_tx: watch::Sender<bool>,
) -> Result<(), std::io::Error> {
    let callback_error = Arc::new(Mutex::new(None::<String>));
    let callback_error_ref = callback_error.clone();
    let callback_feed = feed.clone();
    let callback_sink = sink.clone();
    let callback_shutdown = shutdown_tx.clone();
    let result = session
        .run(subscriptions, shutdown.clone(), move |update| {
            let callback_error = callback_error_ref.clone();
            let callback_feed = callback_feed.clone();
            let callback_sink = callback_sink.clone();
            let callback_shutdown = callback_shutdown.clone();
            async move {
                match update {
                    SpotUpdate::Subscription(ack) if !ack.success => {
                        let reason = ack
                            .error
                            .unwrap_or_else(|| "spot subscription rejected".into());
                        *callback_error
                            .lock()
                            .expect("spot adapter error mutex poisoned") = Some(reason);
                        let _ = callback_shutdown.send(true);
                    }
                    SpotUpdate::Data(value) => {
                        let received_at_ms = now_ms();
                        match normalize_spot_events(&value, received_at_ms) {
                            Ok(events) => {
                                for event in events {
                                    if let Err(error) = callback_sink.submit(event.clone()).await {
                                        *callback_error
                                            .lock()
                                            .expect("spot adapter error mutex poisoned") =
                                            Some(format!("persistence submission failed: {error}"));
                                        let _ = callback_shutdown.send(true);
                                        return;
                                    }
                                    callback_feed.publish(event);
                                    callback_sink.record_receive_to_publish_latency_ms(
                                        now_ms().saturating_sub(received_at_ms),
                                    );
                                }
                            }
                            Err(error) => {
                                *callback_error
                                    .lock()
                                    .expect("spot adapter error mutex poisoned") =
                                    Some(error.to_string());
                                let _ = callback_shutdown.send(true);
                            }
                        }
                    }
                    SpotUpdate::Subscription(_)
                    | SpotUpdate::Heartbeat
                    | SpotUpdate::Unknown(_) => {}
                }
            }
        })
        .await;
    if let Some(error) = callback_error
        .lock()
        .expect("spot adapter error mutex poisoned")
        .take()
    {
        return Err(std::io::Error::other(error));
    }
    match result {
        Ok(()) if *shutdown.borrow() => Ok(()),
        Ok(()) => Err(std::io::Error::other("spot websocket stopped unexpectedly")),
        Err(error) => Err(std::io::Error::other(error.to_string())),
    }
}

fn futures_received_at_ms(update: &FuturesUpdate) -> Option<u64> {
    match update {
        FuturesUpdate::Book(value) => Some(value.received_at_ms),
        FuturesUpdate::Trade(value) => Some(value.received_at_ms),
        FuturesUpdate::Ticker(value) => Some(value.received_at_ms),
        FuturesUpdate::Funding(value) => Some(value.received_at_ms),
        FuturesUpdate::MarkPrice(value) => Some(value.received_at_ms),
        FuturesUpdate::Subscription(_)
        | FuturesUpdate::Heartbeat
        | FuturesUpdate::Unknown { .. } => None,
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as u64)
        .unwrap_or_default()
}
fn normalize_spot_events(
    value: &Value,
    received_at_ms: u64,
) -> Result<Vec<kraken_types::FeedEvent>, NormalizeError> {
    let Some(rows) = value.get("data").and_then(Value::as_array) else {
        return normalize_spot(value, received_at_ms).map(|event| vec![event]);
    };
    let object = value.as_object().ok_or(NormalizeError::NotObject)?;
    rows.iter()
        .map(|row| {
            let mut wrapped = object.clone();
            wrapped.insert("data".to_owned(), row.clone());
            normalize_spot(&Value::Object(wrapped), received_at_ms)
        })
        .collect()
}

fn acknowledged_keys(feed: Option<&str>, products: &[String]) -> Vec<SubscriptionKey> {
    let channel = match feed {
        Some("book" | "book_snapshot") => FeedChannel::Book,
        Some("trade" | "trades") => FeedChannel::Trades,
        Some("ticker" | "ticker_lite") => FeedChannel::Ticker,
        Some("funding" | "funding_rate") => FeedChannel::Funding,
        _ => return Vec::new(),
    };
    products
        .iter()
        .map(|product| {
            SubscriptionKey::new(
                kraken_types::MarketKey::future(product.clone()),
                channel.clone(),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use kraken_types::{MetadataSymbol, QuoteCurrency};

    #[test]
    fn spot_selection_is_disabled_and_hard_capped() {
        let registry = SymbolRegistry::from_metadata([
            MetadataSymbol::future("PF_XBTUSD", "perpetual"),
            MetadataSymbol::spot("XBT/USD", "XBT", QuoteCurrency::Usd),
            MetadataSymbol::spot("ETH/USD", "ETH", QuoteCurrency::Usd),
            MetadataSymbol::spot("SOL/USD", "SOL", QuoteCurrency::Usd),
        ])
        .unwrap();
        assert!(spot_runtime_symbols(&registry, false, 10).is_empty());
        assert_eq!(
            spot_runtime_symbols(&registry, true, 2),
            vec!["ETH/USD".to_owned(), "SOL/USD".to_owned()]
        );
        let subscriptions = spot_subscriptions(&spot_runtime_symbols(&registry, true, 2)).unwrap();
        assert_eq!(subscriptions.len(), 3);
        assert!(subscriptions
            .iter()
            .all(|subscription| subscription.symbols.len() == 2));
    }
}
