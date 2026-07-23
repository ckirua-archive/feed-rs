use crate::config::{FuturesWsConfig, SpotWsV2Config};
use crate::decode::{decode_futures_message, FuturesDecodeError, FuturesUpdate};
use futures_util::{SinkExt, StreamExt};
use kraken_types::{FeedChannel, MarketKind, MetadataSymbol, SymbolRegistry, SubscriptionKey, SubscriptionState};
use serde::Serialize;
use serde_json::{json, Value};
use std::{collections::{BTreeMap, BTreeSet}, future::Future};
use thiserror::Error;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use tokio::net::TcpStream;

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("invalid subscription for {key:?}: {reason}")]
    InvalidSubscription { key: SubscriptionKey, reason: String },
    #[error("transport error: {0}")]
    Transport(#[source] TransportError),
    #[error("websocket error: {0}")]
    WebSocket(String),
    #[error("decode error: {0}")]
    Decode(#[from] FuturesDecodeError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("configuration error: {0}")]
    Config(#[from] crate::config::WsConfigError),
    #[error("reconnect attempts exhausted after {0} attempts")]
    ReconnectExhausted(usize),
}
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TransportError { #[error("transport closed")] Closed, #[error("transport failure: {0}")] Failed(String) }

pub trait SubscriptionTransport { fn send_text(&mut self, text: &str) -> Result<(), TransportError>; }
#[derive(Clone, Debug, Default)]
pub struct MockTransport { messages: Vec<String>, next_error: Option<TransportError> }
impl MockTransport {
    pub fn new() -> Self { Self::default() }
    pub fn messages(&self) -> &[String] { &self.messages }
    pub fn sent_messages(&self) -> &[String] { self.messages() }
    pub fn take_messages(&mut self) -> Vec<String> { std::mem::take(&mut self.messages) }
    pub fn drain_messages(&mut self) -> Vec<String> { self.take_messages() }
    pub fn fail_next(&mut self, error: TransportError) { self.next_error = Some(error); }
}
impl SubscriptionTransport for MockTransport {
    fn send_text(&mut self, text: &str) -> Result<(), TransportError> { if let Some(error) = self.next_error.take() { return Err(error); } self.messages.push(text.to_owned()); Ok(()) }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FuturesFeed { Book, Trade, Ticker, FundingRate, MarkPrice }
impl FuturesFeed {
    pub const fn as_str(self) -> &'static str { match self { Self::Book => "book", Self::Trade => "trade", Self::Ticker => "ticker", Self::FundingRate => "funding_rate", Self::MarkPrice => "mark_price" } }
    pub fn from_channel(channel: &FeedChannel) -> Option<Self> { match channel { FeedChannel::Book => Some(Self::Book), FeedChannel::Trades => Some(Self::Trade), FeedChannel::Ticker => Some(Self::Ticker), FeedChannel::Funding => Some(Self::FundingRate) } }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FuturesSubscription { pub feed: FuturesFeed, pub product_ids: Vec<String> }
impl FuturesSubscription {
    pub fn new<I, S>(feed: FuturesFeed, product_ids: I) -> Result<Self, crate::config::WsConfigError> where I: IntoIterator<Item = S>, S: Into<String> {
        let product_ids = product_ids.into_iter().map(Into::into).collect::<Vec<_>>();
        if product_ids.is_empty() { return Err(crate::config::WsConfigError::EmptySymbols); }
        if product_ids.iter().any(|s| s.trim().is_empty()) { return Err(crate::config::WsConfigError::EmptySymbol); }
        Ok(Self { feed, product_ids })
    }
    pub fn for_key(key: &SubscriptionKey) -> Result<Self, String> {
        if key.market.kind != MarketKind::Future { return Err("futures websocket requires a future market".into()); }
        let feed = FuturesFeed::from_channel(&key.channel).ok_or_else(|| "unsupported futures channel".to_owned())?;
        Self::new(feed, [key.market.symbol.clone()]).map_err(|e| e.to_string())
    }
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RefreshReport { pub subscribed: Vec<SubscriptionKey>, pub unsubscribed: Vec<SubscriptionKey> }
impl RefreshReport { pub fn is_empty(&self) -> bool { self.subscribed.is_empty() && self.unsubscribed.is_empty() } }
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionEvent { Acknowledged(SubscriptionKey), Unsubscribed(SubscriptionKey), Rejected { key: SubscriptionKey, reason: String }, Ignored }

pub fn encode_futures_subscribe(subscription: &FuturesSubscription) -> Result<String, SessionError> { encode_futures_request("subscribe", subscription) }
pub fn encode_futures_unsubscribe(subscription: &FuturesSubscription) -> Result<String, SessionError> { encode_futures_request("unsubscribe", subscription) }
pub fn encode_subscription_request(key: &SubscriptionKey) -> Result<String, SessionError> { let sub = FuturesSubscription::for_key(key).map_err(|reason| SessionError::InvalidSubscription { key: key.clone(), reason })?; encode_futures_subscribe(&sub) }
pub fn encode_unsubscribe_request(key: &SubscriptionKey) -> Result<String, SessionError> { let sub = FuturesSubscription::for_key(key).map_err(|reason| SessionError::InvalidSubscription { key: key.clone(), reason })?; encode_futures_unsubscribe(&sub) }
pub fn encode_subscribe_request(key: &SubscriptionKey) -> Result<String, SessionError> { encode_subscription_request(key) }
fn encode_futures_request(event: &str, subscription: &FuturesSubscription) -> Result<String, SessionError> { Ok(serde_json::to_string(&json!({"event": event, "feed": subscription.feed.as_str(), "product_ids": subscription.product_ids}))?) }

pub struct SubscriptionSession<T> {
    transport: T, state: SubscriptionState, in_flight_subscribe: BTreeSet<SubscriptionKey>, in_flight_unsubscribe: BTreeSet<SubscriptionKey>, removed_in_flight: BTreeSet<SubscriptionKey>, rejected: BTreeMap<SubscriptionKey, String>,
}
impl<T: SubscriptionTransport> SubscriptionSession<T> {
    pub fn new(transport: T) -> Self { Self { transport, state: SubscriptionState::new(), in_flight_subscribe: BTreeSet::new(), in_flight_unsubscribe: BTreeSet::new(), removed_in_flight: BTreeSet::new(), rejected: BTreeMap::new() } }
    pub fn from_registry(transport: T, registry: &SymbolRegistry) -> Self { let mut this = Self::new(transport); this.reconcile(registry); this }
    pub fn transport(&self) -> &T { &self.transport }
    pub fn transport_mut(&mut self) -> &mut T { &mut self.transport }
    pub fn state(&self) -> &SubscriptionState { &self.state }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { self.state.desired() }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> { self.state.acknowledged() }
    pub fn rejected(&self) -> &BTreeMap<SubscriptionKey, String> { &self.rejected }
    pub fn pending(&self) -> BTreeSet<SubscriptionKey> { self.state.pending_subscribe().iter().chain(self.state.pending_unsubscribe()).chain(self.removed_in_flight.iter()).cloned().collect() }
    pub fn set_desired<I>(&mut self, desired: I) where I: IntoIterator<Item = SubscriptionKey> {
        let desired = desired.into_iter().collect::<BTreeSet<_>>();
        let old = self.state.desired().clone();
        let metadata = desired.iter().map(|key| MetadataSymbol {
            key: key.market.clone(), instrument_type: "future".to_owned(), category: None, base: None, quote: None, wsname: None,
            tradeable: true, is_expired: false, online: true,
        }).collect::<Vec<_>>();
        if let Ok(registry) = SymbolRegistry::from_metadata(metadata) { self.state.set_registry(&registry); }
        for key in old.difference(self.state.desired()) { if self.in_flight_subscribe.remove(key) { self.removed_in_flight.insert(key.clone()); } }
        self.prune_tracking();
    }
    pub fn reconcile(&mut self, registry: &SymbolRegistry) { let old = self.state.desired().clone(); self.state.reconcile(registry); for key in old.difference(self.state.desired()) { if self.in_flight_subscribe.remove(key) { self.removed_in_flight.insert(key.clone()); } } self.prune_tracking(); }
    pub fn refresh(&mut self) -> Result<RefreshReport, SessionError> {
        let mut report = RefreshReport::default();
        let subscribe = self.state.pending_subscribe().iter().filter(|key| !self.in_flight_subscribe.contains(*key) && !self.rejected.contains_key(*key)).cloned().collect::<Vec<_>>();
        for key in subscribe { self.send(key.clone(), true)?; report.subscribed.push(key); }
        let mut unsubscribe = self.state.pending_unsubscribe().iter().cloned().collect::<Vec<_>>(); unsubscribe.extend(self.removed_in_flight.iter().cloned());
        let unsubscribe = unsubscribe.into_iter().filter(|key| !self.in_flight_unsubscribe.contains(key)).collect::<Vec<_>>();
        for key in unsubscribe { self.send(key.clone(), false)?; report.unsubscribed.push(key); }
        Ok(report)
    }
    pub fn initial_full_subscribe(&mut self) -> Result<RefreshReport, SessionError> { self.refresh() }
    pub fn prepare_reconnect(&mut self) { self.state.on_disconnect(); self.in_flight_subscribe.clear(); self.in_flight_unsubscribe.clear(); self.removed_in_flight.clear(); self.rejected.clear(); }
    pub fn prepare_resubscribe(&mut self) { self.prepare_reconnect(); }
    pub fn on_disconnect(&mut self) { self.prepare_reconnect(); }
    pub fn resubscribe(&mut self) -> Result<RefreshReport, SessionError> { self.prepare_reconnect(); self.refresh() }
    pub fn retry_rejected(&mut self, key: &SubscriptionKey) -> bool { self.rejected.remove(key).is_some() }
    pub fn handle_subscription_response(&mut self, text: &str) -> Result<SessionEvent, SessionError> { self.handle_message(text) }
    pub fn handle_message(&mut self, text: &str) -> Result<SessionEvent, SessionError> {
        let value: Value = serde_json::from_str(text)?;
        let Some(event) = value.get("event").and_then(Value::as_str) else { return Ok(SessionEvent::Ignored) };
        let feed = value.get("feed").and_then(Value::as_str).and_then(feed_from_wire);
        let products = value.get("product_ids").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).collect::<Vec<_>>()).unwrap_or_default();
        let Some(feed) = feed else { if event == "error" { return Ok(SessionEvent::Ignored); } return Ok(SessionEvent::Ignored); };
        let matching = if products.is_empty() { self.in_flight_subscribe.iter().chain(self.in_flight_unsubscribe.iter()).find(|k| FuturesFeed::from_channel(&k.channel) == Some(feed)).cloned() } else { products.iter().find_map(|product| self.in_flight_subscribe.iter().chain(self.in_flight_unsubscribe.iter()).find(|k| k.market.symbol == *product && FuturesFeed::from_channel(&k.channel) == Some(feed)).cloned()) };
        let Some(key) = matching else { return Ok(SessionEvent::Ignored) };
        match event { "subscribed" => { self.in_flight_subscribe.remove(&key); self.state.acknowledge(key.clone()); self.rejected.remove(&key); Ok(SessionEvent::Acknowledged(key)) }, "unsubscribed" => { self.in_flight_unsubscribe.remove(&key); self.removed_in_flight.remove(&key); self.state.mark_unsubscribed([key.clone()]); Ok(SessionEvent::Unsubscribed(key)) }, "error" => { let reason = value.get("message").and_then(Value::as_str).unwrap_or("subscription rejected").to_owned(); self.in_flight_subscribe.remove(&key); self.state.reject(key.clone()); self.rejected.insert(key.clone(), reason.clone()); Ok(SessionEvent::Rejected { key, reason }) }, _ => Ok(SessionEvent::Ignored) }
    }
    fn send(&mut self, key: SubscriptionKey, subscribe: bool) -> Result<(), SessionError> { let message = if subscribe { encode_subscription_request(&key)? } else { encode_unsubscribe_request(&key)? }; self.transport.send_text(&message).map_err(SessionError::Transport)?; if subscribe { self.in_flight_subscribe.insert(key); } else { self.in_flight_unsubscribe.insert(key); } Ok(()) }
    fn prune_tracking(&mut self) { self.in_flight_subscribe.retain(|k| self.state.pending_subscribe().contains(k)); self.in_flight_unsubscribe.retain(|k| self.state.pending_unsubscribe().contains(k) || self.removed_in_flight.contains(k)); self.rejected.retain(|k, _| self.state.desired().contains(k)); }
}
pub type FuturesSubscriptionSession<T> = SubscriptionSession<T>;
pub type WebSocketSession<T> = SubscriptionSession<T>;
pub type Session<T> = SubscriptionSession<T>;

fn feed_from_wire(feed: &str) -> Option<FuturesFeed> { match feed { "book" | "book_snapshot" => Some(FuturesFeed::Book), "trade" | "trades" => Some(FuturesFeed::Trade), "ticker" | "ticker_lite" => Some(FuturesFeed::Ticker), "funding" | "funding_rate" => Some(FuturesFeed::FundingRate), "mark" | "mark_price" => Some(FuturesFeed::MarkPrice), _ => None } }

pub struct FuturesWsConnection { socket: WebSocketStream<MaybeTlsStream<TcpStream>> }
impl FuturesWsConnection {
    pub async fn send_subscription(&mut self, subscription: &FuturesSubscription) -> Result<(), SessionError> { self.socket.send(Message::Text(encode_futures_subscribe(subscription)?.into())).await.map_err(|e| SessionError::WebSocket(e.to_string())) }
    pub async fn send_unsubscription(&mut self, subscription: &FuturesSubscription) -> Result<(), SessionError> { self.socket.send(Message::Text(encode_futures_unsubscribe(subscription)?.into())).await.map_err(|e| SessionError::WebSocket(e.to_string())) }
    pub async fn next_update(&mut self, received_at_ms: u64) -> Result<Option<FuturesUpdate>, SessionError> { while let Some(message) = self.socket.next().await { match message.map_err(|e| SessionError::WebSocket(e.to_string()))? { Message::Text(text) => return Ok(Some(decode_futures_message(&text, received_at_ms)?)), Message::Ping(payload) => { self.socket.send(Message::Pong(payload)).await.map_err(|e| SessionError::WebSocket(e.to_string()))?; }, Message::Close(_) => return Ok(None), Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {} } } Ok(None) }
    pub async fn close(mut self) -> Result<(), SessionError> { self.socket.close(None).await.map_err(|e| SessionError::WebSocket(e.to_string())) }
}

pub struct FuturesWsSession { pub config: FuturesWsConfig, desired: BTreeSet<SubscriptionKey> }
impl FuturesWsSession {
    pub fn new(config: FuturesWsConfig) -> Result<Self, SessionError> { config.validate()?; Ok(Self { config, desired: BTreeSet::new() }) }
    pub fn with_default_config() -> Self { Self { config: FuturesWsConfig::default(), desired: BTreeSet::new() } }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { &self.desired }
    pub fn set_desired<I>(&mut self, desired: I) where I: IntoIterator<Item = SubscriptionKey> { self.desired = desired.into_iter().filter(|k| k.market.kind == MarketKind::Future && FuturesFeed::from_channel(&k.channel).is_some()).collect(); }
    pub fn reconcile(&mut self, registry: &SymbolRegistry) { self.desired = registry.symbols().iter().filter(|s| s.is_active() && s.key.kind == MarketKind::Future).flat_map(|s| { [FeedChannel::Book, FeedChannel::Trades, FeedChannel::Ticker, FeedChannel::Funding].into_iter().map(move |channel| SubscriptionKey::new(s.key.clone(), channel)) }).collect(); }
    pub async fn connect(&self) -> Result<FuturesWsConnection, SessionError> { self.config.validate()?; let (socket, _) = connect_async(self.config.endpoint.as_str()).await.map_err(|e| SessionError::WebSocket(e.to_string()))?; Ok(FuturesWsConnection { socket }) }
    pub async fn run<F, Fut>(&self, mut shutdown: watch::Receiver<bool>, mut on_update: F) -> Result<(), SessionError> where F: FnMut(FuturesUpdate) -> Fut, Fut: Future<Output = ()> {
        self.config.validate()?;
        let mut attempts = 0usize;
        loop {
            if *shutdown.borrow() { return Ok(()); }
            let mut connection = match tokio::select! {
                result = self.connect() => result,
                result = shutdown.changed() => { let _ = result; return Ok(()) }
            } {
                Ok(connection) => connection,
                Err(_error) => {
                    attempts += 1;
                    if attempts >= self.config.reconnect.max_attempts { return Err(SessionError::ReconnectExhausted(attempts)); }
                    tokio::select! { _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {}, result = shutdown.changed() => { let _ = result; return Ok(()) } }
                    continue;
                }
            };
            attempts = 0;

            let subscriptions_failed = {
                let mut failed = false;
                for key in &self.desired {
                    let subscription = FuturesSubscription::for_key(key).map_err(|reason| SessionError::InvalidSubscription { key: key.clone(), reason })?;
                    match connection.send_subscription(&subscription).await {
                        Ok(()) => {}
                        Err(SessionError::WebSocket(_)) => {
                            failed = true;
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                }
                failed
            };
            if !subscriptions_failed {
                loop {
                    let received_at_ms = now_ms();
                    let next = tokio::select! {
                        update = connection.next_update(received_at_ms) => match update {
                            Ok(next) => next,
                            Err(SessionError::WebSocket(_)) => break,
                            Err(error) => return Err(error),
                        },
                        result = shutdown.changed() => { let _ = result; return Ok(()) }
                    };
                    let Some(update) = next else { break; };
                    on_update(update).await;
                }
            }

            // A failed send/read can leave the stream in an unusable state. Close
            // it before taking the same bounded reconnect path as a clean EOF.
            let _ = connection.close().await;
            attempts += 1;
            if attempts >= self.config.reconnect.max_attempts { return Err(SessionError::ReconnectExhausted(attempts)); }
            tokio::select! { _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {}, result = shutdown.changed() => { let _ = result; return Ok(()) } }
        }
    }
}
impl Default for FuturesWsSession { fn default() -> Self { Self::with_default_config() } }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpotFeed { Book, Trades, Ticker }
impl SpotFeed {
    pub const fn as_str(self) -> &'static str { match self { Self::Book => "book", Self::Trades => "trade", Self::Ticker => "ticker" } }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpotSubscription { pub feed: SpotFeed, pub symbols: Vec<String> }
impl SpotSubscription {
    pub fn new<I, S>(feed: SpotFeed, symbols: I) -> Result<Self, crate::config::WsConfigError>
    where I: IntoIterator<Item = S>, S: Into<String> {
        let symbols = symbols.into_iter().map(Into::into).collect::<Vec<_>>();
        if symbols.is_empty() { return Err(crate::config::WsConfigError::EmptySymbols); }
        if symbols.iter().any(|s| s.trim().is_empty()) { return Err(crate::config::WsConfigError::EmptySymbol); }
        Ok(Self { feed, symbols })
    }
}
pub fn encode_spot_v2_subscribe(subscription: &SpotSubscription) -> Result<String, SessionError> {
    Ok(serde_json::to_string(&json!({"method":"subscribe", "params":{"channel":subscription.feed.as_str(), "symbol":subscription.symbols}}))?)
}
pub fn encode_spot_v2_unsubscribe(subscription: &SpotSubscription) -> Result<String, SessionError> {
    Ok(serde_json::to_string(&json!({"method":"unsubscribe", "params":{"channel":subscription.feed.as_str(), "symbol":subscription.symbols}}))?)
}

#[derive(Clone, Debug, PartialEq)]
pub struct SpotSubscriptionAck {
    pub success: bool,
    pub channel: Option<String>,
    pub symbols: Vec<String>,
    pub error: Option<String>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum SpotUpdate {
    Subscription(SpotSubscriptionAck),
    Data(Value),
    Heartbeat,
    Unknown(Value),
}
pub fn decode_spot_v2_message(text: &str) -> Result<SpotUpdate, SessionError> {
    let value: Value = serde_json::from_str(text)?;
    if value.get("method").and_then(Value::as_str) == Some("subscribe")
        || value.get("success").is_some() && value.get("result").is_some()
        || value.get("error").is_some() {
        let success = value.get("success").and_then(Value::as_bool).unwrap_or(false)
            && value.get("error").is_none();
        let result = value.get("result").and_then(Value::as_object);
        let channel = result.and_then(|r| r.get("channel")).and_then(Value::as_str)
            .or_else(|| value.get("channel").and_then(Value::as_str)).map(str::to_owned);
        let symbols = result.and_then(|r| r.get("symbol")).or_else(|| value.get("symbol"))
            .and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(str::to_owned).collect()).unwrap_or_default();
        let error = value.get("error").and_then(Value::as_str).or_else(|| value.get("message").and_then(Value::as_str)).map(str::to_owned);
        return Ok(SpotUpdate::Subscription(SpotSubscriptionAck { success, channel, symbols, error }));
    }
    if value.get("method").and_then(Value::as_str) == Some("heartbeat")
        || value.get("channel").and_then(Value::as_str) == Some("heartbeat") {
        return Ok(SpotUpdate::Heartbeat);
    }
    if value.get("channel").and_then(Value::as_str).is_some()
        && value.get("channel").and_then(Value::as_str) != Some("status")
        && value.get("data").is_some() {
        return Ok(SpotUpdate::Data(value));
    }
    Ok(SpotUpdate::Unknown(value))
}

pub struct SpotWsV2Connection { socket: WebSocketStream<MaybeTlsStream<TcpStream>> }
impl SpotWsV2Connection {
    pub async fn send_subscription(&mut self, subscription: &SpotSubscription) -> Result<(), SessionError> {
        self.socket.send(Message::Text(encode_spot_v2_subscribe(subscription)?.into())).await.map_err(|e| SessionError::WebSocket(e.to_string()))
    }
    pub async fn next_update(&mut self) -> Result<Option<SpotUpdate>, SessionError> {
        while let Some(message) = self.socket.next().await {
            match message.map_err(|e| SessionError::WebSocket(e.to_string()))? {
                Message::Text(text) => return Ok(Some(decode_spot_v2_message(&text)?)),
                Message::Ping(payload) => { self.socket.send(Message::Pong(payload)).await.map_err(|e| SessionError::WebSocket(e.to_string()))?; }
                Message::Close(_) => return Ok(None),
                Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
            }
        }
        Ok(None)
    }
    pub async fn close(mut self) -> Result<(), SessionError> {
        self.socket.close(None).await.map_err(|e| SessionError::WebSocket(e.to_string()))
    }
}
pub struct SpotWsV2Session { pub config: SpotWsV2Config }
impl SpotWsV2Session {
    pub fn new(config: SpotWsV2Config) -> Result<Self, SessionError> { config.validate()?; Ok(Self { config }) }
    pub async fn connect(&self) -> Result<SpotWsV2Connection, SessionError> {
        self.config.validate()?;
        let (socket, _) = connect_async(self.config.endpoint.as_str()).await.map_err(|e| SessionError::WebSocket(e.to_string()))?;
        Ok(SpotWsV2Connection { socket })
    }
    pub async fn run<F, Fut>(&self, subscriptions: Vec<SpotSubscription>, mut shutdown: watch::Receiver<bool>, mut on_update: F) -> Result<(), SessionError>
    where F: FnMut(SpotUpdate) -> Fut, Fut: Future<Output = ()> {
        self.config.validate()?;
        let mut attempts = 0usize;
        loop {
            if *shutdown.borrow() { return Ok(()); }
            let mut connection = match tokio::select! {
                result = self.connect() => result,
                result = shutdown.changed() => { let _ = result; return Ok(()); }
            } {
                Ok(connection) => connection,
                Err(_error) => {
                    attempts += 1;
                    if attempts >= self.config.reconnect.max_attempts { return Err(SessionError::ReconnectExhausted(attempts)); }
                    tokio::select! { _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {}, result = shutdown.changed() => { let _ = result; return Ok(()); } }
                    continue;
                }
            };
            attempts = 0;

            let subscriptions_failed = {
                let mut failed = false;
                for subscription in &subscriptions {
                    match connection.send_subscription(subscription).await {
                        Ok(()) => {}
                        Err(SessionError::WebSocket(_)) => {
                            failed = true;
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                }
                failed
            };
            if !subscriptions_failed {
                loop {
                    let next = tokio::select! {
                        update = connection.next_update() => match update {
                            Ok(next) => next,
                            Err(SessionError::WebSocket(_)) => break,
                            Err(error) => return Err(error),
                        },
                        result = shutdown.changed() => { let _ = result; return Ok(()); }
                    };
                    let Some(update) = next else { break; };
                    on_update(update).await;
                }
            }

            // A failed send/read can leave the stream in an unusable state. Close
            // it before taking the same bounded reconnect path as a clean EOF.
            let _ = connection.close().await;
            attempts += 1;
            if attempts >= self.config.reconnect.max_attempts { return Err(SessionError::ReconnectExhausted(attempts)); }
            tokio::select! { _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {}, result = shutdown.changed() => { let _ = result; return Ok(()) } }
        }
    }
}
impl Default for SpotWsV2Session { fn default() -> Self { Self { config: SpotWsV2Config::default() } } }

fn now_ms() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0) }
