use crate::config::PublicWsConfig;
use crate::decode::{decode_public_message, DecodeError, PublicUpdate};
use bybit_types::{MarketKind, SubscriptionKey, SubscriptionState, SymbolRegistry};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

/// Bybit v5 caps `args` per subscribe request (10 on the spot stream); we use
/// the strictest bound on every stream for determinism.
pub const MAX_TOPICS_PER_REQUEST: usize = 10;

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("invalid subscription for {key:?}: {reason}")]
    InvalidSubscription {
        key: SubscriptionKey,
        reason: String,
    },
    #[error("transport error: {0}")]
    Transport(#[source] TransportError),
    #[error("websocket error: {0}")]
    WebSocket(String),
    #[error("decode error: {0}")]
    Decode(#[from] DecodeError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("configuration error: {0}")]
    Config(#[from] crate::config::WsConfigError),
    #[error("reconnect attempts exhausted after {0} attempts")]
    ReconnectExhausted(usize),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TransportError {
    #[error("transport closed")]
    Closed,
    #[error("transport failure: {0}")]
    Failed(String),
}

pub trait SubscriptionTransport {
    fn send_text(&mut self, text: &str) -> Result<(), TransportError>;
}

#[derive(Clone, Debug, Default)]
pub struct MockTransport {
    messages: Vec<String>,
    next_error: Option<TransportError>,
}
impl MockTransport {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn messages(&self) -> &[String] {
        &self.messages
    }
    pub fn take_messages(&mut self) -> Vec<String> {
        std::mem::take(&mut self.messages)
    }
    pub fn fail_next(&mut self, error: TransportError) {
        self.next_error = Some(error);
    }
}
impl SubscriptionTransport for MockTransport {
    fn send_text(&mut self, text: &str) -> Result<(), TransportError> {
        if let Some(error) = self.next_error.take() {
            return Err(error);
        }
        self.messages.push(text.to_owned());
        Ok(())
    }
}

/// Encode one `{"op":"subscribe","args":[...]}` request.
pub fn encode_subscribe(req_id: Option<&str>, topics: &[String]) -> Result<String, SessionError> {
    encode_request("subscribe", req_id, topics)
}
pub fn encode_unsubscribe(req_id: Option<&str>, topics: &[String]) -> Result<String, SessionError> {
    encode_request("unsubscribe", req_id, topics)
}
fn encode_request(
    op: &str,
    req_id: Option<&str>,
    topics: &[String],
) -> Result<String, SessionError> {
    if topics.is_empty() {
        return Err(SessionError::Config(
            crate::config::WsConfigError::EmptyTopics,
        ));
    }
    if topics.iter().any(|topic| topic.trim().is_empty()) {
        return Err(SessionError::Config(
            crate::config::WsConfigError::EmptyTopic,
        ));
    }
    let mut request = json!({ "op": op, "args": topics });
    if let Some(req_id) = req_id {
        request["req_id"] = Value::String(req_id.to_owned());
    }
    Ok(serde_json::to_string(&request)?)
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RefreshReport {
    pub subscribed: Vec<SubscriptionKey>,
    pub unsubscribed: Vec<SubscriptionKey>,
}
impl RefreshReport {
    pub fn is_empty(&self) -> bool {
        self.subscribed.is_empty() && self.unsubscribed.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionEvent {
    Acknowledged(Vec<SubscriptionKey>),
    Unsubscribed(Vec<SubscriptionKey>),
    Rejected {
        keys: Vec<SubscriptionKey>,
        reason: String,
    },
    Ignored,
}

/// Deterministic subscription bookkeeping over any text transport.
///
/// Bybit acknowledgements carry only the echoed `req_id`, not the topics, so
/// every request is tagged and in-flight topic sets are tracked per `req_id`.
pub struct SubscriptionSession<T> {
    transport: T,
    state: SubscriptionState,
    next_req_id: u64,
    in_flight_subscribe: BTreeMap<String, Vec<SubscriptionKey>>,
    in_flight_unsubscribe: BTreeMap<String, Vec<SubscriptionKey>>,
    rejected: BTreeMap<SubscriptionKey, String>,
}

impl<T: SubscriptionTransport> SubscriptionSession<T> {
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            state: SubscriptionState::new(),
            next_req_id: 0,
            in_flight_subscribe: BTreeMap::new(),
            in_flight_unsubscribe: BTreeMap::new(),
            rejected: BTreeMap::new(),
        }
    }
    pub fn from_registry(transport: T, registry: &SymbolRegistry) -> Self {
        let mut this = Self::new(transport);
        this.reconcile(registry);
        this
    }
    pub fn transport(&self) -> &T {
        &self.transport
    }
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }
    pub fn state(&self) -> &SubscriptionState {
        &self.state
    }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> {
        self.state.desired()
    }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> {
        self.state.acknowledged()
    }
    pub fn rejected(&self) -> &BTreeMap<SubscriptionKey, String> {
        &self.rejected
    }
    pub fn reconcile(&mut self, registry: &SymbolRegistry) {
        self.state.reconcile(registry);
        self.prune_tracking();
    }
    pub fn set_desired<I>(&mut self, desired: I)
    where
        I: IntoIterator<Item = SubscriptionKey>,
    {
        self.state.set_desired(desired);
        self.prune_tracking();
    }

    /// Send subscribe/unsubscribe requests for every pending change.
    pub fn refresh(&mut self) -> Result<RefreshReport, SessionError> {
        let mut report = RefreshReport::default();
        let in_flight: BTreeSet<_> = self
            .in_flight_subscribe
            .values()
            .flatten()
            .cloned()
            .collect();
        let subscribe: Vec<_> = self
            .state
            .pending_subscribe()
            .iter()
            .filter(|key| !in_flight.contains(*key) && !self.rejected.contains_key(*key))
            .cloned()
            .collect();
        for chunk in subscribe.chunks(MAX_TOPICS_PER_REQUEST) {
            self.send(chunk.to_vec(), true)?;
            report.subscribed.extend(chunk.iter().cloned());
        }
        let in_flight: BTreeSet<_> = self
            .in_flight_unsubscribe
            .values()
            .flatten()
            .cloned()
            .collect();
        let unsubscribe: Vec<_> = self
            .state
            .pending_unsubscribe()
            .iter()
            .filter(|key| !in_flight.contains(*key))
            .cloned()
            .collect();
        for chunk in unsubscribe.chunks(MAX_TOPICS_PER_REQUEST) {
            self.send(chunk.to_vec(), false)?;
            report.unsubscribed.extend(chunk.iter().cloned());
        }
        Ok(report)
    }

    pub fn prepare_reconnect(&mut self) {
        self.state.on_disconnect();
        self.in_flight_subscribe.clear();
        self.in_flight_unsubscribe.clear();
        self.rejected.clear();
    }
    pub fn on_disconnect(&mut self) {
        self.prepare_reconnect();
    }
    pub fn resubscribe(&mut self) -> Result<RefreshReport, SessionError> {
        self.prepare_reconnect();
        self.refresh()
    }
    pub fn retry_rejected(&mut self, key: &SubscriptionKey) -> bool {
        self.rejected.remove(key).is_some()
    }

    /// Apply one raw websocket text message to the subscription state.
    pub fn handle_message(&mut self, text: &str) -> Result<SessionEvent, SessionError> {
        let value: Value = serde_json::from_str(text)?;
        let Some(op) = value.get("op").and_then(Value::as_str) else {
            return Ok(SessionEvent::Ignored);
        };
        if !matches!(op, "subscribe" | "unsubscribe") {
            return Ok(SessionEvent::Ignored);
        }
        let Some(req_id) = value.get("req_id").and_then(Value::as_str) else {
            return Ok(SessionEvent::Ignored);
        };
        let success = value
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if op == "subscribe" {
            let Some(keys) = self.in_flight_subscribe.remove(req_id) else {
                return Ok(SessionEvent::Ignored);
            };
            if success {
                self.state.mark_acknowledged(keys.iter().cloned());
                for key in &keys {
                    self.rejected.remove(key);
                }
                return Ok(SessionEvent::Acknowledged(keys));
            }
            let reason = value
                .get("ret_msg")
                .and_then(Value::as_str)
                .unwrap_or("subscription rejected")
                .to_owned();
            self.state.mark_rejected(keys.iter().cloned());
            for key in &keys {
                self.rejected.insert(key.clone(), reason.clone());
            }
            return Ok(SessionEvent::Rejected { keys, reason });
        }
        let Some(keys) = self.in_flight_unsubscribe.remove(req_id) else {
            return Ok(SessionEvent::Ignored);
        };
        self.state.mark_unsubscribed(keys.iter().cloned());
        Ok(SessionEvent::Unsubscribed(keys))
    }

    fn send(&mut self, keys: Vec<SubscriptionKey>, subscribe: bool) -> Result<(), SessionError> {
        let req_id = format!("req-{}", self.next_req_id);
        let topics = keys.iter().map(SubscriptionKey::topic).collect::<Vec<_>>();
        let message = if subscribe {
            encode_subscribe(Some(&req_id), &topics)?
        } else {
            encode_unsubscribe(Some(&req_id), &topics)?
        };
        self.transport
            .send_text(&message)
            .map_err(SessionError::Transport)?;
        self.next_req_id += 1;
        if subscribe {
            self.in_flight_subscribe.insert(req_id, keys);
        } else {
            self.in_flight_unsubscribe.insert(req_id, keys);
        }
        Ok(())
    }

    fn prune_tracking(&mut self) {
        let desired = self.state.desired().clone();
        for keys in self.in_flight_subscribe.values_mut() {
            keys.retain(|key| desired.contains(key));
        }
        self.in_flight_subscribe.retain(|_, keys| !keys.is_empty());
        self.rejected.retain(|key, _| desired.contains(key));
    }
}

/// One live public websocket connection.
pub struct PublicWsConnection {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl PublicWsConnection {
    pub async fn send_text(&mut self, text: String) -> Result<(), SessionError> {
        self.socket
            .send(Message::Text(text.into()))
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))
    }
    pub async fn send_subscribe(
        &mut self,
        req_id: Option<&str>,
        topics: &[String],
    ) -> Result<(), SessionError> {
        let message = encode_subscribe(req_id, topics)?;
        self.send_text(message).await
    }
    /// Application-level liveness probe; Bybit expects one every ~20 seconds.
    pub async fn send_ping(&mut self) -> Result<(), SessionError> {
        self.send_text(serde_json::to_string(&json!({"op": "ping"}))?)
            .await
    }
    pub async fn next_update(
        &mut self,
        received_at_ms: u64,
    ) -> Result<Option<PublicUpdate>, SessionError> {
        while let Some(message) = self.socket.next().await {
            match message.map_err(|e| SessionError::WebSocket(e.to_string()))? {
                Message::Text(text) => {
                    return Ok(Some(decode_public_message(&text, received_at_ms)?))
                }
                Message::Ping(payload) => {
                    self.socket
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|e| SessionError::WebSocket(e.to_string()))?;
                }
                Message::Close(_) => return Ok(None),
                Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
            }
        }
        Ok(None)
    }
    pub async fn close(mut self) -> Result<(), SessionError> {
        self.socket
            .close(None)
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))
    }
}

/// Live session over one Bybit public stream with bounded reconnect/backoff.
pub struct PublicWsSession {
    pub config: PublicWsConfig,
    desired: BTreeSet<SubscriptionKey>,
}

impl PublicWsSession {
    pub fn new(config: PublicWsConfig) -> Result<Self, SessionError> {
        config.validate()?;
        Ok(Self {
            config,
            desired: BTreeSet::new(),
        })
    }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> {
        &self.desired
    }
    pub fn set_desired<I>(&mut self, desired: I)
    where
        I: IntoIterator<Item = SubscriptionKey>,
    {
        self.desired = desired.into_iter().collect();
    }
    /// Keep only active symbols of `kind`; each gets trades, ticker, and
    /// bounded `orderbook.1` topics.
    pub fn reconcile(&mut self, registry: &SymbolRegistry, kind: MarketKind) {
        self.desired = registry
            .symbols()
            .iter()
            .filter(|s| s.is_active() && s.key.kind == kind)
            .flat_map(|s| {
                [
                    bybit_types::FeedChannel::Trades,
                    bybit_types::FeedChannel::Ticker,
                    bybit_types::FeedChannel::Orderbook1,
                ]
                .into_iter()
                .map(move |channel| SubscriptionKey::new(s.key.clone(), channel))
            })
            .collect();
    }

    pub async fn connect(&self) -> Result<PublicWsConnection, SessionError> {
        self.config.validate()?;
        let (socket, _) = connect_async(self.config.endpoint.as_str())
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))?;
        Ok(PublicWsConnection { socket })
    }

    /// Connect, subscribe the desired topics, and stream decoded updates into
    /// `on_update` until shutdown. Connection loss takes a bounded
    /// exponential-backoff reconnect path; a fresh connection re-subscribes
    /// everything from scratch.
    pub async fn run<F, Fut>(
        &self,
        mut shutdown: watch::Receiver<bool>,
        mut on_update: F,
    ) -> Result<(), SessionError>
    where
        F: FnMut(PublicUpdate) -> Fut,
        Fut: Future<Output = ()>,
    {
        self.config.validate()?;
        let topics = self
            .desired
            .iter()
            .map(SubscriptionKey::topic)
            .collect::<Vec<_>>();
        let mut attempts = 0usize;
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let mut connection = match tokio::select! {
                result = self.connect() => result,
                result = shutdown.changed() => { let _ = result; return Ok(()) }
            } {
                Ok(connection) => connection,
                Err(_error) => {
                    attempts += 1;
                    if attempts >= self.config.reconnect.max_attempts {
                        return Err(SessionError::ReconnectExhausted(attempts));
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {}
                        result = shutdown.changed() => { let _ = result; return Ok(()) }
                    }
                    continue;
                }
            };
            attempts = 0;

            let subscriptions_failed = {
                let mut failed = false;
                for (index, chunk) in topics.chunks(MAX_TOPICS_PER_REQUEST).enumerate() {
                    let req_id = format!("sub-{index}");
                    match connection.send_subscribe(Some(&req_id), chunk).await {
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
                let mut ping = tokio::time::interval(self.config.ping_interval);
                ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ping.reset();
                loop {
                    let received_at_ms = now_ms();
                    let next = tokio::select! {
                        update = connection.next_update(received_at_ms) => match update {
                            Ok(next) => next,
                            Err(SessionError::WebSocket(_)) => break,
                            Err(error) => return Err(error),
                        },
                        _ = ping.tick() => {
                            if connection.send_ping().await.is_err() {
                                break;
                            }
                            continue;
                        }
                        result = shutdown.changed() => { let _ = result; return Ok(()) }
                    };
                    let Some(update) = next else { break };
                    on_update(update).await;
                }
            }

            // A failed send/read can leave the stream unusable. Close it
            // before taking the same bounded reconnect path as a clean EOF.
            let _ = connection.close().await;
            attempts += 1;
            if attempts >= self.config.reconnect.max_attempts {
                return Err(SessionError::ReconnectExhausted(attempts));
            }
            tokio::select! {
                _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {}
                result = shutdown.changed() => { let _ = result; return Ok(()) }
            }
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
