use crate::config::LighterWsConfig;
use crate::decode::{decode_message, DecodeError, LighterUpdate};
use futures_util::{SinkExt, StreamExt};
use lighter_types::SubscriptionKey;
use std::collections::BTreeSet;
use std::future::Future;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

#[derive(Debug, Error)]
pub enum SessionError {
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

/// Documented subscribe request: `{"type":"subscribe","channel":"trade/0"}`.
/// Channel names contain only static identifiers and a numeric market index,
/// so the frame is built directly for a deterministic wire shape.
pub fn encode_subscribe(key: &SubscriptionKey) -> Result<String, SessionError> {
    Ok(format!(
        r#"{{"type":"subscribe","channel":"{}/{}"}}"#,
        key.channel.wire_name(),
        key.market_id
    ))
}

/// Documented unsubscribe request: `{"type":"unsubscribe","channel":"trade/0"}`.
pub fn encode_unsubscribe(key: &SubscriptionKey) -> Result<String, SessionError> {
    Ok(format!(
        r#"{{"type":"unsubscribe","channel":"{}/{}"}}"#,
        key.channel.wire_name(),
        key.market_id
    ))
}

pub struct LighterWsConnection { socket: WebSocketStream<MaybeTlsStream<TcpStream>> }

impl LighterWsConnection {
    pub async fn send_subscription(&mut self, key: &SubscriptionKey) -> Result<(), SessionError> {
        self.socket
            .send(Message::Text(encode_subscribe(key)?))
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))
    }

    pub async fn send_ping(&mut self) -> Result<(), SessionError> {
        self.socket
            .send(Message::Ping(Vec::new()))
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))
    }

    pub async fn next_update(&mut self, received_at_ms: u64) -> Result<Option<LighterUpdate>, SessionError> {
        while let Some(message) = self.socket.next().await {
            match message.map_err(|e| SessionError::WebSocket(e.to_string()))? {
                Message::Text(text) => return Ok(Some(decode_message(&text, received_at_ms)?)),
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
        self.socket.close(None).await.map_err(|e| SessionError::WebSocket(e.to_string()))
    }
}

/// Bounded-backoff public stream session. Subscriptions are resent after every
/// reconnect and a websocket ping frame keeps the connection inside Lighter's
/// two-minute keepalive window.
pub struct LighterWsSession {
    pub config: LighterWsConfig,
    desired: BTreeSet<SubscriptionKey>,
}

impl LighterWsSession {
    pub fn new(config: LighterWsConfig) -> Result<Self, SessionError> {
        config.validate()?;
        Ok(Self { config, desired: BTreeSet::new() })
    }
    pub fn with_default_config() -> Self { Self { config: LighterWsConfig::default(), desired: BTreeSet::new() } }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { &self.desired }
    pub fn set_desired<I>(&mut self, desired: I)
    where I: IntoIterator<Item = SubscriptionKey> {
        self.desired = desired.into_iter().collect();
    }

    pub async fn connect(&self) -> Result<LighterWsConnection, SessionError> {
        self.config.validate()?;
        let (socket, _) = connect_async(self.config.endpoint.as_str())
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))?;
        Ok(LighterWsConnection { socket })
    }

    pub async fn run<F, Fut>(&self, mut shutdown: watch::Receiver<bool>, mut on_update: F) -> Result<(), SessionError>
    where
        F: FnMut(LighterUpdate) -> Fut,
        Fut: Future<Output = ()>,
    {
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
                    if attempts >= self.config.reconnect.max_attempts {
                        return Err(SessionError::ReconnectExhausted(attempts));
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {},
                        result = shutdown.changed() => { let _ = result; return Ok(()) }
                    }
                    continue;
                }
            };
            attempts = 0;

            let subscriptions_failed = {
                let mut failed = false;
                // Lighter tracks unacked subscribe frames as inflight. Sending the
                // full desired set without reading acks trips code 30010, so drain
                // the socket between requests (and pace slightly).
                for key in &self.desired {
                    match connection.send_subscription(key).await {
                        Ok(()) => {}
                        Err(SessionError::WebSocket(_)) => {
                            failed = true;
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                    // Opportunistically drain any ready frames (acks / pings /
                    // errors) before queueing the next subscribe.
                    loop {
                        let drained = tokio::select! {
                            biased;
                            update = connection.next_update(now_ms()) => match update {
                                Ok(Some(update)) => {
                                    let is_error = matches!(&update, LighterUpdate::Error { .. });
                                    on_update(update).await;
                                    if is_error {
                                        failed = true;
                                        false
                                    } else {
                                        true
                                    }
                                }
                                Ok(None) => {
                                    failed = true;
                                    false
                                }
                                Err(SessionError::WebSocket(_)) => {
                                    failed = true;
                                    false
                                }
                                Err(error) => return Err(error),
                            },
                            _ = tokio::time::sleep(std::time::Duration::from_millis(25)) => false,
                            result = shutdown.changed() => { let _ = result; return Ok(()) }
                        };
                        if !drained || failed {
                            break;
                        }
                    }
                    if failed {
                        break;
                    }
                }
                failed
            };
            if !subscriptions_failed {
                let mut keepalive = tokio::time::interval(self.config.ping_interval);
                keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                keepalive.reset();
                loop {
                    let received_at_ms = now_ms();
                    let next = tokio::select! {
                        update = connection.next_update(received_at_ms) => match update {
                            Ok(next) => next,
                            Err(SessionError::WebSocket(_)) => break,
                            Err(error) => return Err(error),
                        },
                        _ = keepalive.tick() => {
                            if connection.send_ping().await.is_err() { break; }
                            continue;
                        }
                        result = shutdown.changed() => { let _ = result; return Ok(()) }
                    };
                    let Some(update) = next else { break };
                    let is_error = matches!(&update, LighterUpdate::Error { .. });
                    on_update(update).await;
                    if is_error {
                        // Server error envelopes (including rate-limit) force a
                        // clean reconnect rather than spinning on a poisoned socket.
                        break;
                    }
                }
            }

            // A failed send/read can leave the stream in an unusable state. Close
            // it before taking the same bounded reconnect path as a clean EOF.
            let _ = connection.close().await;
            attempts += 1;
            if attempts >= self.config.reconnect.max_attempts {
                return Err(SessionError::ReconnectExhausted(attempts));
            }
            tokio::select! {
                _ = tokio::time::sleep(self.config.reconnect.delay(attempts - 1)) => {},
                result = shutdown.changed() => { let _ = result; return Ok(()) }
            }
        }
    }
}

impl Default for LighterWsSession { fn default() -> Self { Self::with_default_config() } }

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
