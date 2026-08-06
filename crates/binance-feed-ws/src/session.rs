use crate::config::{CombinedWsConfig, WsConfigError, WsEndpoint};
use crate::decode::{decode_combined_message, BinanceUpdate, DecodeError};
use binance_types::{FeedChannel, SubscriptionKey};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::future::Future;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("invalid subscription for {key:?}: {reason}")]
    InvalidSubscription { key: SubscriptionKey, reason: String },
    #[error("websocket error: {0}")]
    WebSocket(String),
    #[error("decode error: {0}")]
    Decode(#[from] DecodeError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("configuration error: {0}")]
    Config(#[from] WsConfigError),
    #[error("reconnect attempts exhausted after {0} attempts")]
    ReconnectExhausted(usize),
}

/// Lowercase Binance stream name for one subscription key.
///
/// Trades map to `@trade` on spot and `@aggTrade` on USD-M futures (futures
/// has no raw trade stream); ticker maps to `@bookTicker` on both markets;
/// Depth5 maps to the bounded `@depth5@100ms` partial-book stream.
pub fn stream_name(key: &SubscriptionKey) -> Result<String, SessionError> {
    let symbol = key.market.symbol.trim().to_ascii_lowercase();
    if symbol.is_empty() {
        return Err(SessionError::InvalidSubscription {
            key: key.clone(),
            reason: "empty symbol".into(),
        });
    }
    let suffix = match (&key.channel, key.market.is_future()) {
        (FeedChannel::Trades, true) => "aggTrade",
        (FeedChannel::Trades, false) => "trade",
        (FeedChannel::Ticker, _) => "bookTicker",
        (FeedChannel::Depth5, _) => "depth5@100ms",
    };
    Ok(format!("{symbol}@{suffix}"))
}

/// Combined-stream connection URL: `{endpoint}?streams=a/b/c`.
pub fn combined_stream_url(
    endpoint: &WsEndpoint,
    streams: &[String],
) -> Result<String, SessionError> {
    if streams.is_empty() {
        return Err(SessionError::Config(WsConfigError::EmptyStreams));
    }
    if streams.iter().any(|s| s.trim().is_empty()) {
        return Err(SessionError::Config(WsConfigError::EmptyStream));
    }
    let separator = if endpoint.as_str().contains('?') { '&' } else { '?' };
    Ok(format!("{}{}streams={}", endpoint.as_str(), separator, streams.join("/")))
}

/// Explicit SUBSCRIBE frame; the runtime uses URL-encoded streams, so these
/// encoders exist for live re-subscription tooling and protocol tests.
pub fn encode_subscribe(streams: &[String], id: u64) -> Result<String, SessionError> {
    encode_request("SUBSCRIBE", streams, id)
}
pub fn encode_unsubscribe(streams: &[String], id: u64) -> Result<String, SessionError> {
    encode_request("UNSUBSCRIBE", streams, id)
}
fn encode_request(method: &str, streams: &[String], id: u64) -> Result<String, SessionError> {
    if streams.is_empty() {
        return Err(SessionError::Config(WsConfigError::EmptyStreams));
    }
    if streams.iter().any(|s| s.trim().is_empty()) {
        return Err(SessionError::Config(WsConfigError::EmptyStream));
    }
    Ok(serde_json::to_string(&json!({"method": method, "params": streams, "id": id}))?)
}

pub struct CombinedWsConnection {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}
impl CombinedWsConnection {
    pub async fn send_text(&mut self, text: String) -> Result<(), SessionError> {
        self.socket
            .send(Message::Text(text.into()))
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))
    }
    pub async fn next_update(
        &mut self,
        received_at_ms: u64,
    ) -> Result<Option<BinanceUpdate>, SessionError> {
        while let Some(message) = self.socket.next().await {
            match message.map_err(|e| SessionError::WebSocket(e.to_string()))? {
                Message::Text(text) => {
                    return Ok(Some(decode_combined_message(&text, received_at_ms)?))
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

/// One combined-stream session per market (spot or USD-M futures). Streams are
/// part of the connection URL, so every reconnect re-subscribes implicitly.
/// Reconnects are bounded by [`crate::ReconnectConfig`].
pub struct CombinedWsSession {
    pub config: CombinedWsConfig,
    streams: Vec<String>,
}
impl CombinedWsSession {
    pub fn new(config: CombinedWsConfig) -> Result<Self, SessionError> {
        config.validate()?;
        Ok(Self { config, streams: Vec::new() })
    }
    pub fn streams(&self) -> &[String] {
        &self.streams
    }
    pub fn set_streams<I, S>(&mut self, streams: I)
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.streams = streams
            .into_iter()
            .map(Into::into)
            .filter(|s: &String| !s.trim().is_empty())
            .collect();
    }
    pub fn set_desired<'a, I>(&mut self, desired: I) -> Result<(), SessionError>
    where
        I: IntoIterator<Item = &'a SubscriptionKey>,
    {
        self.streams = desired
            .into_iter()
            .map(stream_name)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(())
    }
    pub fn connection_url(&self) -> Result<String, SessionError> {
        combined_stream_url(&self.config.endpoint, &self.streams)
    }
    pub async fn connect(&self) -> Result<CombinedWsConnection, SessionError> {
        self.config.validate()?;
        let url = self.connection_url()?;
        let (socket, _) = connect_async(url)
            .await
            .map_err(|e| SessionError::WebSocket(e.to_string()))?;
        Ok(CombinedWsConnection { socket })
    }
    pub async fn run<F, Fut>(
        &self,
        mut shutdown: watch::Receiver<bool>,
        mut on_update: F,
    ) -> Result<(), SessionError>
    where
        F: FnMut(BinanceUpdate) -> Fut,
        Fut: Future<Output = ()>,
    {
        self.config.validate()?;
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
                Err(SessionError::Config(error)) => return Err(SessionError::Config(error)),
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
                let Some(update) = next else { break };
                on_update(update).await;
            }

            // A failed send/read can leave the stream in an unusable state.
            // Close it before taking the same bounded reconnect path as a
            // clean EOF.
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

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
