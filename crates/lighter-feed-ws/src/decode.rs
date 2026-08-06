//! Decoders for Lighter's documented public stream messages
//! (https://apidocs.lighter.xyz/docs/websocket-reference).
//!
//! Update channels arrive as `{"type":"update/trade","channel":"trade:0",...}`
//! and subscription acknowledgements as `"type":"subscribed/<channel>"`.
//! Initial data embedded in a `subscribed/*` acknowledgement is historical and
//! deliberately not replayed as live events.

use lighter_types::{FeedChannel, MarketId, SubscriptionKey};
use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Clone, Debug, PartialEq)]
pub struct LighterTrade {
    pub trade_id: Option<String>,
    pub market_id: MarketId,
    /// Decimal string exactly as sent by the venue.
    pub price: String,
    /// Decimal string exactly as sent by the venue.
    pub size: String,
    /// `true` when the resting (maker) order was an ask, i.e. the taker bought.
    pub is_maker_ask: Option<bool>,
    /// `trade`, `liquidation`, `deleverage`, or `market-settlement`.
    pub trade_type: Option<String>,
    pub timestamp_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TradesUpdate {
    pub market_id: MarketId,
    pub trades: Vec<LighterTrade>,
    pub nonce: Option<u64>,
    pub received_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BboLevel { pub price: String, pub size: String }

/// Best bid and offer from the `ticker` channel; updates on every nonce change.
#[derive(Clone, Debug, PartialEq)]
pub struct TickerUpdate {
    pub market_id: MarketId,
    pub symbol: Option<String>,
    pub bid: Option<BboLevel>,
    pub ask: Option<BboLevel>,
    pub nonce: Option<u64>,
    /// Envelope `timestamp` (milliseconds).
    pub timestamp_ms: Option<u64>,
    pub received_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum LighterUpdate {
    /// Subscription acknowledgement (`subscribed/trade`, `subscribed/ticker`, ...).
    Subscribed { key: Option<SubscriptionKey>, channel: String },
    Trades(TradesUpdate),
    Ticker(TickerUpdate),
    /// Server-reported error envelope.
    Error { message: String },
    Unknown { message_type: Option<String>, data: Value },
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("invalid websocket JSON: {0}")]
    InvalidJson(String),
    #[error("websocket message is not a JSON object")]
    InvalidEnvelope,
    #[error("malformed {channel} payload: {reason}")]
    Malformed { channel: String, reason: String },
}

/// Parse `trade:0` / `ticker/0` style channel names into a subscription key.
pub fn parse_channel(channel: &str) -> Option<SubscriptionKey> {
    let (name, market) = channel.split_once([':', '/'])?;
    let channel = FeedChannel::from_wire(name)?;
    let market_id = market.trim().parse::<MarketId>().ok()?;
    Some(SubscriptionKey::new(market_id, channel))
}

pub fn decode_message(text: &str, received_at_ms: u64) -> Result<LighterUpdate, DecodeError> {
    let value: Value = serde_json::from_str(text).map_err(|e| DecodeError::InvalidJson(e.to_string()))?;
    decode_value(value, received_at_ms)
}

pub fn decode_value(value: Value, received_at_ms: u64) -> Result<LighterUpdate, DecodeError> {
    let object = value.as_object().ok_or(DecodeError::InvalidEnvelope)?;
    let message_type = object.get("type").and_then(Value::as_str).unwrap_or_default();
    let channel = object.get("channel").and_then(Value::as_str).unwrap_or_default().to_owned();
    if message_type == "error" || object.get("error").is_some() {
        let message = object
            .get("message")
            .or_else(|| object.get("error"))
            .map(|v| v.as_str().map(str::to_owned).unwrap_or_else(|| v.to_string()))
            .unwrap_or_else(|| "websocket error".to_owned());
        return Ok(LighterUpdate::Error { message });
    }
    if let Some(rest) = message_type.strip_prefix("subscribed") {
        let _ = rest;
        return Ok(LighterUpdate::Subscribed { key: parse_channel(&channel), channel });
    }
    match message_type {
        "update/trade" => decode_trades(object, &channel, received_at_ms),
        "update/ticker" => decode_ticker(object, &channel, received_at_ms),
        _ => Ok(LighterUpdate::Unknown {
            message_type: object.get("type").and_then(Value::as_str).map(str::to_owned),
            data: Value::Object(object.clone()),
        }),
    }
}

fn channel_market_id(channel: &str) -> Option<MarketId> {
    parse_channel(channel).map(|key| key.market_id)
}

fn decode_trades(object: &Map<String, Value>, channel: &str, received_at_ms: u64) -> Result<LighterUpdate, DecodeError> {
    let market_id = channel_market_id(channel).ok_or_else(|| malformed(channel, "missing market index in channel"))?;
    let mut trades = Vec::new();
    for field in ["trades", "liquidation_trades"] {
        let Some(rows) = object.get(field).and_then(Value::as_array) else { continue };
        for row in rows {
            let o = row.as_object().ok_or_else(|| malformed(channel, "trade must be an object"))?;
            trades.push(decode_trade(o, market_id, channel)?);
        }
    }
    Ok(LighterUpdate::Trades(TradesUpdate {
        market_id,
        trades,
        nonce: uint(object.get("nonce")),
        received_at_ms,
    }))
}

fn decode_trade(o: &Map<String, Value>, default_market_id: MarketId, channel: &str) -> Result<LighterTrade, DecodeError> {
    let price = decimal(o.get("price")).ok_or_else(|| malformed(channel, "missing or invalid trade price"))?;
    let size = decimal(o.get("size")).ok_or_else(|| malformed(channel, "missing or invalid trade size"))?;
    let market_id = uint(o.get("market_id"))
        .and_then(|value| MarketId::try_from(value).ok())
        .unwrap_or(default_market_id);
    Ok(LighterTrade {
        trade_id: o
            .get("trade_id_str")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| uint(o.get("trade_id")).map(|id| id.to_string())),
        market_id,
        price,
        size,
        is_maker_ask: o.get("is_maker_ask").and_then(Value::as_bool),
        trade_type: o.get("type").and_then(Value::as_str).map(str::to_owned),
        timestamp_ms: uint(o.get("timestamp")),
    })
}

fn decode_ticker(object: &Map<String, Value>, channel: &str, received_at_ms: u64) -> Result<LighterUpdate, DecodeError> {
    let market_id = channel_market_id(channel).ok_or_else(|| malformed(channel, "missing market index in channel"))?;
    let ticker = object
        .get("ticker")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed(channel, "missing ticker object"))?;
    Ok(LighterUpdate::Ticker(TickerUpdate {
        market_id,
        symbol: ticker.get("s").and_then(Value::as_str).map(str::to_owned),
        bid: bbo_level(ticker.get("b")),
        ask: bbo_level(ticker.get("a")),
        nonce: uint(object.get("nonce")),
        timestamp_ms: uint(object.get("timestamp")),
        received_at_ms,
    }))
}

fn bbo_level(value: Option<&Value>) -> Option<BboLevel> {
    let o = value?.as_object()?;
    Some(BboLevel { price: decimal(o.get("price"))?, size: decimal(o.get("size"))? })
}

fn decimal(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn uint(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn malformed(channel: &str, reason: impl Into<String>) -> DecodeError {
    DecodeError::Malformed { channel: channel.to_owned(), reason: reason.into() }
}
