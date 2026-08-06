use serde_json::{Map, Value};
use thiserror::Error;

/// One decoded `publicTrade.*` row.
#[derive(Clone, Debug, PartialEq)]
pub struct PublicTrade {
    pub trade_id: Option<String>,
    pub price: f64,
    pub quantity: f64,
    pub side: Option<String>,
    pub timestamp_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TradeTopicUpdate {
    pub symbol: String,
    pub trades: Vec<PublicTrade>,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

/// One decoded `tickers.*` snapshot or delta. Bybit spot tickers omit the
/// best bid/ask fields, so every price field is optional.
#[derive(Clone, Debug, PartialEq)]
pub struct TickerTopicUpdate {
    pub symbol: String,
    pub last: Option<f64>,
    pub bid: Option<f64>,
    pub bid_size: Option<f64>,
    pub ask: Option<f64>,
    pub ask_size: Option<f64>,
    pub volume_24h: Option<f64>,
    pub turnover_24h: Option<f64>,
    pub change_pct: Option<f64>,
    pub snapshot: bool,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

/// One decoded `orderbook.1.*` snapshot or delta (one level per side).
#[derive(Clone, Debug, PartialEq)]
pub struct OrderbookTopicUpdate {
    pub symbol: String,
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub update_id: Option<u64>,
    pub sequence: Option<u64>,
    pub snapshot: bool,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

/// Operational acknowledgement for `subscribe` / `unsubscribe` requests.
#[derive(Clone, Debug, PartialEq)]
pub struct SubscriptionAck {
    pub op: String,
    pub success: bool,
    pub req_id: Option<String>,
    pub ret_msg: Option<String>,
    pub conn_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PublicUpdate {
    Subscription(SubscriptionAck),
    Pong,
    Trades(TradeTopicUpdate),
    Ticker(TickerTopicUpdate),
    Orderbook(OrderbookTopicUpdate),
    Unknown { topic: Option<String>, data: Value },
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("invalid websocket JSON: {0}")]
    InvalidJson(String),
    #[error("websocket message is not a JSON object")]
    InvalidEnvelope,
    #[error("websocket message has no op or topic")]
    MissingTopic,
    #[error("malformed {topic} payload: {reason}")]
    Malformed { topic: String, reason: String },
}

pub fn decode_public_message(text: &str, received_at_ms: u64) -> Result<PublicUpdate, DecodeError> {
    let value: Value =
        serde_json::from_str(text).map_err(|e| DecodeError::InvalidJson(e.to_string()))?;
    decode_public_value(value, received_at_ms)
}

pub fn decode_public_value(value: Value, received_at_ms: u64) -> Result<PublicUpdate, DecodeError> {
    let object = value.as_object().ok_or(DecodeError::InvalidEnvelope)?;
    if let Some(op) = object.get("op").and_then(Value::as_str) {
        return Ok(match op {
            // The linear stream answers `{"op":"pong",...}`; the spot stream
            // echoes `{"op":"ping","ret_msg":"pong","success":true,...}`.
            "pong" => PublicUpdate::Pong,
            "ping" if object.get("ret_msg").and_then(Value::as_str) == Some("pong") => {
                PublicUpdate::Pong
            }
            "subscribe" | "unsubscribe" => PublicUpdate::Subscription(SubscriptionAck {
                op: op.to_owned(),
                success: object
                    .get("success")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                req_id: string_field(object, "req_id"),
                ret_msg: string_field(object, "ret_msg"),
                conn_id: string_field(object, "conn_id"),
            }),
            _ => PublicUpdate::Unknown {
                topic: None,
                data: value,
            },
        });
    }
    let Some(topic) = object.get("topic").and_then(Value::as_str) else {
        return Err(DecodeError::MissingTopic);
    };
    let topic = topic.to_owned();
    if let Some(symbol) = topic.strip_prefix("publicTrade.") {
        return parse_trades(object, &topic, symbol, received_at_ms);
    }
    if let Some(symbol) = topic.strip_prefix("tickers.") {
        return parse_ticker(object, &topic, symbol, received_at_ms);
    }
    if let Some(symbol) = topic.strip_prefix("orderbook.1.") {
        return parse_orderbook(object, &topic, symbol, received_at_ms);
    }
    Ok(PublicUpdate::Unknown {
        topic: Some(topic),
        data: value,
    })
}

fn parse_trades(
    object: &Map<String, Value>,
    topic: &str,
    symbol: &str,
    received_at_ms: u64,
) -> Result<PublicUpdate, DecodeError> {
    if symbol.trim().is_empty() {
        return Err(malformed(topic, "topic has no symbol"));
    }
    let rows = object
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| malformed(topic, "data must be an array"))?;
    if rows.is_empty() {
        return Err(malformed(topic, "data is empty"));
    }
    let mut trades = Vec::with_capacity(rows.len());
    for row in rows {
        let o = row
            .as_object()
            .ok_or_else(|| malformed(topic, "trade must be an object"))?;
        trades.push(PublicTrade {
            trade_id: o.get("i").and_then(string),
            price: required_number(o, &["p", "price"], topic, "price")?,
            quantity: required_number(o, &["v", "size", "qty"], topic, "quantity")?,
            side: o.get("S").or_else(|| o.get("side")).and_then(string),
            timestamp_ms: number_u64(o.get("T").or_else(|| o.get("time"))),
        });
    }
    Ok(PublicUpdate::Trades(TradeTopicUpdate {
        symbol: symbol.to_owned(),
        exchange_ts_ms: trades
            .iter()
            .find_map(|trade| trade.timestamp_ms)
            .or_else(|| number_u64(object.get("ts"))),
        trades,
        received_at_ms,
    }))
}

fn parse_ticker(
    object: &Map<String, Value>,
    topic: &str,
    symbol: &str,
    received_at_ms: u64,
) -> Result<PublicUpdate, DecodeError> {
    if symbol.trim().is_empty() {
        return Err(malformed(topic, "topic has no symbol"));
    }
    let data = object
        .get("data")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed(topic, "data must be an object"))?;
    Ok(PublicUpdate::Ticker(TickerTopicUpdate {
        symbol: symbol.to_owned(),
        last: optional_number(data, &["lastPrice"]),
        bid: optional_number(data, &["bid1Price"]),
        bid_size: optional_number(data, &["bid1Size"]),
        ask: optional_number(data, &["ask1Price"]),
        ask_size: optional_number(data, &["ask1Size"]),
        volume_24h: optional_number(data, &["volume24h"]),
        turnover_24h: optional_number(data, &["turnover24h"]),
        change_pct: optional_number(data, &["price24hPcnt"]),
        snapshot: object.get("type").and_then(Value::as_str) != Some("delta"),
        exchange_ts_ms: number_u64(object.get("ts")),
        received_at_ms,
    }))
}

fn parse_orderbook(
    object: &Map<String, Value>,
    topic: &str,
    symbol: &str,
    received_at_ms: u64,
) -> Result<PublicUpdate, DecodeError> {
    if symbol.trim().is_empty() {
        return Err(malformed(topic, "topic has no symbol"));
    }
    let data = object
        .get("data")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed(topic, "data must be an object"))?;
    Ok(PublicUpdate::Orderbook(OrderbookTopicUpdate {
        symbol: symbol.to_owned(),
        bids: parse_levels(data, "b", topic)?,
        asks: parse_levels(data, "a", topic)?,
        update_id: number_u64(data.get("u")),
        sequence: number_u64(data.get("seq")),
        snapshot: object.get("type").and_then(Value::as_str) != Some("delta"),
        exchange_ts_ms: number_u64(object.get("ts")),
        received_at_ms,
    }))
}

fn parse_levels(
    data: &Map<String, Value>,
    key: &str,
    topic: &str,
) -> Result<Vec<(f64, f64)>, DecodeError> {
    let Some(rows) = data.get(key).and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut levels = Vec::with_capacity(rows.len().min(1));
    for row in rows.iter().take(1) {
        let pair = row
            .as_array()
            .ok_or_else(|| malformed(topic, "orderbook level must be [price, size]"))?;
        let price = pair
            .first()
            .and_then(number)
            .ok_or_else(|| malformed(topic, "missing orderbook price"))?;
        let size = pair
            .get(1)
            .and_then(number)
            .ok_or_else(|| malformed(topic, "missing orderbook size"))?;
        levels.push((price, size));
    }
    Ok(levels)
}

fn required_number(
    object: &Map<String, Value>,
    names: &[&str],
    topic: &str,
    label: &str,
) -> Result<f64, DecodeError> {
    optional_number(object, names)
        .ok_or_else(|| malformed(topic, format!("missing or invalid {label}")))
}
fn optional_number(object: &Map<String, Value>, names: &[&str]) -> Option<f64> {
    names
        .iter()
        .find_map(|name| object.get(*name).and_then(number))
}
fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}
fn number_u64(value: Option<&Value>) -> Option<u64> {
    value
        .and_then(number)
        .filter(|n| *n >= 0.0)
        .map(|n| n as u64)
}
fn string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| number(value).map(|v| v.to_string()))
}
fn string_field(object: &Map<String, Value>, name: &str) -> Option<String> {
    object.get(name).and_then(Value::as_str).map(str::to_owned)
}
fn malformed(topic: &str, reason: impl Into<String>) -> DecodeError {
    DecodeError::Malformed {
        topic: topic.to_owned(),
        reason: reason.into(),
    }
}
