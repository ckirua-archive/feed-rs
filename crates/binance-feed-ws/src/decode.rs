use serde_json::{Map, Value};
use thiserror::Error;

/// One trade from `@trade` (spot) or `@aggTrade` (USD-M futures).
#[derive(Clone, Debug, PartialEq)]
pub struct TradeEvent {
    pub symbol: String,
    pub trade_id: Option<u64>,
    pub price: f64,
    pub quantity: f64,
    /// Binance `m`: true when the buyer is the maker (aggressor sold).
    pub buyer_is_maker: Option<bool>,
    pub trade_time_ms: Option<u64>,
    pub event_time_ms: Option<u64>,
    pub aggregate: bool,
    pub received_at_ms: u64,
}
impl TradeEvent {
    /// Aggressor side derived from the maker flag.
    pub fn side(&self) -> Option<&'static str> {
        self.buyer_is_maker.map(|maker| if maker { "sell" } else { "buy" })
    }
}

/// Best bid/ask from `@bookTicker`. Spot payloads have no `e` field; USD-M
/// futures payloads carry `e = "bookTicker"` plus event/transaction times.
#[derive(Clone, Debug, PartialEq)]
pub struct BookTickerEvent {
    pub symbol: String,
    pub update_id: Option<u64>,
    pub bid_price: f64,
    pub bid_quantity: f64,
    pub ask_price: f64,
    pub ask_quantity: f64,
    pub transaction_time_ms: Option<u64>,
    pub event_time_ms: Option<u64>,
    pub received_at_ms: u64,
}

/// Bounded partial book from `@depth5@100ms` (five levels, not full L2).
#[derive(Clone, Debug, PartialEq)]
pub struct DepthEvent {
    pub symbol: String,
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub update_id: Option<u64>,
    pub first_update_id: Option<u64>,
    pub event_time_ms: Option<u64>,
    pub transaction_time_ms: Option<u64>,
    pub received_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BinanceUpdate {
    Trade(TradeEvent),
    BookTicker(BookTickerEvent),
    Depth(DepthEvent),
    /// `{"result":null,"id":N}` acknowledgement for SUBSCRIBE/UNSUBSCRIBE.
    SubscriptionAck { id: Option<u64> },
    /// `{"code":..,"msg":".."}` control error.
    Error { code: Option<i64>, message: String },
    Unknown { stream: Option<String>, data: Value },
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("invalid websocket JSON: {0}")]
    InvalidJson(String),
    #[error("websocket message is not a JSON object")]
    InvalidEnvelope,
    #[error("malformed {kind} payload: {reason}")]
    Malformed { kind: String, reason: String },
}

/// Decode one combined-stream frame. Raw (non-combined) payloads decode too.
pub fn decode_combined_message(
    text: &str,
    received_at_ms: u64,
) -> Result<BinanceUpdate, DecodeError> {
    let value: Value =
        serde_json::from_str(text).map_err(|e| DecodeError::InvalidJson(e.to_string()))?;
    decode_combined_value(value, received_at_ms)
}

pub fn decode_combined_value(
    value: Value,
    received_at_ms: u64,
) -> Result<BinanceUpdate, DecodeError> {
    let object = value.as_object().ok_or(DecodeError::InvalidEnvelope)?;
    let (stream, data) = match (object.get("stream"), object.get("data")) {
        (Some(stream), Some(data)) => (
            stream.as_str().map(str::to_owned),
            data.as_object().ok_or(DecodeError::InvalidEnvelope)?,
        ),
        _ => (None, object),
    };
    decode_data(stream, data, received_at_ms)
}

fn decode_data(
    stream: Option<String>,
    object: &Map<String, Value>,
    received_at_ms: u64,
) -> Result<BinanceUpdate, DecodeError> {
    if object.contains_key("result") {
        return Ok(BinanceUpdate::SubscriptionAck { id: number_u64(object.get("id")) });
    }
    if let Some(message) = object.get("msg").and_then(Value::as_str) {
        return Ok(BinanceUpdate::Error {
            code: object.get("code").and_then(Value::as_i64),
            message: message.to_owned(),
        });
    }
    let stream_is_depth5 = stream
        .as_deref()
        .is_some_and(|name| name.contains("@depth5"));
    match object.get("e").and_then(Value::as_str) {
        Some("trade") => parse_trade(object, "trade", false, received_at_ms),
        Some("aggTrade") => parse_trade(object, "aggTrade", true, received_at_ms),
        Some("bookTicker") => parse_book_ticker(object, received_at_ms),
        Some("depthUpdate") if stream_is_depth5 || has_depth_levels(object) => {
            parse_depth(object, stream.as_deref(), received_at_ms)
        }
        // Spot bookTicker has no event-type field: identify it by shape.
        None if is_book_ticker_shape(object) => parse_book_ticker(object, received_at_ms),
        // Spot `@depth5@100ms` payloads use lastUpdateId + bids/asks arrays.
        None if stream_is_depth5 || is_partial_depth_shape(object) => {
            parse_depth(object, stream.as_deref(), received_at_ms)
        }
        _ => Ok(BinanceUpdate::Unknown { stream, data: Value::Object(object.clone()) }),
    }
}

fn is_book_ticker_shape(object: &Map<String, Value>) -> bool {
    ["s", "b", "B", "a", "A"].iter().all(|key| object.contains_key(*key))
        && !object.contains_key("bids")
        && !object.contains_key("asks")
}

fn is_partial_depth_shape(object: &Map<String, Value>) -> bool {
    object.contains_key("lastUpdateId")
        && (object.contains_key("bids") || object.contains_key("asks"))
}

fn has_depth_levels(object: &Map<String, Value>) -> bool {
    object.get("b").and_then(Value::as_array).is_some()
        || object.get("a").and_then(Value::as_array).is_some()
        || object.get("bids").and_then(Value::as_array).is_some()
        || object.get("asks").and_then(Value::as_array).is_some()
}

fn parse_trade(
    object: &Map<String, Value>,
    kind: &str,
    aggregate: bool,
    received_at_ms: u64,
) -> Result<BinanceUpdate, DecodeError> {
    Ok(BinanceUpdate::Trade(TradeEvent {
        symbol: symbol(object, kind)?,
        trade_id: number_u64(object.get("a").filter(|_| aggregate).or_else(|| object.get("t"))),
        price: required_number(object, "p", kind)?,
        quantity: required_number(object, "q", kind)?,
        buyer_is_maker: object.get("m").and_then(Value::as_bool),
        trade_time_ms: number_u64(object.get("T")),
        event_time_ms: number_u64(object.get("E")),
        aggregate,
        received_at_ms,
    }))
}

fn parse_book_ticker(
    object: &Map<String, Value>,
    received_at_ms: u64,
) -> Result<BinanceUpdate, DecodeError> {
    const KIND: &str = "bookTicker";
    Ok(BinanceUpdate::BookTicker(BookTickerEvent {
        symbol: symbol(object, KIND)?,
        update_id: number_u64(object.get("u")),
        bid_price: required_number(object, "b", KIND)?,
        bid_quantity: required_number(object, "B", KIND)?,
        ask_price: required_number(object, "a", KIND)?,
        ask_quantity: required_number(object, "A", KIND)?,
        transaction_time_ms: number_u64(object.get("T")),
        event_time_ms: number_u64(object.get("E")),
        received_at_ms,
    }))
}

fn parse_depth(
    object: &Map<String, Value>,
    stream: Option<&str>,
    received_at_ms: u64,
) -> Result<BinanceUpdate, DecodeError> {
    const KIND: &str = "depth5";
    let symbol = symbol(object, KIND)
        .or_else(|_| {
            symbol_from_stream(stream).ok_or_else(|| malformed(KIND, "missing symbol"))
        })?;
    Ok(BinanceUpdate::Depth(DepthEvent {
        symbol,
        bids: parse_levels(object, &["b", "bids"], KIND)?,
        asks: parse_levels(object, &["a", "asks"], KIND)?,
        update_id: number_u64(object.get("u").or_else(|| object.get("lastUpdateId"))),
        first_update_id: number_u64(object.get("U")),
        event_time_ms: number_u64(object.get("E")),
        transaction_time_ms: number_u64(object.get("T")),
        received_at_ms,
    }))
}

fn parse_levels(
    object: &Map<String, Value>,
    keys: &[&str],
    kind: &str,
) -> Result<Vec<(f64, f64)>, DecodeError> {
    let Some(rows) = keys.iter().find_map(|key| object.get(*key).and_then(Value::as_array)) else {
        return Ok(Vec::new());
    };
    let mut levels = Vec::with_capacity(rows.len().min(5));
    for row in rows.iter().take(5) {
        let pair = row
            .as_array()
            .ok_or_else(|| malformed(kind, "level must be [price, qty]"))?;
        let price = pair
            .first()
            .and_then(number)
            .ok_or_else(|| malformed(kind, "missing level price"))?;
        let quantity = pair
            .get(1)
            .and_then(number)
            .ok_or_else(|| malformed(kind, "missing level quantity"))?;
        levels.push((price, quantity));
    }
    Ok(levels)
}

fn symbol(object: &Map<String, Value>, kind: &str) -> Result<String, DecodeError> {
    object
        .get("s")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| malformed(kind, "missing symbol"))
}

fn symbol_from_stream(stream: Option<&str>) -> Option<String> {
    stream?
        .split('@')
        .next()
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.to_ascii_uppercase())
}

fn required_number(object: &Map<String, Value>, key: &str, kind: &str) -> Result<f64, DecodeError> {
    object
        .get(key)
        .and_then(number)
        .ok_or_else(|| malformed(kind, format!("missing or invalid {key}")))
}

fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn number_u64(value: Option<&Value>) -> Option<u64> {
    value.and_then(number).filter(|n| *n >= 0.0).map(|n| n as u64)
}

fn malformed(kind: &str, reason: impl Into<String>) -> DecodeError {
    DecodeError::Malformed { kind: kind.to_owned(), reason: reason.into() }
}
