use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Clone, Debug, PartialEq)]
pub struct FuturesBookLevel { pub price: f64, pub quantity: f64 }
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesBookUpdate {
    pub product_id: String,
    pub bids: Vec<FuturesBookLevel>,
    pub asks: Vec<FuturesBookLevel>,
    pub sequence: Option<u64>,
    pub timestamp_ms: Option<u64>,
    pub snapshot: bool,
    pub received_at_ms: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesTrade {
    pub trade_id: Option<String>, pub price: f64, pub quantity: f64, pub side: Option<String>, pub timestamp_ms: Option<u64>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesTradeUpdate { pub product_id: String, pub trades: Vec<FuturesTrade>, pub received_at_ms: u64 }
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesTickerUpdate {
    pub product_id: String, pub bid: Option<f64>, pub ask: Option<f64>, pub last: Option<f64>, pub volume: Option<f64>,
    pub open: Option<f64>, pub high: Option<f64>, pub low: Option<f64>, pub change: Option<f64>, pub change_pct: Option<f64>,
    pub timestamp_ms: Option<u64>, pub received_at_ms: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesFundingUpdate {
    pub product_id: String, pub funding_rate: Option<f64>, pub funding_rate_prediction: Option<f64>, pub timestamp_ms: Option<u64>, pub received_at_ms: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesMarkPriceUpdate { pub product_id: String, pub mark_price: f64, pub timestamp_ms: Option<u64>, pub received_at_ms: u64 }
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesSubscriptionAck { pub event: String, pub feed: Option<String>, pub product_ids: Vec<String>, pub message: Option<String> }

#[derive(Clone, Debug, PartialEq)]
pub enum FuturesUpdate {
    Book(FuturesBookUpdate),
    Trade(FuturesTradeUpdate),
    Ticker(FuturesTickerUpdate),
    Funding(FuturesFundingUpdate),
    MarkPrice(FuturesMarkPriceUpdate),
    Subscription(FuturesSubscriptionAck),
    Heartbeat,
    Unknown { feed: Option<String>, data: Value },
}
pub type DecodedFuturesMessage = FuturesUpdate;

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum FuturesDecodeError {
    #[error("invalid websocket JSON: {0}")]
    InvalidJson(String),
    #[error("websocket message is not a JSON object")]
    InvalidEnvelope,
    #[error("websocket message has no feed or event")]
    MissingFeed,
    #[error("malformed {feed} payload: {reason}")]
    Malformed { feed: String, reason: String },
}

pub fn decode_message(text: &str) -> Result<FuturesUpdate, FuturesDecodeError> { decode_futures_message(text, 0) }
pub fn decode_futures_message(text: &str, received_at_ms: u64) -> Result<FuturesUpdate, FuturesDecodeError> {
    let value: Value = serde_json::from_str(text).map_err(|e| FuturesDecodeError::InvalidJson(e.to_string()))?;
    decode_value(value, received_at_ms)
}
pub fn decode_futures_value(value: Value, received_at_ms: u64) -> Result<FuturesUpdate, FuturesDecodeError> { decode_value(value, received_at_ms) }

fn decode_value(value: Value, received_at_ms: u64) -> Result<FuturesUpdate, FuturesDecodeError> {
    let object = value.as_object().ok_or(FuturesDecodeError::InvalidEnvelope)?;
    if let Some(event) = object.get("event").and_then(Value::as_str) {
        return match event {
            "subscribed" | "unsubscribed" | "error" | "info" => Ok(FuturesUpdate::Subscription(FuturesSubscriptionAck {
                event: event.to_owned(), feed: object.get("feed").and_then(Value::as_str).map(str::to_owned),
                product_ids: strings(object.get("product_ids")), message: object.get("message").and_then(Value::as_str).map(str::to_owned),
            })),
            "heartbeat" => Ok(FuturesUpdate::Heartbeat),
            _ => Ok(FuturesUpdate::Unknown { feed: None, data: value }),
        };
    }
    let feed = object.get("feed").and_then(Value::as_str).ok_or(FuturesDecodeError::MissingFeed)?.to_owned();
    match feed.as_str() {
        "book_snapshot" => parse_book(object, &feed, received_at_ms, true),
        "book" => parse_book(object, &feed, received_at_ms, false),
        "trade" | "trades" => parse_trades(object, &feed, received_at_ms),
        "ticker" | "ticker_lite" => parse_ticker(object, &feed, received_at_ms),
        "funding_rate" | "funding" => parse_funding(object, &feed, received_at_ms),
        "mark_price" | "mark" => parse_mark(object, &feed, received_at_ms),
        _ => Ok(FuturesUpdate::Unknown { feed: Some(feed), data: Value::Object(object.clone()) }),
    }
}

fn product_id(object: &Map<String, Value>, feed: &str) -> Result<String, FuturesDecodeError> {
    object.get("product_id").and_then(Value::as_str).filter(|s| !s.trim().is_empty()).map(str::to_owned)
        .ok_or_else(|| malformed(feed, "missing product_id"))
}
fn parse_book(object: &Map<String, Value>, feed: &str, received_at_ms: u64, snapshot: bool) -> Result<FuturesUpdate, FuturesDecodeError> {
    let product_id = product_id(object, feed)?;
    let bids = parse_levels(object.get("bids"), feed)?;
    let asks = parse_levels(object.get("asks"), feed)?;
    if !snapshot && bids.is_empty() && asks.is_empty() {
        let side = object.get("side").and_then(Value::as_str).ok_or_else(|| malformed(feed, "missing side or levels"))?;
        let level = parse_level(object, feed)?;
        match side.to_ascii_lowercase().as_str() { "buy" | "bid" | "bids" => return Ok(FuturesUpdate::Book(FuturesBookUpdate { product_id, bids: vec![level], asks: vec![], sequence: number_u64(object.get("seq").or_else(|| object.get("sequence"))), timestamp_ms: timestamp(object), snapshot: false, received_at_ms })), "sell" | "ask" | "asks" => return Ok(FuturesUpdate::Book(FuturesBookUpdate { product_id, bids: vec![], asks: vec![level], sequence: number_u64(object.get("seq").or_else(|| object.get("sequence"))), timestamp_ms: timestamp(object), snapshot: false, received_at_ms })), _ => return Err(malformed(feed, "invalid side")), }
    }
    if !snapshot && bids.is_empty() && asks.is_empty() { return Err(malformed(feed, "missing bids/asks")); }
    Ok(FuturesUpdate::Book(FuturesBookUpdate { product_id, bids, asks, sequence: number_u64(object.get("seq").or_else(|| object.get("sequence"))), timestamp_ms: timestamp(object), snapshot, received_at_ms }))
}
fn parse_levels(value: Option<&Value>, feed: &str) -> Result<Vec<FuturesBookLevel>, FuturesDecodeError> {
    let Some(value) = value else { return Ok(Vec::new()) };
    let rows = value.as_array().ok_or_else(|| malformed(feed, "levels must be an array"))?;
    rows.iter().map(|row| match row { Value::Object(o) => parse_level(o, feed), Value::Array(a) if a.len() >= 2 => Ok(FuturesBookLevel { price: number(&a[0]).ok_or_else(|| malformed(feed, "invalid level price"))?, quantity: number(&a[1]).ok_or_else(|| malformed(feed, "invalid level quantity"))? }), _ => Err(malformed(feed, "level must be object or [price, quantity]")) }).collect()
}
fn parse_level(object: &Map<String, Value>, feed: &str) -> Result<FuturesBookLevel, FuturesDecodeError> {
    let price = object.get("price").or_else(|| object.get("px")).and_then(number).ok_or_else(|| malformed(feed, "invalid level price"))?;
    let quantity = object.get("qty").or_else(|| object.get("quantity")).or_else(|| object.get("size")).or_else(|| object.get("sz")).and_then(number).ok_or_else(|| malformed(feed, "invalid level quantity"))?;
    Ok(FuturesBookLevel { price, quantity })
}
fn parse_trades(object: &Map<String, Value>, feed: &str, received_at_ms: u64) -> Result<FuturesUpdate, FuturesDecodeError> {
    let product_id = product_id(object, feed)?;
    let standalone = Value::Object(object.clone());
    let rows = object.get("trades").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(std::slice::from_ref(&standalone));
    let mut trades = Vec::with_capacity(rows.len());
    for row in rows {
        let o = row.as_object().ok_or_else(|| malformed(feed, "trade must be an object"))?;
        trades.push(FuturesTrade { trade_id: o.get("trade_id").or_else(|| o.get("id")).or_else(|| o.get("tid")).and_then(string), price: required_number(o, &["price", "px"], feed, "price")?, quantity: required_number(o, &["qty", "quantity", "size", "sz"], feed, "quantity")?, side: o.get("side").and_then(string), timestamp_ms: timestamp(o) });
    }
    if trades.is_empty() { return Err(malformed(feed, "trades is empty")); }
    Ok(FuturesUpdate::Trade(FuturesTradeUpdate { product_id, trades, received_at_ms }))
}
fn parse_ticker(object: &Map<String, Value>, feed: &str, received_at_ms: u64) -> Result<FuturesUpdate, FuturesDecodeError> {
    Ok(FuturesUpdate::Ticker(FuturesTickerUpdate { product_id: product_id(object, feed)?, bid: optional_number(object, &["bid", "bid_price"]), ask: optional_number(object, &["ask", "ask_price"]), last: optional_number(object, &["last", "last_price"]), volume: optional_number(object, &["volume", "vol24h"]), open: optional_number(object, &["open", "open_price"]), high: optional_number(object, &["high", "high_price"]), low: optional_number(object, &["low", "low_price"]), change: optional_number(object, &["change"]), change_pct: optional_number(object, &["change_pct", "changePercent"]), timestamp_ms: timestamp(object), received_at_ms }))
}
fn parse_funding(object: &Map<String, Value>, feed: &str, received_at_ms: u64) -> Result<FuturesUpdate, FuturesDecodeError> {
    let funding_rate = optional_number(object, &["funding_rate", "relative_funding_rate", "fundingRate"]);
    if funding_rate.is_none() { return Err(malformed(feed, "missing funding rate")); }
    Ok(FuturesUpdate::Funding(FuturesFundingUpdate { product_id: product_id(object, feed)?, funding_rate, funding_rate_prediction: optional_number(object, &["funding_rate_prediction", "fundingRatePrediction"]), timestamp_ms: timestamp(object), received_at_ms }))
}
fn parse_mark(object: &Map<String, Value>, feed: &str, received_at_ms: u64) -> Result<FuturesUpdate, FuturesDecodeError> {
    Ok(FuturesUpdate::MarkPrice(FuturesMarkPriceUpdate { product_id: product_id(object, feed)?, mark_price: required_number(object, &["mark_price", "markPrice", "price"], feed, "mark_price")?, timestamp_ms: timestamp(object), received_at_ms }))
}

fn required_number(object: &Map<String, Value>, names: &[&str], feed: &str, label: &str) -> Result<f64, FuturesDecodeError> { optional_number(object, names).ok_or_else(|| malformed(feed, format!("missing or invalid {label}"))) }
fn optional_number(object: &Map<String, Value>, names: &[&str]) -> Option<f64> { names.iter().find_map(|name| object.get(*name).and_then(number)) }
fn number(value: &Value) -> Option<f64> { match value { Value::Number(n) => n.as_f64(), Value::String(s) => s.parse().ok(), _ => None } }
fn number_u64(value: Option<&Value>) -> Option<u64> { value.and_then(number).filter(|n| *n >= 0.0).map(|n| n as u64) }
fn timestamp(object: &Map<String, Value>) -> Option<u64> { number_u64(object.get("timestamp").or_else(|| object.get("time")).or_else(|| object.get("timestamp_ms"))) }
fn string(value: &Value) -> Option<String> { value.as_str().map(str::to_owned).or_else(|| number(value).map(|v| v.to_string())) }
fn strings(value: Option<&Value>) -> Vec<String> { value.and_then(Value::as_array).map(|a| a.iter().filter_map(string).collect()).unwrap_or_default() }
fn malformed(feed: &str, reason: impl Into<String>) -> FuturesDecodeError { FuturesDecodeError::Malformed { feed: feed.to_owned(), reason: reason.into() } }

#[derive(Clone, Debug, PartialEq)]
pub struct DecodedFrame { pub feed: String, pub update: FuturesUpdate }
pub fn decode_frame(text: &str, received_at_ms: u64) -> Result<DecodedFrame, FuturesDecodeError> {
    let update = decode_futures_message(text, received_at_ms)?;
    let feed = match &update { FuturesUpdate::Book(v) => if v.snapshot { "book_snapshot" } else { "book" }, FuturesUpdate::Trade(_) => "trade", FuturesUpdate::Ticker(_) => "ticker", FuturesUpdate::Funding(_) => "funding_rate", FuturesUpdate::MarkPrice(_) => "mark_price", FuturesUpdate::Subscription(v) => v.feed.as_deref().unwrap_or("event"), FuturesUpdate::Heartbeat => "heartbeat", FuturesUpdate::Unknown { feed, .. } => feed.as_deref().unwrap_or("unknown") }.to_owned();
    Ok(DecodedFrame { feed, update })
}
