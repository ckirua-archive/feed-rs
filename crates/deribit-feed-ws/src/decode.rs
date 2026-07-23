//! Lossless decoding of Deribit public websocket messages (with legacy HL payload stubs).
//!
//! The exchange represents prices, sizes, and some identifiers as JSON strings.  The
//! decoder deliberately keeps those values as strings instead of converting them to
//! floating point numbers.  Numeric JSON values are accepted as well (and rendered
//! back to their JSON lexical representation) to make test and proxy feeds useful.

use deribit_types::{FeedChannel, MarketKey, QuoteCurrency, SubscriptionKey};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use thiserror::Error;

/// A decoded websocket envelope.  `channel` is retained verbatim so callers can
/// route messages without having to reconstruct the wire envelope.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedFrame {
    pub channel: String,
    pub data: DecodedPayload,
}

/// Typed payloads supported by the public Hyperliquid feed.
#[derive(Clone, Debug, PartialEq)]
pub enum DecodedPayload {
    SubscriptionResponse(SubscriptionResponse),
    AllMids(AllMidsPayload),
    AllDexsAssetCtxs(AllDexsAssetCtxsPayload),
    L2Book(L2BookPayload),
    Trades(TradesPayload),
    ActiveAssetCtx(Box<ActiveAssetCtxPayload>),
    /// A valid envelope for a channel this crate does not interpret yet.
    Unknown(Value),
    VolatilityIndex(VolatilityIndexPayload),
    PriceIndex(PriceIndexPayload),
    EstimatedExpirationPrice(EstimatedExpirationPricePayload),
    Perpetual(PerpetualPayload),
    InstrumentState(InstrumentStatePayload),
}

/// Compatibility alias for runtimes that call decoded envelopes inbound events.
pub type DecodedInbound = DecodedFrame;
pub type DecodedEvent = DecodedPayload;

/// Errors never discard malformed input: recognized channels carry their channel
/// name in `Malformed`, while malformed envelopes use `MissingChannel` or
/// `InvalidJson`.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("invalid websocket JSON: {0}")]
    InvalidJson(String),
    #[error("websocket message is not a JSON object")]
    InvalidEnvelope,
    #[error("websocket message has no channel")]
    MissingChannel,
    #[error("malformed {channel} payload: {reason}")]
    Malformed { channel: String, reason: String },
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct SubscriptionResponse {
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub subscription: Option<Value>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default)]
    pub ok: Option<bool>,
    #[serde(default)]
    pub error: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct AllMidsPayload {
    #[serde(deserialize_with = "deserialize_string_map")]
    pub mids: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
    #[serde(default)]
    pub dex: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct AllDexsAssetCtxsPayload {
    pub entries: Vec<DexAssetCtx>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
}

/// One dex's context array in an `allDexsAssetCtxs` update.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct DexAssetCtx {
    #[serde(default)]
    pub dex: Option<String>,
    #[serde(alias = "assetCtxs")]
    pub ctxs: Vec<AssetContext>,
}

/// Common asset context fields are typed, and unknown fields are retained in
/// `extra` for forward compatibility.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct AssetContext {
    #[serde(rename = "dayNtlVlm", alias = "day_ntl_vlm", default, deserialize_with = "deserialize_optional_string")]
    pub day_ntl_vlm: Option<String>,
    #[serde(rename = "funding", default, deserialize_with = "deserialize_optional_string")]
    pub funding: Option<String>,
    #[serde(rename = "impactPxs", alias = "impact_pxs", default, deserialize_with = "deserialize_optional_string_vec")]
    pub impact_pxs: Option<Vec<String>>,
    #[serde(rename = "markPx", alias = "mark_px", default, deserialize_with = "deserialize_optional_string")]
    pub mark_px: Option<String>,
    #[serde(rename = "midPx", alias = "mid_px", default, deserialize_with = "deserialize_optional_string")]
    pub mid_px: Option<String>,
    #[serde(rename = "oraclePx", alias = "oracle_px", default, deserialize_with = "deserialize_optional_string")]
    pub oracle_px: Option<String>,
    #[serde(rename = "openInterest", alias = "open_interest", default, deserialize_with = "deserialize_optional_string")]
    pub open_interest: Option<String>,
    #[serde(rename = "prevDayPx", alias = "prev_day_px", default, deserialize_with = "deserialize_optional_string")]
    pub prev_day_px: Option<String>,
    #[serde(rename = "premium", default, deserialize_with = "deserialize_optional_string")]
    pub premium: Option<String>,
    #[serde(rename = "dayBaseVlm", alias = "day_base_vlm", default, deserialize_with = "deserialize_optional_string")]
    pub day_base_vlm: Option<String>,
    #[serde(rename = "basis", default, deserialize_with = "deserialize_optional_string")]
    pub basis: Option<String>,
    #[serde(rename = "lastUpdate", alias = "last_update", default, deserialize_with = "deserialize_optional_u64")]
    pub last_update: Option<u64>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct L2BookPayload {
    pub coin: String,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub sequence: Option<u64>,
    /// Index zero is bids and index one is asks, as on the wire.
    pub levels: Vec<Vec<L2BookLevel>>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct L2BookLevel {
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub px: String,
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub sz: String,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub n: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct TradesPayload {
    pub trades: Vec<TradePayload>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct TradePayload {
    pub coin: String,
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub px: String,
    #[serde(deserialize_with = "deserialize_wire_string")]
    pub sz: String,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    pub hash: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_string")]
    pub tid: Option<String>,
    #[serde(default)]
    pub users: Option<Value>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct ActiveAssetCtxPayload {
    pub coin: String,
    pub ctx: AssetContext,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub time: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VolatilityIndexPayload {
    pub index_name: String,
    pub volatility: String,
    pub timestamp: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PriceIndexPayload {
    pub index_name: String,
    pub price: String,
    pub timestamp: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EstimatedExpirationPricePayload {
    pub index_name: String,
    pub price: String,
    pub seconds: i64,
    pub is_estimated: bool,
    pub left_ticks: Option<String>,
    pub total_ticks: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PerpetualPayload {
    pub instrument_name: String,
    pub interest: String,
    pub index_price: String,
    pub timestamp: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct InstrumentStatePayload {
    pub kind: String,
    pub currency: String,
    pub instrument_name: String,
    pub state: String,
    pub timestamp: Option<u64>,
}

/// Decode one complete text websocket frame.
pub fn decode_frame(text: &str) -> Result<DecodedFrame, DecodeError> {
    let value: Value = serde_json::from_str(text).map_err(|error| DecodeError::InvalidJson(error.to_string()))?;
    let object = value.as_object().ok_or(DecodeError::InvalidEnvelope)?;

    if object.get("jsonrpc").is_some() {
        return decode_deribit_rpc(object);
    }

    let channel = object
        .get("channel")
        .and_then(Value::as_str)
        .ok_or(DecodeError::MissingChannel)?
        .to_owned();
    let data = object.get("data").cloned().ok_or_else(|| malformed(&channel, "missing data"))?;
    let payload = match channel.as_str() {
        "subscriptionResponse" => parse_subscription_response(&channel, data),
        "allMids" => parse::<AllMidsPayload>(&channel, data),
        "allDexsAssetCtxs" => parse_all_dexs(&channel, data),
        "l2Book" => parse::<L2BookPayload>(&channel, data),
        "trades" => parse_trades(&channel, data),
        "activeAssetCtx" => parse_active(&channel, data),
        _ => Ok(DecodedPayload::Unknown(data)),
    }?;
    Ok(DecodedFrame { channel, data: payload })
}

fn decode_deribit_rpc(object: &Map<String, Value>) -> Result<DecodedFrame, DecodeError> {
    if let Some(result) = object.get("result") {
        let channels = match result {
            Value::Array(items) => items.clone(),
            Value::String(s) => vec![Value::String(s.clone())],
            other => vec![other.clone()],
        };
        return Ok(DecodedFrame {
            channel: "subscriptionResponse".into(),
            data: DecodedPayload::SubscriptionResponse(SubscriptionResponse {
                method: Some("subscribe".into()),
                subscription: channels.first().cloned(),
                status: Some("ok".into()),
                success: Some(true),
                ok: Some(true),
                error: object.get("error").cloned(),
            }),
        });
    }

    if object.get("method").and_then(Value::as_str) != Some("subscription") {
        return Ok(DecodedFrame {
            channel: "rpc".into(),
            data: DecodedPayload::Unknown(Value::Object(object.clone())),
        });
    }

    let params = object
        .get("params")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed("subscription", "missing params"))?;
    let channel = params
        .get("channel")
        .and_then(Value::as_str)
        .ok_or_else(|| malformed("subscription", "missing channel"))?
        .to_owned();
    let data = params
        .get("data")
        .cloned()
        .ok_or_else(|| malformed(&channel, "missing data"))?;
    let key = decode_deribit_channel(&channel)
        .ok_or_else(|| malformed(&channel, "unsupported Deribit channel"))?;
    let instrument = key
        .market
        .as_ref()
        .map(|m| m.instrument_name.clone())
        .unwrap_or_default();

    let payload = match &key.channel {
        FeedChannel::Book => Ok(DecodedPayload::L2Book(parse_deribit_book(
            &channel,
            &instrument,
            data,
        )?)),
        FeedChannel::Trades => Ok(DecodedPayload::Trades(parse_deribit_trades(
            &channel,
            &instrument,
            data,
        )?)),
        FeedChannel::Ticker => Ok(DecodedPayload::ActiveAssetCtx(Box::new(
            parse_deribit_ticker(&channel, &instrument, data)?,
        ))),
        FeedChannel::Perpetual => Ok(DecodedPayload::Perpetual(parse_deribit_perpetual(
            &channel,
            &instrument,
            data,
        )?)),
        FeedChannel::VolatilityIndex { index_name } => Ok(DecodedPayload::VolatilityIndex(
            parse_deribit_volatility_index(&channel, index_name, data)?,
        )),
        FeedChannel::PriceIndex { index_name } => Ok(DecodedPayload::PriceIndex(
            parse_deribit_price_index(&channel, index_name, data)?,
        )),
        FeedChannel::EstimatedExpirationPrice { index_name } => {
            Ok(DecodedPayload::EstimatedExpirationPrice(
                parse_deribit_estimated_expiration(&channel, index_name, data)?,
            ))
        }
        FeedChannel::InstrumentState { kind, currency } => {
            Ok(DecodedPayload::InstrumentState(parse_deribit_instrument_state(
                &channel, kind, currency, data,
            )?))
        }
    }?;
    Ok(DecodedFrame { channel, data: payload })
}

fn parse_deribit_book(
    channel: &str,
    instrument: &str,
    data: Value,
) -> Result<L2BookPayload, DecodeError> {
    let object = data
        .as_object()
        .ok_or_else(|| malformed(channel, "book data must be an object"))?;
    let mut bids = Vec::new();
    let mut asks = Vec::new();
    for (field, levels) in [("bids", &mut bids), ("asks", &mut asks)] {
        let Some(rows) = object.get(field).and_then(Value::as_array) else {
            continue;
        };
        for row in rows {
            let level = match row {
                Value::Array(cols) if cols.len() >= 2 => L2BookLevel {
                    px: wire_number_string(&cols[0]).ok_or_else(|| malformed(channel, "bad book px"))?,
                    sz: wire_number_string(&cols[1]).ok_or_else(|| malformed(channel, "bad book sz"))?,
                    n: cols.get(3).and_then(Value::as_u64),
                },
                Value::Object(map) => L2BookLevel {
                    px: map
                        .get("price")
                        .or_else(|| map.get("px"))
                        .and_then(wire_number_string)
                        .ok_or_else(|| malformed(channel, "bad book px"))?,
                    sz: map
                        .get("amount")
                        .or_else(|| map.get("sz"))
                        .and_then(wire_number_string)
                        .ok_or_else(|| malformed(channel, "bad book sz"))?,
                    n: map.get("orders").and_then(Value::as_u64),
                },
                _ => return Err(malformed(channel, "book level must be array or object")),
            };
            levels.push(level);
        }
    }
    Ok(L2BookPayload {
        coin: instrument.to_owned(),
        time: object
            .get("timestamp")
            .and_then(Value::as_u64)
            .or_else(|| object.get("change_id").and_then(Value::as_u64)),
        sequence: object.get("change_id").and_then(Value::as_u64),
        levels: vec![bids, asks],
    })
}

fn parse_deribit_trades(
    channel: &str,
    instrument: &str,
    data: Value,
) -> Result<TradesPayload, DecodeError> {
    let rows = match data {
        Value::Array(rows) => rows,
        Value::Object(_) => vec![data],
        _ => return Err(malformed(channel, "trades data must be array or object")),
    };
    let mut trades = Vec::with_capacity(rows.len());
    for row in rows {
        let object = row
            .as_object()
            .ok_or_else(|| malformed(channel, "trade must be an object"))?;
        trades.push(TradePayload {
            coin: object
                .get("instrument_name")
                .and_then(Value::as_str)
                .unwrap_or(instrument)
                .to_owned(),
            px: object
                .get("price")
                .and_then(wire_number_string)
                .ok_or_else(|| malformed(channel, "trade missing price"))?,
            sz: object
                .get("amount")
                .and_then(wire_number_string)
                .ok_or_else(|| malformed(channel, "trade missing amount"))?,
            side: object.get("direction").and_then(Value::as_str).map(str::to_owned),
            time: object.get("timestamp").and_then(Value::as_u64),
            hash: None,
            tid: object
                .get("trade_id")
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                }),
            users: None,
            extra: BTreeMap::new(),
        });
    }
    Ok(TradesPayload { trades })
}

fn parse_deribit_ticker(
    channel: &str,
    instrument: &str,
    data: Value,
) -> Result<ActiveAssetCtxPayload, DecodeError> {
    let object = data
        .as_object()
        .ok_or_else(|| malformed(channel, "ticker data must be an object"))?;
    let mark = object
        .get("mark_price")
        .or_else(|| object.get("last_price"))
        .and_then(wire_number_string);
    let index = object.get("index_price").and_then(wire_number_string);
    let funding = object.get("funding_8h").and_then(wire_number_string);
    Ok(ActiveAssetCtxPayload {
        coin: instrument.to_owned(),
        ctx: AssetContext {
            day_ntl_vlm: None,
            funding,
            impact_pxs: None,
            mark_px: mark,
            mid_px: object.get("best_bid_price").and_then(wire_number_string),
            oracle_px: index,
            open_interest: object.get("open_interest").and_then(wire_number_string),
            prev_day_px: None,
            premium: None,
            day_base_vlm: None,
            basis: None,
            last_update: object.get("timestamp").and_then(Value::as_u64),
            extra: BTreeMap::new(),
        },
        time: object.get("timestamp").and_then(Value::as_u64),
    })
}

fn wire_number_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Alias useful to runtimes that call websocket payloads messages.
pub fn decode_message(text: &str) -> Result<DecodedFrame, DecodeError> { decode_frame(text) }

fn parse_subscription_response(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let mut response = serde_json::from_value::<SubscriptionResponse>(data)
        .map_err(|error| malformed(channel, error.to_string()))?;
    if let Some(subscription) = response.subscription.take() {
        response.subscription = Some(canonicalize_subscription(subscription).map_err(|reason| malformed(channel, reason))?);
    }
    Ok(DecodedPayload::SubscriptionResponse(response))
}

/// Validate and reduce the echoed subscription to the canonical wire shape.
///
/// Hyperliquid may add `dex` to market acknowledgements, including a null value
/// for the global/default DEX.  `l2Book` acknowledgements also echo the optional
/// `nSigFigs`, `mantissa`, and `fast` subscription fields.  The normalizer
/// intentionally rejects unknown fields, so accepted additive fields are checked
/// here and then removed after their identity has been verified.
pub fn market_from_instrument_name(name: &str) -> Option<MarketKey> {
    match name {
        "BTC-PERPETUAL" => Some(MarketKey::btc_perpetual()),
        "BTC_USDC-PERPETUAL" => Some(MarketKey::btc_usdc_perpetual()),
        "BTC_USDC" => Some(MarketKey::spot("BTC_USDC", QuoteCurrency::Usdc)),
        "BTC_USDT" => Some(MarketKey::spot("BTC_USDT", QuoteCurrency::Usdt)),
        "BTC_USDE" => Some(MarketKey::spot("BTC_USDE", QuoteCurrency::Usde)),
        other if other.starts_with("BTC_USDC-") => {
            Some(MarketKey::future(other, QuoteCurrency::Usdc))
        }
        other if other.starts_with("BTC-") => Some(MarketKey::future(other, QuoteCurrency::Usd)),
        other if other == "BTC_USDT" || other.starts_with("BTC_USDT") => {
            Some(MarketKey::spot(other, QuoteCurrency::Usdt))
        }
        other if other == "BTC_USDE" || other.starts_with("BTC_USDE") => {
            Some(MarketKey::spot(other, QuoteCurrency::Usde))
        }
        other if other.contains('_') && !other.contains('-') => {
            Some(MarketKey::spot(other, QuoteCurrency::Usdc))
        }
        _ => None,
    }
}

pub fn decode_deribit_channel(channel: &str) -> Option<SubscriptionKey> {
    if let Some(index_name) = channel.strip_prefix("deribit_volatility_index.") {
        if index_name.is_empty() || index_name.contains('.') {
            return None;
        }
        return Some(SubscriptionKey::global(FeedChannel::VolatilityIndex {
            index_name: index_name.to_owned(),
        }));
    }
    if let Some(index_name) = channel.strip_prefix("deribit_price_index.") {
        if index_name.is_empty() || index_name.contains('.') {
            return None;
        }
        return Some(SubscriptionKey::global(FeedChannel::PriceIndex {
            index_name: index_name.to_owned(),
        }));
    }
    if let Some(index_name) = channel.strip_prefix("estimated_expiration_price.") {
        if index_name.is_empty() || index_name.contains('.') {
            return None;
        }
        return Some(SubscriptionKey::global(FeedChannel::EstimatedExpirationPrice {
            index_name: index_name.to_owned(),
        }));
    }
    if let Some(rest) = channel.strip_prefix("instrument.state.") {
        let mut parts = rest.splitn(2, '.');
        let kind = parts.next()?.to_owned();
        let currency = parts.next()?.to_owned();
        if kind.is_empty() || currency.is_empty() || currency.contains('.') {
            return None;
        }
        return Some(SubscriptionKey::global(FeedChannel::InstrumentState {
            kind,
            currency,
        }));
    }
    let mut parts = channel.split('.');
    let kind = parts.next()?;
    let instrument_name = parts.next()?.to_owned();
    if instrument_name.is_empty() {
        return None;
    }
    let feed_channel = match kind {
        "book" => FeedChannel::Book,
        "trades" => FeedChannel::Trades,
        "ticker" => FeedChannel::Ticker,
        "perpetual" => FeedChannel::Perpetual,
        _ => return None,
    };
    let market = market_from_instrument_name(&instrument_name)?;
    market.validate().ok()?;
    Some(SubscriptionKey::market(market, feed_channel))
}

fn parse_deribit_perpetual(
    channel: &str,
    instrument: &str,
    data: Value,
) -> Result<PerpetualPayload, DecodeError> {
    let object = data
        .as_object()
        .ok_or_else(|| malformed(channel, "perpetual data must be an object"))?;
    Ok(PerpetualPayload {
        instrument_name: instrument.to_owned(),
        interest: object
            .get("interest")
            .and_then(wire_number_string)
            .ok_or_else(|| malformed(channel, "missing interest"))?,
        index_price: object
            .get("index_price")
            .and_then(wire_number_string)
            .ok_or_else(|| malformed(channel, "missing index_price"))?,
        timestamp: object.get("timestamp").and_then(Value::as_u64),
    })
}

fn parse_deribit_instrument_state(
    channel: &str,
    kind: &str,
    currency: &str,
    data: Value,
) -> Result<InstrumentStatePayload, DecodeError> {
    let object = data
        .as_object()
        .ok_or_else(|| malformed(channel, "instrument.state data must be an object"))?;
    let instrument_name = object
        .get("instrument_name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let state = object
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok(InstrumentStatePayload {
        kind: kind.to_owned(),
        currency: currency.to_owned(),
        instrument_name,
        state,
        timestamp: object.get("timestamp").and_then(Value::as_u64),
    })
}

fn parse_deribit_volatility_index(
    channel: &str,
    expected_index: &str,
    data: Value,
) -> Result<VolatilityIndexPayload, DecodeError> {
    let object = data
        .as_object()
        .ok_or_else(|| malformed(channel, "volatility index data must be an object"))?;
    let index_name = object
        .get("index_name")
        .and_then(Value::as_str)
        .unwrap_or(expected_index)
        .to_owned();
    if index_name.is_empty() {
        return Err(malformed(channel, "missing index_name"));
    }
    let volatility = object
        .get("volatility")
        .and_then(wire_number_string)
        .ok_or_else(|| malformed(channel, "missing volatility"))?;
    Ok(VolatilityIndexPayload {
        index_name,
        volatility,
        timestamp: object.get("timestamp").and_then(Value::as_u64),
    })
}

fn parse_deribit_price_index(
    channel: &str,
    expected_index: &str,
    data: Value,
) -> Result<PriceIndexPayload, DecodeError> {
    let object = data
        .as_object()
        .ok_or_else(|| malformed(channel, "price index data must be an object"))?;
    let index_name = object
        .get("index_name")
        .and_then(Value::as_str)
        .unwrap_or(expected_index)
        .to_owned();
    if index_name.is_empty() {
        return Err(malformed(channel, "missing index_name"));
    }
    let price = object
        .get("price")
        .and_then(wire_number_string)
        .ok_or_else(|| malformed(channel, "missing price"))?;
    Ok(PriceIndexPayload {
        index_name,
        price,
        timestamp: object.get("timestamp").and_then(Value::as_u64),
    })
}

fn parse_deribit_estimated_expiration(
    channel: &str,
    expected_index: &str,
    data: Value,
) -> Result<EstimatedExpirationPricePayload, DecodeError> {
    let object = data
        .as_object()
        .ok_or_else(|| malformed(channel, "estimated expiration data must be an object"))?;
    let price = object
        .get("price")
        .and_then(wire_number_string)
        .ok_or_else(|| malformed(channel, "missing price"))?;
    let seconds = object
        .get("seconds")
        .and_then(Value::as_i64)
        .ok_or_else(|| malformed(channel, "missing seconds"))?;
    let is_estimated = object
        .get("is_estimated")
        .and_then(Value::as_bool)
        .ok_or_else(|| malformed(channel, "missing is_estimated"))?;
    Ok(EstimatedExpirationPricePayload {
        index_name: expected_index.to_owned(),
        price,
        seconds,
        is_estimated,
        left_ticks: object.get("left_ticks").and_then(wire_number_string),
        total_ticks: object.get("total_ticks").and_then(wire_number_string),
    })
}

pub(crate) fn canonicalize_subscription(value: Value) -> Result<Value, String> {
    if let Some(channel) = value.as_str() {
        decode_deribit_channel(channel).ok_or_else(|| "subscription channel is malformed".to_owned())?;
        return Ok(Value::String(channel.to_owned()));
    }
    if let Some(channel) = value
        .as_object()
        .and_then(|object| object.get("channel"))
        .and_then(Value::as_str)
    {
        decode_deribit_channel(channel).ok_or_else(|| "subscription channel is malformed".to_owned())?;
        return Ok(Value::String(channel.to_owned()));
    }
    Err("subscription is not a Deribit channel".to_owned())
}

fn parse<T>(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError>
where
    T: DeserializeOwned,
    DecodedPayload: From<T>,
{
    serde_json::from_value::<T>(data)
        .map(DecodedPayload::from)
        .map_err(|error| malformed(channel, error.to_string()))
}

fn parse_all_dexs(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let (entries, time) = match data {
        Value::Array(_) => (
            serde_json::from_value::<Vec<DexAssetCtx>>(data)
                .map_err(|error| malformed(channel, error.to_string()))?,
            None,
        ),
        Value::Object(mut object) => {
            let time = object
                .remove("time")
                .map(|value| serde_json::from_value::<Option<u64>>(value).map_err(|error| malformed(channel, error.to_string())))
                .transpose()?
                .flatten();
            let ctxs = object
                .remove("ctxs")
                .and_then(|value| value.as_object().cloned())
                .unwrap_or_else(|| object.clone());
            let entries = ctxs
                .into_iter()
                .map(|(dex, value)| {
                    let ctxs = serde_json::from_value::<Vec<AssetContext>>(value)
                        .map_err(|error| malformed(channel, error.to_string()))?;
                    Ok(DexAssetCtx { dex: (!dex.is_empty()).then_some(dex), ctxs })
                })
                .collect::<Result<Vec<_>, DecodeError>>()?;
            (entries, time)
        }
        _ => return Err(malformed(channel, "expected array or object payload")),
    };
    Ok(DecodedPayload::AllDexsAssetCtxs(AllDexsAssetCtxsPayload { entries, time }))
}

fn parse_active(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let payload = serde_json::from_value::<ActiveAssetCtxPayload>(data)
        .map_err(|error| malformed(channel, error.to_string()))?;
    validate_active_identity(channel, &payload.coin)?;
    Ok(DecodedPayload::ActiveAssetCtx(Box::new(payload)))
}

fn validate_active_identity(channel: &str, coin: &str) -> Result<(), DecodeError> {
    if coin.trim() != coin || coin.is_empty() || coin.chars().any(char::is_whitespace) {
        return Err(malformed(channel, "activeAssetCtx coin identity is malformed"));
    }
    match coin.split_once(':') {
        Some((dex, name)) if !dex.is_empty() && !name.is_empty() && !name.contains(':') => Ok(()),
        Some(_) => Err(malformed(channel, "activeAssetCtx coin identity is ambiguous")),
        None if !coin.starts_with('@') => Ok(()),
        None => Err(malformed(channel, "activeAssetCtx requires a perpetual market identity")),
    }
}

fn parse_trades(channel: &str, data: Value) -> Result<DecodedPayload, DecodeError> {
    let trades = serde_json::from_value::<Vec<TradePayload>>(data)
        .map_err(|error| malformed(channel, error.to_string()))?;
    Ok(DecodedPayload::Trades(TradesPayload { trades }))
}



fn malformed(channel: &str, reason: impl Into<String>) -> DecodeError {
    DecodeError::Malformed { channel: channel.to_owned(), reason: reason.into() }
}


impl From<SubscriptionResponse> for DecodedPayload { fn from(value: SubscriptionResponse) -> Self { Self::SubscriptionResponse(value) } }
impl From<AllMidsPayload> for DecodedPayload { fn from(value: AllMidsPayload) -> Self { Self::AllMids(value) } }
impl From<L2BookPayload> for DecodedPayload { fn from(value: L2BookPayload) -> Self { Self::L2Book(value) } }
impl From<ActiveAssetCtxPayload> for DecodedPayload { fn from(value: ActiveAssetCtxPayload) -> Self { Self::ActiveAssetCtx(Box::new(value)) } }

fn deserialize_string_map<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let values = BTreeMap::<String, Value>::deserialize(deserializer)?;
    values
        .into_iter()
        .map(|(key, value)| wire_string(value).map(|value| (key, value)))
        .collect::<Result<BTreeMap<_, _>, _>>()
        .map_err(serde::de::Error::custom)
}

fn deserialize_wire_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    wire_string(value).map_err(serde::de::Error::custom)
}

fn deserialize_optional_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    value.map(wire_string).transpose().map_err(serde::de::Error::custom)
}

fn deserialize_optional_string_vec<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Vec<Value>>::deserialize(deserializer)?;
    value
        .map(|values| values.into_iter().map(wire_string).collect::<Result<Vec<_>, _>>())
        .transpose()
        .map_err(serde::de::Error::custom)
}

fn deserialize_optional_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    value
        .map(|value| match value {
            Value::Number(number) => number.as_u64().ok_or_else(|| "expected an unsigned integer".to_owned()),
            Value::String(string) => string.parse::<u64>().map_err(|_| "expected an unsigned integer string".to_owned()),
            _ => Err("expected an unsigned integer".to_owned()),
        })
        .transpose()
        .map_err(serde::de::Error::custom)
}

fn wire_string(value: Value) -> Result<String, String> {
    match value {
        Value::String(value) => Ok(value),
        Value::Number(value) => Ok(value.to_string()),
        _ => Err("expected a JSON string or number".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::{decode_deribit_channel, decode_frame, DecodedPayload};

    #[test]
    fn decodes_deribit_subscription_channel_string() {
        let frame = decode_frame(
            r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":"book.BTC-PERPETUAL.none.10.100ms","success":true}}"#,
        )
        .expect("Deribit subscription ack should decode");
        let DecodedPayload::SubscriptionResponse(response) = frame.data else {
            panic!("expected subscription response");
        };
        assert_eq!(
            response.subscription,
            Some(serde_json::json!("book.BTC-PERPETUAL.none.10.100ms"))
        );
    }

    #[test]
    fn decodes_numeric_trade_identifier() {
        let frame = decode_frame(
            r#"{"channel":"trades","data":[{"coin":"BTC-PERPETUAL","px":"100","sz":"1","side":"A","time":1,"tid":1114812386844916}]}"#,
        )
        .expect("numeric trade identifier should decode");
        let DecodedPayload::Trades(payload) = frame.data else {
            panic!("expected trades payload");
        };
        assert_eq!(payload.trades[0].tid.as_deref(), Some("1114812386844916"));
    }

    #[test]
    fn rejects_malformed_subscription_channel() {
        let frame = serde_json::json!({
            "channel": "subscriptionResponse",
            "data": {
                "method": "subscribe",
                "subscription": "book..none.10.100ms",
            },
        });
        assert!(
            decode_frame(&frame.to_string()).is_err(),
            "malformed acknowledgement should be rejected"
        );
    }

    #[test]
    fn decodes_deribit_rpc_book_notification() {
        let frame = decode_frame(
            r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL.none.10.100ms","data":{"timestamp":1,"change_id":9,"bids":[[100.5,10.0]],"asks":[[101.0,5.0]]}}}"#,
        )
        .expect("Deribit book notification should decode");
        assert_eq!(frame.channel, "book.BTC-PERPETUAL.none.10.100ms");
        let DecodedPayload::L2Book(book) = frame.data else {
            panic!("expected L2 book");
        };
        assert_eq!(book.coin, "BTC-PERPETUAL");
        assert_eq!(book.levels[0][0].px, "100.5");
        assert_eq!(book.levels[1][0].sz, "5.0");
    }

    #[test]
    fn decode_deribit_channel_parses_book_trades_ticker() {
        let book = decode_deribit_channel("book.BTC-PERPETUAL.none.10.100ms").unwrap();
        assert_eq!(book.channel, deribit_types::FeedChannel::Book);
        let trades = decode_deribit_channel("trades.BTC_USDC-PERPETUAL.100ms").unwrap();
        assert_eq!(trades.channel, deribit_types::FeedChannel::Trades);
        let ticker = decode_deribit_channel("ticker.BTC_USDC.100ms").unwrap();
        assert_eq!(ticker.channel, deribit_types::FeedChannel::Ticker);
        let vol = decode_deribit_channel("deribit_volatility_index.btc_usd").unwrap();
        assert!(matches!(
            vol.channel,
            deribit_types::FeedChannel::VolatilityIndex { ref index_name } if index_name == "btc_usd"
        ));
        assert!(vol.market.is_none());
        let perp = decode_deribit_channel("perpetual.BTC_USDC-PERPETUAL.100ms").unwrap();
        assert_eq!(perp.channel, deribit_types::FeedChannel::Perpetual);
        let state = decode_deribit_channel("instrument.state.option.USDC").unwrap();
        assert!(matches!(
            state.channel,
            deribit_types::FeedChannel::InstrumentState { ref kind, ref currency }
                if kind == "option" && currency == "USDC"
        ));
    }

    #[test]
    fn decodes_deribit_volatility_index_notification() {
        let frame = decode_frame(
            r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"deribit_volatility_index.btc_usdc","data":{"volatility":48.25,"timestamp":1619777946007,"index_name":"btc_usdc"}}}"#,
        )
        .expect("volatility index should decode");
        let DecodedPayload::VolatilityIndex(payload) = frame.data else {
            panic!("expected volatility index payload");
        };
        assert_eq!(payload.index_name, "btc_usdc");
        assert_eq!(payload.volatility, "48.25");
        assert_eq!(payload.timestamp, Some(1619777946007));
    }
}
