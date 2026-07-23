//! Deterministic mapping from decoded websocket payloads to normalized feed events.
//!
//! This module intentionally has no transport or subscription-state side effects.  A
//! caller supplies the complete, current [`SymbolRegistry`] and a receive timestamp;
//! unknown instruments are reported as typed ignored outcomes rather than becoming
//! implicit registry entries.

use deribit_feed_ws::{
    ActiveAssetCtxPayload, AllDexsAssetCtxsPayload, AllMidsPayload, AssetContext, DecodedFrame,
    DecodedPayload, DexAssetCtx, EstimatedExpirationPricePayload, InstrumentStatePayload,
    L2BookPayload, PerpetualPayload, PriceIndexPayload, SubscriptionResponse, TradePayload,
    TradesPayload, VolatilityIndexPayload,
};
use deribit_types::{
    AssetContextData, AssetCtxUpdate, BookLevel, EstimatedExpirationPriceUpdate, FeedChannel,
    FeedEvent, FixedPoint, InstrumentStateUpdate, L2BookSnapshot, MarketKey, MarketKind, MidsUpdate,
    PerpetualUpdate, Price, PriceIndexUpdate, Quantity, SubscriptionAckStatus, SubscriptionKey,
    SubscriptionStatus, Symbol, SymbolRegistry, Trade, TradeBatch, TradeSide, VolatilityIndexUpdate,
    BTC_ESTIMATED_EXPIRATION_INDEXES, BTC_PRICE_INDEXES, BTC_VOLATILITY_INDEXES,
};
use serde_json::Value;
use std::collections::BTreeMap;
use thiserror::Error;

/// A symbol or market which was present on the wire but is not in the supplied
/// active registry.  This is deliberately data, not an error: global channels
/// commonly contain more symbols than the configured feed universe.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IgnoredUnknown {
    pub channel: String,
    pub coin: Option<String>,
    pub market: Option<MarketKey>,
}

/// One decoded frame can produce several market events and several ignored
/// symbols.  The order of both vectors is deterministic (market keys and wire
/// maps are ordered before conversion).
#[derive(Clone, Debug, PartialEq)]
pub enum Normalized {
    Event(FeedEvent),
    Ignored(IgnoredUnknown),
}

impl Normalized {
    pub fn event(&self) -> Option<&FeedEvent> { if let Self::Event(event) = self { Some(event) } else { None } }
    pub fn ignored(&self) -> Option<&IgnoredUnknown> { if let Self::Ignored(value) = self { Some(value) } else { None } }
}

pub type NormalizationItem = Normalized;
pub type NormalizationResult = Result<Vec<Normalized>, NormalizeError>;

/// Typed normalization failures.  Numeric failures retain both channel and coin
/// context so callers can distinguish a bad exchange update from an unknown symbol.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum NormalizeError {
    #[error("malformed {channel} payload for {coin}: {reason}")]
    Malformed { channel: String, coin: String, reason: String },
    #[error("malformed {channel} payload: {reason}")]
    MalformedChannel { channel: String, reason: String },
}

impl NormalizeError {
    fn coin(channel: &str, coin: &str, reason: impl Into<String>) -> Self {
        Self::Malformed { channel: channel.to_owned(), coin: coin.to_owned(), reason: reason.into() }
    }
    fn channel(channel: &str, reason: impl Into<String>) -> Self {
        Self::MalformedChannel { channel: channel.to_owned(), reason: reason.into() }
    }
}

/// Normalize one decoded websocket frame.  `received_at_ms` is the local receive
/// timestamp; exchange timestamps are copied from the decoded payload unchanged.
pub fn normalize_frame(
    frame: DecodedFrame,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    normalize_payload(&frame.channel, frame.data, registry, received_at_ms)
}

/// Alias for callers whose websocket layer calls frames inbound payloads.
pub fn normalize_decoded(
    frame: DecodedFrame,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    normalize_frame(frame, registry, received_at_ms)
}

/// Alias with a short name convenient for ingestion loops.
pub fn normalize(
    frame: DecodedFrame,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    normalize_frame(frame, registry, received_at_ms)
}

/// Normalize a typed payload when the caller already separated its channel.
pub fn normalize_payload(
    channel: &str,
    payload: DecodedPayload,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    match payload {
        DecodedPayload::SubscriptionResponse(value) => {
            Ok(vec![Normalized::Event(FeedEvent::SubscriptionStatus(
                normalize_subscription(channel, &value, received_at_ms)?,
            ))])
        }
        DecodedPayload::AllMids(value) => normalize_mids(channel, value, registry, received_at_ms),
        DecodedPayload::AllDexsAssetCtxs(value) => normalize_all_contexts(channel, value, registry, received_at_ms),
        DecodedPayload::ActiveAssetCtx(value) => normalize_active_context(channel, *value, registry, received_at_ms),
        DecodedPayload::L2Book(value) => normalize_book(channel, value, registry, received_at_ms),
        DecodedPayload::Trades(value) => normalize_trades(channel, value, registry, received_at_ms),
        DecodedPayload::VolatilityIndex(value) => {
            normalize_volatility_index(channel, value, received_at_ms)
        }
        DecodedPayload::PriceIndex(value) => normalize_price_index(channel, value, received_at_ms),
        DecodedPayload::EstimatedExpirationPrice(value) => {
            normalize_estimated_expiration(channel, value, received_at_ms)
        }
        DecodedPayload::Perpetual(value) => {
            normalize_perpetual(channel, value, registry, received_at_ms)
        }
        DecodedPayload::InstrumentState(value) => {
            normalize_instrument_state(channel, value, received_at_ms)
        }
        DecodedPayload::Unknown(_) => Ok(vec![Normalized::Ignored(IgnoredUnknown {
            channel: channel.to_owned(),
            coin: None,
            market: None,
        })]),
    }
}

fn normalize_subscription(
    channel: &str,
    response: &SubscriptionResponse,
    received_at_ms: u64,
) -> Result<SubscriptionStatus, NormalizeError> {
    let key = response
        .subscription
        .as_ref()
        .map(|value| subscription_key(channel, value))
        .transpose()?
        .unwrap_or_else(|| SubscriptionKey::market(MarketKey::btc_perpetual(), FeedChannel::Book));

    let method = response.method.as_deref().unwrap_or_default().to_ascii_lowercase();
    let status_text = response.status.as_deref().unwrap_or_default().to_ascii_lowercase();
    let accepted = response.success.or(response.ok).unwrap_or_else(|| {
        !matches!(status_text.as_str(), "error" | "err" | "failed" | "rejected" | "false")
            && response.error.is_none()
    });
    let status = if !accepted {
        SubscriptionAckStatus::Rejected
    } else if method == "unsubscribe" || matches!(status_text.as_str(), "unsubscribed" | "unsubscribe") {
        SubscriptionAckStatus::Unsubscribed
    } else {
        SubscriptionAckStatus::Subscribed
    };
    let detail = response.error.as_ref().map(value_detail).or_else(|| {
        response.status.clone().filter(|status| !status.eq_ignore_ascii_case("ok"))
    });
    Ok(SubscriptionStatus { key, status, received_at_ms, detail })
}

fn subscription_key(channel: &str, value: &Value) -> Result<SubscriptionKey, NormalizeError> {
    if let Some(channel_str) = value.as_str() {
        return deribit_feed_ws::decode_deribit_channel(channel_str).ok_or_else(|| {
            NormalizeError::channel(channel, "subscription channel is malformed")
        });
    }
    if let Some(channel_str) = value
        .as_object()
        .and_then(|object| object.get("channel"))
        .and_then(Value::as_str)
    {
        return deribit_feed_ws::decode_deribit_channel(channel_str).ok_or_else(|| {
            NormalizeError::channel(channel, "subscription channel is malformed")
        });
    }
    Err(NormalizeError::channel(
        channel,
        "subscription is not a Deribit channel",
    ))
}

fn parse_wire_market(channel: &str, instrument: &str, _active_context: bool) -> Result<MarketKey, NormalizeError> {
    if instrument.trim() != instrument || instrument.is_empty() || instrument.chars().any(char::is_whitespace) {
        return Err(NormalizeError::channel(channel, "subscription market identity is malformed"));
    }
    let market = deribit_feed_ws::market_from_instrument_name(instrument).ok_or_else(|| {
        NormalizeError::channel(channel, "subscription market identity is malformed")
    })?;
    market
        .validate()
        .map_err(|error| NormalizeError::channel(channel, error.to_string()))?;
    if market.instrument_name != instrument {
        return Err(NormalizeError::channel(
            channel,
            "subscription market identity is not canonical",
        ));
    }
    Ok(market)
}

fn normalize_mids(
    channel: &str,
    payload: AllMidsPayload,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    let mut result = Vec::new();
    for (coin, raw_price) in payload.mids {
        let market = resolve_market(registry, &coin, payload.dex.as_deref());
        let Some(market) = market else {
            result.push(Normalized::Ignored(IgnoredUnknown { channel: channel.to_owned(), coin: Some(coin), market: None }));
            continue;
        };
        let price = parse_fixed(channel, &market.instrument_name, &raw_price, "mid")?;
        result.push(Normalized::Event(FeedEvent::Mids(MidsUpdate {
            market,
            mid: price,
            exchange_ts_ms: payload.time,
            received_at_ms,
        })));
    }
    Ok(result)
}

fn normalize_all_contexts(
    channel: &str,
    payload: AllDexsAssetCtxsPayload,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    let mut raw = Vec::new();
    for entry in payload.entries {
        normalize_context_entry(channel, &entry, payload.time, registry, received_at_ms, &mut raw)?;
    }
    dedupe_context_events(raw)
}

fn dedupe_context_events(items: Vec<Normalized>) -> NormalizationResult {
    let mut contexts: BTreeMap<MarketKey, (AssetCtxUpdate, Option<u64>)> = BTreeMap::new();
    let mut result = Vec::new();
    for item in items {
        let Normalized::Event(FeedEvent::AssetCtx(update)) = item else {
            result.push(item);
            continue;
        };
        let key = update.market.clone();
        let timestamp = update.exchange_ts_ms;
        match contexts.get_mut(&key) {
            None => {
                contexts.insert(key, (update, timestamp));
            }
            Some((current, current_timestamp)) => {
                let newer = match (timestamp, *current_timestamp) {
                    (Some(incoming), Some(current)) => incoming >= current,
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (None, None) => true,
                };
                if newer {
                    let prior = current.context.clone();
                    let mut incoming = update;
                    incoming.context.mark_price = incoming.context.mark_price.or(prior.mark_price);
                    incoming.context.oracle_price = incoming.context.oracle_price.or(prior.oracle_price);
                    incoming.context.funding = incoming.context.funding.or(prior.funding);
                    *current_timestamp = timestamp.or(*current_timestamp);
                    *current = incoming;
                }
            }
        }
    }
    result.extend(contexts.into_values().map(|(update, _)| Normalized::Event(FeedEvent::AssetCtx(update))));
    Ok(result)
}
fn normalize_context_entry(
    channel: &str,
    entry: &DexAssetCtx,
    exchange_ts_ms: Option<u64>,
    registry: &SymbolRegistry,
    received_at_ms: u64,
    result: &mut Vec<Normalized>,
) -> Result<(), NormalizeError> {
    let dex = entry.dex.as_deref().map(str::trim).filter(|value| !value.is_empty());
    for (index, context) in entry.ctxs.iter().enumerate() {
        let coin_hint = context_coin(context);
        let market = resolve_context_market(registry, dex, index as u32, coin_hint.as_deref());
        let Some(market) = market else {
            result.push(Normalized::Ignored(IgnoredUnknown {
                channel: channel.to_owned(),
                coin: coin_hint.or_else(|| Some(index.to_string())),
                market: None,
            }));
            continue;
        };
        let context_data = context_data(channel, &market.instrument_name, context)?;
        result.push(Normalized::Event(FeedEvent::AssetCtx(AssetCtxUpdate {
            market,
            context: context_data,
            exchange_ts_ms: context.last_update.or(exchange_ts_ms),
            received_at_ms,
        })));
    }
    Ok(())
}

fn normalize_active_context(
    channel: &str,
    payload: ActiveAssetCtxPayload,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    let wire_market = parse_wire_market(channel, &payload.coin, true)?;
    let market = registry
        .lookup(&wire_market)
        .filter(|symbol| symbol.is_active() && symbol.key.is_future())
        .map(|symbol| symbol.key.clone());
    let Some(market) = market else {
        return Ok(vec![Normalized::Ignored(IgnoredUnknown {
            channel: channel.to_owned(),
            coin: Some(payload.coin),
            market: None,
        })]);
    };
    let context = context_data(channel, &market.instrument_name, &payload.ctx)?;
    Ok(vec![Normalized::Event(FeedEvent::AssetCtx(AssetCtxUpdate {
        market,
        context,
        exchange_ts_ms: payload.ctx.last_update.or(payload.time),
        received_at_ms,
    }))])
}
fn normalize_book(
    channel: &str,
    payload: L2BookPayload,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    let market = resolve_market(registry, &payload.coin, None);
    let Some(market) = market else {
        return Ok(vec![Normalized::Ignored(IgnoredUnknown {
            channel: channel.to_owned(),
            coin: Some(payload.coin),
            market: None,
        })]);
    };
    if payload.levels.len() > 2 {
        return Err(NormalizeError::coin(channel, &market.instrument_name, "book has more than bid and ask levels"));
    }
    let bids = parse_levels(channel, &market.instrument_name, payload.levels.first(), "bid")?;
    let asks = parse_levels(channel, &market.instrument_name, payload.levels.get(1), "ask")?;
    Ok(vec![Normalized::Event(FeedEvent::L2BookSnapshot(L2BookSnapshot {
        market,
        bids,
        asks,
        sequence: payload.sequence,
        exchange_ts_ms: payload.time,
        received_at_ms,
    }))])
}

fn parse_levels(
    channel: &str,
    coin: &str,
    levels: Option<&Vec<deribit_feed_ws::L2BookLevel>>,
    side: &str,
) -> Result<Vec<BookLevel>, NormalizeError> {
    levels
        .into_iter()
        .flatten()
        .map(|level| {
            Ok(BookLevel {
                price: parse_fixed(channel, coin, &level.px, &format!("{side} price"))?,
                size: parse_fixed(channel, coin, &level.sz, &format!("{side} size"))?,
            })
        })
        .collect()
}

fn normalize_trades(
    channel: &str,
    payload: TradesPayload,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    let mut batches: BTreeMap<MarketKey, Vec<Trade>> = BTreeMap::new();
    let mut ignored = Vec::new();
    for trade in payload.trades {
        let market = resolve_market(registry, &trade.coin, None);
        let Some(market) = market else {
            ignored.push(Normalized::Ignored(IgnoredUnknown { channel: channel.to_owned(), coin: Some(trade.coin), market: None }));
            continue;
        };
        let parsed = Trade {
            trade_id: trade.tid.or(trade.hash),
            price: parse_fixed(channel, &market.instrument_name, &trade.px, "trade price")?,
            size: parse_fixed(channel, &market.instrument_name, &trade.sz, "trade size")?,
            side: parse_side(trade.side.as_deref()),
            exchange_ts_ms: trade.time,
        };
        batches.entry(market).or_default().push(parsed);
    }
    let mut result = Vec::new();
    for (market, trades) in batches {
        let exchange_ts_ms = trades.iter().filter_map(|trade| trade.exchange_ts_ms).max();
        result.push(Normalized::Event(FeedEvent::Trades(TradeBatch {
            market,
            trades,
            exchange_ts_ms,
            received_at_ms,
        })));
    }
    result.extend(ignored);
    Ok(result)
}

fn normalize_volatility_index(
    channel: &str,
    payload: VolatilityIndexPayload,
    received_at_ms: u64,
) -> NormalizationResult {
    if !BTC_VOLATILITY_INDEXES
        .iter()
        .any(|name| *name == payload.index_name.as_str())
    {
        return Ok(vec![Normalized::Ignored(IgnoredUnknown {
            channel: channel.to_owned(),
            coin: Some(payload.index_name),
            market: None,
        })]);
    }
    let volatility = parse_fixed(channel, &payload.index_name, &payload.volatility, "volatility")?;
    Ok(vec![Normalized::Event(FeedEvent::VolatilityIndex(
        VolatilityIndexUpdate {
            index_name: payload.index_name,
            volatility,
            exchange_ts_ms: payload.timestamp,
            received_at_ms,
        },
    ))])
}

fn normalize_price_index(
    channel: &str,
    payload: PriceIndexPayload,
    received_at_ms: u64,
) -> NormalizationResult {
    if !BTC_PRICE_INDEXES
        .iter()
        .any(|name| *name == payload.index_name.as_str())
    {
        return Ok(vec![Normalized::Ignored(IgnoredUnknown {
            channel: channel.to_owned(),
            coin: Some(payload.index_name),
            market: None,
        })]);
    }
    let price = parse_fixed(channel, &payload.index_name, &payload.price, "price")?;
    Ok(vec![Normalized::Event(FeedEvent::PriceIndex(
        PriceIndexUpdate {
            index_name: payload.index_name,
            price,
            exchange_ts_ms: payload.timestamp,
            received_at_ms,
        },
    ))])
}

fn normalize_estimated_expiration(
    channel: &str,
    payload: EstimatedExpirationPricePayload,
    received_at_ms: u64,
) -> NormalizationResult {
    if !BTC_ESTIMATED_EXPIRATION_INDEXES
        .iter()
        .any(|name| *name == payload.index_name.as_str())
    {
        return Ok(vec![Normalized::Ignored(IgnoredUnknown {
            channel: channel.to_owned(),
            coin: Some(payload.index_name),
            market: None,
        })]);
    }
    let price = parse_fixed(channel, &payload.index_name, &payload.price, "price")?;
    let left_ticks = payload
        .left_ticks
        .as_deref()
        .map(|raw| parse_fixed(channel, &payload.index_name, raw, "left_ticks"))
        .transpose()?;
    let total_ticks = payload
        .total_ticks
        .as_deref()
        .map(|raw| parse_fixed(channel, &payload.index_name, raw, "total_ticks"))
        .transpose()?;
    Ok(vec![Normalized::Event(FeedEvent::EstimatedExpirationPrice(
        EstimatedExpirationPriceUpdate {
            index_name: payload.index_name,
            price,
            seconds: payload.seconds,
            is_estimated: payload.is_estimated,
            left_ticks,
            total_ticks,
            exchange_ts_ms: None,
            received_at_ms,
        },
    ))])
}

fn normalize_perpetual(
    channel: &str,
    payload: PerpetualPayload,
    registry: &SymbolRegistry,
    received_at_ms: u64,
) -> NormalizationResult {
    let Some(market) = resolve_market(registry, &payload.instrument_name, None) else {
        return Ok(vec![Normalized::Ignored(IgnoredUnknown {
            channel: channel.to_owned(),
            coin: Some(payload.instrument_name),
            market: None,
        })]);
    };
    let interest = parse_fixed(channel, &market.instrument_name, &payload.interest, "interest")?;
    let index_price =
        parse_fixed(channel, &market.instrument_name, &payload.index_price, "index_price")?;
    Ok(vec![Normalized::Event(FeedEvent::Perpetual(PerpetualUpdate {
        market,
        interest,
        index_price,
        exchange_ts_ms: payload.timestamp,
        received_at_ms,
    }))])
}

fn normalize_instrument_state(
    _channel: &str,
    payload: InstrumentStatePayload,
    received_at_ms: u64,
) -> NormalizationResult {
    // Keep option/future/spot lifecycle events even when the instrument is not
    // in the tradable non-option registry (that is the point of option kind).
    Ok(vec![Normalized::Event(FeedEvent::InstrumentState(
        InstrumentStateUpdate {
            kind: payload.kind,
            currency: payload.currency,
            instrument_name: payload.instrument_name,
            state: payload.state,
            exchange_ts_ms: payload.timestamp,
            received_at_ms,
        },
    ))])
}

fn parse_side(side: Option<&str>) -> TradeSide {
    match side.unwrap_or_default().to_ascii_lowercase().as_str() {
        "b" | "buy" | "bid" => TradeSide::Buy,
        "a" | "s" | "sell" | "ask" => TradeSide::Sell,
        _ => TradeSide::Unknown,
    }
}

fn context_data(channel: &str, coin: &str, context: &AssetContext) -> Result<AssetContextData, NormalizeError> {
    // The websocket wire schema uses camelCase names (markPx, oraclePx,
    // etc.), while decode.rs keeps the decoder's snake_case fields and
    // retains the wire names in `extra`. Read both representations so
    // fixture and live payloads populate the normalized context.
    let fields = [
        ("dayNtlVlm", context_scalar(context, context.day_ntl_vlm.as_deref(), "dayNtlVlm")),
        ("funding", context_scalar(context, context.funding.as_deref(), "funding")),
        ("markPx", context_scalar(context, context.mark_px.as_deref(), "markPx")),
        ("midPx", context_scalar(context, context.mid_px.as_deref(), "midPx")),
        ("oraclePx", context_scalar(context, context.oracle_px.as_deref(), "oraclePx")),
        ("openInterest", context_scalar(context, context.open_interest.as_deref(), "openInterest")),
        ("prevDayPx", context_scalar(context, context.prev_day_px.as_deref(), "prevDayPx")),
        ("premium", context_scalar(context, context.premium.as_deref(), "premium")),
        ("dayBaseVlm", context_scalar(context, context.day_base_vlm.as_deref(), "dayBaseVlm")),
        ("basis", context_scalar(context, context.basis.as_deref(), "basis")),
    ];
    for (name, value) in fields {
        if let Some(value) = value.as_deref() {
            parse_fixed(channel, coin, value, name)?;
        }
    }
    if let Some(values) = context_values(context, context.impact_pxs.as_deref(), "impactPxs") {
        for value in &values {
            parse_fixed(channel, coin, value, "impactPxs")?;
        }
    }
    Ok(AssetContextData {
        mark_price: context_scalar(context, context.mark_px.as_deref(), "markPx")
            .as_deref()
            .map(|value| parse_fixed(channel, coin, value, "markPx"))
            .transpose()?,
        oracle_price: context_scalar(context, context.oracle_px.as_deref(), "oraclePx")
            .as_deref()
            .map(|value| parse_fixed(channel, coin, value, "oraclePx"))
            .transpose()?,
        funding: context_scalar(context, context.funding.as_deref(), "funding")
            .as_deref()
            .map(|value| parse_fixed(channel, coin, value, "funding"))
            .transpose()?,
    })
}

fn context_scalar(context: &AssetContext, typed: Option<&str>, wire_name: &str) -> Option<String> {
    typed
        .map(str::to_owned)
        .or_else(|| context.extra.get(wire_name).and_then(value_string))
}

fn context_values(context: &AssetContext, typed: Option<&[String]>, wire_name: &str) -> Option<Vec<String>> {
    typed.map(|values| values.to_vec()).or_else(|| {
        context.extra.get(wire_name).map(|value| {
            value
                .as_array()
                .map(|values| values.iter().filter_map(value_string).collect())
                .unwrap_or_else(|| vec![value.to_string()])
        })
    })
}

fn value_string(value: &Value) -> Option<String> {
    (!value.is_null()).then(|| value.as_str().map(str::to_owned).unwrap_or_else(|| value.to_string()))
}

fn parse_fixed(channel: &str, coin: &str, raw: &str, field: &str) -> Result<FixedPoint, NormalizeError> {
    let text = raw.trim();
    if text.is_empty() {
        return Err(NormalizeError::coin(channel, coin, format!("{field} is empty")));
    }
    FixedPoint::parse(text).map_err(|reason| {
        NormalizeError::coin(channel, coin, format!("invalid {field} numeric string {raw:?}: {reason}"))
    })
}

fn context_coin(context: &AssetContext) -> Option<String> {
    ["coin", "name", "symbol"]
        .iter()
        .find_map(|key| context.extra.get(*key).and_then(Value::as_str).map(str::to_owned))
}

fn resolve_context_market(
    registry: &SymbolRegistry,
    _dex: Option<&str>,
    _index: u32,
    coin_hint: Option<&str>,
) -> Option<MarketKey> {
    coin_hint.and_then(|coin| resolve_market(registry, coin, None))
}

fn resolve_market(registry: &SymbolRegistry, wire_instrument: &str, _dex: Option<&str>) -> Option<MarketKey> {
    let name = wire_instrument.trim();
    if name.is_empty() {
        return None;
    }
    registry
        .lookup_instrument(name)
        .filter(|symbol| symbol.is_active())
        .map(|symbol| symbol.key.clone())
        .or_else(|| {
            deribit_feed_ws::market_from_instrument_name(name).and_then(|key| {
                registry
                    .lookup(&key)
                    .filter(|symbol| symbol.is_active())
                    .map(|symbol| symbol.key.clone())
            })
        })
}


fn value_detail(value: &Value) -> String {
    value.as_str().map(str::to_owned).unwrap_or_else(|| value.to_string())
}

// Keep these imports type-checked as part of the public mapper contract.
#[allow(dead_code)]
fn _public_type_markers(_: Option<Symbol>, _: Option<Price>, _: Option<Quantity>, _: MarketKind, _: &AllDexsAssetCtxsPayload, _: &TradePayload) {}
