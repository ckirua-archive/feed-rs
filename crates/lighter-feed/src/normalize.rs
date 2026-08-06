//! Convert decoded Lighter websocket updates into the normalized event model.
//! Market indices are resolved against the discovery registry; updates for
//! unknown indices are reported so the caller can count them.

use lighter_feed_ws::{LighterUpdate, TickerUpdate, TradesUpdate};
use lighter_types::{
    BookLevel, BookUpdate, FeedEvent, FixedPoint, MarketKey, SymbolRegistry, TradeRecord, TradeUpdate,
};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum NormalizeError {
    #[error("unknown market index {0}")] UnknownMarket(u16),
    #[error("invalid decimal {value:?} in {field}")] InvalidDecimal { field: &'static str, value: String },
}

/// Control traffic (acknowledgements, unknown channels) normalizes to `None`.
/// Server-reported errors are surfaced by the ingestion loop, not here.
pub fn normalize_update(
    update: &LighterUpdate,
    registry: &SymbolRegistry,
) -> Result<Option<FeedEvent>, NormalizeError> {
    match update {
        LighterUpdate::Trades(trades) => normalize_trades(trades, registry).map(Some),
        LighterUpdate::Ticker(ticker) => normalize_ticker(ticker, registry).map(Some),
        LighterUpdate::Subscribed { .. } | LighterUpdate::Error { .. } | LighterUpdate::Unknown { .. } => Ok(None),
    }
}

pub fn normalize_trades(update: &TradesUpdate, registry: &SymbolRegistry) -> Result<FeedEvent, NormalizeError> {
    let market = market_key(update.market_id, registry)?;
    let trades = update
        .trades
        .iter()
        .map(|trade| {
            Ok(TradeRecord {
                trade_id: trade.trade_id.clone(),
                price: fixed("price", &trade.price)?,
                quantity: fixed("size", &trade.size)?,
                side: trade.is_maker_ask.map(taker_side),
                exchange_ts_ms: trade.timestamp_ms,
            })
        })
        .collect::<Result<Vec<_>, NormalizeError>>()?;
    Ok(FeedEvent::Trades(TradeUpdate {
        market,
        exchange_ts_ms: trades.iter().find_map(|trade| trade.exchange_ts_ms),
        trades,
        received_at_ms: update.received_at_ms,
    }))
}

pub fn normalize_ticker(update: &TickerUpdate, registry: &SymbolRegistry) -> Result<FeedEvent, NormalizeError> {
    let market = market_key(update.market_id, registry)?;
    let bids = level("bid", update.bid.as_ref())?;
    let asks = level("ask", update.ask.as_ref())?;
    Ok(FeedEvent::BookUpdate(BookUpdate {
        market,
        bids,
        asks,
        sequence: update.nonce,
        exchange_ts_ms: update.timestamp_ms,
        received_at_ms: update.received_at_ms,
    }))
}

/// `is_maker_ask == true` means the resting order was an ask, so the taker bought.
fn taker_side(is_maker_ask: bool) -> String {
    if is_maker_ask { "buy".to_owned() } else { "sell".to_owned() }
}

fn market_key(market_id: u16, registry: &SymbolRegistry) -> Result<MarketKey, NormalizeError> {
    registry
        .lookup_market_id(market_id)
        .map(|symbol| symbol.key.clone())
        .ok_or(NormalizeError::UnknownMarket(market_id))
}

fn level(field: &'static str, level: Option<&lighter_feed_ws::BboLevel>) -> Result<Vec<BookLevel>, NormalizeError> {
    let Some(level) = level else { return Ok(Vec::new()) };
    Ok(vec![BookLevel { price: fixed(field, &level.price)?, quantity: fixed(field, &level.size)? }])
}

fn fixed(field: &'static str, value: &str) -> Result<FixedPoint, NormalizeError> {
    FixedPoint::parse(value).map_err(|_| NormalizeError::InvalidDecimal { field, value: value.to_owned() })
}
