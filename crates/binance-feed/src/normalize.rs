//! Convert decoded Binance websocket updates into the typed feed event model.
//!
//! Binance symbols look identical on spot and USD-M futures (`BTCUSDT`), so
//! callers must say which market a connection serves; each combined-stream
//! session is bound to exactly one market.

use binance_feed_ws::{BinanceUpdate, BookTickerEvent, DepthEvent, TradeEvent};
use binance_types::{
    BookLevel, BookUpdate, FeedEvent, FixedPoint, MarketKey, MarketKind, TradeRecord, TradeUpdate,
};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum NormalizeError {
    #[error("invalid {0}")]
    Invalid(&'static str),
}

/// Normalize one decoded update. Control traffic (subscription acks, errors,
/// unknown payloads) is not market data and maps to `None`; the ingestion
/// loop decides how to react to it.
pub fn normalize_update(
    update: &BinanceUpdate,
    kind: MarketKind,
) -> Result<Option<FeedEvent>, NormalizeError> {
    match update {
        BinanceUpdate::Trade(trade) => normalize_trade(trade, kind).map(Some),
        BinanceUpdate::BookTicker(ticker) => normalize_book_ticker(ticker, kind).map(Some),
        BinanceUpdate::Depth(depth) => normalize_depth(depth, kind).map(Some),
        BinanceUpdate::SubscriptionAck { .. }
        | BinanceUpdate::Error { .. }
        | BinanceUpdate::Unknown { .. } => Ok(None),
    }
}

pub fn normalize_trade(trade: &TradeEvent, kind: MarketKind) -> Result<FeedEvent, NormalizeError> {
    let exchange_ts_ms = trade.trade_time_ms.or(trade.event_time_ms);
    Ok(FeedEvent::Trades(TradeUpdate {
        market: market_key(kind, &trade.symbol),
        trades: vec![TradeRecord {
            trade_id: trade.trade_id.map(|id| id.to_string()),
            price: fp(trade.price)?,
            quantity: fp(trade.quantity)?,
            side: trade.side().map(str::to_owned),
            exchange_ts_ms,
        }],
        exchange_ts_ms,
        received_at_ms: trade.received_at_ms,
    }))
}

pub fn normalize_book_ticker(
    ticker: &BookTickerEvent,
    kind: MarketKind,
) -> Result<FeedEvent, NormalizeError> {
    Ok(FeedEvent::BookUpdate(BookUpdate {
        market: market_key(kind, &ticker.symbol),
        bids: vec![BookLevel {
            price: fp(ticker.bid_price)?,
            quantity: fp(ticker.bid_quantity)?,
        }],
        asks: vec![BookLevel {
            price: fp(ticker.ask_price)?,
            quantity: fp(ticker.ask_quantity)?,
        }],
        sequence: ticker.update_id,
        exchange_ts_ms: ticker.transaction_time_ms.or(ticker.event_time_ms),
        received_at_ms: ticker.received_at_ms,
    }))
}

pub fn normalize_depth(depth: &DepthEvent, kind: MarketKind) -> Result<FeedEvent, NormalizeError> {
    Ok(FeedEvent::BookUpdate(BookUpdate {
        market: market_key(kind, &depth.symbol),
        bids: levels(&depth.bids)?,
        asks: levels(&depth.asks)?,
        sequence: depth.update_id,
        exchange_ts_ms: depth.transaction_time_ms.or(depth.event_time_ms),
        received_at_ms: depth.received_at_ms,
    }))
}

fn levels(rows: &[(f64, f64)]) -> Result<Vec<BookLevel>, NormalizeError> {
    rows.iter()
        .map(|(price, quantity)| {
            Ok(BookLevel {
                price: fp(*price)?,
                quantity: fp(*quantity)?,
            })
        })
        .collect()
}

fn market_key(kind: MarketKind, symbol: &str) -> MarketKey {
    match kind {
        MarketKind::Future => MarketKey::future(symbol),
        MarketKind::Spot => MarketKey::spot(symbol),
    }
}

fn fp(value: f64) -> Result<FixedPoint, NormalizeError> {
    FixedPoint::parse(&value.to_string()).map_err(|_| NormalizeError::Invalid("number"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use binance_feed_ws::decode_combined_message;

    fn decoded(text: &str) -> BinanceUpdate {
        decode_combined_message(text, 1_700_000_000_500).unwrap()
    }

    #[test]
    fn futures_agg_trade_normalizes_to_typed_trades() {
        let update = decoded(
            r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1700000000100,"s":"BTCUSDT","a":42,"p":"65000.10","q":"0.250","T":1700000000090,"m":true}}"#,
        );
        let event = normalize_update(&update, MarketKind::Future)
            .unwrap()
            .unwrap();
        let FeedEvent::Trades(trades) = event else {
            panic!("expected trades, got {event:?}");
        };
        assert_eq!(trades.market, MarketKey::future("BTCUSDT"));
        assert_eq!(trades.trades.len(), 1);
        let trade = &trades.trades[0];
        assert_eq!(trade.trade_id.as_deref(), Some("42"));
        assert_eq!(trade.side.as_deref(), Some("sell"));
        assert_eq!(trade.exchange_ts_ms, Some(1_700_000_000_090));
        assert_eq!(trades.received_at_ms, 1_700_000_000_500);
    }

    #[test]
    fn spot_trade_normalizes_with_buy_side() {
        let update = decoded(
            r#"{"stream":"ethusdt@trade","data":{"e":"trade","E":1700000000200,"s":"ETHUSDT","t":7,"p":"3500.5","q":"1.5","T":1700000000190,"m":false}}"#,
        );
        let event = normalize_update(&update, MarketKind::Spot).unwrap().unwrap();
        let FeedEvent::Trades(trades) = event else {
            panic!("expected trades, got {event:?}");
        };
        assert_eq!(trades.market, MarketKey::spot("ETHUSDT"));
        assert_eq!(trades.trades[0].side.as_deref(), Some("buy"));
    }

    #[test]
    fn book_ticker_normalizes_to_single_level_book_update() {
        let update = decoded(
            r#"{"stream":"btcusdt@bookTicker","data":{"u":400900217,"s":"BTCUSDT","b":"64999.9","B":"3.1","a":"65000.1","A":"2.2"}}"#,
        );
        let event = normalize_update(&update, MarketKind::Spot).unwrap().unwrap();
        let FeedEvent::BookUpdate(book) = event else {
            panic!("expected book update, got {event:?}");
        };
        assert_eq!(book.market, MarketKey::spot("BTCUSDT"));
        assert_eq!(book.sequence, Some(400_900_217));
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.asks.len(), 1);
        assert_eq!(book.received_at_ms, 1_700_000_000_500);
    }

    #[test]
    fn depth5_normalizes_to_multi_level_book_update() {
        let update = decoded(
            r#"{"stream":"btcusdt@depth5@100ms","data":{"lastUpdateId":160,"bids":[["64999.9","3.1"],["64999.8","1.0"]],"asks":[["65000.1","2.2"],["65000.2","4.0"]]}}"#,
        );
        let event = normalize_update(&update, MarketKind::Spot).unwrap().unwrap();
        let FeedEvent::BookUpdate(book) = event else {
            panic!("expected book update, got {event:?}");
        };
        assert_eq!(book.market, MarketKey::spot("BTCUSDT"));
        assert_eq!(book.sequence, Some(160));
        assert_eq!(book.bids.len(), 2);
        assert_eq!(book.asks.len(), 2);
    }

    #[test]
    fn control_traffic_is_not_market_data() {
        for text in [
            r#"{"result":null,"id":1}"#,
            r#"{"code":2,"msg":"Invalid request"}"#,
            // Full `@depth` diff without levels stays unknown (we only subscribe depth5).
            r#"{"stream":"btcusdt@depth","data":{"e":"depthUpdate","s":"BTCUSDT"}}"#,
        ] {
            let update = decoded(text);
            assert_eq!(normalize_update(&update, MarketKind::Future).unwrap(), None);
        }
    }
}
