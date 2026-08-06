use bybit_feed_ws::{
    OrderbookTopicUpdate, PublicUpdate, TickerTopicUpdate, TradeTopicUpdate,
};
use bybit_types::{
    BookLevel, BookUpdate, FeedEvent, FixedPoint, MarketKey, MarketKind, TradeRecord, TradeUpdate,
};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum NormalizeError {
    #[error("invalid {0}")]
    Invalid(&'static str),
}

/// Convert one decoded public websocket update into the typed event model.
///
/// Control traffic (acks, pongs, unrecognized topics) is not an event. The
/// market kind comes from the connection (spot and linear are separate
/// streams), because Bybit topics do not carry the category.
pub fn normalize_public_update(
    update: &PublicUpdate,
    kind: MarketKind,
) -> Result<Option<FeedEvent>, NormalizeError> {
    match update {
        PublicUpdate::Trades(trades) => normalize_trades(trades, kind).map(Some),
        PublicUpdate::Ticker(ticker) => Ok(normalize_ticker(ticker)),
        PublicUpdate::Orderbook(book) => normalize_orderbook(book, kind).map(Some),
        PublicUpdate::Subscription(_) | PublicUpdate::Pong | PublicUpdate::Unknown { .. } => {
            Ok(None)
        }
    }
}

pub fn normalize_trades(
    update: &TradeTopicUpdate,
    kind: MarketKind,
) -> Result<FeedEvent, NormalizeError> {
    let trades = update
        .trades
        .iter()
        .map(|trade| {
            Ok(TradeRecord {
                trade_id: trade.trade_id.clone(),
                price: fp(trade.price)?,
                quantity: fp(trade.quantity)?,
                side: trade.side.clone(),
                exchange_ts_ms: trade.timestamp_ms,
            })
        })
        .collect::<Result<Vec<_>, NormalizeError>>()?;
    Ok(FeedEvent::Trades(TradeUpdate {
        market: MarketKey::new(kind, update.symbol.clone()),
        trades,
        exchange_ts_ms: update.exchange_ts_ms,
        received_at_ms: update.received_at_ms,
    }))
}

/// Tickers become a top-of-book snapshot. Bybit spot tickers omit bid/ask, so
/// those fall back to a zero-quantity last-price `Trade` marker (matching the
/// sibling venues' derived-price convention); tickers with neither bid/ask
/// nor a last price carry no market data and are dropped.
pub fn normalize_ticker(update: &TickerTopicUpdate) -> Option<FeedEvent> {
    let timestamp_ms = update.exchange_ts_ms.unwrap_or(update.received_at_ms);
    if update.bid.is_some() || update.ask.is_some() {
        return Some(FeedEvent::Book {
            symbol: update.symbol.clone(),
            bids: update
                .bid
                .map(|price| vec![(price, update.bid_size.unwrap_or(0.0))])
                .unwrap_or_default(),
            asks: update
                .ask
                .map(|price| vec![(price, update.ask_size.unwrap_or(0.0))])
                .unwrap_or_default(),
            timestamp_ms,
        });
    }
    update.last.map(|last| FeedEvent::Trade {
        symbol: update.symbol.clone(),
        price: last,
        quantity: 0.0,
        timestamp_ms,
    })
}

pub fn normalize_orderbook(
    update: &OrderbookTopicUpdate,
    kind: MarketKind,
) -> Result<FeedEvent, NormalizeError> {
    Ok(FeedEvent::BookUpdate(BookUpdate {
        market: MarketKey::new(kind, update.symbol.clone()),
        bids: levels(&update.bids)?,
        asks: levels(&update.asks)?,
        sequence: update.sequence.or(update.update_id),
        exchange_ts_ms: update.exchange_ts_ms,
        received_at_ms: update.received_at_ms,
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

fn fp(value: f64) -> Result<FixedPoint, NormalizeError> {
    FixedPoint::parse(&value.to_string()).map_err(|_| NormalizeError::Invalid("number"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bybit_feed_ws::decode_public_message;

    const TRADES_FIXTURE: &str = r#"{
        "topic": "publicTrade.BTCUSDT",
        "type": "snapshot",
        "ts": 1700000000123,
        "data": [
            {"i": "t-1", "p": "43999.5", "v": "0.005", "S": "Buy", "T": 1700000000100},
            {"i": "t-2", "p": "44000.0", "v": "0.010", "S": "Sell", "T": 1700000000105}
        ]
    }"#;

    const LINEAR_TICKER_FIXTURE: &str = r#"{
        "topic": "tickers.BTCUSDT",
        "type": "snapshot",
        "ts": 1700000000200,
        "data": {
            "symbol": "BTCUSDT",
            "lastPrice": "44001.0",
            "bid1Price": "44000.5",
            "bid1Size": "12.5",
            "ask1Price": "44001.5",
            "ask1Size": "3.25"
        }
    }"#;

    const SPOT_TICKER_FIXTURE: &str = r#"{
        "topic": "tickers.BTCUSDT",
        "ts": 1700000000300,
        "data": {"symbol": "BTCUSDT", "lastPrice": "44002.0", "volume24h": "1234.5"}
    }"#;

    const ORDERBOOK1_FIXTURE: &str = r#"{
        "topic": "orderbook.1.BTCUSDT",
        "type": "snapshot",
        "ts": 1700000000400,
        "data": {
            "s": "BTCUSDT",
            "b": [["44000.5", "12.5"]],
            "a": [["44001.5", "3.25"]],
            "u": 18521288,
            "seq": 7961638724
        }
    }"#;

    #[test]
    fn linear_trades_normalize_to_typed_trade_update() {
        let update = decode_public_message(TRADES_FIXTURE, 1_700_000_000_130).unwrap();
        let event = normalize_public_update(&update, MarketKind::Linear)
            .unwrap()
            .unwrap();
        let FeedEvent::Trades(trades) = event else {
            panic!("expected Trades, got {event:?}")
        };
        assert_eq!(trades.market, MarketKey::linear("BTCUSDT"));
        assert_eq!(trades.received_at_ms, 1_700_000_000_130);
        assert_eq!(trades.exchange_ts_ms, Some(1_700_000_000_100));
        assert_eq!(trades.trades.len(), 2);
        assert_eq!(trades.trades[0].trade_id.as_deref(), Some("t-1"));
        assert_eq!(trades.trades[0].price.to_string(), "43999.5");
        assert_eq!(trades.trades[1].side.as_deref(), Some("Sell"));
    }

    #[test]
    fn linear_ticker_normalizes_to_top_of_book() {
        let update = decode_public_message(LINEAR_TICKER_FIXTURE, 1_700_000_000_230).unwrap();
        let event = normalize_public_update(&update, MarketKind::Linear)
            .unwrap()
            .unwrap();
        let FeedEvent::Book {
            symbol,
            bids,
            asks,
            timestamp_ms,
        } = event
        else {
            panic!("expected Book")
        };
        assert_eq!(symbol, "BTCUSDT");
        assert_eq!(bids, vec![(44_000.5, 12.5)]);
        assert_eq!(asks, vec![(44_001.5, 3.25)]);
        assert_eq!(timestamp_ms, 1_700_000_000_200);
    }

    #[test]
    fn spot_ticker_without_bid_ask_falls_back_to_last_price_marker() {
        let update = decode_public_message(SPOT_TICKER_FIXTURE, 1_700_000_000_330).unwrap();
        let event = normalize_public_update(&update, MarketKind::Spot)
            .unwrap()
            .unwrap();
        assert_eq!(
            event,
            FeedEvent::Trade {
                symbol: "BTCUSDT".to_owned(),
                price: 44_002.0,
                quantity: 0.0,
                timestamp_ms: 1_700_000_000_300,
            }
        );
    }

    #[test]
    fn orderbook1_normalizes_to_typed_book_update() {
        let update = decode_public_message(ORDERBOOK1_FIXTURE, 1_700_000_000_430).unwrap();
        let event = normalize_public_update(&update, MarketKind::Linear)
            .unwrap()
            .unwrap();
        let FeedEvent::BookUpdate(book) = event else {
            panic!("expected BookUpdate, got {event:?}")
        };
        assert_eq!(book.market, MarketKey::linear("BTCUSDT"));
        assert_eq!(book.sequence, Some(7_961_638_724));
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.asks.len(), 1);
        assert_eq!(book.received_at_ms, 1_700_000_000_430);
    }

    #[test]
    fn control_traffic_is_not_an_event() {
        for text in [
            r#"{"op":"subscribe","success":true,"req_id":"req-0","conn_id":"c"}"#,
            r#"{"op":"pong"}"#,
            r#"{"topic":"orderbook.50.BTCUSDT","data":{}}"#,
        ] {
            let update = decode_public_message(text, 1).unwrap();
            assert_eq!(
                normalize_public_update(&update, MarketKind::Linear).unwrap(),
                None
            );
        }
    }
}
