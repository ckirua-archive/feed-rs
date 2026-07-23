//! Deribit book/trades/ticker → FeedEvent normalization and MessagePack TCP framing.

use deribit_feed::{encode_named, normalize_frame, read_named, write_named, Normalized};
use deribit_feed_ws::decode_frame;
use deribit_types::{
    FeedEvent, MarketKey, MetadataSymbol, QuoteCurrency, SymbolRegistry, TradeSide,
};
use tokio::io::DuplexStream;

fn registry() -> SymbolRegistry {
    SymbolRegistry::complete_universe([
        MetadataSymbol::future("BTC-PERPETUAL", QuoteCurrency::Usd, 210838, 0, 1),
        MetadataSymbol::future("BTC_USDC-PERPETUAL", QuoteCurrency::Usdc, 211704, 4, 1),
        MetadataSymbol::spot("BTC_USDC", QuoteCurrency::Usdc, 1001, 4, 2),
    ])
    .expect("registry")
}

#[test]
fn normalizes_deribit_book_trades_and_ticker() {
    let registry = registry();

    let book = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL.none.10.100ms","data":{"timestamp":1700000001,"change_id":42,"bids":[[65000.5,10.0]],"asks":[[65001.0,4.0]]}}}"#,
    )
    .unwrap();
    let events = normalize_frame(book, &registry, 1700000100).unwrap();
    let Some(Normalized::Event(FeedEvent::L2BookSnapshot(snapshot))) = events.first() else {
        panic!("expected book snapshot, got {events:?}");
    };
    assert_eq!(snapshot.market, MarketKey::btc_perpetual());
    assert_eq!(snapshot.sequence, Some(42));
    assert_eq!(snapshot.bids[0].price.to_string(), "65000.5");
    assert_eq!(snapshot.asks[0].size.to_string(), "4.0");

    let trades = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC_USDC-PERPETUAL.100ms","data":[{"instrument_name":"BTC_USDC-PERPETUAL","price":65010.0,"amount":0.01,"direction":"buy","timestamp":1700000002,"trade_id":"t1"}]}}"#,
    )
    .unwrap();
    let events = normalize_frame(trades, &registry, 1700000101).unwrap();
    let Some(Normalized::Event(FeedEvent::Trades(batch))) = events.first() else {
        panic!("expected trades, got {events:?}");
    };
    assert_eq!(batch.market, MarketKey::btc_usdc_perpetual());
    assert_eq!(batch.trades[0].side, TradeSide::Buy);
    assert_eq!(batch.trades[0].trade_id.as_deref(), Some("t1"));

    let ticker = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"ticker.BTC-PERPETUAL.100ms","data":{"mark_price":65000.0,"index_price":64990.0,"funding_8h":0.0001,"timestamp":1700000003}}}"#,
    )
    .unwrap();
    let events = normalize_frame(ticker, &registry, 1700000102).unwrap();
    let Some(Normalized::Event(FeedEvent::AssetCtx(ctx))) = events.first() else {
        panic!("expected ticker asset ctx, got {events:?}");
    };
    assert_eq!(ctx.market, MarketKey::btc_perpetual());
    assert!(ctx.context.mark_price.is_some());

    let vol = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"deribit_volatility_index.btc_usd","data":{"volatility":48.25,"timestamp":1700000004,"index_name":"btc_usd"}}}"#,
    )
    .unwrap();
    let events = normalize_frame(vol, &registry, 1700000103).unwrap();
    let Some(Normalized::Event(FeedEvent::VolatilityIndex(update))) = events.first() else {
        panic!("expected volatility index, got {events:?}");
    };
    assert_eq!(update.index_name, "btc_usd");
    assert_eq!(update.volatility.to_string(), "48.25");

    let perp = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"perpetual.BTC-PERPETUAL.100ms","data":{"interest":0.0001,"index_price":65000.0,"timestamp":1700000005}}}"#,
    )
    .unwrap();
    let events = normalize_frame(perp, &registry, 1700000104).unwrap();
    let Some(Normalized::Event(FeedEvent::Perpetual(update))) = events.first() else {
        panic!("expected perpetual, got {events:?}");
    };
    assert_eq!(update.market, MarketKey::btc_perpetual());
    assert_eq!(update.interest.to_string(), "0.0001");

    let state = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"instrument.state.option.BTC","data":{"timestamp":1700000006,"state":"open","instrument_name":"BTC-25SEP26-60000-C"}}}"#,
    )
    .unwrap();
    let events = normalize_frame(state, &registry, 1700000105).unwrap();
    let Some(Normalized::Event(FeedEvent::InstrumentState(update))) = events.first() else {
        panic!("expected instrument state, got {events:?}");
    };
    assert_eq!(update.kind, "option");
    assert_eq!(update.instrument_name, "BTC-25SEP26-60000-C");
    assert_eq!(update.state, "open");
}

#[test]
fn messagepack_round_trips_normalized_book_event() {
    let registry = registry();
    let book = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL.none.10.100ms","data":{"timestamp":1,"change_id":7,"bids":[[1.0,2.0]],"asks":[[3.0,4.0]]}}}"#,
    )
    .unwrap();
    let event = normalize_frame(book, &registry, 99)
        .unwrap()
        .into_iter()
        .find_map(|item| item.event().cloned())
        .expect("event");
    let encoded = encode_named(&event).expect("encode");
    let decoded: FeedEvent = rmp_serde::from_slice(&encoded[4..]).expect("decode payload");
    assert_eq!(decoded, event);
}

#[tokio::test]
async fn tcp_framed_messagepack_delivers_feed_event() {
    let registry = registry();
    let book = decode_frame(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC_USDC-PERPETUAL.none.10.100ms","data":{"timestamp":1,"change_id":8,"bids":[[10.5,1.0]],"asks":[[11.0,2.0]]}}}"#,
    )
    .unwrap();
    let event = normalize_frame(book, &registry, 100)
        .unwrap()
        .into_iter()
        .find_map(|item| item.event().cloned())
        .expect("event");

    let (mut client, mut server): (DuplexStream, DuplexStream) = tokio::io::duplex(4096);
    write_named(&mut server, &event).await.expect("write");
    let decoded: FeedEvent = read_named(&mut client).await.expect("read").expect("frame");
    assert_eq!(decoded.market(), Some(&MarketKey::btc_usdc_perpetual()));
}
