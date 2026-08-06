use binance_feed_ws::{
    combined_stream_url, decode_combined_message, encode_subscribe, encode_unsubscribe,
    stream_name, BinanceUpdate, BookTickerEvent, CombinedWsConfig, CombinedWsSession,
    DiscoveryError, DiscoveryFixtures, MetadataDiscovery, ReconnectConfig, TradeEvent, WsEndpoint,
};
use binance_types::{FeedChannel, MarketKey, MarketKind, SpotFilter, SubscriptionKey};
use futures_util::SinkExt;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::{net::TcpListener, sync::watch};
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[test]
fn stream_names_map_channels_per_market() {
    let futures_trades = SubscriptionKey::new(MarketKey::future("BTCUSDT"), FeedChannel::Trades);
    let spot_trades = SubscriptionKey::new(MarketKey::spot("BTCUSDT"), FeedChannel::Trades);
    let futures_ticker = SubscriptionKey::new(MarketKey::future("ETHUSDT"), FeedChannel::Ticker);
    let spot_ticker = SubscriptionKey::new(MarketKey::spot("ETHUSDT"), FeedChannel::Ticker);
    let depth = SubscriptionKey::new(MarketKey::future("BTCUSDT"), FeedChannel::Depth5);
    assert_eq!(stream_name(&futures_trades).unwrap(), "btcusdt@aggTrade");
    assert_eq!(stream_name(&spot_trades).unwrap(), "btcusdt@trade");
    assert_eq!(stream_name(&futures_ticker).unwrap(), "ethusdt@bookTicker");
    assert_eq!(stream_name(&spot_ticker).unwrap(), "ethusdt@bookTicker");
    assert_eq!(stream_name(&depth).unwrap(), "btcusdt@depth5@100ms");
    assert!(stream_name(&SubscriptionKey::new(
        MarketKey::new(MarketKind::Spot, " "),
        FeedChannel::Trades
    ))
    .is_err());
}

#[test]
fn combined_url_and_subscribe_payloads_are_typed() {
    let endpoint = WsEndpoint::new("wss://stream.binance.com:9443/stream").unwrap();
    let streams = vec!["btcusdt@trade".to_owned(), "btcusdt@bookTicker".to_owned()];
    assert_eq!(
        combined_stream_url(&endpoint, &streams).unwrap(),
        "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@bookTicker"
    );
    assert!(combined_stream_url(&endpoint, &[]).is_err());

    let subscribe: Value =
        serde_json::from_str(&encode_subscribe(&streams, 1).unwrap()).unwrap();
    assert_eq!(subscribe["method"], "SUBSCRIBE");
    assert_eq!(subscribe["params"][0], "btcusdt@trade");
    assert_eq!(subscribe["id"], 1);
    let unsubscribe: Value =
        serde_json::from_str(&encode_unsubscribe(&streams, 2).unwrap()).unwrap();
    assert_eq!(unsubscribe["method"], "UNSUBSCRIBE");
}

#[test]
fn decode_spot_trade_fixture() {
    let fixture = r#"{"stream":"bnbbtc@trade","data":{"e":"trade","E":1672515782136,"s":"BNBBTC","t":12345,"p":"0.001","q":"100","T":1672515782136,"m":true,"M":true}}"#;
    let update = decode_combined_message(fixture, 7).unwrap();
    let BinanceUpdate::Trade(TradeEvent {
        symbol,
        trade_id,
        price,
        quantity,
        buyer_is_maker,
        trade_time_ms,
        aggregate,
        received_at_ms,
        ..
    }) = update
    else {
        panic!("expected a trade update");
    };
    assert_eq!(symbol, "BNBBTC");
    assert_eq!(trade_id, Some(12345));
    assert_eq!(price, 0.001);
    assert_eq!(quantity, 100.0);
    assert_eq!(buyer_is_maker, Some(true));
    assert_eq!(trade_time_ms, Some(1_672_515_782_136));
    assert!(!aggregate);
    assert_eq!(received_at_ms, 7);
}

#[test]
fn decode_futures_agg_trade_fixture() {
    let fixture = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":123456789,"s":"BTCUSDT","a":5933014,"p":"0.001","q":"100","f":100,"l":105,"T":123456785,"m":false}}"#;
    let update = decode_combined_message(fixture, 9).unwrap();
    let BinanceUpdate::Trade(trade) = update else {
        panic!("expected a trade update");
    };
    assert_eq!(trade.symbol, "BTCUSDT");
    assert_eq!(trade.trade_id, Some(5_933_014));
    assert!(trade.aggregate);
    assert_eq!(trade.side(), Some("buy"));
}

#[test]
fn decode_book_ticker_fixtures_for_both_markets() {
    // Spot bookTicker payloads carry no event-type field.
    let spot = r#"{"stream":"bnbusdt@bookTicker","data":{"u":400900217,"s":"BNBUSDT","b":"25.35190000","B":"31.21000000","a":"25.36520000","A":"40.66000000"}}"#;
    let update = decode_combined_message(spot, 3).unwrap();
    let BinanceUpdate::BookTicker(BookTickerEvent {
        symbol,
        update_id,
        bid_price,
        bid_quantity,
        ask_price,
        ask_quantity,
        event_time_ms,
        ..
    }) = update
    else {
        panic!("expected a bookTicker update");
    };
    assert_eq!(symbol, "BNBUSDT");
    assert_eq!(update_id, Some(400_900_217));
    assert_eq!(bid_price, 25.3519);
    assert_eq!(bid_quantity, 31.21);
    assert_eq!(ask_price, 25.3652);
    assert_eq!(ask_quantity, 40.66);
    assert_eq!(event_time_ms, None);

    let futures = r#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":400900217,"E":1568014460893,"T":1568014460891,"s":"BTCUSDT","b":"25.35190000","B":"31.21000000","a":"25.36520000","A":"40.66000000"}}"#;
    let BinanceUpdate::BookTicker(ticker) = decode_combined_message(futures, 4).unwrap() else {
        panic!("expected a bookTicker update");
    };
    assert_eq!(ticker.symbol, "BTCUSDT");
    assert_eq!(ticker.event_time_ms, Some(1_568_014_460_893));
    assert_eq!(ticker.transaction_time_ms, Some(1_568_014_460_891));
}

#[test]
fn decode_depth5_partial_book_fixtures() {
    use binance_feed_ws::DepthEvent;
    let spot = r#"{"stream":"btcusdt@depth5@100ms","data":{"lastUpdateId":160,"bids":[["64999.9","3.1"]],"asks":[["65000.1","2.2"]]}}"#;
    let BinanceUpdate::Depth(DepthEvent {
        symbol,
        bids,
        asks,
        update_id,
        ..
    }) = decode_combined_message(spot, 5).unwrap()
    else {
        panic!("expected depth5 update");
    };
    assert_eq!(symbol, "BTCUSDT");
    assert_eq!(update_id, Some(160));
    assert_eq!(bids, vec![(64_999.9, 3.1)]);
    assert_eq!(asks, vec![(65_000.1, 2.2)]);

    let futures = r#"{"stream":"ethusdt@depth5@100ms","data":{"e":"depthUpdate","E":1700000000400,"T":1700000000390,"s":"ETHUSDT","U":1,"u":2,"b":[["3500.0","1.5"]],"a":[["3500.5","0.8"]]}}"#;
    let BinanceUpdate::Depth(depth) = decode_combined_message(futures, 6).unwrap() else {
        panic!("expected futures depth5");
    };
    assert_eq!(depth.symbol, "ETHUSDT");
    assert_eq!(depth.update_id, Some(2));
    assert_eq!(depth.first_update_id, Some(1));
    assert_eq!(depth.bids.len(), 1);
    assert_eq!(depth.asks.len(), 1);
}

#[test]
fn decode_control_and_unknown_messages() {
    assert_eq!(
        decode_combined_message(r#"{"result":null,"id":1}"#, 0).unwrap(),
        BinanceUpdate::SubscriptionAck { id: Some(1) }
    );
    assert!(matches!(
        decode_combined_message(r#"{"code":2,"msg":"Invalid request"}"#, 0).unwrap(),
        BinanceUpdate::Error { code: Some(2), message } if message == "Invalid request"
    ));
    assert!(matches!(
        decode_combined_message(
            r#"{"stream":"btcusdt@kline_1m","data":{"e":"kline","s":"BTCUSDT"}}"#,
            0
        )
        .unwrap(),
        BinanceUpdate::Unknown { stream: Some(stream), .. } if stream == "btcusdt@kline_1m"
    ));
}

#[test]
fn malformed_messages_fail_closed() {
    assert!(decode_combined_message("not-json", 0).is_err());
    assert!(decode_combined_message("[1,2,3]", 0).is_err());
    assert!(decode_combined_message(
        r#"{"stream":"btcusdt@trade","data":{"e":"trade","s":"BTCUSDT","p":"bad","q":"1"}}"#,
        0
    )
    .is_err());
    assert!(decode_combined_message(
        r#"{"stream":"btcusdt@trade","data":{"e":"trade","p":"1","q":"1"}}"#,
        0
    )
    .is_err());
    assert!(decode_combined_message(
        r#"{"data":{"u":1,"s":"BTCUSDT","b":"1","B":"2","a":"bad","A":"4"},"stream":"x"}"#,
        0
    )
    .is_err());
}

fn futures_exchange_info() -> Value {
    json!({
        "symbols": [
            {"symbol": "BTCUSDT", "contractType": "PERPETUAL", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT"},
            {"symbol": "ETHUSDT", "contractType": "PERPETUAL", "status": "TRADING", "baseAsset": "ETH", "quoteAsset": "USDT"},
            {"symbol": "BTCUSDT_240628", "contractType": "CURRENT_QUARTER", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT"},
            {"symbol": "XEMUSDT", "contractType": "PERPETUAL", "status": "SETTLING", "baseAsset": "XEM", "quoteAsset": "USDT"},
        ]
    })
}

fn spot_exchange_info() -> Value {
    json!({
        "symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT", "isSpotTradingAllowed": true},
            {"symbol": "SOLUSDT", "status": "TRADING", "baseAsset": "SOL", "quoteAsset": "USDT", "isSpotTradingAllowed": true},
            {"symbol": "BTCTRY", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "TRY", "isSpotTradingAllowed": true},
            {"symbol": "OLDBUSD", "status": "BREAK", "baseAsset": "OLD", "quoteAsset": "USDT", "isSpotTradingAllowed": true},
        ]
    })
}

#[tokio::test]
async fn discovery_selects_perpetuals_first_then_spot_fill_under_one_cap() {
    let fixtures = DiscoveryFixtures::new(futures_exchange_info()).with_spot(spot_exchange_info());
    let discovery = MetadataDiscovery::from_fixtures(fixtures)
        .with_spot_filter(SpotFilter::new(50))
        .with_max_symbols(3);
    let snapshot = discovery.discover().await.unwrap();
    let mut symbols = snapshot
        .registry
        .symbols()
        .iter()
        .map(|s| (s.key.kind, s.key.symbol.clone()))
        .collect::<Vec<_>>();
    symbols.sort();
    assert_eq!(
        symbols,
        vec![
            (MarketKind::Future, "BTCUSDT".to_owned()),
            (MarketKind::Future, "ETHUSDT".to_owned()),
            (MarketKind::Spot, "BTCUSDT".to_owned()),
        ]
    );
    // The same fixtures always produce the same registry snapshot.
    let again = MetadataDiscovery::from_fixtures(
        DiscoveryFixtures::new(futures_exchange_info()).with_spot(spot_exchange_info()),
    )
    .with_spot_filter(SpotFilter::new(50))
    .with_max_symbols(3)
    .discover()
    .await
    .unwrap();
    assert_eq!(snapshot.registry.snapshot(), again.registry.snapshot());
}

#[tokio::test]
async fn discovery_without_spot_filter_is_futures_only() {
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(futures_exchange_info()));
    let snapshot = discovery.discover().await.unwrap();
    assert_eq!(snapshot.registry.len(), 2);
    assert!(snapshot.registry.symbols().iter().all(|s| s.key.is_future()));
}

#[tokio::test]
async fn malformed_exchange_info_fixture_is_rejected() {
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(json!({
        "symbols": [{"status": "TRADING"}],
    })));
    let error = discovery.discover().await.unwrap_err();
    assert!(matches!(error, DiscoveryError::Malformed(message) if message.contains("symbols[0]")));

    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(json!("nope")));
    assert!(matches!(
        discovery.discover().await.unwrap_err(),
        DiscoveryError::Malformed(_)
    ));
}

#[tokio::test]
async fn missing_spot_fixture_fails_closed_when_spot_is_enabled() {
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(futures_exchange_info()))
        .with_spot_filter(SpotFilter::new(10));
    assert!(matches!(
        discovery.discover().await.unwrap_err(),
        DiscoveryError::MissingFixture(_)
    ));
}

#[test]
fn public_config_defaults_are_explicit() {
    assert_eq!(
        CombinedWsConfig::spot().endpoint.as_str(),
        "wss://stream.binance.com:9443/stream"
    );
    assert_eq!(
        CombinedWsConfig::futures().endpoint.as_str(),
        "wss://fstream.binance.com/stream"
    );
    assert!(CombinedWsConfig::spot().validate().is_ok());
    assert!(CombinedWsConfig::new("wss://example.com/stream")
        .unwrap()
        .validate()
        .is_err());
}

#[tokio::test]
async fn combined_run_reconnects_after_read_reset_with_streams_in_url() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        let mut first = accept_async(first).await.unwrap();
        first.get_mut().set_zero_linger().unwrap();
        drop(first);

        let (second, _) = listener.accept().await.unwrap();
        let second = tokio_tungstenite::accept_hdr_async(
            second,
            |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
             response: tokio_tungstenite::tungstenite::handshake::server::Response| {
                assert_eq!(
                    request.uri().query(),
                    Some("streams=btcusdt@aggTrade/btcusdt@bookTicker")
                );
                Ok(response)
            },
        )
        .await
        .unwrap();
        let mut second = second;
        second
            .send(Message::Text(
                r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT","a":1,"p":"100","q":"1","T":42,"m":false}}"#.into(),
            ))
            .await
            .unwrap();
    });

    let config = CombinedWsConfig::new(format!("ws://fstream.binance.com@{address}/stream"))
        .unwrap()
        .with_reconnect(ReconnectConfig {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        })
        .unwrap();
    let mut session = CombinedWsSession::new(config).unwrap();
    session
        .set_desired([
            &SubscriptionKey::new(MarketKey::future("BTCUSDT"), FeedChannel::Trades),
            &SubscriptionKey::new(MarketKey::future("BTCUSDT"), FeedChannel::Ticker),
        ])
        .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let updates = Arc::new(AtomicUsize::new(0));
    let callback_updates = updates.clone();
    let result = session
        .run(shutdown_rx, move |update| {
            let shutdown_tx = shutdown_tx.clone();
            let updates = callback_updates.clone();
            async move {
                if matches!(update, BinanceUpdate::Trade(_)) {
                    updates.fetch_add(1, Ordering::SeqCst);
                    let _ = shutdown_tx.send(true);
                }
            }
        })
        .await;

    assert!(result.is_ok());
    assert_eq!(updates.load(Ordering::SeqCst), 1);
    server.await.unwrap();
}

#[tokio::test]
async fn reconnect_attempts_are_bounded() {
    // An endpoint that never accepts exhausts the bounded reconnect budget.
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let config = CombinedWsConfig::new(format!("ws://stream.binance.com@{address}/stream"))
        .unwrap()
        .with_reconnect(ReconnectConfig {
            max_attempts: 2,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        })
        .unwrap();
    let mut session = CombinedWsSession::new(config).unwrap();
    session.set_streams(["btcusdt@trade"]);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let result = session.run(shutdown_rx, |_update| async {}).await;
    assert!(matches!(
        result,
        Err(binance_feed_ws::SessionError::ReconnectExhausted(2))
    ));
}
