//! Deterministic offline tests against documented Lighter websocket payloads
//! (https://apidocs.lighter.xyz/docs/websocket-reference). No live network.

use lighter_feed_ws::{
    decode_message, encode_subscribe, encode_unsubscribe, parse_channel, LighterUpdate,
    LighterWsConfig, LighterWsSession, ReconnectConfig, WsEndpoint,
};
use lighter_types::{FeedChannel, SubscriptionKey};
use std::time::Duration;

/// Example response from the documented `trade` channel.
const TRADE_UPDATE_FIXTURE: &str = r#"{
   "channel":"trade:0",
   "liquidation_trades":[],
   "nonce":8630448841,
   "trades":[
      {
         "trade_id":16164557907,
         "trade_id_str":"16164557907",
         "tx_hash":"019f2b9c9cc609196316a569541e135a739728e0837fcfb05c913534e305e503c01d5dcfeabeaf81",
         "type":"trade",
         "market_id":0,
         "size":"0.1336",
         "price":"2181.83",
         "usd_amount":"291.492488",
         "ask_id":281476612587355,
         "bid_id":562948334068259,
         "ask_account_id":57890,
         "bid_account_id":317068,
         "is_maker_ask":false,
         "block_height":198321831,
         "timestamp":1773854156654,
         "transaction_time":1773854156686065
      }
   ],
   "type":"update/trade"
}"#;

/// Example response from the documented `ticker` (BBO) channel.
const TICKER_UPDATE_FIXTURE: &str = r#"{
   "channel":"ticker:0",
   "last_updated_at":1774883844921166,
   "nonce":9182249734,
   "ticker":{
      "s":"ETH",
      "a":{ "price":"2064.48", "size":"0.4950" },
      "b":{ "price":"2064.30", "size":"1.0392" },
      "last_updated_at":1774883844921166
   },
   "timestamp":1774883844933,
   "type":"update/ticker"
}"#;

#[test]
fn subscribe_requests_match_documented_shape() {
    let trades = SubscriptionKey::new(0, FeedChannel::Trades);
    let ticker = SubscriptionKey::new(7, FeedChannel::Ticker);
    assert_eq!(
        encode_subscribe(&trades).unwrap(),
        r#"{"type":"subscribe","channel":"trade/0"}"#
    );
    assert_eq!(
        encode_subscribe(&ticker).unwrap(),
        r#"{"type":"subscribe","channel":"ticker/7"}"#
    );
    assert_eq!(
        encode_unsubscribe(&trades).unwrap(),
        r#"{"type":"unsubscribe","channel":"trade/0"}"#
    );
}

#[test]
fn trade_update_fixture_decodes_losslessly() {
    let update = decode_message(TRADE_UPDATE_FIXTURE, 1_773_854_157_000).unwrap();
    let LighterUpdate::Trades(trades) = update else { panic!("expected trades update") };
    assert_eq!(trades.market_id, 0);
    assert_eq!(trades.nonce, Some(8_630_448_841));
    assert_eq!(trades.received_at_ms, 1_773_854_157_000);
    assert_eq!(trades.trades.len(), 1);
    let trade = &trades.trades[0];
    assert_eq!(trade.trade_id.as_deref(), Some("16164557907"));
    assert_eq!(trade.price, "2181.83");
    assert_eq!(trade.size, "0.1336");
    assert_eq!(trade.is_maker_ask, Some(false));
    assert_eq!(trade.trade_type.as_deref(), Some("trade"));
    assert_eq!(trade.timestamp_ms, Some(1_773_854_156_654));
}

#[test]
fn ticker_update_fixture_decodes_bbo() {
    let update = decode_message(TICKER_UPDATE_FIXTURE, 1_774_883_845_000).unwrap();
    let LighterUpdate::Ticker(ticker) = update else { panic!("expected ticker update") };
    assert_eq!(ticker.market_id, 0);
    assert_eq!(ticker.symbol.as_deref(), Some("ETH"));
    assert_eq!(ticker.nonce, Some(9_182_249_734));
    assert_eq!(ticker.timestamp_ms, Some(1_774_883_844_933));
    let bid = ticker.bid.expect("bid level");
    let ask = ticker.ask.expect("ask level");
    assert_eq!(bid.price, "2064.30");
    assert_eq!(bid.size, "1.0392");
    assert_eq!(ask.price, "2064.48");
    assert_eq!(ask.size, "0.4950");
}

#[test]
fn subscription_acknowledgements_and_channel_names_parse() {
    let ack = decode_message(r#"{"type":"subscribed/trade","channel":"trade:0"}"#, 1).unwrap();
    assert_eq!(
        ack,
        LighterUpdate::Subscribed {
            key: Some(SubscriptionKey::new(0, FeedChannel::Trades)),
            channel: "trade:0".to_owned(),
        }
    );
    assert_eq!(
        parse_channel("ticker:12"),
        Some(SubscriptionKey::new(12, FeedChannel::Ticker))
    );
    assert_eq!(
        parse_channel("ticker/12"),
        Some(SubscriptionKey::new(12, FeedChannel::Ticker))
    );
    assert_eq!(parse_channel("order_book:0"), None);
    assert_eq!(parse_channel("trade:notanumber"), None);
}

#[test]
fn unknown_and_error_messages_are_contained() {
    let unknown = decode_message(
        r#"{"type":"update/market_stats","channel":"market_stats:0","market_stats":{}}"#,
        1,
    )
    .unwrap();
    assert!(matches!(unknown, LighterUpdate::Unknown { message_type: Some(t), .. } if t == "update/market_stats"));

    let error = decode_message(r#"{"type":"error","message":"bad channel"}"#, 1).unwrap();
    assert_eq!(error, LighterUpdate::Error { message: "bad channel".to_owned() });

    assert!(decode_message("not json", 1).is_err());
    assert!(decode_message("[1,2,3]", 1).is_err());
}

#[test]
fn malformed_updates_are_rejected() {
    // Trade row without a price.
    let malformed = r#"{"type":"update/trade","channel":"trade:0","trades":[{"size":"1.0"}]}"#;
    assert!(decode_message(malformed, 1).is_err());
    // Ticker without a ticker object.
    let malformed = r#"{"type":"update/ticker","channel":"ticker:0"}"#;
    assert!(decode_message(malformed, 1).is_err());
    // Update channel without a market index.
    let malformed = r#"{"type":"update/trade","channel":"trade","trades":[]}"#;
    assert!(decode_message(malformed, 1).is_err());
}

#[test]
fn config_validates_endpoints_and_backoff_is_bounded() {
    assert!(WsEndpoint::new("wss://mainnet.zklighter.elliot.ai/stream").is_ok());
    assert!(WsEndpoint::new("https://mainnet.zklighter.elliot.ai").is_err());
    assert!(WsEndpoint::new("wss://").is_err());

    let reconnect = ReconnectConfig::default();
    assert_eq!(reconnect.delay(0), Duration::from_millis(250));
    assert_eq!(reconnect.delay(1), Duration::from_millis(500));
    assert_eq!(reconnect.delay(30), reconnect.max_backoff);

    let config = LighterWsConfig::default();
    assert!(config.validate().is_ok());
    assert!(config.ping_interval < Duration::from_secs(120));

    let mut session = LighterWsSession::new(LighterWsConfig::default()).unwrap();
    session.set_desired([
        SubscriptionKey::new(0, FeedChannel::Trades),
        SubscriptionKey::new(0, FeedChannel::Ticker),
        SubscriptionKey::new(0, FeedChannel::Trades),
    ]);
    assert_eq!(session.desired().len(), 2);
}

#[tokio::test]
async fn run_stops_on_shutdown_before_any_connection() {
    let (tx, rx) = tokio::sync::watch::channel(true);
    let session = LighterWsSession::with_default_config();
    session.run(rx, |_update| async {}).await.unwrap();
    drop(tx);
}
