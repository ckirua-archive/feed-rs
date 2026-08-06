//! Deterministic offline protocol tests: every input is a checked-in fixture,
//! no live network is ever used.

use bybit_feed_ws::{
    decode_public_message, parse_instruments_info, DecodeError, DiscoveryError, DiscoveryFixtures,
    MetadataDiscovery, PublicUpdate,
};
use bybit_types::{MarketKey, MarketKind, UniverseFilter};

const INSTRUMENTS_LINEAR: &str = include_str!("fixtures/instruments_linear.json");
const INSTRUMENTS_SPOT: &str = include_str!("fixtures/instruments_spot.json");
const PUBLIC_TRADE: &str = include_str!("fixtures/public_trade.json");
const TICKER_LINEAR: &str = include_str!("fixtures/ticker_linear.json");
const TICKER_SPOT: &str = include_str!("fixtures/ticker_spot.json");
const SUBSCRIBE_ACK: &str = include_str!("fixtures/subscribe_ack.json");

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("fixture is valid JSON")
}

#[test]
fn instruments_info_pages_parse_with_status_and_contract_type() {
    let (linear, cursor) =
        parse_instruments_info(MarketKind::Linear, &json(INSTRUMENTS_LINEAR)).unwrap();
    assert_eq!(cursor, None);
    assert_eq!(linear.len(), 5);
    assert_eq!(linear[0].symbol, "BTCUSDT");
    assert_eq!(linear[0].contract_type.as_deref(), Some("LinearPerpetual"));
    assert!(linear[0].is_trading());
    assert!(!linear[3].is_trading());

    let (spot, cursor) = parse_instruments_info(MarketKind::Spot, &json(INSTRUMENTS_SPOT)).unwrap();
    assert_eq!(cursor, None);
    assert_eq!(spot.len(), 4);
    assert!(spot.iter().all(|row| row.kind == MarketKind::Spot));
    assert_eq!(spot[2].quote_coin.as_deref(), Some("EUR"));
}

#[test]
fn instruments_info_rejects_nonzero_ret_code() {
    let error = parse_instruments_info(
        MarketKind::Linear,
        &serde_json::json!({"retCode": 10001, "retMsg": "params error"}),
    )
    .unwrap_err();
    assert!(matches!(error, DiscoveryError::RetCode { code: 10001, .. }));
}

#[tokio::test]
async fn discovery_builds_capped_registry_from_both_categories() {
    let fixtures = DiscoveryFixtures::new()
        .with_linear(json(INSTRUMENTS_LINEAR))
        .with_spot(json(INSTRUMENTS_SPOT));
    let discovery = MetadataDiscovery::from_fixtures(fixtures).with_filter(UniverseFilter::new(50));
    let snapshot = discovery.discover().await.unwrap();

    // Accepted: linear BTCUSDT, ETHUSDT, BTCPERP (USDC) + spot BTCUSDT, SOLUSDT.
    // Rejected: LinearFutures, PreLaunch, EUR quote, Closed status.
    assert_eq!(snapshot.registry.len(), 5);
    assert!(snapshot
        .registry
        .lookup(&MarketKey::linear("BTCUSDT"))
        .is_some());
    assert!(snapshot
        .registry
        .lookup(&MarketKey::spot("BTCUSDT"))
        .is_some());
    assert!(snapshot
        .registry
        .lookup(&MarketKey::spot("SOLUSDT"))
        .is_some());
    assert!(snapshot
        .registry
        .lookup(&MarketKey::linear("BTC-26DEC25"))
        .is_none());
    assert!(snapshot
        .registry
        .lookup(&MarketKey::linear("NEWUSDT"))
        .is_none());
    assert!(snapshot
        .registry
        .lookup(&MarketKey::spot("BTCEUR"))
        .is_none());
    assert!(snapshot
        .registry
        .lookup(&MarketKey::spot("OLDUSDT"))
        .is_none());

    // Determinism: rediscovery yields identical snapshots.
    let again = discovery.discover().await.unwrap();
    assert_eq!(snapshot.registry.snapshot(), again.registry.snapshot());
}

#[tokio::test]
async fn discovery_cap_truncates_deterministically() {
    let fixtures = DiscoveryFixtures::new()
        .with_linear(json(INSTRUMENTS_LINEAR))
        .with_spot(json(INSTRUMENTS_SPOT));
    let discovery = MetadataDiscovery::from_fixtures(fixtures).with_filter(UniverseFilter::new(2));
    let snapshot = discovery.discover().await.unwrap();
    // Majors first, linear before spot on ties.
    assert_eq!(
        snapshot
            .accepted
            .iter()
            .map(|a| (a.symbol.as_str(), a.kind))
            .collect::<Vec<_>>(),
        vec![
            ("BTCUSDT", MarketKind::Linear),
            ("BTCUSDT", MarketKind::Spot)
        ]
    );
    assert_eq!(snapshot.registry.len(), 2);
}

#[tokio::test]
async fn discovery_refresh_keeps_stable_ids_and_emits_diff() {
    let fixtures = DiscoveryFixtures::new()
        .with_linear(json(INSTRUMENTS_LINEAR))
        .with_spot(json(INSTRUMENTS_SPOT));
    let discovery = MetadataDiscovery::from_fixtures(fixtures);
    let (first, first_event) = discovery.refresh(None).await.unwrap();
    assert!(matches!(
        first_event,
        bybit_types::FeedEvent::SymbolsSnapshot { .. }
    ));
    let (second, second_event) = discovery.refresh(Some(&first)).await.unwrap();
    let bybit_types::FeedEvent::SymbolsDiff { diff, .. } = second_event else {
        panic!("expected diff event");
    };
    assert!(diff.added.is_empty() && diff.removed.is_empty() && diff.changed.is_empty());
    for symbol in first.symbols() {
        assert_eq!(second.lookup(&symbol.key).unwrap().id, symbol.id);
    }
}

#[tokio::test]
async fn discovery_missing_fixture_is_an_explicit_error() {
    let discovery = MetadataDiscovery::from_fixtures(
        DiscoveryFixtures::new().with_linear(json(INSTRUMENTS_LINEAR)),
    );
    assert!(matches!(
        discovery.discover().await.unwrap_err(),
        DiscoveryError::MissingFixture(MarketKind::Spot)
    ));
}

#[test]
fn public_trade_fixture_decodes_every_row() {
    let update = decode_public_message(PUBLIC_TRADE, 1_700_000_000_130).unwrap();
    let PublicUpdate::Trades(trades) = update else {
        panic!("expected trades update")
    };
    assert_eq!(trades.symbol, "BTCUSDT");
    assert_eq!(trades.received_at_ms, 1_700_000_000_130);
    assert_eq!(trades.exchange_ts_ms, Some(1_700_000_000_100));
    assert_eq!(trades.trades.len(), 2);
    assert_eq!(trades.trades[0].price, 43_999.5);
    assert_eq!(trades.trades[0].quantity, 0.005);
    assert_eq!(trades.trades[0].side.as_deref(), Some("Buy"));
    assert_eq!(
        trades.trades[0].trade_id.as_deref(),
        Some("6d2cbc90-7a34-5b18-93ff-b6a2f2cb4f10")
    );
    assert_eq!(trades.trades[1].side.as_deref(), Some("Sell"));
    assert_eq!(trades.trades[1].timestamp_ms, Some(1_700_000_000_105));
}

#[test]
fn linear_ticker_fixture_decodes_top_of_book() {
    let update = decode_public_message(TICKER_LINEAR, 1_700_000_000_230).unwrap();
    let PublicUpdate::Ticker(ticker) = update else {
        panic!("expected ticker update")
    };
    assert_eq!(ticker.symbol, "BTCUSDT");
    assert!(ticker.snapshot);
    assert_eq!(ticker.last, Some(44_001.0));
    assert_eq!(ticker.bid, Some(44_000.5));
    assert_eq!(ticker.bid_size, Some(12.5));
    assert_eq!(ticker.ask, Some(44_001.5));
    assert_eq!(ticker.ask_size, Some(3.25));
    assert_eq!(ticker.exchange_ts_ms, Some(1_700_000_000_200));
}

#[test]
fn spot_ticker_fixture_decodes_without_bid_ask() {
    let update = decode_public_message(TICKER_SPOT, 1_700_000_000_330).unwrap();
    let PublicUpdate::Ticker(ticker) = update else {
        panic!("expected ticker update")
    };
    assert_eq!(ticker.symbol, "BTCUSDT");
    assert_eq!(ticker.last, Some(44_002.0));
    assert_eq!(ticker.bid, None);
    assert_eq!(ticker.ask, None);
    assert_eq!(ticker.volume_24h, Some(1_234.5678));
}

#[test]
fn orderbook1_fixture_decodes_top_of_book() {
    let text = r#"{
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
    let update = decode_public_message(text, 1_700_000_000_430).unwrap();
    let PublicUpdate::Orderbook(book) = update else {
        panic!("expected orderbook update")
    };
    assert_eq!(book.symbol, "BTCUSDT");
    assert!(book.snapshot);
    assert_eq!(book.bids, vec![(44_000.5, 12.5)]);
    assert_eq!(book.asks, vec![(44_001.5, 3.25)]);
    assert_eq!(book.update_id, Some(18_521_288));
    assert_eq!(book.sequence, Some(7_961_638_724));
    assert_eq!(book.exchange_ts_ms, Some(1_700_000_000_400));
}

#[test]
fn control_frames_decode_as_control_traffic() {
    let PublicUpdate::Subscription(ack) = decode_public_message(SUBSCRIBE_ACK, 1).unwrap() else {
        panic!("expected subscription ack")
    };
    assert!(ack.success);
    assert_eq!(ack.req_id.as_deref(), Some("req-0"));

    assert_eq!(
        decode_public_message(r#"{"op":"pong","req_id":"","conn_id":"c"}"#, 1).unwrap(),
        PublicUpdate::Pong
    );
    assert_eq!(
        decode_public_message(
            r#"{"op":"ping","ret_msg":"pong","success":true,"conn_id":"c"}"#,
            1
        )
        .unwrap(),
        PublicUpdate::Pong
    );
    assert!(matches!(
        decode_public_message(r#"{"topic":"orderbook.50.BTCUSDT","data":{}}"#, 1).unwrap(),
        PublicUpdate::Unknown { .. }
    ));
}

#[test]
fn malformed_payloads_fail_closed() {
    assert!(matches!(
        decode_public_message("not json", 1).unwrap_err(),
        DecodeError::InvalidJson(_)
    ));
    assert!(matches!(
        decode_public_message("[1,2,3]", 1).unwrap_err(),
        DecodeError::InvalidEnvelope
    ));
    assert!(matches!(
        decode_public_message(r#"{"data":[]}"#, 1).unwrap_err(),
        DecodeError::MissingTopic
    ));
    assert!(matches!(
        decode_public_message(r#"{"topic":"publicTrade.BTCUSDT","data":{}}"#, 1).unwrap_err(),
        DecodeError::Malformed { .. }
    ));
    assert!(matches!(
        decode_public_message(
            r#"{"topic":"publicTrade.BTCUSDT","data":[{"v":"1.0","S":"Buy"}]}"#,
            1
        )
        .unwrap_err(),
        DecodeError::Malformed { .. }
    ));
}
