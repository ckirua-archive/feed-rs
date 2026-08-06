//! Deterministic fixture tests for the lighter-feed pipeline: REST discovery
//! parsing, launch capping, websocket-to-FeedEvent normalization, and the
//! journal + TCP wire contract. No network access.

use lighter_feed::{
    cap_markets, normalize_update, parse_order_books, DiscoveryFixtures, FeedCore, MetadataDiscovery,
};
use lighter_feed_ws::decode_message;
use lighter_types::{FeedEvent, JournalRecord, MetadataSymbol};
use serde_json::json;

/// Shaped after the documented `GET /api/v1/orderBooks` response
/// (https://apidocs.lighter.xyz/reference/orderbooks).
fn order_books_fixture() -> serde_json::Value {
    json!({
        "code": 200,
        "order_books": [
            {
                "symbol": "ETH",
                "market_id": 0,
                "status": "active",
                "market_type": "perp",
                "taker_fee": "0.0450",
                "maker_fee": "0.0150",
                "min_base_amount": "0.0050",
                "min_quote_amount": "10.000000",
                "supported_size_decimals": 4,
                "supported_price_decimals": 2,
                "supported_quote_decimals": 6
            },
            {
                "symbol": "BTC",
                "market_id": 1,
                "status": "active",
                "market_type": "perp",
                "min_base_amount": "0.00020",
                "min_quote_amount": "10.000000",
                "supported_size_decimals": 5,
                "supported_price_decimals": 1,
                "supported_quote_decimals": 6
            },
            {
                "symbol": "OLD",
                "market_id": 2,
                "status": "inactive",
                "market_type": "perp",
                "supported_size_decimals": 2,
                "supported_price_decimals": 4
            }
        ]
    })
}

#[tokio::test]
async fn discovery_parses_caps_and_diffs_deterministically() {
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(order_books_fixture())).with_max_symbols(50);
    let registry = discovery.discover().await.unwrap();
    // The inactive market is excluded by the launch cap filter.
    assert_eq!(registry.len(), 2);
    let eth = registry.lookup_symbol("ETH").unwrap();
    assert_eq!(eth.market_id, 0);
    assert_eq!(eth.size_decimals, 4);
    assert_eq!(eth.price_decimals, 2);
    assert_eq!(eth.min_base_amount.as_deref(), Some("0.0050"));
    assert!(eth.key.is_perp());

    // Deterministic cap: lowest market indices win.
    let capped = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(order_books_fixture()))
        .with_max_symbols(1)
        .discover()
        .await
        .unwrap();
    assert_eq!(capped.len(), 1);
    assert!(capped.lookup_symbol("ETH").is_some());

    // Refresh with a previous registry preserves symbol IDs and emits a diff.
    let (refreshed, event) = discovery.refresh(Some(&registry)).await.unwrap();
    assert_eq!(refreshed.lookup_symbol("ETH").unwrap().id, eth.id);
    match event {
        FeedEvent::SymbolsDiff { diff, .. } => {
            assert!(diff.added.is_empty());
            assert!(diff.removed.is_empty());
            assert!(diff.changed.is_empty());
        }
        other => panic!("expected SymbolsDiff, got {other:?}"),
    }
}

#[test]
fn malformed_discovery_payloads_are_rejected() {
    assert!(parse_order_books(&json!({"code": 200})).is_err());
    assert!(parse_order_books(&json!({"order_books": [{"market_id": 0}]})).is_err());
    assert!(parse_order_books(&json!({"order_books": [{"symbol": "ETH"}]})).is_err());
}

#[test]
fn cap_is_stable_regardless_of_input_order() {
    let shuffled = vec![
        MetadataSymbol::perp("SOL", 2),
        MetadataSymbol::perp("ETH", 0),
        MetadataSymbol::perp("BTC", 1),
    ];
    let capped = cap_markets(shuffled, 2);
    assert_eq!(
        capped.iter().map(|market| market.key.symbol.as_str()).collect::<Vec<_>>(),
        vec!["ETH", "BTC"]
    );
}

/// Documented `update/trade` shape from the websocket reference.
const TRADE_FRAME: &str = r#"{
    "type": "update/trade",
    "channel": "trade:0",
    "trades": [
        {
            "trade_id": 16164557907u64,
            "market_id": 0,
            "size": "0.1336",
            "price": "2181.83",
            "is_maker_ask": true,
            "type": "trade",
            "timestamp": 1773854156654u64
        }
    ]
}"#;

const TICKER_FRAME: &str = r#"{
    "type": "update/ticker",
    "channel": "ticker:0",
    "nonce": 9182249734u64,
    "timestamp": 1774883844933u64,
    "ticker": {
        "s": "ETH",
        "b": {"price": "2064.30", "size": "1.0392"},
        "a": {"price": "2064.48", "size": "0.4950"}
    }
}"#;

fn frame(text: &str) -> String {
    // serde_json does not accept the u64 suffix; the fixtures above keep the
    // documented literals readable while tests strip the suffix.
    text.replace("u64", "")
}

#[tokio::test]
async fn websocket_frames_normalize_journal_and_fan_out() {
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(order_books_fixture()));
    let registry = discovery.discover().await.unwrap();

    let trade_update = decode_message(&frame(TRADE_FRAME), 1_773_854_157_000).unwrap();
    let trade_event = normalize_update(&trade_update, &registry).unwrap().unwrap();
    match &trade_event {
        FeedEvent::Trades(update) => {
            assert_eq!(update.market.symbol, "ETH");
            assert_eq!(update.trades.len(), 1);
            assert_eq!(update.trades[0].price.to_string(), "2181.83");
            assert_eq!(update.trades[0].quantity.to_string(), "0.1336");
            // Maker was an ask, so the taker bought.
            assert_eq!(update.trades[0].side.as_deref(), Some("buy"));
            assert_eq!(update.trades[0].exchange_ts_ms, Some(1_773_854_156_654));
            assert_eq!(update.received_at_ms, 1_773_854_157_000);
        }
        other => panic!("expected Trades, got {other:?}"),
    }

    let ticker_update = decode_message(&frame(TICKER_FRAME), 1_774_883_845_000).unwrap();
    let book_event = normalize_update(&ticker_update, &registry).unwrap().unwrap();
    match &book_event {
        FeedEvent::BookUpdate(update) => {
            assert_eq!(update.market.symbol, "ETH");
            assert_eq!(update.bids[0].price.to_string(), "2064.30");
            assert_eq!(update.asks[0].quantity.to_string(), "0.4950");
            assert_eq!(update.sequence, Some(9_182_249_734));
        }
        other => panic!("expected BookUpdate, got {other:?}"),
    }

    // Unknown market indices (outside the capped registry) are skipped, not fatal.
    let unknown = decode_message(&frame(TRADE_FRAME).replace("trade:0", "trade:42"), 1).unwrap();
    assert!(matches!(
        lighter_feed::normalize_update(&unknown, &registry),
        Err(lighter_feed::NormalizeError::UnknownMarket(42))
    ));

    // Journal + TCP wire contract: named MessagePack survives a round trip.
    let record = JournalRecord::new(7, trade_event.clone());
    let framed = lighter_types::journal::encode_record(&record).unwrap();
    let decoded: Vec<JournalRecord> = lighter_types::journal::read_records(framed.as_slice()).unwrap();
    assert_eq!(decoded, vec![record]);

    // Core counters observe both events and stay ready-tracked.
    let mut core = FeedCore::from_registry(registry).unwrap();
    core.mark_connected();
    core.acknowledge_all();
    core.apply_event(&trade_event);
    core.apply_event(&book_event);
    let health = core.health();
    assert_eq!(health.events, 2);
    assert_eq!(health.unknown_events, 0);
    assert!(core.is_ready());
}

#[tokio::test]
async fn journal_roundtrip_through_fanout_sink() {
    let path = std::env::temp_dir().join(format!(
        "lighter-feed-it-{}-{}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    ));
    let sink = lighter_feed::FanoutSink::start_journal(lighter_feed::PersistenceConfig::new(&path)).unwrap();
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(order_books_fixture()));
    let registry = discovery.discover().await.unwrap();
    let event = FeedEvent::SymbolsSnapshot { snapshot: registry.snapshot(), received_at_ms: 1_774_000_000_000 };
    sink.submit(event.clone()).await.unwrap();
    sink.flush().await.unwrap();
    let records = lighter_types::journal::read_records_from_path::<JournalRecord>(&path).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].event, event);
    sink.shutdown().await.unwrap();
    let _ = std::fs::remove_file(path);
}
