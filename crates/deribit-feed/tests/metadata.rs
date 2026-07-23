use deribit_feed::{parse_instruments_result, parse_instruments_symbols, MetadataDiscovery, MetadataError, MetadataFixtures};
use deribit_types::MarketKey;
use serde_json::json;

fn rpc_result(rows: serde_json::Value) -> serde_json::Value {
    json!({ "jsonrpc": "2.0", "result": rows, "id": 1 })
}

#[test]
fn parse_instruments_keeps_btc_non_option_rows() {
    let body = rpc_result(json!([
        {
            "instrument_name": "BTC-PERPETUAL",
            "kind": "future",
            "base_currency": "BTC",
            "quote_currency": "USD",
            "is_active": true,
            "instrument_id": 210838,
            "tick_size": 0.5,
            "min_trade_amount": 10.0
        },
        {
            "instrument_name": "ETH_BTC",
            "kind": "spot",
            "base_currency": "ETH",
            "quote_currency": "BTC",
            "is_active": true,
            "instrument_id": 9,
            "tick_size": 0.0001,
            "min_trade_amount": 0.001
        }
    ]));
    let rows = parse_instruments_result(&body, "test").unwrap();
    assert_eq!(rows.len(), 2);
    let symbols = parse_instruments_symbols(&body).unwrap();
    assert_eq!(symbols.len(), 1);
    assert_eq!(symbols[0].key, MarketKey::btc_perpetual());
}

#[test]
fn malformed_instruments_payload_is_rejected() {
    let error = parse_instruments_result(&json!("not-an-object"), "test").unwrap_err();
    assert!(matches!(error, MetadataError::Malformed(_)));
}

#[tokio::test]
async fn fixture_discovery_builds_registry() {
    let fixtures = MetadataFixtures::new(
        rpc_result(json!([{
            "instrument_name": "BTC-PERPETUAL",
            "kind": "future",
            "base_currency": "BTC",
            "quote_currency": "USD",
            "is_active": true,
            "instrument_id": 210838,
            "tick_size": 0.5,
            "min_trade_amount": 10.0,
            "contract_size": 10.0
        }])),
        rpc_result(json!([])),
        rpc_result(json!([])),
    );
    let snapshot = MetadataDiscovery::from_fixtures(fixtures)
        .discover()
        .await
        .unwrap();
    assert_eq!(snapshot.registry.len(), 1);
}
