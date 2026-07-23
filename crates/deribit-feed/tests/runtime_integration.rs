use deribit_feed::{
    decode, normalize_frame, partition_subscriptions, FeedRequest, FeedRequestEnvelope, FeedResponse,
    FeedResponseEnvelope, FeedRuntime, MetadataSnapshot, MetadataSource, NormalizeError, Normalized,
};
use deribit_feed_ws::decode_frame;
use deribit_journal::{JournalConfig, JournalWriter};
use deribit_types::{
    FeedChannel, MarketKey, MetadataSymbol, QuoteCurrency, SubscriptionKey, SymbolRegistry, TradeSide,
};
use serde_json::json;
use std::sync::Arc;

fn fixture_snapshot() -> MetadataSnapshot {
    let symbols = vec![
        MetadataSymbol::future("BTC-PERPETUAL", QuoteCurrency::Usd, 210838, 0, 2),
        MetadataSymbol::spot("BTC_USDC", QuoteCurrency::Usdc, 1001, 4, 2),
        MetadataSymbol::future("BTC-25SEP26", QuoteCurrency::Usd, 125, 0, 3),
        MetadataSymbol::future("BTC_USDC-PERPETUAL", QuoteCurrency::Usdc, 211704, 4, 1),
    ];
    let mut database_symbols = symbols.clone();
    database_symbols.push(MetadataSymbol::future("BTC-PERPETUAL", QuoteCurrency::Usd, 210838, 0, 3));
    database_symbols.push(MetadataSymbol::spot("BTC_USDT", QuoteCurrency::Usdt, 1002, 4, 2));
    let registry = SymbolRegistry::complete_universe(symbols.clone()).expect("complete fixture registry");
    MetadataSnapshot {
        registry,
        symbols,
        database_symbols,
        source: MetadataSource {
            btc_futures: json!({"result": []}),
            usdc_futures: json!({"result": []}),
            btc_spots: json!({"result": []}),
        },
    }
}

fn ingest_json(runtime: &mut FeedRuntime, json_text: &str, received_at_ms: u64) -> Vec<deribit_feed::IgnoredUnknown> {
    let frame = decode_frame(json_text).expect("fixture websocket JSON should decode");
    let registry = runtime.registry().clone();
    normalize_frame(frame, &registry, received_at_ms)
        .expect("fixture payload should normalize")
        .into_iter()
        .filter_map(|item| match item {
            Normalized::Event(event) => {
                runtime.ingest(event).expect("normalized event should apply");
                None
            }
            Normalized::Ignored(unknown) => Some(unknown),
        })
        .collect()
}

#[test]
fn normalize_runtime_core_and_queue_update_complete_fixture() {
    let snapshot = fixture_snapshot();
    assert!(snapshot.database_symbols.len() > snapshot.symbols.len());
    let registry = snapshot.registry.clone();
    let queue = deribit_journal::JournalQueue::new(16);
    let mut runtime = FeedRuntime::new(snapshot)
        .expect("runtime fixture should construct")
        .with_journal_queue(Arc::clone(&queue));

    let ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"allMids",
            "data":{"mids":{"BTC-PERPETUAL":"107.25","BTC_USDC":"107.30","BTC-25SEP26":"123.4","BTC_USDC-PERPETUAL":"55.5","UNKNOWN":"1.0"},"time":1700000000}
        }"#,
        1700000010,
    );
    assert_eq!(ignored.len(), 1);
    assert_eq!(ignored[0].channel, "allMids");
    assert_eq!(ignored[0].coin.as_deref(), Some("UNKNOWN"));

    let context_ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"allDexsAssetCtxs",
            "data":[
                {"ctxs":[{"coin":"BTC-PERPETUAL","markPx":"107.20","midPx":"107.25","oraclePx":"107.10","funding":"0.001"}]},
                {"dex":"xyz","ctxs":[{"coin":"BTC-25SEP26","markPx":"123.30","oraclePx":"123.20","funding":"0.002"}]},
                {"dex":"flx","ctxs":[{"coin":"BTC_USDC-PERPETUAL","markPx":"55.40","oraclePx":"55.30","funding":"0.003"}]}
            ]
        }"#,
        1700000020,
    );
    assert!(context_ignored.is_empty());

    let active_ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"activeAssetCtx",
            "data":{"coin":"BTC-PERPETUAL","time":1700000030,"ctx":{"markPx":"107.35","oraclePx":"107.30","funding":"0.0001"}}
        }"#,
        1700000031,
    );
    assert!(active_ignored.is_empty(), "HYPE activeAssetCtx should produce and apply a normalized event");
    let active_hype = ingest_json(
        &mut runtime,
        r#"{
            "channel":"activeAssetCtx",
            "data":{"coin":"BTC-PERPETUAL","time":1700000032,"ctx":{"markPx":"107.35","oraclePx":"107.30","funding":"0.0001"}}
        }"#,
        1700000033,
    );
    assert!(active_hype.is_empty());


    let book_ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"l2Book",
            "data":{"coin":"BTC-25SEP26","time":1700000040,"sequence":7,"levels":[[{"px":"123.0","sz":"2.5","n":1}],[{"px":"124.0","sz":"1.5","n":2}]]}
        }"#,
        1700000041,
    );
    assert!(book_ignored.is_empty());

    let trade_ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"trades",
            "data":[
                {"coin":"BTC_USDC-PERPETUAL","px":"55.4","sz":"0.7","side":"A","time":1700000050,"tid":"trade-1"},
                {"coin":"BTC_USDC-PERPETUAL","px":"55.6","sz":"0.3","side":"B","time":1700000051,"tid":"trade-2"},
                {"coin":"UNKNOWN","px":"1.0","sz":"1.0","side":"B","time":1700000052}
            ]
        }"#,
        1700000053,
    );
    assert_eq!(trade_ignored.len(), 1);
    assert_eq!(trade_ignored[0].coin.as_deref(), Some("UNKNOWN"));

    let hype = MarketKey::btc_perpetual();
    let spot = MarketKey::spot("BTC_USDC", QuoteCurrency::Usdc);
    let xyz_btc = MarketKey::future("BTC-25SEP26", QuoteCurrency::Usd);
    let flx_eth = MarketKey::future("BTC_USDC-PERPETUAL", QuoteCurrency::Usdc);
    assert_eq!(registry.len(), 4);
    assert_eq!(runtime.core().mid(&hype).expect("BTC-PERPETUAL mid"), deribit_types::Price::new(10725, 2));
    assert_eq!(runtime.core().mid(&spot).expect("spot mid"), deribit_types::Price::new(10730, 2));
    assert_eq!(runtime.core().mid(&xyz_btc).expect("dated future mid"), deribit_types::Price::new(1234, 1));
    assert_eq!(runtime.core().mid(&flx_eth).expect("USDC perp mid"), deribit_types::Price::new(555, 1));
    assert_eq!(runtime.core().asset_context(&hype).and_then(|ctx| ctx.mark_price), Some(deribit_types::Price::new(10735, 2)));
    assert_eq!(
        runtime.core().asset_context(&spot).and_then(|ctx| ctx.mark_price),
        None,
        "spot AssetContext remains absent because activeAssetCtx is perpetual-only",
    );
    assert_eq!(runtime.core().asset_context(&xyz_btc).and_then(|ctx| ctx.mark_price), Some(deribit_types::Price::new(12330, 2)));

    let book = runtime.core().book(&xyz_btc).expect("BTC book");
    assert_eq!(book.sequence, Some(7));
    assert_eq!(book.bids.len(), 1);
    assert_eq!(book.asks.len(), 1);
    assert!(book.valid);
    assert!(!book.needs_snapshot);
    let trades = runtime.core().trades(&flx_eth).expect("ETH trades");
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].side, TradeSide::Sell);
    assert_eq!(trades[1].side, TradeSide::Buy);

    let health = runtime.core_health();
    assert_eq!(health.unknown_market_events, 0, "unknown symbols are ignored before core application");
    assert_eq!(health.book_count, 1);
    assert_eq!(health.trade_count, 2);
    assert!(health.event_count >= 9);
    assert_eq!(runtime.core().latest_received_at_ms(), Some(1700000053));
    assert!(queue.stats().len >= 1, "journal queue accepted normalized events");
    assert!(runtime.metadata().is_some());
}

#[test]
fn malformed_numeric_payload_is_typed_and_unknown_market_is_reported() {
    let snapshot = fixture_snapshot();
    let registry = snapshot.registry.clone();
    let bad_frame = decode_frame(
        r#"{"channel":"l2Book","data":{"coin":"BTC-25SEP26","sequence":1,"levels":[[{"px":"not-a-number","sz":"1"}],[]]}}"#,
    )
    .expect("decoder retains malformed numeric strings for normalizer");
    let error = normalize_frame(bad_frame, &registry, 20).expect_err("bad numeric payload must fail");
    assert!(matches!(
        error,
        NormalizeError::Malformed { channel, coin, .. } if channel == "l2Book" && coin == "BTC-25SEP26"
    ));

    let unknown_frame = decode_frame(
        r#"{"channel":"allMids","data":{"mids":{"UNKNOWN-FUTURE":"1.0"}}}"#,
    )
    .expect("unknown coin frame should decode");
    let normalized = normalize_frame(unknown_frame, &registry, 21).expect("unknown coin is not malformed");
    assert_eq!(normalized.len(), 1);
    assert!(matches!(
        &normalized[0],
        Normalized::Ignored(value) if value.channel == "allMids" && value.coin.as_deref() == Some("UNKNOWN-FUTURE")
    ));
}

#[tokio::test]
async fn journal_writer_sink_accepts_normalized_event_without_waiting_for_disk() {
    let snapshot = fixture_snapshot();
    let root = std::env::temp_dir().join(format!("deribit-feed-runtime-{}", std::process::id()));
    let config = JournalConfig { queue_capacity: 4, ..JournalConfig::default() };
    let writer = Arc::new(
        JournalWriter::open_with_config(&root, config)
            .await
            .expect("fixture journal writer should open"),
    );
    let mut runtime = FeedRuntime::new(snapshot)
        .expect("runtime fixture should construct")
        .with_journal_writer(Arc::clone(&writer));
    let normalized = normalize_frame(
        decode_frame(r#"{"channel":"allMids","data":{"mids":{"BTC-PERPETUAL":"107.25"},"time":1}}"#)
            .expect("mid fixture should decode"),
        runtime.registry(),
        2,
    )
    .expect("mid fixture should normalize");
    let event = normalized
        .into_iter()
        .find_map(|item| item.event().cloned())
        .expect("mid fixture should produce an event");
    let result = runtime.ingest(event).expect("journal-backed ingest should succeed");
    assert!(result.journal.is_enqueued());
    assert!(writer.stats().enqueued >= 1);
    drop(runtime);
    let writer = match Arc::try_unwrap(writer) {
        Ok(writer) => writer,
        Err(_) => panic!("runtime should release its journal writer before shutdown"),
    };
    let stats = writer.shutdown().await.expect("journal writer should drain");
    assert!(stats.written >= 1);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn protocol_named_messagepack_round_trips_and_rejects_unsupported_subscription() {
    let snapshot = fixture_snapshot();
    let registry = snapshot.registry;
    let market = MarketKey::future("BTC-25SEP26", QuoteCurrency::Usd);
    let request = FeedRequestEnvelope::new(42, FeedRequest::get_book(market.clone()));
    let request_bytes = deribit_feed::encode_named(&request).expect("request should encode");
    let decoded_request: FeedRequestEnvelope = decode(&request_bytes[4..]).expect("request payload should decode");
    assert_eq!(decoded_request, request);
    assert!(decoded_request.validate(&registry).is_ok());

    let response = FeedResponseEnvelope::new(42, FeedResponse::subscribed(SubscriptionKey::market(
        market,
        FeedChannel::Trades,
    )));
    let response_bytes = deribit_feed::encode_named(&response).expect("response should encode");
    let decoded_response: FeedResponseEnvelope = decode(&response_bytes[4..]).expect("response payload should decode");
    assert_eq!(decoded_response, response);

    let unsupported = SubscriptionKey {
        market: None,
        channel: FeedChannel::Book,
    };
    let error = FeedRequest::subscribe(unsupported)
        .validate(&registry)
        .expect_err("scopeless subscription must be rejected");
    assert!(matches!(
        error,
        deribit_feed::RequestValidationError::InvalidSubscriptionScope
    ));
}

#[test]
fn complete_discovery_partitions_exact_channels_into_disjoint_slots() {
    let desired = deribit_types::SubscriptionState::from_complete_registry(&fixture_snapshot().registry)
        .desired()
        .clone();
    let (global, market) = partition_subscriptions(&desired);

    assert_eq!(desired.len(), 26);
    assert_eq!(global.len(), 12);
    assert_eq!(market.len(), 14);
    assert!(global.is_disjoint(&market));
    assert_eq!(global.union(&market).cloned().collect::<std::collections::BTreeSet<_>>(), desired);
    assert!(global.iter().any(|key| {
        matches!(
            &key.channel,
            FeedChannel::VolatilityIndex { index_name } if index_name == "btc_usd"
        )
    }));
    assert!(global.iter().any(|key| {
        matches!(
            &key.channel,
            FeedChannel::VolatilityIndex { index_name } if index_name == "btc_usdc"
        )
    }));
    assert!(global.iter().any(|key| {
        matches!(
            &key.channel,
            FeedChannel::PriceIndex { index_name } if index_name == "btc_usde"
        )
    }));
    assert!(global.iter().any(|key| {
        matches!(
            &key.channel,
            FeedChannel::EstimatedExpirationPrice { index_name } if index_name == "btc_usd"
        )
    }));
    assert!(global.iter().any(|key| {
        matches!(
            &key.channel,
            FeedChannel::InstrumentState { kind, currency }
                if kind == "option" && currency == "BTC"
        )
    }));
    assert!(market.iter().any(|key| {
        key.channel == FeedChannel::Perpetual
            && key.market.as_ref() == Some(&MarketKey::btc_perpetual())
    }));
}
