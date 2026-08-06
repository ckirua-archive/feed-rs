use hip3_feed::{
    decode, normalize_frame, partition_subscriptions, FeedRequest, FeedRequestEnvelope,
    FeedResponse, FeedResponseEnvelope, FeedRuntime, FeedRuntimeError, JournalEnqueueResult,
    JournalSink, MetadataSnapshot, MetadataSource, NormalizeError, Normalized, SinkEnqueueOutcome,
};
use hip3_feed_ws::decode_frame;
use hip3_journal::{EnqueueError, JournalConfig, JournalWriter};
use hip3_types::{
    FeedChannel, FeedEvent, JournalRecord, MarketKey, MetadataSymbol, MidsUpdate, Price,
    SubscriptionKey, SymbolRegistry, TradeSide,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

struct CapacityOneJournal {
    sender: mpsc::Sender<JournalRecord<FeedEvent>>,
    receiver: Mutex<mpsc::Receiver<JournalRecord<FeedEvent>>>,
}

impl CapacityOneJournal {
    fn new() -> Arc<Self> {
        let (sender, receiver) = mpsc::channel(1);
        Arc::new(Self {
            sender,
            receiver: Mutex::new(receiver),
        })
    }

    async fn drain_one(&self) -> JournalRecord<FeedEvent> {
        self.receiver
            .lock()
            .await
            .recv()
            .await
            .expect("capacity-one journal sender should remain open")
    }
}

impl JournalSink for CapacityOneJournal {
    fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> Result<bool, EnqueueError> {
        match self.sender.try_send(record) {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Full(_)) => Ok(false),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(EnqueueError::Closed),
        }
    }

    fn enqueue_outcomes<'a>(
        &'a self,
        record: JournalRecord<FeedEvent>,
    ) -> Pin<Box<dyn Future<Output = Vec<SinkEnqueueOutcome>> + Send + 'a>> {
        Box::pin(async move {
            let outcome = match self.sender.send(record).await {
                Ok(()) => JournalEnqueueResult::Enqueued,
                Err(_) => JournalEnqueueResult::Failed(EnqueueError::Closed),
            };
            vec![SinkEnqueueOutcome {
                sink: self.sink_name().to_owned(),
                outcome,
            }]
        })
    }
}

fn mids_event(price: i64, received_at_ms: u64) -> FeedEvent {
    FeedEvent::Mids(MidsUpdate {
        market: MarketKey::hype_perp(),
        mid: Price::new(i128::from(price), 2),
        exchange_ts_ms: Some(received_at_ms.saturating_sub(1)),
        received_at_ms,
    })
}

fn fixture_snapshot() -> MetadataSnapshot {
    let symbols = vec![
        MetadataSymbol::hype_perp(0, 2),
        MetadataSymbol::hype_spot(107, 2),
        MetadataSymbol::hip3_perp("xyz", "BTC", 0, 0, 3),
        MetadataSymbol::hip3_perp("flx", "ETH", 1, 0, 3),
    ];
    let mut database_symbols = symbols.clone();
    database_symbols.push(MetadataSymbol::primary_perp("BTC", 1, 3));
    database_symbols.push(MetadataSymbol::spot("@200", 200, 2));
    let registry =
        SymbolRegistry::complete_universe(symbols.clone()).expect("complete fixture registry");
    MetadataSnapshot {
        registry,
        symbols,
        database_symbols,
        source: MetadataSource {
            perp_dexs: json!([{ "name": "xyz" }, { "name": "flx" }]),
            primary_meta_and_asset_ctxs: json!([]),
            hip3_meta_and_asset_ctxs: BTreeMap::new(),
            spot_meta_and_asset_ctxs: json!([]),
        },
    }
}

#[tokio::test]
async fn lossless_ingestion_waits_for_capacity_before_core_application() {
    let sink = CapacityOneJournal::new();
    let mut runtime = FeedRuntime::new(fixture_snapshot())
        .expect("runtime fixture should construct")
        .with_journal_sink(sink.clone());
    let market = MarketKey::hype_perp();
    let first = mids_event(10_000, 100);
    let second = mids_event(20_000, 200);

    runtime
        .ingest_lossless(first.clone())
        .await
        .expect("first lossless ingestion should fill the journal");
    assert_eq!(runtime.core().mid(&market), Some(Price::new(10_000, 2)));

    let mut blocked = Box::pin(runtime.ingest_lossless(second.clone()));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut blocked)
            .await
            .is_err(),
        "a saturated bounded journal must backpressure the runtime",
    );
    drop(blocked);
    assert_eq!(
        runtime.core().mid(&market),
        Some(Price::new(10_000, 2)),
        "a pending journal acceptance must not update TCP-visible core state",
    );

    let mut accepted = Box::pin(runtime.ingest_lossless(second.clone()));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut accepted)
            .await
            .is_err(),
        "the retried ingestion must remain pending until capacity is drained",
    );
    let first_record = sink.drain_one().await;
    tokio::time::timeout(std::time::Duration::from_secs(1), accepted)
        .await
        .expect("ingestion should resume when journal capacity is available")
        .expect("resumed ingestion should apply");
    let second_record = sink.drain_one().await;

    assert_eq!(first_record.payload, first);
    assert_eq!(second_record.payload, second);
    assert_eq!(runtime.core().mid(&market), Some(Price::new(20_000, 2)));
    assert_eq!(runtime.core().latest_received_at_ms(), Some(200));
}

#[tokio::test]
async fn lossless_ingestion_rejects_a_closed_authoritative_journal() {
    let queue = hip3_journal::JournalQueue::new(1);
    queue.close();
    let mut runtime = FeedRuntime::new(fixture_snapshot())
        .expect("runtime fixture should construct")
        .with_journal_queue(queue);
    let event = mids_event(10_000, 100);

    let error = runtime
        .ingest_lossless(event)
        .await
        .expect_err("closed authoritative journal must reject ingestion");

    assert!(matches!(
        error,
        FeedRuntimeError::Persistence(EnqueueError::Closed)
    ));
    assert_eq!(runtime.core().mid(&MarketKey::hype_perp()), None);
}

fn ingest_json(
    runtime: &mut FeedRuntime,
    json_text: &str,
    received_at_ms: u64,
) -> Vec<hip3_feed::IgnoredUnknown> {
    let frame = decode_frame(json_text).expect("fixture websocket JSON should decode");
    let registry = runtime.registry().clone();
    normalize_frame(frame, &registry, received_at_ms)
        .expect("fixture payload should normalize")
        .into_iter()
        .filter_map(|item| match item {
            Normalized::Event(event) => {
                runtime
                    .ingest(event)
                    .expect("normalized event should apply");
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
    let queue = hip3_journal::JournalQueue::new(16);
    let mut runtime = FeedRuntime::new(snapshot)
        .expect("runtime fixture should construct")
        .with_journal_queue(Arc::clone(&queue));

    let ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"allMids",
            "data":{"mids":{"HYPE":"107.25","@107":"107.30","xyz:BTC":"123.4","flx:ETH":"55.5","UNKNOWN":"1.0"},"time":1700000000}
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
                {"ctxs":[{"markPx":"107.20","midPx":"107.25","oraclePx":"107.10","funding":"0.001"}]},
                {"dex":"xyz","ctxs":[{"coin":"BTC","markPx":"123.30","oraclePx":"123.20","funding":"0.002"}]},
                {"dex":"flx","ctxs":[{"coin":"ETH","markPx":"55.40","oraclePx":"55.30","funding":"0.003"}]}
            ]
        }"#,
        1700000020,
    );
    assert!(context_ignored.is_empty());

    let active_ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"activeAssetCtx",
            "data":{"coin":"HYPE","time":1700000030,"ctx":{"markPx":"107.35","oraclePx":"107.30","funding":"0.0001"}}
        }"#,
        1700000031,
    );
    assert!(
        active_ignored.is_empty(),
        "HYPE activeAssetCtx should produce and apply a normalized event"
    );
    let active_hype = ingest_json(
        &mut runtime,
        r#"{
            "channel":"activeAssetCtx",
            "data":{"coin":"HYPE","time":1700000032,"ctx":{"markPx":"107.35","oraclePx":"107.30","funding":"0.0001"}}
        }"#,
        1700000033,
    );
    assert!(active_hype.is_empty());

    let book_ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"l2Book",
            "data":{"coin":"xyz:BTC","time":1700000040,"sequence":7,"levels":[[{"px":"123.0","sz":"2.5","n":1}],[{"px":"124.0","sz":"1.5","n":2}]]}
        }"#,
        1700000041,
    );
    assert!(book_ignored.is_empty());

    let trade_ignored = ingest_json(
        &mut runtime,
        r#"{
            "channel":"trades",
            "data":[
                {"coin":"flx:ETH","px":"55.4","sz":"0.7","side":"A","time":1700000050,"tid":"trade-1"},
                {"coin":"flx:ETH","px":"55.6","sz":"0.3","side":"B","time":1700000051,"tid":"trade-2"},
                {"coin":"UNKNOWN","px":"1.0","sz":"1.0","side":"B","time":1700000052}
            ]
        }"#,
        1700000053,
    );
    assert_eq!(trade_ignored.len(), 1);
    assert_eq!(trade_ignored[0].coin.as_deref(), Some("UNKNOWN"));

    let hype = MarketKey::hype_perp();
    let spot = MarketKey::hype_spot(107);
    let xyz_btc = MarketKey::hip3_perp("xyz", "BTC");
    let flx_eth = MarketKey::hip3_perp("flx", "ETH");
    assert_eq!(registry.len(), 4);
    assert_eq!(
        runtime.core().mid(&hype).expect("HYPE mid"),
        hip3_types::Price::new(10725, 2)
    );
    assert_eq!(
        runtime.core().mid(&spot).expect("spot mid"),
        hip3_types::Price::new(10730, 2)
    );
    assert_eq!(
        runtime.core().mid(&xyz_btc).expect("HIP-3 BTC mid"),
        hip3_types::Price::new(1234, 1)
    );
    assert_eq!(
        runtime.core().mid(&flx_eth).expect("HIP-3 ETH mid"),
        hip3_types::Price::new(555, 1)
    );
    assert_eq!(
        runtime
            .core()
            .asset_context(&hype)
            .and_then(|ctx| ctx.mark_price),
        Some(hip3_types::Price::new(10735, 2))
    );
    assert_eq!(
        runtime
            .core()
            .asset_context(&spot)
            .and_then(|ctx| ctx.mark_price),
        None,
        "spot AssetContext remains absent because activeAssetCtx is perpetual-only",
    );
    assert_eq!(
        runtime
            .core()
            .asset_context(&xyz_btc)
            .and_then(|ctx| ctx.mark_price),
        Some(hip3_types::Price::new(12330, 2))
    );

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
    assert_eq!(
        health.unknown_market_events, 0,
        "unknown symbols are ignored before core application"
    );
    assert_eq!(health.book_count, 1);
    assert_eq!(health.trade_count, 2);
    assert!(health.event_count >= 9);
    assert_eq!(runtime.core().latest_received_at_ms(), Some(1700000053));
    assert!(
        queue.stats().len >= 1,
        "journal queue accepted normalized events"
    );
    assert!(runtime.metadata().is_some());
}

#[test]
fn malformed_numeric_payload_is_typed_and_unknown_market_is_reported() {
    let snapshot = fixture_snapshot();
    let registry = snapshot.registry.clone();
    let bad_frame = decode_frame(
        r#"{"channel":"l2Book","data":{"coin":"xyz:BTC","sequence":1,"levels":[[{"px":"not-a-number","sz":"1"}],[]]}}"#,
    )
    .expect("decoder retains malformed numeric strings for normalizer");
    let error =
        normalize_frame(bad_frame, &registry, 20).expect_err("bad numeric payload must fail");
    assert!(matches!(
        error,
        NormalizeError::Malformed { channel, coin, .. } if channel == "l2Book" && coin == "BTC"
    ));

    let unknown_frame =
        decode_frame(r#"{"channel":"allMids","data":{"mids":{"missing:COIN":"1.0"}}}"#)
            .expect("unknown coin frame should decode");
    let normalized =
        normalize_frame(unknown_frame, &registry, 21).expect("unknown coin is not malformed");
    assert_eq!(normalized.len(), 1);
    assert!(matches!(
        &normalized[0],
        Normalized::Ignored(value) if value.channel == "allMids" && value.coin.as_deref() == Some("missing:COIN")
    ));
}

#[tokio::test]
async fn journal_writer_sink_accepts_normalized_event_without_waiting_for_disk() {
    let snapshot = fixture_snapshot();
    let root = std::env::temp_dir().join(format!("hip3-feed-runtime-{}", std::process::id()));
    let config = JournalConfig {
        queue_capacity: 4,
        ..JournalConfig::default()
    };
    let writer = Arc::new(
        JournalWriter::open_with_config(&root, config)
            .await
            .expect("fixture journal writer should open"),
    );
    let mut runtime = FeedRuntime::new(snapshot)
        .expect("runtime fixture should construct")
        .with_journal_writer(Arc::clone(&writer));
    let normalized = normalize_frame(
        decode_frame(r#"{"channel":"allMids","data":{"mids":{"HYPE":"107.25"},"time":1}}"#)
            .expect("mid fixture should decode"),
        runtime.registry(),
        2,
    )
    .expect("mid fixture should normalize");
    let event = normalized
        .into_iter()
        .find_map(|item| item.event().cloned())
        .expect("mid fixture should produce an event");
    let result = runtime
        .ingest(event)
        .expect("journal-backed ingest should succeed");
    assert!(result.journal.is_enqueued());
    assert!(writer.stats().enqueued >= 1);
    drop(runtime);
    let writer = match Arc::try_unwrap(writer) {
        Ok(writer) => writer,
        Err(_) => panic!("runtime should release its journal writer before shutdown"),
    };
    let stats = writer
        .shutdown()
        .await
        .expect("journal writer should drain");
    assert!(stats.written >= 1);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn protocol_named_messagepack_round_trips_and_rejects_unsupported_subscription() {
    let snapshot = fixture_snapshot();
    let registry = snapshot.registry;
    let market = MarketKey::hip3_perp("xyz", "BTC");
    let request = FeedRequestEnvelope::new(42, FeedRequest::get_book(market.clone()));
    let request_bytes = hip3_feed::encode_named(&request).expect("request should encode");
    let decoded_request: FeedRequestEnvelope =
        decode(&request_bytes[4..]).expect("request payload should decode");
    assert_eq!(decoded_request, request);
    assert!(decoded_request.validate(&registry).is_ok());

    let response = FeedResponseEnvelope::new(
        42,
        FeedResponse::subscribed(SubscriptionKey::market(market, FeedChannel::Trades)),
    );
    let response_bytes = hip3_feed::encode_named(&response).expect("response should encode");
    let decoded_response: FeedResponseEnvelope =
        decode(&response_bytes[4..]).expect("response payload should decode");
    assert_eq!(decoded_response, response);

    let unsupported = SubscriptionKey::global(FeedChannel::AllMids {
        dex: Some("missing-dex".to_owned()),
    });
    let error = FeedRequest::subscribe(unsupported)
        .validate(&registry)
        .expect_err("unsupported DEX subscription must be rejected");
    assert!(matches!(
        error,
        hip3_feed::RequestValidationError::UnsupportedMarket(_)
    ));
}

#[test]
fn complete_discovery_partitions_exact_channels_into_disjoint_slots() {
    let desired =
        hip3_types::SubscriptionState::from_complete_registry(&fixture_snapshot().registry)
            .desired()
            .clone();
    let (global, market) = partition_subscriptions(&desired);

    assert_eq!(desired.len(), 15);
    assert_eq!(global.len(), 4);
    assert_eq!(market.len(), 11);
    assert!(global.iter().all(|key| key.market.is_none()));
    assert!(market.iter().all(|key| key.market.is_some()));
    assert!(global.is_disjoint(&market));
    assert_eq!(
        global
            .union(&market)
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        desired
    );
}
