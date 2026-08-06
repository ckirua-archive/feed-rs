use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use kraken_feed::{normalize_spot, FeedCore, FeedServer};
use kraken_types::RegistrySnapshot;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::RwLock;

const RECEIVED_AT_MS: u64 = 1_735_689_600_000;

fn ticker_payload() -> Value {
    json!({
        "channel": "ticker",
        "symbol": "BTC/USD",
        "data": {
            "bid": "95432.10",
            "ask": "95432.20",
            "last": "95432.15",
            "volume": "1834.8721",
            "timestamp": 1_735_689_599_950_u64
        }
    })
}

fn trades_payload() -> Value {
    json!({
        "channel": "trade",
        "symbol": "BTC/USD",
        "data": [
            {
                "trade_id": "781245001",
                "price": "95432.10",
                "qty": "0.015",
                "side": "buy",
                "timestamp_ms": 1_735_689_599_901_u64
            },
            {
                "trade_id": "781245002",
                "price": "95432.20",
                "qty": "0.125",
                "side": "sell",
                "timestamp_ms": 1_735_689_599_917_u64
            },
            {
                "trade_id": "781245003",
                "price": "95432.20",
                "qty": "0.042",
                "side": "buy",
                "timestamp_ms": 1_735_689_599_928_u64
            },
            {
                "trade_id": "781245004",
                "price": "95432.30",
                "qty": "0.250",
                "side": "buy",
                "timestamp_ms": 1_735_689_599_944_u64
            }
        ]
    })
}

fn book_payload(depth: usize) -> Value {
    let bids = (0..depth)
        .map(|index| {
            json!([
                format!("{:.1}", 95_432.1 - index as f64 * 0.1),
                format!("{:.5}", 0.01 + index as f64 * 0.00001)
            ])
        })
        .collect::<Vec<_>>();
    let asks = (0..depth)
        .map(|index| {
            json!([
                format!("{:.1}", 95_432.2 + index as f64 * 0.1),
                format!("{:.5}", 0.01 + index as f64 * 0.00001)
            ])
        })
        .collect::<Vec<_>>();

    json!({
        "channel": "book",
        "symbol": "BTC/USD",
        "data": {
            "bids": bids,
            "asks": asks,
            "sequence": 9_834_771_u64,
            "timestamp_ms": 1_735_689_599_975_u64
        }
    })
}

fn ingestion(c: &mut Criterion) {
    let ticker = ticker_payload();
    let trades = trades_payload();
    let small_book = book_payload(10);
    let large_book = book_payload(1_000);

    let mut normalization = c.benchmark_group("norm");
    normalization.throughput(Throughput::Elements(1));
    normalization.bench_function("ticker", |b| {
        b.iter(|| {
            black_box(
                normalize_spot(black_box(&ticker), RECEIVED_AT_MS)
                    .expect("representative ticker normalizes"),
            )
        })
    });

    normalization.throughput(Throughput::Elements(4));
    normalization.bench_function("trades", |b| {
        b.iter(|| {
            black_box(
                normalize_spot(black_box(&trades), RECEIVED_AT_MS)
                    .expect("representative trades normalize"),
            )
        })
    });

    normalization.throughput(Throughput::Elements(20));
    normalization.bench_function("book10", |b| {
        b.iter(|| {
            black_box(
                normalize_spot(black_box(&small_book), RECEIVED_AT_MS)
                    .expect("representative small book normalizes"),
            )
        })
    });

    normalization.throughput(Throughput::Elements(2_000));
    normalization.bench_function("book1k", |b| {
        b.iter(|| {
            black_box(
                normalize_spot(black_box(&large_book), RECEIVED_AT_MS)
                    .expect("representative large book normalizes"),
            )
        })
    });
    normalization.finish();

    let publication = normalize_spot(&small_book, RECEIVED_AT_MS)
        .expect("publication event normalizes before measurement");
    let encoded_len = rmp_serde::to_vec_named(&publication)
        .expect("publication event encodes before measurement")
        .len() as u64;
    let core = FeedCore::new(RegistrySnapshot::default()).expect("empty registry is valid");
    let server = FeedServer::new(Arc::new(RwLock::new(core)));

    let mut fanout = c.benchmark_group("fanout");
    fanout.throughput(Throughput::Bytes(encoded_len));
    fanout.bench_function("one", |b| {
        b.iter_batched(
            || publication.clone(),
            |event| server.publish(black_box(event)),
            criterion::BatchSize::SmallInput,
        )
    });
    fanout.finish();
}

criterion_group!(benches, ingestion);
criterion_main!(benches);
