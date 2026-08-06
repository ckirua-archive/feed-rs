#[path = "../src/ingest.rs"]
mod ingest;

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use ingest::{encode_event, parse_text};
use serde_json::json;

const RECEIVED_AT_MS: u64 = 1_700_000_000_123;

fn book_payload(channel: &str, depth: usize) -> String {
    let bids = (0..depth)
        .map(|level| {
            json!([
                format!("{:.1}", 64_123.4 - level as f64 * 0.1),
                format!("{}", 10 + level),
                "0",
                format!("{}", 1 + level % 7)
            ])
        })
        .collect::<Vec<_>>();
    let asks = (0..depth)
        .map(|level| {
            json!([
                format!("{:.1}", 64_123.5 + level as f64 * 0.1),
                format!("{}", 12 + level),
                "0",
                format!("{}", 1 + level % 5)
            ])
        })
        .collect::<Vec<_>>();

    json!({
        "arg": {"channel": channel, "instId": "BTC-USDT"},
        "action": "snapshot",
        "data": [{
            "asks": asks,
            "bids": bids,
            "ts": "1700000000000",
            "checksum": -855196043,
            "seqId": 123456789
        }]
    })
    .to_string()
}

fn ticker_payload() -> String {
    r#"{"arg":{"channel":"tickers","instId":"BTC-USDT"},"data":[{"instType":"SPOT","instId":"BTC-USDT","last":"64123.4","lastSz":"0.0021","askPx":"64123.5","askSz":"12.4","bidPx":"64123.4","bidSz":"8.7","open24h":"63210.1","high24h":"64987.6","low24h":"62754.3","volCcy24h":"18234.5","vol24h":"1156123456.7","sodUtc0":"63881.2","sodUtc8":"64001.8","ts":"1700000000000"}]}"#.to_owned()
}

fn trades_payload() -> String {
    r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"991000001","px":"64123.4","sz":"0.0021","side":"buy","ts":"1700000000000","count":"1"},{"instId":"BTC-USDT","tradeId":"991000002","px":"64123.5","sz":"0.081","side":"buy","ts":"1700000000001","count":"2"},{"instId":"BTC-USDT","tradeId":"991000003","px":"64123.3","sz":"0.42","side":"sell","ts":"1700000000002","count":"1"},{"instId":"BTC-USDT","tradeId":"991000004","px":"64123.2","sz":"1.25","side":"sell","ts":"1700000000003","count":"3"}]}"#.to_owned()
}

fn ingestion(c: &mut Criterion) {
    let cases = [
        ("ticker", ticker_payload()),
        ("trades", trades_payload()),
        ("books5", book_payload("books5", 5)),
        ("books", book_payload("books", 100)),
    ];
    let mut group = c.benchmark_group("ingestion");

    for (id, payload) in cases {
        group.throughput(Throughput::Bytes(payload.len() as u64));
        group.bench_function(id, |b| {
            b.iter(|| {
                let event = parse_text(black_box(payload.as_str()), black_box(RECEIVED_AT_MS))
                    .expect("representative OKX payload parses");
                black_box(event.received_at);
                black_box(
                    encode_event(black_box(&event))
                        .expect("parsed OKX event encodes as MessagePack"),
                )
            });
        });
    }

    group.finish();
}

criterion_group!(benches, ingestion);
criterion_main!(benches);
