use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use hip3_feed_ws::decode_frame;
use std::fmt::Write;

const ALL_MIDS: &str = r#"{"channel":"allMids","data":{"mids":{"BTC":"117245.5","ETH":"4278.75","HYPE":"47.321","SOL":"182.43","@107":"1.0042"},"time":1720000000123}}"#;

const TRADES: &str = r#"{"channel":"trades","data":[{"coin":"HYPE","side":"B","px":"47.321","sz":"12.50","hash":"0x1234567890abcdef","time":1720000000123,"tid":1114812386844916,"users":["0x1111111111111111111111111111111111111111","0x2222222222222222222222222222222222222222"]},{"coin":"HYPE","side":"A","px":"47.320","sz":"0.75","hash":"0xabcdef1234567890","time":1720000000124,"tid":"1114812386844917"},{"coin":"HYPE","side":"B","px":"47.325","sz":"31.125","hash":"0x3141592653589793","time":1720000000125,"tid":"1114812386844918"}]}"#;

const SMALL_BOOK: &str = r#"{"channel":"l2Book","data":{"coin":"HYPE","time":1720000000123,"levels":[[{"px":"47.320","sz":"12.50","n":4},{"px":"47.315","sz":"8.75","n":3},{"px":"47.310","sz":"31.00","n":6},{"px":"47.300","sz":"5.25","n":2}],[{"px":"47.325","sz":"4.50","n":2},{"px":"47.330","sz":"18.25","n":5},{"px":"47.340","sz":"7.00","n":3},{"px":"47.350","sz":"26.75","n":7}]]}}"#;

fn large_book(levels_per_side: usize) -> String {
    let mut payload = String::with_capacity(levels_per_side * 96);
    payload.push_str(
        r#"{"channel":"l2Book","data":{"coin":"HYPE","time":1720000000123,"sequence":84217,"levels":[["#,
    );

    for level in 0..levels_per_side {
        if level != 0 {
            payload.push(',');
        }
        write!(
            payload,
            "{{\"px\":\"46.{:03}\",\"sz\":\"{}.{:04}\",\"n\":{}}}",
            999 - level,
            1 + level % 97,
            (level * 37) % 10_000,
            1 + level % 12
        )
        .expect("writing JSON to a String cannot fail");
    }

    payload.push_str("],[");
    for level in 0..levels_per_side {
        if level != 0 {
            payload.push(',');
        }
        write!(
            payload,
            "{{\"px\":\"47.{:03}\",\"sz\":\"{}.{:04}\",\"n\":{}}}",
            level,
            1 + (level * 3) % 101,
            (level * 53) % 10_000,
            1 + level % 12
        )
        .expect("writing JSON to a String cannot fail");
    }
    payload.push_str("]]}}");
    payload
}

fn ingestion(c: &mut Criterion) {
    let large_book = large_book(256);
    let mut group = c.benchmark_group("decode");

    group.throughput(Throughput::Bytes(ALL_MIDS.len() as u64));
    group.bench_function("mids", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(ALL_MIDS)).expect("allMids benchmark payload must decode"),
            )
        });
    });

    group.throughput(Throughput::Bytes(TRADES.len() as u64));
    group.bench_function("trades", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(TRADES)).expect("trades benchmark payload must decode"),
            )
        });
    });

    group.throughput(Throughput::Bytes(SMALL_BOOK.len() as u64));
    group.bench_function("book-small", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(SMALL_BOOK))
                    .expect("small l2Book benchmark payload must decode"),
            )
        });
    });

    group.throughput(Throughput::Bytes(large_book.len() as u64));
    group.bench_function("book-large", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(large_book.as_str()))
                    .expect("large l2Book benchmark payload must decode"),
            )
        });
    });

    group.finish();
}

criterion_group!(benches, ingestion);
criterion_main!(benches);
