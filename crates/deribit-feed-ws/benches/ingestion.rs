use std::fmt::Write as _;

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use deribit_feed_ws::decode_frame;

const TICKER: &str = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"ticker.BTC-PERPETUAL.100ms","data":{"timestamp":1700000000123,"instrument_name":"BTC-PERPETUAL","best_bid_price":64999.5,"best_ask_price":65000.0,"last_price":64999.5,"mark_price":64998.75,"index_price":64990.25,"funding_8h":0.000125,"open_interest":17432.5}}}"#;

const TRADES: &str = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1700000000123,"instrument_name":"BTC-PERPETUAL","trade_id":"BTC-100000001","price":64999.5,"amount":0.25,"direction":"buy"},{"timestamp":1700000000124,"instrument_name":"BTC-PERPETUAL","trade_id":"BTC-100000002","price":65000.0,"amount":1.5,"direction":"sell"},{"timestamp":1700000000125,"instrument_name":"BTC-PERPETUAL","trade_id":"BTC-100000003","price":64999.0,"amount":0.75,"direction":"buy"},{"timestamp":1700000000126,"instrument_name":"BTC-PERPETUAL","trade_id":"BTC-100000004","price":65000.5,"amount":2.0,"direction":"sell"}]}}"#;

const SMALL_BOOK: &str = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL.none.10.100ms","data":{"timestamp":1700000000123,"change_id":987654321,"bids":[[64999.5,3.25],[64999.0,1.5],[64998.5,8.0],[64998.0,2.75],[64997.5,5.5]],"asks":[[65000.0,2.0],[65000.5,4.25],[65001.0,1.75],[65001.5,6.5],[65002.0,3.0]]}}}"#;

const RPC_ACK: &str = r#"{"jsonrpc":"2.0","id":42,"result":["ticker.BTC-PERPETUAL.100ms","trades.BTC-PERPETUAL.100ms","book.BTC-PERPETUAL.none.10.100ms"]}"#;

fn large_book_frame(levels_per_side: usize) -> String {
    let mut frame = String::with_capacity(256 + levels_per_side * 32);
    frame.push_str(
        r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL.none.10.100ms","data":{"timestamp":1700000000123,"change_id":987654321,"bids":["#,
    );

    for level in 0..levels_per_side {
        if level != 0 {
            frame.push(',');
        }
        write!(frame, "[{},{}]", 65_000 - level, level % 25 + 1)
            .expect("writing JSON into a String cannot fail");
    }

    frame.push_str(r#"],"asks":["#);
    for level in 0..levels_per_side {
        if level != 0 {
            frame.push(',');
        }
        write!(frame, "[{},{}]", 65_001 + level, level % 25 + 1)
            .expect("writing JSON into a String cannot fail");
    }
    frame.push_str("]}}}");
    frame
}

fn ingestion(c: &mut Criterion) {
    let large_book = large_book_frame(1_000);
    let mut group = c.benchmark_group("ingestion");

    group.throughput(Throughput::Bytes(TICKER.len() as u64));
    group.bench_function("ticker", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(TICKER)).expect("representative ticker frame must decode"),
            )
        })
    });

    group.throughput(Throughput::Bytes(TRADES.len() as u64));
    group.bench_function("trades", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(TRADES)).expect("representative trades frame must decode"),
            )
        })
    });

    group.throughput(Throughput::Bytes(SMALL_BOOK.len() as u64));
    group.bench_function("book_small", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(SMALL_BOOK))
                    .expect("representative small book frame must decode"),
            )
        })
    });

    group.throughput(Throughput::Bytes(large_book.len() as u64));
    group.bench_function("book_large", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(large_book.as_str()))
                    .expect("representative large book frame must decode"),
            )
        })
    });

    group.throughput(Throughput::Bytes(RPC_ACK.len() as u64));
    group.bench_function("rpc_ack", |b| {
        b.iter(|| {
            black_box(
                decode_frame(black_box(RPC_ACK))
                    .expect("representative RPC acknowledgement must decode"),
            )
        })
    });

    group.finish();
}

criterion_group!(benches, ingestion);
criterion_main!(benches);
