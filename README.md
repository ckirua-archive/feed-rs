# feed-rs

Private Rust workspace for public market-data feeds.

One repository, **four small venue processes**—not one mega-process:

| Venue | Binary | Feed TCP | Health HTTP | ClickHouse DB | Env prefix |
|-------|--------|----------|-------------|---------------|------------|
| Hyperliquid HIP-3 | `hip3-feed` | `6002` | `6003` | `hyperliquid` | `HL_` |
| Deribit BTC | `deribit-feed` | `6103` | `6104` | `deribit_btc` | `DERIBIT_` |
| Kraken EU | `kraken-feed` | `6203` | `6204` | `kraken_eu` | `KRAKEN_` |
| OKX public | `okx-feed` | `6303` | `6304` | `okx` | `OKX_` |

Each feed discovers its supported public market universe, ingests upstream
WebSocket/REST data, normalizes it into venue-local `FeedEvent` values, and
serves length-prefixed MessagePack events over TCP. Health, readiness, and
metrics are exposed over HTTP.

## Architecture

Shared infrastructure crates provide the boring-but-important pieces:

- `feed-journal` — framed MessagePack journaling, replay, cursors, and bounded
  queues.
- `feed-tcp` — TCP framing and server utilities.
- `feed-health` — health/readiness/metrics HTTP support.
- `feed-clickhouse` — shared ClickHouse HTTP insertion support.

Venue crates keep codecs, `MarketKey`, registries, subscriptions, and
`FeedEvent` shapes local:

```text
crates/
  feed-journal/ feed-tcp/ feed-health/ feed-clickhouse/
  hip3-types/ hip3-feed/ hip3-feed-ws/ hip3-journal/ hip3-clickhouse/
  deribit-types/ deribit-feed/ deribit-feed-ws/ deribit-journal/ deribit-clickhouse/
  kraken-types/ kraken-feed/ kraken-feed-ws/ kraken-journal/ kraken-clickhouse/
deploy/
  hip3/ deribit/ kraken/
docs/
```

Runtime defaults are deliberately safe:

- Live upstream connectivity is disabled unless `*_FEED_LIVE=true`.
- Readiness stays false until discovery and required subscriptions succeed.
- WebSocket failures use bounded reconnect/backoff behavior.
- Journal-first persistence keeps accepted events durable before optional
  ClickHouse fanout.
- ClickHouse is optional, bounded, and isolated per venue/database.
- The feeds expose public market data only; they do not submit orders or use
  private account APIs.

## Build and test

```sh
cargo build --workspace
cargo test --workspace
```

Safe smoke runs without live upstream:

```sh
HL_FEED_LIVE=false cargo run -p hip3-feed
DERIBIT_FEED_LIVE=false cargo run -p deribit-feed
KRAKEN_FEED_LIVE=false cargo run -p kraken-feed
```

Useful focused checks:

```sh
cargo test -p hip3-feed-ws --test session_behavior
cargo test -p hip3-feed --test runtime_integration
cargo test -p deribit-feed --test runtime_integration
cargo test -p kraken-feed --test faults
```

## Deployment

The repository includes systemd units, environment examples, Prometheus
configuration, alert rules, ClickHouse schemas, and operational notes:

- [`deploy/`](deploy/) — per-venue service and monitoring artifacts.
- [`docs/DEPLOY.md`](docs/DEPLOY.md) — ports, databases, prefixes, and deploy
  isolation.
- [`docs/hip3/`](docs/hip3/), [`docs/deribit/`](docs/deribit/), and
  [`docs/kraken/`](docs/kraken/) — venue runtime and operations.
- [`docs/MIGRATION.md`](docs/MIGRATION.md) — imported source revisions and
  production cutover procedure.

The code migration into this workspace is complete. Live systemd cutover is a
separate, one-venue-at-a-time operational follow-up; do not edit live units as
part of the repository merge.
