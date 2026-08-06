# feed-rs

Private Rust workspace for public market-data feeds.

One repository, **seven small venue processes**—not one mega-process:

| Venue | Binary | Feed TCP | Health HTTP | ClickHouse DB | Env prefix |
|-------|--------|----------|-------------|---------------|------------|
| Hyperliquid HIP-3 | `hip3-feed` | `6002` | `6003` | `hyperliquid` | `HL_` |
| Deribit BTC | `deribit-feed` | `6103` | `6104` | `deribit_btc` | `DERIBIT_` |
| Kraken EU | `kraken-feed` | `6203` | `6204` | `kraken_eu` | `KRAKEN_` |
| OKX public | `okx-feed` | `6303` | `6304` | `okx` | `OKX_` |
| Binance public | `binance-feed` | `6403` | `6404` | `binance` | `BINANCE_` |
| Bybit v5 public | `bybit-feed` | `6503` | `6504` | `bybit` | `BYBIT_` |
| Lighter DEX | `lighter-feed` | `6603` | `6604` | `lighter` | `LIGHTER_` |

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
- `feed-parquet` — one-shot journal replay into durable, immutable local
  Parquet parts with independent per-source cursors, verified S3-compatible
  synchronization, pressure-based retention, closed-journal reclaim, and
  persistent metrics.

Venue crates keep codecs, `MarketKey`, registries, subscriptions, and
`FeedEvent` shapes local:

```text
crates/
  feed-journal/ feed-tcp/ feed-health/ feed-clickhouse/ feed-parquet/
  hip3-types/ hip3-feed/ hip3-feed-ws/ hip3-journal/ hip3-clickhouse/
  deribit-types/ deribit-feed/ deribit-feed-ws/ deribit-journal/ deribit-clickhouse/
  kraken-types/ kraken-feed/ kraken-feed-ws/ kraken-journal/ kraken-clickhouse/
  okx-feed/
  binance-types/ binance-feed/ binance-feed-ws/
  bybit-types/ bybit-feed/ bybit-feed-ws/
  lighter-types/ lighter-feed/ lighter-feed-ws/
deploy/
  feed-archive/ hip3/ deribit/ kraken/ okx/ binance/ bybit/ lighter/
  ops/ prometheus/
docs/
scripts/ops/
```

Runtime defaults are deliberately safe:

- Live upstream connectivity is disabled unless `*_FEED_LIVE=true`.
- Readiness stays false until discovery and required subscriptions succeed.
- WebSocket failures use bounded reconnect/backoff behavior.
- Journal-first persistence keeps accepted events durable before optional
  ClickHouse fanout.
- ClickHouse is optional, bounded, and isolated per venue/database (feed DBs
  only).
- The feeds expose public market data only; they do not submit orders or use
  private account APIs.

## Commands

The seven long-running feed binaries ingest their respective venues:

```sh
cargo run -p hip3-feed
cargo run -p deribit-feed
cargo run -p kraken-feed
cargo run -p okx-feed
cargo run -p binance-feed
cargo run -p bybit-feed
cargo run -p lighter-feed
```

`feed-archive` is the synchronous, one-shot journal-to-Parquet command. It
replays the currently complete journal tail and exits; it is not a daemon. Its
optional metrics file contains run-only series and must be distinct per venue.
`feed-archive-lifecycle` supplies separate one-shot verified S3 sync, local-part
retention, closed-journal reclaim, and inventory/capacity-metrics commands; its
metrics file is distinct from every venue run file.

```text
feed-archive <hip3|deribit|kraken|okx|binance|bybit|lighter> \
  --journal <path> --archive <path> --cursor-dir <path> \
  [--batch-size N] [--compression-level N] [--row-group-size N] \
  [--stream NAME] [--metrics-file PATH]

feed-archive-lifecycle target-id \
  --endpoint HTTPS_URL --region REGION --bucket BUCKET \
  [--prefix PREFIX] [--path-style true|false]

feed-archive-lifecycle sync-s3 \
  --archive PATH --endpoint HTTPS_URL --region REGION --bucket BUCKET \
  [--prefix PREFIX] [--path-style true|false] \
  [--expected-target-id ID] \
  [--max-object-bytes N] [--max-objects N] [--max-bytes N]

feed-archive-lifecycle retain \
  --archive PATH --cursor-dir PATH --target-id ID --grace-days N \
  --start-free-bytes N --target-free-bytes N \
  --max-delete-bytes N --max-delete-files N [--dry-run]

feed-archive-lifecycle retain-journals \
  --archive PATH --cursor-dir PATH --target-id ID \
  --venue-root PATH [--venue-root PATH ...] \
  --min-age-days N --max-delete-bytes N --max-delete-trees N \
  [--rotate-lock PATH] [--dry-run]

feed-archive-lifecycle metrics \
  --archive PATH --output PATH [--target-id ID ...] \
  [--history-days N] [--reserve-ratio FLOAT]
```

Derive the destination ID with the network-free `target-id` command and pass it
back to `sync-s3` as `--expected-target-id`; regenerate it whenever endpoint,
region, bucket, prefix, or path-style changes. AWS credentials come only from
the standard provider chain. S3 uploads use conditional single PUTs and full
SHA-256 verification, never multipart or overwrite. Retention applies only to
verified local Parquet parts; closed journal trees are reclaimed separately
after S3 inventory is clean. Live journals under `…/journal/` are never deleted
by lifecycle commands.

Start with [`docs/ARCHIVE_QUICKSTART.md`](docs/ARCHIVE_QUICKSTART.md) for the
clear operational summary, rollout order, and copy-paste commands. See
[`docs/ARCHIVE.md`](docs/ARCHIVE.md) for the complete failure semantics,
inventory and cursor contracts, retention recovery, and native Parquet checks.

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
BINANCE_FEED_LIVE=false cargo run -p binance-feed
BYBIT_FEED_LIVE=false cargo run -p bybit-feed
LIGHTER_FEED_LIVE=false cargo run -p lighter-feed
```

Useful focused checks:

```sh
cargo test -p hip3-feed-ws --test session_behavior
cargo test -p hip3-feed --test runtime_integration
cargo test -p deribit-feed --test runtime_integration
cargo test -p kraken-feed --test faults
cargo test -p binance-feed
cargo test -p bybit-feed
cargo test -p lighter-feed
```

## Deployment

Hands-off production runbook (seven feeds, archive timers, heal, Prometheus,
ClickHouse feed-DB isolation):

- [`docs/DEPLOY.md`](docs/DEPLOY.md) — **start here** for operators.
- [`docs/PROD_CHECKLIST.md`](docs/PROD_CHECKLIST.md) — daily/weekly checks.
- [`deploy/`](deploy/) — systemd units, env examples, Prometheus, archive.
- [`scripts/ops/README.md`](scripts/ops/README.md) — feed-watchdog-heal contract.
- Venue STATUS: [`docs/hip3/`](docs/hip3/), [`docs/deribit/`](docs/deribit/),
  [`docs/kraken/`](docs/kraken/), [`docs/okx/`](docs/okx/),
  [`docs/binance/`](docs/binance/), [`docs/bybit/`](docs/bybit/),
  [`docs/lighter/`](docs/lighter/).
- [`docs/ARCHIVE_QUICKSTART.md`](docs/ARCHIVE_QUICKSTART.md) /
  [`docs/ARCHIVE.md`](docs/ARCHIVE.md) — Parquet + S3 + reclaim.
- [`docs/MIGRATION.md`](docs/MIGRATION.md) — imported source revisions.
