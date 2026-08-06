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
- `feed-parquet` — one-shot journal replay into durable, immutable local
  Parquet parts with independent per-source cursors, verified S3-compatible
  synchronization, pressure-based retention, and persistent metrics.

Venue crates keep codecs, `MarketKey`, registries, subscriptions, and
`FeedEvent` shapes local:

```text
crates/
  feed-journal/ feed-tcp/ feed-health/ feed-clickhouse/ feed-parquet/
  hip3-types/ hip3-feed/ hip3-feed-ws/ hip3-journal/ hip3-clickhouse/
  deribit-types/ deribit-feed/ deribit-feed-ws/ deribit-journal/ deribit-clickhouse/
  kraken-types/ kraken-feed/ kraken-feed-ws/ kraken-journal/ kraken-clickhouse/
deploy/
  feed-archive/ hip3/ deribit/ kraken/ okx/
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

## Commands

The four long-running feed binaries ingest their respective venues:

```sh
cargo run -p hip3-feed
cargo run -p deribit-feed
cargo run -p kraken-feed
cargo run -p okx-feed
```

`feed-archive` is the synchronous, one-shot journal-to-Parquet command. It
replays the currently complete journal tail and exits; it is not a daemon. Its
optional metrics file contains run-only series and must be distinct per venue.
`feed-archive-lifecycle` supplies separate one-shot verified S3 sync, local-part
retention, and inventory/capacity-metrics commands; its metrics file is distinct
from every venue run file.

```text
feed-archive <hip3|deribit|kraken|okx> \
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

feed-archive-lifecycle metrics \
  --archive PATH --output PATH [--target-id ID ...] \
  [--history-days N] [--reserve-ratio FLOAT]
```

Derive the destination ID with the network-free `target-id` command and pass it
back to `sync-s3` as `--expected-target-id`; regenerate it whenever endpoint,
region, bucket, prefix, or path-style changes. AWS credentials come only from
the standard provider chain, including environment/shared files, web identity,
ECS/EC2 roles, `credential_process`, and IAM Identity Center (SSO) profiles;
there are no credential command flags. S3 uploads use conditional single PUTs
and full SHA-256 verification, never multipart or overwrite. Every AWS request
has a fixed 15-minute total budget. After a fallback GET returns headers,
consuming and hashing its complete streamed body has a separate fixed 15-minute
total budget. Any timeout is ambiguous/unknown, not a content mismatch: the
command retains local data, records neither verification nor conflict, and
fails so a later run can retry. Retention applies only to verified local Parquet
parts; journal deletion remains manual and out of scope. Before its first
quarantine rename, retention revalidates current
safety; an exact already-quarantined durable delete intent is completed.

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

- [`deploy/`](deploy/) — service and monitoring artifacts.
- [`docs/DEPLOY.md`](docs/DEPLOY.md) — ports, databases, prefixes, and deploy
  isolation.
- [`docs/hip3/`](docs/hip3/), [`docs/deribit/`](docs/deribit/), and
  [`docs/kraken/`](docs/kraken/) — venue runtime and operations.
- [`docs/ARCHIVE_QUICKSTART.md`](docs/ARCHIVE_QUICKSTART.md) — practical setup,
  S3 canary, metrics, capacity planning, retention, and troubleshooting guide.
- [`docs/ARCHIVE.md`](docs/ARCHIVE.md) — exact one-shot Parquet archive,
  verified S3 sync, retention, metrics, first-run, and rollback operations,
  including production deployment guidance.
- [`deploy/feed-archive/`](deploy/feed-archive/) — production
  [`environment`](deploy/feed-archive/feed-archive-lifecycle.env.example),
  [`one-shot service`](deploy/feed-archive/feed-archive-maintenance.service),
  [`timer`](deploy/feed-archive/feed-archive-maintenance.timer),
  [`node-exporter textfile drop-in`](deploy/feed-archive/node-exporter-textfile.conf),
  and [`70/80/90% Prometheus alerts`](deploy/feed-archive/archive-alerts.yml).
- [`docs/MIGRATION.md`](docs/MIGRATION.md) — imported source revisions and
  production cutover procedure.

The code migration into this workspace is complete. Live systemd cutover is a
separate, one-venue-at-a-time operational follow-up; do not edit live units as
part of the repository merge.
