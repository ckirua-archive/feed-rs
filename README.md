# feed-rs

Private multi-binary Cargo workspace for public market-data feeds.

One repository, **three separate venue processes** (not one mega-process):

| Binary | Feed TCP | Health | ClickHouse DB | Env prefix | Unit |
|--------|----------|--------|---------------|------------|------|
| `hip3-feed` | `6002` | `6003` | `hyperliquid` | `HL_` | `hip3-feed.service` |
| `deribit-feed` | `6103` | `6104` | `deribit_btc` | `DERIBIT_` | `deribit-feed.service` |
| `kraken-feed` | `6203` | `6204` | `kraken_eu` | `KRAKEN_` | `kraken-feed.service` |

Shared infrastructure crates (`feed-journal`, `feed-tcp`, `feed-health`, `feed-clickhouse`) hold framing, journaling, health HTTP, and the ClickHouse writer loop. Venue codecs, `MarketKey`, and `FeedEvent` shapes stay venue-local.

## Build and test

```sh
cargo test --workspace
```

Smoke without live upstream:

```sh
HL_FEED_LIVE=false cargo run -p hip3-feed
DERIBIT_FEED_LIVE=false cargo run -p deribit-feed
KRAKEN_FEED_LIVE=false cargo run -p kraken-feed
```

## Layout

```text
crates/
  feed-core/ feed-journal/ feed-tcp/ feed-health/ feed-clickhouse/
  hip3-types|feed|feed-ws/
  deribit-types|feed|feed-ws/
  kraken-types|feed|feed-ws|journal|clickhouse/
deploy/{hip3,deribit,kraken}/
docs/
```

## Deploy

See [`docs/DEPLOY.md`](docs/DEPLOY.md) for the isolation table and deploy trees.

## Migration

See [`docs/MIGRATION.md`](docs/MIGRATION.md) for source SHAs, archive status, and production cutover follow-up.
