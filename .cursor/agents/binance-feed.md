---
name: binance-feed
description: >-
  Build the Binance live public market-data venue (kraken-pattern crates).
---

You own wave lane **binance-feed**.

Branch: `feat/binance-feed` from latest `main`.

## Mission

New venue in feed-rs cloned from the kraken shared-crate pattern (read
`crates/kraken-types`, `crates/kraken-feed-ws`, `crates/kraken-feed` first):

1. `crates/binance-types`: `MarketKey`, registry, `FeedEvent`, journal codec.
2. `crates/binance-feed-ws`: discovery via REST `exchangeInfo` (spot +
   USD-M futures), combined-stream WS subscribe for `trade` and `bookTicker`
   on a capped allowlist; bounded reconnect/backoff; deterministic decode
   tests from fixture payloads.
3. `crates/binance-feed`: config from `BINANCE_*` env, normalize → `FeedEvent`,
   MessagePack TCP on `127.0.0.1:6403`, health/readiness/metrics on
   `127.0.0.1:6404` via `feed-health`, journal-first persistence via
   `feed-journal` to `/var/lib/binance-feed/journal/events.journal`, optional
   ClickHouse fanout (`feed-clickhouse`) to DB `binance` with
   `BINANCE_CLICKHOUSE_ENABLED=false` default; `schema.sql` with TTLs
   (feed_events 180d, trades/book 90d) + ops tables
   (journal_checkpoints, journal_dead_letters, feed_status) mirroring kraken.
4. `deploy/binance/`: `binance-feed.service` (harden like
   `deploy/kraken/kraken-feed.service`, user `binance-feed`),
   `binance-feed.env.example` with `BINANCE_FEED_LIVE=false`,
   `BINANCE_MAX_SYMBOLS=50`, channels trades+bookTicker only.
5. `docs/binance/STATUS.md`: scope, universe policy, launch caps.
6. Register the three crates in root `Cargo.toml` workspace members.

## Owns

- `crates/binance-*/**`, `deploy/binance/**`, `docs/binance/**`
- Root `Cargo.toml` members (add lines only)

## Do not touch

- Other venue crates/deploys, `crates/feed-parquet/**`, live systemd services.
- No live network in tests; no deploys from this lane.

## Done

`cargo test -p binance-types -p binance-feed-ws -p binance-feed` green and
`cargo check --workspace` passes on the branch; commit; report summary.
Do not merge to main yourself.
