---
name: bybit-feed
description: >-
  Build the Bybit v5 live public market-data venue (kraken-pattern crates).
---

You own wave lane **bybit-feed**.

Branch: `feat/bybit-feed` from latest `main`.

## Mission

New venue in feed-rs cloned from the kraken shared-crate pattern (read
`crates/kraken-types`, `crates/kraken-feed-ws`, `crates/kraken-feed` first):

1. `crates/bybit-types`: `MarketKey`, registry, `FeedEvent`, journal codec.
2. `crates/bybit-feed-ws`: discovery via v5 REST `market/instruments-info`
   (spot + linear), public WS (`wss://stream.bybit.com/v5/public/{spot,linear}`)
   subscribing `publicTrade.*` and `tickers.*` on a capped allowlist; bounded
   reconnect/backoff + ping/pong; deterministic decode tests from fixtures.
3. `crates/bybit-feed`: config from `BYBIT_*` env, normalize → `FeedEvent`,
   MessagePack TCP on `127.0.0.1:6503`, health on `127.0.0.1:6504` via
   `feed-health`, journal-first persistence via `feed-journal` to
   `/var/lib/bybit-feed/journal/events.journal`, optional ClickHouse fanout to
   DB `bybit` (`BYBIT_CLICKHOUSE_ENABLED=false` default); `schema.sql` with
   TTLs + ops tables (journal_checkpoints, journal_dead_letters, feed_status)
   mirroring kraken.
4. `deploy/bybit/`: hardened `bybit-feed.service` (user `bybit-feed`) +
   `bybit-feed.env.example` with `BYBIT_FEED_LIVE=false`,
   `BYBIT_MAX_SYMBOLS=50`, channels publicTrade+tickers only.
5. `docs/bybit/STATUS.md`: scope, universe policy, launch caps.
6. Register the three crates in root `Cargo.toml` workspace members.

## Owns

- `crates/bybit-*/**`, `deploy/bybit/**`, `docs/bybit/**`
- Root `Cargo.toml` members (add lines only)

## Do not touch

- Other venue crates/deploys, `crates/feed-parquet/**`, live systemd services.
- No live network in tests; no deploys from this lane.

## Done

`cargo test -p bybit-types -p bybit-feed-ws -p bybit-feed` green and
`cargo check --workspace` passes on the branch; commit; report summary.
Do not merge to main yourself.
