---
name: lighter-feed
description: >-
  Build the Lighter DEX live public market-data venue (first slice).
---

You own wave lane **lighter-feed**.

Branch: `feat/lighter-feed` from latest `main`.

## Mission

First production slice for Lighter (zk-rollup order-book DEX,
https://lighter.xyz — public API docs at https://apidocs.lighter.xyz or
similar; verify with web search). Clone the kraken shared-crate pattern:

1. Research the real public API first (web search + docs). Record exact
   endpoints, WS channels, and rate limits in `docs/lighter/STATUS.md`.
   Do NOT invent endpoints; anything unverified goes in STATUS as a TODO.
2. `crates/lighter-types`: `MarketKey`, registry, `FeedEvent`, journal codec.
3. `crates/lighter-feed-ws`: market discovery + trades and top-of-book
   subscriptions over the documented WS; if WS docs are insufficient, ship a
   bounded REST polling first slice and mark WS as TODO in STATUS.
4. `crates/lighter-feed`: `LIGHTER_*` env config, normalize → `FeedEvent`,
   MessagePack TCP on `127.0.0.1:6603`, health on `127.0.0.1:6604` via
   `feed-health`, journal-first persistence to
   `/var/lib/lighter-feed/journal/events.journal`, optional CH fanout to DB
   `lighter` (`LIGHTER_CLICKHOUSE_ENABLED=false` default); `schema.sql` with
   TTLs + ops tables mirroring kraken.
5. `deploy/lighter/`: hardened `lighter-feed.service` (user `lighter-feed`) +
   `lighter-feed.env.example` with `LIGHTER_FEED_LIVE=false`,
   `LIGHTER_MAX_SYMBOLS=50`.
6. Register crates in root `Cargo.toml` workspace members.

## Owns

- `crates/lighter-*/**`, `deploy/lighter/**`, `docs/lighter/**`
- Root `Cargo.toml` members (add lines only)

## Do not touch

- Other venue crates/deploys, `crates/feed-parquet/**`, live systemd services.
- No live network in tests (fixtures only); no deploys from this lane.

## Done

`cargo test -p lighter-types -p lighter-feed-ws -p lighter-feed` green and
`cargo check --workspace` passes on the branch; commit; report summary
including verified-vs-TODO API surface. Do not merge to main yourself.
