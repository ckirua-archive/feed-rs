# binance-feed implementation status

**Status date:** 2026-08-06
**Branch:** `feat/binance-feed`

## Current scope

The Binance live public market-data venue is implemented as three crates
cloned from the kraken shared-crate pattern:

- `crates/binance-types`: market identity (`MarketKey`, `SymbolId`), symbol
  registry with snapshots/diffs, the normalized `FeedEvent` model,
  fail-closed universe filters for `exchangeInfo` rows, trades+bookTicker
  plus bounded `@depth5@100ms` on top-N majors within the symbol cap,
  subscription state, and the framed named-MessagePack journal codec.
- `crates/binance-feed-ws`: REST `exchangeInfo` discovery for spot and USD-M
  futures, combined-stream (`{endpoint}/stream?streams=a/b/c`) websocket
  session with bounded reconnect/backoff, and deterministic decoders for
  `trade`, `aggTrade`, `bookTicker`, and `@depth5@100ms` payloads.
- `crates/binance-feed`: `BINANCE_*` env config, normalization into typed
  `FeedEvent`s, MessagePack TCP fanout on `127.0.0.1:6403`,
  health/readiness/metrics on `127.0.0.1:6404`, journal-first persistence,
  and optional ClickHouse HTTP fanout to database `binance` (shared HTTP
  helpers from `feed-clickhouse`; TCP framing from `feed-tcp`; observability
  helpers from `feed-health`).

Live upstream discovery, websocket sessions, and the TCP/health runtime are
explicitly guarded by `BINANCE_FEED_LIVE=true`. The default (`false`) is a
configuration-reporting dry run; no network transport is used. All tests are
deterministic fixture tests with no live network access.

| Slice | Status |
|-------|--------|
| Workspace scaffold (`binance-*` crates registered) | done |
| Typed registry, universe filters, journal codec | done (implemented) |
| REST `exchangeInfo` discovery + combined-stream WS session | done (implemented; live guarded) |
| Normalize + MessagePack TCP + health/readiness/metrics | done (implemented; live guarded) |
| Journal-first persistence fanout | done (implemented) |
| Optional ClickHouse HTTP transport (`binance` DB) | done (implemented; default off; no live validation yet) |
| Deterministic offline fault coverage | done (13 fault tests + unit tests) |
| Prometheus / systemd / env artifacts | done (repository artifacts; no deployment from this lane) |

Validation gates on this branch: `cargo test -p binance-types
-p binance-feed-ws -p binance-feed` green and `cargo check --workspace` OK.
No live soak, production installation, or durability evidence exists yet.

## Universe policy

Discovery is fail-closed and futures-first under one total cap:

- **USD-M perpetuals first**, via `GET https://fapi.binance.com/fapi/v1/exchangeInfo`:
  only `status == TRADING`, `contractType == PERPETUAL` rows quoted in USDT or
  USDC are accepted. Delivery contracts (`CURRENT_QUARTER` etc.) and other
  quotes (BUSD, TRY, ...) are rejected.
- **Spot as a bounded fill**, via `GET https://api.binance.com/api/v3/exchangeInfo`:
  only `status == TRADING` pairs with `isSpotTradingAllowed` and a USDT/USDC
  quote. Spot is disabled by default (`BINANCE_SPOT_ENABLED=false`,
  `BINANCE_SPOT_MAX_PAIRS=0`) and never the full online universe.
- Accepted rows are ranked deterministically (majors first: BTC, ETH, SOL,
  ...; USDT before USDC) and truncated to the total `BINANCE_MAX_SYMBOLS`
  budget, futures before spot.

## Launch caps

- `BINANCE_MAX_SYMBOLS=200` total across futures and spot.
- Channels: **trades + bookTicker** for the full cap; **`@depth5@100ms`**
  (five levels) on the top `BINANCE_DEPTH5_MAX_SYMBOLS` (default / prod **20**)
  majors-first markets within that cap. Full uncapped `@depth` remains out
  of scope.
- Persistence (prod): `BINANCE_PERSISTENCE_QUEUE_CAPACITY=524288`,
  batch `2048`, ready percent `95`;
  `BINANCE_CLICKHOUSE_CATCHUP_BLOCKS_READY=false`.
- `BINANCE_FEED_LIVE=false` by default; live mode is an explicit opt-in.
- `BINANCE_CLICKHOUSE_ENABLED=false` by default; enabling requires
  `CLICKHOUSE_HOST`, `CLICKHOUSE_USER`, and `CLICKHOUSE_PASSWORD` supplied
  out of band.

Streams are encoded into the combined-stream connection URL, so every
reconnect re-subscribes implicitly; reconnects are bounded with exponential
backoff.

## Endpoints

- Feed TCP MessagePack: `127.0.0.1:6403`
- Health HTTP: `127.0.0.1:6404` (`/healthz`, `/readyz`, `/metrics`)
- Futures WS: `wss://fstream.binance.com/stream`
- Spot WS: `wss://stream.binance.com:9443/stream`

## Persistence

The worker is journal-first: each batch is durably appended as framed
named-MessagePack to `BINANCE_JOURNAL_PATH` before the same records are sent
to ClickHouse (when enabled) as HTTP Basic Auth JSONEachRow requests. The
`schema.sql` for database `binance` mirrors kraken's ops tables with venue
TTLs: `feed_events` 180 days, `trades` and `book_snapshots` 90 days,
`feed_status` 30 days, plus `instruments`, `journal_checkpoints`, and
`journal_dead_letters`. Replay is at-least-once with a durable file cursor;
`ReplacingMergeTree` on `event_id` makes replay idempotent after merges.

## Non-goals

- Private trading, API keys, account endpoints, OMS, or order entry
- Authenticated/user-data websocket streams (listenKey et al.)
- Full uncapped order-book depth (`@depth`) or depth beyond the top-N depth5 budget
- COIN-M (inverse) futures and options
- Sharing ports or ClickHouse DB names with sibling feeds
- Touching other venue crates, `feed-parquet`, or live systemd services
