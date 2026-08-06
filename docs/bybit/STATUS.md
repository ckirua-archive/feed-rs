# Bybit v5 Public Market-Data Feed — Status

Last updated: 2026-08-06

## Scope

Live public market data from Bybit v5 for two categories: **spot** and
**linear** (USDT/USDC perpetuals). Three crates cloned from the kraken
pattern:

- `bybit-types` — market identity (`MarketKey` = category + symbol), symbol
  registry, normalized `FeedEvent`, universe filter, and the framed
  named-MessagePack journal codec (wraps shared `feed-journal`).
- `bybit-feed-ws` — REST discovery via `GET /v5/market/instruments-info`
  (spot + linear, cursor-paginated), public WebSocket sessions with bounded
  reconnect/backoff and app-level ping/pong, batched subscribe/unsubscribe
  with `req_id` acknowledgement correlation, and JSON decode for
  `publicTrade.*`, `tickers.*`, and `orderbook.1.*` topics.
- `bybit-feed` — the service: config from `BYBIT_*` env, normalization to
  `FeedEvent`, loopback MessagePack TCP fanout, HTTP observability, and
  journal-first persistence with optional ClickHouse projection.

Explicitly out of scope at launch: private/authenticated streams, deeper
order books (`orderbook.50` / `.200`), klines, inverse and option categories,
and any trading. Bounded `orderbook.1` is subscribed for research TOB parity.

## Universe policy

- Discovery lists instruments for `category=spot` and `category=linear` and
  fail-closes on anything unexpected: only `status == "Trading"` instruments
  with a USDT or USDC quote are eligible; linear instruments must be
  perpetuals (no delivery futures).
- Both categories are merged, deterministically sorted (linear before spot,
  then by symbol), and truncated to `BYBIT_MAX_SYMBOLS`.
- Bybit reuses ticker names across categories (`BTCUSDT` exists in both spot
  and linear), so `MarketKey { kind, symbol }` is the canonical identity
  everywhere: registry, subscriptions, journal, and ClickHouse rows.
- Metadata is refreshed every `BYBIT_METADATA_REFRESH_SECS` (default 60s);
  markets leaving the filtered universe are unsubscribed, new ones subscribed.

## Launch caps

| Knob | Value | Notes |
| --- | --- | --- |
| `BYBIT_FEED_LIVE` | `false` | Dry-run/config-only by default; live requires explicit opt-in. |
| `BYBIT_MAX_SYMBOLS` | `200` | Cap across spot + linear combined. |
| Channels | `publicTrade`, `tickers`, `orderbook.1` | Bounded TOB depth for the capped set; deeper books out of scope. |
| `BYBIT_PERSISTENCE_QUEUE_CAPACITY` | `131072` | Stable live profile with orderbook.1 @ 200. |
| `BYBIT_PERSISTENCE_BATCH_SIZE` | `2048` | Paired with the raised queue. |
| `BYBIT_CLICKHOUSE_ENABLED` | `false` | Journal-first; ClickHouse fanout is opt-in. |

## Runtime layout

- Feed TCP fanout: `127.0.0.1:6503` (framed named MessagePack, same wire
  contract as the kraken feed).
- Health/observability: `127.0.0.1:6504` — `/healthz`, `/readyz` (metadata →
  connection → subscription acks → persistence gates), `/metrics`
  (Prometheus, `bybit_feed_*` prefix).
- Journal: `/var/lib/bybit-feed/journal/events.journal`, append-only framed
  MessagePack, torn final frames are tolerated on restart and replay.
- ClickHouse (when enabled): database `bybit`, HTTP JSONEachRow inserts into
  `feed_events`, `trades`, `book_snapshots`, `feed_status`, `instruments`,
  plus ops tables `journal_checkpoints` and `journal_dead_letters`. TTLs
  mirror the kraken schema. See `crates/bybit-feed/schema.sql`.
- Deploy artifacts: `deploy/bybit/bybit-feed.service` (hardened unit,
  `StateDirectory=bybit-feed`) and `deploy/bybit/bybit-feed.env.example`.

## Implementation gates

- [x] `bybit-types`: identity, registry, universe filter, `FeedEvent`,
      journal codec with deterministic round-trip tests.
- [x] `bybit-feed-ws`: discovery pagination from fixtures, decode of
      `publicTrade`/`tickers`/`orderbook.1`/control frames from fixtures,
      session behavior (subscribe batching, `req_id` ack correlation,
      rejection handling, reconnect-and-resubscribe) against a mock transport.
- [x] `bybit-feed`: config parsing, normalization, TCP fanout wire contract,
      health/readiness, journal-first fanout with ClickHouse replay,
      checkpoint and dead-letter routing, fault tests (discovery transport
      failure, torn journal frame, closed worker, retry exhaustion).
- [x] `cargo test -p bybit-types -p bybit-feed-ws -p bybit-feed` and
      `cargo check --workspace` pass; all tests are deterministic and offline
      (fixtures only, no live network).
- [ ] Live validation: not performed. `BYBIT_FEED_LIVE` remains `false`;
      first live run requires operator review of endpoints, caps, and
      ClickHouse settings.

## Operational notes

- The service holds one public WebSocket per category (spot, linear). Each
  session has bounded reconnect attempts with exponential backoff and sends
  Bybit's app-level `{"op":"ping"}` on an interval; missed pongs tear the
  connection down for a clean reconnect.
- Persistence is journal-first: an event is acknowledged only after it is
  queued for the journal writer; ClickHouse projection replays from a durable
  byte cursor and never advances past a failed batch (dead letters are
  recorded instead).
- No other venue crates, `feed-parquet`, or live services are touched by this
  lane.
