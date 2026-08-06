# Lighter DEX venue — status

First slice of the Lighter public market-data venue, cloned from the kraken
pattern: `lighter-types`, `lighter-feed-ws`, `lighter-feed`.

- Feed TCP (named MessagePack frames): `127.0.0.1:6603`
- Health HTTP (`/healthz`, `/readyz`, `/metrics`): `127.0.0.1:6604`
- Env prefix: `LIGHTER_` (ClickHouse creds use the shared `CLICKHOUSE_*` names)
- ClickHouse database: `lighter` (`crates/lighter-feed/schema.sql`)
- Launch cap: `LIGHTER_MAX_SYMBOLS=50` (lowest market indices win, deterministic).
  **Max safe single-connection default until multi-connection sharding exists.**
  Live deploy at 200 crash-looped with websocket `code=30009 Too Many Websocket
  Messages!`; production rolled back to 50 and recovered.
- Persistence (prod): queue `32768`, batch `512`, ready percent `95`.
- `LIGHTER_FEED_LIVE` defaults to `false`; the binary validates config and exits
  without opening any network transport unless it is exactly enabled.

## Verified API surface

Sources: https://apidocs.lighter.xyz/docs/websocket-reference,
https://apidocs.lighter.xyz/reference/orderbooks,
https://apidocs.lighter.xyz/docs/rate-limits (fetched 2026-08-06).

### REST

- `GET https://mainnet.zklighter.elliot.ai/api/v1/orderBooks` — market
  discovery. Response `{"code":200,"order_books":[...]}`; rows carry `symbol`,
  `market_id` (numeric index used by websocket channels), `status`
  (`active`/...), `market_type`, `taker_fee`/`maker_fee`, `min_base_amount`,
  `min_quote_amount`, `supported_size_decimals`, `supported_price_decimals`.
  Prices/sizes are decimal strings; we keep them lossless (`FixedPoint`).
- Testnet base: `https://testnet.zklighter.elliot.ai`.
- Rate limits: 60 requests/min for standard accounts on public REST.

### WebSocket

- Endpoint: `wss://mainnet.zklighter.elliot.ai/stream` (testnet:
  `wss://testnet.zklighter.elliot.ai/stream`).
- Keepalive: the server drops connections idle for ~2 minutes; the session
  sends a websocket ping every 50 s (`DEFAULT_PING_INTERVAL`).
- Subscribe frame: `{"type":"subscribe","channel":"<name>/<MARKET_INDEX>"}`;
  unsubscribe is the same with `"type":"unsubscribe"`.
- Acks arrive as `"type":"subscribed/<channel>"` and may embed an initial
  snapshot; we treat that payload as historical and do not replay it as live.
- Documented public channels: `order_book`, `trade`, `ticker` (BBO),
  `market_stats`, `candle`; account channels require auth and are out of scope.
- `update/trade` payloads: `trades` array with `trade_id`, `market_id`,
  `price`/`size` decimal strings, `is_maker_ask`, `type`
  (`trade`/`liquidation`/`deleverage`/`market-settlement`), `timestamp` (ms).
- Limits: 255 concurrent connections, 500 subscriptions per connection. Two
  channels x 50 markets = 100 subscriptions on one connection (well inside the
  500/sub limit). **Message-rate limit is the binding constraint:** at
  `LIGHTER_MAX_SYMBOLS=200` the live feed was disconnected with
  `code=30009 Too Many Websocket Messages!` and systemd crash-looped until the
  cap was rolled back to 50. Do not raise above 50 on a single connection until
  multi-connection sharding (or confirmed higher safe message rates) exists.

### Subscribed in this slice

- `trade/{market_id}` → `FeedEvent::Trades` (taker side derived from
  `is_maker_ask`: maker ask means the taker bought).
- `ticker/{market_id}` → `FeedEvent::BookUpdate` with one level per side
  (top-of-book only, by design).

## Assumptions and TODO (not verified end-to-end)

- **Ticker payload field names.** The decoder accepts the observed compact
  shape (`ticker.s`, `ticker.b`/`ticker.a` with `price`/`size`) plus envelope
  `nonce`/`timestamp`. The reference page does not spell out an exhaustive
  ticker schema; verify against a live capture before enabling live mode, and
  extend `lighter-feed-ws/src/decode.rs` fixtures with a captured frame.
- **Error envelope shape.** We treat `"type":"error"` or a top-level `error`
  key as a server error; the docs do not enumerate error codes.
- **`liquidation_trades`**: decoded alongside `trades` when present; presence
  on the public channel is assumed from docs, not observed.
- **`order_book` full-depth channel**: **skipped** for Wave 2 Lane F. STATUS
  TODOs above are not cleared (ticker schema still unverified end-to-end;
  no captured `order_book` fixtures). Keep top-of-book from `ticker` only
  until a live capture validates both ticker and `order_book` payloads.
  Revisit after that verification — do not enable uncapped full-depth books.
- **`market_stats` / `candle` channels**: TODO, not subscribed.
- **Funding rates / index prices**: TODO; likely `market_stats` or REST, not
  researched in this slice.
- **Registry refresh loop**: `MetadataDiscovery::refresh` exists and emits
  `SymbolsDiff`, but the live runtime discovers once at startup; periodic
  refresh wiring (`LIGHTER_METADATA_REFRESH_SECS`) is TODO.

## Architecture (kraken pattern)

- `lighter-types`: `MarketKey`/`MarketId` identity, `SymbolRegistry` with
  stable symbol IDs across refreshes, `FeedEvent` model, subscription state,
  framed named-MessagePack journal codec.
- `lighter-feed-ws`: subscribe/unsubscribe encoding, documented-message
  decoding, bounded-backoff reconnecting session with ping keepalive.
- `lighter-feed`: `LIGHTER_*` config, REST discovery (fixture-friendly
  transport trait), normalization, journal-first `FanoutSink` (bounded queue,
  ClickHouse projection behind a durable byte cursor), TCP fanout via shared
  `feed-tcp`, health via shared `feed-health`, ClickHouse row projections and
  `schema.sql` for database `lighter`.

## Tests

Deterministic fixture tests only (no network):

- `cargo test -p lighter-types -p lighter-feed-ws -p lighter-feed`
- `cargo check --workspace`

## Deploy

- `deploy/lighter/lighter-feed.service` (systemd, hardened, loopback-only)
- `deploy/lighter/lighter-feed.env.example`
