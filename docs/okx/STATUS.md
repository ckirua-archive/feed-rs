# okx-feed implementation status

**Status date:** 2026-08-06

## Current scope

OKX public SWAP market-data feed (`okx-feed` binary):

- Loopback MessagePack TCP on `127.0.0.1:6303`
- Health HTTP on `127.0.0.1:6304` (`/healthz`, `/readyz`, `/metrics`)
- Env prefix `OKX_`; ClickHouse database `okx`
- Journal-first persistence to JSONL, optional CH HTTP fanout

Deploy artifacts: [`deploy/okx/`](../../deploy/okx/). Operator entrypoint:
[`docs/DEPLOY.md`](../DEPLOY.md).

## Production caps and channels

| Knob | Production value | Notes |
|------|------------------|-------|
| `OKX_INST_TYPES` | `SWAP` | Perpetual swaps only |
| `OKX_MAX_SYMBOLS` | `300` | Controlled universe under books5 |
| `OKX_CHANNELS` | `tickers,books5,trades` | Top-5 book, not full L2 |
| `OKX_SUBSCRIBE_DELAY_MS` | `250` | ≤100 args per subscribe request |
| `OKX_SYMBOLS` | empty | Discover live instruments in selected types |
| `OKX_CLICKHOUSE_ENABLED` | `true` (host) | Example defaults off until reviewed |

Full uncapped order books and private/account channels are out of scope.

## Journal

- Path: `/var/lib/okx-feed/journal/events.jsonl` (JSONL, not framed MessagePack)
- Growth is bounded by the 300-symbol + books5 profile; closed copies are
  reclaimed by `feed-archive-journal-reclaim` after verified S3 sync
- Never truncate or delete the live journal under `…/journal/`

## ClickHouse TTLs (feed DB `okx` only)

Schema lives with the crate (`crates/okx-feed` / deploy notes). Operators must
not touch non-feed ClickHouse databases. Typical feed-table TTLs mirror sibling
venues (events longer retention; trades/books shorter; status shortest)—apply
only inside `okx`.

## Endpoints

- Public WS / REST as configured by the feed (mainnet defaults in code)
- Feed TCP: `127.0.0.1:6303`
- Health: `127.0.0.1:6304`

## Non-goals

- Rewriting OKX off JSONL (separate migration)
- Private trading / OMS
- Sharing ports or CH DB names with sibling feeds
