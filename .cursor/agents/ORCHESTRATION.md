# Wave orchestration: new venues + hip3 fix

Plan source: `/root/.cursor/plans/parallel_venue_waves_217fbae2.plan.md`

## Waves

| Wave | Lanes | Gate |
|------|-------|------|
| 1 | hip3-readiness-fix, binance-feed, bybit-feed, lighter-feed (parallel worktrees) | all four merged to `main`, `cargo test --workspace` green |
| 2 | parquet-adapters-and-deploy (single lane) | seven feeds active/ready, archive timer covers all venues |

## Merge order (Wave 1)

1. `feat/hip3-global-reack` (lane H)
2. `feat/binance-feed` (lane B)
3. `feat/bybit-feed` (lane Y)
4. `feat/lighter-feed` (lane L)

Merges are local (no GitHub PR required): from the primary checkout
`git merge --no-ff <branch>`; resolve trivial `Cargo.toml`/`Cargo.lock`
workspace-member conflicts by unioning member lists; rerun
`cargo test --workspace` before the next merge.

## File ownership (Wave 1)

| Lane | Owns | Must not touch |
|------|------|----------------|
| H | `crates/hip3-feed*`, `docs/hip3/` | other venues, `feed-parquet` |
| B | `crates/binance-*`, `deploy/binance/`, `docs/binance/` | other venues, `feed-parquet` |
| Y | `crates/bybit-*`, `deploy/bybit/`, `docs/bybit/` | other venues, `feed-parquet` |
| L | `crates/lighter-*`, `deploy/lighter/`, `docs/lighter/` | other venues, `feed-parquet` |

Root `Cargo.toml` member additions are expected from B/Y/L; watchdog resolves.
`crates/feed-parquet/**` is owned exclusively by Wave 2.

## Venue assignments

| Venue | TCP | Health | CH DB | Env prefix | Unit user |
|-------|-----|--------|-------|-----------|-----------|
| Binance | 6403 | 6404 | `binance` | `BINANCE_` | `binance-feed` |
| Bybit | 6503 | 6504 | `bybit` | `BYBIT_` | `bybit-feed` |
| Lighter | 6603 | 6604 | `lighter` | `LIGHTER_` | `lighter-feed` |

## Non-negotiable venue rules

- Clone the **kraken** shared-crate pattern (`X-types`, `X-feed-ws`, `X-feed`
  on `feed-journal`/`feed-tcp`/`feed-health`/`feed-clickhouse`). Never the OKX
  JSONL monolith.
- Framed msgpack journal at `/var/lib/<venue>-feed/journal/events.journal`.
- `*_FEED_LIVE` gate, default **false**; loopback binds; bounded backoff.
- Launch caps: `*_MAX_SYMBOLS=50`, channels trades+ticker only (no full depth).
- Journal-first CH fanout, per-venue DB, TTLs in `schema.sql`.
- Deterministic offline tests; no live network in `cargo test`.

## Deploy recipe (Wave 2 only)

Per venue: `cargo build --release -p <venue>-feed` → install
`/opt/<venue>/bin/` → apply `schema.sql` to CH (creds `/root/.env`, never print
password) → install `/etc/<venue>/<venue>-feed.env` (live=true, capped) +
systemd unit → `systemctl enable --now` → verify `/readyz`, journal growth, CH
inserts. Then extend `feed-archive-venues.service` and verify S3 sync
(`mercat-feed-archive`, conflicts=0). Finally redeploy fixed `hip3-feed` and
confirm `hip3_feed_subscription_pending` returns to 0.

## Watchdog

Charter: `.cursor/agents/feed-watchdog.md`. Tick every 5 minutes; primary wake
is lane-completion notifications. Stop when Wave 2 is merged and healthy.
