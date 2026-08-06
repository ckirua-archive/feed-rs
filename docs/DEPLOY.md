# Deploy overview (feed-rs)

Hands-off runbook for the **seven** public market-data feeds on one host.
This is the single operator entrypoint; per-venue detail lives in
`docs/<venue>/STATUS.md`.

## Seven feeds

| Binary | Feed TCP | Health | CH DB | Env file (host) | Unit | Deploy tree |
|--------|----------|--------|-------|-----------------|------|-------------|
| `hip3-feed` | `6002` | `6003` | `hyperliquid` | `/etc/hip3/hip3-feed.env` | `hip3-feed.service` | [`deploy/hip3/`](../deploy/hip3/) |
| `deribit-feed` | `6103` | `6104` | `deribit_btc` | `/etc/deribit-btc/deribit-feed.env` | `deribit-feed.service` | [`deploy/deribit/`](../deploy/deribit/) |
| `kraken-feed` | `6203` | `6204` | `kraken_eu` | `/etc/kraken-feed/kraken-feed.env` | `kraken-feed.service` | [`deploy/kraken/`](../deploy/kraken/) |
| `okx-feed` | `6303` | `6304` | `okx` | `/etc/okx/okx-feed.env` | `okx-feed.service` | [`deploy/okx/`](../deploy/okx/) |
| `binance-feed` | `6403` | `6404` | `binance` | `/etc/binance/binance-feed.env` | `binance-feed.service` | [`deploy/binance/`](../deploy/binance/) |
| `bybit-feed` | `6503` | `6504` | `bybit` | `/etc/bybit/bybit-feed.env` | `bybit-feed.service` | [`deploy/bybit/`](../deploy/bybit/) |
| `lighter-feed` | `6603` | `6604` | `lighter` | `/etc/lighter/lighter-feed.env` | `lighter-feed.service` | [`deploy/lighter/`](../deploy/lighter/) |

All listeners are loopback-only. Env examples under `deploy/*/…env.example` track
production caps/queues; never put ClickHouse passwords in git.

### Streams and caps (production)

| Venue | Cap / universe | Public streams |
|-------|----------------|----------------|
| hip3 | HYPE + HIP-3 perps (discovery) | `allMids`, asset ctx, `l2Book`, `trades` |
| deribit | BTC non-option universe | book / trades / ticker (+ indexes) |
| kraken | Futures budget + ES spot fill | Futures WS + Spot WS v2 |
| okx | `OKX_MAX_SYMBOLS=300` SWAP | `tickers`, `books5`, `trades` |
| binance | `BINANCE_MAX_SYMBOLS=200`; depth5 top `20` | trades + bookTicker; `@depth5@100ms` on top-20 |
| bybit | `BYBIT_MAX_SYMBOLS=200` spot+linear | `publicTrade`, `tickers`, `orderbook.1` |
| lighter | `LIGHTER_MAX_SYMBOLS=50` (do not raise) | `trade`, `ticker` (30009 at 200) |

Hip3 / Deribit / Binance: `*_CLICKHOUSE_CATCHUP_BLOCKS_READY=false` so `/readyz`
reflects live subscriptions, not CH backlog drain.

### ClickHouse — feed DBs only

Touch only these databases: `hyperliquid`, `deribit_btc`, `kraken_eu`, `okx`,
`binance`, `bybit`, `lighter`. Never alter, drop, or TTL other ClickHouse
databases on the host.

## Boot and restart

```sh
systemctl enable --now \
  hip3-feed deribit-feed kraken-feed okx-feed \
  binance-feed bybit-feed lighter-feed

# Readiness (all should report ready when live)
for p in 6003 6104 6204 6304 6404 6504 6604; do
  curl -sf "http://127.0.0.1:${p}/readyz" && echo " :$p ok" || echo " :$p FAIL"
done
```

Restart a single venue with `systemctl restart <unit>`. Prefer the heal timer
(below) over ad-hoc restart loops. After journal rotate, catchup-nonblocking
feeds reopen WS without waiting on full CH replay.

## Archive timers (hands-off)

| Timer | Oneshoot | Role |
|-------|----------|------|
| `feed-archive-venues.timer` | `feed-archive-venues.service` | Journal → local Parquet for all **7** venues |
| `feed-archive-maintenance.timer` | `feed-archive-maintenance.service` | `sync-s3` → metrics → retain (verified Parquet only) |
| `feed-archive-journal-reclaim.timer` | `feed-archive-journal-reclaim.service` | Delete closed `journal-archive-*` / quarantine trees after S3 is clean |

Shared lock: `/run/feed-archive/maintenance.lock`. Journal reclaim also holds
`/run/feed-archive/journal-rotate.lock`. Env:
`/etc/feed-archive/feed-archive-lifecycle.env` (from
[`deploy/feed-archive/`](../deploy/feed-archive/)).

S3 bucket: `mercat-feed-archive` (Hetzner fsn1). Details:
[`ARCHIVE_QUICKSTART.md`](ARCHIVE_QUICKSTART.md), [`ARCHIVE.md`](ARCHIVE.md).

```sh
systemctl list-timers 'feed-archive-*'
journalctl -u feed-archive-venues.service -u feed-archive-maintenance.service -n 50 --no-pager
```

## Heal timer

Rate-limited self-heal on sustained `/readyz` failures or stale journals, plus
hip3 large-journal rotate via Lane A's helper.

- Units / install: [`deploy/ops/`](../deploy/ops/)
- Operator contract: [`scripts/ops/README.md`](../scripts/ops/README.md)
- Env: `/etc/feed-ops/feed-watchdog-heal.env` (`FEED_WATCHDOG_DRY_RUN=0` in prod)

```sh
systemctl enable --now feed-watchdog-heal.timer
journalctl -u feed-watchdog-heal.service -n 50 --no-pager
```

## Prometheus

Seven loopback scrapes + archive textfile metrics and alert rule groups:

- Install / layout: [`deploy/prometheus/README.md`](../deploy/prometheus/README.md)
- Recipe: [`deploy/prometheus/prometheus.yml`](../deploy/prometheus/prometheus.yml)

```sh
# After install
curl -sf http://127.0.0.1:9090/-/ready
promtool check rules /etc/prometheus/rules/*.yml
```

## What we never touch

- Non-feed ClickHouse databases
- Live journal bytes that have not been archived (no delete/truncate of active
  `…/journal/`)
- Uncapped full-depth books or Lighter above 50 symbols without multi-WS sharding
- Private / authenticated trading APIs

## Per-venue STATUS

- [`hip3/STATUS.md`](hip3/STATUS.md)
- [`deribit/STATUS.md`](deribit/STATUS.md)
- [`kraken/STATUS.md`](kraken/STATUS.md)
- [`okx/STATUS.md`](okx/STATUS.md)
- [`binance/STATUS.md`](binance/STATUS.md)
- [`bybit/STATUS.md`](bybit/STATUS.md)
- [`lighter/STATUS.md`](lighter/STATUS.md)

Daily/weekly checks: [`PROD_CHECKLIST.md`](PROD_CHECKLIST.md).
Legacy cutover notes: [`MIGRATION.md`](MIGRATION.md).
