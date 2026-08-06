# Production checklist (feed-rs)

Short daily/weekly checks for the seven-venue host. Full runbook:
[`DEPLOY.md`](DEPLOY.md). Do not treat this file as soak evidence until Phase 2
records results below.

## Daily

- [ ] All seven units enabled and active:
  `hip3-feed` `deribit-feed` `kraken-feed` `okx-feed` `binance-feed`
  `bybit-feed` `lighter-feed`
- [ ] Each `/readyz` reports ready (`6003` `6104` `6204` `6304` `6404` `6504`
  `6604`)
- [ ] `systemctl list-timers 'feed-archive-*'` — venues, maintenance, journal-reclaim
  next runs present
- [ ] Last `feed-archive-venues` / `feed-archive-maintenance` journal lines show
  success; maintenance summary has `conflicts=0`
- [ ] Disk free ≥ 200 GiB on the archive filesystem
- [ ] OKX journal under `/var/lib/okx-feed` not unbounded (no multi-10G live blob
  without a reclaim plan)
- [ ] `feed-watchdog-heal.timer` active; `FEED_WATCHDOG_DRY_RUN=0`; recent ticks
  in `journalctl -u feed-watchdog-heal.service` (no need to force a failure)

## Weekly

- [ ] Prometheus: seven scrape targets `up`; archive textfile metrics fresh;
  rule groups load (`deploy/prometheus/README.md`)
- [ ] Heal actions log under `/var/lib/feed-watchdog-heal/actions/` reviewed
  (unexpected restart storms)
- [ ] No temporary systemd drop-ins without a dated removal note
- [ ] `cargo test --workspace` green on `main` after merges

## Acceptance soak (Phase 2 — fill when run)

**Verdict: prod ready** — recorded 2026-08-06 ~19:13 CEST on host `Ubuntu-2404-noble-amd64-base`. Tip `fe316ca` (= `origin/main`). Skip-same-day archive drop-in absent.

| Check | Result | When / evidence |
|-------|--------|-----------------|
| 7× enabled + `/readyz` ready | **PASS** | 2026-08-06: `hip3-feed` `deribit-feed` `kraken-feed` `okx-feed` `binance-feed` `bybit-feed` `lighter-feed` all `enabled`+`active`. `/readyz` HTTP 200 ready on `6003` `6104` `6204` `6304` `6404` `6504` `6604`. |
| Full venues archive → maintenance `conflicts=0` → reclaim OK | **PASS** | Forced cycle 19:10–19:13 CEST: `feed-archive-venues` Result=success (all 7: hip3+deribit+kraken+okx+binance+bybit+lighter committed). Maintenance `sync-s3 … conflicts=0` (uploaded=425). `retain-journals` examined_trees without error. Result=success for all three units. |
| Heal dry-run off + successful ticks | **PASS** | `/etc/feed-ops/feed-watchdog-heal.env`: `FEED_WATCHDOG_DRY_RUN=0`. Journal ticks (e.g. 19:10:05, 19:13:32) `dry_run=0`; all seven venues `ok`; `tick done`. |
| Prometheus 7 targets + rule groups | **PASS** | `:9090` activeTargets: 7 feed jobs `health=up` (hip3/deribit/kraken/okx/binance/bybit/lighter). Rule groups=8 (`deribit-feed`, `feed-archive`, `binance-feed`, `bybit-feed`, `hip3-feed`, `kraken-feed`, `lighter-feed`, `okx-feed`); rule health ok. |
| Disk ≥200G; OKX journal bounded | **PASS** | `df /`: Avail **~699–704G** (≥200G). `/var/lib/okx-feed` **~2.9–3.1G** (not ~28G). |
| `cargo test --workspace`; tip on `origin/main` | **PASS** | `cargo test --workspace` green (all crate `test result: ok`, 0 failed) on `main` at `fe316ca`. `HEAD` == `origin/main`. |
| No skip-same-day drop-in | **PASS** | `/etc/systemd/system/feed-archive-venues.service.d/` absent; no `*skip-same-day*` under `/etc/systemd`. Unit ExecStart archives all 7 venues. |

## What never to do

- Touch non-feed ClickHouse databases
- Delete live journal bytes before archive + S3 verification
- Raise `LIGHTER_MAX_SYMBOLS` above 50 without multi-connection sharding
