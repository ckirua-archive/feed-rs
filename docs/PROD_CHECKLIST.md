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

| Check | Result | When / evidence |
|-------|--------|-----------------|
| 7× enabled + `/readyz` ready | _pending_ | |
| Full venues archive → maintenance `conflicts=0` → reclaim OK | _pending_ | |
| Heal dry-run off + successful ticks | _pending_ | |
| Prometheus 7 targets + rule groups | _pending_ | |
| Disk ≥200G; OKX journal bounded | _pending_ | |
| `cargo test --workspace`; tip on `origin/main` | _pending_ | |

## What never to do

- Touch non-feed ClickHouse databases
- Delete live journal bytes before archive + S3 verification
- Raise `LIGHTER_MAX_SYMBOLS` above 50 without multi-connection sharding
