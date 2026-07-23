# Migration into feed-rs

## Source repositories

Trees were copied (not git-filter-repo history) for v1 speed and risk control.
Attribution and exact source tips:

| Source repo | Origin `main` SHA (at import) | Notes |
|-------------|-------------------------------|-------|
| [arathi-mercat/hip-3](https://github.com/arathi-mercat/hip-3) | `0627cd5c98bbeff2fc8835aaf480bd8379ff44f4` | Hyperliquid / HIP-3 feed |
| [arathi-mercat/deribit-btc](https://github.com/arathi-mercat/deribit-btc) | `145a97c088eabdfb01fb5b4213c59c482427eb40` | Deribit BTC public feed |
| [arathi-mercat/kraken-rs](https://github.com/arathi-mercat/kraken-rs) | `986a7cbc698bdcc5b7f8dd09e49d7191fd4bcd3c` | Kraken EU / Spain public feed |

Import phase keeps venue-local `*-journal` / `*-clickhouse` crates so each tree still compiles. Shared extraction (`feed-journal`, `feed-tcp`, `feed-health`, `feed-clickhouse`) follows in later commits.

## Production cutover (follow-up only)

**Do not** migrate live systemd units during the import. After `feed-rs` `main` is green:

1. Build release binaries from this repo on the host (or CI artifact) under e.g. `/opt/feed-rs`.
2. Switch **one venue at a time**: update that unit's `WorkingDirectory` / `ExecStart` to the feed-rs binary; leave the other two on their old repos until verified.
3. Confirm ports, journal paths, CH DB names, and env prefixes match the isolation table in the root README.
4. Archive old repos only after the corresponding unit runs from feed-rs successfully (or after docs/archive redirect is intentional with no live dependency).

Suggested per-venue switch checklist:

- [ ] `hip3-feed.service` → `/opt/feed-rs` build; TCP `6002`, health `6003`, DB `hyperliquid`, env `HL_`
- [ ] `deribit-feed.service` → `/opt/feed-rs` build; TCP `6103`, health `6104`, DB `deribit_btc`, env `DERIBIT_`
- [ ] `kraken-feed.service` → `/opt/feed-rs` build; TCP `6203`, health `6204`, DB `kraken_eu`, env `KRAKEN_`

## Archive status

Old repos (`hip-3`, `deribit-btc`, `kraken-rs`) receive README redirects **after** feed-rs `main` builds and tests pass. Live systemd is not edited as part of this monorepo merge.
