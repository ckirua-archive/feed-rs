# Migration into feed-rs

## Source repositories

Trees were copied (not git-filter-repo history) for v1 speed and risk control.
Attribution and exact source tips:

| Source repo | Origin `main` SHA (at import) | Notes |
|-------------|-------------------------------|-------|
| [arathi-mercat/hip-3](https://github.com/arathi-mercat/hip-3) | `0627cd5c98bbeff2fc8835aaf480bd8379ff44f4` | Hyperliquid / HIP-3 feed |
| [arathi-mercat/deribit-btc](https://github.com/arathi-mercat/deribit-btc) | `145a97c088eabdfb01fb5b4213c59c482427eb40` | Deribit BTC public feed |
| [arathi-mercat/kraken-rs](https://github.com/arathi-mercat/kraken-rs) | `986a7cbc698bdcc5b7f8dd09e49d7191fd4bcd3c` | Kraken EU / Spain public feed |

Shared crates now own journal/TCP/health/ClickHouse HTTP insert helpers. Venue
codecs, `MarketKey`, and `FeedEvent` shapes remain venue-local. Kraken keeps its
simpler single-file journal adapter (`kraken-journal`) on top of shared framing.

## Production cutover (follow-up only — documented, not executed)

**Do not** migrate live systemd units as part of this monorepo merge. After
`feed-rs` `main` is green (this repo):

1. Build release binaries from this repo on the host (or CI artifact), e.g. install under `/opt/feed-rs`:
   ```sh
   cargo build --release -p hip3-feed -p deribit-feed -p kraken-feed
   ```
2. Switch **one venue at a time**. Update only that unit's `WorkingDirectory` /
   `ExecStart` to the feed-rs binary; leave the other two on their legacy repos
   until verified.
3. Confirm ports, journal paths, CH DB names, and env prefixes match the table in
   [`DEPLOY.md`](DEPLOY.md) / root README. Deploy env examples:
   - [`deploy/hip3/hip3-feed.env.example`](../deploy/hip3/hip3-feed.env.example)
   - [`deploy/deribit/deribit-feed.env.example`](../deploy/deribit/deribit-feed.env.example)
   - [`deploy/kraken/kraken-feed.env.example`](../deploy/kraken/kraken-feed.env.example)
4. Smoke with live upstream disabled first (`*_FEED_LIVE=false`), then enable live
   for the cut-over venue only.
5. Archive / freeze the corresponding legacy repo only after that venue's unit
   runs successfully from feed-rs (README redirects are already in place).

### Per-venue checklist

- [ ] `hip3-feed.service` → `/opt/feed-rs` build; TCP `6002`, health `6003`, DB `hyperliquid`, env `HL_`
- [ ] `deribit-feed.service` → `/opt/feed-rs` build; TCP `6103`, health `6104`, DB `deribit_btc`, env `DERIBIT_`
- [ ] `kraken-feed.service` → `/opt/feed-rs` build; TCP `6203`, health `6204`, DB `kraken_eu`, env `KRAKEN_`

## Archive status

| Legacy repo | README redirect | GitHub archived |
|-------------|-----------------|-----------------|
| [hip-3](https://github.com/arathi-mercat/hip-3) | yes (`ca5d1dc`) | yes |
| [deribit-btc](https://github.com/arathi-mercat/deribit-btc) | yes (`64aa2f1`) | yes |
| [kraken-rs](https://github.com/arathi-mercat/kraken-rs) | yes (`5af930c`) | yes |

Live systemd cutover remains a follow-up (checklist above); archiving the GitHub
repos does not change running hosts.
