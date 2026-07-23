# Migration into feed-rs

## Source repositories

| Source repo | Origin `main` SHA (at import) | Notes |
|-------------|-------------------------------|-------|
| [arathi-mercat/hip-3](https://github.com/arathi-mercat/hip-3) | _pending import_ | Hyperliquid / HIP-3 feed |
| [arathi-mercat/deribit-btc](https://github.com/arathi-mercat/deribit-btc) | _pending import_ | Deribit BTC public feed |
| [arathi-mercat/kraken-rs](https://github.com/arathi-mercat/kraken-rs) | _pending import_ | Kraken EU / Spain public feed |

Trees were copied (not git-filter-repo history) for v1 speed and risk control. Attribution lives here.

## Production cutover (follow-up only)

**Do not** migrate live systemd units during the import. After `feed-rs` `main` is green:

1. Build release binaries from this repo on the host (or CI artifact) under e.g. `/opt/feed-rs`.
2. Switch **one venue at a time**: update that unit's `WorkingDirectory` / `ExecStart` to the feed-rs binary; leave the other two on their old repos until verified.
3. Confirm ports, journal paths, CH DB names, and env prefixes match the isolation table in the root README.
4. Archive old repos only after the corresponding unit runs from feed-rs successfully (or after docs/archive redirect is intentional with no live dependency).

## Archive status

Old repos (`hip-3`, `deribit-btc`, `kraken-rs`) are archived with README redirects **after** feed-rs `main` builds and tests pass.
