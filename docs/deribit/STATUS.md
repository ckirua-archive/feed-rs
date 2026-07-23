# deribit-btc implementation status

**Status date:** 2026-07-22
**Branch:** `main`

## Current scope

Public Deribit BTC non-option market-data feed:

| Slice | Status |
|-------|--------|
| Workspace scaffold (`deribit-*` crates) | done |
| `MarketKey` / registry / BTC universe filter | done |
| REST `get_instruments` discovery | done |
| Public WS subscribe/reconnect/desired-set | done |
| book/trades/ticker → `FeedEvent` + MessagePack TCP `:6103` | done |
| Journal + ClickHouse `deribit_btc` schema | done |
| systemd / env / plan docs | done |

## Instrument universe

- BTC USD inverse futures (`currency=BTC`, `kind=future`)
- USDC linear futures with `base_currency=BTC`
- BTC-base spots (`BTC_USDC`, `BTC_USDT`, `BTC_USDE`)
- Excluded: options, combos, `ETH_BTC`, DVOL

## Merge order (completed)

1. `feat/scaffold` — [#1](https://github.com/arathi-mercat/deribit-btc/pull/1)
2. `feat/types-registry` — [#2](https://github.com/arathi-mercat/deribit-btc/pull/2)
3. `feat/ws-metadata` — [#3](https://github.com/arathi-mercat/deribit-btc/pull/3)
4. `feat/normalize-tcp` — [#4](https://github.com/arathi-mercat/deribit-btc/pull/4)
5. `feat/persist` — [#5](https://github.com/arathi-mercat/deribit-btc/pull/5)
6. `feat/deploy-docs` — [#6](https://github.com/arathi-mercat/deribit-btc/pull/6)

## Runtime defaults

- Feed TCP MessagePack: `127.0.0.1:6103`
- Health HTTP: `127.0.0.1:6104` (`/healthz`, `/readyz`, `/metrics`)
- Journal: `/var/lib/deribit-feed/journal`
- ClickHouse database: `deribit_btc`

## Validation baseline

`cargo test --workspace` is the merge gate for every feature PR.

First live validation target (ops):

- Registry size matches live non-option BTC count (~12 USD futures + ~8 USDC futures + 3 spots)
- `/readyz` ready, `unknown_symbols_total=0`
- TCP clients receive MessagePack events for `BTC-PERPETUAL` and `BTC_USDC-PERPETUAL`
