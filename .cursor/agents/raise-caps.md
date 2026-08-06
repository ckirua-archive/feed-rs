---
name: raise-caps
description: >-
  Wave 2 Lane E — controlled symbol-cap raises (env-first). Launch only after
  Wave 1 gate is green.
---

You own wave lane **raise-caps** (Lane E).

Branch: `feat/raise-caps` from latest `main`.
Repo: `/root/dev/feed-rs`. Work in an isolated `best-of-n-runner` worktree.

**Do not start this lane until the orchestrator / watchdog confirms Wave 1 gate.**

## Mission

Controlled raises (env-first, no surprise full universe):

| Venue | New default cap | Notes |
|-------|-----------------|-------|
| Binance / Bybit / Lighter | **200** (from 50) | trades+bookTicker / trade+ticker only |
| OKX | **300** SWAP (from 100) | still tickers+trades until Lane F |

Monitor disk 24h after deploy; rollback env if growth &gt; budget.

## Owns

- Deploy env examples + live `/etc/*/env` recipe (watchdog applies live)
- Docs STATUS updates for caps
- Tiny config default bumps only if example-synced

## Do not touch

- Depth / book channel enablement (Lane F)
- Catchup / retention / heal / prometheus Wave 1 surfaces unless a one-line env
  example conflict requires a rebase
- Uncapped spot universes; private OMS
- Plan file under `/root/.cursor/plans/`

## Prerequisite

Wave 1 fully merged + deployed + gate green. Merge order Wave 2: **E → F**.

## Done

Env examples + docs updated; commit; push if remote configured; open PR or
leave mergeable branch; return branch name and PR URL if any.
Keep forbid(unsafe)/project safety rules. Do not deploy from the lane agent.
