---
name: add-depth
description: >-
  Wave 2 Lane F — bounded book depth channels after caps. Launch only after
  Wave 1 gate and prefer after Lane E.
---

You own wave lane **add-depth** (Lane F).

Branch: `feat/add-depth` from latest `main`.
Repo: `/root/dev/feed-rs`. Work in an isolated `best-of-n-runner` worktree.

**Do not start this lane until Wave 1 gate is green; prefer after `raise-caps`
merges so volume stays controlled.**

## Mission

Add **bounded** book depth (not full infinite L2 where ruinous):

- OKX: re-enable `books5` (or `bbo-tbt` if lighter) for capped symbols.
- Binance: optional `@depth5@100ms` **or** keep bookTicker-only if depth5
  doubles volume past retention — prefer **depth5 on top N by volume within
  cap**.
- Bybit: `orderbook.1` or `.50` for capped set (pick `.1` first for TOB+trades
  research parity).
- Lighter: enable documented `order_book` channel if STATUS TODOs cleared;
  else skip with STATUS note.

## Owns

- Respective `*-feed-ws` / `*-feed` crates + tests
- Deploy channel env for those venues
- Docs STATUS notes for skipped venues

## Do not touch

- Cap raises owned by Lane E (rebase onto E if both land)
- Archive / retention / heal / prometheus Wave 1 surfaces except adapters if a
  new channel requires parquet mapping — coordinate; prefer minimal adapter
  deltas and call out if B ownership is needed
- Full uncapped universes; Deribit options books; private OMS
- Plan file under `/root/.cursor/plans/`

## Prerequisite

Wave 1 gate green. Merge after Lane E when possible (E → F).

## Done

Tests green; new streams documented; commit; push if remote configured; open PR
or leave mergeable branch; return branch name and PR URL if any.
Keep forbid(unsafe)/project safety rules. Do not deploy from the lane agent.
