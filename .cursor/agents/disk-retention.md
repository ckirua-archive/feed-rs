---
name: disk-retention
description: >-
  Wave 1 Lane B — local disk never silently fills; S3 is source of truth for
  cold data.
---

You own wave lane **disk-retention** (Lane B).

Branch: `feat/disk-retention` from latest `main`.
Repo: `/root/dev/feed-rs`. Work in an isolated `best-of-n-runner` worktree.

## Mission

Local disk never silently fills; S3 is source of truth for cold data.

1. Harden `deploy/feed-archive/feed-archive-lifecycle.env.example`: confirm
   timers enabled, grace days, free-byte targets match ~900G root (keep
   ≥200–300G free as today).
2. Per-venue **journal retention after verified Parquet+S3**: trim/rotate OKX
   JSONL and msgpack journals once the archive cursor is past EOF (or max
   age/size).
3. One-shot reclaim of leftover `journal-archive-*` older than N days if S3
   inventory says synced.
4. Document ops so “never restart mid-catchup without rotate” becomes
   unnecessary after Lane A (cross-link A's rotate helper; do not reimplement
   hip3 catchup).

## Owns

- `crates/feed-parquet/**`
- `deploy/feed-archive/**`
- Host `/etc/feed-archive/**` only at Wave 1 deploy gate (watchdog/orchestrator
  applies; lane may document the recipe)

## Do not touch

- Venue feed crate sources (`crates/*-feed*`) — Lane A owns catchup/rotate
- Prometheus scrape/alert files outside archive alerts you already own under
  `deploy/feed-archive/`
- `scripts/ops/` heal units (Lane D) — coordinate rotate locks with D via
  documented lock/flag, do not edit D's units
- Plan file under `/root/.cursor/plans/`

## Prerequisite

Lane A should merge first when both are ready (merge order A → B). You may
develop in parallel; rebase onto `main` after A merges if needed.

## Done

Tests green; commit; push if remote configured; open PR or leave mergeable
branch for watchdog; return branch name and PR URL if any.
Keep forbid(unsafe)/project safety rules. Do not deploy from the lane agent.
