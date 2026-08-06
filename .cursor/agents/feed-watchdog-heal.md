---
name: feed-watchdog-heal
description: >-
  Wave 1 Lane D — host self-heals common feed failures with rate limits.
---

You own wave lane **feed-watchdog-heal** (Lane D).

Branch: `feat/feed-watchdog-heal` from latest `main`.
Repo: `/root/dev/feed-rs`. Work in an isolated `best-of-n-runner` worktree.

## Mission

Host self-heals common failures.

1. Small systemd timer + script (or extend existing) that every 5m: if a LIVE
   feed `/readyz` is false for ≥2 consecutive checks **or** journal mtime is
   stale ≥10m → `systemctl restart <unit>` with rate limit (max 3/hour/unit) +
   log to journald.
2. Special-case hip3: if not ready and journal &gt; threshold, call the **Lane A**
   rotate helper instead of blind restart loops.
3. Do **not** restart during active archive if that races writes — coordinate
   with Lane B’s rotate locks / flags.

## Owns

- `scripts/ops/` (new)
- `deploy/ops/` units/timers

## Do not touch

- Venue crate sources (`crates/*-feed*`) — use A's rotate CLI/env only
- `crates/feed-parquet/**` internals (respect B's locks)
- Prometheus alert rule authoring (Lane C) except optional metrics the heal
  script already exposes if needed — prefer not to own alert YAML
- Plan file under `/root/.cursor/plans/`

## Prerequisite

Merge last in Wave 1 (A → B → C → D). Develop in parallel against A's documented
rotate interface; rebase after A/B land so hip3 rotate + archive locks exist.

## Done

Units/scripts reviewed; dry-run or unit tests where feasible; commit; push if
remote configured; open PR or leave mergeable branch for watchdog; return
branch name and PR URL if any.
Keep forbid(unsafe)/project safety rules. Do not deploy from the lane agent.
