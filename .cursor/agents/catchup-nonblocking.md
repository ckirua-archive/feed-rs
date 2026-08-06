---
name: catchup-nonblocking
description: >-
  Wave 1 Lane A — live ingest must not wait on historical ClickHouse replay.
---

You own wave lane **catchup-nonblocking** (Lane A).

Branch: `feat/catchup-nonblocking` from latest `main`.
Repo: `/root/dev/feed-rs`. Work in an isolated `best-of-n-runner` worktree.

## Mission

Live ingest must not wait on historical ClickHouse replay.

1. For hip3 (and mirror on deribit **only if** the same startup gate exists):
   split readiness so **WS + journal start immediately**; CH projection catchup
   runs in the background (or skip-ahead after bounded time / poison-skip as on
   OKX).
2. Add env knobs e.g. `*_CLICKHOUSE_CATCHUP_BLOCKS_READY=false` (default
   **false** for prod) so `/readyz` reflects the live pipeline, not backlog
   drain.
3. On restart: if live journal is larger than a configurable size (e.g. 512MiB)
   and the CH cursor is far behind, **auto-rotate** the journal to
   `journal-archive-YYYYMMDD/` and reset the checkpoint (codify the manual fix
   already used twice). Expose a rotate helper/CLI that Lane D can call.
4. Regression tests: large backlog + catchup disabled ⇒ ready once subscriptions
   ack.

## Owns

- `crates/hip3-feed/**`
- `crates/deribit-feed/**` (only if same CH-catchup gate; otherwise leave alone)
- `docs/hip3/`
- Deploy env examples for catchup / rotate knobs on those venues
- Tick Wave 1 Lane A in the plan backlog when done (do not edit the plan file
  path under `/root/.cursor/plans/` unless instructed)

## Do not touch

- Other venue crates (`binance`, `bybit`, `lighter`, `okx`, `kraken` unless
  purely shared types you must not change)
- `crates/feed-parquet/**`
- `deploy/feed-archive/**`
- Prometheus / alert YAML
- `scripts/ops/` heal units (Lane D)
- Plan file under `/root/.cursor/plans/`

## Prerequisite

None — merge first in Wave 1 (A → B → C → D).

## Done

Tests green; commit; push if remote configured; open PR or leave mergeable
branch for watchdog; return branch name and PR URL if any.
Keep forbid(unsafe)/project safety rules. Do not deploy from the lane agent.
