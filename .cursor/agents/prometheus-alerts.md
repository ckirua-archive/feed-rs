---
name: prometheus-alerts
description: >-
  Wave 1 Lane C — page on dead feeds / flat journals / archive failure without
  SSH.
---

You own wave lane **prometheus-alerts** (Lane C).

Branch: `feat/prometheus-alerts` from latest `main`.
Repo: `/root/dev/feed-rs`. Work in an isolated `best-of-n-runner` worktree.

## Mission

Page on dead feeds / flat journals / archive failure without SSH.

1. Install scrape configs + alert rules for **all seven** feeds + archive.
   Reuse `deploy/deribit/alerts-deribit-feed.yml`,
   `deploy/feed-archive/archive-alerts.yml`; add missing
   bybit / lighter / okx / hip3 / binance (and kraken if not already covered).
2. Alerts (minimum):
   - unit down / `/readyz` not ready ≥5m
   - `journal_writes` flat ≥10m while LIVE
   - CH insert failures / dead-letters rising
   - archive timer failed
   - S3 `conflicts!=0`
   - disk ≥70/80/90%
3. Wire into `/etc/prometheus/prometheus.yml` recipe in-repo; document reload.
   Smoke that rules load (watchdog applies host reload at deploy).

## Owns

- `deploy/**/prometheus*.yml`
- `deploy/**/*alerts*.yml`
- Host prometheus config **only** at deploy gate (document paths; do not
  require SSH secrets in commits)

## Do not touch

- Venue crate sources
- `crates/feed-parquet/**` business logic (archive alert YAML under
  `deploy/feed-archive/` is OK)
- `scripts/ops/` heal units (Lane D)
- Plan file under `/root/.cursor/plans/`

## Prerequisite

Merge after A and B when those PRs are ready (order A → B → C → D). Develop in
parallel; rebase onto `main` after prior merges.

## Done

Rules validate / documented smoke; commit; push if remote configured; open PR
or leave mergeable branch for watchdog; return branch name and PR URL if any.
Keep forbid(unsafe)/project safety rules. Do not deploy from the lane agent.
