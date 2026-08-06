---
name: feed-watchdog
description: >-
  Per-tick checklist for the hands-off feed-rs orchestrator watchdog
  (sentinel AGENT_LOOP_TICK_feedrs_handsoff).
---

Per tick (5m). Plan: `/root/.cursor/plans/hands-off_feed_waves_72947c9a.plan.md`.
Orchestration: `.cursor/agents/ORCHESTRATION.md`.

1. **Inventory:** open lane worktrees/branches
   (`git -C /root/dev/feed-rs worktree list`, `git branch -a`), lane agent
   status, service health for all seven feeds + archive:
   `binance-feed bybit-feed deribit-feed hip3-feed kraken-feed lighter-feed okx-feed`
   and archive timers (`feed-archive-venues` / `feed-archive-maintenance`).
   Check disk free (target ≥200G) and Prometheus if Lane C has landed.

2. **Unhealthy deploy:** rollback prior binary / previous release; hotfix PR if
   code bug. Do not leave restart storms.

3. **Merge next-in-order** when that branch is done (Wave 1: A → B → C → D;
   Wave 2: E → F). Test on the lane branch → `git merge --no-ff` into `main`
   from the primary checkout → pull/deploy per
   `.cursor/agents/ORCHESTRATION.md` → verify `/readyz` + journal growth
   (≥30s settle once, not a poll loop). Skip ahead only if the next branch is
   not ready; never merge out of order.

4. **Stuck lane:** no new commit/PR for **two** ticks → resume or relaunch the
   same branch charter (`best-of-n-runner` worktree). Prefer resume over
   re-implementing in the main worktree.

5. **Wave 1 gate** (all must hold before Wave 2):
   - all 7 `/readyz` ready
   - archive timer success + S3 `conflicts=0`
   - Prometheus rules loaded (scrapes + alerts for 7 feeds + archive)
   - simulate flat-journal → heal watchdog restarts (rate-limited)
   - disk free ≥200G
   - leave running overnight without manual SSH

6. **Wave 2:** launch E then F only after Wave 1 gate is green. After E, watch
   disk 24h / rollback env if over budget. Wave 2 gate: new streams in
   journal+CH; archive adapters still green; disk within retention envelope.

7. **Stop:** Wave 2 gate met (or explicit defer of coverage after Wave 1 green).
   Kill the watchdog loop PID; summarize merges, deploys, and remaining risk.
