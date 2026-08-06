---
name: feed-watchdog
description: >-
  Per-tick checklist for the venue-waves orchestrator watchdog.
---

Per tick (5m):

1. Inventory: lane worktrees/branches (`git -C /root/dev/feed-rs worktree list`,
   `git branch -a`), lane agent status, service health
   (`systemctl is-active hip3-feed deribit-feed kraken-feed okx-feed`).
2. If the next branch in merge order (H → B → Y → L) is complete: run that
   lane's tests on its branch, then `git merge --no-ff` into `main` from the
   primary checkout; union `Cargo.toml` member lists on conflict; rerun
   `cargo test --workspace`; only then merge the next.
3. Stuck lane (no new commits for two ticks): resume the lane agent with a
   pointed nudge; relaunch on the same branch only if resume fails.
4. Wave gate: launch Wave 2 lane only after all four Wave 1 branches are merged
   and workspace tests pass.
5. Deploy failures: stop the affected unit, report; do not leave restart storms.
6. Stop: Wave 2 merged + seven feeds active/ready + archive sync conflicts=0.
   Kill the watchdog loop and summarize.
