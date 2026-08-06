# Wave orchestration: hands-off ops → coverage

Plan source: `/root/.cursor/plans/hands-off_feed_waves_72947c9a.plan.md`

Skill: `/root/.cursor/skills/orchestrate-agent-waves/SKILL.md`

## Waves

| Wave | Lanes | Gate |
|------|-------|------|
| 1 — ops | A catchup-nonblocking, B disk-retention, C prometheus-alerts, D feed-watchdog-heal (parallel worktrees; max 4) | all 7 `/readyz` ready; archive timer success + `conflicts=0`; Prometheus rules loaded; flat-journal → heal restart; disk free ≥200G; overnight without manual SSH |
| 2 — coverage | E raise-caps, F add-depth | new streams in journal+CH; archive adapters green; disk growth within retention envelope |

**Do not launch Wave 2 until Wave 1 is fully merged, deployed, and the Wave 1 gate is green.**

## Merge order

### Wave 1

1. `feat/catchup-nonblocking` (Lane A)
2. `feat/disk-retention` (Lane B)
3. `feat/prometheus-alerts` (Lane C)
4. `feat/feed-watchdog-heal` (Lane D)

### Wave 2 (after Wave 1 gate)

1. `feat/raise-caps` (Lane E)
2. `feat/add-depth` (Lane F)

Merges are local (no GitHub PR required unless a lane opens one): from the
primary checkout `/root/dev/feed-rs`, `git merge --no-ff <branch>`; resolve
trivial workspace-member / lock conflicts by union; rerun relevant tests before
the next merge. Merge order ≠ finish order — wait for the next-in-order branch.

## File ownership

| Lane | Owns | Must not touch |
|------|------|----------------|
| A catchup-nonblocking | `crates/hip3-feed/**`, `crates/deribit-feed/**` (only if same CH-catchup gate), `docs/hip3/`, deploy env examples for catchup/rotate knobs | other venues, `feed-parquet`, prometheus/alerts, ops heal units |
| B disk-retention | `crates/feed-parquet/**`, `deploy/feed-archive/**`, host `/etc/feed-archive/**` (deploy gate) | venue feed crates, prometheus scrape/alert files outside archive |
| C prometheus-alerts | `deploy/**/prometheus*.yml`, `deploy/**/*alerts*.yml`, host prometheus config only | venue crate sources, feed-parquet logic, heal scripts |
| D feed-watchdog-heal | `scripts/ops/` (new), `deploy/ops/` units/timers | venue crate sources (uses A's rotate CLI/env); do not race B's archive rotate locks |
| E raise-caps | deploy env examples + live `/etc/*/env`; docs STATUS; tiny config default bumps only if example-synced | depth channel enablement (Lane F) |
| F add-depth | respective `*-feed-ws` / `*-feed` crates + tests + deploy channel env | uncapped universes; private OMS |

Root `Cargo.toml` / `Cargo.lock` edits only when a lane adds packages; watchdog
resolves member-list conflicts on merge.

## Deploy recipe (after each Wave 1 merge)

1. `cargo build --release` for affected packages (or workspace if shared).
2. Install binaries / units / env / prometheus rules as the lane documents.
3. Restart **affected** systemd units (install scripts that `enable --now` often
   do **not** restart a running unit — always restart when deploy is required).
4. Verify: `/readyz` for touched feeds; journal growth (or archive/S3 as
   applicable); smoke Prometheus reload if Lane C.
5. On failure: rollback prior binary / previous release symlink; hotfix PR if
   code bug — do not leave restart storms.

Wave 2 deploy: env-first for caps; channel env + binary for depth; monitor disk
24h after E; rollback env if growth exceeds budget.

## Watchdog

- Charter: `.cursor/agents/feed-watchdog.md`
- Sentinel: `AGENT_LOOP_TICK_feedrs_handsoff`
- Interval: 5 minutes; primary wake is lane-completion notifications
- Stop when Wave 2 gate passes (or Wave 1 stop if coverage deferred) and
  seven feeds stay ready without SSH

## Explicit non-goals

- Private OMS / account fills
- Deribit options books
- Full uncapped spot universes
- Research notebook UI
