# Feed watchdog heal (Lane D)

Host self-heal for LIVE public feeds: rate-limited `systemctl restart` on
sustained `/readyz` failures or stale journals, plus a hip3 large-journal path
that calls **Lane A's** rotate helper instead of restart loops.

Operator entrypoint for the full seven-venue stack:
[`docs/DEPLOY.md`](../../docs/DEPLOY.md).

## Units

| Artifact | Role |
|----------|------|
| `deploy/ops/feed-watchdog-heal.timer` | Every 5 minutes |
| `deploy/ops/feed-watchdog-heal.service` | oneshot → `feed-watchdog-heal.sh` |
| `deploy/ops/feed-watchdog-heal.env.example` | Tunables → `/etc/feed-ops/feed-watchdog-heal.env` |
| `scripts/ops/feed-watchdog-heal.sh` | Heal logic |
| `scripts/ops/hip3-journal-rotate.sh` | Adapter to Lane A's rotate CLI |

Install (as root, after merge/deploy gate):

```bash
./deploy/ops/install.sh
systemctl enable --now feed-watchdog-heal.timer
```

## Heal rules

For each configured LIVE feed (unit active and `*_FEED_LIVE` not `false`):

1. Probe `http://<health>/readyz`.
2. If not ready for **≥2 consecutive** timer ticks **or** journal mtime is
   stale for **≥10 minutes** → heal action.
3. Rate limit: **max 3 restarts (or rotate attempts) per unit per rolling hour**.
4. Never heal while archive maintenance / journal-rotate locks are held (Lane B).

Hip3 special case: if `/readyz` is not ready **and** live journal bytes exceed
`HIP3_ROTATE_JOURNAL_BYTES` (default 512MiB), call the rotate adapter **instead
of** `systemctl restart`. Blind restart loops are explicitly avoided.

## Rate limits (summary)

| Limit | Default | Env |
|-------|---------|-----|
| Consecutive not-ready ticks before heal | 2 | `FEED_WATCHDOG_READY_STREAK` |
| Journal mtime stale | 600s | `FEED_WATCHDOG_JOURNAL_STALE_SECS` |
| Actions per unit per rolling hour | 3 | `FEED_WATCHDOG_MAX_ACTIONS_PER_HOUR` |
| `/readyz` curl timeout | 3s | `FEED_WATCHDOG_CURL_TIMEOUT_SECS` |

Production: `FEED_WATCHDOG_DRY_RUN=0`. Set `1` only for logging without
`systemctl restart` (rotate adapter still dry-runs).

## Lane A rotate interface (contract)

Lane A owns the real helper. Lane D only invokes it.

### Discovery order

1. `$HIP3_JOURNAL_ROTATE_HELPER` if set and executable
2. `/opt/hip3/bin/hip3-journal-rotate` if executable
3. Otherwise adapter exits `3` (helper missing) — heal **does not** fall back
   to restart when the large-journal path is selected

Repo adapter (calls the helper above):
`scripts/ops/hip3-journal-rotate.sh`.

### CLI

```text
hip3-journal-rotate \
  --journal-dir <path> \
  [--min-bytes <N>] \
  [--archive-prefix journal-archive] \
  [--dry-run]
```

Semantics expected from A:

- Move oversized live journal segments under
  `<journal-dir>/../journal-archive-YYYYMMDD/` (or equivalent documented layout)
- Reset the ClickHouse projection checkpoint as A defines
- Must refuse to mutate while Lane B's journal-rotate / archive locks are held
- Exit `0` on success (or successful dry-run), `2` when rotate is not needed,
  non-zero on hard failure

### Env knobs (heal side)

| Variable | Default | Meaning |
|----------|---------|---------|
| `HIP3_JOURNAL_ROTATE_HELPER` | (empty) | Absolute path to A's binary/script |
| `HIP3_ROTATE_JOURNAL_BYTES` | `536870912` | Size gate for rotate-vs-restart |
| `HIP3_JOURNAL_DIR` | `/var/lib/hip3-feed/journal` | Live journal root |

## Lane B lock coordination

Before restart or rotate, the heal script non-blockingly probes:

| Lock | Path (override via env) |
|------|-------------------------|
| Archive maintenance | `/run/feed-archive/maintenance.lock` |
| Journal rotate (B) | `/run/feed-archive/journal-rotate.lock` |

If either flock is held, or `feed-archive-venues.service` /
`feed-archive-maintenance.service` is `activating`/`active` (oneshot running),
heal skips that tick for the unit and logs to journald.

Lane B should take `journal-rotate.lock` around any journal trim/rotate that
races feed writers; D never creates those locks itself.

## State

Under `FEED_WATCHDOG_STATE_DIR` (default `/var/lib/feed-watchdog-heal`):

- `streak/<unit>` — consecutive not-ready count
- `actions/<unit>.log` — epoch timestamps of heal actions (rate limit)

## Dry-run / tests

```bash
FEED_WATCHDOG_DRY_RUN=1 ./scripts/ops/feed-watchdog-heal.sh
./scripts/ops/test_feed_watchdog_heal.sh
```
