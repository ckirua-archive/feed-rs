# Kraken feed next steps

## 24–72 hour service soak

Run the deployed service under systemd with the reviewed production environment:

```sh
sudo systemctl daemon-reload
sudo systemctl restart kraken-feed.service
sudo systemctl is-active kraken-feed.service
curl --fail --silent http://127.0.0.1:6204/readyz
```

Record the start time and sample the service at least every 15 minutes for the
full soak:

```sh
while sleep 900; do
  date --iso-8601=seconds
  systemctl is-active kraken-feed.service
  curl --fail --silent http://127.0.0.1:6204/readyz
  curl --fail --silent http://127.0.0.1:6204/metrics
  stat --format='journal_bytes=%s' /var/lib/kraken-feed/journal/events.journal
  journalctl -u kraken-feed.service --since '15 minutes ago' --no-pager \
    | grep -E 'Error|error|reconnect|ClickHouse batch failed|unknown' || true
done
```

Do not run the loop detached without an external supervisor. Preserve its
output with the operational evidence for the soak window.

## Acceptance criteria

- `kraken-feed.service` remains active for the entire window.
- `/readyz` remains `{"ready":true}` except during a documented upstream fault.
- `kraken_feed_unknown_events_total` remains zero.
- WebSocket reconnects are bounded and explainable.
- A transient Futures or Spot WebSocket I/O/protocol disconnect is recovered
  internally by reconnecting and resubscribing; readiness may go non-ready
  during recovery and returns to ready after the required subscriptions are
  restored, without a service restart.
- Any service restart during the soak is attributable to exhausted configured
  reconnect attempts or another fatal error, not to a single transient
  WebSocket reset.
- Journal bytes grow monotonically and remain within the available disk budget.
- ClickHouse `feed_events FINAL` rows and journal-managed rows continue to grow.
- No journal I/O errors, persistence worker failures, or unexplained restarts.
- CPU, memory, and file-descriptor usage remain stable.

## Periodic reconciliation

Use credentials from the root-owned service environment; do not paste them into
shell history or evidence:

```sh
set -a
. /etc/kraken-feed/kraken-feed.env
set +a
python3 scripts/reconcile-persistence.py \
  /var/lib/kraken-feed/journal/events.journal
```

The command compares journal records with feed-managed ClickHouse rows using
`FINAL`. Historical sequence resets and duplicate event IDs are reported and
are not silently treated as new data.

## Recovery drills during or after the soak

Perform each separately and record readiness, journal growth, service state, and
ClickHouse counts:

1. Stop and restart ClickHouse.
2. Restart the feed with the existing journal to trigger replay.
3. Exercise an individual Futures WebSocket disconnect.
4. Exercise an individual Spot WebSocket disconnect.
5. Send a malformed TCP frame and disconnect a TCP client during a write.
6. Validate journal behavior on a controlled quota/full-disk test filesystem.

After a ClickHouse outage, restart the feed if necessary to trigger the
journal replay worker, then run reconciliation. Replay is at-least-once and is
safe for new records because `feed_events` uses `event_id` deduplication.

## Known limitations

- Historical records written before monotonic sequence allocation can share
  deterministic IDs. The migration retains a backup table and reports the
  collision count; it does not reconstruct missing historical identities.
- ClickHouse rows missed during an outage are recovered by startup replay, not
  by a separate continuously running replay daemon.
- Keep the retained pre-migration ClickHouse backup until the soak and
  reconciliation evidence are accepted.
