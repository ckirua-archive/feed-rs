# Kraken feed acceptance: 24–72 hour soak and recovery drills

This is an execution procedure, not live evidence. A run is accepted only when
its timestamped evidence directory contains the samples, command output, logs,
and reconciliation results described below. Existing bounded live checks and
accelerated installation validation do not satisfy this procedure.

Choose a window of at least 24 hours (72 hours preferred). Perform drills one at
a time. Never enable a fault-injection command by default in a service unit,
environment file, shell profile, or monitoring job.

## Prerequisites and evidence setup

Obtain root access to restart `kraken-feed.service`, an approved maintenance
and fault-injection window, the installed release binary/unit, and a reviewed
root-owned `/etc/kraken-feed/kraken-feed.env`. Confirm the `kraken-feed` account
can write `/var/lib/kraken-feed/journal/events.journal`, outbound DNS/HTTPS
access to the configured Futures and Spot endpoints, and enough journal disk
budget for the window. ClickHouse restart/accounting drills require
`KRAKEN_CLICKHOUSE_ENABLED=true` and access to the isolated `kraken_eu` database;
otherwise record those drills as **blocked**, never as passed. The host must
also provide `curl`, `systemctl`, `journalctl`, `ss`, `ps`, `stat`, `df`, Python
3, and (for network drills) `nft` and `getent`.

Do not print/copy the environment file or put credentials in command lines,
shell history, or evidence. Use a root-only evidence directory and record its
path in the change ticket:

```sh
set +x
set +o history 2>/dev/null || true
EVIDENCE_ROOT=/var/log/kraken-feed/acceptance-$(date -u +%Y%m%dT%H%M%SZ)
install -d -o root -g root -m 0700 "$EVIDENCE_ROOT"
printf 'evidence_dir=%s\nstarted_at=%s\n' "$EVIDENCE_ROOT" \
  "$(date --iso-8601=seconds --utc)" | tee "$EVIDENCE_ROOT/run.meta"
systemd-analyze verify deploy/kraken/kraken-feed.service \
  >"$EVIDENCE_ROOT/unit-verify.txt" 2>&1
sudo systemctl show kraken-feed.service \
  -p ActiveState -p SubState -p MainPID -p NRestarts -p LimitNOFILE \
  >"$EVIDENCE_ROOT/unit-before.txt"
sudo journalctl -u kraken-feed.service --since '1 hour ago' --no-pager \
  >"$EVIDENCE_ROOT/journal-before.txt"
sudo journalctl --disk-usage >"$EVIDENCE_ROOT/journal-disk-before.txt"
df -P /var/lib/kraken-feed >"$EVIDENCE_ROOT/filesystem-before.txt"
```

If verification/prerequisites fail, stop and record the failure. Capture a
baseline without exposing the environment:

```sh
curl --fail --silent http://127.0.0.1:6204/healthz >"$EVIDENCE_ROOT/baseline-healthz.json"
curl --fail --silent http://127.0.0.1:6204/readyz >"$EVIDENCE_ROOT/baseline-readyz.json"
curl --fail --silent http://127.0.0.1:6204/metrics >"$EVIDENCE_ROOT/baseline-metrics.prom"
stat --format='observed_at=%y journal_bytes=%s path=%n' \
  /var/lib/kraken-feed/journal/events.journal >"$EVIDENCE_ROOT/baseline-journal.stat"
ss -ltnp '( sport = :6203 or sport = :6204 )' >"$EVIDENCE_ROOT/baseline-listeners.txt"
```

When ClickHouse is enabled, source the secret file without tracing; the
reconciliation output contains no credentials:

```sh
set +x
. /etc/kraken-feed/kraken-feed.env
set +o history 2>/dev/null || true
python3 scripts/kraken/reconcile-persistence.py --json \
  /var/lib/kraken-feed/journal/events.journal \
  >"$EVIDENCE_ROOT/baseline-reconciliation.json" \
  2>"$EVIDENCE_ROOT/baseline-reconciliation.err"
```

For a legacy `MergeTree` table, inspect the migration plan before the window.
The default is non-destructive; do not use `--apply --swap` as part of the
soak:

```sh
python3 scripts/kraken/migrate-feed-events.py --database kraken_eu \
  >"$EVIDENCE_ROOT/migration-plan.txt" 2>"$EVIDENCE_ROOT/migration-plan.err"
```

## Soak start and 15-minute sampling

Set `SOAK_HOURS` to `24`, `48`, or `72`. Restart only at the deliberate start.
Keep the sampler attached to `tmux`, `screen`, or an approved operator
session; do not leave an unsupervised detached loop running.

```sh
SOAK_HOURS=24
SAMPLES=$((SOAK_HOURS * 4))
sudo systemctl daemon-reload
sudo systemctl restart kraken-feed.service
for sample in $(seq 0 "$SAMPLES"); do
  stamp=$(date --iso-8601=seconds --utc)
  pid=$(systemctl show -p MainPID --value kraken-feed.service)
  {
    printf '\n=== sample=%s observed_at=%s pid=%s ===\n' "$sample" "$stamp" "$pid"
    systemctl is-active kraken-feed.service
    curl --fail --silent http://127.0.0.1:6204/healthz
    curl --fail --silent http://127.0.0.1:6204/readyz
    curl --fail --silent http://127.0.0.1:6204/metrics
    stat --format='journal_bytes=%s mtime=%y path=%n' /var/lib/kraken-feed/journal/events.journal
    df -P /var/lib/kraken-feed
    ps -p "$pid" -o pid=,etime=,%cpu=,%mem=,rss=,vsz=,nlwp=,stat=,cmd=
    printf 'open_fds='; find "/proc/$pid/fd" -maxdepth 1 -type l 2>/dev/null | wc -l
    ss -ltnp '( sport = :6203 or sport = :6204 )'
    journalctl -u kraken-feed.service --since '15 minutes ago' --no-pager \
      | grep -E -i 'error|reconnect|unknown|journal|clickhouse|malformed|disconnect' || true
  } >>"$EVIDENCE_ROOT/soak-samples.log" 2>&1
  [ "$sample" -lt "$SAMPLES" ] && sleep 900
done
```

If ClickHouse is enabled, reconcile at every sample (or at least hourly). A
non-zero exit is evidence of a mismatch, not a reason to discard output:

```sh
for sample in $(seq 0 "$SAMPLES"); do
  {
    printf 'observed_at=%s sample=%s\n' "$(date --iso-8601=seconds --utc)" "$sample"
    python3 scripts/kraken/reconcile-persistence.py --json \
      /var/lib/kraken-feed/journal/events.journal
  } >"$EVIDENCE_ROOT/reconcile-${sample}.json" \
    2>"$EVIDENCE_ROOT/reconcile-${sample}.err" || \
    printf 'reconciliation_exit=%s\n' "$?" >>"$EVIDENCE_ROOT/reconcile-${sample}.err"
  [ "$sample" -lt "$SAMPLES" ] && sleep 900
done
```

Pass the soak only when evidence shows: the unit is active throughout; health
is successful; ready is `{"ready":true}` at baseline/end/after recovery; any
non-ready interval is linked to an upstream drill and returns to ready;
`kraken_feed_unknown_events_total` is unchanged (normally zero); reconnects
are bounded and explainable; journal bytes never decrease and stay within the
approved disk budget; events and journal-managed `feed_events FINAL` rows grow;
reconciliation matches count, sequence bounds, event counts, and symbol counts
after replay; and CPU, RSS, threads, and open FDs stay below approved limits
without an unexplained trend. Any restart must be attributable to a documented
fatal error/exhausted bounded reconnect policy, not a transient reset. Report
raw historical sequence collisions rather than silently treating them as new.

## Common drill evidence

For every drill create `drill-N-name.before`, `.during`, `.after`, and
`.restore` files under `$EVIDENCE_ROOT`. Every file starts with a UTC timestamp
and operator/command. Capture service state, health/readiness, metrics, journal
bytes, `df -P`, relevant journal lines, and (when enabled) reconciliation:

```sh
capture() {
  name=$1; file=$2
  {
    printf 'observed_at=%s name=%s\n' "$(date --iso-8601=seconds --utc)" "$name"
    systemctl is-active kraken-feed.service
    curl --silent --show-error http://127.0.0.1:6204/healthz
    curl --silent --show-error http://127.0.0.1:6204/readyz || true
    curl --silent --show-error http://127.0.0.1:6204/metrics
    stat --format='journal_bytes=%s mtime=%y path=%n' /var/lib/kraken-feed/journal/events.journal
    df -P /var/lib/kraken-feed
    journalctl -u kraken-feed.service --since '10 minutes ago' --no-pager
    [ "${KRAKEN_CLICKHOUSE_ENABLED:-false}" = true ] && \
      python3 scripts/kraken/reconcile-persistence.py --json || true
  } >"$EVIDENCE_ROOT/$file" 2>&1
}
```

### 1. ClickHouse stop/restart

Prerequisites are ClickHouse operator approval, a confirmed
`clickhouse-server.service` name, and ClickHouse enabled in the reviewed
environment. Capture before-state, stop only ClickHouse for 30 seconds, then
start it and wait for `/ping`:

```sh
capture ch-before drill-1-clickhouse.before
sudo systemctl stop clickhouse-server.service
sleep 30; capture ch-during drill-1-clickhouse.during
sudo systemctl start clickhouse-server.service
until curl --fail --silent "http://${CLICKHOUSE_HOST:-127.0.0.1}:${CLICKHOUSE_HTTP_PORT:-8123}/ping" | grep -q '^Ok'; do sleep 5; done
sleep 30; capture ch-after drill-1-clickhouse.after
```

Pass if the feed stays active, journal bytes continue growing, readiness
recovers, and ClickHouse errors are attributable to the outage. After ClickHouse
returns, reconciliation must match or show a bounded outage backlog that is
delivered after documented replay. Fail on journal I/O failure, unexplained
restart, lost journal bytes, or a permanent mismatch. Restore by leaving
ClickHouse running, removing temporary overrides, and capturing status/final
reconciliation.

### 2. Feed restart and journal replay

Capture baseline size/reconciliation, then intentionally restart:

```sh
capture feed-before drill-2-feed-restart.before
sudo systemctl restart kraken-feed.service
sleep 10; capture feed-after drill-2-feed-restart.after
```

Pass if the existing journal remains readable and does not shrink, readiness
returns, new sequences continue above the journal maximum, and `FINAL`
reconciliation matches after startup replay drains. Fail on decode/truncation,
sequence regression, unknown increase, or a mismatch remaining after replay.
Restore by leaving the unit enabled/active and capturing final state.

### 3. Individual Futures WebSocket disconnect

Use the approved host from `KRAKEN_FUTURES_WS_URL` (the example hostname may
differ), resolve one address, and install a temporary output rule only with a
console available for restoration. The rule is never a default:

```sh
FUTURES_IP=$(getent ahostsv4 futures.kraken.com | awk 'NR==1{print $1}'); test -n "$FUTURES_IP"
capture futures-before drill-3-futures.before
sudo nft add table inet kraken-acceptance
sudo nft 'add chain inet kraken-acceptance output { type filter hook output priority 0; policy accept; }'
sudo nft add rule inet kraken-acceptance output ip daddr "$FUTURES_IP" tcp dport 443 counter drop
trap 'sudo nft delete table inet kraken-acceptance 2>/dev/null || true' EXIT INT TERM
sleep 30; capture futures-during drill-3-futures.during
sudo nft delete table inet kraken-acceptance; trap - EXIT INT TERM
sleep 60; capture futures-after drill-3-futures.after
```

Pass if only Futures reconnects, Spot remains healthy, readiness is non-ready
only while Futures subscriptions are absent, resubscription completes, and
readiness returns without a systemd restart. Fail on a reconnect storm,
permanent non-ready state, unknown increase, service restart, or a rule left
installed. Restore by verifying the acceptance table is absent and capturing
normal state.

### 4. Individual Spot WebSocket disconnect

Repeat the Futures procedure using the reviewed Spot WebSocket hostname
(normally `ws.kraken.com`), `SPOT_IP`, and files `drill-4-spot.*`. Pass if only
Spot reconnects, Futures flow remains healthy, Spot resubscribes, readiness
returns, and no service restart occurs. Apply the same failure/restoration
criteria. If Spot is disabled, mark this drill not applicable with a reason,
not passed.

### 5. Malformed TCP input and client disconnect during write

Use only a few throw-away loopback clients; never send this payload to Kraken.
The feed listener is an outbound stream, so the malformed bytes are isolated to
the client while the reset exercises server write handling:

```sh
capture tcp-before drill-5-tcp.before
python3 - <<'PY' >"$EVIDENCE_ROOT/drill-5-tcp.injector.log" 2>&1
import socket, struct, time
addr = ("127.0.0.1", 6203)
with socket.create_connection(addr, timeout=5) as s:
    s.sendall(struct.pack(">I", 8) + b"\xff\x00not-msg")
    s.shutdown(socket.SHUT_WR)
s = socket.create_connection(addr, timeout=5)
s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
s.close(); time.sleep(2)
PY
sleep 15; capture tcp-after drill-5-tcp.after
```

Pass if the feed remains active/ready, a normal client can connect afterward,
there is no journal/persistence error, and FDs return to baseline. Bounded
client/decoder errors attributable to this injector are acceptable. Fail on a
restart, FD leak, journal corruption, or unknown increase. Restore requires no
persistent change and no remaining injector clients.

### 6. Controlled journal-full behavior

Use a separate temporary filesystem and isolated process. Never fill
`/var/lib/kraken-feed`, the host root filesystem, or the live service journal.
Record production state first; if disposable mounts are unavailable, mark this
as blocked:

```sh
capture production-before drill-6-journal-full.production-before
TEST_MOUNT=/run/kraken-feed-journal-full
sudo install -d -o kraken-feed -g kraken-feed -m 0750 "$TEST_MOUNT"
sudo mount -t tmpfs -o size=8M,mode=0750,uid=kraken-feed,gid=kraken-feed kraken-feed-acceptance "$TEST_MOUNT"
sudo -u kraken-feed env KRAKEN_FEED_LIVE=true KRAKEN_CLICKHOUSE_ENABLED=false \
  KRAKEN_FEED_PORT=16203 KRAKEN_HEALTH_PORT=16204 \
  KRAKEN_JOURNAL_PATH="$TEST_MOUNT/events.journal" \
  timeout --signal=INT 90s /opt/kraken-rs/bin/kraken-feed \
  >"$EVIDENCE_ROOT/drill-6-journal-full.process.log" 2>&1 & TEST_PID=$!
sleep 20
sudo dd if=/dev/zero of="$TEST_MOUNT/filler" bs=1M count=7 status=none
wait "$TEST_PID"; test $? -ne 0 || true
df -P "$TEST_MOUNT" >"$EVIDENCE_ROOT/drill-6-journal-full.full-df"
sudo rm -f "$TEST_MOUNT/filler"; sudo umount "$TEST_MOUNT"
capture production-after drill-6-journal-full.production-after
```

Pass if the isolated process reports bounded journal I/O/full-filesystem
failure or becomes non-ready, does not claim successful persistence, and the
production service remains active/ready and its original journal grows. Fail
if the live service is affected, the failure is silently ignored, or the mount
cannot be removed. Restoration is complete only after
`mountpoint -q "$TEST_MOUNT"` is false, the production unit is active, and
production journal/final reconciliation are captured. Retain any partial test
journal as evidence; never copy it over production.

## End-of-window shutdown and report

Capture a final sample, final reconciliation, filesystem usage, and complete
unit journal. If stopping after the window, use the normal signal and verify:

```sh
capture final final.before-shutdown
sudo systemctl stop kraken-feed.service
sudo systemctl is-active kraken-feed.service >"$EVIDENCE_ROOT/final.is-active" || true
sudo journalctl -u kraken-feed.service --since "$STARTED_AT" --no-pager \
  >"$EVIDENCE_ROOT/service-journal.complete"
stat --format='observed_at=%y journal_bytes=%s path=%n' \
  /var/lib/kraken-feed/journal/events.journal >"$EVIDENCE_ROOT/final-journal.stat"
```

The report MUST list start/end timestamps, every non-ready interval, reconnect
and drill, journal deltas, CPU/RSS/FD extrema, ClickHouse row/reconciliation
results, unknown/malformed events, faults, restoration commands, and blockers.
A missing prerequisite or unavailable live dependency is a concrete **blocked**
result. Do not convert deterministic tests, accelerated installation checks, or
an incomplete soak into live proof.
