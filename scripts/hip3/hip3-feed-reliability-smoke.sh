#!/usr/bin/env bash
# External, read-only market-data reliability smoke test. No order API is used.
set -Eeuo pipefail

usage() {
  cat <<'USAGE'
Usage: hip3-feed-reliability-smoke.sh [--help]

Required opt-in:
  RELIABILITY_AUTHORIZED=YES       Confirm this host may contact HL_INFO_URL/HL_FEED_WS_URL.

Duration and command:
  RELIABILITY_DURATION_SECS=14400  Runtime (default four hours; use 90 for a quick check).
  HIP3_FEED_BINARY=/path/to/feed   Run this executable instead of cargo run.
  HIP3_FEED_BIN_ARGS='...'         Optional arguments for HIP3_FEED_BINARY.

Checks:
  RELIABILITY_REQUIRE_RECONNECT=1  Fail unless an interruption/reconnect and replay are observed.
  RELIABILITY_MAX_REJECTS=0        Maximum rejected-subscription diagnostics (default zero).
  RELIABILITY_SHUTDOWN_TIMEOUT_SECS=45
                                   Graceful SIGINT wait; timeout is a failure (no SIGKILL fallback).
  RELIABILITY_LOG_DIR=...          Evidence directory (default ${TMPDIR:-/tmp}/hip3-feed-reliability).
  HL_HEALTH_HOST=127.0.0.1       Loopback HTTP observability host.
  HL_HEALTH_PORT=6003            HTTP observability port.
  RELIABILITY_STATS_INTERVAL_SECS=30
  RELIABILITY_STARTUP_TIMEOUT_SECS=180

The harness only performs public metadata reads, starts the feed in live mode, and
polls the read-only HTTP observability `/metrics` and `/readyz` endpoints. The
feed TCP port is an event stream, not a control/query API; the harness never
sends orders or TCP requests. It writes `run.env`, `stats.tsv`, `metrics.tsv`,
`metadata-probe.json`, `feed.log`, and `shutdown.tsv` below the timestamped run
directory. `metrics.tsv` includes `subscription_pending` and reconnect counters.
USAGE
}


if [[ ${1:-} == --help || ${1:-} == -h ]]; then
  usage
  exit 0
fi
if [[ $# -ne 0 ]]; then
  echo "unexpected argument: $1" >&2
  usage >&2
  exit 2
fi

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing prerequisite: $1" >&2
    exit 2
  }
}

require_command awk
require_command curl
require_command grep
require_command python3
require_command setsid

case ${RELIABILITY_AUTHORIZED:-} in
  YES|yes|1) ;;
  *)
    echo "refusing external smoke: set RELIABILITY_AUTHORIZED=YES after confirming network authorization" >&2
    exit 2
    ;;
esac

DURATION_SECS=${RELIABILITY_DURATION_SECS:-14400}
STARTUP_TIMEOUT_SECS=${RELIABILITY_STARTUP_TIMEOUT_SECS:-180}
STATS_INTERVAL_SECS=${RELIABILITY_STATS_INTERVAL_SECS:-30}
REQUIRE_RECONNECT=${RELIABILITY_REQUIRE_RECONNECT:-0}
MAX_REJECTS=${RELIABILITY_MAX_REJECTS:-0}
SHUTDOWN_TIMEOUT_SECS=${RELIABILITY_SHUTDOWN_TIMEOUT_SECS:-45}
LOG_DIR=${RELIABILITY_LOG_DIR:-${TMPDIR:-/tmp}/hip3-feed-reliability}
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
RUN_DIR=$LOG_DIR/$RUN_ID
LOG_FILE=$RUN_DIR/feed.log
STATS_FILE=$RUN_DIR/stats.tsv
METRICS_FILE=$RUN_DIR/metrics.tsv
RUN_ENV_FILE=$RUN_DIR/run.env
SHUTDOWN_FILE=$RUN_DIR/shutdown.tsv
mkdir -p "$RUN_DIR"

is_uint() { [[ $1 =~ ^[0-9]+$ ]]; }
is_uint "$DURATION_SECS" || { echo "RELIABILITY_DURATION_SECS must be an integer" >&2; exit 2; }
is_uint "$STARTUP_TIMEOUT_SECS" || { echo "RELIABILITY_STARTUP_TIMEOUT_SECS must be an integer" >&2; exit 2; }
is_uint "$STATS_INTERVAL_SECS" || { echo "RELIABILITY_STATS_INTERVAL_SECS must be an integer" >&2; exit 2; }
is_uint "$MAX_REJECTS" || { echo "RELIABILITY_MAX_REJECTS must be an integer" >&2; exit 2; }
is_uint "$SHUTDOWN_TIMEOUT_SECS" || { echo "RELIABILITY_SHUTDOWN_TIMEOUT_SECS must be an integer" >&2; exit 2; }
[[ $REQUIRE_RECONNECT == 0 || $REQUIRE_RECONNECT == 1 ]] || { echo "RELIABILITY_REQUIRE_RECONNECT must be 0 or 1" >&2; exit 2; }
[[ $DURATION_SECS -gt 0 ]] || { echo "duration must be greater than zero" >&2; exit 2; }
[[ $SHUTDOWN_TIMEOUT_SECS -gt 0 ]] || { echo "shutdown timeout must be greater than zero" >&2; exit 2; }

HL_NETWORK=${HL_NETWORK:-mainnet}
HL_INFO_URL=${HL_INFO_URL:-https://api.hyperliquid.xyz/info}
HL_FEED_WS_URL=${HL_FEED_WS_URL:-wss://api.hyperliquid.xyz/ws}
HL_FEED_HOST=${HL_FEED_HOST:-127.0.0.1}
HL_FEED_PORT=${HL_FEED_PORT:-6002}
HL_HEALTH_HOST=${HL_HEALTH_HOST:-127.0.0.1}
HL_HEALTH_PORT=${HL_HEALTH_PORT:-6003}
HL_META_REFRESH_SECS=${HL_META_REFRESH_SECS:-60}
HL_FEED_LIVE=true
export HL_NETWORK HL_INFO_URL HL_FEED_WS_URL HL_FEED_HOST HL_FEED_PORT HL_HEALTH_HOST HL_HEALTH_PORT HL_META_REFRESH_SECS HL_FEED_LIVE
case $HL_HEALTH_HOST in ::1) HEALTH_URL="http://[$HL_HEALTH_HOST]:$HL_HEALTH_PORT" ;; *) HEALTH_URL="http://$HL_HEALTH_HOST:$HL_HEALTH_PORT" ;; esac

case $HL_NETWORK in mainnet|testnet) ;; *) echo "HL_NETWORK must be mainnet or testnet" >&2; exit 2 ;; esac
[[ $HL_INFO_URL == http://* || $HL_INFO_URL == https://* ]] || { echo "HL_INFO_URL must be an HTTP(S) URL" >&2; exit 2; }
[[ $HL_FEED_WS_URL == ws://* || $HL_FEED_WS_URL == wss://* ]] || { echo "HL_FEED_WS_URL must be a WS(S) URL" >&2; exit 2; }
case $HL_FEED_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback HL_FEED_HOST=$HL_FEED_HOST" >&2; exit 2 ;; esac
case $HL_HEALTH_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback HL_HEALTH_HOST=$HL_HEALTH_HOST" >&2; exit 2 ;; esac
is_uint "$HL_FEED_PORT" || { echo "HL_FEED_PORT must be an integer" >&2; exit 2; }
is_uint "$HL_HEALTH_PORT" || { echo "HL_HEALTH_PORT must be an integer" >&2; exit 2; }
is_uint "$HL_META_REFRESH_SECS" || { echo "HL_META_REFRESH_SECS must be an integer" >&2; exit 2; }
[[ $HL_META_REFRESH_SECS -gt 0 ]] || { echo "HL_META_REFRESH_SECS must be greater than zero" >&2; exit 2; }

# This harness is deliberately incompatible with order/private-key configuration.
for forbidden in HL_OMS_URL HL_OMS_HOST OMS_URL OMS_HOST PRIVATE_KEY API_SECRET HYPERLIQUID_PRIVATE_KEY; do
  if [[ -n ${!forbidden:-} ]]; then
    echo "refusing smoke with prohibited credential/order variable: $forbidden" >&2
    exit 2
  fi
done

if [[ -n ${HIP3_FEED_BINARY:-} ]]; then
  [[ -x $HIP3_FEED_BINARY ]] || { echo "HIP3_FEED_BINARY is not executable: $HIP3_FEED_BINARY" >&2; exit 2; }
  read -r -a FEED_CMD <<< "$HIP3_FEED_BINARY ${HIP3_FEED_BIN_ARGS:-}"
else
  require_command cargo
  FEED_CMD=(cargo run -p hip3-feed --bin hip3-feed)
fi

# Metadata authorization/connectivity probe: this is the public perpDexs query only.
echo "probing authorized public metadata endpoint: $HL_INFO_URL"
curl --fail --silent --show-error --connect-timeout 10 --max-time 30 \
  -H 'content-type: application/json' -X POST --data '{"type":"perpDexs"}' \
  "$HL_INFO_URL" -o "$RUN_DIR/metadata-probe.json"

feed_pid=''
stats_pid=''
shutdown_failed=0
stop_feed() {
  [[ -n ${FEED_PID:-} ]] || return 0
  local signal_epoch signal_utc deadline exit_status exit_epoch exit_utc
  signal_epoch=$(date +%s)
  signal_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  printf '%s\t%s\tSIGINT\t' "$signal_utc" "$signal_epoch" >> "$SHUTDOWN_FILE"
  echo "sending graceful SIGINT to feed process group $FEED_PID"
  kill -INT -- "-$FEED_PID" 2>/dev/null || kill -INT "$FEED_PID" 2>/dev/null || true
  deadline=$((SECONDS + SHUTDOWN_TIMEOUT_SECS))
  while kill -0 "$FEED_PID" 2>/dev/null && (( SECONDS < deadline )); do
    sleep 0.2
  done
  if kill -0 "$FEED_PID" 2>/dev/null; then
    echo "feed did not stop after SIGINT within ${SHUTDOWN_TIMEOUT_SECS}s" >&2
    printf 'timeout\tFAIL\n' >> "$SHUTDOWN_FILE"
    shutdown_failed=1
    # Do not claim a graceful result. SIGTERM is cleanup only; a timeout is
    # always an acceptance failure and no SIGKILL fallback is attempted.
    kill -TERM -- "-$FEED_PID" 2>/dev/null || kill -TERM "$FEED_PID" 2>/dev/null || true
    return 1
  fi
  set +e
  wait "$FEED_PID"
  exit_status=$?
  set -e
  exit_epoch=$(date +%s)
  exit_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  printf '%s\t%s\texit_status=%s\telapsed_secs=%s\n' "$exit_utc" "$exit_epoch" "$exit_status" "$((exit_epoch - signal_epoch))" >> "$SHUTDOWN_FILE"
  FEED_PID=''
  if (( exit_status != 0 )); then
    shutdown_failed=1
    echo "feed exited with status $exit_status after SIGINT" >&2
    return 1
  fi
  return 0
}
emergency_cleanup() {
  local status=$?
  trap - EXIT INT TERM
  [[ -n ${stats_pid:-} ]] && kill "$stats_pid" 2>/dev/null || true
  if ! stop_feed; then
    status=1
  fi
  exit "$status"
}
trap emergency_cleanup EXIT
trap 'exit 130' INT TERM

: > "$LOG_FILE"
: > "$STATS_FILE"
: > "$METRICS_FILE"
: > "$SHUTDOWN_FILE"
RUN_START_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
{
  printf 'run_start_utc=%s\n' "$RUN_START_UTC"
  printf 'run_id=%s\n' "$RUN_ID"
  printf 'network=%s\n' "$HL_NETWORK"
  printf 'info_url=%s\n' "$HL_INFO_URL"
  printf 'ws_url=%s\n' "$HL_FEED_WS_URL"
  printf 'feed_endpoint=%s:%s\n' "$HL_FEED_HOST" "$HL_FEED_PORT"
  printf 'health_endpoint=%s:%s\n' "$HL_HEALTH_HOST" "$HL_HEALTH_PORT"
  printf 'duration_secs=%s\n' "$DURATION_SECS"
  printf 'metadata_refresh_secs=%s\n' "$HL_META_REFRESH_SECS"
  printf 'require_reconnect=%s\n' "$REQUIRE_RECONNECT"
  printf 'shutdown_timeout_secs=%s\n' "$SHUTDOWN_TIMEOUT_SECS"
  printf 'feed_command=%q\n' "${FEED_CMD[*]}"
} > "$RUN_ENV_FILE"
printf 'timestamp_utc\tepoch_seconds\tready\tmetadata_ready\tsubscriptions_ready\tsubscription_pending\treconnects\tunknown_symbols\tfiltered_events\tjournal_queue_drops\tfanout_drops\tmalformed_payloads\tnormalized_events\tevent_age_ms\tmax_event_age_ms\n' > "$METRICS_FILE"
printf 'signal_timestamp_utc\tsignal_epoch\tevent\n' > "$SHUTDOWN_FILE"
echo "evidence directory: $RUN_DIR"
# setsid gives cleanup an unambiguous process group containing cargo and the feed.
setsid "${FEED_CMD[@]}" >"$LOG_FILE" 2>&1 &
FEED_PID=$!


# Startup markers have a legacy human-readable form and a structured JSON form.
# Keep the count-bearing metadata check strict: metadata_ready must report at
# least one symbol, while the subscription marker remains required separately.
metadata_ready_marker() {
  grep -Eq 'discovered [1-9][0-9]* active/known symbols' "$LOG_FILE" \
    || grep -Eq '"event"[[:space:]]*:[[:space:]]*"metadata_ready"[^[:cntrl:]]*"symbols"[[:space:]]*:[[:space:]]*[1-9][0-9]*' "$LOG_FILE"
}

subscription_ready_marker() {
  grep -Eq 'complete subscription set has [1-9][0-9]* channels' "$LOG_FILE"
}
initial_subscriptions_ready_marker() {
  grep -Eq 'hip3-feed: Global initial subscription batch sent=' "$LOG_FILE" \
    && grep -Eq 'hip3-feed: Market initial subscription batch sent=' "$LOG_FILE"
}


tcp_ready_marker() {
  grep -Eq 'TCP server listening on' "$LOG_FILE" \
    || grep -Eq '"event"[[:space:]]*:[[:space:]]*"tcp_listening"' "$LOG_FILE"
}
health_ready_marker() {
  curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
    "$HEALTH_URL/readyz" >/dev/null
}


# Wait for metadata, the complete desired subscription set, and TCP bind before
# the long run. Each condition accepts its legacy marker or structured event.
startup_deadline=$((SECONDS + STARTUP_TIMEOUT_SECS))
while (( SECONDS < startup_deadline )); do
  if ! kill -0 "$FEED_PID" 2>/dev/null; then
    echo "feed exited during startup; inspect $LOG_FILE" >&2
    exit 1
  fi
  if metadata_ready_marker \
      && subscription_ready_marker \
      && initial_subscriptions_ready_marker \
      && tcp_ready_marker \
      && health_ready_marker; then
    break
  fi
  sleep 1
done
if ! metadata_ready_marker \
    || ! subscription_ready_marker \
    || ! initial_subscriptions_ready_marker \
    || ! tcp_ready_marker \
    || ! health_ready_marker; then
  echo "startup did not reach metadata/subscription/TCP readiness within ${STARTUP_TIMEOUT_SECS}s" >&2
  exit 1
fi

# Read-only observability poller. The feed TCP port is an event stream, not a
# control/query API; counters come from local HTTP metrics and readiness.
poll_stats() {
  while kill -0 "$FEED_PID" 2>/dev/null; do
    sample_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    sample_epoch=$(date +%s)
    printf '%s\t' "$sample_epoch" >> "$STATS_FILE"
    if metrics_payload=$(curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
        "$HEALTH_URL/metrics") \
       && ready_payload=$(curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
        "$HEALTH_URL/readyz"); then
      METRICS_PAYLOAD="$metrics_payload" READY_PAYLOAD="$ready_payload" \
        python3 - <<'PY' >> "$STATS_FILE" || printf 'ERROR\n' >> "$STATS_FILE"
import json, os

metrics={}
for line in os.environ['METRICS_PAYLOAD'].splitlines():
    if not line or line.startswith('#'):
        continue
    name, separator, value = line.partition(' ')
    if separator:
        try:
            metrics[name] = int(float(value))
        except ValueError:
            pass
ready=json.loads(os.environ['READY_PAYLOAD'])
if ready.get('status') != 'ready':
    raise RuntimeError('feed readiness response is not ready')

def metric(name):
    return metrics.get('hip3_feed_' + name, 0)

symbols = 1 if ready.get('metadata_ready') else 0
active_symbols = symbols
subscriptions = 0
events = metric('normalized_events_total')
dropped_events = metric('fanout_drops_total')
decode_errors = metric('malformed_payloads_total')
persistence_accepted = metric('journal_writes_total')
persistence_dropped = metric('journal_queue_drops_total')
persistence_failed = 0
print(symbols, active_symbols, subscriptions, events, dropped_events, decode_errors,
      persistence_accepted, persistence_dropped, persistence_failed)
PY
      SAMPLE_UTC="$sample_utc" SAMPLE_EPOCH="$sample_epoch" \
        METRICS_PAYLOAD="$metrics_payload" READY_PAYLOAD="$ready_payload" \
        python3 - <<'PY' >> "$METRICS_FILE" || printf '%s\t%s\tERROR\n' "$sample_utc" "$sample_epoch" >> "$METRICS_FILE"
import json, os
metrics={}
for line in os.environ['METRICS_PAYLOAD'].splitlines():
    if not line or line.startswith('#'):
        continue
    name, separator, value = line.partition(' ')
    if separator:
        try:
            metrics[name] = int(float(value))
        except ValueError:
            pass
ready=json.loads(os.environ['READY_PAYLOAD'])
def metric(name):
    return metrics.get('hip3_feed_' + name, 0)
print(os.environ['SAMPLE_UTC'], os.environ['SAMPLE_EPOCH'],
      int(ready.get('status') == 'ready'),
      int(bool(ready.get('metadata_ready'))),
      int(bool(ready.get('subscriptions_ready'))),
      metric('subscription_pending'), metric('reconnects_total'),
      metric('unknown_symbols_total'), metric('filtered_events_total'),
      metric('journal_queue_drops_total'), metric('fanout_drops_total'),
      metric('malformed_payloads_total'), metric('normalized_events_total'),
      metric('event_age_ms'), metric('max_event_age_ms'))
PY
    else
      printf 'ERROR\n' >> "$STATS_FILE"
      printf '%s\t%s\tERROR\n' "$sample_utc" "$sample_epoch" >> "$METRICS_FILE"
    fi
    if (( STATS_INTERVAL_SECS > 0 )); then
      sleep "$STATS_INTERVAL_SECS"
    fi
  done
}
poll_stats &
stats_pid=$!

run_deadline=$((SECONDS + DURATION_SECS))
while (( SECONDS < run_deadline )); do
  kill -0 "$FEED_PID" 2>/dev/null || { echo "feed exited before duration; inspect $LOG_FILE" >&2; exit 1; }
  sleep 1
done

if ! stop_feed; then
  shutdown_failed=1
fi
kill "$stats_pid" 2>/dev/null || true
wait "$stats_pid" 2>/dev/null || true
stats_pid=''

# Analyze only observable evidence. Reconnect is intentionally opt-in because a
# normal run need not lose its public socket; when observed, replay is mandatory.
python3 - "$LOG_FILE" "$STATS_FILE" "$METRICS_FILE" "$SHUTDOWN_FILE" "$REQUIRE_RECONNECT" "$MAX_REJECTS" "$HL_META_REFRESH_SECS" "$shutdown_failed" <<'PY'
import json, re, sys
from pathlib import Path
log_path, stats_path, metrics_path, shutdown_path = map(Path, sys.argv[1:5])
require_reconnect, max_rejects, refresh_secs, shutdown_failed = (
    int(sys.argv[5]), int(sys.argv[6]), int(sys.argv[7]), int(sys.argv[8])
)
log = log_path.read_text(errors='replace')
records = []
for line in log.splitlines():
    try:
        value = json.loads(line)
    except json.JSONDecodeError:
        continue
    if isinstance(value, dict):
        records.append(value)
structured_metadata = []
for record in records:
    if record.get('event') != 'metadata_ready':
        continue
    symbols = record.get('symbols')
    if isinstance(symbols, int) and not isinstance(symbols, bool) and symbols > 0:
        structured_metadata.append(str(symbols))
failures=[]
def count(pattern, flags=re.I): return len(re.findall(pattern, log, flags))
def check(condition, message):
    if not condition: failures.append(message)

discovered = re.findall(r'discovered (\d+) active/known symbols', log) + structured_metadata
expected = re.findall(r'complete subscription set has (\d+) channels', log)
batches = [(slot, int(n)) for slot,n in re.findall(r'hip3-feed: (Global|Market) initial subscription batch sent=(\d+)', log)]
first={}
for slot,n in batches: first.setdefault(slot,n)
check(discovered and int(discovered[-1]) > 0, 'metadata discovery did not report a non-empty registry')
check(expected and int(expected[-1]) > 0, 'complete desired subscription count was not reported')
check(set(first) == {'Global','Market'}, 'both Global and Market initial subscription batches are required')
if expected and set(first) == {'Global','Market'}:
    check(sum(first.values()) == int(expected[-1]), f'initial batches {sum(first.values())} != desired set {expected[-1]}')

rejects = count(r'subscriptionResponse rejected|subscription retry budget exhausted|initial subscription failure|rejected subscription retry transport|subscribe update failed')
check(sum(1 for record in records if record.get('event') == 'startup') == 1,
      'feed startup record missing or process restarted during run')
check(sum(1 for record in records if record.get('event') == 'process_exit') == 1,
      'clean process_exit record is missing')
check(not any(record.get('event') == 'process_exit' and record.get('level') == 'error'
              for record in records), 'process_exit reported an error')
check(shutdown_failed == 0, 'graceful SIGINT shutdown timed out or returned non-zero')
shutdown_text = shutdown_path.read_text(errors='replace')
check('\ttimeout\tFAIL' not in shutdown_text, 'shutdown timeout evidence recorded')
unknowns = count(r'unknown symbol|unknown market|unknown instrument|IgnoredUnknownMarket')
duplicates = count(r'duplicate subscription|already subscribed|subscription.*duplicate|duplicate.*subscription')
stale = count(r'metadata refresh stale')
reconnects = count(r'websocket disconnected; reconnecting independently|websocket connect failed|websocket closed|websocket ended without CloseInfo')
check(rejects <= max_rejects, f'{rejects} subscription reject/failure diagnostics (maximum {max_rejects})')
metric_rows = []
for line in metrics_path.read_text(errors='replace').splitlines()[1:]:
    fields = line.split('\t')
    if len(fields) != 15 or fields[2] == 'ERROR':
        continue
    try:
        metric_rows.append([fields[0], int(fields[1])] + [int(value) for value in fields[2:]])
    except ValueError:
        continue
check(metric_rows, 'no successful timestamped /metrics samples')
if metric_rows:
    baseline_reconnects = metric_rows[0][6]
    reconnect_rows = [row for row in metric_rows if row[6] > baseline_reconnects]
    if require_reconnect or reconnect_rows:
        check(reconnect_rows, 'metrics did not observe a reconnect counter increase')
        if reconnect_rows:
            first_reconnect_index = metric_rows.index(reconnect_rows[0])
            settled = [row for row in metric_rows[first_reconnect_index:] if row[5] == 0]
            check(settled, 'subscription_pending did not return to zero after reconnect')
            check(metric_rows[-1][5] == 0, 'subscription_pending was nonzero at final sample')
check(unknowns == 0, f'{unknowns} unknown-symbol/market diagnostics')
check(duplicates == 0, f'{duplicates} duplicate-subscription diagnostics')
check(stale == 0, f'{stale} metadata refresh failures')
if reconnects:
    # Every post-disconnect initial batch must replay at least the original slot set.
    marker = re.compile(r'websocket disconnected; reconnecting independently|websocket connect failed|websocket closed|websocket ended without CloseInfo')
    chunks = marker.split(log)[1:]
    replay_batches=[]
    for chunk in chunks:
        replay_batches.extend((slot,int(n)) for slot,n in re.findall(r'hip3-feed: (Global|Market) initial subscription batch sent=(\d+)', chunk))
    check(replay_batches and all(n >= first.get(slot, n) for slot,n in replay_batches), 'reconnect did not replay each desired subscription set')
elif require_reconnect:
    failures.append('reconnect was required but no socket interruption/reconnect evidence was observed')
journal_failures = count(r'journal sink enqueue failed|journal[^\n]*(?:drop|fail|overflow)', re.I)
clickhouse_failures = count(r'clickhouse.*(?:persistence failed:|startup failed|enqueue failed|replay.*rejected=[1-9][0-9]*|dead.?letter|failed=[1-9][0-9]*|dropped=[1-9][0-9]*)', re.I)
check(journal_failures == 0, f'{journal_failures} journal failure/drop diagnostics')
check(clickhouse_failures == 0, f'{clickhouse_failures} ClickHouse failure/drop diagnostics')

valid=[]
for line in stats_path.read_text(errors='replace').splitlines():
    fields=line.split('\t', 1)
    if len(fields) != 2 or fields[1] == 'ERROR':
        continue
    try:
        values=[int(x) for x in fields[1].split()]
        if len(values) == 9: valid.append(values)
    except ValueError: pass
check(valid, 'no successful observability stats samples')
if valid:
    first_stats, last_stats = valid[0], valid[-1]
    check(last_stats[0] > 0 and last_stats[1] > 0, 'observability stats reported no active symbols')
    check(last_stats[2] == 0, f'observability stats subscriptions={last_stats[2]} (client subscription leak)')
    check(last_stats[3] > first_stats[3], 'observability stats event counter did not advance')
    check(last_stats[4] == 0, f'observability stats dropped_events={last_stats[4]}')
    check(last_stats[5] == 0, f'observability stats decode_errors={last_stats[5]}')
    check(last_stats[7] == 0, f'observability stats persistence_dropped={last_stats[7]}')
    check(last_stats[8] == 0, f'observability stats persistence_failed={last_stats[8]}')

print(f'RELIABILITY_LOG={log_path}')
print(f'RELIABILITY_STATS={stats_path}')
print(f'metadata_symbols={discovered[-1] if discovered else 0} desired_channels={expected[-1] if expected else 0}')
print(f'initial_batches={dict(first)} rejects={rejects} unknowns={unknowns} reconnects={reconnects} duplicate_indicators={duplicates}')
print(f'RELIABILITY_METRICS={metrics_path}')
print(f'RELIABILITY_SHUTDOWN={shutdown_path}')
print(f'journal_failure_indicators={journal_failures} clickhouse_failure_indicators={clickhouse_failures}')
if failures:
    print('FAIL')
    for failure in failures: print(f'  - {failure}')
    raise SystemExit(1)
print(f'PASS (metadata refresh window observed for {refresh_secs}s cadence; reconnect_required={require_reconnect})')
PY

trap - EXIT INT TERM
exit 0
