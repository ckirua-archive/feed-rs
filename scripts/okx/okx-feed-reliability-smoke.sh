#!/usr/bin/env bash
# Bounded live canary for OKX public market data. This script never uses private or order APIs.
set -Eeuo pipefail
umask 077

usage() {
  cat <<'USAGE'
Usage: okx-feed-reliability-smoke.sh [--help]

Required authorization:
  PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes

Common canary controls:
  CANARY_DURATION_SECS=30
  CANARY_STARTUP_TIMEOUT_SECS=120
  CANARY_SHUTDOWN_TIMEOUT_SECS=45
  CANARY_LOG_DIR=/path/to/evidence-base
  CANARY_POLL_INTERVAL_SECS=2

OKX controls (all listeners must remain on loopback):
  OKX_FEED_HOST=127.0.0.1
  OKX_FEED_PORT=16303
  OKX_HEALTH_HOST=127.0.0.1
  OKX_HEALTH_PORT=16304
  CANARY_OKX_SYMBOL=BTC-USDT
  CANARY_OKX_CHANNELS=tickers,trades,books5
  OKX_FEED_BINARY=/path/to/okx-feed

The default run builds the okx-feed binary, subscribes only to BTC-USDT public
channels, writes a fresh JSONL journal below the evidence directory, polls
/readyz and every exported metric, and shuts the process down with SIGINT.
ClickHouse is forced off unless CANARY_CLICKHOUSE_ENABLED=yes is explicitly set.
No TCP requests are sent to the feed port and no private/order endpoint is used.
USAGE
}

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
  usage
  exit 0
fi
if (( $# != 0 )); then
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

for command_name in curl python3 setsid timeout; do
  require_command "$command_name"
done

if [[ ${PUBLIC_MARKET_DATA_CANARY_AUTHORIZED:-} != yes ]]; then
  echo "refusing live canary: set PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes" >&2
  exit 2
fi

is_positive_integer() {
  [[ $1 =~ ^[1-9][0-9]*$ ]]
}

DURATION_SECS=${CANARY_DURATION_SECS:-30}
STARTUP_TIMEOUT_SECS=${CANARY_STARTUP_TIMEOUT_SECS:-120}
SHUTDOWN_TIMEOUT_SECS=${CANARY_SHUTDOWN_TIMEOUT_SECS:-45}
POLL_INTERVAL_SECS=${CANARY_POLL_INTERVAL_SECS:-2}
RECONNECT_DELAY_SECS=${CANARY_RECONNECT_DELAY_SECS:-2}
for value_name in DURATION_SECS STARTUP_TIMEOUT_SECS SHUTDOWN_TIMEOUT_SECS POLL_INTERVAL_SECS RECONNECT_DELAY_SECS; do
  is_positive_integer "${!value_name}" || {
    echo "$value_name must be a positive base-10 integer" >&2
    exit 2
  }
done
(( DURATION_SECS <= 3600 )) || { echo "CANARY_DURATION_SECS must not exceed 3600" >&2; exit 2; }
(( STARTUP_TIMEOUT_SECS <= 600 )) || { echo "CANARY_STARTUP_TIMEOUT_SECS must not exceed 600" >&2; exit 2; }
(( SHUTDOWN_TIMEOUT_SECS <= 120 )) || { echo "CANARY_SHUTDOWN_TIMEOUT_SECS must not exceed 120" >&2; exit 2; }
(( POLL_INTERVAL_SECS <= 30 )) || { echo "CANARY_POLL_INTERVAL_SECS must not exceed 30" >&2; exit 2; }
(( RECONNECT_DELAY_SECS <= 60 )) || { echo "CANARY_RECONNECT_DELAY_SECS must not exceed 60" >&2; exit 2; }

# Refuse any market credential or private/order configuration before starting a process.
for variable_name in $(compgen -e); do
  [[ -n ${!variable_name:-} ]] || continue
  if [[ $variable_name =~ ^OKX_.*(API_KEY|SECRET|PASSPHRASE|PRIVATE_KEY|CREDENTIAL|AUTH_TOKEN|ACCESS_TOKEN) ]] \
      || [[ $variable_name =~ (^|_)(API_KEY|API_SECRET|API_PASSPHRASE|PRIVATE_KEY|SECRET_KEY|AUTH_TOKEN|ACCESS_TOKEN|CREDENTIALS?)$ ]]; then
    echo "refusing canary with credential/private-key variable: $variable_name" >&2
    exit 2
  fi
done
for variable_name in OKX_OMS_URL OKX_OMS_HOST OKX_ORDER_URL OKX_ORDER_HOST OKX_PRIVATE_WS_URL OMS_URL OMS_HOST ORDER_URL ORDER_HOST; do
  if [[ -n ${!variable_name:-} ]]; then
    echo "refusing canary with private/order variable: $variable_name" >&2
    exit 2
  fi
done

FEED_HOST=${OKX_FEED_HOST:-127.0.0.1}
FEED_PORT=${OKX_FEED_PORT:-16303}
HEALTH_HOST=${OKX_HEALTH_HOST:-127.0.0.1}
HEALTH_PORT=${OKX_HEALTH_PORT:-16304}
case $FEED_HOST in 127.0.0.1|'[::1]') ;; *) echo "refusing non-loopback OKX_FEED_HOST=$FEED_HOST" >&2; exit 2 ;; esac
case $HEALTH_HOST in 127.0.0.1|'[::1]') ;; *) echo "refusing non-loopback OKX_HEALTH_HOST=$HEALTH_HOST" >&2; exit 2 ;; esac
for port_name in FEED_PORT HEALTH_PORT; do
  is_positive_integer "${!port_name}" || { echo "$port_name must be a positive base-10 integer" >&2; exit 2; }
  (( ${!port_name} <= 65535 )) || { echo "$port_name must not exceed 65535" >&2; exit 2; }
done
if [[ $FEED_HOST == "$HEALTH_HOST" && $FEED_PORT == "$HEALTH_PORT" ]]; then
  echo "feed and health listeners must use different loopback ports" >&2
  exit 2
fi
case $HEALTH_HOST in
  '[::1]') HEALTH_URL="http://[::1]:$HEALTH_PORT" ;;
  *) HEALTH_URL="http://$HEALTH_HOST:$HEALTH_PORT" ;;
esac

OKX_SYMBOL=${CANARY_OKX_SYMBOL:-BTC-USDT}
OKX_CHANNELS_VALUE=${CANARY_OKX_CHANNELS:-tickers,trades,books5}
[[ $OKX_SYMBOL =~ ^[A-Z0-9]+-[A-Z0-9]+$ ]] || {
  echo "CANARY_OKX_SYMBOL must name exactly one public OKX instrument" >&2
  exit 2
}
IFS=',' read -r -a requested_channels <<< "$OKX_CHANNELS_VALUE"
(( ${#requested_channels[@]} >= 1 && ${#requested_channels[@]} <= 3 )) || {
  echo "CANARY_OKX_CHANNELS must contain one to three bounded public channels" >&2
  exit 2
}
declare -A seen_channels=()
for channel in "${requested_channels[@]}"; do
  case $channel in tickers|trades|books5) ;; *) echo "refusing unsupported OKX public channel: $channel" >&2; exit 2 ;; esac
  [[ -z ${seen_channels[$channel]:-} ]] || { echo "duplicate OKX channel: $channel" >&2; exit 2; }
  seen_channels[$channel]=1
done

if [[ -n ${CANARY_LOG_DIR:-} ]]; then
  mkdir -p "$CANARY_LOG_DIR"
  RUN_DIR="$CANARY_LOG_DIR/okx-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  mkdir "$RUN_DIR"
else
  RUN_DIR=$(mktemp -d "${TMPDIR:-/tmp}/okx-feed-canary.XXXXXX")
fi
LOG_FILE=$RUN_DIR/feed.log
BUILD_LOG=$RUN_DIR/build.log
JOURNAL_FILE=$RUN_DIR/events.jsonl
CURSOR_FILE=$RUN_DIR/clickhouse.cursor
SAMPLES_FILE=$RUN_DIR/observability.jsonl
READY_FILE=$RUN_DIR/last-ready.json
METRICS_FILE=$RUN_DIR/last-metrics.prom
SHUTDOWN_FILE=$RUN_DIR/shutdown.tsv
SUMMARY_FILE=$RUN_DIR/summary.json
RUN_ENV_FILE=$RUN_DIR/run.env
: > "$LOG_FILE"
: > "$BUILD_LOG"
: > "$JOURNAL_FILE"
: > "$SAMPLES_FILE"
printf 'signal_utc\tsignal\tresult\texit_status\n' > "$SHUTDOWN_FILE"
echo "evidence directory: $RUN_DIR"

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/../.." && pwd)
if [[ -n ${OKX_FEED_BINARY:-} ]]; then
  [[ -x $OKX_FEED_BINARY ]] || { echo "OKX_FEED_BINARY is not executable: $OKX_FEED_BINARY" >&2; exit 2; }
  FEED_BINARY=$OKX_FEED_BINARY
else
  require_command cargo
  if ! (cd "$REPO_ROOT" && timeout --signal=TERM --kill-after=5 "${STARTUP_TIMEOUT_SECS}s" \
      cargo build -p okx-feed --bin okx-feed) >"$BUILD_LOG" 2>&1; then
    echo "bounded okx-feed build failed or timed out; inspect $BUILD_LOG" >&2
    exit 1
  fi
  if [[ -n ${CARGO_TARGET_DIR:-} ]]; then
    if [[ $CARGO_TARGET_DIR == /* ]]; then
      TARGET_DIR=$CARGO_TARGET_DIR
    else
      TARGET_DIR=$REPO_ROOT/$CARGO_TARGET_DIR
    fi
  else
    TARGET_DIR=$REPO_ROOT/target
  fi
  FEED_BINARY=$TARGET_DIR/debug/okx-feed
  [[ -x $FEED_BINARY ]] || { echo "built okx-feed binary is missing: $FEED_BINARY" >&2; exit 1; }
fi

CLICKHOUSE_ENABLED=${CANARY_CLICKHOUSE_ENABLED:-no}
case $CLICKHOUSE_ENABLED in
  no)
    export OKX_CLICKHOUSE_ENABLED=false
    ;;
  yes)
    export OKX_CLICKHOUSE_ENABLED=true
    : "${CLICKHOUSE_USER:?CLICKHOUSE_USER is required when CANARY_CLICKHOUSE_ENABLED=yes}"
    : "${CLICKHOUSE_PASSWORD:?CLICKHOUSE_PASSWORD is required when CANARY_CLICKHOUSE_ENABLED=yes}"
    CLICKHOUSE_HOST=${CLICKHOUSE_HOST:-127.0.0.1}
    case $CLICKHOUSE_HOST in 127.0.0.1|localhost|'[::1]') ;; *) echo "refusing non-loopback CLICKHOUSE_HOST=$CLICKHOUSE_HOST" >&2; exit 2 ;; esac
    export CLICKHOUSE_HOST
    ;;
  *)
    echo "CANARY_CLICKHOUSE_ENABLED must be yes or no" >&2
    exit 2
    ;;
esac

export OKX_FEED_HOST=$FEED_HOST
export OKX_FEED_PORT=$FEED_PORT
export OKX_HEALTH_HOST=$HEALTH_HOST
export OKX_HEALTH_PORT=$HEALTH_PORT
export OKX_SYMBOLS=$OKX_SYMBOL
export OKX_INST_TYPES=SPOT
export OKX_CHANNELS=$OKX_CHANNELS_VALUE
export OKX_MAX_SYMBOLS=1
export OKX_RECONNECT_DELAY_SECS=$RECONNECT_DELAY_SECS
export OKX_JOURNAL_PATH=$JOURNAL_FILE
export OKX_CLICKHOUSE_CURSOR_PATH=$CURSOR_FILE
export OKX_PERSISTENCE_QUEUE_CAPACITY=512
export OKX_PERSISTENCE_READY_PERCENT=90
export OKX_JOURNAL_FLUSH_BYTES=4096
export OKX_JOURNAL_FLUSH_INTERVAL_MS=100

{
  printf 'started_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  printf 'duration_secs=%s\n' "$DURATION_SECS"
  printf 'startup_timeout_secs=%s\n' "$STARTUP_TIMEOUT_SECS"
  printf 'shutdown_timeout_secs=%s\n' "$SHUTDOWN_TIMEOUT_SECS"
  printf 'feed_endpoint=%s:%s\n' "$FEED_HOST" "$FEED_PORT"
  printf 'health_endpoint=%s:%s\n' "$HEALTH_HOST" "$HEALTH_PORT"
  printf 'symbol=%s\n' "$OKX_SYMBOL"
  printf 'channels=%s\n' "$OKX_CHANNELS_VALUE"
  printf 'journal=%s\n' "$JOURNAL_FILE"
  printf 'cursor=%s\n' "$CURSOR_FILE"
  printf 'clickhouse_enabled=%s\n' "$CLICKHOUSE_ENABLED"
  printf 'binary=%s\n' "$FEED_BINARY"
} > "$RUN_ENV_FILE"

FEED_PID=''
force_cleanup_feed() {
  [[ -n ${FEED_PID:-} ]] || return 0
  if kill -0 "$FEED_PID" 2>/dev/null; then
    kill -TERM -- "-$FEED_PID" 2>/dev/null || kill -TERM "$FEED_PID" 2>/dev/null || true
    local cleanup_deadline=$((SECONDS + 5))
    while kill -0 "$FEED_PID" 2>/dev/null && (( SECONDS < cleanup_deadline )); do
      sleep 0.1
    done
    if kill -0 "$FEED_PID" 2>/dev/null; then
      kill -KILL -- "-$FEED_PID" 2>/dev/null || kill -KILL "$FEED_PID" 2>/dev/null || true
    fi
  fi
  wait "$FEED_PID" 2>/dev/null || true
  FEED_PID=''
}

on_exit() {
  local status=$?
  trap - EXIT INT TERM
  force_cleanup_feed
  echo "evidence directory: $RUN_DIR" >&2
  exit "$status"
}
trap on_exit EXIT
trap 'exit 130' INT TERM

setsid "$FEED_BINARY" >"$LOG_FILE" 2>&1 &
FEED_PID=$!

capture_sample() {
  local phase=$1
  curl --fail --silent --show-error --connect-timeout 1 --max-time 3 \
    "$HEALTH_URL/readyz" -o "$READY_FILE" || return 1
  curl --fail --silent --show-error --connect-timeout 1 --max-time 3 \
    "$HEALTH_URL/metrics" -o "$METRICS_FILE" || return 1
  python3 - "$READY_FILE" "$METRICS_FILE" "$SAMPLES_FILE" "$phase" "$JOURNAL_FILE" <<'PY'
import json
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ready_path, metrics_path, samples_path, phase, journal_path = map(Path, sys.argv[1:])
ready = json.loads(ready_path.read_text())
if ready != {
    "ready": True,
    "upstream_ready": True,
    "persistence_sink_open": True,
    "journal_worker_failed": False,
    "journal_saturated": False,
}:
    raise SystemExit(f"unhealthy readiness payload: {ready!r}")

metrics = {}
for number, raw in enumerate(metrics_path.read_text().splitlines(), 1):
    line = raw.strip()
    if not line or line.startswith("#"):
        continue
    fields = line.split()
    if len(fields) != 2:
        raise SystemExit(f"malformed metric line {number}: {raw!r}")
    name = fields[0].split("{", 1)[0]
    try:
        value = float(fields[1])
    except ValueError as error:
        raise SystemExit(f"invalid metric value on line {number}: {raw!r}") from error
    if not math.isfinite(value):
        raise SystemExit(f"non-finite metric value on line {number}: {raw!r}")
    metrics[name] = int(value) if value.is_integer() else value

required = {
    "okx_feed_events_total",
    "okx_feed_unknown_events_total",
    "okx_feed_ready",
    "okx_feed_upstream_ready",
    "okx_feed_discovered_symbols",
    "okx_feed_subscription_batches_total",
    "okx_feed_subscription_limit_per_hour",
    "okx_feed_journal_queue_len",
    "okx_feed_journal_queue_capacity",
    "okx_feed_persistence_accepted_total",
    "okx_feed_persistence_backpressure_total",
    "okx_feed_persistence_errors_total",
    "okx_feed_journal_committed_bytes",
    "okx_feed_projector_cursor_bytes",
    "okx_feed_clickhouse_backlog_bytes",
    "okx_feed_clickhouse_retries_total",
    "okx_feed_clickhouse_batch_rows",
    "okx_feed_clickhouse_batch_bytes",
    "okx_feed_clickhouse_batch_latency_ms",
    "okx_feed_receive_to_publish_latency_ms",
    "okx_feed_max_receive_to_publish_latency_ms",
    "okx_feed_persistence_sink_open",
    "okx_feed_journal_worker_failed",
}
missing = sorted(required - metrics.keys())
if missing:
    raise SystemExit("missing required metrics: " + ", ".join(missing))
if metrics["okx_feed_ready"] != 1 or metrics["okx_feed_upstream_ready"] != 1:
    raise SystemExit("metrics report a non-ready feed")

sample = {
    "timestamp_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    "phase": str(phase),
    "ready": ready,
    "metrics": metrics,
    "journal_bytes": os.path.getsize(journal_path),
}
with samples_path.open("a", encoding="utf-8") as output:
    output.write(json.dumps(sample, sort_keys=True, separators=(",", ":")) + "\n")
PY
}

startup_deadline=$((SECONDS + STARTUP_TIMEOUT_SECS))
startup_ready=0
while (( SECONDS < startup_deadline )); do
  if ! kill -0 "$FEED_PID" 2>/dev/null; then
    echo "okx-feed exited during startup; inspect $LOG_FILE" >&2
    exit 1
  fi
  if capture_sample startup >/dev/null 2>&1; then
    startup_ready=1
    break
  fi
  sleep 1
done
if (( startup_ready == 0 )); then
  echo "okx-feed did not expose healthy readiness and complete metrics within ${STARTUP_TIMEOUT_SECS}s" >&2
  exit 1
fi

run_deadline=$((SECONDS + DURATION_SECS))
while (( SECONDS < run_deadline )); do
  if ! kill -0 "$FEED_PID" 2>/dev/null; then
    echo "okx-feed exited before the bounded canary duration completed" >&2
    exit 1
  fi
  if ! capture_sample run; then
    echo "readiness or metrics poll failed during canary" >&2
    exit 1
  fi
  remaining=$((run_deadline - SECONDS))
  (( remaining > 0 )) || break
  if (( remaining < POLL_INTERVAL_SECS )); then
    sleep "$remaining"
  else
    sleep "$POLL_INTERVAL_SECS"
  fi
done
if ! capture_sample final; then
  echo "final readiness or metrics poll failed" >&2
  exit 1
fi

graceful_stop() {
  local signaled_utc exit_status deadline
  signaled_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  kill -INT -- "-$FEED_PID" 2>/dev/null || kill -INT "$FEED_PID" 2>/dev/null || {
    printf '%s\tSIGINT\tsignal-failed\t-\n' "$signaled_utc" >> "$SHUTDOWN_FILE"
    return 1
  }
  deadline=$((SECONDS + SHUTDOWN_TIMEOUT_SECS))
  while kill -0 "$FEED_PID" 2>/dev/null && (( SECONDS < deadline )); do
    sleep 0.1
  done
  if kill -0 "$FEED_PID" 2>/dev/null; then
    printf '%s\tSIGINT\ttimeout\t-\n' "$signaled_utc" >> "$SHUTDOWN_FILE"
    echo "okx-feed did not shut down within ${SHUTDOWN_TIMEOUT_SECS}s" >&2
    force_cleanup_feed
    return 1
  fi
  set +e
  wait "$FEED_PID"
  exit_status=$?
  set -e
  FEED_PID=''
  if (( exit_status != 0 )); then
    printf '%s\tSIGINT\tnonzero\t%s\n' "$signaled_utc" "$exit_status" >> "$SHUTDOWN_FILE"
    echo "okx-feed returned $exit_status after SIGINT" >&2
    return 1
  fi
  printf '%s\tSIGINT\tclean\t0\n' "$signaled_utc" >> "$SHUTDOWN_FILE"
  return 0
}

if ! graceful_stop; then
  exit 1
fi

python3 - "$SAMPLES_FILE" "$JOURNAL_FILE" "$SUMMARY_FILE" "$OKX_SYMBOL" \
  "$OKX_CHANNELS_VALUE" "$CLICKHOUSE_ENABLED" "$CURSOR_FILE" <<'PY'
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

samples_path, journal_path, summary_path, expected_symbol, channels_csv, clickhouse_enabled, cursor_path = sys.argv[1:]
samples = []
with open(samples_path, encoding="utf-8") as source:
    for number, line in enumerate(source, 1):
        try:
            samples.append(json.loads(line))
        except json.JSONDecodeError as error:
            raise SystemExit(f"observability sample {number} is malformed: {error}") from error
if not samples or samples[-1].get("phase") != "final":
    raise SystemExit("missing final observability sample")

required_zero = (
    "okx_feed_persistence_backpressure_total",
    "okx_feed_persistence_errors_total",
    "okx_feed_journal_worker_failed",
)
monotonic = (
    "okx_feed_events_total",
    "okx_feed_unknown_events_total",
    "okx_feed_subscription_batches_total",
    "okx_feed_persistence_accepted_total",
    "okx_feed_persistence_backpressure_total",
    "okx_feed_persistence_errors_total",
    "okx_feed_journal_committed_bytes",
    "okx_feed_projector_cursor_bytes",
    "okx_feed_clickhouse_retries_total",
    "okx_feed_max_receive_to_publish_latency_ms",
)
previous = None
previous_journal_bytes = -1
for index, sample in enumerate(samples, 1):
    metrics = sample["metrics"]
    ready = sample["ready"]
    if not ready.get("ready") or not ready.get("upstream_ready"):
        raise SystemExit(f"sample {index} was not ready")
    if metrics["okx_feed_ready"] != 1 or metrics["okx_feed_upstream_ready"] != 1:
        raise SystemExit(f"sample {index} metrics were not ready")
    if metrics["okx_feed_persistence_sink_open"] != 1:
        raise SystemExit(f"sample {index} persistence sink was closed")
    for name in required_zero:
        if metrics[name] != 0:
            raise SystemExit(f"sample {index} {name}={metrics[name]}, expected zero")
    queue_len = metrics["okx_feed_journal_queue_len"]
    queue_capacity = metrics["okx_feed_journal_queue_capacity"]
    if queue_capacity <= 0 or queue_len < 0 or queue_len >= queue_capacity:
        raise SystemExit(
            f"sample {index} authoritative journal queue is saturated: {queue_len}/{queue_capacity}"
        )
    journal_bytes = sample["journal_bytes"]
    if journal_bytes < previous_journal_bytes:
        raise SystemExit(f"journal size decreased at sample {index}")
    previous_journal_bytes = journal_bytes
    if previous is not None:
        for name in monotonic:
            if metrics[name] < previous[name]:
                raise SystemExit(f"metric {name} decreased at sample {index}")
    previous = metrics

final = samples[-1]["metrics"]
if final["okx_feed_events_total"] < 1 or final["okx_feed_persistence_accepted_total"] < 1:
    raise SystemExit("no public OKX events were received and accepted for persistence")
if final["okx_feed_unknown_events_total"] != 0:
    raise SystemExit(f"unknown OKX events observed: {final['okx_feed_unknown_events_total']}")
if final["okx_feed_discovered_symbols"] != 1:
    raise SystemExit(f"expected one discovered symbol, got {final['okx_feed_discovered_symbols']}")
if final["okx_feed_subscription_batches_total"] < 1:
    raise SystemExit("no OKX subscription batch was sent")

if clickhouse_enabled == "no":
    for name in (
        "okx_feed_clickhouse_backlog_bytes",
        "okx_feed_clickhouse_retries_total",
        "okx_feed_clickhouse_batch_rows",
        "okx_feed_clickhouse_batch_bytes",
        "okx_feed_clickhouse_batch_latency_ms",
    ):
        if final[name] != 0:
            raise SystemExit(f"ClickHouse-disabled canary reported {name}={final[name]}")
    if final["okx_feed_projector_cursor_bytes"] != final["okx_feed_journal_committed_bytes"]:
        raise SystemExit("disabled projector cursor did not track the committed journal extent")
    if os.path.exists(cursor_path):
        raise SystemExit("ClickHouse-disabled canary unexpectedly created a cursor file")

journal_size = os.path.getsize(journal_path)
if journal_size <= 0:
    raise SystemExit("journal is empty")
with open(journal_path, "rb") as source:
    raw = source.read()
if not raw.endswith(b"\n"):
    raise SystemExit("journal has a truncated final JSONL record")
if journal_size < previous_journal_bytes:
    raise SystemExit("journal was truncated after the final observability sample")
if journal_size < final["okx_feed_journal_committed_bytes"]:
    raise SystemExit("journal is shorter than its authoritative committed extent")

expected_channels = set(channels_csv.split(","))
records = 0
previous_arrival = None
for number, raw_line in enumerate(raw.splitlines(), 1):
    if not raw_line:
        raise SystemExit(f"journal line {number} is blank")
    try:
        event = json.loads(raw_line)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise SystemExit(f"journal line {number} is malformed JSON: {error}") from error
    if not isinstance(event, dict):
        raise SystemExit(f"journal line {number} is not an object")
    for key in ("kind", "symbol", "data", "received_at_ms"):
        if key not in event:
            raise SystemExit(f"journal line {number} is missing {key}")
    if event["symbol"] != expected_symbol:
        raise SystemExit(f"journal line {number} contains unexpected symbol {event['symbol']!r}")
    if event["kind"] not in expected_channels:
        raise SystemExit(f"journal line {number} contains unexpected channel {event['kind']!r}")
    arrival = event["received_at_ms"]
    if not isinstance(arrival, int) or isinstance(arrival, bool) or arrival <= 0:
        raise SystemExit(f"journal line {number} has invalid received_at_ms")
    if previous_arrival is not None and arrival < previous_arrival:
        raise SystemExit(f"journal arrival order regressed at line {number}")
    previous_arrival = arrival
    records += 1

if records < 1:
    raise SystemExit("journal contains no events")
if records < final["okx_feed_persistence_accepted_total"]:
    raise SystemExit(
        f"journal has {records} records but the final accepted count was "
        f"{final['okx_feed_persistence_accepted_total']}"
    )
summary = {
    "status": "pass",
    "validated_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    "observability_samples": len(samples),
    "journal_records": records,
    "journal_bytes": journal_size,
    "first_received_at_ms": json.loads(raw.splitlines()[0])["received_at_ms"],
    "last_received_at_ms": previous_arrival,
    "final_metrics": final,
}
Path(summary_path).write_text(json.dumps(summary, sort_keys=True, indent=2) + "\n")
PY

echo "OKX public market-data canary passed"
echo "evidence directory: $RUN_DIR"
