#!/usr/bin/env bash
# Bounded, read-only live Kraken futures/spot market-data canary. Never sends orders.
set -Eeuo pipefail

usage() {
  cat <<'USAGE'
Usage: kraken-feed-reliability-smoke.sh [--help]

Required opt-in:
  PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes

Bounds and evidence:
  CANARY_DURATION_SECS=30
  CANARY_STARTUP_TIMEOUT_SECS=120
  CANARY_SHUTDOWN_TIMEOUT_SECS=30
  CANARY_VALIDATION_TIMEOUT_SECS=30
  CANARY_POLL_INTERVAL_SECS=2
  CANARY_LOG_DIR=/path/to/evidence-root

Loopback listeners and bounded public universe:
  KRAKEN_FEED_HOST=127.0.0.1
  KRAKEN_FEED_PORT=16203
  KRAKEN_HEALTH_HOST=127.0.0.1
  KRAKEN_HEALTH_PORT=16204
  KRAKEN_FUTURES_MAX_INSTRUMENTS=4
  KRAKEN_SPOT_MAX_PAIRS=2

Optional prebuilt executables:
  KRAKEN_FEED_BINARY=/path/to/kraken-feed
  KRAKEN_JOURNAL_SUMMARY_BINARY=/path/to/journal-summary

The canary contacts only Kraken public REST/WebSocket market-data endpoints. It
binds only loopback, enables both futures and spot public feeds, forces
ClickHouse off, writes a new journal inside the evidence directory, polls
/readyz and /metrics, sends SIGINT to the feed process group, and validates the
framed journal with the kraken-journal journal-summary executable.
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
for command_name in cargo curl date dirname mkdir mktemp python3 setsid sleep timeout; do
  require_command "$command_name"
done

if [[ ${PUBLIC_MARKET_DATA_CANARY_AUTHORIZED:-} != yes ]]; then
  echo "refusing live canary: set PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes" >&2
  exit 2
fi

# Do not run in an environment capable of authenticating to private/order APIs.
for forbidden in \
  KRAKEN_API_KEY KRAKEN_API_SECRET KRAKEN_PRIVATE_KEY KRAKEN_SECRET KRAKEN_TOKEN \
  KRAKEN_OMS_URL KRAKEN_ORDER_API_URL OMS_URL ORDER_API_URL \
  API_KEY API_SECRET PRIVATE_KEY SECRET_KEY CLIENT_SECRET CLICKHOUSE_PASSWORD; do
  if [[ -n ${!forbidden:-} ]]; then
    echo "refusing canary with credential/private-order variable: $forbidden" >&2
    exit 2
  fi
done

is_uint() { [[ $1 =~ ^[0-9]+$ ]]; }
require_positive_uint() {
  local name=$1 value=$2
  is_uint "$value" && (( 10#$value > 0 )) || {
    echo "$name must be a positive integer" >&2
    exit 2
  }
}
require_port() {
  local name=$1 value=$2
  is_uint "$value" && (( 10#$value > 0 && 10#$value <= 65535 )) || {
    echo "$name must be an integer from 1 through 65535" >&2
    exit 2
  }
}
require_loopback() {
  local name=$1 value=$2
  case $value in
    127.0.0.1|::1) ;;
    *) echo "refusing non-loopback listener $name=$value" >&2; exit 2 ;;
  esac
}

DURATION_SECS=${CANARY_DURATION_SECS:-30}
STARTUP_TIMEOUT_SECS=${CANARY_STARTUP_TIMEOUT_SECS:-120}
SHUTDOWN_TIMEOUT_SECS=${CANARY_SHUTDOWN_TIMEOUT_SECS:-30}
VALIDATION_TIMEOUT_SECS=${CANARY_VALIDATION_TIMEOUT_SECS:-30}
POLL_INTERVAL_SECS=${CANARY_POLL_INTERVAL_SECS:-2}
require_positive_uint CANARY_DURATION_SECS "$DURATION_SECS"
require_positive_uint CANARY_STARTUP_TIMEOUT_SECS "$STARTUP_TIMEOUT_SECS"
require_positive_uint CANARY_SHUTDOWN_TIMEOUT_SECS "$SHUTDOWN_TIMEOUT_SECS"
require_positive_uint CANARY_VALIDATION_TIMEOUT_SECS "$VALIDATION_TIMEOUT_SECS"
require_positive_uint CANARY_POLL_INTERVAL_SECS "$POLL_INTERVAL_SECS"

KRAKEN_FEED_HOST=${KRAKEN_FEED_HOST:-127.0.0.1}
KRAKEN_FEED_PORT=${KRAKEN_FEED_PORT:-16203}
KRAKEN_HEALTH_HOST=${KRAKEN_HEALTH_HOST:-127.0.0.1}
KRAKEN_HEALTH_PORT=${KRAKEN_HEALTH_PORT:-16204}
require_loopback KRAKEN_FEED_HOST "$KRAKEN_FEED_HOST"
require_loopback KRAKEN_HEALTH_HOST "$KRAKEN_HEALTH_HOST"
require_port KRAKEN_FEED_PORT "$KRAKEN_FEED_PORT"
require_port KRAKEN_HEALTH_PORT "$KRAKEN_HEALTH_PORT"
if [[ $KRAKEN_FEED_HOST == "$KRAKEN_HEALTH_HOST" && $KRAKEN_FEED_PORT == "$KRAKEN_HEALTH_PORT" ]]; then
  echo "feed and health listeners must use different ports" >&2
  exit 2
fi
case $KRAKEN_HEALTH_HOST in
  ::1) HEALTH_URL="http://[$KRAKEN_HEALTH_HOST]:$KRAKEN_HEALTH_PORT" ;;
  *) HEALTH_URL="http://$KRAKEN_HEALTH_HOST:$KRAKEN_HEALTH_PORT" ;;
esac

KRAKEN_FUTURES_MAX_INSTRUMENTS=${KRAKEN_FUTURES_MAX_INSTRUMENTS:-4}
KRAKEN_SPOT_MAX_PAIRS=${KRAKEN_SPOT_MAX_PAIRS:-2}
require_positive_uint KRAKEN_FUTURES_MAX_INSTRUMENTS "$KRAKEN_FUTURES_MAX_INSTRUMENTS"
require_positive_uint KRAKEN_SPOT_MAX_PAIRS "$KRAKEN_SPOT_MAX_PAIRS"
(( 10#$KRAKEN_FUTURES_MAX_INSTRUMENTS <= 10 )) || {
  echo "KRAKEN_FUTURES_MAX_INSTRUMENTS must be at most 10 for this bounded canary" >&2
  exit 2
}
(( 10#$KRAKEN_SPOT_MAX_PAIRS <= 10 )) || {
  echo "KRAKEN_SPOT_MAX_PAIRS must be at most 10 for this bounded canary" >&2
  exit 2
}

KRAKEN_METADATA_REFRESH_SECS=${KRAKEN_METADATA_REFRESH_SECS:-60}
require_positive_uint KRAKEN_METADATA_REFRESH_SECS "$KRAKEN_METADATA_REFRESH_SECS"

KRAKEN_FUTURES_REST_URL=${KRAKEN_FUTURES_REST_URL:-https://futures.kraken.com/derivatives/api/v3/instruments}
KRAKEN_SPOT_REST_URL=${KRAKEN_SPOT_REST_URL:-https://api.kraken.com/0/public/AssetPairs}
KRAKEN_FUTURES_WS_URL=${KRAKEN_FUTURES_WS_URL:-wss://futures.kraken.com/ws/v1}
KRAKEN_SPOT_WS_URL=${KRAKEN_SPOT_WS_URL:-wss://ws.kraken.com/v2}
for url_name in KRAKEN_FUTURES_REST_URL KRAKEN_SPOT_REST_URL; do
  url=${!url_name}
  [[ $url == https://* || $url == http://* ]] || { echo "$url_name must be HTTP(S)" >&2; exit 2; }
  [[ $url != *'@'* ]] || { echo "$url_name must not contain URL credentials" >&2; exit 2; }
done
for url_name in KRAKEN_FUTURES_WS_URL KRAKEN_SPOT_WS_URL; do
  url=${!url_name}
  [[ $url == wss://* || $url == ws://* ]] || { echo "$url_name must be WS(S)" >&2; exit 2; }
  [[ $url != *'@'* ]] || { echo "$url_name must not contain URL credentials" >&2; exit 2; }
done

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../.." && pwd)
cd "$REPO_ROOT"
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)-$$
if [[ -n ${CANARY_LOG_DIR:-} ]]; then
  RUN_DIR=${CANARY_LOG_DIR%/}/kraken-canary-$RUN_ID
  mkdir -p "$RUN_DIR"
else
  RUN_DIR=$(mktemp -d "${TMPDIR:-/tmp}/kraken-feed-canary.XXXXXXXX")
fi
SAMPLES_DIR=$RUN_DIR/observability
LOG_FILE=$RUN_DIR/feed.log
JOURNAL_PATH=$RUN_DIR/kraken-feed.journal
SUMMARY_FILE=$RUN_DIR/journal-summary.json
ASSERTIONS_FILE=$RUN_DIR/assertions.json
SHUTDOWN_FILE=$RUN_DIR/shutdown.tsv
mkdir -p "$SAMPLES_DIR"
: > "$LOG_FILE"
printf 'signal_utc\texit_utc\texit_status\telapsed_secs\tresult\n' > "$SHUTDOWN_FILE"
echo "evidence directory: $RUN_DIR"

TARGET_DIR=${CARGO_TARGET_DIR:-$REPO_ROOT/target}
if [[ $TARGET_DIR != /* ]]; then
  TARGET_DIR=$REPO_ROOT/$TARGET_DIR
fi
FEED_BINARY=${KRAKEN_FEED_BINARY:-$TARGET_DIR/debug/kraken-feed}
SUMMARY_BINARY=${KRAKEN_JOURNAL_SUMMARY_BINARY:-$TARGET_DIR/debug/journal-summary}
if [[ -n ${KRAKEN_FEED_BINARY:-} ]]; then
  [[ -x $FEED_BINARY ]] || { echo "KRAKEN_FEED_BINARY is not executable: $FEED_BINARY" >&2; exit 2; }
else
  timeout "$STARTUP_TIMEOUT_SECS" cargo build --quiet -p kraken-feed --bin kraken-feed
fi
if [[ -n ${KRAKEN_JOURNAL_SUMMARY_BINARY:-} ]]; then
  [[ -x $SUMMARY_BINARY ]] || { echo "KRAKEN_JOURNAL_SUMMARY_BINARY is not executable: $SUMMARY_BINARY" >&2; exit 2; }
else
  timeout "$STARTUP_TIMEOUT_SECS" cargo build --quiet -p kraken-journal --bin journal-summary
fi
[[ -x $FEED_BINARY ]] || { echo "built feed executable not found: $FEED_BINARY" >&2; exit 2; }
[[ -x $SUMMARY_BINARY ]] || { echo "built journal-summary executable not found: $SUMMARY_BINARY" >&2; exit 2; }

export KRAKEN_FEED_HOST KRAKEN_FEED_PORT KRAKEN_HEALTH_HOST KRAKEN_HEALTH_PORT
export KRAKEN_FUTURES_REST_URL KRAKEN_SPOT_REST_URL KRAKEN_FUTURES_WS_URL KRAKEN_SPOT_WS_URL
export KRAKEN_FUTURES_MAX_INSTRUMENTS KRAKEN_SPOT_MAX_PAIRS
export KRAKEN_SPOT_ENABLED=true KRAKEN_FEED_LIVE=true KRAKEN_CLICKHOUSE_ENABLED=false
export KRAKEN_METADATA_REFRESH_SECS
export KRAKEN_JOURNAL_PATH=$JOURNAL_PATH
export KRAKEN_PERSISTENCE_QUEUE_CAPACITY=${KRAKEN_PERSISTENCE_QUEUE_CAPACITY:-128}
export KRAKEN_PERSISTENCE_BATCH_SIZE=${KRAKEN_PERSISTENCE_BATCH_SIZE:-16}
require_positive_uint KRAKEN_PERSISTENCE_QUEUE_CAPACITY "$KRAKEN_PERSISTENCE_QUEUE_CAPACITY"
require_positive_uint KRAKEN_PERSISTENCE_BATCH_SIZE "$KRAKEN_PERSISTENCE_BATCH_SIZE"
(( 10#$KRAKEN_PERSISTENCE_QUEUE_CAPACITY <= 4096 )) || {
  echo "KRAKEN_PERSISTENCE_QUEUE_CAPACITY must be at most 4096 for this bounded canary" >&2
  exit 2
}
(( 10#$KRAKEN_PERSISTENCE_BATCH_SIZE <= 10#$KRAKEN_PERSISTENCE_QUEUE_CAPACITY )) || {
  echo "KRAKEN_PERSISTENCE_BATCH_SIZE must not exceed KRAKEN_PERSISTENCE_QUEUE_CAPACITY" >&2
  exit 2
}

{
  printf 'run_id=%s\n' "$RUN_ID"
  printf 'duration_secs=%s\n' "$DURATION_SECS"
  printf 'startup_timeout_secs=%s\n' "$STARTUP_TIMEOUT_SECS"
  printf 'shutdown_timeout_secs=%s\n' "$SHUTDOWN_TIMEOUT_SECS"
  printf 'feed_listener=%s:%s\n' "$KRAKEN_FEED_HOST" "$KRAKEN_FEED_PORT"
  printf 'health_listener=%s:%s\n' "$KRAKEN_HEALTH_HOST" "$KRAKEN_HEALTH_PORT"
  printf 'futures_max_instruments=%s\n' "$KRAKEN_FUTURES_MAX_INSTRUMENTS"
  printf 'spot_max_pairs=%s\n' "$KRAKEN_SPOT_MAX_PAIRS"
  printf 'journal_path=%s\n' "$JOURNAL_PATH"
  printf 'clickhouse_enabled=false\n'
} > "$RUN_DIR/run.env"

FEED_PID=''
group_alive() {
  [[ -n ${FEED_PID:-} ]] && kill -0 -- "-$FEED_PID" 2>/dev/null
}
force_cleanup_group() {
  [[ -n ${FEED_PID:-} ]] || return 0
  kill -TERM -- "-$FEED_PID" 2>/dev/null || true
  local deadline=$((SECONDS + 5))
  while group_alive && (( SECONDS < deadline )); do sleep 0.2; done
  group_alive && kill -KILL -- "-$FEED_PID" 2>/dev/null || true
  wait "$FEED_PID" 2>/dev/null || true
  FEED_PID=''
}
stop_feed() {
  [[ -n ${FEED_PID:-} ]] || return 0
  local signal_epoch signal_utc deadline exit_status exit_epoch exit_utc pid=$FEED_PID
  signal_epoch=$(date +%s)
  signal_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  kill -INT -- "-$pid" 2>/dev/null || kill -INT "$pid" 2>/dev/null || true
  deadline=$((SECONDS + SHUTDOWN_TIMEOUT_SECS))
  while group_alive && (( SECONDS < deadline )); do sleep 0.2; done
  if group_alive; then
    printf '%s\t-\t-\t%s\tTIMEOUT\n' "$signal_utc" "$SHUTDOWN_TIMEOUT_SECS" >> "$SHUTDOWN_FILE"
    echo "feed process group did not drain within ${SHUTDOWN_TIMEOUT_SECS}s" >&2
    force_cleanup_group
    return 1
  fi
  set +e
  wait "$pid"
  exit_status=$?
  set -e
  FEED_PID=''
  exit_epoch=$(date +%s)
  exit_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  printf '%s\t%s\t%s\t%s\t%s\n' "$signal_utc" "$exit_utc" "$exit_status" "$((exit_epoch - signal_epoch))" "$([[ $exit_status == 0 ]] && echo PASS || echo FAIL)" >> "$SHUTDOWN_FILE"
  (( exit_status == 0 )) || { echo "feed exited with status $exit_status after SIGINT" >&2; return 1; }
}
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ -n ${FEED_PID:-} ]]; then
    stop_feed || status=1
  fi
  echo "evidence directory: $RUN_DIR"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

setsid "$FEED_BINARY" > "$LOG_FILE" 2>&1 &
FEED_PID=$!

ready_body_is_ready() {
  python3 - "$1" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as handle:
    payload = json.load(handle)
if payload.get("ready") is not True:
    raise SystemExit("readiness payload is not ready")
PY
}

startup_deadline=$((SECONDS + STARTUP_TIMEOUT_SECS))
while (( SECONDS < startup_deadline )); do
  kill -0 "$FEED_PID" 2>/dev/null || { echo "feed exited during startup; inspect $LOG_FILE" >&2; exit 1; }
  if curl --fail --silent --connect-timeout 2 --max-time 5 \
      "$HEALTH_URL/readyz" -o "$RUN_DIR/startup-ready.json" \
      && ready_body_is_ready "$RUN_DIR/startup-ready.json" \
      && curl --fail --silent --connect-timeout 2 --max-time 5 \
      "$HEALTH_URL/metrics" -o "$RUN_DIR/startup-metrics.prom"; then
    break
  fi
  sleep 1
done
if [[ ! -s $RUN_DIR/startup-ready.json ]] || ! ready_body_is_ready "$RUN_DIR/startup-ready.json"; then
  echo "feed did not become persistence-ready within ${STARTUP_TIMEOUT_SECS}s" >&2
  exit 1
fi

sample_number=0
capture_observability() {
  sample_number=$((sample_number + 1))
  local stem
  printf -v stem '%04d' "$sample_number"
  curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
    "$HEALTH_URL/readyz" -o "$SAMPLES_DIR/ready-$stem.json"
  ready_body_is_ready "$SAMPLES_DIR/ready-$stem.json"
  curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
    "$HEALTH_URL/metrics" -o "$SAMPLES_DIR/metrics-$stem.prom"
}

capture_observability
run_deadline=$((SECONDS + DURATION_SECS))
next_sample=$((SECONDS + POLL_INTERVAL_SECS))
while (( SECONDS < run_deadline )); do
  kill -0 "$FEED_PID" 2>/dev/null || { echo "feed exited before canary duration elapsed" >&2; exit 1; }
  if (( SECONDS >= next_sample )); then
    capture_observability
    next_sample=$((SECONDS + POLL_INTERVAL_SECS))
  fi
  sleep 1
done
capture_observability

if ! stop_feed; then
  exit 1
fi
[[ -s $JOURNAL_PATH ]] || { echo "Kraken journal is empty" >&2; exit 1; }
timeout "$VALIDATION_TIMEOUT_SECS" "$SUMMARY_BINARY" "$JOURNAL_PATH" > "$SUMMARY_FILE"

python3 - "$SUMMARY_FILE" "$SAMPLES_DIR" "$ASSERTIONS_FILE" <<'PY'
import json
import sys
from pathlib import Path

summary_path, samples_path, output_path = map(Path, sys.argv[1:])
summary = json.loads(summary_path.read_text(encoding="utf-8"))
metric_paths = sorted(samples_path.glob("metrics-*.prom"))
ready_paths = sorted(samples_path.glob("ready-*.json"))
if not metric_paths or len(metric_paths) != len(ready_paths):
    raise SystemExit("missing or mismatched observability samples")

def parse_metrics(path):
    metrics = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) == 2:
            try:
                metrics[fields[0]] = int(float(fields[1]))
            except ValueError:
                pass
    return metrics

required = {
    "kraken_feed_events_total",
    "kraken_feed_ready",
    "kraken_feed_journal_queue_len",
    "kraken_feed_journal_queue_capacity",
    "kraken_feed_persistence_accepted_total",
    "kraken_feed_persistence_backpressure_total",
    "kraken_feed_persistence_errors_total",
    "kraken_feed_journal_writes_total",
    "kraken_feed_persistence_authoritative_open",
    "kraken_feed_receive_to_publish_latency_ms",
    "kraken_feed_max_receive_to_publish_latency_ms",
}
samples = []
for path in metric_paths:
    metrics = parse_metrics(path)
    missing = sorted(required - metrics.keys())
    if missing:
        raise SystemExit(f"{path.name}: missing metrics: {', '.join(missing)}")
    samples.append(metrics)
for path in ready_paths:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if payload.get("ready") is not True:
        raise SystemExit(f"{path.name}: readiness was lost")

max_metric = lambda name: max(sample[name] for sample in samples)
checks = {
    "live_events": max_metric("kraken_feed_events_total") > 0,
    "persistence_accepted": max_metric("kraken_feed_persistence_accepted_total") > 0,
    "journal_writes": max_metric("kraken_feed_journal_writes_total") > 0,
    "zero_persistence_errors": max_metric("kraken_feed_persistence_errors_total") == 0,
    "zero_backpressure_loss": max_metric("kraken_feed_persistence_backpressure_total") == 0,
    "authoritative_sink_open": all(sample["kraken_feed_persistence_authoritative_open"] == 1 for sample in samples),
    "authoritative_queue_below_capacity": all(
        sample["kraken_feed_journal_queue_capacity"] > 0
        and sample["kraken_feed_journal_queue_len"] < sample["kraken_feed_journal_queue_capacity"]
        for sample in samples
    ),
    "metrics_ready": all(sample["kraken_feed_ready"] == 1 for sample in samples),
    "journal_nonempty_parseable": isinstance(summary.get("count"), int) and summary["count"] > 0,
    "journal_covers_observed_accepts": summary.get("count", 0) >= max_metric("kraken_feed_persistence_accepted_total"),
    "futures_events_persisted": any("/" not in symbol and count > 0 for symbol, count in summary.get("symbol_counts", {}).items()),
    "spot_events_persisted": any("/" in symbol and count > 0 for symbol, count in summary.get("symbol_counts", {}).items()),
}
report = {
    "pass": all(checks.values()),
    "checks": checks,
    "sample_count": len(samples),
    "maxima": {name: max_metric(name) for name in sorted(required)},
    "journal": summary,
}
output_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
failed = [name for name, passed in checks.items() if not passed]
if failed:
    raise SystemExit("canary assertions failed: " + ", ".join(failed))
PY

echo "Kraken public futures/spot reliability canary passed"
echo "evidence directory: $RUN_DIR"
