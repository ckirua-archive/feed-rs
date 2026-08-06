#!/usr/bin/env bash
# External, read-only market-data reliability smoke test. No order API is used.
set -Eeuo pipefail

usage() {
  cat <<'USAGE'
Usage: hip3-feed-reliability-smoke.sh [--help]

Required opt-in:
  RELIABILITY_AUTHORIZED=YES       Confirm this host may contact HL_INFO_URL/HL_FEED_WS_URL.
  PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes
                                   Equivalent opt-in for short-canary mode. Any
                                   CANARY_* setting selects this mode and requires
                                   this exact authorization value.

Duration and command:
  RELIABILITY_DURATION_SECS=14400  Runtime (default four hours; use 90 for a quick check).
  CANARY_DURATION_SECS=30          Short-canary runtime.
  CANARY_STARTUP_TIMEOUT_SECS=120  Short-canary startup deadline.
  CANARY_LOG_DIR=...               Short-canary evidence root (temporary by default).
  HIP3_FEED_BINARY=/path/to/feed   Run this executable instead of cargo run.
  HIP3_FEED_BIN_ARGS='...'         Optional arguments for HIP3_FEED_BINARY.

Checks:
  RELIABILITY_REQUIRE_RECONNECT=1  Fail unless an interruption/reconnect and replay are observed.
  RELIABILITY_MAX_REJECTS=0        Maximum rejected-subscription diagnostics (default zero).
  RELIABILITY_SHUTDOWN_TIMEOUT_SECS=45
                                   Graceful SIGINT wait; timeout is a failure.
  RELIABILITY_LOG_DIR=...          Evidence directory (default ${TMPDIR:-/tmp}/hip3-feed-reliability).
  HL_HEALTH_HOST=127.0.0.1         Loopback HTTP observability host.
  HL_HEALTH_PORT=6003              HTTP observability port.
  RELIABILITY_STATS_INTERVAL_SECS=30
  RELIABILITY_STARTUP_TIMEOUT_SECS=180

The harness only performs public metadata reads, starts the feed in live mode, and
polls the read-only HTTP observability `/metrics` and `/readyz` endpoints. The
feed TCP port is an event stream, not a control/query API; the harness never
sends orders or TCP requests. Short-canary mode forces a fresh local journal,
disables ClickHouse, and validates every journal frame after graceful shutdown.
Evidence includes `run.env`, `stats.tsv`, `metrics.tsv`, `journal-summary.json`,
`metadata-probe.json`, `feed.log`, and `shutdown.tsv`.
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

CANARY_MODE=0
for canary_var in \
  PUBLIC_MARKET_DATA_CANARY_AUTHORIZED \
  CANARY_DURATION_SECS CANARY_STARTUP_TIMEOUT_SECS CANARY_SHUTDOWN_TIMEOUT_SECS \
  CANARY_LOG_DIR; do
  if [[ -v $canary_var ]]; then
    CANARY_MODE=1
    break
  fi
done

if (( CANARY_MODE )); then
  if [[ ${PUBLIC_MARKET_DATA_CANARY_AUTHORIZED:-} != yes ]]; then
    echo "refusing external canary: set PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes after confirming network authorization" >&2
    exit 2
  fi
  DURATION_SECS=${CANARY_DURATION_SECS:-30}
  STARTUP_TIMEOUT_SECS=${CANARY_STARTUP_TIMEOUT_SECS:-120}
  STATS_INTERVAL_SECS=${RELIABILITY_STATS_INTERVAL_SECS:-5}
  REQUIRE_RECONNECT=${RELIABILITY_REQUIRE_RECONNECT:-0}
  MAX_REJECTS=${RELIABILITY_MAX_REJECTS:-0}
  SHUTDOWN_TIMEOUT_SECS=${CANARY_SHUTDOWN_TIMEOUT_SECS:-${RELIABILITY_SHUTDOWN_TIMEOUT_SECS:-45}}
  LOG_DIR=${CANARY_LOG_DIR:-}
else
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
fi

RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)-$$
if (( CANARY_MODE )) && [[ ! -v CANARY_LOG_DIR ]]; then
  require_command mktemp
  RUN_DIR=$(mktemp -d "${TMPDIR:-/tmp}/hip3-feed-canary.${RUN_ID}.XXXXXX")
  LOG_DIR=$RUN_DIR
else
  [[ -n $LOG_DIR ]] || { echo "evidence directory must not be empty" >&2; exit 2; }
  RUN_DIR=$LOG_DIR/$RUN_ID
  mkdir -p "$RUN_DIR"
fi
LOG_FILE=$RUN_DIR/feed.log
STATS_FILE=$RUN_DIR/stats.tsv
METRICS_FILE=$RUN_DIR/metrics.tsv
RUN_ENV_FILE=$RUN_DIR/run.env
SHUTDOWN_FILE=$RUN_DIR/shutdown.tsv
JOURNAL_SUMMARY_FILE=$RUN_DIR/journal-summary.json
POLL_STOP_FILE=$RUN_DIR/poll.stop

is_uint() { [[ $1 =~ ^[0-9]+$ ]]; }
is_uint "$DURATION_SECS" || { echo "RELIABILITY_DURATION_SECS must be an integer" >&2; exit 2; }
is_uint "$STARTUP_TIMEOUT_SECS" || { echo "RELIABILITY_STARTUP_TIMEOUT_SECS must be an integer" >&2; exit 2; }
is_uint "$STATS_INTERVAL_SECS" || { echo "RELIABILITY_STATS_INTERVAL_SECS must be an integer" >&2; exit 2; }
is_uint "$MAX_REJECTS" || { echo "RELIABILITY_MAX_REJECTS must be an integer" >&2; exit 2; }
is_uint "$SHUTDOWN_TIMEOUT_SECS" || { echo "RELIABILITY_SHUTDOWN_TIMEOUT_SECS must be an integer" >&2; exit 2; }
[[ $REQUIRE_RECONNECT == 0 || $REQUIRE_RECONNECT == 1 ]] || { echo "RELIABILITY_REQUIRE_RECONNECT must be 0 or 1" >&2; exit 2; }
[[ $DURATION_SECS -gt 0 ]] || { echo "duration must be greater than zero" >&2; exit 2; }
[[ $SHUTDOWN_TIMEOUT_SECS -gt 0 ]] || { echo "shutdown timeout must be greater than zero" >&2; exit 2; }
[[ $STARTUP_TIMEOUT_SECS -gt 0 ]] || { echo "startup timeout must be greater than zero" >&2; exit 2; }
if (( CANARY_MODE )); then
  [[ $STATS_INTERVAL_SECS -gt 0 ]] || { echo "canary stats interval must be greater than zero" >&2; exit 2; }
fi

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
if [[ $HL_INFO_URL == *'@'* || $HL_FEED_WS_URL == *'@'* ]]; then
  echo "refusing upstream URL containing userinfo/credentials" >&2
  exit 2
fi
case $HL_FEED_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback HL_FEED_HOST=$HL_FEED_HOST" >&2; exit 2 ;; esac
case $HL_HEALTH_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback HL_HEALTH_HOST=$HL_HEALTH_HOST" >&2; exit 2 ;; esac
is_uint "$HL_FEED_PORT" || { echo "HL_FEED_PORT must be an integer" >&2; exit 2; }
is_uint "$HL_HEALTH_PORT" || { echo "HL_HEALTH_PORT must be an integer" >&2; exit 2; }
is_uint "$HL_META_REFRESH_SECS" || { echo "HL_META_REFRESH_SECS must be an integer" >&2; exit 2; }
[[ $HL_META_REFRESH_SECS -gt 0 ]] || { echo "HL_META_REFRESH_SECS must be greater than zero" >&2; exit 2; }

# This harness is deliberately incompatible with order/private-key configuration.
for forbidden in \
  HL_OMS_URL HL_OMS_HOST HL_ORDER_URL HL_ORDER_HOST HIP3_OMS_URL HIP3_OMS_HOST \
  HIP3_ORDER_URL HIP3_ORDER_HOST OMS_URL OMS_HOST ORDER_URL ORDER_HOST \
  PRIVATE_KEY WALLET_PRIVATE_KEY SECRET_KEY API_SECRET API_KEY \
  HL_PRIVATE_KEY HL_WALLET_PRIVATE_KEY HL_SECRET_KEY HL_API_SECRET HL_API_KEY \
  HYPERLIQUID_PRIVATE_KEY HYPERLIQUID_WALLET_PRIVATE_KEY HYPERLIQUID_SECRET_KEY \
  HYPERLIQUID_API_SECRET HYPERLIQUID_API_KEY CLICKHOUSE_PASSWORD; do
  if [[ -n ${!forbidden:-} ]]; then
    echo "refusing smoke with prohibited credential/order variable: $forbidden" >&2
    exit 2
  fi
done

if (( CANARY_MODE )); then
  require_command mktemp
  HL_JOURNAL_DIR=$(mktemp -d "$RUN_DIR/journal.XXXXXX")
  export HL_JOURNAL_DIR
  # An inherited ClickHouse configuration must never turn a public canary into
  # an external persistence run. The host is the sole enablement switch.
  unset CLICKHOUSE_HOST
fi

if [[ -n ${HIP3_FEED_BINARY:-} ]]; then
  [[ -x $HIP3_FEED_BINARY ]] || { echo "HIP3_FEED_BINARY is not executable: $HIP3_FEED_BINARY" >&2; exit 2; }
  read -r -a FEED_CMD <<< "$HIP3_FEED_BINARY ${HIP3_FEED_BIN_ARGS:-}"
else
  require_command cargo
  FEED_CMD=(cargo run -p hip3-feed --bin hip3-feed)
fi

echo "evidence directory: $RUN_DIR"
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
  local signal_epoch signal_utc deadline exit_status exit_epoch exit_utc cleanup_deadline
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
    # The graceful timeout is always an acceptance failure. Reliability mode
    # retains its historical no-SIGKILL policy; canary mode additionally gives
    # cleanup SIGTERM five bounded seconds, then reaps the whole process group.
    kill -TERM -- "-$FEED_PID" 2>/dev/null || kill -TERM "$FEED_PID" 2>/dev/null || true
    if (( CANARY_MODE )); then
      cleanup_deadline=$((SECONDS + 5))
      while kill -0 "$FEED_PID" 2>/dev/null && (( SECONDS < cleanup_deadline )); do
        sleep 0.2
      done
      if kill -0 "$FEED_PID" 2>/dev/null; then
        kill -KILL -- "-$FEED_PID" 2>/dev/null || kill -KILL "$FEED_PID" 2>/dev/null || true
      fi
      set +e
      wait "$FEED_PID" 2>/dev/null
      set -e
      FEED_PID=''
    fi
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
  : > "$POLL_STOP_FILE" 2>/dev/null || true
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
  printf 'canary_mode=%s\n' "$CANARY_MODE"
  if (( CANARY_MODE )); then
    printf 'journal_dir=%s\n' "$HL_JOURNAL_DIR"
    printf 'clickhouse=disabled\n'
  fi
  printf 'feed_command=%q\n' "${FEED_CMD[*]}"
} > "$RUN_ENV_FILE"
printf 'timestamp_utc\tepoch_seconds\tready\tmetadata_ready\tsubscriptions_ready\tdecoded_events_total\tnormalized_events_total\tfiltered_events_total\tunknown_symbols_total\tmalformed_payloads_total\tsubscription_acks_total\tsubscription_rejects_total\tsubscription_pending\treconnects_total\tevent_age_ms\tmax_event_age_ms\tjournal_queue_drops_total\tjournal_writes_total\tfanout_drops_total\tfanout_lag_ms\tmax_fanout_lag_ms\tfeed_connections_active\tfeed_connections_rejected_total\thealth_connections_active\thealth_connections_rejected_total\tingest_queue_len\tingest_queue_capacity\tjournal_queue_len\tjournal_queue_capacity\tpersistence_accepted_total\tpersistence_backpressure_total\tpersistence_errors_total\treceive_to_publish_latency_ms\tmax_receive_to_publish_latency_ms\tclickhouse_backlog_bytes\tclickhouse_retries_total\tclickhouse_batch_rows\tclickhouse_batch_bytes\tclickhouse_batch_latency_ms\n' > "$METRICS_FILE"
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
  while [[ ! -e $POLL_STOP_FILE ]] && kill -0 "$FEED_PID" 2>/dev/null; do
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
    return metrics['hip3_feed_' + name]

symbols = 1 if ready.get('metadata_ready') else 0
active_symbols = symbols
subscriptions = 0
events = metric('normalized_events_total')
dropped_events = metric('fanout_drops_total')
decode_errors = metric('malformed_payloads_total')
persistence_accepted = metric('persistence_accepted_total')
persistence_dropped = metric('journal_queue_drops_total')
persistence_failed = metric('persistence_errors_total')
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
names = [
    'decoded_events_total', 'normalized_events_total', 'filtered_events_total',
    'unknown_symbols_total', 'malformed_payloads_total', 'subscription_acks_total',
    'subscription_rejects_total', 'subscription_pending', 'reconnects_total',
    'event_age_ms', 'max_event_age_ms', 'journal_queue_drops_total',
    'journal_writes_total', 'fanout_drops_total', 'fanout_lag_ms',
    'max_fanout_lag_ms', 'feed_connections_active',
    'feed_connections_rejected_total', 'health_connections_active',
    'health_connections_rejected_total', 'ingest_queue_len',
    'ingest_queue_capacity', 'journal_queue_len', 'journal_queue_capacity',
    'persistence_accepted_total', 'persistence_backpressure_total',
    'persistence_errors_total', 'receive_to_publish_latency_ms',
    'max_receive_to_publish_latency_ms', 'clickhouse_backlog_bytes',
    'clickhouse_retries_total', 'clickhouse_batch_rows',
    'clickhouse_batch_bytes', 'clickhouse_batch_latency_ms',
]
missing = ['hip3_feed_' + name for name in names if 'hip3_feed_' + name not in metrics]
if missing:
    raise RuntimeError('missing HIP3 metrics: ' + ', '.join(missing))
if ready.get('status') != 'ready':
    raise RuntimeError('feed readiness response is not ready')
def metric(name):
    return metrics['hip3_feed_' + name]
print(os.environ['SAMPLE_UTC'], os.environ['SAMPLE_EPOCH'],
      int(ready.get('status') == 'ready'),
      int(bool(ready.get('metadata_ready'))),
      int(bool(ready.get('subscriptions_ready'))),
      *(metric(name) for name in names), sep='\t')
PY
    else
      printf 'ERROR\n' >> "$STATS_FILE"
      printf '%s\t%s\tERROR\n' "$sample_utc" "$sample_epoch" >> "$METRICS_FILE"
    fi
    sleep_remaining=$STATS_INTERVAL_SECS
    while (( sleep_remaining > 0 )) && [[ ! -e $POLL_STOP_FILE ]] \
        && kill -0 "$FEED_PID" 2>/dev/null; do
      sleep 1
      sleep_remaining=$((sleep_remaining - 1))
    done
  done
}
poll_stats &
stats_pid=$!

run_deadline=$((SECONDS + DURATION_SECS))
while (( SECONDS < run_deadline )); do
  kill -0 "$FEED_PID" 2>/dev/null || { echo "feed exited before duration; inspect $LOG_FILE" >&2; exit 1; }
  sleep 1
done

: > "$POLL_STOP_FILE"
wait "$stats_pid" 2>/dev/null || true
stats_pid=''
if ! stop_feed; then
  shutdown_failed=1
fi

if (( CANARY_MODE )); then
  # Validate the fresh journal without trusting file extensions or allocating
  # from an unbounded frame header. A clean shutdown must leave only complete,
  # single-object named-MessagePack frames.
  python3 - "$HL_JOURNAL_DIR" "$JOURNAL_SUMMARY_FILE" <<'PY'
import json, struct, sys
from pathlib import Path

root, output = Path(sys.argv[1]), Path(sys.argv[2])
MAX_FRAME = 64 * 1024 * 1024
MAX_TOTAL = 512 * 1024 * 1024
MAX_ITEMS = 1_000_000
MAX_DEPTH = 64

class Decoder:
    def __init__(self, data):
        self.data = data
        self.position = 0

    def take(self, size):
        end = self.position + size
        if size < 0 or end > len(self.data):
            raise ValueError("truncated MessagePack payload")
        self.position = end

    def text(self, size):
        start = self.position
        self.take(size)
        self.data[start:self.position].decode("utf-8")

    def count(self, width):
        start = self.position
        self.take(width)
        value = int.from_bytes(self.data[start:self.position], "big")
        if value > MAX_ITEMS:
            raise ValueError(f"MessagePack container/string length {value} exceeds bound")
        return value

    def skip(self, depth=0):
        if depth > MAX_DEPTH:
            raise ValueError("MessagePack nesting exceeds bound")
        start = self.position
        self.take(1)
        tag = self.data[start]
        if tag <= 0x7f or tag >= 0xe0 or tag in (0xc0, 0xc2, 0xc3):
            return
        if 0xa0 <= tag <= 0xbf:
            self.text(tag & 0x1f)
            return
        if 0x90 <= tag <= 0x9f:
            for _ in range(tag & 0x0f):
                self.skip(depth + 1)
            return
        if 0x80 <= tag <= 0x8f:
            for _ in range(tag & 0x0f):
                self.skip(depth + 1)
                self.skip(depth + 1)
            return
        fixed = {
            0xca: 4, 0xcb: 8, 0xcc: 1, 0xcd: 2, 0xce: 4, 0xcf: 8,
            0xd0: 1, 0xd1: 2, 0xd2: 4, 0xd3: 8,
            0xd4: 2, 0xd5: 3, 0xd6: 5, 0xd7: 9, 0xd8: 17,
        }
        if tag in fixed:
            self.take(fixed[tag])
            return
        if tag in (0xc4, 0xc5, 0xc6):
            width = {0xc4: 1, 0xc5: 2, 0xc6: 4}[tag]
            self.take(self.count(width))
            return
        if tag in (0xd9, 0xda, 0xdb):
            width = {0xd9: 1, 0xda: 2, 0xdb: 4}[tag]
            self.text(self.count(width))
            return
        if tag in (0xc7, 0xc8, 0xc9):
            width = {0xc7: 1, 0xc8: 2, 0xc9: 4}[tag]
            self.take(self.count(width) + 1)
            return
        if tag in (0xdc, 0xdd):
            count = self.count(2 if tag == 0xdc else 4)
            for _ in range(count):
                self.skip(depth + 1)
            return
        if tag in (0xde, 0xdf):
            count = self.count(2 if tag == 0xde else 4)
            for _ in range(count):
                self.skip(depth + 1)
                self.skip(depth + 1)
            return
        raise ValueError(f"unsupported MessagePack tag 0x{tag:02x}")

summary = {"journal_dir": str(root), "files": [], "records": 0, "bytes": 0}
try:
    files = sorted(path for path in root.rglob("*.msgpack") if path.is_file())
    if not files:
        raise ValueError("journal contains no .msgpack files")
    total_size = sum(path.stat().st_size for path in files)
    if total_size <= 0:
        raise ValueError("journal files are empty")
    if total_size > MAX_TOTAL:
        raise ValueError(f"journal size {total_size} exceeds bounded canary scan")
    summary["bytes"] = total_size
    for path in files:
        records = 0
        with path.open("rb") as stream:
            while True:
                header = stream.read(4)
                if not header:
                    break
                if len(header) != 4:
                    raise ValueError(f"{path}: truncated frame header")
                length = struct.unpack(">I", header)[0]
                if length == 0 or length > MAX_FRAME:
                    raise ValueError(f"{path}: invalid frame length {length}")
                payload = stream.read(length)
                if len(payload) != length:
                    raise ValueError(f"{path}: truncated frame payload")
                decoder = Decoder(payload)
                decoder.skip()
                if decoder.position != len(payload):
                    raise ValueError(f"{path}: trailing bytes after MessagePack record")
                records += 1
        if records == 0:
            raise ValueError(f"{path}: no complete framed records")
        summary["records"] += records
        summary["files"].append({
            "path": str(path.relative_to(root)),
            "bytes": path.stat().st_size,
            "records": records,
        })
    if summary["records"] == 0:
        raise ValueError("journal contains no complete framed records")
except Exception as error:
    summary["error"] = str(error)
    output.write_text(json.dumps(summary, sort_keys=True) + "\n")
    print(f"journal validation failed: {error}", file=sys.stderr)
    raise SystemExit(1)
output.write_text(json.dumps(summary, sort_keys=True) + "\n")
print(f"journal_records={summary['records']} journal_bytes={summary['bytes']}")
PY
fi

# Analyze only observable evidence. Reconnect is intentionally opt-in because a
# normal run need not lose its public socket; when observed, replay is mandatory.
python3 - "$LOG_FILE" "$STATS_FILE" "$METRICS_FILE" "$SHUTDOWN_FILE" "$REQUIRE_RECONNECT" "$MAX_REJECTS" "$HL_META_REFRESH_SECS" "$shutdown_failed" "$CANARY_MODE" <<'PY'
import csv, json, re, sys
from pathlib import Path
log_path, stats_path, metrics_path, shutdown_path = map(Path, sys.argv[1:5])
require_reconnect, max_rejects, refresh_secs, shutdown_failed, canary_mode = (
    int(sys.argv[5]), int(sys.argv[6]), int(sys.argv[7]), int(sys.argv[8]), int(sys.argv[9])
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
metric_names = [
    'decoded_events_total', 'normalized_events_total', 'filtered_events_total',
    'unknown_symbols_total', 'malformed_payloads_total', 'subscription_acks_total',
    'subscription_rejects_total', 'subscription_pending', 'reconnects_total',
    'event_age_ms', 'max_event_age_ms', 'journal_queue_drops_total',
    'journal_writes_total', 'fanout_drops_total', 'fanout_lag_ms',
    'max_fanout_lag_ms', 'feed_connections_active',
    'feed_connections_rejected_total', 'health_connections_active',
    'health_connections_rejected_total', 'ingest_queue_len',
    'ingest_queue_capacity', 'journal_queue_len', 'journal_queue_capacity',
    'persistence_accepted_total', 'persistence_backpressure_total',
    'persistence_errors_total', 'receive_to_publish_latency_ms',
    'max_receive_to_publish_latency_ms', 'clickhouse_backlog_bytes',
    'clickhouse_retries_total', 'clickhouse_batch_rows',
    'clickhouse_batch_bytes', 'clickhouse_batch_latency_ms',
]
required_columns = [
    'timestamp_utc', 'epoch_seconds', 'ready', 'metadata_ready',
    'subscriptions_ready', *metric_names,
]
metric_rows = []
poll_errors = 0
with metrics_path.open(newline='') as source:
    reader = csv.DictReader(source, delimiter='\t')
    missing_columns = sorted(set(required_columns) - set(reader.fieldnames or []))
    check(not missing_columns, f'metrics evidence missing columns: {missing_columns}')
    for row in reader:
        if row.get('ready') == 'ERROR' or any(row.get(name) is None for name in required_columns):
            poll_errors += 1
            continue
        try:
            parsed = {'timestamp_utc': row['timestamp_utc'], 'epoch_seconds': int(row['epoch_seconds'])}
            parsed.update({name: int(row[name]) for name in required_columns[2:]})
            metric_rows.append(parsed)
        except (TypeError, ValueError):
            poll_errors += 1
check(poll_errors == 0, f'{poll_errors} failed or malformed /metrics readiness samples')
check(metric_rows, 'no successful timestamped /metrics samples')
if metric_rows:
    for row in metric_rows:
        check(row['ready'] == 1 and row['metadata_ready'] == 1 and row['subscriptions_ready'] == 1,
              f"non-ready sample at {row['timestamp_utc']}")
        check(all(row[name] >= 0 for name in metric_names),
              f"negative metric value at {row['timestamp_utc']}")
        check(row['event_age_ms'] <= row['max_event_age_ms'],
              f"event age maximum invariant failed at {row['timestamp_utc']}")
        check(row['fanout_lag_ms'] <= row['max_fanout_lag_ms'],
              f"fanout lag maximum invariant failed at {row['timestamp_utc']}")
        check(row['receive_to_publish_latency_ms'] <= row['max_receive_to_publish_latency_ms'],
              f"publish latency maximum invariant failed at {row['timestamp_utc']}")
    for name in (name for name in metric_names if name.endswith('_total')):
        values = [row[name] for row in metric_rows]
        check(all(current >= previous for previous, current in zip(values, values[1:])),
              f'{name} decreased between samples')
    final_metrics = metric_rows[-1]
    check(final_metrics['decoded_events_total'] > 0, 'decoded event counter reported no events')
    check(final_metrics['normalized_events_total'] > 0, 'normalized event counter reported no events')
    check(final_metrics['subscription_pending'] == 0,
          f"subscription_pending={final_metrics['subscription_pending']} at final sample")
    check(final_metrics['unknown_symbols_total'] == 0,
          f"unknown_symbols_total={final_metrics['unknown_symbols_total']}")
    check(final_metrics['malformed_payloads_total'] == 0,
          f"malformed_payloads_total={final_metrics['malformed_payloads_total']}")
    check(final_metrics['subscription_rejects_total'] <= max_rejects,
          f"subscription_rejects_total={final_metrics['subscription_rejects_total']} (maximum {max_rejects})")
    check(final_metrics['journal_queue_drops_total'] == 0,
          f"journal_queue_drops_total={final_metrics['journal_queue_drops_total']}")
    check(final_metrics['fanout_drops_total'] == 0,
          f"fanout_drops_total={final_metrics['fanout_drops_total']}")
    check(final_metrics['persistence_backpressure_total'] == 0,
          f"persistence_backpressure_total={final_metrics['persistence_backpressure_total']}")
    check(final_metrics['persistence_errors_total'] == 0,
          f"persistence_errors_total={final_metrics['persistence_errors_total']}")
    baseline_reconnects = metric_rows[0]['reconnects_total']
    reconnect_rows = [row for row in metric_rows if row['reconnects_total'] > baseline_reconnects]
    if require_reconnect or reconnect_rows:
        check(reconnect_rows, 'metrics did not observe a reconnect counter increase')
        if reconnect_rows:
            first_reconnect_index = metric_rows.index(reconnect_rows[0])
            settled = [row for row in metric_rows[first_reconnect_index:]
                       if row['subscription_pending'] == 0]
            check(settled, 'subscription_pending did not return to zero after reconnect')
    if canary_mode:
        check(all(row['ingest_queue_capacity'] > 0 for row in metric_rows),
              'ingest queue capacity was not published')
        check(all(row['ingest_queue_len'] < row['ingest_queue_capacity'] for row in metric_rows),
              'ingest queue reached or exceeded capacity')
        check(all(row['journal_queue_capacity'] > 0 for row in metric_rows),
              'authoritative journal queue capacity was not published')
        check(all(row['journal_queue_len'] < row['journal_queue_capacity'] for row in metric_rows),
              'authoritative journal queue reached or exceeded capacity')
        check(final_metrics['journal_writes_total'] > 0, 'journal accepted no records')
        check(final_metrics['persistence_accepted_total'] > 0,
              'authoritative persistence accepted no records')
        check(final_metrics['journal_writes_total'] == final_metrics['persistence_accepted_total'],
              'journal writes and authoritative persistence acceptance differ with ClickHouse disabled')
        for name in (
            'clickhouse_backlog_bytes', 'clickhouse_retries_total',
            'clickhouse_batch_rows', 'clickhouse_batch_bytes',
            'clickhouse_batch_latency_ms',
        ):
            check(final_metrics[name] == 0, f'{name}={final_metrics[name]} with ClickHouse disabled')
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
stats_errors = 0
for line in stats_path.read_text(errors='replace').splitlines():
    fields=line.split('\t', 1)
    if len(fields) != 2 or fields[1] == 'ERROR':
        stats_errors += 1
        continue
    try:
        values=[int(x) for x in fields[1].split()]
        if len(values) == 9:
            valid.append(values)
        else:
            stats_errors += 1
    except ValueError:
        stats_errors += 1
check(stats_errors == 0, f'{stats_errors} failed observability stats samples')
check(valid, 'no successful observability stats samples')
if valid:
    first_stats, last_stats = valid[0], valid[-1]
    check(last_stats[0] > 0 and last_stats[1] > 0, 'observability stats reported no active symbols')
    check(last_stats[2] == 0, f'observability stats subscriptions={last_stats[2]} (client subscription leak)')
    if canary_mode:
        check(last_stats[3] > 0, 'observability stats event counter reported no events')
        check(last_stats[6] > 0, 'observability stats persistence accepted no events')
    else:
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
print(f'PASS (read-only observability validated; reconnect_required={require_reconnect}; canary_mode={canary_mode})')
PY
echo "evidence directory: $RUN_DIR"

trap - EXIT INT TERM
exit 0
