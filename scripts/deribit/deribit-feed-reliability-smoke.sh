#!/usr/bin/env bash
# External, read-only market-data reliability smoke test. No order API is used.
set -Eeuo pipefail

usage() {
  cat <<'USAGE'
Usage: deribit-feed-reliability-smoke.sh [--help]

Required opt-in (choose one mode):
  RELIABILITY_AUTHORIZED=YES       Preserve the long reliability-smoke behavior.
  PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes
                                   Authorize the common finite canary mode.

Duration and command:
  RELIABILITY_DURATION_SECS=14400  Reliability runtime (default four hours).
  CANARY_DURATION_SECS=30          Canary runtime (default 30 seconds).
  DERIBIT_FEED_BINARY=/path/to/feed   Run this executable instead of building it.
  DERIBIT_FEED_BIN_ARGS='...'         Optional arguments for DERIBIT_FEED_BINARY.

Checks and evidence:
  RELIABILITY_REQUIRE_RECONNECT=1  Fail unless an interruption/reconnect and replay are observed.
  RELIABILITY_MAX_REJECTS=0        Maximum rejected-subscription diagnostics (default zero).
  RELIABILITY_REGISTRY_MIN=5       Minimum complete registry size (operator override).
  RELIABILITY_REGISTRY_MAX=128     Maximum complete registry size (operator override).
  RELIABILITY_LOG_DIR=...          Reliability evidence root.
  CANARY_LOG_DIR=...               Canary evidence root (default below ${TMPDIR:-/tmp}).
  DERIBIT_FEED_PORT=6103           Loopback TCP MessagePack event/API port.
  DERIBIT_HEALTH_PORT=6104         Loopback HTTP observability port.
  RELIABILITY_STATS_INTERVAL_SECS=30
  RELIABILITY_STARTUP_TIMEOUT_SECS=180
  RELIABILITY_SHUTDOWN_TIMEOUT_SECS=45
  CANARY_STARTUP_TIMEOUT_SECS=120
  CANARY_SHUTDOWN_TIMEOUT_SECS=45

The harness performs public read-only metadata requests, starts the feed in live
mode, polls /metrics and /readyz, and runs a TCP MessagePack client that
subscribes to BTC-PERPETUAL and BTC_USDC-PERPETUAL. It never sends orders.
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
if [[ ${PUBLIC_MARKET_DATA_CANARY_AUTHORIZED+x} == x \
      || ${CANARY_DURATION_SECS+x} == x \
      || ${CANARY_STARTUP_TIMEOUT_SECS+x} == x \
      || ${CANARY_SHUTDOWN_TIMEOUT_SECS+x} == x \
      || ${CANARY_LOG_DIR+x} == x ]]; then
  CANARY_MODE=1
fi
if (( CANARY_MODE )); then
  if [[ ${PUBLIC_MARKET_DATA_CANARY_AUTHORIZED:-} != yes ]]; then
    echo "refusing public market-data canary: set PUBLIC_MARKET_DATA_CANARY_AUTHORIZED=yes" >&2
    exit 2
  fi
  DURATION_SECS=${CANARY_DURATION_SECS:-30}
  STARTUP_TIMEOUT_SECS=${CANARY_STARTUP_TIMEOUT_SECS:-120}
  SHUTDOWN_TIMEOUT_SECS=${CANARY_SHUTDOWN_TIMEOUT_SECS:-45}
  STATS_INTERVAL_SECS=5
  LOG_DIR=${CANARY_LOG_DIR:-${TMPDIR:-/tmp}/deribit-feed-canary}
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
  SHUTDOWN_TIMEOUT_SECS=${RELIABILITY_SHUTDOWN_TIMEOUT_SECS:-45}
  STATS_INTERVAL_SECS=${RELIABILITY_STATS_INTERVAL_SECS:-30}
  LOG_DIR=${RELIABILITY_LOG_DIR:-${TMPDIR:-/tmp}/deribit-feed-reliability}
fi
REQUIRE_RECONNECT=${RELIABILITY_REQUIRE_RECONNECT:-0}
MAX_REJECTS=${RELIABILITY_MAX_REJECTS:-0}
REGISTRY_MIN=${RELIABILITY_REGISTRY_MIN:-5}
REGISTRY_MAX=${RELIABILITY_REGISTRY_MAX:-128}
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
RUN_DIR=$LOG_DIR/$RUN_ID
LOG_FILE=$RUN_DIR/feed.log
STATS_FILE=$RUN_DIR/stats.tsv
READINESS_FILE=$RUN_DIR/readiness.jsonl
TCP_FILE=$RUN_DIR/tcp-events.jsonl
METADATA_FILE=$RUN_DIR/metadata-counts.json
SHUTDOWN_FILE=$RUN_DIR/shutdown.tsv
JOURNAL_SUMMARY_FILE=$RUN_DIR/journal-summary.json
DERIBIT_JOURNAL_DIR=$RUN_DIR/journal
mkdir -p "$DERIBIT_JOURNAL_DIR"

is_uint() { [[ $1 =~ ^[0-9]+$ ]]; }
for value_name in DURATION_SECS STARTUP_TIMEOUT_SECS SHUTDOWN_TIMEOUT_SECS STATS_INTERVAL_SECS MAX_REJECTS REGISTRY_MIN REGISTRY_MAX; do
  is_uint "${!value_name}" || { echo "$value_name must be an integer" >&2; exit 2; }
done
[[ $REQUIRE_RECONNECT == 0 || $REQUIRE_RECONNECT == 1 ]] || { echo "RELIABILITY_REQUIRE_RECONNECT must be 0 or 1" >&2; exit 2; }
[[ $DURATION_SECS -gt 0 ]] || { echo "duration must be greater than zero" >&2; exit 2; }
[[ $STARTUP_TIMEOUT_SECS -gt 0 ]] || { echo "startup timeout must be greater than zero" >&2; exit 2; }
[[ $SHUTDOWN_TIMEOUT_SECS -gt 0 ]] || { echo "shutdown timeout must be greater than zero" >&2; exit 2; }
(( REGISTRY_MIN <= REGISTRY_MAX )) || { echo "RELIABILITY_REGISTRY_MIN must not exceed RELIABILITY_REGISTRY_MAX" >&2; exit 2; }

DERIBIT_NETWORK=${DERIBIT_NETWORK:-mainnet}
DERIBIT_INFO_URL=${DERIBIT_INFO_URL:-https://www.deribit.com/api/v2}
DERIBIT_FEED_WS_URL=${DERIBIT_FEED_WS_URL:-wss://www.deribit.com/ws/api/v2}
DERIBIT_FEED_HOST=${DERIBIT_FEED_HOST:-127.0.0.1}
DERIBIT_FEED_PORT=${DERIBIT_FEED_PORT:-6103}
DERIBIT_HEALTH_HOST=${DERIBIT_HEALTH_HOST:-127.0.0.1}
DERIBIT_HEALTH_PORT=${DERIBIT_HEALTH_PORT:-6104}
DERIBIT_META_REFRESH_SECS=${DERIBIT_META_REFRESH_SECS:-60}
DERIBIT_FEED_LIVE=true
export DERIBIT_NETWORK DERIBIT_INFO_URL DERIBIT_FEED_WS_URL DERIBIT_FEED_HOST DERIBIT_FEED_PORT DERIBIT_HEALTH_HOST DERIBIT_HEALTH_PORT DERIBIT_META_REFRESH_SECS DERIBIT_FEED_LIVE DERIBIT_JOURNAL_DIR
case $DERIBIT_HEALTH_HOST in ::1) HEALTH_URL="http://[$DERIBIT_HEALTH_HOST]:$DERIBIT_HEALTH_PORT" ;; *) HEALTH_URL="http://$DERIBIT_HEALTH_HOST:$DERIBIT_HEALTH_PORT" ;; esac

case $DERIBIT_NETWORK in mainnet|testnet) ;; *) echo "DERIBIT_NETWORK must be mainnet or testnet" >&2; exit 2 ;; esac
[[ $DERIBIT_INFO_URL == http://* || $DERIBIT_INFO_URL == https://* ]] || { echo "DERIBIT_INFO_URL must be an HTTP(S) URL" >&2; exit 2; }
[[ $DERIBIT_FEED_WS_URL == ws://* || $DERIBIT_FEED_WS_URL == wss://* ]] || { echo "DERIBIT_FEED_WS_URL must be a WS(S) URL" >&2; exit 2; }
case $DERIBIT_FEED_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback DERIBIT_FEED_HOST=$DERIBIT_FEED_HOST" >&2; exit 2 ;; esac
case $DERIBIT_HEALTH_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback DERIBIT_HEALTH_HOST=$DERIBIT_HEALTH_HOST" >&2; exit 2 ;; esac
is_uint "$DERIBIT_FEED_PORT" || { echo "DERIBIT_FEED_PORT must be an integer" >&2; exit 2; }
is_uint "$DERIBIT_HEALTH_PORT" || { echo "DERIBIT_HEALTH_PORT must be an integer" >&2; exit 2; }
is_uint "$DERIBIT_META_REFRESH_SECS" || { echo "DERIBIT_META_REFRESH_SECS must be an integer" >&2; exit 2; }
[[ $DERIBIT_META_REFRESH_SECS -gt 0 ]] || { echo "DERIBIT_META_REFRESH_SECS must be greater than zero" >&2; exit 2; }
if [[ $DERIBIT_INFO_URL == *'@'* || $DERIBIT_FEED_WS_URL == *'@'* ]]; then
  echo "refusing upstream URL containing userinfo/credentials" >&2
  exit 2
fi

# This harness is deliberately incompatible with order/private-key configuration.
for forbidden in DERIBIT_OMS_URL DERIBIT_OMS_HOST OMS_URL OMS_HOST PRIVATE_KEY API_SECRET API_PRIVATE_KEY DERIBIT_CLIENT_ID DERIBIT_CLIENT_SECRET DERIBIT_API_KEY DERIBIT_API_SECRET HYPERLIQUID_PRIVATE_KEY CLICKHOUSE_PASSWORD; do
  if [[ -n ${!forbidden:-} ]]; then
    echo "refusing smoke with prohibited credential/order variable: $forbidden" >&2
    exit 2
  fi
done
# ClickHouse is never part of this public-data canary. Removing the enable key
# is sufficient for ClickHouseConfig::from_env() to return None.
unset CLICKHOUSE_HOST

if [[ -n ${DERIBIT_FEED_BINARY:-} ]]; then
  [[ -x $DERIBIT_FEED_BINARY ]] || { echo "DERIBIT_FEED_BINARY is not executable: $DERIBIT_FEED_BINARY" >&2; exit 2; }
  read -r -a FEED_CMD <<< "$DERIBIT_FEED_BINARY ${DERIBIT_FEED_BIN_ARGS:-}"
else
  require_command cargo
  cargo build -p deribit-feed --bin deribit-feed
  DERIBIT_BUILT_BINARY=${CARGO_TARGET_DIR:-target}/debug/deribit-feed
  [[ -x $DERIBIT_BUILT_BINARY ]] || { echo "built Deribit feed binary was not found at $DERIBIT_BUILT_BINARY" >&2; exit 2; }
  FEED_CMD=("$DERIBIT_BUILT_BINARY")
fi

# Capture the three public snapshots used by MetadataDiscovery. These files
# contain public instruments only; no environment or credentials are copied.
INFO_BASE=${DERIBIT_INFO_URL%/}
for metadata_spec in "btc-futures:BTC:future" "usdc-futures:USDC:future" "btc-spots:BTC:spot"; do
  IFS=: read -r metadata_name metadata_currency metadata_kind <<< "$metadata_spec"
  curl --fail --silent --show-error --connect-timeout 10 --max-time 30 \
    "$INFO_BASE/public/get_instruments?currency=$metadata_currency&kind=$metadata_kind&expired=false" \
    -o "$RUN_DIR/$metadata_name.json"
done
python3 - "$RUN_DIR/btc-futures.json" "$RUN_DIR/usdc-futures.json" "$RUN_DIR/btc-spots.json" "$METADATA_FILE" <<'PY'
import json, sys
from datetime import datetime, timezone
from pathlib import Path

def accepted(row):
    if row.get("is_active") is False:
        return False
    name = str(row.get("instrument_name", "")).strip()
    kind = str(row.get("kind", "")).strip().lower()
    base = str(row.get("base_currency") or "").strip().upper()
    quote = str(row.get("quote_currency") or row.get("settlement_currency") or "").strip().upper()
    if not name or "DVOL" in name.upper() or name.upper() == "ETH_BTC":
        return False
    if kind not in {"future", "spot"} or base != "BTC" or quote not in {"USD", "USDC", "USDT", "USDE"}:
        return False
    return kind != "spot" or quote in {"USDC", "USDT", "USDE"}

groups = {}
for path in sys.argv[1:4]:
    payload = json.loads(Path(path).read_text())
    rows = payload.get("result")
    if not isinstance(rows, list):
        raise SystemExit(f"{path}: response result is not an array")
    groups[Path(path).stem] = [row for row in rows if isinstance(row, dict) and accepted(row)]
names = {row["instrument_name"] for rows in groups.values() for row in rows}
output = {
    "ts_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    "source": "public/get_instruments?expired=false",
    "counts": {name: len(rows) for name, rows in groups.items()},
    "registry_symbols": len(names),
    "registry_instruments": sorted(names),
}
Path(sys.argv[4]).write_text(json.dumps(output, sort_keys=True) + "\n")
print(json.dumps(output, sort_keys=True))
PY

feed_pid=''
stats_pid=''
tcp_pid=''
SHUTDOWN_FAILED=0
stop_feed() {
  [[ -n ${FEED_PID:-} ]] || return 0
  local outcome=already_exited
  local wait_status=0
  if kill -0 "$FEED_PID" 2>/dev/null; then
    outcome=sigint
    echo "sending graceful SIGINT to feed process group $FEED_PID"
    kill -INT -- "-$FEED_PID" 2>/dev/null || kill -INT "$FEED_PID" 2>/dev/null || true
    local shutdown_deadline=$((SECONDS + SHUTDOWN_TIMEOUT_SECS))
    while kill -0 "$FEED_PID" 2>/dev/null && (( SECONDS < shutdown_deadline )); do
      sleep 0.1
    done
    if kill -0 "$FEED_PID" 2>/dev/null; then
      outcome=timeout_sigterm
      SHUTDOWN_FAILED=1
      echo "feed did not stop after SIGINT within ${SHUTDOWN_TIMEOUT_SECS}s; sending SIGTERM" >&2
      kill -TERM -- "-$FEED_PID" 2>/dev/null || kill -TERM "$FEED_PID" 2>/dev/null || true
      sleep 1
    fi
    if kill -0 "$FEED_PID" 2>/dev/null; then
      outcome=timeout_sigkill
      SHUTDOWN_FAILED=1
      echo "feed did not stop after SIGTERM; sending SIGKILL" >&2
      kill -KILL -- "-$FEED_PID" 2>/dev/null || kill -KILL "$FEED_PID" 2>/dev/null || true
    fi
  else
    SHUTDOWN_FAILED=1
    echo "feed exited before the harness requested graceful shutdown" >&2
  fi
  if wait "$FEED_PID" 2>/dev/null; then
    wait_status=0
  else
    wait_status=$?
    SHUTDOWN_FAILED=1
  fi
  printf '%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$outcome" "$wait_status" >> "$SHUTDOWN_FILE"
  FEED_PID=''
}
emergency_cleanup() {
  local status=$?
  trap - EXIT INT TERM
  [[ -n ${stats_pid:-} ]] && kill "$stats_pid" 2>/dev/null || true
  [[ -n ${tcp_pid:-} ]] && kill "$tcp_pid" 2>/dev/null || true
  stop_feed || true
  exit "$status"
}
trap emergency_cleanup EXIT
trap 'exit 130' INT TERM

: > "$LOG_FILE"
: > "$STATS_FILE"
: > "$READINESS_FILE"
: > "$TCP_FILE"
: > "$SHUTDOWN_FILE"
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
  grep -Eq 'deribit-feed: Global initial subscription batch sent=' "$LOG_FILE" \
    && grep -Eq 'deribit-feed: Market initial subscription batch sent=' "$LOG_FILE"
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


poll_stats() {
  while kill -0 "$FEED_PID" 2>/dev/null; do
    poll_ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    printf '%s\t' "$(date +%s)" >> "$STATS_FILE"
    if metrics_payload=$(curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
        "$HEALTH_URL/metrics") \
       && ready_payload=$(curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
        "$HEALTH_URL/readyz"); then
      POLL_TS="$poll_ts" METRICS_PAYLOAD="$metrics_payload" READY_PAYLOAD="$ready_payload" \
        python3 - "$READINESS_FILE" "$STATS_FILE" <<'PY' || printf '{"ts_utc":"%s","error":"invalid_http_payload"}\n' "$poll_ts" >> "$READINESS_FILE"
import json, os, sys

metrics = {}
for line in os.environ["METRICS_PAYLOAD"].splitlines():
    if not line or line.startswith("#"):
        continue
    name, separator, value = line.partition(" ")
    if separator:
        try:
            metrics[name] = int(float(value))
        except ValueError:
            pass
ready = json.loads(os.environ["READY_PAYLOAD"])
def required_metric(name):
    full_name = "deribit_feed_" + name
    if full_name not in metrics:
        raise RuntimeError(f"required metric is missing: {full_name}")
    return metrics[full_name]
def metric(name):
    return metrics.get("deribit_feed_" + name, 0)
bounded = {
    "ingest_queue_len": required_metric("ingest_queue_len"),
    "ingest_queue_capacity": required_metric("ingest_queue_capacity"),
    "journal_queue_len": required_metric("journal_queue_len"),
    "journal_queue_capacity": required_metric("journal_queue_capacity"),
    "persistence_accepted_total": required_metric("persistence_accepted_total"),
    "persistence_backpressure_total": required_metric("persistence_backpressure_total"),
    "persistence_errors_total": required_metric("persistence_errors_total"),
    "receive_to_publish_latency_ms": required_metric("receive_to_publish_latency_ms"),
    "max_receive_to_publish_latency_ms": required_metric("max_receive_to_publish_latency_ms"),
}
record = {
    "ts_utc": os.environ["POLL_TS"],
    "status": ready.get("status"),
    "metadata_ready": ready.get("metadata_ready"),
    "subscriptions_ready": ready.get("subscriptions_ready"),
    "reasons": ready.get("reasons"),
    "unknown_symbols_total": metric("unknown_symbols_total"),
    "filtered_events_total": metric("filtered_events_total"),
    "normalized_events_total": required_metric("normalized_events_total"),
    "journal_queue_drops_total": required_metric("journal_queue_drops_total"),
    "journal_writes_total": required_metric("journal_writes_total"),
    "ready_metric": metric("ready"),
    **bounded,
}
with open(sys.argv[1], "a", encoding="utf-8") as output:
    output.write(json.dumps(record, sort_keys=True) + "\n")
if ready.get("status") != "ready":
    raise RuntimeError("feed readiness response is not ready")

# Preserve the historical stats.tsv shape from local observability counters.
symbols = 1 if ready.get("metadata_ready") else 0
active_symbols = symbols
subscriptions = 0
events = record["normalized_events_total"]
dropped_events = metric("fanout_drops_total")
decode_errors = metric("malformed_payloads_total")
persistence_accepted = record["persistence_accepted_total"]
persistence_dropped = record["journal_queue_drops_total"]
persistence_failed = record["persistence_errors_total"]
with open(sys.argv[2], "a", encoding="utf-8") as output:
    output.write("{} {} {} {} {} {} {} {} {}\n".format(
        symbols, active_symbols, subscriptions, events, dropped_events, decode_errors,
        persistence_accepted, persistence_dropped, persistence_failed))
PY
    else
      printf 'ERROR\n' >> "$STATS_FILE"
      printf '{"ts_utc":"%s","error":"http_poll_failed"}\n' "$poll_ts" >> "$READINESS_FILE"
    fi
    if (( STATS_INTERVAL_SECS > 0 )); then
      sleep "$STATS_INTERVAL_SECS"
    fi
  done
}
poll_stats &
stats_pid=$!
python3 - "$DERIBIT_FEED_HOST" "$DERIBIT_FEED_PORT" "$TCP_FILE" "$DURATION_SECS" <<'PY' &
import json, socket, struct, sys, time
from datetime import datetime, timezone

host, port, output_path, duration = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4])
targets = {"BTC-PERPETUAL", "BTC_USDC-PERPETUAL"}
deadline = time.monotonic() + max(10, min(duration, 120))
seen = set()
EVENT_TYPES = {
    "SymbolsSnapshot", "SymbolsDiff", "Mids", "AssetCtx", "L2BookSnapshot",
    "L2BookDiff", "Trades", "VolatilityIndex", "PriceIndex",
    "EstimatedExpirationPrice", "Perpetual", "InstrumentState",
    "SubscriptionStatus", "WsStatus", "Heartbeat",
}

def recv_exact(sock, length):
    data = bytearray()
    while len(data) < length:
        chunk = sock.recv(length - len(data))
        if not chunk:
            raise EOFError(f"short frame: expected {length} bytes, received {len(data)}")
        data.extend(chunk)
    return bytes(data)



class Decoder:
    def __init__(self, data): self.data, self.i = data, 0
    def take(self, n):
        value = self.data[self.i:self.i+n]
        if len(value) != n: raise ValueError("truncated MessagePack")
        self.i += n
        return value
    def one(self):
        c = self.take(1)[0]
        if c <= 0x7f: return c
        if c >= 0xe0: return c - 256
        if 0xa0 <= c <= 0xbf: return self.take(c & 31).decode()
        if 0x90 <= c <= 0x9f: return [self.one() for _ in range(c & 15)]
        if 0x80 <= c <= 0x8f: return {self.one(): self.one() for _ in range(c & 15)}
        if c == 0xc0: return None
        if c == 0xc2: return False
        if c == 0xc3: return True
        sizes = {0xcc: (">B", 1), 0xcd: (">H", 2), 0xce: (">I", 4), 0xcf: (">Q", 8),
                 0xd0: (">b", 1), 0xd1: (">h", 2), 0xd2: (">i", 4), 0xd3: (">q", 8),
                 0xca: (">f", 4), 0xcb: (">d", 8)}
        if c in sizes:
            fmt, n = sizes[c]; return struct.unpack(fmt, self.take(n))[0]
        if c in (0xd9, 0xda, 0xdb):
            nbytes = {0xd9: 1, 0xda: 2, 0xdb: 4}[c]
            n = int.from_bytes(self.take(nbytes), "big")
            return self.take(n).decode()
        if c in (0xdc, 0xdd):
            nbytes = 2 if c == 0xdc else 4
            return [self.one() for _ in range(int.from_bytes(self.take(nbytes), "big"))]
        if c in (0xde, 0xdf):
            nbytes = 2 if c == 0xde else 4
            return {self.one(): self.one() for _ in range(int.from_bytes(self.take(nbytes), "big"))}
        raise ValueError(f"unsupported MessagePack tag 0x{c:02x}")

def frame(sock):
    header = recv_exact(sock, 4)
    length = struct.unpack(">I", header)[0]
    return Decoder(recv_exact(sock, length)).one()
def record(value):
    with open(output_path, "a", encoding="utf-8") as output:
        output.write(json.dumps({"ts_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"), **value}, sort_keys=True) + "\n")

try:
    with socket.create_connection((host, port), timeout=5) as sock:
        sock.settimeout(2)
        while seen != targets and time.monotonic() < deadline:
            try:
                value = frame(sock)
            except socket.timeout:
                continue
            if not isinstance(value, dict):
                record({"kind": "invalid", "type": None})
                continue
            event_type = value.get("type")
            data = value.get("data")
            if event_type not in EVENT_TYPES or not isinstance(data, dict):
                record({"kind": "invalid", "type": event_type})
                continue
            record({"kind": "event", "type": event_type})
            market = data.get("market")
            name = market.get("instrument_name") if isinstance(market, dict) else None
            if name in targets:
                seen.add(name)
                record({"kind": "event", "type": event_type, "market": name})
except Exception as error:
    record({"result": "FAIL", "error": str(error)})
    raise
if seen != set(targets):
    missing = sorted(set(targets) - seen)
    record({"result": "FAIL", "missing_markets": missing})
    raise SystemExit(1)
record({"result": "PASS", "markets": sorted(seen)})
PY
tcp_pid=$!

run_deadline=$((SECONDS + DURATION_SECS))
while (( SECONDS < run_deadline )); do
  kill -0 "$FEED_PID" 2>/dev/null || { echo "feed exited before duration; inspect $LOG_FILE" >&2; exit 1; }
  sleep 1
done
set +e
wait "$tcp_pid"
TCP_STATUS=$?
set -e
tcp_pid=''

stop_feed
kill "$stats_pid" 2>/dev/null || true
wait "$stats_pid" 2>/dev/null || true
stats_pid=''

# Verify every generated journal file using the production framing limits and a
# bounded structural MessagePack decoder. Clean shutdown must leave no partial
# header or payload, and at least one complete named record must exist.
python3 - "$DERIBIT_JOURNAL_DIR" "$JOURNAL_SUMMARY_FILE" <<'PY'
import json, struct, sys
from pathlib import Path

root, summary_path = Path(sys.argv[1]), Path(sys.argv[2])
maximum_frame = 64 * 1024 * 1024
maximum_nodes = 2_000_000

class Decoder:
    def __init__(self, payload):
        self.payload = memoryview(payload)
        self.offset = 0
        self.nodes = 0
    def take(self, count):
        end = self.offset + count
        if end > len(self.payload):
            raise ValueError("truncated MessagePack value")
        value = self.payload[self.offset:end]
        self.offset = end
        return value
    def number(self, count):
        return int.from_bytes(self.take(count), "big")
    def skip_many(self, count, depth):
        if count > maximum_nodes:
            raise ValueError(f"MessagePack container has {count} elements")
        for _ in range(count):
            self.skip(depth)
    def skip(self, depth=0):
        if depth > 128:
            raise ValueError("MessagePack nesting exceeds 128")
        self.nodes += 1
        if self.nodes > maximum_nodes:
            raise ValueError(f"MessagePack frame exceeds {maximum_nodes} values")
        code = self.take(1)[0]
        if code <= 0x7f or code >= 0xe0 or code in (0xc0, 0xc2, 0xc3):
            return "scalar"
        if 0xa0 <= code <= 0xbf:
            self.take(code & 0x1f)
            return "string"
        if 0x90 <= code <= 0x9f:
            self.skip_many(code & 0x0f, depth + 1)
            return "array"
        if 0x80 <= code <= 0x8f:
            self.skip_many((code & 0x0f) * 2, depth + 1)
            return "map"
        fixed = {
            0xca: 4, 0xcb: 8, 0xcc: 1, 0xcd: 2, 0xce: 4, 0xcf: 8,
            0xd0: 1, 0xd1: 2, 0xd2: 4, 0xd3: 8,
            0xd4: 2, 0xd5: 3, 0xd6: 5, 0xd7: 9, 0xd8: 17,
        }
        if code in fixed:
            self.take(fixed[code])
            return "scalar"
        if code in (0xc4, 0xc5, 0xc6, 0xd9, 0xda, 0xdb):
            width = {0xc4: 1, 0xc5: 2, 0xc6: 4, 0xd9: 1, 0xda: 2, 0xdb: 4}[code]
            self.take(self.number(width))
            return "string"
        if code in (0xc7, 0xc8, 0xc9):
            width = {0xc7: 1, 0xc8: 2, 0xc9: 4}[code]
            self.take(self.number(width) + 1)
            return "scalar"
        if code in (0xdc, 0xdd):
            count = self.number(2 if code == 0xdc else 4)
            self.skip_many(count, depth + 1)
            return "array"
        if code in (0xde, 0xdf):
            count = self.number(2 if code == 0xde else 4)
            self.skip_many(count * 2, depth + 1)
            return "map"
        raise ValueError(f"unsupported MessagePack tag 0x{code:02x}")

files = sorted(path for path in root.rglob("*.msgpack") if path.is_file())
frames = total_bytes = 0
nonempty_files = []
for path in files:
    file_frames = 0
    with path.open("rb") as source:
        while True:
            header = source.read(4)
            if not header:
                break
            if len(header) != 4:
                raise SystemExit(f"{path}: incomplete journal frame header")
            length = struct.unpack(">I", header)[0]
            if length == 0 or length > maximum_frame:
                raise SystemExit(f"{path}: impossible journal frame length {length}")
            payload = source.read(length)
            if len(payload) != length:
                raise SystemExit(f"{path}: incomplete journal frame payload ({len(payload)}/{length})")
            decoder = Decoder(payload)
            try:
                kind = decoder.skip()
            except ValueError as error:
                raise SystemExit(f"{path}: invalid MessagePack journal frame: {error}")
            if kind != "map" or decoder.offset != len(payload):
                raise SystemExit(f"{path}: journal frame is not one complete named MessagePack record")
            file_frames += 1
            frames += 1
            total_bytes += 4 + length
    if file_frames:
        nonempty_files.append({"path": str(path.relative_to(root)), "frames": file_frames})
if frames == 0:
    raise SystemExit(f"{root}: journal contains no complete framed records")
summary = {"journal_dir": str(root), "files": nonempty_files, "frames": frames, "framed_bytes": total_bytes}
summary_path.write_text(json.dumps(summary, sort_keys=True) + "\n")
print(f"JOURNAL_SUMMARY={summary_path}")
PY

# Analyze only observable evidence. Reconnect is intentionally opt-in because a
# normal run need not lose its public socket; when observed, replay is mandatory.
python3 - "$LOG_FILE" "$STATS_FILE" "$READINESS_FILE" "$METADATA_FILE" "$TCP_FILE" "$TCP_STATUS" "$REGISTRY_MIN" "$REGISTRY_MAX" "$REQUIRE_RECONNECT" "$MAX_REJECTS" "$DERIBIT_META_REFRESH_SECS" "$JOURNAL_SUMMARY_FILE" "$SHUTDOWN_FILE" "$SHUTDOWN_FAILED" <<'PY'
import json, re, sys
from pathlib import Path

log_path, stats_path, readiness_path, metadata_path, tcp_path = map(Path, sys.argv[1:6])
tcp_status, registry_min, registry_max = map(int, sys.argv[6:9])
require_reconnect, max_rejects, refresh_secs = int(sys.argv[9]), int(sys.argv[10]), int(sys.argv[11])
journal_summary_path, shutdown_path = Path(sys.argv[12]), Path(sys.argv[13])
shutdown_failed = int(sys.argv[14])
log = log_path.read_text(errors="replace")
metadata = json.loads(metadata_path.read_text())
failures = []
def check(condition, message):
    if not condition:
        failures.append(message)
def count(pattern, flags=re.I):
    return len(re.findall(pattern, log, flags))

structured_metadata = []
for line in log.splitlines():
    try:
        record = json.loads(line)
    except json.JSONDecodeError:
        continue
    if isinstance(record, dict) and record.get("event") == "metadata_ready":
        symbols = record.get("symbols")
        if isinstance(symbols, int) and symbols > 0:
            structured_metadata.append(symbols)
discovered = [int(value) for value in re.findall(r"discovered ([0-9]+) active/known symbols", log)] + structured_metadata
expected = [int(value) for value in re.findall(r"complete subscription set has ([0-9]+) channels", log)]
runtime_symbols = discovered[-1] if discovered else 0
probe_symbols = int(metadata.get("registry_symbols", 0))
check(probe_symbols >= registry_min, f"metadata probe registry_symbols={probe_symbols} below minimum {registry_min}")
check(probe_symbols <= registry_max, f"metadata probe registry_symbols={probe_symbols} above maximum {registry_max}")
check(runtime_symbols > 0, "runtime metadata_ready did not report a non-empty registry")
check(runtime_symbols == probe_symbols, f"runtime registry_symbols={runtime_symbols} != probe registry_symbols={probe_symbols}")
check(expected and expected[-1] > 0, "complete desired subscription count was not reported")
batches = [(slot, int(n)) for slot, n in re.findall(r"deribit-feed: (Global|Market) initial subscription batch sent=([0-9]+)", log)]
first = {}
for slot, number in batches:
    first.setdefault(slot, number)
check(set(first) == {"Global", "Market"}, "both Global and Market initial subscription batches are required")
if expected and set(first) == {"Global", "Market"}:
    check(sum(first.values()) == expected[-1], f"initial batches {sum(first.values())} != desired set {expected[-1]}")

rejects = count(r"subscriptionResponse rejected|subscription retry budget exhausted|initial subscription failure|rejected subscription retry transport|subscribe update failed")
unknowns = count(r"unknown symbol|unknown market|unknown instrument|IgnoredUnknownMarket")
duplicates = count(r"duplicate subscription|already subscribed|subscription.*duplicate|duplicate.*subscription")
stale = count(r"metadata refresh stale")
reconnects = count(r"websocket disconnected; reconnecting independently|websocket connect failed|websocket closed|websocket ended without CloseInfo")
check(rejects <= max_rejects, f"{rejects} subscription reject/failure diagnostics (maximum {max_rejects})")
check(unknowns == 0, f"{unknowns} unknown-symbol/market diagnostics")
check(duplicates == 0, f"{duplicates} duplicate-subscription diagnostics")
check(stale == 0, f"{stale} metadata refresh failures")
if reconnects:
    marker = re.compile(r"websocket disconnected; reconnecting independently|websocket connect failed|websocket closed|websocket ended without CloseInfo")
    chunks = marker.split(log)[1:]
    replay_batches = []
    for chunk in chunks:
        replay_batches.extend((slot, int(n)) for slot, n in re.findall(r"deribit-feed: (Global|Market) initial subscription batch sent=([0-9]+)", chunk))
    check(replay_batches and all(n >= first.get(slot, n) for slot, n in replay_batches), "reconnect did not replay each desired subscription set")
elif require_reconnect:
    failures.append("reconnect was required but no socket interruption/reconnect evidence was observed")

readiness = []
for line in readiness_path.read_text(errors="replace").splitlines():
    try:
        readiness.append(json.loads(line))
    except json.JSONDecodeError:
        failures.append("readiness evidence contains invalid JSON")
check(readiness, "no timestamped /readyz evidence was captured")
if readiness:
    check(not any("error" in row for row in readiness), "one or more /readyz or /metrics polls failed")
    check(all(row.get("status") == "ready" for row in readiness), "one or more recorded /readyz responses were not ready")
    check(all(row.get("unknown_symbols_total") == 0 for row in readiness), "unknown_symbols_total was non-zero in /metrics")
    check(all(row.get("journal_queue_drops_total") == 0 for row in readiness), "journal_queue_drops_total was non-zero")
    check(all(row.get("persistence_errors_total") == 0 for row in readiness), "persistence_errors_total was non-zero")
    check(all(row.get("persistence_backpressure_total") == 0 for row in readiness), "authoritative persistence queue saturated")
    check(all(row.get("ingest_queue_capacity", 0) > 0 for row in readiness), "ingest queue capacity was missing or zero")
    check(all(row.get("ingest_queue_len", 0) < row.get("ingest_queue_capacity", 0) for row in readiness), "ingest queue reached capacity")
    check(all(row.get("journal_queue_capacity", 0) > 0 for row in readiness), "journal queue capacity was missing or zero")
    check(all(row.get("journal_queue_len", 0) < row.get("journal_queue_capacity", 0) for row in readiness), "authoritative journal queue reached capacity")
    check(all(row.get("max_receive_to_publish_latency_ms", -1) >= row.get("receive_to_publish_latency_ms", 0) for row in readiness), "receive-to-publish latency maximum was inconsistent")
    check(readiness[-1].get("normalized_events_total", 0) > 0, "normalized event metric reported no events")
    check(readiness[-1].get("persistence_accepted_total", 0) > 0, "persistence accepted metric reported no events")
    check(readiness[-1].get("journal_writes_total", 0) > 0, "journal writes metric reported no events")
tcp_rows = []
for line in tcp_path.read_text(errors="replace").splitlines():
    try:
        tcp_rows.append(json.loads(line))
    except json.JSONDecodeError:
        failures.append("TCP evidence contains invalid JSON")
tcp_markets = {row.get("market") for row in tcp_rows if row.get("kind") == "event" and row.get("market")}
check(tcp_status == 0, f"TCP MessagePack client exited with status {tcp_status}")
check({"BTC-PERPETUAL", "BTC_USDC-PERPETUAL"} <= tcp_markets, f"TCP event markets observed={sorted(tcp_markets)}")

journal_failures = count(r"journal sink enqueue failed|journal[^\n]*(?:drop|fail|overflow)", re.I)
clickhouse_failures = count(r"clickhouse.*(?:persistence failed:|startup failed|enqueue failed|replay.*rejected=[1-9][0-9]*|dead.?letter|failed=[1-9][0-9]*|dropped=[1-9][0-9]*)", re.I)
check(journal_failures == 0, f"{journal_failures} journal failure/drop diagnostics")
check(clickhouse_failures == 0, f"{clickhouse_failures} ClickHouse failure/drop diagnostics")

journal_summary = json.loads(journal_summary_path.read_text())
check(journal_summary.get("frames", 0) > 0, "journal summary reported no complete frames")
check(journal_summary.get("framed_bytes", 0) > 4, "journal summary reported no framed payload bytes")
shutdown_rows = [line for line in shutdown_path.read_text(errors="replace").splitlines() if line]
check(shutdown_failed == 0, "feed required forced termination or returned an unsuccessful status")
check(len(shutdown_rows) == 1, f"expected one shutdown result, observed {len(shutdown_rows)}")

valid = []
for line in stats_path.read_text(errors="replace").splitlines():
    fields = line.split("\t", 1)
    if len(fields) != 2 or fields[1] == "ERROR":
        continue
    try:
        values = [int(x) for x in fields[1].split()]
        if len(values) == 9:
            valid.append(values)
    except ValueError:
        pass
check(valid, "no successful observability stats samples")
if valid:
    first_stats, last_stats = valid[0], valid[-1]
    check(last_stats[0] > 0 and last_stats[1] > 0, "observability stats reported no active symbols")
    check(last_stats[2] == 0, f"observability stats subscriptions={last_stats[2]} (client subscription leak)")
    check(last_stats[3] > first_stats[3], "observability stats event counter did not advance")
    check(last_stats[4] == 0, f"observability stats dropped_events={last_stats[4]}")
    check(last_stats[5] == 0, f"observability stats decode_errors={last_stats[5]}")
    check(last_stats[7] == 0, f"observability stats persistence_dropped={last_stats[7]}")
    check(last_stats[8] == 0, f"observability stats persistence_failed={last_stats[8]}")

print(f"RELIABILITY_LOG={log_path}")
print(f"RELIABILITY_STATS={stats_path}")
print(f"READINESS_EVIDENCE={readiness_path}")
print(f"METADATA_EVIDENCE={metadata_path}")
print(f"TCP_EVIDENCE={tcp_path}")
print(f"JOURNAL_EVIDENCE={journal_summary_path}")
print(f"SHUTDOWN_EVIDENCE={shutdown_path}")
print(f"EVIDENCE_DIRECTORY={log_path.parent}")
print(f"registry_probe={probe_symbols} registry_runtime={runtime_symbols} desired_channels={expected[-1] if expected else 0}")
print(f"initial_batches={dict(first)} rejects={rejects} unknown_diagnostics={unknowns} reconnects={reconnects} duplicate_indicators={duplicates}")
print(f"journal_frames={journal_summary.get('frames', 0)} journal_failure_indicators={journal_failures} clickhouse_failure_indicators={clickhouse_failures}")
if failures:
    print("FAIL")
    for failure in failures:
        print(f"  - {failure}")
    raise SystemExit(1)
print(f"PASS (metadata refresh window observed for {refresh_secs}s cadence; reconnect_required={require_reconnect})")
PY

trap - EXIT INT TERM
exit 0
