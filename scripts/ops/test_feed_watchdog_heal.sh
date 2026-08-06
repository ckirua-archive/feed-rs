#!/usr/bin/env bash
# Dry-run / unit tests for feed-watchdog-heal (no host mutation).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HEAL="${ROOT}/scripts/ops/feed-watchdog-heal.sh"
ADAPTER="${ROOT}/scripts/ops/hip3-journal-rotate.sh"
PASS=0
FAIL=0

assert_eq() {
  local label="$1" got="$2" want="$3"
  if [[ "${got}" == "${want}" ]]; then
    echo "PASS: ${label}"
    PASS=$((PASS + 1))
  else
    echo "FAIL: ${label} got='${got}' want='${want}'" >&2
    FAIL=$((FAIL + 1))
  fi
}

assert_contains() {
  local label="$1" hay="$2" needle="$3"
  if printf '%s' "${hay}" | grep -Fq "${needle}"; then
    echo "PASS: ${label}"
    PASS=$((PASS + 1))
  else
    echo "FAIL: ${label} missing '${needle}' in:" >&2
    printf '%s\n' "${hay}" >&2
    FAIL=$((FAIL + 1))
  fi
}

WORKDIR="$(mktemp -d)"
trap 'rm -rf "${WORKDIR}"' EXIT

mkdir -p "${WORKDIR}/bin" "${WORKDIR}/state" "${WORKDIR}/journals" "${WORKDIR}/locks"
chmod +x "${HEAL}" "${ADAPTER}"

# --- Mock binaries ----------------------------------------------------------
cat >"${WORKDIR}/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
cmd="${1:-}"
unit="${2:-}"
case "${cmd}" in
  is-active)
    case "${unit}" in
      feed-archive-venues.service|feed-archive-maintenance.service)
        echo "${MOCK_ARCHIVE_STATE:-inactive}"
        ;;
      *)
        # All feed units active unless listed in MOCK_INACTIVE_UNITS
        if printf '%s' " ${MOCK_INACTIVE_UNITS:-} " | grep -Fq " ${unit} "; then
          echo inactive
        else
          echo active
        fi
        ;;
    esac
    ;;
  restart)
    echo "RESTART ${unit}" >>"${MOCK_RESTART_LOG}"
    ;;
  *)
    echo "systemctl: unsupported ${cmd}" >&2
    exit 1
    ;;
esac
EOF
chmod +x "${WORKDIR}/bin/systemctl"

cat >"${WORKDIR}/bin/curl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# Parse -o OUT -w FMT URL (order used by heal script).
out=""
url=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    -w) shift 2 ;;
    -sS|-s) shift ;;
    -m) shift 2 ;;
    *) url="$1"; shift ;;
  esac
done
key="${url}"
# Map URL → MOCK_READYZ_<port>
port="$(printf '%s' "${url}" | sed -n 's|.*:\([0-9]*\)/readyz|\1|p')"
var="MOCK_READYZ_${port}"
status="${!var:-ready}"
if [[ "${status}" == "ready" ]]; then
  printf '{"status":"ready"}\n' >"${out}"
  printf '200'
else
  printf '{"status":"not_ready"}\n' >"${out}"
  printf '503'
fi
EOF
chmod +x "${WORKDIR}/bin/curl"

cat >"${WORKDIR}/bin/flock" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# flock --exclusive --nonblock PATH -c true
path=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --exclusive|--nonblock) shift ;;
    -c) shift 2; break ;;
    *) path="$1"; shift ;;
  esac
done
if printf '%s' " ${MOCK_HELD_LOCKS:-} " | grep -Fq " ${path} "; then
  exit 1
fi
exit 0
EOF
chmod +x "${WORKDIR}/bin/flock"

export PATH="${WORKDIR}/bin:${PATH}"
export FEED_WATCHDOG_SYSTEMCTL="${WORKDIR}/bin/systemctl"
export FEED_WATCHDOG_CURL="${WORKDIR}/bin/curl"
export FEED_WATCHDOG_FLOCK="${WORKDIR}/bin/flock"
export FEED_WATCHDOG_STATE_DIR="${WORKDIR}/state"
# systemctl is mocked; exercise the real restart path (not dry-run skip).
export FEED_WATCHDOG_DRY_RUN=0
export FEED_WATCHDOG_READY_STREAK=2
export FEED_WATCHDOG_JOURNAL_STALE_SECS=600
export FEED_WATCHDOG_MAX_ACTIONS_PER_HOUR=3
export FEED_ARCHIVE_MAINTENANCE_LOCK="${WORKDIR}/locks/maintenance.lock"
export FEED_JOURNAL_ROTATE_LOCK="${WORKDIR}/locks/journal-rotate.lock"
# Lock files must exist for flock probes (absent path ⇒ treated as free).
touch "${FEED_ARCHIVE_MAINTENANCE_LOCK}" "${FEED_JOURNAL_ROTATE_LOCK}"
export MOCK_RESTART_LOG="${WORKDIR}/restarts.log"
export MOCK_ARCHIVE_STATE=inactive
export MOCK_INACTIVE_UNITS=""
export MOCK_HELD_LOCKS=""
: >"${MOCK_RESTART_LOG}"

# Single-feed fixture for focused tests.
cat >"${WORKDIR}/feeds.txt" <<EOF
binance|binance-feed.service|http://127.0.0.1:6404/readyz|${WORKDIR}/journals/binance.journal|${WORKDIR}/binance.env|BINANCE_FEED_LIVE|
hip3|hip3-feed.service|http://127.0.0.1:6003/readyz|${WORKDIR}/journals/hip3|/etc/hip3/hip3-feed.env|HL_FEED_LIVE|hip3
EOF
printf 'BINANCE_FEED_LIVE=true\n' >"${WORKDIR}/binance.env"
# No /etc/hip3 in fixture — empty live_var file means "active ⇒ live".
# Override hip3 live check by providing a readable env:
mkdir -p "${WORKDIR}/etc/hip3"
printf 'HL_FEED_LIVE=true\n' >"${WORKDIR}/etc/hip3/hip3-feed.env"
# Patch feeds file to use fixture hip3 env
cat >"${WORKDIR}/feeds.txt" <<EOF
binance|binance-feed.service|http://127.0.0.1:6404/readyz|${WORKDIR}/journals/binance.journal|${WORKDIR}/binance.env|BINANCE_FEED_LIVE|
hip3|hip3-feed.service|http://127.0.0.1:6003/readyz|${WORKDIR}/journals/hip3|${WORKDIR}/etc/hip3/hip3-feed.env|HL_FEED_LIVE|hip3
EOF
export FEED_WATCHDOG_FEEDS_FILE="${WORKDIR}/feeds.txt"
export HIP3_JOURNAL_DIR="${WORKDIR}/journals/hip3"
export HIP3_ROTATE_ADAPTER="${ADAPTER}"
export HIP3_ROTATE_JOURNAL_BYTES=1000

# Fresh journals (mtime now ⇒ not stale).
printf 'x' >"${WORKDIR}/journals/binance.journal"
mkdir -p "${WORKDIR}/journals/hip3/2026-08-06"
# Small hip3 journal by default
dd if=/dev/zero of="${WORKDIR}/journals/hip3/2026-08-06/feed-trades.msgpack" bs=100 count=1 status=none

export FEED_WATCHDOG_NOW
FEED_WATCHDOG_NOW="$(date +%s)"
# Touch journals to NOW
touch -d "@${FEED_WATCHDOG_NOW}" "${WORKDIR}/journals/binance.journal"
touch -d "@${FEED_WATCHDOG_NOW}" "${WORKDIR}/journals/hip3/2026-08-06/feed-trades.msgpack"

# --- Test: adapter exits 3 when helper missing ------------------------------
set +e
out="$("${ADAPTER}" --journal-dir "${HIP3_JOURNAL_DIR}" --min-bytes 1 --dry-run 2>&1)"
rc=$?
set -e
assert_eq "adapter missing helper exit 3" "${rc}" "3"
assert_contains "adapter missing helper message" "${out}" "Lane A helper missing"

# --- Test: consecutive not-ready triggers restart on 2nd tick ---------------
export MOCK_READYZ_6404=not_ready
export MOCK_READYZ_6003=ready
: >"${MOCK_RESTART_LOG}"
rm -rf "${FEED_WATCHDOG_STATE_DIR}"
mkdir -p "${FEED_WATCHDOG_STATE_DIR}"

out1="$("${HEAL}" 2>&1 || true)"
assert_contains "streak1 waiting" "${out1}" "waiting for consecutive not-ready"
restarts1="$(wc -l <"${MOCK_RESTART_LOG}" | tr -d ' ')"
assert_eq "no restart on first not-ready" "${restarts1}" "0"

out2="$("${HEAL}" 2>&1 || true)"
assert_contains "streak2 restart" "${out2}" "restart binance-feed.service"
restarts2="$(grep -c 'RESTART binance-feed.service' "${MOCK_RESTART_LOG}" || true)"
assert_eq "restart on second not-ready" "${restarts2}" "1"
# Confirm mock systemctl was invoked (not dry-run-only log).
assert_contains "systemctl restart recorded" "$(cat "${MOCK_RESTART_LOG}")" "RESTART binance-feed.service"

# --- Test: rate limit blocks 4th action -------------------------------------
# Record two more actions to hit max=3, then another tick should rate-limit.
FEED_WATCHDOG_NOW=$((FEED_WATCHDOG_NOW + 1))
"${HEAL}" >/dev/null 2>&1 || true
FEED_WATCHDOG_NOW=$((FEED_WATCHDOG_NOW + 1))
"${HEAL}" >/dev/null 2>&1 || true
: >"${MOCK_RESTART_LOG}"
FEED_WATCHDOG_NOW=$((FEED_WATCHDOG_NOW + 1))
out_rl="$("${HEAL}" 2>&1 || true)"
assert_contains "rate limit message" "${out_rl}" "rate-limit: binance-feed.service"
restarts_rl="$(wc -l <"${MOCK_RESTART_LOG}" | tr -d ' ')"
assert_eq "rate limit prevents restart" "${restarts_rl}" "0"

# --- Test: archive lock skips heal ------------------------------------------
rm -rf "${FEED_WATCHDOG_STATE_DIR}"
mkdir -p "${FEED_WATCHDOG_STATE_DIR}"
# Seed streak so next tick would heal
mkdir -p "${FEED_WATCHDOG_STATE_DIR}/streak"
printf '1\n' >"${FEED_WATCHDOG_STATE_DIR}/streak/binance-feed.service"
export MOCK_HELD_LOCKS="${FEED_ARCHIVE_MAINTENANCE_LOCK}"
: >"${MOCK_RESTART_LOG}"
out_lock="$("${HEAL}" 2>&1 || true)"
assert_contains "archive lock skip" "${out_lock}" "archive maintenance lock held"
restarts_lock="$(wc -l <"${MOCK_RESTART_LOG}" | tr -d ' ')"
assert_eq "no restart under archive lock" "${restarts_lock}" "0"
export MOCK_HELD_LOCKS=""

# --- Test: stale journal triggers restart -----------------------------------
rm -rf "${FEED_WATCHDOG_STATE_DIR}"
mkdir -p "${FEED_WATCHDOG_STATE_DIR}"
export MOCK_READYZ_6404=ready
export MOCK_READYZ_6003=ready
stale_ts=$((FEED_WATCHDOG_NOW - 700))
touch -d "@${stale_ts}" "${WORKDIR}/journals/binance.journal"
: >"${MOCK_RESTART_LOG}"
out_stale="$("${HEAL}" 2>&1 || true)"
assert_contains "stale journal restart" "${out_stale}" "journal_stale_secs="
restarts_stale="$(grep -c 'RESTART binance-feed.service' "${MOCK_RESTART_LOG}" || true)"
assert_eq "restart on stale journal" "${restarts_stale}" "1"
touch -d "@${FEED_WATCHDOG_NOW}" "${WORKDIR}/journals/binance.journal"

# --- Test: hip3 large journal + not ready → rotate, not restart -------------
rm -rf "${FEED_WATCHDOG_STATE_DIR}"
mkdir -p "${FEED_WATCHDOG_STATE_DIR}"
export MOCK_READYZ_6404=ready
export MOCK_READYZ_6003=not_ready
# Grow hip3 journal past threshold
dd if=/dev/zero of="${WORKDIR}/journals/hip3/2026-08-06/feed-trades.msgpack" bs=2000 count=1 status=none
touch -d "@${FEED_WATCHDOG_NOW}" "${WORKDIR}/journals/hip3/2026-08-06/feed-trades.msgpack"
# Seed streak=1 so this tick heals
mkdir -p "${FEED_WATCHDOG_STATE_DIR}/streak"
printf '1\n' >"${FEED_WATCHDOG_STATE_DIR}/streak/hip3-feed.service"
: >"${MOCK_RESTART_LOG}"
# Provide a fake Lane A helper that records invocation
cat >"${WORKDIR}/bin/hip3-journal-rotate" <<EOF
#!/usr/bin/env bash
echo "ROTATE \$*" >>"${WORKDIR}/rotate.log"
exit 0
EOF
chmod +x "${WORKDIR}/bin/hip3-journal-rotate"
export HIP3_JOURNAL_ROTATE_HELPER="${WORKDIR}/bin/hip3-journal-rotate"
: >"${WORKDIR}/rotate.log"

out_rot="$("${HEAL}" 2>&1 || true)"
assert_contains "hip3 rotate path" "${out_rot}" "hip3 rotate"
restarts_hip3="$(grep -c 'RESTART hip3-feed.service' "${MOCK_RESTART_LOG}" || true)"
assert_eq "hip3 does not blind-restart" "${restarts_hip3}" "0"
rot_lines="$(wc -l <"${WORKDIR}/rotate.log" | tr -d ' ')"
assert_eq "hip3 rotate helper invoked" "${rot_lines}" "1"

# --- Test: hip3 large journal without helper does not restart ---------------
unset HIP3_JOURNAL_ROTATE_HELPER
rm -f /opt/hip3/bin/hip3-journal-rotate 2>/dev/null || true
rm -rf "${FEED_WATCHDOG_STATE_DIR}"
mkdir -p "${FEED_WATCHDOG_STATE_DIR}/streak"
printf '1\n' >"${FEED_WATCHDOG_STATE_DIR}/streak/hip3-feed.service"
: >"${MOCK_RESTART_LOG}"
out_miss="$("${HEAL}" 2>&1 || true)"
assert_contains "missing helper no fallback" "${out_miss}" "not falling back to restart"
restarts_miss="$(grep -c 'RESTART hip3-feed.service' "${MOCK_RESTART_LOG}" || true)"
assert_eq "no restart when helper missing" "${restarts_miss}" "0"

echo
echo "Results: PASS=${PASS} FAIL=${FAIL}"
if (( FAIL > 0 )); then
  exit 1
fi
exit 0
