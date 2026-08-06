#!/usr/bin/env bash
# feed-watchdog-heal.sh — rate-limited auto-heal for LIVE public feeds.
# Lane D (feed-watchdog-heal). Does not edit venue crate sources.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${FEED_WATCHDOG_STATE_DIR:=/var/lib/feed-watchdog-heal}"
: "${FEED_WATCHDOG_DRY_RUN:=0}"
: "${FEED_WATCHDOG_READY_STREAK:=2}"
: "${FEED_WATCHDOG_JOURNAL_STALE_SECS:=600}"
: "${FEED_WATCHDOG_MAX_ACTIONS_PER_HOUR:=3}"
: "${FEED_WATCHDOG_CURL_TIMEOUT_SECS:=3}"
: "${FEED_ARCHIVE_MAINTENANCE_LOCK:=/run/feed-archive/maintenance.lock}"
: "${FEED_JOURNAL_ROTATE_LOCK:=/run/feed-archive/journal-rotate.lock}"
: "${HIP3_ROTATE_JOURNAL_BYTES:=536870912}"
: "${HIP3_JOURNAL_DIR:=/var/lib/hip3-feed/journal}"
: "${HIP3_ROTATE_ADAPTER:=${SCRIPT_DIR}/hip3-journal-rotate.sh}"

# Optional overrides for tests / non-host runs.
: "${FEED_WATCHDOG_SYSTEMCTL:=systemctl}"
: "${FEED_WATCHDOG_CURL:=curl}"
: "${FEED_WATCHDOG_FLOCK:=flock}"
: "${FEED_WATCHDOG_DATE:=date}"
: "${FEED_WATCHDOG_NOW:=}"

log() {
  # systemd oneshot captures stdout/stderr into journald.
  printf '%s\n' "feed-watchdog-heal: $*"
}

now_epoch() {
  if [[ -n "${FEED_WATCHDOG_NOW}" ]]; then
    printf '%s\n' "${FEED_WATCHDOG_NOW}"
  else
    "${FEED_WATCHDOG_DATE}" +%s
  fi
}

is_truthy() {
  case "${1:-}" in
    1|true|TRUE|yes|YES|on|ON) return 0 ;;
    *) return 1 ;;
  esac
}

# Returns 0 if the named systemd unit is currently running a oneshot/job.
archive_unit_busy() {
  local unit="$1"
  local state
  state="$("${FEED_WATCHDOG_SYSTEMCTL}" is-active "${unit}" 2>/dev/null || true)"
  case "${state}" in
    active|activating|reloading) return 0 ;;
    *) return 1 ;;
  esac
}

# Non-blocking probe: return 0 if lock path is free or absent; 1 if held.
lock_is_free() {
  local path="$1"
  if [[ ! -e "${path}" ]]; then
    return 0
  fi
  if "${FEED_WATCHDOG_FLOCK}" --exclusive --nonblock "${path}" -c true 2>/dev/null; then
    return 0
  fi
  return 1
}

archive_busy() {
  if ! lock_is_free "${FEED_ARCHIVE_MAINTENANCE_LOCK}"; then
    log "skip: archive maintenance lock held (${FEED_ARCHIVE_MAINTENANCE_LOCK})"
    return 0
  fi
  if ! lock_is_free "${FEED_JOURNAL_ROTATE_LOCK}"; then
    log "skip: journal rotate lock held (${FEED_JOURNAL_ROTATE_LOCK})"
    return 0
  fi
  if archive_unit_busy feed-archive-venues.service; then
    log "skip: feed-archive-venues.service busy"
    return 0
  fi
  if archive_unit_busy feed-archive-maintenance.service; then
    log "skip: feed-archive-maintenance.service busy"
    return 0
  fi
  return 1
}

unit_is_active() {
  local unit="$1"
  local state
  state="$("${FEED_WATCHDOG_SYSTEMCTL}" is-active "${unit}" 2>/dev/null || true)"
  [[ "${state}" == "active" ]]
}

# LIVE feeds only. Empty live_env means "treat as live when unit is active"
# (OKX has no FEED_LIVE flag in its env example).
feed_is_live() {
  local unit="$1"
  local live_env_file="$2"
  local live_var="$3"

  if ! unit_is_active "${unit}"; then
    return 1
  fi
  if [[ -z "${live_var}" ]]; then
    return 0
  fi
  if [[ -n "${live_env_file}" && -r "${live_env_file}" ]]; then
    # shellcheck disable=SC1090
    live_val="$(
      set +e
      # Prefer grep over sourcing full env (may contain secrets).
      grep -E "^${live_var}=" "${live_env_file}" 2>/dev/null | tail -n1 | cut -d= -f2- | tr -d '\r' | tr -d '"' | tr -d "'"
    )"
    case "${live_val}" in
      false|FALSE|0|no|NO|off|OFF) return 1 ;;
    esac
  fi
  return 0
}

# HTTP 200 + JSON status=ready ⇒ ready. Anything else ⇒ not ready.
readyz_is_ready() {
  local url="$1"
  local body code tmp
  tmp="$(mktemp)"
  code="$(
    "${FEED_WATCHDOG_CURL}" -sS -m "${FEED_WATCHDOG_CURL_TIMEOUT_SECS}" \
      -o "${tmp}" -w '%{http_code}' \
      "${url}" 2>/dev/null || echo "000"
  )"
  body="$(cat "${tmp}" 2>/dev/null || true)"
  rm -f "${tmp}"
  if [[ "${code}" != "200" ]]; then
    return 1
  fi
  # Prefer explicit status field; fall back to ready=true boolean used by some feeds.
  if printf '%s' "${body}" | grep -Eq '"status"[[:space:]]*:[[:space:]]*"ready"'; then
    return 0
  fi
  if printf '%s' "${body}" | grep -Eq '"ready"[[:space:]]*:[[:space:]]*true'; then
    return 0
  fi
  return 1
}

# Bytes for a file journal, or sum of files under a day-dir / journal root.
journal_bytes() {
  local path="$1"
  if [[ -z "${path}" || ! -e "${path}" ]]; then
    printf '0\n'
    return 0
  fi
  if [[ -f "${path}" ]]; then
    wc -c <"${path}" | tr -d ' '
    return 0
  fi
  # Directory journals (hip3/deribit): prefer today's UTC day, else whole tree.
  local today
  today="$("${FEED_WATCHDOG_DATE}" -u +%Y-%m-%d)"
  if [[ -d "${path}/${today}" ]]; then
    du -sb "${path}/${today}" 2>/dev/null | awk '{print $1}'
    return 0
  fi
  du -sb "${path}" 2>/dev/null | awk '{print $1}'
}

# Newest mtime (epoch) among a file or files under a directory.
journal_mtime_epoch() {
  local path="$1"
  if [[ -z "${path}" || ! -e "${path}" ]]; then
    printf '0\n'
    return 0
  fi
  if [[ -f "${path}" ]]; then
    "${FEED_WATCHDOG_DATE}" -r "${path}" +%s 2>/dev/null || stat -c %Y "${path}"
    return 0
  fi
  local newest=0 m count=0
  # Cap file walks so a 5m tick stays cheap on large journal trees.
  while IFS= read -r f; do
    [[ -z "${f}" ]] && continue
    m="$(stat -c %Y "${f}" 2>/dev/null || echo 0)"
    if (( m > newest )); then
      newest=${m}
    fi
    count=$((count + 1))
    if (( count >= 200 )); then
      break
    fi
  done < <(find "${path}" -type f 2>/dev/null)
  printf '%s\n' "${newest}"
}

streak_path() {
  printf '%s/streak/%s\n' "${FEED_WATCHDOG_STATE_DIR}" "$1"
}

actions_path() {
  printf '%s/actions/%s.log\n' "${FEED_WATCHDOG_STATE_DIR}" "$1"
}

read_streak() {
  local p
  p="$(streak_path "$1")"
  if [[ -f "${p}" ]]; then
    tr -d '[:space:]' <"${p}"
  else
    printf '0\n'
  fi
}

write_streak() {
  local unit="$1" value="$2"
  mkdir -p "${FEED_WATCHDOG_STATE_DIR}/streak"
  printf '%s\n' "${value}" >"$(streak_path "${unit}")"
}

# Count actions in the last 3600 seconds; return 0 if under limit.
rate_limit_ok() {
  local unit="$1"
  local p now cutoff count line
  p="$(actions_path "${unit}")"
  mkdir -p "${FEED_WATCHDOG_STATE_DIR}/actions"
  touch "${p}"
  now="$(now_epoch)"
  cutoff=$((now - 3600))
  count=0
  local tmp
  tmp="$(mktemp)"
  while IFS= read -r line || [[ -n "${line}" ]]; do
    [[ -z "${line}" ]] && continue
    if [[ "${line}" =~ ^[0-9]+$ ]] && (( line >= cutoff )); then
      printf '%s\n' "${line}" >>"${tmp}"
      count=$((count + 1))
    fi
  done <"${p}"
  mv "${tmp}" "${p}"
  if (( count >= FEED_WATCHDOG_MAX_ACTIONS_PER_HOUR )); then
    log "rate-limit: ${unit} already ${count} actions in last hour (max ${FEED_WATCHDOG_MAX_ACTIONS_PER_HOUR})"
    return 1
  fi
  return 0
}

record_action() {
  local unit="$1"
  mkdir -p "${FEED_WATCHDOG_STATE_DIR}/actions"
  now_epoch >>"$(actions_path "${unit}")"
}

restart_unit() {
  local unit="$1" reason="$2"
  if ! rate_limit_ok "${unit}"; then
    return 1
  fi
  if archive_busy; then
    return 1
  fi
  log "restart ${unit} reason=${reason}"
  if is_truthy "${FEED_WATCHDOG_DRY_RUN}"; then
    log "dry-run: would systemctl restart ${unit}"
    record_action "${unit}"
    return 0
  fi
  if "${FEED_WATCHDOG_SYSTEMCTL}" restart "${unit}"; then
    record_action "${unit}"
    log "restarted ${unit}"
    return 0
  fi
  log "error: systemctl restart ${unit} failed"
  return 1
}

rotate_hip3() {
  local reason="$1"
  local unit="hip3-feed.service"
  if ! rate_limit_ok "${unit}"; then
    return 1
  fi
  if archive_busy; then
    return 1
  fi
  log "hip3 rotate reason=${reason} journal_dir=${HIP3_JOURNAL_DIR} min_bytes=${HIP3_ROTATE_JOURNAL_BYTES}"
  local rc=0
  if is_truthy "${FEED_WATCHDOG_DRY_RUN}"; then
    log "dry-run: would invoke ${HIP3_ROTATE_ADAPTER}"
    # Still exercise the adapter in dry-run so missing helpers surface as exit 3.
    FEED_WATCHDOG_DRY_RUN=1 "${HIP3_ROTATE_ADAPTER}" \
      --journal-dir "${HIP3_JOURNAL_DIR}" \
      --min-bytes "${HIP3_ROTATE_JOURNAL_BYTES}" \
      --dry-run || rc=$?
  else
    "${HIP3_ROTATE_ADAPTER}" \
      --journal-dir "${HIP3_JOURNAL_DIR}" \
      --min-bytes "${HIP3_ROTATE_JOURNAL_BYTES}" || rc=$?
  fi
  case "${rc}" in
    0)
      record_action "${unit}"
      log "hip3 rotate ok"
      return 0
      ;;
    2)
      log "hip3 rotate skipped (not needed)"
      return 0
      ;;
    3)
      log "hip3 rotate helper missing (Lane A); not falling back to restart"
      return 1
      ;;
    *)
      log "hip3 rotate failed rc=${rc}"
      return 1
      ;;
  esac
}

# name|unit|readyz_url|journal_path|live_env_file|live_var|special
# special: hip3 enables large-journal rotate path
default_feeds() {
  cat <<'EOF'
hip3|hip3-feed.service|http://127.0.0.1:6003/readyz|/var/lib/hip3-feed/journal|/etc/hip3/hip3-feed.env|HL_FEED_LIVE|hip3
deribit|deribit-feed.service|http://127.0.0.1:6104/readyz|/var/lib/deribit-feed/journal|/etc/deribit-btc/deribit-feed.env|DERIBIT_FEED_LIVE|
kraken|kraken-feed.service|http://127.0.0.1:6204/readyz|/var/lib/kraken-feed/journal/events.journal|/etc/kraken-feed/kraken-feed.env|KRAKEN_FEED_LIVE|
okx|okx-feed.service|http://127.0.0.1:6304/readyz|/var/lib/okx-feed/journal/events.jsonl|/etc/okx/okx-feed.env||
binance|binance-feed.service|http://127.0.0.1:6404/readyz|/var/lib/binance-feed/journal/events.journal|/etc/binance/binance-feed.env|BINANCE_FEED_LIVE|
bybit|bybit-feed.service|http://127.0.0.1:6504/readyz|/var/lib/bybit-feed/journal/events.journal|/etc/bybit/bybit-feed.env|BYBIT_FEED_LIVE|
lighter|lighter-feed.service|http://127.0.0.1:6604/readyz|/var/lib/lighter-feed/journal/events.journal|/etc/lighter/lighter-feed.env|LIGHTER_FEED_LIVE|
EOF
}

feeds_list() {
  if [[ -n "${FEED_WATCHDOG_FEEDS_FILE:-}" && -r "${FEED_WATCHDOG_FEEDS_FILE}" ]]; then
    cat "${FEED_WATCHDOG_FEEDS_FILE}"
  else
    default_feeds
  fi
}

heal_one() {
  local name="$1" unit="$2" url="$3" journal="$4" env_file="$5" live_var="$6" special="$7"
  local streak ready=0 stale=0 need=0 reason="" bytes=0 mtime=0 age=0 now

  if ! feed_is_live "${unit}" "${env_file}" "${live_var}"; then
    write_streak "${unit}" 0
    log "skip ${name}: not LIVE or unit inactive"
    return 0
  fi

  if readyz_is_ready "${url}"; then
    ready=1
    write_streak "${unit}" 0
  else
    streak="$(read_streak "${unit}")"
    streak=$((streak + 1))
    write_streak "${unit}" "${streak}"
    log "${name}: readyz not ready streak=${streak}"
    if (( streak >= FEED_WATCHDOG_READY_STREAK )); then
      need=1
      reason="readyz_streak=${streak}"
    fi
  fi

  now="$(now_epoch)"
  mtime="$(journal_mtime_epoch "${journal}")"
  if (( mtime > 0 )); then
    age=$((now - mtime))
    if (( age >= FEED_WATCHDOG_JOURNAL_STALE_SECS )); then
      stale=1
      need=1
      if [[ -n "${reason}" ]]; then
        reason="${reason},journal_stale_secs=${age}"
      else
        reason="journal_stale_secs=${age}"
      fi
    fi
  fi

  if (( need == 0 )); then
    if (( ready == 1 )); then
      log "${name}: ok"
    else
      log "${name}: waiting for consecutive not-ready (need ${FEED_WATCHDOG_READY_STREAK})"
    fi
    return 0
  fi

  # Hip3: large journal + not ready → rotate helper (not restart).
  if [[ "${special}" == "hip3" && "${ready}" -eq 0 ]]; then
    bytes="$(journal_bytes "${journal}")"
    if (( bytes >= HIP3_ROTATE_JOURNAL_BYTES )); then
      rotate_hip3 "${reason},journal_bytes=${bytes}" || true
      return 0
    fi
  fi

  restart_unit "${unit}" "${reason}" || true
}

main() {
  mkdir -p "${FEED_WATCHDOG_STATE_DIR}/streak" "${FEED_WATCHDOG_STATE_DIR}/actions"
  log "tick dry_run=${FEED_WATCHDOG_DRY_RUN} state=${FEED_WATCHDOG_STATE_DIR}"

  local line name unit url journal env_file live_var special
  while IFS= read -r line || [[ -n "${line}" ]]; do
    [[ -z "${line}" || "${line}" =~ ^# ]] && continue
    IFS='|' read -r name unit url journal env_file live_var special <<<"${line}"
    heal_one "${name}" "${unit}" "${url}" "${journal}" "${env_file}" "${live_var}" "${special}"
  done < <(feeds_list)

  log "tick done"
}

main "$@"
