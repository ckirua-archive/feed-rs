#!/usr/bin/env bash
# Adapter to Lane A's hip3 journal rotate helper.
# See scripts/ops/README.md for the CLI/env contract.
set -euo pipefail

JOURNAL_DIR="${HIP3_JOURNAL_DIR:-/var/lib/hip3-feed/journal}"
MIN_BYTES="${HIP3_ROTATE_JOURNAL_BYTES:-536870912}"
ARCHIVE_PREFIX="${HIP3_ROTATE_ARCHIVE_PREFIX:-journal-archive}"
DRY_RUN="${FEED_WATCHDOG_DRY_RUN:-0}"

usage() {
  cat <<'EOF'
Usage: hip3-journal-rotate.sh [--journal-dir PATH] [--min-bytes N]
                              [--archive-prefix NAME] [--dry-run]

Thin adapter: exec Lane A's helper when present; otherwise exit 3.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --journal-dir)
      JOURNAL_DIR="${2:?}"
      shift 2
      ;;
    --min-bytes)
      MIN_BYTES="${2:?}"
      shift 2
      ;;
    --archive-prefix)
      ARCHIVE_PREFIX="${2:?}"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "hip3-journal-rotate: unknown arg: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

resolve_helper() {
  if [[ -n "${HIP3_JOURNAL_ROTATE_HELPER:-}" && -x "${HIP3_JOURNAL_ROTATE_HELPER}" ]]; then
    printf '%s\n' "${HIP3_JOURNAL_ROTATE_HELPER}"
    return 0
  fi
  if [[ -x /opt/hip3/bin/hip3-journal-rotate ]]; then
    printf '%s\n' /opt/hip3/bin/hip3-journal-rotate
    return 0
  fi
  return 1
}

if ! HELPER="$(resolve_helper)"; then
  echo "hip3-journal-rotate: Lane A helper missing (set HIP3_JOURNAL_ROTATE_HELPER or install /opt/hip3/bin/hip3-journal-rotate)" >&2
  exit 3
fi

args=(--journal-dir "${JOURNAL_DIR}" --min-bytes "${MIN_BYTES}" --archive-prefix "${ARCHIVE_PREFIX}")
if [[ "${DRY_RUN}" == "1" || "${DRY_RUN}" == "true" ]]; then
  args+=(--dry-run)
fi

echo "hip3-journal-rotate: invoking ${HELPER} ${args[*]}"
exec "${HELPER}" "${args[@]}"
