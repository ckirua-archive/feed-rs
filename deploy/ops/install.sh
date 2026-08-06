#!/usr/bin/env bash
# Install feed-watchdog-heal scripts + systemd units. Run as root after merge.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SCRIPTS_SRC="${ROOT}/scripts/ops"
UNITS_SRC="${ROOT}/deploy/ops"

install -d -o root -g root -m 0755 /opt/feed-rs/scripts/ops /etc/feed-ops /var/lib/feed-watchdog-heal
install -o root -g root -m 0755 "${SCRIPTS_SRC}/feed-watchdog-heal.sh" /opt/feed-rs/scripts/ops/feed-watchdog-heal.sh
install -o root -g root -m 0755 "${SCRIPTS_SRC}/hip3-journal-rotate.sh" /opt/feed-rs/scripts/ops/hip3-journal-rotate.sh
install -o root -g root -m 0644 "${SCRIPTS_SRC}/README.md" /opt/feed-rs/scripts/ops/README.md

if [[ ! -f /etc/feed-ops/feed-watchdog-heal.env ]]; then
  install -o root -g root -m 0640 "${UNITS_SRC}/feed-watchdog-heal.env.example" /etc/feed-ops/feed-watchdog-heal.env
  echo "installed /etc/feed-ops/feed-watchdog-heal.env from example"
else
  echo "kept existing /etc/feed-ops/feed-watchdog-heal.env"
fi

install -o root -g root -m 0644 "${UNITS_SRC}/feed-watchdog-heal.service" /etc/systemd/system/feed-watchdog-heal.service
install -o root -g root -m 0644 "${UNITS_SRC}/feed-watchdog-heal.timer" /etc/systemd/system/feed-watchdog-heal.timer

systemctl daemon-reload
echo "Installed feed-watchdog-heal. Enable with: systemctl enable --now feed-watchdog-heal.timer"
echo "Do not enable from the lane agent; deploy gate / watchdog owns host enablement."
