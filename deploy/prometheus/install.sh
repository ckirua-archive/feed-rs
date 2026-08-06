# Install feed-rs Prometheus scrapes + alert rules on this host.
#
# Usage (from a feed-rs checkout, as root):
#   ./deploy/prometheus/install.sh
#   ./deploy/prometheus/install.sh /path/to/feed-rs
#
# Does not start feeds. Reloads prometheus after promtool checks succeed.
# Lane agents should not run this against production; watchdog/deploy gate does.

set -euo pipefail

REPO_ROOT="${1:-}"
if [ -z "$REPO_ROOT" ]; then
  SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
  REPO_ROOT="$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)"
fi

PROM_DIR="${PROM_DIR:-/etc/prometheus}"
PROM_SERVICE="${PROM_SERVICE:-prometheus}"

if [ ! -d "$REPO_ROOT/deploy" ]; then
  echo "ERROR: deploy/ not found under REPO_ROOT=$REPO_ROOT" >&2
  exit 1
fi

if [ ! -d "$PROM_DIR" ]; then
  echo "ERROR: Prometheus config directory missing: $PROM_DIR" >&2
  exit 1
fi

install -d -m 0755 "$PROM_DIR"

copy_rule() {
  local src="$1"
  local dest="$2"
  install -m 0644 "$src" "$dest"
  echo "installed $dest"
}

copy_rule "$REPO_ROOT/deploy/deribit/alerts-deribit-feed.yml" "$PROM_DIR/alerts-deribit-feed.yml"
copy_rule "$REPO_ROOT/deploy/hip3/hip3-feed-alerts.yml" "$PROM_DIR/hip3-feed-alerts.yml"
copy_rule "$REPO_ROOT/deploy/kraken/kraken-feed-alerts.yml" "$PROM_DIR/kraken-feed-alerts.yml"
copy_rule "$REPO_ROOT/deploy/okx/okx-feed-alerts.yml" "$PROM_DIR/okx-feed-alerts.yml"
copy_rule "$REPO_ROOT/deploy/binance/binance-feed-alerts.yml" "$PROM_DIR/binance-feed-alerts.yml"
copy_rule "$REPO_ROOT/deploy/bybit/bybit-feed-alerts.yml" "$PROM_DIR/bybit-feed-alerts.yml"
copy_rule "$REPO_ROOT/deploy/lighter/lighter-feed-alerts.yml" "$PROM_DIR/lighter-feed-alerts.yml"
copy_rule "$REPO_ROOT/deploy/feed-archive/archive-alerts.yml" "$PROM_DIR/archive-alerts.yml"

# Venue scrape fragments (optional reference copies; main recipe is authoritative).
copy_rule "$REPO_ROOT/deploy/hip3/prometheus-hip3-feed.yml" "$PROM_DIR/prometheus-hip3-feed.yml"
copy_rule "$REPO_ROOT/deploy/deribit/prometheus-deribit-feed.yml" "$PROM_DIR/prometheus-deribit-feed.yml"
copy_rule "$REPO_ROOT/deploy/kraken/prometheus-kraken-feed.yml" "$PROM_DIR/prometheus-kraken-feed.yml"
copy_rule "$REPO_ROOT/deploy/okx/prometheus-okx-feed.yml" "$PROM_DIR/prometheus-okx-feed.yml"
copy_rule "$REPO_ROOT/deploy/binance/prometheus-binance-feed.yml" "$PROM_DIR/prometheus-binance-feed.yml"
copy_rule "$REPO_ROOT/deploy/bybit/prometheus-bybit-feed.yml" "$PROM_DIR/prometheus-bybit-feed.yml"
copy_rule "$REPO_ROOT/deploy/lighter/prometheus-lighter-feed.yml" "$PROM_DIR/prometheus-lighter-feed.yml"

if [ -f "$PROM_DIR/prometheus.yml" ] && [ ! -f "$PROM_DIR/prometheus.yml.pre-feed-rs.bak" ]; then
  cp -a "$PROM_DIR/prometheus.yml" "$PROM_DIR/prometheus.yml.pre-feed-rs.bak"
  echo "backed up existing prometheus.yml -> prometheus.yml.pre-feed-rs.bak"
fi
copy_rule "$REPO_ROOT/deploy/prometheus/prometheus.yml" "$PROM_DIR/prometheus.yml"

echo "Checking rule files with promtool..."
for f in \
  alerts-deribit-feed.yml \
  hip3-feed-alerts.yml \
  kraken-feed-alerts.yml \
  okx-feed-alerts.yml \
  binance-feed-alerts.yml \
  bybit-feed-alerts.yml \
  lighter-feed-alerts.yml \
  archive-alerts.yml
do
  promtool check rules "$PROM_DIR/$f"
done

echo "Checking prometheus config..."
promtool check config "$PROM_DIR/prometheus.yml"

echo "Reloading $PROM_SERVICE..."
if systemctl is-active --quiet "$PROM_SERVICE"; then
  systemctl reload "$PROM_SERVICE"
else
  systemctl restart "$PROM_SERVICE"
fi

echo "Smoke: rules loaded"
curl -fsS 'http://127.0.0.1:9090/api/v1/rules' | head -c 200 >/dev/null
echo "OK: install complete. Verify targets at http://127.0.0.1:9090/targets"
