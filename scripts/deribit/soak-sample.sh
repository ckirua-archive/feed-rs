#!/usr/bin/env bash
# Periodic soak sampler for deribit-feed (no secrets printed).
set -euo pipefail
LOG_DIR=/var/lib/deribit-feed/soak
mkdir -p "$LOG_DIR"
TS=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$LOG_DIR/sample-$TS.txt"
{
  echo "ts_utc=$TS"
  echo "ts_iso=$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "ts_local=$(date '+%Y-%m-%d %H:%M:%S %Z')"
  echo "service=$(systemctl is-active deribit-feed || true)"
  echo "registry_expected_band=${RELIABILITY_REGISTRY_MIN:-5}..${RELIABILITY_REGISTRY_MAX:-128}"
  echo "readyz_http=$(curl -sS -o /tmp/deribit-readyz.json -w '%{http_code}' http://127.0.0.1:6104/readyz || echo 000)"
  echo "readyz_body=$(tr -d '\n' </tmp/deribit-readyz.json 2>/dev/null || true)"
  curl -sS http://127.0.0.1:6104/metrics | grep -E '^deribit_feed_(ready|metadata_ready|subscriptions_ready|unknown_symbols_total|filtered_events_total|subscription_pending|reconnects_total|journal_queue_drops_total|malformed_payloads_total|normalized_events_total|decoded_events_total|fanout_drops_total|subscription_rejects_total) '
  echo "journal_du=$(du -sh /var/lib/deribit-feed/journal 2>/dev/null | awk '{print $1}')"
  python3 - <<'PY'
import urllib.request
from pathlib import Path
env={}
for line in Path('/etc/deribit-btc/deribit-feed.env').read_text().splitlines():
    if not line.strip() or line.strip().startswith('#') or '=' not in line: continue
    k,v=line.split('=',1); env[k]=v
user=env.get('CLICKHOUSE_USER','default'); pw=env.get('CLICKHOUSE_PASSWORD',''); db=env.get('CLICKHOUSE_DATABASE','deribit_btc')
auth=urllib.request.HTTPPasswordMgrWithDefaultRealm(); auth.add_password(None,'http://127.0.0.1:8123/',user,pw)
opener=urllib.request.build_opener(urllib.request.HTTPBasicAuthHandler(auth))
def q(sql):
    return opener.open(urllib.request.Request('http://127.0.0.1:8123/', data=sql.encode(), method='POST'), timeout=30).read().decode().strip()
tables=['price_indexes','perpetuals','trades','feed_events','volatility_indexes','journal_checkpoints','journal_dead_letters']
for t in tables:
    try:
        print(f'ch_{t}={q(f"SELECT count() FROM {db}.{t}")}')
    except Exception as e:
        print(f'ch_{t}=err')
try:
    print('ch_checkpoint_max=', q(f"SELECT max(checkpoint_offset) FROM {db}.journal_checkpoints"))
except Exception:
    print('ch_checkpoint_max=na')
PY
} >"$OUT" 2>&1
echo "wrote $OUT"
cat "$OUT"
