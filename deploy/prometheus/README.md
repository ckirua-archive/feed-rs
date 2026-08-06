# Prometheus scrapes + alerts (Lane C)

In-repo artifacts for all **seven** public feeds plus feed-archive. Host install
is a deploy-gate / watchdog step — lane agents do not reload production
Prometheus.

## Ports (loopback `/metrics`)

| Feed | Job | Health port |
|------|-----|-------------|
| hip3 | `hip3-feed` | `127.0.0.1:6003` |
| deribit | `deribit-feed` | `127.0.0.1:6104` |
| kraken | `kraken-feed` | `127.0.0.1:6204` |
| okx | `okx-feed` | `127.0.0.1:6304` |
| binance | `binance-feed` | `127.0.0.1:6404` |
| bybit | `bybit-feed` | `127.0.0.1:6504` |
| lighter | `lighter-feed` | `127.0.0.1:6604` |

Archive capacity / run / conflict metrics are published as node_exporter
**textfiles** under `/var/lib/feed-archive` (see
[`../feed-archive/node-exporter-textfile.conf`](../feed-archive/node-exporter-textfile.conf)).

## Alert coverage (minimum)

Per feed:

- unit down / scrape `up==0` / `*_feed_ready==0` for ≥5m
- journal writes flat ≥10m while ready (`journal_writes_total`, or OKX
  `persistence_accepted_total`)
- persistence / ClickHouse errors or dead-letters rising

Archive / host:

- archive timer or oneshot **failed** / timer inactive
- S3 conflicts via `feed_parquet_inventory_invalid_state_count > 0`
- disk ≥70 / 80 / 90% (archive capacity metrics + root filesystem)

## Layout

| Path | Role |
|------|------|
| [`prometheus.yml`](prometheus.yml) | Full host recipe → `/etc/prometheus/prometheus.yml` |
| [`install.sh`](install.sh) | Copy rules + recipe, `promtool check`, reload |
| `deploy/<venue>/prometheus-*-feed.yml` | Optional scrape fragments |
| `deploy/<venue>/*alerts*.yml` | Per-venue rule files |
| `deploy/feed-archive/archive-alerts.yml` | Archive + disk + timer rules |

## Validate without installing

```sh
promtool check rules deploy/deribit/alerts-deribit-feed.yml
promtool check rules deploy/hip3/hip3-feed-alerts.yml
promtool check rules deploy/kraken/kraken-feed-alerts.yml
promtool check rules deploy/okx/okx-feed-alerts.yml
promtool check rules deploy/binance/binance-feed-alerts.yml
promtool check rules deploy/bybit/bybit-feed-alerts.yml
promtool check rules deploy/lighter/lighter-feed-alerts.yml
promtool check rules deploy/feed-archive/archive-alerts.yml

# rule_files in prometheus.yml are flat names (host layout). Stage to check:
tmp=$(mktemp -d)
cp deploy/prometheus/prometheus.yml "$tmp/"
cp deploy/deribit/alerts-deribit-feed.yml \
   deploy/hip3/hip3-feed-alerts.yml \
   deploy/kraken/kraken-feed-alerts.yml \
   deploy/okx/okx-feed-alerts.yml \
   deploy/binance/binance-feed-alerts.yml \
   deploy/bybit/bybit-feed-alerts.yml \
   deploy/lighter/lighter-feed-alerts.yml \
   deploy/feed-archive/archive-alerts.yml \
   "$tmp/"
promtool check config "$tmp/prometheus.yml"
rm -rf "$tmp"
```

## Host install + reload

```sh
sudo ./deploy/prometheus/install.sh /path/to/feed-rs
# or from repo root after merge:
sudo ./deploy/prometheus/install.sh
```

Manual equivalent:

1. Copy each `*alerts*.yml` / `alerts-*.yml` into `/etc/prometheus/`.
2. Install [`prometheus.yml`](prometheus.yml) as `/etc/prometheus/prometheus.yml`
   (script keeps `prometheus.yml.pre-feed-rs.bak` on first run).
3. Ensure node_exporter textfile collector can read `/var/lib/feed-archive`.
4. `promtool check rules …` and `promtool check config /etc/prometheus/prometheus.yml`.
5. `sudo systemctl reload prometheus` (or `restart` if inactive).

## Smoke after reload

```sh
curl -fsS 'http://127.0.0.1:9090/api/v1/targets' | jq '.data.activeTargets[] | {job:.labels.job, health:.health}'
curl -fsS 'http://127.0.0.1:9090/api/v1/rules' | jq '.data.groups[].name'
```

Expect seven `*-feed` jobs healthy (when units are up) plus `node`, and rule
groups for each feed plus `feed-archive`.
