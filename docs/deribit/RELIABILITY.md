# Deribit feed reliability validation

This runbook covers the external, read-only smoke test for `deribit-feed`. It validates
public market-data discovery, live WebSocket operation, reconnect behavior, and
optional journal/ClickHouse sinks. It never submits an order and must never be run
with OMS credentials or private keys.

## What the harness does

[`scripts/deribit/deribit-feed-reliability-smoke.sh`](../../scripts/deribit/deribit-feed-reliability-smoke.sh)
performs these checks:

- requires an explicit `RELIABILITY_AUTHORIZED=YES` opt-in and performs three
  public `public/get_instruments` requests (`BTC/future`, `USDC/future`, and
  `BTC/spot`) with `expired=false`;
- saves timestamped public metadata and computes the same supported non-option
  registry universe as the feed;
- starts the feed with `DERIBIT_FEED_LIVE=true`, loopback listeners `6103` and
  `6104`, and no order/private-key configuration;
- polls `/readyz` and `/metrics`, requiring ready status and
  `deribit_feed_unknown_symbols_total=0`;
- connects to the TCP endpoint using length-prefixed named MessagePack,
  subscribes only to `BTC-PERPETUAL` and `BTC_USDC-PERPETUAL`, and records an
  event for each market;
- retains `feed.log`, `stats.tsv`, `readiness.jsonl`, `metadata-counts.json`,
  the three raw metadata responses, and `tcp-events.jsonl` under one UTC run
  directory.

The TCP port is a request/event API: the evidence client sends only two
read-only `subscribe` requests and never sends an order or private request.


Startup readiness accepts both the legacy human-readable stderr markers and the
feed's structured JSON records: `discovered N active/known symbols` or an
`event` of `metadata_ready` with a positive `symbols` count, and `TCP server
listening on ...` or an `event` of `tcp_listening`. The non-empty complete
subscription-set marker remains required in either log format, as does TCP
readiness; these alternatives do not make any readiness condition optional. The
harness also requires both the Global and Market initial subscription batch
markers and a successful `/readyz` response before polling.

The TCP endpoint is a length-prefixed named MessagePack request/event API. The
harness uses it only for the two read-only market subscriptions above. It
polls the loopback HTTP observability listener
(`DERIBIT_HEALTH_HOST`/`DERIBIT_HEALTH_PORT`) with `/metrics` and `/readyz`.
`stats.tsv` shape: normalized events, fanout drops, malformed payloads, journal
writes, and journal queue drops remain directly observable. The current
`/metrics` surface also exposes `deribit_feed_filtered_events_total` for expected
out-of-universe filtering and `deribit_feed_unknown_symbols_total` for true
identity failures; preserve both values in the run evidence even though the
legacy `stats.tsv` shape has no dedicated columns.

The poller's `subscriptions=0` is intentional because it does not create a
client subscription; `persistence_failed=0` is a compatibility placeholder
because `/metrics` does not expose sink failure counters. Neither value is
evidence that every client or persistence sink had zero failures. Use stderr
shutdown statistics, `ClickHouseStats`, and the raw/typed/checkpoint/dead-letter
queries below for that evidence. The poller honors
`RELIABILITY_STATS_INTERVAL_SECS` between requests.

## Evidence classes and proof boundaries
Expected out-of-universe symbols are normal for global channels and are
accounted by `deribit_feed_filtered_events_total`. They MUST be reported separately
and MUST NOT fail a run. `deribit_feed_unknown_symbols_total` is reserved for
genuine unknown-symbol/identity failures; any non-zero value remains a failure
signal. Malformed payloads remain failures. A high filtered count alone is not
evidence of a bad registry or data loss.


Keep these results separate in the acceptance record:

1. **Deterministic mock acceptance** is the local
   `deribit-clickhouse` writer integration suite. It proves request formation,
   projection/event-ID joins, retry and dead-letter accounting, checkpoint
   ordering, queue-overflow accounting, and graceful draining against the
   loopback mock. It does not prove Deribit reachability, TLS/DNS,
   ClickHouse server/engine behavior, disk capacity, configured TTLs, or
   production-duration stability.
2. **Live external smoke** proves only the selected public network and the
   exact enabled process configuration for the recorded run. It requires
   metadata, subscription, reconnect (when requested), readiness, and sink
   evidence described below. A run with a disabled journal or ClickHouse sink
   is not persistence proof.
3. **Staging proof** is required for deployment-specific claims: real
   ClickHouse queries and effective TTL definitions, journal filesystem
   retention/cleanup, disk alerts, queue/dead-letter pressure handling, and
   a controlled network interruption. A deterministic pass or short startup
   smoke MUST NOT be relabeled as staging or production soak evidence.

The repository has a recorded local production-style deployment and persistence
run in [`docs/STATUS.md`](STATUS.md). The post-fix reconnect acknowledgement
retry is deployed and current readiness is healthy. A longer uninterrupted
post-fix soak remains an operational follow-up; every future run must record
the binary/configuration identity, UTC start/end, network, enabled sinks,
evidence paths, and intentional fault injections.

## Prerequisites and authorization

Run from the repository root on a host authorized to contact the selected public
network. The operator needs `bash`, `cargo` (unless using `DERIBIT_FEED_BINARY`),
`curl`, `python3`, `setsid`, `grep`, and `awk`. The feed's normal Rust build and
runtime prerequisites also apply.

The harness intentionally refuses non-loopback `DERIBIT_FEED_HOST` and
`DERIBIT_HEALTH_HOST`. Set the public network and endpoints explicitly when overriding
defaults, and do not place a password or token in the command line:

```sh
export RELIABILITY_AUTHORIZED=YES
export DERIBIT_NETWORK=mainnet                 # or testnet
export DERIBIT_INFO_URL=https://www.deribit.com/api/v2
export DERIBIT_FEED_WS_URL=wss://www.deribit.com/ws/api/v2
export DERIBIT_FEED_PORT=6103
export DERIBIT_HEALTH_HOST=127.0.0.1
export DERIBIT_HEALTH_PORT=6104
export DERIBIT_META_REFRESH_SECS=60
export DERIBIT_JOURNAL_DIR=/var/lib/deribit-feed/journal   # recommended
# Optional, only when a real ClickHouse sink is explicitly in scope:
# export CLICKHOUSE_HOST=https://clickhouse.example.internal
# export CLICKHOUSE_DATABASE=deribit_btc
```

Before starting, verify that the selected account/network is authorized for this
external traffic. The script itself performs one public metadata POST and saves
its response as `metadata-probe.json`. It rejects common OMS/private-key
variables (`OMS_URL`, `DERIBIT_OMS_URL`, `PRIVATE_KEY`, and related names). Do not
bypass that guard. A populated ClickHouse password may be supplied through the
normal root-owned deployment environment, but is not needed for a feed-only run.

There is no order endpoint in this harness. Keep `hl-oms` stopped and separate
from the feed while validating.

## Running it

The default duration is four hours (`14400` seconds), which is long enough to
observe several metadata refresh intervals and ordinary upstream reconnects:

```sh
RELIABILITY_AUTHORIZED=YES \
  ./scripts/deribit-feed-reliability-smoke.sh
```

Use a shorter run for CI or a manual startup check. A short run should use a
refresh interval that fits inside the run:

```sh
RELIABILITY_AUTHORIZED=YES \
RELIABILITY_DURATION_SECS=120 \
DERIBIT_META_REFRESH_SECS=10 \
RELIABILITY_STATS_INTERVAL_SECS=10 \
./scripts/deribit-feed-reliability-smoke.sh
```

To run an already-built binary instead of Cargo (the arguments are intentionally
operator-controlled words):

```sh
RELIABILITY_AUTHORIZED=YES \
DERIBIT_FEED_BINARY=$PWD/target/release/deribit-feed \
DERIBIT_FEED_BIN_ARGS='' \
./scripts/deribit-feed-reliability-smoke.sh
```

Each run prints `RELIABILITY_LOG` and `RELIABILITY_STATS`. The default evidence
root is `${TMPDIR:-/tmp}/deribit-feed-reliability/<UTC-run-id>`. Preserve the log,
`stats.tsv`, `metadata-probe.json`, and the exact environment (excluding secrets)
with the acceptance record.

`RELIABILITY_REQUIRE_RECONNECT=1` makes a reconnect mandatory. Leave it at `0`
for a baseline run where no network interruption is induced; if a reconnect is
observed anyway, replay is still checked. `RELIABILITY_MAX_REJECTS` defaults to
zero and should remain zero for normal production smoke.

## Safe socket interruption and replay

A normal run is not required to disconnect by itself. To exercise real socket
interruption, first wait for the script's initial-batch readiness and then use an
isolated, narrowly scoped egress firewall rule on a staging host. Do not flush
existing firewall rules and do not block all traffic. Resolve the current
Deribit address and create a temporary table containing only TCP/443 traffic
to those addresses:

```sh
getent ahostsv4 www.deribit.com | awk '{print $1}' | sort -u
# Substitute the observed addresses; review the rule before applying it.
sudo nft add table inet deribit_feed_smoke
sudo nft 'add set inet deribit_feed_smoke hl_ip { type ipv4_addr; elements = { 1.2.3.4, 5.6.7.8 } }'
sudo nft 'add chain inet deribit_feed_smoke output { type filter hook output priority -50; policy accept; }'
sudo nft 'add rule inet deribit_feed_smoke output ip daddr @hl_ip tcp dport 443 counter drop'
# Keep the interruption brief (for example, 10 seconds), then remove it:
sleep 10
sudo nft delete table inet deribit_feed_smoke
```

Use a unique table name if several operators share the host, and arrange an
operator trap to delete it on interruption. Confirm that the table is gone before
leaving the host. This rule affects only the selected destination IPs and port;
it does not alter the feed's loopback TCP API. It can interrupt both feed slots,
which is useful for validating independent reconnects, but it must be run only on
a host where this temporary egress change is approved.

Run the harness with `RELIABILITY_REQUIRE_RECONNECT=1` for this exercise. Pass
requires log evidence of a close/disconnect or failed connect, a bounded retry
(backoff) message, and a subsequent Global and Market initial subscription batch.
The replay batch counts must cover the complete desired set; a socket reconnect
must not require manually re-adding subscriptions. Do not use `kill -9` as the
interruption test: it bypasses graceful draining and tests process supervision,
not WebSocket desired-set replay.

## Metadata refresh validation

Metadata discovery occurs before the TCP listener is advertised, so a non-empty
`discovered N active/known symbols` line proves the initial complete snapshot was
accepted. Refreshes run at `DERIBIT_META_REFRESH_SECS`; set that value to 10–30 seconds
for a short validation and run at least three intervals. Inspect the captured log
for the absence of `metadata refresh stale:`. A stale refresh is a failure even
when the previous registry remains usable. The `metadata-probe.json` file records
the public metadata response used for authorization/connectivity preflight.

For a stronger controlled test, place a read-only metadata proxy in front of
`DERIBIT_INFO_URL` on a staging network and return a valid snapshot with one known
market changed between refreshes. Verify the process remains live, does not
install a partial registry, and emits updated subscription traffic only for the
set difference. Then restore the valid response and confirm the desired set
converges. Never inject malformed metadata into a production endpoint.

## Isolated single-market rejection behavior

A rejected market subscription must not tear down healthy markets. Exercise this
only on testnet or a staging WebSocket proxy that changes exactly one
`subscriptionResponse` to `success:false` for one known market while passing all
other responses through. Do not send an order and do not alter the public
production endpoint. Expected evidence is:

1. one `subscriptionResponse rejected` line naming the isolated key and reason;
2. other markets continue producing events and the `stats.tsv` events column advances;
3. the feed retries that key with bounded attempts;
4. after recovery, the key is acknowledged, or the configured retry budget is
   explicitly exhausted and the run is marked failed for investigation; and
5. no duplicate-subscription, true unknown-symbol, journal-drop, or
   ClickHouse-failure indicator appears.

Set `RELIABILITY_MAX_REJECTS=1` only for this deliberate test and record the
proxy transcript. Normal production smoke must use the default zero.

## Subscription leak and duplicate checks

The HTTP poller never creates a client subscription, so its `stats.tsv` samples
normally report `subscriptions=0`. Repeated samples must retain stable
symbol/active-symbol values, advancing events, and zero `dropped_events` and
`decode_errors`. Treat `already subscribed`, duplicate subscription, or
equivalent rejection text as a failure.

For a reconnect run, compare the first `Global`/`Market` initial batch counts with
every subsequent batch in `feed.log`. Each replay must cover its original desired
set, and no replay should be accompanied by duplicate-subscription diagnostics.
A growing client `subscriptions` value in a separately instrumented client,
without a corresponding unsubscribe, is a leak and fails acceptance.

## Journal and ClickHouse indicators

When `DERIBIT_JOURNAL_DIR` is set, startup must report local journaling enabled and
the run must have no journal enqueue failure, queue overflow, or drop diagnostic.
On graceful shutdown, verify that the journal writer flushes before the process
exits. A non-zero journal drop is a failure; do not dismiss it as expected
backpressure.

When `CLICKHOUSE_HOST` is set, startup and replay must succeed. The writer sends
bounded grouped JSONEachRow requests by destination table. The final
`ClickHouse persistence stopped (written=... failed=... dropped=...)` line must
show zero failed and dropped rows for a clean deployment. The writer has a
bounded 10-second shutdown drain; if it expires, queued rows are explicitly
added to `dropped` and warned, never silently counted as written. `stats.tsv`
can prove observed writes and queue drops, but its `persistence_failed` field is
always a compatibility placeholder (`0`) because `/metrics` does not expose
sink failures; it MUST NOT be used to clear a ClickHouse failure alert.

The service must emit `process_exit` and exit cleanly before the systemd
`TimeoutStopSec=45s` deadline. A timeout, SIGKILL, missing final statistics, or
non-zero unexplained reconciliation gap fails acceptance. Use the raw/typed
`event_id` and checkpoint/dead-letter queries in [FEED_RUNTIME.md](FEED_RUNTIME.md)
for database-level reconciliation. Any event absent from its expected raw/typed
row and absent from durable checkpoint/dead-letter accounting fails persistence
acceptance.

### Retention and pressure evidence

The checked-in schema's effective event TTL expectations are `feed_events` 180
days; `mids`, `asset_contexts`, and `trades` 365 days; `book_snapshots` 90
days; and `subscription_events`/`feed_status` 180 days. `instruments`,
`journal_checkpoints`, and `journal_dead_letters` have no application TTL, and
the local UTC-day journal has no automatic deletion. A staging acceptance MUST
capture `SHOW CREATE TABLE` (or equivalent `system.tables` evidence) for every
table, the journal oldest-day/bytes, dead-letter count and oldest failure, and
the cleanup/replay-horizon decision. Existing tables are not retrofitted by
`CREATE TABLE IF NOT EXISTS`.

Alert evidence MUST use the signals the process actually emits: any non-zero
journal or ClickHouse drop/failure, or any new untriaged dead-letter row, is a
page-level persistence incident. If a sidecar exports queue depth, warn at
70% of capacity for 5 minutes and page at 85% for 2 minutes; the current
`/metrics` endpoint does not export queue depth, so a zero `/metrics` series
cannot clear a queue-pressure alert. Monitor journal and ClickHouse disks with
70% warning, 85% page, and immediate page for write errors or under 10% free.

If either sink is intentionally disabled, record that fact; disabled sinks are
not evidence of persistence durability.

## Pass/fail criteria

A baseline run passes only when all of the following hold:

- authorization and public metadata preflight succeed;
- the feed reaches non-empty discovery, complete desired subscriptions, TCP, and
  HTTP readiness;
- both initial subscription slots cover the reported complete desired set;
- successful `stats.tsv` samples show active symbols and advancing events;
- `dropped_events`, `decode_errors`, persistence drops, true unknown-symbol
  diagnostics, stale refreshes, duplicate indicators, and rejects are zero
  (unless an isolated rejection test explicitly sets a documented allowance);
  `deribit_feed_filtered_events_total` is recorded separately and does not fail
  the run;
- sink failures must be zero in captured stderr shutdown/replay evidence, not
  inferred from the `stats.tsv` `persistence_failed` placeholder;
- the process survives the requested duration, receives SIGINT, emits final
  journal/ClickHouse accounting and `process_exit`, and exits before
  `TimeoutStopSec=45s`;
- enabled journal/ClickHouse sinks show no failure, timeout drop, or unexplained
  reconciliation gap.

A reconnect run additionally requires close/disconnect and retry/backoff evidence,
then complete desired-set replay on every affected slot. A missing reconnect when
`RELIABILITY_REQUIRE_RECONNECT=1`, an incomplete replay, or a reconnect loop that
never converges fails. Any failed preflight, early process exit, non-zero failure
counter, stale metadata refresh, unaccounted persistence event, or unsafe
credential/order configuration is a fail requiring investigation.

## Phase 1 live acceptance: registry, readiness, and TCP events

This is the external proof boundary. It is not a local test and it is not a
production soak. Run only from an authorized host with outbound access to the
selected Deribit network. Do not export OMS variables, private keys, or
credentials. The feed has no trading credentials; if ClickHouse is enabled,
inject its password through the root-owned deployment environment or a systemd
credential, never the command line.

The checked-in expected inventory is a review band, not a promise that Deribit
will return a fixed count: roughly 12 USD futures, 8 USDC futures, and 3 BTC
spots (about 23 registry symbols). The harness defaults to a complete registry
band of 5–128 symbols (`RELIABILITY_REGISTRY_MIN/MAX`); operators MUST tighten
or widen that band in the run record when the current public inventory warrants
it. `metadata-counts.json` records observed accepted counts for
`btc-futures`, `usdc-futures`, and `btc-spots`; a count outside the recorded
band is a FAIL requiring review, not an automatic universe update.

Run a timestamped baseline:

```sh
export RELIABILITY_AUTHORIZED=YES
export DERIBIT_NETWORK=mainnet                 # or testnet
export DERIBIT_INFO_URL=https://www.deribit.com/api/v2
export DERIBIT_FEED_WS_URL=wss://www.deribit.com/ws/api/v2
export DERIBIT_FEED_HOST=127.0.0.1
export DERIBIT_FEED_PORT=6103
export DERIBIT_HEALTH_HOST=127.0.0.1
export DERIBIT_HEALTH_PORT=6104
export DERIBIT_JOURNAL_DIR=/var/lib/deribit-feed/journal   # optional
export RELIABILITY_DURATION_SECS=120
export DERIBIT_META_REFRESH_SECS=10
export RELIABILITY_STATS_INTERVAL_SECS=10
./scripts/deribit/deribit-feed-reliability-smoke.sh
```

The command prints one UTC evidence directory. Record its absolute path,
binary checksum/version, network, endpoint URLs (without credentials), UTC
start/end, and whether journal/ClickHouse sinks were enabled. PASS requires:

1. `metadata-counts.json` is valid and its observed accepted registry count is
   within the explicitly recorded band; `metadata_ready.symbols` in `feed.log`
   exactly matches that observed count.
2. Every recorded `/readyz` response in `readiness.jsonl` is `ready`, and every
   sample records `unknown_symbols_total=0`. A non-zero
   `filtered_events_total` is reported separately and is not a failure.
3. `tcp-events.jsonl` contains a successful length-prefixed MessagePack event
   for both `BTC-PERPETUAL` and `BTC_USDC-PERPETUAL`. Missing either market,
   a malformed response, or a protocol error is a FAIL.
4. The existing subscription/reconnect, malformed-payload, duplicate, drop, and
   shutdown checks pass. The final log includes SIGINT, sink accounting, and
   `process_exit` before `TimeoutStopSec=45s` when persistence is enabled.

If metadata preflight, upstream DNS/TLS, authorization, the feed binary, or
ClickHouse is unavailable, preserve the timestamped partial evidence and mark
the corresponding live proof BLOCKED. Do not convert local fixture results or a
successful systemd start into live upstream evidence.
