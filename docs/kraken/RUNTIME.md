# Kraken EU feed runtime

This guide describes the implemented runtime contract for the public, data-only
Kraken feed. It does not add private API access, trading, or account
integration. The binary includes typed Futures discovery and WebSocket
ingestion, bounded ES spot selection with Spot WS v2 orchestration,
normalization, TCP output, health/readiness endpoints, metrics, journal-first
persistence fanout, an optional ClickHouse transport, and the fail-closed
live-mode guard described below. This guide distinguishes implemented code from
observed live behavior, deterministic offline fault tests, and accelerated
production installation validation. The accelerated installation is not a
long-term soak.

## Live validation evidence

On 2026-07-22, a bounded live validation run exercised Futures ingestion,
bounded ES spot selection, and Spot WS v2 orchestration with isolated
validation-only ports `16303` (feed TCP) and `16304` (health HTTP). It used
`KRAKEN_FUTURES_MAX_INSTRUMENTS=2`, `KRAKEN_SPOT_ENABLED=true`, and
`KRAKEN_SPOT_MAX_PAIRS=2`; it wrote to the validation-only journal
`/tmp/kraken-feed-validation.journal`. These ports, settings, and journal path
are validation-only and are not production defaults.

- `/healthz` returned 200 and `/readyz` returned `ready=true`.
- After 8 seconds, `/metrics` reported `events=94` and `unknown=0`.
- The journal grew to `22,095` bytes and contained a framed MessagePack
  payload.

The approximately three-minute futures+spot soak used a live process on
isolated ports `16403` (feed TCP) and `16404` (health HTTP), with Futures max
10, spot enabled/max 5, journal
`/tmp/kraken-feed-long-soak.journal`, queue 4096, and batch 64. Twelve samples
every 15 seconds (~3 minutes) showed `ready=true` every sample, `unknown=0`
every sample, events `204→4716`, TCP frames `113–171` bytes, and journal
growth `39,112→808,869` bytes. After stopping and restarting with the same
journal, after 20 seconds `ready=true`, events were `824`, `unknown=0`, and
the journal was `974,096` bytes. Both processes were stopped. This exercised
feed futures+spot runtime continuity, not ClickHouse transport.

An explicit bounded ClickHouse HTTP smoke on 2026-07-22 then exercised the
feed-managed sink with `KRAKEN_CLICKHOUSE_ENABLED=true`,
`CLICKHOUSE_HTTP_PORT=8123`, and `CLICKHOUSE_DATABASE=kraken_eu`. It used
isolated validation-only ports `16503` (feed TCP) and `16504` (health HTTP),
Futures max 2, spot enabled/max 2, and the validation-only journal
`/tmp/kraken-clickhouse-live.journal`; credentials were supplied out of band
and are not recorded here.

- `/healthz` returned 200, `/readyz` returned `ready=true`, and after 12
  seconds `/metrics` reported `events=58` and `unknown=0`.
- The journal was 9,337 bytes while the process was running. Its journal-first
  feed rows were accepted by the HTTP JSONEachRow sink in
  `kraken_eu.feed_events`.
After a clean shutdown, the journal was 29,400 bytes and the table contained
180 rows total: the prior direct validation row with sequence `900000001`
plus 179 feed rows with sequences below `900000001` (minimum feed sequence
`0`; the overall maximum was `900000001`). A query returned two symbols and
both `book` and `book_update` events.

A separate local ClickHouse smoke validated the native interface at its
documented `CLICKHOUSE_PORT=9000` endpoint. The schema created `kraken_eu` and
`feed_events`, and a validation row round-tripped successfully. This validated
the ClickHouse installation and schema, not the feed's HTTP transport. The
feed-managed transport remains disabled by default.

The live observations above are validation evidence. On 2026-07-22, an
accelerated production installation built with `cargo build --release
--workspace`, installed `/opt/kraken-rs/bin/kraken-feed`, installed and enabled
the `kraken-feed.service` unit, and passed
`systemd-analyze verify deploy/kraken-feed.service`. The production
environment was generated from `~/.env` without exposing or recording
credentials; it used
ClickHouse HTTP on `8123` with database `kraken_eu`, Futures max `20`, Spot
enabled/max `50`, and loopback ports `6203`/`6204`.

- systemd reported the service active; `/healthz` returned 200 and `/readyz`
  returned `ready=true`.
- `/metrics` reported `events=800` and `unknown=0`; both loopback TCP ports
  were listening, and the journal was `1,162,372` bytes.
- ClickHouse contained `7,608` rows in `kraken_eu.feed_events`, with maximum
  sequence `900000001`. A short pre-restart soak reached events
  `2370→4918` with `unknown=0`; the feed recovered after restart.

This is accelerated production-installation validation, not a long-term
production soak. The ClickHouse HTTP smoke and installation evidence do not
replace that remaining soak.

Phase 1 acceptance is still outstanding. The required systemd soak, timestamped
sampling, recovery drills, and restoration evidence are specified in
[`NEXT_STEPS.md`](NEXT_STEPS.md). No command in this guide or the bounded
observations above is a substitute for that procedure, and no long-term live
proof is claimed here.

## Build and run

Build the workspace and run the feed binary locally:

```sh
cargo build --workspace
KRAKEN_FEED_LIVE=false cargo run -p kraken-feed
```

The default ports are the loopback-only target endpoints:

| Listener | Address |
|---|---|
| MessagePack feed TCP | `127.0.0.1:6203` |
| Health, readiness, metrics HTTP | `127.0.0.1:6204` |

`KRAKEN_FEED_LIVE=false` is the safe default. Set it to `true` only in an
explicitly reviewed deployment. The complete example is
[`../deploy/kraken-feed.env.example`](../deploy/kraken-feed.env.example).

## Universe and readiness contract

The primary universe is public Kraken Futures instruments from
`/derivatives/api/v3/instruments`. Discovery is **futures first** and accepts
only `type` values `flexible_futures` and `futures_inverse` by default, with
`tradeable=true` and `isExpired=false`. This is a public market-data universe,
not proof that every contract is eligible for an individual Spain/EU account;
there is no reliable public country filter on the futures endpoint.

Spot is a secondary, budgeted fill and is orchestrated through the implemented
Spot WS v2 session. After futures discovery is healthy, use
`AssetPairs?country_code=ES`, retain `status=online`, prefer liquid EUR/USD
majors, and enforce `KRAKEN_SPOT_MAX_PAIRS` (the example uses `50`). Never
subscribe to the complete online ES list by default. Do not assume USDT pairs
exist merely because another venue offers them.

Readiness is fail-closed: `/readyz` must remain non-ready until the futures
registry has been loaded and the desired Futures/Spot subscription set has
been applied. A running process, a successful TCP bind, or a liveness response
is not enough. Discovery, subscription, and upstream errors must not be hidden
by reporting ready.

### WebSocket disconnect recovery

Futures and Spot WebSocket sessions treat an upstream I/O or protocol error
after connection as a disconnect. A transient reset therefore stays inside the
session: it applies the configured bounded reconnect backoff, reconnects, and
resubscribes the desired channels instead of terminating the feed task.

Readiness may transition to non-ready while a session is disconnected or its
subscriptions are being restored. It returns to ready only after the required
discovery and Futures/Spot subscription state has been re-established. A
single upstream reset is not a reason for systemd to restart the service.
If systemd does restart `kraken-feed`, treat that as evidence to investigate
exhausted configured reconnect attempts or another fatal startup/runtime error,
not as the expected handling of a transient WebSocket reset.


## Observability

The implemented health listener exposes:

- `/healthz` for process liveness;
- `/readyz` for the fail-closed discovery/subscription gate; and
- `/metrics` for subscription counts by futures `type`, admitted spot count,
  discovery rejects, upstream throttles/reconnects, and unknown-symbol events.

Alert on loss of readiness, repeated reconnect/throttle activity, unexpected
unknown symbols, and a spot count above its configured hard cap. Keep logs in
`journalctl -u kraken-feed`; include the selected futures types, discovery
counts, spot budget, and readiness transitions without logging credentials.

The append-only local journal file is
`/var/lib/kraken-feed/journal/events.journal`. The service unit's
`StateDirectory=kraken-feed` creates the base state path before startup; create
the nested `journal` directory for the service account. `KRAKEN_JOURNAL_PATH`
must name the journal file, not the parent directory.
Persistence is journal-first: each normalized event is written as a framed
record before the optional ClickHouse fanout. The ClickHouse sink targets the
separate `kraken_eu` database and must not share a database with the hip-3 or
deribit-btc feeds.

### Optional ClickHouse HTTP sink

The sink is safe and disabled by default:

1. Keep `KRAKEN_CLICKHOUSE_ENABLED=false` unless the deployment has been
   explicitly reviewed.
2. To opt in, set `KRAKEN_CLICKHOUSE_ENABLED=true`, provide `CLICKHOUSE_HOST`,
   and use `CLICKHOUSE_HTTP_PORT` for the HTTP interface (8123 by default when
   enabled). Do not use the native `CLICKHOUSE_PORT=9000` here.
3. Keep `CLICKHOUSE_DATABASE=kraken_eu`. The feed posts JSONEachRow batches to
   the `ClickHouseConfig::insert_url()` endpoint with HTTP Basic Auth.
4. `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` are required when enabled.
   Provision them out of band through a root-owned secret environment or
   systemd credential; never commit or copy real credentials into the example
   environment file.

The persistence worker writes the journal before attempting the HTTP fanout.
Failed HTTP batches are retried (two retries by default); bounded request
timeouts and response/error bodies make failures actionable without allowing
unbounded memory use. If retries are exhausted, the journal remains the
durable source, the failure is logged, and ingestion continues.

The persistence queue is bounded. Futures and Spot callbacks await queue
capacity instead of using a lossy nonblocking submission path; overload slows
upstream processing rather than restarting the feed or silently dropping
events. Monitor queue saturation through service latency and journal growth.

On startup with ClickHouse enabled, the worker replays the existing journal in
bounded batches before live ingestion. Replay is at-least-once: a failed batch
is logged with its journal offset and remains durable for a later startup, while
live journal-first ingestion continues. The worker allocates new sequence
values above the journal's maximum sequence, so new `event_id` values remain
stable across feed restarts. Journals written before this monotonic allocation
was introduced can still contain reset sequences; their derived
`journal-seq-<sequence>` identities collide and are not repaired by replay.

During an orderly shutdown, ingestion is stopped first and the persistence
worker is shut down last. `FanoutSink::shutdown` drains pending records,
flushes the journal, and waits for enabled ClickHouse batches before returning.
Journal I/O failures remain fatal; ClickHouse transport failures are logged
after the journal commit and do not terminate the feed.

Run the operational reconciliation tool with credentials supplied out of band:

```sh
set -a; . /etc/kraken-feed/kraken-feed.env; set +a
python3 scripts/reconcile-persistence.py \
  /var/lib/kraken-feed/journal/events.journal
```

Its `feed_events` count and event/symbol groupings use `SELECT ... FINAL`, so
they report ReplacingMergeTree deduplication even before background merges.
The output also reports raw sequence collisions as a migration diagnostic.
Historical reset/duplicate sequences remain collisions; `FINAL` cannot infer
which distinct historical records should share an identity. A mismatch can
therefore reflect outage-period batches that have not yet been replayed,
historical sequence collisions, or rows from an older validation/install.

Existing installations whose `kraken_eu.feed_events` table is a legacy
`MergeTree` must be migrated before relying on event-id deduplication. With
credentials supplied by the environment file above, inspect the plan first:

```sh
python3 scripts/migrate-feed-events.py --database kraken_eu
```

The default is a dry-run. Review its row-count and historical collision
warnings, then run `--apply --swap` during a maintenance window:

```sh
python3 scripts/migrate-feed-events.py \
  --database kraken_eu --apply --swap
```

The helper creates a replacement `ReplacingMergeTree` table, preserves the
existing rows, verifies the copy, and renames the old table to a retained
timestamped backup only when `--swap` is explicitly supplied. It never drops
the existing table automatically. Keep that backup until reconciliation is
complete; migration does not repair historical reset sequences.

### Instrument metadata snapshot

Instrument metadata is durably stored only for a ClickHouse-enabled live
startup: the initial runtime-filtered registry is projected as one row per
symbol into `kraken_eu.instruments`. The table uses
`ReplacingMergeTree(observed_at_ms)`, is keyed by `(symbol_id, symbol)`, and
contains `market_kind`, `symbol`, `instrument_type`, `category`, `base`,
`quote`, `wsname`, `tradeable`, `is_expired`, `online`, `observed_at_ms`, and
`metadata_json`.

The startup write is fail-closed: if metadata persistence fails, startup
returns an error instead of proceeding without a durably stored registry
snapshot. If `KRAKEN_CLICKHOUSE_ENABLED=false`, no instruments insert occurs;
the registry is not represented as a ClickHouse metadata snapshot. The
`feed_events` table remains event storage and is separate from
`kraken_eu.instruments`.

This implementation writes one initial registry snapshot per live startup. It
does not yet provide periodic metadata refreshes or historical registry
snapshot/diff storage; those are distinct future capabilities. The accelerated
production installation and short soak validate the deployed path, not
long-term ClickHouse durability or failure-recovery behavior.

The repository also contains the implemented monitoring and service artifacts:
[`../deploy/prometheus-kraken-feed.yml`](../deploy/prometheus-kraken-feed.yml),
[`../deploy/kraken-feed-alerts.yml`](../deploy/kraken-feed-alerts.yml), and the
systemd unit described below. These are deployment artifacts; the accelerated
installation validation above covers the installed unit and binary separately.

The unit in [`../deploy/kraken-feed.service`](../deploy/kraken-feed.service)
expects a root-owned environment file and an installed binary. Review the
environment file before enabling it and keep
`KRAKEN_JOURNAL_PATH=/var/lib/kraken-feed/journal/events.journal`: the unit
expects a journal **file**, while `StateDirectory=kraken-feed` creates only the
base state path. Create the nested parent directory before starting the unit.

```sh
install -Dm0640 deploy/kraken-feed.env.example \
  /etc/kraken-feed/kraken-feed.env
# Review the file, create the kraken-feed:kraken-feed service account, and
# install target/release/kraken-feed as /opt/kraken-rs/bin/kraken-feed.
install -d -o kraken-feed -g kraken-feed -m 0750 \
  /var/lib/kraken-feed/journal
# Keep KRAKEN_FEED_LIVE=false and KRAKEN_CLICKHOUSE_ENABLED=false unless
# each live mode or ClickHouse change has been explicitly reviewed.
systemctl daemon-reload
systemctl enable --now kraken-feed.service
journalctl -u kraken-feed.service -f
```

Keep the service and ClickHouse paths unique to `kraken-feed`/`kraken_eu`.
The unit binds loopback ports and grants write access only to its journal state.
The example deliberately contains no passwords, tokens, API keys, or other
credentials; inject any separately managed sink credential out of band if
ClickHouse is explicitly enabled and reviewed. Feed-managed ClickHouse uses
`CLICKHOUSE_HTTP_PORT` (8123 by default), not the native `CLICKHOUSE_PORT=9000`.

## Non-goals

- private trading, API keys, account endpoints, OMS, or order entry;
- authenticated WebSocket channels such as executions or balances;
- claiming public futures metadata proves Spain/EU retail eligibility;
- full-universe spot subscription or an unbounded spot fallback;
- build/link dependencies on, edits to, or shared ports/DB names with
  `/root/projects/hip-3` or `/root/projects/deribit-btc`.
