# kraken-rs implementation status

**Status date:** 2026-07-22  
**Branch:** `main`  
**Repo:** https://github.com/arathi-mercat/kraken-rs (private)

## Current scope

The v1 implementation is present across the Rust workspace: typed Futures
discovery and streaming, bounded Spain spot selection with Spot WS v2 live
orchestration, normalization and listeners, journal-first persistence fanout,
an optional ClickHouse transport, deterministic offline fault coverage, and
Prometheus/systemd deployment artifacts. `kraken-feed` remains the binary
target. This status records implemented repository code, observed validation,
and an accelerated production installation; legal/account eligibility and
private-trading claims remain out of scope.

Live upstream discovery, WebSocket sessions, and the TCP/health runtime are
explicitly guarded by `KRAKEN_FEED_LIVE=true`. Non-live execution remains the
safe configuration-reporting path.

| Slice | Status |
|-------|--------|
| Private GitHub repo + handoff plan | done |
| Workspace scaffold (`kraken-*` crates) | done (implemented) |
| Futures typed registry, REST discovery + WS session | done (implemented; live guarded) |
| Bounded ES spot selection + Spot WS v2 orchestration | done (implemented; live guarded) |
| Normalize + MessagePack TCP + health/readiness/metrics | done (implemented; live guarded) |
| Journal-first persistence fanout | done (implemented) |
| Optional ClickHouse HTTP transport (`kraken_eu`) | done (implemented; direct schema/DB, live feed-managed HTTP smoke, and accelerated production installation validated; long-term durability untested) |
| Automatic bounded journal replay + stable new event identity | done (implemented; historical reset-sequence collisions remain) |
| Legacy `feed_events` migration helper | done (non-destructive by default; operator-confirmed swap required) |
| Deterministic offline fault coverage | done (implemented; included in 41 workspace tests) |
| Prometheus / systemd / env / runtime artifacts | done (repository artifacts; production installation evidence recorded below) |
 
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

A separate local ClickHouse smoke validated the native interface at its
documented `CLICKHOUSE_PORT=9000` endpoint. The schema created `kraken_eu` and
`feed_events`, and a validation row round-tripped successfully. This validated
the ClickHouse installation and schema, not the feed's HTTP transport.

On 2026-07-22, a bounded ClickHouse-enabled live smoke run enabled the optional
feed-managed HTTP transport with `KRAKEN_CLICKHOUSE_ENABLED=true`,
`CLICKHOUSE_HTTP_PORT=8123`, and `CLICKHOUSE_DATABASE=kraken_eu`. It used
`KRAKEN_FUTURES_MAX_INSTRUMENTS=2`, `KRAKEN_SPOT_ENABLED=true`, and
`KRAKEN_SPOT_MAX_PAIRS=2`, with isolated validation-only ports `16503`
(feed TCP) and `16504` (health HTTP), and journal
`/tmp/kraken-clickhouse-live.journal`. Credentials and host values were kept
private and were supplied out of band.

- `/healthz` returned 200 and `/readyz` returned `ready=true`.
- After 12 seconds, `/metrics` reported `events=58` and `unknown=0`.
- The journal was `9,337` bytes at that observation and `29,400` bytes after
  the process stopped.
- While the process ran, feed-managed JSONEachRow rows arrived in
  `kraken_eu.feed_events`. The final table contained 180 rows total. The
  prior direct validation row was the sequence boundary `900000001`; the 179
  feed rows all had sequence `<900000001`. Across the combined table, sequence
  min was `0` and max was `900000001`. The feed rows covered 2 symbols and
  included `book` and `book_update` events.

Runtime ClickHouse remains disabled by default in the repository configuration.
The bounded smoke above validated feed-managed HTTP delivery and sequence
continuity; the accelerated production installation below validated the
deployed path, but not long-term durability.

### Accelerated production installation evidence

On 2026-07-22, an accelerated production installation built successfully with
`cargo build --release --workspace`. The release binary was installed at
`/opt/kraken-rs/bin/kraken-feed`; the systemd unit was installed and enabled
at `/etc/systemd/system/kraken-feed.service`; and
`systemd-analyze verify deploy/kraken-feed.service` passed. The first start
exposed and resolved a journal-file-path issue: the configuration pointed at
`/var/lib/kraken-feed/journal` as a directory, while the code expects a file.
It was corrected to `/var/lib/kraken-feed/journal/events.journal`, after which
the service became active.

The production environment was generated from a private `~/.env` without
exposing credentials here. It enabled ClickHouse HTTP on port `8123` with
database `kraken_eu`, Futures max `20`, and Spot enabled with max `50`. The
deployed loopback endpoints were feed TCP `127.0.0.1:6203` and health HTTP
`127.0.0.1:6204`.

- After restart, systemd was active; `/healthz` returned 200 and `/readyz`
  returned `ready=true`.
- `/metrics` reported `events=800` and `unknown=0`; TCP ports `6203` and
  `6204` were listening.
- The journal measured `1,162,372` bytes. ClickHouse
  `kraken_eu.feed_events` contained `7,608` rows with maximum sequence
  `900000001`.
- During the short production soak before restart, events rose from `2,370`
  to `4,918` while `unknown=0`; the service recovered after restart.

This was an accelerated production installation and short soak, not a
long-term production soak or durability qualification. Longer operational
soak, failure-recovery, and durability evidence remain outstanding. No
legal/account eligibility or private-trading claim is made.

The observations in the next section are bounded validation notes, not Phase 1
venue-acceptance evidence. The 24–72 hour systemd procedure and its required
timestamped evidence are in [`NEXT_STEPS.md`](NEXT_STEPS.md); until that
procedure is completed, long-term live readiness, recovery, and durability
remain unproven.

### Failure-recovery and continuity drills

On 2026-07-22, recovery drills exercised:

- Futures and Spot reconnect behavior through deterministic reconnect tests.
- Malformed TCP frames and abrupt TCP client disconnects; the production
  service stayed active and ready.
- Feed restart with the existing journal; journal bytes increased from
  `48,478,976` to `49,146,843`.
- ClickHouse restart; the feed remained active and ready.
- ClickHouse HTTP outage; the feed remained active and ready, journal bytes
  increased from `58,009,485` to `58,642,629`, and explicit
  `ClickHouse batch failed after journal commit` errors were logged.
- A restricted journal path in an isolated process; journal I/O failure was
  returned without affecting the production service.

`scripts/reconcile-persistence.py` compares journal count, sequence bounds,
event counts, and symbol counts with `kraken_eu.feed_events`; the
ClickHouse counts and groupings use `SELECT ... FINAL` so ReplacingMergeTree
deduplication is reflected before background merges. Its output also reports
raw duplicate sequence values as a migration diagnostic. The current
production reconciliation can still report a mismatch after outages because
outage-period journal batches may be unmatched until startup replay completes.
Historical sequence resets and duplicate sequence values remain identity
collisions; replay does not repair or invent identities for those old rows.
ClickHouse also contains an older validation row, so the evidence above is
not a clean one-to-one journal/table comparison.

## Recommended v1 universe (revised)

- **Futures first**, via `GET …/derivatives/api/v3/instruments`, filter by `type`:
  - `flexible_futures` (PF_/FF_) — ~279
  - `futures_inverse` (PI_/FI_) — ~14
  - Snapshot total ~293 tradeable; no public Spain country filter on this list
- **Spot as fill**, `AssetPairs?country_code=ES` + hard `KRAKEN_SPOT_MAX_PAIRS` (majors / EUR+USD). Do **not** default-subscribe ~1259 online pairs.
- Public futures MD ≠ proven ES-retail eligibility; spot ES filter remains the only solid public geo signal.

- Feed TCP MessagePack: `127.0.0.1:6203`
- Health HTTP: `127.0.0.1:6204` (`/healthz`, `/readyz`, `/metrics`)

## Optional ClickHouse HTTP enablement

ClickHouse is an explicit opt-in and the safe default is
`KRAKEN_CLICKHOUSE_ENABLED=false`. When a reviewed deployment enables it, set
`KRAKEN_CLICKHOUSE_ENABLED=true`, provide `CLICKHOUSE_HOST`, and use
`CLICKHOUSE_HTTP_PORT` (default 8123 when enabled). This is the HTTP port;
`CLICKHOUSE_PORT=9000` is the separate native protocol and must not be used by
the feed-managed transport.

Use the isolated `CLICKHOUSE_DATABASE=kraken_eu`. `CLICKHOUSE_USER` and
`CLICKHOUSE_PASSWORD` are required with enablement and must be supplied out of
band through a root-owned secret environment or systemd credential. No
credentials belong in `deploy/kraken-feed.env.example` or this repository.

The worker is journal-first: it durably appends each batch before sending the
same records as an HTTP Basic Auth JSONEachRow request. Failed requests are
retried twice by default, with bounded timeout and response/error bodies. On
orderly shutdown, ingestion stops before `FanoutSink::shutdown` drains queued
records and flushes the journal and enabled ClickHouse sink; shutdown errors
must be treated as delivery failures. At startup with ClickHouse enabled, the
worker replays the existing journal in bounded batches before live ingestion.
Replay is at-least-once and failed batches remain durable for a later startup.
New sequence allocation continues above the journal maximum, making new
`journal-seq-<sequence>` event identities stable across restarts. Historical
reset/duplicate sequences can still collide and are not repaired by replay.
The live feed-managed HTTP smoke and accelerated production installation are
validated, while long-term durability remains untested.

For an existing legacy `MergeTree` `feed_events` table, inspect the
non-destructive migration plan first:

```sh
python3 scripts/migrate-feed-events.py --database kraken_eu
```

The default is a dry-run. Review row counts and historical collision warnings,
then run `--apply --swap` during a maintenance window:

```sh
python3 scripts/migrate-feed-events.py \
  --database kraken_eu --apply --swap
```

The helper preserves source rows, verifies the replacement copy, and retains
the old table under a timestamped backup name only when `--swap` is explicit.
It never drops the existing table automatically. Reconcile before retiring
the backup; migration does not repair historical reset sequences.

### Instrument metadata persistence

Instrument metadata is durably stored only for a ClickHouse-enabled live
startup: the initial runtime-filtered registry snapshot is projected into one
row per symbol in `kraken_eu.instruments`. The table is a
`ReplacingMergeTree(observed_at_ms)` keyed by `(symbol_id, symbol)` and stores
`market_kind`, `symbol`, `instrument_type`, `category`, `base`, `quote`,
`wsname`, `tradeable`, `is_expired`, `online`, `observed_at_ms`, and
`metadata_json`.

This is conditional storage: with `KRAKEN_CLICKHOUSE_ENABLED=false` (the
default), no `kraken_eu.instruments` insert is attempted. With ClickHouse
enabled, the snapshot insert completes before WebSocket ingestion begins; a
metadata persistence error fails startup closed rather than allowing the feed
to run while claiming the registry was durably stored. `feed_events` remains
event storage and is not the instrument metadata table.

The implemented behavior is one startup registry snapshot, not a periodic
metadata refresh or a historical registry-diff stream. Future refresh/diff
history is not currently persisted. The accelerated production installation
and short soak validate the deployed path, but long-term ClickHouse durability
and failure-recovery qualification remain outstanding.

## Implementation order

1. `feat/scaffold` — landed
2. `feat/types-registry` — landed
3. `feat/ws-futures` — landed
4. `feat/normalize-tcp` — landed
5. `feat/ws-spot-fill` — landed (Spot WS v2 orchestration)
6. `feat/persist` — landed (journal-first fanout and optional ClickHouse transport)
7. `feat/deploy-docs` — landed (Prometheus/systemd artifacts)

Observed implementation gates: `cargo test --workspace` — 41 passed;
`cargo check --workspace` — OK.

## Non-goals

- Private trading, API keys, account endpoints, OMS, or order entry
- Authenticated WebSocket channels (`executions`, balances, etc.)
- Depending on `hip-3` or `deribit-btc` at build/link time
- Editing `/root/projects/hip-3` or `/root/projects/deribit-btc` (read-only references only)
- Sharing ports or ClickHouse DB names with sibling feeds
- Interfering with running `deribit-feed` / hip-3 systemd units
- Blind full-universe spot subscription (about 1.2k pairs)

## References

Full handoff: [`../KRAKEN_EU_FEED_PLAN.md`](../KRAKEN_EU_FEED_PLAN.md)
