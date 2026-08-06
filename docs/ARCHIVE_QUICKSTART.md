# Feed archive: summary and how to use it

This is the practical runbook for the journal-to-Parquet archive, persistent
metrics, verified S3-compatible copies, and safe local retention. For the full
failure and durability contracts, see [`ARCHIVE.md`](ARCHIVE.md).

## What exists now

```mermaid
flowchart LR
    W[Venue WebSocket feeds] --> J[Authoritative local journals]
    J --> C[ClickHouse hot storage]
    J --> A[feed-archive]
    A --> P[Immutable local Parquet]
    A --> I[Durable inventory and cursors]
    P --> S[feed-archive-lifecycle sync-s3]
    I --> S
    S --> O[S3-compatible object storage]
    I --> M[Capacity and archive metrics]
    O --> R[Verified grace-period retention]
    R --> D[Delete verified local Parquet only]
```

There are two one-shot binaries:

| Binary | Purpose |
|---|---|
| `feed-archive` | Replays complete journal records into immutable, partitioned local Parquet parts and advances an independent cursor. |
| `feed-archive-lifecycle` | Derives S3 target IDs, copies and verifies parts in S3, writes capacity metrics, and safely removes eligible local Parquet parts. |

Neither command is a daemon. Schedule them with systemd timers or cron and use
an exclusive lock. Journals remain authoritative and are **never** deleted by
the lifecycle command.

## Safety model in one minute

1. The venue feed writes an accepted event to its journal.
2. `feed-archive` publishes every Parquet part durably.
3. It records physical SHA-256, bytes, rows, partition, source, and cursor range
   in `.feed-parquet-inventory.jsonl`.
4. It records interval completion and only then advances the archive cursor.
5. `sync-s3` validates the local file, performs a conditional create, and
   verifies the complete remote bytes and SHA-256.
6. A remote conflict is sticky and is never overwritten automatically.
7. `retain` waits for the grace period, checks the cursor and remote target,
   revalidates the local file, quarantines it, synchronizes directories, and
   then deletes only that verified Parquet part.

Do not manually edit the inventory, cursor files, intent manifests, or Parquet
parts. Do not run two writers for the same venue/source.

## Build and install

From the repository root:

```sh
cargo build --release -p feed-parquet --bins
sudo install -d -m 0755 /opt/feed-rs/bin
sudo install -m 0755 target/release/feed-archive /opt/feed-rs/bin/feed-archive
sudo install -m 0755 target/release/feed-archive-lifecycle /opt/feed-rs/bin/feed-archive-lifecycle
```

Recommended directories:

```sh
sudo install -d -o feed-archive -g feed-archive -m 0750 \
  /var/lib/feed-archive/archive \
  /var/lib/feed-archive/cursors \
  /var/lib/feed-archive/locks
```

The feed service accounts need journal read access. The `feed-archive` account
needs write access to the archive, cursor, inventory, metrics, lock, and
quarantine locations.

## 1. Archive journals to local Parquet

Use a distinct run-metrics file for each venue.

### HIP-3

```sh
feed-archive hip3 \
  --journal /var/lib/hip3-feed/journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-hip3-run.prom
```

### Deribit

```sh
feed-archive deribit \
  --journal /var/lib/deribit-feed/journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-deribit-run.prom
```

### Kraken

```sh
feed-archive kraken \
  --journal /var/lib/kraken-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-kraken-run.prom
```

### OKX

```sh
feed-archive okx \
  --journal /var/lib/okx-feed/journal/events.jsonl \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-okx-run.prom
```

### Binance

```sh
feed-archive binance \
  --journal /var/lib/binance-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-binance-run.prom
```

### Bybit

```sh
feed-archive bybit \
  --journal /var/lib/bybit-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-bybit-run.prom
```

### Lighter

```sh
feed-archive lighter \
  --journal /var/lib/lighter-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-lighter-run.prom
```

A successful caught-up run printing `committed 0 rows` is normal. Rerunning the
same command is idempotent. HIP-3 and Deribit can process one stream with
`--stream NAME`; normally omit it to process all streams.

Archive layout:

```text
/var/lib/feed-archive/archive/
  venue=okx/
    dataset=trades/
      date=2026-08-05/
        hour=14/
          part-....parquet
  .feed-parquet-intents/
  .feed-parquet-inventory.jsonl
```

Partition time is UTC `received_at_ms`. Parts use Zstandard compression and are
immutable.

## 2. Configure S3-compatible storage

The endpoint must be HTTPS. Hetzner-style and other S3-compatible endpoints can
use an explicit region and path-style setting.

Credentials come from the standard AWS provider chain, for example environment,
shared credentials/config profiles, web identity, ECS/EC2 roles,
`credential_process`, or IAM Identity Center/SSO. Never pass credentials as CLI
arguments and never place them in the archive inventory.

Common environment-based setup uses these standard names without changing the
CLI:

```text
AWS_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN          # only when required
AWS_PROFILE                # alternative to explicit access keys
AWS_SHARED_CREDENTIALS_FILE
AWS_CONFIG_FILE
```

First derive the nonsecret destination identity. It changes if the endpoint,
region, bucket, prefix, or path-style setting changes:

```sh
feed-archive-lifecycle target-id \
  --endpoint https://fsn1.your-objectstorage.com \
  --region fsn1 \
  --bucket market-data-feed-archive \
  --prefix parquet \
  --path-style true
```

Save the printed `target_id=<sha256>` value as `ARCHIVE_TARGET_ID`.

### First upload canary

Limit the first run to one object:

```sh
feed-archive-lifecycle sync-s3 \
  --archive /var/lib/feed-archive/archive \
  --endpoint https://fsn1.your-objectstorage.com \
  --region fsn1 \
  --bucket market-data-feed-archive \
  --prefix parquet \
  --path-style true \
  --expected-target-id "$ARCHIVE_TARGET_ID" \
  --max-object-bytes 536870912 \
  --max-objects 1 \
  --max-bytes 536870912
```

Inspect the object and inventory state before increasing the limits. Uploads are
single PUTs, bounded to at most 5 GiB, and use conditional create semantics.
Existing mismatching objects are conflicts: they are not overwritten. A timeout
or ambiguous response keeps the local part and records neither verification nor
content conflict, allowing a later retry.

Normal bounded example:

```sh
feed-archive-lifecycle sync-s3 \
  --archive /var/lib/feed-archive/archive \
  --endpoint "$S3_ENDPOINT" \
  --region "$S3_REGION" \
  --bucket "$S3_BUCKET" \
  --prefix "$S3_PREFIX" \
  --path-style "$S3_PATH_STYLE" \
  --expected-target-id "$ARCHIVE_TARGET_ID" \
  --max-object-bytes 536870912 \
  --max-objects 1000 \
  --max-bytes 107374182400
```

If any destination setting changes, regenerate `ARCHIVE_TARGET_ID` before the
next synchronization. The expected-ID guard prevents retention from following a
sync to an accidentally changed destination.

## 3. Publish archive-capacity metrics

Capacity metrics belong in one shared file. Run metrics remain in the seven
per-venue files shown above.

```sh
feed-archive-lifecycle metrics \
  --archive /var/lib/feed-archive/archive \
  --output /var/lib/feed-archive/feed-parquet-capacity.prom \
  --target-id "$ARCHIVE_TARGET_ID" \
  --history-days 31 \
  --reserve-ratio 0.20
```

Important metrics include:

- daily local bytes, rows, and parts by venue/dataset/date;
- current local bytes and parts;
- pending and remotely verified bytes/parts;
- deleted bytes/parts;
- filesystem total, free, and usable bytes;
- trailing average growth and estimated days remaining;
- inventory conflicts and last publication/verification times;
- per-venue archive rows, new bytes, success time, and cursor lag.

Node exporter example:

```text
--collector.textfile.directory=/var/lib/feed-archive
```

A ready-to-install systemd drop-in is
[`../deploy/feed-archive/node-exporter-textfile.conf`](../deploy/feed-archive/node-exporter-textfile.conf).

## 4. Configure local retention

Retention removes only local Parquet parts already verified for the exact target.
It does not delete S3 objects or journals.

Start with a dry run:

```sh
feed-archive-lifecycle retain \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --target-id "$ARCHIVE_TARGET_ID" \
  --grace-days 14 \
  --start-free-bytes 214748364800 \
  --target-free-bytes 322122547200 \
  --max-delete-bytes 107374182400 \
  --max-delete-files 1000 \
  --dry-run
```

This example starts retention below 200 GiB free, aims for 300 GiB free, and
removes at most 100 GiB or 1,000 files per run. The target must be greater than
the start threshold and must be achievable on the filesystem. Adjust both from
the actual filesystem size and measured daily growth.

After reviewing several dry runs and confirming S3 restore/query access, remove
`--dry-run`:

```sh
feed-archive-lifecycle retain \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --target-id "$ARCHIVE_TARGET_ID" \
  --grace-days 14 \
  --start-free-bytes 214748364800 \
  --target-free-bytes 322122547200 \
  --max-delete-bytes 107374182400 \
  --max-delete-files 1000
```

Keep one dedicated service account and make every retention process use this
command. It holds `.feed-parquet-retention.lock` for the entire operation and
uses an owner-only quarantine directory for crash-safe deletion.

## Capacity planning for roughly 1 TB

Reserve 20% instead of planning to fill the disk completely:

```text
usable archive bytes = filesystem total bytes × (1 - reserve ratio)
retention days ≈ usable archive bytes / average compressed bytes per day
```

For a 1 TB filesystem, plan around 800 GB usable. Measure at least seven days of
actual Parquet growth before choosing retention. Examples:

| Compressed growth | Approximate retention at 800 GB |
|---:|---:|
| 5 GB/day | 160 days |
| 10 GB/day | 80 days |
| 20 GB/day | 40 days |
| 40 GB/day | 20 days |

Use the supplied alerts at 70%, 80%, and 90% disk usage. Never weaken remote
verification or the grace period because disk pressure is high.

## 5. Install the maintenance timer

Production examples are in [`../deploy/feed-archive/`](../deploy/feed-archive/):

```sh
sudo install -d -m 0750 /etc/feed-archive
sudo install -m 0640 \
  deploy/feed-archive/feed-archive-lifecycle.env.example \
  /etc/feed-archive/feed-archive-lifecycle.env
sudo chown root:feed-archive /etc/feed-archive/feed-archive-lifecycle.env
sudo install -m 0644 \
  deploy/feed-archive/feed-archive-maintenance.service \
  /etc/systemd/system/feed-archive-maintenance.service
sudo install -m 0644 \
  deploy/feed-archive/feed-archive-maintenance.timer \
  /etc/systemd/system/feed-archive-maintenance.timer
sudo install -m 0644 \
  deploy/feed-archive/feed-archive-venues.service \
  /etc/systemd/system/feed-archive-venues.service
sudo install -m 0644 \
  deploy/feed-archive/feed-archive-venues.timer \
  /etc/systemd/system/feed-archive-venues.timer
sudo install -m 0644 \
  deploy/feed-archive/feed-archive-journal-reclaim.service \
  /etc/systemd/system/feed-archive-journal-reclaim.service
sudo install -m 0644 \
  deploy/feed-archive/feed-archive-journal-reclaim.timer \
  /etc/systemd/system/feed-archive-journal-reclaim.timer
```

Edit the environment file, load its nonsecret destination settings, generate
and save its exact target ID, then validate and start:

```sh
set -a
. /etc/feed-archive/feed-archive-lifecycle.env
set +a
feed-archive-lifecycle target-id \
  --endpoint "$S3_ENDPOINT" \
  --region "$S3_REGION" \
  --bucket "$S3_BUCKET" \
  --prefix "$S3_PREFIX" \
  --path-style "$S3_PATH_STYLE"
# Copy the printed value after target_id= into ARCHIVE_TARGET_ID in the env file.

sudo systemd-analyze verify \
  /etc/systemd/system/feed-archive-maintenance.service \
  /etc/systemd/system/feed-archive-maintenance.timer \
  /etc/systemd/system/feed-archive-venues.service \
  /etc/systemd/system/feed-archive-venues.timer \
  /etc/systemd/system/feed-archive-journal-reclaim.service \
  /etc/systemd/system/feed-archive-journal-reclaim.timer
sudo systemctl daemon-reload
sudo systemctl enable --now feed-archive-venues.timer
sudo systemctl enable --now feed-archive-maintenance.timer
sudo systemctl enable --now feed-archive-journal-reclaim.timer
sudo systemctl start feed-archive-maintenance.service
sudo systemctl status feed-archive-maintenance.service
```

The maintenance service runs `sync-s3 && metrics && retain`. Therefore retention
does not run if upload verification or metrics publication fails. Journal
reclaim runs on its own timer after maintenance and only deletes closed
`journal-archive-*` / `journal-quarantine-*` trees once S3 inventory is clean
(see `docs/ARCHIVE.md`).

Install the supplied Prometheus rules after adapting labels/routing:

```sh
promtool check rules deploy/feed-archive/archive-alerts.yml
```

The rules cover disk usage, estimated remaining days, upload backlog, conflicts,
missing/stale per-venue runs, and cursor lag.

## Routine checks

```sh
# Show timer history and next run
systemctl list-timers feed-archive-maintenance.timer

# Read recent maintenance results
journalctl -u feed-archive-maintenance.service -n 100 --no-pager

# Confirm archive commands and exact supported flags
feed-archive --help
feed-archive-lifecycle --help

# Validate Prometheus rules
promtool check rules /etc/prometheus/rules/archive-alerts.yml
```

Healthy behavior:

- caught-up archive runs commit zero rows;
- cursor lag returns to zero after successful drains;
- pending upload bytes eventually decline;
- remote conflicts remain zero;
- capacity and each venue run metrics file remain fresh;
- retention may report zero eligible files before the grace period or remote verification.

## Failure handling

| Symptom | Action |
|---|---|
| Archive command fails | Preserve journal, Parquet parts, inventory, intents, and cursors. Fix the cause and rerun the identical command. |
| S3 target-ID mismatch | Stop. Regenerate the ID from the intended destination settings; do not bypass the check. |
| Remote conflict | Preserve both copies. Investigate the existing object and inventory identity; never overwrite automatically. |
| S3 timeout/unknown result | Keep the local file and rerun later. No verification acknowledgement was recorded. |
| Retention dry-run deletes nothing | Check remote verification, target ID, grace age, cursor coverage, conflicts, and free-space threshold. |
| Stale quarantine after crash | Rerun `retain` with the same archive and target. Durable intent recovery is idempotent. |
| Disk pressure before S3 is healthy | Add capacity or stop feeds deliberately. Do not delete journals or unverified Parquet parts. |

## Rollout and rollback

Recommended rollout:

1. Run local Parquet archiving only.
2. Observe seven days of growth and validate the Parquet files.
3. Generate and pin the S3 target ID.
4. Upload one object and independently confirm it is readable.
5. Increase bounded upload limits.
6. Enable capacity metrics and alerts.
7. Run retention with `--dry-run` for at least one grace window.
8. Enable real retention only after restore/query verification.

Rollback is conservative: disable the maintenance timer or remove the retention
step. Do not delete inventory or cursors, and keep local files until the remote
copy is independently trusted.

## Related files

- Full technical contract: [`ARCHIVE.md`](ARCHIVE.md)
- Environment example: [`../deploy/feed-archive/feed-archive-lifecycle.env.example`](../deploy/feed-archive/feed-archive-lifecycle.env.example)
- Maintenance service: [`../deploy/feed-archive/feed-archive-maintenance.service`](../deploy/feed-archive/feed-archive-maintenance.service)
- Maintenance timer: [`../deploy/feed-archive/feed-archive-maintenance.timer`](../deploy/feed-archive/feed-archive-maintenance.timer)
- Node exporter setup: [`../deploy/feed-archive/node-exporter-textfile.conf`](../deploy/feed-archive/node-exporter-textfile.conf)
- Prometheus alerts: [`../deploy/feed-archive/archive-alerts.yml`](../deploy/feed-archive/archive-alerts.yml)
