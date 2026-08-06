# Parquet archive lifecycle operations

For a concise setup and operations runbook, start with
[`ARCHIVE_QUICKSTART.md`](ARCHIVE_QUICKSTART.md).

`feed-archive` is the synchronous, one-shot bridge from venue journals to a
local, immutable Parquet archive. The journal is authoritative: feeds append
accepted market-data events to it first, and ClickHouse and Parquet consume the
log with independent cursors.

ClickHouse remains the hot storage/query path when enabled. QuestDB and DuckDB
are not runtime components. `feed-archive` itself performs local
journal-to-Parquet publication; the separate `feed-archive-lifecycle` one-shot
binary synchronizes completed parts to S3-compatible storage, applies verified
local-part retention, and writes persistent metrics. Neither binary is a daemon.

## Command contract

Build or install the `feed-archive` binary from the `feed-parquet` package, then
invoke it as follows:

```text
feed-archive <hip3|deribit|kraken|okx|binance|bybit|lighter> \
  --journal <path> \
  --archive <path> \
  --cursor-dir <path> \
  [--batch-size N] \
  [--compression-level N] \
  [--row-group-size N] \
  [--stream NAME] \
  [--metrics-file PATH]
```

All three paths are required. HIP3 and Deribit take a journal **root
directory**; Kraken, OKX, Binance, Bybit, and Lighter take a journal **file**.
`--stream` is accepted only for HIP3 and Deribit. Omitting it processes every
stream in that venue's `JournalSource::ALL`, in source order. The command
repeatedly archives bounded batches until the captured complete tail is
reached, prints the committed row total for each selected source, and exits. It
does not wait for future events. When `--metrics-file PATH` is present, a
successful run atomically writes a node-exporter textfile containing only this
run's row, byte, duration, success-time, and source-lag values.

Argument parsing rejects missing values, duplicate or unknown flags, unknown
venues or streams, zero or overflowing positive integers, unsupported
compression levels, and `--stream` on file-backed venues (kraken/okx/binance/
bybit/lighter) before opening the journal or archive. A
metrics/inventory/data/filesystem error makes the run fail, including a
metrics-write failure after Parquet work was committed. Parse/usage failures
print the error and help to stderr and exit `2`; runtime failures print an
error to stderr and exit `1`; help and a fully successful caught-up/no-op run
exit `0`. Rerun the same command: publication and cursors are idempotent.

Defaults and tuning controls are:

| Option | Default | Meaning |
|---|---:|---|
| `--batch-size` | `10000` | Maximum journal records decoded by one adapter call. Larger batches use more memory and usually create fewer, larger part intervals. |
| `--compression-level` | `3` | Zstandard compression level used by the Parquet writer. The value must be supported by the linked Zstandard implementation. Higher levels generally trade CPU for size. |
| `--row-group-size` | `65536` | Maximum rows in a Parquet row group. This does not change the journal batch boundary. |
| `--metrics-file` | disabled | Atomically replaced per-venue Prometheus run textfile. Point it inside node exporter's textfile collector directory and never share it with lifecycle capacity metrics or another venue. |

### Exact venue commands

The paths below match the repository's deployed journal defaults. The archive
and cursor locations are explicit examples; create them with ownership and
permissions suitable for the account that runs the command.

```sh
# HIP3: all six streams
feed-archive hip3 \
  --journal /var/lib/hip3-feed/journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-hip3-run.prom

# Deribit: all eleven streams
feed-archive deribit \
  --journal /var/lib/deribit-feed/journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-deribit-run.prom

# Kraken: its single framed journal
feed-archive kraken \
  --journal /var/lib/kraken-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-kraken-run.prom

# OKX: its single JSONL journal
feed-archive okx \
  --journal /var/lib/okx-feed/journal/events.jsonl \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-okx-run.prom

# Binance / Bybit / Lighter: framed MessagePack journal files
feed-archive binance \
  --journal /var/lib/binance-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-binance-run.prom

feed-archive bybit \
  --journal /var/lib/bybit-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-bybit-run.prom

feed-archive lighter \
  --journal /var/lib/lighter-feed/journal/events.journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --metrics-file /var/lib/feed-archive/feed-parquet-lighter-run.prom
```

To run only one HIP3 or Deribit stream, add `--stream NAME`. HIP3 accepts
`symbols`, `mids`, `contexts`, `books`, `trades`, and `status`. Deribit accepts
those names plus `volatility`, `price-index`, `estimated-expiration`,
`perpetual`, and `instrument-state`. Each logical name may also use its
canonical `feed-` prefix, for example:

```sh
feed-archive hip3 \
  --journal /var/lib/hip3-feed/journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --stream feed-trades

feed-archive deribit \
  --journal /var/lib/deribit-feed/journal \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --stream price-index \
  --batch-size 20000 \
  --compression-level 6 \
  --row-group-size 32768
```

## End-to-end lifecycle

1. A venue feed accepts and normalizes an event and appends it to its local
   journal. That journal is the replayable authority.
2. ClickHouse, when enabled, independently advances its own cursor as it
   projects journal events into hot storage.
3. `feed-archive` loads the cursor for one venue/source and reads at most
   `--batch-size` complete records. It never acknowledges a torn frame or an
   unterminated OKX JSONL record.
4. The adapter produces canonical archive rows. Partitioning uses
   `received_at_ms` interpreted as UTC, not the optional exchange timestamp.
5. For every partition touched by the batch, Arrow writes a Zstandard-compressed
   Parquet file to a uniquely named temporary file. The writer closes the
   Parquet footer, synchronizes the file, publishes it with a no-replace rename,
   and synchronizes the partition directory.
6. Only after every part in the batch is durable does the archiver atomically
   replace and synchronize that source's cursor.
7. The command starts the next bounded batch. A zero-row result means that
   source has reached the currently complete tail; after every selected source
   reaches that state, the process exits.

The ClickHouse and Parquet cursors are deliberately independent. A slow or
failed archive run does not rewrite the ClickHouse cursor, and ClickHouse
success does not acknowledge Parquet work.

## Local layout and schema

The archive root contains Hive-style UTC partitions:

```text
<archive>/
  venue=<venue>/
    dataset=<dataset>/
      date=YYYY-MM-DD/
        hour=HH/
          part-<source>-<start-cursor>-<end-cursor>-NNNNN.parquet
```

`venue`, `dataset`, and `source` path components are deterministically
percent-encoded when necessary, so a source such as `hip3:feed-trades` appears
with `%3A` in its part filename. Cursor tokens encode both journal day and byte
offset. A batch that spans datasets or UTC hours creates one immutable part per
partition; `NNNNN` distinguishes those parts deterministically.

Every file has the same columns, in this order:

| Column | Arrow type | Nullable | Meaning |
|---|---|---:|---|
| `event_id` | UTF-8 | no | Deterministic venue/journal event identifier. |
| `venue` | UTF-8 | no | `hip3`, `deribit`, `kraken`, `okx`, `binance`, `bybit`, or `lighter`. |
| `dataset` | UTF-8 | no | Venue adapter's logical event dataset; also used in the partition path. |
| `symbol` | UTF-8 | no | Venue market key/symbol, or an empty string for events without a market. |
| `received_at_ms` | unsigned 64-bit | no | Unix epoch milliseconds assigned on receipt; drives UTC partitioning. |
| `exchange_ts_ms` | unsigned 64-bit | yes | Exchange-provided Unix epoch milliseconds when available. |
| `payload_json` | UTF-8 | no | Compact JSON representation of the venue event payload. |

The millisecond fields are integer columns rather than Arrow timestamp logical
types. Consumers must interpret them as Unix epoch milliseconds.

Final `*.parquet` files are immutable. Do not append to, compact in place,
rename, or replace them. A later compaction or object-store upload must publish
new closed objects without modifying the local parts still covered by these
cursors. Temporary dot-files are implementation artifacts, not archive parts
and must never be uploaded.

### Durable inventory and compact intents

Every archive root has one append-only inventory journal:
`<archive>/.feed-parquet-inventory.jsonl`. Each line is canonical compact JSON,
ends with one newline, is at most 1 MiB, rejects unknown fields, and has this
outer field order:

```text
{"version":1,"event":{"kind":KIND,...event fields in the order below...}}
```

The event schemas and field order are:

| `kind` | Fields after `kind`, in encoded order |
|---|---|
| `local_part_published` | `part`, `published_at_ms`; `part` is `relative_path`, `sha256`, `bytes`, `rows`, `venue`, `dataset`, `date`, `hour`, `source`, `start`, `end` |
| `interval_completed` | `interval`; `interval` is `source`, `start`, `end`, `compact_manifest_relative_path`, `compact_manifest_sha256`, `part_relative_paths` |
| `remote_verified` | `remote`; `remote` is `target_id`, `relative_path`, `expected_bytes`, `expected_sha256`, `backend`, `container`, `object`, `version`, `verification_method`, `verification_evidence`, `verified_at_ms` |
| `remote_conflict` | `target_id`, `relative_path`, `expected_sha256`, `observed_bytes`, `observed_sha256`, `reason`, `observed_at_ms` |
| `delete_intent` | `relative_path`, `sha256`, `target_id`, `requested_at_ms` |
| `local_deleted` | `relative_path`, `sha256`, `deleted_at_ms` |

Each `start` or `end` cursor is ordered as `day`, then `offset`.
`part_relative_paths` is strictly lexicographically sorted and duplicate-free.
Inventory replay is strict: a torn, oversized, noncanonical, unknown-version,
invalidly ordered, or identity-conflicting line fails the archive, sync,
retention, and metrics operation closed. Never edit, reorder, truncate, merge,
or recreate this file by hand.

Before publishing an interval's parts, the writer durably creates its compact
intent at:

```text
<archive>/.feed-parquet-intents/source=<encoded-source>/interval-<start>-<end>.json
```

The newline-terminated compact intent is schema version `2`, with fields in
this order: `version`, `source`, `start`, `end`, `parts`. Each `parts` entry is
ordered `path`, `row_count`, `logical_rows_sha256`. It records the deterministic
logical content planned for the whole interval, not remote-copy state. The
writer publishes or exactly validates every listed immutable part, appends one
`local_part_published` per part, appends `interval_completed` with the sorted
part paths and the compact intent's SHA-256, and only then advances the source
cursor. These intent files and the inventory are archive control data: do not
upload them as Parquet parts and do not delete or compact them operationally.

## Cursor semantics and writer ownership

Each cursor is the position immediately **after** the last journal record whose
entire Parquet batch was committed. It is canonical compact JSON containing
`day` and `offset`, followed by one newline. HIP3 and Deribit use the UTC day
number (days since the Unix epoch) of the dated journal segment plus the byte
offset in that stream. File-backed venues (Kraken, OKX, Binance, Bybit,
Lighter) use day `0` and an absolute byte offset in their undated journal file.

Cursor filenames under `--cursor-dir` are deterministic and venue-qualified:

```text
hip3--feed-symbols.cursor.json
hip3--feed-mids.cursor.json
hip3--feed-contexts.cursor.json
hip3--feed-books.cursor.json
hip3--feed-trades.cursor.json
hip3--feed-status.cursor.json

deribit--feed-symbols.cursor.json
deribit--feed-mids.cursor.json
deribit--feed-contexts.cursor.json
deribit--feed-books.cursor.json
deribit--feed-trades.cursor.json
deribit--feed-volatility.cursor.json
deribit--feed-price-index.cursor.json
deribit--feed-estimated-expiration.cursor.json
deribit--feed-perpetual.cursor.json
deribit--feed-instrument-state.cursor.json
deribit--feed-status.cursor.json

kraken--journal.cursor.json
okx--journal.cursor.json
binance--journal.cursor.json
bybit--journal.cursor.json
lighter--journal.cursor.json
```

A missing cursor starts that source at the beginning. An existing malformed,
noncanonical, unreadable, or impossible cursor fails closed; the command does
not guess a recovery position. Never edit cursors manually, copy one between
venues or streams, or share a cursor directory between independent archives
that are intended to have different progress.

There must be at most **one active archiver for a given venue/source**. An
all-stream HIP3 or Deribit invocation owns each of that venue's sources as it
processes them, so it must not overlap a single-stream invocation for the same
venue. Separate sources have separate cursor files, but using one venue-wide
scheduler lock is the simplest and safest policy.

## Crash, retry, and idempotency

A successful cursor always trails durable Parquet publication:

- A crash while writing leaves, at worst, a temporary dot-file. No cursor has
  advanced past it.
- A crash after a final part is published but before its cursor is committed
  causes the same journal interval and deterministic part name to be retried.
  The writer reads the existing part, validates its schema, row count, and row
  contents, reuses it only if it matches exactly, and then advances the cursor.
- A conflicting or corrupt file at a deterministic final path is a hard error;
  it is never overwritten.
- A crash after cursor commit resumes after that interval, so committed rows are
  not duplicated into a second part.

It is therefore safe to rerun the exact command after a nonzero exit. Investigate
and preserve any mismatching final part rather than deleting it blindly. Stale
temporary dot-files are not cursor evidence and should be examined before a
separate, deliberate cleanup.

### Active journal caveat

`feed-archive` reads only complete records visible in the source file.
File-backed venues snapshot the file length for each adapter call; a truncated
final frame or unterminated OKX JSONL record is deferred. The dated
HIP3/Deribit replay likewise does not acknowledge a torn final frame. A later
one-shot invocation sees records completed or appended after that point.

The archiver does **not** flush or `fsync` the producer's active journal file.
Visibility to the archiver is not proof that the active journal bytes had
already survived a host power loss at the instant they were read. Parquet parts
and archive cursors use their own durability sequence, but operators requiring
a frozen source boundary should archive a closed segment or first use the feed's
clean shutdown/sync procedure. Never rotate, truncate, or rewrite an active
file-backed journal underneath the archiver; their cursors are absolute byte
offsets into an immutable prefix.

## Lifecycle command contract

Build or install `feed-archive-lifecycle` from the `feed-parquet` package. It
has five independent one-shot subcommands:

```text
feed-archive-lifecycle target-id \
  --endpoint HTTPS_URL \
  --region REGION \
  --bucket BUCKET \
  [--prefix PREFIX] \
  [--path-style true|false]

feed-archive-lifecycle sync-s3 \
  --archive PATH \
  --endpoint HTTPS_URL \
  --region REGION \
  --bucket BUCKET \
  [--prefix PREFIX] \
  [--path-style true|false] \
  [--expected-target-id ID] \
  [--max-object-bytes N] \
  [--max-objects N] \
  [--max-bytes N]

feed-archive-lifecycle retain \
  --archive PATH \
  --cursor-dir PATH \
  --target-id ID \
  --grace-days N \
  --start-free-bytes N \
  --target-free-bytes N \
  --max-delete-bytes N \
  --max-delete-files N \
  [--dry-run]

feed-archive-lifecycle retain-journals \
  --archive PATH \
  --cursor-dir PATH \
  --target-id ID \
  --venue-root PATH \
  [--venue-root PATH ...] \
  --min-age-days N \
  --max-delete-bytes N \
  --max-delete-trees N \
  [--rotate-lock PATH] \
  [--dry-run]

feed-archive-lifecycle metrics \
  --archive PATH \
  --output PATH \
  [--target-id ID ...] \
  [--history-days N] \
  [--reserve-ratio FLOAT]
```

Lifecycle defaults are:

| Command option | Default |
|---|---:|
| `sync-s3 --prefix` | empty |
| `target-id --prefix` | empty |
| `target-id --path-style` | `false` |
| `sync-s3 --path-style` | `false` |
| `sync-s3 --max-object-bytes` | `5368709120` (5 GiB) |
| `sync-s3 --max-objects` | `128` |
| `sync-s3 --max-bytes` | `5368709120` (5 GiB) |
| `metrics --history-days` | `31` |
| `metrics --reserve-ratio` | `0.2` |

Successful summary field names and order are stable:

```text
target_id=ID
operation=sync-s3 target_id=ID selected=N uploaded=N reconciled=N already_verified=N conflicts=N bytes=N
operation=retain dry_run=BOOL initial_free_bytes=N final_free_bytes=N examined_files=N eligible_files=N deleted_files=N deleted_bytes=N would_delete_files=N would_delete_bytes=N recovered_files=N recovered_bytes=N skipped_grace=N skipped_clock_rollback=N skipped_cursor=N skipped_remote=N skipped_conflict=N skipped_local_mismatch=N stopped_at_target=BOOL stopped_at_limit=BOOL
operation=metrics inventory_events=N invalid_states=N daily_series=N current_series=N remote_series=N pending_series=N deleted_series=N
```
Here `N` is an unsigned decimal counter, `BOOL` is lowercase `true` or `false`,
and `ID` is the 64-character lowercase hexadecimal target ID.

`sync-s3` is async internally; `target-id`, `retain`, and `metrics` are
synchronous. All are finite commands. Every flag that takes a value rejects a
missing value; unknown or duplicate arguments, zero where a positive bound is
required, integer/byte/day overflow, invalid booleans, IDs, or ratios, and
missing required arguments are rejected before inventory, network, capacity,
or deletion side effects. `metrics` is the one exception to the argument
repetition rule: `--target-id` may be repeated, but each value must be distinct.
The archive directory must already exist for `sync-s3`, `retain`, and `metrics`;
`retain` also requires an existing cursor directory, and the metrics output's
parent must already exist. `target-id` needs none of those paths.

Help and a successful operation/no-op exit `0`. Parse/usage failures print the
error and help to stderr and exit `2`. Invalid runtime configuration, malformed
inventory, local identity/cursor/data errors, metrics replacement errors, or
inconclusive/network S3 results print an error to stderr and exit `1`. A
conclusive remote identity mismatch is instead durably counted as a conflict;
it is not silently accepted or overwritten. Each success prints exactly one
deterministic stdout summary line and no success summary is printed on failure.

### Verified S3-compatible synchronization

Credentials are deliberately absent from command flags, configuration structs,
logs, metrics, inventory target IDs, and examples. The AWS SDK uses its standard
provider chain, including environment credentials, shared credentials and
config files, web identity, ECS and EC2 roles, `credential_process` profiles,
and IAM Identity Center (SSO) profiles with their standard cached sessions.
Production may select these with `AWS_PROFILE`, `AWS_SHARED_CREDENTIALS_FILE`,
and `AWS_CONFIG_FILE`, or inject `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` plus `AWS_SESSION_TOKEN` for temporary credentials.
Keep credential-bearing files and SSO caches outside the repository, readable
only by the service account; never put a secret in `ExecStart`, shell history,
an object prefix, or this inventory.

The endpoint must be an absolute HTTPS **origin**: no embedded credentials,
path, query, or fragment. The bucket and optional canonical prefix are separate
arguments. For Hetzner Object Storage, select the endpoint and signing region
for the bucket's actual location using Hetzner's
[S3 API tool settings](https://docs.hetzner.com/storage/object-storage/getting-started/using-s3-api-tools/)
(for example, the Nuremberg origin
`https://nbg1.your-objectstorage.com` with region `nbg1`) and use
`--path-style true`. Do not put the bucket into the endpoint URL. Validate these
values against the Hetzner project before rollout; the repository has protocol
tests but does not claim a successful integration run against a real S3 or
Hetzner account.

First derive and record the destination identity. This command is network-free:
it neither loads credentials nor opens the archive. Copy the value after
`target_id=` into `ARCHIVE_TARGET_ID`.

```sh
feed-archive-lifecycle target-id \
  --endpoint https://nbg1.your-objectstorage.com \
  --region nbg1 \
  --bucket "$ARCHIVE_BUCKET" \
  --prefix feed-rs/parquet \
  --path-style true
# target_id=<64 lowercase hexadecimal characters>
```

Then pin that identity in every sync. A production-shaped bounded invocation is:

```sh
feed-archive-lifecycle sync-s3 \
  --archive /var/lib/feed-archive/archive \
  --endpoint https://nbg1.your-objectstorage.com \
  --region nbg1 \
  --bucket "$ARCHIVE_BUCKET" \
  --prefix feed-rs/parquet \
  --path-style true \
  --expected-target-id "$ARCHIVE_TARGET_ID" \
  --max-object-bytes 5368709120 \
  --max-objects 128 \
  --max-bytes 5368709120
```

Only inventory-registered parts from completed intervals are eligible, in
lexicographic relative-path order. Uploads are always one conditional
`PutObject` with `If-None-Match: *`; an existing object is never overwritten.
The implementation does **not** support multipart upload. S3's non-multipart
hard limit is 5 GiB (`5 * 1024^3 = 5368709120` bytes), and
`--max-object-bytes` cannot exceed it. Configure archive batches so each
Parquet part stays under that limit.

Before transfer, the sync opens the local regular file without following
symlinks and matches its size and full SHA-256 to inventory. It first `HEAD`s
the object. If absent, it conditionally creates it and reconciles a successful,
precondition-failed, or unknown PUT result with another `HEAD`. An existing or
new object is accepted only when byte count and SHA-256 match: a usable
server-provided SHA-256 is sufficient; otherwise the command downloads the
**entire** object and hashes it. It then rechecks the still-open local file's
identity before appending `remote_verified`. A mismatch appends a sticky
`remote_conflict`, is counted but never overwritten, and permanently excludes
that target/path from later upload and retention decisions. A transport or
inconclusive reconciliation failure exits nonzero without inventing
verification evidence.

Each AWS request has a fixed, non-configurable 15-minute total operation budget.
After a fallback GET returns headers, consuming and hashing its complete
streamed body has an additional fixed 15-minute total budget. A response whose
body then stalls is therefore bounded. Expiration of either budget is a
sanitized ambiguous/unknown remote error: `sync-s3` exits
nonzero, retains the local part, and appends neither `remote_verified` nor
`remote_conflict`, allowing a later run to retry. A timeout is never evidence of
a remote content mismatch. By contrast, bytes actually observed beyond the
inventory length or an empty delivered body chunk are conclusive mismatches and
append the sticky conflict described above.

The target ID is a sanitized stable SHA-256 of endpoint, region, path-style
mode, bucket, and prefix. `target-id` derives it without network access and
successful `sync-s3` prints the same ID. Regenerate the configured ID whenever
any destination field changes. An `--expected-target-id` mismatch fails before
credentials, archive access, or network activity; use that assertion to prevent
destination drift before running `metrics` or `retain`.

### Verified local-part retention

Retention is a pressure-triggered `copy -> verify -> grace -> delete` state
machine, not an age-only file sweep. A part is eligible only when all of these
are true:

1. inventory contains its immutable local identity and completed interval;
2. the selected target has an exact `remote_verified` record and no conflict;
3. the command's internal wall clock is strictly more than `--grace-days`
   beyond `verified_at_ms` and has not moved backwards;
4. the deterministic per-source cursor file exists, is canonical, and is at or
   beyond the part's interval end; and
5. the local regular file still has the registered path, byte count, and full
   SHA-256.

A missing cursor directory or source cursor makes the part ineligible. Retention
must use the same `--cursor-dir` as `feed-archive`; presence of a Parquet file,
an intent, or a remote object alone is never cursor evidence.

The command first recovers any prior durable delete intents. If available space
is then at least `--start-free-bytes`, it is a successful no-op. Below that
threshold it considers eligible parts by oldest remote verification time then
path, stopping at `--target-free-bytes` or either per-run deletion bound.
`--target-free-bytes` must be greater than `--start-free-bytes`.

For each new deletion it appends and synchronizes `delete_intent`, reloads
inventory, and revalidates current grace, cursor, remote verification/conflict,
path, size, and hash before the first rename. Recovery applies those same
current checks when an intent exists but its source file has not yet been
renamed. It then atomically renames the file without replacement into
`<archive>/.feed-parquet-retention-quarantine`, synchronizes source and
quarantine directories, unlinks the quarantined file, synchronizes again, and
appends `local_deleted`.

Every retention pass, including dry-run and delete-intent recovery, holds the
exclusive archive-local advisory lock
`<archive>/.feed-parquet-retention.lock` from before inventory selection until
the pass has completed every `local_deleted` append. The lock path is opened
without following symlinks and must be a regular file. Quarantine is a verified
directory with mode `0700`; the verified quarantined-file descriptor remains
open while device, inode, and size are compared again immediately before
unlink.

After that quarantine rename, the durable intent is already a deletion
transaction: a rerun must match the exact quarantined identity and complete its
unlink and `local_deleted` record even if current grace, cursor, or remote state
has since changed. A missing/mismatched source or quarantine identity, or both
paths existing, fails closed rather than deleting an unverified pathname
replacement. Do not manually move, restore, or empty quarantine; preserve it
and the inventory, disable scheduled retention, and rerun the same command
after fixing the underlying filesystem or inventory problem.

Run the archive under a dedicated service account, and require every process
that can run retention as that account to call this retention API and honor its
archive-local lock. That cooperative lock is the mutation boundary protecting
identity-check/unlink serialization. Hostile or otherwise uncooperative
same-UID filesystem mutation is outside the trust boundary; do not grant the
service account to unrelated workloads.

Always exercise policy with `--dry-run` first. Dry-run performs inventory,
remote/grace/cursor/path/size/hash eligibility checks and reports
`would_delete_*`, but does not append intents, rename, unlink, or append
`local_deleted`:

```sh
feed-archive-lifecycle retain \
  --archive /var/lib/feed-archive/archive \
  --cursor-dir /var/lib/feed-archive/cursors \
  --target-id "$ARCHIVE_TARGET_ID" \
  --grace-days 7 \
  --start-free-bytes 200000000000 \
  --target-free-bytes 300000000000 \
  --max-delete-bytes 50000000000 \
  --max-delete-files 128 \
  --dry-run
```

Remove only `--dry-run` after reviewing the single summary and verification
evidence. These decimal thresholds start at 80% used and recover toward 70%
used on a 1 TB filesystem; adjust them from that filesystem's actual capacity.

### Persistent metrics and capacity policy

Generate a durable node-exporter textfile independently of an archive run:

```sh
feed-archive-lifecycle metrics \
  --archive /var/lib/feed-archive/archive \
  --output /var/lib/feed-archive/feed-parquet-capacity.prom \
  --target-id "$ARCHIVE_TARGET_ID" \
  --history-days 7 \
  --reserve-ratio 0.20
```

The output is atomically replaced and directory-synchronized. The repository's
node-exporter drop-in configures
`--collector.textfile.directory=/var/lib/feed-archive`; grant the lifecycle
account create/replace permission there.
Prometheus scrapes node exporter, not either one-shot binary. Standalone
`metrics` writes only inventory, S3-target, growth, and capacity series; it does
not emit `feed_parquet_run_*` or source-lag series. Each `feed-archive` service
must write its run-only series to a distinct file such as
`feed-parquet-hip3-run.prom`, `feed-parquet-deribit-run.prom`,
`feed-parquet-kraken-run.prom`, `feed-parquet-okx-run.prom`,
`feed-parquet-binance-run.prom`, `feed-parquet-bybit-run.prom`, or
`feed-parquet-lighter-run.prom`. Never write both producers, or two venues, to
the same filename.

With `--history-days 7`, measured daily growth is the last seven inclusive UTC
dates' inventory-published bytes minus locally deleted bytes, divided by seven.
It is not a configured estimate. With total capacity $T$, current free bytes
$F$, and reserve ratio $r$, the metrics use:

```text
reserved_bytes = floor(T * r)
usable_growth_bytes = max(F - reserved_bytes, 0)
average_growth_bytes_per_day = measured_7_day_net_growth / 7
estimated_days_remaining = usable_growth_bytes / average_growth_bytes_per_day
```

Thus a decimal 1 TB filesystem with `r = 0.20` reserves 200 GB and permits at
most 800 GB (80%) for normal occupancy; at an empty filesystem the reported
usable growth capacity is 800,000,000,000 bytes. No/negative measured growth
produces `NaN` days remaining rather than a fictitious horizon.

Alert on filesystem usage $1-F/T$ at 70% (warning), 80% (high: retention start
threshold/reserve exhausted), and 90% (critical), plus any
`feed_parquet_inventory_invalid_state_count > 0`, increasing pending-upload
bytes/parts, stale local publication or remote verification timestamps, nonzero
one-shot exits, and unexpectedly low estimated days remaining. Treat all seven venues
(hip3, deribit, kraken, okx, binance, bybit, lighter) as explicit expected
`feed_parquet_run_success_timestamp_seconds{venue="..."}` series: absence of
any one venue must alert, and the stale-run rule must also treat a disappeared
venue series as stale. This fixed venue set keeps cardinality bounded. Capacity
alerts must use
`feed_parquet_disk_free_bytes / feed_parquet_disk_total_bytes`; dataset labels
are intentionally low-cardinality.

## Scheduling, locking, and production rollout

Run the venue feed continuously, then run `feed-archive`, `sync-s3`, `metrics`,
and finally `retain` as separate commands. Use `Type=oneshot` systemd services
and timers, and wrap **every** manual, cron, or systemd archive/lifecycle
invocation in the same exclusive `flock`. In the deployment layout that means
venue-specific `feed-archive` invocations must also honor
`/run/feed-archive/maintenance.lock`, then the maintenance service takes that
lock across its sync/metrics/retain chain. This enforces one writer for the
archive root, its cursors, and `.feed-parquet-inventory.jsonl`; do not rely on
distinct venue locks when they share an archive inventory. Do not use
`Restart=always`: caught-up/no-op runs exit zero by design.

The production examples install
[`feed-archive-lifecycle.env.example`](../deploy/feed-archive/feed-archive-lifecycle.env.example)
as `/etc/feed-archive/feed-archive-lifecycle.env`, and provide the
[`feed-archive-maintenance.service`](../deploy/feed-archive/feed-archive-maintenance.service)
and [`timer`](../deploy/feed-archive/feed-archive-maintenance.timer), plus
[`feed-archive-venues`](../deploy/feed-archive/feed-archive-venues.service) /
[`feed-archive-journal-reclaim`](../deploy/feed-archive/feed-archive-journal-reclaim.service)
units. The maintenance service holds `/run/feed-archive/maintenance.lock` across
`sync-s3 --expected-target-id "$ARCHIVE_TARGET_ID" && metrics && retain`.
Journal reclaim takes the same maintenance flock and additionally holds
`/run/feed-archive/journal-rotate.lock` (override with `JOURNAL_ROTATE_LOCK`)
for the whole pass so Lane D heal/rotate and Lane A's hip3 rotate helper can
serialize against reclaim without racing live journal moves. Destination drift
therefore fails before credentials/network and stops the later metrics and
destructive retention work. The maintenance timer runs every 15 minutes,
is persistent, and adds up to two minutes of randomized delay.
[`node-exporter-textfile.conf`](../deploy/feed-archive/node-exporter-textfile.conf)
collects distinct capacity and per-venue run files from `/var/lib/feed-archive`;
[`archive-alerts.yml`](../deploy/feed-archive/archive-alerts.yml) supplies the
70/80/90 rules. Link/copy these host artifacts from the
[README deployment section](../README.md#deployment), keep paths and the common
lock consistent, and alert on nonzero service results.

For the first production target:

1. disable the retention timer and retain every local Parquet part and journal;
2. run `feed-archive` once with its venue-specific run-metrics textfile;
3. use the network-free `target-id` command to derive `ARCHIVE_TARGET_ID` from
   the exact endpoint, region, bucket, prefix, and path-style fields, then set
   `--expected-target-id "$ARCHIVE_TARGET_ID"` on every sync;
4. run `sync-s3` as a one-object canary (`--max-objects 1` and a byte cap that
   admits that part), and independently inspect the remote object's
   length/checksum without changing it. If either 15-minute budget expires,
   expect a nonzero ambiguous/unknown result, a retained local part, and no new
   verification or conflict; correct the transport problem and retry rather
   than diagnosing a content mismatch;
5. rerun the canary; it must report the part already verified rather than PUT
   or overwrite it;
6. run standalone `metrics` with that target ID, then run `retain --dry-run`
   with conservative byte/file bounds and inspect all skipped/would-delete
   counts;
7. allow at least the configured grace period while watching 70/80/90 capacity,
   upload backlog, verification age, inventory validity, and service exits;
8. enable live retention with a tiny deletion bound, verify the inventory and
   filesystem result, then raise bounds gradually.

Rollback is intentionally local: immediately disable the retention timer and
leave local Parquet and journal data in place. Sync may remain disabled or be
rerun because it cannot overwrite objects. Do not delete inventory/conflict
records, reset cursors, remove quarantine, or delete remote objects as a
rollback. Fix configuration or credentials, preserve evidence, and rerun the
one-shot archive/sync/metrics sequence. Local retention already completed before
rollback cannot be reconstructed from the lifecycle command; restore only from
an independently verified remote copy into a separate recovery location.

### Closed journal reclaim (after verified Parquet+S3)

`retain` still deletes only inventory-registered local `*.parquet` parts. It
never deletes, truncates, rotates, or rewrites a **live** journal under
`…/journal/`.

Closed leftovers are reclaimed by a separate one-shot:

```text
feed-archive-lifecycle retain-journals \
  --archive PATH \
  --cursor-dir PATH \
  --target-id ID \
  --venue-root PATH [--venue-root PATH ...] \
  --min-age-days N \
  --max-delete-bytes N \
  --max-delete-trees N \
  [--rotate-lock PATH] \
  [--dry-run]
```

Each `--venue-root` must be a `*-feed` state directory (for example
`/var/lib/okx-feed`). Only immediate children named `journal-archive-*` or
`journal-quarantine-*` are candidates. Eligibility is fail-closed:

1. Inventory for `--target-id` has **zero** remote conflicts and **zero**
   upload-eligible (pending) parts — S3 must already be the durable copy.
2. Candidate tree mtime is at least `--min-age-days` old (default env: 7).
3. If the tree contains `YYYY-MM-DD` day directories (HIP3/Deribit-style), every
   durable cursor matching `{venue}--*.cursor.json` must have `day` **strictly
   greater** than the newest dated day in that tree. Same-day leftover archives
   after a live rotate stay until Lane A's rotate helper advances/resets cursors
   onto a later day — do not reimplement hip3 catchup here.
4. Symlinked candidates and trees containing symlinks are skipped.

Monolithic OKX JSONL / msgpack quarantine trees without dated day directories rely
on (1)+(2) only: they are closed copies beside a fresh live journal, not active
cursor sources.

Production wiring: enable
[`feed-archive-journal-reclaim.timer`](../deploy/feed-archive/feed-archive-journal-reclaim.timer)
after maintenance is green. The unit runs as root solely so it can unlink
venue-owned trees, still under `ProtectSystem=strict` with explicit
`ReadWritePaths` limited to the seven venue roots plus `/run/feed-archive`.

**Rotate lock contract (Lane D / Lane A):** before moving a live journal aside,
take an exclusive flock on `/run/feed-archive/journal-rotate.lock` (same path as
`JOURNAL_ROTATE_LOCK`). `retain-journals` holds that lock for its entire pass.
After Lane A lands catchup-nonblocking auto-rotate, mid-catchup restarts without
rotate should be unnecessary; reclaim then deletes the resulting
`journal-archive-*` once cursors and S3 gates pass.

## Verify with Apache Arrow Rust Parquet tools

DuckDB is not required. The upstream Apache Arrow Rust `parquet` crate supplies
native readers:

```sh
cargo install parquet --features=cli
```

Select a final part (never a temporary dot-file), then inspect its physical
schema and metadata, count rows, and decode a small sample:

```sh
PARQUET_FILE=/var/lib/feed-archive/archive/venue=hip3/dataset=trades/date=2026-08-05/hour=12/part-example.parquet
parquet-schema --verbose "$PARQUET_FILE"
parquet-rowcount "$PARQUET_FILE"
parquet-read --num-records 3 --json "$PARQUET_FILE"
```

Verification should confirm the seven columns and nullability listed above,
Zstandard compression in metadata, a plausible row count, valid JSON output,
and partition date/hour matching each sample's `received_at_ms` in UTC. These
commands parse the Parquet footer and records with the native Arrow/Parquet
implementation; they do not start or depend on DuckDB, QuestDB, ClickHouse, a
network service, or an object store.
