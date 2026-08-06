CREATE DATABASE IF NOT EXISTS `kraken_eu`;

CREATE TABLE IF NOT EXISTS `kraken_eu`.`feed_events`
(
    sequence UInt64,
    -- Deterministic journal identity; defaults keep inserts and existing rows compatible.
    event_id String DEFAULT concat('journal-seq-', toString(sequence)),
    timestamp_ms UInt64,
    timestamp DateTime64(3, 'UTC'),
    symbol LowCardinality(String),
    event LowCardinality(String),
    payload String
)
-- ReplacingMergeTree makes replay at-least-once safe: rows with the same
-- event_id are collapsed during merges. Use SELECT ... FINAL when a query
-- needs deduplication before background merges complete.
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(timestamp)
ORDER BY (event_id)
TTL timestamp + INTERVAL 365 DAY;

-- Existing installations created with the previous schema remain MergeTree
-- tables and therefore remain insert-compatible but do not deduplicate. The
-- ALTER below only adds the stable identity column; it cannot change an
-- existing table's engine. Migrate those installations by creating a
-- ReplacingMergeTree table with ORDER BY (event_id), copying the old rows,
-- and swapping table names during a maintenance window. Historical rows with
-- reset or duplicate journal sequences can still share event_id; only records
-- written after monotonic sequence allocation was introduced are globally
-- unique.
ALTER TABLE `kraken_eu`.`feed_events`
    ADD COLUMN IF NOT EXISTS event_id String DEFAULT concat('journal-seq-', toString(sequence))
    AFTER sequence;

CREATE TABLE IF NOT EXISTS `kraken_eu`.`trades`
(
    event_id String,
    source_event_id String,
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    symbol LowCardinality(String),
    trade_id String,
    price String,
    quantity String,
    side LowCardinality(String)
)
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `kraken_eu`.`book_snapshots`
(
    event_id String,
    source_event_id String,
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    symbol LowCardinality(String),
    sequence Nullable(UInt64),
    book_kind LowCardinality(String),
    bids_json String,
    asks_json String
)
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS `kraken_eu`.`feed_status`
(
    event_id String,
    source_event_id String,
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    symbol LowCardinality(String),
    status LowCardinality(String),
    detail String
)
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS `kraken_eu`.`instruments`
(
    symbol_id UInt64,
    market_kind LowCardinality(String),
    symbol String,
    instrument_type String,
    category String,
    base String,
    quote String,
    wsname String,
    tradeable UInt8,
    is_expired UInt8,
    online UInt8,
    observed_at_ms UInt64,
    metadata_json String
)
ENGINE = ReplacingMergeTree(observed_at_ms)
ORDER BY (symbol_id, symbol);

-- Ops parity with hip3/deribit. File cursors remain authoritative for
-- kraken-feed projection; these tables mirror progress and poison batches.
CREATE TABLE IF NOT EXISTS `kraken_eu`.`journal_checkpoints`
(
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    event_id String,
    updated_at_ms UInt64
)
ENGINE = ReplacingMergeTree(updated_at_ms)
ORDER BY stream;

CREATE TABLE IF NOT EXISTS `kraken_eu`.`journal_dead_letters`
(
    event_id String,
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    error String,
    payload String,
    failed_at_ms UInt64
)
ENGINE = MergeTree
ORDER BY (stream, day, offset, event_id);
