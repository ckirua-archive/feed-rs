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
