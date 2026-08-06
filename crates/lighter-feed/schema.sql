CREATE DATABASE IF NOT EXISTS `lighter`;

CREATE TABLE IF NOT EXISTS `lighter`.`feed_events`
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

CREATE TABLE IF NOT EXISTS `lighter`.`trades`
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

CREATE TABLE IF NOT EXISTS `lighter`.`book_snapshots`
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

CREATE TABLE IF NOT EXISTS `lighter`.`feed_status`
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

CREATE TABLE IF NOT EXISTS `lighter`.`instruments`
(
    symbol_id UInt64,
    -- Lighter's numeric market index used by websocket channel names.
    market_id UInt16,
    market_kind LowCardinality(String),
    symbol String,
    size_decimals UInt8,
    price_decimals UInt8,
    min_base_amount String,
    min_quote_amount String,
    active UInt8,
    observed_at_ms UInt64,
    metadata_json String
)
ENGINE = ReplacingMergeTree(observed_at_ms)
ORDER BY (symbol_id, symbol);

-- Ops parity with the other venues. File cursors remain authoritative for
-- lighter-feed projection; these tables mirror progress and poison batches.
CREATE TABLE IF NOT EXISTS `lighter`.`journal_checkpoints`
(
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    event_id String,
    updated_at_ms UInt64
)
ENGINE = ReplacingMergeTree(updated_at_ms)
ORDER BY stream;

CREATE TABLE IF NOT EXISTS `lighter`.`journal_dead_letters`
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
