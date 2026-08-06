CREATE DATABASE IF NOT EXISTS `bybit`;

CREATE TABLE IF NOT EXISTS `bybit`.`feed_events`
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

CREATE TABLE IF NOT EXISTS `bybit`.`trades`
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

CREATE TABLE IF NOT EXISTS `bybit`.`book_snapshots`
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

CREATE TABLE IF NOT EXISTS `bybit`.`feed_status`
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

-- Bybit reuses ticker names across categories, so market_kind (linear/spot)
-- is part of the durable instrument identity alongside the numeric symbol_id.
CREATE TABLE IF NOT EXISTS `bybit`.`instruments`
(
    symbol_id UInt64,
    market_kind LowCardinality(String),
    symbol String,
    instrument_type String,
    base String,
    quote String,
    tradeable UInt8,
    is_expired UInt8,
    online UInt8,
    observed_at_ms UInt64,
    metadata_json String
)
ENGINE = ReplacingMergeTree(observed_at_ms)
ORDER BY (symbol_id, market_kind, symbol);

-- Ops parity with the sibling venues. File cursors remain authoritative for
-- bybit-feed projection; these tables mirror progress and poison batches.
CREATE TABLE IF NOT EXISTS `bybit`.`journal_checkpoints`
(
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    event_id String,
    updated_at_ms UInt64
)
ENGINE = ReplacingMergeTree(updated_at_ms)
ORDER BY stream;

CREATE TABLE IF NOT EXISTS `bybit`.`journal_dead_letters`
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
