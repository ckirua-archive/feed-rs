CREATE DATABASE IF NOT EXISTS `okx`;

CREATE TABLE IF NOT EXISTS `okx`.`feed_events`
(
    event_id String DEFAULT '',
    source LowCardinality(String) DEFAULT 'okx',
    received_at_ms UInt64,
    timestamp DateTime64(3, 'UTC'),
    symbol LowCardinality(String),
    event LowCardinality(String),
    payload String
)
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(timestamp)
ORDER BY (event_id)
TTL timestamp + INTERVAL 365 DAY;

-- Keep installations created by the legacy runtime DDL insert-compatible.
-- ALTER cannot change an existing MergeTree engine; those installations must
-- migrate the table separately to gain replay deduplication.
ALTER TABLE `okx`.`feed_events`
    ADD COLUMN IF NOT EXISTS event_id String DEFAULT '' FIRST;

ALTER TABLE `okx`.`feed_events`
    ADD COLUMN IF NOT EXISTS source LowCardinality(String) DEFAULT 'okx' AFTER event_id;

CREATE TABLE IF NOT EXISTS `okx`.`tickers`
(
    event_id String,
    source_event_id String,
    received_at_ms UInt64,
    exchange_ts_ms UInt64,
    symbol LowCardinality(String),
    instrument_type LowCardinality(String),
    last_price Nullable(Decimal(38, 18)),
    last_size Nullable(Decimal(38, 18)),
    ask_price Nullable(Decimal(38, 18)),
    ask_size Nullable(Decimal(38, 18)),
    bid_price Nullable(Decimal(38, 18)),
    bid_size Nullable(Decimal(38, 18)),
    open_24h Nullable(Decimal(38, 18)),
    high_24h Nullable(Decimal(38, 18)),
    low_24h Nullable(Decimal(38, 18)),
    volume_currency_24h Nullable(Decimal(38, 18)),
    volume_24h Nullable(Decimal(38, 18)),
    sod_utc0 Nullable(Decimal(38, 18)),
    sod_utc8 Nullable(Decimal(38, 18))
)
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `okx`.`trades`
(
    event_id String,
    source_event_id String,
    received_at_ms UInt64,
    exchange_ts_ms UInt64,
    symbol LowCardinality(String),
    trade_id String,
    price Decimal(38, 18),
    size Decimal(38, 18),
    side LowCardinality(String),
    count Nullable(UInt64)
)
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `okx`.`book_snapshots`
(
    event_id String,
    source_event_id String,
    received_at_ms UInt64,
    exchange_ts_ms UInt64,
    symbol LowCardinality(String),
    action LowCardinality(String),
    checksum Nullable(Int64),
    sequence Nullable(Int64),
    previous_sequence Nullable(Int64),
    bids_json String,
    asks_json String
)
ENGINE = ReplacingMergeTree()
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS `okx`.`instruments`
(
    event_id String,
    source_event_id String,
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    symbol String,
    instrument_type LowCardinality(String),
    instrument_family String,
    underlying String,
    base_currency LowCardinality(String),
    quote_currency LowCardinality(String),
    settlement_currency LowCardinality(String),
    contract_type LowCardinality(String),
    contract_value Nullable(Decimal(38, 18)),
    contract_multiplier Nullable(Decimal(38, 18)),
    contract_value_currency LowCardinality(String),
    option_type LowCardinality(String),
    strike_price Nullable(Decimal(38, 18)),
    tick_size Nullable(Decimal(38, 18)),
    lot_size Nullable(Decimal(38, 18)),
    minimum_size Nullable(Decimal(38, 18)),
    list_time_ms Nullable(UInt64),
    expiry_time_ms Nullable(UInt64),
    leverage Nullable(Decimal(38, 18)),
    alias String,
    state LowCardinality(String),
    metadata_json String
)
ENGINE = ReplacingMergeTree(received_at_ms)
ORDER BY (symbol);

CREATE TABLE IF NOT EXISTS `okx`.`feed_status`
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

-- Ops parity with hip3/deribit. The JSONL byte cursor remains authoritative;
-- these tables mirror projector progress and durable poison accounting.
CREATE TABLE IF NOT EXISTS `okx`.`journal_checkpoints`
(
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    event_id String,
    updated_at_ms UInt64
)
ENGINE = ReplacingMergeTree(updated_at_ms)
ORDER BY stream;

CREATE TABLE IF NOT EXISTS `okx`.`journal_dead_letters`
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
