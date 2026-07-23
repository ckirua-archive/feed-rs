CREATE DATABASE IF NOT EXISTS `deribit_btc`;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`instruments`
(
    instrument_key String,
    symbol_id UInt64,
    asset_id UInt32,
    market_kind LowCardinality(String),
    instrument_name LowCardinality(String),
    quote LowCardinality(String),
    instrument_id UInt32,
    size_decimals UInt8,
    price_decimals Nullable(UInt8),
    tradeable Bool,
    delisted Bool,
    observed_at_ms UInt64
)
ENGINE = ReplacingMergeTree(observed_at_ms)
ORDER BY instrument_key;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`feed_events`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    source LowCardinality(String),
    market_kind LowCardinality(String),
    instrument_name LowCardinality(String),
    quote LowCardinality(String),
    payload String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (source, received_at_ms, instrument_name, event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 180 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`mids`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    mid Decimal(38, 18)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`asset_contexts`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    mark_price Nullable(Decimal(38, 18)),
    oracle_price Nullable(Decimal(38, 18)),
    funding Nullable(Decimal(38, 18))
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`trades`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    trade_id String,
    price Decimal(38, 18),
    size Decimal(38, 18),
    side LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms, trade_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`book_snapshots`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    sequence UInt64,
    bids_json String,
    asks_json String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms, sequence)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`volatility_indexes`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    index_name LowCardinality(String),
    volatility Decimal(38, 18)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (index_name, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`price_indexes`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    index_name LowCardinality(String),
    price Decimal(38, 18)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (index_name, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`estimated_expiration_prices`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    index_name LowCardinality(String),
    price Decimal(38, 18),
    seconds Int64,
    is_estimated Bool,
    left_ticks Nullable(Decimal(38, 18)),
    total_ticks Nullable(Decimal(38, 18))
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (index_name, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`perpetuals`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    interest Decimal(38, 18),
    index_price Decimal(38, 18)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`instrument_states`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    kind LowCardinality(String),
    currency LowCardinality(String),
    instrument_name LowCardinality(String),
    state LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (kind, currency, instrument_name, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`subscription_events`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    instrument_key String,
    channel LowCardinality(String),
    status LowCardinality(String),
    detail String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (channel, instrument_key, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 180 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`feed_status`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    status LowCardinality(String),
    detail String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY received_at_ms
TTL toDateTime(received_at_ms / 1000) + INTERVAL 180 DAY;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`journal_checkpoints`
(
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    event_id String,
    updated_at_ms UInt64
)
ENGINE = ReplacingMergeTree(updated_at_ms)
ORDER BY stream;

CREATE TABLE IF NOT EXISTS `deribit_btc`.`journal_dead_letters`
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
