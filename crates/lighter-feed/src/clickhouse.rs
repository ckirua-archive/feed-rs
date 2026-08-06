//! ClickHouse JSONEachRow projection for the `lighter` database. Shared HTTP
//! helpers live in `feed_clickhouse`; this module owns schema.sql parity and
//! row shapes, mirroring the kraken projection.

pub use feed_clickhouse::ReplayCheckpoint;

use lighter_types::{FeedEvent, JournalRecord, RegistrySnapshot, Symbol, WsConnectionStatus};
use serde::Serialize;
use std::collections::BTreeMap;
use thiserror::Error;

pub const DEFAULT_DATABASE: &str = "lighter";
pub const DEFAULT_TABLE: &str = "feed_events";
pub const INSTRUMENTS_TABLE: &str = "instruments";
pub const TRADES_TABLE: &str = "trades";
pub const BOOK_SNAPSHOTS_TABLE: &str = "book_snapshots";
pub const FEED_STATUS_TABLE: &str = "feed_status";
pub const JOURNAL_CHECKPOINTS_TABLE: &str = "journal_checkpoints";
pub const JOURNAL_DEAD_LETTERS_TABLE: &str = "journal_dead_letters";
/// Stable stream name for this venue's single journal cursor.
pub const JOURNAL_STREAM: &str = "lighter-feed";

const INSERT_TABLES: [&str; 7] = [
    DEFAULT_TABLE,
    INSTRUMENTS_TABLE,
    TRADES_TABLE,
    BOOK_SNAPSHOTS_TABLE,
    FEED_STATUS_TABLE,
    JOURNAL_CHECKPOINTS_TABLE,
    JOURNAL_DEAD_LETTERS_TABLE,
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClickHouseConfig {
    pub endpoint: String,
    pub database: String,
    pub table: String,
}

impl ClickHouseConfig {
    pub fn new(endpoint: impl Into<String>, database: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into().trim_end_matches('/').to_owned(),
            database: database.into(),
            table: table.into(),
        }
    }
    pub fn lighter(endpoint: impl Into<String>) -> Self {
        Self::new(endpoint, DEFAULT_DATABASE, DEFAULT_TABLE)
    }
    pub fn insert_url(&self) -> String { self.build_insert_url(&self.table) }
    /// Rejecting unknown names keeps journal-derived table routing from ever
    /// becoming part of the SQL query.
    pub fn insert_url_for(&self, table: &str) -> Result<String, ClickHouseError> {
        if !INSERT_TABLES.contains(&table) {
            return Err(ClickHouseError::UnknownTable(table.to_owned()));
        }
        Ok(self.build_insert_url(table))
    }
    pub fn instruments_insert_url(&self) -> String { self.build_insert_url(INSTRUMENTS_TABLE) }
    fn build_insert_url(&self, table: &str) -> String {
        let query = format!("INSERT INTO {} FORMAT JSONEachRow", quote_identifier(table));
        format!(
            "{}/?database={}&query={}",
            self.endpoint,
            percent_encode(&self.database),
            percent_encode(&query)
        )
    }
}

#[derive(Debug, Error)]
pub enum ClickHouseError {
    #[error("ClickHouse JSONEachRow encoding failed: {0}")]
    Encode(#[from] serde_json::Error),
    #[error("unknown Lighter ClickHouse insert table: {0}")]
    UnknownTable(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectionRow {
    pub table: &'static str,
    pub row: String,
}

#[derive(Debug, Serialize)]
struct FeedEventRow<'a> {
    sequence: u64,
    /// Stable identity `journal-seq-<sequence>`; the ReplacingMergeTree key.
    event_id: String,
    timestamp_ms: u64,
    timestamp: String,
    symbol: &'a str,
    event: &'static str,
    /// Normalized event kept as JSON text for forwards-compatible schemas.
    payload: String,
}

#[derive(Debug, Serialize)]
struct InstrumentRow<'a> {
    symbol_id: u64,
    market_id: u16,
    market_kind: String,
    symbol: &'a str,
    size_decimals: u8,
    price_decimals: u8,
    min_base_amount: &'a str,
    min_quote_amount: &'a str,
    active: u8,
    observed_at_ms: u64,
    metadata_json: String,
}

#[derive(Debug, Serialize)]
struct TradeRow<'a> {
    event_id: String,
    source_event_id: &'a str,
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    symbol: &'a str,
    trade_id: &'a str,
    price: String,
    quantity: String,
    side: &'a str,
}

#[derive(Debug, Serialize)]
struct BookSnapshotRow<'a> {
    event_id: &'a str,
    source_event_id: &'a str,
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    symbol: &'a str,
    sequence: Option<u64>,
    book_kind: &'static str,
    bids_json: String,
    asks_json: String,
}

#[derive(Debug, Serialize)]
struct FeedStatusRow<'a> {
    event_id: &'a str,
    source_event_id: &'a str,
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    symbol: &'a str,
    status: &'static str,
    detail: &'a str,
}

pub fn project_instrument(symbol: &Symbol, observed_at_ms: u64) -> Result<ProjectionRow, ClickHouseError> {
    let metadata_json = serde_json::to_string(symbol)?;
    let row = InstrumentRow {
        symbol_id: symbol.id.value(),
        market_id: symbol.market_id,
        market_kind: symbol.key.kind.to_string(),
        symbol: symbol.symbol(),
        size_decimals: symbol.size_decimals,
        price_decimals: symbol.price_decimals,
        min_base_amount: symbol.min_base_amount.as_deref().unwrap_or_default(),
        min_quote_amount: symbol.min_quote_amount.as_deref().unwrap_or_default(),
        active: u8::from(symbol.active),
        observed_at_ms,
        metadata_json,
    };
    Ok(ProjectionRow { table: INSTRUMENTS_TABLE, row: serde_json::to_string(&row)? })
}

pub fn encode_instruments_json_each_rows(
    snapshot: &RegistrySnapshot,
    observed_at_ms: u64,
) -> Result<String, ClickHouseError> {
    let mut output = String::new();
    for symbol in &snapshot.symbols {
        output.push_str(&project_instrument(symbol, observed_at_ms)?.row);
        output.push('\n');
    }
    Ok(output)
}

/// Project one journal record into the stable `feed_events` JSONEachRow shape.
pub fn project_event(record: &JournalRecord) -> Result<ProjectionRow, ClickHouseError> {
    let event = &record.event;
    let event_name = match event {
        FeedEvent::SymbolsSnapshot { .. } => "symbols_snapshot",
        FeedEvent::SymbolsDiff { .. } => "symbols_diff",
        FeedEvent::Trades(_) => "trades",
        FeedEvent::BookUpdate(_) => "book_update",
        FeedEvent::WsStatus(_) => "ws_status",
        FeedEvent::Heartbeat(_) => "heartbeat",
    };
    let payload = serde_json::to_string(event)?;
    let row = FeedEventRow {
        sequence: record.sequence,
        event_id: event_id(record.sequence),
        timestamp_ms: event.timestamp_ms(),
        timestamp: timestamp_rfc3339(event.timestamp_ms()),
        symbol: event.symbol(),
        event: event_name,
        payload,
    };
    Ok(ProjectionRow { table: DEFAULT_TABLE, row: serde_json::to_string(&row)? })
}

/// Project one journal record into zero-or-more query-oriented typed rows.
/// Registry events deliberately remain raw-only.
pub fn project_typed_event(record: &JournalRecord, source_event_id: &str) -> Vec<ProjectionRow> {
    match &record.event {
        FeedEvent::SymbolsSnapshot { .. } | FeedEvent::SymbolsDiff { .. } => Vec::new(),
        FeedEvent::Trades(update) => update
            .trades
            .iter()
            .enumerate()
            .map(|(index, trade)| {
                let row = TradeRow {
                    event_id: format!("{source_event_id}:trade:{index}"),
                    source_event_id,
                    received_at_ms: update.received_at_ms,
                    exchange_ts_ms: trade.exchange_ts_ms.or(update.exchange_ts_ms),
                    symbol: &update.market.symbol,
                    trade_id: trade.trade_id.as_deref().unwrap_or_default(),
                    price: trade.price.to_string(),
                    quantity: trade.quantity.to_string(),
                    side: trade.side.as_deref().unwrap_or_default(),
                };
                ProjectionRow {
                    table: TRADES_TABLE,
                    row: serde_json::to_string(&row).expect("serializing a trade row cannot fail"),
                }
            })
            .collect(),
        FeedEvent::BookUpdate(update) => {
            let row = BookSnapshotRow {
                event_id: source_event_id,
                source_event_id,
                received_at_ms: update.received_at_ms,
                exchange_ts_ms: update.exchange_ts_ms,
                symbol: &update.market.symbol,
                sequence: update.sequence,
                book_kind: "top_of_book",
                bids_json: serde_json::to_string(&update.bids).expect("serializing book levels cannot fail"),
                asks_json: serde_json::to_string(&update.asks).expect("serializing book levels cannot fail"),
            };
            vec![ProjectionRow {
                table: BOOK_SNAPSHOTS_TABLE,
                row: serde_json::to_string(&row).expect("serializing a book row cannot fail"),
            }]
        }
        FeedEvent::WsStatus(status) => vec![feed_status_row(
            source_event_id,
            status.received_at_ms,
            None,
            ws_status_name(status.status),
            status.detail.as_deref().unwrap_or_default(),
        )],
        FeedEvent::Heartbeat(heartbeat) => vec![feed_status_row(
            source_event_id,
            heartbeat.received_at_ms,
            heartbeat.exchange_ts_ms,
            "heartbeat",
            "",
        )],
    }
}

/// Encodes one journal record as one newline-terminated JSONEachRow line.
pub fn encode_json_each_row(record: &JournalRecord) -> Result<String, ClickHouseError> {
    Ok(project_event(record)?.row + "\n")
}

/// Encode raw and typed rows grouped by their static ClickHouse table names.
/// The `feed_events` entry is present even for an empty input.
pub fn encode_table_json_each_rows(
    records: &[JournalRecord],
) -> Result<BTreeMap<&'static str, String>, ClickHouseError> {
    let mut tables = BTreeMap::new();
    tables.insert(DEFAULT_TABLE, String::new());
    for record in records {
        tables
            .get_mut(DEFAULT_TABLE)
            .expect("feed_events table initialized")
            .push_str(&encode_json_each_row(record)?);
        let source_event_id = event_id(record.sequence);
        for projection in project_typed_event(record, &source_event_id) {
            let output = tables.entry(projection.table).or_default();
            output.push_str(&projection.row);
            output.push('\n');
        }
    }
    Ok(tables)
}

fn feed_status_row(
    source_event_id: &str,
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    status: &'static str,
    detail: &str,
) -> ProjectionRow {
    let row = FeedStatusRow {
        event_id: source_event_id,
        source_event_id,
        received_at_ms,
        exchange_ts_ms,
        symbol: "",
        status,
        detail,
    };
    ProjectionRow {
        table: FEED_STATUS_TABLE,
        row: serde_json::to_string(&row).expect("serializing a feed-status row cannot fail"),
    }
}

/// Encode a ClickHouse mirror of the file-backed projection cursor.
pub fn encode_checkpoint_json_each_row(checkpoint: &ReplayCheckpoint) -> Result<String, ClickHouseError> {
    Ok(serde_json::to_string(checkpoint)?)
}

pub fn projection_checkpoint(offset: u64, event_id: impl Into<String>, updated_at_ms: u64) -> ReplayCheckpoint {
    ReplayCheckpoint {
        stream: JOURNAL_STREAM.to_owned(),
        day: 0,
        offset,
        event_id: event_id.into(),
        updated_at_ms,
    }
}

/// Encode a durable poison/failure row for ops visibility. The file cursor
/// remains authoritative; dead letters record permanent attempt exhaustion.
pub fn encode_dead_letter_json_each_row(
    offset: u64,
    event_id: impl Into<String>,
    error: impl Into<String>,
    payload: impl Into<String>,
    failed_at_ms: u64,
) -> Result<String, ClickHouseError> {
    #[derive(Serialize)]
    struct DeadLetterRow {
        event_id: String,
        stream: &'static str,
        day: u32,
        offset: u64,
        error: String,
        payload: String,
        failed_at_ms: u64,
    }
    Ok(serde_json::to_string(&DeadLetterRow {
        event_id: event_id.into(),
        stream: JOURNAL_STREAM,
        day: 0,
        offset,
        error: error.into(),
        payload: payload.into(),
        failed_at_ms,
    })?)
}

fn ws_status_name(status: WsConnectionStatus) -> &'static str {
    match status {
        WsConnectionStatus::Connecting => "connecting",
        WsConnectionStatus::Connected => "connected",
        WsConnectionStatus::Disconnected => "disconnected",
        WsConnectionStatus::Failed => "failed",
    }
}

fn event_id(sequence: u64) -> String { format!("journal-seq-{sequence}") }

fn quote_identifier(value: &str) -> String { format!("`{}`", value.replace('`', "``")) }

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push('%');
            encoded.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            encoded.push(char::from(b"0123456789ABCDEF"[(byte & 0x0f) as usize]));
        }
    }
    encoded
}

/// Format Unix milliseconds as a deterministic RFC-3339 UTC timestamp.
fn timestamp_rfc3339(timestamp_ms: u64) -> String {
    let seconds = timestamp_ms / 1_000;
    let millis = timestamp_ms % 1_000;
    let days = seconds / 86_400;
    let day_seconds = seconds % 86_400;
    let (year, month, day) = civil_from_days(days as i64);
    let hour = day_seconds / 3_600;
    let minute = (day_seconds % 3_600) / 60;
    let second = day_seconds % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

// Howard Hinnant's proleptic-Gregorian conversion, with Unix epoch day 0.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    (y + if m <= 2 { 1 } else { 0 }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lighter_types::{
        BookLevel, BookUpdate, FeedEvent, FixedPoint, Heartbeat, MarketKey, MetadataSymbol,
        SymbolRegistry, TradeRecord, TradeUpdate, WsStatus,
    };

    fn trades_record() -> JournalRecord {
        JournalRecord::new(
            42,
            FeedEvent::Trades(TradeUpdate {
                market: MarketKey::perp("ETH"),
                trades: vec![TradeRecord {
                    trade_id: Some("16164557907".to_owned()),
                    price: FixedPoint::parse("2181.83").unwrap(),
                    quantity: FixedPoint::parse("0.1336").unwrap(),
                    side: Some("sell".to_owned()),
                    exchange_ts_ms: Some(1_773_854_156_654),
                }],
                exchange_ts_ms: Some(1_773_854_156_654),
                received_at_ms: 1_773_854_157_000,
            }),
        )
    }

    fn book_record() -> JournalRecord {
        JournalRecord::new(
            43,
            FeedEvent::BookUpdate(BookUpdate {
                market: MarketKey::perp("ETH"),
                bids: vec![BookLevel {
                    price: FixedPoint::parse("2064.30").unwrap(),
                    quantity: FixedPoint::parse("1.0392").unwrap(),
                }],
                asks: vec![BookLevel {
                    price: FixedPoint::parse("2064.48").unwrap(),
                    quantity: FixedPoint::parse("0.4950").unwrap(),
                }],
                sequence: Some(9_182_249_734),
                exchange_ts_ms: Some(1_774_883_844_933),
                received_at_ms: 1_774_883_845_000,
            }),
        )
    }

    fn json(row: &str) -> serde_json::Value { serde_json::from_str(row).unwrap() }

    #[test]
    fn raw_projection_is_one_safe_json_line() {
        let line = encode_json_each_row(&trades_record()).unwrap();
        assert!(line.ends_with('\n'));
        let value = json(&line);
        assert_eq!(value["sequence"], 42);
        assert_eq!(value["event_id"], "journal-seq-42");
        assert_eq!(value["event"], "trades");
        assert_eq!(value["symbol"], "ETH");
        assert!(value["payload"].as_str().unwrap().contains("2181.83"));
    }

    #[test]
    fn typed_projection_routes_and_preserves_identities() {
        let trades = project_typed_event(&trades_record(), "journal-seq-42");
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].table, TRADES_TABLE);
        let value = json(&trades[0].row);
        assert_eq!(value["event_id"], "journal-seq-42:trade:0");
        assert_eq!(value["source_event_id"], "journal-seq-42");
        assert_eq!(value["price"], "2181.83");
        assert_eq!(value["quantity"], "0.1336");
        assert_eq!(value["side"], "sell");

        let book = project_typed_event(&book_record(), "journal-seq-43");
        assert_eq!(book.len(), 1);
        assert_eq!(book[0].table, BOOK_SNAPSHOTS_TABLE);
        let value = json(&book[0].row);
        assert_eq!(value["book_kind"], "top_of_book");
        assert_eq!(value["sequence"], 9_182_249_734u64);
        assert!(value["bids_json"].as_str().unwrap().contains("2064.30"));

        let status = project_typed_event(
            &JournalRecord::new(
                44,
                FeedEvent::WsStatus(WsStatus {
                    status: lighter_types::WsConnectionStatus::Disconnected,
                    received_at_ms: 7,
                    detail: Some("socket closed".to_owned()),
                }),
            ),
            "journal-seq-44",
        );
        assert_eq!(status[0].table, FEED_STATUS_TABLE);
        assert_eq!(json(&status[0].row)["status"], "disconnected");

        let heartbeat = project_typed_event(
            &JournalRecord::new(
                45,
                FeedEvent::Heartbeat(Heartbeat { received_at_ms: 8, exchange_ts_ms: Some(6) }),
            ),
            "journal-seq-45",
        );
        assert_eq!(json(&heartbeat[0].row)["status"], "heartbeat");
    }

    #[test]
    fn grouped_projection_always_has_raw_rows() {
        let records = [trades_record(), book_record()];
        let first = encode_table_json_each_rows(&records).unwrap();
        let replay = encode_table_json_each_rows(&records).unwrap();
        assert_eq!(first, replay);
        assert_eq!(first[DEFAULT_TABLE].lines().count(), 2);
        assert_eq!(first[TRADES_TABLE].lines().count(), 1);
        assert_eq!(first[BOOK_SNAPSHOTS_TABLE].lines().count(), 1);
        let empty = encode_table_json_each_rows(&[]).unwrap();
        assert_eq!(empty.get(DEFAULT_TABLE).map(String::as_str), Some(""));
    }

    #[test]
    fn config_targets_lighter_database_and_escapes_query() {
        let config = ClickHouseConfig::lighter("http://127.0.0.1:8123/");
        assert_eq!(config.database, "lighter");
        let url = config.insert_url();
        assert!(url.starts_with("http://127.0.0.1:8123/?database=lighter&query="));
        assert!(url.contains("INSERT%20INTO%20%60feed_events%60%20FORMAT%20JSONEachRow"));
        for table in INSERT_TABLES {
            assert!(config.insert_url_for(table).is_ok());
        }
        assert!(matches!(
            config.insert_url_for("feed_events FORMAT Null;"),
            Err(ClickHouseError::UnknownTable(_))
        ));
    }

    #[test]
    fn instruments_projection_carries_market_id() {
        let snapshot = SymbolRegistry::from_metadata(vec![MetadataSymbol {
            size_decimals: 4,
            price_decimals: 2,
            min_base_amount: Some("0.005".to_owned()),
            ..MetadataSymbol::perp("ETH", 0)
        }])
        .unwrap()
        .snapshot();
        let body = encode_instruments_json_each_rows(&snapshot, 1_700_000_000_123).unwrap();
        assert_eq!(body.lines().count(), 1);
        let value = json(body.lines().next().unwrap());
        assert_eq!(value["market_id"], 0);
        assert_eq!(value["market_kind"], "perp");
        assert_eq!(value["symbol"], "ETH");
        assert_eq!(value["size_decimals"], 4);
        assert_eq!(value["min_base_amount"], "0.005");
        assert_eq!(value["active"], 1);
        assert_eq!(value["observed_at_ms"], 1_700_000_000_123u64);
    }

    #[test]
    fn ops_rows_encode_stable_shapes() {
        let checkpoint = projection_checkpoint(42, "journal-seq-7", 1_700_000_000_000);
        let value = json(&encode_checkpoint_json_each_row(&checkpoint).unwrap());
        assert_eq!(value["stream"], "lighter-feed");
        assert_eq!(value["offset"], 42);
        let dead = encode_dead_letter_json_each_row(42, "journal-seq-7", "transport failed", "", 1).unwrap();
        let value = json(&dead);
        assert_eq!(value["stream"], "lighter-feed");
        assert_eq!(value["error"], "transport failed");
    }

    #[test]
    fn schema_matches_projection_contract() {
        let schema = include_str!("../schema.sql");
        assert!(schema.contains("CREATE DATABASE IF NOT EXISTS `lighter`"));
        assert!(schema.contains("event_id String DEFAULT concat('journal-seq-', toString(sequence))"));
        assert!(schema.contains("ENGINE = ReplacingMergeTree()"));
        for table in [TRADES_TABLE, BOOK_SNAPSHOTS_TABLE, FEED_STATUS_TABLE, INSTRUMENTS_TABLE, JOURNAL_CHECKPOINTS_TABLE, JOURNAL_DEAD_LETTERS_TABLE] {
            assert!(schema.contains(&format!("CREATE TABLE IF NOT EXISTS `lighter`.`{table}`")), "missing {table}");
        }
        assert!(schema.contains("TTL timestamp + INTERVAL 365 DAY"));
        assert!(schema.contains("TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY"));
        assert!(schema.contains("TTL toDateTime(received_at_ms / 1000) + INTERVAL 90 DAY"));
        assert!(schema.contains("TTL toDateTime(received_at_ms / 1000) + INTERVAL 30 DAY"));
        assert!(schema.contains("ENGINE = ReplacingMergeTree(observed_at_ms)"));
        assert!(schema.contains("ENGINE = ReplacingMergeTree(updated_at_ms)"));
    }
}
