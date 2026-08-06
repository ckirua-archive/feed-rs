#![forbid(unsafe_code)]

// Shared HTTP/insert helpers live in `feed_clickhouse`; this crate keeps
// kraken_eu schema + row projection.
pub use feed_clickhouse::{preview_error_body, ReplayCheckpoint};

use kraken_journal::JournalRecord;
use kraken_types::{FeedEvent, RegistrySnapshot, Symbol, WsConnectionStatus};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

pub const DEFAULT_DATABASE: &str = "kraken_eu";
pub const DEFAULT_TABLE: &str = "feed_events";
pub const INSTRUMENTS_TABLE: &str = "instruments";
pub const TRADES_TABLE: &str = "trades";
pub const BOOK_SNAPSHOTS_TABLE: &str = "book_snapshots";
pub const FEED_STATUS_TABLE: &str = "feed_status";
pub const JOURNAL_CHECKPOINTS_TABLE: &str = "journal_checkpoints";
pub const JOURNAL_DEAD_LETTERS_TABLE: &str = "journal_dead_letters";
/// Stable stream name used for Kraken's single JSONL/file journal cursor.
pub const JOURNAL_STREAM: &str = "kraken-feed";
const INSERT_TABLES: [&str; 7] = [
    DEFAULT_TABLE,
    INSTRUMENTS_TABLE,
    TRADES_TABLE,
    BOOK_SNAPSHOTS_TABLE,
    FEED_STATUS_TABLE,
    JOURNAL_CHECKPOINTS_TABLE,
    JOURNAL_DEAD_LETTERS_TABLE,
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClickHouseConfig {
    pub endpoint: String,
    pub database: String,
    pub table: String,
}

impl ClickHouseConfig {
    pub fn new(
        endpoint: impl Into<String>,
        database: impl Into<String>,
        table: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into().trim_end_matches('/').to_owned(),
            database: database.into(),
            table: table.into(),
        }
    }

    pub fn kraken_eu(endpoint: impl Into<String>) -> Self {
        Self::new(endpoint, DEFAULT_DATABASE, DEFAULT_TABLE)
    }

    /// Build a URL with all query components percent-encoded. This keeps a
    /// table/database name from changing the INSERT query.
    pub fn insert_url(&self) -> String {
        self.build_insert_url(&self.table)
    }

    /// Build an INSERT URL for one of Kraken's static raw or typed tables.
    ///
    /// Rejecting unknown names keeps journal-derived table routing from ever
    /// becoming part of the SQL query.
    pub fn insert_url_for(&self, table: &str) -> Result<String, ClickHouseError> {
        if !INSERT_TABLES.contains(&table) {
            return Err(ClickHouseError::UnknownTable(table.to_owned()));
        }
        Ok(self.build_insert_url(table))
    }

    /// Build the INSERT URL for the durable registry metadata table.
    pub fn instruments_insert_url(&self) -> String {
        self.build_insert_url(INSTRUMENTS_TABLE)
    }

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
    #[error("unknown Kraken ClickHouse insert table: {0}")]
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
    /// Stable identity for this journal record: `journal-seq-<sequence>`.
    ///
    /// ClickHouse uses this as the `ReplacingMergeTree` key, so retrying a
    /// journal batch is at-least-once safe once background merges complete.
    /// Journal sequences that predate monotonic allocation may still collide.
    event_id: String,
    timestamp_ms: u64,
    /// ISO-8601 UTC is accepted by ClickHouse DateTime64 JSONEachRow input.
    timestamp: String,
    symbol: &'a str,
    event: &'static str,
    /// Keep the normalized event as JSON text so new event fields remain
    /// forwards-compatible without changing the table schema.
    payload: String,
}

#[derive(Debug, Serialize)]
struct InstrumentRow<'a> {
    symbol_id: u64,
    market_kind: String,
    symbol: &'a str,
    instrument_type: &'a str,
    category: &'a str,
    base: &'a str,
    quote: String,
    wsname: &'a str,
    tradeable: u8,
    is_expired: u8,
    online: u8,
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

/// Project one registry symbol into the stable `instruments` JSONEachRow shape.
pub fn project_instrument(
    symbol: &Symbol,
    observed_at_ms: u64,
) -> Result<ProjectionRow, ClickHouseError> {
    let metadata_json = serde_json::to_string(symbol)?;
    let row = InstrumentRow {
        symbol_id: symbol.id.value(),
        market_kind: symbol.key.kind.to_string(),
        symbol: symbol.symbol(),
        instrument_type: &symbol.instrument_type,
        category: symbol.category.as_deref().unwrap_or_default(),
        base: symbol.base.as_deref().unwrap_or_default(),
        quote: symbol
            .quote
            .map(|quote| quote.to_string())
            .unwrap_or_default(),
        wsname: symbol.wsname.as_deref().unwrap_or_default(),
        tradeable: u8::from(symbol.tradeable),
        is_expired: u8::from(symbol.is_expired),
        online: u8::from(symbol.online),
        observed_at_ms,
        metadata_json,
    };
    Ok(ProjectionRow {
        table: INSTRUMENTS_TABLE,
        row: serde_json::to_string(&row)?,
    })
}

/// Project every symbol in a registry snapshot in snapshot order.
pub fn project_instruments(
    snapshot: &RegistrySnapshot,
    observed_at_ms: u64,
) -> Result<Vec<ProjectionRow>, ClickHouseError> {
    snapshot
        .symbols
        .iter()
        .map(|symbol| project_instrument(symbol, observed_at_ms))
        .collect()
}

/// Encode one registry symbol as one newline-terminated JSONEachRow line.
pub fn encode_instrument_json_each_row(
    symbol: &Symbol,
    observed_at_ms: u64,
) -> Result<String, ClickHouseError> {
    Ok(project_instrument(symbol, observed_at_ms)?.row + "\n")
}

/// Encode all registry symbols as newline-terminated JSONEachRow lines.
pub fn encode_instruments_json_each_rows(
    snapshot: &RegistrySnapshot,
    observed_at_ms: u64,
) -> Result<String, ClickHouseError> {
    let mut output = String::new();
    for symbol in &snapshot.symbols {
        output.push_str(&encode_instrument_json_each_row(symbol, observed_at_ms)?);
    }
    Ok(output)
}

/// Project one journal record into the stable `feed_events` JSONEachRow shape.
#[allow(unreachable_patterns)]
pub fn project_event(record: &JournalRecord) -> Result<ProjectionRow, ClickHouseError> {
    let event = &record.event;
    let event_name = match event {
        FeedEvent::Trade { .. } => "trade",
        FeedEvent::Book { .. } => "book",
        FeedEvent::SymbolsSnapshot { .. } => "symbols_snapshot",
        FeedEvent::SymbolsDiff { .. } => "symbols_diff",
        FeedEvent::Trades(_) => "trades",
        FeedEvent::BookUpdate(_) => "book_update",
        FeedEvent::WsStatus(_) => "ws_status",
        FeedEvent::Heartbeat(_) => "heartbeat",
        _ => "unknown",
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
    Ok(ProjectionRow {
        table: DEFAULT_TABLE,
        row: serde_json::to_string(&row)?,
    })
}

/// Project one journal record into zero-or-more query-oriented typed rows.
///
/// Registry events deliberately remain raw-only. `source_event_id` must be the
/// deterministic identity of the raw `feed_events` row for `record`.
#[allow(unreachable_patterns)]
pub fn project_typed_event(record: &JournalRecord, source_event_id: &str) -> Vec<ProjectionRow> {
    match &record.event {
        FeedEvent::Trade {
            symbol,
            price,
            quantity,
            timestamp_ms,
        } => vec![trade_row(
            source_event_id,
            0,
            *timestamp_ms,
            Some(*timestamp_ms),
            symbol,
            "",
            price.to_string(),
            quantity.to_string(),
            "",
        )],
        FeedEvent::Book {
            symbol,
            bids,
            asks,
            timestamp_ms,
        } => vec![book_row(
            source_event_id,
            *timestamp_ms,
            Some(*timestamp_ms),
            symbol,
            None,
            "snapshot",
            legacy_levels_json(bids),
            legacy_levels_json(asks),
        )],
        FeedEvent::SymbolsSnapshot { .. } | FeedEvent::SymbolsDiff { .. } => Vec::new(),
        FeedEvent::Trades(update) => update
            .trades
            .iter()
            .enumerate()
            .map(|(index, trade)| {
                trade_row(
                    source_event_id,
                    index,
                    update.received_at_ms,
                    trade.exchange_ts_ms.or(update.exchange_ts_ms),
                    &update.market.symbol,
                    trade.trade_id.as_deref().unwrap_or_default(),
                    trade.price.to_string(),
                    trade.quantity.to_string(),
                    trade.side.as_deref().unwrap_or_default(),
                )
            })
            .collect(),
        FeedEvent::BookUpdate(update) => vec![book_row(
            source_event_id,
            update.received_at_ms,
            update.exchange_ts_ms,
            &update.market.symbol,
            update.sequence,
            "update",
            exact_levels_json(&update.bids),
            exact_levels_json(&update.asks),
        )],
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
        _ => Vec::new(),
    }
}

/// Encodes one journal record as one newline-terminated JSONEachRow line.
pub fn encode_json_each_row(record: &JournalRecord) -> Result<String, ClickHouseError> {
    Ok(project_event(record)?.row + "\n")
}

/// Encodes multiple records without adding an extra blank line.
pub fn encode_json_each_rows(records: &[JournalRecord]) -> Result<String, ClickHouseError> {
    let mut output = String::new();
    for record in records {
        output.push_str(&encode_json_each_row(record)?);
    }
    Ok(output)
}

/// Encode raw and typed rows grouped by their static ClickHouse table names.
///
/// The `feed_events` entry is present even for an empty input. For every input
/// record it contains exactly one row; registry events add no typed rows.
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

fn trade_row(
    source_event_id: &str,
    index: usize,
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    symbol: &str,
    trade_id: &str,
    price: String,
    quantity: String,
    side: &str,
) -> ProjectionRow {
    let row = TradeRow {
        event_id: format!("{source_event_id}:trade:{index}"),
        source_event_id,
        received_at_ms,
        exchange_ts_ms,
        symbol,
        trade_id,
        price,
        quantity,
        side,
    };
    ProjectionRow {
        table: TRADES_TABLE,
        row: serde_json::to_string(&row).expect("serializing a trade row cannot fail"),
    }
}

fn book_row(
    source_event_id: &str,
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    symbol: &str,
    sequence: Option<u64>,
    book_kind: &'static str,
    bids_json: String,
    asks_json: String,
) -> ProjectionRow {
    let row = BookSnapshotRow {
        event_id: source_event_id,
        source_event_id,
        received_at_ms,
        exchange_ts_ms,
        symbol,
        sequence,
        book_kind,
        bids_json,
        asks_json,
    };
    ProjectionRow {
        table: BOOK_SNAPSHOTS_TABLE,
        row: serde_json::to_string(&row).expect("serializing a book row cannot fail"),
    }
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
pub fn encode_checkpoint_json_each_row(
    checkpoint: &ReplayCheckpoint,
) -> Result<String, ClickHouseError> {
    Ok(serde_json::to_string(checkpoint)?)
}

/// Build the ops-table checkpoint that mirrors a durable byte cursor advance.
pub fn projection_checkpoint(
    offset: u64,
    event_id: impl Into<String>,
    updated_at_ms: u64,
) -> ReplayCheckpoint {
    ReplayCheckpoint {
        stream: JOURNAL_STREAM.to_owned(),
        day: 0,
        offset,
        event_id: event_id.into(),
        updated_at_ms,
    }
}

/// Encode a durable poison/failure row for ops visibility.
///
/// Kraken's projector keeps the file cursor authoritative and retries failed
/// batches; dead letters record permanent attempt exhaustion without skipping.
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

fn legacy_levels_json(levels: &[(f64, f64)]) -> String {
    serde_json::to_string(levels).expect("serializing legacy book levels cannot fail")
}

fn exact_levels_json(levels: &[kraken_types::BookLevel]) -> String {
    serde_json::to_string(levels).expect("serializing exact book levels cannot fail")
}

fn ws_status_name(status: WsConnectionStatus) -> &'static str {
    match status {
        WsConnectionStatus::Connecting => "connecting",
        WsConnectionStatus::Connected => "connected",
        WsConnectionStatus::Disconnected => "disconnected",
        WsConnectionStatus::Failed => "failed",
    }
}

/// Build the durable identity used by the `feed_events` projection.
///
/// The `journal-seq-` prefix makes the source explicit while the decimal
/// sequence preserves a deterministic, lossless representation of the journal
/// position.
fn event_id(sequence: u64) -> String {
    format!("journal-seq-{sequence}")
}

fn quote_identifier(value: &str) -> String {
    format!("`{}`", value.replace('`', "``"))
}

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
    use kraken_types::{
        BookLevel, BookUpdate, FeedEvent, FixedPoint, Heartbeat, MarketKey, MetadataSymbol,
        RegistryDiff, RegistrySnapshot, SymbolRegistry, TradeRecord, TradeUpdate, WsStatus,
    };

    fn trade() -> JournalRecord {
        JournalRecord::new(
            42,
            FeedEvent::Trade {
                symbol: "PF_XBTUSD\"\\\n".to_owned(),
                price: 100.25,
                quantity: 2.0,
                timestamp_ms: 1_700_000_000_123,
            },
        )
    }

    fn json(row: &ProjectionRow) -> serde_json::Value {
        serde_json::from_str(&row.row).expect("projection must be valid JSONEachRow")
    }

    fn every_event_variant() -> Vec<JournalRecord> {
        vec![
            trade(),
            JournalRecord::new(
                43,
                FeedEvent::Book {
                    symbol: "PF_XBTUSD".to_owned(),
                    bids: vec![(100.25, 3.5)],
                    asks: vec![(100.5, 4.0)],
                    timestamp_ms: 1_700_000_000_124,
                },
            ),
            JournalRecord::new(
                44,
                FeedEvent::SymbolsSnapshot {
                    snapshot: RegistrySnapshot::default(),
                    received_at_ms: 1_700_000_000_125,
                },
            ),
            JournalRecord::new(
                45,
                FeedEvent::SymbolsDiff {
                    diff: RegistryDiff::default(),
                    received_at_ms: 1_700_000_000_126,
                },
            ),
            JournalRecord::new(
                46,
                FeedEvent::Trades(TradeUpdate {
                    market: MarketKey::future("PF_ETHUSD"),
                    trades: vec![
                        TradeRecord {
                            trade_id: None,
                            price: FixedPoint::new(9_007_199_254_740_993, 0),
                            quantity: FixedPoint::new(125, 2),
                            side: None,
                            exchange_ts_ms: None,
                        },
                        TradeRecord {
                            trade_id: Some("trade-2".to_owned()),
                            price: FixedPoint::new(10_025, 2),
                            quantity: FixedPoint::new(300, 2),
                            side: Some("sell".to_owned()),
                            exchange_ts_ms: Some(1_700_000_000_120),
                        },
                    ],
                    exchange_ts_ms: Some(1_700_000_000_119),
                    received_at_ms: 1_700_000_000_127,
                }),
            ),
            JournalRecord::new(
                47,
                FeedEvent::BookUpdate(BookUpdate {
                    market: MarketKey::spot("XBT/EUR"),
                    bids: vec![BookLevel {
                        price: FixedPoint::new(9_007_199_254_740_993, 3),
                        quantity: FixedPoint::new(12_300, 4),
                    }],
                    asks: vec![BookLevel {
                        price: FixedPoint::new(10_100, 2),
                        quantity: FixedPoint::new(25, 1),
                    }],
                    sequence: Some(88),
                    exchange_ts_ms: Some(1_700_000_000_121),
                    received_at_ms: 1_700_000_000_128,
                }),
            ),
            JournalRecord::new(
                48,
                FeedEvent::WsStatus(WsStatus {
                    status: WsConnectionStatus::Disconnected,
                    received_at_ms: 1_700_000_000_129,
                    detail: Some("socket closed".to_owned()),
                }),
            ),
            JournalRecord::new(
                49,
                FeedEvent::Heartbeat(Heartbeat {
                    received_at_ms: 1_700_000_000_130,
                    exchange_ts_ms: Some(1_700_000_000_122),
                }),
            ),
        ]
    }

    #[test]
    fn projection_is_one_safe_json_line() {
        let line = encode_json_each_row(&trade()).unwrap();
        assert!(line.ends_with('\n'));
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["sequence"], 42);
        assert_eq!(value["event_id"], "journal-seq-42");
        assert_eq!(value["event"], "trade");
        assert_eq!(value["symbol"], "PF_XBTUSD\"\\\n");
        assert_eq!(value["timestamp"], "2023-11-14T22:13:20.123Z");
        assert!(value["payload"].as_str().unwrap().contains("\\\""));
    }

    #[test]
    fn typed_projection_exhaustively_covers_feed_event_variants() {
        let records = every_event_variant();
        let raw_event_names = [
            "trade",
            "book",
            "symbols_snapshot",
            "symbols_diff",
            "trades",
            "book_update",
            "ws_status",
            "heartbeat",
        ];
        let typed_tables = [
            vec![TRADES_TABLE],
            vec![BOOK_SNAPSHOTS_TABLE],
            vec![],
            vec![],
            vec![TRADES_TABLE, TRADES_TABLE],
            vec![BOOK_SNAPSHOTS_TABLE],
            vec![FEED_STATUS_TABLE],
            vec![FEED_STATUS_TABLE],
        ];

        for ((record, expected_event), expected_tables) in
            records.iter().zip(raw_event_names).zip(typed_tables)
        {
            let raw = project_event(record).unwrap();
            assert_eq!(raw.table, DEFAULT_TABLE);
            assert_eq!(json(&raw)["event"], expected_event);
            let source_event_id = format!("journal-seq-{}", record.sequence);
            let typed = project_typed_event(record, &source_event_id);
            assert_eq!(
                typed.iter().map(|row| row.table).collect::<Vec<_>>(),
                expected_tables
            );
            for row in &typed {
                assert_eq!(json(row)["source_event_id"], source_event_id);
            }
        }
    }

    #[test]
    fn typed_rows_preserve_values_timestamps_and_deterministic_identities() {
        let records = every_event_variant();

        let legacy_trade = project_typed_event(&records[0], "journal-seq-42");
        let value = json(&legacy_trade[0]);
        assert_eq!(value["event_id"], "journal-seq-42:trade:0");
        assert_eq!(value["source_event_id"], "journal-seq-42");
        assert_eq!(value["received_at_ms"], 1_700_000_000_123u64);
        assert_eq!(value["exchange_ts_ms"], 1_700_000_000_123u64);
        assert_eq!(value["symbol"], "PF_XBTUSD\"\\\n");
        assert_eq!(value["price"], "100.25");
        assert_eq!(value["quantity"], "2");

        let legacy_book = project_typed_event(&records[1], "journal-seq-43");
        let value = json(&legacy_book[0]);
        assert_eq!(value["event_id"], "journal-seq-43");
        assert_eq!(value["book_kind"], "snapshot");
        assert_eq!(value["sequence"], serde_json::Value::Null);
        assert_eq!(value["bids_json"], "[[100.25,3.5]]");
        assert_eq!(value["asks_json"], "[[100.5,4.0]]");

        let trades = project_typed_event(&records[4], "journal-seq-46");
        assert_eq!(trades, project_typed_event(&records[4], "journal-seq-46"));
        assert_eq!(json(&trades[0])["event_id"], "journal-seq-46:trade:0");
        assert_eq!(json(&trades[1])["event_id"], "journal-seq-46:trade:1");
        assert_eq!(json(&trades[0])["source_event_id"], "journal-seq-46");
        assert_eq!(json(&trades[1])["source_event_id"], "journal-seq-46");
        assert_eq!(json(&trades[0])["price"], "9007199254740993");
        assert_eq!(json(&trades[0])["quantity"], "1.25");
        assert_eq!(json(&trades[0])["exchange_ts_ms"], 1_700_000_000_119u64);
        assert_eq!(json(&trades[1])["exchange_ts_ms"], 1_700_000_000_120u64);
        assert_eq!(json(&trades[1])["trade_id"], "trade-2");
        assert_eq!(json(&trades[1])["side"], "sell");

        let book = project_typed_event(&records[5], "journal-seq-47");
        let value = json(&book[0]);
        assert_eq!(value["event_id"], "journal-seq-47");
        assert_eq!(value["source_event_id"], "journal-seq-47");
        assert_eq!(value["received_at_ms"], 1_700_000_000_128u64);
        assert_eq!(value["exchange_ts_ms"], 1_700_000_000_121u64);
        assert_eq!(value["symbol"], "XBT/EUR");
        assert_eq!(value["sequence"], 88);
        assert_eq!(value["book_kind"], "update");
        assert_eq!(
            value["bids_json"],
            r#"[{"price":"9007199254740.993","quantity":"1.2300"}]"#
        );
        assert_eq!(
            value["asks_json"],
            r#"[{"price":"101.00","quantity":"2.5"}]"#
        );

        let status = json(&project_typed_event(&records[6], "journal-seq-48")[0]);
        assert_eq!(status["event_id"], "journal-seq-48");
        assert_eq!(status["status"], "disconnected");
        assert_eq!(status["detail"], "socket closed");
        assert_eq!(status["symbol"], "");
        assert_eq!(status["exchange_ts_ms"], serde_json::Value::Null);

        let heartbeat = json(&project_typed_event(&records[7], "journal-seq-49")[0]);
        assert_eq!(heartbeat["event_id"], "journal-seq-49");
        assert_eq!(heartbeat["source_event_id"], "journal-seq-49");
        assert_eq!(heartbeat["status"], "heartbeat");
        assert_eq!(heartbeat["detail"], "");
        assert_eq!(heartbeat["exchange_ts_ms"], 1_700_000_000_122u64);
    }

    #[test]
    fn grouped_projection_always_has_one_raw_row_and_routes_typed_rows() {
        let records = every_event_variant();
        let first = encode_table_json_each_rows(&records).unwrap();
        let replay = encode_table_json_each_rows(&records).unwrap();
        assert_eq!(first, replay);
        assert_eq!(first[DEFAULT_TABLE].lines().count(), records.len());
        assert_eq!(first[TRADES_TABLE].lines().count(), 3);
        assert_eq!(first[BOOK_SNAPSHOTS_TABLE].lines().count(), 2);
        assert_eq!(first[FEED_STATUS_TABLE].lines().count(), 2);
        assert_eq!(
            first.keys().copied().collect::<Vec<_>>(),
            vec![
                BOOK_SNAPSHOTS_TABLE,
                DEFAULT_TABLE,
                FEED_STATUS_TABLE,
                TRADES_TABLE,
            ]
        );

        let raw_ids = first[DEFAULT_TABLE]
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["event_id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<std::collections::BTreeSet<_>>();
        for table in [TRADES_TABLE, BOOK_SNAPSHOTS_TABLE, FEED_STATUS_TABLE] {
            for line in first[table].lines() {
                let value: serde_json::Value = serde_json::from_str(line).unwrap();
                assert!(raw_ids.contains(value["source_event_id"].as_str().unwrap()));
            }
        }

        let raw_only = encode_table_json_each_rows(&records[2..4]).unwrap();
        assert_eq!(raw_only.len(), 1);
        assert_eq!(raw_only[DEFAULT_TABLE].lines().count(), 2);
        let empty = encode_table_json_each_rows(&[]).unwrap();
        assert_eq!(empty.get(DEFAULT_TABLE).map(String::as_str), Some(""));
    }

    #[test]
    fn config_uses_explicit_database_and_escapes_query() {
        let config = ClickHouseConfig::kraken_eu("http://127.0.0.1:8123/");
        assert_eq!(config.database, DEFAULT_DATABASE);
        let url = config.insert_url();
        assert!(url.starts_with("http://127.0.0.1:8123/?database=kraken_eu&query="));
        assert!(url.contains("INSERT%20INTO%20%60feed_events%60%20FORMAT%20JSONEachRow"));
    }

    #[test]
    fn table_insert_urls_accept_only_static_projection_tables() {
        let config = ClickHouseConfig::kraken_eu("http://127.0.0.1:8123/");
        for table in [
            DEFAULT_TABLE,
            INSTRUMENTS_TABLE,
            BOOK_SNAPSHOTS_TABLE,
            FEED_STATUS_TABLE,
            TRADES_TABLE,
            JOURNAL_CHECKPOINTS_TABLE,
            JOURNAL_DEAD_LETTERS_TABLE,
        ] {
            let url = config.insert_url_for(table).unwrap();
            assert!(url.contains(&format!("INSERT%20INTO%20%60{table}%60")));
        }
        assert!(matches!(
            config.insert_url_for("feed_events FORMAT Null;"),
            Err(ClickHouseError::UnknownTable(table))
                if table == "feed_events FORMAT Null;"
        ));
    }

    #[test]
    fn instruments_projection_has_one_row_per_symbol_and_empty_optionals() {
        let snapshot = SymbolRegistry::from_metadata(vec![
            MetadataSymbol::future("PF_XBTUSD", "perpetual"),
            MetadataSymbol {
                key: MarketKey::spot("X\"BT\\USD"),
                instrument_type: "spot".to_owned(),
                category: None,
                base: None,
                quote: None,
                wsname: None,
                tradeable: false,
                is_expired: true,
                online: false,
            },
        ])
        .unwrap()
        .snapshot();

        let rows = project_instruments(&snapshot, 1_700_000_000_123).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.table == INSTRUMENTS_TABLE));

        let value: serde_json::Value = serde_json::from_str(&rows[1].row).unwrap();
        assert_eq!(value["market_kind"], "spot");
        assert_eq!(value["symbol"], "X\"BT\\USD");
        assert_eq!(value["category"], "");
        assert_eq!(value["base"], "");
        assert_eq!(value["quote"], "");
        assert_eq!(value["wsname"], "");
        assert_eq!(value["tradeable"], 0);
        assert_eq!(value["is_expired"], 1);
        assert_eq!(value["online"], 0);
        assert_eq!(value["observed_at_ms"], 1_700_000_000_123u64);

        let metadata: serde_json::Value =
            serde_json::from_str(value["metadata_json"].as_str().unwrap()).unwrap();
        assert_eq!(metadata["key"]["symbol"], "X\"BT\\USD");
        assert_eq!(
            encode_instruments_json_each_rows(&snapshot, 7)
                .unwrap()
                .lines()
                .count(),
            2
        );
    }

    #[test]
    fn instruments_projection_is_deterministic_and_url_targets_table() {
        let snapshot =
            SymbolRegistry::from_metadata(vec![MetadataSymbol::future("PF_XBTUSD", "perpetual")])
                .unwrap()
                .snapshot();
        let first = encode_instruments_json_each_rows(&snapshot, 99).unwrap();
        let second = encode_instruments_json_each_rows(&snapshot, 99).unwrap();
        assert_eq!(first, second);

        let config = ClickHouseConfig::kraken_eu("http://127.0.0.1:8123/");
        assert!(config
            .instruments_insert_url()
            .contains("INSERT%20INTO%20%60instruments%60%20FORMAT%20JSONEachRow"));
    }

    #[test]
    fn schema_uses_event_id_replacing_key_and_preserves_migration_path() {
        let schema = include_str!("../schema.sql");
        assert!(schema.contains("CREATE DATABASE IF NOT EXISTS `kraken_eu`"));
        assert!(schema.contains("timestamp DateTime64(3, 'UTC')"));
        assert!(schema.contains("symbol LowCardinality(String)"));
        assert!(schema.contains("event LowCardinality(String)"));
        assert!(schema.contains("sequence UInt64"));
        assert!(schema.contains("timestamp_ms UInt64"));
        assert!(schema.contains("payload String"));
        assert!(
            schema.contains("event_id String DEFAULT concat('journal-seq-', toString(sequence))")
        );
        assert!(schema.contains("ENGINE = ReplacingMergeTree()"));
        assert!(schema.contains("ORDER BY (event_id)"));
        assert!(schema.contains("ADD COLUMN IF NOT EXISTS event_id String"));
        assert!(schema
            .contains("Existing installations created with the previous schema remain MergeTree"));
        assert!(schema.contains("Historical rows with"));
        for table in [TRADES_TABLE, BOOK_SNAPSHOTS_TABLE, FEED_STATUS_TABLE] {
            assert!(schema.contains(&format!("CREATE TABLE IF NOT EXISTS `kraken_eu`.`{table}`")));
        }
        assert!(schema.matches("source_event_id String").count() >= 3);
        assert!(schema.matches("ORDER BY (event_id)").count() >= 4);
        assert!(schema.contains("TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY"));
        assert!(schema.contains("TTL toDateTime(received_at_ms / 1000) + INTERVAL 90 DAY"));
        assert!(schema.contains("TTL toDateTime(received_at_ms / 1000) + INTERVAL 30 DAY"));
        assert!(schema.contains("CREATE TABLE IF NOT EXISTS `kraken_eu`.`instruments`"));
        assert!(schema.contains("ENGINE = ReplacingMergeTree(observed_at_ms)"));
        assert!(schema.contains("ORDER BY (symbol_id, symbol)"));
        assert!(schema.contains("CREATE TABLE IF NOT EXISTS `kraken_eu`.`journal_checkpoints`"));
        assert!(schema.contains("CREATE TABLE IF NOT EXISTS `kraken_eu`.`journal_dead_letters`"));
        assert!(schema.contains("ENGINE = ReplacingMergeTree(updated_at_ms)"));
    }

    #[test]
    fn ops_rows_encode_stable_checkpoint_and_dead_letter_shapes() {
        let checkpoint = projection_checkpoint(42, "journal-seq-7", 1_700_000_000_000);
        let encoded = encode_checkpoint_json_each_row(&checkpoint).unwrap();
        let value: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(value["stream"], JOURNAL_STREAM);
        assert_eq!(value["day"], 0);
        assert_eq!(value["offset"], 42);
        assert_eq!(value["event_id"], "journal-seq-7");
        assert_eq!(value["updated_at_ms"], 1_700_000_000_000u64);

        let dead = encode_dead_letter_json_each_row(
            42,
            "journal-seq-7",
            "transport failed",
            "payload-bytes",
            1_700_000_000_001,
        )
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&dead).unwrap();
        assert_eq!(value["stream"], JOURNAL_STREAM);
        assert_eq!(value["offset"], 42);
        assert_eq!(value["error"], "transport failed");
        assert_eq!(value["payload"], "payload-bytes");
    }
}
