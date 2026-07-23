#![forbid(unsafe_code)]

// Shared HTTP/insert helpers live in `feed_clickhouse`; this crate keeps
// kraken_eu schema + row projection.
pub use feed_clickhouse::{preview_error_body, ReplayCheckpoint};


use kraken_journal::JournalRecord;
use kraken_types::{FeedEvent, RegistrySnapshot, Symbol};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_DATABASE: &str = "kraken_eu";
pub const DEFAULT_TABLE: &str = "feed_events";
pub const INSTRUMENTS_TABLE: &str = "instruments";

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

    /// Build a URL with all query components percent-encoded.  This keeps a
    /// table/database name from changing the INSERT query.
    pub fn insert_url(&self) -> String {
        let query = format!("INSERT INTO {} FORMAT JSONEachRow", quote_identifier(&self.table));
        format!(
            "{}/?database={}&query={}",
            self.endpoint,
            percent_encode(&self.database),
            percent_encode(&query)
        )
    }

    /// Build the INSERT URL for the durable registry metadata table.
    pub fn instruments_insert_url(&self) -> String {
        let query = format!(
            "INSERT INTO {} FORMAT JSONEachRow",
            quote_identifier(INSTRUMENTS_TABLE)
        );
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
    format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
    )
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
    use kraken_types::{FeedEvent, MarketKey, MetadataSymbol, SymbolRegistry};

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
    fn config_uses_explicit_database_and_escapes_query() {
        let config = ClickHouseConfig::kraken_eu("http://127.0.0.1:8123/");
        assert_eq!(config.database, DEFAULT_DATABASE);
        let url = config.insert_url();
        assert!(url.starts_with("http://127.0.0.1:8123/?database=kraken_eu&query="));
        assert!(url.contains("INSERT%20INTO%20%60feed_events%60%20FORMAT%20JSONEachRow"));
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
        assert_eq!(encode_instruments_json_each_rows(&snapshot, 7).unwrap().lines().count(), 2);
    }

    #[test]
    fn instruments_projection_is_deterministic_and_url_targets_table() {
        let snapshot = SymbolRegistry::from_metadata(vec![MetadataSymbol::future(
            "PF_XBTUSD",
            "perpetual",
        )])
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
        assert!(schema.contains("event_id String DEFAULT concat('journal-seq-', toString(sequence))"));
        assert!(schema.contains("ENGINE = ReplacingMergeTree()"));
        assert!(schema.contains("ORDER BY (event_id)"));
        assert!(schema.contains("ADD COLUMN IF NOT EXISTS event_id String"));
        assert!(schema.contains("Existing installations created with the previous schema remain MergeTree"));
        assert!(schema.contains("Historical rows with"));
        assert!(schema.contains("CREATE TABLE IF NOT EXISTS `kraken_eu`.`instruments`"));
        assert!(schema.contains("ENGINE = ReplacingMergeTree(observed_at_ms)"));
        assert!(schema.contains("ORDER BY (symbol_id, symbol)"));
    }
}
