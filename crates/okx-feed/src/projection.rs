use serde_json::{Map, Value};

use crate::ingest::PersistedEvent;

/// A JSONEachRow payload routed to one statically known ClickHouse table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProjectionRow {
    pub(crate) table: &'static str,
    pub(crate) row: String,
}

/// Projects one authoritative journal event into its raw row and any valid
/// query-oriented child rows. Malformed children are skipped independently;
/// the raw row is always retained.
pub(crate) fn project_event(event: &PersistedEvent, source_event_id: &str) -> Vec<ProjectionRow> {
    let mut rows = vec![raw_row(event, source_event_id)];
    match event.kind.as_str() {
        "tickers" => project_items(event, source_event_id, "ticker", &mut rows, ticker_row),
        "trades" => project_items(event, source_event_id, "trade", &mut rows, trade_row),
        "books" | "books5" => project_items(event, source_event_id, "book", &mut rows, book_row),
        "instrument" | "instruments" => project_items(
            event,
            source_event_id,
            "instrument",
            &mut rows,
            instrument_row,
        ),
        "feed_status" => {
            if let Some(row) = feed_status_row(event, source_event_id) {
                rows.push(row);
            }
        }
        _ => {}
    }
    rows
}

type ProjectItem = fn(&PersistedEvent, &str, &str, &Map<String, Value>) -> Option<ProjectionRow>;

fn project_items(
    event: &PersistedEvent,
    source_event_id: &str,
    child_kind: &str,
    rows: &mut Vec<ProjectionRow>,
    project: ProjectItem,
) {
    match &event.data {
        Value::Array(items) => {
            let item_count = items.len();
            for (index, item) in items.iter().enumerate() {
                let Some(object) = item.as_object() else {
                    continue;
                };
                let event_id = child_event_id(source_event_id, child_kind, index, item_count);
                if let Some(row) = project(event, &event_id, source_event_id, object) {
                    rows.push(row);
                }
            }
        }
        Value::Object(object) => {
            let event_id = child_event_id(source_event_id, child_kind, 0, 1);
            if let Some(row) = project(event, &event_id, source_event_id, object) {
                rows.push(row);
            }
        }
        _ => {}
    }
}

fn child_event_id(source_event_id: &str, kind: &str, index: usize, count: usize) -> String {
    if kind != "trade" && count == 1 {
        source_event_id.to_owned()
    } else {
        format!("{source_event_id}:{kind}:{index}")
    }
}

fn raw_row(event: &PersistedEvent, source_event_id: &str) -> ProjectionRow {
    let payload = serde_json::to_string(&event.data).unwrap_or_else(|_| "null".to_owned());
    json_row(
        "feed_events",
        fields([
            ("event_id", Value::String(source_event_id.to_owned())),
            ("source", Value::String("okx".to_owned())),
            ("received_at_ms", Value::from(event.received_at_ms)),
            (
                "timestamp",
                Value::String(format_timestamp(event.received_at_ms)),
            ),
            ("symbol", Value::String(event.symbol.clone())),
            ("event", Value::String(event.kind.clone())),
            ("payload", Value::String(payload)),
        ]),
    )
}

fn ticker_row(
    event: &PersistedEvent,
    event_id: &str,
    source_event_id: &str,
    item: &Map<String, Value>,
) -> Option<ProjectionRow> {
    let exchange_ts_ms = required_u64_string(item, "ts")?;
    let mut row = common_fields(
        event,
        event_id,
        source_event_id,
        exchange_ts_ms,
        symbol(item, event)?,
    );
    row.insert(
        "instrument_type".to_owned(),
        string_or_empty(item, "instType"),
    );
    for (source, target) in [
        ("last", "last_price"),
        ("lastSz", "last_size"),
        ("askPx", "ask_price"),
        ("askSz", "ask_size"),
        ("bidPx", "bid_price"),
        ("bidSz", "bid_size"),
        ("open24h", "open_24h"),
        ("high24h", "high_24h"),
        ("low24h", "low_24h"),
        ("volCcy24h", "volume_currency_24h"),
        ("vol24h", "volume_24h"),
        ("sodUtc0", "sod_utc0"),
        ("sodUtc8", "sod_utc8"),
    ] {
        row.insert(target.to_owned(), optional_decimal(item, source)?);
    }
    Some(json_row("tickers", row))
}

fn trade_row(
    event: &PersistedEvent,
    event_id: &str,
    source_event_id: &str,
    item: &Map<String, Value>,
) -> Option<ProjectionRow> {
    let exchange_ts_ms = required_u64_string(item, "ts")?;
    let mut row = common_fields(
        event,
        event_id,
        source_event_id,
        exchange_ts_ms,
        symbol(item, event)?,
    );
    row.insert("trade_id".to_owned(), required_string(item, "tradeId")?);
    row.insert("price".to_owned(), required_decimal(item, "px")?);
    row.insert("size".to_owned(), required_decimal(item, "sz")?);
    row.insert("side".to_owned(), required_string(item, "side")?);
    row.insert("count".to_owned(), optional_u64_value(item, "count")?);
    Some(json_row("trades", row))
}

fn book_row(
    event: &PersistedEvent,
    event_id: &str,
    source_event_id: &str,
    item: &Map<String, Value>,
) -> Option<ProjectionRow> {
    let exchange_ts_ms = required_u64_string(item, "ts")?;
    let bids = valid_levels(item.get("bids")?)?;
    let asks = valid_levels(item.get("asks")?)?;
    let action = item
        .get("action")
        .and_then(Value::as_str)
        .or_else(|| (event.kind == "books5").then_some("snapshot"))?;
    if action.is_empty() {
        return None;
    }

    let mut row = common_fields(
        event,
        event_id,
        source_event_id,
        exchange_ts_ms,
        symbol(item, event)?,
    );
    row.insert("action".to_owned(), Value::String(action.to_owned()));
    row.insert(
        "checksum".to_owned(),
        optional_i64_string(item, "checksum")?,
    );
    row.insert("sequence".to_owned(), optional_i64_string(item, "seqId")?);
    row.insert(
        "previous_sequence".to_owned(),
        optional_i64_string(item, "prevSeqId")?,
    );
    row.insert(
        "bids_json".to_owned(),
        Value::String(serde_json::to_string(bids).ok()?),
    );
    row.insert(
        "asks_json".to_owned(),
        Value::String(serde_json::to_string(asks).ok()?),
    );
    Some(json_row("book_snapshots", row))
}

fn instrument_row(
    event: &PersistedEvent,
    event_id: &str,
    source_event_id: &str,
    item: &Map<String, Value>,
) -> Option<ProjectionRow> {
    let symbol = symbol(item, event)?;
    let exchange_ts_ms = optional_u64_string(item, "ts")?;
    let mut row =
        common_nullable_timestamp_fields(event, event_id, source_event_id, exchange_ts_ms, symbol);
    for (source, target) in [
        ("instType", "instrument_type"),
        ("instFamily", "instrument_family"),
        ("uly", "underlying"),
        ("baseCcy", "base_currency"),
        ("quoteCcy", "quote_currency"),
        ("settleCcy", "settlement_currency"),
        ("ctType", "contract_type"),
        ("ctValCcy", "contract_value_currency"),
        ("optType", "option_type"),
        ("alias", "alias"),
        ("state", "state"),
    ] {
        row.insert(target.to_owned(), string_or_empty(item, source));
    }
    for (source, target) in [
        ("ctVal", "contract_value"),
        ("ctMult", "contract_multiplier"),
        ("stk", "strike_price"),
        ("tickSz", "tick_size"),
        ("lotSz", "lot_size"),
        ("minSz", "minimum_size"),
        ("lever", "leverage"),
    ] {
        row.insert(target.to_owned(), optional_decimal(item, source)?);
    }
    row.insert(
        "list_time_ms".to_owned(),
        optional_u64_value(item, "listTime")?,
    );
    row.insert(
        "expiry_time_ms".to_owned(),
        optional_u64_value(item, "expTime")?,
    );
    row.insert(
        "metadata_json".to_owned(),
        Value::String(serde_json::to_string(item).ok()?),
    );
    Some(json_row("instruments", row))
}

fn feed_status_row(event: &PersistedEvent, source_event_id: &str) -> Option<ProjectionRow> {
    let status = match &event.data {
        Value::Object(object) => object
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown"),
        _ => "unknown",
    };
    let detail = match &event.data {
        Value::Object(object) => object
            .get("detail")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        _ => String::new(),
    };
    Some(json_row(
        "feed_status",
        fields([
            ("event_id", Value::String(source_event_id.to_owned())),
            (
                "source_event_id",
                Value::String(source_event_id.to_owned()),
            ),
            ("received_at_ms", Value::from(event.received_at_ms)),
            ("exchange_ts_ms", Value::Null),
            ("symbol", Value::String(event.symbol.clone())),
            ("status", Value::String(status.to_owned())),
            ("detail", Value::String(detail)),
        ]),
    ))
}

fn common_fields(
    event: &PersistedEvent,
    event_id: &str,
    source_event_id: &str,
    exchange_ts_ms: u64,
    symbol: String,
) -> Map<String, Value> {
    common_nullable_timestamp_fields(
        event,
        event_id,
        source_event_id,
        Some(exchange_ts_ms),
        symbol,
    )
}

fn common_nullable_timestamp_fields(
    event: &PersistedEvent,
    event_id: &str,
    source_event_id: &str,
    exchange_ts_ms: Option<u64>,
    symbol: String,
) -> Map<String, Value> {
    fields([
        ("event_id", Value::String(event_id.to_owned())),
        ("source_event_id", Value::String(source_event_id.to_owned())),
        ("received_at_ms", Value::from(event.received_at_ms)),
        (
            "exchange_ts_ms",
            exchange_ts_ms.map_or(Value::Null, Value::from),
        ),
        ("symbol", Value::String(symbol)),
    ])
}

fn symbol(item: &Map<String, Value>, event: &PersistedEvent) -> Option<String> {
    match item.get("instId") {
        Some(Value::String(value)) if !value.is_empty() => Some(value.clone()),
        Some(Value::Null) | None if !event.symbol.is_empty() => Some(event.symbol.clone()),
        Some(Value::String(_)) | Some(_) | None => None,
    }
}

fn valid_levels(value: &Value) -> Option<&[Value]> {
    let levels = value.as_array()?;
    for level in levels {
        let parts = level.as_array()?;
        if parts.len() < 2
            || !parts[0].as_str().is_some_and(valid_decimal)
            || !parts[1].as_str().is_some_and(valid_decimal)
        {
            return None;
        }
    }
    Some(levels)
}

fn required_string(item: &Map<String, Value>, key: &str) -> Option<Value> {
    let value = item.get(key)?.as_str()?;
    (!value.is_empty()).then(|| Value::String(value.to_owned()))
}

fn string_or_empty(item: &Map<String, Value>, key: &str) -> Value {
    Value::String(
        item.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
    )
}

fn required_decimal(item: &Map<String, Value>, key: &str) -> Option<Value> {
    let value = item.get(key)?.as_str()?;
    valid_decimal(value).then(|| Value::String(value.to_owned()))
}

fn optional_decimal(item: &Map<String, Value>, key: &str) -> Option<Value> {
    match item.get(key) {
        None | Some(Value::Null) => Some(Value::Null),
        Some(Value::String(value)) if value.is_empty() => Some(Value::Null),
        Some(Value::String(value)) if valid_decimal(value) => Some(Value::String(value.clone())),
        Some(_) => None,
    }
}

fn valid_decimal(value: &str) -> bool {
    let value = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    if value.is_empty() {
        return false;
    }

    let mut parts = value.split('.');
    let whole = parts.next().unwrap_or_default();
    let fractional = parts.next();
    if parts.next().is_some()
        || whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || fractional.is_some_and(|part| {
            part.is_empty() || part.len() > 18 || !part.bytes().all(|byte| byte.is_ascii_digit())
        })
    {
        return false;
    }

    let integer_digits = whole.trim_start_matches('0').len();
    let fractional_digits = fractional.map_or(0, str::len);
    integer_digits <= 20 && integer_digits.saturating_add(fractional_digits) <= 38
}

fn required_u64_string(item: &Map<String, Value>, key: &str) -> Option<u64> {
    item.get(key)?.as_str()?.parse().ok()
}

fn optional_u64_value(item: &Map<String, Value>, key: &str) -> Option<Value> {
    optional_u64_string(item, key).map(|value| value.map_or(Value::Null, Value::from))
}
fn optional_u64_string(item: &Map<String, Value>, key: &str) -> Option<Option<u64>> {
    match item.get(key) {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(value)) if value.is_empty() => Some(None),
        Some(Value::String(value)) => value.parse().ok().map(Some),
        Some(_) => None,
    }
}

fn optional_i64_string(item: &Map<String, Value>, key: &str) -> Option<Value> {
    match item.get(key) {
        None | Some(Value::Null) => Some(Value::Null),
        Some(Value::String(value)) if value.is_empty() => Some(Value::Null),
        Some(Value::String(value)) => value.parse::<i64>().ok().map(Value::from),
        Some(Value::Number(value)) => value.as_i64().map(Value::from),
        Some(_) => None,
    }
}

fn fields<const N: usize>(entries: [(&str, Value); N]) -> Map<String, Value> {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn json_row(table: &'static str, row: Map<String, Value>) -> ProjectionRow {
    ProjectionRow {
        table,
        row: serde_json::to_string(&Value::Object(row)).unwrap_or_else(|_| "{}".to_owned()),
    }
}

fn format_timestamp(ms: u64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp(
        (ms / 1000) as i64,
        ((ms % 1000) * 1_000_000) as u32,
    )
    .map(|value| value.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
    .unwrap_or_else(|| "1970-01-01 00:00:00.000".to_owned())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn event(kind: &str, data: Value) -> PersistedEvent {
        PersistedEvent {
            kind: kind.to_owned(),
            symbol: "BTC-USDT".to_owned(),
            data,
            received_at_ms: 1_700_000_000_123,
        }
    }

    fn value(row: &ProjectionRow) -> Value {
        serde_json::from_str(&row.row).expect("projection row must be valid JSON")
    }

    #[test]
    fn routes_every_recognized_kind_after_the_raw_row() {
        let fixtures = [
            (
                "tickers",
                json!([{"instId":"BTC-USDT","ts":"10","last":"1"}]),
                "tickers",
            ),
            (
                "trades",
                json!([{"instId":"BTC-USDT","ts":"10","tradeId":"t","px":"1","sz":"2","side":"buy"}]),
                "trades",
            ),
            (
                "books",
                json!([{"instId":"BTC-USDT","ts":"10","action":"update","bids":[],"asks":[]}]),
                "book_snapshots",
            ),
            (
                "books5",
                json!([{"instId":"BTC-USDT","ts":"10","bids":[],"asks":[]}]),
                "book_snapshots",
            ),
            (
                "instrument",
                json!([{"instId":"BTC-USDT","state":"live"}]),
                "instruments",
            ),
            (
                "feed_status",
                json!({"status":"subscribe","detail":"ok"}),
                "feed_status",
            ),
        ];

        for (kind, data, typed_table) in fixtures {
            let rows = project_event(&event(kind, data), "source-1");
            assert_eq!(rows.len(), 2, "{kind}");
            assert_eq!(rows[0].table, "feed_events");
            assert_eq!(rows[1].table, typed_table);
            assert_eq!(value(&rows[1])["source_event_id"], "source-1");
        }
    }

    #[test]
    fn ticker_preserves_exact_decimal_strings_and_exchange_timestamp() {
        let precise = "12345678901234567890.000000000000000001";
        let rows = project_event(
            &event(
                "tickers",
                json!([{
                    "instType":"SPOT", "instId":"BTC-USDT", "ts":"1700000000001",
                    "last":precise, "lastSz":"0.000000000000000009",
                    "askPx":"10.000000000000000001", "askSz":"2.5",
                    "bidPx":"9.999999999999999999", "bidSz":"3.5",
                    "open24h":"8", "high24h":"11", "low24h":"7",
                    "volCcy24h":"123.456", "vol24h":"12.345", "sodUtc0":"8.1", "sodUtc8":"8.2"
                }]),
            ),
            "source-ticker",
        );
        let ticker = value(&rows[1]);
        assert_eq!(ticker["event_id"], "source-ticker");
        assert_eq!(ticker["source_event_id"], "source-ticker");
        assert_eq!(ticker["exchange_ts_ms"], 1_700_000_000_001_u64);
        assert_eq!(ticker["last_price"], precise);
        assert_eq!(ticker["last_size"], "0.000000000000000009");
        assert_eq!(ticker["ask_price"], "10.000000000000000001");
        assert_eq!(ticker["bid_price"], "9.999999999999999999");
    }

    #[test]
    fn trade_children_have_stable_index_ids_and_join_the_raw_event() {
        let event = event(
            "trades",
            json!([
                {"instId":"BTC-USDT","ts":"11","tradeId":"a","px":"1.000000000000000001","sz":"2","side":"buy"},
                {"instId":"BTC-USDT","ts":"12","tradeId":"b","px":"3","sz":"4.000000000000000009","side":"sell","count":"2"}
            ]),
        );
        let first = project_event(&event, "journal:42");
        let second = project_event(&event, "journal:42");
        assert_eq!(first, second);
        assert_eq!(first.len(), 3);
        assert_eq!(value(&first[0])["event_id"], "journal:42");
        assert_eq!(value(&first[1])["event_id"], "journal:42:trade:0");
        assert_eq!(value(&first[2])["event_id"], "journal:42:trade:1");
        assert_eq!(value(&first[1])["source_event_id"], "journal:42");
        assert_eq!(value(&first[2])["source_event_id"], "journal:42");
        assert_eq!(value(&first[2])["size"], "4.000000000000000009");
    }

    #[test]
    fn decimal_validation_matches_decimal_38_18_boundaries() {
        for accepted in [
            "0",
            "-0",
            "+1",
            "000000000000000000000000000000000000001",
            "99999999999999999999",
            "99999999999999999999.999999999999999999",
            "0.000000000000000001",
        ] {
            assert!(
                valid_decimal(accepted),
                "expected valid decimal: {accepted}"
            );
        }

        for rejected in [
            "",
            "+",
            "-",
            ".1",
            "1.",
            "1e2",
            "NaN",
            "Infinity",
            "999999999999999999999999999999999999999",
            "999999999999999999999",
            "0.0000000000000000001",
            "99999999999999999999.9999999999999999999",
        ] {
            assert!(
                !valid_decimal(rejected),
                "expected invalid decimal: {rejected}"
            );
        }
    }

    #[test]
    fn out_of_range_decimal_children_are_isolated_without_losing_raw_retention() {
        let rows = project_event(
            &event(
                "trades",
                json!([
                    {
                        "instId":"BTC-USDT", "ts":"10", "tradeId":"precision",
                        "px":"999999999999999999999999999999999999999", "sz":"1", "side":"buy"
                    },
                    {
                        "instId":"BTC-USDT", "ts":"11", "tradeId":"scale",
                        "px":"1", "sz":"0.0000000000000000001", "side":"buy"
                    },
                    {
                        "instId":"BTC-USDT", "ts":"12", "tradeId":"valid",
                        "px":"99999999999999999999.999999999999999999",
                        "sz":"0.000000000000000001", "side":"sell"
                    }
                ]),
            ),
            "journal:decimal-range",
        );

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].table, "feed_events");
        assert_eq!(value(&rows[0])["event_id"], "journal:decimal-range");
        assert_eq!(value(&rows[1])["trade_id"], "valid");
        assert_eq!(value(&rows[1])["event_id"], "journal:decimal-range:trade:2");
    }

    #[test]
    fn malformed_children_are_isolated_without_losing_raw_retention() {
        let rows = project_event(
            &event(
                "trades",
                json!([
                    {"instId":"BTC-USDT","ts":"bad","tradeId":"bad","px":1.25,"sz":"2","side":"buy"},
                    {"instId":"BTC-USDT","ts":"12","tradeId":"good","px":"1.25","sz":"2","side":"sell"},
                    "not-an-object"
                ]),
            ),
            "journal:malformed",
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].table, "feed_events");
        assert_eq!(value(&rows[0])["event_id"], "journal:malformed");
        assert_eq!(value(&rows[1])["event_id"], "journal:malformed:trade:1");
        assert_eq!(value(&rows[1])["trade_id"], "good");
    }

    #[test]
    fn books_preserve_action_levels_checksum_sequences_and_timestamp() {
        let rows = project_event(
            &event(
                "books",
                json!([{
                    "instId":"BTC-USDT", "action":"update", "ts":"99",
                    "checksum":"-123", "seqId":"1002", "prevSeqId":"1001",
                    "bids":[["123.000000000000000001","0.5","0","2"]],
                    "asks":[["124.0","0.6","0","1"]]
                }]),
            ),
            "source-book",
        );
        let book = value(&rows[1]);
        assert_eq!(book["event_id"], "source-book");
        assert_eq!(book["source_event_id"], "source-book");
        assert_eq!(book["action"], "update");
        assert_eq!(book["exchange_ts_ms"], 99);
        assert_eq!(book["checksum"], -123);
        assert_eq!(book["sequence"], 1002);
        assert_eq!(book["previous_sequence"], 1001);
        assert_eq!(
            book["bids_json"],
            r#"[["123.000000000000000001","0.5","0","2"]]"#
        );
        assert_eq!(book["asks_json"], r#"[["124.0","0.6","0","1"]]"#);
    }

    #[test]
    fn instrument_projection_keeps_discovery_metadata_and_exact_increments() {
        let rows = project_event(
            &event(
                "instrument",
                json!([{
                    "instId":"BTC-USDT-SWAP", "instType":"SWAP", "instFamily":"BTC-USDT",
                    "uly":"BTC-USDT", "baseCcy":"", "quoteCcy":"", "settleCcy":"USDT",
                    "ctType":"linear", "ctVal":"0.010000000000000001", "ctMult":"1",
                    "ctValCcy":"BTC", "optType":"", "stk":"", "tickSz":"0.1",
                    "lotSz":"1", "minSz":"1", "listTime":"1700000000000",
                    "expTime":"", "lever":"100", "alias":"this_week", "state":"live"
                }]),
            ),
            "discovery:7",
        );
        let instrument = value(&rows[1]);
        assert_eq!(instrument["symbol"], "BTC-USDT-SWAP");
        assert_eq!(instrument["contract_value"], "0.010000000000000001");
        assert_eq!(instrument["tick_size"], "0.1");
        assert_eq!(instrument["list_time_ms"], 1_700_000_000_000_u64);
        assert!(instrument["expiry_time_ms"].is_null());
        assert!(instrument["metadata_json"]
            .as_str()
            .unwrap()
            .contains("BTC-USDT-SWAP"));
    }

    #[test]
    fn malformed_book_does_not_block_a_valid_sibling() {
        let rows = project_event(
            &event(
                "books",
                json!([
                    {"action":"update","ts":"1","bids":[[1.0,"2"]],"asks":[]},
                    {"action":"snapshot","ts":"2","bids":[],"asks":[]}
                ]),
            ),
            "book-batch",
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(value(&rows[1])["event_id"], "book-batch:book:1");
        assert_eq!(value(&rows[1])["action"], "snapshot");
    }

    #[test]
    fn unknown_and_entirely_malformed_recognized_events_are_raw_only() {
        for event in [
            event("future-channel", json!([{"new":"shape"}])),
            event("tickers", json!([{"ts":17,"last":1.25}])),
            event("trades", Value::Null),
        ] {
            let rows = project_event(&event, "source-raw");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].table, "feed_events");
            let raw = value(&rows[0]);
            assert_eq!(raw["source"], "okx");
            assert_eq!(raw["event_id"], "source-raw");
            assert_eq!(raw["payload"], serde_json::to_string(&event.data).unwrap());
        }
    }
}
