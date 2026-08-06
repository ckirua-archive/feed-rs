use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Instant;

/// The stable four-field event written to the journal and sent over TCP.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct PersistedEvent {
    pub(crate) kind: String,
    pub(crate) symbol: String,
    pub(crate) data: Value,
    pub(crate) received_at_ms: u64,
}

/// An inbound event together with receive timing used only by the live runtime.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct Event {
    pub(crate) kind: String,
    pub(crate) symbol: String,
    pub(crate) data: Value,
    pub(crate) received_at_ms: u64,
    #[serde(skip_serializing)]
    pub(crate) received_at: Instant,
}

impl From<&Event> for PersistedEvent {
    fn from(event: &Event) -> Self {
        Self {
            kind: event.kind.clone(),
            symbol: event.symbol.clone(),
            data: event.data.clone(),
            received_at_ms: event.received_at_ms,
        }
    }
}

impl From<Event> for PersistedEvent {
    fn from(event: Event) -> Self {
        Self {
            kind: event.kind,
            symbol: event.symbol,
            data: event.data,
            received_at_ms: event.received_at_ms,
        }
    }
}

pub(crate) fn parse_text(text: &str, received_at_ms: u64) -> Option<Event> {
    let received_at = Instant::now();
    let value: Value = serde_json::from_str(text).ok()?;
    if let Some(status) = value.get("event").and_then(Value::as_str) {
        let symbol = value
            .get("arg")
            .and_then(|arg| arg.get("instId"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let detail = value
            .get("msg")
            .and_then(Value::as_str)
            .or_else(|| value.get("code").and_then(Value::as_str))
            .unwrap_or("")
            .to_owned();
        return Some(Event {
            kind: "feed_status".into(),
            symbol,
            data: serde_json::json!({
                "status": status,
                "detail": detail,
                "raw": value,
            }),
            received_at_ms,
            received_at,
        });
    }

    let kind = value
        .get("arg")
        .and_then(|arg| arg.get("channel"))
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let symbol = value
        .get("arg")
        .and_then(|arg| arg.get("instId"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if symbol.is_empty() {
        return None;
    }

    let mut data = value.get("data").cloned().unwrap_or(Value::Null);
    if matches!(kind.as_str(), "books" | "books5") {
        let action = value
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("snapshot");
        if let Some(items) = data.as_array_mut() {
            for item in items {
                if let Some(object) = item.as_object_mut() {
                    object
                        .entry("action")
                        .or_insert_with(|| Value::String(action.to_owned()));
                }
            }
        }
    }

    Some(Event {
        kind,
        symbol,
        data,
        received_at_ms,
        received_at,
    })
}

pub(crate) fn encode_event(event: &Event) -> Result<Vec<u8>, rmp_serde::encode::Error> {
    rmp_serde::to_vec_named(event)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_instant_is_not_part_of_the_stable_wire_shape() {
        let event = parse_text(
            r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"px":"1"}]}"#,
            123,
        )
        .unwrap();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "kind": "trades",
                "symbol": "BTC-USDT",
                "data": [{"px": "1"}],
                "received_at_ms": 123
            })
        );

        let encoded = encode_event(&event).unwrap();
        let decoded: PersistedEvent = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(decoded.kind, "trades");
        assert_eq!(decoded.symbol, "BTC-USDT");
        assert_eq!(decoded.received_at_ms, 123);
    }

    #[test]
    fn control_events_are_journaled_as_feed_status() {
        let event = parse_text(
            r#"{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT"},"code":"0","msg":""}"#,
            99,
        )
        .unwrap();
        assert_eq!(event.kind, "feed_status");
        assert_eq!(event.symbol, "BTC-USDT");
        assert_eq!(event.data["status"], "subscribe");
    }
}
