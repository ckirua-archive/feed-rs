use crate::decode::{canonicalize_subscription, decode_deribit_channel};
use crate::error::{SessionError, TransportError};
use deribit_types::{FeedChannel, MarketKey, SymbolRegistry, SubscriptionKey, SubscriptionState};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Transport boundary for complete text websocket messages.
pub trait SubscriptionTransport {
    fn send_text(&mut self, text: &str) -> Result<(), TransportError>;
}

/// Capture-only transport for deterministic callers/tests; it never connects or acknowledges.
#[derive(Clone, Debug, Default)]
pub struct MockTransport {
    messages: Vec<String>,
    next_error: Option<TransportError>,
}
impl MockTransport {
    pub fn new() -> Self { Self::default() }
    pub fn messages(&self) -> &[String] { &self.messages }
    pub fn take_messages(&mut self) -> Vec<String> { std::mem::take(&mut self.messages) }
    pub fn sent_messages(&self) -> &[String] { self.messages() }
    pub fn drain_messages(&mut self) -> Vec<String> { self.take_messages() }
    pub fn fail_next(&mut self, error: TransportError) { self.next_error = Some(error); }
}
impl SubscriptionTransport for MockTransport {
    fn send_text(&mut self, text: &str) -> Result<(), TransportError> {
        if let Some(error) = self.next_error.take() { return Err(error); }
        self.messages.push(text.to_owned());
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RefreshReport {
    pub subscribed: Vec<SubscriptionKey>,
    pub unsubscribed: Vec<SubscriptionKey>,
}
impl RefreshReport {
    pub fn is_empty(&self) -> bool { self.subscribed.is_empty() && self.unsubscribed.is_empty() }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionEvent {
    Acknowledged(SubscriptionKey),
    Unsubscribed(SubscriptionKey),
    Rejected { key: SubscriptionKey, reason: String },
    Ignored,
}

#[derive(Clone, Debug, Deserialize)]
struct SubscriptionResponse {
    #[serde(default)] method: Option<String>,
    #[serde(default)] subscription: Option<Value>,
    #[serde(default)] status: Option<String>,
    #[serde(default)] success: Option<bool>,
    #[serde(default)] ok: Option<bool>,
    #[serde(default)] error: Option<Value>,
    #[serde(default)] result: Option<Value>,
}

/// Desired and transport-acknowledged subscriptions for one websocket.
pub struct SubscriptionSession<T> {
    transport: T,
    state: SubscriptionState,
    in_flight_subscribe: BTreeSet<SubscriptionKey>,
    in_flight_unsubscribe: BTreeSet<SubscriptionKey>,
    /// Keys whose subscribe request was sent but were removed before the
    /// exchange acknowledged them. They still need an unsubscribe on this
    /// connection so a late server-side subscribe cannot leave stale state.
    removed_in_flight: BTreeSet<SubscriptionKey>,
    rejected: BTreeMap<SubscriptionKey, String>,
    next_request_id: u64,
}

impl<T: SubscriptionTransport> SubscriptionSession<T> {
    pub fn new(transport: T) -> Self { Self::with_state(transport, SubscriptionState::new()) }
    pub fn from_registry(transport: T, registry: &SymbolRegistry) -> Self {
        Self::with_state(transport, SubscriptionState::from_complete_registry(registry))
    }
    pub fn with_state(transport: T, state: SubscriptionState) -> Self {
        Self {
            transport,
            state,
            in_flight_subscribe: BTreeSet::new(),
            in_flight_unsubscribe: BTreeSet::new(),
            removed_in_flight: BTreeSet::new(),
            rejected: BTreeMap::new(),
            next_request_id: 1,
        }
    }
    pub fn transport(&self) -> &T { &self.transport }
    pub fn transport_mut(&mut self) -> &mut T { &mut self.transport }
    pub fn state(&self) -> &SubscriptionState { &self.state }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { self.state.desired() }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> { self.state.acknowledged() }
    pub fn pending(&self) -> BTreeSet<SubscriptionKey> {
        self.state
            .pending()
            .into_iter()
            .chain(self.removed_in_flight.iter().cloned())
            .collect()
    }
    pub fn missing_acknowledgements(&self) -> BTreeSet<SubscriptionKey> { self.state.missing_acknowledgements() }
    pub fn missing(&self) -> BTreeSet<SubscriptionKey> { self.missing_acknowledgements() }
    pub fn pending_subscriptions(&self) -> BTreeSet<SubscriptionKey> {
        self.state.pending_subscribe().iter().cloned().collect()
    }
    pub fn pending_unsubscriptions(&self) -> BTreeSet<SubscriptionKey> {
        self.state
            .pending_unsubscribe()
            .iter()
            .chain(self.removed_in_flight.iter())
            .cloned()
            .collect()
    }
    pub fn rejected(&self) -> &BTreeMap<SubscriptionKey, String> { &self.rejected }
    pub fn rejected_keys(&self) -> BTreeSet<SubscriptionKey> {
        self.rejected.keys().cloned().collect()
    }
    pub fn rejected_reason(&self, key: &SubscriptionKey) -> Option<&str> {
        self.rejected.get(key).map(String::as_str)
    }
    pub fn initial_full_subscribe(&mut self) -> Result<RefreshReport, SessionError> {
        self.refresh()
    }
    pub fn reconcile(&mut self, registry: &SymbolRegistry) {
        let previous_desired = self.state.desired().clone();
        self.state.reconcile(registry);
        let desired = self.state.desired().clone();

        for key in previous_desired.difference(&desired) {
            if self.in_flight_subscribe.remove(key) {
                self.removed_in_flight.insert(key.clone());
            }
        }
        self.removed_in_flight.retain(|key| !desired.contains(key));
        self.prune_tracking();
    }
    pub fn refresh(&mut self) -> Result<RefreshReport, SessionError> {
        let mut report = RefreshReport::default();
        let subscribe = self.state.subscribe_delta().into_iter().filter(|key| {
            !self.in_flight_subscribe.contains(key) && !self.rejected.contains_key(key)
        }).collect::<Vec<_>>();
        for key in subscribe {
            self.send(key.clone(), true)?;
            report.subscribed.push(key);
        }

        let mut unsubscribe = self.state.unsubscribe_delta();
        unsubscribe.extend(self.removed_in_flight.iter().cloned());
        let unsubscribe = unsubscribe
            .into_iter()
            .filter(|key| !self.in_flight_unsubscribe.contains(key))
            .collect::<Vec<_>>();
        for key in unsubscribe {
            self.send(key.clone(), false)?;
            report.unsubscribed.push(key);
        }
        Ok(report)
    }

    pub fn prepare_reconnect(&mut self) {
        self.state.on_disconnect();
        self.in_flight_subscribe.clear();
        self.in_flight_unsubscribe.clear();
        self.removed_in_flight.clear();
        self.rejected.clear();
    }
    pub fn prepare_resubscribe(&mut self) { self.prepare_reconnect(); }
    pub fn on_disconnect(&mut self) { self.prepare_reconnect(); }
    pub fn disconnect(&mut self) { self.prepare_reconnect(); }
    pub fn resubscribe(&mut self) -> Result<RefreshReport, SessionError> {
        self.prepare_reconnect();
        self.refresh()
    }
    pub fn retry_rejected(&mut self, key: &SubscriptionKey) -> bool { self.rejected.remove(key).is_some() }
    pub fn mark_rejected(&mut self, key: SubscriptionKey, reason: impl Into<String>) {
        self.in_flight_subscribe.remove(&key);
        self.rejected.insert(key.clone(), reason.into());
        self.state.reject(key);
    }

    pub fn handle_message(&mut self, text: &str) -> Result<SessionEvent, SessionError> {
        let value: Value = serde_json::from_str(text)?;
        if let Some(event) = self.handle_deribit_rpc(&value)? {
            return Ok(event);
        }
        if value.get("channel").and_then(Value::as_str) != Some("subscriptionResponse") {
            return Ok(SessionEvent::Ignored);
        }
        let Some(data) = value.get("data") else { return Ok(SessionEvent::Ignored); };
        let response: SubscriptionResponse = serde_json::from_value(data.clone())?;
        let Some(method) = response.method.as_deref() else { return Ok(SessionEvent::Ignored); };
        let Some(subscription) = response.subscription.as_ref() else { return Ok(SessionEvent::Ignored); };
        let Ok(subscription) = canonicalize_subscription(subscription.clone()) else {
            return Ok(SessionEvent::Ignored);
        };
        let rejected = response.success == Some(false)
            || response.ok == Some(false)
            || response.status.as_deref().is_some_and(|s| {
                matches!(s.to_ascii_lowercase().as_str(), "error" | "rejected" | "failed")
            });
        let Some(key) = decode_subscription(&subscription) else { return Ok(SessionEvent::Ignored); };
        if rejected {
            let reason = response
                .error
                .as_ref()
                .map(value_reason)
                .or_else(|| response.status.clone())
                .unwrap_or_else(|| "subscription rejected".to_owned());
            if method == "subscribe" {
                if !self.in_flight_subscribe.contains(&key) { return Ok(SessionEvent::Ignored); }
                self.in_flight_subscribe.remove(&key);
                self.state.reject(key.clone());
                self.rejected.insert(key.clone(), reason.clone());
                return Ok(SessionEvent::Rejected { key, reason });
            }
            if method == "unsubscribe" {
                if !self.in_flight_unsubscribe.contains(&key) { return Ok(SessionEvent::Ignored); }
                self.in_flight_unsubscribe.remove(&key);
            }
            return Ok(SessionEvent::Ignored);
        }
        self.apply_subscription_ack(method, key)
    }
    pub fn handle_subscription_response(&mut self, text: &str) -> Result<SessionEvent, SessionError> {
        self.handle_message(text)
    }

    fn handle_deribit_rpc(&mut self, value: &Value) -> Result<Option<SessionEvent>, SessionError> {
        // Live market-data notifications are not subscription acks.
        if value.get("method").and_then(Value::as_str) == Some("subscription") {
            return Ok(Some(SessionEvent::Ignored));
        }

        if let Some(error) = value.get("error") {
            let reason = value_reason(error);
            // Best-effort: reject any single in-flight subscribe when the RPC id is unknown.
            if let Some(key) = self.in_flight_subscribe.iter().next().cloned() {
                self.in_flight_subscribe.remove(&key);
                self.state.reject(key.clone());
                self.rejected.insert(key.clone(), reason.clone());
                return Ok(Some(SessionEvent::Rejected { key, reason }));
            }
            return Ok(Some(SessionEvent::Ignored));
        }

        let Some(result) = value.get("result") else {
            return Ok(None);
        };
        let channels: Vec<&str> = if let Some(array) = result.as_array() {
            array.iter().filter_map(Value::as_str).collect()
        } else if let Some(channel) = result.as_str() {
            vec![channel]
        } else {
            return Ok(Some(SessionEvent::Ignored));
        };
        if channels.is_empty() {
            return Ok(Some(SessionEvent::Ignored));
        }

        let mut last = SessionEvent::Ignored;
        for channel in channels {
            let Some(key) = decode_deribit_channel(channel) else {
                continue;
            };
            let method = if self.in_flight_unsubscribe.contains(&key) {
                "unsubscribe"
            } else {
                "subscribe"
            };
            last = self.apply_subscription_ack(method, key)?;
        }
        Ok(Some(last))
    }

    fn apply_subscription_ack(&mut self, method: &str, key: SubscriptionKey) -> Result<SessionEvent, SessionError> {
        match method {
            "subscribe" => {
                if !self.state.desired().contains(&key) || !self.in_flight_subscribe.contains(&key) {
                    return Ok(SessionEvent::Ignored);
                }
                self.in_flight_subscribe.remove(&key);
                self.state.acknowledge(key.clone());
                self.rejected.remove(&key);
                Ok(SessionEvent::Acknowledged(key))
            }
            "unsubscribe" => {
                if !self.in_flight_unsubscribe.contains(&key) { return Ok(SessionEvent::Ignored); }
                self.in_flight_unsubscribe.remove(&key);
                self.removed_in_flight.remove(&key);
                self.state.mark_unsubscribed([key.clone()]);
                Ok(SessionEvent::Unsubscribed(key))
            }
            _ => Ok(SessionEvent::Ignored),
        }
    }

    fn send(&mut self, key: SubscriptionKey, subscribe: bool) -> Result<(), SessionError> {
        let message = encode_request(&key, subscribe, &mut self.next_request_id)
            .map_err(|reason| SessionError::InvalidSubscription(key.clone(), reason))?;
        self.transport.send_text(&message)?;
        if subscribe {
            self.in_flight_subscribe.insert(key);
        } else {
            self.in_flight_unsubscribe.insert(key);
        }
        Ok(())
    }
    fn prune_tracking(&mut self) {
        self.in_flight_subscribe.retain(|key| self.state.pending_subscribe().contains(key));
        self.in_flight_unsubscribe.retain(|key| {
            self.state.pending_unsubscribe().contains(key) || self.removed_in_flight.contains(key)
        });
        self.removed_in_flight.retain(|key| !self.state.desired().contains(key));
        self.rejected.retain(|key, _| self.state.desired().contains(key));
    }
}

pub type WebSocketSession<T> = SubscriptionSession<T>;
pub type Session<T> = SubscriptionSession<T>;

pub fn deribit_channel(key: &SubscriptionKey) -> Result<String, String> {
    Ok(match &key.channel {
        FeedChannel::VolatilityIndex { index_name } => {
            if index_name.trim().is_empty() {
                return Err("volatility index_name is empty".to_owned());
            }
            format!("deribit_volatility_index.{index_name}")
        }
        FeedChannel::PriceIndex { index_name } => {
            if index_name.trim().is_empty() {
                return Err("price index_name is empty".to_owned());
            }
            format!("deribit_price_index.{index_name}")
        }
        FeedChannel::EstimatedExpirationPrice { index_name } => {
            if index_name.trim().is_empty() {
                return Err("estimated expiration index_name is empty".to_owned());
            }
            format!("estimated_expiration_price.{index_name}")
        }
        FeedChannel::InstrumentState { kind, currency } => {
            if kind.trim().is_empty() || currency.trim().is_empty() {
                return Err("instrument.state kind/currency is empty".to_owned());
            }
            format!("instrument.state.{kind}.{currency}")
        }
        FeedChannel::Book
        | FeedChannel::Trades
        | FeedChannel::Ticker
        | FeedChannel::Perpetual => {
            let market = key
                .market
                .as_ref()
                .ok_or_else(|| "Deribit instrument subscriptions require a market".to_owned())?;
            market.validate().map_err(|e| e.to_string())?;
            let name = &market.instrument_name;
            match &key.channel {
                FeedChannel::Book => format!("book.{name}.none.10.100ms"),
                FeedChannel::Trades => format!("trades.{name}.100ms"),
                FeedChannel::Ticker => format!("ticker.{name}.100ms"),
                FeedChannel::Perpetual => format!("perpetual.{name}.100ms"),
                FeedChannel::VolatilityIndex { .. }
                | FeedChannel::PriceIndex { .. }
                | FeedChannel::EstimatedExpirationPrice { .. }
                | FeedChannel::InstrumentState { .. } => unreachable!(),
            }
        }
    })
}

fn encode_request(key: &SubscriptionKey, subscribe: bool, next_id: &mut u64) -> Result<String, String> {
    let channel = deribit_channel(key)?;
    let method = if subscribe { "public/subscribe" } else { "public/unsubscribe" };
    let id = *next_id;
    *next_id += 1;
    serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": { "channels": [channel] },
        "id": id,
    }))
    .map_err(|e| e.to_string())
}

pub fn encode_subscription_request(key: &SubscriptionKey) -> Result<String, SessionError> {
    let mut next_id = 1;
    encode_request(key, true, &mut next_id)
        .map_err(|reason| SessionError::InvalidSubscription(key.clone(), reason))
}

pub fn encode_unsubscribe_request(key: &SubscriptionKey) -> Result<String, SessionError> {
    let mut next_id = 1;
    encode_request(key, false, &mut next_id)
        .map_err(|reason| SessionError::InvalidSubscription(key.clone(), reason))
}

fn decode_subscription(value: &Value) -> Option<SubscriptionKey> {
    if let Some(channel) = value.as_str() {
        return decode_deribit_channel(channel);
    }
    value
        .as_object()
        .and_then(|object| object.get("channel"))
        .and_then(Value::as_str)
        .and_then(decode_deribit_channel)
}

fn value_reason(value: &Value) -> String {
    value.as_str().map(str::to_owned).unwrap_or_else(|| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use deribit_types::{MetadataSymbol, QuoteCurrency};

    fn registry(include_extra: bool) -> SymbolRegistry {
        let mut symbols = vec![
            MetadataSymbol::future("BTC-PERPETUAL", QuoteCurrency::Usd, 210838, 0, 1),
            MetadataSymbol::spot("BTC_USDC", QuoteCurrency::Usdc, 1001, 4, 2),
        ];
        if include_extra {
            symbols.push(MetadataSymbol::future("BTC-25SEP26", QuoteCurrency::Usd, 1, 0, 1));
        }
        SymbolRegistry::from_metadata(symbols).expect("valid test registry")
    }

    #[test]
    fn removed_in_flight_subscription_emits_compensating_unsubscribe() {
        let old = registry(true);
        let next = registry(false);
        let key = SubscriptionKey::market(
            MarketKey::future("BTC-25SEP26", QuoteCurrency::Usd),
            FeedChannel::Trades,
        );
        let mut session = SubscriptionSession::from_registry(MockTransport::new(), &old);

        session.refresh().expect("initial requests");
        session.reconcile(&next);
        let report = session.refresh().expect("removal request");

        assert!(report.unsubscribed.contains(&key));
        assert!(session.transport().messages().iter().any(|message| {
            let Ok(message) = serde_json::from_str::<Value>(message) else {
                return false;
            };
            message.get("method") == Some(&json!("public/unsubscribe"))
                && message["params"]["channels"]
                    == json!(["trades.BTC-25SEP26.100ms"])
        }));
    }

    #[test]
    fn rejected_subscription_can_be_retried_without_stale_in_flight_state() {
        let registry = registry(false);
        let key = SubscriptionKey::market(MarketKey::btc_perpetual(), FeedChannel::Book);
        let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
        session.refresh().expect("initial requests");

        let rejected = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":"book.BTC-PERPETUAL.none.10.100ms","success":false,"error":"temporarily unavailable"}}"#;
        assert!(matches!(
            session.handle_message(rejected),
            Ok(SessionEvent::Rejected { key: ref rejected_key, .. }) if rejected_key == &key
        ));
        assert!(session.retry_rejected(&key));
        let report = session.refresh().expect("retry request");
        assert!(report.subscribed.contains(&key));
        assert!(session.pending_subscriptions().contains(&key));
    }

    #[test]
    fn deribit_subscription_result_is_acknowledged() {
        let registry = registry(false);
        let key = SubscriptionKey::market(MarketKey::btc_perpetual(), FeedChannel::Book);
        let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
        session.refresh().expect("initial requests");
        let event = session
            .handle_message(
                r#"{"jsonrpc":"2.0","id":1,"result":["book.BTC-PERPETUAL.none.10.100ms"]}"#,
            )
            .expect("handle subscription result");
        assert_eq!(event, SessionEvent::Acknowledged(key));
    }

    #[test]
    fn deribit_market_data_notification_is_ignored_by_session() {
        let registry = registry(false);
        let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
        session.refresh().expect("initial requests");
        let event = session
            .handle_message(
                r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL.none.10.100ms","data":{"bids":[]}}}"#,
            )
            .expect("handle market data");
        assert_eq!(event, SessionEvent::Ignored);
    }

    #[test]
    fn reconnect_replays_full_desired_set() {
        let registry = registry(false);
        let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
        let initial = session.refresh().expect("initial");
        assert!(!initial.subscribed.is_empty());
        for key in initial.subscribed.clone() {
            let channel = deribit_channel(&key).unwrap();
            let msg = format!(r#"{{"jsonrpc":"2.0","id":1,"result":["{channel}"]}}"#);
            let _ = session.handle_message(&msg).unwrap();
        }
        assert!(session.pending_subscriptions().is_empty());
        session.prepare_reconnect();
        assert_eq!(
            session.pending_subscriptions().len(),
            session.desired().len()
        );
        let replay = session.refresh().expect("replay");
        assert_eq!(replay.subscribed.len(), session.desired().len());
    }
}
