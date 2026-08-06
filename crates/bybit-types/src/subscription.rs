use crate::{MarketKey, SymbolRegistry};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Public channels: trades, ticker, and bounded top-of-book depth
/// (`orderbook.1`). Deeper books (`.50`/`.200`) stay out of scope.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum FeedChannel {
    Trades,
    Ticker,
    /// Bybit v5 `orderbook.1.<symbol>` — one level per side.
    Orderbook1,
}

impl FeedChannel {
    /// Bybit v5 public topic for this channel and symbol.
    pub fn topic(&self, symbol: &str) -> String {
        match self {
            Self::Trades => format!("publicTrade.{symbol}"),
            Self::Ticker => format!("tickers.{symbol}"),
            Self::Orderbook1 => format!("orderbook.1.{symbol}"),
        }
    }
    /// Parse a Bybit v5 public topic for launch channels.
    pub fn from_topic(topic: &str) -> Option<(Self, &str)> {
        if let Some(symbol) = topic.strip_prefix("publicTrade.") {
            return Some((Self::Trades, symbol));
        }
        if let Some(symbol) = topic.strip_prefix("tickers.") {
            return Some((Self::Ticker, symbol));
        }
        if let Some(symbol) = topic.strip_prefix("orderbook.1.") {
            return Some((Self::Orderbook1, symbol));
        }
        None
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct SubscriptionKey {
    pub market: MarketKey,
    pub channel: FeedChannel,
}
impl SubscriptionKey {
    pub fn new(market: MarketKey, channel: FeedChannel) -> Self {
        Self { market, channel }
    }
    /// Bybit v5 topic string for this subscription.
    pub fn topic(&self) -> String {
        self.channel.topic(&self.market.symbol)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionState {
    desired: BTreeSet<SubscriptionKey>,
    acknowledged: BTreeSet<SubscriptionKey>,
    #[serde(skip)]
    pending_subscribe: BTreeSet<SubscriptionKey>,
    #[serde(skip)]
    pending_unsubscribe: BTreeSet<SubscriptionKey>,
}
impl SubscriptionState {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn from_registry(registry: &SymbolRegistry) -> Self {
        let mut state = Self::new();
        state.set_registry(registry);
        state
    }
    pub fn set_registry(&mut self, registry: &SymbolRegistry) {
        self.set_desired(desired_for_registry(registry));
    }
    pub fn set_desired<I: IntoIterator<Item = SubscriptionKey>>(&mut self, desired: I) {
        let next: BTreeSet<SubscriptionKey> = desired.into_iter().collect();
        self.pending_unsubscribe = self.acknowledged.difference(&next).cloned().collect();
        self.pending_subscribe = next.difference(&self.acknowledged).cloned().collect();
        self.desired = next;
    }
    pub fn reconcile(&mut self, registry: &SymbolRegistry) {
        self.set_registry(registry);
    }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> {
        &self.desired
    }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> {
        &self.acknowledged
    }
    pub fn pending_subscribe(&self) -> &BTreeSet<SubscriptionKey> {
        &self.pending_subscribe
    }
    pub fn pending_unsubscribe(&self) -> &BTreeSet<SubscriptionKey> {
        &self.pending_unsubscribe
    }
    pub fn subscribe_delta(&self) -> Vec<SubscriptionKey> {
        self.pending_subscribe.iter().cloned().collect()
    }
    pub fn unsubscribe_delta(&self) -> Vec<SubscriptionKey> {
        self.pending_unsubscribe.iter().cloned().collect()
    }
    pub fn acknowledge(&mut self, key: SubscriptionKey) {
        if self.desired.contains(&key) {
            self.acknowledged.insert(key.clone());
            self.pending_subscribe.remove(&key);
        }
    }
    pub fn mark_acknowledged<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) {
        for key in keys {
            self.acknowledge(key);
        }
    }
    pub fn reject(&mut self, key: SubscriptionKey) {
        self.acknowledged.remove(&key);
        if self.desired.contains(&key) {
            self.pending_subscribe.insert(key);
        }
    }
    pub fn mark_rejected<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) {
        for key in keys {
            self.reject(key);
        }
    }
    pub fn mark_unsubscribed<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) {
        for key in keys {
            self.acknowledged.remove(&key);
            self.pending_unsubscribe.remove(&key);
        }
    }
    pub fn clear_transport_acknowledgements(&mut self) {
        self.acknowledged.clear();
        self.pending_unsubscribe.clear();
        self.pending_subscribe = self.desired.clone();
    }
    pub fn on_disconnect(&mut self) {
        self.clear_transport_acknowledgements();
    }
}
fn desired_for_registry(registry: &SymbolRegistry) -> BTreeSet<SubscriptionKey> {
    registry
        .symbols()
        .iter()
        .filter(|s| s.is_active())
        .flat_map(|s| {
            let market = s.key.clone();
            [FeedChannel::Trades, FeedChannel::Ticker, FeedChannel::Orderbook1]
                .into_iter()
                .map(move |channel| SubscriptionKey::new(market.clone(), channel))
        })
        .collect()
}
