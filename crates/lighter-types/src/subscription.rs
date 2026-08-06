use crate::identity::MarketId;
use crate::registry::SymbolRegistry;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Launch channels: trades plus top-of-book (`ticker`). Full-depth
/// `order_book` subscriptions are deliberately excluded from the first slice.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum FeedChannel { Trades, Ticker }

impl FeedChannel {
    /// Wire prefix used in subscribe requests (`trade/{id}`) and update
    /// channels (`trade:{id}`).
    pub const fn wire_name(self) -> &'static str {
        match self { Self::Trades => "trade", Self::Ticker => "ticker" }
    }
    pub fn from_wire(name: &str) -> Option<Self> {
        match name { "trade" => Some(Self::Trades), "ticker" => Some(Self::Ticker), _ => None }
    }
}

/// One desired websocket subscription, keyed by Lighter's numeric market index.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct SubscriptionKey { pub market_id: MarketId, pub channel: FeedChannel }
impl SubscriptionKey {
    pub fn new(market_id: MarketId, channel: FeedChannel) -> Self { Self { market_id, channel } }
}

/// Tracks desired versus acknowledged subscriptions across reconnects.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionState {
    desired: BTreeSet<SubscriptionKey>,
    acknowledged: BTreeSet<SubscriptionKey>,
    #[serde(skip)] pending_subscribe: BTreeSet<SubscriptionKey>,
}
impl SubscriptionState {
    pub fn new() -> Self { Self::default() }
    pub fn from_registry(registry: &SymbolRegistry) -> Self { let mut state = Self::new(); state.set_registry(registry); state }
    pub fn set_registry(&mut self, registry: &SymbolRegistry) {
        let next = desired_for_registry(registry);
        self.pending_subscribe = next.difference(&self.acknowledged).cloned().collect();
        self.desired = next;
    }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { &self.desired }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> { &self.acknowledged }
    pub fn pending_subscribe(&self) -> &BTreeSet<SubscriptionKey> { &self.pending_subscribe }
    pub fn acknowledge(&mut self, key: SubscriptionKey) {
        if self.desired.contains(&key) { self.acknowledged.insert(key); self.pending_subscribe.remove(&key); }
    }
    pub fn mark_acknowledged<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) {
        for key in keys { self.acknowledge(key); }
    }
    pub fn on_disconnect(&mut self) {
        self.acknowledged.clear();
        self.pending_subscribe = self.desired.clone();
    }
}

fn desired_for_registry(registry: &SymbolRegistry) -> BTreeSet<SubscriptionKey> {
    registry
        .symbols()
        .iter()
        .filter(|s| s.is_active())
        .flat_map(|s| [FeedChannel::Trades, FeedChannel::Ticker].into_iter().map(move |channel| SubscriptionKey::new(s.market_id, channel)))
        .collect()
}
