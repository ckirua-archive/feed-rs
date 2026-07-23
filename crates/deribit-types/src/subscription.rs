use crate::{MarketKey, SymbolRegistry};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// BTC DVOL indexes always subscribed alongside the instrument channels.
pub const BTC_VOLATILITY_INDEXES: [&str; 2] = ["btc_usd", "btc_usdc"];

/// Deribit price indexes for BTC quote bases we trade / spot against.
pub const BTC_PRICE_INDEXES: [&str; 4] = ["btc_usd", "btc_usdc", "btc_usdt", "btc_usde"];

/// Estimated expiration/delivery price indexes (inverse BTC futures settle on USD).
pub const BTC_ESTIMATED_EXPIRATION_INDEXES: [&str; 1] = ["btc_usd"];

/// Global `instrument.state.{kind}.{currency}` subscriptions.
///
/// Includes `option` so we observe BTC/USDC option lifecycle without
/// subscribing to option books/trades/tickers.
pub const BTC_INSTRUMENT_STATE: [(&str, &str); 5] = [
    ("future", "BTC"),
    ("future", "USDC"),
    ("spot", "BTC"),
    ("option", "BTC"),
    ("option", "USDC"),
];

/// True when the Deribit instrument name is a perpetual (funding channel applies).
pub fn is_perpetual_instrument(instrument_name: &str) -> bool {
    instrument_name.contains("PERPETUAL")
}

/// Deribit public channels subscribed by the feed.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum FeedChannel {
    Book,
    Trades,
    Ticker,
    /// Per-instrument funding/interest: `perpetual.{name}.100ms`.
    Perpetual,
    /// Global `deribit_volatility_index.{index_name}` (no instrument market).
    VolatilityIndex { index_name: String },
    /// Global `deribit_price_index.{index_name}`.
    PriceIndex { index_name: String },
    /// Global `estimated_expiration_price.{index_name}`.
    EstimatedExpirationPrice { index_name: String },
    /// Global `instrument.state.{kind}.{currency}` lifecycle feed.
    InstrumentState { kind: String, currency: String },
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct SubscriptionKey {
    pub market: Option<MarketKey>,
    pub channel: FeedChannel,
}

impl SubscriptionKey {
    pub fn global(channel: FeedChannel) -> Self {
        Self {
            market: None,
            channel,
        }
    }
    pub fn market(market: MarketKey, channel: FeedChannel) -> Self {
        Self {
            market: Some(market),
            channel,
        }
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

    pub fn from_complete_registry(registry: &SymbolRegistry) -> Self {
        Self::from_registry(registry)
    }

    pub fn set_registry(&mut self, registry: &SymbolRegistry) {
        let next = desired_for_registry(registry);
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
    pub fn pending(&self) -> BTreeSet<SubscriptionKey> {
        self.pending_subscribe
            .union(&self.pending_unsubscribe)
            .cloned()
            .collect()
    }
    pub fn missing_acknowledgements(&self) -> BTreeSet<SubscriptionKey> {
        self.desired
            .difference(&self.acknowledged)
            .cloned()
            .collect()
    }
    pub fn subscribe_delta(&self) -> Vec<SubscriptionKey> {
        self.pending_subscribe.iter().cloned().collect()
    }
    pub fn unsubscribe_delta(&self) -> Vec<SubscriptionKey> {
        self.pending_unsubscribe.iter().cloned().collect()
    }

    pub fn mark_acknowledged<I>(&mut self, keys: I)
    where
        I: IntoIterator<Item = SubscriptionKey>,
    {
        for key in keys {
            if self.desired.contains(&key) {
                self.acknowledged.insert(key.clone());
                self.pending_subscribe.remove(&key);
            }
        }
    }
    pub fn acknowledge(&mut self, key: SubscriptionKey) {
        self.mark_acknowledged([key]);
    }

    pub fn mark_rejected<I>(&mut self, keys: I)
    where
        I: IntoIterator<Item = SubscriptionKey>,
    {
        for key in keys {
            self.acknowledged.remove(&key);
            if self.desired.contains(&key) {
                self.pending_subscribe.insert(key);
            }
        }
    }
    pub fn reject(&mut self, key: SubscriptionKey) {
        self.mark_rejected([key]);
    }

    pub fn mark_unacknowledged<I>(&mut self, keys: I)
    where
        I: IntoIterator<Item = SubscriptionKey>,
    {
        for key in keys {
            self.acknowledged.remove(&key);
            self.pending_unsubscribe.remove(&key);
            if self.desired.contains(&key) {
                self.pending_subscribe.insert(key);
            }
        }
    }

    pub fn mark_unsubscribed<I>(&mut self, keys: I)
    where
        I: IntoIterator<Item = SubscriptionKey>,
    {
        for key in keys {
            self.acknowledged.remove(&key);
            self.pending_unsubscribe.remove(&key);
        }
    }

    /// Transport acknowledgements are ephemeral; desired subscriptions survive reconnect.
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
    let mut desired = BTreeSet::new();
    for symbol in registry.symbols().iter().filter(|symbol| symbol.is_active()) {
        desired.insert(SubscriptionKey::market(
            symbol.key.clone(),
            FeedChannel::Book,
        ));
        desired.insert(SubscriptionKey::market(
            symbol.key.clone(),
            FeedChannel::Trades,
        ));
        desired.insert(SubscriptionKey::market(
            symbol.key.clone(),
            FeedChannel::Ticker,
        ));
        if is_perpetual_instrument(&symbol.key.instrument_name) {
            desired.insert(SubscriptionKey::market(
                symbol.key.clone(),
                FeedChannel::Perpetual,
            ));
        }
    }
    for index_name in BTC_VOLATILITY_INDEXES {
        desired.insert(SubscriptionKey::global(FeedChannel::VolatilityIndex {
            index_name: index_name.to_owned(),
        }));
    }
    for index_name in BTC_PRICE_INDEXES {
        desired.insert(SubscriptionKey::global(FeedChannel::PriceIndex {
            index_name: index_name.to_owned(),
        }));
    }
    for index_name in BTC_ESTIMATED_EXPIRATION_INDEXES {
        desired.insert(SubscriptionKey::global(FeedChannel::EstimatedExpirationPrice {
            index_name: index_name.to_owned(),
        }));
    }
    for (kind, currency) in BTC_INSTRUMENT_STATE {
        desired.insert(SubscriptionKey::global(FeedChannel::InstrumentState {
            kind: kind.to_owned(),
            currency: currency.to_owned(),
        }));
    }
    desired
}
