use crate::universe::major_rank;
use crate::{MarketKey, QuoteCurrency, Symbol, SymbolRegistry};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Default depth5 budget within the capped universe (majors-first proxy for
/// volume). Keeps partial-book traffic bounded relative to trades+bookTicker.
pub const DEFAULT_DEPTH5_MAX_SYMBOLS: usize = 20;

/// Public channels: trades, bookTicker, and optional bounded `@depth5@100ms`
/// on the top-N majors within the symbol cap.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum FeedChannel {
    Trades,
    Ticker,
    /// Partial book depth (5 levels @ 100ms). Not full infinite L2.
    Depth5,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct SubscriptionKey {
    pub market: MarketKey,
    pub channel: FeedChannel,
}
impl SubscriptionKey {
    pub fn new(market: MarketKey, channel: FeedChannel) -> Self { Self { market, channel } }
    pub fn market(market: MarketKey, channel: FeedChannel) -> Self { Self::new(market, channel) }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionState {
    desired: BTreeSet<SubscriptionKey>,
    acknowledged: BTreeSet<SubscriptionKey>,
    #[serde(skip)] pending_subscribe: BTreeSet<SubscriptionKey>,
    #[serde(skip)] pending_unsubscribe: BTreeSet<SubscriptionKey>,
    /// How many active markets (majors-first) also subscribe to Depth5.
    #[serde(default = "default_depth5_max")]
    depth5_max_symbols: usize,
}
fn default_depth5_max() -> usize { DEFAULT_DEPTH5_MAX_SYMBOLS }

impl Default for SubscriptionState {
    fn default() -> Self {
        Self {
            desired: BTreeSet::new(),
            acknowledged: BTreeSet::new(),
            pending_subscribe: BTreeSet::new(),
            pending_unsubscribe: BTreeSet::new(),
            depth5_max_symbols: DEFAULT_DEPTH5_MAX_SYMBOLS,
        }
    }
}

impl SubscriptionState {
    pub fn new() -> Self { Self::default() }
    pub fn from_registry(registry: &SymbolRegistry) -> Self {
        Self::from_registry_with_depth(registry, DEFAULT_DEPTH5_MAX_SYMBOLS)
    }
    pub fn from_registry_with_depth(registry: &SymbolRegistry, depth5_max_symbols: usize) -> Self {
        let mut state = Self::new();
        state.depth5_max_symbols = depth5_max_symbols;
        state.set_registry(registry);
        state
    }
    pub fn depth5_max_symbols(&self) -> usize { self.depth5_max_symbols }
    pub fn set_depth5_max_symbols(&mut self, depth5_max_symbols: usize) {
        self.depth5_max_symbols = depth5_max_symbols;
    }
    pub fn set_registry(&mut self, registry: &SymbolRegistry) {
        let next = desired_for_registry(registry, self.depth5_max_symbols);
        self.pending_unsubscribe = self.acknowledged.difference(&next).cloned().collect();
        self.pending_subscribe = next.difference(&self.acknowledged).cloned().collect();
        self.desired = next;
    }
    pub fn reconcile(&mut self, registry: &SymbolRegistry) { self.set_registry(registry); }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { &self.desired }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> { &self.acknowledged }
    pub fn pending_subscribe(&self) -> &BTreeSet<SubscriptionKey> { &self.pending_subscribe }
    pub fn pending_unsubscribe(&self) -> &BTreeSet<SubscriptionKey> { &self.pending_unsubscribe }
    pub fn subscribe_delta(&self) -> Vec<SubscriptionKey> { self.pending_subscribe.iter().cloned().collect() }
    pub fn unsubscribe_delta(&self) -> Vec<SubscriptionKey> { self.pending_unsubscribe.iter().cloned().collect() }
    pub fn acknowledge(&mut self, key: SubscriptionKey) { if self.desired.contains(&key) { self.acknowledged.insert(key.clone()); self.pending_subscribe.remove(&key); } }
    pub fn mark_acknowledged<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) { for key in keys { self.acknowledge(key); } }
    pub fn reject(&mut self, key: SubscriptionKey) { self.acknowledged.remove(&key); if self.desired.contains(&key) { self.pending_subscribe.insert(key); } }
    pub fn mark_rejected<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) { for key in keys { self.reject(key); } }
    pub fn mark_unsubscribed<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) { for key in keys { self.acknowledged.remove(&key); self.pending_unsubscribe.remove(&key); } }
    pub fn clear_transport_acknowledgements(&mut self) { self.acknowledged.clear(); self.pending_unsubscribe.clear(); self.pending_subscribe = self.desired.clone(); }
    pub fn on_disconnect(&mut self) { self.clear_transport_acknowledgements(); }
}

fn desired_for_registry(registry: &SymbolRegistry, depth5_max_symbols: usize) -> BTreeSet<SubscriptionKey> {
    let active: Vec<&Symbol> = registry.symbols().iter().filter(|s| s.is_active()).collect();
    let depth_markets = depth5_markets(&active, depth5_max_symbols);
    active.into_iter().flat_map(|s| {
        let market = s.key.clone();
        let mut channels = vec![FeedChannel::Trades, FeedChannel::Ticker];
        if depth_markets.contains(&market) {
            channels.push(FeedChannel::Depth5);
        }
        channels.into_iter().map(move |channel| SubscriptionKey::new(market.clone(), channel))
    }).collect()
}

/// Select up to `max` active markets for Depth5: futures before spot, then
/// majors-first (volume proxy without a live ticker call).
fn depth5_markets(active: &[&Symbol], max: usize) -> BTreeSet<MarketKey> {
    if max == 0 {
        return BTreeSet::new();
    }
    let mut ranked = active.to_vec();
    ranked.sort_by(|a, b| {
        a.key.kind.cmp(&b.key.kind)
            .then_with(|| depth_rank(a).cmp(&depth_rank(b)))
            .then_with(|| a.key.symbol.cmp(&b.key.symbol))
    });
    ranked.into_iter().take(max).map(|s| s.key.clone()).collect()
}

fn depth_rank(symbol: &Symbol) -> (usize, usize) {
    let base = symbol.base.as_deref().unwrap_or("");
    let quote = symbol.quote.unwrap_or(QuoteCurrency::Other);
    if base.is_empty() {
        // Fall back to peeling a known quote suffix from the ticker.
        let upper = symbol.key.symbol.to_ascii_uppercase();
        for (suffix, q) in [("USDT", QuoteCurrency::Usdt), ("USDC", QuoteCurrency::Usdc)] {
            if let Some(base) = upper.strip_suffix(suffix) {
                return major_rank(base, q);
            }
        }
        return (usize::MAX, usize::MAX);
    }
    major_rank(base, quote)
}
