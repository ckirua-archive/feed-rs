use bybit_types::{
    FeedEvent, RegistrySnapshot, SubscriptionKey, SubscriptionState, SymbolRegistry,
};
use std::collections::{BTreeSet, VecDeque};
use thiserror::Error;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Readiness {
    WaitingMetadata,
    WaitingConnection,
    WaitingSubscriptions,
    Ready,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FeedHealth {
    pub events: u64,
    pub unknown_events: u64,
    pub metadata_ready: bool,
    pub ws_connected: bool,
    pub desired: usize,
    pub acknowledged: usize,
}

#[derive(Debug, Error)]
pub enum FeedCoreError {
    #[error("registry error: {0}")]
    Registry(String),
}

/// Shared in-memory state: registry, subscription bookkeeping, counters, and a
/// bounded ring of recent events for diagnostics.
pub struct FeedCore {
    registry: SymbolRegistry,
    subscriptions: SubscriptionState,
    metadata_ready: bool,
    ws_connected: bool,
    events: u64,
    unknown_events: u64,
    events_ring: VecDeque<FeedEvent>,
    ring_capacity: usize,
}

impl FeedCore {
    pub fn new(snapshot: RegistrySnapshot) -> Result<Self, FeedCoreError> {
        Self::from_registry(
            SymbolRegistry::new(snapshot.symbols)
                .map_err(|e| FeedCoreError::Registry(e.to_string()))?,
        )
    }
    pub fn from_registry(registry: SymbolRegistry) -> Result<Self, FeedCoreError> {
        let subscriptions = SubscriptionState::from_registry(&registry);
        Ok(Self {
            registry,
            subscriptions,
            metadata_ready: true,
            ws_connected: false,
            events: 0,
            unknown_events: 0,
            events_ring: VecDeque::new(),
            ring_capacity: 256,
        })
    }
    pub fn with_ring_capacity(mut self, capacity: usize) -> Self {
        self.ring_capacity = capacity.max(1);
        self
    }
    pub fn registry(&self) -> &SymbolRegistry {
        &self.registry
    }
    pub fn registry_snapshot(&self) -> RegistrySnapshot {
        self.registry.snapshot()
    }
    pub fn subscriptions(&self) -> &SubscriptionState {
        &self.subscriptions
    }
    pub fn subscriptions_mut(&mut self) -> &mut SubscriptionState {
        &mut self.subscriptions
    }
    pub fn desired_subscriptions(&self) -> &BTreeSet<SubscriptionKey> {
        self.subscriptions.desired()
    }
    pub fn acknowledge<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) {
        self.subscriptions.mark_acknowledged(keys)
    }
    pub fn acknowledge_all(&mut self) {
        let keys = self
            .desired_subscriptions()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        self.acknowledge(keys);
    }
    pub fn mark_connected(&mut self) {
        self.ws_connected = true
    }
    pub fn mark_disconnected(&mut self) {
        self.ws_connected = false;
        self.subscriptions.on_disconnect()
    }
    pub fn set_metadata_ready(&mut self, ready: bool) {
        self.metadata_ready = ready
    }
    pub fn readiness(&self) -> Readiness {
        if !self.metadata_ready || self.registry.is_empty() {
            Readiness::WaitingMetadata
        } else if !self.ws_connected {
            Readiness::WaitingConnection
        } else if !self.subscriptions.pending_subscribe().is_empty() {
            Readiness::WaitingSubscriptions
        } else {
            Readiness::Ready
        }
    }
    pub fn is_ready(&self) -> bool {
        self.readiness() == Readiness::Ready
    }
    pub fn apply_event(&mut self, event: FeedEvent) {
        self.events = self.events.saturating_add(1);
        if !event.symbol().is_empty() && self.registry.lookup_symbol(event.symbol()).is_none() {
            self.unknown_events = self.unknown_events.saturating_add(1);
        }
        if self.events_ring.len() >= self.ring_capacity {
            self.events_ring.pop_front();
        }
        self.events_ring.push_back(event)
    }
    pub fn drain_events(&mut self) -> impl Iterator<Item = FeedEvent> + '_ {
        self.events_ring.drain(..)
    }
    pub fn health(&self) -> FeedHealth {
        FeedHealth {
            events: self.events,
            unknown_events: self.unknown_events,
            metadata_ready: self.metadata_ready,
            ws_connected: self.ws_connected,
            desired: self.desired_subscriptions().len(),
            acknowledged: self.subscriptions.acknowledged().len(),
        }
    }
    pub fn replace_registry(&mut self, registry: SymbolRegistry) {
        self.registry = registry;
        self.subscriptions.set_registry(&self.registry);
        self.metadata_ready = true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bybit_types::MetadataSymbol;

    #[test]
    fn readiness_progresses_metadata_connection_subscriptions() {
        let registry =
            SymbolRegistry::from_metadata([MetadataSymbol::linear("BTCUSDT", "linear")]).unwrap();
        let mut core = FeedCore::from_registry(registry).unwrap();
        assert_eq!(core.readiness(), Readiness::WaitingConnection);
        core.mark_connected();
        assert_eq!(core.readiness(), Readiness::WaitingSubscriptions);
        core.acknowledge_all();
        assert_eq!(core.readiness(), Readiness::Ready);
        core.mark_disconnected();
        assert_eq!(core.readiness(), Readiness::WaitingConnection);
        assert!(!core.subscriptions().pending_subscribe().is_empty());
    }

    #[test]
    fn unknown_symbols_are_counted_and_ring_is_bounded() {
        let registry =
            SymbolRegistry::from_metadata([MetadataSymbol::linear("BTCUSDT", "linear")]).unwrap();
        let mut core = FeedCore::from_registry(registry)
            .unwrap()
            .with_ring_capacity(2);
        for symbol in ["BTCUSDT", "MYSTERYUSDT", "BTCUSDT"] {
            core.apply_event(FeedEvent::Trade {
                symbol: symbol.to_owned(),
                price: 1.0,
                quantity: 1.0,
                timestamp_ms: 1,
            });
        }
        let health = core.health();
        assert_eq!(health.events, 3);
        assert_eq!(health.unknown_events, 1);
        assert_eq!(core.drain_events().count(), 2);
    }
}
