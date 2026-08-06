//! Shared feed state: registry, subscription progress, readiness, counters.

use lighter_types::{FeedEvent, RegistrySnapshot, SubscriptionKey, SubscriptionState, SymbolRegistry};
use std::collections::BTreeSet;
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

pub struct FeedCore {
    registry: SymbolRegistry,
    subscriptions: SubscriptionState,
    metadata_ready: bool,
    ws_connected: bool,
    events: u64,
    unknown_events: u64,
}

impl FeedCore {
    pub fn new(snapshot: RegistrySnapshot) -> Result<Self, FeedCoreError> {
        Self::from_registry(SymbolRegistry::new(snapshot.symbols).map_err(|e| FeedCoreError::Registry(e.to_string()))?)
    }

    pub fn from_registry(registry: SymbolRegistry) -> Result<Self, FeedCoreError> {
        let subscriptions = SubscriptionState::from_registry(&registry);
        Ok(Self { registry, subscriptions, metadata_ready: true, ws_connected: false, events: 0, unknown_events: 0 })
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
    pub fn desired_subscriptions(&self) -> &BTreeSet<SubscriptionKey> {
        self.subscriptions.desired()
    }
    pub fn acknowledge<I: IntoIterator<Item = SubscriptionKey>>(&mut self, keys: I) {
        self.subscriptions.mark_acknowledged(keys);
    }
    pub fn acknowledge_all(&mut self) {
        let keys: Vec<_> = self.desired_subscriptions().iter().copied().collect();
        self.acknowledge(keys);
    }
    pub fn mark_connected(&mut self) {
        self.ws_connected = true;
    }
    pub fn mark_disconnected(&mut self) {
        self.ws_connected = false;
        self.subscriptions.on_disconnect();
    }
    pub fn set_metadata_ready(&mut self, ready: bool) {
        self.metadata_ready = ready;
    }
    pub fn replace_registry(&mut self, registry: SymbolRegistry) {
        self.registry = registry;
        self.subscriptions.set_registry(&self.registry);
        self.metadata_ready = true;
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

    /// Count an event that is about to be published; events for symbols
    /// outside the registry are tracked separately.
    pub fn apply_event(&mut self, event: &FeedEvent) {
        self.events = self.events.saturating_add(1);
        if !event.symbol().is_empty() && self.registry.lookup_symbol(event.symbol()).is_none() {
            self.unknown_events = self.unknown_events.saturating_add(1);
        }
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
}
