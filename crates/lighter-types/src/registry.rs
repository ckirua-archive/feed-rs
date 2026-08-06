use crate::identity::{MarketId, MarketKey, SymbolId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

/// Normalized discovery input built from `GET /api/v1/orderBooks` rows.
/// REST JSON parsing belongs in the feed crate; this type is already typed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetadataSymbol {
    pub key: MarketKey,
    /// Lighter's numeric market index used by websocket channels.
    pub market_id: MarketId,
    #[serde(default)] pub size_decimals: u8,
    #[serde(default)] pub price_decimals: u8,
    #[serde(default)] pub min_base_amount: Option<String>,
    #[serde(default)] pub min_quote_amount: Option<String>,
    #[serde(default = "default_active")] pub active: bool,
}
fn default_active() -> bool { true }

impl MetadataSymbol {
    pub fn perp(symbol: impl Into<String>, market_id: MarketId) -> Self {
        Self { key: MarketKey::perp(symbol), market_id, size_decimals: 0, price_decimals: 0, min_base_amount: None, min_quote_amount: None, active: true }
    }
    pub fn spot(symbol: impl Into<String>, market_id: MarketId) -> Self {
        Self { key: MarketKey::spot(symbol), market_id, size_decimals: 0, price_decimals: 0, min_base_amount: None, min_quote_amount: None, active: true }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Symbol {
    pub key: MarketKey,
    pub id: SymbolId,
    pub market_id: MarketId,
    pub size_decimals: u8,
    pub price_decimals: u8,
    pub min_base_amount: Option<String>,
    pub min_quote_amount: Option<String>,
    pub active: bool,
}
impl Symbol {
    pub fn is_active(&self) -> bool { self.active }
    pub fn symbol(&self) -> &str { &self.key.symbol }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegistrySnapshot { pub symbols: Vec<Symbol> }
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegistryDiff { pub added: Vec<Symbol>, pub removed: Vec<Symbol>, pub changed: Vec<SymbolChange> }
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SymbolChange { pub before: Symbol, pub after: Symbol }

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RegistryError {
    #[error("invalid identity for {key}: {reason}")] InvalidIdentity { key: String, reason: String },
    #[error("duplicate market identity: {0}")] DuplicateMarket(MarketKey),
    #[error("duplicate market index: {0}")] DuplicateMarketId(MarketId),
    #[error("duplicate symbol ID: {0}")] DuplicateSymbol(SymbolId),
}

/// Deterministic symbol registry ordered by market key. Symbol IDs are stable
/// across refreshes when the previous registry is supplied.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SymbolRegistry { symbols: Vec<Symbol> }

impl SymbolRegistry {
    pub fn new(mut symbols: Vec<Symbol>) -> Result<Self, RegistryError> {
        symbols.sort_by(|a, b| a.key.cmp(&b.key));
        let registry = Self { symbols };
        registry.validate_integrity()?;
        Ok(registry)
    }
    pub fn from_metadata<I: IntoIterator<Item = MetadataSymbol>>(entries: I) -> Result<Self, RegistryError> { Self::from_metadata_with_previous(entries, None) }
    pub fn from_metadata_with_previous<I: IntoIterator<Item = MetadataSymbol>>(entries: I, previous: Option<&Self>) -> Result<Self, RegistryError> {
        let mut entries: Vec<_> = entries.into_iter().collect();
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        let mut used = BTreeSet::new();
        let mut next = previous.and_then(|p| p.symbols.iter().map(|s| s.id.0).max()).unwrap_or(0).saturating_add(1);
        let mut symbols = Vec::with_capacity(entries.len());
        for entry in entries {
            let key = entry.key.canonical_name().to_string();
            entry.key.validate().map_err(|e| RegistryError::InvalidIdentity { key: key.clone(), reason: e.to_string() })?;
            if !used.insert(entry.key.clone()) { return Err(RegistryError::DuplicateMarket(entry.key)); }
            let id = previous.and_then(|p| p.lookup(&entry.key).map(|s| s.id)).unwrap_or_else(|| { let id = SymbolId(next); next = next.saturating_add(1); id });
            symbols.push(Symbol { key: entry.key, id, market_id: entry.market_id, size_decimals: entry.size_decimals, price_decimals: entry.price_decimals, min_base_amount: entry.min_base_amount, min_quote_amount: entry.min_quote_amount, active: entry.active });
        }
        Self::new(symbols)
    }
    pub fn snapshot(&self) -> RegistrySnapshot { RegistrySnapshot { symbols: self.symbols.clone() } }
    pub fn symbols(&self) -> &[Symbol] { &self.symbols }
    pub fn len(&self) -> usize { self.symbols.len() }
    pub fn is_empty(&self) -> bool { self.symbols.is_empty() }
    pub fn lookup(&self, key: &MarketKey) -> Option<&Symbol> { self.symbols.binary_search_by(|s| s.key.cmp(key)).ok().map(|i| &self.symbols[i]) }
    pub fn lookup_symbol(&self, symbol: &str) -> Option<&Symbol> { self.symbols.iter().find(|s| s.key.symbol == symbol) }
    pub fn lookup_market_id(&self, market_id: MarketId) -> Option<&Symbol> { self.symbols.iter().find(|s| s.market_id == market_id) }
    pub fn validate(&self) -> Result<(), RegistryError> { self.validate_integrity() }
    fn validate_integrity(&self) -> Result<(), RegistryError> {
        let mut keys = BTreeSet::new();
        let mut ids = BTreeSet::new();
        let mut market_ids = BTreeSet::new();
        for symbol in &self.symbols {
            symbol.key.validate().map_err(|e| RegistryError::InvalidIdentity { key: symbol.key.symbol.clone(), reason: e.to_string() })?;
            if !keys.insert(symbol.key.clone()) { return Err(RegistryError::DuplicateMarket(symbol.key.clone())); }
            if !ids.insert(symbol.id) { return Err(RegistryError::DuplicateSymbol(symbol.id)); }
            if !market_ids.insert(symbol.market_id) { return Err(RegistryError::DuplicateMarketId(symbol.market_id)); }
        }
        Ok(())
    }
    pub fn diff(previous: &Self, current: &Self) -> RegistryDiff {
        let old: BTreeMap<_, _> = previous.symbols.iter().map(|s| (&s.key, s)).collect();
        let new: BTreeMap<_, _> = current.symbols.iter().map(|s| (&s.key, s)).collect();
        let mut diff = RegistryDiff::default();
        for (key, symbol) in &new {
            match old.get(key) {
                Some(before) if *before != *symbol => diff.changed.push(SymbolChange { before: (*before).clone(), after: (*symbol).clone() }),
                Some(_) => {}
                None => diff.added.push((*symbol).clone()),
            }
        }
        for (key, symbol) in &old {
            if !new.contains_key(key) { diff.removed.push((*symbol).clone()); }
        }
        diff
    }
}
