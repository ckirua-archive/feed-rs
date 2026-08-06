use crate::fixed::Price;
use crate::identity::{MarketKey, SymbolId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AssetContextData {
    pub mark_price: Option<Price>,
    pub oracle_price: Option<Price>,
    pub funding: Option<Price>,
}

/// Normalized discovery input. REST JSON parsing belongs in discovery crates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetadataSymbol {
    pub key: MarketKey,
    #[serde(default)]
    pub instrument_type: String,
    #[serde(default)]
    pub base: Option<String>,
    #[serde(default)]
    pub quote: Option<String>,
    pub tradeable: bool,
    #[serde(default)]
    pub is_expired: bool,
    #[serde(default = "default_online")]
    pub online: bool,
}
fn default_online() -> bool {
    true
}
impl MetadataSymbol {
    pub fn linear(symbol: impl Into<String>, instrument_type: impl Into<String>) -> Self {
        Self {
            key: MarketKey::linear(symbol),
            instrument_type: instrument_type.into(),
            base: None,
            quote: None,
            tradeable: true,
            is_expired: false,
            online: true,
        }
    }
    pub fn spot(
        symbol: impl Into<String>,
        base: impl Into<String>,
        quote: impl Into<String>,
    ) -> Self {
        Self {
            key: MarketKey::spot(symbol),
            instrument_type: "spot".into(),
            base: Some(base.into()),
            quote: Some(quote.into()),
            tradeable: true,
            is_expired: false,
            online: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Symbol {
    pub key: MarketKey,
    pub id: SymbolId,
    pub instrument_type: String,
    pub base: Option<String>,
    pub quote: Option<String>,
    pub tradeable: bool,
    pub is_expired: bool,
    pub online: bool,
}
impl Symbol {
    pub fn is_active(&self) -> bool {
        self.tradeable && !self.is_expired && self.online
    }
    pub fn symbol(&self) -> &str {
        &self.key.symbol
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegistrySnapshot {
    pub symbols: Vec<Symbol>,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegistryDiff {
    pub added: Vec<Symbol>,
    pub removed: Vec<Symbol>,
    pub changed: Vec<SymbolChange>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SymbolChange {
    pub before: Symbol,
    pub after: Symbol,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RegistryError {
    #[error("invalid identity for {key}: {reason}")]
    InvalidIdentity { key: String, reason: String },
    #[error("duplicate market identity: {0}")]
    DuplicateMarket(MarketKey),
    #[error("duplicate symbol ID: {0}")]
    DuplicateSymbol(SymbolId),
    #[error("registry is empty")]
    Empty,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SymbolRegistry {
    symbols: Vec<Symbol>,
}
impl SymbolRegistry {
    pub fn new(mut symbols: Vec<Symbol>) -> Result<Self, RegistryError> {
        symbols.sort_by(|a, b| a.key.cmp(&b.key));
        let registry = Self { symbols };
        registry.validate_integrity()?;
        Ok(registry)
    }
    pub fn from_metadata<I: IntoIterator<Item = MetadataSymbol>>(
        entries: I,
    ) -> Result<Self, RegistryError> {
        Self::from_metadata_with_previous(entries, None)
    }
    pub fn from_metadata_with_previous<I: IntoIterator<Item = MetadataSymbol>>(
        entries: I,
        previous: Option<&Self>,
    ) -> Result<Self, RegistryError> {
        let mut entries: Vec<_> = entries.into_iter().collect();
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        let mut used = BTreeSet::new();
        let mut next = previous
            .and_then(|p| p.symbols.iter().map(|s| s.id.0).max())
            .unwrap_or(0)
            .saturating_add(1);
        let mut symbols = Vec::with_capacity(entries.len());
        for entry in entries {
            let key = entry.key.canonical_name().to_string();
            entry
                .key
                .validate()
                .map_err(|e| RegistryError::InvalidIdentity {
                    key: key.clone(),
                    reason: e.to_string(),
                })?;
            if !used.insert(entry.key.clone()) {
                return Err(RegistryError::DuplicateMarket(entry.key));
            }
            let id = previous
                .and_then(|p| p.lookup(&entry.key).map(|s| s.id))
                .unwrap_or_else(|| {
                    let id = SymbolId(next);
                    next = next.saturating_add(1);
                    id
                });
            symbols.push(Symbol {
                key: entry.key,
                id,
                instrument_type: entry.instrument_type,
                base: entry.base,
                quote: entry.quote,
                tradeable: entry.tradeable,
                is_expired: entry.is_expired,
                online: entry.online,
            });
        }
        Self::new(symbols)
    }
    pub fn snapshot(&self) -> RegistrySnapshot {
        RegistrySnapshot {
            symbols: self.symbols.clone(),
        }
    }
    pub fn symbols(&self) -> &[Symbol] {
        &self.symbols
    }
    pub fn len(&self) -> usize {
        self.symbols.len()
    }
    pub fn is_empty(&self) -> bool {
        self.symbols.is_empty()
    }
    pub fn lookup(&self, key: &MarketKey) -> Option<&Symbol> {
        self.symbols
            .binary_search_by(|s| s.key.cmp(key))
            .ok()
            .map(|i| &self.symbols[i])
    }
    pub fn lookup_symbol(&self, symbol: &str) -> Option<&Symbol> {
        self.symbols.iter().find(|s| s.key.symbol == symbol)
    }
    pub fn validate(&self) -> Result<(), RegistryError> {
        self.validate_integrity()
    }
    fn validate_integrity(&self) -> Result<(), RegistryError> {
        let mut keys = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for symbol in &self.symbols {
            symbol
                .key
                .validate()
                .map_err(|e| RegistryError::InvalidIdentity {
                    key: symbol.key.symbol.clone(),
                    reason: e.to_string(),
                })?;
            if !keys.insert(symbol.key.clone()) {
                return Err(RegistryError::DuplicateMarket(symbol.key.clone()));
            }
            if !ids.insert(symbol.id) {
                return Err(RegistryError::DuplicateSymbol(symbol.id));
            }
        }
        Ok(())
    }
    pub fn diff(previous: &Self, current: &Self) -> RegistryDiff {
        let old: BTreeMap<_, _> = previous.symbols.iter().map(|s| (&s.key, s)).collect();
        let new: BTreeMap<_, _> = current.symbols.iter().map(|s| (&s.key, s)).collect();
        let mut diff = RegistryDiff::default();
        for (key, symbol) in &new {
            match old.get(key) {
                Some(before) if *before != *symbol => diff.changed.push(SymbolChange {
                    before: (*before).clone(),
                    after: (*symbol).clone(),
                }),
                Some(_) => {}
                None => diff.added.push((*symbol).clone()),
            }
        }
        for (key, symbol) in &old {
            if !new.contains_key(key) {
                diff.removed.push((*symbol).clone());
            }
        }
        diff
    }
}
