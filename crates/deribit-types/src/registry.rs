use crate::fixed::Price;
use crate::identity::{AssetId, IdentityError, MarketKey, QuoteCurrency, SymbolId};
use crate::universe::{accept_instrument, AcceptedInstrument, DeribitInstrument};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AssetContextData {
    pub mark_price: Option<Price>,
    pub oracle_price: Option<Price>,
    pub funding: Option<Price>,
}

/// Normalized metadata input. Parsing exchange JSON is intentionally outside this crate
/// except for the shared [`DeribitInstrument`] filter helpers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetadataSymbol {
    pub key: MarketKey,
    pub instrument_id: Option<u32>,
    pub size_decimals: Option<u8>,
    pub price_decimals: Option<u8>,
    pub tradeable: bool,
    pub delisted: bool,
}

impl MetadataSymbol {
    pub fn future(
        instrument_name: impl Into<String>,
        quote: QuoteCurrency,
        instrument_id: u32,
        size_decimals: u8,
        price_decimals: u8,
    ) -> Self {
        Self {
            key: MarketKey::future(instrument_name, quote),
            instrument_id: Some(instrument_id),
            size_decimals: Some(size_decimals),
            price_decimals: Some(price_decimals),
            tradeable: true,
            delisted: false,
        }
    }

    pub fn spot(
        instrument_name: impl Into<String>,
        quote: QuoteCurrency,
        instrument_id: u32,
        size_decimals: u8,
        price_decimals: u8,
    ) -> Self {
        Self {
            key: MarketKey::spot(instrument_name, quote),
            instrument_id: Some(instrument_id),
            size_decimals: Some(size_decimals),
            price_decimals: Some(price_decimals),
            tradeable: true,
            delisted: false,
        }
    }

    pub fn from_accepted(accepted: &AcceptedInstrument, size_decimals: u8, price_decimals: u8) -> Self {
        Self {
            key: MarketKey::new(
                accepted.instrument_name.clone(),
                accepted.kind,
                accepted.quote,
            ),
            instrument_id: accepted.instrument_id,
            size_decimals: Some(size_decimals),
            price_decimals: Some(price_decimals),
            tradeable: true,
            delisted: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Symbol {
    pub key: MarketKey,
    pub id: SymbolId,
    pub asset_id: AssetId,
    pub instrument_id: u32,
    pub size_decimals: u8,
    pub price_decimals: Option<u8>,
    pub tradeable: bool,
    pub delisted: bool,
    pub latest_context: Option<AssetContextData>,
}

impl Symbol {
    pub fn is_active(&self) -> bool {
        self.tradeable && !self.delisted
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
    #[error("required BTC-PERPETUAL is missing")]
    MissingBtcPerpetual,
    #[error("invalid metadata identity for {key}: {reason}")]
    InvalidIdentity { key: String, reason: String },
    #[error("duplicate market identity: {0}")]
    DuplicateMarket(MarketKey),
    #[error("duplicate asset ID: {0}")]
    DuplicateAsset(AssetId),
    #[error("duplicate symbol ID: {0}")]
    DuplicateSymbol(SymbolId),
    #[error("asset ID overflow for {0}")]
    AssetOverflow(MarketKey),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SymbolRegistry {
    symbols: Vec<Symbol>,
}

impl SymbolRegistry {
    pub fn new(symbols: Vec<Symbol>) -> Result<Self, RegistryError> {
        let mut registry = Self { symbols };
        registry.symbols.sort_by(|a, b| a.key.cmp(&b.key));
        registry.validate_integrity()?;
        Ok(registry)
    }

    pub fn from_metadata(entries: impl IntoIterator<Item = MetadataSymbol>) -> Result<Self, RegistryError> {
        Self::from_metadata_with_previous(entries, None)
    }

    pub fn from_instruments(
        rows: impl IntoIterator<Item = DeribitInstrument>,
    ) -> Result<Self, RegistryError> {
        let entries = rows.into_iter().filter_map(|row| {
            let accepted = accept_instrument(&row).ok()?;
            let price_decimals = decimals_from_tick(row.tick_size).unwrap_or(2);
            let size_decimals = decimals_from_tick(row.min_trade_amount.or(row.contract_size)).unwrap_or(4);
            Some(MetadataSymbol::from_accepted(&accepted, size_decimals, price_decimals))
        });
        Self::from_metadata(entries)
    }

    pub fn from_metadata_with_previous(
        entries: impl IntoIterator<Item = MetadataSymbol>,
        previous: Option<&Self>,
    ) -> Result<Self, RegistryError> {
        let mut normalized = Vec::new();
        for entry in entries {
            let key_string = entry.key.canonical_name();
            if entry.delisted {
                continue;
            }
            entry.key.validate().map_err(|e| RegistryError::InvalidIdentity {
                key: key_string.clone(),
                reason: e.to_string(),
            })?;
            let instrument_id = entry.instrument_id.ok_or_else(|| RegistryError::InvalidIdentity {
                key: key_string.clone(),
                reason: IdentityError::MissingInstrumentId.to_string(),
            })?;
            let size_decimals = entry.size_decimals.ok_or_else(|| RegistryError::InvalidIdentity {
                key: key_string.clone(),
                reason: "size decimals are missing".into(),
            })?;
            let asset_id = AssetId::from_instrument_id(instrument_id);
            let id = previous
                .and_then(|old| old.lookup(&entry.key).map(|s| s.id))
                .unwrap_or(SymbolId(0));
            normalized.push((entry, instrument_id, asset_id, id, size_decimals));
        }
        normalized.sort_by(|a, b| a.0.key.cmp(&b.0.key));
        let mut next_id = previous
            .map(|p| p.symbols.iter().map(|s| s.id.0).max().unwrap_or(0) + 1)
            .unwrap_or(1);
        let symbols = normalized
            .into_iter()
            .map(|(entry, instrument_id, asset_id, old_id, size_decimals)| {
                let id = if old_id.0 == 0 {
                    let result = SymbolId(next_id);
                    next_id += 1;
                    result
                } else {
                    old_id
                };
                Symbol {
                    key: entry.key,
                    id,
                    asset_id,
                    instrument_id,
                    size_decimals,
                    price_decimals: entry.price_decimals,
                    tradeable: entry.tradeable,
                    delisted: entry.delisted,
                    latest_context: None,
                }
            })
            .collect();
        let registry = Self::new(symbols)?;
        registry.validate_required_universe()?;
        Ok(registry)
    }

    pub fn complete_universe(
        entries: impl IntoIterator<Item = MetadataSymbol>,
    ) -> Result<Self, RegistryError> {
        Self::from_metadata(entries)
    }

    pub fn build_complete_universe(
        entries: impl IntoIterator<Item = MetadataSymbol>,
    ) -> Result<Self, RegistryError> {
        Self::from_metadata(entries)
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
    pub fn by_asset_id(&self, id: AssetId) -> Option<&Symbol> {
        self.symbols.iter().find(|s| s.asset_id == id)
    }
    pub fn lookup_asset(&self, id: AssetId) -> Option<&Symbol> {
        self.by_asset_id(id)
    }
    pub fn lookup_instrument(&self, instrument_name: &str) -> Option<&Symbol> {
        self.symbols
            .iter()
            .find(|s| s.key.instrument_name == instrument_name)
    }
    pub fn validate(&self) -> Result<(), RegistryError> {
        self.validate_integrity()
            .and_then(|_| self.validate_required_universe())
    }

    fn validate_integrity(&self) -> Result<(), RegistryError> {
        let mut keys = BTreeSet::new();
        let mut assets = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for symbol in &self.symbols {
            symbol.key.validate().map_err(|e| RegistryError::InvalidIdentity {
                key: symbol.key.canonical_name(),
                reason: e.to_string(),
            })?;
            if !keys.insert(symbol.key.clone()) {
                return Err(RegistryError::DuplicateMarket(symbol.key.clone()));
            }
            if !assets.insert(symbol.asset_id) {
                return Err(RegistryError::DuplicateAsset(symbol.asset_id));
            }
            if !ids.insert(symbol.id) {
                return Err(RegistryError::DuplicateSymbol(symbol.id));
            }
        }
        Ok(())
    }

    pub fn validate_required_universe(&self) -> Result<(), RegistryError> {
        if self.lookup(&MarketKey::btc_perpetual()).is_none() {
            return Err(RegistryError::MissingBtcPerpetual);
        }
        Ok(())
    }

    pub fn diff(previous: &Self, current: &Self) -> RegistryDiff {
        let old: BTreeMap<_, _> = previous.symbols.iter().map(|s| (&s.key, s)).collect();
        let new: BTreeMap<_, _> = current.symbols.iter().map(|s| (&s.key, s)).collect();
        let mut diff = RegistryDiff::default();
        for (key, symbol) in &new {
            if let Some(before) = old.get(key) {
                if *before != *symbol {
                    diff.changed.push(SymbolChange {
                        before: (*before).clone(),
                        after: (*symbol).clone(),
                    });
                }
            } else {
                diff.added.push((*symbol).clone());
            }
        }
        for (key, symbol) in &old {
            if !new.contains_key(key) {
                diff.removed.push((*symbol).clone());
            }
        }
        diff.added.sort_by(|a, b| a.key.cmp(&b.key));
        diff.removed.sort_by(|a, b| a.key.cmp(&b.key));
        diff.changed
            .sort_by(|a, b| a.after.key.cmp(&b.after.key));
        diff
    }
}

fn decimals_from_tick(tick: Option<f64>) -> Option<u8> {
    let tick = tick.filter(|v| v.is_finite() && *v > 0.0)?;
    let s = format!("{tick:.12}").trim_end_matches('0').to_owned();
    if let Some((_, frac)) = s.split_once('.') {
        Some(frac.len() as u8)
    } else {
        Some(0)
    }
}

#[cfg(test)]
mod registry_tests {
    use super::*;
    use crate::universe::DeribitInstrument;

    fn sample_entries() -> Vec<MetadataSymbol> {
        vec![
            MetadataSymbol::future("BTC-PERPETUAL", QuoteCurrency::Usd, 210838, 0, 1),
            MetadataSymbol::future("BTC_USDC-PERPETUAL", QuoteCurrency::Usdc, 211704, 4, 1),
            MetadataSymbol::spot("BTC_USDC", QuoteCurrency::Usdc, 1001, 4, 2),
            MetadataSymbol::spot("BTC_USDT", QuoteCurrency::Usdt, 1002, 4, 2),
            MetadataSymbol::spot("BTC_USDE", QuoteCurrency::Usde, 1003, 4, 2),
        ]
    }

    #[test]
    fn registry_assigns_instrument_ids_and_requires_btc_perp() {
        let registry = SymbolRegistry::from_metadata(sample_entries()).unwrap();
        assert_eq!(
            registry.lookup(&MarketKey::btc_perpetual()).unwrap().asset_id,
            AssetId(210838)
        );
        assert_eq!(registry.len(), 5);
        assert!(matches!(
            SymbolRegistry::from_metadata(vec![MetadataSymbol::spot(
                "BTC_USDC",
                QuoteCurrency::Usdc,
                1001,
                4,
                2
            )]),
            Err(RegistryError::MissingBtcPerpetual)
        ));
    }

    #[test]
    fn from_instruments_applies_universe_filter() {
        let rows = vec![
            DeribitInstrument {
                instrument_name: "BTC-PERPETUAL".into(),
                kind: "future".into(),
                base_currency: Some("BTC".into()),
                quote_currency: Some("USD".into()),
                settlement_currency: Some("BTC".into()),
                is_active: Some(true),
                instrument_id: Some(210838),
                tick_size: Some(0.5),
                min_trade_amount: Some(10.0),
                contract_size: Some(10.0),
                price_index: None,
            },
            DeribitInstrument {
                instrument_name: "ETH_BTC".into(),
                kind: "spot".into(),
                base_currency: Some("ETH".into()),
                quote_currency: Some("BTC".into()),
                settlement_currency: Some("BTC".into()),
                is_active: Some(true),
                instrument_id: Some(99),
                tick_size: Some(0.0001),
                min_trade_amount: Some(0.001),
                contract_size: None,
                price_index: None,
            },
            DeribitInstrument {
                instrument_name: "BTC-25SEP26-100000-C".into(),
                kind: "option".into(),
                base_currency: Some("BTC".into()),
                quote_currency: Some("USD".into()),
                settlement_currency: Some("BTC".into()),
                is_active: Some(true),
                instrument_id: Some(88),
                tick_size: Some(0.5),
                min_trade_amount: Some(0.1),
                contract_size: None,
                price_index: None,
            },
        ];
        let registry = SymbolRegistry::from_instruments(rows).unwrap();
        assert_eq!(registry.len(), 1);
        assert!(registry.lookup_instrument("BTC-PERPETUAL").is_some());
        assert!(registry.lookup_instrument("ETH_BTC").is_none());
    }
}
