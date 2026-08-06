use serde::{Deserialize, Serialize};
use std::fmt;

/// Lighter market indices are small integers assigned by the exchange
/// (`market_id` in REST metadata, `MARKET_INDEX` in websocket channels).
pub type MarketId = u16;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MarketKind {
    /// Lighter's `perp` market type (the launch universe).
    #[default]
    Perp,
    /// Lighter's `spot` market type.
    Spot,
}

impl MarketKind {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "perp" | "perpetual" | "future" => Some(Self::Perp),
            "spot" => Some(Self::Spot),
            _ => None,
        }
    }
}

impl fmt::Display for MarketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::Perp => "perp", Self::Spot => "spot" })
    }
}

/// Venue-scoped market identity: kind plus the exchange symbol (for example
/// `perp:ETH`). The numeric Lighter market index lives on [`crate::Symbol`].
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MarketKey {
    pub kind: MarketKind,
    pub symbol: String,
}

impl MarketKey {
    pub fn new(kind: MarketKind, symbol: impl Into<String>) -> Self { Self { kind, symbol: symbol.into() } }
    pub fn perp(symbol: impl Into<String>) -> Self { Self::new(MarketKind::Perp, symbol) }
    pub fn spot(symbol: impl Into<String>) -> Self { Self::new(MarketKind::Spot, symbol) }
    pub fn canonical_name(&self) -> &str { &self.symbol }
    pub fn validate(&self) -> Result<(), IdentityError> {
        if self.symbol.trim().is_empty() { Err(IdentityError::EmptySymbol) } else { Ok(()) }
    }
    pub fn is_perp(&self) -> bool { self.kind == MarketKind::Perp }
    pub fn is_spot(&self) -> bool { self.kind == MarketKind::Spot }
}

impl fmt::Display for MarketKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}:{}", self.kind, self.symbol) }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SymbolId(pub u64);

impl SymbolId {
    pub const INVALID: Self = Self(0);
    pub const fn new(value: u64) -> Self { Self(value) }
    /// Stable FNV-1a identity for callers that need an ID before registry insertion.
    pub fn from_symbol(symbol: &str) -> Self {
        let mut hash = 0xcbf29ce484222325u64;
        for byte in symbol.as_bytes() { hash = (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3); }
        Self(if hash == 0 { 1 } else { hash })
    }
    pub const fn value(self) -> u64 { self.0 }
}
impl Default for SymbolId { fn default() -> Self { Self::INVALID } }
impl fmt::Display for SymbolId { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) } }

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IdentityError {
    EmptySymbol,
    InvalidSymbolId,
}
impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::EmptySymbol => "symbol is empty", Self::InvalidSymbolId => "symbol ID is invalid" })
    }
}
impl std::error::Error for IdentityError {}
