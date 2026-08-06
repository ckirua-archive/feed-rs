use serde::{Deserialize, Serialize};
use std::fmt;

/// Bybit v5 public market-data categories covered by this feed.
#[derive(
    Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize,
)]
pub enum MarketKind {
    /// USDT/USDC linear perpetuals (`category=linear`).
    #[default]
    Linear,
    /// Spot pairs (`category=spot`).
    Spot,
}

impl MarketKind {
    /// Bybit REST/WS category string for this kind.
    pub const fn category(self) -> &'static str {
        match self {
            Self::Linear => "linear",
            Self::Spot => "spot",
        }
    }
}

impl fmt::Display for MarketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.category())
    }
}

/// Category-qualified market identity. Bybit reuses ticker names across
/// categories (spot `BTCUSDT` and linear `BTCUSDT` are distinct markets), so
/// the kind is part of the identity.
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MarketKey {
    pub kind: MarketKind,
    pub symbol: String,
}

impl MarketKey {
    pub fn new(kind: MarketKind, symbol: impl Into<String>) -> Self {
        Self {
            kind,
            symbol: symbol.into(),
        }
    }
    pub fn linear(symbol: impl Into<String>) -> Self {
        Self::new(MarketKind::Linear, symbol)
    }
    pub fn spot(symbol: impl Into<String>) -> Self {
        Self::new(MarketKind::Spot, symbol)
    }
    pub fn canonical_name(&self) -> &str {
        &self.symbol
    }
    pub fn validate(&self) -> Result<(), IdentityError> {
        if self.symbol.trim().is_empty() {
            Err(IdentityError::EmptySymbol)
        } else {
            Ok(())
        }
    }
    pub fn is_linear(&self) -> bool {
        self.kind == MarketKind::Linear
    }
    pub fn is_spot(&self) -> bool {
        self.kind == MarketKind::Spot
    }
}

impl fmt::Display for MarketKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.kind, self.symbol)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SymbolId(pub u64);

impl SymbolId {
    pub const INVALID: Self = Self(0);
    pub const fn new(value: u64) -> Self {
        Self(value)
    }
    /// Stable FNV-1a identity for callers that need an ID before registry insertion.
    pub fn from_symbol(symbol: &str) -> Self {
        let mut hash = 0xcbf29ce484222325u64;
        for byte in symbol.as_bytes() {
            hash = (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3);
        }
        Self(if hash == 0 { 1 } else { hash })
    }
    pub const fn value(self) -> u64 {
        self.0
    }
}
impl Default for SymbolId {
    fn default() -> Self {
        Self::INVALID
    }
}
impl fmt::Display for SymbolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IdentityError {
    EmptySymbol,
    EmptyInstrumentType,
    InvalidSymbolId,
}
impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::EmptySymbol => "symbol is empty",
            Self::EmptyInstrumentType => "instrument type is empty",
            Self::InvalidSymbolId => "symbol ID is invalid",
        })
    }
}
impl std::error::Error for IdentityError {}
