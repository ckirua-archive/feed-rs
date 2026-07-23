use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum MarketKind {
    #[default]
    Future,
    Spot,
}

impl MarketKind {
    pub const FUTURES: Self = Self::Future;
    pub const PERPETUAL: Self = Self::Future;
}

impl fmt::Display for MarketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::Future => "future", Self::Spot => "spot" })
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MarketKey {
    pub kind: MarketKind,
    pub symbol: String,
}

impl MarketKey {
    pub fn new(kind: MarketKind, symbol: impl Into<String>) -> Self { Self { kind, symbol: symbol.into() } }
    pub fn future(symbol: impl Into<String>) -> Self { Self::new(MarketKind::Future, symbol) }
    pub fn futures(symbol: impl Into<String>) -> Self { Self::future(symbol) }
    pub fn spot(symbol: impl Into<String>) -> Self { Self::new(MarketKind::Spot, symbol) }
    pub fn canonical_name(&self) -> &str { &self.symbol }
    pub fn validate(&self) -> Result<(), IdentityError> {
        if self.symbol.trim().is_empty() { Err(IdentityError::EmptySymbol) } else { Ok(()) }
    }
    pub fn is_future(&self) -> bool { self.kind == MarketKind::Future }
    pub fn is_futures(&self) -> bool { self.is_future() }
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

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum QuoteCurrency { Eur, Usd, Usdt, Other }

impl QuoteCurrency {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_uppercase().as_str() {
            "EUR" | "ZEUR" => Some(Self::Eur),
            "USD" | "ZUSD" => Some(Self::Usd),
            "USDT" => Some(Self::Usdt),
            "" => None,
            _ => Some(Self::Other),
        }
    }
    pub const fn as_str(self) -> &'static str {
        match self { Self::Eur => "EUR", Self::Usd => "USD", Self::Usdt => "USDT", Self::Other => "OTHER" }
    }
}
impl fmt::Display for QuoteCurrency { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.as_str()) } }

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IdentityError {
    EmptySymbol,
    EmptyInstrumentType,
    InvalidSymbolId,
}
impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::EmptySymbol => "symbol is empty", Self::EmptyInstrumentType => "instrument type is empty", Self::InvalidSymbolId => "symbol ID is invalid" })
    }
}
impl std::error::Error for IdentityError {}
