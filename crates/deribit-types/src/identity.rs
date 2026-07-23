use serde::{Deserialize, Serialize};
use std::fmt;

/// Deribit instrument kind for the BTC non-option feed universe.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    #[default]
    Future,
    Spot,
}

impl fmt::Display for MarketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Future => "future",
            Self::Spot => "spot",
        })
    }
}

/// Quote / settlement currency for instruments in this feed.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum QuoteCurrency {
    #[default]
    Usd,
    Usdc,
    Usdt,
    Usde,
}

impl QuoteCurrency {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Usd => "USD",
            Self::Usdc => "USDC",
            Self::Usdt => "USDT",
            Self::Usde => "USDE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "USD" => Some(Self::Usd),
            "USDC" => Some(Self::Usdc),
            "USDT" => Some(Self::Usdt),
            "USDE" => Some(Self::Usde),
            _ => None,
        }
    }
}

impl fmt::Display for QuoteCurrency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Canonical Deribit market identity.
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MarketKey {
    pub instrument_name: String,
    pub kind: MarketKind,
    pub quote: QuoteCurrency,
}

impl fmt::Display for MarketKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.kind, self.instrument_name)
    }
}

impl MarketKey {
    pub fn new(
        instrument_name: impl Into<String>,
        kind: MarketKind,
        quote: QuoteCurrency,
    ) -> Self {
        Self {
            instrument_name: instrument_name.into(),
            kind,
            quote,
        }
    }

    pub fn future(instrument_name: impl Into<String>, quote: QuoteCurrency) -> Self {
        Self::new(instrument_name, MarketKind::Future, quote)
    }

    pub fn spot(instrument_name: impl Into<String>, quote: QuoteCurrency) -> Self {
        Self::new(instrument_name, MarketKind::Spot, quote)
    }

    pub fn btc_perpetual() -> Self {
        Self::future("BTC-PERPETUAL", QuoteCurrency::Usd)
    }

    pub fn btc_usdc_perpetual() -> Self {
        Self::future("BTC_USDC-PERPETUAL", QuoteCurrency::Usdc)
    }

    pub fn is_future(&self) -> bool {
        self.kind == MarketKind::Future
    }

    pub fn is_spot(&self) -> bool {
        self.kind == MarketKind::Spot
    }

    pub fn canonical_name(&self) -> String {
        self.instrument_name.clone()
    }

    pub fn validate(&self) -> Result<(), IdentityError> {
        if self.instrument_name.trim().is_empty() {
            return Err(IdentityError::EmptyInstrument);
        }
        Ok(())
    }
}

/// Deribit `instrument_id` when present; otherwise a stable fallback.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AssetId(pub u32);

impl AssetId {
    pub const fn from_instrument_id(instrument_id: u32) -> Self {
        Self(instrument_id)
    }
}

impl fmt::Display for AssetId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SymbolId(pub u64);

impl fmt::Display for SymbolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IdentityError {
    EmptyInstrument,
    UnsupportedQuote,
    UnsupportedKind,
    MissingInstrumentId,
    InvalidAssetId,
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::EmptyInstrument => "instrument_name is empty",
            Self::UnsupportedQuote => "unsupported quote currency",
            Self::UnsupportedKind => "unsupported instrument kind",
            Self::MissingInstrumentId => "instrument_id is missing",
            Self::InvalidAssetId => "asset ID overflow",
        })
    }
}

impl std::error::Error for IdentityError {}
