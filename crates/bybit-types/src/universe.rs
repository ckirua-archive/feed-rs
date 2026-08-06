use crate::identity::MarketKind;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// One row of Bybit v5 `GET /v5/market/instruments-info` metadata, normalized
/// across the `spot` and `linear` categories.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InstrumentInfo {
    pub symbol: String,
    pub kind: MarketKind,
    /// Bybit instrument status; only `Trading` is subscribable.
    pub status: String,
    #[serde(default)]
    pub base_coin: Option<String>,
    #[serde(default)]
    pub quote_coin: Option<String>,
    /// Contract type for linear rows (`LinearPerpetual`, `LinearFutures`, ...).
    #[serde(default)]
    pub contract_type: Option<String>,
}

impl InstrumentInfo {
    pub fn spot(
        symbol: impl Into<String>,
        base: impl Into<String>,
        quote: impl Into<String>,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            kind: MarketKind::Spot,
            status: "Trading".into(),
            base_coin: Some(base.into()),
            quote_coin: Some(quote.into()),
            contract_type: None,
        }
    }
    pub fn linear_perpetual(
        symbol: impl Into<String>,
        base: impl Into<String>,
        quote: impl Into<String>,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            kind: MarketKind::Linear,
            status: "Trading".into(),
            base_coin: Some(base.into()),
            quote_coin: Some(quote.into()),
            contract_type: Some("LinearPerpetual".into()),
        }
    }
    pub fn is_trading(&self) -> bool {
        self.status.eq_ignore_ascii_case("trading")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    EmptySymbol,
    NotTrading,
    UnsupportedContractType,
    MissingQuote,
    UnsupportedQuote,
    MaxSymbols,
}

/// Accepted, launch-capped instrument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedInstrument {
    pub symbol: String,
    pub kind: MarketKind,
    pub base: String,
    pub quote: String,
}

/// Fail-closed launch filter: perpetual linear contracts and spot pairs on a
/// small allowlist of quote coins, hard-capped at `max_symbols` markets total.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UniverseFilter {
    pub max_symbols: usize,
    pub allowed_quotes: BTreeSet<String>,
}

impl Default for UniverseFilter {
    fn default() -> Self {
        Self {
            max_symbols: 200,
            allowed_quotes: ["USDT", "USDC"].into_iter().map(str::to_owned).collect(),
        }
    }
}

impl UniverseFilter {
    pub fn new(max_symbols: usize) -> Self {
        Self {
            max_symbols,
            ..Self::default()
        }
    }
    pub fn with_max_symbols(mut self, max: usize) -> Self {
        self.max_symbols = max;
        self
    }
    pub fn with_quotes<I, S>(mut self, quotes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.allowed_quotes = quotes.into_iter().map(Into::into).collect();
        self
    }

    pub fn accepts(&self, row: &InstrumentInfo) -> Result<AcceptedInstrument, RejectReason> {
        if row.symbol.trim().is_empty() {
            return Err(RejectReason::EmptySymbol);
        }
        if !row.is_trading() {
            return Err(RejectReason::NotTrading);
        }
        if row.kind == MarketKind::Linear && row.contract_type.as_deref() != Some("LinearPerpetual")
        {
            return Err(RejectReason::UnsupportedContractType);
        }
        let quote = row
            .quote_coin
            .as_deref()
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .ok_or(RejectReason::MissingQuote)?
            .to_ascii_uppercase();
        if !self.allowed_quotes.contains(&quote) {
            return Err(RejectReason::UnsupportedQuote);
        }
        let base = row
            .base_coin
            .clone()
            .unwrap_or_else(|| infer_base(&row.symbol, &quote))
            .to_ascii_uppercase();
        Ok(AcceptedInstrument {
            symbol: row.symbol.clone(),
            kind: row.kind,
            base,
            quote,
        })
    }
}

fn infer_base(symbol: &str, quote: &str) -> String {
    let upper = symbol.to_ascii_uppercase();
    upper
        .strip_suffix(quote)
        .filter(|base| !base.is_empty())
        .unwrap_or(&upper)
        .to_owned()
}

pub fn accept_instrument(
    row: &InstrumentInfo,
    filter: &UniverseFilter,
) -> Result<AcceptedInstrument, RejectReason> {
    filter.accepts(row)
}

/// Deterministic launch universe: majors first, linear before spot on ties,
/// then alphabetical; hard-truncated at `filter.max_symbols`.
pub fn filter_universe<'a, I>(rows: I, filter: &UniverseFilter) -> Vec<AcceptedInstrument>
where
    I: IntoIterator<Item = &'a InstrumentInfo>,
{
    let mut accepted: Vec<_> = rows
        .into_iter()
        .filter_map(|row| filter.accepts(row).ok())
        .collect();
    accepted.sort_by(|a, b| {
        rank(a)
            .cmp(&rank(b))
            .then_with(|| a.base.cmp(&b.base))
            .then_with(|| a.symbol.cmp(&b.symbol))
            .then_with(|| a.kind.cmp(&b.kind))
    });
    accepted.dedup_by(|a, b| a.symbol == b.symbol && a.kind == b.kind);
    accepted.truncate(filter.max_symbols);
    accepted
}

pub fn filter_universe_default<'a, I>(rows: I, max_symbols: usize) -> Vec<AcceptedInstrument>
where
    I: IntoIterator<Item = &'a InstrumentInfo>,
{
    filter_universe(rows, &UniverseFilter::new(max_symbols))
}

fn rank(row: &AcceptedInstrument) -> (usize, usize, usize) {
    const MAJORS: [&str; 12] = [
        "BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "ADA", "LINK", "AVAX", "TON", "DOT", "LTC",
    ];
    const QUOTES: [&str; 2] = ["USDT", "USDC"];
    (
        MAJORS
            .iter()
            .position(|x| *x == row.base)
            .unwrap_or(MAJORS.len()),
        QUOTES
            .iter()
            .position(|x| *x == row.quote)
            .unwrap_or(QUOTES.len()),
        match row.kind {
            MarketKind::Linear => 0,
            MarketKind::Spot => 1,
        },
    )
}
