use crate::identity::QuoteCurrency;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeSet;

/// One row from USD-M futures `GET /fapi/v1/exchangeInfo` `symbols[]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FuturesSymbolInfo {
    pub symbol: String,
    #[serde(rename = "contractType", alias = "contract_type", default)]
    pub contract_type: String,
    #[serde(default = "default_status")]
    pub status: String,
    #[serde(rename = "baseAsset", alias = "base_asset", default)]
    pub base_asset: Option<String>,
    #[serde(rename = "quoteAsset", alias = "quote_asset", default)]
    pub quote_asset: Option<String>,
}
impl FuturesSymbolInfo {
    pub fn new(
        symbol: impl Into<String>,
        contract_type: impl Into<String>,
        status: impl Into<String>,
        base_asset: impl Into<String>,
        quote_asset: impl Into<String>,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            contract_type: contract_type.into(),
            status: status.into(),
            base_asset: Some(base_asset.into()),
            quote_asset: Some(quote_asset.into()),
        }
    }
    pub fn is_trading(&self) -> bool { self.status.eq_ignore_ascii_case("TRADING") }
}

/// One row from spot `GET /api/v3/exchangeInfo` `symbols[]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SpotSymbolInfo {
    pub symbol: String,
    #[serde(default = "default_status")]
    pub status: String,
    #[serde(rename = "baseAsset", alias = "base_asset", default)]
    pub base_asset: Option<String>,
    #[serde(rename = "quoteAsset", alias = "quote_asset", default)]
    pub quote_asset: Option<String>,
    #[serde(rename = "isSpotTradingAllowed", alias = "is_spot_trading_allowed", default = "default_true")]
    pub is_spot_trading_allowed: bool,
}
impl SpotSymbolInfo {
    pub fn new(
        symbol: impl Into<String>,
        base_asset: impl Into<String>,
        quote_asset: impl Into<String>,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            status: "TRADING".into(),
            base_asset: Some(base_asset.into()),
            quote_asset: Some(quote_asset.into()),
            is_spot_trading_allowed: true,
        }
    }
    pub fn is_trading(&self) -> bool { self.status.eq_ignore_ascii_case("TRADING") }
}

fn default_status() -> String { String::new() }
fn default_true() -> bool { true }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedFutures {
    pub symbol: String,
    pub contract_type: String,
    pub base: String,
    pub quote: QuoteCurrency,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedSpot {
    pub symbol: String,
    pub base: String,
    pub quote: QuoteCurrency,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    EmptySymbol,
    NotTrading,
    UnsupportedContractType,
    SpotTradingNotAllowed,
    MissingBase,
    MissingQuote,
    UnsupportedQuote,
    MaxSymbols,
}

/// Fail-closed USD-M perpetual filter: only TRADING PERPETUAL contracts quoted
/// in an allow-listed stablecoin are accepted, majors first, hard-capped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesFilter {
    pub contract_types: BTreeSet<String>,
    pub quotes: Vec<QuoteCurrency>,
    pub max_symbols: Option<usize>,
}
impl Default for FuturesFilter {
    fn default() -> Self {
        Self {
            contract_types: ["PERPETUAL"].into_iter().map(str::to_owned).collect(),
            quotes: vec![QuoteCurrency::Usdt, QuoteCurrency::Usdc],
            max_symbols: None,
        }
    }
}
impl FuturesFilter {
    pub fn new() -> Self { Self::default() }
    pub fn with_max_symbols(mut self, max: usize) -> Self { self.max_symbols = Some(max); self }
    pub fn accepts(&self, row: &FuturesSymbolInfo) -> Result<AcceptedFutures, RejectReason> {
        if row.symbol.trim().is_empty() { return Err(RejectReason::EmptySymbol); }
        if !row.is_trading() { return Err(RejectReason::NotTrading); }
        if !self.contract_types.contains(row.contract_type.trim()) {
            return Err(RejectReason::UnsupportedContractType);
        }
        let base = row.base_asset.clone().filter(|b| !b.trim().is_empty()).ok_or(RejectReason::MissingBase)?;
        let quote_raw = row.quote_asset.clone().filter(|q| !q.trim().is_empty()).ok_or(RejectReason::MissingQuote)?;
        let quote = QuoteCurrency::parse(&quote_raw).ok_or(RejectReason::MissingQuote)?;
        if !self.quotes.contains(&quote) { return Err(RejectReason::UnsupportedQuote); }
        Ok(AcceptedFutures {
            symbol: row.symbol.clone(),
            contract_type: row.contract_type.clone(),
            base: base.to_ascii_uppercase(),
            quote,
        })
    }
}

pub fn accept_futures(row: &FuturesSymbolInfo) -> Result<AcceptedFutures, RejectReason> {
    FuturesFilter::default().accepts(row)
}
pub fn accept_futures_with(
    row: &FuturesSymbolInfo,
    filter: &FuturesFilter,
) -> Result<AcceptedFutures, RejectReason> {
    filter.accepts(row)
}
pub fn filter_futures<'a, I>(rows: I, filter: &FuturesFilter) -> Vec<AcceptedFutures>
where I: IntoIterator<Item = &'a FuturesSymbolInfo> {
    let mut accepted: Vec<_> = rows.into_iter().filter_map(|row| filter.accepts(row).ok()).collect();
    accepted.sort_by(|a, b| {
        rank(&a.base, a.quote)
            .cmp(&rank(&b.base, b.quote))
            .then_with(|| a.base.cmp(&b.base))
            .then_with(|| a.symbol.cmp(&b.symbol))
    });
    if let Some(max) = filter.max_symbols { accepted.truncate(max); }
    accepted
}
pub fn filter_futures_default<'a, I>(rows: I) -> Vec<AcceptedFutures>
where I: IntoIterator<Item = &'a FuturesSymbolInfo> {
    filter_futures(rows, &FuturesFilter::default())
}

/// Bounded spot fill: TRADING pairs with spot trading allowed and an
/// allow-listed quote, majors first. `max_symbols == 0` selects nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpotFilter {
    pub max_symbols: usize,
    pub preferred_quotes: Vec<QuoteCurrency>,
}
impl Default for SpotFilter {
    fn default() -> Self {
        Self { max_symbols: 0, preferred_quotes: vec![QuoteCurrency::Usdt, QuoteCurrency::Usdc] }
    }
}
impl SpotFilter {
    pub fn new(max_symbols: usize) -> Self { Self { max_symbols, ..Self::default() } }
    pub fn with_max_symbols(mut self, max: usize) -> Self { self.max_symbols = max; self }
    pub fn accepts(&self, row: &SpotSymbolInfo) -> Result<AcceptedSpot, RejectReason> {
        if row.symbol.trim().is_empty() { return Err(RejectReason::EmptySymbol); }
        if !row.is_trading() { return Err(RejectReason::NotTrading); }
        if !row.is_spot_trading_allowed { return Err(RejectReason::SpotTradingNotAllowed); }
        let base = row.base_asset.clone().filter(|b| !b.trim().is_empty()).ok_or(RejectReason::MissingBase)?;
        let quote_raw = row.quote_asset.clone().filter(|q| !q.trim().is_empty()).ok_or(RejectReason::MissingQuote)?;
        let quote = QuoteCurrency::parse(&quote_raw).ok_or(RejectReason::MissingQuote)?;
        if !self.preferred_quotes.contains(&quote) { return Err(RejectReason::UnsupportedQuote); }
        Ok(AcceptedSpot { symbol: row.symbol.clone(), base: base.to_ascii_uppercase(), quote })
    }
}
pub fn accept_spot(row: &SpotSymbolInfo, filter: &SpotFilter) -> Result<AcceptedSpot, RejectReason> {
    filter.accepts(row)
}
pub fn filter_spot<'a, I>(rows: I, filter: &SpotFilter) -> Vec<AcceptedSpot>
where I: IntoIterator<Item = &'a SpotSymbolInfo> {
    let mut accepted: Vec<_> = rows.into_iter().filter_map(|row| filter.accepts(row).ok()).collect();
    accepted.sort();
    if filter.max_symbols > 0 { accepted.truncate(filter.max_symbols); } else { accepted.clear(); }
    accepted
}
pub fn filter_spot_default<'a, I>(rows: I, max_symbols: usize) -> Vec<AcceptedSpot>
where I: IntoIterator<Item = &'a SpotSymbolInfo> {
    filter_spot(rows, &SpotFilter::new(max_symbols))
}

/// Majors-first rank used by universe truncation and depth5 top-N selection.
/// Lower tuple sorts first (BTC/USDT before long-tail).
pub fn major_rank(base: &str, quote: QuoteCurrency) -> (usize, usize) {
    let bases = [
        "BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "ADA", "LTC", "DOT", "LINK", "AVAX", "ATOM",
    ];
    let quotes = [QuoteCurrency::Usdt, QuoteCurrency::Usdc];
    (
        bases.iter().position(|x| *x == base).unwrap_or(bases.len()),
        quotes.iter().position(|x| *x == quote).unwrap_or(quotes.len()),
    )
}

fn rank(base: &str, quote: QuoteCurrency) -> (usize, usize) {
    major_rank(base, quote)
}

impl Ord for AcceptedSpot {
    fn cmp(&self, other: &Self) -> Ordering {
        rank(&self.base, self.quote)
            .cmp(&rank(&other.base, other.quote))
            .then(self.base.cmp(&other.base))
            .then(self.symbol.cmp(&other.symbol))
    }
}
impl PartialOrd for AcceptedSpot {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}
