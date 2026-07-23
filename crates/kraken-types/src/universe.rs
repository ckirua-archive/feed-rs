use crate::identity::QuoteCurrency;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FuturesInstrument {
    pub symbol: String,
    #[serde(rename = "type", alias = "instrument_type")]
    pub instrument_type: String,
    pub tradeable: bool,
    #[serde(rename = "isExpired", alias = "is_expired")]
    pub is_expired: bool,
    #[serde(default)] pub category: Option<String>,
}
pub type KrakenFuturesInstrument = FuturesInstrument;
impl FuturesInstrument {
    pub fn new(symbol: impl Into<String>, instrument_type: impl Into<String>, tradeable: bool, is_expired: bool) -> Self { Self { symbol: symbol.into(), instrument_type: instrument_type.into(), tradeable, is_expired, category: None } }
    pub fn with_category(mut self, category: impl Into<String>) -> Self { self.category = Some(category.into()); self }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SpotPair {
    pub symbol: String,
    #[serde(default)] pub wsname: Option<String>,
    #[serde(default)] pub altname: Option<String>,
    #[serde(default)] pub base: Option<String>,
    #[serde(default)] pub quote: Option<String>,
    pub status: String,
    #[serde(default)] pub country_code: Option<String>,
    #[serde(default)] pub volume_24h: Option<f64>,
}
pub type KrakenSpotPair = SpotPair;
impl SpotPair {
    pub fn new(symbol: impl Into<String>, base: impl Into<String>, quote: impl Into<String>) -> Self { Self { symbol: symbol.into(), wsname: None, altname: None, base: Some(base.into()), quote: Some(quote.into()), status: "online".into(), country_code: Some("ES".into()), volume_24h: None } }
    pub fn online(&self) -> bool { self.status.eq_ignore_ascii_case("online") }
    pub fn base_currency(&self) -> String { self.base.clone().unwrap_or_else(|| infer_base(&self.wsname, &self.altname, &self.symbol)) }
    pub fn quote_currency(&self) -> String { self.quote.clone().unwrap_or_else(|| infer_quote(&self.wsname, &self.altname, &self.symbol)) }
}
fn infer_base(wsname: &Option<String>, altname: &Option<String>, symbol: &str) -> String { infer_pair(wsname.as_deref().or(altname.as_deref()).unwrap_or(symbol)).0 }
fn infer_quote(wsname: &Option<String>, altname: &Option<String>, symbol: &str) -> String { infer_pair(wsname.as_deref().or(altname.as_deref()).unwrap_or(symbol)).1 }
fn infer_pair(value: &str) -> (String, String) {
    let value: String = value.chars().filter(|c| !matches!(c, '/' | '_' | '-')).collect();
    for quote in ["USDT", "USDC", "EUR", "USD", "GBP", "CAD", "AUD", "CHF", "JPY"] {
        if value.to_ascii_uppercase().ends_with(quote) && value.len() > quote.len() { return (value[..value.len() - quote.len()].to_string(), quote.into()); }
    }
    (value, String::new())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedFutures { pub symbol: String, pub instrument_type: String, pub category: Option<String> }
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedSpot { pub symbol: String, pub wsname: String, pub base: String, pub quote: QuoteCurrency }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    EmptySymbol,
    NotTradeable,
    Expired,
    UnsupportedType,
    UnsupportedCategory,
    MaxInstruments,
    Offline,
    WrongCountry,
    MissingQuote,
    UnsupportedQuote,
    UsdtNotAllowed,
    MissingBase,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesFilter { pub types: BTreeSet<String>, pub categories: Option<BTreeSet<String>>, pub max_instruments: Option<usize> }
impl Default for FuturesFilter {
    fn default() -> Self { Self { types: ["flexible_futures", "futures_inverse"].into_iter().map(str::to_owned).collect(), categories: None, max_instruments: None } }
}
impl FuturesFilter {
    pub fn new() -> Self { Self::default() }
    pub fn with_types<I, S>(mut self, types: I) -> Self where I: IntoIterator<Item = S>, S: Into<String> { self.types = types.into_iter().map(Into::into).collect(); self }
    pub fn types<I, S>(self, types: I) -> Self where I: IntoIterator<Item = S>, S: Into<String> { self.with_types(types) }
    pub fn with_categories<I, S>(mut self, categories: I) -> Self where I: IntoIterator<Item = S>, S: Into<String> { self.categories = Some(categories.into_iter().map(Into::into).collect()); self }
    pub fn category(self, category: impl Into<String>) -> Self { self.with_categories([category.into()]) }
    pub fn with_max_instruments(mut self, max: usize) -> Self { self.max_instruments = Some(max); self }
    pub fn max_instruments(self, max: usize) -> Self { self.with_max_instruments(max) }
    pub fn accepts(&self, row: &FuturesInstrument) -> Result<(), RejectReason> {
        if row.symbol.trim().is_empty() { return Err(RejectReason::EmptySymbol); }
        if !row.tradeable { return Err(RejectReason::NotTradeable); }
        if row.is_expired { return Err(RejectReason::Expired); }
        if !self.types.contains(row.instrument_type.trim()) { return Err(RejectReason::UnsupportedType); }
        if let Some(categories) = &self.categories { if !categories.contains(row.category.as_deref().unwrap_or("")) { return Err(RejectReason::UnsupportedCategory); } }
        Ok(())
    }
}

pub fn accept_futures(row: &FuturesInstrument) -> Result<AcceptedFutures, RejectReason> { accept_futures_with(row, &FuturesFilter::default()) }
pub fn accept_futures_with(row: &FuturesInstrument, filter: &FuturesFilter) -> Result<AcceptedFutures, RejectReason> { filter.accepts(row).map(|_| AcceptedFutures { symbol: row.symbol.clone(), instrument_type: row.instrument_type.clone(), category: row.category.clone() }) }
pub fn filter_futures<'a, I>(rows: I, filter: &FuturesFilter) -> Vec<AcceptedFutures> where I: IntoIterator<Item = &'a FuturesInstrument> {
    let mut accepted: Vec<_> = rows.into_iter().filter_map(|row| accept_futures_with(row, filter).ok()).collect();
    accepted.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    if let Some(max) = filter.max_instruments { accepted.truncate(max); }
    accepted
}
pub fn filter_futures_default<'a, I>(rows: I) -> Vec<AcceptedFutures> where I: IntoIterator<Item = &'a FuturesInstrument> { filter_futures(rows, &FuturesFilter::default()) }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpotFilter { pub max_pairs: usize, pub country_code: String, pub preferred_quotes: Vec<QuoteCurrency> }
impl Default for SpotFilter {
    fn default() -> Self { Self { max_pairs: 0, country_code: "ES".into(), preferred_quotes: vec![QuoteCurrency::Eur, QuoteCurrency::Usd] } }
}
impl SpotFilter {
    pub fn new(max_pairs: usize) -> Self { Self { max_pairs, ..Self::default() } }
    pub fn with_max_pairs(mut self, max: usize) -> Self { self.max_pairs = max; self }
    pub fn max_pairs(self, max: usize) -> Self { self.with_max_pairs(max) }
    pub fn with_country(mut self, country: impl Into<String>) -> Self { self.country_code = country.into(); self }
    pub fn accepts(&self, row: &SpotPair) -> Result<AcceptedSpot, RejectReason> {
        if !row.online() { return Err(RejectReason::Offline); }
        match &row.country_code {
            Some(country) if country.eq_ignore_ascii_case(&self.country_code) => {}
            _ => return Err(RejectReason::WrongCountry),
        }
        let base = row.base_currency(); if base.trim().is_empty() { return Err(RejectReason::MissingBase); }
        let quote_raw = row.quote_currency(); let quote = QuoteCurrency::parse(&quote_raw).ok_or(RejectReason::MissingQuote)?;
        if quote == QuoteCurrency::Usdt { return Err(RejectReason::UsdtNotAllowed); }
        if !self.preferred_quotes.contains(&quote) { return Err(RejectReason::UnsupportedQuote); }
        Ok(AcceptedSpot { symbol: row.symbol.clone(), wsname: row.wsname.clone().unwrap_or_else(|| row.symbol.clone()), base: base.to_ascii_uppercase(), quote })
    }
}
pub fn accept_spot(row: &SpotPair, filter: &SpotFilter) -> Result<AcceptedSpot, RejectReason> { filter.accepts(row) }
pub fn filter_spot<'a, I>(rows: I, filter: &SpotFilter) -> Vec<AcceptedSpot> where I: IntoIterator<Item = &'a SpotPair> {
    let mut accepted: Vec<_> = rows.into_iter().filter_map(|row| filter.accepts(row).ok()).collect();
    accepted.sort_by(|a, b| spot_rank(a).cmp(&spot_rank(b)).then_with(|| a.base.cmp(&b.base)).then_with(|| a.symbol.cmp(&b.symbol)));
    if filter.max_pairs > 0 { accepted.truncate(filter.max_pairs); } else { accepted.clear(); }
    accepted
}
pub fn filter_spot_default<'a, I>(rows: I, max_pairs: usize) -> Vec<AcceptedSpot> where I: IntoIterator<Item = &'a SpotPair> { filter_spot(rows, &SpotFilter::new(max_pairs)) }
fn spot_rank(row: &AcceptedSpot) -> (usize, usize) {
    let bases = ["XBT", "BTC", "ETH", "SOL", "XRP", "LTC", "ADA", "DOT", "LINK", "AVAX", "ATOM", "MATIC"];
    let quotes = [QuoteCurrency::Eur, QuoteCurrency::Usd];
    (bases.iter().position(|x| *x == row.base).unwrap_or(bases.len()), quotes.iter().position(|x| *x == row.quote).unwrap_or(quotes.len()))
}

impl Ord for AcceptedSpot { fn cmp(&self, other: &Self) -> Ordering { spot_rank(self).cmp(&spot_rank(other)).then(self.base.cmp(&other.base)).then(self.symbol.cmp(&other.symbol)) } }
impl PartialOrd for AcceptedSpot { fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) } }
