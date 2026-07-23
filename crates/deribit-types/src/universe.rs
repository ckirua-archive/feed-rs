//! BTC non-option instrument universe filter for Deribit `get_instruments`.

use crate::identity::{MarketKind, QuoteCurrency};
use serde::{Deserialize, Serialize};

/// Wire-shaped instrument row used by discovery and unit tests.
/// Fields mirror Deribit `public/get_instruments` result objects.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DeribitInstrument {
    pub instrument_name: String,
    pub kind: String,
    #[serde(default)]
    pub base_currency: Option<String>,
    #[serde(default)]
    pub quote_currency: Option<String>,
    #[serde(default)]
    pub settlement_currency: Option<String>,
    #[serde(default)]
    pub is_active: Option<bool>,
    #[serde(default)]
    pub instrument_id: Option<u32>,
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub min_trade_amount: Option<f64>,
    #[serde(default)]
    pub contract_size: Option<f64>,
    #[serde(default)]
    pub price_index: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedInstrument {
    pub instrument_name: String,
    pub kind: MarketKind,
    pub quote: QuoteCurrency,
    pub instrument_id: Option<u32>,
    pub base_currency: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    Inactive,
    OptionOrCombo,
    NonBtcBase,
    UnsupportedQuote,
    UnsupportedKind,
    Dvol,
    EthBtcSpot,
}

/// Returns true when an instrument belongs in the deribit-btc feed universe.
///
/// Locked rules:
/// - `currency=BTC`, `kind=future` → all active (USD inverse)
/// - `currency=USDC`, `kind=future` → `base_currency == BTC`
/// - `currency=BTC`, `kind=spot` → `base_currency == BTC` (excludes `ETH_BTC`)
/// - Exclude options, combos, DVOL
pub fn accept_instrument(row: &DeribitInstrument) -> Result<AcceptedInstrument, RejectReason> {
    if row.is_active == Some(false) {
        return Err(RejectReason::Inactive);
    }
    let kind_raw = row.kind.trim().to_ascii_lowercase();
    if matches!(
        kind_raw.as_str(),
        "option" | "option_combo" | "future_combo" | "combo"
    ) {
        return Err(RejectReason::OptionOrCombo);
    }
    let name = row.instrument_name.trim();
    if name.is_empty() {
        return Err(RejectReason::UnsupportedKind);
    }
    if name.to_ascii_uppercase().contains("DVOL") {
        return Err(RejectReason::Dvol);
    }
    if name.eq_ignore_ascii_case("ETH_BTC") {
        return Err(RejectReason::EthBtcSpot);
    }

    let base = row
        .base_currency
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_ascii_uppercase();
    if base != "BTC" {
        return Err(RejectReason::NonBtcBase);
    }

    let quote_raw = row
        .quote_currency
        .as_deref()
        .or(row.settlement_currency.as_deref())
        .unwrap_or("")
        .trim();
    let quote = QuoteCurrency::parse(quote_raw).ok_or(RejectReason::UnsupportedQuote)?;

    let kind = match kind_raw.as_str() {
        "future" => MarketKind::Future,
        "spot" => MarketKind::Spot,
        _ => return Err(RejectReason::UnsupportedKind),
    };

    // Spot quote must be one of the BTC-base pairs we keep.
    if kind == MarketKind::Spot && !matches!(quote, QuoteCurrency::Usdc | QuoteCurrency::Usdt | QuoteCurrency::Usde)
    {
        return Err(RejectReason::UnsupportedQuote);
    }

    Ok(AcceptedInstrument {
        instrument_name: name.to_owned(),
        kind,
        quote,
        instrument_id: row.instrument_id,
        base_currency: base,
    })
}

pub fn filter_instruments<'a, I>(rows: I) -> Vec<AcceptedInstrument>
where
    I: IntoIterator<Item = &'a DeribitInstrument>,
{
    rows.into_iter()
        .filter_map(|row| accept_instrument(row).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn future(name: &str, base: &str, quote: &str, id: u32) -> DeribitInstrument {
        DeribitInstrument {
            instrument_name: name.into(),
            kind: "future".into(),
            base_currency: Some(base.into()),
            quote_currency: Some(quote.into()),
            settlement_currency: Some(quote.into()),
            is_active: Some(true),
            instrument_id: Some(id),
            tick_size: Some(0.5),
            min_trade_amount: Some(10.0),
            contract_size: Some(10.0),
            price_index: None,
        }
    }

    fn spot(name: &str, base: &str, quote: &str, id: u32) -> DeribitInstrument {
        DeribitInstrument {
            instrument_name: name.into(),
            kind: "spot".into(),
            base_currency: Some(base.into()),
            quote_currency: Some(quote.into()),
            settlement_currency: Some(quote.into()),
            is_active: Some(true),
            instrument_id: Some(id),
            tick_size: Some(0.01),
            min_trade_amount: Some(0.0001),
            contract_size: None,
            price_index: None,
        }
    }

    #[test]
    fn accepts_btc_usd_inverse_futures_and_usdc_linear() {
        let rows = vec![
            future("BTC-PERPETUAL", "BTC", "USD", 210838),
            future("BTC-25SEP26", "BTC", "USD", 1),
            future("BTC_USDC-PERPETUAL", "BTC", "USDC", 211704),
            future("ETH-PERPETUAL", "ETH", "USD", 2),
            future("BTCDVOL_USDC-PERPETUAL", "BTC", "USDC", 3),
        ];
        // DVOL name rejected even with BTC base
        let mut dvol = future("BTCDVOL_USDC-PERPETUAL", "BTC", "USDC", 3);
        dvol.instrument_name = "BTCDVOL_USDC-PERPETUAL".into();
        let accepted = filter_instruments(&rows);
        let names: Vec<_> = accepted.iter().map(|a| a.instrument_name.as_str()).collect();
        assert_eq!(
            names,
            vec!["BTC-PERPETUAL", "BTC-25SEP26", "BTC_USDC-PERPETUAL"]
        );
        assert!(accept_instrument(&dvol).is_err());
    }

    #[test]
    fn accepts_btc_base_spots_excludes_eth_btc() {
        let rows = vec![
            spot("BTC_USDC", "BTC", "USDC", 10),
            spot("BTC_USDT", "BTC", "USDT", 11),
            spot("BTC_USDE", "BTC", "USDE", 12),
            spot("ETH_BTC", "ETH", "BTC", 13),
        ];
        let accepted = filter_instruments(&rows);
        let names: Vec<_> = accepted.iter().map(|a| a.instrument_name.as_str()).collect();
        assert_eq!(names, vec!["BTC_USDC", "BTC_USDT", "BTC_USDE"]);
        assert!(matches!(
            accept_instrument(&rows[3]),
            Err(RejectReason::EthBtcSpot) | Err(RejectReason::NonBtcBase)
        ));
    }

    #[test]
    fn rejects_options_combos_and_inactive() {
        let mut option = future("BTC-25SEP26-100000-C", "BTC", "USD", 99);
        option.kind = "option".into();
        assert_eq!(accept_instrument(&option), Err(RejectReason::OptionOrCombo));

        let mut combo = future("BTC-FS-25SEP26", "BTC", "USD", 98);
        combo.kind = "future_combo".into();
        assert_eq!(accept_instrument(&combo), Err(RejectReason::OptionOrCombo));

        let mut inactive = future("BTC-PERPETUAL", "BTC", "USD", 210838);
        inactive.is_active = Some(false);
        assert_eq!(accept_instrument(&inactive), Err(RejectReason::Inactive));
    }
}
