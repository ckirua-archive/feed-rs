#![forbid(unsafe_code)]

pub mod feed_event;
pub mod fixed;
pub mod identity;
pub mod journal;
pub mod registry;
pub mod subscription;
pub mod universe;

pub use feed_event::*;
pub use fixed::{FixedPoint, Price, Quantity};
pub use identity::{IdentityError, MarketKey, MarketKind, QuoteCurrency, SymbolId};
pub use journal::{JournalRecord, JournalSource};
pub use registry::{AssetContextData, MetadataSymbol, RegistryDiff, RegistryError, RegistrySnapshot, Symbol, SymbolChange, SymbolRegistry};
pub use subscription::{is_perpetual_instrument, FeedChannel, SubscriptionKey, SubscriptionState};
pub use universe::{accept_futures, accept_futures_with, accept_spot, filter_futures, filter_futures_default, filter_spot, filter_spot_default, AcceptedFutures, AcceptedSpot, FuturesFilter, FuturesInstrument, KrakenFuturesInstrument, KrakenSpotPair, RejectReason, SpotFilter, SpotPair};

use serde::{Deserialize, Serialize};

/// Backwards-compatible minimal futures instrument metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Instrument {
    pub symbol: String,
    pub instrument_type: String,
    pub tradeable: bool,
    pub is_expired: bool,
}
impl Instrument {
    pub fn new(symbol: impl Into<String>, instrument_type: impl Into<String>, tradeable: bool, is_expired: bool) -> Self { Self { symbol: symbol.into(), instrument_type: instrument_type.into(), tradeable, is_expired } }
    pub fn is_publicly_feedable(&self) -> bool { self.tradeable && !self.is_expired }
    pub fn as_futures(&self) -> FuturesInstrument { FuturesInstrument::new(self.symbol.clone(), self.instrument_type.clone(), self.tradeable, self.is_expired) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn futures_filter_is_typed_and_fail_closed() {
        let rows = vec![
            FuturesInstrument::new("PF_XBTUSD", "flexible_futures", true, false),
            FuturesInstrument::new("PI_XBTUSD", "futures_inverse", true, false),
            FuturesInstrument::new("PF_BAD", "flexible_futures", false, false),
            FuturesInstrument::new("PF_OLD", "flexible_futures", true, true),
            FuturesInstrument::new("XBT_OPTION", "option", true, false),
        ];
        let accepted = filter_futures_default(&rows);
        assert_eq!(accepted.iter().map(|x| x.symbol.as_str()).collect::<Vec<_>>(), vec!["PF_XBTUSD", "PI_XBTUSD"]);
        assert_eq!(accept_futures(&rows[2]), Err(RejectReason::NotTradeable));
        assert_eq!(accept_futures(&rows[3]), Err(RejectReason::Expired));
    }

    #[test]
    fn spot_budget_country_quote_and_order_are_deterministic() {
        let rows = vec![
            SpotPair::new("ETH/EUR", "ETH", "EUR"),
            SpotPair::new("XBT/EUR", "XBT", "EUR"),
            SpotPair::new("SOL/USD", "SOL", "USD"),
            SpotPair::new("XBT/USDT", "XBT", "USDT"),
            SpotPair::new("DOGE/EUR", "DOGE", "EUR"),
        ];
        let accepted = filter_spot(&rows, &SpotFilter::new(3));
        assert_eq!(accepted.iter().map(|x| x.symbol.as_str()).collect::<Vec<_>>(), vec!["XBT/EUR", "ETH/EUR", "SOL/USD"]);
        assert_eq!(filter_spot(&rows, &SpotFilter::default()), Vec::<AcceptedSpot>::new());
        assert_eq!(accept_spot(&rows[3], &SpotFilter::new(1)), Err(RejectReason::UsdtNotAllowed));
    }

    #[test]
    fn kraken_prefixed_quotes_are_supported() {
        assert_eq!(QuoteCurrency::parse("ZEUR"), Some(QuoteCurrency::Eur));
        assert_eq!(QuoteCurrency::parse("ZUSD"), Some(QuoteCurrency::Usd));
    }

    #[test]
    fn registry_ids_and_snapshot_are_stable() {
        let entries = vec![MetadataSymbol::future("PF_ETHUSD", "flexible_futures"), MetadataSymbol::future("PF_XBTUSD", "flexible_futures")];
        let a = SymbolRegistry::from_metadata(entries.clone()).unwrap();
        let b = SymbolRegistry::from_metadata(entries).unwrap();
        assert_eq!(a.snapshot(), b.snapshot());
        assert_eq!(a.lookup_symbol("PF_ETHUSD").unwrap().id, SymbolId(1));
        assert_eq!(a.lookup_symbol("PF_XBTUSD").unwrap().id, SymbolId(2));
    }

    #[test]
    fn named_msgpack_round_trip() {
        let event = FeedEvent::Trade { symbol: "PF_XBTUSD".into(), price: 1.0, quantity: 2.0, timestamp_ms: 3 };
        let bytes = rmp_serde::to_vec_named(&event).unwrap();
        assert_eq!(rmp_serde::from_slice::<FeedEvent>(&bytes).unwrap(), event);
        let record = JournalRecord::new(7, event);
        let bytes = rmp_serde::to_vec_named(&record).unwrap();
        assert_eq!(rmp_serde::from_slice::<JournalRecord>(&bytes).unwrap(), record);
    }
}
