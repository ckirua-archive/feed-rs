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
pub use subscription::{
    FeedChannel, SubscriptionKey, SubscriptionState, DEFAULT_DEPTH5_MAX_SYMBOLS,
};
pub use universe::{
    accept_futures, accept_futures_with, accept_spot, filter_futures, filter_futures_default,
    filter_spot, filter_spot_default, major_rank, AcceptedFutures, AcceptedSpot, FuturesFilter,
    FuturesSymbolInfo, RejectReason, SpotFilter, SpotSymbolInfo,
};

use serde::{Deserialize, Serialize};

/// Backwards-compatible minimal instrument metadata shared with the registry.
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn futures_filter_accepts_only_trading_perpetuals_with_allowed_quotes() {
        let rows = vec![
            FuturesSymbolInfo::new("BTCUSDT", "PERPETUAL", "TRADING", "BTC", "USDT"),
            FuturesSymbolInfo::new("ETHUSDT", "PERPETUAL", "TRADING", "ETH", "USDT"),
            FuturesSymbolInfo::new("BTCUSDT_240628", "CURRENT_QUARTER", "TRADING", "BTC", "USDT"),
            FuturesSymbolInfo::new("XEMUSDT", "PERPETUAL", "SETTLING", "XEM", "USDT"),
            FuturesSymbolInfo::new("BTCBUSD", "PERPETUAL", "TRADING", "BTC", "BUSD"),
        ];
        let accepted = filter_futures_default(&rows);
        assert_eq!(
            accepted.iter().map(|x| x.symbol.as_str()).collect::<Vec<_>>(),
            vec!["BTCUSDT", "ETHUSDT"]
        );
        assert_eq!(
            accept_futures(&rows[2]),
            Err(RejectReason::UnsupportedContractType)
        );
        assert_eq!(accept_futures(&rows[3]), Err(RejectReason::NotTrading));
        assert_eq!(accept_futures(&rows[4]), Err(RejectReason::UnsupportedQuote));
    }

    #[test]
    fn spot_budget_quote_and_order_are_deterministic() {
        let rows = vec![
            SpotSymbolInfo::new("ETHUSDT", "ETH", "USDT"),
            SpotSymbolInfo::new("BTCUSDT", "BTC", "USDT"),
            SpotSymbolInfo::new("SOLUSDC", "SOL", "USDC"),
            SpotSymbolInfo::new("BTCTRY", "BTC", "TRY"),
            SpotSymbolInfo::new("DOGEUSDT", "DOGE", "USDT"),
        ];
        let accepted = filter_spot(&rows, &SpotFilter::new(3));
        assert_eq!(
            accepted.iter().map(|x| x.symbol.as_str()).collect::<Vec<_>>(),
            vec!["BTCUSDT", "ETHUSDT", "SOLUSDC"]
        );
        assert_eq!(filter_spot(&rows, &SpotFilter::default()), Vec::<AcceptedSpot>::new());
        assert_eq!(
            accept_spot(&rows[3], &SpotFilter::new(1)),
            Err(RejectReason::UnsupportedQuote)
        );
        let mut halted = SpotSymbolInfo::new("BNBUSDT", "BNB", "USDT");
        halted.status = "BREAK".into();
        assert_eq!(accept_spot(&halted, &SpotFilter::new(1)), Err(RejectReason::NotTrading));
    }

    #[test]
    fn registry_ids_and_snapshot_are_stable() {
        let entries = vec![MetadataSymbol::future("BTCUSDT", "PERPETUAL"), MetadataSymbol::future("ETHUSDT", "PERPETUAL")];
        let a = SymbolRegistry::from_metadata(entries.clone()).unwrap();
        let b = SymbolRegistry::from_metadata(entries).unwrap();
        assert_eq!(a.snapshot(), b.snapshot());
        assert_eq!(a.lookup_symbol("BTCUSDT").unwrap().id, SymbolId(1));
        assert_eq!(a.lookup_symbol("ETHUSDT").unwrap().id, SymbolId(2));
    }

    #[test]
    fn desired_subscriptions_include_bounded_depth5_for_top_n() {
        let registry = SymbolRegistry::from_metadata([
            MetadataSymbol::future("BTCUSDT", "PERPETUAL"),
            MetadataSymbol::future("ETHUSDT", "PERPETUAL"),
            MetadataSymbol::future("DOGEUSDT", "PERPETUAL"),
        ])
        .unwrap();
        let state = SubscriptionState::from_registry_with_depth(&registry, 2);
        assert_eq!(state.desired().len(), 8); // 3 markets × (trades+ticker) + 2 depth5
        let depth: Vec<_> = state
            .desired()
            .iter()
            .filter(|key| key.channel == FeedChannel::Depth5)
            .map(|key| key.market.symbol.as_str())
            .collect();
        assert_eq!(depth, vec!["BTCUSDT", "ETHUSDT"]);
        let none = SubscriptionState::from_registry_with_depth(&registry, 0);
        assert!(none
            .desired()
            .iter()
            .all(|key| matches!(key.channel, FeedChannel::Trades | FeedChannel::Ticker)));
    }

    #[test]
    fn named_msgpack_round_trip() {
        let event = FeedEvent::Trade { symbol: "BTCUSDT".into(), price: 1.0, quantity: 2.0, timestamp_ms: 3 };
        let bytes = rmp_serde::to_vec_named(&event).unwrap();
        assert_eq!(rmp_serde::from_slice::<FeedEvent>(&bytes).unwrap(), event);
        let record = JournalRecord::new(7, event);
        let bytes = rmp_serde::to_vec_named(&record).unwrap();
        assert_eq!(rmp_serde::from_slice::<JournalRecord>(&bytes).unwrap(), record);
    }
}
