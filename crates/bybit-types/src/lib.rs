#![forbid(unsafe_code)]

//! Shared types for the Bybit v5 public market-data venue: market identity,
//! symbol registry, the normalized `FeedEvent` model, launch-capped universe
//! filtering, and the framed MessagePack journal codec.

pub mod feed_event;
pub mod fixed;
pub mod identity;
pub mod journal;
pub mod registry;
pub mod subscription;
pub mod universe;

pub use feed_event::*;
pub use fixed::{FixedPoint, Price, Quantity};
pub use identity::{IdentityError, MarketKey, MarketKind, SymbolId};
pub use journal::{JournalRecord, JournalSource};
pub use registry::{
    AssetContextData, MetadataSymbol, RegistryDiff, RegistryError, RegistrySnapshot, Symbol,
    SymbolChange, SymbolRegistry,
};
pub use subscription::{FeedChannel, SubscriptionKey, SubscriptionState};
pub use universe::{
    accept_instrument, filter_universe, filter_universe_default, AcceptedInstrument,
    InstrumentInfo, RejectReason, UniverseFilter,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn universe_filter_is_typed_and_fail_closed() {
        let rows = vec![
            InstrumentInfo::linear_perpetual("BTCUSDT", "BTC", "USDT"),
            InstrumentInfo::linear_perpetual("ETHUSDT", "ETH", "USDT"),
            InstrumentInfo {
                status: "PreLaunch".into(),
                ..InstrumentInfo::linear_perpetual("NEWUSDT", "NEW", "USDT")
            },
            InstrumentInfo {
                contract_type: Some("LinearFutures".into()),
                ..InstrumentInfo::linear_perpetual("BTC-06AUG26", "BTC", "USDT")
            },
            InstrumentInfo::spot("BTCEUR", "BTC", "EUR"),
        ];
        let accepted = filter_universe_default(&rows, 50);
        assert_eq!(
            accepted
                .iter()
                .map(|x| x.symbol.as_str())
                .collect::<Vec<_>>(),
            vec!["BTCUSDT", "ETHUSDT"]
        );
        assert_eq!(
            accept_instrument(&rows[2], &UniverseFilter::default()),
            Err(RejectReason::NotTrading)
        );
        assert_eq!(
            accept_instrument(&rows[3], &UniverseFilter::default()),
            Err(RejectReason::UnsupportedContractType)
        );
        assert_eq!(
            accept_instrument(&rows[4], &UniverseFilter::default()),
            Err(RejectReason::UnsupportedQuote)
        );
    }

    #[test]
    fn universe_cap_and_ordering_are_deterministic() {
        let rows = vec![
            InstrumentInfo::spot("SOLUSDT", "SOL", "USDT"),
            InstrumentInfo::linear_perpetual("ETHUSDT", "ETH", "USDT"),
            InstrumentInfo::spot("BTCUSDT", "BTC", "USDT"),
            InstrumentInfo::linear_perpetual("BTCUSDT", "BTC", "USDT"),
            InstrumentInfo::spot("AAVEUSDT", "AAVE", "USDT"),
        ];
        let accepted = filter_universe(&rows, &UniverseFilter::new(3));
        assert_eq!(
            accepted
                .iter()
                .map(|x| (x.symbol.as_str(), x.kind))
                .collect::<Vec<_>>(),
            vec![
                ("BTCUSDT", MarketKind::Linear),
                ("BTCUSDT", MarketKind::Spot),
                ("ETHUSDT", MarketKind::Linear),
            ]
        );
        assert!(filter_universe(&rows, &UniverseFilter::new(0)).is_empty());
    }

    #[test]
    fn spot_and_linear_share_symbols_without_registry_collision() {
        let registry = SymbolRegistry::from_metadata([
            MetadataSymbol::linear("BTCUSDT", "LinearPerpetual"),
            MetadataSymbol::spot("BTCUSDT", "BTC", "USDT"),
        ])
        .unwrap();
        assert_eq!(registry.len(), 2);
        assert!(registry.lookup(&MarketKey::linear("BTCUSDT")).is_some());
        assert!(registry.lookup(&MarketKey::spot("BTCUSDT")).is_some());
    }

    #[test]
    fn registry_ids_and_snapshot_are_stable() {
        let entries = vec![
            MetadataSymbol::linear("ETHUSDT", "LinearPerpetual"),
            MetadataSymbol::linear("BTCUSDT", "LinearPerpetual"),
        ];
        let a = SymbolRegistry::from_metadata(entries.clone()).unwrap();
        let b = SymbolRegistry::from_metadata(entries).unwrap();
        assert_eq!(a.snapshot(), b.snapshot());
        assert_eq!(a.lookup_symbol("BTCUSDT").unwrap().id, SymbolId(1));
        assert_eq!(a.lookup_symbol("ETHUSDT").unwrap().id, SymbolId(2));
    }

    #[test]
    fn subscription_topics_cover_trades_ticker_and_orderbook1() {
        let registry =
            SymbolRegistry::from_metadata([MetadataSymbol::linear("BTCUSDT", "LinearPerpetual")])
                .unwrap();
        let state = SubscriptionState::from_registry(&registry);
        let topics = state
            .desired()
            .iter()
            .map(SubscriptionKey::topic)
            .collect::<Vec<_>>();
        assert_eq!(
            topics,
            vec![
                "publicTrade.BTCUSDT",
                "tickers.BTCUSDT",
                "orderbook.1.BTCUSDT"
            ]
        );
        assert_eq!(
            FeedChannel::from_topic("publicTrade.BTCUSDT"),
            Some((FeedChannel::Trades, "BTCUSDT"))
        );
        assert_eq!(
            FeedChannel::from_topic("tickers.ETHUSDT"),
            Some((FeedChannel::Ticker, "ETHUSDT"))
        );
        assert_eq!(
            FeedChannel::from_topic("orderbook.1.BTCUSDT"),
            Some((FeedChannel::Orderbook1, "BTCUSDT"))
        );
        // Deeper books remain unsupported.
        assert_eq!(FeedChannel::from_topic("orderbook.50.BTCUSDT"), None);
    }

    #[test]
    fn named_msgpack_round_trip() {
        let event = FeedEvent::Trade {
            symbol: "BTCUSDT".into(),
            price: 1.0,
            quantity: 2.0,
            timestamp_ms: 3,
        };
        let bytes = rmp_serde::to_vec_named(&event).unwrap();
        assert_eq!(rmp_serde::from_slice::<FeedEvent>(&bytes).unwrap(), event);
        let record = JournalRecord::new(7, event);
        let bytes = rmp_serde::to_vec_named(&record).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<JournalRecord>(&bytes).unwrap(),
            record
        );
    }
}
