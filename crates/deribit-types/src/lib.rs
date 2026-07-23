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
pub use identity::{
    AssetId, IdentityError, MarketKey, MarketKind, QuoteCurrency, SymbolId,
};
pub use journal::{JournalRecord, JournalSource};
pub use registry::{
    AssetContextData, MetadataSymbol, RegistryDiff, RegistryError, RegistrySnapshot, Symbol,
    SymbolChange, SymbolRegistry,
};
pub use subscription::{
    is_perpetual_instrument, FeedChannel, SubscriptionKey, SubscriptionState, BTC_ESTIMATED_EXPIRATION_INDEXES,
    BTC_INSTRUMENT_STATE, BTC_PRICE_INDEXES, BTC_VOLATILITY_INDEXES,
};
pub use universe::{
    accept_instrument, filter_instruments, AcceptedInstrument, DeribitInstrument, RejectReason,
};

#[cfg(test)]
mod tests {
    use super::*;

    fn complete_entries() -> Vec<MetadataSymbol> {
        vec![
            MetadataSymbol::future("BTC-PERPETUAL", QuoteCurrency::Usd, 210838, 0, 1),
            MetadataSymbol::future("BTC-25SEP26", QuoteCurrency::Usd, 210839, 0, 1),
            MetadataSymbol::future("BTC_USDC-PERPETUAL", QuoteCurrency::Usdc, 211704, 4, 1),
            MetadataSymbol::spot("BTC_USDC", QuoteCurrency::Usdc, 1001, 4, 2),
            MetadataSymbol::spot("BTC_USDT", QuoteCurrency::Usdt, 1002, 4, 2),
            MetadataSymbol::spot("BTC_USDE", QuoteCurrency::Usde, 1003, 4, 2),
        ]
    }

    fn registry() -> SymbolRegistry {
        SymbolRegistry::complete_universe(complete_entries()).unwrap()
    }

    #[test]
    fn deterministic_asset_ids_and_required_markets() {
        let registry = registry();
        assert_eq!(
            registry.lookup(&MarketKey::btc_perpetual()).unwrap().asset_id,
            AssetId(210838)
        );
        assert_eq!(
            registry
                .lookup(&MarketKey::btc_usdc_perpetual())
                .unwrap()
                .asset_id,
            AssetId(211704)
        );
        assert_eq!(registry.len(), 6);
    }

    #[test]
    fn validation_rejects_duplicate_and_incomplete_identity() {
        let mut duplicate = complete_entries();
        duplicate.push(MetadataSymbol::future(
            "BTC-PERPETUAL",
            QuoteCurrency::Usd,
            210838,
            0,
            1,
        ));
        assert!(matches!(
            SymbolRegistry::from_metadata(duplicate),
            Err(RegistryError::DuplicateMarket(_))
        ));

        let mut missing_id = complete_entries();
        missing_id.push(MetadataSymbol {
            key: MarketKey::future("BTC-31JUL26", QuoteCurrency::Usd),
            instrument_id: None,
            size_decimals: Some(0),
            price_decimals: Some(1),
            tradeable: true,
            delisted: false,
        });
        assert!(matches!(
            SymbolRegistry::from_metadata(missing_id),
            Err(RegistryError::InvalidIdentity { .. })
        ));
    }

    #[test]
    fn required_universe_validation_is_fail_closed() {
        assert_eq!(
            SymbolRegistry::from_metadata(vec![MetadataSymbol::spot(
                "BTC_USDC",
                QuoteCurrency::Usdc,
                1001,
                4,
                2
            )]),
            Err(RegistryError::MissingBtcPerpetual)
        );
    }

    #[test]
    fn subscription_reconcile_disconnect_and_preserve_ack() {
        let first = registry();
        let mut state = SubscriptionState::from_registry(&first);
        let initial = state.subscribe_delta();
        assert_eq!(
            initial.len(),
            first.len() * 3
                + first
                    .symbols()
                    .iter()
                    .filter(|s| is_perpetual_instrument(&s.key.instrument_name))
                    .count()
                + BTC_VOLATILITY_INDEXES.len()
                + BTC_PRICE_INDEXES.len()
                + BTC_ESTIMATED_EXPIRATION_INDEXES.len()
                + BTC_INSTRUMENT_STATE.len()
        );
        assert!(initial.iter().any(|key| {
            key.channel == FeedChannel::Book
                && key.market.as_ref() == Some(&MarketKey::btc_perpetual())
        }));
        assert!(initial
            .iter()
            .any(|key| key.channel == FeedChannel::Ticker));
        assert!(initial.iter().any(|key| {
            key.channel == FeedChannel::Perpetual
                && key.market.as_ref() == Some(&MarketKey::btc_perpetual())
        }));
        assert!(initial.iter().any(|key| {
            matches!(
                &key.channel,
                FeedChannel::VolatilityIndex { index_name } if index_name == "btc_usd"
            ) && key.market.is_none()
        }));
        assert!(initial.iter().any(|key| {
            matches!(
                &key.channel,
                FeedChannel::VolatilityIndex { index_name } if index_name == "btc_usdc"
            )
        }));
        assert!(initial.iter().any(|key| {
            matches!(
                &key.channel,
                FeedChannel::PriceIndex { index_name } if index_name == "btc_usdt"
            )
        }));
        assert!(initial.iter().any(|key| {
            matches!(
                &key.channel,
                FeedChannel::EstimatedExpirationPrice { index_name } if index_name == "btc_usd"
            )
        }));
        assert!(initial.iter().any(|key| {
            matches!(
                &key.channel,
                FeedChannel::InstrumentState { kind, currency }
                    if kind == "option" && currency == "BTC"
            )
        }));
        assert!(initial.iter().any(|key| {
            matches!(
                &key.channel,
                FeedChannel::InstrumentState { kind, currency }
                    if kind == "future" && currency == "USDC"
            )
        }));
        state.mark_acknowledged(initial.clone());
        assert!(state.subscribe_delta().is_empty());

        let mut next_entries = complete_entries();
        next_entries.retain(|entry| entry.key.instrument_name != "BTC-25SEP26");
        next_entries.push(MetadataSymbol::future(
            "BTC-31JUL26",
            QuoteCurrency::Usd,
            210900,
            0,
            1,
        ));
        let next = SymbolRegistry::from_metadata(next_entries).unwrap();
        state.reconcile(&next);
        assert!(state.unsubscribe_delta().iter().any(|key| {
            key.market.as_ref()
                == Some(&MarketKey::future("BTC-25SEP26", QuoteCurrency::Usd))
        }));
        assert!(state.subscribe_delta().iter().any(|key| {
            key.market.as_ref()
                == Some(&MarketKey::future("BTC-31JUL26", QuoteCurrency::Usd))
        }));
        assert!(state
            .acknowledged()
            .contains(&SubscriptionKey::market(MarketKey::btc_perpetual(), FeedChannel::Book)));
        state.on_disconnect();
        assert!(state.acknowledged().is_empty());
        assert_eq!(state.subscribe_delta().len(), state.desired().len());
    }

    #[test]
    fn named_msgpack_round_trips_event_and_journal() {
        let event = FeedEvent::Mids(MidsUpdate {
            market: MarketKey::btc_perpetual(),
            mid: FixedPoint::new(12345, 2),
            exchange_ts_ms: Some(42),
            received_at_ms: 43,
        });
        let encoded = rmp_serde::to_vec_named(&event).unwrap();
        let decoded: FeedEvent = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(decoded, event);
        let record = JournalRecord::from_event(event);
        let encoded = rmp_serde::to_vec_named(&record).unwrap();
        let decoded: JournalRecord<FeedEvent> = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(decoded, record);
    }

    #[test]
    fn universe_filter_matches_locked_btc_non_option_rules() {
        let rows = vec![
            DeribitInstrument {
                instrument_name: "BTC-PERPETUAL".into(),
                kind: "future".into(),
                base_currency: Some("BTC".into()),
                quote_currency: Some("USD".into()),
                settlement_currency: Some("BTC".into()),
                is_active: Some(true),
                instrument_id: Some(210838),
                tick_size: Some(0.5),
                min_trade_amount: Some(10.0),
                contract_size: Some(10.0),
                price_index: None,
            },
            DeribitInstrument {
                instrument_name: "BTC_USDC-PERPETUAL".into(),
                kind: "future".into(),
                base_currency: Some("BTC".into()),
                quote_currency: Some("USDC".into()),
                settlement_currency: Some("USDC".into()),
                is_active: Some(true),
                instrument_id: Some(211704),
                tick_size: Some(0.5),
                min_trade_amount: Some(0.0001),
                contract_size: Some(0.0001),
                price_index: None,
            },
            DeribitInstrument {
                instrument_name: "BTC_USDC".into(),
                kind: "spot".into(),
                base_currency: Some("BTC".into()),
                quote_currency: Some("USDC".into()),
                settlement_currency: Some("USDC".into()),
                is_active: Some(true),
                instrument_id: Some(1),
                tick_size: Some(0.01),
                min_trade_amount: Some(0.0001),
                contract_size: None,
                price_index: None,
            },
            DeribitInstrument {
                instrument_name: "ETH_BTC".into(),
                kind: "spot".into(),
                base_currency: Some("ETH".into()),
                quote_currency: Some("BTC".into()),
                settlement_currency: Some("BTC".into()),
                is_active: Some(true),
                instrument_id: Some(2),
                tick_size: Some(0.0001),
                min_trade_amount: Some(0.001),
                contract_size: None,
                price_index: None,
            },
            DeribitInstrument {
                instrument_name: "BTCDVOL_USDC-PERPETUAL".into(),
                kind: "future".into(),
                base_currency: Some("BTC".into()),
                quote_currency: Some("USDC".into()),
                settlement_currency: Some("USDC".into()),
                is_active: Some(true),
                instrument_id: Some(3),
                tick_size: Some(0.1),
                min_trade_amount: Some(1.0),
                contract_size: Some(1.0),
                price_index: None,
            },
        ];
        let accepted = filter_instruments(&rows);
        let names: Vec<_> = accepted.iter().map(|a| a.instrument_name.as_str()).collect();
        assert_eq!(
            names,
            vec!["BTC-PERPETUAL", "BTC_USDC-PERPETUAL", "BTC_USDC"]
        );
    }
}
