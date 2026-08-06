#![forbid(unsafe_code)]

//! Shared types for the Lighter public market-data venue: market identity,
//! symbol registry, normalized feed events, subscriptions, and the framed
//! MessagePack journal codec.

pub mod feed_event;
pub mod fixed;
pub mod identity;
pub mod journal;
pub mod registry;
pub mod subscription;

pub use feed_event::*;
pub use fixed::{FixedPoint, Price, Quantity};
pub use identity::{IdentityError, MarketId, MarketKey, MarketKind, SymbolId};
pub use journal::{FrameReadError, FrameReader, JournalError, JournalRecord};
pub use registry::{MetadataSymbol, RegistryDiff, RegistryError, RegistrySnapshot, Symbol, SymbolChange, SymbolRegistry};
pub use subscription::{FeedChannel, SubscriptionKey, SubscriptionState};

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata() -> Vec<MetadataSymbol> {
        vec![
            MetadataSymbol { size_decimals: 4, price_decimals: 2, ..MetadataSymbol::perp("ETH", 0) },
            MetadataSymbol { size_decimals: 5, price_decimals: 1, ..MetadataSymbol::perp("BTC", 1) },
        ]
    }

    #[test]
    fn registry_ids_and_snapshot_are_stable() {
        let a = SymbolRegistry::from_metadata(metadata()).unwrap();
        let b = SymbolRegistry::from_metadata(metadata()).unwrap();
        assert_eq!(a.snapshot(), b.snapshot());
        assert_eq!(a.lookup_symbol("BTC").unwrap().id, SymbolId(1));
        assert_eq!(a.lookup_symbol("ETH").unwrap().id, SymbolId(2));
        assert_eq!(a.lookup_market_id(0).unwrap().symbol(), "ETH");
    }

    #[test]
    fn registry_rejects_duplicate_market_ids_and_keys() {
        let duplicate_id = vec![MetadataSymbol::perp("ETH", 3), MetadataSymbol::perp("BTC", 3)];
        assert_eq!(
            SymbolRegistry::from_metadata(duplicate_id).unwrap_err(),
            RegistryError::DuplicateMarketId(3)
        );
        let duplicate_key = vec![MetadataSymbol::perp("ETH", 0), MetadataSymbol::perp("ETH", 1)];
        assert!(matches!(
            SymbolRegistry::from_metadata(duplicate_key).unwrap_err(),
            RegistryError::DuplicateMarket(_)
        ));
    }

    #[test]
    fn refresh_preserves_ids_and_reports_diff() {
        let old = SymbolRegistry::from_metadata(metadata()).unwrap();
        let mut next = metadata();
        next.push(MetadataSymbol::perp("SOL", 2));
        let new = SymbolRegistry::from_metadata_with_previous(next, Some(&old)).unwrap();
        assert_eq!(new.lookup_symbol("BTC").unwrap().id, SymbolId(1));
        assert_eq!(new.lookup_symbol("SOL").unwrap().id, SymbolId(3));
        let diff = SymbolRegistry::diff(&old, &new);
        assert_eq!(diff.added.len(), 1);
        assert!(diff.removed.is_empty());
        assert!(diff.changed.is_empty());
    }

    #[test]
    fn subscription_state_targets_trades_and_ticker_only() {
        let registry = SymbolRegistry::from_metadata(metadata()).unwrap();
        let mut state = SubscriptionState::from_registry(&registry);
        assert_eq!(state.desired().len(), 4);
        assert!(state
            .desired()
            .iter()
            .all(|key| matches!(key.channel, FeedChannel::Trades | FeedChannel::Ticker)));
        let key = SubscriptionKey::new(0, FeedChannel::Trades);
        state.acknowledge(key);
        assert!(state.acknowledged().contains(&key));
        assert_eq!(state.pending_subscribe().len(), 3);
        state.on_disconnect();
        assert!(state.acknowledged().is_empty());
        assert_eq!(state.pending_subscribe().len(), 4);
    }

    #[test]
    fn fixed_point_parses_lighter_decimal_strings() {
        let price = FixedPoint::parse("2181.83").unwrap();
        assert_eq!(price.to_string(), "2181.83");
        let size = FixedPoint::parse("0.1336").unwrap();
        assert_eq!(size.to_string(), "0.1336");
        assert!(FixedPoint::parse("0.00000").unwrap().is_zero());
    }

    #[test]
    fn named_msgpack_round_trip() {
        let event = FeedEvent::Trades(TradeUpdate {
            market: MarketKey::perp("ETH"),
            trades: vec![TradeRecord {
                trade_id: Some("16164557907".into()),
                price: FixedPoint::parse("2181.83").unwrap(),
                quantity: FixedPoint::parse("0.1336").unwrap(),
                side: Some("buy".into()),
                exchange_ts_ms: Some(1_773_854_156_654),
            }],
            exchange_ts_ms: Some(1_773_854_156_654),
            received_at_ms: 1_773_854_157_000,
        });
        let bytes = rmp_serde::to_vec_named(&event).unwrap();
        assert_eq!(rmp_serde::from_slice::<FeedEvent>(&bytes).unwrap(), event);
        let record = JournalRecord::new(7, event);
        let frame = journal::encode_record(&record).unwrap();
        assert_eq!(
            u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize,
            frame.len() - 4
        );
        let decoded: Vec<JournalRecord> = journal::read_records(frame.as_slice()).unwrap();
        assert_eq!(decoded, vec![record]);
    }

    #[test]
    fn journal_rejects_truncated_and_corrupt_frames() {
        let record = JournalRecord::new(
            1,
            FeedEvent::Heartbeat(Heartbeat { received_at_ms: 1, exchange_ts_ms: None }),
        );
        let bytes = journal::encode_record(&record).unwrap();
        assert!(matches!(
            journal::read_records::<_, JournalRecord>(&bytes[..bytes.len() - 1]),
            Err(FrameReadError::Truncated { .. })
        ));
        assert!(matches!(
            journal::read_records::<_, JournalRecord>(&[0u8, 0, 0, 0][..]),
            Err(FrameReadError::InvalidLength { .. })
        ));
    }

    #[test]
    fn next_sequence_scans_existing_records() {
        let path = std::env::temp_dir().join(format!(
            "lighter-types-journal-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        assert_eq!(journal::next_sequence_from_path(&path).unwrap(), 0);
        let mut bytes = Vec::new();
        for sequence in [4u64, 9, 7] {
            let record = JournalRecord::new(
                sequence,
                FeedEvent::Heartbeat(Heartbeat { received_at_ms: sequence, exchange_ts_ms: None }),
            );
            bytes.extend_from_slice(&journal::encode_record(&record).unwrap());
        }
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(journal::next_sequence_from_path(&path).unwrap(), 10);
        std::fs::remove_file(path).unwrap();
    }
}
