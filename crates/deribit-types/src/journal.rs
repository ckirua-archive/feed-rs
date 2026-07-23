use feed_journal::JournalStream;
use crate::feed_event::FeedEvent;
use crate::MarketKey;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum JournalSource {
    Symbols,
    Mids,
    Contexts,
    Books,
    Trades,
    VolatilityIndex,
    PriceIndex,
    EstimatedExpirationPrice,
    Perpetual,
    InstrumentState,
    Status,
}

impl JournalSource {
    pub const ALL: [Self; 11] = [
        Self::Symbols,
        Self::Mids,
        Self::Contexts,
        Self::Books,
        Self::Trades,
        Self::VolatilityIndex,
        Self::PriceIndex,
        Self::EstimatedExpirationPrice,
        Self::Perpetual,
        Self::InstrumentState,
        Self::Status,
    ];

    pub const fn file_name(self) -> &'static str {
        match self {
            Self::Symbols => "feed-symbols.msgpack",
            Self::Mids => "feed-mids.msgpack",
            Self::Contexts => "feed-contexts.msgpack",
            Self::Books => "feed-books.msgpack",
            Self::Trades => "feed-trades.msgpack",
            Self::VolatilityIndex => "feed-volatility.msgpack",
            Self::PriceIndex => "feed-price-index.msgpack",
            Self::EstimatedExpirationPrice => "feed-estimated-expiration.msgpack",
            Self::Perpetual => "feed-perpetual.msgpack",
            Self::InstrumentState => "feed-instrument-state.msgpack",
            Self::Status => "feed-status.msgpack",
        }
    }

    pub const fn stream_name(self) -> &'static str {
        match self {
            Self::Symbols => "feed-symbols",
            Self::Mids => "feed-mids",
            Self::Contexts => "feed-contexts",
            Self::Books => "feed-books",
            Self::Trades => "feed-trades",
            Self::VolatilityIndex => "feed-volatility",
            Self::PriceIndex => "feed-price-index",
            Self::EstimatedExpirationPrice => "feed-estimated-expiration",
            Self::Perpetual => "feed-perpetual",
            Self::InstrumentState => "feed-instrument-state",
            Self::Status => "feed-status",
        }
    }

    pub fn for_event(event: &FeedEvent) -> Self {
        match event {
            FeedEvent::SymbolsSnapshot { .. } | FeedEvent::SymbolsDiff { .. } => Self::Symbols,
            FeedEvent::Mids(_) => Self::Mids,
            FeedEvent::AssetCtx(_) => Self::Contexts,
            FeedEvent::L2BookSnapshot(_) | FeedEvent::L2BookDiff(_) => Self::Books,
            FeedEvent::Trades(_) => Self::Trades,
            FeedEvent::VolatilityIndex(_) => Self::VolatilityIndex,
            FeedEvent::PriceIndex(_) => Self::PriceIndex,
            FeedEvent::EstimatedExpirationPrice(_) => Self::EstimatedExpirationPrice,
            FeedEvent::Perpetual(_) => Self::Perpetual,
            FeedEvent::InstrumentState(_) => Self::InstrumentState,
            FeedEvent::SubscriptionStatus(_) | FeedEvent::WsStatus(_) | FeedEvent::Heartbeat(_) => Self::Status,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JournalRecord<T> {
    pub received_at_ms: u64,
    pub exchange_ts_ms: Option<u64>,
    pub source: JournalSource,
    pub market: Option<MarketKey>,
    pub payload: T,
}

impl<T> JournalRecord<T> {
    pub fn new(received_at_ms: u64, exchange_ts_ms: Option<u64>, source: JournalSource, market: Option<MarketKey>, payload: T) -> Self {
        Self { received_at_ms, exchange_ts_ms, source, market, payload }
    }
}

impl JournalRecord<FeedEvent> {
    pub fn from_event(event: FeedEvent) -> Self {
        let received_at_ms = event.received_at_ms();
        let market = event.market().cloned();
        let exchange_ts_ms = match &event {
            FeedEvent::Mids(v) => v.exchange_ts_ms,
            FeedEvent::AssetCtx(v) => v.exchange_ts_ms,
            FeedEvent::L2BookSnapshot(v) => v.exchange_ts_ms,
            FeedEvent::L2BookDiff(v) => v.exchange_ts_ms,
            FeedEvent::Trades(v) => v.exchange_ts_ms,
            FeedEvent::VolatilityIndex(v) => v.exchange_ts_ms,
            FeedEvent::PriceIndex(v) => v.exchange_ts_ms,
            FeedEvent::EstimatedExpirationPrice(v) => v.exchange_ts_ms,
            FeedEvent::Perpetual(v) => v.exchange_ts_ms,
            FeedEvent::InstrumentState(v) => v.exchange_ts_ms,
            FeedEvent::Heartbeat(v) => v.exchange_ts_ms,
            FeedEvent::SymbolsSnapshot { .. }
            | FeedEvent::SymbolsDiff { .. }
            | FeedEvent::SubscriptionStatus(_)
            | FeedEvent::WsStatus(_) => None,
        };
        Self::new(received_at_ms, exchange_ts_ms, JournalSource::for_event(&event), market, event)
    }
}


impl JournalStream for JournalSource {
    fn file_name(self) -> &'static str {
        Self::file_name(self)
    }

    fn stream_name(self) -> &'static str {
        Self::stream_name(self)
    }
}
