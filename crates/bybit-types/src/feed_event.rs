use crate::{
    fixed::{Price, Quantity},
    registry::{RegistryDiff, RegistrySnapshot},
    MarketKey,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: Price,
    pub quantity: Quantity,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeRecord {
    pub trade_id: Option<String>,
    pub price: Price,
    pub quantity: Quantity,
    pub side: Option<String>,
    pub exchange_ts_ms: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookUpdate {
    pub market: MarketKey,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub sequence: Option<u64>,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeUpdate {
    pub market: MarketKey,
    pub trades: Vec<TradeRecord>,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum WsConnectionStatus {
    Connecting,
    Connected,
    Disconnected,
    Failed,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WsStatus {
    pub status: WsConnectionStatus,
    pub received_at_ms: u64,
    pub detail: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Heartbeat {
    pub received_at_ms: u64,
    pub exchange_ts_ms: Option<u64>,
}

/// Normalized public market-data model. Legacy variants remain available for sibling crates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum FeedEvent {
    Trade {
        symbol: String,
        price: f64,
        quantity: f64,
        timestamp_ms: u64,
    },
    Book {
        symbol: String,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
        timestamp_ms: u64,
    },
    SymbolsSnapshot {
        snapshot: RegistrySnapshot,
        received_at_ms: u64,
    },
    SymbolsDiff {
        diff: RegistryDiff,
        received_at_ms: u64,
    },
    Trades(TradeUpdate),
    BookUpdate(BookUpdate),
    WsStatus(WsStatus),
    Heartbeat(Heartbeat),
}
impl FeedEvent {
    pub fn symbol(&self) -> &str {
        match self {
            Self::Trade { symbol, .. } | Self::Book { symbol, .. } => symbol,
            Self::Trades(v) => &v.market.symbol,
            Self::BookUpdate(v) => &v.market.symbol,
            Self::SymbolsSnapshot { .. }
            | Self::SymbolsDiff { .. }
            | Self::WsStatus(_)
            | Self::Heartbeat(_) => "",
        }
    }
    pub fn market(&self) -> Option<&MarketKey> {
        match self {
            Self::Trades(v) => Some(&v.market),
            Self::BookUpdate(v) => Some(&v.market),
            _ => None,
        }
    }
    pub fn timestamp_ms(&self) -> u64 {
        match self {
            Self::Trade { timestamp_ms, .. } | Self::Book { timestamp_ms, .. } => *timestamp_ms,
            Self::SymbolsSnapshot { received_at_ms, .. }
            | Self::SymbolsDiff { received_at_ms, .. } => *received_at_ms,
            Self::Trades(v) => v.received_at_ms,
            Self::BookUpdate(v) => v.received_at_ms,
            Self::WsStatus(v) => v.received_at_ms,
            Self::Heartbeat(v) => v.received_at_ms,
        }
    }
}

pub type AllTrades = TradeUpdate;
pub type L2Book = BookUpdate;
