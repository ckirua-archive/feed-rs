use crate::{fixed::{Price, Quantity}, registry::{RegistryDiff, RegistrySnapshot}, MarketKey};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookLevel { pub price: Price, pub quantity: Quantity }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeRecord {
    pub trade_id: Option<String>,
    pub price: Price,
    pub quantity: Quantity,
    /// Taker side (`buy` when the maker order was an ask).
    pub side: Option<String>,
    pub exchange_ts_ms: Option<u64>,
}

/// Top-of-book update sourced from Lighter's `ticker` (BBO) channel. One level
/// per side keeps the launch feed shallow by design (no full depth).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookUpdate {
    pub market: MarketKey,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    /// Lighter matching-engine nonce, monotonically increasing per market.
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
pub enum WsConnectionStatus { Connecting, Connected, Disconnected, Failed }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WsStatus { pub status: WsConnectionStatus, pub received_at_ms: u64, pub detail: Option<String> }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Heartbeat { pub received_at_ms: u64, pub exchange_ts_ms: Option<u64> }

/// Normalized public market-data model shared by the TCP fanout, journal, and
/// ClickHouse projection. Named MessagePack keeps the wire forwards-compatible.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum FeedEvent {
    SymbolsSnapshot { snapshot: RegistrySnapshot, received_at_ms: u64 },
    SymbolsDiff { diff: RegistryDiff, received_at_ms: u64 },
    Trades(TradeUpdate),
    BookUpdate(BookUpdate),
    WsStatus(WsStatus),
    Heartbeat(Heartbeat),
}

impl FeedEvent {
    pub fn symbol(&self) -> &str {
        match self {
            Self::Trades(v) => &v.market.symbol,
            Self::BookUpdate(v) => &v.market.symbol,
            Self::SymbolsSnapshot { .. } | Self::SymbolsDiff { .. } | Self::WsStatus(_) | Self::Heartbeat(_) => "",
        }
    }
    pub fn market(&self) -> Option<&MarketKey> {
        match self { Self::Trades(v) => Some(&v.market), Self::BookUpdate(v) => Some(&v.market), _ => None }
    }
    pub fn timestamp_ms(&self) -> u64 {
        match self {
            Self::SymbolsSnapshot { received_at_ms, .. } | Self::SymbolsDiff { received_at_ms, .. } => *received_at_ms,
            Self::Trades(v) => v.received_at_ms,
            Self::BookUpdate(v) => v.received_at_ms,
            Self::WsStatus(v) => v.received_at_ms,
            Self::Heartbeat(v) => v.received_at_ms,
        }
    }
}
