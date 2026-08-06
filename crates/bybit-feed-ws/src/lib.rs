#![forbid(unsafe_code)]

//! Bybit v5 public websocket protocol: instrument discovery over REST,
//! deterministic message decoding, subscription bookkeeping, and a bounded
//! reconnect/backoff session with application-level ping/pong.

pub mod config;
pub mod decode;
pub mod discovery;
pub mod session;

pub use config::{PublicWsConfig, ReconnectConfig, WsConfigError, WsEndpoint};
pub use decode::*;
pub use discovery::{
    parse_instruments_info, BybitRestClient, DiscoveryError, DiscoveryFixtures, DiscoverySnapshot,
    FixtureTransport, MetadataDiscovery, RestRequest, RestTransport,
};
pub use session::*;

/// Bybit v5 public spot stream.
pub const SPOT_WS_ENDPOINT: &str = "wss://stream.bybit.com/v5/public/spot";
/// Bybit v5 public USDT/USDC perpetual stream.
pub const LINEAR_WS_ENDPOINT: &str = "wss://stream.bybit.com/v5/public/linear";
/// Bybit v5 spot instrument metadata.
pub const SPOT_INSTRUMENTS_URL: &str =
    "https://api.bybit.com/v5/market/instruments-info?category=spot&limit=1000";
/// Bybit v5 linear instrument metadata.
pub const LINEAR_INSTRUMENTS_URL: &str =
    "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000";
