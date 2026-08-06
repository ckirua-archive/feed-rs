#![forbid(unsafe_code)]

pub mod config;
pub mod decode;
pub mod metadata;
pub mod session;

pub use config::{CombinedWsConfig, ReconnectConfig, WsConfigError, WsEndpoint};
pub use decode::*;
pub use metadata::{
    parse_futures_exchange_info, parse_spot_exchange_info, BinanceRestClient, DiscoveryError,
    DiscoveryFixtures, DiscoverySnapshot, FixtureTransport, MetadataDiscovery, RestRequest,
    RestTransport,
};
pub use session::*;

pub const SPOT_COMBINED_ENDPOINT: &str = "wss://stream.binance.com:9443/stream";
pub const FUTURES_COMBINED_ENDPOINT: &str = "wss://fstream.binance.com/stream";
pub const SPOT_EXCHANGE_INFO_URL: &str = "https://api.binance.com/api/v3/exchangeInfo";
pub const FUTURES_EXCHANGE_INFO_URL: &str = "https://fapi.binance.com/fapi/v1/exchangeInfo";
