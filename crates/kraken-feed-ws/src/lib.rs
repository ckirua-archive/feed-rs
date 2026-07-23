#![forbid(unsafe_code)]

pub mod config;
pub mod decode;
pub mod session;

pub use config::{FuturesWsConfig, ReconnectConfig, SpotWsV2Config, WsConfigError, WsEndpoint};
pub use decode::*;
pub use session::*;

use kraken_types::Instrument;
use serde::{Deserialize, Serialize};

/// Venue-neutral subscription request retained for compatibility with callers that
/// only have legacy `Instrument` metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WsSubscription {
    pub channel: String,
    pub symbols: Vec<String>,
}
impl WsSubscription {
    pub fn new<I, S>(channel: impl Into<String>, symbols: I) -> Result<Self, WsConfigError>
    where I: IntoIterator<Item = S>, S: Into<String> {
        let channel = channel.into();
        let symbols = symbols.into_iter().map(Into::into).collect::<Vec<_>>();
        if channel.trim().is_empty() { return Err(WsConfigError::EmptyChannel); }
        if symbols.is_empty() { return Err(WsConfigError::EmptySymbols); }
        if symbols.iter().any(|s| s.trim().is_empty()) { return Err(WsConfigError::EmptySymbol); }
        Ok(Self { channel, symbols })
    }
    pub fn accepts(&self, instrument: &Instrument) -> bool { instrument.is_publicly_feedable() && self.symbols.iter().any(|symbol| symbol == &instrument.symbol) }
}

pub const FUTURES_WS_V1_ENDPOINT: &str = "wss://futures.kraken.com/ws/v1";
pub const SPOT_WS_V2_ENDPOINT: &str = "wss://ws.kraken.com/v2";
