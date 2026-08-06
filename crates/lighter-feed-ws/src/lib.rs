#![forbid(unsafe_code)]

//! Lighter public websocket client: subscription encoding, message decoding,
//! and a bounded reconnecting session over the documented stream endpoint
//! `wss://mainnet.zklighter.elliot.ai/stream`.

pub mod config;
pub mod decode;
pub mod session;

pub use config::{LighterWsConfig, ReconnectConfig, WsConfigError, WsEndpoint, DEFAULT_PING_INTERVAL, MAINNET_WS_ENDPOINT, TESTNET_WS_ENDPOINT};
pub use decode::*;
pub use session::*;
