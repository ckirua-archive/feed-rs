use binance_types::{FuturesFilter, SpotFilter};
use std::fmt;
use std::path::PathBuf;
use std::{env, time::Duration};
use thiserror::Error;

pub const DEFAULT_FEED_PORT: u16 = 6403;
pub const DEFAULT_HEALTH_PORT: u16 = 6404;
/// Launch cap: at most 200 symbols total (futures first, spot as bounded fill).
pub const DEFAULT_MAX_SYMBOLS: usize = 200;
/// Depth5 only on the top-N majors within the symbol cap (volume-safe).
pub const DEFAULT_DEPTH5_MAX_SYMBOLS: usize = binance_types::DEFAULT_DEPTH5_MAX_SYMBOLS;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigError {
    #[error("{name} must be a valid port number: {value}")]
    InvalidPort { name: &'static str, value: String },
    #[error("BINANCE_FEED_LIVE must be true or false, got {0}")]
    InvalidLive(String),
    #[error("invalid {key} value {value:?}; expected {expected}")]
    InvalidValue {
        key: &'static str,
        value: String,
        expected: &'static str,
    },
    #[error("invalid {key} value {value:?}")]
    InvalidNumber { key: &'static str, value: String },
    #[error("{key} is required when ClickHouse is enabled")]
    MissingClickHouseValue { key: &'static str },
}

#[derive(Clone, PartialEq, Eq)]
pub struct FeedConfig {
    pub feed_host: String,
    pub feed_port: u16,
    pub health_host: String,
    pub health_port: u16,
    pub futures_rest_url: String,
    pub spot_rest_url: String,
    pub futures_ws_url: String,
    pub spot_ws_url: String,
    pub metadata_refresh: Duration,
    /// Total symbol budget across futures and spot.
    pub max_symbols: usize,
    /// How many capped symbols also subscribe to `@depth5@100ms` (majors-first).
    pub depth5_max_symbols: usize,
    pub futures_max_instruments: Option<usize>,
    pub spot_max_pairs: usize,
    pub spot_enabled: bool,
    pub max_response_bytes: usize,
    pub tcp_max_frame_bytes: usize,
    pub trade_capacity: usize,
    pub journal_path: PathBuf,
    pub persistence_queue_capacity: usize,
    pub persistence_batch_size: usize,
    pub persistence_ready_percent: u8,
    pub clickhouse_enabled: bool,
    pub clickhouse_host: String,
    pub clickhouse_http_port: u16,
    pub clickhouse_user: String,
    pub clickhouse_password: String,
    pub clickhouse_database: String,
    pub live: bool,
    pub futures_filter: FuturesFilter,
    pub spot_filter: SpotFilter,
}

impl fmt::Debug for FeedConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeedConfig")
            .field("feed_host", &self.feed_host)
            .field("feed_port", &self.feed_port)
            .field("health_host", &self.health_host)
            .field("health_port", &self.health_port)
            .field("futures_rest_url", &self.futures_rest_url)
            .field("spot_rest_url", &self.spot_rest_url)
            .field("futures_ws_url", &self.futures_ws_url)
            .field("spot_ws_url", &self.spot_ws_url)
            .field("metadata_refresh", &self.metadata_refresh)
            .field("max_symbols", &self.max_symbols)
            .field("depth5_max_symbols", &self.depth5_max_symbols)
            .field("futures_max_instruments", &self.futures_max_instruments)
            .field("spot_max_pairs", &self.spot_max_pairs)
            .field("spot_enabled", &self.spot_enabled)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("tcp_max_frame_bytes", &self.tcp_max_frame_bytes)
            .field("trade_capacity", &self.trade_capacity)
            .field("journal_path", &self.journal_path)
            .field(
                "persistence_queue_capacity",
                &self.persistence_queue_capacity,
            )
            .field("persistence_batch_size", &self.persistence_batch_size)
            .field("persistence_ready_percent", &self.persistence_ready_percent)
            .field("clickhouse_enabled", &self.clickhouse_enabled)
            .field("clickhouse_host", &self.clickhouse_host)
            .field("clickhouse_http_port", &self.clickhouse_http_port)
            .field("clickhouse_user", &self.clickhouse_user)
            .field("clickhouse_password", &"<redacted>")
            .field("clickhouse_database", &self.clickhouse_database)
            .field("live", &self.live)
            .field("futures_filter", &self.futures_filter)
            .field("spot_filter", &self.spot_filter)
            .finish()
    }
}

impl Default for FeedConfig {
    fn default() -> Self {
        Self {
            feed_host: "127.0.0.1".into(),
            feed_port: DEFAULT_FEED_PORT,
            health_host: "127.0.0.1".into(),
            health_port: DEFAULT_HEALTH_PORT,
            futures_rest_url: binance_feed_ws::FUTURES_EXCHANGE_INFO_URL.into(),
            spot_rest_url: binance_feed_ws::SPOT_EXCHANGE_INFO_URL.into(),
            futures_ws_url: binance_feed_ws::FUTURES_COMBINED_ENDPOINT.into(),
            spot_ws_url: binance_feed_ws::SPOT_COMBINED_ENDPOINT.into(),
            metadata_refresh: Duration::from_secs(60),
            max_symbols: DEFAULT_MAX_SYMBOLS,
            depth5_max_symbols: DEFAULT_DEPTH5_MAX_SYMBOLS,
            futures_max_instruments: None,
            spot_max_pairs: 0,
            spot_enabled: false,
            max_response_bytes: 8 * 1024 * 1024,
            tcp_max_frame_bytes: 4 * 1024 * 1024,
            trade_capacity: 256,
            journal_path: PathBuf::from("binance-feed.journal"),
            persistence_queue_capacity: 1024,
            persistence_batch_size: 128,
            persistence_ready_percent: 90,
            clickhouse_enabled: false,
            clickhouse_host: String::new(),
            clickhouse_http_port: 8123,
            clickhouse_user: String::new(),
            clickhouse_password: String::new(),
            clickhouse_database: "binance".into(),
            live: false,
            futures_filter: FuturesFilter::default(),
            spot_filter: SpotFilter::default(),
        }
    }
}

impl FeedConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let mut c = Self::default();
        if let Some(v) = get("BINANCE_FEED_HOST") {
            c.feed_host = nonempty("BINANCE_FEED_HOST", v)?;
        }
        if let Some(v) = get("BINANCE_FEED_PORT") {
            c.feed_port = port("BINANCE_FEED_PORT", v)?;
        }
        if let Some(v) = get("BINANCE_HEALTH_HOST") {
            c.health_host = nonempty("BINANCE_HEALTH_HOST", v)?;
        }
        if let Some(v) = get("BINANCE_HEALTH_PORT") {
            c.health_port = port("BINANCE_HEALTH_PORT", v)?;
        }
        if let Some(v) = get("BINANCE_FUTURES_REST_URL") {
            c.futures_rest_url = nonempty("BINANCE_FUTURES_REST_URL", v)?;
        }
        if let Some(v) = get("BINANCE_SPOT_REST_URL") {
            c.spot_rest_url = nonempty("BINANCE_SPOT_REST_URL", v)?;
        }
        if let Some(v) = get("BINANCE_FUTURES_WS_URL") {
            c.futures_ws_url = nonempty("BINANCE_FUTURES_WS_URL", v)?;
        }
        if let Some(v) = get("BINANCE_SPOT_WS_URL") {
            c.spot_ws_url = nonempty("BINANCE_SPOT_WS_URL", v)?;
        }
        if let Some(v) = get("BINANCE_METADATA_REFRESH_SECS") {
            c.metadata_refresh = Duration::from_secs(positive("BINANCE_METADATA_REFRESH_SECS", v)?);
        }
        if let Some(v) = get("BINANCE_MAX_SYMBOLS") {
            c.max_symbols = usize_value("BINANCE_MAX_SYMBOLS", v)?;
        }
        if let Some(v) = get("BINANCE_DEPTH5_MAX_SYMBOLS") {
            c.depth5_max_symbols = usize_value("BINANCE_DEPTH5_MAX_SYMBOLS", v)?;
        }
        if let Some(v) = get("BINANCE_FUTURES_MAX_INSTRUMENTS") {
            c.futures_max_instruments = optional_usize("BINANCE_FUTURES_MAX_INSTRUMENTS", v)?;
            c.futures_filter.max_symbols = c.futures_max_instruments;
        }
        if let Some(v) = get("BINANCE_SPOT_MAX_PAIRS") {
            c.spot_max_pairs = usize_value("BINANCE_SPOT_MAX_PAIRS", v)?;
        }
        c.spot_filter = c.spot_filter.clone().with_max_symbols(c.spot_max_pairs);
        if let Some(v) = get("BINANCE_SPOT_ENABLED") {
            c.spot_enabled = boolean("BINANCE_SPOT_ENABLED", v)?;
        }
        if let Some(v) = get("BINANCE_CLICKHOUSE_ENABLED") {
            c.clickhouse_enabled = boolean("BINANCE_CLICKHOUSE_ENABLED", v)?;
        }
        if c.clickhouse_enabled {
            c.clickhouse_host = get("CLICKHOUSE_HOST")
                .ok_or(ConfigError::MissingClickHouseValue {
                    key: "CLICKHOUSE_HOST",
                })
                .and_then(|v| nonempty("CLICKHOUSE_HOST", v))?;
            c.clickhouse_http_port = get("CLICKHOUSE_HTTP_PORT")
                .map(|v| port("CLICKHOUSE_HTTP_PORT", v))
                .transpose()?
                .unwrap_or(8123);
            c.clickhouse_user = get("CLICKHOUSE_USER")
                .ok_or(ConfigError::MissingClickHouseValue {
                    key: "CLICKHOUSE_USER",
                })
                .and_then(|v| nonempty("CLICKHOUSE_USER", v))?;
            c.clickhouse_password = get("CLICKHOUSE_PASSWORD")
                .ok_or(ConfigError::MissingClickHouseValue {
                    key: "CLICKHOUSE_PASSWORD",
                })
                .and_then(|v| nonempty("CLICKHOUSE_PASSWORD", v))?;
            if let Some(v) = get("CLICKHOUSE_DATABASE") {
                c.clickhouse_database = nonempty("CLICKHOUSE_DATABASE", v)?;
            }
        }
        if let Some(v) = get("BINANCE_MAX_RESPONSE_BYTES") {
            c.max_response_bytes = usize_value("BINANCE_MAX_RESPONSE_BYTES", v)?;
        }
        if let Some(v) = get("BINANCE_TCP_MAX_FRAME_BYTES") {
            c.tcp_max_frame_bytes = usize_value("BINANCE_TCP_MAX_FRAME_BYTES", v)?;
        }
        if let Some(v) = get("BINANCE_TRADE_CAPACITY") {
            c.trade_capacity = usize_value("BINANCE_TRADE_CAPACITY", v)?;
        }
        if let Some(v) = get("BINANCE_JOURNAL_PATH") {
            c.journal_path = PathBuf::from(nonempty("BINANCE_JOURNAL_PATH", v)?);
        }
        if let Some(v) = get("BINANCE_PERSISTENCE_QUEUE_CAPACITY") {
            c.persistence_queue_capacity = usize_value("BINANCE_PERSISTENCE_QUEUE_CAPACITY", v)?;
        }
        if let Some(v) = get("BINANCE_PERSISTENCE_BATCH_SIZE") {
            c.persistence_batch_size = usize_value("BINANCE_PERSISTENCE_BATCH_SIZE", v)?;
        }
        if let Some(v) = get("BINANCE_PERSISTENCE_READY_PERCENT") {
            c.persistence_ready_percent = percent("BINANCE_PERSISTENCE_READY_PERCENT", v)?;
        }
        if let Some(v) = get("BINANCE_FEED_LIVE") {
            c.live = boolean("BINANCE_FEED_LIVE", v)?;
        }
        Ok(c)
    }
    pub fn is_live(&self) -> bool {
        self.live
    }
}

fn get(key: &str) -> Option<String> {
    env::var(key).ok()
}
fn nonempty(key: &'static str, value: String) -> Result<String, ConfigError> {
    if value.trim().is_empty() {
        Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "non-empty",
        })
    } else {
        Ok(value)
    }
}
fn port(key: &'static str, value: String) -> Result<u16, ConfigError> {
    value
        .trim()
        .parse()
        .map_err(|_| ConfigError::InvalidPort { name: key, value })
}
fn usize_value(key: &'static str, value: String) -> Result<usize, ConfigError> {
    value
        .trim()
        .parse()
        .map_err(|_| ConfigError::InvalidNumber { key, value })
}
fn optional_usize(key: &'static str, value: String) -> Result<Option<usize>, ConfigError> {
    if value.trim().is_empty() {
        Ok(None)
    } else {
        usize_value(key, value).map(Some)
    }
}
fn positive(key: &'static str, value: String) -> Result<u64, ConfigError> {
    let n = value
        .trim()
        .parse()
        .map_err(|_| ConfigError::InvalidNumber {
            key,
            value: value.clone(),
        })?;
    if n == 0 {
        Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "positive integer",
        })
    } else {
        Ok(n)
    }
}
fn percent(key: &'static str, value: String) -> Result<u8, ConfigError> {
    let parsed = value
        .trim()
        .parse::<u8>()
        .map_err(|_| ConfigError::InvalidNumber {
            key,
            value: value.clone(),
        })?;
    if (1..=100).contains(&parsed) {
        Ok(parsed)
    } else {
        Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "integer from 1 through 100",
        })
    }
}

fn boolean(key: &'static str, value: String) -> Result<bool, ConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ if key == "BINANCE_FEED_LIVE" => Err(ConfigError::InvalidLive(value)),
        _ => Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "true or false",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::{percent, FeedConfig, DEFAULT_DEPTH5_MAX_SYMBOLS, DEFAULT_FEED_PORT, DEFAULT_HEALTH_PORT};

    #[test]
    fn defaults_match_launch_caps() {
        let config = FeedConfig::default();
        assert_eq!(DEFAULT_FEED_PORT, 6403);
        assert_eq!(DEFAULT_HEALTH_PORT, 6404);
        assert_eq!(config.feed_port, 6403);
        assert_eq!(config.health_port, 6404);
        assert_eq!(config.max_symbols, 200);
        assert_eq!(config.depth5_max_symbols, DEFAULT_DEPTH5_MAX_SYMBOLS);
        assert!(!config.live, "BINANCE_FEED_LIVE must default to false");
        assert!(!config.spot_enabled);
        assert!(!config.clickhouse_enabled);
        assert_eq!(config.clickhouse_database, "binance");
        assert_eq!(config.persistence_ready_percent, 90);
    }

    #[test]
    fn persistence_readiness_percent_accepts_only_one_through_one_hundred() {
        assert_eq!(
            percent("BINANCE_PERSISTENCE_READY_PERCENT", "1".to_owned()).unwrap(),
            1
        );
        assert_eq!(
            percent("BINANCE_PERSISTENCE_READY_PERCENT", "100".to_owned()).unwrap(),
            100
        );
        assert!(percent("BINANCE_PERSISTENCE_READY_PERCENT", "0".to_owned()).is_err());
        assert!(percent("BINANCE_PERSISTENCE_READY_PERCENT", "101".to_owned()).is_err());
        assert!(percent("BINANCE_PERSISTENCE_READY_PERCENT", "nine".to_owned()).is_err());
    }
}
