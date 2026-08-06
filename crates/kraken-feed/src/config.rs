use kraken_types::{FuturesFilter, SpotFilter};
use std::fmt;
use std::path::PathBuf;
use std::{env, time::Duration};
use thiserror::Error;

pub const DEFAULT_FEED_PORT: u16 = 6203;
pub const DEFAULT_HEALTH_PORT: u16 = 6204;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigError {
    #[error("{name} must be a valid port number: {value}")]
    InvalidPort { name: &'static str, value: String },
    #[error("KRAKEN_FEED_LIVE must be true or false, got {0}")]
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
            futures_rest_url: "https://futures.kraken.com/derivatives/api/v3/instruments".into(),
            spot_rest_url: "https://api.kraken.com/0/public/AssetPairs".into(),
            futures_ws_url: "wss://futures.kraken.com/ws/v1".into(),
            spot_ws_url: "wss://ws.kraken.com/v2".into(),
            metadata_refresh: Duration::from_secs(60),
            futures_max_instruments: None,
            spot_max_pairs: 0,
            spot_enabled: false,
            max_response_bytes: 8 * 1024 * 1024,
            tcp_max_frame_bytes: 4 * 1024 * 1024,
            trade_capacity: 256,
            journal_path: PathBuf::from("kraken-feed.journal"),
            persistence_queue_capacity: 1024,
            persistence_batch_size: 128,
            persistence_ready_percent: 90,
            clickhouse_enabled: false,
            clickhouse_host: String::new(),
            clickhouse_http_port: 8123,
            clickhouse_user: String::new(),
            clickhouse_password: String::new(),
            clickhouse_database: "kraken_eu".into(),
            live: false,
            futures_filter: FuturesFilter::default(),
            spot_filter: SpotFilter::default(),
        }
    }
}

impl FeedConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let mut c = Self::default();
        if let Some(v) = get("KRAKEN_FEED_HOST") {
            c.feed_host = nonempty("KRAKEN_FEED_HOST", v)?;
        }
        if let Some(v) = get("KRAKEN_FEED_PORT") {
            c.feed_port = port("KRAKEN_FEED_PORT", v)?;
        }
        if let Some(v) = get("KRAKEN_HEALTH_HOST") {
            c.health_host = nonempty("KRAKEN_HEALTH_HOST", v)?;
        }
        if let Some(v) = get("KRAKEN_HEALTH_PORT") {
            c.health_port = port("KRAKEN_HEALTH_PORT", v)?;
        }
        if let Some(v) = get("KRAKEN_FUTURES_REST_URL") {
            c.futures_rest_url = nonempty("KRAKEN_FUTURES_REST_URL", v)?;
        }
        if let Some(v) = get("KRAKEN_SPOT_REST_URL") {
            c.spot_rest_url = nonempty("KRAKEN_SPOT_REST_URL", v)?;
        }
        if let Some(v) = get("KRAKEN_FUTURES_WS_URL") {
            c.futures_ws_url = nonempty("KRAKEN_FUTURES_WS_URL", v)?;
        }
        if let Some(v) = get("KRAKEN_SPOT_WS_URL") {
            c.spot_ws_url = nonempty("KRAKEN_SPOT_WS_URL", v)?;
        }
        if let Some(v) = get("KRAKEN_METADATA_REFRESH_SECS") {
            c.metadata_refresh = Duration::from_secs(positive("KRAKEN_METADATA_REFRESH_SECS", v)?);
        }
        if let Some(v) = get("KRAKEN_FUTURES_MAX_INSTRUMENTS") {
            c.futures_max_instruments = optional_usize("KRAKEN_FUTURES_MAX_INSTRUMENTS", v)?;
            c.futures_filter.max_instruments = c.futures_max_instruments;
        }
        if let Some(v) = get("KRAKEN_SPOT_MAX_PAIRS") {
            c.spot_max_pairs = usize_value("KRAKEN_SPOT_MAX_PAIRS", v)?;
        }
        c.spot_filter = c.spot_filter.clone().with_max_pairs(c.spot_max_pairs);
        if let Some(v) = get("KRAKEN_SPOT_ENABLED") {
            c.spot_enabled = boolean("KRAKEN_SPOT_ENABLED", v)?;
        }
        if let Some(v) = get("KRAKEN_CLICKHOUSE_ENABLED") {
            c.clickhouse_enabled = boolean("KRAKEN_CLICKHOUSE_ENABLED", v)?;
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
        if let Some(v) = get("KRAKEN_MAX_RESPONSE_BYTES") {
            c.max_response_bytes = usize_value("KRAKEN_MAX_RESPONSE_BYTES", v)?;
        }
        if let Some(v) = get("KRAKEN_TCP_MAX_FRAME_BYTES") {
            c.tcp_max_frame_bytes = usize_value("KRAKEN_TCP_MAX_FRAME_BYTES", v)?;
        }
        if let Some(v) = get("KRAKEN_TRADE_CAPACITY") {
            c.trade_capacity = usize_value("KRAKEN_TRADE_CAPACITY", v)?;
        }
        if let Some(v) = get("KRAKEN_JOURNAL_PATH") {
            c.journal_path = PathBuf::from(nonempty("KRAKEN_JOURNAL_PATH", v)?);
        }
        if let Some(v) = get("KRAKEN_PERSISTENCE_QUEUE_CAPACITY") {
            c.persistence_queue_capacity = usize_value("KRAKEN_PERSISTENCE_QUEUE_CAPACITY", v)?;
        }
        if let Some(v) = get("KRAKEN_PERSISTENCE_BATCH_SIZE") {
            c.persistence_batch_size = usize_value("KRAKEN_PERSISTENCE_BATCH_SIZE", v)?;
        }
        if let Some(v) = get("KRAKEN_PERSISTENCE_READY_PERCENT") {
            c.persistence_ready_percent = percent("KRAKEN_PERSISTENCE_READY_PERCENT", v)?;
        }
        if let Some(v) = get("KRAKEN_FEED_LIVE") {
            c.live = boolean("KRAKEN_FEED_LIVE", v)?;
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
        _ if key == "KRAKEN_FEED_LIVE" => Err(ConfigError::InvalidLive(value)),
        _ => Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "true or false",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::{percent, FeedConfig};

    #[test]
    fn persistence_readiness_percent_defaults_to_ninety() {
        assert_eq!(FeedConfig::default().persistence_ready_percent, 90);
    }

    #[test]
    fn persistence_readiness_percent_accepts_only_one_through_one_hundred() {
        assert_eq!(
            percent("KRAKEN_PERSISTENCE_READY_PERCENT", "1".to_owned()).unwrap(),
            1
        );
        assert_eq!(
            percent("KRAKEN_PERSISTENCE_READY_PERCENT", "100".to_owned()).unwrap(),
            100
        );
        assert!(percent("KRAKEN_PERSISTENCE_READY_PERCENT", "0".to_owned()).is_err());
        assert!(percent("KRAKEN_PERSISTENCE_READY_PERCENT", "101".to_owned()).is_err());
        assert!(percent("KRAKEN_PERSISTENCE_READY_PERCENT", "nine".to_owned()).is_err());
    }
}
