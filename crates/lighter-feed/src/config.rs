use std::fmt;
use std::path::PathBuf;
use std::{env, time::Duration};
use thiserror::Error;

pub const DEFAULT_FEED_PORT: u16 = 6603;
pub const DEFAULT_HEALTH_PORT: u16 = 6604;
pub const DEFAULT_MAX_SYMBOLS: usize = 200;
pub const DEFAULT_REST_URL: &str = "https://mainnet.zklighter.elliot.ai/api/v1/orderBooks";
pub const DEFAULT_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";
pub const DEFAULT_JOURNAL_PATH: &str = "/var/lib/lighter-feed/journal/events.journal";
pub const DEFAULT_CLICKHOUSE_DATABASE: &str = "lighter";

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigError {
    #[error("{name} must be a valid port number: {value}")]
    InvalidPort { name: &'static str, value: String },
    #[error("LIGHTER_FEED_LIVE must be true or false, got {0}")]
    InvalidLive(String),
    #[error("invalid {key} value {value:?}; expected {expected}")]
    InvalidValue { key: &'static str, value: String, expected: &'static str },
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
    pub rest_url: String,
    pub ws_url: String,
    pub metadata_refresh: Duration,
    /// Hard launch cap on subscribed markets (`LIGHTER_MAX_SYMBOLS`).
    pub max_symbols: usize,
    pub max_response_bytes: usize,
    pub tcp_max_frame_bytes: usize,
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
}

impl fmt::Debug for FeedConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeedConfig")
            .field("feed_host", &self.feed_host)
            .field("feed_port", &self.feed_port)
            .field("health_host", &self.health_host)
            .field("health_port", &self.health_port)
            .field("rest_url", &self.rest_url)
            .field("ws_url", &self.ws_url)
            .field("metadata_refresh", &self.metadata_refresh)
            .field("max_symbols", &self.max_symbols)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("tcp_max_frame_bytes", &self.tcp_max_frame_bytes)
            .field("journal_path", &self.journal_path)
            .field("persistence_queue_capacity", &self.persistence_queue_capacity)
            .field("persistence_batch_size", &self.persistence_batch_size)
            .field("persistence_ready_percent", &self.persistence_ready_percent)
            .field("clickhouse_enabled", &self.clickhouse_enabled)
            .field("clickhouse_host", &self.clickhouse_host)
            .field("clickhouse_http_port", &self.clickhouse_http_port)
            .field("clickhouse_user", &self.clickhouse_user)
            .field("clickhouse_password", &"<redacted>")
            .field("clickhouse_database", &self.clickhouse_database)
            .field("live", &self.live)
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
            rest_url: DEFAULT_REST_URL.into(),
            ws_url: DEFAULT_WS_URL.into(),
            metadata_refresh: Duration::from_secs(60),
            max_symbols: DEFAULT_MAX_SYMBOLS,
            max_response_bytes: 8 * 1024 * 1024,
            tcp_max_frame_bytes: 4 * 1024 * 1024,
            journal_path: PathBuf::from(DEFAULT_JOURNAL_PATH),
            persistence_queue_capacity: 1024,
            persistence_batch_size: 128,
            persistence_ready_percent: 90,
            clickhouse_enabled: false,
            clickhouse_host: String::new(),
            clickhouse_http_port: 8123,
            clickhouse_user: String::new(),
            clickhouse_password: String::new(),
            clickhouse_database: DEFAULT_CLICKHOUSE_DATABASE.into(),
            live: false,
        }
    }
}

impl FeedConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let mut c = Self::default();
        if let Some(v) = get("LIGHTER_FEED_HOST") { c.feed_host = nonempty("LIGHTER_FEED_HOST", v)?; }
        if let Some(v) = get("LIGHTER_FEED_PORT") { c.feed_port = port("LIGHTER_FEED_PORT", v)?; }
        if let Some(v) = get("LIGHTER_HEALTH_HOST") { c.health_host = nonempty("LIGHTER_HEALTH_HOST", v)?; }
        if let Some(v) = get("LIGHTER_HEALTH_PORT") { c.health_port = port("LIGHTER_HEALTH_PORT", v)?; }
        if let Some(v) = get("LIGHTER_REST_URL") { c.rest_url = nonempty("LIGHTER_REST_URL", v)?; }
        if let Some(v) = get("LIGHTER_WS_URL") { c.ws_url = nonempty("LIGHTER_WS_URL", v)?; }
        if let Some(v) = get("LIGHTER_METADATA_REFRESH_SECS") {
            c.metadata_refresh = Duration::from_secs(positive("LIGHTER_METADATA_REFRESH_SECS", v)?);
        }
        if let Some(v) = get("LIGHTER_MAX_SYMBOLS") { c.max_symbols = usize_value("LIGHTER_MAX_SYMBOLS", v)?; }
        if let Some(v) = get("LIGHTER_MAX_RESPONSE_BYTES") { c.max_response_bytes = usize_value("LIGHTER_MAX_RESPONSE_BYTES", v)?; }
        if let Some(v) = get("LIGHTER_TCP_MAX_FRAME_BYTES") { c.tcp_max_frame_bytes = usize_value("LIGHTER_TCP_MAX_FRAME_BYTES", v)?; }
        if let Some(v) = get("LIGHTER_JOURNAL_PATH") { c.journal_path = PathBuf::from(nonempty("LIGHTER_JOURNAL_PATH", v)?); }
        if let Some(v) = get("LIGHTER_PERSISTENCE_QUEUE_CAPACITY") {
            c.persistence_queue_capacity = usize_value("LIGHTER_PERSISTENCE_QUEUE_CAPACITY", v)?;
        }
        if let Some(v) = get("LIGHTER_PERSISTENCE_BATCH_SIZE") {
            c.persistence_batch_size = usize_value("LIGHTER_PERSISTENCE_BATCH_SIZE", v)?;
        }
        if let Some(v) = get("LIGHTER_PERSISTENCE_READY_PERCENT") {
            c.persistence_ready_percent = percent("LIGHTER_PERSISTENCE_READY_PERCENT", v)?;
        }
        if let Some(v) = get("LIGHTER_CLICKHOUSE_ENABLED") { c.clickhouse_enabled = boolean("LIGHTER_CLICKHOUSE_ENABLED", v)?; }
        if c.clickhouse_enabled {
            c.clickhouse_host = get("CLICKHOUSE_HOST")
                .ok_or(ConfigError::MissingClickHouseValue { key: "CLICKHOUSE_HOST" })
                .and_then(|v| nonempty("CLICKHOUSE_HOST", v))?;
            c.clickhouse_http_port = get("CLICKHOUSE_HTTP_PORT")
                .map(|v| port("CLICKHOUSE_HTTP_PORT", v))
                .transpose()?
                .unwrap_or(8123);
            c.clickhouse_user = get("CLICKHOUSE_USER")
                .ok_or(ConfigError::MissingClickHouseValue { key: "CLICKHOUSE_USER" })
                .and_then(|v| nonempty("CLICKHOUSE_USER", v))?;
            c.clickhouse_password = get("CLICKHOUSE_PASSWORD")
                .ok_or(ConfigError::MissingClickHouseValue { key: "CLICKHOUSE_PASSWORD" })
                .and_then(|v| nonempty("CLICKHOUSE_PASSWORD", v))?;
            if let Some(v) = get("CLICKHOUSE_DATABASE") { c.clickhouse_database = nonempty("CLICKHOUSE_DATABASE", v)?; }
        }
        if let Some(v) = get("LIGHTER_FEED_LIVE") { c.live = boolean("LIGHTER_FEED_LIVE", v)?; }
        Ok(c)
    }
    pub fn is_live(&self) -> bool { self.live }
}

fn get(key: &str) -> Option<String> { env::var(key).ok() }

fn nonempty(key: &'static str, value: String) -> Result<String, ConfigError> {
    if value.trim().is_empty() {
        Err(ConfigError::InvalidValue { key, value, expected: "non-empty" })
    } else {
        Ok(value)
    }
}

fn port(key: &'static str, value: String) -> Result<u16, ConfigError> {
    value.trim().parse().map_err(|_| ConfigError::InvalidPort { name: key, value })
}

fn usize_value(key: &'static str, value: String) -> Result<usize, ConfigError> {
    value.trim().parse().map_err(|_| ConfigError::InvalidNumber { key, value })
}

fn positive(key: &'static str, value: String) -> Result<u64, ConfigError> {
    let n = value.trim().parse().map_err(|_| ConfigError::InvalidNumber { key, value: value.clone() })?;
    if n == 0 {
        Err(ConfigError::InvalidValue { key, value, expected: "positive integer" })
    } else {
        Ok(n)
    }
}

fn percent(key: &'static str, value: String) -> Result<u8, ConfigError> {
    let parsed = value.trim().parse::<u8>().map_err(|_| ConfigError::InvalidNumber { key, value: value.clone() })?;
    if (1..=100).contains(&parsed) {
        Ok(parsed)
    } else {
        Err(ConfigError::InvalidValue { key, value, expected: "integer from 1 through 100" })
    }
}

fn boolean(key: &'static str, value: String) -> Result<bool, ConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ if key == "LIGHTER_FEED_LIVE" => Err(ConfigError::InvalidLive(value)),
        _ => Err(ConfigError::InvalidValue { key, value, expected: "true or false" }),
    }
}

#[cfg(test)]
mod tests {
    use super::{boolean, percent, FeedConfig};

    #[test]
    fn defaults_are_safe_and_venue_scoped() {
        let config = FeedConfig::default();
        assert!(!config.live);
        assert!(!config.clickhouse_enabled);
        assert_eq!(config.feed_host, "127.0.0.1");
        assert_eq!(config.feed_port, 6603);
        assert_eq!(config.health_port, 6604);
        assert_eq!(config.max_symbols, 200);
        assert_eq!(config.clickhouse_database, "lighter");
        assert_eq!(config.journal_path.to_str().unwrap(), "/var/lib/lighter-feed/journal/events.journal");
        assert!(config.rest_url.contains("mainnet.zklighter.elliot.ai/api/v1/orderBooks"));
        assert!(config.ws_url.contains("mainnet.zklighter.elliot.ai/stream"));
    }

    #[test]
    fn live_flag_rejects_garbage() {
        assert!(boolean("LIGHTER_FEED_LIVE", "true".into()).unwrap());
        assert!(!boolean("LIGHTER_FEED_LIVE", "false".into()).unwrap());
        assert!(boolean("LIGHTER_FEED_LIVE", "maybe".into()).is_err());
    }

    #[test]
    fn persistence_ready_percent_bounds() {
        assert_eq!(percent("LIGHTER_PERSISTENCE_READY_PERCENT", "1".into()).unwrap(), 1);
        assert_eq!(percent("LIGHTER_PERSISTENCE_READY_PERCENT", "100".into()).unwrap(), 100);
        assert!(percent("LIGHTER_PERSISTENCE_READY_PERCENT", "0".into()).is_err());
        assert!(percent("LIGHTER_PERSISTENCE_READY_PERCENT", "101".into()).is_err());
    }
}
