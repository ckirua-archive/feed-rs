//! Runtime configuration for the public feed executable.
//!
//! Configuration is intentionally a plain value object.  It does not create
//! sockets, timers, journal writers, or tasks; an executable can use it to
//! construct those dependencies at its composition boundary.

use std::env;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use thiserror::Error;

/// Deribit network selected by the feed.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Network {
    #[default]
    Mainnet,
    Testnet,
}

impl Network {
    pub const fn feed_ws_url(self) -> &'static str {
        match self {
            Self::Mainnet => "wss://www.deribit.com/ws/api/v2",
            Self::Testnet => "wss://test.deribit.com/ws/api/v2",
        }
    }

    pub const fn info_url(self) -> &'static str {
        match self {
            Self::Mainnet => "https://www.deribit.com/api/v2",
            Self::Testnet => "https://test.deribit.com/api/v2",
        }
    }
}

impl fmt::Display for Network {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
        })
    }
}

impl FromStr for Network {
    type Err = ConfigError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "mainnet" | "main" => Ok(Self::Mainnet),
            "testnet" | "test" => Ok(Self::Testnet),
            _ => Err(ConfigError::InvalidValue {
                key: "DERIBIT_NETWORK",
                value: value.to_owned(),
                expected: "mainnet or testnet",
            }),
        }
    }
}

/// Bounded reconnect delay. Both values are non-zero and `max` is at least
/// `initial`; this prevents a malformed deployment from creating a busy loop.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReconnectBackoff {
    pub initial: Duration,
    pub max: Duration,
}

impl Default for ReconnectBackoff {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(250),
            max: Duration::from_secs(30),
        }
    }
}

/// Errors returned when an environment value is present but invalid.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid {key} value {value:?}; expected {expected}")]
    InvalidValue {
        key: &'static str,
        value: String,
        expected: &'static str,
    },
    #[error("invalid {key} value {value:?}: expected a boolean (true/false, yes/no, or 1/0)")]
    InvalidBoolean { key: &'static str, value: String },
    #[error("invalid {key} value {value:?}: {source}")]
    InvalidNumber {
        key: &'static str,
        value: String,
        #[source]
        source: std::num::ParseIntError,
    },
    #[error("invalid {key} value {value:?}: duration must be a positive integer with optional ms/s/m/h suffix")]
    InvalidDuration { key: &'static str, value: String },
}

/// All process-level settings needed to construct the public feed runtime.
///
/// The defaults cover BTC non-option futures and spots discovered from Deribit metadata discovered from metadata. There is deliberately no symbol
/// count or allowlist setting here.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FeedConfig {
    pub network: Network,
    pub feed_ws_url: String,
    pub info_url: String,
    pub listen_host: String,
    pub listen_port: u16,
    pub metadata_refresh: Duration,
    pub journal_dir: Option<PathBuf>,
    pub journal_queue_capacity: usize,
    pub journal_ready_percent: u8,
    pub journal_flush_interval: Duration,
    pub journal_flush_bytes: usize,
    pub trade_ring_capacity: usize,
    pub fanout_queue_capacity: usize,
    pub heartbeat_timeout: Duration,
    pub max_event_age: Duration,
    pub reconnect_backoff: ReconnectBackoff,
    pub ws_request_min_interval: Duration,
    pub ws_request_burst: usize,
    pub live: bool,
}

/// Backwards-compatible descriptive alias for callers that prefer the
/// executable-oriented name.
pub type RuntimeConfig = FeedConfig;
pub type FeedRuntimeConfig = FeedConfig;
impl Default for FeedConfig {
    fn default() -> Self {
        let network = Network::default();
        Self {
            network,
            feed_ws_url: network.feed_ws_url().to_owned(),
            info_url: network.info_url().to_owned(),
            listen_host: "127.0.0.1".to_owned(),
            listen_port: 6003,
            metadata_refresh: Duration::from_secs(60),
            journal_dir: None,
            journal_queue_capacity: 16_384,
            journal_ready_percent: 90,
            journal_flush_interval: Duration::from_millis(250),
            journal_flush_bytes: 1024 * 1024,
            trade_ring_capacity: 256,
            fanout_queue_capacity: 4096,
            heartbeat_timeout: Duration::from_secs(15),
            max_event_age: Duration::from_secs(30),
            reconnect_backoff: ReconnectBackoff::default(),
            ws_request_min_interval: Duration::from_millis(50),
            ws_request_burst: 1,
            live: false,
        }
    }
}

impl FeedConfig {
    /// Load settings from the process environment, applying documented
    /// defaults for unset values. Empty optional journal paths are treated as
    /// unset; every other present invalid value returns [`ConfigError`].
    pub fn from_env() -> Result<Self, ConfigError> {
        let mut config = Self::default();
        if let Some(value) = get("DERIBIT_NETWORK", &["DERIBIT_NETWORK"]) {
            config.network = value.parse()?;
        }
        if let Some(value) = get("DERIBIT_FEED_WS_URL", &["DERIBIT_FEED_WS_URL"]) {
            config.feed_ws_url = nonempty("DERIBIT_FEED_WS_URL", value)?;
        } else {
            config.feed_ws_url = config.network.feed_ws_url().to_owned();
        }
        if let Some(value) = get(
            "DERIBIT_INFO_URL",
            &["DERIBIT_FEED_INFO_URL", "DERIBIT_INFO_URL"],
        ) {
            config.info_url = nonempty("DERIBIT_INFO_URL", value)?;
        } else {
            config.info_url = config.network.info_url().to_owned();
        }
        if let Some(value) = get(
            "DERIBIT_FEED_HOST",
            &["DERIBIT_LISTEN_HOST", "DERIBIT_FEED_HOST"],
        ) {
            config.listen_host = nonempty("DERIBIT_FEED_HOST", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_FEED_PORT",
            &["DERIBIT_FEED_PORT_ALIAS", "DERIBIT_LISTEN_PORT"],
        ) {
            config.listen_port = number("DERIBIT_FEED_PORT", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_META_REFRESH_SECS",
            &["DERIBIT_METADATA_REFRESH_SECS", "DERIBIT_META_REFRESH_SECS"],
        ) {
            config.metadata_refresh = seconds("DERIBIT_META_REFRESH_SECS", value)?;
        }
        if let Some(value) = get("DERIBIT_JOURNAL_DIR", &["DERIBIT_JOURNAL_DIR"]) {
            config.journal_dir = (!value.trim().is_empty()).then(|| PathBuf::from(value));
        }
        if let Some(value) = get(
            "DERIBIT_JOURNAL_QUEUE_CAPACITY",
            &["DERIBIT_JOURNAL_QUEUE_CAPACITY"],
        ) {
            config.journal_queue_capacity =
                positive_number("DERIBIT_JOURNAL_QUEUE_CAPACITY", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_JOURNAL_READY_PERCENT",
            &["DERIBIT_JOURNAL_READY_PERCENT"],
        ) {
            config.journal_ready_percent = percentage("DERIBIT_JOURNAL_READY_PERCENT", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_JOURNAL_FLUSH_INTERVAL_MS",
            &[
                "DERIBIT_JOURNAL_FLUSH_INTERVAL",
                "DERIBIT_JOURNAL_FLUSH_INTERVAL_MS",
            ],
        ) {
            config.journal_flush_interval = duration(
                "DERIBIT_JOURNAL_FLUSH_INTERVAL_MS",
                value,
                DurationUnit::Milliseconds,
            )?;
        }
        if let Some(value) = get(
            "DERIBIT_JOURNAL_FLUSH_BYTES",
            &["DERIBIT_JOURNAL_FLUSH_BYTES"],
        ) {
            config.journal_flush_bytes = positive_number("DERIBIT_JOURNAL_FLUSH_BYTES", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_TRADE_RING_CAPACITY",
            &["DERIBIT_TRADE_RING_CAPACITY"],
        ) {
            config.trade_ring_capacity = positive_number("DERIBIT_TRADE_RING_CAPACITY", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_FANOUT_QUEUE_CAPACITY",
            &["DERIBIT_FANOUT_QUEUE_CAPACITY"],
        ) {
            config.fanout_queue_capacity = positive_number("DERIBIT_FANOUT_QUEUE_CAPACITY", value)?;
        } else if get(
            "DERIBIT_TRADE_RING_CAPACITY",
            &["DERIBIT_TRADE_RING_CAPACITY"],
        )
        .is_some()
        {
            config.fanout_queue_capacity = config.trade_ring_capacity;
            eprintln!(
                "deribit-feed: DERIBIT_FANOUT_QUEUE_CAPACITY unset; using DERIBIT_TRADE_RING_CAPACITY={} for fanout queue (deprecated; set DERIBIT_FANOUT_QUEUE_CAPACITY explicitly)",
                config.trade_ring_capacity
            );
        }
        if let Some(value) = get(
            "DERIBIT_HEARTBEAT_TIMEOUT_SECS",
            &[
                "DERIBIT_HEARTBEAT_THRESHOLD_SECS",
                "DERIBIT_HEARTBEAT_TIMEOUT_SECS",
            ],
        ) {
            config.heartbeat_timeout = seconds("DERIBIT_HEARTBEAT_TIMEOUT_SECS", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_MAX_EVENT_AGE_SECS",
            &[
                "DERIBIT_EVENT_AGE_THRESHOLD_SECS",
                "DERIBIT_MAX_EVENT_AGE_SECS",
            ],
        ) {
            config.max_event_age = seconds("DERIBIT_MAX_EVENT_AGE_SECS", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_WS_REQUEST_INTERVAL_MS",
            &["DERIBIT_WS_REQUEST_INTERVAL_MS"],
        ) {
            config.ws_request_min_interval = duration(
                "DERIBIT_WS_REQUEST_INTERVAL_MS",
                value,
                DurationUnit::Milliseconds,
            )?;
        }
        if let Some(value) = get("DERIBIT_WS_REQUEST_BURST", &["DERIBIT_WS_REQUEST_BURST"]) {
            config.ws_request_burst = positive_number("DERIBIT_WS_REQUEST_BURST", value)?;
        }
        if let Some(value) = get(
            "DERIBIT_RECONNECT_BACKOFF_MS",
            &["DERIBIT_RECONNECT_BACKOFF_MS"],
        ) {
            config.reconnect_backoff.initial = duration(
                "DERIBIT_RECONNECT_BACKOFF_MS",
                value,
                DurationUnit::Milliseconds,
            )?;
        }
        if let Some(value) = get(
            "DERIBIT_RECONNECT_BACKOFF_MAX_MS",
            &["DERIBIT_RECONNECT_BACKOFF_MAX_MS"],
        ) {
            config.reconnect_backoff.max = duration(
                "DERIBIT_RECONNECT_BACKOFF_MAX_MS",
                value,
                DurationUnit::Milliseconds,
            )?;
        }
        if config.reconnect_backoff.max < config.reconnect_backoff.initial {
            return Err(ConfigError::InvalidValue {
                key: "DERIBIT_RECONNECT_BACKOFF_MAX_MS",
                value: config.reconnect_backoff.max.as_millis().to_string(),
                expected: "at least the initial backoff",
            });
        }
        if let Some(value) = get("DERIBIT_FEED_LIVE", &["DERIBIT_LIVE", "DERIBIT_FEED_LIVE"]) {
            config.live = boolean("DERIBIT_FEED_LIVE", value)?;
        }
        config.validate_security()?;
        Ok(config)
    }

    pub fn metadata_refresh_secs(&self) -> u64 {
        self.metadata_refresh.as_secs()
    }
    pub fn heartbeat_timeout_secs(&self) -> u64 {
        self.heartbeat_timeout.as_secs()
    }
    pub fn max_event_age_secs(&self) -> u64 {
        self.max_event_age.as_secs()
    }
    pub fn is_live(&self) -> bool {
        self.live
    }
}

fn get(canonical: &'static str, aliases: &[&str]) -> Option<String> {
    env::var(canonical)
        .ok()
        .or_else(|| aliases.iter().find_map(|key| env::var(key).ok()))
}

fn nonempty(key: &'static str, value: String) -> Result<String, ConfigError> {
    if value.trim().is_empty() {
        Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "a non-empty value",
        })
    } else {
        Ok(value)
    }
}

fn number<T: FromStr<Err = std::num::ParseIntError>>(
    key: &'static str,
    value: String,
) -> Result<T, ConfigError> {
    value
        .trim()
        .parse()
        .map_err(|source| ConfigError::InvalidNumber { key, value, source })
}

fn positive_number<T>(key: &'static str, value: String) -> Result<T, ConfigError>
where
    T: FromStr<Err = std::num::ParseIntError> + PartialEq + From<u8>,
{
    let parsed: T = number(key, value.clone())?;
    if parsed == T::from(0) {
        return Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "a positive integer",
        });
    }
    Ok(parsed)
}

fn percentage(key: &'static str, value: String) -> Result<u8, ConfigError> {
    let parsed = number(key, value.clone())?;
    if !(1..=100).contains(&parsed) {
        return Err(ConfigError::InvalidValue {
            key,
            value,
            expected: "an integer from 1 through 100",
        });
    }
    Ok(parsed)
}

fn boolean(key: &'static str, value: String) -> Result<bool, ConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(ConfigError::InvalidBoolean { key, value }),
    }
}

enum DurationUnit {
    Milliseconds,
    Seconds,
}

fn seconds(key: &'static str, value: String) -> Result<Duration, ConfigError> {
    duration(key, value, DurationUnit::Seconds)
}

fn duration(
    key: &'static str,
    value: String,
    default_unit: DurationUnit,
) -> Result<Duration, ConfigError> {
    let raw = value.trim().to_ascii_lowercase();
    if raw.is_empty() {
        return Err(ConfigError::InvalidDuration { key, value });
    }
    let (digits, multiplier) = if let Some(v) = raw.strip_suffix("ms") {
        (v, 1u64)
    } else if let Some(v) = raw.strip_suffix('s') {
        (v, 1_000)
    } else if let Some(v) = raw.strip_suffix('m') {
        (v, 60_000)
    } else if let Some(v) = raw.strip_suffix('h') {
        (v, 3_600_000)
    } else {
        (
            raw.as_str(),
            match default_unit {
                DurationUnit::Milliseconds => 1,
                DurationUnit::Seconds => 1_000,
            },
        )
    };
    let amount: u64 = digits.parse().map_err(|_| ConfigError::InvalidDuration {
        key,
        value: value.clone(),
    })?;
    if amount == 0 {
        return Err(ConfigError::InvalidDuration { key, value });
    }
    let millis = amount
        .checked_mul(multiplier)
        .ok_or_else(|| ConfigError::InvalidDuration {
            key,
            value: value.clone(),
        })?;
    Ok(Duration::from_millis(millis))
}
