use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum WsConfigError {
    #[error("websocket endpoint must not be empty")]
    EmptyEndpoint,
    #[error("websocket endpoint must use ws:// or wss://")]
    InvalidScheme,
    #[error("websocket endpoint must include a host")]
    MissingHost,
    #[error("websocket subscription requires at least one topic")]
    EmptyTopics,
    #[error("websocket subscription contains an empty topic")]
    EmptyTopic,
    #[error("websocket reconnect backoff must be non-zero")]
    ZeroBackoff,
    #[error("websocket maximum reconnect attempts must be greater than zero")]
    ZeroReconnectAttempts,
    #[error("websocket ping interval must be non-zero")]
    ZeroPingInterval,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsEndpoint(String);

impl WsEndpoint {
    pub fn new(endpoint: impl Into<String>) -> Result<Self, WsConfigError> {
        let endpoint = endpoint.into();
        let trimmed = endpoint.trim();
        if trimmed.is_empty() {
            return Err(WsConfigError::EmptyEndpoint);
        }
        let scheme_end = trimmed.find("://").ok_or(WsConfigError::InvalidScheme)?;
        let scheme = &trimmed[..scheme_end];
        if !matches!(scheme, "ws" | "wss") {
            return Err(WsConfigError::InvalidScheme);
        }
        let authority = &trimmed[scheme_end + 3..];
        if authority.is_empty()
            || authority.starts_with('/')
            || authority.starts_with('?')
            || authority.starts_with('#')
        {
            return Err(WsConfigError::MissingHost);
        }
        let host_end = authority.find(['/', '?', '#']).unwrap_or(authority.len());
        if authority[..host_end].trim().is_empty() {
            return Err(WsConfigError::MissingHost);
        }
        Ok(Self(trimmed.to_owned()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn is_tls(&self) -> bool {
        self.0.starts_with("wss://")
    }
}

impl TryFrom<&str> for WsEndpoint {
    type Error = WsConfigError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectConfig {
    pub max_attempts: usize,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}
impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            max_attempts: 8,
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(10),
        }
    }
}
impl ReconnectConfig {
    pub fn validate(&self) -> Result<(), WsConfigError> {
        if self.max_attempts == 0 {
            return Err(WsConfigError::ZeroReconnectAttempts);
        }
        if self.initial_backoff.is_zero() || self.max_backoff.is_zero() {
            return Err(WsConfigError::ZeroBackoff);
        }
        Ok(())
    }
    pub fn delay(&self, attempt: usize) -> Duration {
        let factor = 1u32.checked_shl(attempt.min(31) as u32).unwrap_or(u32::MAX);
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

/// One public Bybit v5 stream (`spot` or `linear`); both use the same wire
/// protocol, so the config only differs by endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicWsConfig {
    pub endpoint: WsEndpoint,
    pub reconnect: ReconnectConfig,
    /// Application-level `{"op":"ping"}` interval; Bybit recommends 20 seconds.
    pub ping_interval: Duration,
}

impl PublicWsConfig {
    pub fn new(endpoint: impl Into<String>) -> Result<Self, WsConfigError> {
        Ok(Self {
            endpoint: WsEndpoint::new(endpoint)?,
            reconnect: ReconnectConfig::default(),
            ping_interval: Duration::from_secs(20),
        })
    }
    pub fn spot() -> Self {
        Self::new(crate::SPOT_WS_ENDPOINT).expect("constant endpoint")
    }
    pub fn linear() -> Self {
        Self::new(crate::LINEAR_WS_ENDPOINT).expect("constant endpoint")
    }
    pub fn validate(&self) -> Result<(), WsConfigError> {
        self.endpoint
            .as_str()
            .contains("bybit.com")
            .then_some(())
            .ok_or(WsConfigError::MissingHost)?;
        if self.ping_interval.is_zero() {
            return Err(WsConfigError::ZeroPingInterval);
        }
        self.reconnect.validate()
    }
    pub fn with_reconnect(mut self, reconnect: ReconnectConfig) -> Result<Self, WsConfigError> {
        reconnect.validate()?;
        self.reconnect = reconnect;
        Ok(self)
    }
    pub fn with_ping_interval(mut self, interval: Duration) -> Result<Self, WsConfigError> {
        if interval.is_zero() {
            return Err(WsConfigError::ZeroPingInterval);
        }
        self.ping_interval = interval;
        Ok(self)
    }
}
