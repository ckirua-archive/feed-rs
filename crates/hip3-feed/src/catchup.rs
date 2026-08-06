//! ClickHouse journal catchup policy: never block live WS by default.
//!
//! Startup still projects historical journal frames into ClickHouse, but the
//! work runs in the background unless `*_CLICKHOUSE_CATCHUP_BLOCKS_READY=true`.

use std::env;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::RwLock;

use crate::config::ConfigError;
use crate::journal_rotate::{
    DEFAULT_FAR_BEHIND_BYTES, DEFAULT_ROTATE_THRESHOLD_BYTES,
};

/// Catchup / rotate knobs loaded from the process environment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatchupConfig {
    /// When true, `/readyz` waits for historical ClickHouse replay to finish.
    /// Production default is **false** so live subscriptions gate readiness.
    pub catchup_blocks_ready: bool,
    /// Auto-rotate the live journal when it exceeds this size and the CH cursor
    /// is far behind.
    pub rotate_threshold_bytes: u64,
    /// Unreplayed byte gap that counts as far behind for auto-rotate.
    pub far_behind_bytes: u64,
    /// When false, skip startup auto-rotate (CLI still available).
    pub auto_rotate: bool,
}

impl Default for CatchupConfig {
    fn default() -> Self {
        Self {
            catchup_blocks_ready: false,
            rotate_threshold_bytes: DEFAULT_ROTATE_THRESHOLD_BYTES,
            far_behind_bytes: DEFAULT_FAR_BEHIND_BYTES,
            auto_rotate: true,
        }
    }
}

impl CatchupConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let mut config = Self::default();
        if let Some(value) = get_bool(
            "HL_CLICKHOUSE_CATCHUP_BLOCKS_READY",
            &[
                "HIP3_CLICKHOUSE_CATCHUP_BLOCKS_READY",
                "CLICKHOUSE_CATCHUP_BLOCKS_READY",
            ],
        )? {
            config.catchup_blocks_ready = value;
        }
        if let Some(value) = get_u64(
            "HL_JOURNAL_ROTATE_THRESHOLD_BYTES",
            &["HIP3_JOURNAL_ROTATE_THRESHOLD_BYTES"],
        )? {
            config.rotate_threshold_bytes = value;
        }
        if let Some(value) = get_u64(
            "HL_JOURNAL_CATCHUP_FAR_BEHIND_BYTES",
            &["HIP3_JOURNAL_CATCHUP_FAR_BEHIND_BYTES"],
        )? {
            config.far_behind_bytes = value;
        }
        if let Some(value) = get_bool(
            "HL_JOURNAL_AUTO_ROTATE",
            &["HIP3_JOURNAL_AUTO_ROTATE"],
        )? {
            config.auto_rotate = value;
        }
        Ok(config)
    }
}

fn get_bool(primary: &'static str, aliases: &[&'static str]) -> Result<Option<bool>, ConfigError> {
    let Some(raw) = get(primary, aliases) else {
        return Ok(None);
    };
    parse_bool(primary, &raw).map(Some)
}

fn get_u64(primary: &'static str, aliases: &[&'static str]) -> Result<Option<u64>, ConfigError> {
    let Some(raw) = get(primary, aliases) else {
        return Ok(None);
    };
    raw.parse::<u64>()
        .map(Some)
        .map_err(|source| ConfigError::InvalidNumber {
            key: primary,
            value: raw,
            source,
        })
}

fn get(primary: &str, aliases: &[&str]) -> Option<String> {
    env::var(primary)
        .ok()
        .or_else(|| aliases.iter().find_map(|alias| env::var(alias).ok()))
}

fn parse_bool(key: &'static str, value: &str) -> Result<bool, ConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(ConfigError::InvalidBoolean {
            key,
            value: value.to_owned(),
        }),
    }
}

/// Shared catchup progress observed by `/readyz` and metrics.
#[derive(Debug, Default)]
pub struct CatchupStatus {
    complete: AtomicBool,
    failed: AtomicBool,
    last_error: RwLock<Option<String>>,
}

impl CatchupStatus {
    pub fn new_complete() -> Arc<Self> {
        let status = Arc::new(Self::default());
        status.mark_complete();
        status
    }

    pub fn new_pending() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn mark_complete(&self) {
        self.complete.store(true, Ordering::SeqCst);
        self.failed.store(false, Ordering::SeqCst);
    }

    pub fn mark_failed(&self, error: impl Into<String>) {
        self.failed.store(true, Ordering::SeqCst);
        self.complete.store(true, Ordering::SeqCst);
        // Best-effort; readiness already treats failed catchup as not-ready when
        // catchup_blocks_ready is set.
        if let Ok(mut slot) = self.last_error.try_write() {
            *slot = Some(error.into());
        }
    }

    pub fn is_complete(&self) -> bool {
        self.complete.load(Ordering::SeqCst)
    }

    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    pub async fn last_error(&self) -> Option<String> {
        self.last_error.read().await.clone()
    }
}

/// Compose live readiness with optional catchup gating.
pub fn live_pipeline_ready(
    startup_ready: bool,
    persistence_ready: bool,
    catchup_blocks_ready: bool,
    catchup_complete: bool,
    catchup_failed: bool,
) -> bool {
    if !startup_ready || !persistence_ready {
        return false;
    }
    if !catchup_blocks_ready {
        return true;
    }
    catchup_complete && !catchup_failed
}

/// Extra `/readyz` reason when catchup is configured to block readiness.
pub fn catchup_ready_reason(
    catchup_blocks_ready: bool,
    catchup_complete: bool,
    catchup_failed: bool,
) -> Option<&'static str> {
    if !catchup_blocks_ready {
        return None;
    }
    if catchup_failed {
        return Some("clickhouse_catchup_failed");
    }
    if !catchup_complete {
        return Some("clickhouse_catchup");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catchup_disabled_ready_once_subscriptions_ack() {
        // Large backlog is irrelevant when catchup does not block readiness:
        // once startup+metadata+subscriptions (and persistence) are true, ready.
        assert!(live_pipeline_ready(
            true,  /* startup_ready */
            true,  /* persistence_ready */
            false, /* catchup_blocks_ready */
            false, /* catchup_complete — still draining */
            false,
        ));
        assert_eq!(
            catchup_ready_reason(false, false, false),
            None
        );
    }

    #[test]
    fn catchup_enabled_waits_for_completion() {
        assert!(!live_pipeline_ready(true, true, true, false, false));
        assert_eq!(
            catchup_ready_reason(true, false, false),
            Some("clickhouse_catchup")
        );
        assert!(live_pipeline_ready(true, true, true, true, false));
        assert!(!live_pipeline_ready(true, true, true, true, true));
        assert_eq!(
            catchup_ready_reason(true, true, true),
            Some("clickhouse_catchup_failed")
        );
    }

    #[test]
    fn defaults_do_not_block_ready() {
        assert!(!CatchupConfig::default().catchup_blocks_ready);
        assert!(CatchupConfig::default().auto_rotate);
        assert_eq!(
            CatchupConfig::default().rotate_threshold_bytes,
            DEFAULT_ROTATE_THRESHOLD_BYTES
        );
    }
}
