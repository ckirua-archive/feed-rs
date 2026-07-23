#![forbid(unsafe_code)]

//! Thin shared helpers for the feed-rs monorepo.
//!
//! Venue codecs, `MarketKey`, and `FeedEvent` shapes stay in venue crates.

use thiserror::Error;

/// Shared framing / config errors that are not venue-specific.
#[derive(Debug, Error)]
pub enum FeedCoreError {
    #[error("{0}")]
    Message(String),
}

impl FeedCoreError {
    pub fn message(msg: impl Into<String>) -> Self {
        Self::Message(msg.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display() {
        let err = FeedCoreError::message("boom");
        assert_eq!(err.to_string(), "boom");
    }
}
