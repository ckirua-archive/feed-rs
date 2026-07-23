//! Deribit metrics — shared counters with the `deribit_feed` Prometheus prefix.

pub use feed_health::{
    FeedMetrics, FeedMetricsSnapshot, HealthMetrics, HealthMetricsSnapshot, MetricsSnapshot,
};

/// Prometheus metric name prefix for this venue.
pub const METRIC_PREFIX: &str = "deribit_feed";
