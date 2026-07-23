//! Hip3 metrics — shared counters with the `hip3_feed` Prometheus prefix.

pub use feed_health::{
    FeedMetrics, FeedMetricsSnapshot, HealthMetrics, HealthMetricsSnapshot, MetricsSnapshot,
};

/// Prometheus metric name prefix for this venue.
pub const METRIC_PREFIX: &str = "hip3_feed";
