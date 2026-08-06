//! lighter-feed service entry point.
//!
//! Offline by default: without `LIGHTER_FEED_LIVE=true` the process validates
//! configuration and exits without opening any network transport.

use lighter_feed::{run_live, FeedConfig, MetadataDiscovery};

#[tokio::main]
async fn main() -> Result<(), std::io::Error> {
    // Workspace builds may unify rustls with both `ring` and `aws-lc-rs` features
    // (via feed-parquet/aws-sdk). Pick ring explicitly before any TLS clients start.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = FeedConfig::from_env().map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error.to_string()))?;
    if !config.is_live() {
        eprintln!(
            "lighter-feed: LIGHTER_FEED_LIVE is not 'true'; configuration is valid, exiting without \
             opening network transports (feed 127.0.0.1:{}, health 127.0.0.1:{})",
            config.feed_port, config.health_port
        );
        return Ok(());
    }
    let client = lighter_feed::LighterRestClient::new(config.rest_url.clone())
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    let discovery = MetadataDiscovery::from_transport(client).with_max_symbols(config.max_symbols);
    let registry = discovery
        .discover()
        .await
        .map_err(|error| std::io::Error::other(format!("Lighter market discovery failed: {error}")))?;
    eprintln!("lighter-feed: discovered {} markets (cap {})", registry.len(), config.max_symbols);
    run_live(config, registry).await
}
