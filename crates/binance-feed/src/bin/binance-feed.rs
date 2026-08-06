#![forbid(unsafe_code)]

use binance_feed::{BinanceRestClient, FeedConfig, MetadataDiscovery};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Workspace builds may unify rustls with both `ring` and `aws-lc-rs` features
    // (via feed-parquet/aws-sdk). Pick ring explicitly before any TLS clients start.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = FeedConfig::from_env()?;
    if !config.live {
        println!(
            "binance-feed configured: feed={}:{}, health={}:{}, live=false",
            config.feed_host, config.feed_port, config.health_host, config.health_port
        );
        return Ok(());
    }
    let transport =
        BinanceRestClient::new(config.futures_rest_url.clone(), config.spot_rest_url.clone())?;
    let mut discovery = MetadataDiscovery::from_transport(transport)
        .with_futures_filter(config.futures_filter.clone())
        .with_max_symbols(config.max_symbols);
    if config.spot_enabled {
        discovery = discovery.with_spot_filter(config.spot_filter.clone());
    }
    let snapshot = discovery.discover().await?;
    binance_feed::run_live(config, snapshot.registry).await?;
    Ok(())
}
