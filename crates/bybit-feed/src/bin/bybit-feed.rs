#![forbid(unsafe_code)]

use bybit_feed::{BybitRestClient, FeedConfig, MetadataDiscovery};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = FeedConfig::from_env()?;
    if !config.live {
        println!(
            "bybit-feed configured: feed={}:{}, health={}:{}, max_symbols={}, live=false",
            config.feed_host,
            config.feed_port,
            config.health_host,
            config.health_port,
            config.max_symbols
        );
        return Ok(());
    }
    let transport =
        BybitRestClient::new(config.spot_rest_url.clone(), config.linear_rest_url.clone())?;
    let discovery =
        MetadataDiscovery::from_transport(transport).with_filter(config.universe_filter());
    let snapshot = discovery.discover().await?;
    bybit_feed::run_live(config, snapshot.registry).await?;
    Ok(())
}
