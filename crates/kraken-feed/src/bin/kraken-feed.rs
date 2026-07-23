#![forbid(unsafe_code)]

use kraken_feed::{FeedConfig, KrakenRestClient, MetadataDiscovery};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = FeedConfig::from_env()?;
    if !config.live {
        println!("kraken-feed configured: feed={}:{}, health={}:{}, live=false", config.feed_host, config.feed_port, config.health_host, config.health_port);
        return Ok(());
    }
    let transport = KrakenRestClient::new(config.futures_rest_url.clone(), config.spot_rest_url.clone())?;
    let mut discovery = MetadataDiscovery::from_transport(transport)
        .with_futures_filter(config.futures_filter.clone());
    if config.spot_enabled {
        discovery = discovery.with_spot_filter(config.spot_filter.clone());
    }
    let snapshot = discovery.discover().await?;
    kraken_feed::run_live(config, snapshot.registry).await?;
    Ok(())
}
