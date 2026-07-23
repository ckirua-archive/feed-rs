use kraken_feed::{
    read_frame, DiscoveryError, DiscoveryFixtures, FeedCore, MetadataDiscovery, RestRequest,
    RestTransport,
};
use kraken_types::{MetadataSymbol, SymbolRegistry};
use serde_json::json;
use std::{future::Future, pin::Pin};
use tokio::io::AsyncWriteExt;

type RestResult<'a> = Pin<Box<dyn Future<Output = Result<serde_json::Value, DiscoveryError>> + Send + 'a>>;

#[derive(Clone)]
struct FailingRest {
    error: DiscoveryError,
}

impl RestTransport for FailingRest {
    fn request<'a>(&'a self, _request: RestRequest) -> RestResult<'a> {
        let error = self.error.clone();
        Box::pin(async move { Err(error) })
    }
}

fn futures_registry() -> SymbolRegistry {
    SymbolRegistry::from_metadata([MetadataSymbol::future("PF_XBTUSD", "flexible_futures")]).unwrap()
}

#[test]
fn readiness_is_fail_closed_across_connection_and_subscription_faults() {
    let mut core = FeedCore::from_registry(futures_registry()).unwrap();
    assert_eq!(core.readiness(), kraken_feed::Readiness::WaitingConnection);
    core.on_connected();
    assert_eq!(core.readiness(), kraken_feed::Readiness::WaitingSubscriptions);
    core.acknowledge_all();
    assert!(core.is_ready());

    core.on_disconnected();
    assert_eq!(core.readiness(), kraken_feed::Readiness::WaitingConnection);
    core.on_connected();
    assert_eq!(core.readiness(), kraken_feed::Readiness::WaitingSubscriptions);
    core.acknowledge_all();
    core.set_metadata_ready(false);
    assert_eq!(core.readiness(), kraken_feed::Readiness::WaitingMetadata);
    assert!(!core.is_ready());
}

#[tokio::test]
async fn futures_rest_transport_error_is_returned_without_fallback() {
    let discovery = MetadataDiscovery::from_transport(FailingRest {
        error: DiscoveryError::Transport("fixture unavailable".into()),
    });
    let result = discovery.discover().await;
    assert!(matches!(
        result,
        Err(DiscoveryError::Transport(message)) if message == "fixture unavailable"
    ));
}

#[tokio::test]
async fn malformed_futures_fixture_is_rejected() {
    let discovery = MetadataDiscovery::from_fixtures(DiscoveryFixtures::new(json!({
        "instruments": [{"symbol": "PF_XBTUSD"}],
    })));
    let error = discovery.discover().await.unwrap_err();
    assert!(matches!(error, DiscoveryError::Malformed(message) if message.contains("missing field type")));
}

#[tokio::test]
async fn malformed_spot_fixture_is_rejected_when_spot_discovery_is_enabled() {
    let fixtures = DiscoveryFixtures::new(json!([{
        "symbol": "PF_XBTUSD",
        "type": "flexible_futures",
    }]))
    .with_spot(json!({"result": {"XBT/EUR": "not an object"}}));
    let discovery = MetadataDiscovery::from_fixtures(fixtures)
        .with_spot_filter(kraken_types::SpotFilter::new(1));
    let error = discovery.discover().await.unwrap_err();
    assert!(matches!(error, DiscoveryError::Malformed(message) if message.contains("AssetPairs.XBT/EUR")));
}

#[tokio::test]
async fn truncated_tcp_frame_from_disconnected_client_is_rejected() {
    let (mut reader, mut writer) = tokio::io::duplex(32);
    writer.write_all(&[0, 0, 0]).await.unwrap();
    writer.shutdown().await.unwrap();
    let error = read_frame(&mut reader).await.unwrap_err();
    assert!(matches!(error, kraken_feed::FrameError::UnexpectedEof { .. }));
}

#[tokio::test]
async fn clean_tcp_client_disconnect_is_end_of_stream() {
    let (mut reader, writer) = tokio::io::duplex(32);
    drop(writer);
    assert!(read_frame(&mut reader).await.unwrap().is_none());
}

