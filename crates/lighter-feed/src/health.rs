//! HTTP observability on the loopback health port, built on the shared
//! `feed-health` response shell: `/healthz`, `/readyz`, `/metrics`.

use crate::core::FeedCore;
use crate::persistence::PersistenceMetrics;
use feed_health::{observability_response, read_http_path, serve_observability_http, ReadinessState};
use std::sync::Arc;
use tokio::{net::TcpListener, sync::RwLock};

pub const METRIC_PREFIX: &str = "lighter_feed";

#[derive(Clone)]
pub struct HealthServer {
    core: Arc<RwLock<FeedCore>>,
    persistence: Option<PersistenceMetrics>,
    persistence_ready_percent: u8,
}

impl HealthServer {
    pub fn new(core: Arc<RwLock<FeedCore>>) -> Self {
        Self { core, persistence: None, persistence_ready_percent: 90 }
    }

    pub fn with_persistence(mut self, persistence: PersistenceMetrics, ready_percent: u8) -> Self {
        self.persistence = Some(persistence);
        self.persistence_ready_percent = ready_percent;
        self
    }

    pub async fn response(&self, path: &str) -> feed_health::ObservabilityResponse {
        let state = self.core.read().await;
        let health = state.health();
        let readiness = ReadinessState {
            startup_complete: true,
            metadata_ready: health.metadata_ready,
            subscriptions_ready: state.is_ready(),
            last_error: None,
        };
        drop(state);
        let persistence = self.persistence.as_ref().map(PersistenceMetrics::snapshot);
        let persistence_ready = persistence
            .as_ref()
            .is_none_or(|snapshot| snapshot.ready(self.persistence_ready_percent));
        let readiness = ReadinessState {
            subscriptions_ready: readiness.subscriptions_ready && persistence_ready,
            ..readiness
        };
        let mut metrics_body = format!(
            "{METRIC_PREFIX}_events_total {}\n{METRIC_PREFIX}_unknown_events_total {}\n\
             {METRIC_PREFIX}_subscriptions_desired {}\n{METRIC_PREFIX}_subscriptions_acknowledged {}\n\
             {METRIC_PREFIX}_ws_connected {}\n",
            health.events,
            health.unknown_events,
            health.desired,
            health.acknowledged,
            u8::from(health.ws_connected),
        );
        if let Some(snapshot) = persistence {
            metrics_body.push_str(&snapshot.render_prometheus());
        }
        observability_response(path, METRIC_PREFIX, metrics_body, &readiness, None)
    }

    pub async fn serve(self, listener: TcpListener) -> std::io::Result<()> {
        loop {
            let (mut stream, _) = listener.accept().await?;
            let server = self.clone();
            tokio::spawn(async move {
                let Ok(path) = read_http_path(&mut stream).await else { return };
                let response = server.response(&path).await;
                let _ = serve_observability_http(stream, response).await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::{FanoutSink, PersistenceConfig};
    use lighter_types::{MetadataSymbol, SymbolRegistry};

    fn ready_core() -> FeedCore {
        let registry = SymbolRegistry::from_metadata([MetadataSymbol::perp("ETH", 0)]).unwrap();
        let mut core = FeedCore::from_registry(registry).unwrap();
        core.mark_connected();
        core.acknowledge_all();
        core
    }

    #[tokio::test]
    async fn readiness_and_metrics_reflect_core_and_persistence() {
        let core = Arc::new(RwLock::new(ready_core()));
        let path = std::env::temp_dir().join(format!(
            "lighter-health-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        let sink = FanoutSink::start_journal(PersistenceConfig::new(&path).with_queue_capacity(10)).unwrap();
        let server = HealthServer::new(core.clone()).with_persistence(sink.metrics(), 90);

        let response = server.response("/healthz").await;
        assert_eq!(response.status, "200 OK");

        let response = server.response("/readyz").await;
        assert_eq!(response.status, "200 OK");

        let response = server.response("/metrics").await;
        assert_eq!(response.status, "200 OK");
        assert!(response.body.contains("lighter_feed_events_total 0"));
        assert!(response.body.contains("lighter_feed_journal_queue_len 0"));
        assert!(response.body.contains("lighter_feed_ready 1"));

        core.write().await.mark_disconnected();
        let response = server.response("/readyz").await;
        assert_eq!(response.status, "503 Service Unavailable");

        core.write().await.mark_connected();
        core.write().await.acknowledge_all();
        sink.shutdown().await.unwrap();
        let response = server.response("/readyz").await;
        assert_eq!(response.status, "503 Service Unavailable");
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn unknown_path_is_not_found() {
        let server = HealthServer::new(Arc::new(RwLock::new(ready_core())));
        let response = server.response("/nope").await;
        assert_eq!(response.status, "404 Not Found");
    }
}
