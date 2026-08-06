use crate::core::FeedCore;
use crate::persistence::PersistenceMetrics;
use serde::Serialize;
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::RwLock,
};

/// Loopback HTTP observability: `/healthz`, `/readyz`, and `/metrics`.
#[derive(Clone)]
pub struct HealthServer {
    core: Arc<RwLock<FeedCore>>,
    persistence: Option<PersistenceMetrics>,
    persistence_ready_percent: u8,
}

impl HealthServer {
    pub fn new(core: Arc<RwLock<FeedCore>>) -> Self {
        Self {
            core,
            persistence: None,
            persistence_ready_percent: 90,
        }
    }

    pub fn with_persistence(mut self, persistence: PersistenceMetrics, ready_percent: u8) -> Self {
        self.persistence = Some(persistence);
        self.persistence_ready_percent = ready_percent;
        self
    }

    async fn ready(&self) -> bool {
        self.core.read().await.is_ready()
            && self
                .persistence
                .as_ref()
                .is_none_or(|metrics| metrics.snapshot().ready(self.persistence_ready_percent))
    }

    async fn response(&self, path: &str) -> (&'static str, &'static str, Vec<u8>) {
        match path {
            "/healthz" => (
                "200 OK",
                "application/json",
                serde_json::to_vec(&serde_json::json!({"status": "ok"})).unwrap(),
            ),
            "/readyz" => {
                let ready = self.ready().await;
                (
                    if ready {
                        "200 OK"
                    } else {
                        "503 Service Unavailable"
                    },
                    "application/json",
                    serde_json::to_vec(&HealthStatus { ready }).unwrap(),
                )
            }
            "/metrics" => {
                let state = self.core.read().await;
                let health = state.health();
                let core_ready = state.is_ready();
                drop(state);
                let persistence = self.persistence.as_ref().map(PersistenceMetrics::snapshot);
                let ready = core_ready
                    && persistence
                        .as_ref()
                        .is_none_or(|snapshot| snapshot.ready(self.persistence_ready_percent));
                let mut body = format!(
                    "bybit_feed_events_total {}\n\
                     bybit_feed_unknown_events_total {}\n\
                     bybit_feed_ready {}\n",
                    health.events,
                    health.unknown_events,
                    u8::from(ready)
                );
                if let Some(snapshot) = persistence {
                    body.push_str(&snapshot.render_prometheus());
                }
                ("200 OK", "text/plain; version=0.0.4", body.into_bytes())
            }
            _ => ("404 Not Found", "text/plain", b"not found\n".to_vec()),
        }
    }

    pub async fn serve(self, listener: TcpListener) -> std::io::Result<()> {
        loop {
            let (mut stream, _) = listener.accept().await?;
            let server = self.clone();
            tokio::spawn(async move {
                let mut request = [0_u8; 2048];
                let count = match stream.read(&mut request).await {
                    Ok(count) => count,
                    Err(_) => return,
                };
                let request = String::from_utf8_lossy(&request[..count]);
                let path = request.split_whitespace().nth(1).unwrap_or("/");
                let (status, content_type, body) = server.response(path).await;
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct HealthStatus {
    pub ready: bool,
}

#[cfg(test)]
mod tests {
    use super::HealthServer;
    use crate::core::FeedCore;
    use crate::persistence::{FanoutSink, PersistenceConfig, PersistenceSnapshot};
    use bybit_types::{MetadataSymbol, SymbolRegistry};
    use std::sync::Arc;
    use tokio::sync::RwLock;

    #[test]
    fn persistence_readiness_requires_open_queue_below_threshold() {
        let healthy = PersistenceSnapshot {
            queue_len: 8,
            queue_capacity: 10,
            authoritative_open: true,
            ..PersistenceSnapshot::default()
        };
        assert!(healthy.ready(90));

        let saturated = PersistenceSnapshot {
            queue_len: 9,
            ..healthy
        };
        assert!(!saturated.ready(90));

        let closed = PersistenceSnapshot {
            authoritative_open: false,
            ..healthy
        };
        assert!(!closed.ready(90));
    }

    #[tokio::test]
    async fn metrics_and_readiness_include_authoritative_persistence() {
        let registry =
            SymbolRegistry::from_metadata([MetadataSymbol::linear("BTCUSDT", "linear")]).unwrap();
        let mut core = FeedCore::from_registry(registry).unwrap();
        core.mark_connected();
        core.acknowledge_all();
        let core = Arc::new(RwLock::new(core));
        let path = std::env::temp_dir().join(format!(
            "bybit-health-metrics-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sink = FanoutSink::start_journal(PersistenceConfig::new(&path).with_queue_capacity(10))
            .unwrap();
        let server = HealthServer::new(core).with_persistence(sink.metrics(), 90);

        let (status, _, body) = server.response("/readyz").await;
        assert_eq!(status, "200 OK");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["ready"],
            true
        );
        let (_, _, body) = server.response("/metrics").await;
        let body = String::from_utf8(body).unwrap();
        assert!(body.contains("bybit_feed_journal_queue_len 0"));
        assert!(body.contains("bybit_feed_persistence_accepted_total 0"));
        assert!(body.contains("bybit_feed_clickhouse_backlog_bytes 0"));

        sink.shutdown().await.unwrap();
        let (status, _, body) = server.response("/readyz").await;
        assert_eq!(status, "503 Service Unavailable");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["ready"],
            false
        );
        let _ = tokio::fs::remove_file(path).await;
    }
}
