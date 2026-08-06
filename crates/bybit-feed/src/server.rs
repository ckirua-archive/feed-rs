use crate::core::FeedCore;
use bybit_types::FeedEvent;
use bytes::Bytes;
use feed_tcp::{flush_frame_batch, write_frame_batched, FrameError, FrameWriteBatch};
use std::sync::Arc;
use tokio::{
    io::AsyncWrite,
    net::TcpListener,
    sync::{broadcast, RwLock},
};

const FANOUT_CAPACITY: usize = 4096;

/// Loopback TCP fanout of named-MessagePack `FeedEvent` frames.
#[derive(Clone)]
pub struct FeedServer {
    tx: broadcast::Sender<Bytes>,
    _core: Arc<RwLock<FeedCore>>,
    max_frame: usize,
}

impl FeedServer {
    pub fn new(core: Arc<RwLock<FeedCore>>) -> Self {
        let (tx, _) = broadcast::channel(FANOUT_CAPACITY);
        Self {
            tx,
            _core: core,
            max_frame: crate::tcp::DEFAULT_MAX_FRAME_LEN,
        }
    }

    pub fn with_max_frame(mut self, max: usize) -> Self {
        self.max_frame = max;
        self
    }

    pub fn publish(&self, event: FeedEvent) {
        let payload = match encode_event(&event, self.max_frame) {
            Ok(payload) => payload,
            Err(_) => return,
        };
        let _ = self.tx.send(payload);
    }

    pub async fn serve(self, listener: TcpListener) -> std::io::Result<()> {
        loop {
            let (stream, _) = listener.accept().await?;
            let rx = self.tx.subscribe();
            let max = self.max_frame;
            drop(tokio::spawn(handle_client(stream, rx, max)));
        }
    }
}

fn encode_event(event: &FeedEvent, maximum: usize) -> Result<Bytes, FrameError> {
    let payload = rmp_serde::to_vec_named(event).map_err(FrameError::Encode)?;
    let wire_maximum = maximum.min(u32::MAX as usize);
    if payload.is_empty() {
        return Err(FrameError::InvalidLength {
            length: 0,
            maximum: wire_maximum,
        });
    }
    if payload.len() > wire_maximum {
        return Err(FrameError::FrameTooLarge {
            length: payload.len(),
            maximum: wire_maximum,
        });
    }
    Ok(Bytes::from(payload))
}

async fn handle_client<W>(
    mut stream: W,
    mut rx: broadcast::Receiver<Bytes>,
    maximum: usize,
) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
{
    let mut batch = FrameWriteBatch::new();
    while let Ok(payload) = rx.recv().await {
        write_frame_batched(&mut stream, &payload, maximum, &mut batch).await?;
    }
    flush_frame_batch(&mut stream, &mut batch, true).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use bybit_types::RegistrySnapshot;
    use feed_tcp::read_named_with_max;

    fn server_with_max(maximum: usize) -> FeedServer {
        let core = FeedCore::new(RegistrySnapshot::default()).expect("empty registry is valid");
        FeedServer::new(Arc::new(RwLock::new(core))).with_max_frame(maximum)
    }

    fn event() -> FeedEvent {
        FeedEvent::Trade {
            symbol: "BTCUSDT".to_owned(),
            price: 67_123.5,
            quantity: 0.125,
            timestamp_ms: 1_725_000_000_000,
        }
    }

    #[tokio::test]
    async fn published_payload_keeps_named_messagepack_wire_contract() {
        let event = event();
        let encoded = rmp_serde::to_vec_named(&event).expect("event encodes");
        let server = server_with_max(encoded.len());
        let mut first = server.tx.subscribe();
        let mut second = server.tx.subscribe();
        let client = server.tx.subscribe();
        let (mut reader, writer) = tokio::io::duplex(encoded.len() + 4);
        let client_task = tokio::spawn(handle_client(writer, client, encoded.len()));

        server.publish(event.clone());

        let first_payload = first.recv().await.expect("first receiver gets event");
        let second_payload = second.recv().await.expect("second receiver gets event");
        assert_eq!(first_payload.as_ref(), encoded);
        assert_eq!(first_payload.as_ptr(), second_payload.as_ptr());
        let received: FeedEvent = read_named_with_max(&mut reader, encoded.len())
            .await
            .expect("valid frame")
            .expect("one frame");
        assert_eq!(received, event);

        drop(server);
        client_task
            .await
            .expect("client task joins")
            .expect("client writer succeeds");
    }

    #[test]
    fn publication_rejects_payload_above_configured_frame_bound() {
        let event = event();
        let encoded = rmp_serde::to_vec_named(&event).expect("event encodes");
        let server = server_with_max(encoded.len() - 1);
        let mut receiver = server.tx.subscribe();

        server.publish(event);

        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }
}
