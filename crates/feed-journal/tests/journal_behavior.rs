use feed_journal::{
    encode_named, read_frames_from_bytes, read_records_from_path, JournalConfig, JournalStream,
    JournalWriter,
};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
enum TestStream {
    Status,
    Trades,
}

impl JournalStream for TestStream {
    fn file_name(self) -> &'static str {
        match self {
            Self::Status => "feed-status.msgpack",
            Self::Trades => "feed-trades.msgpack",
        }
    }

    fn stream_name(self) -> &'static str {
        match self {
            Self::Status => "feed-status",
            Self::Trades => "feed-trades",
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct SamplePayload {
    name: String,
    value: u64,
}

fn temp_dir(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "feed-journal-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).expect("create isolated journal test directory");
    path
}

fn stream_path(root: &std::path::Path, file_name: &str) -> PathBuf {
    let day = std::fs::read_dir(root)
        .expect("read journal root")
        .map(|entry| entry.expect("read journal day entry").path())
        .find(|path| path.is_dir())
        .expect("journal writer creates a day directory");
    day.join(file_name)
}

#[tokio::test]
async fn writer_round_trips_named_messagepack_records() {
    let root = temp_dir("round-trip");
    let record = SamplePayload {
        name: "trade".to_owned(),
        value: 42,
    };
    let config = JournalConfig {
        flush_interval: Duration::from_secs(60),
        flush_bytes: usize::MAX,
        ..JournalConfig::default()
    };
    let writer = JournalWriter::<TestStream>::open_with_config(&root, config)
        .await
        .expect("open journal");

    assert!(writer
        .try_enqueue_named(TestStream::Trades, &record)
        .expect("enqueue record"));
    writer.flush().await.expect("flush journal");
    let stats = writer.shutdown().await.expect("shutdown journal");
    assert_eq!(stats.enqueued, 1);
    assert_eq!(stats.written, 1);
    assert_eq!(stats.dropped, 0);

    let path = stream_path(&root, "feed-trades.msgpack");
    let records: Vec<SamplePayload> = read_records_from_path(path).expect("read journal records");
    assert_eq!(records, vec![record]);
    std::fs::remove_dir_all(root).expect("remove journal test directory");
}

#[tokio::test]
async fn closed_enqueue_is_rejected_and_counted_as_dropped() {
    let root = temp_dir("closed-enqueue");
    let writer = JournalWriter::<TestStream>::open_with_config(
        &root,
        JournalConfig {
            flush_interval: Duration::from_secs(60),
            flush_bytes: usize::MAX,
            ..JournalConfig::default()
        },
    )
    .await
    .expect("open journal");
    let queue = writer.queue().clone();
    queue.close();

    let result = writer.try_enqueue_named(
        TestStream::Status,
        &SamplePayload {
            name: "closed".to_owned(),
            value: 1,
        },
    );
    assert!(matches!(result, Err(feed_journal::EnqueueError::Closed)));
    let queued = writer.stats();
    assert_eq!(queued.dropped, 1);
    let stats = writer.shutdown().await.expect("shutdown closed journal");
    assert_eq!(stats.dropped, 1);
    std::fs::remove_dir_all(root).expect("remove journal test directory");
}

#[test]
fn frame_reader_ignores_incomplete_final_header_and_payload() {
    let first = encode_named(
        &SamplePayload {
            name: "first".to_owned(),
            value: 1,
        },
        1024,
    )
    .expect("encode first");
    let second = encode_named(
        &SamplePayload {
            name: "second".to_owned(),
            value: 2,
        },
        1024,
    )
    .expect("encode second");
    let mut payload_tail = (first.len() as u32).to_be_bytes().to_vec();
    payload_tail.extend_from_slice(&first);
    payload_tail.extend_from_slice(&(second.len() as u32).to_be_bytes());
    payload_tail.extend_from_slice(&second[..second.len() - 1]);
    let frames = read_frames_from_bytes(&payload_tail).expect("read incomplete payload tail");
    assert_eq!(frames, vec![first.clone()]);

    let mut header_tail = (first.len() as u32).to_be_bytes().to_vec();
    header_tail.extend_from_slice(&first);
    header_tail.extend_from_slice(&[0, 0, 0]);
    let frames = read_frames_from_bytes(&header_tail).expect("read incomplete header tail");
    assert_eq!(frames, vec![first]);
}
