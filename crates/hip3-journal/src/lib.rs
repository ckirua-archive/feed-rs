#![forbid(unsafe_code)]

//! Thin hip3 adapter over [`feed_journal`].

pub use feed_journal::{
    encode_named, read_frames, read_frames_from_bytes, read_records, read_records_from_path,
    EnqueueError, FrameReadError, FrameReader, JournalConfig, JournalError, JournalStats,
    JournalStream, QueuePushOutcome, QueueStats, DEFAULT_MAX_FRAME_LEN,
};

use hip3_types::{FeedEvent, JournalRecord, JournalSource};
use serde::Serialize;

/// Stable on-disk stream id for hip3 journals (aligned with [`JournalSource`]).
pub type StreamId = JournalSource;
pub type JournalWriter = feed_journal::JournalWriter<StreamId>;
pub type JournalQueue = feed_journal::JournalQueue<StreamId>;
pub type JournalFrame = feed_journal::JournalFrame<StreamId>;
pub type JournalCursor = feed_journal::JournalCursor<StreamId>;
pub type JournalReplay = feed_journal::JournalReplay<StreamId>;
pub type JournalReplayFrame = feed_journal::JournalReplayFrame<StreamId>;
pub type ReplayError = feed_journal::ReplayError<StreamId>;

/// Convenience enqueue helpers that map [`JournalRecord`] onto shared streams.
pub trait Hip3Enqueue {
    fn try_enqueue<T: Serialize>(&self, record: JournalRecord<T>) -> Result<bool, EnqueueError>;
    fn enqueue<T: Serialize>(&self, record: JournalRecord<T>) -> Result<bool, EnqueueError> {
        self.try_enqueue(record)
    }
    fn try_enqueue_event(&self, event: FeedEvent) -> Result<bool, EnqueueError> {
        self.try_enqueue(JournalRecord::from_event(event))
    }
}

impl Hip3Enqueue for JournalWriter {
    fn try_enqueue<T: Serialize>(&self, record: JournalRecord<T>) -> Result<bool, EnqueueError> {
        self.try_enqueue_named(record.source, &record)
    }
}
