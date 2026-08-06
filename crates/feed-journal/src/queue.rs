use crate::JournalStream;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// A serialized journal payload waiting for the writer task.
#[derive(Debug)]
pub struct JournalFrame<S: JournalStream> {
    pub stream: S,
    pub payload: Vec<u8>,
}

impl<S: JournalStream> JournalFrame<S> {
    pub fn new(stream: S, payload: Vec<u8>) -> Self {
        Self { stream, payload }
    }
}

/// The result of a queue insertion.
///
/// `Overflowed` means the new frame was accepted and the oldest queued frame
/// was evicted. `Closed` means the frame was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuePushOutcome {
    Enqueued,
    Overflowed,
    Closed,
}

impl QueuePushOutcome {
    pub fn accepted(self) -> bool {
        matches!(self, Self::Enqueued | Self::Overflowed)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub len: usize,
    pub capacity: usize,
    pub dropped: u64,
    pub closed: bool,
}

struct Inner<S: JournalStream> {
    frames: VecDeque<JournalFrame<S>>,
}

/// A bounded queue supporting both legacy non-blocking insertion and
/// lossless asynchronous insertion.
pub struct JournalQueue<S: JournalStream> {
    capacity: usize,
    inner: Mutex<Inner<S>>,
    dropped: AtomicU64,
    closed: AtomicBool,
    item_notify: Notify,
    capacity_notify: Notify,
}

impl<S: JournalStream> JournalQueue<S> {
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity: capacity.max(1),
            inner: Mutex::new(Inner {
                frames: VecDeque::with_capacity(capacity.max(1)),
            }),
            dropped: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            item_notify: Notify::new(),
            capacity_notify: Notify::new(),
        })
    }

    pub fn with_capacity(capacity: usize) -> Arc<Self> {
        Self::new(capacity)
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }
    /// Enqueues without waiting for the writer and reports whether an older
    /// frame had to be evicted.
    pub fn try_push_outcome(&self, frame: JournalFrame<S>) -> QueuePushOutcome {
        if self.closed.load(Ordering::Acquire) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return QueuePushOutcome::Closed;
        }
        let mut inner = self.inner.lock().expect("journal queue mutex poisoned");
        if self.closed.load(Ordering::Acquire) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return QueuePushOutcome::Closed;
        }
        let outcome = if inner.frames.len() == self.capacity {
            inner.frames.pop_front();
            self.dropped.fetch_add(1, Ordering::Relaxed);
            QueuePushOutcome::Overflowed
        } else {
            QueuePushOutcome::Enqueued
        };
        inner.frames.push_back(frame);
        drop(inner);
        self.item_notify.notify_one();
        outcome
    }

    /// Compatibility wrapper retaining the historical boolean API.
    pub fn try_push(&self, frame: JournalFrame<S>) -> bool {
        self.try_push_outcome(frame).accepted()
    }

    /// Waits for queue capacity and inserts without evicting an accepted frame.
    pub async fn push_outcome(&self, frame: JournalFrame<S>) -> QueuePushOutcome {
        loop {
            let capacity_available = self.capacity_notify.notified();
            tokio::pin!(capacity_available);
            capacity_available.as_mut().enable();

            {
                let mut inner = self.inner.lock().expect("journal queue mutex poisoned");
                if self.closed.load(Ordering::Acquire) {
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    return QueuePushOutcome::Closed;
                }
                if inner.frames.len() < self.capacity {
                    inner.frames.push_back(frame);
                    drop(inner);
                    self.item_notify.notify_one();
                    return QueuePushOutcome::Enqueued;
                }
            }

            capacity_available.await;
        }
    }

    pub(crate) fn pop(&self) -> Option<JournalFrame<S>> {
        let frame = self
            .inner
            .lock()
            .expect("journal queue mutex poisoned")
            .frames
            .pop_front();
        if frame.is_some() {
            self.capacity_notify.notify_one();
        }
        frame
    }

    pub(crate) async fn wait_for_item(&self) {
        self.item_notify.notified().await;
    }

    pub fn close(&self) {
        let _inner = self.inner.lock().expect("journal queue mutex poisoned");
        self.closed.store(true, Ordering::Release);
        drop(_inner);
        self.item_notify.notify_waiters();
        self.capacity_notify.notify_waiters();
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> QueueStats {
        let len = self
            .inner
            .lock()
            .expect("journal queue mutex poisoned")
            .frames
            .len();
        QueueStats {
            len,
            capacity: self.capacity,
            dropped: self.dropped.load(Ordering::Relaxed),
            closed: self.is_closed(),
        }
    }
}
