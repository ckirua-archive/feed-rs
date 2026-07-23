use crate::FeedEvent;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum JournalSource { #[default] Futures, Spot, System }
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JournalRecord {
    pub sequence: u64,
    pub event: FeedEvent,
    #[serde(default)] pub source: JournalSource,
}
impl JournalRecord {
    pub fn new(sequence: u64, event: FeedEvent) -> Self { Self { sequence, event, source: JournalSource::default() } }
    pub fn with_source(sequence: u64, source: JournalSource, event: FeedEvent) -> Self { Self { sequence, event, source } }
}
