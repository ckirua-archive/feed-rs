use kraken_journal::{read_records_from_path, JournalRecord};
use kraken_types::FeedEvent;
use serde::Serialize;
use std::{collections::BTreeMap, env, process::ExitCode};

#[derive(Serialize)]
struct Summary {
    count: usize,
    min_sequence: Option<u64>,
    max_sequence: Option<u64>,
    event_counts: BTreeMap<String, usize>,
    symbol_counts: BTreeMap<String, usize>,
}

fn event_name(event: &FeedEvent) -> &'static str {
    match event {
        FeedEvent::Trade { .. } => "trade",
        FeedEvent::Book { .. } => "book",
        FeedEvent::SymbolsSnapshot { .. } => "symbols_snapshot",
        FeedEvent::SymbolsDiff { .. } => "symbols_diff",
        FeedEvent::Trades(_) => "trades",
        FeedEvent::BookUpdate(_) => "book_update",
        FeedEvent::WsStatus(_) => "ws_status",
        FeedEvent::Heartbeat(_) => "heartbeat",
    }
}

fn summarize(records: &[JournalRecord]) -> Summary {
    let mut event_counts = BTreeMap::new();
    let mut symbol_counts = BTreeMap::new();
    for record in records {
        *event_counts.entry(event_name(&record.event).to_owned()).or_insert(0) += 1;
        if !record.event.symbol().is_empty() {
            *symbol_counts.entry(record.event.symbol().to_owned()).or_insert(0) += 1;
        }
    }
    Summary {
        count: records.len(),
        min_sequence: records.iter().map(|record| record.sequence).min(),
        max_sequence: records.iter().map(|record| record.sequence).max(),
        event_counts,
        symbol_counts,
    }
}

fn main() -> ExitCode {
    let Some(path) = env::args_os().nth(1) else {
        eprintln!("usage: journal-summary PATH");
        return ExitCode::from(2);
    };
    match read_records_from_path::<JournalRecord>(path) {
        Ok(records) => {
            println!("{}", serde_json::to_string(&summarize(&records)).expect("summary JSON"));
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("journal read failed: {error}");
            ExitCode::from(2)
        }
    }
}
