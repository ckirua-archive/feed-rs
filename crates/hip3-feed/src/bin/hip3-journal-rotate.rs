//! CLI for Lane D / operators: rotate a live hip3 journal off the hot path.
//!
//! Usage:
//!   hip3-journal-rotate --journal-dir /var/lib/hip3-feed/journal
//!
//! When `CLICKHOUSE_HOST` is set in the environment, also truncates
//! `journal_checkpoints` in `CLICKHOUSE_DATABASE` (default `hyperliquid`).

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use hip3_clickhouse::ClickHouseConfig;
use hip3_feed::{
    journal_dir_bytes, rotate_journal_and_reset_checkpoints, should_auto_rotate,
    DEFAULT_ROTATE_THRESHOLD_BYTES,
};

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("hip3-journal-rotate: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut journal_dir: Option<PathBuf> = None;
    let mut force = false;
    let mut threshold = DEFAULT_ROTATE_THRESHOLD_BYTES;
    let mut reset_checkpoints = true;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--journal-dir" => {
                i += 1;
                journal_dir = Some(PathBuf::from(args.get(i).ok_or("--journal-dir needs a path")?));
            }
            "--force" => force = true,
            "--threshold-bytes" => {
                i += 1;
                threshold = args
                    .get(i)
                    .ok_or("--threshold-bytes needs a value")?
                    .parse()?;
            }
            "--no-reset-checkpoints" => reset_checkpoints = false,
            "--help" | "-h" => {
                print_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
        i += 1;
    }

    let journal_dir = journal_dir
        .or_else(|| env::var_os("HL_JOURNAL_DIR").map(PathBuf::from))
        .or_else(|| env::var_os("HIP3_JOURNAL_DIR").map(PathBuf::from))
        .ok_or("pass --journal-dir or set HL_JOURNAL_DIR")?;

    let bytes = journal_dir_bytes(&journal_dir)?;
    if !force && !should_auto_rotate(bytes, threshold, true) {
        eprintln!(
            "hip3-journal-rotate: journal {} is {bytes} bytes (< threshold {threshold}); use --force to rotate anyway",
            journal_dir.display()
        );
        return Ok(());
    }

    let clickhouse = if reset_checkpoints {
        ClickHouseConfig::from_env()?
    } else {
        None
    };
    let outcome = rotate_journal_and_reset_checkpoints(&journal_dir, clickhouse.as_ref()).await?;
    println!(
        "rotated journal_dir={} archive={} bytes_moved={} entries_moved={} checkpoints_reset={}",
        journal_dir.display(),
        outcome.archive_path.display(),
        outcome.bytes_moved,
        outcome.entries_moved,
        outcome.checkpoints_reset
    );
    Ok(())
}

fn print_usage() {
    eprintln!(
        "Usage: hip3-journal-rotate --journal-dir PATH [--force] [--threshold-bytes N] [--no-reset-checkpoints]\n\
         \n\
         Moves live journal day dirs to ../journal-archive-YYYYMMDD/ and optionally\n\
         truncates ClickHouse journal_checkpoints (when CLICKHOUSE_HOST is set)."
    );
}
