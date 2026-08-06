use deribit_types::JournalSource as DeribitSource;
use feed_parquet::{
    render_run_prometheus, write_prometheus_atomic, ArchiveConfig, ArchiveCursor, CursorStore,
    InventoryState, InventoryStore, ParquetArchive, RunMetrics, SourceRunMetrics,
};
use hip3_types::JournalSource as Hip3Source;
use parquet::basic::ZstdLevel;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_BATCH_SIZE: usize = 10_000;
const DEFAULT_COMPRESSION_LEVEL: i32 = 3;
const DEFAULT_ROW_GROUP_SIZE: usize = 65_536;

const USAGE: &str = "Usage: feed-archive <hip3|deribit|kraken|okx|binance|bybit|lighter> --journal <path> --archive <path> --cursor-dir <path> [--batch-size N] [--compression-level N] [--row-group-size N] [--stream NAME] [--metrics-file PATH]\n\nOptions:\n  --journal <path>          Journal root (HIP3/Deribit) or journal file (Kraken/OKX/Binance/Bybit/Lighter)\n  --archive <path>          Local Parquet archive root\n  --cursor-dir <path>       Directory for venue- and stream-specific cursors\n  --batch-size <N>          Maximum rows per adapter call [default: 10000]\n  --compression-level <N>   Zstandard compression level [default: 3]\n  --row-group-size <N>      Maximum Parquet rows per row group [default: 65536]\n  --stream <NAME>           One HIP3 or Deribit stream; omit to archive all streams\n  --metrics-file <PATH>     Atomically replace run metrics after success\n  -h, --help                Print help\n\nHIP3 streams:\n  symbols, mids, contexts, books, trades, status (or canonical feed-* names)\nDeribit streams:\n  symbols, mids, contexts, books, trades, volatility, price-index,\n  estimated-expiration, perpetual, instrument-state, status\n  (or canonical feed-* names)";

#[derive(Clone, Copy)]
enum Venue {
    Hip3,
    Deribit,
    Kraken,
    Okx,
    Binance,
    Bybit,
    Lighter,
}

impl Venue {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "hip3" => Ok(Self::Hip3),
            "deribit" => Ok(Self::Deribit),
            "kraken" => Ok(Self::Kraken),
            "okx" => Ok(Self::Okx),
            "binance" => Ok(Self::Binance),
            "bybit" => Ok(Self::Bybit),
            "lighter" => Ok(Self::Lighter),
            _ => Err(format!(
                "unknown venue `{value}`; expected hip3, deribit, kraken, okx, binance, bybit, or lighter"
            )),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Hip3 => "hip3",
            Self::Deribit => "deribit",
            Self::Kraken => "kraken",
            Self::Okx => "okx",
            Self::Binance => "binance",
            Self::Bybit => "bybit",
            Self::Lighter => "lighter",
        }
    }
}

struct Options {
    venue: Venue,
    journal: PathBuf,
    archive: PathBuf,
    cursor_dir: PathBuf,
    batch_size: usize,
    compression_level: i32,
    row_group_size: usize,
    stream: Option<String>,
    metrics_file: Option<PathBuf>,
}

enum Parsed {
    Help,
    Run(Options),
}
enum TailPlan {
    Hip3(Vec<(Hip3Source, ArchiveCursor)>),
    Deribit(Vec<(DeribitSource, ArchiveCursor)>),
    Kraken(ArchiveCursor),
    Okx(ArchiveCursor),
    Binance(ArchiveCursor),
    Bybit(ArchiveCursor),
    Lighter(ArchiveCursor),
}

fn main() -> ExitCode {
    match parse_args() {
        Ok(Parsed::Help) => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Ok(Parsed::Run(options)) => match run(options) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("error: {error}");
                ExitCode::from(1)
            }
        },
        Err(error) => {
            eprintln!("error: {error}\n\n{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn parse_args() -> Result<Parsed, String> {
    let args = env::args_os()
        .skip(1)
        .map(|value| {
            value
                .into_string()
                .map_err(|_| "arguments must be valid UTF-8".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;

    if matches!(args.as_slice(), [flag] if flag == "--help" || flag == "-h") {
        return Ok(Parsed::Help);
    }
    if let [venue, flag] = args.as_slice() {
        if flag == "--help" || flag == "-h" {
            Venue::parse(venue)?;
            return Ok(Parsed::Help);
        }
    }
    let Some(venue_arg) = args.first() else {
        return Err("missing venue".to_owned());
    };
    if venue_arg.starts_with('-') {
        return Err(format!("expected venue before option `{venue_arg}`"));
    }
    let venue = Venue::parse(venue_arg)?;

    let mut journal = None;
    let mut archive = None;
    let mut cursor_dir = None;
    let mut batch_size = None;
    let mut compression_level = None;
    let mut row_group_size = None;
    let mut stream = None;
    let mut metrics_file = None;
    let mut index = 1;
    while index < args.len() {
        let flag = &args[index];
        let slot_already_set = match flag.as_str() {
            "--journal" => journal.is_some(),
            "--archive" => archive.is_some(),
            "--cursor-dir" => cursor_dir.is_some(),
            "--batch-size" => batch_size.is_some(),
            "--compression-level" => compression_level.is_some(),
            "--row-group-size" => row_group_size.is_some(),
            "--stream" => stream.is_some(),
            "--metrics-file" => metrics_file.is_some(),
            _ => return Err(format!("unknown argument `{flag}`")),
        };
        if slot_already_set {
            return Err(format!("duplicate argument `{flag}`"));
        }
        let value = args
            .get(index + 1)
            .ok_or_else(|| format!("missing value for `{flag}`"))?;
        if value.starts_with("--") {
            return Err(format!("missing value for `{flag}`"));
        }
        match flag.as_str() {
            "--journal" => journal = Some(parse_path(flag, value)?),
            "--archive" => archive = Some(parse_path(flag, value)?),
            "--cursor-dir" => cursor_dir = Some(parse_path(flag, value)?),
            "--batch-size" => batch_size = Some(parse_positive_usize(flag, value)?),
            "--compression-level" => {
                let level = value.parse::<i32>().map_err(|_| {
                    format!("invalid value `{value}` for `{flag}`; expected an integer")
                })?;
                ZstdLevel::try_new(level)
                    .map_err(|error| format!("invalid value `{value}` for `{flag}`: {error}"))?;
                compression_level = Some(level);
            }
            "--row-group-size" => row_group_size = Some(parse_positive_usize(flag, value)?),
            "--stream" => {
                if value.is_empty() {
                    return Err("`--stream` must not be empty".to_owned());
                }
                stream = Some(value.clone());
            }
            "--metrics-file" => metrics_file = Some(parse_path(flag, value)?),
            _ => unreachable!(),
        }
        index += 2;
    }

    let journal = journal.ok_or_else(|| "missing required argument `--journal`".to_owned())?;
    let archive = archive.ok_or_else(|| "missing required argument `--archive`".to_owned())?;
    let cursor_dir =
        cursor_dir.ok_or_else(|| "missing required argument `--cursor-dir`".to_owned())?;

    match venue {
        Venue::Hip3 => {
            if let Some(name) = stream.as_deref() {
                parse_hip3_stream(name)?;
            }
        }
        Venue::Deribit => {
            if let Some(name) = stream.as_deref() {
                parse_deribit_stream(name)?;
            }
        }
        Venue::Kraken | Venue::Okx | Venue::Binance | Venue::Bybit | Venue::Lighter
            if stream.is_some() =>
        {
            return Err(format!(
                "`--stream` is not valid for {}; it is supported only for hip3 and deribit",
                venue.name()
            ));
        }
        Venue::Kraken | Venue::Okx | Venue::Binance | Venue::Bybit | Venue::Lighter => {}
    }

    Ok(Parsed::Run(Options {
        venue,
        journal,
        archive,
        cursor_dir,
        batch_size: batch_size.unwrap_or(DEFAULT_BATCH_SIZE),
        compression_level: compression_level.unwrap_or(DEFAULT_COMPRESSION_LEVEL),
        row_group_size: row_group_size.unwrap_or(DEFAULT_ROW_GROUP_SIZE),
        stream,
        metrics_file,
    }))
}

fn parse_positive_usize(flag: &str, value: &str) -> Result<usize, String> {
    let parsed = value.parse::<usize>().map_err(|_| {
        format!("invalid value `{value}` for `{flag}`; expected a positive integer")
    })?;
    if parsed == 0 {
        return Err(format!(
            "invalid value `0` for `{flag}`; must be greater than zero"
        ));
    }
    Ok(parsed)
}

fn parse_path(flag: &str, value: &str) -> Result<PathBuf, String> {
    if value.is_empty() {
        return Err(format!("value for `{flag}` must not be empty"));
    }
    Ok(PathBuf::from(value))
}

fn run(options: Options) -> Result<(), String> {
    let invocation_started = SystemTime::now();
    validate_journal_path(&options)?;
    let plan = capture_tail_plan(&options)?;
    let inventory = InventoryStore::new(&options.archive);
    let inventory_before = options
        .metrics_file
        .as_ref()
        .map(|_| {
            inventory
                .load()
                .map_err(|error| format!("could not load pre-run archive inventory: {error}"))
        })
        .transpose()?;

    fs::create_dir_all(&options.cursor_dir).map_err(|error| {
        format!(
            "could not create cursor directory {:?}: {error}",
            options.cursor_dir
        )
    })?;
    let archive = ParquetArchive::new(
        &options.archive,
        ArchiveConfig {
            compression_level: options.compression_level,
            max_row_group_size: options.row_group_size,
        },
    );

    match &plan {
        TailPlan::Hip3(boundaries) => {
            for &(source, boundary) in boundaries {
                drain_hip3(&options, &archive, source, boundary)?;
            }
        }
        TailPlan::Deribit(boundaries) => {
            for &(source, boundary) in boundaries {
                drain_deribit(&options, &archive, source, boundary)?;
            }
        }
        TailPlan::Kraken(boundary) => drain_kraken(&options, &archive, *boundary)?,
        TailPlan::Okx(boundary) => drain_okx(&options, &archive, *boundary)?,
        TailPlan::Binance(boundary) => drain_binance(&options, &archive, *boundary)?,
        TailPlan::Bybit(boundary) => drain_bybit(&options, &archive, *boundary)?,
        TailPlan::Lighter(boundary) => drain_lighter(&options, &archive, *boundary)?,
    }

    if let (Some(metrics_file), Some(inventory_before)) =
        (options.metrics_file.as_ref(), inventory_before.as_ref())
    {
        let inventory_after = inventory
            .load()
            .map_err(|error| format!("could not load post-run archive inventory: {error}"))?;
        let sources = fresh_source_metrics(&options, &plan)?;
        let success_time = SystemTime::now();
        let success_timestamp_ms = epoch_millis(success_time)?;
        let (new_rows, new_physical_bytes) =
            newly_published_totals(inventory_before, &inventory_after, &plan)?;
        let run = RunMetrics {
            venue: options.venue.name().to_owned(),
            rows: new_rows,
            new_physical_bytes,
            duration_seconds: success_time
                .duration_since(invocation_started)
                .map_err(|error| {
                    format!("system clock moved backwards during archive run: {error}")
                })?
                .as_secs_f64(),
            success_timestamp_seconds: success_timestamp_ms as f64 / 1_000.0,
            sources,
        };
        let text = render_run_prometheus(&run);
        write_prometheus_atomic(metrics_file, &text)
            .map_err(|error| format!("could not write metrics file {metrics_file:?}: {error}"))?;
    }
    Ok(())
}

fn newly_published_totals(
    before: &InventoryState,
    after: &InventoryState,
    plan: &TailPlan,
) -> Result<(u64, u64), String> {
    after
        .local_parts
        .iter()
        .filter(|(path, publication)| {
            !before.local_parts.contains_key(*path)
                && plan_contains_source(plan, &publication.part.source)
        })
        .try_fold((0_u64, 0_u64), |(rows, bytes), (_, publication)| {
            let rows = rows
                .checked_add(publication.part.rows)
                .ok_or_else(|| "newly published row total overflowed".to_owned())?;
            let bytes = bytes
                .checked_add(publication.part.bytes)
                .ok_or_else(|| "newly published physical byte total overflowed".to_owned())?;
            Ok((rows, bytes))
        })
}

fn plan_contains_source(plan: &TailPlan, source_name: &str) -> bool {
    match plan {
        TailPlan::Hip3(boundaries) => source_name.strip_prefix("hip3:").is_some_and(|name| {
            boundaries
                .iter()
                .any(|(source, _)| source.stream_name() == name)
        }),
        TailPlan::Deribit(boundaries) => source_name.strip_prefix("deribit:").is_some_and(|name| {
            boundaries
                .iter()
                .any(|(source, _)| source.stream_name() == name)
        }),
        TailPlan::Kraken(_) => source_name == "kraken:journal",
        TailPlan::Okx(_) => source_name == "okx:journal",
        TailPlan::Binance(_) => source_name == "binance:journal",
        TailPlan::Bybit(_) => source_name == "bybit:journal",
        TailPlan::Lighter(_) => source_name == "lighter:journal",
    }
}

fn epoch_millis(time: SystemTime) -> Result<u64, String> {
    u64::try_from(
        time.duration_since(UNIX_EPOCH)
            .map_err(|error| format!("system clock is before the Unix epoch: {error}"))?
            .as_millis(),
    )
    .map_err(|_| "current epoch millisecond timestamp does not fit in u64".to_owned())
}

fn fresh_source_metrics(
    options: &Options,
    plan: &TailPlan,
) -> Result<Vec<SourceRunMetrics>, String> {
    match plan {
        TailPlan::Hip3(boundaries) => boundaries
            .iter()
            .map(|(source, _)| {
                let canonical = source.stream_name();
                let tail = feed_parquet::hip3::snapshot_tail(&options.journal, *source)
                    .map_err(|error| format!("hip3:{canonical}: {error}"))?;
                let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "hip3", canonical))
                    .load(ArchiveCursor::default())
                    .map_err(|error| format!("hip3:{canonical}: {error}"))?;
                let cursor_lag_bytes = feed_parquet::hip3::journal_byte_distance(
                    &options.journal,
                    *source,
                    cursor,
                    tail,
                )
                .map_err(|error| format!("hip3:{canonical}: {error}"))?;
                Ok(SourceRunMetrics {
                    venue: "hip3".to_owned(),
                    source: canonical.to_owned(),
                    cursor_lag_bytes,
                })
            })
            .collect(),
        TailPlan::Deribit(boundaries) => boundaries
            .iter()
            .map(|(source, _)| {
                let canonical = source.stream_name();
                let tail = feed_parquet::deribit::snapshot_tail(&options.journal, *source)
                    .map_err(|error| format!("deribit:{canonical}: {error}"))?;
                let cursor =
                    CursorStore::new(cursor_path(&options.cursor_dir, "deribit", canonical))
                        .load(ArchiveCursor::default())
                        .map_err(|error| format!("deribit:{canonical}: {error}"))?;
                let cursor_lag_bytes = feed_parquet::deribit::journal_byte_distance(
                    &options.journal,
                    *source,
                    cursor,
                    tail,
                )
                .map_err(|error| format!("deribit:{canonical}: {error}"))?;
                Ok(SourceRunMetrics {
                    venue: "deribit".to_owned(),
                    source: canonical.to_owned(),
                    cursor_lag_bytes,
                })
            })
            .collect(),
        TailPlan::Kraken(_) => {
            let default = ArchiveCursor {
                day: Some(0),
                offset: 0,
            };
            let tail = feed_parquet::kraken::snapshot_tail(&options.journal)
                .map_err(|error| format!("kraken:journal: {error}"))?;
            let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "kraken", "journal"))
                .load(default)
                .map_err(|error| format!("kraken:journal: {error}"))?;
            let cursor_lag_bytes = feed_parquet::kraken::journal_byte_distance(cursor, tail)
                .map_err(|error| format!("kraken:journal: {error}"))?;
            Ok(vec![SourceRunMetrics {
                venue: "kraken".to_owned(),
                source: "journal".to_owned(),
                cursor_lag_bytes,
            }])
        }
        TailPlan::Okx(_) => {
            let default = ArchiveCursor {
                day: Some(0),
                offset: 0,
            };
            let tail = feed_parquet::okx::snapshot_tail(&options.journal)
                .map_err(|error| format!("okx:journal: {error}"))?;
            let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "okx", "journal"))
                .load(default)
                .map_err(|error| format!("okx:journal: {error}"))?;
            let cursor_lag_bytes = feed_parquet::okx::journal_byte_distance(cursor, tail)
                .map_err(|error| format!("okx:journal: {error}"))?;
            Ok(vec![SourceRunMetrics {
                venue: "okx".to_owned(),
                source: "journal".to_owned(),
                cursor_lag_bytes,
            }])
        }
        TailPlan::Binance(_) => {
            let default = ArchiveCursor {
                day: Some(0),
                offset: 0,
            };
            let tail = feed_parquet::binance::snapshot_tail(&options.journal)
                .map_err(|error| format!("binance:journal: {error}"))?;
            let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "binance", "journal"))
                .load(default)
                .map_err(|error| format!("binance:journal: {error}"))?;
            let cursor_lag_bytes = feed_parquet::binance::journal_byte_distance(cursor, tail)
                .map_err(|error| format!("binance:journal: {error}"))?;
            Ok(vec![SourceRunMetrics {
                venue: "binance".to_owned(),
                source: "journal".to_owned(),
                cursor_lag_bytes,
            }])
        }
        TailPlan::Bybit(_) => {
            let default = ArchiveCursor {
                day: Some(0),
                offset: 0,
            };
            let tail = feed_parquet::bybit::snapshot_tail(&options.journal)
                .map_err(|error| format!("bybit:journal: {error}"))?;
            let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "bybit", "journal"))
                .load(default)
                .map_err(|error| format!("bybit:journal: {error}"))?;
            let cursor_lag_bytes = feed_parquet::bybit::journal_byte_distance(cursor, tail)
                .map_err(|error| format!("bybit:journal: {error}"))?;
            Ok(vec![SourceRunMetrics {
                venue: "bybit".to_owned(),
                source: "journal".to_owned(),
                cursor_lag_bytes,
            }])
        }
        TailPlan::Lighter(_) => {
            let default = ArchiveCursor {
                day: Some(0),
                offset: 0,
            };
            let tail = feed_parquet::lighter::snapshot_tail(&options.journal)
                .map_err(|error| format!("lighter:journal: {error}"))?;
            let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "lighter", "journal"))
                .load(default)
                .map_err(|error| format!("lighter:journal: {error}"))?;
            let cursor_lag_bytes = feed_parquet::lighter::journal_byte_distance(cursor, tail)
                .map_err(|error| format!("lighter:journal: {error}"))?;
            Ok(vec![SourceRunMetrics {
                venue: "lighter".to_owned(),
                source: "journal".to_owned(),
                cursor_lag_bytes,
            }])
        }
    }
}

fn validate_journal_path(options: &Options) -> Result<(), String> {
    let metadata = fs::metadata(&options.journal).map_err(|error| {
        format!(
            "could not access {} journal path {:?}: {error}",
            options.venue.name(),
            options.journal
        )
    })?;
    let expected = match options.venue {
        Venue::Hip3 | Venue::Deribit if metadata.is_dir() => return Ok(()),
        Venue::Kraken | Venue::Okx | Venue::Binance | Venue::Bybit | Venue::Lighter
            if metadata.is_file() =>
        {
            return Ok(())
        }
        Venue::Hip3 | Venue::Deribit => "a directory",
        Venue::Kraken | Venue::Okx | Venue::Binance | Venue::Bybit | Venue::Lighter => {
            "a regular file"
        }
    };
    Err(format!(
        "{} journal path {:?} must be {expected}",
        options.venue.name(),
        options.journal
    ))
}

fn capture_tail_plan(options: &Options) -> Result<TailPlan, String> {
    match options.venue {
        Venue::Hip3 => {
            let sources = if let Some(name) = options.stream.as_deref() {
                vec![parse_hip3_stream(name)?]
            } else {
                Hip3Source::ALL.into_iter().collect()
            };
            let mut boundaries = Vec::with_capacity(sources.len());
            for source in sources {
                let canonical = source.stream_name();
                let boundary = feed_parquet::hip3::snapshot_tail(&options.journal, source)
                    .map_err(|error| format!("hip3:{canonical}: {error}"))?;
                boundaries.push((source, boundary));
            }
            Ok(TailPlan::Hip3(boundaries))
        }
        Venue::Deribit => {
            let sources = if let Some(name) = options.stream.as_deref() {
                vec![parse_deribit_stream(name)?]
            } else {
                DeribitSource::ALL.into_iter().collect()
            };
            let mut boundaries = Vec::with_capacity(sources.len());
            for source in sources {
                let canonical = source.stream_name();
                let boundary = feed_parquet::deribit::snapshot_tail(&options.journal, source)
                    .map_err(|error| format!("deribit:{canonical}: {error}"))?;
                boundaries.push((source, boundary));
            }
            Ok(TailPlan::Deribit(boundaries))
        }
        Venue::Kraken => feed_parquet::kraken::snapshot_tail(&options.journal)
            .map(TailPlan::Kraken)
            .map_err(|error| format!("kraken:journal: {error}")),
        Venue::Okx => feed_parquet::okx::snapshot_tail(&options.journal)
            .map(TailPlan::Okx)
            .map_err(|error| format!("okx:journal: {error}")),
        Venue::Binance => feed_parquet::binance::snapshot_tail(&options.journal)
            .map(TailPlan::Binance)
            .map_err(|error| format!("binance:journal: {error}")),
        Venue::Bybit => feed_parquet::bybit::snapshot_tail(&options.journal)
            .map(TailPlan::Bybit)
            .map_err(|error| format!("bybit:journal: {error}")),
        Venue::Lighter => feed_parquet::lighter::snapshot_tail(&options.journal)
            .map(TailPlan::Lighter)
            .map_err(|error| format!("lighter:journal: {error}")),
    }
}

fn drain_hip3(
    options: &Options,
    archive: &ParquetArchive,
    source: Hip3Source,
    boundary: ArchiveCursor,
) -> Result<(), String> {
    let canonical = source.stream_name();
    let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "hip3", canonical));
    let mut total = 0usize;
    loop {
        let durable = cursor
            .load(ArchiveCursor::default())
            .map_err(|error| format!("hip3:{canonical}: {error}"))?;
        if cursor_at_or_beyond(durable, boundary) {
            break;
        }
        let rows = feed_parquet::hip3::archive_batch_until(
            &options.journal,
            source,
            archive,
            &cursor,
            options.batch_size,
            boundary,
        )
        .map_err(|error| format!("hip3:{canonical}: {error}"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| format!("hip3:{canonical}: committed row total overflowed"))?;
        if rows == 0 {
            break;
        }
    }
    println!("hip3:{canonical} committed {total} rows");
    Ok(())
}

fn drain_deribit(
    options: &Options,
    archive: &ParquetArchive,
    source: DeribitSource,
    boundary: ArchiveCursor,
) -> Result<(), String> {
    let canonical = source.stream_name();
    let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "deribit", canonical));
    let mut total = 0usize;
    loop {
        let durable = cursor
            .load(ArchiveCursor::default())
            .map_err(|error| format!("deribit:{canonical}: {error}"))?;
        if cursor_at_or_beyond(durable, boundary) {
            break;
        }
        let rows = feed_parquet::deribit::archive_batch_until(
            &options.journal,
            source,
            archive,
            &cursor,
            options.batch_size,
            boundary,
        )
        .map_err(|error| format!("deribit:{canonical}: {error}"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| format!("deribit:{canonical}: committed row total overflowed"))?;
        if rows == 0 {
            break;
        }
    }
    println!("deribit:{canonical} committed {total} rows");
    Ok(())
}

fn drain_kraken(
    options: &Options,
    archive: &ParquetArchive,
    boundary: ArchiveCursor,
) -> Result<(), String> {
    let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "kraken", "journal"));
    let default = ArchiveCursor {
        day: Some(0),
        offset: 0,
    };
    let mut total = 0usize;
    loop {
        let durable = cursor
            .load(default)
            .map_err(|error| format!("kraken:journal: {error}"))?;
        if cursor_at_or_beyond(durable, boundary) {
            break;
        }
        let rows = feed_parquet::kraken::archive_batch_until(
            &options.journal,
            archive,
            &cursor,
            options.batch_size,
            boundary,
        )
        .map_err(|error| format!("kraken:journal: {error}"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| "kraken:journal: committed row total overflowed".to_owned())?;
        if rows == 0 {
            break;
        }
    }
    println!("kraken:journal committed {total} rows");
    Ok(())
}

fn drain_okx(
    options: &Options,
    archive: &ParquetArchive,
    boundary: ArchiveCursor,
) -> Result<(), String> {
    let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "okx", "journal"));
    let default = ArchiveCursor {
        day: Some(0),
        offset: 0,
    };
    let mut total = 0usize;
    loop {
        let durable = cursor
            .load(default)
            .map_err(|error| format!("okx:journal: {error}"))?;
        if cursor_at_or_beyond(durable, boundary) {
            break;
        }
        let rows = feed_parquet::okx::archive_batch_until(
            &options.journal,
            archive,
            &cursor,
            options.batch_size,
            boundary,
        )
        .map_err(|error| format!("okx:journal: {error}"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| "okx:journal: committed row total overflowed".to_owned())?;
        if rows == 0 {
            break;
        }
    }
    println!("okx:journal committed {total} rows");
    Ok(())
}
fn drain_binance(
    options: &Options,
    archive: &ParquetArchive,
    boundary: ArchiveCursor,
) -> Result<(), String> {
    let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "binance", "journal"));
    let default = ArchiveCursor {
        day: Some(0),
        offset: 0,
    };
    let mut total = 0usize;
    loop {
        let durable = cursor
            .load(default)
            .map_err(|error| format!("binance:journal: {error}"))?;
        if cursor_at_or_beyond(durable, boundary) {
            break;
        }
        let rows = feed_parquet::binance::archive_batch_until(
            &options.journal,
            archive,
            &cursor,
            options.batch_size,
            boundary,
        )
        .map_err(|error| format!("binance:journal: {error}"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| "binance:journal: committed row total overflowed".to_owned())?;
        if rows == 0 {
            break;
        }
    }
    println!("binance:journal committed {total} rows");
    Ok(())
}

fn drain_bybit(
    options: &Options,
    archive: &ParquetArchive,
    boundary: ArchiveCursor,
) -> Result<(), String> {
    let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "bybit", "journal"));
    let default = ArchiveCursor {
        day: Some(0),
        offset: 0,
    };
    let mut total = 0usize;
    loop {
        let durable = cursor
            .load(default)
            .map_err(|error| format!("bybit:journal: {error}"))?;
        if cursor_at_or_beyond(durable, boundary) {
            break;
        }
        let rows = feed_parquet::bybit::archive_batch_until(
            &options.journal,
            archive,
            &cursor,
            options.batch_size,
            boundary,
        )
        .map_err(|error| format!("bybit:journal: {error}"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| "bybit:journal: committed row total overflowed".to_owned())?;
        if rows == 0 {
            break;
        }
    }
    println!("bybit:journal committed {total} rows");
    Ok(())
}

fn drain_lighter(
    options: &Options,
    archive: &ParquetArchive,
    boundary: ArchiveCursor,
) -> Result<(), String> {
    let cursor = CursorStore::new(cursor_path(&options.cursor_dir, "lighter", "journal"));
    let default = ArchiveCursor {
        day: Some(0),
        offset: 0,
    };
    let mut total = 0usize;
    loop {
        let durable = cursor
            .load(default)
            .map_err(|error| format!("lighter:journal: {error}"))?;
        if cursor_at_or_beyond(durable, boundary) {
            break;
        }
        let rows = feed_parquet::lighter::archive_batch_until(
            &options.journal,
            archive,
            &cursor,
            options.batch_size,
            boundary,
        )
        .map_err(|error| format!("lighter:journal: {error}"))?;
        total = total
            .checked_add(rows)
            .ok_or_else(|| "lighter:journal: committed row total overflowed".to_owned())?;
        if rows == 0 {
            break;
        }
    }
    println!("lighter:journal committed {total} rows");
    Ok(())
}


fn cursor_at_or_beyond(cursor: ArchiveCursor, boundary: ArchiveCursor) -> bool {
    match (cursor.day, boundary.day) {
        (Some(cursor_day), Some(boundary_day)) => {
            cursor_day > boundary_day
                || (cursor_day == boundary_day && cursor.offset >= boundary.offset)
        }
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => cursor.offset >= boundary.offset,
    }
}

fn cursor_path(root: &Path, venue: &str, canonical_stream: &str) -> PathBuf {
    debug_assert!([venue, canonical_stream]
        .iter()
        .all(|component| !component.is_empty()
            && component
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte == b'-')));
    root.join(format!("{venue}--{canonical_stream}.cursor.json"))
}

fn parse_hip3_stream(value: &str) -> Result<Hip3Source, String> {
    match value {
        "symbols" | "feed-symbols" => Ok(Hip3Source::Symbols),
        "mids" | "feed-mids" => Ok(Hip3Source::Mids),
        "contexts" | "feed-contexts" => Ok(Hip3Source::Contexts),
        "books" | "feed-books" => Ok(Hip3Source::Books),
        "trades" | "feed-trades" => Ok(Hip3Source::Trades),
        "status" | "feed-status" => Ok(Hip3Source::Status),
        _ => Err(format!(
            "unknown HIP3 stream `{value}`; expected symbols, mids, contexts, books, trades, or status (logical or feed-* name)"
        )),
    }
}

fn parse_deribit_stream(value: &str) -> Result<DeribitSource, String> {
    match value {
        "symbols" | "feed-symbols" => Ok(DeribitSource::Symbols),
        "mids" | "feed-mids" => Ok(DeribitSource::Mids),
        "contexts" | "feed-contexts" => Ok(DeribitSource::Contexts),
        "books" | "feed-books" => Ok(DeribitSource::Books),
        "trades" | "feed-trades" => Ok(DeribitSource::Trades),
        "volatility" | "feed-volatility" => Ok(DeribitSource::VolatilityIndex),
        "price-index" | "feed-price-index" => Ok(DeribitSource::PriceIndex),
        "estimated-expiration" | "feed-estimated-expiration" => {
            Ok(DeribitSource::EstimatedExpirationPrice)
        }
        "perpetual" | "feed-perpetual" => Ok(DeribitSource::Perpetual),
        "instrument-state" | "feed-instrument-state" => Ok(DeribitSource::InstrumentState),
        "status" | "feed-status" => Ok(DeribitSource::Status),
        _ => Err(format!(
            "unknown Deribit stream `{value}`; expected symbols, mids, contexts, books, trades, volatility, price-index, estimated-expiration, perpetual, instrument-state, or status (logical or feed-* name)"
        )),
    }
}
