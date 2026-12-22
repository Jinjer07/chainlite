//! `chainlite` — sync, query and inspect ChainLite databases from the shell.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use chainlite::{
    Address, Aggregate, AggregateRow, ChainLite, CompactMode, DynSolValue, Event, Finality,
    Notification, Period, Query, value_json,
};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};

#[derive(Parser)]
#[command(version, about = "Embedded EVM event indexer — command-line tool")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Sync events into a database file and print new ones (runs until Ctrl-C).
    Sync {
        /// Database file.
        #[arg(long)]
        db: PathBuf,
        /// RPC URL; repeat for fallbacks.
        #[arg(long, required = true)]
        rpc: Vec<String>,
        /// `ADDRESS=SIGNATURE`, e.g.
        /// `0xA0b8…eB48=event Transfer(address indexed from, address indexed to, uint256 value)`.
        /// Repeatable.
        #[arg(long, required = true)]
        watch: Vec<String>,
        /// First block for a new database (default: current head).
        #[arg(long)]
        from_block: Option<u64>,
        /// `latest`, `finalized` or a number of confirmations.
        #[arg(long, default_value = "latest")]
        finality: String,
        /// Exit once caught up instead of following the head.
        #[arg(long)]
        once: bool,
        /// Compact the file in the background at this interval, without stopping the sync,
        /// e.g. `30m`, `6h`, `1d`. Off by default.
        #[arg(long, value_parser = parse_interval)]
        compact_every: Option<std::time::Duration>,
        /// Verify every block against headers from this trusted node, e.g. a local Helios
        /// light client at `http://127.0.0.1:8545`. The `--rpc` node must support
        /// `eth_getBlockReceipts`. Repeatable for fallbacks.
        #[arg(long = "verify-rpc")]
        verify_rpc: Vec<String>,
        /// Learn about new blocks from this WebSocket URL (`wss://…`, `eth_subscribe`)
        /// instead of polling `--rpc`: events arrive as soon as their block does.
        /// Repeatable for fallbacks.
        #[arg(long)]
        ws: Vec<String>,
        /// For `--watch` entries new to an existing file: download their history from this
        /// block instead of from the file's first block. It loads in the background.
        #[arg(long)]
        new_from: Option<u64>,
        /// Allow leaving out contracts or events the file holds: their events are deleted.
        #[arg(long)]
        drop_unwatched: bool,
        /// Keep token balances from this ERC-20-style event (`from`, `to`, `value`), e.g.
        /// `Transfer`. Read them with `chainlite balances`.
        #[arg(long)]
        balances: Option<String>,
        /// Keep a sum: `NAME=EVENT.FIELD` or `NAME=EVENT.FIELD by GROUP`, e.g.
        /// `sent=Transfer.value by from`. Add `per hour` or `per day` (UTC) for a row per
        /// period: `volume=Transfer.value per day`. Repeatable.
        #[arg(long)]
        sum: Vec<String>,
        /// Keep a count: `NAME=EVENT` or `NAME=EVENT by GROUP`, e.g. `transfers=Transfer`,
        /// also with `per hour` or `per day`. Repeatable.
        ///
        /// Aggregates are part of the configuration: one added to an existing file is
        /// computed from its events, one left out is deleted.
        #[arg(long)]
        count: Vec<String>,
    },
    /// Token balances kept with `sync --balances` (no network access).
    Balances {
        /// Database file.
        #[arg(long)]
        db: PathBuf,
        /// Token contract.
        #[arg(long)]
        token: Address,
        /// Print one holder's balance instead of the largest holders.
        #[arg(long)]
        holder: Option<Address>,
        /// Number of holders to print.
        #[arg(long, default_value_t = 20)]
        top: usize,
        /// With `--holder`: the balance at the end of this block instead of now.
        #[arg(long, requires = "holder")]
        at_block: Option<u64>,
    },
    /// Rows of an aggregate kept with `sync --sum` or `--count` (no network access).
    Aggregate {
        /// Database file.
        #[arg(long)]
        db: PathBuf,
        /// Aggregate name; lists the aggregates if omitted.
        name: Option<String>,
        /// Only this contract.
        #[arg(long)]
        contract: Option<Address>,
        /// Print only the row of this group key (an address or a number); its row in every
        /// period for an aggregate per hour or day.
        #[arg(long)]
        key: Option<String>,
        /// Only hours or days from this time on: `2026-12-22`, `2026-12-22T15:00` (UTC) or Unix
        /// seconds. For an aggregate per hour or day.
        #[arg(long, value_parser = parse_time, conflicts_with = "at_block")]
        since: Option<u64>,
        /// Only hours or days that start before this time, written as for `--since`.
        #[arg(long, value_parser = parse_time, conflicts_with = "at_block")]
        until: Option<u64>,
        /// With `--key` and `--contract`: the row at the end of this block instead of now.
        #[arg(long, requires_all = ["key", "contract"])]
        at_block: Option<u64>,
        /// Print the N rows with the largest sums (or counts, with `--by-count`).
        #[arg(long)]
        top: Option<usize>,
        /// Order `--top` by number of events.
        #[arg(long)]
        by_count: bool,
        /// Print CSV instead of text.
        #[arg(long)]
        csv: bool,
        /// Write a Parquet file instead (for DuckDB, pandas, …), replacing it if it exists.
        /// Sums are decimal text.
        #[arg(long, value_name = "FILE", conflicts_with = "csv")]
        parquet: Option<PathBuf>,
    },
    /// Query stored events (no network access).
    Query {
        /// Database file.
        #[arg(long)]
        db: PathBuf,
        /// Event name; all events if omitted.
        #[arg(long)]
        event: Option<String>,
        /// `FIELD=VALUE` filter; repeatable.
        #[arg(long = "where")]
        filters: Vec<String>,
        /// Only this contract.
        #[arg(long)]
        contract: Option<Address>,
        /// First block (inclusive).
        #[arg(long)]
        from: Option<u64>,
        /// Last block (inclusive).
        #[arg(long)]
        to: Option<u64>,
        /// Maximum number of events.
        #[arg(long)]
        limit: Option<usize>,
        /// Newest first.
        #[arg(long)]
        newest: bool,
        /// Print CSV instead of text.
        #[arg(long)]
        csv: bool,
        /// Print one JSON object per line instead of text; integers are strings.
        #[arg(long, conflicts_with = "csv")]
        json: bool,
        /// Write a Parquet file instead (for DuckDB, pandas, …), replacing it if it exists.
        /// Integers above 64 bits are decimal text.
        #[arg(long, value_name = "FILE", conflicts_with_all = ["csv", "json"])]
        parquet: Option<PathBuf>,
    },
    /// Show counters of a database.
    Stats {
        /// Database file.
        #[arg(long)]
        db: PathBuf,
    },
    /// Shrink a database file in place. Stop `chainlite sync` on it first.
    Compact {
        /// Database file.
        #[arg(long)]
        db: PathBuf,
        /// Faster, less thorough: only truncate free space at the end of the file.
        #[arg(long)]
        quick: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "chainlite=info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match cli.cmd {
        Cmd::Sync {
            db,
            rpc,
            watch,
            from_block,
            finality,
            once,
            compact_every,
            verify_rpc,
            ws,
            new_from,
            drop_unwatched,
            balances,
            sum,
            count,
        } => {
            let mut b = ChainLite::open(db).finality(parse_finality(&finality)?);
            for url in rpc {
                b = b.rpc(url);
            }
            for w in watch {
                let (addr, sig) = w
                    .split_once('=')
                    .ok_or("--watch expects ADDRESS=SIGNATURE")?;
                b = match new_from {
                    Some(n) => b.watch_from(addr.trim().parse()?, [sig.trim()], n),
                    None => b.watch(addr.trim().parse()?, [sig.trim()]),
                };
            }
            if drop_unwatched {
                b = b.drop_unwatched();
            }
            if let Some(event) = balances {
                b = b.aggregate(Aggregate::balances(event.trim()));
            }
            for spec in sum {
                b = b.aggregate(parse_aggregate(&spec, true)?);
            }
            for spec in count {
                b = b.aggregate(parse_aggregate(&spec, false)?);
            }
            if let Some(n) = from_block {
                b = b.from_block(n);
            }
            if let Some(every) = compact_every {
                b = b.compact_every(every, CompactMode::Full);
            }
            for url in verify_rpc {
                b = b.verify(url);
            }
            for url in ws {
                b = b.ws(url);
            }
            let db = b.start().await?;
            let mut sub = db.subscribe_all();
            if once {
                let st = db.wait_synced().await?;
                db.wait_backfilled().await?;
                println!("synced up to block {}", st.next_block.saturating_sub(1));
                return Ok(());
            }
            loop {
                tokio::select! {
                    n = sub.next() => match n {
                        Some(Notification::New(ev)) => println!("+ {ev}"),
                        Some(Notification::Reverted(ev)) => println!("- {ev}"),
                        None => break,
                    },
                    _ = tokio::signal::ctrl_c() => break,
                }
            }
            db.shutdown().await;
        }
        Cmd::Query {
            db,
            event,
            filters,
            contract,
            from,
            to,
            limit,
            newest,
            csv,
            json,
            parquet,
        } => {
            let path = db;
            let db = ChainLite::open_readonly(&path)?;
            let mut q = match &event {
                Some(name) => db.events(name),
                None => db.all_events(),
            };
            for f in &filters {
                let (field, value) = f.split_once('=').ok_or("--where expects FIELD=VALUE")?;
                q = q.where_eq(field.trim(), value.trim());
            }
            if let Some(c) = contract {
                q = q.contract(c);
            }
            q = q.blocks(from.unwrap_or(0)..=to.unwrap_or(u64::MAX));
            if let Some(n) = limit {
                q = q.limit(n);
            }
            if newest {
                q = q.newest_first();
            }
            if let Some(file) = parquet {
                let n = write_file(&path, &file, |out| Ok(q.write_parquet(out)?))?;
                eprintln!("{n} event(s)");
                return Ok(());
            }
            let format = match (csv, json) {
                (true, _) => Format::Csv(q.field_names()?),
                (_, true) => Format::Json,
                _ => Format::Text,
            };
            let mut out = std::io::BufWriter::new(std::io::stdout().lock());
            match write_events(q, &format, &mut out) {
                Ok(n) => {
                    if matches!(format, Format::Text) {
                        eprintln!("{n} event(s)");
                    }
                }
                // The reader has seen enough, e.g. `| head`.
                Err(e) if is_broken_pipe(&*e) => {}
                Err(e) => return Err(e),
            }
        }
        Cmd::Balances {
            db,
            token,
            holder,
            top,
            at_block,
        } => {
            let db = ChainLite::open_readonly(db)?;
            match holder {
                Some(h) => match at_block {
                    Some(b) => println!("{}", db.balance_at(token, h, b)?),
                    None => println!("{}", db.balance(token, h)?),
                },
                None => {
                    for r in db.aggregate("balances").contract(token).top(top)? {
                        println!("{} {}", r.key_address(), r.sum);
                    }
                }
            }
        }
        Cmd::Aggregate {
            db,
            name,
            contract,
            key,
            since,
            until,
            at_block,
            top,
            by_count,
            csv,
            parquet,
        } => {
            let path = db;
            let db = ChainLite::open_readonly(&path)?;
            let Some(name) = name else {
                for a in db.aggregates() {
                    println!("{}", a.name());
                }
                return Ok(());
            };
            let mut q = db.aggregate(&name);
            if let Some(c) = contract {
                q = q.contract(c);
            }
            if since.is_some() || until.is_some() {
                q = q.time(since.unwrap_or(0)..until.unwrap_or(u64::MAX));
            }
            let defs = db.aggregates();
            let period = defs
                .iter()
                .find(|a| a.name() == name)
                .and_then(Aggregate::period);
            let rows = match (key, top) {
                (Some(k), _) if period.is_some() && at_block.is_none() => q.series(k.as_str())?,
                (Some(k), _) => match at_block {
                    Some(b) => q.get_at(k.as_str(), b)?.into_iter().collect(),
                    None => q.get(k.as_str())?.into_iter().collect(),
                },
                (None, Some(n)) if by_count => q.most_frequent(n)?,
                (None, Some(n)) => q.top(n)?,
                (None, None) => q.all()?,
            };
            if let Some(file) = parquet {
                write_file(&path, &file, |out| Ok(q.write_parquet(&rows, out)?))?;
                eprintln!("{} row(s)", rows.len());
                return Ok(());
            }
            print_rows(&rows, q.key_type(), period, csv);
        }
        Cmd::Compact { db, quick } => {
            let mode = if quick {
                CompactMode::Balanced
            } else {
                CompactMode::Full
            };
            let started = std::time::Instant::now();
            let r = ChainLite::compact(&db, mode)?;
            let mib = |b: u64| b as f64 / (1024.0 * 1024.0);
            println!(
                "{:.1} MiB -> {:.1} MiB ({:.0}% smaller) in {:.1?}",
                mib(r.bytes_before),
                mib(r.bytes_after),
                100.0 * (1.0 - r.bytes_after as f64 / r.bytes_before.max(1) as f64),
                started.elapsed()
            );
        }
        Cmd::Stats { db } => {
            let s = ChainLite::open_readonly(db)?.stats()?;
            println!("chain id     {}", s.chain_id);
            println!("events       {}", s.events);
            println!("next block   {}", s.next_block);
            println!("head seen    {}", s.head);
            println!(
                "finalized    {}",
                s.finalized.map_or("-".into(), |f| f.to_string())
            );
            println!(
                "verified     {}",
                s.verified_from
                    .map_or("no".into(), |b| format!("from block {b}"))
            );
            for a in &s.aggregates {
                println!("aggregate    {a}");
            }
            for bf in &s.backfill {
                let contracts: Vec<String> = bf.contracts.iter().map(|a| a.to_string()).collect();
                println!(
                    "loading      history of {}: next block {}, done at {}",
                    contracts.join(", "),
                    bf.next_block,
                    bf.end_block
                );
            }
        }
    }
    Ok(())
}

/// `NAME=EVENT.FIELD [by GROUP] [per PERIOD]` (sum) or `NAME=EVENT [by GROUP] [per PERIOD]`
/// (count).
fn parse_aggregate(spec: &str, sum: bool) -> Result<Aggregate, String> {
    let (name, rest) = spec
        .split_once('=')
        .ok_or_else(|| format!("`{spec}`: expected NAME=EVENT…"))?;
    let (rest, period) = match rest.rsplit_once(" per ") {
        Some((r, p)) => match p.trim() {
            "hour" => (r, Some(Period::Hour)),
            "day" => (r, Some(Period::Day)),
            _ => {
                return Err(format!(
                    "`{spec}`: expected `per hour` or `per day` at the end"
                ));
            }
        },
        None => (rest, None),
    };
    let (what, group) = match rest.split_once(" by ") {
        Some((w, g)) => (w.trim(), Some(g.trim())),
        None => (rest.trim(), None),
    };
    let agg = if sum {
        let (event, field) = what
            .split_once('.')
            .ok_or_else(|| format!("`{spec}`: expected NAME=EVENT.FIELD"))?;
        Aggregate::sum(name.trim(), event.trim(), field.trim())
    } else {
        Aggregate::count(name.trim(), what)
    };
    let agg = match group {
        Some(g) => agg.by(g),
        None => agg,
    };
    Ok(match period {
        Some(p) => agg.per(p),
        None => agg,
    })
}

/// `YYYY-MM-DD`, `YYYY-MM-DDTHH:MM` (UTC) or Unix seconds.
fn parse_time(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let invalid =
        || format!("invalid time `{s}`: use 2026-12-22, 2026-12-22T15:00 or Unix seconds");
    if let Ok(t) = s.parse() {
        return Ok(t);
    }
    let digits = |s: &str, len: usize| -> Option<u64> {
        let all = s.len() == len && s.bytes().all(|b| b.is_ascii_digit());
        all.then(|| s.parse().ok()).flatten()
    };
    let parse = || -> Option<u64> {
        let s = s.strip_suffix('Z').unwrap_or(s);
        let (date, time) = match s.split_once(['T', ' ']) {
            Some((d, t)) => (d, Some(t)),
            None => (s, None),
        };
        let mut parts = date.split('-');
        let year = digits(parts.next()?, 4)?;
        let (month, day) = (digits(parts.next()?, 2)?, digits(parts.next()?, 2)?);
        let secs = match time {
            None => 0,
            Some(t) => {
                let (h, m) = t.split_once(':')?;
                let (h, m) = (digits(h, 2)?, digits(m, 2)?);
                (h < 24 && m < 60).then_some(h * 3600 + m * 60)?
            }
        };
        if parts.next().is_some() || year < 1970 || !(1..=12).contains(&month) || day == 0 {
            return None;
        }
        // Days since 1970-01-01; years start in March, so that a leap day comes last.
        let y = if month <= 2 { year - 1 } else { year };
        let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
        let days = y * 365 + y / 4 - y / 100 + y / 400 + day_of_year - 719_468;
        // Not 31 April and the like.
        (civil(days) == (year, month, day)).then_some(days * 86_400 + secs)
    };
    parse().ok_or_else(invalid)
}

/// Year, month and day of a number of days since 1970-01-01.
fn civil(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let (era, doe) = (z / 146_097, z % 146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = era * 400 + yoe + u64::from(month <= 2);
    (year, month, doy - (153 * mp + 2) / 5 + 1)
}

/// The start of a period: `2026-12-22` for days, `2026-12-22T15:00Z` otherwise.
fn format_period(start: u64, period: Period) -> String {
    let (y, m, d) = civil(start / 86_400);
    match period {
        Period::Day => format!("{y:04}-{m:02}-{d:02}"),
        _ => {
            let min = start % 86_400 / 60;
            format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}Z", min / 60, min % 60)
        }
    }
}

/// A group key, written according to its Solidity type (`None`: no group).
fn format_key(r: &AggregateRow, ty: Option<&str>) -> String {
    match ty {
        None => "-".into(),
        Some("address") => r.key_address().to_string(),
        Some("bool") => (!r.key.is_zero()).to_string(),
        Some(t) if t.starts_with("uint") => chainlite::U256::from_be_bytes(r.key.0).to_string(),
        Some(t) if t.starts_with("int") => chainlite::I256::from_be_bytes(r.key.0).to_string(),
        Some(_) => r.key.to_string(),
    }
}

fn print_rows(rows: &[AggregateRow], key_type: Option<&str>, period: Option<Period>, csv: bool) {
    // A `--count` aggregate: every sum is zero.
    let counts_only = rows.iter().all(|r| r.sum.is_zero());
    if csv {
        let period = if period.is_some() { "period," } else { "" };
        println!("contract,{period}key,count,sum");
    }
    let sep = if csv { "," } else { " " };
    for r in rows {
        let start = r.period_start.zip(period);
        let start = start.map_or(String::new(), |(t, p)| format_period(t, p) + sep);
        let key = format_key(r, key_type);
        if csv {
            println!("{},{start}{key},{},{}", r.contract, r.count, r.sum);
        } else if counts_only {
            println!("{} {start}{key} count={}", r.contract, r.count);
        } else {
            println!(
                "{} {start}{key} count={} sum={}",
                r.contract, r.count, r.sum
            );
        }
    }
    if !csv {
        eprintln!("{} row(s)", rows.len());
    }
}

fn parse_finality(s: &str) -> Result<Finality, String> {
    match s {
        "latest" => Ok(Finality::Latest),
        "finalized" => Ok(Finality::Finalized),
        n => n
            .parse()
            .map(Finality::Confirmations)
            .map_err(|_| format!("invalid finality `{n}`")),
    }
}

fn parse_interval(s: &str) -> Result<std::time::Duration, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (n, unit) = s.split_at(split);
    let n: u64 = n.parse().map_err(|_| format!("invalid interval `{s}`"))?;
    let secs = match unit {
        "" | "s" => n,
        "m" => n * 60,
        "h" => n * 3600,
        "d" => n * 86_400,
        _ => return Err(format!("invalid interval `{s}`: use s, m, h or d")),
    };
    if secs == 0 {
        return Err("the interval must be positive".into());
    }
    Ok(std::time::Duration::from_secs(secs))
}

fn csv_escape(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

enum Format {
    Text,
    /// With the names of the field columns.
    Csv(Vec<String>),
    Json,
}

/// Writes the events as they are read, so the size of the result does not matter.
fn write_events(
    q: Query<'_>,
    format: &Format,
    out: &mut impl Write,
) -> Result<usize, Box<dyn std::error::Error>> {
    if let Format::Csv(fields) = format {
        write!(out, "event,block,log_index,tx_hash,contract")?;
        for f in fields {
            write!(out, ",{}", csv_escape(f))?;
        }
        writeln!(out)?;
    }
    let n = q.for_each(|ev| {
        match format {
            Format::Text => writeln!(out, "{ev}")?,
            Format::Json => writeln!(out, "{}", event_json(&ev))?,
            Format::Csv(fields) => {
                write!(
                    out,
                    "{},{},{},{},{}",
                    ev.name, ev.block_number, ev.log_index, ev.tx_hash, ev.address
                )?;
                for f in fields {
                    let v = ev.get(f).map(format_value).unwrap_or_default();
                    write!(out, ",{}", csv_escape(&v))?;
                }
                writeln!(out)?;
            }
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    out.flush()?;
    Ok(n)
}

fn is_broken_pipe(e: &(dyn std::error::Error + 'static)) -> bool {
    e.downcast_ref::<std::io::Error>()
        .is_some_and(|e| e.kind() == std::io::ErrorKind::BrokenPipe)
}

fn event_json(ev: &Event) -> Value {
    let fields = ev.fields.iter().map(|(n, v)| (n.clone(), value_json(v)));
    json!({
        "event": ev.name,
        "block": ev.block_number,
        "block_hash": ev.block_hash.to_string(),
        "timestamp": ev.block_timestamp,
        "log_index": ev.log_index,
        "tx_hash": ev.tx_hash.to_string(),
        "contract": ev.address.to_string(),
        "fields": fields.collect::<serde_json::Map<_, _>>(),
    })
}

/// Creates `file` with what `write` puts into it, from the database `db`. The file gets its
/// name once it is complete: a failure leaves nothing behind, and an existing file as it was.
fn write_file<T>(
    db: &Path,
    file: &Path,
    write: impl FnOnce(std::io::BufWriter<std::fs::File>) -> Result<T, Box<dyn std::error::Error>>,
) -> Result<T, Box<dyn std::error::Error>> {
    if file
        .canonicalize()
        .is_ok_and(|f| Some(f) == db.canonicalize().ok())
    {
        return Err("the output file is the database itself".into());
    }
    let context = |e: std::io::Error| format!("cannot write {}: {e}", file.display());
    let name = file.file_name().ok_or("the output is not a file name")?;
    let mut part = name.to_os_string();
    part.push(format!(".{}.part", std::process::id()));
    let part = file.with_file_name(part);
    let out = std::fs::File::create_new(&part).map_err(context)?;
    let result = write(std::io::BufWriter::new(out)).and_then(|n| {
        std::fs::rename(&part, file).map_err(context)?;
        Ok(n)
    });
    if result.is_err() {
        let _ = std::fs::remove_file(&part);
    }
    result
}

/// A CSV cell: plain text for single values, JSON for arrays and tuples.
fn format_value(v: &DynSolValue) -> String {
    match value_json(v) {
        Value::String(s) => s,
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chainlite::{B256, U256};

    #[test]
    fn times() {
        for (text, t) in [
            ("1970-01-01", 0),
            ("2000-02-29", 951_782_400),
            ("2026-01-01", 1_767_225_600),
            ("2100-03-01", 4_107_542_400),
        ] {
            assert_eq!(parse_time(text), Ok(t), "{text}");
            assert_eq!(format_period(t, Period::Day), text);
        }
        assert_eq!(parse_time("2026-01-01T15:30Z"), Ok(1_767_225_600 + 55_800));
        assert_eq!(parse_time("1767225600"), Ok(1_767_225_600));
        assert_eq!(
            format_period(1_767_225_600 + 54_000, Period::Hour),
            "2026-01-01T15:00Z"
        );
        // Every day of 400 years, there and back.
        for d in 0..146_097 {
            let text = format_period(d * 86_400, Period::Day);
            assert_eq!(parse_time(&text), Ok(d * 86_400), "{text}");
        }
        for bad in [
            "2026-02-29",
            "2026-13-01",
            "2026-00-10",
            "2026-1-1",
            "2026-01-01T24:00",
            "x",
        ] {
            assert!(parse_time(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn aggregate_definitions() {
        let volume = Aggregate::sum("v", "Transfer", "value");
        for (text, agg) in [
            ("v=Transfer.value", volume.clone()),
            ("v=Transfer.value per day", volume.clone().per(Period::Day)),
            (
                "v = Transfer.value by from per hour",
                volume.by("from").per(Period::Hour),
            ),
        ] {
            assert_eq!(parse_aggregate(text, true), Ok(agg), "{text}");
        }
        assert!(parse_aggregate("v=Transfer.value per week", true).is_err());
    }

    #[test]
    fn values_as_json_and_csv() {
        let big = DynSolValue::Uint(U256::MAX, 256);
        assert_eq!(value_json(&big), json!(U256::MAX.to_string()));
        let sel = DynSolValue::FixedBytes(B256::repeat_byte(0xab), 4);
        assert_eq!(format_value(&sel), "0xabababab");
        assert_eq!(format_value(&DynSolValue::Bytes(vec![1, 2])), "0x0102");
        let list = DynSolValue::Array(vec![
            DynSolValue::Uint(U256::from(1), 256),
            DynSolValue::Bool(true),
        ]);
        assert_eq!(value_json(&list), json!(["1", true]));
        assert_eq!(csv_escape(&format_value(&list)), r#""[""1"",true]""#);
        assert_eq!(csv_escape("a\rb"), "\"a\rb\"");
    }
}
