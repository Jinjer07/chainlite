//! `chainlite` — sync, query and inspect ChainLite databases from the shell.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use chainlite::{
    Address, Aggregate, AggregateRow, B256, ChainLite, CompactMode, DynSolValue, Event, Finality,
    Notification, Period, Query, Stats, value_json, value_text,
};
use clap::{CommandFactory, Parser, Subcommand};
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
        #[arg(long, env = "CHAINLITE_DB")]
        db: PathBuf,
        /// RPC URL; repeat for fallbacks. The variable keeps a URL with a key out of the shell
        /// history.
        #[arg(long, required = true, env = "CHAINLITE_RPC", hide_env_values = true)]
        rpc: Vec<String>,
        /// `ADDRESS=EVENTS`: `0xA0b8…eB48=erc20` for the events of a token (also `erc721`, or
        /// one of them: `erc20.Transfer`), or a declaration:
        /// `0xA0b8…eB48=event Transfer(address indexed from, address indexed to, uint256 value)`.
        /// Repeatable.
        ///
        /// Without it, an existing file goes on with everything it watches and aggregates.
        #[arg(long)]
        watch: Vec<String>,
        /// First block for a new database (default: current head).
        #[arg(long)]
        from_block: Option<u64>,
        /// Start a new database at a time instead: `24h` or `7d` ago, `2026-12-22`,
        /// `2026-12-22T15:00` (UTC) or Unix seconds.
        #[arg(long, value_parser = parse_time, conflicts_with = "from_block")]
        since: Option<u64>,
        /// `latest`, `finalized` or a number of confirmations.
        #[arg(long, default_value = "latest")]
        finality: String,
        /// Exit once caught up instead of following the head.
        #[arg(long)]
        once: bool,
        /// Do not print the events.
        #[arg(long, short)]
        quiet: bool,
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
        /// computed from its events, one left out is deleted (unless `--watch` is left out too).
        #[arg(long)]
        count: Vec<String>,
    },
    /// Token balances kept with `sync --balances` (no network access).
    Balances {
        /// Database file.
        #[arg(long, env = "CHAINLITE_DB")]
        db: PathBuf,
        /// Token contract. Not needed if the file watches only one.
        #[arg(long)]
        token: Option<Address>,
        /// Print one holder's balance instead of the largest holders.
        #[arg(long)]
        holder: Option<Address>,
        /// Number of holders to print.
        #[arg(long, default_value_t = 20)]
        top: usize,
        /// With `--holder`: the balance at the end of this block instead of now.
        #[arg(long, requires = "holder")]
        at_block: Option<u64>,
        /// Decimals of the token: with 6, 1500000 is printed as 1.5.
        #[arg(long, default_value_t = 0)]
        decimals: u8,
        /// Print CSV instead of text.
        #[arg(long, conflicts_with = "holder")]
        csv: bool,
    },
    /// Rows of an aggregate kept with `sync --sum` or `--count` (no network access).
    Aggregate {
        /// Database file.
        #[arg(long, env = "CHAINLITE_DB")]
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
        /// Decimals of the token: with 6, a sum of 1500000 is printed as 1.5.
        #[arg(long, default_value_t = 0, conflicts_with = "parquet")]
        decimals: u8,
        /// Write a Parquet file instead (for DuckDB, pandas, …), replacing it if it exists.
        /// Sums are decimal text.
        #[arg(long, value_name = "FILE", conflicts_with = "csv")]
        parquet: Option<PathBuf>,
    },
    /// Query stored events (no network access).
    Query {
        /// Database file.
        #[arg(long, env = "CHAINLITE_DB")]
        db: PathBuf,
        /// Event name; all events if omitted.
        #[arg(long)]
        event: Option<String>,
        /// `FIELD=VALUE` filter; repeatable.
        #[arg(long = "where")]
        filters: Vec<String>,
        /// Only events with this address in any address field: everything a wallet sent and
        /// received.
        #[arg(long, value_name = "ADDRESS")]
        wallet: Option<Address>,
        /// Only this contract.
        #[arg(long)]
        contract: Option<Address>,
        /// First block (inclusive).
        #[arg(long)]
        from: Option<u64>,
        /// Last block (inclusive).
        #[arg(long)]
        to: Option<u64>,
        /// Only events from this time on: `24h` or `7d` ago, `2026-12-22`, `2026-12-22T15:00`
        /// (UTC) or Unix seconds.
        #[arg(long, value_parser = parse_time, conflicts_with = "from")]
        since: Option<u64>,
        /// Only events before this time, written like `--since`.
        #[arg(long, value_parser = parse_time, conflicts_with = "to")]
        until: Option<u64>,
        /// Maximum number of events.
        #[arg(long)]
        limit: Option<usize>,
        /// Newest first.
        #[arg(long)]
        newest: bool,
        /// Print only the number of events.
        #[arg(long, conflicts_with_all = ["csv", "json", "parquet", "decimals"])]
        count: bool,
        /// `FIELD=N`: print an integer field in units of 10^N; with `value=6`, 1500000 is
        /// printed as 1.5. Repeatable.
        #[arg(long, value_name = "FIELD=N", conflicts_with_all = ["json", "parquet"])]
        decimals: Vec<String>,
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
    /// Print a completion script for a shell, e.g.
    /// `chainlite completions zsh > ~/.zfunc/_chainlite`.
    Completions {
        /// Shell to complete commands in.
        shell: clap_complete::Shell,
    },
    /// Show what a database holds and how far it is synced.
    Stats {
        /// Database file.
        #[arg(long, env = "CHAINLITE_DB")]
        db: PathBuf,
        /// Print one JSON object instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Shrink a database file in place. Stop `chainlite sync` on it first.
    Compact {
        /// Database file.
        #[arg(long, env = "CHAINLITE_DB")]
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
        // The reader has seen enough, e.g. `| head`.
        Err(e) if is_broken_pipe(&*e) => ExitCode::SUCCESS,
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
            since,
            finality,
            once,
            quiet,
            compact_every,
            verify_rpc,
            ws,
            new_from,
            drop_unwatched,
            balances,
            sum,
            count,
        } => {
            for url in rpc.iter().chain(&verify_rpc) {
                check_url(url, ["http://", "https://"])?;
            }
            for url in &ws {
                check_url(url, ["ws://", "wss://"])?;
            }
            let mut b = ChainLite::open(&db).finality(parse_finality(&finality)?);
            if watch.is_empty() {
                if !db.exists() {
                    return Err(format!(
                        "{} does not exist yet; say what to watch, e.g. --watch 0xA0b8…eB48=erc20",
                        db.display()
                    )
                    .into());
                }
                b = b.resume();
            }
            for url in rpc {
                b = b.rpc(url);
            }
            for w in watch {
                let (address, events) = parse_watch(&w)?;
                b = match new_from {
                    Some(n) => b.watch_from(address, events, n),
                    None => b.watch(address, events),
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
            if let Some(t) = since {
                b = b.from_time(t);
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
                let synced = async {
                    let st = db.wait_synced().await?;
                    db.wait_backfilled().await?;
                    Ok::<_, chainlite::Error>(st)
                };
                let progress = async {
                    show_progress(&db).await;
                    std::future::pending().await
                };
                let st = tokio::select! {
                    st = synced => st?,
                    never = progress => never,
                };
                println!("synced up to block {}", st.next_block.saturating_sub(1));
                return Ok(());
            }
            let mut out = std::io::stdout();
            let print = async {
                while let Some(n) = sub.next().await {
                    match n {
                        _ if quiet => {}
                        Notification::New(ev) => writeln!(out, "+ {ev}")?,
                        Notification::Reverted(ev) => writeln!(out, "- {ev}")?,
                    }
                }
                Ok(())
            };
            let progress = async {
                show_progress(&db).await;
                std::future::pending().await
            };
            let result: std::io::Result<()> = tokio::select! {
                r = print => r,
                never = progress => never,
                _ = tokio::signal::ctrl_c() => Ok(()),
            };
            db.shutdown().await;
            result?;
        }
        Cmd::Query {
            db,
            event,
            filters,
            wallet,
            contract,
            from,
            to,
            since,
            until,
            limit,
            newest,
            count,
            decimals,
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
            if let Some(name) = &event {
                check_event(&db, name)?;
            }
            let fields = q.fields()?;
            for f in &filters {
                let (field, value) = f.split_once('=').ok_or("--where expects FIELD=VALUE")?;
                check_filter(&fields, field.trim(), value.trim())?;
                q = q.where_eq(field.trim(), value.trim());
            }
            let decimals = decimals
                .iter()
                .map(|d| parse_decimals(&fields, d))
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(w) = wallet {
                q = q.involving(w);
            }
            if let Some(c) = contract {
                q = q.contract(c);
            }
            let from = match since {
                Some(t) => first_block_since(&db, t)?,
                None => from.unwrap_or(0),
            };
            q = match until {
                Some(t) => q.blocks(from..first_block_since(&db, t)?),
                None => q.blocks(from..=to.unwrap_or(u64::MAX)),
            };
            if let Some(n) = limit {
                q = q.limit(n);
            }
            if newest {
                q = q.newest_first();
            }
            if count {
                writeln!(std::io::stdout(), "{}", q.count()?)?;
                return Ok(());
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
            let n = write_events(q, &format, &decimals, &mut out)?;
            if matches!(format, Format::Text) {
                eprintln!("{n} event(s)");
            }
        }
        Cmd::Balances {
            db,
            token,
            holder,
            top,
            at_block,
            decimals,
            csv,
        } => {
            let db = ChainLite::open_readonly(db)?;
            if !db.aggregates().iter().any(|a| a.name() == "balances") {
                return Err("this file keeps no balances; add them with \
                            `chainlite sync --balances Transfer`"
                    .into());
            }
            let token = match (token, &db.watched()[..]) {
                (Some(t), _) => t,
                (None, [(only, _)]) => *only,
                (None, all) => {
                    let all: Vec<String> = all.iter().map(|(a, _)| a.to_string()).collect();
                    return Err(format!("say which --token: {}", all.join(", ")).into());
                }
            };
            let mut out = std::io::BufWriter::new(std::io::stdout().lock());
            match holder {
                Some(h) => {
                    let balance = match at_block {
                        Some(b) => db.balance_at(token, h, b)?,
                        None => db.balance(token, h)?,
                    };
                    writeln!(out, "{}", scaled(balance, decimals))?;
                }
                None => {
                    if csv {
                        writeln!(out, "holder,balance")?;
                    }
                    let sep = if csv { ',' } else { ' ' };
                    for r in db.aggregate("balances").contract(token).top(top)? {
                        let balance = scaled(r.sum, decimals);
                        writeln!(out, "{}{sep}{balance}", r.key_address())?;
                    }
                }
            }
            out.flush()?;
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
            decimals,
            parquet,
        } => {
            let path = db;
            let db = ChainLite::open_readonly(&path)?;
            let Some(name) = name else {
                for a in db.aggregates() {
                    writeln!(std::io::stdout(), "{}", a.name())?;
                }
                return Ok(());
            };
            if !db.aggregates().iter().any(|a| a.name() == name) {
                let names = db.aggregates();
                let names = names.iter().map(Aggregate::name);
                return Err(unknown("aggregate", &name, names).into());
            }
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
            print_rows(&rows, q.key_type(), period, csv, decimals)?;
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
        Cmd::Completions { shell } => {
            let mut script = Vec::new();
            clap_complete::generate(shell, &mut Cli::command(), "chainlite", &mut script);
            std::io::stdout().write_all(&script)?;
        }
        Cmd::Stats { db, json } => {
            let path = db;
            let db = ChainLite::open_readonly(&path)?;
            let s = db.stats()?;
            if json {
                writeln!(std::io::stdout(), "{}", stats_json(&db, &s, &path)?)?;
                return Ok(());
            }
            println!("chain id     {}", s.chain_id);
            for (address, events) in db.watched() {
                for e in events {
                    println!("watching     {address} {e}");
                }
            }
            println!("events       {}", s.events);
            let ends = [
                ("first event ", db.all_events().first()?),
                ("last event  ", db.all_events().newest_first().first()?),
            ];
            for (name, event) in ends {
                if let Some(ev) = event {
                    let time = ev.block_timestamp.map(format_time).unwrap_or_default();
                    println!("{name} block {} {time}", ev.block_number);
                }
            }
            if let Ok(m) = std::fs::metadata(&path) {
                println!("file size    {:.1} MiB", m.len() as f64 / (1 << 20) as f64);
            }
            let behind = match blocks_behind(&s) {
                0 => String::new(),
                n => format!(" ({n} behind the head seen)"),
            };
            println!("next block   {}{behind}", s.next_block);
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

/// Refuses a URL without a scheme, which would fail only after many retries. Does not repeat
/// the URL: it may hold a key.
fn check_url(url: &str, schemes: [&str; 2]) -> Result<(), String> {
    if schemes.iter().any(|s| url.starts_with(s)) {
        return Ok(());
    }
    let [a, b] = schemes;
    Err(format!("an RPC URL must start with {a} or {b}"))
}

const ERC20: [&str; 2] = [
    "event Transfer(address indexed from, address indexed to, uint256 value)",
    "event Approval(address indexed owner, address indexed spender, uint256 value)",
];
const ERC721: [&str; 3] = [
    "event Transfer(address indexed from, address indexed to, uint256 indexed tokenId)",
    "event Approval(address indexed owner, address indexed approved, uint256 indexed tokenId)",
    "event ApprovalForAll(address indexed owner, address indexed operator, bool approved)",
];

/// `ADDRESS=EVENTS`: a declaration, `erc20`, `erc721`, or one event of those: `erc20.Transfer`.
fn parse_watch(spec: &str) -> Result<(Address, Vec<String>), String> {
    let (address, events) = spec.split_once('=').ok_or_else(|| {
        format!("--watch `{spec}`: say which events, e.g. `{spec}=erc20` for a token")
    })?;
    let (address, events) = (address.trim(), events.trim());
    let address = address
        .parse()
        .map_err(|_| format!("--watch: `{address}` is not an address (0x and 40 hex digits)"))?;
    if events.contains('(') {
        return Ok((address, vec![events.to_string()]));
    }
    let (standard, name) = match events.split_once('.') {
        Some((s, n)) => (s, Some(n)),
        None => (events, None),
    };
    let all: &[&str] = match standard.to_ascii_lowercase().as_str() {
        "erc20" => &ERC20,
        "erc721" => &ERC721,
        _ => {
            return Err(format!(
                "--watch: `{events}` is neither `erc20`, `erc721` nor a declaration such as \
                 `event Transfer(address indexed from, address indexed to, uint256 value)`"
            ));
        }
    };
    let event_name = |e: &str| e["event ".len()..].split('(').next().map(str::to_string);
    let events: Vec<String> = all
        .iter()
        .filter(|e| name.is_none() || event_name(e).as_deref() == name)
        .map(|e| e.to_string())
        .collect();
    if events.is_empty() {
        let names = all.iter().filter_map(|e| event_name(e));
        return Err(unknown("event", name.unwrap_or_default(), names));
    }
    Ok((address, events))
}

/// "no event `transfer`; did you mean `Transfer`?"
fn unknown(
    what: &str,
    name: &str,
    known: impl IntoIterator<Item = impl std::fmt::Display>,
) -> String {
    let mut known: Vec<String> = known.into_iter().map(|k| k.to_string()).collect();
    known.sort();
    known.dedup();
    match known.iter().find(|k| k.eq_ignore_ascii_case(name)) {
        Some(k) => format!("no {what} `{name}`; did you mean `{k}`?"),
        None if known.is_empty() => format!("no {what} `{name}`; there are none"),
        None => format!("no {what} `{name}`; there is: {}", known.join(", ")),
    }
}

fn check_event(db: &ChainLite, name: &str) -> Result<(), String> {
    let events = db.watched().into_iter().flat_map(|(_, events)| events);
    let names: Vec<String> = events
        .filter_map(|e| Some(e.strip_prefix("event ")?.split('(').next()?.to_string()))
        .collect();
    if names.iter().any(|n| n == name) {
        return Ok(());
    }
    Err(unknown("event", name, names))
}

/// Refuses a condition that cannot match because of a typo.
fn check_filter(fields: &[(String, String)], field: &str, value: &str) -> Result<(), String> {
    let Some((_, ty)) = fields.iter().find(|(n, _)| n == field) else {
        return Err(unknown("field", field, fields.iter().map(|(n, _)| n)));
    };
    if ty == "address" && value.parse::<Address>().is_err() && value.parse::<B256>().is_err() {
        return Err(format!(
            "--where {field}: `{value}` is not an address (0x and 40 hex digits)"
        ));
    }
    Ok(())
}

/// `FIELD=N` of `--decimals`.
fn parse_decimals(fields: &[(String, String)], spec: &str) -> Result<(String, u8), String> {
    let expected = || format!("--decimals `{spec}`: expected FIELD=N, e.g. `value=6`");
    let (field, n) = spec.split_once('=').ok_or_else(expected)?;
    let (field, n) = (field.trim(), n.trim().parse().map_err(|_| expected())?);
    let Some((_, ty)) = fields.iter().find(|(f, _)| f == field) else {
        return Err(unknown("field", field, fields.iter().map(|(f, _)| f)));
    };
    // No type: the events disagree. Whatever is no integer is printed as it is.
    let integer = (ty.starts_with("uint") || ty.starts_with("int")) && !ty.ends_with(']');
    if !integer && !ty.is_empty() {
        return Err(format!("--decimals: `{field}` is no integer but `{ty}`"));
    }
    Ok((field.to_string(), n))
}

/// Blocks between the last one processed and the head seen.
fn blocks_behind(s: &Stats) -> u64 {
    (s.head + 1).saturating_sub(s.next_block)
}

fn stats_json(db: &ChainLite, s: &Stats, path: &Path) -> chainlite::Result<Value> {
    let watched = db
        .watched()
        .into_iter()
        .map(|(a, events)| json!({ "contract": a.to_string(), "events": events }));
    let end = |ev: Option<Event>| {
        ev.map(|ev| json!({ "block": ev.block_number, "timestamp": ev.block_timestamp }))
    };
    let backfill = s.backfill.iter().map(|b| {
        let contracts: Vec<String> = b.contracts.iter().map(|a| a.to_string()).collect();
        json!({ "contracts": contracts, "next_block": b.next_block, "end_block": b.end_block })
    });
    Ok(json!({
        "chain_id": s.chain_id,
        "watched": watched.collect::<Vec<_>>(),
        "events": s.events,
        "first_event": end(db.all_events().first()?),
        "last_event": end(db.all_events().newest_first().first()?),
        "file_bytes": std::fs::metadata(path).ok().map(|m| m.len()),
        "next_block": s.next_block,
        "head": s.head,
        "behind": blocks_behind(s),
        "finalized": s.finalized,
        "verified_from": s.verified_from,
        "aggregates": s.aggregates,
        "backfill": backfill.collect::<Vec<_>>(),
    }))
}

/// The first block at or after `time`, as far as the stored events tell: the number of the
/// first block with an event not older than that, or one above every event.
fn first_block_since(db: &ChainLite, time: u64) -> Result<u64, Box<dyn std::error::Error>> {
    let (mut low, mut high) = (0, db.stats()?.next_block);
    while low < high {
        let mid = low + (high - low) / 2;
        match db.all_events().blocks(mid..).first()? {
            Some(ev) => {
                let t = ev.block_timestamp.ok_or_else(|| {
                    format!(
                        "the time of block {} is not known; select blocks with --from and --to",
                        ev.block_number
                    )
                })?;
                if t >= time {
                    high = mid;
                } else {
                    low = ev.block_number + 1;
                }
            }
            None => high = mid,
        }
    }
    Ok(low)
}

/// Reports on stderr how far the history is loaded, until the file has caught up.
async fn show_progress(db: &ChainLite) {
    let started = std::time::Instant::now();
    let first = db.status().next_block;
    let (mut last, mut idle) = (first, 0);
    let mut ticks = tokio::time::interval(std::time::Duration::from_secs(5));
    ticks.tick().await;
    loop {
        tokio::select! {
            synced = db.wait_synced() => {
                if let Ok(s) = synced {
                    eprintln!("up to date at block {}", s.next_block.saturating_sub(1));
                }
                return;
            }
            _ = ticks.tick() => {}
        }
        let s = db.status();
        idle = if s.next_block == last { idle + 1 } else { 0 };
        last = s.next_block;
        if idle > 0 {
            // After 15 s, then every minute.
            if idle % 12 == 3 {
                eprintln!(
                    "nothing loaded for {} s: the node may be down or refuse so many requests; \
                     still trying. Another --rpc may help; RUST_LOG=chainlite=debug shows the \
                     requests",
                    idle * 5
                );
            }
            continue;
        }
        if let Some(line) = progress(first, s.next_block, s.target, started.elapsed()) {
            eprintln!("{line}");
        }
    }
}

/// `None` as long as there is nothing to tell.
fn progress(first: u64, next: u64, target: u64, took: std::time::Duration) -> Option<String> {
    let total = (target + 1).checked_sub(first).filter(|t| *t > 0)?;
    let done = next.checked_sub(first).filter(|d| *d > 0)?.min(total);
    let left = took.as_secs_f64() / done as f64 * (total - done) as f64;
    let left = match left as u64 {
        s @ 0..90 => format!("{s} s"),
        s @ 90..5400 => format!("{} min", (s + 30) / 60),
        s => format!("{:.1} h", s as f64 / 3600.0),
    };
    let percent = done as f64 * 100.0 / total as f64;
    Some(format!(
        "{percent:.1}% loaded, block {} of {target}, about {left} left",
        next - 1
    ))
}

/// An amount in units of `10^decimals`, exactly: `1500000` with 6 decimals is `1.5`.
fn scaled(amount: impl ToString, decimals: u8) -> String {
    let amount = amount.to_string();
    if decimals == 0 {
        return amount;
    }
    let (sign, digits) = match amount.strip_prefix('-') {
        Some(d) => ("-", d),
        None => ("", amount.as_str()),
    };
    let decimals = usize::from(decimals);
    let digits = format!("{digits:0>width$}", width = decimals + 1);
    let (whole, fraction) = digits.split_at(digits.len() - decimals);
    match fraction.trim_end_matches('0') {
        "" => format!("{sign}{whole}"),
        f => format!("{sign}{whole}.{f}"),
    }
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

/// `24h` or `7d` ago, `YYYY-MM-DD`, `YYYY-MM-DDTHH:MM` (UTC) or Unix seconds.
fn parse_time(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let invalid =
        || format!("invalid time `{s}`: use 24h, 7d, 2026-12-22, 2026-12-22T15:00 or Unix seconds");
    if let Ok(t) = s.parse() {
        return Ok(t);
    }
    if let Ok(ago) = parse_interval(s) {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        let now = now.map_err(|e| e.to_string())?;
        return Ok(now.saturating_sub(ago).as_secs());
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

/// `2026-12-22T15:04:05Z`.
fn format_time(t: u64) -> String {
    let (y, m, d) = civil(t / 86_400);
    let s = t % 86_400;
    let (h, min, s) = (s / 3600, s / 60 % 60, s % 60);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{min:02}:{s:02}Z")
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

fn print_rows(
    rows: &[AggregateRow],
    key_type: Option<&str>,
    period: Option<Period>,
    csv: bool,
    decimals: u8,
) -> std::io::Result<()> {
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    // A `--count` aggregate: every sum is zero.
    let counts_only = rows.iter().all(|r| r.sum.is_zero());
    if csv {
        let period = if period.is_some() { "period," } else { "" };
        writeln!(out, "contract,{period}key,count,sum")?;
    }
    let sep = if csv { "," } else { " " };
    for r in rows {
        let start = r.period_start.zip(period);
        let start = start.map_or(String::new(), |(t, p)| format_period(t, p) + sep);
        let key = format_key(r, key_type);
        let sum = scaled(r.sum, decimals);
        if csv {
            writeln!(out, "{},{start}{key},{},{sum}", r.contract, r.count)?;
        } else if counts_only {
            writeln!(out, "{} {start}{key} count={}", r.contract, r.count)?;
        } else {
            writeln!(
                out,
                "{} {start}{key} count={} sum={sum}",
                r.contract, r.count
            )?;
        }
    }
    out.flush()?;
    if !csv {
        eprintln!("{} row(s)", rows.len());
    }
    Ok(())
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
    decimals: &[(String, u8)],
    out: &mut impl Write,
) -> Result<usize, Box<dyn std::error::Error>> {
    if let Format::Csv(fields) = format {
        write!(out, "event,block,log_index,tx_hash,contract")?;
        for f in fields {
            write!(out, ",{}", csv_escape(f))?;
        }
        writeln!(out)?;
    }
    // An integer field to be scaled, as text.
    let amount = |name: &str, v: &DynSolValue| {
        let (_, d) = decimals.iter().find(|(f, _)| f == name)?;
        matches!(v, DynSolValue::Uint(..) | DynSolValue::Int(..)).then(|| scaled(value_text(v), *d))
    };
    let n = q.for_each(|ev| {
        match format {
            Format::Text => {
                if let Some(t) = ev.block_timestamp {
                    write!(out, "{} ", format_time(t))?;
                }
                if decimals.is_empty() {
                    writeln!(out, "{ev}")?;
                } else {
                    // As `Event` is displayed.
                    let fields = ev.fields.iter().map(|(name, v)| {
                        let v = amount(name, v).unwrap_or_else(|| value_text(v));
                        format!(" {name}: {v}")
                    });
                    let fields = fields.collect::<Vec<_>>().join(",");
                    let (block, log, a) = (ev.block_number, ev.log_index, ev.address);
                    writeln!(out, "{}@{block}:{log} {a} {{{fields} }}", ev.name)?;
                }
            }
            Format::Json => writeln!(out, "{}", event_json(&ev))?,
            Format::Csv(fields) => {
                write!(
                    out,
                    "{},{},{},{},{}",
                    ev.name, ev.block_number, ev.log_index, ev.tx_hash, ev.address
                )?;
                for f in fields {
                    let v = ev
                        .get(f)
                        .map(|v| amount(f, v).unwrap_or_else(|| format_value(v)));
                    let v = v.unwrap_or_default();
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
    use chainlite::U256;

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
    fn amounts() {
        for (n, decimals, text) in [
            ("1500000", 0, "1500000"),
            ("1500000", 6, "1.5"),
            ("-1500000", 6, "-1.5"),
            ("2000000", 6, "2"),
            ("0", 18, "0"),
            ("5", 18, "0.000000000000000005"),
            ("-100", 2, "-1"),
        ] {
            assert_eq!(scaled(n, decimals), text);
        }
        let max = U256::MAX.to_string();
        assert_eq!(
            scaled(U256::MAX, 77),
            format!("{}.{}", &max[..1], &max[1..])
        );
    }

    #[test]
    fn progress_lines() {
        let took = std::time::Duration::from_secs(60);
        assert_eq!(
            progress(1000, 1500, 2999, took).unwrap(),
            "25.0% loaded, block 1499 of 2999, about 3 min left"
        );
        // Nothing loaded, or the head is not known yet.
        assert_eq!(progress(1000, 1000, 2999, took), None);
        assert_eq!(progress(1000, 1000, 0, took), None);
        assert!(progress(0, 5, 3, took).unwrap().starts_with("100.0%"));
    }

    #[test]
    fn relative_times() {
        let day = parse_time("1d").unwrap();
        let hours = parse_time("24h").unwrap();
        assert!(hours - day <= 1);
        assert_eq!(format_time(951_782_400 + 3_661), "2000-02-29T01:01:01Z");
    }

    #[test]
    fn watch_presets() {
        let a = Address::repeat_byte(0xaa);
        let events = |s: &str| parse_watch(&format!("{a}={s}")).unwrap().1;
        assert_eq!(events("erc20"), ERC20);
        assert_eq!(events("ERC20.Transfer"), ERC20[..1]);
        assert_eq!(events("erc721.ApprovalForAll"), ERC721[2..]);
        assert_eq!(events("Ping(uint256)"), ["Ping(uint256)"]);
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
