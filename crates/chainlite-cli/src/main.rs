//! `chainlite` — sync, query and inspect ChainLite databases from the shell.

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use chainlite::{
    Address, Aggregate, AggregateRow, Bytes, ChainLite, CompactMode, DynSolValue, Event, Finality,
    Notification, Query,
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
        /// `sent=Transfer.value by from`. Repeatable.
        #[arg(long)]
        sum: Vec<String>,
        /// Keep a count: `NAME=EVENT` or `NAME=EVENT by GROUP`, e.g. `transfers=Transfer`.
        /// Repeatable.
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
        /// Print only the row of this group key (an address or a number).
        #[arg(long)]
        key: Option<String>,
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
        } => {
            let db = ChainLite::open_readonly(db)?;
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
            at_block,
            top,
            by_count,
            csv,
        } => {
            let db = ChainLite::open_readonly(db)?;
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
            let rows = match (key, top) {
                (Some(k), _) => match at_block {
                    Some(b) => q.get_at(k.as_str(), b)?.into_iter().collect(),
                    None => q.get(k.as_str())?.into_iter().collect(),
                },
                (None, Some(n)) if by_count => q.most_frequent(n)?,
                (None, Some(n)) => q.top(n)?,
                (None, None) => q.all()?,
            };
            print_rows(&rows, q.key_type(), csv);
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

/// `NAME=EVENT.FIELD [by GROUP]` (sum) or `NAME=EVENT [by GROUP]` (count).
fn parse_aggregate(spec: &str, sum: bool) -> Result<Aggregate, String> {
    let (name, rest) = spec
        .split_once('=')
        .ok_or_else(|| format!("`{spec}`: expected NAME=EVENT…"))?;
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
    Ok(match group {
        Some(g) => agg.by(g),
        None => agg,
    })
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

fn print_rows(rows: &[AggregateRow], key_type: Option<&str>, csv: bool) {
    // A `--count` aggregate: every sum is zero.
    let counts_only = rows.iter().all(|r| r.sum.is_zero());
    if csv {
        println!("contract,key,count,sum");
    }
    for r in rows {
        if csv {
            println!(
                "{},{},{},{}",
                r.contract,
                format_key(r, key_type),
                r.count,
                r.sum
            );
        } else if counts_only {
            println!(
                "{} {} count={}",
                r.contract,
                format_key(r, key_type),
                r.count
            );
        } else {
            println!(
                "{} {} count={} sum={}",
                r.contract,
                format_key(r, key_type),
                r.count,
                r.sum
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

/// Integers become strings: JSON readers round numbers above 2^53.
fn value_json(v: &DynSolValue) -> Value {
    use DynSolValue as V;
    match v {
        V::Bool(b) => json!(b),
        V::Array(a) | V::FixedArray(a) | V::Tuple(a) => a.iter().map(value_json).collect(),
        V::Address(a) => json!(a.to_string()),
        V::Uint(u, _) => json!(u.to_string()),
        V::Int(i, _) => json!(i.to_string()),
        V::String(s) => json!(s),
        V::FixedBytes(w, n) => json!(Bytes::copy_from_slice(&w[..*n]).to_string()),
        V::Bytes(b) => json!(Bytes::copy_from_slice(b).to_string()),
        V::Function(f) => json!(f.to_string()),
    }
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
