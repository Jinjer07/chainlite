//! `chainlite` — sync, query and inspect ChainLite databases from the shell.

use std::path::PathBuf;
use std::process::ExitCode;

use chainlite::{Address, ChainLite, CompactMode, Event, Finality, Notification};
use clap::{Parser, Subcommand};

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
            let events = q.all()?;
            if csv {
                print_csv(&events);
            } else {
                for ev in &events {
                    println!("{ev}");
                }
                eprintln!("{} event(s)", events.len());
            }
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
    if s.contains([',', '"', '\n']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn print_csv(events: &[Event]) {
    let mut fields: Vec<&str> = Vec::new();
    for ev in events {
        for (name, _) in &ev.fields {
            if !fields.contains(&name.as_str()) {
                fields.push(name);
            }
        }
    }
    let mut header = vec!["event", "block", "log_index", "tx_hash", "contract"];
    header.extend(&fields);
    println!("{}", header.join(","));
    for ev in events {
        let mut row = vec![
            ev.name.clone(),
            ev.block_number.to_string(),
            ev.log_index.to_string(),
            ev.tx_hash.to_string(),
            ev.address.to_string(),
        ];
        for f in &fields {
            row.push(ev.get(f).map(format_value).unwrap_or_default());
        }
        println!(
            "{}",
            row.iter()
                .map(|c| csv_escape(c))
                .collect::<Vec<_>>()
                .join(",")
        );
    }
}

fn format_value(v: &chainlite::DynSolValue) -> String {
    use chainlite::DynSolValue as V;
    match v {
        V::Address(a) => a.to_string(),
        V::Uint(u, _) => u.to_string(),
        V::Int(i, _) => i.to_string(),
        V::Bool(b) => b.to_string(),
        V::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}
