//! Times a file of millions of generated events, one step per run. No network.
//!
//! ```sh
//! cargo build --release --example big_file
//! B=target/release/examples/big_file
//! EVENTS=10000000 $B big.db sync        # create it
//! $B big.db crash; $B big.db open       # reopen after the process died while writing
//! $B big.db query; $B big.db aggregate  # queries; compute an aggregate from the events
//! ```
//!
//! `KEEP=sent`, `sent-hourly` or `volume-hourly` with `sync` keeps that aggregate as well.

use std::path::Path;
use std::time::{Duration, Instant};

use chainlite::rpc::{BlockSelector, BlockTag, BoxFuture, LogFilter, Rpc};
use chainlite::{
    Address, Aggregate, B256, BlockHeader, Builder, ChainLite, Period, RawLog, Result, RpcError,
    U256, address, b256, primitives::keccak256,
};

const TOKEN: Address = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";
const TOPIC: B256 = b256!("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef");
const PER_BLOCK: u64 = 150;

/// Computes its blocks on demand: 150 transfers each, among a million users of whom a few
/// are in most transfers.
struct Generated {
    head: u64,
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn user(seed: u64) -> Address {
    let r = mix(seed);
    let n = if r & 3 == 0 {
        (r >> 2) % 20
    } else {
        (r >> 2) % 1_000_000
    };
    let mut b = [0u8; 20];
    b[..8].copy_from_slice(&mix(n ^ 0x5555).to_be_bytes());
    b[12..].copy_from_slice(&n.to_be_bytes());
    Address::from(b)
}

fn hash(n: u64) -> B256 {
    keccak256(n.to_be_bytes())
}

impl Rpc for Generated {
    fn chain_id(&self) -> BoxFuture<'_, std::result::Result<u64, RpcError>> {
        Box::pin(async { Ok(1) })
    }
    fn block_number(&self) -> BoxFuture<'_, std::result::Result<u64, RpcError>> {
        Box::pin(async { Ok(self.head) })
    }
    fn header(
        &self,
        tag: BlockTag,
    ) -> BoxFuture<'_, std::result::Result<Option<BlockHeader>, RpcError>> {
        let n = match tag {
            BlockTag::Number(n) => n,
            BlockTag::Finalized => self.head.saturating_sub(64),
            _ => self.head,
        };
        let header = (n <= self.head)
            .then(|| BlockHeader::new(n, hash(n), hash(n.wrapping_sub(1)), 1_700_000_000 + n * 12));
        Box::pin(async move { Ok(header) })
    }
    fn logs<'a>(
        &'a self,
        filter: &'a LogFilter,
    ) -> BoxFuture<'a, std::result::Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            let blocks = match filter.blocks {
                BlockSelector::Range { from, to } => from..=to.min(self.head),
                BlockSelector::Hash(h) => {
                    let near = self.head.saturating_sub(200)..=self.head;
                    let n = near.into_iter().find(|n| hash(*n) == h).unwrap_or(0);
                    n..=n
                }
            };
            let mut out = Vec::new();
            for n in blocks {
                let block_hash = hash(n);
                for k in 0..PER_BLOCK {
                    let i = n * PER_BLOCK + k;
                    let value = U256::from(mix(i) >> 20);
                    out.push(RawLog {
                        address: TOKEN,
                        topics: vec![TOPIC, user(i * 2).into_word(), user(i * 2 + 1).into_word()],
                        data: value.to_be_bytes::<32>().to_vec().into(),
                        block_number: n,
                        block_hash,
                        tx_hash: hash(i),
                        log_index: k,
                        block_timestamp: Some(1_700_000_000 + n * 12),
                        removed: false,
                    });
                }
            }
            Ok(out)
        })
    }
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn builder(path: &Path, head: u64) -> Builder {
    ChainLite::open(path)
        .rpc_client(Generated { head })
        .watch(TOKEN, [TRANSFER])
        .from_block(0)
        .block_range(200, 200)
        .cache_size(env("CACHE_MB", 128) as usize * 1024 * 1024)
}

fn time<T: std::fmt::Debug>(name: &str, f: impl FnOnce() -> Result<T>) -> Result<()> {
    let t = Instant::now();
    let result = f()?;
    println!("{name:<40} {:>12.3?}   {result:?}", t.elapsed());
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [path, step] = &args[..] else {
        panic!("usage: big_file FILE sync|crash|open|query|aggregate");
    };
    let path = Path::new(path);
    let mib = || std::fs::metadata(path).map_or(0, |m| m.len() >> 20);
    let t = Instant::now();
    match step.as_str() {
        "sync" => {
            let events = env("EVENTS", 10_000_000);
            let head = events / PER_BLOCK - 1;
            let sent = Aggregate::sum("sent", "Transfer", "value").by("from");
            let volume = Aggregate::sum("volume", "Transfer", "value");
            let b = builder(path, head);
            let b = match std::env::var("KEEP").as_deref() {
                Ok("sent") => b.aggregate(sent),
                Ok("sent-hourly") => b.aggregate(sent.per(Period::Hour)),
                Ok("volume-hourly") => b.aggregate(volume.per(Period::Hour)),
                Ok(other) => panic!("unknown KEEP={other}"),
                Err(_) => b,
            };
            let db = b.start().await?;
            for tenth in 1..=10 {
                let t = Instant::now();
                db.wait_for_block(head * tenth / 10).await?;
                let rate = events as f64 / 10.0 / t.elapsed().as_secs_f64();
                println!("{:>3}%  {rate:>9.0} events/s  {} MiB", tenth * 10, mib());
            }
            db.wait_synced().await?;
            for a in db.aggregates() {
                let q = || db.aggregate(a.name());
                time("rows", || Ok(q().all()?.len()))?;
                if a.period().is_some() {
                    let hour = 1_700_000_000 / 3600 * 3600 + 3600;
                    time("top 10 of an hour", || {
                        Ok(q().time(hour..=hour).top(10)?.len())
                    })?;
                    let key = q().top(1)?[0].key;
                    time("one key over time", || Ok(q().series(key)?.len()))?;
                }
            }
            db.shutdown().await;
            println!("synced {events} events in {:.1?}", t.elapsed());
        }
        "crash" => {
            let next = ChainLite::open_readonly(path)?.stats()?.next_block;
            let db = builder(path, next + 10_000).start().await?;
            let blocks = env("BLOCKS", 1_000);
            db.wait_for_block(next).await?;
            let t = Instant::now();
            db.wait_for_block(next + blocks).await?;
            println!("wrote {blocks} blocks in {:.1?}", t.elapsed());
            println!("dying at block {}", db.stats()?.next_block);
            std::process::abort();
        }
        "open" => {
            time("open", || ChainLite::open_readonly(path)?.stats())?;
        }
        "query" => {
            let db = ChainLite::open_readonly(path)?;
            let q = || db.events("Transfer");
            let last = db.stats()?.next_block - 1;
            let rare = q().newest_first().limit(20).all()?;
            let rare = rare.iter().filter_map(|e| e.address_field("from"));
            let rare = rare.max_by_key(|a| a.into_word()).unwrap_or_default();
            time("newest 10", || {
                Ok(q().newest_first().limit(10).all()?.len())
            })?;
            time("one address, all()", || {
                Ok(q().where_eq("from", rare).all()?.len())
            })?;
            time("last 1000 blocks, all()", || {
                Ok(q().blocks(last - 999..).all()?.len())
            })?;
            time("count()", || q().count())?;
            let mut n = 0u64;
            time("for_each, every event", || {
                q().for_each(|_| {
                    n += 1;
                    Ok::<_, chainlite::Error>(())
                })
            })?;
        }
        "aggregate" => {
            let next = ChainLite::open_readonly(path)?.stats()?.next_block;
            let t = Instant::now();
            // How long the async runtime is held up while `start` runs.
            let ticker = tokio::spawn(async {
                let mut worst = Duration::ZERO;
                loop {
                    let t = Instant::now();
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    worst = worst.max(t.elapsed());
                    WORST.store(
                        worst.as_millis() as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                }
            });
            let db = builder(path, next - 1)
                .aggregate(Aggregate::balances("Transfer"))
                .start()
                .await?;
            println!("computed balances in {:.1?}", t.elapsed());
            let worst = WORST.load(std::sync::atomic::Ordering::Relaxed);
            println!("longest pause of another task: {worst} ms");
            ticker.abort();
            time("holders", || Ok(db.aggregate("balances").all()?.len()))?;
            time("top 10", || Ok(db.aggregate("balances").top(10)?.len()))?;
            db.shutdown().await;
        }
        other => panic!("unknown step {other}"),
    }
    println!("file {} MiB, step took {:.1?}", mib(), t.elapsed());
    Ok(())
}

static WORST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
