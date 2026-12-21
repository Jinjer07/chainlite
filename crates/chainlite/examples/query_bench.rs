//! Times queries on a generated file of `EVENTS` transfers (default 300,000). No network.
//!
//! ```sh
//! cargo run --release --example query_bench
//! ```

use std::time::{Duration, Instant};

use chainlite::mock::{MockChain, MockLog};
use chainlite::{Address, ChainLite, Result, U256, address};

const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");
const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";

fn user(i: u64) -> Address {
    let mut b = [1u8; 20];
    b[12..].copy_from_slice(&i.to_be_bytes());
    Address::from(b)
}

/// Median of 5 runs.
fn time<T: std::fmt::Debug>(name: &str, f: impl Fn() -> Result<T>) -> Result<()> {
    let mut times: Vec<Duration> = Vec::new();
    let mut result = None;
    for _ in 0..5 {
        let t = Instant::now();
        result = Some(f()?);
        times.push(t.elapsed());
    }
    times.sort();
    println!("{name:<44} {:>12.3?}   {:?}", times[2], result.unwrap());
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let events: u64 = std::env::var("EVENTS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300_000);
    let per_block = 150;
    let chain = MockChain::new(1);
    for n in 0..events / per_block {
        chain.mine(
            (0..per_block)
                .map(|k| {
                    let i = n * per_block + k;
                    MockLog::erc20_transfer(TOKEN, user(i % 10), user(i % 5_000), U256::from(i))
                })
                .collect(),
        );
    }
    let path = std::env::temp_dir().join(format!("chainlite-bench-{}.db", std::process::id()));
    let t = Instant::now();
    let db = ChainLite::open(&path)
        .rpc_client(chain.clone())
        .watch(TOKEN, [TRANSFER])
        .from_block(0)
        .start()
        .await?;
    db.wait_synced().await?;
    db.shutdown().await;
    println!("synced {events} events in {:.1?}\n", t.elapsed());

    let db = ChainLite::open_readonly(&path)?;
    let q = || db.events("Transfer");
    time("count()", || q().count())?;
    time("where from, count()", || {
        q().where_eq("from", user(3)).count()
    })?;
    time("contract, count()", || q().contract(TOKEN).count())?;
    time("first()", || Ok(q().first()?.map(|e| e.key())))?;
    time("newest_first, limit 10", || {
        Ok(q().newest_first().limit(10).all()?.len())
    })?;
    time("where from, newest_first, limit 10", || {
        let q = q().where_eq("from", user(3)).newest_first().limit(10);
        Ok(q.all()?.len())
    })?;
    time("where from + to, all()", || {
        let q = q().where_eq("from", user(3)).where_eq("to", user(1_003));
        Ok(q.all()?.len())
    })?;
    time("all()", || Ok(q().all()?.len()))?;
    drop(db);
    std::fs::remove_file(&path).ok();
    Ok(())
}
