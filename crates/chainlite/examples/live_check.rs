//! Live check against a real node: sync token transfers, restart mid-way, compare with a
//! direct `eth_getLogs`, then follow the head for a while.
//!
//! ```sh
//! CHAINLITE_RPC=... cargo run --release --example live_check
//! ```
//!
//! Other networks: `TOKEN` is the ERC-20 contract to follow (default: USDC on Ethereum).
//! `DIRECT_RPC` is the node to compare with (default: the same one), `DB` the file to use.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use chainlite::rpc::{BlockSelector, HttpRpc, LogFilter, Rpc};
use chainlite::{ChainLite, CompactMode, Notification, address, primitives::keccak256};

const SIG: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "chainlite=info".into()))
        .init();
    let url = std::env::var("CHAINLITE_RPC")?;
    let token = match std::env::var("TOKEN") {
        Ok(t) => t.parse()?,
        Err(_) => address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
    };
    let direct_rpc = std::env::var("DIRECT_RPC").unwrap_or_else(|_| url.clone());
    let span: u64 = std::env::var("SPAN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let follow_secs: u64 = std::env::var("FOLLOW_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);

    let rpc = HttpRpc::new(vec![url.clone()])?;
    let head = rpc.block_number().await?;
    let from = head - span - 600;
    let to = from + span - 1;
    println!(
        "chain id {}, head {head}; checking blocks {from}..={to}",
        rpc.chain_id().await?
    );

    let path = std::env::var_os("DB").map_or_else(
        || std::env::temp_dir().join("chainlite-live-check.db"),
        std::path::PathBuf::from,
    );
    let _ = std::fs::remove_file(&path);
    let open = || {
        ChainLite::open(&path)
            .rpc(url.clone())
            .watch(token, [SIG])
            .from_block(from)
            .poll_interval(Duration::from_secs(3))
    };

    // Phase 1: sync part of the range, then stop.
    let t = Instant::now();
    let db = open().start().await?;
    let mid = from + span / 3;
    db.wait_for_block(mid).await?;
    db.shutdown().await;
    let stopped = ChainLite::open_readonly(&path)?.status().next_block;
    println!(
        "phase 1: stopped at next_block {stopped} after {:.1?}",
        t.elapsed()
    );

    // Phase 2: restart and finish the range.
    let t = Instant::now();
    let db = open().start().await?;
    println!("phase 2: resumed at next_block {}", db.status().next_block);
    db.wait_for_block(to).await?;
    println!("phase 2: reached {to} after {:.1?}", t.elapsed());
    let t = Instant::now();
    let stored = db.events("Transfer").blocks(from..=to).all()?;
    println!("query of {} events took {:.1?}", stored.len(), t.elapsed());
    let stored_keys: Vec<_> = stored.iter().map(|e| (e.key(), e.tx_hash)).collect();
    let unique: BTreeSet<_> = stored_keys.iter().copied().collect();
    println!("duplicates: {}", stored_keys.len() - unique.len());

    let rpc = HttpRpc::new(vec![direct_rpc])?;
    // Direct eth_getLogs in small chunks for comparison.
    let mut direct = BTreeSet::new();
    let mut b = from;
    while b <= to {
        let e = (b + 9).min(to);
        let filter = LogFilter {
            addresses: vec![token],
            topic0: vec![keccak256("Transfer(address,address,uint256)")],
            blocks: BlockSelector::Range { from: b, to: e },
        };
        for l in rpc.logs(&filter).await? {
            direct.insert(((l.block_number, l.log_index), l.tx_hash));
        }
        b = e + 1;
    }
    let missing = direct.difference(&unique).count();
    let extra = unique.difference(&direct).count();
    println!(
        "direct eth_getLogs: {} logs; missing in db: {missing}; extra in db: {extra}",
        direct.len()
    );

    let some = db
        .events("Transfer")
        .blocks(from..=to)
        .newest_first()
        .limit(1)
        .all()?;
    if let Some(ev) = some.first() {
        let to_addr = ev.address_field("to").unwrap();
        let n = db
            .events("Transfer")
            .where_eq("to", to_addr)
            .blocks(from..=to)
            .count()?;
        println!("sample: {ev}\n  transfers to {to_addr} in range: {n}");
    }

    // Phase 3: follow the head.
    println!("phase 3: following the head for {follow_secs}s…");
    let mut sub = db.subscribe("Transfer");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(follow_secs);
    let (mut new, mut reverted, mut shown) = (0u64, 0u64, 0);
    let mut sample = tokio::time::interval(Duration::from_millis(500));
    let mut lags = Vec::new();
    loop {
        tokio::select! {
            n = sub.next() => match n {
                Some(Notification::New(ev)) => {
                    new += 1;
                    if ev.block_number + 5 > db.status().head && shown < 3 {
                        println!("  live: {ev}");
                        shown += 1;
                    }
                }
                Some(Notification::Reverted(ev)) => { reverted += 1; println!("  reverted: {ev}"); }
                None => break,
            },
            _ = sample.tick() => {
                let st = db.status();
                lags.push((st.head + 1).saturating_sub(st.next_block));
            }
            _ = tokio::time::sleep_until(deadline) => break,
        }
    }
    let st = db.status();
    println!("phase 3: new {new}, reverted {reverted}; status {st:?}");
    // The first half is catching up; the second shows whether the sync keeps pace.
    let mut settled = lags.split_off(lags.len() / 2);
    settled.sort_unstable();
    println!(
        "phase 3: blocks behind the head: median {}, worst {}",
        settled[settled.len() / 2],
        settled[settled.len() - 1]
    );

    // Phase 4: compact while the sync keeps following the head.
    let before_next = db.status().next_block;
    let t = Instant::now();
    let r = db.compact_now(CompactMode::Full).await?;
    println!(
        "phase 4: online compaction, on disk {} KiB -> {} KiB, sync held for {:.1?}",
        r.bytes_before / 1024,
        r.bytes_after / 1024,
        t.elapsed()
    );
    let after = db.events("Transfer").blocks(from..=to).all()?;
    let after: BTreeSet<_> = after.iter().map(|e| (e.key(), e.tx_hash)).collect();
    println!(
        "phase 4: range after compaction identical: {}",
        after == unique
    );
    tokio::time::sleep(Duration::from_secs(30)).await;
    let st = db.status();
    println!(
        "phase 4: sync advanced {} blocks in 30s after compaction; synced {}, last_error {:?}",
        st.next_block - before_next,
        st.synced,
        st.last_error
    );
    println!(
        "stats: {:?}; file length {} KiB, on disk {} KiB",
        db.stats()?,
        std::fs::metadata(&path)?.len() / 1024,
        disk_kib(&path)?
    );
    db.shutdown().await;
    Ok(())
}

/// Allocated size: redb grows its file sparsely, so the length overstates disk use.
fn disk_kib(path: &std::path::Path) -> std::io::Result<u64> {
    let m = std::fs::metadata(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(m.blocks() / 2)
    }
    #[cfg(not(unix))]
    Ok(m.len() / 1024)
}
