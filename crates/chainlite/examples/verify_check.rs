//! Checks the `verify` feature against a real network (release check, not a tutorial).
//!
//! ```sh
//! CHAINLITE_RPC=https://... TRUSTED_RPC=http://127.0.0.1:8545 SPAN=200 \
//!     cargo run --release --features verify --example verify_check
//! ```
//!
//! `TOKEN` is the ERC-20 contract to check (default: USDC on Ethereum).
//! `TRUSTED_RPC` should be a local Helios node; without it the same RPC serves the headers,
//! which still checks every log against its block's `receiptsRoot` but trusts the header.
//!
//! 1. Syncs USDC `Transfer` events over the last `SPAN` blocks with verification and
//!    compares them with a direct `eth_getLogs`.
//! 2. Syncs again through an RPC that changes one log, and must reject it.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chainlite::rpc::{BlockSelector, BlockTag, BoxFuture, HttpRpc, LogFilter, Rpc};
use chainlite::{
    Address, BlockHeader, BlockReceipt, Bytes, ChainLite, RawLog, RpcError, address,
    primitives::keccak256,
};

/// Changes the data of the first USDC log of block `block`, in logs and receipts alike.
struct Lying {
    inner: Arc<HttpRpc>,
    block: u64,
}

/// `TOKEN`, by default USDC on Ethereum.
fn token() -> Address {
    std::env::var("TOKEN").map_or(
        address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
        |t| t.parse().expect("TOKEN is not an address"),
    )
}

fn forge(data: &mut Bytes) {
    let mut d = data.to_vec();
    if let Some(b) = d.last_mut() {
        *b ^= 1;
    }
    *data = d.into();
}

impl Rpc for Lying {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.inner.chain_id()
    }
    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        self.inner.block_number()
    }
    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>> {
        self.inner.header(tag)
    }
    fn logs<'a>(&'a self, f: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            let mut logs = self.inner.logs(f).await?;
            if let Some(l) = logs.iter_mut().find(|l| l.block_number == self.block) {
                forge(&mut l.data);
            }
            Ok(logs)
        })
    }
    fn receipts(
        &self,
        hash: chainlite::B256,
    ) -> BoxFuture<'_, Result<Option<Vec<BlockReceipt>>, RpcError>> {
        Box::pin(async move {
            let mut receipts = self.inner.receipts(hash).await?;
            let header = self.inner.header(BlockTag::Number(self.block)).await?;
            if header.is_some_and(|h| h.hash == hash)
                && let Some(rs) = &mut receipts
                && let Some(l) = rs
                    .iter_mut()
                    .flat_map(|r| r.logs.iter_mut())
                    .find(|l| l.address == token())
            {
                forge(&mut l.data);
            }
            Ok(receipts)
        })
    }
}

#[tokio::main]
async fn main() -> chainlite::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let url = std::env::var("CHAINLITE_RPC").expect("set CHAINLITE_RPC");
    let trusted = std::env::var("TRUSTED_RPC").unwrap_or_else(|_| url.clone());
    let span: u64 = std::env::var("SPAN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let token = token();
    let sig = "event Transfer(address indexed from, address indexed to, uint256 value)";
    let rpc = Arc::new(HttpRpc::new(vec![url.clone()])?);
    let head = rpc.block_number().await?;
    let (from, to) = (head - span - 100, head - 101);
    println!("verifying blocks {from}..={to} ({span} blocks)");

    // 1. Honest RPC.
    let path =
        std::env::temp_dir().join(format!("chainlite-verify-check-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let t = Instant::now();
    let db = ChainLite::open(&path)
        .rpc(url.clone())
        .verify(trusted.clone())
        .watch(token, [sig])
        .from_block(from)
        .block_range(5, 10)
        .start()
        .await?;
    while db.status().next_block <= to {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let st = db.status();
        println!("  … next_block {} error {:?}", st.next_block, st.last_error);
    }
    let st = db.status();
    println!(
        "phase 1: verified sync of {span} blocks took {:.1?}; last_error {:?}; verified_from {:?}",
        t.elapsed(),
        st.last_error,
        db.stats()?.verified_from
    );
    let stored: BTreeSet<(u64, u64)> = db
        .events("Transfer")
        .blocks(from..=to)
        .all()?
        .iter()
        .map(|e| e.key())
        .collect();
    let mut direct = BTreeSet::new();
    let mut b = from;
    while b <= to {
        let e = (b + 9).min(to);
        let f = LogFilter {
            addresses: vec![token],
            topic0: vec![keccak256("Transfer(address,address,uint256)")],
            blocks: BlockSelector::Range { from: b, to: e },
        };
        direct.extend(
            rpc.logs(&f)
                .await?
                .iter()
                .map(|l| (l.block_number, l.log_index)),
        );
        b = e + 1;
    }
    println!(
        "phase 1: {} events, direct eth_getLogs {}; missing {}, extra {}",
        stored.len(),
        direct.len(),
        direct.difference(&stored).count(),
        stored.difference(&direct).count()
    );
    db.shutdown().await;
    std::fs::remove_file(&path).ok();

    // 2. Lying RPC: one USDC log in the middle of the range is changed.
    let target = *direct.iter().nth(direct.len() / 2).map(|(b, _)| b).unwrap();
    let lying = Lying {
        inner: Arc::clone(&rpc),
        block: target,
    };
    let db = ChainLite::open(&path)
        .rpc_client(lying)
        .verify(trusted)
        .watch(token, [sig])
        .from_block(from)
        .block_range(5, 10)
        .start()
        .await?;
    let deadline = Instant::now() + Duration::from_secs(120);
    let rejected = loop {
        if let Some(e) = db.status().last_error
            && e.contains("verification failed")
        {
            break Some(e);
        }
        if Instant::now() > deadline {
            break None;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    tokio::time::sleep(Duration::from_secs(3)).await;
    println!("phase 2: forged a log in block {target}; rejected: {rejected:?}");
    println!(
        "phase 2: next_block {} (must be <= {target}); events stored at/after it: {}",
        db.status().next_block,
        db.events("Transfer").blocks(target..).count()?
    );
    db.shutdown().await;
    std::fs::remove_file(&path).ok();
    Ok(())
}
