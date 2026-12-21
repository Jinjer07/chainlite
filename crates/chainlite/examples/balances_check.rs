//! Checks balances against a real network (release check, not a tutorial).
//!
//! ```sh
//! CHAINLITE_RPC=https://... SPAN=300 cargo run --release --example balances_check
//! ```
//!
//! Syncs USDC `Transfer` events from `head - SPAN` with [`Aggregate::balances`], then, for
//! the 25 largest holders and the 25 most active addresses of that span, compares each stored
//! balance (the change over the span) with `balanceOf` at the last synced block minus
//! `balanceOf` at the block before the first one, read with `eth_call` (needs an archive node).
//! Does the same for `balance_at` at two blocks inside the span.

use std::time::{Duration, Instant};

use chainlite::{Address, Aggregate, ChainLite, I256, U256, address};
use serde_json::{Value, json};

const USDC: Address = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
const TRANSFER: &str = "event Transfer(address indexed from, address indexed to, uint256 value)";

async fn call(http: &reqwest::Client, url: &str, method: &str, params: Value) -> Value {
    for attempt in 0.. {
        let r: Value = http
            .post(url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .expect("request")
            .json()
            .await
            .expect("json");
        if let Some(v) = r.get("result") {
            return v.clone();
        }
        assert!(attempt < 20, "{method}: {r}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    unreachable!()
}

async fn balance_of(http: &reqwest::Client, url: &str, holder: Address, block: u64) -> U256 {
    let data = format!("0x70a08231{:0>64}", hex(holder.as_slice()));
    let r = call(
        http,
        url,
        "eth_call",
        json!([{"to": USDC, "data": data}, format!("0x{block:x}")]),
    )
    .await;
    r.as_str().unwrap().parse().unwrap()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[tokio::main]
async fn main() {
    let url = std::env::var("CHAINLITE_RPC").expect("set CHAINLITE_RPC");
    let span: u64 = std::env::var("SPAN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    let http = reqwest::Client::new();
    let head = u64::from_str_radix(
        call(&http, &url, "eth_blockNumber", json!([]))
            .await
            .as_str()
            .unwrap()
            .trim_start_matches("0x"),
        16,
    )
    .unwrap();
    let from = head - span;
    let dir = tempfile_dir();
    let path = dir.join("balances.db");
    let started = Instant::now();
    let db = ChainLite::open(&path)
        .rpc(url.clone())
        .watch(USDC, [TRANSFER])
        .from_block(from)
        .aggregate(Aggregate::balances("Transfer"))
        .start()
        .await
        .expect("start");
    let st = db.wait_synced().await.expect("sync");
    db.shutdown().await;
    let last = st.next_block - 1;
    let db = ChainLite::open_readonly(&path).expect("reopen");
    let events = db.events("Transfer").count().unwrap();
    let holders = db.aggregate("balances").all().unwrap().len();
    println!(
        "synced {from}..={last}: {events} transfers, {holders} addresses, {:.1?}",
        started.elapsed()
    );

    let mut check: Vec<Address> = db
        .aggregate("balances")
        .top(25)
        .unwrap()
        .iter()
        .map(|r| r.key_address())
        .collect();
    for r in db.aggregate("balances").most_frequent(25).unwrap() {
        if !check.contains(&r.key_address()) {
            check.push(r.key_address());
        }
    }
    check.retain(|a| *a != Address::ZERO);
    let mut bad = 0;
    for a in &check {
        let stored = db.balance(USDC, *a).unwrap();
        let before = balance_of(&http, &url, *a, from - 1).await;
        let after = balance_of(&http, &url, *a, last).await;
        let actual = I256::from_raw(after).wrapping_sub(I256::from_raw(before));
        if stored != actual {
            bad += 1;
            println!("MISMATCH {a}: stored {stored}, chain {actual}");
        }
        for mid in [from + span / 3, from + 2 * span / 3] {
            let stored = db.balance_at(USDC, *a, mid).unwrap();
            let then = balance_of(&http, &url, *a, mid).await;
            let actual = I256::from_raw(then).wrapping_sub(I256::from_raw(before));
            if stored != actual {
                bad += 1;
                println!("MISMATCH {a} at {mid}: stored {stored}, chain {actual}");
            }
        }
    }
    println!(
        "{} addresses checked against balanceOf at 3 blocks each, {bad} mismatches",
        check.len()
    );
    std::fs::remove_dir_all(&dir).ok();
    assert_eq!(bad, 0);
}

fn tempfile_dir() -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("chainlite-balances-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    d
}
