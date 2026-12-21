//! Runs without any network: an in-memory chain, a sync, a query, a reorg.
//!
//! ```sh
//! cargo run --example offline_demo
//! ```

use chainlite::mock::{MockChain, MockLog};
use chainlite::{ChainLite, Notification, U256, address};

#[tokio::main]
async fn main() -> chainlite::Result<()> {
    let chain = MockChain::new(1);
    let token = address!("0x00000000000000000000000000000000000000aa");
    let alice = address!("0x00000000000000000000000000000000000000a1");
    let bob = address!("0x00000000000000000000000000000000000000b0");
    for n in 1..=100u64 {
        let to = if n % 10 == 0 { alice } else { bob };
        chain.mine(vec![MockLog::erc20_transfer(token, bob, to, U256::from(n))]);
    }

    let dir = std::env::temp_dir().join("chainlite-offline-demo.db");
    let _ = std::fs::remove_file(&dir);
    let db = ChainLite::open(&dir)
        .rpc_client(chain.clone())
        .watch(
            token,
            ["event Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .from_block(0)
        .poll_interval(std::time::Duration::from_millis(20))
        .start()
        .await?;
    db.wait_for_block(100).await?;
    let to_alice = db.events("Transfer").where_eq("to", alice).all()?;
    println!(
        "{} transfers to alice, last: {}",
        to_alice.len(),
        to_alice.last().unwrap()
    );

    let mut sub = db.subscribe("Transfer");
    chain.reorg(3); // blocks 98..=100 disappear
    chain.mine(vec![MockLog::erc20_transfer(
        token,
        alice,
        bob,
        U256::from(999),
    )]);
    chain.mine_empty(3);
    db.wait_for_block(101).await?;
    while let Some(n) = sub.try_next() {
        match n {
            Notification::New(ev) => println!("+ {ev}"),
            Notification::Reverted(ev) => println!("- {ev}"),
        }
    }
    println!(
        "{} transfers to alice after the reorg",
        db.events("Transfer").where_eq("to", alice).count()?
    );
    Ok(())
}
