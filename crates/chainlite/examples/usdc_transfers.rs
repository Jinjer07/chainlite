//! Index USDC transfers on Ethereum mainnet and query incoming transfers of an address.
//!
//! ```sh
//! CHAINLITE_RPC=https://your-provider/... cargo run --example usdc_transfers
//! ```

use chainlite::{ChainLite, address};

#[tokio::main]
async fn main() -> chainlite::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("chainlite=info")
        .init();
    let rpc =
        std::env::var("CHAINLITE_RPC").expect("set CHAINLITE_RPC to an Ethereum mainnet RPC URL");

    let usdc = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
    let binance = address!("0x28C6c06298d514Db089934071355E5743bf21d60");

    let db = ChainLite::open("usdc.db")
        .rpc(rpc)
        .watch(
            usdc,
            ["event Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .from_block(21_000_000)
        .block_range(500, 5_000)
        .start()
        .await?;

    // Index the first 1 000 blocks, then query the local file.
    db.wait_for_block(21_001_000).await?;
    let incoming = db
        .events("Transfer")
        .where_eq("to", binance)
        .blocks(..=21_001_000)
        .all()?;
    println!(
        "{} transfers to {binance} in blocks 21000000..=21001000",
        incoming.len()
    );
    for ev in incoming.iter().take(10) {
        println!("  {ev}");
    }
    Ok(())
}
