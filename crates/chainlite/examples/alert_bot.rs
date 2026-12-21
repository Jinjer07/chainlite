//! A bot that reacts to large transfers and undoes its reaction when a reorg removes them.
//!
//! ```sh
//! CHAINLITE_RPC=https://your-provider/... cargo run --example alert_bot
//! ```

use chainlite::{ChainLite, Finality, Notification, U256, address};

#[tokio::main]
async fn main() -> chainlite::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("chainlite=warn")
        .init();
    let rpc = std::env::var("CHAINLITE_RPC").expect("set CHAINLITE_RPC");
    let usdt = address!("0xdAC17F958D2ee523a2206206994597C13D831ec7");
    let threshold = U256::from(1_000_000u64) * U256::from(1_000_000u64); // 1M USDT (6 decimals)

    let db = ChainLite::open("alerts.db")
        .rpc(rpc)
        .watch(
            usdt,
            ["event Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .finality(Finality::Latest) // fastest; reorgs arrive as Notification::Reverted
        .start()
        .await?;

    let mut stream = db.subscribe("Transfer");
    while let Some(n) = stream.next().await {
        match n {
            Notification::New(ev) if ev.uint("value").is_some_and(|v| v >= threshold) => {
                println!("🚨 whale transfer: {ev}");
            }
            Notification::Reverted(ev) if ev.uint("value").is_some_and(|v| v >= threshold) => {
                println!("↩️  reorged away, ignore previous alert: {ev}");
            }
            _ => {}
        }
    }
    Ok(())
}
