//! ERC-721 transfers of a collection. The short signature works because indexed parameters
//! are inferred from the number of topics (ERC-721 indexes all three).
//!
//! ```sh
//! CHAINLITE_RPC=https://your-provider/... cargo run --example nft_sales
//! ```

use chainlite::{ChainLite, address};

#[tokio::main]
async fn main() -> chainlite::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("chainlite=info")
        .init();
    let rpc = std::env::var("CHAINLITE_RPC").expect("set CHAINLITE_RPC");
    let bayc = address!("0xBC4CA0EdA7647A8aB7C2061c2E118A18a936f13D");

    let db = ChainLite::open("bayc.db")
        .rpc(rpc)
        .watch(bayc, ["Transfer(address,address,uint256)"]) // fields: arg0, arg1, arg2
        .from_block(21_000_000)
        .start()
        .await?;
    db.wait_for_block(21_010_000).await?;

    let token_id = 1234u64;
    for ev in db.events("Transfer").where_eq("arg2", token_id).all()? {
        println!("token {token_id}: {ev}");
    }
    Ok(())
}
