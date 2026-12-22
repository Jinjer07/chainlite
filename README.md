# ChainLite

**SQLite for blockchain data.** ChainLite downloads the events of the contracts you choose into
one local file, keeps it up to date and answers queries in milliseconds. No Postgres, no Docker,
no server. Use it from the command line or inside a Rust app.

- Ethereum, Base, Optimism, Arbitrum, Polygon and other EVM networks, through any RPC URL
- Survives restarts and chain reorganisations without gaps or duplicates
- Token balances, sums and counts, also per hour or day
- Export to CSV, JSON and Parquet (DuckDB, pandas)
- Optional check of every event against trusted block headers

## Command line

Download the program for your system. On macOS or Linux, in a terminal:

```sh
# Mac with Apple silicon; Intel Mac: x86_64-apple-darwin
# Linux: x86_64-unknown-linux-musl or aarch64-unknown-linux-musl
P=chainlite-aarch64-apple-darwin
curl -L https://github.com/Jinjer07/chainlite/releases/latest/download/$P.tar.gz | tar xz
sudo install -d /usr/local/bin && sudo install $P/chainlite /usr/local/bin/
```

On Windows unpack
[this archive](https://github.com/Jinjer07/chainlite/releases/latest/download/chainlite-x86_64-pc-windows-msvc.zip)
and run `chainlite.exe` in a terminal. With Rust installed, on any system:
`cargo install chainlite-cli --locked`.

```sh
export CHAINLITE_DB=usdc.db CHAINLITE_RPC=https://ethereum-rpc.publicnode.com

# the last hour of USDC on Ethereum, about 30,000 events
chainlite sync --watch 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48=erc20 --since 1h --once

chainlite query --newest --limit 10 --decimals value=6      # the latest events
chainlite query --wallet 0x… --decimals value=6             # all a wallet sent and received
chainlite query --event Transfer --csv > transfers.csv      # or --json, --parquet FILE
```

Without `--once`, `sync` keeps following the chain. Stop it before you query the file: one
process at a time can use it. Free public nodes like this one serve recent blocks only and
limit requests: for a long history, or a busy token on a fast network such as Base, use a
provider with a key.

## Rust

```toml
[dependencies]
chainlite = "0.5"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use chainlite::{ChainLite, Notification, address};

#[tokio::main]
async fn main() -> chainlite::Result<()> {
    let usdc = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
    let me = address!("0x28C6c06298d514Db089934071355E5743bf21d60");

    let db = ChainLite::open("usdc.db")
        .rpc("https://eth.example-rpc.com")
        .watch(usdc, ["event Transfer(address indexed from, address indexed to, uint256 value)"])
        .from_block(21_000_000)
        .start()
        .await?;

    let incoming = db.events("Transfer").where_eq("to", me).all()?; // local, milliseconds

    let mut stream = db.subscribe("Transfer");                      // live events
    while let Some(n) = stream.next().await {
        match n {
            Notification::New(ev) => println!("new: {ev}"),
            Notification::Reverted(ev) => println!("reorged away: {ev}"),
        }
    }
    Ok(())
}
```

No RPC at hand? In a clone of this repository, `cargo run --example offline_demo` runs
everything against an in-memory chain.

## More

- **[Examples](https://github.com/Jinjer07/chainlite/blob/main/docs/EXAMPLES.md)**: history of a wallet, top receivers, volume per hour, DuckDB,
  live alerts
- **[Guide](https://github.com/Jinjer07/chainlite/blob/main/docs/GUIDE.md)**: [balances and aggregates](https://github.com/Jinjer07/chainlite/blob/main/docs/GUIDE.md#balances-and-aggregates),
  [typed events](https://github.com/Jinjer07/chainlite/blob/main/docs/GUIDE.md#typed-events), [all CLI commands](https://github.com/Jinjer07/chainlite/blob/main/docs/GUIDE.md#cli),
  [verification](https://github.com/Jinjer07/chainlite/blob/main/docs/GUIDE.md#verification), [file size and speed](https://github.com/Jinjer07/chainlite/blob/main/docs/GUIDE.md#how-it-works),
  [limitations](https://github.com/Jinjer07/chainlite/blob/main/docs/GUIDE.md#limitations)
- [API documentation](https://docs.rs/chainlite)
- [Changelog](https://github.com/Jinjer07/chainlite/blob/main/CHANGELOG.md)

## License

[Apache 2.0](https://github.com/Jinjer07/chainlite/blob/main/LICENSE-APACHE) or
[MIT](https://github.com/Jinjer07/chainlite/blob/main/LICENSE-MIT), at your option.
