# ChainLite

**Blockchain data in your Rust app: one line in `Cargo.toml`, no server.**

ChainLite is an embedded EVM event indexer. It downloads the events of the contracts you
care about into a single local file, keeps that file up to date in the background, survives
restarts and chain reorganisations, and answers queries in milliseconds — without Postgres,
Docker or a separate service.

> Think *SQLite for blockchain data*. Server indexers such as rindexer are the Postgres.

> ⚠️ **Beta (0.1.0-beta.1).** The file format and API may still change. Data is not yet
> verified against block headers — see the [roadmap](#roadmap).

## Quick start

```toml
[dependencies]
chainlite = "0.1.0-beta.1"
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

No RPC at hand? `cargo run --example offline_demo` runs everything against an in-memory chain.

## Features (v0.1)

- **One EVM network** (Ethereum, Base, Arbitrum, …) through any JSON-RPC URL; several URLs
  for fail-over.
- **Events of chosen contracts**, decoded from a Solidity signature — full
  (`event Transfer(address indexed from, …)`) or short (`Transfer(address,address,uint256)`,
  fields become `arg0`, `arg1`…, indexed params inferred from the topics).
- **One file** ([redb](https://github.com/cberner/redb), pure Rust, ACID).
- **Resumes after restart** from the last committed block — no duplicates, no gaps.
- **Reorg handling**: parent-hash checks near the head, rollback to the common ancestor,
  `Notification::Reverted` for every removed event.
- **Finality levels**: `Latest`, `Confirmations(n)`, `Finalized`; each event carries its
  `Status`.
- **Queries** by event, contract, block range and field value. Fields declared `indexed`
  (topics, e.g. `from`/`to`) use an index; other single-word fields (e.g. `value`) are
  matched by scanning the block range.
- **Subscriptions** to new and reverted events.
- **Robust RPC handling**: adaptive `eth_getLogs` ranges (halve on "too many results", grow on
  success), exponential backoff on HTTP 429 / 5xx / network errors.
- **Read-only mode** for scripts and test fixtures: `ChainLite::open_readonly("fixture.db")`.
- **`MockChain`** — an in-memory chain with reorgs and fault injection to test your own code.

## Queries

```rust
let q = db.events("Transfer")
    .contract(usdc)
    .where_eq("from", alice)
    .where_eq("to", bob)
    .blocks(21_000_000..=21_100_000)
    .newest_first()
    .limit(50)
    .all()?;

for ev in q {
    println!("{} {:?} {:?}", ev.block_number, ev.uint("value"), ev.status);
}
```

## CLI

```sh
cargo install --path crates/chainlite-cli

chainlite sync  --db usdc.db --rpc $RPC --from-block 21000000 \
  --watch '0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48=event Transfer(address indexed from, address indexed to, uint256 value)'
chainlite query --db usdc.db --event Transfer --where to=0x28C6… --limit 20 --csv
chainlite stats --db usdc.db
chainlite compact --db usdc.db     # stop `sync` first; shrinks the file in place
```

## How it works

```
RPC ──► synchroniser ──► reorg detector ──► ABI decoder ──► redb file ──► queries / subscriptions
        backfill: eth_getLogs over adaptive ranges
        follow:   block by block, parent_hash checked
```

| table       | key                                         | value                         |
|-------------|---------------------------------------------|-------------------------------|
| `meta`      | name                                        | format version, chain id, cursor |
| `blocks`    | number                                      | hash, parent, time (last 128 + blocks with events) |
| `events`    | `(block, log_index)`                        | raw log                       |
| `idx_event` | `selector ‖ block ‖ log_index`              | —                             |
| `idx_field` | `selector ‖ field ‖ value ‖ block ‖ log_index` (indexed params only) | — |

Events, index entries and the cursor of a batch are committed in **one transaction**.

### File size

redb grows its file sparsely: `ls -l` shows the file length, which can be up to twice the
space actually used; `du -h` shows the real disk use. Freed pages stay inside the file
until it is compacted:

- while syncing: `.compact_every(Duration::from_secs(6 * 3600), CompactMode::Full)` on the
  builder, `db.compact_now(CompactMode::Full).await`, or `chainlite sync … --compact-every 6h`.
  The sync is not stopped: it waits for the compaction (about a second per 100 MB) and goes on;
- on a closed file: `ChainLite::compact(path, CompactMode::Full)` or `chainlite compact --db FILE`.

On 1,000 mainnet blocks of USDC transfers (~175k events) online compaction took the disk use
from 99 MiB to 80 MiB (−19%) and held the sync for 0.86 s.

## Comparison

|            | embeds via Cargo | no external DB | verifies data |
|------------|:---:|:---:|:---:|
| rindexer   | partly | ✗ (Postgres/CSV) | ✗ |
| cryo       | ✓ | ✓ (files, batch) | ✗ |
| chaindexing| ✓ | ✗ (Postgres) | ✗ |
| Helios     | ✓ | ✓ | ✓ (but stores/searches nothing) |
| **ChainLite** | ✓ | ✓ (one file) | planned in v0.2 |

## Limitations

- Trusts the RPC provider (verification comes in v0.2).
- One network per file; the watched contracts are fixed when the file is created
  (changing them requires a new file).
- Reorgs deeper than the stored history (128 recent blocks) stop the sync with
  `Error::DeepReorg`; use `Finality::Confirmations` or `Finalized` on chains where that matters.
- Polling only (no WebSocket subscriptions yet). No WASM.

## Roadmap

- **v0.2** — verification: Helios-verified headers, receipts trie vs `receiptsRoot`,
  `logsBloom` skipping; feature flag `verify`; "lying RPC" demo.
- **v0.3** — several networks per file, derived tables (e.g. balances), CSV/Parquet export,
  typed events via alloy's `sol!`.

## Development

```sh
cargo test --workspace      # unit, integration (MockChain + fake HTTP node) and doc tests
cargo clippy --workspace --all-targets
```

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT) at your
option.
