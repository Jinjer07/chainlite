# ChainLite

**Blockchain data in your Rust app: one line in `Cargo.toml`, no server.**

ChainLite is an embedded EVM event indexer. It downloads the events of the contracts you
care about into a single local file, keeps that file up to date in the background, survives
restarts and chain reorganisations, and answers queries in milliseconds — without Postgres,
Docker or a separate service.

> Think *SQLite for blockchain data*. Server indexers such as rindexer are the Postgres.

> **0.3:** [typed events](#typed-events) declared with `sol!`,
> [new blocks over WebSocket](#new-blocks-over-websocket), and a watch list you can
> [change](#changing-what-you-watch) on an existing file. Since 0.2, with the `verify`
> feature, every stored log is checked against headers from a trusted light client — see
> [Verification](#verification).

## Quick start

```toml
[dependencies]
chainlite = "0.3"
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

## Features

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

## Typed events

Declare events with `chainlite::sol!` (alloy's `sol!`, no extra
dependency) and get Rust structs instead of field lookups by name:

```rust,ignore
chainlite::sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

let db = ChainLite::open("usdc.db")
    .rpc(url)
    .watch_event::<Transfer>(usdc)        // same as .watch(usdc, ["event Transfer(…)"])
    .start()
    .await?;

for t in db.events_of::<Transfer>().where_eq("to", me).newest_first().limit(20).all()? {
    println!("{} sent {} at block {}", t.from, t.value, t.block_number); // t: Typed<Transfer>
}

let mut live = db.subscribe_to::<Transfer>();
while let Some(Notification::New(t)) = live.next().await {
    println!("{} -> {}: {}", t.from, t.to, t.value);
}
```

`Typed<E>` dereferences to the event (`t.value`) and carries where it happened
(`block_number`, `tx_hash`, `log_index`, `status`…). Typed and string-based access work on
the same file: `events_of::<Transfer>()` also reads a file that watches the short
`Transfer(address,address,uint256)`, and any `Event` converts with `ev.decode::<Transfer>()`.
A type whose `indexed` flags differ from what the file stores is refused with
`Error::Config` rather than decoded wrongly.

## CLI

```sh
cargo install --path crates/chainlite-cli

chainlite sync  --db usdc.db --rpc $RPC --from-block 21000000 \
  --watch '0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48=event Transfer(address indexed from, address indexed to, uint256 value)'
chainlite query --db usdc.db --event Transfer --where to=0x28C6… --limit 20 --csv
chainlite stats --db usdc.db
chainlite compact --db usdc.db     # stop `sync` first; shrinks the file in place

# verified sync: headers from a local Helios node (the CLI is built with `verify`)
chainlite sync --db usdc.db --rpc $RPC --verify-rpc http://127.0.0.1:8545 --watch '…'
```

## Changing what you watch

The watch list of a file is not fixed. Reopen it with more contracts or events and their
history is downloaded in the background while the main sync keeps following the chain:

```rust,ignore
let db = ChainLite::open("tokens.db")
    .rpc(url)
    .watch(usdc, [TRANSFER])                       // already in the file
    .watch(usdt, [TRANSFER])                       // new: history from the file's first block
    .watch_from(dai, [TRANSFER], 21_000_000)       // new: history from block 21 000 000
    .start()
    .await?;
db.wait_backfilled().await?;                       // optional: until the history is in
```

`stats().backfill` shows the progress, and it survives restarts. Until it is done, queries
for the new contracts miss their older events. Reorgs are handled as usual: history is only
written while the stored chain tip is still canonical.

Leaving a contract or event out is refused with `Error::Unwatched`, so data is never lost by
accident; `.drop_unwatched()` deletes its events. Changing an event's parameter names or
`indexed` flags counts as removing it and adding it again (its history is reloaded).

```sh
chainlite sync --db tokens.db --rpc $RPC --watch "$USDC" --watch "$USDT" --new-from 21000000
chainlite sync --db tokens.db --rpc $RPC --watch "$USDC" --drop-unwatched   # USDT removed
```

Checked on mainnet: a file of USDC transfers reopened with USDT; both match `eth_getLogs`
exactly (5,877 and 7,060 events over 63 blocks).

## New blocks over WebSocket

By default ChainLite asks the RPC for the head every `poll_interval` (2 s). With the `ws`
feature it subscribes to new blocks instead (`eth_subscribe("newHeads")`) and stores their
events about as soon as they appear, without requests in between:

```toml
chainlite = { version = "0.3", features = ["ws"] }
```

```rust,ignore
let db = ChainLite::open("usdc.db")
    .rpc("https://eth-mainnet.example/KEY")
    .ws("wss://eth-mainnet.example/KEY")
    .watch_event::<Transfer>(usdc)
    .start()
    .await?;
```

The subscription only says *when* to look: blocks, logs and reorg checks still go through
`rpc`. If the socket drops, ChainLite polls until it reconnects; `db.status().subscribed`
shows the current mode. On mainnet a block was stored about 0.2 s after it was announced.
CLI: `chainlite sync --ws wss://…`.

## Verification

An RPC provider can return events that never happened, change their values or leave some
out, and an indexer that stores what it is given cannot tell. With the `verify` feature
ChainLite checks every block before storing it:

```toml
chainlite = { version = "0.3", features = ["verify"] }
```

```rust,ignore
let db = ChainLite::open("usdc.db")
    .rpc("https://eth-mainnet.example/…")     // data: any provider
    .verify("http://127.0.0.1:8545")          // headers: a local Helios light client
    .watch(usdc, ["event Transfer(address indexed from, address indexed to, uint256 value)"])
    .start()
    .await?;
```

1. The **header** of each block comes from the trusted node — run
   [Helios](https://github.com/a16z/helios), which checks headers against the beacon chain's
   sync committee, so trusting it means trusting Ethereum consensus, not a company. The
   provider's block hash must match it.
2. If the block has events of a watched contract, all its **receipts** are fetched
   (`eth_getBlockReceipts`) and their Merkle-Patricia trie root is recomputed; it must equal
   the header's `receiptsRoot`. The watched events taken from those receipts must equal what
   `eth_getLogs` returned — same count, contracts, topics, data and positions.
3. If the provider says the block has none, the header's **`logsBloom`** must rule out every
   watched (contract, event) pair; otherwise the receipts are checked as in 2, so a hidden
   event is caught too.

A block that fails is not stored: the sync reports `Error::Verification` in
`status().last_error`, retries, and goes on once the data is right (for example after a
fail-over to an honest URL). `stats().verified_from` tells from which block the file is
verified; opening it without `verify` clears the mark.

Checked on Ethereum mainnet (USDC, all transaction types up to EIP-7702): recomputed roots
match every header, verified events match `eth_getLogs` exactly, and a single changed byte in
one log is rejected. Run it yourself with `examples/verify_check.rs`.

**Cost:** one header request to the trusted node per block, plus one receipts download per
block that has watched events. For a busy contract such as USDC that is every block, so the
speed is set by how many `eth_getBlockReceipts` calls the provider allows: a free Alchemy
plan serves about one per second after a short burst, and verified sync of USDC ran at
0.75–0.9 blocks/s there (100 blocks in 110–135 s; 235 s before this change). Up to 32 blocks are checked at once; `HttpRpc`
sends fewer requests at a time while the provider answers `429` and waits out short pauses
rather than long backoffs, so the allowance stays in use. Contracts with sparse events are
mostly checked by the bloom alone.

**Not covered:** the transaction hash of an event (it is not part of the receipts trie);
blocks before Byzantium (2017), whose receipts carry no status; `eth_getBlockReceipts` must
be supported by the provider.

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
| **ChainLite** | ✓ | ✓ (one file) | ✓ (`verify` feature) |

## Limitations

- Without the `verify` feature, trusts the RPC provider.
- One network per file.
- Reorgs deeper than the stored history (128 recent blocks) stop the sync with
  `Error::DeepReorg`; use `Finality::Confirmations` or `Finalized` on chains where that matters.
- No WASM.

## Roadmap

- **v0.2** ✓ — verification against trusted headers (`verify` feature).
- **v0.3** ✓ — changing the watch list of an existing file; typed events via `sol!`;
  new blocks over WebSocket (`ws` feature).
- Later — derived tables (e.g. balances), several networks per file, CSV/Parquet export.

## Development

```sh
cargo test --workspace      # unit, integration (MockChain + fake HTTP node) and doc tests
cargo clippy --workspace --all-targets
```

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT) at your
option.
