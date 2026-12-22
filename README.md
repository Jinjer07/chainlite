# ChainLite

**Blockchain data in your Rust app: one line in `Cargo.toml`, no server.**

ChainLite is an embedded EVM event indexer. It downloads the events of the contracts you
care about into a single local file, keeps that file up to date in the background, survives
restarts and chain reorganisations, and answers queries in milliseconds — without Postgres,
Docker or a separate service.

> Think *SQLite for blockchain data*. Server indexers such as rindexer are the Postgres.

> **0.5:** sums and counts [per hour or day](#balances-and-aggregates),
> [export to Parquet](#export-to-parquet), and [verification](#verification) of every stored
> log against trusted headers on Base and Optimism too. Files from 0.2 on are upgraded when
> opened; versions before 0.4 cannot open them afterwards, nor those before 0.5 files with
> hourly or daily rows.

## Quick start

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
- **Balances and aggregates**: token balances, sums and counts, grouped by a field and per
  hour or day, kept up to date during sync and undone on reorgs — see [Balances and aggregates](#balances-and-aggregates).
- **Robust RPC handling**: adaptive `eth_getLogs` ranges (halve on "too many results", grow on
  success), exponential backoff on HTTP 429 / 5xx / network errors.
- **Export** to [Parquet](#export-to-parquet), CSV and JSON.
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

Queries are lazy: `limit`, `first` and `newest_first` read only the events they return,
conditions on several indexed fields are intersected in the index, and `count` does not
touch the events when the index can answer. On a file of 300,000 transfers
(`examples/query_bench.rs`):

| query | 0.3.1 | 0.4 |
|---|---:|---:|
| `count()` | 277 ms | 9.5 ms |
| newest 10 | 9.3 ms | 0.011 ms |
| `from` + `to` | 30 ms | 0.16 ms |
| `all()` | 277 ms | 291 ms |

`involving` finds an address in any `address` field: `db.events("Transfer").involving(alice)`
is every transfer from or to her, each once.

`for_each` passes events one at a time, for results that do not fit in memory:

```rust
db.events("Transfer").for_each(|ev| {
    writeln!(out, "{} {:?}", ev.block_number, ev.uint("value"))?;
    Ok::<_, Box<dyn std::error::Error>>(())
})?;
```

## Export to Parquet

For DuckDB, pandas, Polars, Spark and the like, with the `parquet` feature
(`chainlite = { version = "0.5", features = ["parquet"] }`) or the CLI:

```rust
let n = db.events("Transfer").blocks(21_000_000..)
    .write_parquet(std::fs::File::create("transfers.parquet")?)?;

let volume = db.aggregate("volume");
volume.write_parquet(&volume.all()?, std::fs::File::create("volume.parquet")?)?;
```

```sql
-- DuckDB
SET timezone = 'UTC';   -- otherwise days are those of your time zone
SELECT date_trunc('day', "timestamp") AS day, count(*), sum(value::HUGEINT) / 1e6 AS usdc
FROM 'transfers.parquet' GROUP BY day ORDER BY day;
```

- Columns: `event`, `block`, `timestamp`, `log_index`, `tx_hash`, `contract`, then the fields.
  `timestamp` is empty for events whose block time is not known.
- Integers above 64 bits (`uint256`) are decimal text, so nothing is lost: no Parquet type
  that these tools read holds them. Cast them where needed: `value::HUGEINT` in DuckDB (up to
  1.7 · 10³⁸), `df["value"].map(int)` in pandas.
- Addresses, hashes and bytes are `0x…` text; arrays and tuples are JSON.
- Any number of events: rows are written in groups, not collected first. A million generated
  transfers took 2.4 s and 68 MB (227 MB as CSV).

## Balances and aggregates

Derived tables are updated in the same transaction as the events, so they never disagree
with them; a reorg subtracts what it removes.

```rust
use chainlite::{Aggregate, ChainLite};

let db = ChainLite::open("usdc.db")
    .rpc(rpc_url)
    .watch(usdc, ["event Transfer(address indexed from, address indexed to, uint256 value)"])
    .aggregate(Aggregate::balances("Transfer"))                        // +value to `to`, -value from `from`
    .aggregate(Aggregate::sum("sent", "Transfer", "value").by("from")) // volume per sender
    .aggregate(Aggregate::count("transfers", "Transfer"))              // per contract
    .start()
    .await?;

let balance = db.balance(usdc, alice)?;                                // I256
for row in db.aggregate("balances").contract(usdc).top(10)? {
    println!("{} {}", row.key_address(), row.sum);
}
let n = db.aggregate("transfers").contract(usdc).total()?.map_or(0, |r| r.count);
let alice_sent = db.aggregate("sent").contract(usdc).get(alice)?;

// the same at the end of any past block of the file
let then = db.balance_at(usdc, alice, 21_000_000)?;
let sent_then = db.aggregate("sent").contract(usdc).get_at(alice, 21_000_000)?;
```

Add `.per(Period::Hour)` or `.per(Period::Day)` for a row per hour or day (UTC):

```rust
use chainlite::{Aggregate, Period};

    .aggregate(Aggregate::sum("volume", "Transfer", "value").per(Period::Day))
    .aggregate(Aggregate::sum("sent hourly", "Transfer", "value").by("from").per(Period::Hour))

for day in db.aggregate("volume").contract(usdc).all()? {
    println!("{:?} {} transfers, {}", day.period_start, day.count, day.sum);
}
let hour = 1_767_225_600;                                              // Unix time the hour starts at
let top = db.aggregate("sent hourly").time(hour..=hour).top(10)?;      // the largest senders of that hour
let alice_by_hour = db.aggregate("sent hourly").series(alice)?;        // one address over time
```

- Every row is keyed by contract, period (if any) and group, and holds a count and a signed 256-bit sum.
- Balances come from the indexed history only. For true balances start the file at the
  token's deployment; otherwise they are changes since the first block (and can be
  negative, like the zero address's, which mints draw from).
- Past values (`balance_at`, `get_at`, `total_at`) store nothing extra: the events after the
  block are subtracted from the current row, so recent blocks are the fastest. The group
  field must be `indexed`. They are not available for aggregates per hour or day.
- Hours and days without events have no row. The time is that of the event's block. Most
  providers send it with the logs; for those that do not (Arbitrum's public node sends 0),
  one more request is made for every block with events, which makes the first sync slower.
- A file with hourly or daily rows cannot be opened by releases before 0.5.
- While the history of an added contract is loading, its rows are partial
  (`wait_backfilled` waits for it).
- Aggregates are part of the configuration, like watches: one added to an existing file is
  computed from the stored events when it opens, a changed one is recomputed, one left out is
  deleted. Dropping a watched contract recomputes them all.
- `Aggregate::balances_of::<Transfer>()` takes a [`sol!`](#typed-events) event;
  `balances_with("Transfer", "arg0", "arg1", "arg2")` suits short signatures.
- Checked on mainnet: over 300 blocks of USDC (about 29,000 transfers) the stored balance
  changes of the 47 largest and most active addresses, at the end and at two past blocks,
  equalled those of `balanceOf` read with `eth_call` (`examples/balances_check.rs`).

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
cargo install chainlite-cli --locked

export CHAINLITE_RPC=https://…      # instead of --rpc: keeps a key out of the shell history
export CHAINLITE_DB=usdc.db         # instead of --db

chainlite sync --watch 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48=erc20 --since 7d
                                    # or --from-block 21000000; neither: only new events
chainlite sync                      # next time: goes on with what the file watches
chainlite stats                     # what is in the file, and how far it is synced (--json)

chainlite query --event Transfer --where to=0x28C6… --limit 20 --csv
chainlite query --wallet 0x28C6… --decimals value=6     # all it sent and received; 1500000 as 1.5
chainlite query --event Transfer --since 24h --count    # just the number
chainlite query --since 24h --newest                    # or 2026-12-22, 2026-12-22T15:00
chainlite query --event Transfer --json > transfers.jsonl            # any size
chainlite query --event Transfer --parquet transfers.parquet

chainlite completions zsh > ~/.zfunc/_chainlite         # also bash, fish, powershell
```

`--watch` takes `erc20`, `erc721`, one of their events (`erc20.Transfer`), or any declaration:
`'0x…=event Transfer(address indexed from, address indexed to, uint256 value)'`. With `--watch`
the command line is the whole configuration; without it, the file's own is used, and
`--balances`, `--sum` and `--count` add to it. `--quiet` prints no events.

```sh
# balances and aggregates: kept during sync, read offline
chainlite sync --db usdc.db --rpc $RPC --watch '…' \
  --balances Transfer --sum 'sent=Transfer.value by from' --count 'transfers=Transfer'
chainlite balances  --db usdc.db --top 20 --decimals 6         # or --holder 0x…; --csv
                                   # --token 0xA0b8… if the file watches several contracts
chainlite aggregate --db usdc.db sent --top 10 --csv           # no name: lists aggregates

# per hour or day (UTC)
chainlite sync --db usdc.db --rpc $RPC --watch '…' \
  --sum 'volume=Transfer.value per day' --sum 'sent_hourly=Transfer.value by from per hour'
chainlite aggregate --db usdc.db volume --since 2026-12-01 --csv   # or --parquet FILE
chainlite aggregate --db usdc.db sent_hourly --key 0x28C6…     # one address over time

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

To change nothing, or only add, `.resume()` takes over what the file already watches and
aggregates: `ChainLite::open("tokens.db").rpc(url).resume().start()`.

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
chainlite = { version = "0.5", features = ["ws"] }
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
chainlite = { version = "0.5", features = ["verify"] }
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
   provider's block hash must match it. On Base and Optimism use `helios opstack --network
   base` (or `op-mainnet`), where the header is as trustworthy as the network's sequencer.
   For other networks, run a node of your own.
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
one log is rejected. The same holds on Base, Optimism, Arbitrum and Polygon, there with
another provider's headers instead of Helios. Run it yourself with `examples/verify_check.rs`.

**Cost:** one header request to the trusted node per block, plus one receipts download per
block that has watched events. For a busy contract such as USDC that is every block, so the
speed is set by how many `eth_getBlockReceipts` calls the provider allows: a free Alchemy
plan serves about one per second after a short burst, and verified sync of USDC ran at
0.75–0.9 blocks/s there (100 blocks in 110–135 s; 235 s before 0.3.1). Up to 32 blocks
are checked at once; `HttpRpc`
sends fewer requests at a time while the provider answers `429` and waits out short pauses
rather than long backoffs, so the allowance stays in use. Contracts with sparse events are
mostly checked by the bloom alone. Following USDC on Base takes about 20 requests a second
(5 blocks, 4 requests each); a free public endpoint allowed fewer, and the sync fell behind.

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
| `aggregates`| `hash(name) ‖ contract ‖ group`             | count, sum                    |

Events, index entries, aggregate rows and the cursor of a batch are committed in **one
transaction**.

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

### Large files

Measured with generated transfers (`examples/big_file.rs`, no network) on a laptop with 8 GB
of memory:

| | 1 million events | 10 million events |
|---|---:|---:|
| file (`ls -l`, not compacted) | 0.7 GB | 6.4 GB |
| first sync, not counting the network | 8 s | about 2 min |
| open after a crash | 0.02 s | 0.04 s |
| newest 10 events | 0.02 ms | 0.02 ms |
| computing balances for an existing file | 3 s | 46 s |

While the sync is far behind the head, it stores events first and adds the index by field
values in sorted passes, the last one just before `wait_synced` returns. Queries are complete
all the time; until a pass is done, `where_eq` reads the events not indexed yet, about 0.4 s
per million of them. A pass sorts through a temporary file next to the database, about 160
bytes per transfer. Aggregates are kept up to date with every batch and slow a first sync
down: for a long history, add them once the file is synced.

Peak memory was about 600 MB. The page cache is 128 MiB of it, `.cache_size(bytes)` changes
it. A full `count()` of 10 million events takes 10 to 20 s when the file is not in memory.

### Networks

Checked against live nodes with USDC transfers, comparing the stored events with those of
another provider (`examples/live_check.rs`):

| Network | Blocks per second | Follows the head | `verify` |
|---|---|---|---|
| Ethereum | 0.08 | ✓ | ✓ |
| Polygon | 0.7 | ✓ | ✓ |
| Arbitrum One | 3.7 | ✓ | ✓ |
| Base | 5 | ✓ | ✓ |
| Optimism | 0.5 | ✓ | ✓ |

Free public endpoints are fine for a try, but some refuse `eth_getLogs`, limit it to 100
blocks or allow only a few requests per second. Use a provider with a key for long histories.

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
- One process at a time can use a file: stop the sync to query it from the CLI, or query from
  the program that syncs.
- No WASM.

## Roadmap

- **v0.2** ✓ — verification against trusted headers (`verify` feature).
- **v0.3** ✓ — changing the watch list of an existing file; typed events via `sol!`;
  new blocks over WebSocket (`ws` feature).
- **v0.4** ✓ — balances, sums and counts kept during sync; lazy queries; streaming export.
- **v0.5** ✓ — aggregates per hour or day, Parquet export, `verify` on Base and Optimism.
- Later — several networks per file.

## Development

```sh
cargo test --workspace      # unit, integration (MockChain + fake HTTP node) and doc tests
cargo clippy --workspace --all-targets
```

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT) at your
option.
