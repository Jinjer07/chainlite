# Changelog

All notable changes are documented here. The project follows [Semantic Versioning](https://semver.org).

## [Unreleased]

### Added
- Programs to download for macOS, Linux and Windows with every release; no Rust needed.

## [0.5.4] — 2026-12-23

### Fixed
- Killed in the instant it created its file, ChainLite could, rarely, leave one behind that it
  refused to open ("magic number mismatch"). A new file now gets its name only once it is
  complete. If you have such a file, delete it: nothing was stored in it yet.

## [0.5.3] — 2026-12-22

### Fixed
- On a fast network (Base) with a provider that limits requests, the sync could stay about 70
  blocks behind the head forever, and `sync --once` never ended. Near the head the logs of up
  to 16 blocks are now one request instead of 16. Blocks at the end of the answer without
  events are still asked for one by one until they are 15 seconds old, as a node that lags
  behind would leave events out; contracts with rare events therefore gain less.

### Changed
- A short README; details moved to `docs/GUIDE.md`, ready-made commands to `docs/EXAMPLES.md`.

## [0.5.2] — 2026-12-22

### Added
- `Query::involving(address)`: every event with an address in any of its `address` fields,
  e.g. the transfers from a wallet and to it, each once. In the CLI: `query --wallet 0x…`.
- `Builder::from_time` starts a new file at a time instead of a block number. In the CLI:
  `sync --since 7d`.
- CLI:
  - `query --count` prints only the number of events.
  - `query --decimals value=6` prints 1500000 as 1.5, also with `--csv`.
  - `balances` needs no `--token` if the file watches one contract, and has `--csv`.
  - `stats --json` for scripts and monitoring; `stats` tells how many blocks the file is
    behind the head it has seen.
  - `sync` says so when nothing has been loaded for 15 seconds, e.g. because the node refuses
    the requests.

## [0.5.1] — 2026-12-22

### Added
- `Builder::resume` goes on with everything an existing file watches and aggregates.
  `ChainLite::watched` lists the contracts and events.
- `where_eq` with text accepts `true`, `false` and negative integers.
- CLI:
  - `sync` without `--watch` resumes an existing file; `--watch 0x…=erc20` (or `erc721`,
    `erc20.Transfer`) instead of a declaration; progress and time left while history loads;
    `--quiet`.
  - `query --since` and `--until`, also as `24h` or `7d` ago.
  - `--decimals` for `balances` and `aggregate`.
  - `CHAINLITE_RPC` and `CHAINLITE_DB` instead of `--rpc` and `--db`.
  - `stats` shows what is watched, the first and last event and the file size.
  - `completions` for bash, zsh, fish and PowerShell.
  - Mistyped events, fields, aggregates, addresses and URLs are explained at once.

### Changed
- `chainlite query` prints the time of each event in its text output.
- Opening a file that is open elsewhere fails with `Error::InUse` instead of `Error::Storage`.

### Fixed
- `open_readonly`, and `stats` or `query` in the CLI, created a missing file.
- `chainlite aggregate`, `balances` and `sync` panicked when their output was closed early,
  as by `| head`.

## [0.5.0] — 2026-12-22

### Added
- Export to Parquet (`parquet` feature): `Query::write_parquet`, `TypedQuery::write_parquet`
  and `AggregateQuery::write_parquet`; in the CLI `query --parquet FILE` and
  `aggregate --parquet FILE`.
- Aggregates per hour or day (UTC): `Aggregate::per(Period::Day)`, also grouped by a field.
  `AggregateQuery::time` selects periods, `series` reads one key over time, and rows have a
  `period_start`. In the CLI: `--sum 'volume=Transfer.value per day'`, and
  `aggregate --since 2026-12-01 --until 2027-01-01`. Files that use them have format
  version 5, which older releases refuse to open.
- If an aggregate needs block times and the provider does not send them, the headers of the
  blocks are requested. Times missing from an existing file are added when it opens.
- `verify` works on Base and Optimism.

### Changed
- `BlockReceipt` has two more fields, `deposit_nonce` and `deposit_receipt_version`, and a
  `Default`. A client of your own that builds it needs `..Default::default()`; for Base and
  Optimism it must fill them in.
- `verify::receipts_root` returns the root itself instead of a `Result`: no transaction type
  is refused up front any more.
- `verify` also checks block times against the trusted headers.

### Fixed
- Events from providers that send 0 as the block time (Arbitrum's public node) had a
  `block_timestamp` of 1970. It is now taken from the block header, or `None`.

## [0.4.3] — 2026-12-22

### Fixed
- On networks with several blocks a second (Base, Arbitrum) the sync stayed about 64 blocks
  behind the head and never reported `synced`. Blocks near the head are now requested up to
  16 at a time.
- Nodes that refuse `eth_getLogs` by block hash (public Polygon nodes, for example) could not
  be followed. Logs are then requested by block number, and their block hash is checked.
- `finalized` no longer goes backwards when a load-balanced endpoint answers from a node that
  lags behind.
- JSON-RPC errors sent with an HTTP error status are read as such.

### Added
- `verify` works on Arbitrum. On OP Stack networks (Base, Optimism) it is not supported yet,
  and the error says so.

## [0.4.2] — 2026-12-22

### Changed
- The first sync of a large history is much faster: 10 million events took 1516 s, now about
  2 minutes (without the network). Far behind the head, events are stored first and the index
  by field values is built in sorted passes. Queries stay complete meanwhile, but `where_eq`
  is slower on events not indexed yet. Peak memory rose from about 490 to 600 MB.
- `SyncStatus::synced` turns true once that index is complete.
- While part of the index is missing, the file has format version 4, which older releases
  refuse to open. It is back to version 3 when the first sync is done.

## [0.4.1] — 2026-12-22

### Added
- `Builder::cache_size`.
- A test that kills the syncing process at random moments and checks events, indexes and
  aggregates (`tests/crash.rs`); `examples/big_file.rs` times files of millions of events.

### Changed
- Opening a file after a crash no longer reads all of it: 6 GB took 225 s, now 0.04 s. In
  exchange back-fill commits cost up to about 10% more. The first open after a crash of an
  older version is still slow.
- The page cache is 128 MiB instead of 1 GiB; peak memory of a sync of a million events
  fell from 980 to 470 MiB.
- Back-fill inserts index entries in key order: a million events took 18 s instead of 24 s.
- `Builder::start` no longer blocks the async runtime while it deletes unwatched events or
  computes aggregates.

### Fixed
- A process killed in the first milliseconds, while the file was being created, left a file
  that could not be opened again. Such a file, which holds no data yet, is now started over.

## [0.4.0] — 2026-12-21

### Added
- Balances and aggregates: `Builder::aggregate` with `Aggregate::balances`, `sum` and
  `count` (grouped with `.by(field)`), updated in the same transaction as the events and
  undone on reorgs. Read with `ChainLite::balance` and `ChainLite::aggregate(name)` —
  `get`, `total`, `all`, `top`, `most_frequent`. An aggregate added to an existing file is
  computed from its events. Checked on mainnet against `balanceOf`.
- Past values: `ChainLite::balance_at(token, holder, block)`, `AggregateQuery::get_at` and
  `total_at`, computed through the existing indexes.
- CLI: `sync --balances/--sum/--count`, `chainlite balances`, `chainlite aggregate`, both
  with `--at-block`.
- `Stats::aggregates`, `ChainLite::aggregates`.
- `Query::for_each` streams results of any size; `Query::field_names`.
- CLI: `query --json` prints JSON Lines.

### Changed
- File format 3 (adds the `aggregates` table). Format 2 files are upgraded when opened;
  older versions of ChainLite cannot open them afterwards.
- `Stats` is `#[non_exhaustive]`.
- Queries read only what they return. On 300,000 events: `count()` 277 → 9.5 ms, the newest
  10 events 9.3 → 0.011 ms, conditions on both `from` and `to` 30 → 0.16 ms.
- CLI `query` writes events as it reads them. CSV has a column for every field the selected
  events can have, and prints `bytes` values as hex and arrays as JSON.

### Fixed
- `stats()` could deadlock with an online compaction starting at the same moment.
- CLI: `chainlite query … | head` no longer panics.

## [0.3.1] — 2026-12-21

### Changed
- Faster `verify`: blocks are checked in a sliding window of 32 instead of waves of 8, so a
  slow block no longer holds up the rest. On a free Alchemy plan verified sync of USDC went
  from 235 s to 110–135 s per 100 blocks — about the plan's limit for `eth_getBlockReceipts`.
- `HttpRpc` adapts to rate limits: each burst of `429` halves the requests in flight,
  successes raise them again (up to `with_max_concurrency`, default 32); `Retry-After` is
  obeyed; rate-limited calls retry after short pauses for up to
  `with_rate_limit_patience` (default 2 minutes) instead of giving up after
  `max_retries`.
- `HttpRpc` asks for gzip-compressed responses (block receipts: 606 KB → 71 KB).

## [0.3.0] — 2026-12-21

### Added
- New blocks over WebSocket (`ws` feature): `Builder::ws(url)` subscribes to
  `eth_subscribe("newHeads")` and syncs as soon as a block is announced instead of polling
  every `poll_interval`. Reconnects on its own and polls meanwhile;
  `SyncStatus::subscribed` tells the mode. CLI: `sync --ws URL`.
- Changing the watch list of an existing file. Added contracts and events are back-filled
  in the background while the main sync goes on, resumable across restarts and safe under
  reorgs (and verified with the `verify` feature). `Builder::watch_from` picks where their
  history starts; `Stats::backfill`, `SyncStatus::backfilling` and
  `ChainLite::wait_backfilled` show and await the progress.
- `Builder::drop_unwatched` deletes the events of contracts and events left out of the
  configuration.
- CLI: `sync --new-from BLOCK`, `sync --drop-unwatched`; `stats` shows history still loading.
- Typed events: `chainlite::sol!` declares events as Rust types (alloy's `sol!` with
  `#[sol(abi)]`, no extra dependency). `Builder::watch_event::<E>` and
  `watch_event_from::<E>`; `ChainLite::events_of::<E>()` returns `Typed<E>` values that
  dereference to the event; `ChainLite::subscribe_to::<E>()`; `Event::decode::<E>()` and
  `Event::typed::<E>()`. Works on files watching short signatures too.
- `Event::topics` and `Event::data`: the raw log.
- `Error::Decode`.

### Changed
- **Breaking:** `Error::ConfigMismatch` is replaced by `Error::Unwatched(names)`, returned
  only when watched events are left out. Adding watches no longer fails.
- `Stats`, `SyncStatus` and `Event` have new fields; `Notification` is generic
  (`Notification<T = Event>`).
- Files with history still loading should not be opened by ChainLite 0.2 or older: it
  would not finish loading it.

### Checked on mainnet
- Watch-list change: a USDC file reopened with USDT; both match `eth_getLogs`
  (5877 and 7060 events).
- Typed reads of 12 937 USDC/USDT events equal the string-based ones field by field.
- WebSocket: blocks stored ~0.2 s after announcement, no requests between blocks;
  860 USDC transfers equal `eth_getLogs`.

## [0.2.0] — 2026-12-21

### Added
- `verify` feature: every block is checked against a header from a trusted node (e.g. a
  local Helios light client) before it is stored. Blocks with watched events: receipts
  trie root vs `receiptsRoot`, and the events must equal the receipts' exactly. Other
  blocks: `logsBloom` must rule out the watched pairs. Changed, added and hidden events are
  rejected with `Error::Verification`; the sync retries the block.
- `Builder::verify(url)` and `Builder::verify_with(client)`; `Stats::verified_from`.
- `Rpc::receipts` (`eth_getBlockReceipts`); `BlockHeader` carries `receipts_root` and
  `logs_bloom`; new `BlockReceipt` and `ReceiptLog` types.
- `MockChain::tamper` / `untamper` to simulate a lying provider.
- CLI: `chainlite sync --verify-rpc URL`; `stats` shows the verified range.

### Changed
- `BlockHeader` is `#[non_exhaustive]`; build it with `BlockHeader::new(..)`.
- `Rpc` implementations outside the crate get a default `receipts` that reports the
  method as unsupported (only needed with `verify`).

## [0.1.0-beta.1] — 2026-12-21

First public pre-release. The API and the file format may still change before 0.2.

### Added
- `ChainLite::open(..)` builder: RPC URLs with fail-over, watched contracts and event
  signatures, start block, finality, poll interval, block range, reorg window.
- Background synchroniser: adaptive `eth_getLogs` backfill that learns the provider's
  range limit, block-by-block follow mode, parent-hash reorg detection and rollback.
- redb storage in one file with atomic batches; file format version 2 in `meta`.
- Query API: by event, contract, block range and field value; ordering and limits.
  `indexed` parameters are looked up in an index, other fields are matched by a scan.
- Subscriptions with `New` / `Reverted` notifications.
- `ChainLite::open_readonly` for offline use.
- Compaction: `ChainLite::compact` for a closed file, `ChainLite::compact_now` and
  `Builder::compact_every` while syncing. `CompactReport` gives space used on disk.
- `HttpRpc` with retries, backoff and provider error classification; URLs are redacted in logs.
- `MockChain` for tests.
- `chainlite` CLI: `sync` (with `--compact-every`), `query` (text/CSV), `stats`, `compact`.

### Checked on Ethereum mainnet
- 1,000 blocks of USDC `Transfer` events (~111k logs) match a direct `eth_getLogs` exactly,
  with a stop and restart in the middle: no gaps, no duplicates.
- Following the head, online compaction (99 → 80 MiB on disk, sync held 0.86 s).

[Unreleased]: https://github.com/Jinjer07/chainlite/compare/v0.5.4...HEAD
[0.5.4]: https://github.com/Jinjer07/chainlite/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/Jinjer07/chainlite/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/Jinjer07/chainlite/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/Jinjer07/chainlite/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/Jinjer07/chainlite/compare/v0.4.3...v0.5.0
[0.4.3]: https://github.com/Jinjer07/chainlite/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/Jinjer07/chainlite/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/Jinjer07/chainlite/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/Jinjer07/chainlite/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/Jinjer07/chainlite/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/Jinjer07/chainlite/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/Jinjer07/chainlite/compare/v0.1.0-beta.1...v0.2.0
[0.1.0-beta.1]: https://github.com/Jinjer07/chainlite/releases/tag/v0.1.0-beta.1
