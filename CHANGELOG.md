# Changelog

All notable changes are documented here. The project follows [Semantic Versioning](https://semver.org).

## [Unreleased]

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

[Unreleased]: https://github.com/Jinjer07/chainlite/compare/v0.1.0-beta.1...HEAD
[0.1.0-beta.1]: https://github.com/Jinjer07/chainlite/releases/tag/v0.1.0-beta.1
