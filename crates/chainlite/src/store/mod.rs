//! The single-file store on top of redb.
//!
//! | table       | key                                   | value                              |
//! |-------------|---------------------------------------|------------------------------------|
//! | `meta`      | setting name                          | format version, chain id, cursor…  |
//! | `blocks`    | block number                          | hash, parent, time (recent + event blocks) |
//! | `events`    | `(block, log_index)`                  | raw log (postcard)                 |
//! | `idx_event` | `selector ‖ block ‖ log_index`        | `()`                               |
//! | `idx_field` | `selector ‖ field ‖ word ‖ block ‖ log_index` | `()`                       |
//! | `aggregates`| `keccak(name)[..8] ‖ contract ‖ group` | `count ‖ sum` (see [`crate::aggregate`]) |
//!
//! Every batch (events, index entries, block headers and the cursor) is written in one redb
//! transaction, so a crash leaves the file either before or after the batch, never in between.

mod keys;
mod scan;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alloy_primitives::{Address, B256};
use parking_lot::{RwLock, RwLockReadGuard};
use redb::backends::FileBackend;
use redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, StorageBackend,
    TableDefinition,
};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::abi::{EventSpec, Registry, WatchSpec};
use crate::aggregate::{self, AggSet, Aggregate, AggregateRow, Deltas};
use crate::error::{Error, Result};
use crate::types::{BlockHeader, Event, RawLog, Status};
use scan::{Key, Scan};

/// Bumped on every incompatible change of the file layout.
pub(crate) const FORMAT_VERSION: u64 = 3;
/// Files of this version are upgraded on open (3 added the `aggregates` table).
const UPGRADABLE_FROM: u64 = 2;

/// redb's own default is 1 GiB, too much for a library inside another program.
pub(crate) const DEFAULT_CACHE_SIZE: usize = 128 << 20;
/// How many recent block headers are always kept for reorg detection.
pub(crate) const KEEP_BLOCKS: u64 = 128;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const BLOCKS: TableDefinition<u64, &[u8]> = TableDefinition::new("blocks");
const EVENTS: TableDefinition<(u64, u64), &[u8]> = TableDefinition::new("events");
const IDX_EVENT: TableDefinition<&[u8], ()> = TableDefinition::new("idx_event");
const IDX_FIELD: TableDefinition<&[u8], ()> = TableDefinition::new("idx_field");
const AGG: TableDefinition<&[u8], &[u8]> = TableDefinition::new("aggregates");

mod meta_key {
    pub const VERSION: &str = "format_version";
    pub const CHAIN_ID: &str = "chain_id";
    pub const WATCH: &str = "watch";
    pub const NEXT_BLOCK: &str = "next_block";
    pub const HEAD: &str = "head";
    pub const FINALIZED: &str = "finalized";
    pub const PRUNED_TO: &str = "pruned_to";
    pub const START_BLOCK: &str = "start_block";
    /// Every event at or above this block was verified against a trusted header.
    pub const VERIFIED_FROM: &str = "verified_from";
    /// JSON list of [`super::BackfillJob`]: watches added to an existing file whose history
    /// below the main cursor is still being downloaded.
    pub const BACKFILL: &str = "backfill";
    /// JSON list of [`crate::Aggregate`] the `aggregates` table holds.
    pub const AGGREGATES: &str = "aggregates";
}

/// History of watches added to an existing file: `next..end` still to be downloaded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BackfillJob {
    pub watches: Vec<WatchSpec>,
    pub next: u64,
    pub end: u64,
}

/// Progress of downloading the history of contracts added to an existing file.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Backfill {
    /// Contracts being back-filled.
    pub contracts: Vec<Address>,
    /// Next block to download.
    pub next_block: u64,
    /// The history ends here: from this block on the main sync covers the contracts.
    pub end_block: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BlockRec {
    pub hash: [u8; 32],
    pub parent: Option<[u8; 32]>,
    pub timestamp: Option<u64>,
    pub has_events: bool,
}

impl BlockRec {
    pub fn hash(&self) -> B256 {
        B256::from(self.hash)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredLog {
    address: [u8; 20],
    topics: Vec<[u8; 32]>,
    data: Vec<u8>,
    block_hash: [u8; 32],
    tx_hash: [u8; 32],
    timestamp: Option<u64>,
}

impl StoredLog {
    fn from_raw(l: &RawLog, timestamp: Option<u64>) -> Self {
        Self {
            address: l.address.into_array(),
            topics: l.topics.iter().map(|t| t.0).collect(),
            data: l.data.to_vec(),
            block_hash: l.block_hash.0,
            tx_hash: l.tx_hash.0,
            timestamp,
        }
    }

    fn topics(&self) -> Vec<B256> {
        self.topics.iter().map(|t| B256::from(*t)).collect()
    }
}

/// What is stored in `meta` about the database itself.
#[derive(Debug, Clone)]
pub(crate) struct Meta {
    pub chain_id: u64,
    pub watches: Vec<WatchSpec>,
    pub next_block: u64,
}

/// The head / finalized block last seen by the synchroniser, used to compute [`Status`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ChainView {
    pub head: u64,
    pub finalized: Option<u64>,
}

/// What a query reads.
pub(crate) struct Selection<'a> {
    /// Events of these signatures (all different), each with the field values wanted.
    pub parts: Vec<(&'a EventSpec, Vec<(u8, B256)>)>,
    pub contract: Option<Address>,
    /// First and last block, inclusive.
    pub blocks: (u64, u64),
    pub reverse: bool,
    pub limit: Option<usize>,
}

thread_local! {
    /// Read guards of any store held by this thread.
    static READING: Cell<usize> = const { Cell::new(0) };
}

/// Shared access to the database; see [`Store::db`].
struct DbGuard<'a>(RwLockReadGuard<'a, Database>);

impl std::ops::Deref for DbGuard<'_> {
    type Target = Database;
    fn deref(&self) -> &Database {
        &self.0
    }
}

impl Drop for DbGuard<'_> {
    fn drop(&mut self) {
        READING.set(READING.get() - 1);
    }
}

impl From<CompactMode> for redb::CompactionMode {
    fn from(m: CompactMode) -> Self {
        match m {
            CompactMode::Balanced => redb::CompactionMode::Balanced,
            CompactMode::Full => redb::CompactionMode::Maximum,
        }
    }
}

/// Result of [`crate::ChainLite::compact`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactReport {
    /// Space the file took on disk before compaction, in bytes. This is the allocated size,
    /// which can be much smaller than the file length: redb grows the file sparsely.
    pub bytes_before: u64,
    /// Space the file takes on disk after compaction, in bytes.
    pub bytes_after: u64,
}

/// How thoroughly [`crate::ChainLite::compact`] packs the file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompactMode {
    /// Moves pages to the start of the file and truncates the free space at its end. Fast;
    /// writes after it run at full speed.
    Balanced,
    /// Also packs partially filled pages. Gives the smallest file (on 1 000 mainnet blocks of
    /// USDC transfers: −21% disk use versus −9% for `Balanced`) but takes longer, and the first
    /// syncs afterwards are a little slower while the packed pages split again.
    #[default]
    Full,
}

/// Counters for `ChainLite::stats`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Chain id of the indexed network.
    pub chain_id: u64,
    /// Number of stored events.
    pub events: u64,
    /// Next block the synchroniser will process.
    pub next_block: u64,
    /// Chain head last seen.
    pub head: u64,
    /// Finalized block last seen, if the node reports one.
    pub finalized: Option<u64>,
    /// Every event at or above this block was verified against a trusted block header
    /// (`verify` feature). `None`: the latest sync did not verify.
    pub verified_from: Option<u64>,
    /// History of contracts added to this file that is still being downloaded. Until it is
    /// done, queries miss their events below each `end_block`.
    pub backfill: Vec<Backfill>,
    /// Names of the aggregates the file keeps.
    pub aggregates: Vec<String>,
}

pub(crate) struct Store {
    /// Every transaction runs under a read guard held for its whole life; online compaction
    /// takes the write guard, so it never meets an open transaction.
    db: RwLock<Database>,
    path: PathBuf,
    /// Taken (shared) by the syncer around each step, and exclusively by online compaction, so
    /// that the syncer waits for compaction asynchronously instead of blocking a runtime thread.
    pub gate: Arc<tokio::sync::RwLock<()>>,
}

/// Empties a file whose creation was cut short, so that it can be created again; `false` if
/// it is anything else. redb fills in a new file and writes its signature last; if the process
/// dies in between, redb refuses the file from then on, although nothing was stored yet.
fn discard_unfinished(path: &Path) -> bool {
    const HEADER: usize = 4096;
    /// New files are far smaller.
    const MAX_LEN: u64 = 16 << 20;
    let empty = || -> Option<()> {
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .open(path)
            .ok()?;
        let file = FileBackend::new(file);
        // Every open redb file is locked in this range: nobody is using or creating this one.
        let range = (Bound::Unbounded, Bound::Excluded(HEADER as u64));
        if !file.try_lock_range(range.0, range.1).ok()? {
            return None;
        }
        let len = file.len().ok().filter(|l| *l <= MAX_LEN)?;
        let mut data = vec![0; usize::try_from(len).ok()?];
        file.read(0, &mut data).ok()?;
        let zero = |b: &[u8]| b.iter().all(|x| *x == 0);
        let unfinished = data.len() > HEADER && zero(&data[..9]) && zero(&data[HEADER..]);
        if unfinished {
            file.set_len(0).ok()?;
        }
        file.close().ok()?;
        unfinished.then_some(())
    };
    let done = empty().is_some();
    if done {
        warn!(path = %path.display(), "the file was never finished being created; starting it again");
    }
    done
}

/// Starts a write whose commit also records which pages are free. Without that, opening the
/// file after a crash reads all of it: seconds per gigabyte.
fn begin_write(db: &Database) -> Result<redb::WriteTransaction> {
    let mut txn = db.begin_write()?;
    txn.set_quick_repair(true);
    Ok(txn)
}

fn u64_bytes(v: u64) -> [u8; 8] {
    v.to_be_bytes()
}

fn bytes_u64(b: &[u8]) -> Result<u64> {
    b.try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| Error::Storage("corrupted meta value".into()))
}

impl Store {
    /// `cache_size`: memory redb may use for pages of the file.
    pub fn open(path: impl AsRef<Path>, cache_size: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let create = || Database::builder().set_cache_size(cache_size).create(&path);
        let db = match create() {
            Ok(db) => db,
            Err(_) if discard_unfinished(&path) => create()?,
            Err(e) => return Err(e.into()),
        };
        let txn = begin_write(&db)?;
        {
            txn.open_table(META)?;
            txn.open_table(BLOCKS)?;
            txn.open_table(EVENTS)?;
            txn.open_table(IDX_EVENT)?;
            txn.open_table(IDX_FIELD)?;
            txn.open_table(AGG)?;
            let mut meta = txn.open_table(META)?;
            let version = meta
                .get(meta_key::VERSION)?
                .map(|v| bytes_u64(v.value()))
                .transpose()?;
            if version == Some(UPGRADABLE_FROM) {
                meta.insert(meta_key::VERSION, u64_bytes(FORMAT_VERSION).as_slice())?;
            }
        }
        txn.commit()?;
        Ok(Self {
            db: RwLock::new(db),
            path,
            gate: Arc::new(tokio::sync::RwLock::new(())),
        })
    }

    /// Reads may nest on a thread (a query callback that queries again): the inner ones must
    /// not queue behind a compaction that itself waits for the outer one.
    fn db(&self) -> DbGuard<'_> {
        let nested = READING.get() > 0;
        let guard = if nested {
            self.db.read_recursive()
        } else {
            self.db.read()
        };
        READING.set(READING.get() + 1);
        DbGuard(guard)
    }

    /// Space the file takes on disk. redb grows its file sparsely, so on Unix the length can
    /// be far larger than the blocks actually allocated.
    fn file_size(path: &Path) -> Result<u64> {
        let m = std::fs::metadata(path).map_err(|e| Error::Storage(e.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok((m.blocks() * 512).min(m.len()))
        }
        #[cfg(not(unix))]
        Ok(m.len())
    }

    /// Compacts this open database. Blocks every other use of it (queries wait, writes wait)
    /// until done; the syncer should be held off with `gate` first.
    pub fn compact_open(&self, mode: CompactMode) -> Result<CompactReport> {
        let before = Self::file_size(&self.path)?;
        let mut db = self.db.write();
        while db.compact(mode.into()).map_err(|e| match e {
            // Cannot happen while we hold the write guard, unless a caller leaks a transaction.
            redb::CompactionError::TransactionInProgress => Error::InUse,
            e => Error::Storage(e.to_string()),
        })? {}
        drop(db);
        Ok(CompactReport {
            bytes_before: before,
            bytes_after: Self::file_size(&self.path)?,
        })
    }

    /// Compacts a closed database file in place. See [`crate::ChainLite::compact`].
    pub fn compact(path: &Path, mode: CompactMode) -> Result<CompactReport> {
        let size = || Self::file_size(path);
        let before = size()?;
        let mut db = match Database::open(path) {
            Ok(db) => db,
            Err(redb::DatabaseError::DatabaseAlreadyOpen) => return Err(Error::InUse),
            Err(e) => return Err(e.into()),
        };
        {
            let txn = db.begin_read()?;
            let t = txn
                .open_table(META)
                .map_err(|_| Error::Config("the file is not a ChainLite database".into()))?;
            let version = t
                .get(meta_key::VERSION)?
                .ok_or_else(|| Error::Config("the file is not a ChainLite database".into()))?;
            let version = bytes_u64(version.value())?;
            if version != FORMAT_VERSION && version != UPGRADABLE_FROM {
                return Err(Error::UnsupportedFormat {
                    found: version,
                    expected: FORMAT_VERSION,
                });
            }
        }
        while db
            .compact(mode.into())
            .map_err(|e| Error::Storage(e.to_string()))?
        {}
        drop(db);
        Ok(CompactReport {
            bytes_before: before,
            bytes_after: size()?,
        })
    }

    fn meta_u64(&self, key: &str) -> Result<Option<u64>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(META)?;
        t.get(key)?.map(|v| bytes_u64(v.value())).transpose()
    }

    /// `None` for a fresh file.
    pub fn meta(&self) -> Result<Option<Meta>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(META)?;
        let Some(version) = t.get(meta_key::VERSION)? else {
            return Ok(None);
        };
        let version = bytes_u64(version.value())?;
        if version != FORMAT_VERSION {
            return Err(Error::UnsupportedFormat {
                found: version,
                expected: FORMAT_VERSION,
            });
        }
        let get = |k: &str| -> Result<Vec<u8>> {
            Ok(t.get(k)?
                .ok_or_else(|| Error::Storage(format!("meta `{k}` missing")))?
                .value()
                .to_vec())
        };
        let watches = serde_json::from_slice(&get(meta_key::WATCH)?)
            .map_err(|e| Error::Storage(format!("corrupted watch list: {e}")))?;
        Ok(Some(Meta {
            chain_id: bytes_u64(&get(meta_key::CHAIN_ID)?)?,
            watches,
            next_block: bytes_u64(&get(meta_key::NEXT_BLOCK)?)?,
        }))
    }

    pub fn init(&self, chain_id: u64, watches: &[WatchSpec], next_block: u64) -> Result<()> {
        let watch = serde_json::to_vec(watches).map_err(|e| Error::Storage(e.to_string()))?;
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut t = txn.open_table(META)?;
            t.insert(meta_key::VERSION, u64_bytes(FORMAT_VERSION).as_slice())?;
            t.insert(meta_key::CHAIN_ID, u64_bytes(chain_id).as_slice())?;
            t.insert(meta_key::WATCH, watch.as_slice())?;
            t.insert(meta_key::NEXT_BLOCK, u64_bytes(next_block).as_slice())?;
            t.insert(meta_key::START_BLOCK, u64_bytes(next_block).as_slice())?;
            t.insert(
                meta_key::PRUNED_TO,
                u64_bytes(next_block.saturating_sub(KEEP_BLOCKS)).as_slice(),
            )?;
        }
        txn.commit()?;
        Ok(())
    }

    /// `(first block ever indexed, headers below this were pruned)`.
    pub fn start_and_pruned(&self) -> Result<(u64, u64)> {
        Ok((
            self.meta_u64(meta_key::START_BLOCK)?.unwrap_or(0),
            self.meta_u64(meta_key::PRUNED_TO)?.unwrap_or(0),
        ))
    }

    /// Smallest number of topics among stored logs of this event (`None`: none stored).
    pub fn next_block(&self) -> Result<u64> {
        Ok(self.meta_u64(meta_key::NEXT_BLOCK)?.unwrap_or(0))
    }

    pub fn chain_view(&self) -> Result<ChainView> {
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(META)?;
        let head = t
            .get(meta_key::HEAD)?
            .map(|v| bytes_u64(v.value()))
            .transpose()?
            .unwrap_or(0);
        let finalized = t
            .get(meta_key::FINALIZED)?
            .map(|v| bytes_u64(v.value()))
            .transpose()?;
        Ok(ChainView { head, finalized })
    }

    pub fn set_chain_view(&self, view: ChainView) -> Result<()> {
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut t = txn.open_table(META)?;
            write_view(&mut t, view)?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn block(&self, n: u64) -> Result<Option<BlockRec>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(BLOCKS)?;
        t.get(n)?
            .map(|v| postcard::from_bytes(v.value()).map_err(Error::from))
            .transpose()
    }

    /// Stored blocks below `below`, newest first.
    pub fn blocks_desc(&self, below: u64) -> Result<Vec<(u64, BlockRec)>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(BLOCKS)?;
        let mut out = Vec::new();
        for item in t.range(..below)?.rev() {
            let (k, v) = item?;
            out.push((k.value(), postcard::from_bytes(v.value())?));
        }
        Ok(out)
    }

    pub fn stats(&self) -> Result<Stats> {
        let meta = self
            .meta()?
            .ok_or_else(|| Error::Config("the database is empty".into()))?;
        let view = self.chain_view()?;
        let db = self.db();
        let txn = db.begin_read()?;
        let events = txn.open_table(EVENTS)?.len()?;
        Ok(Stats {
            chain_id: meta.chain_id,
            events,
            next_block: meta.next_block,
            head: view.head,
            finalized: view.finalized,
            verified_from: self.meta_u64(meta_key::VERIFIED_FROM)?,
            backfill: self
                .backfill_jobs()?
                .into_iter()
                .map(|j| Backfill {
                    contracts: j.watches.iter().map(|w| w.address).collect(),
                    next_block: j.next,
                    end_block: j.end,
                })
                .collect(),
            aggregates: self
                .aggregates()?
                .iter()
                .map(|a| a.name().to_string())
                .collect(),
        })
    }

    /// Records whether the sync that is starting verifies: keeps or sets `verified_from`
    /// (to the next block) when it does, clears it when it does not.
    pub fn set_verifying(&self, verifying: bool) -> Result<Option<u64>> {
        let current = self.meta_u64(meta_key::VERIFIED_FROM)?;
        let new = match (verifying, current) {
            (true, Some(v)) => Some(v),
            (true, None) => Some(self.next_block()?),
            (false, _) => None,
        };
        if new != current {
            let db = self.db();
            let txn = begin_write(&db)?;
            {
                let mut meta = txn.open_table(META)?;
                match new {
                    Some(v) => {
                        meta.insert(meta_key::VERIFIED_FROM, u64_bytes(v).as_slice())?;
                    }
                    None => {
                        meta.remove(meta_key::VERIFIED_FROM)?;
                    }
                }
            }
            txn.commit()?;
        }
        Ok(new)
    }

    /// Writes logs, headers, index entries and the new cursor atomically.
    /// Returns the decoded events that were written.
    #[allow(clippy::too_many_arguments)]
    pub fn apply(
        &self,
        reg: &Registry,
        aggs: &AggSet,
        logs: &[RawLog],
        headers: &[BlockHeader],
        next_block: u64,
        view: ChainView,
    ) -> Result<Vec<Event>> {
        let header_ts: BTreeMap<u64, u64> =
            headers.iter().map(|h| (h.number, h.timestamp)).collect();
        let out;
        let mut event_blocks: BTreeMap<u64, (B256, Option<u64>)> = BTreeMap::new();
        let mut min_topics: BTreeMap<B256, usize> = BTreeMap::new();
        let mut deltas = Deltas::new();
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut events = txn.open_table(EVENTS)?;
            let mut idx_event = txn.open_table(IDX_EVENT)?;
            let mut idx_field = txn.open_table(IDX_FIELD)?;
            let mut blocks = txn.open_table(BLOCKS)?;
            let mut meta = txn.open_table(META)?;

            out = write_logs(
                reg,
                aggs,
                logs,
                &header_ts,
                view,
                &mut events,
                &mut idx_event,
                &mut idx_field,
                &mut event_blocks,
                &mut min_topics,
                &mut deltas,
            )?;
            put_deltas(&mut txn.open_table(AGG)?, deltas)?;
            for h in headers {
                let rec = BlockRec {
                    hash: h.hash.0,
                    parent: Some(h.parent_hash.0),
                    timestamp: Some(h.timestamp),
                    has_events: event_blocks.contains_key(&h.number),
                };
                blocks.insert(h.number, postcard::to_allocvec(&rec)?.as_slice())?;
            }
            for (b, (hash, ts)) in &event_blocks {
                if !header_ts.contains_key(b) {
                    let rec = BlockRec {
                        hash: hash.0,
                        parent: None,
                        timestamp: *ts,
                        has_events: true,
                    };
                    blocks.insert(*b, postcard::to_allocvec(&rec)?.as_slice())?;
                }
            }

            lower_min_topics(&mut meta, min_topics)?;
            meta.insert(meta_key::NEXT_BLOCK, u64_bytes(next_block).as_slice())?;
            write_view(&mut meta, view)?;

            // Forget headers of old blocks without our events.
            let cut = next_block.saturating_sub(KEEP_BLOCKS);
            let pruned_to = meta
                .get(meta_key::PRUNED_TO)?
                .map(|v| bytes_u64(v.value()))
                .transpose()?
                .unwrap_or(0);
            if cut > pruned_to {
                blocks.retain_in(pruned_to..cut, |_, v| {
                    postcard::from_bytes::<BlockRec>(v)
                        .map(|r| r.has_events)
                        .unwrap_or(true)
                })?;
                meta.insert(meta_key::PRUNED_TO, u64_bytes(cut).as_slice())?;
            }
        }
        txn.commit()?;
        Ok(out)
    }

    /// Deletes everything at or above `new_next` and moves the cursor back, atomically.
    /// Returns the removed events, oldest first.
    pub fn rollback(
        &self,
        reg: &Registry,
        aggs: &AggSet,
        new_next: u64,
        view: ChainView,
    ) -> Result<Vec<Event>> {
        let mut removed = Vec::new();
        let mut deltas = Deltas::new();
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut events = txn.open_table(EVENTS)?;
            let mut idx_event = txn.open_table(IDX_EVENT)?;
            let mut idx_field = txn.open_table(IDX_FIELD)?;
            let mut blocks = txn.open_table(BLOCKS)?;
            let mut meta = txn.open_table(META)?;

            let mut doomed: Vec<((u64, u64), StoredLog)> = Vec::new();
            for item in events.range((new_next, 0u64)..)? {
                let (k, v) = item?;
                doomed.push((k.value(), postcard::from_bytes(v.value())?));
            }
            for ((b, i), stored) in doomed {
                events.remove((b, i))?;
                let topics = stored.topics();
                if let Some(sel) = topics.first().copied() {
                    idx_event.remove(keys::event_key(&sel, b, i).as_slice())?;
                    if let Some(spec) = reg.spec(&sel) {
                        for (fi, w) in spec.index_words(&topics) {
                            idx_field.remove(keys::field_key(&sel, fi, &w, b, i).as_slice())?;
                        }
                    }
                }
                let sel = topics.first().copied();
                if let Some(ev) = build_event(reg, (b, i), stored, view) {
                    if let Some(sel) = sel {
                        aggs.add(&mut deltas, ev.address, &sel, &ev.fields, -1);
                    }
                    removed.push(ev);
                }
            }
            put_deltas(&mut txn.open_table(AGG)?, deltas)?;
            blocks.retain_in(new_next.., |_, _| false)?;
            // Blocks below `verified_from` that are synced again are verified this time.
            let verified = meta
                .get(meta_key::VERIFIED_FROM)?
                .map(|v| bytes_u64(v.value()))
                .transpose()?;
            if verified.is_some_and(|v| v > new_next) {
                meta.insert(meta_key::VERIFIED_FROM, u64_bytes(new_next).as_slice())?;
            }
            // Back-fill stops where the main sync now starts again; it covers the rest.
            let mut jobs = jobs_in(&meta)?;
            for j in &mut jobs {
                j.end = j.end.min(new_next);
            }
            jobs.retain(|j| j.next < j.end);
            put_jobs(&mut meta, &jobs)?;
            meta.insert(meta_key::NEXT_BLOCK, u64_bytes(new_next).as_slice())?;
            write_view(&mut meta, view)?;
        }
        txn.commit()?;
        Ok(removed)
    }

    /// The aggregates the file holds.
    pub fn aggregates(&self) -> Result<Vec<Aggregate>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let meta = txn.open_table(META)?;
        match meta.get(meta_key::AGGREGATES)? {
            Some(v) => serde_json::from_slice(v.value()).map_err(|e| Error::Storage(e.to_string())),
            None => Ok(Vec::new()),
        }
    }

    /// Makes the `aggregates` table hold exactly `aggs`: drops rows of aggregates no longer
    /// configured and recomputes, from the stored events, those that are new or changed.
    /// Returns the names recomputed.
    pub fn sync_aggregates(&self, reg: &Registry, aggs: &AggSet) -> Result<Vec<String>> {
        let stored = self.aggregates()?;
        let stale: Vec<&Aggregate> = stored.iter().filter(|a| !aggs.defs.contains(a)).collect();
        let fresh: Vec<&Aggregate> = aggs.defs.iter().filter(|a| !stored.contains(a)).collect();
        if stale.is_empty() && fresh.is_empty() {
            return Ok(Vec::new());
        }
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut table = txn.open_table(AGG)?;
            for a in stale.iter().chain(&fresh) {
                let p = aggregate::prefix(a.name());
                let mut hi = p.to_vec();
                hi.extend_from_slice(&[0xff; 52]);
                table.retain_in(p.as_slice()..=hi.as_slice(), |_, _| false)?;
            }
            if !fresh.is_empty() {
                let only = AggSet::resolve(fresh.iter().map(|a| (*a).clone()).collect(), reg)?;
                let events = txn.open_table(EVENTS)?;
                let mut deltas = Deltas::new();
                for item in events.iter()? {
                    let (_, v) = item?;
                    let stored: StoredLog = postcard::from_bytes(v.value())?;
                    let topics = stored.topics();
                    let Some(sel) = topics.first().copied() else {
                        continue;
                    };
                    let Some(spec) = reg.spec(&sel) else { continue };
                    let Ok(fields) = spec.decode(&topics, &stored.data) else {
                        continue;
                    };
                    only.add(&mut deltas, Address::from(stored.address), &sel, &fields, 1);
                    if deltas.len() > 300_000 {
                        put_deltas(&mut table, std::mem::take(&mut deltas))?;
                    }
                }
                put_deltas(&mut table, deltas)?;
            }
            let defs = serde_json::to_vec(&aggs.defs).map_err(|e| Error::Storage(e.to_string()))?;
            txn.open_table(META)?
                .insert(meta_key::AGGREGATES, defs.as_slice())?;
        }
        txn.commit()?;
        Ok(fresh.iter().map(|a| a.name().to_string()).collect())
    }

    /// Rows of aggregate `name` (of one contract, if given), in key order.
    pub fn aggregate_rows(
        &self,
        name: &str,
        contract: Option<Address>,
    ) -> Result<Vec<AggregateRow>> {
        let mut lo = aggregate::prefix(name).to_vec();
        if let Some(c) = contract {
            lo.extend_from_slice(c.as_slice());
        }
        let mut hi = lo.clone();
        hi.resize(60, 0xff);
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(AGG)?;
        t.range(lo.as_slice()..=hi.as_slice())?
            .map(|item| {
                let (k, v) = item?;
                aggregate::row_from(k.value(), v.value())
            })
            .collect()
    }

    /// Row `(contract, key)` of aggregate `name` as it was after block `block`: the current
    /// row minus the events above `block`, found through the index of each rule's group
    /// field, all in one read snapshot. `None` if the row was empty then.
    pub fn aggregate_row_at(
        &self,
        reg: &Registry,
        aggs: &AggSet,
        name: &str,
        contract: Address,
        key: B256,
        block: u64,
    ) -> Result<Option<AggregateRow>> {
        let mut row_key = aggregate::prefix(name).to_vec();
        row_key.extend_from_slice(contract.as_slice());
        row_key.extend_from_slice(key.as_slice());
        let rules = aggs.rules_of(name);
        if rules.is_empty() {
            return Err(Error::Config(format!(
                "aggregate `{name}` has no rule for the watched events"
            )));
        }
        let db = self.db();
        let txn = db.begin_read()?;
        let (mut count, mut sum) = match txn.open_table(AGG)?.get(row_key.as_slice())? {
            Some(v) => aggregate::decode_row(v.value())?,
            None => (0, alloy_primitives::I256::ZERO),
        };
        let Some(after) = block.checked_add(1) else {
            return (count != 0 || !sum.is_zero())
                .then(|| aggregate::row_from(&row_key, &aggregate::encode_row(count, sum)))
                .transpose();
        };
        let meta = txn.open_table(META)?;
        let events = txn.open_table(EVENTS)?;
        let idx_event = txn.open_table(IDX_EVENT)?;
        let idx_field = txn.open_table(IDX_FIELD)?;
        let mut deltas = Deltas::new();
        for (sel, rule) in rules {
            let Some(spec) = reg.spec(&sel) else { continue };
            let lo_hi = |prefix: Vec<u8>| {
                let mut lo = prefix.clone();
                lo.extend_from_slice(&after.to_be_bytes());
                lo.extend_from_slice(&0u64.to_be_bytes());
                let mut hi = prefix;
                hi.extend_from_slice(&[0xff; 16]);
                (lo, hi)
            };
            let tails: Vec<(u64, u64)> = match rule.group {
                Some(g) => {
                    let field = u8::try_from(g).unwrap_or(u8::MAX);
                    let min_topics = meta
                        .get(min_topics_key(&sel).as_str())?
                        .map(|v| bytes_u64(v.value()))
                        .transpose()?
                        .map(|n| n as usize);
                    // No event stored yet: nothing to subtract.
                    if min_topics.is_some() && !spec.field_always_indexed(field, min_topics) {
                        return Err(Error::Config(format!(
                            "aggregate `{name}`: history needs `{}` of `{}` to be an indexed field",
                            spec.field_name(field).unwrap_or_default(),
                            spec.name
                        )));
                    }
                    let (lo, hi) = lo_hi(keys::field_prefix(&sel, field, &key));
                    idx_field
                        .range(lo.as_slice()..=hi.as_slice())?
                        .map(|item| item.map(|(k, _)| keys::tail_key(k.value())))
                        .collect::<std::result::Result<_, _>>()?
                }
                None if key.is_zero() => {
                    let (lo, hi) = lo_hi(keys::event_prefix(&sel));
                    idx_event
                        .range(lo.as_slice()..=hi.as_slice())?
                        .map(|item| item.map(|(k, _)| keys::tail_key(k.value())))
                        .collect::<std::result::Result<_, _>>()?
                }
                None => continue,
            };
            for (b, i) in tails {
                let Some(v) = events.get((b, i))? else {
                    continue;
                };
                let stored: StoredLog = postcard::from_bytes(v.value())?;
                if Address::from(stored.address) != contract {
                    continue;
                }
                let topics = stored.topics();
                if let Ok(fields) = spec.decode(&topics, &stored.data) {
                    aggregate::add_one(rule, &mut deltas, contract, &fields, 1);
                }
            }
        }
        if let Some((dc, ds)) = deltas.get(&row_key) {
            count -= dc;
            sum = sum.wrapping_sub(*ds);
        }
        (count != 0 || !sum.is_zero())
            .then(|| aggregate::row_from(&row_key, &aggregate::encode_row(count, sum)))
            .transpose()
    }

    /// One row of aggregate `name`.
    pub fn aggregate_row(
        &self,
        name: &str,
        contract: Address,
        key: B256,
    ) -> Result<Option<AggregateRow>> {
        let mut k = aggregate::prefix(name).to_vec();
        k.extend_from_slice(contract.as_slice());
        k.extend_from_slice(key.as_slice());
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(AGG)?;
        t.get(k.as_slice())?
            .map(|v| aggregate::row_from(&k, v.value()))
            .transpose()
    }

    pub fn backfill_jobs(&self) -> Result<Vec<BackfillJob>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let meta = txn.open_table(META)?;
        jobs_in(&meta)
    }

    /// Changes the watch list of an existing file in one transaction: deletes the events of
    /// `removed` (contract, selector) pairs, decoded with `old`, the registry they were stored
    /// with; stores `watches`; replaces the back-fill list with `jobs`. Returns the number of
    /// deleted events.
    pub fn reconfigure(
        &self,
        old: &Registry,
        new: &Registry,
        removed: &[(Address, B256)],
        watches: &[WatchSpec],
        jobs: Vec<BackfillJob>,
    ) -> Result<u64> {
        let watch = serde_json::to_vec(watches).map_err(|e| Error::Storage(e.to_string()))?;
        let mut deleted = 0;
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut events = txn.open_table(EVENTS)?;
            let mut idx_event = txn.open_table(IDX_EVENT)?;
            let mut idx_field = txn.open_table(IDX_FIELD)?;
            let mut meta = txn.open_table(META)?;
            for (address, sel) in removed {
                let prefix = keys::event_prefix(sel);
                let mut hi = prefix.clone();
                hi.extend_from_slice(&[0xff; 16]);
                let keys: Vec<(u64, u64)> = idx_event
                    .range(prefix.as_slice()..=hi.as_slice())?
                    .map(|item| item.map(|(k, _)| keys::tail_key(k.value())))
                    .collect::<std::result::Result<_, _>>()?;
                for (b, i) in keys {
                    let Some(v) = events.get((b, i))? else {
                        continue;
                    };
                    let stored: StoredLog = postcard::from_bytes(v.value())?;
                    drop(v);
                    if Address::from(stored.address) != *address {
                        continue;
                    }
                    events.remove((b, i))?;
                    idx_event.remove(keys::event_key(sel, b, i).as_slice())?;
                    if let Some(spec) = old.spec(sel) {
                        for (fi, w) in spec.index_words(&stored.topics()) {
                            idx_field.remove(keys::field_key(sel, fi, &w, b, i).as_slice())?;
                        }
                    }
                    deleted += 1;
                }
                if new.spec(sel).is_none() {
                    meta.remove(min_topics_key(sel).as_str())?;
                }
            }
            if deleted > 0 {
                // The aggregates still count the deleted events. Forgetting them in this
                // same transaction makes `sync_aggregates` recompute them, even if the
                // process dies before it gets there.
                txn.open_table(AGG)?.retain(|_, _| false)?;
                meta.remove(meta_key::AGGREGATES)?;
            }
            put_jobs(&mut meta, &jobs)?;
            meta.insert(meta_key::WATCH, watch.as_slice())?;
        }
        txn.commit()?;
        Ok(deleted)
    }

    /// Writes back-filled logs of the first job's watches and moves that job to `job_next`
    /// (dropping it when done), atomically. The main cursor is not touched.
    pub fn apply_backfill(
        &self,
        reg: &Registry,
        aggs: &AggSet,
        job: &BackfillJob,
        logs: &[RawLog],
        job_next: u64,
        view: ChainView,
    ) -> Result<Vec<Event>> {
        let header_ts = BTreeMap::new();
        let mut event_blocks: BTreeMap<u64, (B256, Option<u64>)> = BTreeMap::new();
        let mut min_topics: BTreeMap<B256, usize> = BTreeMap::new();
        let mut deltas = Deltas::new();
        let out;
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut events = txn.open_table(EVENTS)?;
            let mut idx_event = txn.open_table(IDX_EVENT)?;
            let mut idx_field = txn.open_table(IDX_FIELD)?;
            let mut blocks = txn.open_table(BLOCKS)?;
            let mut meta = txn.open_table(META)?;
            let mut jobs = jobs_in(&meta)?;
            if jobs.first() != Some(job) {
                return Err(Error::Inconsistent("back-fill job changed".into()));
            }
            out = write_logs(
                reg,
                aggs,
                logs,
                &header_ts,
                view,
                &mut events,
                &mut idx_event,
                &mut idx_field,
                &mut event_blocks,
                &mut min_topics,
                &mut deltas,
            )?;
            put_deltas(&mut txn.open_table(AGG)?, deltas)?;
            for (b, (hash, ts)) in &event_blocks {
                let existing: Option<BlockRec> = blocks
                    .get(*b)?
                    .map(|v| postcard::from_bytes(v.value()))
                    .transpose()?;
                let rec = match existing {
                    Some(r) => BlockRec {
                        has_events: true,
                        ..r
                    },
                    None => BlockRec {
                        hash: hash.0,
                        parent: None,
                        timestamp: *ts,
                        has_events: true,
                    },
                };
                blocks.insert(*b, postcard::to_allocvec(&rec)?.as_slice())?;
            }
            lower_min_topics(&mut meta, min_topics)?;
            if job_next >= jobs[0].end {
                jobs.remove(0);
            } else {
                jobs[0].next = job_next;
            }
            put_jobs(&mut meta, &jobs)?;
        }
        txn.commit()?;
        Ok(out)
    }

    /// Passes the selected events to `f` in key order, one at a time, from one read snapshot;
    /// stops at the limit or the first error. Without `f` only counts them, decoding events
    /// only for conditions the indexes cannot answer. Returns their number.
    pub fn visit<E: From<Error>>(
        &self,
        reg: &Registry,
        q: &Selection<'_>,
        mut f: Option<&mut dyn FnMut(Event) -> std::result::Result<(), E>>,
    ) -> std::result::Result<usize, E> {
        struct Part<'a> {
            scan: Scan,
            head: Option<Key>,
            /// Conditions to check on the decoded event.
            rest: Vec<(u8, B256)>,
            /// The contract to check, if the signature is watched on others too.
            contract: Option<&'a Address>,
        }
        let db = self.db();
        let txn = db.begin_read().map_err(Error::from)?;
        let meta = txn.open_table(META).map_err(Error::from)?;
        let number = |key: &str| -> Result<Option<u64>> {
            meta.get(key)?.map(|v| bytes_u64(v.value())).transpose()
        };
        let view = ChainView {
            head: number(meta_key::HEAD)?.unwrap_or(0),
            finalized: number(meta_key::FINALIZED)?,
        };
        let mut parts = Vec::with_capacity(q.parts.len());
        for (spec, conds) in &q.parts {
            let sel = spec.selector;
            let contract = q.contract.as_ref().filter(|_| {
                let watched = reg.pairs().filter(|(_, s)| *s == sel).count();
                watched > 1 || !reg.pairs().any(|p| Some(p) == q.contract.map(|c| (c, sel)))
            });
            let min_topics = number(&min_topics_key(&sel))?.map(|n| n as usize);
            let (indexed, rest): (Vec<_>, Vec<_>) = conds
                .iter()
                .partition(|(f, _)| spec.field_always_indexed(*f, min_topics));
            let mut scan = Scan::new(&txn, &sel, &indexed, q.blocks)?;
            parts.push(Part {
                head: scan.next(q.reverse)?,
                scan,
                rest,
                contract,
            });
        }
        let events = txn.open_table(EVENTS).map_err(Error::from)?;
        let mut n = 0;
        while q.limit.is_none_or(|l| n < l) {
            // The next key among all signatures.
            let heads = parts.iter_mut().filter(|p| p.head.is_some());
            let next = if q.reverse {
                heads.max_by_key(|p| p.head)
            } else {
                heads.min_by_key(|p| p.head)
            };
            let Some(part) = next else { break };
            let Some(key) = part.head else { break };
            part.head = part.scan.next(q.reverse)?;

            if f.is_none() && part.rest.is_empty() && part.contract.is_none() {
                n += 1;
                continue;
            }
            let Some(v) = events.get(key).map_err(Error::from)? else {
                continue;
            };
            // The address comes first in a stored log.
            if let Some(c) = part.contract
                && v.value().get(..20) != Some(c.as_slice())
            {
                continue;
            }
            if f.is_some() || !part.rest.is_empty() {
                let stored = postcard::from_bytes(v.value()).map_err(Error::from)?;
                let Some(ev) = build_event(reg, key, stored, view) else {
                    continue;
                };
                let field = |i: u8| ev.fields.get(usize::from(i)).and_then(|(_, v)| v.as_word());
                if !part.rest.iter().all(|(i, w)| field(*i) == Some(*w)) {
                    continue;
                }
                if let Some(f) = &mut f {
                    f(ev)?;
                }
            }
            n += 1;
        }
        Ok(n)
    }
}

fn jobs_in(meta: &impl ReadableTable<&'static str, &'static [u8]>) -> Result<Vec<BackfillJob>> {
    match meta.get(meta_key::BACKFILL)? {
        None => Ok(Vec::new()),
        Some(v) => serde_json::from_slice(v.value())
            .map_err(|e| Error::Storage(format!("corrupted back-fill list: {e}"))),
    }
}

fn put_jobs(meta: &mut redb::Table<&str, &[u8]>, jobs: &[BackfillJob]) -> Result<()> {
    if jobs.is_empty() {
        meta.remove(meta_key::BACKFILL)?;
    } else {
        let v = serde_json::to_vec(jobs).map_err(|e| Error::Storage(e.to_string()))?;
        meta.insert(meta_key::BACKFILL, v.as_slice())?;
    }
    Ok(())
}

fn lower_min_topics(
    meta: &mut redb::Table<&str, &[u8]>,
    min_topics: BTreeMap<B256, usize>,
) -> Result<()> {
    for (sel, n) in min_topics {
        let key = min_topics_key(&sel);
        let old = meta
            .get(key.as_str())?
            .map(|v| bytes_u64(v.value()))
            .transpose()?;
        if old.is_none_or(|o| (n as u64) < o) {
            meta.insert(key.as_str(), u64_bytes(n as u64).as_slice())?;
        }
    }
    Ok(())
}

/// Inserts logs with their index entries; collects the blocks they are in and the smallest
/// topic count per event. Returns the decoded events.
#[allow(clippy::too_many_arguments)]
fn write_logs(
    reg: &Registry,
    aggs: &AggSet,
    logs: &[RawLog],
    header_ts: &BTreeMap<u64, u64>,
    view: ChainView,
    events: &mut redb::Table<(u64, u64), &[u8]>,
    idx_event: &mut redb::Table<&[u8], ()>,
    idx_field: &mut redb::Table<&[u8], ()>,
    event_blocks: &mut BTreeMap<u64, (B256, Option<u64>)>,
    min_topics: &mut BTreeMap<B256, usize>,
    deltas: &mut Deltas,
) -> Result<Vec<Event>> {
    let mut out = Vec::with_capacity(logs.len());
    let mut field_keys = Vec::with_capacity(logs.len() * 2);
    for log in logs {
        let Some(sel) = log.topics.first().copied() else {
            continue;
        };
        let Some(spec) = reg.spec(&sel) else { continue };
        let fields = match spec.decode(&log.topics, &log.data) {
            Ok(f) => f,
            Err(e) => {
                warn!(block = log.block_number, log_index = log.log_index, error = %e, "skipping undecodable log");
                continue;
            }
        };
        let (b, i) = (log.block_number, log.log_index);
        let ts = log.block_timestamp.or_else(|| header_ts.get(&b).copied());
        let stored = StoredLog::from_raw(log, ts);
        let existed = events
            .insert((b, i), postcard::to_allocvec(&stored)?.as_slice())?
            .is_some();
        if !existed {
            aggs.add(deltas, log.address, &sel, &fields, 1);
        }
        idx_event.insert(keys::event_key(&sel, b, i).as_slice(), ())?;
        for (fi, w) in spec.index_words(&log.topics) {
            field_keys.push(keys::field_key(&sel, fi, &w, b, i));
        }
        let n = log.topics.len();
        min_topics
            .entry(sel)
            .and_modify(|m| *m = (*m).min(n))
            .or_insert(n);
        event_blocks.insert(b, (log.block_hash, ts));
        out.push(Event {
            name: spec.name.clone(),
            address: log.address,
            block_number: b,
            block_hash: log.block_hash,
            block_timestamp: ts,
            tx_hash: log.tx_hash,
            log_index: i,
            fields,
            status: Status::compute(b, view.head, view.finalized),
            topics: log.topics.clone(),
            data: log.data.clone(),
        });
    }
    // Field values come in random order; sorted, neighbours land on the same page.
    field_keys.sort_unstable();
    for k in &field_keys {
        idx_field.insert(k.as_slice(), ())?;
    }
    Ok(out)
}

/// Adds accumulated changes to the aggregate rows, deleting rows that drop to zero.
fn put_deltas(t: &mut redb::Table<&[u8], &[u8]>, deltas: Deltas) -> Result<()> {
    for (key, (dc, ds)) in deltas {
        if dc == 0 && ds.is_zero() {
            continue;
        }
        let (c, s) = match t.get(key.as_slice())? {
            Some(v) => aggregate::decode_row(v.value())?,
            None => (0, alloy_primitives::I256::ZERO),
        };
        let (c, s) = (c + dc, s.wrapping_add(ds));
        if c == 0 && s.is_zero() {
            t.remove(key.as_slice())?;
        } else {
            t.insert(key.as_slice(), aggregate::encode_row(c, s).as_slice())?;
        }
    }
    Ok(())
}

fn min_topics_key(sel: &B256) -> String {
    format!("min_topics:{sel}")
}

fn write_view(t: &mut redb::Table<&str, &[u8]>, view: ChainView) -> Result<()> {
    t.insert(meta_key::HEAD, u64_bytes(view.head).as_slice())?;
    if let Some(f) = view.finalized {
        t.insert(meta_key::FINALIZED, u64_bytes(f).as_slice())?;
    }
    Ok(())
}

fn build_event(
    reg: &Registry,
    (b, i): (u64, u64),
    stored: StoredLog,
    view: ChainView,
) -> Option<Event> {
    let topics = stored.topics();
    let spec = reg.spec(topics.first()?)?;
    let fields = spec.decode(&topics, &stored.data).ok()?;
    Some(Event {
        name: spec.name.clone(),
        address: Address::from(stored.address),
        block_number: b,
        block_hash: B256::from(stored.block_hash),
        block_timestamp: stored.timestamp,
        tx_hash: B256::from(stored.tx_hash),
        log_index: i,
        fields,
        status: Status::compute(b, view.head, view.finalized),
        topics,
        data: stored.data.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::address;

    fn set_version(path: &Path, version: u64, drop_aggregates: bool) {
        let db = Database::open(path).unwrap();
        let txn = db.begin_write().unwrap();
        if drop_aggregates {
            txn.delete_table(AGG).unwrap();
        }
        txn.open_table(META)
            .unwrap()
            .insert(meta_key::VERSION, u64_bytes(version).as_slice())
            .unwrap();
        txn.commit().unwrap();
    }

    #[test]
    fn an_unfinished_new_file_is_started_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("u.db");
        drop(Database::create(&path).unwrap());
        let full = std::fs::read(&path).unwrap();
        // As redb leaves it before writing the signature: with and without the header.
        for header in [320, 0] {
            let mut data = vec![0; full.len()];
            data[9..header.max(9)].copy_from_slice(&full[9..header.max(9)]);
            std::fs::write(&path, &data).unwrap();
            assert!(Database::create(&path).is_err());
            let store = Store::open(&path, DEFAULT_CACHE_SIZE).unwrap();
            assert!(store.meta().unwrap().is_none());
        }
        // Anything with content is left alone.
        let mut foreign = vec![0; 100_000];
        foreign[50_000] = 1;
        for data in [foreign, b"some notes".to_vec(), vec![0; 10]] {
            std::fs::write(&path, &data).unwrap();
            assert!(Store::open(&path, DEFAULT_CACHE_SIZE).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), data);
        }
    }

    #[test]
    fn format_upgrade_and_reconfigure() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v.db");
        let watches = [WatchSpec {
            address: address!("0x00000000000000000000000000000000000000aa"),
            signatures: vec!["Transfer(address,address,uint256)".into()],
        }];
        Store::open(&path, DEFAULT_CACHE_SIZE)
            .unwrap()
            .init(1, &watches, 5)
            .unwrap();

        set_version(&path, 2, true);
        let store = Store::open(&path, DEFAULT_CACHE_SIZE).unwrap();
        let meta = store.meta().unwrap().unwrap();
        assert_eq!(meta.next_block, 5);
        assert!(store.aggregates().unwrap().is_empty());
        assert!(store.aggregate_rows("balances", None).unwrap().is_empty());
        drop(store);
        assert_eq!(
            Store::open(&path, DEFAULT_CACHE_SIZE)
                .unwrap()
                .meta_u64(meta_key::VERSION)
                .unwrap(),
            Some(FORMAT_VERSION)
        );

        // Deleting events forgets the aggregates in the same transaction.
        let store = Store::open(&path, DEFAULT_CACHE_SIZE).unwrap();
        let reg = Registry::new(&watches).unwrap();
        let aggs = AggSet::resolve(vec![Aggregate::count("n", "Transfer")], &reg).unwrap();
        let sel = reg.selectors()[0];
        let log = RawLog {
            address: watches[0].address,
            topics: vec![sel, B256::ZERO, B256::ZERO],
            data: B256::ZERO.to_vec().into(),
            block_number: 5,
            block_hash: B256::ZERO,
            block_timestamp: None,
            tx_hash: B256::ZERO,
            log_index: 0,
            removed: false,
        };
        store.sync_aggregates(&reg, &aggs).unwrap();
        let view = ChainView {
            head: 5,
            finalized: None,
        };
        store.apply(&reg, &aggs, &[log], &[], 6, view).unwrap();
        assert_eq!(store.aggregate_rows("n", None).unwrap().len(), 1);
        let removed = [(watches[0].address, sel)];
        let n = store
            .reconfigure(&reg, &reg, &removed, &watches, vec![])
            .unwrap();
        assert_eq!(n, 1);
        assert!(store.aggregate_rows("n", None).unwrap().is_empty());
        assert!(store.aggregates().unwrap().is_empty());
        drop(store);

        set_version(&path, 1, false);
        assert!(matches!(
            Store::open(&path, DEFAULT_CACHE_SIZE).unwrap().meta(),
            Err(Error::UnsupportedFormat { found: 1, .. })
        ));
    }
}
