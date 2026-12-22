//! The single-file store on top of redb.
//!
//! | table       | key                                   | value                              |
//! |-------------|---------------------------------------|------------------------------------|
//! | `meta`      | setting name                          | format version, chain id, cursor…  |
//! | `blocks`    | block number                          | hash, parent, time (recent + event blocks) |
//! | `events`    | `(block, log_index)`                  | raw log (postcard)                 |
//! | `idx_event` | `selector ‖ block ‖ log_index`        | `()`                               |
//! | `idx_field` | `selector ‖ field ‖ word ‖ block ‖ log_index` | `()`                       |
//! | `aggregates`| `keccak(name)[..8] ‖ contract ‖ group` | `count ‖ sum` (see [`crate::aggregate`]); with a period its start precedes the group |
//!
//! Every batch (events, index entries, block headers and the cursor) is written in one redb
//! transaction, so a crash leaves the file either before or after the batch, never in between.
//!
//! `idx_field` is the only table written at random places, which gets slow once it outgrows the
//! page cache. So while the sync is far behind, batches leave it alone: the events from some
//! block on (the *tail*, see [`Tail`]) have no complete entries there, queries read them
//! directly, and [`Store::index_tail`] adds the entries later in one sorted pass.

mod bulk;
mod keys;
mod scan;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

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
/// The version of a file while it has a tail, so that releases that do not know about tails
/// refuse it instead of missing events. Back to [`FORMAT_VERSION`] once the tail is indexed.
const TAIL_VERSION: u64 = 4;
/// The version of a file, with or without a tail, that keeps aggregates with periods:
/// releases that do not know about them would mix up their rows.
const PERIOD_VERSION: u64 = 5;
/// Every version this release reads as it is.
const READABLE: [u64; 3] = [FORMAT_VERSION, TAIL_VERSION, PERIOD_VERSION];
/// Tails shorter than this many events are left until the sync catches up.
const MIN_TAIL: u64 = 1_000_000;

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
    /// See [`super::Tail`].
    pub const TAIL: &str = "index_tail";
}

/// Events from block `from` on may lack `idx_field` entries. Entries they do have are of no
/// use: an interrupted [`Store::index_tail`] leaves some behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tail {
    pub from: u64,
    /// How many events were stored when the tail started.
    pub before: u64,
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

    /// Releases before 0.5 stored the 0 that some providers send for an unknown time.
    fn lacks_time(&self, block: u64) -> bool {
        self.timestamp.is_none_or(|t| t == 0 && block != 0)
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
    /// Events of these signatures, each with the field values wanted. An event that several
    /// parts select counts once.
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
    /// Makes a running [`Store::index_tail`] give up.
    pub stop: AtomicBool,
}

/// Creates an empty database at `path` in one step: under a temporary name next to it, renamed
/// once it is complete. If the process is killed meanwhile, `path` does not exist, whatever
/// state the unfinished file is in. That can be more than redb wrote: on macOS a new file was
/// seen with bytes in its first block that no write had put there, so it could not be told
/// from somebody else's file.
///
/// Never replaces a file. If this fails, redb creates the file in place, or says why not.
fn create_whole(path: &Path) -> Option<()> {
    let dir = match path.parent()? {
        p if p.as_os_str().is_empty() => Path::new("."),
        p => p,
    };
    let mut prefix = std::ffi::OsString::from(".");
    prefix.push(path.file_name()?);
    prefix.push(".");
    let mut new = tempfile::Builder::new();
    new.prefix(&prefix).suffix(".new");
    // As for any new file; the default is a private one.
    #[cfg(unix)]
    new.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
    let new = new.tempfile_in(dir).ok()?.into_temp_path();
    drop(Database::create(&new).ok()?);
    new.persist_noclobber(path).ok()
}

/// Empties a file whose creation was cut short (by a version that created it in place), so that it can be created again; `false` if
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
        if !path.exists() {
            let _ = create_whole(&path);
        }
        let db = match create() {
            Ok(db) => db,
            Err(redb::DatabaseError::DatabaseAlreadyOpen) => return Err(Error::InUse),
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
            stop: AtomicBool::new(false),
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
            if !READABLE.contains(&version) && version != UPGRADABLE_FROM {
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
        if !READABLE.contains(&version) {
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

    /// The tail, and whether it has grown enough to be worth indexing now. Each pass rewrites
    /// most of the index, so it waits until the tail is half of what is indexed already: the
    /// total work stays proportional to the size of the file.
    pub fn tail(&self) -> Result<Option<(Tail, bool)>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let Some(tail) = tail_in(&txn.open_table(META)?)? else {
            return Ok(None);
        };
        let len = txn.open_table(EVENTS)?.len()?.saturating_sub(tail.before);
        Ok(Some((tail, len >= MIN_TAIL.max(tail.before / 2))))
    }

    /// Adds the missing index entries of the tail. If it is interrupted (or `stop` is set) the
    /// tail stays and the next call does it all again.
    pub fn index_tail(&self, reg: &Registry) -> Result<()> {
        // 16 MB of keys in memory at a time; small commits, because redb keeps the pages of
        // an open one in memory.
        self.index_tail_in(reg, 200_000, 100_000)
    }

    fn index_tail_in(&self, reg: &Registry, run_len: usize, commit_len: usize) -> Result<()> {
        let stopped = || match self.stop.load(Ordering::Relaxed) {
            true => Err(Error::Stopped),
            false => Ok(()),
        };
        let dir = match self.path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let db = self.db();
        let mut sorter = bulk::Sorter::new(dir, run_len);
        {
            // Closed before writing: pages an open read can see are not reused.
            let txn = db.begin_read()?;
            let Some(tail) = tail_in(&txn.open_table(META)?)? else {
                return Ok(());
            };
            let events = txn.open_table(EVENTS)?;
            for (n, item) in events.range((tail.from, 0)..)?.enumerate() {
                if n % 4096 == 0 {
                    stopped()?;
                }
                let (k, v) = item?;
                let (b, i) = k.value();
                let topics = topics_of(v.value())?;
                let Some((sel, spec)) = topics.first().and_then(|s| Some((s, reg.spec(s)?))) else {
                    continue;
                };
                for (field, word) in spec.index_words(&topics) {
                    let key = keys::field_key(sel, field, &word, b, i);
                    sorter.push(
                        key.as_slice()
                            .try_into()
                            .map_err(|_| Error::Storage("index key of unexpected length".into()))?,
                    )?;
                }
            }
        }
        // Several transactions, so that the file does not grow by a whole copy of the index.
        // Until the last one queries go on treating the tail as not indexed.
        let mut txn = None;
        let mut written = 0;
        let mut write = |keys: &[bulk::FieldKey]| -> Result<()> {
            stopped()?;
            // redb allows one write at a time: commit the last one before starting another.
            let open = match txn.take() {
                Some(open) => open,
                None => begin_write(&db)?,
            };
            {
                let mut t = open.open_table(IDX_FIELD)?;
                for k in keys {
                    t.insert(k.as_slice(), ())?;
                }
            }
            written += keys.len();
            if written >= commit_len {
                written = 0;
                open.commit()?;
            } else {
                txn = Some(open);
            }
            Ok(())
        };
        let mut chunk = Vec::with_capacity(4096);
        sorter.finish(|k| {
            chunk.push(*k);
            if chunk.len() == 4096.min(commit_len) {
                write(&chunk)?;
                chunk.clear();
            }
            Ok(())
        })?;
        write(&chunk)?;
        let txn = match txn {
            Some(open) => open,
            None => begin_write(&db)?,
        };
        put_tail(&mut txn.open_table(META)?, None)?;
        txn.commit()?;
        Ok(())
    }

    /// Writes logs, headers, index entries and the new cursor atomically. With `defer`, or if
    /// there is a tail already, the logs join the tail instead of getting `idx_field` entries.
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
        defer: bool,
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

            let mut tail = tail_in(&meta)?;
            if defer && tail.is_none() {
                let from = meta.get(meta_key::NEXT_BLOCK)?;
                tail = Some(Tail {
                    from: from.map_or(Ok(0), |v| bytes_u64(v.value()))?,
                    before: events.len()?,
                });
                put_tail(&mut meta, tail)?;
            }
            out = write_logs(
                reg,
                aggs,
                logs,
                &header_ts,
                view,
                &mut events,
                &mut idx_event,
                tail.is_none().then_some(&mut idx_field),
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
                        aggs.add(
                            &mut deltas,
                            ev.address,
                            &sel,
                            ev.block_timestamp,
                            &ev.fields,
                            -1,
                        )?;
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
            if let Some(tail) = tail_in(&meta)? {
                // Blocks written again from here on join the tail.
                let tail = Tail {
                    from: tail.from.min(new_next),
                    before: tail.before.min(events.len()?),
                };
                put_tail(&mut meta, Some(tail))?;
            }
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
        aggregates_in(&meta)
    }

    /// Blocks from `from` on, at most `limit`, with events whose block time is not known
    /// (some providers leave it out), and where to look for more.
    pub fn blocks_without_time(&self, from: u64, limit: usize) -> Result<(Vec<u64>, Option<u64>)> {
        let db = self.db();
        let txn = db.begin_read()?;
        let mut out = Vec::new();
        for item in txn.open_table(EVENTS)?.range((from, 0u64)..)? {
            let (k, v) = item?;
            let (b, _) = k.value();
            if out.last() == Some(&b) {
                continue;
            }
            let stored: StoredLog = postcard::from_bytes(v.value())?;
            if stored.lacks_time(b) {
                if out.len() == limit {
                    return Ok((out, Some(b)));
                }
                out.push(b);
            }
        }
        Ok((out, None))
    }

    /// Adds block times to events stored without.
    pub fn put_times(&self, times: &[(u64, u64)]) -> Result<()> {
        let db = self.db();
        let txn = begin_write(&db)?;
        {
            let mut events = txn.open_table(EVENTS)?;
            for (b, time) in times {
                let logs: Vec<((u64, u64), Vec<u8>)> = events
                    .range((*b, 0u64)..=(*b, u64::MAX))?
                    .map(|item| item.map(|(k, v)| (k.value(), v.value().to_vec())))
                    .collect::<std::result::Result<_, _>>()?;
                for (key, v) in logs {
                    let mut stored: StoredLog = postcard::from_bytes(&v)?;
                    if stored.lacks_time(*b) {
                        stored.timestamp = Some(*time);
                        events.insert(key, postcard::to_allocvec(&stored)?.as_slice())?;
                    }
                }
            }
        }
        txn.commit()?;
        Ok(())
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
                hi.extend_from_slice(&[0xff; aggregate::PERIOD_KEY - 8]);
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
                    only.add(
                        &mut deltas,
                        Address::from(stored.address),
                        &sel,
                        stored.timestamp,
                        &fields,
                        1,
                    )?;
                    if deltas.len() > 300_000 {
                        put_deltas(&mut table, std::mem::take(&mut deltas))?;
                    }
                }
                put_deltas(&mut table, deltas)?;
            }
            let defs = serde_json::to_vec(&aggs.defs).map_err(|e| Error::Storage(e.to_string()))?;
            let mut meta = txn.open_table(META)?;
            meta.insert(meta_key::AGGREGATES, defs.as_slice())?;
            put_version(&mut meta)?;
        }
        txn.commit()?;
        Ok(fresh.iter().map(|a| a.name().to_string()).collect())
    }

    /// Rows of aggregate `name` (of one contract, of periods starting in `time`, first and last
    /// inclusive, if given), in key order.
    pub fn aggregate_rows(
        &self,
        name: &str,
        contract: Option<Address>,
        time: Option<(u64, u64)>,
    ) -> Result<Vec<AggregateRow>> {
        let (first, last) = time.unwrap_or((0, u64::MAX));
        if first > last {
            return Ok(Vec::new());
        }
        let mut lo = aggregate::prefix(name).to_vec();
        let mut hi = lo.clone();
        if let Some(c) = contract {
            lo.extend_from_slice(c.as_slice());
            hi.extend_from_slice(c.as_slice());
            if time.is_some() {
                lo.extend_from_slice(&first.to_be_bytes());
                hi.extend_from_slice(&last.to_be_bytes());
            }
        }
        hi.resize(aggregate::PERIOD_KEY, 0xff);
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(AGG)?;
        let mut rows = Vec::new();
        for item in t.range(lo.as_slice()..=hi.as_slice())? {
            let (k, v) = item?;
            let row = aggregate::row_from(k.value(), v.value())?;
            if row.period_start.is_none_or(|p| first <= p && p <= last) {
                rows.push(row);
            }
        }
        Ok(rows)
    }

    /// The rows of group `key` of aggregate `name`, which has periods, in key order. Seeks to
    /// the key in every period instead of reading the other groups.
    pub fn aggregate_series(
        &self,
        name: &str,
        contract: Option<Address>,
        time: Option<(u64, u64)>,
        key: B256,
    ) -> Result<Vec<AggregateRow>> {
        let (first, last) = time.unwrap_or((0, u64::MAX));
        let prefix = aggregate::prefix(name);
        let row_key = |c: Address, period: u64| {
            let mut k = prefix.to_vec();
            k.extend_from_slice(c.as_slice());
            k.extend_from_slice(&period.to_be_bytes());
            k.extend_from_slice(key.as_slice());
            k
        };
        let mut hi = prefix.to_vec();
        hi.resize(aggregate::PERIOD_KEY, 0xff);
        let db = self.db();
        let txn = db.begin_read()?;
        let t = txn.open_table(AGG)?;
        let mut rows = Vec::new();
        if first > last {
            return Ok(rows);
        }
        let mut at = row_key(contract.unwrap_or(Address::ZERO), first);
        while let Some(item) = t.range(at.as_slice()..=hi.as_slice())?.next() {
            let (k, v) = item?;
            let row = aggregate::row_from(k.value(), v.value())?;
            if contract.is_some_and(|c| c != row.contract) {
                break;
            }
            let period = row.period_start.unwrap_or(0);
            let next = if period > last {
                // On to the next contract.
                let after = alloy_primitives::U160::from_be_bytes(row.contract.into_array());
                let Some(after) = after.checked_add(alloy_primitives::U160::from(1)) else {
                    break;
                };
                row_key(Address::from(after.to_be_bytes::<20>()), first)
            } else if period < first {
                row_key(row.contract, first)
            } else if row.key < key {
                row_key(row.contract, period)
            } else {
                if row.key == key {
                    rows.push(row);
                }
                match period.checked_add(1) {
                    Some(p) => row_key(row.contract, p),
                    None => break,
                }
            };
            at = next;
        }
        Ok(rows)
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
        let tail = tail_in(&meta)?.map(|t| t.from);
        let mut deltas = Deltas::new();
        for (sel, rule) in rules {
            let Some(spec) = reg.spec(&sel) else { continue };
            let field = match rule.group {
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
                    Some((field, key))
                }
                None if key.is_zero() => None,
                None => continue,
            };
            let mut scan = Scan::new(&txn, spec, field.as_slice(), (after, u64::MAX), tail)?;
            while let Some((b, i)) = scan.next(false)? {
                let Some(v) = events.get((b, i))? else {
                    continue;
                };
                let stored: StoredLog = postcard::from_bytes(v.value())?;
                if Address::from(stored.address) != contract {
                    continue;
                }
                let topics = stored.topics();
                if let Ok(fields) = spec.decode(&topics, &stored.data) {
                    aggregate::add_one(rule, &mut deltas, contract, None, &fields, 1)?;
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
                put_version(&mut meta)?;
            }
            put_jobs(&mut meta, &jobs)?;
            meta.insert(meta_key::WATCH, watch.as_slice())?;
        }
        txn.commit()?;
        Ok(deleted)
    }

    /// Writes back-filled logs of the first job's watches and moves that job to `job_next`
    /// (dropping it when done), atomically. The main cursor is not touched.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_backfill(
        &self,
        reg: &Registry,
        aggs: &AggSet,
        job: &BackfillJob,
        logs: &[RawLog],
        headers: &[BlockHeader],
        job_next: u64,
        view: ChainView,
    ) -> Result<Vec<Event>> {
        let header_ts = headers.iter().map(|h| (h.number, h.timestamp)).collect();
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
                Some(&mut idx_field),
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
            scan: Scan<'a>,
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
        let tail = tail_in(&meta)?.map(|t| t.from);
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
            let mut scan = Scan::new(&txn, spec, &indexed, q.blocks, tail)?;
            parts.push(Part {
                head: scan.next(q.reverse)?,
                scan,
                rest,
                contract,
            });
        }
        let events = txn.open_table(EVENTS).map_err(Error::from)?;
        let mut n = 0;
        // The last event selected. Parts that select the same event yield it in a row.
        let mut last = None;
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
            if last == Some(key) {
                continue;
            }

            if f.is_none() && part.rest.is_empty() && part.contract.is_none() {
                n += 1;
                last = Some(key);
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
            last = Some(key);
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

fn tail_in(meta: &impl ReadableTable<&'static str, &'static [u8]>) -> Result<Option<Tail>> {
    let Some(v) = meta.get(meta_key::TAIL)? else {
        return Ok(None);
    };
    let v = v.value();
    let (from, before) = v.split_at(v.len().min(8));
    Ok(Some(Tail {
        from: bytes_u64(from)?,
        before: bytes_u64(before)?,
    }))
}

fn put_tail(meta: &mut redb::Table<&str, &[u8]>, tail: Option<Tail>) -> Result<()> {
    match tail {
        Some(t) => {
            let v = [u64_bytes(t.from), u64_bytes(t.before)];
            meta.insert(meta_key::TAIL, v.as_flattened())?;
        }
        None => {
            meta.remove(meta_key::TAIL)?;
        }
    }
    put_version(meta)
}

/// Sets the format version to the lowest one that describes the file. To be called after
/// every change of the tail or the list of aggregates.
fn put_version(meta: &mut redb::Table<&str, &[u8]>) -> Result<()> {
    let version = if aggregates_in(meta)?.iter().any(|a| a.period().is_some()) {
        PERIOD_VERSION
    } else if meta.get(meta_key::TAIL)?.is_some() {
        TAIL_VERSION
    } else {
        FORMAT_VERSION
    };
    meta.insert(meta_key::VERSION, u64_bytes(version).as_slice())?;
    Ok(())
}

fn aggregates_in(meta: &impl ReadableTable<&'static str, &'static [u8]>) -> Result<Vec<Aggregate>> {
    match meta.get(meta_key::AGGREGATES)? {
        Some(v) => serde_json::from_slice(v.value()).map_err(|e| Error::Storage(e.to_string())),
        None => Ok(Vec::new()),
    }
}

/// The topics of a stored log, without reading the rest of it.
fn topics_of(stored: &[u8]) -> Result<Vec<B256>> {
    // The first two fields of `StoredLog`.
    let ((_, topics), _): (([u8; 20], Vec<[u8; 32]>), _) = postcard::take_from_bytes(stored)?;
    Ok(topics.into_iter().map(B256::from).collect())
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

/// Inserts logs with their index entries (without `idx_field`: not those); collects the blocks they are in and the smallest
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
    idx_field: Option<&mut redb::Table<&[u8], ()>>,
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
        let ts = header_ts.get(&b).copied().or_else(|| log.time());
        let stored = StoredLog::from_raw(log, ts);
        let existed = events
            .insert((b, i), postcard::to_allocvec(&stored)?.as_slice())?
            .is_some();
        if !existed {
            aggs.add(deltas, log.address, &sel, ts, &fields, 1)?;
        }
        idx_event.insert(keys::event_key(&sel, b, i).as_slice(), ())?;
        for (fi, w) in idx_field.iter().flat_map(|_| spec.index_words(&log.topics)) {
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
    if let Some(idx_field) = idx_field {
        for k in &field_keys {
            idx_field.insert(k.as_slice(), ())?;
        }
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
    fn a_new_file_appears_complete() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("n.db");
        let names = || -> Vec<_> {
            let files = std::fs::read_dir(dir.path()).unwrap();
            files.map(|f| f.unwrap().file_name()).collect()
        };
        assert_eq!(create_whole(&path), Some(()));
        assert_eq!(names(), ["n.db"]);
        drop(Database::open(&path).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode();
            let other = dir.path().join("other");
            std::fs::write(&other, "").unwrap();
            assert_eq!(mode(&path), mode(&other));
            std::fs::remove_file(other).unwrap();
        }

        // Another process was faster: its file stays.
        std::fs::write(&path, "theirs").unwrap();
        assert_eq!(create_whole(&path), None);
        assert_eq!(std::fs::read(&path).unwrap(), b"theirs");
        assert_eq!(names(), ["n.db"]);
        std::fs::remove_file(&path).unwrap();

        // An empty file is filled in place, and a missing folder is reported.
        std::fs::write(&path, "").unwrap();
        drop(Store::open(&path, DEFAULT_CACHE_SIZE).unwrap());
        assert_eq!(names(), ["n.db"]);
        let nowhere = dir.path().join("no/such/n.db");
        assert!(Store::open(&nowhere, DEFAULT_CACHE_SIZE).is_err());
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

    const TOKEN: Address = address!("0x00000000000000000000000000000000000000aa");

    fn word(n: u64) -> B256 {
        B256::left_padding_from(&n.to_be_bytes())
    }

    /// Three transfers per block, `fork` changes them.
    fn transfers(sel: B256, blocks: std::ops::Range<u64>, fork: u64) -> Vec<RawLog> {
        let log = |b: u64, i: u64| {
            let n = b * 3 + i + fork;
            RawLog {
                address: TOKEN,
                topics: vec![sel, word(n * 7 % 5), word(n * 11 % 3)],
                data: word(n).to_vec().into(),
                block_number: b,
                block_hash: word(b + fork),
                block_timestamp: None,
                tx_hash: B256::ZERO,
                log_index: i,
                removed: false,
            }
        };
        blocks
            .flat_map(|b| (0..3).map(move |i| log(b, i)))
            .collect()
    }

    /// Everything the field index answers: each `from`, `to` and pair, both ways, counted and
    /// limited, over several block ranges; and past values of an aggregate.
    fn answers(store: &Store, reg: &Registry, aggs: &AggSet) -> Vec<Vec<Key>> {
        let mut out = Vec::new();
        for (from, to) in (0..5).flat_map(|f| (0..4).map(move |t| (f, t))) {
            let conds = [(0, word(from)), (1, word(to))];
            for (fields, blocks) in [&conds[..], &conds[..1], &conds[1..]]
                .into_iter()
                .flat_map(|f| [(0, u64::MAX), (0, 9), (8, 13), (25, 30)].map(|b| (f, b)))
            {
                for (reverse, limit) in [(false, None), (true, None), (true, Some(2))] {
                    let q = Selection {
                        parts: vec![(&reg.all_specs()[0], fields.to_vec())],
                        contract: None,
                        blocks,
                        reverse,
                        limit,
                    };
                    let mut keys = Vec::new();
                    let mut f = |e: Event| {
                        keys.push(e.key());
                        Ok::<_, Error>(())
                    };
                    store.visit(reg, &q, Some(&mut f)).unwrap();
                    let n = store.visit::<Error>(reg, &q, None).unwrap();
                    assert_eq!(n, keys.len());
                    out.push(keys);
                }
            }
        }
        for (user, block) in (0..5).flat_map(|u| [3, 12, 25].map(|b| (u, b))) {
            let row = store.aggregate_row_at(reg, aggs, "sent", TOKEN, word(user), block);
            out.push(vec![(row.unwrap().map_or(0, |r| r.count), 0)]);
        }
        out
    }

    #[test]
    fn deferred_index_answers_like_the_direct_one() {
        let dir = tempfile::tempdir().unwrap();
        let watches = [WatchSpec {
            address: TOKEN,
            signatures: vec!["Transfer(address,address,uint256)".into()],
        }];
        let reg = Registry::new(&watches).unwrap();
        let sel = reg.selectors()[0];
        let sent = Aggregate::sum("sent", "Transfer", "arg2").by("arg0");
        let aggs = AggSet::resolve(vec![sent], &reg).unwrap();
        let view = ChainView::default();
        let open = |name: &str| {
            let store = Store::open(dir.path().join(name), DEFAULT_CACHE_SIZE).unwrap();
            store.init(1, &watches, 0).unwrap();
            store.sync_aggregates(&reg, &aggs).unwrap();
            store
        };
        let (direct, deferred) = (open("direct.db"), open("deferred.db"));
        let write = |blocks: std::ops::Range<u64>, fork, defer| {
            let logs = transfers(sel, blocks.clone(), fork);
            for (store, defer) in [(&direct, false), (&deferred, defer)] {
                store
                    .apply(&reg, &aggs, &logs, &[], blocks.end, view, defer)
                    .unwrap();
            }
        };
        let same = |what: &str| {
            assert!(
                answers(&direct, &reg, &aggs) == answers(&deferred, &reg, &aggs),
                "{what}"
            );
        };
        let index = |store: &Store| -> Vec<Vec<u8>> {
            let db = store.db();
            let t = db.begin_read().unwrap().open_table(IDX_FIELD).unwrap();
            let keys = t.iter().unwrap().map(|i| i.unwrap().0.value().to_vec());
            keys.collect()
        };
        let version = || deferred.meta_u64(meta_key::VERSION).unwrap().unwrap();

        write(0..10, 0, false);
        assert_eq!(
            (version(), deferred.tail().unwrap()),
            (FORMAT_VERSION, None)
        );
        write(10..20, 0, true);
        // Joins the tail even if not asked to.
        write(20..30, 0, false);
        let tail = Tail {
            from: 10,
            before: 30,
        };
        assert_eq!(deferred.tail().unwrap(), Some((tail, false)));
        assert_eq!(version(), TAIL_VERSION);
        assert!(index(&deferred).len() < index(&direct).len());
        same("with a tail");

        // Stopped before anything is written, and after some of it is.
        deferred.stop.store(true, Ordering::Relaxed);
        assert!(matches!(deferred.index_tail(&reg), Err(Error::Stopped)));
        deferred.stop.store(false, Ordering::Relaxed);
        {
            let some = index(&direct).into_iter().step_by(3);
            let db = deferred.db();
            let txn = begin_write(&db).unwrap();
            for k in some {
                let mut t = txn.open_table(IDX_FIELD).unwrap();
                t.insert(k.as_slice(), ()).unwrap();
            }
            txn.commit().unwrap();
        }
        same("with an interrupted pass");

        // Reorgs into the tail and below its start.
        for (next, from) in [(25, 10), (7, 7)] {
            for store in [&direct, &deferred] {
                store.rollback(&reg, &aggs, next, view).unwrap();
            }
            assert_eq!(deferred.tail().unwrap().unwrap().0.from, from);
            same("after a rollback");
            write(next..30, next, false);
            same("after writing again");
        }

        // Many sorted runs and many transactions.
        deferred.index_tail_in(&reg, 10, 1).unwrap();
        assert_eq!(
            (version(), deferred.tail().unwrap()),
            (FORMAT_VERSION, None)
        );
        assert!(index(&deferred) == index(&direct));
        same("indexed");
        write(30..35, 0, false);
        assert!(index(&deferred) == index(&direct));
        // A tail with no events in it.
        deferred.rollback(&reg, &aggs, 30, view).unwrap();
        direct.rollback(&reg, &aggs, 30, view).unwrap();
        write(30..30, 0, true);
        deferred.index_tail(&reg).unwrap();
        assert!(index(&deferred) == index(&direct));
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
        assert!(
            store
                .aggregate_rows("balances", None, None)
                .unwrap()
                .is_empty()
        );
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
        store
            .apply(&reg, &aggs, &[log], &[], 6, view, false)
            .unwrap();
        assert_eq!(store.aggregate_rows("n", None, None).unwrap().len(), 1);
        let removed = [(watches[0].address, sel)];
        let n = store
            .reconfigure(&reg, &reg, &removed, &watches, vec![])
            .unwrap();
        assert_eq!(n, 1);
        assert!(store.aggregate_rows("n", None, None).unwrap().is_empty());
        assert!(store.aggregates().unwrap().is_empty());
        drop(store);

        set_version(&path, 1, false);
        assert!(matches!(
            Store::open(&path, DEFAULT_CACHE_SIZE).unwrap().meta(),
            Err(Error::UnsupportedFormat { found: 1, .. })
        ));
    }

    /// Releases before 0.5 must not touch rows with periods: they read the list of aggregates
    /// without noticing the period.
    #[test]
    fn periods_raise_the_format_version() {
        use crate::Period;
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("t.db"), DEFAULT_CACHE_SIZE).unwrap();
        let watches = [WatchSpec {
            address: Address::repeat_byte(1),
            signatures: vec!["Transfer(address,address,uint256)".into()],
        }];
        let reg = Registry::new(&watches).unwrap();
        store.init(1, &watches, 0).unwrap();
        let sync = |defs: Vec<Aggregate>| {
            let aggs = AggSet::resolve(defs, &reg).unwrap();
            store.sync_aggregates(&reg, &aggs).unwrap();
            store.meta().unwrap().unwrap(); // still readable
            store.meta_u64(meta_key::VERSION).unwrap()
        };
        let count = || Aggregate::count("n", "Transfer");
        assert_eq!(sync(vec![count()]), Some(FORMAT_VERSION));
        let per_day = vec![count().per(Period::Day)];
        assert_eq!(sync(per_day.clone()), Some(PERIOD_VERSION));

        // A tail does not lower it.
        let aggs = AggSet::resolve(per_day, &reg).unwrap();
        let view = ChainView::default();
        store.apply(&reg, &aggs, &[], &[], 5, view, true).unwrap();
        assert_eq!(store.meta_u64(meta_key::VERSION).unwrap(), Some(5));
        assert_eq!(sync(vec![count()]), Some(TAIL_VERSION));
        store.index_tail(&reg).unwrap();
        assert_eq!(sync(vec![]), Some(FORMAT_VERSION));
    }

    /// Zero, stored by older releases, counts as an unknown time.
    #[test]
    fn unknown_times_are_found_and_filled_in() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("t.db"), DEFAULT_CACHE_SIZE).unwrap();
        let put = |b: u64, i: u64, timestamp| {
            let log = StoredLog {
                address: [1; 20],
                topics: vec![],
                data: vec![],
                block_hash: [0; 32],
                tx_hash: [0; 32],
                timestamp,
            };
            let txn = begin_write(&store.db()).unwrap();
            let v = postcard::to_allocvec(&log).unwrap();
            txn.open_table(EVENTS)
                .unwrap()
                .insert((b, i), v.as_slice())
                .unwrap();
            txn.commit().unwrap();
        };
        put(0, 0, Some(0)); // a genesis block may well have time 0
        put(3, 0, None);
        put(3, 7, Some(0));
        put(4, 0, Some(44));
        put(5, 1, Some(0));
        put(6, 0, None);
        let find = |from, limit| store.blocks_without_time(from, limit).unwrap();
        assert_eq!(find(0, 10), (vec![3, 5, 6], None));
        assert_eq!(find(0, 2), (vec![3, 5], Some(6)));
        assert_eq!(find(6, 2), (vec![6], None));
        store.put_times(&[(3, 33), (5, 55)]).unwrap();
        assert_eq!(find(0, 10), (vec![6], None));
    }
}
