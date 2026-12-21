//! The single-file store on top of redb.
//!
//! | table       | key                                   | value                              |
//! |-------------|---------------------------------------|------------------------------------|
//! | `meta`      | setting name                          | format version, chain id, cursor…  |
//! | `blocks`    | block number                          | hash, parent, time (recent + event blocks) |
//! | `events`    | `(block, log_index)`                  | raw log (postcard)                 |
//! | `idx_event` | `selector ‖ block ‖ log_index`        | `()`                               |
//! | `idx_field` | `selector ‖ field ‖ word ‖ block ‖ log_index` | `()`                       |
//!
//! Every batch (events, index entries, block headers and the cursor) is written in one redb
//! transaction, so a crash leaves the file either before or after the batch, never in between.

mod keys;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use alloy_primitives::{Address, B256};
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::abi::{Registry, WatchSpec};
use crate::error::{Error, Result};
use crate::types::{BlockHeader, Event, RawLog, Status};
pub(crate) use keys::{event_key, field_key};

/// Bumped on every incompatible change of the file layout.
pub(crate) const FORMAT_VERSION: u64 = 2;
/// How many recent block headers are always kept for reorg detection.
pub(crate) const KEEP_BLOCKS: u64 = 128;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const BLOCKS: TableDefinition<u64, &[u8]> = TableDefinition::new("blocks");
const EVENTS: TableDefinition<(u64, u64), &[u8]> = TableDefinition::new("events");
const IDX_EVENT: TableDefinition<&[u8], ()> = TableDefinition::new("idx_event");
const IDX_FIELD: TableDefinition<&[u8], ()> = TableDefinition::new("idx_field");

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

/// Which index a [`Scan`] walks.
#[derive(Debug, Clone, Copy)]
pub(crate) enum IndexKind {
    Event,
    Field,
}

/// An inclusive key range over one index table.
#[derive(Debug, Clone)]
pub(crate) struct Scan {
    pub index: IndexKind,
    pub lo: Vec<u8>,
    pub hi: Vec<u8>,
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

fn u64_bytes(v: u64) -> [u8; 8] {
    v.to_be_bytes()
}

fn bytes_u64(b: &[u8]) -> Result<u64> {
    b.try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| Error::Storage("corrupted meta value".into()))
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let db = Database::create(&path)?;
        let txn = db.begin_write()?;
        {
            txn.open_table(META)?;
            txn.open_table(BLOCKS)?;
            txn.open_table(EVENTS)?;
            txn.open_table(IDX_EVENT)?;
            txn.open_table(IDX_FIELD)?;
        }
        txn.commit()?;
        Ok(Self {
            db: RwLock::new(db),
            path,
            gate: Arc::new(tokio::sync::RwLock::new(())),
        })
    }

    fn db(&self) -> RwLockReadGuard<'_, Database> {
        self.db.read().unwrap_or_else(|e| e.into_inner())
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
        let mut db = self.db.write().unwrap_or_else(|e| e.into_inner());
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
            if version != FORMAT_VERSION {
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
        let txn = db.begin_write()?;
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
    pub fn min_topics(&self, sel: &B256) -> Result<Option<usize>> {
        Ok(self.meta_u64(&min_topics_key(sel))?.map(|n| n as usize))
    }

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
        let txn = db.begin_write()?;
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
            let txn = db.begin_write()?;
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
    pub fn apply(
        &self,
        reg: &Registry,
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
        let db = self.db();
        let txn = db.begin_write()?;
        {
            let mut events = txn.open_table(EVENTS)?;
            let mut idx_event = txn.open_table(IDX_EVENT)?;
            let mut idx_field = txn.open_table(IDX_FIELD)?;
            let mut blocks = txn.open_table(BLOCKS)?;
            let mut meta = txn.open_table(META)?;

            out = write_logs(
                reg,
                logs,
                &header_ts,
                view,
                &mut events,
                &mut idx_event,
                &mut idx_field,
                &mut event_blocks,
                &mut min_topics,
            )?;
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
    pub fn rollback(&self, reg: &Registry, new_next: u64, view: ChainView) -> Result<Vec<Event>> {
        let mut removed = Vec::new();
        let db = self.db();
        let txn = db.begin_write()?;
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
                if let Some(ev) = build_event(reg, (b, i), stored, view) {
                    removed.push(ev);
                }
            }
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
        let txn = db.begin_write()?;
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
        job: &BackfillJob,
        logs: &[RawLog],
        job_next: u64,
        view: ChainView,
    ) -> Result<Vec<Event>> {
        let header_ts = BTreeMap::new();
        let mut event_blocks: BTreeMap<u64, (B256, Option<u64>)> = BTreeMap::new();
        let mut min_topics: BTreeMap<B256, usize> = BTreeMap::new();
        let out;
        let db = self.db();
        let txn = db.begin_write()?;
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
                logs,
                &header_ts,
                view,
                &mut events,
                &mut idx_event,
                &mut idx_field,
                &mut event_blocks,
                &mut min_topics,
            )?;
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

    /// Runs index scans in one read snapshot, loads matching events in key order and keeps
    /// those accepted by `keep`, up to `limit`.
    pub fn collect(
        &self,
        reg: &Registry,
        scans: &[Scan],
        reverse: bool,
        limit: Option<usize>,
        mut keep: impl FnMut(&Event) -> bool,
    ) -> Result<Vec<Event>> {
        let db = self.db();
        let txn = db.begin_read()?;
        let view = {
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
            ChainView { head, finalized }
        };
        let mut found: Vec<(u64, u64)> = Vec::new();
        for scan in scans {
            match scan.index {
                IndexKind::Event => {
                    let t = txn.open_table(IDX_EVENT)?;
                    for item in t.range(scan.lo.as_slice()..=scan.hi.as_slice())? {
                        found.push(keys::tail_key(item?.0.value()));
                    }
                }
                IndexKind::Field => {
                    let t = txn.open_table(IDX_FIELD)?;
                    for item in t.range(scan.lo.as_slice()..=scan.hi.as_slice())? {
                        found.push(keys::tail_key(item?.0.value()));
                    }
                }
            }
        }
        found.sort_unstable();
        found.dedup();
        if reverse {
            found.reverse();
        }
        let events = txn.open_table(EVENTS)?;
        let mut out = Vec::new();
        for key in found {
            if limit.is_some_and(|l| out.len() >= l) {
                break;
            }
            let Some(v) = events.get(key)? else { continue };
            let stored: StoredLog = postcard::from_bytes(v.value())?;
            if let Some(ev) = build_event(reg, key, stored, view)
                && keep(&ev)
            {
                out.push(ev);
            }
        }
        Ok(out)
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
    logs: &[RawLog],
    header_ts: &BTreeMap<u64, u64>,
    view: ChainView,
    events: &mut redb::Table<(u64, u64), &[u8]>,
    idx_event: &mut redb::Table<&[u8], ()>,
    idx_field: &mut redb::Table<&[u8], ()>,
    event_blocks: &mut BTreeMap<u64, (B256, Option<u64>)>,
    min_topics: &mut BTreeMap<B256, usize>,
) -> Result<Vec<Event>> {
    let mut out = Vec::with_capacity(logs.len());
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
        events.insert((b, i), postcard::to_allocvec(&stored)?.as_slice())?;
        idx_event.insert(keys::event_key(&sel, b, i).as_slice(), ())?;
        for (fi, w) in spec.index_words(&log.topics) {
            idx_field.insert(keys::field_key(&sel, fi, &w, b, i).as_slice(), ())?;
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
    Ok(out)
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
