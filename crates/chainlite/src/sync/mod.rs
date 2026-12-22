//! Background synchronisation: backfill in adaptive ranges, then follow the head block by
//! block (a few at a time), detecting reorgs through the parent-hash chain.

use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{B256, BloomInput};
use tracing::{debug, info, warn};

use crate::abi::Registry;
use crate::builder::{Shared, blocking};
use crate::error::{Error, Result, RpcError};
use crate::rpc::{BlockSelector, BlockTag, BoxFuture, LogFilter, Rpc};
use crate::store::ChainView;
use crate::types::{BlockHeader, Finality, Notification, RawLog};

#[derive(Debug, Clone)]
pub(crate) struct SyncConfig {
    pub finality: Finality,
    pub poll_interval: Duration,
    pub initial_range: u64,
    pub max_range: u64,
    /// Blocks closer than this to the target are processed one by one with hash checks.
    pub reorg_window: u64,
}

enum Step {
    Advanced,
    Idle,
    /// Index the tail (see [`crate::store::Tail`]) before going on.
    IndexTail,
}

pub(crate) struct Syncer {
    shared: Arc<Shared>,
    rpc: Arc<dyn Rpc>,
    cfg: SyncConfig,
    range: u64,
    /// Smallest range the provider rejected; growth stays below it until it is re-probed.
    ceiling: Option<u64>,
    successes_at_ceiling: u32,
    view: ChainView,
    /// Source of trusted headers (`verify` feature); `None`: logs are taken on trust.
    trusted: Option<Arc<dyn Rpc>>,
    /// Times in a row the node refused logs by block hash but gave them by number.
    hash_refusals: u32,
    /// New head numbers from a WebSocket subscription (`ws` feature).
    heads: Option<tokio::sync::watch::Receiver<u64>>,
}

impl Syncer {
    pub fn new(shared: Arc<Shared>, rpc: Arc<dyn Rpc>, cfg: SyncConfig) -> Self {
        let range = cfg.initial_range.clamp(1, cfg.max_range.max(1));
        Self {
            shared,
            rpc,
            cfg,
            range,
            ceiling: None,
            successes_at_ceiling: 0,
            view: ChainView::default(),
            trusted: None,
            hash_refusals: 0,
            heads: None,
        }
    }

    /// Wakes up on new heads from a subscription instead of polling every `poll_interval`.
    #[cfg(feature = "ws")]
    pub fn with_heads(mut self, heads: tokio::sync::watch::Receiver<u64>) -> Self {
        self.heads = Some(heads);
        self
    }

    /// Waits until a new block may exist: the next announced head while the subscription is
    /// up (polling rarely, in case announcements stop), otherwise `poll_interval`.
    async fn idle(&mut self) {
        /// Polling interval while the subscription is up: a safety net only.
        const SUBSCRIBED_POLL: Duration = Duration::from_secs(30);
        let Some(heads) = &mut self.heads else {
            return tokio::time::sleep(self.cfg.poll_interval).await;
        };
        // Also wake when the subscription comes up or goes down, to switch modes at once.
        let mut status = self.shared.status.subscribe();
        let subscribed = status.borrow_and_update().subscribed;
        let wait = if subscribed {
            self.cfg.poll_interval.max(SUBSCRIBED_POLL)
        } else {
            self.cfg.poll_interval
        };
        tokio::select! {
            changed = heads.changed() => {
                if changed.is_err() {
                    tokio::time::sleep(self.cfg.poll_interval).await;
                }
            }
            // (`wait_for` returns a lock guard, which must not be held by the task.)
            _ = async { status.wait_for(|s| s.subscribed != subscribed).await.is_ok() } => {}
            () = tokio::time::sleep(wait) => {}
        }
    }

    /// Verifies every block against headers from `trusted` before storing it.
    #[cfg(feature = "verify")]
    pub fn with_trusted(mut self, trusted: Arc<dyn Rpc>) -> Self {
        self.trusted = Some(trusted);
        self
    }

    pub async fn run(mut self) {
        const MIN_BACKOFF: Duration = Duration::from_millis(200);
        let mut backoff = MIN_BACKOFF;
        loop {
            let guard = Arc::clone(&self.shared.store.gate).read_owned().await;
            let result = match self.step().await {
                Ok(Step::IndexTail) => index_tail(Arc::clone(&self.shared), guard)
                    .await
                    .map(|()| Step::Advanced),
                result => {
                    drop(guard);
                    result
                }
            };
            match result {
                Ok(Step::Advanced | Step::IndexTail) => backoff = MIN_BACKOFF,
                Ok(Step::Idle) => {
                    backoff = MIN_BACKOFF;
                    self.idle().await;
                }
                Err(e) => {
                    warn!(error = %e, "sync step failed; will retry");
                    self.shared
                        .status
                        .send_modify(|s| s.last_error = Some(e.to_string()));
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
        }
    }

    async fn step(&mut self) -> Result<Step> {
        let store = &self.shared.store;
        let next = store.next_block()?;
        let (head, finalized) = tokio::join!(
            call(&*self.rpc, |r| r.block_number()),
            call(&*self.rpc, |r| r.header(BlockTag::Finalized)),
        );
        let head = head?;
        let finalized = match finalized {
            Ok(h) => h.map(|h| h.number),
            Err(e) if e.is_transient() => return Err(e.into()),
            Err(_) => None, // the node does not know the `finalized` tag
        };
        // Finality is not undone: a lower number comes from a node that lags behind.
        let finalized = match (finalized, self.view.finalized) {
            (Some(new), Some(known)) if known <= head => Some(new.max(known)),
            (new, _) => new,
        };
        let target = match self.cfg.finality {
            Finality::Latest => head,
            Finality::Confirmations(n) => head.saturating_sub(n),
            Finality::Finalized => finalized.ok_or_else(|| {
                Error::Config(
                    "the RPC does not report a finalized block; use Finality::Confirmations".into(),
                )
            })?,
        };
        // Never get ahead of the trusted source: its headers are needed to verify a block.
        let target = match &self.trusted {
            Some(t) => target.min(call(&**t, |r| r.block_number()).await?),
            None => target,
        };
        let view = ChainView { head, finalized };
        if view != self.view {
            store.set_chain_view(view)?;
            self.view = view;
        }
        let tail = store.tail()?;
        self.shared.status.send_modify(|s| {
            s.next_block = next;
            s.head = head;
            s.target = target;
            s.synced = next > target && tail.is_none();
            s.last_error = None;
        });

        let safe = match self.cfg.finality {
            Finality::Finalized => target,
            _ => target.saturating_sub(self.cfg.reorg_window),
        };
        // Ranges are for real distances only. On a fast network a few more blocks become safe
        // during every step: loading just those would keep the sync at `safe` forever.
        let by_range = next <= safe
            && (self.cfg.finality == Finality::Finalized
                || safe - next >= self.cfg.reorg_window.min(FOLLOW_BATCH));
        if let Some((_, long)) = tail
            && (long || !by_range)
        {
            return Ok(Step::IndexTail);
        }
        if next > target {
            // The chain may have become shorter after a reorg: make sure our tip still exists.
            if self.cfg.finality != Finality::Finalized && !self.tip_is_canonical(next).await? {
                self.handle_reorg().await?;
                return Ok(Step::Advanced);
            }
            // Nothing new on the chain: download history of newly added contracts meanwhile.
            return self.backfill_added(next).await;
        }

        if by_range {
            let to = safe.min(next.saturating_add(self.range - 1));
            // With more ranges to come, index the fields of all of them at once, afterwards.
            self.backfill(next, to, to < safe).await
        } else {
            self.follow(next, target).await
        }
    }

    async fn tip_is_canonical(&self, next: u64) -> Result<bool> {
        if next == 0 {
            return Ok(true);
        }
        let Some(prev) = self.shared.store.block(next - 1)? else {
            return Ok(true);
        };
        Ok(call(&*self.rpc, |r| r.header(BlockTag::Number(next - 1)))
            .await?
            .is_some_and(|h| h.hash == prev.hash()))
    }

    /// Range mode, far from the head: one `eth_getLogs` for many blocks.
    async fn backfill(&mut self, from: u64, to: u64, defer: bool) -> Result<Step> {
        if self.cfg.finality != Finality::Finalized && !self.tip_is_canonical(from).await? {
            self.handle_reorg().await?;
            return Ok(Step::Advanced);
        }
        let registry = Arc::clone(&self.shared.registry);
        let Some(logs) = self.range_logs(&registry, from, to).await? else {
            return Ok(Step::Advanced);
        };
        let header = call(&*self.rpc, |r| r.header(BlockTag::Number(to)))
            .await?
            .ok_or_else(|| Error::Inconsistent(format!("block {to} not found")))?;
        if header.number != to {
            return Err(Error::Inconsistent(format!(
                "asked for block {to}, got {}",
                header.number
            )));
        }
        if logs
            .iter()
            .any(|l| l.block_number == to && l.block_hash != header.hash)
        {
            return Err(Error::Inconsistent(format!(
                "block {to} changed during the request"
            )));
        }
        let logs = self.clean(&registry, logs, from, to)?;
        let mut headers = missing_times(&self.shared, &self.rpc, &logs, &[header]).await?;
        headers.push(header);
        self.verify(&registry, from, to, &logs, &headers).await?;
        let n = logs.len();
        let events = self.shared.store.apply(
            &self.shared.registry,
            &self.shared.aggs,
            &logs,
            &headers,
            to + 1,
            self.view,
            defer,
        )?;
        if to - from + 1 >= self.range {
            self.grow_range();
        }
        info!(from, to, logs = n, "backfilled");
        let indexed = self.shared.store.tail()?.is_none();
        self.emit(events, to + 1, indexed);
        Ok(Step::Advanced)
    }

    /// `eth_getLogs` over `from..=to` for `reg`'s watches. `None`: the provider rejected the
    /// range as too large and it was shrunk; try again.
    async fn range_logs(
        &mut self,
        reg: &Registry,
        from: u64,
        to: u64,
    ) -> Result<Option<Vec<RawLog>>> {
        let filter = filter_for(reg, BlockSelector::Range { from, to });
        match call(&*self.rpc, |r| r.logs(&filter)).await {
            Ok(logs) => Ok(Some(logs)),
            Err(RpcError::TooManyResults(msg)) => {
                if from == to {
                    return Err(Error::Rpc(RpcError::TooManyResults(format!(
                        "block {from} alone exceeds the provider limit: {msg}"
                    ))));
                }
                let tried = to - from + 1;
                self.ceiling = Some(self.ceiling.map_or(tried, |c| c.min(tried)));
                self.successes_at_ceiling = 0;
                self.range = (to - from).div_ceil(2).max(1);
                debug!(
                    range = self.range,
                    "provider limit hit, shrinking block range"
                );
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// One range of history for the first back-fill job, if there is one. Blocks near the
    /// head may still be reorganised, so before writing it checks that the stored tip is
    /// still canonical: then so are all blocks below it. A rollback shortens the job.
    async fn backfill_added(&mut self, main_next: u64) -> Result<Step> {
        let jobs = self.shared.store.backfill_jobs()?;
        let Some(job) = jobs.into_iter().next() else {
            self.shared
                .status
                .send_if_modified(|s| std::mem::replace(&mut s.backfilling, false));
            return Ok(Step::Idle);
        };
        self.shared
            .status
            .send_if_modified(|s| !std::mem::replace(&mut s.backfilling, true));
        let end = job.end.min(main_next);
        if job.next >= end {
            return Err(Error::Inconsistent(
                "back-fill job beyond the cursor".into(),
            ));
        }
        let (from, to) = (
            job.next,
            (end - 1).min(job.next.saturating_add(self.range - 1)),
        );
        let reg = Arc::new(Registry::new(&job.watches)?);
        let Some(logs) = self.range_logs(&reg, from, to).await? else {
            return Ok(Step::Advanced);
        };
        let logs = self.clean(&reg, logs, from, to)?;
        let headers = missing_times(&self.shared, &self.rpc, &logs, &[]).await?;
        self.verify(&reg, from, to, &logs, &headers).await?;
        if self.cfg.finality != Finality::Finalized && !self.tip_is_canonical(main_next).await? {
            self.handle_reorg().await?;
            return Ok(Step::Advanced);
        }
        let n = logs.len();
        let events = self.shared.store.apply_backfill(
            &reg,
            &self.shared.aggs,
            &job,
            &logs,
            &headers,
            to + 1,
            self.view,
        )?;
        if to - from + 1 >= self.range {
            self.grow_range();
        }
        info!(
            from,
            to,
            end = job.end,
            logs = n,
            "back-filled added contracts"
        );
        if to + 1 >= job.end && self.shared.store.backfill_jobs()?.is_empty() {
            self.shared.status.send_modify(|s| s.backfilling = false);
        }
        for ev in events {
            let _ = self.shared.notify.send(Notification::New(ev));
        }
        Ok(Step::Advanced)
    }

    /// Grows the range by ~25%, but not into a size the provider already rejected. After 100
    /// successes just below the ceiling it is forgotten, in case the limit was response-size
    /// based and the data got sparser.
    fn grow_range(&mut self) {
        let mut next = (self.range + self.range / 4 + 1).min(self.cfg.max_range);
        if let Some(c) = self.ceiling
            && next >= c
        {
            next = c.saturating_sub(1).max(1);
            self.successes_at_ceiling += 1;
            if self.successes_at_ceiling >= 100 {
                self.ceiling = None;
                self.successes_at_ceiling = 0;
            }
        }
        self.range = next;
    }

    /// Head mode: every block separately, checking `parent_hash` against the stored chain.
    /// Blocks up to `target` are requested several at a time, their logs with one request where
    /// possible: one after another would not keep up with networks that make several blocks a
    /// second.
    async fn follow(&mut self, next: u64, target: u64) -> Result<Step> {
        let numbers: Vec<u64> = (next..=target.min(next + FOLLOW_BATCH - 1)).collect();
        let fetched = parallel(numbers, &self.rpc, |rpc, n| async move {
            Ok(call(&*rpc, |r| r.header(BlockTag::Number(n))).await?)
        })
        .await?;
        let mut headers: Vec<BlockHeader> = Vec::with_capacity(fetched.len());
        for (n, header) in (next..).zip(fetched) {
            let Some(header) = header else {
                break; // the node answering does not have it yet
            };
            if header.number != n {
                return Err(Error::Inconsistent(format!(
                    "asked for block {n}, got {}",
                    header.number
                )));
            }
            if let Some(prev) = headers.last()
                && prev.hash != header.parent_hash
            {
                break; // reorganised in between: the next step sees it against the stored tip
            }
            headers.push(header);
        }
        let Some(first) = headers.first() else {
            return Ok(Step::Idle);
        };
        if next > 0
            && let Some(prev) = self.shared.store.block(next - 1)?
            && prev.hash() != first.parent_hash
        {
            self.handle_reorg().await?;
            return Ok(Step::Advanced);
        }

        let registry = Arc::clone(&self.shared.registry);
        let by_number = self.hash_refusals >= HASH_REFUSALS;
        let head = self.view.head;
        let at_once = logs_at_once(&*self.rpc, &registry, &headers).await?;
        let blocks = headers.iter().copied().zip(at_once).collect();
        let fetched = parallel(blocks, &self.rpc, |rpc, (header, known)| {
            let registry = Arc::clone(&registry);
            async move {
                match known {
                    Some(logs) => Ok(BlockLogs::AtOnce(logs)),
                    None => block_logs(&*rpc, &registry, &header, head, by_number).await,
                }
            }
        })
        .await?;
        let mut logs = Vec::new();
        let mut complete = 0;
        for (header, got) in headers.iter().zip(fetched) {
            let block = match got {
                BlockLogs::AtOnce(l) => l,
                BlockLogs::ByHash(l) => {
                    self.hash_refusals = 0;
                    l
                }
                BlockLogs::ByNumber(l) => {
                    if !by_number {
                        self.hash_refusals += 1;
                        if self.hash_refusals == HASH_REFUSALS {
                            warn!("the RPC refuses `eth_getLogs` by block hash; asking by number");
                        }
                    }
                    l
                }
                BlockLogs::NotReady => break,
            };
            logs.extend(self.clean(&registry, block, header.number, header.number)?);
            complete += 1;
        }
        headers.truncate(complete);
        let Some(to) = headers.last().map(|h| h.number) else {
            return Ok(Step::Idle);
        };
        self.verify(&registry, next, to, &logs, &headers).await?;
        let events = self.shared.store.apply(
            &self.shared.registry,
            &self.shared.aggs,
            &logs,
            &headers,
            to + 1,
            self.view,
            false,
        )?;
        debug!(from = next, to, logs = events.len(), "followed");
        self.emit(events, to + 1, true);
        Ok(Step::Advanced)
    }

    /// Checks the cleaned logs of `from..=to` against trusted headers (no-op without a trusted
    /// source). `headers`, the RPC's headers the batch is stored with, must match too.
    async fn verify(
        &self,
        reg: &Arc<Registry>,
        from: u64,
        to: u64,
        logs: &[RawLog],
        headers: &[BlockHeader],
    ) -> Result<()> {
        let Some(trusted) = &self.trusted else {
            return Ok(());
        };
        #[cfg(feature = "verify")]
        {
            // Blocks in flight. A sliding window: a slow block does not hold up the others.
            // How many requests actually go out at once is up to the clients (`HttpRpc`
            // adapts to the provider's rate limit).
            const PARALLEL: usize = 32;
            let mut set = tokio::task::JoinSet::new();
            let mut blocks = from..=to;
            loop {
                while set.len() < PARALLEL
                    && let Some(b) = blocks.next()
                {
                    let lo = logs.partition_point(|l| l.block_number < b);
                    let hi = logs.partition_point(|l| l.block_number <= b);
                    let block_logs = logs[lo..hi].to_vec();
                    let (trusted, rpc, reg) =
                        (Arc::clone(trusted), Arc::clone(&self.rpc), Arc::clone(reg));
                    set.spawn(
                        async move { verify_block(b, &block_logs, &*trusted, &*rpc, &reg).await },
                    );
                }
                let Some(r) = set.join_next().await else {
                    break;
                };
                let th = r.map_err(|e| Error::Inconsistent(format!("verify task: {e}")))??;
                if let Some(h) = headers
                    .iter()
                    .find(|h| h.number == th.number && h.hash != th.hash)
                {
                    return Err(Error::Verification {
                        block: th.number,
                        reason: format!(
                            "the RPC's block hash {} differs from the trusted {}",
                            h.hash, th.hash
                        ),
                    });
                }
                // The time is not in the hash the RPC claims, and aggregates may rely on it.
                let lo = logs.partition_point(|l| l.block_number < th.number);
                let hi = logs.partition_point(|l| l.block_number <= th.number);
                let times = logs[lo..hi].iter().filter_map(RawLog::time);
                let of_header = headers.iter().filter(|h| h.number == th.number);
                if let Some(t) = times
                    .chain(of_header.map(|h| h.timestamp))
                    .find(|t| *t != th.timestamp)
                {
                    return Err(Error::Verification {
                        block: th.number,
                        reason: format!(
                            "the RPC's block time {t} differs from the trusted {}",
                            th.timestamp
                        ),
                    });
                }
            }
            debug!(from, to, "verified");
            Ok(())
        }
        #[cfg(not(feature = "verify"))]
        {
            let _ = (trusted, reg, from, to, logs, headers);
            Ok(())
        }
    }

    /// Drops logs that are outside the range or not watched; sorts and dedups by key.
    fn clean(
        &self,
        reg: &Registry,
        mut logs: Vec<RawLog>,
        from: u64,
        to: u64,
    ) -> Result<Vec<RawLog>> {
        if logs.iter().any(|l| l.removed) {
            return Err(Error::Inconsistent(
                "provider returned removed logs (reorg in progress)".into(),
            ));
        }
        if let Some(l) = logs
            .iter()
            .find(|l| l.block_number < from || l.block_number > to)
        {
            return Err(Error::Inconsistent(format!(
                "log from block {} outside requested range {from}..={to}",
                l.block_number
            )));
        }
        logs.retain(|l| reg.accepts(l));
        logs.sort_by_key(|l| (l.block_number, l.log_index));
        logs.dedup_by_key(|l| (l.block_number, l.log_index));
        Ok(logs)
    }

    fn emit(&self, events: Vec<crate::types::Event>, next: u64, indexed: bool) {
        self.shared.status.send_modify(|s| {
            s.next_block = next;
            s.synced = next > s.target && indexed;
        });
        for ev in events {
            let _ = self.shared.notify.send(Notification::New(ev));
        }
    }

    /// Walks back over stored blocks to the newest one still on the canonical chain,
    /// deletes everything above it in one transaction and notifies subscribers.
    async fn handle_reorg(&mut self) -> Result<()> {
        let store = &self.shared.store;
        let next = store.next_block()?;
        let stored = store.blocks_desc(next)?;
        let mut ancestor = None;
        for (num, rec) in &stored {
            let canonical = call(&*self.rpc, |r| r.header(BlockTag::Number(*num))).await?;
            if canonical
                .as_ref()
                .is_some_and(|h: &BlockHeader| h.hash == rec.hash())
            {
                ancestor = Some(*num);
                break;
            }
        }
        let new_next = match ancestor {
            Some(a) => a + 1,
            None => {
                let (start, pruned_to) = store.start_and_pruned()?;
                if pruned_to <= start {
                    start // every block since the start is known: the whole history was replaced
                } else {
                    return Err(Error::DeepReorg(
                        stored.last().map(|s| s.0).unwrap_or(start),
                    ));
                }
            }
        };
        let removed = store.rollback(
            &self.shared.registry,
            &self.shared.aggs,
            new_next,
            self.view,
        )?;
        warn!(
            rolled_back_to = new_next,
            from = next,
            removed = removed.len(),
            "chain reorganisation"
        );
        self.shared.status.send_modify(|s| {
            s.next_block = new_next;
            s.synced = false;
        });
        for ev in removed.into_iter().rev() {
            let _ = self.shared.notify.send(Notification::Reverted(ev));
        }
        Ok(())
    }
}

/// Runs [`crate::store::Store::index_tail`] off the async runtime. `gate`, held until the
/// file is let go of, keeps compaction away and makes `shutdown` wait.
async fn index_tail(
    shared: Arc<Shared>,
    gate: tokio::sync::OwnedRwLockReadGuard<()>,
) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let started = std::time::Instant::now();
        info!("indexing the fields of the events loaded so far");
        let result = shared.store.index_tail(&shared.registry);
        drop(shared);
        drop(gate);
        if result.is_ok() {
            info!(took = ?started.elapsed(), "indexed");
        }
        result
    })
    .await
    .map_err(|e| Error::Storage(format!("indexing task failed: {e}")))?
}

fn filter_for(reg: &Registry, blocks: BlockSelector) -> LogFilter {
    LogFilter {
        addresses: reg.addresses().to_vec(),
        topic0: reg.selectors().to_vec(),
        blocks,
    }
}

/// Blocks requested at once near the head.
const FOLLOW_BATCH: u64 = 16;

/// After this many refusals in a row, logs are no longer asked for by block hash.
const HASH_REFUSALS: u32 = 3;

/// Logs of one block near the head.
enum BlockLogs {
    /// Found by [`logs_at_once`].
    AtOnce(Vec<RawLog>),
    ByHash(Vec<RawLog>),
    /// The node refused to look them up by hash.
    ByNumber(Vec<RawLog>),
    /// The node may not have processed the block yet.
    NotReady,
}

/// The logs of consecutive blocks near the head, asked for with one request by number. `None`
/// for a block the answer does not settle: it is to be asked for by itself.
///
/// A node that lags behind, as one of several behind the same URL may, leaves out the logs of
/// the latest blocks without a word. But one that returns logs of a block, by its hash, has
/// that block and those before it. So blocks without logs are believed up to the last one with
/// logs, and beyond it only once they are old enough for every node to have them.
async fn logs_at_once(
    rpc: &dyn Rpc,
    reg: &Registry,
    headers: &[BlockHeader],
) -> Result<Vec<Option<Vec<RawLog>>>> {
    let unsettled = || vec![None; headers.len()];
    let (Some(first), Some(last)) = (headers.first(), headers.last()) else {
        return Ok(unsettled());
    };
    if headers.len() == 1 {
        return Ok(unsettled());
    }
    let (from, to) = (first.number, last.number);
    let filter = filter_for(reg, BlockSelector::Range { from, to });
    let logs = match call(rpc, |r| r.logs(&filter)).await {
        Ok(logs) => logs,
        // Too many logs, or blocks this node does not have yet.
        Err(RpcError::TooManyResults(_) | RpcError::Server { .. }) => return Ok(unsettled()),
        Err(e) => return Err(e.into()),
    };
    let mut blocks: Vec<Vec<RawLog>> = vec![Vec::new(); headers.len()];
    for log in logs {
        let i = log.block_number.checked_sub(from);
        let i = i.and_then(|i| usize::try_from(i).ok());
        match i.and_then(|i| Some((headers.get(i)?, blocks.get_mut(i)?))) {
            Some((h, block)) if h.hash == log.block_hash && !log.removed => block.push(log),
            // The node is on another fork.
            _ => return Ok(unsettled()),
        }
    }
    let known = blocks.iter().rposition(|b| !b.is_empty());
    let now = unix_now();
    let settled = |i: usize, h: &BlockHeader| {
        known.is_some_and(|k| i <= k) || now.saturating_sub(h.timestamp) >= SETTLED_SECS
    };
    let blocks = headers.iter().zip(blocks).enumerate();
    Ok(blocks
        .map(|(i, (h, logs))| settled(i, h).then_some(logs))
        .collect())
}

/// Age at which every node is taken to have a block.
const SETTLED_SECS: u64 = 15;

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(u64::MAX, |d| d.as_secs())
}

/// Fetches the logs of the block `header`: by its hash, which rules out another block's logs,
/// or by its number from nodes that refuse that (some public ones do), or if `by_number`.
async fn block_logs(
    rpc: &dyn Rpc,
    reg: &Registry,
    header: &BlockHeader,
    head: u64,
    by_number: bool,
) -> Result<BlockLogs> {
    let n = header.number;
    let same_block = |logs: Vec<RawLog>| {
        if logs.iter().any(|l| l.block_hash != header.hash) {
            return Err(Error::Inconsistent(format!(
                "logs of another block returned for block {n}"
            )));
        }
        Ok(logs)
    };
    if !by_number {
        let filter = filter_for(reg, BlockSelector::Hash(header.hash));
        match call(rpc, |r| r.logs(&filter)).await {
            Ok(logs) => return Ok(BlockLogs::ByHash(same_block(logs)?)),
            // The block is gone or not there yet: its number would not tell.
            Err(RpcError::Server { message, .. }) if !is_unknown_block(&message) => {
                debug!(block = n, error = %message, "logs by block hash refused");
            }
            Err(e) => return Err(e.into()),
        }
    }
    // Asked by number, a node that lags behind answers "no logs" or complains about the range.
    // Once the block is not brand new, believe it.
    const SETTLED_BLOCKS: u64 = 16;
    let brand_new = unix_now().saturating_sub(header.timestamp) < SETTLED_SECS
        && head.saturating_sub(n) < SETTLED_BLOCKS;
    let filter = filter_for(reg, BlockSelector::Range { from: n, to: n });
    let logs = match call(rpc, |r| r.logs(&filter)).await {
        Ok(logs) => same_block(logs)?,
        Err(RpcError::TooManyResults(_) | RpcError::Server { .. }) if brand_new => {
            return Ok(BlockLogs::NotReady);
        }
        Err(e) => return Err(e.into()),
    };
    if brand_new && logs.is_empty() && may_contain_watched(header, reg) {
        return Ok(BlockLogs::NotReady);
    }
    Ok(BlockLogs::ByNumber(logs))
}

fn is_unknown_block(message: &str) -> bool {
    let m = message.to_lowercase();
    m.contains("unknown block") || m.contains("not found") || m.contains("unknown header")
}

/// `false` only if the header's bloom proves the block has no log of a watched pair.
fn may_contain_watched(header: &BlockHeader, reg: &Registry) -> bool {
    let bloom = &header.logs_bloom;
    reg.pairs().any(|(address, selector)| {
        bloom.contains_input(BloomInput::Raw(address.as_slice()))
            && bloom.contains_input(BloomInput::Raw(selector.as_slice()))
    })
}

/// Headers of the blocks of `logs` whose time neither the logs nor `known` tell, if an
/// aggregate needs it.
async fn missing_times(
    shared: &Shared,
    rpc: &Arc<dyn Rpc>,
    logs: &[RawLog],
    known: &[BlockHeader],
) -> Result<Vec<BlockHeader>> {
    if !shared.aggs.timed() {
        return Ok(Vec::new());
    }
    let mut blocks: Vec<(u64, B256)> = logs
        .iter()
        .filter(|l| l.time().is_none() && known.iter().all(|h| h.number != l.block_number))
        .map(|l| (l.block_number, l.block_hash))
        .collect();
    blocks.dedup();
    let headers = headers_of(rpc, blocks.iter().map(|b| b.0)).await?;
    for ((n, hash), h) in blocks.iter().zip(&headers) {
        if h.hash != *hash {
            return Err(Error::Inconsistent(format!(
                "block {n} changed during the request"
            )));
        }
    }
    Ok(headers)
}

/// The headers of `blocks`, in order.
async fn headers_of(
    rpc: &Arc<dyn Rpc>,
    blocks: impl Iterator<Item = u64>,
) -> Result<Vec<BlockHeader>> {
    const PARALLEL: usize = 32;
    let blocks: Vec<u64> = blocks.collect();
    let mut out = Vec::with_capacity(blocks.len());
    for chunk in blocks.chunks(PARALLEL) {
        let headers = parallel(chunk.to_vec(), rpc, |rpc, n| async move {
            call(&*rpc, |r| r.header(BlockTag::Number(n)))
                .await?
                .filter(|h| h.number == n)
                .ok_or_else(|| Error::Inconsistent(format!("block {n} not found")))
        });
        out.extend(headers.await?);
    }
    Ok(out)
}

/// Adds the block times that events of an existing file lack, before an aggregate with
/// periods is computed from them. Keeps what it has done if it is interrupted.
pub(crate) async fn fill_times(
    store: crate::store::Store,
    rpc: &Arc<dyn Rpc>,
) -> Result<crate::store::Store> {
    const CHUNK: usize = 1024;
    let store = Arc::new(store);
    let mut from = Some(0);
    let mut filled = 0;
    while let Some(start) = from {
        let s = Arc::clone(&store);
        let (blocks, more) = blocking(move || s.blocks_without_time(start, CHUNK)).await?;
        from = more;
        if blocks.is_empty() {
            break;
        }
        // A block that was reorganised since gets the time of its replacement. Its events are
        // rolled back, with the same time, as soon as the sync starts.
        let headers = headers_of(rpc, blocks.into_iter()).await?;
        let times: Vec<(u64, u64)> = headers.iter().map(|h| (h.number, h.timestamp)).collect();
        filled += times.len();
        let s = Arc::clone(&store);
        blocking(move || s.put_times(&times)).await?;
        info!(blocks = filled, "added missing block times");
    }
    Arc::into_inner(store).ok_or_else(|| Error::Storage("the file is still in use".into()))
}

/// Runs `f` for all `items` at once; results are in the order of `items`.
async fn parallel<I, T, F, Fut>(items: Vec<I>, rpc: &Arc<dyn Rpc>, f: F) -> Result<Vec<T>>
where
    T: Send + 'static,
    F: Fn(Arc<dyn Rpc>, I) -> Fut,
    Fut: Future<Output = Result<T>> + Send + 'static,
{
    let mut set = tokio::task::JoinSet::new();
    for (i, item) in items.into_iter().enumerate() {
        let task = f(Arc::clone(rpc), item);
        set.spawn(async move { (i, task.await) });
    }
    let mut out = Vec::with_capacity(set.len());
    while let Some(r) = set.join_next().await {
        let (i, r) = r.map_err(|e| Error::Inconsistent(format!("request task: {e}")))?;
        out.push((i, r?));
    }
    out.sort_by_key(|(i, _)| *i);
    Ok(out.into_iter().map(|(_, t)| t).collect())
}

/// Calls the RPC, retrying transient failures (network errors, rate limits) with
/// exponential backoff, so that one flaky call does not restart a whole sync step.
async fn call<'a, T>(
    rpc: &'a dyn Rpc,
    f: impl Fn(&'a dyn Rpc) -> BoxFuture<'a, std::result::Result<T, RpcError>>,
) -> std::result::Result<T, RpcError> {
    let mut delay = Duration::from_millis(50);
    let mut attempt = 1;
    loop {
        match f(rpc).await {
            Err(e) if e.is_transient() && attempt < 10 => {
                debug!(error = %e, attempt, "transient RPC error, retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(5));
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// Verifies one block; returns its trusted header.
#[cfg(feature = "verify")]
async fn verify_block(
    b: u64,
    logs: &[RawLog],
    trusted: &dyn Rpc,
    rpc: &dyn Rpc,
    reg: &Registry,
) -> Result<BlockHeader> {
    let fail = |reason: String| Error::Verification { block: b, reason };
    let th = call(trusted, |r| r.header(BlockTag::Number(b)))
        .await?
        .ok_or_else(|| Error::Inconsistent(format!("the trusted source has no block {b} yet")))?;
    if th.number != b {
        return Err(Error::Inconsistent(format!(
            "trusted source returned block {} for {b}",
            th.number
        )));
    }
    if let Some(l) = logs.iter().find(|l| l.block_hash != th.hash) {
        return Err(fail(format!(
            "log {} has block hash {}, the trusted header {}",
            l.log_index, l.block_hash, th.hash
        )));
    }
    if logs.is_empty() && !may_contain_watched(&th, reg) {
        return Ok(th); // the bloom proves there is nothing to miss
    }
    let receipts = call(rpc, |r| r.receipts(th.hash))
        .await?
        .ok_or_else(|| Error::Inconsistent(format!("the RPC has no receipts for block {b}")))?;
    crate::verify::check_block(&th, &receipts, logs, reg).map_err(fail)?;
    Ok(th)
}
