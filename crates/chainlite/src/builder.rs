//! The [`ChainLite`] handle, its [`Builder`] and [`Subscription`]s.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy_primitives::{Address, B256, I256};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::abi::{EventSpec, Registry, WatchSpec};
use crate::aggregate::{AggSet, Aggregate, AggregateQuery};
use crate::error::{Error, Result, RpcError};
use crate::query::{Query, TypedQuery};
use crate::rpc::{BlockTag, HttpRpc, Rpc};
use crate::store::{
    BackfillJob, CompactMode, CompactReport, DEFAULT_CACHE_SIZE, Meta, Stats, Store,
};
use crate::sync::{SyncConfig, Syncer};
use crate::types::{Finality, Notification, SyncStatus, Typed, TypedEvent};

/// State shared by the handle, the queries and the background synchroniser.
pub(crate) struct Shared {
    pub store: Store,
    pub registry: Arc<Registry>,
    pub aggs: Arc<AggSet>,
    pub notify: broadcast::Sender<Notification>,
    pub status: watch::Sender<SyncStatus>,
    pub chain_id: u64,
}

/// An open ChainLite database, possibly with a background synchroniser attached.
///
/// Cheap to clone. The synchroniser stops when the last clone is dropped or when
/// [`shutdown`](Self::shutdown) is called.
#[derive(Clone)]
pub struct ChainLite {
    inner: Arc<Inner>,
}

struct Inner {
    shared: Arc<Shared>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().ok().and_then(Option::take) {
            task.abort();
            self.shared.store.stop.store(true, Ordering::Relaxed);
        }
    }
}

impl std::fmt::Debug for ChainLite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChainLite")
            .field("chain_id", &self.inner.shared.chain_id)
            .finish_non_exhaustive()
    }
}

impl ChainLite {
    /// Starts configuring a database stored in the file at `path` (created if missing).
    ///
    /// ```no_run
    /// # async fn run() -> chainlite::Result<()> {
    /// use chainlite::{ChainLite, address};
    /// let db = ChainLite::open("usdc.db")
    ///     .rpc("https://eth.example-rpc.com")
    ///     .watch(address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
    ///            ["event Transfer(address indexed from, address indexed to, uint256 value)"])
    ///     .from_block(21_000_000)
    ///     .start()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn open(path: impl AsRef<Path>) -> Builder {
        Builder::new(path.as_ref().to_path_buf())
    }

    /// Shrinks a database file in place, returning space freed by pruning, reorgs and page
    /// splits to the file system.
    ///
    /// The file must not be open: stop the sync ([`shutdown`](Self::shutdown) and drop every
    /// handle) first, otherwise this returns [`Error::InUse`]. Blocking — call it from
    /// `tokio::task::spawn_blocking` inside an async runtime. Takes seconds per hundred MB.
    ///
    /// ```no_run
    /// # fn main() -> chainlite::Result<()> {
    /// use chainlite::{ChainLite, CompactMode};
    /// let r = ChainLite::compact("usdc.db", CompactMode::Full)?;
    /// println!("{} -> {} bytes", r.bytes_before, r.bytes_after);
    /// # Ok(()) }
    /// ```
    pub fn compact(path: impl AsRef<Path>, mode: CompactMode) -> Result<CompactReport> {
        Store::compact(path.as_ref(), mode)
    }

    /// Opens an existing database for queries only, without any network access.
    /// Useful for analytics scripts and for test fixtures checked into a repository.
    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        // Opening would create it.
        if !path.exists() {
            return Err(Error::Config(format!("no such file: {}", path.display())));
        }
        let store = Store::open(path, DEFAULT_CACHE_SIZE)?;
        let meta = store.meta()?.ok_or_else(|| {
            Error::Config("the file is not an initialised ChainLite database".into())
        })?;
        let registry = Registry::new(&meta.watches)?;
        let stored = store.aggregates()?;
        let aggs = AggSet::resolve(stored.clone(), &registry)
            .unwrap_or_else(|_| AggSet::unresolved(stored));
        let (notify, _) = broadcast::channel(16);
        let (status, _) = watch::channel(SyncStatus {
            next_block: meta.next_block,
            ..Default::default()
        });
        let shared = Arc::new(Shared {
            store,
            registry: Arc::new(registry),
            aggs: Arc::new(aggs),
            notify,
            status,
            chain_id: meta.chain_id,
        });
        Ok(Self {
            inner: Arc::new(Inner {
                shared,
                task: Mutex::new(None),
            }),
        })
    }

    pub(crate) fn shared(&self) -> &Shared {
        &self.inner.shared
    }

    /// Queries stored events with the given name, e.g. `"Transfer"`.
    pub fn events(&self, name: &str) -> Query<'_> {
        Query::new(self.shared(), Some(name.to_string()))
    }

    /// Reads the rows of an aggregate registered with [`Builder::aggregate`].
    ///
    /// ```no_run
    /// # fn run(db: chainlite::ChainLite) -> chainlite::Result<()> {
    /// use chainlite::address;
    /// let usdc = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
    /// for row in db.aggregate("balances").contract(usdc).top(10)? {
    ///     println!("{} {}", row.key_address(), row.sum);
    /// }
    /// # Ok(()) }
    /// ```
    pub fn aggregate(&self, name: &str) -> AggregateQuery<'_> {
        AggregateQuery::new(self.shared(), name)
    }

    /// The balance of `holder` in `token` at the end of block `block`, from
    /// [`Aggregate::balances`]: the current balance minus the transfers stored above that
    /// block. See [`AggregateQuery::get_at`].
    pub fn balance_at(&self, token: Address, holder: Address, block: u64) -> Result<I256> {
        Ok(self
            .aggregate("balances")
            .contract(token)
            .get_at(holder, block)?
            .map_or(I256::ZERO, |r| r.sum))
    }

    /// The aggregates this database keeps.
    pub fn aggregates(&self) -> Vec<Aggregate> {
        self.shared().aggs.defs.clone()
    }

    /// The balance of `holder` in `token` from [`Aggregate::balances`] (zero if the holder
    /// never appeared). Negative only when the file starts after the token's deployment.
    pub fn balance(&self, token: Address, holder: Address) -> Result<I256> {
        Ok(self
            .aggregate("balances")
            .contract(token)
            .get(holder)?
            .map_or(I256::ZERO, |r| r.sum))
    }

    /// Queries all stored events, whatever their name.
    pub fn all_events(&self) -> Query<'_> {
        Query::new(self.shared(), None)
    }

    /// Queries stored events of the [`sol!`](crate::sol)-declared type `E`; results are
    /// [`Typed<E>`](Typed), whose fields read directly (`t.value`). Fails with
    /// [`Error::UnknownEvent`] if `E` is not watched, and with [`Error::Config`] if the file
    /// watches it with other `indexed` parameters.
    pub fn events_of<E: TypedEvent>(&self) -> TypedQuery<'_, E> {
        TypedQuery::new(self.shared())
    }

    /// Receives events named `name` as they are written, and their reverts on reorgs.
    pub fn subscribe(&self, name: &str) -> Subscription {
        Subscription {
            rx: self.shared().notify.subscribe(),
            name: Some(name.to_string()),
            selector: None,
        }
    }

    /// Receives every new or reverted event.
    pub fn subscribe_all(&self) -> Subscription {
        Subscription {
            rx: self.shared().notify.subscribe(),
            name: None,
            selector: None,
        }
    }

    /// Receives events of the [`sol!`](crate::sol)-declared type `E` as they are written, and
    /// their reverts on reorgs.
    pub fn subscribe_to<E: TypedEvent>(&self) -> TypedSubscription<E> {
        TypedSubscription {
            inner: Subscription {
                rx: self.shared().notify.subscribe(),
                name: None,
                selector: Some(E::SIGNATURE_HASH),
            },
            _event: std::marker::PhantomData,
        }
    }

    /// Current synchronisation progress.
    pub fn status(&self) -> SyncStatus {
        self.shared().status.borrow().clone()
    }

    /// Chain id of the indexed network.
    pub fn chain_id(&self) -> u64 {
        self.shared().chain_id
    }

    /// The watched contracts, each with the declarations of its events.
    pub fn watched(&self) -> Vec<(Address, Vec<String>)> {
        let mut out: Vec<(Address, Vec<String>)> = Vec::new();
        for ((address, _), event) in self.shared().registry.pair_specs() {
            let event = format!("event {event}");
            match out.last_mut() {
                Some((a, events)) if *a == address => events.push(event),
                _ => out.push((address, vec![event])),
            }
        }
        out
    }

    /// Number of events and cursor positions.
    pub fn stats(&self) -> Result<Stats> {
        self.shared().store.stats()
    }

    fn is_running(&self) -> bool {
        self.inner
            .task
            .lock()
            .map(|t| t.as_ref().is_some_and(|t| !t.is_finished()))
            .unwrap_or(false)
    }

    /// Waits until every block up to and including `block` is in the database.
    pub async fn wait_for_block(&self, block: u64) -> Result<SyncStatus> {
        self.wait_until(|s| s.next_block > block).await
    }

    /// Waits until the history of contracts added to this file has been downloaded
    /// (see [`Builder::watch_from`]). Returns at once if there is none.
    pub async fn wait_backfilled(&self) -> Result<SyncStatus> {
        if self.shared().store.backfill_jobs()?.is_empty() {
            return Ok(self.status());
        }
        self.wait_until(|s| !s.backfilling).await
    }

    /// Waits until the database has caught up with the chain (per the finality setting).
    pub async fn wait_synced(&self) -> Result<SyncStatus> {
        self.wait_until(|s| s.synced).await
    }

    async fn wait_until(&self, f: impl Fn(&SyncStatus) -> bool) -> Result<SyncStatus> {
        let mut rx = self.shared().status.subscribe();
        if f(&rx.borrow()) {
            return Ok(rx.borrow().clone());
        }
        if !self.is_running() {
            return Err(Error::Stopped);
        }
        let s = rx.wait_for(|s| f(s)).await.map_err(|_| Error::Stopped)?;
        Ok(s.clone())
    }

    /// Stops the synchroniser and waits for it to finish. The file is closed once every
    /// clone of this handle is dropped.
    pub async fn shutdown(self) {
        let task = self.inner.task.lock().ok().and_then(|mut t| t.take());
        if let Some(task) = task {
            task.abort();
            self.inner.shared.store.stop.store(true, Ordering::Relaxed);
            let _ = task.await;
        }
        // Compaction or indexing on a blocking thread is not aborted with the task: wait for it.
        drop(self.inner.shared.store.gate.write().await);
    }

    /// Compacts the database file now, while it stays open and the sync keeps its place.
    ///
    /// Waits for the current sync step to finish, then holds the sync, and any query or
    /// compaction started meanwhile, until compaction is done (about a second per 100 MB with
    /// [`CompactMode::Full`]). Nothing is restarted: the sync continues from where it was.
    /// For periodic compaction use [`Builder::compact_every`].
    pub async fn compact_now(&self, mode: CompactMode) -> Result<CompactReport> {
        compact_online(Arc::clone(&self.inner.shared), mode).await
    }
}

/// Runs file work that may take long without holding up the async runtime.
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Storage(format!("opening the file failed: {e}")))?
}

async fn compact_online(shared: Arc<Shared>, mode: CompactMode) -> Result<CompactReport> {
    let gate = Arc::clone(&shared.store.gate).write_owned().await;
    tokio::task::spawn_blocking(move || {
        let report = shared.store.compact_open(mode);
        // Drop our handle to the database before opening the gate: `shutdown` waits on the
        // gate and promises the file is closed once it returns.
        drop(shared);
        drop(gate);
        report
    })
    .await
    .map_err(|e| Error::Storage(format!("compaction task failed: {e}")))?
}

async fn compact_periodically(shared: Arc<Shared>, every: Duration, mode: CompactMode) {
    loop {
        tokio::time::sleep(every).await;
        match compact_online(Arc::clone(&shared), mode).await {
            Ok(r) => info!(
                before = r.bytes_before,
                after = r.bytes_after,
                "compacted the database file"
            ),
            Err(e) => warn!(error = %e, "background compaction failed; will retry"),
        }
    }
}

/// Configures and starts a [`ChainLite`] database. Created by [`ChainLite::open`].
#[must_use = "call .start().await to open the database"]
pub struct Builder {
    path: PathBuf,
    urls: Vec<String>,
    client: Option<Arc<dyn Rpc>>,
    watches: Vec<WatchSpec>,
    from_block: Option<u64>,
    from_time: Option<u64>,
    finality: Finality,
    poll_interval: Duration,
    initial_range: u64,
    max_range: u64,
    reorg_window: u64,
    compact_every: Option<(Duration, CompactMode)>,
    watch_from: HashMap<Address, u64>,
    drop_unwatched: bool,
    resume: bool,
    cache_size: usize,
    aggregates: Vec<Aggregate>,
    #[cfg(feature = "verify")]
    trusted: Option<Trusted>,
    #[cfg(feature = "ws")]
    ws_urls: Vec<String>,
}

#[cfg(feature = "verify")]
enum Trusted {
    Urls(Vec<String>),
    Client(Arc<dyn Rpc>),
}

impl std::fmt::Debug for Builder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Builder")
            .field("path", &self.path)
            .field("rpc_urls", &self.urls.len())
            .field("watches", &self.watches)
            .field("from_block", &self.from_block)
            .field("from_time", &self.from_time)
            .field("finality", &self.finality)
            .field("compact_every", &self.compact_every)
            .finish_non_exhaustive()
    }
}

impl Builder {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            urls: Vec::new(),
            client: None,
            watches: Vec::new(),
            from_block: None,
            from_time: None,
            finality: Finality::Latest,
            poll_interval: Duration::from_secs(2),
            initial_range: 2_000,
            max_range: 50_000,
            reorg_window: 64,
            compact_every: None,
            watch_from: HashMap::new(),
            drop_unwatched: false,
            resume: false,
            cache_size: DEFAULT_CACHE_SIZE,
            aggregates: Vec::new(),
            #[cfg(feature = "verify")]
            trusted: None,
            #[cfg(feature = "ws")]
            ws_urls: Vec::new(),
        }
    }

    /// Adds a JSON-RPC HTTP(S) URL. Call several times to add fallbacks.
    pub fn rpc(mut self, url: impl Into<String>) -> Self {
        self.urls.push(url.into());
        self
    }

    /// Uses a custom [`Rpc`] implementation instead of HTTP URLs
    /// (e.g. [`MockChain`](crate::mock::MockChain) in tests).
    pub fn rpc_client(mut self, client: impl Rpc) -> Self {
        self.client = Some(Arc::new(client));
        self
    }

    /// Watches events of a contract. Signatures may be short (`Transfer(address,address,uint256)`,
    /// fields are then called `arg0`, `arg1`…) or full Solidity declarations with names:
    /// `event Transfer(address indexed from, address indexed to, uint256 value)`.
    pub fn watch<I, S>(mut self, address: Address, events: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let sigs: Vec<String> = events.into_iter().map(Into::into).collect();
        match self.watches.iter_mut().find(|w| w.address == address) {
            Some(w) => w.signatures.extend(sigs),
            None => self.watches.push(WatchSpec {
                address,
                signatures: sigs,
            }),
        }
        self
    }

    /// Watches the [`sol!`](crate::sol)-declared event `E` of a contract. Same as
    /// [`watch`](Self::watch) with `E`'s full Solidity declaration.
    ///
    /// ```no_run
    /// # async fn run() -> chainlite::Result<()> {
    /// chainlite::sol! {
    ///     event Transfer(address indexed from, address indexed to, uint256 value);
    /// }
    /// let usdc = chainlite::address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
    /// let db = chainlite::ChainLite::open("usdc.db")
    ///     .rpc("https://eth.example")
    ///     .watch_event::<Transfer>(usdc)
    ///     .start()
    ///     .await?;
    /// for t in db.events_of::<Transfer>().limit(10).all()? {
    ///     println!("{} -> {}: {}", t.from, t.to, t.value);
    /// }
    /// # Ok(()) }
    /// ```
    pub fn watch_event<E: TypedEvent>(self, address: Address) -> Self {
        self.watch(address, [E::declaration()])
    }

    /// [`watch_event`](Self::watch_event) with the history start of
    /// [`watch_from`](Self::watch_from).
    pub fn watch_event_from<E: TypedEvent>(self, address: Address, block: u64) -> Self {
        self.watch_from(address, [E::declaration()], block)
    }

    /// Like [`watch`](Self::watch), and if this contract's events are new to an existing file,
    /// downloads their history from `block` instead of from the file's first block.
    ///
    /// Events added to an existing file are back-filled in the background, while the main
    /// sync goes on; [`Stats::backfill`](crate::Stats::backfill) shows the progress and
    /// [`ChainLite::wait_backfilled`] waits for it. Ignored when the file is created.
    pub fn watch_from<I, S>(self, address: Address, events: I, block: u64) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut b = self.watch(address, events);
        b.watch_from.insert(address, block);
        b
    }

    /// Allows reopening a file with fewer watched events than it holds: the events of the
    /// contracts and events no longer watched (or whose signature changed) are deleted.
    /// Without it such a start fails with [`Error::Unwatched`], so data is never dropped by
    /// accident.
    pub fn drop_unwatched(mut self) -> Self {
        self.drop_unwatched = true;
        self
    }

    /// Goes on with everything an existing file already watches and aggregates, in addition to
    /// what is configured here, so none of it has to be repeated. An aggregate configured here
    /// replaces the stored one of the same name.
    ///
    /// ```no_run
    /// # async fn run() -> chainlite::Result<()> {
    /// let db = chainlite::ChainLite::open("usdc.db")
    ///     .rpc("https://eth.example-rpc.com")
    ///     .resume()
    ///     .start()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn resume(mut self) -> Self {
        self.resume = true;
        self
    }

    /// Adds the configuration stored in the file; returns the file, now open.
    async fn load_config(&mut self) -> Result<Option<Store>> {
        if !self.path.exists() {
            return Ok(None);
        }
        let (path, cache_size) = (self.path.clone(), self.cache_size);
        let (store, meta, mut aggregates) = blocking(move || {
            let store = Store::open(&path, cache_size)?;
            let (meta, aggregates) = (store.meta()?, store.aggregates()?);
            Ok((store, meta, aggregates))
        })
        .await?;
        let mut watches = meta.map(|m| m.watches).unwrap_or_default();
        for w in std::mem::take(&mut self.watches) {
            match watches.iter_mut().find(|o| o.address == w.address) {
                Some(o) => o.signatures.extend(w.signatures),
                None => watches.push(w),
            }
        }
        self.watches = watches;
        aggregates.retain(|a| self.aggregates.iter().all(|b| a.name() != b.name()));
        aggregates.append(&mut self.aggregates);
        self.aggregates = aggregates;
        Ok(Some(store))
    }

    /// Maintains a derived table — token balances, a sum or a count — during sync. See
    /// [`Aggregate`] and [`ChainLite::aggregate`].
    ///
    /// Aggregates are part of the configuration, like watches: an aggregate added to an
    /// existing file is computed from the events already stored when the file opens, and one
    /// left out is deleted.
    ///
    /// ```no_run
    /// # async fn run() -> chainlite::Result<()> {
    /// use chainlite::{Aggregate, ChainLite, address};
    /// let usdc = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
    /// let db = ChainLite::open("usdc.db")
    ///     .rpc("https://eth.example-rpc.com")
    ///     .watch(usdc, ["event Transfer(address indexed from, address indexed to, uint256 value)"])
    ///     .aggregate(Aggregate::balances("Transfer"))
    ///     .start()
    ///     .await?;
    /// let balance = db.balance(usdc, address!("0x28C6c06298d514Db089934071355E5743bf21d60"))?;
    /// # Ok(()) }
    /// ```
    pub fn aggregate(mut self, aggregate: Aggregate) -> Self {
        self.aggregates.push(aggregate);
        self
    }

    /// First block to index when the file is created. Ignored when reopening an existing file.
    /// Defaults to the current head (only new events).
    pub fn from_block(mut self, block: u64) -> Self {
        self.from_block = Some(block);
        self.from_time = None;
        self
    }

    /// Like [`from_block`](Self::from_block), with the first block at or after a time (Unix
    /// seconds) instead of a number. Finding it takes up to about 50 small requests, and
    /// for old times a node that has the headers of old blocks. For a time still to come: the block after the head.
    pub fn from_time(mut self, time: u64) -> Self {
        self.from_time = Some(time);
        self.from_block = None;
        self
    }

    /// Which blocks may be indexed; see [`Finality`]. Default: [`Finality::Latest`].
    pub fn finality(mut self, finality: Finality) -> Self {
        self.finality = finality;
        self
    }

    /// How often to poll for new blocks once synced. Default: 2 s.
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Memory for caching pages of the file, in bytes. Default: 128 MiB. The process uses
    /// more than this: the events being written come on top.
    pub fn cache_size(mut self, bytes: usize) -> Self {
        self.cache_size = bytes;
        self
    }

    /// Initial and maximum number of blocks per `eth_getLogs` during backfill.
    /// The range halves when the provider complains and grows slowly on success.
    /// Default: 2 000 and 50 000.
    pub fn block_range(mut self, initial: u64, max: u64) -> Self {
        self.initial_range = initial.max(1);
        self.max_range = max.max(1);
        self
    }

    /// Blocks closer than this to the head are fetched one by one with parent-hash checks.
    /// Default: 64.
    pub fn reorg_window(mut self, blocks: u64) -> Self {
        self.reorg_window = blocks;
        self
    }

    /// Compacts the file in the background every `interval`, while the sync keeps running.
    /// Each run waits for the current sync step and holds the sync and queries for its
    /// duration (about a second per 100 MB with [`CompactMode::Full`]); see
    /// [`ChainLite::compact_now`]. Off by default.
    ///
    /// ```no_run
    /// # async fn f() -> chainlite::Result<()> {
    /// use std::time::Duration;
    /// use chainlite::{ChainLite, CompactMode};
    /// let db = ChainLite::open("usdc.db")
    ///     .rpc("https://eth.example")
    ///     .watch(chainlite::Address::ZERO, ["Transfer(address,address,uint256)"])
    ///     .compact_every(Duration::from_secs(6 * 3600), CompactMode::Full)
    ///     .start()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn compact_every(mut self, interval: Duration, mode: CompactMode) -> Self {
        self.compact_every = Some((interval, mode));
        self
    }

    /// Verifies every block before storing it, against headers from a trusted node at `url`
    /// — a local [Helios](https://github.com/a16z/helios) light client, for example
    /// `http://127.0.0.1:8545`. Logs of watched contracts are checked against the block's
    /// `receiptsRoot` (so the RPC must support `eth_getBlockReceipts`); blocks without them
    /// against `logsBloom`. A block that does not match is not stored and the sync reports
    /// [`Error::Verification`] in [`SyncStatus::last_error`] and retries it.
    ///
    /// Costs one header request to the trusted node per block, and a receipts download for
    /// each block with watched logs. Repeat to add fallback URLs.
    #[cfg(feature = "verify")]
    #[cfg_attr(docsrs, doc(cfg(feature = "verify")))]
    pub fn verify(mut self, url: impl Into<String>) -> Self {
        match &mut self.trusted {
            Some(Trusted::Urls(urls)) => urls.push(url.into()),
            _ => self.trusted = Some(Trusted::Urls(vec![url.into()])),
        }
        self
    }

    /// Like [`verify`](Self::verify) with a custom client for the trusted headers.
    #[cfg(feature = "verify")]
    #[cfg_attr(docsrs, doc(cfg(feature = "verify")))]
    pub fn verify_with(mut self, client: impl Rpc) -> Self {
        self.trusted = Some(Trusted::Client(Arc::new(client)));
        self
    }

    /// Learns about new blocks from a WebSocket subscription (`eth_subscribe("newHeads")`,
    /// e.g. `wss://…`) instead of polling the RPC every
    /// [`poll_interval`](Self::poll_interval): new events are stored about as soon as their
    /// block appears. Block data still comes from [`rpc`](Self::rpc).
    ///
    /// The connection is reopened when it drops; meanwhile the RPC is polled, and while it
    /// is up it is still polled every 30 seconds in case announcements stop.
    /// [`SyncStatus::subscribed`] tells which mode is on. Repeat to add fallback URLs.
    #[cfg(feature = "ws")]
    #[cfg_attr(docsrs, doc(cfg(feature = "ws")))]
    pub fn ws(mut self, url: impl Into<String>) -> Self {
        self.ws_urls.push(url.into());
        self
    }

    /// Brings the watch list of an existing file in line with this configuration.
    fn reconfigure(
        watches: &[WatchSpec],
        watch_from: &HashMap<Address, u64>,
        drop_unwatched: bool,
        store: &Store,
        meta: &Meta,
        registry: &Registry,
    ) -> Result<()> {
        let old = Registry::new(&meta.watches)?;
        let (old_pairs, new_pairs) = (old.pair_specs(), registry.pair_specs());
        let removed: Vec<(Address, B256)> = old_pairs
            .iter()
            .filter(|(k, c)| new_pairs.get(k) != Some(c))
            .map(|(k, _)| *k)
            .collect();
        let added: HashSet<(Address, B256)> = new_pairs
            .iter()
            .filter(|(k, c)| old_pairs.get(k) != Some(c))
            .map(|(k, _)| *k)
            .collect();
        if removed.is_empty() && added.is_empty() {
            return Ok(());
        }
        if !removed.is_empty() && !drop_unwatched {
            let names = removed
                .iter()
                .map(|(a, s)| match old.spec(s) {
                    Some(spec) => format!("{a} {}", spec.name),
                    None => format!("{a} {s}"),
                })
                .collect();
            return Err(Error::Unwatched(names));
        }

        // Pending back-fills keep only the pairs that are still watched unchanged.
        let keep = |w: &WatchSpec, sig: &String| {
            EventSpec::parse(sig).is_ok_and(|e| {
                !removed.contains(&(w.address, e.selector))
                    && !added.contains(&(w.address, e.selector))
            })
        };
        let mut jobs: Vec<BackfillJob> = store
            .backfill_jobs()?
            .into_iter()
            .filter_map(|mut j| {
                for w in &mut j.watches {
                    let w2 = w.clone();
                    w.signatures.retain(|sig| keep(&w2, sig));
                }
                j.watches.retain(|w| !w.signatures.is_empty());
                (!j.watches.is_empty()).then_some(j)
            })
            .collect();

        // New pairs: their history below the main cursor, grouped by first block.
        let (start, _) = store.start_and_pruned()?;
        let mut by_start: BTreeMap<u64, Vec<WatchSpec>> = BTreeMap::new();
        for w in watches {
            let from = watch_from.get(&w.address).copied().unwrap_or(start);
            for sig in &w.signatures {
                if !added.contains(&(w.address, EventSpec::parse(sig)?.selector)) {
                    continue;
                }
                let group = by_start.entry(from).or_default();
                match group.iter_mut().find(|g| g.address == w.address) {
                    Some(g) => g.signatures.push(sig.clone()),
                    None => group.push(WatchSpec {
                        address: w.address,
                        signatures: vec![sig.clone()],
                    }),
                }
            }
        }
        for (from, watches) in by_start {
            if from < meta.next_block {
                jobs.push(BackfillJob {
                    watches,
                    next: from,
                    end: meta.next_block,
                });
            }
        }

        let mut watches = watches.to_vec();
        watches.sort_by_key(|w| w.address);
        let deleted = store.reconfigure(&old, registry, &removed, &watches, jobs)?;
        info!(
            added = added.len(),
            removed = removed.len(),
            deleted_events = deleted,
            "watch list changed"
        );
        Ok(())
    }

    /// Opens the file, checks it matches the network, and starts the
    /// background synchroniser. Returns as soon as the file is ready to be queried.
    ///
    /// Reopening with more watched events than the file holds is fine: their history is
    /// downloaded in the background (see [`watch_from`](Self::watch_from)). Fewer needs
    /// [`drop_unwatched`](Self::drop_unwatched).
    pub async fn start(mut self) -> Result<ChainLite> {
        let opened = match self.resume {
            true => self.load_config().await?,
            false => None,
        };
        let registry = Registry::new(&self.watches)?;
        let aggs = AggSet::resolve(self.aggregates.clone(), &registry)?;
        let rpc: Arc<dyn Rpc> = match self.client {
            Some(c) => c,
            None => Arc::new(HttpRpc::new(self.urls)?),
        };
        let chain_id = retry(|| rpc.chain_id()).await?;
        #[cfg(feature = "verify")]
        let trusted: Option<Arc<dyn Rpc>> = match self.trusted {
            None => None,
            Some(Trusted::Client(c)) => Some(c),
            Some(Trusted::Urls(urls)) => Some(Arc::new(HttpRpc::new(urls)?)),
        };
        #[cfg(feature = "verify")]
        if let Some(t) = &trusted {
            let trusted_chain = retry(|| t.chain_id()).await?;
            if trusted_chain != chain_id {
                return Err(Error::Config(format!(
                    "the trusted node is on chain {trusted_chain}, the RPC on {chain_id}"
                )));
            }
        }
        let (path, cache_size) = (self.path, self.cache_size);
        let (store, meta) = blocking(move || {
            let store = match opened {
                Some(store) => store,
                None => Store::open(&path, cache_size)?,
            };
            let meta = store.meta()?;
            Ok((store, meta))
        })
        .await?;
        // Where a new file starts.
        let start = match (&meta, self.from_block) {
            (Some(meta), _) if meta.chain_id != chain_id => {
                return Err(Error::ChainMismatch {
                    stored: meta.chain_id,
                    rpc: chain_id,
                });
            }
            (Some(_), _) => 0,
            (None, Some(b)) => b,
            (None, None) => match self.from_time {
                Some(t) => block_at_time(&*rpc, t).await?,
                None => retry(|| rpc.block_number()).await?,
            },
        };
        // Deleting events and computing aggregates takes seconds per million events.
        let (mut watches, watch_from) = (self.watches, self.watch_from);
        let drop_unwatched = self.drop_unwatched;
        let resuming = meta.is_some();
        let (store, registry, aggs) = blocking(move || {
            match &meta {
                Some(meta) => {
                    Self::reconfigure(
                        &watches,
                        &watch_from,
                        drop_unwatched,
                        &store,
                        meta,
                        &registry,
                    )?;
                    info!(next_block = meta.next_block, "resuming");
                }
                None => {
                    watches.sort_by_key(|w| w.address);
                    store.init(chain_id, &watches, start)?;
                    info!(from_block = start, chain_id, "created new database");
                }
            }
            Ok((store, registry, aggs))
        })
        .await?;
        let store = {
            let stored = store.aggregates()?;
            let mut defs = aggs.defs.iter();
            if resuming && defs.any(|a| a.period().is_some() && !stored.contains(a)) {
                crate::sync::fill_times(store, &rpc).await?
            } else {
                store
            }
        };
        let (store, registry, aggs) = blocking(move || {
            let rebuilt = store.sync_aggregates(&registry, &aggs)?;
            if resuming && !rebuilt.is_empty() {
                info!(aggregates = ?rebuilt, "computed aggregates from stored events");
            }
            Ok((store, registry, aggs))
        })
        .await?;
        #[cfg(feature = "verify")]
        let verifying = trusted.is_some();
        #[cfg(not(feature = "verify"))]
        let verifying = false;
        if let Some(from) = store.set_verifying(verifying)? {
            info!(
                verified_from = from,
                "verifying blocks against trusted headers"
            );
        }
        let next_block = store.next_block()?;
        let (notify, _) = broadcast::channel(4096);
        let (status, _) = watch::channel(SyncStatus {
            next_block,
            backfilling: !store.backfill_jobs()?.is_empty(),
            ..Default::default()
        });
        let shared = Arc::new(Shared {
            store,
            registry: Arc::new(registry),
            aggs: Arc::new(aggs),
            notify,
            status,
            chain_id,
        });
        let cfg = SyncConfig {
            finality: self.finality,
            poll_interval: self.poll_interval,
            initial_range: self.initial_range,
            max_range: self.max_range,
            reorg_window: self.reorg_window,
        };
        let syncer = Syncer::new(shared.clone(), rpc, cfg);
        #[cfg(feature = "verify")]
        let syncer = match trusted {
            Some(t) => syncer.with_trusted(t),
            None => syncer,
        };
        #[cfg(feature = "ws")]
        let (syncer, heads) = if self.ws_urls.is_empty() {
            (syncer, None)
        } else {
            let (tx, rx) = watch::channel(0);
            let follow = crate::heads::follow(self.ws_urls.clone(), tx, shared.clone());
            (syncer.with_heads(rx), Some(follow))
        };
        #[cfg(not(feature = "ws"))]
        let heads: Option<std::future::Pending<()>> = None;
        let syncer = syncer.run();
        let compactor = self
            .compact_every
            .map(|(every, mode)| compact_periodically(shared.clone(), every, mode));
        // One task, so aborting it on shutdown stops everything.
        let task = tokio::spawn(async move {
            tokio::join!(
                syncer,
                async {
                    if let Some(c) = compactor {
                        c.await;
                    }
                },
                async {
                    if let Some(h) = heads {
                        h.await;
                    }
                }
            );
        });
        Ok(ChainLite {
            inner: Arc::new(Inner {
                shared,
                task: Mutex::new(Some(task)),
            }),
        })
    }
}

/// The first block not older than `time`, or the one after the head.
async fn block_at_time(rpc: &dyn Rpc, time: u64) -> Result<u64> {
    let head = retry(|| rpc.header(BlockTag::Latest)).await?;
    let head = head.ok_or_else(|| Error::Config("the node has no blocks yet".into()))?;
    if head.timestamp < time {
        return Ok(head.number + 1);
    }
    // Nodes without an archive refuse old blocks: go back from the head in growing steps, so
    // that no block much older than the wanted one is requested.
    let (mut low, mut high, mut step) = (None, head.number, 64);
    loop {
        let mid = match low {
            Some(low) if low >= high => return Ok(high),
            Some(low) => low + (high - low) / 2,
            None if high == 0 => return Ok(0),
            None => high.saturating_sub(step),
        };
        let header = retry(|| rpc.header(BlockTag::Number(mid))).await;
        let unknown = |why: String| {
            Error::Config(format!(
                "the node does not give block {mid}, needed to find the first block by its \
                 time: {why}; use another node or the number of the block"
            ))
        };
        let header = header.map_err(|e| unknown(e.to_string()))?;
        let header = header.ok_or_else(|| unknown("no such block".into()))?;
        if header.timestamp < time {
            low = Some(mid + 1);
        } else {
            high = mid;
            step *= 2;
        }
    }
}

async fn retry<'a, T, F, Fut>(f: F) -> Result<T>
where
    F: Fn() -> Fut,
    Fut: Future<Output = std::result::Result<T, RpcError>> + 'a,
{
    let mut delay = Duration::from_millis(200);
    for attempt in 1.. {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if e.is_transient() && attempt < 6 => {
                warn!(error = %e, attempt, "RPC not ready, retrying");
                tokio::time::sleep(delay).await;
                delay *= 2;
            }
            Err(e) => return Err(e.into()),
        }
    }
    unreachable!()
}

/// A stream of [`Notification`]s. Created by [`ChainLite::subscribe`].
///
/// Notifications are buffered (4096). A subscriber that falls further behind skips the
/// oldest ones and gets a warning in the logs; query the database to catch up.
#[derive(Debug)]
pub struct Subscription {
    rx: broadcast::Receiver<Notification>,
    name: Option<String>,
    selector: Option<B256>,
}

impl Subscription {
    fn wants(&self, n: &Notification) -> bool {
        let ev = n.event();
        self.name.as_deref().is_none_or(|name| ev.name == name)
            && self
                .selector
                .is_none_or(|sel| ev.topics.first() == Some(&sel))
    }

    /// Waits for the next notification. Returns `None` once the database is closed.
    pub async fn next(&mut self) -> Option<Notification> {
        loop {
            match self.rx.recv().await {
                Ok(n) if self.wants(&n) => return Some(n),
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    warn!(
                        skipped,
                        "subscriber lagged behind; some notifications were dropped"
                    );
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }

    /// Returns a notification if one is ready, without waiting.
    pub fn try_next(&mut self) -> Option<Notification> {
        loop {
            match self.rx.try_recv() {
                Ok(n) if self.wants(&n) => return Some(n),
                Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(_) => return None,
            }
        }
    }
}

/// Notifications about events of one [`sol!`](crate::sol)-declared type. Created by
/// [`ChainLite::subscribe_to`].
pub struct TypedSubscription<E> {
    inner: Subscription,
    _event: std::marker::PhantomData<fn() -> E>,
}

impl<E: TypedEvent> TypedSubscription<E> {
    /// Waits for the next notification. Returns `None` once the database is closed.
    pub async fn next(&mut self) -> Option<Notification<Typed<E>>> {
        loop {
            let n = self.inner.next().await?;
            if let Some(t) = Self::convert(n) {
                return Some(t);
            }
        }
    }

    /// Returns a notification if one is ready, without waiting.
    pub fn try_next(&mut self) -> Option<Notification<Typed<E>>> {
        loop {
            let n = self.inner.try_next()?;
            if let Some(t) = Self::convert(n) {
                return Some(t);
            }
        }
    }

    fn convert(n: Notification) -> Option<Notification<Typed<E>>> {
        match n.try_map(|e| e.typed::<E>()) {
            Ok(t) => Some(t),
            Err(e) => {
                warn!(error = %e, "skipping an event that does not decode as the subscribed type");
                None
            }
        }
    }
}
