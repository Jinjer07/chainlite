//! The [`ChainLite`] handle, its [`Builder`] and [`Subscription`]s.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy_primitives::Address;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::abi::{Registry, WatchSpec};
use crate::error::{Error, Result, RpcError};
use crate::query::Query;
use crate::rpc::{HttpRpc, Rpc};
use crate::store::{CompactMode, CompactReport, Stats, Store};
use crate::sync::{SyncConfig, Syncer};
use crate::types::{Finality, Notification, SyncStatus};

/// State shared by the handle, the queries and the background synchroniser.
pub(crate) struct Shared {
    pub store: Store,
    pub registry: Registry,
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
        let store = Store::open(path)?;
        let meta = store.meta()?.ok_or_else(|| {
            Error::Config("the file is not an initialised ChainLite database".into())
        })?;
        let registry = Registry::new(&meta.watches)?;
        let (notify, _) = broadcast::channel(16);
        let (status, _) = watch::channel(SyncStatus {
            next_block: meta.next_block,
            ..Default::default()
        });
        let shared = Arc::new(Shared {
            store,
            registry,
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

    /// Queries all stored events, whatever their name.
    pub fn all_events(&self) -> Query<'_> {
        Query::new(self.shared(), None)
    }

    /// Receives events named `name` as they are written, and their reverts on reorgs.
    pub fn subscribe(&self, name: &str) -> Subscription {
        Subscription {
            rx: self.shared().notify.subscribe(),
            name: Some(name.to_string()),
        }
    }

    /// Receives every new or reverted event.
    pub fn subscribe_all(&self) -> Subscription {
        Subscription {
            rx: self.shared().notify.subscribe(),
            name: None,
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
            let _ = task.await;
        }
        // A compaction already running on a blocking thread cannot be aborted: wait for it.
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
    finality: Finality,
    poll_interval: Duration,
    initial_range: u64,
    max_range: u64,
    reorg_window: u64,
    compact_every: Option<(Duration, CompactMode)>,
    #[cfg(feature = "verify")]
    trusted: Option<Trusted>,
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
            finality: Finality::Latest,
            poll_interval: Duration::from_secs(2),
            initial_range: 2_000,
            max_range: 50_000,
            reorg_window: 64,
            compact_every: None,
            #[cfg(feature = "verify")]
            trusted: None,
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

    /// First block to index when the file is created. Ignored when reopening an existing file.
    /// Defaults to the current head (only new events).
    pub fn from_block(mut self, block: u64) -> Self {
        self.from_block = Some(block);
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

    /// Opens the file, checks it matches the network and the configuration, and starts the
    /// background synchroniser. Returns as soon as the file is ready to be queried.
    pub async fn start(self) -> Result<ChainLite> {
        let registry = Registry::new(&self.watches)?;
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
        let store = Store::open(&self.path)?;
        match store.meta()? {
            Some(meta) => {
                if meta.chain_id != chain_id {
                    return Err(Error::ChainMismatch {
                        stored: meta.chain_id,
                        rpc: chain_id,
                    });
                }
                if Registry::new(&meta.watches)?.canonical() != registry.canonical() {
                    return Err(Error::ConfigMismatch);
                }
                info!(next_block = meta.next_block, "resuming");
            }
            None => {
                let start = match self.from_block {
                    Some(b) => b,
                    None => retry(|| rpc.block_number()).await?,
                };
                let mut watches = self.watches.clone();
                watches.sort_by_key(|w| w.address);
                store.init(chain_id, &watches, start)?;
                info!(from_block = start, chain_id, "created new database");
            }
        }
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
            ..Default::default()
        });
        let shared = Arc::new(Shared {
            store,
            registry,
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
        let syncer = syncer.run();
        let task = match self.compact_every {
            None => tokio::spawn(syncer),
            Some((every, mode)) => {
                let compactor = compact_periodically(shared.clone(), every, mode);
                tokio::spawn(async move {
                    tokio::join!(syncer, compactor);
                })
            }
        };
        Ok(ChainLite {
            inner: Arc::new(Inner {
                shared,
                task: Mutex::new(Some(task)),
            }),
        })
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
}

impl Subscription {
    fn wants(&self, n: &Notification) -> bool {
        self.name
            .as_deref()
            .is_none_or(|name| n.event().name == name)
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
