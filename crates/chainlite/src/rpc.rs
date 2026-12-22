//! The RPC abstraction and the default JSON-RPC-over-HTTP client.
//!
//! The synchroniser only needs four calls, described by the [`Rpc`] trait. The default
//! implementation is [`HttpRpc`]; [`MockChain`](crate::mock::MockChain) is an in-memory one
//! for tests. You can plug your own transport with
//! [`Builder::rpc_client`](crate::Builder::rpc_client).

use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use alloy_primitives::{Address, B256, Bloom, Bytes, U64};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tracing::{debug, warn};

use crate::error::{Error, Result, RpcError};
use crate::types::{BlockHeader, BlockReceipt, RawLog, ReceiptLog};

/// Boxed future returned by [`Rpc`] methods (keeps the trait object-safe).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Which block to fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockTag {
    /// A block by number.
    Number(u64),
    /// The chain head.
    Latest,
    /// The latest finalized block.
    Finalized,
}

/// Which blocks an `eth_getLogs` call covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockSelector {
    /// Inclusive block range.
    Range {
        /// First block.
        from: u64,
        /// Last block (inclusive).
        to: u64,
    },
    /// Exactly one block, by hash (EIP-234). Guarantees the logs belong to that block.
    Hash(B256),
}

/// Parameters of an `eth_getLogs` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFilter {
    /// Contracts to match (any of).
    pub addresses: Vec<Address>,
    /// Event selectors to match in `topics[0]` (any of).
    pub topic0: Vec<B256>,
    /// Blocks to scan.
    pub blocks: BlockSelector,
}

impl LogFilter {
    /// Whether a log matches the address/topic part of this filter.
    pub fn matches(&self, address: &Address, topics: &[B256]) -> bool {
        (self.addresses.is_empty() || self.addresses.contains(address))
            && (self.topic0.is_empty() || topics.first().is_some_and(|t| self.topic0.contains(t)))
    }
}

/// The subset of Ethereum JSON-RPC the synchroniser uses.
pub trait Rpc: Send + Sync + 'static {
    /// `eth_chainId`.
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>>;
    /// `eth_blockNumber`.
    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>>;
    /// `eth_getBlockByNumber(tag, false)`; `None` if the block does not exist (yet).
    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>>;
    /// `eth_getLogs`.
    fn logs<'a>(&'a self, filter: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>>;
    /// `eth_getBlockReceipts(hash)`: every receipt of the block, in order; `None` if the block
    /// is unknown. Only needed with the `verify` feature; the default reports it unsupported.
    fn receipts(
        &self,
        block_hash: B256,
    ) -> BoxFuture<'_, Result<Option<Vec<BlockReceipt>>, RpcError>> {
        let _ = block_hash;
        Box::pin(async {
            Err(RpcError::Server {
                code: -32601,
                message: "eth_getBlockReceipts is not supported by this client".into(),
            })
        })
    }
}

/// JSON-RPC over HTTP(S) with retries, exponential backoff and fail-over between URLs.
///
/// Concurrent calls adapt to the provider's rate limit: each `429 Too Many Requests` halves
/// the number of requests allowed in flight, and successes raise it again one by one up to
/// [`with_max_concurrency`](Self::with_max_concurrency). A `Retry-After` header is obeyed.
#[derive(Debug)]
pub struct HttpRpc {
    urls: Vec<String>,
    client: reqwest::Client,
    current: AtomicUsize,
    next_id: AtomicU64,
    max_retries: u32,
    base_delay: Duration,
    rate_limit_patience: Duration,
    window: Window,
}

/// How many requests may be in flight: halved on `429`, raised again by successes
/// (additive increase, multiplicative decrease).
#[derive(Debug)]
struct Window {
    state: Mutex<WindowState>,
    changed: tokio::sync::Notify,
}

#[derive(Debug)]
struct WindowState {
    limit: usize,
    max: usize,
    in_flight: usize,
    successes: usize,
    last_cut: Option<Instant>,
}

/// One request in flight; released on drop.
struct Slot<'a>(&'a Window);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.lock().in_flight -= 1;
        self.0.changed.notify_waiters();
    }
}

impl Window {
    fn new(max: usize) -> Self {
        let max = max.max(1);
        Self {
            state: Mutex::new(WindowState {
                limit: max.min(8),
                max,
                in_flight: 0,
                successes: 0,
                last_cut: None,
            }),
            changed: tokio::sync::Notify::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WindowState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn acquire(&self) -> Slot<'_> {
        loop {
            // Created before the check, so a release in between is not missed.
            let changed = self.changed.notified();
            {
                let mut s = self.lock();
                if s.in_flight < s.limit {
                    s.in_flight += 1;
                    return Slot(self);
                }
            }
            changed.await;
        }
    }

    fn succeeded(&self) {
        let mut s = self.lock();
        s.successes += 1;
        if s.successes >= s.limit && s.limit < s.max {
            s.limit += 1;
            s.successes = 0;
            drop(s);
            self.changed.notify_waiters();
        }
    }

    /// Halves the window, at most once per `quiet` (one burst of 429s is one signal).
    fn rate_limited(&self, quiet: Duration) {
        let mut s = self.lock();
        s.successes = 0;
        if s.last_cut.is_none_or(|t| t.elapsed() >= quiet) {
            s.limit = (s.limit / 2).max(1);
            s.last_cut = Some(Instant::now());
            debug!(limit = s.limit, "rate limited: fewer requests in flight");
        }
    }

    #[cfg(test)]
    fn limit(&self) -> usize {
        self.lock().limit
    }
}

impl HttpRpc {
    /// Creates a client. On failure of one URL the next one is tried.
    pub fn new(urls: Vec<String>) -> Result<Self> {
        if urls.is_empty() {
            return Err(Error::Config("at least one RPC URL is required".into()));
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .gzip(true)
            .build()
            .map_err(|e| Error::Config(format!("cannot build HTTP client: {e}")))?;
        Ok(Self {
            urls,
            client,
            current: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            max_retries: 8,
            base_delay: Duration::from_millis(250),
            rate_limit_patience: Duration::from_secs(120),
            window: Window::new(32),
        })
    }

    /// Sets how long a call keeps retrying while the provider answers
    /// `429 Too Many Requests` (default 2 minutes).
    pub fn with_rate_limit_patience(mut self, patience: Duration) -> Self {
        self.rate_limit_patience = patience;
        self
    }

    /// Sets the most requests in flight at once (default 32). Fewer are sent while the
    /// provider answers `429 Too Many Requests`.
    pub fn with_max_concurrency(mut self, max: usize) -> Self {
        self.window = Window::new(max);
        self
    }

    /// Sets how many times a transport or server failure is retried before giving up
    /// (default 8). Rate-limited calls (`429`) are retried for
    /// [`with_rate_limit_patience`](Self::with_rate_limit_patience) instead.
    pub fn with_max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Sets the first backoff delay; it doubles on every retry up to 10 s (default 250 ms).
    pub fn with_base_delay(mut self, delay: Duration) -> Self {
        self.base_delay = delay;
        self
    }

    /// Performs a raw JSON-RPC call with retries.
    pub async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, RpcError> {
        let mut attempt = 0;
        let mut delay = self.base_delay;
        let mut limited_delay = self.base_delay;
        let mut limited_for = Duration::ZERO;
        loop {
            let idx = self.current.load(Ordering::Relaxed) % self.urls.len();
            let slot = self.window.acquire().await;
            let result = self.call_once(&self.urls[idx], method, &params).await;
            drop(slot);
            let (e, retry_after) = match result {
                Ok(v) => {
                    self.window.succeeded();
                    return serde_json::from_value(v)
                        .map_err(|e| RpcError::InvalidResponse(e.to_string()));
                }
                Err(failure) => failure,
            };
            if matches!(e, RpcError::RateLimited) {
                if limited_for >= self.rate_limit_patience {
                    return Err(e);
                }
                // Fewer requests in flight, and a short jittered pause rather than a long
                // backoff: allowances refill continuously, and a 429 costs the provider
                // little, so retrying soon keeps the allowance in use.
                self.window.rate_limited(self.base_delay);
                let jitter = 0.5 + (self.next_id.load(Ordering::Relaxed) % 101) as f64 / 100.0;
                let wait = retry_after.unwrap_or_else(|| limited_delay.mul_f64(jitter));
                limited_delay = limited_delay.mul_f64(1.5).min(Duration::from_secs(1));
                limited_for += wait;
                debug!(method, wait = ?wait, "rate limited, retrying");
                tokio::time::sleep(wait).await;
                continue;
            }
            if !e.is_transient() || attempt >= self.max_retries {
                return Err(e);
            }
            attempt += 1;
            if self.urls.len() > 1 {
                self.current.fetch_add(1, Ordering::Relaxed);
            }
            warn!(method, error = %e, attempt, "RPC call failed, retrying");
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(10));
        }
    }

    /// One request; on failure also the server's `Retry-After`, if it sent one.
    async fn call_once(
        &self,
        url: &str,
        method: &str,
        params: &Value,
    ) -> Result<Value, (RpcError, Option<Duration>)> {
        let plain = |e: RpcError| (e, None);
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        debug!(method, url = %redact(url), "RPC request");
        let resp = self
            .client
            .post(url)
            .json(&body)
            .send()
            .await
            .map_err(|e| plain(RpcError::Transport(e.without_url().to_string())))?;
        let status = resp.status();
        if status.as_u16() == 429 {
            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(|s| Duration::from_secs(s.min(30)));
            return Err((RpcError::RateLimited, retry_after));
        }
        let text = resp
            .text()
            .await
            .map_err(|e| plain(RpcError::Transport(e.without_url().to_string())))?;
        if status.is_server_error() {
            return Err(plain(RpcError::Transport(format!("HTTP {status}"))));
        }
        if !status.is_success() {
            // Usually a JSON-RPC error all the same.
            if let Some(err) = serde_json::from_str::<Value>(&text)
                .ok()
                .as_ref()
                .and_then(|v| v.get("error"))
                && let Some(msg) = err.get("message").and_then(Value::as_str)
            {
                let code = err.get("code").and_then(Value::as_i64);
                return Err(plain(classify(
                    code.unwrap_or_else(|| status.as_u16().into()),
                    msg,
                )));
            }
            return Err(plain(classify(i64::from(status.as_u16()), &text)));
        }
        let mut v: Value = serde_json::from_str(&text)
            .map_err(|e| plain(RpcError::InvalidResponse(e.to_string())))?;
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default();
            return Err(plain(classify(code, msg)));
        }
        v.get_mut("result")
            .map(Value::take)
            .ok_or_else(|| plain(RpcError::InvalidResponse("missing `result`".into())))
    }
}

/// Hides API keys that providers put in the URL path or query.
fn redact(url: &str) -> String {
    match url.find("://") {
        Some(p) => {
            let rest = &url[p + 3..];
            let host_end = rest.find(['/', '?']).unwrap_or(rest.len());
            format!(
                "{}{}",
                &url[..p + 3 + host_end],
                if host_end < rest.len() { "/…" } else { "" }
            )
        }
        None => "…".into(),
    }
}

/// Maps provider-specific error messages onto [`RpcError`] kinds.
pub(crate) fn classify(code: i64, message: &str) -> RpcError {
    let m = message.to_lowercase();
    const RATE: &[&str] = &[
        "rate limit",
        "too many requests",
        "exceeded the quota",
        "capacity",
        "throttl",
    ];
    const TOO_MANY: &[&str] = &[
        "more than",
        "too many",
        "range",
        "limit exceeded",
        "response size",
        "too large",
        "query timeout",
        "exceed",
        "max results",
    ];
    if code == 429 || code == -32029 || RATE.iter().any(|p| m.contains(p)) {
        RpcError::RateLimited
    } else if code == -32005 || TOO_MANY.iter().any(|p| m.contains(p)) {
        RpcError::TooManyResults(message.to_string())
    } else {
        RpcError::Server {
            code,
            message: message.to_string(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonHeader {
    number: U64,
    hash: B256,
    parent_hash: B256,
    timestamp: U64,
    #[serde(default)]
    receipts_root: B256,
    #[serde(default)]
    logs_bloom: Bloom,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonReceipt {
    transaction_hash: B256,
    #[serde(rename = "type", default)]
    tx_type: Option<U64>,
    status: Option<U64>,
    cumulative_gas_used: U64,
    logs_bloom: Bloom,
    logs: Vec<JsonReceiptLog>,
    deposit_nonce: Option<U64>,
    deposit_receipt_version: Option<U64>,
}

#[derive(Deserialize)]
struct JsonReceiptLog {
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
}

impl TryFrom<JsonReceipt> for BlockReceipt {
    type Error = RpcError;
    fn try_from(r: JsonReceipt) -> Result<Self, RpcError> {
        let status = r.status.ok_or_else(|| {
            RpcError::InvalidResponse("receipt without status (pre-Byzantium block?)".into())
        })?;
        Ok(BlockReceipt {
            tx_hash: r.transaction_hash,
            tx_type: match r.tx_type {
                None => 0,
                Some(t) => u8::try_from(t.to::<u64>()).map_err(|_| {
                    RpcError::InvalidResponse(format!("transaction type {t} out of range"))
                })?,
            },
            success: status == U64::from(1),
            cumulative_gas_used: r.cumulative_gas_used.to(),
            logs_bloom: r.logs_bloom,
            deposit_nonce: r.deposit_nonce.map(|n| n.to()),
            deposit_receipt_version: r.deposit_receipt_version.map(|n| n.to()),
            logs: r
                .logs
                .into_iter()
                .map(|l| ReceiptLog {
                    address: l.address,
                    topics: l.topics,
                    data: l.data,
                })
                .collect(),
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonLog {
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
    block_number: Option<U64>,
    block_hash: Option<B256>,
    transaction_hash: Option<B256>,
    log_index: Option<U64>,
    block_timestamp: Option<U64>,
    #[serde(default)]
    removed: bool,
}

impl TryFrom<JsonLog> for RawLog {
    type Error = RpcError;
    fn try_from(l: JsonLog) -> Result<Self, RpcError> {
        let missing =
            |f: &str| RpcError::InvalidResponse(format!("log without {f} (pending log?)"));
        Ok(RawLog {
            address: l.address,
            topics: l.topics,
            data: l.data,
            block_number: l.block_number.ok_or_else(|| missing("blockNumber"))?.to(),
            block_hash: l.block_hash.ok_or_else(|| missing("blockHash"))?,
            tx_hash: l
                .transaction_hash
                .ok_or_else(|| missing("transactionHash"))?,
            log_index: l.log_index.ok_or_else(|| missing("logIndex"))?.to(),
            block_timestamp: l.block_timestamp.map(|t| t.to()),
            removed: l.removed,
        })
    }
}

fn hex(n: u64) -> String {
    format!("{n:#x}")
}

impl Rpc for HttpRpc {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        Box::pin(async move { Ok(self.call::<U64>("eth_chainId", json!([])).await?.to()) })
    }

    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        Box::pin(async move { Ok(self.call::<U64>("eth_blockNumber", json!([])).await?.to()) })
    }

    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>> {
        Box::pin(async move {
            let tag = match tag {
                BlockTag::Number(n) => hex(n),
                BlockTag::Latest => "latest".into(),
                BlockTag::Finalized => "finalized".into(),
            };
            let h: Option<JsonHeader> = self
                .call("eth_getBlockByNumber", json!([tag, false]))
                .await?;
            Ok(h.map(|h| {
                BlockHeader::new(h.number.to(), h.hash, h.parent_hash, h.timestamp.to())
                    .with_receipts(h.receipts_root, h.logs_bloom)
            }))
        })
    }

    fn receipts(
        &self,
        block_hash: B256,
    ) -> BoxFuture<'_, Result<Option<Vec<BlockReceipt>>, RpcError>> {
        Box::pin(async move {
            let r: Option<Vec<JsonReceipt>> = self
                .call("eth_getBlockReceipts", json!([block_hash]))
                .await?;
            r.map(|r| r.into_iter().map(BlockReceipt::try_from).collect())
                .transpose()
        })
    }

    fn logs<'a>(&'a self, filter: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            let mut obj = json!({ "address": filter.addresses, "topics": [filter.topic0] });
            match filter.blocks {
                BlockSelector::Range { from, to } => {
                    obj["fromBlock"] = hex(from).into();
                    obj["toBlock"] = hex(to).into();
                }
                BlockSelector::Hash(h) => obj["blockHash"] = json!(h),
            }
            let logs: Vec<JsonLog> = self.call("eth_getLogs", json!([obj])).await?;
            logs.into_iter().map(RawLog::try_from).collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_halves_on_429_and_grows_back() {
        let w = Window::new(32);
        assert_eq!(w.limit(), 8);
        w.rate_limited(Duration::from_secs(60));
        assert_eq!(w.limit(), 4);
        // The rest of the same burst of 429s does not cut it further.
        w.rate_limited(Duration::from_secs(60));
        assert_eq!(w.limit(), 4);
        w.rate_limited(Duration::ZERO);
        w.rate_limited(Duration::ZERO);
        w.rate_limited(Duration::ZERO);
        assert_eq!(w.limit(), 1);
        // One step up per `limit` successes, up to the maximum.
        for _ in 0..1000 {
            w.succeeded();
        }
        assert_eq!(w.limit(), 32);
    }

    #[tokio::test]
    async fn the_window_bounds_requests_in_flight() {
        let w = std::sync::Arc::new(Window::new(2));
        let a = w.acquire().await;
        let _b = w.acquire().await;
        let w2 = w.clone();
        let third = tokio::spawn(async move {
            let _c = w2.acquire().await;
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!third.is_finished());
        drop(a);
        tokio::time::timeout(Duration::from_secs(5), third)
            .await
            .unwrap()
            .unwrap();
    }

    /// Real blocks, as nodes return them.
    #[cfg(feature = "verify")]
    #[test]
    fn receipts_of_real_blocks_match_their_headers() {
        #[derive(Deserialize)]
        struct Block {
            header: JsonHeader,
            receipts: Vec<JsonReceipt>,
        }
        macro_rules! block {
            ($name:literal) => {
                (
                    $name,
                    include_str!(concat!("../tests/fixtures/receipts_", $name, ".json")),
                )
            };
        }
        for (name, json) in [
            block!("base_now"),
            block!("base_before_canyon"),
            block!("op_now"),
            block!("op_after_canyon"),
            block!("op_before_canyon"),
            block!("arbitrum"),
        ] {
            let block: Block = serde_json::from_str(json).unwrap();
            let mut receipts: Vec<BlockReceipt> = block
                .receipts
                .into_iter()
                .map(|r| r.try_into().unwrap())
                .collect();
            let root = block.header.receipts_root;
            assert_eq!(crate::verify::receipts_root(&receipts), root, "{name}");

            // Every part of a deposit that is hashed matters.
            let deposit = receipts.iter().position(|r| r.tx_type == 0x7e);
            assert_eq!(deposit.is_some(), name != "arbitrum", "{name}");
            if let Some(i) = deposit {
                let canyon = receipts[i].deposit_receipt_version.is_some();
                assert_eq!(canyon, !name.ends_with("before_canyon"), "{name}");
                receipts[i].deposit_nonce = receipts[i].deposit_nonce.map(|n| n + 1);
                let differs = crate::verify::receipts_root(&receipts) != root;
                assert_eq!(differs, canyon, "{name}");
            }
        }
    }

    #[test]
    fn classifies_provider_errors() {
        assert_eq!(
            classify(-32005, "query returned more than 10000 results"),
            RpcError::TooManyResults("query returned more than 10000 results".into())
        );
        assert!(matches!(
            classify(-32000, "block range is too wide"),
            RpcError::TooManyResults(_)
        ));
        assert_eq!(classify(-32000, "Too Many Requests"), RpcError::RateLimited);
        assert_eq!(classify(429, ""), RpcError::RateLimited);
        assert!(matches!(
            classify(-32601, "method not found"),
            RpcError::Server { .. }
        ));
    }

    #[test]
    fn redacts_keys() {
        assert_eq!(
            redact("https://eth.example.com/v2/SECRET"),
            "https://eth.example.com/…"
        );
        assert_eq!(redact("http://localhost:8545"), "http://localhost:8545");
    }
}
