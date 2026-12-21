//! The RPC abstraction and the default JSON-RPC-over-HTTP client.
//!
//! The synchroniser only needs four calls, described by the [`Rpc`] trait. The default
//! implementation is [`HttpRpc`]; [`MockChain`](crate::mock::MockChain) is an in-memory one
//! for tests. You can plug your own transport with
//! [`Builder::rpc_client`](crate::Builder::rpc_client).

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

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
#[derive(Debug)]
pub struct HttpRpc {
    urls: Vec<String>,
    client: reqwest::Client,
    current: AtomicUsize,
    next_id: AtomicU64,
    max_retries: u32,
    base_delay: Duration,
}

impl HttpRpc {
    /// Creates a client. On failure of one URL the next one is tried.
    pub fn new(urls: Vec<String>) -> Result<Self> {
        if urls.is_empty() {
            return Err(Error::Config("at least one RPC URL is required".into()));
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| Error::Config(format!("cannot build HTTP client: {e}")))?;
        Ok(Self {
            urls,
            client,
            current: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            max_retries: 8,
            base_delay: Duration::from_millis(250),
        })
    }

    /// Sets how many times a transient failure is retried before giving up (default 8).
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
        loop {
            let idx = self.current.load(Ordering::Relaxed) % self.urls.len();
            match self.call_once(&self.urls[idx], method, &params).await {
                Ok(v) => {
                    return serde_json::from_value(v)
                        .map_err(|e| RpcError::InvalidResponse(e.to_string()));
                }
                Err(e) if e.is_transient() && attempt < self.max_retries => {
                    attempt += 1;
                    if self.urls.len() > 1 {
                        self.current.fetch_add(1, Ordering::Relaxed);
                    }
                    warn!(method, error = %e, attempt, "RPC call failed, retrying");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(10));
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn call_once(&self, url: &str, method: &str, params: &Value) -> Result<Value, RpcError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        debug!(method, url = %redact(url), "RPC request");
        let resp = self
            .client
            .post(url)
            .json(&body)
            .send()
            .await
            .map_err(|e| RpcError::Transport(e.without_url().to_string()))?;
        let status = resp.status();
        if status.as_u16() == 429 {
            return Err(RpcError::RateLimited);
        }
        let text = resp
            .text()
            .await
            .map_err(|e| RpcError::Transport(e.without_url().to_string()))?;
        if status.is_server_error() {
            return Err(RpcError::Transport(format!("HTTP {status}")));
        }
        if !status.is_success() {
            return Err(classify(i64::from(status.as_u16()), &text));
        }
        let v: Value =
            serde_json::from_str(&text).map_err(|e| RpcError::InvalidResponse(e.to_string()))?;
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default();
            return Err(classify(code, msg));
        }
        v.get("result")
            .cloned()
            .ok_or_else(|| RpcError::InvalidResponse("missing `result`".into()))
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
            tx_type: r.tx_type.map_or(0, |t| t.to::<u8>()),
            success: status == U64::from(1),
            cumulative_gas_used: r.cumulative_gas_used.to(),
            logs_bloom: r.logs_bloom,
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
