//! An in-memory chain implementing [`Rpc`], for testing ChainLite and the code built on it
//! without a node: mine blocks with logs, trigger reorgs, inject RPC failures.
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")] async fn main() -> chainlite::Result<()> {
//! use chainlite::{ChainLite, U256, address, mock::{MockChain, MockLog}};
//! let chain = MockChain::new(1);
//! let token = address!("0x00000000000000000000000000000000000000aa");
//! let alice = address!("0x00000000000000000000000000000000000000a1");
//! chain.mine(vec![MockLog::erc20_transfer(token, alice, alice, U256::from(1))]);
//!
//! let dir = tempfile::tempdir().unwrap();
//! let db = ChainLite::open(dir.path().join("t.db"))
//!     .rpc_client(chain.clone())
//!     .watch(token, ["event Transfer(address indexed from, address indexed to, uint256 value)"])
//!     .from_block(0)
//!     .start()
//!     .await?;
//! db.wait_for_block(chain.head()).await?;
//! assert_eq!(db.events("Transfer").where_eq("to", alice).count()?, 1);
//! # Ok(()) }
//! ```

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};

use crate::error::RpcError;
use crate::rpc::{BlockSelector, BlockTag, BoxFuture, LogFilter, Rpc};
use crate::types::{BlockHeader, RawLog};

/// A log to put into a mined block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockLog {
    /// Emitting contract.
    pub address: Address,
    /// Topics.
    pub topics: Vec<B256>,
    /// Data.
    pub data: Bytes,
}

impl MockLog {
    /// A log with arbitrary topics and data.
    pub fn new(address: Address, topics: Vec<B256>, data: impl Into<Bytes>) -> Self {
        Self {
            address,
            topics,
            data: data.into(),
        }
    }

    /// An ERC-20 `Transfer(address indexed from, address indexed to, uint256 value)`.
    pub fn erc20_transfer(token: Address, from: Address, to: Address, value: U256) -> Self {
        let sel = keccak256("Transfer(address,address,uint256)");
        Self::new(
            token,
            vec![sel, from.into_word(), to.into_word()],
            value.to_be_bytes::<32>().to_vec(),
        )
    }
}

#[derive(Debug, Clone)]
struct MockBlock {
    header: BlockHeader,
    logs: Vec<MockLog>,
}

#[derive(Debug)]
struct State {
    chain_id: u64,
    blocks: Vec<MockBlock>,
    fork: u64,
    finalized_depth: Option<u64>,
    max_range: Option<u64>,
    max_logs: Option<usize>,
    fail_every: Option<u64>,
    calls: u64,
    latency: Duration,
}

/// An in-memory chain. Cloning gives another handle to the same chain.
#[derive(Debug, Clone)]
pub struct MockChain {
    state: Arc<Mutex<State>>,
}

impl MockChain {
    /// A chain with only the genesis block (number 0).
    pub fn new(chain_id: u64) -> Self {
        let chain = Self {
            state: Arc::new(Mutex::new(State {
                chain_id,
                blocks: Vec::new(),
                fork: 0,
                finalized_depth: Some(32),
                max_range: None,
                max_logs: None,
                fail_every: None,
                calls: 0,
                latency: Duration::ZERO,
            })),
        };
        chain.mine(Vec::new());
        chain
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Number of the head block.
    pub fn head(&self) -> u64 {
        self.lock().blocks.len() as u64 - 1
    }

    /// Mines a block with these logs; returns its number.
    pub fn mine(&self, logs: Vec<MockLog>) -> u64 {
        let mut s = self.lock();
        let number = s.blocks.len() as u64;
        let parent_hash = s.blocks.last().map(|b| b.header.hash).unwrap_or_default();
        let mut seed = Vec::with_capacity(48);
        seed.extend_from_slice(&number.to_be_bytes());
        seed.extend_from_slice(&s.fork.to_be_bytes());
        seed.extend_from_slice(parent_hash.as_slice());
        let header = BlockHeader {
            number,
            hash: keccak256(&seed),
            parent_hash,
            timestamp: 1_700_000_000 + number * 12,
        };
        s.blocks.push(MockBlock { header, logs });
        number
    }

    /// Mines `n` empty blocks.
    pub fn mine_empty(&self, n: u64) {
        for _ in 0..n {
            self.mine(Vec::new());
        }
    }

    /// Drops the latest `depth` blocks. Blocks mined afterwards get different hashes, as on a
    /// real fork.
    pub fn reorg(&self, depth: u64) {
        let mut s = self.lock();
        let keep = s.blocks.len().saturating_sub(depth as usize).max(1);
        s.blocks.truncate(keep);
        s.fork += 1;
    }

    /// Blocks behind the head reported as `finalized` (`None`: tag unsupported). Default 32.
    pub fn set_finalized_depth(&self, depth: Option<u64>) {
        self.lock().finalized_depth = depth;
    }

    /// `eth_getLogs` over more blocks than this fails with [`RpcError::TooManyResults`].
    pub fn set_max_range(&self, blocks: Option<u64>) {
        self.lock().max_range = blocks;
    }

    /// `eth_getLogs` returning more logs than this fails with [`RpcError::TooManyResults`].
    pub fn set_max_logs(&self, logs: Option<usize>) {
        self.lock().max_logs = logs;
    }

    /// Every `k`-th call fails (alternating transport errors and rate limits).
    pub fn set_fail_every(&self, k: Option<u64>) {
        self.lock().fail_every = k;
    }

    /// Delay added to every call.
    pub fn set_latency(&self, latency: Duration) {
        self.lock().latency = latency;
    }

    /// Number of RPC calls served so far.
    pub fn calls(&self) -> u64 {
        self.lock().calls
    }

    /// What a correct `eth_getLogs` returns, without fault injection.
    pub fn logs_direct(&self, filter: &LogFilter) -> Vec<RawLog> {
        let s = self.lock();
        let blocks: Vec<&MockBlock> = match filter.blocks {
            BlockSelector::Range { from, to } => s
                .blocks
                .iter()
                .filter(|b| b.header.number >= from && b.header.number <= to)
                .collect(),
            BlockSelector::Hash(h) => s.blocks.iter().filter(|b| b.header.hash == h).collect(),
        };
        let mut out = Vec::new();
        for b in blocks {
            for (i, l) in b.logs.iter().enumerate() {
                if !filter.matches(&l.address, &l.topics) {
                    continue;
                }
                let mut seed = b.header.hash.to_vec();
                seed.extend_from_slice(&(i as u64).to_be_bytes());
                out.push(RawLog {
                    address: l.address,
                    topics: l.topics.clone(),
                    data: l.data.clone(),
                    block_number: b.header.number,
                    block_hash: b.header.hash,
                    tx_hash: keccak256(&seed),
                    log_index: i as u64,
                    block_timestamp: None,
                    removed: false,
                });
            }
        }
        out
    }

    async fn enter(&self) -> Result<(), RpcError> {
        let (latency, fail) = {
            let mut s = self.lock();
            s.calls += 1;
            let fail = s
                .fail_every
                .filter(|k| *k > 0 && s.calls.is_multiple_of(*k))
                .map(|_| s.calls);
            (s.latency, fail)
        };
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }
        match fail {
            Some(n) if n % 2 == 0 => Err(RpcError::RateLimited),
            Some(_) => Err(RpcError::Transport("injected failure".into())),
            None => Ok(()),
        }
    }
}

impl Rpc for MockChain {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        Box::pin(async move {
            self.enter().await?;
            Ok(self.lock().chain_id)
        })
    }

    fn block_number(&self) -> BoxFuture<'_, Result<u64, RpcError>> {
        Box::pin(async move {
            self.enter().await?;
            Ok(self.head())
        })
    }

    fn header(&self, tag: BlockTag) -> BoxFuture<'_, Result<Option<BlockHeader>, RpcError>> {
        Box::pin(async move {
            self.enter().await?;
            let s = self.lock();
            let head = s.blocks.len() as u64 - 1;
            let n = match tag {
                BlockTag::Number(n) => n,
                BlockTag::Latest => head,
                BlockTag::Finalized => match s.finalized_depth {
                    Some(d) => head.saturating_sub(d),
                    None => {
                        return Err(RpcError::Server {
                            code: -32602,
                            message: "unknown block tag".into(),
                        });
                    }
                },
            };
            Ok(s.blocks.get(n as usize).map(|b| b.header))
        })
    }

    fn logs<'a>(&'a self, filter: &'a LogFilter) -> BoxFuture<'a, Result<Vec<RawLog>, RpcError>> {
        Box::pin(async move {
            self.enter().await?;
            let (max_range, max_logs, known) = {
                let s = self.lock();
                let known = match filter.blocks {
                    BlockSelector::Hash(h) => s.blocks.iter().any(|b| b.header.hash == h),
                    BlockSelector::Range { .. } => true,
                };
                (s.max_range, s.max_logs, known)
            };
            if !known {
                return Err(RpcError::Server {
                    code: -32000,
                    message: "unknown block".into(),
                });
            }
            if let (Some(max), BlockSelector::Range { from, to }) = (max_range, filter.blocks)
                && to.saturating_sub(from) + 1 > max
            {
                return Err(RpcError::TooManyResults(format!(
                    "block range is limited to {max}"
                )));
            }
            let logs = self.logs_direct(filter);
            if max_logs.is_some_and(|m| logs.len() > m) {
                return Err(RpcError::TooManyResults(
                    "query returned more than the limit".into(),
                ));
            }
            Ok(logs)
        })
    }
}
