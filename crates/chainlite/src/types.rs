//! Public data types: events, notifications, finality and sync status.

use std::fmt;

use alloy_dyn_abi::DynSolValue;
use alloy_primitives::{Address, B256, Bloom, Bytes, I256, U256};
use alloy_sol_types::{JsonAbiExt, SolEvent};

use crate::error::{Error, Result};

/// Which blocks the synchroniser is allowed to index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Finality {
    /// Index every block as soon as it appears. Reorgs are possible and are handled
    /// (subscribers receive [`Notification::Reverted`]).
    #[default]
    Latest,
    /// Index a block once it has `n` blocks on top of it.
    Confirmations(u64),
    /// Index only blocks the node reports as finalized. Reorgs cannot happen.
    Finalized,
}

/// How settled an event is, computed from the chain head the synchroniser last saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// Not finalized yet; `confirmations` blocks are on top of it.
    Pending {
        /// Number of blocks mined on top of the event's block.
        confirmations: u64,
    },
    /// The block is finalized and can no longer be reorganised.
    Finalized,
}

impl Status {
    pub(crate) fn compute(block: u64, head: u64, finalized: Option<u64>) -> Self {
        match finalized {
            Some(f) if block <= f => Status::Finalized,
            _ => Status::Pending {
                confirmations: head.saturating_sub(block),
            },
        }
    }
}

/// A block header, as much of it as ChainLite needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlockHeader {
    /// Block number.
    pub number: u64,
    /// Block hash.
    pub hash: B256,
    /// Parent block hash.
    pub parent_hash: B256,
    /// Unix timestamp, seconds.
    pub timestamp: u64,
    /// Root of the receipts trie (zero if the source did not provide it).
    pub receipts_root: B256,
    /// Bloom filter over all logs of the block (empty if the source did not provide it).
    pub logs_bloom: Bloom,
}

impl BlockHeader {
    /// A header without `receipts_root` and `logs_bloom`.
    pub fn new(number: u64, hash: B256, parent_hash: B256, timestamp: u64) -> Self {
        Self {
            number,
            hash,
            parent_hash,
            timestamp,
            receipts_root: B256::ZERO,
            logs_bloom: Bloom::ZERO,
        }
    }

    /// Sets the fields used by verification.
    pub fn with_receipts(mut self, receipts_root: B256, logs_bloom: Bloom) -> Self {
        self.receipts_root = receipts_root;
        self.logs_bloom = logs_bloom;
        self
    }
}

/// A transaction receipt as returned by `eth_getBlockReceipts`, reduced to the fields that
/// make up the receipts trie. Used by the `verify` feature.
///
/// Networks may add fields, so construct it with `..Default::default()`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockReceipt {
    /// Transaction hash (not covered by the receipts root).
    pub tx_hash: B256,
    /// EIP-2718 transaction type (0 = legacy).
    pub tx_type: u8,
    /// `true` if the transaction succeeded.
    pub success: bool,
    /// Gas used by this and all previous transactions of the block.
    pub cumulative_gas_used: u64,
    /// Bloom filter of this receipt's logs.
    pub logs_bloom: Bloom,
    /// Logs in order.
    pub logs: Vec<ReceiptLog>,
    /// `depositNonce` of an OP Stack deposit (Base, Optimism; type `0x7e`).
    pub deposit_nonce: Option<u64>,
    /// `depositReceiptVersion` of an OP Stack deposit, since the Canyon upgrade.
    pub deposit_receipt_version: Option<u64>,
}

/// A log inside a [`BlockReceipt`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptLog {
    /// Emitting contract.
    pub address: Address,
    /// Topics.
    pub topics: Vec<B256>,
    /// Data.
    pub data: Bytes,
}

/// A raw log as returned by `eth_getLogs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawLog {
    /// Emitting contract.
    pub address: Address,
    /// Topics; `topics[0]` is the event selector.
    pub topics: Vec<B256>,
    /// Non-indexed data.
    pub data: Bytes,
    /// Block number.
    pub block_number: u64,
    /// Block hash.
    pub block_hash: B256,
    /// Transaction hash.
    pub tx_hash: B256,
    /// Index of the log within the block.
    pub log_index: u64,
    /// Block timestamp, when the provider includes it.
    pub block_timestamp: Option<u64>,
    /// `true` if the node marked the log as removed by a reorg.
    pub removed: bool,
}

impl RawLog {
    /// The block's time, if the provider sent it. Some send 0 for "unknown".
    pub(crate) fn time(&self) -> Option<u64> {
        self.block_timestamp
            .filter(|t| *t != 0 || self.block_number == 0)
    }
}

/// A decoded event stored in the database.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// Event name, e.g. `Transfer`.
    pub name: String,
    /// Contract that emitted it.
    pub address: Address,
    /// Block number.
    pub block_number: u64,
    /// Block hash.
    pub block_hash: B256,
    /// Block timestamp, when known.
    pub block_timestamp: Option<u64>,
    /// Transaction hash.
    pub tx_hash: B256,
    /// Index of the log within its block.
    pub log_index: u64,
    /// Decoded fields in declaration order.
    pub fields: Vec<(String, DynSolValue)>,
    /// Finality status at the moment the event was read.
    pub status: Status,
    /// The raw log topics (the first one is the event selector).
    pub topics: Vec<B256>,
    /// The raw, ABI-encoded non-indexed fields.
    pub data: Bytes,
}

impl Event {
    /// Decodes the raw log as the [`sol!`](crate::sol)-declared event `E`.
    pub fn decode<E: SolEvent>(&self) -> Result<E> {
        if self.topics.first() != Some(&E::SIGNATURE_HASH) {
            return Err(Error::Decode(format!(
                "log {:?} is not a {}",
                self.key(),
                E::SIGNATURE
            )));
        }
        E::decode_raw_log(self.topics.iter().copied(), &self.data)
            .map_err(|e| Error::Decode(format!("log {:?} as {}: {e}", self.key(), E::SIGNATURE)))
    }

    /// The event as a [`Typed`] value of the [`sol!`](crate::sol)-declared event `E`.
    pub fn typed<E: SolEvent>(&self) -> Result<Typed<E>> {
        Ok(Typed {
            data: self.decode()?,
            address: self.address,
            block_number: self.block_number,
            block_hash: self.block_hash,
            block_timestamp: self.block_timestamp,
            tx_hash: self.tx_hash,
            log_index: self.log_index,
            status: self.status,
        })
    }

    /// Field value by name.
    pub fn get(&self, field: &str) -> Option<&DynSolValue> {
        self.fields.iter().find(|(n, _)| n == field).map(|(_, v)| v)
    }

    /// Field value as an address (`address` fields).
    pub fn address_field(&self, field: &str) -> Option<Address> {
        self.get(field)?.as_address()
    }

    /// Field value as an unsigned integer (`uintN` fields).
    pub fn uint(&self, field: &str) -> Option<U256> {
        self.get(field)?.as_uint().map(|(v, _)| v)
    }

    /// Field value as a signed integer (`intN` fields).
    pub fn int(&self, field: &str) -> Option<I256> {
        self.get(field)?.as_int().map(|(v, _)| v)
    }

    /// `(block_number, log_index)` — the event's unique, ordered key.
    pub fn key(&self) -> (u64, u64) {
        (self.block_number, self.log_index)
    }
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}@{}:{} {} {{",
            self.name, self.block_number, self.log_index, self.address
        )?;
        for (i, (name, value)) in self.fields.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, " {name}: ")?;
            fmt_value(f, value)?;
        }
        write!(f, " }}")
    }
}

pub(crate) fn fmt_value(f: &mut impl fmt::Write, v: &DynSolValue) -> fmt::Result {
    match v {
        DynSolValue::Address(a) => write!(f, "{a}"),
        DynSolValue::Uint(u, _) => write!(f, "{u}"),
        DynSolValue::Int(i, _) => write!(f, "{i}"),
        DynSolValue::Bool(b) => write!(f, "{b}"),
        DynSolValue::FixedBytes(w, size) => write!(f, "{}", Bytes::copy_from_slice(&w[..*size])),
        DynSolValue::Bytes(b) => write!(f, "{}", Bytes::copy_from_slice(b)),
        DynSolValue::String(s) => write!(f, "{s:?}"),
        DynSolValue::Array(items) | DynSolValue::FixedArray(items) | DynSolValue::Tuple(items) => {
            write!(f, "[")?;
            for (i, it) in items.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                fmt_value(f, it)?;
            }
            write!(f, "]")
        }
        other => write!(f, "{other:?}"),
    }
}

/// What a [`Subscription`](crate::Subscription) yields.
#[derive(Debug, Clone, PartialEq)]
pub enum Notification<T = Event> {
    /// A new event was written to the database.
    New(T),
    /// A previously delivered event was removed because its block was reorganised away.
    Reverted(T),
}

impl<T> Notification<T> {
    /// The event inside, whatever the kind.
    pub fn event(&self) -> &T {
        match self {
            Notification::New(e) | Notification::Reverted(e) => e,
        }
    }

    /// Converts the event inside, keeping the kind.
    pub fn try_map<U, E>(
        self,
        f: impl FnOnce(T) -> std::result::Result<U, E>,
    ) -> std::result::Result<Notification<U>, E> {
        Ok(match self {
            Notification::New(e) => Notification::New(f(e)?),
            Notification::Reverted(e) => Notification::Reverted(f(e)?),
        })
    }
}

/// An event declared with [`sol!`](crate::sol), usable with [`Builder::watch_event`],
/// [`ChainLite::events_of`] and [`ChainLite::subscribe_to`].
///
/// [`Builder::watch_event`]: crate::Builder::watch_event
/// [`ChainLite::events_of`]: crate::ChainLite::events_of
/// [`ChainLite::subscribe_to`]: crate::ChainLite::subscribe_to
pub trait TypedEvent: SolEvent + JsonAbiExt<Abi = alloy_json_abi::Event> {
    /// The full Solidity declaration, with parameter names and `indexed` flags.
    fn declaration() -> String {
        Self::abi().full_signature()
    }
}

impl<E: SolEvent + JsonAbiExt<Abi = alloy_json_abi::Event>> TypedEvent for E {}

/// A stored event decoded as the [`sol!`](crate::sol)-declared type `E`, with where it
/// happened. Dereferences to `E`, so its fields read directly: `transfer.value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Typed<E> {
    /// The decoded event.
    pub data: E,
    /// Contract that emitted it.
    pub address: Address,
    /// Block number.
    pub block_number: u64,
    /// Block hash.
    pub block_hash: B256,
    /// Block timestamp, when known.
    pub block_timestamp: Option<u64>,
    /// Transaction hash.
    pub tx_hash: B256,
    /// Index of the log within its block.
    pub log_index: u64,
    /// Finality status at the moment the event was read.
    pub status: Status,
}

impl<E> Typed<E> {
    /// `(block_number, log_index)`: unique per chain, the order of events.
    pub fn key(&self) -> (u64, u64) {
        (self.block_number, self.log_index)
    }
}

impl<E> std::ops::Deref for Typed<E> {
    type Target = E;
    fn deref(&self) -> &E {
        &self.data
    }
}

/// Progress of the background synchroniser.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncStatus {
    /// Next block to be processed; everything below it is in the database.
    pub next_block: u64,
    /// Latest chain head seen.
    pub head: u64,
    /// Highest block allowed by the finality setting.
    pub target: u64,
    /// `true` when `next_block > target` and every stored event is fully indexed.
    pub synced: bool,
    /// Last error, cleared after the next successful step.
    pub last_error: Option<String>,
    /// `true` while the history of contracts added to an existing file is being downloaded.
    pub backfilling: bool,
    /// `true` while new blocks are announced by a WebSocket subscription (`ws` feature,
    /// [`Builder::ws`](crate::Builder)); otherwise the RPC is polled.
    pub subscribed: bool,
}

/// A decoded value as in the text form of an event.
/// For the command-line tool; not part of the stable API.
#[doc(hidden)]
pub fn value_text(v: &DynSolValue) -> String {
    let mut s = String::new();
    // Writing to a string does not fail.
    let _ = fmt_value(&mut s, v);
    s
}

/// A decoded value as JSON. Integers become strings: JSON readers round numbers above 2^53.
/// For the command-line tool; not part of the stable API.
#[doc(hidden)]
pub fn value_json(v: &DynSolValue) -> serde_json::Value {
    use DynSolValue as V;
    use serde_json::json;
    let hex = |b: &[u8]| json!(alloy_primitives::hex::encode_prefixed(b));
    match v {
        V::Bool(b) => json!(b),
        V::Array(a) | V::FixedArray(a) | V::Tuple(a) => a.iter().map(value_json).collect(),
        V::Address(a) => json!(a.to_string()),
        V::Uint(u, _) => json!(u.to_string()),
        V::Int(i, _) => json!(i.to_string()),
        V::String(s) => json!(s),
        V::FixedBytes(w, n) => hex(&w[..*n]),
        V::Bytes(b) => hex(b),
        V::Function(f) => json!(f.to_string()),
    }
}
