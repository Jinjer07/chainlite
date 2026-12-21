//! # ChainLite
//!
//! **Blockchain data inside your Rust app: one line in `Cargo.toml`, no server.**
//!
//! ChainLite keeps the events of the contracts you care about in a single local file,
//! keeps that file up to date in the background, survives restarts and chain reorganisations,
//! and answers queries in milliseconds without touching the network.
//!
//! ```no_run
//! use chainlite::{ChainLite, Notification, address};
//!
//! # #[tokio::main] async fn main() -> chainlite::Result<()> {
//! let usdc = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
//! let me = address!("0x28C6c06298d514Db089934071355E5743bf21d60");
//!
//! let db = ChainLite::open("usdc.db")
//!     .rpc("https://eth.example-rpc.com")
//!     .watch(usdc, ["event Transfer(address indexed from, address indexed to, uint256 value)"])
//!     .from_block(21_000_000)
//!     .start()
//!     .await?;
//!
//! // Query what is already downloaded.
//! let incoming = db.events("Transfer").where_eq("to", me).all()?;
//! println!("{} incoming transfers", incoming.len());
//!
//! // React to new events.
//! let mut stream = db.subscribe("Transfer");
//! while let Some(n) = stream.next().await {
//!     match n {
//!         Notification::New(ev) => println!("{ev}"),
//!         Notification::Reverted(ev) => println!("reorged away: {ev}"),
//!     }
//! }
//! # Ok(()) }
//! ```
//!
//! ## How it works
//!
//! * **Backfill**: history is fetched with `eth_getLogs` over block ranges whose size adapts
//!   to the provider's limits.
//! * **Follow**: near the head, blocks are processed one by one; each block's `parent_hash`
//!   is checked against the stored chain. A mismatch triggers a rollback to the common
//!   ancestor and [`Notification::Reverted`] for every removed event.
//! * **Storage**: a single [redb](https://docs.rs/redb) file. Events, index entries and the
//!   cursor of each batch are committed in one transaction, so a crash never leaves
//!   duplicates or gaps.
//!
//! ## Status
//!
//! v0.1 trusts the RPC provider. Verification of logs against light-client-verified headers
//! (Helios, receipts root) is planned for v0.2.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod abi;
mod builder;
mod error;
pub mod mock;
mod query;
pub mod rpc;
mod store;
mod sync;
mod types;
#[cfg(feature = "verify")]
#[cfg_attr(docsrs, doc(cfg(feature = "verify")))]
pub mod verify;

pub use abi::FieldValue;
pub use builder::{Builder, ChainLite, Subscription};
pub use error::{Error, Result, RpcError};
pub use query::Query;
pub use store::{Backfill, CompactMode, CompactReport, Stats};
pub use types::{
    BlockHeader, BlockReceipt, Event, Finality, Notification, RawLog, ReceiptLog, Status,
    SyncStatus,
};

pub use alloy_dyn_abi::DynSolValue;
pub use alloy_primitives::{self as primitives, Address, B256, Bytes, I256, U256, address, b256};
