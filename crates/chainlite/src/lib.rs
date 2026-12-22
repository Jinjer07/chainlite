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
//! ## New blocks over WebSocket
//!
//! With the `ws` feature, [`Builder::ws`] subscribes to new heads and syncs as soon as a
//! block is announced instead of polling (requires the feature).
//!
//! ## Verification
//!
//! With the `verify` feature every block is checked against headers from a trusted node,
//! e.g. a local Helios light client; see [`Builder::verify`] (requires the feature).

//!
//! With the `parquet` feature, `Query::write_parquet` and `AggregateQuery::write_parquet`
//! export to files for DuckDB, pandas and the like.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod abi;
mod aggregate;
mod builder;
mod error;
#[cfg(feature = "parquet")]
mod export;
#[cfg(feature = "ws")]
mod heads;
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
pub use aggregate::{Aggregate, AggregateQuery, AggregateRow, Period};
pub use builder::{Builder, ChainLite, Subscription, TypedSubscription};
pub use error::{Error, Result, RpcError};
pub use query::{Query, TypedQuery};
pub use store::{Backfill, CompactMode, CompactReport, Stats};
pub use types::{
    BlockHeader, BlockReceipt, Event, Finality, Notification, RawLog, ReceiptLog, Status,
    SyncStatus, Typed, TypedEvent,
};

#[doc(hidden)]
pub use types::{value_json, value_text};

pub use alloy_dyn_abi::DynSolValue;
/// Re-export of [`alloy_sol_types`], used by [`sol!`].
pub use alloy_sol_types as sol_types;

/// Declares Solidity events as Rust types, for [`Builder::watch_event`] and
/// [`ChainLite::events_of`]: alloy's [`sol!`](alloy_sol_types::sol) with the ABI
/// description ChainLite needs (`#[sol(abi)]`) and no extra dependency.
///
/// ```
/// chainlite::sol! {
///     event Transfer(address indexed from, address indexed to, uint256 value);
/// }
/// ```
#[macro_export]
macro_rules! sol {
    ($($item:tt)*) => {
        $crate::sol_types::sol! {
            #![sol(alloy_sol_types = $crate::sol_types, abi, all_derives)]
            $($item)*
        }
    };
}
pub use alloy_primitives::{self as primitives, Address, B256, Bytes, I256, U256, address, b256};
