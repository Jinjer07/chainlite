//! Error types.

/// Result alias used across the crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Every error ChainLite can return to the user.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The underlying redb file failed (I/O, corruption, lock held by another process...).
    #[error("storage error: {0}")]
    Storage(String),

    /// The file was written by an incompatible version of ChainLite.
    #[error(
        "database format version {found} is not supported (this build uses {expected}); \
         delete the file and resync"
    )]
    UnsupportedFormat {
        /// Version stored in the file.
        found: u64,
        /// Version this build understands.
        expected: u64,
    },

    /// The file was built for another network.
    #[error("database belongs to chain id {stored}, but the RPC reports chain id {rpc}")]
    ChainMismatch {
        /// Chain id stored in the file.
        stored: u64,
        /// Chain id reported by the RPC.
        rpc: u64,
    },

    /// The configuration no longer watches events this file holds (a contract or event was
    /// left out, or its signature changed). Watch them again, or call
    /// [`Builder::drop_unwatched`](crate::Builder::drop_unwatched) to delete their events.
    #[error(
        "the file holds events that are no longer watched: {}; watch them again, or allow \
         deleting their events (Builder::drop_unwatched, CLI --drop-unwatched)",
        .0.join(", ")
    )]
    Unwatched(Vec<String>),

    /// An event signature could not be parsed.
    #[error("invalid event signature `{signature}`: {reason}")]
    InvalidSignature {
        /// The signature as given.
        signature: String,
        /// Parser message.
        reason: String,
    },

    /// The queried event is not watched by this database.
    #[error("unknown event `{0}`: it is not watched by this database")]
    UnknownEvent(String),

    /// The queried field does not exist on the event.
    #[error("event `{event}` has no field `{field}`")]
    UnknownField {
        /// Event name.
        event: String,
        /// Field name.
        field: String,
    },

    /// A value passed to a query could not be interpreted.
    #[error("invalid query value: {0}")]
    InvalidValue(String),

    /// The builder was misconfigured.
    #[error("configuration error: {0}")]
    Config(String),

    /// The RPC provider failed.
    #[error("RPC error: {0}")]
    Rpc(#[from] RpcError),

    /// The RPC returned data that contradicts itself (e.g. a reorg happened mid-request).
    #[error("inconsistent RPC data: {0}")]
    Inconsistent(String),

    /// A chain reorganisation went deeper than the block history kept in the file.
    #[error(
        "reorg deeper than the stored block history (oldest stored block {0}); resync required"
    )]
    DeepReorg(u64),

    /// The database file is open elsewhere, in this or another process.
    #[error(
        "the database is open elsewhere: only one process at a time can use a file; stop the \
         sync that runs on it, or drop the other handle"
    )]
    InUse,

    /// Data from the RPC did not match the trusted block header (`verify` feature). Nothing
    /// of this block was stored; the sync retries it.
    #[error("verification failed at block {block}: {reason}")]
    Verification {
        /// Block number.
        block: u64,
        /// What did not match.
        reason: String,
    },

    /// A stored event could not be decoded as the requested [`sol!`](crate::sol) type.
    #[error("cannot decode event: {0}")]
    Decode(String),

    /// A Parquet file could not be written (`parquet` feature).
    #[error("export failed: {0}")]
    Export(String),

    /// The background synchroniser has stopped.
    #[error("synchronisation stopped")]
    Stopped,
}

/// Errors produced by an [`Rpc`](crate::rpc::Rpc) implementation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RpcError {
    /// The provider refused the request because the block range or the response is too big.
    /// The synchroniser reacts by halving the range.
    #[error("block range too wide or response too large: {0}")]
    TooManyResults(String),
    /// HTTP 429 or a provider-specific rate-limit error. Retried with backoff.
    #[error("rate limited")]
    RateLimited,
    /// Network failure, timeout, HTTP 5xx. Retried with backoff.
    #[error("transport error: {0}")]
    Transport(String),
    /// A JSON-RPC error that is not retried.
    #[error("JSON-RPC error {code}: {message}")]
    Server {
        /// JSON-RPC error code.
        code: i64,
        /// Error message.
        message: String,
    },
    /// The response could not be parsed.
    #[error("invalid response: {0}")]
    InvalidResponse(String),
}

impl RpcError {
    /// Whether retrying the same request later may succeed.
    pub fn is_transient(&self) -> bool {
        matches!(self, RpcError::RateLimited | RpcError::Transport(_))
    }
}

macro_rules! storage_from {
    ($($t:ty),*) => {$(
        impl From<$t> for Error {
            fn from(e: $t) -> Self { Error::Storage(e.to_string()) }
        }
    )*};
}
storage_from!(
    redb::Error,
    redb::DatabaseError,
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError,
    postcard::Error
);
