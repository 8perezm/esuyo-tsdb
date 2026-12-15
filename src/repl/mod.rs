//! Phase 5a replication: write-ahead log, ordered apply, snapshots and
//! the follower/leader transport. See `docs/REPLICATION.md`.

pub mod apply;
pub mod log;
pub mod record;
pub mod state;

#[cfg(feature = "server")]
pub mod net;
#[cfg(feature = "server")]
pub mod raft;
#[cfg(feature = "server")]
pub mod snapshot;

pub use log::{Wal, WalConfig, WalSync};
pub use record::{
    DeletePartitionCommit, DeletePartitionMeta, LogRecord, RecordKind, UpdateColumnPatch,
    UpdatePartitionCommit,
};
pub use state::{AckMode, RaftStatusInfo, ReplConfig, ReplMode, ReplState, Role};
