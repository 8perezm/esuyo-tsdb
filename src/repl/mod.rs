//! Phase 5a replication: write-ahead log, ordered apply, snapshots and
//! the follower/leader transport. See <https://tsdb.esuyo.com/docs/run/replication/>.

pub mod apply;
pub mod boot_seed;
pub mod log;
mod log_index;
pub mod record;
pub mod state;

#[cfg(feature = "server")]
pub mod net;
#[cfg(feature = "server")]
pub mod raft;
pub mod snapshot;

pub use log::{Wal, WalConfig, WalSync};
pub use record::{
    DeletePartitionCommit, DeletePartitionMeta, LogRecord, RecordKind, UpdateColumnPatch,
    UpdatePartitionCommit,
};
pub use state::{
    AckMode, RaftStatusInfo, ReplConfig, ReplMode, ReplState, Role, DEFAULT_WAL_RETAIN_BYTES,
};
