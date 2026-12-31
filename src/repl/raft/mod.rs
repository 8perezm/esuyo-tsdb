//! Phase 6 Raft consensus (Openraft 0.9.26) over the existing WAL and
//! TCP transport. See <https://tsdb.esuyo.com/docs/run/automatic-failover/> for the design.
//!
//! Mapping maintained throughout this module:
//! - Raft log index + 1 == WAL `seq` (Openraft indexes start at 0, WAL
//!   seqs start at 1; both are contiguous). Status reporting converts
//!   back to WAL-seq space so `commit_index`/`applied_seq` agree.
//! - Raft entry term (`LogId.leader_id.term`) == WAL record `term`.
//! - `applied_seq` mirrors the state machine's last-applied index; the
//!   column store only ever contains committed entries because the
//!   Openraft state machine applies nothing before `commit_index`.
//!
//! Entry/WAL encoding: `Normal(RaftData)` carries `[kind_byte][payload]`
//! (the existing `RecordKind` encoding); a whole statement is a single
//! `Batch` record exactly as in manual mode. `Blank` maps to `Noop`.
//! `Membership(m)` maps to `RecordKind::RaftMembership` (serde JSON of
//! the membership), a column-apply no-op.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use std::io::{Read, Write};

use std::ops::Bound;

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};

use std::time::{Duration, Instant};

use openraft::error::{
    CheckIsLeaderError, ClientWriteError, Fatal, RPCError, RaftError, RemoteError, StreamingError,
    Timeout as RaftTimeout, Unreachable,
};

use openraft::network::{Backoff, RPCOption, RPCTypes};

use openraft::storage::{RaftLogStorage, RaftStateMachine};

use openraft::{
    BasicNode, CommittedLeaderId, Config, EntryPayload, LogId, Membership, RaftLogReader,
    RaftNetwork, RaftNetworkFactory, RaftSnapshotBuilder, Snapshot, SnapshotMeta, SnapshotPolicy,
    StorageError, StoredMembership, Vote,
};

use super::snapshot::SnapshotReceiver;

use futures::FutureExt as _;

use super::log::Wal;

use super::net;

use super::record::{
    decode_payload, encode_payload, kind_byte_of, LogRecord, RecordKind, KIND_BATCH,
    KIND_DELETE_ABORT, KIND_NOOP, KIND_RAFT_MEMBERSHIP,
};

use super::state::{RaftStatusInfo, ReplState, Role};

use crate::error::{Error, Result};

use crate::types::Date;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = RaftData,
        R = u64,
        SnapshotData = FileSnapshotData,
);
mod core;
mod log_store;
mod network;
mod runtime;
mod sm;
mod snapshot;
mod startup;
#[cfg(test)]
mod tests;
pub(crate) use self::core::raft_profile_note_batch;
#[cfg(test)]
pub(crate) use self::core::raft_profile_record;
#[cfg(test)]
use self::core::raft_profile_stages;
pub use self::core::FaultControl;
pub use self::core::RaftConfig;
pub use self::core::RaftData;
pub use self::core::RaftEntry;
pub use self::core::RaftHandle;
pub(crate) use self::core::RaftProfileTimer;
pub use self::core::RaftReadMode;
pub(crate) use self::core::RAFT_PROFILE_BRIDGE_COLLECT;
pub(crate) use self::core::RAFT_PROFILE_BRIDGE_ISSUE_FF;
pub(crate) use self::core::RAFT_PROFILE_BRIDGE_REPLY_WAIT;
pub(crate) use self::core::RAFT_PROFILE_ENGINE_AWAIT_REPLY;
pub(crate) use self::core::RAFT_PROFILE_ENGINE_SUBMIT;
pub(crate) use self::core::RAFT_PROFILE_ENGINE_WAIT_APPLIED;
pub(crate) use self::core::RAFT_PROFILE_LEADER_FETCH;
pub(crate) use self::core::RAFT_PROFILE_LOG_APPEND_SYNCWAIT;
pub(crate) use self::core::RAFT_PROFILE_LOG_APPEND_TOTAL;
pub(crate) use self::core::RAFT_PROFILE_LOG_APPEND_WAL;
pub(crate) use self::core::RAFT_PROFILE_RPC_ROUNDTRIP;
pub(crate) use self::core::RAFT_PROFILE_RPC_SERIALIZE;
pub(crate) use self::core::RAFT_PROFILE_RPC_SERVER_HANDLE;
pub(crate) use self::core::RAFT_PROFILE_SM_APPLY;
#[cfg(test)]
use self::core::RAFT_PROFILE_STAGE_COUNT;
#[cfg(test)]
use self::core::RAFT_PROFILE_STAGE_NAMES;
use self::log_store::entry_to_record;
#[cfg(test)]
use self::log_store::estimated_entry_wire_len;
use self::log_store::io_subject;
use self::log_store::make_log_id;
use self::log_store::map_storage_err;
use self::log_store::purged_log_id_of;
#[cfg(test)]
use self::log_store::raw_frame_to_entry;
#[cfg(test)]
use self::log_store::record_to_entry;
use self::log_store::scan_membership;
pub use self::log_store::RaftLogReaderImpl;
pub use self::log_store::RaftLogStore;
use self::log_store::RaftMeta;
pub(crate) use self::log_store::RaftMetaFile;
#[cfg(test)]
#[cfg(test)]
use self::log_store::TEST_PERSIST_DELAY_MS;
#[cfg(test)]
#[cfg(test)]
use self::log_store::TEST_PERSIST_GATE;
#[cfg(test)]
#[cfg(test)]
use self::log_store::TEST_SAVE_COMMITTED_BLOCKING_SPAWNS;
#[cfg(test)]
use self::log_store::{test_persist_waves_for, test_persist_waves_reset};
#[cfg(test)]
use self::network::append_entries_too_large_hint;
pub use self::network::RaftNetworkFactoryImpl;
pub use self::network::RaftNetworkImpl;
#[cfg(test)]
use self::runtime::batch_stop_at;
use self::runtime::bridge_loop;
#[cfg(test)]
use self::runtime::combine_write_datas;
#[cfg(test)]
use self::runtime::fence_can_lift;
#[cfg(test)]
use self::runtime::fenced_may_vote;
#[cfg(test)]
use self::runtime::leader_quorum_fresh;
#[cfg(test)]
use self::runtime::leader_replication_stalled;
#[cfg(test)]
use self::runtime::raft_write_batch_quiet;
#[cfg(test)]
use self::runtime::raft_write_batch_window;
#[cfg(test)]
use self::runtime::stalled_peers;
use self::runtime::watcher_loop;
pub use self::runtime::PipelineBarrierGuard;
use self::runtime::PipelineInner;
pub use self::runtime::RaftRuntime;
use self::sm::settle_cooldown_retry_now;
use self::sm::snapshot_demand_needed;
use self::sm::snapshot_settle_cooldown_duration;
pub(crate) use self::sm::ApplyTracker;
pub use self::sm::RaftSM;
use self::sm::SnapshotRecvState;
use self::sm::SnapshotSettleCooldown;
use self::sm::SETTLE_COOLDOWN_RETRY_STEP;
use self::snapshot::cluster_tag_for_secret;
use self::snapshot::install_from_package_file;
use self::snapshot::install_snapshot_timeout_ms;
use self::snapshot::load_persisted_snapshot;
use self::snapshot::new_snapshot_build_flight;
use self::snapshot::package_cluster_tag_matches;
#[cfg(test)]
use self::snapshot::package_snapshot_file;
#[cfg(test)]
use self::snapshot::read_package_header;
#[cfg(test)]
use self::snapshot::sha256_hex_of_file;
use self::snapshot::snapshot_build_retry_backoff;
use self::snapshot::snapshot_chunk_bytes;
#[cfg(test)]
use self::snapshot::snapshot_last_log_id_for;
use self::snapshot::sweep_snapshot_packages;
use self::snapshot::sweep_superseded_snapshot_packages;
use self::snapshot::validate_package_file;
pub use self::snapshot::FileSnapshotData;
use self::snapshot::SnapshotBuildFlight;
pub use self::snapshot::SnapshotBuilderImpl;
use self::snapshot::SnapshotCache;
#[cfg(test)]
use self::snapshot::SnapshotPackagePin;
use self::snapshot::SNAPSHOT_CHUNK_VERSION;
use self::startup::abort_open_txs_on_leader;
#[cfg(test)]
use self::startup::downgrade_resumed_leader_vote;
use self::startup::raft_shutdown_settle_bound;
use self::startup::raft_snapshot_settle_bound;
#[cfg(test)]
use self::startup::reconcile_damaged_log_at_startup;
#[cfg(test)]
use self::startup::seed_backup_log_base;
use self::startup::settle_shutdown_bg_work;
pub use self::startup::start_raft_node;
