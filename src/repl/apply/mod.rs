//! Positional apply of ordered log records to an [`crate::Engine`].
//!
//! Apply is idempotent and positional: an `Append` at `start_row` appends
//! only the rows beyond what the partition already holds, skips entirely
//! when fully overlapping, and fails with [`crate::Error::LogGap`] when
//! `start_row` is ahead of the store (a gap is never guessed across).

// --- Lock order (must never be inverted) ------------------------------
// `delete_guard -> commit_guard -> seal_publish_guard ->
//  publish_write_gate -> table.writers`.
//
// Apply runs under the transport serialization (manual:
// `repl_write_lock`; Raft: the state machine's serial apply) and
// waits for in-flight background seal/vacuum publishes at the top of
// `apply_log_record_inner_impl` BEFORE taking any table publish
// guard. A background publish takes `commit_guard`, then
// `seal_publish_guard`, `publish_write_gate` and `writers`; it never
// takes the replication write lock or transport write gate, so
// waiting here cannot deadlock. `prevalidate_batch_layouts` only
// reads partition descriptors under that same serialization.
// ----------------------------------------------------------------------

use std::collections::{HashMap, HashSet};

use std::ops::Range;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use std::sync::Arc;

use super::record::{
    row_count_of, slice_columns_tail, DeletePartitionCommit, LogRecord, RecordKind, TxDmlCommit,
    UpdatePartitionCommit,
};

use super::state::Role;

use crate::attributes::PartedIndex;

use crate::error::{Error, Result};

use crate::partition::Partition;

use crate::sql::catalog::{Backend, MemColumn, TableHandle};

use crate::types::{
    ColumnData, ColumnSlice, ColumnType, Date, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL,
    SHORT_NULL, SYMBOL_NULL,
};

thread_local! {
    static REPLAY_VERIFY_CACHE: std::cell::RefCell<
        Option<HashMap<(usize, Date), ReplayVerifyEntry>>,
    > = const { std::cell::RefCell::new(None) };
}

// One-shot sleep inside the scoped checkpoint's fsync loop
// (#382 step 2 exit hook): simulates a slow device during the
// checkpoint file/dir syncs so tests can prove a waiting seal
// publish is no longer held behind them.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static CHECKPOINT_SYNC_DELAY_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Set when the checkpoint-sync delay hook above is entered (#564):
/// lets a test wait for the EVENT (checkpoint parked in its fsync
/// loop) instead of guessing with a fixed sleep.
#[cfg(any(test, feature = "fault-inject"))]
static CHECKPOINT_SYNC_DELAY_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
mod apply_core;
mod checkpoint;
mod core;
#[cfg(test)]
mod tests;
mod tx_dml;
mod update_proof;
mod wal_heal;
use self::core::append_columns_same_shape;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_overlap_verify_pause;
pub(crate) use self::core::auto_seal_vacuum_risk;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::checkpoint_sync_delay_hook;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::checkpoint_sync_delay_reached;
pub(crate) use self::core::collect_apply_barrier_targets;
use self::core::collect_delete_marker_txids;
use self::core::collect_insert_targets;
use self::core::concat_append_columns;
use self::core::epoch_marker_fault_armed;
#[cfg(test)]
#[cfg(test)]
use self::core::fold_proven_rows;
use self::core::fold_proven_rows_inner;
use self::core::mem_cell_key;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::overlap_verify_pause_after_probe;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::core::overlap_verify_pause_after_probe;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::overlap_verify_pause_reached;
use self::core::overlay_commit_after_seq;
#[cfg(test)]
use self::core::overlay_commits_txid;
pub(crate) use self::core::overlay_publish_risk;
use self::core::record_has_bg_publish;
use self::core::record_has_sync_publish;
use self::core::record_row_keys;
pub(crate) use self::core::record_table_names;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::release_overlap_verify_pause;
pub(crate) use self::core::removed_table_name;
use self::core::removes_a_table_name;
use self::core::replay_append_only;
use self::core::replay_cache_key;
use self::core::replay_physical_count;
use self::core::replay_verify_clear_all;
use self::core::replay_verify_enabled;
use self::core::replay_verify_invalidate;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::run_checkpoint_pause_hook;
use self::core::schema_epoch_updates;
pub(crate) use self::core::seal_rewrite_risk;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::set_checkpoint_pause_hook;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::set_checkpoint_sync_delay_ms;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::set_epoch_marker_fault;
use self::core::slice_cell_key;
pub(crate) use self::core::sync_filesystem;
pub(crate) use self::core::table_lifecycle_known;
use self::core::ts_lower_bound;
use self::core::update_commit_superseded_by_publish;
use self::core::vacuum_chain_content_ok;
use self::core::wal_layout_explains;
use self::core::wal_seal_body_pin;
use self::core::wal_vacuum_chain_explains;
use self::core::CellKey;
use self::core::CheckpointInFlightGuard;
use self::core::PipelineTicketGuard;
use self::core::PublishGroup;
use self::core::PublishTarget;
use self::core::ReplayVerifyEntry;
use self::core::ReplayVerifyGuard;
