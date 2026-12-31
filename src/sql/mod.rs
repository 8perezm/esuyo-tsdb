//! Phase 2a SQL engine: `sqlparser` planning, a column-slice executor
//! over in-memory and on-disk tables, `CREATE`/`DROP TABLE`, `INSERT`
//! (`VALUES` and `INSERT ... SELECT`) and `SELECT` with filtering,
//! grouping/aggregation, ordering, distinct and limits.
//!
//! ```no_run
//! use esuyo_tsdb::{Engine, QueryResult};
//!
//! # fn main() -> Result<(), esuyo_tsdb::Error> {
//! let engine = Engine::in_memory();
//! engine.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")?;
//! engine.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5)")?;
//! match engine.execute("SELECT sym, px FROM t")? {
//!     QueryResult::Rows(rs) => assert_eq!(rs.to_text_rows(), vec![vec![Some("AAPL".into()), Some("191.5".into())]]),
//!     QueryResult::Command { .. } => (),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! The [`Engine`] is `Send + Sync`: the catalog lock is held only to
//! clone a table handle, each table synchronizes separately, and every
//! query works on its own symbol-dictionary snapshot and `now()` value.
//! Unsupported SQL yields [`crate::Error::Unsupported`] (or a parse/type
//! error) rather than panicking.

pub use cancel::CancelToken;

#[cfg(any(test, feature = "fault-inject"))]
pub use catalog::{arm_snapshot_pause_for, release_snapshot_pause, snapshot_pause_reached};

pub use catalog::{SymSnapshot, TableHandle};

#[cfg(any(test, feature = "fault-inject"))]
pub use exec::{
    arm_delete_pause_after_journal_for, arm_delete_pause_for, arm_delete_using_pause_after,
    arm_insert_many_pause, arm_on_conflict_pause_after, arm_query_pause_for_token,
    arm_query_pause_next, arm_query_pause_next_for_engine, arm_query_pause_next_wait_for_seq,
    arm_truncate_pause_after, arm_update_from_pause_after, arm_update_pause_after_journal_for,
    arm_update_pause_for, bars_fastpath_hits, batch_fault_checkpoint_disarm,
    delete_fault_checkpoint_disarm, delete_pause_after_journal_reached, delete_pause_reached,
    delete_using_pause_reached, insert_many_pause_reached, on_conflict_pause_reached,
    query_pause_reached, release_delete_pause, release_delete_pause_after_journal,
    release_delete_using_pause, release_insert_many_pause, release_on_conflict_pause,
    release_query_pause, release_truncate_pause, release_update_from_pause, release_update_pause,
    release_update_pause_after_journal, reset_bars_fastpath_hits, set_bars_fastpath_enabled,
    set_batch_fault, set_delete_fault, set_update_fault, truncate_pause_reached,
    update_fault_checkpoint_disarm, update_from_pause_reached, update_pause_after_journal_reached,
    update_pause_reached,
};

pub use exec::{
    BATCH_FAULT_AFTER_LOG, BATCH_FAULT_BEFORE_LOG, DELETE_FAULT_AFTER_FLIPS,
    DELETE_FAULT_AFTER_JOURNAL, DELETE_FAULT_AFTER_LOG, DELETE_FAULT_AFTER_PUBLISH,
    DELETE_FAULT_AFTER_STAGING, DELETE_FAULT_BEFORE_APPLY_PUBLISH,
    DELETE_FAULT_BEFORE_JOURNAL_FSYNC, DELETE_FAULT_BEFORE_LOG, DELETE_FAULT_BETWEEN_FLIPS,
    UPDATE_FAULT_AFTER_FLIPS, UPDATE_FAULT_AFTER_JOURNAL, UPDATE_FAULT_AFTER_LOG,
    UPDATE_FAULT_AFTER_PUBLISH, UPDATE_FAULT_AFTER_STAGING, UPDATE_FAULT_BEFORE_APPLY_PUBLISH,
    UPDATE_FAULT_BEFORE_JOURNAL_FSYNC, UPDATE_FAULT_BEFORE_LOG, UPDATE_FAULT_BETWEEN_FLIPS,
};

pub use pg_compat::{Prepared, ResultColumnDesc};

#[cfg(any(test, feature = "fault-inject"))]
pub use tx::set_tx_fault;

pub use tx::{
    TxOutcome, TX_FAULT_AFTER_CHUNK_LAND, TX_FAULT_AFTER_COMMIT_VERIFY,
    TX_FAULT_AFTER_PUBLISH_MOVES, TX_FAULT_MID_MERGE_COLUMN, TX_FAULT_MID_PUBLISH,
    TX_FAULT_MID_SEGMENT_RENAME,
};

pub use value::{ExecStats, QueryResult, ResultColumn, ResultSet, SqlType, Value};

use std::collections::BTreeMap;

use std::path::Path;

use std::sync::{Arc, RwLock};

use sqlparser::dialect::GenericDialect;

use sqlparser::parser::Parser;

use crate::database::Database;

use crate::error::{Error, Result};

use catalog::{Backend, MemSymbols};

// ---------------------------------------------------------------------------
// Internal-scan Raft read-gate bypass
// ---------------------------------------------------------------------------
//
// PRIMARY KEY index rebuilds scan local applied state from inside
// Raft state-machine apply (post-publish). Routing that scan
// through the linearizable-leader-read gate would deadlock: the
// gate's ReadIndex confirmation waits for the SM to apply up to
// the read index, but the SM is blocked in the scan. Internal
// rebuild scans therefore run with the gate skipped (thread-local
// counter); linearizability is irrelevant — the scan reads this
// node's applied tree by design. Client SELECTs always take the
// gate.

thread_local! {
    static RAFT_READ_GATE_SKIP: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

// Test-only: make the next statement on this thread panic at entry,
// so a one-shot session pin can be exercised on the unwind path
// (#201). Thread-local (not global) so parallel tests cannot consume
// each other's injection; consumed before any statement-entry TLS is
// installed, so the injection itself leaks no TLS state.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static STATEMENT_PANIC_ONCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
pub(crate) mod array_value;

pub(crate) mod cancel;

pub(crate) mod catalog;

pub mod catalog_meta;

pub(crate) mod compensated;

pub(crate) mod constraints;

pub(crate) mod exec;

pub(crate) mod explain_json;

pub(crate) mod explicit_tx;

pub(crate) mod expr;

pub(crate) mod ext_agg;

pub(crate) mod financial;

pub(crate) mod indexes;

pub(crate) mod json_agg;

pub(crate) mod json_value;

pub(crate) mod keyed;

pub(crate) mod locks;

pub(crate) mod matview;

pub(crate) mod mem_budget;

pub(crate) mod notify;

pub(crate) mod pg_catalog_schema;

pub mod pg_compat;

pub(crate) mod pg_funcs;

pub(crate) mod pivot;

pub(crate) mod plan;

pub(crate) mod query_shapes;

pub(crate) mod report_funcs;

pub mod roles;

pub(crate) mod scalar_extra;

pub(crate) mod seq_functions;

pub(crate) mod sequences;

pub(crate) mod session_guc;

pub mod sessions;

pub(crate) mod stmt_context;

#[cfg(feature = "server")]
pub(crate) mod subscription;

pub(crate) mod table_decorations;

pub(crate) mod to_char_temporal;

pub(crate) mod ts_syntax;

pub(crate) mod tvf;

pub(crate) mod tx;

pub(crate) mod tz;

pub(crate) mod udf;

mod engine;
mod engine_dispatch;
mod engine_execute;
mod engine_indexes;
mod engine_replication;
mod engine_tier;
mod engine_views;
pub mod value;
#[cfg(any(test, feature = "fault-inject"))]
use self::engine::consume_stale_handle_once;
#[cfg(any(test, feature = "fault-inject"))]
use self::engine::consume_statement_panic_once;
pub(crate) use self::engine::raft_read_gate_skip_active;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::engine::set_stale_handle_once;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::engine::set_statement_panic_once;
pub(crate) use self::engine::with_raft_read_gate_skipped;
pub use self::engine::Engine;
pub use self::engine::EngineOptions;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::engine_execute::matview_auto_refresh_failure_count;
