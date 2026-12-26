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
pub mod value;

pub use cancel::CancelToken;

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

/// Run `f` with the Raft leader-read gate skipped for SELECTs
/// executed on this thread (see module comment above).
pub(crate) fn with_raft_read_gate_skipped<R>(f: impl FnOnce() -> R) -> R {
    RAFT_READ_GATE_SKIP.with(|c| c.set(c.get() + 1));
    let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    RAFT_READ_GATE_SKIP.with(|c| c.set(c.get().saturating_sub(1)));
    match out {
        Ok(v) => v,
        Err(p) => std::panic::resume_unwind(p),
    }
}

pub(crate) fn raft_read_gate_skip_active() -> bool {
    RAFT_READ_GATE_SKIP.with(|c| c.get() > 0)
}
#[cfg(any(test, feature = "fault-inject"))]
pub use catalog::{arm_snapshot_pause_for, release_snapshot_pause, snapshot_pause_reached};
pub use catalog::{SymSnapshot, TableHandle};
#[cfg(any(test, feature = "fault-inject"))]
pub use exec::{
    arm_delete_pause_for, arm_query_pause_for_token, arm_query_pause_next,
    arm_query_pause_next_for_engine, arm_query_pause_next_wait_for_seq, arm_update_pause_for,
    bars_fastpath_hits, batch_fault_checkpoint_disarm, delete_fault_checkpoint_disarm,
    delete_pause_reached, query_pause_reached, release_delete_pause, release_query_pause,
    release_update_pause, reset_bars_fastpath_hits, set_bars_fastpath_enabled, set_batch_fault,
    set_delete_fault, set_update_fault, update_fault_checkpoint_disarm, update_pause_reached,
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

// Test-only: make the next statement fail once with the pre-write
// stale-handle `SchemaChanged` that a catalog swap can produce, so the
// engine's transparent re-resolution can be exercised deterministically.
// Thread-local (#488): a process-global flag let a parallel test on
// another thread steal the injection between the arming test's
// `set_stale_handle_once()` and its own next statement, surfacing a
// bogus `SchemaChanged("table \"t\" ...")` on the victim — the
// FULL-suite-only failure of
// `standalone_journal_unlink_resurrection_never_clobbers_later_commits`,
// whose explicit-transaction staging (excluded from the transparent
// retry) cannot absorb it. Same pattern as `STATEMENT_PANIC_ONCE`.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static STALE_HANDLE_ONCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Arm one stale-handle failure for the next `Engine::execute` on this
/// thread (test-only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_stale_handle_once() {
    STALE_HANDLE_ONCE.with(|c| c.set(true));
}

#[cfg(any(test, feature = "fault-inject"))]
fn consume_stale_handle_once() -> bool {
    STALE_HANDLE_ONCE.with(|c| {
        let armed = c.get();
        c.set(false);
        armed
    })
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

/// Arm one injected panic for the next statement on this thread.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_statement_panic_once() {
    STATEMENT_PANIC_ONCE.with(|c| c.set(true));
}

#[cfg(any(test, feature = "fault-inject"))]
fn consume_statement_panic_once() -> bool {
    STATEMENT_PANIC_ONCE.with(|c| {
        let armed = c.get();
        c.set(false);
        armed
    })
}

/// Options for an [`Engine`].
#[derive(Debug, Clone)]
pub struct EngineOptions {
    /// Use storage attributes (persisted `sorted` flag for binary-search
    /// timestamp narrowing and the grouped symbol index) in query
    /// execution. Attributes never change results, only speed; disabling
    /// them forces plain scans so tests can assert identical results
    /// with and without attributes.
    pub use_attributes: bool,
    /// Maximum number of disk partitions cached per table (partition
    /// handle + grouped indexes), LRU-evicted. `0` disables the cache.
    /// Default 1024 so a year of daily partitions (365) stays
    /// resident during full-history grouped queries instead of
    /// thrashing the LRU (Phase 7f E, Q3cold fixed-overhead hunt;
    /// the pre-7f default of 128 sat below one year of dailies).
    pub partition_cache_capacity: usize,
    /// Byte budget for the process-wide decoded-column cache used by
    /// compressed generations (COMPRESSION design §5.4). `0` disables
    /// retention (decodes still work). Default 512 MiB. Engine
    /// construction sets the process-global limit, so the last engine
    /// opened wins when several engines share a process.
    pub decoded_cache_bytes: usize,
    /// Replication state, when this engine is a replicated node.
    ///
    /// When present on a disk engine, opening replays the WAL after
    /// torn-append recovery; writes are logged before apply (leader) or
    /// rejected (replica). `None` keeps the pre-Phase-5 behaviour.
    pub replication: Option<std::sync::Arc<crate::repl::ReplState>>,
    /// Power-loss durability for a disk engine WITHOUT replication
    /// (embedded/library use): when `true` (the default), every
    /// successful autocommit write statement (and explicit
    /// `COMMIT`) fsyncs the symbol dictionary and column files
    /// before it returns, so an acknowledged write survives a
    /// power loss. Set `false` only when the caller syncs in
    /// batches itself via [`Engine::sync`] (or accepts loss on
    /// power failure). Ignored for in-memory engines and for
    /// replicated engines, where the WAL sync policy
    /// (`--wal-sync` / `WalSync`) already governs durability and
    /// no per-statement column fsync is added.
    pub sync_on_commit: bool,
    /// Auto-vacuum waste-ratio threshold (DELETE design D2): a
    /// partition is swept when tombstoned rows exceed this fraction
    /// of its physical rows. Auto-vacuum is OFF by default: the
    /// default ratio is 1.0, which no partition can exceed
    /// (deleted/physical <= 1), so the background sweep never
    /// rewrites a partition unasked — an unrequested ~2x disk
    /// rewrite after DELETEs, at open, and on a timer costs write
    /// amplification and INSERT latency that must be opted into.
    /// Opt in with a lower ratio (e.g. 0.2 via
    /// `ESUYO_VACUUM_MIN_RATIO` or this field) plus the bytes
    /// threshold below; explicit `VACUUM` is unaffected either way.
    pub vacuum_min_waste_ratio: f64,
    /// Auto-vacuum minimum reclaimable-bytes threshold (D2).
    /// Default 10 MiB (`ESUYO_VACUUM_MIN_BYTES`). Only consulted
    /// when auto-vacuum is opted in (ratio < 1.0).
    pub vacuum_min_waste_bytes: u64,
    /// Per-statement budget for bytes retained by materialising query
    /// shapes (sorts, high-cardinality GROUP BY, windows, joins, large
    /// results). `0` disables the guard. Default 1 GiB, overridable with
    /// `ESUYO_QUERY_MEMORY_LIMIT_BYTES` and, per wire session, with
    /// `SET esuyo_query_memory_limit`. Fast/streaming paths never charge.
    pub query_memory_limit_bytes: u64,
    /// Process-wide budget across all active statements' retained
    /// bytes. `0` disables the guard. Default 4 GiB, overridable with
    /// `ESUYO_TOTAL_MEMORY_LIMIT_BYTES`. Engine construction sets the
    /// process-global limit, so the last engine opened wins (the wire
    /// server also sets it from its own config).
    pub total_memory_limit_bytes: u64,
    /// Extra storage tiers (`(name, root)` pairs; hot is the data
    /// dir). Persisted in `<data-dir>/.tiers` at open; empty keeps
    /// any previously persisted tiers (a missing recorded root then
    /// refuses the open). Disk engines only.
    pub tiers: Vec<(String, std::path::PathBuf)>,
    /// Background/manual tier-move copy rate cap in bytes/sec
    /// (0 = unlimited). The policy mover always runs at this rate so
    /// concurrent INSERTs keep priority.
    pub tier_move_rate_bytes_per_sec: u64,
    /// Tier-policy background scan interval in seconds
    /// (`ESUYO_TIER_POLICY_SCAN_SECS`, default 30).
    pub tier_policy_scan_secs: u64,
}

impl Default for EngineOptions {
    fn default() -> Self {
        let ratio = std::env::var("ESUYO_VACUUM_MIN_RATIO")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0)
            // Default 1.0 = auto-vacuum opt-in only (see the field
            // docs): no partition's waste ratio can exceed it.
            .unwrap_or(1.0);
        let bytes = std::env::var("ESUYO_VACUUM_MIN_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(10 * 1024 * 1024);
        EngineOptions {
            use_attributes: true,
            partition_cache_capacity: 1024,
            decoded_cache_bytes: 512 * 1024 * 1024,
            replication: None,
            sync_on_commit: true,
            vacuum_min_waste_ratio: ratio,
            vacuum_min_waste_bytes: bytes,
            query_memory_limit_bytes: mem_budget::env_limit(mem_budget::QUERY_LIMIT_ENV)
                .unwrap_or_else(mem_budget::default_query_limit),
            total_memory_limit_bytes: mem_budget::env_limit(mem_budget::TOTAL_LIMIT_ENV)
                .unwrap_or_else(mem_budget::default_total_limit),
            tiers: Vec::new(),
            tier_move_rate_bytes_per_sec: 0,
            tier_policy_scan_secs: std::env::var("ESUYO_TIER_POLICY_SCAN_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30),
        }
    }
}

/// The SQL engine: a table catalog plus one storage backend
/// (in-memory tables, or on-disk tables under a Phase 1 [`Database`]
/// root). An engine never mixes the two.
///
/// `Engine` is `Send + Sync` and may be shared across threads.
pub struct Engine {
    catalog: RwLock<BTreeMap<String, Arc<TableHandle>>>,
    /// Named views (`CREATE VIEW`): normalized name -> defining query
    /// SQL text. Expanded at plan time (`plan::plan_table_factor`);
    /// persisted to `<root>/.views/<name>.sql` on disk engines and
    /// replicated via WAL kinds 27/28 (`repl::record`).
    views: RwLock<BTreeMap<String, String>>,
    /// User-defined SQL functions (`CREATE FUNCTION`): normalized
    /// name -> overloads (by argument types). Persisted to
    /// `<root>/.functions/<name>__<signature>.sql` on disk engines
    /// and replicated via WAL kinds 29/30 (`repl::record`); see
    /// `super::udf`.
    functions: RwLock<BTreeMap<String, Vec<udf::UserFunction>>>,
    /// Secondary indexes (`CREATE [UNIQUE] INDEX`): normalized name
    /// -> definition + lazy per-partition caches. Persisted to
    /// `<root>/.indexes/<name>.sql` on disk engines and replicated
    /// via WAL kinds 31/32 (`repl::record`); see `indexes`.
    indexes: RwLock<BTreeMap<String, Arc<indexes::SecondaryIndex>>>,
    backend: Backend,
    options: EngineOptions,
    /// Serializes leader log+apply per statement (and follower apply).
    /// Reentrant since #397 Step 1b: the manifest checkpoint writer
    /// samples applied/blocked state under this lock at capture and
    /// re-verify time, including from synchronous checkpoints that
    /// already hold it (apply paths) — nesting must not deadlock.
    repl_write_lock: std::sync::Arc<parking_lot::ReentrantMutex<()>>,
    /// Opens the WAL at most once (explicit `init_replication` or lazily).
    repl_init: std::sync::Once,
    /// Raft runtime (Phase 6), attached after engine creation by
    /// `repl::raft::start_raft_node`.
    #[cfg(feature = "server")]
    raft_runtime: RwLock<Option<std::sync::Arc<crate::repl::raft::RaftRuntime>>>,
    /// Statement/connection counters for the operability endpoint
    /// (see `crate::ops`); recorded by `execute_with_stats` and
    /// `execute_params_typed`, plus connection guards in the pg
    /// frontend accept loop.
    metrics: Arc<crate::ops::MetricsRegistry>,
    /// Open atomic-COPY transactions (design §5.2).
    pub(crate) tx_registry: std::sync::Mutex<tx::TxRegistry>,
    /// Serialises `tx_rebuild_blocked` compute+store so concurrent
    /// rebuilds cannot let a stale snapshot overwrite a newer one.
    pub(crate) tx_rebuild_lock: std::sync::Mutex<()>,
    /// Resolved-tx outcomes (design §5.3), pruned on take.
    pub(crate) tx_outcomes: std::sync::Mutex<tx::TxOutcomes>,
    /// Open chunked replicated DELETEs (DeleteBegin/Chunk staging;
    /// invisible until DeleteCommitMarker). Feeds the same blocked
    /// watermark as COPY transactions.
    pub(crate) delete_registry: std::sync::Mutex<tx::DeleteRegistry>,
    /// Write ban (atomic-COPY commit rollback failure): when a
    /// commit byte-move fails AND rolling touched partitions back
    /// to their allocated starts also fails, the physical state is
    /// uncertain — all writes are refused until restart (reads keep
    /// working) instead of risking further divergence.
    write_ban: std::sync::atomic::AtomicBool,
    write_ban_reason: std::sync::Mutex<Option<String>>,
    /// #472 durable-watermark fence: the first WAL seq startup
    /// replay skipped because its target partition is damaged
    /// (0 = none). While set, the durable applied/synced watermarks
    /// must never advance to/past it (see
    /// `replay_wal_skipping_damaged`); mirrored into the repl
    /// state's own fence, consulted only at the watermark/purge
    /// choke points. Mirrored
    /// durably in `<root>/.damaged-skip-fence` so a later boot (even
    /// after the partition is restored) replays the skipped record
    /// instead of treating it as applied.
    pub(crate) damaged_skip_floor: std::sync::atomic::AtomicU64,
    /// Leader-side serial sequence allocator (design §10): durable
    /// high-water marks live in `<root>/.seq`; blocks are handed out
    /// before rows are materialised and committed via `SeqAlloc` WAL
    /// records. Shared with WAL apply/replay for max-set convergence.
    pub(crate) sequences: Arc<sequences::SequenceAllocator>,
    /// Open explicit transaction blocks keyed by pgwire session id
    /// (design the transactions design notes): rows staged in memory, invisible
    /// to every other session until `explicit_tx_commit` publishes
    /// them through the atomic-COPY substrate. Empty — and the
    /// atomic below false — whenever no session is inside BEGIN, so
    /// autocommit statements pay one relaxed load.
    pub(crate) explicit_txs:
        std::sync::Mutex<std::collections::HashMap<u64, explicit_tx::ExplicitTxState>>,
    pub(crate) explicit_tx_any_active: std::sync::atomic::AtomicBool,
    /// Multi-user role catalog (`.roles`, WAL kind 33); see `roles`.
    pub(crate) roles: std::sync::RwLock<std::sync::Arc<roles::RoleCatalog>>,
    /// Serializes the brief snapshot-check + in-memory install step
    /// of a role-catalog mutation (R5-4): held only for the version
    /// compare and `Arc` swap, never across `.roles` fsync or
    /// WAL/Raft proposal waits (those are coordinated by
    /// `roles_commit_state`). The optimistic retry loop in
    /// `mutate_catalog` keeps concurrent CREATE ROLE / GRANT /
    /// REVOKE / ALTER ROLE from losing each other's updates (the
    /// R4-3 guarantee), without queueing every committer behind the
    /// previous one's commit I/O.
    pub(crate) roles_write_lock: parking_lot::Mutex<()>,
    /// R5-4 group-commit persist + ordered-proposal state (see
    /// `roles::RolesCommitState`), guarded by `roles_commit_lock`
    /// with `roles_commit_cond` for waiters.
    pub(crate) roles_commit_lock: std::sync::Mutex<roles::RolesCommitState>,
    /// Condition variable signalled whenever a persist completes or
    /// a proposal turn advances.
    pub(crate) roles_commit_cond: std::sync::Condvar,
    /// Monotone ticket source for replicated proposal ordering;
    /// assigned atomically with each in-memory catalog install.
    pub(crate) roles_ticket: std::sync::atomic::AtomicU64,
    /// Serializes physical `.roles` file writes (fixed tmp path) for
    /// the synchronous apply-path persist; held only around the
    /// write+rename+fsync itself, never around snapshot/mutate.
    pub(crate) roles_file_lock: parking_lot::Mutex<()>,
    /// Registered wire-session identities keyed by pgwire session id.
    pub(crate) role_sessions: std::sync::Mutex<std::collections::HashMap<u64, roles::SessionRole>>,
    /// Per-session GUC values (`set_config` store, #176) keyed by the
    /// same session id; entered thread-locally per statement.
    pub(crate) session_gucs: std::sync::Arc<session_guc::SessionGucStore>,
    /// In-flight login reservations per user (R5-4 follow-up): a
    /// startup that passed the CONNECTION LIMIT check but whose
    /// session is not registered yet still counts against the limit,
    /// so two racing logins cannot both slip under it.
    pub(crate) role_conn_reservations: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    /// Sessions terminated because their role was dropped.
    pub(crate) terminated_role_sessions: std::sync::Mutex<std::collections::HashSet<u64>>,
    /// Bootstrap single `--user` identity (virtual superuser, oid 10).
    pub(crate) bootstrap_user: std::sync::RwLock<Option<String>>,
    /// Verifiers (SCRAM, MD5-hex) for the *configured* bootstrap
    /// password, set by the wire server at startup (R9-1). The
    /// synthesized virtual bootstrap row carries them so that
    /// materialising the row (any non-password ALTER ROLE on the
    /// bootstrap) never strands the configured login. Node-local
    /// only; never persisted on its own — the materialised catalog
    /// row carries the same verifiers once written.
    pub(crate) bootstrap_verifier: std::sync::RwLock<Option<(String, String)>>,
    /// `LISTEN`/`NOTIFY` subscription hub (`sql::notify`): node-local,
    /// never logged or replicated.
    pub(crate) notify_hub: Arc<notify::NotifyHub>,
    /// Materialized views (`CREATE MATERIALIZED VIEW`): normalized
    /// logical name -> catalog record (defining query, sources,
    /// populated flag, watermarks). Persisted to
    /// `<root>/.matviews/<name>.meta` on disk engines and
    /// replicated via WAL kinds 34/35/36; see `matview`.
    matviews: RwLock<BTreeMap<String, matview::MatViewDef>>,
    /// Reentrancy guard for the opportunistic AUTO_REFRESH check
    /// at statement entry (refreshes execute queries internally;
    /// the guard keeps a refresh-triggered statement from
    /// recursing into another refresh pass).
    matview_auto_running: std::sync::atomic::AtomicBool,
    /// Superseded matview physical generations whose files could not
    /// be removed yet because a reader still holds a handle Arc;
    /// retried on the next matview publish/drop.
    matview_pending_cleanup: std::sync::Mutex<Vec<std::sync::Arc<catalog::TableHandle>>>,
    /// Per-view retry floor (epoch ms) after a failed AUTO_REFRESH.
    matview_auto_backoff: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    /// Table-granularity row locks (`sql::locks`) behind
    /// `SELECT ... FOR UPDATE/SHARE/...` locking clauses.
    pub(crate) row_locks: Arc<locks::LockManager>,
}

/// Fault-inject sync counter (#244b): failed opportunistic
/// AUTO_REFRESH attempts. Wire/integration tests poll this to know
/// a failed attempt (and its backoff) actually happened, instead
/// of sleeping out the refresh interval.
#[cfg(any(test, feature = "fault-inject"))]
static MATVIEW_AUTO_REFRESH_FAILURES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Number of failed AUTO_REFRESH attempts so far (fault-inject
/// builds only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn matview_auto_refresh_failure_count() -> u64 {
    MATVIEW_AUTO_REFRESH_FAILURES.load(std::sync::atomic::Ordering::SeqCst)
}

/// Whether `sql` is an `INSERT ... SELECT` shape (including the
/// `WITH ... INSERT ... SELECT` form): the stale-handle retry in
/// `execute_with_stats_token` must not re-resolve such a statement
/// against a replacement table after racing DDL — the retry would
/// silently retarget rows computed from the old generation's
/// source snapshot (or fail with a type error against the new
/// schema). The caller receives the retryable `SchemaChanged`
/// error instead and decides consciously. A false positive (the
/// word SELECT inside a string literal of a VALUES insert) only
/// forfeits the transparent retry, never correctness.
fn is_insert_select_statement(sql: &str, kind: crate::ops::StatementKind) -> bool {
    use crate::ops::StatementKind;
    matches!(kind, StatementKind::Insert | StatementKind::With)
        && sql.to_ascii_uppercase().contains("SELECT")
}

impl Engine {
    /// An engine holding tables in memory only.
    pub fn in_memory() -> Self {
        Self::in_memory_with_options(EngineOptions::default())
    }

    /// An in-memory engine with explicit options.
    pub fn in_memory_with_options(options: EngineOptions) -> Self {
        crate::partition::set_decoded_cache_limit(options.decoded_cache_bytes);
        mem_budget::set_total_limit(options.total_memory_limit_bytes);
        let sequences = Arc::new(sequences::SequenceAllocator::new(None));
        Engine {
            catalog: RwLock::new(BTreeMap::new()),
            views: RwLock::new(BTreeMap::new()),
            functions: RwLock::new(BTreeMap::new()),
            indexes: RwLock::new(BTreeMap::new()),
            backend: Backend::Mem {
                symbols: Arc::new(MemSymbols::new()),
            },
            options,
            repl_write_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
            repl_init: std::sync::Once::new(),
            #[cfg(feature = "server")]
            raft_runtime: RwLock::new(None),
            metrics: Arc::new(crate::ops::MetricsRegistry::new()),
            tx_registry: std::sync::Mutex::new(tx::TxRegistry::default()),
            tx_rebuild_lock: std::sync::Mutex::new(()),
            tx_outcomes: std::sync::Mutex::new(tx::TxOutcomes::default()),
            delete_registry: std::sync::Mutex::new(tx::DeleteRegistry::default()),
            write_ban: std::sync::atomic::AtomicBool::new(false),
            write_ban_reason: std::sync::Mutex::new(None),
            damaged_skip_floor: std::sync::atomic::AtomicU64::new(0),
            sequences,
            explicit_txs: std::sync::Mutex::new(std::collections::HashMap::new()),
            explicit_tx_any_active: std::sync::atomic::AtomicBool::new(false),
            roles: std::sync::RwLock::new(Arc::new(roles::RoleCatalog::default())),
            roles_write_lock: parking_lot::Mutex::new(()),
            roles_commit_lock: std::sync::Mutex::new(roles::RolesCommitState::default()),
            roles_commit_cond: std::sync::Condvar::new(),
            roles_ticket: std::sync::atomic::AtomicU64::new(0),
            roles_file_lock: parking_lot::Mutex::new(()),
            role_sessions: std::sync::Mutex::new(std::collections::HashMap::new()),
            session_gucs: std::sync::Arc::new(session_guc::SessionGucStore::default()),
            role_conn_reservations: std::sync::Mutex::new(std::collections::HashMap::new()),
            terminated_role_sessions: std::sync::Mutex::new(std::collections::HashSet::new()),
            bootstrap_user: std::sync::RwLock::new(None),
            bootstrap_verifier: std::sync::RwLock::new(None),
            notify_hub: Arc::new(notify::NotifyHub::default()),
            matviews: RwLock::new(BTreeMap::new()),
            matview_auto_running: std::sync::atomic::AtomicBool::new(false),
            matview_pending_cleanup: std::sync::Mutex::new(Vec::new()),
            matview_auto_backoff: std::sync::Mutex::new(std::collections::HashMap::new()),
            row_locks: Arc::new(locks::LockManager::default()),
        }
    }

    /// Open (creating if necessary) an on-disk engine rooted at `root`,
    /// discovering every table that already has a partition `.schema`
    /// file under the root.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(root, EngineOptions::default())
    }

    /// Like [`Engine::open`], with explicit options.
    pub fn open_with_options(root: impl AsRef<Path>, options: EngineOptions) -> Result<Self> {
        crate::partition::set_decoded_cache_limit(options.decoded_cache_bytes);
        mem_budget::set_total_limit(options.total_memory_limit_bytes);
        let root_buf = root.as_ref().to_path_buf();
        // #397 Step 1c: the manifest boot cut may run at Database
        // open only when WAL replay follows it in this same open
        // (replication configured — `init_replication` replays
        // right after its own boot-form recover_all). Plain opens
        // get legacy recovery so no-replay callers (backup staging
        // stats) never lose overlays/rows to a cut nothing re-lands.
        let db = Database::open_with_tiers_boot_cut(
            &root_buf,
            &options.tiers,
            options.replication.is_some(),
        )?;
        // DELETE design §8.4.3 rule 1: in replicated mode a node never
        // changes its layout on its own. The leader logs SealPartition
        // records that every node applies at the same log position;
        // standalone databases keep today's best-effort local auto-seal.
        if options.replication.is_some() {
            db.set_auto_seal_allowed(false);
        }
        // Orphan `.checksums` staging sweep (STEP 4): the root lock
        // is held here (Database::open took it) and a read-only open
        // shares another process's lock, so only sweep as the writer.
        if !db.is_read_only() {
            crate::partition::sweep_orphan_checksums_temps(&root_buf);
        }
        let sequences = Arc::new(sequences::SequenceAllocator::new(Some(root_buf.clone())));
        let engine = Engine {
            catalog: RwLock::new(BTreeMap::new()),
            views: RwLock::new(BTreeMap::new()),
            functions: RwLock::new(BTreeMap::new()),
            indexes: RwLock::new(BTreeMap::new()),
            backend: Backend::Disk { db },
            options,
            repl_write_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
            repl_init: std::sync::Once::new(),
            #[cfg(feature = "server")]
            raft_runtime: RwLock::new(None),
            metrics: Arc::new(crate::ops::MetricsRegistry::new()),
            tx_registry: std::sync::Mutex::new(tx::TxRegistry::default()),
            tx_rebuild_lock: std::sync::Mutex::new(()),
            tx_outcomes: std::sync::Mutex::new(tx::TxOutcomes::default()),
            delete_registry: std::sync::Mutex::new(tx::DeleteRegistry::default()),
            write_ban: std::sync::atomic::AtomicBool::new(false),
            write_ban_reason: std::sync::Mutex::new(None),
            damaged_skip_floor: std::sync::atomic::AtomicU64::new(0),
            sequences,
            explicit_txs: std::sync::Mutex::new(std::collections::HashMap::new()),
            explicit_tx_any_active: std::sync::atomic::AtomicBool::new(false),
            roles: std::sync::RwLock::new(Arc::new(roles::RoleCatalog::default())),
            roles_write_lock: parking_lot::Mutex::new(()),
            roles_commit_lock: std::sync::Mutex::new(roles::RolesCommitState::default()),
            roles_commit_cond: std::sync::Condvar::new(),
            roles_ticket: std::sync::atomic::AtomicU64::new(0),
            roles_file_lock: parking_lot::Mutex::new(()),
            role_sessions: std::sync::Mutex::new(std::collections::HashMap::new()),
            session_gucs: std::sync::Arc::new(session_guc::SessionGucStore::default()),
            role_conn_reservations: std::sync::Mutex::new(std::collections::HashMap::new()),
            terminated_role_sessions: std::sync::Mutex::new(std::collections::HashSet::new()),
            bootstrap_user: std::sync::RwLock::new(None),
            bootstrap_verifier: std::sync::RwLock::new(None),
            notify_hub: Arc::new(notify::NotifyHub::default()),
            matviews: RwLock::new(BTreeMap::new()),
            matview_auto_running: std::sync::atomic::AtomicBool::new(false),
            matview_pending_cleanup: std::sync::Mutex::new(Vec::new()),
            matview_auto_backoff: std::sync::Mutex::new(std::collections::HashMap::new()),
            row_locks: Arc::new(locks::LockManager::default()),
        };
        engine.load_roles();
        // Load durable sequence high-water before WAL replay: replay's
        // max-set observations can only advance it, never reuse a value.
        engine.sequences.load()?;
        // Matview records first: discovery maps each record's
        // `current_physical` staging table onto its logical name
        // (and cleans crash-orphaned staging tables).
        engine.load_matviews();
        engine.discover_disk_tables()?;
        engine.load_views();
        engine.load_functions();
        engine.load_indexes();
        if let Some(state) = engine.replication() {
            // #449: no verified-stamp seeding at open — stamps do
            // not prove byte identity (mmap writes on tmpfs evade
            // them), and seeding stamped even partitions with no
            // recorded sidecar at all. Recovery's sidecar gate
            // still hard-refuses mismatched recorded prefixes at
            // open; every later certification verifies by CRC.
            engine.refresh_sync_roots(&state);
            // Register before replay: seal jobs scheduled during
            // replay must be able to checkpoint after a vacuum
            // publish (see `bg_seal::checkpoint_after_vacuum`).
            crate::bg_seal::register_repl_state(root_buf.clone(), &state);
        }
        if engine.replication().is_some() {
            engine.init_replication()?;
        } else {
            engine.recover_txdml_journals()?;
            // #211: `Database::open` already ran the `.tx` ALTER
            // journal roll-forward; any table still at mixed schema
            // versions has no proof of a completed roll-forward and
            // must refuse loudly instead of opening half-broken.
            crate::schema_alter::heal_interrupted_alter_from_wal(&engine)?;
        }
        // Upgrade backfill (#232): a tree written before `name_epoch`
        // records existed (or copied without those lines) has live
        // tables with no epoch line. The first ordinary DDL writes a
        // line for the touched name only, which used to turn the
        // touched tree "mixed" and make the offline audit falsely
        // refuse the pre-epoch renamed tables. Complete the map now,
        // from the catalog identity, before any audit can run.
        engine.backfill_missing_name_epochs()?;
        // Tier-policy mover: start only when a policy is persisted
        // (SET TIER POLICY starts it on demand) so engines without
        // tiering never grow a thread.
        if let Backend::Disk { db } = &engine.backend {
            let tiers = db.tiers().clone();
            if !tiers.policy().is_empty() {
                tiers.ensure_mover_started(
                    engine.options.tier_policy_scan_secs,
                    engine.options.tier_move_rate_bytes_per_sec,
                );
            }
        }
        // Auto-vacuum sweep (DELETE design §9.6): reclaim partitions
        // whose tombstone waste clears the configured thresholds.
        // Best-effort; leader-only on replicated nodes (inside).
        // Off by default (ratio 1.0): candidate scan is a no-op
        // unless the operator opted in.
        exec::run_auto_vacuum_sweep(&engine);
        Ok(engine)
    }

    /// Backfill a missing `name_epoch` line for every live disk table
    /// that lacks one, from the catalog identity (the handle's carried
    /// `#table` id under its current name), persisted through the same
    /// atomic `set_name_epoch` + `persist_state` path as DDL (#232).
    ///
    /// Writer opens only: a read-only open (another process holds the
    /// data-dir lock) never writes, and keeps today's behaviour. No
    /// replication state attached (embedded/library engines) also
    /// skips — those trees carry no `.repl_state` at all and the
    /// offline audit's no-evidence fallback covers them.
    ///
    /// Only *missing* lines are filled; an existing line (including a
    /// `0` "absent" line) is never rewritten here, so a genuinely
    /// contradictory tree stays contradictory. The backfilled seq is
    /// `0`: `set_name_epoch`'s max semantics let any later real epoch
    /// (seq > 0) supersede it, a `0` marker can never make
    /// `record_is_stale` skip a record, and every node derives the
    /// identical line from its converged catalog, so followers cannot
    /// diverge from each other by backfilling locally. One
    /// `persist_state` call writes the whole file atomically (tmp +
    /// fsync + rename + dir sync): a kill mid-backfill leaves either
    /// the old state file or the completed one, and the next writer
    /// open simply retries. Idempotent: with no missing lines nothing
    /// is written.
    fn backfill_missing_name_epochs(&self) -> Result<()> {
        if self.is_read_only() || !self.is_on_disk() {
            return Ok(());
        }
        let Some(state) = self.replication() else {
            return Ok(());
        };
        let handles: Vec<Arc<TableHandle>> = match self.catalog.read() {
            Ok(g) => g.values().cloned().collect(),
            Err(p) => p.into_inner().values().cloned().collect(),
        };
        let mut changed = false;
        for handle in &handles {
            if handle.is_in_memory() {
                continue;
            }
            let id = handle.table_id();
            if id == 0 {
                continue;
            }
            let name = handle.name().to_string();
            if state.name_epoch(&name).is_some() {
                continue;
            }
            state.set_name_epoch(&name, 0, id);
            changed = true;
        }
        if changed {
            state.persist_state()?;
        }
        Ok(())
    }

    /// (Re)discover disk tables into an empty catalog.
    pub(crate) fn discover_disk_tables(&self) -> Result<()> {
        // Remove crash-orphaned staging directories first: torn/empty
        // `.schema` files make them invisible to `Database::tables()`,
        // so the per-table discovery loop below cannot see them.
        self.cleanup_orphan_matview_staging_dirs();
        let names = match self.backend() {
            Backend::Disk { db } => db.tables()?,
            Backend::Mem { .. } => Vec::new(),
        };
        for name in names {
            let (schema, cluster_by, table_id, version) = match self.backend() {
                Backend::Disk { db } => {
                    // A table whose every partition schema is damaged
                    // (unreadable/corrupt `.schema`) is skipped with a
                    // warning instead of failing the whole open: other
                    // tables/partitions stay readable. Accessing the
                    // skipped table then surfaces `TableNotFound` at
                    // the catalog level (the precise schema error is
                    // available via `Database::table`).
                    let table = match db.table(&name) {
                        Ok(t) => t,
                        Err(e) => {
                            eprintln!("warning: skipping table {name:?} during discovery: {e}");
                            continue;
                        }
                    };
                    (
                        table.schema().to_vec(),
                        table.cluster_by().map(str::to_string),
                        table.table_id(),
                        table.schema_version(),
                    )
                }
                Backend::Mem { .. } => (Vec::new(), None, 0, 1),
            };
            // Restore a persisted PRIMARY KEY (`<root>/<table>.primarykey`,
            // stable column ids): resolution is by id, so the key
            // survives column reorders that keep ids stable; an
            // unreadable/malformed file degrades to "unkeyed" rather
            // than bricking discovery (with a warning).
            let primary_key = match self.backend().root() {
                Some(root) => {
                    let ids = keyed::read_primary_key_ids(root, &name);
                    if std::path::Path::new(&keyed::primary_key_path(root, &name)).exists()
                        && ids.is_none()
                    {
                        eprintln!(
                            "warning: ignoring malformed PRIMARY KEY file for table {name:?} during discovery"
                        );
                    }
                    ids.map(|ids| keyed::primary_key_names(&schema, &ids))
                        .unwrap_or_default()
                }
                None => Vec::new(),
            };
            let staging_orphan = keyed::is_ctas_staging(&name);
            let handle = self.make_table_handle_cluster_versioned_pk(
                name.clone(),
                schema,
                cluster_by,
                primary_key,
                table_id,
                version,
                true,
            )?;
            if staging_orphan {
                // CREATE TABLE AS crash orphan (see
                // `keyed::CTAS_STAGING_PREFIX`): the rename publish
                // never happened, so the statement never committed.
                // Remove the staging table wholesale and do not
                // register it — the final name simply never appears.
                eprintln!("warning: removing orphaned CREATE TABLE AS staging table {name:?}");
                if let Some(root) = self.backend().root() {
                    let _ = handle.remove_disk_partitions(root);
                    let _ = std::fs::remove_file(root.join(format!("{name}.cluster")));
                    let _ = std::fs::remove_file(root.join(format!("{name}.primarykey")));
                    let _ = std::fs::remove_file(root.join(format!("{name}.primarykey.tmp")));
                    crate::partition::sync_dir_best_effort(root);
                }
                continue;
            }
            // Materialized-view physical tables: the record's
            // `current_physical` generation registers under the
            // view's LOGICAL name (its staging physical name is a
            // storage detail); any other `__mvstage_*` table is a
            // crashed refresh build whose publish never landed —
            // remove it wholesale and never register it.
            if let Some(logical) = self.matview_logical_for_physical(&name) {
                if logical != name {
                    self.swap_table_handle(&logical, Arc::clone(&handle));
                    continue;
                }
            } else if matview::is_matview_staging(&name) {
                eprintln!("warning: removing orphaned materialized-view staging table {name:?}");
                if let Some(root) = self.backend().root() {
                    let _ = handle.remove_disk_partitions(root);
                    let _ = std::fs::remove_file(root.join(format!("{name}.cluster")));
                    let _ = std::fs::remove_file(root.join(format!("{name}.primarykey")));
                    let _ = std::fs::remove_file(root.join(format!("{name}.primarykey.tmp")));
                    crate::partition::sync_dir_best_effort(root);
                }
                continue;
            }
            // Restore the persisted enforcement state
            // (`<root>/<table>.constraints`): NOT NULL / CHECK /
            // volatile defaults / generated columns. A malformed file
            // degrades to the empty state rather than bricking
            // discovery (like `.primarykey`).
            if let Some(root) = self.backend().root() {
                if let Some(state) = constraints::read_constraints_file(root, &name) {
                    handle.set_enforcement_state(state);
                }
            }
            self.register_table(Arc::clone(&handle));
            // Rebuild the in-memory PRIMARY KEY index from the live
            // rows (the index is memory-only state; WAL replay after
            // discovery then maintains it incrementally). Also covers
            // snapshot-swap reopen, which reuses this discovery.
            if handle.is_keyed() {
                keyed::rebuild_pk_index(self, &handle);
            }
        }
        Ok(())
    }

    /// Directory holding persisted view definitions
    /// (`<root>/.views/`), `None` on in-memory engines.
    pub(crate) fn views_dir(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".views"))
    }

    /// Load persisted views (`<root>/.views/<name>.sql`) into the
    /// registry. Unreadable entries are skipped with a warning
    /// (discovery must not brick on a stray file, mirroring table
    /// discovery).
    pub(crate) fn load_views(&self) {
        let Some(dir) = self.views_dir() else {
            return;
        };
        // Clear first (snapshot-swap reload): a tree without a
        // `.views/` dir means zero views, not stale ones.
        self.views
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        let mut views = self.views.write().unwrap_or_else(|p| p.into_inner());
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if path.extension().and_then(|s| s.to_str()) != Some("sql") {
                continue;
            }
            match std::fs::read_to_string(&path) {
                Ok(sql) => {
                    views.insert(stem.to_string(), sql);
                }
                Err(e) => {
                    eprintln!("warning: skipping unreadable view {stem:?} during load: {e}");
                }
            }
        }
    }

    /// All defined view names (normalized), sorted. Catalog views build
    /// their `pg_class` / `information_schema.views` rows from this.
    pub(crate) fn view_names(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .views
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        out.sort();
        out
    }

    /// Leading-comment marker carrying a view's explicit column list
    /// (R5-3) inside its stored SQL text, so the list survives the
    /// `.views/<name>.sql` files and the `CreateView` replication
    /// record without a format change.
    const VIEW_COLS_PREFIX: &'static str = "--esuyo-view-cols:";

    /// Percent-escape one column name for the view-cols header
    /// (`%`, `,`, CR and LF are the structural characters).
    fn view_cols_escape(name: &str) -> String {
        let mut out = String::with_capacity(name.len());
        for ch in name.chars() {
            match ch {
                '%' => out.push_str("%25"),
                ',' => out.push_str("%2C"),
                '\r' => out.push_str("%0D"),
                '\n' => out.push_str("%0A"),
                _ => out.push(ch),
            }
        }
        out
    }

    /// Inverse of [`Self::view_cols_escape`]; unknown escapes pass
    /// through literally.
    fn view_cols_unescape(text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut chars = text.chars();
        while let Some(ch) = chars.next() {
            if ch == '%' {
                let a = chars.next();
                let b = chars.next();
                match (a, b) {
                    (Some('2'), Some('5')) => out.push('%'),
                    (Some('2'), Some('C')) => out.push(','),
                    (Some('0'), Some('D')) => out.push('\r'),
                    (Some('0'), Some('A')) => out.push('\n'),
                    _ => {
                        out.push('%');
                        if let Some(x) = a {
                            out.push(x);
                        }
                        if let Some(x) = b {
                            out.push(x);
                        }
                    }
                }
            } else {
                out.push(ch);
            }
        }
        out
    }

    /// Split stored view SQL into its explicit column list (empty
    /// when the header is absent) and the defining query text.
    fn split_view_columns(stored: &str) -> (Vec<String>, &str) {
        let Some(rest) = stored.strip_prefix(Self::VIEW_COLS_PREFIX) else {
            return (Vec::new(), stored);
        };
        let Some(nl) = rest.find('\n') else {
            return (Vec::new(), stored);
        };
        let header = &rest[..nl];
        let cols = if header.is_empty() {
            Vec::new()
        } else {
            header
                .split(',')
                .map(Self::view_cols_unescape)
                .collect::<Vec<String>>()
        };
        (cols, &rest[nl + 1..])
    }

    /// Encode `columns` (when non-empty) as a leading
    /// `--esuyo-view-cols:...` comment line over `query_sql` (R5-3).
    pub(crate) fn encode_view_columns_sql(columns: &[String], query_sql: &str) -> String {
        if columns.is_empty() {
            return query_sql.to_string();
        }
        let header = columns
            .iter()
            .map(|c| Self::view_cols_escape(c))
            .collect::<Vec<String>>()
            .join(",");
        format!("{}{header}\n{query_sql}", Self::VIEW_COLS_PREFIX)
    }

    /// The explicit column list of view `name` (normalized), empty
    /// when the view was created without one (or does not exist).
    pub(crate) fn view_columns(&self, name: &str) -> Vec<String> {
        let raw = {
            let views = self.views.read().unwrap_or_else(|p| p.into_inner());
            views.get(name).cloned()
        };
        match raw {
            Some(stored) => Self::split_view_columns(&stored).0,
            None => Vec::new(),
        }
    }

    /// The defining query SQL for view `name` (normalized), if any.
    /// The explicit-column-list header (R5-3), when present, is
    /// stripped: callers get the bare defining query.
    pub(crate) fn view_query(&self, name: &str) -> Option<String> {
        let raw = {
            let views = self.views.read().unwrap_or_else(|p| p.into_inner());
            views.get(name).cloned()
        }?;
        Some(Self::split_view_columns(&raw).1.to_string())
    }

    /// Whether a view named `name` (normalized) exists.
    pub(crate) fn view_exists(&self, name: &str) -> bool {
        self.views
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(name)
    }

    /// Create or replace view `name` with defining query `query_sql`,
    /// persisting it to `<root>/.views/<name>.sql` on disk engines
    /// (atomic temp-file + rename + fsync, like `.primarykey`).
    pub(crate) fn store_view(&self, name: &str, query_sql: &str) -> Result<()> {
        if let Some(dir) = self.views_dir() {
            crate::partition::create_dir_all_synced(&dir)?;
            let path = dir.join(format!("{name}.sql"));
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let tmp = std::path::PathBuf::from(tmp_os);
            {
                use std::io::Write as _;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)?;
                f.write_all(query_sql.as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            crate::partition::sync_dir(&dir)?;
        }
        self.views
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(name.to_string(), query_sql.to_string());
        Ok(())
    }

    /// Drop view `name` (normalized) if present, removing its
    /// persisted file on disk engines. Returns whether it existed.
    pub(crate) fn remove_view(&self, name: &str) -> bool {
        let removed = self
            .views
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name)
            .is_some();
        if let Some(dir) = self.views_dir() {
            let path = dir.join(format!("{name}.sql"));
            let _ = std::fs::remove_file(&path);
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let _ = std::fs::remove_file(std::path::PathBuf::from(tmp_os));
            crate::partition::sync_dir_best_effort(&dir);
        }
        removed
    }

    /// Directory holding persisted index definitions
    /// (`<root>/.indexes/`), `None` on in-memory engines.
    pub(crate) fn indexes_dir(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".indexes"))
    }

    /// Load persisted indexes (`<root>/.indexes/<name>.sql`) into
    /// the registry. Unreadable/unparseable entries are skipped
    /// with a warning (discovery must not brick on a stray file,
    /// mirroring table/view discovery); a definition whose table
    /// no longer exists loads inert (its planner path skips it).
    pub(crate) fn load_indexes(&self) {
        let Some(dir) = self.indexes_dir() else {
            return;
        };
        // Clear first (snapshot-swap reload): a tree without an
        // `.indexes/` dir means zero indexes, not stale ones.
        self.indexes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        let mut registry = self.indexes.write().unwrap_or_else(|p| p.into_inner());
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("sql") {
                continue;
            }
            match std::fs::read_to_string(&path) {
                Ok(sql) => match indexes::IndexDef::parse_definition(&sql) {
                    Ok(def) => {
                        registry.insert(
                            def.name.clone(),
                            Arc::new(indexes::SecondaryIndex::new(def)),
                        );
                    }
                    Err(e) => {
                        eprintln!(
                            "warning: skipping malformed index definition {}: {e}",
                            path.display()
                        );
                    }
                },
                Err(e) => {
                    eprintln!("warning: skipping unreadable index {}: {e}", path.display());
                }
            }
        }
        drop(registry);
        // Schedule background (re)builds: partitions with a valid
        // sidecar load it in the builder thread; missing/stale
        // sidecars rebuild from partition data. Never blocks open.
        for arc in self.all_indexes() {
            if let Ok(handle) = self.lookup_table(&arc.def.table) {
                arc.spawn_build_all(&handle, self.symbol_snapshot());
            }
        }
    }

    /// Whether an index named `name` (normalized) exists.
    pub(crate) fn index_exists(&self, name: &str) -> bool {
        self.indexes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(name)
    }

    /// All registered indexes, sorted by name.
    pub(crate) fn all_indexes(&self) -> Vec<Arc<indexes::SecondaryIndex>> {
        self.indexes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// Registered indexes on `table` (case-insensitive), sorted by
    /// name (registry order).
    pub(crate) fn indexes_for_table(&self, table: &str) -> Vec<Arc<indexes::SecondaryIndex>> {
        self.indexes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|i| i.def.table.eq_ignore_ascii_case(table))
            .cloned()
            .collect()
    }

    /// Create or replace the registration of `def`, persisting it
    /// to `<root>/.indexes/<name>.sql` on disk engines first
    /// (atomic temp-file + rename + fsync, like views). The
    /// rename is the durable publish point: a crash before it
    /// leaves no trace, after it the index exists even if the
    /// client never saw the acknowledgement. Returns the fresh
    /// registry entry (empty caches).
    pub(crate) fn store_index(
        &self,
        def: &indexes::IndexDef,
    ) -> Result<Arc<indexes::SecondaryIndex>> {
        if let Some(dir) = self.indexes_dir() {
            crate::partition::create_dir_all_synced(&dir)?;
            let path = dir.join(format!("{}.sql", def.name));
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let tmp = std::path::PathBuf::from(tmp_os);
            {
                use std::io::Write as _;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)?;
                f.write_all(def.definition_sql().as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            crate::partition::sync_dir(&dir)?;
        }
        let arc = Arc::new(indexes::SecondaryIndex::new(def.clone()));
        self.indexes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(def.name.clone(), Arc::clone(&arc));
        // Background-build derived structures (sidecars / `.gidx`)
        // per partition; queries scan individual partitions until
        // theirs is ready. Best-effort: a missing table (inert
        // definition) simply never schedules.
        if let Ok(handle) = self.lookup_table(&def.table) {
            arc.spawn_build_all(&handle, self.symbol_snapshot());
        }
        Ok(arc)
    }

    /// Drop index `name` (normalized) if present, removing its
    /// persisted file on disk engines. Returns whether it existed.
    pub(crate) fn remove_index(&self, name: &str) -> bool {
        let removed = self
            .indexes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name)
            .is_some();
        if let Some(dir) = self.indexes_dir() {
            let path = dir.join(format!("{name}.sql"));
            let _ = std::fs::remove_file(&path);
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let _ = std::fs::remove_file(std::path::PathBuf::from(tmp_os));
            crate::partition::sync_dir_best_effort(&dir);
        }
        removed
    }

    /// Drop every index on `table` (DROP TABLE cleanup; the index
    /// definitions die with their table, PostgreSQL-style).
    pub(crate) fn remove_indexes_for_table(&self, table: &str) {
        let names: Vec<String> = self
            .indexes_for_table(table)
            .iter()
            .map(|i| i.def.name.clone())
            .collect();
        for name in names {
            self.remove_index(&name);
        }
    }

    /// Retarget every index on `old` to `new` (table RENAME):
    /// definitions are rewritten (persisted file + fresh registry
    /// entry with empty caches); index names are unchanged.
    /// Best-effort on IO failure (the in-memory registry still
    /// updates; a stale file is rewritten at next rename/create).
    pub(crate) fn rename_indexes_for_table(&self, old: &str, new: &str) {
        let arcs = self.indexes_for_table(old);
        for arc in arcs {
            let mut def = arc.def.clone();
            def.table = new.to_string();
            if let Err(e) = self.store_index(&def) {
                eprintln!(
                    "warning: failed to persist renamed index {:?} for table {new:?}: {e}",
                    def.name
                );
                self.indexes
                    .write()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(
                        def.name.clone(),
                        Arc::new(indexes::SecondaryIndex::new(def)),
                    );
            }
        }
    }

    /// Reconcile index definitions on `table` with an ALTER TABLE
    /// schema change (DROP COLUMN / RENAME COLUMN / ALTER TYPE),
    /// driven by stable column ids: a dropped column drops every
    /// index that references it (PostgreSQL semantics), a retyped
    /// column (`retyped_ids`) likewise drops its indexes, and a
    /// renamed column rewrites the definition (persisted file via
    /// `store_index`, which also schedules a background rebuild).
    /// Idempotent: safe to re-run on WAL replay of the same alter.
    /// Called from `schema_alter::apply_alter_table_record` before
    /// the handle swap publishes, on standalone and replicated
    /// nodes alike, so definition changes travel with the alter
    /// record on every node.
    pub(crate) fn adjust_indexes_for_alter(
        &self,
        table: &str,
        old_schema: &mut [crate::types::ColumnDef],
        final_schema: &[crate::types::ColumnDef],
        retyped_ids: &[u32],
    ) {
        crate::types::normalize_column_ids(old_schema);
        for arc in self.indexes_for_table(table) {
            let def = arc.def.clone();
            let mut new_columns: Vec<String> = Vec::with_capacity(def.columns.len());
            let mut drop = false;
            for col_name in &def.columns {
                let Some(old) = old_schema
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(col_name))
                else {
                    drop = true;
                    break;
                };
                if retyped_ids.contains(&old.id) {
                    drop = true;
                    break;
                }
                match final_schema.iter().find(|c| c.id == old.id) {
                    Some(fin) => new_columns.push(fin.name.clone()),
                    None => {
                        drop = true;
                        break;
                    }
                }
            }
            if drop {
                self.remove_index(&def.name);
            } else if new_columns != def.columns {
                let mut new_def = def.clone();
                new_def.columns = new_columns;
                if let Err(e) = self.store_index(&new_def) {
                    eprintln!(
                        "warning: failed to persist altered index {:?}: {e}",
                        def.name
                    );
                }
            }
        }
    }

    /// Replication state, if this engine is a replicated node.
    pub fn replication(&self) -> Option<std::sync::Arc<crate::repl::ReplState>> {
        self.options.replication.clone()
    }

    /// Leader-side serial sequence allocator (design §10).
    pub(crate) fn sequences(&self) -> Arc<sequences::SequenceAllocator> {
        Arc::clone(&self.sequences)
    }

    /// Greatest value any session has obtained from a sequence (`NULL`
    /// when never advanced). Feeds the truthful `pg_sequences.last_value`.
    pub fn sequence_last_value(&self, seq_id: u64) -> Option<i64> {
        self.sequences.last_value(seq_id)
    }

    /// Attach declared constraints to a table. This is the single hook
    /// the keyed-table branch needs: call it with the constraints parsed
    /// from `CREATE TABLE ... PRIMARY KEY ...` and every client-introspection
    /// view (information_schema, pg_constraint, pg_index) reports them.
    pub fn set_table_constraints(
        &self,
        table: &str,
        constraints: Vec<catalog_meta::TableConstraint>,
    ) -> crate::error::Result<()> {
        let handle = {
            let catalog = self
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            catalog
                .get(&table.to_ascii_lowercase())
                .cloned()
                .ok_or_else(|| crate::Error::TableNotFound(table.to_string()))?
        };
        handle.set_constraints(constraints);
        Ok(())
    }

    /// Test hook: the sequence id backing a serial column, so exhaustion
    /// can be exercised without inserting thousands of rows.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn sequence_id_for(&self, table: &str, column: &str) -> Option<u64> {
        let handle = self.lookup_table(table).ok()?;
        let def = handle.schema().iter().find(|c| c.name == column)?;
        match def.default {
            Some(crate::types::ColumnDefault::NextVal(id)) => Some(id),
            _ => None,
        }
    }

    /// Test hook: force a sequence's durable high-water (design §10.5
    /// exhaustion test). Only compiled with the fault-injection feature.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_sequence_next_for_test(&self, seq_id: u64, high_water: i64) {
        self.sequences.set_next_for_test(seq_id, high_water);
    }

    /// Test hook: direct `wal.append` calls from serial allocation. Zero
    /// once `SeqAlloc` is logged on the locked leader commit path.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn direct_wal_appends(&self) -> u64 {
        self.sequences.direct_wal_appends()
    }

    /// Metrics registry recording statements executed through this
    /// engine (see `crate::ops`).
    pub fn metrics_registry(&self) -> Arc<crate::ops::MetricsRegistry> {
        Arc::clone(&self.metrics)
    }

    pub(crate) fn repl_write_lock(&self) -> &parking_lot::ReentrantMutex<()> {
        self.repl_write_lock.as_ref()
    }

    /// Owned handle to the repl write lock, for handing to detached
    /// threads (#397 Step 1b checkpoint worker).
    pub(crate) fn repl_write_lock_arc(&self) -> std::sync::Arc<parking_lot::ReentrantMutex<()>> {
        std::sync::Arc::clone(&self.repl_write_lock)
    }

    /// Raft runtime attached to this engine, if in Raft mode.
    #[cfg(feature = "server")]
    pub fn raft_runtime(&self) -> Option<std::sync::Arc<crate::repl::raft::RaftRuntime>> {
        match self.raft_runtime.read() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }

    #[cfg(feature = "server")]
    pub(crate) fn set_raft_runtime(&self, rt: std::sync::Arc<crate::repl::raft::RaftRuntime>) {
        match self.raft_runtime.write() {
            Ok(mut g) => *g = Some(rt),
            Err(p) => *p.into_inner() = Some(rt),
        }
    }

    /// Whether this engine runs in Raft mode.
    pub fn is_raft_mode(&self) -> bool {
        self.replication()
            .map(|s| s.is_raft_mode())
            .unwrap_or(false)
    }

    /// Open the WAL (once), recover torn appends, and replay unapplied
    /// records. Disk engines call this from `open_with_options` when
    /// replication is configured; in-memory engines call it on first use
    /// when a `wal_dir` is configured.
    pub fn init_replication(&self) -> Result<()> {
        let mut first_err: Option<Error> = None;
        self.repl_init.call_once(|| {
            if let Err(e) = self.init_replication_inner() {
                first_err = Some(e);
            }
        });
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn init_replication_inner(&self) -> Result<()> {
        let state = match self.replication() {
            Some(s) => s,
            None => return Ok(()),
        };
        let is_disk = self.is_on_disk();
        if is_disk {
            // Torn column-append recovery before WAL replay — but
            // never on a read-only open (another process holds the
            // writer lock): recovery was already skipped by
            // `Database::open`, and truncating here would race the
            // writer. A read-only replicated open must not write
            // ANYWHERE: skip recovery, the WAL open (which would
            // truncate torn tails and spawn a flusher against the
            // live writer's segments) and replay entirely, and
            // serve reads from the column files. Unapplied log
            // records are the writer's business; they become
            // visible here only once the writer applies them.
            //
            // Damaged partitions are skipped by `recover_all` (with
            // `skipped_error` reports; the open already warned).
            // #472 (superseding the earlier refuse-the-open policy):
            // startup replay skips records targeting a damaged
            // partition loudly (`replay_wal_skipping_damaged` below)
            // instead of failing the whole open — the partition
            // stays registered damaged and refuses every read/write,
            // healthy tables work. Live-stream replay is unchanged.
            // (In Raft mode the WAL is not replayed wholesale here;
            // SM re-apply after startup keeps its own fencing.)
            if let Backend::Disk { db } = self.backend() {
                if db.is_read_only() {
                    return Ok(());
                }
                let _ = db.recover_all()?;
            }
        } else if state.config().wal_dir.is_none() {
            // In-memory without an explicit WAL dir: log-less replication
            // state only (apply-driven tests use the follower path).
            return Ok(());
        }
        if !is_disk {
            // A mem engine has no table files to discover on open: ALL
            // state (including CREATE TABLE) lives in the WAL. A disk
            // engine resumes from its persisted applied watermark after
            // discovering its tables; a mem engine must rebuild from
            // seq 1 or every table is missing after a restart.
            state.force_set_applied_persisted(0)?;
            state.set_replay_scope(0, 0, 0, Default::default());
        }
        if state.wal().is_none() {
            let wal = crate::repl::Wal::open(state.wal_dir(), state.config().wal_config())?;
            state.attach_wal(wal);
        }
        // #472/#478: a previous boot skipped a record for a damaged
        // partition and left the durable fence marker. Restore it
        // before replay: if any earlier session managed to persist
        // the applied/synced watermarks at/past the fenced seq
        // (e.g. a checkpoint that certified while the tx machinery
        // had overwritten the in-memory blocked watermark), rewind
        // the durable floors below it first — the skipped record
        // must replay on this boot (after a restore it lands for
        // real; while still damaged the loop below skips it again
        // and re-fences). Manual mode only: Raft boot recovery owns
        // its watermark rewinds.
        let mut marker_floor = 0u64;
        if is_disk && !state.is_raft_mode() {
            if let Some(floor) = self.read_damaged_skip_marker() {
                marker_floor = floor;
                self.damaged_skip_floor
                    .store(floor, std::sync::atomic::Ordering::SeqCst);
                if state.persisted_synced_seq() >= floor || state.persisted_applied_seq() >= floor {
                    state.rewind_applied_for_recovery(floor - 1)?;
                }
                state.set_damaged_skip_floor(floor);
            }
        }
        self.load_replay_scope()?;
        // #205: a kill mid-ALTER/RENAME publish leaves partitions at
        // mixed schema versions (or flipped generations under old
        // `.schema` files) while discovery already derived the new
        // catalog from the first published partition. Roll the
        // pending WAL schema record forward BEFORE replay (manual
        // WAL below, Raft SM catch-up after the early return), or
        // the replay's pre-ALTER records brick on the lagging
        // partitions before reaching the ALTER record.
        crate::schema_alter::heal_interrupted_alter_from_wal(self)?;
        if state.is_raft_mode() {
            // Raft mode: never replay the WAL wholesale at startup —
            // an uncommitted tail must not be applied. Openraft's
            // state machine recovers `applied_state` and re-applies
            // committed entries above it (positional apply makes any
            // overlap with already-applied column data idempotent).
            return Ok(());
        }
        // #405 step 405-3: no restored-backup floor repair here.
        // A restore writes the live BASE header itself (exact base
        // LogId from the backup manifest; PITR from the last
        // replayed frame), so `Wal::open` above already rests an
        // empty restored WAL at `applied + 1` — the shape this
        // deleted repair used to manufacture at startup.
        // #472: when recovery skipped a partition as damaged (or a
        // fence marker from an earlier boot exists), startup replay
        // must not fail the whole open on a record targeting that
        // partition (the #468 damaged verdict makes the physical
        // count/apply refuse, which used to brick `Engine::open`
        // whenever the WAL still held an Append for the partition
        // above the synced floor — a ~1-in-30 flake in
        // `partial_read_468`). The damaged-tolerant replay below
        // skips those records for this boot only — loudly, without
        // ever advancing the durable watermarks, certification or
        // WAL retention past them (#478) — and applies everything
        // else in order; the damaged partition itself keeps refusing
        // every read/write through the registry, and healthy
        // partitions are unaffected. With neither damage nor a
        // fence marker the unchanged `replay_wal` runs.
        let damaged_open = marker_floor > 0
            || matches!(self.backend(), Backend::Disk { db } if db.damaged_nonempty());
        if damaged_open {
            self.replay_wal_skipping_damaged(&state)?;
        } else {
            self.replay_wal()?;
        }
        // Replay of an uncommitted matview build's staging-table
        // `CreateTable`/`Append` records recreates the staging
        // table + directory *after* `discover_disk_tables` swept
        // crash orphans; clean them again now that the log has been
        // replayed (records named by a committed publish record are
        // kept).
        self.cleanup_orphan_matview_staging_dirs();
        let _ = state.apply_retention();
        Ok(())
    }

    /// Path of the durable #472 skip fence (`<seq>\n`): the first
    /// WAL seq startup replay skipped for a damaged partition. The
    /// durable applied/synced watermarks must never reach it while
    /// it exists, so the skipped record stays replayable after the
    /// partition is restored/healed (#478).
    fn damaged_skip_marker_path(&self) -> Option<std::path::PathBuf> {
        self.root().map(|r| r.join(".damaged-skip-fence"))
    }

    fn read_damaged_skip_marker(&self) -> Option<u64> {
        let path = self.damaged_skip_marker_path()?;
        let text = std::fs::read_to_string(path).ok()?;
        text.trim().parse::<u64>().ok().filter(|s| *s > 0)
    }

    fn write_damaged_skip_marker(&self, seq: u64) -> Result<()> {
        let Some(path) = self.damaged_skip_marker_path() else {
            return Ok(());
        };
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, format!("{seq}\n"))?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    fn clear_damaged_skip_marker(&self) {
        if let Some(path) = self.damaged_skip_marker_path() {
            let _ = std::fs::remove_file(path);
        }
    }

    /// Drop the #472 fence (partition healed / snapshot installed):
    /// clear the state fence (the watermark/purge choke points stop
    /// capping) and remove the durable marker. No per-statement
    /// re-assert exists anymore: the fence lives in `ReplState`
    /// itself, consulted only where watermarks are persisted,
    /// synced or purged — never on the statement/apply hot paths.
    fn clear_damaged_skip_fence(&self) {
        self.damaged_skip_floor
            .store(0, std::sync::atomic::Ordering::SeqCst);
        if let Some(state) = self.replication() {
            state.set_damaged_skip_floor(0);
        }
        self.clear_damaged_skip_marker();
    }

    /// Startup WAL replay for a tree with a recovery-skipped damaged
    /// partition (#472; leader decision: the database opens, the
    /// damaged partition refuses every read/write, healthy tables
    /// work — and the durable watermarks never advance past a
    /// skipped record, #478). Mirrors `replay_wal`'s loop (open-tx
    /// cut, seal floor, snapshot fence, end-of-replay abort) with
    /// these differences:
    ///
    /// * A record whose apply refuses because its target partition
    ///   is registered damaged is skipped for *this boot only*: it
    ///   is logged loudly, the first such seq is fenced durably
    ///   (blocked watermark + `.damaged-skip-fence` marker), and
    ///   replay continues with later records in memory. The durable
    ///   applied/synced watermarks, manifest certification and WAL
    ///   retention all stay below the fenced seq, so after the
    ///   partition is restored/healed the next boot replays the
    ///   skipped record for real (healthy records in between are
    ///   positional/idempotent on re-apply). A `Batch` record
    ///   failing that way is retried entry by entry so healthy
    ///   entries in the same batch still land.
    /// * A record that landed but whose synchronous checkpoint
    ///   refused on the damaged partition (#388) counts as applied
    ///   (its publish already happened) — only the checkpoint is
    ///   deferred, never the record.
    /// * While any record was skipped, the end-of-replay checkpoint
    ///   does not run at all (it could certify/sync past the fence).
    ///
    /// Every other error propagates exactly as in `replay_wal`.
    /// Startup-only: live-stream apply keeps its loud refusal (a
    /// live record for a damaged partition must not be dropped
    /// silently — the node fences/heals by snapshot instead).
    fn replay_wal_skipping_damaged(
        &self,
        state: &std::sync::Arc<crate::repl::ReplState>,
    ) -> Result<usize> {
        use crate::repl::record::{LogRecord, RecordKind};

        // Two distinct damaged-partition refusals, told apart by
        // message (both gated on the registry being nonempty):
        // * target refusal — the #468 damaged verdict: apply never
        //   touched the partition, the record did not land, and it
        //   must stay replayable after a restore (fence it, #478).
        // * checkpoint refusal — the #388 re-certify refusal: the
        //   record itself landed and published, only the trailing
        //   synchronous checkpoint refused on the damaged partition;
        //   the record counts as applied, never as skipped.
        // Live paths keep both refusals.
        let damaged_nonempty =
            matches!(self.backend(), Backend::Disk { db } if db.damaged_nonempty());
        fn damaged_target_refusal(err: &Error, damaged_nonempty: bool) -> bool {
            damaged_nonempty
                && matches!(err, Error::CorruptColumnFile(msg)
                    if msg.contains("is damaged (skipped by recovery)"))
        }
        fn checkpoint_refusal(err: &Error, damaged_nonempty: bool) -> bool {
            damaged_nonempty
                && matches!(err, Error::CorruptColumnFile(msg)
                    if msg.contains("refusing to re-certify"))
        }

        let wal = match state.wal() {
            Some(w) => w,
            None => return Ok(0),
        };
        let _lock = self.repl_write_lock().lock();
        // No manifest certification during replay (same rule as
        // `replay_wal`): the guard clears before the checkpoint.
        let _replay_guard = state.begin_replay();
        crate::manifest_recovery::clear_manifest_lsn_cache();
        self.recover_open_txs_from_wal()?;
        if state.needs_snapshot() {
            return Ok(0);
        }
        let mut applied = state.applied_seq();
        let seal_floor = state.seal_replay_floor();
        if seal_floor < applied {
            applied = seal_floor;
        }
        let first = wal.first_seq();
        if first > applied + 1 {
            applied = first - 1;
            state.set_applied(applied)?;
        }
        let mut count = 0usize;
        let mut skipped = 0usize;
        // First seq skipped for a damaged partition this boot: the
        // durable fence. Healthy records after it still apply in
        // memory (positional/idempotent on the next boot's replay),
        // but durable applied/synced, certification and retention
        // stay below it until the partition is restored/healed.
        let mut first_skip: Option<u64> = None;
        loop {
            let next = applied + 1;
            let last = wal.last_seq();
            if next > last {
                break;
            }
            let record = match wal.read_at(next)? {
                Some(r) => r,
                None => {
                    return Err(Error::LogGap(format!(
                        "WAL replay missing seq {next} (first={}, last={last})",
                        wal.first_seq(),
                    )));
                }
            };
            match self.apply_log_record_locked_from_wal(&record) {
                Ok(()) => {}
                Err(e) if checkpoint_refusal(&e, damaged_nonempty) => {
                    // Landed + published; only the trailing
                    // checkpoint refused on the damaged partition.
                    eprintln!(
                        "[repl] startup replay: record seq {} applied; its checkpoint refused \
                         on the damaged partition (#388): {e}",
                        record.seq
                    );
                }
                Err(e) if damaged_target_refusal(&e, damaged_nonempty) => {
                    // Fence durably BEFORE any retry/persist below:
                    // the blocked watermark caps every later persist
                    // this boot, and the marker makes the next boot
                    // rewind/replay from below this seq (#478).
                    if first_skip.is_none() {
                        first_skip = Some(record.seq);
                        self.damaged_skip_floor
                            .store(record.seq, std::sync::atomic::Ordering::SeqCst);
                        state.set_damaged_skip_floor(record.seq);
                        self.write_damaged_skip_marker(record.seq)?;
                    }
                    // A batch may mix healthy and damaged targets:
                    // retry entry by entry so the healthy entries
                    // still land (positional idempotence makes the
                    // re-apply of the pre-failure prefix safe).
                    let mut batch_entries: Vec<RecordKind> = Vec::new();
                    if let RecordKind::Batch { entries } = &record.kind {
                        if entries.len() > 1 {
                            batch_entries = entries.clone();
                        }
                    }
                    if !batch_entries.is_empty() {
                        for entry in batch_entries {
                            let sub = LogRecord {
                                seq: record.seq,
                                term: record.term,
                                leader: record.leader,
                                kind: entry,
                            };
                            match self.apply_log_record_locked_from_wal(&sub) {
                                Ok(()) => {}
                                Err(e2) if checkpoint_refusal(&e2, damaged_nonempty) => {
                                    eprintln!(
                                        "[repl] startup replay: Batch entry at seq {} applied; \
                                         its checkpoint refused on the damaged partition (#388): {e2}",
                                        record.seq
                                    );
                                }
                                Err(e2) if damaged_target_refusal(&e2, damaged_nonempty) => {
                                    skipped += 1;
                                    eprintln!(
                                        "[repl] startup replay: skipping Batch entry at seq {} \
                                         targeting a damaged partition (#472): {e2}",
                                        record.seq
                                    );
                                }
                                Err(e2) => return Err(e2),
                            }
                        }
                    } else {
                        skipped += 1;
                        eprintln!(
                            "[repl] startup replay: skipping record seq {} targeting a damaged \
                             partition (#472, durable watermarks fenced below it): {e}",
                            record.seq
                        );
                    }
                    // Deliberately no `set_applied(record.seq)` and
                    // no persist here: the durable applied/synced
                    // watermarks stay below the fence so this record
                    // replays after the partition is restored (#478).
                }
                Err(e) => return Err(e),
            }
            applied = record.seq;
            count += 1;
            if count > 10_000_000 {
                break;
            }
        }
        // Re-assert before the abort too: any persist from here on
        // must stay capped below the fence (the state fence is not
        // driven by tx settlement, so this is belt-and-suspenders).
        if let Some(fence) = first_skip {
            state.set_damaged_skip_floor(fence);
        }
        if state.is_write_allowed() {
            self.abort_open_txs()?;
        }
        drop(_replay_guard);
        if let Some(fence) = first_skip {
            // Skipped records remain: NO end-of-replay checkpoint
            // (it could certify/sync past the fence) and no durable
            // watermark advance. Re-assert the fence last (tx
            // settlement during the loop may have overwritten the
            // blocked watermark; the marker is the durable record
            // and the next boot rewinds/re-fences from it).
            self.damaged_skip_floor
                .store(fence, std::sync::atomic::Ordering::SeqCst);
            state.set_damaged_skip_floor(fence);
            eprintln!(
                "[repl] startup replay (#472): skipped {skipped} record(s) targeting damaged \
                 partition(s); durable watermarks fenced below seq {fence} until the partition \
                 is restored or healed (skipped records stay in the WAL and replay then)"
            );
            return Ok(count);
        }
        if applied > state.applied_seq() {
            state.set_applied(applied)?;
        }
        // A clean replay (no skip this boot — e.g. the partition was
        // restored since the fence was written): release the fence
        // BEFORE the checkpoint so certification may cover the
        // previously skipped seq, now applied for real.
        self.clear_damaged_skip_fence();
        if count > 0 {
            // The end-of-replay checkpoint certifies every dirty
            // partition; a still-damaged one can never certify
            // (#388) and must not fail the open it just survived.
            // Its old manifest/sidecar stay untouched, so recovery
            // keeps reporting the damage on every open.
            match self.checkpoint_applied() {
                Ok(()) => {}
                Err(e)
                    if checkpoint_refusal(&e, damaged_nonempty)
                        || damaged_target_refusal(&e, damaged_nonempty) =>
                {
                    eprintln!(
                        "[repl] startup replay (#472): end-of-replay checkpoint refused on the \
                         damaged partition; continuing without certifying it: {e}"
                    );
                }
                Err(e) => return Err(e),
            }
        }
        Ok(count)
    }

    /// Close handles for a root-directory swap (snapshot install), then
    /// rediscover tables after the swap. Catalog handles are dropped so
    /// mmaps/writers release the old files (required on Windows).
    pub(crate) fn close_for_snapshot_swap(&self) -> Result<()> {
        self.clear_tx_registry();
        {
            let mut catalog = match self.catalog.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            for handle in catalog.values() {
                handle.clear_disk_cache();
            }
            catalog.clear();
        }
        if let Backend::Disk { db } = self.backend() {
            db.close_symbol_writer()?;
            // The root directory itself is renamed next; the `.lock`
            // handle pointing into it must be released first
            // (Windows) and is reacquired in the new root on reopen.
            db.release_root_lock();
        }
        Ok(())
    }

    pub(crate) fn reopen_after_snapshot_swap(&self) -> Result<()> {
        if let Backend::Disk { db } = self.backend() {
            db.reacquire_root_lock()?;
            db.reload_symbols()?;
            // The incoming tree collapsed every tier onto the hot
            // root (placement state never travels in a snapshot):
            // forget this node's old placements so discovery reads
            // the collapsed tree. The node's own tier config and
            // policy stay and may re-tier partitions afterwards.
            db.tiers().collapse_to_hot();
            // #468: the tree under this root is new (or the old tree
            // was rolled back): drop verdicts computed against the
            // other tree and re-register damage read-only, so a
            // partition healed by this snapshot serves immediately
            // while damage in a restored old tree still refuses.
            db.refresh_damaged_partitions();
            // #472: a snapshot that heals every damaged partition
            // also retires the skip fence (the install path owns the
            // watermark base from here); a still-damaged tree keeps
            // it. The marker file itself did not travel with the
            // snapshot, so clearing is just the in-memory fence.
            if !db.damaged_nonempty() {
                self.clear_damaged_skip_fence();
            }
        }
        // The root was replaced wholesale: reload the durable sequence
        // high-water from the incoming tree. Without this a bootstrapped
        // follower keeps its old (possibly empty) in-memory marks and can
        // reissue ids after promotion (review issue 3). `load` is max-set
        // and invalidates blocks reserved against the old root.
        self.sequences.load()?;
        // Matview records of the incoming tree first (discovery
        // maps physical staging tables by them).
        self.load_matviews();
        self.discover_disk_tables()?;
        // The root was replaced wholesale: views reload from the
        // incoming tree's `.views/` (registry cleared first).
        self.load_views();
        // Same for user-defined functions (`.functions/`).
        self.load_functions();
        self.load_roles();
        // Same for secondary indexes (`.indexes/`).
        self.load_indexes();
        Ok(())
    }

    /// This engine's options.
    pub fn options(&self) -> EngineOptions {
        self.options.clone()
    }

    /// Whether storage attributes may be used by this engine's queries.
    pub fn use_attributes(&self) -> bool {
        self.options.use_attributes
    }

    /// Fsync the symbol dictionary and every column file of every
    /// disk table, making all writes applied so far power-loss
    /// durable. This is the explicit durability point for embedded
    /// (library-mode) disk engines opened without replication when
    /// `sync_on_commit` is `false`: batch writes, then call `sync`
    /// once per durability point instead of paying an fsync per
    /// statement. With the default `sync_on_commit: true` every
    /// autocommit write already syncs before returning, so an
    /// explicit call is only needed after direct `Table` appends.
    /// No-op for in-memory engines; replicated engines normally
    /// rely on the WAL sync instead.
    pub fn sync(&self) -> Result<()> {
        let handles: Vec<Arc<TableHandle>> = match self.catalog.read() {
            Ok(g) => g.values().cloned().collect(),
            Err(p) => p.into_inner().values().cloned().collect(),
        };
        for handle in &handles {
            handle.flush_disk()?;
        }
        Ok(())
    }

    /// Whether this engine's tables live on disk.
    pub fn is_on_disk(&self) -> bool {
        self.backend.is_disk()
    }

    /// Whether this (disk) engine was opened read-only because
    /// another process holds the data directory's writer lock.
    /// In-memory engines are never read-only in this sense.
    pub fn is_read_only(&self) -> bool {
        match self.backend() {
            Backend::Disk { db } => db.is_read_only(),
            Backend::Mem { .. } => false,
        }
    }

    /// Ban all writes until restart (see `write_ban` field): set when
    /// an atomic-COPY commit failed after partial byte moves and the
    /// rollback to allocated starts also failed, so physical state
    /// cannot be trusted. Idempotent; the first reason wins.
    pub(crate) fn ban_writes(&self, reason: String) {
        let mut slot = crate::lock(&self.write_ban_reason);
        if slot.is_none() {
            *slot = Some(reason);
        }
        self.write_ban
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether writes are currently banned (see [`Self::ban_writes`]).
    pub fn writes_banned(&self) -> bool {
        self.write_ban.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn write_ban_error(&self) -> Error {
        let reason = crate::lock(&self.write_ban_reason)
            .clone()
            .unwrap_or_else(|| "unspecified".to_string());
        Error::Repl(format!(
            "writes disabled until restart: COPY commit rollback failed ({reason}); \
             reads remain available"
        ))
    }

    pub(crate) fn check_writes_allowed(&self) -> Result<()> {
        if self.writes_banned() {
            Err(self.write_ban_error())
        } else {
            Ok(())
        }
    }

    /// The on-disk root, if this is an on-disk engine.
    pub fn root(&self) -> Option<&Path> {
        self.backend.root()
    }

    /// Whether a storage-tier move is in flight (R1: the throttled
    /// periodic checkpoint defers its filesystem-wide sync while a
    /// large MOVE copy has page cache filled).
    pub(crate) fn tier_move_in_progress(&self) -> bool {
        match self.backend() {
            crate::sql::catalog::Backend::Disk { db } => db.tiers().any_move_in_progress(),
            crate::sql::catalog::Backend::Mem { .. } => false,
        }
    }

    pub(crate) fn catalog(&self) -> &RwLock<BTreeMap<String, Arc<TableHandle>>> {
        &self.catalog
    }

    pub(crate) fn backend(&self) -> &Backend {
        &self.backend
    }

    /// Parse and execute exactly one SQL statement.
    pub fn execute(&self, sql: &str) -> Result<QueryResult> {
        Ok(self.execute_with_stats(sql)?.0)
    }

    /// Like [`Engine::execute`], but with an explicit session id for the
    /// session-local `currval` of design §10.6. pgwire gives each
    /// connection its own id; embedded callers without a session concept
    /// use [`sequences::DEFAULT_SESSION_ID`] via `execute` (all such calls
    /// then share one currval namespace, which is documented in the user
    /// guide). The guard is restored even when the statement fails.
    ///
    /// Session GUC lifetime (#195): `session_id` is pinned live for
    /// the duration of this call; between calls its `set_config`
    /// state is retained but evictable once more than the store cap
    /// (4096) other unpinned sessions intervene. Callers that hold a
    /// session open across many interleaved sessions pin it with
    /// [`Engine::register_guc_session`] and release it with
    /// [`Engine::unregister_guc_session`]; wire connections are pinned
    /// automatically at login until disconnect.
    pub fn execute_in_session(&self, sql: &str, session_id: u64) -> Result<QueryResult> {
        // RAII pin (#201): the guard unpins on every exit, including
        // unwind from a panic inside `execute`.
        let _pin = self.session_guc_pin_guard(session_id);
        let _session = sequences::enter_session(session_id);
        self.execute(sql)
    }

    /// Execute `sql` as a registered role session (`user` becomes the
    /// session identity for `session_id`); used by the wire frontend,
    /// the gateway tests, and embedded multi-user callers. Privilege
    /// enforcement applies exactly as for a wire login as `user`.
    /// Re-registering with the *same* user preserves a prior
    /// `SET ROLE` on this session (as a real connection would);
    /// a different `user` starts a fresh session identity.
    ///
    /// Pin lifetime (#201 audit): the pin taken by
    /// `register_role_session` on first registration is for the
    /// registration's lifetime (released by `clear_role_session`),
    /// not per call, so a panicking statement leaves exactly that
    /// one registration pin — no extra per-call pin exists to leak.
    pub fn execute_as_user(&self, sql: &str, session_id: u64, user: &str) -> Result<QueryResult> {
        if self.role_session_user(session_id).as_deref() != Some(user) {
            self.register_role_session(session_id, user);
        }
        let _session = sequences::enter_session(session_id);
        self.execute(sql)
    }

    /// Like [`Engine::execute_with_cancel`], with a session id for `currval`.
    pub fn execute_with_cancel_in_session(
        &self,
        sql: &str,
        token: Arc<CancelToken>,
        session_id: u64,
    ) -> Result<QueryResult> {
        // Same #195 pinning/lifetime as `execute_in_session`, and the
        // same RAII pin (#201) so a panic also unpins here.
        let _pin = self.session_guc_pin_guard(session_id);
        let _session = sequences::enter_session(session_id);
        self.execute_with_cancel(sql, token)
    }

    /// Like [`Engine::execute`], also returning per-query execution
    /// statistics (partitions scanned after pruning, rows scanned,
    /// columns opened). Every call is recorded in the metrics
    /// registry by statement kind (first keyword), result and
    /// latency; `INSERT` rows count as rows ingested.
    pub fn execute_with_stats(&self, sql: &str) -> Result<(QueryResult, ExecStats)> {
        self.execute_with_stats_token(sql, None)
    }

    /// Execute one statement cooperatively cancellable via `token`:
    /// the executor checks the token per partition / per chunk (never
    /// per row) and aborts with [`Error::Cancelled`] — freeing the
    /// calling thread within one chunk of the cancel — instead of
    /// running to completion. A write cancelled *before* it is
    /// logged/proposed applies nothing; once past that point it is
    /// not cancellable and completes (see `docs/PROTOCOL.md`).
    pub fn execute_with_cancel(&self, sql: &str, token: Arc<CancelToken>) -> Result<QueryResult> {
        Ok(self.execute_with_stats_token(sql, Some(token))?.0)
    }

    pub(crate) fn execute_with_stats_token(
        &self,
        sql: &str,
        token: Option<Arc<CancelToken>>,
    ) -> Result<(QueryResult, ExecStats)> {
        // Test/fault-inject only (#201): panic at entry, before any
        // statement-entry TLS is installed, to prove outer RAII guards
        // (the one-shot session pin) run on unwind.
        #[cfg(any(test, feature = "fault-inject"))]
        if consume_statement_panic_once() {
            panic!("injected statement panic (#201 test hook)");
        }
        let started = std::time::Instant::now();
        let kind = crate::ops::StatementKind::from_sql(sql);
        // A concurrent ALTER/RENAME (notably a Raft follower applying a
        // schema record) can retire the table handle this statement looked
        // up between lookup and use. The executor fails with a typed,
        // pre-write `SchemaChanged`; re-running the statement re-resolves
        // the handle from the catalog, just as PostgreSQL invalidates and
        // re-plans a cached plan after a schema change. Without this, a
        // real client racing an ALTER sees a spurious 40001 (the pgwire
        // layer retries too, but embedded/engine callers do not). The
        // bound keeps continuous schema churn finite; explicit
        // transactions are excluded because staged rows are bound to the
        // handle they were staged against and cannot be replayed.
        const SCHEMA_CHANGED_RESOLVE_RETRIES: u32 = 8;
        let mut attempt = 0u32;
        let outcome = loop {
            attempt += 1;
            match self.execute_with_stats_inner(sql, token.clone()) {
                // ONLY the catalog stale-handle failure is a plan-cache
                // miss: the handle was retired before this statement used
                // it, so no work was done and re-resolving is safe. Every
                // other `SchemaChanged` (ALTER/SEAL racing a DELETE scan,
                // commit-time layout changes) is a real abort the caller
                // must see — retrying it would commit against the wrong
                // generation and break the race contracts.
                Err(Error::SchemaChanged(ref msg))
                    if msg.contains("(stale handle)")
                        && attempt <= SCHEMA_CHANGED_RESOLVE_RETRIES
                        && !is_insert_select_statement(sql, kind)
                        && !self.explicit_tx_is_active_current() =>
                {
                    std::thread::yield_now();
                    continue;
                }
                other => break other,
            }
        };
        match outcome {
            Ok(v) => {
                // Library-mode durability (see `EngineOptions::
                // sync_on_commit`): a disk engine with no WAL
                // attached fsyncs before acking a write, so the
                // ack means the rows survive power loss.
                // Replicated engines skip this entirely — their
                // acks ride the WAL sync. Inside an explicit
                // block the staged rows are not on disk yet; the
                // sync happens at its COMMIT (kind == Commit,
                // evaluated after the block has ended).
                if self.options.sync_on_commit
                    && self.options.replication.is_none()
                    && self.is_on_disk()
                    && !self.is_read_only()
                    && (kind.is_write()
                        || matches!(
                            kind,
                            crate::ops::StatementKind::Commit | crate::ops::StatementKind::Other
                        ))
                    && (kind == crate::ops::StatementKind::Commit
                        || !self.explicit_tx_is_active_current())
                {
                    if let Err(e) = self.sync() {
                        self.metrics
                            .record_statement(kind, true, started.elapsed(), 0);
                        return Err(e);
                    }
                }
                let rows = match &v.0 {
                    QueryResult::Command { tag, rows_affected } if tag == "INSERT" => {
                        *rows_affected
                    }
                    _ => 0,
                };
                self.metrics
                    .record_statement(kind, false, started.elapsed(), rows);
                Ok(v)
            }
            Err(e) => {
                self.metrics
                    .record_statement(kind, true, started.elapsed(), 0);
                Err(e)
            }
        }
    }

    /// Opportunistic AUTO_REFRESH: at statement entry, refresh any
    /// matview whose interval elapsed since its last successful
    /// refresh. No background thread (an `Arc<Engine>`-owning thread
    /// would fight the engine lifecycle); the guard flag stops
    /// recursion and concurrent statements from double-refreshing.
    /// Best-effort: failures are logged and backed off per view, never
    /// fail the caller's statement. Skipped inside explicit transaction
    /// blocks and on read-only/replica roles.
    pub(crate) fn maybe_matview_auto_refresh(&self, sql: &str) {
        if self.explicit_tx_is_active_current() {
            return;
        }
        if let Some(state) = self.replication() {
            if !state.is_write_allowed() {
                return;
            }
        }
        let upper = sql.to_ascii_uppercase();
        if upper.contains("REFRESH") || upper.contains("MATERIALIZED") {
            return;
        }
        let now = matview::now_ms();
        let backoff = self
            .matview_auto_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let due: Vec<String> = self
            .all_matview_defs()
            .into_iter()
            .filter(|d| {
                let interval_due = d
                    .auto_refresh_secs
                    .map(|s| {
                        s > 0 && now >= d.last_refresh_ms.saturating_add(s.saturating_mul(1000))
                    })
                    .unwrap_or(false);
                if !interval_due {
                    return false;
                }
                let key = d.name.to_ascii_lowercase();
                !backoff.get(&key).is_some_and(|&next| now < next)
            })
            .map(|d| d.name)
            .collect();
        drop(backoff);
        if due.is_empty() {
            return;
        }
        if self
            .matview_auto_running
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        for name in &due {
            let escaped = name.replace('"', "\"\"");
            match self.execute(&format!("REFRESH MATERIALIZED VIEW \"{escaped}\"")) {
                Ok(_) => {
                    self.clear_matview_auto_backoff(name);
                }
                Err(e) => {
                    #[cfg(any(test, feature = "fault-inject"))]
                    MATVIEW_AUTO_REFRESH_FAILURES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    eprintln!("warning: AUTO_REFRESH of materialized view {name:?} failed: {e}");
                    let retry_at =
                        matview::now_ms().saturating_add(matview::AUTO_REFRESH_FAILURE_BACKOFF_MS);
                    self.matview_auto_backoff
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(name.to_ascii_lowercase(), retry_at);
                }
            }
        }
        self.matview_auto_running
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Clear the AUTO_REFRESH failure backoff for `name` (successful
    /// refresh or explicit REFRESH resets the retry clock).
    pub(crate) fn clear_matview_auto_backoff(&self, name: &str) {
        self.matview_auto_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&name.to_ascii_lowercase());
    }

    fn execute_with_stats_inner(
        &self,
        sql: &str,
        token: Option<Arc<CancelToken>>,
    ) -> Result<(QueryResult, ExecStats)> {
        let prev_identity = self.begin_statement_identity()?;
        let (prev_guc, op_ceiling) = self.enter_statement_guc();
        let outcome = self.execute_with_stats_inner_impl(sql, token);
        Self::leave_statement_guc(prev_guc, op_ceiling);
        roles::clear_identity_snapshot(prev_identity);
        outcome
    }

    fn execute_with_stats_inner_impl(
        &self,
        sql: &str,
        token: Option<Arc<CancelToken>>,
    ) -> Result<(QueryResult, ExecStats)> {
        cancel::check_token(token.as_deref())?;
        #[cfg(any(test, feature = "fault-inject"))]
        if consume_stale_handle_once() {
            return Err(Error::SchemaChanged(
                "table \"t\" schema changed (stale handle); retry the statement".to_string(),
            ));
        }
        self.maybe_matview_auto_refresh(sql);
        if crate::ops::StatementKind::from_sql(sql).is_write()
            || sql.trim_start().to_ascii_uppercase().starts_with("REFRESH")
        {
            self.check_writes_allowed()?;
        }
        if let Some(r) = self.try_tz_statement(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_repl_show(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_tier_statement(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_lock_table(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_verify_table(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_wait_for_seq_text(sql, token.as_deref())? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_pg_get_serial_sequence(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_role_statement(sql, token.as_deref()) {
            return Ok((r?, ExecStats::default()));
        }
        // Phase 7b fast INSERT: literal VALUES templates bypass
        // sqlparser/planner and append straight into typed columns.
        // Shapes outside the template grammar fall back below. Inside
        // an explicit transaction block the fast path is skipped
        // entirely: the statement must stage, not append
        // (the transactions design notes). Autocommit pays one relaxed atomic load.
        let fast_insert = if self.explicit_tx_is_active_current() {
            None
        } else {
            exec::try_fast_insert(self, sql, &[], &[], token.as_deref())
        };
        if let Some(res) = fast_insert {
            let rows = res?;
            return Ok((
                QueryResult::Command {
                    tag: "INSERT".to_string(),
                    rows_affected: rows,
                },
                ExecStats::default(),
            ));
        }
        let (mut stmt, extras) = self.parse_one(sql)?;
        let overlay = pg_compat::maybe_refresh(self, sql)?;
        pg_compat::rewrite_statement_maybe(self, &mut stmt, sql)?;
        // N4b: evaluate sequence functions against the leader allocator and
        // the session's currval, replacing them with integer literals before
        // the planner sees them. This must happen after the read-only fast
        // paths above so a `SELECT nextval(...)` on a follower is refused.
        let touched = seq_functions::rewrite(self, &mut stmt, sequences::current_session_id())?;
        let (result, stats) = self.execute_parsed(&stmt, extras, token, overlay)?;
        if touched {
            // A SELECT has no INSERT commit path to drain pending sequence
            // operations into the WAL; do it here, under the write lock.
            seq_functions::flush_pending(self)?;
        }
        Ok((result, stats))
    }

    /// `LOCK TABLE ... [IN <mode> MODE] [NOWAIT]`: accepted as a
    /// no-op (this engine has no lock-conflict semantics to honor;
    /// pg_dump issues ACCESS SHARE locks before reading table data,
    /// and refusing the statement would abort the dump). For a
    /// registered wire identity the PostgreSQL prerequisites apply:
    /// inside a transaction block or `25P01`, plus the per-mode
    /// table privilege and schema USAGE. The unregistered embedded
    /// path keeps the historical no-op acknowledgement.
    fn try_lock_table(&self, sql: &str) -> Result<Option<QueryResult>> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_ascii_lowercase();
        let Some(rest) = lower.strip_prefix("lock") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let rest = rest.trim();
        let rest = rest.strip_prefix("table").unwrap_or(rest).trim_start();
        if rest.is_empty() {
            return Ok(None);
        }
        let (tables_part, mode) = match rest.find(" in ") {
            Some(i) => {
                let mut m = rest[i + 4..].trim().trim_end_matches("nowait").trim();
                if let Some(stripped) = m.strip_suffix(" mode") {
                    m = stripped.trim();
                }
                (
                    &rest[..i],
                    if m.is_empty() {
                        "ACCESS EXCLUSIVE".to_string()
                    } else {
                        m.split_whitespace().collect::<Vec<_>>().join(" ")
                    },
                )
            }
            None => (rest, "ACCESS EXCLUSIVE".to_string()),
        };
        let tables: Vec<String> = tables_part
            .split(',')
            .map(|t| {
                let t = t.trim().trim_matches('"').trim_end_matches(';').trim();
                t.rsplit('.')
                    .next()
                    .unwrap_or(t)
                    .trim_matches('"')
                    .to_string()
            })
            .filter(|t| !t.is_empty())
            .collect();
        if let Some(ident) = roles::identity_snapshot() {
            if ident.registered {
                if !self.explicit_tx_is_active_current() {
                    return Err(Error::NoActiveTransaction(
                        "LOCK TABLE can only be used in transaction blocks".to_string(),
                    ));
                }
                if self.enforcement_active(&ident) {
                    let sid = sequences::current_session_id();
                    self.check_lock_table_privileges(sid, &tables, &mode)?;
                }
            }
        }
        Ok(Some(QueryResult::Command {
            tag: "LOCK TABLE".to_string(),
            rows_affected: 0,
        }))
    }

    /// `SHOW esuyo_applied_seq|esuyo_last_write_seq|esuyo_status|...`
    /// at the engine level (the PG server handles SHOW itself too).
    fn try_repl_show(&self, sql: &str) -> Result<Option<QueryResult>> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_ascii_lowercase();
        let Some(rest) = lower.strip_prefix("show") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let name = rest.trim().trim_matches('"');
        if !matches!(
            name,
            "esuyo_applied_seq"
                | "esuyo_last_write_seq"
                | "esuyo_status"
                | "esuyo_role"
                | "esuyo_term"
                | "esuyo_replication"
        ) {
            return Ok(None);
        }
        let value = match self.replication() {
            Some(s) => match name {
                "esuyo_applied_seq" => s.applied_seq().to_string(),
                "esuyo_last_write_seq" => s.last_write_seq().to_string(),
                "esuyo_role" => s.role().as_str().to_string(),
                "esuyo_term" => s.term().to_string(),
                _ => s.status_text(),
            },
            None => {
                // Standalone (no replication state attached) on a
                // disk tree: report the position recorded in the
                // tree's `.repl_state` (a restored online/incremental
                // backup seeds applied/synced/last-write there)
                // instead of a hard-coded 0, so a restored tree does
                // not misreport itself as being at seq 0. Absent or
                // unparsable file keeps the historical 0.
                let seeded = self
                    .root()
                    .and_then(|r| std::fs::read_to_string(r.join(".repl_state")).ok());
                let get_num = |key: &str| -> String {
                    seeded
                        .as_deref()
                        .and_then(|t| t.lines().find_map(|l| l.strip_prefix(&format!("{key}="))))
                        .map(|v| v.trim().to_string())
                        .filter(|v| v.parse::<u64>().is_ok())
                        .unwrap_or_else(|| "0".to_string())
                };
                match name {
                    "esuyo_applied_seq" => get_num("applied_seq"),
                    "esuyo_last_write_seq" => get_num("last_write_seq"),
                    "esuyo_term" => get_num("term"),
                    "esuyo_role" => "standalone".to_string(),
                    _ => "role=standalone".to_string(),
                }
            }
        };
        let rs = ResultSet::from_rows(
            vec![name.to_string()],
            &[SqlType::Text],
            vec![vec![Value::Text(value)]],
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }

    /// The storage-tier registry of a disk engine (`None` in memory).
    pub fn tier_registry(&self) -> Option<std::sync::Arc<crate::tiering::TierRegistry>> {
        match self.backend() {
            Backend::Disk { db } => Some(db.tiers().clone()),
            Backend::Mem { .. } => None,
        }
    }

    /// Acquire per-date layout guards for every live partition of
    /// `table` (sorted by date), excluding concurrent MOVE of those
    /// dates while a layout-mutating operation runs. No-op in memory.
    pub(crate) fn layout_guards_for_table(
        &self,
        table: &str,
    ) -> Vec<crate::tiering::TierLayoutGuard> {
        let Some(tiers) = self.tier_registry() else {
            return Vec::new();
        };
        // R5: hot-only (no tier to move to) — no layout fence can
        // ever be contended, so hand out no guards.
        if tiers.is_hot_only() {
            return Vec::new();
        }
        let dates: Vec<crate::types::Date> = tiers
            .live_table_partition_dirs(table)
            .into_iter()
            .map(|(d, _)| d)
            .collect();
        tiers.begin_layout_dates(&dates)
    }

    /// Whether the calling thread holds any tier write guard for this
    /// engine's registry (used to defer layout-touching drains).
    pub(crate) fn tier_write_guard_held_any(&self) -> bool {
        self.tier_registry()
            .is_some_and(|t| t.holds_any_write_guard_on_thread())
    }

    /// Acquire tier write guards for a set of dates in ascending order
    /// (deduped). No-op in memory. Used by explicit transaction and
    /// DELETE/UPDATE commit paths that write partitions directly.
    pub(crate) fn tier_write_guards(
        &self,
        dates: impl IntoIterator<Item = crate::types::Date>,
    ) -> Result<Vec<crate::tiering::TierWriteGuard>> {
        let Some(tiers) = self.tier_registry() else {
            return Ok(Vec::new());
        };
        // R5: hot-only registries fence nothing (`begin_write`
        // guards there are inert), so skip the sort/dedup and the
        // per-date guard construction entirely.
        if tiers.is_hot_only() {
            return Ok(Vec::new());
        }
        let mut unique: Vec<crate::types::Date> = dates.into_iter().collect();
        unique.sort();
        unique.dedup();
        let mut guards = Vec::with_capacity(unique.len());
        for date in unique {
            guards.push(tiers.begin_write(date)?);
        }
        Ok(guards)
    }

    /// Tier introspection rows `(partition, tier, bytes, rows)` for
    /// `SHOW TIERS` and the `pg_tier_partitions` view: one row per
    /// date, bytes from the live date tree, rows summed over tables.
    pub(crate) fn tier_rows(&self) -> Result<Vec<(String, String, i64, i64)>> {
        let Some(tiers) = self.tier_registry() else {
            return Ok(Vec::new());
        };
        let catalog = self
            .catalog()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = Vec::new();
        for info in tiers.list_partitions() {
            let mut rows: i64 = 0;
            for handle in catalog.values() {
                if handle.is_in_memory() {
                    continue;
                }
                if handle.list_dates()?.contains(&info.date) {
                    rows += handle.row_count_for_date(info.date)? as i64;
                }
            }
            out.push((
                info.date.to_string(),
                info.tier,
                info.bytes.min(i64::MAX as u64) as i64,
                rows,
            ));
        }
        Ok(out)
    }

    /// Storage-tiering statements (`MOVE PARTITION(S) …`,
    /// `SET TIER POLICY …`, `SHOW TIERS`) at the engine level,
    /// before the general parser: moves are NODE-LOCAL and must
    /// never enter the WAL/Raft log, so they are handled here and
    /// never reach `execute_parsed`.
    /// Require ownership of every (disk) table holding `date` — the
    /// authorization one whole-date move needs. Superuser when no
    /// table holds the date. Caller handles the superuser fast path
    /// identically; `require_owner` itself also passes superusers.
    fn require_owner_of_every_table_on_date(
        &self,
        ident: &roles::IdentitySnapshot,
        date: &crate::types::Date,
    ) -> Result<()> {
        let mut tables: Vec<String> = Vec::new();
        {
            let catalog = self
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for handle in catalog.values() {
                if handle.is_in_memory() {
                    continue;
                }
                if handle.list_dates()?.contains(date) {
                    tables.push(handle.name().to_string());
                }
            }
        }
        if tables.is_empty() {
            return self.require_superuser(ident, "move partition");
        }
        for t in &tables {
            self.require_owner(ident, t, t)?;
        }
        Ok(())
    }

    /// Privilege gate for tier statements, which are handled ahead of
    /// the planner and therefore never pass through `authorize()`.
    /// `SHOW TIERS` and `SET TIER POLICY` are superuser-only (they
    /// disclose or change global placement); `MOVE PARTITION` needs
    /// the owner of every table holding that date (superuser when no
    /// table does); `MOVE PARTITIONS ... TABLE t` selects dates via
    /// `t` but placement still moves the whole date, so it needs the
    /// owner of `t` AND the owner of every table holding each
    /// selected date (superuser escape hatch kept); the unfiltered
    /// age form is superuser-only. Denials are
    /// `Error::PermissionDenied` (42501), checked before any layout
    /// change. Unregistered embedded callers keep the historical
    /// bootstrap-superuser semantics (enforcement inactive), exactly
    /// as for planner-checked statements.
    fn require_tier_statement_privileges(
        &self,
        stmt: &crate::tiering::TierStatement,
    ) -> Result<()> {
        let ident = roles::current_identity();
        if !self.enforcement_active(&ident) {
            return Ok(());
        }
        match stmt {
            crate::tiering::TierStatement::ShowTiers => {
                self.require_superuser(&ident, "show tiers")
            }
            crate::tiering::TierStatement::SetPolicy(_) => {
                self.require_superuser(&ident, "set tier policy")
            }
            crate::tiering::TierStatement::MovePartition { date, .. } => {
                if ident.superuser {
                    Ok(())
                } else {
                    self.require_owner_of_every_table_on_date(&ident, date)
                }
            }
            crate::tiering::TierStatement::MoveOlderThan {
                days,
                tier: target,
                table: Some(t),
            } => {
                if ident.superuser {
                    return Ok(());
                }
                let canonical = {
                    let catalog = self
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    catalog
                        .get(t)
                        .or_else(|| catalog.get(&t.to_ascii_lowercase()))
                        .map(|h| h.name().to_string())
                };
                let tname = canonical.as_deref().unwrap_or(t);
                self.require_owner(&ident, tname, tname)?;
                // The executor uses `t` only to SELECT dates and then
                // moves the WHOLE date directory (documented
                // whole-date placement), so every date this statement
                // would move needs the same authorization as
                // MOVE PARTITION — checked up front, before any
                // layout change. Selection mirrors the executor:
                // non-stamp dates older than the cutoff, not already
                // on the target tier, holding rows for `t`.
                let Some(tiers) = self.tier_registry() else {
                    return Ok(());
                };
                let handle = {
                    let catalog = self
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    catalog.get(tname).cloned()
                };
                // Missing table: the executor errors TableNotFound
                // before moving anything; nothing to authorize here.
                let Some(handle) = handle else {
                    return Ok(());
                };
                let cutoff =
                    crate::tiering::date_to_days(crate::tiering::today_date_local()) - *days as i64;
                for info in tiers.list_partitions() {
                    if crate::tiering::is_schema_stamp_date(info.date) {
                        continue;
                    }
                    if crate::tiering::date_to_days(info.date) >= cutoff {
                        continue;
                    }
                    if info.tier == *target {
                        continue;
                    }
                    if !(handle.list_dates()?.contains(&info.date)
                        && handle.row_count_for_date(info.date)? > 0)
                    {
                        continue;
                    }
                    self.require_owner_of_every_table_on_date(&ident, &info.date)?;
                }
                Ok(())
            }
            crate::tiering::TierStatement::MoveOlderThan { table: None, .. } => {
                self.require_superuser(&ident, "move partitions without a TABLE filter")
            }
        }
    }

    fn try_tier_statement(&self, sql: &str) -> Result<Option<QueryResult>> {
        let Some(stmt) = crate::tiering::parse_tier_statement(sql) else {
            return Ok(None);
        };
        let stmt = stmt?;
        self.require_tier_statement_privileges(&stmt)?;
        // Tier moves are node-local multi-file layout changes that
        // never enter the WAL, so they cannot be staged, published
        // or rolled back with an explicit transaction: executing
        // one mid-block would move files under the transaction's
        // staged rows and could poison commit/replay against the
        // old layout. Refuse with a clear error (SQLSTATE 25001
        // on the wire) instead of the publish-first treatment DDL
        // gets. SHOW TIERS is a pure read and stays allowed.
        let layout_statement = matches!(
            stmt,
            crate::tiering::TierStatement::MovePartition { .. }
                | crate::tiering::TierStatement::MoveOlderThan { .. }
                | crate::tiering::TierStatement::SetPolicy(_)
        );
        if layout_statement && self.explicit_tx_is_active_current() {
            return Err(Error::TypeError(
                "tier layout statement (MOVE PARTITION / SET TIER POLICY) cannot run \
                 inside an explicit transaction; commit or roll back first, then \
                 issue it outside the transaction"
                    .to_string(),
            ));
        }
        let cmd = |tag: &str, rows: u64| {
            Ok(Some(QueryResult::Command {
                tag: tag.to_string(),
                rows_affected: rows,
            }))
        };
        let db = match self.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => {
                return Err(Error::Unsupported(
                    "storage tiering requires an on-disk engine".to_string(),
                ));
            }
        };
        let tiers = db.tiers().clone();
        // Inside-fence authorization re-check for moves (TOCTOU):
        // the gate above ran before the copy, during which a
        // foreign table could gain rows on the date and be
        // relocated by the catch-up. Re-running the per-date owner
        // requirement inside the finalization fence (writers
        // drained/queued, so the date's table set is stable)
        // aborts the move before catch-up/switch on a denial.
        // Superuser and enforcement-inactive callers pass, exactly
        // as in the gate.
        let tier_ident = roles::current_identity();
        let finalize_check: &(dyn Fn(crate::types::Date) -> Result<()> + Send + Sync) = &|date| {
            if !self.enforcement_active(&tier_ident) || tier_ident.superuser {
                return Ok(());
            }
            self.require_owner_of_every_table_on_date(&tier_ident, &date)
        };
        match stmt {
            crate::tiering::TierStatement::ShowTiers => {
                let rows = self.tier_rows()?;
                let rs = ResultSet::from_rows(
                    vec![
                        "partition".to_string(),
                        "tier".to_string(),
                        "bytes".to_string(),
                        "rows".to_string(),
                    ],
                    &[SqlType::Text, SqlType::Text, SqlType::Long, SqlType::Long],
                    rows.into_iter()
                        .map(|(p, t, b, r)| {
                            vec![
                                Value::Text(p),
                                Value::Text(t),
                                Value::Long(b),
                                Value::Long(r),
                            ]
                        })
                        .collect(),
                )?;
                Ok(Some(QueryResult::Rows(rs)))
            }
            crate::tiering::TierStatement::MovePartition { date, tier } => {
                // #307: moving a date with no partition directory in
                // any tier is a no-op success (0), creating nothing —
                // the target tier is still validated first, and the
                // schema-stamp sentinel keeps its loud refusal in
                // `move_date` below.
                let _ = tiers.require_tier(&tier)?;
                if !crate::tiering::is_schema_stamp_date(date)
                    && !tiers
                        .all_roots()
                        .iter()
                        .any(|r| r.join(date.to_string()).is_dir())
                {
                    return cmd("MOVE", 0);
                }
                // Drop cached partition templates first: they hold
                // reader pins on the source location, which would
                // defer the source deletion for the cache's lifetime.
                // In-flight snapshots keep their own clones/pins.
                {
                    let catalog = self
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    for handle in catalog.values() {
                        handle.invalidate_date_bg(date);
                    }
                }
                let opts = crate::tiering::MoveOptions {
                    rate_bytes_per_sec: self.options.tier_move_rate_bytes_per_sec,
                    finalize_check: Some(finalize_check),
                    ..Default::default()
                };
                // #476 barrier: moving finalizes/seals the date's
                // partitions locally (no WAL record), materializing
                // live overlays into the moved body. Certify first
                // when overlays are live, so a kill after the move
                // cannot replay pre-move appends into the sealed
                // body on restart. Overlay-free moves stay deferred.
                // The risk probe is the cheap file-state pair
                // (live UPDATE overlay / tombstone waste): a full
                // snapshot here would pin partition templates and
                // block writers ahead of the move fence.
                if self.replication().is_some() {
                    let risky = {
                        let catalog = self
                            .catalog()
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        catalog.values().any(|h| {
                            h.partition_has_live_update(date).unwrap_or(false)
                                || h.vacuum_waste_for_date(date)
                                    .and_then(Result::ok)
                                    .is_some_and(|(_, deleted, _)| deleted > 0)
                        })
                    };
                    if risky {
                        self.checkpoint_applied()?;
                    }
                }
                let outcome = db.move_partition(date, &tier, opts)?;
                cmd("MOVE", if outcome.already_there { 0 } else { 1 })
            }
            crate::tiering::TierStatement::MoveOlderThan { days, tier, table } => {
                // M13: validate the target tier before selecting dates
                // (an empty match must not silently accept a bad tier).
                let tier = tiers.require_tier(&tier)?;
                // M14: cutoff follows the session time zone, not UTC.
                let cutoff =
                    crate::tiering::date_to_days(crate::tiering::today_date_local()) - days as i64;
                let opts = crate::tiering::MoveOptions {
                    rate_bytes_per_sec: self.options.tier_move_rate_bytes_per_sec,
                    finalize_check: Some(finalize_check),
                    ..Default::default()
                };
                // TABLE filter: only dates that actually hold rows for
                // the named table (creation stamps an empty schema dir
                // into every date, so mere directory presence would
                // match partitions the table never wrote to).
                let table_handle = match &table {
                    Some(t) => {
                        let catalog = self
                            .catalog()
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        let handle = catalog
                            .get(t)
                            .or_else(|| catalog.get(&t.to_lowercase()))
                            .cloned();
                        match handle {
                            Some(h) => Some(h),
                            None => return Err(Error::TableNotFound(t.clone())),
                        }
                    }
                    None => None,
                };
                let mut moved = 0u64;
                for info in tiers.list_partitions() {
                    if crate::tiering::is_schema_stamp_date(info.date) {
                        continue;
                    }
                    if crate::tiering::date_to_days(info.date) >= cutoff {
                        continue;
                    }
                    if info.tier == tier {
                        continue;
                    }
                    if let Some(handle) = &table_handle {
                        let has_rows = handle.list_dates()?.contains(&info.date)
                            && handle.row_count_for_date(info.date)? > 0;
                        if !has_rows {
                            continue;
                        }
                    }
                    {
                        let catalog = self
                            .catalog()
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        for handle in catalog.values() {
                            handle.invalidate_date_bg(info.date);
                        }
                    }
                    // #476 barrier (see MovePartition arm): certify
                    // overlay-carrying partitions before the move.
                    if self.replication().is_some() {
                        let risky = {
                            let catalog = self
                                .catalog()
                                .read()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            catalog.values().any(|h| {
                                h.partition_has_live_update(info.date).unwrap_or(false)
                                    || h.vacuum_waste_for_date(info.date)
                                        .and_then(Result::ok)
                                        .is_some_and(|(_, deleted, _)| deleted > 0)
                            })
                        };
                        if risky {
                            self.checkpoint_applied()?;
                        }
                    }
                    let outcome = tiers.move_date(info.date, &tier, opts)?;
                    if !outcome.already_there {
                        moved += 1;
                    }
                }
                cmd("MOVE", moved)
            }
            crate::tiering::TierStatement::SetPolicy(policy) => {
                tiers.set_policy(policy)?;
                tiers.ensure_mover_started(
                    self.options.tier_policy_scan_secs,
                    self.options.tier_move_rate_bytes_per_sec,
                );
                cmd("SET", 0)
            }
        }
    }

    /// `VERIFY TABLE <name>` (F3, durability audit): check every
    /// partition's column files against its `.checksums` sidecar,
    /// returning one `(partition, column, status)` row per column
    /// file. Statuses: `ok`, `ok-prefix` (recorded prefix matches,
    /// uncheckpointed tail present), `mismatch` (bit rot in
    /// checkpointed bytes), `shorter-than-recorded`,
    /// `missing-file`, `unverified` (no sidecar/entry yet),
    /// `sidecar-corrupt`, and `in-memory` for mem tables.
    /// Read-only; any other shape falls through to the real parser.
    fn try_verify_table(&self, sql: &str) -> Result<Option<QueryResult>> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_ascii_lowercase();
        let Some(rest) = lower.strip_prefix("verify") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let Some(rest) = rest.trim_start().strip_prefix("table") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let name = rest.trim().trim_matches('"');
        if name.is_empty() || name.contains(|c: char| c.is_whitespace() || c == ';') {
            return Ok(None);
        }
        let handle = self.lookup_table(name)?;
        let mut rows: Vec<Vec<Value>> = Vec::new();
        for date in handle.list_dates()? {
            let partition = date.to_string();
            if handle.is_in_memory() {
                rows.push(vec![
                    Value::Text(partition),
                    Value::Text(String::new()),
                    Value::Text("in-memory".to_string()),
                ]);
                continue;
            }
            let Some(root) = self.root() else {
                // Disk handle without a root: nothing on disk to check.
                continue;
            };
            // Tier-aware: the live copy may sit in a warm/cold root.
            let part_root = match self.tier_registry() {
                Some(tiers) => tiers.date_root(date)?.join(handle.name()),
                None => crate::tiering::date_root_on_disk(root, date)?.join(handle.name()),
            };
            let storage = crate::partition::resolve_storage_dir(&part_root);
            let report =
                crate::partition::verify_partition_checksums_report(&storage, handle.schema())?;
            if let crate::partition::ChecksumsSidecarState::Corrupt(detail) = &report.sidecar {
                rows.push(vec![
                    Value::Text(partition),
                    Value::Text(String::new()),
                    Value::Text(format!("sidecar-corrupt: {detail}")),
                ]);
                continue;
            }
            for (column, status) in &report.columns {
                rows.push(vec![
                    Value::Text(partition.clone()),
                    Value::Text(column.clone()),
                    Value::Text(status.label().to_string()),
                ]);
            }
        }
        let rs = ResultSet::from_rows(
            vec![
                "partition".to_string(),
                "column".to_string(),
                "status".to_string(),
            ],
            &[SqlType::Text, SqlType::Text, SqlType::Text],
            rows,
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }

    /// `SET [SESSION|LOCAL] TIME ZONE …`, `SET timezone …`,
    /// `RESET TIME ZONE|timezone`, `SHOW TIME ZONE|timezone` for the
    /// embedded API: the session zone lives in `tz`'s thread-local
    /// (the pgwire server enters its per-connection zone around each
    /// blocking call instead). Anything else falls through.
    fn try_tz_statement(&self, sql: &str) -> Result<Option<QueryResult>> {
        fn first(s: &str) -> (&str, &str) {
            let s = s.trim_start();
            match s.find(|c: char| c.is_whitespace()) {
                Some(p) => (&s[..p], s[p..].trim_start()),
                None => (s, ""),
            }
        }
        fn strip_value_prefix(mut rest: &str) -> &str {
            if let Some(r) = rest.strip_prefix('=') {
                return r.trim_start();
            }
            let (w, after) = first(rest);
            if w.eq_ignore_ascii_case("to") {
                rest = after;
            }
            rest
        }
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let (word, mut rest) = first(trimmed);
        let tag = |t: &str| {
            Ok(Some(QueryResult::Command {
                tag: t.to_string(),
                rows_affected: 0,
            }))
        };
        if word.eq_ignore_ascii_case("set") {
            let (w, after) = first(rest);
            if w.eq_ignore_ascii_case("session") || w.eq_ignore_ascii_case("local") {
                rest = after;
            }
            let (w1, after1) = first(rest);
            if w1.eq_ignore_ascii_case("is_superuser") {
                return Err(crate::error::Error::ParameterCannotBeChanged(
                    "parameter \"is_superuser\" cannot be changed".into(),
                ));
            }
            // SET intervalstyle / datestyle: validate
            // eagerly (22023-style error) instead of accepting bogus
            // values silently.
            if w1.eq_ignore_ascii_case("intervalstyle") || w1.eq_ignore_ascii_case("datestyle") {
                let value = strip_value_prefix(after1);
                let name = value.trim().trim_matches(|c| c == '\'' || c == '"');
                if name.eq_ignore_ascii_case("default") {
                    if w1.eq_ignore_ascii_case("intervalstyle") {
                        tz::set_current_interval_style(tz::IntervalStyle::Postgres);
                    } else {
                        tz::set_current_datestyle("ISO, MDY");
                    }
                } else if w1.eq_ignore_ascii_case("intervalstyle") {
                    match tz::canonical_intervalstyle(name) {
                        Some(c) => {
                            tz::set_current_interval_style(
                                tz::IntervalStyle::parse(&c).unwrap_or(tz::IntervalStyle::Postgres),
                            );
                        }
                        None => {
                            return Err(crate::error::Error::TypeError(format!(
                                "invalid value for parameter \"intervalstyle\": \"{name}\""
                            )))
                        }
                    }
                } else {
                    match tz::canonical_datestyle(name) {
                        Some(c) => tz::set_current_datestyle(&c),
                        None => {
                            return Err(crate::error::Error::TypeError(format!(
                                "invalid value for parameter \"datestyle\": \"{name}\""
                            )))
                        }
                    }
                }
                return tag("SET");
            }
            let zone_value: Option<&str> = if w1.eq_ignore_ascii_case("time") {
                let (w2, after2) = first(after1);
                if w2.eq_ignore_ascii_case("zone") {
                    Some(strip_value_prefix(after2))
                } else {
                    None
                }
            } else if w1.eq_ignore_ascii_case("timezone") {
                Some(strip_value_prefix(after1))
            } else {
                None
            };
            let Some(value) = zone_value else {
                return Ok(None);
            };
            let name = value.trim().trim_matches(|c| c == '\'' || c == '"');
            if name.eq_ignore_ascii_case("default") {
                tz::set_current_zone("UTC")?;
            } else if let Some(offset_name) = tz::zone_name_from_interval_text(value) {
                // `SET TIME ZONE INTERVAL '5 hours'` (PostgreSQL form).
                tz::set_current_zone(&offset_name)?;
            } else {
                tz::set_current_zone(name)?;
            }
            return tag("SET");
        }
        if word.eq_ignore_ascii_case("reset") {
            let (w, after) = first(rest);
            if w.eq_ignore_ascii_case("session") || w.eq_ignore_ascii_case("local") {
                rest = after;
            }
            let (w1, after1) = first(rest);
            if w1.eq_ignore_ascii_case("is_superuser") {
                return Err(crate::error::Error::ParameterCannotBeChanged(
                    "parameter \"is_superuser\" cannot be changed".into(),
                ));
            }
            let is_tz = w1.eq_ignore_ascii_case("timezone")
                || (w1.eq_ignore_ascii_case("time")
                    && first(after1).0.eq_ignore_ascii_case("zone"));
            if w1.eq_ignore_ascii_case("intervalstyle") {
                tz::set_current_interval_style(tz::IntervalStyle::Postgres);
                session_guc::current_reset(Some("intervalstyle"));
                return tag("RESET");
            }
            if w1.eq_ignore_ascii_case("datestyle") {
                tz::set_current_datestyle("ISO, MDY");
                session_guc::current_reset(Some("datestyle"));
                return tag("RESET");
            }
            if w1.eq_ignore_ascii_case("all") && after1.trim().is_empty() {
                // Embedded `RESET ALL`: forget this session's
                // set_config values too (#176 store).
                session_guc::current_reset(None);
                return tag("RESET");
            }
            if !is_tz {
                // `RESET ROLE` / `RESET SESSION AUTHORIZATION` are
                // engine-owned identity statements: fall through to
                // `try_role_statement` instead of resetting a GUC
                // named "role"/"authorization".
                if w1.eq_ignore_ascii_case("role") || w1.eq_ignore_ascii_case("authorization") {
                    return Ok(None);
                }
                // Embedded generic `RESET <name>` for values installed
                // by set_config in this session (#176 store).
                let name = w1.trim().trim_matches('"').to_ascii_lowercase();
                if !name.is_empty() && after1.trim().is_empty() {
                    session_guc::current_reset(Some(&name));
                    return tag("RESET");
                }
                return Ok(None);
            }
            tz::set_current_zone("UTC")?;
            session_guc::current_reset(Some("timezone"));
            return tag("RESET");
        }
        if word.eq_ignore_ascii_case("show") {
            let (w1, after1) = first(rest);
            let is_tz = w1.eq_ignore_ascii_case("timezone")
                || (w1.eq_ignore_ascii_case("time")
                    && first(after1).0.eq_ignore_ascii_case("zone"));
            if w1.eq_ignore_ascii_case("intervalstyle") || w1.eq_ignore_ascii_case("datestyle") {
                let (label, value) = if w1.eq_ignore_ascii_case("intervalstyle") {
                    (
                        "intervalstyle",
                        tz::current_interval_style().canonical().to_string(),
                    )
                } else {
                    ("datestyle", tz::current_datestyle())
                };
                let rs = ResultSet::from_rows(
                    vec![label.to_string()],
                    &[SqlType::Text],
                    vec![vec![Value::Text(value)]],
                )?;
                return Ok(Some(QueryResult::Rows(rs)));
            }
            if !is_tz {
                // Embedded `SHOW <name>` for a value installed by
                // set_config in this session (#176 store).
                let name = w1.trim().trim_matches('"').to_ascii_lowercase();
                if !name.is_empty() {
                    if let Some(value) = session_guc::current_value(&name) {
                        let rs = ResultSet::from_rows(
                            vec![name],
                            &[SqlType::Text],
                            vec![vec![Value::Text(value)]],
                        )?;
                        return Ok(Some(QueryResult::Rows(rs)));
                    }
                }
                return Ok(None);
            }
            let rs = ResultSet::from_rows(
                vec!["Time Zone".to_string()],
                &[SqlType::Text],
                vec![vec![Value::Text(tz::current_zone_name())]],
            )?;
            return Ok(Some(QueryResult::Rows(rs)));
        }
        Ok(None)
    }

    /// `SELECT pg_get_serial_sequence('table', 'column')` interception.
    ///
    /// The planner types this function as `Text`; the old evaluator returned
    /// NULL. For a serial column we now return the derived conventional name
    /// `<table>_<column>_seq` (design §10.6, task N4). Only the exact
    /// two-string-literal call is intercepted; every other shape falls
    /// through to the planner stub. A non-serial column returns NULL, as in
    /// PostgreSQL.
    fn try_pg_get_serial_sequence(&self, sql: &str) -> Result<Option<QueryResult>> {
        let lower = sql.to_ascii_lowercase();
        let text = lower.trim().trim_end_matches(';').trim();
        let Some(rest) = text.strip_prefix("select") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let Some(rest) = rest.trim_start().strip_prefix("pg_get_serial_sequence") else {
            return Ok(None);
        };
        let Some(inner_and_after) = rest.trim_start().strip_prefix('(') else {
            return Ok(None);
        };
        let Some(close) = inner_and_after.find(')') else {
            return Ok(None);
        };
        let tail = inner_and_after[close + 1..].trim();
        // Optional alias only (`AS x` or bare `x`); anything else falls
        // through to the normal planner.
        let alias_ok = if tail.is_empty() {
            true
        } else {
            let alias = tail
                .strip_prefix("as")
                .filter(|a| a.starts_with(char::is_whitespace))
                .map(str::trim)
                .unwrap_or(tail);
            !alias.is_empty()
                && alias
                    .trim_matches('"')
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '"')
        };
        if !alias_ok {
            return Ok(None);
        }
        let args = &inner_and_after[..close];
        let mut parts = args.split(',').map(str::trim);
        let (Some(table_arg), Some(col_arg)) = (parts.next(), parts.next()) else {
            return Ok(None);
        };
        if parts.next().is_some() {
            return Ok(None);
        }
        let unquote = |s: &str| -> Option<String> {
            let s = s.trim();
            let s = s.strip_prefix('\'')?.strip_suffix('\'')?;
            Some(s.replace("''", "'").to_ascii_lowercase())
        };
        let (Some(table), Some(column)) = (unquote(table_arg), unquote(col_arg)) else {
            return Ok(None);
        };
        let value = match self.lookup_table(&table) {
            Ok(handle) => {
                let serial = handle
                    .schema()
                    .iter()
                    .find(|c| c.name == column)
                    .and_then(|c| {
                        if matches!(c.default, Some(crate::types::ColumnDefault::NextVal(_))) {
                            Some(format!("{}_{}_seq", handle.name(), c.name))
                        } else {
                            None
                        }
                    });
                match serial {
                    Some(name) => Value::Text(name),
                    None => Value::Null,
                }
            }
            Err(_) => Value::Null,
        };
        let rs = ResultSet::from_rows(
            vec!["pg_get_serial_sequence".to_string()],
            &[SqlType::Text],
            vec![vec![value]],
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }

    /// `SELECT esuyo_wait_for_seq(seq, timeout_ms)` interception.
    ///
    /// Only the exact sole-projection shape is intercepted
    /// (optional `::<cast>` and/or alias, optional trailing `;`):
    /// the statement must be that single call and nothing else.
    /// Any other shape — mixed select lists, `FROM`/`WHERE` clauses,
    /// a string literal mentioning the name — falls through to the
    /// normal planner (which rejects the unknown function) instead
    /// of silently swallowing the other columns. Returns BOOLEAN:
    /// `true` when `applied_seq >= seq` was reached within the
    /// timeout, `false` on timeout (see `docs/REPLICATION.md`).
    ///
    /// The wait polls `applied_seq` so a cancellation token (wire
    /// CancelRequest / statement deadline) aborts it promptly with
    /// [`Error::Cancelled`] instead of sleeping through the full
    /// timeout — the blocking wait must not outlive a cancel.
    fn try_wait_for_seq_text(
        &self,
        sql: &str,
        token: Option<&CancelToken>,
    ) -> Result<Option<QueryResult>> {
        // ASCII-lowercasing preserves byte indices, so slices of
        // `lower` align with the original text.
        let lower = sql.to_ascii_lowercase();
        let text = lower.trim().trim_end_matches(';').trim();
        let Some(rest) = text.strip_prefix("select") else {
            return Ok(None);
        };
        // `select` must be a whole word, then the function name.
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let Some(rest) = rest.trim_start().strip_prefix("esuyo_wait_for_seq") else {
            return Ok(None);
        };
        let Some(inner_and_after) = rest.trim_start().strip_prefix('(') else {
            return Ok(None);
        };
        let Some(close) = inner_and_after.find(')') else {
            return Ok(None);
        };
        let inner = &inner_and_after[..close];
        let mut tail = inner_and_after[close + 1..].trim();
        // Optional result cast: `::<type>`.
        if let Some(after_cast) = tail.strip_prefix("::") {
            let ty_len = after_cast
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(after_cast.len());
            if ty_len == 0 {
                return Ok(None);
            }
            tail = after_cast[ty_len..].trim();
        }
        // Optional alias: `AS <ident>` or a bare `<ident>`, then end.
        let column = match tail {
            "" => "esuyo_wait_for_seq".to_string(),
            _ => {
                // `AS <ident>` (only when `as` is a whole word, so a
                // bare alias like `asw` keeps its full name).
                let alias = match tail.strip_prefix("as") {
                    Some(a) if a.starts_with(|c: char| c.is_whitespace()) => a.trim(),
                    _ => tail,
                };
                // The alias must be exactly one identifier token
                // (quoted identifiers keep their quotes stripped).
                if alias.is_empty()
                    || alias.contains(|c: char| c.is_whitespace())
                    || !alias
                        .trim_matches('"')
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '"')
                {
                    return Ok(None);
                }
                alias.trim_matches('"').to_string()
            }
        };
        let mut parts = inner.split(',').map(|p| p.trim());
        let Some(seq_s) = parts.next() else {
            return Ok(None);
        };
        if parts.clone().count() > 1 {
            return Ok(None);
        }
        let seq: u64 = match seq_s.split("::").next().unwrap_or("").trim().parse() {
            Ok(v) => v,
            Err(_) => return Ok(None),
        };
        let timeout_ms: u64 = match parts.next() {
            Some(t) => match t.split("::").next().unwrap_or("").trim().parse() {
                Ok(v) => v,
                Err(_) => return Ok(None),
            },
            None => 0,
        };
        // Fault-inject pause (#244b): `esuyo_wait_for_seq` is
        // intercepted before `execute_query`, so the gateway
        // cancel-forwarding test parks here instead — the wait is
        // provably in flight (and cannot time out) before the
        // forwarded CancelRequest lands. No-op without the feature.
        exec::query_pause_at_select_start(token, self as *const Self as usize);
        exec::query_pause_at_wait_for_seq(seq, token);
        let reached = match self.replication() {
            Some(s) => {
                let deadline =
                    std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
                loop {
                    cancel::check_token(token)?;
                    if s.applied_seq() >= seq {
                        break true;
                    }
                    if std::time::Instant::now() >= deadline {
                        break false;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
            }
            None => seq == 0,
        };
        let rs = ResultSet::from_rows(
            vec![column],
            &[SqlType::Bool],
            vec![vec![Value::Bool(reached)]],
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }

    /// Pre-parse (time-series clauses) and parse exactly one statement.
    pub(crate) fn parse_one(
        &self,
        sql: &str,
    ) -> Result<(sqlparser::ast::Statement, ts_syntax::TsExtras)> {
        // Reject over-deep statements from the raw text first
        // (review2, Finding 2): a flat 100k-term AND chain would
        // otherwise be built into a deep AST whose recursive
        // drop/clone aborts the process before validation runs.
        let mut ast_estimate = pg_compat::validate_sql_text_shape_estimate(sql)?;
        let preparsed = ts_syntax::preparse(sql)?;
        ast_estimate =
            ast_estimate.max(pg_compat::validate_sql_text_shape_estimate(&preparsed.sql)?);
        // (B2): refuse BEFORE building the parser AST when
        // the estimated AST cost alone exceeds the effective
        // per-query memory limit. A 1M-row VALUES list estimated
        // ~3.6 GB at a 1 MiB budget previously allocated the full
        // ~3.3 GB AST and only then failed the ~96 MB planning
        // charge with 53200. The estimate is then reserved against
        // the process-wide total for the rest of this parse, so a
        // second concurrent oversized parse is refused before its
        // AST is built instead of coexisting with the first (~6.6 GB
        // for two 1M lists); planning re-charges the real cost
        // against the per-query/total budgets under the statement
        // guard. A limit of 0 disables both checks, as elsewhere.
        let effective_limit = mem_budget::effective_limit(self.options.query_memory_limit_bytes);
        if effective_limit > 0 && ast_estimate > effective_limit {
            return Err(Error::ResultTooLarge(format!(
                "query requires at least {ast_estimate} bytes of memory for its VALUES lists, exceeding the per-query limit of {effective_limit} bytes"
            )));
        }
        let _ast_reservation = mem_budget::GlobalReservation::try_reserve(ast_estimate)?;
        // Widen `FOR NO KEY UPDATE` / `FOR KEY SHARE` to the
        // UPDATE/SHARE spellings sqlparser carries (the strength
        // distinction is documented as collapsed in USER-GUIDE).
        let lock_sql = pg_compat::rewrite_lock_clause_strengths(&preparsed.sql);
        // FROM-less locking clauses (`SELECT 1 FOR UPDATE`) are
        // accepted by PostgreSQL but misparsed by sqlparser
        // (it eats FOR as a column alias): give them a dummy
        // FROM source first (see the rewrite's docs).
        let lock_sql = pg_compat::rewrite_fromless_locking_clause(&lock_sql);
        // jsonb existence operators (`?`/`?|`/`?&`) do not tokenise in
        // sqlparser; rewrite them to OPERATOR(pg_catalog.?) first (M7).
        let lock_sql = pg_compat::rewrite_json_existence_ops(&lock_sql);
        let lock_sql = pg_compat::rewrite_qualified_operators(&lock_sql);
        let lock_sql = pg_compat::rewrite_window_exclude(&lock_sql);
        let statements = Parser::parse_sql(&GenericDialect {}, &lock_sql)
            .map_err(|e| Error::Parse(e.to_string()))?;
        if statements.len() != 1 {
            return Err(Error::Parse(format!(
                "expected exactly one SQL statement, got {}",
                statements.len()
            )));
        }
        let mut stmt = statements
            .into_iter()
            .next()
            .ok_or_else(|| Error::Parse("expected exactly one SQL statement".into()))?;
        pg_compat::rewrite_listening_channels(self, &mut stmt)?;
        pg_compat::validate_expr_depth(&stmt)?;
        Ok((stmt, preparsed.extras))
    }

    /// Plan a parsed statement without executing it (describe path).
    pub(crate) fn plan_parsed(
        &self,
        stmt: &sqlparser::ast::Statement,
        extras: ts_syntax::TsExtras,
    ) -> Result<plan::LogicalPlan> {
        let mut extras = extras;
        if let Some(seal) = extras.seal.take() {
            return Ok(plan::LogicalPlan::Seal {
                table: seal.table,
                date: seal.date,
            });
        }
        if let Some(compress) = extras.compress.take() {
            return Ok(plan::LogicalPlan::Compress {
                table: compress.table,
                date: compress.date,
            });
        }
        if let Some(vacuum) = extras.vacuum.take() {
            return Ok(plan::LogicalPlan::Vacuum {
                tables: vacuum.tables,
                date: vacuum.date,
                full: vacuum.full,
            });
        }
        if let Some(backup) = extras.backup.take() {
            return Ok(plan::LogicalPlan::Backup {
                dest: backup.dest,
                incremental_from: backup.incremental_from,
                rate_limit_mb_s: backup.rate_limit_mb_s,
                allow_corrupt: backup.allow_corrupt,
            });
        }
        if let Some(alter) = extras.alter.take() {
            return plan::plan_alter_spec(self, alter);
        }
        let ts_cursor =
            std::sync::Arc::new(std::sync::Mutex::new(ts_syntax::TsCursor::new(extras)));
        let planned = plan::plan_statement(self, stmt, std::sync::Arc::clone(&ts_cursor))?;
        ts_syntax::lock_cursor(&ts_cursor).finish()?;
        Ok(planned)
    }

    /// Execute an already-parsed (and possibly rewritten/substituted)
    /// statement under this engine's per-query memory budget.
    ///
    /// The guard is installed for the whole statement (RAII) so every
    /// executor checkpoint can charge retained bytes via
    /// [`mem_budget::charge`] without threading a parameter through
    /// dozens of internal signatures. Writes never charge, so they are
    /// unaffected by the budget.
    pub(crate) fn execute_parsed(
        &self,
        stmt: &sqlparser::ast::Statement,
        extras: ts_syntax::TsExtras,
        token: Option<Arc<CancelToken>>,
        dict_override: Option<Arc<SymSnapshot>>,
    ) -> Result<(QueryResult, ExecStats)> {
        let _budget = mem_budget::QueryGuard::enter(self.options.query_memory_limit_bytes);
        let prev_identity = self.begin_statement_identity()?;
        // Per-session GUC state for this statement (#176); nested
        // entry from `execute_with_stats_inner` reuses the outer one.
        let (prev_guc, op_ceiling) = self.enter_statement_guc();
        // Scalar evaluation (`pg_notify(...)`) has no engine
        // handle; install this engine's notify hub for the
        // statement (see `notify::enter_hub`).
        let _hub = notify::enter_hub(&self.notify_hub);
        let outcome = self.execute_parsed_inner(stmt, extras, token, dict_override);
        Self::leave_statement_guc(prev_guc, op_ceiling);
        roles::clear_identity_snapshot(prev_identity);
        outcome
    }

    fn execute_parsed_inner(
        &self,
        stmt: &sqlparser::ast::Statement,
        extras: ts_syntax::TsExtras,
        token: Option<Arc<CancelToken>>,
        dict_override: Option<Arc<SymSnapshot>>,
    ) -> Result<(QueryResult, ExecStats)> {
        // Install the calling session's explicit-transaction shadow
        // table view (no-op outside a block; cheap thread-local swap).
        let sid = sequences::current_session_id();
        let _tx_view = self.explicit_tx_enter_view(sid);
        // Parameter-substituted path (PG extended protocol) reaches here
        // directly; intercept esuyo_wait_for_seq. Detect it by scanning
        // the AST instead of rendering the whole statement: `Display`
        // recurses over a deep expression tree (e.g. a long AND chain)
        // and can overflow the stack (Finding 8). Only the (short)
        // wait-for-seq form itself is ever rendered below.
        if pg_compat::stmt_mentions_wait_for_seq(stmt) {
            let rendered = stmt.to_string();
            if let Some(r) = self.try_wait_for_seq_text(&rendered, token.as_deref())? {
                return Ok((r, ExecStats::default()));
            }
        }
        // Read-your-own-writes: this session's staged symbol strings
        // must resolve in the dict snapshot (partition pruning and
        // attribute selection must not short-circuit a scan whose
        // only matching rows are staged). Standalone nodes intern
        // them into the live dictionary (append-only; see
        // explicit_tx.rs). Replicated nodes must NOT: interning at
        // execution time assigns live ids ahead of the commit
        // record's log position while followers intern at apply in
        // log order, permanently diverging the dictionaries (and
        // failing the CompressPartition layout fence after the next
        // seal). Replicated nodes instead take a detached-overlay
        // snapshot (`explicit_tx_staged_snapshot`).
        // A catalog-refreshing caller passes its merged snapshot
        // (database + virtual-catalog overlay) so literals and
        // virtual-table ids resolve in one id space; everyone else
        // takes a fresh database snapshot.
        let dict = if let Some(d) = dict_override {
            d
        } else if self.explicit_tx_is_active_current() {
            let sid = sequences::current_session_id();
            if self.replication().is_some() {
                self.explicit_tx_staged_snapshot(sid)
                    .unwrap_or_else(|| self.symbol_snapshot())
            } else {
                self.explicit_tx_preintern_staged(sid);
                self.symbol_snapshot()
            }
        } else {
            self.symbol_snapshot()
        };
        let now_ns = value::now_ns();
        let mut stats = ExecStats {
            cancel_token: token.clone(),
            ..ExecStats::default()
        };
        stats.check_cancel()?;
        let mut extras = extras;
        // Explicit transaction blocks (the transactions design notes): the
        // pre-parser extras below (SEAL/COMPRESS/VACUUM/ALTER) are
        // DDL/layout statements that cannot stage — they run
        // immediately as in autocommit, after publishing any staged
        // rows first (order preserved), with a WARNING queued and
        // the effect recorded for a later ROLLBACK recap.
        if self.explicit_tx_is_active_current() {
            let extras_what = if extras.seal.is_some() {
                Some("SEAL TABLE")
            } else if extras.compress.is_some() {
                Some("COMPRESS")
            } else if extras.vacuum.is_some() {
                Some("VACUUM")
            } else if extras.alter.is_some() {
                Some("ALTER TABLE")
            } else {
                None
            };
            if let Some(what) = extras_what {
                let sid = sequences::current_session_id();
                self.explicit_tx_non_tx_statement(sid, what, token.as_deref())?;
            }
            // HIGH-4: BACKUP inside an explicit transaction block
            // is refused (SQLSTATE 25001, like PostgreSQL's BACKUP/
            // VACUUM-class non-transactional commands) BEFORE any
            // publish-first staging flush: a backup must never ship
            // staged rows a later ROLLBACK would erase.
            if extras.backup.is_some() {
                return Err(crate::Error::InExplicitTransaction(
                    "BACKUP cannot run inside a transaction block".to_string(),
                ));
            }
        }
        // Phase 7a: SEAL TABLE was rewritten to a dummy SELECT by the
        // pre-parser; dispatch it as its own plan kind here.
        if let Some(seal) = extras.seal.take() {
            let plan = plan::LogicalPlan::Seal {
                table: seal.table,
                date: seal.date,
            };
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        if let Some(compress) = extras.compress.take() {
            let plan = plan::LogicalPlan::Compress {
                table: compress.table,
                date: compress.date,
            };
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        if let Some(vacuum) = extras.vacuum.take() {
            let plan = plan::LogicalPlan::Vacuum {
                tables: vacuum.tables,
                date: vacuum.date,
                full: vacuum.full,
            };
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        if let Some(backup) = extras.backup.take() {
            let plan = plan::LogicalPlan::Backup {
                dest: backup.dest,
                incremental_from: backup.incremental_from,
                rate_limit_mb_s: backup.rate_limit_mb_s,
                allow_corrupt: backup.allow_corrupt,
            };
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        // Task B3: custom ALTER TABLE forms were rewritten to a dummy
        // SELECT by the pre-parser; plan via plan_alter_spec and
        // dispatch to execute_plan (which returns Unsupported until
        // ALTER execution lands in task B5).
        if let Some(alter) = extras.alter.take() {
            let plan = plan::plan_alter_spec(self, alter)?;
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        let ts_cursor =
            std::sync::Arc::new(std::sync::Mutex::new(ts_syntax::TsCursor::new(extras)));
        let plan = plan::plan_statement(self, stmt, std::sync::Arc::clone(&ts_cursor))?;
        ts_syntax::lock_cursor(&ts_cursor).finish()?;
        self.check_plan_privileges(&plan)?;
        // Explicit transaction blocks (see the TRANSACTIONS design notes):
        // when the calling session is inside BEGIN, INSERT stages
        // invisibly instead of appending (INSERT ... SELECT stages
        // its result too, sourcing through the read-your-own
        // overlay), SELECTs read staged rows back through the scan
        // overlay, and every other statement kind runs immediately
        // after a publish-first + WARNING (never silently out of
        // order, never refused). Autocommit never enters here: the
        // atomic is false and this block is skipped.
        let mut shadow_stmt_table: Option<String> = None;
        if self.explicit_tx_is_active_current() {
            // UPDATE/DELETE/INSERT on an in-memory table run against a
            // private session shadow copy (transactional DML).
            let mem_target = match &plan {
                plan::LogicalPlan::Insert(insert) => Some(insert.table.as_str()),
                plan::LogicalPlan::Update { table, .. } => Some(table.as_str()),
                plan::LogicalPlan::Delete { table, .. } => Some(table.as_str()),
                plan::LogicalPlan::UpdateFrom { table, .. } => Some(table.as_str()),
                plan::LogicalPlan::DeleteUsing { table, .. } => Some(table.as_str()),
                _ => None,
            };
            if let Some(t) = mem_target {
                if self.explicit_tx_ensure_shadow(sid, t)? {
                    shadow_stmt_table = Some(t.to_ascii_lowercase());
                }
            }
            match &plan {
                plan::LogicalPlan::Select(_) => {}
                // Matview DDL/REFRESH cannot join the transaction: the
                // refresh path publishes durably outside the staging
                // buffer, so silently running it mid-block would break
                // ROLLBACK durability for every earlier staged statement.
                plan::LogicalPlan::CreateMatView { .. }
                | plan::LogicalPlan::RefreshMatView { .. }
                | plan::LogicalPlan::DropMatView { .. }
                | plan::LogicalPlan::RenameMatView { .. } => {
                    return Err(Error::ActiveTransaction(
                        "CREATE/REFRESH/DROP/ALTER MATERIALIZED VIEW cannot run inside an \
                         explicit transaction block; COMMIT or ROLLBACK first"
                            .to_string(),
                    ));
                }
                plan::LogicalPlan::RenameTable { old, .. } if self.matview_exists(old) => {
                    return Err(Error::ActiveTransaction(
                        "ALTER MATERIALIZED VIEW ... RENAME cannot run inside an explicit \
                         transaction block; COMMIT or ROLLBACK first"
                            .to_string(),
                    ));
                }
                // Keyed tables (PRIMARY KEY) enforce uniqueness at the
                // append seam, which a staged block cannot do before
                // COMMIT: INSERT into a keyed table runs immediately
                // (publish-first + WARNING, like UPDATE/DELETE).
                // In-memory tables write into the session shadow: execute
                // the statement normally (it resolves the shadow).
                plan::LogicalPlan::Insert(insert)
                    if self
                        .lookup_table(&insert.table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::Update { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::Delete { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::UpdateFrom { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::DeleteUsing { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                // Disk UPDATE/DELETE stage into the session's disk
                // overlay inside execute_update/execute_delete; run
                // them normally so scans see the overlaid snapshots.
                plan::LogicalPlan::Update { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::Delete { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::UpdateFrom { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::DeleteUsing { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                // Disk INSERT stages in memory (read-your-own-writes),
                // including keyed tables: uniqueness is enforced at
                // COMMIT before the single atomic publish.
                plan::LogicalPlan::Insert(insert)
                    if self
                        .lookup_table(&insert.table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) =>
                {
                    // ON CONFLICT on a keyed table (or one with a
                    // UNIQUE secondary index) runs the conflict-aware
                    // executor, which stages BOTH halves inside the
                    // block: updates land in the disk overlay and
                    // accepted inserts land in the staged buffer
                    // (`execute_insert_on_conflict`, issue #125). It
                    // must NOT take the publish-first non-tx path:
                    // that applied the insert half immediately, so
                    // rolled-back rows survived ROLLBACK.
                    let upsert_mode = insert.on_conflict.is_some()
                        && self.lookup_table(&insert.table).is_ok_and(|h| {
                            h.is_keyed()
                                || self
                                    .indexes_for_table(h.name())
                                    .iter()
                                    .any(|i| i.def.unique)
                        });
                    if upsert_mode {
                        let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
                        return Ok((result, stats));
                    }
                    let built = exec::build_insert_partitions(
                        self, insert, &dict, now_ns, &mut stats, true,
                    )?;
                    let table_name = built.handle.name().to_string();
                    self.explicit_tx_stage(sid, &table_name, built.partitions)?;
                    let result = if built.capture_returning {
                        // Replicated staged RETURNING resolves through
                        // the detached-overlay snapshot built by
                        // `build_insert_partitions` (live dictionary
                        // untouched until the commit applies).
                        let rs = match &built.returning_snapshot {
                            Some(snapshot) => exec::returning_result_in(
                                self,
                                &built.schema,
                                &insert.returning,
                                &built.returning_cols,
                                built.total as usize,
                                now_ns,
                                snapshot,
                            )?,
                            None => exec::returning_result(
                                self,
                                &built.schema,
                                &insert.returning,
                                &built.returning_cols,
                                built.total as usize,
                                now_ns,
                            )?,
                        };
                        QueryResult::Rows(rs)
                    } else {
                        QueryResult::Command {
                            tag: "INSERT".to_string(),
                            rows_affected: built.total,
                        }
                    };
                    return Ok((result, stats));
                }
                // Disk-table TRUNCATE runs through the ordinary
                // whole-table DELETE staging path, so it commits and
                // rolls back with the transaction. (In-memory tables
                // keep the publish-first compatibility fallback.)
                plan::LogicalPlan::Truncate { tables, .. }
                    if !tables.is_empty()
                        && tables.iter().all(|t| {
                            self.lookup_table(t)
                                .map(|h| !h.is_in_memory())
                                .unwrap_or(false)
                        }) => {}
                plan::LogicalPlan::Backup { .. } => {
                    // HIGH-4 (planned-form defence in depth; the
                    // extras path above is the live route).
                    return Err(crate::Error::InExplicitTransaction(
                        "BACKUP cannot run inside a transaction block".to_string(),
                    ));
                }
                other => {
                    let what = match other {
                        plan::LogicalPlan::Create { .. } => "CREATE TABLE",
                        plan::LogicalPlan::Drop { .. } => "DROP TABLE",
                        plan::LogicalPlan::Delete { .. } => "DELETE",
                        plan::LogicalPlan::Update { .. } => "UPDATE",
                        plan::LogicalPlan::Seal { .. } => "SEAL TABLE",
                        plan::LogicalPlan::Compress { .. } => "COMPRESS",
                        plan::LogicalPlan::Vacuum { .. } => "VACUUM",
                        plan::LogicalPlan::Backup { .. } => "BACKUP",
                        plan::LogicalPlan::Alter(_) => "ALTER TABLE",
                        plan::LogicalPlan::RenameTable { .. } => "RENAME TABLE",
                        plan::LogicalPlan::Insert(_) => "INSERT into a keyed table",
                        _ => "this statement",
                    };
                    self.explicit_tx_non_tx_statement(sid, what, token.as_deref())?;
                }
            }
        }
        let shadow_snap = shadow_stmt_table
            .as_deref()
            .and_then(|t| self.explicit_tx_shadow_stmt_begin(sid, t));
        let result = (|| -> Result<QueryResult> {
            let result = match &plan {
                plan::LogicalPlan::Select(select) => {
                    stats.check_cancel()?;
                    #[cfg(feature = "server")]
                    if !raft_read_gate_skip_active() {
                        if let Some(rt) = self.raft_runtime() {
                            // Raft mode leader reads must be linearizable: a
                            // deposed leader that does not know it was deposed
                            // must not serve stale data (ReadIndex / lease per
                            // --raft-read-mode; `none` skips the check).
                            rt.ensure_leader_read_blocking()?;
                        }
                    }
                    // Locking clauses (`SELECT ... FOR UPDATE/SHARE/
                    // ...`): acquire before reading (NOWAIT fails
                    // here with 55P03, SKIP LOCKED yields an empty
                    // result at table granularity — see
                    // `sql::locks`). Inside an explicit block the
                    // locks are held to block end; in autocommit they
                    // release with the statement.
                    let lock_guard = self.acquire_select_locks(select, token.as_deref())?;
                    let rs = match lock_guard {
                        locks::SelectLockOutcome::SkipLocked => {
                            let names = select.output_names();
                            let types = select.output_types();
                            ResultSet::from_rows(names, &types, Vec::new())?
                        }
                        locks::SelectLockOutcome::Proceed(guard) => {
                            // Release on BOTH paths (review N1): an
                            // execution error (cancel/timeout, runtime
                            // failure) must not leak this statement's
                            // autocommit locks until block end.
                            let rs = exec::execute_query(self, select, &dict, now_ns, &mut stats);
                            self.release_select_locks(*guard);
                            rs?
                        }
                    };
                    // Contract backstop for every SELECT family: never
                    // report success after the deadline/cancel fired,
                    // even if some internal exit (typed-aggregate merge,
                    // finalize/symbol materialisation, a fast path)
                    // last checked before expiry. Writes do not pass
                    // through here: past their point of no return they
                    // complete despite a later cancel by design.
                    stats.check_cancel()?;
                    QueryResult::Rows(rs)
                }
                plan::LogicalPlan::Explain { inner, analyze, .. }
                    if *analyze && matches!(**inner, plan::LogicalPlan::Select(_)) =>
                {
                    // EXPLAIN ANALYZE of a SELECT reads data: apply the
                    // same raft leader-read gate as a plain SELECT.
                    #[cfg(feature = "server")]
                    if let Some(rt) = self.raft_runtime() {
                        rt.ensure_leader_read_blocking()?;
                    }
                    exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?
                }
                _ => exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?,
            };
            Ok(result)
        })();
        let result = match result {
            Ok(r) => {
                if let Some(snap) = shadow_snap {
                    self.explicit_tx_shadow_stmt_finish(sid, snap)?;
                }
                r
            }
            Err(e) => {
                if let Some(snap) = shadow_snap {
                    self.explicit_tx_shadow_stmt_abort(snap);
                }
                return Err(e);
            }
        };
        Ok((result, stats))
    }
}

#[cfg(test)]
mod stale_handle_tests {
    use super::*;

    #[test]
    fn execute_re_resolves_a_stale_handle() {
        let engine = Engine::in_memory();
        engine.execute("CREATE TABLE t (n LONG)").expect("create");
        engine
            .execute("INSERT INTO t VALUES (1), (2)")
            .expect("insert");

        // Inject exactly one pre-write stale-handle failure. The engine
        // must re-resolve the catalog handle and complete the statement
        // instead of surfacing `SchemaChanged` (40001) to the caller.
        set_stale_handle_once();
        let rows = match engine.execute("SELECT COUNT(*) FROM t").expect("retry") {
            QueryResult::Rows(rs) => rs.rows(),
            other => panic!("expected rows, got {other:?}"),
        };
        assert_eq!(rows[0][0], Value::Long(2));
    }

    #[test]
    fn insert_select_is_not_retried_after_stale_handle() {
        let engine = Engine::in_memory();
        engine.execute("CREATE TABLE src (id LONG)").expect("src");
        engine.execute("CREATE TABLE dst (id LONG)").expect("dst");
        engine
            .execute("INSERT INTO src VALUES (1), (2)")
            .expect("seed");
        // A stale-handle failure mid-statement must surface for
        // INSERT ... SELECT: re-resolving would silently retarget
        // the rows (computed from the old generation) at a
        // replacement table. The caller gets the retryable error
        // and decides consciously.
        set_stale_handle_once();
        let err = engine
            .execute("INSERT INTO dst SELECT id FROM src")
            .expect_err("insert-select must not transparently retry");
        assert!(
            matches!(err, Error::SchemaChanged(_)),
            "expected SchemaChanged, got {err:?}"
        );
        // Plain VALUES inserts keep the transparent retry.
        set_stale_handle_once();
        engine
            .execute("INSERT INTO dst VALUES (7)")
            .expect("values retry");
        let rows = match engine.execute("SELECT COUNT(*) FROM dst").expect("count") {
            QueryResult::Rows(rs) => rs.rows(),
            other => panic!("expected rows, got {other:?}"),
        };
        assert_eq!(rows[0][0], Value::Long(1));
    }

    /// #488 deterministic repro: the stale-handle injection is armed
    /// on one thread and must fire only on that thread. The armer
    /// rendezvous with the victim through channels, so the victim's
    /// statement provably runs while the injection is armed. With a
    /// process-global flag the victim (an INSERT ... SELECT, which
    /// surfaces `SchemaChanged` instead of transparently retrying —
    /// exactly the shape of the lib-test victim in #488) steals the
    /// injection and fails; thread-local arming leaves it untouched
    /// and the armer's own statement still sees the injected error.
    #[test]
    fn stale_handle_injection_stays_on_the_arming_thread() {
        // Victim engine is built BEFORE the arm, so its first
        // post-arm statement is the INSERT ... SELECT below.
        let engine = Engine::in_memory();
        engine
            .execute("CREATE TABLE src (id LONG)")
            .expect("victim create src");
        engine
            .execute("CREATE TABLE dst (id LONG)")
            .expect("victim create dst");
        engine
            .execute("INSERT INTO src VALUES (1)")
            .expect("victim seed");
        let (armed_tx, armed_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let armer = std::thread::spawn(move || {
            let engine = Engine::in_memory();
            engine
                .execute("CREATE TABLE src (id LONG)")
                .expect("create src");
            engine
                .execute("CREATE TABLE dst (id LONG)")
                .expect("create dst");
            engine.execute("INSERT INTO src VALUES (1)").expect("seed");
            set_stale_handle_once();
            armed_tx.send(()).expect("signal armed");
            let _ = go_rx.recv();
            let err = engine
                .execute("INSERT INTO dst SELECT id FROM src")
                .expect_err("arming thread's own injected failure must fire (N=1)");
            matches!(err, Error::SchemaChanged(_))
        });
        armed_rx.recv().expect("armer armed");
        engine
            .execute("INSERT INTO dst SELECT id FROM src")
            .expect("victim statement must not consume another thread's injection (N=1)");
        let _ = go_tx.send(());
        assert!(
            armer.join().expect("armer thread"),
            "arming thread's own injection must still fire (N=1)"
        );
    }

    #[test]
    fn disk_engine_syncs_insert_before_ack_by_default() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE t (id LONG, px DOUBLE)")
            .expect("create");
        crate::table::set_sync_recording(true);
        let _ = crate::table::take_synced_files();
        engine
            .execute("INSERT INTO t VALUES (1, 2.5)")
            .expect("insert");
        let synced = crate::table::take_synced_files();
        crate::table::set_sync_recording(false);
        assert!(
            synced
                .iter()
                .any(|p| p.file_name().is_some_and(|n| n == "px")),
            "default disk engine must fsync column files before ack; synced={synced:?}"
        );
    }

    #[test]
    fn sync_on_commit_false_defers_until_engine_sync() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open_with_options(
            dir.path(),
            EngineOptions {
                sync_on_commit: false,
                ..EngineOptions::default()
            },
        )
        .expect("open");
        engine
            .execute("CREATE TABLE t (id LONG, px DOUBLE)")
            .expect("create");
        crate::table::set_sync_recording(true);
        let _ = crate::table::take_synced_files();
        engine
            .execute("INSERT INTO t VALUES (1, 2.5)")
            .expect("insert");
        let synced = crate::table::take_synced_files();
        assert!(
            !synced
                .iter()
                .any(|p| p.file_name().is_some_and(|n| n == "px")),
            "sync_on_commit=false must not fsync columns per insert; synced={synced:?}"
        );
        engine.sync().expect("explicit sync");
        let synced_after = crate::table::take_synced_files();
        crate::table::set_sync_recording(false);
        assert!(
            synced_after
                .iter()
                .any(|p| p.file_name().is_some_and(|n| n == "px")),
            "Engine::sync must fsync column files; synced={synced_after:?}"
        );
    }

    #[test]
    fn insert_select_ddl_race_serializes_on_target() {
        // Deterministic synchronisation (#237): the old version slept
        // a fixed 10 ms and hoped the INSERT thread had taken the
        // target lock before DROP started; under FULL parallel load
        // it had not. Now the insert-target pause fault point freezes
        // the inserter with the target lock held, and the test polls
        // lock state until DROP is provably queued behind it. The
        // deadlines below are anti-hang bounds only; every wait ends
        // on an observed state, never on elapsed time.
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE race237_src (id LONG, px DOUBLE)")
            .expect("src");
        engine
            .execute("CREATE TABLE race237_dst (id LONG, px DOUBLE)")
            .expect("dst");
        let mut i = 0i64;
        while i < 300_000 {
            let end = (i + 1000).min(300_000);
            let vals: Vec<String> = (i..end).map(|j| format!("({j}, {j}.5)")).collect();
            engine
                .execute(&format!(
                    "INSERT INTO race237_src VALUES {}",
                    vals.join(",")
                ))
                .expect("seed");
            i = end;
        }
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};
        // Release the paused inserter even if an assertion fires
        // while it is frozen.
        struct PauseGuard;
        impl Drop for PauseGuard {
            fn drop(&mut self) {
                locks::release_insert_pause();
            }
        }
        let _pause_guard = PauseGuard;
        locks::arm_insert_pause_for("race237_dst");
        let insert_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let e2 = Arc::clone(&engine);
        let done2 = Arc::clone(&insert_done);
        let inserter = std::thread::spawn(move || {
            let r = e2.execute("INSERT INTO race237_dst SELECT id, px FROM race237_src");
            done2.store(true, Ordering::SeqCst);
            r
        });
        // State 1: inserter frozen, target lock held.
        let deadline = Instant::now() + Duration::from_secs(60);
        while !locks::insert_pause_reached() {
            assert!(
                Instant::now() < deadline,
                "insert pause not reached (inserter never took the target lock)"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let e3 = Arc::clone(&engine);
        let dropper = std::thread::spawn(move || e3.execute("DROP TABLE race237_dst"));
        // State 2: DROP queued as a waiter behind the inserter.
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let queued = engine.lock_rows().iter().any(|row| {
                !row.granted
                    && row.mode == locks::LockMode::AccessExclusive
                    && row.table.eq_ignore_ascii_case("race237_dst")
            });
            if queued {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "DROP never queued behind the in-flight INSERT; rows={:?}",
                engine.lock_rows()
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !insert_done.load(Ordering::SeqCst),
            "insert finished while paused with DROP queued"
        );
        locks::release_insert_pause();
        let ins = inserter.join().expect("insert thread");
        let ddl = dropper.join().expect("drop thread");
        assert!(
            matches!(
                ins,
                Ok(QueryResult::Command {
                    rows_affected: 300_000,
                    ..
                })
            ),
            "insert must complete against the pre-DDL table, got {ins:?}"
        );
        assert!(ddl.is_ok(), "drop must then apply cleanly, got {ddl:?}");
        // No "saw insert done" flag: DROP acquires ACCESS EXCLUSIVE
        // the instant the inserter releases ROW EXCLUSIVE at
        // statement end, which can precede the inserter thread's
        // post-`execute` flag store — that observation races even
        // when serialization is perfect (seen under load). The
        // proof is the state observed above: DROP was queued as an
        // AccessExclusive waiter while the inserter was frozen
        // mid-statement holding the target lock, and the insert
        // then completed all rows against the pre-DROP table.
        assert!(
            matches!(
                engine.execute("SELECT COUNT(*) FROM race237_dst"),
                Err(Error::TableNotFound(_))
            ),
            "dst stays dropped"
        );
    }
}

/// #201: a panic inside a one-shot embedded call must release that
/// call's session pin (the RAII `SessionGucPinGuard`), and must not
/// disturb another session that is pinned for its whole lifetime.
#[cfg(test)]
mod session_pin_unwind_tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    fn live_count(engine: &Engine, sid: u64) -> usize {
        engine.session_gucs.live_count_for_test(sid)
    }

    #[test]
    fn panic_releases_one_shot_pin_both_entry_points() {
        let engine = Engine::in_memory();
        let mut examined = 0usize;
        // N=2: `execute_in_session` and `execute_with_cancel_in_session`.
        for sid in [201_001u64, 201_002u64] {
            // Normal-path control: seeding through the one-shot call
            // leaves no pin behind once it returns.
            let seeded = if sid == 201_001 {
                engine.execute_in_session("SELECT set_config('panic201.x', 'V1', false)", sid)
            } else {
                engine.execute_with_cancel_in_session(
                    "SELECT set_config('panic201.x', 'V2', false)",
                    Arc::new(CancelToken::new()),
                    sid,
                )
            };
            seeded.expect("seed set_config");
            assert_eq!(live_count(&engine, sid), 0, "normal path leaked a pin");

            set_statement_panic_once();
            let panicked = if sid == 201_001 {
                catch_unwind(AssertUnwindSafe(|| {
                    engine.execute_in_session("SELECT 1", sid)
                }))
                .is_err()
            } else {
                catch_unwind(AssertUnwindSafe(|| {
                    engine.execute_with_cancel_in_session(
                        "SELECT 1",
                        Arc::new(CancelToken::new()),
                        sid,
                    )
                }))
                .is_err()
            };
            examined += 1;
            assert!(panicked, "injected panic did not fire for sid {sid}");
            // The leaked-pin bug (#201) leaves live=1 here forever.
            assert_eq!(
                live_count(&engine, sid),
                0,
                "panic leaked the one-shot pin for sid {sid}"
            );
            // State is retained-but-evictable (one entry), not pinned:
            // the value still reads back and the live map holds no sid.
            assert!(engine.session_gucs.existing(sid).is_some());
            assert_eq!(
                engine.session_guc_get(sid, "panic201.x").as_deref(),
                Some(if sid == 201_001 { "V1" } else { "V2" })
            );
        }
        let (live, sessions, order) = engine.session_gucs.inner_counts_for_test();
        assert_eq!(live, 0, "live pins remain after both panics");
        eprintln!("PANIC201_PIN N={examined} live={live} sessions={sessions} order={order}");
    }

    #[test]
    fn panic_in_one_session_leaves_other_pinned_session_intact() {
        let engine = Engine::in_memory();
        let (other, victim) = (201_011u64, 201_012u64);
        // `other` is pinned for its whole lifetime (registration pin);
        // `victim` only gets a one-shot pin per call.
        engine.register_guc_session(other);
        engine
            .execute_in_session("SELECT set_config('panic201.other', 'KEEP', false)", other)
            .expect("seed other");
        engine
            .execute_in_session("SELECT set_config('panic201.victim', 'X', false)", victim)
            .expect("seed victim");
        assert_eq!(live_count(&engine, other), 1, "registration pin missing");
        assert_eq!(live_count(&engine, victim), 0);

        set_statement_panic_once();
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            engine.execute_in_session("SELECT 1", victim)
        }))
        .is_err();
        assert!(panicked, "injected panic did not fire");

        // Victim's one-shot pin is gone; other's registration pin and
        // value are exactly as before (N=1 panic, 1 other session).
        assert_eq!(live_count(&engine, victim), 0, "panic leaked victim pin");
        assert_eq!(
            live_count(&engine, other),
            1,
            "panic disturbed other's registration pin"
        );
        assert_eq!(
            engine.session_guc_get(other, "panic201.other").as_deref(),
            Some("KEEP")
        );
        // And `other` still reads its value through a fresh call.
        let r = engine
            .execute_in_session("SELECT current_setting('panic201.other', true)", other)
            .expect("read other");
        let rows = match &r {
            QueryResult::Rows(rs) => rs.rows(),
            other_result => panic!("expected rows, got {other_result:?}"),
        };
        assert_eq!(rows[0][0], Value::Text("KEEP".to_string()));
        eprintln!("PANIC201_OTHER N=1 other_live=1 victim_live=0");
        engine.unregister_guc_session(other);
    }
}
