use super::*;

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
pub(super) fn consume_stale_handle_once() -> bool {
    STALE_HANDLE_ONCE.with(|c| {
        let armed = c.get();
        c.set(false);
        armed
    })
}

/// Arm one injected panic for the next statement on this thread.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_statement_panic_once() {
    STATEMENT_PANIC_ONCE.with(|c| c.set(true));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn consume_statement_panic_once() -> bool {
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
    ///
    /// #617: opening claims exclusive write ownership of the
    /// root's `.repl_state` for this engine — a SECOND replicated
    /// engine on the same root (shared or separate state) is
    /// refused with an error. Plain non-replicated same-process
    /// re-opens are unaffected.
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
    /// Operator-set ceiling for the per-query result-memory guard
    /// (`esuyo_result_memory_limit`, round 2): the engine needs it
    /// so ALTER ROLE validation can apply the same non-superuser
    /// ceiling rule as for the query limit. `0` disables the guard
    /// (no ceiling), mirroring the server config default; the wire
    /// server sets it from `--result-memory-limit-bytes`.
    pub result_memory_limit_bytes: u64,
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
            result_memory_limit_bytes: 0,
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
    /// #617 writer claim on the replication root; MUST stay the
    /// first field: field drop order drops it (retire + release)
    /// before `backend` releases `<root>/.lock`. `None` for
    /// in-memory engines and non-replicated disk engines.
    pub(super) repl_claim: Option<crate::repl::state::WriterClaim>,
    pub(super) catalog: RwLock<BTreeMap<String, Arc<TableHandle>>>,
    /// Named views (`CREATE VIEW`): normalized name -> defining query
    /// SQL text. Expanded at plan time (`plan::plan_table_factor`);
    /// persisted to `<root>/.views/<name>.sql` on disk engines and
    /// replicated via WAL kinds 27/28 (`repl::record`).
    pub(super) views: RwLock<BTreeMap<String, String>>,
    /// User-defined SQL functions (`CREATE FUNCTION`): normalized
    /// name -> overloads (by argument types). Persisted to
    /// `<root>/.functions/<name>__<signature>.sql` on disk engines
    /// and replicated via WAL kinds 29/30 (`repl::record`); see
    /// `super::udf`.
    pub(super) functions: RwLock<BTreeMap<String, Vec<udf::UserFunction>>>,
    /// Secondary indexes (`CREATE [UNIQUE] INDEX`): normalized name
    /// -> definition + lazy per-partition caches. Persisted to
    /// `<root>/.indexes/<name>.sql` on disk engines and replicated
    /// via WAL kinds 31/32 (`repl::record`); see `indexes`.
    pub(super) indexes: RwLock<BTreeMap<String, Arc<indexes::SecondaryIndex>>>,
    pub(super) backend: Backend,
    pub(super) options: EngineOptions,
    /// Serializes leader log+apply per statement (and follower apply).
    /// Reentrant since #397 Step 1b: the manifest checkpoint writer
    /// samples applied/blocked state under this lock at capture and
    /// re-verify time, including from synchronous checkpoints that
    /// already hold it (apply paths) — nesting must not deadlock.
    pub(super) repl_write_lock: std::sync::Arc<parking_lot::ReentrantMutex<()>>,
    /// Opens the WAL at most once (explicit `init_replication` or lazily).
    pub(super) repl_init: std::sync::Once,
    /// Raft runtime (Phase 6), attached after engine creation by
    /// `repl::raft::start_raft_node`.
    #[cfg(feature = "server")]
    pub(super) raft_runtime: RwLock<Option<std::sync::Arc<crate::repl::raft::RaftRuntime>>>,
    /// Statement/connection counters for the operability endpoint
    /// (see `crate::ops`); recorded by `execute_with_stats` and
    /// `execute_params_typed`, plus connection guards in the pg
    /// frontend accept loop.
    pub(super) metrics: Arc<crate::ops::MetricsRegistry>,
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
    pub(super) write_ban: std::sync::atomic::AtomicBool,
    pub(super) write_ban_reason: std::sync::Mutex<Option<String>>,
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
    pub(super) matviews: RwLock<BTreeMap<String, matview::MatViewDef>>,
    /// Reentrancy guard for the opportunistic AUTO_REFRESH check
    /// at statement entry (refreshes execute queries internally;
    /// the guard keeps a refresh-triggered statement from
    /// recursing into another refresh pass).
    pub(super) matview_auto_running: std::sync::atomic::AtomicBool,
    /// Superseded matview physical generations whose files could not
    /// be removed yet because a reader still holds a handle Arc;
    /// retried on the next matview publish/drop.
    pub(super) matview_pending_cleanup: std::sync::Mutex<Vec<std::sync::Arc<catalog::TableHandle>>>,
    /// Per-view retry floor (epoch ms) after a failed AUTO_REFRESH.
    pub(super) matview_auto_backoff: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    /// Table-granularity row locks (`sql::locks`) behind
    /// `SELECT ... FOR UPDATE/SHARE/...` locking clauses.
    pub(crate) row_locks: Arc<locks::LockManager>,
}

impl Engine {
    /// Test-only (#617): retire and release this engine's
    /// replication writer claim without dropping the engine —
    /// for crash-simulation tests that leak the engine with
    /// `mem::forget` and reopen the root in-process (a leaked
    /// claim would otherwise refuse the reopen forever). The
    /// stored claim's later drop is a no-op for a superseded id.
    #[doc(hidden)]
    pub fn abandon_replication(&self) {
        if let Some(claim) = &self.repl_claim {
            claim.release();
        }
    }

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
            repl_claim: None,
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
        // #617: claim exclusive `.repl_state` write ownership
        // FIRST — before `Database::open` recovery (which
        // truncates), so a refused second replicated engine on
        // this root never touches recovery or the WAL. A failed
        // open drops this local claim, releasing the slot for a
        // retry with the same `Arc`. Skipped for an empty root
        // (in-memory state never writes the file).
        let repl_claim = match &options.replication {
            Some(state) if !state.root().as_os_str().is_empty() => Some(state.claim_writer()?),
            _ => None,
        };
        // #397 Step 1c: the manifest boot cut may run at Database
        // open only when WAL replay follows it in this same open
        // (replication configured — `init_replication` replays
        // right after its own boot-form recover_all). Plain opens
        // get legacy recovery so no-replay callers (backup staging
        // stats) never lose overlays/rows to a cut nothing re-lands.
        // #450 F2: when this open will replay the WAL under
        // `<root>/wal`, let `Database::open` perform the boot's
        // one `Wal::open` (writer branch) and reuse its tip for
        // the boot cut; the same `Arc<Wal>` is attached to repl
        // state below so `init_replication` does not rescan. An
        // already-open WAL on the state supplies the tip directly.
        // Custom/external wal dirs keep the predicate fallback at
        // open time (`init_replication` still records its tip
        // before its own boot-form `recover_all`).
        let (boot_wal_config, boot_wal_tip) = match &options.replication {
            Some(state) => match state.wal() {
                Some(w) => (None, Some(w.last_seq())),
                None if state.wal_dir() == root_buf.join("wal") => {
                    (Some(state.config().wal_config()), None)
                }
                None => (None, None),
            },
            None => (None, None),
        };
        let db = Database::open_with_tiers_boot_cut(
            &root_buf,
            &options.tiers,
            options.replication.is_some(),
            boot_wal_config,
            boot_wal_tip,
            // #509 review: thread the REAL WAL location (the
            // replication state's configured dir) into recovery;
            // tier-resident partitions defer missing overlay
            // payloads against this hot-root WAL, never a
            // per-partition-path guess.
            options.replication.as_ref().map(|s| s.wal_dir()),
        )?;
        if let (Some(state), Some(wal)) = (&options.replication, db.boot_wal()) {
            state.attach_wal(wal);
        }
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
        // #515: a same-process second open sharing the first open's
        // lock (`root_lock_fresh() == false`) must not sweep under
        // the live first writer either.
        if !db.is_read_only() && db.root_lock_fresh() {
            crate::partition::sweep_orphan_checksums_temps(&root_buf);
        }
        let sequences = Arc::new(sequences::SequenceAllocator::new(Some(root_buf.clone())));
        let engine = Engine {
            repl_claim,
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
        engine.load_roles()?;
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
            // #449/#495: no blind stamp seeding at open (stamps do
            // not prove byte identity, and past attempts stamped
            // partitions with no recorded evidence at all). What
            // seeds here is durable per-partition evidence — an
            // applying manifest (or publish-owned generation
            // sidecar) whose recorded lengths match the live files
            // (see `repl::boot_seed`). Partitions without that
            // evidence stay unseeded and are fully verified by the
            // first checkpoint, exactly as before; recovery's
            // sidecar gate still hard-refuses mismatched recorded
            // prefixes at partition open.
            engine.refresh_sync_roots(&state);
            engine.seed_checkpoint_stamps_at_open(&state);
            // Register before replay: seal jobs scheduled during
            // replay must be able to checkpoint after a vacuum
            // publish (see `bg_seal::checkpoint_after_vacuum`).
            crate::bg_seal::register_repl_state(root_buf.clone(), &state);
        }
        if engine.replication().is_some() {
            engine.init_replication()?;
        } else {
            engine.recover_txdml_journals()?;
            // #211/#229: `Database::open` already ran the `.tx` ALTER
            // journal roll-forward; any table still at mixed schema
            // versions has no proof of a completed roll-forward and
            // must refuse loudly instead of opening half-broken. The
            // refusal reuses the per-table version sets captured by
            // recovery's last `.schema` pass instead of re-scanning
            // every partition a second time on every standalone open.
            crate::schema_alter::refuse_mixed_versions_standalone(&engine)?;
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
                            crate::log_line!(
                                "warning: skipping table {name:?} during discovery: {e}"
                            );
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
                        crate::log_line!(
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
                crate::log_line!(
                    "warning: removing orphaned CREATE TABLE AS staging table {name:?}"
                );
                if let Some(root) = self.backend().root() {
                    let _ = handle.remove_disk_partitions(root);
                    let _ = std::fs::remove_file(
                        root.join(format!("{}.cluster", crate::types::column_file_name(&name))),
                    );
                    let _ = std::fs::remove_file(root.join(format!(
                        "{}.primarykey",
                        crate::types::column_file_name(&name)
                    )));
                    let _ = std::fs::remove_file(root.join(format!(
                        "{}.primarykey.tmp",
                        crate::types::column_file_name(&name)
                    )));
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
                crate::log_line!(
                    "warning: removing orphaned materialized-view staging table {name:?}"
                );
                if let Some(root) = self.backend().root() {
                    let _ = handle.remove_disk_partitions(root);
                    let _ = std::fs::remove_file(
                        root.join(format!("{}.cluster", crate::types::column_file_name(&name))),
                    );
                    let _ = std::fs::remove_file(root.join(format!(
                        "{}.primarykey",
                        crate::types::column_file_name(&name)
                    )));
                    let _ = std::fs::remove_file(root.join(format!(
                        "{}.primarykey.tmp",
                        crate::types::column_file_name(&name)
                    )));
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
            // The root directory itself is renamed next. On Unix
            // the `.lock` and directory-lock fds are stashed in
            // the Database and held across the swap (#516: no
            // unlocked instant for a second process); on Windows
            // they must close first so the rename can proceed,
            // and are reacquired in the new root on reopen.
            db.release_root_lock();
        }
        Ok(())
    }

    /// Hand a directory lock pre-taken on a snapshot install's
    /// incoming tree to the database, for `reacquire_root_lock`
    /// to consume as the new hot root's own-directory lock
    /// (#514 round 4). No-op for non-disk engines.
    pub(crate) fn stash_snapshot_dir_lock(&self, lock: crate::database::PreparedDirLock) {
        if let Backend::Disk { db } = self.backend() {
            db.stash_pending_dir_lock(lock);
        }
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
        self.load_roles()?;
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

    /// The refusal error when this node's apply state is poisoned
    /// (#505), for writer paths that never reach the planner gate
    /// (tier layout statements, role-catalog DDL): those paths write
    /// node-local state the log never carries, so on a poisoned node
    /// (live tree may not match the applied watermark; restart
    /// required) reporting success would silently diverge or lose
    /// the write at the next snapshot/resync. `None` when not
    /// poisoned (healthy followers keep their node-local writes).
    pub(crate) fn apply_poison_error(&self) -> Option<Error> {
        let state = self.replication()?;
        state.apply_poison()?;
        Some(state.read_only_error())
    }

    /// The on-disk root, if this is an on-disk engine.
    pub fn root(&self) -> Option<&Path> {
        self.backend.root()
    }

    pub(crate) fn catalog(&self) -> &RwLock<BTreeMap<String, Arc<TableHandle>>> {
        &self.catalog
    }

    pub(crate) fn backend(&self) -> &Backend {
        &self.backend
    }
}

#[cfg(test)]
mod stale_handle_tests {
    use super::super::*;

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
    use super::super::*;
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
