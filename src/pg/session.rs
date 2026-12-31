use super::*;

#[derive(Clone)]
pub(super) struct EsuyoParamProvider {
    pub(super) listen_port: u16,
    pub(super) replication: Option<Arc<crate::repl::ReplState>>,
    pub(super) engine: Option<Arc<Engine>>,
}

impl Debug for EsuyoParamProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EsuyoParamProvider")
            .field("listen_port", &self.listen_port)
            .finish()
    }
}

impl ServerParameterProvider for EsuyoParamProvider {
    fn server_parameters<C>(&self, client: &C) -> Option<HashMap<String, String>>
    where
        C: ClientInfo,
    {
        install_cancel_routing(client);
        // Effective startup timezone/styles, so the
        // reported ParameterStatus matches the seeded session.
        let mut seeded: HashMap<String, String> = HashMap::new();
        seed_params_from_startup(client.metadata(), &mut seeded);
        let eff_zone = seeded
            .get("timezone")
            .cloned()
            .unwrap_or_else(|| "UTC".to_string());
        let eff_iv = seeded
            .get("intervalstyle")
            .cloned()
            .unwrap_or_else(|| "postgres".to_string());
        let eff_ds = seeded
            .get("datestyle")
            .cloned()
            .unwrap_or_else(|| "ISO, MDY".to_string());
        let mut provider = DefaultServerParameterProvider::default();
        provider.server_version = SERVER_VERSION.to_string();
        provider.date_style = eff_ds.clone();
        provider.time_zone = eff_zone.clone();
        provider.scram_iterations = SCRAM_ITERATIONS;
        if let Some(engine) = &self.engine {
            if let Some(user) = client.metadata().get(pgwire::api::METADATA_USER) {
                // Report the login user's own SUPERUSER attribute;
                // the bootstrap user with no catalog row is a
                // superuser, an unknown (trust-mode) user is not —
                // matching the session identity registered for the
                // connection.
                provider.is_superuser = engine
                    .role_def(user)
                    .map(|d| d.superuser)
                    .unwrap_or_else(|| user == &engine.bootstrap_user());
            }
        }
        let mut params = provider.server_parameters(client)?;
        params.insert("timezone".to_string(), eff_zone);
        params.insert("intervalstyle".to_string(), eff_iv);
        params.insert("datestyle".to_string(), eff_ds);
        params.insert("port".to_string(), self.listen_port.to_string());
        if let Some(state) = &self.replication {
            params.insert("esuyo_role".to_string(), state.role().as_str().to_string());
            params.insert("esuyo_term".to_string(), state.term().to_string());
            params.insert(
                "esuyo_applied_seq".to_string(),
                state.applied_seq().to_string(),
            );
            params.insert(
                "esuyo_last_write_seq".to_string(),
                state.last_write_seq().to_string(),
            );
            let raft_info = state.raft_info();
            params.insert(
                "esuyo_raft_state".to_string(),
                if raft_info.raft_state.is_empty() {
                    "none".to_string()
                } else {
                    raft_info.raft_state.clone()
                },
            );
            params.insert(
                "esuyo_commit_index".to_string(),
                raft_info.commit_index.to_string(),
            );
            params.insert(
                "in_hot_standby".to_string(),
                if matches!(state.role(), crate::repl::Role::Replica) {
                    "on".to_string()
                } else {
                    "off".to_string()
                },
            );
            params.insert(
                "default_transaction_read_only".to_string(),
                if state.is_write_allowed() {
                    "off".to_string()
                } else {
                    "on".to_string()
                },
            );
        }
        Some(params)
    }
}

/// Extension slot that keeps a backend's `pg_stat_activity` RAII guard
/// alive for exactly as long as the pgwire connection. The field is
/// intentionally never read: dropping it is the whole point.
#[allow(dead_code)]
struct PgSessionRegistration(pub(super) crate::sql::sessions::SessionGuard);

/// RAII CONNECTION LIMIT reservation for one in-flight login (R5-4):
/// taken at startup before authentication, released exactly once —
/// either when `session_state` registers the real session (the slot
/// transfers to the session count) or when the connection's
/// extensions are dropped (auth failure / disconnect). Dropping the
/// guard is the release path; `release` is idempotent.
pub(super) struct RoleConnReservation {
    pub(super) engine: Arc<Engine>,
    pub(super) user: String,
    pub(super) released: AtomicBool,
}

impl RoleConnReservation {
    pub(super) fn release(&self) {
        if !self.released.swap(true, Ordering::SeqCst) {
            self.engine.release_role_connection(&self.user);
        }
    }
}

impl Drop for RoleConnReservation {
    fn drop(&mut self) {
        self.release();
    }
}

/// Publish one pgwire connection in the shared session registry so SQL
/// (`pg_stat_activity`, `pg_cancel_backend`) can see it. The guard is
/// stored in client extensions: disconnect drops it and removes the row.
pub(super) fn register_pg_session<C>(client: &C)
where
    C: ClientInfo,
{
    let extensions = client.session_extensions();
    if extensions.get::<PgSessionRegistration>().is_some() {
        return;
    }
    let (pid, _) = client.pid_and_secret_key();
    let addr = client.socket_addr();
    let metadata = client.metadata();
    // Display only (pg_stat_activity): an absent identity stays
    // absent (#631) instead of impersonating the bootstrap user.
    let user = metadata
        .get(pgwire::api::METADATA_USER)
        .cloned()
        .unwrap_or_default();
    let app = metadata
        .get("application_name")
        .cloned()
        .unwrap_or_default();
    let guard = crate::sql::sessions::registry().register(
        pid,
        user,
        app,
        addr.ip().to_string(),
        Some(i32::from(addr.port())),
    );
    extensions.insert::<PgSessionRegistration>(PgSessionRegistration(guard));
}

// ---------------------------------------------------------------------------
// Session state and session-level statements
// ---------------------------------------------------------------------------

/// Monotonic id per pgwire connection, used as the `currval` session key
/// (design §10.6). Ids never repeat for the life of the server process.
static NEXT_SEQUENCE_SESSION: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
pub(super) struct SessionState {
    /// Named cursors declared in this session. Non-HOLD cursors are dropped
    /// at COMMIT/ROLLBACK; all are dropped when the session ends (Drop).
    pub(super) cursors: HashMap<String, CursorState>,
    /// Names of every statement successfully `Parse`d on this
    /// connection (the unnamed/default name included). The pgwire
    /// portal store exposes no "clear all statements" operation, so
    /// `DISCARD ALL` / `DEALLOCATE ALL` remove statements by name
    /// from this set (#167). Entries for statements since replaced,
    /// Closed or Deallocated are harmless stale names.
    pub(super) prepared_names: std::collections::HashSet<String>,
    /// Names of every portal currently live in the portal store
    /// (named, unnamed/default and DECLARE cursor portals), in
    /// creation order (#622). The store exposes no listing, so
    /// transaction-end cleanup removes portals by tracked name.
    pub(super) portal_names: Vec<String>,
    /// THE lifetime rule for wire-layer cached state (round 3,
    /// #622/#632/#633; measured against PostgreSQL 18.7):
    ///
    /// - **Portals and DECLARE cursors are owned by the
    ///   (sub)transaction that created them.** They die when that
    ///   (sub)transaction ends by ANY path (COMMIT, ROLLBACK,
    ///   failed COMMIT publish, ROLLBACK TO SAVEPOINT, implicit
    ///   segment end, disconnect). The one exception: WITH HOLD
    ///   cursor portals/cursors are re-owned by the session at a
    ///   successful top-level COMMIT. This journal records every
    ///   portal/cursor created (or rebound) while a block is
    ///   open, tagged with the epoch (subtransaction id) that
    ///   owns it, so endings destroy by epoch membership — never
    ///   by position/length, which Close/DEALLOCATE removals
    ///   would desynchronise (#633).
    /// - **Prepared statements are session-owned.** A `Parse`d
    ///   statement survives every transaction and subtransaction
    ///   ending, whatever its kind and however the ending went
    ///   (measured: SELECT/INSERT/SET/COMMIT/... all Describe
    ///   cleanly after ROLLBACK, ROLLBACK TO and a 40001 failed
    ///   COMMIT on PG 18.7). Only Close('S')/DEALLOCATE/
    ///   DISCARD ALL/session end destroy them. Data safety does
    ///   not need statement destruction: a surviving statement
    ///   can only run through a fresh Bind, whose portal is
    ///   owned by the new transaction (#632: drivers cache
    ///   prepared COMMIT across a failed publish and retry it).
    /// - RELEASE SAVEPOINT merges the subtransaction upward:
    ///   its journal entries are retagged to the parent epoch,
    ///   so a later ROLLBACK TO an outer savepoint still
    ///   destroys them. Same-name SAVEPOINT replacement does
    ///   the same for the replaced savepoint's epoch.
    pub(super) tx_journal: Vec<TxOwnedEntry>,
    /// Epoch (subtransaction id) per live savepoint, parallel to
    /// `savepoint_params`. Epoch 0 is the top-level block.
    pub(super) savepoint_epochs: Vec<u64>,
    /// Monotonic source of savepoint epoch ids for this session.
    pub(super) next_subxact: u64,
    /// Unique per-connection sequence session (0 is reserved for embedded
    /// callers that have no pgwire session). Also keys the engine's
    /// explicit-transaction staging buffer for this connection.
    pub(super) seq_session_id: u64,
    /// Authenticated role name for this connection (session identity
    /// registered with the engine at session-state creation).
    auth_user: String,
    /// Engine back-reference for the `Drop` rollback below: a
    /// connection that disappears mid-block must discard its staged
    /// rows (they were never landed, so this is a pure buffer drop).
    pub(super) engine: Option<Arc<Engine>>,
    pub(super) params: HashMap<String, String>,
    /// `params` snapshot taken at BEGIN: PostgreSQL `SET` is
    /// transactional, so ROLLBACK (including COMMIT of a failed
    /// block) restores it. Cleared on COMMIT.
    pub(super) tx_params_snapshot: Option<HashMap<String, String>>,
    /// Per-savepoint `params` snapshots (name, snapshot), in
    /// SAVEPOINT order; ROLLBACK TO restores the named one.
    pub(super) savepoint_params: Vec<(String, HashMap<String, String>)>,
    /// Parameter names set with `SET LOCAL` in the current
    /// transaction block: reverted at COMMIT and ROLLBACK alike
    /// (review N21).
    pub(super) tx_local_params: Vec<String>,
    /// Value each SET LOCAL name reverts to at COMMIT: the value in
    /// effect just before the first SET LOCAL, retargeted by any
    /// later plain SET in the same block. Kept
    /// separate from the BEGIN snapshot so ROLLBACK still restores
    /// the untouched BEGIN values wholesale.
    pub(super) tx_local_saved: Vec<(String, Option<String>)>,
    pub(super) wrote_in_tx: bool,
    pub(super) copy_in: Option<CopyInState>,
    /// Deferred executemany INSERT parameter sets (Phase 7b
    /// coalescing, extended protocol only; see `on_execute`).
    pub(super) deferred: Option<DeferredExecutes>,
    /// BindCompletes suppressed for binds whose Execute will be
    /// deferred (sent interleaved at flush time to preserve the
    /// exact wire order BindComplete/CommandComplete pairs).
    pub(super) deferred_binds: usize,
    /// BindCompletes already sent by a flush that ran between Bind
    /// and Execute (e.g. an intervening Describe): credited to the
    /// next deferred batch so its flush does not re-send them.
    pub(super) deferred_binds_credit: usize,
    /// A deferred batch errored: remaining executes of this
    /// pipeline are consumed silently until Sync (PostgreSQL
    /// pipeline error semantics).
    pub(super) skip_until_sync: bool,
    /// Sequence number assigned to the next deferred execute in
    /// this sync cycle (reset at Sync / simple Query). Describe
    /// markers and batch `first_seq` s are expressed in it.
    pub(super) deferred_execute_seq: usize,
    /// Pending deferred Describe(portal) responses (Phase 7d,
    /// Bug #16): execute sequence numbers whose NoData must be
    /// emitted at flush between that execute's BindComplete and
    /// CommandComplete. psycopg/libpq send Bind/Describe/Execute
    /// per row; answering Describe immediately would force a
    /// flush (batch of one) per row, so the NoData is queued and
    /// interleaved at flush instead — same wire order, one
    /// coalesced append for the whole pipeline. FIFO: markers
    /// are pushed in nondecreasing execute-seq order, so taking
    /// a seq's markers is a front pop, never a scan.
    pub(super) deferred_no_data: std::collections::VecDeque<usize>,
    /// A deferred INSERT batch failed with a class-42
    /// (analysis) error (#670 round 2): the unnamed portal
    /// (and the unnamed statement when bound from it) must be
    /// destroyed at the next Sync/Describe, mirroring
    /// `do_query`'s plan-failure rule — deferred executes
    /// never reach `do_query`, and `flush_deferred` has no
    /// portal-store access.
    pub(super) deferred_plan_error: bool,
    /// Pending deferred ParseComplete responses (Bug #22): a
    /// pipelined client that re-Parses the unnamed statement per
    /// row (`Parse/Bind/Execute` repeated, one Sync per N) must not
    /// force a flush of the deferred batch at every Parse — that
    /// collapsed the batch to one execute per append (one WAL
    /// group-commit fsync per row, ~1k rows/s on the bench host).
    /// Instead the ParseComplete is queued keyed by the execute
    /// sequence it *follows* (the last deferred execute before the
    /// Parse arrived) and emitted by `flush_deferred` right after
    /// that execute's CommandComplete — byte-identical wire order,
    /// one coalesced append for the whole Sync interval. FIFO in
    /// nondecreasing seq order, like `deferred_no_data`.
    pub(super) deferred_parse_complete_after: std::collections::VecDeque<usize>,
    /// Last `(sql, param_count) -> eligible` memo for
    /// `deferred_sql_eligible_cached` (pipelined clients re-check
    /// the same named statement per row; the parse is not free).
    pub(super) elig_cache: Option<(String, usize, bool)>,
    /// When the in-flight COPY FROM started, for the metrics
    /// registry's COPY latency accounting at CopyDone.
    pub(super) copy_started_at: Option<std::time::Instant>,
    /// Shared cancel watcher arming the active COPY IN's token
    /// (current-token registration cleared at CopyDone/CopyFail).
    pub(super) copy_shared: Option<Arc<CancelShared>>,
    /// True once the first extended-protocol message of the current
    /// Sync cycle pumped pending NOTIFYs (review N4: pending
    /// notifications precede the cycle's first response, while
    /// mid-cycle pumps stay suppressed).
    pub(super) ext_notify_pumped: bool,
}

pub(super) struct DeferredExecutes {
    pub(super) sql: String,
    pub(super) param_oids: Vec<Option<u32>>,
    pub(super) sets: Vec<Vec<Value>>,
    /// Leading sets whose BindComplete was already sent (by a
    /// flush-before-store of a previous batch); flush must not
    /// re-send BindComplete for them.
    pub(super) binds_sent: usize,
    /// `deferred_execute_seq` of `sets[0]` (see `SessionState`).
    pub(super) first_seq: usize,
    /// When the batch was created (first execute queued). The
    /// flush arms its token with the remaining statement-timeout
    /// budget so queueing time counts against the deadline.
    pub(super) queued_at: std::time::Instant,
}

/// Env-gated (`ESUYO_WIRE_LOG=1`) frontend-message trace for
/// diagnosing client pipeline shapes (Phase 7d Bug #16). Off by
/// default; stderr only.
fn wire_log_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_WIRE_LOG").is_some())
}

pub(super) fn wire_log(msg: std::fmt::Arguments<'_>) {
    if wire_log_enabled() {
        crate::log_line!("[wire] {msg}");
    }
}

pub(super) fn lock_session(
    state: &std::sync::Mutex<SessionState>,
) -> std::sync::MutexGuard<'_, SessionState> {
    match state.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// End-of-transaction parameter handling: with `restore`, session
/// params revert to the BEGIN snapshot (PostgreSQL transactional
/// `SET`); otherwise the snapshot is dropped and the in-block
/// values stand. Savepoint snapshots never survive the block.
pub(super) fn end_tx_params(session: &std::sync::Mutex<SessionState>, restore: bool) {
    let mut guard = lock_session(session);
    // SET LOCAL values revert at COMMIT too (not only ROLLBACK):
    // restore every locally-set name to its tx_local_saved value.
    guard.tx_local_params.clear();
    for (name, value) in std::mem::take(&mut guard.tx_local_saved) {
        match value {
            Some(v) => {
                guard.params.insert(name, v);
            }
            None => {
                guard.params.remove(&name);
            }
        }
    }
    if restore {
        if let Some(snap) = guard.tx_params_snapshot.take() {
            guard.params = snap;
        }
    } else {
        guard.tx_params_snapshot = None;
    }
    guard.savepoint_params.clear();
    guard.savepoint_epochs.clear();
}

/// One portal/cursor owned by a (sub)transaction epoch (#633):
/// see the lifetime rule on `SessionState::tx_journal`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum TxOwnedKind {
    Portal,
    Cursor,
}

#[derive(Clone, Debug)]
pub(super) struct TxOwnedEntry {
    pub(super) kind: TxOwnedKind,
    pub(super) name: String,
    pub(super) epoch: u64,
}

impl Drop for SessionState {
    fn drop(&mut self) {
        // Connection teardown inside an explicit transaction block
        // discards everything staged (the transactions design notes): the rows
        // were never landed, so nothing else is owed.
        if let Some(engine) = &self.engine {
            let _ = engine.explicit_tx_rollback(self.seq_session_id);
            engine.clear_role_session(self.seq_session_id);
            // Connection close cleanup: subscriptions, pending
            // notifications and any held row locks die with the
            // session (the rollback above already released locks
            // and discarded staged notifications).
            engine.notify_remove_session(self.seq_session_id);
            engine.release_session_locks(self.seq_session_id);
        }
    }
}

/// The ONE wire-layer resolution path for per-role limits (#513
/// round 2): for each name, fill `params` from `user`'s stored
/// ALTER ROLE value when the param is absent (callers clear the
/// param first at RESET / DISCARD ALL / SET ... TO DEFAULT, which
/// is exactly PostgreSQL's "RESET restores the role boot value"),
/// then mirror the resulting param into the session GUC store (or
/// clear the store entry when neither source has a value). At
/// login a startup-packet value already in `params` wins over the
/// role value, as before. The engine-side twin for the store
/// alone is `Engine::resolve_role_limits_store`.
pub(super) fn resolve_role_limits(
    params: &mut std::collections::HashMap<String, String>,
    engine: &Engine,
    sid: u64,
    user: &str,
    names: &[&str],
) {
    for &guc in names {
        if !params.contains_key(guc) {
            if let Some(v) = engine.role_guc_get(user, guc) {
                params.insert(guc.to_string(), v);
            }
        }
        match params.get(guc).cloned() {
            Some(v) => engine.session_guc_set(sid, guc, &v, false),
            None => engine.session_guc_reset(sid, Some(guc)),
        }
    }
}

/// #688 round 3/4: committed autocommit write executes of the
/// current Sync cycle, as a lock-free counter in its own session
/// extension (round 4: the per-execute success path must not pay
/// session-mutex round trips — reads happen only on error paths,
/// the one atomic add per successful write execute is the whole
/// success-path cost). Writes staged inside an explicit
/// transaction do not count; a COMMIT/END (incl. AND CHAIN)
/// publishing them does. Reset at Sync and at a simple Query.
pub(super) struct CycleCommittedWrites(pub(super) Arc<std::sync::atomic::AtomicUsize>);

pub(super) fn cycle_committed_counter<C>(client: &C) -> Arc<std::sync::atomic::AtomicUsize>
where
    C: ClientInfo,
{
    client
        .session_extensions()
        .get_or_insert_with(|| {
            CycleCommittedWrites(Arc::new(std::sync::atomic::AtomicUsize::new(0)))
        })
        .0
        .clone()
}

pub(super) fn session_state<C>(
    client: &C,
    engine: &Arc<Engine>,
) -> Arc<std::sync::Mutex<SessionState>>
where
    C: ClientInfo,
{
    let state = client.session_extensions().get_or_insert_with(|| {
        let mut state = SessionState::default();
        state.seq_session_id = NEXT_SEQUENCE_SESSION.fetch_add(1, Ordering::Relaxed);
        state.engine = Some(Arc::clone(engine));
        // #631: absent identity never defaults to the bootstrap
        // superuser. A connection that reaches statement handling
        // without a startup user (refused at startup by
        // EnumStartupHandler; this is the defence-in-depth second
        // layer for any other route) registers as the empty,
        // unprivileged identity "" — not a catalog role and not
        // the bootstrap user, so identity_for_session yields
        // superuser=false and server-path authority is refused.
        let user = client
            .metadata()
            .get(pgwire::api::METADATA_USER)
            .cloned()
            .unwrap_or_default();
        state.auth_user = user.clone();
        engine.register_role_session(state.seq_session_id, &user);
        // Startup timezone/styles: seed from the
        // startup packet metadata saved at connect time.
        let metadata = client.metadata().clone();
        seed_params_from_startup(&metadata, &mut state.params);
        // #318/round-2 F1: ALTER ROLE ... SET timeout defaults seed
        // at login, under any startup-packet value for the same name.
        for guc in TIMEOUT_GUCS {
            if !state.params.contains_key(guc) {
                if let Some(v) = engine.role_guc_get(&user, guc) {
                    state.params.insert(guc.to_string(), v);
                }
            }
        }
        // #345/round-2 F1: startup/role-seeded timeout values land
        // in the same canonical store as SET; an unparseable seeded
        // value (only reachable from a legacy catalog row written
        // before entry-path validation) is dropped (the server
        // default applies).
        for guc in TIMEOUT_GUCS {
            if let Some(v) = state.params.get(guc).cloned() {
                match crate::sql::session_guc::canonical_timeout_guc_value(guc, &v) {
                    Ok(c) => {
                        state.params.insert(guc.to_string(), c);
                    }
                    Err(_) => {
                        state.params.remove(guc);
                    }
                }
            }
        }
        // The lock-timeout resolver reads the session GUC store, so
        // mirror a seeded lock_timeout there (wire SET mirrors too).
        if let Some(v) = state.params.get("lock_timeout").cloned() {
            engine.session_guc_set(state.seq_session_id, "lock_timeout", &v, false);
        }
        // #547: seed the bound listen port (recorded at server start
        // from the bound listener address) into both stores, so
        // SHOW, current_setting() and pg_settings report the one
        // bound value. SET/RESET of `port` refuse (55P02), and
        // RESET ALL falls back to the same recorded value.
        if let Some(p) = crate::sql::pg_funcs::listen_port() {
            let v = p.to_string();
            engine.session_guc_set(state.seq_session_id, "port", &v, false);
            state.params.insert("port".to_string(), v);
        }
        // #513 (merged with #354 above; round 2: the ONE resolution
        // function): ALTER ROLE ... SET of the esuyo limits seeds
        // at login through `resolve_role_limits` — under any
        // startup-packet value — mirroring into the GUC store so
        // SHOW, current_setting() and the resolvers agree.
        resolve_role_limits(
            &mut state.params,
            engine,
            state.seq_session_id,
            &user,
            &crate::sql::session_guc::ROLE_LIMIT_GUCS,
        );
        std::sync::Mutex::new(state)
    });
    // R5-4: the registered session now counts against the CONNECTION
    // LIMIT itself, so release the login reservation taken at
    // startup (transfers the slot; no gap, no double count). Done
    // AFTER `get_or_insert_with` returns: pgwire holds the
    // extensions write lock while running the closure, so touching
    // the extensions from inside it would deadlock.
    if let Some(reservation) = client.session_extensions().get::<RoleConnReservation>() {
        reservation.release();
    }
    state
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SessionCmd {
    Set(Vec<(String, String)>),
    /// `SET LOCAL...`: transactional-scope only.
    SetLocal(Vec<(String, String)>),
    /// `SET ROLE` / `SET SESSION AUTHORIZATION` / `RESET ROLE`: falls
    /// through to the engine, which owns role-session identity.
    RoleSet(String),
    Reset(Option<String>),
    Show(String),
    ShowAll,
    Begin,
    /// `LOCK TABLE ...` (pg_dump acquires ACCESS SHARE before dumping a
    /// table): table names and mode, for the transaction-block and
    /// per-mode privilege checks. The lock itself is a no-op (we have
    /// single-writer DML).
    LockTable {
        tables: Vec<String>,
        mode: String,
    },
    Commit,
    Rollback,
    /// `SAVEPOINT <name>`: snapshots the session's staged buffer in
    /// the engine (see the TRANSACTIONS design notes).
    Savepoint(String),
    ReleaseSavepoint(String),
    RollbackToSavepoint(String),
    DiscardAll,
    /// `DISCARD TEMP|PLANS|SEQUENCES` (upper-case keyword): identity
    /// unchanged. SEQUENCES clears the session's currval/lastval
    /// state; TEMP/PLANS have no modelled state to drop.
    DiscardOther(&'static str),
    Deallocate(Option<String>),
    /// `DECLARE <name> [WITH HOLD] CURSOR [WITH HOLD] FOR <select>`.
    Declare {
        name: String,
        query: String,
        hold: bool,
    },
    /// `FETCH [direction] [count] [FROM|IN] <name>`.
    Fetch {
        name: String,
        amount: FetchAmount,
        dir: FetchDir,
    },
    /// `MOVE [direction] [count] [FROM|IN] <name>`.
    Move {
        name: String,
        amount: FetchAmount,
        dir: FetchDir,
    },
    /// `CLOSE <name>` / `CLOSE ALL` (empty name means all).
    Close(String),
    /// `LISTEN <channel>`
    Listen(String),
    /// `UNLISTEN [<channel>]` (`None` = `UNLISTEN *`)
    Unlisten(Option<String>),
    /// `NOTIFY <channel> [, '<payload>']`
    Notify {
        channel: String,
        payload: String,
    },
    /// Malformed LISTEN/UNLISTEN/NOTIFY (syntax error, SQLSTATE 42601).
    ListenBad(String),
    CopyIn(CopySpec),
    CopyOut(CopySpec),
    CopyBad(&'static str, String),
    Unsupported(String),
    Other,
}

/// Effective idle timeout: a session `SET` (including `0` =
/// disabled) wins over the session GUC store (`set_config`/role
/// values), then the server flag default (`server_default_ms`,
/// 0 = off). `RESET` removes the session value, falling back to
/// the server default. Stored values are canonical (#345) and
/// parse exactly; anything unparseable (only reachable via raw
/// `set_config`) falls back to the server default.
pub(super) fn resolve_session_timeout_ms(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
    name: &str,
    server_default_ms: u64,
) -> u64 {
    let (raw, sid) = {
        let guard = lock_session(session);
        (guard.params.get(name).cloned(), guard.seq_session_id)
    };
    let raw = inner.engine.session_guc_get(sid, name).or(raw);
    match raw.as_deref() {
        Some(v) => inner
            .engine
            .idle_timeout_ms_value(v)
            .unwrap_or(server_default_ms),
        None => server_default_ms,
    }
}

/// Fractional digits used for TIMESTAMP values in *text* results and
/// COPY TO (the binary wire format is fixed at microseconds by the
/// PostgreSQL protocol and is never affected). `SET
/// esuyo_timestamp_precision = 9` opts into lossless tick-data export;
/// anything else (including an absent setting) keeps PostgreSQL's
/// 6-digit default. Values are validated here so `SHOW` and the
/// encoder cannot disagree.
/// Session time-zone name (`SET TIME ZONE` / `SET timezone`), default
/// `UTC`. The parsed zone is entered around blocking engine calls
/// (thread-local) and threaded explicitly into text encoding.
pub(super) fn resolve_session_zone_name(session: &Arc<std::sync::Mutex<SessionState>>) -> String {
    lock_session(session)
        .params
        .get("timezone")
        .cloned()
        .unwrap_or_else(|| "UTC".to_string())
}

/// Session `intervalstyle` value (default postgres).
pub(super) fn resolve_session_interval_style(
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> crate::sql::tz::IntervalStyle {
    // Borrowed (no clone): suspended-portal streams re-resolve this
    // per poll (#267), so it must stay allocation-free.
    let guard = lock_session(session);
    guard
        .params
        .get("intervalstyle")
        .and_then(|s| crate::sql::tz::IntervalStyle::parse(s))
        .unwrap_or(crate::sql::tz::IntervalStyle::Postgres)
}

/// Session `intervalstyle` entered around blocking engine calls
/// alongside the zone.
pub(super) fn enter_session_interval_style(
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> crate::sql::tz::IntervalStyleGuard {
    crate::sql::tz::enter_interval_style(resolve_session_interval_style(session))
}

/// Report timezone/style SETs to the client via ParameterStatus
/// (PostgreSQL reports these GUCs).
pub(super) async fn feed_reported_params<C>(client: &mut C, pairs: &[(String, String)])
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    for (name, value) in pairs {
        let is_default = value.eq_ignore_ascii_case("DEFAULT");
        let report: Option<(&str, String)> = match name.as_str() {
            "timezone" => Some((
                "timezone",
                if is_default {
                    "UTC".to_string()
                } else {
                    value.clone()
                },
            )),
            "intervalstyle" => Some((
                "intervalstyle",
                if is_default {
                    "postgres".to_string()
                } else {
                    value.clone()
                },
            )),
            "datestyle" => Some((
                "datestyle",
                if is_default {
                    "ISO, MDY".to_string()
                } else {
                    value.clone()
                },
            )),
            _ => None,
        };
        if let Some((rname, rvalue)) = report {
            let _ = client
                .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                    rname.to_string(),
                    rvalue.clone(),
                )))
                .await;
            if rname == "timezone" {
                let _ = client
                    .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                        "TimeZone".to_string(),
                        rvalue,
                    )))
                    .await;
            }
        }
    }
}

/// Whether a `SET` parameter name is recognised (limits-batch,
///  L2-3; allowlist widened in per
/// ): PostgreSQL rejects unknown names with
/// `42704`, except custom variable classes (any name containing a
/// dot, e.g. `myapp.x`, `esuyo.consistency`), which are stored
/// verbatim. Accepted: every PG 18.7 user/superuser-settable GUC
/// (`PG_USER_SETTABLE_NAMES`), the special-GUC/long-form names main
/// accepted (`names` from SET NAMES, `role`, `session_authorization`,
/// `authorization` from SET SESSION AUTHORIZATION), and exactly
/// the three settable `esuyo_*` knobs — other `esuyo_*` names
/// (read-only status values, startup-only knobs like
/// `esuyo_repl_insecure_loopback`) are rejected like any unknown
/// name. Start-only names this server reports via SHOW (PG
/// internal/postmaster context, e.g. `port`) are NOT accepted
/// here; `validate_set_names` refuses them with 55P02 (#550).
/// Names arrive lower-cased from `parse_set`.
pub(super) fn accepted_set_name(name: &str) -> bool {
    if name.contains('.') {
        return true;
    }
    if PG_USER_SETTABLE_NAMES.binary_search(&name).is_ok() {
        return true;
    }
    matches!(
        name,
        "authorization"
            | "esuyo_query_memory_limit"
            | "esuyo_result_memory_limit"
            | "esuyo_timestamp_precision"
            | "names"
            | "role"
            | "session_authorization"
    )
}

/// Reject unrecognised `SET` names with PostgreSQL's `42704`
/// (limits-batch, L2-3). Previously every name was silently
/// stored, so `SHOW nosuchparam` happily returned the stored value
/// and operators could believe a setting took effect when it did
/// not (e.g. `SET esuyo_repl_insecure_loopback = on`).
pub(super) fn validate_set_names(pairs: &[(String, String)]) -> std::result::Result<(), ErrorInfo> {
    for (name, _) in pairs {
        if let Some(msg) = crate::sql::session_guc::immutable_setting_message(name) {
            // Start-only GUC (PostgreSQL 55P02): postmaster names
            // cannot be changed without restarting the server,
            // internal ones cannot be changed at all (#550).
            return Err(err_info("55P02", msg));
        }
        if !accepted_set_name(name) {
            return Err(err_info(
                "42704",
                format!("unrecognized configuration parameter \"{name}\""),
            ));
        }
    }
    Ok(())
}

/// Validate `intervalstyle`/`datestyle` SET values (22023 on bogus
/// values); canonicalises in place.
pub(super) fn validate_style_params(
    pairs: &mut [(String, String)],
) -> std::result::Result<(), ErrorInfo> {
    for (name, value) in pairs.iter_mut() {
        if value.eq_ignore_ascii_case("DEFAULT") {
            continue;
        }
        if name == "intervalstyle" {
            match crate::sql::tz::canonical_intervalstyle(value) {
                Some(c) => *value = c,
                None => {
                    return Err(err_info(
                        "22023",
                        format!("invalid value for parameter \"intervalstyle\": \"{value}\""),
                    ))
                }
            }
        } else if name == "datestyle" {
            match crate::sql::tz::canonical_datestyle(value) {
                Some(c) => *value = c,
                None => {
                    return Err(err_info(
                        "22023",
                        format!("invalid value for parameter \"datestyle\": \"{value}\""),
                    ))
                }
            }
        }
    }
    Ok(())
}

/// Decode parameters with the session zone entered, so text-format
/// `TIMESTAMPTZ` parameters without an explicit offset parse in the
/// session zone (PostgreSQL semantics).
pub(super) fn decode_params_in_session_zone(
    portal: &Portal<PgStatement>,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> Result<(Vec<Value>, Vec<Option<u32>>), ErrorInfo> {
    let _guard = crate::sql::tz::enter_zone(&resolve_session_zone_name(session));
    let _style_guard = enter_session_interval_style(session);
    decode_params(portal)
}

pub(super) fn session_is_superuser_live(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> bool {
    let sid = lock_session(session).seq_session_id;
    inner.engine.session_is_superuser(sid)
}
