//! Table-granularity row locks behind `SELECT ... FOR UPDATE` /
//! `FOR SHARE` / `FOR NO KEY UPDATE` / `FOR KEY SHARE` and the
//! locking-clause forms of `UPDATE`/`DELETE`.
//!
//! Guarantee (documented in `docs/USER-GUIDE.md`): locks are taken
//! per *table*, not per row — this engine's storage is columnar
//! segments without stable per-row identities, and its writer
//! paths are already serialised per statement. A lock requested
//! `FOR UPDATE` on table `t` therefore blocks every concurrent
//! `UPDATE`/`DELETE` on `t` (a superset of PostgreSQL's row-level
//! behaviour: PostgreSQL would only block writers of the locked
//! rows). It is never a silent no-op: a conflicting writer or
//! locking reader either waits until the holder's transaction
//! ends, fails immediately (`NOWAIT`, SQLSTATE `55P03`), skips
//! the locked table (`SKIP LOCKED`), or fails with a deadlock
//! error (`40P01`) when its wait would close a cycle. `statement_
//! timeout` (the statement `CancelToken` deadline) bounds waits.
//!
//! Modes and the conflict matrix follow PostgreSQL's tuple-lock
//! modes. `FOR NO KEY UPDATE` maps to `NoKeyUpdate` and `FOR KEY
//! SHARE` to `KeyShare` at the plan layer (the SQL parser only
//! distinguishes UPDATE/SHARE, so the pre-parser rewrite in
//! `pg_compat` widens them; see `LockSpec`).
//!
//! Locks are held until the end of the holding session's explicit
//! transaction (COMMIT/ROLLBACK/disconnect), or until the end of
//! the statement in autocommit. Savepoint rollback releases locks
//! taken after the savepoint, as in PostgreSQL. `pg_locks` exposes
//! one row per held (and per waiting) lock.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::error::{Error, Result};
use crate::CancelToken;

/// Tuple-lock strengths, weakest to strongest conflict-wise.
/// `KeyShare`/`NoKeyUpdate` are currently only reachable via the
/// documented strength-collapsing rewrite (`FOR KEY SHARE` ->
/// `SHARE`, `FOR NO KEY UPDATE` -> `UPDATE` in `pg_compat`), so
/// the parser never constructs them yet; the variants (and their
/// conflict-matrix rows) are exercised by unit tests.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockMode {
    /// Relation-granularity ROW EXCLUSIVE lock: taken by every
    /// `INSERT` statement on its target table for the statement
    /// (or the explicit block). It is the weakest mode — it
    /// conflicts ONLY with `AccessExclusive`, so concurrent
    /// inserts and tuple locks never block behind it, while DDL
    /// that replaces the target (`DROP`/`ALTER`/`RENAME`/
    /// `TRUNCATE`) waits until the insert finishes (or the insert
    /// waits behind in-flight DDL). Without it an autocommit
    /// `INSERT ... SELECT` could append into a handle that a
    /// racing `DROP`/`CREATE` had already replaced. Declared
    /// weakest so acquiring it never downgrades a stronger lock
    /// the same session already holds on the table.
    RowExclusive,
    KeyShare,
    NoKeyUpdate,
    Share,
    /// Internal statement writer lock (`UPDATE`/`DELETE` target),
    /// held for the statement (or the block, inside one). Displayed
    /// as `UpdateLock` in `pg_locks`, like the explicit tuple lock
    /// it replaced, but kept distinct so that ACCESS EXCLUSIVE
    /// DDL does not wait behind an in-flight writer statement:
    /// the storage layer's optimistic publish check (schema
    /// generation) already aborts a scan-stage `DELETE` when DDL
    /// races it (40001), and blocking ALTER behind a paused scan
    /// would defeat that protocol. Explicit `FOR UPDATE` locks
    /// (`Update`) still block DDL, and writer locks still block
    /// every tuple mode.
    WriterUpdate,
    Update,
    /// Relation-granularity ACCESS EXCLUSIVE lock (review N6):
    /// taken by `DROP TABLE`/`TRUNCATE`/`ALTER TABLE`/`RENAME`/
    /// `VACUUM FULL`/`DROP INDEX` on the target table. In
    /// PostgreSQL it conflicts with every other relation lock,
    /// including the RowShareLock every locking clause takes on
    /// the relation — modelled here as conflicting with every
    /// tuple-lock mode (and itself), and every tuple mode
    /// conflicting with it.
    AccessExclusive,
}

impl LockMode {
    /// PostgreSQL `pg_locks.mode` spelling for tuple locks.
    /// `WriterUpdate` displays as `UpdateLock` (see the variant).
    pub fn pg_name(self) -> &'static str {
        match self {
            LockMode::RowExclusive => "RowExclusiveLock",
            LockMode::KeyShare => "KeyShareLock",
            LockMode::NoKeyUpdate => "NoKeyUpdateLock",
            LockMode::Share => "ShareLock",
            LockMode::WriterUpdate | LockMode::Update => "UpdateLock",
            LockMode::AccessExclusive => "AccessExclusiveLock",
        }
    }

    /// Whether two holders (different sessions) conflict.
    /// PostgreSQL tuple-lock matrix:
    /// KeyShare conflicts only with Update; Share conflicts with
    /// NoKeyUpdate and Update; NoKeyUpdate conflicts with Share,
    /// NoKeyUpdate and Update; Update conflicts with everything.
    /// `AccessExclusive` conflicts with every tuple/DDL mode, and
    /// every such mode conflicts with it (relation vs tuple
    /// granularity) — except the internal `WriterUpdate`, which
    /// DDL intentionally does not wait behind (see the variant).
    pub fn conflicts(self, other: LockMode) -> bool {
        use LockMode::{AccessExclusive, NoKeyUpdate, Share, Update, WriterUpdate};
        // RowExclusive conflicts only with AccessExclusive, in
        // either direction; every other pairing is compatible, so
        // the Update arms below must not claim it.
        if matches!(self, LockMode::RowExclusive) || matches!(other, LockMode::RowExclusive) {
            return matches!(self, AccessExclusive) != matches!(other, AccessExclusive);
        }
        if matches!(
            (self, other),
            (AccessExclusive, WriterUpdate) | (WriterUpdate, AccessExclusive)
        ) {
            return false;
        }
        // Update/WriterUpdate conflict with every tuple mode
        // (including themselves); NoKeyUpdate conflicts with
        // Share and itself. KeyShare and Share-vs-Share /
        // Share-vs-KeyShare are compatible.
        matches!(
            (self, other),
            (AccessExclusive, _)
                | (_, AccessExclusive)
                | (Update, _)
                | (_, Update)
                | (WriterUpdate, _)
                | (_, WriterUpdate)
                | (NoKeyUpdate, NoKeyUpdate)
                | (NoKeyUpdate, Share)
                | (Share, NoKeyUpdate)
        )
    }
}

/// One parsed locking clause (`FOR UPDATE OF t NOWAIT`, …),
/// resolved to normalized table names at execution time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockSpec {
    pub mode: LockMode,
    /// `OF <name>` target (normalized; alias or table name), when given.
    pub of: Option<String>,
    pub wait: LockWait,
}

/// Non-blocking behaviour of a locking clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockWait {
    /// Wait until the conflicting transaction ends (bounded by the
    /// statement timeout / cancellation).
    Wait,
    /// Fail at once with `55P03`.
    NoWait,
    /// Treat the locked table as empty (see module docs).
    SkipLocked,
}

/// Outcome of a lock acquisition attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireOutcome {
    /// Lock granted (and recorded unless `preexisting`).
    Granted { preexisting: bool },
    /// `SKIP LOCKED` and a conflicting lock is held elsewhere.
    Skipped,
}

/// One row of the `pg_locks` view: a held or waited-on lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockRow {
    pub pid: i32,
    pub table: String,
    pub mode: LockMode,
    pub granted: bool,
}

#[derive(Default)]
struct LockState {
    /// Per-session locks in acquisition order: `(table, mode)`.
    /// One entry per (session, table); re-acquisition merges to
    /// the stronger mode in place.
    by_session: HashMap<u64, Vec<(String, LockMode)>>,
    /// pid per session key, for `pg_locks`.
    pids: HashMap<u64, i32>,
    /// Sessions currently waiting, keyed by session: the table
    /// and the mode being waited for.
    waiters: HashMap<u64, (String, LockMode)>,
}

/// The lock manager. One per [`Engine`](crate::Engine).
#[derive(Default)]
pub struct LockManager {
    state: Mutex<LockState>,
    changed: Condvar,
}

impl LockManager {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, LockState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Sessions (other than `self_sid`) holding a lock on `table`
    /// whose mode conflicts with `mode`.
    fn conflicts_in(state: &LockState, self_sid: u64, table: &str, mode: LockMode) -> Vec<u64> {
        state
            .by_session
            .iter()
            .filter(|(sid, _)| **sid != self_sid)
            .filter_map(|(sid, locks)| {
                locks
                    .iter()
                    .find(|(t, m)| t == table && m.conflicts(mode))
                    .map(|_| *sid)
            })
            .collect()
    }

    /// Whether `sid` waiting on `table` would close a wait cycle
    /// (following waiter -> conflicting-holder edges, using each
    /// waiter's actually-requested mode). `state`'s waiter entry
    /// for `sid` must already be registered.
    fn closes_cycle(state: &LockState, sid: u64) -> bool {
        // DFS from sid's conflicting holders back to sid.
        let mut stack: Vec<u64> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        stack.push(sid);
        while let Some(cur) = stack.pop() {
            if !seen.insert(cur) {
                continue;
            }
            let Some((table, mode)) = state.waiters.get(&cur).cloned() else {
                continue;
            };
            for holder in Self::conflicts_in(state, cur, &table, mode) {
                if holder == sid {
                    return true;
                }
                stack.push(holder);
            }
        }
        false
    }

    /// Acquire `mode` on `table` for `sid`, honouring `wait`.
    /// `cancel` bounds a blocking wait (statement timeout /
    /// CancelRequest): firing it aborts the wait with
    /// `Error::Cancelled`. `pid` is recorded for `pg_locks`.
    pub fn acquire(
        &self,
        sid: u64,
        pid: i32,
        table: &str,
        mode: LockMode,
        wait: LockWait,
        cancel: Option<&CancelToken>,
    ) -> Result<AcquireOutcome> {
        let mut state = self.lock_state();
        state.pids.insert(sid, pid);
        loop {
            if let Some(token) = cancel {
                if let Err(e) = token.check() {
                    // Never leave a stale waiter entry behind: it
                    // would appear in `pg_locks` forever and could
                    // fabricate deadlock cycles for other sessions
                    // (review N2).
                    state.waiters.remove(&sid);
                    drop(state);
                    self.changed.notify_all();
                    return Err(e);
                }
            }
            let holders = Self::conflicts_in(&state, sid, table, mode);
            if holders.is_empty() {
                let locks = state.by_session.entry(sid).or_default();
                let preexisting = match locks.iter().position(|(t, _)| t == table) {
                    Some(pos) => {
                        let cur = locks[pos].1;
                        if mode > cur {
                            locks[pos].1 = mode;
                        }
                        true
                    }
                    None => {
                        locks.push((table.to_string(), mode));
                        false
                    }
                };
                state.waiters.remove(&sid);
                drop(state);
                self.changed.notify_all();
                return Ok(AcquireOutcome::Granted { preexisting });
            }
            match wait {
                LockWait::NoWait => {
                    state.waiters.remove(&sid);
                    return Err(Error::LockNotAvailable(format!(
                        "could not obtain lock on row in relation {table:?}"
                    )));
                }
                LockWait::SkipLocked => {
                    state.waiters.remove(&sid);
                    return Ok(AcquireOutcome::Skipped);
                }
                LockWait::Wait => {}
            }
            state.waiters.insert(sid, (table.to_string(), mode));
            if Self::closes_cycle(&state, sid) {
                // `sid` is the victim: the session whose request
                // closed the cycle. PostgreSQL aborts it at once
                // (40P01, aborted transaction) and releases its
                // locks so the sessions it was blocking complete
                // immediately (review N2). The lock release itself
                // is savepoint-aware and owned by the engine layer
                // (`explicit_tx_mark_aborted` /
                // `acquire_select_locks` error cleanup), which
                // runs before the error reaches the wire; here we
                // only drop the waiter entry and wake the others
                // so they re-evaluate promptly.
                state.waiters.remove(&sid);
                drop(state);
                self.changed.notify_all();
                return Err(Error::DeadlockDetected(format!(
                    "Process {pid} waits for {table:?}"
                )));
            }
            let (guard, _) = self
                .changed
                .wait_timeout(state, Duration::from_millis(25))
                .unwrap_or_else(|p| p.into_inner());
            state = guard;
        }
    }

    /// Whether `sid` could take `mode` on `table` without waiting
    /// (used to pre-check `SKIP LOCKED` before acquiring anything).
    pub fn can_acquire(&self, sid: u64, table: &str, mode: LockMode) -> bool {
        let state = self.lock_state();
        Self::conflicts_in(&state, sid, table, mode).is_empty()
    }

    /// Release one lock held by `sid`.
    pub fn release(&self, sid: u64, table: &str) {
        let mut state = self.lock_state();
        if let Some(locks) = state.by_session.get_mut(&sid) {
            locks.retain(|(t, _)| t != table);
        }
        drop(state);
        self.changed.notify_all();
    }

    /// Release every lock held by `sid` (COMMIT/ROLLBACK/disconnect).
    pub fn release_all(&self, sid: u64) {
        let mut state = self.lock_state();
        state.by_session.remove(&sid);
        state.pids.remove(&sid);
        state.waiters.remove(&sid);
        drop(state);
        self.changed.notify_all();
    }

    /// Snapshot of every lock `sid` holds, in acquisition order
    /// (savepoint snapshots, review N3).
    pub fn locks_snapshot(&self, sid: u64) -> Vec<(String, LockMode)> {
        self.lock_state()
            .by_session
            .get(&sid)
            .cloned()
            .unwrap_or_default()
    }

    /// Restore `sid`'s held locks to exactly `keep` (ROLLBACK TO
    /// SAVEPOINT and subtransaction abort, review N1/N3):
    /// entries not in `keep` are released, modes upgraded after
    /// the savepoint are downgraded back, and entries in `keep`
    /// that are currently missing are reinstated. Unlike the old
    /// count-based truncation this restores the mode held at
    /// savepoint time, not merely the entry count.
    pub fn restore_snapshot(&self, sid: u64, keep: &[(String, LockMode)]) {
        let mut state = self.lock_state();
        if keep.is_empty() {
            state.by_session.remove(&sid);
        } else {
            state.by_session.insert(sid, keep.to_vec());
        }
        drop(state);
        self.changed.notify_all();
    }

    /// Snapshot for `pg_locks`: held locks first (granted), then
    /// waiters (not granted), deterministic order.
    pub fn snapshot(&self) -> Vec<LockRow> {
        let state = self.lock_state();
        let mut rows = Vec::new();
        let mut sids: Vec<u64> = state.by_session.keys().copied().collect();
        sids.sort_unstable();
        for sid in &sids {
            let pid = state.pids.get(sid).copied().unwrap_or(*sid as i32);
            for (table, mode) in &state.by_session[sid] {
                rows.push(LockRow {
                    pid,
                    table: table.clone(),
                    mode: *mode,
                    granted: true,
                });
            }
        }
        let mut waiting: Vec<u64> = state.waiters.keys().copied().collect();
        waiting.sort_unstable();
        for sid in waiting {
            let pid = state.pids.get(&sid).copied().unwrap_or(sid as i32);
            let (table, mode) = &state.waiters[&sid];
            rows.push(LockRow {
                pid,
                table: table.clone(),
                mode: *mode,
                granted: false,
            });
        }
        rows
    }
}

/// Parse a `lock_timeout` GUC value (bare integer = milliseconds;
/// `us`/`ms`/`s`/`min`/`h`/`d` suffixes) into milliseconds. `None` =
/// unparseable/disabled. Mirrors the statement-timeout parser in the
/// pg layer (kept local: this module must not depend on the wire
/// layer).
fn parse_lock_timeout_ms(raw: &str) -> Option<u64> {
    let v = raw.trim().trim_matches('\'').trim().to_ascii_lowercase();
    if v.is_empty() || v.starts_with('-') {
        return None;
    }
    const SUFFIXES: &[(&str, f64)] = &[
        ("microseconds", 0.001),
        ("microsecond", 0.001),
        ("milliseconds", 1.0),
        ("millisecond", 1.0),
        ("seconds", 1_000.0),
        ("second", 1_000.0),
        ("minutes", 60_000.0),
        ("minute", 60_000.0),
        ("hours", 3_600_000.0),
        ("hour", 3_600_000.0),
        ("days", 86_400_000.0),
        ("day", 86_400_000.0),
        ("us", 0.001),
        ("ms", 1.0),
        ("secs", 1_000.0),
        ("sec", 1_000.0),
        ("mins", 60_000.0),
        ("min", 60_000.0),
        ("hrs", 3_600_000.0),
        ("hr", 3_600_000.0),
        ("s", 1_000.0),
        ("h", 3_600_000.0),
        ("d", 86_400_000.0),
    ];
    let (num, mult) = SUFFIXES
        .iter()
        .find(|(suf, _)| v.ends_with(suf))
        .map_or((v.as_str(), 1.0), |(suf, m)| {
            (v[..v.len() - suf.len()].trim(), *m)
        });
    let n: f64 = num.trim().parse().ok()?;
    if !n.is_finite() || n < 0.0 {
        return None;
    }
    Some((n * mult).round().min(u64::MAX as f64) as u64)
}

/// Test/fault-inject pause (#237): freezes an autocommit INSERT right
/// after it has taken its target `RowExclusive` lock in
/// `execute_plan`, so a test can race DDL against a provably
/// in-flight insert (lock held, statement not finished) instead of
/// sleeping a fixed interval and hoping the insert thread started.
/// Mirrors the snapshot pause in `catalog.rs`.
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub(crate) fn arm_insert_pause_for(table: &str) {
    INSERT_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    INSERT_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&INSERT_PAUSE_TABLE) = Some(table.to_string());
    INSERT_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub(crate) fn insert_pause_reached() -> bool {
    INSERT_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub(crate) fn release_insert_pause() {
    INSERT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn insert_target_pause_after_acquire(table: &str) {
    if !INSERT_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&INSERT_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return; // armed for another statement; leave the arm in place
        }
    }
    if !INSERT_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    INSERT_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !INSERT_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if started.elapsed() > Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    INSERT_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) fn insert_target_pause_after_acquire(_table: &str) {}

/// The lock-manager key for the calling thread's session: the
/// wire/embedded session id when one is entered, else a stable
/// per-thread key so concurrent embedded `execute` callers do not
/// share a key.
pub(crate) fn current_lock_key() -> u64 {
    let sid = crate::sql::sequences::current_session_id();
    if sid != 0 {
        return sid;
    }
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    std::thread::current().id().hash(&mut h);
    h.finish() | (1u64 << 63)
}

/// Locks taken for one `SELECT ... FOR ...` statement.
pub(crate) struct SelectLockGuard {
    /// Session key holding the locks.
    key: u64,
    /// Tables newly locked by this statement (not pre-held).
    tables: Vec<String>,
    /// Inside an explicit block: locks survive the statement.
    in_tx: bool,
}

/// Outcome of [`crate::Engine::acquire_select_locks`].
pub(crate) enum SelectLockOutcome {
    /// Proceed with execution holding `guard`'s locks.
    Proceed(Box<SelectLockGuard>),
    /// `SKIP LOCKED` found a conflicting lock: the locked table
    /// contributes no rows (table-granularity approximation,
    /// documented in USER-GUIDE).
    SkipLocked,
}

/// The innermost `SelectPlan` under derived-table wrappers.
fn innermost_select(qp: &crate::sql::plan::QueryPlan) -> Option<&crate::sql::plan::SelectPlan> {
    use crate::sql::plan::{QueryPlan, SourcePlan};
    match qp {
        QueryPlan::Select(sel) => match &sel.source {
            Some(source) => match &**source {
                SourcePlan::Derived { query, .. } => innermost_select(query),
                _ => Some(sel),
            },
            None => Some(sel),
        },
        _ => None,
    }
}

/// PostgreSQL's refusal message when a locking clause sits on a
/// `SELECT` shape that is not allowed to lock rows (review N5),
/// or `None` when the shape is lockable. Walks the derived-table
/// chain from `qp` (the locking clause may have been attached to
/// the innermost select under rewrites); the clause spelling
/// (`FOR UPDATE`/`FOR SHARE`) comes from the first lock spec
/// found, as in PostgreSQL's messages.
fn locking_shape_refusal(qp: &crate::sql::plan::QueryPlan) -> Option<String> {
    use crate::sql::plan::{QueryPlan, SourcePlan};
    let mut chain: Vec<&crate::sql::plan::SelectPlan> = Vec::new();
    let mut cur = qp;
    while let QueryPlan::Select(sel) = cur {
        chain.push(sel);
        match &sel.source {
            Some(source) => match &**source {
                SourcePlan::Derived { query, .. } => cur = query,
                _ => break,
            },
            None => break,
        }
    }
    let clause = chain
        .iter()
        .flat_map(|s| s.locks.iter())
        .next()
        .map(|spec| match spec.mode {
            LockMode::Share | LockMode::KeyShare => "FOR SHARE",
            _ => "FOR UPDATE",
        })
        .unwrap_or("FOR UPDATE");
    // Check order mirrors PostgreSQL's parse analysis closely
    // enough that single-shape queries get its exact message.
    // The aggregate-functions refusal is only for actual
    // aggregate calls: a grouped query with no aggregate
    // functions (`SELECT sym FROM t GROUP BY sym`) has
    // `is_aggregate` set by the planner but must get the
    // GROUP BY message, as PostgreSQL does.
    if chain.iter().any(|s| !s.aggregates.is_empty()) {
        return Some(format!("{clause} is not allowed with aggregate functions"));
    }
    if chain.iter().any(|s| !s.windows.is_empty()) {
        return Some(format!("{clause} is not allowed with window functions"));
    }
    if chain
        .iter()
        .any(|s| s.distinct || !s.distinct_on.is_empty())
    {
        return Some(format!("{clause} is not allowed with DISTINCT clause"));
    }
    if chain
        .iter()
        .any(|s| s.is_aggregate || !s.group_by.is_empty() || !s.grouping_sets.is_empty())
    {
        return Some(format!("{clause} is not allowed with GROUP BY clause"));
    }
    if chain.iter().any(|s| s.having.is_some()) {
        return Some(format!("{clause} is not allowed with HAVING clause"));
    }
    None
}

impl crate::Engine {
    /// The row-lock manager owned by this engine.
    pub(crate) fn lock_manager(&self) -> &Arc<LockManager> {
        &self.row_locks
    }

    /// Acquire every locking clause of a planned `SELECT` before
    /// it executes. Resolution: `OF <name>` matches a source by
    /// alias (`qualifier`) or underlying table name; without
    /// `OF`, every real table in the innermost select's source
    /// is locked. Sources that are not real tables (CTEs,
    /// derived tables, virtual catalog views) take no lock.
    pub(crate) fn acquire_select_locks(
        &self,
        qp: &crate::sql::plan::QueryPlan,
        cancel: Option<&CancelToken>,
    ) -> Result<SelectLockOutcome> {
        let Some(sel) = innermost_select(qp) else {
            return Ok(SelectLockOutcome::Proceed(Box::new(SelectLockGuard {
                key: current_lock_key(),
                tables: Vec::new(),
                in_tx: false,
            })));
        };
        if sel.locks.is_empty() {
            return Ok(SelectLockOutcome::Proceed(Box::new(SelectLockGuard {
                key: current_lock_key(),
                tables: Vec::new(),
                in_tx: false,
            })));
        }
        // PostgreSQL refuses locking clauses on shapes whose rows
        // are not base-table rows (review N5, SQLSTATE 0A000):
        // aggregates, DISTINCT, GROUP BY, HAVING, window
        // functions (set operations are refused at plan time in
        // `attach_lock_specs`). A FROM-less `SELECT 1 FOR UPDATE`
        // has none of these shapes and stays accepted.
        if let Some(msg) = locking_shape_refusal(qp) {
            return Err(Error::Unsupported(msg));
        }
        // Distinct sources: (qualifier, underlying table).
        let mut sources: Vec<(String, String)> = Vec::new();
        let mut push_src = |q: String, u: String| {
            if !sources.iter().any(|(qq, uu)| *qq == q && *uu == u) {
                sources.push((q, u));
            }
        };
        if let Some(t) = &sel.table {
            push_src(t.clone(), t.clone());
        }
        for c in &sel.columns {
            let underlying = c.underlying.clone().unwrap_or_else(|| c.qualifier.clone());
            push_src(c.qualifier.clone(), underlying);
        }
        let resolve = |of: &Option<String>| -> Result<Vec<String>> {
            match of {
                None => Ok(sources
                    .iter()
                    .map(|(_, u)| u.clone())
                    .filter(|u| self.lookup_table(u).is_ok())
                    .collect()),
                Some(name) => {
                    let matched: Vec<String> = sources
                        .iter()
                        .filter(|(q, u)| q == name || u == name)
                        .map(|(_, u)| u.clone())
                        .filter(|u| self.lookup_table(u).is_ok())
                        .collect();
                    if sources.iter().any(|(q, u)| q == name || u == name) {
                        Ok(matched)
                    } else {
                        // PostgreSQL: 42P01 "relation ... does not exist"
                        // (review round 2: was 42804).
                        Err(Error::TableNotFound(name.clone()))
                    }
                }
            }
        };
        // Resolve every clause first (errors before any lock).
        let mut plan: Vec<(String, LockMode, LockWait)> = Vec::new();
        for spec in &sel.locks {
            for table in resolve(&spec.of)? {
                if !plan.iter().any(|(t, _, _)| t == &table) {
                    plan.push((table, spec.mode, spec.wait));
                }
            }
        }
        let key = current_lock_key();
        let sid = crate::sql::sequences::current_session_id();
        let in_tx = sid != 0 && self.explicit_tx_is_active(sid);
        // SKIP LOCKED pre-check: never take a subset of the locks
        // and then skip (PostgreSQL keeps the earlier row locks;
        // the documented table-granularity rule here is
        // all-or-nothing before the statement runs).
        for (table, mode, wait) in &plan {
            if *wait == LockWait::SkipLocked && !self.row_locks.can_acquire(key, table, *mode) {
                return Ok(SelectLockOutcome::SkipLocked);
            }
        }
        let mut guard = SelectLockGuard {
            key,
            tables: Vec::new(),
            in_tx,
        };
        for (table, mode, wait) in &plan {
            match self.acquire_current_lock(table, *mode, *wait, cancel) {
                Ok(AcquireOutcome::Granted { preexisting }) => {
                    if !preexisting && !guard.tables.contains(table) {
                        guard.tables.push(table.clone());
                    }
                }
                Ok(AcquireOutcome::Skipped) => {
                    if !in_tx {
                        for t in &guard.tables {
                            self.row_locks.release(key, t);
                        }
                    }
                    return Ok(SelectLockOutcome::SkipLocked);
                }
                Err(e) => {
                    // Partial acquisition must never leak (review
                    // N1): outside a block, release what this
                    // statement took at once; inside one, the
                    // statement error aborts the block here
                    // (deadlock victim, cancel/timeout, NOWAIT),
                    // releasing every lock taken after the
                    // innermost savepoint — including these —
                    // immediately, so blocked waiters complete.
                    if in_tx {
                        if sid != 0 {
                            self.explicit_tx_mark_aborted(sid);
                        }
                    } else {
                        for t in &guard.tables {
                            self.row_locks.release(key, t);
                        }
                    }
                    return Err(e);
                }
            }
        }
        Ok(SelectLockOutcome::Proceed(Box::new(guard)))
    }

    /// Release a statement's select locks (no-op inside an
    /// explicit block, where they are held to block end).
    pub(crate) fn release_select_locks(&self, guard: SelectLockGuard) {
        if !guard.in_tx {
            for t in &guard.tables {
                self.row_locks.release(guard.key, t);
            }
        }
    }

    /// `pg_locks` snapshot rows.
    pub(crate) fn lock_rows(&self) -> Vec<LockRow> {
        self.row_locks.snapshot()
    }

    /// Acquire one table lock for the calling session, applying
    /// the statement's cancel token to any wait.
    pub(crate) fn acquire_current_lock(
        &self,
        table: &str,
        mode: LockMode,
        wait: LockWait,
        cancel: Option<&CancelToken>,
    ) -> Result<AcquireOutcome> {
        let sid = current_lock_key();
        let pid = {
            let wire = crate::sql::sessions::current_pid();
            if wire != 0 {
                wire
            } else {
                sid.min(i32::MAX as u64) as i32
            }
        };
        // `lock_timeout` (#331 decision 1): a session-set lock
        // timeout bounds the wait independently of the statement
        // token, expiring as 55P03 (`LockNotAvailable`), exactly as
        // PostgreSQL. The effective deadline is the earlier of the
        // lock timeout and the statement token's remaining time;
        // a statement-token expiry still surfaces as the plain
        // cancellation (57014) it already was.
        let lock_timeout_ms = self
            .session_guc_get(sid, "lock_timeout")
            .and_then(|raw| parse_lock_timeout_ms(&raw));
        match lock_timeout_ms {
            Some(ms) if ms > 0 && matches!(wait, LockWait::Wait) => {
                let lock_token = CancelToken::with_timeout(Duration::from_millis(ms));
                let stmt_remaining = cancel.and_then(|c| c.remaining());
                let effective_ms = match stmt_remaining {
                    Some(rem) => ms.min(rem.as_millis() as u64),
                    None => ms,
                };
                let effective = CancelToken::with_timeout(Duration::from_millis(effective_ms));
                match self
                    .row_locks
                    .acquire(sid, pid, table, mode, wait, Some(&effective))
                {
                    Err(crate::Error::Cancelled(_)) => {
                        let stmt_fired = cancel.is_some_and(|c| c.is_cancelled());
                        let _ = lock_token; // deadline source documented above
                        if stmt_fired {
                            Err(crate::Error::Cancelled("statement timeout"))
                        } else {
                            Err(crate::Error::LockNotAvailable(format!(
                                "canceling statement due to lock timeout on relation {table:?}"
                            )))
                        }
                    }
                    other => other,
                }
            }
            _ => self.row_locks.acquire(sid, pid, table, mode, wait, cancel),
        }
    }

    /// Release every lock held by `sid` (transaction end).
    pub(crate) fn release_session_locks(&self, sid: u64) {
        self.row_locks.release_all(sid);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_matrix_matches_postgresql_tuple_locks() {
        use LockMode::{
            AccessExclusive, KeyShare, NoKeyUpdate, RowExclusive, Share, Update, WriterUpdate,
        };
        // KeyShare conflicts only with Update.
        assert!(KeyShare.conflicts(Update) && Update.conflicts(KeyShare));
        assert!(!KeyShare.conflicts(NoKeyUpdate));
        assert!(!KeyShare.conflicts(Share));
        assert!(!KeyShare.conflicts(KeyShare));
        // Share conflicts with NoKeyUpdate and Update, not Share/KeyShare.
        assert!(Share.conflicts(NoKeyUpdate));
        assert!(Share.conflicts(Update));
        assert!(!Share.conflicts(Share));
        assert!(!Share.conflicts(KeyShare));
        // NoKeyUpdate conflicts with Share/NoKeyUpdate/Update.
        assert!(NoKeyUpdate.conflicts(NoKeyUpdate));
        assert!(NoKeyUpdate.conflicts(Update));
        assert!(!NoKeyUpdate.conflicts(KeyShare));
        // Update conflicts with everything, including itself.
        for m in [KeyShare, NoKeyUpdate, Share, Update] {
            assert!(Update.conflicts(m), "Update vs {m:?}");
        }
        // The internal writer lock conflicts with every tuple
        // mode like Update does and displays as UpdateLock, but
        // ACCESS EXCLUSIVE deliberately does not conflict with
        // it in either direction (DDL racing an in-flight writer
        // statement is handled by optimistic publish checks).
        assert_eq!(WriterUpdate.pg_name(), "UpdateLock");
        for m in [KeyShare, NoKeyUpdate, Share, Update, WriterUpdate] {
            assert!(WriterUpdate.conflicts(m), "WriterUpdate vs {m:?}");
            assert!(m.conflicts(WriterUpdate), "{m:?} vs WriterUpdate");
        }
        assert!(!WriterUpdate.conflicts(AccessExclusive));
        assert!(!AccessExclusive.conflicts(WriterUpdate));
        assert!(WriterUpdate < Update, "explicit FOR UPDATE wins merges");
        // RowExclusive (the INSERT target lock) conflicts ONLY with
        // AccessExclusive: concurrent inserts and tuple locks pass,
        // DDL replacing the table waits (and vice versa).
        assert_eq!(RowExclusive.pg_name(), "RowExclusiveLock");
        assert!(
            RowExclusive < KeyShare,
            "insert lock never downgrades a stronger hold"
        );
        assert!(RowExclusive.conflicts(AccessExclusive));
        assert!(AccessExclusive.conflicts(RowExclusive));
        for m in [
            KeyShare,
            NoKeyUpdate,
            Share,
            Update,
            WriterUpdate,
            RowExclusive,
        ] {
            assert!(!RowExclusive.conflicts(m), "RowExclusive vs {m:?}");
            assert!(!m.conflicts(RowExclusive), "{m:?} vs RowExclusive");
        }
    }

    #[test]
    fn nowait_and_skip_locked_on_conflict() {
        let m = LockManager::default();
        assert!(matches!(
            m.acquire(1, 11, "t", LockMode::Update, LockWait::Wait, None),
            Ok(AcquireOutcome::Granted { preexisting: false })
        ));
        // Same session re-acquires (upgrade) without conflict.
        assert!(matches!(
            m.acquire(1, 11, "t", LockMode::Share, LockWait::Wait, None),
            Ok(AcquireOutcome::Granted { preexisting: true })
        ));
        // Other session: NOWAIT fails, SKIP LOCKED skips.
        assert!(matches!(
            m.acquire(2, 12, "t", LockMode::Update, LockWait::NoWait, None),
            Err(Error::LockNotAvailable(_))
        ));
        assert_eq!(
            m.acquire(2, 12, "t", LockMode::Update, LockWait::SkipLocked, None)
                .expect("skip"),
            AcquireOutcome::Skipped
        );
        // Compatible share locks coexist.
        m.release_all(1);
        assert!(m
            .acquire(2, 12, "t", LockMode::Share, LockWait::NoWait, None)
            .is_ok());
        assert!(m
            .acquire(3, 13, "t", LockMode::Share, LockWait::NoWait, None)
            .is_ok());
        assert_eq!(m.locks_snapshot(2).len(), 1);
        m.restore_snapshot(2, &[]);
        assert!(m.locks_snapshot(2).is_empty());
    }

    #[test]
    fn blocked_waiter_wakes_on_release() {
        let m = Arc::new(LockManager::default());
        m.acquire(1, 11, "t", LockMode::Update, LockWait::Wait, None)
            .expect("hold");
        let m2 = Arc::clone(&m);
        let waiter = std::thread::spawn(move || {
            m2.acquire(2, 12, "t", LockMode::Update, LockWait::Wait, None)
        });
        // Give the waiter time to register, then check pg_locks shape.
        std::thread::sleep(Duration::from_millis(80));
        let rows = m.snapshot();
        assert_eq!(rows.len(), 2, "held + waiting rows: {rows:?}");
        assert!(rows.iter().any(|r| r.granted && r.pid == 11));
        assert!(rows.iter().any(|r| !r.granted && r.pid == 12));
        m.release_all(1);
        assert!(matches!(
            waiter.join().expect("waiter thread"),
            Ok(AcquireOutcome::Granted { .. })
        ));
    }

    #[test]
    fn deadlock_cycle_is_detected() {
        let m = Arc::new(LockManager::default());
        m.acquire(1, 11, "a", LockMode::Update, LockWait::Wait, None)
            .expect("s1 a");
        m.acquire(2, 12, "b", LockMode::Update, LockWait::Wait, None)
            .expect("s2 b");
        let m2 = Arc::clone(&m);
        let waiter = std::thread::spawn(move || {
            // s2 waits for a (held by s1) — no cycle yet.
            m2.acquire(2, 12, "a", LockMode::Update, LockWait::Wait, None)
        });
        std::thread::sleep(Duration::from_millis(80));
        // s1 waits for b (held by s2, itself waiting for s1): cycle.
        let err = m.acquire(1, 11, "b", LockMode::Update, LockWait::Wait, None);
        assert!(
            matches!(err, Err(Error::DeadlockDetected(_))),
            "expected deadlock, got {err:?}"
        );
        m.release_all(1);
        let _ = waiter.join();
    }

    #[test]
    fn cancel_token_aborts_wait() {
        let m = LockManager::default();
        m.acquire(1, 11, "t", LockMode::Update, LockWait::Wait, None)
            .expect("hold");
        let token = CancelToken::with_timeout(Duration::from_millis(30));
        let err = m.acquire(2, 12, "t", LockMode::Update, LockWait::Wait, Some(&token));
        assert!(
            matches!(err, Err(Error::Cancelled(_))),
            "expected cancelled, got {err:?}"
        );
        // Review N2: the cancelled waiter must not linger in
        // `pg_locks` as a phantom (not-granted) row.
        let rows = m.snapshot();
        assert!(
            rows.iter().all(|r| r.pid != 12),
            "cancelled waiter left a pg_locks row: {rows:?}"
        );
    }

    #[test]
    fn access_exclusive_conflicts_with_every_tuple_mode() {
        use LockMode::{AccessExclusive, KeyShare, NoKeyUpdate, Share, Update};
        assert_eq!(AccessExclusive.pg_name(), "AccessExclusiveLock");
        // Strongest in the strength order (upgrade merge target).
        assert!(AccessExclusive > Update);
        for m in [KeyShare, NoKeyUpdate, Share, Update, AccessExclusive] {
            assert!(AccessExclusive.conflicts(m), "AE vs {m:?}");
            assert!(m.conflicts(AccessExclusive), "{m:?} vs AE");
        }
        // Behavioural: a FOR UPDATE holder blocks an ACCESS
        // EXCLUSIVE requester (NOWAIT proves the conflict), and
        // vice versa.
        let m = LockManager::default();
        m.acquire(1, 11, "t", LockMode::Update, LockWait::Wait, None)
            .expect("tuple hold");
        assert!(matches!(
            m.acquire(2, 12, "t", AccessExclusive, LockWait::NoWait, None),
            Err(Error::LockNotAvailable(_))
        ));
        m.release_all(1);
        m.acquire(1, 11, "t", AccessExclusive, LockWait::Wait, None)
            .expect("AE hold");
        assert!(matches!(
            m.acquire(2, 12, "t", LockMode::Share, LockWait::NoWait, None),
            Err(Error::LockNotAvailable(_))
        ));
        assert!(matches!(
            m.acquire(2, 12, "t", AccessExclusive, LockWait::SkipLocked, None),
            Ok(AcquireOutcome::Skipped)
        ));
        // Behavioural (regression): an ACCESS EXCLUSIVE request
        // must NOT wait behind an in-flight internal writer lock
        // — DDL racing a DELETE scan proceeds so the publish-time
        // schema-generation check can abort the scan (40001),
        // instead of ALTER blocking behind the paused writer.
        let m = LockManager::default();
        m.acquire(1, 11, "t", LockMode::WriterUpdate, LockWait::Wait, None)
            .expect("writer hold");
        assert!(matches!(
            m.acquire(2, 12, "t", AccessExclusive, LockWait::NoWait, None),
            Ok(AcquireOutcome::Granted { .. })
        ));
        // ...while a tuple lock still blocks behind the writer.
        m.release_all(2);
        assert!(matches!(
            m.acquire(3, 13, "t", LockMode::Share, LockWait::NoWait, None),
            Err(Error::LockNotAvailable(_))
        ));
    }

    #[test]
    fn restore_snapshot_downgrades_upgrades_and_drops_new_entries() {
        // Review N3: rollback-to must restore the MODE held at
        // the savepoint, not merely truncate by entry count.
        let m = LockManager::default();
        m.acquire(1, 11, "t", LockMode::Share, LockWait::Wait, None)
            .expect("share t");
        let snap = m.locks_snapshot(1);
        m.acquire(1, 11, "t", LockMode::Update, LockWait::Wait, None)
            .expect("upgrade t");
        m.acquire(1, 11, "u", LockMode::Update, LockWait::Wait, None)
            .expect("new lock u");
        // While upgraded, another session's FOR SHARE NOWAIT fails.
        assert!(matches!(
            m.acquire(2, 12, "t", LockMode::Share, LockWait::NoWait, None),
            Err(Error::LockNotAvailable(_))
        ));
        m.restore_snapshot(1, &snap);
        let rows = m.snapshot();
        assert_eq!(
            rows.iter()
                .filter(|r| r.pid == 11)
                .map(|r| (r.table.clone(), r.mode, r.granted))
                .collect::<Vec<_>>(),
            vec![("t".to_string(), LockMode::Share, true)],
            "restore must leave exactly the snapshot: {rows:?}"
        );
        // Downgraded back to SHARE: a second FOR SHARE is admitted.
        assert!(m
            .acquire(2, 12, "t", LockMode::Share, LockWait::NoWait, None)
            .is_ok());
        // Post-savepoint table u is fully released.
        assert!(m
            .acquire(2, 12, "u", LockMode::Update, LockWait::NoWait, None)
            .is_ok());
    }
}
