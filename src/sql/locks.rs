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
    KeyShare,
    NoKeyUpdate,
    Share,
    Update,
}

impl LockMode {
    /// PostgreSQL `pg_locks.mode` spelling for tuple locks.
    pub fn pg_name(self) -> &'static str {
        match self {
            LockMode::KeyShare => "KeyShareLock",
            LockMode::NoKeyUpdate => "NoKeyUpdateLock",
            LockMode::Share => "ShareLock",
            LockMode::Update => "UpdateLock",
        }
    }

    /// Whether two holders (different sessions) conflict.
    /// PostgreSQL tuple-lock matrix:
    /// KeyShare conflicts only with Update; Share conflicts with
    /// NoKeyUpdate and Update; NoKeyUpdate conflicts with Share,
    /// NoKeyUpdate and Update; Update conflicts with everything.
    pub fn conflicts(self, other: LockMode) -> bool {
        use LockMode::{NoKeyUpdate, Share, Update};
        // Update conflicts with every mode (including itself);
        // NoKeyUpdate conflicts with Share and itself. KeyShare
        // and Share-vs-Share / Share-vs-KeyShare are compatible.
        matches!(
            (self, other),
            (Update, _)
                | (_, Update)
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
    /// Sessions currently waiting, keyed by session: the table.
    waiters: HashMap<u64, String>,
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
    /// (following waiter -> conflicting-holder edges). `state`'s
    /// waiter entry for `sid` must already be registered.
    fn closes_cycle(state: &LockState, sid: u64) -> bool {
        // DFS from sid's conflicting holders back to sid.
        let mut stack: Vec<u64> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        stack.push(sid);
        while let Some(cur) = stack.pop() {
            if !seen.insert(cur) {
                continue;
            }
            let Some(table) = state.waiters.get(&cur).cloned() else {
                continue;
            };
            // cur's wanted mode: the strongest mode it already
            // holds elsewhere doesn't matter; use Update (the
            // widest conflict set) unless cur holds a lock on
            // this table — it cannot (it is waiting for it).
            for holder in Self::conflicts_in(state, cur, &table, LockMode::Update) {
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
                token.check()?;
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
            state.waiters.insert(sid, table.to_string());
            if Self::closes_cycle(&state, sid) {
                state.waiters.remove(&sid);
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

    /// Number of locks `sid` holds (savepoint snapshots).
    pub fn lock_count(&self, sid: u64) -> usize {
        self.lock_state()
            .by_session
            .get(&sid)
            .map_or(0, |v| v.len())
    }

    /// Release locks `sid` took after its first `keep` locks
    /// (ROLLBACK TO SAVEPOINT).
    pub fn release_after(&self, sid: u64, keep: usize) {
        let mut state = self.lock_state();
        if let Some(locks) = state.by_session.get_mut(&sid) {
            locks.truncate(keep);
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
            rows.push(LockRow {
                pid,
                table: state.waiters[&sid].clone(),
                mode: LockMode::Update,
                granted: false,
            });
        }
        rows
    }
}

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
                        Err(Error::TypeError(format!(
                            "relation {name:?} does not exist"
                        )))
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
            match self.acquire_current_lock(table, *mode, *wait, cancel)? {
                AcquireOutcome::Granted { preexisting } => {
                    if !preexisting && !guard.tables.contains(table) {
                        guard.tables.push(table.clone());
                    }
                }
                AcquireOutcome::Skipped => {
                    if !in_tx {
                        for t in &guard.tables {
                            self.row_locks.release(key, t);
                        }
                    }
                    return Ok(SelectLockOutcome::SkipLocked);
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
        self.row_locks.acquire(sid, pid, table, mode, wait, cancel)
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
        use LockMode::{KeyShare, NoKeyUpdate, Share, Update};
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
        assert_eq!(m.lock_count(2), 1);
        m.release_after(2, 0);
        assert_eq!(m.lock_count(2), 0);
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
    }
}
