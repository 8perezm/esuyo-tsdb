//! Per-session GUC values installed by `set_config(...)` (and mirrored
//! from wire `SET`/`SET LOCAL`/`RESET` so `SHOW`, `current_setting`,
//! `statement_timeout` and the memory-limit resolvers all read one
//! store).
//!
//! Issue #176: the values used to live in a thread-local map in
//! `expr.rs`, so they survived `DISCARD ALL` and leaked to whichever
//! session next ran on the same worker thread. The store is now keyed
//! by the engine session id (the same id `currval` and role sessions
//! use), owned by the [`Engine`](super::Engine), and entered
//! thread-locally around each statement exactly like the identity
//! snapshot: expression evaluation reaches the active session's state
//! without an engine reference, while two sessions interleaved on one
//! thread each see only their own values.
//!
//! Transaction semantics mirror the wire layer's `SessionState.params`
//! handling (`src/pg/mod.rs`): a snapshot at `BEGIN`, per-savepoint
//! snapshots, and `SET LOCAL` restore targets reverted at
//! `COMMIT`/`ROLLBACK`. The engine's explicit-transaction hooks drive
//! them (`role_tx_*` in `roles.rs` calls the `session_guc_*` methods
//! below), so the wire and embedded paths share one implementation.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use super::Engine;

/// Bound on UNPINNED session GUC state (#195): at most this many
/// disconnected/embedded session entries are retained for eviction.
/// Pinned (live) sessions — wire connections from login to disconnect
/// and explicitly pinned embedded sessions — are NEVER evicted, so
/// the map can exceed the cap by the number of live sessions. That
/// number is itself bounded by `--max-connections` on the wire, and
/// by the caller for embedded sessions.
const SESSION_CAP: usize = 4096;

/// One session's `set_config`/`SET` values plus transaction state.
#[derive(Default)]
pub(crate) struct SessionGucState {
    values: HashMap<String, String>,
    tx_active: bool,
    tx_snapshot: Option<HashMap<String, String>>,
    savepoints: Vec<(String, HashMap<String, String>)>,
    local_names: Vec<String>,
    local_saved: Vec<(String, Option<String>)>,
}

impl SessionGucState {
    fn lock(m: &Mutex<SessionGucState>) -> std::sync::MutexGuard<'_, SessionGucState> {
        m.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn get(&self, name: &str) -> Option<String> {
        self.values.get(name).cloned()
    }

    fn set(&mut self, name: &str, value: &str, is_local: bool) {
        if is_local {
            // PostgreSQL `SET LOCAL` / `set_config(..., true)` outside
            // a transaction block has no lasting effect on the value,
            // but a custom (dotted) placeholder becomes DEFINED at its
            // boot value `""` (#182: `current_setting(x, true)` then
            // reads `''`, not NULL).
            if !self.tx_active {
                if name.contains('.') {
                    self.values.entry(name.to_string()).or_default();
                }
                return;
            }
            if !self.local_names.iter().any(|n| n == name) {
                let cur = self.values.get(name).cloned();
                self.local_saved.push((name.to_string(), cur));
                self.local_names.push(name.to_string());
            }
            self.values.insert(name.to_string(), value.to_string());
        } else {
            // A plain SET in the block becomes the session value at
            // COMMIT even if SET LOCAL also ran (wire retarget rule).
            for entry in self.local_saved.iter_mut() {
                if entry.0 == name {
                    entry.1 = Some(value.to_string());
                }
            }
            self.values.insert(name.to_string(), value.to_string());
        }
    }

    /// Remove a value, or reset a custom (dotted) placeholder to its
    /// boot value `""`: PostgreSQL keeps a custom GUC defined once
    /// `set_config`/`SET` has created it, so after `RESET` /
    /// `RESET ALL` / `DISCARD ALL` it reads back as `''` (measured
    /// on PG 18.7), while an ordinary GUC falls back to its default.
    fn boot_remove(&mut self, name: &str) {
        if name.contains('.') {
            self.values.insert(name.to_string(), String::new());
        } else {
            self.values.remove(name);
        }
    }

    fn reset_name(&mut self, name: &str) {
        self.local_names.retain(|n| n != name);
        self.local_saved.retain(|(n, _)| n != name);
        self.boot_remove(name);
    }

    fn reset_all(&mut self) {
        let custom: Vec<String> = self
            .values
            .keys()
            .filter(|k| k.contains('.'))
            .cloned()
            .collect();
        self.values.clear();
        for name in custom {
            self.values.insert(name, String::new());
        }
        self.local_names.clear();
        self.local_saved.clear();
    }

    fn discard_all(&mut self) {
        // Like RESET ALL for values (custom placeholders stay
        // defined at `""`), plus transaction state is forgotten.
        self.reset_all();
        self.tx_active = false;
        self.tx_snapshot = None;
        self.savepoints.clear();
    }

    fn tx_begin(&mut self) {
        self.tx_snapshot = Some(self.values.clone());
        self.savepoints.clear();
        self.local_names.clear();
        self.local_saved.clear();
        self.tx_active = true;
    }

    fn revert_locals(&mut self) {
        self.local_names.clear();
        for (name, value) in std::mem::take(&mut self.local_saved) {
            match value {
                Some(v) => {
                    self.values.insert(name, v);
                }
                None => self.boot_remove(&name),
            }
        }
    }

    fn tx_commit(&mut self) {
        self.revert_locals();
        self.tx_snapshot = None;
        self.savepoints.clear();
        self.tx_active = false;
    }

    fn tx_rollback(&mut self) {
        if let Some(snap) = self.tx_snapshot.take() {
            self.values = snap;
        }
        self.local_names.clear();
        self.local_saved.clear();
        self.savepoints.clear();
        self.tx_active = false;
    }

    fn savepoint_push(&mut self, name: &str) {
        self.savepoints
            .retain(|(n, _)| !n.eq_ignore_ascii_case(name));
        let snap = self.values.clone();
        self.savepoints.push((name.to_string(), snap));
    }

    fn savepoint_release(&mut self, name: &str) {
        if let Some(pos) = self
            .savepoints
            .iter()
            .rposition(|(n, _)| n.eq_ignore_ascii_case(name))
        {
            self.savepoints.truncate(pos);
        }
    }

    fn savepoint_rollback_to(&mut self, name: &str) {
        if let Some(pos) = self
            .savepoints
            .iter()
            .rposition(|(n, _)| n.eq_ignore_ascii_case(name))
        {
            self.values = self.savepoints[pos].1.clone();
            self.savepoints.truncate(pos + 1);
        }
    }
}

/// Engine-owned map of session id -> GUC state.
///
/// Eviction (#195): the cap bounds only UNPINNED entries. A session
/// is pinned live by registration (`register_role_session` pins every
/// wire login and embedded role session; embedded one-shot callers
/// pin for the duration of a call) and unpinned only by removal at
/// teardown (`clear_role_session` on wire disconnect — reached from
/// `SessionState`'s `Drop` on every exit path — or
/// `unregister_guc_session` for embedded callers). Evicting a pinned
/// session was the round-2 bug: with >cap concurrent connections the
/// oldest entry was live, its `Arc` was held nowhere between
/// statements, and its next statement silently started from empty
/// state. The default (sid 0) namespace is likewise never evicted.
pub(crate) struct SessionGucStore {
    inner: Mutex<SessionGucInner>,
    cap: usize,
}

#[derive(Default)]
struct SessionGucInner {
    sessions: HashMap<u64, Arc<Mutex<SessionGucState>>>,
    /// Insertion order of `sessions` keys (kept in sync by
    /// create/remove; eviction scans it oldest-first).
    order: VecDeque<u64>,
    /// Live session ids (refcounted pins) whose state must never be
    /// evicted. Refcounted because nested/one-shot pins (embedded
    /// `execute_in_session` around a call) must not unpin a session
    /// that registration pinned for its whole lifetime.
    live: HashMap<u64, usize>,
}

impl Default for SessionGucStore {
    fn default() -> Self {
        SessionGucStore {
            inner: Mutex::new(SessionGucInner::default()),
            cap: SESSION_CAP,
        }
    }
}

impl SessionGucStore {
    #[cfg(test)]
    fn with_cap(cap: usize) -> Self {
        SessionGucStore {
            inner: Mutex::new(SessionGucInner::default()),
            cap,
        }
    }

    fn lock_inner(&self) -> std::sync::MutexGuard<'_, SessionGucInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Test-only (#201): live pin count for one session id.
    #[cfg(test)]
    pub(crate) fn live_count_for_test(&self, sid: u64) -> usize {
        self.lock_inner().live.get(&sid).copied().unwrap_or(0)
    }

    /// Test-only (#201): `(live pins, sessions, eviction order)` sizes.
    #[cfg(test)]
    pub(crate) fn inner_counts_for_test(&self) -> (usize, usize, usize) {
        let inner = self.lock_inner();
        (inner.live.len(), inner.sessions.len(), inner.order.len())
    }

    fn pinned(inner: &SessionGucInner, sid: u64) -> bool {
        sid == super::sequences::DEFAULT_SESSION_ID
            || inner.live.get(&sid).copied().unwrap_or(0) > 0
    }

    /// Create state for `sid` if absent, evicting oldest UNPINNED
    /// entries first so the map stays within the cap unless the excess
    /// is all live sessions. Caller holds the inner lock.
    fn state_locked(
        inner: &mut SessionGucInner,
        cap: usize,
        sid: u64,
    ) -> Arc<Mutex<SessionGucState>> {
        if let Some(s) = inner.sessions.get(&sid) {
            return Arc::clone(s);
        }
        if inner.sessions.len() >= cap {
            let mut kept: VecDeque<u64> = VecDeque::with_capacity(inner.order.len());
            for old in std::mem::take(&mut inner.order).into_iter() {
                let evict = inner.sessions.len() >= cap
                    && !Self::pinned(inner, old)
                    && inner.sessions.contains_key(&old);
                if evict {
                    inner.sessions.remove(&old);
                } else {
                    kept.push_back(old);
                }
            }
            inner.order = kept;
        }
        let state = Arc::new(Mutex::new(SessionGucState::default()));
        inner.sessions.insert(sid, Arc::clone(&state));
        inner.order.push_back(sid);
        state
    }

    fn state_for(&self, sid: u64) -> Arc<Mutex<SessionGucState>> {
        let mut inner = self.lock_inner();
        Self::state_locked(&mut inner, self.cap, sid)
    }

    /// Pin `sid` live (refcounted) and ensure its state exists.
    fn register(&self, sid: u64) {
        let mut inner = self.lock_inner();
        *inner.live.entry(sid).or_default() += 1;
        Self::state_locked(&mut inner, self.cap, sid);
    }

    /// Drop one pin on `sid` (state kept; evictable once the count
    /// reaches zero and it is not otherwise pinned).
    fn unregister(&self, sid: u64) {
        let mut inner = self.lock_inner();
        let mut zero = false;
        if let Some(c) = inner.live.get_mut(&sid) {
            *c = c.saturating_sub(1);
            zero = *c == 0;
        }
        if zero {
            inner.live.remove(&sid);
        }
    }

    pub(crate) fn existing(&self, sid: u64) -> Option<Arc<Mutex<SessionGucState>>> {
        self.lock_inner().sessions.get(&sid).cloned()
    }

    fn remove(&self, sid: u64) {
        let mut inner = self.lock_inner();
        inner.live.remove(&sid);
        inner.sessions.remove(&sid);
        // Keep the eviction order bounded by live sessions too
        // (#183): a disconnected id must not linger in `order`.
        if inner.order.contains(&sid) {
            inner.order = inner.order.drain(..).filter(|o| *o != sid).collect();
        }
    }
}

thread_local! {
    /// Session GUC state entered for the statement running on this
    /// thread (by `Engine::execute_with_stats_inner`, mirroring the
    /// identity snapshot). Nested statement entry reuses the outer
    /// statement's state.
    static ACTIVE: RefCell<Option<Arc<Mutex<SessionGucState>>>> =
        const { RefCell::new(None) };
    /// Fallback for direct expression evaluation with no engine
    /// statement entry (unit probes): one lazily created state per
    /// thread, the documented no-session namespace.
    static DEFAULT_STATE: RefCell<Option<Arc<Mutex<SessionGucState>>>> =
        const { RefCell::new(None) };
    /// Operator-set `esuyo_query_memory_limit` ceiling entered for the
    /// current statement (#171): the wire layer enters its config
    /// value, the engine entry fills in `EngineOptions` when absent.
    static OPERATOR_LIMIT: Cell<Option<u64>> = const { Cell::new(None) };
}

fn active_opt() -> Option<Arc<Mutex<SessionGucState>>> {
    ACTIVE.with(|a| a.borrow().clone())
}

/// Snapshot of this thread's active GUC state, for re-entry on
/// parallel chunk workers (#45 writer-lane scan pool: chunk tasks
/// may run on threads that never saw the statement entry).
pub(crate) fn active_snapshot() -> Option<Arc<Mutex<SessionGucState>>> {
    active_opt()
}

fn active_state() -> Arc<Mutex<SessionGucState>> {
    if let Some(s) = active_opt() {
        return s;
    }
    DEFAULT_STATE.with(|d| {
        let mut slot = d.borrow_mut();
        if slot.is_none() {
            *slot = Some(Arc::new(Mutex::new(SessionGucState::default())));
        }
        Arc::clone(slot.as_ref().expect("just set"))
    })
}

/// Value of `name` in the active session's GUC state, if set there.
pub(crate) fn current_value(name: &str) -> Option<String> {
    // No entered session and no default state yet: treat as unset
    // without allocating the fallback for pure reads on hot paths.
    let state = match active_opt() {
        Some(s) => s,
        None => DEFAULT_STATE.with(|d| d.borrow().clone())?,
    };
    let guard = SessionGucState::lock(&state);
    guard.get(name)
}

/// Install `value` for `name` in the active session (#176 store).
pub(crate) fn current_set(name: &str, value: &str, is_local: bool) {
    let state = active_state();
    SessionGucState::lock(&state).set(name, value, is_local);
}

/// `RESET name` (`None` = `RESET ALL`) in the active session.
pub(crate) fn current_reset(name: Option<&str>) {
    let state = active_state();
    let mut guard = SessionGucState::lock(&state);
    match name {
        Some(n) => guard.reset_name(n),
        None => guard.reset_all(),
    }
}

/// Install `state` for this thread; returns the previous value.
pub(crate) fn enter(state: Arc<Mutex<SessionGucState>>) -> Option<Arc<Mutex<SessionGucState>>> {
    ACTIVE.with(|a| a.borrow_mut().replace(state))
}

/// Restore the value returned by [`enter`].
pub(crate) fn clear(prev: Option<Arc<Mutex<SessionGucState>>>) {
    ACTIVE.with(|a| *a.borrow_mut() = prev);
}

/// The operator memory-limit ceiling entered for this statement.
pub(crate) fn operator_ceiling() -> Option<u64> {
    OPERATOR_LIMIT.with(|c| c.get())
}

/// Restores the previous operator ceiling on drop.
pub(crate) struct OperatorCeilingGuard {
    prev: Option<u64>,
    entered: bool,
}

impl OperatorCeilingGuard {
    fn restore(&mut self) {
        if self.entered {
            OPERATOR_LIMIT.with(|c| c.set(self.prev.take()));
            self.entered = false;
        }
    }
}

impl Drop for OperatorCeilingGuard {
    fn drop(&mut self) {
        self.restore();
    }
}

/// RAII one-shot session pin (#201): unpins its session when dropped,
/// on every exit path including unwind. Same shape as
/// [`OperatorCeilingGuard`] and `sequences::enter_session`. The pin is
/// refcounted in the store, so dropping this guard never unpins a
/// registration pin taken for a longer lifetime.
pub(crate) struct SessionGucPinGuard<'a> {
    engine: &'a Engine,
    sid: u64,
}

impl Drop for SessionGucPinGuard<'_> {
    fn drop(&mut self) {
        // `unregister` recovers from a poisoned lock, so this is safe
        // to run while unwinding a panic from inside the statement.
        self.engine.session_guc_unpin(self.sid);
    }
}

/// Enter `limit` as the operator ceiling unconditionally (wire path).
pub(crate) fn enter_operator_ceiling(limit: u64) -> OperatorCeilingGuard {
    let prev = OPERATOR_LIMIT.with(|c| c.replace(Some(limit)));
    OperatorCeilingGuard {
        prev,
        entered: true,
    }
}

/// Enter `limit` only when no ceiling is active (engine entry, so a
/// wire-entered config value wins over `EngineOptions`).
pub(crate) fn enter_operator_ceiling_if_absent(limit: u64) -> OperatorCeilingGuard {
    if OPERATOR_LIMIT.with(|c| c.get()).is_some() {
        return OperatorCeilingGuard {
            prev: None,
            entered: false,
        };
    }
    let prev = OPERATOR_LIMIT.with(|c| c.replace(Some(limit)));
    OperatorCeilingGuard {
        prev,
        entered: true,
    }
}

impl Engine {
    /// Enter this session's GUC state for one statement (mirrors
    /// `begin_statement_identity`): nested entry reuses the outer
    /// statement's state. Returns the restore tokens for
    /// [`Engine::leave_statement_guc`].
    pub(crate) fn enter_statement_guc(
        &self,
    ) -> (Option<Arc<Mutex<SessionGucState>>>, OperatorCeilingGuard) {
        let ceiling = enter_operator_ceiling_if_absent(self.options.query_memory_limit_bytes);
        if let Some(cur) = active_opt() {
            let prev = enter(cur);
            return (prev, ceiling);
        }
        let sid = super::sequences::current_session_id();
        let state = self.session_gucs.state_for(sid);
        let prev = enter(state);
        (prev, ceiling)
    }

    /// Restore the thread-local GUC entry from [`Self::enter_statement_guc`].
    pub(crate) fn leave_statement_guc(
        prev: Option<Arc<Mutex<SessionGucState>>>,
        _ceiling: OperatorCeilingGuard,
    ) {
        clear(prev);
        // `_ceiling` drops at the end of this call, restoring the
        // operator ceiling entered by the caller (if any).
    }

    /// One session GUC value by session id (wire `SHOW`/resolvers).
    pub(crate) fn session_guc_get(&self, sid: u64, name: &str) -> Option<String> {
        let state = self.session_gucs.existing(sid)?;
        let guard = SessionGucState::lock(&state);
        guard.get(name)
    }

    /// Every session GUC value by session id (wire `SHOW ALL`).
    pub(crate) fn session_guc_all(&self, sid: u64) -> HashMap<String, String> {
        match self.session_gucs.existing(sid) {
            Some(state) => SessionGucState::lock(&state).values.clone(),
            None => HashMap::new(),
        }
    }

    /// Mirror a wire `SET`/`SET LOCAL` into the session GUC store.
    pub(crate) fn session_guc_set(&self, sid: u64, name: &str, value: &str, is_local: bool) {
        let state = self.session_gucs.state_for(sid);
        SessionGucState::lock(&state).set(name, value, is_local);
    }

    /// Mirror a wire `RESET` (`None` = all) into the session GUC store.
    pub(crate) fn session_guc_reset(&self, sid: u64, name: Option<&str>) {
        let state = self.session_gucs.state_for(sid);
        let mut guard = SessionGucState::lock(&state);
        match name {
            Some(n) => guard.reset_name(n),
            None => guard.reset_all(),
        }
    }

    /// `DISCARD ALL` for one session: forget every GUC value and all
    /// transaction snapshots (the session itself stays alive).
    pub(crate) fn session_guc_discard(&self, sid: u64) {
        if let Some(state) = self.session_gucs.existing(sid) {
            SessionGucState::lock(&state).discard_all();
        }
    }

    /// Forget one session entirely (connection teardown).
    pub(crate) fn session_guc_remove(&self, sid: u64) {
        self.session_gucs.remove(sid);
    }

    /// Pin one session's GUC state live (#195): registration happens
    /// at `register_role_session` (every wire login, embedded role
    /// session) and for the duration of each one-shot
    /// `execute_in_session` call. A pinned session's values are never
    /// evicted, however many other sessions intervene.
    pub(crate) fn session_guc_register(&self, sid: u64) {
        self.session_gucs.register(sid);
    }

    /// Unpin a session whose state stays retained but evictable
    /// (end of a one-shot embedded call).
    pub(crate) fn session_guc_unpin(&self, sid: u64) {
        self.session_gucs.unregister(sid);
    }

    /// Pin `sid` for the lifetime of the returned guard (#201): the
    /// guard unpins on drop, including during unwind, so callers must
    /// hold it (not call `session_guc_unpin` by hand) around work
    /// that can panic.
    pub(crate) fn session_guc_pin_guard(&self, sid: u64) -> SessionGucPinGuard<'_> {
        self.session_guc_register(sid);
        SessionGucPinGuard { engine: self, sid }
    }

    /// Pin an embedded session's GUC state for as long as the caller
    /// considers the session live (#195). Embedded callers without a
    /// connection object use this so `set_config` values survive any
    /// number of interleaved sessions; release with
    /// [`Self::unregister_guc_session`].
    pub fn register_guc_session(&self, sid: u64) {
        self.session_gucs.register(sid);
    }

    /// End a pinned embedded session: its GUC state is discarded
    /// entirely and the memory reclaimed.
    /// [`Self::register_guc_session`]
    pub fn unregister_guc_session(&self, sid: u64) {
        self.session_gucs.remove(sid);
    }

    pub(crate) fn session_guc_tx_begin(&self, sid: u64) {
        let state = self.session_gucs.state_for(sid);
        SessionGucState::lock(&state).tx_begin();
    }

    pub(crate) fn session_guc_tx_commit(&self, sid: u64) {
        if let Some(state) = self.session_gucs.existing(sid) {
            SessionGucState::lock(&state).tx_commit();
        }
    }

    pub(crate) fn session_guc_tx_rollback(&self, sid: u64) {
        if let Some(state) = self.session_gucs.existing(sid) {
            SessionGucState::lock(&state).tx_rollback();
        }
    }

    pub(crate) fn session_guc_savepoint_push(&self, sid: u64, name: &str) {
        let state = self.session_gucs.state_for(sid);
        SessionGucState::lock(&state).savepoint_push(name);
    }

    pub(crate) fn session_guc_savepoint_release(&self, sid: u64, name: &str) {
        if let Some(state) = self.session_gucs.existing(sid) {
            SessionGucState::lock(&state).savepoint_release(name);
        }
    }

    pub(crate) fn session_guc_savepoint_rollback_to(&self, sid: u64, name: &str) {
        if let Some(state) = self.session_gucs.existing(sid) {
            SessionGucState::lock(&state).savepoint_rollback_to(name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_session_isolation_and_tx_semantics() {
        let store = SessionGucStore::default();
        let a = store.state_for(176_001);
        let b = store.state_for(176_002);
        SessionGucState::lock(&a).set("x.y", "A", false);
        SessionGucState::lock(&b).set("x.y", "B", false);
        assert_eq!(SessionGucState::lock(&a).get("x.y").as_deref(), Some("A"));
        assert_eq!(SessionGucState::lock(&b).get("x.y").as_deref(), Some("B"));

        // Local set outside a transaction does not apply.
        SessionGucState::lock(&a).set("x.y", "LOCAL", true);
        assert_eq!(SessionGucState::lock(&a).get("x.y").as_deref(), Some("A"));

        // Inside a transaction: local reverts at COMMIT, plain SET
        // inside the block rolls back to the BEGIN snapshot.
        let mut g = SessionGucState::lock(&a);
        g.tx_begin();
        g.set("x.y", "TXLOCAL", true);
        assert_eq!(g.get("x.y").as_deref(), Some("TXLOCAL"));
        g.tx_commit();
        assert_eq!(g.get("x.y").as_deref(), Some("A"));

        g.tx_begin();
        g.set("x.y", "TXSESS", false);
        g.savepoint_push("sp1");
        g.set("x.y", "SPS", false);
        g.savepoint_rollback_to("sp1");
        assert_eq!(g.get("x.y").as_deref(), Some("TXSESS"));
        g.tx_rollback();
        assert_eq!(g.get("x.y").as_deref(), Some("A"));

        // Custom (dotted) GUCs stay defined at "" after RESET /
        // DISCARD ALL (PG 18.7 measured); ordinary names are removed.
        g.reset_name("x.y");
        assert_eq!(g.get("x.y").as_deref(), Some(""));
        g.set("plainname", "P", false);
        g.reset_name("plainname");
        assert_eq!(g.get("plainname"), None);
        g.set("x.y", "C", false);
        g.discard_all();
        assert_eq!(g.get("x.y").as_deref(), Some(""));
        assert!(!g.tx_active);
    }

    /// #182: a custom placeholder referenced by a transaction-local
    /// set outside a transaction is DEFINED at `""` (PG), so
    /// `current_setting(x, true)` reads `""`, not NULL — while the
    /// local value itself is not applied.
    #[test]
    fn local_outside_tx_defines_custom_placeholder() {
        let store = SessionGucStore::default();
        let s = store.state_for(176_101);
        let mut g = SessionGucState::lock(&s);
        assert_eq!(g.get("ph176.x"), None);
        g.set("ph176.x", "LOCAL", true);
        assert_eq!(g.get("ph176.x").as_deref(), Some(""));
        // An existing session value is not overwritten by the
        // out-of-transaction local form.
        g.set("ph176.x", "SESS", false);
        g.set("ph176.x", "LOCAL2", true);
        assert_eq!(g.get("ph176.x").as_deref(), Some("SESS"));
    }

    /// #183: 100,000 create/set/remove cycles leave both the
    /// session map and the eviction-order queue empty (bounded).
    #[test]
    fn store_stays_bounded_over_100k_sessions() {
        let store = SessionGucStore::default();
        for sid in 0..100_000u64 {
            let s = store.state_for(1_000_000 + sid);
            SessionGucState::lock(&s).set("x.y", "v", false);
            store.remove(1_000_000 + sid);
        }
        let inner = store.lock_inner();
        assert_eq!(inner.sessions.len(), 0, "sessions map not empty");
        assert_eq!(inner.order.len(), 0, "order queue not drained");
        assert_eq!(inner.live.len(), 0, "live pins not drained");
        eprintln!(
            "store176 cycles=100000 sessions={} order={} live={}",
            inner.sessions.len(),
            inner.order.len(),
            inner.live.len()
        );
    }

    /// #195: with the cap lowered to 2, pinned (live) sessions keep
    /// their values however many other sessions are created, while
    /// unpinned entries stay bounded by the cap. On the round-2
    /// code (evict-oldest regardless of liveness) the pinned-values
    /// assertions fail: the first sessions are evicted and read back
    /// empty (negative control in the round-3 harness logs).
    #[test]
    fn live_sessions_never_evicted_at_cap() {
        let store = SessionGucStore::with_cap(2);
        store.register(11);
        store.register(12);
        let a = store.state_for(11);
        let b = store.state_for(12);
        SessionGucState::lock(&a).set("x.y", "A", false);
        SessionGucState::lock(&b).set("x.y", "B", false);

        // Far more unpinned sessions than the cap: stale entries are
        // evicted, live ones must not be.
        for sid in 100..200u64 {
            let s = store.state_for(sid);
            SessionGucState::lock(&s).set("x.y", "stale", false);
        }
        let a2 = store.state_for(11);
        let b2 = store.state_for(12);
        assert_eq!(SessionGucState::lock(&a2).get("x.y").as_deref(), Some("A"));
        assert_eq!(SessionGucState::lock(&b2).get("x.y").as_deref(), Some("B"));

        // Unpinned churn stays bounded: at most cap stale entries on
        // top of the two live ones.
        let retained_unpinned = store
            .lock_inner()
            .sessions
            .keys()
            .filter(|s| **s >= 100)
            .count();
        assert!(
            retained_unpinned <= 2,
            "unpinned entries unbounded: {retained_unpinned}"
        );

        // A one-shot embedded pin around a call must not unpin the
        // registration pin (refcounted, #195 wire path).
        store.register(11);
        store.unregister(11);
        for sid in 200..300u64 {
            let _ = store.state_for(sid);
        }
        let a3 = store.state_for(11);
        assert_eq!(SessionGucState::lock(&a3).get("x.y").as_deref(), Some("A"));

        // Removal (disconnect) frees everything: a fresh state then
        // reads empty, and the maps drain.
        store.remove(11);
        store.remove(12);
        assert!(store.existing(11).is_none() && store.existing(12).is_none());
        eprintln!("live176 pinned_survived=2 retained_unpinned={retained_unpinned}");
    }
}
