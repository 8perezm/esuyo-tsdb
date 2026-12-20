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

/// Bound per-session GUC state like `currval` state: pgwire assigns a
/// fresh session id per connection, and disconnects remove their entry
/// (`clear_role_session`), so the cap only ever evicts long-gone ids.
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
pub(crate) struct SessionGucStore {
    sessions: Mutex<HashMap<u64, Arc<Mutex<SessionGucState>>>>,
    order: Mutex<VecDeque<u64>>,
}

impl Default for SessionGucStore {
    fn default() -> Self {
        SessionGucStore {
            sessions: Mutex::new(HashMap::new()),
            order: Mutex::new(VecDeque::new()),
        }
    }
}

impl SessionGucStore {
    fn state_for(&self, sid: u64) -> Arc<Mutex<SessionGucState>> {
        let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(&sid) {
            return Arc::clone(s);
        }
        if sessions.len() >= SESSION_CAP {
            let mut order = self.order.lock().unwrap_or_else(|p| p.into_inner());
            while sessions.len() >= SESSION_CAP {
                match order.pop_front() {
                    Some(old) => {
                        sessions.remove(&old);
                    }
                    None => break,
                }
            }
        }
        let state = Arc::new(Mutex::new(SessionGucState::default()));
        sessions.insert(sid, Arc::clone(&state));
        {
            let mut order = self.order.lock().unwrap_or_else(|p| p.into_inner());
            order.push_back(sid);
            // Safety bound (#183): never let the eviction order grow
            // past live sessions by more than the cap, even if a
            // disconnect path forgot `remove`.
            if order.len() > SESSION_CAP * 2 {
                let live = &sessions;
                *order = order.drain(..).filter(|o| live.contains_key(o)).collect();
            }
        }
        state
    }

    fn existing(&self, sid: u64) -> Option<Arc<Mutex<SessionGucState>>> {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        sessions.get(&sid).cloned()
    }

    fn remove(&self, sid: u64) {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
        // Keep the eviction order bounded by live sessions too
        // (#183): a disconnected id must not linger in `order`.
        let mut order = self.order.lock().unwrap_or_else(|p| p.into_inner());
        if order.contains(&sid) {
            *order = order.drain(..).filter(|o| *o != sid).collect();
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
        let sessions = store.sessions.lock().unwrap();
        let order = store.order.lock().unwrap();
        assert_eq!(sessions.len(), 0, "sessions map not empty");
        assert_eq!(order.len(), 0, "order queue not drained");
        eprintln!(
            "store176 cycles=100000 sessions={} order={}",
            sessions.len(),
            order.len()
        );
    }
}
