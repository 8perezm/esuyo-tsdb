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

/// Start-only GUCs esuyo reports: PostgreSQL `postmaster`-context
/// names (changeable only at server start) and `internal`-context
/// names (never changeable), plus the read-only `is_superuser`.
/// Every SET-family entry path (wire `SET`/`SET LOCAL`/`RESET`,
/// `set_config`, embedded `SET`/`RESET`, startup-packet pairs)
/// refuses these through [`immutable_setting_message`] — the one
/// classification — with PostgreSQL's `55P02`
/// `cant_change_runtime_param` (PG 16 `guc_tables.c` contexts;
/// oracle-measured on PG 18.7: postmaster names append
/// `without restarting the server`, internal names do not).
pub(crate) const POSTMASTER_GUCS: &[&str] = &["port"];

pub(crate) const INTERNAL_GUCS: &[&str] = &[
    "in_hot_standby",
    "integer_datetimes",
    "is_superuser",
    "max_index_keys",
    "server_encoding",
    "server_version",
    "server_version_num",
];

/// Skip SQL whitespace and comments (`--` to end of line and
/// nested `/* ... */` block comments) at the head of `s`,
/// returning the remainder. Comments are whitespace in
/// PostgreSQL, including between the tokens of a SET-family
/// statement (#582); an unterminated block or line comment
/// consumes the rest. The fast path (no comment at the head)
/// is a trim plus two prefix checks.
pub(crate) fn skip_ws_and_comments(s: &str) -> &str {
    let mut t = s;
    loop {
        let trimmed = t.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            match rest.find('\n') {
                Some(pos) => t = &rest[(pos + 1).min(rest.len())..],
                None => return "",
            }
        } else if trimmed.starts_with("/*") {
            let bytes = trimmed.as_bytes();
            let mut depth = 0usize;
            let mut i = 0usize;
            let mut end = None;
            while i + 1 < bytes.len() {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        end = Some(i);
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            match end {
                Some(pos) => t = &trimmed[pos..],
                None => return "",
            }
        } else {
            return trimmed;
        }
    }
}

/// The PostgreSQL refusal message for assigning (or single-name
/// `RESET` of) a start-only GUC, or `None` when `name` can be set.
/// `name` is matched after case folding only — never trimmed:
/// a padded lookalike (`" port"`) is a different, unknown
/// parameter name in PostgreSQL and must not match here (#584).
/// Callers tokenize names exactly (see [`guc_name_token`]) and
/// fold case before calling.
pub(crate) fn immutable_setting_message(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    if POSTMASTER_GUCS.contains(&lower.as_str()) {
        Some(format!(
            "parameter \"{lower}\" cannot be changed without restarting the server"
        ))
    } else if INTERNAL_GUCS.contains(&lower.as_str()) {
        Some(format!("parameter \"{lower}\" cannot be changed"))
    } else {
        None
    }
}

/// Tokenize a GUC name at the head of `s`: a double-quoted SQL
/// identifier (contents returned with `""` unescaped to `"`, and
/// the remainder after the closing quote) or an unquoted run of
/// identifier characters (alphanumerics, `_`, `.` for custom
/// classes). This is the one name tokenizer for SET-family paths
/// whose input is SQL text (#559): without it a quoted name
/// tokenizes as empty, so `SET "port" = '9'` classified as a
/// zero-pair SET acked as a no-op and `RESET "port"` degraded to
/// RESET ALL. Callers fold the returned name to lowercase, as
/// PostgreSQL folds GUC names however they were written.
pub(crate) fn guc_name_token(s: &str) -> (String, &str) {
    // Comments before the name are whitespace (#582); comments
    // inside a quoted identifier are contents, handled verbatim
    // by the quoted branch below.
    let t = skip_ws_and_comments(s);
    if let Some(quoted) = t.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = quoted.char_indices();
        while let Some((i, c)) = chars.next() {
            if c == '"' {
                if quoted[i + 1..].starts_with('"') {
                    out.push('"');
                    let _ = chars.next();
                } else {
                    return (out, &quoted[(i + 1).min(quoted.len())..]);
                }
            } else {
                out.push(c);
            }
        }
        (out, "")
    } else {
        let mut end = 0usize;
        for (i, ch) in t.char_indices() {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '.' {
                end = i + ch.len_utf8();
            } else {
                break;
            }
        }
        (t[..end].to_string(), &t[end..])
    }
}

/// The integer-millisecond timeout GUCs (round 2, F1): every entry
/// path (wire `SET`/`SET LOCAL`, `set_config`, `ALTER ROLE ... SET`,
/// startup packet) validates and canonicalises these values exactly
/// as PostgreSQL does, so no accepted value can later be silently
/// ignored by a resolver. `deadlock_timeout` is validated but has no
/// effect in esuyo (no deadlock detector), as are
/// `client_connection_check_interval` and `transaction_timeout`
/// (a PG 17+ name esuyo accepts); the rest are honoured.
/// `deadlock_timeout`'s valid range starts at 1 ms (PG).
pub(crate) const TIMEOUT_GUCS: [&str; 7] = [
    "statement_timeout",
    "lock_timeout",
    "deadlock_timeout",
    "client_connection_check_interval",
    "transaction_timeout",
    "idle_in_transaction_session_timeout",
    "idle_session_timeout",
];

/// The esuyo per-role limit/precision GUCs (#513, round 2): stored
/// by `ALTER ROLE ... SET`, resolved into a session at login (and
/// re-resolved on RESET/DISCARD ALL/FLOOR switches — one resolution
/// path, `resolve_role_limits` in the pg layer and
/// `Engine::resolve_role_limits_store` in the sql layer).
pub(crate) const ROLE_LIMIT_GUCS: [&str; 3] = [
    "esuyo_query_memory_limit",
    "esuyo_result_memory_limit",
    "esuyo_timestamp_precision",
];

/// Whether `name` is one of the integer-ms timeout GUCs above.
pub(crate) fn is_timeout_guc(name: &str) -> bool {
    TIMEOUT_GUCS.contains(&name)
}

/// Minimum valid value (ms) for a timeout GUC: PG's
/// `deadlock_timeout` range is `1 .. 2147483647`, the rest `0 ..`.
pub(crate) fn timeout_guc_min_ms(name: &str) -> i64 {
    if name == "deadlock_timeout" {
        1
    } else {
        0
    }
}

/// Why a timeout GUC value was rejected (#345/#354, round 2 F1),
/// mirroring PostgreSQL 16's error shapes (all SQLSTATE `22023`;
/// PG 16.16 measured, PG 18.7 agrees except the range shape gains
/// `ms` suffixes there — esuyo reports server version 160000).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IdleTimeoutValueError {
    /// Unparseable value: PG `invalid value for parameter "...": "..."`.
    Invalid,
    /// Below the valid range (rounded ms): PG `-5 ms is outside the
    /// valid range for parameter "..." (0 .. 2147483647)`.
    OutOfRange(i64),
    /// Positive value past the int range: PG reports it as
    /// `invalid value for parameter "...": "..."` with hint
    /// `Value exceeds integer range.` (measured on PG 16.16/18.7
    /// for `2147483648ms`, `999999999999ms`, `25d`).
    ExceedsIntegerRange,
}

impl IdleTimeoutValueError {
    /// PostgreSQL's message for this rejection of `value` for
    /// parameter `name` (the unit hint on `Invalid` is not emitted:
    /// esuyo's `ErrorInfo` carries no hint field).
    pub(crate) fn message(&self, name: &str, value: &str) -> String {
        match self {
            IdleTimeoutValueError::Invalid | IdleTimeoutValueError::ExceedsIntegerRange => {
                format!("invalid value for parameter \"{name}\": \"{value}\"")
            }
            IdleTimeoutValueError::OutOfRange(ms) => format!(
                "{ms} ms is outside the valid range for parameter \"{name}\" ({} .. 2147483647)",
                timeout_guc_min_ms(name)
            ),
        }
    }
}

/// Parse the numeric part of a PostgreSQL integer-ms timeout value
/// (#512, measured on PG 18.7): PG accepts C `strtol`-base-0 integer
/// forms — hex `0x10`, binary `0b101`, octal `010` (= 8; `08`/`09`
/// are rejected, as is `0o17`) — a hex fraction (`0x10.5` → 16.3125,
/// but no `p` exponent: `0x1p4` is rejected), and decimal floats
/// with fraction/exponent (`1.5`, `.5`, `5.`, `1e3`). Only ASCII
/// whitespace separates the number from its unit: a non-breaking or
/// em space is junk (PG 18.7 rejects `1\u{a0}s`), unlike a Rust
/// Unicode `trim`.
fn parse_timeout_number(s: &str) -> Result<f64, IdleTimeoutValueError> {
    let invalid = || IdleTimeoutValueError::Invalid;
    let (neg, rest) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    if rest.is_empty() {
        return Err(invalid());
    }
    // Base-0 integer forms (strtol base 0, as PG's GUC parser).
    let hex = rest.strip_prefix("0x").or_else(|| rest.strip_prefix("0X"));
    if let Some(hexs) = hex {
        // Optional single hex fraction (`0x10.5`); `p` exponents are
        // not accepted by PG's parser (measured).
        let (int_part, frac_part) = match hexs.split_once('.') {
            Some((i, f)) => (i, Some(f)),
            None => (hexs, None),
        };
        if int_part.is_empty() && frac_part.is_none_or(|f| f.is_empty()) {
            return Err(invalid());
        }
        if !int_part.chars().all(|c| c.is_ascii_hexdigit())
            || frac_part.is_some_and(|f| !f.chars().all(|c| c.is_ascii_hexdigit()))
        {
            return Err(invalid());
        }
        let mut value: i128 = 0;
        for c in int_part.chars() {
            let d = c.to_digit(16).ok_or_else(invalid)? as i128;
            value = value
                .checked_mul(16)
                .and_then(|v| v.checked_add(d))
                .ok_or(IdleTimeoutValueError::ExceedsIntegerRange)?;
        }
        let mut n = value as f64;
        if let Some(frac) = frac_part {
            let mut place = 1.0_f64 / 16.0;
            for c in frac.chars() {
                let d = c.to_digit(16).ok_or_else(invalid)? as f64;
                n += d * place;
                place /= 16.0;
            }
        }
        return Ok(if neg { -n } else { n });
    }
    let bin = rest.strip_prefix("0b").or_else(|| rest.strip_prefix("0B"));
    if let Some(bins) = bin {
        if bins.is_empty() || !bins.chars().all(|c| c == '0' || c == '1') {
            return Err(invalid());
        }
        let mut value: i128 = 0;
        for c in bins.chars() {
            value = value
                .checked_mul(2)
                .and_then(|v| v.checked_add((c as i128) - ('0' as i128)))
                .ok_or(IdleTimeoutValueError::ExceedsIntegerRange)?;
        }
        let n = value as f64;
        return Ok(if neg { -n } else { n });
    }
    // Leading-zero octal: an all-digits token starting `0` with more
    // digits is octal (`010` → 8; `08` rejected, never decimal).
    if rest.len() > 1 && rest.starts_with('0') && rest[1..].chars().all(|c| c.is_ascii_digit()) {
        if !rest.chars().all(|c| ('0'..='7').contains(&c)) {
            return Err(invalid());
        }
        let mut value: i128 = 0;
        for c in rest.chars() {
            value = value
                .checked_mul(8)
                .and_then(|v| v.checked_add((c as i128) - ('0' as i128)))
                .ok_or(IdleTimeoutValueError::ExceedsIntegerRange)?;
        }
        let n = value as f64;
        return Ok(if neg { -n } else { n });
    }
    // Decimal float (fraction/exponent forms included).
    s.parse::<f64>().map_err(|_| invalid())
}

/// Parse a PostgreSQL integer-ms timeout value (bare = milliseconds;
/// suffixes exactly `us`/`ms`/`s`/`min`/`h`/`d`, as in PostgreSQL's
/// unit list for these GUCs — long forms such as `day`/`hour`/
/// `microseconds` and other short forms such as `sec`/`hr` are
/// rejected, #354, measured on PG 16.16 and 18.7; suffixes are
/// case-sensitive lowercase (`5S`/`5MS` rejected, round-2 oracle)
/// for every integer-ms timeout GUC. Sub-millisecond results round
/// half-to-even (PG uses `rint`): `500us`→0, `1500us`→2,
/// `2500us`→2, `-0.5ms`→0.
fn parse_timeout_ms(raw: &str, min_ms: i64) -> Result<u64, IdleTimeoutValueError> {
    // ASCII whitespace only (#512): PG's C-locale `isspace` trim;
    // a non-breaking/em space is not trimmed and fails the parse.
    let ascii_ws = |c: char| c.is_ascii_whitespace();
    let v = raw
        .trim_matches(ascii_ws)
        .trim_matches('\'')
        .trim_matches(ascii_ws);
    if v.is_empty() {
        return Err(IdleTimeoutValueError::Invalid);
    }
    // Order matters: `ms`/`us`/`min` must be tried before `s`.
    const SUFFIXES: &[(&str, f64)] = &[
        ("us", 0.001),
        ("ms", 1.0),
        ("min", 60_000.0),
        ("s", 1_000.0),
        ("h", 3_600_000.0),
        ("d", 86_400_000.0),
    ];
    let (num, mult) = SUFFIXES
        .iter()
        .find(|(suf, _)| v.ends_with(suf))
        .map_or((v, 1.0), |(suf, m)| {
            (v[..v.len() - suf.len()].trim_matches(ascii_ws), *m)
        });
    let n = parse_timeout_number(num)?;
    if !n.is_finite() {
        return Err(IdleTimeoutValueError::Invalid);
    }
    let ms = (n * mult).round_ties_even();
    if ms < min_ms as f64 {
        return Err(IdleTimeoutValueError::OutOfRange(ms as i64));
    }
    if ms > 2_147_483_647.0 {
        return Err(IdleTimeoutValueError::ExceedsIntegerRange);
    }
    Ok(ms as u64)
}

fn parse_idle_timeout_ms(raw: &str) -> Result<u64, IdleTimeoutValueError> {
    parse_timeout_ms(raw, 0)
}

/// Validate + canonicalise a timeout-GUC value by GUC name (round 2,
/// F1): the single grammar every entry path shares, so a value
/// accepted anywhere is one the resolvers can apply.
pub(crate) fn canonical_timeout_guc_value(
    name: &str,
    raw: &str,
) -> Result<String, IdleTimeoutValueError> {
    Ok(canonical_timeout_ms(parse_timeout_ms(
        raw,
        timeout_guc_min_ms(name),
    )?))
}

/// Parse a bare integer-ms timeout value (min 0) to milliseconds,
/// `None` when unparseable (resolver fallback for legacy values
/// stored before entry-path validation existed).
pub(crate) fn timeout_ms_value(raw: &str) -> Option<u64> {
    parse_timeout_ms(raw, 0).ok()
}

/// PostgreSQL's SHOW form for an integer-ms timeout: the largest
/// unit dividing the value evenly (`3661000ms` → `3661s`, not a
/// compound form), plain `0` for zero.
fn canonical_timeout_ms(ms: u64) -> String {
    const DAY: u64 = 86_400_000;
    const HOUR: u64 = 3_600_000;
    const MIN: u64 = 60_000;
    if ms == 0 {
        "0".to_string()
    } else if ms.is_multiple_of(DAY) {
        format!("{}d", ms / DAY)
    } else if ms.is_multiple_of(HOUR) {
        format!("{}h", ms / HOUR)
    } else if ms.is_multiple_of(MIN) {
        format!("{}min", ms / MIN)
    } else if ms.is_multiple_of(1_000) {
        format!("{}s", ms / 1_000)
    } else {
        format!("{ms}ms")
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

    /// Canonicalise an `idle_in_transaction_session_timeout` /
    /// `idle_session_timeout` value the way PostgreSQL 16 stores and
    /// SHOWs integer-ms timeout GUCs (#345): parse unit strings
    /// (bare = ms; sub-ms rounds half-to-even, as PG's `rint`),
    /// then print the largest unit that divides the millisecond
    /// value evenly (`0`, `150ms`, `2s`, `1min`, `1h`, `1d`), with
    /// plain remainder shown in `ms`. `Err(OutOfRange)` mirrors
    /// PG's valid range `0 .. 2147483647` (milliseconds).
    pub(crate) fn canonical_idle_timeout_value(
        &self,
        raw: &str,
    ) -> Result<String, IdleTimeoutValueError> {
        Ok(canonical_timeout_ms(parse_idle_timeout_ms(raw)?))
    }

    /// Parse an idle-timeout GUC value to milliseconds (truncation
    /// never happens: PG rounds via `rint`, i.e. half-to-even).
    pub(crate) fn idle_timeout_ms_value(&self, raw: &str) -> Result<u64, IdleTimeoutValueError> {
        parse_idle_timeout_ms(raw)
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

    /// #345: idle-timeout canonicalisation must match the
    /// PostgreSQL 16 oracle (measured on PG 16.16: bare=ms, `rint`
    /// half-to-even for sub-ms, largest-even-unit SHOW form,
    /// range `0 .. 2147483647`).
    #[test]
    fn idle_timeout_canonical_form_matches_pg16() {
        let engine = crate::Engine::in_memory();
        let cases: &[(&str, Result<&str, IdleTimeoutValueError>)] = &[
            ("150", Ok("150ms")),
            ("150ms", Ok("150ms")),
            ("2s", Ok("2s")),
            ("90s", Ok("90s")),
            ("1min", Ok("1min")),
            ("1h", Ok("1h")),
            ("1d", Ok("1d")),
            ("7d", Ok("7d")),
            ("10us", Ok("0")),
            ("500us", Ok("0")),
            ("999us", Ok("1ms")),
            ("1500us", Ok("2ms")),
            ("2500us", Ok("2ms")),
            ("1.5s", Ok("1500ms")),
            ("0s", Ok("0")),
            ("0", Ok("0")),
            ("1501ms", Ok("1501ms")),
            ("2000ms", Ok("2s")),
            ("120000ms", Ok("2min")),
            ("3661000ms", Ok("3661s")),
            ("'150ms'", Ok("150ms")),
            ("not-a-time", Err(IdleTimeoutValueError::Invalid)),
            ("10x", Err(IdleTimeoutValueError::Invalid)),
            // #354: PostgreSQL's integer-ms unit list is exactly
            // `us`, `ms`, `s`, `min`, `h`, `d` (measured on PG 16.16
            // and PG 18.7); long unit names and other short forms
            // (`sec`, `hr`, ...) are `invalid value ...` (22023).
            ("1day", Err(IdleTimeoutValueError::Invalid)),
            ("1 days", Err(IdleTimeoutValueError::Invalid)),
            ("1 hour", Err(IdleTimeoutValueError::Invalid)),
            ("1hour", Err(IdleTimeoutValueError::Invalid)),
            ("1hours", Err(IdleTimeoutValueError::Invalid)),
            ("1minute", Err(IdleTimeoutValueError::Invalid)),
            ("1minutes", Err(IdleTimeoutValueError::Invalid)),
            ("1second", Err(IdleTimeoutValueError::Invalid)),
            ("1seconds", Err(IdleTimeoutValueError::Invalid)),
            ("1000milliseconds", Err(IdleTimeoutValueError::Invalid)),
            ("1000 microseconds", Err(IdleTimeoutValueError::Invalid)),
            ("1000microseconds", Err(IdleTimeoutValueError::Invalid)),
            ("1sec", Err(IdleTimeoutValueError::Invalid)),
            ("1secs", Err(IdleTimeoutValueError::Invalid)),
            ("1mins", Err(IdleTimeoutValueError::Invalid)),
            ("1hr", Err(IdleTimeoutValueError::Invalid)),
            ("1hrs", Err(IdleTimeoutValueError::Invalid)),
            ("1000µs", Err(IdleTimeoutValueError::Invalid)),
            ("", Err(IdleTimeoutValueError::Invalid)),
            ("-5ms", Err(IdleTimeoutValueError::OutOfRange(-5))),
            // Round 2 oracle (PG 16.16 + 18.7): positive overflow is
            // `invalid value ...` + "Value exceeds integer range"
            // hint, not the range shape the negative case uses.
            (
                "3000000000ms",
                Err(IdleTimeoutValueError::ExceedsIntegerRange),
            ),
            (
                "2147483648ms",
                Err(IdleTimeoutValueError::ExceedsIntegerRange),
            ),
            (
                "999999999999ms",
                Err(IdleTimeoutValueError::ExceedsIntegerRange),
            ),
            ("25d", Err(IdleTimeoutValueError::ExceedsIntegerRange)),
            ("2147483647ms", Ok("2147483647ms")),
            // Case-sensitive lowercase units (round-2 oracle).
            ("5S", Err(IdleTimeoutValueError::Invalid)),
            ("5MS", Err(IdleTimeoutValueError::Invalid)),
            ("5MIN", Err(IdleTimeoutValueError::Invalid)),
            ("-0.5ms", Ok("0")),
            ("1e3ms", Ok("1s")),
            // #512 (PG 18.7 oracle): base-0 integer forms are
            // accepted exactly as C strtol base 0 reads them, and
            // only ASCII whitespace may surround/separate the unit.
            ("0x10ms", Ok("16ms")),
            ("0x10", Ok("16ms")),
            ("0X10s", Ok("16s")),
            ("+0x10ms", Ok("16ms")),
            ("0x10.5ms", Ok("16ms")),
            ("010ms", Ok("8ms")),
            ("00ms", Ok("0")),
            ("08ms", Err(IdleTimeoutValueError::Invalid)),
            ("09ms", Err(IdleTimeoutValueError::Invalid)),
            ("0b101ms", Ok("5ms")),
            ("0B101ms", Ok("5ms")),
            ("0b2ms", Err(IdleTimeoutValueError::Invalid)),
            ("0o17ms", Err(IdleTimeoutValueError::Invalid)),
            ("0x", Err(IdleTimeoutValueError::Invalid)),
            ("0xgms", Err(IdleTimeoutValueError::Invalid)),
            ("0x1p4s", Err(IdleTimeoutValueError::Invalid)),
            ("1\u{a0}s", Err(IdleTimeoutValueError::Invalid)),
            ("1\u{a0}ms", Err(IdleTimeoutValueError::Invalid)),
            ("\u{a0}1s", Err(IdleTimeoutValueError::Invalid)),
            ("1\u{2003}s", Err(IdleTimeoutValueError::Invalid)),
            ("1_000ms", Err(IdleTimeoutValueError::Invalid)),
            ("-0x10ms", Err(IdleTimeoutValueError::OutOfRange(-16))),
            (
                "077777777777777777777ms",
                Err(IdleTimeoutValueError::ExceedsIntegerRange),
            ),
            (
                "0xffffffffffffffffms",
                Err(IdleTimeoutValueError::ExceedsIntegerRange),
            ),
        ];
        for (raw, expect) in cases {
            let got = engine.canonical_idle_timeout_value(raw);
            let want = expect.clone().map(str::to_string);
            assert_eq!(got, want, "canonical({raw:?})");
        }
        // Resolver parse agrees with the canonical store.
        assert_eq!(
            engine.idle_timeout_ms_value("1500us"),
            Ok(2),
            "rint half-to-even"
        );
        // Round 2: the by-name grammar carries each GUC's range
        // (deadlock_timeout min 1 ms; PG oracle) and message shapes.
        assert_eq!(
            canonical_timeout_guc_value("deadlock_timeout", "0"),
            Err(IdleTimeoutValueError::OutOfRange(0)),
            "deadlock_timeout min 1"
        );
        assert_eq!(
            canonical_timeout_guc_value("deadlock_timeout", "1"),
            Ok("1ms".to_string())
        );
        assert_eq!(
            canonical_timeout_guc_value("statement_timeout", "5000"),
            Ok("5s".to_string())
        );
        assert_eq!(
            IdleTimeoutValueError::OutOfRange(-5).message("statement_timeout", "-5ms"),
            "-5 ms is outside the valid range for parameter \"statement_timeout\" (0 .. 2147483647)"
        );
        assert_eq!(
            IdleTimeoutValueError::OutOfRange(0).message("deadlock_timeout", "0"),
            "0 ms is outside the valid range for parameter \"deadlock_timeout\" (1 .. 2147483647)"
        );
        assert_eq!(
            IdleTimeoutValueError::ExceedsIntegerRange.message("statement_timeout", "25d"),
            "invalid value for parameter \"statement_timeout\": \"25d\""
        );
    }
}
