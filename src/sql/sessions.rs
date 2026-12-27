//! Live backend registry behind `pg_catalog.pg_stat_activity` and the
//! `pg_cancel_backend` / `pg_terminate_backend` functions.
//!
//! pgwire keeps its per-connection state in client extensions, which the
//! SQL executor cannot see. This registry is the small shared surface: the
//! startup handler registers a backend (RAII, removed on disconnect), the
//! query path records the current statement text and state, and the SQL
//! functions look a pid up and cancel/terminate it for the calling user.
//!
//! Only the *current* statement token is stored, so a cancel against an
//! idle backend is a no-op — the same rule PostgreSQL applies to a
//! CancelRequest arriving while a backend waits for the next command.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use super::cancel::CancelToken;

/// One row of `pg_stat_activity`, with the fields clients actually read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInfo {
    pub pid: i32,
    pub user: String,
    pub application_name: String,
    pub client_addr: String,
    pub client_port: Option<i32>,
    /// Nanoseconds since Unix epoch (the engine's TIMESTAMP convention).
    pub backend_start_ns: i64,
    pub query_start_ns: i64,
    pub state_change_ns: i64,
    /// `active`, `idle`, `idle in transaction`, or `terminated`.
    pub state: String,
    /// Text of the currently executing (or last executed) statement.
    pub query: String,
}

struct Entry {
    info: Mutex<SessionInfo>,
    token: Mutex<Option<Arc<CancelToken>>>,
    terminate: AtomicBool,
}

impl Entry {
    fn mutate(&self, f: impl FnOnce(&mut SessionInfo)) {
        let mut guard = self.info.lock().unwrap_or_else(|p| p.into_inner());
        f(&mut guard);
    }
}

/// Process-wide set of live backends. One server process owns one registry;
/// embedded engines with no pgwire session simply see an empty view.
pub struct SessionRegistry {
    entries: Mutex<BTreeMap<i32, Arc<Entry>>>,
}

// The pgwire backend pid of the statement currently executing on this
// thread. Engine calls run on `spawn_blocking` threads, so the wire
// layer sets this just before handing work to the engine; embedded
// engines (no wire session) leave it at 0 and `pg_backend_pid()` falls
// back to the OS pid.
thread_local! {
    static CURRENT_PID: std::cell::Cell<i32> = const { std::cell::Cell::new(0) };
}

pub fn set_current_pid(pid: i32) {
    CURRENT_PID.set(pid);
}

pub fn current_pid() -> i32 {
    CURRENT_PID.get()
}

/// Per-session publish marker (#499 round 3): the highest WAL seq
/// this session's currently executing statement has published, as
/// reported by the engine at its replicated-log choke points
/// (`log_and_apply_locked`, the manual insert pipeline finish, and
/// the Raft pipeline reply). Keyed by backend pid — the same
/// identity `CURRENT_PID` carries on the executing thread. The
/// pgwire layer clears the marker before executing a statement and
/// takes it afterwards, so a statement that published nothing
/// (plain SELECT, VACUUM/no-op DDL, …) leaves no entry and reports
/// no barrier, while a publishing statement reports exactly the
/// seq it reached — never the node-global counter, and never a
/// classification of the SQL text or command tag (#499 round 2
/// blockers B4/B5). Embedded engines (pid 0) record nothing.
static STATEMENT_PUBLISHED: OnceLock<Mutex<BTreeMap<i32, u64>>> = OnceLock::new();

fn statement_published_map() -> &'static Mutex<BTreeMap<i32, u64>> {
    STATEMENT_PUBLISHED.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// Record that the statement executing on this thread (backend
/// `current_pid()`) published through seq `seq`. No-ops for
/// embedded sessions (pid 0) and dummy seq 0 (capture buffers and
/// preloaded Raft replies, whose real publish notes its own seq).
pub fn note_statement_published(seq: u64) {
    let pid = current_pid();
    if pid <= 0 || seq == 0 {
        return;
    }
    if let Ok(mut map) = statement_published_map().lock() {
        let entry = map.entry(pid).or_insert(0);
        if seq > *entry {
            *entry = seq;
        }
    }
}

/// Drop any publish marker for `pid` (statement start, error path).
pub fn clear_statement_published(pid: i32) {
    if pid <= 0 {
        return;
    }
    if let Ok(mut map) = statement_published_map().lock() {
        map.remove(&pid);
    }
}

/// Take (and drop) the publish marker for `pid`: `Some(seq)` iff
/// the statement just executed published through `seq`.
pub fn take_statement_published(pid: i32) -> Option<u64> {
    if pid <= 0 {
        return None;
    }
    statement_published_map()
        .lock()
        .ok()
        .and_then(|mut map| map.remove(&pid))
}

static REGISTRY: OnceLock<Arc<SessionRegistry>> = OnceLock::new();

/// The shared registry (lazily created).
pub fn registry() -> &'static Arc<SessionRegistry> {
    REGISTRY.get_or_init(|| {
        Arc::new(SessionRegistry {
            entries: Mutex::new(BTreeMap::new()),
        })
    })
}

/// RAII handle: removing a backend when its pgwire connection drops keeps
/// `pg_stat_activity` free of ghost rows.
pub struct SessionGuard {
    pid: i32,
    /// Identity of the exact registration this guard owns. Two servers
    /// in one process can hand out the same pid; the older guard must
    /// not remove the newer server's live row.
    entry: Arc<Entry>,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = registry().entries.lock() {
            if map
                .get(&self.pid)
                .is_some_and(|e| Arc::ptr_eq(e, &self.entry))
            {
                map.remove(&self.pid);
            }
        }
    }
}

impl SessionRegistry {
    /// Register a backend. Re-registering a pid replaces its info but
    /// keeps the cancel token only if the old entry was still live.
    pub fn register(
        &self,
        pid: i32,
        user: impl Into<String>,
        application_name: impl Into<String>,
        client_addr: impl Into<String>,
        client_port: Option<i32>,
    ) -> SessionGuard {
        let now = super::value::now_ns();
        let info = SessionInfo {
            pid,
            user: user.into(),
            application_name: application_name.into(),
            client_addr: client_addr.into(),
            client_port,
            backend_start_ns: now,
            query_start_ns: 0,
            state_change_ns: now,
            state: "idle".into(),
            query: String::new(),
        };
        let entry = Arc::new(Entry {
            info: Mutex::new(info),
            token: Mutex::new(None),
            terminate: AtomicBool::new(false),
        });
        match self.entries.lock() {
            Ok(mut map) => {
                map.insert(pid, Arc::clone(&entry));
            }
            Err(p) => {
                p.into_inner().insert(pid, Arc::clone(&entry));
            }
        }
        SessionGuard {
            pid,
            entry: Arc::clone(&entry),
        }
    }

    /// Mark `pid` active with statement `sql` (called once per statement
    /// before the engine runs it). `query_start` is refreshed only when the
    /// statement actually changes, so repeated binds of the same prepared
    /// statement do not make a long query look like many short ones.
    pub fn set_query(&self, pid: i32, sql: &str) {
        let Some(entry) = self.get(pid) else { return };
        let now = super::value::now_ns();
        entry.mutate(|info| {
            if info.query != sql || info.state != "active" {
                info.query_start_ns = now;
            }
            info.query = sql.to_owned();
            info.state = "active".into();
            info.state_change_ns = now;
        });
        if entry.terminate.load(Ordering::Relaxed) {
            if let Some(token) = entry
                .token
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_ref()
            {
                token.cancel();
            }
        }
    }

    /// Mark `pid` idle (called when the statement finishes / at Sync).
    pub fn set_idle(&self, pid: i32) {
        self.set_idle_state(pid, "idle");
    }

    /// Mark `pid` idle with the caller's choice of `idle` or
    /// `idle in transaction`. pgwire knows whether an explicit
    /// transaction is still open after the statement; the SQL layer does
    /// not, so it passes the exact PostgreSQL state string here.
    pub fn set_idle_state(&self, pid: i32, state: &str) {
        let Some(entry) = self.get(pid) else { return };
        let now = super::value::now_ns();
        entry.mutate(|info| {
            if info.state != state {
                info.state = state.to_owned();
                info.state_change_ns = now;
            }
        });
        // Keep the token: a streamed response may still be consuming it
        // after `handle_sql` returns. The next statement replaces it.
    }

    /// Attach the statement's cancellation token, so a SQL-level cancel
    /// can interrupt the same blocking work as a wire CancelRequest.
    pub fn set_token(&self, pid: i32, token: Arc<CancelToken>) {
        let Some(entry) = self.get(pid) else { return };
        *entry.token.lock().unwrap_or_else(|p| p.into_inner()) = Some(token);
    }

    /// A live row per backend, ordered by pid for deterministic output.
    pub fn snapshot(&self) -> Vec<SessionInfo> {
        let entries = match self.entries.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let mut out: Vec<SessionInfo> = entries
            .values()
            .map(|e| e.info.lock().unwrap_or_else(|p| p.into_inner()).clone())
            .collect();
        out.sort_by_key(|s| s.pid);
        out
    }

    fn get(&self, pid: i32) -> Option<Arc<Entry>> {
        match self.entries.lock() {
            Ok(g) => g.get(&pid).cloned(),
            Err(p) => p.into_inner().get(&pid).cloned(),
        }
    }

    /// `pg_cancel_backend(pid)`: cancel the target's active statement.
    /// Returns false for an unknown pid or another user's backend, like
    /// PostgreSQL. The calling user is compared to the backend's user;
    /// there is no separate superuser concept in this engine.
    pub fn cancel_as(&self, pid: i32, by_user: &str) -> bool {
        let Some(entry) = self.get(pid) else {
            return false;
        };
        let user = entry
            .info
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .user
            .clone();
        if user != by_user {
            return false;
        }
        let token = entry
            .token
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        match token {
            Some(t) => {
                t.cancel();
                true
            }
            None => true, // backend exists and is permitted, but is idle
        }
    }

    /// `pg_terminate_backend(pid)`: cancel the active statement and mark
    /// the backend so every later statement is refused with SQLSTATE 57014
    /// until it disconnects. Returns false for unknown/other-user pids.
    pub fn terminate_as(&self, pid: i32, by_user: &str) -> bool {
        let Some(entry) = self.get(pid) else {
            return false;
        };
        {
            let user = entry
                .info
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .user
                .clone();
            if user != by_user {
                return false;
            }
        }
        entry.terminate.store(true, Ordering::Relaxed);
        let now = super::value::now_ns();
        entry.mutate(|info| {
            info.state = "terminated".into();
            info.state_change_ns = now;
        });
        if let Some(t) = entry
            .token
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            t.cancel();
        }
        true
    }

    /// Whether a backend has been terminated by an administrator.
    pub fn is_terminated(&self, pid: i32) -> bool {
        self.get(pid)
            .is_some_and(|e| e.terminate.load(Ordering::Relaxed))
    }

    /// Test-only: drop every registered backend.
    pub fn clear(&self) {
        if let Ok(mut map) = self.entries.lock() {
            map.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // `registry()` is a process-wide `OnceLock`; these tests call `clear()`
    // and assert exact snapshots. Without serialization the harness runs
    // them concurrently and each one sees (or wipes) another's backends.
    static REGISTRY_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    fn registry_test_lock() -> std::sync::MutexGuard<'static, ()> {
        REGISTRY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[test]
    fn snapshot_tracks_real_sessions_and_lifecycle() {
        let _g = registry_test_lock();
        let r = registry();
        r.clear();
        let guard = r.register(42, "esuyo", "psql", "127.0.0.1", Some(5432));
        let rows = r.snapshot();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].pid, 42);
        assert_eq!(rows[0].user, "esuyo");
        assert_eq!(rows[0].application_name, "psql");
        assert_eq!(rows[0].client_addr, "127.0.0.1");
        assert_eq!(rows[0].state, "idle");
        assert!(rows[0].backend_start_ns > 0);

        r.set_query(42, "SELECT 1");
        let rows = r.snapshot();
        assert_eq!(rows[0].state, "active");
        assert_eq!(rows[0].query, "SELECT 1");
        assert_eq!(rows[0].query_start_ns, rows[0].state_change_ns);

        r.set_idle(42);
        assert_eq!(r.snapshot()[0].state, "idle");
        drop(guard);
        assert!(r.snapshot().is_empty(), "disconnect removes the backend");
    }

    #[test]
    fn cancel_and_terminate_check_the_calling_user() {
        let _g = registry_test_lock();
        let r = registry();
        r.clear();
        let _g = r.register(7, "alice", "app", "::1", None);
        assert!(!r.cancel_as(7, "bob"), "other user cannot cancel");
        assert!(!r.terminate_as(7, "bob"), "other user cannot terminate");
        assert!(!r.cancel_as(999, "alice"), "unknown pid");
        assert!(r.cancel_as(7, "alice"));
        assert!(r.terminate_as(7, "alice"));
        assert!(r.is_terminated(7));
        assert_eq!(r.snapshot()[0].state, "terminated");
        r.clear();
    }

    #[test]
    fn cancel_reaches_the_active_statement_token() {
        let _g = registry_test_lock();
        let r = registry();
        r.clear();
        let _g = r.register(11, "esuyo", "jdbc", "127.0.0.1", None);
        let token = Arc::new(CancelToken::new());
        r.set_token(11, Arc::clone(&token));
        r.set_query(11, "SELECT pg_sleep(60)");
        assert!(!token.is_cancelled());
        assert!(r.cancel_as(11, "esuyo"));
        assert!(token.is_cancelled(), "cancel must reach the query token");
        r.clear();
    }
}
