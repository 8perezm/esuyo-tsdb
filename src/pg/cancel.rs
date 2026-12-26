use super::*;

/// The real (manager-registered) connection handle, kept under our
/// own extension type so the query handlers can arm cancellation
/// watchers on it. See [`install_cancel_routing`].
struct CancelHandle(pub(super) Arc<ConnectionHandle>);

/// Route pgwire's built-in cancel race away from the real handle.
///
/// pgwire's default `_on_query`/`_on_execute` call
/// `ConnectionHandle::start_query()` and race `do_query` against the
/// resulting receiver: if the receiver resolves first, pgwire
/// returns `QueryCanceled` immediately and drops the `do_query`
/// future. Our handlers arm their own watcher by calling
/// `start_query()` again, which drops pgwire's sender and resolves
/// its receiver with `Err` — making pgwire "cancel" every statement
/// instantly, and (if it did not) detaching the blocking engine
/// thread instead of stopping it.
///
/// To avoid that race, swap the `Arc<ConnectionHandle>` session
/// extension (which pgwire's cancel-receiver lookup reads) for a
/// fresh, never-registered dummy handle no `CancelRequest` can ever
/// fire, and keep the real, manager-registered handle under
/// [`CancelHandle`] for our watchers. Idempotent: a no-op once the
/// wrapper is present. Called from `server_parameters`, which
/// pgwire invokes (via `finish_authentication`) after it has
/// registered the real handle, for every auth mode.
///
/// This depends on the following pgwire 0.43.0 internals — if a
/// pgwire upgrade changes any of them, the swap silently stops
/// happening (every statement then spuriously fails
/// `QueryCanceled`, or cancels stop working) and the per-auth-mode
/// tests in `tests/cancel.rs` (`auth_modes_plain_query_and_cancel`)
/// fail loudly:
///
/// 1. `AuthDriver::complete_authentication` (`api/auth/driver.rs`)
///    calls `register_connection(client, manager)` *before*
///    `finish_authentication(client, parameter_provider)`, for
///    every auth mode (Trust, Cleartext, Md5 and SCRAM startup
///    handlers all funnel through it).
/// 2. `register_connection` (`api/auth/mod.rs`) inserts
///    `Arc<ConnectionHandle>` (plus the `ConnectionGuard`) into the
///    client's session extensions; `ConnectionManager::register`
///    (`api/mod.rs`) also keeps its own `Arc` clone of the same
///    handle in the manager map keyed by `(pid, secret_key)`, so
///    replacing the extension does not affect
///    `manager.cancel(pid, secret)`.
/// 3. `finish_authentication0` (`api/auth/mod.rs`) invokes
///    `server_parameter_provider.server_parameters(client)` after
///    registration and before `BackendKeyData`/`ReadyForQuery` —
///    this is our hook point, reached exactly once per connection
///    before the first query, with session extensions that persist
///    for the connection's lifetime.
/// 4. `get_cancel_receiver` (`api/query.rs`, used by both
///    `_on_query` and `_on_execute`) reads the handle via
///    `session_extensions().get::<Arc<ConnectionHandle>>()` and
///    calls `start_query()` on it (returning `None` — no race — if
///    the extension is absent); the stored type must stay
///    `Arc<ConnectionHandle>` and `insert` must replace the
///    previous value of that type, or the `get` above finds
///    nothing / the dummy is never seen.
/// 5. `ConnectionHandle::start_query` (`api/mod.rs`) installs a
///    fresh oneshot sender, dropping any previous one (its
///    receiver resolves `Err`), and `cancel()` takes the current
///    sender and sends `()`. Our watchers rely on `Ok` meaning
///    "a CancelRequest fired" and `Err` meaning "replaced".
/// 6. `DefaultCancelHandler` (`api/cancel.rs`) delegates to
///    `manager.cancel(pid, secret_key)`, i.e. it fires the
///    manager-registered (real) handle — never the session
///    extension — so a never-registered dummy can never be fired
///    by a `CancelRequest`.
pub(super) fn install_cancel_routing<C>(client: &C)
where
    C: ClientInfo,
{
    let ext = client.session_extensions();
    if ext.get::<CancelHandle>().is_some() {
        return;
    }
    if let Some(real) = ext.get::<Arc<ConnectionHandle>>() {
        // `get` returns `Arc<T>` for the stored `T =
        // Arc<ConnectionHandle>`; unwrap one layer.
        ext.insert::<CancelHandle>(CancelHandle((*real).clone()));
        ext.insert::<Arc<ConnectionHandle>>(Arc::new(ConnectionHandle::new()));
    }
}

/// Per-connection cancel-routing state shared by every statement
/// armed on the connection.
///
/// One watcher task per connection awaits the oneshot installed by
/// `ConnectionHandle::start_query` on the real (manager-registered)
/// handle. When a `CancelRequest` fires it, the watcher cancels the
/// currently registered statement token; if no statement is
/// registered yet (the cancel landed while the backend was still
/// parsing/binding, or between statements of a pipeline), the
/// cancel is latched in `pending` and consumed by the next
/// statement armed on this connection — mirroring PostgreSQL,
/// where a cancel signal arriving just before execution starts
/// still aborts that execution. The watcher reinstalls a fresh
/// sender after each fire and exits after 30s idle so a
/// disconnected client's watcher does not linger.
///
/// The latch is scoped to an in-flight protocol cycle: `in_flight`
/// is set by the first Parse/Bind/Describe/Execute/Query of a cycle
/// ([`cancel_cycle_start`]) and cleared — together with `pending` —
/// at ReadyForQuery ([`cancel_cycle_end`]: after a simple query's
/// `_on_query`, at extended Sync, and at CopyDone/CopyFail). A
/// cancel that fires while the connection is idle (no cycle in
/// flight, no statement registered) is ignored, exactly as
/// PostgreSQL ignores a cancel arriving while the backend waits
/// for the next command; it must never abort a later statement.
/// A cancel against a *registered* token (including an active
/// COPY IN, whose cycle bookkeeping ends early) always cancels
/// that token regardless of `in_flight`.
/// Fault-inject sync counters for wire cancel tests (#244b): let a
/// test poll for "the watcher has processed this CancelRequest"
/// (ignored while idle / latched inside a cycle) and "the watcher
/// idle-exited" as state, instead of sleeping a fixed delay and
/// hoping the watcher task was scheduled in between.
#[cfg(any(test, feature = "fault-inject"))]
static CANCEL_IDLE_IGNORED: AtomicU64 = AtomicU64::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static CANCEL_CYCLE_LATCHED: AtomicU64 = AtomicU64::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static CANCEL_WATCHER_IDLE_EXITS: AtomicU64 = AtomicU64::new(0);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by wire cancel tests
fn note_cancel_idle_ignored() {
    CANCEL_IDLE_IGNORED.fetch_add(1, Ordering::SeqCst);
}
#[cfg(not(any(test, feature = "fault-inject")))]
fn note_cancel_idle_ignored() {}
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
fn note_cancel_cycle_latched() {
    CANCEL_CYCLE_LATCHED.fetch_add(1, Ordering::SeqCst);
}
#[cfg(not(any(test, feature = "fault-inject")))]
fn note_cancel_cycle_latched() {}
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
fn note_cancel_watcher_idle_exit() {
    CANCEL_WATCHER_IDLE_EXITS.fetch_add(1, Ordering::SeqCst);
}
#[cfg(not(any(test, feature = "fault-inject")))]
fn note_cancel_watcher_idle_exit() {}

/// Number of CancelRequests the watcher ignored because no cycle
/// was in flight (fault-inject builds only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn cancel_idle_ignored_count() -> u64 {
    CANCEL_IDLE_IGNORED.load(Ordering::SeqCst)
}
/// Number of CancelRequests latched inside a protocol cycle but
/// before a statement armed a token (fault-inject builds only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn cancel_cycle_latched_count() -> u64 {
    CANCEL_CYCLE_LATCHED.load(Ordering::SeqCst)
}
/// Number of cancel watchers that exited on the idle window
/// (fault-inject builds only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn cancel_watcher_idle_exit_count() -> u64 {
    CANCEL_WATCHER_IDLE_EXITS.load(Ordering::SeqCst)
}

pub(super) struct CancelShared {
    /// Weak on purpose: the watcher task owns `Arc<CancelShared>`,
    /// so a strong handle here would be a self-sustaining cycle
    /// (task → shared → handle → sender → receiver in task) that
    /// leaks the task forever when a client disconnects mid-cycle.
    /// When every strong `ConnectionHandle` ref is gone (manager +
    /// session extensions dropped) the watcher exits.
    pub(super) handle: std::sync::Weak<ConnectionHandle>,
    pub(super) current: std::sync::Mutex<Option<Arc<CancelToken>>>,
    /// A cancel latched while a cycle was in flight but before its
    /// statement armed a token (Parse/Bind gap, pipeline interleave).
    pub(super) pending: AtomicBool,
    /// A protocol cycle is in flight (first Parse/Bind/Query of the
    /// cycle seen, ReadyForQuery/Sync not yet reached).
    in_flight: AtomicBool,
    last_active: std::sync::Mutex<std::time::Instant>,
    watcher: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// Default idle lifetime of a connection's cancel watcher (see
/// [`CancelShared`]).
const CANCEL_WATCHER_IDLE: Duration = Duration::from_secs(30);

/// Effective watcher idle lifetime: `ESUYO_CANCEL_IDLE_SECS`
/// (fractional seconds allowed) overrides the 30s default. The
/// variable exists so tests can shrink the idle window with a sane
/// sleep instead of waiting 30s (a `cfg(test)` constant would not
/// reach the library build linked into integration tests); it is
/// read on every watcher tick, so changing it takes effect on
/// already-connected clients. Invalid/negative values fall back to
/// the default.
fn cancel_watcher_idle() -> Duration {
    match std::env::var("ESUYO_CANCEL_IDLE_SECS") {
        Ok(v) => match v.trim().parse::<f64>() {
            Ok(s) if s.is_finite() && s >= 0.0 => Duration::from_secs_f64(s),
            _ => CANCEL_WATCHER_IDLE,
        },
        Err(_) => CANCEL_WATCHER_IDLE,
    }
}

impl CancelShared {
    pub(super) fn new(handle: Arc<ConnectionHandle>) -> Self {
        CancelShared {
            handle: Arc::downgrade(&handle),
            current: std::sync::Mutex::new(None),
            pending: AtomicBool::new(false),
            in_flight: AtomicBool::new(false),
            last_active: std::sync::Mutex::new(std::time::Instant::now()),
            watcher: std::sync::Mutex::new(None),
        }
    }

    pub(super) fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        m.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn touch(&self) {
        *Self::lock(&self.last_active) = std::time::Instant::now();
    }

    /// Clear the registered current token (statement finished).
    pub(super) fn clear(&self) {
        Self::lock(&self.current).take();
    }

    /// Mark a protocol cycle in flight and make sure a watcher is
    /// running to observe cancels during it. Restarting the watcher
    /// here (not only at arm time) covers a connection whose watcher
    /// idle-exited before this cycle, and a cancel landing in the
    /// Parse/Bind gap before any statement arms a token.
    pub(super) fn begin_cycle(self: &Arc<Self>) {
        self.in_flight.store(true, Ordering::SeqCst);
        self.touch();
        self.ensure_watcher();
    }

    /// End the protocol cycle at ReadyForQuery: drop the latch so a
    /// cancel observed from now on belongs to the idle connection
    /// and is ignored, never carried into the next statement.
    fn end_cycle(&self) {
        self.in_flight.store(false, Ordering::SeqCst);
        self.pending.store(false, Ordering::SeqCst);
        self.touch();
    }

    /// Spawn the watcher task unless a live one exists.
    fn ensure_watcher(self: &Arc<Self>) {
        let mut g = Self::lock(&self.watcher);
        if matches!(g.as_ref(), Some(h) if !h.is_finished()) {
            return;
        }
        let shared = self.clone();
        *g = Some(tokio::spawn(async move {
            shared.watch_loop().await;
        }));
    }

    async fn watch_loop(self: Arc<Self>) {
        loop {
            // Upgrade per iteration and drop the strong temp right
            // after `start_query`: if the manager/extensions have
            // dropped their refs (disconnect), the sender dies with
            // the temp and the receiver errors out below; the tick
            // branch also exits on a failed upgrade.
            let Some(handle) = self.handle.upgrade() else {
                return;
            };
            let mut rx = handle.start_query().await;
            drop(handle);
            'wait: loop {
                tokio::select! {
                    r = &mut rx => {
                        match r {
                            // `Ok` = a CancelRequest fired the
                            // oneshot: cancel the registered
                            // statement, or latch for the next one.
                            // `Err` = sender replaced/dropped: exit.
                            Ok(()) => {
                                self.touch();
                                let cur = Self::lock(&self.current).clone();
                                match cur {
                                    // A registered statement (or an
                                    // active COPY IN) is cancelled
                                    // unconditionally.
                                    Some(t) => t.cancel(),
                                    // No statement registered yet:
                                    // latch only while a protocol
                                    // cycle is in flight (cancel in
                                    // the Parse/Bind gap or between
                                    // pipeline statements). While
                                    // idle, PostgreSQL ignores the
                                    // cancel — do not latch it into
                                    // the next statement.
                                    None if self.in_flight.load(Ordering::SeqCst) => {
                                        self.pending.store(true, Ordering::SeqCst);
                                        note_cancel_cycle_latched();
                                    }
                                    None => {
                                        note_cancel_idle_ignored();
                                    }
                                }
                                break 'wait;
                            }
                            Err(_) => return,
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {
                        // Disconnected mid-cycle: no strong handle
                        // ref remains, so this task is the only thing
                        // keeping CancelShared alive — exit now
                        // rather than waiting for an idle window that
                        // (in_flight) may never satisfy.
                        if self.handle.upgrade().is_none() {
                            return;
                        }
                        // Exit only when fully idle: no registered
                        // statement, no cycle in flight, no latch,
                        // and no activity for the idle window. The
                        // next cycle/arm respawns the watcher (see
                        // `begin_cycle`/`arm_query_cancel`), so a
                        // statement started after the exit is still
                        // cancellable.
                        let idle = Self::lock(&self.current).is_none()
                            && !self.in_flight.load(Ordering::SeqCst)
                            && !self.pending.load(Ordering::SeqCst)
                            && Self::lock(&self.last_active).elapsed() > cancel_watcher_idle();
                        if idle {
                            note_cancel_watcher_idle_exit();
                            return;
                        }
                    }
                }
            }
        }
    }
}

/// The connection's shared cancel-routing state, created on first
/// use. `None` when cancel routing was never installed (see
/// [`install_cancel_routing`]) — callers then arm nothing.
fn cancel_shared<C>(client: &C) -> Option<Arc<CancelShared>>
where
    C: ClientInfo,
{
    let handle = client.session_extensions().get::<CancelHandle>()?;
    Some(
        client
            .session_extensions()
            .get_or_insert_with(|| CancelShared::new(handle.0.clone())),
    )
}

/// Mark the start of a protocol cycle (first Parse/Bind/Describe/
/// Execute/Query): from here a cancel may latch until
/// [`cancel_cycle_end`]. Also (re)spawns the watcher so a cancel
/// landing before the first statement arms a token is observed.
pub(super) fn cancel_cycle_start<C>(client: &C)
where
    C: ClientInfo,
{
    if let Some(s) = cancel_shared(client) {
        s.begin_cycle();
    }
}

/// Mark the end of a protocol cycle at ReadyForQuery (simple query
/// completion, extended Sync, CopyDone/CopyFail): clears the latch
/// so an idle-time cancel cannot abort the next statement.
pub(super) fn cancel_cycle_end<C>(client: &C)
where
    C: ClientInfo,
{
    if let Some(s) = cancel_shared(client) {
        s.end_cycle();
    }
}

/// A per-statement cancellation token plus the connection's shared
/// cancel-routing state it is registered with.
pub(super) struct QueryCancel {
    pub(super) token: Arc<CancelToken>,
    pub(super) shared: Option<Arc<CancelShared>>,
}

impl QueryCancel {
    /// Disarm this statement (finished; a later CancelRequest must
    /// not cancel this statement's token — while the cycle is still
    /// in flight it latches for the next statement of the cycle,
    /// and at ReadyForQuery the latch is cleared).
    pub(super) fn abort(mut self) {
        if let Some(s) = self.shared.take() {
            let mut g = CancelShared::lock(&s.current);
            if g.as_ref().is_some_and(|t| Arc::ptr_eq(t, &self.token)) {
                g.take();
            }
        }
    }
}

pub(super) async fn arm_query_cancel<C>(client: &C, timeout_ms: u64) -> QueryCancel
where
    C: ClientInfo,
{
    arm_query_cancel_with_timeout(
        client,
        if timeout_ms > 0 {
            Some(Duration::from_millis(timeout_ms))
        } else {
            None
        },
    )
    .await
}

/// [`arm_query_cancel`] with an explicit remaining budget.
/// `Some(Duration::ZERO)` arms an already-expired token (deadline
/// exhausted while queueing — see `flush_deferred`); `None` arms a
/// deadline-less token. Note `arm_query_cancel(.., 0)` means "no
/// timeout", which is why the flush path needs this helper.
pub(super) async fn arm_query_cancel_with_timeout<C>(
    client: &C,
    timeout: Option<Duration>,
) -> QueryCancel
where
    C: ClientInfo,
{
    let token = Arc::new(match timeout {
        Some(d) => CancelToken::with_timeout(d),
        None => CancelToken::new(),
    });
    // SQL-level `pg_cancel_backend(pid)` reaches the same token a wire
    // CancelRequest cancels. No-op when this is an embedded client with
    // no registered backend.
    let (pid, _) = client.pid_and_secret_key();
    crate::sql::sessions::registry().set_token(pid, Arc::clone(&token));
    // Arm on the real handle kept by `install_cancel_routing`, NOT
    // on the `Arc<ConnectionHandle>` extension pgwire reads: calling
    // `start_query()` on the latter would drop pgwire's in-flight
    // cancel receiver and make its select spuriously cancel the
    // statement. If routing was never installed (should not happen
    // post-startup), arm nothing rather than reintroduce that race;
    // the token deadline and pgwire's own cancel path still apply.
    let shared = cancel_shared(client);
    if let Some(s) = &shared {
        s.touch();
        *CancelShared::lock(&s.current) = Some(token.clone());
        // Consume a cancel latched before this statement registered
        // (only ever latched while a cycle is in flight; cleared at
        // ReadyForQuery — see `CancelShared`).
        if s.pending.swap(false, Ordering::SeqCst) {
            token.cancel();
        }
        s.ensure_watcher();
    }
    QueryCancel { token, shared }
}

/// How long past cancellation to keep awaiting the blocking engine
/// thread before reporting `57014` and detaching it. The engine
/// checks the token per chunk, so this only fires if it is stuck in
/// an uninterruptible segment (e.g. past a write's point of no
/// return); normally the thread returns `Cancelled` immediately.
pub(super) const CANCEL_GRACE: Duration = Duration::from_secs(30);
