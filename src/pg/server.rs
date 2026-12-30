use super::*;

/// Startup-phase per-message timeout (slow-loris protection).
pub(super) const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
/// `server_version` advertised to clients.
pub(super) const SERVER_VERSION: &str = "16.0 (esuyo-tsdb 0.1)";

/// Handle to a running server started with [`start`].
/// One in-flight connection handler: its task plus a cloned
/// socket handle so shutdown can close the connection from the
/// outside, letting the handler observe EOF and exit.
pub(super) struct HandlerRecord {
    id: u64,
    handle: tokio::task::JoinHandle<()>,
    /// `dup` of the connection socket (Unix): shutting it down
    /// from `ServerHandle::shutdown` makes the handler's read
    /// observe EOF. `None` on non-Unix or if the dup failed (the
    /// bounded drain then relies on the handler exiting itself).
    socket: Option<std::net::TcpStream>,
}

pub struct ServerHandle {
    addr: SocketAddr,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    handlers: Option<Arc<std::sync::Mutex<Vec<HandlerRecord>>>>,
}

impl ServerHandle {
    /// The bound listen address.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop accepting new connections, wait for the accept loop to
    /// end, then drain in-flight connection handlers: their
    /// sockets are closed so idle handlers observe EOF and exit,
    /// and each handler is awaited (bounded total wait, then
    /// aborted). Handler tasks hold an `Arc<Engine>` clone; if
    /// shutdown merely detached them, that clone could outlive
    /// shutdown unpredictably and the engine (and its replication
    /// writer claim) would stay alive after the caller dropped
    /// its own handle - a following in-process reopen of the same
    /// root then refused as a second writer (#516 round 2,
    /// `move_cold_dml_339`). Draining makes drop-then-reopen
    /// deterministic without weakening any lock.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        if let Some(handlers) = self.handlers.take() {
            let pending: Vec<HandlerRecord> =
                std::mem::take(&mut *handlers.lock().unwrap_or_else(|p| p.into_inner()));
            for record in &pending {
                if let Some(socket) = &record.socket {
                    let _ = socket.shutdown(std::net::Shutdown::Both);
                }
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            for record in pending {
                let abort = record.handle.abort_handle();
                if tokio::time::timeout_at(deadline, record.handle)
                    .await
                    .is_err()
                {
                    abort.abort();
                }
            }
        }
    }
}

/// Start the server on `config.listen` (port 0 picks a free port) and
/// return a handle. The accept loop runs on a spawned task.
pub async fn start(engine: Arc<Engine>, mut config: PgConfig) -> std::io::Result<ServerHandle> {
    // Bind before building the inner state so every report of the
    // listen address — the startup ParameterStatus, `SHOW port` and
    // `SHOW ALL` — names the *bound* port: with port 0 the kernel
    // assigns it, and echoing the configured 0 was #529.
    let listener = TcpListener::bind(config.listen).await?;
    let addr = listener.local_addr()?;
    config.listen = addr;
    let inner = ServerInner::new(engine, config)?;
    let in_recovery = inner
        .replication_state()
        .map(|s| matches!(s.role(), crate::repl::Role::Replica))
        .unwrap_or(false);
    crate::sql::pg_funcs::mark_started(in_recovery, addr.port());
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let semaphore = Arc::new(Semaphore::new(inner.config.max_connections.max(1)));
    let handlers = Arc::clone(&inner.handlers);
    let task = tokio::spawn(async move {
        accept_loop(listener, inner, semaphore, shutdown_rx).await;
        Ok(())
    });
    Ok(ServerHandle {
        addr,
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
        handlers: Some(handlers),
    })
}

/// Serve until `shutdown` resolves, then stop accepting and return.
pub async fn serve<F>(engine: Arc<Engine>, config: PgConfig, shutdown: F) -> std::io::Result<()>
where
    F: std::future::Future<Output = ()> + Send,
{
    let handle = start(engine, config).await?;
    shutdown.await;
    handle.shutdown().await;
    Ok(())
}

// ---------------------------------------------------------------------------
// Server internals
// ---------------------------------------------------------------------------

pub(super) struct ServerInner {
    /// In-flight connection handlers (task + closable socket clone),
    /// registered by the accept loop and drained by
    /// `ServerHandle::shutdown` (see there).
    pub(super) handlers: Arc<std::sync::Mutex<Vec<HandlerRecord>>>,
    pub(super) engine: Arc<Engine>,
    pub(super) config: PgConfig,
    pub(super) manager: Arc<ConnectionManager>,
    pub(super) startup: StartupKind,
    /// Resolved operator directory for server-side COPY files. `None`
    /// when `--copy-dir` was not supplied.
    pub(super) copy_dir: Option<copy_file::CopyDir>,
    /// Failed-authentication backoff (M-4), keyed by source IP
    /// (hard) and username (soft).
    pub(super) auth_throttle: Arc<crate::auth_throttle::AuthThrottle>,
    /// Shared in-flight declared-frame budget (M-5).
    pub(super) frame_budget: Arc<FrameMemoryBudget>,
}

pub(super) enum StartupKind {
    Scram(Arc<SASLAuthStartupHandler<EsuyoParamProvider>>),
    Md5(Arc<Md5PasswordAuthStartupHandler<EsuyoAuthSource, EsuyoParamProvider>>),
    Cleartext(Arc<CleartextPasswordAuthStartupHandler<EsuyoAuthSource, EsuyoParamProvider>>),
    Trust(Arc<TrustStartupHandler>),
}

impl ServerInner {
    pub(super) fn new(engine: Arc<Engine>, config: PgConfig) -> std::io::Result<Arc<Self>> {
        // The wire server's total budget wins over the engine default.
        crate::sql::mem_budget::set_total_limit(config.total_memory_limit_bytes);
        if config.auth == AuthMode::Trust && !config.listen.ip().is_loopback() {
            return Err(invalid_input(
                "trust authentication is only allowed on loopback addresses",
            ));
        }
        if config.auth != AuthMode::Trust {
            if config.user.trim().is_empty() {
                return Err(invalid_input("user name must not be empty"));
            }
            match config.password.as_deref() {
                Some(pw) if !pw.is_empty() => {}
                _ => {
                    return Err(invalid_input(
                        "a non-empty password is required for password authentication modes (use --password-file or ESUYO_PASSWORD)",
                    ));
                }
            }
            // Owner decision 2026-12-16: a weak *configured* password
            // only warns at startup; it never refuses to start.
            crate::sql::roles::warn_if_weak_configured_password(
                config.password.as_deref(),
                "server",
            );
            // R9-1: record the configured bootstrap identity and its
            // verifiers on the engine so the synthesized/materialised
            // bootstrap row carries them (a non-password ALTER ROLE
            // on the virtual bootstrap must not strand this login).
            // Verifiers only — no password policy is applied to the
            // configured password (warn-only above, as before).
            engine.set_bootstrap_user(&config.user);
            if let Some(pw) = config.password.as_deref() {
                if let Ok((verifier, md5_hex)) = crate::sql::roles::make_verifiers(pw, &config.user)
                {
                    engine.set_bootstrap_verifier(verifier, md5_hex);
                }
            }
        }
        let manager = Arc::new(ConnectionManager::new());
        let replication_state = config.replication.clone().or_else(|| engine.replication());
        let provider = EsuyoParamProvider {
            listen_port: config.listen.port(),
            replication: replication_state,
            engine: Some(Arc::clone(&engine)),
        };
        let scram_salt_secret = random_bytes(32).map_err(|e| {
            std::io::Error::other(format!("scram salt secret generation failed: {e}"))
        })?;
        let source = EsuyoAuthSource {
            user: config.user.clone(),
            password: config.password.clone(),
            mode: config.auth,
            engine: Some(Arc::clone(&engine)),
            scram_salt_secret,
        };
        let startup = match config.auth {
            AuthMode::Scram => {
                let mut scram = ScramAuth::new(Arc::new(source) as Arc<dyn AuthSource>);
                scram.set_iterations(SCRAM_ITERATIONS);
                StartupKind::Scram(Arc::new(
                    SASLAuthStartupHandler::new(Arc::new(provider.clone()))
                        .with_scram(scram)
                        .with_connection_manager(manager.clone()),
                ))
            }
            AuthMode::Md5 => StartupKind::Md5(Arc::new(
                Md5PasswordAuthStartupHandler::new(Arc::new(source), Arc::new(provider.clone()))
                    .with_connection_manager(manager.clone()),
            )),
            AuthMode::Cleartext => StartupKind::Cleartext(Arc::new(
                CleartextPasswordAuthStartupHandler::new(source, provider.clone())
                    .with_connection_manager(manager.clone()),
            )),
            AuthMode::Trust => StartupKind::Trust(Arc::new(TrustStartupHandler {
                provider: provider.clone(),
                manager: manager.clone(),
                generator: RandomPidSecretKeyGenerator::default(),
            })),
        };
        // Resolve --copy-dir once, here at startup, and refuse a
        // directory that is the data dir, inside it, or contains it.
        let copy_dir = match config.copy_dir.as_deref() {
            None => None,
            Some(dir) => Some(
                copy_file::CopyDir::resolve(dir, engine.root(), config.copy_file_max_bytes)
                    .map_err(|e| invalid_input(&e))?,
            ),
        };
        Ok(Arc::new(ServerInner {
            handlers: Arc::new(std::sync::Mutex::new(Vec::new())),
            engine,
            config,
            manager,
            startup,
            copy_dir,
            auth_throttle: Arc::new(crate::auth_throttle::AuthThrottle::from_env()),
            frame_budget: Arc::new(FrameMemoryBudget::from_env()),
        }))
    }

    pub(super) fn replication_state(&self) -> Option<Arc<crate::repl::ReplState>> {
        self.config
            .replication
            .clone()
            .or_else(|| self.engine.replication())
    }

    pub(super) fn default_setting(&self, name: &str) -> Option<String> {
        match name.to_ascii_lowercase().as_str() {
            "server_version" => Some(SERVER_VERSION.to_string()),
            "server_encoding" | "client_encoding" => Some("UTF8".to_string()),
            "datestyle" => Some("ISO, MDY".to_string()),
            "timezone" => Some("UTC".to_string()),
            "integer_datetimes" => Some("on".to_string()),
            "standard_conforming_strings" => Some("on".to_string()),
            "search_path" => Some("\"$user\", public".to_string()),
            "statement_timeout" => Some(
                crate::sql::session_guc::canonical_timeout_guc_value(
                    "statement_timeout",
                    &self.config.statement_timeout_ms.to_string(),
                )
                .unwrap_or_else(|_| "0".to_string()),
            ),
            "esuyo_timestamp_precision" => Some("6".to_string()),
            "esuyo_result_memory_limit" => Some(self.config.result_memory_limit_bytes.to_string()),
            "esuyo_query_memory_limit" => Some(self.config.query_memory_limit_bytes.to_string()),
            // `is_superuser` has no server-wide default: SHOW
            // answers it from the session identity, and SHOW ALL
            // omits it entirely, as in PostgreSQL (#165).
            "default_transaction_read_only" => Some(
                if self
                    .replication_state()
                    .map(|s| !s.is_write_allowed())
                    .unwrap_or(false)
                {
                    "on".to_string()
                } else {
                    "off".to_string()
                },
            ),
            "in_hot_standby" => Some(
                if self
                    .replication_state()
                    .map(|s| matches!(s.role(), crate::repl::Role::Replica))
                    .unwrap_or(false)
                {
                    "on".to_string()
                } else {
                    "off".to_string()
                },
            ),
            "intervalstyle" => Some("postgres".to_string()),
            "application_name" => Some(String::new()),
            "lock_timeout" => Some("0".to_string()),
            // Round 2 audit: PG defaults for the validated stub
            // timeouts (no effect in esuyo, but SHOW must answer).
            "deadlock_timeout" => Some("1s".to_string()),
            "client_connection_check_interval" => Some("0".to_string()),
            "transaction_timeout" => Some("0".to_string()),
            "idle_in_transaction_session_timeout" => Some(
                self.engine
                    .canonical_idle_timeout_value(
                        &self.config.idle_in_transaction_timeout_ms.to_string(),
                    )
                    .unwrap_or_else(|_| "0".to_string()),
            ),
            "idle_session_timeout" => Some(
                self.engine
                    .canonical_idle_timeout_value(&self.config.idle_session_timeout_ms.to_string())
                    .unwrap_or_else(|_| "0".to_string()),
            ),
            "extra_float_digits" => Some("1".to_string()),
            "transaction_read_only" => Some("off".to_string()),
            "default_transaction_deferrable" => Some("off".to_string()),
            "transaction_isolation" => Some("read committed".to_string()),
            "default_transaction_isolation" => Some("read committed".to_string()),
            "bytea_output" => Some("hex".to_string()),
            "server_version_num" => Some("160000".to_string()),
            "max_index_keys" => Some("32".to_string()),
            "scram_iterations" => Some(SCRAM_ITERATIONS.to_string()),
            "port" => Some(self.config.listen.port().to_string()),
            "esuyo_applied_seq" => Some(
                self.replication_state()
                    .map(|s| s.applied_seq().to_string())
                    .unwrap_or_else(|| "0".to_string()),
            ),
            "esuyo_last_write_seq" => Some(
                self.replication_state()
                    .map(|s| s.last_write_seq().to_string())
                    .unwrap_or_else(|| "0".to_string()),
            ),
            "esuyo_role" => Some(
                self.replication_state()
                    .map(|s| s.role().as_str().to_string())
                    .unwrap_or_else(|| "standalone".to_string()),
            ),
            "esuyo_term" => Some(
                self.replication_state()
                    .map(|s| s.term().to_string())
                    .unwrap_or_else(|| "0".to_string()),
            ),
            "esuyo_raft_state" => Some(
                self.replication_state()
                    .map(|s| {
                        let info = s.raft_info();
                        if info.raft_state.is_empty() {
                            "none".to_string()
                        } else {
                            info.raft_state.clone()
                        }
                    })
                    .unwrap_or_else(|| "none".to_string()),
            ),
            "esuyo_commit_index" => Some(
                self.replication_state()
                    .map(|s| s.raft_info().commit_index.to_string())
                    .unwrap_or_else(|| "0".to_string()),
            ),
            "esuyo_status" => Some(
                self.replication_state()
                    .map(|s| s.status_text())
                    .unwrap_or_else(|| "role=standalone".to_string()),
            ),
            _ => None,
        }
    }

    pub(super) fn all_setting_names(&self) -> Vec<&'static str> {
        vec![
            "application_name",
            "client_encoding",
            "datestyle",
            "default_transaction_read_only",
            "in_hot_standby",
            "integer_datetimes",
            "idle_in_transaction_session_timeout",
            "idle_session_timeout",
            "intervalstyle",
            // No "is_superuser" row here: PostgreSQL's SHOW ALL /
            // pg_show_all_settings has none (#165); the value is
            // reported by SHOW is_superuser and ParameterStatus.
            "port",
            "esuyo_applied_seq",
            "esuyo_commit_index",
            "esuyo_last_write_seq",
            "esuyo_result_memory_limit",
            "esuyo_query_memory_limit",
            "esuyo_timestamp_precision",
            "esuyo_raft_state",
            "esuyo_role",
            "esuyo_status",
            "esuyo_term",
            "scram_iterations",
            "search_path",
            "server_encoding",
            "server_version",
            "standard_conforming_strings",
            "statement_timeout",
            "timezone",
            "transaction_isolation",
            "default_transaction_isolation",
            "bytea_output",
            "server_version_num",
            "max_index_keys",
        ]
    }
}

/// Apply one startup parameter (validated/canonicalised where the
/// engine has opinions) into a params map.
fn apply_startup_param(params: &mut HashMap<String, String>, name: &str, value: &str) {
    let lower = name.trim().to_ascii_lowercase();
    match lower.as_str() {
        "timezone" => {
            if let Ok(z) = crate::sql::tz::parse_zone(value) {
                params.insert(
                    "timezone".to_string(),
                    crate::sql::tz::canonical_zone_name(z),
                );
            }
        }
        "intervalstyle" => {
            if let Some(c) = crate::sql::tz::canonical_intervalstyle(value) {
                params.insert("intervalstyle".to_string(), c);
            }
        }
        "datestyle" => {
            if let Some(c) = crate::sql::tz::canonical_datestyle(value) {
                params.insert("datestyle".to_string(), c);
            }
        }
        "" => {}
        other => {
            params.insert(other.to_string(), value.to_string());
        }
    }
}

/// Seed session params from startup-packet parameters: direct
/// `timezone`/`TimeZone`/`intervalstyle`/`datestyle` entries and
/// `-c name=value` pairs inside `options`.
pub(super) fn seed_params_from_startup(
    metadata: &std::collections::HashMap<String, String>,
    params: &mut HashMap<String, String>,
) {
    for (k, v) in metadata {
        let lower = k.to_ascii_lowercase();
        if lower == "options" {
            for (n, val) in parse_options_param(v) {
                apply_startup_param(params, &n, &val);
            }
        } else if matches!(
            lower.as_str(),
            "timezone"
                | "intervalstyle"
                | "datestyle"
                | "statement_timeout"
                | "lock_timeout"
                | "deadlock_timeout"
                | "client_connection_check_interval"
                | "transaction_timeout"
                | "idle_in_transaction_session_timeout"
                | "idle_session_timeout"
                | "esuyo_query_memory_limit"
                | "esuyo_result_memory_limit"
                | "esuyo_timestamp_precision"
        ) {
            apply_startup_param(params, &lower, v);
        }
    }
}

// ---------------------------------------------------------------------------
// Connection handling
// ---------------------------------------------------------------------------

fn too_many_connections_frame() -> BytesMut {
    let mut body = BytesMut::new();
    let mut field = |tag: u8, value: &str| {
        body.put_u8(tag);
        body.put_slice(value.as_bytes());
        body.put_u8(0);
    };
    field(b'S', SEVERITY_FATAL);
    field(b'V', SEVERITY_FATAL);
    field(b'C', "53300");
    field(b'M', "too many connections");
    body.put_u8(0);
    let mut frame = BytesMut::new();
    frame.put_u8(b'E');
    frame.put_i32(i32::try_from(body.len() + 4).unwrap_or(i32::MAX));
    frame.extend_from_slice(&body);
    frame
}

async fn accept_loop(
    listener: TcpListener,
    inner: Arc<ServerInner>,
    semaphore: Arc<Semaphore>,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) {
    // Total accepted-socket ceiling: normal pre-auth + authenticated
    // sessions (`max_connections`) plus parked/overflow-held sockets.
    // Parked failures release their `max_connections` permit, so this
    // is what bounds file descriptors. Beyond the ceiling a new TCP
    // connection is closed immediately (never an auth answer).
    let total_cap = inner.config.max_connections.max(1).saturating_add(
        (inner.auth_throttle.parked_total_limit() as usize)
            .saturating_mul(3)
            .saturating_add(1024),
    );
    let total_sem = Arc::new(Semaphore::new(total_cap));
    let mut next_handler_id: u64 = 1;
    loop {
        let accepted = tokio::select! {
            _ = &mut shutdown_rx => break,
            res = listener.accept() => res,
        };
        match accepted {
            Ok((stream, _addr)) => {
                let total_permit = match total_sem.clone().try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => continue,
                };
                match semaphore.clone().try_acquire_owned() {
                    Ok(permit) => {
                        if inner.config.log_queries {
                            crate::log_line!(
                                "[esuyo-pg] connection acquired ({} permits left)",
                                semaphore.available_permits()
                            );
                        }
                        let inner_clone = inner.clone();
                        let conn_guard = inner.engine.metrics_registry().connection_guard();
                        // A cloned socket handle lets `shutdown`
                        // close this connection from outside so the
                        // handler exits promptly during the drain.
                        #[cfg(unix)]
                        let socket_clone = {
                            use std::os::unix::io::{AsRawFd, FromRawFd};
                            let fd = unsafe { libc::dup(stream.as_raw_fd()) };
                            if fd >= 0 {
                                Some(unsafe { std::net::TcpStream::from_raw_fd(fd) })
                            } else {
                                None
                            }
                        };
                        #[cfg(not(unix))]
                        let socket_clone: Option<std::net::TcpStream> = None;
                        let handler_id = next_handler_id;
                        next_handler_id += 1;
                        let cleanup_inner = Arc::clone(&inner_clone);
                        let handle = tokio::spawn(async move {
                            let _total_permit = total_permit;
                            let _conn_guard = conn_guard;
                            handle_connection(stream, inner_clone, Some(permit)).await;
                            // Drop this handler's registry record
                            // (and with it the dup'd socket clone):
                            // a lingering clone would keep the
                            // connection open after the handler
                            // exits, so clients would never see EOF.
                            let mut handlers = cleanup_inner
                                .handlers
                                .lock()
                                .unwrap_or_else(|p| p.into_inner());
                            handlers.retain(|r| r.id != handler_id);
                        });
                        {
                            let mut handlers =
                                inner.handlers.lock().unwrap_or_else(|p| p.into_inner());
                            handlers.retain(|r| !r.handle.is_finished());
                            handlers.push(HandlerRecord {
                                id: handler_id,
                                handle,
                                socket: socket_clone,
                            });
                        }
                    }
                    Err(_) => {
                        if inner.config.log_queries {
                            crate::log_line!("[esuyo-pg] connection limit reached; rejecting");
                        }
                        tokio::spawn(async move {
                            let mut stream = stream;
                            let frame = too_many_connections_frame();
                            let _ = stream.write_all(&frame).await;
                            let _ = stream.shutdown().await;
                            // Drain whatever the client already sent (usually
                            // its startup packet) before dropping the socket:
                            // closing with unread receive data triggers a TCP
                            // RST that can discard the 53300 frame above before
                            // the client reads it.
                            let mut buf = [0u8; 1024];
                            let _ = tokio::time::timeout(Duration::from_millis(500), async {
                                loop {
                                    match stream.read(&mut buf).await {
                                        Ok(0) | Err(_) => break,
                                        Ok(_) => {}
                                    }
                                }
                            })
                            .await;
                        });
                    }
                }
            }
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

/// Transport-level PostgreSQL frame limiter.
///
/// pgwire's codec alone accepts ~1 GiB for Query/Parse/Bind/CopyData
/// and buffers the whole frame before our handler-level
/// `max_message_bytes` check can run. This wrapper reads straight into
/// the caller's buffer and only looks at the frame headers in the bytes
/// received (bodies are skipped by length, nothing is copied), so an
/// oversized frame fails the stream before its body is buffered.
pub(super) struct LimitedFrameStream {
    pub(super) inner: TcpStream,
    pub(super) scanner: FrameScanner,
}

/// Process-wide (per-server) budget over the *declared* lengths of
/// frames currently in flight (M-5). A client that declares a 64 MiB
/// Bind/CopyData frame and then stalls pins pgwire's buffer growth
/// for that connection; charging the declared length at header time
/// bounds how many such stalls can exist at once, regardless of how
/// many connections are open. The charge is released byte-by-byte as
/// the body actually arrives (the buffer itself only ever holds
/// bytes received). `max == 0` disables the budget.
pub(super) struct FrameMemoryBudget {
    pub(super) current: std::sync::atomic::AtomicUsize,
    pub(super) max: usize,
}

/// Default per-frame read deadline (B1): `ESUYO_FRAME_READ_TIMEOUT_SECS`,
/// else 30 s. `0` disables. Shared knob name with the gateway and
/// replication readers (each reads the same env var).
pub(super) fn frame_read_timeout_secs_from_env() -> u64 {
    std::env::var("ESUYO_FRAME_READ_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(30)
}

/// Bodies at or below this size may use the budget reserve (B1), so a
/// small legitimate frame (e.g. `SELECT 1`) still gets through while
/// large declared frames hold most of the budget.
const SMALL_FRAME_RESERVE_BYTES: usize = 64 * 1024;

/// Per-connection cap on one declared frame's budget charge (B1):
/// at most a quarter of the total budget (at least 1 MiB when the
/// budget allows it), so no single connection can take the whole
/// budget with one declaration. With the default 256 MiB budget the
/// cap is 64 MiB — exactly the largest regular data frame.
fn per_connection_frame_cap(max_budget: usize) -> usize {
    if max_budget == 0 {
        usize::MAX
    } else {
        (max_budget / 4).max(max_budget.min(1024 * 1024))
    }
}

impl FrameMemoryBudget {
    pub(super) fn new(max: usize) -> Self {
        FrameMemoryBudget {
            current: std::sync::atomic::AtomicUsize::new(0),
            max,
        }
    }

    /// Effective charge limit for a frame of `n` bytes (B1 reserve):
    /// large frames may not consume the last 1/16 of the budget
    /// (capped at 4 MiB); small frames may use the full budget. The
    /// reserve guarantees headroom for small legitimate frames even
    /// when stalled large frames hold the rest.
    fn limit_for(&self, n: usize) -> usize {
        if self.max == 0 {
            return usize::MAX;
        }
        let reserve = (self.max / 16).min(4 * 1024 * 1024);
        if n <= SMALL_FRAME_RESERVE_BYTES {
            self.max
        } else {
            self.max - reserve
        }
    }

    fn from_env() -> Self {
        let max = std::env::var("ESUYO_FRAME_MEMORY_BUDGET_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(256 * 1024 * 1024);
        FrameMemoryBudget::new(max)
    }

    fn try_charge(&self, n: usize) -> bool {
        if self.max == 0 || n == 0 {
            return true;
        }
        let limit = self.limit_for(n);
        let mut cur = self.current.load(Ordering::SeqCst);
        loop {
            let next = match cur.checked_add(n) {
                Some(v) => v,
                None => return false,
            };
            if next > limit {
                return false;
            }
            match self
                .current
                .compare_exchange(cur, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    pub(super) fn release(&self, n: usize) {
        if n == 0 || self.max == 0 {
            return;
        }
        let mut cur = self.current.load(Ordering::SeqCst);
        loop {
            let next = cur.saturating_sub(n);
            match self
                .current
                .compare_exchange(cur, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }
}

/// Bind and CopyData carry data, not statement text, and clients may
/// send it in large pieces: they are never limited below this.
const MIN_DATA_FRAME_LIMIT: usize = 64 * 1024 * 1024;

pub(super) struct FrameScanner {
    max_statement: usize,
    max_data: usize,
    /// Until the Startup/Cancel packet, packets have no type byte.
    pub(super) startup: bool,
    /// Before authentication completes, *no* frontend message type is
    /// allowed to carry a large body. pgwire's codec decodes and buffers
    /// `Bind`/`CopyData` frames regardless of connection state, so an
    /// unauthenticated client could otherwise force a 64 MiB allocation
    /// per connection before proving who it is (small-packet limit from
    /// the startup header until auth is done).
    pre_auth: bool,
    pub(super) header: [u8; 8],
    pub(super) header_len: usize,
    pub(super) body_left: usize,
    pub(super) overflow: bool,
    /// Declared-but-not-yet-received bytes charged against the
    /// shared `budget` for the frame currently in flight.
    budget: Option<Arc<FrameMemoryBudget>>,
    charged: usize,
    /// Per-connection cap on one frame's charge (B1).
    conn_cap: usize,
    /// Per-frame read deadline (B1): a declared frame that does not
    /// complete within this duration overflows the scanner (the
    /// connection is then closed and the charge released). Zero
    /// disables.
    frame_timeout: Duration,
    frame_deadline: Option<std::time::Instant>,
}

impl Drop for FrameScanner {
    fn drop(&mut self) {
        if let Some(b) = &self.budget {
            b.release(self.charged);
        }
        self.charged = 0;
    }
}

impl FrameScanner {
    #[allow(dead_code)]
    pub(super) fn new(max_message_bytes: usize) -> Self {
        FrameScanner::with_budget(max_message_bytes, None)
    }

    fn with_budget(max_message_bytes: usize, budget: Option<Arc<FrameMemoryBudget>>) -> Self {
        FrameScanner::with_budget_and_timeout(
            max_message_bytes,
            budget,
            Duration::from_secs(frame_read_timeout_secs_from_env()),
        )
    }

    pub(super) fn with_budget_and_timeout(
        max_message_bytes: usize,
        budget: Option<Arc<FrameMemoryBudget>>,
        frame_timeout: Duration,
    ) -> Self {
        let max_statement = max_message_bytes.min(i32::MAX as usize);
        let conn_cap = match &budget {
            Some(b) => per_connection_frame_cap(b.max),
            None => usize::MAX,
        };
        FrameScanner {
            max_statement,
            max_data: max_statement.max(MIN_DATA_FRAME_LIMIT),
            startup: true,
            pre_auth: true,
            header: [0u8; 8],
            header_len: 0,
            body_left: 0,
            overflow: false,
            budget,
            charged: 0,
            conn_cap,
            frame_timeout,
            frame_deadline: None,
        }
    }

    /// B1: if a declared frame is still incomplete past its read
    /// deadline, mark overflow (the connection closes, releasing
    /// its budget charge). Returns true when expired. The PG
    /// connection loop re-polls the stream on a 10 ms tick while
    /// awaiting the next message, so a stalled frame is reaped
    /// promptly even though no bytes arrive.
    pub(super) fn check_frame_deadline(&mut self) -> bool {
        if let Some(d) = self.frame_deadline {
            if std::time::Instant::now() >= d {
                self.overflow = true;
                return true;
            }
        }
        false
    }

    /// The client is authenticated: from here on `Bind`/`CopyData` may
    /// carry bulk data up to `max_data`.
    pub(super) fn authenticated(&mut self) {
        self.pre_auth = false;
    }

    /// Follow the framing through newly received bytes, setting
    /// `overflow` when a length header breaks the bound.
    pub(super) fn scan(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() && !self.overflow {
            if self.body_left > 0 {
                let n = self.body_left.min(bytes.len());
                self.body_left -= n;
                let rel = n.min(self.charged);
                self.charged -= rel;
                if let Some(b) = &self.budget {
                    b.release(rel);
                }
                if self.body_left == 0 {
                    self.frame_deadline = None;
                }
                bytes = &bytes[n..];
                continue;
            }
            // Untagged: length + request code. Tagged: type + length.
            let want = if self.startup { 8 } else { 5 };
            let n = (want - self.header_len).min(bytes.len());
            self.header[self.header_len..self.header_len + n].copy_from_slice(&bytes[..n]);
            self.header_len += n;
            bytes = &bytes[n..];
            if self.header_len < want {
                return;
            }
            self.header_len = 0;
            let h = self.header;
            let (len, limit, seen) = if self.startup {
                let code = i32::from_be_bytes([h[4], h[5], h[6], h[7]]);
                // SSLRequest / GSSENCRequest are refused and another
                // untagged packet follows.
                self.startup = matches!(code, 80_877_103 | 80_877_104);
                let len = i32::from_be_bytes([h[0], h[1], h[2], h[3]]);
                (len, SMALL_PACKET_LIMIT, 8)
            } else {
                // Bulk data is only legal after authentication. While
                // the handshake is in progress every message type gets
                // the small-packet bound; keeping this in the header
                // scanner (rather than the handler) means no large body
                // is ever buffered for an unauthenticated peer.
                let limit = if self.pre_auth {
                    SMALL_PACKET_LIMIT
                } else {
                    match h[0] {
                        b'Q' | b'P' => self.max_statement,
                        b'B' | b'd' => self.max_data,
                        _ => SMALL_PACKET_LIMIT,
                    }
                };
                (i32::from_be_bytes([h[1], h[2], h[3], h[4]]), limit, 4)
            };
            match usize::try_from(len) {
                Ok(len) if len >= seen && len <= limit => {
                    let body = len - seen;
                    // Charge the declared body against the shared
                    // in-flight budget (M-5): a stalled declaration
                    // now counts immediately, so `max_connections`
                    // stalled 64 MiB frames cannot all pin buffers.
                    // The charge drains as bytes actually arrive.
                    // B1: per-connection cap — one connection may
                    // not charge more than conn_cap with a single
                    // declaration, whatever the global budget allows.
                    if body > self.conn_cap {
                        self.overflow = true;
                    }
                    // Never charge when the cap already refused the
                    // frame (the charge would leak: `charged` stays 0).
                    let ok = !self.overflow
                        && match &self.budget {
                            Some(b) => b.try_charge(body),
                            None => true,
                        };
                    if ok && !self.overflow {
                        self.charged = body;
                        self.body_left = body;
                        // B1: arm the per-frame read deadline. It
                        // starts at declaration and is NOT extended
                        // by arriving bytes, so a slow-drip stall
                        // is reaped too; idle time between frames
                        // (no header yet) is never timed here.
                        self.frame_deadline = if self.frame_timeout.is_zero() || body == 0 {
                            None
                        } else {
                            Some(std::time::Instant::now() + self.frame_timeout)
                        };
                    } else {
                        self.overflow = true;
                    }
                }
                _ => self.overflow = true,
            }
        }
    }
}

impl LimitedFrameStream {
    #[allow(dead_code)]
    pub(super) fn new(inner: TcpStream, max_message_bytes: usize) -> Self {
        LimitedFrameStream {
            inner,
            scanner: FrameScanner::new(max_message_bytes),
        }
    }

    #[allow(dead_code)]
    fn with_budget(
        inner: TcpStream,
        max_message_bytes: usize,
        budget: Arc<FrameMemoryBudget>,
    ) -> Self {
        LimitedFrameStream::with_budget_and_timeout(
            inner,
            max_message_bytes,
            budget,
            Duration::from_secs(frame_read_timeout_secs_from_env()),
        )
    }

    pub(super) fn with_budget_and_timeout(
        inner: TcpStream,
        max_message_bytes: usize,
        budget: Arc<FrameMemoryBudget>,
        frame_timeout: Duration,
    ) -> Self {
        LimitedFrameStream {
            inner,
            scanner: FrameScanner::with_budget_and_timeout(
                max_message_bytes,
                Some(budget),
                frame_timeout,
            ),
        }
    }
}

impl AsyncRead for LimitedFrameStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.as_mut().get_mut();
        // B1: reap a declared-but-stalled frame at its deadline.
        this.scanner.check_frame_deadline();
        if this.scanner.overflow {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "frontend frame exceeds the maximum message size",
            )));
        }
        let before = buf.filled().len();
        let polled = std::pin::Pin::new(&mut this.inner).poll_read(cx, buf);
        if let std::task::Poll::Ready(Ok(())) = polled {
            this.scanner.scan(&buf.filled()[before..]);
        }
        polled
    }
}

impl AsyncWrite for LimitedFrameStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.as_mut().get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.as_mut().get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.as_mut().get_mut().inner).poll_shutdown(cx)
    }
}

/// Pump pending notifications once at the start of an extended-protocol
/// cycle, before its first response (review N4: queued `A`
/// precedes `ParseComplete`/`ErrorResponse`). Later messages in the
/// same Sync cycle do not pump here.
pub(super) async fn pump_notifications_at_ext_start<C>(
    client: &mut C,
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let first = {
        let mut g = lock_session(session);
        if g.ext_notify_pumped {
            false
        } else {
            g.ext_notify_pumped = true;
            true
        }
    };
    if first {
        pump_notifications_for_client(client, inner).await?;
    }
    Ok(())
}
