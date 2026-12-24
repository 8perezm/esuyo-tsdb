//! PostgreSQL wire protocol server (`esuyo-server`).
//!
//! Serves the existing synchronous SQL engine over the PostgreSQL
//! frontend/backend protocol (version 3.0) using the `pgwire` crate on
//! tokio. All engine work runs on the blocking thread pool via
//! `tokio::task::spawn_blocking` against a shared `Arc<Engine>`.
//!
//! Deviations from a real PostgreSQL backend (also in `docs/PROTOCOL.md`):
//! no TLS, timestamps truncated to microseconds on
//! the wire (binary format is i64 microseconds since 2000-01-01 UTC),
//! `CancelRequest` and `statement_timeout` cancel statements
//! cooperatively: a per-statement [`crate::CancelToken`] is checked by
//! the engine at chunk granularity and surfaces as SQLSTATE `57014`
//! (the blocking thread is awaited; it is never abandoned detached,
//! except as a last-resort fallback after a long grace period if the
//! engine is stuck in an uninterruptible segment), and
//! `--max-message-bytes` is enforced at the transport layer
//! ([`LimitedFrameStream`]): pgwire's codec alone accepts up to
//! ~1 GiB frames, so oversized frames are rejected from their length
//! header before the body is buffered (SQLSTATE `54000`, then the
//! connection is closed). Bind and CopyData may reach 64 MiB.

use std::collections::HashMap;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use futures::sink::{Sink, SinkExt};
use futures::stream::StreamExt;
use pgwire::api::auth::cleartext::CleartextPasswordAuthStartupHandler;
use pgwire::api::auth::md5pass::{hash_md5_password, Md5PasswordAuthStartupHandler};
use pgwire::api::auth::sasl::scram::{gen_salted_password, ScramAuth, ScramSecret};
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::{
    finish_authentication, protocol_negotiation, save_startup_parameters_to_metadata, AuthSource,
    DefaultServerParameterProvider, LoginInfo, Password, ServerParameterProvider, StartupHandler,
};
use pgwire::api::cancel::DefaultCancelHandler;
use pgwire::api::copy::CopyHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{CopyResponse, FieldFormat, FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{Entry, MemPortalStore, PortalStore};
use pgwire::api::{
    ClientInfo, ClientPortalStore, ConnectionGuard, ConnectionHandle, ConnectionManager,
    DefaultClient, PgWireServerHandlers, PidSecretKeyGenerator, RandomPidSecretKeyGenerator, Type,
};
use pgwire::error::{
    ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR, SEVERITY_FATAL, SEVERITY_WARNING,
};
use pgwire::messages::copy::{CopyData, CopyDone, CopyOutResponse};
use pgwire::messages::extendedquery::{Bind, BindComplete, Execute, Flush, Parse, ParseComplete};
use pgwire::messages::response::{
    GssEncResponse, NoticeResponse, NotificationResponse, ReadyForQuery, SslResponse,
    TransactionStatus,
};
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::ParameterStatus;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage, SslNegotiationMetaMessage};
use pgwire::tokio::server::{process_error, process_message, PgWireMessageServerCodec};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::codec::Framed;

use rayon::prelude::{IntoParallelIterator, ParallelIterator};

use crate::{CancelToken, Engine, Error as EngineError, QueryResult, ResultSet, SqlType, Value};

mod copy;
mod copy_file;
mod copy_out;
mod select_out;
mod subscription;
use copy::{CopyDirection, CopyFormat, CopyInState, CopySpec};

/// Startup-phase per-message timeout (slow-loris protection).
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
/// `server_version` advertised to clients.
const SERVER_VERSION: &str = "16.0 (esuyo-tsdb 0.1)";
/// SCRAM iteration count advertised and used.
const SCRAM_ITERATIONS: usize = 4096;
/// PostgreSQL epoch (2000-01-01) in microseconds since the Unix epoch.
const PG_EPOCH_US: i64 = 946_684_800_000_000;

/// Authentication modes selectable via `--auth`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMode {
    /// SCRAM-SHA-256 (default).
    Scram,
    /// MD5 hashed password.
    Md5,
    /// Cleartext password.
    Cleartext,
    /// No authentication (loopback listeners only).
    Trust,
}

impl AuthMode {
    /// Parse `--auth` values: `scram`, `md5`, `cleartext`, `trust`.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "scram" => Some(AuthMode::Scram),
            "md5" => Some(AuthMode::Md5),
            "cleartext" => Some(AuthMode::Cleartext),
            "trust" => Some(AuthMode::Trust),
            _ => None,
        }
    }

    /// Short name for diagnostics.
    pub fn as_str(self) -> &'static str {
        match self {
            AuthMode::Scram => "scram",
            AuthMode::Md5 => "md5",
            AuthMode::Cleartext => "cleartext",
            AuthMode::Trust => "trust",
        }
    }
}

/// Server configuration.
#[derive(Clone)]
pub struct PgConfig {
    /// Address to listen on.
    pub listen: SocketAddr,
    /// The single accepted user name.
    pub user: String,
    /// Password for the user (required unless `auth` is `Trust`).
    pub password: Option<String>,
    /// Authentication mode.
    pub auth: AuthMode,
    /// Maximum concurrent connections.
    pub max_connections: usize,
    /// Close connections idle for this many seconds (0 = disabled).
    /// This is a whole-connection idle timeout and stays OFF by
    /// default: application connection pools legitimately sit idle.
    pub idle_timeout_secs: u64,
    /// Per-frame read deadline in seconds (B1): once a frame header
    /// declares a body, the body must complete within this many
    /// seconds or the connection is closed and its declared-frame
    /// budget charge released. Unlike `idle_timeout_secs` this only
    /// applies *mid-frame*, so idle pooled connections (no frame in
    /// flight) are unaffected. Default 30 (`ESUYO_FRAME_READ_TIMEOUT_SECS`
    /// overrides, 0 = off).
    pub frame_read_timeout_secs: u64,
    /// Default per-statement timeout in milliseconds (0 = disabled),
    /// overridable per session with `SET statement_timeout`. The
    /// engine checks the deadline cooperatively at chunk granularity,
    /// so an expired statement stops within one chunk and the client
    /// gets SQLSTATE `57014`.
    pub statement_timeout_ms: u64,
    /// Default `idle_in_transaction_session_timeout` in milliseconds
    /// (0 = disabled, the default), used when the session has not set
    /// one (`SET` / `RESET` / startup option override it, including
    /// `0` to disable). While a session is idle inside a transaction
    /// block (waiting for the next message, including the
    /// failed-transaction state) longer than this, the connection is
    /// terminated FATAL `25P03` and the transaction rolled back.
    pub idle_in_transaction_timeout_ms: u64,
    /// Default `idle_session_timeout` in milliseconds (0 = disabled),
    /// used when the session has not set one. While a session is idle
    /// outside a transaction block longer than this, the connection
    /// is terminated FATAL `57P05`.
    pub idle_session_timeout_ms: u64,
    /// Maximum accepted query/parse message size in bytes (handler level).
    pub max_message_bytes: usize,
    /// Log every query to stderr.
    pub log_queries: bool,
    /// Replication state advertised via `ParameterStatus`/`SHOW`
    /// (`esuyo_*`); falls back to the engine's state when `None`.
    pub replication: Option<Arc<crate::repl::ReplState>>,
    /// COPY FROM lands invisibly in chunks of this many rows and
    /// publishes atomically at CopyDone; any failure discards all.
    pub copy_chunk_rows: usize,
    /// Operator-controlled directory for `COPY FROM/TO '<path>'`. `None`
    /// (the default) leaves both statements refused. When set, the
    /// directory is resolved and validated against the data dir at
    /// startup (must neither contain nor be inside it).
    pub copy_dir: Option<PathBuf>,
    /// Hard ceiling, in bytes, for one server-side COPY file. Enforced
    /// on the opened descriptor before reading and while writing.
    pub copy_file_max_bytes: u64,
    /// Per-query result-memory guard, in bytes. SELECT shapes that can
    /// be streamed stay bounded regardless of this value. For shapes
    /// that must materialise this only *rejects* an oversized result
    /// with SQLSTATE `53200` after it has been built — it does not
    /// bound the memory used to build it. `0` (the default) disables
    /// the guard entirely. Overridable per session with
    /// `SET esuyo_result_memory_limit`; a positive operator value is
    /// a ceiling non-superusers may only lower (else `42501`).
    pub result_memory_limit_bytes: u64,
    /// Per-statement materialisation budget in bytes (default 1 GiB).
    /// Unlike `result_memory_limit_bytes`, this guard runs *while* a
    /// query is built, so the offending statement is rejected before
    /// it can exhaust memory; SQLSTATE `53200`. Overridable per session
    /// with `SET esuyo_query_memory_limit` (`0` disables for superuser
    /// sessions); a positive operator value is a ceiling
    /// non-superusers may only lower (else `42501`).
    pub query_memory_limit_bytes: u64,
    /// Process-wide budget in bytes across all active statements
    /// (default 4 GiB; `0` disables).
    pub total_memory_limit_bytes: u64,
    /// Live subscription cut-off: lag behind `publish_seq` beyond this
    /// many commits ends the COPY cleanly so the client can reconnect from
    /// its cursor (PUBSUB design §7, D3). Default 100_000.
    pub subscription_lag_seq: u64,
    /// Live subscription cut-off: a subscriber lagging for this many
    /// seconds is ended cleanly (default 30). Set low in tests.
    pub subscription_lag_secs: u64,
    /// Maximum concurrent subscription producers (default 16). A stream
    /// beyond this is rejected `0A000` rather than starving the pool.
    pub subscription_max_producers: usize,
}

impl Debug for PgConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgConfig")
            .field("listen", &self.listen)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("auth", &self.auth)
            .field("max_connections", &self.max_connections)
            .field("idle_timeout_secs", &self.idle_timeout_secs)
            .field("frame_read_timeout_secs", &self.frame_read_timeout_secs)
            .field("statement_timeout_ms", &self.statement_timeout_ms)
            .field(
                "idle_in_transaction_timeout_ms",
                &self.idle_in_transaction_timeout_ms,
            )
            .field("idle_session_timeout_ms", &self.idle_session_timeout_ms)
            .field("max_message_bytes", &self.max_message_bytes)
            .field("log_queries", &self.log_queries)
            .field("replication", &self.replication)
            .field("copy_chunk_rows", &self.copy_chunk_rows)
            .field("copy_dir", &self.copy_dir)
            .field("copy_file_max_bytes", &self.copy_file_max_bytes)
            .field("result_memory_limit_bytes", &self.result_memory_limit_bytes)
            .field("query_memory_limit_bytes", &self.query_memory_limit_bytes)
            .field("total_memory_limit_bytes", &self.total_memory_limit_bytes)
            .field("subscription_lag_seq", &self.subscription_lag_seq)
            .field("subscription_lag_secs", &self.subscription_lag_secs)
            .field(
                "subscription_max_producers",
                &self.subscription_max_producers,
            )
            .finish()
    }
}

impl Default for PgConfig {
    fn default() -> Self {
        PgConfig {
            listen: "127.0.0.1:5432"
                .parse()
                .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], 5432))),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Scram,
            max_connections: 100,
            idle_timeout_secs: 0,
            frame_read_timeout_secs: frame_read_timeout_secs_from_env(),
            statement_timeout_ms: 0,
            idle_in_transaction_timeout_ms: 0,
            idle_session_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: None,
            copy_chunk_rows: 100_000,
            copy_dir: None,
            copy_file_max_bytes: 1024 * 1024 * 1024,
            result_memory_limit_bytes: 0,
            query_memory_limit_bytes: crate::sql::mem_budget::env_limit(
                crate::sql::mem_budget::QUERY_LIMIT_ENV,
            )
            .unwrap_or_else(crate::sql::mem_budget::default_query_limit),
            total_memory_limit_bytes: crate::sql::mem_budget::env_limit(
                crate::sql::mem_budget::TOTAL_LIMIT_ENV,
            )
            .unwrap_or_else(crate::sql::mem_budget::default_total_limit),
            subscription_lag_seq: 100_000,
            subscription_lag_secs: 30,
            subscription_max_producers: 16,
        }
    }
}

/// Handle to a running server started with [`start`].
pub struct ServerHandle {
    addr: SocketAddr,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl ServerHandle {
    /// The bound listen address.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop accepting new connections and wait for the accept loop to end.
    /// In-flight connection tasks are detached (they finish on their own).
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

/// Start the server on `config.listen` (port 0 picks a free port) and
/// return a handle. The accept loop runs on a spawned task.
pub async fn start(engine: Arc<Engine>, config: PgConfig) -> std::io::Result<ServerHandle> {
    let inner = ServerInner::new(engine, config)?;
    let in_recovery = inner
        .replication_state()
        .map(|s| matches!(s.role(), crate::repl::Role::Replica))
        .unwrap_or(false);
    crate::sql::pg_funcs::mark_started(in_recovery);
    let listener = TcpListener::bind(inner.config.listen).await?;
    let addr = listener.local_addr()?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let semaphore = Arc::new(Semaphore::new(inner.config.max_connections.max(1)));
    let task = tokio::spawn(async move {
        accept_loop(listener, inner, semaphore, shutdown_rx).await;
        Ok(())
    });
    Ok(ServerHandle {
        addr,
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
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

struct ServerInner {
    engine: Arc<Engine>,
    config: PgConfig,
    manager: Arc<ConnectionManager>,
    startup: StartupKind,
    /// Resolved operator directory for server-side COPY files. `None`
    /// when `--copy-dir` was not supplied.
    copy_dir: Option<copy_file::CopyDir>,
    /// Failed-authentication backoff (M-4), keyed by source IP
    /// (hard) and username (soft).
    auth_throttle: Arc<crate::auth_throttle::AuthThrottle>,
    /// Shared in-flight declared-frame budget (M-5).
    frame_budget: Arc<FrameMemoryBudget>,
}

enum StartupKind {
    Scram(Arc<SASLAuthStartupHandler<EsuyoParamProvider>>),
    Md5(Arc<Md5PasswordAuthStartupHandler<EsuyoAuthSource, EsuyoParamProvider>>),
    Cleartext(Arc<CleartextPasswordAuthStartupHandler<EsuyoAuthSource, EsuyoParamProvider>>),
    Trust(Arc<TrustStartupHandler>),
}

impl ServerInner {
    fn new(engine: Arc<Engine>, config: PgConfig) -> std::io::Result<Arc<Self>> {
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
            engine,
            config,
            manager,
            startup,
            copy_dir,
            auth_throttle: Arc::new(crate::auth_throttle::AuthThrottle::from_env()),
            frame_budget: Arc::new(FrameMemoryBudget::from_env()),
        }))
    }

    fn replication_state(&self) -> Option<Arc<crate::repl::ReplState>> {
        self.config
            .replication
            .clone()
            .or_else(|| self.engine.replication())
    }

    fn default_setting(&self, name: &str) -> Option<String> {
        match name.to_ascii_lowercase().as_str() {
            "server_version" => Some(SERVER_VERSION.to_string()),
            "server_encoding" | "client_encoding" => Some("UTF8".to_string()),
            "datestyle" => Some("ISO, MDY".to_string()),
            "timezone" => Some("UTC".to_string()),
            "integer_datetimes" => Some("on".to_string()),
            "standard_conforming_strings" => Some("on".to_string()),
            "search_path" => Some("\"$user\", public".to_string()),
            "statement_timeout" => Some(self.config.statement_timeout_ms.to_string()),
            "esuyo_timestamp_precision" => Some("6".to_string()),
            "esuyo_result_memory_limit" => Some(self.config.result_memory_limit_bytes.to_string()),
            "esuyo_query_memory_limit" => Some(self.config.query_memory_limit_bytes.to_string()),
            // `is_superuser` has no server-wide default: SHOW and
            // SHOW ALL answer it from the session identity.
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

    fn all_setting_names(&self) -> Vec<&'static str> {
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
            "is_superuser",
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

fn invalid_input(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, msg.to_string())
}

#[derive(Clone)]
struct EsuyoParamProvider {
    listen_port: u16,
    replication: Option<Arc<crate::repl::ReplState>>,
    engine: Option<Arc<Engine>>,
}

impl Debug for EsuyoParamProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EsuyoParamProvider")
            .field("listen_port", &self.listen_port)
            .finish()
    }
}

/// The real (manager-registered) connection handle, kept under our
/// own extension type so the query handlers can arm cancellation
/// watchers on it. See [`install_cancel_routing`].
struct CancelHandle(Arc<ConnectionHandle>);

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
fn install_cancel_routing<C>(client: &C)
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

struct EsuyoAuthSource {
    user: String,
    password: Option<String>,
    mode: AuthMode,
    engine: Option<Arc<Engine>>,
    /// Per-server secret (generated once at startup) keying the
    /// stable per-user SCRAM salts (M2-1): known and unknown users
    /// alike get the same salt on every connection for the life of
    /// this server process, so salt equality across connections
    /// cannot distinguish them. It is not derived from the password,
    /// so a disclosed salt enables no faster offline password check
    /// than an ordinary SCRAM transcript already does.
    scram_salt_secret: Vec<u8>,
}

impl EsuyoAuthSource {
    /// Catalog role row for `user` (not the virtual bootstrap row).
    fn catalog_role(&self, user: &str) -> Option<crate::sql::roles::RoleDef> {
        let engine = self.engine.as_ref()?;
        engine.roles_snapshot().roles.get(user).cloned()
    }

    /// Mock SCRAM credentials (stable salt + fake password) for a
    /// user with no usable verifier: unknown, NOLOGIN, expired or
    /// passwordless roles all take this path so the exchange is
    /// indistinguishable from a wrong password (M-3/M2-1 + roles).
    fn mock_scram_secret(&self, presented_user: &str) -> ScramSecret {
        let password = self.password.clone().unwrap_or_default();
        let secret = if password.is_empty() {
            "esuyo-scram-mock-server-secret".to_string()
        } else {
            password.clone()
        };
        let (_, fake) = mock_scram_credentials(&secret, presented_user);
        let salt = stable_scram_salt(
            &self.scram_salt_secret,
            b"esuyo-scram-mock-salt:v1:",
            presented_user,
        );
        ScramSecret::SaltedPassword {
            salted_password: gen_salted_password(
                std::str::from_utf8(&fake).unwrap_or_default(),
                &salt,
                SCRAM_ITERATIONS,
            ),
            salt,
        }
    }
}

impl Debug for EsuyoAuthSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EsuyoAuthSource")
            .field("user", &self.user)
            .field("mode", &self.mode)
            .field("password", &"<redacted>")
            .finish()
    }
}

fn random_bytes(n: usize) -> PgWireResult<Vec<u8>> {
    // OS RNG; fail closed (auth salts must never be predictable).
    crate::rng::fill_vec(n).map_err(|e| PgWireError::ApiError(Box::new(e)))
}

/// Deterministic mock credentials for an unknown user (M-3):
/// PostgreSQL answers SCRAM for a nonexistent role exactly as for a
/// real one - a salt derived deterministically from the username
/// (keyed by a server-side secret) and a stored key derived from a
/// fake password - so the message sequence *and* the PBKDF2 work are
/// indistinguishable from a wrong password for a real user. Only the
/// final proof check differs, which is the same `28P01` either way.
fn mock_scram_credentials(server_secret: &str, user: &str) -> (Vec<u8>, Vec<u8>) {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac =
        HmacSha256::new_from_slice(server_secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(b"esuyo-scram-mock-salt:v1:");
    mac.update(user.as_bytes());
    let mut salt = mac.finalize().into_bytes().to_vec();
    salt.truncate(16);
    let mut mac =
        HmacSha256::new_from_slice(server_secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(b"esuyo-scram-mock-password:v1:");
    mac.update(user.as_bytes());
    let fake_password = hex_lower(&mac.finalize().into_bytes());
    (salt, fake_password.into_bytes())
}

/// Stable per-user SCRAM salt (M2-1): HMAC of the username under
/// the per-server `secret`, domain-separated by `domain`, truncated
/// to 16 bytes. The same user gets the same salt on every
/// connection for the life of the server — for the configured user
/// (previously re-randomised per connection, which made it
/// distinguishable from the deterministic mock salt of an unknown
/// user) and for unknown users (PostgreSQL's mock-salt approach).
/// The secret is generated at startup and independent of any
/// password, so the salt itself is no password oracle.
fn stable_scram_salt(secret: &[u8], domain: &[u8], user: &str) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac accepts any key length");
    mac.update(domain);
    mac.update(user.as_bytes());
    let mut salt = mac.finalize().into_bytes().to_vec();
    salt.truncate(16);
    salt
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[async_trait]
impl AuthSource for EsuyoAuthSource {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        let presented_user = login.user().unwrap_or_default().to_string();
        // Multi-user catalog roles authenticate against their stored
        // verifiers (never plaintext). Unknown/NOLOGIN/expired/
        // passwordless roles fall through to the mock-credentials
        // path below, indistinguishable from a wrong password.
        if let Some(def) = self.catalog_role(&presented_user) {
            let engine = self.engine.as_ref().expect("catalog role implies engine");
            if engine.role_can_login(&presented_user) {
                match self.mode {
                    AuthMode::Md5 => {
                        if let Some(hex) = &def.md5_hex {
                            let salt = random_bytes(4)?;
                            return Ok(Password::new(
                                Some(salt.clone()),
                                crate::sql::roles::md5_wire_response(hex, &salt).into_bytes(),
                            ));
                        }
                        // Passwordless: fall through to mock below.
                    }
                    AuthMode::Scram => {
                        // Unused (get_scram_secret is overridden); kept
                        // valid-shape for any fallback caller.
                        let salt = random_bytes(16)?;
                        return Ok(Password::new(Some(salt.clone()), vec![0u8; 32]));
                    }
                    AuthMode::Cleartext | AuthMode::Trust => {
                        return Ok(Password::new(None, Vec::new()));
                    }
                }
            }
        }
        let password = self.password.clone().unwrap_or_default();
        if presented_user != self.user {
            // Unknown user: never refuse early (that leaked existence
            // via the missing SCRAM challenge and ~8x faster replies,
            // M-3). Hand pgwire mock credentials of the same shape so
            // the exchange runs the full course and fails identically.
            return Ok(match self.mode {
                AuthMode::Scram => {
                    let secret = if password.is_empty() {
                        "esuyo-scram-mock-server-secret".to_string()
                    } else {
                        password.clone()
                    };
                    let (_, fake) = mock_scram_credentials(&secret, &presented_user);
                    // M2-1: mock salt stable per presented user under
                    // the same per-server secret as the known user's
                    // salt, so neither equality nor inequality across
                    // connections distinguishes known from unknown.
                    let salt = stable_scram_salt(
                        &self.scram_salt_secret,
                        b"esuyo-scram-mock-salt:v1:",
                        &presented_user,
                    );
                    Password::new(
                        Some(salt.clone()),
                        gen_salted_password(
                            std::str::from_utf8(&fake).unwrap_or_default(),
                            &salt,
                            SCRAM_ITERATIONS,
                        ),
                    )
                }
                AuthMode::Md5 => {
                    let salt = random_bytes(4)?;
                    let (_, fake) = mock_scram_credentials(&password, &presented_user);
                    let fake_str = std::str::from_utf8(&fake).unwrap_or_default();
                    Password::new(
                        Some(salt.clone()),
                        hash_md5_password(&presented_user, fake_str, &salt).into_bytes(),
                    )
                }
                AuthMode::Cleartext => {
                    let (_, fake) = mock_scram_credentials(&password, &presented_user);
                    Password::new(None, fake)
                }
                AuthMode::Trust => {
                    return Err(PgWireError::InvalidPassword(presented_user));
                }
            });
        }
        Ok(match self.mode {
            AuthMode::Scram => {
                // M2-1: stable per-user salt (see
                // `stable_scram_salt`), not re-randomised per
                // connection; roles: SASLprep the configured
                // password before deriving the salted password.
                let salt = stable_scram_salt(
                    &self.scram_salt_secret,
                    b"esuyo-scram-known-salt:v1:",
                    &self.user,
                );
                let password = crate::sql::roles::saslprep_password(&password);
                Password::new(
                    Some(salt.clone()),
                    gen_salted_password(&password, &salt, SCRAM_ITERATIONS),
                )
            }
            AuthMode::Md5 => {
                let salt = random_bytes(4)?;
                Password::new(
                    Some(salt.clone()),
                    hash_md5_password(&self.user, &password, &salt).into_bytes(),
                )
            }
            AuthMode::Cleartext => Password::new(None, password.into_bytes()),
            AuthMode::Trust => Password::new(None, Vec::new()),
        })
    }

    async fn verify_password(
        &self,
        login: &LoginInfo,
        presented_password: &[u8],
    ) -> PgWireResult<Option<()>> {
        let presented_user = login.user().unwrap_or_default().to_string();
        if self.catalog_role(&presented_user).is_some() {
            let engine = self.engine.as_ref().expect("catalog role implies engine");
            if engine.role_can_login(&presented_user)
                && engine.verify_role_cleartext(&presented_user, presented_password)
            {
                return Ok(None);
            }
            return Err(PgWireError::InvalidPassword(presented_user));
        }
        if presented_user == self.user
            && crate::sql::roles::cleartext_password_matches(
                self.password.as_deref().unwrap_or_default(),
                presented_password,
            )
        {
            return Ok(None);
        }
        Err(PgWireError::InvalidPassword(presented_user))
    }

    async fn get_scram_secret(&self, login: &LoginInfo) -> PgWireResult<(ScramSecret, Option<()>)> {
        let presented_user = login.user().unwrap_or_default().to_string();
        if let Some(_def) = self.catalog_role(&presented_user) {
            let engine = self.engine.as_ref().expect("catalog role implies engine");
            if engine.role_can_login(&presented_user) {
                if let Some(parts) = engine.role_scram_parts(&presented_user) {
                    return Ok((
                        ScramSecret::Verifier {
                            salt: parts.salt,
                            iterations: parts.iterations,
                            stored_key: parts.stored_key,
                            server_key: parts.server_key,
                        },
                        None,
                    ));
                }
            }
            // Same failure path for expired/passwordless catalog
            // roles: stable mock salt + fake password (M2-1).
            return Ok((self.mock_scram_secret(&presented_user), None));
        }
        if presented_user == self.user {
            let password = self.password.clone().unwrap_or_default();
            let password = crate::sql::roles::saslprep_password(&password);
            // M2-1: stable per-user salt, not re-randomised.
            let salt = stable_scram_salt(
                &self.scram_salt_secret,
                b"esuyo-scram-known-salt:v1:",
                &self.user,
            );
            return Ok((
                ScramSecret::SaltedPassword {
                    salted_password: gen_salted_password(&password, &salt, SCRAM_ITERATIONS),
                    salt,
                },
                None,
            ));
        }
        // Unknown user: mock credentials (M-3/M2-1), never an early
        // refusal or the recognisable constant dummy verifier.
        Ok((self.mock_scram_secret(&presented_user), None))
    }
}

struct TrustStartupHandler {
    provider: EsuyoParamProvider,
    manager: Arc<ConnectionManager>,
    generator: RandomPidSecretKeyGenerator,
}

#[async_trait]
impl StartupHandler for TrustStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let PgWireFrontendMessage::Startup(ref startup) = message {
            protocol_negotiation(client, startup).await?;
            save_startup_parameters_to_metadata(client, startup);
            let (pid, secret_key) = self.generator.generate(client);
            client.set_pid_and_secret_key(pid, secret_key);
            let (pid, secret_key) = client.pid_and_secret_key();
            let (handle, guard) = self.manager.register(pid, secret_key);
            client
                .session_extensions()
                .insert::<Arc<ConnectionHandle>>(handle);
            client.session_extensions().insert::<ConnectionGuard>(guard);
            finish_authentication(client, &self.provider).await?;
        }
        Ok(())
    }
}

/// Presented username stashed for the auth-throttle bookkeeping
/// across pgwire's per-message startup rounds (M-4). Round 4: the
/// username is only *remembered* at Startup - no slot is reserved
/// and nothing sleeps before the credential check, so a correct
/// password always takes the fast path. The delay is claimed only
/// once the attempt has actually failed (see
/// `AuthThrottle::claim_failure`).
struct AuthAttemptUser(String);

/// Round 6: the connection's `max_connections` permit, stored in the
/// client extensions so the startup handler can release it before
/// parking a verified failure (a parked failure holds no permit).
struct PermitSlot(Arc<std::sync::Mutex<Option<tokio::sync::OwnedSemaphorePermit>>>);

impl PermitSlot {
    fn new(permit: Option<tokio::sync::OwnedSemaphorePermit>) -> Self {
        PermitSlot(Arc::new(std::sync::Mutex::new(permit)))
    }

    fn release(&self) {
        if let Ok(mut g) = self.0.lock() {
            let _ = g.take();
        }
    }
}

/// Marker set when a budget-full verified failure has finished its
/// horizon hold: handle_connection closes the socket without writing
/// any PostgreSQL error frame.
struct SilentAuthDrop;

/// Dispatches startup handling to the concrete handler for the
/// configured auth mode.
struct EnumStartupHandler {
    inner: Arc<ServerInner>,
}

#[async_trait]
impl StartupHandler for EnumStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // Role login gate + per-role CONNECTION LIMIT, checked from
        // the startup packet BEFORE the inner handler runs: after
        // `finish_authentication` has sent AuthenticationOk +
        // ReadyForQuery an error frame arrives too late (the client
        // has already connected). Password modes enforce the login
        // gate in the AuthSource; trust mode has no AuthSource check,
        // so it is enforced here once roles exist.
        let startup_user = match &message {
            PgWireFrontendMessage::Startup(startup) => startup.parameters.get("user").cloned(),
            _ => None,
        };
        if let Some(user) = &startup_user {
            if matches!(self.inner.startup, StartupKind::Trust(_))
                && self.inner.engine.has_roles()
                && !self.inner.engine.role_can_login(user)
            {
                return Err(PgWireError::UserError(Box::new(err_info(
                    "28000",
                    format!("role \"{user}\" does not exist"),
                ))));
            }
            // Atomically reserve a CONNECTION LIMIT slot (R5-4): the
            // session is only counted once `session_state` registers
            // it, which happens after ReadyForQuery is sent — two
            // racing logins could otherwise both pass the check and
            // exceed the limit. The reservation guard transfers the
            // slot to the registered session (see `session_state`)
            // or releases it on auth failure/disconnect.
            if !self.inner.engine.reserve_role_connection(user) {
                return Err(PgWireError::UserError(Box::new(err_info(
                    "53300",
                    "sorry, too many clients already".to_string(),
                ))));
            }
            client
                .session_extensions()
                .insert::<RoleConnReservation>(RoleConnReservation {
                    engine: Arc::clone(&self.inner.engine),
                    user: user.clone(),
                    released: AtomicBool::new(false),
                });
        }
        // M-4: throttle repeated authentication failures. The delay
        // is keyed to the source IP (hard) and the presented username
        // (soft, capped low so an attacker cannot lock the legitimate
        // user out from another address). Trust mode has no password
        // to guess and is exempt.
        //
        // pgwire drives multi-round auth (SCRAM/MD5/cleartext) by
        // calling `on_startup` once per message: the Startup round
        // returns Ok with a challenge sent (state =
        // AuthenticationInProgress), the password round returns the
        // verdict. So: delay only on the Startup round, remember the
        // presented username in session extensions for later rounds,
        // count failures on Err, and count success only once the
        // handler leaves the authentication states.
        let throttle = &self.inner.auth_throttle;
        let throttled = self.inner.config.auth != AuthMode::Trust && throttle.enabled();
        let ip = client.socket_addr().ip();
        let is_startup = matches!(message, PgWireFrontendMessage::Startup(_));
        let presented_user = if is_startup {
            match &message {
                PgWireFrontendMessage::Startup(s) => {
                    s.parameters.get("user").cloned().unwrap_or_default()
                }
                _ => String::new(),
            }
        } else {
            client
                .session_extensions()
                .get::<AuthAttemptUser>()
                .map(|u| u.0.clone())
                .unwrap_or_default()
        };
        // Round 4: remember the presented username for the later
        // (password) rounds, but do NOT reserve/sleep here - that
        // pre-auth queue is what locked legitimate same-IP logins
        // behind an attacker's burst (B3 regression). The
        // credential check runs immediately; only a verified
        // failure below claims a (capped, staggered) delay before
        // its error is sent, and a correct password never waits.
        if throttled && is_startup {
            client
                .session_extensions()
                .insert::<AuthAttemptUser>(AuthAttemptUser(presented_user.clone()));
        }
        let result = match &self.inner.startup {
            StartupKind::Scram(h) => h.on_startup(client, message).await,
            StartupKind::Md5(h) => h.on_startup(client, message).await,
            StartupKind::Cleartext(h) => h.on_startup(client, message).await,
            StartupKind::Trust(h) => h.on_startup(client, message).await,
        };
        if throttled {
            match &result {
                Ok(()) => {
                    if !matches!(
                        client.state(),
                        pgwire::api::PgWireConnectionState::AwaitingStartup
                            | pgwire::api::PgWireConnectionState::AuthenticationInProgress
                    ) {
                        throttle.record_success(ip, &presented_user);
                    }
                }
                Err(_) => {
                    // The attempt actually failed: park its answer
                    // until the GCRA/backoff slot. The max_connections
                    // permit is released first so parked failures can
                    // never exhaust the connection pool, and the parked
                    // budget is tracked separately by the throttle.
                    match throttle.claim_failure(ip, &presented_user) {
                        crate::auth_throttle::FailureDecision::Delayed(wait, permit) => {
                            if !wait.is_zero() {
                                if let Some(slot) = client.session_extensions().get::<PermitSlot>()
                                {
                                    slot.release();
                                }
                                if let Some(res) =
                                    client.session_extensions().get::<RoleConnReservation>()
                                {
                                    res.release();
                                }
                                tokio::time::sleep(wait).await;
                            }
                            drop(permit);
                        }
                        crate::auth_throttle::FailureDecision::DropAfter(wait) => {
                            if let Some(slot) = client.session_extensions().get::<PermitSlot>() {
                                slot.release();
                            }
                            if let Some(res) =
                                client.session_extensions().get::<RoleConnReservation>()
                            {
                                res.release();
                            }
                            tokio::time::sleep(wait).await;
                            client
                                .session_extensions()
                                .insert::<SilentAuthDrop>(SilentAuthDrop);
                            return Err(PgWireError::ApiError(Box::new(std::io::Error::other(
                                "parked authentication drop",
                            ))));
                        }
                    }
                }
            }
        }
        result?;
        if matches!(
            client.state(),
            pgwire::api::PgWireConnectionState::ReadyForQuery
        ) {
            // Create the session state now so the role identity is
            // registered (and counted) for the connection's lifetime.
            let _ = session_state(&*client, &self.inner.engine);
            // Register only once ReadyForQuery: with SCRAM the wire
            // pid is assigned only after the SASL exchange, so
            // registering in an earlier auth round would give
            // pg_stat_activity a pid-0 row. `handle_sql`
            // also registers lazily on the first statement.
            register_pg_session(client);
        }
        Ok(())
    }
}

/// Extension slot that keeps a backend's `pg_stat_activity` RAII guard
/// alive for exactly as long as the pgwire connection. The field is
/// intentionally never read: dropping it is the whole point.
#[allow(dead_code)]
struct PgSessionRegistration(crate::sql::sessions::SessionGuard);

/// RAII CONNECTION LIMIT reservation for one in-flight login (R5-4):
/// taken at startup before authentication, released exactly once —
/// either when `session_state` registers the real session (the slot
/// transfers to the session count) or when the connection's
/// extensions are dropped (auth failure / disconnect). Dropping the
/// guard is the release path; `release` is idempotent.
struct RoleConnReservation {
    engine: Arc<Engine>,
    user: String,
    released: AtomicBool,
}

impl RoleConnReservation {
    fn release(&self) {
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
fn register_pg_session<C>(client: &C)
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
    let user = metadata
        .get(pgwire::api::METADATA_USER)
        .cloned()
        .unwrap_or_else(|| "esuyo".to_string());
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

/// A named SQL cursor declared with `DECLARE ... CURSOR FOR <query>`.
/// The query is retained verbatim; each FETCH re-executes it under a bounded
/// LIMIT/OFFSET window so the full result is never materialised at once.
#[derive(Clone)]
struct CursorState {
    query: String,
    hold: bool,
    /// Next row ordinal to fetch (0-based).
    pos: usize,
    /// Parameters bound by the DECLARE (extended protocol); FETCH reuses them.
    params: Option<(Vec<Value>, Vec<Option<u32>>)>,
}

/// FETCH/MOVE direction and count. Scroll-back forms are rejected with
/// SQLSTATE 0A000 (feature not supported) instead of being silently
/// misinterpreted as forward motion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FetchAmount {
    Next,
    Count(usize),
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FetchDir {
    Forward,
    /// PRIOR / FIRST / LAST / BACKWARD / RELATIVE / ABSOLUTE.
    Scroll,
}

#[derive(Default)]
struct SessionState {
    /// Named cursors declared in this session. Non-HOLD cursors are dropped
    /// at COMMIT/ROLLBACK; all are dropped when the session ends (Drop).
    cursors: HashMap<String, CursorState>,
    /// Names of every statement successfully `Parse`d on this
    /// connection (the unnamed/default name included). The pgwire
    /// portal store exposes no "clear all statements" operation, so
    /// `DISCARD ALL` / `DEALLOCATE ALL` remove statements by name
    /// from this set (#167). Entries for statements since replaced,
    /// Closed or Deallocated are harmless stale names.
    prepared_names: std::collections::HashSet<String>,
    /// Unique per-connection sequence session (0 is reserved for embedded
    /// callers that have no pgwire session). Also keys the engine's
    /// explicit-transaction staging buffer for this connection.
    seq_session_id: u64,
    /// Authenticated role name for this connection (session identity
    /// registered with the engine at session-state creation).
    auth_user: String,
    /// Engine back-reference for the `Drop` rollback below: a
    /// connection that disappears mid-block must discard its staged
    /// rows (they were never landed, so this is a pure buffer drop).
    engine: Option<Arc<Engine>>,
    params: HashMap<String, String>,
    /// `params` snapshot taken at BEGIN: PostgreSQL `SET` is
    /// transactional, so ROLLBACK (including COMMIT of a failed
    /// block) restores it. Cleared on COMMIT.
    tx_params_snapshot: Option<HashMap<String, String>>,
    /// Per-savepoint `params` snapshots (name, snapshot), in
    /// SAVEPOINT order; ROLLBACK TO restores the named one.
    savepoint_params: Vec<(String, HashMap<String, String>)>,
    /// Parameter names set with `SET LOCAL` in the current
    /// transaction block: reverted at COMMIT and ROLLBACK alike
    /// (review N21).
    tx_local_params: Vec<String>,
    /// Value each SET LOCAL name reverts to at COMMIT: the value in
    /// effect just before the first SET LOCAL, retargeted by any
    /// later plain SET in the same block. Kept
    /// separate from the BEGIN snapshot so ROLLBACK still restores
    /// the untouched BEGIN values wholesale.
    tx_local_saved: Vec<(String, Option<String>)>,
    wrote_in_tx: bool,
    copy_in: Option<CopyInState>,
    /// Deferred executemany INSERT parameter sets (Phase 7b
    /// coalescing, extended protocol only; see `on_execute`).
    deferred: Option<DeferredExecutes>,
    /// BindCompletes suppressed for binds whose Execute will be
    /// deferred (sent interleaved at flush time to preserve the
    /// exact wire order BindComplete/CommandComplete pairs).
    deferred_binds: usize,
    /// BindCompletes already sent by a flush that ran between Bind
    /// and Execute (e.g. an intervening Describe): credited to the
    /// next deferred batch so its flush does not re-send them.
    deferred_binds_credit: usize,
    /// A deferred batch errored: remaining executes of this
    /// pipeline are consumed silently until Sync (PostgreSQL
    /// pipeline error semantics).
    skip_until_sync: bool,
    /// Sequence number assigned to the next deferred execute in
    /// this sync cycle (reset at Sync / simple Query). Describe
    /// markers and batch `first_seq` s are expressed in it.
    deferred_execute_seq: usize,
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
    deferred_no_data: std::collections::VecDeque<usize>,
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
    deferred_parse_complete_after: std::collections::VecDeque<usize>,
    /// Last `(sql, param_count) -> eligible` memo for
    /// `deferred_sql_eligible_cached` (pipelined clients re-check
    /// the same named statement per row; the parse is not free).
    elig_cache: Option<(String, usize, bool)>,
    /// When the in-flight COPY FROM started, for the metrics
    /// registry's COPY latency accounting at CopyDone.
    copy_started_at: Option<std::time::Instant>,
    /// Shared cancel watcher arming the active COPY IN's token
    /// (current-token registration cleared at CopyDone/CopyFail).
    copy_shared: Option<Arc<CancelShared>>,
    /// True once the first extended-protocol message of the current
    /// Sync cycle pumped pending NOTIFYs (review N4: pending
    /// notifications precede the cycle's first response, while
    /// mid-cycle pumps stay suppressed).
    ext_notify_pumped: bool,
}

struct DeferredExecutes {
    sql: String,
    param_oids: Vec<Option<u32>>,
    sets: Vec<Vec<Value>>,
    /// Leading sets whose BindComplete was already sent (by a
    /// flush-before-store of a previous batch); flush must not
    /// re-send BindComplete for them.
    binds_sent: usize,
    /// `deferred_execute_seq` of `sets[0]` (see `SessionState`).
    first_seq: usize,
    /// When the batch was created (first execute queued). The
    /// flush arms its token with the remaining statement-timeout
    /// budget so queueing time counts against the deadline.
    queued_at: std::time::Instant,
}

/// Env-gated (`ESUYO_WIRE_LOG=1`) frontend-message trace for
/// diagnosing client pipeline shapes (Phase 7d Bug #16). Off by
/// default; stderr only.
fn wire_log_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_WIRE_LOG").is_some())
}

fn wire_log(msg: std::fmt::Arguments<'_>) {
    if wire_log_enabled() {
        eprintln!("[wire] {msg}");
    }
}

fn lock_session(state: &std::sync::Mutex<SessionState>) -> std::sync::MutexGuard<'_, SessionState> {
    match state.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// End-of-transaction parameter handling: with `restore`, session
/// params revert to the BEGIN snapshot (PostgreSQL transactional
/// `SET`); otherwise the snapshot is dropped and the in-block
/// values stand. Savepoint snapshots never survive the block.
fn end_tx_params(session: &std::sync::Mutex<SessionState>, restore: bool) {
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

fn session_state<C>(client: &C, engine: &Arc<Engine>) -> Arc<std::sync::Mutex<SessionState>>
where
    C: ClientInfo,
{
    let state = client.session_extensions().get_or_insert_with(|| {
        let mut state = SessionState::default();
        state.seq_session_id = NEXT_SEQUENCE_SESSION.fetch_add(1, Ordering::Relaxed);
        state.engine = Some(Arc::clone(engine));
        let user = client
            .metadata()
            .get(pgwire::api::METADATA_USER)
            .cloned()
            .unwrap_or_else(|| engine.bootstrap_user());
        state.auth_user = user.clone();
        engine.register_role_session(state.seq_session_id, &user);
        // Startup timezone/styles: seed from the
        // startup packet metadata saved at connect time.
        let metadata = client.metadata().clone();
        seed_params_from_startup(&metadata, &mut state.params);
        // #318: ALTER ROLE ... SET idle-timeout defaults seed at
        // login, under any startup-packet value for the same name.
        for guc in [
            "idle_in_transaction_session_timeout",
            "idle_session_timeout",
        ] {
            if !state.params.contains_key(guc) {
                if let Some(v) = engine.role_guc_get(&user, guc) {
                    state.params.insert(guc.to_string(), v);
                }
            }
        }
        // #345: startup/role-seeded idle-timeout values land in the
        // same canonical store as SET; an unparseable seeded value
        // is dropped (the server default applies).
        for guc in IDLE_TIMEOUT_GUCS {
            if let Some(v) = state.params.get(guc).cloned() {
                match engine.canonical_idle_timeout_value(&v) {
                    Ok(c) => {
                        state.params.insert(guc.to_string(), c);
                    }
                    Err(_) => {
                        state.params.remove(guc);
                    }
                }
            }
        }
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
enum SessionCmd {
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

fn strip_leading_comments(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(pos) => &rest[(pos + 1).min(rest.len())..],
                None => "",
            };
        } else if trimmed.starts_with("/*") {
            let bytes = trimmed.as_bytes();
            let mut depth = 0usize;
            let mut i = 0usize;
            let mut end = trimmed.len();
            while i + 1 < bytes.len() {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        end = i;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            sql = &trimmed[end.min(trimmed.len())..];
        } else {
            return trimmed;
        }
    }
}

fn first_word(s: &str) -> (String, &str) {
    let mut end = 0usize;
    for (i, ch) in s.char_indices() {
        if ch.is_ascii_alphabetic() || ch == '_' {
            end = i + ch.len_utf8();
        } else {
            break;
        }
    }
    (s[..end].to_ascii_uppercase(), &s[end..])
}

fn next_token(s: &str) -> (String, &str) {
    let trimmed = s.trim_start();
    let mut end = 0usize;
    for (i, ch) in trimmed.char_indices() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '.' {
            end = i + ch.len_utf8();
        } else {
            break;
        }
    }
    (trimmed[..end].to_string(), &trimmed[end..])
}

/// A savepoint name token: a plain identifier, or a double-quoted
/// identifier (case preserved; the engine normalises folding).
fn savepoint_name_token(s: &str) -> String {
    let t = s.trim_start();
    if let Some(rest) = t.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.chars();
        while let Some(c) = chars.next() {
            if c == '"' {
                if chars.clone().next() == Some('"') {
                    chars.next();
                    out.push('"');
                } else {
                    break;
                }
            } else {
                out.push(c);
            }
        }
        format!("\"{out}\"")
    } else {
        let (name, _) = next_token(t);
        name.trim_end_matches(';').to_string()
    }
}

/// Parse a `LISTEN`/`NOTIFY` channel identifier at the head of
/// `rest`: a double-quoted identifier (case preserved, `""`
/// unescaped) or an unquoted one (folded to lowercase, as
/// PostgreSQL folds identifiers). Returns the channel and the
/// unconsumed remainder.
fn parse_channel_token(rest: &str) -> Option<(String, &str)> {
    let t = rest.trim_start();
    if let Some(quoted) = t.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = quoted.char_indices();
        while let Some((i, c)) = chars.next() {
            if c == '"' {
                if quoted[i + 1..].starts_with('"') {
                    out.push('"');
                    // skip the escaped quote on the next iteration
                    let _ = chars.next();
                } else {
                    return Some((out, &quoted[(i + 1).min(quoted.len())..]));
                }
            } else {
                out.push(c);
            }
        }
        None
    } else {
        let mut end = 0usize;
        for (i, ch) in t.char_indices() {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '$' {
                end = i + ch.len_utf8();
            } else {
                break;
            }
        }
        if end == 0 {
            return None;
        }
        Some((t[..end].to_ascii_lowercase(), &t[end..]))
    }
}

fn parse_channel_ident(rest: &str) -> Option<String> {
    let (ch, after) = parse_channel_token(rest)?;
    let tail = after.trim().trim_end_matches(';').trim();
    if tail.is_empty() && !ch.is_empty() {
        Some(ch)
    } else {
        None
    }
}

/// Parse a string literal at the head of `rest`: `'...'`
/// (`''` escape), `E'...'` (backslash escapes) or a
/// dollar-quoted `$tag$...$tag$` literal.
fn parse_string_literal(rest: &str) -> Option<(String, &str)> {
    let t = rest.trim_start();
    if let Some(dollar) = t.strip_prefix('$') {
        let close = dollar.find('$')?;
        let tag = &dollar[..close];
        if tag.len() > 63 || !tag.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return None;
        }
        let marker = format!("${tag}$");
        let body_start = t.len() - dollar.len() + close + 1;
        let body = &t[body_start..];
        let end = body.find(&marker)?;
        return Some((body[..end].to_string(), &body[end + marker.len()..]));
    }
    let (bytes, escape) = if let Some(e) = t.strip_prefix("E'").or_else(|| t.strip_prefix("e'")) {
        (e.as_bytes(), true)
    } else {
        let q = t.strip_prefix('\'')?;
        (q.as_bytes(), false)
    };
    let mut out = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if escape && b == b'\\' && i + 1 < bytes.len() {
            let n = bytes[i + 1] as char;
            match n {
                'n' => out.push('\n'),
                't' => out.push('\t'),
                'r' => out.push('\r'),
                'b' => out.push('\u{0008}'),
                'f' => out.push('\u{000C}'),
                other => out.push(other),
            }
            i += 2;
        } else if b == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                out.push('\'');
                i += 2;
            } else {
                let s = std::str::from_utf8(bytes).ok()?;
                return Some((out, &s[(i + 1).min(s.len())..]));
            }
        } else {
            // Copy one UTF-8 scalar (input is &str, so decode by char).
            let s = &t[t.len() - bytes.len()..];
            let ch_len = s[i..].chars().next().map_or(1, char::len_utf8);
            out.push_str(&s[i..i + ch_len]);
            i += ch_len;
        }
    }
    None
}

/// Parse `NOTIFY <channel> [, '<payload>']`.
fn parse_notify(rest: &str) -> Option<(String, String)> {
    let (channel, after) = parse_channel_token(rest)?;
    if channel.is_empty() {
        return None;
    }
    let t = after.trim_start();
    if let Some(payload_part) = t.strip_prefix(',') {
        let (payload, tail) = parse_string_literal(payload_part)?;
        let tail = tail.trim().trim_end_matches(';').trim();
        if tail.is_empty() {
            Some((channel, payload))
        } else {
            None
        }
    } else {
        let tail = t.trim_end_matches(';').trim();
        if tail.is_empty() {
            Some((channel, String::new()))
        } else {
            None
        }
    }
}

fn unquote_value(raw: &str) -> String {
    let value = raw.trim().trim_end_matches(';').trim();
    if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
        value[1..value.len() - 1].replace("''", "'")
    } else {
        value.to_string()
    }
}

fn parse_set(rest: &str) -> Vec<(String, String)> {
    let mut s = rest;
    for _ in 0..2 {
        let (word, after) = first_word(s.trim_start());
        if word == "LOCAL" || word == "SESSION" {
            s = after;
        } else {
            break;
        }
    }
    let (name, after_name) = next_token(s);
    if name.is_empty() {
        return Vec::new();
    }
    let mut value_part = after_name.trim_start();
    if let Some(stripped) = value_part.strip_prefix('=') {
        value_part = stripped;
    } else {
        let (word, after) = first_word(value_part);
        if word == "TO" {
            value_part = after;
        }
    }
    vec![(name.to_ascii_lowercase(), unquote_value(value_part))]
}

/// Parse `DECLARE <name> [WITH HOLD] CURSOR [WITH HOLD] FOR <select>`.
fn parse_declare(rest: &str) -> Option<(String, String, bool)> {
    let t = rest.trim();
    let upper = t.to_ascii_uppercase();
    let hold = upper.contains("WITH HOLD");
    let for_pos = upper.find(" FOR ")?;
    let head = t[..for_pos].trim();
    let query = t[for_pos + 5..].trim().trim_end_matches(';').trim();
    if query.is_empty() {
        return None;
    }
    let head_up = head.to_ascii_uppercase();
    let cursor_pos = head_up.find("CURSOR")?;
    let mut name_part = head[..cursor_pos].trim();
    // `DECLARE <name> WITH HOLD CURSOR ...` puts WITH HOLD between the name
    // and CURSOR; strip it so the cursor is registered under its real name.
    if let Some(pos) = name_part.to_ascii_uppercase().find("WITH HOLD") {
        name_part = name_part[..pos].trim();
    }
    let name = if let Some(r) = name_part.strip_prefix('"') {
        r.trim_end_matches('"').to_string()
    } else {
        name_part.to_string()
    };
    if name.is_empty() {
        return None;
    }
    Some((name, query.to_string(), hold))
}

/// Parse `FETCH`/`MOVE` tails: optional direction, optional count, optional
/// FROM/IN, then the cursor name. Scroll forms are flagged for a 0A000 error.
/// Cursor name token: a plain identifier or a double-quoted identifier
/// (with doubled-quote escapes), matching how `parse_declare` stores it.
fn cursor_name_token(s: &str) -> String {
    let t = s.trim_start();
    if let Some(rest) = t.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.chars();
        while let Some(c) = chars.next() {
            if c == '"' {
                if chars.clone().next() == Some('"') {
                    chars.next();
                    out.push('"');
                } else {
                    break;
                }
            } else {
                out.push(c);
            }
        }
        out
    } else {
        let (name, _) = next_token(t);
        name.trim_end_matches(';').to_string()
    }
}

fn parse_fetch_move(rest: &str) -> (String, FetchAmount, FetchDir) {
    let mut t = rest.trim().trim_end_matches(';').trim();
    let mut dir = FetchDir::Forward;
    let mut amount = FetchAmount::Next;
    loop {
        let (w, after) = next_token(t);
        if w.is_empty() {
            break;
        }
        match w.to_ascii_uppercase().as_str() {
            "FORWARD" => dir = FetchDir::Forward,
            "NEXT" => amount = FetchAmount::Next,
            "ALL" => amount = FetchAmount::All,
            "PRIOR" | "LAST" | "FIRST" | "BACKWARD" | "RELATIVE" | "ABSOLUTE" => {
                dir = FetchDir::Scroll
            }
            "FROM" | "IN" => {
                t = after;
                break;
            }
            _ => {
                if w.chars().all(|c| c.is_ascii_digit()) {
                    amount = FetchAmount::Count(w.parse::<usize>().unwrap_or(1));
                } else {
                    break; // the cursor name
                }
            }
        }
        t = after.trim_start();
    }
    (cursor_name_token(t), amount, dir)
}

/// Parse `LOCK [TABLE] <t>[, <t>...] [IN <mode> MODE] [NOWAIT]` (the
/// text after the LOCK keyword) into normalised table names (schema
/// prefix stripped, lowercased, unquoted) and the uppercased lock
/// mode (PostgreSQL's default is ACCESS EXCLUSIVE).
fn parse_lock_table(rest: &str) -> (Vec<String>, String) {
    let mut s = rest.trim().trim_end_matches(';').trim();
    if s.len() > 5 && s[..5].eq_ignore_ascii_case("TABLE") {
        s = s[5..].trim_start();
    }
    let upper = s.to_ascii_uppercase();
    let (tables_part, mode_part) = match upper.find(" IN ") {
        Some(i) => (&s[..i], &s[i + 4..]),
        None => (s, ""),
    };
    let mut mode = mode_part
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_ascii_uppercase();
    if let Some(i) = mode.find("NOWAIT") {
        mode = mode[..i].trim().to_string();
    }
    if mode.ends_with(" MODE") {
        mode = mode[..mode.len() - 5].trim().to_string();
    }
    if mode.is_empty() {
        mode = "ACCESS EXCLUSIVE".to_string();
    }
    let mode: String = mode.split_whitespace().collect::<Vec<_>>().join(" ");
    let tables = tables_part
        .split(',')
        .map(|t| {
            let t = t.trim().trim_matches('"').trim_end_matches(';').trim();
            let t = t.rsplit('.').next().unwrap_or(t);
            t.trim_matches('"').to_ascii_lowercase()
        })
        .filter(|t| !t.is_empty())
        .collect();
    (tables, mode)
}

fn classify(sql: &str) -> SessionCmd {
    let s = strip_leading_comments(sql);
    let (word, rest) = first_word(s);
    match word.as_str() {
        "SET" => {
            // `SET ROLE`, `SET [SESSION|LOCAL] ROLE`,
            // `SET SESSION AUTHORIZATION`: engine-owned identity.
            {
                let (w1, a1) = first_word(rest.trim_start());
                let (w1, a1) = if w1 == "SESSION" || w1 == "LOCAL" {
                    first_word(a1.trim_start())
                } else {
                    (w1, a1)
                };
                if w1 == "ROLE" {
                    return SessionCmd::RoleSet(sql.to_string());
                }
                if w1 == "SESSION" {
                    let (w2, _) = first_word(a1.trim_start());
                    if w2 == "AUTHORIZATION" {
                        return SessionCmd::RoleSet(sql.to_string());
                    }
                }
                if w1 == "AUTHORIZATION" {
                    return SessionCmd::RoleSet(sql.to_string());
                }
            }
            // `SET TRANSACTION ISOLATION LEVEL <level>` and
            // `SET SESSION CHARACTERISTICS AS TRANSACTION
            // ISOLATION LEVEL <level>` (pgjdbc's
            // setTransactionIsolation): remember the level under
            // `transaction_isolation` so SHOW reports it back.
            let upper = rest.to_ascii_uppercase();
            // `SET [SESSION|LOCAL] TIME ZONE 'zone'` is the long form
            // of `SET timezone = 'zone'`.
            {
                let (w1, a1) = first_word(rest.trim_start());
                let set_local = w1 == "LOCAL";
                let (w1, a1) = if w1 == "SESSION" || w1 == "LOCAL" {
                    first_word(a1.trim_start())
                } else {
                    (w1, a1)
                };
                // H3: `SET TIER POLICY ...` is an engine-level tiering
                // statement, not a PostgreSQL GUC — forward it to the
                // engine (which handles it before the general parser).
                if w1 == "TIER" {
                    return SessionCmd::Other;
                }
                if w1 == "TIME" {
                    let (w2, a2) = first_word(a1.trim_start());
                    if w2 == "ZONE" {
                        let mut v = a2.trim_start();
                        if let Some(stripped) = v.strip_prefix('=') {
                            v = stripped.trim_start();
                        } else {
                            let (wt, at) = first_word(v);
                            if wt == "TO" {
                                v = at.trim_start();
                            }
                        }
                        let value = if v.eq_ignore_ascii_case("default") {
                            "UTC".to_string()
                        } else {
                            unquote_value(v)
                        };
                        let pairs = vec![("timezone".to_string(), value)];
                        return if set_local {
                            SessionCmd::SetLocal(pairs)
                        } else {
                            SessionCmd::Set(pairs)
                        };
                    }
                }
            }
            if let Some(pos) = upper.find("ISOLATION LEVEL") {
                let level = rest[pos + "ISOLATION LEVEL".len()..]
                    .trim()
                    .trim_end_matches(';')
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_ascii_lowercase();
                if !level.is_empty() {
                    return SessionCmd::Set(vec![("transaction_isolation".to_string(), level)]);
                }
            }
            let (w0, _) = first_word(rest.trim_start());
            if w0 == "LOCAL" {
                SessionCmd::SetLocal(parse_set(rest))
            } else {
                SessionCmd::Set(parse_set(rest))
            }
        }
        "RESET" => {
            let mut r = rest.trim_start();
            for _ in 0..2 {
                let (w, after) = first_word(r);
                if w == "LOCAL" || w == "SESSION" {
                    r = after.trim_start();
                } else {
                    break;
                }
            }
            let (name, after_name) = next_token(r);
            if name.eq_ignore_ascii_case("TIME") {
                let (w2, _) = next_token(after_name);
                if w2.eq_ignore_ascii_case("ZONE") {
                    return SessionCmd::Reset(Some("timezone".to_string()));
                }
            }
            if name.eq_ignore_ascii_case("ALL") || name.is_empty() {
                SessionCmd::Reset(None)
            } else if name.eq_ignore_ascii_case("ROLE")
                || name.eq_ignore_ascii_case("AUTHORIZATION")
            {
                // RESET ROLE / RESET SESSION AUTHORIZATION: engine-owned.
                SessionCmd::RoleSet(sql.to_string())
            } else {
                SessionCmd::Reset(Some(name.to_ascii_lowercase()))
            }
        }
        "SHOW" => {
            let (name, _) = next_token(rest);
            // H3: `SHOW TIERS` is an engine-level tiering statement,
            // not an unknown GUC.
            if name.eq_ignore_ascii_case("TIERS") {
                return SessionCmd::Other;
            }
            // `SHOW TRANSACTION ISOLATION LEVEL` (pgjdbc's
            // getTransactionIsolation) is PG's long form of
            // `SHOW transaction_isolation`.
            if name.eq_ignore_ascii_case("TRANSACTION")
                && rest.to_ascii_uppercase().contains("ISOLATION")
            {
                return SessionCmd::Show("transaction_isolation".to_string());
            }
            // `SHOW TIME ZONE` is the long form of `SHOW timezone`.
            if name.eq_ignore_ascii_case("TIME") {
                let (_, after_name) = next_token(rest);
                let (w2, _) = next_token(after_name);
                if w2.eq_ignore_ascii_case("ZONE") {
                    return SessionCmd::Show("timezone".to_string());
                }
            }
            if name.eq_ignore_ascii_case("ALL") || name.is_empty() {
                SessionCmd::ShowAll
            } else {
                SessionCmd::Show(name.to_ascii_lowercase())
            }
        }
        "BEGIN" => SessionCmd::Begin,
        "LOCK" => {
            let (tables, mode) = parse_lock_table(rest);
            SessionCmd::LockTable { tables, mode }
        }
        "START" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "TRANSACTION" {
                SessionCmd::Begin
            } else {
                SessionCmd::Other
            }
        }
        "COMMIT" | "END" => SessionCmd::Commit,
        "ROLLBACK" => {
            let (w2, after) = first_word(rest.trim_start());
            if w2 == "TO" {
                // `ROLLBACK TO [SAVEPOINT] <name>`
                let mut r = after.trim_start();
                let (w3, after3) = first_word(r);
                if w3 == "SAVEPOINT" {
                    r = after3.trim_start();
                }
                SessionCmd::RollbackToSavepoint(savepoint_name_token(r))
            } else {
                SessionCmd::Rollback
            }
        }
        "SAVEPOINT" => SessionCmd::Savepoint(savepoint_name_token(rest)),
        "RELEASE" => {
            // `RELEASE [SAVEPOINT] <name>`
            let mut r = rest.trim_start();
            let (w2, after) = first_word(r);
            if w2 == "SAVEPOINT" {
                r = after.trim_start();
            }
            SessionCmd::ReleaseSavepoint(savepoint_name_token(r))
        }
        "DISCARD" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "ALL" {
                SessionCmd::DiscardAll
            } else if matches!(w2.as_str(), "TEMP" | "PLANS" | "SEQUENCES") {
                SessionCmd::DiscardOther(match w2.as_str() {
                    "TEMP" => "TEMP",
                    "PLANS" => "PLANS",
                    _ => "SEQUENCES",
                })
            } else {
                SessionCmd::Unsupported("DISCARD".to_string())
            }
        }
        "DEALLOCATE" => {
            let mut r = rest.trim_start();
            let (w2, after) = first_word(r);
            if w2 == "PREPARE" {
                r = after;
            }
            let (name, _) = next_token(r);
            if name.eq_ignore_ascii_case("ALL") || name.is_empty() {
                SessionCmd::Deallocate(None)
            } else {
                SessionCmd::Deallocate(Some(name.trim_matches('"').to_string()))
            }
        }
        "LISTEN" => match parse_channel_ident(rest) {
            Some(ch) => SessionCmd::Listen(ch),
            None => SessionCmd::ListenBad("syntax error in LISTEN".to_string()),
        },
        "UNLISTEN" => {
            let t = rest.trim().trim_end_matches(';').trim();
            if t.is_empty() || t == "*" {
                SessionCmd::Unlisten(None)
            } else {
                match parse_channel_ident(rest) {
                    Some(ch) => SessionCmd::Unlisten(Some(ch)),
                    None => SessionCmd::ListenBad("syntax error in UNLISTEN".to_string()),
                }
            }
        }
        "NOTIFY" => match parse_notify(rest) {
            Some((channel, payload)) => SessionCmd::Notify { channel, payload },
            None => SessionCmd::ListenBad("syntax error in NOTIFY".to_string()),
        },
        "COPY" => match copy::parse_copy_spec(s) {
            Ok(spec) => match spec.direction {
                CopyDirection::In => SessionCmd::CopyIn(spec),
                CopyDirection::Out => SessionCmd::CopyOut(spec),
            },
            Err(e) => SessionCmd::CopyBad(e.code, e.message),
        },
        "DECLARE" => match parse_declare(rest) {
            Some((name, query, hold)) => SessionCmd::Declare { name, query, hold },
            None => SessionCmd::Unsupported("DECLARE".to_string()),
        },
        "FETCH" => {
            let (name, amount, dir) = parse_fetch_move(rest);
            SessionCmd::Fetch { name, amount, dir }
        }
        "MOVE" => {
            // Storage-tier statements (`MOVE PARTITION ... TO TIER ...`,
            // `MOVE PARTITIONS OLDER THAN ...`) are an esuyo extension
            // handled by the engine, not cursor moves: route them to
            // the normal path (a cursor literally named `partition`
            // consequently cannot be moved/fetched by that name).
            let (w2, _) = first_word(rest.trim_start());
            if w2.eq_ignore_ascii_case("PARTITION") || w2.eq_ignore_ascii_case("PARTITIONS") {
                SessionCmd::Other
            } else {
                let (name, amount, dir) = parse_fetch_move(rest);
                SessionCmd::Move { name, amount, dir }
            }
        }
        "CLOSE" => {
            let (name, _) = next_token(rest);
            SessionCmd::Close(name.trim_matches('"').to_string())
        }
        _ => SessionCmd::Other,
    }
}

/// Split a simple-query string on top-level semicolons, respecting
/// single/double quotes, line and (nested) block comments, and
/// dollar-quoted strings.
fn split_top_level(sql: &str) -> Vec<String> {
    #[derive(PartialEq)]
    enum State {
        Normal,
        Single,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    let bytes = sql.as_bytes();
    let mut state = State::Normal;
    let mut pieces = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match &state {
            State::Normal => {
                let b = bytes[i];
                if b == b'\'' {
                    state = State::Single;
                    i += 1;
                } else if b == b'"' {
                    state = State::Double;
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    state = State::LineComment;
                    i += 2;
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(1);
                    i += 2;
                } else if b == b'$' {
                    if let Some(tag_len) = dollar_tag_len(bytes, i) {
                        state = State::Dollar(bytes[i..i + tag_len].to_vec());
                        i += tag_len;
                    } else {
                        i += 1;
                    }
                } else if b == b';' {
                    let piece = sql[start..i].trim();
                    if sql_has_content(piece) {
                        pieces.push(piece.to_string());
                    }
                    i += 1;
                    start = i;
                } else {
                    i += 1;
                }
            }
            State::Single => {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::Double => {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::LineComment => {
                if bytes[i] == b'\n' {
                    state = State::Normal;
                }
                i += 1;
            }
            State::BlockComment(depth) => {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(depth + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    let next = depth.saturating_sub(1);
                    state = if next == 0 {
                        State::Normal
                    } else {
                        State::BlockComment(next)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            State::Dollar(tag) => {
                if bytes[i..].starts_with(tag.as_slice()) {
                    i += tag.len();
                    state = State::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    let piece = sql[start..].trim();
    if sql_has_content(piece) {
        pieces.push(piece.to_string());
    }
    pieces
}

/// True when `sql` has at least one byte outside whitespace and
/// comments. A comment-only tail (`SELECT 1; -- note`) is not a
/// statement: PostgreSQL executes just the first statement instead
/// of failing with "expected exactly one SQL statement".
fn sql_has_content(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => i += 1,
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            _ => return true,
        }
    }
    false
}

fn dollar_tag_len(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    if bytes.get(i) == Some(&b'$') {
        return Some(2);
    }
    if !matches!(bytes.get(i), Some(b) if b.is_ascii_alphabetic() || *b == b'_') {
        return None;
    }
    while let Some(b) = bytes.get(i) {
        if b.is_ascii_alphanumeric() || *b == b'_' {
            i += 1;
        } else {
            break;
        }
    }
    if bytes.get(i) == Some(&b'$') {
        Some(i + 1 - start)
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

fn err_info(code: &str, message: String) -> ErrorInfo {
    ErrorInfo::new(SEVERITY_ERROR.to_string(), code.to_string(), message)
}

fn map_engine_error(e: &EngineError) -> ErrorInfo {
    let code = match e {
        EngineError::Parse(_) => "42601",
        // PostgreSQL raises 54001 (statement_too_complex) with the
        // message "stack depth limit exceeded" for over-deep input.
        EngineError::StackDepthExceeded(_) => "54001",
        EngineError::TableNotFound(_) => "42P01",
        EngineError::UnknownColumn(_) => "42703",
        EngineError::TableExists(_) => "42P07",
        EngineError::DivisionByZero => "22012",
        EngineError::Overflow(msg)
            if msg.contains("timestamp out of range") || msg.contains("date out of range") =>
        {
            "22008"
        }
        EngineError::FloatDomain(msg) if msg.starts_with("cannot take logarithm") => "2201E",
        EngineError::FloatDomain(_) => "2201F",
        EngineError::Overflow(_) => "22003",
        // PostgreSQL reports an invalid `date_trunc` unit as
        // `invalid_parameter_value` (22023), not feature-not-supported.
        EngineError::Unsupported(msg) if msg.starts_with("date_trunc unit") => "22023",
        EngineError::Unsupported(_) => "0A000",
        EngineError::UndefinedFunction(_) => "42883",
        // A rejected temporal cast from pg_cast is `cannot_coerce`
        // (42846), not a generic datatype mismatch (42804).
        EngineError::TypeError(msg)
            if msg.starts_with("cannot cast type ")
                || (msg.starts_with("cannot cast ")
                    && (msg.contains(" to interval")
                        || msg.starts_with("cannot cast interval to"))) =>
        {
            "42846"
        }
        // PostgreSQL raises these impossible-frame-ordering errors as
        // `windowing_error` (42P20), not a generic datatype mismatch.
        EngineError::TypeError(msg)
            if msg.starts_with("frame starting from following row")
                || msg.starts_with("frame starting from current row")
                || msg.starts_with("frame ending at preceding row")
                || msg.starts_with("cannot copy window") =>
        {
            "42P20"
        }
        // Scalar subquery cardinality violation (PostgreSQL 21000).
        EngineError::TypeError(msg) if msg.contains("more than one row returned by a subquery") => {
            "21000"
        }
        // Tier layout statements refused inside an explicit
        // transaction (25001 active_sql_transaction).
        EngineError::TypeError(msg) if msg.starts_with("tier layout statement") => "25001",
        // ON CONFLICT DO UPDATE affecting one row twice (21000).
        EngineError::TypeError(msg)
            if msg == "ON CONFLICT DO UPDATE command cannot affect row a second time" =>
        {
            "21000"
        }
        EngineError::TypeError(msg)
            if msg.starts_with("invalid input syntax for type json")
                || (msg.starts_with("invalid ") && msg.contains(" literal:")) =>
        {
            // PostgreSQL reports malformed json/jsonb input, and malformed
            // literal/parameter input phrased by the engine as
            // "invalid long literal:...", as 22P02
            // (invalid_text_representation), not a generic type error
            // (review round 2: deferred INSERT decode must match PG).
            "22P02"
        }
        // PostgreSQL classifies malformed input literals by target
        // type: datetime-family types (date/timestamp/time/interval)
        // are 22007 (invalid_datetime_format); every other type is
        // 22P02 (invalid_text_representation). Verified against a
        // PostgreSQL 18 oracle. Out-of-range strings for integer
        // types never reach here (they are `Overflow` -> 22003).
        EngineError::TypeError(msg) if msg.starts_with("invalid input syntax for type ") => {
            let ty = msg
                .strip_prefix("invalid input syntax for type ")
                .unwrap_or_default();
            if ty.starts_with("date")
                || ty.starts_with("timestamp")
                || ty.starts_with("time")
                || ty.starts_with("interval")
            {
                "22007"
            } else {
                "22P02"
            }
        }
        // PostgreSQL: a well-formed datetime literal whose field
        // values are impossible (month 13, hour 25,...) is 22008
        // (datetime_field_overflow), as is a value outside the
        // representable timestamp range.
        EngineError::TypeError(msg)
            if msg.starts_with("date/time field value out of range")
                || msg.starts_with("timestamp out of range")
                || msg.starts_with("date out of range") =>
        {
            "22008"
        }
        EngineError::TypeError(msg) if msg.starts_with("invalid timestamp literal") => {
            // PostgreSQL reports malformed timestamp literals as
            // 22007 (invalid_datetime_format).
            "22007"
        }
        // PostgreSQL: `cannot cast type X to Y` is 42846
        // (cannot_coerce); float domain errors are 2201E/2201F.
        EngineError::TypeError(msg) if msg.starts_with("cannot cast") => "42846",
        EngineError::TypeError(msg) if msg.starts_with("cannot take logarithm") => "2201E",
        EngineError::TypeError(msg) if msg.starts_with("cannot take square root") => "2201F",
        EngineError::TypeError(msg) => {
            if msg.starts_with("timestamp out of range")
                || msg.contains("date field value out of range")
                || msg.contains("time field value out of range")
            {
                // PostgreSQL datetime_field_overflow / datetime_value_out_of_range.
                "22008"
            } else if msg.contains("overflow") {
                "22003"
            } else if msg.contains("division by zero") {
                "22012"
            } else if msg.contains("time zone") && msg.contains("not recognized") {
                // PostgreSQL: unknown time zone name (22023).
                "22023"
            } else if msg.contains("step size must not be zero") {
                // PostgreSQL: invalid_parameter_value for a
                // generate_series step of zero (F7).
                "22023"
            } else if msg.contains("ntile argument") || msg.contains("nth_value argument") {
                // PostgreSQL: invalid_parameter_value for a
                // non-positive ntile/nth_value argument.
                "22023"
            } else {
                "42804"
            }
        }
        EngineError::InvalidDate(_) => "22007",
        EngineError::InvalidName(_) | EngineError::InvalidColumnType(_) => "22023",
        EngineError::ReadOnlyReplica(_) => "25006",
        EngineError::NotLeader(_) => "25006",
        EngineError::Cancelled(_) => "57014",
        EngineError::OutcomeUnknown(_) => "40001",
        EngineError::SchemaChanged(_) => "40001",
        EngineError::LogGap(_) => "55000",
        EngineError::ResultTooLarge(_) => "53200",
        EngineError::InvalidSavepoint(_) => "3B001",
        EngineError::PayloadTooLong => "54000",
        EngineError::LockNotAvailable(_) => "55P03",
        EngineError::DeadlockDetected(_) => "40P01",
        EngineError::InExplicitTransaction(_) => "25001",
        EngineError::NoActiveTransaction(_) => "25P01",
        // Schema-change / atomic-COPY mappings (design §6).
        EngineError::DuplicateColumn(_) => "42701",
        EngineError::DependentColumn(_) => "2BP01",
        EngineError::DependentObjects(_) => "2BP01",
        EngineError::MatViewNotPopulated(_) => "55000",
        EngineError::WrongObjectType(_) => "42809",
        EngineError::ActiveTransaction(_) => "25001",
        EngineError::NotNull(_) => "23502",
        EngineError::UniqueViolation(_) => "23505",
        EngineError::CheckViolation(_) => "23514",
        EngineError::FkViolation(_) => "23503",
        EngineError::GeneratedColumn(_) => "428C9",
        EngineError::UndefinedObject(_) => "42704",
        EngineError::DuplicateObject(_) => "42710",
        EngineError::InvalidObjectDefinition(_) => "42P17",
        EngineError::GroupingError(_) => "42803",
        EngineError::InvalidRecursion(_) => "42P19",
        EngineError::InvalidTablesampleArgument(_) => "2202H",
        EngineError::InvalidColumnReference(_) => "42P10",
        EngineError::ConflictTargetMismatch(_) => "42P10",
        EngineError::PkIndexLimit(_) => "53400",
        EngineError::InvalidGrantOperation(_) => "0LP01",
        EngineError::InvalidParameterValue(_) => "22023",
        EngineError::ParameterCannotBeChanged(_) => "55P02",
        EngineError::PermissionDenied(_) => "42501",
        EngineError::UndefinedRole(_) => "42704",
        EngineError::SeqUndefined(_) | EngineError::LastvalUndefined => "55000",
        EngineError::PartitionClosed(_) => "55000",
        EngineError::SchemaMismatch(_) => "55000",
        EngineError::TierUnavailable(_) => "58030",
        // A NUL byte in a SYMBOL/VARCHAR/TEXT value is rejected by the
        // symbol dictionary (the PostgreSQL character-type rule): that
        // is bad input data, not an engine fault. Only the
        // dictionary-capacity case is internal.
        EngineError::InvalidSymbol(msg) if msg.contains("dictionary exceeds") => "XX000",
        EngineError::InvalidSymbol(_) => "22023",
        // PostgreSQL's errcode_for_file_access() maps both ENOSPC
        // (StorageFull) and EDQUOT (QuotaExceeded) to 53100 disk_full.
        EngineError::Io(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
            ) =>
        {
            "53100"
        }
        // F3 (durability audit): corrupt on-disk data files are
        // data_corrupted (XX001), a corrupt replication log is
        // XX002 — both distinct from the generic internal XX000 so
        // operators can tell media corruption from engine bugs.
        EngineError::CorruptColumnFile(_) => "XX001",
        EngineError::CorruptLog(_) => "XX002",
        _ => "XX000",
    };
    err_info(code, e.to_string())
}

// ---------------------------------------------------------------------------
// Type codecs
// ---------------------------------------------------------------------------

/// PostgreSQL `TIME` (1083), `TIMESTAMPTZ` (1184) and `INTERVAL`
/// (1186) wire types (postgres-types consts).
const TYPE_TIME: Type = Type::TIME;
const TYPE_TIMESTAMPTZ: Type = Type::TIMESTAMPTZ;
const TYPE_INTERVAL: Type = Type::INTERVAL;

fn pg_type_of(ty: SqlType) -> Type {
    match ty {
        SqlType::Bool => Type::BOOL,
        SqlType::Short => Type::INT2,
        SqlType::Int => Type::INT4,
        SqlType::Long => Type::INT8,
        SqlType::Real => Type::FLOAT4,
        SqlType::Float => Type::FLOAT8,
        SqlType::Symbol => Type::VARCHAR,
        // Plain text results (string literals, `lower`/`upper`/
        // `concat`/`to_char`/...) are PostgreSQL `text` (OID 25),
        // unlike dictionary-encoded symbol columns (varchar).
        SqlType::Text => Type::TEXT,
        SqlType::Timestamp => Type::TIMESTAMP,
        SqlType::Date => Type::DATE,
        SqlType::Time => TYPE_TIME,
        SqlType::TimestampTz => TYPE_TIMESTAMPTZ,
        SqlType::Interval => TYPE_INTERVAL,
        SqlType::Numeric(_) => Type::NUMERIC,
        SqlType::Uuid => Type::UUID,
        SqlType::Json => Type::JSON,
        SqlType::Jsonb => Type::JSONB,
        SqlType::Array(oid) => Type::from_oid(oid).unwrap_or(Type::TEXT_ARRAY),
        SqlType::TypedText(oid, _) => Type::from_oid(oid).unwrap_or(Type::VARCHAR),
        SqlType::Null => Type::UNKNOWN,
    }
}

/// PG `pg_type.typlen` for the type (negative = variable-width),
/// reported in RowDescription.
fn pg_type_size(ty: SqlType) -> i16 {
    match ty {
        SqlType::Bool => 1,
        SqlType::Short => 2,
        SqlType::Int => 4,
        SqlType::Long => 8,
        SqlType::Real => 4,
        SqlType::Float => 8,
        SqlType::Symbol | SqlType::Text | SqlType::Null | SqlType::Numeric(_) => -1,
        SqlType::Timestamp => 8,
        SqlType::Date => 4,
        SqlType::Time => 8,
        SqlType::TimestampTz => 8,
        SqlType::Interval => 16,
        SqlType::Uuid => 16,
        SqlType::Json | SqlType::Jsonb | SqlType::Array(_) => -1,
        SqlType::TypedText(oid, _) => {
            if oid == 19 {
                64
            } else if oid == 22 || oid == 30 {
                -2
            } else {
                -1
            }
        }
    }
}

fn field_format(format: Option<&Format>, idx: usize) -> FieldFormat {
    match format {
        Some(f) => {
            if f.is_binary(idx) {
                FieldFormat::Binary
            } else {
                FieldFormat::Text
            }
        }
        None => FieldFormat::Text,
    }
}

/// PostgreSQL element OID for an array type OID this engine models
/// (`1007` -> 23 for `_int4`, ...); `None` for non-encodable arrays.
/// Union of the catalog map (`_bpchar`/`_name`/`_oid`/
/// `_json`) and main's binary-array encoder map. `jsonb[]` (3807),
/// the vector array types (1006/1013) and `_inet` stay out: their
/// binary layout is not the text-leaf encoding below.
fn pg_array_elem_oid(array_oid: u32) -> Option<u32> {
    Some(match array_oid {
        1000 => 16,        // _bool
        1002 => 18,        // _char
        1003 => 19,        // _name
        1005 => 21,        // _int2
        1007 => 23,        // _int4
        1009 => 25,        // _text
        1014 => 1042,      // _bpchar
        1015 => 1043,      // _varchar
        1016 | 1020 => 20, // _int8 (1020 is the legacy alias)
        1021 => 700,       // _float4
        1022 => 701,       // _float8
        1028 => 26,        // _oid
        1115 => 1114,      // _timestamp
        1182 => 1082,      // _date
        1183 => 1083,      // _time
        1185 => 1184,      // _timestamptz
        1187 => 1186,      // _interval
        1231 => 1700,      // _numeric
        2951 => 2950,      // _uuid
        199 => 114,        // _json
        _ => return None,
    })
}

/// Element-OID map for the older text-value binary encoder
/// (`encode_binary_text_value`): covers the types that
/// encoder's `encode_binary_elem` understands, including ones the
/// nested array encoder refuses (so they fail cleanly to NULL
/// instead of emitting malformed bytes).
fn array_elem_oid(array_oid: u32) -> Option<u32> {
    Some(match array_oid {
        1000 => 16,
        1005 => 21,
        1007 => 23,
        1016 => 20,
        1021 => 700,
        1022 => 701,
        1009 => 25,
        1014 => 1042,
        1015 => 1043,
        1003 => 19,
        1002 => 18,
        1028 => 26,
        1006 => 22,
        1013 => 30,
        2951 => 2950,
        199 => 114,
        3807 => 3802,
        1231 => 1700,
        1182 => 1082,
        1183 => 1083,
        1115 => 1114,
        1185 => 1184,
        1187 => 1186,
        1270 => 1266,
        1041 => 869,
        2210 => 2205,
        _ => return None,
    })
}

/// Whether this engine can produce the real PostgreSQL binary wire
/// encoding for arrays of this type (element types with a text ->
/// binary element encoder below). `jsonb[]` (3807) is excluded: its
/// binary form is PostgreSQL's internal jsonb representation.
fn array_binary_encodable(array_oid: u32) -> bool {
    pg_array_elem_oid(array_oid).is_some()
}

/// Encode one array element's text leaf in the element type's binary
/// format (the bytes after the per-element length prefix).
fn put_pg_binary_array_elem(
    buf: &mut BytesMut,
    array_oid: u32,
    leaf: &str,
    zone: &crate::sql::tz::Zone,
) {
    match array_oid {
        1000 => buf.put_u8(u8::from(
            leaf.eq_ignore_ascii_case("t") || leaf.eq_ignore_ascii_case("true"),
        )),
        1005 => buf.put_i16(leaf.parse::<i64>().unwrap_or(0) as i16),
        1007 => buf.put_i32(leaf.parse::<i64>().unwrap_or(0) as i32),
        1016 | 1020 => buf.put_i64(leaf.parse::<i64>().unwrap_or(0)),
        1021 => buf.put_f32(leaf.parse::<f32>().unwrap_or(0.0)),
        1022 => buf.put_f64(leaf.parse::<f64>().unwrap_or(0.0)),
        1009 | 1015 | 1014 | 1003 | 1002 | 199 => buf.put_slice(leaf.as_bytes()),
        1028 => buf.put_u32(leaf.parse::<u32>().unwrap_or(0)),
        1115 => {
            let us = crate::sql::value::parse_timestamp_ns(leaf)
                .map(|ns| ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US))
                .unwrap_or(0);
            buf.put_i64(us);
        }
        1182 => {
            let days = crate::sql::value::parse_date_ns(leaf)
                .map(crate::sql::value::date_to_pg_days)
                .unwrap_or(0);
            buf.put_i32(days);
        }
        1183 => {
            let us = crate::sql::value::parse_time_ns(leaf)
                .map(|ns| ns.div_euclid(1_000))
                .unwrap_or(0);
            buf.put_i64(us);
        }
        1185 => {
            let us = crate::sql::value::parse_timestamptz_ns(leaf, zone.clone())
                .map(|ns| ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US))
                .unwrap_or(0);
            buf.put_i64(us);
        }
        1187 => {
            let (us, days, months) = match crate::sql::tz::parse_interval_full(leaf) {
                Some(v) => (v.ns.div_euclid(1_000), v.days as i32, v.months as i32),
                None => (0, 0, 0),
            };
            buf.put_i64(us);
            buf.put_i32(days);
            buf.put_i32(months);
        }
        1231 => {
            if let Ok(d) = crate::decimal::Decimal::parse(leaf) {
                buf.put_slice(&d.to_pg_binary());
            }
        }
        2951 => match crate::uuid::Uuid::parse(leaf) {
            Ok(u) => buf.put_slice(u.as_bytes()),
            Err(_) => buf.put_slice(&[0u8; 16]),
        },
        _ => buf.put_slice(leaf.as_bytes()),
    }
}

/// Encode a PostgreSQL array-literal text value in the binary array
/// wire format: dimension count, has-nulls flag, element type OID,
/// per-dimension size and lower bound (1), then per element a length
/// prefix (`-1` for NULL) and the element's binary representation.
/// Falls back to the raw text bytes for unparseable input (defensive;
/// the engine only ever stores canonical array-literal text here).
fn put_pg_binary_array(
    buf: &mut BytesMut,
    array_oid: u32,
    text: &str,
    zone: &crate::sql::tz::Zone,
) {
    let Some(elem_oid) = pg_array_elem_oid(array_oid) else {
        buf.put_slice(text.as_bytes());
        return;
    };
    let Some(node) = crate::sql::array_value::parse_nested(text) else {
        buf.put_slice(text.as_bytes());
        return;
    };
    let shape = crate::sql::array_value::uniform_shape(&node).unwrap_or_default();
    let leaves = crate::sql::array_value::leaves(&node);
    if shape.is_empty() || shape.as_slice() == [0] {
        buf.put_i32(0); // ndims
        buf.put_i32(0); // has-nulls
        buf.put_i32(elem_oid as i32);
        return;
    }
    buf.put_i32(shape.len() as i32);
    buf.put_i32(i32::from(leaves.iter().any(|l| l.is_none())));
    buf.put_i32(elem_oid as i32);
    for dim in &shape {
        buf.put_i32(*dim as i32);
        buf.put_i32(1); // lower bound
    }
    for leaf in leaves {
        match leaf {
            None => buf.put_i32(-1),
            Some(s) => {
                let mut elem = BytesMut::new();
                put_pg_binary_array_elem(&mut elem, array_oid, &s, zone);
                buf.put_i32(elem.len() as i32);
                buf.put_slice(&elem);
            }
        }
    }
}

/// Binary format policy: `jsonb` honours a
/// binary request with the PostgreSQL version byte (1) followed by
/// the JSON text (`encode_binary_text_value`), which asyncpg's
/// binary jsonb decoder accepts. Arrays of encodable element types
/// honour the client's requested format with the real binary array
/// encoding (`put_pg_binary_array`, H6); `json`'s binary
/// representation is its raw text bytes, so it is safe to leave as
/// binary. Vector types (`int2vector`/`oidvector`) stay text.
fn field_format_for_type(ty: SqlType, format: Option<&Format>, idx: usize) -> FieldFormat {
    match ty {
        // Vectors keep their historical text representation.
        SqlType::TypedText(oid, _) if oid == 22 || oid == 30 => FieldFormat::Text,
        // jsonb honours a binary request: the encoder emits the
        // PostgreSQL version byte (1) followed by the JSON text
        // which asyncpg/psycopg binary loaders accept.
        SqlType::Jsonb => field_format(format, idx),
        SqlType::Array(oid) if array_binary_encodable(oid) => field_format(format, idx),
        SqlType::Array(_) => FieldFormat::Text,
        _ => field_format(format, idx),
    }
}

/// Format for a D7 catalog OID override. OIDs with a real binary encoder in
/// `encode_field` honour the client's requested format so binary-only clients
/// (asyncpg) can decode them; the rest stay text (their binary layout is not
/// produced by the engine).
fn d7_field_format(oid: u32, format: Option<&Format>, idx: usize) -> FieldFormat {
    if crate::sql::pg_catalog_schema::wire_oid_binary_safe(oid) {
        field_format(format, idx)
    } else {
        FieldFormat::Text
    }
}

fn fields_from_result_set(rs: &ResultSet, format: Option<&Format>) -> Vec<FieldInfo> {
    rs.columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            // `typlen` is the PG fixed width reported in
            // RowDescription (negative = variable-width).
            let declared = rs.column_types.get(i).copied().unwrap_or(SqlType::Null);
            // D7: a catalog view definition can carry a per-column wire
            // OID override through `ResultSet::column_oids`. OIDs with a
            // real binary encoder honour the client's requested format;
            // the rest (vectors/arrays/inet) stay text-only.
            if let Some(Some(oid)) = rs.column_oids.get(i) {
                let ty = Type::from_oid(*oid).unwrap_or(Type::TEXT);
                return FieldInfo::new(
                    rs.column_names
                        .get(i)
                        .cloned()
                        .unwrap_or_else(|| format!("column{i}")),
                    None,
                    None,
                    ty,
                    d7_field_format(*oid, format, i),
                )
                .with_type_size(-1)
                .with_type_modifier(-1);
            }
            let (ty, typlen) = match declared {
                // JSON and array results are stored in Text columns, but the
                // declared logical type carries the wire OID (114/3802/array)
                // so psycopg and other drivers decode them natively. Without
                // this override they would silently report VARCHAR.
                SqlType::Json => (Type::JSON, -1),
                SqlType::Jsonb => (Type::JSONB, -1),
                SqlType::Array(oid) => (Type::from_oid(oid).unwrap_or(Type::TEXT_ARRAY), -1),
                SqlType::TypedText(oid, _) => (
                    Type::from_oid(oid).unwrap_or(Type::VARCHAR),
                    if oid == 19 {
                        64
                    } else if oid == 22 || oid == 30 {
                        -2
                    } else {
                        -1
                    },
                ),
                // Plain text results are PG `text` (25), not varchar.
                SqlType::Text => (Type::TEXT, -1),
                _ => match col {
                    crate::ResultColumn::Bool(_) => (Type::BOOL, 1),
                    crate::ResultColumn::Short(_) => (Type::INT2, 2),
                    crate::ResultColumn::Int(_) => (Type::INT4, 4),
                    crate::ResultColumn::Long(_) => (Type::INT8, 8),
                    crate::ResultColumn::Real(_) => (Type::FLOAT4, 4),
                    crate::ResultColumn::Float(_) => (Type::FLOAT8, 8),
                    crate::ResultColumn::Numeric(_) => (Type::NUMERIC, -1),
                    crate::ResultColumn::Text(_) => (Type::VARCHAR, -1),
                    crate::ResultColumn::Symbol { .. } => (Type::VARCHAR, -1),
                    crate::ResultColumn::Timestamp(_) => (Type::TIMESTAMP, 8),
                    crate::ResultColumn::Date(_) => (Type::DATE, 4),
                    crate::ResultColumn::Time(_) => (TYPE_TIME, 8),
                    crate::ResultColumn::TimestampTz(_) => (TYPE_TIMESTAMPTZ, 8),
                    crate::ResultColumn::Interval(_) => (TYPE_INTERVAL, 16),
                    crate::ResultColumn::Uuid(_) => (Type::UUID, 16),
                },
            };
            let name = rs
                .column_names
                .get(i)
                .cloned()
                .unwrap_or_else(|| format!("column{i}"));
            let typmod = match rs.column_types.get(i) {
                Some(&SqlType::Numeric(tm)) => tm,
                Some(&SqlType::TypedText(_, tm)) => tm,
                _ => -1,
            };
            FieldInfo::new(
                name,
                None,
                None,
                ty,
                field_format_for_type(declared, format, i),
            )
            .with_type_size(typlen)
            .with_type_modifier(typmod)
        })
        .collect()
}

/// Rows encoded per batch by [`RowBatchStream`]: large enough to
/// amortise rayon task overhead, small enough that the batch copy is
/// a bounded (~hundreds of KiB for typical rows) slice of the result,
/// never proportional to the total row count.
const ROW_BATCH_ROWS: usize = 4096;
/// Below this many remaining rows in a batch, encode sequentially
/// (rayon task overhead would dominate).
const ROW_BATCH_PARALLEL_MIN: usize = 1024;
/// Framed write-buffer backpressure boundary pushed out from
/// tokio-util's 8 KiB default: a row is ~100 bytes, so 8 KiB meant a
/// socket write roughly every 85 rows. Terminal flushes (ReadyForQuery,
/// PortalSuspended, Flush/Sync) still push everything out immediately.
const WRITE_BACKPRESSURE_BYTES: usize = 128 * 1024;

/// `fmt::Write` adapter over a `BytesMut` so std's float `Display`
/// (the exact algorithm `format_float`/`Value::to_text` used via
/// `format!`) can write straight into the row buffer with no
/// intermediate `String` allocation. Byte-identical by construction:
/// same formatter, different destination.
struct BytesMutWriter<'a>(&'a mut BytesMut);

impl std::fmt::Write for BytesMutWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.put_slice(s.as_bytes());
        Ok(())
    }
}

/// Append `v` in decimal, no allocation. Byte-identical to
/// `i64::to_string()` (including `i64::MIN` via `unsigned_abs`).
fn put_i64_text(buf: &mut BytesMut, v: i64) {
    let mut tmp = [0u8; 20];
    let mut pos = tmp.len();
    let mut u = v.unsigned_abs();
    loop {
        pos -= 1;
        tmp[pos] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    if v < 0 {
        buf.put_u8(b'-');
    }
    buf.put_slice(&tmp[pos..]);
}

/// Append `d` in PostgreSQL numeric text form, no allocation on
/// the common path (round 2, #312 speed: `sum(BIGINT)` under
/// FILL(LINEAR) encodes scale-0 `Small` decimals per output cell).
/// Byte-identical to `d.to_display_string()`; shapes outside the
/// fast path fall back to it.
fn put_numeric_text(buf: &mut BytesMut, d: &crate::Decimal) {
    use crate::Decimal;
    if let Decimal::Small {
        coeff,
        scale,
        dscale,
    } = d
    {
        let dsc = i64::from(*dscale).max(0);
        let scale = i64::from(*scale);
        if scale <= dsc && dsc <= 38 && scale >= -38 {
            let mag = coeff.unsigned_abs();
            if mag == 0 {
                buf.put_u8(b'0');
                if dsc > 0 {
                    buf.put_u8(b'.');
                    for _ in 0..dsc {
                        buf.put_u8(b'0');
                    }
                }
                return;
            }
            let mut tmp = [0u8; 20];
            let mut pos = tmp.len();
            let mut u = mag;
            loop {
                pos -= 1;
                tmp[pos] = b'0' + (u % 10) as u8;
                u /= 10;
                if u == 0 {
                    break;
                }
            }
            let digits = &tmp[pos..];
            let pad = (dsc - scale) as usize;
            let int_len = digits.len() as i64 - scale;
            if *coeff < 0 {
                buf.put_u8(b'-');
            }
            if int_len <= 0 {
                buf.put_u8(b'0');
            } else if (int_len as usize) <= digits.len() {
                buf.put_slice(&digits[..int_len as usize]);
            } else {
                buf.put_slice(digits);
                for _ in 0..(int_len as usize - digits.len()) {
                    buf.put_u8(b'0');
                }
            }
            if dsc > 0 {
                buf.put_u8(b'.');
                if int_len < 0 {
                    for _ in 0..(-int_len) {
                        buf.put_u8(b'0');
                    }
                    buf.put_slice(digits);
                } else if (int_len as usize) < digits.len() {
                    buf.put_slice(&digits[int_len as usize..]);
                }
                for _ in 0..pad {
                    buf.put_u8(b'0');
                }
            }
            return;
        }
    }
    buf.put_slice(d.to_display_string().as_bytes());
}

/// Append `v` zero-padded to at least `width` digits (the semantics
/// of `{:0width$}` for the non-negative values timestamps produce).
fn put_padded_u64(buf: &mut BytesMut, v: u64, width: usize) {
    let mut tmp = [0u8; 20];
    let mut pos = tmp.len();
    let mut u = v;
    loop {
        pos -= 1;
        tmp[pos] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    let digits = tmp.len() - pos;
    for _ in digits..width {
        buf.put_u8(b'0');
    }
    buf.put_slice(&tmp[pos..]);
}

/// Append a year with `{:04}` semantics: zero-padded to total width
/// 4, sign included for negative years (`-1` -> `-001`).
fn put_year(buf: &mut BytesMut, year: i64) {
    if year >= 0 {
        put_padded_u64(buf, year as u64, 4);
    } else {
        buf.put_u8(b'-');
        put_padded_u64(buf, year.unsigned_abs(), 3);
    }
}

thread_local! {
    /// One-entry civil-date cache for the pg text encoder, keyed by
    /// exact day count. Time-series results are overwhelmingly
    /// timestamp-ordered, so consecutive rows usually share a day and
    /// skip `civil_from_days`' division chain entirely. A miss
    /// recomputes the pure function, so results are identical.
    static PG_CIVIL_CACHE: std::cell::Cell<(bool, i64, i64, u32, u32)> =
        const { std::cell::Cell::new((false, 0, 0, 0, 0)) };
}

fn civil_from_days_pg(days: i64) -> (i64, u32, u32) {
    if let Some(v) = PG_CIVIL_CACHE.with(|c| {
        let (valid, d, y, m, dd) = c.get();
        if valid && d == days {
            Some((y, m, dd))
        } else {
            None
        }
    }) {
        return v;
    }
    let v = crate::sql::value::civil_from_days(days);
    PG_CIVIL_CACHE.with(|c| c.set((true, days, v.0, v.1, v.2)));
    v
}

/// Append a timestamp in the text protocol form, PostgreSQL-style:
/// up to 6 fractional digits by default with trailing zeros trimmed
/// (fraction omitted when zero), or up to 9 digits (trailing zeros
/// still trimmed) when the session opted into
/// `SET esuyo_timestamp_precision = 9`. Same euclid split and civil
/// conversion as `format_timestamp_ns_precision`, digits written
/// directly. Binary results never call this function.
fn put_timestamp_text(buf: &mut BytesMut, ns: i64, digits: usize) {
    let days = ns.div_euclid(crate::sql::value::NS_PER_DAY);
    let rem = ns.rem_euclid(crate::sql::value::NS_PER_DAY);
    let (year, month, day) = civil_from_days_pg(days);
    let secs = rem / 1_000_000_000;
    let sub_ns = rem % 1_000_000_000;
    put_year(buf, year);
    buf.put_u8(b'-');
    put_padded_u64(buf, u64::from(month), 2);
    buf.put_u8(b'-');
    put_padded_u64(buf, u64::from(day), 2);
    buf.put_u8(b' ');
    put_padded_u64(buf, (secs / 3600) as u64, 2);
    buf.put_u8(b':');
    put_padded_u64(buf, ((secs % 3600) / 60) as u64, 2);
    buf.put_u8(b':');
    put_padded_u64(buf, (secs % 60) as u64, 2);
    if digits > 0 {
        let take = digits.min(9);
        let mut frac = [b'0'; 9];
        let mut v = sub_ns as u64;
        for i in (0..9).rev() {
            frac[i] = b'0' + (v % 10) as u8;
            v /= 10;
        }
        let mut end = take;
        while end > 0 && frac[end - 1] == b'0' {
            end -= 1;
        }
        if end > 0 {
            buf.put_u8(b'.');
            buf.put_slice(&frac[..end]);
        }
    }
}

/// Append a finite-or-infinite float exactly like
/// `crate::sql::value::format_float`: infinities use PG spelling,
/// finite values go through std `Display` (identical bytes to
/// `format!("{v}")`, written into `buf` instead of a fresh `String`).
/// NaN renders as `NaN` here to match `format_float`; callers that
/// follow `Value::to_text` semantics treat NaN as NULL before
/// calling (see `encode_field` / `encode_field_from_column`).
fn put_f64_text(buf: &mut BytesMut, v: f64) {
    // Single source of truth: PostgreSQL float8 text rendering
    // (scientific thresholds, `NaN`/`Infinity` spellings, `-0` -> `0`).
    let _ = crate::sql::value::write_float(v, &mut BytesMutWriter(buf));
}

/// Initial per-row buffer capacity: 4 bytes of length prefix plus a
/// format-appropriate allowance per column. One allocation per row
/// instead of the BytesMut::new() growth sequence; overshooting a
/// little is cheaper than reallocating mid-row.
fn row_capacity_hint(fields: &[FieldInfo]) -> usize {
    fields
        .iter()
        .map(|f| {
            4 + if f.format() == FieldFormat::Binary {
                match f.datatype().oid() {
                    // BOOL, INT8, FLOAT8, TIMESTAMP (all fixed width)
                    16 => 1,
                    20 | 701 | 1114 => 8,
                    1082 => 4, // DATE: signed 32-bit days
                    _ => 16,
                }
            } else {
                match f.datatype().oid() {
                    16 => 1,    // BOOL: t/f
                    20 => 20,   // INT8: up to 20 digits
                    701 => 24,  // FLOAT8: Display output
                    1114 => 30, // TIMESTAMP: 26 chars
                    1082 => 12, // DATE: YYYY-MM-DD
                    _ => 16,    // VARCHAR: short-symbol allowance
                }
            }
        })
        .sum()
}

fn encode_row_bytes(
    values: &[Value],
    fields: &[FieldInfo],
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) -> DataRowOwned {
    // NOTE: pgwire's DataRow encoder writes the field count itself;
    // `data` here holds only the per-column (length, bytes) pairs.
    let mut buf = BytesMut::with_capacity(row_capacity_hint(fields));
    for (idx, field) in fields.iter().enumerate() {
        let value = values.get(idx).unwrap_or(&Value::Null);
        encode_field(&mut buf, value, field, digits, zone.clone(), interval_style);
    }
    DataRowOwned { data: buf }
}

struct DataRowOwned {
    data: BytesMut,
}

/// Encode one binary element of a PostgreSQL array into `out`.
fn encode_binary_elem(out: &mut BytesMut, s: &str, elem_oid: u32) -> bool {
    match elem_oid {
        16 => match s.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" => out.put_u8(1),
            "f" | "false" | "0" => out.put_u8(0),
            _ => return false,
        },
        21 => match s.trim().parse::<i16>() {
            Ok(v) => out.put_i16(v),
            Err(_) => return false,
        },
        23 => match s.trim().parse::<i32>() {
            Ok(v) => out.put_i32(v),
            Err(_) => return false,
        },
        20 => match s.trim().parse::<i64>() {
            Ok(v) => out.put_i64(v),
            Err(_) => return false,
        },
        26 => match s.trim().parse::<u32>() {
            Ok(v) => out.put_u32(v),
            Err(_) => return false,
        },
        700 => match s.trim().parse::<f32>() {
            Ok(v) => out.put_f32(v),
            Err(_) => return false,
        },
        701 => match s.trim().parse::<f64>() {
            Ok(v) => out.put_f64(v),
            Err(_) => return false,
        },
        2950 => {
            let hex: Vec<u8> = s
                .chars()
                .filter(|c| *c != '-')
                .collect::<String>()
                .into_bytes();
            if hex.len() != 32 {
                return false;
            }
            for pair in hex.chunks(2) {
                let hi = (pair[0] as char).to_digit(16);
                let lo = (pair[1] as char).to_digit(16);
                match (hi, lo) {
                    (Some(h), Some(l)) => out.put_u8(((h << 4) | l) as u8),
                    _ => return false,
                }
            }
        }
        25 | 1042 | 1043 | 19 | 18 | 114 => out.put_slice(s.as_bytes()),
        3802 => {
            out.put_u8(1);
            out.put_slice(s.as_bytes());
        }
        _ => return false,
    }
    true
}

/// Encode PostgreSQL binary array (1-dimension; empty input -> ndim 0).
fn encode_binary_array_into(out: &mut BytesMut, text: &str, elem_oid: u32) -> bool {
    let elems = match crate::sql::expr::parse_pg_array_literal(text) {
        Ok(e) => e,
        Err(_) => return false,
    };
    let ndim: i32 = if elems.is_empty() { 0 } else { 1 };
    let hasnull: i32 = if elems.iter().any(|e| e.is_none()) {
        1
    } else {
        0
    };
    out.put_i32(ndim);
    out.put_i32(hasnull);
    out.put_u32(elem_oid);
    if ndim == 0 {
        return true;
    }
    out.put_i32(elems.len() as i32);
    out.put_i32(1);
    for e in elems {
        match e {
            None => out.put_i32(-1),
            Some(s) => {
                let mut elem = BytesMut::new();
                if !encode_binary_elem(&mut elem, &s, elem_oid) {
                    return false;
                }
                out.put_i32(elem.len() as i32);
                out.put_slice(&elem);
            }
        }
    }
    true
}

/// Encode a text-held value in binary according to the field OID: jsonb gets
/// its version byte, arrays get the array binary layout, everything else is
/// raw UTF-8 bytes. Returns false when the value cannot be encoded (the
/// caller then emits NULL rather than malformed bytes).
fn encode_binary_text_value(buf: &mut BytesMut, s: &str, oid: u32) -> bool {
    if oid == 3802 {
        buf.put_u8(1);
        buf.put_slice(s.as_bytes());
        return true;
    }
    if let Some(elem_oid) = array_elem_oid(oid) {
        let mut tmp = BytesMut::new();
        if !encode_binary_array_into(&mut tmp, s, elem_oid) {
            return false;
        }
        buf.put_slice(&tmp);
        return true;
    }
    buf.put_slice(s.as_bytes());
    true
}

fn encode_field(
    buf: &mut BytesMut,
    value: &Value,
    field: &FieldInfo,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    let pos = buf.len();
    buf.put_i32(-1);
    let mut is_null = false;
    if field.format() == FieldFormat::Binary {
        match value {
            Value::Null => is_null = true,
            Value::Bool(b) => buf.put_u8(if *b { 1 } else { 0 }),
            // Narrow wire types encode at their own width/OID. D7 catalog
            // OID columns (oid/xid/cid) are 4-byte unsigned integers in PG
            // binary; asyncpg requests binary for them and would otherwise
            // read 8 bytes as a 4-byte uint (buffer underrun).
            Value::Long(v) => match field.datatype().oid() {
                21 => buf.put_i16(*v as i16),      // int2
                23 => buf.put_i32(*v as i32),      // int4
                26..=28 => buf.put_u32(*v as u32), // oid / cid / xid
                _ => buf.put_i64(*v),
            },
            Value::Float(v) => match *field.datatype() {
                Type::FLOAT4 => buf.put_f32(*v as f32),
                _ => buf.put_f64(*v),
            },
            // Array-typed fields carry PG array-literal text; in
            // binary format they must be re-encoded as real PG
            // binary arrays, not sent as raw text bytes (H6).
            // jsonb gets its version byte (M1) via the text encoder.
            Value::Text(s) => {
                let oid = field.datatype().oid();
                if oid == 3802 {
                    if !encode_binary_text_value(buf, s, oid) {
                        is_null = true;
                    }
                } else if array_binary_encodable(oid) {
                    put_pg_binary_array(buf, oid, s, &zone);
                } else {
                    buf.put_slice(s.as_bytes());
                }
            }
            Value::Timestamp(ns) | Value::TimestampTz(ns) => {
                let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                buf.put_i64(us);
            }
            // PG binary TIME is microseconds since midnight.
            Value::Time(ns) => buf.put_i64(ns.div_euclid(1_000)),
            // PG binary INTERVAL: time-us i64, days i32, months i32.
            Value::Interval(iv) => {
                buf.put_i64(iv.ns.div_euclid(1_000));
                buf.put_i32(iv.days as i32);
                buf.put_i32(iv.months as i32);
            }
            // PostgreSQL binary DATE is 4 bytes: days since 2000-01-01.
            Value::Date(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(*ns)),
            Value::Numeric(d) => buf.put_slice(&d.to_pg_binary()),
            // A stored all-zero UUID is SQL NULL on every output path;
            // binary format must send a -1 length, not 16 zero bytes.
            Value::Uuid(u) if u.is_null() => is_null = true,
            Value::Uuid(u) => buf.put_slice(u.as_bytes()),
        }
    } else {
        // Byte-identical to the old `value.to_text()` route, but with
        // no per-cell String allocation. A computed float NaN is a
        // genuine value (`NaN` text / NaN bits), not NULL (H7).
        match value {
            Value::Null => is_null = true,
            Value::Bool(b) => buf.put_u8(if *b { b't' } else { b'f' }),
            Value::Long(v) => put_i64_text(buf, *v),
            Value::Float(v) => put_f64_text(buf, *v),
            Value::Text(s) => buf.put_slice(s.as_bytes()),
            Value::Timestamp(ns) => put_timestamp_text(buf, *ns, digits),
            Value::TimestampTz(ns) => buf.put_slice(
                crate::sql::value::format_timestamptz_ns_precision(*ns, zone, digits).as_bytes(),
            ),
            Value::Time(ns) => {
                buf.put_slice(crate::sql::value::format_time_ns_precision(*ns, digits).as_bytes())
            }
            Value::Interval(iv) => buf
                .put_slice(crate::sql::tz::format_interval_pg_with(*iv, interval_style).as_bytes()),
            Value::Date(ns) => buf.put_slice(crate::sql::value::format_date_ns(*ns).as_bytes()),
            Value::Numeric(d) => put_numeric_text(buf, d),
            Value::Uuid(u) if u.is_null() => is_null = true,
            Value::Uuid(u) => buf.put_slice(u.to_string().as_bytes()),
        }
    }
    if !is_null {
        let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
        if let Some(slot) = buf.get_mut(pos..pos + 4) {
            slot.copy_from_slice(&len.to_be_bytes());
        }
    }
}

#[allow(dead_code)] // reference form used by the in-file encoder tests
fn row_stream(
    rs: ResultSet,
    fields: Vec<FieldInfo>,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) -> impl futures::Stream<Item = PgWireResult<pgwire::messages::data::DataRow>> + Send + 'static {
    RowBatchStream::new(rs, fields, digits, zone, interval_style)
}

/// Batch row stream for [`QueryResponse`]: rows are encoded
/// [`ROW_BATCH_ROWS`] at a time (in parallel on rayon for large
/// batches) into a bounded buffer, then yielded one `DataRow` per
/// poll in order. Polling a buffered row is just a `mem::take`, so
/// pgwire's per-row feed loop no longer pays an async-unfold step
/// plus a full encode between every socket-buffer flush.
///
/// Semantics are unchanged from the old per-row unfold stream:
/// rows come out in result order, one `DataRow` each, and a
/// partially consumed stream (portal suspension via
/// `send_partial_query_response`) keeps its buffered batch and
/// resumes at the next row. Memory beyond the `ResultSet` itself
/// is one batch of encoded rows.
struct RowBatchStream {
    rs: Option<Arc<ResultSet>>,
    idx: usize,
    fields: Arc<Vec<FieldInfo>>,
    field_count: i16,
    hint: usize,
    batch: Vec<BytesMut>,
    batch_pos: usize,
    /// Text-format fractional digits for TIMESTAMP cells (6 default,
    /// 9 when the session opted into lossless export). Copied once at
    /// response construction so encoding stays allocation-free.
    digits: usize,
    /// Session zone for TIMESTAMPTZ text rendering.
    zone: crate::sql::tz::Zone,
    /// Session intervalstyle captured once per statement (#262):
    /// carried by value (Copy) so parallel encoding never reads the
    /// pool thread's `SESSION_INTERVAL_STYLE` TLS.
    interval_style: crate::sql::tz::IntervalStyle,
    /// Live session for suspended portals (#267): PostgreSQL
    /// re-reads `intervalstyle` at each Execute/fetch of a portal,
    /// so rows not yet delivered when the style changes render in
    /// the style current at the later fetch. `None` (tests,
    /// embedded callers) freezes the captured style as before.
    live_session: Option<Arc<std::sync::Mutex<SessionState>>>,
    /// Row index of the first row in the buffered `batch`, and the
    /// style that batch was encoded with. Both let `poll_next`
    /// discard an undelivered batch tail encoded under a superseded
    /// style and re-encode it from `batch_start + batch_pos`.
    batch_start: usize,
    batch_style: crate::sql::tz::IntervalStyle,
}

impl RowBatchStream {
    fn new(
        rs: ResultSet,
        fields: Vec<FieldInfo>,
        digits: usize,
        zone: crate::sql::tz::Zone,
        interval_style: crate::sql::tz::IntervalStyle,
    ) -> Self {
        let hint = row_capacity_hint(&fields);
        let field_count = i16::try_from(fields.len()).unwrap_or(i16::MAX);
        RowBatchStream {
            rs: Some(Arc::new(rs)),
            idx: 0,
            fields: Arc::new(fields),
            field_count,
            hint,
            batch: Vec::new(),
            batch_pos: 0,
            digits,
            zone,
            interval_style,
            live_session: None,
            batch_start: 0,
            batch_style: interval_style,
        }
    }

    /// Attach the live session so a suspended portal re-reads
    /// `intervalstyle` per fetch (#267, matching PostgreSQL).
    fn with_live_session(mut self, session: Arc<std::sync::Mutex<SessionState>>) -> Self {
        self.live_session = Some(session);
        self
    }

    /// Encode the next batch (`idx..idx+n`) and buffer it.
    fn fill_batch(&mut self) {
        let rs = match self.rs.clone() {
            Some(rs) => rs,
            None => return,
        };
        let total = rs.row_count();
        debug_assert!(self.idx < total);
        let end = (self.idx + ROW_BATCH_ROWS).min(total);
        // Suspended portal (#267): re-read the style for every new
        // batch so a fetch after an intervening SET renders in the
        // style current at that Execute, as PostgreSQL does.
        if let Some(sess) = &self.live_session {
            self.interval_style = resolve_session_interval_style(sess);
        }
        self.batch_start = self.idx;
        self.batch_style = self.interval_style;
        let fields = &self.fields;
        let hint = self.hint;
        let digits = self.digits;
        let zone = self.zone.clone();
        let interval_style = self.interval_style;
        let batch: Vec<BytesMut> = if end - self.idx >= ROW_BATCH_PARALLEL_MIN {
            (self.idx..end)
                .into_par_iter()
                .map(|i| {
                    encode_row_with_hint(&rs, i, fields, hint, digits, zone.clone(), interval_style)
                        .data
                })
                .collect()
        } else {
            (self.idx..end)
                .map(|i| {
                    encode_row_with_hint(&rs, i, fields, hint, digits, zone.clone(), interval_style)
                        .data
                })
                .collect()
        };
        self.batch = batch;
        self.batch_pos = 0;
        self.idx = end;
    }
}

impl futures::Stream for RowBatchStream {
    type Item = PgWireResult<pgwire::messages::data::DataRow>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        loop {
            if self.batch_pos < self.batch.len() {
                // Suspended portal (#267): if the session style
                // changed since this batch was encoded (an
                // intervening SET between Executes), discard the
                // undelivered tail and re-encode it in the current
                // style. Rows already delivered keep the old style,
                // exactly as PostgreSQL renders a portal fetch.
                if let Some(sess) = &self.live_session {
                    let current = resolve_session_interval_style(sess);
                    if current != self.batch_style {
                        self.idx = self.batch_start + self.batch_pos;
                        self.batch.clear();
                        self.batch_pos = 0;
                        self.interval_style = current;
                        continue;
                    }
                }
                let pos = self.batch_pos;
                let data = std::mem::take(&mut self.batch[pos]);
                self.batch_pos += 1;
                if self.batch_pos == self.batch.len() {
                    // Keep the Vec allocation (bounded by batch size);
                    // the per-row buffers were taken out above.
                    self.batch.clear();
                    self.batch_pos = 0;
                }
                return std::task::Poll::Ready(Some(Ok(pgwire::messages::data::DataRow::new(
                    data,
                    self.field_count,
                ))));
            }
            let Some(rs) = self.rs.as_ref() else {
                return std::task::Poll::Ready(None);
            };
            if self.idx >= rs.row_count() {
                // Release the result set as soon as the last batch is
                // drained instead of holding it until the stream is
                // dropped by the caller.
                self.rs = None;
                return std::task::Poll::Ready(None);
            }
            self.fill_batch();
        }
    }
}

/// Encode one field directly from its result column. Every column
/// kind is written straight from the borrowed cell (no `Value`
/// materialisation, no `to_text()` String): text/symbol cells from
/// the borrowed `&str`, numbers/timestamps via the allocation-free
/// writers above. Bytes are identical to the old route
/// (`column_value(col, i).to_text()` for non-text kinds), including
/// float NaN as NULL in text format and raw f64 bits in binary.
fn encode_field_from_column(
    buf: &mut BytesMut,
    col: &crate::ResultColumn,
    row_idx: usize,
    field: &FieldInfo,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    let pos = buf.len();
    buf.put_i32(-1);
    let mut is_null = false;
    if field.format() == FieldFormat::Binary {
        match col {
            crate::ResultColumn::Bool(v) => match v.get(row_idx).copied().flatten() {
                Some(b) => buf.put_u8(if b { 1 } else { 0 }),
                None => is_null = true,
            },
            crate::ResultColumn::Short(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_i16(x),
                None => is_null = true,
            },
            crate::ResultColumn::Int(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_i32(x),
                None => is_null = true,
            },
            crate::ResultColumn::Long(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => match field.datatype().oid() {
                    // D7 oid/xid/cid catalog columns are 4-byte uints in
                    // PostgreSQL binary; int2/int4 catalog columns encode at
                    // their real width too.
                    21 => buf.put_i16(x as i16),
                    23 => buf.put_i32(x as i32),
                    26..=28 => buf.put_u32(x as u32),
                    _ => buf.put_i64(x),
                },
                None => is_null = true,
            },
            crate::ResultColumn::Real(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_f32(x),
                None => is_null = true,
            },
            crate::ResultColumn::Float(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_f64(x),
                None => is_null = true,
            },
            crate::ResultColumn::Timestamp(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => {
                    let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                    buf.put_i64(us);
                }
                None => is_null = true,
            },
            crate::ResultColumn::TimestampTz(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => {
                    let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                    buf.put_i64(us);
                }
                None => is_null = true,
            },
            crate::ResultColumn::Time(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_i64(ns.div_euclid(1_000)),
                None => is_null = true,
            },
            crate::ResultColumn::Interval(v) => match v.get(row_idx) {
                Some(Some(iv)) => {
                    buf.put_i64(iv.ns.div_euclid(1_000));
                    buf.put_i32(iv.days as i32);
                    buf.put_i32(iv.months as i32);
                }
                _ => is_null = true,
            },
            crate::ResultColumn::Date(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(ns)),
                None => is_null = true,
            },
            crate::ResultColumn::Numeric(v) => match v.get(row_idx) {
                Some(Some(d)) => buf.put_slice(&d.to_pg_binary()),
                _ => is_null = true,
            },
            crate::ResultColumn::Text(_) | crate::ResultColumn::Symbol { .. } => {
                match col.as_text_at(row_idx) {
                    Some(Some(s)) => {
                        // Array-typed fields carry PG array-literal
                        // text; binary format needs the real PG
                        // binary array encoding (H6). jsonb gets its
                        // version byte (M1).
                        let oid = field.datatype().oid();
                        if oid == 3802 {
                            if !encode_binary_text_value(buf, s, oid) {
                                is_null = true;
                            }
                        } else if array_binary_encodable(oid) {
                            put_pg_binary_array(buf, oid, s, &zone);
                        } else {
                            buf.put_slice(s.as_bytes());
                        }
                    }
                    _ => is_null = true,
                }
            }
            crate::ResultColumn::Uuid(v) => match v.get(row_idx).copied().flatten() {
                Some(u) => buf.put_slice(u.as_bytes()),
                None => is_null = true,
            },
        }
    } else {
        match col {
            crate::ResultColumn::Text(_) | crate::ResultColumn::Symbol { .. } => {
                match col.as_text_at(row_idx) {
                    Some(Some(s)) => buf.put_slice(s.as_bytes()),
                    _ => is_null = true,
                }
            }
            crate::ResultColumn::Bool(v) => match v.get(row_idx).copied().flatten() {
                Some(b) => buf.put_u8(if b { b't' } else { b'f' }),
                None => is_null = true,
            },
            crate::ResultColumn::Short(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => put_i64_text(buf, i64::from(x)),
                None => is_null = true,
            },
            crate::ResultColumn::Int(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => put_i64_text(buf, i64::from(x)),
                None => is_null = true,
            },
            // Shortest round-trip text of the `f32`, not of its `f64` widening.
            crate::ResultColumn::Real(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_slice(crate::sql::value::format_real(x).as_bytes()),
                None => is_null = true,
            },
            crate::ResultColumn::Long(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => put_i64_text(buf, x),
                None => is_null = true,
            },
            crate::ResultColumn::Float(v) => match v.get(row_idx).copied().flatten() {
                // Computed NaN is a genuine value (H7); storage NULLs
                // already arrive as `None`.
                Some(x) => put_f64_text(buf, x),
                None => is_null = true,
            },
            crate::ResultColumn::Timestamp(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => put_timestamp_text(buf, ns, digits),
                None => is_null = true,
            },
            crate::ResultColumn::TimestampTz(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_slice(
                    crate::sql::value::format_timestamptz_ns_precision(ns, zone, digits).as_bytes(),
                ),
                None => is_null = true,
            },
            crate::ResultColumn::Time(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf
                    .put_slice(crate::sql::value::format_time_ns_precision(ns, digits).as_bytes()),
                None => is_null = true,
            },
            crate::ResultColumn::Interval(v) => match v.get(row_idx) {
                Some(Some(iv)) => buf.put_slice(
                    crate::sql::tz::format_interval_pg_with(*iv, interval_style).as_bytes(),
                ),
                _ => is_null = true,
            },
            crate::ResultColumn::Date(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_slice(crate::sql::value::format_date_ns(ns).as_bytes()),
                None => is_null = true,
            },
            crate::ResultColumn::Numeric(v) => match v.get(row_idx) {
                Some(Some(d)) => put_numeric_text(buf, d),
                _ => is_null = true,
            },
            crate::ResultColumn::Uuid(v) => match v.get(row_idx).copied().flatten() {
                Some(u) => buf.put_slice(u.to_string().as_bytes()),
                None => is_null = true,
            },
        }
    }
    if !is_null {
        let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
        if let Some(slot) = buf.get_mut(pos..pos + 4) {
            slot.copy_from_slice(&len.to_be_bytes());
        }
    }
}

#[allow(dead_code)] // sequential reference path exercised by tests/profiling
fn encode_row_stream_item(
    rs: &ResultSet,
    row_idx: usize,
    fields: &[FieldInfo],
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> DataRowOwned {
    encode_row_with_hint(
        rs,
        row_idx,
        fields,
        row_capacity_hint(fields),
        digits,
        crate::sql::tz::Zone::utc(),
        interval_style,
    )
}

fn encode_row_with_hint(
    rs: &ResultSet,
    row_idx: usize,
    fields: &[FieldInfo],
    hint: usize,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) -> DataRowOwned {
    // NOTE: pgwire's DataRow encoder writes the field count itself;
    // `data` here holds only the per-column (length, bytes) pairs.
    let mut buf = BytesMut::with_capacity(hint);
    for (idx, field) in fields.iter().enumerate() {
        match rs.columns.get(idx) {
            Some(col) => encode_field_from_column(
                &mut buf,
                col,
                row_idx,
                field,
                digits,
                zone.clone(),
                interval_style,
            ),
            None => encode_field(
                &mut buf,
                &Value::Null,
                field,
                digits,
                zone.clone(),
                interval_style,
            ),
        }
    }
    DataRowOwned { data: buf }
}

fn query_response(
    rs: ResultSet,
    format: Option<&Format>,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
    live_session: Option<Arc<std::sync::Mutex<SessionState>>>,
) -> Response {
    let fields = fields_from_result_set(&rs, format);
    let schema = Arc::new(fields.clone());
    let stream = match live_session {
        // Suspended portals re-read intervalstyle per fetch (#267).
        Some(sess) => {
            RowBatchStream::new(rs, fields, digits, zone, interval_style).with_live_session(sess)
        }
        None => RowBatchStream::new(rs, fields, digits, zone, interval_style),
    };
    let mut resp = QueryResponse::new(schema, stream);
    resp.set_command_tag("SELECT");
    Response::Query(resp)
}

fn text_query_response(
    columns: Vec<String>,
    rows: Vec<Vec<String>>,
    format: Option<&Format>,
) -> Response {
    let fields: Vec<FieldInfo> = columns
        .iter()
        .enumerate()
        .map(|(i, name)| {
            FieldInfo::new(
                name.clone(),
                None,
                None,
                Type::TEXT,
                field_format(format, i),
            )
        })
        .collect();
    let schema = Arc::new(fields.clone());
    let fields_arc = Arc::new(fields);
    let stream = futures::stream::iter(
        rows.into_iter()
            .map(move |row| {
                let values: Vec<Value> = row.into_iter().map(Value::Text).collect();
                // Eager sequential encode on this thread; values are
                // already text, so the carried style is inert here.
                let owned = encode_row_bytes(
                    &values,
                    &fields_arc,
                    6,
                    crate::sql::tz::Zone::utc(),
                    crate::sql::tz::IntervalStyle::Postgres,
                );
                Ok(pgwire::messages::data::DataRow::new(
                    owned.data,
                    i16::try_from(fields_arc.len()).unwrap_or(i16::MAX),
                ))
            })
            .collect::<Vec<_>>(),
    );
    let mut resp = QueryResponse::new(schema, stream);
    resp.set_command_tag("SELECT");
    Response::Query(resp)
}

/// Base command tag for a statement that produced a row result via
/// RETURNING. Both INSERT and DELETE keep their DML tag instead of
/// SELECT's; `None` means the statement is not a RETURNING DML (e.g. a
/// plain SELECT) and the caller leaves the default `SELECT` tag alone.
///
/// pgwire appends the row count itself (`Tag::new(tag).with_rows(n)`
/// renders `"{tag} n"`), so the returned prefix must NOT contain a count:
/// `INSERT 0` renders `INSERT 0 n`, `DELETE` renders `DELETE n` (even at
/// n = 0). Factored out so simple/extended protocol behaviour is
/// unit-testable without a live server.
fn returning_command_tag(sql: &str) -> Option<&'static str> {
    let head = sql.trim_start();
    if head
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("insert"))
    {
        Some("INSERT 0")
    } else if head
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("delete"))
    {
        Some("DELETE")
    } else if head
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("update"))
    {
        Some("UPDATE")
    } else {
        None
    }
}

fn command_tag(tag: &str, rows_affected: u64) -> Tag {
    // PostgreSQL prints the count for INSERT, UPDATE and DELETE even
    // at 0 (`INSERT 0 0`, `UPDATE 0`, `DELETE 0`); every other tag
    // omits a zero count (design §2.4/§15). INSERT keeps its
    // three-field oid form.
    if tag == "INSERT" {
        Tag::new("INSERT")
            .with_oid(0)
            .with_rows(rows_affected as usize)
    } else if tag == "DELETE" || tag == "UPDATE" || rows_affected > 0 {
        Tag::new(tag).with_rows(rows_affected as usize)
    } else {
        Tag::new(tag)
    }
}

// Parameter decoding ---------------------------------------------------------

fn param_error(message: String) -> ErrorInfo {
    err_info("22023", message)
}

/// Map a UUID parameter error. The all-zero sentinel is a value-bearing
/// write rejection (`22003`, like every other type's NULL sentinel), not
/// an invalid parameter value; malformed text/binary stays a parse error.
fn uuid_param_error(e: EngineError, text: bool) -> ErrorInfo {
    match e {
        EngineError::Overflow(_) => map_engine_error(&e),
        other if text => err_info("22P02", other.to_string()),
        other => param_error(other.to_string()),
    }
}

fn infer_text_value(text: &str) -> Value {
    if let Ok(v) = text.parse::<i64>() {
        return Value::Long(v);
    }
    // N5 / decision D4 (design §8.2): untyped text parameters follow the
    // same rule as SQL literals — decimal-point/exponent text infers
    // `numeric`, not float8. Typed params (OID 700/701/1700) are decoded
    // by `decode_text`/`decode_binary` above and are unaffected.
    if text.contains('.') || text.contains('e') || text.contains('E') {
        if let Ok(d) = crate::Decimal::parse(text) {
            return Value::Numeric(d);
        }
    }
    match text.to_ascii_lowercase().as_str() {
        "t" | "true" => return Value::Bool(true),
        "f" | "false" => return Value::Bool(false),
        _ => {}
    }
    if let Ok(ns) = crate::sql::value::parse_timestamp_ns(text) {
        // An explicit offset/`Z` designator makes it a
        // timestamptz (what drivers send for aware datetimes);
        // an offset-less text stays a plain timestamp.
        return if crate::sql::value::text_has_zone_offset(text) {
            Value::TimestampTz(ns)
        } else {
            Value::Timestamp(ns)
        };
    }
    Value::Text(text.to_string())
}

/// Decode a PostgreSQL binary array value to its array-text form
/// (`{1,2,3}`), so a whole-array binary parameter (e.g. `unnest($1)`
/// with an int8-array OID) folds like the text-format parameter.
/// Header: ndims, flags, element OID, then per-dimension
/// (length, lower bound); elements are length-prefixed (-1 = NULL).
fn decode_binary_array(bytes: &[u8]) -> Result<Value, ErrorInfo> {
    fn be_i32(bytes: &[u8], pos: &mut usize) -> Result<i32, ErrorInfo> {
        let end = pos.checked_add(4).filter(|&e| e <= bytes.len());
        let Some(end) = end else {
            return Err(param_error("truncated binary array parameter".to_string()));
        };
        let mut arr = [0u8; 4];
        arr.copy_from_slice(&bytes[*pos..end]);
        *pos = end;
        Ok(i32::from_be_bytes(arr))
    }
    let mut pos = 0usize;
    let ndims = be_i32(bytes, &mut pos)?;
    let _flags = be_i32(bytes, &mut pos)?;
    let elem_oid = be_i32(bytes, &mut pos)? as u32;
    if !(0..=6).contains(&ndims) {
        return Err(param_error("invalid binary array dimensions".to_string()));
    }
    let mut dims: Vec<usize> = Vec::with_capacity(ndims.max(0) as usize);
    for _ in 0..ndims {
        let len = be_i32(bytes, &mut pos)?;
        let _lower = be_i32(bytes, &mut pos)?;
        if len < 0 {
            return Err(param_error("invalid binary array dimension".to_string()));
        }
        dims.push(len as usize);
    }
    let total: usize = dims.iter().product();
    let mut elems: Vec<String> = Vec::with_capacity(total.min(1 << 20));
    for _ in 0..total {
        let len = be_i32(bytes, &mut pos)?;
        if len < 0 {
            elems.push("NULL".to_string());
            continue;
        }
        let end = pos.checked_add(len as usize).filter(|&e| e <= bytes.len());
        let Some(end) = end else {
            return Err(param_error("truncated binary array element".to_string()));
        };
        let v = decode_binary(elem_oid, &bytes[pos..end])?;
        pos = end;
        let s = v.to_text().unwrap_or_default();
        let needs_quote = s.is_empty()
            || s.eq_ignore_ascii_case("NULL")
            || s.chars()
                .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_whitespace());
        if needs_quote {
            let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
            elems.push(format!("\"{escaped}\""));
        } else {
            elems.push(s);
        }
    }
    if dims.len() <= 1 {
        return Ok(Value::Text(format!("{{{}}}", elems.join(","))));
    }
    // Multi-dimensional: nest rows per the outermost dimension.
    let inner: usize = dims[1..].iter().product();
    let mut rows: Vec<String> = Vec::with_capacity(dims[0]);
    for r in 0..dims[0] {
        let chunk = &elems[r * inner..(r + 1) * inner];
        rows.push(format!("{{{}}}", chunk.join(",")));
    }
    Ok(Value::Text(format!("{{{}}}", rows.join(","))))
}

fn decode_binary(oid: u32, bytes: &[u8]) -> Result<Value, ErrorInfo> {
    if crate::sql::pg_compat::is_array_oid(oid) {
        return decode_binary_array(bytes);
    }
    match oid {
        16 => {
            if bytes.len() != 1 {
                return Err(param_error(format!(
                    "invalid binary boolean length {}",
                    bytes.len()
                )));
            }
            Ok(Value::Bool(bytes.first().copied().unwrap_or(0) != 0))
        }
        21 => {
            if bytes.len() != 2 {
                return Err(param_error("invalid binary int2 length".to_string()));
            }
            let mut arr = [0u8; 2];
            arr.copy_from_slice(bytes);
            Ok(Value::Long(i16::from_be_bytes(arr) as i64))
        }
        23 => {
            if bytes.len() != 4 {
                return Err(param_error("invalid binary int4 length".to_string()));
            }
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            Ok(Value::Long(i32::from_be_bytes(arr) as i64))
        }
        20 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary int8 length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            Ok(Value::Long(i64::from_be_bytes(arr)))
        }
        700 => {
            if bytes.len() != 4 {
                return Err(param_error("invalid binary float4 length".to_string()));
            }
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            Ok(Value::Float(f32::from_be_bytes(arr) as f64))
        }
        701 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary float8 length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            Ok(Value::Float(f64::from_be_bytes(arr)))
        }
        1114 | 1184 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary timestamp length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            let us = i64::from_be_bytes(arr);
            let total_us = us
                .checked_add(PG_EPOCH_US)
                .ok_or_else(|| param_error("timestamp out of range".to_string()))?;
            let ns = total_us
                .checked_mul(1_000)
                .ok_or_else(|| param_error("timestamp out of range".to_string()))?;
            Ok(if oid == 1184 {
                Value::TimestampTz(ns)
            } else {
                Value::Timestamp(ns)
            })
        }
        1083 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary time length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            let us = i64::from_be_bytes(arr);
            let ns = us
                .checked_mul(1_000)
                .ok_or_else(|| param_error("time out of range".to_string()))?;
            Ok(Value::Time(ns))
        }
        1186 => {
            if bytes.len() != 16 {
                return Err(param_error("invalid binary interval length".to_string()));
            }
            let time_us = i64::from_be_bytes(bytes[0..8].try_into().expect("8 bytes"));
            let days = i32::from_be_bytes(bytes[8..12].try_into().expect("4 bytes"));
            let months = i32::from_be_bytes(bytes[12..16].try_into().expect("4 bytes"));
            let ns = time_us
                .checked_mul(1_000)
                .ok_or_else(|| param_error("interval out of range".to_string()))?;
            Ok(Value::Interval(crate::sql::tz::PgInterval {
                months: i64::from(months),
                days: i64::from(days),
                ns,
            }))
        }
        1082 => {
            if bytes.len() != 4 {
                return Err(param_error("invalid binary date length".to_string()));
            }
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            let ns = crate::sql::value::pg_days_to_date_ns(i32::from_be_bytes(arr))
                .map_err(|e| param_error(e.to_string()))?;
            Ok(Value::Date(ns))
        }
        1700 => Ok(Value::Numeric(
            crate::Decimal::from_pg_binary(bytes).map_err(|e| param_error(e.to_string()))?,
        )),
        2950 => Ok(Value::Uuid(
            crate::uuid::Uuid::from_binary(bytes)
                .and_then(|u| u.checked())
                .map_err(|e| uuid_param_error(e, false))?,
        )),
        _ => {
            let text = String::from_utf8(bytes.to_vec())
                .map_err(|_| param_error("invalid UTF-8 in text parameter".to_string()))?;
            Ok(if oid == 0 || oid == 705 {
                infer_text_value(&text)
            } else {
                Value::Text(text)
            })
        }
    }
}

fn decode_text(oid: Option<u32>, text: &str) -> Result<Value, ErrorInfo> {
    // PostgreSQL classifies malformed parameter text by target type:
    // datetime-family types get 22007 (invalid_datetime_format), every
    // other type 22P02 (invalid_text_representation). A generic
    // `param_error` (22023) is reserved for parameter *shape* problems
    // such as a bad binary length, not for malformed input text.
    let bad = |what: &str| {
        let code = if matches!(what, "date" | "timestamp" | "time" | "interval") {
            "22007"
        } else {
            "22P02"
        };
        err_info(
            code,
            format!("invalid input syntax for type {what}: {text:?}"),
        )
    };
    Ok(match oid {
        Some(16) => match text.to_ascii_lowercase().as_str() {
            "t" | "true" | "yes" | "on" | "1" => Value::Bool(true),
            "f" | "false" | "no" | "off" | "0" => Value::Bool(false),
            _ => return Err(bad("boolean")),
        },
        Some(21) => {
            let n: i64 = text.trim().parse().map_err(|_| bad("smallint"))?;
            Value::Long(i64::from(crate::types::checked_short(n).map_err(|_| {
                err_info("22003", "smallint out of range".to_string())
            })?))
        }
        Some(23) => {
            let n: i64 = text.trim().parse().map_err(|_| bad("integer"))?;
            Value::Long(i64::from(crate::types::checked_int(n).map_err(|_| {
                err_info("22003", "integer out of range".to_string())
            })?))
        }
        Some(20) | Some(26) => Value::Long(text.trim().parse::<i64>().map_err(|_| bad("integer"))?),
        Some(700) => Value::Float(f64::from(
            text.trim().parse::<f32>().map_err(|_| bad("real"))?,
        )),
        Some(701) => Value::Float(
            text.trim()
                .parse::<f64>()
                .map_err(|_| bad("double precision"))?,
        ),
        Some(1700) => Value::Numeric(
            crate::Decimal::parse(text.trim()).map_err(|e| err_info("22P02", e.to_string()))?,
        ),
        Some(2950) => Value::Uuid(
            crate::uuid::Uuid::parse(text.trim())
                .and_then(|u| u.checked())
                .map_err(|e| uuid_param_error(e, true))?,
        ),
        Some(1114) => Value::Timestamp(
            crate::sql::value::parse_timestamp_ns(text).map_err(|_| bad("timestamp"))?,
        ),
        Some(1184) => Value::TimestampTz(
            crate::sql::value::parse_timestamptz_ns(text, crate::sql::tz::current_zone())
                .map_err(|_| bad("timestamp"))?,
        ),
        Some(1083) => Value::Time(crate::sql::value::parse_time_ns(text).map_err(|_| bad("time"))?),
        Some(1186) => Value::Interval(
            crate::sql::tz::parse_interval_full(text).ok_or_else(|| bad("interval"))?,
        ),
        Some(1082) => Value::Date(
            crate::sql::value::parse_date_ns(text).map_err(|e| err_info("22007", e.to_string()))?,
        ),
        Some(_) => Value::Text(text.to_string()),
        None => infer_text_value(text),
    })
}

fn decode_params(
    portal: &Portal<PgStatement>,
) -> Result<(Vec<Value>, Vec<Option<u32>>), ErrorInfo> {
    let mut values = Vec::with_capacity(portal.parameters.len());
    let mut hints = Vec::with_capacity(portal.parameters.len());
    for (i, raw) in portal.parameters.iter().enumerate() {
        // Use the effective (possibly inferred) parameter types here too:
        // asyncpg sends no Parse types but its binary parameter bytes must be
        // decoded with the same OIDs reported in ParameterDescription.
        let hint_type = portal
            .statement
            .statement
            .param_types
            .get(i)
            .copied()
            .flatten()
            .or_else(|| {
                portal
                    .statement
                    .parameter_types
                    .get(i)
                    .cloned()
                    .flatten()
                    .map(|t| t.oid())
            });
        let oid = hint_type;
        hints.push(oid.filter(|o| *o != 0));
        let value = match raw {
            None => Value::Null,
            Some(bytes) => {
                if portal.parameter_format.is_binary(i) {
                    decode_binary(oid.unwrap_or(0), bytes.as_ref())?
                } else {
                    let text = std::str::from_utf8(bytes.as_ref())
                        .map_err(|_| param_error("invalid UTF-8 in text parameter".to_string()))?;
                    decode_text(oid, text)?
                }
            }
        };
        values.push(value);
    }
    Ok((values, hints))
}

// ---------------------------------------------------------------------------
// Statement type + query parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct PgStatement {
    sql: String,
    /// Type OIDs supplied by the client in Parse (usually empty for asyncpg).
    param_oids: Vec<Option<u32>>,
    /// Effective parameter types used for both ParameterDescription and
    /// binary/text parameter decoding. Includes types inferred from casts
    /// and column comparisons when the client supplied no hints (N9).
    param_types: Vec<Option<u32>>,
    /// Parameter count fixed at Parse time (with `param_types`), so
    /// Describe(Statement) does not need to re-prepare.
    param_count: usize,
    /// DECLARE cursor recognised at Parse: (cursor name, inner query).
    /// Cached so Bind does not re-`classify` the SQL on every execution:
    /// per-Bind classify was pure per-execute overhead.
    declare_cursor: Option<(String, String)>,
}

struct PgQueryParser {
    inner: Arc<ServerInner>,
}

fn placeholder_scan_count(sql: &str) -> usize {
    let mut max_n = 0usize;
    let mut q_count = 0usize;
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'?' => {
                q_count += 1;
                i += 1;
            }
            b'$' => {
                let mut j = i + 1;
                let mut n: usize = 0;
                let mut any = false;
                while let Some(b) = bytes.get(j) {
                    if b.is_ascii_digit() {
                        any = true;
                        n = n.saturating_mul(10).saturating_add((*b - b'0') as usize);
                        j += 1;
                    } else {
                        break;
                    }
                }
                if any {
                    max_n = max_n.max(n);
                    i = j;
                } else {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    // Cap at MAX+1 as an "over the limit" sentinel (Finding 11):
    // the caller must error rather than allocate by an unbounded
    // wire-supplied count.
    let count = if q_count > 0 { q_count } else { max_n };
    count.min(crate::sql::pg_compat::MAX_PLACEHOLDER_PARAMS + 1)
}

#[async_trait]
impl QueryParser for PgQueryParser {
    type Statement = PgStatement;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        if sql.len() > self.inner.config.max_message_bytes {
            return Err(PgWireError::UserError(Box::new(err_info(
                "54000",
                "prepared statement exceeds the maximum message size".to_string(),
            ))));
        }
        let param_oids: Vec<Option<u32>> = types
            .iter()
            .map(|t| t.as_ref().map(|ty| ty.oid()).filter(|o| *o != 0))
            .collect();
        // Session-level statements and engine-owned role/privilege DDL
        // are accepted without the sqlparser prepare pass (the engine's
        // role interceptor executes them); everything else must parse.
        // Keep the parsed statement: parameter inference below reuses
        // it instead of paying a second full sqlparser pass per Parse.
        // Classify once per Parse: this used to run three times here,
        // and the per-Bind DECLARE check re-classified again.
        let cmd = classify(sql);
        let mut parsed_stmt = None;
        if cmd == SessionCmd::Other && !crate::sql::roles::is_role_statement_sql(sql) {
            match self.inner.engine.parse_one(sql) {
                Ok((stmt, _)) => parsed_stmt = Some(stmt),
                Err(e) => return Err(PgWireError::UserError(Box::new(map_engine_error(&e)))),
            }
        }
        // Infer effective parameter types once at Parse time so binary
        // parameter decoding (which has no access to the engine) uses the
        // same types as the ParameterDescription sent to the client.
        // A DECLARE binds its parameters to the cursor query; infer their
        // effective types from that SELECT so binary parameters decode with
        // the same OIDs reported in ParameterDescription.
        //
        // Inference only (parse + placeholder count + cast/column
        // inference) — NOT a full prepare: `prepare_typed` substitutes
        // dummies and plans the statement (up to six modes), and doing
        // that at Parse made pipelined parameterized execution
        // (executemany, which never Describes) several times slower
        // than main. `Prepared.param_types` is exactly the inferred
        // hints, so ParameterDescription/binary decoding are
        // unaffected; Describe still prepares for the row schema.
        // Borrow the SQL text instead of cloning it per Parse (the clone
        // only existed to serve the Declare arm's owned query string).
        let effective: std::borrow::Cow<'_, str> = match &cmd {
            SessionCmd::Declare { query, .. } => std::borrow::Cow::Borrowed(query.as_str()),
            _ => std::borrow::Cow::Borrowed(sql),
        };
        let fallback = || {
            (
                placeholder_scan_count(&effective).max(param_oids.len()),
                param_oids.clone(),
            )
        };
        // No prescan result is cached here: every rewrite call site
        // recomputes `sql_may_need_rewrite` from the stored SQL text,
        // so an unconditional scan at Parse would be pure overhead
        // (parameter inference below always runs: typed
        // ParameterDescription is a correctness requirement for
        // asyncpg/pgjdbc binary encoding).
        let (param_count, param_types) = {
            match &cmd {
                // Role statements reach here with no parsed form (skipped
                // above) and DECLARE wraps an inner query: both keep the
                // sql-text inference path. A parsed Other statement infers
                // from the AST already in hand — no second parse.
                SessionCmd::Declare { .. } => self
                    .inner
                    .engine
                    .inferred_param_count_types(&effective, &param_oids)
                    .unwrap_or_else(fallback),
                SessionCmd::Other => match &parsed_stmt {
                    Some(stmt) => self
                        .inner
                        .engine
                        .inferred_param_count_types_parsed(stmt, &param_oids)
                        .unwrap_or_else(fallback),
                    None => self
                        .inner
                        .engine
                        .inferred_param_count_types(&effective, &param_oids)
                        .unwrap_or_else(fallback),
                },
                _ => (
                    placeholder_scan_count(&effective).max(param_oids.len()),
                    param_oids.clone(),
                ),
            }
        };
        let declare_cursor = match &cmd {
            SessionCmd::Declare { name, query, .. } => Some((name.clone(), query.clone())),
            _ => None,
        };
        Ok(Some(PgStatement {
            sql: sql.to_string(),
            param_oids,
            param_types,
            param_count,
            declare_cursor,
        }))
    }

    fn get_parameter_types(&self, stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        // ParameterDescription is fixed at Parse time in PostgreSQL
        // (and in `do_parse` above): report the types inferred there
        // (explicit casts / column comparisons) instead of the raw
        // client hints, which would label every parameter OID 705
        // (unknown) and make asyncpg refuse temporal arguments.
        // No re-prepare here: that cost a full plan per Describe on
        // top of the Parse-time inference.
        let count = stmt.param_count;
        if count > crate::sql::pg_compat::MAX_PLACEHOLDER_PARAMS {
            return Err(PgWireError::UserError(Box::new(err_info(
                "54000",
                format!(
                    "statement requires {count} parameters, exceeding the maximum of {}",
                    crate::sql::pg_compat::MAX_PLACEHOLDER_PARAMS
                ),
            ))));
        }
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let oid = stmt.param_types.get(i).copied().flatten();
            out.push(match oid {
                Some(o) => Type::from_oid(o).unwrap_or(Type::UNKNOWN),
                None => Type::UNKNOWN,
            });
        }
        Ok(out)
    }

    fn get_result_schema(
        &self,
        stmt: &Self::Statement,
        column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        let fmt0 = field_format(column_format, 0);
        match classify(&stmt.sql) {
            // DECLARE/FETCH/MOVE/CLOSE have no statement-level row
            // description (PostgreSQL sends NoData for DECLARE; the rows
            // come back on the FETCH simple query). Returning fields here
            // makes libpq see TUPLES_OK where psycopg expects COMMAND_OK.
            SessionCmd::Declare { .. }
            | SessionCmd::Fetch { .. }
            | SessionCmd::Move { .. }
            | SessionCmd::Close(_) => Ok(Vec::new()),
            SessionCmd::Show(name) => Ok(vec![FieldInfo::new(name, None, None, Type::TEXT, fmt0)]),
            SessionCmd::ShowAll => Ok(vec![
                FieldInfo::new("name".to_string(), None, None, Type::TEXT, fmt0),
                FieldInfo::new(
                    "setting".to_string(),
                    None,
                    None,
                    Type::TEXT,
                    field_format(column_format, 1),
                ),
                FieldInfo::new(
                    "description".to_string(),
                    None,
                    None,
                    Type::TEXT,
                    field_format(column_format, 2),
                ),
            ]),
            SessionCmd::Set(_)
            | SessionCmd::SetLocal(_)
            | SessionCmd::RoleSet(_)
            | SessionCmd::Reset(_)
            | SessionCmd::Begin
            | SessionCmd::LockTable { .. }
            | SessionCmd::Commit
            | SessionCmd::Rollback
            | SessionCmd::Savepoint(_)
            | SessionCmd::ReleaseSavepoint(_)
            | SessionCmd::RollbackToSavepoint(_)
            | SessionCmd::DiscardAll
            | SessionCmd::DiscardOther(_)
            | SessionCmd::Listen(_)
            | SessionCmd::Unlisten(_)
            | SessionCmd::Notify { .. }
            | SessionCmd::ListenBad(_)
            | SessionCmd::CopyIn(_)
            | SessionCmd::CopyOut(_)
            | SessionCmd::Deallocate(_) => Ok(Vec::new()),
            // Describe succeeds (NoData); the error surfaces at
            // Execute via handle_sql's CopyBad arm. Returning Err
            // here makes pgwire drop the connection.
            SessionCmd::CopyBad(..) => Ok(Vec::new()),
            SessionCmd::Unsupported(word) => Err(PgWireError::UserError(Box::new(err_info(
                "0A000",
                format!("{word} is not supported by esuyo-tsdb"),
            )))),
            SessionCmd::Other => {
                // Role/privilege/owner DDL is executed by the engine's
                // role interceptor, not the planner: Describe reports
                // NoData columns instead of failing in prepare_typed.
                if crate::sql::roles::is_role_statement_sql(&stmt.sql) {
                    return Ok(Vec::new());
                }
                // Pass the Parse-time inferred types, not the raw client
                // hints: re-inferring here re-gathers every table schema
                // on each Describe(portal) (per execution in a
                // parameterized loop). When no inference was recorded
                // (empty vec), prepare_typed infers as before.
                let hint_source: &[Option<u32>] = if stmt.param_types.is_empty() {
                    &stmt.param_oids
                } else {
                    &stmt.param_types
                };
                let prepared = self
                    .inner
                    .engine
                    .prepare_typed(&stmt.sql, hint_source)
                    .map_err(|e| PgWireError::UserError(Box::new(map_engine_error(&e))))?;
                Ok(prepared
                    .result_columns
                    .iter()
                    .enumerate()
                    .map(|(i, col)| {
                        // D7: a catalog view column carries its real PG
                        // type OID via the view definition; Describe must
                        // report that OID rather than the engine's storage
                        // type. Honour binary for OIDs with a real encoder.
                        if let Some(oid) =
                            crate::sql::pg_catalog_schema::wire_oid_for_column(&col.name, col.ty)
                        {
                            let pg_ty = Type::from_oid(oid).unwrap_or(Type::TEXT);
                            return FieldInfo::new(
                                col.name.clone(),
                                None,
                                None,
                                pg_ty,
                                d7_field_format(oid, column_format, i),
                            )
                            .with_type_size(-1)
                            .with_type_modifier(-1);
                        }
                        FieldInfo::new(
                            col.name.clone(),
                            None,
                            None,
                            pg_type_of(col.ty),
                            field_format_for_type(col.ty, column_format, i),
                        )
                        .with_type_size(pg_type_size(col.ty))
                        .with_type_modifier(match col.ty {
                            SqlType::Numeric(tm) => tm,
                            _ => -1,
                        })
                    })
                    .collect())
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Backend handlers
// ---------------------------------------------------------------------------

struct Backend {
    inner: Arc<ServerInner>,
}

async fn send_notice<C>(client: &mut C, code: &str, message: &str)
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let notice = NoticeResponse::new(vec![
        (b'S', SEVERITY_WARNING.to_string()),
        (b'V', SEVERITY_WARNING.to_string()),
        (b'C', code.to_string()),
        (b'M', message.to_string()),
    ]);
    let _ = client
        .feed(PgWireBackendMessage::NoticeResponse(notice))
        .await;
}

/// Parse a PostgreSQL `statement_timeout` value (bare integer =
/// milliseconds; suffixes `us`/`ms`/`s`/`min`/`h`/`d` and long forms)
/// into milliseconds. `None` = unparseable (caller falls back to the
/// server default).
fn parse_statement_timeout_value(raw: &str) -> Option<u64> {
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
        ("µs", 0.001),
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

/// Effective statement timeout for one statement: a session
/// `SET statement_timeout` (including `0` = disabled) overrides the
/// server `--statement-timeout-ms` default.
fn resolve_statement_timeout(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> u64 {
    let (raw, sid) = {
        let guard = lock_session(session);
        (
            guard.params.get("statement_timeout").cloned(),
            guard.seq_session_id,
        )
    };
    // A `set_config('statement_timeout', ...)` lands in the session
    // GUC store (#176), not `params`; the store wins when present.
    let raw = inner
        .engine
        .session_guc_get(sid, "statement_timeout")
        .or(raw);
    match raw.as_deref().and_then(parse_statement_timeout_value) {
        Some(ms) => ms,
        None => inner.config.statement_timeout_ms,
    }
}

/// The two idle-timeout GUCs (#318/#345): canonicalised on the way
/// into the session store (PostgreSQL integer-ms form) and rejected
/// at SET time when unparseable, unlike other accepted-but-stored
/// GUCs.
const IDLE_TIMEOUT_GUCS: [&str; 2] = [
    "idle_in_transaction_session_timeout",
    "idle_session_timeout",
];

fn is_idle_timeout_guc(name: &str) -> bool {
    IDLE_TIMEOUT_GUCS.contains(&name)
}

/// PostgreSQL's rejection for a bad idle-timeout value (both shapes
/// are SQLSTATE `22023`): `invalid value for parameter "x": "y"`,
/// or the range error for out-of-range numbers.
fn idle_timeout_value_error(
    name: &str,
    value: &str,
    e: &crate::sql::session_guc::IdleTimeoutValueError,
) -> ErrorInfo {
    use crate::sql::session_guc::IdleTimeoutValueError as E;
    let message = match e {
        E::Invalid => format!("invalid value for parameter \"{name}\": \"{value}\""),
        E::OutOfRange(ms) => {
            format!("{ms} ms is outside the valid range for parameter \"{name}\" (0 .. 2147483647)")
        }
    };
    err_info("22023", message)
}

/// Canonicalise idle-timeout pairs in place at SET / SET LOCAL time
/// (#345); `Err` is the PostgreSQL `22023` rejection. `DEFAULT`
/// passes through (it resets to the server default).
fn canonicalise_idle_timeout_pairs(
    inner: &ServerInner,
    pairs: &mut [(String, String)],
) -> Result<(), ErrorInfo> {
    for (name, value) in pairs.iter_mut() {
        if is_idle_timeout_guc(name) && !value.eq_ignore_ascii_case("DEFAULT") {
            match inner.engine.canonical_idle_timeout_value(value) {
                Ok(c) => *value = c,
                Err(e) => return Err(idle_timeout_value_error(name, value, &e)),
            }
        }
    }
    Ok(())
}

/// SHOW form of an idle-timeout value (#345): canonicalise whatever
/// the store holds (covers `set_config` raw values too); values
/// that no longer parse pass through untouched.
fn canonical_show_value(inner: &ServerInner, name: &str, value: String) -> String {
    if is_idle_timeout_guc(name) {
        inner
            .engine
            .canonical_idle_timeout_value(&value)
            .unwrap_or(value)
    } else {
        value
    }
}

/// Effective idle timeout: a session `SET` (including `0` =
/// disabled) wins over the session GUC store (`set_config`/role
/// values), then the server flag default (`server_default_ms`,
/// 0 = off). `RESET` removes the session value, falling back to
/// the server default. Stored values are canonical (#345) and
/// parse exactly; anything unparseable (only reachable via raw
/// `set_config`) falls back to the server default.
fn resolve_session_timeout_ms(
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

/// Rows scanned per chunk by the streaming SELECT path. Bounded and
/// independent of `copy_chunk_rows`; a batch of encoded DataRows is at
/// most this many entries, so the bounded channel holds a few MiB.
const SELECT_STREAM_CHUNK_ROWS: usize = 4096;

/// Parse a per-query result memory limit. A bare integer is bytes;
/// suffixes `kb`/`mb`/`gb` (case-insensitive, optional `b`, optional
/// spaces) scale to bytes. `None` = unparseable (caller falls back to
/// the server default). `0` disables the guard.
fn parse_result_memory_limit_value(raw: &str) -> Option<u64> {
    crate::sql::mem_budget::parse_limit(raw)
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
fn resolve_session_zone_name(session: &Arc<std::sync::Mutex<SessionState>>) -> String {
    lock_session(session)
        .params
        .get("timezone")
        .cloned()
        .unwrap_or_else(|| "UTC".to_string())
}

/// Session `intervalstyle` value (default postgres).
fn resolve_session_interval_style(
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
fn enter_session_interval_style(
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> crate::sql::tz::IntervalStyleGuard {
    crate::sql::tz::enter_interval_style(resolve_session_interval_style(session))
}

/// Parse a libpq-style startup `options` string (`-c name=value`
/// repeated).
fn parse_options_param(s: &str) -> Vec<(String, String)> {
    // Tokenise on whitespace outside single quotes.
    let mut toks: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut quoted = false;
    for c in s.chars() {
        match c {
            '\'' => {
                quoted = !quoted;
            }
            c if c.is_whitespace() && !quoted => {
                if !cur.is_empty() {
                    toks.push(std::mem::take(&mut cur));
                }
            }
            c => cur.push(c),
        }
    }
    if !cur.is_empty() {
        toks.push(cur);
    }
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let t = &toks[i];
        if (t == "-c" || t == "--") && i + 1 < toks.len() {
            let pair = &toks[i + 1];
            if let Some(eq) = pair.find('=') {
                out.push((
                    pair[..eq].trim().to_ascii_lowercase(),
                    pair[eq + 1..].trim().trim_matches('"').to_string(),
                ));
            }
            i += 2;
        } else if let Some(rest) = t.strip_prefix("-c") {
            if let Some(eq) = rest.find('=') {
                out.push((
                    rest[..eq].trim().to_ascii_lowercase(),
                    rest[eq + 1..].trim().trim_matches('"').to_string(),
                ));
            }
            i += 1;
        } else {
            i += 1;
        }
    }
    out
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
fn seed_params_from_startup(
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
                | "idle_in_transaction_session_timeout"
                | "idle_session_timeout"
        ) {
            apply_startup_param(params, &lower, v);
        }
    }
}

/// Report timezone/style SETs to the client via ParameterStatus
/// (PostgreSQL reports these GUCs).
async fn feed_reported_params<C>(client: &mut C, pairs: &[(String, String)])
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

/// PostgreSQL 18.7 GUC names settable at session level by a user or
/// superuser, generated 2026-12-17 from `pg_settings WHERE context IN
/// ('user','superuser') on the PG 18.7 oracle in ~/bench/tools/pgserver
/// (scripts/review_limits7/pg_settings_dump.py), lower-cased and sorted;
/// the same names (original case) are in tests/pg_user_settable.txt.
/// fix: the round-1 hand list missed 38
/// of these (work_mem, jit, enable_*,...) — a compatibility regression
/// vs main/PG. Accepted-but-unimplemented names are stored for SHOW
/// with no effect, exactly as on main.
const PG_USER_SETTABLE_NAMES: &[&str] = &[
    "allow_in_place_tablespaces",
    "allow_system_table_mods",
    "application_name",
    "array_nulls",
    "backend_flush_after",
    "backslash_quote",
    "backtrace_functions",
    "bytea_output",
    "check_function_bodies",
    "client_connection_check_interval",
    "client_encoding",
    "client_min_messages",
    "commit_delay",
    "commit_siblings",
    "composite_type_mismatch",
    "compute_query_id",
    "constraint_exclusion",
    "cpu_index_tuple_cost",
    "cpu_operator_cost",
    "cpu_tuple_cost",
    "createrole_self_grant",
    "cursor_tuple_fraction",
    "datestyle",
    "deadlock_timeout",
    "debug_discard_caches",
    "debug_logical_replication_streaming",
    "debug_parallel_query",
    "debug_pretty_print",
    "debug_print_parse",
    "debug_print_plan",
    "debug_print_rewritten",
    "default_statistics_target",
    "default_table_access_method",
    "default_tablespace",
    "default_text_search_config",
    "default_toast_compression",
    "default_transaction_deferrable",
    "default_transaction_isolation",
    "default_transaction_read_only",
    "dynamic_library_path",
    "effective_cache_size",
    "effective_io_concurrency",
    "enable_async_append",
    "enable_bitmapscan",
    "enable_distinct_reordering",
    "enable_gathermerge",
    "enable_group_by_reordering",
    "enable_hashagg",
    "enable_hashjoin",
    "enable_incremental_sort",
    "enable_indexonlyscan",
    "enable_indexscan",
    "enable_material",
    "enable_memoize",
    "enable_mergejoin",
    "enable_nestloop",
    "enable_parallel_append",
    "enable_parallel_hash",
    "enable_partition_pruning",
    "enable_partitionwise_aggregate",
    "enable_partitionwise_join",
    "enable_presorted_aggregate",
    "enable_self_join_elimination",
    "enable_seqscan",
    "enable_sort",
    "enable_tidscan",
    "escape_string_warning",
    "event_triggers",
    "exit_on_error",
    "extension_control_path",
    "extra_float_digits",
    "file_copy_method",
    "from_collapse_limit",
    "geqo",
    "geqo_effort",
    "geqo_generations",
    "geqo_pool_size",
    "geqo_seed",
    "geqo_selection_bias",
    "geqo_threshold",
    "gin_fuzzy_search_limit",
    "gin_pending_list_limit",
    "hash_mem_multiplier",
    "icu_validation_level",
    "idle_in_transaction_session_timeout",
    "idle_session_timeout",
    "ignore_checksum_failure",
    "intervalstyle",
    "io_combine_limit",
    "jit",
    "jit_above_cost",
    "jit_dump_bitcode",
    "jit_expressions",
    "jit_inline_above_cost",
    "jit_optimize_above_cost",
    "jit_tuple_deforming",
    "join_collapse_limit",
    "lc_messages",
    "lc_monetary",
    "lc_numeric",
    "lc_time",
    "lo_compat_privileges",
    "local_preload_libraries",
    "lock_timeout",
    "log_duration",
    "log_error_verbosity",
    "log_executor_stats",
    "log_lock_failures",
    "log_lock_waits",
    "log_min_duration_sample",
    "log_min_duration_statement",
    "log_min_error_statement",
    "log_min_messages",
    "log_parameter_max_length",
    "log_parameter_max_length_on_error",
    "log_parser_stats",
    "log_planner_stats",
    "log_replication_commands",
    "log_statement",
    "log_statement_sample_rate",
    "log_statement_stats",
    "log_temp_files",
    "log_transaction_sample_rate",
    "logical_decoding_work_mem",
    "maintenance_io_concurrency",
    "maintenance_work_mem",
    "max_parallel_maintenance_workers",
    "max_parallel_workers",
    "max_parallel_workers_per_gather",
    "max_stack_depth",
    "md5_password_warnings",
    "min_parallel_index_scan_size",
    "min_parallel_table_scan_size",
    "output_plugin_libraries",
    "parallel_leader_participation",
    "parallel_setup_cost",
    "parallel_tuple_cost",
    "password_encryption",
    "plan_cache_mode",
    "quote_all_identifiers",
    "random_page_cost",
    "recursive_worktable_factor",
    "restrict_nonsystem_relation_kind",
    "row_security",
    "scram_iterations",
    "search_path",
    "seq_page_cost",
    "session_preload_libraries",
    "session_replication_role",
    "standard_conforming_strings",
    "statement_timeout",
    "stats_fetch_consistency",
    "synchronize_seqscans",
    "synchronous_commit",
    "tcp_keepalives_count",
    "tcp_keepalives_idle",
    "tcp_keepalives_interval",
    "tcp_user_timeout",
    "temp_buffers",
    "temp_file_limit",
    "temp_tablespaces",
    "timezone",
    "timezone_abbreviations",
    "trace_notify",
    "trace_sort",
    "track_activities",
    "track_cost_delay_timing",
    "track_counts",
    "track_functions",
    "track_io_timing",
    "track_wal_io_timing",
    "transaction_deferrable",
    "transaction_isolation",
    "transaction_read_only",
    "transaction_timeout",
    "transform_null_equals",
    "update_process_title",
    "vacuum_buffer_usage_limit",
    "vacuum_cost_delay",
    "vacuum_cost_limit",
    "vacuum_cost_page_dirty",
    "vacuum_cost_page_hit",
    "vacuum_cost_page_miss",
    "vacuum_failsafe_age",
    "vacuum_freeze_min_age",
    "vacuum_freeze_table_age",
    "vacuum_max_eager_freeze_failure_rate",
    "vacuum_multixact_failsafe_age",
    "vacuum_multixact_freeze_min_age",
    "vacuum_multixact_freeze_table_age",
    "vacuum_truncate",
    "wal_compression",
    "wal_consistency_checking",
    "wal_init_zero",
    "wal_recycle",
    "wal_sender_timeout",
    "wal_skip_threshold",
    "work_mem",
    "xmlbinary",
    "xmloption",
    "zero_damaged_pages",
];

/// Whether a `SET` parameter name is recognised (limits-batch,
///  L2-3; allowlist widened in per
/// ): PostgreSQL rejects unknown names with
/// `42704`, except custom variable classes (any name containing a
/// dot, e.g. `myapp.x`, `esuyo.consistency`), which are stored
/// verbatim. Accepted: every PG 18.7 user/superuser-settable GUC
/// (`PG_USER_SETTABLE_NAMES`), the special-GUC/long-form names main
/// accepted (`names` from SET NAMES, `role`, `session_authorization`,
/// `authorization` from SET SESSION AUTHORIZATION), the names this
/// server reports via SHOW (internal/postmaster context in PG), and
/// exactly the three settable `esuyo_*` knobs — other `esuyo_*` names
/// (read-only status values, startup-only knobs like
/// `esuyo_repl_insecure_loopback`) are rejected like any unknown
/// name. Names arrive lower-cased from `parse_set`.
fn accepted_set_name(name: &str) -> bool {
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
            | "in_hot_standby"
            | "integer_datetimes"
            | "max_index_keys"
            | "names"
            | "port"
            | "role"
            | "server_encoding"
            | "server_version"
            | "server_version_num"
            | "session_authorization"
    )
}

/// Reject unrecognised `SET` names with PostgreSQL's `42704`
/// (limits-batch, L2-3). Previously every name was silently
/// stored, so `SHOW nosuchparam` happily returned the stored value
/// and operators could believe a setting took effect when it did
/// not (e.g. `SET esuyo_repl_insecure_loopback = on`).
fn validate_set_names(pairs: &[(String, String)]) -> std::result::Result<(), ErrorInfo> {
    for (name, _) in pairs {
        if name == "is_superuser" {
            // Read-only GUC (PostgreSQL 55P02), maintained by the
            // server from the session role identity.
            return Err(err_info(
                "55P02",
                "parameter \"is_superuser\" cannot be changed".to_string(),
            ));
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
fn validate_style_params(pairs: &mut [(String, String)]) -> std::result::Result<(), ErrorInfo> {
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
fn decode_params_in_session_zone(
    portal: &Portal<PgStatement>,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> Result<(Vec<Value>, Vec<Option<u32>>), ErrorInfo> {
    let _guard = crate::sql::tz::enter_zone(&resolve_session_zone_name(session));
    let _style_guard = enter_session_interval_style(session);
    decode_params(portal)
}

fn resolve_timestamp_precision(session: &Arc<std::sync::Mutex<SessionState>>) -> usize {
    let raw = lock_session(session)
        .params
        .get("esuyo_timestamp_precision")
        .cloned();
    match raw.as_deref() {
        Some("9") => 9,
        _ => 6,
    }
}

/// Operator-set safety limits (per-statement materialisation budget
/// and result-memory guard): an operator-set positive value is a
/// safety ceiling. A non-superuser session may lower it (a smaller
/// positive value) or reset it to the operator value, but may not
/// raise it or disable it with `0`; superusers are unrestricted.
/// When the operator value is `0` (no limit set) there is no ceiling
/// and any session value is allowed. The superuser test uses the
/// session's effective current user (live identity), so
/// `SET ROLE plain` from a superuser login is gated exactly like a
/// plain login, matching PostgreSQL's SUSET handling.
fn safety_limit_operator(inner: &ServerInner, name: &str) -> Option<u64> {
    match name {
        "esuyo_query_memory_limit" => Some(inner.config.query_memory_limit_bytes),
        "esuyo_result_memory_limit" => Some(inner.config.result_memory_limit_bytes),
        _ => None,
    }
}

fn safety_limit_raises(operator: u64, value: &str) -> bool {
    if operator == 0 || value.eq_ignore_ascii_case("DEFAULT") {
        return false;
    }
    match crate::sql::mem_budget::parse_limit(value) {
        Some(0) => true,
        Some(v) => v > operator,
        None => false,
    }
}

fn session_is_superuser_live(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> bool {
    let sid = lock_session(session).seq_session_id;
    inner.engine.session_is_superuser(sid)
}

/// Reject a session `SET`/`SET LOCAL` that would raise or disable an
/// operator-set safety limit from a non-superuser session, with
/// PostgreSQL's SUSET error (42501, `permission denied to set
/// parameter "..."`).
fn validate_safety_limit_sets(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
    pairs: &[(String, String)],
) -> std::result::Result<(), ErrorInfo> {
    if !pairs
        .iter()
        .any(|(name, _)| safety_limit_operator(inner, name).is_some())
    {
        return Ok(());
    }
    if session_is_superuser_live(inner, session) {
        return Ok(());
    }
    for (name, value) in pairs {
        if let Some(operator) = safety_limit_operator(inner, name) {
            if safety_limit_raises(operator, value) {
                return Err(err_info(
                    "42501",
                    format!("permission denied to set parameter \"{name}\""),
                ));
            }
        }
    }
    Ok(())
}

/// Drop stored session overrides that would raise/disable a safety
/// limit for a non-superuser session. Covers values seeded from the
/// startup packet (`options=-c ...`) and values stored while the
/// session identity was still a superuser (e.g. a gateway backend
/// connection later re-authenticated to a plain role). The resolve
/// functions below clamp as a backstop.
fn scrub_safety_limit_params(inner: &ServerInner, session: &Arc<std::sync::Mutex<SessionState>>) {
    let sid = {
        let guard = lock_session(session);
        if !guard.params.contains_key("esuyo_query_memory_limit")
            && !guard.params.contains_key("esuyo_result_memory_limit")
        {
            return;
        }
        guard.seq_session_id
    };
    if inner.engine.session_is_superuser(sid) {
        return;
    }
    let mut guard = lock_session(session);
    for name in ["esuyo_query_memory_limit", "esuyo_result_memory_limit"] {
        let Some(operator) = safety_limit_operator(inner, name) else {
            continue;
        };
        let raises = guard
            .params
            .get(name)
            .is_some_and(|v| safety_limit_raises(operator, v));
        if raises {
            guard.params.remove(name);
        }
    }
}

/// Effective per-statement materialisation budget: a session
/// `SET esuyo_query_memory_limit` overrides the server default,
/// clamped to the operator ceiling for non-superuser sessions.
fn resolve_query_memory_limit(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> u64 {
    let (raw, sid) = {
        let guard = lock_session(session);
        (
            guard.params.get("esuyo_query_memory_limit").cloned(),
            guard.seq_session_id,
        )
    };
    // `set_config(...)` writes land in the session GUC store (#176).
    let raw = inner
        .engine
        .session_guc_get(sid, "esuyo_query_memory_limit")
        .or(raw);
    let operator = inner.config.query_memory_limit_bytes;
    match raw.as_deref().and_then(crate::sql::mem_budget::parse_limit) {
        Some(v)
            if operator > 0
                && (v == 0 || v > operator)
                && !inner.engine.session_is_superuser(sid) =>
        {
            operator
        }
        Some(v) => v,
        None => operator,
    }
}

/// Effective per-query result memory budget: a session
/// `SET esuyo_result_memory_limit` overrides the server default,
/// clamped to the operator ceiling for non-superuser sessions.
fn resolve_result_memory_limit(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> u64 {
    let (raw, sid) = {
        let guard = lock_session(session);
        (
            guard.params.get("esuyo_result_memory_limit").cloned(),
            guard.seq_session_id,
        )
    };
    // `set_config(...)` writes land in the session GUC store (#176).
    let raw = inner
        .engine
        .session_guc_get(sid, "esuyo_result_memory_limit")
        .or(raw);
    let operator = inner.config.result_memory_limit_bytes;
    match raw.as_deref().and_then(parse_result_memory_limit_value) {
        Some(v)
            if operator > 0
                && (v == 0 || v > operator)
                && !inner.engine.session_is_superuser(sid) =>
        {
            operator
        }
        Some(v) => v,
        None => operator,
    }
}

/// Approximate retained bytes of a materialised `ResultSet`. Symbol
/// columns are dictionary-encoded: their arena is shared with the
/// statement's snapshot, so only the per-row ids count here. Used by
/// the `53200` guard for shapes that cannot be streamed. The guard
/// runs *after* `ResultSet` construction: it rejects oversized results
/// but does not bound the memory spent building them.
fn estimate_result_set_bytes(rs: &ResultSet) -> u64 {
    use crate::ResultColumn as RC;
    let mut bytes = 0u64;
    for col in &rs.columns {
        let n = col.len() as u64;
        bytes += match col {
            RC::Bool(_) => n * std::mem::size_of::<Option<bool>>() as u64,
            RC::Short(_) => n * std::mem::size_of::<Option<i16>>() as u64,
            RC::Int(_) => n * std::mem::size_of::<Option<i32>>() as u64,
            RC::Long(_) => n * std::mem::size_of::<Option<i64>>() as u64,
            RC::Real(_) => n * std::mem::size_of::<Option<f32>>() as u64,
            RC::Float(_) => n * std::mem::size_of::<Option<f64>>() as u64,
            RC::Timestamp(_) | RC::Date(_) | RC::Time(_) | RC::TimestampTz(_) => {
                n * std::mem::size_of::<Option<i64>>() as u64
            }
            RC::Interval(_) => n * std::mem::size_of::<Option<crate::sql::tz::PgInterval>>() as u64,
            RC::Numeric(_) => n * (std::mem::size_of::<Option<crate::Decimal>>() as u64 + 16),
            RC::Text(v) => v
                .iter()
                .map(|s| {
                    std::mem::size_of::<Option<String>>() as u64
                        + s.as_ref().map_or(0, |s| s.len() as u64)
                })
                .sum(),
            RC::Symbol { ids, .. } => ids.len() as u64 * std::mem::size_of::<Option<u32>>() as u64,
            RC::Uuid(_) => n * std::mem::size_of::<Option<crate::uuid::Uuid>>() as u64,
        };
    }
    bytes
}

/// Build the exact `RowDescription` fields a materialised result would
/// report for the streaming SELECT, from the plan's output names/types.
fn fields_from_select_plan(
    sel: &crate::sql::plan::SelectPlan,
    format: Option<&Format>,
) -> Vec<FieldInfo> {
    sel.output_names()
        .into_iter()
        .zip(sel.output_types())
        .enumerate()
        .map(|(i, (name, ty))| {
            // D7: prepared statements build RowDescription from the plan
            // (no materialised ResultSet), so consult the catalog view
            // definition here as well. Honour binary for OIDs with a real
            // encoder; the rest stay text-only.
            if let Some(oid) = crate::sql::pg_catalog_schema::wire_oid_for_column(&name, ty) {
                let pg_ty = Type::from_oid(oid).unwrap_or(Type::TEXT);
                return FieldInfo::new(name, None, None, pg_ty, d7_field_format(oid, format, i))
                    .with_type_size(-1)
                    .with_type_modifier(-1);
            }
            let (pg_ty, typlen) = match ty {
                SqlType::Bool => (Type::BOOL, 1),
                SqlType::Short => (Type::INT2, 2),
                SqlType::Int => (Type::INT4, 4),
                SqlType::Long => (Type::INT8, 8),
                SqlType::Real => (Type::FLOAT4, 4),
                SqlType::Float => (Type::FLOAT8, 8),
                SqlType::Numeric(_) => (Type::NUMERIC, -1),
                SqlType::Symbol | SqlType::Null => (Type::VARCHAR, -1),
                SqlType::Text => (Type::TEXT, -1),
                SqlType::Timestamp => (Type::TIMESTAMP, 8),
                SqlType::Date => (Type::DATE, 4),
                SqlType::Time => (TYPE_TIME, 8),
                SqlType::TimestampTz => (TYPE_TIMESTAMPTZ, 8),
                SqlType::Interval => (TYPE_INTERVAL, 16),
                SqlType::Uuid => (Type::UUID, 16),
                SqlType::Json => (Type::JSON, -1),
                SqlType::Jsonb => (Type::JSONB, -1),
                SqlType::Array(oid) => (Type::from_oid(oid).unwrap_or(Type::TEXT_ARRAY), -1),
                SqlType::TypedText(oid, _) => (
                    Type::from_oid(oid).unwrap_or(Type::VARCHAR),
                    if oid == 19 {
                        64
                    } else if oid == 22 || oid == 30 {
                        -2
                    } else {
                        -1
                    },
                ),
            };
            let typmod = match ty {
                SqlType::Numeric(tm) => tm,
                SqlType::TypedText(_, tm) => tm,
                _ => -1,
            };
            FieldInfo::new(
                name,
                None,
                None,
                pg_ty,
                field_format_for_type(ty, format, i),
            )
            .with_type_size(typlen)
            .with_type_modifier(typmod)
        })
        .collect()
}

/// Cheap text-only pre-filter for the streaming attempt. Avoids
/// parse+plan work for statements that clearly need full
/// materialisation, keeping their latency unchanged. Conservative:
/// a false positive only means an unnecessary parse+plan, never a
/// wrong answer. Quoted strings, delimited identifiers and comments
/// are skipped so keywords inside them are not mistaken for clauses.
fn text_can_stream_select(sql: &str) -> bool {
    let b = sql.as_bytes();
    let mut i = 0usize;
    let mut selects = 0usize;
    let word = |s: &[u8], at: usize, w: &[u8]| -> bool {
        s.get(at..at + w.len())
            .is_some_and(|c| c.eq_ignore_ascii_case(w))
            && s.get(at + w.len())
                .is_none_or(|c| !c.is_ascii_alphanumeric() && *c != b'_')
            && (at == 0 || !s[at - 1].is_ascii_alphanumeric() && s[at - 1] != b'_')
    };
    let blockers: &[&[u8]] = &[
        b"order",
        b"group",
        b"having",
        b"distinct",
        b"union",
        b"intersect",
        b"except",
        b"join",
        b"over",
        b"sample",
        b"latest",
    ];
    while i < b.len() {
        match b[i] {
            b'\'' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\'' {
                        if b.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'"' {
                        if b.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(b.len());
            }
            c if c.is_ascii_alphabetic() => {
                if word(b, i, b"select") {
                    selects += 1;
                    if selects > 1 {
                        return false;
                    }
                    i += 6;
                    continue;
                }
                if blockers.iter().any(|w| word(b, i, w)) {
                    return false;
                }
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    selects == 1
}

/// Run the read preflight shared with the materialised SELECT path.
/// A failure (e.g. the Raft linearizable-read gate refusing a stale or
/// deposed leader) makes the streaming arm decline, so the normal path
/// reports the exact same error instead of serving the query.
fn select_preflight(gate: impl FnOnce() -> Result<(), crate::Error>) -> bool {
    gate().is_ok()
}

/// Try to answer a SELECT by streaming from partition snapshots.
/// Returns `None` for every non-SELECT statement, every shape that
/// needs full materialisation, every parse/plan error (so the normal
/// path produces the canonical error), and every in-memory table.
async fn try_stream_select_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    session: &Arc<std::sync::Mutex<SessionState>>,
    sql: &str,
    params: Option<&(Vec<Value>, Vec<Option<u32>>)>,
    result_format: Option<&Format>,
    started: std::time::Instant,
) -> Option<Response>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if !text_can_stream_select(sql) {
        return None;
    }
    let engine = &inner.engine;
    {
        let zone_name = resolve_session_zone_name(session);
        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
        engine.maybe_matview_auto_refresh(sql);
    }
    let (stmt, extras) = match params {
        Some((values, hints)) => {
            match crate::sql::pg_compat::parse_one_with_params(engine, sql, values, hints) {
                Ok(v) => v,
                Err(_) => return None,
            }
        }
        None => match engine.parse_one(sql) {
            Ok(v) => v,
            Err(_) => return None,
        },
    };
    let ts_cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = match crate::sql::plan::plan_statement(engine, &stmt, ts_cursor.clone()) {
        Ok(p) => p,
        Err(_) => return None,
    };
    if crate::sql::ts_syntax::lock_cursor(&ts_cursor)
        .finish()
        .is_err()
    {
        return None;
    }
    let sel = match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::SelectStreamScanner::supports(sel)
                    && sel.table.as_deref().is_some_and(|t| {
                        engine.lookup_table(t).is_ok_and(|h| !h.is_in_memory())
                    }) =>
            {
                sel.as_ref().clone()
            }
            _ => return None,
        },
        _ => return None,
    };
    {
        let sid = lock_session(session).seq_session_id;
        let tables: Vec<String> = sel.table.iter().cloned().collect();
        if !engine.session_may_select(sid, &tables) {
            return None;
        }
        // Full plan-privilege check (column-level included): decline
        // to the materialised path, which produces the canonical
        // 42501 error.
        if engine
            .check_plan_privileges_for_session(sid, &plan)
            .is_err()
        {
            return None;
        }
    }

    // The streaming arm must not bypass the preflight the normal SELECT
    // path runs before it touches any table. Currently that is the Raft
    // linearizable-leader-read gate (`ensure_leader_read_blocking`,
    // including the failed-stop refusal). Declining on failure lets the
    // ordinary path emit the exact canonical error, so a streamed query
    // can never be served when the materialised one would be refused.
    // Statement timeout/cancel are handled by the armed token below
    // (checked by the scanner between chunks and by the producer while
    // it waits for a slow client), and the failed-transaction guard runs
    // in `handle_sql_inner` before this function is ever called.
    let preflight_engine = engine.clone();
    let preflight = tokio::task::spawn_blocking(move || {
        select_preflight(|| {
            #[cfg(feature = "server")]
            if let Some(rt) = preflight_engine.raft_runtime() {
                return rt.ensure_leader_read_blocking();
            }
            Ok(())
        })
    })
    .await;
    if !matches!(preflight, Ok(true)) {
        return None;
    }

    let permit = select_out::try_producer_permit()?;
    let fields = fields_from_select_plan(&sel, result_format);
    let dict = engine.symbol_snapshot();
    let now_ns = crate::sql::value::now_ns();
    // Arm only once a streamable shape has been confirmed, so a
    // fallback statement is cancelled exactly as before.
    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();
    let scanner_sid = lock_session(session).seq_session_id;
    let scanner_zone = resolve_session_zone_name(session);
    let scanner_iv = resolve_session_interval_style(session);
    let scanner = match crate::sql::stmt_context::StmtContext::capture_with_engine_statement(
        engine,
        scanner_sid,
        Some(&scanner_zone),
        Some(scanner_iv),
        || {
            crate::sql::exec::SelectStreamScanner::new(
                engine.clone(),
                sel,
                dict,
                now_ns,
                Some(token),
                SELECT_STREAM_CHUNK_ROWS,
            )
        },
    ) {
        Ok(s) => s,
        Err(_) => {
            arming.abort();
            return None;
        }
    };
    let schema = Arc::new(fields.clone());
    // Owned by the stream: one SELECT statement is recorded when the
    // stream finishes (success), or when it surfaces an error/cancel.
    let metrics = StreamStatementRecorder::new(
        inner.engine.metrics_registry(),
        crate::ops::StatementKind::Select,
        started,
    );
    let digits = resolve_timestamp_precision(session);
    let stream = select_out::start_select_stream(
        scanner,
        fields,
        arming,
        permit,
        metrics,
        digits,
        scanner_iv,
        Some(session.clone()),
    );
    let mut resp = QueryResponse::new(schema, stream);
    resp.set_command_tag("SELECT");
    Some(Response::Query(resp))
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

struct CancelShared {
    /// Weak on purpose: the watcher task owns `Arc<CancelShared>`,
    /// so a strong handle here would be a self-sustaining cycle
    /// (task → shared → handle → sender → receiver in task) that
    /// leaks the task forever when a client disconnects mid-cycle.
    /// When every strong `ConnectionHandle` ref is gone (manager +
    /// session extensions dropped) the watcher exits.
    handle: std::sync::Weak<ConnectionHandle>,
    current: std::sync::Mutex<Option<Arc<CancelToken>>>,
    /// A cancel latched while a cycle was in flight but before its
    /// statement armed a token (Parse/Bind gap, pipeline interleave).
    pending: AtomicBool,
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
    fn new(handle: Arc<ConnectionHandle>) -> Self {
        CancelShared {
            handle: Arc::downgrade(&handle),
            current: std::sync::Mutex::new(None),
            pending: AtomicBool::new(false),
            in_flight: AtomicBool::new(false),
            last_active: std::sync::Mutex::new(std::time::Instant::now()),
            watcher: std::sync::Mutex::new(None),
        }
    }

    fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        m.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn touch(&self) {
        *Self::lock(&self.last_active) = std::time::Instant::now();
    }

    /// Clear the registered current token (statement finished).
    fn clear(&self) {
        Self::lock(&self.current).take();
    }

    /// Mark a protocol cycle in flight and make sure a watcher is
    /// running to observe cancels during it. Restarting the watcher
    /// here (not only at arm time) covers a connection whose watcher
    /// idle-exited before this cycle, and a cancel landing in the
    /// Parse/Bind gap before any statement arms a token.
    fn begin_cycle(self: &Arc<Self>) {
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
fn cancel_cycle_start<C>(client: &C)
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
fn cancel_cycle_end<C>(client: &C)
where
    C: ClientInfo,
{
    if let Some(s) = cancel_shared(client) {
        s.end_cycle();
    }
}

/// A per-statement cancellation token plus the connection's shared
/// cancel-routing state it is registered with.
struct QueryCancel {
    token: Arc<CancelToken>,
    shared: Option<Arc<CancelShared>>,
}

impl QueryCancel {
    /// Disarm this statement (finished; a later CancelRequest must
    /// not cancel this statement's token — while the cycle is still
    /// in flight it latches for the next statement of the cycle,
    /// and at ReadyForQuery the latch is cleared).
    fn abort(mut self) {
        if let Some(s) = self.shared.take() {
            let mut g = CancelShared::lock(&s.current);
            if g.as_ref().is_some_and(|t| Arc::ptr_eq(t, &self.token)) {
                g.take();
            }
        }
    }
}

async fn arm_query_cancel<C>(client: &C, timeout_ms: u64) -> QueryCancel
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
async fn arm_query_cancel_with_timeout<C>(client: &C, timeout: Option<Duration>) -> QueryCancel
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
const CANCEL_GRACE: Duration = Duration::from_secs(30);

async fn await_blocking_with_grace<T>(
    mut handle: tokio::task::JoinHandle<T>,
    token: &CancelToken,
) -> Result<T, ErrorInfo> {
    let mut cancelled_since: Option<std::time::Instant> = None;
    loop {
        tokio::select! {
            r = &mut handle => {
                return r.map_err(|_| err_info("XX000", "internal engine error".to_string()));
            }
            _ = tokio::time::sleep(Duration::from_millis(25)) => {
                if token.is_cancelled() {
                    let since = *cancelled_since.get_or_insert_with(std::time::Instant::now);
                    if since.elapsed() >= CANCEL_GRACE {
                        return Err(match token.check() {
                            Err(e) => map_engine_error(&e),
                            Ok(()) => err_info(
                                "57014",
                                "canceling statement due to statement timeout".to_string(),
                            ),
                        });
                    }
                }
            }
        }
    }
}

/// How many times a statement that failed with a typed
/// `Error::SchemaChanged` is retried inside the server (review
/// fix 2). SchemaChanged is raised only BEFORE anything is
/// written (fresh-handle rechecks / retired-handle check), so
/// re-running the statement — which re-looks-up the table and
/// re-plans — is safe; the client never sees the 40001. The bound
/// keeps a pathological schema-churn loop finite.
const SCHEMA_CHANGED_RETRIES: u32 = 16;

/// Only INSERT statements are safely retried on `SchemaChanged`
/// inside the server (review fix 2: live INSERT storms during ALTER).
/// UPDATE/DELETE racing ALTER/DROP/RENAME/TRUNCATE must surface the
/// documented retryable `40001` to the client instead of silently
/// re-running against the new handle (review N2).
fn schema_changed_retry_allowed(sql: &str) -> bool {
    let s = strip_leading_comments(sql);
    let word_end = s
        .find(|c: char| !(c.is_ascii_alphabetic() || c == '_'))
        .unwrap_or(s.len());
    s[..word_end].eq_ignore_ascii_case("insert")
}

/// Typed failure of one blocking engine run: either the engine's
/// own error (variant preserved, so callers can distinguish
/// `SchemaChanged` from a same-SQLSTATE `OutcomeUnknown`) or a
/// pg-layer failure (join error / cancel grace expiry).
enum EngineRunError {
    Engine(EngineError),
    Info(Box<ErrorInfo>),
}

impl EngineRunError {
    fn into_info(self) -> ErrorInfo {
        match self {
            EngineRunError::Engine(e) => map_engine_error(&e),
            EngineRunError::Info(info) => *info,
        }
    }

    fn is_schema_changed(&self) -> bool {
        matches!(self, EngineRunError::Engine(EngineError::SchemaChanged(_)))
    }
}

/// Focused lane for write statements (#45): INSERT/COPY/COMMIT work
/// runs on a small dedicated runtime (`esuyo-writer` threads)
/// instead of the shared runtime's blocking pool, so the
/// append + WAL ack path never queues behind reader `spawn_blocking`
/// tasks.  CPU reservation against the scans themselves is the
/// other half of the step — the capped, niced scan pool in
/// `sql::exec` — while this lane guarantees the writer thread is
/// never waiting for a *thread* behind reader work, and makes the
/// writer thread identifiable in thread-state profiles.
/// `ESUYO_WRITER_LANE=0` disables the whole step (A/B knob);
/// failure to build the lane falls back to the shared pool.
fn build_writer_lane() -> Option<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("esuyo-writer")
        .thread_stack_size(64 * 1024 * 1024)
        .max_blocking_threads(32)
        .enable_all()
        .build()
        .ok()
}

fn writer_lane_handle() -> Option<tokio::runtime::Handle> {
    static LANE: std::sync::OnceLock<Option<tokio::runtime::Runtime>> = std::sync::OnceLock::new();
    LANE.get_or_init(build_writer_lane)
        .as_ref()
        .map(|rt| rt.handle().clone())
}

/// Spawn `f` on the writer lane when `write` and the lane is
/// enabled and built; otherwise on the shared runtime's blocking
/// pool (the historical path).
fn spawn_engine_blocking<F, T>(write: bool, f: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    if write && crate::delete_sched::writer_lane_enabled() {
        if let Some(handle) = writer_lane_handle() {
            return handle.spawn_blocking(f);
        }
    }
    tokio::task::spawn_blocking(f)
}

/// True for statements whose execution is the write path the #45
/// lane protects (append + WAL ack): first keyword INSERT, UPDATE,
/// DELETE, MERGE, COPY or TRUNCATE (after leading comments).
/// Misclassification is scheduling-only — a WITH…INSERT that reads
/// as "WITH" runs on the shared pool as today, never incorrectly.
fn is_write_statement(sql: &str) -> bool {
    let (word, _) = first_word(strip_leading_comments(sql));
    matches!(
        word.as_str(),
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "COPY" | "TRUNCATE"
    )
}

async fn run_engine_blocking_typed<F>(
    engine: Arc<Engine>,
    token: Arc<CancelToken>,
    f: F,
) -> Result<QueryResult, EngineRunError>
where
    F: FnOnce(Arc<Engine>) -> crate::Result<QueryResult> + Send + 'static,
{
    run_engine_blocking_typed_lane(engine, token, f, false).await
}

async fn run_engine_blocking_typed_lane<F>(
    engine: Arc<Engine>,
    token: Arc<CancelToken>,
    f: F,
    write: bool,
) -> Result<QueryResult, EngineRunError>
where
    F: FnOnce(Arc<Engine>) -> crate::Result<QueryResult> + Send + 'static,
{
    let pid = BACKEND_PID.try_get().unwrap_or(0);
    let handle = spawn_engine_blocking(write, move || {
        // `pg_backend_pid()` is evaluated inside `f` on this thread.
        crate::sql::sessions::set_current_pid(pid);
        f(engine)
    });
    match await_blocking_with_grace(handle, &token).await {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(e)) => Err(EngineRunError::Engine(e)),
        Err(info) => Err(EngineRunError::Info(Box::new(info))),
    }
}

async fn run_engine_blocking<F>(
    engine: Arc<Engine>,
    token: Arc<CancelToken>,
    f: F,
) -> Result<QueryResult, ErrorInfo>
where
    F: FnOnce(Arc<Engine>) -> crate::Result<QueryResult> + Send + 'static,
{
    run_engine_blocking_typed(engine, token, f)
        .await
        .map_err(EngineRunError::into_info)
}

/// ROLLBACK TO [SAVEPOINT] is the one statement PostgreSQL accepts in
/// the aborted state that recovers back to in-transaction. pgwire's
/// `_on_query`/`_on_execute` snapshot the transaction status before
/// `do_query` runs and map `TransactionStart` from the Error state
/// back to Error, so a rollback-to handled there can never clear the
/// aborted state on the wire. Clear it on the client *before* pgwire
/// snapshots it; the statement itself then answers as a plain
/// Execution("ROLLBACK") in the Transaction state and the
/// ReadyForQuery byte ('T') is correct on both protocol paths.
fn clear_aborted_for_rollback_to<C>(client: &mut C, sql: &str)
where
    C: ClientInfo,
{
    if matches!(classify(sql), SessionCmd::RollbackToSavepoint(_))
        && client.transaction_status() == TransactionStatus::Error
    {
        client.set_transaction_status(TransactionStatus::Transaction);
    }
}

// The connection's synthetic backend pid, carried across the await
// boundary until the engine call is handed to a `spawn_blocking` thread,
// where it becomes a thread-local for `pg_backend_pid()`.
tokio::task_local! {
    static BACKEND_PID: i32;
}

/// Metrics wrapper around [`handle_sql_inner`]: session-level
/// statements (SET/SHOW/BEGIN/…) are answered in the pg layer and
/// never reach the engine, so they are recorded here; engine
/// statements (`SessionCmd::Other`) are recorded by
/// `Engine::execute*` instead. COPY FROM is recorded at CopyDone
/// (rows committed + latency). Streamed SELECT and streamed COPY TO
/// are recorded by [`StreamStatementRecorder`], which the response
/// stream owns and completes on drop; non-streamable COPY TO still
/// goes through an engine SELECT and is recorded there.
async fn handle_sql<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    sql: &str,
    params: Option<(Vec<Value>, Vec<Option<u32>>)>,
    result_format: Option<&Format>,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let started = std::time::Instant::now();
    let backend_pid = client.pid_and_secret_key().0;
    // Single source of truth for backend identity: the BackendKeyData
    // pid from `pid_and_secret_key()` is also what `pg_backend_pid()`
    // reports, what CancelRequest uses, and what we register here for
    // pg_stat_activity / pg_cancel_backend / pg_terminate_backend.
    // (SCRAM assigns the pid after startup, so registration must be
    // lazy.)
    register_pg_session(client);
    let sessions = crate::sql::sessions::registry();
    if sessions.is_terminated(backend_pid) {
        return Response::Error(Box::new(err_info(
            "57014",
            "terminating connection due to administrator command".into(),
        )));
    }
    sessions.set_query(backend_pid, sql);
    let session_kind = match classify(sql) {
        SessionCmd::Set(_) | SessionCmd::SetLocal(_) | SessionCmd::RoleSet(_) => {
            Some(crate::ops::StatementKind::Set)
        }
        SessionCmd::Reset(_) => Some(crate::ops::StatementKind::Reset),
        SessionCmd::Show(_) | SessionCmd::ShowAll => Some(crate::ops::StatementKind::Show),
        SessionCmd::Begin | SessionCmd::LockTable { .. } | SessionCmd::Savepoint(_) => {
            Some(crate::ops::StatementKind::Begin)
        }
        SessionCmd::Commit | SessionCmd::ReleaseSavepoint(_) => {
            Some(crate::ops::StatementKind::Commit)
        }
        SessionCmd::Rollback | SessionCmd::RollbackToSavepoint(_) => {
            Some(crate::ops::StatementKind::Rollback)
        }
        SessionCmd::DiscardAll
        | SessionCmd::DiscardOther(_)
        | SessionCmd::Deallocate(_)
        | SessionCmd::Declare { .. }
        | SessionCmd::Fetch { .. }
        | SessionCmd::Move { .. }
        | SessionCmd::Close(_)
        | SessionCmd::Listen(_)
        | SessionCmd::Unlisten(_)
        | SessionCmd::Notify { .. }
        | SessionCmd::ListenBad(_) => Some(crate::ops::StatementKind::Other),
        SessionCmd::CopyBad(..) | SessionCmd::Unsupported(_) => {
            Some(crate::ops::StatementKind::Other)
        }
        SessionCmd::CopyIn(_) | SessionCmd::CopyOut(_) | SessionCmd::Other => None,
    };
    let resp = BACKEND_PID
        .scope(
            backend_pid,
            handle_sql_inner(inner, client, sql, params, result_format, started),
        )
        .await;
    // Drain WARNINGs queued engine-side during the statement
    // (non-transactional statements inside a block) and send them
    // before the caller feeds the response, so clients see the
    // notice ahead of the command-complete for the statement that
    // caused it.
    let is_error = matches!(resp, Response::Error(_));
    let mut idle_state = "idle";
    {
        let session = session_state(client, &inner.engine);
        let sid = lock_session(&session).seq_session_id;
        for notice in inner.engine.explicit_tx_drain_notices(sid) {
            send_notice(client, "01000", &notice).await;
        }
        if inner.engine.explicit_tx_is_active(sid) {
            if is_error {
                inner.engine.explicit_tx_mark_aborted(sid);
            }
            // PostgreSQL stays in the aborted state for every later
            // statement until COMMIT/ROLLBACK, not just the failed one.
            idle_state = if inner.engine.explicit_tx_is_aborted(sid) {
                "idle in transaction (aborted)"
            } else {
                "idle in transaction"
            };
        }
    }
    if let Some(kind) = session_kind {
        inner
            .engine
            .metrics_registry()
            .record_statement(kind, is_error, started.elapsed(), 0);
    }
    sessions.set_idle_state(backend_pid, idle_state);
    resp
}

/// One streamed statement's metrics, owned by the response stream and
/// completed when that stream is dropped. Streamed SELECT and COPY TO
/// never reach `Engine::execute*`, so without this their statement
/// count, error counter and latency histogram entries are lost.
///
/// `fail()` marks the stream as having surfaced an error (including a
/// cancel/timeout reported as SQLSTATE 57014); otherwise the statement
/// is recorded as a success. Dropping records exactly one statement
/// over the full stream lifetime, matching the engine paths that time
/// a statement from entry to completion. `dismiss()` is used by COPY
/// TO shapes that fall back to the engine SELECT, which already
/// records the statement itself.
pub(crate) struct StreamStatementRecorder {
    registry: Arc<crate::ops::MetricsRegistry>,
    kind: crate::ops::StatementKind,
    started: std::time::Instant,
    failed: std::cell::Cell<bool>,
    dismissed: std::cell::Cell<bool>,
}

impl StreamStatementRecorder {
    pub(crate) fn new(
        registry: Arc<crate::ops::MetricsRegistry>,
        kind: crate::ops::StatementKind,
        started: std::time::Instant,
    ) -> Self {
        Self {
            registry,
            kind,
            started,
            failed: std::cell::Cell::new(false),
            dismissed: std::cell::Cell::new(false),
        }
    }

    /// Mark this statement as failed (an error was surfaced to the
    /// client, including a cancel or statement timeout).
    pub(crate) fn fail(&self) {
        self.failed.set(true);
    }

    /// Do not record on drop: the engine path records this statement.
    pub(crate) fn dismiss(&self) {
        self.dismissed.set(true);
    }
}

impl Drop for StreamStatementRecorder {
    fn drop(&mut self) {
        if !self.dismissed.get() {
            self.registry
                .record_statement(self.kind, self.failed.get(), self.started.elapsed(), 0);
        }
    }
}

/// Log preview for one statement: first 500 chars, but truncated at
/// the first standalone `PASSWORD` keyword so `CREATE/ALTER ROLE...
/// PASSWORD '<pw>'` literals never reach the log in plaintext.
/// (A false positive — e.g. the word inside a string literal — only
/// shortens the log line.)
fn sql_preview_for_log(sql: &str) -> String {
    let preview: String = sql.chars().take(500).collect();
    let lower = preview.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut search_from = 0;
    while let Some(rel) = lower[search_from..].find("password") {
        let start = search_from + rel;
        let end = start + "password".len();
        let before_ok =
            start == 0 || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
        let after_ok =
            end >= bytes.len() || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_');
        if before_ok && after_ok {
            return format!("{}<redacted>", &preview[..start]);
        }
        search_from = end;
    }
    preview
}

/// Whether `sql` is a `BACKUP TO '<dir>' …` statement (leading
/// comments/whitespace ignored). BACKUP is a server-side directory
/// operation, so the pg layer restricts it to the configured admin
/// user before it ever reaches the engine.
fn sql_is_backup(sql: &str) -> bool {
    let mut s = sql.trim_start();
    loop {
        if let Some(rest) = s.strip_prefix("--") {
            s = match rest.find('\n') {
                Some(pos) => rest[pos + 1..].trim_start(),
                None => return false,
            };
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(pos) => s = rest[pos + 2..].trim_start(),
                None => return false,
            }
        } else {
            break;
        }
    }
    let word: String = s
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == '_')
        .collect();
    word.eq_ignore_ascii_case("BACKUP")
}

/// Execute one statement (simple or extended) and produce a single
/// `Response`. Session statements are answered here.
/// Build a bounded LIMIT/OFFSET window over a DECLARE'd query. One FETCH
/// materialises at most `count` rows, so a named cursor never holds the
/// whole result set in memory.
fn cursor_window_sql(query: &str, pos: usize, amount: FetchAmount) -> String {
    let inner = query.trim().trim_end_matches(';').trim();
    let upper = inner.to_ascii_uppercase();
    let has_window =
        upper.contains(" LIMIT ") || upper.contains(" OFFSET ") || upper.contains("FETCH FIRST");
    // Keep placeholders at the top level: parameter substitution inside a
    // derived table can lose the bound Value's type. Append LIMIT/OFFSET to
    // the original query whenever it has none of its own.
    if !has_window {
        let mut out = inner.to_string();
        match amount {
            FetchAmount::All => {}
            FetchAmount::Next => out.push_str(" LIMIT 1"),
            FetchAmount::Count(n) => out.push_str(&format!(" LIMIT {n}")),
        }
        if pos > 0 {
            out.push_str(&format!(" OFFSET {pos}"));
        }
        return out;
    }
    let offset = if pos > 0 {
        format!(" OFFSET {pos}")
    } else {
        String::new()
    };
    match amount {
        FetchAmount::All => format!("SELECT * FROM ({inner}) AS esuyo_cursor{offset}"),
        FetchAmount::Next => {
            format!("SELECT * FROM ({inner}) AS esuyo_cursor LIMIT 1{offset}")
        }
        FetchAmount::Count(n) => {
            format!("SELECT * FROM ({inner}) AS esuyo_cursor LIMIT {n}{offset}")
        }
    }
}

/// Non-HOLD cursors die at COMMIT; ROLLBACK closes even WITH HOLD cursors.
fn drop_cursors_at_commit(session: &std::sync::Mutex<SessionState>) {
    lock_session(session).cursors.retain(|_, c| c.hold);
}

fn drop_all_cursors(session: &std::sync::Mutex<SessionState>) {
    lock_session(session).cursors.clear();
}

async fn handle_sql_inner<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    sql: &str,
    params: Option<(Vec<Value>, Vec<Option<u32>>)>,
    result_format: Option<&Format>,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if inner.config.log_queries {
        let preview = sql_preview_for_log(sql);
        eprintln!(
            "[esuyo-pg] user={} db={} sql={preview}",
            client
                .metadata()
                .get(pgwire::api::METADATA_USER)
                .map_or("(unknown)", String::as_str),
            client
                .metadata()
                .get(pgwire::api::METADATA_DATABASE)
                .map_or("(unknown)", String::as_str)
        );
    }
    if sql.len() > inner.config.max_message_bytes {
        return Response::Error(Box::new(err_info(
            "54000",
            "statement exceeds the maximum message size".to_string(),
        )));
    }
    // BACKUP TO is superuser/admin-only: this single funnel serves
    // both the simple and the extended protocol, so checking here
    // authorizes every wire path. The library path remains available
    // to embedders who own the process.
    if sql_is_backup(sql) {
        let client_user = client
            .metadata()
            .get(pgwire::api::METADATA_USER)
            .map(String::as_str);
        if client_user != Some(inner.config.user.as_str()) {
            return Response::Error(Box::new(err_info(
                "42501",
                "permission denied: BACKUP requires the admin (superuser) account".to_string(),
            )));
        }
    }
    let cmd = classify(sql);
    let is_cursor_move = matches!(&cmd, SessionCmd::Move { .. });
    let tx_status = client.transaction_status();
    let session = session_state(client, &inner.engine);
    // Startup-seeded or pre-identity-switch safety overrides a
    // non-superuser session may not keep (see scrub helper).
    scrub_safety_limit_params(inner, &session);

    if tx_status == TransactionStatus::Error
        && !matches!(
            cmd,
            SessionCmd::Commit | SessionCmd::Rollback | SessionCmd::RollbackToSavepoint(_)
        )
    {
        return Response::Error(Box::new(err_info(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block"
                .to_string(),
        )));
    }

    match cmd {
        SessionCmd::Unsupported(word) => {
            return Response::Error(Box::new(err_info(
                "0A000",
                format!("{word} is not supported by esuyo-tsdb"),
            )));
        }
        SessionCmd::Declare { name, query, hold } => {
            // PostgreSQL refuses DECLARE outside an explicit transaction:
            // `no_active_sql_transaction` (25P01).
            if tx_status != TransactionStatus::Transaction {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "DECLARE CURSOR can only be used in transaction blocks".to_string(),
                )));
            }
            if let Err(e) = inner.engine.parse_one(&query) {
                return Response::Error(Box::new(map_engine_error(&e)));
            }
            // PostgreSQL authorizes the cursor query at DECLARE
            // time; plan it and run the same privilege gate the
            // FETCH path applies. A query that cannot be planned
            // standalone (bound parameters) falls through and is
            // checked again at FETCH.
            {
                let sid = lock_session(&session).seq_session_id;
                if let Ok((stmt, extras)) = inner.engine.parse_one(&query) {
                    let ts_cursor = Arc::new(std::sync::Mutex::new(
                        crate::sql::ts_syntax::TsCursor::new(extras),
                    ));
                    if let Ok(plan) =
                        crate::sql::plan::plan_statement(&inner.engine, &stmt, ts_cursor.clone())
                    {
                        if crate::sql::ts_syntax::lock_cursor(&ts_cursor)
                            .finish()
                            .is_ok()
                        {
                            if let Err(e) =
                                inner.engine.check_plan_privileges_for_session(sid, &plan)
                            {
                                return Response::Error(Box::new(map_engine_error(&e)));
                            }
                        }
                    }
                }
            }
            lock_session(&session).cursors.insert(
                name,
                CursorState {
                    query,
                    hold,
                    pos: 0,
                    params: params.clone(),
                },
            );
            return Response::Execution(Tag::new("DECLARE CURSOR"));
        }
        SessionCmd::Fetch { name, amount, dir } | SessionCmd::Move { name, amount, dir } => {
            let is_move = is_cursor_move;
            if matches!(dir, FetchDir::Scroll) {
                return Response::Error(Box::new(err_info(
                    "0A000",
                    "scrollable cursors (PRIOR/FIRST/LAST/BACKWARD/RELATIVE/ABSOLUTE) \
                     are not supported by esuyo-tsdb"
                        .to_string(),
                )));
            }
            let (window_sql, cparams) = {
                let guard = lock_session(&session);
                let Some(c) = guard.cursors.get(&name) else {
                    return Response::Error(Box::new(err_info(
                        "34000",
                        format!("cursor \"{name}\" does not exist"),
                    )));
                };
                (cursor_window_sql(&c.query, c.pos, amount), c.params.clone())
            };
            // Reuse the normal SELECT execution path (streaming, cancel,
            // Describe/field formats) on a bounded LIMIT/OFFSET window.
            let mut resp = Box::pin(handle_sql_inner(
                inner,
                client,
                &window_sql,
                cparams,
                result_format,
                started,
            ))
            .await;
            if let Response::Query(q) = &mut resp {
                if is_move {
                    // MOVE discards the rows but advances by the number that
                    // were actually available (not past the end).
                    let mut rows =
                        std::mem::replace(&mut q.data_rows, Box::pin(futures::stream::empty()));
                    let mut moved = 0usize;
                    while let Some(item) = rows.next().await {
                        if item.is_ok() {
                            moved += 1;
                        }
                    }
                    if let Some(c) = lock_session(&session).cursors.get_mut(&name) {
                        c.pos = c.pos.saturating_add(moved);
                    }
                    return Response::Execution(Tag::new("MOVE").with_rows(moved));
                }
                // FETCH advances the cursor lazily as the client consumes the
                // bounded row stream, so position tracks rows actually sent.
                let sess = session.clone();
                let rows = std::mem::replace(&mut q.data_rows, Box::pin(futures::stream::empty()));
                let counted = rows.map(move |item| {
                    if item.is_ok() {
                        if let Some(c) = lock_session(&sess).cursors.get_mut(&name) {
                            c.pos = c.pos.saturating_add(1);
                        }
                    }
                    item
                });
                q.data_rows = Box::pin(counted);
                q.set_command_tag("FETCH");
            }
            return resp;
        }
        SessionCmd::Close(name) => {
            if name.is_empty() || name.eq_ignore_ascii_case("ALL") {
                drop_all_cursors(&session);
            } else if lock_session(&session).cursors.remove(&name).is_none() {
                return Response::Error(Box::new(err_info(
                    "34000",
                    format!("cursor \"{name}\" does not exist"),
                )));
            }
            return Response::Execution(Tag::new("CLOSE CURSOR"));
        }
        SessionCmd::Set(mut pairs) => {
            // Reject unknown parameter names (42704), as PostgreSQL
            // does (limits-batch, L2-3); custom dotted names pass.
            if let Err(e) = validate_set_names(&pairs) {
                return Response::Error(Box::new(e));
            }
            if let Err(e) = validate_safety_limit_sets(inner, &session, &pairs) {
                return Response::Error(Box::new(e));
            }
            // Validate the time zone eagerly (PostgreSQL rejects an
            // unknown zone at SET time with 22023). Accept the
            // `INTERVAL '5 hours'` form as a fixed offset, and store
            // the canonical zone name so SHOW echoes PG spelling
            // (`asia/kolkata` -> `Asia/Kolkata`).
            for (name, value) in &mut pairs {
                if name == "timezone" && !value.eq_ignore_ascii_case("DEFAULT") {
                    if let Some(offset_name) = crate::sql::tz::zone_name_from_interval_text(value) {
                        *value = offset_name;
                    }
                    match crate::sql::tz::parse_zone(value) {
                        Ok(zone) => {
                            *value = crate::sql::tz::canonical_zone_name(zone);
                        }
                        Err(_) => {
                            return Response::Error(Box::new(err_info(
                                "22023",
                                crate::sql::tz::zone_error(value).to_string(),
                            )));
                        }
                    }
                }
            }
            // #345: idle-timeout GUCs canonicalise (and reject bad
            // values with 22023) at SET time, as PostgreSQL does.
            if let Err(e) = canonicalise_idle_timeout_pairs(inner, &mut pairs) {
                return Response::Error(Box::new(e));
            }
            if let Err(e) = validate_style_params(&mut pairs) {
                return Response::Error(Box::new(e));
            }
            let report_pairs = pairs.clone();
            {
                let mut guard = lock_session(&session);
                for (name, value) in pairs {
                    let is_default = value.eq_ignore_ascii_case("DEFAULT");
                    if is_default {
                        guard.params.remove(&name);
                    } else {
                        guard.params.insert(name.clone(), value.clone());
                    }
                    // A plain SET inside the transaction becomes the
                    // session value at COMMIT even if SET LOCAL also ran
                    // Retarget the saved restore value.
                    for entry in guard.tx_local_saved.iter_mut() {
                        if entry.0 == name {
                            entry.1 = if is_default {
                                None
                            } else {
                                Some(value.clone())
                            };
                        }
                    }
                }
            }
            // Mirror into the session GUC store (#176) so SHOW /
            // current_setting / resolvers see one latest value.
            {
                let sid = lock_session(&session).seq_session_id;
                for (name, value) in &report_pairs {
                    if value.eq_ignore_ascii_case("DEFAULT") {
                        inner.engine.session_guc_reset(sid, Some(name));
                    } else {
                        inner.engine.session_guc_set(sid, name, value, false);
                    }
                }
            }
            feed_reported_params(client, &report_pairs).await;
            return Response::Execution(Tag::new("SET"));
        }
        SessionCmd::SetLocal(mut pairs) => {
            // Unknown names are rejected (42704) even outside a
            // transaction block, as PostgreSQL does (limits-batch).
            if let Err(e) = validate_set_names(&pairs) {
                return Response::Error(Box::new(e));
            }
            // PostgreSQL checks the SUSET permission before the
            // outside-transaction warning below.
            if let Err(e) = validate_safety_limit_sets(inner, &session, &pairs) {
                return Response::Error(Box::new(e));
            }
            // #345: idle-timeout GUCs canonicalise (and reject bad
            // values with 22023) at SET LOCAL time too, before the
            // outside-transaction warning below.
            if let Err(e) = canonicalise_idle_timeout_pairs(inner, &mut pairs) {
                return Response::Error(Box::new(e));
            }
            // PostgreSQL SET LOCAL outside a transaction block is a
            // no-op with a 25001 warning; inside one it applies for
            // the block only and reverts at COMMIT/ROLLBACK alike
            // (review N21).
            let sid = lock_session(&session).seq_session_id;
            if !inner.engine.explicit_tx_is_active(sid) {
                send_notice(
                    client,
                    "25001",
                    "SET LOCAL can only be used in transaction blocks",
                )
                .await;
                return Response::Execution(Tag::new("SET"));
            }
            for (name, value) in &mut pairs {
                if name == "timezone" && !value.eq_ignore_ascii_case("DEFAULT") {
                    if let Some(offset_name) = crate::sql::tz::zone_name_from_interval_text(value) {
                        *value = offset_name;
                    }
                    match crate::sql::tz::parse_zone(value) {
                        Ok(zone) => {
                            *value = crate::sql::tz::canonical_zone_name(zone);
                        }
                        Err(_) => {
                            return Response::Error(Box::new(err_info(
                                "22023",
                                crate::sql::tz::zone_error(value).to_string(),
                            )));
                        }
                    }
                }
            }
            if let Err(e) = validate_style_params(&mut pairs) {
                return Response::Error(Box::new(e));
            }
            let report_pairs = pairs.clone();
            {
                let mut guard = lock_session(&session);
                for (name, value) in pairs {
                    // First SET LOCAL on this name: the restore target
                    // is the value in effect right now (which includes
                    // any earlier plain SET in this transaction), not
                    // necessarily the BEGIN value.
                    if !guard.tx_local_params.contains(&name) {
                        let cur = guard.params.get(&name).cloned();
                        guard.tx_local_saved.push((name.clone(), cur));
                    }
                    if value.eq_ignore_ascii_case("DEFAULT") {
                        guard.params.remove(&name);
                    } else {
                        guard.params.insert(name.clone(), value);
                    }
                    if !guard.tx_local_params.contains(&name) {
                        guard.tx_local_params.push(name);
                    }
                }
            }
            // Mirror into the session GUC store as transaction-local
            // values (#176; the store's tx hooks revert them).
            {
                let sid = lock_session(&session).seq_session_id;
                for (name, value) in &report_pairs {
                    if value.eq_ignore_ascii_case("DEFAULT") {
                        inner.engine.session_guc_reset(sid, Some(name));
                    } else {
                        inner.engine.session_guc_set(sid, name, value, true);
                    }
                }
            }
            feed_reported_params(client, &report_pairs).await;
            return Response::Execution(Tag::new("SET"));
        }
        SessionCmd::Reset(name) => {
            if matches!(name.as_deref(), Some("is_superuser")) {
                // PostgreSQL: `parameter "is_superuser" cannot be
                // changed` (55P02), as for SET on it.
                return Response::Error(Box::new(err_info(
                    "55P02",
                    "parameter \"is_superuser\" cannot be changed".to_string(),
                )));
            }
            let mut guard = lock_session(&session);
            let sid = guard.seq_session_id;
            match &name {
                None => guard.params.clear(),
                Some(n) => {
                    guard.params.remove(n);
                }
            }
            // Mirror into the session GUC store (#176).
            inner.engine.session_guc_reset(sid, name.as_deref());
            return Response::Execution(Tag::new("RESET"));
        }
        SessionCmd::Show(name) => {
            if name == "is_superuser" {
                // Read-only GUC maintained from the session role
                // identity (frozen at identity switches, as in
                // PostgreSQL); never a stored SET/startup value.
                let sid = lock_session(&session).seq_session_id;
                let v = if inner.engine.session_is_superuser_guc(sid) {
                    "on"
                } else {
                    "off"
                };
                return text_query_response(vec![name], vec![vec![v.to_string()]], result_format);
            }
            let session_value = {
                let (sid, param) = {
                    let guard = lock_session(&session);
                    (guard.seq_session_id, guard.params.get(&name).cloned())
                };
                // `set_config(...)` values live in the session GUC
                // store (#176) and win over the params mirror.
                inner.engine.session_guc_get(sid, &name).or(param)
            };
            let value = session_value
                .or_else(|| {
                    if name == "application_name" {
                        client
                            .metadata()
                            .get(pgwire::api::METADATA_APPLICATION_NAME)
                            .cloned()
                    } else {
                        None
                    }
                })
                .or_else(|| inner.default_setting(&name));
            return match value {
                Some(v) => {
                    let v = canonical_show_value(inner, &name, v);
                    text_query_response(vec![name], vec![vec![v]], result_format)
                }
                None => Response::Error(Box::new(err_info(
                    "42704",
                    format!("unrecognized configuration parameter \"{name}\""),
                ))),
            };
        }
        SessionCmd::ShowAll => {
            let mut overrides = {
                let guard = lock_session(&session);
                guard.params.clone()
            };
            // Overlay the session GUC store (#176; set_config wins).
            {
                let sid = lock_session(&session).seq_session_id;
                for (k, v) in inner.engine.session_guc_all(sid) {
                    overrides.insert(k, v);
                }
            }
            let mut rows: Vec<Vec<String>> = Vec::new();
            let guc_sid = lock_session(&session).seq_session_id;
            for name in inner.all_setting_names() {
                let value = if name == "is_superuser" {
                    if inner.engine.session_is_superuser_guc(guc_sid) {
                        "on".to_string()
                    } else {
                        "off".to_string()
                    }
                } else {
                    canonical_show_value(
                        inner,
                        name,
                        overrides
                            .get(name)
                            .cloned()
                            .or_else(|| inner.default_setting(name))
                            .unwrap_or_default(),
                    )
                };
                rows.push(vec![name.to_string(), value, String::new()]);
            }
            // Custom (dotted) session values also appear, as in
            // PostgreSQL's SHOW ALL (#176 store + params mirror).
            {
                let known = inner.all_setting_names();
                let mut extras: Vec<(&String, &String)> = overrides
                    .iter()
                    .filter(|(k, _)| !known.contains(&k.as_str()))
                    .collect();
                extras.sort();
                for (name, value) in extras {
                    rows.push(vec![name.clone(), value.clone(), String::new()]);
                }
            }
            return text_query_response(
                vec![
                    "name".to_string(),
                    "setting".to_string(),
                    "description".to_string(),
                ],
                rows,
                result_format,
            );
        }
        SessionCmd::Begin => {
            // Engine-side check too: in a multi-statement simple
            // Query the wire status lags one batch behind (see the
            // COMMIT arm), so a second BEGIN in the same batch must
            // still warn instead of re-opening the block.
            if tx_status == TransactionStatus::Transaction
                || inner
                    .engine
                    .explicit_tx_is_active(lock_session(&session).seq_session_id)
            {
                send_notice(
                    client,
                    "25001",
                    "there is already a transaction in progress",
                )
                .await;
            } else {
                // Open the engine-side staging buffer for this
                // session (the transactions design notes). Writes now stage
                // invisibly until COMMIT.
                let mut guard = lock_session(&session);
                let sid = guard.seq_session_id;
                guard.tx_params_snapshot = Some(guard.params.clone());
                guard.savepoint_params.clear();
                guard.tx_local_params.clear();
                guard.tx_local_saved.clear();
                drop(guard);
                inner.engine.explicit_tx_begin(sid);
            }
            return Response::TransactionStart(Tag::new("BEGIN"));
        }
        SessionCmd::Commit => {
            drop_cursors_at_commit(&session);
            let sid = lock_session(&session).seq_session_id;
            // In a multi-statement simple Query the wire status is
            // still Idle when COMMIT is reached (pgwire applies the
            // BEGIN's status change only when the collected
            // responses are sent), so an engine-side open block for
            // this session also counts as in-transaction here.
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                send_notice(client, "25001", "there is no transaction in progress").await;
                lock_session(&session).wrote_in_tx = false;
                end_tx_params(&session, false);
                return Response::TransactionEnd(Tag::new("COMMIT"));
            }
            if tx_status == TransactionStatus::Error {
                // COMMIT of a failed block: discard EVERYTHING
                // staged (PostgreSQL semantics — never a silent
                // partial publish), warn about any non-transactional
                // statements that remain applied, and answer with
                // the ROLLBACK command tag.
                let effects = inner.engine.explicit_tx_rollback(sid);
                lock_session(&session).wrote_in_tx = false;
                // COMMIT of a failed block rolled everything back,
                // transactional SETs included.
                end_tx_params(&session, true);
                if !effects.is_empty() {
                    send_notice(
                        client,
                        "01000",
                        &format!(
                            "COMMIT of a failed transaction rolled back all staged \
                             changes. The following changes remain applied and were \
                             NOT rolled back: {}",
                            effects.join("; ")
                        ),
                    )
                    .await;
                }
                return Response::TransactionEnd(Tag::new("ROLLBACK"));
            }
            // Publish the whole staged buffer atomically through
            // the atomic-COPY substrate (one durable commit
            // marker). Runs on the blocking pool like any engine
            // write; cancellable until the marker lands.
            let timeout_ms = resolve_statement_timeout(inner, &session);
            let arming = arm_query_cancel(client, timeout_ms).await;
            let tok = arming.token.clone();
            let engine = inner.engine.clone();
            let outcome = spawn_engine_blocking(true, move || {
                engine.explicit_tx_commit(sid, Some(tok.as_ref()))
            })
            .await;
            arming.abort();
            lock_session(&session).wrote_in_tx = false;
            if matches!(outcome, Ok(Ok(_))) {
                end_tx_params(&session, false);
            }
            return match outcome {
                Ok(Ok(_rows)) => Response::TransactionEnd(Tag::new("COMMIT")),
                Ok(Err(e)) => {
                    // The block has ended with nothing published
                    // (or, post-marker, recovery owns roll-forward);
                    // put the wire state in the aborted state so the
                    // client ends the block with ROLLBACK, as in
                    // PostgreSQL.
                    if client.transaction_status() == TransactionStatus::Transaction {
                        client.set_transaction_status(TransactionStatus::Error);
                    }
                    Response::Error(Box::new(map_engine_error(&e)))
                }
                Err(_) => Response::Error(Box::new(err_info(
                    "XX000",
                    "internal error during COMMIT".to_string(),
                ))),
            };
        }
        SessionCmd::Rollback => {
            // A ROLLBACK closes all cursors, including WITH HOLD ones.
            drop_all_cursors(&session);
            // Discard every staged row. Nothing staged was ever
            // landed, so this cannot fail and needs no log record;
            // statements that ran immediately inside the block stay
            // applied and are listed in a WARNING.
            let sid = lock_session(&session).seq_session_id;
            let was_active = inner.engine.explicit_tx_is_active(sid);
            let effects = inner.engine.explicit_tx_rollback(sid);
            lock_session(&session).wrote_in_tx = false;
            // Transactional SET: revert params to the BEGIN snapshot.
            end_tx_params(&session, true);
            if tx_status == TransactionStatus::Idle && !was_active {
                send_notice(client, "25001", "there is no transaction in progress").await;
            } else if !effects.is_empty() {
                send_notice(
                    client,
                    "01000",
                    &format!(
                        "ROLLBACK discarded all staged changes. The following \
                         changes remain applied and were NOT rolled back: {}",
                        effects.join("; ")
                    ),
                )
                .await;
            }
            return Response::TransactionEnd(Tag::new("ROLLBACK"));
        }
        // Savepoints snapshot the staged buffer's row lengths in the
        // engine (the transactions design notes); ROLLBACK TO truncates back to
        // the snapshot, RELEASE forgets it. Unknown names are
        // SQLSTATE 3B001, as in PostgreSQL.
        SessionCmd::Savepoint(name) => {
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "SAVEPOINT can only be used in transaction blocks".to_string(),
                )));
            }
            return match inner.engine.explicit_tx_savepoint(sid, &name) {
                Ok(()) => {
                    let mut guard = lock_session(&session);
                    guard
                        .savepoint_params
                        .retain(|(n, _)| !n.eq_ignore_ascii_case(&name));
                    let snap = guard.params.clone();
                    guard.savepoint_params.push((name, snap));
                    Response::Execution(Tag::new("SAVEPOINT"))
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::ReleaseSavepoint(name) => {
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "RELEASE SAVEPOINT can only be used in transaction blocks".to_string(),
                )));
            }
            return match inner.engine.explicit_tx_release_savepoint(sid, &name) {
                Ok(()) => {
                    let mut guard = lock_session(&session);
                    if let Some(pos) = guard
                        .savepoint_params
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        guard.savepoint_params.truncate(pos);
                    }
                    Response::Execution(Tag::new("RELEASE"))
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::RollbackToSavepoint(name) => {
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "ROLLBACK TO SAVEPOINT can only be used in transaction blocks".to_string(),
                )));
            }
            let was_error = tx_status == TransactionStatus::Error;
            return match inner.engine.explicit_tx_rollback_to_savepoint(sid, &name) {
                Ok(()) => {
                    // Transactional SETs after the savepoint revert too.
                    let mut guard = lock_session(&session);
                    if let Some(pos) = guard
                        .savepoint_params
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        let snap = guard.savepoint_params[pos].1.clone();
                        guard.params = snap;
                        guard.savepoint_params.truncate(pos + 1);
                    }
                    if was_error {
                        // As in PostgreSQL, rolling back to a
                        // savepoint clears the aborted state (back
                        // to in-transaction). (The wrapper-level
                        // pre-clear normally handles the wire
                        // status; this keeps mid-loop pieces correct.)
                        client.set_transaction_status(TransactionStatus::Transaction);
                        Response::TransactionStart(Tag::new("ROLLBACK"))
                    } else {
                        Response::Execution(Tag::new("ROLLBACK"))
                    }
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::LockTable { tables, mode } => {
            // PostgreSQL: LOCK TABLE only inside a transaction block
            // (25P01), and the mode needs its table privilege. The
            // lock itself is a no-op: pg_dump issues it (inside
            // BEGIN) to get a consistent snapshot, and DML here is
            // serialised by the engine.
            let sid = lock_session(&session).seq_session_id;
            let in_block = tx_status == TransactionStatus::Transaction
                || inner.engine.explicit_tx_is_active(sid);
            if !in_block {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "LOCK TABLE can only be used in transaction blocks".to_string(),
                )));
            }
            if let Err(e) = inner
                .engine
                .check_lock_table_privileges(sid, &tables, &mode)
            {
                return Response::Error(Box::new(map_engine_error(&e)));
            }
            return Response::Execution(Tag::new("LOCK TABLE"));
        }
        SessionCmd::DiscardAll => {
            // DISCARD ALL cannot run inside a transaction block:
            // silently dropping the staged buffer under a live
            // 'Transaction' wire status would turn later writes
            // back into autocommit appends. Refuse, as PostgreSQL
            // does, instead — before touching any session state.
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Transaction
                || inner.engine.explicit_tx_is_active(sid)
            {
                return Response::Error(Box::new(err_info(
                    "25001",
                    "DISCARD ALL cannot run inside a transaction block; \
                     COMMIT or ROLLBACK first"
                        .to_string(),
                )));
            }
            drop_all_cursors(&session);
            let prepared_names = {
                let mut guard = lock_session(&session);
                guard.params.clear();
                guard.tx_params_snapshot = None;
                guard.savepoint_params.clear();
                guard.tx_local_params.clear();
                guard.tx_local_saved.clear();
                guard.wrote_in_tx = false;
                std::mem::take(&mut guard.prepared_names)
            };
            // Identity component of DISCARD ALL (PostgreSQL's
            // `SET SESSION AUTHORIZATION DEFAULT`): restore the
            // login user so a pooled backend cannot carry the
            // previous client's SET ROLE / session authorization
            // — current_user, session_user and, via the invalidated
            // cache, effective privileges and the superuser flag.
            inner.engine.reset_session_identity_to_login(sid);
            // Sequence component (#167): currval/lastval of this
            // session become undefined again, as in PostgreSQL.
            inner.engine.sequences().clear_session_state(sid);
            // DISCARD ALL also drops LISTEN subscriptions (and
            // pending notifications), as in PostgreSQL.
            inner.engine.notify_unlisten(sid, None);
            // Prepared-statement component (#167): deallocate every
            // named (and the unnamed) statement parsed on this
            // connection and drop all portals, so a pooled backend
            // cannot hand the previous client's statements to the
            // next client. A later Bind of an old name fails 26000.
            if let Some(mem) = client
                .portal_store()
                .as_any()
                .downcast_ref::<MemPortalStore<PgStatement>>()
            {
                for name in &prepared_names {
                    mem.rm_statement(name);
                }
                mem.rm_statement(pgwire::api::DEFAULT_NAME);
                mem.clear_portals();
            }
            return Response::Execution(Tag::new("DISCARD ALL"));
        }
        SessionCmd::DiscardOther(keyword) => {
            // DISCARD TEMP|PLANS: no temp objects or cached plans are
            // modelled; identity and prepared statements unchanged,
            // as in PostgreSQL. DISCARD SEQUENCES clears only the
            // session's currval/lastval state (the sequences' values
            // themselves are not reset, measured against PG 18.7).
            if keyword == "SEQUENCES" {
                let sid = lock_session(&session).seq_session_id;
                inner.engine.sequences().clear_session_state(sid);
            }
            return Response::Execution(Tag::new(&format!("DISCARD {keyword}")));
        }
        SessionCmd::Listen(channel) => {
            let sid = lock_session(&session).seq_session_id;
            inner.engine.notify_listen(sid, &channel);
            return Response::Execution(Tag::new("LISTEN"));
        }
        SessionCmd::Unlisten(channel) => {
            let sid = lock_session(&session).seq_session_id;
            inner.engine.notify_unlisten(sid, channel.as_deref());
            return Response::Execution(Tag::new("UNLISTEN"));
        }
        SessionCmd::Notify { channel, payload } => {
            if payload.len() > crate::sql::notify::MAX_PAYLOAD_BYTES {
                return Response::Error(Box::new(err_info(
                    "54000",
                    "payload string too long".to_string(),
                )));
            }
            let sid = lock_session(&session).seq_session_id;
            return match inner.engine.publish_notification_for(
                sid,
                client.pid_and_secret_key().0,
                &channel,
                &payload,
            ) {
                Ok(()) => Response::Execution(Tag::new("NOTIFY")),
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::ListenBad(msg) => {
            return Response::Error(Box::new(err_info("42601", msg)));
        }
        SessionCmd::Deallocate(name) => {
            let mem = client
                .portal_store()
                .as_any()
                .downcast_ref::<MemPortalStore<PgStatement>>();
            let deallocate_all = name.is_none();
            match name {
                None => {
                    // DEALLOCATE ALL: every named statement parsed on
                    // this connection (and the unnamed one) plus all
                    // portals (#167; previously only the unnamed
                    // statement was removed).
                    let prepared_names = {
                        let mut guard = lock_session(&session);
                        std::mem::take(&mut guard.prepared_names)
                    };
                    if let Some(mem) = mem {
                        for stmt_name in &prepared_names {
                            mem.rm_statement(stmt_name);
                        }
                        mem.rm_statement(pgwire::api::DEFAULT_NAME);
                        mem.clear_portals();
                    }
                }
                Some(n) => {
                    // PostgreSQL: DEALLOCATE of a name that does not
                    // exist is error 26000, not a silent no-op.
                    let known = mem.is_some_and(|m| m.get_statement(&n).is_some())
                        || lock_session(&session).prepared_names.contains(&n);
                    if !known {
                        return Response::Error(Box::new(err_info(
                            "26000",
                            format!("prepared statement \"{n}\" does not exist"),
                        )));
                    }
                    if let Some(mem) = mem {
                        mem.rm_statement(&n);
                    }
                    lock_session(&session).prepared_names.remove(&n);
                }
            }
            let tag = if deallocate_all {
                "DEALLOCATE ALL"
            } else {
                "DEALLOCATE"
            };
            return Response::Execution(Tag::new(tag));
        }
        SessionCmd::CopyBad(code, msg) => {
            return Response::Error(Box::new(err_info(code, msg)));
        }
        SessionCmd::CopyIn(spec) => {
            {
                let sid = lock_session(&session).seq_session_id;
                if let Err(e) = inner.engine.check_copy_privilege(
                    sid,
                    &spec.table,
                    spec.columns.as_deref(),
                    true,
                ) {
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            }
            if spec.file_path.is_some() {
                return copy_from_file_response(inner, &session, client, spec, started).await;
            }
            let timeout_ms = resolve_statement_timeout(inner, &session);
            let arming = arm_query_cancel(client, timeout_ms).await;
            let resp = start_copy_in(inner, &session, spec, arming.token.clone());
            if matches!(resp, Response::CopyIn(_)) {
                // Keep the COPY token registered as current until
                // CopyDone/CopyFail clears it.
                lock_session(&session).copy_shared = arming.shared.clone();
            } else {
                arming.abort();
            }
            return resp;
        }
        SessionCmd::CopyOut(spec) => {
            if spec.query.is_none() {
                let sid = lock_session(&session).seq_session_id;
                if let Err(e) = inner.engine.check_copy_privilege(
                    sid,
                    &spec.table,
                    spec.columns.as_deref(),
                    false,
                ) {
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            }
            if spec.file_path.is_some() {
                return copy_to_file_response(inner, client, &session, spec, started).await;
            }
            return copy_out_response(inner, client, spec, started).await;
        }
        // SET/RESET ROLE: engine-owned (try_role_statement).
        SessionCmd::RoleSet(_) => {}
        SessionCmd::Other => {}
    }

    // Session time zone: entered around each blocking engine call
    // below and threaded into text encoding, so `TIMESTAMPTZ` values
    // render in the connection's zone and zone-relative expressions
    // (`AT TIME ZONE` without an argument, `date_trunc` on tstz,
    // casts) evaluate against it.
    let session_zone_name = resolve_session_zone_name(&session);
    let session_iv_style = resolve_session_interval_style(&session);
    let session_zone = match crate::sql::tz::parse_zone(&session_zone_name) {
        Ok(z) => z,
        Err(e) => {
            return Response::Error(Box::new(err_info("22023", e.to_string())));
        }
    };

    // Bounded-memory streaming for simple single-table SELECTs over
    // on-disk tables. Both the simple and extended protocols (including
    // portals with max_rows) funnel through here. Shapes that must
    // materialise, parse/plan errors, and in-memory tables fall through
    // to the unchanged engine path below, so results and errors stay
    // byte-identical and small-query latency keeps its existing route.
    // The streaming encoder renders TIMESTAMPTZ in UTC, so a non-UTC
    // session zone falls through to the materialising path.
    // (Intervalstyle no longer gates streaming: `encode_chunk`
    // carries it by value, #262.)
    // While this session holds staged rows, never stream: the
    // streaming scanner reads committed state only and would
    // silently omit the pending rows. Falling through to the engine
    // path makes SELECT read its own writes through the scan
    // overlay and INSERT stage, both correctly (the transactions design notes).
    let tx_sid = lock_session(&session).seq_session_id;
    if session_zone == crate::sql::tz::Zone::utc()
        && !inner.engine.explicit_tx_buffer_nonempty(tx_sid)
    {
        if let Some(resp) = try_stream_select_response(
            inner,
            client,
            &session,
            sql,
            params.as_ref(),
            result_format,
            started,
        )
        .await
        {
            return resp;
        }
    }

    // Engine execution under a per-statement cancellation token: a
    // CancelRequest (watcher task) or the statement deadline aborts
    // the blocking engine call at its next chunk checkpoint.
    let timeout_ms = resolve_statement_timeout(inner, &session);
    // Per-session override of the engine's materialisation budget; the
    // engine call runs on a spawn_blocking thread, so the override is
    // installed inside the closure (thread-local) and dropped with it.
    let query_limit = resolve_query_memory_limit(inner, &session);
    // Operator ceiling for set_config's SUSET check (#171).
    let operator_limit = inner.config.query_memory_limit_bytes;
    // N4b: one currval namespace per pgwire connection (design §10.6).
    let seq_session_id = lock_session(&session).seq_session_id;
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();
    let engine = inner.engine.clone();
    // Server-side SchemaChanged retry (review fix 2): a statement
    // that planned against a handle an ALTER/RENAME swap has since
    // retired fails with the typed `Error::SchemaChanged` BEFORE
    // writing anything. Re-running the whole execute re-looks-up
    // the table and re-plans against the fresh handle, so live
    // INSERTs keep flowing instead of surfacing SQLSTATE 40001 to
    // the client. Both protocols funnel through here (simple
    // `do_query` and extended `do_query` both call `handle_sql`).
    // Only the typed variant retries — `OutcomeUnknown` shares
    // SQLSTATE 40001 but may have written, so it never retries.
    let mut attempt: u32 = 0;
    let result: Result<QueryResult, ErrorInfo> = loop {
        attempt += 1;
        let sql_owned = sql.to_string();
        let run = match &params {
            Some((values, hints)) => {
                let values = values.clone();
                let hints = hints.clone();
                let tok = token.clone();
                let zone_name = session_zone_name.clone();
                let iv_style = session_iv_style;
                run_engine_blocking_typed_lane(
                    engine.clone(),
                    token.clone(),
                    move |e| {
                        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                        let _style_guard = crate::sql::tz::enter_interval_style(iv_style);
                        let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                        let _operator_ceiling =
                            crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                        e.execute_params_typed_cancel_in_session(
                            &sql_owned,
                            &values,
                            &hints,
                            tok,
                            seq_session_id,
                        )
                    },
                    is_write_statement(sql),
                )
                .await
            }
            None => {
                let tok = token.clone();
                let zone_name = session_zone_name.clone();
                let iv_style = session_iv_style;
                run_engine_blocking_typed_lane(
                    engine.clone(),
                    token.clone(),
                    move |e| {
                        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                        let _style_guard = crate::sql::tz::enter_interval_style(iv_style);
                        let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                        let _operator_ceiling =
                            crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                        e.execute_with_cancel_in_session(&sql_owned, tok, seq_session_id)
                    },
                    is_write_statement(sql),
                )
                .await
            }
        };
        match run {
            Ok(qr) => break Ok(qr),
            Err(e)
                if e.is_schema_changed()
                    && schema_changed_retry_allowed(sql)
                    && attempt < SCHEMA_CHANGED_RETRIES =>
            {
                tokio::time::sleep(Duration::from_millis(1u64 << attempt.min(4))).await;
                continue;
            }
            Err(e) => break Err(e.into_info()),
        }
    };
    arming.abort();
    match result {
        Ok(QueryResult::Rows(rs)) => {
            // Per-query result memory guard for shapes that must
            // materialise. Streamable SELECTs never reach this arm.
            let budget = resolve_result_memory_limit(inner, &session);
            if budget > 0 {
                let estimated = estimate_result_set_bytes(&rs);
                if estimated > budget {
                    return Response::Error(Box::new(err_info(
                        "53200",
                        format!(
                            "result requires {estimated} bytes of memory, exceeding the per-query limit of {budget} bytes"
                        ),
                    )));
                }
            }
            // `INSERT... RETURNING` (pgjdbc generated keys) and
            // `DELETE... RETURNING` both produce rows, but keep their
            // DML command tags (`INSERT 0 n` / `DELETE n`) instead of
            // SELECT's. Both the simple and extended protocol reach this
            // arm through `handle_sql_inner`.
            let digits = resolve_timestamp_precision(&session);
            let _style_guard = enter_session_interval_style(&session);
            let Some(tag) = returning_command_tag(sql) else {
                return query_response(
                    rs,
                    result_format,
                    digits,
                    session_zone,
                    session_iv_style,
                    Some(session.clone()),
                );
            };
            if tag.starts_with("INSERT") && tx_status == TransactionStatus::Transaction {
                lock_session(&session).wrote_in_tx = true;
            }
            let mut resp = query_response(
                rs,
                result_format,
                digits,
                session_zone,
                session_iv_style,
                Some(session.clone()),
            );
            if let Response::Query(q) = &mut resp {
                // pgwire appends the DataRow count when it renders the
                // CommandComplete, so `tag` is the bare prefix only.
                q.set_command_tag(tag);
            }
            resp
        }
        Ok(QueryResult::Command { tag, rows_affected }) => {
            if tx_status == TransactionStatus::Transaction
                && matches!(tag.as_str(), "INSERT" | "CREATE TABLE" | "DROP TABLE")
            {
                lock_session(&session).wrote_in_tx = true;
            }
            if matches!(tag.as_str(), "INSERT" | "CREATE TABLE" | "DROP TABLE") {
                if let Some(state) = inner.replication_state() {
                    let _ = client
                        .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                            "esuyo_last_write_seq".to_string(),
                            state.last_write_seq().to_string(),
                        )))
                        .await;
                }
            }
            Response::Execution(command_tag(&tag, rows_affected))
        }
        Err(info) => Response::Error(Box::new(info)),
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Validate a COPY FROM spec and arm per-session copy-in state.
/// On success the framework sends CopyInResponse and routes
/// CopyData messages to `EsuyoCopyHandler`.
fn start_copy_in(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    spec: CopySpec,
    cancel_token: Arc<CancelToken>,
) -> Response {
    let handle = match inner.engine.lookup_table(&spec.table) {
        Ok(h) => h,
        Err(e) => return Response::Error(Box::new(map_engine_error(&e))),
    };
    let schema = handle.schema().to_vec();
    // Raft mode cannot allocate serial values safely (review issue 1).
    if let Err(e) = crate::sql::exec::reject_serial_in_raft(&inner.engine, &schema) {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_indexes =
        match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
            Ok(v) => v,
            Err(e) => return Response::Error(Box::new(map_engine_error(&e))),
        };
    if let Err(e) =
        crate::sql::exec::reject_generated_copy_targets(&handle, &schema, &target_indexes)
    {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_defs: Vec<crate::types::ColumnDef> =
        target_indexes.iter().map(|&i| schema[i].clone()).collect();
    let designated = handle.designated_ts_index();
    let mut builder = crate::sql::exec::PartitionedColumns::new_with_sequences(
        schema,
        &target_indexes,
        designated,
        Some(inner.engine.sequences()),
    );
    let dict = inner.engine.symbol_snapshot();
    if let Err(e) = builder.attach_enforcement(
        &inner.engine,
        &handle,
        &dict,
        crate::sql::exec::wall_now_ns(),
    ) {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let ncols = target_defs.len();
    let format_code = spec.format.wire_code();
    // Inside an explicit transaction block the COPY stages into the
    // session buffer and publishes at COMMIT, all-or-nothing with
    // any other tables staged in the same block (the transactions design notes).
    let mut spec = spec;
    let sid = lock_session(session).seq_session_id;
    let stage_session = if inner.engine.explicit_tx_is_active(sid) {
        // Canonical catalog name, so the staged merge matches the
        // name INSERT staging recorded regardless of COPY spelling.
        spec.table = handle.name().to_string();
        Some(sid)
    } else {
        None
    };
    // Resolve the staging byte bound HERE, on the session thread:
    // the COPY data path runs with no statement memory guard
    // installed, so the engine-side thread-local session override
    // (`SET esuyo_query_memory_limit`) would be invisible to it and
    // the server default would silently apply (review D2). The
    // resolved value already folds session SET over the server
    // flag, exactly as statement execution resolves it.
    let stage_limit = if stage_session.is_some() {
        Some(resolve_query_memory_limit(inner, session))
    } else {
        None
    };
    // #337: enter the wire session so `current_lock_key()` resolves
    // to this session inside `CopyInState::new` — its RowExclusive
    // lock wait must honour the session's `lock_timeout` (55P03 via
    // `acquire_current_lock`), exactly like every other statement.
    // Without this the thread-hash fallback key misses the session
    // GUC and COPY waits only for `statement_timeout` (57014).
    let _session_guard = crate::sql::sequences::enter_session(sid);
    let state = match CopyInState::new(
        inner.engine.clone(),
        spec,
        handle,
        target_defs,
        builder,
        inner.config.copy_chunk_rows,
        cancel_token,
        stage_session,
        stage_limit,
        // Resolved on the session thread like `stage_limit`: the
        // COPY data path has no statement guard, so the retained
        // UNIQUE key set is bounded by this value (MED-1).
        Some(resolve_query_memory_limit(inner, session)),
    ) {
        Ok(s) => s,
        Err(e) => return Response::Error(Box::new(map_engine_error(&e))),
    };
    {
        let mut guard = lock_session(session);
        guard.copy_in = Some(state);
        guard.copy_started_at = Some(std::time::Instant::now());
    }
    Response::CopyIn(CopyResponse::new(
        format_code,
        ncols,
        futures::stream::empty::<PgWireResult<pgwire::messages::copy::CopyData>>(),
    ))
}

// ---------------------------------------------------------------------------
// Server-side COPY FROM / TO a file (COPY-FILE)
// ---------------------------------------------------------------------------

/// Turn a `copy_file::FileError` into a wire error response.
fn file_error_response(e: copy_file::FileError) -> Response {
    Response::Error(Box::new(err_info(e.code, e.message)))
}

/// `COPY FROM '<path>'`: read the operator-approved file on the server
/// and feed it through the *same* incremental parser / COPY transaction
/// used by `COPY FROM STDIN`. There is no CopyData exchange: the whole
/// statement completes with one CommandComplete (`COPY n`), in both the
/// simple and extended protocols. Cancellation, atomicity and partial
/// chunk landing are inherited unchanged from `CopyInState`.
async fn copy_from_file_response<C>(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    client: &mut C,
    spec: CopySpec,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    use std::io::Read;

    let path = spec.file_path.clone().unwrap_or_default();
    let dir = match &inner.copy_dir {
        Some(d) => d,
        None => return file_error_response(copy_file::CopyDir::disabled_error()),
    };
    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();

    // Build the COPY transaction state BEFORE opening the file. This is
    // where `check_writes_allowed()` rejects followers and read-only
    // engines, so a follower never touches a local file.
    let handle = match inner.engine.lookup_table(&spec.table) {
        Ok(h) => h,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let schema = handle.schema().to_vec();
    if let Err(e) = crate::sql::exec::reject_serial_in_raft(&inner.engine, &schema) {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_indexes =
        match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
            Ok(v) => v,
            Err(e) => {
                arming.abort();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
    if let Err(e) =
        crate::sql::exec::reject_generated_copy_targets(&handle, &schema, &target_indexes)
    {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_defs: Vec<crate::types::ColumnDef> =
        target_indexes.iter().map(|&i| schema[i].clone()).collect();
    let designated = handle.designated_ts_index();
    let mut builder = crate::sql::exec::PartitionedColumns::new_with_sequences(
        schema,
        &target_indexes,
        designated,
        Some(inner.engine.sequences()),
    );
    let dict = inner.engine.symbol_snapshot();
    if let Err(e) = builder.attach_enforcement(
        &inner.engine,
        &handle,
        &dict,
        crate::sql::exec::wall_now_ns(),
    ) {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    // A file load lands rows immediately; inside an explicit
    // transaction block that would silently break the block's
    // all-or-nothing contract, so it is refused there.
    if inner
        .engine
        .explicit_tx_is_active(lock_session(session).seq_session_id)
    {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&crate::Error::Unsupported(
            "server-side COPY FROM a file cannot run inside a transaction block; COMMIT or ROLLBACK first"
                .to_string(),
        ))));
    }
    // #337: enter the wire session around `CopyInState::new` (see
    // `start_copy_in`) so the COPY lock wait honours `lock_timeout`.
    let sid = lock_session(session).seq_session_id;
    let _session_guard = crate::sql::sequences::enter_session(sid);
    let state = match CopyInState::new(
        inner.engine.clone(),
        spec,
        handle,
        target_defs,
        builder,
        inner.config.copy_chunk_rows,
        token.clone(),
        None,
        None,
        Some(resolve_query_memory_limit(inner, session)),
    ) {
        Ok(s) => s,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let read_file = match dir.open_read(&path) {
        Ok(f) => f,
        Err(e) => {
            arming.abort();
            return file_error_response(e);
        }
    };

    let engine = inner.engine.clone();
    // The file load runs on a blocking thread: carry the session
    // zone into it so offset-less TIMESTAMPTZ text parses exactly as
    // it does over STDIN COPY (review N3).
    let zone_name = resolve_session_zone_name(session);
    let joined = spawn_engine_blocking(true, move || {
        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
        let mut state = state;
        let mut reader = std::io::BufReader::with_capacity(copy_file::READ_BUF, read_file.file);
        let mut buf = vec![0u8; copy_file::READ_BUF];
        let mut total = 0u64;
        let mut io_error: Option<copy_file::FileError> = None;
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    total += n as u64;
                    if total > read_file.size {
                        io_error = Some(copy_file::FileError {
                            code: "54000",
                            message: "COPY FROM file grew past its declared size while loading"
                                .to_string(),
                        });
                        break;
                    }
                    state.feed(&engine, &buf[..n]);
                    if state.error.is_some() {
                        break; // a parse/data error surfaces at the end
                    }
                }
                Err(e) => {
                    io_error = Some(copy_file::FileError {
                        code: "58000",
                        message: format!("cannot read COPY FROM file: {e}"),
                    });
                    break;
                }
            }
        }
        let committed = if state.error.is_none() && io_error.is_none() {
            state.finish(&engine)
        } else {
            state.abort_tx();
            0
        };
        (state, io_error, committed)
    })
    .await;
    let (mut state, io_error, committed) = match joined {
        Ok(v) => v,
        Err(_) => {
            arming.abort();
            return Response::Error(Box::new(err_info(
                "XX000",
                "internal error during COPY FROM file".to_string(),
            )));
        }
    };
    arming.abort();
    let error = state
        .error
        .take()
        .or_else(|| io_error.map(|e| err_info(e.code, e.message)));
    inner.engine.metrics_registry().record_statement(
        crate::ops::StatementKind::Copy,
        error.is_some(),
        started.elapsed(),
        committed,
    );
    if committed > 0 {
        if client.transaction_status() == TransactionStatus::Transaction {
            lock_session(session).wrote_in_tx = true;
        }
        if let Some(s) = inner.replication_state() {
            let _ = client
                .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                    "esuyo_last_write_seq".to_string(),
                    s.last_write_seq().to_string(),
                )))
                .await;
        }
    }
    match error {
        Some(e) => Response::Error(Box::new(e)),
        None => Response::Execution(Tag::new("COPY").with_rows(committed as usize)),
    }
}

/// `COPY TO '<path>'`: write the server-side file from a consistent
/// snapshot using the same encoders as `COPY TO STDOUT`. Rows are
/// streamed into a bounded writer (no per-row syscalls, bounded memory),
/// then published atomically by rename. No CopyOutResponse is sent.
async fn copy_to_file_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    session: &Arc<std::sync::Mutex<SessionState>>,
    spec: CopySpec,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    use std::io::Write;

    let path = spec.file_path.clone().unwrap_or_default();
    let dir = match &inner.copy_dir {
        Some(d) => d,
        None => return file_error_response(copy_file::CopyDir::disabled_error()),
    };

    // F1: writing a server-side file is a write on this node, so it must
    // pass the same gate as COPY FROM (CopyInState -> CopyTxState) BEFORE
    // any filesystem work. A follower / read-only engine is refused with
    // 25006 and its copy-dir is never touched — not even by a temp file.
    if let Err(e) = inner.engine.check_writes_allowed() {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    if let Err(e) = crate::sql::exec::copy_tx_mode(&inner.engine) {
        return Response::Error(Box::new(map_engine_error(&e)));
    }

    // F2: COPY TO reads committed state only. While this session holds
    // staged rows it must fail loudly (0A000, like COPY TO STDOUT) rather
    // than silently omit them — and it must do so before creating a temp
    // file or running the query.
    {
        let sid = lock_session(session).seq_session_id;
        if inner.engine.explicit_tx_buffer_nonempty(sid) {
            return Response::Error(Box::new(err_info(
                "0A000",
                crate::sql::explicit_tx::read_own_writes_message(
                    inner.engine.explicit_tx_table(sid).as_deref(),
                ),
            )));
        }
    }

    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();
    let engine = inner.engine.clone();
    let mut pending = match dir.prepare_write(&path, spec.overwrite) {
        Ok(p) => p,
        Err(e) => {
            arming.abort();
            return file_error_response(e);
        }
    };
    let digits = resolve_timestamp_precision(session);
    let format = spec.format;
    let max_bytes = inner.config.copy_file_max_bytes;

    // Build the SELECT exactly as the STDOUT path does.
    let (sql, table_defs) = if let Some(query) = spec.query.as_deref() {
        (query.to_string(), None)
    } else {
        let handle = match engine.lookup_table(&spec.table) {
            Ok(h) => h,
            Err(e) => {
                arming.abort();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        let schema = handle.schema().to_vec();
        let target_indexes =
            match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
                Ok(v) => v,
                Err(e) => {
                    arming.abort();
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            };
        let defs: Vec<crate::types::ColumnDef> =
            target_indexes.iter().map(|&i| schema[i].clone()).collect();
        let cols_sql = defs
            .iter()
            .map(|d| quote_ident(&d.name))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!("SELECT {cols_sql} FROM {}", quote_ident(&spec.table)),
            Some(defs),
        )
    };
    let (stmt, extras) = match engine.parse_one(&sql) {
        Ok(v) => v,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let ts_cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = match crate::sql::plan::plan_statement(&engine, &stmt, ts_cursor.clone()) {
        Ok(p) => p,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    if let Err(e) = crate::sql::ts_syntax::lock_cursor(&ts_cursor).finish() {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    {
        let sid = lock_session(session).seq_session_id;
        if let Err(e) = engine.check_plan_privileges_for_session(sid, &plan) {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    }
    let dict = engine.symbol_snapshot();
    let now_ns = crate::sql::value::now_ns();

    let streamable_sel = match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::CopyOutScanner::supports(sel)
                    && sel.table.as_deref().is_some_and(|t| {
                        engine.lookup_table(t).is_ok_and(|h| !h.is_in_memory())
                    }) =>
            {
                Some(sel.as_ref().clone())
            }
            _ => None,
        },
        _ => None,
    };

    let mut rows: usize = 0;
    let mut bytes: u64 = 0;
    let mut write_error: Option<ErrorInfo> = None;
    let mut persisted = false;

    // Append one encoded chunk, enforcing the byte ceiling.
    fn append(
        pending: &mut copy_file::PendingWrite,
        bytes: &mut u64,
        max: u64,
        chunk: &[u8],
    ) -> Option<ErrorInfo> {
        if *bytes + chunk.len() as u64 > max {
            return Some(err_info(
                "54000",
                format!("COPY TO output exceeds the --copy-file-max-bytes limit ({max} bytes)"),
            ));
        }
        match pending.write_all(chunk) {
            Ok(()) => {
                *bytes += chunk.len() as u64;
                None
            }
            Err(e) => Some(err_info("58000", format!("COPY TO file write failed: {e}"))),
        }
    }

    if let Some(sel) = streamable_sel {
        let defs = table_defs.unwrap_or_else(|| copy_out_column_defs(&sel));
        let prefix = copy::copy_out_initial_prefix(&spec, &defs);
        let scanner_sid = lock_session(session).seq_session_id;
        let scanner_zone = resolve_session_zone_name(session);
        let scanner_iv = resolve_session_interval_style(session);
        let scanner = match crate::sql::stmt_context::StmtContext::capture_with_engine_statement(
            &engine,
            scanner_sid,
            Some(&scanner_zone),
            Some(scanner_iv),
            || {
                crate::sql::exec::CopyOutScanner::new(
                    engine.clone(),
                    sel,
                    dict,
                    now_ns,
                    Some(token),
                    inner.config.copy_chunk_rows,
                )
            },
        ) {
            Ok(s) => s,
            Err(e) => {
                arming.abort();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        // The stream's recorder would count 0 rows; we record this
        // statement ourselves below with the real row count.
        let sink_metrics = StreamStatementRecorder::new(
            inner.engine.metrics_registry(),
            crate::ops::StatementKind::Copy,
            started,
        );
        sink_metrics.dismiss();
        let mut stream = copy_out::start_copy_out_stream(
            scanner,
            spec,
            defs,
            arming.token.clone(),
            arming,
            sink_metrics,
            digits,
            resolve_session_zone_name(session),
            scanner_iv,
        );
        while let Some(item) = stream.next().await {
            match item {
                Ok(data) => {
                    let chunk = data.data.as_ref();
                    if let Some(e) = append(&mut pending, &mut bytes, max_bytes, chunk) {
                        write_error = Some(e);
                        break;
                    }
                    rows += 1;
                }
                Err(e) => {
                    let info = match e {
                        PgWireError::UserError(info) => *info,
                        other => err_info("XX000", format!("{other}")),
                    };
                    write_error = Some(info);
                    break;
                }
            }
        }
        // A zero-row COPY still emits the header as its only chunk.
        if rows == 1 && bytes == prefix.len() as u64 && !prefix.is_empty() {
            rows = 0;
        }
    } else {
        // In-memory / non-streamable shapes: materialise the query,
        // then encode in bounded chunks to the file.
        let tok2 = token.clone();
        let zone_name = resolve_session_zone_name(session);
        let zn2 = zone_name.clone();
        let iv_style = resolve_session_interval_style(session);
        let result = run_engine_blocking(engine, token.clone(), move |e| {
            let _zone_guard = crate::sql::tz::enter_zone(&zn2);
            let _style_guard = crate::sql::tz::enter_interval_style(iv_style);
            e.execute_with_cancel(&sql, tok2)
        })
        .await;
        match result {
            Ok(QueryResult::Rows(rs)) => {
                let defs = table_defs.unwrap_or_else(|| match &plan {
                    crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
                        crate::sql::plan::QueryPlan::Select(sel) => copy_out_column_defs(sel),
                        _ => Vec::new(),
                    },
                    _ => Vec::new(),
                });
                let encoded = {
                    let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                    let _style_guard = enter_session_interval_style(session);
                    copy::encode_copy_out_rs_precision(
                        &spec,
                        &defs,
                        &rs,
                        Some(&token),
                        digits,
                        resolve_session_interval_style(session),
                    )
                };
                match encoded {
                    Ok(chunks) => {
                        let prefix = copy::copy_out_initial_prefix(&spec, &defs);
                        for chunk in &chunks {
                            if let Some(e) = append(&mut pending, &mut bytes, max_bytes, chunk) {
                                write_error = Some(e);
                                break;
                            }
                            rows += 1;
                        }
                        if rows == 1 && bytes == prefix.len() as u64 && !prefix.is_empty() {
                            rows = 0;
                        }
                    }
                    Err(e) => write_error = Some(map_engine_error(&e)),
                }
            }
            Ok(QueryResult::Command { .. }) => {
                write_error = Some(err_info(
                    "XX000",
                    "COPY TO file produced no rows".to_string(),
                ));
            }
            Err(e) => write_error = Some(e),
        }
        arming.abort();
    }

    // PostgreSQL's binary COPY file ends with the -1 (0xFFFF) trailer;
    // pgwire adds it for STDOUT, but here we write the file ourselves.
    if write_error.is_none() && format == CopyFormat::Binary {
        if let Some(e) = append(&mut pending, &mut bytes, max_bytes, &[0xFF, 0xFF]) {
            write_error = Some(e);
        }
    }
    if write_error.is_none() {
        match pending.commit() {
            Ok(_) => persisted = true,
            Err(e) => write_error = Some(err_info(e.code, e.message)),
        }
    }
    let failed = write_error.is_some();
    if !persisted {
        // PendingWrite's Drop unlinks the temp file.
        drop(pending);
    }
    inner.engine.metrics_registry().record_statement(
        crate::ops::StatementKind::Copy,
        failed,
        started.elapsed(),
        rows as u64,
    );
    match write_error {
        Some(e) => Response::Error(Box::new(e)),
        None => Response::Execution(Tag::new("COPY").with_rows(rows)),
    }
}

/// Column definitions for a projected SELECT used by `COPY (SELECT...)`.
/// The COPY encoders only need the column type (binary field codec) and
/// name (CSV/TEXT header), so a planner output type converts directly.
fn copy_out_column_defs(sel: &crate::sql::plan::SelectPlan) -> Vec<crate::types::ColumnDef> {
    use crate::types::{ColumnDef, ColumnType};
    sel.output_names()
        .into_iter()
        .zip(sel.output_types())
        .enumerate()
        .map(|(i, (name, ty))| {
            let (cty, typmod): (ColumnType, i32) = match ty {
                SqlType::Bool => (ColumnType::Bool, -1),
                SqlType::Short => (ColumnType::Short, -1),
                SqlType::Int => (ColumnType::Int, -1),
                SqlType::Long => (ColumnType::Long, -1),
                SqlType::Real => (ColumnType::Real, -1),
                SqlType::Float => (ColumnType::Float, -1),
                SqlType::Symbol | SqlType::Text | SqlType::Null => (ColumnType::Symbol, -1),
                SqlType::TypedText(oid, tm) => (
                    ColumnType::Symbol,
                    crate::types::symbol_typmod_from_pg(oid, tm),
                ),
                SqlType::Timestamp => (ColumnType::Timestamp, -1),
                SqlType::Date => (ColumnType::Timestamp, crate::types::DATE_TYPMOD),
                SqlType::Time => (ColumnType::Timestamp, crate::types::TIME_TYPMOD),
                SqlType::TimestampTz => (ColumnType::Timestamp, crate::types::TIMESTAMPTZ_TYPMOD),
                // INTERVAL has no storage form; the typmod sentinel
                // marks it so binary COPY emits PG's 16-byte interval.
                SqlType::Interval => (ColumnType::Symbol, copy::OUT_INTERVAL_TYPMOD),
                SqlType::Numeric(tm) => (ColumnType::Numeric, tm),
                SqlType::Uuid => (ColumnType::Uuid, -1),
                SqlType::Json | SqlType::Jsonb | SqlType::Array(_) => (ColumnType::Symbol, -1),
            };
            ColumnDef {
                name,
                ty: cty,
                id: (i + 1) as u32,
                default: None,
                typmod,
            }
        })
        .collect()
}

/// Write a zero-row COPY TO response directly to the client sink.
///
/// pgwire's `send_copy_out_response` counts every non-empty `CopyData`
/// (except the 2-byte binary trailer) as one row, so the standalone
/// CSV/binary header a zero-row COPY must send would turn the command
/// tag into `COPY 1`. We write the exact PostgreSQL framing ourselves —
/// `CopyOutResponse`, the header `CopyData`, the binary trailer when
/// applicable, then `CopyDone` — and let the caller return
/// `Response::Execution(Tag::new("COPY").with_rows(0))` so pgwire emits
/// the `CommandComplete` and `ReadyForQuery` for both the simple and
/// extended query protocols.
async fn send_empty_copy_out<C>(
    client: &mut C,
    format_code: i8,
    ncols: usize,
    header: Vec<u8>,
) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let column_formats = vec![format_code as i16; ncols];
    client
        .send(PgWireBackendMessage::CopyOutResponse(CopyOutResponse::new(
            format_code,
            ncols as i16,
            column_formats,
        )))
        .await?;
    client
        .feed(PgWireBackendMessage::CopyData(CopyData::new(Bytes::from(
            header,
        ))))
        .await?;
    if format_code == 1 {
        // A binary COPY stream always ends with the -1 (0xFFFF) trailer.
        // pgwire appends it in `CopyResponse::new`; do the same here.
        client
            .feed(PgWireBackendMessage::CopyData(CopyData::new(
                Bytes::from_static(&[0xFF, 0xFF]),
            )))
            .await?;
    }
    client
        .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
        .await?;
    Ok(())
}

/// Serve a long-lived `COPY … WITH (SUBSCRIBE)` as a bounded commit-
/// following CopyOut stream. Start-of-stream notices (rebaseline, live
/// cursor) are pushed before the response; cut-off notices travel in-band
/// as an `X` control row because pgwire 0.43 cannot yield a
/// `NoticeResponse` from a CopyOut stream (design correction).
async fn subscription_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    spec: CopySpec,
    arming: QueryCancel,
    sid: u64,
) -> Response
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let limits = subscription::SubLimits {
        max_producers: inner.config.subscription_max_producers,
        lag_seq: inner.config.subscription_lag_seq,
        lag_secs: inner.config.subscription_lag_secs,
    };
    match subscription::start_subscription(inner.engine.clone(), spec, arming, &limits, sid) {
        Ok(Some((body, start_seq, ncols, format_code))) => {
            send_notice(
                client,
                "01000",
                &format!("SUBSCRIBE started at seq {start_seq}"),
            )
            .await;
            // pgwire 0.43's `send_copy_out_response` buffers CopyData with
            // `SinkExt::feed` and flushes only at CopyDone. A live COPY with
            // no end would therefore never deliver a row to a client that
            // waits for data (all wire tests, stock libpq/psycopg/pgjdbc).
            // Drive the bounded stream here and `send` each frame so every
            // chunk is flushed. The wire sequence is byte-identical to a
            // finite CopyOut: header, CopyData*, CopyDone, then the
            // framework's CommandComplete + ReadyForQuery (we return an
            // `Execution` response so pgwire emits only CommandComplete).
            let column_formats = vec![format_code as i16; ncols];
            let header = PgWireBackendMessage::CopyOutResponse(CopyOutResponse::new(
                format_code,
                ncols as i16,
                column_formats,
            ));
            if client.send(header).await.is_err() {
                return Response::EmptyQuery;
            }
            let mut body = Box::pin(body);
            while let Some(item) = body.next().await {
                match item {
                    Ok(data) => {
                        if client
                            .send(PgWireBackendMessage::CopyData(data))
                            .await
                            .is_err()
                        {
                            return Response::EmptyQuery;
                        }
                    }
                    Err(e) => {
                        // CopyFail is a FRONTEND->backend message: sending
                        // it to a stock client is protocol garbage ("unknown
                        // message tag") that hides the real error. Terminate
                        // the COPY with a proper ErrorResponse instead.
                        let info = match e {
                            PgWireError::UserError(info) => *info,
                            other => err_info("XX000", format!("{other}")),
                        };
                        let _ = client
                            .send(PgWireBackendMessage::ErrorResponse(info.into()))
                            .await;
                        return Response::EmptyQuery;
                    }
                }
            }
            let _ = client
                .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
                .await;
            Response::Execution(Tag::new("COPY"))
        }
        Ok(None) => Response::Error(Box::new(err_info(
            "0A000",
            "too many concurrent subscriptions".to_string(),
        ))),
        Err(e) => {
            let info = match &e {
                EngineError::Unsupported(msg) => err_info("0A000", msg.clone()),
                _ => map_engine_error(&e),
            };
            Response::Error(Box::new(info))
        }
    }
}

/// Execute a COPY TO STDOUT as a SELECT over the target columns and
/// encode the result rows in the requested wire format.
///
/// Plain table COPY and simple `COPY (SELECT...)` (projection + WHERE)
/// stream in bounded memory over a consistent partition snapshot.
/// Shapes that need the whole result (ORDER BY, GROUP BY,...) keep the
/// original materialise-then-encode path. Both paths check the statement
/// cancellation token. Live subscriptions are handed to
/// [`subscription_response`] before any of this runs.
async fn copy_out_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    spec: CopySpec,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let engine = inner.engine.clone();
    let session = session_state(client, &inner.engine);
    // COPY TO (including SUBSCRIBE) reads committed state only:
    // while this session holds staged rows it must fail loudly
    // rather than omit them (the transactions design notes). Other sessions'
    // subscriptions are unaffected — they only ever see commits.
    {
        let sid = lock_session(&session).seq_session_id;
        if inner.engine.explicit_tx_buffer_nonempty(sid) {
            return Response::Error(Box::new(err_info(
                "0A000",
                crate::sql::explicit_tx::read_own_writes_message(
                    inner.engine.explicit_tx_table(sid).as_deref(),
                ),
            )));
        }
    }
    let timeout_ms = resolve_statement_timeout(inner, &session);
    let arming = arm_query_cancel(client, timeout_ms).await;

    // Live subscription: a commit-following COPY-out (PUBSUB design).
    if spec.subscribe.is_some() {
        let sid = lock_session(&session).seq_session_id;
        return subscription_response(inner, client, spec, arming, sid).await;
    }
    let tok = arming.token.clone();
    // One COPY TO statement. The streamed path hands this to the
    // CopyData stream (which records success/error on drop); the
    // materialised fallback dismisses it because the engine SELECT
    // records the statement itself.
    let metrics = StreamStatementRecorder::new(
        inner.engine.metrics_registry(),
        crate::ops::StatementKind::Select,
        started,
    );

    // Build the SELECT text: the explicit COPY (query), or the canonical
    // projection over the named table.
    let (sql, table_defs) = if let Some(query) = spec.query.as_deref() {
        (query.to_string(), None)
    } else {
        let handle = match engine.lookup_table(&spec.table) {
            Ok(h) => h,
            Err(e) => {
                metrics.fail();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        let schema = handle.schema().to_vec();
        let target_indexes =
            match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
                Ok(v) => v,
                Err(e) => {
                    metrics.fail();
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            };
        let defs: Vec<crate::types::ColumnDef> =
            target_indexes.iter().map(|&i| schema[i].clone()).collect();
        let cols_sql = defs
            .iter()
            .map(|d| quote_ident(&d.name))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!("SELECT {cols_sql} FROM {}", quote_ident(&spec.table)),
            Some(defs),
        )
    };

    // Plan the SELECT once. Planning is cheap and gives us the exact
    // projection/WHERE shape plus the dictionary/now snapshot needed
    // by the streaming scanner.
    let (stmt, extras) = match engine.parse_one(&sql) {
        Ok(v) => v,
        Err(e) => {
            metrics.fail();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let ts_cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = match crate::sql::plan::plan_statement(&engine, &stmt, ts_cursor.clone()) {
        Ok(p) => p,
        Err(e) => {
            metrics.fail();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    if let Err(e) = crate::sql::ts_syntax::lock_cursor(&ts_cursor).finish() {
        metrics.fail();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    {
        let sid = lock_session(&session).seq_session_id;
        if let Err(e) = engine.check_plan_privileges_for_session(sid, &plan) {
            metrics.fail();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    }
    let dict = engine.symbol_snapshot();
    let now_ns = crate::sql::value::now_ns();

    let streamable_sel = match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::CopyOutScanner::supports(sel)
                    && sel.table.as_deref().is_some_and(|t| {
                        engine.lookup_table(t).is_ok_and(|h| !h.is_in_memory())
                    }) =>
            {
                Some(sel.as_ref().clone())
            }
            _ => None,
        },
        _ => None,
    };
    if let Some(sel) = streamable_sel {
        let defs = table_defs.unwrap_or_else(|| copy_out_column_defs(&sel));
        let ncols = defs.len();
        let format_code = spec.format.wire_code();
        // Header bytes the encoder emits on their own when the result is
        // empty. Peeking the first CopyData and comparing it to these
        // bytes tells us the COPY is empty without buffering the stream.
        let prefix = copy::copy_out_initial_prefix(&spec, &defs);
        let scanner_sid = lock_session(&session).seq_session_id;
        let scanner_zone = resolve_session_zone_name(&session);
        let scanner_iv = resolve_session_interval_style(&session);
        let scanner = match crate::sql::stmt_context::StmtContext::capture_with_engine_statement(
            &engine,
            scanner_sid,
            Some(&scanner_zone),
            Some(scanner_iv),
            || {
                crate::sql::exec::CopyOutScanner::new(
                    engine.clone(),
                    sel,
                    dict,
                    now_ns,
                    Some(tok),
                    inner.config.copy_chunk_rows,
                )
            },
        ) {
            Ok(s) => s,
            Err(e) => {
                metrics.fail();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        let mut stream = copy_out::start_copy_out_stream(
            scanner,
            spec,
            defs,
            arming.token.clone(),
            arming,
            metrics,
            resolve_timestamp_precision(&session),
            resolve_session_zone_name(&session),
            scanner_iv,
        );
        let first = stream.next().await;
        let empty_header = first.as_ref().and_then(|item| match item {
            Ok(d) if !prefix.is_empty() && d.data.as_ref() == prefix.as_slice() => {
                Some(d.data.as_ref().to_vec())
            }
            _ => None,
        });
        if let Some(header) = empty_header {
            // Zero rows: write the framing and tag ourselves so pgwire
            // cannot mistake the header CopyData for a data row.
            if let Err(e) = send_empty_copy_out(client, format_code, ncols, header).await {
                return Response::Error(Box::new(err_info(
                    "XX000",
                    format!("COPY TO STDOUT write failed: {e}"),
                )));
            }
            return Response::Execution(Tag::new("COPY").with_rows(0));
        }
        // Non-empty (or a first-chunk error): replay the peeked item and
        // let pgwire stream the rest. Its row counter sees the header
        // folded into the first data row, so the tag is correct.
        let replayed = futures::stream::iter(first).chain(stream);
        return Response::CopyOut(CopyResponse::new(format_code, ncols, replayed));
    }

    // Non-streamable shapes: original full-materialisation path. The
    // engine SELECT below records this statement; do not record twice.
    metrics.dismiss();
    let defs = table_defs.unwrap_or_else(|| match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel) => copy_out_column_defs(sel),
            _ => Vec::new(),
        },
        _ => Vec::new(),
    });
    let format_code = spec.format.wire_code();
    let ncols = defs.len();
    let tok2 = tok.clone();
    let result = run_engine_blocking(engine, arming.token.clone(), move |e| {
        e.execute_with_cancel(&sql, tok2)
    })
    .await;
    let response = match result {
        Ok(QueryResult::Rows(rs)) => {
            // TIMESTAMPTZ text renders in the session zone. The
            // guard is scoped to the synchronous encode only: it
            // must never span an await (the task may migrate to
            // another worker thread, stranding the thread-local).
            let encoded = {
                let _zone_guard = crate::sql::tz::enter_zone(&resolve_session_zone_name(&session));
                let _style_guard = enter_session_interval_style(&session);
                copy::encode_copy_out_rs_precision(
                    &spec,
                    &defs,
                    &rs,
                    Some(&arming.token),
                    resolve_timestamp_precision(&session),
                    resolve_session_interval_style(&session),
                )
            };
            match encoded {
                Ok(mut chunks) => {
                    // The encoder emits the header on its own only for a
                    // zero-row COPY. Detect that case and write the whole
                    // response ourselves so the tag is `COPY 0` while the
                    // header/trailer bytes still reach the client.
                    let prefix = copy::copy_out_initial_prefix(&spec, &defs);
                    let empty_header =
                        if !prefix.is_empty() && chunks.len() == 1 && chunks[0] == prefix {
                            Some(chunks.remove(0))
                        } else {
                            None
                        };
                    if let Some(header) = empty_header {
                        if let Err(e) =
                            send_empty_copy_out(client, format_code, ncols, header).await
                        {
                            return Response::Error(Box::new(err_info(
                                "XX000",
                                format!("COPY TO STDOUT write failed: {e}"),
                            )));
                        }
                        Response::Execution(Tag::new("COPY").with_rows(0))
                    } else {
                        let stream = futures::stream::iter(
                            chunks
                                .into_iter()
                                .map(|c| Ok(CopyData::new(Bytes::from(c)))),
                        );
                        Response::CopyOut(CopyResponse::new(format_code, ncols, stream))
                    }
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            }
        }
        Ok(QueryResult::Command { .. }) => Response::Error(Box::new(err_info(
            "XX000",
            "COPY TO STDOUT produced no rows".to_string(),
        ))),
        Err(info) => Response::Error(Box::new(info)),
    };
    arming.abort();
    response
}

struct EsuyoCopyHandler {
    inner: Arc<ServerInner>,
}

#[async_trait]
impl CopyHandler for EsuyoCopyHandler {
    async fn on_copy_data<C>(
        &self,
        client: &mut C,
        data: pgwire::messages::copy::CopyData,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session_state(client, &self.inner.engine);
        let state = lock_session(&session).copy_in.take();
        let Some(mut state) = state else {
            return Err(PgWireError::UserError(Box::new(err_info(
                "08P01",
                "no COPY in progress".to_string(),
            ))));
        };
        if state.error.is_some() {
            // Swallow remaining data; the error surfaces at CopyDone.
            lock_session(&session).copy_in = Some(state);
            return Ok(());
        }
        let engine = self.inner.engine.clone();
        let bytes = data.data;
        // Offset-less TIMESTAMPTZ text decodes in the session zone
        // (PostgreSQL): enter it on the blocking thread, whose
        // thread-local would otherwise silently default to UTC.
        let zone_name = resolve_session_zone_name(&session);
        let joined = spawn_engine_blocking(true, move || {
            let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
            state.feed(&engine, &bytes);
            state
        })
        .await;
        match joined {
            Ok(state) => {
                lock_session(&session).copy_in = Some(state);
                Ok(())
            }
            Err(_) => Err(PgWireError::UserError(Box::new(err_info(
                "XX000",
                "internal error during COPY".to_string(),
            )))),
        }
    }

    async fn on_copy_done<C>(
        &self,
        client: &mut C,
        _done: pgwire::messages::copy::CopyDone,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session_state(client, &self.inner.engine);
        let state = lock_session(&session).copy_in.take();
        let Some(mut state) = state else {
            return Err(PgWireError::UserError(Box::new(err_info(
                "08P01",
                "no COPY in progress".to_string(),
            ))));
        };
        let engine = self.inner.engine.clone();
        let zone_name = resolve_session_zone_name(&session);
        let joined = spawn_engine_blocking(true, move || {
            let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
            let committed = state.finish(&engine);
            (state, committed)
        })
        .await;
        let (mut state, committed) = match joined {
            Ok(v) => v,
            Err(_) => {
                return Err(PgWireError::UserError(Box::new(err_info(
                    "XX000",
                    "internal error during COPY".to_string(),
                ))))
            }
        };
        if let Some(s) = lock_session(&session).copy_shared.take() {
            s.clear();
        }
        // COPY IN ends the cancel cycle here (pgwire sends
        // ReadyForQuery after a simple-protocol CopyDone, or routes
        // the following Sync to `on_sync` for extended protocol —
        // ending again there is a no-op).
        cancel_cycle_end(client);
        let error = state.error.take();
        let copy_duration = lock_session(&session)
            .copy_started_at
            .take()
            .map(|t| t.elapsed())
            .unwrap_or_default();
        self.inner.engine.metrics_registry().record_statement(
            crate::ops::StatementKind::Copy,
            error.is_some(),
            copy_duration,
            committed,
        );
        if committed > 0 {
            if client.transaction_status() == TransactionStatus::Transaction {
                lock_session(&session).wrote_in_tx = true;
            }
            if let Some(state) = self.inner.replication_state() {
                let _ = client
                    .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                        "esuyo_last_write_seq".to_string(),
                        state.last_write_seq().to_string(),
                    )))
                    .await;
            }
        }
        match error {
            Some(info) => {
                // A failed COPY inside a transaction block puts the
                // block in the aborted state (25P02 until ROLLBACK
                // or ROLLBACK TO a savepoint), as in PostgreSQL.
                // Its staged rows were discarded; rows staged by
                // earlier statements remain for ROLLBACK TO. The
                // engine-side mark (review N1) applies the
                // subtransaction abort too: locks taken and
                // notifications staged after the innermost
                // savepoint are released/discarded at once.
                if client.transaction_status() == TransactionStatus::Transaction {
                    client.set_transaction_status(TransactionStatus::Error);
                }
                let sid = lock_session(&session).seq_session_id;
                self.inner.engine.explicit_tx_mark_aborted(sid);
                Err(PgWireError::UserError(Box::new(info)))
            }
            None => {
                let tag = Tag::new("COPY").with_rows(committed as usize);
                client
                    .send(PgWireBackendMessage::CommandComplete(tag.into()))
                    .await?;
                // Review N4: pending notifications are delivered
                // after CopyDone's CommandComplete and before the
                // ReadyForQuery pgwire sends for a simple-protocol COPY
                // (never while COPY IN is still in progress).
                pump_notifications_for_client(client, &self.inner).await?;
                Ok(())
            }
        }
    }

    async fn on_copy_fail<C>(
        &self,
        client: &mut C,
        fail: pgwire::messages::copy::CopyFail,
    ) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session_state(client, &self.inner.engine);
        let copy_duration = lock_session(&session)
            .copy_started_at
            .take()
            .map(|t| t.elapsed())
            .unwrap_or_default();
        // Abort the COPY transaction off-thread (a replicated abort
        // proposes TX_ABORT; dropping the state alone would also
        // abort via `CopyInState::drop`, but do it explicitly here
        // so the abort is ordered before the error reply).
        let state = lock_session(&session).copy_in.take();
        if let Some(mut state) = state {
            let _ = tokio::task::spawn_blocking(move || state.abort_tx()).await;
        }
        if let Some(s) = lock_session(&session).copy_shared.take() {
            s.clear();
        }
        cancel_cycle_end(client);
        // A COPY aborted by the client inside a block aborts the
        // block's subtransaction too (review N1), releasing
        // post-savepoint locks/notifications at once.
        {
            let sid = lock_session(&session).seq_session_id;
            self.inner.engine.explicit_tx_mark_aborted(sid);
        }
        self.inner.engine.metrics_registry().record_statement(
            crate::ops::StatementKind::Copy,
            true,
            copy_duration,
            0,
        );
        PgWireError::UserError(Box::new(err_info(
            "XX000",
            format!("COPY IN mode terminated by the user: {}", fail.message),
        )))
    }
}

/// How one piece of a multi-statement simple Query participates in
/// the implicit-transaction segmentation (issue #378): a string with
/// two or more statements runs as one implicit transaction block, as
/// in PostgreSQL, divided by explicit BEGIN/COMMIT/ROLLBACK pieces.
/// `Boundary` pieces are the statements the explicit-transaction
/// machinery cannot hold, by explicit first-word list (DDL, COPY TO,
/// EXPLAIN, SET ROLE, tier statements, …): inside an *implicit*
/// segment they commit the segment first and then run in autocommit
/// exactly as before this change (a documented deviation from
/// PostgreSQL's transactional DDL — see `docs/PROTOCOL.md`); inside
/// an *explicit* block they keep today's publish-first behaviour
/// and no boundary is applied. Every other piece — including ones
/// whose first word is not recognized at all — is `Normal` and runs
/// inside the segment, so an execution error rolls the segment back
/// (#385); syntax errors are caught earlier still, by the
/// whole-string pre-parse in `do_query`.
#[derive(Clone, Copy, PartialEq)]
enum SimplePieceKind {
    Normal,
    Boundary,
    Vacuum,
    Begin,
    Commit,
    Rollback,
    Savepoint,
}

/// The transaction segment a multi-statement simple Query is
/// currently inside: nothing (autocommit), an implicit segment we
/// opened for this string (committed at the string's end or at a
/// dividing piece, rolled back on error), or an explicit block
/// (opened by a BEGIN piece in this string, converted from an
/// implicit segment by BEGIN, or already open when the string
/// arrived — left open/aborted for the client to end, as in
/// PostgreSQL).
#[derive(Clone, Copy, PartialEq)]
enum SimpleSeg {
    None,
    Implicit,
    Explicit,
}

fn simple_piece_kind(sql: &str) -> SimplePieceKind {
    match classify(sql) {
        SessionCmd::Begin => SimplePieceKind::Begin,
        SessionCmd::Commit => SimplePieceKind::Commit,
        SessionCmd::Rollback => SimplePieceKind::Rollback,
        SessionCmd::Savepoint(_)
        | SessionCmd::ReleaseSavepoint(_)
        | SessionCmd::RollbackToSavepoint(_) => SimplePieceKind::Savepoint,
        SessionCmd::CopyOut(_) | SessionCmd::RoleSet(_) => SimplePieceKind::Boundary,
        // COPY FROM in a multi-statement string is rejected before
        // the loop (existing wire limitation); Boundary is defensive.
        SessionCmd::CopyIn(_) => SimplePieceKind::Boundary,
        SessionCmd::Set(_)
        | SessionCmd::SetLocal(_)
        | SessionCmd::Reset(_)
        | SessionCmd::Show(_)
        | SessionCmd::ShowAll
        | SessionCmd::LockTable { .. }
        | SessionCmd::DiscardAll
        | SessionCmd::DiscardOther(_)
        | SessionCmd::Deallocate(_)
        | SessionCmd::Declare { .. }
        | SessionCmd::Fetch { .. }
        | SessionCmd::Move { .. }
        | SessionCmd::Close(_)
        | SessionCmd::Listen(_)
        | SessionCmd::Unlisten(_)
        | SessionCmd::Notify { .. }
        | SessionCmd::ListenBad(_)
        | SessionCmd::CopyBad(..)
        | SessionCmd::Unsupported(_) => SimplePieceKind::Normal,
        SessionCmd::Other => {
            let (word, _) = first_word(strip_leading_comments(sql));
            match word.as_str() {
                "VACUUM" => SimplePieceKind::Vacuum,
                // The explicit boundary list: statements the
                // explicit-transaction machinery cannot hold (the
                // DDL/layout plan kinds plus EXPLAIN and the
                // tier/verify admin forms the engine intercepts
                // before its parser). `SET`/`SHOW` reach this arm
                // only as SET TIER / SHOW TIERS. Everything else —
                // known DML and unrecognized first words alike — is
                // Normal: it runs inside the segment and any error
                // (unsupported statement, plan failure) rolls the
                // segment back instead of committing its prefix
                // (#385). Syntax errors never reach here: the
                // whole-string pre-parse in `do_query` rejects them
                // before anything executes.
                "CREATE" | "DROP" | "ALTER" | "REFRESH" | "SEAL" | "COMPRESS" | "BACKUP"
                | "EXPLAIN" | "ANALYZE" | "CLUSTER" | "REINDEX" | "GRANT" | "REVOKE"
                | "COMMENT" | "CALL" | "DO" | "CHECKPOINT" | "VERIFY" | "MOVE" | "SET" | "SHOW" => {
                    SimplePieceKind::Boundary
                }
                _ => SimplePieceKind::Normal,
            }
        }
    }
}

/// Open an implicit segment for this simple Query string: the same
/// session bookkeeping as the BEGIN arm (parameter snapshot for
/// transactional SET, savepoint/local state cleared), then the
/// engine staging buffer. No wire response is produced for the
/// implicit open itself.
fn implicit_tx_begin(inner: &Arc<ServerInner>, session: &Arc<std::sync::Mutex<SessionState>>) {
    let sid = {
        let mut guard = lock_session(session);
        guard.tx_params_snapshot = Some(guard.params.clone());
        guard.savepoint_params.clear();
        guard.tx_local_params.clear();
        guard.tx_local_saved.clear();
        guard.wrote_in_tx = false;
        guard.seq_session_id
    };
    inner.engine.explicit_tx_begin(sid);
}

/// Commit an implicit segment through the same atomic publish as
/// COMMIT, with the COMMIT arm's session cleanup. On failure the
/// staged rows are already discarded by the failed publish (the
/// engine ends the block either way), so the session parameters
/// restore to the segment snapshot exactly as a rollback would.
async fn implicit_tx_commit<C>(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    client: &mut C,
) -> Result<(), ErrorInfo>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    drop_cursors_at_commit(session);
    let sid = lock_session(session).seq_session_id;
    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let tok = arming.token.clone();
    let engine = inner.engine.clone();
    let outcome = spawn_engine_blocking(true, move || {
        engine.explicit_tx_commit(sid, Some(tok.as_ref()))
    })
    .await;
    arming.abort();
    lock_session(session).wrote_in_tx = false;
    match outcome {
        Ok(Ok(_)) => {
            end_tx_params(session, false);
            Ok(())
        }
        Ok(Err(e)) => {
            drop_all_cursors(session);
            end_tx_params(session, true);
            Err(map_engine_error(&e))
        }
        Err(_) => {
            drop_all_cursors(session);
            end_tx_params(session, true);
            Err(err_info(
                "XX000",
                "internal error during COMMIT".to_string(),
            ))
        }
    }
}

/// Roll back an implicit segment (statement error or a piece that
/// cannot run inside the implicit block): staged rows are discarded
/// invisibly, session parameters restore, cursors die, and any
/// publish-first effects a piece inside the segment nevertheless
/// applied are reported in a WARNING exactly as the ROLLBACK arm
/// reports them for an explicit block.
async fn implicit_tx_rollback<C>(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    client: &mut C,
) where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    drop_all_cursors(session);
    let sid = lock_session(session).seq_session_id;
    let effects = inner.engine.explicit_tx_rollback(sid);
    lock_session(session).wrote_in_tx = false;
    end_tx_params(session, true);
    if !effects.is_empty() {
        send_notice(
            client,
            "01000",
            &format!(
                "ROLLBACK discarded all staged changes. The following \
                 changes remain applied and were NOT rolled back: {}",
                effects.join("; ")
            ),
        )
        .await;
    }
}

#[async_trait]
impl SimpleQueryHandler for Backend {
    /// Replicate pgwire's `_on_query` (which runs `do_query` and
    /// sends ReadyForQuery) with cancel-cycle bookkeeping and —
    /// review N4 — delivery of pending `LISTEN` notifications
    /// between the statement's responses and ReadyForQuery, so
    /// the wire order is CommandComplete, NotificationResponse,
    /// ReadyForQuery (`C, A, Z`) exactly as in PostgreSQL.
    /// pgwire's `_on_query` offers no hook between the responses
    /// and its ReadyForQuery, hence the replication; every other
    /// behaviour (empty-query handling, the dummy-handle cancel
    /// race from [`install_cancel_routing`], transaction-status
    /// transitions, COPY IN suppressing ReadyForQuery) mirrors
    /// pgwire 0.43 exactly. The cycle is in flight from here
    /// until ReadyForQuery is sent, so a cancel in the gap
    /// before `do_query` arms its token latches for this query,
    /// while a cancel after ReadyForQuery is idle-time and
    /// ignored. The end marker runs on every path, including
    /// errors (pgwire then sends ReadyForQuery itself). For
    /// COPY IN, we return before CopyData arrives; the token
    /// stays registered as `current` and CopyDone/CopyFail end
    /// the cycle there.
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        clear_aborted_for_rollback_to(client, &query.query);
        let result = async {
            if !matches!(
                client.state(),
                pgwire::api::PgWireConnectionState::ReadyForQuery
            ) {
                return Err(PgWireError::NotReadyForQuery);
            }
            let mut transaction_status = client.transaction_status();
            client.set_state(pgwire::api::PgWireConnectionState::QueryInProgress);
            // Review N4: notifications queued before this
            // simple query precede its first response in PostgreSQL
            // (A, T, D, C, E/Z); self-NOTIFYs generated by this query
            // are still delivered after CommandComplete below.
            pump_notifications_for_client(client, &self.inner).await?;
            let query_string = query.query;
            let is_empty = query_string.chars().all(|c| c == ';' || c.is_whitespace());
            if is_empty {
                client
                    .feed(PgWireBackendMessage::EmptyQueryResponse(
                        pgwire::messages::response::EmptyQueryResponse::new(),
                    ))
                    .await?;
            } else {
                // pgwire's `get_cancel_receiver`: the session
                // extension holds our never-registered dummy
                // handle (see `install_cancel_routing`), so this
                // receiver can never fire Ok — replication keeps
                // the race shape identical to `_on_query`.
                let cancel_rx = match client.session_extensions().get::<Arc<ConnectionHandle>>() {
                    Some(handle) => Some(handle.start_query().await),
                    None => None,
                };
                let resp = if let Some(cancel_rx) = cancel_rx {
                    use futures::future::{select, Either};
                    match select(
                        SimpleQueryHandler::do_query(self, client, &query_string),
                        cancel_rx,
                    )
                    .await
                    {
                        Either::Left((result, _)) => result,
                        Either::Right(_) => Err(PgWireError::QueryCanceled),
                    }
                } else {
                    SimpleQueryHandler::do_query(self, client, &query_string).await
                }?;
                for r in resp {
                    match r {
                        Response::EmptyQuery => {
                            client
                                .feed(PgWireBackendMessage::EmptyQueryResponse(
                                    pgwire::messages::response::EmptyQueryResponse::new(),
                                ))
                                .await?;
                        }
                        Response::Query(results) => {
                            pgwire::api::query::send_query_response(client, results, true).await?;
                        }
                        Response::Execution(tag) => {
                            pgwire::api::query::send_execution_response(client, tag).await?;
                        }
                        Response::TransactionStart(tag) => {
                            pgwire::api::query::send_execution_response(client, tag).await?;
                            transaction_status = transaction_status.to_in_transaction_state();
                        }
                        Response::TransactionEnd(tag) => {
                            pgwire::api::query::send_execution_response(client, tag).await?;
                            transaction_status = transaction_status.to_idle_state();
                        }
                        Response::Error(e) => {
                            client
                                .feed(PgWireBackendMessage::ErrorResponse((*e).into()))
                                .await?;
                            // PostgreSQL reports the aborted state
                            // ('E') only while a transaction block is
                            // open; an error that ended an autocommit
                            // statement or an implicit simple-Query
                            // segment (rolled back inside `do_query`)
                            // reports idle ('I') — the engine state at
                            // response time decides (issue #378).
                            let session = session_state(client, &self.inner.engine);
                            let sid = lock_session(&session).seq_session_id;
                            transaction_status = if self.inner.engine.explicit_tx_is_active(sid) {
                                transaction_status.to_error_state()
                            } else {
                                transaction_status.to_idle_state()
                            };
                        }
                        Response::CopyIn(result) => {
                            pgwire::api::copy::send_copy_in_response(client, result).await?;
                            client.set_state(pgwire::api::PgWireConnectionState::CopyInProgress(
                                false,
                            ));
                        }
                        Response::CopyOut(result) => {
                            pgwire::api::copy::send_copy_out_response(client, result).await?;
                        }
                        Response::CopyBoth(result) => {
                            pgwire::api::copy::send_copy_both_response(client, result).await?;
                            client.set_state(pgwire::api::PgWireConnectionState::CopyInProgress(
                                false,
                            ));
                        }
                    }
                }
            }
            if !matches!(
                client.state(),
                pgwire::api::PgWireConnectionState::CopyInProgress(_)
            ) {
                // Review N4: notifications queued for this
                // session (its own NOTIFYs included) go out
                // after CommandComplete and before
                // ReadyForQuery, as in PostgreSQL. COPY IN
                // (above) never reaches here.
                pump_notifications_for_client(client, &self.inner).await?;
                // End the cancel cycle BEFORE ReadyForQuery goes on
                // the wire (#244b): once the client sees Z the
                // connection is idle from its point of view, so a
                // CancelRequest arriving after Z must be ignored,
                // not latched against a not-yet-ended cycle. (The
                // post-block `cancel_cycle_end` below still covers
                // early-error exits; ending twice is idempotent.
                // Extended Sync already ends its cycle before Z.)
                cancel_cycle_end(client);
                client.set_state(pgwire::api::PgWireConnectionState::ReadyForQuery);
                client.set_transaction_status(transaction_status);
                pgwire::api::query::send_ready_for_query(client, transaction_status).await?;
            }
            Ok::<(), PgWireError>(())
        }
        .await;
        cancel_cycle_end(client);
        result
    }

    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // A simple Query is a sync point: pending deferred extended
        // executes (if a client interleaved them) flush first.
        flush_deferred(&self.inner, client).await?;
        {
            let session = session_state(client, &self.inner.engine);
            let mut g = lock_session(&session);
            g.skip_until_sync = false;
            g.deferred_binds_credit = 0;
            g.deferred_execute_seq = 0;
            g.deferred_no_data.clear();
            g.deferred_parse_complete_after.clear();
            g.ext_notify_pumped = false;
        }
        let pieces = split_top_level(query);
        // COPY FROM STDIN in a multi-statement simple query cannot be
        // interleaved with following statements over this protocol
        // path (pgwire sends all responses before CopyData arrives).
        if pieces.len() > 1
            && pieces
                .iter()
                .any(|p| matches!(classify(p), SessionCmd::CopyIn(_) | SessionCmd::CopyBad(..)))
        {
            return Ok(vec![Response::Error(Box::new(err_info(
                "42601",
                "COPY FROM STDIN cannot be combined with other statements in one simple query"
                    .to_string(),
            )))]);
        }
        // A string holding two or more statements runs as one
        // implicit transaction block, as in PostgreSQL (issue #378):
        // an implicit segment commits at the end of the string or at
        // a dividing COMMIT/ROLLBACK piece, is rolled back whole on
        // any error inside it, and a BEGIN piece converts it into an
        // explicit block (rows staged before that BEGIN belong to the
        // block). A single-statement string takes exactly the
        // autocommit path below, untouched. Measured against
        // PostgreSQL 18.7 (`sq378.py` cases C1-C22): the segment
        // rules, the SAVEPOINT refusal inside an implicit segment
        // (25P01) and the VACUUM refusal (25001) all match; the only
        // divergence kept is implicit segments ending at a `Boundary`
        // piece (see `SimplePieceKind`).
        let multi = pieces.len() > 1;
        let session = session_state(client, &self.inner.engine);
        let mut seg = if multi
            && self
                .inner
                .engine
                .explicit_tx_is_active(lock_session(&session).seq_session_id)
        {
            SimpleSeg::Explicit
        } else {
            SimpleSeg::None
        };
        // PostgreSQL parses the whole Query string before executing
        // any of it (#385): a syntax error anywhere in the string
        // runs nothing. Pre-parse every engine (`Other`) piece with
        // the same parser execution will use (`Engine::parse_one`)
        // and reject the string up front on the first parse failure.
        // Session pieces (SET/BEGIN/…) are classified and validated
        // in this layer; the tier/verify admin forms the engine
        // intercepts before its parser are validated with the tier
        // parser instead. Inside an already-open explicit block the
        // refusal also marks the block aborted, as a statement
        // error there does in PostgreSQL.
        if multi {
            for piece in &pieces {
                if !matches!(classify(piece), SessionCmd::Other) {
                    continue;
                }
                let (word, rest) = first_word(strip_leading_comments(piece));
                let (word2, _) = first_word(rest.trim_start());
                // Forms the engine intercepts before its parser
                // (`try_role_statement` on the raw SQL: CREATE/ALTER/
                // DROP ROLE|USER|SEQUENCE, ALTER DEFAULT PRIVILEGES,
                // GRANT/REVOKE, ALTER … OWNER TO) are validated by
                // their own lexer at execution; `parse_one` would
                // reject spellings execution accepts (CREATE ROLE …
                // LOGIN), breaking batches that work today.
                let intercepted = matches!(
                    (word.as_str(), word2.as_str()),
                    ("CREATE" | "ALTER" | "DROP", "ROLE" | "USER" | "SEQUENCE")
                        | ("ALTER", "DEFAULT")
                        | ("GRANT" | "REVOKE", _)
                ) || (word == "ALTER"
                    && matches!(word2.as_str(), "TABLE" | "VIEW" | "SEQUENCE" | "FUNCTION")
                    && piece
                        .to_ascii_uppercase()
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .windows(2)
                        .any(|w| w[0] == "OWNER" && w[1] == "TO"));
                if intercepted {
                    continue;
                }
                let parse_err = match word.as_str() {
                    // Intercepted before the parser at execution
                    // (`try_tier_statement`): validate with the
                    // tier parser, whose errors are the execution
                    // errors for these forms.
                    "MOVE" | "SET" | "SHOW" => match crate::tiering::parse_tier_statement(piece) {
                        Some(Err(e)) => Some(e),
                        _ => None,
                    },
                    // `VERIFY TABLE <name>` is intercepted whole by
                    // the engine before its parser; its only syntax
                    // is the name token, checked at execution.
                    "VERIFY" => None,
                    _ => self.inner.engine.parse_one(piece).err(),
                };
                if let Some(e) = parse_err {
                    let sid = lock_session(&session).seq_session_id;
                    if self.inner.engine.explicit_tx_is_active(sid) {
                        self.inner.engine.explicit_tx_mark_aborted(sid);
                    }
                    return Ok(vec![Response::Error(Box::new(map_engine_error(&e)))]);
                }
            }
        }
        let mut responses = Vec::new();
        for piece in &pieces {
            clear_aborted_for_rollback_to(client, piece);
            if !multi {
                let resp = handle_sql(&self.inner, client, piece, None, None).await;
                let is_error = matches!(resp, Response::Error(_));
                responses.push(resp);
                if is_error {
                    break;
                }
                continue;
            }
            match simple_piece_kind(piece) {
                SimplePieceKind::Begin => {
                    if seg == SimpleSeg::Implicit {
                        // PostgreSQL: BEGIN inside the implicit block
                        // converts it into the explicit block instead
                        // of committing the rows staged so far (they
                        // roll back with the block if it later
                        // aborts). The session snapshot, engine
                        // staging buffer and GUC/role captures are
                        // already in place from the implicit open.
                        seg = SimpleSeg::Explicit;
                        responses.push(Response::TransactionStart(Tag::new("BEGIN")));
                        continue;
                    }
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        break;
                    }
                    seg = SimpleSeg::Explicit;
                }
                SimplePieceKind::Commit => {
                    let was_implicit = seg == SimpleSeg::Implicit;
                    // For an implicit segment the COMMIT arm finds the
                    // engine block open (ours) and publishes it; for
                    // explicit/None it keeps its existing behaviour
                    // (publish, or the no-transaction notice).
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if was_implicit {
                        seg = SimpleSeg::None;
                        if is_error {
                            // The failed publish already discarded the
                            // staged rows and ended the block; restore
                            // the session snapshot now (an implicit
                            // segment has no later ROLLBACK piece to
                            // do it, unlike an explicit block).
                            end_tx_params(&session, true);
                            lock_session(&session).wrote_in_tx = false;
                        }
                    } else if seg == SimpleSeg::Explicit {
                        seg = SimpleSeg::None;
                    }
                    if is_error {
                        break;
                    }
                }
                SimplePieceKind::Rollback => {
                    // Discards an implicit segment's staged rows (or
                    // ends an explicit block) through the existing
                    // arm; the next piece starts a fresh segment.
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    seg = SimpleSeg::None;
                    if is_error {
                        break;
                    }
                }
                SimplePieceKind::Savepoint => {
                    if seg == SimpleSeg::Implicit {
                        // PostgreSQL refuses savepoints inside the
                        // implicit block (25P01) and the refusal
                        // aborts the whole implicit segment.
                        implicit_tx_rollback(&self.inner, &session, client).await;
                        seg = SimpleSeg::None;
                        let what = match classify(piece) {
                            SessionCmd::ReleaseSavepoint(_) => "RELEASE SAVEPOINT",
                            SessionCmd::RollbackToSavepoint(_) => "ROLLBACK TO SAVEPOINT",
                            _ => "SAVEPOINT",
                        };
                        responses.push(Response::Error(Box::new(err_info(
                            "25P01",
                            format!("{what} can only be used in transaction blocks"),
                        ))));
                        break;
                    }
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        break;
                    }
                }
                SimplePieceKind::Boundary => {
                    if seg == SimpleSeg::Implicit {
                        seg = SimpleSeg::None;
                        if let Err(info) = implicit_tx_commit(&self.inner, &session, client).await {
                            responses.push(Response::Error(Box::new(info)));
                            break;
                        }
                    }
                    // Explicit segments keep today's behaviour (the
                    // engine publish-firsts inside the block); no
                    // segment is open after an implicit commit.
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        break;
                    }
                }
                SimplePieceKind::Vacuum => {
                    if seg == SimpleSeg::Explicit {
                        // Inside an explicit block VACUUM keeps the
                        // existing publish-first + WARNING behaviour.
                        let resp = handle_sql(&self.inner, client, piece, None, None).await;
                        let is_error = matches!(resp, Response::Error(_));
                        responses.push(resp);
                        if is_error {
                            break;
                        }
                    } else {
                        // PostgreSQL: VACUUM cannot run inside a
                        // transaction block — an implicit segment is
                        // one, so the refusal aborts the segment.
                        if seg == SimpleSeg::Implicit {
                            implicit_tx_rollback(&self.inner, &session, client).await;
                            seg = SimpleSeg::None;
                        }
                        responses.push(Response::Error(Box::new(err_info(
                            "25001",
                            "VACUUM cannot run inside a transaction block".to_string(),
                        ))));
                        break;
                    }
                }
                SimplePieceKind::Normal => {
                    if seg == SimpleSeg::None {
                        implicit_tx_begin(&self.inner, &session);
                        seg = SimpleSeg::Implicit;
                    }
                    // Staged bytes already in this implicit segment:
                    // a `53200` from this piece against a non-empty
                    // segment is the cumulative staged-bytes bound
                    // (#386), which autocommit never had (it bound
                    // each statement individually). Flush the chunk
                    // staged so far as its own commit and retry the
                    // piece once in a fresh segment, so a batch that
                    // succeeded statement-by-statement on main still
                    // succeeds here; only a later failure then leaves
                    // the flushed chunk committed (documented
                    // deviation for over-limit implicit batches).
                    let was_implicit = seg == SimpleSeg::Implicit;
                    let bytes_before = if was_implicit {
                        self.inner
                            .engine
                            .explicit_tx_buffer_bytes(lock_session(&session).seq_session_id)
                    } else {
                        0
                    };
                    let mut resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let over_limit = bytes_before > 0
                        && matches!(&resp, Response::Error(e) if e.code == "53200");
                    if over_limit {
                        seg = SimpleSeg::None;
                        match implicit_tx_commit(&self.inner, &session, client).await {
                            Ok(()) => {
                                implicit_tx_begin(&self.inner, &session);
                                seg = SimpleSeg::Implicit;
                                resp = handle_sql(&self.inner, client, piece, None, None).await;
                            }
                            Err(info) => {
                                responses.push(Response::Error(Box::new(info)));
                                break;
                            }
                        }
                    }
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        if seg == SimpleSeg::Implicit {
                            implicit_tx_rollback(&self.inner, &session, client).await;
                            seg = SimpleSeg::None;
                        }
                        // An explicit segment stays open and aborted
                        // for the client's COMMIT/ROLLBACK, as today.
                        break;
                    }
                }
            }
        }
        if multi && seg == SimpleSeg::Implicit {
            // End of the string commits the implicit segment. A
            // failed publish (e.g. a deferred key conflict) surfaces
            // as the string's error after the statement responses,
            // exactly like a failed COMMIT piece.
            if let Err(info) = implicit_tx_commit(&self.inner, &session, client).await {
                responses.push(Response::Error(Box::new(info)));
            }
        }
        if responses.is_empty() {
            responses.push(Response::EmptyQuery);
        }
        Ok(responses)
    }
}

// ---------------------------------------------------------------------------
// Deferred executemany coalescing (Phase 7b, extended protocol only)
// ---------------------------------------------------------------------------
//
// A pipelined client (psycopg3 `executemany`, pgjdbc batch) sends
// many Bind/Execute pairs for one INSERT statement before Sync.
// Executing each one separately costs a full engine append (and, in
// Raft mode, a proposal round trip) per row. Instead, eligible
// executes are queued in the session (`DeferredExecutes`) with NO
// response sent, and flushed as one coalesced
// `try_execute_insert_many` at Sync/Flush/(before any message whose
// response must not overtake the pending CommandCompletes).
//
// Wire order is preserved exactly: each deferred Bind's BindComplete
// is suppressed at Bind time and re-sent interleaved with its
// CommandComplete at flush. If execute `s` of a batch fails, the
// flush sends CommandCompletes for `< s`, the ErrorResponse for `s`,
// drops the rest, and sets `skip_until_sync` (PostgreSQL pipeline
// semantics: further executes until Sync are consumed silently).
// The already-committed prefix is exactly what per-execute
// autocommit would have committed.
//
// Describe(portal) handling (Phase 7d, Bug #16): psycopg/libpq
// pipeline sends Bind/Describe/Execute per row. Flushing the
// batch at Describe (the only way to answer it in-order without
// queueing) made every batch size 1 (~650 rows/s loopback).
// Instead, a Describe for the unnamed portal whose bind was
// suppressed and whose statement is coalescing-eligible queues
// a NoData marker (the statement is a fast INSERT without
// RETURNING, so its portal description is always NoData); the
// flush interleaves that NoData between the execute's
// BindComplete and CommandComplete — byte-identical wire order.
// Any other Describe flushes first, as before.
//
// Parse handling (Bug #22): clients using the *unnamed* statement
// send `Parse/Bind/Execute` per row (one Sync per N in pipeline
// mode). Flushing the batch at every Parse collapsed the batch
// to one execute per append — on a disk store that is one WAL
// group-commit fsync per row (~1k rows/s, vs ~150k for the named
// pipeline). Instead, a Parse arriving while a batch is pending
// queues its ParseComplete after the last deferred execute
// (identical unnamed re-Parses also skip the re-parse; see
// `store_parsed_statement`), and the flush re-emits it after
// that execute's CommandComplete. Durability is unchanged: the
// whole Sync interval lands in ONE append whose WAL fsync
// completes before any of its CommandCompletes (or the Sync's
// ReadyForQuery) is sent — exactly the per-execute fsync-then-ack
// ordering, coalesced. A Sync-per-row client still pays one
// fsync per row, as it must. Error semantics stay
// PostgreSQL-like: a failing execute commits the already-queued
// prefix, its ParseComplete predecessors are emitted in order,
// and queued responses after it are dropped until Sync.

const DEFERRED_MAX_SETS: usize = 8192;

/// Remove and count pending NoData markers for execute `seq`.
/// Markers arrive in nondecreasing seq order and flushes emit in
/// seq order, so matching markers are always at the front.
fn take_no_data_markers(session: &std::sync::Mutex<SessionState>, seq: usize) -> usize {
    let mut g = lock_session(session);
    let mut n = 0;
    while g.deferred_no_data.front() == Some(&seq) {
        g.deferred_no_data.pop_front();
        n += 1;
    }
    n
}

/// Remove and count pending ParseComplete markers queued *after*
/// execute `seq` (Bug #22; see `SessionState::deferred_parse_complete_after`).
/// Same FIFO/front-pop discipline as `take_no_data_markers`.
fn take_parse_complete_markers(session: &std::sync::Mutex<SessionState>, seq: usize) -> usize {
    let mut g = lock_session(session);
    let mut n = 0;
    while g.deferred_parse_complete_after.front() == Some(&seq) {
        g.deferred_parse_complete_after.pop_front();
        n += 1;
    }
    n
}

/// pgwire's unnamed portal may arrive as a missing name, an empty
/// string (what real clients send), or the internal default constant.
fn is_unnamed_portal(name: Option<&str>) -> bool {
    match name {
        None | Some("") => true,
        Some(n) => n == pgwire::api::DEFAULT_NAME,
    }
}

fn deferred_sql_eligible(sql: &str, param_count: usize) -> bool {
    matches!(classify(sql), SessionCmd::Other)
        && crate::sql::exec::parse_fast_insert(sql).is_some_and(|p| p.param_count == param_count)
}

/// Memoised `deferred_sql_eligible` (one-entry session cache; a
/// pipeline re-checks one named statement per row).
fn deferred_sql_eligible_cached(
    session: &std::sync::Mutex<SessionState>,
    sql: &str,
    param_count: usize,
) -> bool {
    {
        let g = lock_session(session);
        if let Some((cached_sql, cached_n, value)) = &g.elig_cache {
            if cached_sql == sql && *cached_n == param_count {
                return *value;
            }
        }
    }
    let value = deferred_sql_eligible(sql, param_count);
    lock_session(session).elig_cache = Some((sql.to_string(), param_count, value));
    value
}

/// Flush queued deferred executes, sending their
/// BindComplete/CommandComplete pairs (and one trailing
/// BindComplete per suppressed bind that has no queued execute, on
/// success). Returns `(errored, trailing_binds_sent)`.
async fn flush_deferred<C>(inner: &Arc<ServerInner>, client: &mut C) -> PgWireResult<(bool, usize)>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let session = session_state(client, &inner.engine);
    let (deferred, binds, next_seq) = {
        let mut g = lock_session(&session);
        (
            g.deferred.take(),
            std::mem::take(&mut g.deferred_binds),
            g.deferred_execute_seq,
        )
    };
    let Some(d) = deferred else {
        // Binds whose executes have not arrived yet: their would-be
        // execute sequence numbers start at `next_seq`.
        for j in 0..binds {
            client
                .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                .await?;
            for _ in 0..take_no_data_markers(&session, next_seq + j) {
                client
                    .feed(PgWireBackendMessage::NoData(
                        pgwire::messages::data::NoData::new(),
                    ))
                    .await?;
            }
        }
        if binds > 0 {
            lock_session(&session).deferred_binds_credit += binds;
        }
        return Ok((false, binds));
    };
    let sets_len = d.sets.len();
    let trailing = binds.saturating_sub(sets_len);
    let binds_sent = d.binds_sent;
    let timeout_ms = resolve_statement_timeout(inner, &session);
    // fix: the deferred-insert sub-paths below run the fast
    // INSERT machinery on blocking threads; without installing the
    // session limit as a `LimitOverride` they only ever saw the
    // engine default, so a session `SET esuyo_query_memory_limit`
    // (incl. bound-parameter payload charges) was invisible there.
    let query_limit = resolve_query_memory_limit(inner, &session);
    // Operator ceiling for set_config's SUSET check (#171).
    let operator_limit = inner.config.query_memory_limit_bytes;
    // The statement deadline starts when the execute entered the
    // pipeline, not at flush: arm with the remaining budget
    // (ZERO once exhausted, which fails the batch before it
    // applies anything instead of granting a fresh full timeout).
    let remaining = if timeout_ms > 0 {
        Some(Duration::from_millis(timeout_ms).saturating_sub(d.queued_at.elapsed()))
    } else {
        None
    };
    let arming = arm_query_cancel_with_timeout(client, remaining).await;
    let token = arming.token.clone();
    let seq_session_id = lock_session(&session).seq_session_id;

    // Pre-validate coalescing eligibility; anything unexpected falls
    // back to plain per-set execution (identical wire behaviour).
    // Inside an explicit transaction block the coalesced path is
    // forbidden: it writes directly and would bypass session
    // staging (rows visible before COMMIT, immune to ROLLBACK).
    // The sequential fallback runs each set through the normal
    // engine path, which stages it (the transactions design notes).
    let coalesce = !inner.engine.explicit_tx_is_active(seq_session_id)
        && crate::sql::exec::parse_fast_insert(&d.sql)
            .is_some_and(|p| d.sets.iter().all(|s| s.len() == p.param_count));

    #[allow(clippy::large_enum_variant)]
    enum Outcome {
        Done(Vec<u64>),
        Failed(Vec<u64>, ErrorInfo),
    }
    let outcome: Outcome = if !coalesce {
        // Sequential fallback (unreachable in practice: eligibility
        // was checked at defer time with the same deterministic
        // parser). Sends its own pairs inline below via Done/Failed
        // bookkeeping is not possible here, so execute now and
        // report through the same outcome channel: per-set results
        // are appended as they succeed.
        let mut done: Vec<u64> = Vec::new();
        let mut failed: Option<ErrorInfo> = None;
        for set in &d.sets {
            // Per-set SchemaChanged retry (review fix 2): each set
            // is its own autocommit statement and SchemaChanged
            // fires before anything of this set is written.
            let mut attempt: u32 = 0;
            let res: Result<QueryResult, ErrorInfo> = loop {
                attempt += 1;
                let sql_owned = d.sql.clone();
                let hints_owned = d.param_oids.clone();
                let set_owned = set.clone();
                let engine = inner.engine.clone();
                let tok = token.clone();
                // carry the session zone into the blocking
                // thread (its thread-local would default to UTC and
                // mis-read every naive temporal parameter).
                let zone_name = resolve_session_zone_name(&session);
                match run_engine_blocking_typed_lane(
                    engine,
                    token.clone(),
                    move |e| {
                        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                        let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                        let _operator_ceiling =
                            crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                        e.execute_params_typed_cancel_in_session(
                            &sql_owned,
                            &set_owned,
                            &hints_owned,
                            tok,
                            seq_session_id,
                        )
                    },
                    true,
                )
                .await
                {
                    Ok(qr) => break Ok(qr),
                    Err(e) if e.is_schema_changed() && attempt < SCHEMA_CHANGED_RETRIES => {
                        tokio::time::sleep(Duration::from_millis(1u64 << attempt.min(4))).await;
                        continue;
                    }
                    Err(e) => break Err(e.into_info()),
                }
            };
            match res {
                Ok(QueryResult::Command { rows_affected, .. }) => done.push(rows_affected),
                Ok(_) => done.push(0),
                Err(info) => {
                    failed = Some(info);
                    break;
                }
            }
        }
        match failed {
            Some(info) => Outcome::Failed(done, info),
            None => Outcome::Done(done),
        }
    } else {
        let started = std::time::Instant::now();
        // SchemaChanged retry (review fix 2) is only sound when
        // NOTHING of the batch was written: a typed SchemaChanged
        // with `committed_executes == 0` fired before the point of
        // no return, so the whole batch can safely re-run against
        // the fresh handle. Once any execute committed, the batch
        // is never replayed (that would duplicate rows).
        let mut attempt: u32 = 0;
        let outcome: Outcome = loop {
            attempt += 1;
            let engine = inner.engine.clone();
            let sql_owned = d.sql.clone();
            let hints_owned = d.param_oids.clone();
            let sets_owned = d.sets.clone();
            let tok = token.clone();
            // carry the session zone into the coalesced batch
            // thread (see the sequential fallback above).
            let zone_name = resolve_session_zone_name(&session);
            let handle = spawn_engine_blocking(true, move || {
                let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                let _operator_ceiling =
                    crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                crate::sql::exec::try_execute_insert_many(
                    &engine,
                    &sql_owned,
                    &sets_owned,
                    &hints_owned,
                    Some(tok.as_ref()),
                )
            });
            match await_blocking_with_grace(handle, &token).await {
                Ok(Some(Ok(out))) => break Outcome::Done(out.per_execute_rows),
                Ok(Some(Err(f))) => {
                    if matches!(f.error, EngineError::SchemaChanged(_))
                        && f.committed_executes == 0
                        && attempt < SCHEMA_CHANGED_RETRIES
                    {
                        tokio::time::sleep(Duration::from_millis(1u64 << attempt.min(4))).await;
                        continue;
                    }
                    let mut rows = f.per_execute_rows;
                    rows.truncate(f.committed_executes);
                    break Outcome::Failed(rows, map_engine_error(&f.error));
                }
                Ok(None) => {
                    break Outcome::Failed(
                        Vec::new(),
                        err_info(
                            "XX000",
                            "deferred INSERT batch lost coalescing eligibility".to_string(),
                        ),
                    )
                }
                Err(info) => break Outcome::Failed(Vec::new(), info),
            }
        };
        // Metrics: the coalesced path bypasses engine-level
        // recording, so record here — one success per committed
        // execute plus one error for the failing execute,
        // mirroring the sequential fallback's per-set accounting.
        let elapsed = started.elapsed();
        let per_set = if sets_len > 0 {
            elapsed
                .checked_div(u32::try_from(sets_len).unwrap_or(u32::MAX))
                .unwrap_or(elapsed)
        } else {
            elapsed
        };
        let registry = inner.engine.metrics_registry();
        match &outcome {
            Outcome::Done(rows) => {
                for rows_affected in rows {
                    registry.record_statement(
                        crate::ops::StatementKind::Insert,
                        false,
                        per_set,
                        *rows_affected,
                    );
                }
            }
            Outcome::Failed(rows, _) => {
                for rows_affected in rows {
                    registry.record_statement(
                        crate::ops::StatementKind::Insert,
                        false,
                        per_set,
                        *rows_affected,
                    );
                }
                registry.record_statement(crate::ops::StatementKind::Insert, true, elapsed, 0);
            }
        }
        outcome
    };

    arming.abort();
    let (committed_rows, error_info) = match outcome {
        Outcome::Done(rows) => (rows, None),
        Outcome::Failed(rows, info) => (rows, Some(info)),
    };
    let committed_sets = committed_rows.len();

    for (i, rows_affected) in committed_rows.iter().enumerate() {
        if i >= binds_sent {
            client
                .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                .await?;
        }
        // Queued Describe(portal) response for this execute
        // (BindComplete, NoData, CommandComplete — PostgreSQL
        // order). Zero for clients that never describe.
        for _ in 0..take_no_data_markers(&session, d.first_seq + i) {
            client
                .feed(PgWireBackendMessage::NoData(
                    pgwire::messages::data::NoData::new(),
                ))
                .await?;
        }
        client
            .feed(PgWireBackendMessage::CommandComplete(
                command_tag("INSERT", *rows_affected).into(),
            ))
            .await?;
        // ParseCompletes queued after this execute (Bug #22: the
        // next row's unnamed Parse arrived while this batch was
        // deferred). Wire order: CommandComplete, then the
        // ParseComplete(s) that followed it in the pipeline.
        for _ in 0..take_parse_complete_markers(&session, d.first_seq + i) {
            client
                .feed(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
                .await?;
        }
    }
    if !committed_rows.is_empty() {
        if client.transaction_status() == TransactionStatus::Transaction {
            lock_session(&session).wrote_in_tx = true;
        }
        if let Some(state) = inner.replication_state() {
            let _ = client
                .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                    "esuyo_last_write_seq".to_string(),
                    state.last_write_seq().to_string(),
                )))
                .await;
        }
    }

    match error_info {
        None => {
            for j in 0..trailing {
                client
                    .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                    .await?;
                for _ in 0..take_no_data_markers(&session, d.first_seq + sets_len + j) {
                    client
                        .feed(PgWireBackendMessage::NoData(
                            pgwire::messages::data::NoData::new(),
                        ))
                        .await?;
                }
            }
            if trailing > 0 {
                lock_session(&session).deferred_binds_credit += trailing;
            }
            Ok((false, trailing))
        }
        Some(info) => {
            // The failing execute's BindComplete legitimately
            // precedes its ErrorResponse; later queued executes are
            // skipped entirely (pipeline semantics).
            if committed_sets >= binds_sent {
                let _ = client
                    .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                    .await;
            }
            for _ in 0..take_no_data_markers(&session, d.first_seq + committed_sets) {
                let _ = client
                    .feed(PgWireBackendMessage::NoData(
                        pgwire::messages::data::NoData::new(),
                    ))
                    .await;
            }
            let _ = client
                .send(PgWireBackendMessage::ErrorResponse(info.into()))
                .await;
            {
                let mut g = lock_session(&session);
                g.skip_until_sync = true;
                // Pipeline aborted: queued executes (and their
                // Describe markers) are dropped, never answered.
                g.deferred_no_data.clear();
                g.deferred_parse_complete_after.clear();
            }
            if client.transaction_status() == TransactionStatus::Transaction {
                client.set_transaction_status(TransactionStatus::Error);
            }
            let sid = lock_session(&session).seq_session_id;
            inner.engine.explicit_tx_mark_aborted(sid);
            Ok((true, 0))
        }
    }
}

/// Parse `message` and store the resulting statement in the
/// portal store (shared by the immediate and deferred-ParseComplete
/// paths of `on_parse`).
///
/// Identical unnamed re-Parse shortcut (Bug #22): pipelined
/// unnamed clients re-Parse byte-identical SQL + type OIDs per row.
/// `parse_sql` only syntax-checks (a pure function of the string),
/// so when the stored unnamed statement is already exactly this
/// SQL/OID set, re-parsing cannot change the outcome — skip it.
/// (Named statements are parsed once by definition; DEALLOCATE /
/// DISCARD remove the stored entry, so a stale hit is impossible
/// through those paths.)
async fn store_parsed_statement<C>(
    client: &mut C,
    message: &Parse,
    parser: Arc<PgQueryParser>,
) -> PgWireResult<()>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore<Statement = PgStatement>,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if is_unnamed_portal(message.name.as_deref()) {
        let want_oids: Vec<Option<u32>> = message
            .type_oids
            .iter()
            .map(|oid| (*oid != 0).then_some(*oid))
            .collect();
        if let Some(Entry::Value(stmt)) = client
            .portal_store()
            .get_statement(pgwire::api::DEFAULT_NAME)
        {
            if stmt.statement.sql == message.query && stmt.statement.param_oids == want_oids {
                return Ok(());
            }
        }
    }
    let name = message
        .name
        .clone()
        .unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned());
    match StoredStatement::parse(client, message, parser).await? {
        Some(stmt) => client.portal_store().put_statement(Arc::new(stmt)),
        None => client.portal_store().put_empty_statement(&name),
    }
    Ok(())
}

/// Upper bound for a single Execute's row limit. pgwire pre-allocates a
/// `Vec` with `max_rows as usize` capacity when fetching a portal, so a
/// hostile negative value (cast to `usize::MAX`) panics with "capacity
/// overflow" and a huge positive value reserves gigabytes. PostgreSQL
/// treats `max_rows <= 0` as "unlimited"; normalize anything past this
/// cap to 0 (unlimited) before delegating to pgwire.
const MAX_EXECUTE_ROWS: i32 = 1_000_000;

#[async_trait]
impl ExtendedQueryHandler for Backend {
    type Statement = PgStatement;
    type QueryParser = PgQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(PgQueryParser {
            inner: self.inner.clone(),
        })
    }

    /// Parse and store the statement. The ParseComplete normally
    /// goes out immediately, but when a deferred batch is pending
    /// the response is *queued* after the last deferred execute
    /// (Bug #22) instead of flushing the batch here: flushing at
    /// every Parse collapsed a pipelined unnamed-statement stream
    /// (`Parse/Bind/Execute` repeated, one Sync per N) to one
    /// execute per append — one WAL group-commit fsync per row
    /// (~0.5-0.7 ms/row on the bench host, ~1k rows/s vs ~150k for
    /// the named-statement pipeline). `flush_deferred` re-emits
    /// the queued ParseComplete(s) interleaved after that
    /// execute's CommandComplete, preserving exact wire order;
    /// a parse error flushes the committed prefix first, then
    /// aborts the pipeline until Sync (PostgreSQL semantics).
    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Parse name={:?} sql={:?} oids={:?}",
            message.name, message.query, message.type_oids
        ));
        let session = session_state(client, &self.inner.engine);
        // Pipeline aborted by an earlier error: remaining messages
        // until Sync are consumed silently (PostgreSQL pipeline
        // semantics), Parse included — its statement is not stored
        // and no ParseComplete is sent.
        if lock_session(&session).skip_until_sync {
            return Ok(());
        }
        pump_notifications_at_ext_start(client, &self.inner, &session).await?;
        let defer_pc = {
            let g = lock_session(&session);
            g.deferred.is_some() && client.transaction_status() != TransactionStatus::Error
        };
        if !defer_pc {
            // No pending batch to overtake: flush first (their
            // CommandCompletes must not be overtaken by this
            // ParseComplete), then parse and answer immediately.
            flush_deferred(&self.inner, client).await?;
            if let Err(e) = store_parsed_statement(client, &message, self.query_parser()).await {
                lock_session(&session).skip_until_sync = true;
                mark_extended_error(client, &self.inner);
                return Err(e);
            }
            // Remember the name so DISCARD ALL / DEALLOCATE ALL can
            // remove it from the portal store (#167).
            lock_session(&session).prepared_names.insert(
                message
                    .name
                    .clone()
                    .unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned()),
            );
            client
                .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
                .await?;
            return Ok(());
        }
        if let Err(e) = store_parsed_statement(client, &message, self.query_parser()).await {
            // Flush the committed prefix before reporting the parse
            // error — but if that flush itself fails, the earlier
            // failure is the one reported: the prefix could not be
            // acknowledged, so the parse error must not mask it.
            let flush_result = flush_deferred(&self.inner, client).await;
            {
                let mut g = lock_session(&session);
                g.skip_until_sync = true;
                g.deferred_no_data.clear();
                g.deferred_parse_complete_after.clear();
            }
            mark_extended_error(client, &self.inner);
            return Err(match flush_result {
                Err(flush_err) => flush_err,
                Ok(_) => e,
            });
        }
        // Remember the name so DISCARD ALL / DEALLOCATE ALL can
        // remove it from the portal store (#167).
        lock_session(&session).prepared_names.insert(
            message
                .name
                .clone()
                .unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned()),
        );
        // Queue this ParseComplete after the last deferred execute
        // so far (`deferred_execute_seq` is the next execute's seq).
        let seq = lock_session(&session).deferred_execute_seq;
        if seq > 0 {
            lock_session(&session)
                .deferred_parse_complete_after
                .push_back(seq - 1);
        }
        Ok(())
    }

    /// Default bind, except: for a bind whose Execute will be
    /// deferred, the BindComplete is suppressed (counted in the
    /// session) and re-sent interleaved at flush time. Any other
    /// bind first flushes pending deferred executes so its
    /// BindComplete cannot overtake their CommandCompletes.
    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Bind portal={:?} stmt={:?} nparams={} param_fmts={:?} result_fmts={:?}",
            message.portal_name,
            message.statement_name,
            message.parameters.len(),
            message.parameter_format_codes,
            message.result_column_format_codes
        ));
        let statement_name = message
            .statement_name
            .as_deref()
            .unwrap_or(pgwire::api::DEFAULT_NAME);
        let portal_name = message
            .portal_name
            .as_deref()
            .unwrap_or(pgwire::api::DEFAULT_NAME);
        let session = session_state(client, &self.inner.engine);
        let skip = lock_session(&session).skip_until_sync;
        let tx_error = client.transaction_status() == TransactionStatus::Error;
        if !skip {
            pump_notifications_at_ext_start(client, &self.inner, &session).await?;
        }

        let mut suppress = false;
        let mut suppress_sql = String::new();
        let mut suppress_hints: Vec<Option<u32>> = Vec::new();
        match client.portal_store().get_statement(statement_name) {
            Some(Entry::Value(statement)) => {
                let portal = match Portal::try_new(&message, statement) {
                    Ok(p) => p,
                    Err(e) => {
                        if !skip {
                            mark_extended_error(client, &self.inner);
                        }
                        return Err(e);
                    }
                };
                suppress = is_unnamed_portal(message.portal_name.as_deref())
                    && !skip
                    && !tx_error
                    && deferred_sql_eligible_cached(
                        &session,
                        &portal.statement.statement.sql,
                        portal.parameters.len(),
                    );
                if suppress {
                    suppress_sql = portal.statement.statement.sql.clone();
                    // Deferred batches key on the EFFECTIVE (inferred)
                    // parameter types returned by `decode_params`, not
                    // the raw client Parse OIDs: comparing against the
                    // raw hints flushed the pending batch on every Bind
                    // of a pipelined executemany (each row then executed
                    // separately, ~2x slower than main). Mirror
                    // `decode_params`' hint computation exactly.
                    suppress_hints = (0..portal.parameters.len())
                        .map(|i| {
                            portal
                                .statement
                                .statement
                                .param_types
                                .get(i)
                                .copied()
                                .flatten()
                                .or_else(|| {
                                    portal
                                        .statement
                                        .parameter_types
                                        .get(i)
                                        .cloned()
                                        .flatten()
                                        .map(|t| t.oid())
                                })
                                .filter(|o| *o != 0)
                        })
                        .collect();
                }
                // R11: a DECLARE also creates a server-side cursor that
                // PostgreSQL exposes as a named portal. Real clients (e.g.
                // psycopg) issue Describe(portal = cursor_name) right after
                // the DECLARE to learn the result shape; register a portal
                // under the cursor name whose statement is the inner SELECT
                // so that lookup succeeds and reports the correct row schema.
                if let Some((name, query)) = &portal.statement.statement.declare_cursor {
                    let inner = PgStatement {
                        sql: query.clone(),
                        param_oids: portal.statement.statement.param_oids.clone(),
                        param_types: portal.statement.statement.param_types.clone(),
                        param_count: portal.statement.statement.param_count,
                        declare_cursor: None,
                    };
                    let stored = Arc::new(StoredStatement::new(
                        name.clone(),
                        inner,
                        portal.statement.parameter_types.clone(),
                    ));
                    client
                        .portal_store()
                        .put_portal(Arc::new(Portal::new_cursor(name.clone(), stored)));
                }
                client.portal_store().put_portal(Arc::new(portal));
            }
            Some(Entry::Empty) => {
                if !message.parameters.is_empty() {
                    if !skip {
                        mark_extended_error(client, &self.inner);
                    }
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        SEVERITY_ERROR.to_owned(),
                        "08P01".to_owned(),
                        format!(
                            "bind message supplies {} parameters, but prepared statement {:?} requires 0",
                            message.parameters.len(),
                            statement_name
                        ),
                    ))));
                }
                client.portal_store().put_empty_portal(portal_name);
            }
            None => {
                if !skip {
                    mark_extended_error(client, &self.inner);
                }
                // PostgreSQL's invalid_sql_statement_name (26000)
                // text, not pgwire's "Statement not found for name".
                let message =
                    if statement_name.is_empty() || statement_name == pgwire::api::DEFAULT_NAME {
                        "unnamed prepared statement does not exist".to_string()
                    } else {
                        format!("prepared statement \"{statement_name}\" does not exist")
                    };
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "26000".to_owned(),
                    message,
                ))));
            }
        }

        if suppress {
            let mismatch = {
                let g = lock_session(&session);
                match &g.deferred {
                    Some(d) => d.sql != suppress_sql || d.param_oids != suppress_hints,
                    None => false,
                }
            };
            let mut skip_now = skip;
            if mismatch {
                let (errored, _) = flush_deferred(&self.inner, client).await?;
                skip_now = errored || lock_session(&session).skip_until_sync;
            }
            if !skip_now {
                lock_session(&session).deferred_binds += 1;
            }
            // Suppressed: NO BindComplete now (sent at flush).
        } else if !skip {
            let (errored, _) = flush_deferred(&self.inner, client).await?;
            if !errored {
                client
                    .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
                    .await?;
            }
        }
        // skip_until_sync: consume silently (no BindComplete).
        Ok(())
    }

    /// Defer eligible pipelined INSERT executes (unnamed portal,
    /// fast-INSERT shape, params decoded); everything else flushes
    /// the pending batch first and falls through to the default
    /// `_on_execute`.
    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Execute name={:?} max_rows={}",
            message.name, message.max_rows
        ));
        let session = session_state(client, &self.inner.engine);
        if lock_session(&session).skip_until_sync {
            return Ok(());
        }
        pump_notifications_at_ext_start(client, &self.inner, &session).await?;
        let portal_name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
        let portal = if is_unnamed_portal(message.name.as_deref()) {
            match client.portal_store().get_portal(portal_name) {
                Some(Entry::Value(p)) => Some(p),
                _ => None,
            }
        } else {
            None
        };
        if let Some(portal) = &portal {
            let tx_error = client.transaction_status() == TransactionStatus::Error;
            if !tx_error {
                match decode_params_in_session_zone(portal, &session) {
                    Err(info)
                        if deferred_sql_eligible_cached(
                            &session,
                            &portal.statement.statement.sql,
                            portal.parameters.len(),
                        ) =>
                    {
                        // Parameter decode error on an execute that
                        // would have been deferred: flush the pending
                        // prefix (its trailing BindComplete is this
                        // execute's), then error here and skip the
                        // rest of the pipeline until Sync.
                        let (errored, _) = flush_deferred(&self.inner, client).await?;
                        if errored {
                            return Ok(());
                        }
                        lock_session(&session).deferred_binds_credit = 0;
                        let _ = client
                            .send(PgWireBackendMessage::ErrorResponse(info.into()))
                            .await;
                        {
                            let mut g = lock_session(&session);
                            g.skip_until_sync = true;
                            g.deferred_no_data.clear();
                            g.deferred_parse_complete_after.clear();
                        }
                        mark_extended_error(client, &self.inner);
                        return Ok(());
                    }
                    Ok((values, hints)) => {
                        let sql = portal.statement.statement.sql.clone();
                        if deferred_sql_eligible_cached(&session, &sql, values.len()) {
                            // Store or flush-then-store when the pending
                            // batch is for a different statement/hints or
                            // hit the cap.
                            let needs_flush = {
                                let g = lock_session(&session);
                                match &g.deferred {
                                    Some(d) => {
                                        d.sql != sql
                                            || d.param_oids != hints
                                            || d.sets.len() >= DEFERRED_MAX_SETS
                                    }
                                    None => false,
                                }
                            };
                            if needs_flush {
                                let (errored, _) = flush_deferred(&self.inner, client).await?;
                                if errored {
                                    return Ok(());
                                }
                            }
                            {
                                let mut g = lock_session(&session);
                                // BindCompletes sent by an intervening
                                // flush (e.g. Describe) are credited to
                                // the new batch created here.
                                let binds_sent = if g.deferred.is_none() {
                                    std::mem::take(&mut g.deferred_binds_credit)
                                } else {
                                    0
                                };
                                let first_seq = g.deferred_execute_seq;
                                let d = g.deferred.get_or_insert_with(|| DeferredExecutes {
                                    sql: sql.clone(),
                                    param_oids: hints.clone(),
                                    sets: Vec::new(),
                                    binds_sent,
                                    first_seq,
                                    queued_at: std::time::Instant::now(),
                                });
                                d.sets.push(values);
                                g.deferred_execute_seq += 1;
                            }
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
        }
        // Fall through: pending pairs (and this execute's suppressed
        // BindComplete, if any) go out before the default execute.
        let (errored, _) = flush_deferred(&self.inner, client).await?;
        if errored {
            return Ok(());
        }
        lock_session(&session).deferred_binds_credit = 0;
        // Clear the aborted state before pgwire snapshots it (see
        // `clear_aborted_for_rollback_to`).
        {
            let execute_name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
            if let Some(Entry::Value(p)) = client.portal_store().get_portal(execute_name) {
                let sql = p.statement.statement.sql.clone();
                clear_aborted_for_rollback_to(client, &sql);
            }
        }
        // pgwire casts `max_rows` to `usize` and passes it to
        // `Vec::with_capacity`; a hostile negative or enormous value
        // would otherwise panic the connection task or reserve GBs.
        let normalized = if message.max_rows < 0 || message.max_rows > MAX_EXECUTE_ROWS {
            0
        } else {
            message.max_rows
        };
        let message = if normalized == message.max_rows {
            message
        } else {
            Execute::new(message.name.clone(), normalized)
        };
        self._on_execute(client, message).await
    }

    async fn on_describe<C>(
        &self,
        client: &mut C,
        message: pgwire::messages::extendedquery::Describe,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Describe target_type={} name={:?}",
            message.target_type, message.name
        ));
        // Pipeline aborted by an earlier deferred-batch error:
        // remaining messages until Sync are consumed silently
        // (PostgreSQL pipeline semantics), Describe included.
        {
            let session = session_state(client, &self.inner.engine);
            if lock_session(&session).skip_until_sync {
                return Ok(());
            }
        }
        {
            let session = session_state(client, &self.inner.engine);
            pump_notifications_at_ext_start(client, &self.inner, &session).await?;
        }
        // Deferred Describe(portal) (Phase 7d, Bug #16): the
        // canonical pipelined shape is Bind -> Describe -> Execute
        // per row against the unnamed portal. When this bind was
        // suppressed and its statement is coalescing-eligible,
        // queue the NoData instead of flushing the batch here;
        // `flush_deferred` interleaves it in wire order. Every
        // other Describe flushes first, exactly as before.
        if message.target_type == b'P' && is_unnamed_portal(message.name.as_deref()) {
            let session = session_state(client, &self.inner.engine);
            let defer = {
                let g = lock_session(&session);
                !g.skip_until_sync
                    && g.deferred_binds > 0
                    && client.transaction_status() != TransactionStatus::Error
            };
            if defer {
                if let Some(Entry::Value(portal)) =
                    client.portal_store().get_portal(pgwire::api::DEFAULT_NAME)
                {
                    if deferred_sql_eligible_cached(
                        &session,
                        &portal.statement.statement.sql,
                        portal.parameters.len(),
                    ) {
                        let mut g = lock_session(&session);
                        let seq = g.deferred_execute_seq;
                        g.deferred_no_data.push_back(seq);
                        return Ok(());
                    }
                }
            }
        }
        flush_deferred(&self.inner, client).await?;
        self._on_describe(client, message).await
    }

    async fn on_flush<C>(&self, client: &mut C, _message: Flush) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        wire_log(format_args!("Flush"));
        flush_deferred(&self.inner, client).await?;
        client.flush().await?;
        Ok(())
    }

    async fn on_sync<C>(
        &self,
        client: &mut C,
        _message: pgwire::messages::extendedquery::Sync,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        wire_log(format_args!("Sync"));
        // The deferred flush executes under a cancel token, so the
        // cycle stays in flight until it completes; only then does
        // ReadyForQuery end it (clearing any latched cancel). The
        // marker runs even if the flush errors.
        let flush_result = flush_deferred(&self.inner, client).await;
        cancel_cycle_end(client);
        flush_result?;
        {
            let session = session_state(client, &self.inner.engine);
            let mut g = lock_session(&session);
            g.skip_until_sync = false;
            g.deferred_binds_credit = 0;
            g.deferred_execute_seq = 0;
            g.deferred_no_data.clear();
            g.deferred_parse_complete_after.clear();
            g.ext_notify_pumped = false;
        }
        client.portal_store().rm_portal(pgwire::api::DEFAULT_NAME);
        // Review N4: notifications queued during this extended
        // cycle (the deferred executes just flushed included)
        // are delivered at the sync point, after CommandComplete
        // and before ReadyForQuery, as in PostgreSQL.
        pump_notifications_for_client(client, &self.inner).await?;
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                client.transaction_status(),
            )))
            .await?;
        client.flush().await?;
        Ok(())
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let parsed: PgStatement = portal.statement.statement.clone();
        let session = session_state(client, &self.inner.engine);
        let params = match decode_params_in_session_zone(portal, &session) {
            Ok(p) => Some(p),
            Err(info) => {
                mark_extended_error(client, &self.inner);
                return Ok(Response::Error(Box::new(info)));
            }
        };
        clear_aborted_for_rollback_to(client, &parsed.sql);
        let resp = handle_sql(
            &self.inner,
            client,
            &parsed.sql,
            params,
            Some(&portal.result_column_format),
        )
        .await;
        Ok(resp)
    }
}

impl PgWireServerHandlers for Backend {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::new(Backend {
            inner: self.inner.clone(),
        })
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        Arc::new(Backend {
            inner: self.inner.clone(),
        })
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::new(EnumStartupHandler {
            inner: self.inner.clone(),
        })
    }

    fn copy_handler(&self) -> Arc<impl pgwire::api::copy::CopyHandler> {
        Arc::new(EsuyoCopyHandler {
            inner: self.inner.clone(),
        })
    }

    fn cancel_handler(&self) -> Arc<impl pgwire::api::cancel::CancelHandler> {
        Arc::new(DefaultCancelHandler::new(self.inner.manager.clone()))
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
                            eprintln!(
                                "[esuyo-pg] connection acquired ({} permits left)",
                                semaphore.available_permits()
                            );
                        }
                        let inner_clone = inner.clone();
                        let conn_guard = inner.engine.metrics_registry().connection_guard();
                        tokio::spawn(async move {
                            let _total_permit = total_permit;
                            let _conn_guard = conn_guard;
                            handle_connection(stream, inner_clone, Some(permit)).await;
                        });
                    }
                    Err(_) => {
                        if inner.config.log_queries {
                            eprintln!("[esuyo-pg] connection limit reached; rejecting");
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
struct LimitedFrameStream {
    inner: TcpStream,
    scanner: FrameScanner,
}

/// Process-wide (per-server) budget over the *declared* lengths of
/// frames currently in flight (M-5). A client that declares a 64 MiB
/// Bind/CopyData frame and then stalls pins pgwire's buffer growth
/// for that connection; charging the declared length at header time
/// bounds how many such stalls can exist at once, regardless of how
/// many connections are open. The charge is released byte-by-byte as
/// the body actually arrives (the buffer itself only ever holds
/// bytes received). `max == 0` disables the budget.
struct FrameMemoryBudget {
    current: std::sync::atomic::AtomicUsize,
    max: usize,
}

/// Default per-frame read deadline (B1): `ESUYO_FRAME_READ_TIMEOUT_SECS`,
/// else 30 s. `0` disables. Shared knob name with the gateway and
/// replication readers (each reads the same env var).
fn frame_read_timeout_secs_from_env() -> u64 {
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
    fn new(max: usize) -> Self {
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

    fn release(&self, n: usize) {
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

/// Small-packet bound pgwire applies to message types other than
/// Query/Parse/Bind/CopyData (and to the startup packet itself).
const SMALL_PACKET_LIMIT: usize = 10_000;

/// Bind and CopyData carry data, not statement text, and clients may
/// send it in large pieces: they are never limited below this.
const MIN_DATA_FRAME_LIMIT: usize = 64 * 1024 * 1024;

struct FrameScanner {
    max_statement: usize,
    max_data: usize,
    /// Until the Startup/Cancel packet, packets have no type byte.
    startup: bool,
    /// Before authentication completes, *no* frontend message type is
    /// allowed to carry a large body. pgwire's codec decodes and buffers
    /// `Bind`/`CopyData` frames regardless of connection state, so an
    /// unauthenticated client could otherwise force a 64 MiB allocation
    /// per connection before proving who it is (small-packet limit from
    /// the startup header until auth is done).
    pre_auth: bool,
    header: [u8; 8],
    header_len: usize,
    body_left: usize,
    overflow: bool,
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
    fn new(max_message_bytes: usize) -> Self {
        FrameScanner::with_budget(max_message_bytes, None)
    }

    fn with_budget(max_message_bytes: usize, budget: Option<Arc<FrameMemoryBudget>>) -> Self {
        FrameScanner::with_budget_and_timeout(
            max_message_bytes,
            budget,
            Duration::from_secs(frame_read_timeout_secs_from_env()),
        )
    }

    fn with_budget_and_timeout(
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
    fn check_frame_deadline(&mut self) -> bool {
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
    fn authenticated(&mut self) {
        self.pre_auth = false;
    }

    /// Follow the framing through newly received bytes, setting
    /// `overflow` when a length header breaks the bound.
    fn scan(&mut self, mut bytes: &[u8]) {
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
    fn new(inner: TcpStream, max_message_bytes: usize) -> Self {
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

    fn with_budget_and_timeout(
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

/// Drain this client's pending `LISTEN` notifications onto its
/// sink as `NotificationResponse` (`'A'`) messages (review N4).
/// Called inside the message handlers at the exact points
/// PostgreSQL delivers them: after the statement's responses
/// (CommandComplete) and *before* ReadyForQuery, in both the
/// simple-query and extended (Sync) paths — so the wire order is
/// `C, A, Z`. The idle/off-cycle pump
/// ([`pump_pending_notifications`]) keeps working between
/// messages for clients that send nothing.
async fn pump_notifications_for_client<C>(client: &mut C, inner: &ServerInner) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let session = session_state(client, &inner.engine);
    let sid = lock_session(&session).seq_session_id;
    for n in inner.engine.notify_drain(sid) {
        client
            .send(PgWireBackendMessage::NotificationResponse(
                NotificationResponse::new(n.pid, n.channel, n.payload),
            ))
            .await?;
    }
    Ok(())
}

/// Pump pending notifications once at the start of an extended-protocol
/// cycle, before its first response (review N4: queued `A`
/// precedes `ParseComplete`/`ErrorResponse`). Later messages in the
/// same Sync cycle do not pump here.
async fn pump_notifications_at_ext_start<C>(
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

/// Set PostgreSQL's aborted-transaction status and release the failed
/// statement's locks/notifications immediately on an extended-protocol
/// error path (review N1). Handlers that return `PgWireError`
/// directly bypass `handle_sql`'s cleanup, so every such path calls this.
fn mark_extended_error<C>(client: &mut C, inner: &Arc<ServerInner>)
where
    C: ClientInfo,
{
    let session = session_state(client, &inner.engine);
    let sid = lock_session(&session).seq_session_id;
    if client.transaction_status() == TransactionStatus::Transaction {
        client.set_transaction_status(TransactionStatus::Error);
    }
    inner.engine.explicit_tx_mark_aborted(sid);
}

/// Send every pending `LISTEN` notification for this connection's
/// session as `NotificationResponse` (`'A'`) messages. Called only
/// at points where no other backend output is outstanding: after
/// a simple Query or extended Sync completes, and while the
/// client is idle between frontend messages. Returns false when
/// the socket write fails (the connection is then closed).
async fn pump_pending_notifications(
    socket: &mut Framed<LimitedFrameStream, PgWireMessageServerCodec<PgStatement>>,
    inner: &ServerInner,
) -> bool {
    let session = {
        let client = &socket.codec().client_info;
        client
            .session_extensions()
            .get::<std::sync::Mutex<SessionState>>()
    };
    let Some(session) = session else {
        return true; // no session state yet: nothing can be pending
    };
    let sid = lock_session(&session).seq_session_id;
    for n in inner.engine.notify_drain(sid) {
        let msg = PgWireBackendMessage::NotificationResponse(NotificationResponse::new(
            n.pid, n.channel, n.payload,
        ));
        if socket.send(msg).await.is_err() {
            return false;
        }
    }
    true
}

async fn handle_connection(
    tcp: TcpStream,
    inner: Arc<ServerInner>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) {
    let _ = tcp.set_nodelay(true);
    let peer_addr = match tcp.peer_addr() {
        Ok(addr) => addr,
        Err(_) => return,
    };
    // No TLS is offered (see module docs): wrap the socket in the
    // transport frame limiter and run the plaintext negotiation loop
    // ourselves (refuse SSL/GSS requests with 'N', then await Startup).
    let limited = LimitedFrameStream::with_budget_and_timeout(
        tcp,
        inner.config.max_message_bytes,
        Arc::clone(&inner.frame_budget),
        Duration::from_secs(inner.config.frame_read_timeout_secs),
    );
    let mut socket = Framed::new(
        limited,
        PgWireMessageServerCodec::new(DefaultClient::new(peer_addr, false)),
    );
    socket
        .codec()
        .client_info
        .session_extensions()
        .insert::<PermitSlot>(PermitSlot::new(permit));
    // Push the write backpressure boundary out from tokio-util's
    // 8 KiB default (see WRITE_BACKPRESSURE_BYTES): large results
    // would otherwise flush the socket every ~85 rows. The buffer
    // only grows to the boundary as data is actually fed.
    socket.set_backpressure_boundary(WRITE_BACKPRESSURE_BYTES);
    // One deadline for the whole negotiation: repeating SSL/GSS
    // requests must not extend it.
    let negotiation_deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        let msg = match tokio::time::timeout_at(negotiation_deadline, socket.next()).await {
            Ok(m) => m,
            Err(_) => return,
        };
        match msg {
            Some(Ok(PgWireFrontendMessage::SslNegotiation(
                SslNegotiationMetaMessage::PostgresSsl(_),
            ))) => {
                if socket
                    .send(PgWireBackendMessage::SslResponse(SslResponse::Refuse))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Some(Ok(PgWireFrontendMessage::SslNegotiation(
                SslNegotiationMetaMessage::PostgresGss(_),
            ))) => {
                if socket
                    .send(PgWireBackendMessage::GssEncResponse(GssEncResponse::Refuse))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            // `None` meta-message: the buffered bytes are the Startup
            // (or Cancel) packet itself, left unconsumed by the codec.
            Some(Ok(PgWireFrontendMessage::SslNegotiation(SslNegotiationMetaMessage::None))) => {
                break
            }
            _ => return,
        }
    }
    socket.set_state(pgwire::api::PgWireConnectionState::AwaitingStartup);
    let backend = Arc::new(Backend {
        inner: inner.clone(),
    });
    let startup_handler = Arc::new(EnumStartupHandler {
        inner: inner.clone(),
    });
    let copy_handler = Arc::new(EsuyoCopyHandler {
        inner: inner.clone(),
    });
    let cancel_handler = Arc::new(DefaultCancelHandler::new(inner.manager.clone()));
    // True when the last frontend message ended at a sync point
    // (simple Query or extended Sync): only then may pending
    // LISTEN notifications be inserted between messages.
    let mut notify_pump_ok = false;
    // True between the first extended-protocol message of a cycle
    // (Parse/Bind/Describe/Execute/Close/FunctionCall) and its Sync
    // (#344): the idle timers measure time *between* statements, so
    // they stay disarmed while a cycle is in progress — exactly as
    // NOTIFY delivery is suppressed mid-cycle (`notify_pump_ok`).
    let mut ext_in_progress = false;
    // Cached session-state Arc and resolved idle timeouts (#344
    // speed follow-up): resolving per wait re-locks the session and
    // GUC stores on every CopyData frame, which measurably taxed
    // COPY FROM STDIN. The cache is invalidated at every sync point
    // (simple Query / Sync), the only messages that can carry a
    // SET/RESET/set_config; CopyData/Parse/Bind/Execute frames
    // between sync points cannot change the values.
    let mut idle_session_arc: Option<Arc<std::sync::Mutex<SessionState>>> = None;
    let mut idle_resolved: Option<(u64, u64)> = None;
    // Startup-packet user for authentication error messages: pgwire's
    // SCRAM failure path names the client-first `n=` user, which stock
    // clients (psycopg/tokio-postgres) leave empty.
    let mut auth_startup_user: Option<String> = None;
    loop {
        let awaiting_startup = matches!(
            socket.codec().client_info.state,
            pgwire::api::PgWireConnectionState::AwaitingStartup
                | pgwire::api::PgWireConnectionState::AuthenticationInProgress
        );
        // Until the handshake finishes, the transport frame scanner keeps
        // every message type at the small-packet bound. Once the state
        // leaves AwaitingStartup/AuthenticationInProgress, lift that bound
        // for Bind/CopyData bulk data (the handshake itself never needs a
        // large frame).
        if !awaiting_startup {
            socket.get_mut().scanner.authenticated();
        }
        let idle = inner.config.idle_timeout_secs;
        // Set when an idle timeout expires during the wait below: the
        // (SQLSTATE, message) of the FATAL error to send before
        // closing. Closing drops the socket (and with it the session
        // state), which rolls the transaction back and releases every
        // lock/staged write exactly as a disconnect does.
        let mut idle_kill: Option<(&'static str, &'static str)> = None;
        let msg = if awaiting_startup {
            match tokio::time::timeout(STARTUP_TIMEOUT, socket.next()).await {
                Ok(m) => m,
                Err(_) => break,
            }
        } else {
            // Post-authentication wait with a 10ms tick: while
            // the client waits for its next command (nothing
            // outstanding), drain pending LISTEN notifications
            // onto the wire — the asynchronous delivery point.
            // Delivery is suppressed mid-extended-cycle (only
            // after a simple Query or a Sync, see `notify_pump_ok`).
            //
            // The same tick enforces `idle_in_transaction_session_timeout`
            // (25P03, while idle in a transaction block incl. the
            // failed-transaction state) and `idle_session_timeout`
            // (57P05, while idle outside one). The timers measure
            // idle time between statements only (#344): they never
            // fire during a query (processed before this wait),
            // while a COPY FROM STDIN is streaming, or mid
            // extended-protocol cycle (`ext_in_progress`); the
            // deadline re-arms after CopyDone/Sync. No timer task is
            // spawned: when both values are 0 (the default) the
            // checks below are inert per tick on a tick that already
            // exists for notifications.
            let wait_start = tokio::time::Instant::now();
            let idle_deadline =
                (idle > 0).then(|| tokio::time::Instant::now() + Duration::from_secs(idle));
            let session = match &idle_session_arc {
                Some(s) => s.clone(),
                None => {
                    let s = session_state(&socket.codec().client_info, &inner.engine);
                    idle_session_arc = Some(s.clone());
                    s
                }
            };
            let (idle_in_tx_ms, idle_session_ms) = match idle_resolved {
                Some(v) => v,
                None => {
                    let v = (
                        resolve_session_timeout_ms(
                            &inner,
                            &session,
                            "idle_in_transaction_session_timeout",
                            inner.config.idle_in_transaction_timeout_ms,
                        ),
                        resolve_session_timeout_ms(
                            &inner,
                            &session,
                            "idle_session_timeout",
                            inner.config.idle_session_timeout_ms,
                        ),
                    );
                    idle_resolved = Some(v);
                    v
                }
            };
            let idle_in_tx_deadline = (idle_in_tx_ms > 0)
                .then(|| wait_start.checked_add(Duration::from_millis(idle_in_tx_ms)))
                .flatten();
            let idle_session_deadline = (idle_session_ms > 0)
                .then(|| wait_start.checked_add(Duration::from_millis(idle_session_ms)))
                .flatten();
            loop {
                match tokio::time::timeout(Duration::from_millis(10), socket.next()).await {
                    Ok(m) => break m,
                    Err(_) => {
                        let now = tokio::time::Instant::now();
                        if idle_deadline.is_some_and(|d| now >= d) {
                            break None;
                        }
                        // #344: the timers measure idle time between
                        // statements only. While a COPY FROM STDIN is
                        // streaming (CopyData gaps are not idleness)
                        // or an extended-protocol cycle is in
                        // progress (Parse…Sync), stay disarmed; the
                        // deadline re-arms at the next wait after
                        // CopyDone/Sync because `wait_start` resets
                        // per message.
                        let timers_armed = !ext_in_progress
                            && !matches!(
                                socket.codec().client_info.state,
                                pgwire::api::PgWireConnectionState::CopyInProgress(_)
                            );
                        if timers_armed
                            && idle_in_tx_deadline.is_some_and(|d| now >= d)
                            && matches!(
                                socket.transaction_status(),
                                TransactionStatus::Transaction | TransactionStatus::Error
                            )
                        {
                            idle_kill = Some((
                                "25P03",
                                "terminating connection due to idle-in-transaction timeout",
                            ));
                            break None;
                        }
                        if timers_armed
                            && idle_session_deadline.is_some_and(|d| now >= d)
                            && socket.transaction_status() == TransactionStatus::Idle
                        {
                            idle_kill = Some((
                                "57P05",
                                "terminating connection due to idle session timeout",
                            ));
                            break None;
                        }
                        if notify_pump_ok && !pump_pending_notifications(&mut socket, &inner).await
                        {
                            return;
                        }
                    }
                }
            }
        };
        if let Some((code, message)) = idle_kill {
            let info = ErrorInfo::new(
                SEVERITY_FATAL.to_string(),
                code.to_string(),
                message.to_string(),
            );
            let _ = socket
                .send(PgWireBackendMessage::ErrorResponse(info.into()))
                .await;
            break;
        }
        let msg = match msg {
            Some(Ok(m)) => m,
            Some(Err(e)) if format!("{e}").contains("exceeds the maximum message size") => {
                // Transport-level oversize rejection: report the same
                // SQLSTATE the handler-level check uses, then close
                // (the stream is desynchronized by the skipped frame).
                let info = err_info(
                    "54000",
                    "statement exceeds the maximum message size".to_string(),
                );
                let _ = socket
                    .send(PgWireBackendMessage::ErrorResponse(info.into()))
                    .await;
                let tx_status = socket.transaction_status();
                let _ = socket
                    .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                        tx_status,
                    )))
                    .await;
                break;
            }
            Some(Err(_)) => {
                // Malformed length field / truncated or undecodable
                // body (e.g. a negative Query length, or an element
                // count larger than the frame): report a protocol
                // violation instead of closing silently. pgwire has
                // consumed the whole frame on a decode error, but we
                // still close afterwards: a client that got framing
                // wrong cannot be trusted to resynchronize.
                let info = err_info("08P01", "invalid frontend message".to_string());
                let _ = socket
                    .send(PgWireBackendMessage::ErrorResponse(info.into()))
                    .await;
                break;
            }
            _ => break,
        };
        if matches!(msg, PgWireFrontendMessage::Terminate(_)) {
            break;
        }
        if let PgWireFrontendMessage::Startup(ref startup) = msg {
            if let Some(user) = startup.parameters.get("user") {
                auth_startup_user = Some(user.clone());
            }
        }
        let is_cancel = matches!(msg, PgWireFrontendMessage::CancelRequest(_));
        let is_extended = match socket.codec().client_info.state {
            pgwire::api::PgWireConnectionState::CopyInProgress(b) => b,
            _ => msg.is_extended_query(),
        };
        let at_sync_point = matches!(
            msg,
            PgWireFrontendMessage::Query(_) | PgWireFrontendMessage::Sync(_)
        );
        let msg_is_extended = msg.is_extended_query();
        let result = process_message(
            msg,
            &mut socket,
            startup_handler.clone(),
            backend.clone(),
            backend.clone(),
            copy_handler.clone(),
            cancel_handler.clone(),
        )
        .await;
        if let Err(e) = result {
            if socket
                .codec()
                .client_info
                .session_extensions()
                .get::<SilentAuthDrop>()
                .is_some()
            {
                // Parked-budget-full verified failure: close with no
                // answer after the horizon hold.
                break;
            }
            let e = match e {
                PgWireError::InvalidPassword(who) => {
                    // Match PostgreSQL's message (lowercase, startup user)
                    // instead of pgwire's Display text + empty SCRAM user.
                    let name = match auth_startup_user.as_deref() {
                        Some(u) if !u.is_empty() => u.to_string(),
                        _ => who,
                    };
                    PgWireError::UserError(Box::new(ErrorInfo::new(
                        "FATAL".to_string(),
                        "28P01".to_string(),
                        format!("password authentication failed for user \"{name}\""),
                    )))
                }
                other => other,
            };
            let fatal = e.is_fatal();
            if process_error(&mut socket, e, is_extended).await.is_err() {
                break;
            }
            if fatal {
                break;
            }
        }
        if at_sync_point {
            ext_in_progress = false;
            idle_resolved = None;
        } else if msg_is_extended {
            ext_in_progress = true;
        }
        notify_pump_ok = at_sync_point
            && !matches!(
                socket.codec().client_info.state,
                pgwire::api::PgWireConnectionState::CopyInProgress(_)
            );
        if notify_pump_ok && !pump_pending_notifications(&mut socket, &inner).await {
            break;
        }
        if is_cancel {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writer-lane (#45) classification: write statements (the append
    /// and WAL ack path) are recognised after leading comments and in
    /// any case; reads and others are not.  Scheduling-only, so a
    /// miss is safe, but a SELECT misrouted to the lane would lose
    /// the shared pool's parallelism headroom, hence the negatives.
    #[test]
    fn is_write_statement_classification() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "insert into t values (1)",
            "-- a comment\nINSERT INTO t VALUES (1)",
            "/* block */ UPDATE t SET a = 1",
            "DELETE FROM t WHERE a = 1",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1",
            "COPY t FROM STDIN",
            "TRUNCATE TABLE t",
            "  INSERT INTO t VALUES (1)",
        ] {
            assert!(is_write_statement(sql), "write: {sql:?}");
        }
        for sql in [
            "SELECT * FROM t",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "CREATE TABLE t (a INT)",
            "SET statement_timeout = 0",
            "BEGIN",
            "",
        ] {
            assert!(!is_write_statement(sql), "not write: {sql:?}");
        }
    }

    /// The dedicated lane runtime exists, runs blocking work to
    /// completion, and its threads carry the writer name (the
    /// profile-visible identity).  Built fresh here so the test does
    /// not depend on the process-global lane or env knobs.
    #[test]
    fn writer_lane_runtime_runs_blocking_work_on_named_threads() {
        let rt = build_writer_lane().expect("writer lane runtime builds");
        let name_handle = rt.handle().spawn_blocking(|| {
            std::thread::current()
                .name()
                .unwrap_or_default()
                .to_string()
        });
        let name = rt.block_on(name_handle).expect("blocking task completes");
        assert!(
            name.starts_with("esuyo-writer"),
            "lane thread name: {name:?}"
        );
        let total_handle = rt.handle().spawn_blocking(|| (0..1000usize).sum::<usize>());
        let total = rt.block_on(total_handle).expect("blocking task completes");
        assert_eq!(total, 499_500);
    }

    #[test]
    fn select_preflight_declines_on_gate_failure() {
        // The streaming arm shares the materialised read preflight. A
        // passing gate streams; a refusal (stale/deposed leader,
        // failed-stop, poisoned apply state) makes it fall back so the
        // ordinary path emits the canonical error.
        assert!(select_preflight(|| Ok(())));
        assert!(!select_preflight(|| Err(crate::Error::NotLeader(
            "leader read confirmation timed out".into()
        ))));
        assert!(!select_preflight(|| Err(crate::Error::ReadOnlyReplica(
            "apply state poisoned".into()
        ))));
    }

    #[test]
    fn sql_preview_for_log_redacts_password_literals() {
        // Role DDL must never put a plaintext password in the log.
        let p = sql_preview_for_log("CREATE ROLE alice LOGIN PASSWORD 's3cret'");
        assert!(!p.contains("s3cret"), "{p}");
        assert!(p.contains("<redacted>"), "{p}");
        let p = sql_preview_for_log("alter role bob password null");
        assert!(!p.contains("null"), "{p}");
        // No standalone PASSWORD keyword: preview is unchanged.
        assert_eq!(
            sql_preview_for_log("SELECT passwords FROM t"),
            "SELECT passwords FROM t"
        );
        assert_eq!(sql_preview_for_log("SELECT a FROM t"), "SELECT a FROM t");
    }

    #[test]
    fn stable_scram_salt_is_per_user_stable_and_domain_separated() {
        // M2-1: known and unknown users must both be stable per user
        // under one per-server secret (salt equality across
        // connections reveals nothing), while different users,
        // domains, or secrets give different salts.
        let secret = [7u8; 32];
        let a1 = stable_scram_salt(&secret, b"esuyo-scram-known-salt:v1:", "esuyo");
        let a2 = stable_scram_salt(&secret, b"esuyo-scram-known-salt:v1:", "esuyo");
        assert_eq!(a1, a2, "known-user salt must be stable across connections");
        assert_eq!(a1.len(), 16);
        let u1 = stable_scram_salt(&secret, b"esuyo-scram-mock-salt:v1:", "ghost");
        let u2 = stable_scram_salt(&secret, b"esuyo-scram-mock-salt:v1:", "ghost");
        assert_eq!(u1, u2, "unknown-user mock salt must be stable per user");
        let other_user = stable_scram_salt(&secret, b"esuyo-scram-known-salt:v1:", "ghost");
        assert_ne!(a1, other_user, "salt must depend on the user");
        let other_domain = stable_scram_salt(&secret, b"esuyo-scram-mock-salt:v1:", "esuyo");
        assert_ne!(a1, other_domain, "known/mock domains must differ");
        let other_secret = stable_scram_salt(&[9u8; 32], b"esuyo-scram-known-salt:v1:", "esuyo");
        assert_ne!(a1, other_secret, "salt must depend on the server secret");
    }

    #[test]
    fn pg_user_settable_names_are_all_accepted_and_sorted() {
        // regression: every PG 18.7
        // user/superuser-settable GUC must be accepted by SET
        // validation (the round-1 hand list refused 38 of them).
        // The table must stay sorted for the binary search, and
        // the special-GUC/long-form names main accepted must pass.
        assert!(
            PG_USER_SETTABLE_NAMES.windows(2).all(|w| w[0] < w[1]),
            "PG_USER_SETTABLE_NAMES must be strictly sorted"
        );
        for name in PG_USER_SETTABLE_NAMES {
            assert!(
                accepted_set_name(name),
                "PG user-settable GUC {name} must be accepted"
            );
        }
        for name in [
            "authorization",
            "names",
            "role",
            "session_authorization",
            "esuyo_query_memory_limit",
            "esuyo_result_memory_limit",
            "esuyo_timestamp_precision",
            "myapp.x",
            "esuyo.consistency",
        ] {
            assert!(accepted_set_name(name), "{name} must be accepted");
        }
        for name in [
            "nosuchparam_xyz",
            "work_men",
            "esuyo_xyz",
            "esuyo_repl_insecure_loopback",
            "date_style",
        ] {
            assert!(!accepted_set_name(name), "{name} must be rejected");
        }
    }

    #[test]
    fn pg_config_result_memory_limit_defaults_off() {
        // Review: the post-materialisation guard must be opt-in so it
        // cannot turn queries that work today into 53200 errors.
        assert_eq!(PgConfig::default().result_memory_limit_bytes, 0);
    }

    #[test]
    fn random_bytes_are_os_random_not_xorshift() {
        // Regression (Finding 2): the pre-fix generator advanced a
        // xorshift64 state per 8-byte block within one call. OS bytes
        // must not satisfy that recurrence.
        let a = random_bytes(32).expect("os rng");
        let b = random_bytes(32).expect("os rng");
        assert_eq!(a.len(), 32);
        assert_ne!(a, b);
        for w in a.chunks(8).collect::<Vec<_>>().windows(2) {
            let mut s = u64::from_le_bytes(w[0].try_into().unwrap());
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            assert_ne!(s.to_le_bytes().as_slice(), w[1]);
        }
    }

    #[test]
    fn pg_config_debug_redacts_password() {
        // Regression (Finding 14): derived Debug printed the password.
        let cfg = PgConfig {
            password: Some("s3cret-value".into()),
            ..PgConfig::default()
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("s3cret-value"), "{dbg}");
        assert!(dbg.contains("<redacted>"));
    }

    #[test]
    fn placeholder_scan_count_caps_at_limit() {
        assert_eq!(placeholder_scan_count("SELECT $3"), 3);
        assert_eq!(placeholder_scan_count("SELECT $999999999"), 65536);
        assert_eq!(placeholder_scan_count("SELECT ? + ?"), 2);
    }

    #[test]
    fn frame_scanner_limits_statements_but_not_bulk_data() {
        let mut stream = Vec::new();
        stream.extend_from_slice(&8i32.to_be_bytes());
        stream.extend_from_slice(&80_877_103i32.to_be_bytes()); // SSLRequest
        stream.extend_from_slice(&9i32.to_be_bytes());
        stream.extend_from_slice(&196_608i32.to_be_bytes()); // Startup
        stream.push(0);
        stream.extend_from_slice(b"Q\x00\x00\x00\x06x\x00");

        // One byte at a time: headers split across reads.
        let mut scanner = FrameScanner::new(1024);
        for byte in &stream {
            scanner.scan(std::slice::from_ref(byte));
        }
        assert!(!scanner.overflow);
        assert_eq!((scanner.body_left, scanner.header_len), (0, 0));

        // After authentication, CopyData and Bind larger than
        // max_message_bytes stay legal.
        for tag in *b"dB" {
            let mut s = FrameScanner::new(1024);
            s.startup = false;
            s.authenticated();
            s.scan(&[tag, 0, 0x10, 0, 0]);
            assert!(!s.overflow, "{}", tag as char);
        }
        // Before authentication the same bulk frames are refused: pgwire
        // would otherwise buffer 1 MiB (up to 64 MiB with defaults) for a
        // client that has not proved who it is.
        for tag in *b"dB" {
            let mut s = FrameScanner::new(1024);
            s.startup = false;
            s.scan(&[tag, 0, 0x10, 0, 0]);
            assert!(s.overflow, "pre-auth {} must be capped", tag as char);
        }
        // Statement text and other messages do not (post-auth).
        for header in [
            [b'Q', 0, 0, 0x07, 0xd0],
            [b'P', 0, 0, 0x07, 0xd0],
            [b'S', 0, 0, 0x40, 0],
        ] {
            let mut s = FrameScanner::new(1024);
            s.startup = false;
            s.authenticated();
            s.scan(&header);
            assert!(s.overflow, "{header:?}");
        }
    }

    #[test]
    fn frame_memory_budget_bounds_declared_inflight_frames() {
        // M-5 + B1: declared-but-stalled frames charge the shared
        // budget at header time; large frames may not use the last
        // 1/16 (the small-frame reserve), small frames may; charges
        // drain as bytes arrive and release on drop.
        let budget = Arc::new(FrameMemoryBudget::new(1024 * 1024));
        let header = |tag: u8, len: i32| -> Vec<u8> {
            let mut v = vec![tag];
            v.extend_from_slice(&len.to_be_bytes());
            v
        };
        let mk = || {
            let mut s = FrameScanner::with_budget_and_timeout(
                1024,
                Some(Arc::clone(&budget)),
                Duration::ZERO,
            );
            s.startup = false;
            s.authenticated();
            s
        };
        let mut s1 = mk();
        // Declare a large Bind body (len includes the 4 length
        // bytes): 960 KiB is the large-frame limit (1 MiB - 64 KiB
        // reserve) and stalls there.
        s1.scan(&header(b'B', 4 + 960 * 1024));
        assert!(!s1.overflow);
        assert_eq!(budget.current.load(Ordering::SeqCst), 960 * 1024);
        // A small frame may still charge against the reserve, so a
        // legitimate `SELECT 1` gets through (B1).
        let mut s2 = mk();
        s2.scan(&header(b'B', 100));
        assert!(!s2.overflow, "small frame must fit in the reserve");
        assert_eq!(budget.current.load(Ordering::SeqCst), 960 * 1024 + 96);
        // Another large declaration overflows: the large limit is
        // already passed by the small charge above.
        let mut s3 = mk();
        s3.scan(&header(b'B', 4 + 200 * 1024));
        assert!(s3.overflow, "large over-limit declaration must overflow");
        // Delivering the body releases the charge byte-by-byte.
        s1.scan(&vec![0u8; 960 * 1024]);
        assert_eq!(budget.current.load(Ordering::SeqCst), 96);
        drop(s1);
        drop(s2);
        drop(s3);
        assert_eq!(budget.current.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn frame_scanner_per_connection_cap_and_deadline() {
        // B1: one connection cannot charge more than the
        // per-connection cap with a single declaration, and a
        // declared frame that stalls past the read deadline
        // expires (overflow -> connection closed, charge freed).
        let budget = Arc::new(FrameMemoryBudget::new(1024 * 1024));
        let header = |tag: u8, len: i32| -> Vec<u8> {
            let mut v = vec![tag];
            v.extend_from_slice(&len.to_be_bytes());
            v
        };
        let mk = |timeout: Duration| {
            let mut s =
                FrameScanner::with_budget_and_timeout(1024, Some(Arc::clone(&budget)), timeout);
            s.startup = false;
            s.authenticated();
            s
        };
        // Cap isolation: a 16 MiB budget has a 4 MiB per-connection
        // cap and room for an 8 MiB charge globally, so only the cap
        // can refuse this declaration (and it must not charge).
        let budget16 = Arc::new(FrameMemoryBudget::new(16 * 1024 * 1024));
        let mut capped =
            FrameScanner::with_budget_and_timeout(1024, Some(budget16.clone()), Duration::ZERO);
        capped.startup = false;
        capped.authenticated();
        capped.scan(&header(b'B', 4 + 8 * 1024 * 1024));
        assert!(capped.overflow, "over-cap declaration must overflow");
        assert_eq!(budget16.current.load(Ordering::SeqCst), 0);
        drop(capped);
        assert_eq!(budget16.current.load(Ordering::SeqCst), 0);
        // Deadline: declare, stall past the deadline, expire.
        let mut slow = mk(Duration::from_millis(30));
        slow.scan(&header(b'B', 4 + 1024));
        assert!(!slow.overflow);
        assert!(!slow.check_frame_deadline(), "not yet expired");
        std::thread::sleep(Duration::from_millis(60));
        assert!(slow.check_frame_deadline(), "stalled frame must expire");
        assert!(slow.overflow);
        drop(slow);
        assert_eq!(budget.current.load(Ordering::SeqCst), 0);
        // Completing the body in time clears the deadline; a zero
        // timeout never expires.
        let mut fast = mk(Duration::from_secs(60));
        fast.scan(&header(b'B', 4 + 8));
        fast.scan(&[0u8; 8]);
        assert!(!fast.check_frame_deadline());
        let mut never = mk(Duration::ZERO);
        never.scan(&header(b'B', 4 + 8));
        std::thread::sleep(Duration::from_millis(40));
        assert!(!never.check_frame_deadline(), "0 disables the deadline");
    }

    #[tokio::test]
    async fn oversized_query_frame_is_rejected_from_its_header() {
        // Regression: pgwire accepts ~1 GiB Query frames and the old
        // handler-level 16 MiB check ran only after the whole frame had
        // been buffered. A header-only oversized frame must close the
        // connection promptly instead of waiting for a huge body.
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create table");
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            max_message_bytes: 1024,
            ..PgConfig::default()
        };
        let server = start(engine, cfg).await.expect("start pg server");
        let addr = server.local_addr();
        let mut stream = TcpStream::connect(addr).await.expect("connect");

        let mut startup = Vec::new();
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
        startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        startup.extend_from_slice(&body);
        stream.write_all(&startup).await.expect("write startup");

        let mut received = Vec::new();
        let mut buf = [0u8; 1024];
        let ready = tokio::time::timeout(Duration::from_secs(2), async {
            while !received.windows(6).any(|w| w == b"Z\0\0\0\x05I") {
                let n = stream.read(&mut buf).await.expect("read startup response");
                assert!(n > 0, "server closed during startup: {received:?}");
                received.extend_from_slice(&buf[..n]);
            }
        })
        .await;
        assert!(
            ready.is_ok(),
            "startup did not reach ReadyForQuery: {received:?}"
        );

        // Header only: announce a 2,000-byte Query against a 1,024-byte
        // limit and send no body. The server must reject it from the
        // header: a 54000 ErrorResponse, then connection close.
        stream
            .write_all(&[b'Q', 0, 0, 0x07, 0xd0])
            .await
            .expect("write oversized header");
        let mut rejection = Vec::new();
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => rejection.extend_from_slice(&buf[..n]),
                }
            }
        })
        .await;
        assert!(
            closed.is_ok(),
            "oversized query frame was not rejected from its header"
        );
        assert!(
            rejection.windows(6).any(|w| w == b"C54000"),
            "expected 54000 error before close, got {rejection:?}"
        );
        server.shutdown().await;
    }

    #[tokio::test]
    async fn oversized_bulk_frame_before_auth_is_rejected() {
        // A raw client that has only sent Startup (no password / SASL
        // answer yet) used to be able to announce a 64 MiB `d`/`B` frame:
        // the transport scanner allowed bulk data before authentication
        // and pgwire buffered the body before any handler could refuse
        // it. The bound must come from the length header while the
        // handshake is in progress.
        let engine = Arc::new(Engine::in_memory());
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Scram,
            user: "esuyo".to_string(),
            password: Some("s3cret-value".to_string()),
            ..PgConfig::default()
        };
        let server = start(engine, cfg).await.expect("start pg server");
        let mut stream = TcpStream::connect(server.local_addr())
            .await
            .expect("connect");

        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
        let mut startup = Vec::new();
        startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        startup.extend_from_slice(&body);
        stream.write_all(&startup).await.expect("write startup");

        let mut buf = [0u8; 1024];
        // Read the SASL request; deliberately do not answer it.
        let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;

        // 16 MiB CopyData header, no body. With the fix the server must
        // reject it from the header; before the fix it waited for the
        // whole body (up to the 30 s auth deadline).
        stream
            .write_all(&[b'd', 0x01, 0x00, 0x00, 0x00])
            .await
            .expect("write oversized pre-auth header");
        let mut rejection = Vec::new();
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => rejection.extend_from_slice(&buf[..n]),
                }
            }
        })
        .await;
        assert!(
            closed.is_ok(),
            "oversized pre-auth bulk frame was not rejected from its header"
        );
        assert!(
            rejection.windows(6).any(|w| w == b"C54000"),
            "expected a 54000 error before close, got {rejection:?}"
        );
        server.shutdown().await;
    }

    #[test]
    fn split_respects_strings_and_comments() {
        let parts = split_top_level("SELECT 1; SELECT ';x'; -- ;\n SELECT 3");
        assert_eq!(parts.len(), 3);
        let parts = split_top_level("SELECT $$a;b$$; SELECT 2");
        assert_eq!(parts.len(), 2);
        let parts = split_top_level("/* outer ; /* inner ; */ still ; */ SELECT 1");
        assert_eq!(parts.len(), 1);
        assert!(split_top_level(" ; ; ").is_empty());
        assert!(split_top_level("").is_empty());
        // Comment-only pieces are not statements (`SELECT 1; -- note`).
        assert_eq!(
            split_top_level("SELECT 1; -- trailing comment"),
            vec!["SELECT 1".to_string()]
        );
        assert_eq!(
            split_top_level("SELECT 1 /* done */; /* tail */"),
            vec!["SELECT 1 /* done */".to_string()]
        );
        assert!(split_top_level("-- only a comment").is_empty());
    }

    #[test]
    fn classify_session_statements() {
        assert!(matches!(classify("SET a = 1"), SessionCmd::Set(_)));
        assert!(matches!(
            classify("  /* c */ show foo"),
            SessionCmd::Show(_)
        ));
        assert_eq!(classify("BEGIN"), SessionCmd::Begin);
        assert_eq!(classify("start transaction"), SessionCmd::Begin);
        assert_eq!(classify("COMMIT"), SessionCmd::Commit);
        assert_eq!(
            classify("ROLLBACK TO s"),
            SessionCmd::RollbackToSavepoint("s".to_string())
        );
        assert_eq!(
            classify("SAVEPOINT s1"),
            SessionCmd::Savepoint("s1".to_string())
        );
        assert_eq!(
            classify("RELEASE SAVEPOINT s1"),
            SessionCmd::ReleaseSavepoint("s1".to_string())
        );
        assert_eq!(
            classify("SHOW TRANSACTION ISOLATION LEVEL"),
            SessionCmd::Show("transaction_isolation".to_string())
        );
        assert_eq!(
            classify("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED"),
            SessionCmd::Set(vec![(
                "transaction_isolation".to_string(),
                "read committed".to_string()
            )])
        );
        assert_eq!(classify("LISTEN x"), SessionCmd::Listen("x".to_string()));
        assert_eq!(
            classify("LISTEN \"MyChan\""),
            SessionCmd::Listen("MyChan".to_string())
        );
        assert_eq!(classify("UNLISTEN *"), SessionCmd::Unlisten(None));
        assert_eq!(
            classify("NOTIFY chan, 'pay''load'"),
            SessionCmd::Notify {
                channel: "chan".to_string(),
                payload: "pay'load".to_string()
            }
        );
        assert!(matches!(classify("NOTIFY"), SessionCmd::ListenBad(_)));
        assert!(matches!(
            classify("COPY t TO STDOUT WITH (SUBSCRIBE)"),
            SessionCmd::CopyOut(_)
        ));
        assert!(matches!(
            classify(
                "COPY (SELECT * FROM t WHERE sym IN ('A')) TO STDOUT \
                 WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ 5)"
            ),
            SessionCmd::CopyOut(_)
        ));
        assert_eq!(classify("SELECT 1"), SessionCmd::Other);
        // H3: tiering statements must route to the engine, not GUC handling.
        assert_eq!(
            classify("SET TIER POLICY warm AFTER '30 days'"),
            SessionCmd::Other
        );
        assert_eq!(
            classify("set session tier policy warm after '1 days'"),
            SessionCmd::Other
        );
        assert_eq!(classify("SHOW TIERS"), SessionCmd::Other);
    }

    #[test]
    fn delete_returning_result_types_and_names() {
        // RowDescription is derived from the result columns, so DELETE
        // RETURNING must report the projected expressions' types (not
        // the base table's, and not SELECT's) over both protocols.
        let engine = Engine::in_memory();
        engine
            .execute("CREATE TABLE dr (ts TIMESTAMP, sym SYMBOL, amt NUMERIC(10,2), n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO dr VALUES ('2026-12-11 10:00:00', 'A', 1.25, 5), \
                 ('2026-12-11 11:00:00', 'B', 2.50, 6)",
            )
            .expect("insert");
        let rs = match engine
            .execute("DELETE FROM dr WHERE n = 5 RETURNING ts, amt, n * 2 AS dbl")
            .expect("delete returning")
        {
            QueryResult::Rows(rs) => rs,
            other => panic!("expected rows, got {other:?}"),
        };
        assert_eq!(rs.column_names, vec!["ts", "amt", "dbl"]);
        assert_eq!(rs.rows().len(), 1);
        let fields = fields_from_result_set(&rs, None);
        assert_eq!(fields.len(), 3);
        assert_eq!(*fields[0].datatype(), Type::TIMESTAMP);
        assert_eq!(fields[1].datatype().oid(), 1700, "numeric oid");
        assert_eq!(
            fields[1].type_modifier(),
            crate::types::encode_numeric_typmod(10, 2),
            "numeric typmod survives the RETURNING projection"
        );
        assert_eq!(*fields[2].datatype(), Type::INT8, "n * 2 is bigint");

        // `RETURNING *` reports every table column in schema order.
        let star = match engine
            .execute("DELETE FROM dr WHERE n = 6 RETURNING *")
            .expect("delete returning star")
        {
            QueryResult::Rows(rs) => rs,
            other => panic!("expected rows, got {other:?}"),
        };
        assert_eq!(star.column_names, vec!["ts", "sym", "amt", "n"]);
        assert_eq!(star.rows().len(), 1);
    }

    #[test]
    fn delete_command_tag_always_prints_count() {
        // PostgreSQL prints `DELETE 0` (design §2.4/§15): DELETE
        // joins INSERT in command_tag's always-count branch.
        let tag_of = |tag: &str, rows: u64| -> String {
            let complete: pgwire::messages::response::CommandComplete =
                command_tag(tag, rows).into();
            complete.tag
        };
        assert_eq!(tag_of("DELETE", 0), "DELETE 0");
        assert_eq!(tag_of("DELETE", 17), "DELETE 17");
        // Neighbours unchanged: INSERT keeps its three-field form,
        // zero-count non-INSERT/DELETE tags stay bare.
        assert_eq!(tag_of("INSERT", 0), "INSERT 0 0");
        assert_eq!(tag_of("INSERT", 3), "INSERT 0 3");
        assert_eq!(tag_of("DROP TABLE", 0), "DROP TABLE");
        assert_eq!(tag_of("DROP TABLE", 2), "DROP TABLE 2");
    }

    #[test]
    fn delete_returning_keeps_delete_command_tag() {
        // Both simple and extended protocols go through handle_sql_inner,
        // so this one helper decides the tag for both (pgjdbc and psql).
        // Render the tag exactly as pgwire does: it appends the DataRow
        // count itself via `Tag::new(tag).with_rows(rows)`. The helper
        // must therefore return a bare prefix, never a pre-counted tag
        // (which would render a bogus `DELETE 1 1` / `INSERT 0 1 1`).
        let tag_of = |sql: &str, rows: usize| -> Option<String> {
            returning_command_tag(sql).map(|tag| {
                let complete: pgwire::messages::response::CommandComplete =
                    Tag::new(tag).with_rows(rows).into();
                complete.tag
            })
        };
        assert_eq!(
            tag_of("DELETE FROM t WHERE n > 2 RETURNING n", 2),
            Some("DELETE 2".to_string())
        );
        assert_eq!(
            tag_of("delete from t returning *", 0),
            Some("DELETE 0".to_string())
        );
        assert_eq!(
            tag_of("INSERT INTO t VALUES (1) RETURNING n", 1),
            Some("INSERT 0 1".to_string())
        );
        assert_eq!(
            tag_of("INSERT INTO t VALUES (1) RETURNING n", 0),
            Some("INSERT 0 0".to_string())
        );
        // A plain SELECT keeps the default SELECT tag.
        assert_eq!(tag_of("SELECT n FROM t", 5), None);
        // Leading whitespace/comments before the keyword are handled by
        // the same trim_start the INSERT path used before RETURNING.
        assert_eq!(
            tag_of("   DELETE FROM t RETURNING n", 3),
            Some("DELETE 3".to_string())
        );
    }

    #[test]
    fn engine_error_sqlstate_mapping() {
        // Design §6 additions (task B2).
        let code_of = |e: &EngineError| map_engine_error(e).code.clone();
        assert_eq!(
            code_of(&EngineError::UndefinedFunction(
                "operator Plus is not defined for timestamp and long".to_string()
            )),
            "42883",
            "no matching operator must be refused like PostgreSQL"
        );
        assert_eq!(
            code_of(&EngineError::DuplicateColumn("qty".to_string())),
            "42701"
        );
        assert_eq!(
            code_of(&EngineError::DependentColumn(
                "cannot drop designated timestamp column".to_string()
            )),
            "2BP01"
        );
        assert_eq!(
            code_of(&EngineError::PartitionClosed(
                crate::types::Date::parse("2026.12.11").expect("date")
            )),
            "55000"
        );
        assert_eq!(
            code_of(&EngineError::SchemaMismatch("extra column".to_string())),
            "55000"
        );
        // F3 (durability audit): corrupt data files are XX001,
        // a corrupt replication log is XX002.
        assert_eq!(
            code_of(&EngineError::CorruptColumnFile(
                "px checksum mismatch".to_string()
            )),
            "XX001"
        );
        assert_eq!(
            code_of(&EngineError::CorruptLog("divergent Append".to_string())),
            "XX002"
        );
        assert_eq!(
            code_of(&EngineError::TypeError(
                "frame starting from following row cannot end with preceding row".to_string()
            )),
            "42P20",
            "impossible window frames are PostgreSQL windowing_error"
        );
        assert_eq!(
            code_of(&EngineError::TypeError(
                "expected boolean, got long".to_string()
            )),
            "42804",
            "other type errors keep the datatype_mismatch code"
        );
        // Literal-cast classification (PostgreSQL oracle-verified):
        // malformed input is 22P02 except for the datetime family
        // (22007); impossible datetime fields are 22008.
        for (msg, want) in [
            ("invalid input syntax for type integer: \"abc\"", "22P02"),
            ("invalid input syntax for type bigint: \"abc\"", "22P02"),
            ("invalid input syntax for type numeric: \"abc\"", "22P02"),
            ("invalid input syntax for type boolean: \"abc\"", "22P02"),
            (
                "invalid input syntax for type double precision: \"abc\"",
                "22P02",
            ),
            ("invalid input syntax for type date: \"abc\"", "22007"),
            ("invalid input syntax for type timestamp: \"abc\"", "22007"),
            ("invalid input syntax for type time: \"abc\"", "22007"),
            (
                "date/time field value out of range: \"2024-13-01\"",
                "22008",
            ),
            ("timestamp out of range", "22008"),
        ] {
            assert_eq!(
                code_of(&EngineError::TypeError(msg.to_string())),
                want,
                "{msg}"
            );
        }
        assert_eq!(
            code_of(&EngineError::Overflow(
                "value \"3000000000\" is out of range for type integer".to_string()
            )),
            "22003"
        );
        assert_eq!(code_of(&EngineError::DivisionByZero), "22012");
        assert_eq!(
            code_of(&EngineError::Io(std::io::Error::from(
                std::io::ErrorKind::StorageFull
            ))),
            "53100",
            "ENOSPC surfaces as 53100 disk_full"
        );
        assert_eq!(
            code_of(&EngineError::Io(std::io::Error::from(
                std::io::ErrorKind::QuotaExceeded
            ))),
            "53100",
            "EDQUOT surfaces as 53100 disk_full"
        );
        // Pre-existing neighbours stay put.
        assert_eq!(
            code_of(&EngineError::SchemaChanged("stale".to_string())),
            "40001"
        );
        assert_eq!(code_of(&EngineError::LogGap("gap".to_string())), "55000");
        assert_eq!(
            code_of(&EngineError::SeqUndefined("my_seq".to_string())),
            "55000",
            "currval before nextval is object_not_in_prerequisite_state (N4b)"
        );
        assert_eq!(
            code_of(&EngineError::Io(std::io::Error::from(
                std::io::ErrorKind::NotFound
            ))),
            "XX000"
        );
        // A NUL byte in a text/symbol value is a data error (22023), not an
        // internal fault; dictionary exhaustion stays internal (XX000).
        // (Newlines/CRs are storable since disk format v5, issue #214.)
        assert_eq!(
            code_of(&EngineError::InvalidSymbol("bad\0value".to_string())),
            "22023"
        );
        assert_eq!(
            code_of(&EngineError::InvalidSymbol(
                "symbol dictionary exceeds u32 indexes".to_string()
            )),
            "XX000"
        );
        // F7: a zero generate_series step is 22023, not 42804.
        assert_eq!(
            code_of(&EngineError::TypeError(
                "step size must not be zero".to_string()
            )),
            "22023"
        );
        // out-of-range datetime fields / timestamps are
        // 22008 (datetime_field_overflow / datetime_value_out_of_range).
        for msg in [
            "timestamp out of range: \"0044-06-15 12:00:00 BC\" (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)",
            "date field value out of range: 2024-02-30",
            "time field value out of range: 0:60:00",
        ] {
            assert_eq!(
                code_of(&EngineError::TypeError(msg.to_string())),
                "22008",
                "{msg}"
            );
        }
        assert_eq!(
            code_of(&EngineError::Overflow("timestamp out of range".to_string())),
            "22008"
        );
        assert_eq!(
            code_of(&EngineError::Overflow("date out of range".to_string())),
            "22008"
        );
        assert_eq!(
            code_of(&EngineError::Overflow("integer overflow".to_string())),
            "22003",
            "other overflows keep numeric_value_out_of_range"
        );
    }

    #[test]
    fn decode_text_param_sqlstate_classification() {
        // PostgreSQL classifies malformed parameter text by target type
        // (numeric/bool/etc. 22P02, datetime family 22007). A generic
        // 22023 is only for parameter *shape* errors (e.g. bad binary
        // length). Regression for the deferred-INSERT decode path.
        let code = |oid, text| decode_text(Some(oid), text).unwrap_err().code;
        assert_eq!(code(23, "abc"), "22P02", "bad int4 text");
        assert_eq!(code(21, "abc"), "22P02", "bad int2 text");
        assert_eq!(code(16, "maybe"), "22P02", "bad bool text");
        assert_eq!(code(1082, "not-a-date"), "22007", "bad date text");
        assert_eq!(code(1114, "not-a-timestamp"), "22007", "bad ts text");
        // Happy path still decodes normally.
        assert_eq!(
            decode_text(Some(23), "42").unwrap(),
            Value::Long(42),
            "valid int4 text"
        );
    }

    #[test]
    fn binary_array_param_decodes_to_array_text() {
        // int8[] {1, NULL, 3} in PostgreSQL binary array format.
        let mut bytes: Vec<u8> = Vec::new();
        for v in [1i32, 1, 20, 3, 1] {
            bytes.extend_from_slice(&v.to_be_bytes());
        }
        for elem in [1i64, -1, 3] {
            if elem < 0 {
                bytes.extend_from_slice(&(-1i32).to_be_bytes());
            } else {
                bytes.extend_from_slice(&8i32.to_be_bytes());
                bytes.extend_from_slice(&elem.to_be_bytes());
            }
        }
        assert_eq!(
            decode_binary(1020, &bytes).ok(),
            Some(Value::Text("{1,NULL,3}".to_string()))
        );
    }

    #[test]
    fn binary_param_round_trips() {
        assert_eq!(
            decode_binary(20, &42i64.to_be_bytes()).ok(),
            Some(Value::Long(42))
        );
        assert_eq!(
            decode_binary(701, &1.5f64.to_be_bytes()).ok(),
            Some(Value::Float(1.5))
        );
        let us: i64 = 0;
        assert_eq!(
            decode_binary(1114, &us.to_be_bytes()).ok(),
            Some(Value::Timestamp(PG_EPOCH_US * 1000))
        );
        // Defect #8: OID 1184 binary decodes as timestamptz, not a
        // plain timestamp.
        assert_eq!(
            decode_binary(1184, &us.to_be_bytes()).ok(),
            Some(Value::TimestampTz(PG_EPOCH_US * 1000))
        );
        assert!(decode_binary(20, &[1, 2]).is_err());
    }

    #[test]
    fn numeric_row_description_oid_and_typmod() {
        // Task N3 (§12.3/§14.1): RowDescription for numeric columns
        // reports PG type OID 1700 with the declared typmod, so
        // clients deriving display scale see the column's scale.
        let engine = Engine::in_memory();
        engine
            .execute(
                "CREATE TABLE num_desc (ts TIMESTAMP, \
                 amount NUMERIC(10,2), big NUMERIC(38,4), qty LONG)",
            )
            .expect("create numeric table");
        engine
            .execute(
                "INSERT INTO num_desc VALUES \
                 ('2026-12-11 10:00:00', 1.01, 2.5000, 7)",
            )
            .expect("insert numeric row");
        let rs = match engine
            .execute("SELECT amount, big, qty FROM num_desc")
            .expect("select")
        {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        let fields = fields_from_result_set(&rs, None);
        assert_eq!(fields.len(), 3);
        assert_eq!(fields[0].datatype().oid(), 1700, "numeric(10,2) oid");
        assert_eq!(*fields[0].datatype(), Type::NUMERIC);
        assert_eq!(
            fields[0].type_modifier(),
            crate::types::encode_numeric_typmod(10, 2),
            "numeric(10,2) typmod"
        );
        assert_eq!(fields[0].type_size(), -1, "numeric is variable-width");
        assert_eq!(fields[1].datatype().oid(), 1700, "numeric(38,4) oid");
        assert_eq!(
            fields[1].type_modifier(),
            crate::types::encode_numeric_typmod(38, 4),
            "numeric(38,4) typmod"
        );
        assert_eq!(fields[2].datatype().oid(), 20, "bigint stays INT8");
        assert_eq!(fields[2].type_modifier(), -1);
        // Binary param decode for OID 1700 round-trips through Decimal.
        let bin = crate::Decimal::parse("12.3400")
            .expect("decimal")
            .to_pg_binary();
        assert_eq!(
            decode_binary(1700, &bin).ok(),
            Some(Value::Numeric(
                crate::Decimal::parse("12.3400").expect("decimal")
            ))
        );
        assert!(decode_binary(1700, &[0x7f, 0xff]).is_err());
    }

    #[test]
    fn text_param_inference() {
        assert_eq!(infer_text_value("AAPL"), Value::Text("AAPL".into()));
        assert_eq!(infer_text_value("42"), Value::Long(42));
        assert_eq!(infer_text_value("true"), Value::Bool(true));
        assert!(matches!(
            infer_text_value("2026-12-11 10:00:00"),
            Value::Timestamp(_)
        ));
        // Defect #8: text carrying an explicit offset/`Z` (what
        // drivers send for aware datetimes) infers timestamptz so
        // the value keeps its type end-to-end.
        assert!(matches!(
            infer_text_value("2024-01-15 12:00:00+05:30"),
            Value::TimestampTz(_)
        ));
        assert!(matches!(
            infer_text_value("2024-01-15T12:00:00Z"),
            Value::TimestampTz(_)
        ));
        assert_eq!(
            infer_text_value("2024-01-15 12:00:00+05:30"),
            Value::TimestampTz(
                crate::sql::value::parse_timestamp_ns("2024-01-15 12:00:00+05:30")
                    .expect("aware text parses")
            )
        );
        assert_eq!(decode_text(Some(23), "7").ok(), Some(Value::Long(7)));
        assert!(decode_text(Some(23), "nope").is_err());
        // N5 (D4): untyped decimal/exponent text infers numeric, while
        // explicitly typed float8/float4/numeric text params are unchanged.
        assert_eq!(
            infer_text_value("1.5"),
            Value::Numeric(crate::Decimal::parse("1.5").expect("decimal"))
        );
        assert!(matches!(infer_text_value("1e2"), Value::Numeric(_)));
        assert_eq!(
            decode_text(Some(701), "1.5").ok(),
            Some(Value::Float(1.5)),
            "typed float8 text param stays float8"
        );
        assert_eq!(
            decode_text(Some(700), "1.5").ok(),
            Some(Value::Float(1.5)),
            "typed float4 text param stays float"
        );
        assert_eq!(
            decode_text(Some(1700), "1.5").ok(),
            Some(Value::Numeric(
                crate::Decimal::parse("1.5").expect("decimal")
            )),
            "typed numeric text param stays numeric"
        );
    }

    /// Defect #20: `SET` inside a transaction block is
    /// transactional — ROLLBACK (and COMMIT of a failed block)
    /// restore the BEGIN-time params, successful COMMIT keeps the
    /// in-block values.
    #[test]
    fn tx_params_restore_on_rollback_keep_on_commit() {
        let engine = Arc::new(Engine::in_memory());
        let client = FailingClient::new();
        let session = session_state(&client, &engine);
        let tz = || {
            lock_session(&session)
                .params
                .get("timezone")
                .cloned()
                .unwrap_or_default()
        };
        {
            let mut g = lock_session(&session);
            g.params.insert("timezone".to_string(), "UTC".to_string());
            g.tx_params_snapshot = Some(g.params.clone());
            g.params
                .insert("timezone".to_string(), "America/New_York".to_string());
            let params_now = g.params.clone();
            g.savepoint_params.push(("s1".to_string(), params_now));
        }
        assert_eq!(tz(), "America/New_York");
        end_tx_params(&session, true);
        assert_eq!(tz(), "UTC", "rollback restores BEGIN-time SET values");
        {
            let g = lock_session(&session);
            assert!(g.tx_params_snapshot.is_none());
            assert!(g.savepoint_params.is_empty());
        }
        // Successful COMMIT: in-block value stands, snapshot dropped.
        {
            let mut g = lock_session(&session);
            g.tx_params_snapshot = Some(g.params.clone());
            g.params
                .insert("timezone".to_string(), "Asia/Kolkata".to_string());
        }
        end_tx_params(&session, false);
        assert_eq!(tz(), "Asia/Kolkata");
        assert!(lock_session(&session).tx_params_snapshot.is_none());
        // DISCARD ALL clears both snapshots (handler clears fields
        // directly; assert the state shape it relies on).
        {
            let mut g = lock_session(&session);
            g.tx_params_snapshot = Some(g.params.clone());
            let params_now = g.params.clone();
            g.savepoint_params.push(("s1".to_string(), params_now));
            g.tx_params_snapshot = None;
            g.savepoint_params.clear();
        }
        assert_eq!(tz(), "Asia/Kolkata");
    }

    #[test]
    fn n5_decimal_literal_row_description_oid() {
        // N5 (D4): a bare decimal literal is typed numeric and reports
        // OID 1700 on the wire (unconstrained typmod -1), matching PG.
        let engine = Engine::in_memory();
        let rs = match engine.execute("SELECT 1.5").expect("select literal") {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        let fields = fields_from_result_set(&rs, None);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].datatype().oid(), 1700, "decimal literal oid");
        assert_eq!(*fields[0].datatype(), Type::NUMERIC);
        assert_eq!(fields[0].type_modifier(), -1, "unconstrained typmod");
        // An integer literal reports int4 (PG types in-range integer
        // literals as `integer`).
        let rs = match engine.execute("SELECT 42").expect("select literal") {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        assert_eq!(fields_from_result_set(&rs, None)[0].datatype().oid(), 23);
    }

    /// Client whose Sink fails every send with a marked io error
    /// (for `parse_error_reports_earlier_flush_failure`). The
    /// ClientInfo state the handler actually reads (transaction
    /// status, session extensions, portal store) is real; the
    /// rest is inert defaults.
    struct FailingClient {
        extensions: pgwire::api::SessionExtensions,
        metadata: HashMap<String, String>,
        store: MemPortalStore<PgStatement>,
        tx_status: TransactionStatus,
        protocol_version: pgwire::messages::ProtocolVersion,
        state: pgwire::api::PgWireConnectionState,
    }

    impl FailingClient {
        fn new() -> Self {
            FailingClient {
                extensions: pgwire::api::SessionExtensions::new(),
                metadata: HashMap::new(),
                store: MemPortalStore::new(),
                tx_status: TransactionStatus::Idle,
                protocol_version: pgwire::messages::ProtocolVersion::default(),
                state: pgwire::api::PgWireConnectionState::default(),
            }
        }
    }

    impl ClientInfo for FailingClient {
        fn socket_addr(&self) -> SocketAddr {
            "127.0.0.1:54321".parse().expect("addr")
        }
        fn is_secure(&self) -> bool {
            false
        }
        fn protocol_version(&self) -> pgwire::messages::ProtocolVersion {
            self.protocol_version
        }
        fn set_protocol_version(&mut self, version: pgwire::messages::ProtocolVersion) {
            self.protocol_version = version;
        }
        fn pid_and_secret_key(&self) -> (i32, pgwire::messages::startup::SecretKey) {
            (0, pgwire::messages::startup::SecretKey::default())
        }
        fn set_pid_and_secret_key(
            &mut self,
            _pid: i32,
            _key: pgwire::messages::startup::SecretKey,
        ) {
        }
        fn state(&self) -> pgwire::api::PgWireConnectionState {
            self.state
        }
        fn set_state(&mut self, state: pgwire::api::PgWireConnectionState) {
            self.state = state;
        }
        fn transaction_status(&self) -> TransactionStatus {
            self.tx_status
        }
        fn set_transaction_status(&mut self, status: TransactionStatus) {
            self.tx_status = status;
        }
        fn metadata(&self) -> &HashMap<String, String> {
            &self.metadata
        }
        fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
            &mut self.metadata
        }
        fn session_extensions(&self) -> &pgwire::api::SessionExtensions {
            &self.extensions
        }
        fn sni_server_name(&self) -> Option<&str> {
            None
        }
        fn client_certificates<'a>(&self) -> Option<&[rustls_pki_types::CertificateDer<'a>]> {
            None
        }
    }

    impl ClientPortalStore for FailingClient {
        type PortalStore = MemPortalStore<PgStatement>;

        fn portal_store(&self) -> &Self::PortalStore {
            &self.store
        }
    }

    impl Sink<PgWireBackendMessage> for FailingClient {
        type Error = std::io::Error;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn start_send(
            self: std::pin::Pin<&mut Self>,
            _item: PgWireBackendMessage,
        ) -> Result<(), Self::Error> {
            Err(std::io::Error::other("FLUSH_SINK_MARKER"))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// Regression (review of Bug #22): a Parse error arriving while
    /// a deferred batch is pending flushes the committed prefix
    /// first; if that flush itself fails, the *flush* failure is
    /// the one reported — the parse error must not mask it.
    #[tokio::test]
    async fn parse_error_reports_earlier_flush_failure() {
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute(
                "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, \
                 qty LONG, flag BOOLEAN)",
            )
            .expect("create");
        let cfg = PgConfig {
            auth: AuthMode::Trust,
            ..PgConfig::default()
        };
        let backend = Backend {
            inner: ServerInner::new(Arc::clone(&engine), cfg).expect("server inner"),
        };
        let mut client = FailingClient::new();
        // One good row pending in the deferred batch; its flush
        // will execute it against the engine, then fail to deliver
        // the BindComplete (FailingClient sink).
        let session = session_state(&client, &engine);
        {
            let mut g = lock_session(&session);
            g.deferred = Some(DeferredExecutes {
                sql: "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)"
                    .to_string(),
                param_oids: vec![Some(1114), Some(1043), Some(701), Some(20), Some(16)],
                sets: vec![vec![
                    Value::Timestamp(PG_EPOCH_US * 1000),
                    Value::Text("AAPL".to_string()),
                    Value::Float(1.5),
                    Value::Long(7),
                    Value::Bool(true),
                ]],
                binds_sent: 0,
                first_seq: 0,
                queued_at: std::time::Instant::now(),
            });
            g.deferred_binds = 1;
            g.deferred_execute_seq = 1;
        }
        let err = backend
            .on_parse(
                &mut client,
                Parse::new(
                    Some("bad".to_string()),
                    "SELEC nonsense FROM".to_string(),
                    vec![],
                ),
            )
            .await
            .expect_err("bad parse with a failing flush must error");
        assert!(
            matches!(&err, PgWireError::IoError(e) if e.to_string().contains("FLUSH_SINK_MARKER")),
            "earlier flush failure must be reported, got: {err:?}"
        );
        assert!(
            lock_session(&session).skip_until_sync,
            "pipeline aborted until Sync"
        );
    }

    /// Finding 9 (review2): a client that disconnects mid-cycle
    /// (Parse/Bind seen, no Sync → `in_flight` stays set, so the
    /// idle-exit path never fires) must not leak its cancel watcher
    /// task. The watcher task owns `Arc<CancelShared>`; the leak
    /// keeps that `Arc` alive forever. Dropping every external
    /// strong reference (session extensions + the simulated
    /// manager registration) must let the task die promptly.
    #[tokio::test(flavor = "multi_thread")]
    async fn watcher_task_exits_when_connection_refs_dropped_mid_cycle() {
        // `handle` simulates the manager/extension strong refs to
        // the real connection handle.
        let handle = Arc::new(ConnectionHandle::new());
        let shared = Arc::new(CancelShared::new(handle.clone()));
        let weak = Arc::downgrade(&shared);
        shared.begin_cycle();
        // Give the watcher a tick to install its sender.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(weak.upgrade().is_some(), "watcher should be alive");

        // Disconnect: extensions and manager registration drop
        // their strong references mid-cycle (no cycle end).
        drop(shared);
        drop(handle);

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while weak.upgrade().is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "cancel watcher leaked after mid-cycle disconnect"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Timer breakdown for large-result delivery (ignored: run with
    /// `cargo test --release profile_encode_breakdown -- --ignored --nocapture`).
    /// Prints per-component costs over a synthetic 7-column result set
    /// shaped like the delivery benchmark (ts, symbol, 3 doubles, 2 longs).
    #[test]
    #[ignore]
    fn profile_encode_breakdown() {
        use std::hint::black_box;
        let n = 400_000usize;
        let base_ns: i64 = 1_767_225_600_000_000_000;
        let mut ts = Vec::with_capacity(n);
        let mut sym = Vec::with_capacity(n);
        let mut a = Vec::with_capacity(n);
        let mut b = Vec::with_capacity(n);
        let mut c = Vec::with_capacity(n);
        let mut x = Vec::with_capacity(n);
        let mut y = Vec::with_capacity(n);
        for i in 0..n as i64 {
            ts.push(Some(base_ns + i * 1_000_000));
            sym.push(Some(format!("S{:04}", i % 5000)));
            a.push(Some(((i * 12345) % 100000) as f64 / 100.0 + 0.01));
            b.push(Some(((i * 98765) % 1000000) as f64 / 1000.0 + 0.001));
            c.push(Some(((i * 55555) % 10000000) as f64 / 10000.0 + 0.0001));
            x.push(Some(1_000_000 + i));
            y.push(Some((i * 7) % 10_000_000));
        }
        let rs = ResultSet {
            column_names: ["ts", "sym", "a", "b", "c", "x", "y"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            columns: vec![
                crate::ResultColumn::Timestamp(ts),
                crate::ResultColumn::Text(sym),
                crate::ResultColumn::Float(a.clone()),
                crate::ResultColumn::Float(b.clone()),
                crate::ResultColumn::Float(c.clone()),
                crate::ResultColumn::Long(x.clone()),
                crate::ResultColumn::Long(y.clone()),
            ],
            column_types: Vec::new(),
            column_oids: Vec::new(),
        };
        let t0 = std::time::Instant::now();
        let mut sink: usize = 0;
        if let crate::ResultColumn::Timestamp(v) = &rs.columns[0] {
            for v in v.iter().flatten() {
                sink += crate::sql::value::format_timestamp_ns(*v).len();
            }
        }
        eprintln!(
            "profile ts_format_string_ms={} sink={sink}",
            t0.elapsed().as_millis()
        );
        let t0 = std::time::Instant::now();
        for col in [&a, &b, &c] {
            for v in col.iter().flatten() {
                sink += crate::sql::value::format_float(*v).len();
            }
        }
        eprintln!(
            "profile float3_format_string_ms={} sink={sink}",
            t0.elapsed().as_millis()
        );
        let t0 = std::time::Instant::now();
        for col in [&x, &y] {
            for v in col.iter().flatten() {
                sink += v.to_string().len();
            }
        }
        eprintln!(
            "profile long2_to_string_ms={} sink={sink}",
            t0.elapsed().as_millis()
        );
        for (label, fmt) in [("text", None), ("binary", Some(Format::UnifiedBinary))] {
            let fields = fields_from_result_set(&rs, fmt.as_ref());
            let t0 = std::time::Instant::now();
            for i in 0..n {
                let row = encode_row_stream_item(
                    &rs,
                    i,
                    &fields,
                    6,
                    crate::sql::tz::IntervalStyle::Postgres,
                );
                sink += row.data.len();
            }
            eprintln!(
                "profile encode_row_{label}_ms={} sink={sink}",
                t0.elapsed().as_millis()
            );
            let _ = black_box(sink);
        }
    }

    // --- Differential tests: new fast encoders vs. the old ones ---
    //
    // The reference implementations below reproduce the pre-change
    // encoding route exactly (`column_value(..).to_text()` for text,
    // the explicit match for binary). Every value the wire format
    // must preserve -- NULLs, infinities, NaN, negative zero,
    // extreme doubles, nanosecond/pre-1970 timestamps -- is compared
    // byte-for-byte, plus seeded-random values per type.

    fn ref_encode_field_from_column_old(
        buf: &mut BytesMut,
        col: &crate::ResultColumn,
        row_idx: usize,
        field: &FieldInfo,
    ) {
        let pos = buf.len();
        buf.put_i32(-1);
        let mut is_null = false;
        if field.format() == FieldFormat::Binary {
            match col {
                crate::ResultColumn::Bool(v) => match v.get(row_idx).copied().flatten() {
                    Some(b) => buf.put_u8(if b { 1 } else { 0 }),
                    None => is_null = true,
                },
                crate::ResultColumn::Short(v) => match v.get(row_idx).copied().flatten() {
                    Some(x) => buf.put_i16(x),
                    None => is_null = true,
                },
                crate::ResultColumn::Int(v) => match v.get(row_idx).copied().flatten() {
                    Some(x) => buf.put_i32(x),
                    None => is_null = true,
                },
                crate::ResultColumn::Real(v) => match v.get(row_idx).copied().flatten() {
                    Some(x) => buf.put_f32(x),
                    None => is_null = true,
                },
                crate::ResultColumn::Long(v) => match v.get(row_idx).copied().flatten() {
                    Some(x) => buf.put_i64(x),
                    None => is_null = true,
                },
                crate::ResultColumn::Float(v) => match v.get(row_idx).copied().flatten() {
                    Some(x) => buf.put_f64(x),
                    None => is_null = true,
                },
                crate::ResultColumn::Timestamp(v) => match v.get(row_idx).copied().flatten() {
                    Some(ns) => {
                        let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                        buf.put_i64(us);
                    }
                    None => is_null = true,
                },
                crate::ResultColumn::TimestampTz(v) => match v.get(row_idx).copied().flatten() {
                    Some(ns) => {
                        let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                        buf.put_i64(us);
                    }
                    None => is_null = true,
                },
                crate::ResultColumn::Time(v) => match v.get(row_idx).copied().flatten() {
                    Some(ns) => buf.put_i64(ns.div_euclid(1_000)),
                    None => is_null = true,
                },
                crate::ResultColumn::Interval(v) => match v.get(row_idx) {
                    Some(Some(iv)) => {
                        buf.put_i64(iv.ns.div_euclid(1_000));
                        buf.put_i32(iv.days as i32);
                        buf.put_i32(iv.months as i32);
                    }
                    _ => is_null = true,
                },
                crate::ResultColumn::Date(v) => match v.get(row_idx).copied().flatten() {
                    Some(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(ns)),
                    None => is_null = true,
                },
                crate::ResultColumn::Text(_) | crate::ResultColumn::Symbol { .. } => {
                    match col.as_text_at(row_idx) {
                        Some(Some(s)) => buf.put_slice(s.as_bytes()),
                        _ => is_null = true,
                    }
                }
                crate::ResultColumn::Numeric(v) => match v.get(row_idx) {
                    Some(Some(d)) => buf.put_slice(&d.to_pg_binary()),
                    _ => is_null = true,
                },
                crate::ResultColumn::Uuid(v) => match v.get(row_idx) {
                    Some(Some(u)) => buf.put_slice(u.as_bytes()),
                    _ => is_null = true,
                },
            }
        } else if let crate::ResultColumn::Real(v) = col {
            match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_slice(crate::sql::value::format_real(x).as_bytes()),
                None => is_null = true,
            }
        } else {
            match col.as_text_at(row_idx) {
                Some(Some(s)) => buf.put_slice(s.as_bytes()),
                Some(None) => is_null = true,
                None => match crate::sql::value::column_value(col, row_idx).to_text() {
                    Some(text) => buf.put_slice(text.as_bytes()),
                    None => is_null = true,
                },
            }
        }
        if !is_null {
            let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
            if let Some(slot) = buf.get_mut(pos..pos + 4) {
                slot.copy_from_slice(&len.to_be_bytes());
            }
        }
    }

    fn ref_encode_field_value_old(buf: &mut BytesMut, value: &Value, field: &FieldInfo) {
        let pos = buf.len();
        buf.put_i32(-1);
        let mut is_null = false;
        if field.format() == FieldFormat::Binary {
            match value {
                Value::Null => is_null = true,
                Value::Bool(b) => buf.put_u8(if *b { 1 } else { 0 }),
                Value::Long(v) => buf.put_i64(*v),
                Value::Float(v) => buf.put_f64(*v),
                Value::Text(s) => buf.put_slice(s.as_bytes()),
                Value::Numeric(d) => buf.put_slice(&d.to_pg_binary()),
                Value::Timestamp(ns) | Value::TimestampTz(ns) => {
                    let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                    buf.put_i64(us);
                }
                Value::Time(ns) => buf.put_i64(ns.div_euclid(1_000)),
                Value::Interval(iv) => {
                    buf.put_i64(iv.ns.div_euclid(1_000));
                    buf.put_i32(iv.days as i32);
                    buf.put_i32(iv.months as i32);
                }
                Value::Date(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(*ns)),
                Value::Uuid(u) => buf.put_slice(u.as_bytes()),
            }
        } else {
            match value.to_text() {
                Some(text) => buf.put_slice(text.as_bytes()),
                None => is_null = true,
            }
        }
        if !is_null {
            let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
            if let Some(slot) = buf.get_mut(pos..pos + 4) {
                slot.copy_from_slice(&len.to_be_bytes());
            }
        }
    }

    /// Deterministic xorshift64* PRNG for seeded random test values.
    struct TestRng(u64);
    impl TestRng {
        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
    }

    #[test]
    fn encode_from_column_matches_old_encoding_edges_and_random() {
        let mut rng = TestRng(0x1234_5678_9abc_def0);
        let edge_longs: Vec<Option<i64>> = [
            None,
            Some(0),
            Some(1),
            Some(-1),
            Some(i64::MAX),
            Some(i64::MIN),
            Some(9),
            Some(10),
            Some(99),
            Some(100),
            Some(-100),
            Some(1_234_567_890_123_456_789),
            Some(-9_000_000_000_000_000_000),
        ]
        .into_iter()
        .chain((0..2048).map(|_| Some(rng.next_u64() as i64)))
        .collect();
        let edge_floats: Vec<Option<f64>> = [
            None,
            Some(0.0),
            Some(-0.0),
            Some(1.0),
            Some(-1.0),
            Some(10.0),
            Some(f64::MAX),
            Some(f64::MIN_POSITIVE),
            Some(5e-324),
            Some(-5e-324),
            Some(1e-300),
            Some(1e308),
            Some(-1e308),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::NAN),
            Some(std::f64::consts::PI),
            Some(2.5),
            Some(-2.5),
            Some(100.0),
            Some(1e15),
            Some(1e16),
            Some(1e20),
            Some(1e21),
            Some(1e-5),
            Some(0.00001),
            Some(123_456_789.0 + 0.123_456_789),
        ]
        .into_iter()
        .chain((0..4096).map(|_| Some(f64::from_bits(rng.next_u64()))))
        .collect();
        let base_ns: i64 = 1_767_225_600_000_000_000;
        let edge_ts: Vec<Option<i64>> = [
            None,
            Some(0),
            Some(1),
            Some(-1),
            Some(999),
            Some(1_000),
            Some(-1_000),
            Some(999_999),
            Some(1_000_000),
            Some(-1_000_000),
            Some(-1_000_000_000),
            Some(123_456_789_123_456_789),
            Some(base_ns + 123_456_789),
            Some(base_ns - 1),
            Some(-62_000_000_000_000_000), // ~1968
            Some(i64::MIN),
            Some(i64::MIN + 1),
            Some(i64::MAX),
            Some(i64::MAX - 1),
            Some(946_684_800_000_000_000), // PG epoch 2000-01-01
        ]
        .into_iter()
        .chain((0..2048).map(|_| {
            Some((rng.next_u64() % 9_000_000_000_000_000_000) as i64 - 4_500_000_000_000_000_000)
        }))
        .collect();
        let snap = crate::sql::catalog::SymSnapshot::from_list(vec![
            "AAA".to_string(),
            "S0001".to_string(),
            "héllo".to_string(),
            String::new(),
        ]);
        let columns: Vec<(&str, crate::ResultColumn)> = vec![
            (
                "bool",
                crate::ResultColumn::Bool(vec![
                    None,
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(false),
                ]),
            ),
            ("long", crate::ResultColumn::Long(edge_longs)),
            (
                "short",
                crate::ResultColumn::Short(
                    [
                        None,
                        Some(0),
                        Some(1),
                        Some(-1),
                        Some(i16::MAX),
                        Some(i16::MIN),
                    ]
                    .into_iter()
                    .chain((0..512).map(|_| Some(rng.next_u64() as i16)))
                    .collect(),
                ),
            ),
            (
                "int",
                crate::ResultColumn::Int(
                    [
                        None,
                        Some(0),
                        Some(1),
                        Some(-1),
                        Some(i32::MAX),
                        Some(i32::MIN),
                    ]
                    .into_iter()
                    .chain((0..512).map(|_| Some(rng.next_u64() as i32)))
                    .collect(),
                ),
            ),
            (
                "real",
                crate::ResultColumn::Real(
                    [
                        None,
                        Some(0.0),
                        Some(-0.0),
                        Some(0.1),
                        Some(f32::MAX),
                        Some(f32::MIN_POSITIVE),
                        Some(1e-45),
                        Some(f32::INFINITY),
                        Some(f32::NEG_INFINITY),
                        Some(f32::NAN),
                    ]
                    .into_iter()
                    .chain((0..2048).map(|_| Some(f32::from_bits(rng.next_u64() as u32))))
                    .collect(),
                ),
            ),
            ("float", crate::ResultColumn::Float(edge_floats)),
            ("timestamp", crate::ResultColumn::Timestamp(edge_ts)),
            (
                "text",
                crate::ResultColumn::Text(vec![
                    None,
                    Some(String::new()),
                    Some("a".to_string()),
                    Some("héllo wörld".to_string()),
                    Some("x".repeat(10_000)),
                    Some("0".to_string()),
                    Some("2026-01-01 00:00:00".to_string()),
                ]),
            ),
            (
                "symbol",
                crate::ResultColumn::from_symbol_ids(
                    vec![
                        Some(0),
                        Some(1),
                        Some(2),
                        Some(3),
                        None,
                        Some(4),
                        Some(u32::MAX),
                    ],
                    &snap,
                ),
            ),
        ];
        for (kind, col) in &columns {
            for fmt in [None, Some(Format::UnifiedBinary)] {
                let rs = ResultSet {
                    column_names: vec!["c".to_string()],
                    columns: vec![col.clone()],
                    column_types: Vec::new(),
                    column_oids: Vec::new(),
                };
                let fields = fields_from_result_set(&rs, fmt.as_ref());
                for i in 0..col.len() {
                    let mut new_buf = BytesMut::new();
                    encode_field_from_column(
                        &mut new_buf,
                        col,
                        i,
                        &fields[0],
                        6,
                        crate::sql::tz::Zone::utc(),
                        crate::sql::tz::IntervalStyle::Postgres,
                    );
                    let mut old_buf = BytesMut::new();
                    ref_encode_field_from_column_old(&mut old_buf, col, i, &fields[0]);
                    assert_eq!(
                        new_buf.as_ref(),
                        old_buf.as_ref(),
                        "{kind} format={fmt:?} row={i}"
                    );
                }
            }
        }
    }

    #[test]
    fn encode_value_matches_old_encoding_edges_and_random() {
        let mut rng = TestRng(0xdead_beef_cafe_f00d);
        let mut values: Vec<Value> = vec![
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Long(0),
            Value::Long(i64::MIN),
            Value::Long(i64::MAX),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(f64::MAX),
            Value::Float(5e-324),
            Value::Float(1e-300),
            Value::Text(String::new()),
            Value::Text("héllo".to_string()),
            Value::Text("y".repeat(5000)),
            Value::Timestamp(0),
            Value::Timestamp(-1),
            Value::Timestamp(-62_000_000_000_000_000),
            Value::Timestamp(i64::MIN),
            Value::Timestamp(i64::MAX),
            Value::Timestamp(1_767_225_600_123_456_789),
        ];
        for _ in 0..2048 {
            values.push(Value::Long(rng.next_u64() as i64));
            values.push(Value::Float(f64::from_bits(rng.next_u64())));
            values.push(Value::Timestamp(
                (rng.next_u64() % 9_000_000_000_000_000_000) as i64 - 4_500_000_000_000_000_000,
            ));
        }
        for format in [FieldFormat::Text, FieldFormat::Binary] {
            let field = FieldInfo::new("c".to_string(), None, None, Type::TEXT, format);
            for (i, v) in values.iter().enumerate() {
                let mut new_buf = BytesMut::new();
                encode_field(
                    &mut new_buf,
                    v,
                    &field,
                    6,
                    crate::sql::tz::Zone::utc(),
                    crate::sql::tz::IntervalStyle::Postgres,
                );
                let mut old_buf = BytesMut::new();
                ref_encode_field_value_old(&mut old_buf, v, &field);
                assert_eq!(
                    new_buf.as_ref(),
                    old_buf.as_ref(),
                    "value {i} format={format:?}"
                );
            }
        }
    }

    #[test]
    fn date_wire_formats_match_postgres() {
        let ns = crate::sql::value::parse_date_ns("2024-01-01").expect("date");
        // PostgreSQL binary DATE: signed 32-bit days since 2000-01-01;
        // 2024-01-01 is day 8766 (independent `datetime.date` calculation).
        for format in [FieldFormat::Text, FieldFormat::Binary] {
            let field = FieldInfo::new("d".to_string(), None, None, Type::DATE, format);
            let mut buf = BytesMut::new();
            encode_field(
                &mut buf,
                &Value::Date(ns),
                &field,
                6,
                crate::sql::tz::Zone::utc(),
                crate::sql::tz::IntervalStyle::Postgres,
            );
            let len = i32::from_be_bytes(buf[0..4].try_into().unwrap());
            let payload = &buf[4..];
            if format == FieldFormat::Binary {
                assert_eq!(payload, &8_766i32.to_be_bytes());
            } else {
                assert_eq!(payload, b"2024-01-01");
            }
            assert_eq!(len as usize, payload.len());
        }
        // Describe (both simple and extended) reports DATE / typlen 4.
        assert_eq!(pg_type_of(SqlType::Date), Type::DATE);
        assert_eq!(pg_type_size(SqlType::Date), 4);
        // Bind decoding of a binary date parameter round-trips to midnight.
        match decode_binary(1082, &8_766i32.to_be_bytes()) {
            Ok(Value::Date(v)) => assert_eq!(v, ns),
            other => panic!("unexpected decode: {other:?}"),
        }
    }

    #[test]
    fn json_and_array_result_oids_on_the_wire() {
        // RowDescription carries PostgreSQL's exact OIDs so drivers decode
        // json/jsonb as objects and arrays as lists rather than plain text.
        assert_eq!(pg_type_of(SqlType::Json).oid(), 114); // json
        assert_eq!(pg_type_of(SqlType::Jsonb).oid(), 3802); // jsonb
        assert_eq!(pg_type_of(SqlType::Array(1016)).oid(), 1016); // _int8
        assert_eq!(pg_type_of(SqlType::Array(1009)).oid(), 1009); // _text
        assert_eq!(pg_type_of(SqlType::Array(1007)).oid(), 1007); // _int4
                                                                  // All variable-width: typlen -1 in RowDescription.
        for ty in [
            SqlType::Json,
            SqlType::Jsonb,
            SqlType::Array(1016),
            SqlType::Array(1009),
        ] {
            assert_eq!(pg_type_size(ty), -1);
        }
        // Unknown array element OIDs fall back to the text array type, never
        // an invented OID.
        assert_eq!(pg_type_of(SqlType::Array(u32::MAX)), Type::TEXT_ARRAY);
    }

    #[test]
    fn binary_jsonb_and_int2_array_wire_bytes() {
        let mut b = BytesMut::new();
        assert!(encode_binary_text_value(&mut b, "{\"a\":1}", 3802));
        assert_eq!(&b[..], b"\x01{\"a\":1}");
        let mut b = BytesMut::new();
        assert!(encode_binary_text_value(&mut b, "{1,NULL,3}", 1005));
        let mut exp = BytesMut::new();
        exp.put_i32(1); // ndim
        exp.put_i32(1); // hasnull
        exp.put_u32(21); // elem type int2
        exp.put_i32(3); // dim length
        exp.put_i32(1); // lower bound
        exp.put_i32(2);
        exp.put_i16(1);
        exp.put_i32(-1); // NULL element
        exp.put_i32(2);
        exp.put_i16(3);
        assert_eq!(&b[..], &exp[..]);
        // Empty array: ndim 0 header only.
        let mut b = BytesMut::new();
        assert!(encode_binary_text_value(&mut b, "{}", 1005));
        let mut exp = BytesMut::new();
        exp.put_i32(0);
        exp.put_i32(0);
        exp.put_u32(21);
        assert_eq!(&b[..], &exp[..]);
        // Unsupported element type is refused (no malformed bytes).
        let mut b = BytesMut::new();
        assert!(!encode_binary_text_value(&mut b, "{abc}", 1041));
        assert!(b.is_empty());
    }

    #[test]
    fn jsonb_and_array_fields_honour_binary_requests() {
        // jsonb and PostgreSQL arrays have real binary encodings that this
        // engine does not produce: the cells hold text-format bytes. If a
        // client asks for binary format, the field must be reported (and
        // encoded) as text so its text loader decodes it, rather than
        // mislabelling text bytes as binary (which fails to decode).
        let rs = ResultSet {
            column_names: vec![
                "j".to_string(),
                "b".to_string(),
                "a".to_string(),
                "n".to_string(),
            ],
            columns: vec![
                crate::ResultColumn::Text(vec![Some("1".to_string())]),
                crate::ResultColumn::Text(vec![Some("2".to_string())]),
                crate::ResultColumn::Text(vec![Some("{1,2}".to_string())]),
                crate::ResultColumn::Long(vec![Some(7)]),
            ],
            column_types: vec![
                SqlType::Json,
                SqlType::Jsonb,
                SqlType::Array(1016),
                SqlType::Long,
            ],
            column_oids: Vec::new(),
        };
        let fields = fields_from_result_set(&rs, Some(&Format::UnifiedBinary));
        assert_eq!(fields[0].format(), FieldFormat::Binary); // json binary == raw text
        assert_eq!(fields[1].format(), FieldFormat::Binary); // jsonb: 0x01 + text (M1)
        assert_eq!(fields[2].format(), FieldFormat::Binary); // int8[] binary layout (H6)
        assert_eq!(fields[3].format(), FieldFormat::Binary); // control
                                                             // And text mode is unchanged for every field.
        let fields = fields_from_result_set(&rs, None);
        for field in &fields {
            assert_eq!(field.format(), FieldFormat::Text);
        }
    }

    #[test]
    fn binary_array_encoding_matches_pg_layout() {
        // H6: binary-format array results must be real PG binary
        // arrays (ndims, has-nulls flag, element OID, dims+lower
        // bounds, per-element length+bytes), not array-literal text
        // bytes. Layout verified against PG 18.7 raw wire bytes.
        fn encode(oid: u32, text: &str) -> Vec<u8> {
            let rs = ResultSet {
                column_names: vec!["a".to_string()],
                columns: vec![crate::ResultColumn::Text(vec![Some(text.to_string())])],
                column_types: vec![SqlType::Array(oid)],
                column_oids: Vec::new(),
            };
            let fields = fields_from_result_set(&rs, Some(&Format::UnifiedBinary));
            assert_eq!(fields[0].format(), FieldFormat::Binary, "oid {oid}");
            let mut buf = BytesMut::new();
            encode_field_from_column(
                &mut buf,
                &rs.columns[0],
                0,
                &fields[0],
                6,
                crate::sql::tz::Zone::utc(),
                crate::sql::tz::IntervalStyle::Postgres,
            );
            // Strip the per-field length prefix.
            let _ = buf.split_to(4);
            buf.to_vec()
        }
        fn hdr(out: &mut Vec<u8>, vals: &[i32]) {
            for v in vals {
                out.extend_from_slice(&v.to_be_bytes());
            }
        }
        // int4[] {1,-2,NULL}
        let mut exp = Vec::new();
        hdr(&mut exp, &[1, 1, 23, 3, 1, 4, 1, 4, -2, -1]);
        assert_eq!(encode(1007, "{1,-2,NULL}"), exp);
        // int4[][] {{1,2},{3,4}}
        let mut exp = Vec::new();
        hdr(&mut exp, &[2, 0, 23, 2, 1, 2, 1]);
        for v in [1, 2, 3, 4] {
            hdr(&mut exp, &[4, v]);
        }
        assert_eq!(encode(1007, "{{1,2},{3,4}}"), exp);
        // Empty int4[]: ndim 0 + element OID only.
        let mut exp = Vec::new();
        hdr(&mut exp, &[0, 0, 23]);
        assert_eq!(encode(1007, "{}"), exp);
        // text[] {"a,b",NULL,c}
        let mut exp = Vec::new();
        hdr(&mut exp, &[1, 1, 25, 3, 1, 3]);
        exp.extend_from_slice(b"a,b");
        hdr(&mut exp, &[-1, 1]);
        exp.push(b'c');
        assert_eq!(encode(1009, "{\"a,b\",NULL,c}"), exp);
        // float8[] {1.5,Infinity}
        let mut exp = Vec::new();
        hdr(&mut exp, &[1, 0, 701, 2, 1, 8]);
        exp.extend_from_slice(&1.5f64.to_be_bytes());
        hdr(&mut exp, &[8]);
        exp.extend_from_slice(&f64::INFINITY.to_be_bytes());
        assert_eq!(encode(1022, "{1.5,Infinity}"), exp);
        // bigint[] (1016)
        let mut exp = Vec::new();
        hdr(&mut exp, &[1, 0, 20, 1, 1, 8]);
        exp.extend_from_slice(&(-5i64).to_be_bytes());
        assert_eq!(encode(1016, "{-5}"), exp);
        // jsonb[] (3807) has no binary encoder here: stays text.
        let rs = ResultSet {
            column_names: vec!["a".to_string()],
            columns: vec![crate::ResultColumn::Text(vec![Some("{}".to_string())])],
            column_types: vec![SqlType::Array(3807)],
            column_oids: Vec::new(),
        };
        let fields = fields_from_result_set(&rs, Some(&Format::UnifiedBinary));
        assert_eq!(fields[0].format(), FieldFormat::Text);
    }

    #[tokio::test]
    async fn row_batch_stream_matches_sequential_and_resumes() {
        // 5000 rows: crosses the 4096 batch boundary and the parallel
        // threshold, with NULLs and edge float/timestamp values mixed in.
        let n = 5000usize;
        let mut ts = Vec::with_capacity(n);
        let mut sym = Vec::with_capacity(n);
        let mut a = Vec::with_capacity(n);
        let mut x = Vec::with_capacity(n);
        for i in 0..n as i64 {
            ts.push(if i % 997 == 0 {
                None
            } else {
                Some(1_767_225_600_000_000_000 + i * 1_000_000 + (i % 1000))
            });
            sym.push(Some(format!("S{:04}", i % 5000)));
            a.push(match i % 5 {
                0 => None,
                1 => Some(f64::INFINITY),
                2 => Some(-0.0),
                3 => Some(f64::NAN),
                _ => Some(i as f64 / 7.0),
            });
            x.push(if i % 991 == 0 { None } else { Some(i * -3) });
        }
        let mk_rs = || ResultSet {
            column_names: ["ts", "sym", "a", "x"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            columns: vec![
                crate::ResultColumn::Timestamp(ts.clone()),
                crate::ResultColumn::Text(sym.clone()),
                crate::ResultColumn::Float(a.clone()),
                crate::ResultColumn::Long(x.clone()),
            ],
            column_types: Vec::new(),
            column_oids: Vec::new(),
        };
        for fmt in [None, Some(Format::UnifiedBinary)] {
            let rs = mk_rs();
            let fields = fields_from_result_set(&rs, fmt.as_ref());
            let expected: Vec<BytesMut> = (0..n)
                .map(|i| {
                    encode_row_stream_item(
                        &rs,
                        i,
                        &fields,
                        6,
                        crate::sql::tz::IntervalStyle::Postgres,
                    )
                    .data
                })
                .collect();
            let mut stream = Box::pin(row_stream(
                rs,
                fields,
                6,
                crate::sql::tz::Zone::utc(),
                crate::sql::tz::IntervalStyle::Postgres,
            ));
            let mut expected_iter = expected.iter().enumerate();
            // Partial fetch (portal suspension): first 7 rows, then resume.
            for _ in 0..7 {
                let (i, exp) = expected_iter.next().expect("expected row");
                let row = stream.next().await.expect("row present").expect("row ok");
                assert_eq!(&row.data, exp, "format={fmt:?} row={i}");
            }
            for (i, exp) in expected_iter {
                let row = stream.next().await.expect("row present").expect("row ok");
                assert_eq!(&row.data, exp, "format={fmt:?} row={i}");
            }
            assert!(stream.next().await.is_none(), "format={fmt:?} stream ends");
        }
        // Empty result: stream is immediately done.
        let rs = ResultSet {
            column_names: vec!["c".to_string()],
            columns: vec![crate::ResultColumn::Long(Vec::new())],
            column_types: Vec::new(),
            column_oids: Vec::new(),
        };
        let fields = fields_from_result_set(&rs, None);
        let mut stream = Box::pin(row_stream(
            rs,
            fields,
            6,
            crate::sql::tz::Zone::utc(),
            crate::sql::tz::IntervalStyle::Postgres,
        ));
        assert!(stream.next().await.is_none());
    }
}
