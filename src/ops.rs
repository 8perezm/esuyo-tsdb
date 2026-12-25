//! Operability surface (see `docs/OPERATIONS.md`):
//!
//! * [`MetricsRegistry`] — lock-free counters (connections, statements
//!   by kind/result, a latency histogram, rows ingested) recorded by
//!   the SQL engine, the `pg` frontend and the gateway. No SQL text
//!   or secrets are ever recorded: statement *kinds* come from a
//!   fixed allow-list derived from the first keyword.
//! * A hand-written HTTP/1.1 responder ([`start_metrics_server`])
//!   serving `/health`, `/ready` and `/metrics` (Prometheus text
//!   format) on an opt-in, loopback-only-by-default listen socket.
//!   Requests are size- and time-bounded; the responder has no
//!   dependencies beyond tokio.
//! * Offline backup/restore of a *stopped* data directory
//!   ([`backup_data_dir`] / [`restore_backup`] /
//!   [`verify_backup`]): a plain tree copy under a
//!   `<dest>/data/` + manifest layout, where the manifest lists
//!   every file with its size and CRC32C. Backup holds the source
//!   data-dir lock and restore holds the target's for the whole
//!   run, so both refuse while a server holds the directory; the
//!   root `.lock` file is never backed up or counted as data.
//!   Restore verifies the whole backup before touching the target
//!   and refuses to overwrite a non-empty target; a failed restore
//!   removes everything it created.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::repl::Role;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors from the operability surface (metrics listener validation,
/// HTTP serving setup, backup/restore).
#[derive(Debug, thiserror::Error)]
pub enum OpsError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid argument: {0}")]
    Invalid(String),
    #[error("backup verification failed: {0}")]
    Corrupt(String),
}

pub type OpsResult<T> = std::result::Result<T, OpsError>;

// Test-only fault injection: fail the fsync of a file copied into a
// backup (ENOSPC simulation), so a test can prove a failed backup is
// never advertised as a valid one. One-shot, thread-local.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static BACKUP_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Arm/disarm the backup-file fsync fault on the calling thread: the
/// next backup file sync fails with a simulated disk-full error and
/// the hook auto-disarms. Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_backup_sync_fault(on: bool) {
    BACKUP_SYNC_FAULT.with(|c| c.set(on));
}

#[cfg(any(test, feature = "fault-inject"))]
fn backup_sync_check() -> OpsResult<()> {
    if BACKUP_SYNC_FAULT.with(|c| c.replace(false)) {
        return Err(OpsError::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected backup file sync failure (simulated ENOSPC)",
        )));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn backup_sync_check() -> OpsResult<()> {
    Ok(())
}

fn invalid(msg: impl Into<String>) -> OpsError {
    OpsError::Invalid(msg.into())
}

fn corrupt(msg: impl Into<String>) -> OpsError {
    OpsError::Corrupt(msg.into())
}

// ---------------------------------------------------------------------------
// Statement kinds
// ---------------------------------------------------------------------------

/// Coarse statement classification for metrics. Only the first
/// keyword of the statement is examined, and only against this fixed
/// allow-list — SQL text is never retained or emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind {
    Select,
    Insert,
    Create,
    Drop,
    Update,
    Delete,
    Copy,
    Show,
    Set,
    Reset,
    Begin,
    Commit,
    Rollback,
    Explain,
    With,
    Alter,
    Truncate,
    Other,
    Empty,
}

pub const STATEMENT_KIND_COUNT: usize = 19;

impl StatementKind {
    /// Whether statements of this kind mutate stored data (used to
    /// enforce the engine write ban after an unrecoverable COPY
    /// commit rollback failure; reads stay available).
    pub fn is_write(self) -> bool {
        matches!(
            self,
            StatementKind::Insert
                | StatementKind::Create
                | StatementKind::Drop
                | StatementKind::Update
                | StatementKind::Delete
                | StatementKind::Copy
                | StatementKind::Alter
                | StatementKind::Truncate
                | StatementKind::With
        )
    }

    pub const ALL: [StatementKind; STATEMENT_KIND_COUNT] = [
        StatementKind::Select,
        StatementKind::Insert,
        StatementKind::Create,
        StatementKind::Drop,
        StatementKind::Update,
        StatementKind::Delete,
        StatementKind::Copy,
        StatementKind::Show,
        StatementKind::Set,
        StatementKind::Reset,
        StatementKind::Begin,
        StatementKind::Commit,
        StatementKind::Rollback,
        StatementKind::Explain,
        StatementKind::With,
        StatementKind::Alter,
        StatementKind::Truncate,
        StatementKind::Other,
        StatementKind::Empty,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            StatementKind::Select => "select",
            StatementKind::Insert => "insert",
            StatementKind::Create => "create",
            StatementKind::Drop => "drop",
            StatementKind::Update => "update",
            StatementKind::Delete => "delete",
            StatementKind::Copy => "copy",
            StatementKind::Show => "show",
            StatementKind::Set => "set",
            StatementKind::Reset => "reset",
            StatementKind::Begin => "begin",
            StatementKind::Commit => "commit",
            StatementKind::Rollback => "rollback",
            StatementKind::Explain => "explain",
            StatementKind::With => "with",
            StatementKind::Alter => "alter",
            StatementKind::Truncate => "truncate",
            StatementKind::Other => "other",
            StatementKind::Empty => "empty",
        }
    }

    pub fn index(&self) -> usize {
        *self as usize
    }

    /// Classify by the first keyword after leading whitespace and
    /// `--`/`/* */` comments. Anything unrecognised is `Other`.
    pub fn from_sql(sql: &str) -> StatementKind {
        let rest = strip_leading_comments(sql);
        let mut end = 0usize;
        for (i, ch) in rest.char_indices() {
            if ch.is_ascii_alphabetic() || ch == '_' {
                end = i + ch.len_utf8();
            } else {
                break;
            }
        }
        if end == 0 {
            // Nothing keyword-like. Whitespace-/comment-only input is
            // `Empty`; punctuation-led input is `Other`.
            return if rest.trim().is_empty() {
                StatementKind::Empty
            } else {
                StatementKind::Other
            };
        }
        match rest[..end].to_ascii_uppercase().as_str() {
            "SELECT" | "TABLE" | "VALUES" => StatementKind::Select,
            "INSERT" | "REPLACE" => StatementKind::Insert,
            "CREATE" => StatementKind::Create,
            "DROP" => StatementKind::Drop,
            "UPDATE" => StatementKind::Update,
            "DELETE" => StatementKind::Delete,
            "COPY" => StatementKind::Copy,
            "SHOW" => StatementKind::Show,
            "SET" => StatementKind::Set,
            "RESET" => StatementKind::Reset,
            "BEGIN" | "START" => StatementKind::Begin,
            "COMMIT" | "END" => StatementKind::Commit,
            "ROLLBACK" => StatementKind::Rollback,
            "EXPLAIN" => StatementKind::Explain,
            "WITH" => StatementKind::With,
            "ALTER" => StatementKind::Alter,
            "TRUNCATE" => StatementKind::Truncate,
            _ => StatementKind::Other,
        }
    }
}

/// Strip leading whitespace, `--` line comments and (nested) `/* */`
/// block comments.
pub fn strip_leading_comments(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(pos) => &rest[(pos + 1).min(rest.len())..],
                None => "",
            };
        } else if let Some(rest) = trimmed.strip_prefix("/*") {
            // Nested block comment: scan from after the opening `/*`.
            let bytes = rest.as_bytes();
            let mut depth = 1usize;
            let mut end = rest.len();
            let mut i = 0usize;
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
            sql = &rest[end.min(rest.len())..];
        } else {
            return trimmed;
        }
    }
}

// ---------------------------------------------------------------------------
// Metrics registry
// ---------------------------------------------------------------------------

/// Prometheus-style histogram bucket upper bounds, in seconds.
pub const LATENCY_BUCKETS_SECS: [f64; 12] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Lock-free metrics counters. One registry lives on each [`crate::Engine`]
/// (recorded by the statement execution paths) and one on the gateway
/// cluster state.
#[derive(Debug, Default)]
pub struct MetricsRegistry {
    connections_current: AtomicI64,
    connections_total: AtomicU64,
    statements_ok: [AtomicU64; STATEMENT_KIND_COUNT],
    statements_err: [AtomicU64; STATEMENT_KIND_COUNT],
    latency_buckets: [AtomicU64; LATENCY_BUCKETS_SECS.len()],
    latency_sum_nanos: AtomicU64,
    latency_count: AtomicU64,
    rows_ingested: AtomicU64,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one completed statement. `rows_ingested_delta` is the
    /// number of rows the statement inserted (0 for reads/DDL/errors
    /// by convention of the callers).
    pub fn record_statement(
        &self,
        kind: StatementKind,
        is_error: bool,
        duration: Duration,
        rows_ingested_delta: u64,
    ) {
        let idx = kind.index();
        if is_error {
            self.statements_err[idx].fetch_add(1, Ordering::Relaxed);
        } else {
            self.statements_ok[idx].fetch_add(1, Ordering::Relaxed);
        }
        let secs = duration.as_secs_f64();
        for (i, bound) in LATENCY_BUCKETS_SECS.iter().enumerate() {
            if secs <= *bound {
                self.latency_buckets[i].fetch_add(1, Ordering::Relaxed);
                break;
            }
        }
        self.latency_sum_nanos
            .fetch_add(duration.as_nanos() as u64, Ordering::Relaxed);
        self.latency_count.fetch_add(1, Ordering::Relaxed);
        if rows_ingested_delta > 0 {
            self.rows_ingested
                .fetch_add(rows_ingested_delta, Ordering::Relaxed);
        }
    }

    /// Record one completed statement classified from raw SQL text
    /// (see [`StatementKind::from_sql`]).
    pub fn record_sql(
        &self,
        sql: &str,
        is_error: bool,
        duration: Duration,
        rows_ingested_delta: u64,
    ) {
        self.record_statement(
            StatementKind::from_sql(sql),
            is_error,
            duration,
            rows_ingested_delta,
        );
    }

    /// Open a connection accounting guard: bumps the current/total
    /// connection counters now and the current counter down on drop.
    pub fn connection_guard(self: &Arc<Self>) -> ConnectionGuard {
        self.connections_current.fetch_add(1, Ordering::Relaxed);
        self.connections_total.fetch_add(1, Ordering::Relaxed);
        ConnectionGuard(Arc::clone(self))
    }

    pub fn connections_current(&self) -> i64 {
        self.connections_current.load(Ordering::Relaxed)
    }

    pub fn connections_total(&self) -> u64 {
        self.connections_total.load(Ordering::Relaxed)
    }

    pub fn rows_ingested(&self) -> u64 {
        self.rows_ingested.load(Ordering::Relaxed)
    }

    /// Consistent-enough snapshot of every counter (each counter is
    /// read atomically; the set is not transactional).
    pub fn snapshot(&self) -> RegistrySnapshot {
        let mut ok = [0u64; STATEMENT_KIND_COUNT];
        let mut err = [0u64; STATEMENT_KIND_COUNT];
        for i in 0..STATEMENT_KIND_COUNT {
            ok[i] = self.statements_ok[i].load(Ordering::Relaxed);
            err[i] = self.statements_err[i].load(Ordering::Relaxed);
        }
        let mut buckets = [0u64; LATENCY_BUCKETS_SECS.len()];
        for (bucket, counter) in buckets.iter_mut().zip(&self.latency_buckets) {
            *bucket = counter.load(Ordering::Relaxed);
        }
        RegistrySnapshot {
            connections_current: self.connections_current(),
            connections_total: self.connections_total(),
            statements_ok: ok,
            statements_err: err,
            latency_buckets: buckets,
            latency_sum_secs: self.latency_sum_nanos.load(Ordering::Relaxed) as f64 / 1e9,
            latency_count: self.latency_count.load(Ordering::Relaxed),
            rows_ingested: self.rows_ingested(),
        }
    }
}

/// RAII connection counter; see [`MetricsRegistry::connection_guard`].
#[derive(Debug)]
pub struct ConnectionGuard(Arc<MetricsRegistry>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.connections_current.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RegistrySnapshot {
    pub connections_current: i64,
    pub connections_total: u64,
    pub statements_ok: [u64; STATEMENT_KIND_COUNT],
    pub statements_err: [u64; STATEMENT_KIND_COUNT],
    /// Non-cumulative per-bucket counts (bucket `i` holds durations
    /// `<= LATENCY_BUCKETS_SECS[i]` greater than any smaller bound).
    pub latency_buckets: [u64; LATENCY_BUCKETS_SECS.len()],
    pub latency_sum_secs: f64,
    pub latency_count: u64,
    pub rows_ingested: u64,
}

impl RegistrySnapshot {
    pub fn statement(&self, kind: StatementKind) -> (u64, u64) {
        let i = kind.index();
        (self.statements_ok[i], self.statements_err[i])
    }
}

// ---------------------------------------------------------------------------
// Snapshot + Prometheus rendering
// ---------------------------------------------------------------------------

/// Per-node gateway metrics (addresses are deliberately not exposed;
/// nodes are labelled by index).
#[derive(Debug, Clone, Default)]
pub struct GatewayNodeSnapshot {
    pub idx: usize,
    pub role: Option<String>,
    pub healthy: bool,
    pub term: u64,
    pub applied_seq: u64,
    pub lag_records: u64,
    pub lag_ms: u64,
    pub reads: u64,
    pub writes: u64,
    pub in_flight: i64,
}

/// One scrape's worth of every gauge/counter the HTTP responder
/// renders. Built by [`engine_snapshot`] (server) or
/// [`gateway_snapshot`] (gateway, `server` feature).
#[derive(Debug, Clone, Default)]
pub struct MetricsSnapshot {
    pub stats: RegistrySnapshot,
    /// `/health` input: the data directory accepts writes (always
    /// true for in-memory engines and the gateway).
    pub health_writable: bool,
    /// `/ready` input: accepting queries (see [`readiness`]).
    pub ready: bool,
    pub role: Option<String>,
    /// Logical WAL bytes (the number retention enforces).
    pub wal_bytes: Option<u64>,
    /// Failed segment preallocations since process start; >0 means the
    /// fdatasync fast path is degraded to grow-on-write + fsync.
    pub wal_prealloc_warnings: Option<u64>,
    pub partitions: Option<u64>,
    pub sealed_partitions: Option<u64>,
    pub tables: Option<u64>,
    pub applied_seq: Option<u64>,
    pub last_write_seq: Option<u64>,
    pub term: Option<u64>,
    pub lag_records: Option<u64>,
    pub raft_state: Option<String>,
    pub raft_leader_id: Option<u64>,
    pub raft_is_leader: bool,
    pub raft_commit_index: Option<u64>,
    pub raft_last_log_index: Option<u64>,
    pub raft_elections: Option<u64>,
    /// Gateway-only fields.
    pub gateway_nodes: Option<u64>,
    pub gateway_healthy_nodes: Option<u64>,
    pub gateway_leader_known: Option<bool>,
    pub gateway_node: Vec<GatewayNodeSnapshot>,
}

/// Reduce an arbitrary label value to a safe Prometheus label value:
/// `[a-z0-9_-]`, everything else becomes `_`. Empty becomes
/// `"unknown"`. (Role/state strings are allow-listed further by
/// their producers; this is defence in depth so no scrape can ever
/// inject a newline or quote into the exposition.)
pub fn sanitize_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "unknown".to_string()
    } else {
        out
    }
}

fn render_gauge(out: &mut String, name: &str, labels: &str, value: f64) {
    out.push_str(&format!("{name}{labels} {value}\n"));
}

/// Render a snapshot in Prometheus text exposition format
/// (version 0.0.4). Only allow-listed label values appear, and no
/// SQL text, credentials or addresses are ever emitted.
pub fn render_prometheus(snap: &MetricsSnapshot) -> String {
    let mut out = String::with_capacity(4096);
    let help = |name: &str, ty: &str, text: &str, out: &mut String| {
        out.push_str(&format!("# HELP {name} {text}\n"));
        out.push_str(&format!("# TYPE {name} {ty}\n"));
    };

    out.push_str("# HELP esuyo_up Process is up.\n# TYPE esuyo_up gauge\nesuyo_up 1\n");

    help(
        "esuyo_ready",
        "gauge",
        "Whether the process accepts queries.",
        &mut out,
    );
    render_gauge(
        &mut out,
        "esuyo_ready",
        "",
        if snap.ready { 1.0 } else { 0.0 },
    );

    help(
        "esuyo_data_dir_writable",
        "gauge",
        "Whether the data directory is writable (1) or not (0); always 1 for in-memory engines and the gateway.",
        &mut out,
    );
    render_gauge(
        &mut out,
        "esuyo_data_dir_writable",
        "",
        if snap.health_writable { 1.0 } else { 0.0 },
    );

    help(
        "esuyo_connections_current",
        "gauge",
        "Currently open client connections.",
        &mut out,
    );
    render_gauge(
        &mut out,
        "esuyo_connections_current",
        "",
        snap.stats.connections_current.max(0) as f64,
    );
    help(
        "esuyo_connections_total",
        "counter",
        "Total client connections accepted.",
        &mut out,
    );
    render_gauge(
        &mut out,
        "esuyo_connections_total",
        "",
        snap.stats.connections_total as f64,
    );

    help(
        "esuyo_statements_total",
        "counter",
        "Statements executed, by kind (first keyword) and result.",
        &mut out,
    );
    for kind in StatementKind::ALL {
        let (ok, err) = snap.stats.statement(kind);
        render_gauge(
            &mut out,
            "esuyo_statements_total",
            &format!("{{kind=\"{}\",result=\"success\"}}", kind.as_str()),
            ok as f64,
        );
        render_gauge(
            &mut out,
            "esuyo_statements_total",
            &format!("{{kind=\"{}\",result=\"error\"}}", kind.as_str()),
            err as f64,
        );
    }

    help(
        "esuyo_statement_latency_seconds",
        "histogram",
        "Statement execution latency in seconds (all kinds combined).",
        &mut out,
    );
    let mut cumulative: u64 = 0;
    for (i, bound) in LATENCY_BUCKETS_SECS.iter().enumerate() {
        cumulative += snap.stats.latency_buckets[i];
        render_gauge(
            &mut out,
            "esuyo_statement_latency_seconds_bucket",
            &format!("{{le=\"{bound}\"}}"),
            cumulative as f64,
        );
    }
    render_gauge(
        &mut out,
        "esuyo_statement_latency_seconds_bucket",
        "{le=\"+Inf\"}",
        snap.stats.latency_count as f64,
    );
    render_gauge(
        &mut out,
        "esuyo_statement_latency_seconds_sum",
        "",
        snap.stats.latency_sum_secs,
    );
    render_gauge(
        &mut out,
        "esuyo_statement_latency_seconds_count",
        "",
        snap.stats.latency_count as f64,
    );

    help(
        "esuyo_rows_ingested_total",
        "counter",
        "Rows inserted by INSERT and COPY FROM statements.",
        &mut out,
    );
    render_gauge(
        &mut out,
        "esuyo_rows_ingested_total",
        "",
        snap.stats.rows_ingested as f64,
    );

    if let Some(role) = &snap.role {
        help(
            "esuyo_role",
            "gauge",
            "Current node role (1 for the active series).",
            &mut out,
        );
        render_gauge(
            &mut out,
            "esuyo_role",
            &format!("{{role=\"{}\"}}", sanitize_label(role)),
            1.0,
        );
    }
    if let Some(v) = snap.wal_bytes {
        help(
            "esuyo_wal_bytes",
            "gauge",
            "Logical WAL bytes (retention basis; the active segment may be physically pre-sized).",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_wal_bytes", "", v as f64);
    }
    if let Some(v) = snap.wal_prealloc_warnings {
        help(
            "esuyo_wal_prealloc_warnings",
            "counter",
            "Failed WAL segment preallocations; fast path degraded to grow-on-write + fsync.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_wal_prealloc_warnings", "", v as f64);
    }
    if let Some(v) = snap.partitions {
        help(
            "esuyo_partitions_total",
            "gauge",
            "Partitions holding at least one row (empty epoch placeholders excluded).",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_partitions_total", "", v as f64);
    }
    if let Some(v) = snap.sealed_partitions {
        help(
            "esuyo_sealed_partitions_total",
            "gauge",
            "Partitions holding at least one row that are sealed with a .closed marker.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_sealed_partitions_total", "", v as f64);
    }
    if let Some(v) = snap.tables {
        help(
            "esuyo_tables_total",
            "gauge",
            "Distinct tables with at least one partition.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_tables_total", "", v as f64);
    }
    if let Some(v) = snap.applied_seq {
        help(
            "esuyo_replication_applied_seq",
            "gauge",
            "Highest applied replication seq.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_replication_applied_seq", "", v as f64);
    }
    if let Some(v) = snap.last_write_seq {
        help(
            "esuyo_replication_last_write_seq",
            "gauge",
            "Highest written replication seq.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_replication_last_write_seq", "", v as f64);
    }
    if let Some(v) = snap.term {
        help(
            "esuyo_replication_term",
            "gauge",
            "Current replication term.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_replication_term", "", v as f64);
    }
    if let Some(v) = snap.lag_records {
        help(
            "esuyo_replication_lag_records",
            "gauge",
            "Replication lag in records.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_replication_lag_records", "", v as f64);
    }

    if let Some(state) = &snap.raft_state {
        help(
            "esuyo_raft_state",
            "gauge",
            "Current Raft server state (1 for the active series).",
            &mut out,
        );
        render_gauge(
            &mut out,
            "esuyo_raft_state",
            &format!("{{state=\"{}\"}}", sanitize_label(state)),
            1.0,
        );
        help(
            "esuyo_raft_is_leader",
            "gauge",
            "Whether this node is the Raft leader.",
            &mut out,
        );
        render_gauge(
            &mut out,
            "esuyo_raft_is_leader",
            "",
            if snap.raft_is_leader { 1.0 } else { 0.0 },
        );
        help(
            "esuyo_raft_leader_id",
            "gauge",
            "Numeric id of the current Raft leader (0 when none is known).",
            &mut out,
        );
        render_gauge(
            &mut out,
            "esuyo_raft_leader_id",
            "",
            snap.raft_leader_id.unwrap_or(0) as f64,
        );
    }
    if let Some(v) = snap.raft_commit_index {
        help(
            "esuyo_raft_commit_index",
            "gauge",
            "Raft commit index (in WAL-seq space).",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_raft_commit_index", "", v as f64);
    }
    if let Some(v) = snap.raft_last_log_index {
        help(
            "esuyo_raft_last_log_index",
            "gauge",
            "Raft last log index (in WAL-seq space).",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_raft_last_log_index", "", v as f64);
    }
    if let Some(v) = snap.raft_elections {
        help(
            "esuyo_raft_elections_total",
            "gauge",
            "Elections observed by this node.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_raft_elections_total", "", v as f64);
    }

    if let Some(v) = snap.gateway_nodes {
        help(
            "esuyo_gateway_nodes_total",
            "gauge",
            "Configured gateway cluster nodes.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_gateway_nodes_total", "", v as f64);
    }
    if let Some(v) = snap.gateway_healthy_nodes {
        help(
            "esuyo_gateway_healthy_nodes_total",
            "gauge",
            "Gateway cluster nodes currently healthy.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_gateway_healthy_nodes_total", "", v as f64);
    }
    if let Some(v) = snap.gateway_leader_known {
        help(
            "esuyo_gateway_leader_known",
            "gauge",
            "Whether the gateway knows a leader (or standalone fallback).",
            &mut out,
        );
        render_gauge(
            &mut out,
            "esuyo_gateway_leader_known",
            "",
            if v { 1.0 } else { 0.0 },
        );
    }
    if !snap.gateway_node.is_empty() {
        help(
            "esuyo_gateway_node_healthy",
            "gauge",
            "Per-node gateway health (1 healthy, 0 not).",
            &mut out,
        );
        help(
            "esuyo_gateway_node_lag_records",
            "gauge",
            "Per-node replication lag in records.",
            &mut out,
        );
        help(
            "esuyo_gateway_node_lag_ms",
            "gauge",
            "Per-node observed lag in milliseconds.",
            &mut out,
        );
        help(
            "esuyo_gateway_node_term",
            "gauge",
            "Per-node replication term.",
            &mut out,
        );
        help(
            "esuyo_gateway_node_applied_seq",
            "gauge",
            "Per-node applied seq.",
            &mut out,
        );
        help(
            "esuyo_gateway_node_reads_total",
            "counter",
            "Reads routed to the node by the gateway.",
            &mut out,
        );
        help(
            "esuyo_gateway_node_writes_total",
            "counter",
            "Writes routed to the node by the gateway.",
            &mut out,
        );
        help(
            "esuyo_gateway_node_in_flight",
            "gauge",
            "Batches currently executing on the node.",
            &mut out,
        );
        for n in &snap.gateway_node {
            let labels = format!(
                "{{node=\"{}\",role=\"{}\"}}",
                n.idx,
                sanitize_label(n.role.as_deref().unwrap_or("unknown"))
            );
            render_gauge(
                &mut out,
                "esuyo_gateway_node_healthy",
                &labels,
                if n.healthy { 1.0 } else { 0.0 },
            );
            render_gauge(
                &mut out,
                "esuyo_gateway_node_lag_records",
                &labels,
                n.lag_records as f64,
            );
            render_gauge(
                &mut out,
                "esuyo_gateway_node_lag_ms",
                &labels,
                n.lag_ms as f64,
            );
            render_gauge(&mut out, "esuyo_gateway_node_term", &labels, n.term as f64);
            render_gauge(
                &mut out,
                "esuyo_gateway_node_applied_seq",
                &labels,
                n.applied_seq as f64,
            );
            render_gauge(
                &mut out,
                "esuyo_gateway_node_reads_total",
                &labels,
                n.reads as f64,
            );
            render_gauge(
                &mut out,
                "esuyo_gateway_node_writes_total",
                &labels,
                n.writes as f64,
            );
            render_gauge(
                &mut out,
                "esuyo_gateway_node_in_flight",
                &labels,
                n.in_flight.max(0) as f64,
            );
        }
    }

    out
}

// ---------------------------------------------------------------------------
// Readiness / health inputs (pure, unit-testable)
// ---------------------------------------------------------------------------

/// Server readiness: accepting queries.
///
/// * standalone / manual leader / manual replica: ready (a replica
///   accepts reads and applies the log);
/// * fenced: never ready;
/// * Raft: ready only as leader or follower with no recorded
///   failure — candidate/learner/shutdown/unknown states (an
///   election is in flight or no leader is known) are not ready.
pub fn readiness(role: Option<Role>, is_raft: bool, raft_state: &str, raft_failed: bool) -> bool {
    if matches!(role, Some(Role::Fenced)) {
        return false;
    }
    if is_raft {
        if raft_failed {
            return false;
        }
        return matches!(raft_state, "leader" | "follower");
    }
    true
}

/// Gateway readiness: a leader (or standalone fallback) is known.
pub fn gateway_readiness(leader_known: bool) -> bool {
    leader_known
}

static HEALTH_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Probe that `dir` is writable by creating and removing a scratch
/// file. Used by `/health`; failures (read-only fs, missing dir)
/// report `false` rather than erroring.
pub fn data_dir_writable(dir: &Path) -> bool {
    let n = HEALTH_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let probe = dir.join(format!(
        ".esuyo-health-{}-{nanos:x}-{n}",
        std::process::id()
    ));
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
    {
        Ok(f) => {
            drop(f);
            let _ = fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    }
}

/// Count `(tables, partitions, sealed partitions)` under a data
/// root. A partition is a `<YYYY.MM.DD>/<table>` directory holding a
/// `.schema` file and at least one row; sealed ones also hold
/// `.closed`. The empty epoch partition materialised at CREATE keeps
/// the table discoverable but contributes no partition to these
/// user-facing counts (the table itself is still counted in `tables`).
pub fn count_partitions(root: &Path) -> (u64, u64, u64) {
    let mut tables = BTreeSet::new();
    let mut partitions = 0u64;
    let mut sealed = 0u64;
    let Ok(date_dirs) = fs::read_dir(root) else {
        return (0, 0, 0);
    };
    for date_entry in date_dirs.flatten() {
        let date_path = date_entry.path();
        if !date_path.is_dir() {
            continue;
        }
        let Some(date_name) = date_path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if crate::types::Date::parse(date_name).is_err() {
            continue;
        }
        let Ok(tables_in_date) = fs::read_dir(&date_path) else {
            continue;
        };
        for entry in tables_in_date.flatten() {
            let p = entry.path();
            if !p.is_dir() || !p.join(".schema").is_file() {
                continue;
            }
            if let Ok(name) = entry.file_name().into_string() {
                tables.insert(name);
            }
            if !crate::partition::partition_dir_has_rows(&p) {
                continue;
            }
            partitions += 1;
            if p.join(".closed").exists() {
                sealed += 1;
            }
        }
    }
    (tables.len() as u64, partitions, sealed)
}

/// Total physical bytes of `*.seg` WAL segment files directly inside
/// `dir` (0 when the directory does not exist yet). With preallocation
/// the active segment can idle at `segment_bytes` (64 MiB by default)
/// per node; live replication engines report `Wal::logical_bytes()`
/// instead so the metric and retention use the same number.
pub fn wal_bytes_in(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().map(|e| e == "seg").unwrap_or(false) {
            if let Ok(m) = fs::metadata(&p) {
                total += m.len();
            }
        }
    }
    total
}

/// Build a [`MetricsSnapshot`] from a live engine. Filesystem scans
/// (partitions, WAL bytes, writability probe) run on every call, so
/// this is meant for scrape-time use at operability-endpoint rates,
/// not hot paths.
pub fn engine_snapshot(engine: &crate::Engine) -> MetricsSnapshot {
    let mut snap = MetricsSnapshot {
        stats: engine.metrics_registry().snapshot(),
        ..MetricsSnapshot::default()
    };
    let root = engine.root().map(Path::to_path_buf);
    snap.health_writable = match &root {
        Some(r) => data_dir_writable(r),
        None => true, // in-memory engine: nothing to write
    };
    if let Some(r) = &root {
        let (tables, partitions, sealed) = count_partitions(r);
        snap.tables = Some(tables);
        snap.partitions = Some(partitions);
        snap.sealed_partitions = Some(sealed);
    } else {
        snap.partitions = Some(0);
        snap.sealed_partitions = Some(0);
        snap.tables = Some(0);
    }

    match engine.replication() {
        Some(state) => {
            let role = state.role();
            let is_raft = state.is_raft_mode();
            let applied = state.applied_seq();
            let last_write = state.last_write_seq();
            snap.role = Some(role.as_str().to_string());
            snap.applied_seq = Some(applied);
            snap.last_write_seq = Some(last_write);
            snap.term = Some(state.term());
            // F7: report the same logical number retention enforces.
            // A pre-sized active segment can hold up to `segment_bytes`
            // of idle zero bytes per node; that is a physical-side
            // detail, not a record-count/retention quantity.
            snap.wal_bytes = Some(
                state
                    .wal()
                    .map(|w| w.logical_bytes())
                    .unwrap_or_else(|| wal_bytes_in(&state.wal_dir())),
            );
            snap.wal_prealloc_warnings = Some(crate::repl::log::prealloc_warn_count());

            let rows: BTreeMap<String, String> = state.status_rows().into_iter().collect();
            let wal_last: u64 = rows
                .get("wal_last_seq")
                .and_then(|v| v.parse().ok())
                .unwrap_or(applied);

            let info = state.raft_info();
            if is_raft || !info.raft_state.is_empty() {
                snap.raft_state = Some(if info.raft_state.is_empty() {
                    "unknown".to_string()
                } else {
                    info.raft_state.clone()
                });
                snap.raft_leader_id = info.leader_id;
                snap.raft_commit_index = Some(info.commit_index);
                snap.raft_last_log_index = Some(info.last_log_index);
                snap.raft_elections = Some(info.elections);
                let self_id: Option<u64> = state.node_id().trim().parse().ok();
                snap.raft_is_leader =
                    info.raft_state == "leader" || (self_id.is_some() && info.leader_id == self_id);
                // Lag against what this node has applied; before any
                // apply, fall back to uncommitted log depth.
                let raft_lag = if applied > 0 {
                    info.last_log_index.saturating_sub(applied)
                } else {
                    info.last_log_index.saturating_sub(info.commit_index)
                };
                snap.lag_records = Some(raft_lag);
                snap.ready = readiness(Some(role), true, &info.raft_state, info.failed.is_some());
            } else {
                snap.lag_records = Some(match role {
                    Role::Leader => match state.min_replica_acked() {
                        Some(min_acked) => last_write.saturating_sub(min_acked),
                        None => 0,
                    },
                    _ => wal_last
                        .saturating_sub(applied)
                        .max(last_write.saturating_sub(applied)),
                });
                snap.ready = readiness(Some(role), false, "", false);
            }
        }
        None => {
            snap.role = Some("standalone".to_string());
            snap.ready = true;
            if let Some(r) = &root {
                snap.wal_bytes = Some(wal_bytes_in(&r.join("wal")));
            }
        }
    }
    snap
}

/// Build a [`MetricsSnapshot`] from a gateway cluster snapshot. The
/// gateway has no data directory or WAL; lag/term/applied fields
/// mirror the current leader's (or the maximum lag across nodes).
#[cfg(feature = "server")]
pub fn gateway_snapshot(
    infos: &[crate::gateway::NodeInfo],
    registry: &MetricsRegistry,
) -> MetricsSnapshot {
    let leader = crate::gateway::ClusterState::leader_from(infos);
    let healthy = infos.iter().filter(|i| i.healthy).count() as u64;
    let mut snap = MetricsSnapshot {
        stats: registry.snapshot(),
        health_writable: true,
        ready: gateway_readiness(leader.is_some()),
        gateway_nodes: Some(infos.len() as u64),
        gateway_healthy_nodes: Some(healthy),
        gateway_leader_known: Some(leader.is_some()),
        lag_records: Some(infos.iter().map(|i| i.lag_records).max().unwrap_or(0)),
        gateway_node: infos
            .iter()
            .map(|i| GatewayNodeSnapshot {
                idx: i.idx,
                role: i.role.map(|r| r.as_str().to_string()),
                healthy: i.healthy,
                term: i.term,
                applied_seq: i.applied_seq,
                lag_records: i.lag_records,
                lag_ms: i.lag_ms,
                reads: i.reads,
                writes: i.writes,
                in_flight: i.in_flight,
            })
            .collect(),
        ..MetricsSnapshot::default()
    };
    if let Some(l) = leader.and_then(|idx| infos.iter().find(|i| i.idx == idx)) {
        snap.applied_seq = Some(l.applied_seq);
        snap.last_write_seq = Some(l.last_seq);
        snap.term = Some(l.term);
        snap.role = l.role.map(|r| r.as_str().to_string());
    }
    snap
}

// ---------------------------------------------------------------------------
// HTTP responder (server feature; hand-written HTTP/1.1, tokio)
// ---------------------------------------------------------------------------

/// Maximum accepted request-head size in bytes.
pub const MAX_REQUEST_BYTES: usize = 8192;
/// Concurrent HTTP connections served; extra ones are dropped.
pub const MAX_CONCURRENT_REQUESTS: usize = 32;
/// Budget for reading one request head.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
/// Budget for writing one response.
pub const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Validate a `--metrics-listen` address: loopback is always fine;
/// anything else requires the operator's explicit opt-in flag.
pub fn validate_metrics_addr(addr: SocketAddr, allow_non_loopback: bool) -> OpsResult<()> {
    if addr.ip().is_loopback() || allow_non_loopback {
        Ok(())
    } else {
        Err(invalid(format!(
            "metrics listen address {addr} is not loopback; refusing to bind without --metrics-allow-non-loopback"
        )))
    }
}

/// Parse the request line out of a request head. Returns
/// `(method, target)` in their original case.
pub fn parse_request_head(head: &[u8]) -> Option<(String, String)> {
    let text = std::str::from_utf8(head).ok()?;
    let line = text.lines().next()?;
    let mut parts = line.split_whitespace();
    let method = parts.next()?;
    let target = parts.next()?;
    // Require an HTTP version token so random bytes are refused.
    let version = parts.next()?;
    if !version.starts_with("HTTP/") {
        return None;
    }
    Some((method.to_string(), target.to_string()))
}

#[cfg(feature = "server")]
pub type SnapshotProvider = Arc<dyn Fn() -> MetricsSnapshot + Send + Sync>;

#[cfg(feature = "server")]
pub struct MetricsServerHandle {
    addr: SocketAddr,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

#[cfg(feature = "server")]
impl MetricsServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

/// Start the operability HTTP server. `provider` is called once per
/// request to build the snapshot (it runs on the async runtime; the
/// engine snapshot does small filesystem scans).
#[cfg(feature = "server")]
pub async fn start_metrics_server(
    addr: SocketAddr,
    allow_non_loopback: bool,
    provider: SnapshotProvider,
) -> OpsResult<MetricsServerHandle> {
    validate_metrics_addr(addr, allow_non_loopback)?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        // Bound concurrent scrapes: each one is time-limited, but
        // nothing else limits how many a client can open at once.
        let permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_REQUESTS));
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let (stream, _peer) = match accepted {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                        continue; // at capacity: drop the connection
                    };
                    let provider = Arc::clone(&provider);
                    tokio::spawn(async move {
                        let _permit = permit;
                        handle_metrics_connection(stream, provider).await;
                    });
                }
            }
        }
    });
    Ok(MetricsServerHandle {
        addr: bound,
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
    })
}

#[cfg(feature = "server")]
async fn handle_metrics_connection(mut stream: tokio::net::TcpStream, provider: SnapshotProvider) {
    use tokio::io::AsyncReadExt;

    // Read the request head, bounded in size and time. Application
    // bodies are never read: operability GETs have none, and any
    // bytes after the head are ignored.
    let read = async {
        let mut buf: Vec<u8> = Vec::with_capacity(1024);
        let mut chunk = [0u8; 1024];
        loop {
            if buf.len() > MAX_REQUEST_BYTES {
                return None;
            }
            match stream.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if memmem(&buf, b"\r\n\r\n") || memmem(&buf, b"\n\n") {
                        break;
                    }
                    if buf.len() > MAX_REQUEST_BYTES {
                        return None;
                    }
                }
                Err(_) => return None,
            }
        }
        if buf.is_empty() {
            None
        } else {
            Some(buf)
        }
    };
    let head = match tokio::time::timeout(REQUEST_TIMEOUT, read).await {
        Ok(Some(h)) => h,
        // Oversized or unreadable head: refuse without details.
        Ok(None) => {
            let _ = write_response(
                &mut stream,
                431,
                "Request Header Fields Too Large",
                "request too large\n",
                false,
                "text/plain; charset=utf-8",
            )
            .await;
            return;
        }
        Err(_) => return, // timeout: drop silently
    };
    let Some((method, target)) = parse_request_head(&head) else {
        let _ = write_response(
            &mut stream,
            400,
            "Bad Request",
            "bad request\n",
            false,
            "text/plain; charset=utf-8",
        )
        .await;
        return;
    };
    let is_head = method == "HEAD";
    if method != "GET" && !is_head {
        let _ = write_response(
            &mut stream,
            405,
            "Method Not Allowed",
            "method not allowed\n",
            false,
            "text/plain; charset=utf-8",
        )
        .await;
        return;
    }
    let path = target.split('?').next().unwrap_or("");
    let (code, reason, body, content_type): (u16, &str, String, &str) = match path {
        "/health" => {
            let snap = provider();
            if snap.health_writable {
                (200, "OK", "ok\n".to_string(), "text/plain; charset=utf-8")
            } else {
                (
                    503,
                    "Service Unavailable",
                    "unhealthy: data directory not writable\n".to_string(),
                    "text/plain; charset=utf-8",
                )
            }
        }
        "/ready" => {
            let snap = provider();
            if snap.ready {
                (
                    200,
                    "OK",
                    "ready\n".to_string(),
                    "text/plain; charset=utf-8",
                )
            } else {
                (
                    503,
                    "Service Unavailable",
                    "not ready\n".to_string(),
                    "text/plain; charset=utf-8",
                )
            }
        }
        "/metrics" => {
            let snap = provider();
            (
                200,
                "OK",
                render_prometheus(&snap),
                "text/plain; version=0.0.4; charset=utf-8",
            )
        }
        _ => (
            404,
            "Not Found",
            "not found\n".to_string(),
            "text/plain; charset=utf-8",
        ),
    };
    let _ = write_response(&mut stream, code, reason, &body, is_head, content_type).await;
}

#[cfg(feature = "server")]
async fn write_response(
    stream: &mut tokio::net::TcpStream,
    code: u16,
    reason: &str,
    body: &str,
    head_only: bool,
    content_type: &str,
) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let header = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let write = async {
        stream.write_all(header.as_bytes()).await?;
        if !head_only {
            stream.write_all(body.as_bytes()).await?;
        }
        stream.flush().await?;
        stream.shutdown().await
    };
    match tokio::time::timeout(RESPONSE_TIMEOUT, write).await {
        Ok(r) => r,
        Err(_) => Ok(()),
    }
}

#[cfg(feature = "server")]
fn memmem(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack.len() >= needle.len()
        && haystack.windows(needle.len()).any(|w| w == needle)
}

// ---------------------------------------------------------------------------
// CRC32C (streaming; same Castagnoli polynomial as the WAL)
// ---------------------------------------------------------------------------

/// Streaming CRC32C hasher. Delegates to the partition module's
/// hasher, which is hardware-accelerated (SSE4.2 `crc32` instruction)
/// where available and bit-identical to the software table loop this
/// type used before (round-5 HIGH B: the byte-at-a-time loop cost
/// ~92 MB/s, which dominated the backup checksum pass). The values
/// are unchanged — same Castagnoli polynomial, same init/final XOR —
/// so every on-disk CRC and manifest format stays compatible.
#[derive(Debug, Clone)]
pub struct Crc32c {
    inner: crate::partition::Crc32cStream,
}

impl Default for Crc32c {
    fn default() -> Self {
        Self {
            inner: crate::partition::Crc32cStream::new(),
        }
    }
}

impl Crc32c {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    pub fn finish(&self) -> u32 {
        self.inner.finish()
    }
}

/// One-shot CRC32C of `data` (matches `crate::repl::log::crc32c`).
pub fn crc32c(data: &[u8]) -> u32 {
    let mut h = Crc32c::new();
    h.update(data);
    h.finish()
}

// ---------------------------------------------------------------------------
// SHA-256 (MED-2): backup integrity against a writer to the backup
// store. CRC32C is linear and trivially collidable (a 4-byte patch
// restores any recorded CRC), so v3 manifests also record a SHA-256
// per file and plain verify/restore check it when present.
// Implemented here directly: `sha2` is an existing dependency but is
// gated behind the `server` feature, and `ops` is compiled in every
// feature combination — a small self-contained implementation keeps
// `--no-default-features` builds covered with no new dependency.
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// Streaming SHA-256 hasher (see the MED-2 note above).
#[derive(Debug, Clone)]
pub struct Sha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_len: u64,
}

impl Default for Sha256 {
    fn default() -> Self {
        Sha256 {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buf: [0u8; 64],
            buf_len: 0,
            total_len: 0,
        }
    }
}

impl Sha256 {
    pub fn new() -> Self {
        Self::default()
    }

    fn compress(state: &mut [u32; 8], block: &[u8]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h) = (
            state[0], state[1], state[2], state[3], state[4], state[5], state[6], state[7],
        );
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);
        if self.buf_len > 0 {
            let take = (64 - self.buf_len).min(data.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                Self::compress(&mut self.state, &block);
                self.buf_len = 0;
            }
        }
        while data.len() >= 64 {
            Self::compress(&mut self.state, &data[..64]);
            data = &data[64..];
        }
        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    pub fn finish(&self) -> [u8; 32] {
        let mut h = self.clone();
        let bit_len = h.total_len.wrapping_mul(8);
        h.update(&[0x80]);
        while h.buf_len != 56 {
            h.update(&[0]);
        }
        h.update(&bit_len.to_be_bytes());
        let mut out = [0u8; 32];
        for (i, word) in h.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    /// Lowercase hex digest.
    pub fn finish_hex(&self) -> String {
        h_to_hex(&self.finish())
    }
}

fn h_to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// One-shot SHA-256 hex digest of `data`.
pub fn sha256_hex(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    h.finish_hex()
}

// ---------------------------------------------------------------------------
// Backup destination locking (MED-1), staging sweep (LOW-2), file
// modes (LOW-3)
// ---------------------------------------------------------------------------

/// Scoped per-destination backup lock: concurrent backups to the
/// same destination are **refused** with a clear error (never queued
/// behind the winner, never allowed to run alongside it), both
/// within this process (a process-global mutex map keyed by
/// resolved-lexical path, entries live forever) and across
/// processes (an OS file lock on the sibling lock file
/// `.<dest-name>.backup-lock`, taken non-blocking). A refused
/// backup writes nothing and deletes nothing, so a failing sibling
/// can never delete a completed backup — the failure cleanups in
/// the backup paths only ever remove trees this run created while
/// holding the lock.
///
/// The sibling lock file is deliberately never deleted on release:
/// unlinking a flock file while a contender holds an open fd on it
/// would let a third process lock a freshly created inode
/// concurrently with the contender. It is a small empty file next
/// to the backup directory.
struct DestLock<'a> {
    #[allow(dead_code)] // held for the Drop side effect (unlock)
    guard: std::sync::MutexGuard<'a, ()>,
    #[allow(dead_code)] // held for the OS lock; closing releases it
    file: fs::File,
}

/// Sibling lock-file path guarding backups to `dest` across
/// processes: `.<dest-name>.backup-lock` in the destination's
/// parent directory (created on demand).
fn backup_dest_lock_path(dest: &Path) -> PathBuf {
    let parent = dest
        .parent()
        .map(|p| p.to_path_buf())
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("."));
    let name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "backup".to_string());
    parent.join(format!(".{name}.backup-lock"))
}

fn lock_backup_dest(dest: &Path) -> OpsResult<DestLock<'static>> {
    // SAFETY of the 'static transmute: the per-destination
    // `Arc<Mutex<()>>` is stored in the global map forever (entries
    // are never removed), so the lock it points to outlives every
    // guard. The map mutex is only held long enough to clone the
    // Arc.
    static DEST_LOCKS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<PathBuf, Arc<std::sync::Mutex<()>>>>,
    > = std::sync::OnceLock::new();
    let map = DEST_LOCKS.get_or_init(|| std::sync::Mutex::new(Default::default()));
    let key = resolved_lexical(dest);
    let arc = {
        let mut g = map.lock().unwrap_or_else(|p| p.into_inner());
        g.entry(key)
            .or_insert_with(|| Arc::new(std::sync::Mutex::new(())))
            .clone()
    };
    let guard = match arc.try_lock() {
        Ok(g) => g,
        Err(std::sync::TryLockError::WouldBlock) => {
            return Err(invalid(format!(
                "backup destination {} is already in use by another backup in this process; \
                 wait for it to finish or choose a different destination",
                dest.display()
            )));
        }
        Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
    };
    // Cross-process half: flock the sibling lock file. A separate
    // server/CLI process backing up to the same destination gets a
    // refusal here instead of interleaving writes into the tree (and
    // its failure cleanup deleting the winner's output).
    let lock_path = backup_dest_lock_path(dest);
    if let Some(parent) = lock_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(invalid(format!(
                "backup destination {} is already in use by another backup process \
                 (destination lock {}); wait for it to finish or choose a different \
                 destination",
                dest.display(),
                lock_path.display()
            )));
        }
        Err(std::fs::TryLockError::Error(e)) => return Err(OpsError::Io(e)),
    }
    let guard: std::sync::MutexGuard<'static, ()> = unsafe {
        std::mem::transmute::<std::sync::MutexGuard<'_, ()>, std::sync::MutexGuard<'static, ()>>(
            guard,
        )
    };
    Ok(DestLock { guard, file })
}

/// Removes a partially built backup *staging* tree on any exit that
/// is not a verified, published success. Both backup paths build
/// into a hidden sibling staging directory (`.<name>.staging-<pid>-…`)
/// and publish with one atomic rename onto the destination only
/// after the staging tree verifies, so the destination itself is
/// never half-written: a graceful failure removes the staging tree,
/// and a SIGKILLed run leaves only the (dead-pid) staging sibling,
/// which the next run sweeps under the destination lock — the
/// destination is never wedged. Disarm after the rename publishes.
struct PartialDestGuard {
    staging: PathBuf,
    armed: bool,
}

impl PartialDestGuard {
    fn new(staging: &Path) -> Self {
        PartialDestGuard {
            staging: staging.to_path_buf(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PartialDestGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _ = fs::remove_dir_all(&self.staging);
    }
}

/// Hidden sibling staging directory for a backup to `dest`:
/// `.<dest-name>.staging-<pid>-<millis>` in the destination's parent
/// (same filesystem, so the publish rename is atomic). Leftovers of
/// a killed run are recognised by [`cleanup_orphan_backup_staging`].
fn backup_staging_dir(dest: &Path) -> PathBuf {
    // A process counter rides along with pid+millis: the online
    // path allocates its snapshot staging and its publish staging
    // back-to-back, usually inside the same millisecond, and the
    // two must never collide (the exists-loop below only sees
    // directories already created on disk).
    static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);
    let base = dest
        .parent()
        .map(|p| p.to_path_buf())
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("."));
    let name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "backup".to_string());
    let n = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut cand = base.join(format!(
        ".{name}.staging-{}-{}-{n}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0)
    ));
    let mut k = 0;
    while cand.exists() {
        k += 1;
        cand = base.join(format!(".{name}.staging-{}-{k}", std::process::id()));
    }
    cand
}

/// Provenance marker written FIRST inside every backup staging
/// tree this build creates. Cleanup never infers "this is one of
/// ours" from a directory's shape: a staging sibling is swept only
/// when its name is exactly `.<dest-name>.staging-<pid>-…` for the
/// destination being retried, the pid in the name is dead, and the
/// marker inside is a regular (non-symlink) file whose magic
/// header, pid and destination all match. Anything absent or
/// ambiguous is left untouched and the retry refuses instead —
/// deleting a user's directory is never the price of un-wedging a
/// retry. The marker is removed before publish, so a published
/// backup is byte-for-byte the tree earlier builds produce (the
/// manifest digest never covers it, and older verify/restore code
/// never sees it).
fn write_backup_staging_marker(staging: &Path, dest: &Path) -> OpsResult<()> {
    use std::io::Write;
    create_dir_0700(staging)?;
    let dest_s: String = dest
        .display()
        .to_string()
        .chars()
        .map(|c| {
            if c == '\n' || c == '\r' || c == '\t' {
                '?'
            } else {
                c
            }
        })
        .collect();
    let body = format!(
        "{BACKUP_STAGING_MARKER_MAGIC}\npid={}\ndest={dest_s}\n",
        std::process::id()
    );
    let path = staging.join(BACKUP_STAGING_MARKER_NAME);
    let mut f = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&path)?;
    f.write_all(body.as_bytes())?;
    f.sync_all()?;
    drop(f);
    set_file_mode_0600(&path);
    Ok(())
}

/// Whether `staging` carries a valid provenance marker for exactly
/// `dest` and `pid` (see [`write_backup_staging_marker`]).
fn backup_staging_marker_matches(staging: &Path, dest: &Path, pid: u64) -> bool {
    let path = staging.join(BACKUP_STAGING_MARKER_NAME);
    let Ok(meta) = fs::symlink_metadata(&path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return false;
    }
    let Ok(text) = fs::read_to_string(&path) else {
        return false;
    };
    let mut lines = text.lines();
    if lines.next() != Some(BACKUP_STAGING_MARKER_MAGIC) {
        return false;
    }
    let mut pid_ok = false;
    let mut dest_ok = false;
    for line in lines {
        if let Some(v) = line.strip_prefix("pid=") {
            pid_ok = v.trim().parse::<u64>() == Ok(pid);
        } else if let Some(v) = line.strip_prefix("dest=") {
            dest_ok = v == dest.display().to_string()
                || resolved_lexical(Path::new(v)) == resolved_lexical(dest);
        }
    }
    pid_ok && dest_ok
}

/// Map a `crate::Error` from a strict directory sync (issue #418)
/// onto `OpsError` (directory syncs fail with `Error::Io`).
fn partition_io(e: crate::Error) -> OpsError {
    match e {
        crate::Error::Io(i) => OpsError::Io(i),
        other => OpsError::Io(std::io::Error::other(other.to_string())),
    }
}

/// Publish a verified staging tree onto `dest` with one rename.
/// The caller holds the destination lock and has already verified
/// the staging tree (manifest fsynced inside it). Precondition
/// re-checked here: `dest` is absent or a zero-entry directory
/// (for a backup destination a lone root `.lock` counts as an
/// entry and refuses) — such an empty placeholder is removed
/// first so the rename lands on a free name on every platform. A
/// destination carrying a manifest (a complete backup) is never
/// removed: the re-check refuses it. The parent directory is
/// synced after the rename so the published name is durable.
fn publish_backup_staging(staging: &Path, dest: &Path) -> OpsResult<()> {
    ensure_target_available(dest)?;
    // Drop the provenance marker before the rename: it exists only
    // to prove ownership of a not-yet-published staging tree, and
    // a published backup must keep the exact on-disk shape (and
    // manifest digest) earlier builds produce.
    match fs::remove_file(staging.join(BACKUP_STAGING_MARKER_NAME)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(OpsError::Io(e)),
    }
    match fs::symlink_metadata(dest) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(invalid(format!(
                    "target {} is a symbolic link (symlink); refusing to \
                     replace it — choose a real directory path",
                    dest.display()
                )));
            }
            // `ensure_target_available` above passed, so this is a
            // zero-entry placeholder directory. `remove_dir` (not
            // `remove_dir_all`) is deliberate: it fails rather than
            // deleting anything if an entry appeared after the
            // re-check, so publish can never delete a pre-existing
            // destination entry such as a lone root `.lock`.
            fs::remove_dir(dest)?;
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(OpsError::Io(e)),
    }
    // Issue #418 audit: journal every directory entry in the
    // verified staging tree before the publish rename, and journal
    // the published name strictly after it — a "successful" backup
    // whose tree entries were never fsynced could lose whole date
    // directories on power loss.
    crate::partition::sync_tree_dirs(staging).map_err(partition_io)?;
    fs::rename(staging, dest)?;
    if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
        crate::partition::sync_dir(parent).map_err(partition_io)?;
    }
    Ok(())
}

// There is deliberately no sweep of the destination itself.
// A pre-existing tree at the destination — a complete backup, a
// partial tree left by a direct-write build that predates
// staging, or a user directory that merely contains a `data/`
// subdirectory — cannot be told apart by shape, and deleting it
// would destroy user data. Such a destination is refused by
// `ensure_target_available` with a message telling the user to
// remove it themselves; the cost is one manual delete after an
// upgrade for trees wedged by the old direct-write builds,
// which is far cheaper than deleting a user path. Only staging
// siblings positively provenanced by
// `write_backup_staging_marker` are ever swept (see
// `cleanup_orphan_backup_staging`).

/// Unique suffix for temp names (manifest tmp, archive tmp): pid +
/// wall-clock nanos + a process counter, so concurrent backups in
/// one server never share a temp path (MED-1).
fn unique_tmp_suffix() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("{}-{nanos:x}-{n}", std::process::id())
}

/// Whether `pid` is a live process (unix `kill(pid, 0)`); on
/// non-unix targets conservatively reports "alive" so orphan
/// staging is never swept speculatively there.
fn pid_alive(pid: u64) -> bool {
    #[cfg(unix)]
    {
        if pid == 0 || pid > i32::MAX as u64 {
            return false;
        }
        let rc = unsafe { libc::kill(pid as i32, 0) };
        if rc == 0 {
            return true;
        }
        let err = std::io::Error::last_os_error();
        // EPERM means the process exists but is owned by someone else.
        err.raw_os_error() != Some(libc::ESRCH)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

/// Sweep orphan backup staging trees for one destination:
/// entries in `parent` named exactly
/// `.<dest-name>.staging-<pid>-<suffix>` whose pid is dead AND
/// which carry a valid provenance marker for this destination
/// and pid (see [`write_backup_staging_marker`]) are leftovers
/// of a killed backup — remove them. Everything else is
/// untouched: a staging-shaped name alone proves nothing (a
/// user's hidden directory can look like that), a marker with a
/// missing/wrong pid or destination proves nothing, symlinked
/// entries are never followed, and live-pid entries belong to a
/// concurrent backup that must not be disturbed. An unswept
/// orphan is a space leak, never a wedged destination (the
/// destination itself stays absent), so refusing to sweep is
/// always the safe side. Best-effort: sweep failures never fail
/// the caller's operation. The caller must hold the destination
/// lock.
pub fn cleanup_orphan_backup_staging(parent: &Path, dest: &Path) {
    let dest_name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "backup".to_string());
    let prefix = format!(".{dest_name}.staging-");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(rest) = name.strip_prefix(&prefix) else {
            continue;
        };
        let pid_digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if pid_digits.is_empty() || !rest[pid_digits.len()..].starts_with('-') {
            continue;
        }
        let Ok(pid) = pid_digits.parse::<u64>() else {
            continue;
        };
        if pid == 0 || pid == u64::from(std::process::id()) || pid_alive(pid) {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        if !backup_staging_marker_matches(&path, dest, pid) {
            continue;
        }
        let _ = fs::remove_dir_all(&path);
    }
}

/// Tighten a file's mode to `0600` (unix; no-op elsewhere). Backup
/// trees hold full data copies, so they must not follow a permissive
/// process umask into world-readability (LOW-3).
fn set_file_mode_0600(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// Tighten a directory's mode to `0700` (unix; no-op elsewhere).
fn set_dir_mode_0700(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// `create_dir_all` with `0700` on every directory it creates
/// (pre-existing directories keep their mode — only the tree this
/// backup creates is tightened recursively by
/// [`tighten_tree_modes`] where a whole tree is produced at once).
fn create_dir_0700(path: &Path) -> OpsResult<()> {
    fs::create_dir_all(path)?;
    set_dir_mode_0700(path);
    Ok(())
}

/// Recursively set `0700` on directories and `0600` on files under
/// `root` (inclusive). Used on freshly produced backup/restore
/// trees so shipped modes never depend on the server umask (LOW-3).
fn tighten_tree_modes(root: &Path) {
    fn visit(dir: &Path) {
        set_dir_mode_0700(dir);
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                visit(&p);
            } else if p.is_file() {
                set_file_mode_0600(&p);
            }
        }
    }
    if root.is_dir() {
        visit(root);
    }
}

// ---------------------------------------------------------------------------
// Backup / restore (stopped data directory)
// ---------------------------------------------------------------------------

/// File name of the data-directory advisory lock at a data root
/// (`<root>/.lock`, see [`crate::Database::lock_data_dir`]). It is
/// lock state, not data: backups neither copy it nor count it.
const DATA_DIR_LOCK_NAME: &str = ".lock";

/// Manifest file name at the root of a backup directory.
pub const BACKUP_MANIFEST_NAME: &str = ".esuyo-backup-manifest";
/// Provenance marker file name at the root of a backup staging
/// tree (written first, removed before publish; never part of a
/// published backup). See `write_backup_staging_marker`.
pub const BACKUP_STAGING_MARKER_NAME: &str = ".esuyo-backup-in-progress";
/// Magic first line of the staging provenance marker.
const BACKUP_STAGING_MARKER_MAGIC: &str = "esuyo-backup-in-progress\t1";
/// Subdirectory of a backup directory holding the copied tree.
pub const BACKUP_DATA_DIR: &str = "data";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupReport {
    pub dest: PathBuf,
    pub files: usize,
    pub bytes: u64,
    /// WAL position (blocked-durable applied seq) an online backup
    /// was cut at; `None` for offline backups.
    pub wal_seq: Option<u64>,
    pub term: Option<u64>,
    /// SHA-256 hex of the manifest file bytes as written (the
    /// completion marker renamed in last). Pin this value outside
    /// the backup directory: it is the reference a later `verify`
    /// output can be compared against, because every digest stored
    /// *inside* the backup directory is recomputable by anyone who
    /// can rewrite the whole directory.
    pub manifest_sha256: String,
    /// Column files verified against their `.checksums` sidecar at
    /// backup time (prefix CRC matched the recorded checkpointed
    /// length).
    pub source_verified_files: usize,
    /// Partition directories with no `.checksums` sidecar (never
    /// checkpointed/sealed, or pre-F3 trees): shipped unverified.
    pub source_unverified_partitions: usize,
    /// Column files only partially verified against their sidecar:
    /// the recorded prefix matched but bytes beyond the recorded
    /// (checkpointed) length were not covered (stale sidecar tail /
    /// post-checkpoint appends), or the file has no sidecar entry at
    /// all (stale sidecar missing the entry). Reported honestly so
    /// `source_verified_files` is never read as full coverage
    /// (round-5 MED-2).
    pub source_partially_verified_files: usize,
    /// Bytes actually verified (sum of recorded prefix lengths whose
    /// CRC matched).
    pub source_verified_bytes: u64,
    /// Total bytes of the examined column files (actual lengths;
    /// for a missing recorded file, its recorded length). Compare
    /// with `source_verified_bytes` for coverage.
    pub source_total_bytes: u64,
    /// Source column files that failed their sidecar check. Empty
    /// unless the backup was taken with allow-corrupt; each entry is
    /// `"<rel> (<detail>)"` and is also recorded in the manifest.
    pub source_corrupt_files: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub dest: PathBuf,
    pub files: usize,
    pub bytes: u64,
    /// WAL position the backup was cut at (manifest `wal_seq`):
    /// the restored tree's applied/synced sequence. `None` for
    /// offline backups, whose tree is a faithful copy of a stopped
    /// directory (its own `.repl_state`/WAL come along and replay
    /// on open advances `applied_seq` from there).
    pub wal_seq: Option<u64>,
    /// Manifest SHA-256 of the source backup's leaf manifest, as
    /// recomputed at restore time (see [`BackupReport::manifest_sha256`]).
    pub manifest_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    pub src: PathBuf,
    pub files: usize,
    pub bytes: u64,
    pub wal_seq: Option<u64>,
    pub term: Option<u64>,
    pub kind: String,
    /// Integrity level plain verify actually enforced:
    /// `"sha256"` when every file was checked against a recorded
    /// SHA-256 (per-file digests, plus the manifest digest below
    /// when the manifest carries one), `"legacy_crc_only"` when the
    /// backup predates per-file SHA-256 (v1/v2 manifests, or any
    /// effective file without a recorded digest) and CRC32C alone
    /// was checked. Legacy backups still verify and restore; the
    /// level is reported so the weaker guarantee is never silent.
    pub integrity: String,
    /// SHA-256 hex of the leaf manifest file bytes as read. For a
    /// manifest carrying a recorded manifest digest this is the
    /// value that digest was checked against; pin it outside the
    /// backup directory to anchor later verifies.
    pub manifest_sha256: String,
    /// Source-corruption marks recorded in the manifest chain at
    /// backup time (`source_corrupt` lines). Non-empty means the
    /// backup was taken allow-corrupt over a source whose column
    /// files failed their `.checksums` sidecars: plain verification
    /// still validates the backup bytes themselves, but operators
    /// (and CLI exit codes) must treat the backup as corrupt-source.
    pub source_corrupt: Vec<String>,
    /// Schema-listed column files missing from the backup's
    /// effective file set (round-5 HIGH A): plain verify refuses
    /// these even when no `source_corrupt` mark was recorded (e.g.
    /// backups taken before the online missing-column fix).
    pub missing_columns: Vec<String>,
}

/// Per-table logical statistics recorded in a v2 manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableStat {
    pub name: String,
    pub rows: u64,
    /// CRC32C over the sorted text rows of the table.
    pub crc: u32,
}

#[derive(Debug, Clone)]
struct ManifestEntry {
    rel: String,
    size: u64,
    crc: u32,
    /// Source mtime (unix ms) recorded at backup time (0 = unknown).
    mtime_ms: u64,
    /// SHA-256 hex of the file bytes (v3 manifests; empty in v1/v2
    /// backups, which verify on CRC32C only — see MED-2).
    sha256: String,
    /// Incremental reference: bytes live in the parent backup, not
    /// in this backup's `data/` tree.
    referenced: bool,
}

#[derive(Debug, Clone, Default)]
struct Manifest {
    version: u32,
    kind: String,
    wal_seq: Option<u64>,
    term: Option<u64>,
    /// WAL lineage identity of the source timeline (v3; HIGH-6).
    /// PITR refuses an archive whose lineage id differs.
    lineage_id: String,
    /// CRC32C of the encoded WAL record at `wal_seq` (v3; HIGH-6
    /// anchor): PITR compares it against the archive's record at
    /// the same seq when the archive carries no lineage file.
    base_crc: Option<u32>,
    /// Proposing leader of the WAL record at `wal_seq` (#405 step
    /// 405-3; absent in pre-405-3 manifests): with `term` it is the
    /// exact base LogId a restore writes into the restored tree's
    /// `wal/BASE` header. Absent restores write leader 0 (the
    /// §2.4 rule for a missing `base_leader`: legacy/manual shapes
    /// whose frame carried no u64 leader).
    base_leader: Option<u64>,
    /// Source replication mode (`"raft"`/`"manual"`, v3).
    mode: String,
    /// Source node id (v3, informational).
    node_id: String,
    tables: Vec<TableStat>,
    incr_from: Option<String>,
    incr_from_crc: Option<u32>,
    /// CRC of this manifest itself (from its `end` line).
    crc: u32,
    /// SHA-256 of every manifest line before `end` (v4 `end` line;
    /// empty in v1–v3 manifests, whose integrity rests on the
    /// per-file SHA-256 digests and this CRC). Verify recomputes
    /// it whenever present: a rewrite that fixes only the CRC32C
    /// (the cheap tamper) fails here even before per-file checks.
    manifest_sha256: String,
    /// Source-corruption marks (`source_corrupt` lines, v3): column
    /// files that failed their `.checksums` sidecar check at backup
    /// time. Only present on allow-corrupt backups; verify reports
    /// them and restore refuses them unless allow-corrupt.
    source_corrupt: Vec<String>,
    dirs: Vec<String>,
    files: Vec<ManifestEntry>,
    total_bytes: u64,
}

/// Lexically absolute, normalised form of `path` (no filesystem
/// access): relative paths are rooted at the current directory and
/// `.`/`..` components are folded. Used only for overlap checks
/// between source and destination.
fn absolute_lexical(path: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    let mut out = PathBuf::new();
    for comp in joined.components() {
        match comp {
            Component::RootDir => out.push("/"),
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(c) => out.push(c),
        }
    }
    out
}

fn path_has_prefix(path: &Path, prefix: &Path) -> bool {
    let p: Vec<_> = path.components().collect();
    let pre: Vec<_> = prefix.components().collect();
    p.len() >= pre.len() && p.iter().zip(pre.iter()).all(|(a, b)| a == b)
}

/// `absolute_lexical` plus symlink resolution of the longest
/// existing prefix (the remaining suffix is appended lexically), so
/// a destination symlinked into the source tree is still detected
/// as overlapping.
fn resolved_lexical(path: &Path) -> PathBuf {
    let abs = absolute_lexical(path);
    let mut prefix = abs.clone();
    let mut suffix: Vec<std::ffi::OsString> = Vec::new();
    while !prefix.exists() {
        match prefix.file_name() {
            Some(name) => {
                suffix.push(name.to_os_string());
                prefix.pop();
            }
            None => break,
        }
    }
    let mut out = fs::canonicalize(&prefix).unwrap_or(prefix);
    for part in suffix.iter().rev() {
        out.push(part);
    }
    out
}

fn check_no_overlap(a: &Path, b: &Path, what_a: &str, what_b: &str) -> OpsResult<()> {
    let (a, b) = (resolved_lexical(a), resolved_lexical(b));
    if a == b {
        return Err(invalid(format!("{what_a} and {what_b} are the same path")));
    }
    if path_has_prefix(&a, &b) {
        return Err(invalid(format!("{what_a} is inside {what_b}")));
    }
    if path_has_prefix(&b, &a) {
        return Err(invalid(format!("{what_b} is inside {what_a}")));
    }
    Ok(())
}

/// Whether `path` is the data-directory lock file at the root of
/// the tree being walked (`<root>/.lock`).
fn is_root_lock_file(path: &Path) -> bool {
    path.file_name()
        .map(|n| n == DATA_DIR_LOCK_NAME)
        .unwrap_or(false)
        && fs::symlink_metadata(path)
            .map(|m| m.is_file() && !m.file_type().is_symlink())
            .unwrap_or(false)
}

/// Refuse a target that exists and is not an empty directory.
/// For a backup destination ANY pre-existing entry counts,
/// including a root `.lock` file: a backup holds the source lock
/// and a sibling destination lock, never `<dest>/.lock`, so a
/// lone `.lock` in a backup destination is somebody else's file,
/// never this run's placeholder — publish must not delete it.
fn ensure_target_available(dest: &Path) -> OpsResult<()> {
    ensure_target_available_inner(dest, false)
}

/// Restore counterpart of [`ensure_target_available`]: a lone
/// root `.lock` file does not count as data here, because
/// `lock_for_offline` may have just created it under the target
/// lock (and a pre-existing unlocked `.lock` in an otherwise
/// empty directory is lock state, not data). Any other entry —
/// including `.lock` as a directory or symlink, or `.lock` beside
/// another entry — still refuses the restore untouched.
fn ensure_restore_target_available(dest: &Path) -> OpsResult<()> {
    ensure_target_available_inner(dest, true)
}

fn ensure_target_available_inner(dest: &Path, allow_lone_lock: bool) -> OpsResult<()> {
    // `symlink_metadata`, never `metadata`: a symlink destination
    // must be refused as a symlink, not silently followed (and
    // certainly never unlinked/replaced over the user's tree).
    match fs::symlink_metadata(dest) {
        Ok(m) => {
            if m.file_type().is_symlink() {
                return Err(invalid(format!(
                    "target {} is a symbolic link (symlink); refusing to \
                     use it as a backup or restore destination — choose a \
                     real directory path",
                    dest.display()
                )));
            }
            if !m.is_dir() {
                return Err(invalid(format!(
                    "target {} exists and is not a directory",
                    dest.display()
                )));
            }
            for entry in fs::read_dir(dest)? {
                let path = entry?.path();
                if allow_lone_lock && is_root_lock_file(&path) {
                    continue;
                }
                return Err(invalid(format!(
                    "refusing to overwrite non-empty target {}: remove it \
                     yourself if it is an incomplete backup or a directory \
                     you no longer need — a backup never deletes a \
                     pre-existing destination",
                    dest.display()
                )));
            }
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(OpsError::Io(e)),
    }
}

/// Take the data-directory writer lock for an offline run
/// ([`crate::Database::lock_data_dir`]), mapping contention to a
/// clear refusal: a server holding the lock must be stopped first.
fn lock_for_offline(op: &str, dir: &Path) -> OpsResult<crate::RootLockGuard> {
    crate::Database::lock_data_dir(dir).map_err(|e| match e {
        crate::Error::ReadOnly(msg) => invalid(format!(
            "refusing to {op} data directory {}: {msg}",
            dir.display()
        )),
        crate::Error::Io(ioe) => OpsError::Io(ioe),
        other => invalid(format!(
            "cannot lock data directory {} to {op}: {other}",
            dir.display()
        )),
    })
}

fn rel_slash_string(root: &Path, path: &Path) -> OpsResult<String> {
    let rel = path.strip_prefix(root).map_err(|_| {
        invalid(format!(
            "path {} is not under {}",
            path.display(),
            root.display()
        ))
    })?;
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(c) => parts.push(c.to_str().ok_or_else(|| {
                invalid(format!("non-UTF-8 path component in {}", path.display()))
            })?),
            other => {
                return Err(invalid(format!(
                    "unexpected path component {other:?} in {}",
                    path.display()
                )))
            }
        }
    }
    Ok(parts.join("/"))
}

fn rel_path_from_slash(rel: &str) -> OpsResult<PathBuf> {
    if rel.is_empty()
        || rel.starts_with('/')
        || rel.contains('\\')
        || rel
            .split('/')
            .any(|c| c.is_empty() || c == "." || c == "..")
    {
        return Err(corrupt(format!("unsafe relative path {rel:?} in manifest")));
    }
    let mut out = PathBuf::new();
    for part in rel.split('/') {
        out.push(part);
    }
    Ok(out)
}

/// Recursive tree walk (sorted, symlinks and special files refused).
/// Returns `(dirs, files)` as slash-joined paths relative to `root`
/// (the root itself is not listed).
fn collect_tree(root: &Path) -> OpsResult<(Vec<String>, Vec<String>)> {
    fn walk(
        root: &Path,
        dir: &Path,
        dirs: &mut Vec<String>,
        files: &mut Vec<String>,
    ) -> OpsResult<()> {
        let mut entries: Vec<PathBuf> = Vec::new();
        for entry in fs::read_dir(dir)? {
            entries.push(entry?.path());
        }
        entries.sort();
        for path in entries {
            let meta = fs::symlink_metadata(&path)?;
            let ft = meta.file_type();
            if ft.is_symlink() {
                return Err(invalid(format!(
                    "symlink {} is not supported in a backup source",
                    path.display()
                )));
            }
            // The root lock file is lock state, not data: it is
            // neither backed up nor counted (or flagged as an
            // unexpected extra when verifying a restored tree that
            // carries the lock file taken for the restore).
            if dir == root && ft.is_file() && is_root_lock_file(&path) {
                continue;
            }
            let rel = rel_slash_string(root, &path)?;
            if ft.is_dir() {
                dirs.push(rel);
                walk(root, &path, dirs, files)?;
            } else if ft.is_file() {
                files.push(rel);
            } else {
                return Err(invalid(format!(
                    "special file {} is not supported in a backup source",
                    path.display()
                )));
            }
        }
        Ok(())
    }
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    walk(root, root, &mut dirs, &mut files)?;
    dirs.sort();
    files.sort();
    Ok((dirs, files))
}

fn escape_rel(rel: &str) -> String {
    let mut out = String::with_capacity(rel.len());
    for ch in rel.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out
}

fn unescape_rel(s: &str) -> OpsResult<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            other => {
                return Err(corrupt(format!(
                    "invalid escape in manifest path {s:?} (near {other:?})"
                )))
            }
        }
    }
    Ok(out)
}

/// `(size, crc32c, sha256hex)` of a streamed copy/read.
type FileHash = (u64, u32, String);

/// Copy `src` to `dst` streaming, computing CRC32C + SHA-256. Returns
/// `(bytes_written, crc, sha256)`. The destination file is fsynced
/// and tightened to `0600`.
fn copy_file_crc(src: &Path, dst: &Path) -> OpsResult<FileHash> {
    let (hash, _prefix) = copy_file_crc_impl(src, dst, None)?;
    Ok(hash)
}

/// Like [`copy_file_crc`] but also returns the CRC32C of the first
/// `prefix_len` bytes (`None` when the file ends before that many
/// bytes). Lets the offline backup verify a column file against its
/// `.checksums` entry *while copying it* — the same buffer feeds the
/// copy, the manifest CRC/SHA-256 and the sidecar prefix check, so
/// source verification adds no second read of the file (round-5
/// HIGH B).
fn copy_file_crc_prefix(
    src: &Path,
    dst: &Path,
    prefix_len: u64,
) -> OpsResult<(FileHash, Option<u32>)> {
    copy_file_crc_impl(src, dst, Some(prefix_len))
}

fn copy_file_crc_impl(
    src: &Path,
    dst: &Path,
    prefix_len: Option<u64>,
) -> OpsResult<(FileHash, Option<u32>)> {
    use std::io::{Read, Write};
    let mut input = fs::File::open(src)?;
    let mut output = fs::File::create(dst)?;
    set_file_mode_0600(dst);
    let mut hasher = Crc32c::new();
    let mut prefix_hasher = Crc32c::new();
    // HIGH B: when the recorded prefix covers the whole file
    // (the overwhelmingly common case — sidecar recorded length ==
    // actual length), the prefix CRC *is* the full-file CRC: skip the
    // second CRC pass over every byte. Only a recorded prefix
    // strictly shorter than the file needs its own running hasher.
    // (Offline sources are lock-held and stable, so the metadata
    // length cannot race the copy.)
    let src_len = fs::metadata(src).map(|m| m.len()).unwrap_or(u64::MAX);
    let prefix_active = prefix_len.is_some_and(|len| len < src_len);
    let mut prefix_left = prefix_len.unwrap_or(0);
    let mut sha = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        output.write_all(chunk)?;
        hasher.update(chunk);
        sha.update(chunk);
        if prefix_active && prefix_left > 0 {
            let take = (prefix_left.min(n as u64)) as usize;
            prefix_hasher.update(&chunk[..take]);
            prefix_left -= take as u64;
        }
        total += n as u64;
    }
    backup_sync_check()?;
    output.sync_all()?;
    let full_crc = hasher.finish();
    let prefix_crc = match prefix_len {
        Some(len) if total == len => Some(full_crc),
        Some(len) if total > len && prefix_active => Some(prefix_hasher.finish()),
        _ => None,
    };
    Ok(((total, full_crc, sha.finish_hex()), prefix_crc))
}

/// `(size, crc32c, sha256hex)` of an existing file, streamed.
fn file_crc(path: &Path) -> OpsResult<FileHash> {
    use std::io::Read;
    let mut input = fs::File::open(path)?;
    let mut hasher = Crc32c::new();
    let mut sha = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        sha.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hasher.finish(), sha.finish_hex()))
}

/// Outcome of checking a backup source tree against the per-partition
/// `.checksums` sidecars (round-3 MED: a corrupt column file must not
/// be backed up silently). `corrupt` entries are
/// `"<rel> (<detail>)"`, ready for the manifest `source_corrupt` line.
#[derive(Debug, Clone, Default)]
struct SourceCheck {
    verified_files: usize,
    unverified_partitions: usize,
    /// Files whose recorded prefix verified but whose full contents
    /// were not covered (actual length past the recorded checkpoint,
    /// no sidecar entry, or a staged prefix rescued by the live
    /// re-check): honest-coverage accounting (round-5 MED-2).
    partially_verified_files: usize,
    verified_bytes: u64,
    total_bytes: u64,
    corrupt: Vec<String>,
}

/// CRC32C of the first `len` bytes of `path`; `None` when the file
/// ends before `len` bytes (short read).
fn prefix_crc32c(path: &Path, len: u64) -> OpsResult<Option<u32>> {
    use std::io::Read;
    let mut input = fs::File::open(path)?;
    let mut hasher = Crc32c::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut remaining = len;
    while remaining > 0 {
        let want = (remaining.min(buf.len() as u64)) as usize;
        let n = input.read(&mut buf[..want])?;
        if n == 0 {
            return Ok(None);
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(Some(hasher.finish()))
}

enum SidecarVerdict {
    Ok,
    Mismatch(u32),
    Shorter(u64),
    Missing,
}

/// Verdict of one column file against its recorded sidecar entry.
fn sidecar_verdict(path: &Path, recorded_len: u64, recorded_crc: u32) -> OpsResult<SidecarVerdict> {
    let actual_len = match fs::metadata(path) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(SidecarVerdict::Missing),
        Err(e) => return Err(OpsError::Io(e)),
    };
    if actual_len < recorded_len {
        return Ok(SidecarVerdict::Shorter(actual_len));
    }
    match prefix_crc32c(path, recorded_len)? {
        Some(c) if c == recorded_crc => Ok(SidecarVerdict::Ok),
        Some(c) => Ok(SidecarVerdict::Mismatch(c)),
        None => Ok(SidecarVerdict::Shorter(actual_len)),
    }
}

/// Partition storage directories under `root` (dirs holding a
/// `.schema` file), sorted.
fn find_partition_dirs(root: &Path) -> OpsResult<Vec<PathBuf>> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>, ancestor_recorded: bool) -> OpsResult<()> {
        let mut entries: Vec<PathBuf> = Vec::new();
        for entry in fs::read_dir(dir)? {
            entries.push(entry?.path());
        }
        entries.sort();
        // Issue #342: discover partitions by storage evidence, not
        // `.schema` alone — a schema-less directory carrying data
        // files (CURRENT/.layout/.checksums/gen-* files) is a
        // partition the backup source scan must verdict, not skip.
        // Once a directory is recorded, its descendants (generation
        // dirs) are not recorded again. Candidates are only
        // `<date>/<table>`-shaped dirs (parent parses as a date):
        // the tree root (symbol dictionary) and `wal/` (segment
        // files) also carry non-dot files and must never be
        // mistaken for partitions.
        let parent_is_date = dir
            .parent()
            .and_then(|p| p.file_name())
            .is_some_and(|n| crate::types::Date::parse(&n.to_string_lossy()).is_ok());
        let recorded = ancestor_recorded
            || (parent_is_date
                && (dir.join(".schema").is_file()
                    || crate::partition::partition_carries_data_evidence(dir)));
        if recorded && !ancestor_recorded {
            out.push(dir.to_path_buf());
        }
        for path in entries {
            let ft = fs::symlink_metadata(&path)?.file_type();
            if ft.is_dir() {
                walk(&path, out, recorded)?;
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    if root.is_dir() {
        walk(root, &mut out, false)?;
    }
    out.sort();
    Ok(out)
}

/// Column data files covered by a partition's sidecar, in schema
/// order (each column's main file plus its `~var` blob when
/// variable-numeric) — mirrors `partition::column_sidecar_files`.
fn schema_column_files(schema: &[crate::types::ColumnDef]) -> Vec<String> {
    let mut out = Vec::with_capacity(schema.len());
    for def in schema {
        out.push(def.name.clone());
        if def.is_var_blob_storage() {
            out.push(crate::types::var_blob_file_name(&def.name));
        }
    }
    out
}

/// Data-bearing evidence for the schema-presence rules (round-5
/// HIGH A): any (file name, length) pair — sidecar entry or on-disk
/// size — that proves the partition carries rows. A variable-tier
/// offsets file is 8 bytes (`rows + 1` entries) even for an EMPTY
/// partition, so it only counts past that sentinel; its `~var` blob
/// counts at any non-zero length (non-empty values exist). Every
/// other file counts at length > 0.
fn has_data_evidence(schema_files: &[String], lengths: &[(String, u64)]) -> bool {
    lengths.iter().any(|(name, len)| {
        let is_var_offsets = schema_files
            .iter()
            .any(|n| n == &format!("{name}{}", crate::types::VAR_BLOB_SUFFIX));
        *len > if is_var_offsets { 8 } else { 0 }
    })
}

/// Whether a partition path's first component is the internal
/// schema-stamp sentinel date (`1970.01.01`, materialised empty at
/// CREATE TABLE — see `tiering::is_schema_stamp_date`).
fn rel_is_schema_stamp_partition(first_component: Option<&str>) -> bool {
    first_component
        .and_then(|s| crate::types::Date::parse(s).ok())
        .is_some_and(crate::tiering::is_schema_stamp_date)
}

fn slash_rel(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

/// Sidecar/schema metadata for one partition storage directory:
/// everything needed to verdict its column files except the file
/// bytes themselves (no column data is read while collecting this).
struct PartitionSourceMeta {
    /// Partition root relative to the tree root (holds `.schema`).
    part_rel: PathBuf,
    /// Storage directory relative to the tree root.
    storage_rel: PathBuf,
    /// `storage_rel` as a slash string ("" at the root itself).
    rel_dir: String,
    sidecar_rel: String,
    compressed: bool,
    schema: Vec<crate::types::ColumnDef>,
    schema_files: Vec<String>,
    entries: Vec<(String, u64, u32)>,
    sidecar_present: bool,
    sidecar_malformed: Option<String>,
    /// Issue #342: the partition carries data files but its
    /// `.schema` is missing — the source scan marks it corrupt
    /// instead of verdicting it as an empty placeholder.
    schema_missing_data_bearing: bool,
}

/// Collect [`PartitionSourceMeta`] for every partition under `root`
/// (dirs holding a `.schema` file), sorted by storage path.
fn collect_partition_metas(root: &Path) -> OpsResult<Vec<PartitionSourceMeta>> {
    let mut out = Vec::new();
    for dir in find_partition_dirs(root)? {
        let storage = crate::partition::resolve_storage_dir(&dir);
        let storage_rel = storage
            .strip_prefix(root)
            .map(|r| r.to_path_buf())
            .unwrap_or_default();
        let part_rel = dir
            .strip_prefix(root)
            .map(|r| r.to_path_buf())
            .unwrap_or_default();
        let rel_dir = slash_rel(&storage_rel);
        let sidecar_name = crate::partition::CHECKSUMS_FILE;
        let sidecar_rel = if rel_dir.is_empty() {
            sidecar_name.to_string()
        } else {
            format!("{rel_dir}/{sidecar_name}")
        };
        let schema = crate::types::read_schema_file(&dir.join(".schema")).unwrap_or_default();
        let schema_files = schema_column_files(&schema);
        let (entries, sidecar_present, sidecar_malformed) =
            match fs::read(storage.join(sidecar_name)) {
                Ok(bytes) => match crate::partition::parse_checksums(&bytes) {
                    Ok(v) => (v, true, None),
                    Err(detail) => (Vec::new(), true, Some(detail)),
                },
                Err(e) if e.kind() == io::ErrorKind::NotFound => (Vec::new(), false, None),
                Err(e) => return Err(OpsError::Io(e)),
            };
        let schema_missing_data_bearing = !dir.join(".schema").is_file()
            && crate::partition::partition_carries_data_evidence(&dir);
        out.push(PartitionSourceMeta {
            part_rel,
            storage_rel,
            rel_dir,
            sidecar_rel,
            compressed: crate::compression::generation_is_compressed(&storage),
            schema,
            schema_files,
            entries,
            sidecar_present,
            sidecar_malformed,
            schema_missing_data_bearing,
        });
    }
    out.sort_by(|a, b| a.storage_rel.cmp(&b.storage_rel));
    Ok(out)
}

/// Whether the live tree's generation for a partition was replaced
/// (or the partition dropped) after the staged snapshot was cut:
/// the live partition root is gone, or its resolved storage
/// directory differs from the staged one. Only meaningful with a
/// live root (online backups); offline scans pass no live root and
/// never consult this.
fn live_generation_replaced(
    meta: &PartitionSourceMeta,
    root: &Path,
    live_root: Option<&Path>,
) -> bool {
    let Some(live) = live_root else {
        return false;
    };
    let _ = root;
    let live_part = live.join(&meta.part_rel);
    if !live_part.is_dir() {
        return true;
    }
    let live_storage = crate::partition::resolve_storage_dir(&live_part);
    match live_storage.strip_prefix(live) {
        Ok(rel) => rel != meta.storage_rel.as_path(),
        Err(_) => true,
    }
}

/// One column file to verdict (a schema file and/or a sidecar entry).
struct SourceFileJob {
    rel_file: String,
    staged_path: PathBuf,
    live_path: Option<PathBuf>,
    entry: Option<(u64, u32)>,
    in_schema: bool,
    compressed: bool,
    /// The partition carries data evidence (some column file or
    /// sidecar entry is non-empty): a missing schema file is then
    /// corruption, while an all-empty placeholder partition may
    /// legitimately have no column files at all.
    has_evidence: bool,
    live_gen_replaced: bool,
}

/// Per-file verdict of [`check_source_file`].
#[derive(Default)]
struct FileOutcome {
    verified: bool,
    partial: bool,
    verified_bytes: u64,
    total_bytes: u64,
    corrupt: Option<String>,
}

/// Verdict of one column file against its sidecar entry (if any),
/// with the online live re-check for staged-short/missing files.
///
/// HIGH A: a missing/short staged file whose generation is
/// *unchanged* in the live tree is corruption (the live re-check
/// finds the same absence, or the live file itself is short/bad) —
/// never silently shipped. The live re-check only rescues a staged
/// shortfall when the live file (same generation) has since grown
/// to the recorded length with a matching prefix, proving post-cut
/// appends; and a generation *replaced* after the cut (new
/// `CURRENT`, or the partition dropped) is unverified, never
/// corrupt, so concurrent seal/vacuum/DROP of other tables cannot
/// false-refuse a healthy backup (the snapshot capture check in
/// `repl::snapshot` separately proves the cut-time tree itself was
/// complete).
fn check_source_file(job: &SourceFileJob) -> OpsResult<FileOutcome> {
    let mut out = FileOutcome::default();
    let actual_len = match fs::metadata(&job.staged_path) {
        Ok(m) => Some(m.len()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(OpsError::Io(e)),
    };
    let Some((recorded_len, recorded_crc)) = job.entry else {
        // No sidecar entry covers this file.
        return match (actual_len, job.compressed) {
            // HIGH A: a zero-length schema column in a
            // data-bearing partition is truncation, not an empty
            // placeholder — the sibling columns prove rows exist.
            // (`~var` blobs exempt: all-empty variable values
            // legitimately produce a 0-byte blob beside non-empty
            // offsets.) Compressed generations excluded likewise.
            (Some(0), false)
                if job.in_schema
                    && job.has_evidence
                    && !job.rel_file.ends_with(crate::types::VAR_BLOB_SUFFIX) =>
            {
                out.corrupt = Some(format!(
                    "{} (zero-length column file in a data-bearing partition; listed in .schema)",
                    job.rel_file
                ));
                Ok(out)
            }
            (Some(len), _) => {
                out.total_bytes = len;
                out.partial = true;
                Ok(out)
            }
            (None, true) => Ok(out), // encoded raw column: legitimately absent
            (None, false) if job.in_schema && job.has_evidence => {
                out.corrupt = Some(format!(
                    "{} (missing from source; listed in .schema)",
                    job.rel_file
                ));
                Ok(out)
            }
            (None, false) => Ok(out), // empty placeholder partition
        };
    };
    // Live re-check for a staged file that is missing/short.
    let live_rescue = |out: &mut FileOutcome| -> OpsResult<()> {
        let Some(live_path) = &job.live_path else {
            return Ok(());
        };
        if job.live_gen_replaced {
            // Generation flipped (or table dropped) after the cut:
            // the staged bytes are the cut-time truth; absence in
            // the live tree proves nothing about them.
            out.partial = true;
            return Ok(());
        }
        match sidecar_verdict(live_path, recorded_len, recorded_crc)? {
            SidecarVerdict::Ok => {
                out.verified = true;
                out.partial = true;
                out.verified_bytes = actual_len.unwrap_or(0).min(recorded_len);
            }
            SidecarVerdict::Missing => {
                out.corrupt = Some(format!(
                    "{} (recorded in .checksums but missing from source)",
                    job.rel_file
                ));
            }
            SidecarVerdict::Shorter(actual) => {
                out.corrupt = Some(format!(
                    "{} (shorter than recorded in .checksums: {actual} < {recorded_len} bytes)",
                    job.rel_file
                ));
            }
            SidecarVerdict::Mismatch(c) => {
                out.corrupt = Some(format!(
                    "{} (prefix CRC mismatch vs .checksums: recorded {recorded_crc:08x} \
                     over {recorded_len} bytes, computed {c:08x})",
                    job.rel_file
                ));
            }
        }
        Ok(())
    };
    match actual_len {
        None => {
            if job.compressed {
                // Compressed generations legitimately have no raw
                // column files (see verify_partition_checksums_report).
                return Ok(out);
            }
            if recorded_len == 0 {
                return Ok(out); // recorded empty: absent file is a 0-byte file
            }
            out.total_bytes = recorded_len;
            if job.live_path.is_some() {
                live_rescue(&mut out)?;
            } else {
                out.corrupt = Some(format!(
                    "{} (recorded in .checksums but missing from source)",
                    job.rel_file
                ));
            }
            Ok(out)
        }
        Some(len) => {
            out.total_bytes = len;
            if len < recorded_len {
                if job.live_path.is_some() {
                    live_rescue(&mut out)?;
                } else {
                    out.corrupt = Some(format!(
                        "{} (shorter than recorded in .checksums: {len} < {recorded_len} bytes)",
                        job.rel_file
                    ));
                }
                return Ok(out);
            }
            match prefix_crc32c(&job.staged_path, recorded_len)? {
                Some(c) if c == recorded_crc => {
                    out.verified = true;
                    out.verified_bytes = recorded_len;
                    out.partial = len > recorded_len;
                }
                Some(c) => {
                    out.corrupt = Some(format!(
                        "{} (prefix CRC mismatch vs .checksums: recorded {recorded_crc:08x} \
                         over {recorded_len} bytes, computed {c:08x})",
                        job.rel_file
                    ));
                }
                None => {
                    // Shrank underfoot between stat and read.
                    if job.live_path.is_some() {
                        live_rescue(&mut out)?;
                    } else {
                        out.corrupt = Some(format!(
                            "{} (shorter than recorded in .checksums: {len} < {recorded_len} bytes)",
                            job.rel_file
                        ));
                    }
                }
            }
            Ok(out)
        }
    }
}

/// Worker count for backup/verify parallelism.
///
/// The round-5 parallelization used rayon's global pool, which
/// defaults to one thread per core: on a live node an online backup
/// could saturate every core with CRC/SHA/copy work and starve
/// foreground INSERTs. Backups now run on a dedicated bounded pool:
/// `min(8, cores / 2)` workers (at least 2 when the host has ≥2
/// cores), so half the machine always stays available. The
/// `ESUYO_BACKUP_THREADS` environment variable overrides the count
/// (parsed as a positive integer, clamped to 1..=64; invalid or
/// zero values fall back to the default).
fn backup_thread_count(cores: usize, env_override: Option<&str>) -> usize {
    if let Some(n) = env_override
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
    {
        return n.min(64);
    }
    let default = (cores / 2).min(8);
    if cores >= 2 {
        default.max(2)
    } else {
        default.max(1)
    }
}

fn backup_pool() -> &'static rayon::ThreadPool {
    static POOL: std::sync::OnceLock<rayon::ThreadPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        let threads =
            backup_thread_count(cores, std::env::var("ESUYO_BACKUP_THREADS").ok().as_deref());
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("esuyo-backup-{i}"))
            .build()
            .expect("backup thread pool must build")
    })
}

/// Review-backup5 F4 (all-zero-columns gap): a sealed generation's
/// `.layout` records how many body rows the seal published. If it
/// records rows but NO column file carries any bytes (all
/// zero-length/missing, sidecar absent or regenerated over the
/// emptiness), the tree cannot be an honestly empty partition —
/// an empty seal records `body_rows = 0` and never trips this.
/// Compressed generations keep their bytes in encoded containers,
/// not raw column files, so they are exempt; an online staged
/// generation replaced underfoot (`gen_replaced`) is handled by
/// the live re-check, not here.
fn sealed_all_zero_columns_corrupt(
    root: &Path,
    meta: &PartitionSourceMeta,
    has_evidence: bool,
    gen_replaced: bool,
) -> Option<String> {
    if meta.compressed || gen_replaced || has_evidence || meta.schema_files.is_empty() {
        return None;
    }
    let part_root = root.join(&meta.part_rel);
    match crate::partition::LayoutDesc::read_from(&part_root) {
        Ok(Some(desc)) if desc.body_rows > 0 => Some(format!(
            "{} (sealed .layout records {} body rows but every column file is empty or missing)",
            slash_rel(&meta.part_rel),
            desc.body_rows
        )),
        Ok(_) => None,
        Err(e) => Some(format!(
            "{} (unreadable .layout: {e})",
            slash_rel(&meta.part_rel)
        )),
    }
}

/// Check every partition in the tree at `root` against its
/// `.checksums` sidecar: each recorded column file must be at least
/// its recorded (checkpointed) length with a matching prefix CRC32C,
/// and every schema-listed column file of a data-bearing partition
/// must be present. Coverage is accounted honestly: files verified
/// only over their recorded prefix (stale sidecar tails, post-cut
/// appends) and files with no sidecar entry count as partially
/// verified with their bytes in `total_bytes` but not
/// `verified_bytes` (round-5 MED-2).
///
/// `live_root` is `Some` for online backups, where `root` is the
/// staged snapshot tree: see [`check_source_file`] for the live
/// re-check rules. Offline backups (and verify/restore scans of a
/// stopped tree) pass `None` and are strict. Partitions without a
/// sidecar (never checkpointed) are unverified, not corruption —
/// unless a schema column file is missing from a partition that
/// carries data. Compressed generations' absent raw files are
/// never corruption.
///
/// File checks run in parallel (round-5 HIGH B: a sequential
/// byte-at-a-time scan of a multi-GiB tree dominated backup time).
fn scan_tree_source(root: &Path, live_root: Option<&Path>) -> OpsResult<SourceCheck> {
    use rayon::prelude::*;
    let mut check = SourceCheck::default();
    let metas = collect_partition_metas(root)?;
    // Metadata audit (issues #390/#395): the staged tree must pass the
    // same descriptor gate the offline path applies pre-copy —
    // symbol-dictionary CRC/shape, `.attrs` strict shape + trailer,
    // `.compression` manifest strict parse, `.layout`/`.parted` and
    // `.schema` identity — instead of shipping damaged metadata
    // because only column files were sidecar-checked. The staged
    // snapshot is self-consistent at its cut seq, so these checks
    // fire only on genuinely damaged descriptors.
    let (dict_len, sym_issues) = crate::partition::sym_dictionary_audit(root);
    check.corrupt.extend(sym_issues);
    let accepted_by_table = crate::partition::accepted_table_ids_by_table(root);
    let mut jobs: Vec<SourceFileJob> = Vec::new();
    for meta in &metas {
        if !meta.sidecar_present {
            check.unverified_partitions += 1;
        }
        if let Some(detail) = &meta.sidecar_malformed {
            check.corrupt.push(format!(
                "{} (malformed .checksums sidecar: {detail})",
                meta.sidecar_rel
            ));
        }
        if meta.schema_missing_data_bearing {
            // Issue #342: a data-bearing partition without `.schema`
            // is corrupt source, never an empty placeholder — strict
            // backups refuse it here instead of shipping it.
            check.corrupt.push(format!(
                "{} (missing .schema but partition carries data files)",
                slash_rel(&meta.part_rel)
            ));
        }
        let storage = root.join(&meta.storage_rel);
        // Data evidence for the schema-presence rule (see
        // `has_data_evidence` — a var offsets sentinel alone is not
        // evidence of rows).
        let entry_lengths: Vec<(String, u64)> = meta
            .entries
            .iter()
            .map(|(n, l, _)| (n.clone(), *l))
            .collect();
        let mut evidence_lengths = entry_lengths.clone();
        evidence_lengths.extend(meta.schema_files.iter().filter_map(|name| {
            fs::metadata(storage.join(name))
                .ok()
                .map(|m| (name.clone(), m.len()))
        }));
        let has_evidence = has_data_evidence(&meta.schema_files, &evidence_lengths);
        let gen_replaced = live_generation_replaced(meta, root, live_root);
        if let Some(c) = sealed_all_zero_columns_corrupt(root, meta, has_evidence, gen_replaced) {
            check.corrupt.push(c);
        }
        if !meta.schema.is_empty() {
            let part_root = root.join(&meta.part_rel);
            let cluster_cfg = meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| crate::partition::read_cluster_config(root, t));
            let accepted_fallback;
            let accepted_ids: &[u64] = match meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| accepted_by_table.get(t))
            {
                Some(ids) => ids,
                None => {
                    let table = meta
                        .part_rel
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("");
                    accepted_fallback = vec![crate::types::stable_table_id(table)];
                    &accepted_fallback
                }
            };
            let (meta_issues, _warns) = crate::partition::metadata_issues(
                &part_root,
                &storage,
                &meta.schema,
                dict_len,
                cluster_cfg.as_deref(),
                accepted_ids,
            );
            for issue in meta_issues {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                check.corrupt.push(format!("{where_} ({issue})"));
            }
        }
        let entry_map: std::collections::HashMap<&str, (u64, u32)> = meta
            .entries
            .iter()
            .map(|(n, l, c)| (n.as_str(), (*l, *c)))
            .collect();
        let mut names: Vec<String> = meta.schema_files.clone();
        for (name, _, _) in &meta.entries {
            if !meta.schema_files.iter().any(|s| s == name) {
                names.push(name.clone());
            }
        }
        for name in names {
            let rel_file = if meta.rel_dir.is_empty() {
                name.clone()
            } else {
                format!("{}/{}", meta.rel_dir, name)
            };
            jobs.push(SourceFileJob {
                staged_path: storage.join(&name),
                live_path: live_root.map(|live| live.join(&meta.storage_rel).join(&name)),
                entry: entry_map.get(name.as_str()).copied(),
                in_schema: meta.schema_files.iter().any(|s| s == &name),
                compressed: meta.compressed,
                has_evidence,
                live_gen_replaced: gen_replaced,
                rel_file,
            });
        }
    }
    let outcomes: Vec<OpsResult<FileOutcome>> =
        backup_pool().install(|| jobs.par_iter().map(check_source_file).collect());
    for outcome in outcomes {
        let outcome = outcome?;
        if outcome.verified {
            check.verified_files += 1;
        }
        if outcome.partial {
            check.partially_verified_files += 1;
        }
        check.verified_bytes += outcome.verified_bytes;
        check.total_bytes += outcome.total_bytes;
        if let Some(c) = outcome.corrupt {
            check.corrupt.push(c);
        }
    }
    check.corrupt.sort();
    check.corrupt.dedup();
    Ok(check)
}

/// Refuse a backup whose source failed its sidecar checks, unless
/// the operator explicitly allowed corrupt sources. The error names
/// every offending file.
fn refuse_corrupt_source(check: &SourceCheck, allow_corrupt: bool) -> OpsResult<()> {
    if !allow_corrupt && !check.corrupt.is_empty() {
        return Err(corrupt(format!(
            "backup refused: {} source file(s) failed their .checksums sidecar / metadata check \
             ({}); re-run with --allow-corrupt (SQL: ALLOW CORRUPT) to ship a backup \
             explicitly marked source_corrupt instead",
            check.corrupt.len(),
            check.corrupt.join("; ")
        )));
    }
    Ok(())
}

fn create_parent_dirs(path: &Path) -> OpsResult<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    Ok(())
}

/// Back up a **stopped** data directory `src` into `dest`.
///
/// Layout: `dest/data/…` holds a byte copy of the source tree and
/// `dest/.esuyo-backup-manifest` lists every directory and file —
/// files with size and CRC32C — plus a trailing manifest CRC over
/// all preceding lines. The copy is verified against the manifest
/// before this returns. `dest` must not exist or must be an empty
/// directory; a non-empty target is refused.
///
/// The source data-directory lock ([`crate::Database::lock_data_dir`])
/// is held for the whole run, so a backup against a directory a
/// server currently holds is refused up front instead of copying a
/// torn mix of live files. The root `.lock` file itself is lock
/// state and is never backed up.
pub fn backup_data_dir(src: &Path, dest: &Path) -> OpsResult<BackupReport> {
    backup_data_dir_allow_corrupt(src, dest, false)
}

/// [`backup_data_dir`] with an explicit corrupt-source policy: when
/// `allow_corrupt` is false (the default) a source column file that
/// fails its `.checksums` sidecar refuses the backup before any
/// destination bytes are written; when true the backup ships with
/// the failures recorded as manifest `source_corrupt` lines (plain
/// verify reports them, restore refuses them) instead of silently
/// presenting damaged data as a valid backup.
pub fn backup_data_dir_allow_corrupt(
    src: &Path,
    dest: &Path,
    allow_corrupt: bool,
) -> OpsResult<BackupReport> {
    let src_meta = fs::metadata(src).map_err(|e| {
        invalid(format!(
            "backup source {} is not accessible: {e}",
            src.display()
        ))
    })?;
    if !src_meta.is_dir() {
        return Err(invalid(format!(
            "backup source {} is not a directory",
            src.display()
        )));
    }
    check_no_overlap(src, dest, "backup source", "backup destination")?;
    // Exclusive destination lock (in-process + cross-process):
    // a concurrent backup to this destination is refused here.
    let _dest_lock = lock_backup_dest(dest)?;
    // Sweep only positively-provenanced staging siblings of this
    // exact destination (dead pid + valid marker; see
    // `cleanup_orphan_backup_staging`). The destination itself is
    // never swept: a pre-existing tree there is refused below,
    // untouched, whatever its shape.
    {
        let parent = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        cleanup_orphan_backup_staging(parent, dest);
    }
    ensure_target_available(dest)?;
    // Hold the source lock for the whole run (refuses while a
    // server holds it); taken only after the cheap refusals above
    // so a doomed run does not create `<src>/.lock` needlessly.
    let _lock_guard = lock_for_offline("back up", src)?;

    let (mut dirs, mut files) = collect_tree(src)?;
    // `.checksums` write-staging temps are never backup data (same
    // predicate as the Raft snapshot walk): a crash orphan would
    // otherwise ship in every offline backup forever.
    files.retain(|rel| {
        let name = rel.rsplit('/').next().unwrap_or(rel.as_str());
        !crate::partition::is_checksums_staging_name(name)
    });
    // Storage tiers: a tiered date's live copy sits in its tier root,
    // not under the hot root. The backup COLLAPSES tiers onto the hot
    // layout (restore lands everything in the target hot root; the
    // node-local placement/config files never travel). `sources_map`
    // maps each canonical rel to its actual source path.
    let tier_locations = crate::tiering::load_persisted_locations(src);
    let tier_roots = crate::tiering::load_persisted_tiers(src);
    let stale_hot_date = |rel: &str| -> bool {
        let first = rel.split('/').next().unwrap_or("");
        crate::types::Date::parse(first).is_ok()
            && tier_locations
                .get(&crate::types::Date::parse(first).expect("parsed above"))
                .is_some_and(|t| t != crate::tiering::HOT_TIER)
    };
    files.retain(|rel| !crate::tiering::is_tier_state_rel(rel) && !stale_hot_date(rel));
    dirs.retain(|rel| !stale_hot_date(rel));
    let mut sources_map: std::collections::BTreeMap<String, PathBuf> = files
        .iter()
        .map(|rel| {
            (
                rel.clone(),
                src.join(rel_path_from_slash(rel).expect("listed rel")),
            )
        })
        .collect();
    for (date, tier) in &tier_locations {
        if tier == crate::tiering::HOT_TIER {
            continue;
        }
        let Some(troot) = tier_roots.get(tier) else {
            return Err(invalid(format!(
                "partition {date} is placed in tier {tier:?} but that tier is not recorded \
                 in {}; refusing a backup that would silently omit it",
                src.join(crate::tiering::TIERS_FILE).display()
            )));
        };
        let ddir = troot.join(date.to_string());
        if !ddir.is_dir() {
            return Err(invalid(format!(
                "tier {tier:?} partition {date} is missing at {}; refusing an incomplete backup",
                ddir.display()
            )));
        }
        let (tdirs, tfiles) = collect_tree(&ddir)?;
        dirs.push(date.to_string());
        for d in tdirs {
            dirs.push(format!("{date}/{d}"));
        }
        for f in tfiles {
            let name = f.rsplit('/').next().unwrap_or(f.as_str());
            if crate::partition::is_checksums_staging_name(name) {
                continue;
            }
            let rel = format!("{date}/{f}");
            if !sources_map.contains_key(&rel) {
                files.push(rel.clone());
            }
            sources_map.insert(
                rel,
                ddir.join(rel_path_from_slash(&f).expect("listed tier rel")),
            );
        }
    }
    dirs.sort();
    dirs.dedup();
    files.sort();
    files.dedup();
    // MED / round-5 HIGH B: refuse to silently ship a source
    // whose column files fail their `.checksums` sidecars — but do
    // it without a second read pass. Sidecar/schema *metadata* is
    // collected up front (MISSING files and malformed sidecars are
    // known from the tree listing alone and refuse before any
    // destination bytes are written); prefix-CRC/shorter verdicts
    // are computed while copying each file (the same buffer feeds
    // the copy, the manifest hashes and the sidecar check) and a
    // strict-mode failure aborts with the partial destination
    // removed.
    let mut metas = collect_partition_metas(src)?;
    // Tiered partitions: collect their sidecar/schema metadata from
    // the tier root and re-prefix the rels onto the canonical hot
    // layout (`<date>/...`), matching `sources_map`/`files`.
    for (date, tier) in &tier_locations {
        if tier == crate::tiering::HOT_TIER {
            continue;
        }
        let Some(troot) = tier_roots.get(tier) else {
            continue;
        };
        let ddir = troot.join(date.to_string());
        if !ddir.is_dir() {
            continue;
        }
        for mut meta in collect_partition_metas(&ddir)? {
            meta.part_rel = PathBuf::from(date.to_string()).join(&meta.part_rel);
            meta.storage_rel = PathBuf::from(date.to_string()).join(&meta.storage_rel);
            meta.rel_dir = if meta.rel_dir.is_empty() {
                date.to_string()
            } else {
                format!("{date}/{}", meta.rel_dir)
            };
            meta.sidecar_rel = format!("{}/{}", meta.rel_dir, crate::partition::CHECKSUMS_FILE);
            metas.push(meta);
        }
    }
    let file_set: BTreeSet<&str> = files.iter().map(|s| s.as_str()).collect();
    let mut expect: BTreeMap<String, (u64, u32)> = BTreeMap::new();
    let mut schema_rels: BTreeSet<String> = BTreeSet::new();
    let mut pre_corrupt: Vec<String> = Vec::new();
    let mut unverified_partitions = 0usize;
    // Root-level metadata audit shared with `admin verify-data`
    // (symbol dictionary shape, `.repl_state` strictness, and each
    // `<table>.cluster`), minus the WAL-range cross-check (a backup
    // source need not carry its WAL). All of these are definitive
    // damage shapes on a stopped tree; none fires on a healthy one.
    let backup_dict_len = crate::partition::sym_dictionary_len(src);
    // `#table` identity acceptance is a whole-tree property shared
    // with `admin verify-data` (see `accepted_table_ids_by_table`).
    let accepted_by_table = crate::partition::accepted_table_ids_by_table(src);
    {
        let (_len, sym_issues) = crate::partition::sym_dictionary_audit(src);
        pre_corrupt.extend(sym_issues);
        pre_corrupt.extend(crate::partition::repl_state_issues(src, None));
        let mut seen_tables: Vec<String> = Vec::new();
        for meta in &metas {
            if let Some(table) = meta.part_rel.file_name().and_then(|n| n.to_str()) {
                if !seen_tables.iter().any(|t| t == table) {
                    seen_tables.push(table.to_string());
                    pre_corrupt.extend(crate::partition::cluster_file_issues(
                        src,
                        table,
                        Some(&meta.schema),
                    ));
                }
            }
        }
    }
    let join_rel = |rel_dir: &str, name: &str| -> String {
        if rel_dir.is_empty() {
            name.to_string()
        } else {
            format!("{rel_dir}/{name}")
        }
    };
    for meta in &metas {
        if !meta.sidecar_present {
            unverified_partitions += 1;
        }
        if let Some(detail) = &meta.sidecar_malformed {
            pre_corrupt.push(format!(
                "{} (malformed .checksums sidecar: {detail})",
                meta.sidecar_rel
            ));
        }
        if meta.schema_missing_data_bearing {
            pre_corrupt.push(format!(
                "{} (missing .schema but partition carries data files)",
                slash_rel(&meta.part_rel)
            ));
        }
        for (name, len, crc) in &meta.entries {
            let rel_file = join_rel(&meta.rel_dir, name);
            expect.insert(rel_file.clone(), (*len, *crc));
            if !file_set.contains(rel_file.as_str()) && !meta.compressed && *len > 0 {
                pre_corrupt.push(format!(
                    "{rel_file} (recorded in .checksums but missing from source)"
                ));
            }
        }
        // Actual storage dir: via `sources_map` for tiered partitions
        // (their files live outside `src`), else the hot path.
        let storage = meta
            .schema_files
            .iter()
            .map(|name| join_rel(&meta.rel_dir, name))
            .find_map(|rel| {
                sources_map
                    .get(&rel)
                    .and_then(|p| p.parent().map(|x| x.to_path_buf()))
            })
            .unwrap_or_else(|| src.join(&meta.storage_rel));
        let entry_lengths: Vec<(String, u64)> = meta
            .entries
            .iter()
            .map(|(n, l, _)| (n.clone(), *l))
            .collect();
        let mut evidence_lengths = entry_lengths.clone();
        evidence_lengths.extend(meta.schema_files.iter().filter_map(|name| {
            fs::metadata(storage.join(name))
                .ok()
                .map(|m| (name.clone(), m.len()))
        }));
        let has_evidence = has_data_evidence(&meta.schema_files, &evidence_lengths);
        if let Some(c) = sealed_all_zero_columns_corrupt(src, meta, has_evidence, false) {
            pre_corrupt.push(c);
        }
        // Offline (stopped-tree) length audit, shared with
        // `admin verify-data`, for partitions with NO `.checksums`
        // sidecar: every column must hold the same number of
        // complete rows, so a truncated column in a never-
        // checkpointed partition cannot be silently backed up as
        // if healthy. With a sidecar present the recorded lengths
        // already govern (shorter-than-recorded refuses here; a
        // column extended past a stale sidecar ships as partially
        // verified — the established MED-2 coverage contract), so
        // the length audit is not re-applied there. The online
        // staged-snapshot scan (`scan_tree_source`) deliberately
        // does not run this: a snapshot capture can legitimately
        // see staged-short files that its live-root re-check
        // rescues.
        if !meta.schema.is_empty() && !meta.sidecar_present {
            for issue in crate::partition::column_length_issues(&storage, &meta.schema) {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                pre_corrupt.push(format!("{where_} ({issue})"));
            }
        }
        // #468: a strict partition manifest certifies recorded
        // lengths/CRCs regardless of sidecar presence — verify the
        // certified prefix before shipping these bytes anywhere
        // (a torn certified column must refuse the backup, or be
        // recorded source_corrupt under allow_corrupt, never ship
        // as valid). The partition root is the storage dir's parent
        // for a generation directory.
        if !meta.schema.is_empty() && !meta.compressed {
            let part_actual = crate::partition::partition_root_of_storage(&storage);
            let manifest_verdict = (|| -> Result<(), String> {
                let cut = crate::manifest_recovery::prepare_boot_cut(
                    &part_actual,
                    &storage,
                    &meta.schema,
                    0,
                )
                .map_err(|e| e.to_string())?;
                match cut {
                    Some(cut) if cut.strict => crate::manifest_recovery::verify_boot_cut_prefix(
                        &cut,
                        &storage,
                        &meta.schema,
                    )
                    .map_err(|e| e.to_string()),
                    _ => Ok(()),
                }
            })();
            if let Err(issue) = manifest_verdict {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                pre_corrupt.push(format!("{where_} (certified manifest: {issue})"));
            }
        }
        // Offline metadata audit shared with `admin verify-data`
        // (`.attrs`/`.layout`/`.parted` damage, dictionary coverage):
        // applied regardless of sidecar presence — a stopped tree's
        // descriptors are complete, and the stale-sidecar append-only
        // shape above does not disturb any of these checks. A false
        // positive would block a healthy backup, so the audit only
        // fires on shapes the load paths treat as damage.
        if !meta.schema.is_empty() {
            let part_root = src.join(&meta.part_rel);
            let cluster_cfg = meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| crate::partition::read_cluster_config(src, t));
            // Same rule as `admin verify-data` (`metadata_issues` is
            // the single classifier): only META-class issues refuse
            // the backup. WARN-class shapes (e.g. a stale `.layout`
            // descriptor pair after ALTER ... DROP COLUMN) are ones
            // the engine loads cleanly, so they pass here exactly as
            // they pass verify-data — the two gates cannot disagree.
            // Genuine column damage in a sealed tree classifies
            // WARN here (consistent descriptor pair) and is then
            // refused by name by the copy's own sidecar verification.
            let accepted_fallback;
            let accepted_ids: &[u64] = match meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| accepted_by_table.get(t))
            {
                Some(ids) => ids,
                None => {
                    let table = meta
                        .part_rel
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("");
                    accepted_fallback = vec![crate::types::stable_table_id(table)];
                    &accepted_fallback
                }
            };
            let (meta_issues, _meta_warns) = crate::partition::metadata_issues(
                &part_root,
                &storage,
                &meta.schema,
                backup_dict_len,
                cluster_cfg.as_deref(),
                accepted_ids,
            );
            for issue in meta_issues {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                pre_corrupt.push(format!("{where_} ({issue})"));
            }
        }
        for name in &meta.schema_files {
            let rel_file = join_rel(&meta.rel_dir, name);
            if has_evidence
                && !meta.compressed
                && !file_set.contains(rel_file.as_str())
                && !expect.contains_key(&rel_file)
            {
                pre_corrupt.push(format!(
                    "{rel_file} (missing from source; listed in .schema)"
                ));
            } else if has_evidence
                && !meta.compressed
                && !expect.contains_key(&rel_file)
                && !name.ends_with(crate::types::VAR_BLOB_SUFFIX)
                && fs::metadata(storage.join(name))
                    .map(|m| m.len() == 0)
                    .unwrap_or(false)
            {
                // HIGH A: present-but-zero-length schema
                // column with no sidecar entry, beside data-bearing
                // siblings — truncation. Refused pre-copy (strict) or
                // marked (allow-corrupt) exactly like a missing file.
                // (`~var` blobs exempt: all-empty variable values are
                // legitimately 0 bytes; recorded-entry files are
                // caught by the during-copy shorter/prefix verdicts.)
                pre_corrupt.push(format!(
                    "{rel_file} (zero-length column file in a data-bearing partition; \
                     listed in .schema)"
                ));
            }
            schema_rels.insert(rel_file);
        }
    }
    pre_corrupt.sort();
    pre_corrupt.dedup();
    // The schema-stamp sentinel partition (1970.01.01) is
    // materialised empty at CREATE TABLE, but ts-less tables keep
    // real rows there, so its findings cannot simply be dropped.
    // However stamp findings are *pre-copy* evidence only: when
    // EVERY pre-copy finding sits under the stamp date, defer the
    // refusal until after the copy+sidecar pass. The during-copy
    // sidecar verdict (recorded length / CRC) then names the real
    // sealed corruption first — e.g. a probe truncating every
    // `qty` file in the tree (stamp placeholder included) must
    // refuse naming the sealed partition's sidecar mismatch, not
    // the stamp's zero-length placeholder siblings. The deferred
    // pre-copy findings (genuine missing/zero columns in a ts-less
    // table's epoch partition included) are still refused after
    // the copy loop when nothing during-copy fired.
    let only_stamp_findings = !allow_corrupt
        && !pre_corrupt.is_empty()
        && pre_corrupt
            .iter()
            .all(|c| rel_is_schema_stamp_partition(c.split('/').next()));
    if !only_stamp_findings {
        let pre_check = SourceCheck {
            corrupt: pre_corrupt.clone(),
            ..SourceCheck::default()
        };
        refuse_corrupt_source(&pre_check, allow_corrupt)?;
    }
    // Build into a hidden staging sibling and publish by rename:
    // any failure from here on (copy error, manifest write, the
    // post-write verify) removes only the staging tree, and a kill
    // leaves the destination absent/empty with a dead-pid staging
    // sibling the next run sweeps. Disarmed only after the verified
    // staging tree is renamed onto the destination.
    let staging = backup_staging_dir(dest);
    // Provenance first: if this run is killed, the marker is what
    // lets a retry sweep this staging tree — and only this tree.
    write_backup_staging_marker(&staging, dest)?;
    let mut partial_guard = PartialDestGuard::new(&staging);
    let data_root = staging.join(BACKUP_DATA_DIR);
    create_dir_0700(&data_root)?;
    set_dir_mode_0700(&staging);
    for rel in &dirs {
        create_dir_0700(&data_root.join(rel_path_from_slash(rel)?))?;
    }

    let mut manifest = Manifest {
        version: 4,
        kind: "offline".to_string(),
        dirs,
        ..Manifest::default()
    };
    let mut source = SourceCheck {
        unverified_partitions,
        ..SourceCheck::default()
    };
    // HIGH B: copy files in parallel. The fused
    // copy+prefix-verify pass is CPU-bound (CRC32C + SHA-256 per
    // byte) and the file set is independent per file; sequential
    // copying left every core but one idle on multi-GiB trees.
    // Verdicts, manifest order and coverage accounting are rendered
    // in file order afterwards, exactly as the sequential loop did:
    // the first error/corrupt entry in file order is reported, and
    // a strict-mode refusal still removes the whole destination.
    struct CopyOutcome {
        entry: ManifestEntry,
        corrupt: Option<String>,
        verified: bool,
        verified_bytes: u64,
        partial: bool,
        total_bytes: u64,
    }
    let outcomes: Vec<OpsResult<CopyOutcome>> = {
        use rayon::prelude::*;
        backup_pool().install(|| {
            files
                .par_iter()
            .map(|rel| -> OpsResult<CopyOutcome> {
let rel_path = rel_path_from_slash(rel)?;
                let from = sources_map
                    .get(rel.as_str())
                    .cloned()
                    .unwrap_or_else(|| src.join(&rel_path));
                let to = data_root.join(&rel_path);
                create_parent_dirs(&to)?;
                let mtime_ms = mtime_ms_of(&from);
                let expected = expect.get(rel.as_str());
                let prefix_len = expected.map(|(len, _)| *len).unwrap_or(0);
                let ((size, crc, sha256), prefix_crc) =
                    copy_file_crc_prefix(&from, &to, prefix_len)?;
                let mut outcome = CopyOutcome {
                    entry: ManifestEntry {
                        rel: rel.clone(),
                        size,
                        crc,
                        mtime_ms,
                        sha256,
                        referenced: false,
                    },
                    corrupt: None,
                    verified: false,
                    verified_bytes: 0,
                    partial: false,
                    total_bytes: 0,
                };
                if let Some((recorded_len, recorded_crc)) = expected {
                    outcome.total_bytes = size;
                    if size < *recorded_len {
                        outcome.corrupt = Some(format!(
                            "{rel} (shorter than recorded in .checksums: {size} < {recorded_len} bytes)"
                        ));
                    } else if prefix_crc == Some(*recorded_crc) {
                        outcome.verified = true;
                        outcome.verified_bytes = *recorded_len;
                        outcome.partial = size > *recorded_len;
                    } else {
                        outcome.corrupt = Some(format!(
                            "{rel} (prefix CRC mismatch vs .checksums: recorded {recorded_crc:08x} \
                             over {recorded_len} bytes, computed {:08x})",
                            prefix_crc.unwrap_or(0)
                        ));
                    }
                } else if schema_rels.contains(rel.as_str()) {
                    // Schema column with no sidecar entry (stale sidecar or
                    // no sidecar): shipped, but honestly not verified.
                    outcome.total_bytes = size;
                    outcome.partial = true;
                }
                Ok(outcome)
            })
            .collect()
        })
    };
    let mut corrupt_during: Vec<String> = Vec::new();
    for outcome in outcomes {
        let outcome = outcome?;
        if outcome.verified {
            source.verified_files += 1;
            source.verified_bytes += outcome.verified_bytes;
        }
        if outcome.partial {
            source.partially_verified_files += 1;
        }
        source.total_bytes += outcome.total_bytes;
        manifest.total_bytes += outcome.entry.size;
        if let Some(msg) = outcome.corrupt {
            if !allow_corrupt {
                // Strict mode: return the refusal; the staging
                // guard removes the partial staging tree on drop,
                // so a refused backup never masquerades as a tree
                // at the destination a later run must clean.
                // Include any deferred pre-copy findings alongside
                // the during-copy verdict that fired.
                let mut combined = pre_corrupt.clone();
                combined.push(msg);
                combined.sort();
                combined.dedup();
                let first = SourceCheck {
                    corrupt: combined,
                    ..SourceCheck::default()
                };
                let err = refuse_corrupt_source(&first, false)
                    .expect_err("non-empty corrupt list must refuse");
                return Err(err);
            }
            corrupt_during.push(msg);
        }
        manifest.files.push(outcome.entry);
    }
    let mut all_corrupt = pre_corrupt.clone();
    all_corrupt.extend(corrupt_during.iter().cloned());
    all_corrupt.sort();
    all_corrupt.dedup();
    if !allow_corrupt && !all_corrupt.is_empty() {
        // Deferred stamp-only pre-copy findings (nothing during-copy
        // fired): refuse now; the staging guard removes the partial
        // staging tree exactly like the during-copy strict path.
        let refusal = SourceCheck {
            corrupt: all_corrupt.clone(),
            ..SourceCheck::default()
        };
        let err =
            refuse_corrupt_source(&refusal, false).expect_err("non-empty corrupt list must refuse");
        // The staging guard removes the partial staging tree on drop.
        return Err(err);
    }
    manifest.source_corrupt = all_corrupt.clone();
    source.corrupt = all_corrupt;

    write_manifest(&staging, &manifest)?;
    tighten_tree_modes(&staging);
    // Verify what we just wrote before publishing it.
    let verify = verify_backup(&staging)?;
    publish_backup_staging(&staging, dest)?;
    partial_guard.disarm();
    Ok(BackupReport {
        dest: dest.to_path_buf(),
        files: verify.files,
        bytes: verify.bytes,
        wal_seq: None,
        term: None,
        manifest_sha256: verify.manifest_sha256.clone(),
        source_verified_files: source.verified_files,
        source_unverified_partitions: source.unverified_partitions,
        source_partially_verified_files: source.partially_verified_files,
        source_verified_bytes: source.verified_bytes,
        source_total_bytes: source.total_bytes,
        source_corrupt_files: source.corrupt.clone(),
    })
}

fn mtime_ms_of(path: &Path) -> u64 {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn write_manifest(backup_dir: &Path, manifest: &Manifest) -> OpsResult<()> {
    use std::io::Write;
    let v2 = manifest.version >= 2;
    let v3 = manifest.version >= 3;
    let mut body = String::new();
    body.push_str(&format!(
        "esuyo-backup\t{}\n",
        if manifest.version >= 4 {
            4
        } else if v3 {
            3
        } else if v2 {
            2
        } else {
            1
        }
    ));
    let created_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    body.push_str(&format!("created_unix_ms\t{created_ms}\n"));
    if v2 {
        if !manifest.kind.is_empty() {
            body.push_str(&format!("kind\t{}\n", manifest.kind));
        }
        if let Some(seq) = manifest.wal_seq {
            body.push_str(&format!("wal_seq\t{seq}\n"));
        }
        if let Some(term) = manifest.term {
            body.push_str(&format!("term\t{term}\n"));
        }
        if v3 {
            if !manifest.lineage_id.is_empty() {
                body.push_str(&format!("lineage\t{}\n", manifest.lineage_id));
            }
            if let Some(crc) = manifest.base_crc {
                body.push_str(&format!("base_crc\t{crc:08x}\n"));
            }
            if let Some(leader) = manifest.base_leader {
                body.push_str(&format!("base_leader\t{leader}\n"));
            }
            if !manifest.mode.is_empty() {
                body.push_str(&format!("mode\t{}\n", manifest.mode));
            }
            if !manifest.node_id.is_empty() {
                body.push_str(&format!("node\t{}\n", escape_rel(&manifest.node_id)));
            }
        }
        for t in &manifest.tables {
            body.push_str(&format!(
                "table\t{}\t{}\t{:08x}\n",
                escape_rel(&t.name),
                t.rows,
                t.crc
            ));
        }
        if let (Some(parent), Some(pcrc)) = (&manifest.incr_from, manifest.incr_from_crc) {
            body.push_str(&format!("incr_from\t{}\t{pcrc:08x}\n", escape_rel(parent)));
        }
        if v3 {
            for s in &manifest.source_corrupt {
                body.push_str(&format!("source_corrupt\t{}\n", escape_rel(s)));
            }
        }
    }
    for rel in &manifest.dirs {
        body.push_str(&format!("dir\t{}\n", escape_rel(rel)));
    }
    for f in &manifest.files {
        if v3 {
            let kw = if f.referenced { "reffile" } else { "file" };
            let sha = if f.sha256.is_empty() {
                "-".to_string()
            } else {
                f.sha256.clone()
            };
            body.push_str(&format!(
                "{kw}\t{:08x}\t{}\t{}\t{}\t{}\n",
                f.crc,
                f.size,
                f.mtime_ms,
                sha,
                escape_rel(&f.rel)
            ));
        } else if v2 {
            let kw = if f.referenced { "reffile" } else { "file" };
            body.push_str(&format!(
                "{kw}\t{:08x}\t{}\t{}\t{}\n",
                f.crc,
                f.size,
                f.mtime_ms,
                escape_rel(&f.rel)
            ));
        } else {
            body.push_str(&format!(
                "file\t{:08x}\t{}\t{}\n",
                f.crc,
                f.size,
                escape_rel(&f.rel)
            ));
        }
    }
    let manifest_crc = crc32c(body.as_bytes());
    if manifest.version >= 4 {
        // v4: the end line also carries a SHA-256 manifest digest
        // over every preceding line, so a rewrite that fixes only
        // the CRC32C fails verify here (per-file SHA-256 digests
        // remain the primary content check).
        let manifest_sha256 = sha256_hex(body.as_bytes());
        body.push_str(&format!(
            "end\t{}\t{}\t{:08x}\t{}\n",
            manifest.files.len(),
            manifest.total_bytes,
            manifest_crc,
            manifest_sha256
        ));
    } else {
        body.push_str(&format!(
            "end\t{}\t{}\t{:08x}\n",
            manifest.files.len(),
            manifest.total_bytes,
            manifest_crc
        ));
    }
    // Write-then-rename: a backup killed mid-write has no manifest
    // at all and is recognised as incomplete by verify/restore. The
    // manifest is the completion marker: it is renamed in last,
    // after every data file was fsynced, and the directory entries
    // are synced after the rename so a crash cannot resurrect a
    // state where the marker exists but its directory entry was
    // never durable (or vice versa for the backup directory).
    let path = backup_dir.join(BACKUP_MANIFEST_NAME);
    let tmp = backup_dir.join(format!(
        "{BACKUP_MANIFEST_NAME}.tmp-{}",
        unique_tmp_suffix()
    ));
    {
        let mut file = fs::File::create(&tmp)?;
        set_file_mode_0600(&tmp);
        file.write_all(body.as_bytes())?;
        backup_sync_check()?;
        file.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    set_file_mode_0600(&path);
    crate::partition::sync_dir_best_effort(backup_dir);
    if let Some(parent) = backup_dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        crate::partition::sync_dir_best_effort(parent);
    }
    Ok(())
}

fn parse_manifest(text: &str) -> OpsResult<Manifest> {
    let mut manifest = Manifest::default();
    let mut seen_files = BTreeSet::new();
    let mut seen_dirs = BTreeSet::new();
    let mut end_seen = false;
    // CRC covers every line before `end`, each with its newline.
    let mut crc_hasher = Crc32c::new();
    let mut lines = text.lines().peekable();
    let header = lines.next().ok_or_else(|| corrupt("empty manifest"))?;
    let version: u32 = match header.strip_prefix("esuyo-backup\t") {
        Some("1") => 1,
        Some("2") => 2,
        Some("3") => 3,
        Some("4") => 4,
        _ => return Err(corrupt(format!("bad manifest header {header:?}"))),
    };
    manifest.version = version;
    manifest.kind = "offline".to_string();
    crc_hasher.update(header.as_bytes());
    crc_hasher.update(b"\n");
    for line in lines {
        if end_seen {
            return Err(corrupt("trailing content after manifest end line"));
        }
        let fields: Vec<&str> = line.split('\t').collect();
        match fields.first().copied() {
            Some("created_unix_ms") => {
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("kind") if fields.len() == 2 => {
                manifest.kind = fields[1].to_string();
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("wal_seq") if fields.len() == 2 => {
                manifest.wal_seq = Some(
                    fields[1]
                        .parse()
                        .map_err(|_| corrupt(format!("bad wal_seq in manifest line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("term") if fields.len() == 2 => {
                manifest.term = Some(
                    fields[1]
                        .parse()
                        .map_err(|_| corrupt(format!("bad term in manifest line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("lineage") if fields.len() == 2 && version >= 3 => {
                manifest.lineage_id = fields[1].to_string();
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("base_crc") if fields.len() == 2 && version >= 3 => {
                manifest.base_crc = Some(
                    u32::from_str_radix(fields[1], 16)
                        .map_err(|_| corrupt(format!("bad base_crc in manifest line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("base_leader") if fields.len() == 2 && version >= 3 => {
                manifest.base_leader =
                    Some(fields[1].parse().map_err(|_| {
                        corrupt(format!("bad base_leader in manifest line {line:?}"))
                    })?);
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("mode") if fields.len() == 2 && version >= 3 => {
                manifest.mode = fields[1].to_string();
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("node") if fields.len() == 2 && version >= 3 => {
                manifest.node_id = unescape_rel(fields[1])?;
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("table") if fields.len() == 4 => {
                let name = unescape_rel(fields[1])?;
                let rows: u64 = fields[2]
                    .parse()
                    .map_err(|_| corrupt(format!("bad table rows in line {line:?}")))?;
                let crc = u32::from_str_radix(fields[3], 16)
                    .map_err(|_| corrupt(format!("bad table crc in line {line:?}")))?;
                manifest.tables.push(TableStat { name, rows, crc });
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("incr_from") if fields.len() == 3 => {
                manifest.incr_from = Some(unescape_rel(fields[1])?);
                manifest.incr_from_crc = Some(
                    u32::from_str_radix(fields[2], 16)
                        .map_err(|_| corrupt(format!("bad incr_from crc in line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("source_corrupt") if fields.len() == 2 && version >= 3 => {
                manifest.source_corrupt.push(unescape_rel(fields[1])?);
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("dir") if fields.len() == 2 => {
                let rel = unescape_rel(fields[1])?;
                rel_path_from_slash(&rel)?;
                if !seen_dirs.insert(rel.clone()) {
                    return Err(corrupt(format!("duplicate dir entry {rel:?}")));
                }
                manifest.dirs.push(rel);
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("file") | Some("reffile")
                if fields.len() == 4 || fields.len() == 5 || fields.len() == 6 =>
            {
                let referenced = fields[0] == "reffile";
                if referenced && fields.len() < 5 {
                    return Err(corrupt(format!("bad reffile line {line:?}")));
                }
                if fields.len() == 6 && version < 3 {
                    return Err(corrupt(format!("v3 file line in v{version} manifest")));
                }
                let crc = u32::from_str_radix(fields[1], 16)
                    .map_err(|_| corrupt(format!("bad crc in manifest line {line:?}")))?;
                let size: u64 = fields[2]
                    .parse()
                    .map_err(|_| corrupt(format!("bad size in manifest line {line:?}")))?;
                let (mtime_ms, sha256, rel_s) = if fields.len() == 6 {
                    (
                        fields[3]
                            .parse()
                            .map_err(|_| corrupt(format!("bad mtime in line {line:?}")))?,
                        if fields[4] == "-" {
                            String::new()
                        } else {
                            fields[4].to_string()
                        },
                        fields[5],
                    )
                } else if fields.len() == 5 {
                    (
                        fields[3]
                            .parse()
                            .map_err(|_| corrupt(format!("bad mtime in line {line:?}")))?,
                        String::new(),
                        fields[4],
                    )
                } else {
                    (0, String::new(), fields[3])
                };
                let rel = unescape_rel(rel_s)?;
                rel_path_from_slash(&rel)?;
                if rel == DATA_DIR_LOCK_NAME {
                    return Err(corrupt(format!(
                        "manifest lists the data-directory lock file {rel:?} as data"
                    )));
                }
                if !seen_files.insert(rel.clone()) {
                    return Err(corrupt(format!("duplicate file entry {rel:?}")));
                }
                manifest.total_bytes += size;
                manifest.files.push(ManifestEntry {
                    rel,
                    size,
                    crc,
                    mtime_ms,
                    sha256,
                    referenced,
                });
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("end") if fields.len() == 4 || fields.len() == 5 => {
                let nfiles: usize = fields[1].parse().map_err(|_| {
                    corrupt(format!("bad file count in manifest end line {line:?}"))
                })?;
                let total: u64 = fields[2].parse().map_err(|_| {
                    corrupt(format!("bad byte total in manifest end line {line:?}"))
                })?;
                let want_crc = u32::from_str_radix(fields[3], 16)
                    .map_err(|_| corrupt(format!("bad crc in manifest end line {line:?}")))?;
                if want_crc != crc_hasher.finish() {
                    return Err(corrupt("manifest CRC mismatch"));
                }
                manifest.crc = want_crc;
                if nfiles != manifest.files.len() || total != manifest.total_bytes {
                    return Err(corrupt("manifest end totals do not match entries"));
                }
                if fields.len() == 5 {
                    // Recorded SHA-256 manifest digest (v4; accepted
                    // on any version so a CRC-fixed rewrite that
                    // kept the digest field is still caught): it
                    // covers every byte before this end line, the
                    // same bytes the CRC above covers.
                    let want_sha = fields[4];
                    if want_sha.len() != 64 || !want_sha.chars().all(|c| c.is_ascii_hexdigit()) {
                        return Err(corrupt(format!("bad manifest sha256 in end line {line:?}")));
                    }
                    let body_end = text.rfind("\nend\t").map(|i| i + 1).unwrap_or(0);
                    let computed = sha256_hex(&text.as_bytes()[..body_end]);
                    if computed != want_sha {
                        return Err(corrupt(
                            "manifest SHA-256 mismatch: manifest body does not match \
                             its recorded digest",
                        ));
                    }
                    manifest.manifest_sha256 = want_sha.to_string();
                }
                end_seen = true;
            }
            _ => return Err(corrupt(format!("unrecognised manifest line {line:?}"))),
        }
    }
    if !end_seen {
        return Err(corrupt("manifest has no end line"));
    }
    Ok(manifest)
}

fn read_manifest(backup_dir: &Path) -> OpsResult<Manifest> {
    let path = backup_dir.join(BACKUP_MANIFEST_NAME);
    let text = fs::read_to_string(&path)
        .map_err(|e| corrupt(format!("cannot read manifest {}: {e}", path.display())))?;
    parse_manifest(&text)
}

/// One effective file of a (possibly incremental) backup, resolved
/// to the chain link whose `data/` tree physically holds it.
#[derive(Debug, Clone)]
struct EffectiveEntry {
    entry: ManifestEntry,
    source_backup: PathBuf,
}

/// A backup directory resolved through its incremental chain.
#[derive(Debug, Clone)]
struct ResolvedBackup {
    /// Leaf (this backup's own) manifest, with v2 metadata.
    leaf: Manifest,
    /// Effective file set (leaf view, references resolved).
    files: Vec<ManifestEntry>,
    /// Effective (rel -> holding backup) in the same order as `files`.
    sources: Vec<PathBuf>,
    dirs: Vec<String>,
    total_bytes: u64,
    /// Every link from leaf to root ancestor.
    chain: Vec<PathBuf>,
    /// Aggregated `source_corrupt` marks across the whole chain
    /// (sorted, deduped): any link taken allow-corrupt over a
    /// failing source marks the effective backup.
    source_corrupt: Vec<String>,
}

impl ResolvedBackup {
    fn effective_manifest(&self) -> Manifest {
        Manifest {
            version: self.leaf.version,
            kind: self.leaf.kind.clone(),
            wal_seq: self.leaf.wal_seq,
            term: self.leaf.term,
            lineage_id: self.leaf.lineage_id.clone(),
            base_crc: self.leaf.base_crc,
            base_leader: self.leaf.base_leader,
            mode: self.leaf.mode.clone(),
            node_id: self.leaf.node_id.clone(),
            tables: self.leaf.tables.clone(),
            incr_from: self.leaf.incr_from.clone(),
            incr_from_crc: self.leaf.incr_from_crc,
            crc: self.leaf.crc,
            manifest_sha256: self.leaf.manifest_sha256.clone(),
            source_corrupt: self.source_corrupt.clone(),
            dirs: self.dirs.clone(),
            files: self
                .files
                .iter()
                .map(|f| ManifestEntry {
                    referenced: false,
                    ..f.clone()
                })
                .collect(),
            total_bytes: self.total_bytes,
        }
    }
}

/// Resolve `backup_dir` through its incremental chain, refusing a
/// broken chain (missing parent, parent manifest CRC mismatch, a
/// referenced file the parent chain does not hold with the recorded
/// size/CRC, or a cycle) loudly.
fn resolve_chain(backup_dir: &Path) -> OpsResult<ResolvedBackup> {
    let mut chain_dirs: Vec<PathBuf> = Vec::new();
    let mut manifests: Vec<Manifest> = Vec::new();
    let mut visited: BTreeSet<PathBuf> = BTreeSet::new();
    let mut cur = backup_dir.to_path_buf();
    loop {
        let key = resolved_lexical(&cur);
        if !visited.insert(key) {
            return Err(corrupt(format!(
                "incremental backup chain has a cycle at {}",
                cur.display()
            )));
        }
        let manifest = read_manifest(&cur)?;
        let is_leaf = manifests.is_empty();
        let _ = is_leaf;
        let parent_ref = manifest.incr_from.clone();
        let parent_crc = manifest.incr_from_crc;
        chain_dirs.push(cur.clone());
        manifests.push(manifest);
        let Some(parent_s) = parent_ref else { break };
        let mut parent = PathBuf::from(&parent_s);
        if !parent.join(BACKUP_MANIFEST_NAME).is_file() {
            // Relocation fallback: a sibling with the parent's
            // directory name (its manifest CRC is still checked).
            if let Some(name) = parent.file_name() {
                let sibling = cur
                    .parent()
                    .map(|p| p.join(name))
                    .unwrap_or_else(|| parent.clone());
                if sibling.join(BACKUP_MANIFEST_NAME).is_file() {
                    parent = sibling;
                }
            }
        }
        if !parent.join(BACKUP_MANIFEST_NAME).is_file() {
            return Err(corrupt(format!(
                "broken incremental chain: parent backup {parent_s} of {} is missing",
                cur.display()
            )));
        }
        let parent_manifest = read_manifest(&parent)?;
        if let Some(want) = parent_crc {
            if parent_manifest.crc != want {
                return Err(corrupt(format!(
                    "broken incremental chain: parent {} manifest CRC mismatch (chain broken)",
                    parent.display()
                )));
            }
        }
        cur = parent;
    }
    // HIGH-3: the effective file set is EXACTLY the leaf manifest's
    // file list (each incremental records its own full live set).
    // Ancestor-only files — deleted between parent and child (DROP
    // TABLE, DELETE compaction, superseded generations) — must NOT
    // be materialised, or a restore resurrects them over the child's
    // live tree. `reffile` entries resolve to the holding ancestor:
    // the nearest link (root->leaf) whose manifest physically holds
    // the file with the recorded size/CRC/SHA-256. Directories are
    // likewise the leaf's own list.
    let leaf_manifest = manifests.first().cloned().unwrap_or_default();
    // Physical holders, root -> leaf (nearer links override).
    let mut holders: BTreeMap<String, EffectiveEntry> = BTreeMap::new();
    for (manifest, link_dir) in manifests.iter().rev().zip(chain_dirs.iter().rev()) {
        for f in &manifest.files {
            if !f.referenced {
                holders.insert(
                    f.rel.clone(),
                    EffectiveEntry {
                        entry: f.clone(),
                        source_backup: link_dir.clone(),
                    },
                );
            }
        }
    }
    let leaf_dir = chain_dirs.first().cloned().unwrap_or_default();
    let mut files = Vec::with_capacity(leaf_manifest.files.len());
    let mut sources = Vec::with_capacity(leaf_manifest.files.len());
    let mut total_bytes = 0u64;
    for f in &leaf_manifest.files {
        total_bytes += f.size;
        if f.referenced {
            match holders.get(&f.rel) {
                Some(existing)
                    if existing.entry.size == f.size
                        && existing.entry.crc == f.crc
                        && (f.sha256.is_empty()
                            || existing.entry.sha256.is_empty()
                            || existing.entry.sha256 == f.sha256) =>
                {
                    files.push(f.clone());
                    sources.push(existing.source_backup.clone());
                }
                _ => {
                    return Err(corrupt(format!(
                        "broken incremental chain: referenced file {:?} is not held \
                         by the parent chain with the recorded size/CRC",
                        f.rel
                    )));
                }
            }
        } else {
            files.push(f.clone());
            sources.push(leaf_dir.clone());
        }
    }
    let mut source_corrupt: Vec<String> = Vec::new();
    for m in &manifests {
        for s in &m.source_corrupt {
            if !source_corrupt.contains(s) {
                source_corrupt.push(s.clone());
            }
        }
    }
    source_corrupt.sort();
    Ok(ResolvedBackup {
        leaf: leaf_manifest,
        files,
        sources,
        dirs: {
            let leaf = manifests.first().cloned().unwrap_or_default();
            leaf.dirs
        },
        total_bytes,
        chain: chain_dirs,
        source_corrupt,
    })
}

/// Verify every link's physically present files (size + CRC, no
/// extras) and, for a single-link backup, the strict tree check.
fn verify_resolved(resolved: &ResolvedBackup) -> OpsResult<()> {
    if resolved.chain.len() == 1 {
        let data_root = resolved.chain[0].join(BACKUP_DATA_DIR);
        return verify_tree(&data_root, &resolved.leaf);
    }
    for link in &resolved.chain {
        let manifest = read_manifest(link)?;
        let data_root = link.join(BACKUP_DATA_DIR);
        if !data_root.is_dir() {
            return Err(corrupt(format!(
                "backup data directory {} is missing (broken chain)",
                data_root.display()
            )));
        }
        let mut expected: BTreeSet<String> = BTreeSet::new();
        for f in manifest.files.iter().filter(|f| !f.referenced) {
            expected.insert(f.rel.clone());
            let p = data_root.join(rel_path_from_slash(&f.rel)?);
            let meta = fs::metadata(&p).map_err(|e| {
                corrupt(format!(
                    "missing file {:?} in {}: {e} (broken chain)",
                    f.rel,
                    data_root.display()
                ))
            })?;
            if !meta.is_file() || meta.len() != f.size {
                return Err(corrupt(format!(
                    "size mismatch for {:?} in {} (broken chain)",
                    f.rel,
                    data_root.display()
                )));
            }
            let (size, crc, sha) = file_crc(&p)?;
            if size != f.size || crc != f.crc {
                return Err(corrupt(format!(
                    "CRC mismatch for {:?} in {} (broken chain)",
                    f.rel,
                    data_root.display()
                )));
            }
            if !f.sha256.is_empty() && sha != f.sha256 {
                return Err(corrupt(format!(
                    "SHA-256 mismatch for {:?} in {} (broken chain)",
                    f.rel,
                    data_root.display()
                )));
            }
        }
        let (_dirs, present) = collect_tree(&data_root)
            .map_err(|e| corrupt(format!("cannot walk backup tree: {e}")))?;
        for f in &present {
            if !expected.contains(f) {
                return Err(corrupt(format!(
                    "unexpected file {f:?} in backup tree {}",
                    data_root.display()
                )));
            }
        }
    }
    Ok(())
}

/// Check every manifest entry against the tree at `data_root`, and
/// reject unexpected extra files/directories.
fn verify_tree(data_root: &Path, manifest: &Manifest) -> OpsResult<()> {
    if !data_root.is_dir() {
        return Err(corrupt(format!(
            "backup data directory {} is missing",
            data_root.display()
        )));
    }
    for rel in &manifest.dirs {
        let p = data_root.join(rel_path_from_slash(rel)?);
        let meta =
            fs::metadata(&p).map_err(|e| corrupt(format!("missing directory {rel:?}: {e}")))?;
        if !meta.is_dir() {
            return Err(corrupt(format!("manifest dir {rel:?} is not a directory")));
        }
    }
    let mut expected_files = BTreeSet::new();
    let mut hash_jobs: Vec<(&ManifestEntry, PathBuf)> = Vec::with_capacity(manifest.files.len());
    for f in &manifest.files {
        expected_files.insert(f.rel.clone());
        let p = data_root.join(rel_path_from_slash(&f.rel)?);
        let meta =
            fs::metadata(&p).map_err(|e| corrupt(format!("missing file {:?}: {e}", f.rel)))?;
        if !meta.is_file() {
            return Err(corrupt(format!(
                "manifest file {:?} is not a regular file",
                f.rel
            )));
        }
        if meta.len() != f.size {
            return Err(corrupt(format!(
                "size mismatch for {:?}: manifest {}, on disk {}",
                f.rel,
                f.size,
                meta.len()
            )));
        }
        hash_jobs.push((f, p));
    }
    // HIGH B: hash files in parallel (the post-write verify
    // of a multi-GiB backup otherwise re-reads the whole tree
    // CRC+SHA256-serially, dominating backup wall time). Verdicts
    // are still rendered in manifest order: the first error or
    // mismatch in file order is the one reported, exactly as the
    // sequential loop did.
    use rayon::prelude::*;
    let hashed: Vec<OpsResult<FileHash>> =
        backup_pool().install(|| hash_jobs.par_iter().map(|(_, p)| file_crc(p)).collect());
    for ((f, _), result) in hash_jobs.iter().zip(hashed) {
        let (size, crc, sha) = result?;
        if size != f.size || crc != f.crc {
            return Err(corrupt(format!(
                "CRC mismatch for {:?}: manifest {:08x} ({} bytes), computed {:08x} ({} bytes)",
                f.rel, f.crc, f.size, crc, size
            )));
        }
        if !f.sha256.is_empty() && sha != f.sha256 {
            return Err(corrupt(format!(
                "SHA-256 mismatch for {:?}: content does not match the manifest hash",
                f.rel
            )));
        }
    }
    // No extras: anything on disk must be listed.
    let (dirs, files) =
        collect_tree(data_root).map_err(|e| corrupt(format!("cannot walk backup tree: {e}")))?;
    let expected_dirs: BTreeSet<&str> = manifest.dirs.iter().map(|s| s.as_str()).collect();
    for d in &dirs {
        if !expected_dirs.contains(d.as_str()) {
            return Err(corrupt(format!(
                "unexpected directory {d:?} in backup tree"
            )));
        }
    }
    for f in &files {
        if !expected_files.contains(f) {
            return Err(corrupt(format!("unexpected file {f:?} in backup tree")));
        }
    }
    Ok(())
}

/// Schema-presence scan over a backup's *effective* file set
/// (round-5 HIGH A): every column listed in a partition's `.schema`
/// must have its file in the effective set (through the partition's
/// `CURRENT` generation, compressed generations exempt), when the
/// partition carries data evidence (a non-empty column file or a
/// sidecar entry recording bytes). This catches backups taken
/// before the online missing-column fix — whose manifests are
/// self-consistent and carry no `source_corrupt` mark — at plain
/// verify and at restore, before any target is touched. Pure
/// metadata over the resolved chain: no column bytes are read
/// beyond schemas/sidecars.
fn scan_effective_missing_columns(resolved: &ResolvedBackup) -> OpsResult<Vec<String>> {
    let mut by_rel: BTreeMap<String, (u64, PathBuf)> = BTreeMap::new();
    for (f, src) in resolved.files.iter().zip(resolved.sources.iter()) {
        by_rel.insert(
            f.rel.clone(),
            (
                f.size,
                src.join(BACKUP_DATA_DIR).join(rel_path_from_slash(&f.rel)?),
            ),
        );
    }
    let join_rel = |dir: &str, name: &str| -> String {
        if dir.is_empty() {
            name.to_string()
        } else {
            format!("{dir}/{name}")
        }
    };
    let mut missing = Vec::new();
    let schema_rels: Vec<String> = by_rel
        .keys()
        .filter(|r| r.as_str() == ".schema" || r.ends_with("/.schema"))
        .cloned()
        .collect();
    for schema_rel in schema_rels {
        let part_rel = schema_rel
            .strip_suffix(".schema")
            .map(|s| s.strip_suffix('/').unwrap_or(s))
            .unwrap_or("")
            .to_string();
        let Some((_, schema_path)) = by_rel.get(&schema_rel) else {
            continue;
        };
        let Ok(schema) = crate::types::read_schema_file(schema_path) else {
            continue;
        };
        let mut storage_rel = part_rel.clone();
        if let Some((_, current_path)) = by_rel.get(&join_rel(&part_rel, "CURRENT")) {
            if let Ok(text) = fs::read_to_string(current_path) {
                let name = text.trim();
                if crate::partition::is_generation_name(name) {
                    storage_rel = join_rel(&part_rel, name);
                }
            }
        }
        if by_rel.contains_key(&join_rel(&storage_rel, crate::compress::MANIFEST_FILE_NAME)) {
            continue; // compressed generation: raw files legitimately absent
        }
        let schema_files = schema_column_files(&schema);
        let entries: Vec<(String, u64, u32)> = by_rel
            .get(&join_rel(&storage_rel, crate::partition::CHECKSUMS_FILE))
            .and_then(|(_, p)| fs::read(p).ok())
            .and_then(|b| crate::partition::parse_checksums(&b).ok())
            .unwrap_or_default();
        let entry_lengths: Vec<(String, u64)> =
            entries.iter().map(|(n, l, _)| (n.clone(), *l)).collect();
        let mut evidence_lengths = entry_lengths.clone();
        evidence_lengths.extend(schema_files.iter().filter_map(|name| {
            by_rel
                .get(&join_rel(&storage_rel, name))
                .map(|(size, _)| (name.clone(), *size))
        }));
        let has_evidence = has_data_evidence(&schema_files, &evidence_lengths);
        if !has_evidence {
            continue;
        }
        for name in &schema_files {
            let rel_file = join_rel(&storage_rel, name);
            match by_rel.get(&rel_file) {
                None => {
                    missing.push(format!(
                        "{rel_file} (missing from backup; listed in .schema)"
                    ));
                }
                // HIGH A: a zero-length column is truncation
                // when its sidecar entry records bytes, or (with no
                // entry covering it) when sibling evidence proves the
                // partition carries rows. A recorded 0 is decisive
                // the other way: legitimately empty partitions carry
                // 0-byte column files beside a sidecar recording 0.
                Some((0, _))
                    if !name.ends_with(crate::types::VAR_BLOB_SUFFIX)
                        && match entries.iter().find(|(n, _, _)| n == name) {
                            Some((_, recorded, _)) => *recorded > 0,
                            None => has_evidence,
                        } =>
                {
                    missing.push(format!(
                        "{rel_file} (zero-length in backup; listed in .schema)"
                    ));
                }
                Some(_) => {}
            }
        }
    }
    // Issue #342: a manifest-consistent backup can also lose the
    // `.schema` itself. Discover candidate partitions from the
    // manifest's own file rels (`<date>/<table>/...`) and flag any
    // `<date>/<table>` carrying data evidence (CURRENT, a `.layout`
    // naming rows, a `.checksums` recording bytes, a compression
    // manifest, or a non-staging data file at the partition root or
    // in a `gen-*` generation) whose `.schema` is not in the backup.
    // Staging-only and descriptor-only partitions carry none of this
    // evidence and stay unflagged (empty placeholders pass).
    {
        let mut carrying: BTreeSet<String> = BTreeSet::new();
        for rel in by_rel.keys() {
            let parts: Vec<&str> = rel.split('/').collect();
            if parts.len() < 3 {
                continue;
            }
            if crate::types::Date::parse(parts[0]).is_err() {
                continue;
            }
            if parts.iter().any(|c| {
                c.starts_with(".seg-")
                    || c.starts_with(".copy-tmp-")
                    || c.starts_with(".alter-tmp-")
                    || c.contains(".alter-tmp")
            }) {
                continue;
            }
            let part = format!("{}/{}", parts[0], parts[1]);
            let fname = parts[parts.len() - 1];
            let evidence = match fname {
                "CURRENT" => true,
                ".layout" => {
                    let path = by_rel[rel].1.clone();
                    match crate::partition::LayoutDesc::read_from(path.parent().unwrap_or(&path)) {
                        Ok(Some(desc)) => desc.body_rows > 0,
                        Ok(None) => false,
                        Err(_) => true,
                    }
                }
                ".checksums" => {
                    let path = by_rel[rel].1.clone();
                    match fs::read(&path)
                        .ok()
                        .and_then(|b| crate::partition::parse_checksums(&b).ok())
                    {
                        Some(entries) => entries.iter().any(|(_, len, _)| *len > 0),
                        None => true,
                    }
                }
                _ => {
                    !fname.starts_with('.')
                        && !fname.ends_with(".parted")
                        && !fname.ends_with(".gidx")
                        && !fname.ends_with(".sidx")
                        && !fname.ends_with(".tmp")
                }
            };
            if evidence {
                carrying.insert(part);
            }
        }
        for part in carrying {
            if !by_rel.contains_key(&format!("{part}/.schema")) {
                missing.push(format!(
                    "{part}/.schema (missing from backup; partition carries data files)"
                ));
            }
        }
    }
    missing.sort();
    missing.dedup();
    Ok(missing)
}

/// Verify a backup directory: manifest well-formed (including its
/// CRC), every listed file present with matching size and CRC32C,
/// and no unexpected extra files.
///
/// This is a pure read — it takes no data-directory lock (a backup
/// directory is not a live data directory) and writes nothing, not
/// even a `.lock` file. It is therefore safe to run at any time,
/// including while a server runs on the original data directory.
pub fn verify_backup(backup_dir: &Path) -> OpsResult<VerifyReport> {
    let resolved = resolve_chain(backup_dir)?;
    verify_resolved(&resolved)?;
    // HIGH A: a backup whose effective set lacks a
    // schema-listed column file is refused even when it carries no
    // `source_corrupt` mark (pre-fix online backups). Missing
    // columns already covered by a mark keep the marked-backup
    // contract (Ok report + marks; CLI exits 1, deep verify and
    // strict restore refuse).
    let missing_columns = scan_effective_missing_columns(&resolved)?;
    let unmarked: Vec<&String> = missing_columns
        .iter()
        .filter(|m| {
            let rel = m.split(" (").next().unwrap_or(m.as_str());
            !resolved
                .source_corrupt
                .iter()
                .any(|s| s.starts_with(&format!("{rel} (")))
        })
        .collect();
    if !unmarked.is_empty() {
        return Err(corrupt(format!(
            "verify refused: backup is missing {} schema column file(s) \
             ({}); the backup does not contain every column its .schema lists",
            unmarked.len(),
            unmarked
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join("; ")
        )));
    }
    // Integrity level actually enforced above: SHA-256 only when
    // every effective file carries a recorded digest and every
    // chain link's physically held files do too. Anything else
    // (v1/v2 manifests, a v3 entry shipped with `-` for its digest,
    // a legacy parent link in an incremental chain) verified on
    // CRC32C alone and is reported as such, never silently.
    let mut sha256_all =
        resolved.leaf.version >= 3 && resolved.files.iter().all(|f| !f.sha256.is_empty());
    if sha256_all {
        for link in &resolved.chain {
            let link_manifest = read_manifest(link)?;
            if link_manifest
                .files
                .iter()
                .filter(|f| !f.referenced)
                .any(|f| f.sha256.is_empty())
            {
                sha256_all = false;
                break;
            }
        }
    }
    let manifest_sha256 = fs::read(backup_dir.join(BACKUP_MANIFEST_NAME))
        .map(|b| sha256_hex(&b))
        .unwrap_or_default();
    Ok(VerifyReport {
        src: backup_dir.to_path_buf(),
        files: resolved.files.len(),
        bytes: resolved.total_bytes,
        wal_seq: resolved.leaf.wal_seq,
        term: resolved.leaf.term,
        integrity: if sha256_all {
            "sha256".to_string()
        } else {
            "legacy_crc_only".to_string()
        },
        manifest_sha256,
        kind: if resolved.leaf.kind.is_empty() {
            "offline".to_string()
        } else {
            resolved.leaf.kind.clone()
        },
        source_corrupt: resolved.source_corrupt.clone(),
        missing_columns,
    })
}

/// Restore a verified backup `src_backup` into `dest` (a data
/// directory). The backup is fully verified before the target is
/// touched; `dest` must not exist or must be an empty directory —
/// a non-empty target is refused. After copying, the restored tree
/// is verified again against the manifest.
///
/// The target data-directory lock is held for the whole run, so a
/// restore into a directory a server currently holds is refused.
/// On any failure after the target was touched, everything the
/// restore created is removed — a target created by the restore is
/// deleted outright, and a pre-existing empty directory is emptied
/// again — so no half-restored tree a server could open as valid
/// is left behind.
pub fn restore_backup(src_backup: &Path, dest: &Path) -> OpsResult<RestoreReport> {
    restore_backup_allow_corrupt(src_backup, dest, false)
}

/// [`restore_backup`] with an explicit corrupt-source policy: a
/// backup marked `source_corrupt` (taken allow-corrupt over a source
/// whose column files failed their `.checksums` sidecars) is refused
/// before the target is touched unless `allow_corrupt` is set.
pub fn restore_backup_allow_corrupt(
    src_backup: &Path,
    dest: &Path,
    allow_corrupt: bool,
) -> OpsResult<RestoreReport> {
    restore_backup_inner(src_backup, dest, None, allow_corrupt)
}

/// Issue #334: refuse a restored tree that fails offline data
/// verification. A backup whose captured files do not form a clean
/// data tree (missing generation files, columns shorter than their
/// checksum sidecars, unequal column lengths, corrupt descriptors)
/// must never be reported as a successful restore — the manifest
/// CRCs only prove the backup faithfully contains its (possibly
/// short) captured bytes, not that those bytes are a complete tree.
/// Partitions with no checksum sidecar yet are `unprotected`, not
/// corrupt, and do not fail this check.
fn verify_restored_tree_clean(dest: &Path) -> OpsResult<()> {
    let reports = crate::partition::verify_data_dir(dest).map_err(|e| {
        corrupt(format!(
            "restored-tree verification could not run on {}: {e}",
            dest.display()
        ))
    })?;
    let mut bad: Vec<String> = Vec::new();
    for (part_root, report) in &reports {
        if report.is_clean() {
            continue;
        }
        let detail = report.corruption().unwrap_or_else(|| {
            let mut parts: Vec<String> = Vec::new();
            parts.extend(report.length_issues.iter().cloned());
            parts.extend(report.wal_issues.iter().cloned());
            parts.extend(report.meta_issues.iter().cloned());
            for (col, status) in &report.columns {
                let label = status.label();
                if label != "ok" && label != "ok-prefix" {
                    parts.push(format!("{col}: {label}"));
                }
            }
            if parts.is_empty() {
                parts.push("fails verify-data".to_string());
            }
            parts.join("; ")
        });
        bad.push(format!("{}: {detail}", part_root.display()));
    }
    if !bad.is_empty() {
        return Err(corrupt(format!(
            "restored tree fails verify-data in {} partition(s) ({}); \
             refusing to report success for a backup that does not \
             contain a clean, complete data tree",
            bad.len(),
            bad.join("; ")
        )));
    }
    Ok(())
}

/// Restore implementation. `fail_after` is a test hook: when set,
/// fail with an injected error immediately after copying the file
/// at that index, to exercise the midway-failure cleanup.
fn restore_backup_inner(
    src_backup: &Path,
    dest: &Path,
    fail_after: Option<usize>,
    allow_corrupt: bool,
) -> OpsResult<RestoreReport> {
    check_no_overlap(src_backup, dest, "backup source", "restore destination")?;
    // Verify first: a corrupt backup must not create/modify the target.
    let resolved = resolve_chain(src_backup)?;
    if !allow_corrupt && !resolved.source_corrupt.is_empty() {
        return Err(corrupt(format!(
            "restore refused: backup is marked source_corrupt ({} source file(s) failed \
             their .checksums sidecar checks at backup time: {}); restore with \
             --allow-corrupt to proceed anyway",
            resolved.source_corrupt.len(),
            resolved.source_corrupt.join("; ")
        )));
    }
    verify_resolved(&resolved)?;
    // HIGH A: refuse an unmarked backup missing a
    // schema-listed column file before the target is touched
    // (marked backups are refused above unless allow-corrupt).
    if !allow_corrupt {
        let missing_columns = scan_effective_missing_columns(&resolved)?;
        if !missing_columns.is_empty() {
            return Err(corrupt(format!(
                "restore refused: backup is missing {} schema column file(s) ({}); \
                 the backup does not contain every column its .schema lists",
                missing_columns.len(),
                missing_columns.join("; ")
            )));
        }
    }
    for link in &resolved.chain {
        check_no_overlap(link, dest, "backup source", "restore destination")?;
    }
    let manifest = resolved.effective_manifest();

    match fs::metadata(dest) {
        Ok(m) if !m.is_dir() => {
            return Err(invalid(format!(
                "target {} exists and is not a directory",
                dest.display()
            )));
        }
        _ => {}
    }
    let dest_existed = dest.exists();
    let lock_preexisted = dest.join(DATA_DIR_LOCK_NAME).exists();
    // Hold the target lock for the whole run (refuses while a
    // server holds it), then re-check emptiness under the lock:
    // a server that started on an empty target after the backup
    // was verified is caught here, and the lock file just created
    // does not count as target content.
    let lock_guard = lock_for_offline("restore into", dest)?;
    if let Err(e) = ensure_restore_target_available(dest) {
        // Refused non-empty target: put it back exactly as found
        // (drop the lock first so the lock file can be removed).
        drop(lock_guard);
        if !lock_preexisted {
            let _ = fs::remove_file(dest.join(DATA_DIR_LOCK_NAME));
        }
        return Err(e);
    }

    let result = (|| -> OpsResult<()> {
        fs::create_dir_all(dest)?;
        for rel in &manifest.dirs {
            fs::create_dir_all(dest.join(rel_path_from_slash(rel)?))?;
        }
        for (idx, f) in manifest.files.iter().enumerate() {
            let from = resolved.sources[idx]
                .join(BACKUP_DATA_DIR)
                .join(rel_path_from_slash(&f.rel)?);
            let to = dest.join(rel_path_from_slash(&f.rel)?);
            create_parent_dirs(&to)?;
            let (size, crc, sha) = copy_file_crc(&from, &to)?;
            if size != f.size || crc != f.crc || (!f.sha256.is_empty() && sha != f.sha256) {
                return Err(corrupt(format!(
                    "copy of {:?} did not match the manifest",
                    f.rel
                )));
            }
            if fail_after == Some(idx) {
                return Err(corrupt("injected restore failure (test hook)"));
            }
        }
        verify_tree(dest, &manifest)?;
        // Issue #334: the copied tree must also pass offline data
        // verification (verify-data) before success is reported.
        // Skipped only on the explicit allow-corrupt path, which
        // already requires the operator to opt into a marked backup.
        if !allow_corrupt {
            verify_restored_tree_clean(dest)?;
        }
        // #405 step 405-3: an online/incremental backup's restored
        // tree carries the live BASE header for its cut — the
        // exact base LogId `(wal_seq, term, base_leader)` from the
        // backup manifest (absent leader → 0, the §2.4 legacy/
        // manual rule). Written inside this closure so a failure
        // takes the same whole-tree cleanup as any other restore
        // failure, and before the directory sync below so the
        // header's entry is journaled with the rest of the tree.
        // Offline backups (`wal_seq` absent) seed nothing, exactly
        // as for `.repl_state` below.
        if let Some(wal_seq) = manifest.wal_seq {
            write_restored_base_header(
                dest,
                wal_seq,
                manifest.term.unwrap_or(1),
                manifest.base_leader.unwrap_or(0),
            )?;
        }
        // Issue #418 audit: the copied tree's directory entries were
        // never journaled — a power loss after a successful restore
        // could drop whole date directories. Sync every directory
        // deepest-first (and the destination's own entry when this
        // restore created it) before reporting success.
        crate::partition::sync_tree_dirs(dest).map_err(partition_io)?;
        if !dest_existed {
            if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
                crate::partition::sync_dir(parent).map_err(partition_io)?;
            }
        }
        Ok(())
    })();
    if let Err(e) = result {
        // Remove everything the restore created. The lock guard is
        // dropped first so its `.lock` file can be removed too
        // (required on Windows).
        drop(lock_guard);
        if dest_existed {
            cleanup_failed_restore(dest);
            if !lock_preexisted {
                let _ = fs::remove_file(dest.join(DATA_DIR_LOCK_NAME));
            }
        } else {
            let _ = fs::remove_dir_all(dest);
        }
        return Err(e);
    }
    // MED-3/HIGH-7: an online/incremental backup carries a WAL cut
    // position the restored tree must report as its applied seq
    // (snapshot-equivalent log base). Seed `.repl_state` AFTER the
    // tree verifies (the seeded file is not backup data): applied /
    // synced / seal / last-write all sit at `wal_seq`, and the
    // snapshot-base identity (`snap_base_*`) lets a Raft node
    // bootstrapped from this tree seed its log base at the same
    // point (see `seed_backup_log_base` in `repl/raft.rs`). Mode
    // and node-id lines are deliberately omitted: the opening
    // configuration supplies them, so the same restored tree can
    // boot in manual mode, as a Raft member with fresh ids, or
    // standalone. Offline backups (no `wal_seq`) seed nothing.
    if let Some(wal_seq) = manifest.wal_seq {
        write_seeded_repl_state(
            dest,
            wal_seq,
            manifest.term.unwrap_or(1),
            manifest.base_crc,
            &manifest.lineage_id,
        )?;
        tighten_tree_modes(dest);
    }
    let manifest_sha256 = fs::read(src_backup.join(BACKUP_MANIFEST_NAME))
        .map(|b| sha256_hex(&b))
        .unwrap_or_default();
    Ok(RestoreReport {
        dest: dest.to_path_buf(),
        files: manifest.files.len(),
        bytes: manifest.total_bytes,
        wal_seq: manifest.wal_seq,
        manifest_sha256,
    })
}

/// Write the restored tree's live `wal/BASE` header (#405 step
/// 405-3): the exact base LogId `(seq, term, leader)` of the
/// backup cut, published durably (`write_live_base_header`:
/// staging + fsync + rename + dirsync) before the restore reports
/// success. No startup code repairs the floor afterwards: opening
/// the tree floors the WAL at `seq + 1` from this header alone,
/// and `seed_backup_log_base` reads the leader from it instead of
/// fabricating one. The wal dir is created when the copied tree
/// carries none (online backups ship no WAL).
fn write_restored_base_header(dest: &Path, seq: u64, term: u64, leader: u64) -> OpsResult<()> {
    let wal_dir = dest.join("wal");
    fs::create_dir_all(&wal_dir)?;
    crate::repl::log::write_live_base_header(&wal_dir, seq, term, leader)
        .map_err(|e| invalid(format!("restore: cannot write WAL base header: {e}")))?;
    Ok(())
}

/// Write a seeded `.repl_state` (MED-3/HIGH-7) describing a tree
/// whose data is complete through `applied_seq`: no WAL segments
/// are written (the next record appended by any mode starts at
/// `applied_seq + 1` via the WAL BASE header the restore writes
/// alongside — see `write_restored_base_header`).
/// `base_crc`/`lineage_id` may be empty (legacy v2 backups).
pub(crate) fn write_seeded_repl_state(
    dest: &Path,
    applied_seq: u64,
    term: u64,
    base_crc: Option<u32>,
    lineage_id: &str,
) -> OpsResult<()> {
    let mut body = format!(
        "role=standalone\nterm={term}\napplied_seq={applied_seq}\nsynced_seq={applied_seq}\nseal_synced_seq={applied_seq}\nlast_write_seq={applied_seq}\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\nneeds_snapshot_reason=\n"
    );
    if applied_seq > 0 {
        body.push_str(&format!(
            "snap_base_seq={applied_seq}\nsnap_base_term={term}\n"
        ));
        if let Some(crc) = base_crc {
            body.push_str(&format!("snap_base_crc={crc:08x}\n"));
        }
    }
    if !lineage_id.is_empty() {
        body.push_str(&format!("lineage_id={lineage_id}\n"));
    }
    // #397 Step 1c (§2.3): seeded state carries the same CRC trailer
    // as `persist_locked` writes.
    body.push_str(&format!(
        "crc={:08x}\n",
        crate::repl::log::crc32c(body.as_bytes())
    ));
    let path = dest.join(".repl_state");
    fs::write(&path, body)?;
    set_file_mode_0600(&path);
    Ok(())
}

// ---------------------------------------------------------------------------
// Online backup (running server), deep verify, WAL archiving / PITR
// ---------------------------------------------------------------------------

/// Options for [`backup_online`].
#[derive(Default)]
pub struct OnlineBackupOptions {
    /// Previous backup to increment from: files unchanged since it
    /// (same size + source mtime + CRC recorded in its manifest)
    /// are referenced, not copied.
    pub incremental_from: Option<PathBuf>,
    /// Copy-rate ceiling in MiB/s (0 = unlimited).
    pub rate_limit_mb_s: u64,
    /// Ship a backup of a source whose column files fail their
    /// `.checksums` sidecars, marked `source_corrupt` in the
    /// manifest, instead of refusing the backup (round-3 MED).
    pub allow_corrupt: bool,
    /// `(bytes_copied, planned_bytes)` progress callback.
    pub progress: Option<Arc<dyn Fn(u64, u64) + Send + Sync>>,
    /// Cooperative cancellation.
    pub cancel: Option<Arc<crate::sql::CancelToken>>,
}

/// Logical per-table stats over an engine rooted at `root` (used on
/// the static snapshot staging tree, and by deep verify). `names`
/// are the tables to measure; a missing table counts as empty.
fn table_stats_for(
    engine: &crate::Engine,
    names: &[String],
    strict: bool,
) -> OpsResult<Vec<TableStat>> {
    let mut out = Vec::new();
    for name in names {
        if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') || name.is_empty() {
            return Err(corrupt(format!("unsafe table name {name:?}")));
        }
        let rows_sql = format!("SELECT * FROM {name}");
        let (rows, crc) = match engine.execute(&rows_sql) {
            Ok(crate::QueryResult::Rows(rs)) => {
                let mut text_rows = rs.to_text_rows();
                text_rows.sort();
                let mut h = Crc32c::new();
                for row in &text_rows {
                    for cell in row {
                        match cell {
                            Some(s) => {
                                h.update(b"V");
                                h.update(s.as_bytes());
                            }
                            None => h.update(b"N"),
                        }
                        h.update(b"\x1f");
                    }
                    h.update(b"\x1e");
                }
                (text_rows.len() as u64, h.finish())
            }
            Ok(_) => (0, crc32c(b"")),
            Err(e) if strict => {
                // HIGH A: a failed scan (e.g. a missing
                // column file in the tree being measured) must fail
                // loudly in deep verify — recording (0, empty-CRC)
                // there let a backup missing a whole column
                // deep-verify "clean" because both sides produced
                // the same empty stats. The online-backup staging
                // path passes strict=false: an allow-corrupt backup
                // of a damaged tree records empty stats for the
                // damaged table and relies on the source_corrupt
                // marks (deep verify refuses marked backups anyway).
                return Err(corrupt(format!(
                    "table {name:?} scan failed (missing or corrupt column file?): {e}"
                )));
            }
            Err(_) => (0, crc32c(b"")),
        };
        out.push(TableStat {
            name: name.clone(),
            rows,
            crc,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

fn sync_tree_files(root: &Path) -> OpsResult<()> {
    fn visit(dir: &Path) -> OpsResult<()> {
        for entry in fs::read_dir(dir)? {
            let p = entry?.path();
            if p.is_dir() {
                visit(&p)?;
            } else if p.is_file() {
                backup_sync_check()?;
                // Read+write: sync_all (FlushFileBuffers) refuses a
                // read-only handle on Windows. These are files we
                // just copied, so opening for write is fine.
                let f = fs::OpenOptions::new().read(true).write(true).open(&p)?;
                f.sync_all()?;
            }
        }
        Ok(())
    }
    if root.is_dir() {
        visit(root)?;
    }
    Ok(())
}

/// Take a consistent online backup of a **running** engine into
/// `dest`, reusing the replication snapshot cut
/// (`repl::snapshot::create_snapshot_opts`): a brief fence picks the
/// blocked-durable WAL seq, append-only column files are copied
/// capped at their visible prefixes, and the manifest records
/// `wal_seq`/`term`, per-table row counts + content CRCs, and every
/// file's size/CRC/mtime. Writers keep running (the snapshot copy
/// phase holds only the seal-publish guard + catalog read guard).
///
/// The manifest is written last (tmp + rename): a backup killed
/// mid-run has no manifest and is refused by verify/restore as
/// incomplete. A failed backup removes everything it created.
///
/// Requires the engine to carry replication state (every
/// `esuyo-server` disk engine does); library engines opened without
/// `EngineOptions::replication` get a clear refusal.
pub fn backup_online(
    engine: &crate::Engine,
    dest: &Path,
    opts: &OnlineBackupOptions,
) -> OpsResult<BackupReport> {
    let root = engine
        .root()
        .ok_or_else(|| invalid("online backup requires an on-disk engine"))?
        .to_path_buf();
    let state = engine.replication().ok_or_else(|| {
        invalid(
            "online backup requires replication/WAL state on the engine \
             (server engines always have it; library engines must set \
             EngineOptions::replication)",
        )
    })?;
    check_no_overlap(&root, dest, "online backup source", "backup destination")?;
    // Exclusive destination lock (in-process + cross-process): a
    // concurrent backup to this destination — from this server or
    // from another process — is refused here, so this run's failure
    // cleanup can never delete a sibling's completed backup.
    let _dest_lock = lock_backup_dest(dest)?;
    // Sweep only positively-provenanced staging siblings of this
    // exact destination; the destination itself is never swept
    // (see the offline path).
    {
        let parent = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        cleanup_orphan_backup_staging(parent, dest);
    }
    ensure_target_available(dest)?;

    // Resolve + verify the incremental parent up front (broken
    // chains fail before any copying).
    let parent_map: BTreeMap<String, ManifestEntry> = match &opts.incremental_from {
        Some(parent) => {
            let resolved = resolve_chain(parent)?;
            verify_resolved(&resolved)?;
            resolved
                .files
                .iter()
                .map(|f| (f.rel.clone(), f.clone()))
                .collect()
        }
        None => BTreeMap::new(),
    };
    let parent_crc = match &opts.incremental_from {
        Some(parent) => Some(read_manifest(parent)?.crc),
        None => None,
    };

    // Snapshot capture staging (`staging`) plus the tree that will
    // be published (`publish`): both hidden siblings of the
    // destination, both swept (dead pid) by the next run under the
    // destination lock. A kill anywhere before the publish rename
    // leaves the destination absent/empty — never a manifest-less
    // partial tree at the destination that wedges every retry.
    let staging = backup_staging_dir(dest);
    let publish = backup_staging_dir(dest);
    // Provenance first, in both staging trees: if this server is
    // killed mid-backup, the markers are what let a retry sweep
    // exactly these trees — and nothing else in the parent.
    write_backup_staging_marker(&staging, dest)?;
    write_backup_staging_marker(&publish, dest)?;
    let mut publish_guard = PartialDestGuard::new(&publish);

    let inner = (|| -> OpsResult<BackupReport> {
        let snap_opts = crate::repl::snapshot::SnapshotCopyOptions {
            rate_limit_bytes_per_sec: opts.rate_limit_mb_s.saturating_mul(1024 * 1024),
            progress: opts.progress.clone(),
            cancel: opts.cancel.clone(),
            // HIGH-1/HIGH-4: a backup ships committed state only —
            // no open-transaction staging (see snapshot.rs).
            exclude_open_tx_staging: true,
            // HIGH A: strict backups fail at capture when a
            // required column file is missing from the live tree;
            // ALLOW CORRUPT records them instead and the marks
            // below turn them into manifest `source_corrupt` lines.
            allow_missing_columns: opts.allow_corrupt,
            // Backups keep the historical unbounded settle (#101
            // bounds only the Raft builder, whose caller is the
            // Raft core).
            settle_bound: None,
        };
        let snap =
            crate::repl::snapshot::create_snapshot_opts(engine, &state, &staging, &snap_opts)
                .map_err(|e| match e {
                    crate::Error::Io(ioe) => OpsError::Io(ioe),
                    other => invalid(format!("online backup snapshot failed: {other}")),
                })?;
        // The snapshot staging marker has done its job (it proves
        // ownership only while the capture is in flight, when a
        // kill would orphan the tree); remove it before this tree
        // is scanned/opened as a data tree. A kill after this
        // point leaks the staging tree instead of sweeping it —
        // safe, and the destination is never wedged either way.
        let _ = fs::remove_file(staging.join(BACKUP_STAGING_MARKER_NAME));
        sync_tree_files(&staging)?;
        tighten_tree_modes(&staging);

        // MED: check the staged snapshot against the
        // `.checksums` sidecars it shipped with (live-root fallback
        // for staged-short files; see `scan_tree_source`). Refuses
        // before any destination bytes are written unless
        // allow-corrupt, in which case the manifest marks the files.
        let mut source_check = scan_tree_source(&staging, Some(&root))?;
        // HIGH A: column files missing at capture (distinct
        // from the staged scan above, which also sees them absent)
        // belong in the same marks — merged and deduped so the
        // manifest/report name each file once.
        for rel in &snap.missing_columns {
            source_check.corrupt.push(format!(
                "{rel} (recorded in .checksums but missing from source)"
            ));
        }
        source_check.corrupt.sort();
        source_check.corrupt.dedup();
        refuse_corrupt_source(&source_check, opts.allow_corrupt)?;
        eprintln!(
            "esuyo-server: online backup source check: verified_files={} \
             partially_verified_files={} unverified_partitions={} corrupt_files={} \
             verified_bytes={} total_bytes={}",
            source_check.verified_files,
            source_check.partially_verified_files,
            source_check.unverified_partitions,
            source_check.corrupt.len(),
            source_check.verified_bytes,
            source_check.total_bytes
        );

        // Per-table logical stats from the static staging tree.
        let table_names: Vec<String> = snap.tables.iter().map(|t| t.name.clone()).collect();
        let tables = {
            // `ALLOW CORRUPT` ships a marked backup even when the
            // staged tree no longer opens (e.g. a CRC-damaged symbol
            // dictionary, #390): record empty stats for every table
            // instead of failing — the `source_corrupt` marks above
            // already carry the damage, and deep verify refuses
            // marked backups anyway. Strict mode keeps the loud error.
            match crate::Engine::open(&staging) {
                Ok(staging_engine) => {
                    let stats = table_stats_for(&staging_engine, &table_names, false)?;
                    drop(staging_engine);
                    stats
                }
                Err(_e) if opts.allow_corrupt => table_names
                    .iter()
                    .map(|name| TableStat {
                        name: name.clone(),
                        rows: 0,
                        crc: crc32c(b""),
                    })
                    .collect(),
                Err(e) => {
                    return Err(invalid(format!(
                        "online backup: cannot open snapshot tree: {e}"
                    )));
                }
            }
        };

        let (dirs, staging_files) = collect_tree(&staging)?;
        let staging_set: BTreeSet<String> = staging_files.into_iter().collect();

        // Ship: move non-referenced files into publish/data, record
        // referenced ones by manifest entry only. Sizes/CRCs are
        // recomputed from the staging bytes actually shipped. The
        // publish tree is renamed onto the destination only after
        // it verifies (below), so the destination is never partial.
        let data_root = publish.join(BACKUP_DATA_DIR);
        create_dir_0700(&data_root)?;
        set_dir_mode_0700(&publish);
        for rel in &dirs {
            create_dir_0700(&data_root.join(rel_path_from_slash(rel)?))?;
        }
        let mut manifest = Manifest {
            version: 4,
            kind: if opts.incremental_from.is_some() {
                "incremental".to_string()
            } else {
                "online".to_string()
            },
            wal_seq: Some(snap.seq),
            term: Some(snap.term),
            lineage_id: state.lineage_id(),
            base_crc: snap.base_record_crc,
            // #405 step 405-3: the exact leader of the record at
            // the cut, so a restore can write the exact base
            // LogId. From the snapshot frame when the creator
            // still held it; when retention had already compacted
            // exactly that frame away, the WAL BASE header carries
            // the same `(term, leader)` for `seq` — read it there
            // instead of recording nothing. (`seq` below the base
            // is the only remaining `None` shape: no exact source
            // survives, and restore falls back to leader 0.)
            base_leader: snap.base_leader.or_else(|| {
                state.wal().and_then(|wal| {
                    let (base_seq, _base_term, base_leader) = wal.wal_base();
                    (base_seq == snap.seq).then_some(base_leader)
                })
            }),
            mode: if state.is_raft_mode() {
                "raft".to_string()
            } else {
                "manual".to_string()
            },
            node_id: state.node_id(),
            tables,
            incr_from: opts.incremental_from.as_ref().map(|p| {
                fs::canonicalize(p)
                    .unwrap_or_else(|_| absolute_lexical(p))
                    .to_string_lossy()
                    .into_owned()
            }),
            incr_from_crc: parent_crc,
            source_corrupt: source_check.corrupt.clone(),
            dirs,
            ..Manifest::default()
        };
        for entry in &snap.entries {
            let rel = entry.path.clone();
            if rel == "snapshot.manifest" {
                continue;
            }
            let staging_path = staging.join(rel_path_from_slash(&rel)?);
            if !staging_set.contains(&rel) {
                return Err(corrupt(format!(
                    "snapshot file {rel:?} missing from staging tree"
                )));
            }
            let (size, crc, sha256) = file_crc(&staging_path)?;
            let source_mtime = {
                let sp = root.join(rel_path_from_slash(&rel)?);
                let m = mtime_ms_of(&sp);
                if m != 0 {
                    m
                } else {
                    mtime_ms_of(&staging_path)
                }
            };
            let referenced = match parent_map.get(&rel) {
                Some(p) => {
                    p.size == size
                        && p.crc == crc
                        && p.mtime_ms == source_mtime
                        && (p.sha256.is_empty() || p.sha256 == sha256)
                }
                None => false,
            };
            if !referenced {
                let to = data_root.join(rel_path_from_slash(&rel)?);
                create_parent_dirs(&to)?;
                match fs::rename(&staging_path, &to) {
                    Ok(()) => {
                        set_file_mode_0600(&to);
                    }
                    Err(_) => {
                        let (s2, c2, sha2) = copy_file_crc(&staging_path, &to)?;
                        if s2 != size || c2 != crc || sha2 != sha256 {
                            return Err(corrupt(format!(
                                "copy of {rel:?} did not match snapshot bytes"
                            )));
                        }
                    }
                }
            }
            manifest.total_bytes += size;
            manifest.files.push(ManifestEntry {
                rel,
                size,
                crc,
                mtime_ms: source_mtime,
                sha256,
                referenced,
            });
        }
        manifest.files.sort_by(|a, b| a.rel.cmp(&b.rel));
        write_manifest(&publish, &manifest)?;
        tighten_tree_modes(&publish);
        let verify = verify_backup(&publish)?;
        Ok(BackupReport {
            dest: dest.to_path_buf(),
            files: verify.files,
            bytes: verify.bytes,
            wal_seq: Some(snap.seq),
            term: Some(snap.term),
            manifest_sha256: verify.manifest_sha256.clone(),
            source_verified_files: source_check.verified_files,
            source_unverified_partitions: source_check.unverified_partitions,
            source_partially_verified_files: source_check.partially_verified_files,
            source_verified_bytes: source_check.verified_bytes,
            source_total_bytes: source_check.total_bytes,
            source_corrupt_files: source_check.corrupt.clone(),
        })
    })();

    let _ = fs::remove_dir_all(&staging);
    match inner {
        Ok(r) => {
            // Publish atomically: one rename of the verified tree
            // onto the destination. Until this instant the
            // destination holds nothing (or a pre-existing empty
            // placeholder), so a kill can never wedge it; the
            // publish guard is disarmed only after the rename.
            publish_backup_staging(&publish, dest)?;
            publish_guard.disarm();
            Ok(r)
        }
        Err(e) => {
            // No partial backup may look complete and nothing is
            // left at the destination: the publish guard removes
            // the publish staging tree on drop; the snapshot
            // staging tree was removed above.
            Err(e)
        }
    }
}

/// Deep verify: CRC/manifest/chain verification, then restore into
/// a scratch tree, open it with the engine, and compare per-table
/// row counts and content CRCs against the manifest (v2 backups).
pub fn verify_backup_deep(backup_dir: &Path) -> OpsResult<VerifyReport> {
    let report = verify_backup(backup_dir)?;
    if !report.source_corrupt.is_empty() {
        return Err(corrupt(format!(
            "deep verify refused: backup is marked source_corrupt ({} source file(s) \
             failed their .checksums sidecar checks at backup time: {})",
            report.source_corrupt.len(),
            report.source_corrupt.join("; ")
        )));
    }
    let leaf = read_manifest(backup_dir)?;
    // Unique per call (pid + clock nanos + process counter): two
    // concurrent deep verifies in one process must never share a
    // scratch tree (millisecond granularity collided under parallel
    // test load, one verify deleting the other's tree mid-restore).
    let scratch_root =
        std::env::temp_dir().join(format!("esuyo-deep-verify-{}", unique_tmp_suffix()));
    let data = scratch_root.join("data");
    let result = (|| -> OpsResult<()> {
        restore_backup(backup_dir, &data)?;
        // Issue #334: deep verify must also fail a backup whose
        // restored tree is not a clean data tree (e.g. generation
        // files never captured), even when the manifest statistics
        // agree with the short restored scan. (`restore_backup`
        // already enforces this; the explicit check keeps deep
        // verify's contract independent of the restore path.)
        verify_restored_tree_clean(&data).map_err(|e| {
            corrupt(format!(
                "deep verify refused: restored tree is not clean: {e}"
            ))
        })?;
        let engine = crate::Engine::open(&data)
            .map_err(|e| corrupt(format!("deep verify: cannot open restored tree: {e}")))?;
        if !leaf.tables.is_empty() {
            let names: Vec<String> = leaf.tables.iter().map(|t| t.name.clone()).collect();
            let got = table_stats_for(&engine, &names, true)?;
            for want in &leaf.tables {
                let g = got.iter().find(|g| g.name == want.name).ok_or_else(|| {
                    corrupt(format!("deep verify: table {:?} missing", want.name))
                })?;
                if g.rows != want.rows {
                    return Err(corrupt(format!(
                        "deep verify: table {:?} row count {} != manifest {}",
                        want.name, g.rows, want.rows
                    )));
                }
                if g.crc != want.crc {
                    return Err(corrupt(format!(
                        "deep verify: table {:?} content CRC mismatch",
                        want.name
                    )));
                }
            }
        }
        Ok(())
    })();
    let _ = fs::remove_dir_all(&scratch_root);
    result?;
    Ok(report)
}

/// Report from [`archive_wal_segments`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveReport {
    pub copied: usize,
    pub skipped: usize,
    pub bytes: u64,
}

/// File name of the WAL lineage marker inside an archive directory
/// (HIGH-6): one `lineage_id` token per line, written by the
/// archiver. PITR compares it with the base backup's lineage.
pub const WAL_LINEAGE_FILE: &str = ".esuyo-wal-lineage";

/// First seq encoded in a segment file name (`<first_seq:020>.seg`).
fn segment_first_seq(path: &Path) -> Option<u64> {
    let stem = path.file_stem()?.to_str()?;
    stem.parse::<u64>().ok()
}

/// Valid frame prefix of a WAL segment file (HIGH-5): frames are v3
/// `[len u32 LE][crc32c u32 LE][term u64][leader u64][seq u64][kind u8][payload]`
/// with `len` counting everything after the length field and the CRC
/// covering `term..payload`. Returns `(valid_len, crc32c_of_prefix)`
/// for the longest prefix of complete, CRC-valid, seq-contiguous
/// frames starting at the segment's first seq. The active segment is
/// preallocated to its full configured size, so its physical length
/// never changes while it grows — the valid prefix is the only
/// length that tells the truth, and stopping at the first invalid
/// frame also drops any torn tail the writer has not finished.
fn wal_valid_prefix(path: &Path) -> OpsResult<(u64, u32)> {
    use std::io::Read;
    let Some(mut expect_seq) = segment_first_seq(path) else {
        return Ok((0, 0));
    };
    let mut file = fs::File::open(path)?;
    let mut hasher = Crc32c::new();
    let mut valid_len = 0u64;
    loop {
        let mut header = [0u8; 8];
        match file.read_exact(&mut header) {
            Ok(()) => {}
            Err(_) => break,
        }
        let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let crc_stored = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
        // body = frame minus len+crc fields: len-4 bytes must exist.
        // v3 minimum body after len+crc: term+leader+seq+kind = 25.
        if !(29..=(1usize << 31)).contains(&len) {
            // CRC-valid short frame = complete pre-v3 frame: hard
            // error, never a silently truncated archival prefix.
            if (21..29).contains(&len) {
                let mut short_body = vec![0u8; len - 4];
                if file.read_exact(&mut short_body).is_ok() && crc32c(&short_body) == crc_stored {
                    return Err(corrupt(format!(
                        "archived WAL {}: CRC-valid pre-v3 frame (len {len}); old WAL format refused",
                        path.display()
                    )));
                }
            }
            break;
        }
        let body_len = len - 4;
        let mut body = vec![0u8; body_len];
        if file.read_exact(&mut body).is_err() {
            break;
        }
        if crc32c(&body) != crc_stored {
            break;
        }
        if body[24] & crate::repl::log::FRAME_VERSION_V3_FLAG == 0 {
            // CRC-valid pre-v3 frame (the CRC check above passed):
            // a good CRC is not a torn write. Hard error, never a
            // silently truncated archival prefix (#405 leader
            // note 1, #451) — matching `repl::log::scan_segment`.
            return Err(corrupt(format!(
                "archived WAL {}: CRC-valid pre-v3 frame without leader flag; old WAL format refused",
                path.display()
            )));
        }
        let seq = u64::from_le_bytes(body[16..24].try_into().unwrap_or([0u8; 8]));
        if seq != expect_seq {
            break;
        }
        hasher.update(&header);
        hasher.update(&body);
        valid_len += 8 + body_len as u64;
        expect_seq = expect_seq.saturating_add(1);
    }
    Ok((valid_len, hasher.finish()))
}

/// Copy the valid prefix (see [`wal_valid_prefix`]) of `src` to
/// `dst` via tmp+rename, verifying length + CRC of the copy.
/// Returns `(valid_len, crc)` of the prefix.
fn copy_valid_prefix(src: &Path, dst: &Path, valid_len: u64, expect_crc: u32) -> OpsResult<()> {
    use std::io::{Read, Write};
    let mut input = fs::File::open(src)?;
    let tmp = dst.with_extension(format!("tmp-{}", unique_tmp_suffix()));
    let mut output = fs::File::create(&tmp)?;
    set_file_mode_0600(&tmp);
    let mut hasher = Crc32c::new();
    let mut remaining = valid_len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = (remaining.min(buf.len() as u64)) as usize;
        let n = input.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        output.write_all(&buf[..n])?;
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    output.sync_all()?;
    drop(output);
    if remaining != 0 || hasher.finish() != expect_crc {
        let _ = fs::remove_file(&tmp);
        return Err(corrupt(format!(
            "archived WAL copy of {} failed its CRC/length check",
            src.display()
        )));
    }
    fs::rename(&tmp, dst)?;
    Ok(())
}

/// Read the lineage id recorded by `archive_wal_segments_with_lineage`
/// in `archive_dir`, if any (HIGH-6).
fn read_archive_lineage(archive_dir: &Path) -> Option<String> {
    let text = fs::read_to_string(archive_dir.join(WAL_LINEAGE_FILE)).ok()?;
    let id = text.trim().lines().next()?.trim().to_string();
    if id.is_empty() {
        None
    } else {
        Some(id)
    }
}

/// Lineage id of the WAL in `wal_dir`, read from the sibling
/// `.repl_state` the data root carries (`<root>/wal` layout), if
/// present. Used by [`archive_wal_segments`] when the caller does
/// not pass one explicitly.
fn lineage_of_wal_dir(wal_dir: &Path) -> Option<String> {
    for cand in [
        wal_dir.parent().map(|p| p.join(".repl_state")),
        Some(wal_dir.join(".repl_state")),
    ] {
        let Some(path) = cand else { continue };
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        for line in text.lines() {
            if let Some(v) = line.strip_prefix("lineage_id=") {
                let v = v.trim();
                if !v.is_empty() {
                    return Some(v.to_string());
                }
            }
        }
    }
    None
}

/// Copy WAL segments from `wal_dir` into `archive_dir` (sealed
/// segments are immutable; the active segment's *valid prefix* is
/// re-copied on every cycle as it grows — HIGH-5: the active
/// segment file is preallocated, so its physical length is
/// constant and a length-based skip froze the archive at whatever
/// prefix existed when it was first copied). Each copy is length-
/// and CRC-checked against the parsed valid prefix and published
/// tmp+rename. Already-archived segments whose archived length
/// already equals the current valid prefix are skipped. This is
/// the continuous-archiving half of point-in-time recovery: run it
/// periodically (the server's `--archive-wal` does), then
/// retain/prune the source WAL freely.
pub fn archive_wal_segments(wal_dir: &Path, archive_dir: &Path) -> OpsResult<ArchiveReport> {
    archive_wal_segments_with_lineage(wal_dir, archive_dir, lineage_of_wal_dir(wal_dir).as_deref())
}

/// [`archive_wal_segments`] with the source timeline's lineage id
/// recorded in the archive (HIGH-6). The server's archiver passes
/// the live repl state's id; the plain form reads it from the
/// sibling `.repl_state` when available.
pub fn archive_wal_segments_with_lineage(
    wal_dir: &Path,
    archive_dir: &Path,
    lineage_id: Option<&str>,
) -> OpsResult<ArchiveReport> {
    create_dir_0700(archive_dir)?;
    let mut segs: Vec<PathBuf> = Vec::new();
    if wal_dir.is_dir() {
        for entry in fs::read_dir(wal_dir)? {
            let p = entry?.path();
            if p.extension().map(|e| e == "seg").unwrap_or(false) && p.is_file() {
                segs.push(p);
            }
        }
    }
    segs.sort();
    let mut report = ArchiveReport {
        copied: 0,
        skipped: 0,
        bytes: 0,
    };
    for src in segs {
        let name = src
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        let dst = archive_dir.join(&name);
        let (valid_len, prefix_crc) = wal_valid_prefix(&src)?;
        if valid_len == 0 {
            report.skipped += 1;
            continue;
        }
        if let Ok(m) = fs::metadata(&dst) {
            if m.len() == valid_len {
                // Length matches the current valid prefix: nothing
                // new to archive. (Content equality for a same-
                // length rewrite is covered at PITR time by the
                // per-record CRCs and the lineage/anchor checks.)
                report.skipped += 1;
                continue;
            }
        }
        copy_valid_prefix(&src, &dst, valid_len, prefix_crc)?;
        report.copied += 1;
        report.bytes += valid_len;
    }
    // #405 step 2: the archived dir carries the source WAL's BASE
    // header alongside its segments, so it stays a self-describing
    // WAL dir (PITR re-derives the base from the first archived
    // segment before opening it — see `restore_backup_until`).
    let src_base = wal_dir.join(crate::repl::log::WAL_BASE_FILE);
    if src_base.is_file() {
        let bytes = fs::read(&src_base)?;
        let dst_base = archive_dir.join(crate::repl::log::WAL_BASE_FILE);
        if fs::read(&dst_base).ok().as_deref() != Some(bytes.as_slice()) {
            let tmp = archive_dir.join(format!(
                ".{}.tmp-{}",
                crate::repl::log::WAL_BASE_FILE,
                unique_tmp_suffix()
            ));
            fs::write(&tmp, &bytes)?;
            set_file_mode_0600(&tmp);
            fs::rename(&tmp, &dst_base)?;
        }
    }
    if let Some(id) = lineage_id.filter(|s| !s.is_empty()) {
        let path = archive_dir.join(WAL_LINEAGE_FILE);
        let want = format!("{id}\n");
        let current = fs::read_to_string(&path).unwrap_or_default();
        if current != want {
            let tmp = archive_dir.join(format!(".{WAL_LINEAGE_FILE}.tmp-{}", unique_tmp_suffix()));
            fs::write(&tmp, &want)?;
            set_file_mode_0600(&tmp);
            fs::rename(&tmp, &path)?;
        }
    }
    Ok(report)
}

/// Anchor identity of archived WAL record `seq` (HIGH-6): scans
/// segment files' valid frame prefixes for the record and returns
/// `(term, crc32c(payload))` — the payload CRC is the same value a
/// snapshot manifest records as `base_crc` for that seq. `Ok(None)`
/// when the archive does not hold the record. A CRC-valid pre-v3
/// frame met before `seq` is a hard error (#405 leader note 1),
/// never a silent stop that would just look like a missing record.
fn archive_record_anchor(archive_dir: &Path, seq: u64) -> OpsResult<Option<(u64, u32)>> {
    use std::io::Read;
    let mut segs: Vec<PathBuf> = Vec::new();
    let Ok(rd) = fs::read_dir(archive_dir) else {
        return Ok(None);
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.extension().map(|e| e == "seg").unwrap_or(false) && p.is_file() {
            segs.push(p);
        }
    }
    segs.sort();
    for path in segs {
        let Some(mut _expect) = segment_first_seq(&path) else {
            continue;
        };
        let Ok(mut file) = fs::File::open(&path) else {
            continue;
        };
        loop {
            let mut header = [0u8; 8];
            if file.read_exact(&mut header).is_err() {
                break;
            }
            let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
            let crc_stored = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
            if !(29..=(1usize << 31)).contains(&len) {
                // CRC-valid short frame = complete pre-v3 frame:
                // hard error before the anchor, like the long form.
                if (21..29).contains(&len) {
                    let mut short_body = vec![0u8; len - 4];
                    if file.read_exact(&mut short_body).is_ok() && crc32c(&short_body) == crc_stored
                    {
                        return Err(corrupt(format!(
                            "archived WAL {}: CRC-valid pre-v3 frame (len {len}); old WAL format refused",
                            path.display()
                        )));
                    }
                }
                break;
            }
            let mut body = vec![0u8; len - 4];
            if file.read_exact(&mut body).is_err() || crc32c(&body) != crc_stored {
                break;
            }
            if body[24] & crate::repl::log::FRAME_VERSION_V3_FLAG == 0 {
                return Err(corrupt(format!(
                    "archived WAL {}: CRC-valid pre-v3 frame without leader flag; old WAL format refused",
                    path.display()
                )));
            }
            let rec_seq = u64::from_le_bytes(body[16..24].try_into().unwrap_or([0u8; 8]));
            if rec_seq == seq {
                let term = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0u8; 8]));
                // Payload = frame body after term+leader+seq+kind (v3).
                return Ok(Some((term, crc32c(&body[25..]))));
            }
            _expect = _expect.saturating_add(1);
            if rec_seq > seq {
                return Ok(None);
            }
        }
    }
    Ok(None)
}

/// Point-in-time restore: restore the base backup `src_backup`
/// (whose manifest must record `wal_seq`) into `dest`, then replay
/// archived WAL records `wal_seq+1 ..= until_seq` from
/// `archive_wal` through the replication apply path. A transaction
/// is applied entirely or not at all: replay stops exactly at
/// `until_seq`, and an uncommitted transaction's staged rows stay
/// invisible. A missing archived record refuses loudly and leaves
/// no half-restored tree.
pub fn restore_backup_until(
    src_backup: &Path,
    dest: &Path,
    archive_wal: &Path,
    until_seq: u64,
) -> OpsResult<RestoreReport> {
    restore_backup_until_allow_corrupt(src_backup, dest, archive_wal, until_seq, false)
}

/// [`restore_backup_until`] with an explicit corrupt-source policy
/// (see [`restore_backup_allow_corrupt`]).
pub fn restore_backup_until_allow_corrupt(
    src_backup: &Path,
    dest: &Path,
    archive_wal: &Path,
    until_seq: u64,
    allow_corrupt: bool,
) -> OpsResult<RestoreReport> {
    let resolved = resolve_chain(src_backup)?;
    let base_seq = resolved.leaf.wal_seq.ok_or_else(|| {
        invalid(
            "point-in-time recovery requires a base backup with a recorded wal_seq \
             (online/incremental backup); offline backups have none",
        )
    })?;
    if until_seq < base_seq {
        return Err(invalid(format!(
            "until seq {until_seq} is before the base backup wal_seq {base_seq}"
        )));
    }
    // HIGH-6: refuse a foreign timeline's archive before touching
    // the target. Two independent checks, either of which is
    // conclusive when present: (1) the lineage id the archiver
    // recorded in the archive vs the base backup's lineage;
    // (2) the anchor record at `base_seq` — the archive's record
    // there must carry the payload CRC the backup recorded
    // (`base_crc`). A manually copied archive has no lineage file
    // and is judged by the anchor alone; a legacy v2 backup has
    // neither and replays unchecked (documented limitation — new
    // backups always carry both).
    if until_seq > base_seq {
        let leaf = &resolved.leaf;
        if let Some(archive_lineage) = read_archive_lineage(archive_wal) {
            if !leaf.lineage_id.is_empty() && archive_lineage != leaf.lineage_id {
                return Err(corrupt(format!(
                    "point-in-time recovery refused: WAL archive lineage {archive_lineage:?} \
                     does not match base backup lineage {:?} (foreign timeline)",
                    leaf.lineage_id
                )));
            }
        }
        if let Some(want_crc) = leaf.base_crc {
            if base_seq > 0 {
                match archive_record_anchor(archive_wal, base_seq)? {
                    Some((_term, payload_crc)) if payload_crc == want_crc => {}
                    Some(_) => {
                        return Err(corrupt(format!(
                            "point-in-time recovery refused: archived WAL record {base_seq} \
                             does not match the base backup's record (foreign timeline)"
                        )));
                    }
                    None => {
                        return Err(corrupt(format!(
                            "point-in-time recovery: archived WAL record {base_seq} is missing \
                             (archive does not cover the base seq); refusing to restore past it"
                        )));
                    }
                }
            }
        }
    }
    let dest_existed = dest.exists();
    let report = restore_backup_allow_corrupt(src_backup, dest, allow_corrupt)?;
    if until_seq == base_seq {
        return Ok(report);
    }
    let cleanup = |dest: &Path, dest_existed: bool| {
        if dest_existed {
            cleanup_failed_restore(dest);
        } else {
            let _ = fs::remove_dir_all(dest);
        }
    };
    let replay = (|| -> OpsResult<()> {
        // #405 step 2: an archived segment dir is not a live WAL
        // (its source may have compacted past the backup point, and
        // segments below the source base are exactly what PITR still
        // needs). Derive the archive-local base — first archived
        // segment - 1 — before opening, so `Wal::open`'s invariant
        // holds and nothing archived is swept. The anchor checks
        // above already verified the backup-base record's identity
        // from the archived frames themselves; PITR reads only
        // records above this derived base.
        {
            let mut firsts: Vec<u64> = Vec::new();
            if let Ok(rd) = fs::read_dir(archive_wal) {
                for e in rd.flatten() {
                    if let Some(f) = segment_first_seq(&e.path()) {
                        firsts.push(f);
                    }
                }
            }
            if let Some(f) = firsts.iter().min().copied() {
                let want_seq = f.saturating_sub(1);
                // #405 step 405-3: keep the archive's own BASE when
                // it is already exact for the first archived
                // segment (the archiver copied the source header
                // whose seq is exactly `first - 1`, term/leader
                // included) instead of clobbering it with zeros.
                // Only a missing/mismatched header is derived
                // here, as an opening scaffold for the archive
                // dir: `(want_seq, 0, 0)` is never exposed as a
                // LogId — PITR reads the archived frames
                // themselves, and the restored tree's BASE below
                // is written from the last replayed frame.
                let existing = crate::repl::log::read_base_header(archive_wal)
                    .map_err(|e| invalid(format!("pitr: cannot read archived WAL base: {e}")))?;
                let exact = matches!(existing, Some(h) if h.seq == want_seq && !h.resetting);
                if !exact {
                    crate::repl::log::write_live_base_header(archive_wal, want_seq, 0, 0).map_err(
                        |e| invalid(format!("pitr: cannot write archived WAL base: {e}")),
                    )?;
                }
            }
        }
        let wal = crate::repl::log::Wal::open(archive_wal, crate::repl::log::WalConfig::default())
            .map_err(|e| invalid(format!("cannot open WAL archive {archive_wal:?}: {e}")))?;
        let cfg = crate::ReplConfig {
            mode: crate::ReplMode::Manual,
            node_id: "pitr-restore".to_string(),
            initial_role: Some(crate::Role::Replica),
            ..Default::default()
        };
        let state = Arc::new(
            crate::ReplState::new(dest.to_path_buf(), cfg)
                .map_err(|e| invalid(format!("pitr repl state: {e}")))?,
        );
        let _ = state.set_role(crate::Role::Replica);
        let engine = crate::Engine::open_with_options(
            dest,
            crate::EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .map_err(|e| OpsError::Invalid(format!("pitr: cannot open restored tree: {e}")))?;
        state
            .force_set_applied_persisted(base_seq)
            .map_err(|e| OpsError::Invalid(format!("pitr: cannot set base seq: {e}")))?;
        // #397 Step 1b (plan §4.2 rule 6): PITR is replay — no
        // manifest certification while archived records apply (the
        // restored tree's manifests are the backup's seeds; Step 2b
        // owns PITR manifest handling).
        let _replay_guard = state.begin_replay();
        let mut last_term = resolved.leaf.term.unwrap_or(1);
        let mut last_crc = resolved.leaf.base_crc;
        // #405 step 405-3: the leader of the last replayed frame
        // (initially the base backup's exact base leader) — the
        // restored tree's final BASE identity.
        let mut last_leader = resolved.leaf.base_leader.unwrap_or(0);
        for seq in (base_seq + 1)..=until_seq {
            let rec = wal
                .read_at(seq)
                .map_err(|e| {
                    OpsError::Invalid(format!("pitr: cannot read archived WAL seq {seq}: {e}"))
                })?
                .ok_or_else(|| {
                    corrupt(format!(
                        "point-in-time recovery: archived WAL record {seq} is missing \
                         (archive gap); refusing to restore past it"
                    ))
                })?;
            last_term = rec.term;
            last_leader = rec.leader;
            last_crc = crate::repl::record::encode_payload(&rec.kind)
                .ok()
                .map(|p| crc32c(&p));
            engine.apply_log_record(&rec).map_err(|e| {
                OpsError::Invalid(format!("pitr: archived WAL seq {seq} does not apply: {e}"))
            })?;
        }
        // #332 round 5: replaying SealPartition/VacuumPartition only
        // SCHEDULES the background job; it may still be building or
        // publishing when this loop ends. Dropping the engine and
        // deleting the scaffolding (wal/.repl_state) while that
        // publish is in flight lets the generation flip land
        // mid-teardown/verify, producing a torn restored tree
        // (.layout vs live generation mismatch — the text_var_360
        // PITR failures). Settle every replay-scheduled job first,
        // and fail the restore if any of them failed: certifying a
        // tree whose seal never published would silently diverge
        // from the WAL position it claims.
        crate::bg_seal::wait_all_settled(dest);
        crate::bg_vacuum::wait_all_settled(dest);
        crate::bg_compress::wait_all_settled(dest);
        if let Some(e) = crate::bg_seal::settled_error(dest) {
            return Err(corrupt(format!(
                "point-in-time recovery: background seal failed during replay: {e}"
            )));
        }
        if let Some(e) = crate::bg_vacuum::settled_error(dest) {
            return Err(corrupt(format!(
                "point-in-time recovery: background vacuum failed during replay: {e}"
            )));
        }
        if let Some(e) = crate::bg_compress::settled_error(dest) {
            return Err(corrupt(format!(
                "point-in-time recovery: background compress failed during replay: {e}"
            )));
        }
        drop(_replay_guard);
        drop(engine);
        drop(state);
        // Leave a plain data tree (like an offline restore): the
        // replay scaffolding WAL is removed, and the seeded
        // `.repl_state` the plain restore wrote is replaced with
        // one anchored at `until_seq` (MED-3) so the tree reports
        // the recovered position instead of seq 0.
        let _ = fs::remove_dir_all(dest.join("wal"));
        let _ = fs::remove_file(dest.join(".repl_state"));
        let _ = fs::remove_file(dest.join(".repl_state.tmp"));
        // #405 step 405-3: the recovered tree's live BASE header
        // is the exact identity of the last replayed frame —
        // `(until_seq, last_term, last_leader)`, never invented.
        // (When `until_seq == base_seq` the plain restore above
        // already wrote exactly this header and PITR returns
        // before any replay, so no second write happens there.)
        write_restored_base_header(dest, until_seq, last_term, last_leader)?;
        write_seeded_repl_state(
            dest,
            until_seq,
            last_term,
            last_crc,
            &resolved.leaf.lineage_id,
        )?;
        Ok(())
    })();
    if let Err(e) = replay {
        cleanup(dest, dest_existed);
        return Err(e);
    }
    // Issue #334: the replayed result must pass verify-data before
    // PITR reports success (same gate as a plain restore).
    if !allow_corrupt {
        if let Err(e) = verify_restored_tree_clean(dest) {
            cleanup(dest, dest_existed);
            return Err(e);
        }
    }
    // The tree now reports the recovered position, not the base
    // backup's (the plain restore inside seeded the base seq and
    // the replay re-seeded at `until_seq`).
    Ok(RestoreReport {
        wal_seq: Some(until_seq),
        ..report
    })
}

/// Remove every entry a restore created under `dest` except the
/// root `.lock` file (handled by the caller, after releasing the
/// lock). Best-effort: the original restore error is what matters.
fn cleanup_failed_restore(dest: &Path) {
    let Ok(entries) = fs::read_dir(dest) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if is_root_lock_file(&path) {
            continue;
        }
        let is_dir = path.symlink_metadata().map(|m| m.is_dir()).unwrap_or(false);
        if is_dir {
            let _ = fs::remove_dir_all(&path);
        } else {
            let _ = fs::remove_file(&path);
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_known_vector() {
        // CRC32C check value for "123456789" (Castagnoli).
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
        // Streaming matches one-shot and the WAL implementation.
        let mut h = Crc32c::new();
        h.update(b"1234");
        h.update(b"56789");
        assert_eq!(h.finish(), crate::repl::log::crc32c(b"123456789"));
    }

    /// #451 regression: a CRC-valid pre-v3 frame of the LONG form
    /// (`len >= 29`, v3 flag clear) after valid v3 frames must be
    /// a hard error from `archive_wal_segments` — never a silently
    /// truncated archive prefix returned as `Ok`. Before the fix
    /// this exact shape returned `Ok(copied=1, bytes=74)` from a
    /// 107-byte source (review probe, N=1).
    #[test]
    fn archive_refuses_crc_valid_pre_v3_long_frame() {
        // Raw frame builders (the prefix scan checks len/CRC/seq/
        // v3 flag; it does not decode payloads).
        let frame_v3 = |seq: u64, payload: &[u8]| -> Vec<u8> {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&3u64.to_le_bytes()); // leader
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(1 | 0xC0); // Noop kind with v2+v3 flags
            body.extend_from_slice(payload);
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        };
        // v2 long frame: term + seq + kind|0x80 + 8 payload bytes
        // (wire 33 B, len 29). Wire offset 32 = body[24] =
        // payload[7] = 0, so the v3 flag is clear.
        let frame_v2_long = |seq: u64| -> Vec<u8> {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(1 | 0x80); // Noop kind, v2 flag only
            body.extend_from_slice(&[0u8; 8]);
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_dir = dir.path().join("wal");
        let archive_dir = dir.path().join("archive");
        std::fs::create_dir_all(&wal_dir).expect("mkdir wal");
        let mut src = frame_v3(1, &[]);
        src.extend_from_slice(&frame_v3(2, &[9u8; 8]));
        src.extend_from_slice(&frame_v2_long(3));
        assert_eq!(src.len(), 33 + 41 + 33, "review-probe shape (107 B, N=1)");
        let seg_name = "00000000000000000001.seg";
        std::fs::write(wal_dir.join(seg_name), &src).expect("write seg");
        let err = archive_wal_segments(&wal_dir, &archive_dir)
            .expect_err("CRC-valid pre-v3 long frame must hard-error, not truncate");
        assert!(
            err.to_string().contains("pre-v3"),
            "error names the refusal: {err}"
        );
        assert!(
            !archive_dir.join(seg_name).exists(),
            "no truncated segment written to the archive"
        );
        // Positive control: the two v3 frames alone archive cleanly.
        let mut good = frame_v3(1, &[]);
        good.extend_from_slice(&frame_v3(2, &[9u8; 8]));
        std::fs::write(wal_dir.join(seg_name), &good).expect("rewrite v3-only seg");
        let report = archive_wal_segments(&wal_dir, &archive_dir).expect("v3-only archives");
        assert_eq!((report.copied, report.bytes), (1, 74));
        assert_eq!(
            std::fs::read(archive_dir.join(seg_name)).expect("archived seg"),
            good
        );
        // The PITR anchor scan meets the same frame: hard error,
        // not a silent "missing record" stop.
        let anchor_dir = dir.path().join("anchor-archive");
        std::fs::create_dir_all(&anchor_dir).expect("mkdir anchor archive");
        std::fs::write(anchor_dir.join(seg_name), &src).expect("write anchor seg");
        let err = archive_record_anchor(&anchor_dir, 3)
            .expect_err("anchor scan must hard-error on CRC-valid pre-v3");
        assert!(err.to_string().contains("pre-v3"), "anchor error: {err}");
        assert_eq!(
            archive_record_anchor(&anchor_dir, 1).expect("anchor before pre-v3"),
            Some((1, crc32c(&[]))),
            "anchor finds v3 record 1 before the pre-v3 frame"
        );
        // Torn-tail control: CRC-invalid tail bytes still stop the
        // prefix silently (a torn write is not an old format).
        let mut torn = good.clone();
        torn.extend_from_slice(&frame_v3(3, &[9u8; 8]));
        let last = torn.len() - 1;
        torn[last] ^= 0xFF; // break frame 3's CRC
        std::fs::write(wal_dir.join(seg_name), &torn).expect("rewrite torn seg");
        let archive_dir2 = dir.path().join("archive2");
        let report =
            archive_wal_segments(&wal_dir, &archive_dir2).expect("torn tail archives prefix");
        assert_eq!(
            (report.copied, report.bytes),
            (1, 74),
            "torn tail: valid prefix only, still Ok"
        );
    }

    /// Review-backup5 F2: backup parallelism is bounded by default
    /// (half the cores, capped at 8, at least 2) instead of rayon's
    /// global all-cores pool, and `ESUYO_BACKUP_THREADS` overrides
    /// it within sane limits.
    #[test]
    fn backup_thread_count_bounds_default_and_honours_override() {
        assert_eq!(backup_thread_count(32, None), 8);
        assert_eq!(backup_thread_count(16, None), 8);
        assert_eq!(backup_thread_count(8, None), 4);
        assert_eq!(backup_thread_count(4, None), 2);
        assert_eq!(backup_thread_count(2, None), 2);
        assert_eq!(backup_thread_count(1, None), 1);
        assert_eq!(backup_thread_count(32, Some("3")), 3);
        assert_eq!(backup_thread_count(32, Some(" 5 ")), 5);
        // Invalid / zero overrides fall back to the bounded default.
        assert_eq!(backup_thread_count(8, Some("0")), 4);
        assert_eq!(backup_thread_count(8, Some("abc")), 4);
        assert_eq!(backup_thread_count(8, Some("")), 4);
        // Absurd overrides are clamped.
        assert_eq!(backup_thread_count(8, Some("999")), 64);
    }

    #[test]
    fn statement_kind_classification() {
        assert_eq!(StatementKind::from_sql("SELECT 1"), StatementKind::Select);
        assert_eq!(
            StatementKind::from_sql("  -- hi\n INSERT INTO t VALUES (1)"),
            StatementKind::Insert
        );
        assert_eq!(
            StatementKind::from_sql("/* a /* b */ c */ create table t (x long)"),
            StatementKind::Create
        );
        assert_eq!(
            StatementKind::from_sql("WITH x AS (SELECT 1) SELECT * FROM x"),
            StatementKind::With
        );
        assert_eq!(
            StatementKind::from_sql("show esuyo_role"),
            StatementKind::Show
        );
        assert_eq!(
            StatementKind::from_sql("COPY t FROM STDIN"),
            StatementKind::Copy
        );
        assert_eq!(StatementKind::from_sql(""), StatementKind::Empty);
        assert_eq!(
            StatementKind::from_sql("  -- only a comment"),
            StatementKind::Empty
        );
        assert_eq!(
            StatementKind::from_sql("GRANT SELECT ON t TO x"),
            StatementKind::Other
        );
        assert_eq!(StatementKind::from_sql(";"), StatementKind::Other);
    }

    #[test]
    fn registry_records_and_renders() {
        let reg = Arc::new(MetricsRegistry::new());
        reg.record_statement(StatementKind::Insert, false, Duration::from_millis(2), 3);
        reg.record_sql("SELECT 1", false, Duration::from_millis(20), 0);
        reg.record_sql("SELEC oops", true, Duration::from_secs(11), 0);
        let snap = reg.snapshot();
        assert_eq!(snap.statement(StatementKind::Insert), (1, 0));
        assert_eq!(snap.statement(StatementKind::Select), (1, 0));
        assert_eq!(snap.statement(StatementKind::Other), (0, 1));
        assert_eq!(snap.rows_ingested, 3);
        assert_eq!(snap.latency_count, 3);
        // 2ms -> bucket 0.005 (index 1), 20ms -> 0.025 (index 3), 11s -> +Inf only.
        assert_eq!(snap.latency_buckets[1], 1);
        assert_eq!(snap.latency_buckets[3], 1);

        let guard = reg.connection_guard();
        assert_eq!(reg.snapshot().connections_current, 1);
        assert_eq!(reg.snapshot().connections_total, 1);
        drop(guard);
        assert_eq!(reg.snapshot().connections_current, 0);
        assert_eq!(reg.snapshot().connections_total, 1);

        let mut msnap = MetricsSnapshot {
            stats: snap,
            health_writable: true,
            ready: true,
            role: Some("leader".to_string()),
            wal_bytes: Some(123),
            partitions: Some(2),
            sealed_partitions: Some(1),
            lag_records: Some(4),
            ..MetricsSnapshot::default()
        };
        let text = render_prometheus(&msnap);
        assert!(
            text.contains("esuyo_statements_total{kind=\"insert\",result=\"success\"} 1\n"),
            "{text}"
        );
        assert!(text.contains("esuyo_rows_ingested_total 3\n"), "{text}");
        assert!(
            text.contains("esuyo_statement_latency_seconds_bucket{le=\"+Inf\"} 3\n"),
            "{text}"
        );
        assert!(text.contains("esuyo_wal_bytes 123\n"), "{text}");
        assert!(text.contains("esuyo_replication_lag_records 4\n"), "{text}");
        // No label injection through a hostile role string.
        msnap.role = Some("leader\"\nINJECTED 1".to_string());
        let text = render_prometheus(&msnap);
        assert!(!text.contains("INJECTED 1\nesuyo"), "{text}");
        assert!(!text.contains("leader\""), "{text}");
    }

    #[test]
    fn readiness_rules() {
        use Role::*;
        assert!(readiness(None, false, "", false));
        assert!(readiness(Some(Standalone), false, "", false));
        assert!(readiness(Some(Leader), false, "", false));
        assert!(readiness(Some(Replica), false, "", false));
        assert!(!readiness(Some(Fenced), false, "", false));
        assert!(readiness(Some(Leader), true, "leader", false));
        assert!(readiness(Some(Replica), true, "follower", false));
        assert!(!readiness(Some(Replica), true, "candidate", false));
        assert!(!readiness(Some(Replica), true, "", false));
        assert!(!readiness(Some(Leader), true, "leader", true));
        assert!(gateway_readiness(true));
        assert!(!gateway_readiness(false));
    }

    #[test]
    fn metrics_addr_loopback_rules() {
        let loopback: SocketAddr = "127.0.0.1:9187".parse().unwrap();
        let wildcard: SocketAddr = "0.0.0.0:9187".parse().unwrap();
        let v6_loopback: SocketAddr = "[::1]:9187".parse().unwrap();
        assert!(validate_metrics_addr(loopback, false).is_ok());
        assert!(validate_metrics_addr(v6_loopback, false).is_ok());
        assert!(validate_metrics_addr(wildcard, false).is_err());
        assert!(validate_metrics_addr(wildcard, true).is_ok());
    }

    #[test]
    fn request_head_parsing() {
        let (m, t) = parse_request_head(b"GET /metrics?x=1 HTTP/1.1\r\nHost: a\r\n\r\n").unwrap();
        assert_eq!(m, "GET");
        assert_eq!(t, "/metrics?x=1");
        assert!(parse_request_head(b"garbage\r\n\r\n").is_none());
        assert!(parse_request_head(b"\xff\xfe binary").is_none());
    }

    fn write_tree(root: &Path) {
        fs::create_dir_all(root.join("2026.12.11/trades")).unwrap();
        fs::create_dir_all(root.join("empty-dir")).unwrap();
        // Writer-written dictionary (v3 per-entry CRCs, #390): a
        // legacy-format fixture would now audit-flag as unprotected.
        {
            let mut dict = crate::symbol::SymbolDictionary::open(root).unwrap();
            dict.intern("AAPL").unwrap();
            dict.intern("MSFT").unwrap();
            dict.flush().unwrap();
        }
        fs::write(
            root.join("2026.12.11/trades/.schema"),
            b"ts:timestamp\nsym:symbol\n",
        )
        .unwrap();
        fs::write(root.join("2026.12.11/trades/ts"), [1u8; 16]).unwrap();
        // The partition's SYMBOL codes file: real trees always carry
        // it beside the ts column, and the schema-presence scan
        // (round-5 HIGH A) rightly refuses a backup whose schema
        // lists a column the partition lacks.
        // 2 rows to match ts (2 × 8 bytes): the offline backup audit
        // refuses unequal column lengths, so the healthy fixture
        // must itself be length-consistent (2 × u32 symbol codes).
        fs::write(root.join("2026.12.11/trades/sym"), [0u8; 8]).unwrap();
        fs::write(root.join("2026.12.11/trades/.closed"), b"").unwrap();
    }

    fn tree_map(root: &Path) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
            for entry in fs::read_dir(dir).unwrap() {
                let p = entry.unwrap().path();
                if p.is_dir() {
                    walk(root, &p, out);
                } else {
                    let rel = p
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "/");
                    // The data-dir lock file is not data.
                    if rel != ".lock" {
                        out.insert(rel, fs::read(&p).unwrap());
                    }
                }
            }
        }
        walk(root, root, &mut out);
        out
    }

    #[test]
    fn backup_restore_roundtrip_and_corruption() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let before = tree_map(&src);
        assert_eq!(count_partitions(&src), (1, 1, 1));

        let backup = tmp.path().join("backup");
        let report = backup_data_dir(&src, &backup).unwrap();
        assert_eq!(report.files, before.len());
        assert!(backup.join(BACKUP_MANIFEST_NAME).is_file());
        assert!(verify_backup(&backup).is_ok());

        // Backup refuses a non-empty destination.
        assert!(backup_data_dir(&src, &backup).is_err());

        let restored = tmp.path().join("restored");
        let report = restore_backup(&backup, &restored).unwrap();
        assert_eq!(report.files, before.len());
        assert_eq!(tree_map(&restored), before);
        assert!(restored.join("empty-dir").is_dir());

        // Restore refuses a non-empty target.
        assert!(restore_backup(&backup, &restored).is_err());

        // Corruption is detected and the target is untouched.
        let victim = backup.join(BACKUP_DATA_DIR).join("sym");
        let mut bytes = fs::read(&victim).unwrap();
        bytes[0] ^= 0xFF;
        fs::write(&victim, &bytes).unwrap();
        let err = verify_backup(&backup).unwrap_err();
        assert!(err.to_string().contains("CRC"), "{err}");
        let target = tmp.path().join("should-not-exist");
        assert!(restore_backup(&backup, &target).is_err());
        assert!(!target.exists());

        // Overlapping paths are refused.
        assert!(backup_data_dir(&src, &src.join("backup")).is_err());
        assert!(restore_backup(&backup, &backup.join("data")).is_err());
    }

    /// Review-backup5 F4: a sealed partition whose every column
    /// file was zeroed (sidecar removed/regenerated) must be
    /// refused when its `.layout` still records sealed body rows —
    /// never shipped as a valid empty backup. An honestly empty
    /// seal (`body_rows = 0`) must NOT be refused.
    #[test]
    fn backup_refuses_sealed_partition_with_all_zero_columns() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let part = src.join("2026.12.11/trades");
        fs::write(part.join("ts"), b"").unwrap();
        fs::write(part.join("sym"), b"").unwrap();

        // Sealed with rows, then every column zeroed.
        fs::write(part.join(".layout"), b"v1 0 2 00000000 00000000\n").unwrap();
        let backup = tmp.path().join("backup");
        let err = backup_data_dir(&src, &backup).unwrap_err();
        assert!(err.to_string().contains("body rows"), "{err}");
        assert!(!backup.exists(), "refused backup must not be left behind");

        // Honestly empty seal: no refusal.
        fs::write(part.join(".layout"), b"v1 0 0 00000000 00000000\n").unwrap();
        let backup2 = tmp.path().join("backup2");
        backup_data_dir(&src, &backup2).unwrap();
        assert!(verify_backup(&backup2).is_ok());
    }

    #[test]
    fn backup_rejects_missing_source_and_extra_files() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        backup_data_dir(&src, &backup).unwrap();
        // An extra unlisted file fails verification.
        fs::write(backup.join(BACKUP_DATA_DIR).join("extra"), b"x").unwrap();
        assert!(verify_backup(&backup).is_err());
        assert!(backup_data_dir(&tmp.path().join("nope"), &tmp.path().join("b2")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn backup_refuses_symlinked_destination_inside_source() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let inside = src.join("inside-link-target");
        fs::create_dir_all(&inside).unwrap();
        let link = tmp.path().join("dest-link");
        std::os::unix::fs::symlink(&inside, &link).unwrap();
        assert!(backup_data_dir(&src, &link).is_err());
        // Nothing was written into the source tree through the link.
        assert_eq!(fs::read_dir(&inside).unwrap().count(), 0);
    }

    /// Hold the OS advisory lock on `<dir>/.lock` through a fresh
    /// handle in this process (a second open file description
    /// conflicts even in-process, unlike `Database`'s refcounted
    /// same-process sharing).
    fn hold_data_dir_lock(dir: &Path) -> fs::File {
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(DATA_DIR_LOCK_NAME))
            .unwrap();
        file.try_lock().unwrap();
        file
    }

    #[test]
    fn backup_and_restore_refuse_when_data_dir_locked() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        let report = backup_data_dir(&src, &backup).unwrap();
        // The lock file the backup took on the source is not data:
        // backup created `<src>/.lock`, but it was not copied.
        assert!(src.join(DATA_DIR_LOCK_NAME).is_file());
        assert!(!backup
            .join(BACKUP_DATA_DIR)
            .join(DATA_DIR_LOCK_NAME)
            .exists());
        assert_eq!(report.files, tree_map(&src).len());

        // Backup of a locked source refuses and creates nothing.
        let source_lock = hold_data_dir_lock(&src);
        let dest = tmp.path().join("backup2");
        let err = backup_data_dir(&src, &dest).unwrap_err();
        assert!(err.to_string().contains("locked"), "{err}");
        assert!(err.to_string().contains("stop"), "{err}");
        assert!(!dest.exists());
        drop(source_lock);

        // Restore into a locked (empty) target refuses and leaves
        // the target with only the lock file the holder created.
        let target = tmp.path().join("locked-target");
        fs::create_dir_all(&target).unwrap();
        let target_lock = hold_data_dir_lock(&target);
        let err = restore_backup(&backup, &target).unwrap_err();
        assert!(err.to_string().contains("locked"), "{err}");
        let names: Vec<_> = fs::read_dir(&target)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names.len(), 1, "target must be untouched: {names:?}");
        drop(target_lock);

        // Once released, both operations work again.
        assert!(backup_data_dir(&src, &dest).is_ok());
        assert!(restore_backup(&backup, &target).is_ok());
    }

    /// Killed-backup retry must never delete anything that is
    /// not positively provenanced as this build's own staging.
    /// Covers: a user directory holding only `data/` (with and
    /// without a root `.lock`) refused byte-identical; the legacy
    /// direct-write partial shape at the destination refused (it
    /// cannot be told from user data — the user removes it);
    /// a complete backup (never deleted: retry refuses, manifest
    /// byte-identical); unrelated junk (refused, untouched); a
    /// symlink destination (refused, link and target intact);
    /// a stale destination lock file beside an absent destination
    /// (does not wedge); dead-pid staging siblings WITH a valid
    /// marker (swept) vs without a marker, with a mismatched
    /// marker, for a different destination, or with a live pid
    /// (all untouched).
    #[test]
    fn backup_retry_never_deletes_unprovenanced_and_sweeps_only_marked_staging() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);

        // User directory holding only data/ (exactly the shape a
        // manifest-less partial backup has): refused, and every
        // byte survives. Shape is not provenance.
        let user = tmp.path().join("bk-user");
        fs::create_dir_all(user.join(BACKUP_DATA_DIR).join("2026.12.11/trades")).unwrap();
        fs::write(
            user.join(BACKUP_DATA_DIR).join("2026.12.11/trades/px"),
            b"my important user data",
        )
        .unwrap();
        let err = backup_data_dir(&src, &user).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert!(err.to_string().contains("remove it"), "{err}");
        assert_eq!(
            fs::read(user.join(BACKUP_DATA_DIR).join("2026.12.11/trades/px")).unwrap(),
            b"my important user data",
            "a user directory must never be deleted by a backup attempt"
        );
        assert!(!user.join(BACKUP_MANIFEST_NAME).exists());

        // Same, plus a root .lock: still refused, still intact.
        let user_lock = tmp.path().join("bk-user-lock");
        fs::create_dir_all(user_lock.join(BACKUP_DATA_DIR)).unwrap();
        fs::write(
            user_lock.join(BACKUP_DATA_DIR).join("report.txt"),
            b"report",
        )
        .unwrap();
        fs::write(user_lock.join(DATA_DIR_LOCK_NAME), b"my app lock").unwrap();
        let err = backup_data_dir(&src, &user_lock).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert_eq!(
            fs::read(user_lock.join(BACKUP_DATA_DIR).join("report.txt")).unwrap(),
            b"report"
        );

        // A real complete backup, for the kept-complete check.
        let dest = tmp.path().join("bk-complete");
        backup_data_dir(&src, &dest).expect("backup to a fresh destination");
        assert!(
            !dest.join(BACKUP_STAGING_MARKER_NAME).exists(),
            "the staging marker must not survive into a published backup"
        );

        // Complete backup: retry refuses and deletes nothing.
        let before = fs::read(dest.join(BACKUP_MANIFEST_NAME)).unwrap();
        let err = backup_data_dir(&src, &dest).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert_eq!(
            fs::read(dest.join(BACKUP_MANIFEST_NAME)).unwrap(),
            before,
            "a complete backup must never be deleted by a retry"
        );
        assert!(verify_backup(&dest).is_ok());

        // Unrelated junk: refused and left byte-identical.
        let junk = tmp.path().join("bk-junk");
        fs::create_dir_all(&junk).unwrap();
        fs::write(junk.join("keep.txt"), b"user data").unwrap();
        let err = backup_data_dir(&src, &junk).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert_eq!(fs::read(junk.join("keep.txt")).unwrap(), b"user data");
        assert!(!junk.join(BACKUP_DATA_DIR).exists());

        #[cfg(unix)]
        {
            // Symlink destination: refused as a symlink; the link
            // and the target tree survive byte-identical.
            let real = tmp.path().join("bk-link-real");
            fs::create_dir_all(real.join(BACKUP_DATA_DIR)).unwrap();
            fs::write(real.join(BACKUP_DATA_DIR).join("keep.txt"), b"keep me").unwrap();
            let link = tmp.path().join("bk-link");
            std::os::unix::fs::symlink(&real, &link).unwrap();
            let err = backup_data_dir(&src, &link).unwrap_err();
            assert!(err.to_string().contains("symlink"), "{err}");
            assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
            assert_eq!(
                fs::read(real.join(BACKUP_DATA_DIR).join("keep.txt")).unwrap(),
                b"keep me"
            );
            assert!(!real.join(BACKUP_MANIFEST_NAME).exists());

            // Stale lock file beside an absent destination: the
            // flock is free, so the backup succeeds (a stale lock
            // file alone never wedges a retry).
            let dest_stale = tmp.path().join("bk-stale");
            fs::write(tmp.path().join(".bk-stale.backup-lock"), b"stale lock\n").unwrap();
            backup_data_dir(&src, &dest_stale).expect("backup beside a stale lock file");
            assert!(verify_backup(&dest_stale).is_ok());

            // Dead-pid staging sibling WITH a valid marker for
            // this exact destination: swept by the retry (this
            // is the killed-run wedge fix).
            let dest_dead = tmp.path().join("bk-dead");
            let dead = tmp.path().join(".bk-dead.staging-9999999999-1");
            fs::create_dir_all(&dead).unwrap();
            fs::write(dead.join("junk"), b"x").unwrap();
            fs::write(
                dead.join(BACKUP_STAGING_MARKER_NAME),
                format!(
                    "{BACKUP_STAGING_MARKER_MAGIC}\npid=9999999999\ndest={}\n",
                    dest_dead.display()
                ),
            )
            .unwrap();
            backup_data_dir(&src, &dest_dead).expect("backup with marked dead staging sibling");
            assert!(!dead.exists(), "marked dead-pid staging must be swept");
            assert!(verify_backup(&dest_dead).is_ok());

            // Dead-pid staging-shaped directory WITHOUT a marker:
            // a user's hidden directory that merely looks like
            // staging. Untouched, and the backup still succeeds.
            let unmarked = tmp.path().join(".bk-unmarked.staging-9999999999-1");
            fs::create_dir_all(&unmarked).unwrap();
            fs::write(unmarked.join("precious.txt"), b"do not delete").unwrap();
            let dest_unmarked = tmp.path().join("bk-unmarked");
            backup_data_dir(&src, &dest_unmarked)
                .expect("backup beside unmarked staging lookalike");
            assert_eq!(
                fs::read(unmarked.join("precious.txt")).unwrap(),
                b"do not delete",
                "an unmarked staging-shaped directory must never be swept"
            );
            assert!(!dest_unmarked.join(BACKUP_STAGING_MARKER_NAME).exists());
            let _ = fs::remove_dir_all(&unmarked);

            // Marker present but naming a different pid: ambiguous
            // provenance, never swept.
            let wrong_pid = tmp.path().join(".bk-wrongpid.staging-9999999999-1");
            fs::create_dir_all(&wrong_pid).unwrap();
            fs::write(wrong_pid.join("precious.txt"), b"do not delete").unwrap();
            fs::write(
                wrong_pid.join(BACKUP_STAGING_MARKER_NAME),
                format!(
                    "{BACKUP_STAGING_MARKER_MAGIC}\npid=12345\ndest={}\n",
                    tmp.path().join("bk-wrongpid").display()
                ),
            )
            .unwrap();
            let dest_wrong = tmp.path().join("bk-wrongpid");
            backup_data_dir(&src, &dest_wrong).expect("backup beside mismarked staging lookalike");
            assert_eq!(
                fs::read(wrong_pid.join("precious.txt")).unwrap(),
                b"do not delete",
                "a marker whose pid does not match the staging name must not be swept"
            );
            let _ = fs::remove_dir_all(&wrong_pid);

            // Live-pid staging sibling (this process), even with a
            // valid marker: untouched.
            let live = tmp
                .path()
                .join(format!(".bk-live.staging-{}-1", std::process::id()));
            fs::create_dir_all(&live).unwrap();
            fs::write(live.join("junk"), b"x").unwrap();
            fs::write(
                live.join(BACKUP_STAGING_MARKER_NAME),
                format!(
                    "{BACKUP_STAGING_MARKER_MAGIC}\npid={}\ndest={}\n",
                    std::process::id(),
                    tmp.path().join("bk-live").display()
                ),
            )
            .unwrap();
            let dest_live = tmp.path().join("bk-live");
            backup_data_dir(&src, &dest_live).expect("backup beside live staging");
            assert!(
                live.join("junk").is_file(),
                "live staging must be untouched"
            );
            assert!(verify_backup(&dest_live).is_ok());
            let _ = fs::remove_dir_all(&live);
        }
    }

    /// A backup destination holding only a root `.lock` entry is
    /// NOT empty: a backup never creates `<dest>/.lock` (it holds
    /// the source lock and a sibling destination lock), so any
    /// pre-existing entry at the destination — a regular `.lock`
    /// file, a `.lock` directory, a `.lock` symlink, or `.lock`
    /// beside any other entry — refuses the backup byte-identical.
    /// Restore keeps its older behaviour: an empty directory whose
    /// only entry is a regular `.lock` (the file `lock_for_offline`
    /// itself creates) is still an empty restore target, while a
    /// non-empty restore target is refused untouched.
    #[test]
    fn backup_destination_lone_lock_refused_restore_still_tolerates_it() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);

        // Lone regular `.lock` file: refused, byte-identical.
        let lone = tmp.path().join("bk-lone-lock");
        fs::create_dir_all(&lone).unwrap();
        fs::write(lone.join(DATA_DIR_LOCK_NAME), b"my precious lock").unwrap();
        let err = backup_data_dir(&src, &lone).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert!(err.to_string().contains("remove it yourself"), "{err}");
        assert_eq!(
            fs::read(lone.join(DATA_DIR_LOCK_NAME)).unwrap(),
            b"my precious lock",
            "a lone .lock at a backup destination must never be deleted"
        );
        assert!(!lone.join(BACKUP_MANIFEST_NAME).exists());

        // `.lock` as a directory: refused, intact.
        let lockdir = tmp.path().join("bk-lock-dir");
        fs::create_dir_all(lockdir.join(DATA_DIR_LOCK_NAME)).unwrap();
        fs::write(lockdir.join(DATA_DIR_LOCK_NAME).join("keep.txt"), b"keep").unwrap();
        let err = backup_data_dir(&src, &lockdir).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert_eq!(
            fs::read(lockdir.join(DATA_DIR_LOCK_NAME).join("keep.txt")).unwrap(),
            b"keep"
        );

        // `.lock` as a symlink: refused; link and target intact.
        #[cfg(unix)]
        {
            let linkdest = tmp.path().join("bk-lock-symlink");
            fs::create_dir_all(&linkdest).unwrap();
            let target = tmp.path().join("lock-target");
            fs::write(&target, b"target bytes").unwrap();
            std::os::unix::fs::symlink(&target, linkdest.join(DATA_DIR_LOCK_NAME)).unwrap();
            let err = backup_data_dir(&src, &linkdest).unwrap_err();
            assert!(err.to_string().contains("non-empty"), "{err}");
            assert!(linkdest
                .join(DATA_DIR_LOCK_NAME)
                .symlink_metadata()
                .unwrap()
                .file_type()
                .is_symlink());
            assert_eq!(fs::read(&target).unwrap(), b"target bytes");
        }

        // `.lock` plus another entry: refused, both intact.
        let plus = tmp.path().join("bk-lock-plus");
        fs::create_dir_all(&plus).unwrap();
        fs::write(plus.join(DATA_DIR_LOCK_NAME), b"lock bytes").unwrap();
        fs::write(plus.join("keep.txt"), b"user data").unwrap();
        let err = backup_data_dir(&src, &plus).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert_eq!(
            fs::read(plus.join(DATA_DIR_LOCK_NAME)).unwrap(),
            b"lock bytes"
        );
        assert_eq!(fs::read(plus.join("keep.txt")).unwrap(), b"user data");

        // Positive control: a pre-created EMPTY directory is still a
        // valid backup destination (only entries are refused).
        let emptydest = tmp.path().join("bk-empty");
        fs::create_dir_all(&emptydest).unwrap();
        backup_data_dir(&src, &emptydest).expect("backup into an empty directory");
        assert!(verify_backup(&emptydest).is_ok());

        // Restore is unchanged: an empty directory holding only a
        // regular `.lock` is an empty restore target.
        let backup = tmp.path().join("bk-good");
        backup_data_dir(&src, &backup).expect("backup to a fresh destination");
        let rlock = tmp.path().join("restore-lone-lock");
        fs::create_dir_all(&rlock).unwrap();
        fs::write(rlock.join(DATA_DIR_LOCK_NAME), b"lock state").unwrap();
        restore_backup(&backup, &rlock).expect("restore into a directory holding only .lock");
        assert_eq!(
            fs::read(rlock.join(DATA_DIR_LOCK_NAME)).unwrap(),
            b"lock state",
            "the pre-existing restore-target lock file stays"
        );
        assert_eq!(
            fs::read(rlock.join("sym")).unwrap(),
            fs::read(src.join("sym")).unwrap(),
            "restored dictionary is byte-identical to the source"
        );

        // Restore into a non-empty directory: refused, untouched,
        // and the lock file the attempt created is removed again.
        let rnonempty = tmp.path().join("restore-nonempty");
        fs::create_dir_all(&rnonempty).unwrap();
        fs::write(rnonempty.join("keep.txt"), b"user data").unwrap();
        let err = restore_backup(&backup, &rnonempty).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert_eq!(fs::read(rnonempty.join("keep.txt")).unwrap(), b"user data");
        assert!(
            !rnonempty.join(DATA_DIR_LOCK_NAME).exists(),
            "a refused restore leaves the target as found"
        );
        assert!(!rnonempty.join("sym").exists());
    }

    /// Recompute a manifest's end-line CRC32C from its body lines
    /// (the cheap tamper a CRC-only verify cannot distinguish),
    /// preserving any fifth end-line field untouched.
    fn fix_manifest_end_crc(lines: &mut [String]) {
        let end_idx = lines
            .iter()
            .position(|l| l.starts_with("end\t"))
            .expect("manifest end line");
        let body: String = lines[..end_idx].iter().map(|l| format!("{l}\n")).collect();
        let new_crc = crc32c(body.as_bytes());
        let mut fields: Vec<&str> = lines[end_idx].split('\t').collect();
        fields[3] = Box::leak(format!("{new_crc:08x}").into_boxed_str());
        lines[end_idx] = fields.join("\t");
    }

    fn read_manifest_lines(backup: &Path) -> Vec<String> {
        fs::read_to_string(backup.join(BACKUP_MANIFEST_NAME))
            .unwrap()
            .lines()
            .map(|l| l.to_string())
            .collect()
    }

    fn write_manifest_lines(backup: &Path, lines: &[String]) {
        fs::write(backup.join(BACKUP_MANIFEST_NAME), lines.join("\n") + "\n").unwrap();
    }

    #[test]
    fn backup_dest_lock_refuses_second_holder() {
        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("dest");
        let first = lock_backup_dest(&dest).unwrap();
        let lock_path = backup_dest_lock_path(&dest);
        assert!(lock_path.is_file(), "sibling lock file created");
        assert_eq!(lock_path.parent(), Some(tmp.path()));
        // In-process second holder: refused, not queued.
        let err = match lock_backup_dest(&dest) {
            Ok(_) => panic!("second in-process holder must be refused"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("already in use"), "{err}");
        // Cross-process mechanics: a fresh fd on the same lock file
        // cannot take the OS lock while the first guard holds it.
        let other = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        assert!(other.try_lock().is_err());
        drop(first);
        // After release the destination is lockable again.
        let again = lock_backup_dest(&dest).unwrap();
        drop(again);
    }

    #[test]
    fn verify_reports_sha256_integrity_and_manifest_digest() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        let report = backup_data_dir(&src, &backup).unwrap();
        let manifest_bytes = fs::read(backup.join(BACKUP_MANIFEST_NAME)).unwrap();
        let want_sha = sha256_hex(&manifest_bytes);
        assert_eq!(report.manifest_sha256, want_sha);
        let verify = verify_backup(&backup).unwrap();
        assert_eq!(verify.integrity, "sha256");
        assert_eq!(verify.manifest_sha256, want_sha);
        assert!(manifest_bytes.starts_with(b"esuyo-backup\t4\n"));
    }

    #[test]
    fn crc_only_rewrite_tamper_caught_by_manifest_digest() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        backup_data_dir(&src, &backup).unwrap();

        // Tamper 1 (manifest only): change a recorded mtime and fix
        // only the end-line CRC32C, leaving the recorded manifest
        // SHA-256 stale. Verify must fail on the manifest digest.
        let mut lines = read_manifest_lines(&backup);
        for line in lines.iter_mut() {
            if line.starts_with("file\t") {
                let mut fields: Vec<String> = line.split('\t').map(|s| s.to_string()).collect();
                fields[3] = "9999999999999".to_string();
                *line = fields.join("\t");
                break;
            }
        }
        fix_manifest_end_crc(&mut lines);
        write_manifest_lines(&backup, &lines);
        let err = verify_backup(&backup).unwrap_err();
        assert!(err.to_string().contains("manifest SHA-256"), "{err}");
    }

    #[test]
    fn crc_rewrite_tamper_caught_by_per_file_sha256() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        backup_data_dir(&src, &backup).unwrap();

        // Flip a data byte and rewrite its recorded CRC32C (and the
        // manifest end CRC) to match, leaving the recorded SHA-256
        // stale: the exact negative control for CRC-only verify.
        let victim = backup.join(BACKUP_DATA_DIR).join("sym");
        let mut bytes = fs::read(&victim).unwrap();
        bytes[0] ^= 0xFF;
        fs::write(&victim, &bytes).unwrap();
        let new_crc = crc32c(&bytes);
        let mut lines = read_manifest_lines(&backup);
        let mut fixed = false;
        for line in lines.iter_mut() {
            if line.starts_with("file\t") && line.ends_with("\tsym") {
                let mut fields: Vec<String> = line.split('\t').map(|s| s.to_string()).collect();
                assert_eq!(fields.len(), 6, "v4 file line keeps its sha field");
                fields[1] = format!("{new_crc:08x}");
                // Also refresh the recorded manifest digest, so this
                // tamper isolates the per-file SHA-256 check (it is
                // still an unkeyed digest: a full rewrite that fixes
                // every digest is indistinguishable by construction,
                // which is why the digest is printed for pinning).
                *line = fields.join("\t");
                fixed = true;
            }
        }
        assert!(fixed, "sym file line found");
        fix_manifest_end_crc(&mut lines);
        // Refresh the end-line manifest digest over the tampered body:
        // this models the tamperer who fixes every manifest-internal
        // digest; per-file SHA-256 must still catch the data change.
        let end_idx = lines
            .iter()
            .position(|l| l.starts_with("end\t"))
            .expect("end line");
        let body: String = lines[..end_idx].iter().map(|l| format!("{l}\n")).collect();
        let digest = sha256_hex(body.as_bytes());
        let mut fields: Vec<String> = lines[end_idx].split('\t').map(|s| s.to_string()).collect();
        assert_eq!(fields.len(), 5);
        fields[4] = digest;
        lines[end_idx] = fields.join("\t");
        write_manifest_lines(&backup, &lines);

        let err = verify_backup(&backup).unwrap_err();
        assert!(err.to_string().contains("SHA-256"), "{err}");
    }

    #[test]
    fn legacy_crc_only_backup_verifies_and_restores_with_notice() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        backup_data_dir(&src, &backup).unwrap();

        // Downgrade the manifest to the legacy v2 shape: header 2,
        // file lines without the SHA-256 field, end line without a
        // manifest digest, end CRC recomputed. (Offline manifests
        // carry no v3-only lines to strip.)
        let mut lines = read_manifest_lines(&backup);
        lines[0] = "esuyo-backup\t2".to_string();
        for line in lines.iter_mut() {
            if line.starts_with("file\t") || line.starts_with("reffile\t") {
                let fields: Vec<&str> = line.split('\t').collect();
                assert_eq!(fields.len(), 6);
                *line = [fields[0], fields[1], fields[2], fields[3], fields[5]].join("\t");
            } else if line.starts_with("end\t") {
                let fields: Vec<&str> = line.split('\t').collect();
                *line = fields[..4].join("\t");
            }
        }
        fix_manifest_end_crc(&mut lines);
        write_manifest_lines(&backup, &lines);

        let verify = verify_backup(&backup).unwrap();
        assert_eq!(verify.integrity, "legacy_crc_only");
        assert!(!verify.manifest_sha256.is_empty());
        let restored = tmp.path().join("restored-legacy");
        let report = restore_backup(&backup, &restored).unwrap();
        assert_eq!(report.wal_seq, None);
        assert_eq!(tree_map(&restored), tree_map(&src));
    }

    #[test]
    fn failed_restore_midway_removes_partial_tree() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        backup_data_dir(&src, &backup).unwrap();

        // Success into a pre-existing empty directory.
        let empty_ok = tmp.path().join("empty-ok");
        fs::create_dir_all(&empty_ok).unwrap();
        restore_backup(&backup, &empty_ok).unwrap();
        assert_eq!(tree_map(&empty_ok), tree_map(&src));

        // Failure after the first copied file, into a pre-existing
        // empty directory: the partial tree (and the lock file the
        // restore created) must be gone, leaving the directory
        // empty as found — not a half-restored tree.
        let empty = tmp.path().join("empty");
        fs::create_dir_all(&empty).unwrap();
        let err = restore_backup_inner(&backup, &empty, Some(0), false).unwrap_err();
        assert!(err.to_string().contains("injected"), "{err}");
        assert!(empty.is_dir());
        assert_eq!(
            fs::read_dir(&empty).unwrap().count(),
            0,
            "partial restore must be removed from a pre-existing empty dir"
        );

        // Failure into a not-yet-existing target removes it entirely.
        let missing = tmp.path().join("missing-target");
        assert!(restore_backup_inner(&backup, &missing, Some(0), false).is_err());
        assert!(!missing.exists());

        // The emptied directory is reusable for a full restore.
        assert!(restore_backup(&backup, &empty).is_ok());
        assert_eq!(tree_map(&empty), tree_map(&src));
    }

    #[test]
    fn verify_backup_writes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(&src).unwrap();
        write_tree(&src);
        let backup = tmp.path().join("backup");
        backup_data_dir(&src, &backup).unwrap();

        let listing = |dir: &Path| -> BTreeSet<String> {
            fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect()
        };
        let root_before = listing(&backup);
        let data_before = listing(&backup.join(BACKUP_DATA_DIR));
        let tree_before = tree_map(&backup.join(BACKUP_DATA_DIR));

        verify_backup(&backup).unwrap();

        assert_eq!(listing(&backup), root_before);
        assert_eq!(listing(&backup.join(BACKUP_DATA_DIR)), data_before);
        assert_eq!(tree_map(&backup.join(BACKUP_DATA_DIR)), tree_before);
        // In particular, verify creates no lock file anywhere.
        assert!(!backup.join(DATA_DIR_LOCK_NAME).exists());
        assert!(!backup
            .join(BACKUP_DATA_DIR)
            .join(DATA_DIR_LOCK_NAME)
            .exists());
    }
}
