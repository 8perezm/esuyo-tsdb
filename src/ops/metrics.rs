use super::*;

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
    pub(super) connections_current: AtomicI64,
    pub(super) connections_total: AtomicU64,
    statements_ok: [AtomicU64; STATEMENT_KIND_COUNT],
    statements_err: [AtomicU64; STATEMENT_KIND_COUNT],
    pub(super) latency_buckets: [AtomicU64; LATENCY_BUCKETS_SECS.len()],
    latency_sum_nanos: AtomicU64,
    pub(super) latency_count: AtomicU64,
    pub(super) rows_ingested: AtomicU64,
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
pub struct ConnectionGuard(pub(super) Arc<MetricsRegistry>);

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
    /// Deferred-delete generations (`.drop-trash-*` dirs) still on
    /// disk under the hot root (#248): excluded from the counts
    /// above and accounted here instead.
    pub drop_trash_dirs: Option<u64>,
    pub drop_trash_bytes: Option<u64>,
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
    if let Some(v) = snap.drop_trash_dirs {
        help(
            "esuyo_drop_trash_dirs",
            "gauge",
            "Deferred-delete generation directories (.drop-trash-*) still on disk under the data root; excluded from table/partition counts.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_drop_trash_dirs", "", v as f64);
    }
    if let Some(v) = snap.drop_trash_bytes {
        help(
            "esuyo_drop_trash_bytes",
            "gauge",
            "Bytes held by deferred-delete generations (.drop-trash-* directories) under the data root.",
            &mut out,
        );
        render_gauge(&mut out, "esuyo_drop_trash_bytes", "", v as f64);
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

/// [`readiness`] plus the #602 quorum gate: a Raft leader that has
/// not heard from a voting majority within its lease
/// (`leader_quorum_fresh` false), e.g. both followers killed,
/// is not ready even though Openraft still calls it `leader`.
/// Followers and non-Raft roles are unaffected (a follower ages
/// into `candidate`, which [`readiness`] already refuses).
pub fn readiness_with_quorum_fresh(
    role: Option<Role>,
    is_raft: bool,
    raft_state: &str,
    raft_failed: bool,
    leader_quorum_fresh: bool,
) -> bool {
    readiness(role, is_raft, raft_state, raft_failed)
        && !(is_raft && raft_state == "leader" && !leader_quorum_fresh)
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
    let (tables, partitions, sealed, _, _) = scan_counts(root);
    (tables, partitions, sealed)
}

/// Deferred-delete generations under `root`: `(directories, bytes)`
/// of every `.drop-trash-*` directory in a date directory (#248).
/// These generations are already detached from their tables; they
/// hold disk until the background reaper (or a sweep) removes them.
pub fn drop_trash_stats(root: &Path) -> (u64, u64) {
    let (_, _, _, dirs, bytes) = scan_counts(root);
    (dirs, bytes)
}

/// One filesystem scan for [`count_partitions`] plus the deferred
/// `.drop-trash-*` accounting: `(tables, partitions, sealed,
/// trash_dirs, trash_bytes)`. Trash directories are NEVER counted
/// as tables/partitions (#248) — a dropped generation awaiting
/// physical deletion is not a live table.
fn scan_counts(root: &Path) -> (u64, u64, u64, u64, u64) {
    let mut tables = BTreeSet::new();
    let mut partitions = 0u64;
    let mut sealed = 0u64;
    let mut trash_dirs = 0u64;
    let mut trash_bytes = 0u64;
    let Ok(date_dirs) = fs::read_dir(root) else {
        return (0, 0, 0, 0, 0);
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
            if !p.is_dir() {
                continue;
            }
            if let Ok(name) = entry.file_name().into_string() {
                if crate::database::is_drop_trash_name(&name) {
                    trash_dirs += 1;
                    trash_bytes += dir_file_bytes(&p);
                    continue;
                }
                if p.join(".schema").is_file() {
                    tables.insert(name);
                }
            }
            if !p.join(".schema").is_file() {
                continue;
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
    (
        tables.len() as u64,
        partitions,
        sealed,
        trash_dirs,
        trash_bytes,
    )
}

/// Total file bytes under `dir`, recursively. Symlinks are not
/// followed (their own length counts, a link target never does);
/// unreadable entries contribute nothing. Scrape-time only.
fn dir_file_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_dir() {
            total += dir_file_bytes(&path);
        } else if let Ok(md) = entry.metadata() {
            total += md.len();
        }
    }
    total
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
        let (tables, partitions, sealed, trash_dirs, trash_bytes) = scan_counts(r);
        snap.tables = Some(tables);
        snap.partitions = Some(partitions);
        snap.sealed_partitions = Some(sealed);
        snap.drop_trash_dirs = Some(trash_dirs);
        snap.drop_trash_bytes = Some(trash_bytes);
    } else {
        snap.partitions = Some(0);
        snap.sealed_partitions = Some(0);
        snap.tables = Some(0);
        snap.drop_trash_dirs = Some(0);
        snap.drop_trash_bytes = Some(0);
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
                snap.ready = readiness_with_quorum_fresh(
                    Some(role),
                    true,
                    &info.raft_state,
                    info.failed.is_some(),
                    info.leader_quorum_fresh,
                );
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
