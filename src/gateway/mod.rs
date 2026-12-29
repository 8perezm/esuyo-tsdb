//! Phase 5b read gateway: a PostgreSQL-protocol proxy in front of an
//! esuyo-tsdb cluster (1 leader + N replicas).
//!
//! The gateway terminates client startup/auth itself, then relays
//! whole *statement batches* (a simple `Query`, or an extended
//! Parse/Bind/Describe/Execute…Sync sequence) to a chosen backend
//! without decoding result rows. Routing is by statement class plus
//! the session consistency mode (`leader` / `eventual` /
//! `read_your_writes` / `seq:<n>`), transaction pinning, prepared
//! statement replay across backends, and portal-suspension pinning.
//! See <https://esuyo.com/tsdb/docs/run/gateway/> for the full design and failure semantics.

pub mod classify;
pub mod proto;

mod backend;
mod session;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore};

use crate::pg::AuthMode;
use crate::repl::Role;

pub use classify::Consistency;

/// One cluster node as given to the gateway: `--node pg@repl`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeSpec {
    pub pg_addr: SocketAddr,
    pub repl_addr: SocketAddr,
}

impl NodeSpec {
    pub fn parse(s: &str) -> Result<Self, String> {
        let (pg, repl) = s
            .split_once('@')
            .ok_or_else(|| format!("--node expects <pg_host:port>@<repl_host:port>, got {s:?}"))?;
        let parse_addr = |v: &str, what: &str| {
            v.parse::<SocketAddr>()
                .map_err(|e| format!("--node {what} address {v:?}: {e}"))
        };
        Ok(NodeSpec {
            pg_addr: parse_addr(pg, "pg")?,
            repl_addr: parse_addr(repl, "repl")?,
        })
    }

    pub fn label(&self) -> String {
        format!("{}@{}", self.pg_addr, self.repl_addr)
    }
}

#[derive(Clone)]
pub struct GatewayConfig {
    pub listen: SocketAddr,
    /// Accepted client user name.
    pub user: String,
    /// Client password (required unless `auth` is Trust).
    pub password: Option<String>,
    /// Auth mode for clients terminating at the gateway.
    pub auth: AuthMode,
    /// All cluster nodes (role discovered dynamically by polling).
    pub nodes: Vec<NodeSpec>,
    /// Cluster secret for the replication admin (status) protocol.
    pub cluster_secret: Option<Vec<u8>>,
    /// User the gateway itself connects to backends as.
    pub backend_user: String,
    pub backend_password: Option<String>,
    pub backend_auth: AuthMode,
    /// Replicas lagging more than this many records behind the leader
    /// are ineligible for reads.
    pub max_lag_records: u64,
    /// Same, in milliseconds of observed lag (0 = disabled).
    pub max_lag_ms: u64,
    pub poll_interval_ms: u64,
    /// Budget for `esuyo_wait_for_seq` verification on a replica
    /// before falling back to the leader (read-your-writes).
    pub wait_for_seq_timeout_ms: u64,
    pub max_connections: usize,
    pub idle_timeout_secs: u64,
    pub log_routing: bool,
    pub max_frame_bytes: usize,
}

impl std::fmt::Debug for GatewayConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayConfig")
            .field("listen", &self.listen)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("auth", &self.auth)
            .field("nodes", &self.nodes)
            .field(
                "cluster_secret",
                &self.cluster_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("backend_user", &self.backend_user)
            .field("backend_password", &"<redacted>")
            .field("backend_auth", &self.backend_auth)
            .field("max_lag_records", &self.max_lag_records)
            .field("max_lag_ms", &self.max_lag_ms)
            .field("poll_interval_ms", &self.poll_interval_ms)
            .field("wait_for_seq_timeout_ms", &self.wait_for_seq_timeout_ms)
            .field("max_connections", &self.max_connections)
            .field("idle_timeout_secs", &self.idle_timeout_secs)
            .field("log_routing", &self.log_routing)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .finish()
    }
}

impl Default for GatewayConfig {
    fn default() -> Self {
        GatewayConfig {
            listen: "127.0.0.1:5432"
                .parse()
                .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], 5432))),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Scram,
            nodes: Vec::new(),
            cluster_secret: None,
            backend_user: "esuyo".to_string(),
            backend_password: None,
            backend_auth: AuthMode::Scram,
            max_lag_records: 1000,
            max_lag_ms: 0,
            // 250ms (Phase 7d item 6 failover budget): the gateway
            // discovers a new leader only via these status polls, so
            // poll interval directly bounds leader-switch latency
            // after an election (~2 polls worst case = 500ms).
            poll_interval_ms: 250,
            wait_for_seq_timeout_ms: 2000,
            max_connections: 100,
            idle_timeout_secs: 0,
            log_routing: false,
            max_frame_bytes: proto::MAX_FRAME_BYTES,
        }
    }
}

/// One node's raw polled state during a snapshot:
/// (role, term, healthy, applied_seq, wal_last_seq, last change).
type RawNodeSnapshot = (Option<Role>, u64, bool, u64, u64, Option<Instant>);

/// Snapshot of one node's routing-relevant state.
#[derive(Debug, Clone)]
pub struct NodeInfo {
    pub idx: usize,
    pub spec: NodeSpec,
    pub role: Option<Role>,
    pub term: u64,
    pub healthy: bool,
    pub applied_seq: u64,
    /// Leader: its WAL last seq. Replica: its WAL last seq (≈ applied).
    pub last_seq: u64,
    pub lag_records: u64,
    pub lag_ms: u64,
    pub reads: u64,
    pub writes: u64,
    pub in_flight: i64,
}

#[derive(Debug, Default)]
struct NodeMutable {
    role: Option<Role>,
    term: u64,
    healthy: bool,
    applied_seq: u64,
    wal_last_seq: u64,
    last_applied_change: Option<Instant>,
}

struct NodeShared {
    spec: NodeSpec,
    mutable: Mutex<NodeMutable>,
    reads: AtomicU64,
    writes: AtomicU64,
    in_flight: AtomicI64,
}

/// Where a client `CancelRequest` should be forwarded.
#[derive(Debug, Clone)]
pub struct CancelTarget {
    pub pg_addr: SocketAddr,
    pub backend_pid: i32,
    pub backend_secret: i32,
}

pub type CancelRegistry = Arc<Mutex<HashMap<i32, (i32, Option<CancelTarget>)>>>;

pub struct ClusterState {
    nodes: Vec<Arc<NodeShared>>,
    config: GatewayConfig,
    /// Statement/connection counters for the operability endpoint
    /// (see `crate::ops`); recorded per backend attempt in
    /// `session::Session::attempt_on_node_inner`'s wrapper.
    metrics: Arc<crate::ops::MetricsRegistry>,
    /// Serializes poll rounds: the background poll loop and the
    /// on-demand re-discovery triggered by session failures
    /// (Phase 7f Bug #23) must not run admin rounds concurrently.
    poll_lock: Mutex<()>,
    /// Failed client-authentication backoff (M-4).
    pub(crate) auth_throttle: Arc<crate::auth_throttle::AuthThrottle>,
    /// Last leader identity already written to the log (#506):
    /// outer `None` = no poll round observed yet, `Some(leader)`
    /// = that leader (itself possibly `None`) was the last logged.
    leader_log_state: std::sync::Mutex<Option<Option<usize>>>,
}

impl ClusterState {
    pub fn new(config: GatewayConfig) -> Arc<Self> {
        let nodes = config
            .nodes
            .iter()
            .map(|spec| {
                Arc::new(NodeShared {
                    spec: spec.clone(),
                    mutable: Mutex::new(NodeMutable::default()),
                    reads: AtomicU64::new(0),
                    writes: AtomicU64::new(0),
                    in_flight: AtomicI64::new(0),
                })
            })
            .collect();
        Arc::new(ClusterState {
            nodes,
            config,
            metrics: Arc::new(crate::ops::MetricsRegistry::new()),
            poll_lock: Mutex::new(()),
            auth_throttle: Arc::new(crate::auth_throttle::AuthThrottle::from_env()),
            leader_log_state: std::sync::Mutex::new(None),
        })
    }

    pub fn config(&self) -> &GatewayConfig {
        &self.config
    }

    /// Metrics registry for the operability endpoint (see
    /// `crate::ops`).
    pub fn metrics_registry(&self) -> Arc<crate::ops::MetricsRegistry> {
        Arc::clone(&self.metrics)
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn node_spec(&self, idx: usize) -> Option<NodeSpec> {
        self.nodes.get(idx).map(|n| n.spec.clone())
    }

    pub async fn mark_unhealthy(&self, idx: usize) {
        if let Some(n) = self.nodes.get(idx) {
            n.mutable.lock().await.healthy = false;
        }
    }

    pub async fn mark_healthy(&self, idx: usize) {
        if let Some(n) = self.nodes.get(idx) {
            n.mutable.lock().await.healthy = true;
        }
    }

    pub fn note_read_routed(&self, idx: usize) {
        if let Some(n) = self.nodes.get(idx) {
            n.reads.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn note_write_routed(&self, idx: usize) {
        if let Some(n) = self.nodes.get(idx) {
            n.writes.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn in_flight_inc(&self, idx: usize) {
        if let Some(n) = self.nodes.get(idx) {
            n.in_flight.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn in_flight_dec(&self, idx: usize) {
        if let Some(n) = self.nodes.get(idx) {
            n.in_flight.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Consistent-ish snapshot with lags computed against the current
    /// leader candidate's last seq.
    pub async fn snapshot(&self) -> Vec<NodeInfo> {
        let mut raw: Vec<RawNodeSnapshot> = Vec::with_capacity(self.nodes.len());
        for n in &self.nodes {
            let g = n.mutable.lock().await;
            raw.push((
                g.role,
                g.term,
                g.healthy,
                g.applied_seq,
                g.wal_last_seq,
                g.last_applied_change,
            ));
        }
        let leader_last = raw
            .iter()
            .filter(|(role, _, healthy, _, _, _)| *healthy && matches!(role, Some(Role::Leader)))
            .map(|(_, _, _, _, wal_last, _)| *wal_last)
            .max()
            .unwrap_or(0);
        let now = Instant::now();
        let mut out = Vec::with_capacity(self.nodes.len());
        for (idx, n) in self.nodes.iter().enumerate() {
            let (role, term, healthy, applied, wal_last, changed_at) = raw[idx];
            let lag_records = leader_last.saturating_sub(wal_last);
            let lag_ms = if lag_records > 0 {
                match changed_at {
                    Some(t) => now.duration_since(t).as_millis() as u64,
                    None => 0,
                }
            } else {
                0
            };
            out.push(NodeInfo {
                idx,
                spec: n.spec.clone(),
                role,
                term,
                healthy,
                applied_seq: applied,
                last_seq: wal_last,
                lag_records,
                lag_ms,
                reads: n.reads.load(Ordering::Relaxed),
                writes: n.writes.load(Ordering::Relaxed),
                in_flight: n.in_flight.load(Ordering::Relaxed),
            });
        }
        out
    }

    /// Leader = healthy node with role Leader and the highest term.
    /// A fenced or old-term leader is never chosen. Falls back to a
    /// healthy Standalone node when the cluster reports no leader at
    /// all (single-node setups).
    pub async fn leader_idx(&self) -> Option<usize> {
        let infos = self.snapshot().await;
        Self::leader_from(&infos)
    }

    pub fn leader_from(infos: &[NodeInfo]) -> Option<usize> {
        let mut best: Option<&NodeInfo> = None;
        for info in infos {
            if !info.healthy || info.role != Some(Role::Leader) {
                continue;
            }
            match best {
                None => best = Some(info),
                Some(b) => {
                    if info.term > b.term || (info.term == b.term && info.last_seq > b.last_seq) {
                        best = Some(info);
                    }
                }
            }
        }
        if let Some(b) = best {
            return Some(b.idx);
        }
        infos
            .iter()
            .find(|i| i.healthy && i.role == Some(Role::Standalone))
            .map(|i| i.idx)
    }

    /// Replicas eligible for reads under the configured lag limits.
    pub fn eligible_replicas(&self, infos: &[NodeInfo]) -> Vec<usize> {
        infos
            .iter()
            .filter(|i| {
                i.healthy
                    && matches!(i.role, Some(Role::Replica) | Some(Role::Standalone))
                    && i.lag_records <= self.config.max_lag_records
                    && (self.config.max_lag_ms == 0 || i.lag_ms <= self.config.max_lag_ms)
            })
            .map(|i| i.idx)
            .collect()
    }

    pub async fn summary_text(&self) -> String {
        let infos = self.snapshot().await;
        let leader = Self::leader_from(&infos);
        let mut lines = vec![format!(
            "gateway nodes={} leader={}",
            infos.len(),
            leader
                .and_then(|i| infos.get(i))
                .map(|i| i.spec.label())
                .unwrap_or_else(|| "none".to_string())
        )];
        for i in &infos {
            lines.push(format!(
                "node={} role={} term={} healthy={} applied_seq={} lag_records={} lag_ms={} reads={} writes={} in_flight={}",
                i.spec.label(),
                i.role.map(|r| r.as_str()).unwrap_or("unknown"),
                i.term,
                i.healthy,
                i.applied_seq,
                i.lag_records,
                i.lag_ms,
                i.reads,
                i.writes,
                i.in_flight
            ));
        }
        lines.join("\n")
    }

    /// One poll round against every node's repl admin `status`.
    /// Serialized via `poll_lock`; safe (and intended) to call
    /// on-demand from a session that just hit a backend failure —
    /// a caller that arrives while a round is in flight waits for
    /// that round's fresh state instead of starting a second one.
    pub async fn poll_once(&self) {
        use futures::stream::{FuturesUnordered, StreamExt as _};

        let _guard = self.poll_lock.lock().await;
        let mut futs = FuturesUnordered::new();
        for (idx, n) in self.nodes.iter().enumerate() {
            let secret = self.config.cluster_secret.clone();
            let addr = n.spec.repl_addr.to_string();
            let label = format!("gateway-{}-{idx}", std::process::id());
            futs.push(async move {
                let res = tokio::time::timeout(
                    Duration::from_secs(3),
                    crate::repl::net::admin_command(&addr, &secret, &label, "status", ""),
                )
                .await;
                (idx, res)
            });
        }
        // Apply each node's result as it arrives, not after every node has
        // answered: one frozen or partitioned node otherwise stretches the
        // whole round to its 3 s timeout and delays publishing a newly
        // elected leader's status by that much (twice over, across round
        // boundaries) even though the other nodes answered instantly.
        while let Some((idx, res)) = futs.next().await {
            let parsed = match res {
                Ok(Ok(text)) => parse_status_text(&text),
                _ => None,
            };
            let n = &self.nodes[idx];
            let mut g = n.mutable.lock().await;
            match parsed {
                Some((role, term, applied, wal_last)) => {
                    if applied != g.applied_seq {
                        g.last_applied_change = Some(Instant::now());
                    }
                    g.role = Some(role);
                    g.term = term;
                    g.applied_seq = applied;
                    g.wal_last_seq = wal_last;
                    g.healthy = true;
                }
                None => {
                    g.healthy = false;
                }
            }
        }
        // Log leader changes (#506): the gateway previously logged
        // no leader/election lines at all, so a failover could not
        // be placed in wall-clock time from its log. One line per
        // change (plus the first observation), via the one
        // timestamped logging path.
        let infos = self.snapshot().await;
        let current = Self::leader_from(&infos);
        let mut state = crate::lock(&self.leader_log_state);
        if let Some(msg) = leader_log_message(*state, current, &infos) {
            *state = Some(current);
            drop(state);
            crate::log_line!("{msg}");
        }
    }

    async fn poll_loop(self: Arc<Self>) {
        loop {
            self.poll_once().await;
            tokio::time::sleep(Duration::from_millis(self.config.poll_interval_ms.max(10))).await;
        }
    }
}

/// Leader label for log lines: the node's own label, or `none`.
fn leader_label(infos: &[NodeInfo], idx: Option<usize>) -> String {
    idx.and_then(|i| infos.get(i))
        .map(|info| info.spec.label())
        .unwrap_or_else(|| "none".to_string())
}

/// The log line for a poll round's leader observation (#506), or
/// `None` when the leader is unchanged since the last logged one.
/// `state` is the outer-`None`-unobserved / `Some(last)` pair held
/// in [`ClusterState::leader_log_state`].
fn leader_log_message(
    state: Option<Option<usize>>,
    current: Option<usize>,
    infos: &[NodeInfo],
) -> Option<String> {
    let term = current
        .and_then(|i| infos.get(i))
        .map(|info| info.term)
        .unwrap_or(0);
    match state {
        None => Some(format!(
            "[gateway] leader: {} (term {term})",
            leader_label(infos, current)
        )),
        Some(previous) if previous != current => Some(format!(
            "[gateway] leader changed: {} -> {} (term {term})",
            leader_label(infos, previous),
            leader_label(infos, current)
        )),
        Some(_) => None,
    }
}

fn parse_status_text(text: &str) -> Option<(Role, u64, u64, u64)> {
    let mut role = None;
    let mut term = 0u64;
    let mut applied = 0u64;
    let mut wal_last = 0u64;
    for line in text.lines() {
        if let Some((k, v)) = line.split_once('=') {
            match k.trim() {
                "role" => role = Role::parse(v),
                "term" => term = v.trim().parse().unwrap_or(0),
                "applied_seq" => applied = v.trim().parse().unwrap_or(0),
                "wal_last_seq" => wal_last = v.trim().parse().unwrap_or(0),
                _ => {}
            }
        }
    }
    let role = role?;
    if wal_last == 0 {
        wal_last = applied;
    }
    Some((role, term, applied, wal_last))
}

/// Handle to a running gateway.
pub struct GatewayHandle {
    addr: SocketAddr,
    shutdown_tx: Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    task: Option<tokio::task::JoinHandle<()>>,
    poll_task: Option<tokio::task::JoinHandle<()>>,
    pub cluster: Arc<ClusterState>,
}

impl GatewayHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(mut self) {
        if let Some(t) = self.poll_task.take() {
            t.abort();
        }
        if let Ok(mut slot) = self.shutdown_tx.lock() {
            if let Some(tx) = slot.take() {
                let _ = tx.send(());
            }
        }
        if let Some(t) = self.task.take() {
            let _ = t.await;
        }
    }
}

impl Drop for GatewayHandle {
    fn drop(&mut self) {
        if let Some(t) = &self.poll_task {
            t.abort();
        }
        if let Ok(mut slot) = self.shutdown_tx.lock() {
            if let Some(tx) = slot.take() {
                let _ = tx.send(());
            }
        }
    }
}

/// Gateway-issued BackendKeyData identity allocator.
pub struct PidAllocator {
    next: AtomicI32,
}

impl PidAllocator {
    pub fn new() -> Self {
        PidAllocator {
            next: AtomicI32::new(100_000),
        }
    }
    pub fn alloc(&self) -> Option<(i32, i32)> {
        let pid = self.next.fetch_add(1, Ordering::Relaxed);
        let b = proto::random_bytes(4).ok()?;
        Some((pid, i32::from_le_bytes([b[0], b[1], b[2], b[3]])))
    }
}

impl Default for PidAllocator {
    fn default() -> Self {
        Self::new()
    }
}

/// Start the gateway (polling + accept loop) on `config.listen`
/// (port 0 picks a free port). The first poll round runs before this
/// returns so routing has fresh state immediately.
pub async fn start(config: GatewayConfig) -> std::io::Result<GatewayHandle> {
    if config.auth == AuthMode::Trust && !config.listen.ip().is_loopback() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "trust authentication is only allowed on loopback addresses",
        ));
    }
    if config.auth != AuthMode::Trust
        && config
            .password
            .as_deref()
            .map(|p| p.trim().is_empty())
            .unwrap_or(true)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "a non-empty client password is required for password authentication modes (use --password-file or ESUYO_PASSWORD)",
        ));
    }
    if config.backend_auth != AuthMode::Trust
        && config
            .backend_password
            .as_deref()
            .map(|p| p.trim().is_empty())
            .unwrap_or(true)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "a non-empty backend password is required when backend authentication is not trust (use --backend-password-file or ESUYO_BACKEND_PASSWORD)",
        ));
    }
    // Owner decision 2026-12-16: weak *configured* passwords only
    // warn at startup; they never refuse to start.
    crate::sql::roles::warn_if_weak_configured_password(
        config.password.as_deref(),
        "gateway client",
    );
    crate::sql::roles::warn_if_weak_configured_password(
        config.backend_password.as_deref(),
        "gateway backend",
    );
    if config.nodes.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "gateway needs at least one --node",
        ));
    }
    let listener = TcpListener::bind(config.listen).await?;
    let addr = listener.local_addr()?;
    let cluster = ClusterState::new(config.clone());
    // Fresh state before serving (bounded by the poll's own timeouts).
    cluster.poll_once().await;
    let poll_task = {
        let c = Arc::clone(&cluster);
        tokio::spawn(async move { c.poll_loop().await })
    };
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let cancel_registry: CancelRegistry = Arc::new(Mutex::new(HashMap::new()));
    let pid_alloc = Arc::new(PidAllocator::new());
    let semaphore = Arc::new(Semaphore::new(config.max_connections.max(1)));
    // Total accepted-socket ceiling: normal pre-auth + authenticated
    // sessions plus parked/overflow-held failures.
    let total_cap = config.max_connections.max(1).saturating_add(
        (cluster.auth_throttle.parked_total_limit() as usize)
            .saturating_mul(3)
            .saturating_add(1024),
    );
    let total_sem = Arc::new(Semaphore::new(total_cap));
    let cfg = Arc::new(config);
    let cluster_task = Arc::clone(&cluster);
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    let total_permit = match Arc::clone(&total_sem).try_acquire_owned() {
                        Ok(p) => p,
                        Err(_) => continue,
                    };
                    let permit = match Arc::clone(&semaphore).try_acquire_owned() {
                        Ok(p) => p,
                        Err(_) => {
                            let mut s = stream;
                            let frame = proto::msg_error_response(
                                "53300", "FATAL", "too many connections",
                            );
                            let _ = proto::write_raw(&mut s, &frame).await;
                            continue;
                        }
                    };
                    let cluster2 = Arc::clone(&cluster_task);
                    let cfg2 = Arc::clone(&cfg);
                    let reg = Arc::clone(&cancel_registry);
                    let alloc = Arc::clone(&pid_alloc);
                    let conn_guard = cluster_task.metrics_registry().connection_guard();
                    tokio::spawn(async move {
                        let _total_permit = total_permit;
                        let _conn_guard = conn_guard;
                        // CancelRequests arrive on their own connections.
                        let _ = session::handle_connection(
                            stream, peer, cluster2, cfg2, reg, alloc, Some(permit),
                        )
                        .await;
                    });
                }
            }
        }
    });
    Ok(GatewayHandle {
        addr,
        shutdown_tx: Arc::new(std::sync::Mutex::new(Some(shutdown_tx))),
        task: Some(task),
        poll_task: Some(poll_task),
        cluster,
    })
}

/// Serve until `shutdown` resolves.
pub async fn serve<F>(config: GatewayConfig, shutdown: F) -> std::io::Result<()>
where
    F: std::future::Future<Output = ()> + Send,
{
    let handle = start(config).await?;
    shutdown.await;
    handle.shutdown().await;
    Ok(())
}

/// Entry point for a lone CancelRequest connection (and normal
/// sessions): the protocol prelude is shared. Re-exported for the
/// binary's `status` subcommand convenience.
pub async fn try_cancel(_stream: &mut TcpStream, pid: i32, secret: i32, registry: &CancelRegistry) {
    let (expected_secret, target) = {
        let reg = registry.lock().await;
        match reg.get(&pid) {
            Some((exp, tgt)) => (*exp, tgt.clone()),
            None => return,
        }
    };
    // Verify the gateway-issued secret in constant time before
    // forwarding anything to a backend (Finding 4).
    if !crate::rng::constant_time_eq(&secret.to_be_bytes(), &expected_secret.to_be_bytes()) {
        return;
    }
    let Some(target) = target else { return };
    if let Ok(mut backend) = TcpStream::connect(target.pg_addr).await {
        let mut payload = Vec::with_capacity(16);
        payload.extend_from_slice(&16i32.to_be_bytes());
        payload.extend_from_slice(&80877102i32.to_be_bytes());
        payload.extend_from_slice(&target.backend_pid.to_be_bytes());
        payload.extend_from_slice(&target.backend_secret.to_be_bytes());
        let _ = backend.write_all(&payload).await;
        let _ = backend.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt as _;

    #[tokio::test]
    async fn try_cancel_verifies_secret_before_forwarding() {
        // Regression (Finding 4): pre-fix, any secret (even with a
        // guessed sequential pid) forwarded the cancel.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listen");
        let pg_addr = listener.local_addr().expect("addr");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        let accept_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 16];
                if sock.read_exact(&mut buf).await.is_ok() {
                    let _ = tx.send(buf.to_vec());
                }
            }
        });
        let dummy_listener = TcpListener::bind("127.0.0.1:0").await.expect("listen2");
        let dummy_addr = dummy_listener.local_addr().expect("addr2");
        let mut dummy = TcpStream::connect(dummy_addr).await.expect("dummy connect");

        let registry: CancelRegistry = Arc::new(Mutex::new(HashMap::new()));
        let (pid, secret) = (123_456, 424_242);
        registry.lock().await.insert(
            pid,
            (
                secret,
                Some(CancelTarget {
                    pg_addr,
                    backend_pid: 77,
                    backend_secret: 99,
                }),
            ),
        );

        // Wrong secret: nothing forwarded.
        try_cancel(&mut dummy, pid, secret + 1, &registry).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(300), rx.recv())
                .await
                .is_err(),
            "wrong-secret cancel must not be forwarded"
        );
        // Unknown pid: nothing forwarded.
        try_cancel(&mut dummy, pid + 1, secret, &registry).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(300), rx.recv())
                .await
                .is_err(),
            "unknown-pid cancel must not be forwarded"
        );
        // Correct secret: forwarded with the backend pid/secret.
        try_cancel(&mut dummy, pid, secret, &registry).await;
        let pkt = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("forwarded cancel")
            .expect("channel open");
        assert_eq!(pkt.len(), 16);
        assert_eq!(i32::from_be_bytes(pkt[0..4].try_into().unwrap()), 16);
        assert_eq!(i32::from_be_bytes(pkt[4..8].try_into().unwrap()), 80877102);
        assert_eq!(i32::from_be_bytes(pkt[8..12].try_into().unwrap()), 77);
        assert_eq!(i32::from_be_bytes(pkt[12..16].try_into().unwrap()), 99);

        accept_task.abort();
    }

    #[test]
    fn leader_log_message_covers_change_and_steady_states() {
        // N=5 transitions of the #506 leader-change log line.
        fn info(idx: usize, term: u64) -> NodeInfo {
            NodeInfo {
                idx,
                spec: NodeSpec::parse(&format!(
                    "127.0.0.1:{}@127.0.0.1:{}",
                    6100 + idx,
                    6200 + idx
                ))
                .expect("spec"),
                role: Some(Role::Leader),
                term,
                healthy: true,
                applied_seq: 0,
                last_seq: 0,
                lag_records: 0,
                lag_ms: 0,
                reads: 0,
                writes: 0,
                in_flight: 0,
            }
        }
        let infos = vec![info(0, 3), info(1, 5)];
        // First observation logs the current leader.
        assert_eq!(
            leader_log_message(None, Some(1), &infos).as_deref(),
            Some(format!("[gateway] leader: {} (term 5)", infos[1].spec.label()).as_str())
        );
        // Steady state logs nothing.
        assert_eq!(leader_log_message(Some(Some(1)), Some(1), &infos), None);
        assert_eq!(leader_log_message(Some(None), None, &infos), None);
        // Failover and leader loss each log exactly one line.
        assert_eq!(
            leader_log_message(Some(Some(0)), Some(1), &infos).as_deref(),
            Some(
                format!(
                    "[gateway] leader changed: {} -> {} (term 5)",
                    infos[0].spec.label(),
                    infos[1].spec.label()
                )
                .as_str()
            )
        );
        assert_eq!(
            leader_log_message(Some(Some(1)), None, &infos).as_deref(),
            Some(
                format!(
                    "[gateway] leader changed: {} -> none (term 0)",
                    infos[1].spec.label()
                )
                .as_str()
            )
        );
    }

    #[test]
    fn gateway_config_debug_redacts_secrets() {
        let cfg = GatewayConfig {
            password: Some("client-secret".into()),
            backend_password: Some("backend-secret".into()),
            cluster_secret: Some(vec![1, 2, 3]),
            ..GatewayConfig::default()
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("client-secret"), "{dbg}");
        assert!(!dbg.contains("backend-secret"), "{dbg}");
        assert!(!dbg.contains("[1, 2, 3]"), "{dbg}");
    }

    #[tokio::test]
    async fn start_rejects_empty_passwords() {
        // Regression (Finding 3): empty client/backend passwords
        // must fail start() before binding (previously fail-open).
        let node = NodeSpec::parse("127.0.0.1:1@127.0.0.1:2").expect("node");
        for (password, backend_password, backend_auth) in [
            (Some(String::new()), None, AuthMode::Trust),
            (Some("   ".to_string()), None, AuthMode::Trust),
            (None, None, AuthMode::Trust),
            (Some("pw".to_string()), Some(String::new()), AuthMode::Scram),
            (Some("pw".to_string()), None, AuthMode::Scram),
        ] {
            let cfg = GatewayConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                password,
                auth: AuthMode::Scram,
                nodes: vec![node.clone()],
                backend_password,
                backend_auth,
                ..GatewayConfig::default()
            };
            assert!(start(cfg).await.is_err(), "config must be rejected");
        }
    }
}
