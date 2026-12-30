use super::*;

pub(super) const ELECTION_MIN_MS: u64 = 300;
pub(super) const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
pub(super) const SECRET: &[u8] = b"raft-cluster-test-secret";

/// A listener address below the usual ephemeral range, distinct per
/// call. Nodes are restarted on the same port, and a port the OS also
/// hands to outgoing connections (which is what binding port 0 returns)
/// can be taken while the node is down. Each test process gets its own
/// loopback address: every cluster here uses the same secret and node
/// ids, so a port shared with a concurrent run would join the two.
fn free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let [_, a, b, c] = std::process::id().to_be_bytes();
    let host = if cfg!(target_os = "linux") {
        format!("127.{a}.{b}.{c}")
    } else {
        "127.0.0.1".to_string()
    };
    for _ in 0..20_000 {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = (10_000 + n % 20_000) as u16;
        if std::net::TcpListener::bind((host.as_str(), port)).is_ok() {
            return format!("{host}:{port}");
        }
    }
    panic!("no free test port on {host}");
}

pub(super) fn make_engine(root: &Path, id: u64) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        mode: ReplMode::Raft,
        node_id: id.to_string(),
        initial_role: Some(Role::Replica),
        wal_sync: WalSync::Batch,
        wal_segment_bytes: 1 << 20,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine =
        Engine::open_with_options(root.to_str().expect("root utf8"), opts).expect("engine open");
    (Arc::new(engine), state)
}

pub(super) struct RNode {
    pub(super) id: u64,
    _dir: tempfile::TempDir,
    pub(super) root: PathBuf,
    pub(super) engine: Option<Arc<Engine>>,
    pub(super) state: Option<Arc<ReplState>>,
    pub(super) faults: Arc<FaultControl>,
    pub(super) raft_addr: String,
    secret: Option<Vec<u8>>,
    node_handle: Option<NodeHandle>,
    pub(super) runtime: Option<Arc<RaftRuntime>>,
    pub(super) pg: Option<ServerHandle>,
    pub(super) pg_addr: Option<std::net::SocketAddr>,
}

impl RNode {
    pub(super) fn eng(&self) -> Arc<Engine> {
        Arc::clone(self.engine.as_ref().expect("engine present"))
    }
    pub(super) fn st(&self) -> Arc<ReplState> {
        Arc::clone(self.state.as_ref().expect("state present"))
    }
    pub(super) fn raft_state(&self) -> String {
        self.st().raft_info().raft_state
    }
    pub(super) fn diag(&self) -> String {
        let mut s = format!(
            "node {} raft_state={} term={} applied={} failed={:?} status_rows={:?}",
            self.id,
            self.raft_state(),
            self.st().term(),
            self.applied(),
            self.st().raft_info().failed,
            self.st().status_rows()
        );
        if let Some(rt) = &self.runtime {
            let h = rt.raft_handle();
            let rx = h.metrics();
            let m = rx.borrow();
            s.push_str(&format!(
                " core(state={:?} term={} leader={:?} running={:?} last_log={:?} last_applied={:?}) runtime_failed={} reason={:?}",
                m.state,
                m.current_term,
                m.current_leader,
                m.running_state,
                m.last_log_index,
                m.last_applied,
                rt.is_failed(),
                rt.failed_reason()
            ));
        }
        s
    }
    pub(super) fn is_leader(&self) -> bool {
        // Prefer the Raft core's live metrics (updated immediately)
        // over the watcher's mirrored raft_state (refreshed ~300ms).
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        self.raft_state() == "leader"
    }
    pub(super) fn applied(&self) -> u64 {
        self.st().applied_seq()
    }
}

pub(super) struct Cluster {
    pub(super) nodes: Vec<RNode>,
    pub(super) peers: Vec<(u64, String)>,
    read_mode: RaftReadMode,
    write_timeout_ms: u64,
}

impl Cluster {
    pub(super) async fn start(
        n: usize,
        read_mode: RaftReadMode,
        secret: Option<Vec<u8>>,
    ) -> Cluster {
        Self::start_with_write_timeout(n, read_mode, secret, 10_000).await
    }

    pub(super) async fn start_with_write_timeout(
        n: usize,
        read_mode: RaftReadMode,
        secret: Option<Vec<u8>>,
        write_timeout_ms: u64,
    ) -> Cluster {
        let mut nodes = Vec::new();
        let mut peers = Vec::new();
        for i in 0..n {
            let id = (i + 1) as u64;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("data");
            std::fs::create_dir_all(&root).expect("root");
            let (engine, state) = make_engine(&root, id);
            let raft_addr = free_addr();
            peers.push((id, raft_addr.clone()));
            nodes.push(RNode {
                id,
                _dir: dir,
                root,
                engine: Some(engine),
                state: Some(state),
                faults: Arc::new(FaultControl::new()),
                raft_addr,
                secret: secret.clone(),
                node_handle: None,
                runtime: None,
                pg: None,
                pg_addr: None,
            });
        }
        let mut cluster = Cluster {
            nodes,
            peers,
            read_mode,
            write_timeout_ms,
        };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize) {
        // (Re)bind the repl listener (retry: a socket we just aborted
        // may linger in TIME_WAIT for a moment), then start Raft.
        let peers = self.peers.clone();
        let (mut handle, id, raft_addr, secret, faults, read_mode, write_timeout_ms) = {
            let node = &self.nodes[idx];
            (
                None,
                node.id,
                node.raft_addr.clone(),
                node.secret.clone(),
                Arc::clone(&node.faults),
                self.read_mode,
                self.write_timeout_ms,
            )
        };
        let mut last_err = String::new();
        for _attempt in 0..150 {
            let node = &self.nodes[idx];
            let res = start_node(
                node.eng(),
                node.st(),
                NodeConfig {
                    allow_insecure_loopback: secret.is_none(),
                    secret: secret.clone(),
                    listen_addr: Some(raft_addr.clone()),
                    follow_addr: None,
                },
            )
            .await;
            match res {
                Ok(h) => {
                    handle = Some(h);
                    break;
                }
                Err(e) => {
                    last_err = e.to_string();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        let handle =
            handle.unwrap_or_else(|| panic!("repl listener start addr={raft_addr}: {last_err}"));
        let node = &self.nodes[idx];
        let rcfg = RaftConfig {
            raft_id: id,
            peers,
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode,
            // Explicit generous timeout: the derived default
            // (4x election_max = 2.4s here) is too tight for a commit
            // round under parallel-suite CPU contention. Long
            // ignored tests (400k COPY) raise it via
            // `start_with_write_timeout` — a 400k-row commit merge
            // confirmation legitimately exceeds 10s in debug builds
            // under server load.
            write_timeout_ms,
            secret: secret.clone(),
            faults,
        };
        let runtime = start_raft_node(node.eng(), node.st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

    /// Simulate a crash of one node: shut its Raft core down and abort
    /// its listener. The engine/state (disk data) survive, exactly as
    /// files survive a process kill; a cold restart is `restart_cold`.
    pub(super) async fn kill(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];
        if let Some(pg) = node.pg.take() {
            pg.shutdown().await;
            node.pg_addr = None;
        }
        if let Some(rt) = node.runtime.take() {
            rt.shutdown().await;
        }
        if let Some(h) = node.node_handle.take() {
            h.shutdown();
        }
    }

    /// Warm restart: same in-memory engine, new Raft core + listener.
    pub(super) async fn restart_warm(&mut self, idx: usize) {
        self.start_runtime(idx).await;
    }

    /// Cold restart: drop engine/state entirely, reopen from disk.
    pub(super) async fn restart_cold(&mut self, idx: usize) {
        self.kill(idx).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let (root, id) = {
            let node = &self.nodes[idx];
            (node.root.clone(), node.id)
        };
        {
            let node = &mut self.nodes[idx];
            let old_engine = node.engine.take();
            let old_state = node.state.take();
            // #617: a cold restart simulates process death, but
            // detached raft/net tasks may still hold `Arc<Engine>`
            // after `kill`, keeping the writer claim owned and
            // refusing the reopen. Abandon the claim (the slot is
            // in-process only; a real new process starts clean).
            if let Some(e) = &old_engine {
                e.abandon_replication();
            }
            drop(old_engine);
            drop(old_state);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (engine, state) = make_engine(&root, id);
        let node = &mut self.nodes[idx];
        node.engine = Some(engine);
        node.state = Some(state);
        self.start_runtime(idx).await;
    }

    pub(super) async fn stop_all(&mut self) {
        for idx in 0..self.nodes.len() {
            self.kill(idx).await;
        }
    }

    pub(super) fn leader_idx(&self) -> Option<usize> {
        self.nodes.iter().position(|n| n.is_leader())
    }

    pub(super) async fn wait_leader(&self, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(i) = self.leader_idx() {
                return i;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no raft leader elected within {timeout:?}: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub(super) async fn wait_leader_excluding(&self, exclude: usize, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            for (i, n) in self.nodes.iter().enumerate() {
                if i != exclude && n.is_leader() {
                    return i;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no new leader elected within {timeout:?} (excluding {exclude}): {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Create the `trades` table on whoever is currently leader,
    /// retrying across (rare, under parallel load) leader changes
    /// between election observation and the first write. Returns the
    /// leader index that acked the create.
    pub(super) async fn create_trades_on_leader(&self) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(25);
        loop {
            if let Some(idx) = self.leader_idx() {
                match self.nodes[idx]
                    .eng()
                    .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
                {
                    Ok(_) => return idx,
                    // A previous attempt whose ack was lost may have
                    // committed; the retry then reports TableExists.
                    Err(Error::TableExists(_)) => return idx,
                    Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                    Err(e) => panic!("create trades: {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "create trades never succeeded on a leader: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Insert one batch on whoever is leader right now, retrying
    /// across leader changes (routine under parallel-suite load: the
    /// observed leader can step down between `leader_idx()` and the
    /// propose). `OutcomeUnknown` is settled against the current
    /// leader's linearizable count before any retry, exactly like a
    /// real client must. Returns the leader index that acked.
    pub(super) async fn insert_batch_on_leader(&self, start_n: i64, count: usize) -> usize {
        let want = start_n + count as i64;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(idx) = self.leader_idx() {
                match insert_batch(&self.nodes[idx].eng(), start_n, count) {
                    Ok(()) => return idx,
                    Err(Error::NotLeader(_)) => {}
                    Err(Error::OutcomeUnknown(_)) => {
                        let settle = std::time::Instant::now() + Duration::from_secs(3);
                        loop {
                            if let Some(lidx) = self.leader_idx() {
                                if let Some(n) = try_count(&self.nodes[lidx].eng()) {
                                    if n >= want {
                                        return lidx;
                                    }
                                }
                            }
                            if std::time::Instant::now() >= settle {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                    Err(e) => panic!("insert on leader: {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "insert_batch_on_leader never acked start={start_n} count={count}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Execute one mutating statement on whoever is leader right
    /// now, retrying across leader changes (routine under
    /// parallel-suite load: the observed leader can step down
    /// between `leader_idx()` and the propose — issue #341).
    /// `OutcomeUnknown` is settled against the current leader by
    /// the `settled` observation before any retry, exactly like a
    /// real client must; a non-leader error whose effect is already
    /// observable (e.g. a retried CREATE/ALTER landing twice) also
    /// settles. Returns the leader index that acked.
    pub(super) async fn execute_write_on_leader(
        &self,
        sql: &str,
        settled: impl Fn(&Engine) -> bool,
    ) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(idx) = self.leader_idx() {
                match self.nodes[idx].eng().execute(sql) {
                    Ok(_) => return idx,
                    Err(Error::NotLeader(_)) => {}
                    Err(Error::OutcomeUnknown(_)) => {
                        let settle = std::time::Instant::now() + Duration::from_secs(3);
                        while std::time::Instant::now() < settle {
                            if let Some(lidx) = self.leader_idx() {
                                if settled(&self.nodes[lidx].eng()) {
                                    return lidx;
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                    Err(e) => {
                        if settled(&self.nodes[idx].eng()) {
                            return idx;
                        }
                        panic!("execute_write_on_leader({sql:?}): {e:?}");
                    }
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "execute_write_on_leader never acked {sql:?}: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Cut all traffic between node `idx` and every other node
    /// (directed-edge faults in both directions).
    pub(super) fn partition(&self, idx: usize) {
        let id = self.nodes[idx].id;
        for (i, other) in self.nodes.iter().enumerate() {
            if i == idx {
                continue;
            }
            self.nodes[idx].faults.cut(id, other.id);
            self.nodes[i].faults.set_edge(other.id, id, true, 0);
        }
    }

    pub(super) fn heal_all(&self) {
        for n in &self.nodes {
            n.faults.heal_all();
        }
    }

    pub(super) async fn start_pg(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 50,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(node.st()),
            copy_chunk_rows: 100_000,
            result_memory_limit_bytes: 0,
            ..Default::default()
        };
        let server = pg_start(node.eng(), cfg).await.expect("pg start");
        let node = &mut self.nodes[idx];
        node.pg_addr = Some(server.local_addr());
        node.pg = Some(server);
    }
}

// ---------------------------------------------------------------------
// SQL helpers
// ---------------------------------------------------------------------

pub(super) fn create_table(engine: &Engine) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create trades");
}

pub(super) fn insert_batch_sql(start_n: i64, count: usize) -> String {
    let mut values = String::new();
    for i in 0..count {
        let n = start_n + i as i64;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', {})",
            (n / 60) % 60,
            n % 60,
            n
        ));
    }
    format!("INSERT INTO trades VALUES {values}")
}

pub(super) fn insert_batch(engine: &Engine, start_n: i64, count: usize) -> Result<(), Error> {
    engine
        .execute(&insert_batch_sql(start_n, count))
        .map(|_| ())
}

pub(super) fn try_count(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT COUNT(*) FROM trades") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn count(engine: &Engine) -> i64 {
    // Retry through transient leader-read errors (election churn
    // under parallel-suite load): the value itself is still asserted
    // exactly once a read succeeds.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(n) = try_count(engine) {
            return n;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "count never succeeded within 20s"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

pub(super) async fn wait_count(node: &RNode, want: i64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    let engine = node.eng();
    loop {
        let last_seen = try_count(&engine);
        if let Some(n) = last_seen {
            if n >= want {
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} count never reached {want} (last={last_seen:?}): {}",
            node.id,
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn wait_applied(node: &RNode, want: u64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if node.applied() >= want {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} applied never reached {want}: {}",
            node.id,
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) fn values(engine: &Engine) -> Vec<i64> {
    // Retry through transient leader-read errors (see count()).
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match engine.execute("SELECT n FROM trades") {
            Ok(result) => break values_from_result(result),
            Err(e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "select n never succeeded within 20s: {e:?}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

fn values_from_result(result: QueryResult) -> Vec<i64> {
    match result {
        QueryResult::Rows(rs) => {
            let mut out: Vec<i64> = rs
                .rows()
                .iter()
                .map(|r| match r.first() {
                    Some(Value::Long(n)) => *n,
                    other => panic!("unexpected value {other:?}"),
                })
                .collect();
            out.sort_unstable();
            out
        }
        other => panic!("unexpected result {other:?}"),
    }
}

pub(super) fn assert_prefix(vals: &[i64], expected_len: usize) {
    assert_eq!(
        vals.len(),
        expected_len,
        "row count mismatch (vals tail: {:?})",
        &vals[vals.len().saturating_sub(10)..]
    );
    for (i, v) in vals.iter().enumerate() {
        assert_eq!(*v, i as i64, "values are not the exact prefix 0..N at {i}");
    }
}

/// Recursive digest of every state-machine file under an engine root
/// (WAL, snapshots and repl-state bookkeeping excluded: those are
/// node-local metadata, not state machine contents).
/// `#397 Step 1b oracle change:` the per-partition `.manifest` is
/// also excluded — its `lsn`/trailer CRC certify at each node's own
/// checkpoint-sample times, so byte equality across nodes is not a
/// valid oracle for it.
/// `#494 oracle change:` the `.checksums` sidecar is excluded for
/// the same reason. It is a certification cache written at each
/// node's own flip/checkpoint sample times: a follower whose seal
/// publishes after late appends certifies body+tail lengths, a node
/// that published first certifies the body prefix and stays a
/// prefix record as appends extend the identical column files
/// (deterministic parked-follower repro in
/// `raft_delete_clustered_late_rows_follower_seal_parked`). Byte
/// equality of the cache across replicas is therefore not a valid
/// oracle; per-node prefix validity is asserted in
/// `assert_byte_identical` instead (columns themselves are still
/// byte-compared here).
pub(super) fn state_digest(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, base: &Path, map: &mut BTreeMap<String, Vec<u8>>) {
        let entries = match std::fs::read_dir(dir) {
            Ok(e) => e,
            Err(_) => return,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            if path.is_dir() {
                if name == "wal" || name == ".snapshots" {
                    continue;
                }
                walk(&path, base, map);
            } else if name != ".repl_state"
                && name != "snapshot.manifest"
                && name != ".manifest"
                && name != ".checksums"
            {
                let rel = path
                    .strip_prefix(base)
                    .expect("rel")
                    .to_string_lossy()
                    .replace('\\', "/");
                if let Ok(bytes) = std::fs::read(&path) {
                    map.insert(rel, bytes);
                }
            }
        }
    }
    let mut map = BTreeMap::new();
    walk(root, root, &mut map);
    map
}

/// `.attrs` is a per-node cache written when a partition is closed or
/// evicted, so one replica may have it while another does not yet. A
/// one-sided file must still tell the truth about that node's column;
/// when both sides have it, the bytes are compared like any other file.
fn drop_one_sided_attrs(map: &mut BTreeMap<String, Vec<u8>>, other: &BTreeMap<String, Vec<u8>>) {
    let one_sided: Vec<String> = map
        .keys()
        .filter(|k| k.ends_with("/.attrs") && !other.contains_key(*k))
        .cloned()
        .collect();
    for key in one_sided {
        let dir = key.trim_end_matches(".attrs").to_string();
        let text = String::from_utf8_lossy(&map[&key]).into_owned();
        for line in text.lines() {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if let ["sorted", column, "1"] = parts[..] {
                let bytes = &map[&format!("{dir}{column}")];
                let values: Vec<i64> = bytes
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|c| i64::from_le_bytes(*c))
                    .collect();
                assert!(
                    values.windows(2).all(|w| w[0] <= w[1]),
                    "{key} claims {column} is sorted but it is not"
                );
            }
        }
        map.remove(&key);
    }
}

/// #494 round 2 sidecar oracle (review NO-GO repair): `.checksums`
/// bytes legitimately differ across replicas by flip/checkpoint
/// timing (4-row body prefix vs 6-row body+tail), so byte equality
/// is not required — but certification *coverage* must converge:
///
/// - per node, every partition report must be `is_clean()` (no
///   corrupt sidecar/manifest, no prefix mismatch, no missing or
///   shorter-than-recorded column, no length/WAL/meta issues);
/// - per partition (same relative storage on every node), a sidecar
///   present on any node must be present on all (a removed sidecar
///   fails), and a column covered on any node must be covered on
///   all (a dropped sidecar entry fails);
/// - per covered column, the recorded length must certify at least
///   the sealed body (`body_rows` from `.layout`; a planted short
///   prefix below the body fails while the harmless recorded
///   body-vs-body+tail divergence passes, both being >= body).
///
/// Compressed generations are exempt from the presence/coverage/
/// floor rules (container CRCs carry protection, sidecars may be
/// absent legitimately).
pub(super) fn assert_sidecar_coverage(cluster: &Cluster) {
    use esuyo_tsdb::{ChecksumsSidecarState, ColumnChecksumStatus};

    // rel storage path -> (node index, report) per node, in node order.
    let mut by_rel: BTreeMap<String, Vec<(usize, esuyo_tsdb::PartitionChecksumReport)>> =
        BTreeMap::new();
    for (idx, node) in cluster.nodes.iter().enumerate() {
        let reports = esuyo_tsdb::verify_data_dir(&node.root).expect("verify-data on settled tree");
        for (_part, report) in &reports {
            assert!(
                report.is_clean(),
                "node {} partition {} not clean: corruption={:?} length={:?} wal={:?} meta={:?} columns={:?}",
                node.id,
                report.storage.display(),
                report.corruption(),
                report.length_issues,
                report.wal_issues,
                report.meta_issues,
                report
                    .columns
                    .iter()
                    .map(|(n, s)| (n.clone(), s.label()))
                    .collect::<Vec<_>>()
            );
            let rel = report
                .storage
                .strip_prefix(&node.root)
                .unwrap_or(&report.storage)
                .to_string_lossy()
                .replace('\\', "/");
            by_rel.entry(rel).or_default().push((idx, report.clone()));
        }
    }

    for (rel, entries) in &by_rel {
        if entries.iter().any(|(_, r)| r.compressed) {
            continue;
        }
        let present = entries
            .iter()
            .filter(|(_, r)| matches!(r.sidecar, ChecksumsSidecarState::Present))
            .count();
        let absent = entries
            .iter()
            .filter(|(_, r)| matches!(r.sidecar, ChecksumsSidecarState::Absent))
            .count();
        assert!(
            present == 0 || absent == 0,
            "partition {rel}: .checksums present on {present} node(s) but absent on {absent} \
             (removed sidecar is a certification-coverage divergence)"
        );
        if present == 0 {
            continue;
        }

        // Partition root + schema + body floor for this storage.
        let first = &entries[0].1;
        let storage = &first.storage;
        let part_root = if storage
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("gen-"))
        {
            storage.parent().expect("gen parent").to_path_buf()
        } else {
            storage.clone()
        };
        let body_rows = layout_body_rows(storage);
        let schema = fs::read_to_string(part_root.join(".schema"))
            .ok()
            .and_then(|text| esuyo_tsdb::parse_schema_text(&text).ok())
            .unwrap_or_default();

        let mut cols: Vec<String> = Vec::new();
        for (_, r) in entries {
            for (name, _) in &r.columns {
                let name = name.as_str().to_string();
                if !cols.contains(&name) {
                    cols.push(name);
                }
            }
        }
        for col in &cols {
            let mut any_covered = false;
            let mut any_unverified = false;
            for (idx, r) in entries {
                let status = r
                    .columns
                    .iter()
                    .find(|(n, _)| n.as_str() == col.as_str())
                    .map(|(_, s)| s.clone())
                    .unwrap_or(ColumnChecksumStatus::Unverified);
                let recorded_len = match &status {
                    ColumnChecksumStatus::Ok => {
                        any_covered = true;
                        fs::metadata(r.storage.join(col)).map(|m| m.len()).ok()
                    }
                    ColumnChecksumStatus::OkPrefix { recorded_len, .. } => {
                        any_covered = true;
                        Some(*recorded_len)
                    }
                    ColumnChecksumStatus::Unverified => {
                        any_unverified = true;
                        None
                    }
                    _ => None,
                };
                if let (Some(recorded), Some(def)) =
                    (recorded_len, schema.iter().find(|d| &d.name == col))
                {
                    if body_rows > 0 {
                        let floor = if def.is_var_blob_storage() {
                            // Offsets file certifies (rows + 1) entries;
                            // the blob companion has no row floor.
                            if col == &def.name {
                                Some((body_rows + 1) * 8)
                            } else {
                                None
                            }
                        } else if def.width() > 0 {
                            Some(body_rows * def.width() as u64)
                        } else {
                            None
                        };
                        if let Some(floor) = floor {
                            assert!(
                                recorded >= floor,
                                "node {} partition {rel} column {col}: sidecar certifies \
                                 {recorded} bytes, below the sealed body floor {floor} \
                                 (body_rows={body_rows}) — short sidecar prefix",
                                cluster.nodes[*idx].id
                            );
                        }
                    }
                }
            }
            assert!(
                !(any_covered && any_unverified),
                "partition {rel} column {col}: covered on some node(s) but has no \
                 sidecar entry on others (dropped entry is a coverage divergence)"
            );
        }
    }
}

/// `body_rows` from the partition's `.layout` descriptor (v1/v2
/// canonical line: `v<N> <epoch> <body_rows> ...`), looking in the
/// storage dir first (generation copy) then its parent (partition
/// root copy). `0` when no readable descriptor (unsealed/no floor).
fn layout_body_rows(storage: &Path) -> u64 {
    let mut candidates = vec![storage.join(".layout")];
    if let Some(parent) = storage.parent() {
        candidates.push(parent.join(".layout"));
    }
    for path in candidates {
        if let Ok(text) = fs::read_to_string(&path) {
            let mut fields = text.split_whitespace();
            let _version = fields.next();
            let _epoch = fields.next();
            if let Some(body) = fields.next().and_then(|f| f.parse::<u64>().ok()) {
                return body;
            }
        }
    }
    0
}

pub(super) async fn assert_byte_identical(cluster: &Cluster) {
    // Let any background seal publish settle before comparing files; a
    // mid-build temp generation is transient and node-local. Settled
    // waits (no timeout escape): a seal still building here would
    // otherwise race the digest — and a FAILED seal still settles, so
    // the byte comparison below remains the divergence check.
    for node in &cluster.nodes {
        esuyo_tsdb::bg_seal::wait_all_settled(&node.root);
    }
    // #494 round 2: `.checksums` is excluded from the byte comparison
    // (node-local flip/checkpoint certification cache whose recorded
    // lengths legitimately differ by publish timing), so assert its
    // coverage and validity instead — see `assert_sidecar_coverage`.
    assert_sidecar_coverage(cluster);
    // Give page-cache writes a moment to settle, then compare.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let digest = state_digest(&cluster.nodes[0].root);
    for node in &cluster.nodes[1..] {
        let mut other = state_digest(&node.root);
        let mut first = digest.clone();
        drop_one_sided_attrs(&mut first, &other);
        drop_one_sided_attrs(&mut other, &digest);
        assert_eq!(
            first.keys().collect::<Vec<_>>(),
            other.keys().collect::<Vec<_>>(),
            "file sets differ between node 1 and node {} ({first:?} vs {other:?})",
            node.id
        );
        for (k, v) in &first {
            assert_eq!(
                v, &other[k],
                "file {k} differs between node 1 and node {}",
                node.id
            );
        }
    }
}

pub(super) fn default_secret() -> Option<Vec<u8>> {
    Some(SECRET.to_vec())
}
