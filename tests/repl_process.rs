//! Phase 5a real child-process tests: leader/replica binaries, kill and
//! restart catch-up (×3 incl. snapshot path). Children are always killed
//! by PID in Drop.

#![cfg(feature = "server")]

use futures::SinkExt;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

fn free_port() -> u16 {
    use std::collections::HashSet;
    use std::sync::Mutex;
    // Children in this binary run concurrently, and the OS happily hands
    // back a just-closed ephemeral port to another test's bind before the
    // first child has bound it. Never hand out the same port twice within
    // this process (restarts that intentionally reuse a repl port pass it
    // explicitly instead of calling free_port).
    static USED_PORTS: Mutex<Option<HashSet<u16>>> = Mutex::new(None);
    let mut guard = USED_PORTS.lock().unwrap_or_else(|e| e.into_inner());
    let used = guard.get_or_insert_with(HashSet::new);
    loop {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        drop(listener);
        if port != 0 && used.insert(port) {
            return port;
        }
    }
}

struct ChildProc {
    child: Child,
    pg_port: u16,
    repl_port: u16,
}

impl Drop for ChildProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_node(
    data_dir: &Path,
    role: &str,
    follow: Option<u16>,
    segment_bytes: u64,
    secret_file: &Path,
    node_id: &str,
) -> ChildProc {
    spawn_node_with_repl_port(
        data_dir,
        role,
        follow,
        segment_bytes,
        secret_file,
        node_id,
        None,
    )
}

fn spawn_node_with_repl_port(
    data_dir: &Path,
    role: &str,
    follow: Option<u16>,
    segment_bytes: u64,
    secret_file: &Path,
    node_id: &str,
    repl_port_opt: Option<u16>,
) -> ChildProc {
    spawn_node_opts(
        data_dir,
        role,
        follow,
        segment_bytes,
        secret_file,
        node_id,
        repl_port_opt,
        None,
    )
}

/// Like `spawn_node_with_repl_port`, with an optional
/// `--copy-chunk-rows` override (atomic-COPY kill tests land a
/// chunk deterministically instead of streaming 100k rows).
fn spawn_node_opts(
    data_dir: &Path,
    role: &str,
    follow: Option<u16>,
    segment_bytes: u64,
    secret_file: &Path,
    node_id: &str,
    repl_port_opt: Option<u16>,
    copy_chunk_rows: Option<usize>,
) -> ChildProc {
    let pg_port = free_port();
    let repl_port = repl_port_opt.unwrap_or_else(free_port);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_esuyo-server"));
    cmd.arg("--data-dir")
        .arg(data_dir)
        .args(["--listen", &format!("127.0.0.1:{pg_port}")])
        .args(["--auth", "trust"])
        .args(["--role", role])
        .args(["--repl-listen", &format!("127.0.0.1:{repl_port}")])
        .args([
            "--cluster-secret-file",
            secret_file.to_str().expect("secret path"),
        ])
        .args(["--node-id", node_id])
        .args(["--wal-segment-bytes", &segment_bytes.to_string()])
        .args(["--wal-sync", "always"]);
    if let Some(lp) = follow {
        cmd.args(["--follow", &format!("127.0.0.1:{lp}")]);
    }
    if let Some(n) = copy_chunk_rows {
        cmd.args(["--copy-chunk-rows", &n.to_string()]);
    }
    cmd.stdout(Stdio::null());
    if std::env::var_os("ESUYO_TEST_CHILD_STDERR").is_some() {
        cmd.stderr(Stdio::inherit());
    } else {
        cmd.stderr(Stdio::null());
    }
    let child = cmd.spawn().expect("spawn esuyo-server");
    let mut proc = ChildProc {
        child,
        pg_port,
        repl_port,
    };
    // Wait for the PG port, surfacing an early child exit instead of
    // waiting out the full deadline on a port nothing will ever bind.
    let addr: SocketAddr = format!("127.0.0.1:{pg_port}").parse().expect("addr");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if std::net::TcpStream::connect(addr).is_ok() {
            break;
        }
        if let Ok(Some(status)) = proc.child.try_wait() {
            panic!("server on {pg_port} exited before accepting PG connections: {status}");
        }
        assert!(
            std::time::Instant::now() < deadline,
            "server on {pg_port} did not start"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    proc
}

async fn pg_connect(port: u16) -> tokio_postgres::Client {
    let conn_str = format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await {
            Ok((client, conn)) => {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                return client;
            }
            Err(e) => {
                // A DbError means the server answered and rejected us
                // (auth/database/config) — retrying cannot fix that.
                if e.as_db_error().is_some() {
                    panic!("pg connect rejected by server on {port}: {e}");
                }
                // Transport errors (connection refused/reset while the
                // child restarts or between readiness probe and accept)
                // are transient: retry until the deadline.
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "pg connect on {port} failed: {e}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

async fn pg_count(port: u16, table: &str) -> Option<i64> {
    let client = pg_connect(port).await;
    let rows = client
        .query(&format!("SELECT COUNT(*) FROM {table}"), &[])
        .await
        .ok()?;
    rows.first().and_then(|r| r.get::<_, Option<i64>>(0))
}

async fn wait_pg_count(port: u16, table: &str, want: i64, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Some(c) = pg_count(port, table).await {
            if c >= want {
                return true;
            }
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn insert_batch(port: u16, base: usize, n: usize) {
    let client = pg_connect(port).await;
    let mut values = String::new();
    for i in 0..n {
        let idx = base + i;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
            idx % 60,
            (idx * 13) % 60,
            idx % 7,
            100.0 + idx as f64
        ));
    }
    client
        .execute(&format!("INSERT INTO trades VALUES {values}"), &[])
        .await
        .expect("insert batch");
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kill_restart_catchup_x3_and_snapshot() {
    let base = tempfile::tempdir().expect("tempdir");
    let leader_dir = base.path().join("leader");
    let replica_dir = base.path().join("replica");
    let replica2_dir = base.path().join("replica2");
    let secret_file = base.path().join("secret.txt");
    {
        let mut f = std::fs::File::create(&secret_file).expect("secret");
        f.write_all(b"process-test-secret\n").expect("write secret");
    }
    // Small segments so wal compaction (snapshot forcing) works.
    let segment_bytes = 900u64;

    let mut leader = spawn_node(
        &leader_dir,
        "leader",
        None,
        segment_bytes,
        &secret_file,
        "leader1",
    );
    let leader_repl = leader.repl_port;
    let mut replica = spawn_node(
        &replica_dir,
        "replica",
        Some(leader_repl),
        segment_bytes,
        &secret_file,
        "replica1",
    );

    let lc = pg_connect(leader.pg_port).await;
    lc.execute(
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        &[],
    )
    .await
    .expect("create");
    insert_batch(leader.pg_port, 0, 10).await;
    assert!(
        wait_pg_count(replica.pg_port, "trades", 10, Duration::from_secs(30)).await,
        "replica initial catch-up"
    );

    // Kill/restart leader three times, writing between restarts.
    let mut total = 10i64;
    for cycle in 0..3 {
        let _ = leader.child.kill();
        let _ = leader.child.wait();
        // Direct Child handle consumed by restart below: rebuild proc shell.
        leader = spawn_node_with_repl_port(
            &leader_dir,
            "leader",
            None,
            segment_bytes,
            &secret_file,
            "leader1",
            Some(leader_repl),
        );
        assert_eq!(
            leader.repl_port, leader_repl,
            "repl port changed on cycle {cycle}"
        );
        insert_batch(leader.pg_port, (total as usize) + cycle * 100, 5).await;
        total += 5;
        assert!(
            wait_pg_count(replica.pg_port, "trades", total, Duration::from_secs(30)).await,
            "replica catch-up after restart cycle {cycle} (want {total})"
        );
    }

    // Replica write over PG must be rejected (25006) while following.
    let rc = pg_connect(replica.pg_port).await;
    let err = rc
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'X', 1.0)",
            &[],
        )
        .await
        .expect_err("replica write must fail");
    assert_eq!(err.code().map(|c| c.code()), Some("25006"), "err={err}");

    // Compact leader WAL via the admin subcommand, then bootstrap a fresh
    // replica purely from a snapshot.
    let status = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
        .args([
            "admin",
            "--addr",
            &format!("127.0.0.1:{leader_repl}"),
            "--cluster-secret-file",
            secret_file.to_str().expect("s"),
            "compact",
        ])
        .output()
        .expect("admin compact");
    assert!(
        status.status.success(),
        "admin compact failed: {}",
        String::from_utf8_lossy(&status.stderr)
    );

    let mut replica2 = spawn_node(
        &replica2_dir,
        "replica",
        Some(leader_repl),
        segment_bytes,
        &secret_file,
        "replica2",
    );
    assert!(
        wait_pg_count(replica2.pg_port, "trades", total, Duration::from_secs(40)).await,
        "snapshot-bootstrapped replica2 did not reach {total}"
    );
    // Fresh writes still flow to both replicas.
    insert_batch(leader.pg_port, 5000, 4).await;
    total += 4;
    assert!(wait_pg_count(replica.pg_port, "trades", total, Duration::from_secs(30)).await);
    assert!(wait_pg_count(replica2.pg_port, "trades", total, Duration::from_secs(30)).await);

    let _ = replica.child.kill();
    let _ = replica2.child.kill();
    let _ = leader.child.kill();
}

/// Long variant: repeated kill/catch-up under a larger write load.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "long: heavy kill/restart cycles; run with --ignored"]
async fn process_kill_restart_many_cycles_long() {
    let base = tempfile::tempdir().expect("tempdir");
    let leader_dir = base.path().join("leader");
    let replica_dir = base.path().join("replica");
    let secret_file = base.path().join("secret.txt");
    std::fs::write(&secret_file, "long-secret\n").expect("secret");
    let mut leader = spawn_node(&leader_dir, "leader", None, 4096, &secret_file, "leader1");
    let leader_repl = leader.repl_port;
    let replica = spawn_node(
        &replica_dir,
        "replica",
        Some(leader_repl),
        4096,
        &secret_file,
        "replica1",
    );
    let lc = pg_connect(leader.pg_port).await;
    lc.execute(
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        &[],
    )
    .await
    .expect("create");
    let mut total = 0i64;
    for cycle in 0..6 {
        insert_batch(leader.pg_port, cycle * 1000, 25).await;
        total += 25;
        assert!(wait_pg_count(replica.pg_port, "trades", total, Duration::from_secs(30)).await);
        let _ = leader.child.kill();
        let _ = leader.child.wait();
        leader = spawn_node_with_repl_port(
            &leader_dir,
            "leader",
            None,
            4096,
            &secret_file,
            "leader1",
            Some(leader_repl),
        );
    }
    insert_batch(leader.pg_port, 9999, 3).await;
    total += 3;
    assert!(wait_pg_count(replica.pg_port, "trades", total, Duration::from_secs(30)).await);
}

// ---------------------------------------------------------------------
// Atomic COPY (Phase A4): process kills mid-stream / after commit
// ---------------------------------------------------------------------

fn tree_has_seg(dir: &Path) -> bool {
    fn visit(d: &Path) -> bool {
        let Ok(rd) = std::fs::read_dir(d) else {
            return false;
        };
        for e in rd.flatten() {
            if e.file_name().to_string_lossy().starts_with(".seg-") {
                return true;
            }
            if e.path().is_dir() && visit(&e.path()) {
                return true;
            }
        }
        false
    }
    visit(dir)
}

async fn wait_for_seg(dir: &Path, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if tree_has_seg(dir) {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn pg_copy_count_where(port: u16, sym: &str) -> Option<i64> {
    let client = pg_connect(port).await;
    let rows = client
        .query(
            &format!("SELECT COUNT(*) FROM trades WHERE sym = '{sym}'"),
            &[],
        )
        .await
        .ok()?;
    rows.first().and_then(|r| r.get::<_, Option<i64>>(0))
}

async fn pg_copy_in(port: u16, payload: &[u8]) -> Result<u64, tokio_postgres::Error> {
    let client = pg_connect(port).await;
    let stmt = client.prepare("COPY trades FROM STDIN").await?;
    let sink = client.copy_in(&stmt).await?;
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload))
        .await?;
    sink.as_mut().finish().await
}

fn write_secret(base: &Path) -> PathBuf {
    let secret_file = base.join("secret.txt");
    std::fs::write(&secret_file, "copy-kill-secret\n").expect("secret");
    secret_file
}

/// F1 (standalone): kill the process mid-COPY-stream, after a
/// chunk has landed. The restarted server must show zero COPY
/// rows, no segment staging, and stay clean on a second restart.
#[tokio::test(flavor = "multi_thread")]
async fn process_standalone_copy_kill_midstream_zero_rows() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("node");
    let secret_file = write_secret(base.path());
    let mut node = spawn_node_opts(
        &data_dir,
        "leader",
        None,
        4096,
        &secret_file,
        "solo1",
        None,
        Some(2),
    );
    let repl_port = node.repl_port;
    let lc = pg_connect(node.pg_port).await;
    lc.execute(
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        &[],
    )
    .await
    .expect("create");
    lc.execute(
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'SEED', 1.0)",
        &[],
    )
    .await
    .expect("seed");
    drop(lc);

    // Open a COPY and land one 2-row segment chunk, then kill the
    // process with the stream still open (no CopyDone).
    let client = pg_connect(node.pg_port).await;
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:01:00\tCPY\t2.0\n2026-12-11 10:01:01\tCPY\t3.0\n",
        ))
        .await
        .expect("send chunk");
    assert!(
        wait_for_seg(&data_dir, Duration::from_secs(20)).await,
        "COPY chunk never landed as segment staging"
    );
    let _ = node.child.kill();
    let _ = node.child.wait();
    drop(client);

    // Restart: journal recovery discards the open tx.
    for restart in 0..2 {
        node = spawn_node_opts(
            &data_dir,
            "leader",
            None,
            4096,
            &secret_file,
            "solo1",
            Some(repl_port),
            Some(2),
        );
        assert_eq!(
            pg_count(node.pg_port, "trades").await,
            Some(1),
            "restart {restart}: only the seed row may survive"
        );
        assert_eq!(
            pg_copy_count_where(node.pg_port, "CPY").await,
            Some(0),
            "restart {restart}: killed COPY must land zero rows"
        );
        assert!(
            !tree_has_seg(&data_dir),
            "restart {restart}: no orphan segment staging"
        );
        if restart == 0 {
            let _ = node.child.kill();
            let _ = node.child.wait();
        }
    }
}

/// F2 (manual WAL): kill the leader mid-COPY (replica must never
/// see a prefix; restart aborts the orphan), then a committed
/// COPY followed by a leader kill still converges to the full
/// rows on the replica — exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn process_manual_copy_kill_midstream_then_commit_converges() {
    let base = tempfile::tempdir().expect("tempdir");
    let leader_dir = base.path().join("leader");
    let replica_dir = base.path().join("replica");
    let secret_file = write_secret(base.path());

    let mut leader = spawn_node_opts(
        &leader_dir,
        "leader",
        None,
        4096,
        &secret_file,
        "leader1",
        None,
        Some(2),
    );
    let leader_repl = leader.repl_port;
    let replica = spawn_node_opts(
        &replica_dir,
        "replica",
        Some(leader_repl),
        4096,
        &secret_file,
        "replica1",
        None,
        Some(2),
    );

    let lc = pg_connect(leader.pg_port).await;
    lc.execute(
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        &[],
    )
    .await
    .expect("create");
    lc.execute(
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'SEED', 1.0)",
        &[],
    )
    .await
    .expect("seed");
    drop(lc);
    assert!(
        wait_pg_count(replica.pg_port, "trades", 1, Duration::from_secs(30)).await,
        "replica initial catch-up"
    );

    // Phase 1: COPY lands (and replicates) but never commits;
    // the leader is killed mid-stream.
    let client = pg_connect(leader.pg_port).await;
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:01:00\tCPY\t2.0\n2026-12-11 10:01:01\tCPY\t3.0\n",
        ))
        .await
        .expect("send chunk");
    assert!(
        wait_for_seg(&replica_dir, Duration::from_secs(20)).await,
        "chunk never replicated to the follower"
    );
    let _ = leader.child.kill();
    let _ = leader.child.wait();
    drop(client);
    // The follower must never expose the uncommitted prefix.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(pg_count(replica.pg_port, "trades").await, Some(1));
    assert_eq!(pg_copy_count_where(replica.pg_port, "CPY").await, Some(0));

    // Restart: the leader logs TX_ABORT for the orphan; the
    // replica converges on seed-only, then fresh writes flow.
    leader = spawn_node_opts(
        &leader_dir,
        "leader",
        None,
        4096,
        &secret_file,
        "leader1",
        Some(leader_repl),
        Some(2),
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        pg_copy_count_where(replica.pg_port, "CPY").await,
        Some(0),
        "orphan abort must discard the mid-stream COPY everywhere"
    );
    insert_batch(leader.pg_port, 7000, 3).await;
    assert!(
        wait_pg_count(replica.pg_port, "trades", 4, Duration::from_secs(30)).await,
        "replica converges after orphan abort + fresh writes"
    );
    assert_eq!(pg_copy_count_where(replica.pg_port, "CPY").await, Some(0));

    // Phase 2: a COPY that commits, then the leader is killed.
    let copied = pg_copy_in(
        leader.pg_port,
        b"2026-12-11 10:05:00\tCPY2\t5.0\n2026-12-11 10:05:01\tCPY2\t6.0\n\
          2026-12-11 10:05:02\tCPY2\t7.0\n2026-12-11 10:05:03\tCPY2\t8.0\n",
    )
    .await
    .expect("committed COPY");
    assert_eq!(copied, 4);
    let _ = leader.child.kill();
    let _ = leader.child.wait();

    leader = spawn_node_opts(
        &leader_dir,
        "leader",
        None,
        4096,
        &secret_file,
        "leader1",
        Some(leader_repl),
        Some(2),
    );
    assert!(
        wait_pg_count(replica.pg_port, "trades", 8, Duration::from_secs(30)).await,
        "replica must converge to the full committed COPY"
    );
    assert_eq!(pg_copy_count_where(replica.pg_port, "CPY2").await, Some(4));
    assert_eq!(pg_copy_count_where(leader.pg_port, "CPY2").await, Some(4));
    assert_eq!(pg_copy_count_where(replica.pg_port, "CPY").await, Some(0));
    // Settle: no duplicate redelivery of the committed COPY.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(pg_count(replica.pg_port, "trades").await, Some(8));
}

// ---------------------------------------------------------------------
// Node-order determinism: a kill/restart around a background seal must
// not change the replica's physical layout (generation number,
// `.parted` body_rows, `.layout` epoch, column bytes), and a manual
// failover whose ex-leader holds divergent local writes must resync
// by snapshot instead of wedging on the divergent record forever.
// ---------------------------------------------------------------------

fn tree_files(root: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    fn visit(base: &Path, dir: &Path, out: &mut std::collections::BTreeMap<String, Vec<u8>>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(base, &path, out);
            } else if path.is_file() {
                // `.gidx` is a lazily-built derived cache, not layout.
                // `.checksums` likewise records this node's publish-
                // time column lengths/CRCs (prefix semantics cover
                // later tail appends), so its bytes legitimately
                // differ with publish/checkpoint timing per node.
                // `.manifest` (#397 Step 1b) is the same class: it
                // appears only once a node checkpoints, and its lsn
                // samples that node's own applied seq.
                if path.to_string_lossy().ends_with(".gidx")
                    || path
                        .file_name()
                        .is_some_and(|n| n == ".checksums" || n == ".manifest")
                {
                    continue;
                }
                let rel = path
                    .strip_prefix(base)
                    .expect("rel")
                    .to_string_lossy()
                    .replace('\\', "/");
                out.insert(rel, std::fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = std::collections::BTreeMap::new();
    visit(root, root, &mut out);
    out
}

fn partition_tree(
    data: &Path,
    date: &str,
    table: &str,
) -> std::collections::BTreeMap<String, Vec<u8>> {
    tree_files(&data.join(date).join(table))
}

async fn wait_tree_stable(
    data: &Path,
    date: &str,
    table: &str,
    timeout: Duration,
) -> std::collections::BTreeMap<String, Vec<u8>> {
    let deadline = std::time::Instant::now() + timeout;
    let mut prev = partition_tree(data, date, table);
    loop {
        tokio::time::sleep(Duration::from_millis(700)).await;
        let cur = partition_tree(data, date, table);
        if cur == prev {
            return cur;
        }
        prev = cur;
        assert!(
            std::time::Instant::now() < deadline,
            "partition tree under {} never stabilised",
            data.display()
        );
    }
}

async fn wait_current_exists(data: &Path, date: &str, table: &str, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if data.join(date).join(table).join("CURRENT").exists() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn pg_sym_px(port: u16, table: &str) -> Option<Vec<(String, f64)>> {
    let client = pg_connect(port).await;
    let rows = client
        .query(
            &format!("SELECT sym, px FROM {table} ORDER BY px, sym"),
            &[],
        )
        .await
        .ok()?;
    Some(
        rows.iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, f64>(1)))
            .collect(),
    )
}

async fn wait_content_eq(a: u16, b: u16, table: &str, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let (Some(av), Some(bv)) = (pg_sym_px(a, table).await, pg_sym_px(b, table).await) {
            if av == bv {
                return true;
            }
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn admin_op(repl_port: u16, secret: &Path, op: &str, arg: &str) -> std::process::Output {
    let mut args = vec![
        "admin".to_string(),
        "--addr".to_string(),
        format!("127.0.0.1:{repl_port}"),
        "--cluster-secret-file".to_string(),
        secret.to_str().expect("secret path").to_string(),
        op.to_string(),
    ];
    if !arg.is_empty() {
        args.push(arg.to_string());
    }
    Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
        .args(&args)
        .output()
        .expect("admin command")
}

/// Kill the replica after it published a seal AND applied late tail
/// rows, then restart it. Restart replay must not re-publish the seal
/// (that would sort the tail into the body on this node only, bump
/// the layout epoch/generation, and make a later positional DELETE
/// fence). The partition trees and the post-DELETE answers must be
/// byte-identical between leader and replica.
#[tokio::test(flavor = "multi_thread")]
async fn process_seal_restart_replay_keeps_physical_layout_identical() {
    let base = tempfile::tempdir().expect("tempdir");
    let leader_dir = base.path().join("leader");
    let replica_dir = base.path().join("replica");
    let secret_file = base.path().join("secret.txt");
    std::fs::write(&secret_file, "seal-restart-secret\n").expect("secret");
    let seg = 1 << 20;
    let mut leader = spawn_node(&leader_dir, "leader", None, seg, &secret_file, "leader1");
    let leader_repl = leader.repl_port;
    let mut replica = spawn_node(
        &replica_dir,
        "replica",
        Some(leader_repl),
        seg,
        &secret_file,
        "replica1",
    );
    let replica_repl = replica.repl_port;

    let lc = pg_connect(leader.pg_port).await;
    lc.execute(
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        &[],
    )
    .await
    .expect("create clustered");
    lc.execute(
        "INSERT INTO t VALUES \
         ('2026-12-10 10:00:02', 'BBB', 2.0), \
         ('2026-12-10 10:00:01', 'AAA', 1.0), \
         ('2026-12-10 10:00:03', 'BBB', 3.0), \
         ('2026-12-10 10:00:04', 'CCC', 4.0)",
        &[],
    )
    .await
    .expect("seed day10");
    drop(lc);
    assert!(
        wait_pg_count(replica.pg_port, "t", 4, Duration::from_secs(30)).await,
        "replica seed catch-up"
    );

    // Explicit seal: the leader waits for its own publish; the
    // replica publishes asynchronously from the log record.
    let lc = pg_connect(leader.pg_port).await;
    lc.execute("SEAL TABLE t FOR DATE '2026-12-10'", &[])
        .await
        .expect("seal");
    drop(lc);
    assert!(
        wait_current_exists(&replica_dir, "2026.12.10", "t", Duration::from_secs(30)).await,
        "replica must publish the seal"
    );

    // Late rows for the sealed day land as post-seal tail on both nodes.
    let lc = pg_connect(leader.pg_port).await;
    lc.execute(
        "INSERT INTO t VALUES \
         ('2026-12-10 12:00:00', 'AAA', 99.0), \
         ('2026-12-10 12:00:01', 'DDD', 100.0)",
        &[],
    )
    .await
    .expect("late tail rows");
    drop(lc);
    assert!(
        wait_pg_count(replica.pg_port, "t", 6, Duration::from_secs(30)).await,
        "replica late-row catch-up"
    );
    let leader_tree =
        wait_tree_stable(&leader_dir, "2026.12.10", "t", Duration::from_secs(30)).await;
    let replica_tree =
        wait_tree_stable(&replica_dir, "2026.12.10", "t", Duration::from_secs(30)).await;
    assert_eq!(
        leader_tree, replica_tree,
        "trees must already match before the kill"
    );

    // Kill -9 the replica and restart it on the same directory: WAL
    // replay re-applies the (uncheckpointed) seal record against a
    // tree that already contains the tail rows.
    let _ = replica.child.kill();
    let _ = replica.child.wait();
    replica = spawn_node_with_repl_port(
        &replica_dir,
        "replica",
        Some(leader_repl),
        seg,
        &secret_file,
        "replica1",
        Some(replica_repl),
    );
    assert!(
        wait_pg_count(replica.pg_port, "t", 6, Duration::from_secs(30)).await,
        "replica post-restart catch-up"
    );
    let leader_tree =
        wait_tree_stable(&leader_dir, "2026.12.10", "t", Duration::from_secs(30)).await;
    let replica_tree =
        wait_tree_stable(&replica_dir, "2026.12.10", "t", Duration::from_secs(60)).await;
    if leader_tree != replica_tree {
        let only_l: Vec<_> = leader_tree
            .keys()
            .filter(|k| !replica_tree.contains_key(*k))
            .collect();
        let only_r: Vec<_> = replica_tree
            .keys()
            .filter(|k| !leader_tree.contains_key(*k))
            .collect();
        let diff: Vec<_> = leader_tree
            .keys()
            .filter(|k| replica_tree.get(*k).is_some_and(|v| v != &leader_tree[*k]))
            .collect();
        panic!(
            "physical layout diverged across replica restart: only-leader={only_l:?} \
             only-replica={only_r:?} differing={diff:?}"
        );
    }

    // A positional DELETE of a tail row must now remove the same row
    // on both nodes (no fence, no snapshot resync).
    let lc = pg_connect(leader.pg_port).await;
    lc.execute("DELETE FROM t WHERE px = 99.0", &[])
        .await
        .expect("delete tail row");
    drop(lc);
    assert!(
        wait_pg_count(replica.pg_port, "t", 5, Duration::from_secs(30)).await,
        "replica delete catch-up"
    );
    assert!(
        wait_content_eq(
            leader.pg_port,
            replica.pg_port,
            "t",
            Duration::from_secs(30)
        )
        .await,
        "post-DELETE answers must agree"
    );
    let _ = leader.child.kill();
    let _ = replica.child.kill();
}

/// Manual failover: a killed leader that held unreplicated local
/// writes is restarted and demoted onto the promoted replica. Its
/// first overlapping record diverges positionally; the node must
/// fence, snapshot-resync (preserving its old tree aside as
/// `.diverged-*`), and converge -- never silently apply the new
/// leader's positions to its divergent rows.
#[tokio::test(flavor = "multi_thread")]
async fn process_divergent_ex_leader_resyncs_by_snapshot() {
    let base = tempfile::tempdir().expect("tempdir");
    let a_dir = base.path().join("leader_a");
    let b_dir = base.path().join("replica_b");
    let secret_file = base.path().join("secret.txt");
    std::fs::write(&secret_file, "failover-secret\n").expect("secret");
    let seg = 1 << 20;
    let mut a = spawn_node(&a_dir, "leader", None, seg, &secret_file, "node-a");
    let a_repl = a.repl_port;
    let mut b = spawn_node(&b_dir, "replica", Some(a_repl), seg, &secret_file, "node-b");
    let b_repl = b.repl_port;

    let ac = pg_connect(a.pg_port).await;
    ac.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)", &[])
        .await
        .expect("create");
    ac.execute(
        "INSERT INTO t VALUES \
         ('2026-12-10 10:00:00', 'COMMON', 1.0), \
         ('2026-12-10 10:00:01', 'COMMON', 2.0), \
         ('2026-12-10 10:00:02', 'COMMON', 3.0)",
        &[],
    )
    .await
    .expect("common rows");
    drop(ac);
    assert!(
        wait_pg_count(b.pg_port, "t", 3, Duration::from_secs(30)).await,
        "B common catch-up"
    );

    // Divergent local writes on A while B is down (ack-mode local).
    let _ = b.child.kill();
    let _ = b.child.wait();
    let ac = pg_connect(a.pg_port).await;
    ac.execute(
        "INSERT INTO t VALUES ('2026-12-10 11:00:00', 'DIVERGENT', 91.0)",
        &[],
    )
    .await
    .expect("divergent row 1");
    ac.execute(
        "INSERT INTO t VALUES ('2026-12-10 11:00:01', 'DIVERGENT', 92.0)",
        &[],
    )
    .await
    .expect("divergent row 2");
    drop(ac);
    let _ = a.child.kill();
    let _ = a.child.wait();

    // Restart B (still a replica of the dead A) and promote it.
    b = spawn_node_with_repl_port(
        &b_dir,
        "replica",
        Some(a_repl),
        seg,
        &secret_file,
        "node-b",
        Some(b_repl),
    );
    let out = admin_op(b_repl, &secret_file, "promote", "");
    assert!(
        out.status.success(),
        "promote B failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let bc = pg_connect(b.pg_port).await;
    bc.execute(
        "INSERT INTO t VALUES ('2026-12-10 12:00:00', 'NEWMEMBER', 81.0)",
        &[],
    )
    .await
    .expect("B row 1");
    bc.execute(
        "INSERT INTO t VALUES ('2026-12-10 12:00:01', 'NEWMEMBER', 82.0)",
        &[],
    )
    .await
    .expect("B row 2");
    drop(bc);
    assert_eq!(pg_count(b.pg_port, "t").await, Some(5));

    // Restart A as leader (its persisted role) and demote it onto B:
    // the operator's manual-failover rejoin path.
    a = spawn_node_with_repl_port(
        &a_dir,
        "leader",
        None,
        seg,
        &secret_file,
        "node-a",
        Some(a_repl),
    );
    let out = admin_op(
        a_repl,
        &secret_file,
        "demote",
        &format!("127.0.0.1:{b_repl}"),
    );
    assert!(
        out.status.success(),
        "demote A failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    assert!(
        wait_content_eq(a.pg_port, b.pg_port, "t", Duration::from_secs(60)).await,
        "ex-leader A must snapshot-resync onto B and converge"
    );
    let a_rows = pg_sym_px(a.pg_port, "t").await.expect("A rows");
    assert!(
        a_rows
            .iter()
            .all(|(s, _)| s == "COMMON" || s == "NEWMEMBER"),
        "divergent rows must be gone after resync: {a_rows:?}"
    );
    let preserved = std::fs::read_dir(base.path())
        .expect("base dir")
        .flatten()
        .any(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("leader_a.diverged-")
        });
    assert!(preserved, "old divergent tree must be preserved aside");
    let _ = a.child.kill();
    let _ = b.child.kill();
}
