//! Phase 5a real child-process tests: leader/replica binaries, kill and
//! restart catch-up (×3 incl. snapshot path). Children are always killed
//! by PID in Drop.

#![cfg(feature = "server")]

use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    port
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
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let child = cmd.spawn().expect("spawn esuyo-server");
    let proc = ChildProc {
        child,
        pg_port,
        repl_port,
    };
    // Wait for the PG port.
    let addr: SocketAddr = format!("127.0.0.1:{pg_port}").parse().expect("addr");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if std::net::TcpStream::connect(addr).is_ok() {
            break;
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
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("pg connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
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
