//! Operability surface tests (see <https://tsdb.esuyo.com/docs/run/health-and-metrics/>):
//! metrics registry + HTTP endpoints over the engine and the pg
//! frontend, the binary flags end-to-end, gateway readiness, and
//! backup/restore byte-identity + corruption detection.

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::SinkExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::ops::{
    backup_data_dir, engine_snapshot, restore_backup, start_metrics_server, verify_backup,
    BackupReport, SnapshotProvider,
};
use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::Engine;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn http_request(port: u16, method: &str, path: &str) -> (u16, String) {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect metrics");
    let req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write request");
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut buf))
        .await
        .expect("read response")
        .expect("read ok");
    let text = String::from_utf8_lossy(&buf).to_string();
    let status: u16 = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status line");
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

fn http_get_std(port: u16, path: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .ok()?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .ok()?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf).to_string();
    let status: u16 = text.split_whitespace().nth(1)?.parse().ok()?;
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    Some((status, body))
}

/// Port a spawned server/gateway child actually bound, parsed from
/// its stderr log after `needle`. Binary tests pass port 0 so the
/// kernel assigns the port: the old `free_port()` probe released
/// its listener before the child bound, so any parallel test or
/// process could take the port in the gap — widened under load,
/// when the child's exec-to-bind window stretches — and the child
/// then exited on a bind error while `wait_http` reported only
/// "metrics port never answered" (#30). Poll the log (bounded
/// hang guard) and fail with the log tail if the line never
/// appears.
fn wait_listening_port(log: &Path, needle: &str, timeout: Duration) -> u16 {
    fn port_after(text: &str, needle: &str) -> Option<u16> {
        let hay = text.get(text.find(needle)? + needle.len()..)?;
        let digits: String = hay.chars().take_while(|c| c.is_ascii_digit()).collect();
        digits.parse().ok()
    }
    let deadline = Instant::now() + timeout;
    loop {
        let text = fs::read_to_string(log).unwrap_or_default();
        if let Some(port) = port_after(&text, needle) {
            // Port 0 is the *requested* port, never a bound one: a
            // child logging it has echoed its configuration instead
            // of its listener (#529), and accepting it would let the
            // caller "test" a port nothing is listening on.
            assert!(
                port != 0,
                "child logged port 0 after {needle:?}; log={text}"
            );
            return port;
        }
        assert!(
            Instant::now() < deadline,
            "child never logged {needle:?}; log={text}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// #529: the helper must reject a logged port 0 (the requested,
/// unbound port) instead of returning it, and must still return a
/// real bound port.
#[test]
fn wait_listening_port_rejects_zero_and_returns_bound_port() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("child.log");

    fs::write(&log, "esuyo-server listening on 127.0.0.1:0 (user esuyo)\n").unwrap();
    let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        wait_listening_port(&log, "listening on 127.0.0.1:", Duration::from_secs(5))
    }));
    assert!(rejected.is_err(), "a logged port 0 must be rejected");

    fs::write(
        &log,
        "esuyo-server listening on 127.0.0.1:36129 (user esuyo)\n",
    )
    .unwrap();
    let port = wait_listening_port(&log, "listening on 127.0.0.1:", Duration::from_secs(5));
    assert_eq!(port, 36129);
}

fn wait_http(port: u16, path: &str, timeout: Duration) -> (u16, String) {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(r) = http_get_std(port, path) {
            return r;
        }
        assert!(
            Instant::now() < deadline,
            "metrics port {port} never answered"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn tree_map(root: &Path) -> BTreeMap<String, Vec<u8>> {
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
    let mut out = BTreeMap::new();
    if root.is_dir() {
        walk(root, root, &mut out);
    }
    out
}

/// Wait until `dir`'s writer lock can be taken (dropping the probe
/// guard immediately). Dropping an in-process `Engine` does not
/// release the OS lock synchronously — a lingering holder keeps
/// its fd briefly — so a backup taken right after drop can find
/// the directory still locked; poll until it is really free.
fn wait_data_dir_unlocked(dir: &Path) {
    // Generous under FULL-suite load (#398): a lingering holder's
    // release thread can be starved well past 10 s of wall time when
    // the host is oversubscribed; the poll itself is cheap.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match esuyo_tsdb::Database::lock_data_dir(dir) {
            Ok(guard) => {
                drop(guard);
                return;
            }
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "data dir {} stayed locked",
                    dir.display()
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

/// Back up a stopped dir, re-waiting/retrying ONLY the
/// locked-transient (#398 reopened, mg88): after an engine drop
/// or a child kill, the previous holder's flock release can
/// still be in flight under FULL-suite load (a SIGKILLed server
/// child holds the lock until the kernel schedules its teardown
/// and reaps it; a lingering in-process holder can likewise be
/// past its last scheduled slice). `wait_data_dir_unlocked`
/// alone does not close the window — it can succeed by SHARING
/// a lingering in-process lock, and a fresh cross-process holder
/// can appear between the probe drop and the backup's own lock
/// attempt — so the backup call itself retries the transient.
/// Any other error (incl. the length audit) is returned
/// verbatim at once; success is required by callers via unwrap.
fn backup_when_unlocked(data: &Path, dest: &Path) -> Result<BackupReport, String> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        wait_data_dir_unlocked(data);
        match backup_data_dir(data, dest) {
            Ok(report) => return Ok(report),
            Err(e) if e.to_string().contains("is locked by another process") && attempt < 20 => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
}

struct ChildGuard(Child);

impl ChildGuard {
    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill();
    }
}

fn wait_exit(child: &mut Child, timeout: Duration) -> Option<ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            return Some(status);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

async fn connect_pg(port: u16) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(port)
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("pg connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

// ---------------------------------------------------------------------------
// Engine-level metrics over HTTP
// ---------------------------------------------------------------------------

#[tokio::test]
async fn engine_metrics_http_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(dir.path().join("data")).unwrap());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .unwrap();
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5), ('2026-12-11 10:01:00', 'MSFT', 402.25)")
        .unwrap();
    let _ = engine.execute("SELECT sym, px FROM trades").unwrap();
    assert!(engine.execute("SELEC oops").is_err());

    let provider: SnapshotProvider = {
        let e = Arc::clone(&engine);
        Arc::new(move || engine_snapshot(&e))
    };
    let metrics = start_metrics_server(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        false,
        provider,
    )
    .await
    .unwrap();
    let port = metrics.local_addr().port();

    let (status, body) = http_request(port, "GET", "/health").await;
    assert_eq!(status, 200);
    assert_eq!(body, "ok\n");

    let (status, body) = http_request(port, "GET", "/ready").await;
    assert_eq!(status, 200);
    assert_eq!(body, "ready\n");

    let (status, body) = http_request(port, "GET", "/metrics").await;
    assert_eq!(status, 200);
    assert!(body.contains("esuyo_up 1\n"), "{body}");
    assert!(
        body.contains("esuyo_statements_total{kind=\"create\",result=\"success\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"insert\",result=\"success\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"select\",result=\"success\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"other\",result=\"error\"} 1\n"),
        "{body}"
    );
    assert!(body.contains("esuyo_rows_ingested_total 2\n"), "{body}");
    // One data partition (2026.12.11). The empty epoch partition
    // materialised at CREATE is kept on disk for zero-row durability
    // but is not counted in user-facing metrics.
    assert!(body.contains("esuyo_partitions_total 1\n"), "{body}");
    assert!(
        body.contains("esuyo_statement_latency_seconds_count 4\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statement_latency_seconds_bucket{le=\"+Inf\"} 4\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_role{role=\"standalone\"} 1\n"),
        "{body}"
    );

    let (status, _) = http_request(port, "GET", "/nope").await;
    assert_eq!(status, 404);
    let (status, _) = http_request(port, "POST", "/health").await;
    assert_eq!(status, 405);

    metrics.shutdown().await;
}

// ---------------------------------------------------------------------------
// pg frontend: connections, session statements, COPY, SQL errors
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pg_frontend_metrics_connections_copy_and_errors() {
    let engine = Arc::new(Engine::in_memory());
    let reg = engine.metrics_registry();
    let pg = start(
        Arc::clone(&engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let pg_port = pg.local_addr().port();

    let provider: SnapshotProvider = {
        let e = Arc::clone(&engine);
        Arc::new(move || engine_snapshot(&e))
    };
    let metrics = start_metrics_server(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        false,
        provider,
    )
    .await
    .unwrap();
    let mport = metrics.local_addr().port();

    let client = connect_pg(pg_port).await;
    // Connection accounting rises while the client is connected.
    let deadline = Instant::now() + Duration::from_secs(5);
    while reg.snapshot().connections_current < 1 {
        assert!(Instant::now() < deadline, "connection never registered");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    client
        .batch_execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5, 10)")
        .await
        .unwrap();
    let rows = client.simple_query("SELECT COUNT(*) FROM t").await.unwrap();
    assert!(!rows.is_empty());
    // Session-level statement answered by the pg layer.
    client.simple_query("SHOW server_version").await.unwrap();
    // SQL error (parse failure) reaches the engine and is recorded.
    assert!(client.simple_query("SELEC oops").await.is_err());

    // COPY FROM: 2 rows in text format.
    let copy_stmt = client.prepare("COPY t FROM STDIN").await.unwrap();
    let sink = client.copy_in(&copy_stmt).await.unwrap();
    tokio::pin!(sink);
    let payload = "2026-12-11 10:01:00\tMSFT\t402.25\t20\n2026-12-11 10:02:00\tAAPL\t192.0\t30\n";
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload.as_bytes()))
        .await
        .unwrap();
    let copied = sink.as_mut().finish().await.unwrap();
    assert_eq!(copied, 2);

    drop(client);
    let deadline = Instant::now() + Duration::from_secs(5);
    while reg.snapshot().connections_current != 0 {
        assert!(Instant::now() < deadline, "connection never deregistered");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let (status, body) = http_request(mport, "GET", "/metrics").await;
    assert_eq!(status, 200);
    assert!(
        body.contains("esuyo_statements_total{kind=\"create\",result=\"success\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"insert\",result=\"success\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"select\",result=\"success\"}"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"show\",result=\"success\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"other\",result=\"error\"} 1\n"),
        "{body}"
    );
    assert!(
        body.contains("esuyo_statements_total{kind=\"copy\",result=\"success\"} 1\n"),
        "{body}"
    );
    // 1 INSERT row + 2 COPY rows.
    assert!(body.contains("esuyo_rows_ingested_total 3\n"), "{body}");
    assert!(body.contains("esuyo_connections_total 1\n"), "{body}");
    assert!(body.contains("esuyo_connections_current 0\n"), "{body}");

    let (status, _) = http_request(mport, "GET", "/health").await;
    assert_eq!(status, 200);
    let (status, _) = http_request(mport, "GET", "/ready").await;
    assert_eq!(status, 200);

    metrics.shutdown().await;
    pg.shutdown().await;
}

// ---------------------------------------------------------------------------
// Backup / restore: byte-identical, query-identical, corruption refused
// ---------------------------------------------------------------------------

#[test]
fn backup_restore_roundtrip_query_identical_and_corruption_detected() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    let expected_rows: Vec<Vec<Option<String>>>;
    {
        let engine = Engine::open(&data).unwrap();
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .unwrap();
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5, 10), ('2026-12-11 10:01:00', 'MSFT', 402.25, 20)")
            .unwrap();
        match engine
            .execute("SELECT ts, sym, px, qty FROM trades ORDER BY ts")
            .unwrap()
        {
            esuyo_tsdb::QueryResult::Rows(rs) => expected_rows = rs.to_text_rows(),
            esuyo_tsdb::QueryResult::Command { .. } => panic!("expected rows"),
        }
    }
    // The engine is dropped, but a lingering holder can keep the
    // OS lock briefly; wait until the data dir is really unlocked
    // before backing it up (a live server process would hold it
    // until exit, which the kill+wait in ChildGuard covers).
    wait_data_dir_unlocked(&data);
    // The server is stopped now; snapshot the tree we will back up.
    let before = tree_map(&data);
    assert!(!before.is_empty(), "data dir must contain files");

    let backup = tmp.path().join("backup");
    let report = backup_when_unlocked(&data, &backup).unwrap();
    assert_eq!(report.files, before.len());
    assert!(verify_backup(&backup).is_ok());

    // Destroy the original, restore, and compare bytes + queries.
    fs::remove_dir_all(&data).unwrap();
    assert!(!data.exists());
    let restored = tmp.path().join("restored");
    let report = restore_backup(&backup, &restored).unwrap();
    assert_eq!(report.files, before.len());
    assert_eq!(
        tree_map(&restored),
        before,
        "restored tree must be byte-identical"
    );

    let engine = Engine::open(&restored).unwrap();
    match engine
        .execute("SELECT ts, sym, px, qty FROM trades ORDER BY ts")
        .unwrap()
    {
        esuyo_tsdb::QueryResult::Rows(rs) => assert_eq!(rs.to_text_rows(), expected_rows),
        esuyo_tsdb::QueryResult::Command { .. } => panic!("expected rows"),
    }
    drop(engine);

    // Refusal: non-empty restore target is left untouched.
    let nonempty = tmp.path().join("nonempty");
    fs::create_dir_all(&nonempty).unwrap();
    fs::write(nonempty.join("keepme"), b"precious").unwrap();
    assert!(restore_backup(&backup, &nonempty).is_err());
    assert_eq!(fs::read(nonempty.join("keepme")).unwrap(), b"precious");

    // Corruption: flip a byte in the backed-up data; verify and
    // restore both refuse, and the restore target is not created.
    let victim: PathBuf = backup
        .join("data")
        .join("2026.12.11")
        .join("trades")
        .join("px");
    let mut bytes = fs::read(&victim).unwrap();
    assert!(!bytes.is_empty());
    bytes[0] ^= 0xFF;
    fs::write(&victim, &bytes).unwrap();
    let err = verify_backup(&backup).unwrap_err();
    assert!(err.to_string().contains("px"), "{err}");
    let target = tmp.path().join("corrupt-target");
    assert!(restore_backup(&backup, &target).is_err());
    assert!(!target.exists());
}

/// Offline backup must refuse a stopped tree whose columns have
/// unequal row counts (the same audit `admin verify-data` runs),
/// instead of silently shipping the truncated column as healthy.
/// The empty epoch partition beside the data partition stays clean.
#[test]
fn offline_backup_refuses_unequal_column_lengths() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    {
        let engine = Engine::open(&data).unwrap();
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .unwrap();
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5, 10), ('2026-12-11 10:01:00', 'MSFT', 402.25, 20)")
            .unwrap();
    }
    wait_data_dir_unlocked(&data);

    // Negative control: the healthy tree backs up fine (N=2 backups).
    let healthy = tmp.path().join("backup-healthy");
    backup_when_unlocked(&data, &healthy).unwrap();

    // Force the sidecar-less (never-checkpointed) state: with a
    // sidecar present, recorded lengths already refuse truncations
    // and extensions ship as partially verified, so the length
    // audit's added guard is the no-sidecar case.
    fn remove_sidecars(dir: &Path) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                remove_sidecars(&path);
            } else if path.file_name().is_some_and(|n| n == ".checksums") {
                fs::remove_file(&path).unwrap();
            }
        }
    }
    remove_sidecars(&data);

    // Truncate px by one whole row (8 bytes) in the open partition.
    let victim = data.join("2026.12.11").join("trades").join("px");
    let bytes = fs::read(&victim).unwrap();
    assert_eq!(bytes.len(), 16, "px holds 2 rows");
    fs::write(&victim, &bytes[..8]).unwrap();

    // Re-wait for the writer lock before this second backup (#398):
    // the healthy backup above took and dropped the same lock, and
    // under FULL-suite load its release can still be in flight when
    // this call runs, so it can refuse with "locked by another
    // process" instead of reaching the length audit. A lock refusal
    // is a test-synchronisation transient here (no server is
    // running), so re-wait and retry it; the length refusal itself
    // is never retried or softened — the assertion below still
    // requires it verbatim.
    let refused = tmp.path().join("backup-refused");
    let err = {
        let mut attempt = 0;
        loop {
            attempt += 1;
            wait_data_dir_unlocked(&data);
            match backup_data_dir(&data, &refused) {
                Ok(_) => panic!("backup of truncated tree unexpectedly succeeded"),
                Err(e)
                    if e.to_string().contains("is locked by another process") && attempt < 20 =>
                {
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(e) => break e,
            }
        }
    };
    assert!(
        err.to_string().contains("unequal row counts"),
        "backup refusal must name the length problem: {err}"
    );
    assert!(!refused.exists(), "refused backup leaves no destination");
    eprintln!("offline-backup length-audit cases examined: N=2");
}

/// CLI-level contract for `admin verify-data` (issues #50/#65):
/// exit codes and the exact `LENGTH` / unprotected lines. A healthy
/// sidecar-less tree passes (rc=0) but prints
/// `N partitions unprotected (no checksum yet)`; truncating one
/// column by a whole row, then by a partial row, flips rc to 1 with
/// the exact `LENGTH …` texts.
#[test]
fn verify_data_cli_length_and_unprotected_lines() {
    fn remove_sidecars(dir: &Path) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                remove_sidecars(&path);
            } else if path.file_name().is_some_and(|n| n == ".checksums") {
                fs::remove_file(&path).unwrap();
            }
        }
    }
    fn run_verify_data(data: &Path) -> (bool, String) {
        let out = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
            .args(["admin", "verify-data"])
            .arg(data)
            .output()
            .unwrap();
        (
            out.status.success(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            ),
        )
    }

    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    {
        let engine = Engine::open(&data).unwrap();
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .unwrap();
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5, 10), ('2026-12-11 10:01:00', 'MSFT', 402.25, 20)")
            .unwrap();
    }
    wait_data_dir_unlocked(&data);
    // Force the #65 state deterministically: no .checksums sidecars
    // anywhere (as if never checkpointed/sealed), lengths intact.
    remove_sidecars(&data);

    // Case 1 (healthy, sidecar-less): rc=0, exact unprotected line,
    // and the summary carries the same count.
    let (ok, text) = run_verify_data(&data);
    assert!(ok, "healthy sidecar-less tree must pass rc=0:\n{text}");
    let n: usize = text
        .lines()
        .find_map(|l| l.strip_suffix(" partitions unprotected (no checksum yet)"))
        .and_then(|head| head.trim().parse().ok())
        .unwrap_or_else(|| panic!("exact unprotected line missing:\n{text}"));
    assert!(n >= 1, "at least the data partition is unprotected: {text}");
    assert!(
        text.contains(&format!("{n} partitions unprotected (no checksum yet)")),
        "exact unprotected line text:\n{text}"
    );
    assert!(
        text.contains(&format!("unprotected={n} root=")),
        "summary must carry unprotected={n}:\n{text}"
    );
    assert!(
        !text.contains("LENGTH "),
        "healthy tree has no LENGTH lines:\n{text}"
    );

    // Case 2 (whole-row truncation of px): rc=1, exact LENGTH line.
    let victim = data.join("2026.12.11").join("trades").join("px");
    let bytes = fs::read(&victim).unwrap();
    assert_eq!(bytes.len(), 16, "px holds 2 rows");
    fs::write(&victim, &bytes[..8]).unwrap();
    let (ok, text) = run_verify_data(&data);
    assert!(!ok, "whole-row truncation must fail rc=1:\n{text}");
    assert!(
        text.contains("columns have unequal row counts: ts=2, sym=2, px=1, qty=2"),
        "exact unequal-counts LENGTH text:\n{text}"
    );
    assert!(
        text.lines().any(|l| l.starts_with("LENGTH ")),
        "LENGTH-prefixed line:\n{text}"
    );

    // Case 3 (partial-row truncation of px): rc=1, exact
    // whole-number-of-rows LENGTH text.
    fs::write(&victim, &bytes[..9]).unwrap();
    let (ok, text) = run_verify_data(&data);
    assert!(!ok, "partial-row truncation must fail rc=1:\n{text}");
    assert!(
        text.contains(
            "length 9 is not a whole number of rows (width 8: 1 complete row(s) + 1 trailing byte(s) of a partial row)"
        ),
        "exact partial-row LENGTH text:\n{text}"
    );
    eprintln!("verify-data CLI cases examined: N=3");
}

// ---------------------------------------------------------------------------
// Binaries end-to-end: server flags + admin backup/restore CLI,
// gateway readiness semantics, non-loopback refusal
// ---------------------------------------------------------------------------

fn spawn_server_bin(args: &[String], stderr_path: &Path) -> ChildGuard {
    let stderr = fs::File::create(stderr_path).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr))
        .spawn()
        .expect("spawn esuyo-server");
    ChildGuard(child)
}

#[tokio::test]
async fn server_binary_metrics_flag_and_offline_backup_cli() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    // Port 0: the kernel assigns; read the bound ports back from
    // the child's log (see wait_listening_port, #30).
    let log = tmp.path().join("server.log");
    let mut child = spawn_server_bin(
        &[
            "--data-dir".into(),
            data.to_string_lossy().into_owned(),
            "--listen".into(),
            "127.0.0.1:0".into(),
            "--auth".into(),
            "trust".into(),
            "--metrics-listen".into(),
            "127.0.0.1:0".into(),
        ],
        &log,
    );
    let mport = wait_listening_port(
        &log,
        "metrics listening on 127.0.0.1:",
        Duration::from_secs(30),
    );
    // The pg line follows the metrics line and both contain
    // "listening on"; the versioned prefix matches only the pg
    // line ("esuyo-server metrics listening on ..." does not).
    let pg_needle = format!(
        "esuyo-server {} listening on 127.0.0.1:",
        esuyo_tsdb::VERSION
    );
    let pg_port = wait_listening_port(&log, &pg_needle, Duration::from_secs(30));

    let (status, body) = wait_http(mport, "/health", Duration::from_secs(10));
    assert_eq!(
        status,
        200,
        "health body={body} log={}",
        fs::read_to_string(&log).unwrap_or_default()
    );
    let (status, _) = http_request(mport, "GET", "/ready").await;
    assert_eq!(status, 200);

    // Ingest over the wire, then confirm the metrics endpoint saw it.
    let deadline = Instant::now() + Duration::from_secs(10);
    let client = loop {
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(pg_port)
            .user("esuyo")
            .dbname("esuyo");
        match cfg.connect(NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                break client;
            }
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "pg port never answered; log={}",
                    fs::read_to_string(&log).unwrap_or_default()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    client
        .batch_execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5)")
        .await
        .unwrap();
    drop(client);

    let (status, body) = http_request(mport, "GET", "/metrics").await;
    assert_eq!(status, 200);
    assert!(
        body.contains("esuyo_statements_total{kind=\"insert\",result=\"success\"} 1\n"),
        "{body}"
    );
    assert!(body.contains("esuyo_rows_ingested_total 1\n"), "{body}");
    // CREATE may leave an empty partition for the current date beside
    // the inserted row's partition; require at least the inserted one.
    let partitions: f64 = body
        .lines()
        .find_map(|l| l.strip_prefix("esuyo_partitions_total "))
        .and_then(|v| v.trim().parse().ok())
        .expect("partitions gauge");
    assert!(partitions >= 1.0, "partitions={partitions} body={body}");

    child.kill();

    // Offline CLI: backup -> restore -> byte-identical; corruption
    // detected by verify and refused by restore.
    let bin = env!("CARGO_BIN_EXE_esuyo-server");
    let backup = tmp.path().join("backup");
    let out = Command::new(bin)
        .args(["admin", "backup"])
        .arg(&data)
        .arg(&backup)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "backup failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("BACKUP files="));

    let restored = tmp.path().join("restored");
    let out = Command::new(bin)
        .args(["admin", "restore"])
        .arg(&backup)
        .arg(&restored)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(tree_map(&restored), tree_map(&data));

    let victim = backup.join("data").join("sym");
    let mut bytes = fs::read(&victim).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&victim, &bytes).unwrap();
    let out = Command::new(bin)
        .args(["admin", "verify"])
        .arg(&backup)
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "verify must fail on a corrupted backup"
    );
    let target = tmp.path().join("corrupt-target");
    let out = Command::new(bin)
        .args(["admin", "restore"])
        .arg(&backup)
        .arg(&target)
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "restore must refuse a corrupted backup"
    );
    assert!(!target.exists());
}

#[test]
fn server_binary_refuses_non_loopback_metrics_without_opt_in() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("server.log");
    let mut child = spawn_server_bin(
        &[
            "--data-dir".into(),
            tmp.path().join("data").to_string_lossy().into_owned(),
            "--listen".into(),
            format!("127.0.0.1:{}", free_port()),
            "--auth".into(),
            "trust".into(),
            "--metrics-listen".into(),
            format!("0.0.0.0:{}", free_port()),
        ],
        &log,
    );
    let status = wait_exit(&mut child.0, Duration::from_secs(10))
        .expect("server must exit refusing non-loopback metrics");
    assert_eq!(
        status.code(),
        Some(2),
        "log={}",
        fs::read_to_string(&log).unwrap_or_default()
    );
    let text = fs::read_to_string(&log).unwrap_or_default();
    assert!(
        text.contains("metrics"),
        "log should explain refusal: {text}"
    );
}

#[tokio::test]
async fn gateway_binary_metrics_readiness_without_leader() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("gateway.log");
    // pg_port/dummy_repl are dial-only targets nothing should
    // answer on (readiness must stay 503), so a probed free port is
    // right there. The child's own binds use port 0 (kernel-assigned,
    // read back from its log — see wait_listening_port, #30).
    let pg_port = free_port();
    let dummy_repl = free_port();
    let stderr = fs::File::create(&log).unwrap();
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_esuyo-gateway"))
            .args([
                "--listen",
                "127.0.0.1:0",
                "--node",
                &format!("127.0.0.1:{pg_port}@127.0.0.1:{dummy_repl}"),
                "--auth",
                "trust",
                "--backend-auth",
                "trust",
                "--metrics-listen",
                "127.0.0.1:0",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr))
            .spawn()
            .expect("spawn esuyo-gateway"),
    );
    let mport = wait_listening_port(
        &log,
        "metrics listening on 127.0.0.1:",
        Duration::from_secs(30),
    );

    // No node answers its repl status poll: process healthy, not ready.
    let (status, body) = wait_http(mport, "/health", Duration::from_secs(10));
    assert_eq!(
        status,
        200,
        "health body={body} log={}",
        fs::read_to_string(&log).unwrap_or_default()
    );
    let (status, body) = http_request(mport, "GET", "/ready").await;
    assert_eq!(status, 503, "ready body={body}");
    let (status, body) = http_request(mport, "GET", "/metrics").await;
    assert_eq!(status, 200);
    assert!(body.contains("esuyo_gateway_nodes_total 1\n"), "{body}");
    assert!(
        body.contains("esuyo_gateway_healthy_nodes_total 0\n"),
        "{body}"
    );
    assert!(body.contains("esuyo_gateway_leader_known 0\n"), "{body}");
    assert!(body.contains("esuyo_ready 0\n"), "{body}");

    child.kill();
}

// ---------------------------------------------------------------------------
// Data-dir lock vs. a running server process: backup/restore must
// refuse a directory the server holds; verify (read-only) and
// operations on other directories are unaffected.
// ---------------------------------------------------------------------------

fn dir_listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

fn admin_cmd(args: &[&str]) -> (ExitStatus, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
        .args(args)
        .output()
        .unwrap();
    (
        out.status,
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// `admin <subcommand> --help` prints that
/// subcommand's own help (not the whole top-level server usage),
/// and the unknown-subcommand error lists every working
/// subcommand, including backup|restore|verify|verify-data|cluster.
#[test]
fn admin_subcommand_help_and_unknown_subcommand_listing() {
    for (sub, needle) in [
        ("backup", "admin backup <data-dir> <dest>"),
        ("restore", "admin restore <backup-dir> <data-dir>"),
        ("verify", "admin verify <backup-dir>"),
        ("verify-data", "admin verify-data <data-dir>"),
        ("cluster", "admin cluster <data-dir>"),
        ("status", "admin [--addr host:port]"),
        ("add-node", "add-node <id>=<raft-addr>"),
        ("remove-node", "remove-node <id>"),
    ] {
        let (status, stdout, stderr) = admin_cmd(&["admin", sub, "--help"]);
        assert!(status.success(), "{sub} --help rc={status} err={stderr}");
        assert!(
            stdout.contains(needle),
            "{sub} help lacks {needle:?}: {stdout}"
        );
        assert!(
            !stdout.contains("--data-dir <path>        Data directory"),
            "{sub} --help must not print top-level server usage: {stdout}"
        );
        assert!(
            !stdout.contains("Usage: esuyo-server --data-dir"),
            "{sub} --help printed top-level usage line: {stdout}"
        );
    }
    let (status, _stdout, stderr) = admin_cmd(&["admin", "nonsense-subcommand"]);
    assert!(!status.success(), "unknown subcommand must fail");
    for sub in [
        "status",
        "promote",
        "demote",
        "compact",
        "snapshot",
        "add-node",
        "remove-node",
        "backup",
        "restore",
        "verify-data",
        "cluster",
    ] {
        assert!(
            stderr.contains(sub),
            "unknown-subcommand error must list {sub:?}: {stderr}"
        );
    }
}

#[test]
fn running_server_lock_blocks_backup_and_restore() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    {
        let engine = Engine::open(&data).unwrap();
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .unwrap();
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5)")
            .unwrap();
    }
    wait_data_dir_unlocked(&data);
    let backup = tmp.path().join("backup");
    backup_when_unlocked(&data, &backup).unwrap();
    let backup_tree = tree_map(&backup.join("data"));

    // Start a real server process holding the data-dir lock.
    // Port 0 + read-back (see wait_listening_port, #30); the pg
    // port is parsed for completeness even though this test only
    // dials the metrics port and the admin CLI.
    let log = tmp.path().join("server.log");
    let mut child = spawn_server_bin(
        &[
            "--data-dir".into(),
            data.to_string_lossy().into_owned(),
            "--listen".into(),
            "127.0.0.1:0".into(),
            "--auth".into(),
            "trust".into(),
            "--metrics-listen".into(),
            "127.0.0.1:0".into(),
        ],
        &log,
    );
    let mport = wait_listening_port(
        &log,
        "metrics listening on 127.0.0.1:",
        Duration::from_secs(30),
    );
    let pg_needle = format!(
        "esuyo-server {} listening on 127.0.0.1:",
        esuyo_tsdb::VERSION
    );
    let _pg_port = wait_listening_port(&log, &pg_needle, Duration::from_secs(30));
    let (status, body) = wait_http(mport, "/health", Duration::from_secs(10));
    assert_eq!(
        status,
        200,
        "health body={body} log={}",
        fs::read_to_string(&log).unwrap_or_default()
    );
    assert!(data.join(".lock").is_file());

    // Backup of the live directory refuses with a clear message,
    // non-zero exit, and creates no destination.
    let live_backup = tmp.path().join("live-backup");
    let (status, _stdout, stderr) = admin_cmd(&[
        "admin",
        "backup",
        data.to_str().unwrap(),
        live_backup.to_str().unwrap(),
    ]);
    assert!(!status.success(), "backup of live dir must refuse");
    assert!(
        stderr.contains("locked"),
        "stderr should name the lock: {stderr}"
    );
    assert!(!live_backup.exists());

    // Restore into the live directory refuses the same way.
    let (status, _stdout, stderr) = admin_cmd(&[
        "admin",
        "restore",
        backup.to_str().unwrap(),
        data.to_str().unwrap(),
    ]);
    assert!(!status.success(), "restore into live dir must refuse");
    assert!(
        stderr.contains("locked"),
        "stderr should name the lock: {stderr}"
    );

    // Verify needs no lock and writes nothing, even while the
    // server runs on the original directory.
    let backup_root_before = dir_listing(&backup);
    let (status, stdout, stderr) = admin_cmd(&["admin", "verify", backup.to_str().unwrap()]);
    assert!(status.success(), "verify failed: {stderr}");
    assert!(stdout.contains("VERIFY files="), "{stdout}");
    assert_eq!(dir_listing(&backup), backup_root_before);
    assert!(!backup.join(".lock").exists());
    assert!(!backup.join("data").join(".lock").exists());

    // Restore into a different (empty) directory still works: the
    // lock is per data directory, not global.
    let other = tmp.path().join("other");
    fs::create_dir_all(&other).unwrap();
    let (status, _stdout, stderr) = admin_cmd(&[
        "admin",
        "restore",
        backup.to_str().unwrap(),
        other.to_str().unwrap(),
    ]);
    assert!(status.success(), "restore elsewhere failed: {stderr}");
    assert_eq!(tree_map(&other), backup_tree);

    child.kill();
    // #398: assert the reap explicitly (ChildGuard::kill waits,
    // but make the stopped-server precondition checkable rather
    // than implicit in a destructor-style helper), then wait for
    // the lock itself, before backing up the stopped dir. (The
    // lock fd is CLOEXEC — verified via /proc fdinfo flags
    // 02100002 on a bench host — so no spawn inherits it; a lingering
    // holder here can only be a not-yet-exited process or a
    // not-yet-released in-process guard, both transient.)
    let exited = wait_exit(&mut child.0, Duration::from_secs(30));
    assert!(exited.is_some(), "server child must exit after kill");
    wait_data_dir_unlocked(&data);

    // Once the server stops, backup succeeds again.
    let stopped_backup = tmp.path().join("stopped-backup");
    let (status, stdout, stderr) = admin_cmd(&[
        "admin",
        "backup",
        data.to_str().unwrap(),
        stopped_backup.to_str().unwrap(),
    ]);
    assert!(status.success(), "backup after stop failed: {stderr}");
    assert!(stdout.contains("BACKUP files="), "{stdout}");
    // The lock file was not backed up or counted.
    assert!(!stopped_backup.join("data").join(".lock").exists());
    assert_eq!(
        tree_map(&stopped_backup.join("data")),
        tree_map(&data),
        "backup must be byte-identical to the stopped data dir (sans .lock)"
    );

    // A corrupt backup refused by restore leaves a pre-existing
    // empty target empty (no partial files, no lock file created).
    let victim = backup.join("data").join("sym");
    let mut bytes = fs::read(&victim).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&victim, &bytes).unwrap();
    let empty_target = tmp.path().join("empty-target");
    fs::create_dir_all(&empty_target).unwrap();
    let (status, _stdout, _stderr) = admin_cmd(&[
        "admin",
        "restore",
        backup.to_str().unwrap(),
        empty_target.to_str().unwrap(),
    ]);
    assert!(!status.success(), "corrupt backup must be refused");
    assert_eq!(
        fs::read_dir(&empty_target).unwrap().count(),
        0,
        "refused restore must leave the empty target empty"
    );
}
