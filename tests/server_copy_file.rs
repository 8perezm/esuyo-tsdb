//! Server-side `COPY FROM/TO '<path>'` wire tests (COPY-FILE).
//!
//! Happy paths use values computed independently in the test (not read
//! back from the implementation). The adversarial section exercises the
//! confinement rules through the real statement path over the wire.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;

struct Rig {
    addr: SocketAddr,
    server: ServerHandle,
    #[allow(dead_code)]
    data: tempfile::TempDir,
    #[allow(dead_code)]
    copy: tempfile::TempDir,
    engine: Arc<Engine>,
}

async fn rig(copy_dir: Option<PathBuf>, max_bytes: u64) -> Rig {
    rig_with_data(copy_dir, max_bytes, false).await
}

async fn rig_memory(copy_dir: Option<PathBuf>, max_bytes: u64) -> Rig {
    rig_with_data(copy_dir, max_bytes, true).await
}

async fn rig_with_data(copy_dir: Option<PathBuf>, max_bytes: u64, in_memory: bool) -> Rig {
    let data = tempfile::tempdir().expect("data tempdir");
    let engine = if in_memory {
        Arc::new(Engine::in_memory())
    } else {
        // Attach replication/WAL state (leader) so online BACKUP TO
        // works on this rig (#620 positive controls); a plain
        // Engine::open engine refuses online backup with E42804.
        use esuyo_tsdb::repl::state::Role;
        use esuyo_tsdb::{EngineOptions, ReplConfig, ReplState};
        let rcfg = ReplConfig {
            node_id: "copyfile-rig".to_string(),
            initial_role: Some(Role::Leader),
            ack_mode: esuyo_tsdb::AckMode::Local,
            ..Default::default()
        };
        let rstate = ReplState::new(data.path().to_path_buf(), rcfg).expect("repl state");
        let _ = rstate.set_role(Role::Leader);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&rstate)),
            ..EngineOptions::default()
        };
        Arc::new(Engine::open_with_options(data.path(), opts).expect("open disk engine"))
    };
    engine
        .execute(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, amt NUMERIC(12,2)) \
             CLUSTER BY (sym)",
        )
        .expect("create table");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_dir,
        copy_file_max_bytes: max_bytes,
        ..Default::default()
    };
    let server = start(engine.clone(), cfg).await.expect("start server");
    let addr = server.local_addr();
    Rig {
        addr,
        server,
        data,
        copy: tempfile::tempdir().expect("copy tempdir"),
        engine,
    }
}

async fn connect(addr: SocketAddr) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn lit(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "''"))
}

// ---------------------------------------------------------------------------
// #631: raw StartupMessage probes. A missing or empty `user` must be
// refused at startup (28000) and never defaulted to the bootstrap
// superuser; a named bootstrap login in trust mode still works.
// ---------------------------------------------------------------------------

/// Send a raw StartupMessage with exactly `params` and return the
/// first backend message as `(tag, sqlstate_if_error)`.
async fn raw_startup(
    addr: SocketAddr,
    params: &[(&str, &str)],
) -> Result<(u8, Option<String>), String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .map_err(|e| e.to_string())?;
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    for (k, v) in params {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    pkt.extend_from_slice(&body);
    stream.write_all(&pkt).await.map_err(|e| e.to_string())?;
    let mut head = [0u8; 5];
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        stream.read_exact(&mut head),
    )
    .await
    .map_err(|_| "timeout waiting for first backend message".to_string())?
    .map_err(|e| e.to_string())?;
    let tag = head[0];
    let len = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
    let mut rest = vec![0u8; len.saturating_sub(4)];
    if !rest.is_empty() {
        stream
            .read_exact(&mut rest)
            .await
            .map_err(|e| e.to_string())?;
    }
    let mut code = None;
    if tag == b'E' {
        // ErrorResponse fields: 'C' + sqlstate + NUL.
        let mut i = 0;
        while i < rest.len() && rest[i] != 0 {
            let field = rest[i];
            let start = i + 1;
            let end = rest[start..]
                .iter()
                .position(|b| *b == 0)
                .map(|p| start + p)
                .unwrap_or(rest.len());
            if field == b'C' {
                code = Some(String::from_utf8_lossy(&rest[start..end]).into_owned());
            }
            i = end + 1;
        }
    }
    Ok((tag, code))
}

/// Connect as a named (catalog) user under `--auth trust`, as in
/// `tests/memlimit.rs`.
async fn connect_as(addr: SocketAddr, user: &str) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user(user)
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect_as");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// `COPY ... FROM STDIN` through tokio-postgres' copy_in (extended
/// protocol), returning the committed row count.
async fn copy_in_payload(
    client: &Client,
    sql: &str,
    payload: &[u8],
) -> Result<u64, tokio_postgres::Error> {
    use futures::SinkExt;
    let stmt = client.prepare(sql).await?;
    let sink = client.copy_in(&stmt).await?;
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload))
        .await?;
    sink.as_mut().finish().await
}

/// `COPY ... TO STDOUT` through tokio-postgres' copy_out, collecting
/// every chunk.
async fn copy_out_bytes(client: &Client, sql: &str) -> Result<Vec<u8>, tokio_postgres::Error> {
    use futures::StreamExt;
    let stmt = client.prepare(sql).await?;
    let mut stream = Box::pin(client.copy_out(&stmt).await?);
    let mut out = Vec::new();
    while let Some(item) = stream.next().await {
        out.extend_from_slice(&item?);
    }
    Ok(out)
}

async fn query(
    client: &Client,
    sql: &str,
) -> Result<Vec<Vec<Option<String>>>, tokio_postgres::Error> {
    use tokio_postgres::SimpleQueryMessage;
    let msgs = client.simple_query(sql).await?;
    Ok(msgs
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|c| r.get(c).map(|s| s.to_string()))
                    .collect(),
            ),
            _ => None,
        })
        .collect())
}

/// Command tag from a simple query's CommandComplete message.
async fn tag(client: &Client, sql: &str) -> Result<String, tokio_postgres::Error> {
    use tokio_postgres::SimpleQueryMessage;
    let msgs = client.simple_query(sql).await?;
    for m in msgs {
        if let SimpleQueryMessage::CommandComplete(n) = m {
            return Ok(format!("COPY {n}"));
        }
    }
    panic!("no CommandComplete for {sql}");
}

fn write(path: &Path, bytes: &[u8]) {
    std::fs::write(path, bytes).expect("write file");
}

// ---------------------------------------------------------------------------
// Happy paths
// ---------------------------------------------------------------------------

#[tokio::test]
async fn copy_from_csv_file_loads_two_days_with_nulls() {
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("ticks.csv");
    // Independent expected values, written literally below.
    let csv = b"ts,sym,px,qty,amt\n\
                2026-12-11 10:00:00,A,1.5,3,1.20\n\
                2026-12-11 10:00:01,,,,\n\
                2026-12-12 09:00:00,B,2.25,7,3.40\n";
    write(&src, csv);
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;

    let got = tag(
        &client,
        &format!(
            "COPY trades FROM {} WITH (FORMAT csv, HEADER MATCH)",
            lit(&src)
        ),
    )
    .await
    .expect("copy from file");
    assert_eq!(got, "COPY 3", "unexpected tag");

    let rows = query(&client, "SELECT sym, qty, amt FROM trades ORDER BY ts")
        .await
        .expect("select");
    // Independent expectation derived from the CSV literals above.
    let expected: Vec<[Option<&str>; 3]> = vec![
        [Some("A"), Some("3"), Some("1.20")],
        [None, None, None], // CSV: every empty field is NULL, including the symbol
        [Some("B"), Some("7"), Some("3.40")],
    ];
    assert_eq!(rows.len(), expected.len(), "rows={rows:?}");
    for (got, want) in rows.iter().zip(expected.iter()) {
        let g: [Option<&str>; 3] = [got[0].as_deref(), got[1].as_deref(), got[2].as_deref()];
        assert_eq!(&g, want, "row mismatch: {got:?}");
    }
    r.server.shutdown().await;
}

#[tokio::test]
async fn copy_from_text_file_and_empty_input() {
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("rows.txt");
    // Text format: tab-delimited, \N is NULL.
    write(
        &src,
        b"2026-12-11 11:00:00\tC\t4.75\t9\t8.10\n2026-12-12 11:00:00\tD\t\\N\t\\N\t\\N\n",
    );
    let empty = copy.path().join("empty.txt");
    write(&empty, b"");

    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    assert_eq!(
        tag(&client, &format!("COPY trades FROM {}", lit(&src)))
            .await
            .expect("text copy"),
        "COPY 2"
    );
    let rows = query(&client, "SELECT sym, qty FROM trades ORDER BY ts")
        .await
        .expect("select");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_deref(), Some("C"));
    assert_eq!(rows[0][1].as_deref(), Some("9"));
    assert_eq!(rows[1][1], None, "NULL must stay NULL");
    assert_eq!(
        tag(&client, &format!("COPY trades FROM {}", lit(&empty)))
            .await
            .expect("empty copy"),
        "COPY 0"
    );
    r.server.shutdown().await;
}

#[tokio::test]
async fn copy_from_binary_file() {
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("rows.bin");
    let mut bin = Vec::new();
    bin.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    bin.extend_from_slice(&0i32.to_be_bytes());
    bin.extend_from_slice(&0i32.to_be_bytes());
    // one row: ts(i64 us), sym(text), px(f64), qty(i64), amt(text)
    let micros = 946_684_800_000_000i64 + 12 * 3_600_000_000;
    bin.extend_from_slice(&5i16.to_be_bytes());
    bin.extend_from_slice(&8i32.to_be_bytes());
    bin.extend_from_slice(&micros.to_be_bytes());
    bin.extend_from_slice(&1i32.to_be_bytes());
    bin.push(b'Z');
    bin.extend_from_slice(&8i32.to_be_bytes());
    bin.extend_from_slice(&10.5f64.to_be_bytes());
    bin.extend_from_slice(&8i32.to_be_bytes());
    bin.extend_from_slice(&11i64.to_be_bytes());
    // NULL numeric (length -1), avoiding the binary NUMERIC layout.
    bin.extend_from_slice(&(-1i32).to_be_bytes());
    bin.extend_from_slice(&(-1i16).to_be_bytes());
    write(&src, &bin);

    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    assert_eq!(
        tag(
            &client,
            &format!("COPY trades FROM {} WITH (FORMAT binary)", lit(&src))
        )
        .await
        .expect("binary copy"),
        "COPY 1"
    );
    let rows = query(&client, "SELECT sym, px, qty, amt FROM trades")
        .await
        .expect("select");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("Z"));
    assert_eq!(rows[0][2].as_deref(), Some("11"));
    assert_eq!(rows[0][3], None, "NULL numeric stays NULL");
    r.server.shutdown().await;
}

#[tokio::test]
async fn copy_to_file_csv_then_overwrite_semantics() {
    let copy = tempfile::tempdir().expect("copy dir");
    let dst = copy.path().join("out.csv");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    r.engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00','A',1.5,3,1.20), \
             ('2026-12-12 10:00:00',NULL,NULL,NULL,NULL)",
        )
        .expect("seed");

    assert_eq!(
        tag(
            &client,
            &format!("COPY trades TO {} WITH (FORMAT csv, HEADER)", lit(&dst))
        )
        .await
        .expect("copy to file"),
        "COPY 2"
    );
    let text = std::fs::read_to_string(&dst).expect("read output");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3, "header + 2 rows: {text:?}");
    assert_eq!(lines[0], "ts,sym,px,qty,amt");
    assert!(lines[1].contains("A"));
    // NULL amt is an empty CSV field, matching COPY TO STDOUT.

    // Default: refuse to replace an existing target.
    let err = client
        .simple_query(&format!("COPY trades TO {}", lit(&dst)))
        .await
        .expect_err("must refuse overwrite by default");
    assert!(db_msg(&err).contains("already exists"), "{err}");
    // Explicit option: replace it.
    assert_eq!(
        tag(
            &client,
            &format!("COPY trades TO {} WITH (FORMAT csv, OVERWRITE)", lit(&dst))
        )
        .await
        .expect("overwrite"),
        "COPY 2"
    );
    r.server.shutdown().await;
}

#[tokio::test]
async fn copy_to_file_from_memory_and_extended_protocol() {
    let copy = tempfile::tempdir().expect("copy dir");
    let dst = copy.path().join("out.txt");
    let r = rig_memory(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    r.engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','Q',9.5,1,4.20)")
        .expect("seed");
    // Extended protocol: prepare -> describe (NoData) -> execute.
    let stmt = client
        .prepare(&format!("COPY trades TO {}", lit(&dst)))
        .await
        .expect("prepare");
    assert_eq!(stmt.columns().len(), 0, "COPY describes as NoData");
    let n = client.execute(&stmt, &[]).await.expect("execute");
    assert_eq!(n, 1, "one row copied");
    let text = std::fs::read_to_string(&dst).expect("read output");
    assert!(text.contains('Q'), "unexpected output: {text:?}");
    r.server.shutdown().await;
}

#[tokio::test]
async fn copy_to_file_sealed_deleted_updated_and_absolute_path() {
    let copy = tempfile::tempdir().expect("copy dir");
    // An absolute path inside the copy dir is allowed.
    let dst: PathBuf = copy.path().join("sealed.csv");
    assert!(dst.is_absolute());
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    r.engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00','A',1.0,1,1.00), \
             ('2026-12-11 10:00:01','B',2.0,2,2.00), \
             ('2026-12-12 10:00:00','C',3.0,3,3.00), \
             ('2026-12-12 10:00:01','D',4.0,4,4.00)",
        )
        .expect("seed");
    r.engine
        .execute("SEAL TABLE trades FOR DATE '2026-12-11'")
        .expect("seal day 1");
    r.engine
        .execute("DELETE FROM trades WHERE sym = 'B'")
        .expect("delete sealed row");
    r.engine
        .execute("DELETE FROM trades WHERE sym = 'D'")
        .expect("delete unsealed row");
    r.engine
        .execute("UPDATE trades SET px = 33.0 WHERE sym = 'C'")
        .expect("update row");

    let client = connect(r.addr).await;
    assert_eq!(
        tag(
            &client,
            &format!("COPY trades TO {} WITH (FORMAT csv)", lit(&dst))
        )
        .await
        .expect("copy to absolute file"),
        "COPY 2"
    );
    let text = std::fs::read_to_string(&dst).expect("read output");
    // Independent expectation: only A and the updated C remain.
    assert_eq!(text.lines().count(), 2, "unexpected output: {text:?}");
    assert!(text.contains(",A,1,"), "missing A: {text:?}");
    assert!(text.contains(",C,33,"), "missing updated C: {text:?}");
    assert!(!text.contains(",B,"), "deleted sealed row leaked: {text:?}");
    assert!(
        !text.contains(",D,"),
        "deleted unsealed row leaked: {text:?}"
    );
    r.server.shutdown().await;
}

#[tokio::test]
async fn copy_query_to_file_nonstreamable_shape() {
    let copy = tempfile::tempdir().expect("copy dir");
    let dst = copy.path().join("query.csv");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    r.engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00','C',1,1,1), \
             ('2026-12-11 10:00:01','A',2,2,2), \
             ('2026-12-11 10:00:02','B',3,3,3)",
        )
        .expect("seed");
    let client = connect(r.addr).await;
    // ORDER BY forces the materialised (non-streamable) COPY OUT path.
    assert_eq!(
        tag(
            &client,
            &format!(
                "COPY (SELECT sym, qty FROM trades ORDER BY sym) TO {} WITH (FORMAT csv, HEADER)",
                lit(&dst)
            )
        )
        .await
        .expect("query copy to file"),
        "COPY 3"
    );
    let text = std::fs::read_to_string(&dst).expect("read output");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "sym,qty", "wrong header: {text:?}");
    assert_eq!(lines[1], "A,2");
    assert_eq!(lines[2], "B,3");
    assert_eq!(lines[3], "C,1");
    r.server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Review regressions (F1–F4)
// ---------------------------------------------------------------------------

/// F2: with staged rows in the session, `COPY TO` a file must be refused
/// with `0A000` before creating either a temp or a final file — the
/// materialised path would otherwise silently omit the staged row.
#[tokio::test]
async fn to_file_with_staged_rows_is_refused_disk() {
    let copy = tempfile::tempdir().expect("copy dir");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    client
        .batch_execute("BEGIN; INSERT INTO trades VALUES ('2026-12-11 10:00:00','STAGED',1,1,1);")
        .await
        .expect("begin + stage row");

    let err = client
        .simple_query("COPY trades TO 'staged.csv' WITH (FORMAT csv, HEADER)")
        .await
        .expect_err("staged COPY TO must be refused");
    assert_eq!(db_code(&err), "0A000", "wrong sqlstate: {}", db_msg(&err));
    assert!(
        db_msg(&err).contains("staged") || db_msg(&err).contains("COMMIT"),
        "unexpected message: {}",
        db_msg(&err)
    );
    assert_eq!(
        std::fs::read_dir(copy.path())
            .expect("read copy dir")
            .count(),
        0,
        "staged COPY TO touched the copy dir"
    );
    client.batch_execute("ROLLBACK").await.expect("rollback");
    r.server.shutdown().await;
}

#[tokio::test]
async fn to_file_with_staged_rows_is_refused_memory() {
    let copy = tempfile::tempdir().expect("copy dir");
    let r = rig_memory(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    client
        .batch_execute("BEGIN; INSERT INTO trades VALUES ('2026-12-11 10:00:00','STAGED',1,1,1);")
        .await
        .expect("begin + stage row");
    let err = client
        .simple_query("COPY trades TO 'staged-mem.csv' WITH (FORMAT csv, HEADER)")
        .await
        .expect_err("staged COPY TO must be refused");
    assert_eq!(db_code(&err), "0A000", "wrong sqlstate: {}", db_msg(&err));
    assert_eq!(
        std::fs::read_dir(copy.path())
            .expect("read copy dir")
            .count(),
        0,
        "staged COPY TO touched the copy dir"
    );
    client.batch_execute("ROLLBACK").await.expect("rollback");
    r.server.shutdown().await;
}

/// F3: a hardlink in the copy dir whose content lives outside it must be
/// refused on the opened descriptor, and no rows may land.
#[tokio::test]
#[cfg(unix)]
async fn from_hardlink_to_outside_file_is_refused() {
    let copy = tempfile::tempdir().expect("copy dir");
    let outside = tempfile::tempdir().expect("outside dir");
    let secret = outside.path().join("secret.csv");
    write(&secret, b"2026-12-11 00:00:00\tSECRET\t1\t1\t1\n");
    let link = copy.path().join("import.csv");
    std::fs::hard_link(&secret, &link).expect("hardlink into copy dir");

    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    let err = client
        .simple_query(&format!("COPY trades FROM {}", lit(&link)))
        .await
        .expect_err("hardlink must be refused");
    assert_eq!(db_code(&err), "42501", "wrong sqlstate: {}", db_msg(&err));
    assert!(
        db_msg(&err).contains("link") || db_msg(&err).contains("filesystem"),
        "unexpected message: {}",
        db_msg(&err)
    );
    let rows = query(&client, "SELECT COUNT(*) FROM trades")
        .await
        .expect("count");
    assert_eq!(rows[0][0].as_deref(), Some("0"), "no rows must land");
    r.server.shutdown().await;
}

/// F4: at startup only exact-pattern regular temp files are swept. Other
/// files (including a symlink that merely matches the name pattern) are
/// left untouched and the symlink target is never followed.
#[tokio::test]
#[cfg(unix)]
async fn startup_sweep_removes_only_exact_temp_files_and_never_follows_symlinks() {
    let copy = tempfile::tempdir().expect("copy dir");
    let outside = tempfile::tempdir().expect("outside dir");
    let victim = outside.path().join("victim.txt");
    write(&victim, b"keep me\n");

    let stale = copy
        .path()
        .join(".esuyo-copy-4242-7-1797326749389607252-000");
    write(&stale, b"partial export\n");
    let keep = copy.path().join("data.csv");
    write(&keep, b"keep\n");
    let near_miss = copy.path().join(".esuyo-copy-1-2-3-00ff");
    write(&near_miss, b"not ours\n");
    let link = copy.path().join(".esuyo-copy-1-2-3-00f");
    std::os::unix::fs::symlink(&victim, &link).expect("symlink with matching name");

    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    assert!(!stale.exists(), "exact-pattern stale temp was not swept");
    assert!(keep.exists(), "unrelated file was removed");
    assert!(near_miss.exists(), "near-miss name was removed");
    assert!(
        link.symlink_metadata().is_ok(),
        "matching-name symlink was removed"
    );
    assert_eq!(
        std::fs::read(&victim).unwrap().as_slice(),
        &b"keep me\n"[..],
        "symlink target changed"
    );
    r.server.shutdown().await;
}

/// F1: `COPY TO` a file on a follower is a write on that node. It must be
/// refused with `25006` before any filesystem work, including for a
/// missing table, and leave the follower's copy dir untouched.
#[tokio::test(flavor = "multi_thread")]
async fn follower_copy_to_file_is_refused_before_touching_copy_dir() {
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, ReplConfig, ReplState};

    fn repl_engine(
        root: &std::path::Path,
        role: Role,
        node: &str,
    ) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ack_mode: esuyo_tsdb::AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        let engine = Engine::open_with_options(root, opts).expect("engine");
        (Arc::new(engine), state)
    }

    let secret = b"copyfile-f1-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let copy = tempfile::tempdir().expect("copy dir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create on leader");
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','A',1,1)")
        .expect("insert on leader");
    let lnode = start_node(
        Arc::clone(&leader),
        Arc::clone(&lstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let laddr = lnode.repl_addr().expect("leader repl addr").to_string();

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    fstate
        .set_leader_addr(Some(laddr.clone()))
        .expect("leader addr");
    let fnode = start_node(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("follower node");
    let seeded = lstate.applied_seq();
    assert!(
        fstate.wait_for_seq(seeded, std::time::Duration::from_secs(20)),
        "follower did not catch up"
    );

    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_dir: Some(copy.path().to_path_buf()),
        copy_file_max_bytes: 1 << 20,
        ..Default::default()
    };
    let server = start(Arc::clone(&follower), cfg)
        .await
        .expect("pg on follower");
    let client = connect(server.local_addr()).await;

    for sql in [
        "COPY trades TO 'f-out.csv' WITH (FORMAT csv)",
        "COPY no_such_table TO 'f-missing.csv'",
    ] {
        let err = client
            .simple_query(sql)
            .await
            .expect_err("follower COPY TO must be refused");
        assert_eq!(db_code(&err), "25006", "{sql}: {}", db_msg(&err));
    }
    assert_eq!(
        std::fs::read_dir(copy.path())
            .expect("read copy dir")
            .count(),
        0,
        "follower touched its copy dir"
    );

    server.shutdown().await;
    fnode.shutdown();
    lnode.shutdown();
}

fn db_msg(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| d.message().to_string())
        .unwrap_or_else(|| e.to_string())
}

fn db_code(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_default()
}

async fn refused(client: &Client, sql: &str) -> String {
    let err = client
        .simple_query(sql)
        .await
        .expect_err("statement must be refused");
    db_msg(&err)
}

#[tokio::test]
async fn attack_01_no_copy_dir_is_refused_with_enable_hint() {
    let r = rig(None, 1 << 20).await;
    let client = connect(r.addr).await;
    let msg = refused(&client, "COPY trades FROM '/etc/passwd'").await;
    assert!(msg.contains("--copy-dir"), "no hint in: {msg}");
    let msg2 = refused(&client, "COPY trades TO '/tmp/x.csv'").await;
    assert!(msg2.contains("--copy-dir"), "no hint in: {msg2}");
    r.server.shutdown().await;
}

#[tokio::test]
async fn attack_02_absolute_outside_and_dotdot_escape() {
    let copy = tempfile::tempdir().expect("copy dir");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    let cases: Vec<String> = vec![
        "COPY trades FROM '/etc/passwd'".to_string(),
        "COPY trades FROM '/proc/self/environ'".to_string(),
        "COPY trades TO '/dev/null'".to_string(),
        format!(
            "COPY trades FROM '{}'",
            copy.path().join("../../etc/passwd").to_string_lossy()
        ),
        "COPY trades FROM '../outside.csv'".to_string(),
        "COPY trades FROM 'sub/../../outside.csv'".to_string(),
    ];
    for sql in &cases {
        let msg = refused(&client, sql).await;
        assert!(
            msg.contains("outside") || msg.contains("COPY file"),
            "unexpected message for {sql}: {msg}"
        );
    }
    r.server.shutdown().await;
}

#[tokio::test]
async fn attack_03_symlink_escape_is_refused() {
    let copy = tempfile::tempdir().expect("copy dir");
    let outside = tempfile::tempdir().expect("outside dir");
    let secret = outside.path().join("secret.csv");
    write(&secret, b"2026-12-11 00:00:00\tSECRET\t1\t1\t1\n");

    // Final component symlink.
    let link_file = copy.path().join("link.csv");
    std::os::unix::fs::symlink(&secret, &link_file).expect("symlink file");
    // Intermediate component symlink.
    let link_dir = copy.path().join("linkdir");
    std::os::unix::fs::symlink(outside.path(), &link_dir).expect("symlink dir");
    let via_dir = link_dir.join("secret.csv");

    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    for sql in [
        format!("COPY trades FROM {}", lit(&link_file)),
        format!("COPY trades FROM {}", lit(&via_dir)),
        format!("COPY trades TO {}", lit(&link_file)),
    ] {
        let msg = refused(&client, &sql).await;
        assert!(
            msg.contains("symlink") || msg.contains("COPY file") || msg.contains("already exists"),
            "unexpected message for {sql}: {msg}"
        );
    }
    let rows = query(&client, "SELECT COUNT(*) FROM trades")
        .await
        .expect("count");
    assert_eq!(rows[0][0].as_deref(), Some("0"), "no secret rows may land");
    r.server.shutdown().await;
}

#[tokio::test]
async fn attack_04_fifo_and_data_directory_paths() {
    let copy = tempfile::tempdir().expect("copy dir");
    let fifo = copy.path().join("pipe");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo");
    assert!(status.success(), "mkfifo failed");

    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;
    let msg = refused(&client, &format!("COPY trades FROM {}", lit(&fifo))).await;
    assert!(msg.contains("regular file"), "unexpected: {msg}");
    // A directory is not a file either.
    let msg = refused(&client, &format!("COPY trades FROM {}", lit(copy.path()))).await;
    assert!(
        msg.contains("COPY file") || msg.contains("regular file"),
        "unexpected: {msg}"
    );
    r.server.shutdown().await;
}

#[tokio::test]
async fn attack_05_size_limit_and_long_path() {
    let copy = tempfile::tempdir().expect("copy dir");
    let big = copy.path().join("big.csv");
    write(&big, &vec![b'x'; 5000]);
    let r = rig(Some(copy.path().to_path_buf()), 1024).await;
    let client = connect(r.addr).await;
    let msg = refused(&client, &format!("COPY trades FROM {}", lit(&big))).await;
    assert!(
        msg.contains("max-bytes") || msg.contains("limit"),
        "unexpected: {msg}"
    );

    let long = "x".repeat(5000);
    let msg = refused(&client, &format!("COPY trades FROM '{long}'")).await;
    assert!(msg.contains("too long"), "unexpected: {msg}");
    // NUL and control characters are rejected before any syscall.
    let msg = refused(&client, "COPY trades FROM E'a\\x00b'").await;
    assert!(
        msg.contains("NUL") || msg.contains("COPY file"),
        "unexpected: {msg}"
    );
    let msg = refused(&client, "COPY trades FROM E'a\\nb'").await;
    assert!(
        msg.contains("control") || msg.contains("COPY file"),
        "unexpected: {msg}"
    );
    r.server.shutdown().await;
}

#[tokio::test]
async fn attack_06_copy_dir_equal_to_or_containing_data_dir_refused() {
    let data = tempfile::tempdir().expect("data dir");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        copy_dir: Some(data.path().to_path_buf()),
        ..Default::default()
    };
    let engine = Arc::new(Engine::open(data.path()).expect("open"));
    let err = start(engine, cfg)
        .await
        .err()
        .expect("copy dir == data dir");
    assert!(err.to_string().contains("data directory"), "{err}");

    // A parent of the data dir must also be refused.
    let parent = data.path().parent().unwrap().to_path_buf();
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        copy_dir: Some(parent),
        ..Default::default()
    };
    let engine = Arc::new(Engine::open(data.path()).expect("open"));
    let err = start(engine, cfg)
        .await
        .err()
        .expect("copy dir contains data dir");
    assert!(err.to_string().contains("data directory"), "{err}");
}

#[tokio::test]
async fn attack_07_component_swapped_to_symlink_during_load() {
    // The outside file has different values from the file inside the
    // copy dir. Whatever the race outcome, either the statement is
    // refused or only the in-dir values may land — never the secret.
    let copy = tempfile::tempdir().expect("copy dir");
    let outside = tempfile::tempdir().expect("outside dir");
    let sub = copy.path().join("sub");
    std::fs::create_dir(&sub).expect("mkdir sub");
    let good = sub.join("rows.csv");
    let secret = outside.path().join("rows.csv");
    let good_bytes = b"2026-12-11 00:00:00\tGOOD\t1\t1\t1\n".repeat(20000);
    let secret_bytes = b"2026-12-11 00:00:00\tSECRET\t9\t9\t9\n".repeat(20000);
    write(&good, &good_bytes);
    write(&secret, &secret_bytes);

    let r = rig(Some(copy.path().to_path_buf()), 64 << 20).await;
    let client = connect(r.addr).await;
    let sql = format!("COPY trades FROM {}", lit(&good));

    // Flip `sub` into a symlink while the COPY is reading. If the open
    // already happened our descriptor keeps the original directory.
    let sub2 = sub.clone();
    let outside2 = outside.path().to_path_buf();
    let flipper = tokio::task::spawn_blocking(move || {
        std::thread::sleep(std::time::Duration::from_millis(2));
        let backup = sub2.with_extension("bak");
        let _ = std::fs::rename(&sub2, &backup);
        let _ = std::os::unix::fs::symlink(&outside2, &sub2);
    });

    let outcome = client.simple_query(&sql).await;
    flipper.await.expect("flipper join");
    match outcome {
        Err(e) => {
            // The symlink was seen during resolution: refused.
            assert!(
                db_msg(&e).contains("symlink") || db_msg(&e).contains("COPY file"),
                "unexpected refusal: {e}"
            );
        }
        Ok(_) => {
            let rows = query(&client, "SELECT DISTINCT sym FROM trades")
                .await
                .expect("select");
            let syms: Vec<&str> = rows.iter().map(|r| r[0].as_deref().unwrap_or("")).collect();
            assert!(!syms.contains(&"SECRET"), "secret leaked: {syms:?}");
            assert!(syms.contains(&"GOOD"), "no rows loaded: {syms:?}");
        }
    }
    r.server.shutdown().await;
}

/// N3: server-side file COPY honours the session zone — offset-less
/// TIMESTAMPTZ text on COPY FROM reads in the session zone, and COPY
/// TO renders timestamptz values in the session zone.
#[tokio::test]
async fn file_copy_timestamptz_uses_session_zone() {
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("tz.csv");
    write(&src, b"ts,sym,px\n2024-01-15 12:00:00,A,1\n");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let client = connect(r.addr).await;

    query(
        &client,
        "CREATE TABLE tzf (ts TIMESTAMPTZ, sym SYMBOL, px DOUBLE)",
    )
    .await
    .expect("create tzf");
    query(&client, "SET TIME ZONE 'America/New_York'")
        .await
        .expect("set zone");
    let got = tag(
        &client,
        &format!(
            "COPY tzf FROM {} WITH (FORMAT csv, HEADER MATCH)",
            lit(&src)
        ),
    )
    .await
    .expect("file copy from");
    assert_eq!(got, "COPY 1");

    // Stored instant is 12:00 EST = 17:00Z.
    query(&client, "SET TIME ZONE 'UTC'").await.expect("utc");
    let rows = query(&client, "SELECT ts::text FROM tzf")
        .await
        .expect("select ts");
    assert_eq!(
        rows,
        vec![vec![Some("2024-01-15 17:00:00+00".to_string())]],
        "file COPY FROM must decode offset-less timestamptz in the session zone"
    );

    // COPY TO file renders in the session zone (New York here).
    query(&client, "SET TIME ZONE 'America/New_York'")
        .await
        .expect("set zone");
    let dst = copy.path().join("tz-out.csv");
    tag(
        &client,
        &format!(
            "COPY (SELECT ts FROM tzf) TO {} WITH (FORMAT csv, HEADER)",
            lit(&dst)
        ),
    )
    .await
    .expect("file copy to");
    let text = std::fs::read_to_string(&dst).expect("read copy-to file");
    assert!(
        text.contains("2024-01-15 12:00:00-05"),
        "file COPY TO must render in the session zone: {text:?}"
    );

    query(&client, "RESET TIME ZONE").await.expect("reset zone");
    r.server.shutdown().await;
}

// ---------------------------------------------------------------------------
// #595: server-side COPY files require superuser (any role with table
// access alone must not read/overwrite server files). STDIN/STDOUT
// stay governed by table privileges. PostgreSQL's
// pg_read_server_files / pg_write_server_files predefined roles do
// not exist in this catalog (roles are user-created only), so a
// user-created role of that name grants nothing: superuser only.
// ---------------------------------------------------------------------------

/// Roles for the #595 rig: `analyst` has full table access to
/// `trades` but is not a superuser; `boss` is a non-bootstrap
/// superuser. Returns nothing (setup goes through the shared engine).
fn setup_copy_roles(engine: &Engine) {
    engine
        .execute("CREATE ROLE analyst LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create analyst");
    engine
        .execute("GRANT SELECT, INSERT ON trades TO analyst")
        .expect("grant trades to analyst");
    engine
        .execute("CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create boss");
}

/// The copy dir must contain exactly `want` (sorted names): a refused
/// COPY TO must not even leave its temporary file behind.
fn copy_dir_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("read copy dir")
        .map(|e| {
            e.expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn nonsuperuser_cannot_copy_server_files_but_std_streams_still_work() {
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("in.csv");
    write(
        &src,
        b"ts,sym,px,qty,amt\n2026-12-15 10:00:00,FILESECRET,1,1,1\n",
    );
    let dst = copy.path().join("out.csv");
    write(&dst, b"pre-existing content\n");

    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    setup_copy_roles(&r.engine);
    r.engine
        .execute("INSERT INTO trades VALUES ('2026-12-14 10:00:00','SEEDED',1,1,1)")
        .expect("seed");
    let analyst = connect_as(r.addr, "analyst").await;

    let mut cases = 0u32;
    // Every server-file form must be refused 42501 (superuser) and
    // must not touch the filesystem or the table. On the pre-fix
    // tree the FROM forms load rows and the TO forms write files, so
    // each assertion below fails there for the #595 reason.
    let refused_file_sql: Vec<String> = vec![
        format!(
            "COPY trades FROM {} WITH (FORMAT csv, HEADER MATCH)",
            lit(&src)
        ),
        format!("COPY trades TO {}", lit(&copy.path().join("new-out.csv"))),
        format!(
            "COPY trades TO {} WITH (OVERWRITE)",
            lit(&copy.path().join("new-out.csv"))
        ),
        format!("COPY trades TO {} WITH (FORMAT csv, OVERWRITE)", lit(&dst)),
        format!(
            "COPY (SELECT sym FROM trades) TO {} WITH (FORMAT csv, HEADER)",
            lit(&copy.path().join("query-out.csv"))
        ),
        "COPY trades FROM '../outside.csv'".to_string(),
    ];
    for sql in &refused_file_sql {
        cases += 1;
        let err = analyst
            .simple_query(sql)
            .await
            .expect_err("non-superuser server-file COPY must be refused");
        assert_eq!(db_code(&err), "42501", "{sql}: {}", db_msg(&err));
        assert!(
            db_msg(&err).contains("superuser"),
            "{sql}: unexpected message: {}",
            db_msg(&err)
        );
    }

    // Extended protocol / prepared statements: the gate is at
    // execution time, so preparing may succeed but executing must
    // fail 42501 without touching the file or the table.
    for sql in [
        format!("COPY trades FROM {}", lit(&src)),
        format!("COPY trades TO {}", lit(&copy.path().join("ext-out.csv"))),
    ] {
        cases += 1;
        let outcome = async {
            let stmt = analyst.prepare(&sql).await?;
            analyst.execute(&stmt, &[]).await.map(|_| ())
        }
        .await;
        let err = outcome.expect_err("prepared non-superuser file COPY must be refused");
        assert_eq!(db_code(&err), "42501", "{sql}: {}", db_msg(&err));
    }

    // Nothing landed, nothing was written or overwritten, and no
    // COPY TO temp file was left behind.
    let rows = query(&analyst, "SELECT COUNT(*) FROM trades")
        .await
        .expect("count as analyst");
    assert_eq!(
        rows[0][0].as_deref(),
        Some("1"),
        "only the seeded row may exist: {rows:?}"
    );
    assert_eq!(
        std::fs::read(&dst)
            .expect("read pre-existing file")
            .as_slice(),
        &b"pre-existing content\n"[..],
        "OVERWRITE target changed"
    );
    let mut want = vec!["in.csv".to_string(), "out.csv".to_string()];
    want.sort();
    assert_eq!(copy_dir_names(copy.path()), want, "copy dir touched");
    cases += 3;

    // STDIN/STDOUT stay governed by table privileges alone:
    // analyst holds INSERT+SELECT, so both streams still work.
    cases += 1;
    let n = copy_in_payload(
        &analyst,
        "COPY trades FROM STDIN",
        b"2026-12-16 10:00:00\tSTDINROW\t2\t2\t2\n",
    )
    .await
    .expect("analyst COPY FROM STDIN must work (INSERT privilege)");
    assert_eq!(n, 1);
    cases += 1;
    let out = copy_out_bytes(&analyst, "COPY trades TO STDOUT WITH (FORMAT csv, HEADER)")
        .await
        .expect("analyst COPY TO STDOUT must work (SELECT privilege)");
    let out_text = String::from_utf8(out).expect("copy out is utf8");
    assert!(
        out_text.contains("STDINROW"),
        "stdout missing row: {out_text:?}"
    );
    assert!(
        out_text.contains("SEEDED"),
        "stdout missing seed: {out_text:?}"
    );

    // Positive controls in the same rig: the bootstrap superuser
    // and a non-bootstrap SUPERUSER role can still use server files.
    let boot = connect(r.addr).await;
    cases += 1;
    assert_eq!(
        tag(
            &boot,
            &format!(
                "COPY trades FROM {} WITH (FORMAT csv, HEADER MATCH)",
                lit(&src)
            )
        )
        .await
        .expect("bootstrap superuser COPY FROM file"),
        "COPY 1"
    );
    let boss = connect_as(r.addr, "boss").await;
    cases += 1;
    let boss_dst = copy.path().join("boss-out.csv");
    assert_eq!(
        tag(
            &boss,
            &format!("COPY trades TO {} WITH (FORMAT csv)", lit(&boss_dst))
        )
        .await
        .expect("boss (SUPERUSER role) COPY TO file"),
        "COPY 3"
    );
    assert!(boss_dst.exists(), "boss output missing");

    eprintln!("595 nonsuperuser cases examined: N={cases}");
    assert!(cases >= 12, "negative-control coverage shrank: N={cases}");
    r.server.shutdown().await;
}

#[tokio::test]
async fn set_role_downgrade_loses_server_file_access() {
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("in.csv");
    write(&src, b"2026-12-15 10:00:00\tX\t1\t1\t1\n");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    setup_copy_roles(&r.engine);
    let boot = connect(r.addr).await;

    // The login user is the bootstrap superuser, but after
    // SET ROLE analyst the *current* role is not: server files are
    // refused (the check follows current_user, not the login).
    boot.simple_query("SET ROLE analyst")
        .await
        .expect("set role");
    let err = boot
        .simple_query(&format!("COPY trades FROM {}", lit(&src)))
        .await
        .expect_err("SET ROLE'd session must not read server files");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    let err = boot
        .simple_query(&format!(
            "COPY trades TO {}",
            lit(&copy.path().join("role-out.csv"))
        ))
        .await
        .expect_err("SET ROLE'd session must not write server files");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    assert!(!copy.path().join("role-out.csv").exists());

    boot.simple_query("RESET ROLE").await.expect("reset role");
    assert_eq!(
        tag(&boot, &format!("COPY trades FROM {}", lit(&src)))
            .await
            .expect("superuser again after RESET ROLE"),
        "COPY 1"
    );
    r.server.shutdown().await;
}

#[tokio::test]
async fn nonsuperuser_view_copy_to_file_and_backup_to_path_are_refused() {
    let copy = tempfile::tempdir().expect("copy dir");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    setup_copy_roles(&r.engine);
    r.engine
        .execute("CREATE VIEW vtrades AS SELECT ts, sym, px, qty, amt FROM trades")
        .expect("create view");
    r.engine
        .execute("GRANT SELECT ON vtrades TO analyst")
        .expect("grant view");
    r.engine
        .execute("INSERT INTO trades VALUES ('2026-12-14 10:00:00','SEEDED',1,1,1)")
        .expect("seed");
    let analyst = connect_as(r.addr, "analyst").await;

    // A view does not launder server-file access: COPY (SELECT FROM
    // view) TO '<file>' is a server file for the executing role.
    let view_out = copy.path().join("view-out.csv");
    let err = analyst
        .simple_query(&format!(
            "COPY (SELECT * FROM vtrades) TO {} WITH (FORMAT csv)",
            lit(&view_out)
        ))
        .await
        .expect_err("view COPY TO file must be refused for analyst");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    assert!(!view_out.exists(), "view COPY TO touched the copy dir");

    // The other path-taking statement, BACKUP TO '<dir>', carries
    // the same superuser rule (engine-side since before #595).
    let backup_dir = tempfile::tempdir().expect("backup parent");
    let dest = backup_dir.path().join("backup-dest");
    let err = analyst
        .simple_query(&format!("BACKUP TO {}", lit(&dest)))
        .await
        .expect_err("BACKUP TO for analyst must be refused");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    assert!(!dest.exists(), "BACKUP created its destination");

    // #620: the BACKUP authority is the executing session's current
    // role, not the startup login name. A bootstrap-login session
    // rebased to analyst (the esuyo-gateway FLOOR shape) or SET ROLE
    // analyst must be refused exactly like a direct analyst login,
    // while a non-bootstrap SUPERUSER role (`boss`, set up by
    // setup_copy_roles) is allowed — identity, not the name `esuyo`.
    let floor_dest = backup_dir.path().join("floor-dest");
    let floor = connect(r.addr).await;
    floor
        .simple_query("SET SESSION AUTHORIZATION FLOOR analyst")
        .await
        .expect("FLOOR rebase to analyst");
    let who = query(&floor, "SELECT current_user")
        .await
        .expect("identity");
    assert_eq!(who[0][0].as_deref(), Some("analyst"), "{who:?}");
    let err = floor
        .simple_query(&format!("BACKUP TO {}", lit(&floor_dest)))
        .await
        .expect_err("FLOOR'd analyst BACKUP must be refused");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    assert!(!floor_dest.exists(), "FLOOR BACKUP created its destination");
    drop(floor);

    let role_dest = backup_dir.path().join("role-dest");
    let role_boot = connect(r.addr).await;
    role_boot
        .simple_query("SET ROLE analyst")
        .await
        .expect("set role analyst");
    let err = role_boot
        .simple_query(&format!("BACKUP TO {}", lit(&role_dest)))
        .await
        .expect_err("SET ROLE analyst BACKUP must be refused");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    assert!(
        !role_dest.exists(),
        "SET ROLE BACKUP created its destination"
    );
    role_boot
        .simple_query("RESET ROLE")
        .await
        .expect("reset role");
    drop(role_boot);

    let boss_dest = backup_dir.path().join("boss-dest");
    let boss = connect_as(r.addr, "boss").await;
    boss.simple_query(&format!("BACKUP TO {}", lit(&boss_dest)))
        .await
        .expect("SUPERUSER role BACKUP must succeed");
    assert!(
        boss_dest.join(".esuyo-backup-manifest").exists(),
        "boss BACKUP manifest missing"
    );

    // Positive control: superuser COPY over the view works.
    let boot = connect(r.addr).await;
    assert_eq!(
        tag(
            &boot,
            &format!(
                "COPY (SELECT * FROM vtrades) TO {} WITH (FORMAT csv)",
                lit(&view_out)
            )
        )
        .await
        .expect("superuser view COPY TO file"),
        "COPY 1"
    );
    r.server.shutdown().await;
}

#[tokio::test]
#[cfg(unix)]
async fn nonsuperuser_symlink_and_dotdot_paths_are_refused_before_filesystem() {
    let copy = tempfile::tempdir().expect("copy dir");
    let outside = tempfile::tempdir().expect("outside dir");
    let secret = outside.path().join("secret.csv");
    write(&secret, b"2026-12-15 10:00:00\tSECRET\t1\t1\t1\n");
    let link = copy.path().join("link.csv");
    std::os::unix::fs::symlink(&secret, &link).expect("symlink");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    setup_copy_roles(&r.engine);
    let analyst = connect_as(r.addr, "analyst").await;

    for sql in [
        format!("COPY trades FROM {}", lit(&link)),
        "COPY trades FROM '../secret.csv'".to_string(),
        format!("COPY trades TO {}", lit(&link)),
    ] {
        let err = analyst
            .simple_query(&sql)
            .await
            .expect_err("must be refused");
        assert_eq!(db_code(&err), "42501", "{sql}: {}", db_msg(&err));
        assert!(
            db_msg(&err).contains("superuser"),
            "{sql}: gate must fire before path resolution: {}",
            db_msg(&err)
        );
    }
    let rows = query(&analyst, "SELECT COUNT(*) FROM trades")
        .await
        .expect("count");
    assert_eq!(rows[0][0].as_deref(), Some("0"), "no rows may land");
    assert_eq!(
        std::fs::read(&secret).expect("read secret").as_slice(),
        &b"2026-12-15 10:00:00\tSECRET\t1\t1\t1\n"[..],
        "symlink target changed"
    );
    r.server.shutdown().await;
}

#[tokio::test]
async fn user_created_pg_read_server_files_role_grants_nothing() {
    // PostgreSQL's predefined pg_read_server_files role does not
    // exist in this catalog; creating a group role with that name is
    // just a user role and must not unlock server files (#595).
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("in.csv");
    write(&src, b"2026-12-15 10:00:00\tX\t1\t1\t1\n");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    setup_copy_roles(&r.engine);
    r.engine
        .execute("CREATE ROLE pg_read_server_files NOLOGIN")
        .expect("create user role with the PG name");
    r.engine
        .execute("GRANT pg_read_server_files TO analyst")
        .expect("grant membership");
    let analyst = connect_as(r.addr, "analyst").await;
    let err = analyst
        .simple_query(&format!("COPY trades FROM {}", lit(&src)))
        .await
        .expect_err("membership in a user-created pg_read_server_files must not grant");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    let rows = query(&analyst, "SELECT COUNT(*) FROM trades")
        .await
        .expect("count");
    assert_eq!(rows[0][0].as_deref(), Some("0"), "no rows may land");
    r.server.shutdown().await;
}

#[tokio::test]
async fn embedded_copy_statements_never_reach_server_files() {
    // Audit lock: the embedded engine has no COPY statement at all,
    // so there is no embedded path to a server file (the pg layer
    // owns --copy-dir). Both forms must fail and touch nothing.
    // (Passes on the base tree too — recorded honestly in the report.)
    let copy = tempfile::tempdir().expect("copy dir");
    let src = copy.path().join("in.csv");
    write(&src, b"2026-12-15 10:00:00\tX\t1\t1\t1\n");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let from_res = r.engine.execute(&format!("COPY trades FROM {}", lit(&src)));
    assert!(
        from_res.is_err(),
        "embedded COPY FROM must fail: {from_res:?}"
    );
    let dst = copy.path().join("emb-out.csv");
    let to_res = r.engine.execute(&format!("COPY trades TO {}", lit(&dst)));
    assert!(to_res.is_err(), "embedded COPY TO must fail: {to_res:?}");
    assert!(!dst.exists(), "embedded COPY TO created a file");
    let rows = query(&connect(r.addr).await, "SELECT COUNT(*) FROM trades")
        .await
        .expect("count");
    assert_eq!(rows[0][0].as_deref(), Some("0"), "no rows may land");
    r.server.shutdown().await;
}

#[tokio::test]
async fn sql_function_body_cannot_copy_to_a_server_file() {
    // Audit lock: SQL functions are SELECT expressions, not
    // statement bodies — a COPY inside one can neither be created
    // usefully nor executed into a file write. As analyst, invoking
    // such a function (if creation even succeeds) must error and
    // leave the copy dir untouched; using an ordinary function in
    // COPY (SELECT f()) TO '<file>' hits the same superuser gate.
    let copy = tempfile::tempdir().expect("copy dir");
    let dst = copy.path().join("fn-out.csv");
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    setup_copy_roles(&r.engine);
    let body = format!("COPY trades TO {}", lit(&dst));
    let created = r
        .engine
        .execute(&format!("CREATE FUNCTION sneaky() AS $$ {body} $$"));
    if created.is_ok() {
        let called = r.engine.execute("SELECT sneaky()");
        assert!(
            called.is_err(),
            "COPY-bodied function must not run: {called:?}"
        );
    }
    assert!(!dst.exists(), "function path created a server file");

    r.engine
        .execute("CREATE FUNCTION one() RETURNS LONG AS $$ SELECT 1 $$")
        .expect("create ordinary function");
    let analyst = connect_as(r.addr, "analyst").await;
    let err = analyst
        .simple_query(&format!(
            "COPY (SELECT one()) TO {} WITH (FORMAT csv)",
            lit(&dst)
        ))
        .await
        .expect_err("function COPY TO file must be refused for analyst");
    assert_eq!(db_code(&err), "42501", "{}", db_msg(&err));
    assert!(!dst.exists(), "function COPY TO created a server file");
    r.server.shutdown().await;
}

/// #631: a StartupMessage with no `user` (or an empty one) is
/// refused at startup with 28000 — absent identity never defaults
/// to the bootstrap superuser. Pre-fix (empty catalog, trust) the
/// no-user connection was accepted as `esuyo` superuser and could
/// COPY TO / BACKUP TO server paths. A *named* bootstrap login in
/// trust mode still authenticates (first message is not an error).
#[tokio::test]
async fn missing_or_empty_startup_user_is_refused_never_bootstrap() {
    let copy = tempfile::tempdir().expect("copy dir");
    // Deliberately NO roles created: empty catalog is the case the
    // pre-fix trust gate skipped entirely.
    let r = rig(Some(copy.path().to_path_buf()), 1 << 20).await;
    let mut cases = 0u32;

    cases += 1;
    let (tag, code) = raw_startup(r.addr, &[("database", "esuyo")])
        .await
        .expect("raw startup without user");
    assert_eq!(tag, b'E', "no-user startup must be refused, got tag {tag}");
    assert_eq!(code.as_deref(), Some("28000"), "code={code:?}");

    cases += 1;
    let (tag, code) = raw_startup(r.addr, &[("user", ""), ("database", "esuyo")])
        .await
        .expect("raw startup with empty user");
    assert_eq!(
        tag, b'E',
        "empty-user startup must be refused, got tag {tag}"
    );
    assert_eq!(code.as_deref(), Some("28000"), "code={code:?}");

    cases += 1;
    let (tag, code) = raw_startup(r.addr, &[("user", "esuyo"), ("database", "esuyo")])
        .await
        .expect("raw startup with named bootstrap user");
    assert_ne!(
        tag, b'E',
        "named bootstrap trust login must be accepted: {code:?}"
    );

    eprintln!("631 missing-identity cases examined: N={cases}");
    assert_eq!(cases, 3);
    r.server.shutdown().await;
}
