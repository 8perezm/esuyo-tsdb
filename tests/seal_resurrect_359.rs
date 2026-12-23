//! Issue #359: a deleted row resurrects after SEAL when the
//! partition was auto-sealed by an earlier append (epoch-1 sealed
//! body), an ALTER ADD COLUMN flipped the generation without
//! rewriting `.layout` (stale body CRC), a multi-date COPY appended
//! the now-deleted row as a tail past that body, and the explicit
//! SEAL's background job mistook the stale descriptor for a torn
//! publish, completing the layout and GC-ing the live tombstone.
//!
//! The minimal shape, the five hunt controls, deletes on both
//! COPY dates, UPDATE-instead-of-DELETE (the `.updated` twin),
//! two ALTERs, deletes in an explicit transaction, then SEAL +
//! COMPRESS + MOVE PARTITION warm/cold, restart-exact and
//! verify-data clean.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG, tag TEXT) CLUSTER BY (sym)";
const D1: &str = "2026-03-06";
const D2: &str = "2026-03-08";
const D1_DIR: &str = "2026.03.06";

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn rids(engine: &Engine) -> Vec<i64> {
    text_rows(engine, "SELECT rid FROM t ORDER BY rid")
        .iter()
        .map(|r| {
            r[0].clone()
                .expect("rid non-null")
                .parse::<i64>()
                .expect("rid numeric")
        })
        .collect()
}

fn open_wal(root: &Path) -> (Engine, Arc<ReplState>) {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open wal engine");
    (engine, state)
}

fn open_wal_tiered(root: &Path, warm: &Path, cold: &Path) -> (Engine, Arc<ReplState>) {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            tiers: vec![
                ("warm".to_string(), warm.to_path_buf()),
                ("cold".to_string(), cold.to_path_buf()),
            ],
            ..Default::default()
        },
    )
    .expect("open tiered wal engine");
    (engine, state)
}

/// COPY over the wire (segment landing), as in `restart_standalone`.
async fn copy(engine: &Arc<Engine>, state: &Arc<ReplState>, data: &str) {
    let server = pg_start(
        Arc::clone(engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(state)),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY t (ts,sym,px,qty,rid,tag) FROM STDIN")
        .await
        .expect("copy");
    tokio::pin!(sink);
    futures::SinkExt::send(&mut sink, bytes::Bytes::copy_from_slice(data.as_bytes()))
        .await
        .expect("send");
    sink.finish().await.expect("finish");
    drop(client);
    let _ = connection.await;
    server.shutdown().await;
}

fn wait_auto_sealed(root: &Path) {
    // Precondition of the #359 shape: appending the newer date
    // auto-seals D1 in the background, publishing an epoch-1
    // `.layout` over its 1-row body. Without it the test would
    // exercise a control shape and pass vacuously.
    let layout = root.join(D1_DIR).join("t").join(".layout");
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if layout.is_file() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "auto-seal precondition never published {} -- shape not exercised",
        layout.display()
    );
}

fn seal_d1(engine: &Engine) {
    ok(engine, &format!("SEAL TABLE t FOR DATE '{D1}'"));
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_after_alter_copy_delete_does_not_resurrect() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open_wal(&root);
    let engine = Arc::new(engine);
    ok(&engine, CREATE);
    ok(
        &engine,
        &format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a'),('{D1} 10:00:00','S1',5.0,5,5,'b')"
        ),
    );
    wait_auto_sealed(&root);
    ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    copy(
        &engine,
        &state,
        &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\tt11\n"),
    )
    .await;
    assert_eq!(rids(&engine), vec![1, 5, 10, 11], "pre-delete visible set");
    ok(&engine, "DELETE FROM t WHERE rid = 10");
    assert_eq!(
        rids(&engine),
        vec![1, 5, 11],
        "delete must hide rid 10 before SEAL"
    );
    seal_d1(&engine);
    assert_eq!(
        rids(&engine),
        vec![1, 5, 11],
        "SEAL must not resurrect the deleted COPY row (#359)"
    );

    // Restart exact + verify-data clean on the sealed tree.
    drop(engine);
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    let bad: Vec<String> = reports
        .iter()
        .filter(|(_, r)| !r.is_clean())
        .map(|(p, r)| format!("{}: {:?} {:?}", p.display(), r.meta_issues, r.meta_warns))
        .collect();
    assert!(
        bad.is_empty(),
        "verify-data must be clean after seal: {bad:?}"
    );
    let (engine, _state) = open_wal(&root);
    assert_eq!(
        rids(&engine),
        vec![1, 5, 11],
        "restart must serve the sealed set exactly"
    );
    eprintln!("seal_resurrect_359 minimal examined: N=4 rows pre-delete, 3 post-restart");
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_resurrect_controls() {
    // Control b: no pre-ALTER row on the sealed date.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        let engine = Arc::new(engine);
        ok(&engine, CREATE);
        ok(
            &engine,
            &format!(
                "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a')"
            ),
        );
        ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
        copy(
            &engine,
            &state,
            &format!(
                "{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\tt11\n"
            ),
        )
        .await;
        ok(&engine, "DELETE FROM t WHERE rid = 10");
        assert_eq!(rids(&engine), vec![1, 11]);
        seal_d1(&engine);
        assert_eq!(rids(&engine), vec![1, 11], "control b (no pre-ALTER row)");
    }
    // Control c: post-ALTER row by INSERT instead of COPY.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, _state) = open_wal(&root);
        ok(&engine, CREATE);
        ok(
            &engine,
            &format!(
                "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D1} 10:00:00','S1',5.0,5,5,'b')"
            ),
        );
        ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
        ok(
            &engine,
            &format!(
                "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D1} 11:00:00','S1',10.0,10,10,'c')"
            ),
        );
        ok(&engine, "DELETE FROM t WHERE rid = 10");
        assert_eq!(rids(&engine), vec![5]);
        seal_d1(&engine);
        assert_eq!(rids(&engine), vec![5], "control c (INSERT not COPY)");
    }
    // Control d: ALTER after the COPY.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        let engine = Arc::new(engine);
        ok(&engine, CREATE);
        ok(
            &engine,
            &format!(
                "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D1} 10:00:00','S1',5.0,5,5,'b')"
            ),
        );
        copy(
            &engine,
            &state,
            &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n"),
        )
        .await;
        ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
        ok(&engine, "DELETE FROM t WHERE rid = 10");
        assert_eq!(rids(&engine), vec![5]);
        seal_d1(&engine);
        assert_eq!(rids(&engine), vec![5], "control d (ALTER after COPY)");
    }
    // Control e: VACUUM instead of SEAL.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        let engine = Arc::new(engine);
        ok(&engine, CREATE);
        ok(
            &engine,
            &format!(
                "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a'),('{D1} 10:00:00','S1',5.0,5,5,'b')"
            ),
        );
        wait_auto_sealed(&root);
        ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
        copy(
            &engine,
            &state,
            &format!(
                "{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\tt11\n"
            ),
        )
        .await;
        ok(&engine, "DELETE FROM t WHERE rid = 10");
        assert_eq!(rids(&engine), vec![1, 5, 11]);
        ok(&engine, &format!("VACUUM TABLE t FOR DATE '{D1}'"));
        assert_eq!(rids(&engine), vec![1, 5, 11], "control e (VACUUM)");
    }
    // Control f: delete the pre-ALTER (sealed body) row instead.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        let engine = Arc::new(engine);
        ok(&engine, CREATE);
        ok(
            &engine,
            &format!(
                "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D1} 10:00:00','S1',5.0,5,5,'b')"
            ),
        );
        ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
        copy(
            &engine,
            &state,
            &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n"),
        )
        .await;
        ok(&engine, "DELETE FROM t WHERE rid = 5");
        assert_eq!(rids(&engine), vec![10]);
        seal_d1(&engine);
        assert_eq!(rids(&engine), vec![10], "control f (delete pre-ALTER row)");
    }
    eprintln!("seal_resurrect_359 controls examined: N=5");
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_multi_date_copy_deletes_on_both_dates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open_wal(&root);
    let engine = Arc::new(engine);
    ok(&engine, CREATE);
    ok(
        &engine,
        &format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a'),('{D1} 10:00:00','S1',5.0,5,5,'b')"
        ),
    );
    wait_auto_sealed(&root);
    ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    copy(
        &engine,
        &state,
        &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\tt11\n"),
    )
    .await;
    ok(&engine, "DELETE FROM t WHERE rid = 10");
    ok(&engine, "DELETE FROM t WHERE rid = 11");
    assert_eq!(rids(&engine), vec![1, 5]);
    seal_d1(&engine);
    ok(&engine, &format!("SEAL TABLE t FOR DATE '{D2}'"));
    assert_eq!(rids(&engine), vec![1, 5], "neither COPY row may resurrect");
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_update_instead_of_delete_keeps_patch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open_wal(&root);
    let engine = Arc::new(engine);
    ok(&engine, CREATE);
    ok(
        &engine,
        &format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a'),('{D1} 10:00:00','S1',5.0,5,5,'b')"
        ),
    );
    wait_auto_sealed(&root);
    ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    copy(
        &engine,
        &state,
        &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\tt11\n"),
    )
    .await;
    ok(&engine, "UPDATE t SET px = 999.0 WHERE rid = 10");
    let px10 = |e: &Engine| {
        text_rows(e, "SELECT px FROM t WHERE rid = 10 ORDER BY rid")[0][0]
            .clone()
            .expect("px")
    };
    assert_eq!(px10(&engine), "999", "update visible before SEAL");
    seal_d1(&engine);
    assert_eq!(
        px10(&engine),
        "999",
        "SEAL must bake the UPDATE overlay, not GC it (#359 twin)"
    );
    assert_eq!(rids(&engine), vec![1, 5, 10, 11]);
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_after_two_alters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open_wal(&root);
    let engine = Arc::new(engine);
    ok(&engine, CREATE);
    ok(
        &engine,
        &format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a'),('{D1} 10:00:00','S1',5.0,5,5,'b')"
        ),
    );
    wait_auto_sealed(&root);
    ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    ok(&engine, "ALTER TABLE t ADD COLUMN auxcol2 LONG DEFAULT 3");
    copy(
        &engine,
        &state,
        &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\t11\n"),
    )
    .await;
    ok(&engine, "DELETE FROM t WHERE rid = 10");
    assert_eq!(rids(&engine), vec![1, 5, 11]);
    seal_d1(&engine);
    assert_eq!(rids(&engine), vec![1, 5, 11], "two ALTERs: no resurrection");
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_after_explicit_tx_delete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open_wal(&root);
    let engine = Arc::new(engine);
    ok(&engine, CREATE);
    ok(
        &engine,
        &format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a'),('{D1} 10:00:00','S1',5.0,5,5,'b')"
        ),
    );
    wait_auto_sealed(&root);
    ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    copy(
        &engine,
        &state,
        &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\tt11\n"),
    )
    .await;
    // Delete inside an explicit transaction over pgwire, then seal.
    let server = pg_start(
        Arc::clone(&engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(&state)),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    for sql in ["BEGIN", "DELETE FROM t WHERE rid = 10", "COMMIT"] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(client);
    let _ = connection.await;
    server.shutdown().await;
    assert_eq!(
        rids(&engine),
        vec![1, 5, 11],
        "tx delete visible before SEAL"
    );
    seal_d1(&engine);
    assert_eq!(
        rids(&engine),
        vec![1, 5, 11],
        "tx-deleted row must stay deleted"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_compress_move_warm_cold_after_delete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("hot");
    let warm = dir.path().join("warm");
    let cold = dir.path().join("cold");
    std::fs::create_dir_all(&warm).expect("warm root");
    std::fs::create_dir_all(&cold).expect("cold root");
    let (engine, state) = open_wal_tiered(&root, &warm, &cold);
    let engine = Arc::new(engine);
    ok(&engine, CREATE);
    ok(
        &engine,
        &format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('{D2} 10:00:00','S1',1.0,1,1,'a'),('{D1} 10:00:00','S1',5.0,5,5,'b')"
        ),
    );
    wait_auto_sealed(&root);
    ok(&engine, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    copy(
        &engine,
        &state,
        &format!("{D1} 10:00:00\tS2\t10.0\t10\t10\tt10\n{D2} 10:00:00\tS3\t11.0\t11\t11\tt11\n"),
    )
    .await;
    ok(&engine, "DELETE FROM t WHERE rid = 10");
    assert_eq!(rids(&engine), vec![1, 5, 11]);
    seal_d1(&engine);
    assert_eq!(rids(&engine), vec![1, 5, 11], "after SEAL");
    ok(&engine, &format!("COMPRESS TABLE t FOR DATE '{D1}'"));
    assert_eq!(rids(&engine), vec![1, 5, 11], "after COMPRESS");
    ok(&engine, &format!("MOVE PARTITION '{D1}' TO TIER warm"));
    assert_eq!(rids(&engine), vec![1, 5, 11], "after MOVE warm");
    ok(&engine, &format!("MOVE PARTITION '{D1}' TO TIER cold"));
    assert_eq!(rids(&engine), vec![1, 5, 11], "after MOVE cold");
    eprintln!("seal_resurrect_359 tiered examined: N=3 rows through seal/compress/moves");
}
