//! After DELETE, every query must answer as it would on a table that
//! never held the deleted rows. A reader that ignores tombstones, or a
//! fast path answering from counts or indexes, shows up here.

mod equivalence;

use std::path::Path;

use equivalence::check;
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

/// Open the engine the way the library or a server does. A server with a
/// data directory always has a manual-mode replication state and WAL, so
/// run the same equivalence checks through both openings; replay on each
/// reopen must preserve every delete.
fn open_engine(dir: &Path, wal: bool) -> Engine {
    if wal {
        let state = ReplState::new(
            dir.to_path_buf(),
            ReplConfig {
                node_id: "leader".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        Engine::open_with_options(
            dir,
            EngineOptions {
                replication: Some(state),
                ..Default::default()
            },
        )
        .expect("open (WAL)")
    } else {
        Engine::open(dir).expect("open (standalone)")
    }
}

const ROWS: usize = 240;

#[derive(Clone, Copy)]
struct Row {
    day: usize,
    minute: usize,
    sym: &'static str,
    a: Option<i64>,
    b: Option<i64>,
    c: Option<f64>,
}

fn row(i: usize) -> Row {
    Row {
        day: 11 + i / (ROWS / 2),
        minute: i % (ROWS / 2),
        sym: ["AAA", "BBB", "CCC"][i % 3],
        a: (!i.is_multiple_of(11)).then_some((i % 7) as i64 - 3),
        b: (!i.is_multiple_of(13)).then_some((i % 5) as i64 * 4),
        c: (!i.is_multiple_of(17)).then_some((i % 9) as f64 * 0.25 - 1.0),
    }
}

fn literal(r: &Row) -> String {
    let int = |v: Option<i64>| v.map_or("NULL".to_string(), |v| v.to_string());
    format!(
        "('2026-12-{:02} {:02}:{:02}:00', '{}', {}, {}, {})",
        r.day,
        9 + r.minute / 60,
        r.minute % 60,
        r.sym,
        int(r.a),
        int(r.b),
        r.c.map_or("NULL".to_string(), |v| format!("{v:.2}")),
    )
}

fn insert(engine: &Engine, table: &str, rows: &[Row]) {
    if rows.is_empty() {
        return;
    }
    let values: Vec<String> = rows.iter().map(literal).collect();
    engine
        .execute(&format!("INSERT INTO {table} VALUES {}", values.join(", ")))
        .expect("insert");
}

type Matches = fn(&Row) -> bool;

/// Each entry is a WHERE clause and the same test in Rust.
const DELETES: &[&[(&str, Matches)]] = &[
    &[(" WHERE a = 2", |r| r.a == Some(2))],
    &[(" WHERE sym = 'BBB'", |r| r.sym == "BBB")],
    &[(" WHERE a IS NULL OR c > 0.5", |r| {
        r.a.is_none() || r.c.is_some_and(|c| c > 0.5)
    })],
    // A whole day.
    &[(
        " WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-12 00:00:00'",
        |r| r.day == 11,
    )],
    // The newest rows of the newest day.
    &[(" WHERE ts >= '2026-12-12 10:00:00'", |r| {
        r.day == 12 && r.minute >= 60
    })],
    // Several deletes on top of each other.
    &[
        (" WHERE b = 8", |r| r.b == Some(8)),
        (" WHERE sym = 'AAA' AND a < 0", |r| {
            r.sym == "AAA" && r.a.is_some_and(|a| a < 0)
        }),
        (" WHERE ts < '2026-12-11 09:30:00'", |r| {
            r.day == 11 && r.minute < 30
        }),
    ],
    // Everything.
    &[("", |_| true)],
];

fn delete(engine: &Engine, table: &str, clause: &str, expected: usize) {
    let sql = format!("DELETE FROM {table}{clause}");
    match engine.execute(&sql) {
        Ok(QueryResult::Rows(_)) => panic!("{sql}: returned rows"),
        Ok(other) => {
            let text = format!("{other:?}");
            assert!(
                text.contains(&expected.to_string()),
                "{sql}: expected {expected} rows, got {text}"
            );
        }
        Err(e) => panic!("{sql}: {e}"),
    }
}

/// In-memory engine. A WAL-backed mem engine needs an explicit `wal_dir`
/// (the disk engine derives one from its root, the mem engine cannot).
fn open_mem_engine(dir: &Path, wal: bool) -> Engine {
    if wal {
        let state = ReplState::new(
            dir.to_path_buf(),
            ReplConfig {
                node_id: "leader".to_string(),
                initial_role: Some(Role::Leader),
                wal_dir: Some(dir.join("wal")),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Engine::in_memory_with_options(EngineOptions {
            replication: Some(state),
            ..Default::default()
        });
        engine.init_replication().expect("init replication");
        engine
    } else {
        Engine::in_memory()
    }
}

fn run(ty: (&str, &str, &str), cluster: &str, wal: bool) -> Vec<String> {
    run_with(ty, cluster, wal, open_engine, true, "")
}

/// `reopenable` is false for a standalone mem engine: it has no files, so
/// dropping it discards the data. WAL-backed mem engines replay into a
/// fresh engine just like disk ones.
fn run_with(
    ty: (&str, &str, &str),
    cluster: &str,
    wal: bool,
    open: fn(&Path, bool) -> Engine,
    reopenable: bool,
    backend: &str,
) -> Vec<String> {
    let mut failures = Vec::new();
    let (a, b, c) = ty;
    let transport = if wal { " wal" } else { "" };
    for (n, deletes) in DELETES.iter().enumerate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let stage = format!("{backend}{a}{cluster}{transport} delete set {n}");
        let engine = open(dir.path(), wal);
        for table in ["kept", "kept_r", "gone", "gone_r"] {
            engine
                .execute(&format!(
                    "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, a {a}, b {b}, c {c}){cluster}"
                ))
                .expect("create");
        }
        let all: Vec<Row> = (0..ROWS).map(row).collect();
        let right: Vec<Row> = (0..ROWS).step_by(6).map(row).collect();
        let survives = |r: &Row| !deletes.iter().any(|(_, matches)| matches(r));
        let keep = |rows: &[Row]| rows.iter().copied().filter(survives).collect::<Vec<_>>();
        insert(&engine, "gone", &all);
        insert(&engine, "gone_r", &right);
        insert(&engine, "kept", &keep(&all));
        insert(&engine, "kept_r", &keep(&right));

        for (table, rows) in [("gone", &all), ("gone_r", &right)] {
            let mut live = rows.clone();
            for (clause, matches) in deletes.iter() {
                let before = live.len();
                live.retain(|r| !matches(r));
                delete(&engine, table, clause, before - live.len());
            }
        }
        failures.extend(check(&engine, "kept", "gone", &stage));

        let engine = if reopenable {
            drop(engine);
            let reopened = open(dir.path(), wal);
            failures.extend(check(
                &reopened,
                "kept",
                "gone",
                &format!("{stage}, reopened"),
            ));
            reopened
        } else {
            engine
        };

        // Appends after a delete must be visible, including rows the
        // earlier predicate would have matched.
        let later: Vec<Row> = (0..30)
            .map(|i| Row {
                day: 13,
                minute: i,
                ..row(i)
            })
            .collect();
        insert(&engine, "gone", &later);
        insert(&engine, "kept", &later);
        failures.extend(check(
            &engine,
            "kept",
            "gone",
            &format!("{stage}, appended"),
        ));

        if !cluster.is_empty() {
            for table in ["kept", "kept_r", "gone", "gone_r"] {
                // A day with no rows has no partition to seal.
                let _ = engine.execute(&format!("SEAL TABLE {table} FOR DATE '2026-12-11'"));
                let _ = engine.execute(&format!("SEAL TABLE {table} FOR DATE '2026-12-12'"));
            }
            failures.extend(check(&engine, "kept", "gone", &format!("{stage}, sealed")));
            if reopenable {
                drop(engine);
                let engine = open(dir.path(), wal);
                failures.extend(check(
                    &engine,
                    "kept",
                    "gone",
                    &format!("{stage}, sealed and reopened"),
                ));
            }
        }
    }
    failures
}

fn report(failures: Vec<String>) {
    assert!(
        failures.is_empty(),
        "{} query shapes differ:\n{}",
        failures.len(),
        failures
            .iter()
            .take(25)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn deleted_rows_are_gone_from_every_query() {
    report(run(("BIGINT", "BIGINT", "DOUBLE PRECISION"), "", false));
}

#[test]
fn deleted_rows_are_gone_from_narrow_columns() {
    report(run(("SMALLINT", "INTEGER", "REAL"), "", false));
}

#[test]
fn deleted_rows_are_gone_from_clustered_tables() {
    report(run(
        ("BIGINT", "BIGINT", "DOUBLE PRECISION"),
        " CLUSTER BY (sym)",
        false,
    ));
}

// The same equivalence checks through a server-like WAL engine: every
// DELETE is logged and replayed on each reopen, so a reader that ignores
// tombstones after replay shows up here too.
#[test]
fn wal_deleted_rows_are_gone_from_every_query() {
    report(run(("BIGINT", "BIGINT", "DOUBLE PRECISION"), "", true));
}

#[test]
fn wal_deleted_rows_are_gone_from_narrow_columns() {
    report(run(("SMALLINT", "INTEGER", "REAL"), "", true));
}

#[test]
fn wal_deleted_rows_are_gone_from_clustered_tables() {
    report(run(
        ("BIGINT", "BIGINT", "DOUBLE PRECISION"),
        " CLUSTER BY (sym)",
        true,
    ));
}

// --- In-memory backend ----------------------------------------------------
// The same query battery must agree after a DELETE on a mem table, both
// standalone and through a WAL (the apply path filters columns on the
// leader and on replay).

fn run_mem(ty: (&str, &str, &str), cluster: &str, wal: bool) -> Vec<String> {
    run_with(ty, cluster, wal, open_mem_engine, wal, "mem ")
}

#[test]
fn mem_deleted_rows_are_gone_from_every_query() {
    report(run_mem(("BIGINT", "BIGINT", "DOUBLE PRECISION"), "", false));
}

#[test]
fn mem_deleted_rows_are_gone_from_narrow_columns() {
    report(run_mem(("SMALLINT", "INTEGER", "REAL"), "", false));
}

#[test]
fn mem_deleted_rows_are_gone_from_clustered_tables() {
    report(run_mem(
        ("BIGINT", "BIGINT", "DOUBLE PRECISION"),
        " CLUSTER BY (sym)",
        false,
    ));
}

#[test]
fn wal_mem_deleted_rows_are_gone_from_every_query() {
    report(run_mem(("BIGINT", "BIGINT", "DOUBLE PRECISION"), "", true));
}

#[test]
fn wal_mem_deleted_rows_are_gone_from_narrow_columns() {
    report(run_mem(("SMALLINT", "INTEGER", "REAL"), "", true));
}

#[test]
fn wal_mem_deleted_rows_are_gone_from_clustered_tables() {
    report(run_mem(
        ("BIGINT", "BIGINT", "DOUBLE PRECISION"),
        " CLUSTER BY (sym)",
        true,
    ));
}

// A table that never had a DELETE must run every query unchanged: the
// mem DELETE work adds fields/locks only on the mutation path, never on
// the read path. This is the regression guard for that speed promise.
#[test]
fn mem_queries_unchanged_without_any_delete() {
    let engine = Engine::in_memory();
    for table in ["kept", "kept_r", "gone", "gone_r"] {
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, a BIGINT, b BIGINT, c DOUBLE)"
            ))
            .expect("create");
    }
    let all: Vec<Row> = (0..ROWS).map(row).collect();
    let right: Vec<Row> = (0..ROWS).step_by(6).map(row).collect();
    insert(&engine, "gone", &all);
    insert(&engine, "gone_r", &right);
    insert(&engine, "kept", &all);
    insert(&engine, "kept_r", &right);
    report(check(&engine, "kept", "gone", "mem, never deleted"));
}

// --- Concurrency (design §16) ---------------------------------------------
// The pause hook is compiled with `fault-inject` (enabled by --all-features).

// The pause hook is a process-global one-shot keyed by table name, so
// tests that use it must not run concurrently. A plain mutex state +
// condvar (not an owned MutexGuard) keeps the serialization safe to hold
// across `.await` in the async COPY test, while blocking waiters instead
// of busy-spinning or panicking after a fixed timeout when the suite is
// heavily loaded.
#[cfg(feature = "fault-inject")]
static PAUSE_BUSY: std::sync::Mutex<bool> = std::sync::Mutex::new(false);

#[cfg(feature = "fault-inject")]
static PAUSE_FREE: std::sync::Condvar = std::sync::Condvar::new();

#[cfg(feature = "fault-inject")]
struct PauseSerialGuard;

#[cfg(feature = "fault-inject")]
impl PauseSerialGuard {
    fn acquire() -> Self {
        let mut busy = PAUSE_BUSY.lock().unwrap_or_else(|e| e.into_inner());
        while *busy {
            busy = PAUSE_FREE.wait(busy).unwrap_or_else(|e| e.into_inner());
        }
        *busy = true;
        PauseSerialGuard
    }
}

#[cfg(feature = "fault-inject")]
impl Drop for PauseSerialGuard {
    fn drop(&mut self) {
        let mut busy = PAUSE_BUSY.lock().unwrap_or_else(|e| e.into_inner());
        *busy = false;
        PAUSE_FREE.notify_one();
    }
}

#[cfg(feature = "fault-inject")]
struct PauseGuard;

#[cfg(feature = "fault-inject")]
impl Drop for PauseGuard {
    fn drop(&mut self) {
        esuyo_tsdb::release_delete_pause();
    }
}

#[cfg(feature = "fault-inject")]
fn wait_for_pause() -> PauseGuard {
    use esuyo_tsdb::delete_pause_reached;
    // The serial guard above already blocks (no busy-spin, no fixed
    // deadline) while a sibling pause test holds the hook. The only
    // remaining fixed deadline was this wait for the DELETE thread to
    // reach its snapshot pause: under full-suite load (20+ runnable
    // threads on 4 cores) a spawned thread can be starved past 30 s,
    // failing `mem_insert_during_scan_survives` spuriously even
    // though nothing is wrong. 120 s keeps the wait bounded and loud
    // without racing the scheduler; the assertions are unchanged.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached its pause point"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    PauseGuard
}

#[cfg(feature = "fault-inject")]
fn count(engine: &Engine) -> i64 {
    match engine.execute("SELECT count(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

#[cfg(feature = "fault-inject")]
#[test]
fn mem_reader_sees_all_or_none_of_a_delete() {
    use esuyo_tsdb::{arm_delete_pause_for, release_delete_pause};
    use std::sync::Arc;

    let _g = PauseSerialGuard::acquire();
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a BIGINT, b BIGINT, c DOUBLE)")
        .expect("create");
    let rows: Vec<Row> = (0..120).map(row).collect();
    insert(&engine, "t", &rows);
    assert_eq!(count(&engine), 120);

    // While the scan is paused (snapshot taken, nothing published) every
    // query must see the whole pre-delete table — never a prefix.
    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let del = std::thread::spawn(move || eng.execute("DELETE FROM t"));
    let _pause = wait_for_pause();
    assert_eq!(count(&engine), 120, "reader saw a partial DELETE");
    release_delete_pause();
    let result = del.join().expect("delete thread").expect("delete");
    match result {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 120);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(count(&engine), 0);
}

#[cfg(feature = "fault-inject")]
#[test]
fn mem_insert_during_scan_survives() {
    use esuyo_tsdb::{arm_delete_pause_for, release_delete_pause};
    use std::sync::Arc;

    let _g = PauseSerialGuard::acquire();
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a BIGINT, b BIGINT, c DOUBLE)")
        .expect("create");
    let rows: Vec<Row> = (0..40).map(row).collect();
    insert(&engine, "t", &rows);

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let del = std::thread::spawn(move || eng.execute("DELETE FROM t"));
    let _pause = wait_for_pause();
    // Rows appended after the snapshot match the predicate but must live.
    let later: Vec<Row> = (0..3)
        .map(|i| Row {
            day: 20,
            minute: i,
            ..row(i)
        })
        .collect();
    insert(&engine, "t", &later);
    release_delete_pause();
    let result = del.join().expect("delete thread").expect("delete");
    assert!(
        format!("{result:?}").contains("40"),
        "DELETE counted rows inserted during its scan: {result:?}"
    );
    assert_eq!(count(&engine), 3);
}

#[cfg(feature = "fault-inject")]
#[test]
fn mem_seal_during_scan_is_retryable() {
    use esuyo_tsdb::{arm_delete_pause_for, release_delete_pause};
    use std::sync::Arc;

    let _g = PauseSerialGuard::acquire();
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a BIGINT, b BIGINT, c DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    let rows: Vec<Row> = (0..40).map(row).collect();
    insert(&engine, "t", &rows);

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let del = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE a = 2"));
    let _pause = wait_for_pause();
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal during scan");
    release_delete_pause();
    let result = del.join().expect("delete thread");
    assert!(
        result.is_err(),
        "seal during DELETE must discard with 40001, got {result:?}"
    );
    // A retry after the seal succeeds and reports the same row count.
    match engine.execute("DELETE FROM t WHERE a = 2").expect("retry") {
        QueryResult::Command { rows_affected, .. } => assert!(rows_affected > 0),
        other => panic!("unexpected {other:?}"),
    }
}

#[cfg(feature = "fault-inject")]
#[test]
fn mem_alter_during_scan_is_retryable() {
    use esuyo_tsdb::{arm_delete_pause_for, release_delete_pause};
    use std::sync::Arc;

    let _g = PauseSerialGuard::acquire();
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a BIGINT, b BIGINT, c DOUBLE)")
        .expect("create");
    let rows: Vec<Row> = (0..40).map(row).collect();
    insert(&engine, "t", &rows);

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let del = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE a = 2"));
    let _pause = wait_for_pause();
    engine
        .execute("ALTER TABLE t ADD COLUMN d BIGINT")
        .expect("alter during scan");
    release_delete_pause();
    let result = del.join().expect("delete thread");
    assert!(
        result.is_err(),
        "ALTER during DELETE must discard with 40001, got {result:?}"
    );
    // The retried statement sees the new schema and still deletes.
    match engine.execute("DELETE FROM t WHERE a = 2").expect("retry") {
        QueryResult::Command { rows_affected, .. } => assert!(rows_affected > 0),
        other => panic!("unexpected {other:?}"),
    }
}

// COPY lands through pgwire; rows arrive beyond the DELETE snapshot and
// survive, exactly like INSERTs (design §11/§16).
#[cfg(all(feature = "server", feature = "fault-inject"))]
#[tokio::test(flavor = "multi_thread")]
async fn mem_copy_during_scan_survives() {
    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
    use esuyo_tsdb::{arm_delete_pause_for, release_delete_pause};
    use futures::SinkExt;
    use std::sync::Arc;

    let _g = PauseSerialGuard::acquire();
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{}', {})",
                if i < 4 { "A" } else { "B" },
                i as f64
            ))
            .expect("insert");
    }

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let del = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE sym = 'A'"));
    let _pause = wait_for_pause();

    let server = pg_start(
        Arc::clone(&engine),
        PgConfig {
            result_memory_limit_bytes: 0,
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".into(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: None,
            copy_chunk_rows: 2,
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
        .copy_in::<_, bytes::Bytes>("COPY t FROM STDIN")
        .await
        .expect("copy");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(
        b"2026-12-11 12:00:00\tA\t1\n2026-12-11 12:00:01\tA\t2\n2026-12-11 12:00:02\tA\t3\n",
    ))
    .await
    .expect("send");
    sink.finish().await.expect("finish");
    drop(client);
    let _ = connection.await;
    server.shutdown().await;

    release_delete_pause();
    let result = del.join().expect("delete thread").expect("delete");
    assert!(
        format!("{result:?}").contains('4'),
        "DELETE counted COPY rows: {result:?}"
    );
    // Four pre-snapshot 'A' rows gone; three COPY rows survive.
    assert_eq!(count_sync(&engine), 8 - 4 + 3);
}

#[cfg(feature = "server")]
fn count_sync(engine: &Engine) -> i64 {
    match engine.execute("SELECT count(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}
