//! Task N4b (design the numeric-types design notes §10.6, decision D8): `nextval`,
//! `currval`, `setval` in SELECT and INSERT, per-session currval, and the
//! durability guarantees across failures, restarts and replica promotion.
//!
//! Engine-level SQLSTATE witnesses are checked via the typed `Error`
//! variants; the pgwire mapping is checked in `src/pg/mod.rs` unit tests.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::repl::net::{start_node, NodeConfig};
use esuyo_tsdb::repl::state::{ReplMode, Role};
use esuyo_tsdb::{
    AckMode, Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplState, Value,
};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn one_i64(engine: &Engine, sql: &str) -> i64 {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            Value::Long(v) => *v,
            other => panic!("{sql:?} did not return a long: {other:?}"),
        },
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, id SERIAL, big BIGSERIAL)";

// --- happy path ---------------------------------------------------------

#[test]
fn nextval_currval_setval_semantics() {
    both_backends(|engine| {
        ok(engine, CREATE);
        // pg_get_serial_sequence names are accepted verbatim.
        assert_eq!(
            text_rows(engine, "SELECT pg_get_serial_sequence('t', 'id')"),
            vec![vec![Some("t_id_seq".into())]]
        );
        assert_eq!(one_i64(engine, "SELECT nextval('t_id_seq')"), 1);
        assert_eq!(one_i64(engine, "SELECT currval('t_id_seq')"), 1);
        assert_eq!(one_i64(engine, "SELECT nextval('t_id_seq')"), 2);
        assert_eq!(one_i64(engine, "SELECT currval('t_id_seq')"), 2);

        // currval is undefined until this session calls nextval on THAT
        // sequence (SQLSTATE 55000 at the pgwire layer).
        match engine.execute("SELECT currval('t_big_seq')") {
            Err(Error::SeqUndefined(_)) => {}
            other => panic!("expected currval undefined, got {other:?}"),
        }

        // setval default is is_called = true: next nextval is value + 1.
        assert_eq!(one_i64(engine, "SELECT setval('t_id_seq', 10)"), 10);
        assert_eq!(
            one_i64(engine, "SELECT currval('t_id_seq')"),
            2,
            "setval must not change currval"
        );
        assert_eq!(one_i64(engine, "SELECT nextval('t_id_seq')"), 11);

        // is_called = false: the value itself is handed out next.
        assert_eq!(one_i64(engine, "SELECT setval('t_id_seq', 20, false)"), 20);
        assert_eq!(one_i64(engine, "SELECT nextval('t_id_seq')"), 20);
        assert_eq!(one_i64(engine, "SELECT nextval('t_id_seq')"), 21);
        assert_eq!(one_i64(engine, "SELECT currval('t_id_seq')"), 21);

        // The catalog's `sequence_<id>` spelling resolves too.
        let seq = engine.sequence_id_for("t", "id").expect("serial id");
        assert_eq!(
            one_i64(engine, &format!("SELECT nextval('sequence_{seq}')")),
            22
        );
    });
}

/// `INSERT ... RETURNING` must project the *materialised* row, including
/// values supplied by defaults. Previously a serial column left out of the
/// target list was captured from the caller's input as NULL even though the
/// stored row carried the allocated id, so clients using
/// `RETURNING id` saw NULL (and could not track the generated key).
#[test]
fn insert_returning_reports_materialised_defaults() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE r (ts TIMESTAMP, id SERIAL, tag SYMBOL)",
        );
        assert_eq!(
            text_rows(
                engine,
                "INSERT INTO r (ts, tag) VALUES ('2026-12-11 10:00:00', 'A') RETURNING id, tag"
            ),
            vec![vec![Some("1".into()), Some("A".into())]]
        );
        let star = text_rows(
            engine,
            "INSERT INTO r (ts, tag) VALUES ('2026-12-11 10:01:00', 'B') RETURNING *",
        );
        assert_eq!(
            star[0][1],
            Some("2".into()),
            "second serial value must be 2"
        );
        assert_eq!(
            text_rows(engine, "SELECT id FROM r ORDER BY ts"),
            vec![vec![Some("1".into())], vec![Some("2".into())]],
            "RETURNING values must match the stored rows"
        );
        // A plain constant default is projected too. Defaults are declared
        // via ALTER TABLE in this dialect (CREATE TABLE has no column
        // options).
        ok(engine, "CREATE TABLE d (ts TIMESTAMP)");
        ok(engine, "ALTER TABLE d ADD COLUMN n LONG DEFAULT 7");
        assert_eq!(
            text_rows(
                engine,
                "INSERT INTO d (ts) VALUES ('2026-12-11 10:00:00') RETURNING n"
            ),
            vec![vec![Some("7".into())]]
        );
    });
}

#[test]
fn sequence_functions_in_insert_values_and_column_lists() {
    both_backends(|engine| {
        ok(engine, CREATE);
        // Explicit nextval in a VALUES row and in an expression.
        ok(
            engine,
            "INSERT INTO t (ts, id) VALUES ('2026-12-11 10:00:00', nextval('t_id_seq'))",
        );
        ok(engine, "INSERT INTO t (ts, id, big) VALUES ('2026-12-11 10:01:00', nextval('t_id_seq') + 1, nextval('t_big_seq'))");
        // INSERT ... SELECT projection.
        ok(
            engine,
            "INSERT INTO t (ts, id) SELECT '2026-12-11 10:02:00', nextval('t_id_seq')",
        );
        // Each sequence has its own id; both explicit nextvals and the
        // serial defaults draw from their own leader block (§10.3).
        assert_eq!(
            text_rows(engine, "SELECT id, big FROM t ORDER BY ts"),
            vec![
                vec![some("1"), some("1")],
                vec![some("3"), some("2")],
                vec![some("3"), some("3")],
            ]
        );
        assert_eq!(one_i64(engine, "SELECT currval('t_id_seq')"), 3);
        assert_eq!(one_i64(engine, "SELECT currval('t_big_seq')"), 3);

        // An omitted serial column draws the next value from that same
        // sequence; currval reflects it (design §10.6).
        ok(engine, "INSERT INTO t (ts) VALUES ('2026-12-11 10:03:00')");
        assert_eq!(
            text_rows(engine, "SELECT id FROM t ORDER BY ts"),
            vec![
                vec![some("1")],
                vec![some("3")],
                vec![some("3")],
                vec![some("4")],
            ]
        );
        assert_eq!(one_i64(engine, "SELECT currval('t_id_seq')"), 4);
    });
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

#[test]
fn sequence_argument_and_range_errors() {
    let engine = Engine::in_memory();
    ok(&engine, CREATE);
    match engine.execute("SELECT nextval('missing_seq')") {
        Err(Error::TableNotFound(name)) => assert!(name.contains("missing_seq"), "{name}"),
        other => panic!("expected missing sequence error, got {other:?}"),
    }
    match engine.execute("SELECT setval('t_id_seq', 0)") {
        Err(Error::Overflow(msg)) => assert!(msg.contains("setval"), "{msg}"),
        other => panic!("expected setval range error, got {other:?}"),
    }
    match engine.execute("SELECT nextval(42)") {
        Err(Error::TypeError(_)) => {}
        other => panic!("expected type error, got {other:?}"),
    }
    // setval on a smallserial cannot exceed the type maximum.
    ok(&engine, "CREATE TABLE s (ts TIMESTAMP, id SMALLSERIAL)");
    match engine.execute("SELECT setval('s_id_seq', 40000)") {
        Err(Error::Overflow(_)) => {}
        other => panic!("expected smallserial range error, got {other:?}"),
    }
}

/// Sequences stay refused in Raft mode (design §10.4 / review issue 1):
/// `nextval` is rejected as a write before it can allocate (0A000 at the
/// pgwire layer), just like serial columns.
#[test]
fn sequence_functions_refused_in_raft_mode() {
    let dir = tempfile::tempdir().expect("dir");
    let rcfg = ReplConfig {
        node_id: "raft".to_string(),
        mode: ReplMode::Raft,
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("raft repl state");
    let engine = Engine::open_with_options(
        dir.path(),
        EngineOptions {
            replication: Some(state),
            ..EngineOptions::default()
        },
    )
    .expect("raft engine");
    assert!(engine.is_raft_mode());
    for sql in ["SELECT nextval('anything')", "SELECT setval('anything', 5)"] {
        match engine.execute(sql) {
            Err(Error::Unsupported(msg)) => assert!(msg.contains("Raft"), "{msg}"),
            other => panic!("Raft mode must refuse {sql:?}, got {other:?}"),
        }
    }
}

// --- per-session currval -------------------------------------------------

#[test]
fn currval_is_isolated_across_many_concurrent_sessions() {
    let engine = Arc::new(Engine::in_memory());
    ok(&engine, CREATE);
    const SESSIONS: u64 = 64;
    let mut handles = Vec::new();
    for session in 1..=SESSIONS {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            let before = engine.execute_in_session("SELECT currval('t_id_seq')", session);
            assert!(matches!(before, Err(Error::SeqUndefined(_))));
            let got = match engine.execute_in_session("SELECT nextval('t_id_seq')", session) {
                Ok(QueryResult::Rows(rs)) => match &rs.rows()[0][0] {
                    Value::Long(v) => *v,
                    other => panic!("not a long: {other:?}"),
                },
                other => panic!("nextval failed: {other:?}"),
            };
            let curr = match engine.execute_in_session("SELECT currval('t_id_seq')", session) {
                Ok(QueryResult::Rows(rs)) => match &rs.rows()[0][0] {
                    Value::Long(v) => *v,
                    other => panic!("not a long: {other:?}"),
                },
                other => panic!("currval failed: {other:?}"),
            };
            (session, got, curr)
        }));
    }
    let mut values = Vec::new();
    for h in handles {
        let (session, got, curr) = h.join().expect("session thread");
        assert_eq!(
            got, curr,
            "session {session} read another session's currval"
        );
        values.push(got);
    }
    values.sort_unstable();
    values.dedup();
    assert_eq!(
        values.len(),
        SESSIONS as usize,
        "nextval handed out duplicates"
    );
}

// --- failure / restart durability ---------------------------------------

#[test]
fn failed_statement_never_reuses_a_handed_out_value() {
    fn open_wal(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: "leader".to_string(),
            initial_role: Some(Role::Leader),
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(Role::Leader);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        (
            Arc::new(Engine::open_with_options(root, opts).expect("engine")),
            state,
        )
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open_wal(dir.path());
    ok(&engine, CREATE);

    let first = one_i64(&engine, "SELECT nextval('t_id_seq')");
    // The sequence call is evaluated and its block persisted; the statement
    // then fails during execution. The handed-out value must be lost, never
    // reused (design §10.5: gaps are expected).
    assert!(engine.execute("SELECT nextval('t_id_seq'), 1 / 0").is_err());
    let after_failure = one_i64(&engine, "SELECT nextval('t_id_seq')");
    assert_ne!(after_failure, first, "failed statement reused its value");
    assert_ne!(one_i64(&engine, "SELECT nextval('t_id_seq')"), first);

    // A WAL fsync fault at commit must not resurrect the block from `.seq`:
    // after a restart the sequence resumes strictly above the high-water.
    let wal = Arc::clone(&state);
    if let Some(log) = wal.wal() {
        log.set_fault_fsync(true);
        let faulted = engine.execute("SELECT nextval('t_id_seq')");
        log.set_fault_fsync(false);
        // Either the commit surfaced the fault or it landed; either way
        // the value handed out locally was durably burned.
        drop(faulted);
    }
    let seen = [first, after_failure];
    drop(state);
    drop(engine);

    let (engine2, _state2) = open_wal(dir.path());
    let after_restart = one_i64(&engine2, "SELECT nextval('t_id_seq')");
    assert!(
        after_restart > *seen.iter().max().unwrap(),
        "restart reused value {after_restart}"
    );
}

// --- manual follower + promotion ----------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn setval_and_nextval_replicate_in_log_order_to_manual_follower() {
    fn node(root: &Path, role: Role, id: &str) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: id.to_string(),
            initial_role: Some(role),
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        (
            Arc::new(Engine::open_with_options(root, opts).expect("engine")),
            state,
        )
    }

    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let secret = b"n4b-follower-secret".to_vec();
    let (leader, lstate) = node(ldir.path(), Role::Leader, "leader");
    let (follower, rstate) = node(rdir.path(), Role::Replica, "follower");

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
    let laddr = lnode.repl_addr().expect("leader addr").to_string();
    rstate
        .set_leader_addr(Some(laddr.clone()))
        .expect("leader addr");
    let rnode = start_node(
        Arc::clone(&follower),
        Arc::clone(&rstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("follower node");

    ok(&leader, CREATE);
    // A setval that lowers the high-water, then a nextval: log order must
    // decide, not the max-set alloc rule (design §10.6).
    assert_eq!(one_i64(&leader, "SELECT setval('t_id_seq', 50, true)"), 50);
    assert_eq!(one_i64(&leader, "SELECT nextval('t_id_seq')"), 51);

    let seq = leader.sequence_id_for("t", "id").expect("serial id");
    let target = lstate.applied_seq();
    let deadline = Instant::now() + Duration::from_secs(15);
    while rstate.applied_seq() < target {
        assert!(
            Instant::now() < deadline,
            "follower did not catch up to {target}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // The follower's durable `.seq` reflects the replayed setval + alloc.
    let seq_text = std::fs::read_to_string(rdir.path().join(".seq")).expect("follower .seq");
    let high_water: i64 = seq_text
        .lines()
        .find_map(|line| {
            let (id, hi) = line.split_once('\t')?;
            (id.parse::<u64>().ok()? == seq)
                .then(|| hi.parse::<i64>().ok())
                .flatten()
        })
        .expect("replayed sequence high-water");
    assert!(
        high_water >= 52,
        "setval was not replayed: .seq = {seq_text:?}"
    );

    rnode.shutdown();
    lnode.shutdown();
    // #617: release the writer claim before reopening this root as
    // the promoted leader (detached net tasks may still hold
    // Arc<Engine> clones).
    follower.abandon_replication();
    drop(follower);
    drop(rstate);
    drop(leader);
    drop(lstate);

    // Promote the follower by opening the same tree as a leader: it must
    // continue above 51, never reissue a value the leader handed out.
    let rcfg = ReplConfig {
        node_id: "promoted".to_string(),
        initial_role: Some(Role::Leader),
        ack_mode: AckMode::Local,
        ..Default::default()
    };
    let pstate = ReplState::new(rdir.path().to_path_buf(), rcfg).expect("promote state");
    let _ = pstate.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&pstate)),
        ..EngineOptions::default()
    };
    let promoted = Engine::open_with_options(rdir.path(), opts).expect("promoted engine");
    let after = one_i64(&promoted, "SELECT nextval('t_id_seq')");
    assert!(after > 51, "promotion reused value {after}");
}

/// A follower must refuse a `nextval` before it can hand out a value the
/// log never allocated (design §18).
#[tokio::test(flavor = "multi_thread")]
async fn follower_refuses_nextval() {
    fn node(root: &Path, role: Role, id: &str) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: id.to_string(),
            initial_role: Some(role),
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        (
            Arc::new(Engine::open_with_options(root, opts).expect("engine")),
            state,
        )
    }

    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let secret = b"n4b-readonly-secret".to_vec();
    let (leader, lstate) = node(ldir.path(), Role::Leader, "leader");
    let (follower, rstate) = node(rdir.path(), Role::Replica, "follower");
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
    let laddr = lnode.repl_addr().expect("addr").to_string();
    rstate.set_leader_addr(Some(laddr.clone())).expect("addr");
    let rnode = start_node(
        Arc::clone(&follower),
        Arc::clone(&rstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("follower node");

    ok(&leader, CREATE);
    let target = lstate.applied_seq();
    let deadline = Instant::now() + Duration::from_secs(15);
    while rstate.applied_seq() < target {
        assert!(Instant::now() < deadline, "follower did not catch up");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    match follower.execute("SELECT nextval('t_id_seq')") {
        Err(Error::ReadOnlyReplica(_)) | Err(Error::ReadOnly(_)) => {}
        other => panic!("follower must refuse nextval, got {other:?}"),
    }
    rnode.shutdown();
    lnode.shutdown();
}

/// The pgwire server assigns one currval namespace per connection. Two
/// clients that each call nextval see their own value, and currval on a
/// third connection is undefined.
#[tokio::test(flavor = "multi_thread")]
async fn pgwire_currval_is_per_connection() {
    let dir = tempfile::tempdir().expect("dir");
    let engine = Arc::new(Engine::open(dir.path()).expect("engine"));
    ok(&engine, CREATE);
    let server = pg_start(
        Arc::clone(&engine),
        PgConfig {
            result_memory_limit_bytes: 0,
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 8,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 1024 * 1024,
            log_queries: false,
            replication: None,
            copy_chunk_rows: 2,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let url = format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo");

    async fn query(url: &str, sql: &str) -> Option<i64> {
        let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .expect("connect");
        let conn = tokio::spawn(connection);
        let out = match client.query_one(sql, &[]).await {
            Ok(row) => row.get::<_, i64>(0),
            Err(e) => {
                let detail = e
                    .as_db_error()
                    .map(|d| d.message().to_string())
                    .unwrap_or_else(|| e.to_string());
                assert_eq!(
                    e.code().map(|c| c.code()),
                    Some("55000"),
                    "sql={sql}: {detail}"
                );
                -1
            }
        };
        drop(client);
        let _ = conn.await;
        (out != -1).then_some(out)
    }

    let a = query(&url, "SELECT nextval('t_id_seq')")
        .await
        .expect("a nextval");
    let b = query(&url, "SELECT nextval('t_id_seq')")
        .await
        .expect("b nextval");
    assert_ne!(a, b);
    // The currval of a fresh connection is undefined (55000 witnessed above).
    assert_eq!(query(&url, "SELECT currval('t_id_seq')").await, None);
}

#[test]
fn nextval_over_the_rows_of_a_table_is_refused() {
    both_backends(|engine| {
        ok(engine, CREATE);
        ok(engine, "CREATE TABLE src (ts TIMESTAMP, n LONG)");
        ok(
            engine,
            "INSERT INTO src VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2)",
        );
        for sql in [
            "SELECT nextval('t_id_seq') FROM src",
            "SELECT setval('t_id_seq', 9) FROM src",
            "INSERT INTO t (ts, id) SELECT ts, nextval('t_id_seq') FROM src",
        ] {
            match engine.execute(sql) {
                Err(Error::Unsupported(_)) => {}
                other => panic!("{sql}: {other:?}"),
            }
        }
        assert_eq!(one_i64(engine, "SELECT nextval('t_id_seq')"), 1);
    });
}

/// #177: dropping the sequence that produced this session's last
/// value invalidates `lastval()` (55000), matching PostgreSQL 18.7;
/// dropping a DIFFERENT sequence leaves `lastval()` intact.
#[test]
fn lastval_invalidated_when_source_sequence_dropped() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE SEQUENCE s177a");
    ok(&engine, "CREATE SEQUENCE s177b");
    assert_eq!(one_i64(&engine, "SELECT nextval('s177a')"), 1);
    assert_eq!(one_i64(&engine, "SELECT lastval()"), 1);

    // Dropping a different sequence does not move lastval.
    ok(&engine, "DROP SEQUENCE s177b");
    assert_eq!(one_i64(&engine, "SELECT lastval()"), 1);

    // Dropping the source sequence does.
    ok(&engine, "DROP SEQUENCE s177a");
    match engine.execute("SELECT lastval()") {
        Err(Error::LastvalUndefined) => {}
        other => panic!("expected lastval undefined after DROP SEQUENCE, got {other:?}"),
    }
    // currval on the dropped sequence errors too (already true).
    assert!(engine.execute("SELECT currval('s177a')").is_err());
}
