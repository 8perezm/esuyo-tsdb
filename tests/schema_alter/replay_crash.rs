use super::*;

// ---------------------------------------------------------------------------
// B4 durability: crash/restart replay after every ALTER kind
// ---------------------------------------------------------------------------

/// A manual-WAL engine whose persisted `applied_seq` stays at 0 while
/// writes happen (set_applied is in-memory only). Dropping and reopening
/// therefore replays the whole log from the original CreateTable — the
// superseded-ancestor hazard from task B4.
pub(super) fn replicated_engine(root: &Path) -> (Engine, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("replicated engine");
    (engine, state)
}

pub(super) fn count_rows(engine: &Engine, table: &str) -> i64 {
    match ok(engine, &format!("SELECT COUNT(*) FROM {table}")) {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

/// Task B4: after each ALTER kind, kill (drop) and restart. Replay
/// reaches the original `CreateTable` while the catalog already holds
/// a later schema generation; replay must recognise it as a superseded
/// ancestor and skip it, not replace the table (which would drop its
/// data). `applied_seq` is persisted only at replay completion, so a
/// fresh root naturally replays from seq 1.
#[test]
fn alter_replay_survives_crash_replicated() {
    let _g = alter_test_lock();
    let cases: &[(&str, &str, &str, &str)] = &[
        (
            "add",
            "t",
            "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
            "SELECT px FROM t ORDER BY ts",
        ),
        (
            "drop",
            "t",
            "ALTER TABLE t DROP COLUMN n",
            "SELECT ts, sym FROM t ORDER BY ts",
        ),
        (
            "rename_col",
            "t",
            "ALTER TABLE t RENAME COLUMN n TO qty",
            "SELECT qty FROM t ORDER BY ts",
        ),
        (
            "copy",
            "t",
            "ALTER TABLE t COPY COLUMN n TO n_copy",
            "SELECT n_copy FROM t ORDER BY ts",
        ),
        (
            "retype",
            "t",
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
            "SELECT n FROM t ORDER BY ts",
        ),
        (
            "set_default",
            "t",
            "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7",
            "SELECT n FROM t ORDER BY ts",
        ),
        (
            "reorder",
            "t",
            "ALTER TABLE t REORDER COLUMNS (ts, n, sym)",
            "SELECT * FROM t ORDER BY ts",
        ),
        (
            "rename_table",
            "t2",
            "ALTER TABLE t RENAME TO t2",
            "SELECT n FROM t2 ORDER BY ts",
        ),
        (
            "repair",
            "t",
            "ALTER TABLE t REPAIR PARTITIONS",
            "SELECT n FROM t ORDER BY ts",
        ),
    ];
    for (name, table, alter, query) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let (engine, _state) = replicated_engine(&root);
            ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
            ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 11:00:00', 'B', 2)",
            );
            ok(&engine, alter);
        } // crash: no explicit persist, so replay restarts at the original CREATE
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(
            count_rows(&engine, table),
            2,
            "{name}: rows lost after replay"
        );
        assert_eq!(
            value_rows(&engine, &format!("SELECT sym FROM {table} ORDER BY ts")),
            vec![
                vec![Value::Text("A".to_string())],
                vec![Value::Text("B".to_string())]
            ],
            "{name}: seed rows changed after replay"
        );
        // The altered column still answers queries with its new shape.
        let altered = value_rows(&engine, query);
        assert_eq!(altered.len(), 2, "{name}: altered column lost after replay");
        // Post-restart INSERTs keep working against the replayed handle.
        ok(
            &engine,
            &format!("INSERT INTO {table} (ts, sym) VALUES ('2026-12-11 12:00:00', 'C')"),
        );
        assert_eq!(
            count_rows(&engine, table),
            3,
            "{name}: post-restart insert failed"
        );
    }
}

/// Standalone twin of the crash test: ALTER journals are deleted after
/// a successful publish, so reopen discovers the final `.schema` and
/// every partition's data generation directly.
#[test]
fn alter_replay_survives_crash_standalone() {
    let _g = alter_test_lock();
    let alters: &[(&str, &str)] = &[
        ("add", "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5"),
        ("drop", "ALTER TABLE t DROP COLUMN n"),
        ("rename_col", "ALTER TABLE t RENAME COLUMN n TO qty"),
        ("copy", "ALTER TABLE t COPY COLUMN n TO n_copy"),
        (
            "retype",
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
        ),
        ("set_default", "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7"),
        ("reorder", "ALTER TABLE t REORDER COLUMNS (ts, n, sym)"),
        ("rename_table", "ALTER TABLE t RENAME TO t2"),
        ("repair", "ALTER TABLE t REPAIR PARTITIONS"),
    ];
    for (name, alter) in alters {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
            ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 11:00:00', 'B', 2)",
            );
            ok(&engine, alter);
        }
        let table = if *name == "rename_table" { "t2" } else { "t" };
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            count_rows(&engine, table),
            2,
            "{name}: rows lost after restart"
        );
        assert_eq!(
            value_rows(&engine, &format!("SELECT sym FROM {table} ORDER BY ts")),
            vec![
                vec![Value::Text("A".to_string())],
                vec![Value::Text("B".to_string())]
            ],
            "{name}: seed rows changed after restart"
        );
    }
}

/// Task B4: a default-only ALTER has empty ops but is NOT a noop — the
/// new default rides in `final_schema`, so it must be persisted (schema
/// version bump + `.schema` rewrite) and survive a restart.
#[test]
fn default_only_alter_persists_across_restart() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        ok(&engine, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7");
        ok(&engine, "INSERT INTO t (ts) VALUES ('2026-12-11 11:00:00')");
    }
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY ts"),
        vec![vec![Value::Long(1)], vec![Value::Long(7)]],
        "SET DEFAULT with empty ops must be durable"
    );
    // The version bumped: a later DROP COLUMN assigns no new ids, but a
    // subsequent ADD COLUMN gets id 3 (ts=1, n=2 never reused).
    ok(&engine, "ALTER TABLE t DROP COLUMN n");
    ok(&engine, "ALTER TABLE t ADD COLUMN m LONG");
    ok(&engine, "INSERT INTO t (ts) VALUES ('2026-12-11 12:00:00')");
    assert_eq!(
        value_rows(&engine, "SELECT m FROM t ORDER BY ts").last(),
        Some(&vec![Value::Null]),
        "new column after restart has no stale default"
    );
}

/// PG-wire insert storm during an ALTER (review fix 2): a client
/// inserts continuously, alternating simple and extended
/// protocol, while the ALTER publishes. Returns
/// `(first_client_error, inserted_ok, error_count)`; the server
/// must retry SchemaChanged internally so the client sees ZERO
/// errors.
#[cfg(feature = "server")]
async fn pg_insert_storm_during_alter(
    engine: Arc<Engine>,
    replication: Option<Arc<ReplState>>,
    alter_sql: &'static str,
) -> (Option<String>, u64, u64) {
    use std::sync::atomic::AtomicU64;
    use tokio_postgres::NoTls;

    let cfg = esuyo_tsdb::pg::PgConfig {
        listen: "127.0.0.1:0".parse().expect("loopback addr"),
        user: "esuyo".to_string(),
        password: None,
        auth: esuyo_tsdb::pg::AuthMode::Trust,
        max_connections: 100,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication,
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(Arc::clone(&engine), cfg)
        .await
        .expect("pg server starts");
    let addr = server.local_addr();
    let mut client_cfg = tokio_postgres::Config::new();
    client_cfg.host("127.0.0.1");
    client_cfg.port(addr.port());
    client_cfg.user("esuyo");
    client_cfg.dbname("esuyo");
    let (client, conn) = client_cfg.connect(NoTls).await.expect("pg client connects");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let stop = Arc::new(AtomicBool::new(false));
    let inserted = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let first_error: Arc<std::sync::Mutex<Option<String>>> = Arc::new(std::sync::Mutex::new(None));
    let writer = {
        let stop = Arc::clone(&stop);
        let inserted = Arc::clone(&inserted);
        let errors = Arc::clone(&errors);
        let first_error = Arc::clone(&first_error);
        tokio::spawn(async move {
            let mut i: i64 = 1_000_000;
            let mut simple = true;
            while !stop.load(Ordering::Relaxed) {
                let outcome: Result<(), tokio_postgres::Error> = if simple {
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.simple_query(&sql).await.map(|_| ())
                } else {
                    // Extended protocol (Parse/Bind/Execute). Literal
                    // values: the server leaves bind-parameter types
                    // Unknown, which tokio-postgres cannot serialize
                    // Rust types against.
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.execute(sql.as_str(), &[]).await.map(|_| ())
                };
                match outcome {
                    Ok(()) => {
                        inserted.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        let mut guard = first_error.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some(format!(
                                "{e:?} sqlstate={:?}",
                                e.as_db_error().map(|d| d.code().code().to_string())
                            ));
                        }
                    }
                }
                simple = !simple;
                i += 1;
            }
        })
    };

    let alter_engine = Arc::clone(&engine);
    let alter_res = tokio::task::spawn_blocking(move || alter_engine.execute(alter_sql))
        .await
        .expect("alter task joined");
    alter_res.unwrap_or_else(|e| panic!("ALTER failed: {e}"));
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop.store(true, Ordering::Relaxed);
    let _ = writer.await;
    server.shutdown().await;
    let first = first_error.lock().unwrap().take();
    (
        first,
        inserted.load(Ordering::Relaxed),
        errors.load(Ordering::Relaxed),
    )
}

fn seed_ten_dates(engine: &Engine) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    // 10 dates x 2000 rows: the publish window (10 flips + schema
    // writes) is wide enough that a continuous writer is
    // guaranteed to arrive mid-publish.
    for d in 11..=20u32 {
        let mut values = String::with_capacity(2000 * 44);
        for i in 0..2000 {
            if i != 0 {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{d:02} 10:{:02}:{:02}', 'S', {i})",
                i / 60 % 60,
                i % 60
            ));
        }
        ok(engine, &format!("INSERT INTO t VALUES {values}"));
    }
}

/// Task B4 + review fix 2 (standalone): live INSERTs keep flowing
/// during a materialising ALTER through the PG wire, with ZERO
/// errors returned to the client (simple + extended protocol).
#[cfg(feature = "server")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn inserts_keep_flowing_during_alter_rewrite() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Arc::new(Engine::open(&root).expect("open"));
    seed_ten_dates(&engine);

    let (first_error, inserted, errors) = pg_insert_storm_during_alter(
        Arc::clone(&engine),
        None,
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
    )
    .await;

    assert_eq!(
        errors, 0,
        "client saw {errors} errors during ALTER (first: {first_error:?}); \
         SchemaChanged must be retried inside the server"
    );
    assert!(inserted > 0, "no INSERT completed during the ALTER rewrite");
    assert_eq!(
        count_rows(&engine, "t"),
        20_000 + inserted as i64,
        "a row was lost during the rewrite"
    );
    eprintln!("ALTER rewrite (standalone PG): {inserted} concurrent INSERTs, 0 errors");
    assert_eq!(
        value_rows(&engine, "SELECT DISTINCT px FROM t"),
        vec![vec![Value::Float(1.5)]],
        "added-column fill wrong for some rows"
    );
}

/// Review fix 2 (manual WAL mode): same zero-error guarantee
/// through the PG wire while a manual-mode ALTER publishes.
#[cfg(feature = "server")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn pg_inserts_no_errors_during_alter_manual() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let (raw_engine, state) = replicated_engine(&root);
    let engine = Arc::new(raw_engine);
    seed_ten_dates(&engine);

    let (first_error, inserted, errors) = pg_insert_storm_during_alter(
        Arc::clone(&engine),
        Some(state),
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
    )
    .await;

    assert_eq!(
        errors, 0,
        "client saw {errors} errors during ALTER (first: {first_error:?}); \
         SchemaChanged must be retried inside the server"
    );
    assert!(inserted > 0, "no INSERT completed during the ALTER rewrite");
    assert_eq!(
        count_rows(&engine, "t"),
        20_000 + inserted as i64,
        "a row was lost during the rewrite"
    );
    assert_eq!(
        value_rows(&engine, "SELECT DISTINCT px FROM t"),
        vec![vec![Value::Float(1.5)]],
        "added-column fill wrong for some rows"
    );
}

// ---------------------------------------------------------------------------
// Review fix 1: failure partway through publish must not corrupt
// ---------------------------------------------------------------------------

/// Seed `t(ts, sym, n)` with 3 rows in each of 3 dates. `n` encodes
/// the row (`d*10 + r`) and `sym` mirrors it (`S{d}{r}`), so any
/// misalignment is visible as a mismatched pair.
pub(super) fn seed_three_dates(engine: &Engine) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    for d in 0..3u32 {
        for r in 0..3i64 {
            ok(
                engine,
                &format!(
                    "INSERT INTO t VALUES ('2026-12-{} 10:0{r}:00', 'S{d}{r}', {})",
                    11 + d,
                    d as i64 * 10 + r
                ),
            );
        }
    }
}

fn expected_seed_pairs() -> Vec<(String, i64)> {
    let mut v: Vec<(String, i64)> = Vec::new();
    for d in 0..3i64 {
        for r in 0..3i64 {
            v.push((format!("S{d}{r}"), d * 10 + r));
        }
    }
    for d in 0..3i64 {
        v.push((format!("P{d}"), 90 + d));
    }
    v.sort_by_key(|(_, n)| *n);
    v
}

pub(super) fn insert_post_fault_rows(engine: &Engine) {
    for d in 0..3u32 {
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES ('2026-12-{} 12:00:00', 'P{d}', {})",
                11 + d,
                90 + d as i64
            ),
        );
    }
}

pub(super) fn assert_pairs(engine: &Engine, ctx: &str) {
    let rows = value_rows(engine, "SELECT sym, n FROM t ORDER BY n");
    let got: Vec<(String, i64)> = rows
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Text(s), Value::Long(n)) => (s.clone(), *n),
            other => panic!("{ctx}: unexpected row shape {other:?}"),
        })
        .collect();
    assert_eq!(got, expected_seed_pairs(), "{ctx}: rows missing/misaligned");
}
