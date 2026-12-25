//! A SEAL racing a DELETE is retried internally (#465): the DELETE
//! succeeds exactly once against the new layout and never removes
//! other rows.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, Database, Engine,
    EngineOptions, Error, QueryResult, ReplConfig, ReplState, Value,
};

// Both tests arm the process-global DELETE pause for table "t"; running
// them in parallel lets one steal the other's one-shot arm.
static DELETE_PAUSE_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn open(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let _ = Database::lock_data_dir(root);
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
    .expect("open");
    (Arc::new(engine), state)
}

fn count(engine: &Engine) -> i64 {
    match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

#[test]
fn seal_during_delete_scan_retries_internally_and_removes_only_intended_rows() {
    let _serial = DELETE_PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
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
    assert_eq!(count(&engine), 8);

    // Freeze the DELETE right after it captured its statement snapshot.
    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let delete = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE sym = 'A'"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !delete_pause_reached() {
        assert!(Instant::now() < deadline, "DELETE never reached its pause");
        std::thread::sleep(Duration::from_millis(1));
    }

    // The seal permutes the partition under the paused DELETE (#465):
    // the server must retry the DELETE internally against the new
    // layout, applying it exactly once to its intended rows.
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal");
    release_delete_pause();
    let result = delete.join().expect("delete thread");

    match result {
        Ok(QueryResult::Command { tag, rows_affected }) => {
            assert_eq!(tag, "DELETE");
            assert_eq!(
                rows_affected, 4,
                "exactly the four A rows, once (N=8 seeded)"
            );
        }
        other => panic!("seal during DELETE must succeed internally, got {other:?}"),
    }
    assert_eq!(
        count(&engine),
        4,
        "only the seal-targeted DELETE's rows are gone"
    );
}

/// The same race when the snapshot's columns are already mapped, so the
/// scan succeeds on the old row order. Its row positions must never be
/// applied to the sorted generation.
#[test]
fn seal_during_delete_never_deletes_other_rows() {
    let _serial = DELETE_PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute("CREATE TABLE seed (s SYMBOL)")
        .expect("seed table");
    // 'A' gets the lower symbol id, so sealing moves the A rows first.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-10 10:00:00', 'A', 100.0)")
        .expect("first symbol");
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{}', {})",
                if i % 2 == 0 { "B" } else { "A" },
                i as f64
            ))
            .expect("insert");
    }
    // Map every column of the generation the DELETE will snapshot.
    engine
        .execute("SELECT * FROM t WHERE sym = 'A' AND px >= 0.0")
        .expect("warm");

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let delete = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE px IN (1.0, 3.0)"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !delete_pause_reached() {
        assert!(Instant::now() < deadline, "DELETE never reached its pause");
        std::thread::sleep(Duration::from_millis(1));
    }
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal");
    release_delete_pause();
    let result = delete.join().expect("delete thread");

    let live = match engine
        .execute("SELECT px FROM t WHERE px < 50.0 ORDER BY px")
        .expect("live")
    {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("{other:?}"),
    };
    let live: Vec<f64> = live
        .iter()
        .map(|r| match r[0] {
            Value::Float(f) => f,
            ref other => panic!("{other:?}"),
        })
        .collect();
    let all = vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0];
    let wanted = vec![0.0, 2.0, 4.0, 5.0, 6.0, 7.0];
    match result {
        Ok(_) => assert_eq!(live, wanted, "DELETE removed the wrong rows"),
        Err(e) => {
            assert!(matches!(e, Error::SchemaChanged(_)), "{e:?}");
            assert_eq!(live, all);
        }
    }
}
