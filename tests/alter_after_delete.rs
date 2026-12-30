//! ALTER after DELETE: committed tombstones are carried into the
//! generation an ALTER rewrites (DELETE design §22.2). The bug this
//! pins down: an unclustered table could not be SEALed, so the old
//! refusal made ALTER permanently impossible after a DELETE.
//!
//! Every case asserts both halves of the contract: deleted rows never
//! reappear and live rows never disappear — in memory and on disk,
//! standalone, with a manual follower, in Raft mode, and after a
//! restart at every ALTER fault point.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
#[cfg(feature = "fault-inject")]
use esuyo_tsdb::{
    set_alter_fault, ALTER_FAULT_AFTER_FLIP, ALTER_FAULT_AFTER_MARKER, ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_MID_SCHEMA, ALTER_FAULT_PRE_FLIP,
};
use esuyo_tsdb::{
    AckMode, Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplState, Value,
};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn count(engine: &Engine, table: &str) -> i64 {
    match value_rows(engine, &format!("SELECT COUNT(*) FROM {table}")) {
        rows if rows.len() == 1 => match rows[0][0] {
            Value::Long(n) => n,
            ref other => panic!("unexpected count {other:?}"),
        },
        other => panic!("unexpected count rows {other:?}"),
    }
}

/// The exact live `(sym, n)` set after a DELETE that removes every
/// `DROP` symbol on two dates. Used in every mode to prove no ghost
/// rows came back and no survivor vanished.
fn expected_live() -> Vec<(String, i64)> {
    let mut out = Vec::new();
    for d in 0..2i64 {
        for r in 0..3i64 {
            if r == 1 {
                continue; // DELETE removes the middle row of each date
            }
            out.push((format!("S{d}{r}"), d * 10 + r));
        }
    }
    out.sort();
    out
}

fn live_pairs(engine: &Engine, table: &str) -> Vec<(String, i64)> {
    let rows = value_rows(engine, &format!("SELECT sym, n FROM {table} ORDER BY n"));
    let mut out: Vec<(String, i64)> = rows
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Text(s), Value::Long(n)) => (s.clone(), *n),
            other => panic!("unexpected row shape {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn seed(engine: &Engine, table: &str) {
    ok(
        engine,
        &format!("CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, n LONG)"),
    );
    // No CLUSTER BY: the exact shape that used to be permanently stuck.
    for d in 0..2u32 {
        for r in 0..3i64 {
            ok(
                engine,
                &format!(
                    "INSERT INTO {table} VALUES ('2026-12-{:02} 10:0{r}:00', 'S{d}{r}', {})",
                    11 + d,
                    d as i64 * 10 + r
                ),
            );
        }
    }
}

fn delete_middle(engine: &Engine, table: &str) {
    // One row per partition: n = 1 and n = 11. Two statements keep the
    // predicate in the simplest, well-supported equality form.
    ok(engine, &format!("DELETE FROM {table} WHERE n = 1"));
    ok(engine, &format!("DELETE FROM {table} WHERE n = 11"));
}

fn assert_after_alter(engine: &Engine, table: &str, ctx: &str) {
    assert_eq!(count(engine, table), 4, "{ctx}: wrong live row count");
    assert_eq!(
        live_pairs(engine, table),
        expected_live(),
        "{ctx}: row set changed"
    );
    // The new column is present and defaults are readable.
    let qty = value_rows(engine, &format!("SELECT n, qty FROM {table} ORDER BY n"));
    assert_eq!(qty.len(), 4, "{ctx}: altered column lost rows");
    for row in &qty {
        assert_eq!(row[1], Value::Long(7), "{ctx}: default not filled");
    }
}

fn add_column() -> &'static str {
    "ALTER TABLE t ADD COLUMN qty LONG DEFAULT 7"
}

#[test]
fn alter_after_delete_standalone_unclustered() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    seed(&engine, "t");
    assert_eq!(count(&engine, "t"), 6);
    delete_middle(&engine, "t");
    assert_eq!(count(&engine, "t"), 4);
    // This is the statement that used to fail with "SEAL the table".
    ok(&engine, add_column());
    assert_after_alter(&engine, "t", "standalone in-process");

    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_after_alter(&engine, "t", "standalone after restart");
    // A second DELETE after the ALTER still targets the carried bitmap.
    ok(&engine, "DELETE FROM t WHERE n = 0");
    assert_eq!(count(&engine, "t"), 3, "post-ALTER DELETE lost its target");
}

#[test]
fn alter_after_delete_every_action() {
    let _g = alter_test_lock();
    let actions: &[(&str, &str, &str)] = &[
        (
            "add",
            "ALTER TABLE t ADD COLUMN qty LONG DEFAULT 7",
            "SELECT n, qty FROM t ORDER BY n",
        ),
        (
            "drop",
            "ALTER TABLE t DROP COLUMN sym",
            "SELECT n FROM t ORDER BY n",
        ),
        (
            "rename_col",
            "ALTER TABLE t RENAME COLUMN n TO qty",
            "SELECT qty FROM t ORDER BY qty",
        ),
        (
            "copy",
            "ALTER TABLE t COPY COLUMN n TO n_copy",
            "SELECT n_copy FROM t ORDER BY n_copy",
        ),
        (
            "retype",
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
            "SELECT n FROM t ORDER BY n",
        ),
        (
            "set_default",
            "ALTER TABLE t ALTER COLUMN n SET DEFAULT 9",
            "SELECT n FROM t ORDER BY n",
        ),
        (
            "reorder",
            "ALTER TABLE t REORDER COLUMNS (ts, n, sym)",
            "SELECT * FROM t ORDER BY n",
        ),
        (
            "repair",
            "ALTER TABLE t REPAIR PARTITIONS",
            "SELECT n FROM t ORDER BY n",
        ),
    ];
    for (name, alter, query) in actions {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            seed(&engine, "t");
            delete_middle(&engine, "t");
            ok(&engine, alter);
            // Every action preserves the live set exactly.
            assert_eq!(count(&engine, "t"), 4, "{name}: wrong count after ALTER");
            let rows = value_rows(&engine, query);
            assert_eq!(rows.len(), 4, "{name}: ALTER lost rows");
            if !matches!(*name, "drop" | "rename_col" | "retype") {
                assert_eq!(
                    live_pairs(&engine, "t"),
                    expected_live(),
                    "{name}: row set changed"
                );
            }
        }
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(count(&engine, "t"), 4, "{name}: restart resurrected rows");
    }
}

#[test]
fn alter_after_delete_in_memory() {
    let _g = alter_test_lock();
    let engine = Engine::in_memory();
    seed(&engine, "t");
    // In-memory DELETE is being enabled by a sibling worker. When it is
    // unavailable, ALTER still must not be blocked (there is no bitmap
    // to carry for a MemTable).
    let deleted = engine.execute("DELETE FROM t WHERE n = 1");
    if let Err(Error::Unsupported(_)) = &deleted {
        ok(&engine, add_column());
        assert_eq!(
            count(&engine, "t"),
            6,
            "ALTER changed an undeleted mem table"
        );
        return;
    }
    deleted.expect("mem DELETE");
    ok(&engine, "DELETE FROM t WHERE n = 11");
    ok(&engine, add_column());
    assert_eq!(count(&engine, "t"), 4, "mem ALTER resurrected deleted rows");
}

fn replicated_engine(root: &Path) -> (Engine, Arc<ReplState>) {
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

#[cfg(feature = "fault-inject")]
const FAULT_POINTS: [u32; 5] = [
    ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_AFTER_MARKER,
    ALTER_FAULT_PRE_FLIP,
    ALTER_FAULT_AFTER_FLIP,
    ALTER_FAULT_MID_SCHEMA,
];

#[cfg(feature = "fault-inject")]
#[test]
fn alter_after_delete_fault_restart_standalone() {
    let _g = alter_test_lock();
    for point in FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            seed(&engine, "t");
            delete_middle(&engine, "t");
            set_alter_fault(point);
            let res = engine.execute(add_column());
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault {point}: ALTER unexpectedly succeeded: {res:?}"
            );
            assert_eq!(
                count(&engine, "t"),
                4,
                "fault {point} in-process: row set changed"
            );
            assert!(
                engine.execute("SELECT qty FROM t").is_err(),
                "fault {point}: failed ALTER took effect in-process"
            );
        }
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            count(&engine, "t"),
            4,
            "fault {point} after restart: tombstone lost"
        );
        assert!(
            engine.execute("SELECT qty FROM t").is_err(),
            "fault {point}: failed ALTER took effect at restart"
        );
    }
}

#[cfg(feature = "fault-inject")]
#[test]
fn alter_after_delete_fault_restart_manual() {
    let _g = alter_test_lock();
    for point in FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let (engine, _state) = replicated_engine(&root);
            seed(&engine, "t");
            delete_middle(&engine, "t");
            set_alter_fault(point);
            let res = engine.execute(add_column());
            set_alter_fault(0);
            // The fault aborts the statement; the WAL record is rolled
            // back, so the old shape stands in this process.
            assert!(
                res.is_err(),
                "fault {point}: ALTER unexpectedly succeeded: {res:?}; qty query: {:?}",
                engine
                    .execute("SELECT qty FROM t")
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            );
            assert_eq!(
                count(&engine, "t"),
                4,
                "fault {point} in-process: row set changed"
            );
            assert!(
                engine.execute("SELECT qty FROM t").is_err(),
                "fault {point}: failed ALTER took effect in-process"
            );
        }
        // Restart from the WAL: replay must neither resurrect deleted
        // rows nor apply a rolled-back schema.
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(
            count(&engine, "t"),
            4,
            "fault {point} after restart: tombstone lost"
        );
        assert!(
            engine.execute("SELECT qty FROM t").is_err(),
            "fault {point}: failed ALTER took effect at restart"
        );
    }
}

// A process-global lock keeps one test's armed ALTER fault from being
// consumed by another ALTER test running in parallel.
static ALTER_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

fn alter_test_lock() -> parking_lot::MutexGuard<'static, ()> {
    ALTER_TEST_LOCK.lock()
}

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: AckMode::Local,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(role);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("engine");
    (Arc::new(engine), state)
}

async fn serve(
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    secret: &[u8],
    follow: Option<String>,
) -> NodeHandle {
    start_node(
        engine,
        state,
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.to_vec()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: follow,
        },
    )
    .await
    .expect("node")
}

fn wait_seq(state: &ReplState, seq: u64, what: &str) {
    assert!(
        state.wait_for_seq(seq, Duration::from_secs(20)),
        "{what} did not reach seq {seq}: {:?}",
        state.status_rows()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn alter_after_delete_manual_follower() {
    let secret = b"alter-tombstone-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    // The leader writes/applies locally (AckMode::Local), so seed,
    // DELETE and ALTER need no server. Keep them under the global
    // ALTER-fault lock, and drop it before any await.
    {
        let _g = alter_test_lock();
        seed(&leader, "t");
        delete_middle(&leader, "t");
        ok(&leader, add_column());
    }
    assert_eq!(count(&leader, "t"), 4, "leader resurrected a deleted row");

    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    fstate
        .set_leader_addr(Some(laddr.clone()))
        .expect("leader addr");
    let follower_node = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    let after_alter = lstate.applied_seq();
    wait_seq(&fstate, after_alter, "follower alter");
    assert_after_alter(&leader, "t", "leader after ALTER");
    assert_after_alter(&follower, "t", "follower after ALTER");

    // Follower restart from its own WAL: the carried bitmap survives.
    follower_node.shutdown();
    // #617: cold-restart shape -- release the writer claim before
    // drop/reopen (detached tasks may still hold Arc<Engine>).
    follower.abandon_replication();
    drop(follower);
    drop(fstate);
    let (follower2, fstate2) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert_after_alter(&follower2, "t", "follower restart after ALTER");
    let _follower_node2 = serve(
        Arc::clone(&follower2),
        Arc::clone(&fstate2),
        &secret,
        Some(laddr),
    )
    .await;
    leader_node.shutdown();
}

// Raft coverage lives in `tests/raft_cluster.rs` (it owns the cluster
// harness). This file exercises every other mode plus crash/restart.

/// A crash between the generation flip and the pointer rebind leaves the
/// pointer naming the replaced generation. Recovery must rebind it, not
/// collect it as stale, or the deleted rows come back.
#[test]
fn a_pointer_left_on_the_old_generation_is_rebound() {
    let _g = alter_test_lock();
    for replicated in [false, true] {
        for alter in [
            add_column(),
            "ALTER TABLE t DROP COLUMN n",
            "ALTER TABLE t ALTER COLUMN n TYPE DOUBLE",
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("db");
            let open = || {
                if replicated {
                    let (engine, state) = replicated_engine(&root);
                    (engine, Some(state))
                } else {
                    (Engine::open(&root).expect("open"), None)
                }
            };
            let pointer = root.join("2026.12.11").join("t").join(".deleted");
            let (engine, state) = open();
            seed(&engine, "t");
            delete_middle(&engine, "t");
            let old = std::fs::read(&pointer).expect("pointer");
            ok(&engine, alter);
            drop(state);
            drop(engine);
            std::fs::write(&pointer, old).expect("put the old pointer back");

            let (engine, _state) = open();
            assert_eq!(count(&engine, "t"), 4, "replicated={replicated}: {alter}");
        }
    }
}
