//! Issue #339: MOVE PARTITION ... TO TIER warm/cold followed by
//! DELETE/UPDATE in an explicit transaction (the psycopg default:
//! BEGIN ... COMMIT) must commit cleanly. Pre-fix, the TxDmlCommit
//! (WAL kind 38) build/apply paths resolved delete/update partitions
//! under the hot root (`<hot>/<date>/<table>`), so a partition living
//! in a warm/cold tier root was not found there: the apply died with
//! ENOENT in Phase 2 and `rollback_failed_leader_record` poisoned the
//! node ("statement kind 38 cannot be rolled back").
//!
//! Each scenario drives the real pgwire session path (simple-query
//! BEGIN/DELETE/UPDATE/COMMIT on one connection), then ALTER, INSERT,
//! SEAL, COMPRESS, MOVE back to hot, more explicit-tx DML, a full
//! engine restart, and an offline verify-data audit. A third test
//! replays a leader WAL containing a TxDmlCommit onto two replicas
//! whose partitions were moved to cold first (manual replication,
//! 1 leader + 2 replicas).

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::tiering::MoveOptions;
use esuyo_tsdb::{Date, Engine, EngineOptions, QueryResult, RecordKind, ReplConfig, ReplState};

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG, tag TEXT) CLUSTER BY (sym)";
const DAY: &str = "2026-03-06";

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

fn open_manual(
    root: &Path,
    tiers: Vec<(String, PathBuf)>,
    role: Role,
    node: &str,
) -> (Arc<Engine>, Arc<ReplState>) {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        },
    )
    .expect("repl state");
    if role == Role::Leader {
        let _ = state.set_role(Role::Leader);
    }
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            tiers,
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open engine");
    (Arc::new(engine), state)
}

struct PgSession {
    server: ServerHandle,
    client: tokio_postgres::Client,
    conn: tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
}

async fn start_pg(engine: &Arc<Engine>, state: &Arc<ReplState>) -> PgSession {
    let server = pg_start(
        Arc::clone(engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".into(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 8,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(state)),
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
    .expect("pg connect");
    let conn = tokio::spawn(connection);
    PgSession {
        server,
        client,
        conn,
    }
}

impl PgSession {
    async fn exec(&self, sql: &str) {
        self.client.simple_query(sql).await.unwrap_or_else(|e| {
            let mut chain = format!("{e}");
            let mut src = std::error::Error::source(&e);
            while let Some(s) = src {
                chain.push_str(&format!(" | {s}"));
                src = s.source();
            }
            panic!("pg statement failed: {sql}\nerror: {chain} (debug: {e:?})")
        });
    }

    async fn shutdown(self) {
        drop(self.client);
        let _ = self.conn.await;
        self.server.shutdown().await;
    }
}

/// Seed 80 rows on DAY with shuffled rid order (deterministic LCG),
/// px = rid as f64, qty = rid, tag = 'x{rid}'.
fn seed80(engine: &Engine) {
    let mut order: Vec<i64> = (0..80).collect();
    let mut seed: u64 = 0x1234_5678;
    for i in (1..order.len()).rev() {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let j = ((seed >> 33) as usize) % (i + 1);
        order.swap(i, j);
    }
    let mut values = String::new();
    for rid in order {
        if !values.is_empty() {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('{DAY} 10:{:02}:{:02}', 'S{}', {}, {}, {}, 'x{}')",
            (rid * 7) % 60,
            (rid * 13) % 60,
            rid % 37,
            rid as f64,
            rid,
            rid,
            rid
        ));
    }
    ok(engine, &format!("INSERT INTO t VALUES {values}"));
}

/// Current rid -> px model read back from the engine.
fn model(engine: &Engine) -> BTreeMap<i64, f64> {
    let rows = text_rows(engine, "SELECT rid, px FROM t ORDER BY rid");
    let mut out = BTreeMap::new();
    for r in rows {
        let rid: i64 = r[0].as_deref().expect("rid").parse().expect("rid num");
        let px: f64 = r[1].as_deref().expect("px").parse().expect("px num");
        out.insert(rid, px);
    }
    out
}

fn assert_model(engine: &Engine, expected: &BTreeMap<i64, f64>, ctx: &str) {
    let got = model(engine);
    assert_eq!(got.len(), expected.len(), "{ctx}: row count got {got:?}");
    for (rid, px) in expected {
        let g = got
            .get(rid)
            .unwrap_or_else(|| panic!("{ctx}: rid {rid} missing"));
        assert!(
            (g - px).abs() < 1e-9,
            "{ctx}: rid {rid} px got {g} want {px}"
        );
    }
}

fn expected_after_first_tx() -> BTreeMap<i64, f64> {
    let mut m = BTreeMap::new();
    for rid in 0..80i64 {
        if rid % 11 == 0 {
            continue;
        }
        let mut px = rid as f64;
        if rid % 13 == 0 {
            px += 1.25;
        }
        m.insert(rid, px);
    }
    m
}

async fn scenario(tier: &str) {
    let base = tempfile::tempdir().expect("tempdir");
    let hot = base.path().join("db");
    let warm = base.path().join("warm");
    let cold = base.path().join("cold");
    let tiers = || {
        vec![
            ("warm".to_string(), warm.clone()),
            ("cold".to_string(), cold.clone()),
        ]
    };

    let (engine, state) = open_manual(&hot, tiers(), Role::Leader, "leader");
    ok(&engine, CREATE);
    seed80(&engine);
    assert_eq!(model(&engine).len(), 80);

    let pg = start_pg(&engine, &state).await;
    // MOVE the day to the target tier (node-local, autocommit).
    pg.exec(&format!("MOVE PARTITION '{DAY}' TO TIER {tier}"))
        .await;

    // Core repro: explicit transaction DELETE + UPDATE, then COMMIT.
    pg.exec("BEGIN").await;
    pg.exec("DELETE FROM t WHERE rid % 11 = 0").await;
    pg.exec("UPDATE t SET px = px + 1.25 WHERE rid % 13 = 0")
        .await;
    pg.exec("COMMIT").await;

    let mut expected = expected_after_first_tx();
    assert_model(
        &engine,
        &expected,
        &format!("after explicit DELETE/UPDATE on {tier}"),
    );

    // Node must not be poisoned: another explicit-tx INSERT commits.
    pg.exec("BEGIN").await;
    pg.exec(&format!(
        "INSERT INTO t VALUES ('{DAY} 12:00:00', 'NEW', 999.5, 7, 1000, 'new')"
    ))
    .await;
    pg.exec("COMMIT").await;
    expected.insert(1000, 999.5);
    assert_model(&engine, &expected, "after explicit INSERT into moved date");

    // DDL + writes on the moved partition.
    pg.exec("ALTER TABLE t ADD COLUMN extra LONG").await;
    pg.exec(&format!(
        "INSERT INTO t (ts, sym, px, qty, rid, tag, extra) VALUES ('{DAY} 12:05:00', 'NEW2', 555.5, 8, 1001, 'new2', 77)"
    ))
    .await;
    expected.insert(1001, 555.5);
    assert_model(&engine, &expected, "after ALTER + INSERT");

    // SEAL then COMPRESS the moved partition, then explicit-tx DELETE
    // against the compressed generation in the non-hot tier.
    pg.exec(&format!("SEAL TABLE t FOR DATE '{DAY}'")).await;
    // COMPRESS refuses the newest still-open partition; close it via
    // the library path (the SQL SEAL above seals the generation).
    engine
        .close_partition("t", Date::new(2026, 3, 6).expect("day"))
        .expect("close_partition");
    pg.exec(&format!("COMPRESS TABLE t FOR DATE '{DAY}'")).await;
    assert_model(&engine, &expected, "after SEAL+COMPRESS");

    pg.exec("BEGIN").await;
    pg.exec("DELETE FROM t WHERE rid = 1000").await;
    pg.exec("COMMIT").await;
    expected.remove(&1000);
    assert_model(
        &engine,
        &expected,
        "after explicit DELETE on compressed moved partition",
    );

    // MOVE back to hot, then explicit-tx UPDATE there.
    pg.exec(&format!("MOVE PARTITION '{DAY}' TO TIER hot"))
        .await;
    pg.exec("BEGIN").await;
    pg.exec("UPDATE t SET px = px + 1 WHERE rid = 1001").await;
    pg.exec("COMMIT").await;
    expected.insert(1001, 556.5);
    assert_model(&engine, &expected, "after MOVE back to hot + UPDATE");

    // Restart: rows (and the ALTERed column) survive; verify-data clean.
    let extra_rows = text_rows(&engine, "SELECT rid, extra FROM t WHERE rid = 1001");
    assert_eq!(
        extra_rows,
        vec![vec![Some("1001".into()), Some("77".into())]]
    );
    pg.shutdown().await;
    drop(engine);
    drop(state);

    let (engine, state) = open_manual(&hot, tiers(), Role::Leader, "leader");
    assert_model(&engine, &expected, "after restart");
    let extra_rows = text_rows(&engine, "SELECT rid, extra FROM t WHERE rid = 1001");
    assert_eq!(
        extra_rows,
        vec![vec![Some("1001".into()), Some("77".into())]]
    );
    drop(engine);
    drop(state);

    let reports = esuyo_tsdb::verify_data_dir(&hot).expect("verify_data_dir");
    let mut partitions = 0usize;
    for (_, report) in &reports {
        partitions += 1;
        assert!(
            report.length_issues.is_empty() && report.wal_issues.is_empty(),
            "verify-data findings ({tier}): length={:?} wal={:?}",
            report.length_issues,
            report.wal_issues
        );
    }
    eprintln!("scenario {tier}: verify-data partitions examined N={partitions}");
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_tx_delete_update_insert_after_move_to_cold() {
    scenario("cold").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_tx_delete_update_insert_after_move_to_warm() {
    scenario("warm").await;
}

/// Replicated version: leader commits a TxDmlCommit (kind 38) for a
/// DELETE on a cold-moved partition; two replicas replay the leader
/// WAL manually, moving their own copy to cold before applying the
/// kind-38 record. Pre-fix the replica apply resolves the hot root
/// and fails ENOENT; post-fix both replicas converge to the leader.
#[tokio::test(flavor = "multi_thread")]
async fn replicated_delete_after_move_cold_manual_replay() {
    let base = tempfile::tempdir().expect("tempdir");
    let hot = base.path().join("leader-db");
    let cold = base.path().join("leader-cold");
    let tiers_leader = || vec![("cold".to_string(), cold.clone())];

    let (leader, lstate) = open_manual(&hot, tiers_leader(), Role::Leader, "leader");
    ok(&leader, CREATE);
    seed80(&leader);

    let pg = start_pg(&leader, &lstate).await;
    pg.exec(&format!("MOVE PARTITION '{DAY}' TO TIER cold"))
        .await;
    pg.exec("BEGIN").await;
    pg.exec("DELETE FROM t WHERE rid % 3 = 0").await;
    pg.exec("UPDATE t SET px = px + 2 WHERE rid % 5 = 0").await;
    pg.exec("COMMIT").await;
    pg.shutdown().await;

    let mut expected: BTreeMap<i64, f64> = BTreeMap::new();
    for rid in 0..80i64 {
        if rid % 3 == 0 {
            continue;
        }
        let mut px = rid as f64;
        if rid % 5 == 0 {
            px += 2.0;
        }
        expected.insert(rid, px);
    }
    assert_model(&leader, &expected, "leader after explicit tx on cold");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 10_000).expect("read leader wal");
    let txdml_idx = records
        .iter()
        .position(|r| matches!(r.kind, RecordKind::TxDmlCommit(_)))
        .expect("leader WAL must carry a TxDmlCommit record");
    eprintln!(
        "replicated: WAL records N={} txdml_idx={}",
        records.len(),
        txdml_idx
    );

    let day = Date::new(2026, 3, 6).expect("day");
    for replica_no in 0..2 {
        let rroot = base.path().join(format!("replica{replica_no}-db"));
        let rcold = base.path().join(format!("replica{replica_no}-cold"));
        let (replica, _rstate) = open_manual(
            &rroot,
            vec![("cold".to_string(), rcold.clone())],
            Role::Replica,
            &format!("replica{replica_no}"),
        );
        for rec in &records[..txdml_idx] {
            replica
                .apply_log_record(rec)
                .expect("replica pre-txdml replay");
        }
        // Node-local move on the replica, as a tier policy would do.
        let registry = replica.tier_registry().expect("replica tier registry");
        registry
            .move_date(day, "cold", MoveOptions::default())
            .expect("replica MOVE to cold");
        drop(registry);
        replica
            .apply_log_record(&records[txdml_idx])
            .expect("replica TxDmlCommit apply on cold partition");
        for rec in &records[txdml_idx + 1..] {
            replica
                .apply_log_record(rec)
                .expect("replica trailing replay");
        }
        assert_model(
            &replica,
            &expected,
            &format!("replica{replica_no} after replay"),
        );
    }
}
