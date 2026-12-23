//! Issue #360: TEXT var-column corruption after a committed explicit
//! transaction with a multi-date INSERT followed by plain INSERTs into
//! the same dates (the auto-seal tail merge copied dictionary-reference
//! records verbatim into a differently laid-out blob), and PITR
//! restores returning wrong tag values. The deterministic unit proof
//! for the tail merge itself is `merge_tail_expands_text_var_references`
//! in `src/cluster.rs`; these tests drive the shrunk seed-69 plan and
//! a PITR restore through a real pgwire session (the same surface the
//! hunt harness used) plus the public ops surface.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::ops::{archive_wal_segments, backup_online, restore_backup_until};
use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role};
use tokio_postgres::{Client, Config, NoTls};

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn all_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text_rows(
        engine,
        "SELECT ts, sym, px, qty, rid, tag FROM t ORDER BY rid",
    )
}

async fn start_pg(engine: Arc<Engine>) -> (Client, ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("start");
    let addr = server.local_addr();
    let mut ccfg = Config::new();
    ccfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo")
        .application_name("text_var_360");
    let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, server)
}

async fn sql(client: &Client, text: &str) {
    client
        .simple_query(text)
        .await
        .unwrap_or_else(|e| panic!("statement failed: {text}\nerror: {e}"));
}

async fn rid_tags(client: &Client) -> Vec<(String, String)> {
    let msgs = client
        .simple_query("SELECT rid, tag FROM t ORDER BY rid")
        .await
        .expect("select rid/tag");
    msgs.into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some((
                r.get(0).expect("rid").to_string(),
                r.get(1).expect("tag").to_string(),
            )),
            _ => None,
        })
        .collect()
}

const CREATE_T: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, \
    qty LONG, rid LONG, tag TEXT) CLUSTER BY (sym)";

const EXPECTED_TAGS: &[(&str, &str)] = &[
    ("9", "t9"),
    ("10", "t10"),
    ("11", "t11"),
    ("12", "t12"),
    ("22", "t9"),
    ("23", "t10"),
    ("24", "t11"),
    ("25", "t12"),
    ("26", "t0"),
    ("27", "t1"),
    ("28", "t2"),
];

/// The shrunk seed-69 plan (`hunt356.py replay --plan evidence/shrunk69.json`):
/// one explicit transaction (UPDATE, multi-date INSERT, UPDATE), then two
/// plain multi-date INSERTs reusing tag values across dates. Returns the
/// WAL seq observed mid-transaction (staged, pre-commit).
async fn run_seed69(client: &Client) {
    sql(client, "BEGIN").await;
    sql(client, "UPDATE t SET qty = qty + 1 WHERE rid % 3 = 2").await;
    sql(
        client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-08 14:03:57', 'MSFT', 2.25, 9, 9, 't9'), \
         ('2026-03-07 10:10:10', 'GOOG', 2.5, 10, 10, 't10'), \
         ('2026-03-09 11:17:23', 'X', 2.75, 11, 11, 't11'), \
         ('2026-03-09 12:24:36', 'AAPL', 3.0, 12, 12, 't12')",
    )
    .await;
    sql(client, "UPDATE t SET qty = qty + 1 WHERE rid % 5 = 2").await;
    sql(client, "COMMIT").await;
    sql(
        client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-09 12:34:46', 'GOOG', 5.5, 22, 22, 't9'), \
         ('2026-03-06 13:41:59', 'X', 5.75, 23, 23, 't10')",
    )
    .await;
    sql(
        client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-09 14:48:12', 'AAPL', 6.0, 24, 24, 't11'), \
         ('2026-03-10 10:55:25', 'MSFT', 6.25, 25, 25, 't12'), \
         ('2026-03-09 11:02:38', 'GOOG', 6.5, 26, 26, 't0'), \
         ('2026-03-10 12:09:51', 'X', 6.75, 27, 27, 't1'), \
         ('2026-03-10 13:16:04', 'AAPL', 7.0, 28, 28, 't2')",
    )
    .await;
}

#[tokio::test]
async fn seed69_plan_reads_exact_after_auto_seal_and_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Arc::new(Engine::open(&root).expect("open"));
        ok(&engine, CREATE_T);
        let (client, _srv) = start_pg(Arc::clone(&engine)).await;
        run_seed69(&client).await;
        // The 2026-03-10 rows trigger the background auto-seal of the
        // older partitions; the 2026-03-09 seal is the one whose tail
        // merge corrupted the tag pair on the unfixed code.
        let part = root.join("2026.03.09").join("t");
        let _ = esuyo_tsdb::bg_seal::wait_for_seal(
            &part,
            esuyo_tsdb::Date::parse("2026.03.09").expect("date"),
            Duration::from_secs(15),
        );
        let _ = esuyo_tsdb::bg_seal::wait_all_settled_bounded(&root, Duration::from_secs(15));
        let got = rid_tags(&client).await;
        let want: Vec<(String, String)> = EXPECTED_TAGS
            .iter()
            .map(|(r, t)| (r.to_string(), t.to_string()))
            .collect();
        assert_eq!(
            got, want,
            "seed-69 rows must read byte-exact after the auto-seal (N=11)"
        );
        drop(client);
    }
    // Restart exact: reopening the same tree re-validates every pair.
    let engine = Engine::open(&root).expect("reopen");
    let rows = text_rows(&engine, "SELECT rid, tag FROM t ORDER BY rid");
    let got: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r[0].clone().expect("rid"), r[1].clone().expect("tag")))
        .collect();
    let want: Vec<(String, String)> = EXPECTED_TAGS
        .iter()
        .map(|(r, t)| (r.to_string(), t.to_string()))
        .collect();
    assert_eq!(got, want, "seed-69 rows must read byte-exact after restart");
}

fn repl_leader(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "leader-text-var-360".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

#[tokio::test]
async fn pitr_restores_text_var_byte_exact_inside_and_after_tx() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let data = root.join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-06 10:00:00', 'AAPL', 1.0, 1, 1, 'base1'), \
         ('2026-03-07 10:00:00', 'MSFT', 2.0, 2, 2, 'base2')",
    );

    let backup = root.join("backup");
    let report = backup_online(&leader, &backup, &Default::default()).expect("base backup");
    let base_seq = report.wal_seq.expect("base wal_seq");
    let base_rows = all_rows(&leader);

    let (client, _srv) = start_pg(Arc::clone(&leader)).await;
    sql(&client, "BEGIN").await;
    let inside_tx_seq = state.applied_seq();
    sql(&client, "UPDATE t SET qty = qty + 1 WHERE rid % 3 = 2").await;
    sql(
        &client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-08 14:03:57', 'MSFT', 2.25, 9, 9, 't9'), \
         ('2026-03-07 10:10:10', 'GOOG', 2.5, 10, 10, 't10'), \
         ('2026-03-09 11:17:23', 'X', 2.75, 11, 11, 't11'), \
         ('2026-03-09 12:24:36', 'AAPL', 3.0, 12, 12, 't12')",
    )
    .await;
    sql(&client, "UPDATE t SET qty = qty + 1 WHERE rid % 5 = 2").await;
    sql(&client, "COMMIT").await;
    let after_tx_seq = state.applied_seq();
    assert!(
        after_tx_seq > inside_tx_seq && inside_tx_seq >= base_seq,
        "tx must advance the WAL past the base seq"
    );
    let after_tx_rows = all_rows(&leader);

    // Plain inserts reusing tag values, crossing into a newer date.
    sql(
        &client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-09 12:34:46', 'GOOG', 5.5, 22, 22, 't9'), \
         ('2026-03-09 14:48:12', 'AAPL', 6.0, 24, 24, 't11'), \
         ('2026-03-10 10:55:25', 'MSFT', 6.25, 25, 25, 't12')",
    )
    .await;
    let after_seq = state.applied_seq();
    let expected_all = all_rows(&leader);
    drop(client);

    let archive = root.join("wal-archive");
    let copied = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
    assert!(copied.copied > 0, "archive copied nothing");

    // Inside the transaction: staged rows stay invisible.
    let pitr_in = root.join("pitr-inside");
    restore_backup_until(&backup, &pitr_in, &archive, inside_tx_seq)
        .expect("pitr to inside-tx seq");
    let engine = Engine::open(&pitr_in).expect("open pitr-inside");
    assert_eq!(
        all_rows(&engine),
        base_rows,
        "PITR inside the tx must show exactly the base state"
    );
    drop(engine);

    // After the transaction commits: every column byte-exact.
    let pitr_tx = root.join("pitr-after-tx");
    restore_backup_until(&backup, &pitr_tx, &archive, after_tx_seq).expect("pitr to after-tx seq");
    let engine = Engine::open(&pitr_tx).expect("open pitr-after-tx");
    assert_eq!(
        all_rows(&engine),
        after_tx_rows,
        "PITR after the tx must restore every column byte-exact"
    );
    drop(engine);

    // After the follow-up plain inserts: still byte-exact.
    let pitr_all = root.join("pitr-all");
    restore_backup_until(&backup, &pitr_all, &archive, after_seq).expect("pitr to final seq");
    let engine = Engine::open(&pitr_all).expect("open pitr-all");
    assert_eq!(
        all_rows(&engine),
        expected_all,
        "PITR to the final seq must restore every column byte-exact"
    );
}
