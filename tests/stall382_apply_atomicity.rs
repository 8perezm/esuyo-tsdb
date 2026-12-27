//! #382 round 11: DELETE/UPDATE apply publication is two-phase —
//! prepare (fsync + verify + stage) every partition in parallel, then
//! flip pointers only after ALL prepares succeeded. A failure in any
//! partition must flip NO pointer, and online backup must refuse a
//! node whose apply state is poisoned. Scenario: reviewer NO-GO
//! (review-stall5-382 P2), adapted with the fixed expectations
//! (0 flipped, backup refused).
//!
//! Ordering checks for the standalone DELETE path and the COPY path
//! (blocked partition dir -> statement fails, nothing published).

#![cfg(feature = "server")]

use std::sync::Arc;

use esuyo_tsdb::ops::{backup_online, OnlineBackupOptions};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value};

const DATES: usize = 6;

fn leader(root: &std::path::Path) -> Arc<Engine> {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ack_mode: AckMode::Local,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(state),
        ..EngineOptions::default()
    };
    Arc::new(Engine::open_with_options(root, opts).expect("engine"))
}

fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    let rows: Vec<String> = (0..DATES)
        .flat_map(|d| {
            (0..10).map(move |i| format!("('2026-12-{:02} 10:00:{i:02}', 'S', {i})", d + 1))
        })
        .collect();
    engine
        .execute(&format!("INSERT INTO trades VALUES {}", rows.join(", ")))
        .expect("seed");
}

fn count(engine: &Engine, where_clause: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM trades WHERE {where_clause}");
    match engine.execute(&sql).expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

/// Partition roots under `<root>/<date>/trades`, excluding the empty
/// epoch partition (1970.01.01).
fn partition_roots(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut roots = Vec::new();
    for entry in std::fs::read_dir(root).expect("root entries") {
        let entry = entry.expect("entry");
        if entry.file_name() == "1970.01.01" {
            continue;
        }
        let trades = entry.path().join("trades");
        if trades.is_dir() {
            roots.push(trades);
        }
    }
    roots.sort();
    roots
}

#[cfg(unix)]
#[test]
fn failed_apply_flips_no_pointer_and_backup_refuses_poisoned_node_382() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader(dir.path());
    seed(&engine);
    let roots = partition_roots(dir.path());
    assert_eq!(roots.len(), DATES, "partition roots: {roots:?}");
    let blocked = roots[0].clone();
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o555))
        .expect("block one partition dir");
    let result = engine.execute("DELETE FROM trades WHERE px = 3");
    assert!(
        result.is_err(),
        "DELETE must fail when one partition cannot stage"
    );
    // Two-phase publication: NO pointer may be flipped.
    let flipped = roots.iter().filter(|r| r.join(".deleted").exists()).count();
    assert_eq!(
        flipped,
        0,
        "partial publication leaked: {flipped} of {} pointers flipped on failure",
        DATES - 1
    );
    // A poisoned node must REFUSE online backup (it must not certify or
    // copy a mixed live tree).
    let backup_parent = tempfile::tempdir().expect("backup tempdir");
    let backup_dest = backup_parent.path().join("backup");
    let backup = backup_online(&engine, &backup_dest, &OnlineBackupOptions::default());
    match &backup {
        Err(e) => assert!(
            format!("{e}").contains("poison"),
            "refusal must name the apply poison, got: {e}"
        ),
        Ok(report) => panic!("backup of a poisoned node must be refused, got {report:?}"),
    }
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o755))
        .expect("restore partition dir");
    drop(engine);
    // Restart replay re-applies the retained record and converges.
    let engine = leader(dir.path());
    assert_eq!(
        count(&engine, "px = 3"),
        0,
        "replay must complete the delete"
    );
    assert_eq!(
        count(&engine, "px >= 0"),
        54,
        "exact row count after convergence"
    );
    // And backup works again on the converged node.
    let report = backup_online(&engine, &backup_dest, &OnlineBackupOptions::default())
        .expect("backup after convergence");
    assert!(report.files > 0, "backup report: {report:?}");
}

/// Standalone DELETE (journal mode): staging happens before the
/// marker, so a blocked partition must fail the statement with no
/// pointer flipped and no rows deleted.
#[cfg(unix)]
#[test]
fn standalone_delete_blocked_partition_flips_nothing_382() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("standalone engine");
    seed(&engine);
    let roots = partition_roots(dir.path());
    assert_eq!(roots.len(), DATES, "partition roots: {roots:?}");
    let blocked = roots[0].clone();
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o555))
        .expect("block one partition dir");
    let result = engine.execute("DELETE FROM trades WHERE px = 3");
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o755))
        .expect("restore partition dir");
    assert!(
        result.is_err(),
        "standalone DELETE must fail on the blocked partition"
    );
    let flipped = roots.iter().filter(|r| r.join(".deleted").exists()).count();
    assert_eq!(
        flipped, 0,
        "standalone DELETE flipped {flipped} pointers on failure"
    );
    assert_eq!(
        count(&engine, "px = 3"),
        DATES as i64,
        "no rows deleted in memory"
    );
    drop(engine);
    let engine = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        count(&engine, "px = 3"),
        DATES as i64,
        "no rows deleted after restart"
    );
    assert_eq!(count(&engine, "px >= 0"), 60);
}

/// COPY ordering: segment bytes are fsynced before the journal
/// COMMIT that publishes them. With one partition dir blocked, the
/// COPY must fail and publish nothing.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn copy_blocked_partition_publishes_nothing_382() {
    use std::os::unix::fs::PermissionsExt;

    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
    use futures::SinkExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("standalone engine"));
    seed(&engine);
    let roots = partition_roots(dir.path());
    assert_eq!(roots.len(), DATES, "partition roots: {roots:?}");
    let blocked = roots[0].clone();
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o555))
        .expect("block one partition dir");

    let server = pg_start(
        Arc::clone(&engine),
        PgConfig {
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
    const DATA: &str = "2026-12-01 13:00:00\tC\t7\n2026-12-02 13:00:00\tC\t7\n\
        2026-12-03 13:00:00\tC\t7\n2026-12-04 13:00:00\tC\t7\n\
        2026-12-05 13:00:00\tC\t7\n2026-12-06 13:00:00\tC\t7\n";
    let data = DATA;
    let copy_result = async {
        let sink = client
            .copy_in::<_, bytes::Bytes>("COPY trades FROM STDIN")
            .await?;
        tokio::pin!(sink);
        sink.send(bytes::Bytes::from(data.as_bytes())).await?;
        sink.finish().await
    }
    .await;
    drop(client);
    let _ = connection.await;
    server.shutdown().await;
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o755))
        .expect("restore partition dir");
    assert!(
        copy_result.is_err(),
        "COPY into a blocked partition must fail, got {copy_result:?}"
    );
    assert_eq!(
        count(&engine, "sym = 'C'"),
        0,
        "blocked COPY published rows"
    );
    assert_eq!(count(&engine, "px >= 0"), 60, "seed rows intact");
}
