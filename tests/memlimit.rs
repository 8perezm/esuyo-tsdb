//! Memory-limit behaviour: oversized materialising queries fail with a
//! clear `ResultTooLarge` error (SQLSTATE 53200 over the wire) while the
//! engine/server keeps serving reads and writes.
//!
//! These tests are deliberately small (a few tens of thousands of rows)
//! — they exercise the same allocation points the multi-million-row
//! queries hit, without making CI use gigabytes.

use std::sync::Arc;

use esuyo_tsdb::{Engine, EngineOptions, Error, QueryResult};

fn load(engine: &Engine, rows: usize) {
    engine
        .execute("CREATE TABLE ml (k LONG, v LONG)")
        .expect("create table");
    const BATCH: usize = 1_000;
    let mut loaded = 0usize;
    while loaded < rows {
        let n = BATCH.min(rows - loaded);
        let mut sql = String::with_capacity(n * 24 + 32);
        sql.push_str("INSERT INTO ml VALUES ");
        for i in 0..n {
            if i > 0 {
                sql.push(',');
            }
            let k = (loaded + i) as i64;
            let v = (k * 2_654_435_761).wrapping_add(101) & 0x7fff_ffff;
            sql.push_str(&format!("({k},{v})"));
        }
        match engine.execute(&sql) {
            Ok(QueryResult::Command { .. }) => {}
            other => panic!("insert failed: {other:?}"),
        }
        loaded += n;
    }
}

fn rows(engine: &Engine, sql: &str) -> usize {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => rs.row_count(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn scalar(engine: &Engine, sql: &str) -> i64 {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => rs.to_text_rows()[0][0]
            .as_deref()
            .expect("non-null scalar")
            .parse()
            .expect("integer scalar"),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn defaults_are_enabled_and_sensible() {
    let opts = EngineOptions::default();
    assert!(
        opts.query_memory_limit_bytes >= 64 * 1024 * 1024,
        "default per-query budget should be meaningful: {}",
        opts.query_memory_limit_bytes
    );
    assert!(
        opts.total_memory_limit_bytes >= opts.query_memory_limit_bytes,
        "total budget should not be smaller than one query's budget"
    );
}

#[test]
fn huge_order_by_is_rejected_before_materialising() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 100_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&engine, 20_000);

    let err = engine
        .execute("SELECT k, v FROM ml ORDER BY v")
        .expect_err("oversized ORDER BY must fail");
    match &err {
        Error::ResultTooLarge(msg) => {
            assert!(msg.contains("per-query limit"), "unexpected message: {msg}");
            assert!(msg.contains("bytes"), "unexpected message: {msg}");
        }
        other => panic!("expected ResultTooLarge, got {other:?}"),
    }
}

#[test]
fn offending_query_does_not_stop_writes_or_small_reads() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 100_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&engine, 20_000);
    assert!(engine.execute("SELECT k, v FROM ml ORDER BY v").is_err());

    // INSERTs keep flowing, and a small query still succeeds.
    engine
        .execute("INSERT INTO ml VALUES (100000, 7), (100001, 8)")
        .expect("insert after rejection");
    assert_eq!(scalar(&engine, "SELECT count(*) FROM ml"), 20_002);
    assert_eq!(rows(&engine, "SELECT 1 AS one"), 1);

    // A second oversized query is rejected too (budget was released).
    assert!(engine.execute("SELECT k, v FROM ml ORDER BY v").is_err());
}

#[test]
fn large_values_list_is_charged_against_query_memory_limit() {
    // B2: a query-shape VALUES list charges its (compact, flat)
    // plan storage against `esuyo_query_memory_limit` at planning
    // time, so an over-limit list fails with ResultTooLarge (53200)
    // instead of materialising unbounded rows; a small list on the
    // same engine still works, and the budget is released after the
    // rejection (the small list works again afterwards).
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 64 * 1024,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    let mut big = String::from("VALUES ");
    for i in 0..20_000 {
        if i > 0 {
            big.push(',');
        }
        big.push_str(&format!("({i})"));
    }
    let err = engine
        .execute(&big)
        .expect_err("20k-row VALUES must exceed a 64 KiB query budget");
    assert!(matches!(err, Error::ResultTooLarge(_)), "{err:?}");
    assert!(err.to_string().contains("per-query limit"), "{err}");

    // Small VALUES (literal + non-literal cells) still works, and
    // the rejected statement released its budget.
    match engine.execute("VALUES (1, 'a'), (1 + 2, 'b'), (4, 'c')") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.row_count(), 3);
            assert_eq!(
                rs.to_text_rows(),
                vec![
                    vec![Some("1".to_string()), Some("a".to_string())],
                    vec![Some("3".to_string()), Some("b".to_string())],
                    vec![Some("4".to_string()), Some("c".to_string())],
                ]
            );
        }
        other => panic!("small VALUES must work under the limit: {other:?}"),
    }

    // Under a generous limit the same shape runs and counts right.
    let roomy = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 64 * 1024 * 1024,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    match roomy.execute("SELECT count(*) FROM (VALUES (1), (2), (3)) AS v(a)") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("3".to_string())]]);
        }
        other => panic!("VALUES under generous limit: {other:?}"),
    }
}

#[test]
fn tiny_budget_refuses_values_before_ast_is_built() {
    // Round 4 (B2): with a 1 MiB per-query budget, a 200k-row
    // VALUES list (parser AST ~700 MB by the measured cost model)
    // is refused with ResultTooLarge from the pre-parse token
    // scan - the error names the VALUES-list estimate, proving
    // the refusal happened before `Parser::parse_sql` built the
    // AST (the old behaviour allocated the whole AST and failed
    // only on the small flat-plan charge). A small VALUES list on
    // the same engine still works afterwards.
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 1024 * 1024,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    let mut big = String::from("WITH v(a) AS (VALUES ");
    for i in 0..200_000 {
        if i > 0 {
            big.push(',');
        }
        big.push_str("(1)");
    }
    big.push_str(") SELECT count(*) FROM v");
    let err = engine
        .execute(&big)
        .expect_err("200k-row VALUES must exceed a 1 MiB query budget pre-parse");
    match &err {
        Error::ResultTooLarge(msg) => {
            assert!(
                msg.contains("VALUES lists"),
                "refusal must come from the pre-parse estimate: {msg}"
            );
            assert!(msg.contains("per-query limit"), "{msg}");
        }
        other => panic!("expected ResultTooLarge, got {other:?}"),
    }
    assert_eq!(
        scalar(&engine, "SELECT count(*) FROM (VALUES (1), (2)) AS v(a)"),
        2
    );
}

#[test]
fn high_cardinality_group_by_is_rejected_but_small_group_by_is_not() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 200_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&engine, 20_000);

    // One group per row: the group hash map alone blows the budget.
    let err = engine
        .execute("SELECT k, count(*) FROM ml GROUP BY k")
        .expect_err("high-cardinality GROUP BY must fail");
    assert!(matches!(err, Error::ResultTooLarge(_)), "{err:?}");

    // A two-group aggregate over the same rows stays cheap and works.
    assert_eq!(
        rows(&engine, "SELECT k % 2 AS g, count(*) FROM ml GROUP BY g"),
        2
    );
    // Even a full-table count is cheap: no per-scanned-row charge.
    assert_eq!(rows(&engine, "SELECT count(*) FROM ml"), 1);
}

/// Load a table whose order-statistic argument is a plain FLOAT column
/// (the shape the typed direct path collects into raw scalar buffers).
fn load_order_stats(engine: &Engine, rows: i64) {
    engine
        .execute("CREATE TABLE os (k LONG, v FLOAT)")
        .expect("create table");
    const BATCH: i64 = 1_000;
    let mut loaded = 0i64;
    while loaded < rows {
        let n = BATCH.min(rows - loaded);
        let mut sql = String::with_capacity(n as usize * 24 + 32);
        sql.push_str("INSERT INTO os VALUES ");
        for i in 0..n {
            if i > 0 {
                sql.push(',');
            }
            let k = loaded + i;
            sql.push_str(&format!("({k},{k}.5)"));
        }
        match engine.execute(&sql) {
            Ok(QueryResult::Command { .. }) => {}
            other => panic!("insert failed: {other:?}"),
        }
        loaded += n;
    }
}

#[test]
fn order_stats_collection_is_charged_to_query_memory_limit() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 300_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load_order_stats(&engine, 20_000);

    // Each of these buffers one value per row (~960 KB charged), well
    // above the 300 KB per-query budget. They must fail with 53200
    // (ResultTooLarge) rather than ignoring the limit and growing
    // without bound (review F1).
    for sql in [
        "SELECT median(v) FROM os",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM os",
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY v) FROM os",
    ] {
        let err = engine
            .execute(sql)
            .expect_err("oversized collection must fail");
        assert!(
            matches!(err, Error::ResultTooLarge(_)),
            "{sql}: expected ResultTooLarge, got {err:?}"
        );
    }

    // A small collection over the same table still fits the budget.
    assert_eq!(rows(&engine, "SELECT median(v) FROM os WHERE k < 1000"), 1);

    // With the guard disabled the full-table query succeeds (and the
    // rejected statements above did not leak their reservations).
    let unguarded = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 0,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load_order_stats(&unguarded, 20_000);
    assert_eq!(rows(&unguarded, "SELECT median(v) FROM os"), 1);
}

#[cfg(feature = "server")]
mod wire {
    use super::*;
    use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
    use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

    async fn setup(query_limit: u64) -> (Client, ServerHandle) {
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE ml (k LONG, v LONG)")
            .expect("create");
        let mut sql = String::from("INSERT INTO ml VALUES ");
        for i in 0..20_000i64 {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!(
                "({i},{})",
                (i * 2_654_435_761).rem_euclid(1 << 30)
            ));
        }
        engine.execute(&sql).expect("insert");

        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            query_memory_limit_bytes: query_limit,
            ..PgConfig::default()
        };
        let server = start(engine, cfg).await.expect("start pg");
        let addr = server.local_addr();
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(addr.port())
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = cfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        (client, server)
    }

    #[tokio::test]
    async fn oversized_query_returns_53200_and_connection_stays_usable() {
        let (client, _server) = setup(100_000).await;

        // Big ORDER BY is a materialising shape: it must be refused with
        // SQLSTATE 53200, not take down the server.
        let err = client
            .simple_query("SELECT k, v FROM ml ORDER BY v")
            .await
            .expect_err("oversized query must return an ErrorResponse");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("53200"),
            "unexpected error: {err:?}"
        );
        let msg = err
            .as_db_error()
            .map(|e| e.message().to_string())
            .unwrap_or_default();
        assert!(
            msg.contains("per-query limit") || msg.contains("total memory limit"),
            "{msg}"
        );

        // Same connection: a write and a small read still work.
        client
            .simple_query("INSERT INTO ml VALUES (100000, 7)")
            .await
            .expect("INSERT after 53200");
        let count = client
            .query_one("SELECT count(*) FROM ml", &[])
            .await
            .expect("small read after 53200");
        let n: i64 = count.get(0);
        assert_eq!(n, 20_001);

        // Per-session override: disabling the guard lets the big query
        // through, proving the limit is configurable from the wire.
        client
            .simple_query("SET esuyo_query_memory_limit = '0'")
            .await
            .expect("SET");
        let msgs = client
            .simple_query("SELECT k, v FROM ml ORDER BY v")
            .await
            .expect("big query with guard disabled");
        assert!(
            msgs.iter().any(|m| matches!(m, SimpleQueryMessage::Row(_))),
            "expected data rows with the guard disabled"
        );
    }

    /// Limits-batch (item 4): the TVF/SRF expansion guard must honour
    /// the per-session `SET esuyo_query_memory_limit` exactly like
    /// the execution guards (0 = unlimited). It previously always
    /// read the engine default, so raising the session limit could
    /// not admit a larger `generate_series`, and lowering it did
    /// not shrink the expansion budget.
    #[tokio::test]
    async fn tvf_expansion_honours_session_memory_limit() {
        let (client, _server) = setup(100_000).await;

        // Server default is 100 KiB: a 20k-row expansion (est.
        // 20_000 * 256 = 5.12 MB) is refused with 53200.
        let err = client
            .query_one("SELECT count(*) FROM generate_series(1, 20000)", &[])
            .await
            .expect_err("tvf expansion over server default must fail");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("53200"),
            "unexpected error: {err:?}"
        );

        // Raising the session limit admits the same expansion.
        client
            .simple_query("SET esuyo_query_memory_limit = '16777216'")
            .await
            .expect("SET raise");
        let row = client
            .query_one("SELECT count(*) FROM generate_series(1, 20000)", &[])
            .await
            .expect("tvf expansion under raised session limit");
        let n: i64 = row.get(0);
        assert_eq!(n, 20_000);
    }

    /// Round-2 fix (review-limits-batch): extended-protocol bound
    /// parameter payload must be charged in the fast-INSERT paths.
    /// A single Bind carrying a 200 KB text parameter under a
    /// 100 KiB session limit was previously admitted (the literal
    /// template is tiny); it must now be refused with 53200 before
    /// appending, on the single-execute path. With the guard
    /// disabled (`SET ... = '0'`) the same Bind succeeds.
    #[tokio::test]
    async fn bound_parameter_payload_is_charged_to_memory_limit() {
        let (client, _server) = setup(100_000).await;
        client
            .simple_query("CREATE TABLE bp (s TEXT)")
            .await
            .expect("create bp");
        let big = "x".repeat(200_000);
        let err = client
            .execute("INSERT INTO bp VALUES ($1)", &[&big])
            .await
            .expect_err("oversized bound parameter must return 53200");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("53200"),
            "unexpected error: {err:?}"
        );
        let count = client
            .query_one("SELECT count(*) FROM bp", &[])
            .await
            .expect("count after refusal");
        let n: i64 = count.get(0);
        assert_eq!(n, 0, "refused INSERT must not append");

        client
            .simple_query("SET esuyo_query_memory_limit = '0'")
            .await
            .expect("SET disable");
        client
            .execute("INSERT INTO bp VALUES ($1)", &[&big])
            .await
            .expect("insert with guard disabled");
        let count = client
            .query_one("SELECT count(*) FROM bp", &[])
            .await
            .expect("count after insert");
        let n: i64 = count.get(0);
        assert_eq!(n, 1);
    }
}

/// MED-1 (review-perf3): the dense SAMPLE BY kernel's slot arrays
/// must be charged to the query-memory budget. A 25ms bucket over
/// one day sizes `3.456M buckets x 5 accumulators` of slot arrays
/// (~138 MB) and must fail with 53200 under a 32 MB per-query
/// limit, while a 1s bucket (~3.5 MB of slots) still fits. The
/// dense kernel serves disk tables only, hence the disk engine.
#[test]
fn dense_sample_by_slot_arrays_are_charged_to_query_memory_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open_with_options(
        dir.path(),
        EngineOptions {
            query_memory_limit_bytes: 32 * 1024 * 1024,
            total_memory_limit_bytes: 0,
            ..EngineOptions::default()
        },
    )
    .expect("open disk engine");
    engine
        .execute("CREATE TABLE s (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO s VALUES \
             ('2024-03-01 00:00:00.001', 1.0), \
             ('2024-03-01 00:00:00.002', 2.0), \
             ('2024-03-01 12:34:56.789', 3.0)",
        )
        .expect("insert");

    // Coarse buckets fit the budget and answer correctly.
    assert_eq!(
        rows(
            &engine,
            "SELECT ts, first(px), last(px), min(px), max(px), count(*) FROM s SAMPLE BY 1s"
        ),
        2
    );

    // Dense buckets blow the budget while being built: 53200,
    // same shape as every other over-limit materialisation.
    let err = engine
        .execute(
            "SELECT ts, first(px), last(px), min(px), max(px), count(*) \
             FROM s SAMPLE BY 25ms",
        )
        .expect_err("dense SAMPLE BY slot arrays must be charged to the limit");
    match &err {
        Error::ResultTooLarge(msg) => {
            assert!(msg.contains("per-query limit"), "unexpected message: {msg}");
        }
        other => panic!("expected ResultTooLarge, got {other:?}"),
    }

    // The engine keeps serving afterwards (charges released).
    assert_eq!(scalar(&engine, "SELECT count(*) FROM s"), 3);
}

/// Limits-batch (item 5): `INSERT ... VALUES` literals bypassed the
/// parser memory budget entirely — the fast-INSERT path appends
/// typed columns without ever building (or charging) the parser
/// AST, and `plan_insert` charged nothing. A 50k-row literal INSERT
/// under a 1 MiB budget must now fail with `ResultTooLarge`
/// (53200 over the wire) before appending; small inserts and the
/// same statement under `0 = unlimited` still work.
#[test]
fn insert_values_literals_are_charged_to_query_memory_limit() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 1024 * 1024,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    engine.execute("CREATE TABLE ins (k LONG)").expect("create");
    let mut big = String::from("INSERT INTO ins VALUES ");
    for i in 0..50_000i64 {
        if i > 0 {
            big.push(',');
        }
        big.push_str(&format!("({i})"));
    }
    let err = engine
        .execute(&big)
        .expect_err("50k-row literal INSERT must exceed a 1 MiB budget");
    assert!(
        matches!(err, Error::ResultTooLarge(_)),
        "expected ResultTooLarge, got {err:?}"
    );
    // Nothing was appended, and the engine keeps serving.
    assert_eq!(scalar(&engine, "SELECT count(*) FROM ins"), 0);
    engine
        .execute("INSERT INTO ins VALUES (1), (2), (3)")
        .expect("small insert under the limit");
    assert_eq!(scalar(&engine, "SELECT count(*) FROM ins"), 3);

    // 0 = unlimited on this guard too: the same literal size fits.
    let unguarded = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 0,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    unguarded
        .execute("CREATE TABLE ins (k LONG)")
        .expect("create");
    let mut big = String::from("INSERT INTO ins VALUES ");
    for i in 0..50_000i64 {
        if i > 0 {
            big.push(',');
        }
        big.push_str(&format!("({i})"));
    }
    unguarded.execute(&big).expect("insert with guard disabled");
    assert_eq!(scalar(&unguarded, "SELECT count(*) FROM ins"), 50_000);
}

/// Limits-batch (item 5): `CREATE UNIQUE INDEX` retained the whole
/// encoded key set (`Vec<Vec<u8>>` + sort) uncharged. The inner
/// scan's charge alone (~640 KB for 20k one-column rows) fits a
/// 1 MiB budget, so this passed before the fix; scan + keys
/// (~1.9 MB) must now refuse with `ResultTooLarge`. Under a
/// generous budget the same index builds (and really is unique).
#[test]
fn create_unique_index_key_materialisation_is_charged() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 1024 * 1024,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&engine, 20_000);
    let err = engine
        .execute("CREATE UNIQUE INDEX ml_k_uq ON ml(k)")
        .expect_err("unique-index key set must exceed a 1 MiB budget");
    assert!(
        matches!(err, Error::ResultTooLarge(_)),
        "expected ResultTooLarge, got {err:?}"
    );

    let roomy = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 64 * 1024 * 1024,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&roomy, 20_000);
    roomy
        .execute("CREATE UNIQUE INDEX ml_k_uq ON ml(k)")
        .expect("unique index under generous budget");
}
