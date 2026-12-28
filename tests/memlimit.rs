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
    // (B2): with a 1 MiB per-query budget, a 200k-row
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

    /// fix: extended-protocol bound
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

    /// Operator-set safety ceiling: the engine options and the wire
    /// config carry the same operator limit so both layers agree.
    /// Roles are created on the engine before the server starts;
    /// trust login as `plain` (NOSUPERUSER) exercises the gate.
    async fn setup_roles(
        query_limit: u64,
        result_limit: u64,
    ) -> (std::net::SocketAddr, ServerHandle) {
        let engine = Arc::new(Engine::in_memory_with_options(EngineOptions {
            query_memory_limit_bytes: query_limit,
            // Round 2: the engine needs the same result-limit
            // operator ceiling the wire config carries, so ALTER
            // ROLE validation can enforce it (mirrors esuyo-server).
            result_memory_limit_bytes: result_limit,
            total_memory_limit_bytes: 0,
            ..EngineOptions::default()
        }));
        engine
            .execute("CREATE TABLE ml (k LONG, v LONG)")
            .expect("create");
        // Chunked loads stay under a small operator query budget.
        for chunk_start in (0..20_000i64).step_by(500) {
            let mut sql = String::from("INSERT INTO ml VALUES ");
            for i in 0..500i64 {
                let k = chunk_start + i;
                if i > 0 {
                    sql.push(',');
                }
                sql.push_str(&format!(
                    "({k},{})",
                    (k * 2_654_435_761).rem_euclid(1 << 30)
                ));
            }
            engine.execute(&sql).expect("insert chunk");
        }
        engine
            .execute("CREATE ROLE plain LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
            .expect("create plain");
        engine
            .execute("GRANT SELECT ON ml TO plain")
            .expect("grant plain");
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            query_memory_limit_bytes: query_limit,
            result_memory_limit_bytes: result_limit,
            ..PgConfig::default()
        };
        let server = start(engine, cfg).await.expect("start pg");
        (server.local_addr(), server)
    }

    async fn connect_as(addr: std::net::SocketAddr, user: &str) -> Client {
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(addr.port())
            .user(user)
            .dbname("esuyo");
        let (client, connection) = cfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    async fn err_code_msg(client: &Client, sql: &str) -> (Option<String>, String) {
        match client.simple_query(sql).await {
            Ok(_) => (None, String::new()),
            Err(e) => (
                e.code().map(|c| c.code().to_string()),
                e.as_db_error()
                    .map(|d| d.message().to_string())
                    .unwrap_or_default(),
            ),
        }
    }

    async fn show_limit(client: &Client) -> String {
        let row = client
            .query_one("SHOW esuyo_query_memory_limit", &[])
            .await
            .expect("show");
        row.get::<_, String>(0)
    }

    async fn big_query_code(client: &Client) -> Option<String> {
        match client.simple_query("SELECT k, v FROM ml ORDER BY v").await {
            Ok(_) => None,
            Err(e) => e.code().map(|c| c.code().to_string()),
        }
    }

    #[tokio::test]
    async fn plain_user_cannot_raise_or_disable_query_memory_limit() {
        let (addr, _server) = setup_roles(100_000, 0).await;
        let plain = connect_as(addr, "plain").await;

        for sql in [
            "SET esuyo_query_memory_limit = '0'",
            "SET esuyo_query_memory_limit = '999999999'",
        ] {
            let (code, msg) = err_code_msg(&plain, sql).await;
            assert_eq!(code.as_deref(), Some("42501"), "{sql} must be 42501: {msg}");
            assert!(
                msg.contains("permission denied to set parameter \"esuyo_query_memory_limit\""),
                "{sql}: unexpected message: {msg}"
            );
            assert_eq!(show_limit(&plain).await, "100000", "{sql} must not store");
            assert_eq!(
                big_query_code(&plain).await.as_deref(),
                Some("53200"),
                "{sql} must not admit the oversized query"
            );
        }

        // Lowering is allowed, and RESET / TO DEFAULT restore the
        // operator value.
        plain
            .simple_query("SET esuyo_query_memory_limit = '50000'")
            .await
            .expect("plain may lower");
        assert_eq!(show_limit(&plain).await, "50000");
        plain
            .simple_query("RESET esuyo_query_memory_limit")
            .await
            .expect("reset");
        assert_eq!(show_limit(&plain).await, "100000");
        plain
            .simple_query("SET esuyo_query_memory_limit = '60000'")
            .await
            .expect("lower again");
        plain
            .simple_query("SET esuyo_query_memory_limit TO DEFAULT")
            .await
            .expect("to default");
        assert_eq!(show_limit(&plain).await, "100000");
        plain
            .simple_query("SET esuyo_query_memory_limit = '70000'")
            .await
            .expect("lower again");
        plain.simple_query("DISCARD ALL").await.expect("discard");
        assert_eq!(show_limit(&plain).await, "100000");
    }

    #[tokio::test]
    async fn plain_user_cannot_raise_via_set_local_tx_startup_or_set_config() {
        let (addr, _server) = setup_roles(100_000, 0).await;
        let plain = connect_as(addr, "plain").await;

        // SET LOCAL outside a transaction: PostgreSQL checks the
        // permission before the outside-block warning.
        let (code, _) = err_code_msg(&plain, "SET LOCAL esuyo_query_memory_limit = '0'").await;
        assert_eq!(code.as_deref(), Some("42501"));

        // SET LOCAL inside a transaction.
        plain.simple_query("BEGIN").await.expect("begin");
        let (code, msg) = err_code_msg(&plain, "SET LOCAL esuyo_query_memory_limit = '0'").await;
        assert_eq!(code.as_deref(), Some("42501"), "SET LOCAL raise: {msg}");
        // The error aborts the block (25P02 for further commands);
        // after ROLLBACK the operator limit applies again.
        plain.simple_query("ROLLBACK").await.expect("rollback");
        assert_eq!(show_limit(&plain).await, "100000");
        assert_eq!(big_query_code(&plain).await.as_deref(), Some("53200"));

        // Plain SET inside a transaction, then ROLLBACK.
        plain.simple_query("BEGIN").await.expect("begin");
        let (code, _) = err_code_msg(&plain, "SET esuyo_query_memory_limit = '0'").await;
        assert_eq!(code.as_deref(), Some("42501"));
        plain.simple_query("ROLLBACK").await.expect("rollback");
        assert_eq!(show_limit(&plain).await, "100000");

        // set_config(...) in a SELECT.
        let (code, msg) = err_code_msg(
            &plain,
            "SELECT set_config('esuyo_query_memory_limit', '0', false)",
        )
        .await;
        assert_eq!(code.as_deref(), Some("42501"), "set_config: {msg}");
        assert_eq!(big_query_code(&plain).await.as_deref(), Some("53200"));

        // Extended protocol SET.
        let err = plain
            .execute("SET esuyo_query_memory_limit = '0'", &[])
            .await
            .expect_err("extended SET raise must fail");
        assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");

        // ALTER ROLE ... SET naming the safety limit.
        let (code, _) = err_code_msg(
            &plain,
            "ALTER ROLE plain SET esuyo_query_memory_limit = '0'",
        )
        .await;
        assert_eq!(code.as_deref(), Some("42501"), "ALTER ROLE SET raise");

        // Startup packet options.
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(addr.port())
            .user("plain")
            .dbname("esuyo")
            .options("-c esuyo_query_memory_limit=0");
        let (startup_client, connection) = cfg.connect(NoTls).await.expect("startup connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        assert_eq!(show_limit(&startup_client).await, "100000");
        assert_eq!(
            big_query_code(&startup_client).await.as_deref(),
            Some("53200")
        );
    }

    /// #171: `set_config('esuyo_query_memory_limit', ...)` compares
    /// against the OPERATOR ceiling, not the session's current
    /// (possibly lowered) statement guard. Raising back up to a
    /// value still at or below the operator limit is allowed;
    /// anything above it (or `0`) is 42501.
    #[tokio::test]
    async fn set_config_memory_limit_compares_against_operator_ceiling() {
        let (addr, _server) = setup_roles(100_000, 0).await;
        let plain = connect_as(addr, "plain").await;

        plain
            .simple_query("SET esuyo_query_memory_limit = '50000'")
            .await
            .expect("plain may lower");
        assert_eq!(show_limit(&plain).await, "50000");

        // 80000 is above the current 50000 guard but below the
        // 100000 operator ceiling: must be allowed (#171).
        plain
            .simple_query("SELECT set_config('esuyo_query_memory_limit', '80000', false)")
            .await
            .expect("set_config up to the operator ceiling must succeed");
        assert_eq!(show_limit(&plain).await, "80000");
        let rows = plain
            .query("SELECT current_setting('esuyo_query_memory_limit')", &[])
            .await
            .expect("current_setting");
        assert_eq!(rows[0].get::<_, String>(0), "80000");

        // Above the operator ceiling (and disabling) stay refused.
        let (code, msg) = err_code_msg(
            &plain,
            "SELECT set_config('esuyo_query_memory_limit', '200000', false)",
        )
        .await;
        assert_eq!(code.as_deref(), Some("42501"), "above ceiling: {msg}");
        let (code, msg) = err_code_msg(
            &plain,
            "SELECT set_config('esuyo_query_memory_limit', '0', false)",
        )
        .await;
        assert_eq!(code.as_deref(), Some("42501"), "disable: {msg}");
        assert_eq!(
            show_limit(&plain).await,
            "80000",
            "refusals leave the value unchanged"
        );

        // RESET forgets the set_config value as well (#176 store).
        plain
            .simple_query("RESET esuyo_query_memory_limit")
            .await
            .expect("reset");
        assert_eq!(show_limit(&plain).await, "100000");
    }

    /// #513: `ALTER ROLE ... SET` of the esuyo memory/precision limits
    /// must take effect at the next login (stored per-role, seeded
    /// into the new session), never be accepted and ignored.
    /// `RESET` removes the stored value; an invalid value is refused
    /// rather than stored-and-ignored.
    #[tokio::test]
    async fn alter_role_limits_apply_at_login() {
        let (addr, _server) = setup_roles(100_000, 200_000).await;
        let admin = connect_as(addr, "esuyo").await;

        admin
            .simple_query("ALTER ROLE plain SET esuyo_query_memory_limit = '50000'")
            .await
            .expect("alter role set query limit");
        admin
            .simple_query("ALTER ROLE plain SET esuyo_result_memory_limit = '60000'")
            .await
            .expect("alter role set result limit");
        admin
            .simple_query("ALTER ROLE plain SET esuyo_timestamp_precision = 9")
            .await
            .expect("alter role set precision");

        let plain = connect_as(addr, "plain").await;
        assert_eq!(
            show_limit(&plain).await,
            "50000",
            "role query limit seeded at login"
        );
        let row = plain
            .query_one("SHOW esuyo_result_memory_limit", &[])
            .await
            .expect("show result limit");
        assert_eq!(
            row.get::<_, String>(0),
            "60000",
            "role result limit seeded at login"
        );
        let row = plain
            .query_one("SHOW esuyo_timestamp_precision", &[])
            .await
            .expect("show precision");
        assert_eq!(
            row.get::<_, String>(0),
            "9",
            "role precision seeded at login"
        );
        let row = plain
            .query_one("SELECT current_setting('esuyo_query_memory_limit')", &[])
            .await
            .expect("current_setting query limit");
        assert_eq!(
            row.get::<_, String>(0),
            "50000",
            "current_setting agrees with the login-seeded role limit"
        );

        // Invalid values are refused (22023), not stored and ignored.
        let (code, msg) = err_code_msg(
            &admin,
            "ALTER ROLE plain SET esuyo_query_memory_limit = 'bogus'",
        )
        .await;
        assert_eq!(code.as_deref(), Some("22023"), "bogus limit refused: {msg}");
        let (code, msg) =
            err_code_msg(&admin, "ALTER ROLE plain SET esuyo_timestamp_precision = 7").await;
        assert_eq!(
            code.as_deref(),
            Some("22023"),
            "bogus precision refused: {msg}"
        );

        // A non-superuser may not use ALTER ROLE to raise the
        // operator query ceiling for itself (42501, as for SET).
        let (code, msg) = err_code_msg(
            &plain,
            "ALTER ROLE plain SET esuyo_query_memory_limit = '200000'",
        )
        .await;
        assert_eq!(
            code.as_deref(),
            Some("42501"),
            "raise via alter role refused: {msg}"
        );

        // RESET removes the stored value: the next login sees the
        // operator/server default again.
        admin
            .simple_query("ALTER ROLE plain RESET esuyo_query_memory_limit")
            .await
            .expect("alter role reset query limit");
        let plain2 = connect_as(addr, "plain").await;
        assert_eq!(
            show_limit(&plain2).await,
            "100000",
            "reset restores operator default at login"
        );
    }

    /// Round 2 (#513 review F2): RESET / RESET ALL / DISCARD ALL /
    /// SET ... TO DEFAULT restore the ROLE's stored limit (the
    /// login boot value), as PostgreSQL does — never the server
    /// default while a role value exists.
    #[tokio::test]
    async fn role_limits_restored_by_reset_discard_and_default() {
        let (addr, _server) = setup_roles(100_000, 200_000).await;
        let admin = connect_as(addr, "esuyo").await;
        for sql in [
            "ALTER ROLE plain SET esuyo_query_memory_limit = '50000'",
            "ALTER ROLE plain SET esuyo_result_memory_limit = '60000'",
            "ALTER ROLE plain SET esuyo_timestamp_precision = 9",
        ] {
            admin.simple_query(sql).await.expect(sql);
        }
        let plain = connect_as(addr, "plain").await;
        assert_eq!(show_limit(&plain).await, "50000");

        // Session SET, then RESET restores the role value.
        plain
            .simple_query("SET esuyo_query_memory_limit = '70000'")
            .await
            .expect("lower/raise within operator");
        assert_eq!(show_limit(&plain).await, "70000");
        plain
            .simple_query("RESET esuyo_query_memory_limit")
            .await
            .expect("reset");
        assert_eq!(
            show_limit(&plain).await,
            "50000",
            "RESET restores the role value, not the operator default"
        );
        let row = plain
            .query_one("SELECT current_setting('esuyo_query_memory_limit')", &[])
            .await
            .expect("current_setting after reset");
        assert_eq!(row.get::<_, String>(0), "50000");

        // SET ... TO DEFAULT likewise.
        plain
            .simple_query("SET esuyo_query_memory_limit = '70000'")
            .await
            .expect("set again");
        plain
            .simple_query("SET esuyo_query_memory_limit TO DEFAULT")
            .await
            .expect("set default");
        assert_eq!(
            show_limit(&plain).await,
            "50000",
            "TO DEFAULT restores the role value"
        );

        // RESET ALL restores all three role values.
        plain
            .simple_query("SET esuyo_query_memory_limit = '70000'")
            .await
            .expect("set before reset all");
        plain.simple_query("RESET ALL").await.expect("reset all");
        assert_eq!(show_limit(&plain).await, "50000", "RESET ALL query");
        let row = plain
            .query_one("SHOW esuyo_result_memory_limit", &[])
            .await
            .expect("show result after reset all");
        assert_eq!(row.get::<_, String>(0), "60000", "RESET ALL result");
        let row = plain
            .query_one("SHOW esuyo_timestamp_precision", &[])
            .await
            .expect("show precision after reset all");
        assert_eq!(row.get::<_, String>(0), "9", "RESET ALL precision");

        // DISCARD ALL restores the login role values too.
        plain
            .simple_query("SET esuyo_query_memory_limit = '70000'")
            .await
            .expect("set before discard");
        plain
            .simple_query("DISCARD ALL")
            .await
            .expect("discard all");
        assert_eq!(
            show_limit(&plain).await,
            "50000",
            "DISCARD ALL restores the role value"
        );
    }

    /// Round 2 (#513 review F3): the result-limit ceiling in ALTER
    /// ROLE matches the query-limit one (42501 for a non-superuser
    /// raise/disable), including multi-SET forms; a valid multi-SET
    /// is refused as a syntax error (42601, as PostgreSQL), never
    /// accepted and ignored.
    #[tokio::test]
    async fn alter_role_result_ceiling_and_multi_set_refused() {
        let (addr, _server) = setup_roles(100_000, 200_000).await;
        let admin = connect_as(addr, "esuyo").await;
        admin
            .simple_query("ALTER ROLE plain SET esuyo_result_memory_limit = '60000'")
            .await
            .expect("seed result limit");
        let plain = connect_as(addr, "plain").await;

        for sql in [
            "ALTER ROLE plain SET esuyo_result_memory_limit = '999999999'",
            "ALTER ROLE plain SET esuyo_result_memory_limit = '0'",
            "ALTER ROLE plain SET esuyo_result_memory_limit = '999999999' SET esuyo_timestamp_precision = 6",
            "ALTER ROLE plain SET esuyo_query_memory_limit = '40000' SET esuyo_result_memory_limit = '999999999'",
        ] {
            let (code, msg) = err_code_msg(&plain, sql).await;
            assert_eq!(code.as_deref(), Some("42501"), "{sql}: {msg}");
        }
        // Nothing was stored by the refused raises: next login still
        // sees the seeded 60000, not the scrubbed operator default.
        let plain2 = connect_as(addr, "plain").await;
        let row = plain2
            .query_one("SHOW esuyo_result_memory_limit", &[])
            .await
            .expect("show result after refused raises");
        assert_eq!(
            row.get::<_, String>(0),
            "60000",
            "refused raises store nothing (never accepted-then-scrubbed)"
        );

        // Valid multi-SET is a syntax error (PG 42601), not a no-op.
        let (code, msg) = err_code_msg(
            &admin,
            "ALTER ROLE plain SET esuyo_query_memory_limit = '40000' SET esuyo_timestamp_precision = 6",
        )
        .await;
        assert_eq!(code.as_deref(), Some("42601"), "multi-set refused: {msg}");
    }

    /// Round 2 (#513 review F1, gateway mechanism): SET SESSION
    /// AUTHORIZATION FLOOR — the gateway's login-equivalent rebase
    /// of a pooled backend — resolves the TARGET role's limits.
    /// A plain SET SESSION AUTHORIZATION (non-floor) does not
    /// apply the target's role values (PG: boot values persist).
    #[tokio::test]
    async fn floor_switch_resolves_target_role_limits() {
        let (addr, _server) = setup_roles(100_000, 200_000).await;
        let admin = connect_as(addr, "esuyo").await;
        admin
            .simple_query("ALTER ROLE plain SET esuyo_query_memory_limit = '50000'")
            .await
            .expect("seed query limit");

        // Plain SSA: target's stored values are NOT applied (PG).
        admin
            .simple_query("SET SESSION AUTHORIZATION plain")
            .await
            .expect("ssa plain");
        assert_eq!(
            show_limit(&admin).await,
            "100000",
            "plain SSA keeps the session boot values"
        );
        admin
            .simple_query("RESET SESSION AUTHORIZATION")
            .await
            .expect("reset ssa");

        // FLOOR (gateway login rebase): target values resolve.
        admin
            .simple_query("SET SESSION AUTHORIZATION FLOOR plain")
            .await
            .expect("floor plain");
        assert_eq!(
            show_limit(&admin).await,
            "50000",
            "FLOOR resolves the target role's limit"
        );
        let row = admin
            .query_one("SELECT current_setting('esuyo_query_memory_limit')", &[])
            .await
            .expect("current_setting after floor");
        assert_eq!(row.get::<_, String>(0), "50000");
        // RESET after FLOOR restores the (floored login) role value.
        admin
            .simple_query("SET esuyo_query_memory_limit = '70000'")
            .await
            .expect("set after floor");
        admin
            .simple_query("RESET esuyo_query_memory_limit")
            .await
            .expect("reset after floor");
        assert_eq!(show_limit(&admin).await, "50000", "RESET after FLOOR");
    }

    /// #518: a raising `set_config('esuyo_result_memory_limit', …)`
    /// is scrubbed to the role's stored boot value — the same answer
    /// on a direct login and through the gateway's backend session
    /// (a FLOOR rebase: role value in the GUC store only, no wire
    /// `params` seed). Before the fix the FLOOR/gateway path fell
    /// back to the operator ceiling (200000), letting the role
    /// exceed its own 60000 limit.
    #[tokio::test]
    async fn set_config_raise_scrubs_to_role_limit_direct_and_floor() {
        let (addr, _server) = setup_roles(100_000, 200_000).await;
        let admin = connect_as(addr, "esuyo").await;
        admin
            .simple_query("ALTER ROLE plain SET esuyo_query_memory_limit = '50000'")
            .await
            .expect("seed query limit");
        admin
            .simple_query("ALTER ROLE plain SET esuyo_result_memory_limit = '60000'")
            .await
            .expect("seed result limit");

        // The same three probes must answer identically on a direct
        // login and on a FLOOR-rebased (gateway backend) session.
        async fn raised_result_shows_role_limit(c: &Client) -> String {
            c.simple_query("SELECT set_config('esuyo_result_memory_limit','999999999',false)")
                .await
                .expect("set_config accepted, scrubbed on next statement");
            let row = c
                .query_one("SHOW esuyo_result_memory_limit", &[])
                .await
                .expect("show result after set_config raise");
            row.get::<_, String>(0)
        }
        async fn refused_set_keeps_role_limit(c: &Client) -> (Option<String>, String) {
            let r = err_code_msg(c, "SET esuyo_result_memory_limit = '999999999'").await;
            let row = c
                .query_one("SHOW esuyo_result_memory_limit", &[])
                .await
                .expect("show result after refused set");
            assert_eq!(row.get::<_, String>(0), "60000", "refused SET keeps boot");
            r
        }

        // Direct login.
        let plain = connect_as(addr, "plain").await;
        assert_eq!(
            raised_result_shows_role_limit(&plain).await,
            "60000",
            "direct: set_config raise scrubs to role limit"
        );
        let (code, _) = refused_set_keeps_role_limit(&plain).await;
        assert_eq!(code.as_deref(), Some("42501"), "direct SET raise refused");

        // Gateway backend shape: FLOOR rebase of the admin session.
        admin
            .simple_query("SET SESSION AUTHORIZATION FLOOR plain")
            .await
            .expect("floor plain");
        assert_eq!(
            raised_result_shows_role_limit(&admin).await,
            "60000",
            "floor/gateway: set_config raise scrubs to role limit, not operator"
        );
        let (code, _) = refused_set_keeps_role_limit(&admin).await;
        assert_eq!(code.as_deref(), Some("42501"), "floor SET raise refused");

        // The query-limit twin refuses the raise outright (42501)
        // on both shapes and keeps the boot value.
        let (code, msg) = err_code_msg(
            &admin,
            "SELECT set_config('esuyo_query_memory_limit','999999999',false)",
        )
        .await;
        assert_eq!(code.as_deref(), Some("42501"), "floor query raise: {msg}");
        assert_eq!(show_limit(&admin).await, "50000");

        // A within-operator raise above the boot value is still
        // allowed on both shapes (the role value is the boot
        // default, the operator value is the ceiling), and RESET
        // restores the boot value.
        admin
            .simple_query("SET esuyo_result_memory_limit = '70000'")
            .await
            .expect("within-operator raise allowed");
        let row = admin
            .query_one("SHOW esuyo_result_memory_limit", &[])
            .await
            .expect("show raised");
        assert_eq!(row.get::<_, String>(0), "70000");
        admin
            .simple_query("RESET esuyo_result_memory_limit")
            .await
            .expect("reset");
        let row = admin
            .query_one("SHOW esuyo_result_memory_limit", &[])
            .await
            .expect("show after reset");
        assert_eq!(row.get::<_, String>(0), "60000", "RESET restores role boot");
    }

    #[tokio::test]
    async fn superuser_may_raise_and_set_role_plain_is_gated() {
        let (addr, _server) = setup_roles(100_000, 0).await;
        let admin = connect_as(addr, "esuyo").await;

        admin
            .simple_query("SET esuyo_query_memory_limit = '0'")
            .await
            .expect("superuser may disable");
        assert_eq!(big_query_code(&admin).await, None);
        admin
            .simple_query("RESET esuyo_query_memory_limit")
            .await
            .expect("reset");
        assert_eq!(big_query_code(&admin).await.as_deref(), Some("53200"));

        // SET ROLE plain from the superuser login: the effective
        // current user gates the SET, exactly like a plain login.
        admin
            .simple_query("SET ROLE plain")
            .await
            .expect("set role");
        let (code, _) = err_code_msg(&admin, "SET esuyo_query_memory_limit = '0'").await;
        assert_eq!(code.as_deref(), Some("42501"));
        assert_eq!(big_query_code(&admin).await.as_deref(), Some("53200"));
        admin
            .simple_query("SET esuyo_query_memory_limit = '50000'")
            .await
            .expect("plain role may lower");
        assert_eq!(show_limit(&admin).await, "50000");
        admin.simple_query("RESET ROLE").await.expect("reset role");
        admin
            .simple_query("SET esuyo_query_memory_limit = '0'")
            .await
            .expect("superuser again may disable");
        assert_eq!(big_query_code(&admin).await, None);
        admin
            .simple_query("RESET esuyo_query_memory_limit")
            .await
            .expect("reset limit");

        // SET SESSION AUTHORIZATION plain (the identity switch a
        // gateway backend connection performs for its client) is
        // gated the same way.
        admin
            .simple_query("SET SESSION AUTHORIZATION plain")
            .await
            .expect("set session authorization");
        let (code, _) = err_code_msg(&admin, "SET esuyo_query_memory_limit = '0'").await;
        assert_eq!(code.as_deref(), Some("42501"));
        assert_eq!(big_query_code(&admin).await.as_deref(), Some("53200"));
        admin
            .simple_query("RESET SESSION AUTHORIZATION")
            .await
            .expect("reset session authorization");
        admin
            .simple_query("SET esuyo_query_memory_limit = '0'")
            .await
            .expect("superuser again may disable");
        assert_eq!(big_query_code(&admin).await, None);
    }

    #[tokio::test]
    async fn plain_user_cannot_raise_result_memory_limit() {
        let (addr, _server) = setup_roles(0, 100_000).await;
        let plain = connect_as(addr, "plain").await;
        assert_eq!(big_query_code(&plain).await.as_deref(), Some("53200"));

        let (code, msg) = err_code_msg(&plain, "SET esuyo_result_memory_limit = '0'").await;
        assert_eq!(code.as_deref(), Some("42501"), "{msg}");
        assert!(
            msg.contains("permission denied to set parameter \"esuyo_result_memory_limit\""),
            "{msg}"
        );
        plain
            .simple_query("SET esuyo_result_memory_limit = '50000'")
            .await
            .expect("plain may lower result limit");
        let row = plain
            .query_one("SHOW esuyo_result_memory_limit", &[])
            .await
            .expect("show result");
        assert_eq!(row.get::<_, String>(0), "50000");

        let admin = connect_as(addr, "esuyo").await;
        admin
            .simple_query("SET esuyo_result_memory_limit = '0'")
            .await
            .expect("superuser may disable result limit");
        assert_eq!(big_query_code(&admin).await, None);
    }

    #[tokio::test]
    async fn no_operator_limit_means_plain_user_may_set_any_value() {
        let (addr, _server) = setup_roles(0, 0).await;
        let plain = connect_as(addr, "plain").await;
        plain
            .simple_query("SET esuyo_query_memory_limit = '0'")
            .await
            .expect("no operator limit: 0 allowed");
        plain
            .simple_query("SET esuyo_query_memory_limit = '999999999'")
            .await
            .expect("no operator limit: huge allowed");
        assert_eq!(show_limit(&plain).await, "999999999");
        assert_eq!(big_query_code(&plain).await, None);
    }
}

/// MED-1: the dense SAMPLE BY kernel's slot arrays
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
