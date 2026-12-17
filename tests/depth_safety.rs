//! H-1 regression (review-wirefuzz): user-controlled nesting and
//! chaining depth must never overflow a worker stack and abort the
//! process. Every syntactic form is generated to a hostile depth
//! (up to 100k) and executed on a deliberately tiny 2 MiB thread
//! stack - the size of a default tokio worker that the original
//! 1000-leg `UNION ALL` crash overflowed. Each form must either
//! answer correctly or fail with a clean error, and the engine must
//! still answer afterwards.
//!
//! Long-but-valid chains that PostgreSQL accepts are allowed to
//! fail cleanly here (the depth bounds are explicit); the point of
//! the test is process survival, not maximal permissiveness.

use esuyo_tsdb::{Engine, EngineOptions, Error, QueryResult};

fn run_all() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
        .expect("insert");

    // (label, sql, must_succeed)
    let mut cases: Vec<(String, String, bool)> = Vec::new();
    let chain = |n: usize, term: &str, sep: &str| {
        let mut s = String::new();
        for i in 0..n {
            if i > 0 {
                s.push_str(sep);
            }
            s.push_str(term);
        }
        s
    };

    // The original crash: 1000-term UNION ALL (and far beyond).
    for n in [1000usize, 10_000, 100_000] {
        cases.push((
            format!("union-all-{n}"),
            format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(n)),
            false,
        ));
    }
    // Flat operator chains to 100k.
    for (label, sql) in [
        (
            "and-100k",
            format!("SELECT x FROM t WHERE {}", chain(100_000, "x = 1", " AND ")),
        ),
        (
            "or-100k",
            format!("SELECT x FROM t WHERE {}", chain(100_000, "x = 1", " OR ")),
        ),
        (
            "plus-100k",
            format!("SELECT x FROM t WHERE x = {}", chain(100_000, "1", " + ")),
        ),
        (
            "concat-100k",
            format!("SELECT {}", chain(100_000, "'a'", " || ")),
        ),
        (
            "mult-100k",
            format!("SELECT x FROM t WHERE x = {}", chain(100_000, "1", " * ")),
        ),
    ] {
        cases.push((label.to_string(), sql, false));
    }
    // Nested parentheses / prefix operators.
    cases.push((
        "parens-100k".into(),
        format!(
            "SELECT {}x{} FROM t",
            "(".repeat(100_000),
            ")".repeat(100_000)
        ),
        false,
    ));
    cases.push((
        "not-100k".into(),
        format!("SELECT x FROM t WHERE {}x = 1", "NOT (".repeat(50_000)) + &")".repeat(50_000),
        false,
    ));
    cases.push((
        "neg-100k".into(),
        format!("SELECT {}1", "-".repeat(100_000)),
        false,
    ));
    // Nested CASE.
    for n in [5000usize, 100_000] {
        cases.push((
            format!("case-{n}"),
            format!(
                "SELECT {}x{} FROM t",
                "CASE WHEN x = 1 THEN ".repeat(n),
                " END".repeat(n)
            )
            .replace("THEN x", "THEN x"), // shape only; errors are clean either way
            false,
        ));
    }
    // Function nesting.
    cases.push((
        "func-nest-5000".into(),
        format!("SELECT {}x{} FROM t", "abs(".repeat(5000), ")".repeat(5000)),
        false,
    ));
    // Nested scalar subqueries and FROM subqueries.
    cases.push((
        "scalar-subquery-5000".into(),
        format!(
            "SELECT {}SELECT x FROM t{}",
            "(SELECT ".repeat(5000),
            ")".repeat(5000)
        ),
        false,
    ));
    cases.push((
        "from-subquery-5000".into(),
        format!(
            "SELECT * FROM {}t{}",
            "(SELECT * FROM ".repeat(5000),
            ")".repeat(5000)
        ),
        false,
    ));
    // EXISTS / IN-subquery nesting.
    cases.push((
        "exists-nest-5000".into(),
        format!(
            "SELECT x FROM t WHERE {}EXISTS (SELECT 1 FROM t WHERE x = 1){}",
            "EXISTS (SELECT 1 FROM t WHERE ".repeat(1000),
            ")".repeat(1000)
        ),
        false,
    ));
    // Cast chains.
    cases.push((
        "cast-100k".into(),
        format!("SELECT 1{}", "::bigint".repeat(100_000)),
        false,
    ));
    // Array literal nesting in a JSON literal.
    cases.push((
        "json-array-nest".into(),
        format!(
            "SELECT '{}'::json",
            "[".repeat(100_000) + &"]".repeat(100_000)
        ),
        false,
    ));
    // Subscript chains.
    cases.push((
        "subscript-5000".into(),
        format!("SELECT ARRAY[1,2,3]{} FROM t", "[1]".repeat(5000)),
        false,
    ));
    // JOIN chains (planner-bound).
    {
        let mut s = String::from("SELECT a0.x FROM t a0");
        for i in 1..1000 {
            s.push_str(&format!(" JOIN t a{i} ON a{i}.x = a{i}.x"));
        }
        cases.push(("join-1000".into(), s, false));
    }
    // Deeply nested window-function argument subquery shapes are
    // covered by paren/function nesting above; a plain deep OVER
    // spec is syntactic sugar over frames counted by the same
    // shape validator.

    for (label, sql, must_succeed) in &cases {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| e.execute(sql)));
        let res = res.unwrap_or_else(|_| panic!("{label}: PANIC (must be a clean error)"));
        if *must_succeed {
            assert!(res.is_ok(), "{label}: expected success, got {res:?}");
        }
        // The engine must still be alive and correct afterwards.
        match e.execute("SELECT x FROM t WHERE x = 1") {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1, "{label}: engine broke"),
            other => panic!("{label}: engine not alive after hostile input: {other:?}"),
        }
    }

    // Positive controls: moderate depths of the same forms work.
    assert!(e.execute("SELECT 1 UNION ALL SELECT 1").is_ok());
    let ok_union = format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(100));
    match e.execute(&ok_union) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 101),
        other => panic!("100-leg UNION ALL must work: {other:?}"),
    }
    let ok_and = format!("SELECT x FROM t WHERE {}", chain(500, "x = 1", " AND "));
    assert!(e.execute(&ok_and).is_ok(), "500-term AND chain must work");
    // (sqlparser's own recursion limit refuses ~100 nested parens
    // with a clean parse error; 10 is comfortably inside it.)
    let ok_parens = format!("SELECT {}x{} FROM t", "(".repeat(10), ")".repeat(10));
    match e.execute(&ok_parens) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("10 parens must work: {other:?}"),
    }
    // Large IN lists are siblings, not depth: still accepted.
    let ok_in = format!("SELECT x FROM t WHERE x IN ({})", chain(20_000, "1", ","));
    match e.execute(&ok_in) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("20k IN list must work: {other:?}"),
    }

    // H2-1: query-shape VALUES with ~30k+ rows used to fold into a
    // left-deep UNION chain and overflow the stack (SIGABRT) at
    // ~30k rows. It is now one flat node: 100k rows must answer
    // correctly on this 2 MiB stack, in every query position.
    let values_list = |n: usize| -> String {
        let mut s = String::with_capacity(n * 8);
        for i in 0..n {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&format!("({i})"));
        }
        s
    };
    let derived100k = format!("SELECT * FROM (VALUES {}) AS v(a)", values_list(100_000));
    match e.execute(&derived100k) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 100_000, "100k-row VALUES"),
        other => panic!("100k-row VALUES must work on a 2 MiB stack: {other:?}"),
    }
    let cte100k = format!(
        "WITH v(a) AS (VALUES {}) SELECT count(*) FROM v",
        values_list(100_000)
    );
    match e.execute(&cte100k) {
        Ok(QueryResult::Rows(rs)) => {
            let rows = rs.to_text_rows();
            assert_eq!(
                rows,
                vec![vec![Some("100000".to_string())]],
                "CTE VALUES count"
            );
        }
        other => panic!("100k-row CTE VALUES must work: {other:?}"),
    }
    // Standalone VALUES and VALUES as a UNION operand.
    match e.execute(&format!("VALUES {}", values_list(50_000))) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 50_000, "standalone VALUES"),
        other => panic!("50k standalone VALUES must work: {other:?}"),
    }
    match e.execute("SELECT 1 UNION ALL VALUES (2), (3)") {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 3, "UNION-operand VALUES"),
        other => panic!("VALUES as UNION operand must work: {other:?}"),
    }
    // INSERT ... SELECT FROM (VALUES ...) at 50k rows.
    e.execute("CREATE TABLE vi (x LONG)").expect("create vi");
    let ins50k = format!(
        "INSERT INTO vi SELECT a FROM (VALUES {}) AS v(a)",
        values_list(50_000)
    );
    e.execute(&ins50k).expect("INSERT..SELECT 50k VALUES");
    match e.execute("SELECT count(*) FROM vi") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("50000".to_string())]]);
        }
        other => panic!("inserted VALUES rows missing: {other:?}"),
    }
    // Type unification across rows and outer ORDER BY/LIMIT.
    match e.execute("VALUES (1), (1.5), (2)") {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 3),
        other => panic!("mixed numeric VALUES must work: {other:?}"),
    }
    match e.execute("SELECT a FROM (VALUES (3), (1), (2)) AS v(a) ORDER BY a LIMIT 2") {
        Ok(QueryResult::Rows(rs)) => {
            let rows = rs.to_text_rows();
            assert_eq!(
                rows,
                vec![vec![Some("1".to_string())], vec![Some("2".to_string())]],
                "VALUES ORDER BY/LIMIT"
            );
        }
        other => panic!("VALUES ORDER BY/LIMIT must work: {other:?}"),
    }
    // Engine still alive and correct after all of the above.
    match e.execute("SELECT x FROM t WHERE x = 1") {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("engine not alive after VALUES cases: {other:?}"),
    }
}

/// H2-1 defensive cap: more than `MAX_VALUES_ROWS` (1,000,000) rows
/// in one VALUES list is a clean error (SQLSTATE 54001 at the wire),
/// never a crash — and the engine keeps answering afterwards.
#[test]
fn values_row_cap_errors_cleanly() {
    // Limits-batch: run with the memory guard disabled so this test
    // exercises the 1,000,000-row *shape cap* itself. At default
    // budgets the raised VALUES estimate (4,613,888,890 bytes for
    // 1M×1) now refuses an at-cap list as `ResultTooLarge` before
    // the cap is even reached (covered in tests/memlimit.rs).
    let e = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 0,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    let mut sql = String::with_capacity(8_000_008);
    sql.push_str("VALUES ");
    for i in 0..=1_000_000usize {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("({i})"));
    }
    let res = e.execute(&sql);
    match &res {
        Err(Error::StackDepthExceeded(msg)) => {
            assert!(
                msg.contains("VALUES list has more than"),
                "over-cap refusal must be the row cap, got: {msg}"
            );
        }
        other => panic!("1,000,001-row VALUES must be refused by the row cap, got {other:?}"),
    }
    // Exactly at the cap is allowed (flat node, no depth growth) —
    // checked with LIMIT so the result stays small; planning still
    // walks every row.
    let mut at_cap = String::with_capacity(8_000_000);
    at_cap.push_str("SELECT * FROM (VALUES ");
    for i in 0..1_000_000usize {
        if i > 0 {
            at_cap.push(',');
        }
        at_cap.push_str(&format!("({i})"));
    }
    at_cap.push_str(") AS v(a) LIMIT 3");
    match e.execute(&at_cap) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 3, "at-cap VALUES with LIMIT 3"),
        // The process-wide total guard is shared across this test
        // binary and another test's default engine can re-enable it
        // (4 GiB) concurrently; a `ResultTooLarge` memory refusal is
        // then legitimate (limits-batch raised the estimate above
        // 4 GiB). What must never happen at the cap is the *row-cap*
        // refusal (`StackDepthExceeded`) or any other error.
        Err(Error::ResultTooLarge(msg)) => {
            assert!(
                !msg.contains("VALUES list has more than"),
                "at-cap VALUES refused by row cap (must be memory guard or success): {msg}"
            );
        }
        other => panic!("1,000,000-row VALUES must be accepted or memory-refused: {other:?}"),
    }
}

#[test]
fn hostile_depth_forms_error_cleanly_on_small_stack() {
    // Run on a 2 MiB stack, like a default tokio worker: the
    // original UNION ALL crash aborted the whole process here.
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(run_all)
        .expect("spawn");
    match handle.join() {
        Ok(()) => {}
        Err(e) => std::panic::resume_unwind(e),
    }
}
