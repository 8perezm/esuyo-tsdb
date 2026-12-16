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

use esuyo_tsdb::{Engine, QueryResult};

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
