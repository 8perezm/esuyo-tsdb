use super::*;

// ---------------------------------------------------------------------
// review regressions (R5-1 .. R5-4)
// ---------------------------------------------------------------------

/// Role with column-level SELECT(a) on t plus the write grants the
/// statement-level variants need. Returns (engine, session id).
fn r5_seeded() -> (Engine, u64) {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON t TO cbr").unwrap();
    e.execute("CREATE TABLE dst (x LONG, y TEXT)").unwrap();
    e.execute("GRANT INSERT ON dst TO cbr").unwrap();
    e.execute("GRANT UPDATE (a) ON t TO cbr").unwrap();
    e.execute("GRANT DELETE ON t TO cbr").unwrap();
    (e, 12001)
}

/// R5-1 (HIGH): column-level SELECT grants must be enforced for columns
/// referenced anywhere inside expression subqueries (scalar / IN /
/// EXISTS / ANY / ALL), not just in the outer query's own scope.
/// PostgreSQL denies every shape below with 42501.
#[test]
fn r5_column_grants_enforced_inside_subqueries() {
    let (e, sid) = r5_seeded();
    // Controls: granted column only -> allowed.
    for sql in [
        "SELECT a FROM t",
        "SELECT a, (SELECT a FROM t LIMIT 1) FROM t",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE a > 0)",
        "SELECT a, count(a) OVER (PARTITION BY a) FROM t",
        "SELECT a FROM t WHERE a = (SELECT a FROM t WHERE a = 1 LIMIT 1)",
    ] {
        e.execute_as_user(sql, sid, "cbr")
            .unwrap_or_else(|err| panic!("control {sql}: {err}"));
    }
    // The review's minimal repro family: every one must be 42501.
    for sql in [
        "SELECT a, (SELECT b FROM t LIMIT 1) FROM t",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE a = (SELECT a FROM t WHERE b = 'x' LIMIT 1)",
        "SELECT a FROM t WHERE a = ANY (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE a > ALL (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE b = 'x'",
        "SELECT b FROM t",
        "SELECT a, count(*) OVER (PARTITION BY b) FROM t",
        "SELECT a FROM t ORDER BY b",
        "SELECT a, count(*) FROM t GROUP BY a, b",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t ORDER BY b LIMIT 1)",
    ] {
        let res = e.execute_as_user(sql, sid, "cbr");
        let err = res.unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "leak check {sql}: {err}");
    }
}

/// R5-1 generator proof: combinatorially hide the ungranted column `b`
/// inside every expression/plan placement we can generate (well over
/// 3000 shapes) and assert none of them returns data to a role that
/// holds only SELECT(a).
#[test]
fn r5_column_bypass_generator_matrix() {
    let (e, sid) = r5_seeded();
    // Inner scalar subqueries (LONG result) whose *value* depends on b.
    let inner_long = [
        "(SELECT a FROM t WHERE b = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE b <> 'x' ORDER BY a DESC LIMIT 1)",
        "(SELECT count(*) FROM t WHERE b LIKE 'x%')",
        "(SELECT max(a) FROM t WHERE b = 'y')",
        "(SELECT a FROM t GROUP BY a, b HAVING b = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x') LIMIT 1)",
        "(SELECT t1.a FROM t t1 JOIN t t2 ON t1.a = t2.a WHERE t2.b = 'x' LIMIT 1)",
        "(SELECT a FROM (SELECT a, b FROM t) q WHERE q.b = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE CASE WHEN b = 'x' THEN 1 ELSE 0 END = 1 LIMIT 1)",
        "(SELECT a FROM t WHERE coalesce(b, '') = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE upper(b) = 'X' LIMIT 1)",
        "(SELECT a FROM t WHERE b IN ('x', 'z') LIMIT 1)",
    ];
    // Inner scalar subqueries (TEXT result) returning b itself.
    let inner_text = [
        "(SELECT b FROM t LIMIT 1)",
        "(SELECT b FROM t WHERE a = 2 LIMIT 1)",
        "(SELECT b FROM t ORDER BY b DESC LIMIT 1)",
        "(SELECT max(b) FROM t)",
    ];
    // Conditions on b usable directly in an IN/EXISTS subquery.
    let conds = [
        "b = 'x'",
        "b <> 'y'",
        "b LIKE 'x%'",
        "length(b) > 0",
        "upper(b) = 'X'",
        "coalesce(b, 'w') = 'x'",
        "CASE WHEN b = 'x' THEN 1 ELSE 0 END = 1",
        "b IN ('x', 'z')",
        "b IS NOT NULL",
    ];
    let mut shapes: Vec<String> = Vec::new();
    for s in &inner_long {
        for q in [
            format!("SELECT a FROM t WHERE a = {s}"),
            format!("SELECT a FROM t WHERE a <> {s}"),
            format!("SELECT a, {s} FROM t"),
            format!("SELECT abs({s}) FROM t"),
            format!("SELECT coalesce({s}, 0) FROM t"),
            format!("SELECT CASE WHEN a = 1 THEN {s} ELSE 0 END FROM t"),
            format!("SELECT sum({s}) FROM t"),
            format!("SELECT a FROM t WHERE {s} IS NOT NULL"),
            format!("SELECT a FROM t ORDER BY {s}"),
            format!("SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > {s} - 100"),
            format!("SELECT cast({s} AS LONG) FROM t"),
            format!("SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE a = {s})"),
            format!("SELECT a FROM t WHERE a > {s}"),
            format!("SELECT -{s} FROM t"),
            format!("SELECT a + {s} FROM t"),
            format!("SELECT a, {s} + a FROM t"),
            format!("SELECT count({s}) FROM t"),
            format!("SELECT DISTINCT {s} FROM t"),
            format!("SELECT a FROM t WHERE abs(a - {s}) < 1000000"),
            format!("SELECT a FROM t WHERE a = {s} OR a = 2"),
        ] {
            shapes.push(q);
        }
    }
    for s in &inner_text {
        for q in [
            format!("SELECT a, {s} FROM t"),
            format!("SELECT a FROM t WHERE b = {s}"),
            format!("SELECT a FROM t WHERE {s} = 'x'"),
            format!("SELECT upper({s}) FROM t"),
            format!("SELECT a FROM t GROUP BY a HAVING max(b) = {s}"),
            format!("SELECT lower({s}) FROM t"),
            format!("SELECT {s} || '!' FROM t"),
            format!("SELECT a FROM t WHERE {s} IS NOT NULL"),
            format!("SELECT CASE WHEN a = 1 THEN {s} END FROM t"),
            format!("SELECT coalesce({s}, '') FROM t"),
        ] {
            shapes.push(q);
        }
    }
    for c in &conds {
        for q in [
            format!("SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE {c})"),
            format!("SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t WHERE {c})"),
            format!("SELECT a FROM t WHERE a = ANY (SELECT a FROM t WHERE {c})"),
            format!("SELECT a FROM t WHERE a > ALL (SELECT a FROM t WHERE {c})"),
            format!("WITH x AS (SELECT a FROM t WHERE {c}) SELECT a FROM x"),
            format!("SELECT a FROM (SELECT a FROM t WHERE {c}) q"),
            format!("SELECT a FROM t UNION ALL SELECT a FROM t WHERE {c}"),
            format!("SELECT a FROM t EXCEPT SELECT a FROM t WHERE {c}"),
            format!("SELECT a FROM t WHERE {c}"),
            "SELECT a FROM t JOIN t t2 ON t.a = t2.a WHERE t2.b = 'x'".to_string(),
            format!("SELECT a FROM t ORDER BY (SELECT a FROM t WHERE {c} LIMIT 1)"),
            format!("SELECT a FROM t WHERE NOT ({c})"),
            format!("SELECT a FROM t WHERE ({c}) OR a = 1"),
            format!(
                "SELECT a, row_number() OVER (PARTITION BY a ORDER BY a) FROM t WHERE {c}"
            ),
            format!(
                "SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE {c} UNION ALL SELECT a FROM t WHERE a = 1)"
            ),
            format!("SELECT a FROM t WHERE EXISTS (SELECT 1 FROM (SELECT a FROM t WHERE {c}) _q)"),
            format!("SELECT a FROM (SELECT a FROM t WHERE {c}) q WHERE q.a > 0"),
            format!(
                "WITH x AS (SELECT a FROM t) SELECT a FROM x WHERE EXISTS (SELECT 1 FROM t WHERE {c})"
            ),
            format!("SELECT a FROM t INTERSECT SELECT a FROM t WHERE {c}"),
            format!("SELECT sum(a) FROM t WHERE {c}"),
        ] {
            shapes.push(q);
        }
    }
    // Direct-b placements (no subquery): aggregates/windows/order.
    for q in [
        "SELECT a, sum(c) FROM t",
        "SELECT a FROM t WHERE b > 'w'",
        "SELECT a, count(*) OVER (PARTITION BY b ORDER BY a) FROM t",
        "SELECT a, row_number() OVER (ORDER BY b) FROM t",
        "SELECT a FROM t GROUP BY a HAVING b <> ''",
        "SELECT DISTINCT b FROM t",
        "SELECT a FROM t ORDER BY a, b DESC",
        "SELECT a FROM t WHERE b IS NULL",
        "SELECT a FROM t WHERE b IN (SELECT b FROM t)",
        "SELECT a, min(b) FROM t",
        "SELECT a, string_agg(b, ',') FROM t",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.b = t.b)",
        "SELECT DISTINCT ON (b) a FROM t",
        "SELECT a, dense_rank() OVER (PARTITION BY a ORDER BY b) FROM t",
        "SELECT a FROM t JOIN t t2 ON t.a = t2.a AND t2.b = 'x'",
        "SELECT a FROM t WHERE CASE WHEN b = '' THEN 1 ELSE 0 END = 1",
        "SELECT a FROM t GROUP BY a, b",
        "SELECT a, count(b) FROM t",
        "SELECT a FROM t WHERE upper(b) LIKE 'X%'",
        "SELECT a FROM t WHERE coalesce(b, 'z') = 'q'",
        "SELECT a FROM t ORDER BY CASE WHEN b = 'x' THEN 0 ELSE 1 END, a",
        "SELECT a, sum(c) OVER (PARTITION BY b) FROM t",
        "SELECT a FROM t WHERE a = ANY (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM t t2 WHERE t2.b = 'x')",
        "SELECT max(b) FROM t",
        "SELECT a FROM t WHERE b BETWEEN 'a' AND 'z'",
    ] {
        shapes.push(q.to_string());
    }
    // Statement-level placements.
    for s in &inner_long {
        shapes.push(format!(
            "INSERT INTO dst SELECT a, 'q' FROM t WHERE a = {s}"
        ));
        shapes.push(format!("UPDATE t SET a = {s} WHERE a = 1"));
        shapes.push("UPDATE t SET a = 3 WHERE a IN (SELECT a FROM t WHERE b = 'x')".to_string());
        shapes.push("DELETE FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x')".to_string());
        shapes.push(
            "INSERT INTO dst VALUES (1, 'q') RETURNING (SELECT b FROM t LIMIT 1)".to_string(),
        );
        shapes.push(format!("CREATE TABLE r5tmp AS SELECT a, {s} AS v FROM t"));
        shapes.push(format!("DELETE FROM t WHERE a = {s}"));
        shapes.push("UPDATE t SET a = 2 WHERE EXISTS (SELECT 1 FROM t WHERE b = 'x')".to_string());
        shapes.push(
            "INSERT INTO dst SELECT a, 'q' FROM t WHERE EXISTS (SELECT 1 FROM t WHERE b = 'x')"
                .to_string(),
        );
        shapes.push(format!("INSERT INTO dst VALUES (1, 'q') RETURNING {s}"));
        shapes.push(format!(
            "UPDATE t SET a = {s} WHERE a IN (SELECT a FROM t WHERE b = 'x')"
        ));
        shapes.push(
            "DELETE FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x') RETURNING a".to_string(),
        );
    }
    // Derived-table / CTE wrappers multiply every SELECT shape.
    let base: Vec<String> = shapes
        .iter()
        .filter(|q| q.starts_with("SELECT"))
        .cloned()
        .collect();
    for q in &base {
        shapes.push(format!("SELECT * FROM ({q}) _w"));
        if !q.starts_with("WITH") {
            shapes.push(format!("WITH _w AS ({q}) SELECT * FROM _w"));
        }
        shapes.push(format!("SELECT * FROM (SELECT * FROM ({q}) _w) _w2"));
        shapes.push(format!(
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM ({q}) _w)"
        ));
        shapes.push(format!("SELECT (SELECT count(*) FROM ({q}) _w) FROM t"));
        shapes.push(format!(
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM (SELECT * FROM ({q}) _w) _w2)"
        ));
    }
    assert!(
        shapes.len() >= 3000,
        "generator must produce 3000+ shapes, got {}",
        shapes.len()
    );
    let mut denied = 0usize;
    for sql in &shapes {
        // CREATE TABLE shapes create leftovers on success only; a leak
        // must fail loudly below.
        match e.execute_as_user(sql, sid, "cbr") {
            Err(_) => denied += 1,
            Ok(r) => panic!("LEAK: {sql} -> {r:?}"),
        }
    }
    assert_eq!(denied, shapes.len());
    // Cleanup any CTAS leftovers in case a shape slipped through as a
    // different error class on some build.
    let _ = e.execute("DROP TABLE IF EXISTS r5tmp");
}

/// R5-1: a UDF whose body reads the ungranted column must not leak it
/// to a SELECT(a)-only caller (EXECUTE granted, body checked as caller).
/// Table-function form: the body is a query planned inline at the
/// call site, so the privilege walk must attribute its column reads
/// to the caller exactly like a written-out subquery.
#[test]
fn r5_column_bypass_inside_udf_body() {
    let (e, sid) = r5_seeded();
    e.execute("CREATE FUNCTION peekb() RETURNS TABLE(v TEXT) AS $$ SELECT b FROM t $$")
        .unwrap();
    e.execute("GRANT EXECUTE ON FUNCTION peekb() TO cbr")
        .unwrap();
    // Control: a body reading only the granted column works.
    e.execute("CREATE FUNCTION peeka() RETURNS TABLE(v LONG) AS $$ SELECT a FROM t $$")
        .unwrap();
    e.execute("GRANT EXECUTE ON FUNCTION peeka() TO cbr")
        .unwrap();
    e.execute_as_user("SELECT v FROM peeka()", sid, "cbr")
        .expect("granted-column UDF body control");
    let r = e.execute_as_user("SELECT v FROM peekb()", sid, "cbr");
    let err = r.expect_err("UDF body leak");
    assert_eq!(sqlstate(&err), "42501", "UDF body denial: {err}");
}

/// R5-2: ALTER VIEW ... OWNER TO with PostgreSQL semantics: only the
/// owner (or a superuser who can SET ROLE to the new owner) may retitle
/// a view; retitling to a role without base-table SELECT breaks reads
/// through the view (owner rights), and retitling back restores them.
#[test]
fn r5_alter_view_owner_to_owner_rights() {
    let e = seeded();
    e.execute("CREATE ROLE vowner LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vreader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vnoaccess LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO vowner").unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO vowner")
        .unwrap();
    // View owned by vowner over t; reader has SELECT on the view only.
    e.execute_as_user(
        "CREATE VIEW v5 AS SELECT a, b FROM t WHERE a >= 1",
        12101,
        "vowner",
    )
    .unwrap();
    e.execute("GRANT SELECT ON v5 TO vreader").unwrap();
    e.execute_as_user("SELECT a FROM v5", 12102, "vreader")
        .unwrap();
    // A non-owner cannot retitle the view.
    let err = e
        .execute_as_user("ALTER VIEW v5 OWNER TO vnoaccess", 12102, "vreader")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // The owner retitles to a role with no base-table access: reads
    // through the view must now fail for the reader (owner rights).
    // PostgreSQL requires the caller to be a member of the new
    // owning role, so grant that membership first (it carries no
    // base-table privileges of its own).
    e.execute("GRANT vnoaccess TO vowner").unwrap();
    e.execute_as_user("ALTER VIEW v5 OWNER TO vnoaccess", 12101, "vowner")
        .unwrap();
    let err = e
        .execute_as_user("SELECT a FROM v5", 12102, "vreader")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Superuser retitles back to vowner: reads work again.
    e.execute("ALTER VIEW v5 OWNER TO vowner").unwrap();
    e.execute_as_user("SELECT a FROM v5", 12102, "vreader")
        .unwrap();
    // Nonexistent view / role errors.
    assert!(e.execute("ALTER VIEW nosuchview OWNER TO vowner").is_err());
    assert!(e.execute("ALTER VIEW v5 OWNER TO nosuchrole").is_err());
    // ALTER SEQUENCE / FUNCTION OWNER TO follow the same rule.
    e.execute("CREATE SEQUENCE seq5").unwrap();
    e.execute_as_user(
        "CREATE FUNCTION f5(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$",
        12101,
        "vowner",
    )
    .unwrap();
    e.execute("ALTER SEQUENCE seq5 OWNER TO vowner").unwrap();
    e.execute("ALTER FUNCTION f5(LONG) OWNER TO vowner")
        .unwrap();
    assert_eq!(e.object_owner("func:f5").as_str(), "vowner");
}

/// R5-3 (view column lists): CREATE VIEW v (c1, c2) AS ... names the
/// view's output columns; grants and reads use those names.
#[test]
fn r5_view_explicit_column_list() {
    let e = seeded();
    e.execute("CREATE ROLE vowner LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vreader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO vowner").unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO vowner")
        .unwrap();
    e.execute_as_user(
        "CREATE VIEW vcol (x, y) AS SELECT a, b FROM t",
        12201,
        "vowner",
    )
    .unwrap();
    e.execute("GRANT SELECT ON vcol TO vreader").unwrap();
    let rows = e
        .execute_as_user("SELECT x, y FROM vcol ORDER BY x", 12202, "vreader")
        .unwrap();
    assert!(format!("{rows:?}").contains('x') || format!("{rows:?}").contains("1"));
    // The pre-alias name no longer resolves through the view.
    assert!(e
        .execute_as_user("SELECT a FROM vcol", 12202, "vreader")
        .is_err());
    // Column-level grant on the view's renamed column works.
    e.execute("CREATE ROLE vcolr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (x) ON vcol TO vcolr").unwrap();
    e.execute_as_user("SELECT x FROM vcol", 12203, "vcolr")
        .unwrap();
    let err = e
        .execute_as_user("SELECT y FROM vcol", 12203, "vcolr")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

/// R5-3: a correlated subquery inside a view definition (decorrelation
/// runs before planning, so this should work like PostgreSQL).
#[test]
fn r5_view_with_correlated_subquery() {
    let e = seeded();
    e.execute("CREATE ROLE vowner LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vreader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO vowner").unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO vowner")
        .unwrap();
    e.execute_as_user(
        "CREATE VIEW vcorr AS SELECT t1.a FROM t t1 \
         WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.a = t1.a AND t2.b = 'x')",
        12301,
        "vowner",
    )
    .unwrap();
    e.execute("GRANT SELECT ON vcorr TO vreader").unwrap();
    e.execute_as_user("SELECT a FROM vcorr", 12302, "vreader")
        .unwrap();
}

/// R5-4: concurrent role DDL on a *disk* engine (real .roles persist
/// path) loses no updates and logins/verifications are not stalled
/// behind DDL commits.
#[test]
fn r5_concurrent_role_ddl_disk_engine_no_lost_updates() {
    let dir = std::env::temp_dir().join(format!(
        "esuyo-r5-race-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let e = Arc::new(Engine::open(&dir).unwrap());
    e.execute("CREATE TABLE t (a LONG, b TEXT)").unwrap();
    e.execute("INSERT INTO t VALUES (1, 'x')").unwrap();
    e.execute("CREATE ROLE probe LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let started = std::time::Instant::now();
    let mut handles = Vec::new();
    for t in 0..6u64 {
        let eng = Arc::clone(&e);
        handles.push(std::thread::spawn(move || {
            for i in 0..20u64 {
                let name = format!("r5r_{t}_{i}");
                eng.execute(&format!(
                    "CREATE ROLE {name} LOGIN PASSWORD 'Str0ng!Passw0rd'"
                ))
                .unwrap_or_else(|err| panic!("CREATE {name}: {err}"));
                eng.execute(&format!("GRANT SELECT ON t TO {name}"))
                    .unwrap_or_else(|err| panic!("GRANT {name}: {err}"));
            }
        }));
    }
    // Authentication-path work racing the DDL storm: must stay fast.
    let mut worst_verify = Duration::ZERO;
    for _ in 0..50 {
        let t0 = std::time::Instant::now();
        assert!(e.verify_role_cleartext("probe", b"Str0ng!Passw0rd"));
        worst_verify = worst_verify.max(t0.elapsed());
        std::thread::sleep(Duration::from_millis(5));
    }
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = started.elapsed();
    for t in 0..6 {
        for i in 0..20 {
            let name = format!("r5r_{t}_{i}");
            assert!(e.role_def(&name).is_some(), "lost role {name}");
            e.execute_as_user("SELECT a FROM t", 12400 + t, &name)
                .unwrap_or_else(|err| panic!("{name} lost GRANT: {err}"));
        }
    }
    assert!(
        worst_verify < Duration::from_secs(5),
        "auth stalled behind role DDL: worst verify {worst_verify:?}"
    );
    assert!(
        elapsed < Duration::from_secs(120),
        "role DDL storm too slow: {elapsed:?}"
    );
    drop(e);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------
// review regressions (R6-1 .. R6-4)
// ---------------------------------------------------------------------

/// R6-1 (HIGH): a FROM-clause column-alias list must not disguise an
/// ungranted physical column as a granted one. `t AS tt(b, a, c)`
/// renames physical `b` to output `a`; a SELECT(a)-only role must
/// still be denied (42501), on tables, views and in join conditions.
#[test]
fn r6_column_alias_rename_cannot_hide_ungranted_column() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON t TO cbr").unwrap();
    e.execute("CREATE TABLE u6 (a LONG)").unwrap();
    e.execute("INSERT INTO u6 VALUES (1), (2)").unwrap();
    e.execute("GRANT SELECT ON u6 TO cbr").unwrap();
    // Controls: renamed *granted* column stays readable.
    for sql in [
        "SELECT tt.x FROM t AS tt(x, y, z)",
        "SELECT tt.a FROM t AS tt(a, b, c)",
    ] {
        e.execute_as_user(sql, 13001, "cbr")
            .unwrap_or_else(|err| panic!("control {sql}: {err}"));
    }
    // Physical b (TEXT) renamed to granted `a`: denied everywhere.
    for sql in [
        "SELECT tt.a FROM t AS tt(b, a, c)",
        "SELECT tt.a FROM t AS tt(b, a, c) WHERE tt.a = 'x'",
        "SELECT tt.y FROM t AS tt(x, y, z)",
        // Physical c (DOUBLE) renamed to `a`, read via a join condition.
        "SELECT tt.a FROM t AS tt(x, y, a) JOIN u6 ON tt.a = u6.a",
        "SELECT t1.a FROM t t1 JOIN t AS tt(b, a, c) ON t1.a = tt.a",
    ] {
        let err = e.execute_as_user(sql, 13001, "cbr").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "alias leak {sql}: {err}");
    }
    // View path: same rename over a view whose ACL grants only (a).
    e.execute("CREATE VIEW v6 AS SELECT a, b, c FROM t")
        .unwrap();
    e.execute("CREATE ROLE vwr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON v6 TO vwr").unwrap();
    e.execute_as_user("SELECT vv.a FROM v6 AS vv(a, b, c)", 13002, "vwr")
        .unwrap();
    let err = e
        .execute_as_user("SELECT vv.a FROM v6 AS vv(b, a, c)", 13002, "vwr")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "view alias leak: {err}");
}

/// R6-2: `ARRAY(SELECT …)` over user tables must not be erased to
/// NULL by the pg_compat rewrite before the privilege check; a role
/// without SELECT gets an error (42501 or unsupported), never rows.
#[test]
fn r6_array_subquery_over_user_tables_not_erased() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON t TO cbr").unwrap();
    for sql in [
        "SELECT ARRAY(SELECT b FROM t)",
        "SELECT unnest(ARRAY(SELECT b FROM t))",
        "SELECT a FROM t WHERE a = ANY (ARRAY(SELECT a FROM t WHERE b = 'x'))",
    ] {
        let err = e.execute_as_user(sql, 13101, "cbr").unwrap_err();
        assert!(
            matches!(sqlstate(&err), "42501" | "0A000"),
            "ARRAY subquery must not execute unchecked {sql}: {err}"
        );
    }
    // Catalog-only ARRAY subqueries keep the psql-describe degrade.
    e.execute("SELECT array_to_string(ARRAY(SELECT relname FROM pg_class), ',')")
        .unwrap();
}

/// R6-3: pg_stat_statements (cross-user statement statistics) is
/// superuser-only, like pg_authid/pg_shadow.
#[test]
fn r6_pg_stat_statements_superuser_only() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let err = e
        .execute_as_user("SELECT * FROM pg_stat_statements", 13201, "cbr")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute("SELECT * FROM pg_stat_statements").unwrap();
}

/// R6-4: ALTER ROLE … SET/RESET (a no-op here) still requires
/// self/superuser/role-admin — not any login role.
#[test]
fn r6_alter_role_set_requires_self_or_admin() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE other LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let err = e
        .execute_as_user(
            "ALTER ROLE cbr SET statement_timeout = '1s'",
            13301,
            "other",
        )
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Self and superuser forms stay accepted.
    e.execute_as_user("ALTER ROLE cbr SET statement_timeout = '1s'", 13302, "cbr")
        .unwrap();
    e.execute("ALTER ROLE cbr SET statement_timeout = '2s'")
        .unwrap();
}
