use super::*;

#[test]
fn parse_interval_ns_clock_overflow_refused() {
    // #528 audit: the i128 clock arithmetic must refuse too-large
    // inputs, never panic (debug) or wrap into an accepted i64 (release).
    assert_eq!(
        parse_interval_ns("170141183460469231731687303715884105727 days 00:00:01"),
        None
    );
    assert_eq!(
        parse_interval_ns("170141183460469231731687303715884105727:00:00"),
        None
    );
    assert_eq!(
        parse_interval_ns("9223372036854775807 days 9223372036854775807:00:00"),
        None
    );
    // Ordinary clocks still parse.
    assert_eq!(
        parse_interval_ns("1 01:30:00"),
        Some(86_400_000_000_000 + 5_400_000_000_000)
    );
    assert_eq!(parse_interval_ns("01:30:00"), Some(5_400_000_000_000));
}

#[test]
fn placeholder_count_variants() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    let p = e
        .prepare("SELECT x FROM t WHERE ts > $1 AND x < $2")
        .expect("prepare");
    assert_eq!(p.param_count, 2);
    let p2 = e
        .prepare("SELECT x FROM t LIMIT $1")
        .expect("limit prepare");
    assert_eq!(p2.param_count, 1);
}

#[test]
fn fromless_locking_clause_rewrite() {
    // `SELECT 1 FOR UPDATE` is accepted by PostgreSQL but
    // sqlparser eats FOR as a bare alias without a FROM:
    // the rewrite inserts a dummy FROM source.
    let rewritten = rewrite_fromless_locking_clause("SELECT 1 FOR UPDATE");
    assert!(
        rewritten.contains("FROM (SELECT 1 AS _esuyo_lock_one)"),
        "rewritten: {rewritten}"
    );
    assert!(rewritten.trim_end().ends_with("FOR UPDATE"), "{rewritten}");
    // Variants: NOWAIT / SKIP LOCKED / OF / multiple clauses.
    for sql in [
        "SELECT 1 FOR UPDATE NOWAIT",
        "select 1 for share skip locked",
        "SELECT 1 FOR UPDATE OF t",
        "SELECT 1 FOR UPDATE OF \"x\"",
        "SELECT 42 FOR UPDATE; -- trailing comment",
        "SELECT 1 FOR UPDATE LIMIT 1",
        "SELECT 1 LIMIT 1 FOR UPDATE",
        "SELECT (SELECT 1 FOR UPDATE)",
    ] {
        let out = rewrite_fromless_locking_clause(sql);
        assert!(out.contains("_esuyo_lock_src"), "{sql} -> {out}");
    }
    // LIMIT before the locking clause: the dummy FROM goes before
    // LIMIT, not before FOR (review round 2).
    let lim = rewrite_fromless_locking_clause("SELECT 1 LIMIT 1 FOR UPDATE");
    assert!(
        lim.contains("_esuyo_lock_src LIMIT 1 FOR UPDATE"),
        "LIMIT-before-FOR rewrite: {lim}"
    );
    // Multi-clause: only the first FOR gets the dummy FROM.
    let multi = rewrite_fromless_locking_clause("SELECT 1 FOR UPDATE FOR SHARE");
    assert_eq!(multi.matches("_esuyo_lock_src").count(), 1, "{multi}");

    // Unchanged shapes: with FROM, no locking clause, string
    // literals, and non-SELECT statements.
    for sql in [
        "SELECT * FROM t FOR UPDATE",
        "SELECT 1",
        "SELECT 'for update'",
        "SELECT 'x' FOR UPDATE FROM t",
        "UPDATE t SET x = 1 FOR UPDATE",
    ] {
        assert_eq!(rewrite_fromless_locking_clause(sql), sql, "{sql}");
    }
    // Nested FROM-less scalar/derived subqueries are rewritten in
    // place (review round 2: `SELECT (SELECT 1 FOR UPDATE)`).
    let nested = rewrite_fromless_locking_clause("SELECT * FROM (SELECT 1 FOR UPDATE) AS s");
    assert_eq!(nested.matches("_esuyo_lock_src").count(), 1, "{nested}");

    // End to end: the rewritten FROM-less form executes and
    // the plain FROM form still locks (covered on the wire
    // in tests/notify_lock_wire.rs).
    let e = crate::Engine::in_memory();
    for sql in [
        "SELECT 1 FOR UPDATE",
        "SELECT 1 FOR SHARE NOWAIT",
        "SELECT 1 FOR UPDATE LIMIT 1",
        "SELECT 1 LIMIT 1 FOR UPDATE",
        "SELECT (SELECT 1 FOR UPDATE)",
    ] {
        match e.execute(sql).expect("executes") {
            QueryResult::Rows(rs) => assert_eq!(rs.row_count(), 1, "{sql}"),
            other => panic!("{sql}: expected rows, got {other:?}"),
        }
    }
    // Unknown `OF` relation is PostgreSQL's 42P01 (review round
    // 2: was 42804).
    for sql in ["SELECT 1 FOR UPDATE OF x", "SELECT 1 FOR UPDATE OF \"x\""] {
        match e.execute(sql) {
            Err(crate::Error::TableNotFound(name)) => assert_eq!(name, "x", "{sql}"),
            other => panic!("{sql}: expected TableNotFound(x), got {other:?}"),
        }
    }
}

/// Prescan: every trigger family must hit the prescan.
/// Removing a token from `sql_may_need_rewrite` fails the matching
/// row here (and the differential below), which is the negative
/// control for the token list.
#[test]
fn prescan_hits_every_trigger_family() {
    for sql in [
        "SELECT oid FROM pg_class",
        "SELECT * FROM information_schema.columns",
        "SELECT * FROM columns",
        "SELECT tableoid FROM pg_type",
        "SELECT 't'::regclass",
        "SELECT 'int4'::regtype::text",
        "SELECT 'boolin'::regproc",
        "SELECT current_schema",
        "SELECT current_schemas(true)",
        "SELECT current_user",
        "SELECT session_user",
        "SELECT user",
        "SELECT has_table_privilege('t','SELECT')",
        "SELECT acldefault('r', 10)",
        "SELECT obj_description(1)",
        "SELECT col_description(1,1)",
        "SELECT format_type(20,-1)",
        "SELECT * FROM unnest(ARRAY[1,2])",
        "SELECT * FROM generate_series(1,3)",
        "SELECT generate_subscripts(ARRAY[1],1)",
        "SELECT * FROM _pg_expandarray(x)",
        "SELECT array_upper(ARRAY[1],1)",
        "SELECT ARRAY(SELECT 1)",
        "SELECT * FROM t WHERE x = ANY(ARRAY[1,2])",
        "SELECT * FROM t WHERE x <> ALL(ARRAY[1,2])",
        "SELECT extract(epoch FROM interval '1 day')",
        "SELECT date_part('epoch', interval '1 day')",
        "SELECT 'a' COLLATE \"C\"",
        "SELECT * FROM t WHERE x IN (SELECT x FROM u)",
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u)",
        "SELECT * FROM t, LATERAL (SELECT 1) s",
        "SELECT count(DISTINCT (a,b)) FROM t",
        "SELECT pg_relation_size('t')",
        "SELECT * FROM t WHERE x = (SELECT max(y) FROM u)",
    ] {
        assert!(sql_may_need_rewrite(sql), "prescan miss: {sql}");
    }
    for sql in [
        "SELECT px FROM trades WHERE ts = $1 AND sym = $2 LIMIT 1",
        "INSERT INTO insm VALUES ('2026-01-01', 'SYM01', 1.0, 1)",
        "SELECT sym, count(*), avg(px) FROM trades SAMPLE BY 1h",
        "SELECT sym, sum(qty) FROM trades GROUP BY sym",
        "UPDATE t SET x = 1 WHERE y = 2",
        "DELETE FROM t WHERE x = 3",
    ] {
        assert!(!sql_may_need_rewrite(sql), "prescan false hit: {sql}");
    }
}

/// Prescan differential: for >=20,000 generated
/// statements (deterministic template x parameter grid over plain
/// DML plus every trigger shape), whenever the prescan says
/// "skip" the full rewrite path must produce byte-identical text.
/// Any counterexample is a missing token.
#[test]
fn prescan_differential_20k() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG, amt DOUBLE)")
        .expect("create t");
    e.execute("CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, y LONG)")
        .expect("create u");
    let templates: &[String] = &[
            "SELECT x FROM t WHERE ts = $1 AND sym = 'S{n}' LIMIT 1".into(),
            "SELECT ts, sym, x + {n}, amt * 2 FROM t WHERE x > {n} ORDER BY ts DESC LIMIT 10".into(),
            "INSERT INTO t VALUES ('2026-01-01 00:00:00','SYM{i}',{n}.5,{n})".into(),
            "INSERT INTO t VALUES ('2026-01-01','A',{n},1),('2026-01-02','B',{m},2),('2026-01-03','C',{k},3)".into(),
            "UPDATE t SET x = x + {n} WHERE sym = 'S{i}'".into(),
            "DELETE FROM t WHERE x BETWEEN {n} AND {m}".into(),
            "SELECT sym, count(*), sum(x), avg(amt) FROM t GROUP BY sym".into(),
            "SELECT sym, count(*) FROM t SAMPLE BY 1h".into(),
            "SELECT x FROM t WHERE sym IN ('A','B','C{i}') AND x <> {n}".into(),
            "SELECT CASE WHEN x > {n} THEN 'big' ELSE 'small' END FROM t".into(),
            "SELECT x FROM t WHERE amt >= {n} OR amt IS NULL".into(),
            "SELECT DISTINCT sym FROM t".into(),
            "SELECT x FROM t WHERE x = ANY (ARRAY[1,2,{n}])".into(),
            "SELECT x FROM t WHERE x <> ALL (ARRAY[1,2])".into(),
            "SELECT extract(epoch FROM interval '1 day') FROM t".into(),
            "SELECT date_part('day', interval '2 days') FROM t".into(),
            "SELECT 'a' COLLATE \"C\" FROM t".into(),
            "SELECT current_schema FROM t".into(),
            "SELECT current_user FROM t".into(),
            "SELECT user FROM t".into(),
            "SELECT 't'::regclass FROM t".into(),
            "SELECT 'int4'::regtype::text FROM t".into(),
            "SELECT * FROM generate_series(1,{n})".into(),
            "SELECT * FROM unnest(ARRAY[1,2,{n}])".into(),
            "SELECT * FROM t WHERE x IN (SELECT y FROM u WHERE y > {n})".into(),
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.y = t.x)".into(),
            "SELECT (SELECT max(y) FROM u WHERE u.sym = t.sym) FROM t".into(),
            "SELECT count(DISTINCT (sym, x)) FROM t".into(),
            "SELECT oid, relname FROM pg_class WHERE relname = 't{n}'".into(),
            "SELECT tableoid, typname FROM pg_type".into(),
            "SELECT * FROM information_schema.columns WHERE table_name = 't'".into(),
            "SELECT format_type(20, -1) FROM t".into(),
            "SELECT pg_relation_size('t') FROM t".into(),
            "SELECT * FROM t, LATERAL (SELECT 1 AS one) s".into(),
            "SELECT ARRAY(SELECT 1) FROM t".into(),
            "SELECT x FROM t WHERE x = (SELECT {n})".into(),
        ];
    let total = 20_000usize;
    let mut skipped = 0usize;
    let mut checked = 0usize;
    for idx in 0..total {
        let n = (idx % 97) + 1;
        let m = (idx % 89) + 1;
        let k = (idx % 83) + 1;
        let i = idx % 1000;
        let sql = templates[idx % templates.len()]
            .replace("{n}", &n.to_string())
            .replace("{m}", &m.to_string())
            .replace("{k}", &k.to_string())
            .replace("{i}", &i.to_string());
        let (mut stmt, _) = match e.parse_one(&sql) {
            Ok(v) => v,
            Err(_) => continue,
        };
        checked += 1;
        if sql_may_need_rewrite(&sql) {
            continue;
        }
        skipped += 1;
        let before = stmt.to_string();
        rewrite_statement(&e, &mut stmt)
            .unwrap_or_else(|err| panic!("rewrite failed for skipped sql {sql}: {err}"));
        let after = stmt.to_string();
        assert_eq!(
            before, after,
            "prescan counterexample (missing token?): {sql}"
        );
    }
    assert!(checked >= 20_000 - templates.len(), "checked={checked}");
    assert!(skipped > 1000, "too few skipped statements: {skipped}");
}

#[test]
fn delete_returning_describes_projected_columns() {
    // Describe (extended protocol) derives RowDescription from
    // `prepare_typed`'s result columns. A DELETE RETURNING must
    // describe the projected expressions (not the table, and not
    // NoData), otherwise the following DataRow is rejected by
    // psycopg/libpq with "data without prior row description".
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG, amt NUMERIC(10,2))")
        .expect("create");

    let p = e
        .prepare("DELETE FROM t WHERE x = $1 RETURNING ts, x, x * 2 AS dbl, amt")
        .expect("prepare delete returning");
    assert_eq!(p.param_count, 1);
    let cols: Vec<(String, SqlType)> = p
        .result_columns
        .iter()
        .map(|c| (c.name.clone(), c.ty))
        .collect();
    assert_eq!(
        cols,
        vec![
            ("ts".to_string(), SqlType::Timestamp),
            ("x".to_string(), SqlType::Long),
            ("dbl".to_string(), SqlType::Long),
            (
                "amt".to_string(),
                SqlType::Numeric(crate::types::encode_numeric_typmod(10, 2)),
            ),
        ]
    );

    // `RETURNING *` reports the whole schema in column order.
    let star = e
        .prepare("DELETE FROM t RETURNING *")
        .expect("prepare delete returning star");
    assert_eq!(
        star.result_columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["ts", "sym", "x", "amt"]
    );

    // A plain DELETE has no rows in its description.
    let plain = e
        .prepare("DELETE FROM t WHERE x = $1")
        .expect("prepare delete");
    assert!(plain.result_columns.is_empty());
}

#[test]
fn placeholder_count_capped_at_pg_limit() {
    // Regression (Finding 11): $999999999 used to drive an
    // 8 GiB hints allocation (then abort) in prepare_typed.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    for n in [65536usize, 70000, 999_999_999] {
        let err = e
            .prepare(&format!("SELECT x FROM t WHERE x = ${n}"))
            .expect_err("over-limit prepare must error");
        assert!(err.to_string().contains("65535"), "{err}");
    }
    e.prepare("SELECT x FROM t WHERE x = $3")
        .expect("within limit");
}

#[test]
fn long_and_chain_does_not_overflow_stack() {
    // Regression (Finding 8): a 500-predicate AND chain aborted
    // with a stack overflow in the planner/evaluator recursion
    // (debug build, 8 MiB stack); absurd chains must error.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
        .expect("insert");
    let chain = |n: usize, sql_op: &str| {
        let mut s = String::from("SELECT x FROM t WHERE ");
        for i in 0..n {
            if i > 0 {
                s.push_str(sql_op);
            }
            s.push_str("x = 1");
        }
        s
    };
    // Hundreds of ANDed/ORed predicates still work (iterative).
    for op in [" AND ", " OR "] {
        match e.execute(&chain(500, op)) {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1, "op {op}"),
            other => panic!("500-chain op {op}: {other:?}"),
        }
    }
    // The same chain as a boolean projection, in HAVING, and with
    // a substituted parameter (substitute/execute_parsed paths).
    let expr_chain = |n: usize| {
        let mut s = String::from("(");
        for i in 0..n {
            if i > 0 {
                s.push_str(" AND ");
            }
            s.push_str("x = 1");
        }
        s.push(')');
        s
    };
    match e.execute(&format!("SELECT {} FROM t", expr_chain(500))) {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.row_count(), 1);
            assert_eq!(rs.rows()[0][0], Value::Bool(true));
        }
        other => panic!("bool projection chain: {other:?}"),
    }
    match e.execute(&format!(
        "SELECT x FROM t GROUP BY x HAVING {}",
        expr_chain(500)
    )) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("HAVING chain: {other:?}"),
    }
    let mut param_sql = String::from("SELECT x FROM t WHERE x = $1");
    for _ in 0..499 {
        param_sql.push_str(" AND x = 1");
    }
    match e.execute_params(&param_sql, &[Value::Long(1)]) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("param chain: {other:?}"),
    }
    let prepared = e.prepare(&param_sql).expect("prepare long chain");
    assert_eq!(prepared.param_count, 1);
    // Absurd flat chains error instead of overflowing.
    assert!(e.execute(&chain(20_000, " AND ")).is_err());
    // Deep non-chain nesting (arithmetic left chain) errors.
    let mut plus = String::from("SELECT x FROM t WHERE x = ");
    for i in 0..2000 {
        if i > 0 {
            plus.push_str(" + ");
        }
        plus.push('0');
    }
    assert!(e.execute(&plus).is_err());
    // Large IN lists still work (elements are siblings, not depth).
    let mut inlist = String::from("SELECT x FROM t WHERE x IN (");
    for i in 0..10_000 {
        if i > 0 {
            inlist.push(',');
        }
        inlist.push('1');
    }
    inlist.push(')');
    match e.execute(&inlist) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("large IN list: {other:?}"),
    }
}

#[test]
fn sql_text_shape_ignores_literals_comments_and_quoted_idents() {
    // Junk that looks like deep nesting inside strings, quoted
    // identifiers, dollar-quoted strings and comments must not
    // count toward the token-level depth bound.
    let junk = "(".repeat(5000) + &" AND x = 1 OR ".repeat(5000);
    let sql = format!(
        "SELECT {junk:?} AS \"(((AND\", $$ {junk} $$ FROM t \
             WHERE x = 1 /* {junk} */ AND x = 1 -- {junk}\n"
    );
    validate_sql_text_shape(&sql).expect("literal/comment junk must not count");
    let esc = format!("SELECT E'\\\\' || '{junk}'");
    validate_sql_text_shape(&esc).expect("E-string junk must not count");
    //...but the same tokens as real operators/nesting reject.
    let and_chain = format!(
        "SELECT x FROM t WHERE {}",
        "x = 1 AND ".repeat(5000) + "x = 1"
    );
    let err = validate_sql_text_shape(&and_chain).expect_err("real AND chain must reject");
    assert!(err.to_string().contains("raw depth"), "{err}");
}

#[test]
fn values_row_cap_scan_counts_list_rows_only() {
    // B2: legitimate VALUES shapes (standalone, derived, CTE,
    // set-op operand, INSERT list, ROW spelling, nested list in
    // a row expression, and `values` inside literals or as a
    // plain identifier) pass the pre-parse cap scan; the depth
    // validator alone must accept them.
    for sql in [
        "VALUES (1), (2), (3)",
        "VALUES ROW(1, 2), ROW(3, 4)",
        "SELECT * FROM (VALUES (1), (2)) AS v(a) ORDER BY a",
        "WITH v(a) AS (VALUES (1), (2)) SELECT count(*) FROM v",
        "SELECT 1 UNION ALL VALUES (2), (3)",
        "INSERT INTO t VALUES (1), (2), (3)",
        "SELECT 'VALUES (1), (2)'",
        "SELECT values FROM t",
        "VALUES ((SELECT max(a) FROM (VALUES (1), (2)) AS s(a))), (4)",
    ] {
        validate_sql_text_shape(sql).unwrap_or_else(|e| panic!("{sql:?} must pass: {e}"));
    }
    // Over-cap is refused from tokens alone (the full 1M-row
    // engine-level case is in tests/depth_safety.rs).
    let mut over = String::from("VALUES ");
    for i in 0..=crate::sql::plan::MAX_VALUES_ROWS {
        if i > 0 {
            over.push(',');
        }
        over.push_str("(1)");
    }
    let err = validate_sql_text_shape(&over).expect_err("over-cap VALUES must refuse");
    assert!(err.to_string().contains("more than"), "{err}");
    assert!(matches!(err, Error::StackDepthExceeded(_)), "{err:?}");
}

#[test]
fn values_ast_estimate_matches_measured_cost_model() {
    // (B2): the pre-parse estimate must be in the
    // measured ballpark (limits-batch raised the per-atom
    // constant to 4096 to cover AST + plan + execution peak:
    // rows*512 + atoms*4096 + atom bytes = ~4609 B/row here) so
    // a 1 MiB budget refuses a large list before the AST is
    // built, and a 1M-row list exceeds even the default 4 GiB
    // budget (refused early instead of allocating ~3.3 GB).
    let mut sql = String::from("WITH v(a) AS (VALUES ");
    for i in 0..10_000 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str("(1)");
    }
    sql.push_str(") SELECT count(*) FROM v");
    let est = validate_sql_text_shape_estimate(&sql).expect("valid shape");
    assert!(
        est > 10_000 * 4_000 && est < 10_000 * 5_000,
        "estimate for 10k narrow rows: {est}"
    );
    // No VALUES list -> no AST estimate.
    assert_eq!(
        validate_sql_text_shape_estimate("SELECT 1").expect("valid shape"),
        0
    );
    // Wider rows estimate more (per-cell atoms dominate).
    let wide = "VALUES (1,2,3,4), (5,6,7,8)";
    let est_wide = validate_sql_text_shape_estimate(wide).expect("valid shape");
    assert!(
        est_wide > 8 * 4_000 && est_wide < 8 * 5_000 + 2 * 512,
        "wide estimate: {est_wide}"
    );
}

#[test]
fn deep_flat_shapes_rejected_on_small_stack() {
    // Regression (review2, Finding 2): a 100k-term flat AND
    // chain aborted the whole process (stack overflow) because
    // the recursive AST was built and dropped before the
    // post-parse depth check could run. Over-deep shapes of
    // every flat flavour must now error from the token-level
    // bound, on a 2 MiB stack, without aborting; legitimate
    // large sibling lists (VALUES rows, IN lists, projections)
    // must still work.
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let e = crate::Engine::in_memory();
            e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
                .expect("create");
            e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
                .expect("insert");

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
            let raw_depth_err = |sql: &str, label: &str| match e.execute(sql) {
                Err(err) => assert!(
                    err.to_string().contains("raw depth"),
                    "{label}: unexpected error: {err}"
                ),
                Ok(other) => panic!("{label}: expected rejection, got {other:?}"),
            };

            // Flat operator chains: reject before any AST exists.
            raw_depth_err(
                &format!("SELECT x FROM t WHERE {}", chain(100_000, "x = 1", " AND ")),
                "AND 100k",
            );
            raw_depth_err(
                &format!("SELECT x FROM t WHERE {}", chain(100_000, "x = 1", " OR ")),
                "OR 100k",
            );
            raw_depth_err(
                &format!("SELECT x FROM t WHERE x = {}", chain(100_000, "1", " + ")),
                "plus 100k",
            );
            raw_depth_err(
                &format!("SELECT {}", chain(100_000, "'a'", " || ")),
                "concat 100k",
            );
            raw_depth_err(
                &format!("SELECT x FROM t WHERE {}", chain(100_000, "x < 2", " = ")),
                "comparison chain",
            );
            // Nested CASE frames.
            let nested_case = |depth: usize| {
                format!(
                    "SELECT {}x{} FROM t",
                    "CASE WHEN x = 1 THEN ".repeat(depth),
                    " END".repeat(depth)
                )
            };
            raw_depth_err(&nested_case(5000), "nested CASE 5000");
            // UNION legs accumulate left-deep set-operation depth.
            raw_depth_err(
                &format!(
                    "SELECT x FROM t{}",
                    " UNION ALL SELECT x FROM t".repeat(5000)
                ),
                "UNION 5000",
            );
            // Deep `::` cast chain through the fast-insert path.
            raw_depth_err(
                &format!(
                    "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1{})",
                    "::bigint".repeat(5000)
                ),
                "cast chain 5000",
            );
            // Deep parenthesised nesting and prefix chains.
            assert!(e
                .execute(&format!(
                    "SELECT {}x{} FROM t",
                    "(".repeat(5000),
                    ")".repeat(5000)
                ))
                .is_err());
            assert!(e
                .execute(&format!("SELECT {}x FROM t", "NOT ".repeat(5000)))
                .is_err());

            // Legitimate shapes still work on the small stack.
            match e.execute(&format!(
                "SELECT x FROM t WHERE {}",
                chain(500, "x = 1", " AND ")
            )) {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                other => panic!("500-AND: {other:?}"),
            }
            // (Deeper CASE nesting than this is rejected cleanly
            // by sqlparser's own recursion limit, as before.)
            match e.execute(&nested_case(10)) {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                other => panic!("nested CASE 10: {other:?}"),
            }
            match e.execute(&format!(
                "SELECT x FROM t{}",
                " UNION ALL SELECT x FROM t".repeat(99)
            )) {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 100),
                other => panic!("UNION 100: {other:?}"),
            }
            // JOIN chains: the AST holds them in a flat Vec, but
            // they plan into a left-deep tree the executor
            // recurses over, so long chains are rejected by the
            // planner bound instead of overflowing the stack.
            let join_sql = |n: usize| {
                let mut s = String::from("SELECT a0.x FROM t a0");
                for i in 1..n {
                    s.push_str(&format!(" JOIN t a{i} ON a{i}.x = a{}.x", i - 1));
                }
                s
            };
            match e.execute(&join_sql(200)) {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                other => panic!("JOIN chain 200: {other:?}"),
            }
            match e.execute(&join_sql(1000)) {
                Err(err) => assert!(
                    err.to_string().contains("JOIN chain"),
                    "JOIN chain 1000: {err}"
                ),
                Ok(other) => panic!("JOIN chain 1000: expected rejection, got {other:?}"),
            }
            // IN list with 100k literals (siblings, not depth).
            match e.execute(&format!(
                "SELECT x FROM t WHERE x IN ({})",
                chain(100_000, "1", ",")
            )) {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                other => panic!("IN 100k: {other:?}"),
            }
            // Strings/comments/quoted identifiers full of fake
            // nesting do not count.
            let junk = "(".repeat(5000) + &" AND x = 1 OR ".repeat(5000);
            match e.execute(&format!(
                "SELECT x AS \"(((AND\" FROM t WHERE x = 1 /* {junk} */ \
                     AND 'a(((AND' = 'a(((AND' AND $$b(((AND$$ = $$b(((AND$$ -- {junk}\n"
            )) {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                other => panic!("literal junk: {other:?}"),
            }
            // Multi-row INSERT with 100k literal rows (fast path).
            e.execute("CREATE TABLE t_big (ts TIMESTAMP, x LONG)")
                .expect("create big");
            let mut big = String::from("INSERT INTO t_big VALUES ");
            for i in 0..100_000 {
                if i > 0 {
                    big.push(',');
                }
                big.push_str("('2026-12-11 10:00:00', 1)");
            }
            match e.execute(&big) {
                Ok(QueryResult::Command { rows_affected, .. }) => {
                    assert_eq!(rows_affected, 100_000);
                }
                other => panic!("100k-row INSERT: {other:?}"),
            }
            // Multi-row INSERT through the AST path (expression
            // values defeat the fast path) also stays shallow.
            e.execute("CREATE TABLE t_expr (ts TIMESTAMP, x LONG)")
                .expect("create expr");
            let mut exprs = String::from("INSERT INTO t_expr VALUES ");
            for i in 0..20_000 {
                if i > 0 {
                    exprs.push(',');
                }
                exprs.push_str("('2026-12-11 10:00:00', 1 + 0)");
            }
            match e.execute(&exprs) {
                Ok(QueryResult::Command { rows_affected, .. }) => {
                    assert_eq!(rows_affected, 20_000);
                }
                other => panic!("20k expression INSERT: {other:?}"),
            }
            // generate_series keeps working far past the UNION
            // depth bound (balanced internal construction).
            match e.execute("SELECT r FROM generate_series(1, 5000) AS s(r)") {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 5000),
                other => panic!("generate_series 5000: {other:?}"),
            }
        })
        .expect("spawn 2MiB thread");
    handle.join().expect("2MiB thread panicked");
}

#[test]
fn execute_params_typed_literals() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5)")
        .expect("insert");
    let r = e
        .execute_params(
            "SELECT px FROM t WHERE sym = $1 AND px > $2",
            &[Value::Text("AAPL".into()), Value::Float(1.0)],
        )
        .expect("exec params");
    match r {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.row_count(), 1);
            assert_eq!(rs.to_text_rows(), vec![vec![Some("1.5".into())]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // Timestamp-typed parameter via hint.
    let r2 = e
        .execute_params_typed(
            "SELECT count(*) FROM t WHERE ts >= $1",
            &[Value::Timestamp(0)],
            &[Some(OID_TIMESTAMP)],
        )
        .expect("exec ts param");
    match r2 {
        QueryResult::Rows(rs) => assert_eq!(rs.row_count(), 1),
        other => panic!("expected rows, got {other:?}"),
    }
    // Wrong arity is an error, not a panic.
    assert!(e
        .execute_params("SELECT $1, $2", &[Value::Long(1)])
        .is_err());
}

#[test]
fn prepare_typed_temporal_hints_keep_types() {
    // Defect #8: a timestamptz OID hint must dummy-plan as
    // timestamptz so Describe reports OID 1184 (not 1114) and
    // drivers decode an aware value. TIME/INTERVAL hints dummy
    // as their own types for the same reason.
    let e = crate::Engine::in_memory();
    for (oid, want) in [
        (OID_TIMESTAMPTZ, SqlType::TimestampTz),
        (OID_TIMESTAMP, SqlType::Timestamp),
        (OID_TIME, SqlType::Time),
        (OID_INTERVAL, SqlType::Interval),
        (OID_DATE, SqlType::Date),
    ] {
        let p = e
            .prepare_typed("SELECT $1", &[Some(oid)])
            .expect("prepare typed");
        assert_eq!(p.result_columns.len(), 1, "oid {oid}");
        assert_eq!(p.result_columns[0].ty, want, "oid {oid}");
    }
    // Text execution under a timestamptz hint yields a
    // timestamptz-typed result at the right instant.
    let r = e
        .execute_params_typed(
            "SELECT $1",
            &[Value::Text("2024-01-15 12:00:00+05:30".into())],
            &[Some(OID_TIMESTAMPTZ)],
        )
        .expect("exec aware text param");
    match r {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::TimestampTz]);
            assert_eq!(
                rs.to_text_rows(),
                vec![vec![Some("2024-01-15 06:30:00+00".into())]]
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn virtual_catalog_tables() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    match e.execute("SELECT relname FROM pg_class WHERE relname = 't'") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("t".into())]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match e
        .execute("SELECT attname FROM pg_attribute WHERE attrelid = 't'::regclass ORDER BY attnum")
    {
        Ok(QueryResult::Rows(rs)) => {
            let rows = rs.to_text_rows();
            // 6 system columns (attnum -6..-1, F10) + 2 user
            // columns, ordered by attnum: tableoid first.
            assert_eq!(rows.len(), 8, "pg_attribute rows: {rows:?}");
            assert_eq!(rows[0], vec![Some("tableoid".to_string())]);
        }
        other => panic!("expected attribute rows, got {other:?}"),
    }
    let oid = table_oid(&e, "t");
    assert!(
        (USER_OID_BASE..USER_OID_BASE + USER_OID_RANGE).contains(&oid),
        "user oid in u32-safe range: {oid}"
    );
    assert!((0..4_294_967_295).contains(&oid));
    // Stable while the table exists, even if an earlier-sorting
    // table appears afterwards.
    e.execute("CREATE TABLE aaa (ts TIMESTAMP, x LONG)")
        .expect("create aaa");
    assert_eq!(table_oid(&e, "t"), oid);
    assert_ne!(table_oid(&e, "aaa"), oid);
}

/// One probed OID class at scale: plain primaries collide (the
/// negative control that makes the uniqueness assertion
/// meaningful), the probed assignment is unique, independent of
/// input order, within the class ranges, and preserves every
/// non-colliding primary candidate.
fn check_probed_class<K: Ord + Eq + std::hash::Hash + Clone + std::fmt::Debug>(
    items: Vec<(K, i64)>,
    lo: i64,
    hi: i64,
    ov: (i64, i64),
) {
    use std::collections::HashSet;
    let n = items.len();
    let primaries: Vec<i64> = items.iter().map(|(_, p)| *p).collect();
    let uniq_primary: HashSet<i64> = primaries.iter().copied().collect();
    assert!(
        uniq_primary.len() < n,
        "negative control: plain primaries must collide at this scale ({} unique of {})",
        uniq_primary.len(),
        n
    );
    let assigned = assign_class_oids(items.clone(), lo, hi, ov.0, ov.1);
    assert_eq!(assigned.len(), n, "one oid per object");
    let vals: HashSet<i64> = assigned.values().copied().collect();
    assert_eq!(vals.len(), n, "assigned oids are unique");
    let mut reversed = items.clone();
    reversed.reverse();
    let assigned_reversed = assign_class_oids(reversed, lo, hi, ov.0, ov.1);
    assert_eq!(assigned, assigned_reversed, "creation-order independent");
    let mut counts: std::collections::HashMap<i64, usize> = std::collections::HashMap::new();
    for p in &primaries {
        *counts.entry(*p).or_insert(0) += 1;
    }
    for (key, primary) in &items {
        if counts[primary] == 1 {
            assert_eq!(assigned[key], *primary, "non-colliding primary preserved");
        }
    }
    for v in &vals {
        assert!(
            (*v >= lo && *v < hi) || (*v >= ov.0 && *v < ov.1),
            "oid {v} inside class ranges"
        );
        assert!(
            *v > 16_384 && *v < 4_294_967_296,
            "oid {v} fits u32 above reserved"
        );
    }
}

#[test]
fn probed_oid_assignment_unique_at_50k_per_class() {
    const N: usize = 50_000;
    // Constraints (400k primaries) and their backing indexes
    // (500k primaries) share the identity parts.
    check_probed_class(
        (0..N)
            .map(|i| {
                let parts = vec![
                    format!("t{i}"),
                    format!("t{i}_pkey"),
                    "p".to_string(),
                    "a".to_string(),
                    String::new(),
                    String::new(),
                ];
                let primary = synthetic_oid(400_000, &parts);
                (parts, primary)
            })
            .collect(),
        400_000,
        500_000,
        OID_OVERFLOW_CONSTRAINTS,
    );
    check_probed_class(
        (0..N)
            .map(|i| {
                let parts = vec![
                    format!("t{i}"),
                    format!("t{i}_pkey"),
                    "p".to_string(),
                    "a".to_string(),
                    String::new(),
                    String::new(),
                ];
                let primary = synthetic_oid(500_000, &parts);
                (parts, primary)
            })
            .collect(),
        500_000,
        600_000,
        OID_OVERFLOW_BACKING_INDEXES,
    );
    // Secondary indexes.
    check_probed_class(
        (0..N)
            .map(|i| {
                let parts = vec![
                    format!("idx{i}"),
                    format!("t{i}"),
                    "a".to_string(),
                    "true".to_string(),
                ];
                let primary = synthetic_oid(600_000, &parts);
                (parts, primary)
            })
            .collect(),
        600_000,
        700_000,
        OID_OVERFLOW_SECONDARY_INDEXES,
    );
    // Views.
    check_probed_class(
        (0..N)
            .map(|i| {
                let name = format!("v{i}");
                let primary = view_oid(&name);
                (name, primary)
            })
            .collect(),
        700_000,
        800_000,
        OID_OVERFLOW_VIEWS,
    );
    // Tables through the production assignment entry point.
    let names: Vec<String> = (0..N).map(|i| format!("t{i}")).collect();
    let table_oids = assign_user_oids(&names);
    assert_eq!(table_oids.len(), N);
    let vals: std::collections::HashSet<i64> = table_oids.values().copied().collect();
    assert_eq!(vals.len(), N, "table oids unique at 50k");
    let mut reversed = names.clone();
    reversed.reverse();
    assert_eq!(assign_user_oids(&reversed), table_oids);
}

#[test]
fn probed_oid_assignment_known_pair_and_overflow_spill() {
    // The pair that collided live under the plain hash (both
    // candidates 600039): the earlier-sorted identity keeps the
    // candidate, the other probes to the next free slot.
    let parts = |name: &str| {
        vec![
            name.to_string(),
            "rv121_oid".to_string(),
            "a".to_string(),
            "true".to_string(),
        ]
    };
    let items: Vec<(Vec<String>, i64)> = ["rv121_oid_i_9", "rv121_oid_i_4612"]
        .iter()
        .map(|name| {
            let p = parts(name);
            let primary = synthetic_oid(600_000, &p);
            assert_eq!(primary, 600_039, "negative control: plain pair collides");
            (p, primary)
        })
        .collect();
    let assigned = assign_class_oids(
        items,
        600_000,
        700_000,
        OID_OVERFLOW_SECONDARY_INDEXES.0,
        OID_OVERFLOW_SECONDARY_INDEXES.1,
    );
    assert_eq!(assigned[&parts("rv121_oid_i_4612")], 600_039);
    assert_eq!(assigned[&parts("rv121_oid_i_9")], 600_040);

    // A colliding group's probe chain must not steal a third
    // object's unique primary: A and B collide at 10, C is
    // unique at 11, so C keeps 11 and B probes past it to 12.
    let chained = assign_class_oids(
        vec![
            ("a".to_string(), 10),
            ("b".to_string(), 10),
            ("c".to_string(), 11),
        ],
        10,
        20,
        100,
        110,
    );
    assert_eq!(chained["a"], 10);
    assert_eq!(
        chained["c"], 11,
        "unique primary never stolen by a probe chain"
    );
    assert_eq!(chained["b"], 12);

    // A full primary range spills into the overflow segment.
    let spilled = assign_class_oids(
        vec![
            ("a".to_string(), 10),
            ("b".to_string(), 10),
            ("c".to_string(), 10),
            ("d".to_string(), 10),
        ],
        10,
        13,
        100,
        110,
    );
    assert_eq!(spilled["a"], 10);
    assert_eq!(spilled["b"], 11);
    assert_eq!(spilled["c"], 12);
    assert_eq!(spilled["d"], 100, "fourth object spills to overflow");
}

#[test]
fn live_secondary_index_oids_are_unique_no_phantom_rows() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE rv121_oid (a LONG, b LONG)")
        .expect("create table");
    let mut names: Vec<String> = vec!["rv121_oid_i_9".to_string(), "rv121_oid_i_4612".to_string()];
    for i in 0..5_000 {
        names.push(format!("oidx{i}"));
    }
    for name in &names {
        let unique = name.starts_with("rv121_oid_i_");
        e.store_index(&super::super::indexes::IndexDef {
            name: name.clone(),
            table: "rv121_oid".to_string(),
            columns: vec!["a".to_string()],
            unique,
            descending: vec![false],
        })
        .expect("store index");
    }
    match e.execute(
        "SELECT ic.relname, ic.oid FROM pg_index i \
             JOIN pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_class tc ON tc.oid = i.indrelid \
             WHERE tc.relname = 'rv121_oid' ORDER BY ic.relname",
    ) {
        Ok(QueryResult::Rows(rs)) => {
            let rows = rs.to_text_rows();
            assert_eq!(rows.len(), names.len(), "one pg_index row per index");
            let relnames: std::collections::HashSet<&str> = rows
                .iter()
                .map(|r| r[0].as_deref().expect("relname"))
                .collect();
            let oids: std::collections::HashSet<&str> =
                rows.iter().map(|r| r[1].as_deref().expect("oid")).collect();
            assert_eq!(relnames.len(), names.len(), "every index published once");
            assert_eq!(oids.len(), names.len(), "every index oid distinct");
        }
        other => panic!("expected pg_index rows, got {other:?}"),
    }
    match e.execute(
        "SELECT pg_get_indexdef(ic.oid) FROM pg_index i \
             JOIN pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_class tc ON tc.oid = i.indrelid \
             WHERE tc.relname = 'rv121_oid'",
    ) {
        Ok(QueryResult::Rows(rs)) => {
            let rows = rs.to_text_rows();
            let defs: std::collections::HashSet<&str> = rows
                .iter()
                .map(|r| r[0].as_deref().expect("definition"))
                .collect();
            assert_eq!(rows.len(), names.len());
            assert_eq!(defs.len(), names.len(), "definitions unambiguous by oid");
        }
        other => panic!("expected index definitions, got {other:?}"),
    }
}

#[test]
fn catalog_queries_do_not_intern_into_database_dictionary() {
    // Logged-seal problem 1: virtual-catalog queries must intern
    // into a detached overlay only. The database dictionary's
    // length (and therefore every data symbol id) is unchanged
    // by catalog queries, while results stay correct.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'ZZZ', 1)")
        .expect("insert");
    let before = e.symbol_snapshot().len();
    match e.execute("SELECT typname FROM pg_type WHERE typname = 'name'") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("name".into())]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match e.execute("SELECT relname FROM pg_class WHERE relname = 't'") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("t".into())]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match e.execute("SELECT attname FROM pg_attribute WHERE attname = 'sym'") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("sym".into())]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert_eq!(
        e.symbol_snapshot().len(),
        before,
        "catalog queries must not append to the database dictionary"
    );
    assert_eq!(e.symbol_snapshot().resolve("name"), None);
    assert_eq!(e.symbol_snapshot().resolve("relname"), None);
}

#[test]
fn pg_isms() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0), ('2026-12-11 10:01:00', 'MSFT', 2.0)")
            .expect("insert");
    // regex match via ~ operator
    match e.execute("SELECT sym FROM t WHERE sym ~ '^AA'") {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("regex: {other:?}"),
    }
    // = ANY(literal array)
    match e.execute("SELECT count(*) FROM t WHERE sym = ANY(ARRAY['AAPL','MSFT'])") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("2".into())]])
        }
        other => panic!("any: {other:?}"),
    }
    // extract epoch is float seconds
    match e.execute("SELECT extract(epoch FROM ts) FROM t ORDER BY ts LIMIT 1") {
        Ok(QueryResult::Rows(rs)) => {
            let rows = rs.to_text_rows();
            assert_eq!(rows.len(), 1);
            let v: f64 = rows[0][0].as_deref().unwrap_or("").parse().unwrap_or(0.0);
            assert!(v > 0.0, "epoch {v}");
        }
        other => panic!("epoch: {other:?}"),
    }
    // COLLATE ignored
    match e.execute("SELECT sym FROM t WHERE sym = 'AAPL' COLLATE pg_catalog.default") {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("collate: {other:?}"),
    }
    // pgjdbc getSchemas/getTypeInfo shapes: current_schemas subscript
    // and ANY(current_schemas(...)).
    match e.execute(
            "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname <> 'pg_toast' \
             AND (nspname !~ '^pg_temp_' OR nspname = (pg_catalog.current_schemas(true))[1]) \
             AND (nspname !~ '^pg_toast_temp_' \
             OR nspname = replace((pg_catalog.current_schemas(true))[1], 'pg_temp_', 'pg_toast_temp_'))",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                assert!(
                    rows.iter().any(|r| r[0].as_deref() == Some("public")),
                    "schemas: {rows:?}"
                );
            }
            other => panic!("current_schemas subscript: {other:?}"),
        }
    match e.execute(
        "SELECT typname FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n \
             ON t.typnamespace = n.oid WHERE t.typname = 'float8' \
             AND (n.nspname = 'pg_catalog' OR n.nspname = ANY(current_schemas(true)))",
    ) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
        other => panic!("ANY current_schemas: {other:?}"),
    }
    // pgjdbc getColumns shape pieces: attisdropped filter + nullif.
    match e.execute(
        "SELECT attname FROM pg_attribute WHERE NOT attisdropped AND attnum > 0 ORDER BY attnum",
    ) {
        Ok(QueryResult::Rows(rs)) => assert!(rs.row_count() >= 3),
        other => panic!("attisdropped: {other:?}"),
    }
    match e.execute("SELECT nullif(attidentity, '') FROM pg_attribute LIMIT 1") {
        Ok(QueryResult::Rows(_)) => {}
        other => panic!("nullif: {other:?}"),
    }
    // generate_series table function + cacheSQLTypes shape.
    match e.execute("SELECT r FROM generate_series(1, 3) AS s(r) ORDER BY r") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.to_text_rows(),
                vec![
                    vec![Some("1".into())],
                    vec![Some("2".into())],
                    vec![Some("3".into())]
                ]
            );
        }
        other => panic!("generate_series: {other:?}"),
    }
    match e.execute(
            "SELECT typinput='pg_catalog.array_in'::regproc AS is_array, typtype, typname, pg_type.oid \
             FROM pg_catalog.pg_type \
             LEFT JOIN (SELECT ns.oid AS nspoid, ns.nspname, r.r FROM pg_namespace AS ns \
             JOIN (SELECT s.r, (current_schemas(false))[s.r] AS nspname \
             FROM generate_series(1, array_upper(current_schemas(false), 1)) AS s(r)) AS r \
             USING (nspname)) AS sp ON sp.nspoid = typnamespace \
             ORDER BY pg_type.oid DESC",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                assert!(rs.row_count() >= 14, "cache rows {}", rs.row_count());
            }
            other => panic!("cacheSQLTypes shape: {other:?}"),
        }
    // pgjdbc getTypeInfo shape: correlated relkind subquery on typrelid.
    match e.execute(
        "SELECT t.typname, t.oid FROM pg_catalog.pg_type t \
             JOIN pg_catalog.pg_namespace n ON (t.typnamespace = n.oid) \
             WHERE n.nspname != 'pg_toast' AND (t.typrelid = 0 OR \
             (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid)) \
             AND has_type_privilege(t.oid, 'USAGE')",
    ) {
        Ok(QueryResult::Rows(rs)) => {
            assert!(rs.row_count() >= 14, "typeinfo rows {}", rs.row_count());
        }
        other => panic!("getTypeInfo shape: {other:?}"),
    }
}

#[test]
fn correlated_subquery_rewrite_and_wildcard_guard() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 2)")
        .expect("insert");
    // User-table correlated EXISTS with an explicit projection is
    // decorrelated by `sql::tvf` (DISTINCT keys + LEFT JOIN, so
    // at most one derived row matches and rows never multiply);
    // the legacy catalog-only rewrite below remains as fallback.
    match e.execute("SELECT x.sym FROM t x WHERE EXISTS (SELECT 1 FROM t y WHERE y.qty = x.qty)") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.row_count(), 1, "correlated EXISTS rows");
        }
        other => panic!("user-table correlated EXISTS must succeed, got {other:?}"),
    }
    // The same shape against virtual catalog relations (the
    // psql describe use case) is still rewritten and returns
    // only the named columns.
    match e.execute(
        "SELECT t.typname FROM pg_catalog.pg_type t \
             WHERE EXISTS (SELECT 1 FROM pg_catalog.pg_type u WHERE u.oid = t.oid)",
    ) {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.column_names()
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                vec!["typname"]
            );
            assert!(
                rs.row_count() >= 14,
                "catalog EXISTS rows {}",
                rs.row_count()
            );
        }
        other => panic!("catalog correlated EXISTS: {other:?}"),
    }
    // Wildcard projection: rewrite is skipped so the derived
    // helper columns cannot leak; the planner reports Unsupported.
    match e.execute("SELECT * FROM t x WHERE EXISTS (SELECT 1 FROM t y WHERE y.qty = x.qty)") {
        Err(crate::Error::Unsupported(_)) => {}
        other => panic!("wildcard correlated EXISTS must be Unsupported, got {other:?}"),
    }
}

fn rows_of(e: &crate::Engine, sql: &str) -> Vec<Vec<Value>> {
    match e.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs.rows().to_vec(),
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn quoted_null_in_text_array_is_not_sql_null() {
    // pgjdbc getSQLKeywords() runs exactly:
    //   select string_agg(word, ',') from pg_get_keywords()
    //   where word <> ALL ('{<standard keywords>,"null",...}'::text[])
    // The double-quoted `"null"` is the literal *string* "null". If
    // it is mistaken for SQL NULL the `<> ALL` (NOT IN) becomes NULL
    // for every row, string_agg returns NULL and pgjdbc caches a
    // null keyword list. Keep it a string so non-standard keywords
    // survive the filter.
    let e = crate::Engine::in_memory();
    let got = rows_of(
        &e,
        "SELECT string_agg(word, ',') FROM pg_get_keywords() \
             WHERE word <> ALL ('{begin,returning,\"null\",TRUE,FALSE}'::text[])",
    );
    match &got[0][0] {
        Value::Text(s) => {
            assert!(s.contains("analyse"), "keyword lost: {s}");
            assert!(!s.contains("returning"), "filtered keyword kept: {s}");
            assert!(!s.contains("begin"), "filtered keyword kept: {s}");
        }
        other => panic!("quoted \"null\" poisoned NOT IN: {other:?}"),
    }
    // Edge: an UNQUOTED `null` really is NULL and, per SQL semantics,
    // poisons NOT IN so no rows survive (string_agg -> NULL).
    let poisoned = rows_of(
        &e,
        "SELECT string_agg(word, ',') FROM pg_get_keywords() \
             WHERE word <> ALL ('{null}'::text[])",
    );
    assert_eq!(poisoned[0][0], Value::Null);
}

#[test]
fn interval_epoch_date_part_and_arithmetic() {
    // Older Grafana `$__timeGroup` / `$__timeFilter` expansions use
    // extract/date_part over interval literals and timestamp ±
    // interval arithmetic.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
        .expect("insert");
    let base = match &rows_of(&e, "SELECT ts FROM t")[0][0] {
        Value::Timestamp(ns) => *ns,
        other => panic!("base ts: {other:?}"),
    };
    assert_eq!(
        rows_of(
            &e,
            "SELECT extract(epoch from interval '60 seconds') FROM t"
        )[0][0]
            .to_text(),
        Some("60.000000".to_string())
    );
    assert_eq!(
        rows_of(&e, "SELECT date_part('epoch', interval '1 hour') FROM t")[0][0],
        Value::Float(3600.0)
    );
    assert_eq!(
        rows_of(
            &e,
            "SELECT extract(day from interval '2 days 3 hours') FROM t"
        )[0][0]
            .to_text(),
        Some("2".to_string())
    );
    assert_eq!(
        rows_of(&e, "SELECT ts + interval '1 day' FROM t")[0][0],
        Value::Timestamp(base + 86_400_000_000_000)
    );
    assert_eq!(
        rows_of(&e, "SELECT ts - interval '1 hour' FROM t")[0][0],
        Value::Timestamp(base - 3_600_000_000_000)
    );
    assert_eq!(
        rows_of(&e, "SELECT interval '30 minutes' + ts FROM t")[0][0],
        Value::Timestamp(base + 1_800_000_000_000)
    );
    // Per-field signs: a leading sign belongs to its own field only
    // (`-1 day 2 hours` is -1 day + 2 hours, as in PostgreSQL).
    assert_eq!(
        rows_of(
            &e,
            "SELECT extract(epoch from interval '-1 day 2 hours') FROM t"
        )[0][0]
            .to_text(),
        Some("-79200.000000".to_string())
    );
    assert_eq!(
        rows_of(
            &e,
            "SELECT extract(epoch from interval '-1 day -2 hours') FROM t"
        )[0][0]
            .to_text(),
        Some("-93600.000000".to_string())
    );
    assert_eq!(
        rows_of(
            &e,
            "SELECT extract(epoch from interval '1 day -2 hours') FROM t"
        )[0][0]
            .to_text(),
        Some("79200.000000".to_string())
    );
    // Calendar units in `epoch` follow PostgreSQL's convention
    // (1 month = 30 days) via PgInterval::total_ns_pg.
    assert_eq!(
        rows_of(&e, "SELECT extract(epoch from interval '1 month') FROM t")[0][0].to_text(),
        Some("2592000.000000".to_string())
    );
}

#[test]
fn qualified_operator_spelling_executes() {
    // pg_dump 18 catalog queries spell comparisons as
    // OPERATOR(pg_catalog.=) / OPERATOR(pg_catalog.~); the
    // generic-dialect parser cannot tokenise those, so the
    // pre-parse rewrite lowers them to the bare operators
    // (constraints4 F6 follow-up).
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG, s SYMBOL)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1, 'abc')")
        .expect("insert");
    assert_eq!(
        rows_of(&e, "SELECT x FROM t WHERE x OPERATOR(pg_catalog.=) 1")[0][0],
        Value::Long(1)
    );
    assert_eq!(
        rows_of(&e, "SELECT x FROM t WHERE s OPERATOR(pg_catalog.~) 'b'")[0][0],
        Value::Long(1)
    );
    // String literals mentioning OPERATOR( are untouched.
    assert_eq!(
        rows_of(&e, "SELECT 'OPERATOR(pg_catalog.=)' FROM t")[0][0].to_text(),
        Some("OPERATOR(pg_catalog.=)".to_string())
    );
}

#[test]
fn pg_attribute_lists_system_columns() {
    // F10 (constraints4): PostgreSQL lists
    // ctid/xmin/cmin/xmax/cmax/tableoid at attnum -1..-6 on
    // ordinary tables (values verified on the PG 18.7 oracle).
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG PRIMARY KEY)")
        .expect("create");
    let rows = rows_of(
        &e,
        "SELECT a.attname, a.attnum FROM pg_attribute a \
             JOIN pg_class c ON a.attrelid = c.oid \
             WHERE c.relname = 't' ORDER BY a.attnum",
    );
    let got: Vec<(String, i64)> = rows
        .iter()
        .map(|r| {
            (
                r[0].to_text().unwrap(),
                match &r[1] {
                    Value::Long(n) => *n,
                    other => panic!("attnum: {other:?}"),
                },
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("tableoid".to_string(), -6),
            ("cmax".to_string(), -5),
            ("xmax".to_string(), -4),
            ("cmin".to_string(), -3),
            ("xmin".to_string(), -2),
            ("ctid".to_string(), -1),
            ("ts".to_string(), 1),
            ("x".to_string(), 2),
        ]
    );
}

#[test]
fn pg_get_indexdef_with_attnum_returns_column() {
    // F8 (constraints4): pg_get_indexdef(oid, attnum) returns
    // the indexed column, not the full CREATE INDEX text;
    // the 1-arg form keeps the full definition.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)")
        .expect("create");
    // Reading pg_index once publishes the definitions.
    let oid = match &rows_of(&e, "SELECT indexrelid FROM pg_index LIMIT 1")[0][0] {
        Value::Long(n) => *n,
        other => panic!("indexrelid: {other:?}"),
    };
    assert_eq!(
        rows_of(&e, &format!("SELECT pg_get_indexdef({oid}, 1)"))[0][0].to_text(),
        Some("id".to_string())
    );
    let full = rows_of(&e, &format!("SELECT pg_get_indexdef({oid})"))[0][0]
        .to_text()
        .unwrap();
    assert!(full.contains("CREATE UNIQUE INDEX"), "{full}");
}

#[test]
fn desc_index_indoption_and_pgjdbc_shape() {
    // pgjdbc getIndexInfo derives ASC_OR_DESC from
    // `indoption[ordinal-1] & 1`, COLUMN_NAME from
    // pg_get_indexdef(oid, attnum), and PAGES from relpages.
    // DESC indexes must read back exactly as in PostgreSQL.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, a LONG, b LONG, c LONG)")
        .expect("create");
    e.execute("CREATE INDEX idx_mixed ON t (a DESC, b ASC)")
        .expect("mixed desc index");
    e.execute("CREATE UNIQUE INDEX idx_c_desc ON t (c DESC)")
        .expect("unique desc index");
    // indoption text (int2vector): DESC = 3, ASC = 0, 0-based.
    let opt = |rel: &str| {
        rows_of(
                &e,
                &format!(
                    "SELECT i.indoption FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE ic.relname = '{rel}'"
                ),
            )[0][0]
                .to_text()
                .unwrap()
    };
    assert_eq!(opt("idx_mixed"), "3 0");
    assert_eq!(opt("idx_c_desc"), "3");
    // pgjdbc's derived-table shape, verbatim structure.
    let r = rows_of(
        &e,
        "SELECT tmp.INDEX_NAME, tmp.ORDINAL_POSITION, \
             CASE tmp.I_INDOPTION[tmp.ORDINAL_POSITION - 1] & 1::smallint \
               WHEN 1 THEN 'D' ELSE 'A' END \
             FROM (SELECT ci.relname AS INDEX_NAME, \
                    (information_schema._pg_expandarray(i.indkey)).n AS ORDINAL_POSITION, \
                    i.indoption AS I_INDOPTION \
                   FROM pg_catalog.pg_class ct \
                   JOIN pg_catalog.pg_index i ON ct.oid = i.indrelid \
                   JOIN pg_catalog.pg_class ci ON ci.oid = i.indexrelid \
                   WHERE ct.relname = 't') tmp \
             ORDER BY tmp.INDEX_NAME, tmp.ORDINAL_POSITION",
    );
    let got: Vec<(String, String, char)> = r
        .iter()
        .map(|row| {
            (
                row[0].to_text().unwrap(),
                row[1].to_text().unwrap(),
                row[2].to_text().unwrap().chars().next().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("idx_c_desc".to_string(), "1".to_string(), 'D'),
            ("idx_mixed".to_string(), "1".to_string(), 'D'),
            ("idx_mixed".to_string(), "2".to_string(), 'A'),
        ],
        "ASC_OR_DESC rows: {r:?}"
    );
    // pg_get_indexdef(oid, attnum) returns the bare column;
    // the 1-arg form keeps DESC in the definition.
    let oid = match &rows_of(
            &e,
            "SELECT indexrelid FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE ic.relname = 'idx_mixed'",
        )[0][0]
        {
            Value::Long(n) => *n,
            other => panic!("indexrelid: {other:?}"),
        };
    assert_eq!(
        rows_of(&e, &format!("SELECT pg_get_indexdef({oid}, 1)"))[0][0].to_text(),
        Some("a".to_string())
    );
    assert_eq!(
        rows_of(&e, &format!("SELECT pg_get_indexdef({oid}, 2)"))[0][0].to_text(),
        Some("b".to_string())
    );
    let full = rows_of(&e, &format!("SELECT pg_get_indexdef({oid})"))[0][0]
        .to_text()
        .unwrap();
    assert!(full.contains("DESC"), "full def keeps DESC: {full}");
    // Index relpages is 1 (one btree page), as in PostgreSQL.
    assert_eq!(
        rows_of(
            &e,
            "SELECT relpages FROM pg_class WHERE relname = 'idx_c_desc'"
        )[0][0]
            .to_text(),
        Some("1".to_string())
    );
    // Bitwise operators exist for integer operands and refuse
    // text operands instead of silently coercing.
    assert_eq!(
        rows_of(&e, "SELECT 6 & 3, 6 | 3")[0][0].to_text(),
        Some("2".to_string())
    );
    assert_eq!(
        rows_of(&e, "SELECT 6 & 3, 6 | 3")[0][1].to_text(),
        Some("7".to_string())
    );
    assert!(e.execute("SELECT 'x' & 1").is_err());
}

#[test]
fn catalog_key_vector_subscript_executes() {
    // F7 (constraints4): psql \d+ joins pg_attribute on
    // `a.attnum = c.conkey[1]` for named NOT NULL constraints;
    // the subscript must execute, not degrade to NULL.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, a LONG NOT NULL)")
        .expect("create");
    // Bare subscript in projection (PK conkey[1] = attnum of id).
    let bare = rows_of(
        &e,
        "SELECT conkey[1] FROM pg_constraint WHERE contype = 'p'",
    );
    assert_eq!(bare[0][0], Value::Long(2), "bare conkey[1]: {bare:?}");
    let rows = rows_of(
        &e,
        "SELECT c.conname, a.attname FROM pg_catalog.pg_constraint c \
             JOIN pg_catalog.pg_attribute a ON \
             (a.attrelid = c.conrelid AND a.attnum = c.conkey[1]) \
             WHERE c.contype = 'n' ORDER BY a.attname",
    );
    let got: Vec<String> = rows
        .iter()
        .map(|r| format!("{}:{}", r[0].to_text().unwrap(), r[1].to_text().unwrap()))
        .collect();
    assert_eq!(
        got,
        vec!["t_a_not_null:a".to_string(), "t_id_not_null:id".to_string()]
    );
    // psql \d+ form: conrelid compared against the fetched oid
    // cast through ::regclass (numeric input = the oid itself).
    let oid = match &rows_of(&e, "SELECT oid FROM pg_class WHERE relname = 't'")[0][0] {
        Value::Long(n) => *n,
        other => panic!("oid: {other:?}"),
    };
    let rows = rows_of(
        &e,
        &format!(
            "SELECT c.conname, a.attname FROM pg_catalog.pg_constraint c \
                 JOIN pg_catalog.pg_attribute a ON \
                 (a.attrelid = c.conrelid AND a.attnum = c.conkey[1]) \
                 WHERE c.contype = 'n' AND c.conrelid = '{oid}'::pg_catalog.regclass \
                 ORDER BY a.attnum"
        ),
    );
    assert_eq!(rows.len(), 2, "regclass-cast form: {rows:?}");
}

#[test]
fn acldefault_returns_owner_acl() {
    // pg_dump selects acldefault('n', owner) for namespaces
    // (constraints4 F6); it must not be an unknown function.
    let e = crate::Engine::in_memory();
    let txt = rows_of(&e, "SELECT acldefault('n', 10)")[0][0]
        .to_text()
        .unwrap();
    assert!(txt.starts_with("{esuyo="), "{txt}");
    assert!(txt.ends_with("/esuyo}"), "{txt}");
}

#[test]
fn acldefault_object_type_letters_match_oracle() {
    // measured on PostgreSQL 18.7 (acldefault_sql):
    // 'S' owner U, 's' owner rwU, 'f' PUBLIC X + owner X,
    // 'd' PUBLIC Tc + owner CTc.
    let e = crate::Engine::in_memory();
    let q = |t: char| {
        rows_of(&e, &format!("SELECT acldefault('{t}', 10)"))[0][0]
            .to_text()
            .unwrap()
    };
    assert_eq!(q('S'), "{esuyo=U/esuyo}");
    assert_eq!(q('s'), "{esuyo=rwU/esuyo}");
    assert_eq!(q('f'), "{=X/esuyo,esuyo=X/esuyo}");
    assert_eq!(q('d'), "{=Tc/esuyo,esuyo=CTc/esuyo}");
}

#[test]
fn information_schema_numeric_typmod_decode() {
    // data_type is format_type(atttypid, NULL) — the
    // undecorated base name — and precision/scale decode from the
    // typmod (PG16 fixture _pg_numeric_precision/_scale; PG18.7
    // oracle: numeric(12,2) -> data_type 'numeric', 12, radix 10, 2).
    // Before the fix data_type rendered `numeric(786434)`.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (a NUMERIC(12,2), b VARCHAR(10), c NUMERIC)")
        .expect("create");
    let rows = rows_of(
        &e,
        "SELECT data_type, numeric_precision, numeric_precision_radix, \
             numeric_scale FROM information_schema.columns \
             WHERE table_name = 't' ORDER BY ordinal_position",
    );
    let cell = |r: usize, c: usize| rows[r][c].to_text();
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(cell(0, 0).as_deref(), Some("numeric"));
    assert_eq!(cell(0, 1).as_deref(), Some("12"));
    assert_eq!(cell(0, 2).as_deref(), Some("10"));
    assert_eq!(cell(0, 3).as_deref(), Some("2"));
    assert_eq!(cell(1, 0).as_deref(), Some("character varying"));
    assert_eq!(cell(1, 1), None);
    assert_eq!(cell(1, 2), None);
    assert_eq!(cell(1, 3), None);
    assert_eq!(cell(2, 0).as_deref(), Some("numeric"));
    assert_eq!(cell(2, 1), None, "unconstrained numeric precision");
    assert_eq!(cell(2, 2).as_deref(), Some("10"));
    assert_eq!(cell(2, 3), None, "unconstrained numeric scale");
}

#[test]
fn expandarray_metadata_shapes_execute() {
    // F8 (constraints4): pgjdbc getPrimaryKeys/getIndexInfo
    // `_pg_expandarray` shapes must return real key attnums and
    // ordinals instead of degrading to NULL.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)")
        .expect("create");
    // Same-select (expandarray).n /.x (getIndexInfo
    // ORDINAL_POSITION).
    let rows = rows_of(
        &e,
        "SELECT (information_schema._pg_expandarray(i.indkey)).n, \
             (information_schema._pg_expandarray(i.indkey)).x \
             FROM pg_index i",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0][0], Value::Long(1), "ordinality: {rows:?}");
    assert_eq!(rows[0][1], Value::Long(2), "attnum: {rows:?}");
    // Derived-table shape (getIndexInfo legacy): `(i.keys).x`
    // in the outer JOIN ON.
    let rows = rows_of(
        &e,
        "SELECT a.attname FROM pg_catalog.pg_class ct \
             JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid) \
             JOIN (SELECT i.indexrelid, i.indrelid, \
             information_schema._pg_expandarray(i.indkey) AS keys \
             FROM pg_catalog.pg_index i) i \
             ON (a.attnum = (i.keys).x AND a.attrelid = i.indrelid) \
             WHERE ct.relname = 't'",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0][0].to_text().as_deref(), Some("id"), "{rows:?}");
    // getPrimaryKeys wrapper: inner KEY_SEQ + KEYS items,
    // outer filter on `(result.KEYS).x`.
    let rows = rows_of(
        &e,
        "SELECT result.COLUMN_NAME, result.KEY_SEQ, result.PK_NAME FROM \
             (SELECT a.attname AS COLUMN_NAME, \
             (information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ, \
             information_schema._pg_expandarray(i.indkey) AS KEYS, \
             a.attnum AS A_ATTNUM, ci.relname AS PK_NAME \
             FROM pg_catalog.pg_class ct \
             JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid) \
             JOIN pg_catalog.pg_index i ON (a.attrelid = i.indrelid) \
             JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) \
             WHERE i.indisprimary) result \
             WHERE result.A_ATTNUM = (result.KEYS).x",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0][0].to_text().as_deref(), Some("id"), "{rows:?}");
    assert_eq!(rows[0][1], Value::Long(1), "KEY_SEQ: {rows:?}");
    assert!(
        rows[0][2].to_text().unwrap().ends_with("_pkey"),
        "PK_NAME: {rows:?}"
    );
}

#[test]
fn tableoid_substitution_keeps_column_name() {
    // `alias.tableoid` on a virtual catalog substitutes the
    // relation oid; the output column must still be named
    // `tableoid` (pg_dump looks it up by name and crashes on
    // a miss).
    let e = crate::Engine::in_memory();
    match e.execute("SELECT n.tableoid FROM pg_namespace n ORDER BY n.oid LIMIT 1") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.column_names().first().map(String::as_str),
                Some("tableoid")
            );
            // Real PG catalog oid (pg_dump keys objects by
            // (tableoid, oid)).
            assert_eq!(rs.rows()[0][0], Value::Long(2615));
        }
        other => panic!("{other:?}"),
    }
    // Bare `tableoid` from a single-relation catalog query
    // (pg_dump's types query selects it unqualified from
    // pg_type).
    match e.execute("SELECT tableoid FROM pg_type LIMIT 1") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.column_names().first().map(String::as_str),
                Some("tableoid")
            );
            assert_eq!(rs.rows()[0][0], Value::Long(1247));
        }
        other => panic!("{other:?}"),
    }
    // pg_dump's types-query shape: bare `tableoid` plus a
    // scalar subquery over a *different* catalog in the select
    // list. The outer relation (pg_type) still owns the bare
    // column; subquery relations must not block substitution.
    match e.execute("SELECT tableoid, (SELECT max(oid) FROM pg_class) FROM pg_type LIMIT 1") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.column_names().first().map(String::as_str),
                Some("tableoid")
            );
            assert_eq!(rs.rows()[0][0], Value::Long(1247));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn array_remove_drops_matching_elements() {
    // pg_dump strips check_option entries from reloptions via
    // nested array_remove calls (constraints4 F6).
    let e = crate::Engine::in_memory();
    let v = rows_of(&e, "SELECT array_remove(ARRAY['a','b','a'], 'a')")[0][0]
        .to_text()
        .unwrap();
    assert_eq!(v, "{b}");
    let v = rows_of(&e, "SELECT array_remove(NULL, 'a')")[0][0].clone();
    assert_eq!(v, Value::Null);
}

#[test]
fn lock_table_is_accepted_noop() {
    // pg_dump locks tables (ACCESS SHARE) before COPY; the
    // statement must succeed as a no-op command.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    match e.execute("LOCK TABLE public.t IN ACCESS SHARE MODE") {
        Ok(QueryResult::Command { tag, .. }) => assert_eq!(tag, "LOCK TABLE"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn interval_arithmetic_operand_rules() {
    // Intervals are real engine values now (PgInterval): TIMESTAMP ±
    // interval folds to nanoseconds in the planner where the other
    // operand is a plain timestamp, interval ± interval and bare
    // interval expressions evaluate as intervals, but mixing an
    // interval with a numeric operand must be an error — before the
    // planner fix, the syntactic rewrite folded the literal to a
    // LONG and `x + interval '1 day'` returned x + 86400000000000.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG, d DOUBLE)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1, 1.5)")
        .expect("insert");
    for sql in [
        "SELECT x + interval '1 day' FROM t",
        "SELECT interval '1 day' + x FROM t",
        "SELECT d + interval '1 day' FROM t",
        "SELECT x - interval '1 day' FROM t",
        "SELECT interval '1 day' - ts FROM t",
    ] {
        assert!(e.execute(sql).is_err(), "must error: {sql}");
    }
    // Positive controls still work.
    let base = match &rows_of(&e, "SELECT ts FROM t")[0][0] {
        Value::Timestamp(ns) => *ns,
        other => panic!("base ts: {other:?}"),
    };
    assert_eq!(
        rows_of(&e, "SELECT ts + interval '1 day' FROM t")[0][0],
        Value::Timestamp(base + 86_400_000_000_000)
    );
    assert_eq!(
        rows_of(&e, "SELECT interval '1 day' + ts FROM t")[0][0],
        Value::Timestamp(base + 86_400_000_000_000)
    );
    // Interval ± interval, bare intervals and unary minus evaluate
    // field-wise as PgInterval values (PostgreSQL semantics).
    use crate::sql::tz::PgInterval;
    let hour_ns = 3_600_000_000_000i64;
    assert_eq!(
        rows_of(&e, "SELECT interval '1 day' + interval '1 hour' FROM t")[0][0],
        Value::Interval(PgInterval {
            months: 0,
            days: 1,
            ns: hour_ns,
        })
    );
    assert_eq!(
        rows_of(&e, "SELECT interval '1 day' - interval '1 hour' FROM t")[0][0],
        Value::Interval(PgInterval {
            months: 0,
            days: 1,
            ns: -hour_ns,
        })
    );
    assert_eq!(
        rows_of(&e, "SELECT interval '1 day' FROM t")[0][0],
        Value::Interval(PgInterval {
            months: 0,
            days: 1,
            ns: 0,
        })
    );
    assert_eq!(
        rows_of(&e, "SELECT -interval '1 day' FROM t")[0][0],
        Value::Interval(PgInterval {
            months: 0,
            days: -1,
            ns: 0,
        })
    );
}

#[test]
fn values_union_operand_and_standalone() {
    // psql `\d <table>` ends its describe query with
    // `UNION ALL VALUES ('<oid>'::pg_catalog.regclass)`.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    assert_eq!(
        rows_of(&e, "SELECT 1 AS x UNION ALL VALUES (2), (3)"),
        vec![
            vec![Value::Long(1)],
            vec![Value::Long(2)],
            vec![Value::Long(3)]
        ]
    );
    assert_eq!(rows_of(&e, "VALUES (1), (2)").len(), 2);
    // Edge: arity mismatch between arms is an error, not truncation.
    assert!(e.execute("SELECT 1 AS x UNION ALL VALUES (2, 3)").is_err());
}

#[test]
fn insert_returning_star_and_columns() {
    // pgjdbc `Statement.getGeneratedKeys` appends `RETURNING *`;
    // explicit RETURNING lists must round-trip the stored rows.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG)")
        .expect("create");
    match e.execute(
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 7), \
             ('2026-12-11 10:01:00', 'MSFT', 8) RETURNING *",
    ) {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.column_names(),
                &["ts".to_string(), "sym".to_string(), "x".to_string()]
            );
            assert_eq!(rs.row_count(), 2);
            assert_eq!(rs.rows()[0][2], Value::Long(7));
            assert_eq!(rs.rows()[1][2], Value::Long(8));
            assert_eq!(rs.rows()[0][1], Value::Text("AAPL".to_string()));
            assert_eq!(rs.rows()[1][1], Value::Text("MSFT".to_string()));
            assert!(matches!(rs.rows()[0][0], Value::Timestamp(_)));
        }
        other => panic!("RETURNING *: {other:?}"),
    }
    match e.execute("INSERT INTO t (ts, x) VALUES ('2026-12-11 10:02:00', 9) RETURNING x, sym AS s")
    {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.column_names(), &["x".to_string(), "s".to_string()]);
            assert_eq!(rs.rows()[0], vec![Value::Long(9), Value::Null]);
        }
        other => panic!("RETURNING list: {other:?}"),
    }
    // Edge: unknown RETURNING columns are rejected at plan time.
    assert!(e
        .execute("INSERT INTO t VALUES ('2026-12-11 10:02:00', 'IBM', 1) RETURNING nosuch")
        .is_err());
}

#[test]
fn metadata_expandarray_and_subscript_degrade() {
    // pgjdbc getPrimaryKeys/getIndexInfo/getImportedKeys shapes over
    // the empty virtual pg_index/pg_constraint stubs.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
        .expect("insert");
    for sql in [
        "SELECT (information_schema._pg_expandarray(i.indkey)).n FROM pg_index i",
        "SELECT (information_schema._pg_expandarray(i.indkey)).x FROM pg_index i",
        "SELECT con.confkey[1] FROM pg_constraint con",
        "SELECT i.indoption[i.indnatts - 1] & 1::smallint FROM pg_index i",
        "SELECT con.conkey[pos.n] FROM pg_constraint con, generate_series(1, 2) pos(n)",
    ] {
        match e.execute(sql) {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.row_count(), 0, "{sql}");
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
    // The NULL degradations above are for metadata statements only.
    // An ordinary user query must keep the Unsupported error it had
    // before those rewrites existed: subscripts and `.x`/`.n` field
    // accesses on non-literals, and `_pg_expandarray`, all error.
    for sql in [
        "SELECT x[1] FROM t",
        "SELECT ('{10,20,30}'::long[])[2] FROM t",
        "SELECT (x).x FROM (SELECT 1 AS x) t",
        "SELECT (information_schema._pg_expandarray(x)).n FROM t",
    ] {
        assert!(e.execute(sql).is_err(), "ordinary query must error: {sql}");
    }
    // Literal array-text subscripts still resolve (1-based) in a
    // catalog-only statement.
    assert_eq!(
        rows_of(
            &e,
            "SELECT ('{10,20,30}'::long[])[2] FROM pg_get_keywords() LIMIT 1"
        )[0][0],
        Value::Long(20)
    );
    // Edge: out-of-range literal subscript is NULL, like PostgreSQL.
    assert_eq!(
        rows_of(
            &e,
            "SELECT ('{10,20,30}'::long[])[9] FROM pg_get_keywords() LIMIT 1"
        )[0][0],
        Value::Null
    );
}

#[test]
fn keywords_and_extensions_tvf_stubs() {
    // pgjdbc getSQLKeywords: string_agg over pg_get_keywords()
    // minus the standard keywords via `<> ALL`. psql `\dx` lists
    // pg_available_extensions() with positional alias columns.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    match rows_of(&e, "SELECT string_agg(word, ',') FROM pg_get_keywords()")[0][0].clone() {
        Value::Text(s) => {
            assert!(s.contains("analyse"), "keywords: {s}");
            assert!(s.contains("returning"), "keywords: {s}");
        }
        other => panic!("string_agg keywords: {other:?}"),
    }
    let kept = rows_of(
        &e,
        "SELECT word FROM pg_get_keywords() WHERE word <> ALL ('{analyse}'::text[])",
    );
    assert!(!kept.is_empty(), "some keywords must survive the filter");
    assert!(kept.iter().all(|r| r[0] != Value::Text("analyse".into())));
    // Edge: filtering every stub word leaves zero rows (the
    // string_agg-over-empty NULL is the client's problem, as in PG).
    let none_left = rows_of(
            &e,
            "SELECT word FROM pg_get_keywords() WHERE word <> ALL \
             ('{analyse,concurrently,returning,freeze,ilike,verbose,checkpoint,listen,\
              notify,unlisten,reindex,reset,discard,cluster,comment,vacuum,begin,do,TRUE,FALSE}'::text[])",
        );
    assert_eq!(none_left.len(), 0);
    match e.execute(
        "SELECT ae.name, ae.default_version, ae.comment \
             FROM pg_available_extensions() ae(name, default_version, comment)",
    ) {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 0),
        other => panic!("pg_available_extensions: {other:?}"),
    }
}

#[test]
fn array_length_scalar() {
    // psql 17+ `\l`/`\dp` test `array_length(acl, 1) = 0`.
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
        .expect("insert");
    assert_eq!(
        rows_of(&e, "SELECT array_length('{1,2,3}', 1) FROM t")[0][0],
        Value::Long(3)
    );
    // Edge: dimensions other than 1 (and NULL arrays) are NULL.
    assert_eq!(
        rows_of(&e, "SELECT array_length('{1,2,3}', 2) FROM t")[0][0],
        Value::Null
    );
    assert_eq!(
        rows_of(&e, "SELECT array_length(NULL, 1) FROM t")[0][0],
        Value::Null
    );
}

/// The AST-reuse inference entry point (pgwire Parse
/// path) must agree with the sql-text version and with
/// `prepare()`, including INSERT/UPDATE target tables (which the
/// named-tables gather must include) and the exclusion of
/// unreferenced and virtual catalog tables. N=10 cases.
#[test]
#[allow(clippy::type_complexity)]
fn inferred_types_parsed_matches_sql_version() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE pt (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create pt");
    e.execute("CREATE TABLE other (ts DOUBLE, qty LONG)")
        .expect("create other");
    let cases: Vec<(&str, &[Option<u32>], Option<(usize, Vec<Option<u32>>)>)> = vec![
        (
            "SELECT qty FROM pt WHERE ts = $1 AND sym = $2",
            &[None, None],
            Some((2, vec![Some(1114), Some(25)])),
        ),
        // Unreferenced table `other` has a conflicting `ts` type;
        // it must not participate (named gather).
        (
            "SELECT qty FROM pt WHERE ts = $1",
            &[None],
            Some((1, vec![Some(1114)])),
        ),
        // Ambiguous unqualified column across both FROM tables.
        (
            "SELECT pt.qty FROM pt JOIN other ON pt.ts = other.ts WHERE ts = $1",
            &[None],
            Some((1, vec![None])),
        ),
        ("SELECT $1::bigint + 1", &[None], Some((1, vec![Some(20)]))),
        ("SELECT $1", &[None], Some((1, vec![None]))),
        (
            "INSERT INTO pt VALUES ($1, $2, $3)",
            &[None, None, None],
            Some((3, vec![Some(1114), Some(25), Some(20)])),
        ),
        (
            "UPDATE pt SET qty = $1 WHERE ts = $2",
            &[None, None],
            Some((2, vec![Some(20), Some(1114)])),
        ),
        // Unknown table: parses, infers nothing.
        (
            "SELECT x FROM nosuch WHERE ts = $1",
            &[None],
            Some((1, vec![None])),
        ),
        // Virtual catalog tables stay excluded from inference.
        (
            "SELECT relname FROM pg_class WHERE relname = $1",
            &[None],
            Some((1, vec![None])),
        ),
        // Explicit client hint wins, other slot still inferred.
        (
            "SELECT qty FROM pt WHERE ts = $1 AND sym = $2",
            &[Some(1184), None],
            Some((2, vec![Some(1184), Some(25)])),
        ),
    ];
    assert_eq!(cases.len(), 10, "N cases examined");
    for (sql, hints, want) in &cases {
        let by_sql = e.inferred_param_count_types(sql, hints);
        assert_eq!(&by_sql, want, "sql-text inference: {sql}");
        let (stmt, _) = e.parse_one(sql).expect("parse");
        let by_ast = e.inferred_param_count_types_parsed(&stmt, hints);
        assert_eq!(&by_ast, want, "parsed inference: {sql}");
    }
}

/// #605: parameter types in IN lists, `= ANY(...)`/`<> ALL(...)`,
/// BETWEEN bounds and LIMIT/OFFSET/FETCH must be reported like
/// PostgreSQL 18.7 (verified against the oracle: IN -> element
/// type, ANY -> array type, LIMIT/OFFSET/FETCH -> int8), instead
/// of OID 705 unknown. N=19 inference cases.
#[test]
fn inferred_types_in_any_limit_605() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, a INT, b TEXT, c LONG)")
        .expect("create t");
    let cases: Vec<(&str, Vec<Option<u32>>)> = vec![
        ("SELECT a FROM t WHERE a = $1", vec![Some(23)]),
        (
            "SELECT a FROM t WHERE a IN ($1, $2)",
            vec![Some(23), Some(23)],
        ),
        (
            "SELECT a FROM t WHERE a NOT IN ($1, $2)",
            vec![Some(23), Some(23)],
        ),
        (
            "SELECT a FROM t WHERE ts IN ($1, $2)",
            vec![Some(1114), Some(1114)],
        ),
        ("SELECT a FROM t WHERE b IN ($1)", vec![Some(25)]),
        ("SELECT a FROM t WHERE a IN (1, $1)", vec![Some(23)]),
        ("SELECT a FROM t WHERE a = ANY($1)", vec![Some(1007)]),
        ("SELECT a FROM t WHERE a < ANY($1)", vec![Some(1007)]),
        ("SELECT a FROM t WHERE a <> ALL($1)", vec![Some(1007)]),
        ("SELECT a FROM t WHERE ts = ANY($1)", vec![Some(1115)]),
        ("SELECT a FROM t WHERE b = ANY($1)", vec![Some(1009)]),
        ("SELECT a FROM t WHERE c = ANY($1)", vec![Some(1016)]),
        ("SELECT a FROM t LIMIT $1", vec![Some(20)]),
        ("SELECT a FROM t LIMIT $1::int", vec![Some(23)]),
        ("SELECT a FROM t LIMIT $1::bigint", vec![Some(20)]),
        ("SELECT a FROM t LIMIT 10 OFFSET $1", vec![Some(20)]),
        (
            "SELECT a FROM t LIMIT $1 OFFSET $2",
            vec![Some(20), Some(20)],
        ),
        ("SELECT a FROM t FETCH FIRST $1 ROWS ONLY", vec![Some(20)]),
        (
            "SELECT a FROM t WHERE a BETWEEN $1 AND $2",
            vec![Some(23), Some(23)],
        ),
    ];
    assert_eq!(cases.len(), 19, "N cases examined");
    for (sql, want) in &cases {
        let got = e
            .inferred_param_count_types(sql, &[None; 4])
            .unwrap_or_else(|| panic!("inference failed: {sql}"));
        assert_eq!(got.1, *want, "inferred types: {sql}");
        // `prepare` (the Describe path) must also succeed and agree.
        let p = e
            .prepare(sql)
            .unwrap_or_else(|err| panic!("prepare {sql}: {err:?}"));
        assert_eq!(p.param_count, want.len(), "prepare count: {sql}");
        assert_eq!(&p.param_types, want, "prepare types: {sql}");
    }
    // An explicit client hint still wins over inference.
    let got = e
        .inferred_param_count_types("SELECT a FROM t WHERE a IN ($1, $2)", &[Some(20), None])
        .expect("hint case");
    assert_eq!(got.1, vec![Some(20), Some(23)]);
    // A cast element keeps its own type beside an inferred one.
    let got = e
        .inferred_param_count_types("SELECT a FROM t WHERE a IN ($1::int, $2)", &[None, None])
        .expect("cast case");
    assert_eq!(got.1, vec![Some(23), Some(23)]);
    // `ANY(ARRAY[$1, $2])` params stay unknown: PostgreSQL types
    // them text and rejects `integer = text` (42883 on 18.7).
    let got = e
        .inferred_param_count_types(
            "SELECT a FROM t WHERE a = ANY(ARRAY[$1, $2])",
            &[None, None],
        )
        .expect("array case");
    assert_eq!(got.1, vec![None, None]);
}

/// #605 execution: a `LIMIT $1::int` bind must run (was 42804),
/// as must bare LIMIT/FETCH binds typed int8, IN binds and
/// `= ANY($1)` array binds under their inferred types.
#[test]
fn execute_in_any_limit_params_605() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, a INT, b TEXT)")
        .expect("create t");
    e.execute(
        "INSERT INTO t VALUES ('2026-01-01 10:00:00', 1, 'x'), \
         ('2026-01-02 10:00:00', 2, 'y'), ('2026-01-03 10:00:00', 3, 'z')",
    )
    .expect("insert");
    let run = |sql: &str, params: &[Value]| -> Vec<Vec<Option<String>>> {
        let (_, hints) = e
            .inferred_param_count_types(sql, &[])
            .unwrap_or_else(|| panic!("inference: {sql}"));
        match e.execute_params_typed(sql, params, &hints) {
            Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
            other => panic!("{sql}: expected rows, got {other:?}"),
        }
    };
    let one = |v: i64| Some(v.to_string());
    assert_eq!(
        run(
            "SELECT a FROM t WHERE a IN ($1, $2) ORDER BY a",
            &[Value::Long(1), Value::Long(3)]
        ),
        vec![vec![one(1)], vec![one(3)]]
    );
    assert_eq!(
        run(
            "SELECT a FROM t WHERE a = ANY($1) ORDER BY a",
            &[Value::Text("{1,2}".to_string())]
        ),
        vec![vec![one(1)], vec![one(2)]]
    );
    assert_eq!(
        run("SELECT a FROM t LIMIT $1", &[Value::Long(2)]),
        vec![vec![one(1)], vec![one(2)]]
    );
    assert_eq!(
        run("SELECT a FROM t LIMIT $1::int", &[Value::Long(2)]),
        vec![vec![one(1)], vec![one(2)]],
        "LIMIT $1::int bind was 42804"
    );
    assert_eq!(
        run(
            "SELECT a FROM t FETCH FIRST $1 ROWS ONLY",
            &[Value::Long(1)]
        ),
        vec![vec![one(1)]]
    );
    // Literal integer-cast LIMIT runs; a text cast still errors.
    match e.execute("SELECT a FROM t LIMIT 2::int") {
        Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 2),
        other => panic!("LIMIT 2::int: {other:?}"),
    }
    assert!(e.execute("SELECT a FROM t LIMIT 2::text").is_err());
}

/// asyncpg 0.32's `INTRO_LOOKUP_TYPES` introspection query (what asyncpg
/// sends, with `$1::oid[]`, when a parameter/result type has no built-in
/// codec). Kept verbatim in markers and structure; whitespace condensed.
const ASYNCPG_INTRO_SQL: &str = r##"
WITH RECURSIVE typeinfo_tree(
    oid, ns, name, kind, basetype, elemtype, elemdelim,
    range_subtype, attrtypoids, attrnames, depth)
AS (
    SELECT ti.oid, ti.ns, ti.name, ti.kind, ti.basetype,
        ti.elemtype, ti.elemdelim, ti.range_subtype,
        ti.attrtypoids, ti.attrnames, 0
    FROM (
        SELECT
            t.oid AS oid, ns.nspname AS ns, t.typname AS name,
            t.typtype AS kind,
            (CASE WHEN t.typtype = 'd' THEN
                (WITH RECURSIVE typebases(oid, depth) AS (
                    SELECT t2.typbasetype AS oid, 0 AS depth
                    FROM pg_type t2 WHERE t2.oid = t.oid
                    UNION ALL
                    SELECT t2.typbasetype AS oid, tb.depth + 1 AS depth
                    FROM pg_type t2, typebases tb
                    WHERE tb.oid = t2.oid AND t2.typbasetype != 0
               ) SELECT oid FROM typebases ORDER BY depth DESC LIMIT 1)
               ELSE NULL
            END) AS basetype,
            t.typelem AS elemtype,
            elem_t.typdelim AS elemdelim,
            COALESCE(range_t.rngsubtype, multirange_t.rngsubtype) AS range_subtype,
            (CASE WHEN t.typtype = 'c' THEN
                (SELECT array_agg(ia.atttypid ORDER BY ia.attnum)
                FROM pg_attribute ia INNER JOIN pg_class c ON (ia.attrelid = c.oid)
                WHERE ia.attnum > 0 AND NOT ia.attisdropped AND c.reltype = t.oid)
                ELSE NULL
            END) AS attrtypoids,
            (CASE WHEN t.typtype = 'c' THEN
                (SELECT array_agg(ia.attname::text ORDER BY ia.attnum)
                FROM pg_attribute ia INNER JOIN pg_class c ON (ia.attrelid = c.oid)
                WHERE ia.attnum > 0 AND NOT ia.attisdropped AND c.reltype = t.oid)
                ELSE NULL
            END) AS attrnames
        FROM pg_catalog.pg_type AS t
            INNER JOIN pg_catalog.pg_namespace ns ON (ns.oid = t.typnamespace)
            LEFT JOIN pg_type elem_t ON (t.typlen = -1 AND t.typelem != 0 AND t.typelem = elem_t.oid)
            LEFT JOIN pg_range range_t ON (t.oid = range_t.rngtypid)
            LEFT JOIN pg_range multirange_t ON (t.oid = multirange_t.rngmultitypid)
    ) AS ti
    WHERE ti.oid = any($1::oid[])
    UNION ALL
    SELECT ti.oid, ti.ns, ti.name, ti.kind, ti.basetype,
        ti.elemtype, ti.elemdelim, ti.range_subtype,
        ti.attrtypoids, ti.attrnames, tt.depth + 1
    FROM (SELECT t.oid AS oid FROM pg_catalog.pg_type t) ti, typeinfo_tree tt
    WHERE (tt.elemtype IS NOT NULL AND ti.oid = tt.elemtype)
        OR (tt.attrtypoids IS NOT NULL AND ti.oid = any(tt.attrtypoids))
        OR (tt.range_subtype IS NOT NULL AND ti.oid = tt.range_subtype)
        OR (tt.basetype IS NOT NULL AND ti.oid = tt.basetype)
)
SELECT DISTINCT *,
    basetype::regtype::text AS basetype_name,
    elemtype::regtype::text AS elemtype_name,
    range_subtype::regtype::text AS range_subtype_name
FROM typeinfo_tree
ORDER BY depth DESC
"##;

#[test]
fn asyncpg_intro_query_665() {
    // Recognition gates on the asyncpg markers only.
    assert!(is_asyncpg_intro_query(ASYNCPG_INTRO_SQL));
    assert!(!is_asyncpg_intro_query(
        "SELECT typname FROM pg_type WHERE oid = 1007"
    ));

    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, a INT, b BIGINT, x TEXT, y TIMESTAMP)")
        .expect("create");
    e.execute(
        "INSERT INTO t VALUES \
         ('2026-01-01 10:00:00', 1, 2, 'x', '2026-01-01 10:00:00'), \
         ('2026-01-02 10:00:00', 2, 3, 'y', '2026-01-02 10:00:00')",
    )
    .expect("insert");

    // Describe: one oid[] parameter and PostgreSQL's result shapes.
    let p = e
        .prepare_typed(ASYNCPG_INTRO_SQL, &[])
        .expect("intro prepares (was: correlated subqueries)");
    assert_eq!(p.param_count, 1);
    assert_eq!(p.param_types, vec![Some(1028)]);
    let names: Vec<&str> = p.result_columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "oid",
            "ns",
            "name",
            "kind",
            "basetype",
            "elemtype",
            "elemdelim",
            "range_subtype",
            "attrtypoids",
            "attrnames",
            "depth",
            "basetype_name",
            "elemtype_name",
            "range_subtype_name",
        ]
    );
    // The cast bind itself reports _oid (1028), not int8[] (1016):
    // asyncpg's codec registry only has a built-in codec for 1028, so
    // the 1016 report looped its introspection forever (#665).
    let pcast = e.prepare("SELECT $1::oid[]").expect("oid[] cast prepares");
    assert_eq!(pcast.param_types, vec![Some(1028)]);
    assert_eq!(p.result_columns[4].ty, SqlType::TypedText(26, -1)); // basetype
    assert_eq!(p.result_columns[3].ty, SqlType::TypedText(18, -1)); // kind
    assert_eq!(p.result_columns[8].ty, SqlType::Array(1028)); // attrtypoids
    assert_eq!(p.result_columns[10].ty, SqlType::Int); // depth

    // Execute for the four ANY element families (int/bigint/text/ts arrays).
    let rows_of_params = |sql: &str, params: &[Value], hints: &[Option<u32>]| match e
        .execute_params_typed(sql, params, hints)
    {
        Ok(QueryResult::Rows(rs)) => rs.rows().to_vec(),
        other => panic!("{sql}: {other:?}"),
    };
    let rows = rows_of_params(
        ASYNCPG_INTRO_SQL,
        &[Value::Text("{1007,1016,1009,1115}".to_string())],
        &[Some(1028)],
    );
    let find = |oid: i64, depth: i64| {
        rows.iter()
            .find(|r| r[0] == Value::Long(oid) && r[10] == Value::Long(depth))
            .unwrap_or_else(|| panic!("no row oid={oid} depth={depth} in {rows:?}"))
            .clone()
    };
    // depth DESC across the whole result.
    let depths: Vec<i64> = rows
        .iter()
        .map(|r| match &r[10] {
            Value::Long(d) => *d,
            other => panic!("depth cell {other:?}"),
        })
        .collect();
    assert!(
        depths.windows(2).all(|w| w[0] >= w[1]),
        "depths not DESC: {depths:?}"
    );
    // _int4 at depth 0: PostgreSQL 18.7 row shape.
    let r = find(1007, 0);
    assert_eq!(r[1].to_text().as_deref(), Some("pg_catalog")); // ns
    assert_eq!(r[2].to_text().as_deref(), Some("_int4")); // name
    assert_eq!(r[3].to_text().as_deref(), Some("b")); // kind
    assert_eq!(r[4], Value::Null); // basetype
    assert_eq!(r[5], Value::Long(23)); // elemtype
    assert_eq!(r[6].to_text().as_deref(), Some(",")); // elemdelim
    assert_eq!(r[7], Value::Null); // range_subtype
    assert_eq!(r[8], Value::Null); // attrtypoids
    assert_eq!(r[9], Value::Null); // attrnames
    assert_eq!(r[11], Value::Null); // basetype_name
    assert_eq!(r[12].to_text().as_deref(), Some("integer")); // elemtype_name
    assert_eq!(r[13], Value::Null); // range_subtype_name
                                    // Its element int4 at depth 1, with no elemdelim and '-' regtype name.
    let r = find(23, 1);
    assert_eq!(r[2].to_text().as_deref(), Some("int4"));
    assert_eq!(r[5], Value::Long(0));
    assert_eq!(r[6], Value::Null);
    assert_eq!(r[12].to_text().as_deref(), Some("-"));
    // The other array families resolve their element names.
    assert_eq!(
        find(1016, 0)[12].to_text().as_deref(),
        Some("bigint"),
        "bigint[] elemtype_name"
    );
    assert_eq!(
        find(1009, 0)[12].to_text().as_deref(),
        Some("text"),
        "text[] elemtype_name"
    );
    assert_eq!(
        find(1115, 0)[12].to_text().as_deref(),
        Some("timestamp without time zone"),
        "timestamp[] elemtype_name"
    );
    assert_eq!(find(1114, 1)[2].to_text().as_deref(), Some("timestamp"));

    // Unknown OID, empty array and NULL bind return no rows (as in PG).
    for param in [
        Value::Text("{999999}".to_string()),
        Value::Text("{}".to_string()),
        Value::Null,
    ] {
        let got = rows_of_params(ASYNCPG_INTRO_SQL, &[param], &[Some(1028)]);
        assert!(got.is_empty(), "expected no rows, got {got:?}");
    }
    // Negative control: the same query without the typebases marker is
    // NOT recognised and still fails in the planner (unchanged behaviour
    // for every non-asyncpg statement shape).
    let renamed = ASYNCPG_INTRO_SQL.replace("typebases", "bases_walk");
    assert!(!is_asyncpg_intro_query(&renamed));
    assert!(
        e.execute_params_typed(
            &renamed,
            &[Value::Text("{1007}".to_string())],
            &[Some(1028)],
        )
        .is_err(),
        "unrecognised recursive-CASE query must still be refused"
    );

    // End to end: `= ANY($1)` with a list per element type (the asyncpg
    // statement that needed this introspection in the first place).
    let any_rows = |sql: &str, text: &str, oid: u32| {
        rows_of_params(sql, &[Value::Text(text.to_string())], &[Some(oid)])
    };
    let got = any_rows(
        "SELECT a FROM t WHERE a = ANY($1) ORDER BY a",
        "{1,2}",
        1007,
    );
    assert_eq!(
        got,
        vec![vec![Value::Long(1)], vec![Value::Long(2)]],
        "int ANY: {got:?}"
    );
    let got = any_rows("SELECT b FROM t WHERE b = ANY($1) ORDER BY b", "{3}", 1016);
    assert_eq!(got, vec![vec![Value::Long(3)]], "bigint ANY: {got:?}");
    let got = any_rows("SELECT x FROM t WHERE x = ANY($1) ORDER BY x", "{y}", 1009);
    assert_eq!(
        got[0][0].to_text().as_deref(),
        Some("y"),
        "text ANY: {got:?}"
    );
    let got = any_rows(
        "SELECT y FROM t WHERE y = ANY($1)",
        "{2026-01-02 10:00:00}",
        1115,
    );
    assert_eq!(got.len(), 1, "timestamp ANY: {got:?}");
    assert!(
        got[0][0]
            .to_text()
            .unwrap_or_default()
            .starts_with("2026-01-02"),
        "timestamp ANY value: {got:?}"
    );
}
