//! Report-style SQL: PIVOT / UNPIVOT, `EXPLAIN (FORMAT JSON)`,
//! `FETCH FIRST`, and PostgreSQL scalar/predicate compatibility.
//!
//! Expected values were computed independently in Python (a small
//! model of the seed rows below), not from this engine. See the
//! report for the model script. Each test runs on both in-memory and
//! on-disk engines so the partition/day and sealed/unsealed paths are
//! covered.

use esuyo_tsdb::{Engine, Error, QueryResult, SqlType};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn err(engine: &Engine, sql: &str) -> String {
    engine
        .execute(sql)
        .err()
        .unwrap_or_else(|| panic!("expected an error for {sql:?}"))
        .to_string()
}

fn s(x: &str) -> Option<String> {
    Some(x.to_string())
}

/// Fresh in-memory and on-disk engines over the same seed data.
fn both<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    f(&Engine::open(dir.path()).expect("open disk engine"));
}

fn seed(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE sales (d DATE, sym SYMBOL, qty INT, px DOUBLE, note TEXT)",
    );
    ok(
        engine,
        "INSERT INTO sales VALUES \
         ('2026-01-01','AAPL',10,100.5,'x'), \
         ('2026-01-01','MSFT',20,200.0,'y'), \
         ('2026-01-02','AAPL',5,101.0,NULL), \
         ('2026-01-02','IBM',7,50.0,'z'), \
         ('2026-01-03','MSFT',NULL,201.0,'w')",
    );
}

#[test]
fn pivot_standard_explicit_list() {
    both(|e| {
        seed(e);
        // Group columns are all input columns except the pivot column
        // (`sym`) and the aggregate argument (`qty`): d, px, note.
        let got = rows(
            e,
            "SELECT * FROM sales PIVOT (sum(qty) FOR sym IN ('AAPL','MSFT')) ORDER BY d, px",
        );
        let expected = vec![
            vec![s("2026-01-01"), s("100.5"), s("x"), s("10"), None],
            vec![s("2026-01-01"), s("200"), s("y"), None, s("20")],
            vec![s("2026-01-02"), s("50"), s("z"), None, None],
            vec![s("2026-01-02"), s("101"), None, s("5"), None],
            vec![s("2026-01-03"), s("201"), s("w"), None, None],
        ];
        assert_eq!(got, expected, "standard PIVOT rows");
        match ok(
            e,
            "SELECT * FROM sales PIVOT (sum(qty) FOR sym IN ('AAPL','MSFT'))",
        ) {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.column_names, vec!["d", "px", "note", "AAPL", "MSFT"]);
                assert_eq!(
                    rs.column_types,
                    vec![
                        SqlType::Date,
                        SqlType::Float,
                        // A TEXT-declared GROUP BY key
                        // preserves its declared type (OID 25) instead of
                        // flattening to legacy Symbol.
                        SqlType::TypedText(25, -1),
                        SqlType::Long,
                        SqlType::Long
                    ]
                );
            }
            other => panic!("expected rows, got {other:?}"),
        }
    });
}

#[test]
fn pivot_statement_style_explicit_in() {
    both(|e| {
        seed(e);
        let got = rows(
            e,
            "PIVOT sales ON sym IN ('AAPL','MSFT') USING sum(qty) GROUP BY d",
        );
        let expected = vec![
            vec![s("2026-01-01"), s("10"), s("20")],
            vec![s("2026-01-02"), s("5"), None],
            vec![s("2026-01-03"), None, None],
        ];
        assert_eq!(got, expected, "statement-form PIVOT rows");
        // NULL and dynamic column lists are refused, not silently ignored.
        assert!(err(e, "PIVOT sales ON sym USING sum(qty) GROUP BY d").contains("explicit IN"));
        assert!(
            err(e, "SELECT * FROM sales PIVOT (sum(qty) FOR sym IN (ANY))")
                .contains("dynamic PIVOT")
        );
    });
}

#[test]
fn pivot_multiple_aggregates_nulls_and_empty_input() {
    both(|e| {
        seed(e);
        let got = rows(
            e,
            "SELECT d, \"AAPL_sum_qty\", \"AAPL_count_qty\", \"m_sum_qty\", \"m_count_qty\" \
             FROM sales PIVOT (sum(qty), count(qty) FOR sym IN ('AAPL','MSFT' AS m)) \
             ORDER BY d, px",
        );
        // Independent model: AAPL rows have qty 10 and 5; MSFT rows have
        // qty 20 and NULL (count ignores NULL), IBM matches neither.
        assert_eq!(
            got,
            vec![
                vec![s("2026-01-01"), s("10"), s("1"), None, s("0")],
                vec![s("2026-01-01"), None, s("0"), s("20"), s("1")],
                // d=01-02: px=50 (IBM) sorts before px=101 (AAPL).
                vec![s("2026-01-02"), None, s("0"), None, s("0")],
                vec![s("2026-01-02"), s("5"), s("1"), None, s("0")],
                vec![s("2026-01-03"), None, s("0"), None, s("0")],
            ]
        );
        // Empty input: no groups, no rows, but the schema is still
        // reported (Describe works without reading data).
        ok(e, "CREATE TABLE empty (d DATE, sym SYMBOL, qty INT)");
        let got = rows(
            e,
            "SELECT * FROM empty PIVOT (sum(qty) FOR sym IN ('AAPL'))",
        );
        assert!(got.is_empty(), "empty input => empty pivot");
    });
}

#[test]
fn unpivot_inverse_with_null_inclusion() {
    both(|e| {
        ok(e, "CREATE TABLE wide (d DATE, aapl INT, msft INT)");
        ok(
            e,
            "INSERT INTO wide VALUES ('2026-01-01',10,20),('2026-01-02',5,NULL)",
        );
        // Default EXCLUDE NULLS.
        assert_eq!(
            rows(
                e,
                "SELECT * FROM wide UNPIVOT (qty FOR sym IN (aapl, msft)) ORDER BY d, sym"
            ),
            vec![
                vec![s("2026-01-01"), s("10"), s("aapl")],
                vec![s("2026-01-01"), s("20"), s("msft")],
                vec![s("2026-01-02"), s("5"), s("aapl")],
            ]
        );
        assert_eq!(
            rows(
                e,
                "SELECT * FROM wide UNPIVOT INCLUDE NULLS (qty FOR sym IN (aapl, msft)) ORDER BY d, sym"
            ),
            vec![
                vec![s("2026-01-01"), s("10"), s("aapl")],
                vec![s("2026-01-01"), s("20"), s("msft")],
                vec![s("2026-01-02"), s("5"), s("aapl")],
                vec![s("2026-01-02"), None, s("msft")],
            ]
        );
        assert!(err(e, "SELECT * FROM wide UNPIVOT (qty FOR sym IN (nope))")
            .contains("not in the input"));
    });
}

#[test]
fn explain_format_json_shape() {
    both(|e| {
        seed(e);
        match ok(e, "EXPLAIN (FORMAT JSON) SELECT * FROM sales") {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.column_names, vec!["QUERY PLAN"]);
                assert_eq!(rs.column_types, vec![SqlType::Text]);
                let text = rs.to_text_rows();
                assert_eq!(text.len(), 1);
                // Validate the JSON structure without adding a dependency:
                let doc = text[0][0].as_deref().expect("json text");
                assert!(doc.trim_start().starts_with('['), "plan array: {doc}");
                assert!(doc.contains("\"Node Type\""), "node type: {doc}");
                assert!(
                    doc.contains("\"Relation Name\": \"sales\""),
                    "relation: {doc}"
                );
                assert!(!doc.contains("Actual Rows"), "no ANALYZE => no actual rows");
            }
            other => panic!("expected rows, got {other:?}"),
        }
        let analyzed = rows(e, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM sales");
        let doc = analyzed[0][0].as_deref().expect("json text");
        assert!(
            doc.contains("\"Actual Rows\""),
            "analyze actual rows: {doc}"
        );
        assert!(doc.contains("\"Execution Time\""), "analyze timing: {doc}");
        assert!(err(e, "EXPLAIN (FORMAT YAML) SELECT * FROM sales")
            .contains("FORMAT TEXT and FORMAT JSON"));
        assert!(err(e, "EXPLAIN (FORMAT XML) SELECT * FROM sales")
            .contains("FORMAT TEXT and FORMAT JSON"));
    });
}

#[test]
fn fetch_first_offset_and_limit_all() {
    both(|e| {
        seed(e);
        assert_eq!(
            rows(
                e,
                "SELECT sym FROM sales ORDER BY sym FETCH FIRST 2 ROWS ONLY"
            ),
            vec![vec![s("AAPL")], vec![s("AAPL")]]
        );
        assert_eq!(
            rows(
                e,
                "SELECT sym FROM sales ORDER BY sym OFFSET 1 ROWS FETCH NEXT 2 ROWS ONLY"
            ),
            vec![vec![s("AAPL")], vec![s("IBM")]]
        );
        assert_eq!(
            rows(e, "SELECT sym FROM sales ORDER BY sym LIMIT ALL").len(),
            5
        );
        assert!(err(
            e,
            "SELECT sym FROM sales ORDER BY sym FETCH FIRST 2 ROWS WITH TIES"
        )
        .contains("WITH TIES"));
    });
}

#[test]
fn tablesample_supported_select_into_refused() {
    both(|e| {
        seed(e);
        // TABLESAMPLE is supported on base tables: the sample is a
        // subset of the table rows, 0%/100% are exact, and a seeded
        // sample reproduces itself.
        let all = rows(e, "SELECT sym, qty FROM sales");
        let sampled = rows(e, "SELECT sym, qty FROM sales TABLESAMPLE BERNOULLI (10)");
        for r in &sampled {
            assert!(all.contains(r), "sampled row {r:?} must come from sales");
        }
        assert_eq!(
            rows(e, "SELECT count(*) FROM sales TABLESAMPLE BERNOULLI (0)"),
            vec![vec![s("0")]]
        );
        assert_eq!(
            rows(e, "SELECT count(*) FROM sales TABLESAMPLE BERNOULLI (100)"),
            vec![vec![s("5")]]
        );
        let sys1 = rows(
            e,
            "SELECT sym, qty FROM sales TABLESAMPLE SYSTEM (10) REPEATABLE (42)",
        );
        let sys2 = rows(
            e,
            "SELECT sym, qty FROM sales TABLESAMPLE SYSTEM (10) REPEATABLE (42)",
        );
        assert_eq!(sys1, sys2, "REPEATABLE must reproduce the sample");
        assert!(
            err(e, "SELECT * FROM sales TABLESAMPLE BERNOULLI (101)")
                .contains("sample percentage must be between 0 and 100"),
            "out-of-range percentage refuses like PostgreSQL"
        );
        assert!(err(e, "SELECT * INTO scratch FROM sales").contains("SELECT ... INTO"));
    });
}

#[test]
fn scalar_functions_and_predicates() {
    both(|e| {
        // Independently computed: md5("abc") = 900150983cd24fb0d6963f7d28e17f72
        assert_eq!(
            rows(e, "SELECT md5('abc'), to_hex(255), to_hex(-1)"),
            vec![vec![
                s("900150983cd24fb0d6963f7d28e17f72"),
                s("ff"),
                s("ffffffffffffffff")
            ]]
        );
        assert_eq!(
            rows(
                e,
                "SELECT translate('abcde','abc','XY'), overlay('abcdef' placing 'XY' from 2 for 3)"
            ),
            vec![vec![s("XYde"), s("aXYef")]]
        );
        assert_eq!(
            rows(
                e,
                "SELECT format('%s=%d %.2f %I %%', 'x', 5, 3.14159, 'Col')"
            ),
            vec![vec![s("x=5 3.14 \"Col\" %")]]
        );
        assert_eq!(
            rows(e, "SELECT 'a_c%d' LIKE 'a\\_c\\%d' ESCAPE '\\'"),
            vec![vec![s("t")]]
        );
        assert_eq!(
            rows(e, "SELECT 'abc' SIMILAR TO '(a|b)%'"),
            vec![vec![s("t")]]
        );
        // NULL propagation for text concatenation and SIMILAR TO.
        assert_eq!(
            rows(e, "SELECT 'abc' || NULL, NULL SIMILAR TO 'a%'"),
            vec![vec![None, None]]
        );
        // encode/decode need BYTEA: refuse clearly rather than guess.
        assert!(err(e, "SELECT decode('616263','hex')").contains("BYTEA"));
    });
}

#[test]
fn row_comparisons_and_between_symmetric() {
    both(|e| {
        assert_eq!(rows(e, "SELECT ROW(1,2) < ROW(1,3)"), vec![vec![s("t")]]);
        assert_eq!(rows(e, "SELECT (2,0) < (1,9)"), vec![vec![s("f")]]);
        assert_eq!(
            rows(e, "SELECT (1,2) = (1,2), (1,2) <> (1,3)"),
            vec![vec![s("t"), s("t")]]
        );
        assert_eq!(rows(e, "SELECT (NULL,1) < (2,2)"), vec![vec![None]]);
        assert!(err(e, "SELECT (1,2) < (1,2,3)").contains("different lengths"));
        assert_eq!(
            rows(
                e,
                "SELECT 5 BETWEEN SYMMETRIC 10 AND 1, 5 BETWEEN SYMMETRIC 1 AND 10"
            ),
            vec![vec![s("t"), s("t")]]
        );
        assert_eq!(
            rows(e, "SELECT NULL BETWEEN SYMMETRIC 1 AND 10"),
            vec![vec![None]]
        );
    });
}

#[test]
fn distinct_on_keeps_dates_through_derived_table() {
    both(|e| {
        seed(e);
        // DATE columns used to become NULL when projected by the
        // derived table that implements DISTINCT ON (relation_from_rows
        // had no Value::Date arm).
        assert_eq!(
            rows(
                e,
                "SELECT DISTINCT ON (sym) sym, d, qty FROM sales ORDER BY sym, d DESC"
            ),
            vec![
                vec![s("AAPL"), s("2026-01-02"), s("5")],
                vec![s("IBM"), s("2026-01-02"), s("7")],
                vec![s("MSFT"), s("2026-01-03"), None],
            ]
        );
    });
}

#[test]
fn pivot_over_deleted_and_updated_rows() {
    both(|e| {
        seed(e);
        ok(e, "DELETE FROM sales WHERE sym = 'IBM'");
        ok(
            e,
            "UPDATE sales SET qty = 30 WHERE sym = 'AAPL' AND d = '2026-01-01'",
        );
        // Independent model after mutations:
        // (01-01 AAPL qty=30), (01-01 MSFT qty=20),
        // (01-02 AAPL qty=5), (01-03 MSFT qty=NULL).
        assert_eq!(
            rows(
                e,
                "PIVOT sales ON sym IN ('AAPL','MSFT') USING sum(qty) GROUP BY d"
            ),
            vec![
                vec![s("2026-01-01"), s("30"), s("20")],
                vec![s("2026-01-02"), s("5"), None],
                vec![s("2026-01-03"), None, None],
            ]
        );
    });
}

/// Statement-form PIVOT refusals name the missing clause (0A000
/// `Error::Unsupported`) in product-neutral wording.
#[test]
fn pivot_statement_error_texts_are_product_neutral() {
    both(|e| {
        seed(e);
        let cases: [(&str, &str); 9] = [
            (
                "PIVOT sales USING sum(qty) GROUP BY d",
                "PIVOT requires ON <column> ... USING <aggregate> GROUP BY <cols>",
            ),
            (
                "PIVOT ON sym IN ('AAPL') USING sum(qty) GROUP BY d",
                "PIVOT requires a table name before ON",
            ),
            (
                "PIVOT sales ON sym IN ('AAPL') GROUP BY d",
                "PIVOT requires a USING <aggregate> clause",
            ),
            (
                "PIVOT sales ON sym IN 'AAPL' USING sum(qty) GROUP BY d",
                "PIVOT ON col IN (...) expects a parenthesised value list",
            ),
            (
                "PIVOT sales ON sym USING sum(qty) GROUP BY d",
                "PIVOT needs an explicit IN (...) list; dynamic column lists are not supported",
            ),
            (
                "PIVOT sales ON sym IN ('AAPL') USING sum(qty)",
                "PIVOT requires GROUP BY <columns>",
            ),
            (
                "PIVOT sales ON sym IN ('AAPL') USING qty GROUP BY d",
                "PIVOT USING expects a function call, got qty",
            ),
            (
                "PIVOT sales ON sym IN ('AAPL') USING sum(qty, px) GROUP BY d",
                "PIVOT aggregate needs a single column argument",
            ),
            (
                "PIVOT sales ON sym IN ('AAPL',) USING sum(qty) GROUP BY d",
                "empty value in PIVOT IN (...)",
            ),
        ];
        for (sql, want) in cases {
            let err = e
                .execute(sql)
                .expect_err("malformed statement-form PIVOT must refuse");
            assert!(
                matches!(&err, Error::Unsupported(m) if m == want),
                "{sql}: got {err:?}"
            );
            assert_eq!(err.to_string(), format!("unsupported SQL: {want}"));
        }
    });
}

/// A refused table-valued function is named, while the supported
/// `generate_series`/`unnest` FROM shapes keep working; EXPLAIN
/// variant refusals carry no product name.
#[test]
fn tvf_and_explain_refusals_name_the_shape() {
    both(|e| {
        seed(e);
        let err = e
            .execute("SELECT * FROM crosstab('SELECT 1 AS a, 2 AS b') AS x")
            .expect_err("crosstab in FROM must refuse");
        assert!(
            matches!(&err, Error::Unsupported(m)
                if m.contains("table-valued function crosstab(...) in FROM is outside the supported set")
                    && m.contains("generate_series(...)")
                    && m.contains("unnest(...)")),
            "got {err:?}"
        );
        assert_eq!(
            rows(e, "SELECT * FROM generate_series(1,3) AS g ORDER BY g").len(),
            3
        );
        assert_eq!(
            rows(e, "SELECT * FROM unnest(ARRAY[1,2]) AS u ORDER BY u").len(),
            2
        );
        for (sql, want) in [
            (
                "EXPLAIN QUERY PLAN SELECT * FROM sales",
                "unsupported SQL: EXPLAIN QUERY PLAN",
            ),
            (
                "EXPLAIN ESTIMATE SELECT * FROM sales",
                "unsupported SQL: EXPLAIN ESTIMATE",
            ),
        ] {
            let err = e.execute(sql).expect_err("EXPLAIN variant must refuse");
            assert!(matches!(&err, Error::Unsupported(_)), "{sql}: got {err:?}");
            assert_eq!(err.to_string(), want);
        }
    });
}
