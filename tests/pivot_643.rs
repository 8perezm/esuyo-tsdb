//! Issue #643: an ungrouped PIVOT over an empty table must return
//! exactly one row (the empty-set aggregate row, NULL for
//! first/last/sum/array_agg and 0 for count), exactly like the
//! equivalent hand-written FILTER aggregate with no GROUP BY —
//! PostgreSQL aggregate semantics. A grouped PIVOT (there are
//! implicit group columns: input columns other than the pivot
//! column and the aggregate arguments) over an empty table must
//! still return zero rows, unchanged.
//!
//! The hand-written FILTER oracles below are the control: they
//! pass on the pre-fix tree, so a pivot failure here is the bug,
//! not the harness.

use esuyo_tsdb::{Engine, QueryResult};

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

fn s(x: &str) -> Option<String> {
    Some(x.to_string())
}

fn both<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    f(&Engine::open(dir.path()).expect("open disk engine"));
}

#[test]
fn ungrouped_pivot_over_empty_table_matches_filter_oracle() {
    both(|e| {
        // Only the pivot column and the aggregate argument: no
        // implicit group columns, so the pivot is ungrouped.
        ok(e, "CREATE TABLE ep (sym SYMBOL, v DOUBLE)");

        // Control: the hand-written FILTER aggregates (no GROUP
        // BY) return one empty-set row over the empty table.
        for agg in ["first(v)", "last(v)", "sum(v)", "array_agg(v)"] {
            let oracle = rows(
                e,
                &format!(
                    "SELECT {agg} FILTER (WHERE sym = 'A') AS a, \
                     {agg} FILTER (WHERE sym = 'B') AS b FROM ep"
                ),
            );
            assert_eq!(
                oracle,
                vec![vec![None, None]],
                "FILTER oracle ({agg}) over empty table"
            );
            let got = rows(
                e,
                &format!("SELECT * FROM ep PIVOT ({agg} FOR sym IN ('A' AS a,'B' AS b))"),
            );
            assert_eq!(
                got,
                vec![vec![None, None]],
                "ungrouped pivot ({agg}) over empty table must be one NULL row"
            );
            assert_eq!(
                got, oracle,
                "pivot ({agg}) vs FILTER oracle over empty table"
            );
        }

        // count over the empty set is 0, not NULL (PostgreSQL /
        // FILTER oracle agreement).
        let oracle = rows(
            e,
            "SELECT count(v) FILTER (WHERE sym = 'A') AS a, \
             count(v) FILTER (WHERE sym = 'B') AS b FROM ep",
        );
        assert_eq!(oracle, vec![vec![s("0"), s("0")]], "count FILTER oracle");
        let got = rows(
            e,
            "SELECT * FROM ep PIVOT (count(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert_eq!(got, oracle, "ungrouped count pivot over empty table");

        // Several aggregates in one ungrouped pivot.
        let got = rows(
            e,
            "SELECT * FROM ep PIVOT (first(v) AS f, sum(v) AS sm, count(v) AS c \
             FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert_eq!(
            got,
            vec![vec![None, None, s("0"), None, None, s("0")]],
            "multi-agg ungrouped pivot over empty table: {got:?}"
        );

        // Ungrouped pivot over an empty subquery input.
        let got = rows(
            e,
            "SELECT * FROM (SELECT sym, v FROM ep) \
             PIVOT (sum(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert_eq!(
            got,
            vec![vec![None, None]],
            "ungrouped pivot over empty subquery: {got:?}"
        );
    });
}

#[test]
fn grouped_pivot_over_empty_table_stays_empty() {
    both(|e| {
        // `k` is an implicit group column, so this pivot is
        // grouped: over an empty table there are no groups.
        ok(e, "CREATE TABLE epk (k INT, sym SYMBOL, v DOUBLE)");
        let got = rows(
            e,
            "SELECT * FROM epk PIVOT (first(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert!(got.is_empty(), "grouped pivot over empty table: {got:?}");
        let oracle = rows(
            e,
            "SELECT k, first(v) FILTER (WHERE sym = 'A') AS a, \
             first(v) FILTER (WHERE sym = 'B') AS b FROM epk GROUP BY k",
        );
        assert!(oracle.is_empty(), "grouped FILTER oracle: {oracle:?}");

        // The shape named in issue #643's report: `ts` and `k`
        // are implicit group columns there too, so that pivot is
        // grouped and an empty table yields no rows (the output
        // schema still carries ts/k; see the non-empty check in
        // `ungrouped_pivot_nonempty_neighbours_still_work`).
        ok(
            e,
            "CREATE TABLE empty_p (ts TIMESTAMP, k INT, sym SYMBOL, v DOUBLE)",
        );
        let got = rows(
            e,
            "SELECT * FROM empty_p PIVOT (first(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert!(
            got.is_empty(),
            "grouped (ts,k) pivot over empty table must stay empty: {got:?}"
        );

        // Statement-form PIVOT always carries an explicit GROUP
        // BY, so it is grouped as well.
        let got = rows(e, "PIVOT epk ON sym IN ('A','B') USING sum(v) GROUP BY k");
        assert!(got.is_empty(), "statement pivot over empty table: {got:?}");
    });
}

#[test]
fn ungrouped_pivot_nonempty_neighbours_still_work() {
    both(|e| {
        ok(e, "CREATE TABLE pv1 (sym SYMBOL, v DOUBLE)");
        ok(
            e,
            "INSERT INTO pv1 VALUES ('B',50),('A',100),('B',51),('A',101)",
        );
        let got = rows(
            e,
            "SELECT * FROM pv1 PIVOT (first(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert_eq!(
            got,
            vec![vec![s("100"), s("50")]],
            "non-empty first: {got:?}"
        );
        let got = rows(
            e,
            "SELECT * FROM pv1 PIVOT (sum(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert_eq!(
            got,
            vec![vec![s("201"), s("101")]],
            "non-empty sum: {got:?}"
        );
        // Grouped neighbours keep their groups.
        ok(e, "CREATE TABLE pvk (k INT, sym SYMBOL, v DOUBLE)");
        ok(
            e,
            "INSERT INTO pvk VALUES (1,'A',100),(1,'B',50),(2,'A',200)",
        );
        let got = rows(
            e,
            "SELECT * FROM pvk PIVOT (sum(v) FOR sym IN ('A' AS a,'B' AS b)) ORDER BY k",
        );
        assert_eq!(
            got,
            vec![
                vec![s("1"), s("100"), s("50")],
                vec![s("2"), s("200"), None]
            ],
            "non-empty grouped sum: {got:?}"
        );
    });
}
