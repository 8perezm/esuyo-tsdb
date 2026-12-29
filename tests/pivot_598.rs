//! Issue #598: PIVOT with first/last (and other filter-sensitive
//! aggregates) must be evaluated over each pivot value's own rows
//! only, exactly like the equivalent `FILTER (WHERE sym = ...)`
//! oracle query. A genuine NULL at the extremal row of a pivot
//! value's own rows still wins (#293); rows of other pivot values
//! never compete, even when they sit at the group's edge.
//!
//! Every case below compares the pivot result with the FILTER
//! oracle (or with literal expected values computed by hand from
//! the seed rows), on the in-memory and on-disk engines, and on
//! the distinct execution paths: grouped/ungrouped aggregates,
//! statement-form PIVOT, SAMPLE BY (pre-aggregated buckets),
//! windowed first/last OVER, WINDOW JOIN, join aggregates,
//! partition-pruned scans, and materialised views.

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

/// Seed: group k=1 ends (storage order) with an A row carrying a
/// genuine NULL, and starts with A; group k=2 starts with a B row,
/// so B sits at the edge of A's group in both directions.
fn seed_pv(engine: &Engine) {
    ok(engine, "CREATE TABLE pv (k INT, sym SYMBOL, v DOUBLE)");
    ok(
        engine,
        "INSERT INTO pv VALUES \
         (1,'A',100),(1,'B',50),(1,'A',101),(1,'B',51),(1,'A',NULL),(1,'B',52),\
         (2,'B',60),(2,'A',200)",
    );
}

type PivotCase = (&'static str, &'static str, Vec<Vec<Option<String>>>);

#[test]
fn pivot_first_last_match_filter_oracle() {
    both(|e| {
        seed_pv(e);
        let cases: Vec<PivotCase> = vec![
            (
                "SELECT * FROM pv PIVOT (first(v) FOR sym IN ('A' AS a,'B' AS b)) ORDER BY k",
                "SELECT k, first(v) FILTER (WHERE sym = 'A') AS a, \
                 first(v) FILTER (WHERE sym = 'B') AS b FROM pv GROUP BY k ORDER BY k",
                vec![
                    vec![s("1"), s("100"), s("50")],
                    vec![s("2"), s("200"), s("60")],
                ],
            ),
            (
                "SELECT * FROM pv PIVOT (last(v) FOR sym IN ('A' AS a,'B' AS b)) ORDER BY k",
                "SELECT k, last(v) FILTER (WHERE sym = 'A') AS a, \
                 last(v) FILTER (WHERE sym = 'B') AS b FROM pv GROUP BY k ORDER BY k",
                // k=1 last A is the genuine NULL extremal A row.
                vec![vec![s("1"), None, s("52")], vec![s("2"), s("200"), s("60")]],
            ),
            (
                "SELECT * FROM pv PIVOT (sum(v) FOR sym IN ('A' AS a,'B' AS b)) ORDER BY k",
                "SELECT k, sum(v) FILTER (WHERE sym = 'A') AS a, \
                 sum(v) FILTER (WHERE sym = 'B') AS b FROM pv GROUP BY k ORDER BY k",
                vec![
                    vec![s("1"), s("201"), s("153")],
                    vec![s("2"), s("200"), s("60")],
                ],
            ),
            (
                "SELECT * FROM pv PIVOT (count(v) FOR sym IN ('A' AS a,'B' AS b)) ORDER BY k",
                "SELECT k, count(v) FILTER (WHERE sym = 'A') AS a, \
                 count(v) FILTER (WHERE sym = 'B') AS b FROM pv GROUP BY k ORDER BY k",
                vec![vec![s("1"), s("2"), s("3")], vec![s("2"), s("1"), s("1")]],
            ),
            (
                "PIVOT pv ON sym IN ('A','B') USING last(v) GROUP BY k",
                "SELECT k, last(v) FILTER (WHERE sym = 'A') AS \"A\", \
                 last(v) FILTER (WHERE sym = 'B') AS \"B\" FROM pv GROUP BY k ORDER BY k",
                vec![vec![s("1"), None, s("52")], vec![s("2"), s("200"), s("60")]],
            ),
            (
                "PIVOT pv ON sym IN ('A','B') USING first(v) GROUP BY k",
                "SELECT k, first(v) FILTER (WHERE sym = 'A') AS \"A\", \
                 first(v) FILTER (WHERE sym = 'B') AS \"B\" FROM pv GROUP BY k ORDER BY k",
                vec![
                    vec![s("1"), s("100"), s("50")],
                    vec![s("2"), s("200"), s("60")],
                ],
            ),
        ];
        for (pivot_sql, oracle_sql, expected) in &cases {
            let got = rows(e, pivot_sql);
            assert_eq!(&got, expected, "pivot vs hand-computed: {pivot_sql}");
            let oracle = rows(e, oracle_sql);
            assert_eq!(&got, &oracle, "pivot vs FILTER oracle: {pivot_sql}");
        }
        // Multi-aggregate pivot: first + last + sum per value.
        let got = rows(
            e,
            "SELECT * FROM pv PIVOT (first(v) AS f, last(v) AS l, sum(v) AS sm \
             FOR sym IN ('A','B')) ORDER BY k",
        );
        let oracle = rows(
            e,
            "SELECT k, first(v) FILTER (WHERE sym = 'A') AS \"A_f\", \
             last(v) FILTER (WHERE sym = 'A') AS \"A_l\", sum(v) FILTER (WHERE sym = 'A') AS \"A_sm\", \
             first(v) FILTER (WHERE sym = 'B') AS \"B_f\", last(v) FILTER (WHERE sym = 'B') AS \"B_l\", \
             sum(v) FILTER (WHERE sym = 'B') AS \"B_sm\" FROM pv GROUP BY k ORDER BY k",
        );
        assert_eq!(got, oracle, "multi-agg pivot vs FILTER oracle");
        assert_eq!(
            got[0],
            vec![s("1"), s("100"), None, s("201"), s("50"), s("52"), s("153")],
            "multi-agg k=1: {got:?}"
        );
    });
}

#[test]
fn pivot_collecting_aggregates_match_filter_oracle() {
    both(|e| {
        seed_pv(e);
        for agg in ["array_agg(v)", "json_agg(v)", "jsonb_agg(v)"] {
            let pivot_sql =
                format!("SELECT * FROM pv PIVOT ({agg} FOR sym IN ('A' AS a,'B' AS b)) ORDER BY k");
            let oracle_sql = format!(
                "SELECT k, {agg} FILTER (WHERE sym = 'A') AS a, \
                 {agg} FILTER (WHERE sym = 'B') AS b FROM pv GROUP BY k ORDER BY k"
            );
            let got = rows(e, &pivot_sql);
            let oracle = rows(e, &oracle_sql);
            assert_eq!(got, oracle, "pivot({agg}) vs FILTER oracle");
            // No spurious NULL elements from the other value's rows:
            // k=2 has exactly one A row (200) and one B row (60).
            let a2 = got[1][1].clone().unwrap_or_default();
            let b2 = got[1][2].clone().unwrap_or_default();
            assert!(
                a2.contains("200") && !a2.contains("60"),
                "{agg} k=2 A: {a2}"
            );
            assert!(
                b2.contains("60") && !b2.contains("200"),
                "{agg} k=2 B: {b2}"
            );
        }
        // Statement form with a collecting aggregate.
        let got = rows(
            e,
            "PIVOT pv ON sym IN ('A','B') USING array_agg(v) GROUP BY k",
        );
        let oracle = rows(
            e,
            "SELECT k, array_agg(v) FILTER (WHERE sym = 'A') AS \"A\", \
             array_agg(v) FILTER (WHERE sym = 'B') AS \"B\" FROM pv GROUP BY k ORDER BY k",
        );
        assert_eq!(got, oracle, "statement array_agg pivot vs oracle");
    });
}

#[test]
fn pivot_first_last_text_arg_and_compound_filter() {
    both(|e| {
        ok(e, "CREATE TABLE pvt (k INT, sym SYMBOL, note TEXT)");
        ok(
            e,
            "INSERT INTO pvt VALUES \
             (1,'B','x'),(1,'A','y'),(1,'B','z'),(1,'A',NULL)",
        );
        // TEXT argument through the typed kernel with a FILTER flag.
        let got = rows(
            e,
            "SELECT * FROM pvt PIVOT (first(note) AS f, last(note) AS l \
             FOR sym IN ('A','B')) ORDER BY k",
        );
        let oracle = rows(
            e,
            "SELECT k, first(note) FILTER (WHERE sym = 'A') AS \"A_f\", \
             last(note) FILTER (WHERE sym = 'A') AS \"A_l\", \
             first(note) FILTER (WHERE sym = 'B') AS \"B_f\", \
             last(note) FILTER (WHERE sym = 'B') AS \"B_l\" FROM pvt GROUP BY k ORDER BY k",
        );
        assert_eq!(got, oracle, "text-arg pivot vs FILTER oracle");
        assert_eq!(
            got,
            vec![vec![s("1"), s("y"), None, s("x"), s("z")]],
            "text-arg pivot: {got:?}"
        );
        // Compound FILTER (AND with an IS NOT NULL test) on the
        // same table, hand-computed: the only A row passing is
        // 'y'; the genuine-NULL A row is rejected by the filter.
        let got = rows(
            e,
            "SELECT k, first(note) FILTER (WHERE sym = 'A' AND note IS NOT NULL) AS fa, \
             last(note) FILTER (WHERE sym = 'A' AND note IS NOT NULL) AS la, \
             last(note) FILTER (WHERE sym = 'B') AS lb \
             FROM pvt GROUP BY k ORDER BY k",
        );
        assert_eq!(
            got,
            vec![vec![s("1"), s("y"), s("y"), s("z")]],
            "compound FILTER: {got:?}"
        );
    });
}

#[test]
fn pivot_ungrouped_first_last_match_oracle() {
    both(|e| {
        ok(e, "CREATE TABLE pv1 (sym SYMBOL, v DOUBLE)");
        ok(
            e,
            "INSERT INTO pv1 VALUES ('B',50),('A',100),('B',51),('A',101)",
        );
        let got = rows(
            e,
            "SELECT * FROM pv1 PIVOT (last(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert_eq!(
            got,
            vec![vec![s("101"), s("51")]],
            "ungrouped last: {got:?}"
        );
        let got = rows(
            e,
            "SELECT * FROM pv1 PIVOT (first(v) FOR sym IN ('A' AS a,'B' AS b))",
        );
        assert_eq!(
            got,
            vec![vec![s("100"), s("50")]],
            "ungrouped first: {got:?}"
        );
        let oracle = rows(
            e,
            "SELECT first(v) FILTER (WHERE sym = 'A'), first(v) FILTER (WHERE sym = 'B'), \
             last(v) FILTER (WHERE sym = 'A'), last(v) FILTER (WHERE sym = 'B') FROM pv1",
        );
        assert_eq!(
            oracle,
            vec![vec![s("100"), s("50"), s("101"), s("51")]],
            "ungrouped oracle: {oracle:?}"
        );
    });
}

#[test]
fn pivot_partition_pruned_and_parallel_match_oracle() {
    // On-disk engine, three day partitions, hundreds of rows so the
    // scan spans partitions/chunks; the ts range in the subquery
    // prunes the outer days. Pivot must still equal the FILTER
    // oracle under the same range, including at the range edges.
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &e,
        "CREATE TABLE pvts (ts TIMESTAMP, k LONG, sym SYMBOL, v DOUBLE)",
    );
    let mut values = String::new();
    for day in 1..=3_i32 {
        for i in 0..200_i32 {
            let sym = if i % 2 == 0 { "A" } else { "B" };
            let v = day * 1000 + i;
            if !values.is_empty() {
                values.push(',');
            }
            values.push_str(&format!(
                "('2026-01-0{day} 10:{:02}:{:02}',{day},'{sym}',{v}.0)",
                i / 60,
                i % 60
            ));
        }
    }
    ok(&e, &format!("INSERT INTO pvts VALUES {values}"));
    for range in [
        ("2026-01-01", "2026-01-04"),
        ("2026-01-02", "2026-01-03"),
        ("2026-01-03", "2026-01-04"),
    ] {
        let pivot_sql = format!(
            "SELECT * FROM (SELECT k, sym, v FROM pvts \
             WHERE ts >= '{0}' AND ts < '{1}') \
             PIVOT (first(v) AS f, last(v) AS l FOR sym IN ('A','B')) ORDER BY k",
            range.0, range.1
        );
        let oracle_sql = format!(
            "SELECT k, first(v) FILTER (WHERE sym = 'A') AS \"A_f\", \
             last(v) FILTER (WHERE sym = 'A') AS \"A_l\", \
             first(v) FILTER (WHERE sym = 'B') AS \"B_f\", \
             last(v) FILTER (WHERE sym = 'B') AS \"B_l\" \
             FROM pvts WHERE ts >= '{0}' AND ts < '{1}' GROUP BY k ORDER BY k",
            range.0, range.1
        );
        let got = rows(&e, &pivot_sql);
        let oracle = rows(&e, &oracle_sql);
        assert_eq!(got, oracle, "pruned pivot vs oracle range {range:?}");
        assert!(!got.is_empty(), "range {range:?} must produce groups");
    }
    // Edge rows: day 3 starts with A (i=0) and ends with B (i=199);
    // its first A is day-3 i=0, last B is i=199.
    let got = rows(
        &e,
        "SELECT * FROM (SELECT k, sym, v FROM pvts \
         WHERE ts >= '2026-01-03' AND ts < '2026-01-04') \
         PIVOT (first(v) AS f, last(v) AS l FOR sym IN ('A','B')) ORDER BY k",
    );
    assert_eq!(
        got,
        vec![vec![s("3"), s("3000"), s("3198"), s("3001"), s("3199")]],
        "day-3 edges: {got:?}"
    );
}

#[test]
fn sample_by_filter_first_last_honoured() {
    // Pre-aggregated (SAMPLE BY bucket) path: a FILTER rejecting
    // every row of a bucket's key group yields NULL, and a genuine
    // NULL extremal value of a passing row still wins.
    both(|e| {
        ok(e, "CREATE TABLE inv (ts TIMESTAMP, sym SYMBOL, px DOUBLE)");
        ok(
            e,
            "INSERT INTO inv VALUES \
             ('2026-12-11 10:00:00','A',100.0), \
             ('2026-12-11 10:01:00','B',200.0), \
             ('2026-12-11 10:02:00','A',NULL), \
             ('2026-12-11 10:03:00','B',202.0)",
        );
        let got = rows(
            e,
            "SELECT sym, first(px) FILTER (WHERE sym = 'A') AS fa, \
             last(px) FILTER (WHERE sym = 'A') AS la, first(px) AS f, last(px) AS l \
             FROM inv SAMPLE BY 15m ORDER BY sym",
        );
        assert_eq!(
            got,
            vec![
                vec![s("A"), s("100"), None, s("100"), None],
                vec![s("B"), None, None, s("200"), s("202")],
            ],
            "SAMPLE BY FILTER first/last: {got:?}"
        );
        // Unkeyed SAMPLE BY over the same bucket.
        let got = rows(
            e,
            "SELECT first(px) FILTER (WHERE sym = 'A') AS fa, \
             last(px) FILTER (WHERE sym = 'A') AS la, \
             first(px) FILTER (WHERE sym = 'B') AS fb, last(px) AS l \
             FROM inv SAMPLE BY 15m",
        );
        assert_eq!(
            got,
            vec![vec![s("100"), None, s("200"), s("202")]],
            "unkeyed SAMPLE BY FILTER first/last: {got:?}"
        );
    });
}

#[test]
fn pivot_in_materialized_view_matches_live_query() {
    both(|e| {
        seed_pv(e);
        let q = "SELECT * FROM pv PIVOT (last(v) FOR sym IN ('A' AS a,'B' AS b)) ORDER BY k";
        ok(e, &format!("CREATE MATERIALIZED VIEW mv598 AS {q}"));
        let got = rows(e, "SELECT * FROM mv598 ORDER BY k");
        assert_eq!(
            got,
            vec![vec![s("1"), None, s("52")], vec![s("2"), s("200"), s("60")]],
            "matview before refresh: {got:?}"
        );
        ok(e, "INSERT INTO pv VALUES (2,'A',201),(2,'B',61)");
        ok(e, "REFRESH MATERIALIZED VIEW mv598");
        let got = rows(e, "SELECT * FROM mv598 ORDER BY k");
        assert_eq!(
            got,
            vec![vec![s("1"), None, s("52")], vec![s("2"), s("201"), s("61")]],
            "matview after refresh: {got:?}"
        );
        assert_eq!(got, rows(e, q), "matview must match the live pivot query");
    });
}

#[test]
fn windowed_first_last_filter_honoured() {
    // OVER-window first/last with FILTER: only rows passing the
    // filter compete for the frame's first/last value; a genuine
    // NULL passing row still wins (#293).
    both(|e| {
        ok(
            e,
            "CREATE TABLE w (ts TIMESTAMP, k LONG, sym SYMBOL, v DOUBLE)",
        );
        ok(
            e,
            "INSERT INTO w VALUES \
             ('2026-03-06 10:00:00',1,'B',50), \
             ('2026-03-06 10:01:00',1,'A',100), \
             ('2026-03-06 10:02:00',1,'B',51), \
             ('2026-03-06 10:03:00',1,'A',NULL), \
             ('2026-03-06 10:04:00',2,'A',200)",
        );
        // Whole-partition frame.
        let got = rows(
            e,
            "SELECT k, sym, v, \
             first(v) FILTER (WHERE sym = 'A') OVER w AS fa, \
             last(v) FILTER (WHERE sym = 'A') OVER w AS la, \
             first(v) FILTER (WHERE sym = 'B') OVER w AS fb, \
             last(v) FILTER (WHERE sym = 'B') OVER w AS lb \
             FROM w WINDOW w AS (PARTITION BY k ORDER BY ts \
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) \
             ORDER BY ts",
        );
        assert_eq!(
            got,
            vec![
                vec![s("1"), s("B"), s("50"), s("100"), None, s("50"), s("51")],
                vec![s("1"), s("A"), s("100"), s("100"), None, s("50"), s("51")],
                vec![s("1"), s("B"), s("51"), s("100"), None, s("50"), s("51")],
                vec![s("1"), s("A"), None, s("100"), None, s("50"), s("51")],
                vec![s("2"), s("A"), s("200"), s("200"), s("200"), None, None],
            ],
            "windowed FILTER first/last whole frame: {got:?}"
        );
        // Default frame (UNBOUNDED PRECEDING .. CURRENT ROW peers).
        let got = rows(
            e,
            "SELECT k, first(v) FILTER (WHERE sym = 'A') OVER (PARTITION BY k ORDER BY ts) AS fa, \
             last(v) FILTER (WHERE sym = 'A') OVER (PARTITION BY k ORDER BY ts) AS la \
             FROM w ORDER BY ts",
        );
        assert_eq!(
            got,
            vec![
                vec![s("1"), None, None],
                vec![s("1"), s("100"), s("100")],
                vec![s("1"), s("100"), s("100")],
                vec![s("1"), s("100"), None],
                vec![s("2"), s("200"), s("200")],
            ],
            "windowed FILTER first/last default frame: {got:?}"
        );
        // EXCLUDE CURRENT ROW over the whole partition.
        let got = rows(
            e,
            "SELECT k, sym, \
             first(v) FILTER (WHERE sym = 'A') OVER w AS fa, \
             last(v) FILTER (WHERE sym = 'A') OVER w AS la \
             FROM w WINDOW w AS (PARTITION BY k ORDER BY ts \
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
               EXCLUDE CURRENT ROW) \
             ORDER BY ts",
        );
        assert_eq!(
            got,
            vec![
                vec![s("1"), s("B"), s("100"), None],
                vec![s("1"), s("A"), None, None],
                vec![s("1"), s("B"), s("100"), None],
                vec![s("1"), s("A"), s("100"), s("100")],
                vec![s("2"), s("A"), None, None],
            ],
            "windowed FILTER first/last EXCLUDE: {got:?}"
        );
    });
}

#[test]
fn first_last_filter_where_null_returns_nulls() {
    // Issue #621: a constant-NULL (or constant-FALSE) FILTER flag
    // rejects every row; it must not error. The flag vector for
    // `WHERE NULL` is a constant NULL that the typed kernel's
    // arg dispatch reads as an integer column, not a boolean.
    both(|e| {
        seed_pv(e);
        let got = rows(
            e,
            "SELECT k, first(v) FILTER (WHERE NULL) AS f, \
             last(v) FILTER (WHERE NULL) AS l FROM pv GROUP BY k ORDER BY k",
        );
        assert_eq!(
            got,
            vec![vec![s("1"), None, None], vec![s("2"), None, None]],
            "grouped FILTER (WHERE NULL): {got:?}"
        );
        let got = rows(
            e,
            "SELECT first(v) FILTER (WHERE NULL) AS f, \
             last(v) FILTER (WHERE NULL) AS l FROM pv",
        );
        assert_eq!(got, vec![vec![None, None]], "ungrouped: {got:?}");
        let got = rows(
            e,
            "SELECT k, first(v) FILTER (WHERE FALSE) AS f, \
             last(v) FILTER (WHERE FALSE) AS l, count(v) FILTER (WHERE NULL) AS c \
             FROM pv GROUP BY k ORDER BY k",
        );
        assert_eq!(
            got,
            vec![
                vec![s("1"), None, None, s("0")],
                vec![s("2"), None, None, s("0")]
            ],
            "FILTER (WHERE FALSE/NULL): {got:?}"
        );
        // Windowed spelling: no passing row in any frame.
        let got = rows(
            e,
            "SELECT k, first(v) FILTER (WHERE NULL) OVER \
             (PARTITION BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS f, \
             last(v) FILTER (WHERE NULL) OVER \
             (PARTITION BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS l \
             FROM pv ORDER BY k, v",
        );
        assert!(
            got.iter().all(|r| r[1].is_none() && r[2].is_none()),
            "windowed FILTER (WHERE NULL) all NULL: {got:?}"
        );
    });
}

#[test]
fn window_join_and_join_aggregates_filter_first_last() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE quotes (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &e,
        "INSERT INTO quotes VALUES \
         (1,'2026-12-11 10:00:00','A',100.0,1), \
         (2,'2026-12-11 10:01:00','A',NULL,5), \
         (3,'2026-12-11 10:02:00','A',103.0,9)",
    );
    ok(
        &e,
        "CREATE TABLE trades (id LONG, ts TIMESTAMP, sym SYMBOL)",
    );
    ok(
        &e,
        "INSERT INTO trades VALUES (1,'2026-12-11 10:01:00','A')",
    );
    // WINDOW JOIN: FILTER (qty > 1) rejects the first quote; the
    // genuine NULL px of quote 2 passes and wins last().
    let got = rows(
        &e,
        "SELECT t.id, first(q.px) FILTER (WHERE q.qty > 1) AS f, \
         last(q.px) FILTER (WHERE q.qty > 1) AS l, first(q.px) AS uf, last(q.px) AS ul \
         FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 10m PRECEDING AND 10m FOLLOWING WJ1 \
         WHERE t.id = 1 ORDER BY t.id",
    );
    assert_eq!(
        got,
        vec![vec![s("1"), None, s("103"), s("100"), s("103")]],
        "window join FILTER first/last: {got:?}"
    );

    // Plain join aggregate path.
    seed_pv(&e);
    ok(&e, "CREATE TABLE kk (k INT, tag SYMBOL)");
    ok(&e, "INSERT INTO kk VALUES (1,'x'),(2,'y')");
    let got = rows(
        &e,
        "SELECT pv.k, first(pv.v) FILTER (WHERE pv.sym = 'B') AS fb, \
         last(pv.v) FILTER (WHERE pv.sym = 'B') AS lb \
         FROM pv JOIN kk ON (kk.k = pv.k) GROUP BY pv.k ORDER BY pv.k",
    );
    assert_eq!(
        got,
        vec![
            vec![s("1"), s("50"), s("52")],
            vec![s("2"), s("60"), s("60")]
        ],
        "join FILTER first/last: {got:?}"
    );
}
