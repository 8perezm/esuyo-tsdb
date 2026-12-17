//! Tests for the extended window-function surface: `percent_rank`,
//! `cume_dist`, `ntile`, `nth_value`, RANGE frames with offset bounds
//! (interval / integer / float keys), named `WINDOW` clauses, window
//! `stddev_*`/`var_*`/`median`, and the kdb-style `mmed`, `prds` and
//! `differ` windows.
//!
//! Every expectation below was computed by hand (and cross-checked
//! against an independent Python calculation), not captured from the
//! implementation. Main dataset (day 2026-12-11):
//!
//! ```text
//! A: (09:30, px 10, qty 1), (09:31, 20, 2), (09:31, 30, 3),
//!    (09:33, NULL, 4), (09:35, 50, 5)
//! B: (09:30, 100, 10), (09:32, 90, 20)
//! ```

use esuyo_tsdb::{Engine, QueryResult, SqlType, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn err_text(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql) {
        Ok(other) => panic!("expected error for {sql:?}, got {other:?}"),
        Err(e) => e.to_string(),
    }
}

fn assert_err_contains(engine: &Engine, sql: &str, needle: &str) {
    let msg = err_text(engine, sql);
    assert!(
        msg.contains(needle),
        "error for {sql:?} should contain {needle:?}, got: {msg}"
    );
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

fn build(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        engine,
        "INSERT INTO t VALUES \
         ('2026-12-11 09:30:00', 'A', 10.0, 1), \
         ('2026-12-11 09:31:00', 'A', 20.0, 2), \
         ('2026-12-11 09:31:00', 'A', 30.0, 3), \
         ('2026-12-11 09:33:00', 'A', NULL, 4), \
         ('2026-12-11 09:35:00', 'A', 50.0, 5), \
         ('2026-12-11 09:30:00', 'B', 100.0, 10), \
         ('2026-12-11 09:32:00', 'B', 90.0, 20)",
    );
    ok(engine, "CREATE TABLE d (ts TIMESTAMP, v LONG)");
    ok(
        engine,
        "INSERT INTO d VALUES \
         ('2026-12-11 09:30:00', 5), ('2026-12-11 09:31:00', 5), \
         ('2026-12-11 09:32:00', 7), ('2026-12-11 09:33:00', NULL), \
         ('2026-12-11 09:34:00', NULL), ('2026-12-11 09:35:00', 7)",
    );
    ok(engine, "CREATE TABLE r (k DOUBLE, v LONG)");
    ok(
        engine,
        "INSERT INTO r VALUES (1.0, 10), (2.5, 20), (3.0, 30), (10.0, 40)",
    );
}

fn cell_f64(rows: &[Vec<Option<String>>], i: usize, j: usize) -> Option<f64> {
    rows[i][j].as_deref().and_then(|s| s.parse::<f64>().ok())
}

fn assert_close(actual: Option<f64>, expected: Option<f64>, ctx: &str) {
    match (actual, expected) {
        (None, None) => {}
        (Some(a), Some(e)) => {
            let tol = 1e-9 * e.abs().max(1.0);
            assert!(
                (a - e).abs() <= tol,
                "{ctx}: expected {e}, got {a} (tol {tol})"
            );
        }
        (a, e) => panic!("{ctx}: expected {e:?}, got {a:?}"),
    }
}

type TrailingStats = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);

#[test]
fn ranking_ntile_nth_value_both_backends() {
    both_backends(|engine| {
        build(engine);
        // A has a peer group at 09:31 (rows 2-3): percent_rank
        // 0, .25, .25, .75, 1; cume_dist .2, .6, .6, .8, 1.
        // ntile(2) over 5 rows -> 1,1,1,2,2; ntile(3) -> 1,1,2,2,3;
        // ntile(10) -> one row per bucket.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 PERCENT_RANK() OVER w AS pr, CUME_DIST() OVER w AS cd, \
                 NTILE(2) OVER w AS n2, NTILE(3) OVER w AS n3, \
                 NTILE(10) OVER w AS n10 \
                 FROM t WINDOW w AS (PARTITION BY sym ORDER BY ts) \
                 ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[
                    Some("A"),
                    Some("1"),
                    Some("0"),
                    Some("0.2"),
                    Some("1"),
                    Some("1"),
                    Some("1")
                ]),
                row(&[
                    Some("A"),
                    Some("2"),
                    Some("0.25"),
                    Some("0.6"),
                    Some("1"),
                    Some("1"),
                    Some("2")
                ]),
                row(&[
                    Some("A"),
                    Some("3"),
                    Some("0.25"),
                    Some("0.6"),
                    Some("1"),
                    Some("2"),
                    Some("3")
                ]),
                row(&[
                    Some("A"),
                    Some("4"),
                    Some("0.75"),
                    Some("0.8"),
                    Some("2"),
                    Some("2"),
                    Some("4")
                ]),
                row(&[
                    Some("A"),
                    Some("5"),
                    Some("1"),
                    Some("1"),
                    Some("2"),
                    Some("3"),
                    Some("5")
                ]),
                row(&[
                    Some("B"),
                    Some("10"),
                    Some("0"),
                    Some("0.5"),
                    Some("1"),
                    Some("1"),
                    Some("1")
                ]),
                row(&[
                    Some("B"),
                    Some("20"),
                    Some("1"),
                    Some("1"),
                    Some("2"),
                    Some("2"),
                    Some("2")
                ]),
            ]
        );
        // nth_value over explicit whole-partition and near frames.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 NTH_VALUE(px, 2) OVER (PARTITION BY sym ORDER BY ts \
                   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS nth2_all, \
                 NTH_VALUE(px, 1) OVER (PARTITION BY sym ORDER BY ts \
                   ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS nth1_near \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("20"), Some("10")]),
                row(&[Some("A"), Some("2"), Some("20"), Some("10")]),
                row(&[Some("A"), Some("3"), Some("20"), Some("20")]),
                row(&[Some("A"), Some("4"), Some("20"), Some("30")]),
                row(&[Some("A"), Some("5"), Some("20"), None]),
                row(&[Some("B"), Some("10"), Some("90"), Some("100")]),
                row(&[Some("B"), Some("20"), Some("90"), Some("100")]),
            ]
        );
        // Default frame (UNBOUNDED PRECEDING .. CURRENT ROW peers):
        // the first row's frame holds only itself, so nth 2 is NULL.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, NTH_VALUE(px, 2) OVER (PARTITION BY sym ORDER BY ts) AS nth2 \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), None]),
                row(&[Some("A"), Some("2"), Some("20")]),
                row(&[Some("A"), Some("3"), Some("20")]),
                row(&[Some("A"), Some("4"), Some("20")]),
                row(&[Some("A"), Some("5"), Some("20")]),
                row(&[Some("B"), Some("10"), None]),
                row(&[Some("B"), Some("20"), Some("90")]),
            ]
        );
    });
}

#[test]
fn range_frames_both_backends() {
    both_backends(|engine| {
        build(engine);
        // 1-minute RANGE preceding: peer rows at 09:31 share a frame,
        // the NULL px row's frame sums only non-NULL to NULL.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 SUM(px) OVER (PARTITION BY sym ORDER BY ts \
                   RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS s, \
                 COUNT(*) OVER (PARTITION BY sym ORDER BY ts \
                   RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS c \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("10"), Some("1")]),
                row(&[Some("A"), Some("2"), Some("60"), Some("3")]),
                row(&[Some("A"), Some("3"), Some("60"), Some("3")]),
                row(&[Some("A"), Some("4"), None, Some("1")]),
                row(&[Some("A"), Some("5"), Some("50"), Some("1")]),
                row(&[Some("B"), Some("10"), Some("100"), Some("1")]),
                row(&[Some("B"), Some("20"), Some("90"), Some("1")]),
            ]
        );
        // CURRENT ROW .. 1 minute FOLLOWING.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 SUM(px) OVER (PARTITION BY sym ORDER BY ts \
                   RANGE BETWEEN CURRENT ROW AND INTERVAL '1 minute' FOLLOWING) AS s \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("60")]),
                row(&[Some("A"), Some("2"), Some("50")]),
                row(&[Some("A"), Some("3"), Some("50")]),
                row(&[Some("A"), Some("4"), None]),
                row(&[Some("A"), Some("5"), Some("50")]),
                row(&[Some("B"), Some("10"), Some("100")]),
                row(&[Some("B"), Some("20"), Some("90")]),
            ]
        );
        // Both-sided 1-minute RANGE.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 SUM(px) OVER (PARTITION BY sym ORDER BY ts \
                   RANGE BETWEEN INTERVAL '1 minute' PRECEDING \
                             AND INTERVAL '1 minute' FOLLOWING) AS s \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("60")]),
                row(&[Some("A"), Some("2"), Some("60")]),
                row(&[Some("A"), Some("3"), Some("60")]),
                row(&[Some("A"), Some("4"), None]),
                row(&[Some("A"), Some("5"), Some("50")]),
                row(&[Some("B"), Some("10"), Some("100")]),
                row(&[Some("B"), Some("20"), Some("90")]),
            ]
        );
        // DESC window order: PRECEDING now reaches to later timestamps.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 SUM(px) OVER (PARTITION BY sym ORDER BY ts DESC \
                   RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS s \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("60")]),
                row(&[Some("A"), Some("2"), Some("50")]),
                row(&[Some("A"), Some("3"), Some("50")]),
                row(&[Some("A"), Some("4"), None]),
                row(&[Some("A"), Some("5"), Some("50")]),
                row(&[Some("B"), Some("10"), Some("100")]),
                row(&[Some("B"), Some("20"), Some("90")]),
            ]
        );
        // Integer RANGE key (qty): window is qty in [q-1, q].
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 SUM(px) OVER (PARTITION BY sym ORDER BY qty \
                   RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS s \
                 FROM t ORDER BY sym, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("10")]),
                row(&[Some("A"), Some("2"), Some("30")]),
                row(&[Some("A"), Some("3"), Some("50")]),
                row(&[Some("A"), Some("4"), Some("30")]),
                row(&[Some("A"), Some("5"), Some("50")]),
                row(&[Some("B"), Some("10"), Some("100")]),
                row(&[Some("B"), Some("20"), Some("90")]),
            ]
        );
        // Float RANGE key: k in [key-1.5, key].
        // keys 1.0->{1.0}=10; 2.5->{1.0,2.5}=30; 3.0->{2.5,3.0}=50;
        // 10.0->{10.0}=40.
        assert_eq!(
            text_rows(
                engine,
                "SELECT k, v, \
                 SUM(v) OVER (ORDER BY k RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) AS s \
                 FROM r ORDER BY k"
            ),
            vec![
                row(&[Some("1"), Some("10"), Some("10")]),
                row(&[Some("2.5"), Some("20"), Some("30")]),
                row(&[Some("3"), Some("30"), Some("50")]),
                row(&[Some("10"), Some("40"), Some("40")]),
            ]
        );
        // NULL timestamps form one peer group at the end (ASC NULLS
        // LAST): the two NULL-key rows frame each other only.
        ok(
            engine,
            "CREATE TABLE n (day TIMESTAMP, ts TIMESTAMP, v LONG)",
        );
        ok(
            engine,
            "INSERT INTO n VALUES ('2026-12-11 09:00:00', NULL, 1), \
             ('2026-12-11 09:01:00', '2026-12-11 09:30:00', 10), \
             ('2026-12-11 09:02:00', '2026-12-11 09:31:00', 20), \
             ('2026-12-11 09:03:00', NULL, 2)",
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT v, SUM(v) OVER (ORDER BY ts \
                   RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS s \
                 FROM n ORDER BY ts NULLS LAST, v"
            ),
            vec![
                row(&[Some("10"), Some("10")]),
                row(&[Some("20"), Some("30")]),
                row(&[Some("1"), Some("3")]),
                row(&[Some("2"), Some("3")]),
            ]
        );
    });
}

#[test]
fn stddev_variance_median_mmed_both_backends() {
    both_backends(|engine| {
        build(engine);
        // Whole-partition stats (no ORDER BY -> whole partition).
        // A non-NULL px: 10,20,30,50 (mean 27.5, SSD 875):
        //   var_samp 875/3, stddev_samp sqrt(875/3),
        //   var_pop 875/4=218.75, median (20+30)/2=25.
        // B: 100,90: var_samp 50, stddev_samp sqrt(50), var_pop 25,
        //   median 95.
        let rows = text_rows(
            engine,
            "SELECT sym, STDDEV_SAMP(px) OVER (PARTITION BY sym) AS ss, \
             VAR_SAMP(px) OVER (PARTITION BY sym) AS vs, \
             STDDEV_POP(px) OVER (PARTITION BY sym) AS sp, \
             VAR_POP(px) OVER (PARTITION BY sym) AS vp, \
             MEDIAN(px) OVER (PARTITION BY sym) AS med \
             FROM t ORDER BY sym, ts, qty",
        );
        assert_eq!(rows.len(), 7);
        // A rows 0..5: sample needs >=2 values (has 4), median 25.
        for i in 0..5 {
            assert_close(cell_f64(&rows, i, 1), Some(17.07825127659933), "A ss");
            assert_close(cell_f64(&rows, i, 2), Some(291.6666666666667), "A vs");
            assert_close(cell_f64(&rows, i, 3), Some(14.79019945774904), "A sp");
            assert_close(cell_f64(&rows, i, 4), Some(218.75), "A vp");
            assert_eq!(rows[i][5].as_deref(), Some("25"), "A median row {i}");
        }
        for i in 5..7 {
            assert_close(cell_f64(&rows, i, 1), Some(7.0710678118654755), "B ss");
            assert_close(cell_f64(&rows, i, 2), Some(50.0), "B vs");
            assert_close(cell_f64(&rows, i, 3), Some(5.0), "B sp");
            assert_close(cell_f64(&rows, i, 4), Some(25.0), "B vp");
            assert_eq!(rows[i][5].as_deref(), Some("95"), "B median row {i}");
        }
        // Aliases stddev/variance map to the sample forms.
        let rows = text_rows(
            engine,
            "SELECT STDDEV(px) OVER (PARTITION BY sym) AS sd, \
             VARIANCE(px) OVER (PARTITION BY sym) AS var \
             FROM t ORDER BY sym, ts, qty LIMIT 1",
        );
        assert_close(cell_f64(&rows, 0, 0), Some(17.07825127659933), "alias sd");
        assert_close(cell_f64(&rows, 0, 1), Some(291.6666666666667), "alias var");

        // Trailing-2 ROWS frames: sample forms are NULL below two
        // non-NULL values; population forms are 0 for a single value.
        let rows = text_rows(
            engine,
            "SELECT sym, qty, \
             STDDEV_SAMP(px) OVER (PARTITION BY sym ORDER BY ts \
               ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ss, \
             VAR_SAMP(px) OVER (PARTITION BY sym ORDER BY ts \
               ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS vs, \
             STDDEV_POP(px) OVER (PARTITION BY sym ORDER BY ts \
               ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS sp, \
             VAR_POP(px) OVER (PARTITION BY sym ORDER BY ts \
               ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS vp \
             FROM t ORDER BY sym, ts, qty",
        );
        let expect: [TrailingStats; 7] = [
            (None, None, Some(0.0), Some(0.0)),
            (Some(7.0710678118654755), Some(50.0), Some(5.0), Some(25.0)),
            (Some(7.0710678118654755), Some(50.0), Some(5.0), Some(25.0)),
            (None, None, Some(0.0), Some(0.0)),
            (None, None, Some(0.0), Some(0.0)),
            (None, None, Some(0.0), Some(0.0)),
            (Some(7.0710678118654755), Some(50.0), Some(5.0), Some(25.0)),
        ];
        assert_eq!(rows.len(), 7);
        for (i, (ss, vs, sp, vp)) in expect.iter().enumerate() {
            assert_close(cell_f64(&rows, i, 2), *ss, &format!("row {i} ss"));
            assert_close(cell_f64(&rows, i, 3), *vs, &format!("row {i} vs"));
            assert_close(cell_f64(&rows, i, 4), *sp, &format!("row {i} sp"));
            assert_close(cell_f64(&rows, i, 5), *vp, &format!("row {i} vp"));
        }

        // Window median over trailing-2 frames and mmed(x, 3)
        // (plus the equivalent frame form of mmed).
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 MEDIAN(px) OVER (PARTITION BY sym ORDER BY ts \
                   ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS med2, \
                 MMED(px, 3) OVER (PARTITION BY sym ORDER BY ts) AS mmed3, \
                 MMED(px) OVER (PARTITION BY sym ORDER BY ts \
                   ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS mmed3f \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("10"), Some("10"), Some("10")]),
                row(&[Some("A"), Some("2"), Some("15"), Some("15"), Some("15")]),
                row(&[Some("A"), Some("3"), Some("25"), Some("20"), Some("20")]),
                row(&[Some("A"), Some("4"), Some("30"), Some("25"), Some("25")]),
                row(&[Some("A"), Some("5"), Some("50"), Some("40"), Some("40")]),
                row(&[Some("B"), Some("10"), Some("100"), Some("100"), Some("100")]),
                row(&[Some("B"), Some("20"), Some("95"), Some("95"), Some("95")]),
            ]
        );
    });
}

#[test]
fn prds_differ_both_backends() {
    both_backends(|engine| {
        build(engine);
        // prds(px): 10, 200, 6000, then NULL poisons the rest.
        // prds(qty): 1, 2, 6, 24, 120.  B: 100*90, 10*20.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, PRDS(px) OVER w AS ppx, PRDS(qty) OVER w AS pqty \
                 FROM t WINDOW w AS (PARTITION BY sym ORDER BY ts) \
                 ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("10"), Some("1")]),
                row(&[Some("A"), Some("2"), Some("200"), Some("2")]),
                row(&[Some("A"), Some("3"), Some("6000"), Some("6")]),
                row(&[Some("A"), Some("4"), None, Some("24")]),
                row(&[Some("A"), Some("5"), None, Some("120")]),
                row(&[Some("B"), Some("10"), Some("100"), Some("10")]),
                row(&[Some("B"), Some("20"), Some("9000"), Some("200")]),
            ]
        );
        // differ: first row true; IS DISTINCT FROM previous row
        // (NULL vs NULL is false, NULL vs value is true).
        assert_eq!(
            text_rows(
                engine,
                "SELECT v, DIFFER(v) OVER (ORDER BY ts) AS dif FROM d ORDER BY ts"
            ),
            vec![
                row(&[Some("5"), Some("t")]),
                row(&[Some("5"), Some("f")]),
                row(&[Some("7"), Some("t")]),
                row(&[None, Some("t")]),
                row(&[None, Some("f")]),
                row(&[Some("7"), Some("t")]),
            ]
        );
    });
}

#[test]
fn named_windows_both_backends() {
    both_backends(|engine| {
        build(engine);
        // w: partition+order, default RANGE frame (peer-inclusive
        // prefix). trail: w + trailing-2 ROWS frame. pxchain copies
        // the unframed w with the same frame and must resolve
        // identically. (Copying the framed trail — `OVER (trail)`
        // or `AS (trail)` — is PostgreSQL error 42P20; see below.)
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 SUM(px) OVER w AS cum_peer, \
                 SUM(px) OVER trail AS trail2, \
                 SUM(px) OVER (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS trail2_paren, \
                 SUM(qty) OVER w AS qty_cum, \
                 SUM(px) OVER pxchain AS chain2 \
                 FROM t \
                 WINDOW w AS (PARTITION BY sym ORDER BY ts), \
                        trail AS (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
                        pxchain AS (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
                 ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[
                    Some("A"),
                    Some("1"),
                    Some("10"),
                    Some("10"),
                    Some("10"),
                    Some("1"),
                    Some("10")
                ]),
                row(&[
                    Some("A"),
                    Some("2"),
                    Some("60"),
                    Some("30"),
                    Some("30"),
                    Some("6"),
                    Some("30")
                ]),
                row(&[
                    Some("A"),
                    Some("3"),
                    Some("60"),
                    Some("50"),
                    Some("50"),
                    Some("6"),
                    Some("50")
                ]),
                row(&[
                    Some("A"),
                    Some("4"),
                    Some("60"),
                    Some("30"),
                    Some("30"),
                    Some("10"),
                    Some("30")
                ]),
                row(&[
                    Some("A"),
                    Some("5"),
                    Some("110"),
                    Some("50"),
                    Some("50"),
                    Some("15"),
                    Some("50")
                ]),
                row(&[
                    Some("B"),
                    Some("10"),
                    Some("100"),
                    Some("100"),
                    Some("100"),
                    Some("10"),
                    Some("100")
                ]),
                row(&[
                    Some("B"),
                    Some("20"),
                    Some("190"),
                    Some("190"),
                    Some("190"),
                    Some("30"),
                    Some("190")
                ]),
            ]
        );
        // PostgreSQL refuses to copy a framed named window (42P20),
        // whether by parenthesised reference or chained definition.
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER (trail) FROM t WINDOW trail AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            "cannot copy window",
        );
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER pxchain FROM t WINDOW trail AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), pxchain AS (trail)",
            "cannot copy window",
        );
    });
}

#[test]
fn window_errors_describe_and_params_both_backends() {
    both_backends(|engine| {
        build(engine);
        assert_err_contains(
            engine,
            "SELECT NTILE(0) OVER (ORDER BY ts) FROM t",
            "ntile argument",
        );
        assert_err_contains(
            engine,
            "SELECT NTH_VALUE(px, 0) OVER (ORDER BY ts) FROM t",
            "nth_value argument",
        );
        assert_err_contains(
            engine,
            "SELECT PERCENT_RANK(px) OVER (ORDER BY ts) FROM t",
            "percent_rank() takes no arguments",
        );
        // RANGE offset type rules.
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER (ORDER BY ts RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            "requires an interval offset",
        );
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER (ORDER BY qty RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) FROM t",
            "requires an integer offset",
        );
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER (ORDER BY sym, ts RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) FROM t",
            "requires one ORDER BY expression",
        );
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1 month' PRECEDING AND CURRENT ROW) FROM t",
            "calendar unit",
        );
        // prds/differ refuse frames (whole-prefix semantics only).
        assert_err_contains(
            engine,
            "SELECT PRDS(px) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            "prds OVER",
        );
        assert_err_contains(
            engine,
            "SELECT DIFFER(px) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            "differ OVER",
        );
        // Named-window errors.
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER missing FROM t",
            "does not exist",
        );
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER a FROM t WINDOW a AS (b), b AS (a)",
            "circular window definition",
        );
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER bad FROM t \
             WINDOW w AS (PARTITION BY sym ORDER BY ts), bad AS (w PARTITION BY sym)",
            "cannot override PARTITION BY",
        );
        assert_err_contains(
            engine,
            "SELECT SUM(px) OVER w FROM t \
             WINDOW w AS (ORDER BY ts), w AS (ORDER BY qty)",
            "multiple definitions of window name",
        );

        // Describe (extended protocol prepare): result types must be
        // FLOAT8 for percent_rank/cume_dist/stddev/var/median/mmed/
        // prds(px), INT4 for ntile, BOOLEAN for differ.
        let prepared = engine
            .prepare(
                "SELECT PERCENT_RANK() OVER w AS pr, CUME_DIST() OVER w AS cd, \
                 NTILE(2) OVER w AS nt, NTH_VALUE(px, 1) OVER w AS nv, \
                 STDDEV_SAMP(px) OVER w AS sd, VAR_POP(px) OVER w AS vp, \
                 MEDIAN(px) OVER w AS med, MMED(px, 2) OVER w AS mm, \
                 PRDS(px) OVER w AS prd, DIFFER(px) OVER w AS dif \
                 FROM t WINDOW w AS (PARTITION BY sym ORDER BY ts)",
            )
            .expect("prepare extended windows");
        let tys: Vec<SqlType> = prepared.result_columns.iter().map(|c| c.ty).collect();
        assert_eq!(
            tys,
            vec![
                SqlType::Float,
                SqlType::Float,
                SqlType::Int,
                SqlType::Float,
                SqlType::Float,
                SqlType::Float,
                SqlType::Float,
                SqlType::Float,
                SqlType::Float,
                SqlType::Bool,
            ]
        );

        // Prepared execution with a parameter (extended protocol)
        // agrees with the literal form.
        let sql = "SELECT qty, PERCENT_RANK() OVER (PARTITION BY sym ORDER BY ts) AS pr \
                   FROM t WHERE sym = $1 ORDER BY ts, qty";
        let via_params = match engine.execute_params(sql, &[Value::Text("A".to_string())]) {
            Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
            other => panic!("prepared window query failed: {other:?}"),
        };
        let via_literal = text_rows(
            engine,
            "SELECT qty, PERCENT_RANK() OVER (PARTITION BY sym ORDER BY ts) AS pr \
             FROM t WHERE sym = 'A' ORDER BY ts, qty",
        );
        assert_eq!(via_params, via_literal, "prepared vs literal percent_rank");
        assert_eq!(via_params.len(), 5);
    });
}

#[test]
fn empty_single_deleted_updated_both_backends() {
    both_backends(|engine| {
        build(engine);
        // Empty input: no rows, no error.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, PERCENT_RANK() OVER (PARTITION BY sym ORDER BY ts) AS pr, \
                 SUM(px) OVER (PARTITION BY sym ORDER BY ts \
                   RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS s \
                 FROM t WHERE sym = 'ZZZ'"
            ),
            Vec::<Vec<Option<String>>>::new()
        );
        // Single-row partition: percent_rank 0, cume_dist 1,
        // ntile(any) 1, sample stddev NULL, population 0.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 PERCENT_RANK() OVER (PARTITION BY sym ORDER BY ts) AS pr, \
                 CUME_DIST() OVER (PARTITION BY sym ORDER BY ts) AS cd, \
                 NTILE(4) OVER (PARTITION BY sym ORDER BY ts) AS nt, \
                 NTH_VALUE(px, 1) OVER (PARTITION BY sym ORDER BY ts \
                   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS nv, \
                 MEDIAN(px) OVER (PARTITION BY sym) AS med, \
                 STDDEV_SAMP(px) OVER (PARTITION BY sym) AS ss, \
                 STDDEV_POP(px) OVER (PARTITION BY sym) AS sp, \
                 PRDS(px) OVER (PARTITION BY sym ORDER BY ts) AS prd, \
                 DIFFER(px) OVER (PARTITION BY sym ORDER BY ts) AS dif, \
                 MMED(px, 3) OVER (PARTITION BY sym ORDER BY ts) AS mm \
                 FROM t WHERE sym = 'B' AND qty = 10"
            ),
            vec![row(&[
                Some("B"),
                Some("10"),
                Some("0"),
                Some("1"),
                Some("1"),
                Some("100"),
                Some("100"),
                None,
                Some("0"),
                Some("100"),
                Some("t"),
                Some("100"),
            ])]
        );

        // Deleted and updated rows must be reflected: drop A's
        // 09:31 px=30 row, bump B's first px 100 -> 120.
        ok(engine, "DELETE FROM t WHERE sym = 'A' AND qty = 3");
        ok(
            engine,
            "UPDATE t SET px = 120.0 WHERE sym = 'B' AND qty = 10",
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, \
                 SUM(px) OVER (PARTITION BY sym ORDER BY ts \
                   RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS rs, \
                 MEDIAN(px) OVER (PARTITION BY sym) AS med, \
                 PRDS(qty) OVER (PARTITION BY sym ORDER BY ts) AS pqty \
                 FROM t ORDER BY sym, ts, qty"
            ),
            vec![
                row(&[Some("A"), Some("1"), Some("10"), Some("20"), Some("1")]),
                row(&[Some("A"), Some("2"), Some("30"), Some("20"), Some("2")]),
                row(&[Some("A"), Some("4"), None, Some("20"), Some("8")]),
                row(&[Some("A"), Some("5"), Some("50"), Some("20"), Some("40")]),
                row(&[Some("B"), Some("10"), Some("120"), Some("105"), Some("10")]),
                row(&[Some("B"), Some("20"), Some("90"), Some("105"), Some("200")]),
            ]
        );
    });
}

/// Sealed disk partition plus a later day: RANGE sums must be
/// identical before/after SEAL, and the next day's partition must
/// not leak into the sealed day's frames.
#[test]
fn sealed_cross_partition_disk() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES \
         ('2026-12-11 09:30:00', 'A', 10.0, 1), \
         ('2026-12-11 09:31:00', 'A', 20.0, 2), \
         ('2026-12-11 09:31:00', 'A', 30.0, 3), \
         ('2026-12-11 09:33:00', 'A', NULL, 4), \
         ('2026-12-11 09:35:00', 'A', 50.0, 5), \
         ('2026-12-11 09:30:00', 'B', 100.0, 10), \
         ('2026-12-11 09:32:00', 'B', 90.0, 20)",
    );
    let q = "SELECT sym, ts, qty, \
             SUM(px) OVER (PARTITION BY sym ORDER BY ts \
               RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS s \
             FROM t ORDER BY sym, ts, qty";
    let before = text_rows(&engine, q);
    ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    let after = text_rows(&engine, q);
    assert_eq!(before, after, "sealed must match unsealed");
    assert_eq!(
        after,
        vec![
            row(&[
                Some("A"),
                Some("2026-12-11 09:30:00"),
                Some("1"),
                Some("10")
            ]),
            row(&[
                Some("A"),
                Some("2026-12-11 09:31:00"),
                Some("2"),
                Some("60")
            ]),
            row(&[
                Some("A"),
                Some("2026-12-11 09:31:00"),
                Some("3"),
                Some("60")
            ]),
            row(&[Some("A"), Some("2026-12-11 09:33:00"), Some("4"), None]),
            row(&[
                Some("A"),
                Some("2026-12-11 09:35:00"),
                Some("5"),
                Some("50")
            ]),
            row(&[
                Some("B"),
                Some("2026-12-11 09:30:00"),
                Some("10"),
                Some("100")
            ]),
            row(&[
                Some("B"),
                Some("2026-12-11 09:32:00"),
                Some("20"),
                Some("90")
            ]),
        ]
    );
    // Next day's A row joins partition A for ranking/median, but its
    // 1-minute RANGE frame contains only itself.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-12 09:30:00', 'A', 60.0, 6)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, ts, qty, \
             SUM(px) OVER (PARTITION BY sym ORDER BY ts \
               RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) AS s, \
             MEDIAN(px) OVER (PARTITION BY sym) AS med, \
             PERCENT_RANK() OVER (PARTITION BY sym ORDER BY ts) AS pr \
             FROM t ORDER BY sym, ts, qty"
        ),
        vec![
            row(&[
                Some("A"),
                Some("2026-12-11 09:30:00"),
                Some("1"),
                Some("10"),
                Some("30"),
                Some("0")
            ]),
            row(&[
                Some("A"),
                Some("2026-12-11 09:31:00"),
                Some("2"),
                Some("60"),
                Some("30"),
                Some("0.2")
            ]),
            row(&[
                Some("A"),
                Some("2026-12-11 09:31:00"),
                Some("3"),
                Some("60"),
                Some("30"),
                Some("0.2")
            ]),
            row(&[
                Some("A"),
                Some("2026-12-11 09:33:00"),
                Some("4"),
                None,
                Some("30"),
                Some("0.6")
            ]),
            row(&[
                Some("A"),
                Some("2026-12-11 09:35:00"),
                Some("5"),
                Some("50"),
                Some("30"),
                Some("0.8")
            ]),
            row(&[
                Some("A"),
                Some("2026-12-12 09:30:00"),
                Some("6"),
                Some("60"),
                Some("30"),
                Some("1")
            ]),
            row(&[
                Some("B"),
                Some("2026-12-11 09:30:00"),
                Some("10"),
                Some("100"),
                Some("95"),
                Some("0")
            ]),
            row(&[
                Some("B"),
                Some("2026-12-11 09:32:00"),
                Some("20"),
                Some("90"),
                Some("95"),
                Some("1")
            ]),
        ]
    );
}

#[test]
fn impossible_frames_rejected_and_reversed_frames_work() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE ik (k LONG, v LONG)");
        ok(engine, "INSERT INTO ik VALUES (1,10),(2,20),(3,30),(4,40)");
        ok(engine, "CREATE TABLE rt (k TIMESTAMP, v LONG)");
        ok(
            engine,
            "INSERT INTO rt VALUES ('2026-01-01',1),('2026-01-02',2),('2026-01-03',3)",
        );

        // ROWS: a frame starting after the current row cannot reach back.
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             ROWS BETWEEN 2 FOLLOWING AND 1 PRECEDING) FROM ik",
            "frame starting from following row cannot end with preceding row",
        );
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             ROWS BETWEEN 2 FOLLOWING AND CURRENT ROW) FROM ik",
            "frame starting from following row cannot end with current row",
        );
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM ik",
            "frame ending at preceding row cannot start with current row",
        );

        // RANGE with numeric offsets: same three rejections.
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             RANGE BETWEEN 2 FOLLOWING AND 1 PRECEDING) FROM ik",
            "frame starting from following row cannot end with preceding row",
        );
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             RANGE BETWEEN 2 FOLLOWING AND CURRENT ROW) FROM ik",
            "frame starting from following row cannot end with current row",
        );
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             RANGE BETWEEN CURRENT ROW AND 1 PRECEDING) FROM ik",
            "frame ending at preceding row cannot start with current row",
        );

        // RANGE with an INTERVAL offset over a timestamp key.
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             RANGE BETWEEN INTERVAL '2' DAY FOLLOWING AND INTERVAL '1' DAY PRECEDING) FROM rt",
            "frame starting from following row cannot end with preceding row",
        );
        assert_err_contains(
            engine,
            "SELECT COUNT(*) OVER (ORDER BY k \
             RANGE BETWEEN INTERVAL '2' DAY FOLLOWING AND CURRENT ROW) FROM rt",
            "frame starting from following row cannot end with current row",
        );

        // Reversed but valid frames keep working (their end is still later
        // than their start), for both ROWS and RANGE units.
        assert_eq!(
            text_rows(
                engine,
                "SELECT COUNT(*) OVER (ORDER BY k \
                 ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS c FROM ik ORDER BY k"
            ),
            vec![
                row(&[Some("0")]),
                row(&[Some("1")]),
                row(&[Some("2")]),
                row(&[Some("2")])
            ]
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT COUNT(*) OVER (ORDER BY k \
                 ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS c FROM ik ORDER BY k"
            ),
            vec![
                row(&[Some("2")]),
                row(&[Some("2")]),
                row(&[Some("1")]),
                row(&[Some("0")])
            ]
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT COUNT(*) OVER (ORDER BY k \
                 RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) AS c FROM ik ORDER BY k"
            ),
            vec![
                row(&[Some("0")]),
                row(&[Some("1")]),
                row(&[Some("2")]),
                row(&[Some("2")])
            ]
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT COUNT(*) OVER (ORDER BY k \
                 RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS c FROM ik ORDER BY k"
            ),
            vec![
                row(&[Some("2")]),
                row(&[Some("2")]),
                row(&[Some("1")]),
                row(&[Some("0")])
            ]
        );
    });
}

#[test]
fn median_far_apart_timestamps_no_overflow() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE far (ts TIMESTAMP, d DATE)");
        ok(
            engine,
            "INSERT INTO far VALUES \
             ('1700-01-01 00:00:00', '1700-01-01'), \
             ('2250-01-01 00:00:00', '2250-01-01')",
        );
        // Independent calculation: y-x = 17_356_291_200_000_000_000 ns
        // overflows i64; the i128 midpoint is 157_809_600_000_000_000 ns
        // = 1975-01-01 12:00:00 (the arithmetic midpoint, not the review's
        // rounded 1975-01-01 00:00:00).
        assert_eq!(
            text_rows(engine, "SELECT MEDIAN(ts) FROM far"),
            vec![row(&[Some("1975-01-01 12:00:00")])]
        );
        // DATE columns keep their DATE type (date fix), so the median of
        // two far-apart days is a DATE; the important point is that the
        // midpoint is the in-range 1975 day rather than a wrapped 1682 value.
        assert_eq!(
            text_rows(engine, "SELECT MEDIAN(d) FROM far"),
            vec![row(&[Some("1975-01-01")])]
        );
        // The window form routes through the same helper: the first row's
        // frame holds only 1700, the second holds both endpoints.
        assert_eq!(
            text_rows(
                engine,
                "SELECT MEDIAN(ts) OVER (ORDER BY ts) AS m \
                 FROM far ORDER BY ts"
            ),
            vec![
                row(&[Some("1700-01-01 00:00:00")]),
                row(&[Some("1975-01-01 12:00:00")]),
            ]
        );

        // Large i64 values: MMED (moving median) routes through the same
        // helper; the even-n midpoint must not overflow or lose the middle.
        ok(engine, "CREATE TABLE bigl (v LONG)");
        ok(
            engine,
            "INSERT INTO bigl VALUES (9000000000000000000),(9200000000000000000)",
        );
        let rows = text_rows(
            engine,
            "SELECT MMED(v, 2) OVER (ORDER BY v) AS m FROM bigl ORDER BY v",
        );
        assert_close(cell_f64(&rows, 0, 0), Some(9.0e18), "mmed large first");
        assert_close(cell_f64(&rows, 1, 0), Some(9.1e18), "mmed large midpoint");
    });
}
