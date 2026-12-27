//! Issues #293/#294:
//!
//! * #293: `first()`/`last()` and `arg_min()`/`arg_max()`
//!   (`min_by`/`max_by`) return the extremal row's value even
//!   when that value is NULL (the earlier non-NULL-skipping
//!   behaviour returned a different row's value). The #313
//!   ordering rule is unchanged: extremal means earliest/latest
//!   designated timestamp with storage-order tie-breaking for
//!   `first`/`last`; for `arg_min`/`arg_max` the extremal row is
//!   chosen by the key argument, equal keys keep the row
//!   earliest in (timestamp, storage) order (storage order on
//!   sources without a designated timestamp), and NULL keys
//!   never win.
//! * #294: `to_date(text, fmt)` / `to_timestamp(text, fmt)` on an
//!   input that does not match the format, or with a format that
//!   has no date fields, is an error — never the epoch date.
//!
//! Expected values below are literal or computed by the small
//! independent in-test oracle; the oracle never calls the engine.

use esuyo_tsdb::{Engine, QueryResult};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn oks(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn one(engine: &Engine, sql: &str) -> Option<String> {
    let rows = oks(engine, sql);
    rows.first()
        .and_then(|r| r.first())
        .unwrap_or_else(|| panic!("no cell for {sql:?}: {rows:?}"))
        .clone()
}

fn err(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql) {
        Ok(r) => panic!("expected error for {sql:?}, got {r:?}"),
        Err(e) => e.to_string(),
    }
}

/// Table with three groups (storage order shuffled vs time):
/// A: earliest row px NULL, latest row px 110.
/// B: earliest row px 200, latest row px NULL.
/// C: every px NULL.
fn probe_engine() -> Engine {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE inv (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO inv VALUES \
         ('2026-12-11 10:05:00','A',105.0,5), \
         ('2026-12-11 10:00:00','A',NULL,1), \
         ('2026-12-11 10:10:00','A',110.0,9), \
         ('2026-12-11 10:02:00','B',210.0,2), \
         ('2026-12-11 10:09:00','B',NULL,3), \
         ('2026-12-11 10:01:00','B',200.0,4), \
         ('2026-12-11 10:03:00','C',NULL,6), \
         ('2026-12-11 10:04:00','C',NULL,7)",
    );
    engine
}

#[test]
fn extremal_null_wins_grouped_plain_and_sample_by() {
    let engine = probe_engine();
    // GROUP BY (designated-timestamp ordering, issue #313).
    let rows = oks(
        &engine,
        "SELECT sym, first(px) AS f, last(px) AS l, arg_min(px, ts) AS amin, \
         arg_max(px, ts) AS amax FROM inv GROUP BY sym ORDER BY sym",
    );
    assert_eq!(rows.len(), 3, "{rows:?}");
    // A: earliest (10:00) is NULL; latest (10:10) is 110.
    assert_eq!(rows[0][1], None, "A first is NULL extremal: {rows:?}");
    assert_eq!(rows[0][2].as_deref(), Some("110"), "A last: {rows:?}");
    assert_eq!(rows[0][3], None, "A arg_min is NULL extremal: {rows:?}");
    assert_eq!(rows[0][4].as_deref(), Some("110"), "A arg_max: {rows:?}");
    // B: earliest is 200; latest (10:09) is NULL.
    assert_eq!(rows[1][1].as_deref(), Some("200"), "B first: {rows:?}");
    assert_eq!(rows[1][2], None, "B last is NULL extremal: {rows:?}");
    assert_eq!(rows[1][3].as_deref(), Some("200"), "B arg_min: {rows:?}");
    assert_eq!(rows[1][4], None, "B arg_max is NULL extremal: {rows:?}");
    // C: all NULL stays NULL.
    assert_eq!(rows[2][1], None, "C first: {rows:?}");
    assert_eq!(rows[2][2], None, "C last: {rows:?}");

    // max_by/min_by spellings agree with arg_max/arg_min.
    let rows2 = oks(
        &engine,
        "SELECT sym, min_by(px, ts), max_by(px, ts) FROM inv GROUP BY sym ORDER BY sym",
    );
    assert_eq!(rows2[0][1], None, "A min_by: {rows2:?}");
    assert_eq!(rows2[1][2], None, "B max_by: {rows2:?}");

    // Ungrouped over A only (tautological WHERE must not change it).
    let rows = oks(
        &engine,
        "SELECT first(px), last(px) FROM inv WHERE sym = 'A'",
    );
    assert_eq!(rows[0][0], None, "A ungrouped first: {rows:?}");
    assert_eq!(
        rows[0][1].as_deref(),
        Some("110"),
        "A ungrouped last: {rows:?}"
    );

    // Keyed SAMPLE BY: every row lands in the 10:00 bucket.
    let rows = oks(
        &engine,
        "SELECT ts, sym, first(px) AS f, last(px) AS l FROM inv SAMPLE BY 15m ORDER BY sym",
    );
    assert_eq!(rows.len(), 3, "sample rows: {rows:?}");
    assert_eq!(rows[0][2], None, "A sample first: {rows:?}");
    assert_eq!(
        rows[0][3].as_deref(),
        Some("110"),
        "A sample last: {rows:?}"
    );
    assert_eq!(
        rows[1][2].as_deref(),
        Some("200"),
        "B sample first: {rows:?}"
    );
    assert_eq!(rows[1][3], None, "B sample last: {rows:?}");

    // Plain SAMPLE BY over A only.
    let rows = oks(
        &engine,
        "SELECT ts, first(px) AS f, last(px) AS l FROM inv WHERE sym = 'A' SAMPLE BY 15m",
    );
    assert_eq!(rows[0][1], None, "A plain sample first: {rows:?}");
    assert_eq!(
        rows[0][2].as_deref(),
        Some("110"),
        "A plain sample last: {rows:?}"
    );

    // Empty input still yields one NULL row for ungrouped aggregates.
    let rows = oks(
        &engine,
        "SELECT first(px), last(px), arg_max(px, ts) FROM inv WHERE qty > 1000",
    );
    assert_eq!(rows[0], vec![None, None, None], "empty: {rows:?}");
}

#[test]
fn extremal_null_wins_timestamp_ties() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE tt (ts TIMESTAMP, px DOUBLE)");
    // Earliest ts duplicated: earliest-stored row is NULL -> first NULL.
    // Latest ts duplicated: latest-stored row is NULL -> last NULL.
    ok(
        &engine,
        "INSERT INTO tt VALUES \
         ('2026-03-06 10:00:00',NULL), \
         ('2026-03-06 10:00:00',100.0), \
         ('2026-03-06 10:05:00',105.0), \
         ('2026-03-06 10:10:00',110.0), \
         ('2026-03-06 10:10:00',NULL)",
    );
    let rows = oks(&engine, "SELECT first(px) AS f, last(px) AS l FROM tt");
    assert_eq!(
        rows[0][0], None,
        "tie first is earliest-stored NULL: {rows:?}"
    );
    assert_eq!(rows[0][1], None, "tie last is latest-stored NULL: {rows:?}");

    // Same timestamps, non-NULL extremal rows: #313 tie rule intact.
    ok(&engine, "CREATE TABLE uu (ts TIMESTAMP, px DOUBLE)");
    ok(
        &engine,
        "INSERT INTO uu VALUES \
         ('2026-03-06 10:10:00',110.0), \
         ('2026-03-06 10:00:00',100.0), \
         ('2026-03-06 10:10:00',111.0), \
         ('2026-03-06 10:00:00',101.0)",
    );
    let rows = oks(&engine, "SELECT first(px) AS f, last(px) AS l FROM uu");
    assert_eq!(rows[0][0].as_deref(), Some("100"), "tie first: {rows:?}");
    assert_eq!(rows[0][1].as_deref(), Some("111"), "tie last: {rows:?}");
}

#[test]
fn derived_source_storage_order_extremal_nulls() {
    let engine = probe_engine();
    // Derived source: no designated timestamp, storage order rules.
    // A's storage order is 105, NULL, 110 -> first 105, last 110.
    let rows = oks(
        &engine,
        "SELECT sym, first(px) AS f, last(px) AS l \
         FROM (SELECT * FROM inv) s WHERE sym = 'A' GROUP BY sym",
    );
    assert_eq!(
        rows[0][1].as_deref(),
        Some("105"),
        "derived A first: {rows:?}"
    );
    assert_eq!(
        rows[0][2].as_deref(),
        Some("110"),
        "derived A last: {rows:?}"
    );
    // Direct storage-order table without a timestamp column.
    ok(&engine, "CREATE TABLE plain (v LONG, px DOUBLE)");
    ok(
        &engine,
        "INSERT INTO plain VALUES (1,NULL),(2,20.0),(3,30.0),(4,NULL)",
    );
    let rows = oks(&engine, "SELECT first(px) AS f, last(px) AS l FROM plain");
    assert_eq!(rows[0][0], None, "storage first is NULL: {rows:?}");
    assert_eq!(rows[0][1], None, "storage last is NULL: {rows:?}");
}

#[test]
fn arg_max_arg_min_null_value_null_key_and_ties() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE am (v LONG, k LONG, s VARCHAR)");
    ok(
        &engine,
        "INSERT INTO am VALUES \
         (10,1,'a'), (NULL,5,'b'), (30,3,'c'), (999,NULL,'d')",
    );
    let rows = oks(
        &engine,
        "SELECT arg_max(v, k) AS mx, arg_min(v, k) AS mn, \
         max_by(s, k) AS smx, min_by(s, k) AS smn FROM am",
    );
    // Extremal key 5 has NULL v (and s='b'); the NULL-key row (999)
    // never wins although its value is the largest.
    assert_eq!(rows[0][0], None, "arg_max NULL extremal: {rows:?}");
    assert_eq!(rows[0][1].as_deref(), Some("10"), "arg_min: {rows:?}");
    assert_eq!(rows[0][2].as_deref(), Some("b"), "max_by(s): {rows:?}");
    assert_eq!(rows[0][3].as_deref(), Some("a"), "min_by(s): {rows:?}");

    // Equal extremal keys: the first-stored row wins (reference
    // engine B semantics), even when its value is NULL; a later
    // tied row never replaces it.
    ok(&engine, "CREATE TABLE tie (v LONG, k LONG)");
    ok(
        &engine,
        "INSERT INTO tie VALUES (20,7),(NULL,7),(10,7),(5,1)",
    );
    let rows = oks(
        &engine,
        "SELECT arg_max(v, k) AS mx, arg_min(v, k) AS mn FROM tie",
    );
    assert_eq!(
        rows[0][0].as_deref(),
        Some("20"),
        "tie arg_max first-stored: {rows:?}"
    );
    assert_eq!(rows[0][1].as_deref(), Some("5"), "tie arg_min: {rows:?}");
    ok(&engine, "CREATE TABLE tie2 (v LONG, k LONG)");
    ok(&engine, "INSERT INTO tie2 VALUES (NULL,7),(20,7),(5,1)");
    let rows = oks(&engine, "SELECT arg_max(v, k) AS mx FROM tie2");
    assert_eq!(rows[0][0], None, "tie arg_max first-stored NULL: {rows:?}");

    // FILTER rejects rows outright: a filtered-out NULL extremal
    // row must not win, while a genuine NULL with a passing filter
    // still does (#293 FILTER interaction).
    ok(
        &engine,
        "CREATE TABLE ft2 (ts TIMESTAMP, px DOUBLE, k LONG)",
    );
    // The NULL row is both the latest by ts and the max by k.
    ok(
        &engine,
        "INSERT INTO ft2 VALUES \
         ('2026-03-06 10:00:00',100.0,1), \
         ('2026-03-06 10:05:00',105.0,2), \
         ('2026-03-06 10:10:00',NULL,9)",
    );
    let rows = oks(
        &engine,
        "SELECT last(px), last(px) FILTER (WHERE k < 5), \
         first(px) FILTER (WHERE px IS NOT NULL), \
         arg_max(px, k), arg_max(px, k) FILTER (WHERE k < 5) FROM ft2",
    );
    assert_eq!(
        rows[0][0], None,
        "unfiltered last is NULL extremal: {rows:?}"
    );
    assert_eq!(
        rows[0][1].as_deref(),
        Some("105"),
        "filtered last skips excluded NULL row: {rows:?}"
    );
    assert_eq!(
        rows[0][2].as_deref(),
        Some("100"),
        "filtered first: {rows:?}"
    );
    assert_eq!(
        rows[0][3], None,
        "unfiltered arg_max NULL extremal: {rows:?}"
    );
    assert_eq!(
        rows[0][4].as_deref(),
        Some("105"),
        "filtered arg_max skips excluded NULL row: {rows:?}"
    );

    // All keys NULL: no qualifying row, result NULL (not an error).
    ok(&engine, "CREATE TABLE nk (v LONG, k LONG)");
    ok(&engine, "INSERT INTO nk VALUES (1,NULL),(2,NULL)");
    let rows = oks(&engine, "SELECT arg_max(v, k), arg_min(v, k) FROM nk");
    assert_eq!(rows[0], vec![None, None], "all-null keys: {rows:?}");
}

#[test]
fn extremal_nulls_across_column_types() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE ty (ts TIMESTAMP, i LONG, d DOUBLE, s VARCHAR, n NUMERIC(12,4))",
    );
    ok(
        &engine,
        "INSERT INTO ty VALUES \
         ('2026-03-06 10:00:00',1,1.5,'x',1.5000), \
         ('2026-03-06 10:05:00',2,2.5,'y',2.5000), \
         ('2026-03-06 10:10:00',NULL,NULL,NULL,NULL)",
    );
    let rows = oks(
        &engine,
        "SELECT first(i), last(i), first(d), last(d), first(s), last(s), \
         first(n), last(n), arg_max(s, ts), arg_min(i, ts) FROM ty",
    );
    assert_eq!(rows[0][0].as_deref(), Some("1"), "first(i): {rows:?}");
    assert_eq!(rows[0][1], None, "last(i) NULL extremal: {rows:?}");
    assert_eq!(rows[0][2].as_deref(), Some("1.5"), "first(d): {rows:?}");
    assert_eq!(rows[0][3], None, "last(d) NULL extremal: {rows:?}");
    assert_eq!(rows[0][4].as_deref(), Some("x"), "first(s): {rows:?}");
    assert_eq!(rows[0][5], None, "last(s) NULL extremal: {rows:?}");
    assert_eq!(rows[0][6].as_deref(), Some("1.5000"), "first(n): {rows:?}");
    assert_eq!(rows[0][7], None, "last(n) NULL extremal: {rows:?}");
    assert_eq!(rows[0][8], None, "arg_max(s, ts) NULL extremal: {rows:?}");
    assert_eq!(rows[0][9].as_deref(), Some("1"), "arg_min(i, ts): {rows:?}");
}

#[test]
fn window_first_last_frame_extremal_nulls() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO w VALUES \
         ('2026-03-06 10:02:00','A',102.0), \
         ('2026-03-06 10:00:00','A',NULL), \
         ('2026-03-06 10:01:00','A',101.0), \
         ('2026-03-06 10:03:00','A',NULL)",
    );
    let rows = oks(
        &engine,
        "SELECT ts, px, \
         first(px) OVER w AS f, last(px) OVER w AS l \
         FROM w WINDOW w AS (PARTITION BY sym ORDER BY ts \
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ORDER BY ts",
    );
    assert_eq!(rows.len(), 4, "window rows: {rows:?}");
    // Frame starts at the 10:00 NULL row: first(px) is NULL throughout.
    for r in &rows {
        assert_eq!(r[2], None, "window first: {rows:?}");
    }
    // last(px) is the current row's px (NULL at 10:00 and 10:03).
    assert_eq!(rows[0][3], None, "window last @10:00: {rows:?}");
    assert_eq!(
        rows[1][3].as_deref(),
        Some("101"),
        "window last @10:01: {rows:?}"
    );
    assert_eq!(
        rows[2][3].as_deref(),
        Some("102"),
        "window last @10:02: {rows:?}"
    );
    assert_eq!(rows[3][3], None, "window last @10:03: {rows:?}");
}

#[test]
fn disk_sealed_compressed_keyless_sample_extremal_nulls() {
    let dir = tempfile::tempdir().expect("tempdir");
    let queries = [
        "SELECT ts, sym, first(px) AS f, last(px) AS l FROM dt SAMPLE BY 15m ORDER BY ts",
        "SELECT sym, first(px) AS f, last(px) AS l FROM dt GROUP BY sym ORDER BY sym",
        "SELECT ts, first(px) AS f, last(px) AS l FROM dt WHERE ts < '2026-03-07' SAMPLE BY 15m ORDER BY ts",
    ];
    // `group_last_a` is A's GROUP BY last(): NULL while the 03-06
    // NULL row is A's latest, "900" after the 03-07 row exists.
    let check = |engine: &Engine, ctx: &str, group_last_a: Option<&str>| {
        // Keyed SAMPLE BY + GROUP BY: A latest row (10:10) is NULL,
        // earliest (10:00) is 100. B is all non-NULL.
        let rows = oks(engine, queries[0]);
        assert_eq!(
            rows[0][2].as_deref(),
            Some("100"),
            "{ctx} sample A first: {rows:?}"
        );
        assert_eq!(rows[0][3], None, "{ctx} sample A last NULL: {rows:?}");
        assert_eq!(
            rows[1][2].as_deref(),
            Some("200"),
            "{ctx} sample B first: {rows:?}"
        );
        assert_eq!(
            rows[1][3].as_deref(),
            Some("201"),
            "{ctx} sample B last: {rows:?}"
        );
        let rows = oks(engine, queries[1]);
        assert_eq!(
            rows[0][1].as_deref(),
            Some("100"),
            "{ctx} group A first: {rows:?}"
        );
        assert_eq!(
            rows[0][2].as_deref(),
            group_last_a,
            "{ctx} group A last: {rows:?}"
        );
    };
    {
        let engine = Engine::open(dir.path()).expect("open disk engine");
        ok(
            &engine,
            "CREATE TABLE dt (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        );
        ok(
            &engine,
            "INSERT INTO dt VALUES \
             ('2026-03-06 10:05:00','A',105.0), \
             ('2026-03-06 10:00:00','A',100.0), \
             ('2026-03-06 10:10:00','A',NULL), \
             ('2026-03-06 10:00:00','B',200.0), \
             ('2026-03-06 10:01:00','B',201.0)",
        );
        check(&engine, "live", None);
        ok(&engine, "SEAL TABLE dt FOR DATE '2026-03-06'");
        check(&engine, "sealed", None);
        ok(
            &engine,
            "INSERT INTO dt VALUES ('2026-03-07 10:00:00','A',900.0)",
        );
        ok(&engine, "COMPRESS TABLE dt FOR DATE '2026-03-06'");
        check(&engine, "compressed", Some("900"));
        // Keyless SAMPLE BY (dense no-key kernel on disk partitions).
        let rows = oks(&engine, queries[2]);
        assert_eq!(rows.len(), 1, "keyless compressed rows: {rows:?}");
        assert_eq!(
            rows[0][1].as_deref(),
            Some("100"),
            "keyless first: {rows:?}"
        );
        assert_eq!(rows[0][2], None, "keyless last NULL extremal: {rows:?}");
    }
    {
        let engine = Engine::open(dir.path()).expect("reopen");
        check(&engine, "after restart", Some("900"));
    }
}

/// Issue #377 (design, not a fix): each signed integer type's
/// minimum is that type's on-disk NULL sentinel (`SHORT_NULL` /
/// `INT_NULL` / `LONG_NULL` in `src/types.rs`, settled design §5.1),
/// so writing the genuine minimum through a value-bearing write
/// path is a `22003` overflow on INSERT/UPDATE (and COPY, which
/// shares the same checked ingest point — see
/// `tests/ingest_copy.rs` out-of-range cases), never a silent NULL
/// or a wrapped value. Maximums round-trip and explicit NULLs still
/// store as NULL. In-flight casts are unaffected: `SELECT` of the
/// minimum value returns it, it only cannot be *stored* in a
/// column. Fixing #377 properly requires a storage-format change
/// (a separate NULL representation), which is out of scope here.
#[test]
fn integer_minimum_is_null_sentinel_on_write_paths_377() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE im (ts TIMESTAMP, s SMALLINT, i INTEGER, l BIGINT)",
    );
    // Each type minimum is rejected with its 22003 range message,
    // and a rejected statement stores nothing.
    for (sql, msg) in [
        (
            "INSERT INTO im VALUES ('2026-01-01', -32768, 1, 1)",
            "smallint out of range",
        ),
        (
            "INSERT INTO im VALUES ('2026-01-01', 1, -2147483648, 1)",
            "integer out of range",
        ),
        (
            "INSERT INTO im VALUES ('2026-01-01', 1, 1, -9223372036854775808)",
            "bigint out of range",
        ),
    ] {
        let e = err(&engine, sql);
        assert!(e.contains(msg), "{sql} -> {e} (want {msg:?})");
    }
    assert_eq!(
        one(&engine, "SELECT count(*) FROM im").as_deref(),
        Some("0"),
        "rejected inserts stored nothing"
    );
    // Maximums and explicit NULLs are unaffected.
    ok(
        &engine,
        "INSERT INTO im VALUES \
         ('2026-01-01', 32767, 2147483647, 9223372036854775807), \
         ('2026-01-02', NULL, NULL, NULL)",
    );
    let rows = oks(&engine, "SELECT s, i, l FROM im ORDER BY ts");
    assert_eq!(
        rows[0][0].as_deref(),
        Some("32767"),
        "smallint max: {rows:?}"
    );
    assert_eq!(
        rows[0][1].as_deref(),
        Some("2147483647"),
        "integer max: {rows:?}"
    );
    assert_eq!(
        rows[0][2].as_deref(),
        Some("9223372036854775807"),
        "bigint max: {rows:?}"
    );
    assert_eq!(rows[1], vec![None, None, None], "explicit NULLs: {rows:?}");
    // UPDATE of an existing row to the bigint minimum is refused
    // the same way and changes nothing.
    let e = err(&engine, "UPDATE im SET l = -9223372036854775808");
    assert!(e.contains("bigint out of range"), "update min -> {e}");
    assert_eq!(
        one(&engine, "SELECT l FROM im ORDER BY ts").as_deref(),
        Some("9223372036854775807"),
        "rejected UPDATE stored nothing"
    );
    // The minimum value itself is computable in-flight; only
    // storing it is refused (it would read back as NULL). (The
    // text-cast spelling: the bare `-9223372036854775808::bigint`
    // form parses the positive literal first and overflows.)
    assert_eq!(
        one(&engine, "SELECT '-9223372036854775808'::bigint").as_deref(),
        Some("-9223372036854775808")
    );
}

#[test]
fn to_date_to_timestamp_unparseable_or_fieldless_is_an_error() {
    let engine = Engine::in_memory();
    // The #294 reproductions: literal-only format, matching text.
    for sql in [
        "SELECT to_date('hello', 'hello')",
        "SELECT to_timestamp('hello', 'hello')",
        "SELECT to_date('hello', '\"hello\"')",
        "SELECT to_timestamp('10:20:30', 'HH24:MI:SS')",
        "SELECT to_date('', '')",
    ] {
        let e = err(&engine, sql);
        assert!(
            e.contains("to_date/to_timestamp"),
            "{sql} error mentions the function family: {e}"
        );
    }
    // Time-only and literal-only formats name the missing date fields.
    let e = err(&engine, "SELECT to_timestamp('10:20:30', 'HH24:MI:SS')");
    assert!(e.contains("no date fields"), "time-only format: {e}");
    // Input not matching the format is an error, never the epoch.
    for sql in [
        "SELECT to_date('hello', 'YYYY-MM-DD')",
        "SELECT to_timestamp('hello', 'YYYY-MM-DD HH24:MI:SS')",
        "SELECT to_date('2026-12-11x', 'YYYY-MM-DD')",
        "SELECT to_date('2026-13-11', 'YYYY-MM-DD')",
        "SELECT to_timestamp('2026-12-11', 'YYYY-MM-DD HH24:MI:SS')",
    ] {
        let e = err(&engine, sql);
        assert!(
            e.contains("to_date/to_timestamp") || e.contains("out of range"),
            "{sql}: {e}"
        );
    }
    // Valid inputs are unchanged.
    assert_eq!(
        one(&engine, "SELECT to_date('2026-12-11', 'YYYY-MM-DD')").as_deref(),
        Some("2026-12-11")
    );
    assert_eq!(
        one(
            &engine,
            "SELECT to_timestamp('2026-12-11 10:20:30', 'YYYY-MM-DD HH24:MI:SS')"
        )
        .as_deref(),
        Some("2026-12-11 10:20:30+00")
    );
    // A year-only format still parses (month/day default to 1).
    assert_eq!(
        one(&engine, "SELECT to_date('2026', 'YYYY')").as_deref(),
        Some("2026-01-01")
    );
    // NULL inputs propagate NULL rather than erroring.
    assert_eq!(
        one(&engine, "SELECT to_date(NULL, 'YYYY-MM-DD')"),
        None,
        "NULL text propagates"
    );
    assert_eq!(
        one(&engine, "SELECT to_timestamp('2026-12-11', NULL)"),
        None,
        "NULL format propagates"
    );
}

// ---------------------------------------------------------------------------
// Seeded oracle sweep: first/last/arg_max/arg_min vs an independent
// reference over generated rows with NULLs and shuffled storage.
// ---------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Clone)]
struct SRow {
    seq: usize,
    sym: &'static str,
    ts_sec: i64,
    px: Option<f64>,
    qty: Option<i64>,
}

/// Oracle extremal px for (sym, [lo,hi)): earliest/latest by
/// (ts_sec, storage seq); the value may be NULL.
fn oracle_first_last(rows: &[SRow], sym: &str, lo: i64, hi: i64) -> (Option<f64>, Option<f64>) {
    let mut cand: Vec<&SRow> = rows
        .iter()
        .filter(|r| r.sym == sym && r.ts_sec >= lo && r.ts_sec < hi)
        .collect();
    cand.sort_by_key(|r| (r.ts_sec, r.seq));
    (
        cand.first().and_then(|r| r.px),
        cand.last().and_then(|r| r.px),
    )
}

/// Oracle arg_max(px, qty)/arg_min: extremal qty (NULL qty never
/// wins); equal keys keep the row earliest in (ts, storage seq)
/// order. Returns the winning px (may be NULL).
fn oracle_arg(rows: &[SRow], sym: &str, want_max: bool) -> Option<Option<f64>> {
    let cand: Vec<&SRow> = rows
        .iter()
        .filter(|r| r.sym == sym && r.qty.is_some())
        .collect();
    let extreme = if want_max {
        cand.iter().filter_map(|r| r.qty).max()
    } else {
        cand.iter().filter_map(|r| r.qty).min()
    }?;
    // Equal keys keep the earliest (ts, seq) row (#293 tie rule).
    cand.iter()
        .filter(|r| r.qty == Some(extreme))
        .min_by_key(|r| (r.ts_sec, r.seq))
        .map(|r| r.px)
}

fn parse_cell(c: &Option<String>) -> Option<f64> {
    c.as_deref()
        .map(|s| s.parse::<f64>().expect("numeric cell"))
}

#[test]
fn seeded_oracle_sweep_first_last_arg() {
    let engine = Engine::in_memory();
    let syms = ["AAA", "BBB"];
    let mut checked = 0usize;
    for seed in 0..24u64 {
        let mut rng = Rng(0x2930_0000 + seed);
        let n = 30 + (rng.below(30) as usize);
        let mut storage: Vec<SRow> = (0..n)
            .map(|seq| SRow {
                seq,
                sym: syms[rng.below(2) as usize],
                ts_sec: (rng.below(40) as i64) * 61,
                px: if rng.below(5) == 0 {
                    None
                } else {
                    Some(50.0 + rng.below(10_000) as f64 / 100.0)
                },
                qty: if rng.below(6) == 0 {
                    None
                } else {
                    Some(rng.below(8) as i64)
                },
            })
            .collect();
        for i in (1..storage.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            storage.swap(i, j);
        }
        for (idx, r) in storage.iter_mut().enumerate() {
            r.seq = idx;
        }
        ok(&engine, "DROP TABLE IF EXISTS sw");
        ok(
            &engine,
            "CREATE TABLE sw (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        let base = 9 * 3600 + 30 * 60;
        for chunk in storage.chunks(16) {
            let values: Vec<String> = chunk
                .iter()
                .map(|r| {
                    let t = base + r.ts_sec;
                    let px = r.px.map_or_else(|| "NULL".to_string(), |v| v.to_string());
                    let q = r.qty.map_or_else(|| "NULL".to_string(), |v| v.to_string());
                    format!(
                        "('2026-03-06 {:02}:{:02}:{:02}','{}',{}, {})",
                        t / 3600,
                        (t / 60) % 60,
                        t % 60,
                        r.sym,
                        px,
                        q
                    )
                })
                .collect();
            ok(
                &engine,
                &format!("INSERT INTO sw VALUES {}", values.join(",")),
            );
        }

        // GROUP BY first/last + arg_max/arg_min oracle compare.
        let grows = oks(
            &engine,
            "SELECT sym, first(px), last(px), arg_max(px, qty), arg_min(px, qty) \
             FROM sw GROUP BY sym ORDER BY sym",
        );
        assert_eq!(grows.len(), 2, "seed {seed} group rows: {grows:?}");
        for (gi, sym) in syms.iter().enumerate() {
            let (of, ol) = oracle_first_last(&storage, sym, 0, i64::MAX / 2);
            assert_eq!(parse_cell(&grows[gi][1]), of, "seed {seed} {sym} first");
            assert_eq!(parse_cell(&grows[gi][2]), ol, "seed {seed} {sym} last");
            checked += 2;
            if let Some(want) = oracle_arg(&storage, sym, true) {
                assert_eq!(parse_cell(&grows[gi][3]), want, "seed {seed} {sym} arg_max");
                checked += 1;
            }
            if let Some(want) = oracle_arg(&storage, sym, false) {
                assert_eq!(parse_cell(&grows[gi][4]), want, "seed {seed} {sym} arg_min");
                checked += 1;
            }
        }

        // SAMPLE BY 15m oracle compare (buckets touched by rows).
        let srows = oks(
            &engine,
            "SELECT ts, sym, first(px), last(px) FROM sw SAMPLE BY 15m ORDER BY ts, sym",
        );
        for sym in syms {
            for b in 0..3i64 {
                let lo = b * 900;
                let has = storage
                    .iter()
                    .any(|r| r.sym == sym && r.ts_sec >= lo && r.ts_sec < lo + 900);
                if !has {
                    continue;
                }
                let t = base + lo;
                let btxt = format!(
                    "2026-03-06 {:02}:{:02}:{:02}",
                    t / 3600,
                    (t / 60) % 60,
                    t % 60
                );
                let hit = srows
                    .iter()
                    .find(|r| {
                        r[0].as_deref().is_some_and(|x| x.starts_with(&btxt))
                            && r[1].as_deref() == Some(sym)
                    })
                    .unwrap_or_else(|| panic!("seed {seed}: missing bucket {btxt} {sym}"));
                let (of, ol) = oracle_first_last(&storage, sym, lo, lo + 900);
                assert_eq!(parse_cell(&hit[2]), of, "seed {seed} {sym} @{lo} first");
                assert_eq!(parse_cell(&hit[3]), ol, "seed {seed} {sym} @{lo} last");
                checked += 2;
            }
        }
    }
    assert!(checked >= 200, "oracle compared only {checked} cells");
}

// ---------------------------------------------------------------------------
// Issue #368: pgwire SQLSTATEs for to_date/to_timestamp failures.
// Parse mismatches, garbage and field-less formats are 22007
// (invalid_datetime_format, as in PostgreSQL); out-of-range field
// values stay 22008; unsupported format codes stay 0A000.
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod wire_368 {
    use std::sync::Arc;

    use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
    use tokio_postgres::{Client, Config, NoTls};

    use super::Engine;

    async fn start_engine(engine: Arc<Engine>) -> ServerHandle {
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..Default::default()
        };
        esuyo_tsdb::pg::start(engine, cfg).await.expect("start")
    }

    async fn connect_client(port: u16) -> Client {
        let mut ccfg = Config::new();
        ccfg.host("127.0.0.1")
            .port(port)
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    async fn code(client: &Client, sql: &str) -> String {
        let err = client
            .simple_query(sql)
            .await
            .expect_err("expected a wire error");
        err.code()
            .map(|c| c.code().to_string())
            .unwrap_or_else(|| format!("{err:?}"))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn to_date_sqlstates_match_postgresql() {
        let engine = Arc::new(Engine::in_memory());
        let server = start_engine(engine).await;
        let client = connect_client(server.local_addr().port()).await;

        // 22007 invalid_datetime_format: field-less formats, garbage,
        // literal/separator mismatches, trailing input, short input,
        // non-numeric fields and an unterminated quoted literal.
        for sql in [
            "SELECT to_date('hello', 'hello')",
            "SELECT to_timestamp('hello', 'hello')",
            "SELECT to_date('hello', '\"hello\"')",
            "SELECT to_timestamp('10:20:30', 'HH24:MI:SS')",
            "SELECT to_date('', '')",
            "SELECT to_date('hello', 'YYYY-MM-DD')",
            "SELECT to_timestamp('hello', 'YYYY-MM-DD HH24:MI:SS')",
            "SELECT to_date('2026-12-11x', 'YYYY-MM-DD')",
            "SELECT to_date('2026/12/11', 'YYYY-MM-DD')",
            "SELECT to_date('2026-12', 'YYYY-MM-DD')",
            "SELECT to_date('2026 hellx', 'YYYY \"hello\"')",
            "SELECT to_date('2026-12-11', 'YYYY-MM-DD\"x')",
        ] {
            assert_eq!(code(&client, sql).await, "22007", "{sql}");
        }

        // 22008 datetime_field_overflow: well-formed text whose field
        // values are out of range.
        for sql in [
            "SELECT to_date('2026-13-11', 'YYYY-MM-DD')",
            "SELECT to_timestamp('2026-12-11 25:00:00', 'YYYY-MM-DD HH24:MI:SS')",
        ] {
            assert_eq!(code(&client, sql).await, "22008", "{sql}");
        }

        // 0A000 feature_not_supported: unsupported format codes.
        for sql in [
            "SELECT to_date('2026-12-11', 'YYYY-MON-DD')",
            "SELECT to_date('2026-01', 'YYYY-Q')",
        ] {
            assert_eq!(code(&client, sql).await, "0A000", "{sql}");
        }

        // Valid input still parses over the wire.
        let rows = client
            .simple_query("SELECT to_date('2026-12-11', 'YYYY-MM-DD')")
            .await
            .expect("valid to_date over pgwire");
        assert!(!rows.is_empty(), "valid to_date returns a row over pgwire");
    }
}
