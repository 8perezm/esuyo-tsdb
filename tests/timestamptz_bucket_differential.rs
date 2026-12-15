//! Regression tests for the time-bucket fast paths on a TIMESTAMPTZ
//! designated timestamp.
//!
//! The `SAMPLE BY` bucket kernels bucket on the raw UTC nanoseconds and
//! emit plain `timestamp` values. For a `TIMESTAMPTZ` column PostgreSQL
//! truncates in the session zone (honouring DST) and returns
//! `timestamptz`. The rewrites must therefore decline and leave those
//! queries on the generic path. Each case below runs the same SQL with
//! the fast path enabled and disabled and requires byte-identical text
//! rows, a `timestamptz` result type, and zero fast-path hits.

use esuyo_tsdb::{
    bars_fastpath_hits, reset_bars_fastpath_hits, set_bars_fastpath_enabled, Engine, QueryResult,
    SqlType,
};

/// The toggle and hit counter are process-global; do not overlap tests.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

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

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

/// Force the generic (non-fastpath) plan with a tautological HAVING,
/// which makes both bucket rewrites decline (same trick as the review).
fn forced_generic(sql: &str) -> String {
    if let Some((head, tail)) = sql.split_once(" ORDER BY ") {
        format!("{head} HAVING count(*) >= 0 ORDER BY {tail}")
    } else {
        format!("{sql} HAVING count(*) >= 0")
    }
}

/// A clustered, sealed table whose designated timestamp is TIMESTAMPTZ.
/// Includes the 2026 America/New_York spring-forward boundary
/// (06:30Z = 01:30 EST, 07:30Z = 03:30 EDT) and ordinary Kolkata hours.
fn build_tz(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE z (ts TIMESTAMPTZ, sym SYMBOL, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        engine,
        "INSERT INTO z VALUES \
         ('2026-03-08 06:30:00+00', 'S0', 1), \
         ('2026-03-08 07:30:00+00', 'S0', 2), \
         ('2026-07-01 00:30:00+00', 'S1', 3), \
         ('2026-07-01 01:30:00+00', 'S1', 4), \
         ('2026-07-01 02:15:00+00', 'S2', 5)",
    );
    ok(engine, "SEAL TABLE z FOR DATE '1970-01-01'");
    ok(engine, "SEAL TABLE z");
}

fn set_zone(engine: &Engine, zone: &str) {
    ok(engine, &format!("SET TIME ZONE '{zone}'"));
}

/// Compare fast vs forced-generic for one statement, require identical
/// text rows, a timestamptz bucket column, and no fast-path hit.
fn same_declines(engine: &Engine, sql: &str, label: &str, bucket_col: usize) {
    reset_bars_fastpath_hits();
    set_bars_fastpath_enabled(true);
    let fast = ok(engine, sql);
    let hits = bars_fastpath_hits();
    let fast_rows = match fast {
        QueryResult::Rows(rs) => {
            assert_eq!(
                rs.column_types.get(bucket_col),
                Some(&SqlType::TimestampTz),
                "{label}: bucket column must stay timestamptz"
            );
            rs.to_text_rows()
        }
        other => panic!("{label}: expected rows, got {other:?}"),
    };

    set_bars_fastpath_enabled(false);
    let generic = rows(engine, &forced_generic(sql));
    set_bars_fastpath_enabled(true);

    assert_eq!(fast_rows, generic, "{label}: fast must equal generic");
    assert_eq!(hits, 0, "{label}: rewrite must decline on TIMESTAMPTZ");
}

const SHAPES: &[(&str, &str, usize)] = &[
    (
        "date_trunc-hour",
        "SELECT date_trunc('hour', ts) b, count(*), sum(qty) FROM z GROUP BY 1 ORDER BY 1",
        0,
    ),
    (
        "date_trunc-day",
        "SELECT date_trunc('day', ts) b, count(*), sum(qty) FROM z GROUP BY 1 ORDER BY 1",
        0,
    ),
    (
        "date_trunc-minute",
        "SELECT date_trunc('minute', ts) b, count(*) FROM z GROUP BY 1 ORDER BY 1",
        0,
    ),
    (
        "time_bucket-hour",
        "SELECT time_bucket('1 hour', ts) b, count(*), sum(qty) FROM z GROUP BY 1 ORDER BY 1",
        0,
    ),
    (
        "time_bucket-day",
        "SELECT time_bucket('1 day', ts) b, count(*) FROM z GROUP BY 1 ORDER BY 1",
        0,
    ),
    (
        "sym-date_trunc-hour",
        "SELECT sym, date_trunc('hour', ts) b, count(*), sum(qty) \
         FROM z GROUP BY 1, 2 ORDER BY 1, 2",
        1,
    ),
];

#[test]
fn timestamptz_bucket_rewrite_declines_in_all_zones() {
    let _serial = serial();
    set_bars_fastpath_enabled(true);
    let engine = Engine::in_memory();
    build_tz(&engine);

    for zone in [
        "UTC",
        "Asia/Kolkata",
        "America/New_York",
        "Pacific/Kiritimati",
    ] {
        set_zone(&engine, zone);
        for &(name, sql, bucket_col) in SHAPES {
            same_declines(&engine, sql, &format!("{zone}/{name}"), bucket_col);
        }
    }
    ok(&engine, "RESET TIME ZONE");
}

#[test]
fn timestamptz_day_bucket_matches_session_zone_across_dst() {
    let _serial = serial();
    set_bars_fastpath_enabled(true);
    let engine = Engine::in_memory();
    build_tz(&engine);

    // In America/New_York both 06:30Z (01:30 EST) and 07:30Z (03:30 EDT)
    // fall on local 2026-03-08, so the day bucket is midnight EST. A
    // UTC-aligned rewrite would have produced plain `2026-03-08 00:00:00`.
    set_zone(&engine, "America/New_York");
    let sql = "SELECT date_trunc('day', ts) b, count(*) FROM z \
               WHERE ts >= '2026-03-08 00:00:00+00' \
                 AND ts <  '2026-03-09 00:00:00+00' \
               GROUP BY 1 ORDER BY 1";
    assert_eq!(
        rows(&engine, sql),
        vec![row(&[Some("2026-03-08 00:00:00.000000-05"), Some("2")])]
    );
    assert_eq!(bars_fastpath_hits(), 0);

    // Kolkata (+05:30): 00:30Z is 06:00 local, so the hour bucket is
    // 06:00 IST, not 00:00 UTC.
    set_zone(&engine, "Asia/Kolkata");
    let sql = "SELECT date_trunc('hour', ts) b, count(*) FROM z \
               WHERE ts = '2026-07-01 00:30:00+00' GROUP BY 1 ORDER BY 1";
    assert_eq!(
        rows(&engine, sql),
        vec![row(&[Some("2026-07-01 06:00:00.000000+05:30"), Some("1")])]
    );
    ok(&engine, "RESET TIME ZONE");
}

#[test]
fn timestamptz_restart_same_data_dir() {
    let _serial = serial();
    set_bars_fastpath_enabled(true);
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().to_path_buf();

    let before = {
        let engine = Engine::open(&path).expect("open disk engine");
        build_tz(&engine);
        set_zone(&engine, "Asia/Kolkata");
        rows(
            &engine,
            "SELECT date_trunc('hour', ts) b, count(*), sum(qty) FROM z GROUP BY 1 ORDER BY 1",
        )
    };
    // Clean stop: dropping the engine is the same code path as a clean
    // server shutdown for on-disk state. Reopen the SAME directory.
    let engine = Engine::open(&path).expect("reopen disk engine");
    set_zone(&engine, "Asia/Kolkata");
    let after = rows(
        &engine,
        "SELECT date_trunc('hour', ts) b, count(*), sum(qty) FROM z GROUP BY 1 ORDER BY 1",
    );
    assert_eq!(after, before, "state must survive a clean restart");

    // Writes still work after the restart (schema tokens round-tripped).
    ok(
        &engine,
        "INSERT INTO z VALUES ('2026-07-01 03:00:00+00', 'S3', 9)",
    );
    let after_insert = rows(
        &engine,
        "SELECT date_trunc('hour', ts) b, count(*) FROM z GROUP BY 1 ORDER BY 1",
    );
    assert_ne!(after_insert, after, "post-restart INSERT must be visible");
    ok(&engine, "RESET TIME ZONE");
}
