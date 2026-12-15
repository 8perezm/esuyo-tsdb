//! IANA time zones: AT TIME ZONE / timezone() both directions,
//! SET/SHOW TIME ZONE, 3-arg date_trunc, zone-aligned SAMPLE BY.
//!
//! All expected values computed independently from the IANA rules
//! (America/New_York: EST = UTC-05, EDT = UTC-04; 2024 spring
//! forward Sun Mar 10 02:00 -> 03:00, fall back Sun Nov 3 02:00 ->
//! 01:00), with PostgreSQL's DST resolution: ambiguous wall times
//! take the pre-transition offset (first occurrence), nonexistent
//! wall times take the pre-transition offset (landing after the gap).

use esuyo_tsdb::{Engine, QueryResult, SqlType};
use tempfile::tempdir;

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

fn one(engine: &Engine, sql: &str) -> String {
    rows(engine, sql)[0][0]
        .clone()
        .unwrap_or_else(|| panic!("NULL result for {sql}"))
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

#[test]
fn at_time_zone_both_directions() {
    let e = Engine::in_memory();
    // Plain timestamp (wall) AT TIME ZONE -> timestamptz instant,
    // rendered in the UTC session zone.
    for (sql, want) in [
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'America/New_York'",
            "2024-01-15 17:00:00.000000+00",
        ),
        (
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AT TIME ZONE 'America/New_York'",
            "2024-07-15 16:00:00.000000+00",
        ),
        // timezone() function form, same direction.
        (
            "SELECT timezone('America/New_York', TIMESTAMP '2024-01-15 12:00:00')",
            "2024-01-15 17:00:00.000000+00",
        ),
        // Reverse: timestamptz AT TIME ZONE -> plain wall timestamp.
        (
            "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00' AT TIME ZONE 'America/New_York'",
            "2024-01-15 12:00:00.000000",
        ),
        (
            "SELECT timezone('America/New_York', TIMESTAMPTZ '2024-01-15 17:00:00+00')",
            "2024-01-15 12:00:00.000000",
        ),
        // Round trip is the identity on wall times.
        (
            "SELECT (TIMESTAMP '2024-06-01 10:00:00' AT TIME ZONE 'Europe/London') \
             AT TIME ZONE 'Europe/London'",
            "2024-06-01 10:00:00.000000",
        ),
        // Fixed-offset zone and the Etc/GMT sign-flipped zone agree.
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE '+05:30'",
            "2024-01-15 06:30:00.000000+00",
        ),
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'Etc/GMT-5'",
            "2024-01-15 07:00:00.000000+00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Result types: wall -> tstz, tstz -> wall.
    match ok(
        &e,
        "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'UTC'",
    ) {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::TimestampTz]),
        other => panic!("unexpected {other:?}"),
    }
    match ok(
        &e,
        "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00' AT TIME ZONE 'UTC'",
    ) {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Timestamp]),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn at_time_zone_dst_gap_and_overlap_pg_rules() {
    let e = Engine::in_memory();
    for (sql, want) in [
        // Nonexistent 02:30 on spring-forward day: read as EST (-05),
        // i.e. 07:30 UTC (wall then reads 03:30 EDT).
        (
            "SELECT TIMESTAMP '2024-03-10 02:30:00' AT TIME ZONE 'America/New_York'",
            "2024-03-10 07:30:00.000000+00",
        ),
        // Ambiguous 01:30 on fall-back day: first occurrence, EDT (-04)
        // => 05:30 UTC, not 06:30 UTC.
        (
            "SELECT TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York'",
            "2024-11-03 05:30:00.000000+00",
        ),
        // Gap edges: last valid EST second and first valid EDT second.
        (
            "SELECT TIMESTAMP '2024-03-10 01:59:59' AT TIME ZONE 'America/New_York'",
            "2024-03-10 06:59:59.000000+00",
        ),
        (
            "SELECT TIMESTAMP '2024-03-10 03:00:00' AT TIME ZONE 'America/New_York'",
            "2024-03-10 07:00:00.000000+00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Unknown zone is an error naming the zone as not recognized.
    let err = e
        .execute("SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'No/Such_Zone'")
        .expect_err("unknown zone must fail");
    assert!(
        err.to_string().contains("not recognized"),
        "unknown-zone error should say not recognized: {err}"
    );
    // NULL propagates.
    assert_eq!(
        rows(
            &e,
            "SELECT NULL::timestamptz AT TIME ZONE 'America/New_York'"
        ),
        vec![row(&[None])]
    );
}

#[test]
fn set_time_zone_session_semantics() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "America/New_York");
    // Explicit-offset tstz renders in the session zone.
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'"),
        "2024-01-15 12:00:00.000000-05"
    );
    // Offset-less tstz text reads in the session zone.
    assert_eq!(
        one(&e, "SELECT '2024-01-15 12:00:00'::timestamptz"),
        "2024-01-15 12:00:00.000000-05"
    );
    // extract on tstz uses the session zone; plain timestamp unaffected.
    assert_eq!(
        one(
            &e,
            "SELECT extract(hour FROM TIMESTAMPTZ '2024-01-15 17:00:00+00')"
        ),
        "12"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(hour FROM TIMESTAMP '2024-01-15 17:00:00')"
        ),
        "17"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone FROM TIMESTAMPTZ '2024-01-15 17:00:00+00')"
        ),
        "-18000"
    );
    // SET timezone = ... long form and RESET restore UTC rendering.
    ok(&e, "SET timezone = 'UTC'");
    assert_eq!(one(&e, "SHOW timezone"), "UTC");
    ok(&e, "SET TIME ZONE 'America/New_York'");
    ok(&e, "RESET TIME ZONE");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'"),
        "2024-01-15 17:00:00.000000+00"
    );
    // Unknown zone at SET time is rejected.
    let err = e
        .execute("SET TIME ZONE 'No/Such_Zone'")
        .expect_err("SET with unknown zone must fail");
    assert!(
        err.to_string().contains("not recognized"),
        "SET error should say not recognized: {err}"
    );
}

#[test]
fn date_trunc_three_arg_in_zone() {
    let e = Engine::in_memory();
    for (sql, want) in [
        // NY local midnight 2024-01-15 = 05:00 UTC.
        (
            "SELECT date_trunc('day', TIMESTAMPTZ '2024-01-15 17:30:00+00', 'America/New_York')",
            "2024-01-15 05:00:00.000000+00",
        ),
        // 2024-03-31 23:30 UTC is Apr 1 01:30 CEST in Berlin; the
        // April local month starts Mar 31 22:00 UTC.
        (
            "SELECT date_trunc('month', TIMESTAMPTZ '2024-03-31 23:30:00+00', 'Europe/Berlin')",
            "2024-03-31 22:00:00.000000+00",
        ),
        // 2-arg date_trunc on tstz uses the session zone (UTC here).
        (
            "SELECT date_trunc('day', TIMESTAMPTZ '2024-01-15 17:30:00+00')",
            "2024-01-15 00:00:00.000000+00",
        ),
        // Plain timestamp with explicit zone truncates the wall clock.
        (
            "SELECT date_trunc('day', TIMESTAMP '2024-01-15 17:30:00', 'America/New_York')",
            "2024-01-15 00:00:00.000000",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

fn seed_ticks(e: &Engine) {
    ok(e, "CREATE TABLE ticks (ts TIMESTAMP, v LONG)");
    ok(
        e,
        "INSERT INTO ticks VALUES \
         ('2024-03-10 04:30:00', 1), \
         ('2024-03-10 06:00:00', 2), \
         ('2024-03-10 07:30:00', 3), \
         ('2024-03-11 03:30:00', 4), \
         ('2024-03-11 05:00:00', 5), \
         ('2024-11-03 04:30:00', 6), \
         ('2024-11-03 06:30:00', 7), \
         ('2024-11-04 04:30:00', 8), \
         ('2024-11-04 05:30:00', 9)",
    );
}

#[test]
fn sample_by_time_zone_dst_days() {
    let e = Engine::in_memory();
    seed_ticks(&e);
    // ACLING TO CALENDAR (default) in America/New_York: the local day
    // of 2024-03-10 is 23h (05:00Z Mar 10 .. 04:00Z Mar 11) and of
    // 2024-11-03 is 25h (04:00Z Nov 3 .. 05:00Z Nov 4). Bucket labels
    // are the bucket-start instant (UTC ns), like UTC SAMPLE BY.
    let got = rows(
        &e,
        "SELECT ts, COUNT(*), SUM(v) FROM ticks \
         SAMPLE BY 1d TIME ZONE 'America/New_York' ORDER BY ts",
    );
    assert_eq!(
        got,
        vec![
            // Mar 9 local (row at Mar 10 04:30Z = Mar 9 23:30 EST).
            row(&[Some("2024-03-09 05:00:00.000000"), Some("1"), Some("1")]),
            // Mar 10 local, 23-hour day: 06:00Z, 07:30Z, Mar 11 03:30Z.
            row(&[Some("2024-03-10 05:00:00.000000"), Some("3"), Some("9")]),
            // Mar 11 local: Mar 11 05:00Z = 01:00 EDT.
            row(&[Some("2024-03-11 04:00:00.000000"), Some("1"), Some("5")]),
            // Nov 3 local, 25-hour day: 04:30Z (00:30 EDT), 06:30Z
            // (01:30 EST, second occurrence), Nov 4 04:30Z (23:30 EST).
            row(&[Some("2024-11-03 04:00:00.000000"), Some("3"), Some("21")]),
            // Nov 4 local: Nov 4 05:30Z = 00:30 EST.
            row(&[Some("2024-11-04 05:00:00.000000"), Some("1"), Some("9")]),
        ]
    );
    // The same query without a zone uses UTC days (unchanged path).
    let utc = rows(
        &e,
        "SELECT ts, COUNT(*) FROM ticks SAMPLE BY 1d ORDER BY ts",
    );
    assert_eq!(
        utc[0],
        row(&[Some("2024-03-10 00:00:00.000000"), Some("3")]),
        "UTC bucketing must be unaffected: {utc:?}"
    );
    // Unknown SAMPLE BY zone is rejected at parse/plan time.
    let err = e
        .execute("SELECT ts, COUNT(*) FROM ticks SAMPLE BY 1d TIME ZONE 'No/Such_Zone'")
        .expect_err("unknown SAMPLE BY zone must fail");
    assert!(
        err.to_string().contains("not recognized"),
        "SAMPLE BY zone error should say not recognized: {err}"
    );
    // Empty table: no buckets, no panic.
    ok(&e, "CREATE TABLE empty_ticks (ts TIMESTAMP, v LONG)");
    assert!(rows(
        &e,
        "SELECT ts, COUNT(*) FROM empty_ticks SAMPLE BY 1d TIME ZONE 'America/New_York'"
    )
    .is_empty());
}

#[test]
fn timestamptz_column_and_now_unchanged() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE m (ts TIMESTAMP, at TIMESTAMPTZ, v LONG)");
    ok(
        &e,
        "INSERT INTO m VALUES \
         ('2024-01-15 00:00:00', '2024-01-15 12:00:00+02', 1), \
         ('2024-01-15 01:00:00', NULL, 2)",
    );
    assert_eq!(
        rows(&e, "SELECT at, at::timestamp FROM m ORDER BY v"),
        vec![
            row(&[
                Some("2024-01-15 10:00:00.000000+00"),
                Some("2024-01-15 10:00:00.000000"),
            ]),
            row(&[None, None]),
        ]
    );
    // Column type survives as TIMESTAMPTZ in the result schema.
    match ok(&e, "SELECT at FROM m") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::TimestampTz]),
        other => panic!("unexpected {other:?}"),
    }
    // Comparisons treat tstz text with offsets as instants.
    assert_eq!(
        rows(
            &e,
            "SELECT v FROM m WHERE at = TIMESTAMPTZ '2024-01-15 10:00:00+00'"
        ),
        vec![row(&[Some("1")])]
    );
    assert_eq!(
        one(&e, "SELECT max(at) FROM m"),
        "2024-01-15 10:00:00.000000+00"
    );
    // `timestamp with time zone` spelling is accepted too.
    ok(
        &e,
        "CREATE TABLE m2 (ts TIMESTAMP, at TIMESTAMP WITH TIME ZONE)",
    );
    // now()/current_timestamp keep their plain TIMESTAMP type.
    assert_eq!(
        one(&e, "SELECT pg_typeof(now())"),
        "timestamp without time zone"
    );
    assert_eq!(
        one(&e, "SELECT pg_typeof(current_timestamp)"),
        "timestamp without time zone"
    );
}

#[test]
fn timestamptz_column_persists_on_disk() {
    let dir = tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    seed_ticks(&e);
    ok(&e, "CREATE TABLE z (ts TIMESTAMP, at TIMESTAMPTZ, v LONG)");
    ok(
        &e,
        "INSERT INTO z VALUES \
         ('2024-03-10 00:00:00', '2024-03-10 07:30:00+00', 1), \
         ('2024-03-10 01:00:00', '2024-11-03 05:30:00+00', 2)",
    );
    assert_eq!(
        rows(&e, "SELECT at FROM z ORDER BY v"),
        vec![
            row(&[Some("2024-03-10 07:30:00.000000+00")]),
            row(&[Some("2024-11-03 05:30:00.000000+00")]),
        ]
    );
    drop(e);
    let e2 = Engine::open(dir.path()).expect("reopen disk engine");
    match ok(&e2, "SELECT at FROM z ORDER BY v") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::TimestampTz]);
            assert_eq!(
                rs.to_text_rows(),
                vec![
                    row(&[Some("2024-03-10 07:30:00.000000+00")]),
                    row(&[Some("2024-11-03 05:30:00.000000+00")]),
                ]
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    // Writes still work after reopen (schema tokens round-tripped).
    ok(
        &e2,
        "INSERT INTO z VALUES ('2024-03-11 00:00:00', '2024-03-11 12:00:00+00', 3)",
    );
    assert_eq!(one(&e2, "SELECT COUNT(*) FROM z"), "3");
}

#[test]
fn timestamptz_column_updates_and_patch_overlay() {
    // Disk UPDATEs on a TIMESTAMPTZ column: the second UPDATE reads the
    // first one's patch overlay, RETURNING reports the new instant,
    // and untouched rows keep their values across reopen.
    let dir = tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    ok(&e, "CREATE TABLE z (ts TIMESTAMP, at TIMESTAMPTZ, v LONG)");
    ok(
        &e,
        "INSERT INTO z VALUES \
         ('2024-01-01 00:00:00', '2024-01-01 12:00:00+00', 1), \
         ('2024-01-01 01:00:00', '2024-01-01 13:00:00+00', 2)",
    );
    ok(&e, "UPDATE z SET at = at + interval '1 day' WHERE v = 1");
    assert_eq!(
        rows(
            &e,
            "UPDATE z SET at = at + interval '2 hours' WHERE v = 1 RETURNING at"
        ),
        vec![row(&[Some("2024-01-02 14:00:00.000000+00")])]
    );
    drop(e);
    let e2 = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(
        rows(&e2, "SELECT at FROM z ORDER BY v"),
        vec![
            row(&[Some("2024-01-02 14:00:00.000000+00")]),
            row(&[Some("2024-01-01 13:00:00.000000+00")]),
        ]
    );
}
