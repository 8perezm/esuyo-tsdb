//! IANA time zones: AT TIME ZONE / timezone() both directions,
//! SET/SHOW TIME ZONE, 3-arg date_trunc, zone-aligned SAMPLE BY.
//!
//! All expected values computed independently from the IANA rules
//! (America/New_York: EST = UTC-05, EDT = UTC-04; 2024 spring
//! forward Sun Mar 10 02:00 -> 03:00, fall back Sun Nov 3 02:00 ->
//! 01:00), with PostgreSQL's DST resolution
//! oracle-verified): ambiguous wall times take the
//! post-transition offset (second/standard occurrence),
//! nonexistent wall times take the pre-transition offset (landing
//! after the gap).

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
            "2024-01-15 17:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AT TIME ZONE 'America/New_York'",
            "2024-07-15 16:00:00+00",
        ),
        // timezone() function form, same direction.
        (
            "SELECT timezone('America/New_York', TIMESTAMP '2024-01-15 12:00:00')",
            "2024-01-15 17:00:00+00",
        ),
        // Reverse: timestamptz AT TIME ZONE -> plain wall timestamp.
        (
            "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00' AT TIME ZONE 'America/New_York'",
            "2024-01-15 12:00:00",
        ),
        (
            "SELECT timezone('America/New_York', TIMESTAMPTZ '2024-01-15 17:00:00+00')",
            "2024-01-15 12:00:00",
        ),
        // Round trip is the identity on wall times.
        (
            "SELECT (TIMESTAMP '2024-06-01 10:00:00' AT TIME ZONE 'Europe/London') \
             AT TIME ZONE 'Europe/London'",
            "2024-06-01 10:00:00",
        ),
        // Bare `±HH:MM` zone names are POSIX-signed (inverted,
        // wall 12:00 at -05:30 is 17:30 UTC. ISO literals
        // like `12:00:00+05:30` stay east (different rule).
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE '+05:30'",
            "2024-01-15 17:30:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'Etc/GMT-5'",
            "2024-01-15 07:00:00+00",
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
            "2024-03-10 07:30:00+00",
        ),
        // Ambiguous 01:30 on fall-back day: PG picks the second
        // occurrence, EST (-05) => 06:30 UTC.
        (
            "SELECT TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York'",
            "2024-11-03 06:30:00+00",
        ),
        // Gap edges: last valid EST second and first valid EDT second.
        (
            "SELECT TIMESTAMP '2024-03-10 01:59:59' AT TIME ZONE 'America/New_York'",
            "2024-03-10 06:59:59+00",
        ),
        (
            "SELECT TIMESTAMP '2024-03-10 03:00:00' AT TIME ZONE 'America/New_York'",
            "2024-03-10 07:00:00+00",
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
        "2024-01-15 12:00:00-05"
    );
    // Offset-less tstz text reads in the session zone.
    assert_eq!(
        one(&e, "SELECT '2024-01-15 12:00:00'::timestamptz"),
        "2024-01-15 12:00:00-05"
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
    // SET timezone =... long form and RESET restore UTC rendering.
    ok(&e, "SET timezone = 'UTC'");
    assert_eq!(one(&e, "SHOW timezone"), "UTC");
    ok(&e, "SET TIME ZONE 'America/New_York'");
    ok(&e, "RESET TIME ZONE");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'"),
        "2024-01-15 17:00:00+00"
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
            "2024-01-15 05:00:00+00",
        ),
        // 2024-03-31 23:30 UTC is Apr 1 01:30 CEST in Berlin; the
        // April local month starts Mar 31 22:00 UTC.
        (
            "SELECT date_trunc('month', TIMESTAMPTZ '2024-03-31 23:30:00+00', 'Europe/Berlin')",
            "2024-03-31 22:00:00+00",
        ),
        // 2-arg date_trunc on tstz uses the session zone (UTC here).
        (
            "SELECT date_trunc('day', TIMESTAMPTZ '2024-01-15 17:30:00+00')",
            "2024-01-15 00:00:00+00",
        ),
        // Plain timestamp with explicit zone (#638 class, PG 18.7
        // oracle): the wall time reads in the named zone and the
        // result is timestamptz — NY midnight 2024-01-15 = 05:00 UTC.
        // (Was `2024-01-15 00:00:00` plain: the pre-fix truncation
        // discarded the zone conversion.)
        (
            "SELECT date_trunc('day', TIMESTAMP '2024-01-15 17:30:00', 'America/New_York')",
            "2024-01-15 05:00:00+00",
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
    // of 2024-03-10 is 23h (05:00Z Mar 10.. 04:00Z Mar 11) and of
    // 2024-11-03 is 25h (04:00Z Nov 3.. 05:00Z Nov 4). Bucket labels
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
            row(&[Some("2024-03-09 05:00:00"), Some("1"), Some("1")]),
            // Mar 10 local, 23-hour day: 06:00Z, 07:30Z, Mar 11 03:30Z.
            row(&[Some("2024-03-10 05:00:00"), Some("3"), Some("9")]),
            // Mar 11 local: Mar 11 05:00Z = 01:00 EDT.
            row(&[Some("2024-03-11 04:00:00"), Some("1"), Some("5")]),
            // Nov 3 local, 25-hour day: 04:30Z (00:30 EDT), 06:30Z
            // (01:30 EST, second occurrence), Nov 4 04:30Z (23:30 EST).
            row(&[Some("2024-11-03 04:00:00"), Some("3"), Some("21")]),
            // Nov 4 local: Nov 4 05:30Z = 00:30 EST.
            row(&[Some("2024-11-04 05:00:00"), Some("1"), Some("9")]),
        ]
    );
    // The same query without a zone uses UTC days (unchanged path).
    let utc = rows(
        &e,
        "SELECT ts, COUNT(*) FROM ticks SAMPLE BY 1d ORDER BY ts",
    );
    assert_eq!(
        utc[0],
        row(&[Some("2024-03-10 00:00:00"), Some("3")]),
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
            row(&[Some("2024-01-15 10:00:00+00"), Some("2024-01-15 10:00:00"),]),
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
    assert_eq!(one(&e, "SELECT max(at) FROM m"), "2024-01-15 10:00:00+00");
    // `timestamp with time zone` spelling is accepted too.
    ok(
        &e,
        "CREATE TABLE m2 (ts TIMESTAMP, at TIMESTAMP WITH TIME ZONE)",
    );
    // now/current_timestamp are timestamptz (PG typing);
    // they previously planned as plain TIMESTAMP, which made the
    // funnel re-read the absolute instant as session-zone wall
    // time on ingest into timestamptz columns.
    assert_eq!(
        one(&e, "SELECT pg_typeof(now())"),
        "timestamp with time zone"
    );
    assert_eq!(
        one(&e, "SELECT pg_typeof(current_timestamp)"),
        "timestamp with time zone"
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
            row(&[Some("2024-03-10 07:30:00+00")]),
            row(&[Some("2024-11-03 05:30:00+00")]),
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
                    row(&[Some("2024-03-10 07:30:00+00")]),
                    row(&[Some("2024-11-03 05:30:00+00")]),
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
        vec![row(&[Some("2024-01-02 14:00:00+00")])]
    );
    drop(e);
    let e2 = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(
        rows(&e2, "SELECT at FROM z ORDER BY v"),
        vec![
            row(&[Some("2024-01-02 14:00:00+00")]),
            row(&[Some("2024-01-01 13:00:00+00")]),
        ]
    );
}

#[test]
fn update_nontemporal_and_temporal_assignment_casts() {
    // A non-temporal SET expression must not be altered by the
    // temporal assignment cast, a TIMESTAMP literal assigned to a
    // TIMESTAMPTZ column must convert through the session zone, and
    // an identity USING rewrite must keep the stored instants.
    let dir = tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    ok(&e, "SET TIME ZONE 'America/New_York'");
    ok(
        &e,
        "CREATE TABLE u (id LONG, ts TIMESTAMPTZ, ts2 TIMESTAMPTZ, n LONG)",
    );
    ok(
        &e,
        "INSERT INTO u VALUES \
         (1, '2024-01-01 12:00:00+00', '2024-02-01 12:00:00+00', 10), \
         (2, '2024-06-15 12:00:00+00', '2024-02-02 12:00:00+00', 20), \
         (3, '2024-03-01 12:00:00+00', NULL, 30)",
    );
    ok(&e, "UPDATE u SET n = n + 1");
    assert_eq!(
        rows(&e, "SELECT n FROM u ORDER BY id"),
        vec![row(&[Some("11")]), row(&[Some("21")]), row(&[Some("31")]),]
    );
    // June in New York is EDT (UTC-4): wall 12:00 stores as 16:00Z.
    // (ts2, not the designated ts, so the UPDATE is permitted.)
    ok(
        &e,
        "UPDATE u SET ts2 = TIMESTAMP '2024-06-15 12:00:00' WHERE id = 1",
    );
    assert_eq!(
        one(&e, "SELECT ts2 FROM u WHERE id = 1"),
        "2024-06-15 12:00:00-04"
    );
    // No-match update leaves every value untouched.
    ok(
        &e,
        "UPDATE u SET n = n + 100, ts2 = TIMESTAMP '2000-01-01 00:00:00' WHERE id = 99",
    );
    assert_eq!(one(&e, "SELECT n FROM u WHERE id = 2"), "21");
    assert_eq!(rows(&e, "SELECT ts2 FROM u WHERE id = 3"), vec![vec![None]]);
    // Identity USING rewrite on an unpatched table keeps the
    // wall values (temporal ALTER semantics are covered by the
    // schema-alter suites; here only the instant must survive).
    ok(
        &e,
        "CREATE TABLE a (id LONG, x TIMESTAMPTZ, ts2 TIMESTAMPTZ)",
    );
    ok(
        &e,
        "INSERT INTO a VALUES (1, '2024-01-01 00:00:00+00', '2024-06-15 12:00:00+00'), \
         (2, '2024-01-02 00:00:00+00', NULL)",
    );
    ok(
        &e,
        "ALTER TABLE a ALTER COLUMN ts2 TYPE TIMESTAMPTZ USING ts2",
    );
    assert_eq!(one(&e, "SELECT count(*) FROM a"), "2");
    assert_eq!(rows(&e, "SELECT ts2 FROM a WHERE id = 2"), vec![vec![None]]);
}

#[test]
fn update_assignment_temporal_hoist_cases() {
    // The UPDATE assignment cast is decided once per assignment
    // from the planned source type and the target column; these
    // cases pin the outcome for every decision branch (skip,
    // wall-to-utc, generic) so a wrong per-assignment decision
    // changes at least one row here. Expected values are the
    // pre-hoist semantics: a CASE keeps its planned source type,
    // and a bare text literal is parsed into the target column
    // type downstream of the assignment cast.
    let dir = tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    ok(&e, "SET TIME ZONE 'America/New_York'");
    ok(
        &e,
        "CREATE TABLE u (id LONG, ts TIMESTAMPTZ, ts2 TIMESTAMPTZ, \
         plain TIMESTAMP, d DATE, n LONG, v DOUBLE)",
    );
    ok(
        &e,
        "INSERT INTO u VALUES \
         (1, '2024-01-01 12:00:00+00', '2024-02-01 12:00:00+00', \
          '2024-06-15 12:00:00', '2024-03-10', 10, 1.5), \
         (2, '2024-06-15 12:00:00+00', '2024-02-02 12:00:00+00', \
          '2024-01-01 12:00:00', '2024-06-15', 20, 2.5), \
         (3, '2024-03-01 12:00:00+00', '2024-02-03 12:00:00+00', \
          '2024-03-01 12:00:00', '2024-01-01', 30, 3.5)",
    );
    // Constant TIMESTAMP literal into TIMESTAMPTZ, every row:
    // June wall time in New York is EDT (UTC-4).
    ok(&e, "UPDATE u SET ts2 = TIMESTAMP '2024-06-15 12:00:00'");
    assert_eq!(
        rows(&e, "SELECT ts2 FROM u ORDER BY id"),
        vec![
            row(&[Some("2024-06-15 12:00:00-04")]),
            row(&[Some("2024-06-15 12:00:00-04")]),
            row(&[Some("2024-06-15 12:00:00-04")]),
        ]
    );
    // Column-to-column, plain TIMESTAMP into TIMESTAMPTZ (varying
    // wall values convert through the session zone).
    ok(&e, "UPDATE u SET ts2 = plain WHERE id = 2");
    assert_eq!(
        one(&e, "SELECT ts2 FROM u WHERE id = 2"),
        "2024-01-01 12:00:00-05"
    );
    // Column-to-column, TIMESTAMPTZ into TIMESTAMPTZ (identity:
    // the stored instant is preserved, not re-read as wall time).
    ok(&e, "UPDATE u SET ts2 = ts WHERE id = 1");
    assert_eq!(
        one(&e, "SELECT ts2 FROM u WHERE id = 1"),
        "2024-01-01 07:00:00-05"
    );
    // A text literal that parses as a timestamp: the cast leaves
    // it alone and the target column parses it in the session zone.
    ok(&e, "UPDATE u SET ts2 = '2024-06-15 12:00:00' WHERE id = 1");
    assert_eq!(
        one(&e, "SELECT ts2 FROM u WHERE id = 1"),
        "2024-06-15 12:00:00-04"
    );
    // NULL into a temporal column stays NULL.
    ok(&e, "UPDATE u SET ts2 = NULL WHERE id = 2");
    assert_eq!(rows(&e, "SELECT ts2 FROM u WHERE id = 2"), vec![vec![None]]);
    // CASE whose planned type is TIMESTAMPTZ: the instant branch
    // keeps its instant (12:00Z reads 07:00 in New York in
    // January) and the TIMESTAMP branch keeps the planned-type
    // (instant) reading, exactly as before the hoist.
    ok(
        &e,
        "UPDATE u SET ts2 = CASE WHEN n >= 20 \
         THEN TIMESTAMP '2024-06-15 12:00:00' WHEN n >= 10 THEN ts ELSE NULL END",
    );
    assert_eq!(
        rows(&e, "SELECT ts2 FROM u ORDER BY id"),
        vec![
            row(&[Some("2024-01-01 07:00:00-05")]),
            row(&[Some("2024-06-15 08:00:00-04")]),
            row(&[Some("2024-06-15 08:00:00-04")]),
        ]
    );
    // CASE planned as TIMESTAMP (literal and NULL branches): the
    // wall value converts through the session zone.
    ok(
        &e,
        "UPDATE u SET ts2 = CASE WHEN n >= 30 \
         THEN TIMESTAMP '2024-01-15 12:00:00' ELSE NULL END",
    );
    assert_eq!(
        rows(&e, "SELECT ts2 FROM u ORDER BY id"),
        vec![
            vec![None],
            vec![None],
            row(&[Some("2024-01-15 12:00:00-05")]),
        ]
    );
    // TIMESTAMPTZ column into a plain TIMESTAMP column reads the
    // session-zone wall time (January: UTC-5).
    ok(&e, "UPDATE u SET plain = ts WHERE id = 1");
    assert_eq!(
        one(&e, "SELECT plain FROM u WHERE id = 1"),
        "2024-01-01 07:00:00"
    );
    // TIMESTAMP literal into DATE keeps the calendar day; a
    // TIMESTAMPTZ column into DATE converts through the zone
    // first (12:00Z is 08:00 the same day in New York in June).
    ok(
        &e,
        "UPDATE u SET d = TIMESTAMP '2024-06-15 15:30:00' WHERE id = 1",
    );
    assert_eq!(one(&e, "SELECT d FROM u WHERE id = 1"), "2024-06-15");
    ok(&e, "UPDATE u SET d = ts WHERE id = 2");
    assert_eq!(one(&e, "SELECT d FROM u WHERE id = 2"), "2024-06-15");
    // Non-temporal assignments are untouched by the cast.
    ok(&e, "UPDATE u SET v = v + 1");
    assert_eq!(
        rows(&e, "SELECT v FROM u ORDER BY id"),
        vec![
            row(&[Some("2.5")]),
            row(&[Some("3.5")]),
            row(&[Some("4.5")]),
        ]
    );
    ok(&e, "UPDATE u SET n = n + 1 WHERE id = 3");
    assert_eq!(one(&e, "SELECT n FROM u WHERE id = 3"), "31");
}

// ---------------------------------------------------------------------------
// Time-zone defect regressions.
// Each test names the defect it pins.
// ---------------------------------------------------------------------------

#[test]
fn dst_rules_continue_past_2099() {
    // Defect #1: offsets froze at the end-2099 value for every year
    // >= 2100. Spot checks either side of the boundary first (UTC
    // session), then the full monthly zoneinfo vector table
    // (tests/tz_2100_offsets.txt: 30 zones x every month 2100..=2200
    // at the 15th 12:00 UTC, offsets from Python zoneinfo).
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    for (sql, want) in [
        (
            "SELECT TIMESTAMP '2099-06-15 12:00:00' AT TIME ZONE 'America/New_York'",
            "2099-06-15 16:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2100-06-15 12:00:00' AT TIME ZONE 'America/New_York'",
            "2100-06-15 16:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2100-01-15 12:00:00' AT TIME ZONE 'America/New_York'",
            "2100-01-15 17:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2100-06-15 12:00:00' AT TIME ZONE 'Europe/London'",
            "2100-06-15 11:00:00+00",
        ),
        // Lord Howe: +11:00 DST in January, +10:30 standard in July.
        (
            "SELECT TIMESTAMP '2100-01-15 12:00:00' AT TIME ZONE 'Australia/Lord_Howe'",
            "2100-01-15 01:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2100-07-15 12:00:00' AT TIME ZONE 'Australia/Lord_Howe'",
            "2100-07-15 01:30:00+00",
        ),
        // Chatham: +13:45 DST in January.
        (
            "SELECT TIMESTAMP '2100-01-15 12:00:00' AT TIME ZONE 'Pacific/Chatham'",
            "2100-01-14 22:15:00+00",
        ),
        // 2200 stays on the recurring rules too.
        (
            "SELECT TIMESTAMP '2200-06-15 12:00:00' AT TIME ZONE 'America/New_York'",
            "2200-06-15 16:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2200-01-15 12:00:00' AT TIME ZONE 'Europe/London'",
            "2200-01-15 12:00:00+00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }

    let data = include_str!("tz_2100_offsets.txt");
    let mut zones_checked = 0;
    for line in data.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (zone, offs) = line.split_once('\t').expect("vector line has a tab");
        let expected: Vec<i64> = offs
            .split(',')
            .map(|s| s.trim().parse().expect("vector offset"))
            .collect();
        assert_eq!(expected.len(), 101 * 12, "{zone} vector length");
        ok(&e, &format!("SET TIME ZONE '{zone}'"));
        let mut idx = 0;
        for year in 2100..=2200 {
            let cols: Vec<String> = (1..=12)
                .map(|m| {
                    format!("extract(timezone FROM TIMESTAMPTZ '{year}-{m:02}-15 12:00:00+00')")
                })
                .collect();
            let got = rows(&e, &format!("SELECT {}", cols.join(", ")));
            for m in 1..=12 {
                assert_eq!(
                    got[0][m - 1].as_deref(),
                    Some(expected[idx].to_string()).as_deref(),
                    "{zone} {year}-{m:02}-15 12:00Z offset"
                );
                idx += 1;
            }
        }
        zones_checked += 1;
    }
    assert_eq!(zones_checked, 30, "vector table covers 30 zones");
    ok(&e, "SET TIME ZONE 'UTC'");
}

fn seed_mp(e: &Engine, clustered: bool) {
    // SEAL requires a CLUSTER BY column; the disk variant seals both
    // dates to force the sealed-partition scan paths.
    let cluster = if clustered { " CLUSTER BY (sym)" } else { "" };
    ok(
        e,
        &format!("CREATE TABLE mp (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE){cluster}"),
    );
    ok(
        e,
        "INSERT INTO mp VALUES \
         ('2024-11-03 05:30:00', TIMESTAMPTZ '2024-11-03 05:30:00+00', 'A', 2), \
         ('2024-02-10 05:30:00', TIMESTAMPTZ '2024-02-10 05:30:00+00', 'A', 4)",
    );
}

fn assert_mp_session_zone(e: &Engine) {
    ok(e, "SET TIME ZONE 'America/New_York'");
    // Defect #2: scans spanning both day partitions (no pruning on
    // the designated column) must evaluate TIMESTAMPTZ columns in
    // the session zone, exactly like the pruned single-partition
    // forms.
    assert_eq!(
        one(e, "SELECT (tz)::text FROM mp WHERE px = 2"),
        "2024-11-03 01:30:00-04"
    );
    assert_eq!(
        one(e, "SELECT extract(hour FROM tz) FROM mp WHERE px = 2"),
        "1"
    );
    assert_eq!(
        one(
            e,
            "SELECT (date_trunc('day', tz))::text FROM mp WHERE px = 2"
        ),
        "2024-11-03 00:00:00-04"
    );
    assert_eq!(
        one(
            e,
            "SELECT COUNT(*) FROM mp WHERE (tz)::text LIKE '2024-11-03 01:%'"
        ),
        "1"
    );
    // The February partition (EST) renders too.
    assert_eq!(
        one(e, "SELECT (tz)::text FROM mp WHERE px = 4"),
        "2024-02-10 00:30:00-05"
    );
    assert_eq!(
        one(e, "SELECT extract(hour FROM tz) FROM mp WHERE px = 4"),
        "0"
    );
    ok(e, "SET TIME ZONE 'UTC'");
    // And the stored instants are untouched by display zone games.
    assert_eq!(
        one(e, "SELECT (tz)::text FROM mp WHERE px = 2"),
        "2024-11-03 05:30:00+00"
    );
}

#[test]
fn multi_partition_scan_uses_session_zone_memory() {
    let e = Engine::in_memory();
    seed_mp(&e, false);
    assert_mp_session_zone(&e);
}

#[test]
fn multi_partition_scan_uses_session_zone_disk() {
    let dir = tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    seed_mp(&e, true);
    ok(&e, "SEAL TABLE mp FOR DATE '2024-11-03'");
    ok(&e, "SEAL TABLE mp FOR DATE '2024-02-10'");
    assert_mp_session_zone(&e);
}

#[test]
fn sample_by_fall_back_repeated_hour_not_merged() {
    // Defect #3: 2024-11-03 America/New_York repeats 01:00-02:00
    // (EDT then EST). Rows every 30 min, 04:00Z..08:30Z, must make
    // two distinct 01:00 buckets labelled by start instant.
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE sb (ts TIMESTAMP, sym SYMBOL, px DOUBLE)");
    ok(
        &e,
        "INSERT INTO sb VALUES \
         ('2024-11-03 04:00:00','A',1),('2024-11-03 04:30:00','A',1),\
         ('2024-11-03 05:00:00','A',1),('2024-11-03 05:30:00','A',1),\
         ('2024-11-03 06:00:00','A',1),('2024-11-03 06:30:00','A',1),\
         ('2024-11-03 07:00:00','A',1),('2024-11-03 07:30:00','A',1),\
         ('2024-11-03 08:00:00','A',1),('2024-11-03 08:30:00','A',1)",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ts, COUNT(*) FROM sb SAMPLE BY 1h TIME ZONE 'America/New_York' ORDER BY ts"
        ),
        vec![
            row(&[Some("2024-11-03 04:00:00"), Some("2")]),
            row(&[Some("2024-11-03 05:00:00"), Some("2")]),
            row(&[Some("2024-11-03 06:00:00"), Some("2")]),
            row(&[Some("2024-11-03 07:00:00"), Some("2")]),
            row(&[Some("2024-11-03 08:00:00"), Some("2")]),
        ]
    );
    // Sub-hour buckets split the repeated hour the same way.
    let got = rows(
        &e,
        "SELECT ts, COUNT(*) FROM sb SAMPLE BY 30m TIME ZONE 'America/New_York' ORDER BY ts",
    );
    assert_eq!(got.len(), 10, "30m fall buckets: {got:?}");
    assert!(got.iter().all(|r| r[1].as_deref() == Some("1")), "{got:?}");
    assert_eq!(got[2][0].as_deref(), Some("2024-11-03 05:00:00"));
    assert_eq!(got[4][0].as_deref(), Some("2024-11-03 06:00:00"));

    // FILL across the repeated hour: rows only in the first 01:00
    // (05:30Z) and the 02:00 EST bucket (07:30Z); the synthesised
    // bucket is the second 01:00, labelled 06:00Z.
    ok(&e, "CREATE TABLE fh (ts TIMESTAMP, px LONG)");
    ok(
        &e,
        "INSERT INTO fh VALUES ('2024-11-03 05:30:00', 0), ('2024-11-03 07:30:00', 10)",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ts, SUM(px), COUNT(*) FROM fh \
             SAMPLE BY 1h TIME ZONE 'America/New_York' FILL(NULL) ORDER BY ts"
        ),
        vec![
            row(&[Some("2024-11-03 05:00:00"), Some("0"), Some("1")]),
            row(&[Some("2024-11-03 06:00:00"), None, Some("0")]),
            row(&[Some("2024-11-03 07:00:00"), Some("10"), Some("1")]),
        ]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ts, SUM(px) FROM fh \
             SAMPLE BY 1h TIME ZONE 'America/New_York' FILL(LINEAR) ORDER BY ts"
        ),
        vec![
            row(&[Some("2024-11-03 05:00:00"), Some("0")]),
            row(&[Some("2024-11-03 06:00:00"), Some("5")]),
            row(&[Some("2024-11-03 07:00:00"), Some("10")]),
        ]
    );
}

#[test]
fn sample_by_spring_forward_fill_keeps_short_day() {
    // Defect #4: the 23-hour local day 2024-03-10 in New York must
    // appear as a FILL bucket between Mar 9 and Mar 11.
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE sp (ts TIMESTAMP, sym SYMBOL, px LONG)");
    ok(
        &e,
        "INSERT INTO sp VALUES ('2024-03-09 17:00:00','A',1), ('2024-03-11 16:00:00','A',3)",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ts, SUM(px), COUNT(*) FROM sp \
             SAMPLE BY 1d TIME ZONE 'America/New_York' FILL(NULL) ORDER BY ts"
        ),
        vec![
            row(&[Some("2024-03-09 05:00:00"), Some("1"), Some("1")]),
            row(&[Some("2024-03-10 05:00:00"), None, Some("0")]),
            row(&[Some("2024-03-11 04:00:00"), Some("3"), Some("1")]),
        ]
    );
    // LINEAR interpolates in bucket steps: the missing day is the
    // midpoint (step 1 of 2), not step 1 of (47h / 24h truncated).
    assert_eq!(
        rows(
            &e,
            "SELECT ts, SUM(px) FROM sp \
             SAMPLE BY 1d TIME ZONE 'America/New_York' FILL(LINEAR) ORDER BY ts"
        ),
        vec![
            row(&[Some("2024-03-09 05:00:00"), Some("1")]),
            row(&[Some("2024-03-10 05:00:00"), Some("2")]),
            row(&[Some("2024-03-11 04:00:00"), Some("3")]),
        ]
    );
    // Hourly buckets across the spring gap synthesise exactly one
    // bucket for the 03:00 EDT hour — no phantom 02:00 bucket.
    ok(&e, "CREATE TABLE sph (ts TIMESTAMP, px LONG)");
    ok(
        &e,
        "INSERT INTO sph VALUES ('2024-03-10 06:30:00', 2), ('2024-03-10 08:30:00', 4)",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ts, SUM(px), COUNT(*) FROM sph \
             SAMPLE BY 1h TIME ZONE 'America/New_York' FILL(NULL) ORDER BY ts"
        ),
        vec![
            row(&[Some("2024-03-10 06:00:00"), Some("2"), Some("1")]),
            row(&[Some("2024-03-10 07:00:00"), None, Some("0")]),
            row(&[Some("2024-03-10 08:00:00"), Some("4"), Some("1")]),
        ]
    );
}

#[test]
fn sample_by_align_first_with_zone_uses_absolute_spacing() {
    // Defect #7: ALIGN TO FIRST OBSERVATION + TIME ZONE buckets in
    // absolute instant space from the anchor (05:35Z), so the
    // spring-forward hour does not shift later buckets.
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE al (ts TIMESTAMP, px LONG)");
    ok(
        &e,
        "INSERT INTO al VALUES \
         ('2024-03-10 05:35:00',1),('2024-03-10 06:05:00',1),\
         ('2024-03-10 06:35:00',1),('2024-03-10 07:05:00',1),\
         ('2024-03-10 07:35:00',1)",
    );
    let want = vec![
        row(&[Some("2024-03-10 05:35:00"), Some("2")]),
        row(&[Some("2024-03-10 06:35:00"), Some("2")]),
        row(&[Some("2024-03-10 07:35:00"), Some("1")]),
    ];
    assert_eq!(
        rows(
            &e,
            "SELECT ts, COUNT(*) FROM al \
             SAMPLE BY 1h ALIGN TO FIRST OBSERVATION TIME ZONE 'America/New_York' ORDER BY ts"
        ),
        want
    );
    // The non-zoned align-first form agrees (regression guard).
    assert_eq!(
        rows(
            &e,
            "SELECT ts, COUNT(*) FROM al \
             SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts"
        ),
        want
    );
}

#[test]
fn date_trunc_extended_units() {
    // Defect #12: microseconds/milliseconds/decade/century/millennium.
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT date_trunc('milliseconds', TIMESTAMP '2024-01-15 12:00:00.123456')",
            "2024-01-15 12:00:00.123",
        ),
        (
            "SELECT date_trunc('microseconds', TIMESTAMP '2024-01-15 12:00:00.123456')",
            "2024-01-15 12:00:00.123456",
        ),
        (
            "SELECT date_trunc('millisecond', TIMESTAMP '2024-01-15 12:00:00.123999')",
            "2024-01-15 12:00:00.123",
        ),
        (
            "SELECT date_trunc('decade', TIMESTAMP '2024-01-15 12:00:00')",
            "2020-01-01 00:00:00",
        ),
        (
            "SELECT date_trunc('century', TIMESTAMP '2024-01-15 12:00:00')",
            "2001-01-01 00:00:00",
        ),
        (
            "SELECT date_trunc('millennium', TIMESTAMP '2024-01-15 12:00:00')",
            "2001-01-01 00:00:00",
        ),
        (
            "SELECT date_trunc('decades', TIMESTAMP '1999-06-15 12:00:00')",
            "1990-01-01 00:00:00",
        ),
        (
            "SELECT date_trunc('milliseconds', TIMESTAMPTZ '2024-01-15 17:00:00.123456+00')",
            "2024-01-15 17:00:00.123+00",
        ),
        // Zoned decade start: 2020-01-01 00:00 EST = 05:00Z.
        (
            "SELECT date_trunc('decade', TIMESTAMPTZ '2024-01-15 17:30:00+00', 'America/New_York')",
            "2020-01-01 05:00:00+00",
        ),
        (
            "SELECT date_trunc('centuries', TIMESTAMPTZ '2024-01-15 17:30:00+00')",
            "2001-01-01 00:00:00+00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Bad zone is an error on plain TIMESTAMP too (documented
    // extension: zone validates even though it has no effect).
    let err = e
        .execute("SELECT date_trunc('day', TIMESTAMP '2024-01-15 12:00:00', 'No/Such_Zone')")
        .expect_err("bad zone on plain timestamp must fail");
    assert!(err.to_string().contains("not recognized"), "{err}");
    let err = e
        .execute("SELECT date_trunc('day', TIMESTAMPTZ '2024-01-15 12:00:00+00', 'No/Such_Zone')")
        .expect_err("bad zone on timestamptz must fail");
    assert!(err.to_string().contains("not recognized"), "{err}");
    // Unknown unit still fails.
    assert!(e
        .execute("SELECT date_trunc('fortnight', TIMESTAMP '2024-01-15 12:00:00')")
        .is_err());
}

#[test]
fn extract_timezone_hour_and_minute() {
    // Defect #13: timezone_hour / timezone_minute of the session
    // offset (truncation toward zero for negative offsets).
    let e = Engine::in_memory();
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_hour FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "0"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_minute FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "0"
    );
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_hour FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "-4"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_minute FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "0"
    );
    ok(&e, "SET TIME ZONE 'Asia/Kolkata'");
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_hour FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "5"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_minute FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "30"
    );
    ok(&e, "SET TIME ZONE 'Asia/Kathmandu'");
    assert_eq!(
        one(
            &e,
            "SELECT date_part('timezone_hour', TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "5"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_part('timezone_minute', TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "45"
    );
    // Negative half-hour offset (St John's DST = -02:30): trunc
    // toward zero, so hour -2 and minute -30.
    ok(&e, "SET TIME ZONE 'America/St_Johns'");
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_hour FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "-2"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone_minute FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "-30"
    );
    ok(&e, "SET TIME ZONE 'UTC'");
}

#[test]
fn pg_typeof_temporal_types() {
    // Defect #14: pg_typeof answered from the planned type.
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT pg_typeof(TIME '06:00:00')",
            "time without time zone",
        ),
        (
            "SELECT pg_typeof('06:00:00'::time)",
            "time without time zone",
        ),
        (
            "SELECT pg_typeof(TIMESTAMPTZ '2024-01-15 12:00:00+00')",
            "timestamp with time zone",
        ),
        (
            "SELECT pg_typeof('2024-01-15'::timestamptz)",
            "timestamp with time zone",
        ),
        ("SELECT pg_typeof(DATE '2024-01-15')", "date"),
        ("SELECT pg_typeof('2024-01-15'::date)", "date"),
        (
            "SELECT pg_typeof(TIMESTAMP '2024-01-15 12:00:00')",
            "timestamp without time zone",
        ),
        ("SELECT pg_typeof(interval '1 day')", "interval"),
        ("SELECT pg_typeof(NULL)", "unknown"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Column-typed arguments keep their declared types.
    ok(
        &e,
        "CREATE TABLE tt14 (ts TIMESTAMP, t TIME, z TIMESTAMPTZ, d DATE)",
    );
    ok(
        &e,
        "INSERT INTO tt14 VALUES ('2024-01-15 00:00:00', '06:00:00', '2024-01-15 12:00:00+00', '2024-01-15')",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT pg_typeof(t), pg_typeof(z), pg_typeof(d), pg_typeof(ts) FROM tt14"
        ),
        vec![row(&[
            Some("time without time zone"),
            Some("timestamp with time zone"),
            Some("date"),
            Some("timestamp without time zone"),
        ])]
    );
}

#[test]
fn zone_abbreviations_aliases_and_whitespace() {
    // Defects #15/#21: PG abbreviations are fixed offsets (checked
    // before IANA names), link names resolve, padded names fail,
    // Factory is offset 0, localtime stays rejected (no OS tzdata
    // by design — see USER-GUIDE).
    let e = Engine::in_memory();
    for (sql, want) in [
        // explicit 'CET' is the fixed +01 abbreviation, even in
        // July (the DST-aware IANA zone only applies to SET TIME ZONE).
        (
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AT TIME ZONE 'CET'",
            "2024-07-15 11:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'CET'",
            "2024-01-15 11:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'EDT'",
            "2024-01-15 16:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AT TIME ZONE 'EST'",
            "2024-07-15 17:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AT TIME ZONE 'BST'",
            "2024-07-15 11:00:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AT TIME ZONE 'IST'",
            "2024-07-15 10:00:00+00",
        ),
        // Link names chrono-tz spells differently.
        (
            "SELECT TIMESTAMP '2024-06-15 12:00:00' AT TIME ZONE 'Pacific/Chatham_Islands'",
            "2024-06-14 23:15:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'Pacific/Chatham_Islands'",
            "2024-01-14 22:15:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'Asia/Calcutta'",
            "2024-01-15 06:30:00+00",
        ),
        (
            "SELECT TIMESTAMP '2024-07-15 12:00:00' AT TIME ZONE 'Factory'",
            "2024-07-15 12:00:00+00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    for bad in [
        "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE ' America/New_York'",
        "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'America/New_York '",
        "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'No/Such'",
    ] {
        let err = e.execute(bad).expect_err("must reject");
        assert!(err.to_string().contains("not recognized"), "{bad}: {err}");
    }
}

#[test]
fn asof_and_latest_on_timestamptz_designated() {
    // Defect #18: TIMESTAMPTZ-designated tables work in ASOF JOIN
    // and LATEST ON like plain TIMESTAMP ones.
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE alz (tz TIMESTAMPTZ, sym SYMBOL, px LONG)");
    ok(
        &e,
        "INSERT INTO alz VALUES \
         ('2024-01-15 10:00:00+00','A',1), ('2024-01-15 11:00:00+00','A',2)",
    );
    ok(
        &e,
        "CREATE TABLE arz (tz TIMESTAMPTZ, sym SYMBOL, bid LONG)",
    );
    ok(
        &e,
        "INSERT INTO arz VALUES \
         ('2024-01-15 09:00:00+00','A',10), ('2024-01-15 10:30:00+00','A',20)",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT t.px, q.bid FROM alz t ASOF JOIN arz q ON t.sym = q.sym ORDER BY t.px"
        ),
        vec![row(&[Some("1"), Some("10")]), row(&[Some("2"), Some("20")])]
    );
    assert_eq!(
        rows(&e, "SELECT tz, px FROM alz LATEST ON tz PARTITION BY sym"),
        vec![row(&[Some("2024-01-15 11:00:00+00"), Some("2")])]
    );
    // Non-timestamp LATEST ON columns still fail.
    assert!(e
        .execute("SELECT tz, px FROM alz LATEST ON px PARTITION BY sym")
        .is_err());
}

#[test]
fn set_time_zone_interval_form_and_canonical_show() {
    // Defect #20 (embedded half; transactional rollback is pgwire
    // session state, covered in src/pg/mod.rs unit tests and
    // tests/pg_protocol.rs): canonical SHOW spelling and the
    // INTERVAL form.
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'asia/kolkata'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "Asia/Kolkata");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00+00'"),
        "2024-01-15 17:30:00+05:30"
    );
    ok(&e, "SET TIME ZONE INTERVAL '5 hours'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "<+05>-05");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00+00'"),
        "2024-01-15 17:00:00+05"
    );
    ok(&e, "SET TIME ZONE INTERVAL '-5 hours -30 minutes'");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00+00'"),
        "2024-01-15 06:30:00-05:30"
    );
    // Months and out-of-range offsets are refused, leaving the
    // previous zone in place.
    assert!(e.execute("SET TIME ZONE INTERVAL '1 month'").is_err());
    assert!(e.execute("SET TIME ZONE INTERVAL '20 hours'").is_err());
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00+00'"),
        "2024-01-15 06:30:00-05:30"
    );
    ok(&e, "RESET TIME ZONE");
}

// ---------------------------------------------------------------------------
// review regressions
// ---------------------------------------------------------------------------

/// N1: `GROUP BY sym, date_trunc('day', tstz)` on a TIMESTAMPTZ
/// designated column must group by session-zone days with a
/// timestamptz bucket column — not by zoneless SAMPLE BY buckets.
#[test]
fn n1_group_by_date_trunc_timestamptz_designated() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE m (ts TIMESTAMPTZ, sym SYMBOL, v DOUBLE)");
    ok(&e, "SET TIME ZONE 'America/New_York'");
    // 02:00Z = Jan 14 21:00 EST (previous NY day); 12:00Z = Jan 15
    // 07:00 EST. UTC-day grouping would merge them into one bucket.
    ok(
        &e,
        "INSERT INTO m VALUES \
         (TIMESTAMPTZ '2024-01-15 02:00:00+00', 'A', 1), \
         (TIMESTAMPTZ '2024-01-15 12:00:00+00', 'A', 2)",
    );
    match ok(
        &e,
        "SELECT date_trunc('day', ts) AS d, count(*) FROM m GROUP BY sym, d ORDER BY d",
    ) {
        QueryResult::Rows(rs) => {
            assert_eq!(
                rs.column_types[0],
                SqlType::TimestampTz,
                "bucket column must be timestamptz (OID 1184)"
            );
            let got = rs.to_text_rows();
            assert_eq!(
                got,
                vec![
                    row(&[Some("2024-01-14 00:00:00-05"), Some("1")]),
                    row(&[Some("2024-01-15 00:00:00-05"), Some("1")]),
                ],
                "NY-day buckets expected"
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    ok(&e, "RESET TIME ZONE");
}

/// N16: date_trunc picks the occurrence of an ambiguous wall time
/// that is not after the instant (01:30 EST -> 01:00 EST, not EDT).
#[test]
fn n16_date_trunc_repeated_hour_occurrence() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('hour', TIMESTAMPTZ '2024-11-03 01:30:00-05')"
        ),
        "2024-11-03 01:00:00-05"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('hour', TIMESTAMPTZ '2024-11-03 01:30:00-04')"
        ),
        "2024-11-03 01:00:00-04"
    );
    // GROUP BY must keep the two fall-back hours as two buckets.
    ok(&e, "CREATE TABLE fb (ts TIMESTAMPTZ, v DOUBLE)");
    ok(
        &e,
        "INSERT INTO fb VALUES \
         (TIMESTAMPTZ '2024-11-03 05:30:00+00', 1), \
         (TIMESTAMPTZ '2024-11-03 06:30:00+00', 2)",
    );
    let got = rows(
        &e,
        "SELECT date_trunc('hour', ts) AS h, count(*) FROM fb GROUP BY h ORDER BY h",
    );
    assert_eq!(
        got,
        vec![
            row(&[Some("2024-11-03 01:00:00-04"), Some("1")]),
            row(&[Some("2024-11-03 01:00:00-05"), Some("1")]),
        ]
    );
    ok(&e, "RESET TIME ZONE");
}

/// N2: offset-less text into a TIMESTAMPTZ designated column reads in
/// the session zone — bare literal, cast, typed literal (fast INSERT
/// shapes included).
#[test]
fn n2_insert_offsetless_into_timestamptz_designated() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t2 (ts TIMESTAMPTZ, v DOUBLE) PARTITION BY DAY(ts)",
    );
    ok(&e, "SET TIME ZONE 'America/New_York'");
    ok(&e, "INSERT INTO t2 VALUES ('2024-01-15 12:00:00', 1)");
    ok(
        &e,
        "INSERT INTO t2 VALUES ('2024-01-15 12:00:00'::timestamptz, 2)",
    );
    ok(
        &e,
        "INSERT INTO t2 VALUES (TIMESTAMPTZ '2024-01-15 12:00:00', 3)",
    );
    ok(&e, "RESET TIME ZONE");
    let got = rows(&e, "SELECT ts::text, v FROM t2 ORDER BY v");
    assert_eq!(
        got,
        vec![
            row(&[Some("2024-01-15 17:00:00+00"), Some("1")]),
            row(&[Some("2024-01-15 17:00:00+00"), Some("2")]),
            row(&[Some("2024-01-15 17:00:00+00"), Some("3")]),
        ],
        "all three insert shapes must store 12:00 EST = 17:00Z"
    );
}

/// N15: DATE = TIMESTAMPTZ compares at session-zone midnight.
#[test]
fn n15_date_equals_timestamptz_session_midnight() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(
            &e,
            "SELECT DATE '2024-01-15' = TIMESTAMPTZ '2024-01-15 05:00:00+00'"
        ),
        "t"
    );
    assert_eq!(
        one(
            &e,
            "SELECT DATE '2024-01-15' = TIMESTAMPTZ '2024-01-15 00:00:00+00'"
        ),
        "f"
    );
    assert_eq!(
        one(&e, "SELECT (DATE '2024-01-15')::timestamptz::text"),
        "2024-01-15 00:00:00-05"
    );
    ok(&e, "RESET TIME ZONE");
}

/// N6: to_json/to_jsonb render temporal values in PostgreSQL forms.
#[test]
fn n6_to_json_temporal_forms() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    for (sql, want) in [
        (
            "SELECT to_json(TIMESTAMPTZ '2024-01-15 17:00:00+00')",
            "\"2024-01-15T12:00:00-05:00\"",
        ),
        (
            "SELECT to_jsonb(TIMESTAMPTZ '2024-01-15 17:00:00+00')",
            "\"2024-01-15T12:00:00-05:00\"",
        ),
        ("SELECT to_json(DATE '2024-01-15')", "\"2024-01-15\""),
        ("SELECT to_json(TIME '06:30:15')", "\"06:30:15\""),
        (
            "SELECT to_json(TIMESTAMP '2024-01-15 12:00:00')",
            "\"2024-01-15T12:00:00\"",
        ),
        (
            "SELECT jsonb_build_object('t', TIMESTAMPTZ '2024-01-15 17:00:00+00')",
            "{\"t\": \"2024-01-15T12:00:00-05:00\"}",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    ok(&e, "RESET TIME ZONE");
}

/// N7 + N13: array element OIDs and typed element rendering.
#[test]
fn n7_array_agg_temporal_types_and_rendering() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    match ok(&e, "SELECT array_agg(TIMESTAMPTZ '2024-01-15 17:00:00+00')") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::Array(1185)]);
            assert_eq!(
                rs.to_text_rows()[0][0].as_deref(),
                Some("{\"2024-01-15 12:00:00-05\"}")
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    match ok(&e, "SELECT array_agg(DATE '2024-01-15')") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::Array(1182)]);
            assert_eq!(rs.to_text_rows()[0][0].as_deref(), Some("{2024-01-15}"));
        }
        other => panic!("unexpected {other:?}"),
    }
    match ok(&e, "SELECT array_agg(TIME '01:02:03')") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::Array(1183)]);
            assert_eq!(rs.to_text_rows()[0][0].as_deref(), Some("{01:02:03}"));
        }
        other => panic!("unexpected {other:?}"),
    }
    match ok(&e, "SELECT array_agg(INTERVAL '1 day')") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::Array(1187)]);
            assert_eq!(rs.to_text_rows()[0][0].as_deref(), Some("{\"1 day\"}"));
        }
        other => panic!("unexpected {other:?}"),
    }
    // N13: ARRAY[...] constructor and ::elem[] casts.
    match ok(&e, "SELECT ARRAY[DATE '2024-01-15', DATE '2024-01-16']") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::Array(1182)]);
            assert_eq!(
                rs.to_text_rows()[0][0].as_deref(),
                Some("{2024-01-15,2024-01-16}")
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(one(&e, "SELECT '2024-01-15'::date[]"), "{2024-01-15}");
    assert_eq!(one(&e, "SELECT ARRAY[1,2]::text[]"), "{1,2}");
    assert_eq!(
        one(&e, "SELECT ARRAY[TIMESTAMPTZ '2024-01-15 17:00:00+00']"),
        "{\"2024-01-15 12:00:00-05\"}"
    );
    ok(&e, "RESET TIME ZONE");
}

/// N12: generate_series over timestamptz — typed rows, zone-wall
/// day steps, absolute hour steps across the repeated hour.
#[test]
fn n12_generate_series_timestamptz() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    match ok(
        &e,
        "SELECT generate_series(TIMESTAMPTZ '2024-03-09 12:00:00-05', \
         TIMESTAMPTZ '2024-03-11 12:00:00-04', INTERVAL '1 day')",
    ) {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_types, vec![SqlType::TimestampTz]);
            assert_eq!(
                rs.to_text_rows(),
                vec![
                    row(&[Some("2024-03-09 12:00:00-05")]),
                    row(&[Some("2024-03-10 12:00:00-04")]),
                    row(&[Some("2024-03-11 12:00:00-04")]),
                ]
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    let got = rows(
        &e,
        "SELECT generate_series(TIMESTAMPTZ '2024-11-03 00:30:00-04', \
         TIMESTAMPTZ '2024-11-03 03:30:00-05', INTERVAL '1 hour')",
    );
    assert_eq!(
        got,
        vec![
            row(&[Some("2024-11-03 00:30:00-04")]),
            row(&[Some("2024-11-03 01:30:00-04")]),
            row(&[Some("2024-11-03 01:30:00-05")]),
            row(&[Some("2024-11-03 02:30:00-05")]),
            row(&[Some("2024-11-03 03:30:00-05")]),
        ],
        "hourly steps are absolute, including the repeated hour (inclusive end)"
    );
    ok(&e, "RESET TIME ZONE");
}

/// N17: decade/century/millennium/julian extract parts.
#[test]
fn n17_extract_decade_century_millennium_julian() {
    let e = Engine::in_memory();
    assert_eq!(
        one(&e, "SELECT extract(decade FROM DATE '2024-06-15')"),
        "202"
    );
    assert_eq!(
        one(&e, "SELECT extract(century FROM DATE '2024-06-15')"),
        "21"
    );
    assert_eq!(
        one(&e, "SELECT extract(millennium FROM DATE '2024-06-15')"),
        "3"
    );
    // PG julian is midnight-based: DATE 2024-01-15 is
    // JD 2460325 exactly, noon is 2460325.5.
    let jd = one(
        &e,
        "SELECT extract(julian FROM TIMESTAMP '2024-01-15 12:00:00')",
    );
    let jd: f64 = jd.parse().expect("julian float");
    assert!((jd - 2_460_325.5).abs() < 1e-6, "julian {jd}");
    assert_eq!(
        one(&e, "SELECT extract(decade FROM INTERVAL '15 years')"),
        "1"
    );
    assert_eq!(
        one(&e, "SELECT extract(century FROM INTERVAL '150 years')"),
        "1"
    );
}

/// N18: date_trunc/make_interval/age on intervals and timestamps.
#[test]
fn n18_interval_functions() {
    let e = Engine::in_memory();
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('year', INTERVAL '1 year 2 months 3 days 4 hours')"
        ),
        "1 year"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('month', INTERVAL '1 year 2 months 3 days')"
        ),
        "1 year 2 mons"
    );
    assert_eq!(
        one(&e, "SELECT make_interval(years => 1, days => 3)"),
        "1 year 3 days"
    );
    assert_eq!(
        one(&e, "SELECT make_interval(0,0,0,0,0,0,90.5)"),
        "00:01:30.5"
    );
    assert_eq!(
        one(
            &e,
            "SELECT age(TIMESTAMP '2024-03-15', TIMESTAMP '2023-01-10')"
        ),
        "1 year 2 mons 5 days"
    );
    assert_eq!(
        one(
            &e,
            "SELECT age(TIMESTAMP '2023-01-10', TIMESTAMP '2024-03-15')"
        ),
        // postgres style: singular iff the signed value is exactly
        // 1, so -1 years is plural.
        "-1 years -2 mons -5 days"
    );
}

/// temporal casts follow PostgreSQL's `pg_cast`(;
/// main's wording): PostgreSQL has no TIME -> timestamp/timestamptz/date
/// cast (42846 cannot cast type time without time zone to...), so these
/// casts must error rather than anchor at 2000-01-01. The two casts PG
/// does allow (time -> interval, interval -> time) still work.
#[test]
fn time_casts_follow_pg_cast() {
    let e = Engine::in_memory();
    for sql in [
        "SELECT (TIME '12:30:00')::timestamp",
        "SELECT (TIME '12:30:00')::date",
        "SELECT (TIME '12:30:00')::timestamptz",
    ] {
        let err = e.execute(sql).expect_err(&format!("{sql} must error"));
        assert!(
            err.to_string().contains("cannot cast"),
            "{sql}: unexpected error {err}"
        );
    }
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert!(one(&e, "SELECT (TIME '12:30:00')::interval::text").contains("12:30:00"));
    assert_eq!(one(&e, "SELECT (interval '1 day')::time::text"), "00:00:00");
    ok(&e, "RESET TIME ZONE");
}

/// N20: RANGE window frames over a TIMESTAMPTZ ORDER BY.
#[test]
fn n20_range_frame_timestamptz() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE w (ts TIMESTAMPTZ, v LONG)");
    ok(
        &e,
        "INSERT INTO w VALUES \
         (TIMESTAMPTZ '2024-01-15 10:00:00+00', 1), \
         (TIMESTAMPTZ '2024-01-15 10:30:00+00', 1), \
         (TIMESTAMPTZ '2024-01-15 11:00:00+00', 1)",
    );
    let got = rows(
        &e,
        "SELECT sum(v) OVER (ORDER BY ts \
         RANGE BETWEEN INTERVAL '30 minutes' PRECEDING AND CURRENT ROW) FROM w",
    );
    assert_eq!(
        got,
        vec![row(&[Some("1")]), row(&[Some("2")]), row(&[Some("2")]),]
    );
}

/// N22: interval typmod field ranges mask the value.
#[test]
fn n22_interval_typmod_masks() {
    let e = Engine::in_memory();
    assert_eq!(one(&e, "SELECT INTERVAL '1 day' DAY"), "1 day");
    // PG keeps fields above the leading one (the day survives) and
    // truncates everything below the trailing field (seconds -> 00).
    assert_eq!(
        one(&e, "SELECT INTERVAL '1 day 2:03:04' HOUR TO MINUTE"),
        "1 day 02:03:00"
    );
    assert_eq!(
        one(&e, "SELECT '1 day 2 hours'::interval hour to minute"),
        "1 day 02:00:00"
    );
    assert_eq!(one(&e, "SELECT INTERVAL '1' DAY"), "1 day");
}

/// N23: generate_series/unnest row order is preserved (no rotation).
#[test]
fn n23_series_row_order_preserved() {
    let e = Engine::in_memory();
    let got = rows(&e, "SELECT * FROM generate_series(1, 10)");
    let vals: Vec<&str> = got.iter().map(|r| r[0].as_deref().unwrap()).collect();
    assert_eq!(
        vals,
        vec!["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"]
    );
    let got = rows(&e, "SELECT * FROM unnest(ARRAY[1,2,3,4,5,6,7,8,9,10])");
    let vals: Vec<&str> = got.iter().map(|r| r[0].as_deref().unwrap()).collect();
    assert_eq!(
        vals,
        vec!["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"]
    );
}

/// T1 (round 3): embedded 2026f tables — LMT-era offsets and the
/// post-2026 permanent-(-07) Vancouver rule.
#[test]
fn t1_embedded_tzdata_offsets() {
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT (TIMESTAMPTZ '1902-06-19 12:53:33+00' \
             AT TIME ZONE 'Europe/Amsterdam')::text",
            "1902-06-19 13:13:05",
        ),
        (
            "SELECT (TIMESTAMPTZ '1967-01-15 12:00:00+00' \
             AT TIME ZONE 'Atlantic/Reykjavik')::text",
            "1967-01-15 11:00:00",
        ),
        (
            "SELECT (TIMESTAMPTZ '1945-06-15 12:00:00+00' \
             AT TIME ZONE 'Europe/Oslo')::text",
            "1945-06-15 14:00:00",
        ),
        (
            "SELECT (TIMESTAMPTZ '2078-01-15 12:00:00+00' \
             AT TIME ZONE 'America/Vancouver')::text",
            "2078-01-15 05:00:00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

/// T2 (round 3): TIMESTAMPTZ PRIMARY KEY upsert in a non-UTC session
/// finds the existing row when one side is offset-less.
#[test]
fn t2_timestamptz_pk_upsert_non_utc() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE pkny (tz TIMESTAMPTZ PRIMARY KEY, sym SYMBOL, px DOUBLE)",
    );
    ok(&e, "SET TIME ZONE 'America/New_York'");
    ok(
        &e,
        "INSERT INTO pkny VALUES (TIMESTAMPTZ '2024-01-15 17:00:00+00', 'A', 1)",
    );
    ok(
        &e,
        "INSERT INTO pkny VALUES ('2024-01-15 12:00:00', 'B', 2) \
         ON CONFLICT (tz) DO UPDATE SET px = pkny.px + EXCLUDED.px",
    );
    assert_eq!(one(&e, "SELECT count(*) FROM pkny"), "1");
    assert_eq!(one(&e, "SELECT px::bigint FROM pkny"), "3");
    // Reverse order on a fresh table also conflicts.
    ok(&e, "DROP TABLE pkny");
    ok(
        &e,
        "CREATE TABLE pkny (tz TIMESTAMPTZ PRIMARY KEY, sym SYMBOL, px DOUBLE)",
    );
    ok(
        &e,
        "INSERT INTO pkny VALUES ('2024-01-15 12:00:00', 'A', 1)",
    );
    ok(
        &e,
        "INSERT INTO pkny VALUES (TIMESTAMPTZ '2024-01-15 17:00:00+00', 'B', 2) \
         ON CONFLICT (tz) DO UPDATE SET px = pkny.px + EXCLUDED.px",
    );
    assert_eq!(one(&e, "SELECT count(*) FROM pkny"), "1");
    assert_eq!(one(&e, "SELECT px::bigint FROM pkny"), "3");
    ok(&e, "SET TIME ZONE 'UTC'");
}

/// T5 (round 3): DATE +/- interval yields timestamp with the time
/// part kept (not truncated DATE).
#[test]
fn t5_date_plus_interval_is_timestamp() {
    let e = Engine::in_memory();
    assert_eq!(
        one(
            &e,
            "SELECT (DATE '2024-03-09' + INTERVAL '1 day 12:00:00')::text"
        ),
        "2024-03-10 12:00:00"
    );
    assert_eq!(
        one(&e, "SELECT (DATE '2024-03-09' + INTERVAL '12 hours')::text"),
        "2024-03-09 12:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT (DATE '2024-03-09' - INTERVAL '1 day 12:00:00')::text"
        ),
        "2024-03-07 12:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT (INTERVAL '1 day 12:00:00' + DATE '2024-03-09')::text"
        ),
        "2024-03-10 12:00:00"
    );
    match ok(&e, "SELECT DATE '2024-03-09' + INTERVAL '12 hours'") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Timestamp]),
        other => panic!("unexpected {other:?}"),
    }
    // DATE + integer still stays DATE.
    assert_eq!(
        one(&e, "SELECT (DATE '2024-03-09' + 1)::text"),
        "2024-03-10"
    );
}

/// T6 (round 3): TIMETZ is refused, never silently degraded to TIME.
#[test]
fn t6_timetz_refused() {
    let e = Engine::in_memory();
    assert!(
        e.execute("SELECT TIMETZ '06:30:15+05:30'").is_err(),
        "TIMETZ literal must be refused"
    );
    assert!(
        e.execute("CREATE TABLE ttz (tm TIMETZ, sym SYMBOL)")
            .is_err(),
        "TIMETZ column DDL must be refused"
    );
    assert!(
        e.execute("SELECT '06:30:15+05:30'::timetz").is_err(),
        "TIMETZ cast must be refused"
    );
}

/// T7 (round 3): percentile_cont over temporal columns interpolates
/// in the input type.
#[test]
fn t7_percentile_cont_temporal() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE med (tz TIMESTAMPTZ, ts TIMESTAMP, d DATE, px DOUBLE)",
    );
    ok(
        &e,
        "INSERT INTO med VALUES \
         (TIMESTAMPTZ '2024-01-15 12:00:00+00', '2024-01-15 12:00:00', DATE '2024-01-15', 1), \
         (TIMESTAMPTZ '2024-01-15 13:00:00+00', '2024-01-15 13:00:00', DATE '2024-01-16', 2), \
         (TIMESTAMPTZ '2024-01-15 14:00:00+00', '2024-01-15 14:00:00', DATE '2024-01-17', 100)",
    );
    assert_eq!(
        one(
            &e,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY tz) FROM med"
        ),
        "2024-01-15 13:00:00+00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY tz) FROM med"
        ),
        "2024-01-15 12:30:00+00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ts) FROM med"
        ),
        "2024-01-15 13:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY d) FROM med"
        ),
        "2024-01-16 00:00:00"
    );
    match ok(
        &e,
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY tz) FROM med",
    ) {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::TimestampTz]),
        other => panic!("unexpected {other:?}"),
    }
    // Numeric percentile_cont unchanged.
    assert_eq!(
        one(
            &e,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY px) FROM med"
        ),
        "2"
    );
}

/// T10/T13 (round 3): sql_standard compact interval signs, HH:MM
/// interval times, interval/interval ratio.
#[test]
fn t10_t13_interval_parsing_and_ratio() {
    let e = Engine::in_memory();
    assert_eq!(
        one(&e, "SELECT (INTERVAL '1-2 -3 -04:05:06')::text"),
        "1 year 2 mons -3 days -04:05:06"
    );
    assert_eq!(
        one(&e, "SELECT (INTERVAL '1-2 3 -04:05:06')::text"),
        "1 year 2 mons 3 days -04:05:06"
    );
    // Negative date fields flip the postgres time sign to `+`
    //.
    assert_eq!(
        one(&e, "SELECT (INTERVAL '1-2 -3 04:05:06')::text"),
        "1 year 2 mons -3 days +04:05:06"
    );
    assert_eq!(one(&e, "SELECT (INTERVAL '12:34')::text"), "12:34:00");
    assert_eq!(
        one(&e, "SELECT (INTERVAL '1 day 12:34')::text"),
        "1 day 12:34:00"
    );
    assert_eq!(
        one(&e, "SELECT (INTERVAL '1 day' / INTERVAL '1 hour') = 24"),
        "t"
    );
    assert!(
        e.execute("SELECT INTERVAL '1 day' / INTERVAL '0'").is_err(),
        "interval/zero must error"
    );
}

/// T3 (round 3): to_char renders timestamptz in the session zone,
/// matches codes case-insensitively, supports TZ/OF/TZH/TZM,
/// AM/PM, Day/Mon, Q/W/IW/IYYY/D/DDD/RM, FM and TH.
#[test]
fn t3_to_char_session_zone_and_codes() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'YYYY-MM-DD HH24:MI:SS')"
        ),
        "2024-01-15 12:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'yyyy-mm-dd hh24:mi:ss tz')"
        ),
        "2024-01-15 12:00:00 est"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'TZ OF TZH TZM')"
        ),
        // OF is ±HH when minutes/seconds are zero.
        "EST -05 -05 00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-01-15 17:00:00', 'Day Mon Q')"
        ),
        "Monday    Jan 1"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-01-15 17:00:00', 'FMDay FMMonth')"
        ),
        "Monday January"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-01-15 17:00:00', 'HH12:MI AM')"
        ),
        "05:00 PM"
    );
    assert_eq!(
        one(&e, "SELECT to_char(TIMESTAMP '2024-01-15 05:00:00', 'am')"),
        "am"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-01-15 17:00:00', 'DDD D W IW IYYY')"
        ),
        "015 2 3 03 2024"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-01-31 17:00:00', 'DDTH RM')"
        ),
        // RM is blank-padded to width 4.
        "31ST I   "
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-01-15 17:00:00', 'FMDDD rm')"
        ),
        "15 i   "
    );
    ok(&e, "SET TIME ZONE 'UTC'");
}

/// T4 (round 3): intervalstyle/datestyle validated at SET and
/// intervalstyle changes `::text` rendering.
#[test]
fn t4_intervalstyle_and_datestyle() {
    let e = Engine::in_memory();
    assert!(
        e.execute("SET intervalstyle = 'bogus'").is_err(),
        "bogus intervalstyle must be rejected"
    );
    assert!(
        e.execute("SET datestyle = 'bogus'").is_err(),
        "bogus datestyle must be rejected"
    );
    ok(&e, "SET intervalstyle = 'iso_8601'");
    assert_eq!(
        one(
            &e,
            "SELECT (INTERVAL '1 year 2 mons 3 days 04:05:06')::text"
        ),
        "P1Y2M3DT4H5M6S"
    );
    assert_eq!(one(&e, "SHOW intervalstyle"), "iso_8601");
    ok(&e, "SET intervalstyle = 'sql_standard'");
    assert_eq!(
        one(
            &e,
            "SELECT (INTERVAL '1 year 2 mons 3 days 04:05:06')::text"
        ),
        // sql_standard signed-full form when months mix with a
        // nonzero day/time field.
        "+1-2 +3 +4:05:06"
    );
    ok(&e, "SET intervalstyle = 'postgres_verbose'");
    assert_eq!(
        one(
            &e,
            "SELECT (INTERVAL '1 year 2 mons 3 days 04:05:06')::text"
        ),
        "@ 1 year 2 mons 3 days 4 hours 5 mins 6 secs"
    );
    ok(&e, "SET datestyle = 'SQL'");
    assert_eq!(one(&e, "SHOW datestyle"), "SQL, MDY");
    // Restore defaults on this thread.
    ok(&e, "SET intervalstyle = 'postgres'");
    ok(&e, "SET datestyle = 'ISO, MDY'");
    assert_eq!(
        one(
            &e,
            "SELECT (INTERVAL '1 year 2 mons 3 days 04:05:06')::text"
        ),
        "1 year 2 mons 3 days 04:05:06"
    );
}

/// T9 (round 3): time_bucket/xbar day buckets on timestamptz follow
/// the session zone, like date_trunc.
#[test]
fn t9_time_bucket_session_zone() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(
            &e,
            "SELECT time_bucket('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00')"
        ),
        "2024-11-03 00:00:00-04"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('day', TIMESTAMPTZ '2024-11-03 04:30:00+00')"
        ),
        "2024-11-03 00:00:00-04"
    );
    ok(&e, "SET TIME ZONE 'UTC'");
}

// ---------------------------------------------------------------------------
// Regressions checked against a PostgreSQL oracle.
// Expected values verified against a live PostgreSQL 18 oracle.
// ---------------------------------------------------------------------------

/// ambiguous wall times resolve to the second (standard)
/// occurrence in every DST zone shape, not just New York; gaps keep
/// the pre-transition offset.
#[test]
fn overlap_second_occurrence_all_zone_shapes() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    for (sql, want) in [
        // Dublin fall back 2024-10-27 01:30: IST(+01) then GMT(0);
        // PG picks GMT => 01:30Z.
        (
            "SELECT TIMESTAMP '2024-10-27 01:30:00' AT TIME ZONE 'Europe/Dublin'",
            "2024-10-27 01:30:00+00",
        ),
        // Dublin spring gap 2024-03-31 01:30: read as GMT => 01:30Z.
        (
            "SELECT TIMESTAMP '2024-03-31 01:30:00' AT TIME ZONE 'Europe/Dublin'",
            "2024-03-31 01:30:00+00",
        ),
        // Lord Howe half-hour overlap 2024-04-07 01:45: +11:00 then
        // +10:30; PG picks +10:30 => 2024-04-06 15:15Z.
        (
            "SELECT TIMESTAMP '2024-04-07 01:45:00' AT TIME ZONE 'Australia/Lord_Howe'",
            "2024-04-06 15:15:00+00",
        ),
        // London overlap 2024-10-27 01:30 => GMT instant 01:30Z.
        (
            "SELECT TIMESTAMP '2024-10-27 01:30:00' AT TIME ZONE 'Europe/London'",
            "2024-10-27 01:30:00+00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // tstz + 1 day landing in the overlap also picks the second
    // occurrence (EDT wall Nov 2 01:30 + 1 day -> EST Nov 3 01:30).
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(
            &e,
            "SELECT TIMESTAMPTZ '2024-11-02 01:30:00-04' + INTERVAL '1 day'"
        ),
        "2024-11-03 01:30:00-05"
    );
    ok(&e, "RESET TIME ZONE");
}

/// POSIX-signed zone names invert vs UTC; ISO literals stay
/// east; `±HHMM` zone names and `Z` are rejected.
#[test]
fn posix_zone_signs_and_literal_distinction() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    // AT TIME ZONE 'UTC+3' means offset -03 in PG.
    assert_eq!(
        one(
            &e,
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'UTC+3'"
        ),
        "2024-01-15 15:00:00+00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'UTC-3'"
        ),
        "2024-01-15 09:00:00+00"
    );
    // ISO literal keeps the written east offset.
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-01 00:00:00+05:30'"),
        "2023-12-31 18:30:00+00"
    );
    // SET/SHOW round-trips.
    ok(&e, "SET TIME ZONE 'utc+3'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "UTC+3");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00+00'"),
        "2024-01-15 09:00:00-03"
    );
    ok(&e, "SET TIME ZONE '+05:30'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "+05:30");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00+00'"),
        "2024-01-15 06:30:00-05:30"
    );
    ok(&e, "SET TIME ZONE '+05'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "<+05>-05");
    // Rejected forms leave the previous zone in place.
    assert!(e.execute("SET TIME ZONE '-0500'").is_err());
    assert!(e.execute("SET TIME ZONE 'Z'").is_err());
    assert_eq!(one(&e, "SHOW TIME ZONE"), "<+05>-05");
    ok(&e, "RESET TIME ZONE");
}

/// temporal to_char patterns PostgreSQL supports that ES used
/// to miss or mis-handle, plus PG's literal treatment of unknown
/// format words and its interval fake-tm restrictions.
#[test]
fn to_char_temporal_patterns() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    let ts = "TIMESTAMP '2024-06-15 13:30:45.123456'";
    for (fmt, want) in [
        ("Y,YYY", "2,024"),
        ("YYY YY Y", "024 24 4"),
        ("J", "2460477"),
        ("ID IW I", "6 24 4"),
        ("SSSS SSSSS", "48645 48645"),
        ("MS US", "123 123456"),
        ("A.M.", "P.M."),
        ("RM rm", "VI   vi  "),
        ("Epoch ZX Lorem", "Epoch ZX Lorem"),
        ("mOnTh", "mOnTh"),
        ("DDTh", "15Th"),
        ("SYYYY", "S2024"),
    ] {
        assert_eq!(
            one(&e, &format!("SELECT to_char({ts}, '{fmt}')")),
            want,
            "format {fmt}"
        );
    }
    // Plain timestamp: TZ empty, OF +00. Timestamptz in session
    // zone: abbrev + offset.
    assert_eq!(one(&e, &format!("SELECT to_char({ts}, 'TZ|OF')")), "|+00");
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMPTZ '2024-06-15 13:30:45+00', 'TZ OF TZH TZM')"
        ),
        "EDT -04 -04 00"
    );
    // DATE takes TZ/OF from the session zone at local midnight.
    assert_eq!(
        one(&e, "SELECT to_char(DATE '2024-06-15', 'TZ OF')"),
        "EDT -04"
    );
    ok(&e, "RESET TIME ZONE");
    // Interval fake-tm formatting + PG-invalid tokens (22007).
    assert_eq!(
        one(
            &e,
            "SELECT to_char(INTERVAL '1 year 2 mons 3 days 04:05:06.789', 'YYYY-MM-DD HH24:MI:SS.MS')"
        ),
        "0001-02-03 04:05:06.789"
    );
    assert!(e
        .execute("SELECT to_char(INTERVAL '1 day', 'MONTH')")
        .is_err());
    assert!(e.execute("SELECT to_char(INTERVAL '1 day', 'TZ')").is_err());
}

/// intervalstyle renderings across all four styles, checked
/// against the PG oracle matrices.
#[test]
fn intervalstyle_matrices() {
    let e = Engine::in_memory();
    ok(&e, "SET intervalstyle = 'sql_standard'");
    assert_eq!(
        one(&e, "SELECT (INTERVAL '1 day -2 hours')::text"),
        "+0-0 +1 -2:00:00"
    );
    assert_eq!(
        one(&e, "SELECT (INTERVAL '-1 day 2 hours')::text"),
        "-1 2:00:00"
    );
    ok(&e, "SET intervalstyle = 'iso_8601'");
    assert_eq!(
        one(&e, "SELECT (INTERVAL '-1 day -12 hours')::text"),
        "P-1DT-12H"
    );
    assert_eq!(one(&e, "SELECT (INTERVAL '0')::text"), "PT0S");
    ok(&e, "SET intervalstyle = 'postgres_verbose'");
    assert_eq!(
        one(
            &e,
            "SELECT (INTERVAL '-14 mons -3 days -4 hours -5 mins -6 secs')::text"
        ),
        "@ 1 year 2 mons 3 days 4 hours 5 mins 6 secs ago"
    );
    assert_eq!(one(&e, "SELECT (INTERVAL '0')::text"), "@ 0");
    ok(&e, "SET intervalstyle = 'postgres'");
    assert_eq!(one(&e, "SELECT (INTERVAL '-1 days')::text"), "-1 days");
    assert_eq!(
        one(&e, "SELECT (INTERVAL '-1 days 100 hours')::text"),
        "-1 days +100:00:00"
    );
    assert_eq!(one(&e, "SHOW intervalstyle"), "postgres");
}

/// PG julian is midnight-based; timestamptz extract reads the
/// session-zone wall clock (epoch stays the instant).
#[test]
fn julian_and_tstz_wall_extract() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    let jd: f64 = one(&e, "SELECT extract(julian FROM DATE '2024-01-15')")
        .parse()
        .unwrap();
    assert!((jd - 2_460_325.0).abs() < 1e-6, "date julian {jd}");
    let jd: f64 = one(
        &e,
        "SELECT extract(julian FROM TIMESTAMP '2024-01-15 12:00:00')",
    )
    .parse()
    .unwrap();
    assert!((jd - 2_460_325.5).abs() < 1e-6, "noon julian {jd}");
    ok(&e, "SET TIME ZONE 'America/New_York'");
    // 12:00Z is 07:00 EST wall => julian uses 07:00, epoch the instant.
    let jd: f64 = one(
        &e,
        "SELECT extract(julian FROM TIMESTAMPTZ '2024-01-15 12:00:00+00')",
    )
    .parse()
    .unwrap();
    assert!(
        (jd - (2_460_325.0 + 7.0 / 24.0)).abs() < 1e-6,
        "tstz julian {jd}"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(hour FROM TIMESTAMPTZ '2024-01-15 12:00:00+00')"
        ),
        "7"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(epoch FROM TIMESTAMPTZ '2024-01-15 12:00:00+00')"
        ),
        // PG18: extract() is numeric and renders the all-zero
        // fraction as `.000000` (verified on the 18.7 oracle).
        "1705320000.000000"
    );
    ok(&e, "RESET TIME ZONE");
}

/// per-row AT TIME ZONE over a column (the hot path) must give
/// the same answers as the literal form for every row.
#[test]
fn per_row_at_time_zone_column() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE walls (ts TIMESTAMP, v LONG)");
    ok(
        &e,
        "INSERT INTO walls VALUES \
         ('2024-01-15 12:00:00', 1), ('2024-07-15 12:00:00', 2), \
         ('2024-11-03 01:30:00', 3)",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ts AT TIME ZONE 'America/New_York' FROM walls ORDER BY v"
        ),
        vec![
            row(&[Some("2024-01-15 17:00:00+00")]),
            row(&[Some("2024-07-15 16:00:00+00")]),
            row(&[Some("2024-11-03 06:30:00+00")]),
        ]
    );
}

// ---------------------------------------------------------------------------
// Regressions checked against a PostgreSQL oracle.
// ---------------------------------------------------------------------------

#[test]
fn explicit_abbreviations_vs_session_zone() {
    // Explicit zone lookups check fixed PG abbreviations before IANA
    // zone names, so CET/EET/WET/MET are fixed offsets even in July;
    // SET TIME ZONE keeps the DST-aware IANA zone for those spellings.
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    for (zone, wall) in [
        ("CET", "2024-06-15 13:00:00"),
        ("cet", "2024-06-15 13:00:00"),
        ("EET", "2024-06-15 14:00:00"),
        ("WET", "2024-06-15 12:00:00"),
        ("MET", "2024-06-15 13:00:00"),
    ] {
        assert_eq!(
            one(
                &e,
                &format!("SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '{zone}'")
            ),
            wall,
            "explicit {zone}"
        );
    }
    // The same spellings in a session zone are DST-aware.
    ok(&e, "SET TIME ZONE 'CET'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "CET");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00'"),
        "2024-06-15 14:00:00+02"
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(timezone FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "7200"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMPTZ '2024-06-15 12:00:00+00', 'TZ OF HH24')"
        ),
        "CEST +02 14"
    );
    ok(&e, "RESET TIME ZONE");
}

#[test]
fn to_timestamp_overloads_return_timestamptz() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(&e, "SELECT pg_typeof(to_timestamp(0))::text"),
        "timestamp with time zone"
    );
    assert_eq!(one(&e, "SELECT to_timestamp(0)"), "1969-12-31 19:00:00-05");
    assert_eq!(
        one(
            &e,
            "SELECT pg_typeof(to_timestamp('2024-06-15 12:00', 'YYYY-MM-DD HH24:MI'))::text"
        ),
        "timestamp with time zone"
    );
    // The 2-arg wall time is read in the session zone.
    assert_eq!(
        one(
            &e,
            "SELECT to_timestamp('2024-06-15 12:00', 'YYYY-MM-DD HH24:MI')"
        ),
        "2024-06-15 12:00:00-04"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_timestamp('2024-06-15 12:00', 'YYYY-MM-DD HH24:MI') \
             AT TIME ZONE 'UTC'"
        ),
        "2024-06-15 16:00:00"
    );
    ok(&e, "RESET TIME ZONE");
}

#[test]
fn tzdata_aliases_and_case_insensitive_names() {
    let e = Engine::in_memory();
    for (input, shown) in [
        ("Zulu", "Zulu"),
        ("zulu", "Zulu"),
        ("Universal", "Universal"),
        ("universal", "Universal"),
        ("localtime", "localtime"),
        ("posixrules", "posixrules"),
    ] {
        ok(&e, &format!("SET TIME ZONE '{input}'"));
        assert_eq!(one(&e, "SHOW TIME ZONE"), shown, "SHOW for {input}");
    }
    ok(&e, "SET TIME ZONE 'zulu'");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00'"),
        "2024-06-15 12:00:00+00"
    );
    ok(&e, "SET TIME ZONE 'localtime'");
    assert_eq!(
        one(
            &e,
            "SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00', \
             extract(timezone FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')"
        ),
        "2024-06-15 12:00:00+00"
    );
    ok(&e, "SET TIME ZONE 'posixrules'");
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00'"),
        "2024-06-15 08:00:00-04"
    );
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00+00'"),
        "2024-01-15 07:00:00-05"
    );
    // `Z` is still refused as a session zone (PG 22023).
    let err = e.execute("SET TIME ZONE 'Z'").expect_err("Z rejected");
    assert!(err.to_string().contains("not recognized"), "{err}");
    ok(&e, "RESET TIME ZONE");

    // Explicit lookups accept Zulu/Universal/localtime/posixrules and Z,
    // and all tzdata zone names case-insensitively.
    for (zone, wall) in [
        ("Zulu", "2024-06-15 12:00:00"),
        ("universal", "2024-06-15 12:00:00"),
        ("localtime", "2024-06-15 12:00:00"),
        ("posixrules", "2024-06-15 08:00:00"),
        ("Z", "2024-06-15 12:00:00"),
        ("america/new_york", "2024-06-15 08:00:00"),
    ] {
        assert_eq!(
            one(
                &e,
                &format!("SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '{zone}'")
            ),
            wall,
            "explicit {zone}"
        );
    }
    ok(&e, "SET TIME ZONE 'america/new_york'");
    assert_eq!(one(&e, "SHOW TIME ZONE"), "America/New_York");
    ok(&e, "RESET TIME ZONE");
}

#[test]
fn make_timestamptz() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    assert_eq!(
        one(
            &e,
            "SELECT pg_typeof(make_timestamptz(2024, 1, 1, 0, 0, 0, 'UTC'))::text"
        ),
        "timestamp with time zone"
    );
    // Fall-back overlap resolves to the second (EST -05) occurrence.
    assert_eq!(
        one(
            &e,
            "SELECT make_timestamptz(2024, 11, 3, 1, 30, 0, 'America/New_York') \
             AT TIME ZONE 'UTC'"
        ),
        "2024-11-03 06:30:00"
    );
    // Explicit `'CET'` is the fixed +01 abbreviation in both seasons.
    assert_eq!(
        one(
            &e,
            "SELECT make_timestamptz(2024, 7, 1, 12, 0, 0, 'CET') AT TIME ZONE 'UTC'"
        ),
        "2024-07-01 11:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT make_timestamptz(2024, 1, 1, 0, 0, 0, 'CET') AT TIME ZONE 'UTC'"
        ),
        "2023-12-31 23:00:00"
    );
    // PG accepts '24:00:00' and second 60 as normalizing values.
    assert_eq!(
        one(
            &e,
            "SELECT make_timestamptz(2024, 1, 1, 24, 0, 0, 'UTC') AT TIME ZONE 'UTC'"
        ),
        "2024-01-02 00:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT make_timestamptz(2024, 1, 1, 0, 0, 60, 'UTC') AT TIME ZONE 'UTC'"
        ),
        "2024-01-01 00:01:00"
    );
    // 'Z' is an explicit UTC abbreviation.
    assert_eq!(
        one(&e, "SELECT make_timestamptz(2024, 1, 1, 0, 0, 0, 'Z')"),
        "2024-01-01 00:00:00+00"
    );
    // Any NULL argument yields NULL.
    assert_eq!(
        rows(
            &e,
            "SELECT make_timestamptz(NULL, 1, 1, 0, 0, 0, 'UTC'), \
             make_timestamptz(2024, 1, 1, 0, 0, 0, NULL)"
        ),
        vec![row(&[None, None])]
    );
    // 6-arg form uses the session zone.
    ok(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one(&e, "SELECT make_timestamptz(2024, 11, 3, 1, 30, 0)"),
        "2024-11-03 01:30:00-05"
    );
    assert_eq!(
        one(&e, "SELECT make_timestamptz(2024, 7, 1, 12, 0, 0)"),
        "2024-07-01 12:00:00-04"
    );
    ok(&e, "RESET TIME ZONE");
    // Validation errors carry PostgreSQL messages (mapped to 22008/22023).
    for (sql, needle) in [
        (
            "SELECT make_timestamptz(2024, 2, 30, 0, 0, 0, 'UTC')",
            "date field value out of range: 2024-02-30",
        ),
        (
            "SELECT make_timestamptz(2024, 13, 1, 0, 0, 0, 'UTC')",
            "date field value out of range: 2024-13-01",
        ),
        (
            "SELECT make_timestamptz(0, 1, 1, 0, 0, 0, 'UTC')",
            "date field value out of range: 0-01-01",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 0, 60, 0, 'UTC')",
            "time field value out of range: 0:60:00",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 24, 1, 0, 'UTC')",
            "time field value out of range: 24:01:00",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 0, 0, 60.1, 'UTC')",
            "time field value out of range: 0:00:60.1",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 0, 0, 0, 'No/Such')",
            "not recognized",
        ),
        (
            "SELECT make_timestamptz(1600, 1, 1, 0, 0, 0, 'UTC')",
            "timestamp out of range",
        ),
        (
            "SELECT make_timestamptz(2300, 1, 1, 0, 0, 0, 'UTC')",
            "timestamp out of range",
        ),
    ] {
        let err = e.execute(sql).expect_err(sql).to_string();
        assert!(err.contains(needle), "{sql}: {err}");
    }
}

#[test]
fn out_of_range_timestamps_refuse_clearly() {
    // The engine stores i64 nanoseconds (1677-09-21..2262-04-11);
    // PG's wider BC/far-date range is documented as unsupported and
    // reports a clear 22008 timestamp-out-of-range error.
    let e = Engine::in_memory();
    for sql in [
        "SELECT TIMESTAMP '0001-01-01 00:00:00'",
        "SELECT TIMESTAMP '0000-01-01 00:00:00'",
        "SELECT TIMESTAMP '0044-06-15 12:00:00 BC'",
        "SELECT TIMESTAMPTZ '0044-06-15 12:00:00 BC'",
        "SELECT TIMESTAMP '1600-01-01 00:00:00'",
        "SELECT TIMESTAMP '2300-01-01 00:00:00'",
        "SELECT TIMESTAMP '9999-12-31 23:59:59'",
        "SELECT make_timestamp(1600, 1, 1, 0, 0, 0)",
        "SELECT make_timestamp(2300, 1, 1, 0, 0, 0)",
    ] {
        let err = e.execute(sql).expect_err(sql).to_string();
        assert!(
            err.contains("timestamp out of range"),
            "{sql}: expected timestamp out of range, got {err}"
        );
    }
    // make_timestamp uses PG field validation messages too.
    for (sql, needle) in [
        (
            "SELECT make_timestamp(2024, 2, 30, 0, 0, 0)",
            "date field value out of range: 2024-02-30",
        ),
        (
            "SELECT make_timestamp(2024, 1, 1, 0, 60, 0)",
            "time field value out of range: 0:60:00",
        ),
    ] {
        let err = e.execute(sql).expect_err(sql).to_string();
        assert!(err.contains(needle), "{sql}: {err}");
    }
}

#[test]
fn julian_is_exact_numeric() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'UTC'");
    assert_eq!(
        one(
            &e,
            "SELECT pg_typeof(extract(julian FROM TIMESTAMP '2024-01-01'))::text"
        ),
        "numeric"
    );
    for (sql, want) in [
        (
            "SELECT extract(julian FROM DATE '2024-01-01')::text",
            "2460311",
        ),
        (
            "SELECT extract(julian FROM TIMESTAMP '2024-01-01 00:00:00')::text",
            "2460311.0000000000000000000000000000",
        ),
        (
            "SELECT extract(julian FROM TIMESTAMP '2024-01-01 12:00:00')::text",
            "2460311.50000000000000000000",
        ),
        (
            "SELECT extract(julian FROM TIMESTAMP '2024-01-01 01:02:03')::text",
            "2460311.04309027777777777778",
        ),
        (
            "SELECT extract(julian FROM TIMESTAMP '2024-01-01 12:00:00.123456')::text",
            "2460311.50000142888888888889",
        ),
        (
            "SELECT extract(julian FROM TIMESTAMPTZ '2024-11-03 05:30:00+00')::text",
            "2460618.22916666666666666667",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn generate_series_24h_absolute_vs_day_calendar() {
    let e = Engine::in_memory();
    ok(&e, "SET TIME ZONE 'America/New_York'");
    let series = |sql: &str| -> Vec<String> {
        rows(&e, sql)
            .into_iter()
            .map(|r| r[0].clone().unwrap())
            .collect()
    };
    // Spring forward: 24 hours is an absolute duration (wall jumps 07->08);
    // 1 day is a calendar day (wall stays 07 across the transition).
    assert_eq!(
        series(
            "SELECT ts::text FROM generate_series(\
             TIMESTAMPTZ '2024-03-09 12:00:00+00', \
             TIMESTAMPTZ '2024-03-11 12:00:00+00', interval '24 hours') AS g(ts) ORDER BY 1"
        ),
        vec![
            "2024-03-09 07:00:00-05",
            "2024-03-10 08:00:00-04",
            "2024-03-11 08:00:00-04",
        ]
    );
    // Fall back: 24 absolute hours visits all three instants including 07:00-05.
    assert_eq!(
        series(
            "SELECT ts::text FROM generate_series(\
             TIMESTAMPTZ '2024-11-01 12:00:00+00', \
             TIMESTAMPTZ '2024-11-03 12:00:00+00', interval '24 hours') AS g(ts) ORDER BY 1"
        ),
        vec![
            "2024-11-01 08:00:00-04",
            "2024-11-02 08:00:00-04",
            "2024-11-03 07:00:00-05",
        ]
    );
    assert_eq!(
        series(
            "SELECT ts::text FROM generate_series(\
             TIMESTAMPTZ '2024-03-09 12:00:00+00', \
             TIMESTAMPTZ '2024-03-11 12:00:00+00', interval '1 day') AS g(ts) ORDER BY 1"
        ),
        vec![
            "2024-03-09 07:00:00-05",
            "2024-03-10 07:00:00-04",
            "2024-03-11 07:00:00-04",
        ]
    );
    assert_eq!(
        series(
            "SELECT ts::text FROM generate_series(\
             TIMESTAMPTZ '2024-11-01 12:00:00+00', \
             TIMESTAMPTZ '2024-11-03 12:00:00+00', interval '1 day') AS g(ts) ORDER BY 1"
        ),
        vec!["2024-11-01 08:00:00-04", "2024-11-02 08:00:00-04",]
    );
    // `+` keeps the same distinction; date_bin treats day-like strides as
    // absolute 24 hours and refuses months/years (PG 0A000).
    assert_eq!(
        one(
            &e,
            "SELECT (TIMESTAMPTZ '2024-03-10 06:00:00+00' + interval '24 hours')"
        ),
        "2024-03-11 02:00:00-04"
    );
    assert_eq!(
        one(
            &e,
            "SELECT (TIMESTAMPTZ '2024-03-10 06:00:00+00' + interval '1 day')"
        ),
        "2024-03-11 01:00:00-04"
    );
    for stride in ["24 hours", "1 day"] {
        assert_eq!(
            one(
                &e,
                &format!(
                    "SELECT date_bin('{stride}', TIMESTAMPTZ '2024-03-10 06:00:00+00', \
                     TIMESTAMPTZ '2024-03-09 00:00:00+00')"
                )
            ),
            "2024-03-09 19:00:00-05",
            "date_bin {stride}"
        );
    }
    let err = e
        .execute(
            "SELECT date_bin('1 month', TIMESTAMPTZ '2024-03-10 06:00:00+00', \
             TIMESTAMPTZ '2024-03-09 00:00:00+00')",
        )
        .expect_err("months refused");
    assert!(err.to_string().contains("month"), "{err}");
    ok(&e, "RESET TIME ZONE");
}

/// assignment casts into temporal columns follow the session zone.
/// A plain TIMESTAMP stored into a TIMESTAMPTZ column is read as
/// session-zone wall time (PG semantics), and a TIMESTAMPTZ stored into
/// a plain TIMESTAMP column converts instant -> session wall time.
/// Covers INSERT VALUES, UPDATE and INSERT..SELECT (found by the
/// transaction differential vs PG 18.7; SELECT casts were already right).
#[test]
fn assignment_cast_uses_session_zone_on_insert_and_update() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE ac8 (id int primary key, tz timestamptz, up timestamptz, ts timestamp)",
    );
    ok(&e, "SET TIME ZONE 'Asia/Kolkata'");
    ok(
        &e,
        "INSERT INTO ac8 VALUES (1, TIMESTAMP '2024-06-15 12:00:00', NULL, \
         TIMESTAMPTZ '2024-06-15 12:00:00+00')",
    );
    // tz column: 12:00 wall in Kolkata == 06:30 UTC instant.
    assert_eq!(
        one(
            &e,
            "SELECT (tz AT TIME ZONE 'UTC')::text FROM ac8 WHERE id = 1"
        ),
        "2024-06-15 06:30:00"
    );
    // ts column: 12:00Z instant == 17:30 wall in Kolkata.
    assert_eq!(
        one(&e, "SELECT ts::text FROM ac8 WHERE id = 1"),
        "2024-06-15 17:30:00"
    );
    // UPDATE path applies the same assignment cast (on `up`, since the
    // designated partition column `tz` refuses UPDATE by design).
    ok(
        &e,
        "UPDATE ac8 SET up = TIMESTAMP '2024-06-15 13:00:00' WHERE id = 1",
    );
    assert_eq!(
        one(
            &e,
            "SELECT (up AT TIME ZONE 'UTC')::text FROM ac8 WHERE id = 1"
        ),
        "2024-06-15 07:30:00"
    );
    // INSERT..SELECT from a plain-timestamp source.
    ok(&e, "CREATE TABLE ac8src (w timestamp)");
    ok(
        &e,
        "INSERT INTO ac8src VALUES (TIMESTAMP '2024-06-15 14:00:00')",
    );
    ok(&e, "INSERT INTO ac8 SELECT 2, w, NULL, NULL FROM ac8src");
    assert_eq!(
        one(
            &e,
            "SELECT (tz AT TIME ZONE 'UTC')::text FROM ac8 WHERE id = 2"
        ),
        "2024-06-15 08:30:00"
    );
    // Negative control: under UTC the same insert is the identity.
    ok(&e, "SET TIME ZONE 'UTC'");
    ok(
        &e,
        "INSERT INTO ac8 VALUES (3, TIMESTAMP '2024-06-15 12:00:00', NULL, NULL)",
    );
    assert_eq!(
        one(
            &e,
            "SELECT (tz AT TIME ZONE 'UTC')::text FROM ac8 WHERE id = 3"
        ),
        "2024-06-15 12:00:00"
    );
    ok(&e, "RESET TIME ZONE");
}

/// the assignment cast was bypassed by bound
/// parameters and `executemany` — the fast-insert path erased the
/// source temporal kind, and the deferred coalesced flush ran
/// without the session zone. Every temporal bind flavour (typed
/// naive/aware/date values, text with OID hints, `$n::type` casts),
/// the UPDATE/DELETE compare sides, INSERT..SELECT, DEFAULT and
/// GENERATED columns must convert through the session zone exactly
/// like the literal paths (values oracle-verified against PG 18.7).
#[test]
fn bound_params_use_session_zone_assignment_cast() {
    use esuyo_tsdb::Value;
    // 2024-06-15 12:00:00 as UTC ns, and that day's UTC midnight ns.
    const WALL_NOON: i64 = 1_718_452_800_000_000_000;
    const DATE_DAY: i64 = 1_718_409_600_000_000_000;
    let e = Engine::in_memory();
    let param = |sql: &str, params: &[Value], hints: &[Option<u32>]| {
        e.execute_params_typed(sql, params, hints)
            .unwrap_or_else(|err| panic!("param statement failed: {sql}\nerror: {err}"))
    };
    let utc = |id: i64| {
        one(
            &e,
            &format!("SELECT (tz AT TIME ZONE 'UTC')::text FROM bp WHERE id = {id}"),
        )
    };
    ok(
        &e,
        "CREATE TABLE bp (id int primary key, tz timestamptz, ts timestamp, dt date, \
         up timestamptz)",
    );
    ok(&e, "SET TIME ZONE 'Asia/Kolkata'"); // UTC+05:30, no DST
                                            // Naive TIMESTAMP param (OID 1114) into TIMESTAMPTZ: wall -> instant.
    param(
        "INSERT INTO bp VALUES ($1, $2, NULL, NULL, NULL)",
        &[Value::Long(1), Value::Timestamp(WALL_NOON)],
        &[Some(23), Some(1114)],
    );
    assert_eq!(utc(1), "2024-06-15 06:30:00", "naive param into tstz");
    // Aware TIMESTAMPTZ param (OID 1184) into plain TIMESTAMP:
    // instant -> session wall time.
    param(
        "INSERT INTO bp VALUES ($1, TIMESTAMPTZ '2024-06-15 12:00:00+00', $2, NULL, NULL)",
        &[Value::Long(2), Value::TimestampTz(WALL_NOON)],
        &[Some(23), Some(1184)],
    );
    assert_eq!(
        one(&e, "SELECT ts::text FROM bp WHERE id = 2"),
        "2024-06-15 17:30:00",
        "aware param into timestamp"
    );
    // DATE param into TIMESTAMPTZ: midnight in the session zone.
    param(
        "INSERT INTO bp VALUES ($1, $2, NULL, NULL, NULL)",
        &[Value::Long(3), Value::Date(DATE_DAY)],
        &[Some(23), Some(1082)],
    );
    assert_eq!(utc(3), "2024-06-14 18:30:00", "date param into tstz");
    // Text params with temporal OID hints.
    param(
        "INSERT INTO bp VALUES ($1, $2, NULL, NULL, NULL)",
        &[Value::Long(4), Value::Text("2024-06-15 12:00:00".into())],
        &[Some(23), Some(1114)],
    );
    assert_eq!(utc(4), "2024-06-15 06:30:00", "text timestamp-hint param");
    param(
        "INSERT INTO bp VALUES ($1, $2, NULL, NULL, NULL)",
        &[Value::Long(5), Value::Text("2024-06-15 12:00:00".into())],
        &[Some(23), Some(1184)],
    );
    assert_eq!(utc(5), "2024-06-15 06:30:00", "text timestamptz-hint param");
    // Untyped text param (OID 0) infers a plain timestamp.
    param(
        "INSERT INTO bp VALUES ($1, $2, NULL, NULL, NULL)",
        &[Value::Long(6), Value::Text("2024-06-15 12:00:00".into())],
        &[Some(23), None],
    );
    assert_eq!(utc(6), "2024-06-15 06:30:00", "untyped text param");
    // Explicit casts of parameters in the fast template.
    param(
        "INSERT INTO bp VALUES ($1, $2::timestamptz, $3::timestamp, NULL, NULL)",
        &[
            Value::Long(7),
            Value::Timestamp(WALL_NOON),
            Value::TimestampTz(WALL_NOON),
        ],
        &[Some(23), Some(1114), Some(1184)],
    );
    assert_eq!(utc(7), "2024-06-15 06:30:00", "$1::timestamptz naive param");
    assert_eq!(
        one(&e, "SELECT ts::text FROM bp WHERE id = 7"),
        "2024-06-15 17:30:00",
        "$1::timestamp aware param"
    );
    // UPDATE assignment from a bound naive parameter (on `up`, not
    // the designated partition column `tz`).
    param(
        "UPDATE bp SET up = $1 WHERE id = 1",
        &[Value::Timestamp(WALL_NOON + 3_600_000_000_000)],
        &[Some(1114)],
    );
    assert_eq!(
        one(
            &e,
            "SELECT (up AT TIME ZONE 'UTC')::text FROM bp WHERE id = 1"
        ),
        "2024-06-15 07:30:00",
        "UPDATE SET up = $1 naive"
    );
    // INSERT..SELECT with a bound parameter in the source.
    param(
        "INSERT INTO bp SELECT $1, $2, NULL, NULL, NULL",
        &[Value::Long(8), Value::Timestamp(WALL_NOON)],
        &[Some(23), Some(1114)],
    );
    assert_eq!(utc(8), "2024-06-15 06:30:00", "INSERT..SELECT $1");
    // ON CONFLICT DO UPDATE SET from a bound naive parameter.
    param(
        "INSERT INTO bp VALUES ($1, $2, NULL, NULL, NULL) \
         ON CONFLICT (id) DO UPDATE SET up = $3",
        &[
            Value::Long(1),
            Value::Timestamp(WALL_NOON),
            Value::Timestamp(WALL_NOON + 7_200_000_000_000),
        ],
        &[Some(23), Some(1114), Some(1114)],
    );
    assert_eq!(
        one(
            &e,
            "SELECT (up AT TIME ZONE 'UTC')::text FROM bp WHERE id = 1"
        ),
        "2024-06-15 08:30:00",
        "DO UPDATE SET up = $3 naive"
    );
    // DELETE compare side: naive param typed as timestamp must match
    // the stored instant through the session zone.
    param(
        "DELETE FROM bp WHERE id = 8 AND tz = $1",
        &[Value::Timestamp(WALL_NOON)],
        &[Some(1114)],
    );
    assert_eq!(
        one(&e, "SELECT COUNT(*) FROM bp WHERE id = 8"),
        "0",
        "DELETE WHERE tz = $1 naive deleted the row"
    );
    // DELETE compare side, negative: a row stored at the aware
    // instant 12:00 UTC must NOT match the naive wall 12:00 read in
    // Asia/Kolkata (= 06:30 UTC), in either AND or single-compare
    // (fused) shape; the aware parameter at the same instant must.
    param(
        "INSERT INTO bp VALUES ($1, $2, NULL, NULL, NULL)",
        &[Value::Long(9), Value::TimestampTz(WALL_NOON)],
        &[Some(23), Some(1184)],
    );
    param(
        "DELETE FROM bp WHERE id = 9 AND tz = $1",
        &[Value::Timestamp(WALL_NOON)],
        &[Some(1114)],
    );
    assert_eq!(
        one(&e, "SELECT COUNT(*) FROM bp WHERE id = 9"),
        "1",
        "DELETE AND naive compare must not match the aware instant"
    );
    param(
        "DELETE FROM bp WHERE tz = $1",
        &[Value::Timestamp(WALL_NOON)],
        &[Some(1114)],
    );
    assert_eq!(
        one(&e, "SELECT COUNT(*) FROM bp WHERE id = 9"),
        "1",
        "DELETE single naive compare must not match the aware instant"
    );
    param(
        "DELETE FROM bp WHERE id = 9 AND tz = $1",
        &[Value::TimestampTz(WALL_NOON)],
        &[Some(1184)],
    );
    assert_eq!(
        one(&e, "SELECT COUNT(*) FROM bp WHERE id = 9"),
        "0",
        "DELETE aware compare must match the stored instant"
    );
    // DEFAULT (literal) and GENERATED columns.
    ok(&e, "SET TIME ZONE 'UTC'");
    ok(
        &e,
        "CREATE TABLE bpd (id int primary key, tz timestamptz \
         DEFAULT TIMESTAMP '2024-06-15 12:00:00', src timestamp, \
         gen timestamptz generated always as (src) stored)",
    );
    ok(&e, "SET TIME ZONE 'Asia/Kolkata'");
    ok(
        &e,
        "INSERT INTO bpd (id, src) VALUES (1, TIMESTAMP '2024-06-15 12:00:00')",
    );
    assert_eq!(
        one(
            &e,
            "SELECT (tz AT TIME ZONE 'UTC')::text FROM bpd WHERE id = 1"
        ),
        "2024-06-15 06:30:00",
        "DEFAULT converted with the inserting session zone, not DDL zone"
    );
    assert_eq!(
        one(
            &e,
            "SELECT (gen AT TIME ZONE 'UTC')::text FROM bpd WHERE id = 1"
        ),
        "2024-06-15 06:30:00",
        "GENERATED timestamp -> timestamptz"
    );
    // PRIMARY KEY on TIMESTAMPTZ: the same instant written from two
    // zones (aware literal under UTC, naive param under Kolkata)
    // conflicts exactly like PG (23505).
    ok(&e, "SET TIME ZONE 'UTC'");
    ok(
        &e,
        "CREATE TABLE bppk (tz timestamptz primary key, note text)",
    );
    ok(
        &e,
        "INSERT INTO bppk VALUES (TIMESTAMPTZ '2024-06-15 12:00:00+00', 'utc')",
    );
    ok(&e, "SET TIME ZONE 'Asia/Kolkata'");
    // 17:30 wall in Kolkata is the same instant as 12:00 UTC.
    let err = e
        .execute_params_typed(
            "INSERT INTO bppk VALUES ($1, $2)",
            &[
                Value::Timestamp(WALL_NOON + 19_800_000_000_000),
                Value::Text("kolkata".into()),
            ],
            &[Some(1114), Some(25)],
        )
        .expect_err("same instant from another zone must conflict (23505)");
    assert!(err.to_string().contains("duplicate key"), "{err}");
    ok(&e, "RESET TIME ZONE");
}
