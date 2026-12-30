//! #603/#627–#630/#638/#639 matrix: every temporal function this
//! branch touches, × every argument type (typed timestamptz,
//! typed timestamp, typed date, untyped aware/naive text, table
//! columns), in non-UTC sessions. Expected values are PostgreSQL
//! 18.7 output (oracle-verified 2026-12-29, sessions
//! Asia/Kolkata +05:30 and America/New_York), so no cell is
//! unverified: typed timestamp/date wall readings convert from
//! the session zone where PostgreSQL's overload resolution
//! selects timestamptz, and stay wall readings where it selects
//! timestamp. Prepared-parameter cells funnel through the same
//! typed Values (OID 1114/1184/1082 decode is unit-tested in
//! the pg suite) and are not repeated over the wire here.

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

fn one(engine: &Engine, sql: &str) -> String {
    rows(engine, sql)[0][0]
        .clone()
        .unwrap_or_else(|| panic!("NULL result for {sql}"))
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

const TS1: &str = "TIMESTAMP '2024-01-15 12:00:00+05:30'";
const TZ1: &str = "TIMESTAMPTZ '2024-01-15 12:00:00+05:30'";
const DT1: &str = "DATE '2024-01-15'";
const TS0: &str = "TIMESTAMP '2024-01-15 00:00:00'";
const TZ0: &str = "TIMESTAMPTZ '2024-01-15 00:00:00'";
const DT2: &str = "DATE '2024-01-16'";
const TXTA: &str = "'2024-01-15 12:00:00+05:30'";
const TXTN: &str = "'2024-01-15 00:00:00'";

fn run_matrix(zone: &str, kolkata: bool) {
    let e = Engine::in_memory();
    ok(&e, &format!("SET TIME ZONE '{zone}'"));
    // (sql, want in Asia/Kolkata, want in America/New_York)
    let cells: &[(&str, &str, &str)] = &[
        // age() — overload walls per argument type
        (&format!("SELECT age({TZ1}, {TZ0})"), "12:00:00", "01:30:00"),
        (&format!("SELECT age({TS1}, {TZ0})"), "12:00:00", "12:00:00"),
        (&format!("SELECT age({TZ1}, {TS0})"), "12:00:00", "01:30:00"),
        (
            &format!("SELECT age({DT1}, {TXTA})"),
            "-12:00:00",
            "-01:30:00",
        ),
        (
            &format!("SELECT age({TXTA}, {DT1})"),
            "12:00:00",
            "01:30:00",
        ),
        (
            &format!("SELECT age({DT1}, TIMESTAMP '2024-01-15 12:00:00')"),
            "-12:00:00",
            "-12:00:00",
        ),
        (
            &format!("SELECT age(TIMESTAMP '2024-01-15 12:00:00', {DT1})"),
            "12:00:00",
            "12:00:00",
        ),
        (
            &format!("SELECT age({TXTA}, {TXTN})"),
            "12:00:00",
            "01:30:00",
        ),
        (&format!("SELECT age({DT2}, {DT1})"), "1 day", "1 day"),
        (&format!("SELECT age({TZ1}, {DT1})"), "12:00:00", "01:30:00"),
        // date_bin() — instant arithmetic in tstz mode
        (
            &format!("SELECT date_bin('1 hour', {DT1}, {TXTN})"),
            "2024-01-15 00:00:00+05:30",
            "2024-01-15 00:00:00-05",
        ),
        (
            &format!("SELECT date_bin('1 hour', {TS1}, {TZ0})"),
            "2024-01-15 12:00:00+05:30",
            "2024-01-15 12:00:00-05",
        ),
        (
            &format!("SELECT date_bin('1 hour', {TZ1}, {TS0})"),
            "2024-01-15 12:00:00+05:30",
            "2024-01-15 01:00:00-05",
        ),
        (
            &format!("SELECT date_bin('1 day', {DT1}, DATE '2024-01-01')"),
            "2024-01-15 00:00:00+05:30",
            "2024-01-15 00:00:00-05",
        ),
        (
            &format!("SELECT date_bin('1 hour', {TXTA}, {TXTN})"),
            "2024-01-15 12:00:00+05:30",
            "2024-01-15 01:00:00-05",
        ),
        (
            &format!("SELECT date_bin('1 hour', {TS0}, {TXTA})"),
            "2024-01-15 00:00:00",
            "2024-01-15 00:00:00",
        ),
        (
            &format!("SELECT date_bin('1 day', {DT1}, {TZ1})"),
            "2024-01-14 12:00:00+05:30",
            "2024-01-14 01:30:00-05",
        ),
        // timezone() / AT TIME ZONE — DATE resolves as timestamptz
        (
            &format!("SELECT timezone('UTC', {DT1})"),
            "2024-01-14 18:30:00",
            "2024-01-15 05:00:00",
        ),
        (
            &format!("SELECT timezone('Asia/Kolkata', {TS1})"),
            "2024-01-15 12:00:00+05:30",
            "2024-01-15 01:30:00-05",
        ),
        (
            &format!("SELECT {DT1} AT TIME ZONE 'UTC'"),
            "2024-01-14 18:30:00",
            "2024-01-15 05:00:00",
        ),
        (
            &format!("SELECT {TS1} AT TIME ZONE 'UTC'"),
            "2024-01-15 17:30:00+05:30",
            "2024-01-15 07:00:00-05",
        ),
        (
            &format!("SELECT {TZ1} AT TIME ZONE 'UTC'"),
            "2024-01-15 06:30:00",
            "2024-01-15 06:30:00",
        ),
        // date_trunc() — DATE arg and timestamp+zone resolve tstz
        (
            &format!("SELECT date_trunc('day', {DT1})"),
            "2024-01-15 00:00:00+05:30",
            "2024-01-15 00:00:00-05",
        ),
        (
            &format!("SELECT date_trunc('day', {TS1}, 'UTC')"),
            "2024-01-15 05:30:00+05:30",
            "2024-01-14 19:00:00-05",
        ),
        (
            &format!("SELECT date_trunc('day', {DT1}, 'UTC')"),
            "2024-01-14 05:30:00+05:30",
            "2024-01-14 19:00:00-05",
        ),
        (
            &format!("SELECT date_trunc('day', {TZ1}, 'America/New_York')"),
            "2024-01-15 10:30:00+05:30",
            "2024-01-15 00:00:00-05",
        ),
        (
            &format!("SELECT date_trunc('day', {TS1})"),
            "2024-01-15 00:00:00",
            "2024-01-15 00:00:00",
        ),
        // date() — session-zone calendar day for timestamptz
        (&format!("SELECT date({TZ1})"), "2024-01-15", "2024-01-15"),
        (
            "SELECT date(TIMESTAMPTZ '2024-01-15 04:30:00+00')",
            "2024-01-15",
            "2024-01-14",
        ),
        (&format!("SELECT date({TS1})"), "2024-01-15", "2024-01-15"),
        // to_char() typed controls
        (
            &format!("SELECT to_char({DT1}, 'YYYY-MM-DD HH24')"),
            "2024-01-15 00",
            "2024-01-15 00",
        ),
        (
            &format!("SELECT to_char({TZ1}, 'YYYY-MM-DD HH24:MI')"),
            "2024-01-15 12:00",
            "2024-01-15 01:30",
        ),
    ];
    let mut checked = 0usize;
    for (sql, want_k, want_ny) in cells {
        let want = if kolkata { want_k } else { want_ny };
        assert_eq!(one(&e, sql), *want, "zone={zone} sql={sql}");
        checked += 1;
    }
    // generate_series() bound types (FROM form)
    let series_cells: &[(&str, &str, &str)] = &[
        // sql, kolkata rows joined, ny rows joined
        (
            "SELECT x FROM generate_series(DATE '2024-01-15', DATE '2024-01-16', interval '1 day') AS g(x)",
            "2024-01-15 00:00:00+05:30\n2024-01-16 00:00:00+05:30",
            "2024-01-15 00:00:00-05\n2024-01-16 00:00:00-05",
        ),
        (
            "SELECT x FROM generate_series(TIMESTAMP '2024-01-15 12:00:00', '2024-01-16 12:00:00+05:30', interval '1 day') AS g(x)",
            "2024-01-15 12:00:00\n2024-01-16 12:00:00",
            "2024-01-15 12:00:00\n2024-01-16 12:00:00",
        ),
        (
            "SELECT x FROM generate_series(TIMESTAMPTZ '2024-01-15 12:00:00+05:30', '2024-01-16 12:00:00', interval '1 day') AS g(x)",
            "2024-01-15 12:00:00+05:30\n2024-01-16 12:00:00+05:30",
            "2024-01-15 01:30:00-05\n2024-01-16 01:30:00-05",
        ),
        (
            "SELECT x FROM generate_series(DATE '2024-01-15', '2024-01-16 12:00:00+05:30', interval '1 day') AS g(x)",
            "2024-01-15 00:00:00+05:30\n2024-01-16 00:00:00+05:30",
            "2024-01-15 00:00:00-05\n2024-01-16 00:00:00-05",
        ),
    ];
    for (sql, want_k, want_ny) in series_cells {
        let want = if kolkata { want_k } else { want_ny };
        let got: Vec<String> = rows(&e, sql)
            .iter()
            .map(|r| r[0].clone().unwrap_or_default())
            .collect();
        assert_eq!(got.join("\n"), *want, "zone={zone} sql={sql}");
        checked += 1;
    }
    // Column cells: same typed Values the literals produce.
    ok(
        &e,
        "CREATE TABLE m (ts TIMESTAMP, tstz TIMESTAMPTZ, d DATE)",
    );
    ok(
        &e,
        "INSERT INTO m VALUES ('2024-01-15 12:00:00', '2024-01-15 12:00:00+05:30', '2024-01-15')",
    );
    let col_cells: &[(&str, &str, &str)] = &[
        ("SELECT age(ts, tstz) FROM m", "00:00:00", "10:30:00"),
        (
            "SELECT age(d, '2024-01-15 12:00:00+05:30') FROM m",
            "-12:00:00",
            "-01:30:00",
        ),
        (
            "SELECT date_bin('1 hour', d, '2024-01-15 00:00:00') FROM m",
            "2024-01-15 00:00:00+05:30",
            "2024-01-15 00:00:00-05",
        ),
        (
            "SELECT date_bin('1 hour', ts, tstz) FROM m",
            "2024-01-15 12:00:00+05:30",
            "2024-01-15 11:30:00-05",
        ),
        (
            "SELECT date_trunc('day', d) FROM m",
            "2024-01-15 00:00:00+05:30",
            "2024-01-15 00:00:00-05",
        ),
        (
            "SELECT timezone('UTC', d) FROM m",
            "2024-01-14 18:30:00",
            "2024-01-15 05:00:00",
        ),
        ("SELECT date(tstz) FROM m", "2024-01-15", "2024-01-15"),
    ];
    for (sql, want_k, want_ny) in col_cells {
        let want = if kolkata { want_k } else { want_ny };
        assert_eq!(one(&e, sql), *want, "zone={zone} sql={sql}");
        checked += 1;
    }
    assert!(checked >= 40, "checked={checked}");
    let _ = row(&[]); // keep helper referenced for future cells
    ok(&e, "RESET TIME ZONE");
}

#[test]
fn matrix_non_utc_sessions() {
    run_matrix("Asia/Kolkata", true);
    run_matrix("America/New_York", false);
}

/// Round 4 (#650–#652, review3 NO-GO): the overload is resolved once
/// in the planner (typed timestamptz partner wins — PG 18.7
/// `pg_cast` has `timestamp -> timestamptz` implicit and the reverse
/// assignment-only; an OID 0 parameter stays `unknown`/text and
/// resolves from its partner). Cells cover UTC + Pacific/Chatham
/// sessions, DST gap/overlap edges, plain-timestamp inputs, OID 0
/// parameters in both positions and column paths. Every expectation
/// oracle-verified on PostgreSQL 18.7 (2026-12-30).
#[test]
fn matrix_round4_zones_dst_oid0_and_columns() {
    use esuyo_tsdb::Value;
    // 2024-01-15 12:00:00 UTC wall reading; 06:30:00 UTC instant.
    const WALL_NOON_NS: i64 = 1_705_320_000_000_000_000;
    const INSTANT_0630_NS: i64 = 1_705_300_200_000_000_000;

    let e = Engine::in_memory();
    let param_one = |sql: &str, params: &[Value], hints: &[Option<u32>]| -> String {
        match e.execute_params_typed(sql, params, hints) {
            Ok(QueryResult::Rows(rs)) => rs.to_text_rows()[0][0]
                .clone()
                .unwrap_or_else(|| panic!("NULL result for {sql}")),
            other => panic!("param statement failed: {sql}: {other:?}"),
        }
    };

    // --- America/New_York DST edges (#652) ---
    ok(&e, "SET TIME ZONE 'America/New_York'");
    // Gap: plain 02:30 casts session wall -> instant -> wall (03:30 EDT).
    assert_eq!(
        one(
            &e,
            "SELECT age(TIMESTAMP '2024-03-10 02:30:00', TIMESTAMPTZ '2024-03-10 00:00:00+00')"
        ),
        "08:30:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT age(TIMESTAMPTZ '2024-03-10 09:30:00+00', TIMESTAMP '2024-03-10 02:30:00')"
        ),
        "02:00:00"
    );
    // Overlap: ambiguous 01:30 picks the standard-time reading.
    assert_eq!(
        one(
            &e,
            "SELECT age(TIMESTAMP '2024-11-03 01:30:00', TIMESTAMPTZ '2024-11-03 00:00:00+00')"
        ),
        "05:30:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_bin('1 hour', TIMESTAMP '2024-03-10 02:30:00', TIMESTAMPTZ '2024-03-10 00:00:00+00')"
        ),
        "2024-03-10 03:00:00-04"
    );
    // Mixed typed pair resolves timestamptz (NOT plain timestamp):
    // the plain side casts up implicitly in PostgreSQL.
    assert_eq!(
        one(
            &e,
            "SELECT date_bin('1 hour', TIMESTAMP '2024-01-15 12:00:00', TIMESTAMPTZ '2024-01-15 00:00:00-05')"
        ),
        "2024-01-15 12:00:00-05"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_bin('1 hour', TIMESTAMPTZ '2024-01-15 12:00:00-05', TIMESTAMP '2024-01-15 00:00:00')"
        ),
        "2024-01-15 12:00:00-05"
    );

    // --- #651: date_trunc 3-arg casts in the SESSION zone ---
    ok(&e, "SET TIME ZONE 'Asia/Kolkata'");
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('hour', TIMESTAMP '2024-01-15 12:00:00', 'America/New_York')"
        ),
        "2024-01-15 11:30:00+05:30"
    );
    ok(&e, "SET TIME ZONE 'Pacific/Chatham'");
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('day', TIMESTAMP '2024-01-15 12:00:00+05:30', 'UTC')"
        ),
        "2024-01-14 13:45:00+13:45"
    );
    ok(
        &e,
        "CREATE TABLE c4 (ts TIMESTAMP, tstz TIMESTAMPTZ, d DATE)",
    );
    ok(
        &e,
        "INSERT INTO c4 VALUES ('2024-01-15 12:00:00', '2024-01-15 12:00:00+05:30', '2024-01-15')",
    );
    assert_eq!(
        one(&e, "SELECT date_trunc('day', ts, 'UTC') FROM c4"),
        "2024-01-14 13:45:00+13:45"
    );
    assert_eq!(
        one(&e, "SELECT date_trunc('day', d) FROM c4"),
        "2024-01-15 00:00:00+13:45"
    );
    assert_eq!(
        one(&e, "SELECT timezone('UTC', d) FROM c4"),
        "2024-01-14 10:15:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_bin('1 hour', ts, TIMESTAMPTZ '2024-01-15 00:00:00-05') FROM c4"
        ),
        "2024-01-15 11:45:00+13:45"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('hour', ts, 'America/New_York') FROM c4"
        ),
        "2024-01-15 11:45:00+13:45"
    );
    assert_eq!(
        one(
            &e,
            "SELECT age(tstz, TIMESTAMPTZ '2024-01-15 00:00:00') FROM c4"
        ),
        "20:15:00"
    );
    let series: Vec<String> = rows(
        &e,
        "SELECT x FROM generate_series(DATE '2024-01-15', DATE '2024-01-16', interval '1 day') AS g(x)",
    )
    .iter()
    .map(|r| r[0].clone().unwrap_or_default())
    .collect();
    assert_eq!(
        series.join("\n"),
        "2024-01-15 00:00:00+13:45\n2024-01-16 00:00:00+13:45"
    );

    // --- UTC session ---
    ok(&e, "SET TIME ZONE 'UTC'");
    assert_eq!(
        one(
            &e,
            "SELECT age(TIMESTAMP '2024-01-15 12:00:00', TIMESTAMPTZ '2024-01-15 00:00:00+00')"
        ),
        "12:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('hour', TIMESTAMP '2024-01-15 12:00:00', 'America/New_York')"
        ),
        "2024-01-15 12:00:00+00"
    );
    assert_eq!(
        one(&e, "SELECT timezone('Asia/Kolkata', DATE '2024-01-15')"),
        "2024-01-15 05:30:00"
    );

    // --- OID 0 parameters resolve from their partner (#650) ---
    // $1 unknown aware text + typed plain timestamp partner (OID 1114
    // value): the unknown resolves to plain timestamp, offset ignored.
    assert_eq!(
        param_one(
            "SELECT age($1, $2)",
            &[
                Value::Text("2024-01-15 12:00:00+05:30".into()),
                Value::Timestamp(WALL_NOON_NS),
            ],
            &[None, Some(1114)],
        ),
        "00:00:00"
    );
    assert_eq!(
        param_one(
            "SELECT age($1, $2)",
            &[
                Value::Timestamp(WALL_NOON_NS),
                Value::Text("2024-01-15 12:00:00+05:30".into()),
            ],
            &[Some(1114), None],
        ),
        "00:00:00"
    );
    // $1 unknown aware text + typed timestamptz partner (OID 1184):
    // resolves timestamptz, offset applied — same instant, zero age.
    assert_eq!(
        param_one(
            "SELECT age($1, $2)",
            &[
                Value::Text("2024-01-15 12:00:00+05:30".into()),
                Value::TimestampTz(INSTANT_0630_NS),
            ],
            &[None, Some(1184)],
        ),
        "00:00:00"
    );
    // date_bin origin OID 0 with typed plain-timestamp source.
    assert_eq!(
        param_one(
            "SELECT date_bin('1 hour', TIMESTAMP '2024-01-15 12:00:00', $1)",
            &[Value::Text("2024-01-15 12:00:00+05:30".into())],
            &[None],
        ),
        "2024-01-15 12:00:00"
    );
    assert_eq!(
        param_one(
            "SELECT date_bin('1 hour', $1, TIMESTAMP '2024-01-15 12:00:00')",
            &[Value::Text("2024-01-15 12:00:00+05:30".into())],
            &[None],
        ),
        "2024-01-15 12:00:00"
    );
    ok(&e, "RESET TIME ZONE");
}
