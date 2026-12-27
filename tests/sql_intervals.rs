//! PostgreSQL INTERVAL calendar arithmetic (expression-only type):
//! month-end clamping, interval scaling, justification, extract,
//! and interval differences of timestamps/times.
//!
//! PostgreSQL semantics: `timestamp ± interval` applies months
//! (clamping the day to the target month's length: Jan 31 + 1 mon
//! = Feb 28/29), then days, then the time field.

use esuyo_tsdb::{Engine, QueryResult, SqlType};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn one(engine: &Engine, sql: &str) -> String {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows()[0][0]
            .clone()
            .unwrap_or_else(|| panic!("NULL result for {sql}")),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

#[test]
fn month_end_clamping() {
    let e = Engine::in_memory();
    for (sql, want) in [
        // 2023 is not a leap year: Jan 31 + 1 month = Feb 28.
        (
            "SELECT TIMESTAMP '2023-01-31 10:00:00' + interval '1 month'",
            "2023-02-28 10:00:00",
        ),
        // 2024 is a leap year: Jan 31 + 1 month = Feb 29.
        (
            "SELECT TIMESTAMP '2024-01-31 10:00:00' + interval '1 month'",
            "2024-02-29 10:00:00",
        ),
        (
            "SELECT TIMESTAMP '2024-03-31 10:00:00' - interval '1 month'",
            "2024-02-29 10:00:00",
        ),
        (
            "SELECT TIMESTAMP '2023-03-31 10:00:00' - interval '1 month'",
            "2023-02-28 10:00:00",
        ),
        // Years fold to 12 months; Feb 29 + 1 year clamps to Feb 28.
        (
            "SELECT TIMESTAMP '2024-02-29 00:00:00' + interval '1 year'",
            "2025-02-28 00:00:00",
        ),
        // Oct 31 + 1 month = Nov 30 (30-day month clamps too).
        (
            "SELECT TIMESTAMP '2024-10-31 00:00:00' + interval '1 month'",
            "2024-11-30 00:00:00",
        ),
        // DATE +/- interval follows the same calendar rules but, as
        // in PostgreSQL, yields a TIMESTAMP.
        (
            "SELECT DATE '2023-01-31' + interval '1 month'",
            "2023-02-28 00:00:00",
        ),
        // interval + timestamp (commuted) agrees.
        (
            "SELECT interval '1 month' + TIMESTAMP '2023-01-31 10:00:00'",
            "2023-02-28 10:00:00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_arithmetic_and_scaling() {
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT interval '1 month' + interval '1 day'",
            "1 mon 1 day",
        ),
        ("SELECT interval '2 hours' * 3", "06:00:00"),
        ("SELECT 3 * interval '2 hours'", "06:00:00"),
        ("SELECT interval '90 minutes' * 2", "03:00:00"),
        ("SELECT interval '1 month' * 2", "2 mons"),
        // Fields stay separate (no normalization), as in PostgreSQL.
        (
            "SELECT interval '1 day' - interval '25 hours'",
            "1 day -25:00:00",
        ),
        // PG `postgres` style singularizes only signed value 1, so -1 is plural.
        ("SELECT -interval '1 day'", "-1 days"),
        ("SELECT interval '1'", "00:00:01"),
        (
            "SELECT interval '1 year 2 mons 3 days 04:05:06'",
            "1 year 2 mons 3 days 04:05:06",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Interval subtraction of timestamps yields an interval.
    assert_eq!(
        one(
            &e,
            "SELECT TIMESTAMPTZ '2024-01-02 00:00:00+00' - TIMESTAMPTZ '2024-01-01 00:00:00+00'"
        ),
        "1 day"
    );
    // Result type of a pure interval expression is INTERVAL.
    match ok(&e, "SELECT interval '1 day'") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Interval]),
        other => panic!("unexpected {other:?}"),
    }
    // INTERVAL columns are not supported storage: clear refusal.
    let err = e
        .execute("CREATE TABLE bad (ts TIMESTAMP, iv INTERVAL)")
        .expect_err("INTERVAL column must be refused");
    assert!(
        err.to_string().to_ascii_lowercase().contains("interval"),
        "error should mention interval: {err}"
    );
}

#[test]
fn justify_functions() {
    let e = Engine::in_memory();
    for (sql, want) in [
        // 45 days = 1 mon (30d) + 15 days.
        ("SELECT justify_days(interval '45 days')", "1 mon 15 days"),
        (
            "SELECT justify_days(interval '-45 days')",
            "-1 mons -15 days",
        ),
        // 30 hours = 1 day + 06:00:00.
        (
            "SELECT justify_hours(interval '30 hours')",
            "1 day 06:00:00",
        ),
        // 90 minutes = 1 hour + 30 minutes.
        ("SELECT justify_minutes(interval '90 minutes')", "01:30:00"),
        // justify_interval applies days, then hours, then minutes:
        // 1 mon 45d -> 2 mons 15d; 49h -> +2d 01:00:00 => 2 mons 17 days 01:00:00.
        (
            "SELECT justify_interval(interval '1 mon 45 days 49:00:00')",
            "2 mons 17 days 01:00:00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_extract() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT extract(year FROM interval '14 months')", "1"),
        ("SELECT extract(month FROM interval '14 months')", "2"),
        (
            "SELECT extract(day FROM interval '1 year 2 mons 3 days')",
            "3",
        ),
        ("SELECT extract(hour FROM interval '1 day 04:05:06')", "4"),
        ("SELECT extract(minute FROM interval '04:05:06')", "5"),
        (
            "SELECT extract(epoch FROM interval '1 day')",
            "86400.000000",
        ),
        (
            "SELECT extract(epoch FROM interval '1 month')",
            "2592000.000000",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_over_columns_and_nulls() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, v LONG)");
    ok(
        &e,
        "INSERT INTO t VALUES ('2023-01-31 10:00:00', 1), ('2023-02-28 10:00:00', 2), ('2023-03-31 10:00:00', 3)",
    );
    // Column arithmetic applies the calendar clamp per row.
    assert_eq!(
        one(&e, "SELECT ts + interval '1 month' FROM t WHERE v = 1"),
        "2023-02-28 10:00:00"
    );
    assert_eq!(
        one(&e, "SELECT ts + interval '1 month' FROM t WHERE v = 2"),
        "2023-03-28 10:00:00"
    );
    assert_eq!(
        one(&e, "SELECT ts - interval '1 month' FROM t WHERE v = 3"),
        "2023-02-28 10:00:00"
    );
    // NULL interval / NULL timestamp propagate to NULL.
    assert_eq!(
        match ok(&e, "SELECT ts + NULL::interval FROM t WHERE v = 1") {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        },
        vec![vec![None]]
    );
    assert_eq!(
        match ok(&e, "SELECT NULL::timestamp + interval '1 month'") {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        },
        vec![vec![None]]
    );
}

#[test]
fn interval_scaling_spills_fractions() {
    // Defect #6: `*`/`/` carry the fractional remainder into smaller
    // fields (month -> 30 days -> 24 h -> time), rounding the time
    // field to the nearest microsecond, as in PostgreSQL.
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT (interval '1 day'/3)::text", "08:00:00"),
        ("SELECT (interval '1 day 12:00:00'/3)::text", "12:00:00"),
        ("SELECT (interval '1 day'*1.5)::text", "1 day 12:00:00"),
        ("SELECT (interval '1 month'*2.5)::text", "2 mons 15 days"),
        ("SELECT (interval '1 month'*0.5)::text", "15 days"),
        ("SELECT (interval '6 months'/4)::text", "1 mon 15 days"),
        ("SELECT (interval '2 days'/4)::text", "12:00:00"),
        (
            "SELECT (interval '1 microsecond'*1.5)::text",
            "00:00:00.000002",
        ),
        ("SELECT (interval '1 year'/2)::text", "6 mons"),
        ("SELECT (interval '1 year 6 months'/2)::text", "9 mons"),
        ("SELECT (interval '90 minutes'*0.5)::text", "00:45:00"),
        ("SELECT (interval '-1 day'/3)::text", "-08:00:00"),
        ("SELECT (interval '1 month'*-0.5)::text", "-15 days"),
        ("SELECT (interval '3 days'*0)::text", "00:00:00"),
        // 2.5 microseconds rounds half away from zero to 3 us
        // (existing text precision is microseconds).
        (
            "SELECT (interval '5 microseconds'/2)::text",
            "00:00:00.000003",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Division by zero is an error, not a silent truncation.
    assert!(e.execute("SELECT interval '1 day'/0").is_err());
}

#[test]
fn interval_ym_dash_literals() {
    // Defect #9: SQL-standard `Y-M` / `Y-M-D` spellings.
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT (interval '1-2')::text", "1 year 2 mons"),
        ("SELECT (interval '-1-2')::text", "-1 years -2 mons"),
        ("SELECT (interval '2-3')::text", "2 years 3 mons"),
        ("SELECT (interval '1-2-3')::text", "1 year 2 mons 3 days"),
        (
            "SELECT (interval '-1-2-3')::text",
            "-1 years -2 mons -3 days",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_literal_spellings() {
    // Defect #11: ISO 8601 durations, `@`, `ago`, decade/century/
    // millennium and fractional calendar units.
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT (interval 'P1Y2M3DT4H5M6.789S')::text",
            "1 year 2 mons 3 days 04:05:06.789",
        ),
        ("SELECT (interval 'PT1H30M')::text", "01:30:00"),
        ("SELECT (interval 'P1W')::text", "7 days"),
        ("SELECT (interval 'P1DT2H')::text", "1 day 02:00:00"),
        ("SELECT (interval '1 day ago')::text", "-1 days"),
        ("SELECT (interval '@ 1 day ago')::text", "-1 days"),
        ("SELECT (interval '@ 1 day')::text", "1 day"),
        (
            "SELECT (interval '@ 1 day 2 hours ago')::text",
            "-1 days -02:00:00",
        ),
        ("SELECT (interval '1 decade')::text", "10 years"),
        ("SELECT (interval '1 century')::text", "100 years"),
        ("SELECT (interval '1 millennium')::text", "1000 years"),
        ("SELECT (interval '2 centuries')::text", "200 years"),
        ("SELECT (interval '1.5 days')::text", "1 day 12:00:00"),
        ("SELECT (interval '0.5 months')::text", "15 days"),
        ("SELECT (interval '2.5 years')::text", "2 years 6 mons"),
        ("SELECT (interval '1.5 weeks')::text", "10 days 12:00:00"),
        ("SELECT (interval '-1.5 days')::text", "-1 days -12:00:00"),
        ("SELECT (interval '1.5 hours')::text", "01:30:00"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Malformed variants are refused rather than misparsed.
    for bad in [
        "SELECT interval 'P1X'",
        "SELECT interval 'PT'",
        "SELECT interval '1 fortnight'",
    ] {
        assert!(e.execute(bad).is_err(), "{bad} must fail");
    }
}

#[test]
fn justify_interval_pg_order_and_sign_borrowing() {
    // Defect #10: justify_hours, then justify_days, then sign
    // borrowing (month lends 30 days, day lends 24 h).
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT (justify_interval(interval '1 mon -3 hours'))::text",
            "29 days 21:00:00",
        ),
        (
            "SELECT (justify_interval(interval '-1 mon 3 hours'))::text",
            "-29 days -21:00:00",
        ),
        (
            "SELECT (justify_interval(interval '1 mon -45 days'))::text",
            "-15 days",
        ),
        (
            "SELECT (justify_interval(interval '3000 hours'))::text",
            "4 mons 5 days",
        ),
        (
            "SELECT (justify_interval(interval '1 mon 45 days 50 hours'))::text",
            "2 mons 17 days 02:00:00",
        ),
        (
            "SELECT (justify_interval(interval '-30 hours'))::text",
            "-1 days -06:00:00",
        ),
        (
            "SELECT (justify_interval(interval '2 mons -10 days 50 hours'))::text",
            "1 mon 22 days 02:00:00",
        ),
        // justify_hours alone does not re-fold days into months.
        (
            "SELECT (justify_hours(interval '3000 hours'))::text",
            "125 days",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn timestamp_minus_timestamp_is_interval() {
    // Defect #19: TIMESTAMP - TIMESTAMP is an interval (days split
    // truncating toward zero, same-sign time remainder), scalar,
    // vector/column and aggregate paths alike.
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT (TIMESTAMP '2024-01-16 12:00:00' - TIMESTAMP '2024-01-15 11:00:00')::text",
            "1 day 01:00:00",
        ),
        (
            "SELECT (TIMESTAMP '2024-01-15 11:00:00' - TIMESTAMP '2024-01-16 12:00:00')::text",
            "-1 days -01:00:00",
        ),
        (
            "SELECT (TIMESTAMP '2024-01-15 12:00:00' - TIMESTAMP '2024-01-15 11:00:00')::text",
            "01:00:00",
        ),
        (
            "SELECT (TIMESTAMP '2024-01-15 11:00:00' - TIMESTAMP '2024-01-15 12:00:00')::text",
            "-01:00:00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    match ok(
        &e,
        "SELECT TIMESTAMP '2024-01-16 12:00:00' - TIMESTAMP '2024-01-15 11:00:00'",
    ) {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Interval]),
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        one(
            &e,
            "SELECT pg_typeof(TIMESTAMP '2024-01-16 12:00:00' - TIMESTAMP '2024-01-15 11:00:00')"
        ),
        "interval"
    );
    // Over a column (vector path), and inside an aggregate.
    ok(&e, "CREATE TABLE tt19 (ts TIMESTAMP, v LONG)");
    ok(
        &e,
        "INSERT INTO tt19 VALUES ('2024-01-16 12:00:00', 1), ('2024-01-15 11:00:00', 2)",
    );
    assert_eq!(
        one(
            &e,
            "SELECT (ts - TIMESTAMP '2024-01-15 11:00:00')::text FROM tt19 WHERE v = 1"
        ),
        "1 day 01:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT (max(ts - TIMESTAMP '2024-01-15 11:00:00'))::text FROM tt19"
        ),
        "1 day 01:00:00"
    );
}

/// #271: grouping / distinct / join identity of an INTERVAL value
/// must not depend on the session `intervalstyle` in effect when
/// the key is built vs compared. The same three interval rows are
/// grouped, distincted and joined under each of the four styles on
/// one engine (a session SET between operations); counts must be
/// identical every time. INTERVAL storage (table columns, matview
/// columns) is refused under every style, so no stored-column
/// index/PK key can carry a styled interval today — pinned here so
/// a future storage type inherits the binary-key rule.
#[test]
fn interval_key_paths_style_independent() {
    let e = Engine::in_memory();
    let rows = |sql: &str| match ok(&e, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    };
    let src = "SELECT INTERVAL '1 year 2 mons' AS iv \
               UNION ALL SELECT INTERVAL '1 year 2 mons' \
               UNION ALL SELECT INTERVAL '3 days 04:05:06'";
    // DISTINCT over a computed interval expression of stored rows
    // (365d, 365d, 368d -> 2 distinct values). A DISTINCT over a
    // materialised interval subquery is refused by the result
    // column storing step under every style (pre-existing carrier
    // limitation, not a style difference — see report).
    ok(&e, "CREATE TABLE ivs271 (ts TIMESTAMP, v LONG)");
    ok(
        &e,
        "INSERT INTO ivs271 VALUES ('2024-01-01 00:00:00', 1), \
         ('2024-01-01 00:00:00', 2), ('2024-01-04 00:00:00', 3)",
    );
    let mut examined = 0u64;
    for style in ["postgres", "sql_standard", "iso_8601", "postgres_verbose"] {
        ok(&e, &format!("SET intervalstyle = '{style}'"));
        // GROUP BY: two groups with counts 2 and 1, every style.
        let grouped = rows(&format!(
            "SELECT COUNT(*) FROM ({src}) s GROUP BY iv ORDER BY COUNT(*) DESC"
        ));
        examined += grouped.len() as u64;
        assert_eq!(
            grouped,
            vec![vec![Some("2".to_string())], vec![Some("1".to_string())]],
            "GROUP BY on interval changed under style {style}"
        );
        // DISTINCT: same two distinct interval values.
        assert_eq!(
            one(
                &e,
                "SELECT COUNT(*) FROM (SELECT DISTINCT ts - TIMESTAMP '2023-01-01 00:00:00' AS iv FROM ivs271)"
            ),
            "2",
            "DISTINCT on interval changed under style {style}"
        );
        examined += 1;
        // JOIN on interval equality across derived relations:
        // '1 year 2 mons' (14 months) matches '14 mons'.
        assert_eq!(
            one(
                &e,
                "SELECT COUNT(*) FROM (SELECT INTERVAL '1 year 2 mons' AS iv) a \
                 JOIN (SELECT INTERVAL '14 mons' AS iv) b ON a.iv = b.iv"
            ),
            "1",
            "JOIN on interval changed under style {style}"
        );
        examined += 1;
        // INTERVAL as a stored column (hence any index/PK/unique or
        // matview key over one) is refused identically per style.
        assert!(
            e.execute("CREATE TABLE bad271 (iv INTERVAL)").is_err(),
            "interval column must stay refused under style {style}"
        );
        assert!(
            e.execute("CREATE MATERIALIZED VIEW mv271 AS SELECT INTERVAL '1 day' AS iv")
                .is_err(),
            "interval matview column must stay refused under style {style}"
        );
        examined += 2;
    }
    ok(&e, "SET intervalstyle = 'postgres'");
    assert!(examined >= 16, "examined only {examined} cases");
}

/// #282: interval identity for GROUP BY / DISTINCT / set ops / JOIN /
/// ORDER BY must agree with `=` (PostgreSQL compares by normalised
/// total: 1 month = 30 days, 1 day = 24 hours), not by the raw
/// `(months, days, ns)` triple or rendered text. The pair
/// ('1 mon', '30 days') is equal, so every path must see one value;
/// ('1 mon', '31 days') are genuinely different and must stay two.
#[test]
fn interval_identity_agrees_with_equality_282() {
    let e = Engine::in_memory();
    let rows = |sql: &str| match ok(&e, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    };
    let mut examined = 0u64;
    // `=` sanity (already PostgreSQL-correct before the fix).
    for (sql, want) in [
        ("SELECT INTERVAL '1 mon' = INTERVAL '30 days'", "t"),
        ("SELECT INTERVAL '1 day' = INTERVAL '24 hours'", "t"),
        ("SELECT INTERVAL '1 mon' = INTERVAL '31 days'", "f"),
        ("SELECT INTERVAL '1 mon -15 days' = INTERVAL '15 days'", "t"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
        examined += 1;
    }
    let src = "SELECT INTERVAL '1 mon' AS iv UNION ALL SELECT INTERVAL '30 days'";
    // GROUP BY: one group of 2.
    let grouped = rows(&format!("SELECT COUNT(*) FROM ({src}) s GROUP BY iv"));
    examined += grouped.len() as u64;
    assert_eq!(
        grouped,
        vec![vec![Some("2".to_string())]],
        "GROUP BY must put equal intervals in one group"
    );
    // COUNT(DISTINCT iv): 1.
    assert_eq!(
        one(&e, &format!("SELECT COUNT(DISTINCT iv) FROM ({src}) s")),
        "1",
        "COUNT(DISTINCT iv)"
    );
    examined += 1;
    // DISTINCT subquery: 1 row.
    assert_eq!(
        one(
            &e,
            &format!("SELECT COUNT(*) FROM (SELECT DISTINCT iv FROM ({src}) s) t")
        ),
        "1",
        "DISTINCT"
    );
    examined += 1;
    // Set operations.
    for (sql, want) in [
        (
            "SELECT COUNT(*) FROM (SELECT INTERVAL '1 mon' AS iv UNION SELECT INTERVAL '30 days') s",
            "1",
        ),
        (
            "SELECT COUNT(*) FROM (SELECT INTERVAL '1 mon' AS iv INTERSECT SELECT INTERVAL '30 days') s",
            "1",
        ),
        (
            "SELECT COUNT(*) FROM (SELECT INTERVAL '1 mon' AS iv EXCEPT SELECT INTERVAL '30 days') s",
            "0",
        ),
        (
            "SELECT COUNT(*) FROM (SELECT INTERVAL '30 days' AS iv EXCEPT SELECT INTERVAL '1 mon') s",
            "0",
        ),
        // 24 hours = 1 day, and a mixed-sign pair, dedupe the same way.
        (
            "SELECT COUNT(*) FROM (SELECT INTERVAL '1 day' AS iv UNION SELECT INTERVAL '24 hours') s",
            "1",
        ),
        (
            "SELECT COUNT(*) FROM (SELECT INTERVAL '1 mon -15 days' AS iv UNION SELECT INTERVAL '15 days') s",
            "1",
        ),
        // Genuinely different totals stay distinct.
        (
            "SELECT COUNT(*) FROM (SELECT INTERVAL '1 mon' AS iv UNION SELECT INTERVAL '31 days') s",
            "2",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
        examined += 1;
    }
    // Equality JOIN across derived relations.
    assert_eq!(
        one(
            &e,
            "SELECT COUNT(*) FROM (SELECT INTERVAL '1 mon' AS iv) a \
             JOIN (SELECT INTERVAL '30 days' AS iv) b ON a.iv = b.iv"
        ),
        "1",
        "JOIN on equal intervals"
    );
    examined += 1;
    // ORDER BY over a derived relation must order by normalised
    // total, not by rendered text: '2 mons -45 days' (=15d) precedes
    // '1 mon' (=30d); text order would put '1 mon' first.
    let ordered = rows(
        "SELECT iv FROM (SELECT INTERVAL '1 mon' AS iv \
         UNION ALL SELECT INTERVAL '2 mons -45 days') s ORDER BY iv",
    );
    examined += ordered.len() as u64;
    assert_eq!(
        ordered,
        vec![
            vec![Some("2 mons -45 days".to_string())],
            vec![Some("1 mon".to_string())],
        ],
        "ORDER BY on intervals must use the normalised total"
    );
    // Same check through the time field: 1 day (24h) < 25 hours < 2 days.
    let ordered = rows(
        "SELECT iv FROM (SELECT INTERVAL '2 days' AS iv \
         UNION ALL SELECT INTERVAL '25 hours' \
         UNION ALL SELECT INTERVAL '1 day') s ORDER BY iv",
    );
    examined += ordered.len() as u64;
    assert_eq!(
        ordered,
        vec![
            vec![Some("1 day".to_string())],
            vec![Some("25:00:00".to_string())],
            vec![Some("2 days".to_string())],
        ],
        "ORDER BY on interval time fields must use the normalised total"
    );
    assert!(examined >= 20, "examined only {examined} cases");
}
