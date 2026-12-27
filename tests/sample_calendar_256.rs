//! Issue #256: SAMPLE BY calendar month/year/week units, bare
//! one-letter units, `ALIGN TO CALENDAR WITH OFFSET`, and
//! `FROM ... TO ...` anchored ranges with FILL pre-fill.
//!
//! Expected values were probed against the reference dialect on
//! this same dataset (the differential harness in
//! jobs/sql/sample-calendar-256-harness, private repo). One
//! deliberate local convention is kept: `FILL(NULL)` synthetic
//! buckets report count 0 (see tests/ext_aggregates.rs), where the
//! reference reports NULL counts.

use esuyo_tsdb::{Engine, QueryResult, Value};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn engine() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    e.execute(
        "INSERT INTO trades VALUES \
         ('2024-02-28 12:00:00','CAL',10.0,1),\
         ('2024-02-29 12:00:00','CAL',11.0,1),\
         ('2024-03-01 04:00:00','CAL',12.0,1),\
         ('2024-03-01 12:00:00','CAL',13.0,1),\
         ('2024-03-15 12:00:00','CAL',14.0,1),\
         ('2024-12-31 23:00:00','CAL',15.0,1),\
         ('2025-01-01 01:00:00','CAL',16.0,1),\
         ('2025-06-15 12:00:00','CAL',17.0,1),\
         ('2026-12-11 09:30:00','CAL',18.0,1),\
         ('2026-12-11 09:30:00','AAPL',100.0,10),\
         ('2026-12-11 09:31:00','AAPL',101.0,20),\
         ('2026-12-11 10:05:00','AAPL',110.0,40),\
         ('2026-12-12 09:30:00','AAPL',120.0,50),\
         ('2026-12-11 09:30:00','MSFT',200.0,5),\
         ('2026-12-11 10:05:00','MSFT',220.0,7),\
         ('2024-03-10 06:30:00','DST',1.0,1),\
         ('2024-03-10 07:30:00','DST',2.0,1),\
         ('2024-03-10 08:30:00','DST',3.0,1),\
         ('2024-11-03 05:30:00','DST',4.0,1),\
         ('2024-11-03 06:30:00','DST',5.0,1),\
         ('2024-11-03 07:30:00','DST',6.0,1),\
         ('2024-03-31 00:30:00','LDN',1.0,1),\
         ('2024-03-31 01:30:00','LDN',2.0,1),\
         ('2024-03-31 02:30:00','LDN',3.0,1),\
         ('2024-10-27 00:30:00','LDN',4.0,1),\
         ('2024-10-27 01:30:00','LDN',5.0,1),\
         ('2024-10-27 02:30:00','LDN',6.0,1),\
         ('2024-01-31 12:00:00','CLP',1.0,1),\
         ('2024-02-29 12:00:00','CLP',2.0,1),\
         ('2024-03-30 12:00:00','CLP',3.0,1),\
         ('2024-03-31 12:00:00','CLP',4.0,1),\
         ('2024-04-30 12:00:00','CLP',5.0,1)",
    )
    .expect("insert trades");
    e
}

fn pairs(rs: &[Vec<Option<String>>]) -> Vec<(&str, &str)> {
    rs.iter()
        .map(|r| (r[0].as_deref().unwrap_or(""), r[1].as_deref().unwrap_or("")))
        .collect()
}

#[test]
fn calendar_month_and_year_buckets() {
    let e = engine();
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' SAMPLE BY 1M ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-02-01 00:00:00", "2"), // incl. leap day 2024-02-29
            ("2024-03-01 00:00:00", "3"),
            ("2024-12-01 00:00:00", "1"),
            ("2025-01-01 00:00:00", "1"),
            ("2025-06-01 00:00:00", "1"),
            ("2026-12-01 00:00:00", "1"),
        ],
        "{rs:?}"
    );
    // Bare M is the same month unit; bare y the same year unit.
    let bare_m = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' SAMPLE BY M ORDER BY ts",
    );
    assert_eq!(pairs(&bare_m), pairs(&rs));
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' SAMPLE BY 1y ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-01-01 00:00:00", "6"),
            ("2025-01-01 00:00:00", "2"),
            ("2026-01-01 00:00:00", "1"),
        ],
        "{rs:?}"
    );
    let bare_y = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' SAMPLE BY y ORDER BY ts",
    );
    assert_eq!(pairs(&bare_y), pairs(&rs));
    // Multi-month buckets are epoch-anchored (1970-01): 2M buckets
    // start Jan/Mar/May/... .
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' SAMPLE BY 2M ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-01-01 00:00:00", "2"),
            ("2024-03-01 00:00:00", "3"),
            ("2024-11-01 00:00:00", "1"),
            ("2025-01-01 00:00:00", "1"),
            ("2025-05-01 00:00:00", "1"),
            ("2026-11-01 00:00:00", "1"),
        ],
        "{rs:?}"
    );
    // FILL(NULL) steps real calendar months between observations.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' SAMPLE BY 1M FILL(NULL) ORDER BY ts",
    );
    assert_eq!(rs.len(), 35, "Feb2024..Dec2026 months: {rs:?}");
    assert_eq!(rs[2][0].as_deref(), Some("2024-04-01 00:00:00"));
    assert_eq!(rs[2][1].as_deref(), Some("0"));
}

#[test]
fn week_and_bare_units() {
    let e = engine();
    // ISO Monday weeks (2026-12-07 is a Monday), bare w included.
    for unit in ["1w", "w"] {
        let rs = rows(
            &e,
            &format!(
                "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' SAMPLE BY {unit} ORDER BY ts"
            ),
        );
        assert_eq!(
            pairs(&rs),
            vec![("2026-12-07 00:00:00", "4")],
            "{unit}: {rs:?}"
        );
    }
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' SAMPLE BY h ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2026-12-11 09:00:00", "2"),
            ("2026-12-11 10:00:00", "1"),
            ("2026-12-12 09:00:00", "1"),
        ],
        "{rs:?}"
    );
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' SAMPLE BY d ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![("2026-12-11 00:00:00", "3"), ("2026-12-12 00:00:00", "1"),],
        "{rs:?}"
    );
}

#[test]
fn calendar_units_with_time_zones() {
    let e = engine();
    // New York month boundaries: the 2024-03-01 04:00Z row is still
    // February local (Feb 29 23:00 EST).
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' \
         SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-02-01 05:00:00", "3"),
            ("2024-03-01 05:00:00", "2"),
            ("2024-12-01 05:00:00", "2"),
            ("2025-06-01 04:00:00", "1"),
            ("2026-12-01 05:00:00", "1"),
        ],
        "{rs:?}"
    );
    // London DST days are 23h/25h buckets labelled by start instant.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='LDN' \
         SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/London' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![("2024-03-31 00:00:00", "3"), ("2024-10-26 23:00:00", "3"),],
        "{rs:?}"
    );
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='LDN' \
         SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'Europe/London' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![("2024-03-01 00:00:00", "3"), ("2024-09-30 23:00:00", "3"),],
        "{rs:?}"
    );
}

#[test]
fn align_to_calendar_with_offset() {
    let e = engine();
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' \
         SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '02:00' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![("2026-12-11 02:00:00", "3"), ("2026-12-12 02:00:00", "1"),],
        "{rs:?}"
    );
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' \
         SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '-05:00' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![("2026-12-10 19:00:00", "3"), ("2026-12-11 19:00:00", "1"),],
        "{rs:?}"
    );
    // Offset also shifts calendar month buckets.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CAL' \
         SAMPLE BY 1M ALIGN TO CALENDAR WITH OFFSET '02:00' ORDER BY ts",
    );
    assert_eq!(rs.len(), 5, "{rs:?}");
    assert_eq!(rs[2][0].as_deref(), Some("2024-12-01 02:00:00"));
    assert_eq!(rs[2][1].as_deref(), Some("2")); // Dec 31 + Jan 1 rows
                                                // Offset in a zone: wall-clock offset, DST gap/repeat aware.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='DST' \
         SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York' WITH OFFSET '02:00' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-03-09 07:00:00", "1"),
            ("2024-03-10 07:00:00", "2"),
            ("2024-11-02 06:00:00", "2"),
            ("2024-11-03 07:00:00", "1"),
        ],
        "{rs:?}"
    );
}

#[test]
fn from_to_anchored_ranges() {
    let e = engine();
    let q = |extra: &str| {
        format!(
            "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' \
             SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-14' {extra} ORDER BY ts"
        )
    };
    // Half-open [FROM, TO): TO's own bucket is excluded.
    let rs = rows(&e, &q("FILL(NULL)"));
    assert_eq!(
        pairs(&rs),
        vec![
            ("2026-12-10 00:00:00", "0"),
            ("2026-12-11 00:00:00", "3"),
            ("2026-12-12 00:00:00", "1"),
            ("2026-12-13 00:00:00", "0"),
        ],
        "{rs:?}"
    );
    // FROM anchors the grid phase: a mid-bucket FROM starts buckets
    // at FROM itself, not at the floored boundary.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' \
         SAMPLE BY 1d FROM '2026-12-10 12:00' TO '2026-12-14' FILL(NULL) ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2026-12-10 12:00:00", "3"),
            ("2026-12-11 12:00:00", "1"),
            ("2026-12-12 12:00:00", "0"),
            ("2026-12-13 12:00:00", "0"),
        ],
        "{rs:?}"
    );
    // A mid-bucket TO admits the bucket starting before it.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' \
         SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-14 12:00' FILL(NULL) ORDER BY ts",
    );
    assert_eq!(rs.len(), 5, "{rs:?}");
    assert_eq!(rs[4][0].as_deref(), Some("2026-12-14 00:00:00"));
    // No FILL: FROM..TO only restricts/anchors; nothing synthesised.
    let rs = rows(&e, &q(""));
    assert_eq!(
        pairs(&rs),
        vec![("2026-12-11 00:00:00", "3"), ("2026-12-12 00:00:00", "1"),],
        "{rs:?}"
    );
    // LINEAR emits nothing outside the observed span.
    let rs = rows(&e, &q("FILL(LINEAR)"));
    assert_eq!(rs.len(), 2, "{rs:?}");
    assert_eq!(rs[0][0].as_deref(), Some("2026-12-11 00:00:00"));
    // PREV: pre-first synthetic is all-NULL; post-last carries prev.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' \
         SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-14' FILL(PREV) ORDER BY ts",
    );
    assert_eq!(rs.len(), 4, "{rs:?}");
    assert_eq!(rs[0][1], None, "pre-first PREV row: {rs:?}");
    assert_eq!(rs[3][0].as_deref(), Some("2026-12-13 00:00:00"));
    assert_eq!(rs[3][1].as_deref(), Some("1"));
    // Keyed: every observed key pre/post-fills the full range.
    let rs = rows(
        &e,
        "SELECT ts, sym, count(*) AS n FROM trades WHERE sym IN ('AAPL','MSFT') \
         SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-14' FILL(NULL) ORDER BY ts, sym",
    );
    assert_eq!(rs.len(), 8, "{rs:?}");
    // Empty keyless emits the range; empty keyed emits nothing.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='NOPE' \
         SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-13' FILL(NULL) ORDER BY ts",
    );
    assert_eq!(rs.len(), 3, "{rs:?}");
    let rs = rows(
        &e,
        "SELECT ts, sym, count(*) AS n FROM trades WHERE sym='NOPE' \
         SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-13' FILL(NULL) ORDER BY ts, sym",
    );
    assert!(rs.is_empty(), "{rs:?}");
    // Month anchors clamp per target month from the anchor day.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CLP' \
         SAMPLE BY 1M FROM '2024-01-31' TO '2024-05-02' FILL(NULL) ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-01-31 00:00:00", "1"),
            ("2024-02-29 00:00:00", "2"),
            ("2024-03-31 00:00:00", "1"),
            ("2024-04-30 00:00:00", "1"),
        ],
        "{rs:?}"
    );
    // ALIGN TO FIRST OBSERVATION month buckets anchor at the first
    // observation instant with the same clamping.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='CLP' \
         SAMPLE BY 1M ALIGN TO FIRST OBSERVATION ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-01-31 12:00:00", "1"),
            ("2024-02-29 12:00:00", "2"),
            ("2024-03-31 12:00:00", "1"),
            ("2024-04-30 12:00:00", "1"),
        ],
        "{rs:?}"
    );
    // FROM..TO combined with a trailing ALIGN forms (reference order).
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='AAPL' \
         SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-13' FILL(NULL) \
         ALIGN TO CALENDAR WITH OFFSET '02:00' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2026-12-10 02:00:00", "0"),
            ("2026-12-11 02:00:00", "3"),
            ("2026-12-12 02:00:00", "1"),
        ],
        "{rs:?}"
    );
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE sym='DST' \
         SAMPLE BY 1d FROM '2024-03-09' TO '2024-03-12' FILL(NULL) \
         ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts",
    );
    assert_eq!(
        pairs(&rs),
        vec![
            ("2024-03-09 05:00:00", "0"),
            ("2024-03-10 05:00:00", "3"),
            ("2024-03-11 04:00:00", "0"),
        ],
        "{rs:?}"
    );
}

#[test]
fn calendar_form_errors_are_loud() {
    let e = engine();
    let bad = [
        // WITH OFFSET needs ALIGN TO CALENDAR first.
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d WITH OFFSET '02:00'",
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d ALIGN TO FIRST OBSERVATION WITH OFFSET '02:00'",
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '2:00'",
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '25:00'",
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '02:00' TIME ZONE 'UTC'",
        // FROM..TO must directly follow the interval.
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d FILL(NULL) FROM '2026-12-10' TO '2026-12-14'",
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York' FROM '2026-12-10' TO '2026-12-14' FILL(NULL)",
        // Reversed range.
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d FROM '2026-12-14' TO '2026-12-10' FILL(NULL)",
        // FROM-TO is incompatible with align-to-first.
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d FROM '2026-12-10' TO '2026-12-14' FILL(NULL) ALIGN TO FIRST OBSERVATION",
        // Bare units are one letter from the reference set only.
        "SELECT ts, count(*) FROM trades SAMPLE BY ms",
        "SELECT ts, count(*) FROM trades SAMPLE BY H",
        "SELECT ts, count(*) FROM trades SAMPLE BY 1Y",
        "SELECT ts, count(*) FROM trades SAMPLE BY 1W",
        // Spaced calendar units are refused (compact only).
        "SELECT ts, count(*) FROM trades SAMPLE BY 1 y",
        // Bad FROM timestamp.
        "SELECT ts, count(*) FROM trades SAMPLE BY 1d FROM 'not-a-date' TO '2026-12-14' FILL(NULL)",
    ];
    for sql in bad {
        assert!(e.execute(sql).is_err(), "must be refused: {sql}");
    }
}

// ---------------------------------------------------------------------
// Issue #272: every week-spelled bucket function must agree with
// SAMPLE BY 1w (ISO Monday), over the review's 12,038-row shape
// (38 edge rows + 12,000 pseudo-random rows incl. pre-1970), plus
// DST-zone timestamptz rows. `date_bin` is the documented exception:
// it is PostgreSQL's origin-anchored binning (the reference dialect
// has no `date_bin`), so it agrees with SAMPLE BY 1w only from a
// Monday origin. Day-spelled 7-day widths ('7d', '7 days') are fixed
// epoch-stride durations in both SAMPLE BY and the reference
// dialect's `timestamp_floor`, and stay Thursday-anchored here.
// Expected Mondays are computed in this test from civil-date
// arithmetic, independent of product code.

fn t_civil_from_days(z_in: i64) -> (i64, u32, u32) {
    let z = z_in + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn t_days_from_civil(y_in: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y_in - 1 } else { y_in };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

fn t_fmt_ts(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (y, m, d) = t_civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}",
        tod / 3_600,
        (tod % 3_600) / 60,
        tod % 60
    )
}

fn t_parse_days(date: &str) -> i64 {
    let y: i64 = date[0..4].parse().unwrap();
    let m: u32 = date[5..7].parse().unwrap();
    let d: u32 = date[8..10].parse().unwrap();
    t_days_from_civil(y, m, d)
}

fn t_monday_str(ts_text: &str) -> String {
    let days = t_parse_days(&ts_text[0..10]);
    let monday = days - (days + 3).rem_euclid(7);
    t_fmt_ts(monday * 86_400)
}

fn t_thursday_str(ts_text: &str) -> String {
    let days = t_parse_days(&ts_text[0..10]);
    let thu = days.div_euclid(7) * 7;
    t_fmt_ts(thu * 86_400)
}

#[test]
fn week_functions_agree_with_sample_by_1w_272() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE wk272 (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create wk272");
    // The review oracle's 38 edge rows.
    let edge = [
        "2024-03-30 23:30:00",
        "2024-03-31 00:30:00",
        "2024-03-31 01:30:00",
        "2024-03-31 02:30:00",
        "2024-10-27 00:30:00",
        "2024-10-27 01:30:00",
        "2024-10-27 02:30:00",
        "2024-03-09 23:30:00",
        "2024-03-10 06:30:00",
        "2024-03-10 07:30:00",
        "2024-11-03 05:30:00",
        "2024-11-03 06:30:00",
        "2024-11-03 07:30:00",
        "2023-01-31 12:00:00",
        "2023-02-28 12:00:00",
        "2023-03-31 12:00:00",
        "2024-01-31 12:00:00",
        "2024-02-29 12:00:00",
        "2024-03-31 12:00:00",
        "1899-12-31 12:00:00",
        "1900-02-28 12:00:00",
        "1900-03-01 12:00:00",
        "1999-12-31 12:00:00",
        "2000-02-29 12:00:00",
        "2000-03-01 12:00:00",
        "2099-12-31 12:00:00",
        "2100-02-28 12:00:00",
        "2100-03-01 12:00:00",
        "1969-12-28 23:59:59",
        "1969-12-29 00:00:00",
        "1969-12-31 23:59:59",
        "1970-01-01 00:00:00",
        "1960-02-29 12:00:00",
        "2026-12-10 12:00:00",
        "2026-12-11 09:30:00",
        "2026-12-11 10:00:00",
        "2026-12-13 09:30:00",
        "2026-12-15 09:30:00",
    ];
    assert_eq!(edge.len(), 38);
    // 12,000 deterministic pseudo-random rows in the review's shape:
    // 70% in 2024-2026, 30% spread 1900-2100 (incl. pre-1970).
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move || {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };
    let mut texts: Vec<String> = edge.iter().map(|s| s.to_string()).collect();
    for i in 0..12_000u64 {
        let (base, span) = if i % 10 < 7 {
            (1_704_067_200i64, 3 * 365 * 86_400u64) // 2024-01-01Z
        } else {
            (-2_208_988_800i64, 200 * 365 * 86_400u64) // 1900-01-01Z
        };
        let sec = base + ((next() >> 11) % span) as i64;
        texts.push(t_fmt_ts(sec));
    }
    assert_eq!(texts.len(), 12_038);
    for (chunk_start, chunk) in texts.chunks(1000).enumerate() {
        let vals: Vec<String> = chunk
            .iter()
            .enumerate()
            .map(|(j, t)| {
                let sym = if (chunk_start * 1000 + j) % 2 == 0 {
                    "AAPL"
                } else {
                    "MSFT"
                };
                format!("('{t}','{sym}',1.0)")
            })
            .collect();
        e.execute(&format!("INSERT INTO wk272 VALUES {}", vals.join(",")))
            .expect("insert wk272 chunk");
    }

    // (a) Per-row: every week-spelled function equals the
    // independently computed ISO Monday, for all 12,038 rows.
    let rs = rows(
        &e,
        "SELECT ts, date_trunc('week', ts), timestamp_floor('1w', ts), \
         timestamp_floor('1 week', ts), timestamp_floor('w', ts), \
         xbar('1 week', ts), bar('1 week', ts), time_bucket('1 week', ts) \
         FROM wk272 ORDER BY ts",
    );
    assert_eq!(rs.len(), 12_038, "row agreement N");
    for r in &rs {
        let expect = t_monday_str(r[0].as_deref().expect("ts"));
        for (col, v) in r[1..].iter().enumerate() {
            assert_eq!(
                v.as_deref(),
                Some(expect.as_str()),
                "col {col} ts={} expect Monday {expect}",
                r[0].as_deref().unwrap_or("")
            );
        }
    }

    // (b) Label-set agreement with SAMPLE BY, 1w and 2w, keyless and
    // keyed (the keyed GROUP BY forms exercise the kernel rewrites,
    // which must decline week widths to the generic path).
    let labels = |sql: &str| -> Vec<Vec<Option<String>>> { rows(&e, sql) };
    let sample_1w = labels("SELECT ts, count(*) AS n FROM wk272 SAMPLE BY 1w ORDER BY ts");
    for expr in [
        "date_trunc('week', ts)",
        "timestamp_floor('1w', ts)",
        "xbar('1 week', ts)",
        "bar('1 week', ts)",
        "time_bucket('1 week', ts)",
    ] {
        let got = labels(&format!(
            "SELECT {expr} AS b, count(*) AS n FROM wk272 GROUP BY b ORDER BY b"
        ));
        assert_eq!(got, sample_1w, "1w label/count agreement: {expr}");
    }
    let sample_2w = labels("SELECT ts, count(*) AS n FROM wk272 SAMPLE BY 2w ORDER BY ts");
    for expr in [
        "timestamp_floor('2w', ts)",
        "xbar('2 weeks', ts)",
        "time_bucket('2 weeks', ts)",
    ] {
        let got = labels(&format!(
            "SELECT {expr} AS b, count(*) AS n FROM wk272 GROUP BY b ORDER BY b"
        ));
        assert_eq!(got, sample_2w, "2w label/count agreement: {expr}");
    }
    let sample_keyed =
        labels("SELECT ts, sym, count(*) AS n FROM wk272 SAMPLE BY 1w ORDER BY ts, sym");
    let keyed = labels(
        "SELECT xbar('1 week', ts) AS b, sym, count(*) AS n FROM wk272 \
         GROUP BY sym, xbar('1 week', ts) ORDER BY b, sym",
    );
    // Same (label, sym, count) triples, possibly in different order.
    let norm = |v: &[Vec<Option<String>>]| {
        let mut out: Vec<String> = v
            .iter()
            .map(|r| {
                r.iter()
                    .map(|c| c.clone().unwrap_or_default())
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect();
        out.sort();
        out
    };
    assert_eq!(norm(&keyed), norm(&sample_keyed), "keyed 1w agreement");

    // (c) Day-spelled 7-day widths stay epoch (Thursday) buckets.
    let rs = rows(
        &e,
        "SELECT ts, timestamp_floor('7d', ts), timestamp_floor('7 days', ts), \
         xbar('7 days', ts), time_bucket('7 days', ts) FROM wk272 ORDER BY ts",
    );
    assert_eq!(rs.len(), 12_038);
    for r in &rs {
        let expect = t_thursday_str(r[0].as_deref().expect("ts"));
        for v in &r[1..] {
            assert_eq!(v.as_deref(), Some(expect.as_str()), "7d epoch: {r:?}");
        }
    }

    // (d) date_bin keeps PostgreSQL's origin-anchored rule: a Monday
    // origin agrees with SAMPLE BY 1w; the epoch (Thursday) origin
    // gives Thursday labels (PG oracle, 2026-12-22).
    let rs = rows(
        &e,
        "SELECT date_bin('1 week', ts, timestamp '1969-12-29 00:00:00') AS b, \
         count(*) AS n FROM wk272 GROUP BY b ORDER BY b",
    );
    assert_eq!(rs, sample_1w, "date_bin Monday-origin agreement");
    for (ts, expect) in [
        ("2026-12-11 09:30:00", "2026-12-10 00:00:00"),
        ("1969-12-31 23:59:59", "1969-12-25 00:00:00"),
        ("1970-01-01 00:00:00", "1970-01-01 00:00:00"),
    ] {
        let rs = rows(
            &e,
            &format!(
                "SELECT date_bin('1 week', ts, timestamp '1970-01-01 00:00:00') \
                 FROM wk272 WHERE ts = '{ts}'"
            ),
        );
        assert_eq!(rs.len(), 1, "{ts}: {rs:?}");
        assert_eq!(
            rs[0][0].as_deref(),
            Some(expect),
            "date_bin epoch origin {ts}"
        );
    }
}

#[test]
fn week_functions_dst_zones_272() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE wk272tz (ts TIMESTAMPTZ, px DOUBLE)")
        .expect("create wk272tz");
    // Chronological (instant UTC, NY zoned rendering, NY plain-UTC
    // instant, London zoned rendering, London plain-UTC instant) —
    // Mondays hand-checked against the 2024 DST transitions (NY
    // spring 2024-03-10, fall 2024-11-03; London spring 2024-03-31,
    // fall 2024-10-27).
    let cases: &[(&str, &str, &str, &str, &str)] = &[
        (
            "2024-03-10 06:30:00+00",
            "2024-03-04 00:00:00-05",
            "2024-03-04 05:00:00",
            "2024-03-04 00:00:00+00",
            "2024-03-04 00:00:00",
        ),
        (
            "2024-03-10 07:30:00+00",
            "2024-03-04 00:00:00-05",
            "2024-03-04 05:00:00",
            "2024-03-04 00:00:00+00",
            "2024-03-04 00:00:00",
        ),
        (
            "2024-03-11 03:30:00+00",
            "2024-03-04 00:00:00-05",
            "2024-03-04 05:00:00",
            "2024-03-11 00:00:00+00",
            "2024-03-11 00:00:00",
        ),
        (
            "2024-03-11 04:30:00+00",
            "2024-03-11 00:00:00-04",
            "2024-03-11 04:00:00",
            "2024-03-11 00:00:00+00",
            "2024-03-11 00:00:00",
        ),
        (
            "2024-03-31 01:30:00+00",
            "2024-03-25 00:00:00-04",
            "2024-03-25 04:00:00",
            "2024-03-25 00:00:00+00",
            "2024-03-25 00:00:00",
        ),
        (
            "2024-10-27 01:30:00+00",
            "2024-10-21 00:00:00-04",
            "2024-10-21 04:00:00",
            "2024-10-21 00:00:00+01",
            "2024-10-20 23:00:00",
        ),
        (
            "2024-11-03 05:30:00+00",
            "2024-10-28 00:00:00-04",
            "2024-10-28 04:00:00",
            "2024-10-28 00:00:00+00",
            "2024-10-28 00:00:00",
        ),
        (
            "2024-11-04 05:30:00+00",
            "2024-11-04 00:00:00-05",
            "2024-11-04 05:00:00",
            "2024-11-04 00:00:00+00",
            "2024-11-04 00:00:00",
        ),
    ];
    let vals: Vec<String> = cases.iter().map(|c| format!("('{}',1.0)", c.0)).collect();
    e.execute(&format!("INSERT INTO wk272tz VALUES {}", vals.join(",")))
        .expect("insert wk272tz");

    // Collect everything first, reset the zone, then assert (a
    // failed assert must not leak the session zone into other tests
    // sharing this thread).
    type Collected = Vec<(String, Vec<Vec<Option<String>>>, Vec<Vec<Option<String>>>)>;
    let mut collected: Collected = Vec::new();
    for zone in ["America/New_York", "Europe/London"] {
        e.execute(&format!("SET TIME ZONE '{zone}'"))
            .expect("set zone");
        let fns = rows(
            &e,
            "SELECT date_trunc('week', ts), timestamp_floor('1w', ts), \
             time_bucket('1 week', ts), xbar('1 week', ts) \
             FROM wk272tz ORDER BY ts",
        );
        let sample = rows(
            &e,
            &format!(
                "SELECT ts FROM wk272tz SAMPLE BY 1w ALIGN TO CALENDAR \
                 TIME ZONE '{zone}' ORDER BY ts"
            ),
        );
        collected.push((zone.to_string(), fns, sample));
    }
    e.execute("RESET TIME ZONE").expect("reset zone");

    for (zone, fns, sample) in &collected {
        let is_ny = zone == "America/New_York";
        assert_eq!(fns.len(), cases.len(), "{zone}");
        for (r, c) in fns.iter().zip(cases.iter()) {
            let (zoned, plain) = if is_ny { (c.1, c.2) } else { (c.3, c.4) };
            // date_trunc / timestamp_floor / time_bucket render in
            // the session zone; xbar renders its plain timestamp,
            // i.e. the bucket instant in UTC.
            assert_eq!(r[0].as_deref(), Some(zoned), "{zone} date_trunc {}", c.0);
            assert_eq!(
                r[1].as_deref(),
                Some(zoned),
                "{zone} timestamp_floor {}",
                c.0
            );
            assert_eq!(r[2].as_deref(), Some(zoned), "{zone} time_bucket {}", c.0);
            assert_eq!(r[3].as_deref(), Some(plain), "{zone} xbar {}", c.0);
        }
        // SAMPLE BY collapses equal buckets: compare distinct sets
        // of zoned label renderings (the zoned SAMPLE BY label
        // column is timestamptz-typed and renders in the zone).
        let mut expect_set: Vec<&str> = cases
            .iter()
            .map(|c| if is_ny { c.1 } else { c.3 })
            .collect();
        expect_set.sort();
        expect_set.dedup();
        let got_set: Vec<&str> = sample
            .iter()
            .map(|r| r[0].as_deref().unwrap_or(""))
            .collect();
        assert_eq!(got_set, expect_set, "{zone} SAMPLE BY 1w labels");
    }
}

/// #283: the interval argument is parsed once when constant (the
/// vector path's broadcast argument / the scalar cache), but a
/// column-valued or `$1`-parameter interval must give byte-identical
/// results to the constant form for every round-2 spelling —
/// including the week-spelling rule (`'1w'`/`'1 week'` Monday vs
/// `'7d'`/`'7 days'` epoch Thursday) and NULL handling.
#[test]
fn bucket_interval_const_column_param_agree_283() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE iv283 (ts TIMESTAMP, iv TEXT, ivs SYMBOL)")
        .expect("create iv283");
    // Three timestamps: Friday morning, Friday mid-morning, Sunday.
    // 2026-12-11 is a Friday; its ISO Monday is 2026-12-07 and its
    // epoch (Thursday) week starts 2026-12-10.
    let timestamps = [
        "2026-12-11 09:30:00",
        "2026-12-11 10:05:00",
        "2026-12-13 09:30:00",
    ];
    // Spellings accepted by timestamp_floor (compact + verbose).
    let floor_spellings = ["1h", "1d", "1w", "2w", "1 week", "7 days"];
    // Expected floor of the first timestamp under each spelling.
    let expect_first: &[(&str, &str)] = &[
        ("1h", "2026-12-11 09:00:00"),
        ("1d", "2026-12-11 00:00:00"),
        ("1w", "2026-12-07 00:00:00"),
        ("2w", "2026-11-30 00:00:00"), // 2-week grid: block starts Mon 2026-11-30
        ("1 week", "2026-12-07 00:00:00"),
        ("7 days", "2026-12-10 00:00:00"),
    ];
    let mut examined = 0usize;
    for sp in floor_spellings {
        for t in timestamps {
            e.execute(&format!("INSERT INTO iv283 VALUES ('{t}','{sp}','{sp}')"))
                .expect("insert iv283");
            examined += 1;
        }
    }
    // One NULL-interval row. (A NULL timestamp cannot be inserted:
    // `ts` is the designated timestamp column. NULL-timestamp cases
    // below use scalar SELECTs instead.)
    e.execute("INSERT INTO iv283 VALUES ('2026-12-11 09:30:00',NULL,NULL)")
        .expect("insert null iv");
    examined += 1;

    let param_rows = |sql: &str, params: &[Value]| -> Vec<Vec<Option<String>>> {
        match e.execute_params(sql, params) {
            Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
            other => panic!("{sql}: {other:?}"),
        }
    };

    for (sp, &(_, expect)) in floor_spellings.iter().zip(expect_first) {
        let where_iv = format!("WHERE iv = '{sp}'");
        let const_rs = rows(
            &e,
            &format!("SELECT timestamp_floor('{sp}', ts) FROM iv283 {where_iv} ORDER BY ts"),
        );
        let col_rs = rows(
            &e,
            &format!("SELECT timestamp_floor(iv, ts) FROM iv283 {where_iv} ORDER BY ts"),
        );
        let sym_rs = rows(
            &e,
            &format!("SELECT timestamp_floor(ivs, ts) FROM iv283 {where_iv} ORDER BY ts"),
        );
        let par_rs = param_rows(
            &format!("SELECT timestamp_floor($1, ts) FROM iv283 {where_iv} ORDER BY ts"),
            &[Value::Text(sp.to_string())],
        );
        assert_eq!(const_rs.len(), 3, "{sp}");
        assert_eq!(col_rs, const_rs, "column iv disagrees for {sp}");
        assert_eq!(sym_rs, const_rs, "symbol ivs disagrees for {sp}");
        assert_eq!(par_rs, const_rs, "param $1 disagrees for {sp}");
        assert_eq!(
            const_rs[0][0].as_deref(),
            Some(expect),
            "{sp} round-2 floor of {}",
            timestamps[0]
        );
        examined += 4 * 3;
    }

    // The other bucket functions: const == column == param, for the
    // verbose spellings and (since #261) the compact spellings
    // timestamp_floor accepts.
    e.execute("CREATE TABLE iv283v (ts TIMESTAMP, iv TEXT)")
        .expect("create iv283v");
    for sp in [
        "1 hour", "1 day", "1 week", "2 weeks", "7 days", "1h", "1w", "7d",
    ] {
        for t in timestamps {
            e.execute(&format!("INSERT INTO iv283v VALUES ('{t}','{sp}')"))
                .expect("insert iv283v verbose");
        }
        for f in ["xbar", "bar", "time_bucket"] {
            let where_iv = format!("WHERE iv = '{sp}'");
            let const_rs = rows(
                &e,
                &format!("SELECT {f}('{sp}', ts) FROM iv283v {where_iv} ORDER BY ts"),
            );
            let col_rs = rows(
                &e,
                &format!("SELECT {f}(iv, ts) FROM iv283v {where_iv} ORDER BY ts"),
            );
            let par_rs = param_rows(
                &format!("SELECT {f}($1, ts) FROM iv283v {where_iv} ORDER BY ts"),
                &[Value::Text(sp.to_string())],
            );
            assert_eq!(col_rs, const_rs, "{f} column disagrees for {sp}");
            assert_eq!(par_rs, const_rs, "{f} param disagrees for {sp}");
            examined += 3 * const_rs.len();
        }
    }

    // NULL arguments are NULL in every form. A NULL timestamp
    // cannot be stored in the designated column, so the NULL-ts
    // forms are scalar SELECTs (constant and $2-parameter).
    let rs = rows(
        &e,
        "SELECT timestamp_floor(NULL, '2026-12-11 09:30:00'), \
         timestamp_floor('1h', NULL), xbar('1 hour', NULL), \
         time_bucket(NULL, '2026-12-11 09:30:00')",
    );
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert!(
        rs[0].iter().all(Option::is_none),
        "NULL args must stay NULL: {rs:?}"
    );
    let rs = param_rows(
        "SELECT timestamp_floor($1, $2)",
        &[Value::Text("1h".to_string()), Value::Null],
    );
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert!(rs[0][0].is_none(), "NULL $2 must stay NULL: {rs:?}");
    let rs = param_rows(
        "SELECT timestamp_floor($1, ts) FROM iv283 WHERE iv IS NULL",
        &[Value::Null],
    );
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert!(rs[0][0].is_none(), "NULL $1 must stay NULL: {rs:?}");
    // The NULL-interval row through the column form.
    let rs = rows(
        &e,
        "SELECT timestamp_floor(iv, ts) FROM iv283 WHERE iv IS NULL",
    );
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert!(rs[0][0].is_none(), "NULL iv must stay NULL: {rs:?}");
    examined += 4;

    // Edge: a bad constant interval with only NULL timestamps never
    // reaches the parse (strict NULL short-circuit), matching the
    // pre-#283 scalar behaviour; with a live timestamp it errors.
    let rs = rows(&e, "SELECT timestamp_floor('junk', NULL)");
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert!(rs[0][0].is_none(), "{rs:?}");
    assert!(
        e.execute("SELECT timestamp_floor('junk', ts) FROM iv283 WHERE ts IS NOT NULL")
            .is_err(),
        "bad interval with live rows must error"
    );
    // Issue #261: xbar now accepts the compact spellings exactly as
    // timestamp_floor does (previously pinned as refused here).
    let xbar_rs = rows(
        &e,
        "SELECT xbar('1h', ts) FROM iv283 WHERE iv = '1h' ORDER BY ts",
    );
    let floor_rs = rows(
        &e,
        "SELECT timestamp_floor('1h', ts) FROM iv283 WHERE iv = '1h' ORDER BY ts",
    );
    assert_eq!(
        xbar_rs, floor_rs,
        "xbar('1h') must match timestamp_floor('1h')"
    );
    assert_eq!(xbar_rs.len(), 3, "{xbar_rs:?}");
    examined += 3;
    assert!(examined >= 100, "N={examined}");
}
