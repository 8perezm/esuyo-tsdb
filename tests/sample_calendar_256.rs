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

use esuyo_tsdb::{Engine, QueryResult};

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
