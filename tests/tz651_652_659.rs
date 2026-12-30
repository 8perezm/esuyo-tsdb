//! Probe for #651/#652/#659 (temporary printing harness; becomes
//! assertions after oracle comparison).
use esuyo_tsdb::{Engine, QueryResult, Value};

fn run(e: &Engine, sql: &str) -> String {
    match e.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs
            .to_text_rows()
            .iter()
            .map(|r| {
                r.iter()
                    .map(|c| c.clone().unwrap_or_else(|| "NULL".into()))
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .collect::<Vec<_>>()
            .join(";"),
        Ok(other) => format!("OK:{other:?}"),
        Err(err) => format!("ERROR:{err}"),
    }
}

#[test]
fn probe_tz651_cases() {
    let e = Engine::in_memory();
    let sessions = [
        "UTC",
        "Asia/Kolkata",
        "Pacific/Chatham",
        "America/New_York",
        "Asia/Kathmandu",
        "Australia/Sydney",
    ];
    // (session, sql) — printed as PROBE|session|sql|result
    let mut cases: Vec<(String, String)> = Vec::new();
    let sqls: &[&str] = &[
        // #659 exact
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-04-06 14:00:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('hour', TIMESTAMP '2024-04-07 02:45:00', 'Pacific/Chatham')",
        "SELECT TIMESTAMPTZ '2024-04-06 14:00:00+00' AT TIME ZONE 'Pacific/Chatham'",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-04-06 13:00:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-04-06 13:30:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-04-06 14:30:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-04-06 15:00:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('day', TIMESTAMPTZ '2024-04-06 14:00:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('minute', TIMESTAMPTZ '2024-04-06 14:00:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-10-27 14:15:00+00', 'Pacific/Chatham')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-09-28 14:00:00+00', 'Pacific/Chatham')",
        // NY fold/gap exact transitions
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-11-03 06:00:00+00', 'America/New_York')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-11-03 05:30:00+00', 'America/New_York')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-11-03 06:30:00+00', 'America/New_York')",
        "SELECT date_trunc('hour', TIMESTAMPTZ '2024-03-10 07:00:00+00', 'America/New_York')",
        "SELECT date_trunc('day', TIMESTAMPTZ '2024-03-10 07:30:00+00', 'America/New_York')",
        "SELECT date_trunc('day', TIMESTAMPTZ '2024-11-03 06:30:00+00', 'America/New_York')",
        "SELECT TIMESTAMPTZ '2024-11-03 06:00:00+00' AT TIME ZONE 'America/New_York'",
        // #651
        "SELECT date_trunc('hour', TIMESTAMP '2024-01-15 12:00:00', 'America/New_York')",
        "SELECT date_trunc('day', TIMESTAMP '2024-01-15 12:00:00+05:30', 'UTC')",
        "SELECT date_trunc('day', TIMESTAMP '2024-03-10 02:30:00', 'America/New_York')",
        "SELECT date_trunc('week', TIMESTAMP '2024-01-15 12:00:00', 'UTC')",
        "SELECT date_trunc('month', TIMESTAMP '2024-01-15 12:00:00', 'UTC')",
        "SELECT date_trunc('day', DATE '2024-01-15', 'UTC')",
        "SELECT date_trunc('day', '2024-01-15 12:00:00', 'UTC')",
        "SELECT date_trunc('hour', '2024-01-15 12:00:00+05:30', 'America/New_York')",
        // #652 age variants
        "SELECT age(TIMESTAMP '2024-03-10 02:30:00', TIMESTAMPTZ '2024-03-10 00:00:00+00')",
        "SELECT age(TIMESTAMPTZ '2024-03-10 00:00:00+00', TIMESTAMP '2024-03-10 02:30:00')",
        "SELECT age(TIMESTAMP '2024-11-03 01:30:00', TIMESTAMPTZ '2024-11-03 00:00:00+00')",
        "SELECT age(TIMESTAMP '2024-11-03 01:30:00', TIMESTAMP '2024-11-03 06:30:00')",
        "SELECT age(DATE '2024-03-10', TIMESTAMPTZ '2024-03-10 00:00:00+00')",
        "SELECT age(TIMESTAMP '2024-03-10 03:30:00', TIMESTAMPTZ '2024-03-10 00:00:00+00')",
        "SELECT age('2024-03-10 02:30:00', TIMESTAMPTZ '2024-03-10 00:00:00+00')",
        // plain 2-arg controls (must not change)
        "SELECT date_trunc('day', TIMESTAMP '2024-01-15 12:00:00')",
        "SELECT date_trunc('day', TIMESTAMPTZ '2024-01-15 12:00:00+00')",
        "SELECT age(TIMESTAMP '2024-01-15 12:00:00', TIMESTAMP '2024-01-15 00:00:00')",
    ];
    for s in sessions {
        run(&e, &format!("SET TIME ZONE '{s}'"));
        for sql in sqls {
            cases.push((s.to_string(), sql.to_string()));
        }
    }
    // column cases per session
    run(
        &e,
        "CREATE TABLE m (ts TIMESTAMP, tstz TIMESTAMPTZ, d DATE)",
    );
    run(
        &e,
        "INSERT INTO m VALUES ('2024-04-07 02:45:00','2024-04-06 14:00:00+00','2024-04-07'),('2024-03-10 02:30:00','2024-03-10 00:00:00+00','2024-03-10'),('2024-01-15 12:00:00','2024-01-15 12:00:00+05:30','2024-01-15')",
    );
    let col_sqls: &[&str] = &[
        "SELECT date_trunc('hour', tstz, 'Pacific/Chatham') FROM m",
        "SELECT date_trunc('hour', ts, 'Pacific/Chatham') FROM m",
        "SELECT date_trunc('day', ts, 'UTC') FROM m",
        "SELECT date_trunc('day', ts, 'America/New_York') FROM m",
        "SELECT age(ts, tstz) FROM m",
        "SELECT age(tstz, ts) FROM m",
        "SELECT age(d, tstz) FROM m",
        "SELECT date_trunc('day', d, 'UTC') FROM m",
        "SELECT ts, date_trunc('hour', tstz, 'Pacific/Chatham') FROM m GROUP BY 1, 2",
        "SELECT date_trunc('hour', tstz, 'Pacific/Chatham'), count(*) FROM m GROUP BY 1",
    ];
    let mut out: Vec<String> = Vec::new();
    for s in sessions {
        run(&e, &format!("SET TIME ZONE '{s}'"));
        for sql in sqls {
            out.push(format!("PROBE|{s}|{sql}|{}", run(&e, sql)));
        }
        for sql in col_sqls {
            out.push(format!("PROBE|{s}|{sql}|{}", run(&e, sql)));
        }
        // typed params
        let wall_gap: i64 = 1_710_036_600_000_000_000; // set below via literal? unused placeholder
        let _ = wall_gap;
        for (sql, params, hints) in [
            (
                "SELECT date_trunc('hour', $1, 'Pacific/Chatham')",
                vec![Value::TimestampTz(1_712_412_000_000_000_000)],
                vec![Some(1184)],
            ),
            (
                "SELECT date_trunc('hour', $1, 'Pacific/Chatham')",
                vec![Value::Timestamp(1_712_457_900_000_000_000)],
                vec![Some(1114)],
            ),
            (
                "SELECT date_trunc('hour', $1, 'Pacific/Chatham')",
                vec![Value::Text("2024-04-07 02:45:00".into())],
                vec![None],
            ),
            (
                "SELECT age($1, $2)",
                vec![
                    Value::Timestamp(1_710_037_800_000_000_000),
                    Value::TimestampTz(1_710_028_800_000_000_000),
                ],
                vec![Some(1114), Some(1184)],
            ),
        ] {
            let r = match e.execute_params_typed(sql, &params, &hints) {
                Ok(QueryResult::Rows(rs)) => rs.to_text_rows()[0][0]
                    .clone()
                    .unwrap_or_else(|| "NULL".into()),
                Ok(o) => format!("OK:{o:?}"),
                Err(err) => format!("ERROR:{err}"),
            };
            out.push(format!("PROBE|{s}|PARAM {sql} {params:?}|{r}"));
        }
    }
    for line in &out {
        println!("{line}");
    }
    println!("PROBE_COUNT|{}", out.len());
}

/// #651/#652/#659 regressions. Every expectation is PostgreSQL
/// 18.7 output (oracle-verified; the exact-transition and fold
/// cases below are the cells that diverged pre-fix in the
/// 11,948-case differential, `tools/review-harness/tz651/`).
#[test]
fn tz651_652_659_regressions() {
    let e = Engine::in_memory();
    let one = |sql: &str| -> String {
        match e.execute(sql) {
            Ok(QueryResult::Rows(rs)) => rs.to_text_rows()[0][0]
                .clone()
                .unwrap_or_else(|| panic!("NULL result for {sql}")),
            other => panic!("statement failed: {sql}: {other:?}"),
        }
    };
    // #659: sub-day trunc in a named zone keeps the source offset.
    run(&e, "SET TIME ZONE 'Pacific/Chatham'");
    assert_eq!(
        one("SELECT date_trunc('hour', TIMESTAMPTZ '2024-04-06 14:00:00+00', 'Pacific/Chatham')"),
        "2024-04-07 03:00:00+13:45"
    );
    assert_eq!(
        one("SELECT date_trunc('hour', TIMESTAMP '2024-04-07 02:45:00', 'Pacific/Chatham')"),
        "2024-04-07 03:00:00+13:45"
    );
    assert_eq!(
        one("SELECT date_trunc('hour', TIMESTAMPTZ '2024-09-28 14:00:00+00', 'Pacific/Chatham')"),
        "2024-09-29 02:00:00+12:45"
    );
    run(&e, "SET TIME ZONE 'Australia/Lord_Howe'");
    assert_eq!(
        one("SELECT date_trunc('hour', TIMESTAMPTZ '2024-10-05 15:30:00+00', 'Australia/Lord_Howe')"),
        "2024-10-06 01:30:00+10:30"
    );
    run(&e, "SET TIME ZONE 'Pacific/Chatham'");
    assert_eq!(
        one("SELECT date_trunc('minute', TIMESTAMPTZ '2024-04-06 14:00:00+00', 'Pacific/Chatham')"),
        "2024-04-07 02:45:00+12:45"
    );
    // Day-and-larger re-determines the offset: spring-forward day
    // starts at the pre-transition midnight; a fall-back midnight
    // day-start resolves to the second occurrence (Havana), even
    // for a first-occurrence source.
    run(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one("SELECT date_trunc('day', TIMESTAMPTZ '2024-03-10 07:30:00+00', 'America/New_York')"),
        "2024-03-10 00:00:00-05"
    );
    run(&e, "CREATE TABLE h (tstz TIMESTAMPTZ)");
    run(&e, "INSERT INTO h VALUES ('2024-11-03 04:30:00+00')");
    run(&e, "SET TIME ZONE 'America/Havana'");
    assert_eq!(
        one("SELECT date_trunc('day', TIMESTAMPTZ '2024-11-03 04:30:00+00', 'America/Havana')"),
        "2024-11-03 00:00:00-05"
    );
    assert_eq!(
        one("SELECT date_trunc('day', tstz, 'America/Havana') FROM h"),
        "2024-11-03 00:00:00-05"
    );
    // Ordinary day truncation away from transitions is unchanged.
    assert_eq!(
        one("SELECT date_trunc('day', TIMESTAMPTZ '2024-11-04 04:30:00+00', 'America/Havana')"),
        "2024-11-03 00:00:00-05"
    );
    // #652: age flips on instants (Havana fold: DATE midnight
    // resolves to the second occurrence, so its instant is after
    // the first-occurrence timestamptz despite the earlier wall).
    assert_eq!(
        one("SELECT age(DATE '2024-11-03', TIMESTAMPTZ '2024-11-03 04:30:00+00')"),
        "-1 mons +29 days 23:30:00"
    );
    run(&e, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        one("SELECT age(TIMESTAMP '2024-03-10 02:30:00', TIMESTAMPTZ '2024-03-10 00:00:00+00')"),
        "08:30:00"
    );
    assert_eq!(
        one("SELECT age(TIMESTAMP '2023-01-10', TIMESTAMP '2024-03-15')"),
        "-1 years -2 mons -5 days"
    );
    // #651: plain timestamp casts in the SESSION zone first.
    run(&e, "SET TIME ZONE 'Asia/Kolkata'");
    assert_eq!(
        one("SELECT date_trunc('hour', TIMESTAMP '2024-01-15 12:00:00', 'America/New_York')"),
        "2024-01-15 11:30:00+05:30"
    );
    run(&e, "SET TIME ZONE 'Pacific/Chatham'");
    assert_eq!(
        one("SELECT date_trunc('day', TIMESTAMP '2024-01-15 12:00:00+05:30', 'UTC')"),
        "2024-01-14 13:45:00+13:45"
    );
    run(&e, "RESET TIME ZONE");
}

/// Broad differential probe: reads `session|sql` lines from the file
/// named by TZ651_CASES, executes each under its session zone and
/// prints PROBE|session|sql|result lines for the PG oracle compare.
#[test]
fn probe_cases_file() {
    let path = match std::env::var("TZ651_CASES") {
        Ok(p) => p,
        Err(_) => return,
    };
    let text = std::fs::read_to_string(&path).expect("cases file");
    let e = Engine::in_memory();
    let mut cur = String::new();
    let mut n = 0usize;
    for line in text.lines() {
        let Some((sess, sql)) = line.split_once('|') else {
            continue;
        };
        if sess != cur {
            let _ = run(&e, &format!("SET TIME ZONE '{sess}'"));
            cur = sess.to_string();
        }
        println!("PROBE|{sess}|{sql}|{}", run(&e, sql));
        n += 1;
    }
    println!("PROBE_COUNT|{n}");
}
