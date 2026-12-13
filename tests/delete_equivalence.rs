//! After DELETE, every query must answer as it would on a table that
//! never held the deleted rows. A reader that ignores tombstones, or a
//! fast path answering from counts or indexes, shows up here.

mod equivalence;

use std::path::Path;

use equivalence::check;
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

/// Open the engine the way the library or a server does. A server with a
/// data directory always has a manual-mode replication state and WAL, so
/// run the same equivalence checks through both openings; replay on each
/// reopen must preserve every delete.
fn open_engine(dir: &Path, wal: bool) -> Engine {
    if wal {
        let state = ReplState::new(
            dir.to_path_buf(),
            ReplConfig {
                node_id: "leader".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        Engine::open_with_options(
            dir,
            EngineOptions {
                replication: Some(state),
                ..Default::default()
            },
        )
        .expect("open (WAL)")
    } else {
        Engine::open(dir).expect("open (standalone)")
    }
}

const ROWS: usize = 240;

#[derive(Clone, Copy)]
struct Row {
    day: usize,
    minute: usize,
    sym: &'static str,
    a: Option<i64>,
    b: Option<i64>,
    c: Option<f64>,
}

fn row(i: usize) -> Row {
    Row {
        day: 11 + i / (ROWS / 2),
        minute: i % (ROWS / 2),
        sym: ["AAA", "BBB", "CCC"][i % 3],
        a: (!i.is_multiple_of(11)).then_some((i % 7) as i64 - 3),
        b: (!i.is_multiple_of(13)).then_some((i % 5) as i64 * 4),
        c: (!i.is_multiple_of(17)).then_some((i % 9) as f64 * 0.25 - 1.0),
    }
}

fn literal(r: &Row) -> String {
    let int = |v: Option<i64>| v.map_or("NULL".to_string(), |v| v.to_string());
    format!(
        "('2026-12-{:02} {:02}:{:02}:00', '{}', {}, {}, {})",
        r.day,
        9 + r.minute / 60,
        r.minute % 60,
        r.sym,
        int(r.a),
        int(r.b),
        r.c.map_or("NULL".to_string(), |v| format!("{v:.2}")),
    )
}

fn insert(engine: &Engine, table: &str, rows: &[Row]) {
    if rows.is_empty() {
        return;
    }
    let values: Vec<String> = rows.iter().map(literal).collect();
    engine
        .execute(&format!("INSERT INTO {table} VALUES {}", values.join(", ")))
        .expect("insert");
}

type Matches = fn(&Row) -> bool;

/// Each entry is a WHERE clause and the same test in Rust.
const DELETES: &[&[(&str, Matches)]] = &[
    &[(" WHERE a = 2", |r| r.a == Some(2))],
    &[(" WHERE sym = 'BBB'", |r| r.sym == "BBB")],
    &[(" WHERE a IS NULL OR c > 0.5", |r| {
        r.a.is_none() || r.c.is_some_and(|c| c > 0.5)
    })],
    // A whole day.
    &[(
        " WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-12 00:00:00'",
        |r| r.day == 11,
    )],
    // The newest rows of the newest day.
    &[(" WHERE ts >= '2026-12-12 10:00:00'", |r| {
        r.day == 12 && r.minute >= 60
    })],
    // Several deletes on top of each other.
    &[
        (" WHERE b = 8", |r| r.b == Some(8)),
        (" WHERE sym = 'AAA' AND a < 0", |r| {
            r.sym == "AAA" && r.a.is_some_and(|a| a < 0)
        }),
        (" WHERE ts < '2026-12-11 09:30:00'", |r| {
            r.day == 11 && r.minute < 30
        }),
    ],
    // Everything.
    &[("", |_| true)],
];

fn delete(engine: &Engine, table: &str, clause: &str, expected: usize) {
    let sql = format!("DELETE FROM {table}{clause}");
    match engine.execute(&sql) {
        Ok(QueryResult::Rows(_)) => panic!("{sql}: returned rows"),
        Ok(other) => {
            let text = format!("{other:?}");
            assert!(
                text.contains(&expected.to_string()),
                "{sql}: expected {expected} rows, got {text}"
            );
        }
        Err(e) => panic!("{sql}: {e}"),
    }
}

fn run(ty: (&str, &str, &str), cluster: &str, wal: bool) -> Vec<String> {
    let mut failures = Vec::new();
    let (a, b, c) = ty;
    let transport = if wal { " wal" } else { "" };
    for (n, deletes) in DELETES.iter().enumerate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let stage = format!("{a}{cluster}{transport} delete set {n}");
        let engine = open_engine(dir.path(), wal);
        for table in ["kept", "kept_r", "gone", "gone_r"] {
            engine
                .execute(&format!(
                    "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, a {a}, b {b}, c {c}){cluster}"
                ))
                .expect("create");
        }
        let all: Vec<Row> = (0..ROWS).map(row).collect();
        let right: Vec<Row> = (0..ROWS).step_by(6).map(row).collect();
        let survives = |r: &Row| !deletes.iter().any(|(_, matches)| matches(r));
        let keep = |rows: &[Row]| rows.iter().copied().filter(survives).collect::<Vec<_>>();
        insert(&engine, "gone", &all);
        insert(&engine, "gone_r", &right);
        insert(&engine, "kept", &keep(&all));
        insert(&engine, "kept_r", &keep(&right));

        for (table, rows) in [("gone", &all), ("gone_r", &right)] {
            let mut live = rows.clone();
            for (clause, matches) in deletes.iter() {
                let before = live.len();
                live.retain(|r| !matches(r));
                delete(&engine, table, clause, before - live.len());
            }
        }
        failures.extend(check(&engine, "kept", "gone", &stage));

        drop(engine);
        let engine = open_engine(dir.path(), wal);
        failures.extend(check(
            &engine,
            "kept",
            "gone",
            &format!("{stage}, reopened"),
        ));

        // Appends after a delete must be visible, including rows the
        // earlier predicate would have matched.
        let later: Vec<Row> = (0..30)
            .map(|i| Row {
                day: 13,
                minute: i,
                ..row(i)
            })
            .collect();
        insert(&engine, "gone", &later);
        insert(&engine, "kept", &later);
        failures.extend(check(
            &engine,
            "kept",
            "gone",
            &format!("{stage}, appended"),
        ));

        if !cluster.is_empty() {
            for table in ["kept", "kept_r", "gone", "gone_r"] {
                // A day with no rows has no partition to seal.
                let _ = engine.execute(&format!("SEAL TABLE {table} FOR DATE '2026-12-11'"));
                let _ = engine.execute(&format!("SEAL TABLE {table} FOR DATE '2026-12-12'"));
            }
            failures.extend(check(&engine, "kept", "gone", &format!("{stage}, sealed")));
            drop(engine);
            let engine = open_engine(dir.path(), wal);
            failures.extend(check(
                &engine,
                "kept",
                "gone",
                &format!("{stage}, sealed and reopened"),
            ));
        }
    }
    failures
}

fn report(failures: Vec<String>) {
    assert!(
        failures.is_empty(),
        "{} query shapes differ:\n{}",
        failures.len(),
        failures
            .iter()
            .take(25)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn deleted_rows_are_gone_from_every_query() {
    report(run(("BIGINT", "BIGINT", "DOUBLE PRECISION"), "", false));
}

#[test]
fn deleted_rows_are_gone_from_narrow_columns() {
    report(run(("SMALLINT", "INTEGER", "REAL"), "", false));
}

#[test]
fn deleted_rows_are_gone_from_clustered_tables() {
    report(run(
        ("BIGINT", "BIGINT", "DOUBLE PRECISION"),
        " CLUSTER BY (sym)",
        false,
    ));
}

// The same equivalence checks through a server-like WAL engine: every
// DELETE is logged and replayed on each reopen, so a reader that ignores
// tombstones after replay shows up here too.
#[test]
fn wal_deleted_rows_are_gone_from_every_query() {
    report(run(("BIGINT", "BIGINT", "DOUBLE PRECISION"), "", true));
}

#[test]
fn wal_deleted_rows_are_gone_from_narrow_columns() {
    report(run(("SMALLINT", "INTEGER", "REAL"), "", true));
}

#[test]
fn wal_deleted_rows_are_gone_from_clustered_tables() {
    report(run(
        ("BIGINT", "BIGINT", "DOUBLE PRECISION"),
        " CLUSTER BY (sym)",
        true,
    ));
}
