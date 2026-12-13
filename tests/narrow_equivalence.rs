//! SMALLINT, INTEGER and REAL columns must answer every query exactly as
//! BIGINT and DOUBLE PRECISION columns holding the same values do. The
//! narrow types have their own storage width, so a reader without an arm
//! for them tends to skip rows silently rather than fail.

mod equivalence;

use equivalence::check;
use esuyo_tsdb::Engine;

const ROWS: usize = 240;

/// Every value is small and a multiple of 0.25, so it is exact in all of
/// the types compared and sums do not depend on the float width.
fn values(i: usize) -> String {
    let sym = ["AAA", "BBB", "CCC"][i % 3];
    let a = if i.is_multiple_of(11) {
        "NULL".to_string()
    } else {
        ((i % 7) as i64 - 3).to_string()
    };
    let b = if i.is_multiple_of(13) {
        "NULL".to_string()
    } else {
        ((i % 5) * 4).to_string()
    };
    let c = if i.is_multiple_of(17) {
        "NULL".to_string()
    } else {
        format!("{:.2}", (i % 9) as f64 * 0.25 - 1.0)
    };
    let day = 11 + i / (ROWS / 2);
    let minute = i % (ROWS / 2);
    format!(
        "('2026-12-{day:02} {:02}:{:02}:00', '{sym}', {a}, {b}, {c})",
        9 + minute / 60,
        minute % 60
    )
}

fn load(engine: &Engine, name: &str, a: &str, b: &str, c: &str, cluster: &str) {
    for table in [name.to_string(), format!("{name}_r")] {
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, a {a}, b {b}, c {c}){cluster}"
            ))
            .expect("create");
    }
    let rows: Vec<String> = (0..ROWS).map(values).collect();
    engine
        .execute(&format!("INSERT INTO {name} VALUES {}", rows.join(", ")))
        .expect("insert");
    // A smaller right side with repeated keys.
    let right: Vec<String> = (0..ROWS).step_by(6).map(values).collect();
    engine
        .execute(&format!("INSERT INTO {name}_r VALUES {}", right.join(", ")))
        .expect("insert right");
}

fn run(engine: &Engine, cluster: &str, seal: bool, stage: &str) -> Vec<String> {
    load(
        engine,
        "wide",
        "BIGINT",
        "BIGINT",
        "DOUBLE PRECISION",
        cluster,
    );
    load(engine, "narrow", "SMALLINT", "INTEGER", "REAL", cluster);
    let mut failures = check(engine, "wide", "narrow", stage);
    if seal {
        for table in ["wide", "wide_r", "narrow", "narrow_r"] {
            engine
                .execute(&format!("SEAL TABLE {table} FOR DATE '2026-12-11'"))
                .expect("seal");
        }
        failures.extend(check(engine, "wide", "narrow", &format!("{stage}, sealed")));
    }
    failures
}

#[test]
fn narrow_columns_answer_like_wide_ones() {
    let mut failures = run(&Engine::in_memory(), "", false, "memory");
    let dir = tempfile::tempdir().expect("tempdir");
    failures.extend(run(
        &Engine::open(dir.path()).expect("open"),
        "",
        false,
        "disk",
    ));
    let dir = tempfile::tempdir().expect("tempdir");
    failures.extend(run(
        &Engine::open(dir.path()).expect("open"),
        " CLUSTER BY (sym)",
        true,
        "disk clustered",
    ));
    assert!(
        failures.is_empty(),
        "{} query shapes differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
