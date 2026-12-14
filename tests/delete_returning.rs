//! `DELETE ... RETURNING` over the library API (standalone disk and
//! in-memory). The returned rows must be exactly the rows this statement
//! removed: column lists, `*`, expressions and aliases all project with
//! the planned result types, and a second (no-match) run returns an empty
//! but correctly-typed row result.

use std::path::Path;

use esuyo_tsdb::{Engine, QueryResult, ResultSet, Value};

fn open(dir: &Path) -> Engine {
    Engine::open(dir).expect("open standalone engine")
}

fn create_and_insert(e: &Engine, table: &str) {
    e.execute(&format!(
        "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)"
    ))
    .expect("create");
    e.execute(&format!(
        "INSERT INTO {table} VALUES \
         ('2026-12-11 10:00:00', 'A', 1, 1.5), \
         ('2026-12-11 11:00:00', 'B', 2, 2.5), \
         ('2026-12-12 10:00:00', 'A', 3, 3.5), \
         ('2026-12-12 11:00:00', 'C', 4, 4.5)"
    ))
    .expect("insert");
}

fn rows(e: &Engine, sql: &str) -> ResultSet {
    match e.execute(sql).expect(sql) {
        QueryResult::Rows(rs) => rs,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn command(e: &Engine, sql: &str) -> (String, u64) {
    match e.execute(sql).expect(sql) {
        QueryResult::Command { tag, rows_affected } => (tag, rows_affected),
        other => panic!("{sql}: expected command, got {other:?}"),
    }
}

/// Deterministic text form (`NULL` for SQL NULL) for result comparison.
fn text(rs: &ResultSet) -> Vec<Vec<String>> {
    rs.to_text_rows()
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
                .collect()
        })
        .collect()
}

/// Exercise column lists, expressions and aliases on a disk table, and
/// check that the surviving rows are exactly the complement.
fn returning_shapes(e: &Engine, table: &str) {
    let rs = rows(
        e,
        &format!("DELETE FROM {table} WHERE n >= 2 RETURNING n, sym, n * 2 AS dbl, px + 1 AS px1"),
    );
    assert_eq!(
        rs.column_names,
        vec!["n", "sym", "dbl", "px1"],
        "RETURNING names/aliases"
    );
    let tr = text(&rs);
    assert_eq!(tr.len(), 3, "exactly the three matched rows");
    // Result rows follow physical (partition, row) order: day 11 then 12.
    assert_eq!(tr[0][0], "2");
    assert_eq!(tr[0][1], "B");
    assert_eq!(tr[0][2], "4");
    assert_eq!(tr[1][0], "3");
    assert_eq!(tr[2][0], "4");

    // The matching plain DELETE sees nothing: those rows are gone.
    assert_eq!(
        command(e, &format!("DELETE FROM {table} WHERE n >= 2")),
        ("DELETE".into(), 0)
    );

    // A RETURNING variant with no matches still returns a row description
    // with the same names/types but zero DataRows.
    let empty = rows(
        e,
        &format!("DELETE FROM {table} WHERE n > 100 RETURNING n, sym, n * 2 AS dbl, px + 1 AS px1"),
    );
    assert_eq!(empty.column_names, rs.column_names);
    assert!(empty.rows().is_empty());

    // `RETURNING *` expands the full schema in order.
    let star = rows(e, &format!("DELETE FROM {table} WHERE n = 1 RETURNING *"));
    assert_eq!(star.column_names, vec!["ts", "sym", "n", "px"]);
    assert_eq!(star.rows().len(), 1);
    assert!(matches!(star.rows()[0][2], Value::Long(1)));

    // The table is now empty (all four rows returned exactly once).
    let left = rows(e, &format!("SELECT n FROM {table}"));
    assert!(left.rows().is_empty(), "no row survived its DELETE");
}

#[test]
fn standalone_disk_returning_shapes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    create_and_insert(&e, "t");
    returning_shapes(&e, "t");
}

#[test]
fn in_memory_returning_shapes() {
    let e = Engine::in_memory();
    create_and_insert(&e, "t");
    returning_shapes(&e, "t");
}

#[test]
fn returning_composes_with_sealed_and_clustered_tables() {
    // A clustered table seals on date roll; RETURNING must still return
    // the exact rows that matched (positions survive tombstones).
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    e.execute("CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
        .expect("create");
    e.execute(
        "INSERT INTO c VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 11:00:00', 'B', 2), \
         ('2026-12-12 10:00:00', 'A', 3)",
    )
    .expect("insert");
    e.execute("SEAL TABLE c FOR DATE '2026-12-11'")
        .expect("seal");
    let rs = rows(&e, "DELETE FROM c WHERE sym = 'B' RETURNING n, sym");
    assert_eq!(rs.column_names, vec!["n", "sym"]);
    assert_eq!(text(&rs), vec![vec!["2".to_string(), "B".to_string()]]);
    assert_eq!(
        text(&rows(&e, "SELECT n FROM c")),
        vec![vec!["1"], vec!["3"]]
    );
}

#[test]
fn returning_predicate_types_and_nulls() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE ty (ts TIMESTAMP, sym SYMBOL, amt NUMERIC(10,2), flag BOOLEAN)")
        .expect("create");
    e.execute(
        "INSERT INTO ty VALUES \
         ('2026-12-11 10:00:00', 'A', 1.25, true), \
         ('2026-12-11 11:00:00', 'B', NULL, false)",
    )
    .expect("insert");
    let rs = rows(
        &e,
        "DELETE FROM ty WHERE amt IS NULL RETURNING sym, amt, flag, amt + 1 AS plus_one",
    );
    assert_eq!(rs.column_names, vec!["sym", "amt", "flag", "plus_one"]);
    let tr = text(&rs);
    assert_eq!(tr.len(), 1);
    assert_eq!(tr[0][0], "B");
    assert_eq!(tr[0][1], "NULL");
    assert_eq!(tr[0][2], "f");
    assert_eq!(tr[0][3], "NULL");
}
