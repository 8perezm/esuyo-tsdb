//! Sqllogictest-style suite runner: executes every record in
//! `tests/sql/*.test` against both an in-memory engine and an on-disk
//! engine (fresh instance per file, state carries within a file).
//!
//! Record format (blank-line separated):
//!
//! ```text
//! statement ok
//! <SQL>
//!
//! statement error
//! <SQL>
//!
//! query <types> [rowsort]
//! <SQL>
//! ----
//! <expected rows, tab-separated, NULL for nulls>
//! ```
//!
//! Lines starting with `#` are comments.

use esuyo_tsdb::{Engine, QueryResult};

#[derive(Debug)]
enum Record {
    StatementOk(String),
    StatementError(String),
    Query {
        sql: String,
        types: String,
        rowsort: bool,
        expected: Vec<Vec<Option<String>>>,
    },
}

fn parse_suite(text: &str) -> Vec<Record> {
    let lines: Vec<&str> = text.lines().collect();
    let mut records = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i].trim();
        if line.is_empty() || line.starts_with('#') {
            i += 1;
            continue;
        }
        if let Some(rest) = line.strip_prefix("statement ok") {
            let _ = rest;
            i += 1;
            let sql = take_sql(&lines, &mut i);
            records.push(Record::StatementOk(sql));
        } else if line.starts_with("statement error") {
            i += 1;
            let sql = take_sql(&lines, &mut i);
            records.push(Record::StatementError(sql));
        } else if let Some(rest) = line.strip_prefix("query") {
            let header: Vec<&str> = rest.split_whitespace().collect();
            let types = header.first().copied().unwrap_or("").to_string();
            let rowsort = header.contains(&"rowsort");
            i += 1;
            let sql = take_sql_until_separator(&lines, &mut i);
            let mut expected = Vec::new();
            while i < lines.len() && !lines[i].trim().is_empty() {
                let row: Vec<Option<String>> = lines[i]
                    .split('\t')
                    .map(|tok| {
                        if tok == "NULL" {
                            None
                        } else {
                            Some(tok.to_string())
                        }
                    })
                    .collect();
                expected.push(row);
                i += 1;
            }
            records.push(Record::Query {
                sql,
                types,
                rowsort,
                expected,
            });
        } else {
            panic!("unrecognized suite line {i}: {line:?}");
        }
    }
    records
}

/// Collect SQL lines until a blank line.
fn take_sql(lines: &[&str], i: &mut usize) -> String {
    let mut sql = Vec::new();
    while *i < lines.len() && !lines[*i].trim().is_empty() {
        sql.push(lines[*i]);
        *i += 1;
    }
    sql.join("\n")
}

/// Collect SQL lines until the `----` separator line.
fn take_sql_until_separator(lines: &[&str], i: &mut usize) -> String {
    let mut sql = Vec::new();
    while *i < lines.len() && lines[*i].trim() != "----" {
        sql.push(lines[*i]);
        *i += 1;
    }
    assert!(*i < lines.len(), "query record without ---- separator");
    *i += 1; // consume separator
    sql.join("\n")
}

fn run_records(engine: &Engine, records: &[Record], label: &str) -> usize {
    for (idx, record) in records.iter().enumerate() {
        let ctx = format!("{label} record #{idx}");
        match record {
            Record::StatementOk(sql) => {
                engine
                    .execute(sql)
                    .unwrap_or_else(|e| panic!("{ctx}: statement ok failed: {sql}\nerror: {e}"));
            }
            Record::StatementError(sql) => {
                assert!(
                    engine.execute(sql).is_err(),
                    "{ctx}: statement error unexpectedly succeeded: {sql}"
                );
            }
            Record::Query {
                sql,
                types,
                rowsort,
                expected,
            } => {
                let result = engine
                    .execute(sql)
                    .unwrap_or_else(|e| panic!("{ctx}: query failed: {sql}\nerror: {e}"));
                let rs = match result {
                    QueryResult::Rows(rs) => rs,
                    other => panic!("{ctx}: expected rows for {sql}, got {other:?}"),
                };
                assert_eq!(
                    types.chars().count(),
                    rs.column_count(),
                    "{ctx}: type string {types:?} vs {} columns for {sql}",
                    rs.column_count()
                );
                let mut actual = rs.to_text_rows();
                let mut want = expected.clone();
                if *rowsort {
                    actual.sort();
                    want.sort();
                }
                assert_eq!(actual, want, "{ctx}: wrong rows for {sql}");
            }
        }
    }
    records.len()
}

fn run_suite_file(file: &str) -> usize {
    let path = format!("{}/tests/sql/{file}", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
    let records = parse_suite(&text);

    let mem = Engine::in_memory();
    let n_mem = run_records(&mem, &records, &format!("{file} [memory]"));

    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk engine");
    let n_disk = run_records(&disk, &records, &format!("{file} [disk]"));

    assert_eq!(n_mem, n_disk);
    n_mem
}

macro_rules! suite_test {
    ($name:ident, $file:expr) => {
        #[test]
        fn $name() {
            let n = run_suite_file($file);
            assert!(n > 0, "suite {} must not be empty", $file);
        }
    };
}

suite_test!(suite_joins, "joins.test");
suite_test!(suite_subqueries, "subqueries.test");
suite_test!(suite_functions2, "functions2.test");
suite_test!(suite_basic, "basic.test");
suite_test!(suite_expressions, "expressions.test");
suite_test!(suite_aggregates, "aggregates.test");
suite_test!(suite_ddl, "ddl.test");
suite_test!(suite_errors, "errors.test");
suite_test!(suite_timeseries, "timeseries.test");
suite_test!(suite_window_join, "window_join.test");
suite_test!(suite_windows, "windows.test");

/// The brief asks for roughly 120+ statements across the suites.
#[test]
fn suites_cover_at_least_120_statements() {
    let mut total = 0;
    for file in [
        "basic.test",
        "expressions.test",
        "aggregates.test",
        "ddl.test",
        "errors.test",
        "joins.test",
        "subqueries.test",
        "functions2.test",
        "timeseries.test",
        "windows.test",
        "window_join.test",
    ] {
        let path = format!("{}/tests/sql/{file}", env!("CARGO_MANIFEST_DIR"));
        let text = std::fs::read_to_string(&path).expect("suite file exists");
        total += parse_suite(&text).len();
    }
    assert!(
        total >= 120,
        "expected at least 120 statements across suites, found {total}"
    );
}
