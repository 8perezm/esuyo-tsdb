//! #238: statement-dispatch gates must keep their exact pre-fix
//! matching behaviour after switching from whole-text lowercasing
//! to allocation-free case-insensitive prefix tests: keywords match
//! in any case, derived tokens (table/column names, aliases, lock
//! modes) keep the old lowercased form, bug-compatible prefix
//! quirks are preserved, and gate keywords inside string literals
//! or quoted identifiers do not trigger the gates.

use esuyo_tsdb::{Engine, QueryResult, Value};

fn rows_of(e: &Engine, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    match e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}")) {
        QueryResult::Rows(rs) => (rs.column_names().to_vec(), rs.rows().to_vec()),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn one_text(e: &Engine, sql: &str) -> Option<String> {
    match e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}")) {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next())
            .flatten(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn engine() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, id SERIAL, sym SYMBOL, v LONG, s TEXT)")
        .expect("create");
    e.execute("INSERT INTO t (ts, sym, v, s) VALUES ('2026-12-11 10:00:00', 'a', 7, 'x')")
        .expect("insert");
    e
}

/// `SELECT pg_get_serial_sequence(...)` interception: any-case
/// keywords, literal arguments lowercased as before, alias forms.
#[test]
fn pg_get_serial_sequence_any_case_and_args() {
    let e = engine();
    assert_eq!(
        one_text(&e, "SELECT pg_get_serial_sequence('t', 'id')").as_deref(),
        Some("t_id_seq")
    );
    assert_eq!(
        one_text(&e, "SeLeCt PG_GET_SERIAL_SEQUENCE('T', 'ID')").as_deref(),
        Some("t_id_seq")
    );
    assert_eq!(
        one_text(
            &e,
            "  SELECT   pg_get_serial_sequence ( 't' , 'id' ) AS seqname ; "
        )
        .as_deref(),
        Some("t_id_seq")
    );
    // Non-serial column and unknown table still return NULL.
    assert_eq!(
        one_text(&e, "SELECT pg_get_serial_sequence('t', 'v')"),
        None
    );
    assert_eq!(
        one_text(&e, "SELECT pg_get_serial_sequence('nope', 'id')"),
        None
    );
    // A literal merely mentioning the call is untouched, and a
    // non-word `select` prefix does not reach the gate.
    assert_eq!(
        one_text(&e, "SELECT 'pg_get_serial_sequence(''t'', ''id'')'").as_deref(),
        Some("pg_get_serial_sequence('t', 'id')")
    );
    assert!(e
        .execute("SELECTpg_get_serial_sequence('t', 'id')")
        .is_err());
}

/// `SELECT esuyo_wait_for_seq(...)` interception (standalone: seq 0
/// is already reached): any-case keywords, alias column name
/// lowercased exactly as the old whole-text version returned it.
#[test]
fn wait_for_seq_any_case_and_alias_lowercased() {
    let e = engine();
    let (cols, rows) = rows_of(&e, "SELECT ESUYO_WAIT_FOR_SEQ(0, 10)");
    assert_eq!(cols, vec!["esuyo_wait_for_seq".to_string()]);
    assert_eq!(rows, vec![vec![Value::Bool(true)]]);

    let (cols, rows) = rows_of(&e, "select Esuyo_Wait_For_Seq(0, 10) AS MyAlias");
    assert_eq!(cols, vec!["myalias".to_string()]);
    assert_eq!(rows, vec![vec![Value::Bool(true)]]);

    let (cols, rows) = rows_of(&e, "SELECT esuyo_wait_for_seq(0, 10)::boolean AS W");
    assert_eq!(cols, vec!["w".to_string()]);
    assert_eq!(rows, vec![vec![Value::Bool(true)]]);

    // Bare alias keeps its whole name (`asw` is not `AS w`).
    let (cols, _) = rows_of(&e, "SELECT esuyo_wait_for_seq(0, 10) asw");
    assert_eq!(cols, vec!["asw".to_string()]);

    // Timeout on a standalone engine for seq > 0 is false.
    let (_, rows) = rows_of(&e, "SELECT esuyo_wait_for_seq(999999, 10)");
    assert_eq!(rows, vec![vec![Value::Bool(false)]]);

    assert!(e.execute("SELECT ESUYO_WAIT_FOR_SEQ(0, 10), 42").is_err());
    assert_eq!(
        one_text(&e, "SELECT 'esuyo_wait_for_seq(0, 10)'").as_deref(),
        Some("esuyo_wait_for_seq(0, 10)")
    );
}

/// Engine-level `SHOW esuyo_*` interception: any-case name, quoted
/// name, canonical lowercase column name returned.
#[test]
fn repl_show_any_case() {
    let e = engine();
    let (cols, _) = rows_of(&e, "SHOW ESUYO_APPLIED_SEQ");
    assert_eq!(cols, vec!["esuyo_applied_seq".to_string()]);
    let (cols, rows) = rows_of(&e, "show \"Esuyo_Status\"");
    assert_eq!(cols, vec!["esuyo_status".to_string()]);
    assert_eq!(rows[0][0], Value::Text("role=standalone".to_string()));
    let (cols, _) = rows_of(&e, "  ShOw   esuyo_term ; ");
    assert_eq!(cols, vec!["esuyo_term".to_string()]);
}

/// `VERIFY TABLE <name>`: any-case keywords, table name lowercased
/// before lookup (including in the not-found error), trailing junk
/// falls through to the parser.
#[test]
fn verify_table_any_case() {
    let e = engine();
    let (_, rows) = rows_of(&e, "VERIFY TABLE t");
    // Why not exactly one row: the in-memory handle also lists its
    // schema/epoch partition, so pin status + case-equivalence
    // instead of the partition count (observed 2 rows on main).
    assert!(!rows.is_empty());
    assert!(
        rows.iter()
            .all(|r| r[2] == Value::Text("in-memory".to_string())),
        "{rows:?}"
    );
    let (_, rows2) = rows_of(&e, "verify table T;");
    assert_eq!(rows, rows2);
    match e.execute("VERIFY TABLE NOPE") {
        Err(err) => assert!(err.to_string().contains("nope"), "{err}"),
        other => panic!("expected not-found error, got {other:?}"),
    }
    assert!(e.execute("VERIFY TABLE t extra").is_err());
    // A literal mentioning the gate is not intercepted.
    assert_eq!(
        one_text(&e, "SELECT 'verify table t'").as_deref(),
        Some("verify table t")
    );
}

/// `LOCK TABLE ...`: any-case keywords and modes, bug-compatible
/// `TABLEX` prefix strip preserved from the old implementation.
#[test]
fn lock_table_any_case() {
    let e = engine();
    for sql in [
        "LOCK TABLE t",
        "lock table t in access share mode",
        "Lock Table t In Access Share Mode Nowait",
        "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT NOWAIT",
        "  LOCK   TABLE   t  ;  ",
        // Bug-compatible: the old gate stripped the "table" prefix
        // without a word boundary, so TABLEX locks table "x".
        "LOCK TABLEX",
    ] {
        match e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}")) {
            QueryResult::Command { tag, .. } => assert_eq!(tag, "LOCK TABLE", "{sql}"),
            other => panic!("expected LOCK TABLE ack for {sql}, got {other:?}"),
        }
    }
    assert!(e.execute("LOCKTABLE t").is_err());
}

/// Gate keywords inside literals/quoted identifiers of ordinary
/// statements never trigger a gate, and ordinary mixed-case
/// statements keep working.
#[test]
fn gate_keywords_in_literals_do_not_match() {
    let e = engine();
    e.execute(
        "InSeRt InTo t (ts, sym, v, s) VaLuEs \
         ('2026-12-11 11:00:00', 'b', 8, 'lock table t show esuyo_applied_seq')",
    )
    .expect("mixed-case insert");
    assert_eq!(
        one_text(&e, "SELECT s FROM t WHERE v = 8").as_deref(),
        Some("lock table t show esuyo_applied_seq")
    );
    let (_, rows) = rows_of(&e, "SELECT v AS \"lock\" FROM t WHERE v = 8");
    assert_eq!(rows, vec![vec![Value::Long(8)]]);
    // Long-tail statement: gate keywords deep in a literal of a
    // long INSERT are data, not dispatch.
    let pad = "x".repeat(70_000);
    let sql =
        format!("INSERT INTO t (ts, sym, v, s) VALUES ('2026-12-11 12:00:00', 'c', 9, '{pad}')");
    e.execute(&sql).expect("long insert");
    assert_eq!(
        one_text(&e, "SELECT v FROM t WHERE sym = 'c' AND v = 9").as_deref(),
        Some("9")
    );
}
