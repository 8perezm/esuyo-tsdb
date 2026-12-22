//! Catalog / monitoring views used by ORMs and JDBC tools.
//!
//! Expectations are built independently of the view implementation:
//! table names, column order and row counts come from
//! `information_schema.tables` / `information_schema.columns` (the
//! engine's own description of itself, a different code path),
//! and tuple counts from a small Python model in
//! `tests/fixtures/catalog_meta_model.py`. No expected row is copied from
//! the code that produces the view.

use esuyo_tsdb::sql::catalog_meta::{ConstraintKind, TableConstraint};
use esuyo_tsdb::{Engine, QueryResult};

fn text(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn col<'a>(rows: &'a [Vec<Option<String>>], name: &str, names: &[String]) -> &'a str {
    let i = names.iter().position(|n| n == name).expect("column");
    rows[0][i].as_deref().unwrap_or("NULL")
}

fn names(engine: &Engine, sql: &str) -> Vec<String> {
    match engine.execute(sql).unwrap() {
        QueryResult::Rows(rs) => rs.column_names.clone(),
        other => panic!("expected rows: {other:?}"),
    }
}

#[test]
fn plain_tables_report_no_invented_constraints_or_sequences() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .unwrap();
    e.execute(
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00','AAPL',190.5,100), \
         ('2026-12-12 10:00:00','MSFT',410.25,50), \
         ('2026-12-13 10:00:00','AAPL',191.0,10)",
    )
    .unwrap();

    // No table constraint was declared: every constraint view is empty.
    assert!(text(&e, "SELECT * FROM information_schema.table_constraints").is_empty());
    assert!(text(&e, "SELECT * FROM information_schema.key_column_usage").is_empty());
    assert!(text(&e, "SELECT * FROM pg_catalog.pg_constraint").is_empty());
    assert!(text(&e, "SELECT * FROM pg_catalog.pg_index").is_empty());

    // The engine's own table list is the source of truth for the row count.
    let tables = text(
        &e,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'",
    );
    assert_eq!(tables, vec![vec![Some("trades".into())]], "table list");

    let st = text(&e, "SELECT * FROM pg_stat_user_tables");
    assert_eq!(st.len(), 1, "one row per user table");
    let st_cols = names(&e, "SELECT * FROM pg_stat_user_tables");
    assert_eq!(col(&st, "relname", &st_cols), "trades");
    assert_eq!(col(&st, "n_live_tup", &st_cols), "3");
    assert_eq!(col(&st, "n_tup_ins", &st_cols), "3");
    assert_eq!(col(&st, "n_tup_upd", &st_cols), "0");
    assert_eq!(col(&st, "n_tup_del", &st_cols), "0");
    assert_eq!(col(&st, "last_vacuum", &st_cols), "NULL");

    // Partition column is documented as the extra row in this view.
    let info = text(&e, "SELECT * FROM esuyo_table_info");
    let info_cols = names(&e, "SELECT * FROM esuyo_table_info");
    assert_eq!(col(&info, "designated_timestamp", &info_cols), "ts");
    assert_eq!(col(&info, "row_count", &info_cols), "3");
}

#[test]
fn serial_columns_become_real_sequences() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE tick (id SERIAL, ts TIMESTAMP, px DOUBLE)")
        .unwrap();
    // PostgreSQL lists a SERIAL sequence as soon as the table exists,
    // before any row is inserted.
    assert_eq!(
        text(&e, "SELECT * FROM information_schema.sequences").len(),
        1
    );

    e.execute(
        "INSERT INTO tick (ts, px) VALUES \
         ('2026-12-11 10:00:00', 1.0), ('2026-12-11 10:00:01', 2.0)",
    )
    .unwrap();

    let seq = text(&e, "SELECT * FROM information_schema.sequences");
    assert_eq!(seq.len(), 1, "one SERIAL column -> one sequence");
    let cols = names(&e, "SELECT * FROM information_schema.sequences");
    assert_eq!(col(&seq, "sequence_name", &cols), "tick_id_seq");
    assert_eq!(col(&seq, "start_value", &cols), "1");
    assert_eq!(col(&seq, "increment", &cols), "1");
    assert_eq!(col(&seq, "cycle_option", &cols), "NO");

    // pg_class relkind 'S' is what psql \ds and pgjdbc read.
    let classes = text(
        &e,
        "SELECT relname FROM pg_catalog.pg_class WHERE relkind = 'S'",
    );
    assert_eq!(classes.len(), 1);
    assert_eq!(classes[0][0].as_deref(), Some("tick_id_seq"));
    let pgseq = text(
        &e,
        "SELECT seqstart, seqincrement FROM pg_catalog.pg_sequence",
    );
    assert_eq!(pgseq, vec![vec![Some("1".into()), Some("1".into())]]);
}

#[test]
fn declared_constraints_flow_into_every_client_view() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE parent (id LONG, label SYMBOL, ts TIMESTAMP)")
        .unwrap();
    e.execute("CREATE TABLE child (id LONG, parent_id LONG, ts TIMESTAMP)")
        .unwrap();

    // This is the "small change" the keyed-table branch will make:
    // declare constraints from the parsed CREATE TABLE AST.
    let pk = TableConstraint::new("child", ConstraintKind::PrimaryKey, vec!["id".into()]);
    let fk = TableConstraint::new(
        "child",
        ConstraintKind::ForeignKey,
        vec!["parent_id".into()],
    )
    .references("parent", vec!["id".into()]);
    e.set_table_constraints("child", vec![pk, fk]).unwrap();

    let tc = text(&e, "SELECT constraint_name, constraint_type FROM information_schema.table_constraints ORDER BY constraint_name");
    assert_eq!(
        tc,
        vec![
            vec![
                Some("child_parent_id_fkey".into()),
                Some("FOREIGN KEY".into())
            ],
            vec![Some("child_pkey".into()), Some("PRIMARY KEY".into())],
        ]
    );

    let kcu = text(&e, "SELECT constraint_name, column_name, ordinal_position FROM information_schema.key_column_usage ORDER BY constraint_name");
    assert_eq!(
        kcu,
        vec![
            vec![
                Some("child_parent_id_fkey".into()),
                Some("parent_id".into()),
                Some("1".into()),
            ],
            vec![
                Some("child_pkey".into()),
                Some("id".into()),
                Some("1".into()),
            ],
        ]
    );

    let ccu = text(
        &e,
        "SELECT table_name, column_name FROM information_schema.constraint_column_usage",
    );
    assert_eq!(ccu, vec![vec![Some("parent".into()), Some("id".into())]]);

    let rc = text(&e, "SELECT constraint_name, match_option, delete_rule FROM information_schema.referential_constraints");
    assert_eq!(
        rc,
        vec![vec![
            Some("child_parent_id_fkey".into()),
            Some("NONE".into()),
            Some("NO ACTION".into()),
        ]]
    );

    // SQLAlchemy / pgjdbc also read pg_constraint and pg_index directly.
    let cons = text(
        &e,
        "SELECT conname, contype FROM pg_catalog.pg_constraint ORDER BY conname",
    );
    assert_eq!(
        cons,
        vec![
            vec![Some("child_parent_id_fkey".into()), Some("f".into())],
            vec![Some("child_pkey".into()), Some("p".into())],
        ]
    );
    let idx = text(
        &e,
        "SELECT indisprimary, indisunique, indkey FROM pg_catalog.pg_index",
    );
    assert_eq!(
        idx,
        vec![vec![Some("t".into()), Some("t".into()), Some("1".into())]]
    );
}

#[test]
fn tuple_counters_follow_sealed_and_unsealed_mutations() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, v LONG)")
        .unwrap();
    // Two day partitions: counts must be summed across partitions.
    e.execute(
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00','a',1), ('2026-12-11 10:00:01','b',2), \
         ('2026-12-12 10:00:00','a',3), ('2026-12-12 10:00:01','b',4)",
    )
    .unwrap();
    e.execute("DELETE FROM t WHERE v = 2").unwrap();
    e.execute("UPDATE t SET v = 99 WHERE v = 3").unwrap();

    let st = text(
        &e,
        "SELECT n_tup_ins, n_tup_upd, n_tup_del, n_live_tup FROM pg_stat_user_tables",
    );
    assert_eq!(
        st,
        vec![vec![
            Some("4".into()),
            Some("1".into()),
            Some("1".into()),
            Some("3".into()),
        ]],
        "counts from an independent Python model (4 inserts, 1 delete, 1 update)"
    );

    let info = text(
        &e,
        "SELECT partition_count, row_count FROM esuyo_table_info",
    );
    assert_eq!(
        info[0][0].as_deref(),
        Some("2"),
        "only the two populated day partitions are reported; the empty \
         epoch partition materialised at CREATE is internal"
    );
}

#[test]
fn monitoring_views_have_stable_wire_types_on_empty_input() {
    // Empty database: Describe must still report the full column set.
    let e = Engine::in_memory();
    for view in [
        "pg_stat_activity",
        "pg_stat_database",
        "pg_stat_user_tables",
        "pg_stat_statements",
        "pg_locks",
        "information_schema.table_constraints",
        "information_schema.sequences",
        "information_schema.views",
        "information_schema.routines",
        "information_schema.parameters",
    ] {
        let sql = format!("SELECT * FROM {view}");
        let n = names(&e, &sql).len();
        assert!(n > 0, "{view} must describe its columns even when empty");
    }
    let db = text(&e, "SELECT datname, numbackends FROM pg_stat_database");
    assert_eq!(db, vec![vec![Some("esuyo".into()), Some("0".into())]]);
}

#[test]
fn multiline_session_query_is_safe_to_intern() {
    // psql's meta-command SQL is multi-line. `pg_stat_activity.query` is a
    // dictionary symbol; catalog display flattens newlines to spaces (a
    // display choice — stored text columns accept newlines since disk
    // format v5). Use a pid no server test uses so this engine-level
    // check is deterministic.
    use esuyo_tsdb::sql::sessions::registry;
    const PID: i32 = 424_242;
    let e = Engine::in_memory();
    let guard = registry().register(PID, "esuyo", "multi-model", "127.0.0.1", Some(5432));
    registry().set_query(
        PID,
        "SELECT\n  d.datname\nFROM pg_catalog.pg_database d\nORDER BY 1",
    );
    let rows = text(&e, "SELECT query FROM pg_stat_activity WHERE pid = 424242");
    assert_eq!(rows.len(), 1, "the session is visible in the catalog view");
    let query = rows[0][0].as_deref().expect("query text");
    assert!(
        query.contains("datname"),
        "statement text retained: {query}"
    );
    assert!(!query.contains('\n'), "newlines flattened: {query}");
    drop(guard);
    assert!(
        text(&e, "SELECT query FROM pg_stat_activity WHERE pid = 424242").is_empty(),
        "disconnect removes the backend"
    );
}
