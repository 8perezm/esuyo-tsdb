use super::*;

fn engine_with(setup: &[&str]) -> crate::Engine {
    let e = crate::Engine::in_memory();
    for s in setup {
        e.execute(s).expect("setup statement");
    }
    e
}

/// Standard table: ts(1, TIMESTAMP), sym(2, SYMBOL), n(3, LONG).
fn std_engine() -> crate::Engine {
    engine_with(&["CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)"])
}

/// Clustered table: ts(1), sym(2, clustered), n(3).
fn clustered_engine() -> crate::Engine {
    engine_with(&["CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)"])
}

fn plan_sql(e: &crate::Engine, sql: &str) -> Result<LogicalPlan> {
    let (stmt, extras) = e.parse_one(sql)?;
    e.plan_parsed(&stmt, extras)
}

fn alter_plan(e: &crate::Engine, sql: &str) -> AlterPlan {
    match plan_sql(e, sql).expect("plan") {
        LogicalPlan::Alter(p) => *p,
        other => panic!("expected Alter plan for {sql:?}, got {other:?}"),
    }
}

fn plan_err(e: &crate::Engine, sql: &str) -> Error {
    match plan_sql(e, sql) {
        Err(err) => err,
        Ok(p) => panic!("expected plan error for {sql:?}, got {p:?}"),
    }
}

#[test]
fn builtin_registry_names_refused_at_create() {
    // Review N3: enumerate the engine's builtin registry
    // (scalar/window dispatch names + every aggregate name)
    // and require CREATE to refuse each one as a collision.
    let e = crate::Engine::in_memory();
    for name in builtin_function_names() {
        let sql = format!("CREATE FUNCTION \"{name}\"(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$");
        let err = e
            .execute(&sql)
            .expect_err(&format!("builtin name {name:?} must be refused"));
        assert!(
            err.to_string().contains("collides"),
            "builtin name {name:?}: unexpected error: {err}"
        );
    }
    // The `*_is_visible` wildcard family is refused too.
    let err = e
        .execute("CREATE FUNCTION pg_custom_is_visible(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$")
        .expect_err("_is_visible names must be refused");
    assert!(
        err.to_string().contains("collides"),
        "unexpected error: {err}"
    );
}

#[test]
fn add_column_assigns_next_id_and_default() {
    let e = std_engine();
    let p = alter_plan(&e, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
    assert_eq!(p.table, "t");
    assert_eq!(p.expected_version, 1);
    assert!(!p.noop && !p.repair_only && !p.if_table_exists);
    assert_eq!(p.ops, vec![AlterOp::AddColumn { id: 4 }]);
    assert_eq!(
        p.actions,
        vec![AlterAction::AddColumn {
            column: "px".to_string(),
            column_id: 4,
            ty: ColumnType::Float,
            default: Some(ColumnDefault::Float(1.5)),
        }]
    );
    let ids: Vec<u32> = p.final_schema.iter().map(|c| c.id).collect();
    assert_eq!(ids, vec![1, 2, 3, 4]);
    assert_eq!(p.final_schema[3].default, Some(ColumnDefault::Float(1.5)));
    assert_eq!(p.final_cluster_by, None);
}

#[test]
fn drop_then_add_same_name_gets_fresh_id() {
    let e = std_engine();
    let p = alter_plan(&e, "ALTER TABLE t DROP COLUMN n, ADD COLUMN n2 LONG");
    assert_eq!(
        p.ops,
        vec![AlterOp::DropColumn { id: 3 }, AlterOp::AddColumn { id: 4 }]
    );
    let names: Vec<&str> = p.final_schema.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["ts", "sym", "n2"]);
    let ids: Vec<u32> = p.final_schema.iter().map(|c| c.id).collect();
    assert_eq!(ids, vec![1, 2, 4]);
}

#[test]
fn drop_multiple_columns_one_op_each() {
    let e = std_engine();
    let p = alter_plan(&e, "ALTER TABLE t DROP COLUMN sym, DROP COLUMN n");
    assert_eq!(
        p.ops,
        vec![AlterOp::DropColumn { id: 2 }, AlterOp::DropColumn { id: 3 }]
    );
    assert_eq!(p.final_schema.len(), 1);
}

#[test]
fn drop_column_if_exists_skips_missing_column() {
    let e = std_engine();
    // IF EXISTS on a missing column: no ops, schema unchanged.
    let p = alter_plan(&e, "ALTER TABLE t DROP COLUMN IF EXISTS nope");
    assert!(p.ops.is_empty() && p.actions.is_empty());
    assert_eq!(
        p.final_schema
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["ts", "sym", "n"]
    );
    // Without IF EXISTS the unknown-column error stays.
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t DROP COLUMN nope"),
        Error::UnknownColumn(_)
    ));
    // Inside a multi-action ALTER: only the present column is
    // dropped; the later action still sees the correct schema.
    let p = alter_plan(
        &e,
        "ALTER TABLE t DROP COLUMN IF EXISTS nope, DROP COLUMN n, ADD COLUMN q LONG",
    );
    assert_eq!(
        p.ops,
        vec![AlterOp::DropColumn { id: 3 }, AlterOp::AddColumn { id: 4 }]
    );
    assert_eq!(
        p.final_schema
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["ts", "sym", "q"]
    );
}

#[test]
fn set_and_drop_default_are_schema_only() {
    let e = std_engine();
    let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7");
    assert!(p.ops.is_empty(), "SET DEFAULT emits no WAL op: {:?}", p.ops);
    assert_eq!(
        p.actions,
        vec![AlterAction::SetDefault {
            column: "n".to_string(),
            column_id: 3,
            default: Some(ColumnDefault::Long(7)),
        }]
    );
    assert_eq!(p.final_schema[2].default, Some(ColumnDefault::Long(7)));
    assert!(!p.noop, "schema changed: not a noop");

    let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n DROP DEFAULT");
    assert!(p.ops.is_empty());
    assert!(matches!(
        p.actions.as_slice(),
        [AlterAction::DropDefault { column_id: 3, .. }]
    ));
    // Default was already absent: nothing changed -> noop.
    assert!(p.noop);
}

#[test]
fn retype_implicit_using_and_identity() {
    let e = std_engine();
    // Implicit long -> float.
    let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE");
    assert_eq!(
        p.ops,
        vec![AlterOp::RetypeColumn {
            id: 3,
            using_sql: None
        }]
    );
    assert_eq!(p.final_schema[2].ty, ColumnType::Float);
    // With USING (any pairing, expression text preserved).
    let p = alter_plan(
        &e,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 2",
    );
    assert_eq!(
        p.ops,
        vec![AlterOp::RetypeColumn {
            id: 3,
            using_sql: Some("n * 2".to_string())
        }]
    );
    // Identity without USING records nothing.
    let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n TYPE LONG");
    assert!(p.ops.is_empty() && p.actions.is_empty() && p.noop);
}

#[test]
fn retype_designated_guards() {
    let e = std_engine();
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t ALTER COLUMN ts SET DATA TYPE LONG"),
        Error::Unsupported(_)
    ));
    assert!(matches!(
        plan_err(
            &e,
            "ALTER TABLE t ALTER COLUMN ts SET DATA TYPE TIMESTAMP USING ts"
        ),
        Error::Unsupported(_)
    ));
    // Identity retype of the designated column without USING: noop.
    let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN ts TYPE TIMESTAMP");
    assert!(p.noop && p.ops.is_empty());
}

#[test]
fn cluster_guards() {
    let e = clustered_engine();
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t DROP COLUMN sym"),
        Error::DependentColumn(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t ALTER COLUMN sym SET DATA TYPE LONG"),
        Error::DependentColumn(_)
    ));
    // DROP CLUSTERED alone clears the marker (custom forms are
    // whole-statement, so it cannot combine with DROP COLUMN).
    let p = alter_plan(&e, "ALTER TABLE t DROP CLUSTERED sym");
    assert_eq!(p.ops, vec![AlterOp::SetClustered { col_id: None }]);
    assert_eq!(p.final_cluster_by, None);
}

#[test]
fn custom_form_plans() {
    let e = clustered_engine();
    // COPY COLUMN: dst is a NEW column (design §4.4) — fresh id,
    // appended, type from src, no default.
    let p = alter_plan(&e, "ALTER TABLE t COPY COLUMN n TO n_copy");
    assert_eq!(
        p.ops,
        vec![AlterOp::CopyColumn {
            dst_id: 4,
            src_id: 3
        }]
    );
    assert!(matches!(
        p.actions.as_slice(),
        [AlterAction::CopyColumn {
            src_id: 3,
            dst_id: 4,
            dst,
            ..
        }] if dst == "n_copy"
    ));
    assert_eq!(p.final_schema.len(), 4);
    assert_eq!(p.final_schema[3].name, "n_copy");
    assert_eq!(p.final_schema[3].ty, ColumnType::Long);
    assert_eq!(p.final_schema[3].default, None);
    // COPY onto an existing name (including src itself) is a
    // duplicate-column error (42701).
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t COPY COLUMN n TO sym"),
        Error::DuplicateColumn(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t COPY COLUMN n TO n"),
        Error::DuplicateColumn(_)
    ));
    // RENAME COLUMN: metadata-only, no WAL op.
    let p = alter_plan(&e, "ALTER TABLE t RENAME COLUMN n TO qty");
    assert!(p.ops.is_empty());
    assert!(matches!(
        p.actions.as_slice(),
        [AlterAction::RenameColumn {
            column,
            column_id: 3,
            new_name,
        }] if column == "n" && new_name == "qty"
    ));
    assert_eq!(p.final_schema[2].name, "qty");
    assert_eq!(p.final_schema[2].id, 3);
    // Collision (case-insensitive) and self-rename.
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t RENAME COLUMN n TO SYM"),
        Error::DuplicateColumn(_)
    ));
    let p = alter_plan(&e, "ALTER TABLE t RENAME COLUMN n TO n");
    assert!(p.noop && p.ops.is_empty() && p.actions.is_empty());
    // SET / DROP SORTED on the designated column.
    let p = alter_plan(&e, "ALTER TABLE t SET SORTED ts");
    assert_eq!(p.ops, vec![AlterOp::SetSortedCol { id: 1 }]);
    let p = alter_plan(&e, "ALTER TABLE t DROP SORTED ts");
    assert_eq!(p.ops, vec![AlterOp::ClearSortedCol { id: 1 }]);
    // SET GROUPED on a symbol column.
    let p = alter_plan(&e, "ALTER TABLE t SET GROUPED sym");
    assert_eq!(p.ops, vec![AlterOp::SetGrouped { id: 2 }]);
    // REORDER keeping the designated position.
    let p = alter_plan(&e, "ALTER TABLE t REORDER COLUMNS (ts, n, sym)");
    assert!(p.ops.is_empty());
    let names: Vec<&str> = p.final_schema.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["ts", "n", "sym"]);
    assert_eq!(p.final_cluster_by, Some(2));
    assert!(matches!(
        p.actions.as_slice(),
        [AlterAction::ReorderColumns { .. }]
    ));
    // REPAIR PARTITIONS.
    let p = alter_plan(&e, "ALTER TABLE t REPAIR PARTITIONS");
    assert!(p.repair_only && !p.noop && p.ops.is_empty());
    assert_eq!(p.actions, vec![AlterAction::RepairPartitions]);
    assert_eq!(
        p.final_schema
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["ts", "sym", "n"]
    );
}

#[test]
fn rename_plans() {
    let e = std_engine();
    match plan_sql(&e, "ALTER TABLE t RENAME TO t2").expect("plan") {
        LogicalPlan::RenameTable { old, new } => {
            assert_eq!(old, "t");
            assert_eq!(new, "t2");
        }
        other => panic!("expected RenameTable, got {other:?}"),
    }
    // Rename to self: noop Alter plan.
    let p = alter_plan(&e, "ALTER TABLE t RENAME TO t");
    assert!(p.noop && p.ops.is_empty() && p.actions.is_empty());
    // Mixed with other operations: Unsupported.
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t RENAME TO t2, ADD COLUMN x LONG"),
        Error::Unsupported(_)
    ));
    // Missing source without IF EXISTS.
    assert!(matches!(
        plan_err(&e, "ALTER TABLE nope RENAME TO t2"),
        Error::TableNotFound(_)
    ));
    // Missing source with IF EXISTS: noop plan.
    let p = alter_plan(&e, "ALTER TABLE IF EXISTS nope RENAME TO t2");
    assert!(p.noop && p.if_table_exists);
}

#[test]
fn rename_to_existing_rejected() {
    let e = engine_with(&[
        "CREATE TABLE t (ts TIMESTAMP, n LONG)",
        "CREATE TABLE other (ts TIMESTAMP, n LONG)",
    ]);
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t RENAME TO other"),
        Error::TableExists(_)
    ));
}

#[test]
fn if_exists_missing_table_noop() {
    let e = std_engine();
    assert!(matches!(
        plan_err(&e, "ALTER TABLE nope ADD COLUMN x LONG"),
        Error::TableNotFound(_)
    ));
    let p = alter_plan(&e, "ALTER TABLE IF EXISTS nope ADD COLUMN x LONG");
    assert!(p.noop && p.if_table_exists && p.final_schema.is_empty());
    assert_eq!(p.table, "nope");
}

#[test]
fn default_volatile_and_bad_cast_rejected() {
    let e = std_engine();
    // now() is volatile: it is stored as a per-row expression
    // default in the enforcement state, not frozen at plan time.
    let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN ts SET DEFAULT now()");
    assert_eq!(p.final_schema[0].default, None);
    assert_eq!(p.enforcement.expr_defaults.len(), 1);
    assert_eq!(p.enforcement.expr_defaults[0].1, "now()");
    assert!(!p.noop);
    // Expression defaults must be assignable to the column type.
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT now()"),
        Error::TypeError(_)
    ));
    // Bad cast under INSERT rules (push_typed): TypeError.
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 'abc'"),
        Error::TypeError(_)
    ));
    // Column references are not constants (plan_value_expr has no
    // columns to resolve against).
    assert!(plan_sql(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT sym").is_err());
    // Division by zero surfaces as an evaluation error.
    assert!(plan_sql(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 1 / 0").is_err());
    // NULL literal clears / means no default.
    let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT NULL");
    assert_eq!(p.final_schema[2].default, None);
}

#[test]
fn guards_for_add_timestamp_and_reorder() {
    let e = engine_with(&[
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)",
        "CREATE TABLE tless (a LONG, b SYMBOL)",
    ]);
    // First TIMESTAMP on a ts-less table would silently become
    // designated: DependentColumn (design §4.7).
    assert!(matches!(
        plan_err(&e, "ALTER TABLE tless ADD COLUMN ts2 TIMESTAMP"),
        Error::DependentColumn(_)
    ));
    //...but a second TIMESTAMP on a table that has a designated
    // column is fine.
    let p = alter_plan(&e, "ALTER TABLE t ADD COLUMN ts2 TIMESTAMP");
    assert_eq!(p.final_schema[3].ty, ColumnType::Timestamp);
    // REORDER: length, unknown, duplicate, designated moves.
    for sql in [
        "ALTER TABLE t REORDER COLUMNS (ts, sym)",
        "ALTER TABLE t REORDER COLUMNS (ts, sym, nope)",
        "ALTER TABLE t REORDER COLUMNS (ts, sym, sym)",
        "ALTER TABLE t REORDER COLUMNS (sym, ts, n)",
    ] {
        assert!(
            matches!(plan_err(&e, sql), Error::InvalidName(_)),
            "expected InvalidName for {sql:?}"
        );
    }
}

#[test]
fn drop_designated_and_unknown_rejected() {
    let e = std_engine();
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t DROP COLUMN ts"),
        Error::DependentColumn(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t DROP COLUMN nope"),
        Error::UnknownColumn(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t SET SORTED n"),
        Error::Unsupported(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t SET GROUPED n"),
        Error::InvalidName(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t SET CLUSTERED n"),
        Error::InvalidName(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t DROP CLUSTERED n"),
        Error::Unsupported(_)
    ));
    // Implicit retype not in the §4.4 matrix: TypeError.
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t ALTER COLUMN sym SET DATA TYPE LONG"),
        Error::TypeError(_)
    ));
    assert!(matches!(
        plan_err(&e, "ALTER TABLE t ALTER COLUMN n SET DATA TYPE SYMBOL"),
        Error::TypeError(_)
    ));
    // USING result type not pushable: TypeError.
    assert!(matches!(
        plan_err(
            &e,
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE TIMESTAMP USING sym"
        ),
        Error::TypeError(_)
    ));
}

#[test]
fn execute_alter_applies_on_mem_engine() {
    // B5: execution landed — ALTERs apply (mem transform here;
    // disk + replication paths are covered in
    // tests/schema_alter.rs).
    let e = std_engine();
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
        .expect("insert");
    e.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5")
        .expect("add column applies");
    let p = alter_plan(&e, "ALTER TABLE t ADD COLUMN px2 DOUBLE");
    assert_eq!(p.ops, vec![AlterOp::AddColumn { id: 5 }]);
    assert_eq!(p.expected_version, 2);
    e.execute("ALTER TABLE t COPY COLUMN n TO n_copy")
        .expect("copy column applies");
    e.execute("ALTER TABLE t REPAIR PARTITIONS")
        .expect("repair applies");
    e.execute("ALTER TABLE t RENAME TO t2")
        .expect("rename applies");
    assert!(matches!(
        e.execute("SELECT * FROM t"),
        Err(Error::TableNotFound(_))
    ));
    e.execute("INSERT INTO t2 VALUES ('2026-12-11 11:00:00', 'B', 2, 2.5, 2)")
        .expect("insert into renamed table works");
}

// --- DELETE planning (design §2.1/§24 task 2) ---

fn delete_plan(e: &crate::Engine, sql: &str) -> (String, Option<Expr>, BTreeSet<usize>) {
    match plan_sql(e, sql).expect("plan delete") {
        LogicalPlan::Delete {
            table,
            where_expr,
            referenced_cols,
            ..
        } => (table, where_expr, referenced_cols),
        other => panic!("expected Delete plan for {sql:?}, got {other:?}"),
    }
}

#[test]
fn delete_plans_supported_forms() {
    let e = std_engine();
    // Bare form and MySQL-style without FROM keyword (§2.1).
    for sql in ["DELETE FROM t", "DELETE t"] {
        let (table, where_expr, referenced) = delete_plan(&e, sql);
        assert_eq!(table, "t", "{sql}");
        assert!(where_expr.is_none(), "{sql}");
        assert!(referenced.is_empty(), "{sql}");
    }
    // Unqualified, table-qualified, alias-qualified references
    // all resolve to schema column `n` (index 2).
    for sql in [
        "DELETE FROM t WHERE n > 1",
        "DELETE FROM t WHERE t.n > 1",
        "DELETE FROM t AS x WHERE x.n > 1",
        "DELETE FROM t x WHERE x.n > 1",
    ] {
        let (table, where_expr, referenced) = delete_plan(&e, sql);
        assert_eq!(table, "t", "{sql}");
        assert!(where_expr.is_some(), "{sql}");
        assert_eq!(referenced, BTreeSet::from([2]), "{sql}");
    }
    // Multi-column predicate collects every referenced column.
    let (_, _, referenced) = delete_plan(&e, "DELETE FROM t WHERE n > 1 AND sym = 'AAPL'");
    assert_eq!(referenced, BTreeSet::from([1, 2]));
    // Unknown table / column are planner errors (§2.5).
    assert!(matches!(
        plan_err(&e, "DELETE FROM nope WHERE n > 1"),
        Error::TableNotFound(_)
    ));
    assert!(matches!(
        plan_err(&e, "DELETE FROM t WHERE nope > 1"),
        Error::UnknownColumn(_)
    ));
    // Non-boolean WHERE is a type error, as in SELECT.
    assert!(matches!(
        plan_err(&e, "DELETE FROM t WHERE n"),
        Error::TypeError(_)
    ));
}

#[test]
fn delete_plans_returning_forms() {
    let e = std_engine();
    let returning = |sql: &str| -> Vec<ProjectionItem> {
        match plan_sql(&e, sql).expect("plan delete returning") {
            LogicalPlan::Delete { returning, .. } => returning,
            other => panic!("expected Delete plan for {sql:?}, got {other:?}"),
        }
    };
    // Column list, `*`, table-qualified `*`, expressions and aliases
    // share the INSERT RETURNING planner (correct projected types).
    let list = returning("DELETE FROM t WHERE n > 1 RETURNING n, sym, n + 1 AS nx");
    assert_eq!(
        list.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        vec!["n", "sym", "nx"]
    );
    assert_eq!(list[2].expr.ty(), SqlType::Long);
    let star = returning("DELETE FROM t RETURNING *");
    assert_eq!(star.len(), 3);
    assert_eq!(
        star.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        vec!["ts", "sym", "n"]
    );
    // Alias-qualified RETURNING resolves against the target alias.
    let aliased = returning("DELETE FROM t AS x WHERE x.n > 0 RETURNING x.n AS kept, x.sym");
    assert_eq!(
        aliased.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        vec!["kept", "sym"]
    );
    // Unknown column in RETURNING is a planner error, before any delete.
    assert!(matches!(
        plan_err(&e, "DELETE FROM t RETURNING nope"),
        Error::UnknownColumn(_)
    ));
}

#[test]
fn delete_rejects_unsupported_clauses() {
    let e = std_engine();
    // Clauses the generic parser surfaces on the Delete node:
    // each must be Unsupported at plan time (§2.1/D10), never a
    // silent approximation. (A plain `DELETE... USING <table>`
    // is supported now — see tests/keyed_tables.rs.)
    for sql in [
        "DELETE FROM t, t WHERE n > 1",
        "DELETE FROM t AS x JOIN t AS y ON x.n = y.n WHERE x.n > 1",
    ] {
        match plan_err(&e, sql) {
            Error::Unsupported(msg) => {
                assert!(!msg.is_empty(), "{sql}");
            }
            other => panic!("expected Unsupported for {sql:?}, got {other:?}"),
        }
    }
    // MySQL-flavoured LIMIT / multi-table lists may be rejected
    // by the parser before planning depending on dialect
    // surface; either way they must error, never plan.
    for sql in [
        "DELETE FROM t WHERE n > 1 LIMIT 1",
        "DELETE FROM t WHERE n > 1 ORDER BY n LIMIT 1",
        "DELETE t FROM t WHERE n > 1",
    ] {
        assert!(plan_sql(&e, sql).is_err(), "must reject: {sql}");
    }
    // Aggregates, windows and subqueries in WHERE are rejected
    // exactly as in a SELECT WHERE (§2.1).
    assert!(plan_sql(&e, "DELETE FROM t WHERE count(*) > 1").is_err());
    assert!(matches!(
        plan_err(&e, "DELETE FROM t WHERE row_number() OVER () > 1"),
        Error::Unsupported(_)
    ));
    match plan_err(&e, "DELETE FROM t WHERE n IN (SELECT n FROM t)") {
        Error::Unsupported(msg) => assert!(msg.contains("subquer"), "{msg}"),
        other => panic!("expected Unsupported subquery, got {other:?}"),
    }
    assert!(matches!(
        plan_err(&e, "DELETE FROM t WHERE EXISTS (SELECT 1 FROM t)"),
        Error::Unsupported(_)
    ));
}

#[test]
fn delete_parameterised_predicate_plans_and_mem_executor_succeeds() {
    let e = std_engine();
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
        .expect("insert");
    // Parameter binding and execution work on a mem engine (task 11).
    match e.execute_params_typed("DELETE FROM t WHERE n > $1", &[Value::Long(0)], &[]) {
        Ok(crate::QueryResult::Command {
            tag,
            rows_affected: 1,
        }) => assert_eq!(tag, "DELETE"),
        other => panic!("expected DELETE 1, got {other:?}"),
    }
    // The row is gone; a second DELETE deletes nothing.
    match e.execute("DELETE FROM t WHERE n > 0") {
        Ok(crate::QueryResult::Command {
            rows_affected: 0, ..
        }) => {}
        other => panic!("expected DELETE 0, got {other:?}"),
    }
    // Engine still usable after the delete.
    e.execute("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B', 2)")
        .expect("insert still works");
    e.execute("SELECT COUNT(*) FROM t")
        .expect("select still works");
}

// -------------------------------------------------------------------
// N5 (D4): decimal literals are `numeric`, but are folded to float at
// planning time only when paired with a DOUBLE/REAL operand, so the
// vectorised float kernels keep their fast path (design §8.2).
// -------------------------------------------------------------------

fn n5_select_plan(e: &crate::Engine, sql: &str) -> SelectPlan {
    match plan_sql(e, sql).expect("plan") {
        LogicalPlan::Select(qp) => match *qp {
            QueryPlan::Select(sel) => *sel,
            other => panic!("expected QueryPlan::Select for {sql:?}, got {other:?}"),
        },
        other => panic!("expected LogicalPlan::Select for {sql:?}, got {other:?}"),
    }
}

/// A decimal literal compared with a float column must be folded to
/// float, or every row goes through decimal comparison.
#[test]
fn n5_float_predicates_hold_no_numeric_literal() {
    let e = std_engine();
    e.execute("CREATE TABLE f (ts TIMESTAMP, px DOUBLE, r REAL)")
        .expect("create");
    let mut slow = Vec::new();
    for filter in [
        "px > 1.5",
        "px > -1.5",
        "1.5 < px",
        "r = 1.5",
        "px BETWEEN -1.0 AND 2.0",
        "px IN (1.5, 2.5)",
        "px IN (-1.5, 2)",
        "px > 1.5 + 1.0",
        "px * 1.1 > 2",
        "px > 1.5 AND r < -0.5",
        "abs(px - 1.0) < 0.5",
        "coalesce(px, 0.0) > 1.0",
        "CASE WHEN px > 1.0 THEN px ELSE 0.0 END > 2.0",
    ] {
        let sql = format!("SELECT ts FROM f WHERE {filter}");
        let plan = format!("{:?}", plan_sql(&e, &sql).expect(filter));
        if plan.contains("Numeric(") {
            slow.push(filter);
        }
    }
    assert!(slow.is_empty(), "numeric left in: {slow:?}");
}

/// An integer column compared with a decimal constant folds to an
/// exactly-equivalent integer constant, so it keeps the vectorised
/// integer kernel without losing numeric exactness.
#[test]
fn n5_integer_predicates_fold_to_exact_integer_constants() {
    let e = std_engine();
    e.execute("CREATE TABLE q (ts TIMESTAMP, qty LONG)")
        .expect("create");
    for filter in [
        "qty > 2.5",
        "qty >= -1.5",
        "qty < 2.5",
        "qty <= -1.5",
        "qty = 2.0",
        "qty <> 2.5",
        "qty IN (1.5, 2)",
        "qty BETWEEN 0.5 AND 9.5",
        "2.5 < qty",
        "-1.5 <= qty",
    ] {
        let sql = format!("SELECT ts FROM q WHERE {filter}");
        let plan = format!("{:?}", plan_sql(&e, &sql).expect(filter));
        assert!(
            !plan.contains("Numeric("),
            "integer predicate left numeric: {filter} -> {plan}"
        );
    }
}

#[test]
fn n5_decimal_literal_is_numeric_in_projection() {
    let e = std_engine();
    let sel = n5_select_plan(&e, "SELECT 1.5");
    assert_eq!(
        sel.projection[0].expr,
        Expr::Literal(Value::Numeric(Decimal::parse("1.5").unwrap())),
        "decimal literal must type as numeric, not float"
    );
    // Exponent form is numeric too.
    let sel = n5_select_plan(&e, "SELECT 1e2");
    assert!(matches!(
        sel.projection[0].expr,
        Expr::Literal(Value::Numeric(_))
    ));
    // In-range integer literals stay int8/Long.
    let sel = n5_select_plan(&e, "SELECT 42");
    assert_eq!(sel.projection[0].expr, Expr::Literal(Value::Long(42)));
    // Integer literals beyond i64 promote to numeric.
    let sel = n5_select_plan(&e, "SELECT 9223372036854775808");
    assert!(matches!(
        sel.projection[0].expr,
        Expr::Literal(Value::Numeric(_))
    ));
}

#[test]
fn n5_decimal_literals_stay_numeric_for_numeric_pair() {
    let e = std_engine();
    let sel = n5_select_plan(&e, "SELECT 0.1 + 0.2");
    match &sel.projection[0].expr {
        Expr::Binary { left, right, .. } => {
            assert!(
                matches!(&**left, Expr::Literal(Value::Numeric(_))),
                "left must stay numeric: {left:?}"
            );
            assert!(
                matches!(&**right, Expr::Literal(Value::Numeric(_))),
                "right must stay numeric: {right:?}"
            );
        }
        other => panic!("expected binary expr, got {other:?}"),
    }
}

#[test]
fn n5_decimal_literal_folds_to_float_for_float_column() {
    let e = engine_with(&["CREATE TABLE f (ts TIMESTAMP, px DOUBLE, r REAL)"]);
    // Arithmetic: px + 1.5 -> right literal folded to Float.
    let sel = n5_select_plan(&e, "SELECT px + 1.5 FROM f");
    match &sel.projection[0].expr {
        Expr::Binary { right, .. } => assert!(
            matches!(&**right, Expr::Literal(Value::Float(_))),
            "float column + decimal literal must fold to float: {right:?}"
        ),
        other => panic!("expected binary expr, got {other:?}"),
    }
    // Predicate: px > 1.5 -> comparison literal folded to Float.
    let sel = n5_select_plan(&e, "SELECT px FROM f WHERE px > 1.5");
    let where_expr = sel.where_expr.expect("where expr");
    match where_expr {
        Expr::Binary { right, .. } => assert!(
            matches!(&*right, Expr::Literal(Value::Float(_))),
            "float column predicate literal must fold to float: {right:?}"
        ),
        other => panic!("expected binary where expr, got {other:?}"),
    }
    // REAL column folds too (typed Real stays Real on the column side;
    // the literal becomes Float as PG's implicit numeric->float8 cast).
    let sel = n5_select_plan(&e, "SELECT r + 2.5 FROM f");
    match &sel.projection[0].expr {
        Expr::Binary { right, .. } => assert!(
            matches!(&**right, Expr::Literal(Value::Float(_))),
            "real column + decimal literal must fold to float: {right:?}"
        ),
        other => panic!("expected binary expr, got {other:?}"),
    }
    // A numeric column paired with a decimal literal stays exact: no fold.
    let e2 = engine_with(&["CREATE TABLE n (ts TIMESTAMP, amt NUMERIC(10,2))"]);
    let sel = n5_select_plan(&e2, "SELECT amt + 0.1 FROM n");
    match &sel.projection[0].expr {
        Expr::Binary { right, .. } => assert!(
            matches!(&**right, Expr::Literal(Value::Numeric(_))),
            "numeric column + decimal literal must stay numeric: {right:?}"
        ),
        other => panic!("expected binary expr, got {other:?}"),
    }
}
