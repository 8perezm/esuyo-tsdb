use super::*;

/// A planned `INSERT`.
#[derive(Debug, Clone)]
pub struct InsertPlan {
    /// Target table name (normalized).
    pub table: String,
    /// Explicit target column names, or `None` for schema order.
    pub target_columns: Option<Vec<String>>,
    /// Row source.
    pub source: InsertSource,
    /// `RETURNING` projection over the inserted rows (empty = no
    /// RETURNING clause). Planned against the target table schema;
    /// pgjdbc's generated-keys support appends `RETURNING *`.
    pub returning: Vec<ProjectionItem>,
    /// `ON CONFLICT` action (keyed tables), or `None` for a plain
    /// INSERT (NULL/duplicate keys are hard errors).
    pub on_conflict: Option<OnConflictPlan>,
}

/// Where `INSERT` rows come from.
#[derive(Debug, Clone)]
pub enum InsertSource {
    /// `VALUES (...)` rows of planned constant expressions.
    Values(Vec<Vec<Expr>>),
    /// `INSERT... SELECT...`.
    Query(Box<QueryPlan>),
}

pub(super) fn plan_insert(
    engine: &crate::Engine,
    ins: &sast::Insert,
    base_ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    // `ins.on` (ON CONFLICT / ON DUPLICATE KEY) is planned further
    // down, once the target handle (schema + PRIMARY KEY) is known.
    if !ins.assignments.is_empty() {
        return unsupported("INSERT ... SET assignments");
    }
    if ins.partitioned.is_some() || !ins.after_columns.is_empty() {
        return unsupported("partitioned INSERT");
    }
    if ins.overriding.is_some() {
        return unsupported("INSERT ... OVERRIDING");
    }
    if ins.output.is_some() {
        return unsupported("INSERT ... OUTPUT");
    }
    if ins.replace_into {
        return unsupported("REPLACE INTO");
    }
    if ins.by_name {
        return unsupported("INSERT ... BY NAME");
    }
    if ins.overwrite {
        return unsupported("INSERT OVERWRITE");
    }
    if ins.ignore || ins.or.is_some() {
        return unsupported("INSERT IGNORE / OR-resolution clauses");
    }
    if ins.format_clause.is_some() {
        return unsupported("INSERT ... FORMAT");
    }
    if ins.multi_table_insert_type.is_some()
        || !ins.multi_table_into_clauses.is_empty()
        || !ins.multi_table_when_clauses.is_empty()
    {
        return unsupported("multi-table INSERT");
    }
    // Target alias (`INSERT INTO t AS x …` / `INSERT INTO t x …`):
    // qualifies target references in DO UPDATE/WHERE and RETURNING.
    // GenericDialect does not parse insert aliases, so the
    // pre-parser strips the tokens and records the alias in the
    // TS cursor (consumed here); an AST alias (other dialects) is
    // honored when present. Accepted for plain INSERT too (PG
    // allows it; it is simply inert without ON CONFLICT).
    let insert_alias: Option<String> = match &ins.table_alias {
        None => super::super::ts_syntax::lock_cursor(&base_ctx.ts).pop_insert_alias(),
        Some(alias) => Some(norm_ident(&alias.alias)),
    };
    let table = match &ins.table {
        sast::TableObject::TableName(name) => object_name_last(name)?,
        _ => return unsupported("INSERT target must be a table name"),
    };
    let mut target_columns = None;
    if !ins.columns.is_empty() {
        let mut cols = Vec::with_capacity(ins.columns.len());
        for col in &ins.columns {
            cols.push(object_name_single(col)?);
        }
        target_columns = Some(cols);
    }
    // PostgreSQL resolves the INSERT target (and any explicit column
    // list) at Parse time: a missing table is 42P01 and an unknown
    // target column is 42703. The executor
    // resolves the same target (`resolve_target_indexes`), but
    // planning must fail the same way so Describe/prepare agree —
    // the gateway's duplicate-Parse liveness probe is a backend
    // Describe('S') (#654 round 3, B2: `INSERT INTO <missing>`
    // described OK, poisoning the name after the failed Execute).
    // UPDATE/DELETE planning already looks its target up this way.
    let target_handle = engine.lookup_table(&table)?;
    if let Some(cols) = &target_columns {
        let schema = target_handle.schema();
        let mut seen: Vec<usize> = Vec::with_capacity(cols.len());
        for col in cols {
            let idx = schema
                .iter()
                .position(|c| c.name == *col || c.name.eq_ignore_ascii_case(col))
                .ok_or_else(|| Error::UnknownColumn(col.clone()))?;
            if seen.contains(&idx) {
                return Err(Error::TypeError(format!(
                    "column {col:?} listed twice in INSERT"
                )));
            }
            seen.push(idx);
        }
    }
    // sqlparser represents `INSERT INTO t DEFAULT VALUES` with no source
    // query at all. It is the only INSERT shape without a source that gets
    // past the checks above (SET/OVERWRITE/etc. are rejected earlier), so
    // plan it as one row of DEFAULT cells in target-column order.
    let source = match &ins.source {
        None => {
            let width = match &target_columns {
                Some(cols) => cols.len(),
                None => engine.lookup_table(&table)?.schema().len(),
            };
            InsertSource::Values(vec![vec![Expr::Default; width]])
        }
        Some(source_ast) => {
            // `VALUES (...)` has its own shape; everything else is a query.
            match extract_values(source_ast) {
                Some(rows) => {
                    // Limits-batch: charge INSERT...VALUES literal rows
                    // like query-shape VALUES (`plan_values_query`):
                    // the parser AST coexists with the planned rows, so
                    // charge the same measured cost model (AST per
                    // row/atom plus flat plan storage) BEFORE
                    // allocating `planned_rows`. Previously this path
                    // charged nothing (`parse_one`'s pre-parse estimate
                    // refuses only when the estimate alone exceeds the
                    // limit; the planned materialisation sailed past
                    // smaller budgets). `charge` is a no-op without a
                    // statement guard, as elsewhere.
                    let cell_count: u64 = rows
                        .iter()
                        .fold(0u64, |acc, r| acc.saturating_add(r.len() as u64));
                    let flat_per_cell = (std::mem::size_of::<Value>()
                        + std::mem::size_of::<Option<Box<Expr>>>())
                        as u64;
                    let ast_charge = cell_count
                        .saturating_mul(super::super::pg_compat::VALUES_AST_BYTES_PER_ATOM)
                        .saturating_add(
                            (rows.len() as u64)
                                .saturating_mul(super::super::pg_compat::VALUES_AST_BYTES_PER_ROW),
                        );
                    super::super::mem_budget::charge(
                        ast_charge.saturating_add(cell_count.saturating_mul(flat_per_cell)),
                    )?;
                    let mut planned_rows = Vec::with_capacity(rows.len());
                    for row in rows {
                        let mut planned = Vec::with_capacity(row.len());
                        for e in row {
                            // The generic dialect parses a bare `DEFAULT`
                            // in VALUES as an identifier. It is a keyword
                            // only when unquoted (a quoted "default" remains
                            // a column reference, and fails as usual).
                            planned.push(if is_default_expr(&e) {
                                Expr::Default
                            } else {
                                plan_value_expr(engine, &e, base_ctx)?
                            });
                        }
                        planned_rows.push(planned);
                    }
                    InsertSource::Values(planned_rows)
                }
                None => InsertSource::Query(Box::new(plan_query(engine, source_ast, base_ctx)?)),
            }
        }
    };
    let returning = match &ins.returning {
        None => Vec::new(),
        Some(items) => {
            // Plan RETURNING items against the target table schema
            // (pgjdbc generated keys appends `RETURNING *`).
            let schema = engine.lookup_table(&table)?.schema().to_vec();
            let qualifier = insert_alias.clone().unwrap_or_else(|| table.clone());
            let underlying = insert_alias.as_ref().map(|_| table.clone());
            let columns: Vec<CombinedColumn> = schema
                .iter()
                .map(|def| CombinedColumn {
                    qualifier: qualifier.clone(),
                    underlying: underlying.clone(),
                    name: def.name.clone(),
                    physical_name: def.name.clone(),
                    ty: SqlType::from_column_def(def),
                })
                .collect();
            plan_returning_items(engine, items, &columns, base_ctx)?
        }
    };
    let on_conflict = match &ins.on {
        None => None,
        Some(on) => Some(plan_on_conflict(
            engine,
            on,
            &table,
            insert_alias.as_deref(),
            base_ctx,
        )?),
    };
    Ok(LogicalPlan::Insert(Box::new(InsertPlan {
        table,
        target_columns,
        source,
        returning,
        on_conflict,
    })))
}

/// Plan an `INSERT … ON CONFLICT` clause against the target's
/// PRIMARY KEY or any UNIQUE secondary index. Target validation
/// mirrors PostgreSQL inference: the conflict target (columns as a
/// set, or the constraint name `{table}_pkey`) must match a unique
/// index exactly — anything else is
/// [`Error::ConflictTargetMismatch`] (42P10). Without a target,
/// `DO NOTHING` catches conflicts on ANY unique index (PG
/// semantics). `DO UPDATE` assignments/WHERE are planned over the
/// combined scope target++EXCLUDED; unqualified references name the
/// target row (PG rule), which the AST rewrite below arranges by
/// qualifying bare column identifiers with the target qualifier
/// before planning (the combined resolver would otherwise call them
/// ambiguous).
fn plan_on_conflict(
    engine: &crate::Engine,
    on: &sast::OnInsert,
    table: &str,
    insert_alias: Option<&str>,
    ctx: &PlanCtx,
) -> Result<OnConflictPlan> {
    let oc = match on {
        sast::OnInsert::OnConflict(oc) => oc,
        sast::OnInsert::DuplicateKeyUpdate(_) => {
            return unsupported("INSERT ... ON DUPLICATE KEY UPDATE");
        }
        _ => return unsupported("INSERT ... ON CONFLICT (unsupported form)"),
    };
    let handle = engine.lookup_table(table)?;
    let schema = handle.schema().to_vec();
    let pk_names: Vec<String> = handle.primary_key().to_vec();
    let pk_constraint = handle.pk_constraint_name();
    // UNIQUE secondary indexes on the target (arbiter candidates
    // alongside the PRIMARY KEY, per PostgreSQL inference).
    let unique_defs: Vec<super::super::indexes::IndexDef> = engine
        .indexes_for_table(table)
        .iter()
        .filter(|i| i.def.unique)
        .map(|i| i.def.clone())
        .collect();
    let sets_equal_ci = |a: &[String], b: &[String]| -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut x: Vec<String> = a.iter().map(|s| s.to_ascii_lowercase()).collect();
        let mut y: Vec<String> = b.iter().map(|s| s.to_ascii_lowercase()).collect();
        x.sort();
        y.sort();
        x == y
    };
    let indexes_of = |cols: &[String]| -> Vec<usize> {
        cols.iter()
            .filter_map(|c| schema.iter().position(|s| s.name.eq_ignore_ascii_case(c)))
            .collect()
    };
    // Validate the conflict target (when given) against the PK and
    // every UNIQUE secondary index — PostgreSQL arbiter inference.
    let mut has_target = false;
    let mut arbiter_indexes: Vec<usize> = Vec::new();
    match &oc.conflict_target {
        None => {
            if matches!(oc.action, sast::OnConflictAction::DoUpdate(_)) {
                return unsupported("ON CONFLICT DO UPDATE requires a conflict target");
            }
            // `ON CONFLICT DO NOTHING` without a target catches
            // conflicts on ANY unique index (PG semantics); on a
            // table with none it is a plain INSERT.
        }
        Some(sast::ConflictTarget::Columns { columns, predicate }) => {
            if predicate.is_some() {
                return unsupported("ON CONFLICT with a partial-index predicate");
            }
            has_target = true;
            let wanted: Vec<String> = columns.iter().map(norm_ident).collect();
            let matched: Option<Vec<String>> =
                if !pk_names.is_empty() && sets_equal_ci(&wanted, &pk_names) {
                    Some(pk_names.clone())
                } else {
                    unique_defs
                        .iter()
                        .find(|d| sets_equal_ci(&wanted, &d.columns))
                        .map(|d| d.columns.clone())
                };
            match matched {
                Some(cols) => arbiter_indexes = indexes_of(&cols),
                None => {
                    return Err(Error::ConflictTargetMismatch(format!(
                        "ON CONFLICT ({}) has no matching unique index on table {table:?} (PRIMARY KEY is {})",
                        wanted.join(", "),
                        if pk_names.is_empty() {
                            "absent".to_string()
                        } else {
                            pk_names.join(", ")
                        }
                    )));
                }
            }
        }
        Some(sast::ConflictTarget::OnConstraint(name)) => {
            let cname = object_name_last(name)?;
            has_target = true;
            if !pk_names.is_empty() && cname.eq_ignore_ascii_case(&pk_constraint) {
                arbiter_indexes = indexes_of(&pk_names);
            } else if let Some(uq) = handle
                .enforcement()
                .uniques
                .iter()
                .find(|u| u.name.eq_ignore_ascii_case(&cname))
            {
                // A declared UNIQUE constraint (table- or column-level;
                // its backing unique index carries the constraint name)
                // is a valid arbiter by name. A standalone CREATE
                // UNIQUE INDEX name is NOT a constraint: PostgreSQL
                // raises 42704 there (verified on PG 18.7), so index
                // definitions are deliberately not consulted here.
                arbiter_indexes = indexes_of(&uq.columns.clone());
            } else {
                // PostgreSQL: `constraint "x" for table "t" does not
                // exist`, SQLSTATE 42704 (not the 42P10 used when a
                // named arbiter exists but does not match).
                return Err(Error::UndefinedObject(format!(
                    "constraint {cname:?} for table {table:?} does not exist"
                )));
            }
        }
    }
    // Combined scope: target columns first (qualifier = alias or
    // table name), then EXCLUDED columns under qualifier "excluded".
    let qualifier = insert_alias.unwrap_or(table).to_string();
    let underlying = insert_alias.map(|_| table.to_string());
    let mut combined = columns_from_schema(&schema, &qualifier, underlying);
    combined.extend(schema.iter().map(|def| CombinedColumn {
        qualifier: "excluded".to_string(),
        underlying: None,
        name: def.name.clone(),
        physical_name: def.name.clone(),
        ty: SqlType::from_column_def(def),
    }));
    let target_names: Vec<String> = schema.iter().map(|c| c.name.clone()).collect();
    let qualify = |ast: &AstExpr| qualify_unqualified_refs(ast, &qualifier, &target_names);
    let designated = handle.designated_ts_index();
    let pk_indexes = handle.primary_key_indexes();
    match &oc.action {
        sast::OnConflictAction::DoNothing => Ok(OnConflictPlan {
            action: OnConflictActionPlan::DoNothing,
            has_target,
            arbiter_indexes,
        }),
        sast::OnConflictAction::DoUpdate(du) => {
            if arbiter_indexes.is_empty() {
                return Err(Error::ConflictTargetMismatch(
                    "ON CONFLICT DO UPDATE requires a matching unique index as arbiter".into(),
                ));
            }
            if du.assignments.is_empty() {
                return type_error("ON CONFLICT DO UPDATE has no SET assignments");
            }
            let empty_aliases: HashMap<String, Expr> = HashMap::new();
            let mut assignments: Vec<(usize, Expr)> = Vec::with_capacity(du.assignments.len());
            let mut seen_targets: Vec<usize> = Vec::new();
            for assignment in &du.assignments {
                let col_idx = match &assignment.target {
                    sast::AssignmentTarget::ColumnName(name) => {
                        let col_name = object_name_last(name)?;
                        match schema.iter().position(|c| c.name == col_name) {
                            Some(idx) => idx,
                            None => {
                                return type_error(format!(
                                    "column {col_name:?} of relation {table:?} does not exist"
                                ));
                            }
                        }
                    }
                    sast::AssignmentTarget::Tuple(_) => {
                        return unsupported("tuple assignment in ON CONFLICT DO UPDATE SET");
                    }
                };
                if pk_indexes.contains(&col_idx) {
                    return type_error(format!(
                        "cannot update PRIMARY KEY column {:?} in ON CONFLICT DO UPDATE (key columns are immutable on keyed tables; see USER-GUIDE)",
                        schema[col_idx].name
                    ));
                }
                if Some(col_idx) == designated {
                    return type_error(format!(
                        "cannot update designated timestamp column {:?} (it keys the daily partitions)",
                        schema[col_idx].name
                    ));
                }
                if seen_targets.contains(&col_idx) {
                    return type_error(format!(
                        "multiple assignments to column {:?}",
                        schema[col_idx].name
                    ));
                }
                seen_targets.push(col_idx);
                let planned = if is_default_expr(&assignment.value) {
                    Expr::Default
                } else {
                    let rewritten = qualify(&assignment.value);
                    let mut aggregates: Vec<AggregateDef> = Vec::new();
                    let mut windows: Vec<WindowDef> = Vec::new();
                    let mut planner = ExprPlanner {
                        depth: 0,
                        columns: &combined,
                        engine,
                        ctx,
                        aliases: &empty_aliases,
                        named_windows: &[],
                        alias_mode: false,
                        aggregates: &mut aggregates,
                        windows: &mut windows,
                        allow_window: false,
                        in_agg_arg: false,
                    };
                    let planned = planner.plan(&rewritten, false)?;
                    if !aggregates.is_empty() || !windows.is_empty() {
                        return unsupported(
                            "aggregates/window functions in ON CONFLICT DO UPDATE SET clause",
                        );
                    }
                    planned
                };
                if expr_contains_subquery(&planned) {
                    return unsupported("subqueries in ON CONFLICT DO UPDATE SET clause");
                }
                assignments.push((col_idx, planned));
            }
            let where_expr = match &du.selection {
                Some(ast) => {
                    let rewritten = qualify(ast);
                    let mut aggregates: Vec<AggregateDef> = Vec::new();
                    let mut windows: Vec<WindowDef> = Vec::new();
                    let mut planner = ExprPlanner {
                        depth: 0,
                        columns: &combined,
                        engine,
                        ctx,
                        aliases: &empty_aliases,
                        named_windows: &[],
                        alias_mode: false,
                        aggregates: &mut aggregates,
                        windows: &mut windows,
                        allow_window: false,
                        in_agg_arg: false,
                    };
                    let planned = planner.plan(&rewritten, false)?;
                    if !aggregates.is_empty() || !windows.is_empty() {
                        return unsupported(
                            "aggregates/window functions in ON CONFLICT DO UPDATE WHERE clause",
                        );
                    }
                    match planned.ty() {
                        SqlType::Bool | SqlType::Null => Some(planned),
                        other => {
                            return type_error(format!(
                                "WHERE clause must be boolean, got {other}"
                            ));
                        }
                    }
                }
                None => None,
            };
            if where_expr.as_ref().is_some_and(expr_contains_subquery) {
                return unsupported("subqueries in ON CONFLICT DO UPDATE WHERE clause");
            }
            Ok(OnConflictPlan {
                action: OnConflictActionPlan::DoUpdate {
                    assignments,
                    where_expr,
                },
                has_target,
                arbiter_indexes,
            })
        }
    }
}

/// Plan the `RETURNING` list of an `INSERT` or a `DELETE` against the
/// target table's `columns` (which already carry the table alias as
/// qualifier). Shared so both statements accept the same surface:
/// column lists, `*`/`t.*`, arbitrary expressions and aliases, with
/// planner-derived output names and result types. An empty list is
/// rejected (a `RETURNING` clause must project at least one item).
fn plan_returning_items(
    engine: &crate::Engine,
    items: &[sast::SelectItem],
    columns: &[CombinedColumn],
    ctx: &PlanCtx,
) -> Result<Vec<ProjectionItem>> {
    let mut aggregates: Vec<AggregateDef> = Vec::new();
    let mut windows: Vec<WindowDef> = Vec::new();
    let empty_aliases: HashMap<String, Expr> = HashMap::new();
    let mut projection: Vec<ProjectionItem> = Vec::new();
    for item in items {
        match item {
            sast::SelectItem::UnnamedExpr(ast) => {
                let mut planner = ExprPlanner {
                    depth: 0,
                    columns,
                    engine,
                    ctx,
                    aliases: &empty_aliases,
                    alias_mode: false,
                    aggregates: &mut aggregates,
                    windows: &mut windows,
                    allow_window: false,
                    in_agg_arg: false,
                    named_windows: &[],
                };
                let planned = planner.plan(ast, false)?;
                let name = default_output_name(ast, &planned);
                projection.push(ProjectionItem {
                    expr: planned,
                    name,
                });
            }
            sast::SelectItem::ExprWithAlias { expr, alias } => {
                let mut planner = ExprPlanner {
                    depth: 0,
                    columns,
                    engine,
                    ctx,
                    aliases: &empty_aliases,
                    alias_mode: false,
                    aggregates: &mut aggregates,
                    windows: &mut windows,
                    allow_window: false,
                    in_agg_arg: false,
                    named_windows: &[],
                };
                let planned = planner.plan(expr, false)?;
                projection.push(ProjectionItem {
                    expr: planned,
                    name: norm_ident(alias),
                });
            }
            sast::SelectItem::Wildcard(opts) => {
                check_wildcard_options(opts)?;
                expand_wildcard(columns, None, &mut projection)?;
            }
            sast::SelectItem::QualifiedWildcard(kind, opts) => {
                check_wildcard_options(opts)?;
                match kind {
                    sast::SelectItemQualifiedWildcardKind::ObjectName(qualifier) => {
                        let wanted = object_name_last(qualifier)?;
                        expand_wildcard(columns, Some(&wanted), &mut projection)?;
                    }
                    sast::SelectItemQualifiedWildcardKind::Expr(_) => {
                        return unsupported("expression wildcards in RETURNING")
                    }
                }
            }
            sast::SelectItem::ExprWithAliases { .. } => {
                return unsupported("multi-alias RETURNING items")
            }
        }
    }
    if projection.is_empty() {
        return type_error("RETURNING list is empty");
    }
    Ok(projection)
}

/// Plan `DELETE FROM <table> [AS <alias>] [WHERE...] [RETURNING...]`
/// (design §2.1, task 2). Exactly one plain-table target; the predicate is
/// planned with the same `ExprPlanner` configuration as a SELECT
/// `WHERE` (`allow_agg = false`, `allow_window = false`), plus an
/// explicit subquery rejection. `RETURNING` is planned against the same
/// (possibly aliased) target columns as the predicate, sharing the
/// `INSERT... RETURNING` planner. Every other DELETE surface
/// (`USING`, MySQL `ORDER BY`/`LIMIT`, multi-table
/// lists, joins, `OUTPUT`, hints, `ON CLUSTER`, `*` inheritance marker;
/// `ONLY` is a no-op because there is no table inheritance)
/// is [`Error::Unsupported`] — rejected loudly, never approximated.
pub(super) fn plan_delete(
    engine: &crate::Engine,
    del: &sast::Delete,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    if !del.tables.is_empty() {
        return unsupported("multi-table DELETE");
    }
    // DELETE... USING delegates after the shared surface checks
    // below (see the settings check).
    if del.output.is_some() {
        return unsupported("DELETE ... OUTPUT");
    }
    if !del.order_by.is_empty() {
        return unsupported("DELETE ... ORDER BY");
    }
    if del.limit.is_some() {
        return unsupported("DELETE ... LIMIT");
    }
    if del.on_cluster.is_some() {
        return unsupported("DELETE ... ON CLUSTER");
    }
    if !del.optimizer_hints.is_empty() {
        return unsupported("DELETE optimizer hints");
    }
    if del.settings.is_some() {
        return unsupported("DELETE ... SETTINGS");
    }
    if del.using.is_some() {
        return plan_delete_using(engine, del, ctx);
    }
    let targets = match &del.from {
        sast::FromTable::WithFromKeyword(tables) | sast::FromTable::WithoutKeyword(tables) => {
            tables
        }
    };
    if targets.len() != 1 {
        return unsupported(format!(
            "DELETE must name exactly one target table, got {}",
            targets.len()
        ));
    }
    let target = &targets[0];
    if !target.joins.is_empty() {
        return unsupported("DELETE with JOIN");
    }
    let (table, alias_name, col_aliases) = match &target.relation {
        sast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            if args.is_some() {
                return unsupported("table-valued function as DELETE target");
            }
            // `ONLY t` is a no-op (no table inheritance, #301); the
            // `t *` descendants marker is still refused.
            if matches!(
                inheritance,
                Some(sast::TableInheritance::IncludeDescendants)
            ) {
                return unsupported("DELETE FROM ONLY (*) / inheritance markers");
            }
            if *with_ordinality
                || !with_hints.is_empty()
                || version.is_some()
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_directives.is_empty()
            {
                return unsupported("DELETE target table decorations (hints/partitions/sample)");
            }
            let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
                Some(a) => (
                    Some(norm_ident(&a.name)),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (None, Vec::new()),
            };
            (object_name_last(name)?, alias_name, col_aliases)
        }
        other => return unsupported(format!("DELETE target must be a plain table: {other}")),
    };
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
    let underlying = if alias_name.is_some() {
        Some(table.clone())
    } else {
        None
    };
    let mut columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut columns, &col_aliases)?;

    let mut aggregates: Vec<AggregateDef> = Vec::new();
    let mut windows: Vec<WindowDef> = Vec::new();
    let empty_aliases: HashMap<String, Expr> = HashMap::new();
    let where_expr = match &del.selection {
        Some(ast) => {
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &empty_aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(ast, false)?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    // Aggregates/windows are already rejected inside the planner
    // (`allow_agg`/`allow_window` are false, exactly as SELECT
    // WHERE); subqueries need the explicit check (§2.1).
    if !aggregates.is_empty() || !windows.is_empty() {
        return unsupported("aggregates/window functions in DELETE WHERE clause");
    }
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in DELETE WHERE clause");
    }
    let mut referenced_cols = BTreeSet::new();
    if let Some(e) = &where_expr {
        e.collect_columns(&mut referenced_cols);
    }
    // RETURNING is planned against the same columns as the predicate,
    // so a table alias (`DELETE FROM t AS x... RETURNING x.c`) resolves
    // exactly as it does in the WHERE clause. Expressions, `*`, `t.*`
    // and aliases all work; result types come from the planned expressions.
    let returning = match &del.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &columns, ctx)?,
    };
    // RETURNING projects each deleted row independently; an aggregate (or
    // a window function) has no per-row meaning and would never see the
    // referenced columns the capture pass materialises. Reject it at plan
    // time, like PostgreSQL, instead of returning a wrong value.
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in DELETE RETURNING");
    }
    Ok(LogicalPlan::Delete {
        table,
        where_expr,
        referenced_cols,
        returning,
    })
}

/// Plan `UPDATE <table> [AS <alias>] SET col = expr [,...]
/// [WHERE...] [RETURNING...]` (UPDATE design §2.1). Mirrors
/// [`plan_delete`]: one plain-table target, `WHERE` planned like a
/// SELECT predicate (no aggregates/windows/subqueries), `RETURNING`
/// shared with INSERT/DELETE. Every other UPDATE surface (`FROM`,
/// joins, `ORDER BY`/`LIMIT`, `OUTPUT`, `ON CLUSTER`, hints,
/// `SETTINGS`, conflict resolution, tuple assignments) is
/// [`Error::Unsupported`]. Assignment targets resolve against the
/// target schema; the designated timestamp column and duplicate
/// targets are [`Error::TypeError`] (PostgreSQL rejects both).
/// `SET col = DEFAULT` keeps [`Expr::Default`] so the executor resolves
/// the column default per row (serial `nextval` allocates there).
#[allow(clippy::too_many_lines)]
pub(super) fn plan_update(
    engine: &crate::Engine,
    upd: &sast::Update,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    // UPDATE... FROM delegates after the shared surface checks
    // below (see the joins check).
    if upd.output.is_some() {
        return unsupported("UPDATE ... OUTPUT");
    }
    if upd.or.is_some() {
        return unsupported("UPDATE OR resolution clauses");
    }
    if !upd.order_by.is_empty() {
        return unsupported("UPDATE ... ORDER BY");
    }
    if upd.limit.is_some() {
        return unsupported("UPDATE ... LIMIT");
    }
    if upd.on_cluster.is_some() {
        return unsupported("UPDATE ... ON CLUSTER");
    }
    if !upd.optimizer_hints.is_empty() {
        return unsupported("UPDATE optimizer hints");
    }
    if upd.settings.is_some() {
        return unsupported("UPDATE ... SETTINGS");
    }
    if !upd.table.joins.is_empty() {
        return unsupported("UPDATE with JOIN");
    }
    if upd.from.is_some() {
        return plan_update_from(engine, upd, ctx);
    }
    let (table, alias_name, col_aliases) = match &upd.table.relation {
        sast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            if args.is_some() {
                return unsupported("table-valued function as UPDATE target");
            }
            // `ONLY t` is a no-op (no table inheritance, #301); the
            // `t *` descendants marker is still refused.
            if matches!(
                inheritance,
                Some(sast::TableInheritance::IncludeDescendants)
            ) {
                return unsupported("UPDATE ONLY (*) / inheritance markers");
            }
            if *with_ordinality
                || !with_hints.is_empty()
                || version.is_some()
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_directives.is_empty()
            {
                return unsupported("UPDATE target table decorations (hints/partitions/sample)");
            }
            let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
                Some(a) => (
                    Some(norm_ident(&a.name)),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (None, Vec::new()),
            };
            (object_name_last(name)?, alias_name, col_aliases)
        }
        other => return unsupported(format!("UPDATE target must be a plain table: {other}")),
    };
    if upd.assignments.is_empty() {
        return type_error("UPDATE has no SET assignments");
    }
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
    let underlying = if alias_name.is_some() {
        Some(table.clone())
    } else {
        None
    };
    let mut columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut columns, &col_aliases)?;
    let designated = handle.designated_ts_index();
    let pk_indexes = handle.primary_key_indexes();

    // Resolve SET targets first (schema positions, duplicate and
    // designated-timestamp rejection). PRIMARY KEY columns are
    // immutable on keyed tables (updating a key in place would move
    // the row's identity; delete + re-insert instead).
    let mut targets: Vec<usize> = Vec::with_capacity(upd.assignments.len());
    for assignment in &upd.assignments {
        let col_idx = match &assignment.target {
            sast::AssignmentTarget::ColumnName(name) => {
                let col_name = object_name_last(name)?;
                // Column aliases (`UPDATE t AS x(a) SET a =...`) are
                // honoured through `columns`, whose names were rewritten.
                match columns.iter().position(|c| c.name == col_name) {
                    Some(idx) => idx,
                    None => {
                        return type_error(format!(
                            "column {col_name:?} of relation {table:?} does not exist"
                        ));
                    }
                }
            }
            sast::AssignmentTarget::Tuple(_) => {
                return unsupported("tuple assignment in UPDATE SET");
            }
        };
        if Some(col_idx) == designated {
            return type_error(format!(
                "cannot update designated timestamp column {:?} (it keys the daily partitions)",
                schema[col_idx].name
            ));
        }
        if pk_indexes.contains(&col_idx) {
            return type_error(format!(
                "cannot update PRIMARY KEY column {:?} (key columns are immutable on keyed tables; delete and re-insert instead)",
                schema[col_idx].name
            ));
        }
        if targets.contains(&col_idx) {
            return type_error(format!(
                "multiple assignments to column {:?}",
                schema[col_idx].name
            ));
        }
        targets.push(col_idx);
    }

    let empty_aliases: HashMap<String, Expr> = HashMap::new();
    let mut referenced_cols = BTreeSet::new();

    // Plan SET expressions against the pre-update row.
    let mut assignments: Vec<(usize, Expr)> = Vec::with_capacity(upd.assignments.len());
    for (assignment, &col_idx) in upd.assignments.iter().zip(targets.iter()) {
        let planned = if is_default_expr(&assignment.value) {
            Expr::Default
        } else {
            let mut aggregates: Vec<AggregateDef> = Vec::new();
            let mut windows: Vec<WindowDef> = Vec::new();
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &empty_aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(&assignment.value, false)?;
            if !aggregates.is_empty() || !windows.is_empty() {
                return unsupported("aggregates/window functions in UPDATE SET clause");
            }
            planned
        };
        if expr_contains_subquery(&planned) {
            return unsupported("subqueries in UPDATE SET clause");
        }
        planned.collect_columns(&mut referenced_cols);
        assignments.push((col_idx, planned));
    }

    // WHERE, planned exactly like DELETE's.
    let where_expr = match &upd.selection {
        Some(ast) => {
            let mut aggregates: Vec<AggregateDef> = Vec::new();
            let mut windows: Vec<WindowDef> = Vec::new();
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &empty_aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(ast, false)?;
            if !aggregates.is_empty() || !windows.is_empty() {
                return unsupported("aggregates/window functions in UPDATE WHERE clause");
            }
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in UPDATE WHERE clause");
    }
    if let Some(e) = &where_expr {
        e.collect_columns(&mut referenced_cols);
    }

    let returning = match &upd.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &columns, ctx)?,
    };
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in UPDATE RETURNING");
    }
    for item in &returning {
        item.expr.collect_columns(&mut referenced_cols);
    }

    Ok(LogicalPlan::Update {
        table,
        assignments,
        where_expr,
        referenced_cols,
        returning,
    })
}

/// Plan `UPDATE <target> SET … FROM <source> [WHERE …] [RETURNING …]`.
/// The surface checks shared with plain UPDATE already ran in
/// [`plan_update`]; here the source is parsed (exactly one plain
/// table), SET/WHERE are planned over the combined scope, and
/// RETURNING over the target only (PostgreSQL rules). Assignment
/// targets resolve against the target schema; designated-timestamp
/// and PRIMARY KEY targets are refused exactly as in plain UPDATE.
#[allow(clippy::too_many_lines)]
fn plan_update_from(
    engine: &crate::Engine,
    upd: &sast::Update,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    let from_list: &[sast::TableWithJoins] = match &upd.from {
        Some(sast::UpdateTableFromKind::BeforeSet(list))
        | Some(sast::UpdateTableFromKind::AfterSet(list)) => list,
        None => return type_error("UPDATE ... FROM has no FROM clause"),
    };
    if upd.assignments.is_empty() {
        return type_error("UPDATE has no SET assignments");
    }
    let (table, qualifier, underlying, col_aliases) =
        parse_plain_table_factor(&upd.table.relation, "UPDATE target")?;
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let mut target_columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut target_columns, &col_aliases)?;
    let (source_table, source_columns) =
        parse_single_plain_source(engine, from_list, "UPDATE ... FROM")?;
    let mut combined = target_columns.clone();
    combined.extend(source_columns);
    let designated = handle.designated_ts_index();
    let pk_indexes = handle.primary_key_indexes();

    let mut targets: Vec<usize> = Vec::with_capacity(upd.assignments.len());
    for assignment in &upd.assignments {
        let col_idx = match &assignment.target {
            sast::AssignmentTarget::ColumnName(name) => {
                let col_name = object_name_last(name)?;
                match target_columns.iter().position(|c| c.name == col_name) {
                    Some(idx) => idx,
                    None => {
                        return type_error(format!(
                            "column {col_name:?} of relation {table:?} does not exist"
                        ));
                    }
                }
            }
            sast::AssignmentTarget::Tuple(_) => {
                return unsupported("tuple assignment in UPDATE SET");
            }
        };
        if Some(col_idx) == designated {
            return type_error(format!(
                "cannot update designated timestamp column {:?} (it keys the daily partitions)",
                schema[col_idx].name
            ));
        }
        if pk_indexes.contains(&col_idx) {
            return type_error(format!(
                "cannot update PRIMARY KEY column {:?} (key columns are immutable on keyed tables; delete and re-insert instead)",
                schema[col_idx].name
            ));
        }
        if targets.contains(&col_idx) {
            return type_error(format!(
                "multiple assignments to column {:?}",
                schema[col_idx].name
            ));
        }
        targets.push(col_idx);
    }
    let mut assignments: Vec<(usize, Expr)> = Vec::with_capacity(upd.assignments.len());
    for (assignment, &col_idx) in upd.assignments.iter().zip(targets.iter()) {
        let planned = if is_default_expr(&assignment.value) {
            Expr::Default
        } else {
            plan_combined_expr(
                engine,
                &combined,
                &assignment.value,
                ctx,
                "UPDATE ... FROM SET",
            )?
        };
        if expr_contains_subquery(&planned) {
            return unsupported("subqueries in UPDATE ... FROM SET clause");
        }
        assignments.push((col_idx, planned));
    }
    let where_expr = match &upd.selection {
        Some(ast) => {
            let planned = plan_combined_expr(engine, &combined, ast, ctx, "UPDATE ... FROM WHERE")?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in UPDATE ... FROM WHERE clause");
    }
    let returning = match &upd.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &target_columns, ctx)?,
    };
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in UPDATE ... FROM RETURNING");
    }
    Ok(LogicalPlan::UpdateFrom {
        table,
        source_table,
        assignments,
        where_expr,
        returning,
    })
}

/// Plan `DELETE FROM <target> USING <source> [WHERE …] [RETURNING …]`.
/// Mirrors [`plan_update_from`]: one plain source table, WHERE over
/// the combined scope, RETURNING over the target only.
fn plan_delete_using(
    engine: &crate::Engine,
    del: &sast::Delete,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    let using_list: &[sast::TableWithJoins] = del
        .using
        .as_deref()
        .ok_or_else(|| Error::TypeError("DELETE ... USING has no USING clause".into()))?;
    let targets = match &del.from {
        sast::FromTable::WithFromKeyword(tables) | sast::FromTable::WithoutKeyword(tables) => {
            tables
        }
    };
    if targets.len() != 1 {
        return unsupported(format!(
            "DELETE must name exactly one target table, got {}",
            targets.len()
        ));
    }
    let target = &targets[0];
    if !target.joins.is_empty() {
        return unsupported("DELETE with JOIN");
    }
    let (table, qualifier, underlying, col_aliases) =
        parse_plain_table_factor(&target.relation, "DELETE target")?;
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let mut target_columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut target_columns, &col_aliases)?;
    let (source_table, source_columns) =
        parse_single_plain_source(engine, using_list, "DELETE ... USING")?;
    let mut combined = target_columns.clone();
    combined.extend(source_columns);
    let where_expr = match &del.selection {
        Some(ast) => {
            let planned =
                plan_combined_expr(engine, &combined, ast, ctx, "DELETE ... USING WHERE")?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in DELETE ... USING WHERE clause");
    }
    let returning = match &del.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &target_columns, ctx)?,
    };
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in DELETE ... USING RETURNING");
    }
    Ok(LogicalPlan::DeleteUsing {
        table,
        source_table,
        where_expr,
        returning,
    })
}
