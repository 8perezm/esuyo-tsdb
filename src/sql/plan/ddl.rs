use super::*;

/// A fully resolved `ALTER TABLE` plan (design §4.2, task B3):
/// `final_schema`/`final_cluster_by` are the post-ALTER shape,
/// `ops` is the WAL [`AlterOp`] list B5 will log (kind 14), and
/// `actions` mirrors what was actually applied per statement element
/// (IF EXISTS / IF NOT EXISTS skips and identity retypes record
/// nothing). `expected_version` is the catalog schema version the
/// plan was built against (optimistic concurrency at apply, B5).
#[derive(Debug, Clone, PartialEq)]
pub struct AlterPlan {
    /// Table name (normalized).
    pub table: String,
    /// Stable table id (design §4.1).
    pub table_id: u64,
    /// Catalog schema version at plan time.
    pub expected_version: u64,
    /// Post-ALTER schema (ids and defaults resolved).
    pub final_schema: Vec<ColumnDef>,
    /// `CLUSTER BY` column index into `final_schema`, if any.
    pub final_cluster_by: Option<u32>,
    /// WAL operations to log at execution (design §5.2).
    pub ops: Vec<AlterOp>,
    /// Resolved per-element actions, in statement order.
    pub actions: Vec<AlterAction>,
    /// `IF EXISTS` was given on the statement.
    pub if_table_exists: bool,
    /// Nothing would change: B5 logs nothing.
    pub noop: bool,
    /// Standalone `REPAIR PARTITIONS` (design §4.8): no schema change.
    pub repair_only: bool,
    /// Post-ALTER enforcement state (NOT NULL / CHECK / volatile
    /// defaults). Published by the executor alongside the schema
    /// swap and replicated as WAL kind 37 when it differs.
    pub enforcement: EnforcementState,
    /// Enforcement additions this ALTER must validate against
    /// existing data before applying (SET NOT NULL columns, ADD
    /// CHECK expressions): SQLSTATE 23502 / 23514 on violation.
    pub validation: EnforcementState,
}

/// One resolved ALTER element (design §4.2 sketch, with column ids
/// resolved against the working schema).
#[derive(Debug, Clone, PartialEq)]
pub enum AlterAction {
    /// `ADD COLUMN` (including its resolved default, if any).
    AddColumn {
        /// New column name.
        column: String,
        /// Freshly assigned column id.
        column_id: u32,
        /// New column storage type.
        ty: ColumnType,
        /// Resolved default (`None` = type NULL sentinel).
        default: Option<ColumnDefault>,
    },
    /// `DROP COLUMN`.
    DropColumn {
        /// Dropped column name.
        column: String,
        /// Dropped column id.
        column_id: u32,
    },
    /// `COPY COLUMN <src> TO <dst>`.
    CopyColumn {
        /// Source column name.
        src: String,
        /// Source column id.
        src_id: u32,
        /// Destination column name.
        dst: String,
        /// Destination column id.
        dst_id: u32,
    },
    /// Retype (`ALTER COLUMN... [SET DATA] TYPE... [USING...]`).
    RetypeColumn {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
        /// Previous storage type.
        from: ColumnType,
        /// New storage type.
        to: ColumnType,
        /// USING expression text (`None` = implicit cast rules).
        using_sql: Option<String>,
    },
    /// `ALTER COLUMN... SET DEFAULT <expr>` (schema-only; no WAL op —
    /// the change rides in `final_schema`).
    SetDefault {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
        /// Resolved default (`None` = clear, SQL `DEFAULT NULL`).
        default: Option<ColumnDefault>,
    },
    /// `ALTER COLUMN... DROP DEFAULT` (schema-only, as `SetDefault`).
    DropDefault {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `SET CLUSTERED <col>` (custom form).
    SetClustered {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `DROP CLUSTERED <col>` (custom form).
    ClearClustered {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `SET SORTED <col>` (custom form).
    SetSorted {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `DROP SORTED <col>` (custom form).
    ClearSorted {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `SET GROUPED <col>` (custom form).
    SetGrouped {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `DROP GROUPED <col>` (custom form).
    ClearGrouped {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `RENAME COLUMN <old> TO <new>` (metadata-only; no WAL op —
    /// the new name rides in `final_schema` by column id).
    RenameColumn {
        /// Column name before the rename.
        column: String,
        /// Column id.
        column_id: u32,
        /// Column name after the rename.
        new_name: String,
    },
    /// `REORDER COLUMNS (...)` (custom form; schema-only).
    ReorderColumns {
        /// Column names in their new order.
        columns: Vec<String>,
    },
    /// `REPAIR PARTITIONS` (custom form).
    RepairPartitions,
    /// `ALTER COLUMN... SET NOT NULL` (schema-state only).
    SetNotNull {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `ALTER COLUMN... DROP NOT NULL`.
    DropNotNull {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `ALTER TABLE... ADD CONSTRAINT <name> CHECK (...)`.
    AddConstraint {
        /// Constraint name.
        name: String,
    },
    /// `ALTER TABLE... DROP CONSTRAINT <name>`.
    DropConstraint {
        /// Constraint name.
        name: String,
    },
}

pub(super) fn plan_create(
    engine: &crate::Engine,
    ct: &sast::CreateTable,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    if ct.temporary {
        return unsupported("CREATE TEMPORARY TABLE");
    }
    let ts = &ctx.ts;
    let name = object_name_last(&ct.name)?;
    // CREATE TABLE AS (CTAS): schema derived from the query at
    // execution. An explicit parenthesised column list renames the
    // outputs; table constraints (incl. PRIMARY KEY) are not
    // supported on the AS form.
    if let Some(query) = &ct.query {
        if !ct.constraints.is_empty() {
            return unsupported("table constraints in CREATE TABLE AS");
        }
        let explicit_columns = if ct.columns.is_empty() {
            None
        } else {
            let mut cols = Vec::with_capacity(ct.columns.len());
            for col in &ct.columns {
                if !col.options.is_empty() {
                    return unsupported("column options in CREATE TABLE AS column list");
                }
                cols.push(norm_ident(&col.name));
            }
            Some(cols)
        };
        let cluster_by = super::super::ts_syntax::lock_cursor(ts).pop_cluster_by();
        return Ok(LogicalPlan::CreateTableAs {
            name,
            if_not_exists: ct.if_not_exists,
            or_replace: ct.or_replace,
            cluster_by,
            explicit_columns,
            query: Box::new(plan_query(engine, query, ctx)?),
        });
    }
    // Table-level constraints: exactly one PRIMARY KEY (…) is
    // supported (keyed tables), any number of CHECK constraints,
    // and any number of UNIQUE constraints (enforced through the
    // secondary unique-index machinery under the constraint name).
    // FOREIGN KEY / REFERENCES are refused with 0A000 (never
    // silently accepted); every other form keeps a clear 0A000.
    let mut table_level_pk: Vec<String> = Vec::new();
    let mut table_level_pk_name: Option<String> = None;
    let mut table_checks: Vec<(Option<String>, AstExpr)> = Vec::new();
    let mut table_uniques: Vec<(Option<String>, Vec<String>)> = Vec::new();
    for constraint in &ct.constraints {
        match constraint {
            sast::TableConstraint::Check(cc) => {
                if cc.no_inherit {
                    return unsupported("CHECK ... NO INHERIT is not supported");
                }
                table_checks.push((cc.name.clone().map(|i| norm_ident(&i)), (*cc.expr).clone()));
            }
            sast::TableConstraint::ForeignKey(_) => {
                return Err(Error::Unsupported(
                    "FOREIGN KEY constraints are not supported yet (refused with 0A000 instead of silently accepted)"
                        .to_string(),
                ));
            }
            sast::TableConstraint::Unique(uq) => {
                let (cname, cols) = unique_constraint_parts(uq)?;
                table_uniques.push((cname, cols));
            }
            sast::TableConstraint::PrimaryKey(pk) => {
                if !pk.include.is_empty() || !pk.index_options.is_empty() {
                    return unsupported("PRIMARY KEY INCLUDE/index options in CREATE TABLE");
                }
                if pk.index_name.is_some()
                    || matches!(pk.index_type, Some(ref t) if *t != sast::IndexType::BTree)
                {
                    return unsupported(
                        "PRIMARY KEY index name/method in CREATE TABLE is not supported",
                    );
                }
                if pk.characteristics.is_some() {
                    return unsupported(
                        "DEFERRABLE PRIMARY KEY constraints in CREATE TABLE are not supported",
                    );
                }
                if !table_level_pk.is_empty() {
                    return type_error("multiple primary keys specified for table");
                }
                table_level_pk_name = pk.name.clone().map(|i| norm_ident(&i));
                table_level_pk = constraint_index_columns(&pk.columns, "PRIMARY KEY")?;
                if table_level_pk.is_empty() {
                    return type_error("PRIMARY KEY constraint has no columns");
                }
            }
            _ => return unsupported("table constraints in CREATE TABLE"),
        }
    }
    let mut schema = Vec::with_capacity(ct.columns.len());
    // PRIMARY KEY detection: column-level `PRIMARY KEY` options plus
    // the table-level constraint above. NOT NULL / NULL, DEFAULT,
    // CHECK and GENERATED... STORED are recorded into the
    // enforcement state (see `catalog_meta`); REFERENCES / FOREIGN
    // KEY are refused with 0A000; every other column option keeps
    // the historical refusal.
    let mut column_level_pk: Vec<String> = Vec::new();
    let mut column_level_pk_name: Option<String> = None;
    let mut column_uniques: Vec<(Option<String>, Vec<String>)> = Vec::new();
    let mut pending_not_null: Vec<bool> = Vec::with_capacity(ct.columns.len());
    let mut pending_expr_default: Vec<Option<String>> = Vec::with_capacity(ct.columns.len());
    let mut pending_checks: Vec<Vec<(Option<String>, AstExpr)>> =
        Vec::with_capacity(ct.columns.len());
    let mut pending_generated: Vec<Option<AstExpr>> = Vec::with_capacity(ct.columns.len());
    let dict = engine.symbol_snapshot();
    let now_ns = wall_now_ns();
    for col in &ct.columns {
        let mut col_not_null = false;
        let mut col_default_expr: Option<AstExpr> = None;
        let mut col_checks: Vec<(Option<String>, AstExpr)> = Vec::new();
        let mut col_generated: Option<AstExpr> = None;
        for opt in &col.options {
            match &opt.option {
                sast::ColumnOption::PrimaryKey(pk) => {
                    column_level_pk.push(norm_ident(&col.name));
                    if let Some(n) = &opt.name {
                        column_level_pk_name = Some(norm_ident(n));
                    } else if column_level_pk_name.is_none() {
                        column_level_pk_name = pk.name.clone().map(|i| norm_ident(&i));
                    }
                }
                sast::ColumnOption::Unique(uq) => {
                    let (cname, cols) = unique_constraint_parts(uq)?;
                    if !cols.is_empty() && cols.len() != 1 {
                        return unsupported(
                            "column-level UNIQUE with a column list is not supported",
                        );
                    }
                    let cname = cname.or_else(|| opt.name.clone().map(|i| norm_ident(&i)));
                    column_uniques.push((cname, vec![norm_ident(&col.name)]));
                }
                sast::ColumnOption::Null => {}
                sast::ColumnOption::NotNull => col_not_null = true,
                sast::ColumnOption::Default(expr) => {
                    if col_default_expr.is_some() {
                        return Err(Error::Parse("duplicate DEFAULT clause".to_string()));
                    }
                    col_default_expr = Some(expr.clone());
                }
                sast::ColumnOption::Check(cc) => {
                    if cc.no_inherit {
                        return unsupported("CHECK ... NO INHERIT is not supported");
                    }
                    let cname = opt
                        .name
                        .clone()
                        .or_else(|| cc.name.clone())
                        .map(|i| norm_ident(&i));
                    col_checks.push((cname, (*cc.expr).clone()));
                }
                sast::ColumnOption::Generated {
                    generation_expr: Some(expr),
                    generation_expr_mode,
                    generated_as,
                    ..
                } => {
                    let stored = matches!(
                        generation_expr_mode,
                        Some(sast::GeneratedExpressionMode::Stored)
                    ) || matches!(generated_as, sast::GeneratedAs::ExpStored);
                    if !stored {
                        return unsupported(
                            "only GENERATED ALWAYS AS (...) STORED columns are supported (VIRTUAL is not)",
                        );
                    }
                    if col_generated.is_some() {
                        return type_error("multiple GENERATED clauses for one column");
                    }
                    col_generated = Some(expr.clone());
                }
                sast::ColumnOption::Generated { .. } => {
                    return unsupported(
                        "GENERATED columns without an expression (identity columns) are not supported",
                    );
                }
                sast::ColumnOption::ForeignKey(_) => {
                    return Err(Error::Unsupported(
                        "REFERENCES / FOREIGN KEY constraints are not supported yet (refused with 0A000 instead of silently accepted)"
                            .to_string(),
                    ));
                }
                _ => {
                    return unsupported(format!(
                        "column options on {:?} in CREATE TABLE",
                        col.name.value
                    ));
                }
            }
        }
        if col_generated.is_some() && col_default_expr.is_some() {
            return type_error(format!(
                "column {:?} has both a GENERATED expression and a DEFAULT",
                col.name.value
            ));
        }
        let sql_ty = sql_type_from_data_type(&col.data_type)?;
        let storage_ty = sql_ty
            .to_column_type()
            .ok_or_else(|| Error::Unsupported(format!("column type {}", col.data_type)))?;
        let typmod =
            checked_numeric_typmod(storage_ty, sql_ty.typmod().unwrap_or(NUMERIC_UNCONSTRAINED))?;
        let typmod = if storage_ty == ColumnType::Symbol {
            declared_symbol_typmod(&col.data_type).unwrap_or(typmod)
        } else {
            typmod
        };
        // Serial pseudo-types (design §10.1): the column is the integer
        // storage type plus an owned sequence default. The seq id is
        // derived from the stable table id + column id, so it survives
        // rename and is unique across tables/columns.
        let is_serial = is_serial_type(&col.data_type);
        let (default, expr_default_sql) = if is_serial {
            if col_default_expr.is_some() {
                return type_error(format!(
                    "column {:?} has both a serial type and a DEFAULT clause",
                    col.name.value
                ));
            }
            (
                Some(ColumnDefault::NextVal(serial_seq_id(
                    &name,
                    schema.len() as u32 + 1,
                ))),
                None,
            )
        } else {
            match &col_default_expr {
                Some(expr) => {
                    match classify_default(engine, storage_ty, typmod, expr, &dict, now_ns)? {
                        ClassifiedDefault::Const(d) => (d, None),
                        ClassifiedDefault::Expr(sql) => (None, Some(sql)),
                    }
                }
                None => (None, None),
            }
        };
        pending_not_null.push(col_not_null);
        pending_expr_default.push(expr_default_sql);
        pending_checks.push(col_checks);
        pending_generated.push(col_generated);
        schema.push(ColumnDef {
            name: norm_ident(&col.name),
            ty: storage_ty,
            // CREATE assigns ids 1..=n in order (design §4.1/§7);
            // later entry points normalize again idempotently.
            id: schema.len() as u32 + 1,
            default,
            typmod,
        });
    }
    validate_schema(&schema)?;
    // Phase 7a: CLUSTER BY (<col>) extracted by the pre-parser.
    let cluster_by = super::super::ts_syntax::lock_cursor(ts).pop_cluster_by();
    if let Some(col) = &cluster_by {
        match schema.iter().find(|c| &c.name == col) {
            Some(def) if def.is_text_var_column() => {
                return Err(Error::Unsupported(format!(
                    "CLUSTER BY column {col:?} is declared TEXT/VARCHAR: clustering \
                     requires an interned SYMBOL column (issue #226)"
                )))
            }
            Some(def) if def.ty == ColumnType::Symbol => {}
            Some(def) => {
                return Err(Error::ColumnTypeMismatch {
                    column: col.clone(),
                    expected: ColumnType::Symbol,
                    found: def.ty,
                })
            }
            None => {
                return Err(Error::UnknownColumn(format!(
                    "CLUSTER BY column {col:?} does not exist"
                )))
            }
        }
    }
    // Resolve the PRIMARY KEY (column-level spellings first, then the
    // table-level constraint): both together, or the same column
    // twice, is PostgreSQL's "multiple primary keys" error. Unknown
    // columns are UnknownColumn; REAL/FLOAT keys are refused clearly
    // (their storage NULL sentinel is NaN, which cannot participate
    // in a NOT NULL key — see USER-GUIDE "Keyed tables").
    let mut primary_key: Vec<String> = Vec::new();
    for cand in column_level_pk.iter().chain(table_level_pk.iter()) {
        match schema.iter().find(|c| &c.name == cand) {
            Some(def) => primary_key.push(def.name.clone()),
            None => {
                return Err(Error::UnknownColumn(format!(
                    "column {cand:?} named in PRIMARY KEY does not exist"
                )));
            }
        }
    }
    if !primary_key.is_empty() {
        let mut seen: Vec<String> = Vec::new();
        for col_name in &primary_key {
            if seen.contains(col_name) {
                return type_error("multiple primary keys specified for table");
            }
            seen.push(col_name.clone());
        }
        if !column_level_pk.is_empty() && !table_level_pk.is_empty() {
            return type_error("multiple primary keys specified for table");
        }
        for col_name in &primary_key {
            let def = schema
                .iter()
                .find(|c| &c.name == col_name)
                .expect("resolved above");
            if matches!(def.ty, ColumnType::Real | ColumnType::Float) {
                return unsupported(format!(
                    "PRIMARY KEY on REAL/FLOAT column {col_name:?} is not supported (use an integer, text, timestamp, numeric or uuid key)"
                ));
            }
        }
    }
    // Assemble the enforcement state now that ids and the PRIMARY
    // KEY are resolved: NOT NULL / volatile defaults by column id,
    // CHECKs validated against the full schema, GENERATED
    // expressions validated (boolean-free: any pushable type) and
    // checked for self-reference.
    let mut enforcement = EnforcementState::default();
    for (idx, def) in schema.iter().enumerate() {
        if pending_not_null[idx] {
            enforcement.not_null.push(def.id);
        }
        if let Some(sql) = &pending_expr_default[idx] {
            enforcement.expr_defaults.push((def.id, sql.clone()));
        }
    }
    for pk_name in &primary_key {
        if let Some(def) = schema.iter().find(|c| &c.name == pk_name) {
            if !enforcement.not_null.contains(&def.id) {
                enforcement.not_null.push(def.id);
            }
        }
    }
    // The PRIMARY KEY constraint name: an explicit CONSTRAINT name
    // (table- or column-level) wins over PostgreSQL's `<table>_pkey`.
    let pk_explicit_name = table_level_pk_name.or(column_level_pk_name);
    let mut taken_check_names: Vec<String> = Vec::new();
    if !primary_key.is_empty() {
        taken_check_names.push(
            pk_explicit_name
                .clone()
                .unwrap_or_else(|| format!("{name}_pkey")),
        );
    }
    for (idx, col_checks) in pending_checks.iter().enumerate() {
        for (cname, cexpr) in col_checks {
            let defn = plan_check_def(
                engine,
                &schema,
                &name,
                cname.clone(),
                cexpr,
                Some(&schema[idx].name),
                &taken_check_names,
            )?;
            taken_check_names.push(defn.name.clone());
            enforcement.checks.push(defn);
        }
    }
    for (cname, cexpr) in &table_checks {
        let defn = plan_check_def(
            engine,
            &schema,
            &name,
            cname.clone(),
            cexpr,
            None,
            &taken_check_names,
        )?;
        taken_check_names.push(defn.name.clone());
        enforcement.checks.push(defn);
    }
    // Resolve the UNIQUE constraints (table-level first, then
    // column-level) against the schema and name them PostgreSQL-style:
    // explicit CONSTRAINT name, else `<table>_<cols joined>_key` with
    // a numeric suffix when that name is already taken on this table.
    // Enforcement is the secondary unique-index machinery, registered
    // by the executor under this name; the enforcement record carries
    // the constraint identity for catalog views and replication.
    if !primary_key.is_empty() {
        if let Some(n) = &pk_explicit_name {
            enforcement.pk_name = Some(n.clone());
        }
    }
    {
        let all_uniques = table_uniques.iter().chain(column_uniques.iter());
        for (cname, cols) in all_uniques {
            let mut resolved: Vec<String> = Vec::with_capacity(cols.len());
            for cand in cols {
                match schema.iter().find(|c| &c.name == cand) {
                    Some(def) => {
                        if resolved.iter().any(|c| c == &def.name) {
                            return Err(Error::InvalidColumnReference(format!(
                                "column {:?} appears twice in unique constraint",
                                def.name
                            )));
                        }
                        resolved.push(def.name.clone());
                    }
                    None => {
                        return Err(Error::UnknownColumn(format!(
                            "column {cand:?} named in UNIQUE constraint does not exist"
                        )));
                    }
                }
            }
            if resolved.is_empty() {
                return type_error("UNIQUE constraint has no columns");
            }
            let uname = match cname {
                Some(n) => {
                    if taken_check_names.iter().any(|t| t == n) {
                        return Err(Error::DuplicateObject(format!(
                            "constraint {n:?} for relation {name:?} already exists"
                        )));
                    }
                    n.clone()
                }
                None => {
                    let base = format!("{name}_{}_key", resolved.join("_"));
                    let mut candidate = base.clone();
                    let mut n_suffix = 1;
                    while taken_check_names.iter().any(|t| t == &candidate) {
                        candidate = format!("{base}{n_suffix}");
                        n_suffix += 1;
                    }
                    candidate
                }
            };
            taken_check_names.push(uname.clone());
            enforcement
                .uniques
                .push(super::super::catalog_meta::UniqueDef {
                    name: uname,
                    columns: resolved,
                });
        }
    }
    let generated_idxs: std::collections::HashSet<usize> = pending_generated
        .iter()
        .enumerate()
        .filter_map(|(i, g)| g.as_ref().map(|_| i))
        .collect();
    for (idx, gen) in pending_generated.iter().enumerate() {
        let Some(gen_expr) = gen else { continue };
        let planned = plan_generated_expr(engine, &schema, gen_expr)?;
        if !default_result_pushable(planned.ty(), schema[idx].ty) {
            return type_error(format!(
                "GENERATED expression for column {:?} has result type {:?} which cannot be stored in a {} column",
                schema[idx].name,
                planned.ty(),
                schema[idx].ty
            ));
        }
        for col in super::super::constraints::distinct_column_exprs(&planned) {
            if let Expr::Column { idx: ref_idx, .. } = col {
                if generated_idxs.contains(&ref_idx) {
                    return Err(Error::InvalidObjectDefinition(format!(
                        "cannot use generated column {:?} in column generation expression",
                        schema[ref_idx].name
                    )));
                }
            }
        }
        enforcement
            .generated
            .push((schema[idx].id, gen_expr.to_string()));
    }
    Ok(LogicalPlan::Create {
        name,
        schema,
        if_not_exists: ct.if_not_exists,
        or_replace: ct.or_replace,
        cluster_by,
        primary_key,
        enforcement,
    })
}

/// Plan `TRUNCATE [TABLE] <name>[,...] [RESTART IDENTITY]`.
pub(super) fn plan_truncate(tr: &sast::Truncate) -> Result<LogicalPlan> {
    if tr.partitions.is_some() {
        return unsupported("TRUNCATE ... PARTITION");
    }
    if tr.on_cluster.is_some() {
        return unsupported("TRUNCATE ... ON CLUSTER");
    }
    // CASCADE/RESTRICT are accepted and ignored: this engine has no
    // foreign keys, and views are not cascade-dropped (see GUIDE).
    let mut tables = Vec::with_capacity(tr.table_names.len());
    for target in &tr.table_names {
        tables.push(object_name_last(&target.name)?);
    }
    if tables.is_empty() {
        return type_error("TRUNCATE has no tables");
    }
    let restart_identity = matches!(tr.identity, Some(sast::TruncateIdentityOption::Restart));
    Ok(LogicalPlan::Truncate {
        tables,
        restart_identity,
        if_exists: tr.if_exists,
    })
}

/// Plan `CREATE [OR REPLACE] VIEW <name> [(<col>[,...])] AS <query>`.
/// The defining query is validated by planning it now (PostgreSQL
/// validates view definitions at CREATE) and stored as SQL text for
/// plan-time expansion. Materialized/secure views are unsupported;
/// explicit column lists rename the view's output columns
/// positionally (R5-3).
pub(super) fn plan_create_view(
    engine: &crate::Engine,
    cv: &sast::CreateView,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    if cv.secure || cv.or_alter || cv.temporary || cv.with_no_schema_binding || cv.copy_grants {
        return unsupported("CREATE VIEW modifiers (SECURE/OR ALTER/TEMP/…)");
    }
    if cv.to.is_some() || cv.params.is_some() || !cv.cluster_by.is_empty() {
        return unsupported("CREATE VIEW ... TO / algorithm params / CLUSTER BY");
    }
    // R5-3: an explicit column list names the view's output columns.
    let mut columns: Vec<String> = Vec::with_capacity(cv.columns.len());
    for c in &cv.columns {
        if c.data_type.is_some() || c.options.is_some() {
            return unsupported("CREATE VIEW column types/options");
        }
        columns.push(norm_ident(&c.name));
    }
    let name = object_name_last(&cv.name)?;
    if cv.materialized {
        // The pre-parser captured the original query text (with
        // SAMPLE BY) plus WITH [NO] DATA / AUTO_REFRESH trailing
        // clauses sqlparser cannot carry. Fall back to the AST
        // rendering + WITH (…) options when absent (a statement
        // that bypassed the pre-parser).
        let spec = {
            let mut cursor = super::super::ts_syntax::lock_cursor(&ctx.ts);
            let spec = cursor.pop_matview_create();
            // The defining query's SAMPLE BY etc. were extracted
            // into THIS statement's cursor but are consumed by the
            // fresh re-plan below (original text, fresh cursor) —
            // discard the outer copies so `finish()` doesn't
            // report them as misplaced.
            cursor.discard_query_specs();
            spec
        };
        let (query_sql, with_data, auto_refresh_secs) = match spec {
            Some(s) => (s.query_sql, s.with_data, s.auto_refresh_secs),
            None => (
                cv.query.to_string(),
                true,
                matview_auto_refresh_from_options(&cv.options)?,
            ),
        };
        let auto_refresh_secs = match auto_refresh_secs {
            Some(s) => Some(s),
            None => matview_auto_refresh_from_options(&cv.options)?,
        };
        // Validate now (PostgreSQL validates the defining query at
        // CREATE): plan the ORIGINAL text so SAMPLE BY and friends
        // resolve exactly as they will at refresh.
        let (stmt, extras) = engine.parse_one(&query_sql)?;
        match engine.plan_parsed(&stmt, extras)? {
            LogicalPlan::Select(_) => {}
            _ => {
                return unsupported("CREATE MATERIALIZED VIEW query must be a SELECT");
            }
        }
        return Ok(LogicalPlan::CreateMatView {
            name,
            query_sql,
            if_not_exists: cv.if_not_exists,
            with_data,
            auto_refresh_secs,
        });
    }
    // R5-3: `tvf::rewrite` does not descend into CREATE VIEW, so run
    // the decorrelation/TVF rewrite over the defining query here;
    // the rewritten (decorrelated) text is what gets stored.
    let mut stmt = sast::Statement::Query(cv.query.clone());
    super::super::tvf::rewrite(engine, &mut stmt)?;
    let sast::Statement::Query(query) = stmt else {
        return unsupported("CREATE VIEW query rewrite");
    };
    // Validate now: replan the parsed query (expansion included, so
    // views over views validate transitively).
    let planned = plan_query(engine, &query, ctx)?;
    if !columns.is_empty() {
        let width = planned.output_columns().len();
        if columns.len() != width {
            return type_error(format!(
                "CREATE VIEW {name} has {} column names for {width} view columns",
                columns.len()
            ));
        }
    }
    // The column list is carried in `columns`; execution encodes it
    // into the stored SQL header (see `execute_create_view`).
    let query_sql = query.to_string();
    Ok(LogicalPlan::CreateView {
        name,
        query_sql,
        columns,
        or_replace: cv.or_replace,
    })
}

/// Plan `CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table
/// (col[,...])`. The table and columns are resolved against the
/// catalog now (PostgreSQL validates at CREATE); an unnamed index
/// gets the PostgreSQL default name `{table}_{cols}_idx`.
/// CONCURRENTLY, partial predicates, INCLUDE columns, non-btree
/// access methods and NULLS NOT DISTINCT are refused explicitly.
/// Column ASC/DESC modifiers are recorded on the definition
/// (equality/IN/range seeks are direction-independent, but
/// `pg_index.indoption` and pgjdbc `ASC_OR_DESC` reflection read
/// the direction back); explicit NULL ordering keeps PostgreSQL's
/// defaults (ASC NULLS LAST, DESC NULLS FIRST).
pub(super) fn plan_create_index(
    engine: &crate::Engine,
    ci: &sast::CreateIndex,
) -> Result<LogicalPlan> {
    if ci.concurrently || ci.r#async {
        return unsupported("CREATE INDEX CONCURRENTLY");
    }
    if ci.predicate.is_some() {
        return unsupported("partial CREATE INDEX ... WHERE");
    }
    if !ci.include.is_empty() {
        return unsupported("CREATE INDEX ... INCLUDE");
    }
    if !ci.with.is_empty() || !ci.index_options.is_empty() || !ci.alter_options.is_empty() {
        return unsupported("CREATE INDEX ... WITH / index options");
    }
    if let Some(using) = &ci.using {
        if !matches!(using, sast::IndexType::BTree) {
            return unsupported(format!("index access method {using} (only btree)"));
        }
    }
    if ci.nulls_distinct == Some(false) {
        return unsupported("CREATE UNIQUE INDEX ... NULLS NOT DISTINCT");
    }
    if ci.columns.is_empty() {
        return type_error("CREATE INDEX has no columns");
    }
    let table = object_name_last(&ci.table_name)?;
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema();
    let mut columns: Vec<String> = Vec::with_capacity(ci.columns.len());
    let mut descending: Vec<bool> = Vec::with_capacity(ci.columns.len());
    for ic in &ci.columns {
        if ic.operator_class.is_some() {
            return unsupported("index operator classes");
        }
        let raw = match &ic.column.expr {
            AstExpr::Identifier(id) => norm_ident(id),
            AstExpr::CompoundIdentifier(parts) => {
                // `t.col` spelling: resolve on the last part.
                match parts.last() {
                    Some(id) => norm_ident(id),
                    None => return unsupported("empty index column name"),
                }
            }
            _ => return unsupported("expression indexes"),
        };
        let canonical = schema
            .iter()
            .find(|c| c.name == raw || c.name.eq_ignore_ascii_case(&raw))
            .map(|c| c.name.clone())
            .ok_or_else(|| {
                Error::UnknownColumn(format!("column {raw:?} does not exist on table {table:?}"))
            })?;
        if columns.contains(&canonical) {
            return type_error(format!(
                "column {canonical:?} appears more than once in CREATE INDEX"
            ));
        }
        columns.push(canonical);
        descending.push(matches!(
            ic.column.options.sort,
            Some(sast::OrderBySort::Desc)
        ));
    }
    let name = match &ci.name {
        Some(n) => object_name_last(n)?,
        None => format!("{}_{}_idx", table, columns.join("_")),
    };
    validate_name(&name)?;
    Ok(LogicalPlan::CreateIndex {
        def: super::super::indexes::IndexDef {
            name,
            table,
            columns,
            unique: ci.unique,
            descending,
        },
        if_not_exists: ci.if_not_exists,
    })
}

/// Plan `CREATE [OR REPLACE] FUNCTION...`.
pub(super) fn plan_create_function(
    engine: &crate::Engine,
    cf: &sast::CreateFunction,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    let (func, or_replace) = super::super::udf::UserFunction::from_ast(cf)?;
    validate_user_function(engine, &func, ctx)?;
    if let Some(existing) = engine.user_function_by_signature(&func.name, &func.arg_types()) {
        if !or_replace {
            return Err(Error::TableExists(format!(
                "function {} already exists",
                func.signature()
            )));
        }
        if !existing.ret.same_identity(&func.ret) {
            return Err(Error::TypeError(format!(
                "cannot change return type of existing function {} (PostgreSQL: \
                 hint: DROP FUNCTION {} first)",
                existing.signature(),
                existing.signature()
            )));
        }
    }
    Ok(LogicalPlan::CreateFunction { func, or_replace })
}

/// Plan `DROP FUNCTION [IF EXISTS] name[(types)][,...]`.
/// Signature resolution and dependency checks happen at execution
/// (they need the then-current registry, like view drops).
pub(super) fn plan_drop_function(df: &sast::DropFunction) -> Result<LogicalPlan> {
    let mut targets = Vec::with_capacity(df.func_desc.len());
    for fd in &df.func_desc {
        // `DROP FUNCTION` targets the single user schema
        // (review F4): `pg_catalog.…` / other schemas do not
        // silently drop the public function.
        let qualifier = object_name_qualifier(&fd.name)?;
        if qualifier.iter().map(|s| s.as_str()).eq(["pg_catalog"]) {
            return Err(Error::TypeError(format!(
                "function {} does not exist in schema pg_catalog",
                object_name_last(&fd.name)?
            )));
        }
        check_function_schema(&qualifier)?;
        let name = object_name_last(&fd.name)?;
        let arg_types = match &fd.args {
            None => None,
            Some(args) => {
                let mut tys = Vec::with_capacity(args.len());
                for arg in args {
                    tys.push(sql_type_from_data_type(&arg.data_type)?);
                }
                Some(tys)
            }
        };
        targets.push((name, arg_types));
    }
    let cascade = matches!(df.drop_behavior, Some(sast::DropBehavior::Cascade));
    Ok(LogicalPlan::DropFunction {
        targets,
        if_exists: df.if_exists,
        cascade,
    })
}

// ---------------------------------------------------------------------------
// ALTER TABLE planning (design §4, task B3)
// ---------------------------------------------------------------------------
//
// Planning only: plans resolve against the catalog handle's current
// schema and produce the final schema + WAL op list; execution is
// task B5 (`execute_plan` returns Unsupported until then). Elements
// resolve sequentially against a working schema clone, so later
// elements see earlier ones (ADD then SET DEFAULT on the new column
// works; DROP then ADD of the same name gets a fresh id).

/// Raw (unresolved) ALTER element, converted from the sqlparser AST
/// or the pre-parser custom forms.
#[allow(clippy::large_enum_variant)]
enum RawAlterAction {
    AddColumn {
        /// Column definition with `id: 0` (assigned at resolution).
        def: ColumnDef,
        /// `DEFAULT <expr>` clause, if any.
        default_expr: Option<AstExpr>,
        /// `GENERATED ALWAYS AS (<expr>) STORED`, if any.
        generated_expr: Option<AstExpr>,
        /// `IF NOT EXISTS` was given.
        if_not_exists: bool,
        /// `NOT NULL` was declared on the new column.
        not_null: bool,
        /// Column-level `CHECK` clauses: `(constraint name, expr)`.
        checks: Vec<(Option<String>, AstExpr)>,
    },
    DropColumn {
        name: String,
        /// `IF EXISTS` was given: a missing column is skipped.
        if_exists: bool,
        /// `CASCADE` was given: dependent CHECK constraints drop too.
        cascade: bool,
    },
    SetNotNull {
        name: String,
    },
    DropNotNull {
        name: String,
    },
    AddCheck {
        /// Explicit `CONSTRAINT <name>`, if any.
        name: Option<String>,
        expr: AstExpr,
    },
    DropConstraint {
        name: String,
        if_exists: bool,
        #[allow(dead_code)]
        // recorded for the action trace; checks have no dependents to cascade into
        cascade: bool,
    },
    CopyColumn {
        src: String,
        dst: String,
    },
    RenameColumn {
        old: String,
        new: String,
    },
    RetypeColumn {
        name: String,
        new_ty: ColumnType,
        /// Typmod for a numeric target (`NUMERIC_UNCONSTRAINED`
        /// otherwise); tier-checked at conversion.
        new_typmod: i32,
        using: Option<AstExpr>,
    },
    SetDefault {
        name: String,
        /// `None` is only reachable via `SET DEFAULT NULL`-fallthrough;
        /// kept explicit for symmetry with `DropDefault`.
        expr: Option<AstExpr>,
    },
    DropDefault {
        name: String,
    },
    SetClustered {
        name: String,
        on: bool,
    },
    SetSorted {
        name: String,
        on: bool,
    },
    SetGrouped {
        name: String,
        on: bool,
    },
    ReorderColumns {
        names: Vec<String>,
    },
    RepairPartitions,
}

/// Plan a standard `ALTER TABLE` statement (sqlparser AST path).
/// `ts` carries the pre-parser-stripped `USING` expressions.
pub(super) fn plan_alter_statement(
    engine: &crate::Engine,
    at: &sast::AlterTable,
    ts: &SharedTsCursor,
) -> Result<LogicalPlan> {
    if at.on_cluster.is_some() {
        return unsupported("ALTER TABLE ... ON CLUSTER");
    }
    if at.location.is_some() {
        return unsupported("ALTER TABLE ... SET LOCATION");
    }
    if at.table_type.is_some() {
        return unsupported("ALTER TABLE with a table type (ICEBERG/DYNAMIC/EXTERNAL/FOREIGN)");
    }
    let table = object_name_last(&at.name)?;
    // RENAME TABLE must be the only operation (design §4.3).
    let mut rename_to: Option<String> = None;
    for op in &at.operations {
        if let sast::AlterTableOperation::RenameTable { table_name } = op {
            if rename_to.is_some() || at.operations.len() > 1 {
                return unsupported("RENAME TABLE combined with other ALTER TABLE operations");
            }
            let new_name = match table_name {
                sast::RenameTableNameKind::To(name) | sast::RenameTableNameKind::As(name) => {
                    object_name_last(name)?
                }
            };
            rename_to = Some(new_name);
        }
    }
    if let Some(new_name) = rename_to {
        if !engine.table_exists(&table) {
            if at.if_exists {
                return Ok(LogicalPlan::Alter(Box::new(noop_alter_plan(&table, true))));
            }
            return Err(Error::TableNotFound(table));
        }
        validate_name(&new_name)?;
        if new_name == table {
            return Ok(LogicalPlan::Alter(Box::new(noop_alter_plan(
                &table,
                at.if_exists,
            ))));
        }
        if engine.table_exists(&new_name) {
            return Err(Error::TableExists(new_name));
        }
        return Ok(LogicalPlan::RenameTable {
            old: table,
            new: new_name,
        });
    }
    let handle = match engine.lookup_table(&table) {
        Ok(h) => h,
        Err(Error::TableNotFound(_)) if at.if_exists => {
            return Ok(LogicalPlan::Alter(Box::new(noop_alter_plan(&table, true))));
        }
        Err(e) => return Err(e),
    };
    let raw = convert_alter_operations(&at.operations, ts)?;
    Ok(LogicalPlan::Alter(Box::new(plan_alter_actions(
        engine,
        &handle,
        &table,
        at.if_exists,
        raw,
    )?)))
}

/// Plan a custom-form `ALTER TABLE` extracted by the pre-parser
/// (design §4.2): COPY COLUMN / REORDER COLUMNS / REPAIR PARTITIONS /
/// SET|DROP SORTED|GROUPED|CLUSTERED.
pub(crate) fn plan_alter_spec(engine: &crate::Engine, spec: AlterSpec) -> Result<LogicalPlan> {
    let handle = engine.lookup_table(&spec.table)?;
    let raw = match spec.action {
        AlterSpecAction::CopyColumn { src, dst } => {
            vec![RawAlterAction::CopyColumn { src, dst }]
        }
        AlterSpecAction::ReorderColumns { cols } => {
            vec![RawAlterAction::ReorderColumns { names: cols }]
        }
        AlterSpecAction::RepairPartitions => vec![RawAlterAction::RepairPartitions],
        AlterSpecAction::SetSorted { column, on } => {
            vec![RawAlterAction::SetSorted { name: column, on }]
        }
        AlterSpecAction::SetGrouped { column, on } => {
            vec![RawAlterAction::SetGrouped { name: column, on }]
        }
        AlterSpecAction::SetClustered { column, on } => {
            vec![RawAlterAction::SetClustered { name: column, on }]
        }
    };
    Ok(LogicalPlan::Alter(Box::new(plan_alter_actions(
        engine,
        &handle,
        &spec.table,
        false,
        raw,
    )?)))
}

/// The no-op plan returned for `IF EXISTS` on a missing table and
/// rename-to-self: `expected_version: 0` with an empty schema — B5
/// logs nothing for `noop` plans, so the placeholder fields are inert.
fn noop_alter_plan(table: &str, if_table_exists: bool) -> AlterPlan {
    AlterPlan {
        table: table.to_string(),
        table_id: crate::types::stable_table_id(table),
        expected_version: 0,
        final_schema: Vec::new(),
        final_cluster_by: None,
        ops: Vec::new(),
        actions: Vec::new(),
        if_table_exists,
        noop: true,
        repair_only: false,
        enforcement: EnforcementState::default(),
        validation: EnforcementState::default(),
    }
}

/// SQL type -> (storage type, typmod) for ALTER column definitions,
/// mirroring `plan_create` (including the fixed-tier numeric check).
fn alter_storage_ty(dt: &sast::DataType) -> Result<(ColumnType, i32)> {
    let sql_ty = sql_type_from_data_type(dt)?;
    let storage_ty = sql_ty
        .to_column_type()
        .ok_or_else(|| Error::Unsupported(format!("column type {dt}")))?;
    let typmod =
        checked_numeric_typmod(storage_ty, sql_ty.typmod().unwrap_or(NUMERIC_UNCONSTRAINED))?;
    let typmod = if storage_ty == ColumnType::Symbol {
        declared_symbol_typmod(dt).unwrap_or(typmod)
    } else {
        typmod
    };
    Ok((storage_ty, typmod))
}

/// Convert one ADD COLUMN column definition: only a `DEFAULT` option
/// is supported (design §4.4); everything else is Unsupported.
fn alter_add_column(def: &sast::ColumnDef, if_not_exists: bool) -> Result<RawAlterAction> {
    // Serial pseudo-types expand only in CREATE (design §10.7). ACCEPTING
    // them here would silently create a plain INTEGER column with no
    // sequence, which is especially misleading in Raft mode where serial
    // is refused outright (review issue 1). Refuse with 0A000 (`Unsupported`).
    if is_serial_type(&def.data_type) {
        return Err(Error::Unsupported(
            "ADD COLUMN with a serial type is not supported".to_string(),
        ));
    }
    let mut default_expr = None;
    let mut generated_expr: Option<AstExpr> = None;
    let mut not_null = false;
    let mut checks: Vec<(Option<String>, AstExpr)> = Vec::new();
    for opt in &def.options {
        match &opt.option {
            sast::ColumnOption::Default(expr) => {
                if default_expr.is_some() {
                    return Err(Error::Parse("duplicate DEFAULT clause".to_string()));
                }
                default_expr = Some(expr.clone());
            }
            sast::ColumnOption::NotNull => not_null = true,
            sast::ColumnOption::Null => {}
            sast::ColumnOption::Check(cc) => {
                let name = opt
                    .name
                    .clone()
                    .or_else(|| cc.name.clone())
                    .map(|i| norm_ident(&i));
                checks.push((name, (*cc.expr).clone()));
            }
            sast::ColumnOption::ForeignKey(_) => {
                return Err(Error::Unsupported(
                    "FOREIGN KEY / REFERENCES in ADD COLUMN is not supported yet (refused with 0A000 instead of silently accepted)"
                        .to_string(),
                ));
            }
            sast::ColumnOption::Generated {
                generation_expr: Some(expr),
                generation_expr_mode,
                generated_as,
                ..
            } => {
                let stored = matches!(
                    generation_expr_mode,
                    Some(sast::GeneratedExpressionMode::Stored)
                ) || matches!(generated_as, sast::GeneratedAs::ExpStored);
                if !stored {
                    return unsupported(
                        "only GENERATED ALWAYS AS (...) STORED columns are supported (VIRTUAL is not)",
                    );
                }
                if generated_expr.is_some() {
                    return type_error("multiple GENERATED clauses for one column");
                }
                generated_expr = Some(expr.clone());
            }
            sast::ColumnOption::Generated { .. } => {
                return unsupported(
                    "GENERATED columns without an expression (identity columns) are not supported",
                );
            }
            other => {
                return unsupported(format!("ADD COLUMN option {other}"));
            }
        }
    }
    if generated_expr.is_some() && default_expr.is_some() {
        return type_error(format!(
            "column {:?} has both a GENERATED expression and a DEFAULT",
            def.name.value
        ));
    }
    let (ty, typmod) = alter_storage_ty(&def.data_type)?;
    Ok(RawAlterAction::AddColumn {
        def: ColumnDef {
            name: norm_ident(&def.name),
            ty,
            id: 0,
            default: None,
            typmod,
        },
        default_expr,
        generated_expr,
        if_not_exists,
        not_null,
        checks,
    })
}

/// Convert sqlparser ALTER operations to raw actions. RENAME TABLE
/// is handled by the caller; CHANGE/MODIFY COLUMN and every other
/// operation are Unsupported (design §4.2 supported set).
/// USING expressions were stripped by the pre-parser (the generic
/// dialect cannot parse them) and arrive via the cursor queue in
/// operation order.
fn convert_alter_operations(
    ops: &[sast::AlterTableOperation],
    ts: &SharedTsCursor,
) -> Result<Vec<RawAlterAction>> {
    let mut raw = Vec::new();
    for op in ops {
        match op {
            sast::AlterTableOperation::AddColumn {
                if_not_exists,
                column_def,
                ..
            } => {
                raw.push(alter_add_column(column_def, *if_not_exists)?);
            }
            sast::AlterTableOperation::DropColumn {
                column_names,
                if_exists,
                drop_behavior,
                ..
            } => {
                let cascade = matches!(drop_behavior, Some(sast::DropBehavior::Cascade));
                for name in column_names {
                    raw.push(RawAlterAction::DropColumn {
                        name: norm_ident(name),
                        if_exists: *if_exists,
                        cascade,
                    });
                }
            }
            sast::AlterTableOperation::AddConstraint {
                constraint,
                not_valid,
            } => match constraint {
                sast::TableConstraint::Check(cc) => {
                    if *not_valid {
                        return unsupported("ADD CONSTRAINT ... CHECK NOT VALID is not supported");
                    }
                    if cc.no_inherit {
                        return unsupported("CHECK ... NO INHERIT is not supported");
                    }
                    raw.push(RawAlterAction::AddCheck {
                        name: cc.name.clone().map(|i| norm_ident(&i)),
                        expr: (*cc.expr).clone(),
                    });
                }
                sast::TableConstraint::ForeignKey(_) => {
                    return Err(Error::Unsupported(
                            "FOREIGN KEY constraints are not supported yet (refused with 0A000 instead of silently accepted)"
                                .to_string(),
                        ));
                }
                other => {
                    return unsupported(format!("ALTER TABLE ADD CONSTRAINT {other}"));
                }
            },
            sast::AlterTableOperation::DropConstraint {
                name,
                if_exists,
                drop_behavior,
            } => {
                raw.push(RawAlterAction::DropConstraint {
                    name: norm_ident(name),
                    if_exists: *if_exists,
                    cascade: matches!(drop_behavior, Some(sast::DropBehavior::Cascade)),
                });
            }
            sast::AlterTableOperation::AlterColumn { column_name, op } => {
                let name = norm_ident(column_name);
                match op {
                    sast::AlterColumnOperation::SetDefault { value } => {
                        raw.push(RawAlterAction::SetDefault {
                            name,
                            expr: Some(value.clone()),
                        });
                    }
                    sast::AlterColumnOperation::DropDefault => {
                        raw.push(RawAlterAction::DropDefault { name });
                    }
                    sast::AlterColumnOperation::SetNotNull => {
                        raw.push(RawAlterAction::SetNotNull { name });
                    }
                    sast::AlterColumnOperation::DropNotNull => {
                        raw.push(RawAlterAction::DropNotNull { name });
                    }
                    sast::AlterColumnOperation::SetDataType {
                        data_type, using, ..
                    } => {
                        let using = match using {
                            Some(u) => Some(u.clone()),
                            None => {
                                match super::super::ts_syntax::lock_cursor(ts).pop_alter_using() {
                                    Some(text) => Some(parse_alter_using_text(&text)?),
                                    None => None,
                                }
                            }
                        };
                        if is_serial_type(data_type) {
                            return Err(Error::Unsupported(
                                "retyping a column to a serial type is not supported".to_string(),
                            ));
                        }
                        let (new_ty, new_typmod) = alter_storage_ty(data_type)?;
                        raw.push(RawAlterAction::RetypeColumn {
                            name,
                            new_ty,
                            new_typmod,
                            using,
                        });
                    }
                    other => {
                        // `SET NOT NULL` / `DROP NOT NULL` are accepted as
                        // metadata-only no-ops (N13), like clients' DDL
                        // migration scripts expect.
                        let text = other.to_string().to_ascii_uppercase();
                        if !text.contains("NOT NULL") {
                            return unsupported(format!("ALTER COLUMN {other}"));
                        }
                    }
                }
            }
            sast::AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => {
                raw.push(RawAlterAction::RenameColumn {
                    old: norm_ident(old_column_name),
                    new: norm_ident(new_column_name),
                });
            }
            sast::AlterTableOperation::RenameTable { .. } => {
                // Handled by the caller (sole op) or rejected (mixed).
                return unsupported("RENAME TABLE");
            }
            other => {
                return unsupported(format!("{other}"));
            }
        }
    }
    Ok(raw)
}

/// Validate one CHECK expression against `schema` and build its
/// [`CheckDef`]: the expression must plan over the schema and be
/// boolean-typed. Unnamed constraints get PostgreSQL's default
/// name (`{table}_{col}_check` for a column check, `{table}_check`
/// for a table check), suffixed `_1`, `_2`, ÔÇª on collision; an
/// explicit name that is already taken is an error.
fn plan_check_def(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    table: &str,
    explicit_name: Option<String>,
    ast: &AstExpr,
    default_col: Option<&str>,
    taken: &[String],
) -> Result<CheckDef> {
    let planned = plan_check_expr(engine, schema, ast)?;
    super::super::constraints::require_bool_expr(&planned, "CHECK constraint expression")?;
    let mut columns: Vec<String> = Vec::new();
    for col in super::super::constraints::distinct_column_exprs(&planned) {
        if let Expr::Column { idx, .. } = col {
            if let Some(def) = schema.get(idx) {
                if !columns.contains(&def.name) {
                    columns.push(def.name.clone());
                }
            }
        }
    }
    let name = match explicit_name {
        Some(n) => {
            if taken.iter().any(|t| t == &n) {
                return Err(Error::DuplicateObject(format!(
                    "constraint {n:?} for relation {table:?} already exists"
                )));
            }
            n
        }
        None => {
            // PostgreSQL derives an unnamed CHECK's name from its single
            // referenced column (or the table when it references zero or
            // several columns), regardless of whether the CHECK was
            // written inline or as a table constraint.
            let base = match default_col.map(str::to_string).or_else(|| {
                if columns.len() == 1 {
                    Some(columns[0].clone())
                } else {
                    None
                }
            }) {
                Some(c) => format!("{table}_{c}_check"),
                None => format!("{table}_check"),
            };
            let mut candidate = base.clone();
            let mut n = 1;
            while taken.iter().any(|t| t == &candidate) {
                candidate = format!("{base}{n}");
                n += 1;
            }
            candidate
        }
    };
    Ok(CheckDef {
        name,
        expr_sql: ast.to_string(),
        columns,
    })
}

/// Sequentially resolve raw ALTER actions against the handle's
/// current schema (design §4.4/§4.7 invariants).
fn plan_alter_actions(
    engine: &crate::Engine,
    handle: &super::super::TableHandle,
    table: &str,
    if_table_exists: bool,
    raw_actions: Vec<RawAlterAction>,
) -> Result<AlterPlan> {
    let mut initial = handle.schema().to_vec();
    normalize_column_ids(&mut initial);
    let initial_cluster_idx: Option<usize> = match handle.cluster_by() {
        Some(name) => find_working(&initial, name),
        None => None,
    };
    let initial_designated = designated_col_id(&initial);
    // Stable ids of the PRIMARY KEY columns: ALTER must never drop,
    // rename or retype them (the `.primarykey` file and the WAL
    // CreateTable payload address key columns by id, and keyed
    // enforcement assumes the key still names live columns).
    let pk_ids: Vec<u32> = handle
        .primary_key()
        .iter()
        .filter_map(|name| initial.iter().find(|c| &c.name == name))
        .map(|c| c.id)
        .collect();
    let mut working = initial.clone();
    let mut cluster_id: Option<u32> = initial_cluster_idx.map(|i| initial[i].id);
    // Monotonic: a DROP then ADD of the same name in one statement
    // must never reuse the dropped id in the ops list.
    let mut next_id: u32 = initial.iter().map(|c| c.id).max().unwrap_or(0) + 1;
    let mut ops: Vec<AlterOp> = Vec::new();
    let mut actions: Vec<AlterAction> = Vec::new();
    let mut repair_only = false;
    // Working enforcement state (NOT NULL / CHECK / volatile
    // defaults), carried into the plan and published by the
    // executor; `validation` collects the additions that must be
    // checked against existing data before the ALTER applies.
    let mut enforcement = handle.enforcement();
    let initial_enforcement = enforcement.clone();
    let mut validation = EnforcementState::default();
    let dict = engine.symbol_snapshot();
    let now_ns = wall_now_ns();

    for raw in raw_actions {
        match raw {
            RawAlterAction::AddColumn {
                def,
                default_expr,
                generated_expr,
                if_not_exists,
                not_null,
                checks,
            } => {
                if find_working(&working, &def.name).is_some() {
                    if if_not_exists {
                        continue;
                    }
                    return Err(Error::DuplicateColumn(format!(
                        "column {:?} already exists",
                        def.name
                    )));
                }
                validate_name(&def.name)?;
                // A first TIMESTAMP would silently become the
                // designated column (design §4.7).
                if def.is_timestamp_column() && designated_col_id(&working).is_none() {
                    return Err(Error::DependentColumn(format!(
                        "cannot add TIMESTAMP column {:?} to table {table:?} with no designated timestamp column",
                        def.name
                    )));
                }
                let generated_sql = if let Some(gen_expr) = &generated_expr {
                    let mut planning_schema = working.clone();
                    let new_idx = planning_schema.len();
                    planning_schema.push(ColumnDef {
                        id: 0,
                        default: None,
                        ..def.clone()
                    });
                    let planned = plan_generated_expr(engine, &planning_schema, gen_expr)?;
                    if !default_result_pushable(planned.ty(), def.ty) {
                        return type_error(format!(
                            "GENERATED expression for column {:?} has result type {:?} which cannot be stored in a {} column",
                            def.name,
                            planned.ty(),
                            def.ty
                        ));
                    }
                    let generated_ids: Vec<u32> =
                        enforcement.generated.iter().map(|(gid, _)| *gid).collect();
                    for col in super::super::constraints::distinct_column_exprs(&planned) {
                        if let Expr::Column { idx: ref_idx, .. } = col {
                            if ref_idx == new_idx
                                || planning_schema
                                    .get(ref_idx)
                                    .is_some_and(|c| generated_ids.contains(&c.id))
                            {
                                return Err(Error::InvalidObjectDefinition(format!(
                                    "cannot use generated column {:?} in column generation expression",
                                    planning_schema
                                        .get(ref_idx)
                                        .map(|c| c.name.as_str())
                                        .unwrap_or(&def.name)
                                )));
                            }
                        }
                    }
                    Some(gen_expr.to_string())
                } else {
                    None
                };
                let (default, expr_default_sql) = if generated_sql.is_some() {
                    (None, None)
                } else {
                    match &default_expr {
                        Some(expr) => {
                            match classify_default(engine, def.ty, def.typmod, expr, &dict, now_ns)?
                            {
                                ClassifiedDefault::Const(d) => (d, None),
                                ClassifiedDefault::Expr(sql) => (None, Some(sql)),
                            }
                        }
                        None => (None, None),
                    }
                };
                let col_name = def.name.clone();
                let id = next_id;
                next_id += 1;
                // ADD COLUMN... NOT NULL without a usable default
                // would leave NULLs in existing rows (23502).
                if not_null
                    && default.is_none()
                    && expr_default_sql.is_none()
                    && generated_sql.is_none()
                    && handle.row_count_total() > 0
                {
                    return Err(Error::NotNull(format!(
                        "column \"{col_name}\" of relation \"{table}\" contains null values \
                         (ADD COLUMN ... NOT NULL requires a non-null DEFAULT on a non-empty table)"
                    )));
                }
                working.push(ColumnDef {
                    id,
                    default: default.clone(),
                    ..def
                });
                if not_null && !enforcement.not_null.contains(&id) {
                    enforcement.not_null.push(id);
                    validation.not_null.push(id);
                }
                if let Some(sql) = expr_default_sql.clone() {
                    enforcement.expr_defaults.retain(|(i, _)| *i != id);
                    enforcement.expr_defaults.push((id, sql));
                }
                if let Some(sql) = generated_sql.clone() {
                    enforcement.generated.retain(|(i, _)| *i != id);
                    enforcement.generated.push((id, sql));
                }
                for (check_name, check_expr) in &checks {
                    let mut taken: Vec<String> =
                        enforcement.checks.iter().map(|c| c.name.clone()).collect();
                    if handle.is_keyed() {
                        taken.push(format!("{table}_pkey"));
                    }
                    let defn = plan_check_def(
                        engine,
                        &working,
                        table,
                        check_name.clone(),
                        check_expr,
                        Some(&col_name),
                        &taken,
                    )?;
                    enforcement.checks.push(defn.clone());
                    validation.checks.push(defn);
                }
                let op = if let Some(expr) = generated_sql {
                    AlterOp::AddColumnGenerated { id, expr }
                } else if let Some(expr) = expr_default_sql {
                    // ship the leader-resolved instant literal
                    // for statement-constant temporal fills so
                    // follower replay materialises the same bytes
                    // (see `resolved_temporal_fill_literal`). The
                    // enforcement default registered above keeps the
                    // original expression for future inserts.
                    let expr = crate::schema_alter::resolved_temporal_fill_literal(
                        working.last().expect("column just pushed"),
                        &expr,
                        engine,
                        &dict,
                        now_ns,
                    )
                    .unwrap_or(expr);
                    AlterOp::AddColumnExprDefault { id, expr }
                } else {
                    AlterOp::AddColumn { id }
                };
                ops.push(op);
                actions.push(AlterAction::AddColumn {
                    column: col_name,
                    column_id: id,
                    ty: def.ty,
                    default,
                });
            }
            RawAlterAction::DropColumn {
                name,
                if_exists,
                cascade,
            } => {
                // `IF EXISTS` skips a missing column (PostgreSQL issues a
                // notice and succeeds); without it the error is kept. A
                // skipped action emits no op and leaves `working`
                // untouched, so later actions in the same ALTER resolve
                // against the correct schema (mirrors ADD... IF NOT EXISTS).
                let idx = if let Some(idx) = find_working(&working, &name) {
                    idx
                } else if if_exists {
                    continue;
                } else {
                    return Err(Error::UnknownColumn(format!(
                        "column {name:?} does not exist"
                    )));
                };
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                if designated_col_id(&working) == Some(id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop the designated timestamp column {col_name:?}"
                    )));
                }
                if cluster_id == Some(id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop the clustered column {col_name:?}"
                    )));
                }
                if pk_ids.contains(&id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop PRIMARY KEY column {col_name:?} (drop the table's PRIMARY KEY first — not supported; see USER-GUIDE)"
                    )));
                }
                // Dependency check (PostgreSQL 2BP01): a column used
                // by a CHECK or another column's GENERATED expression
                // cannot drop without CASCADE. CASCADE drops dependent
                // generated columns entirely (and recursively anything
                // depending on them), matching PostgreSQL.
                let mut drop_ids: Vec<u32> = vec![id];
                loop {
                    let mut changed = false;
                    for (gid, sql) in enforcement.generated.clone() {
                        if drop_ids.contains(&gid) {
                            continue;
                        }
                        if let Ok(ast) = parse_alter_using_text(&sql) {
                            if let Ok(planned) = validate_alter_using(engine, &working, &ast) {
                                for col in
                                    super::super::constraints::distinct_column_exprs(&planned)
                                {
                                    if let Expr::Column { idx, .. } = col {
                                        if working
                                            .get(idx)
                                            .is_some_and(|c| drop_ids.contains(&c.id))
                                        {
                                            drop_ids.push(gid);
                                            changed = true;
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if !changed {
                        break;
                    }
                }
                let dependent_generated: Vec<u32> =
                    drop_ids.iter().copied().filter(|gid| *gid != id).collect();
                let dropped_names: Vec<String> = drop_ids
                    .iter()
                    .filter_map(|did| {
                        working
                            .iter()
                            .find(|c| c.id == *did)
                            .map(|c| c.name.clone())
                    })
                    .collect();
                let dependent_checks: Vec<String> = enforcement
                    .checks
                    .iter()
                    .filter(|c| c.columns.iter().any(|x| dropped_names.contains(x)))
                    .map(|c| c.name.clone())
                    .collect();
                let dependent_uniques: Vec<String> = enforcement
                    .uniques
                    .iter()
                    .filter(|u| u.columns.iter().any(|x| dropped_names.contains(x)))
                    .map(|u| u.name.clone())
                    .collect();
                if (!dependent_checks.is_empty()
                    || !dependent_uniques.is_empty()
                    || !dependent_generated.is_empty())
                    && !cascade
                {
                    let what = if !dependent_checks.is_empty() {
                        format!("constraint {:?}", dependent_checks[0])
                    } else if !dependent_uniques.is_empty() {
                        format!("constraint {:?}", dependent_uniques[0])
                    } else {
                        "a GENERATED column expression".to_string()
                    };
                    return Err(Error::DependentColumn(format!(
                        "cannot drop column {col_name:?} because {what} depends on it \
                         (use DROP COLUMN ... CASCADE to drop the dependent constraint)"
                    )));
                }
                if cascade {
                    enforcement
                        .checks
                        .retain(|c| !dependent_checks.contains(&c.name));
                    enforcement
                        .uniques
                        .retain(|u| !dependent_uniques.contains(&u.name));
                    enforcement
                        .generated
                        .retain(|(gid, _)| !drop_ids.contains(gid));
                    enforcement.not_null.retain(|x| !drop_ids.contains(x));
                    enforcement
                        .expr_defaults
                        .retain(|(i, _)| !drop_ids.contains(i));
                    for gid in &drop_ids {
                        let Some(gcol) = working.iter().find(|c| c.id == *gid) else {
                            continue;
                        };
                        let gname = gcol.name.clone();
                        working.retain(|c| c.id != *gid);
                        ops.push(AlterOp::DropColumn { id: *gid });
                        actions.push(AlterAction::DropColumn {
                            column: gname,
                            column_id: *gid,
                        });
                    }
                } else {
                    enforcement.not_null.retain(|x| *x != id);
                    enforcement.expr_defaults.retain(|(i, _)| *i != id);
                    enforcement.generated.retain(|(gid, _)| *gid != id);
                    working.remove(idx);
                    ops.push(AlterOp::DropColumn { id });
                    actions.push(AlterAction::DropColumn {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::CopyColumn { src, dst } => {
                // Design §4.4: dst is a NEW column (fresh id, appended,
                // type copied from src, default None) — not an existing
                // column to overwrite.
                let src_idx = resolve_working(&working, &src)?;
                if find_working(&working, &dst).is_some() {
                    // Covers src == dst as well (dst is the src itself).
                    return Err(Error::DuplicateColumn(format!(
                        "column {:?} already exists",
                        dst
                    )));
                }
                validate_name(&dst)?;
                let (src_id, src_ty, src_name, src_typmod) = (
                    working[src_idx].id,
                    working[src_idx].ty,
                    working[src_idx].name.clone(),
                    working[src_idx].typmod,
                );
                let dst_id = next_id;
                next_id += 1;
                working.push(ColumnDef {
                    name: dst.clone(),
                    ty: src_ty,
                    id: dst_id,
                    default: None,
                    typmod: src_typmod,
                });
                ops.push(AlterOp::CopyColumn { dst_id, src_id });
                actions.push(AlterAction::CopyColumn {
                    src: src_name,
                    src_id,
                    dst,
                    dst_id,
                });
            }
            RawAlterAction::RenameColumn { old, new } => {
                // Design §4.4: metadata-only by column id; the new
                // name must validate and not collide (42701).
                let idx = resolve_working(&working, &old)?;
                validate_name(&new)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                if new == col_name {
                    continue; // rename to self: records nothing
                }
                if let Some(other) = find_working(&working, &new) {
                    if other != idx {
                        return Err(Error::DuplicateColumn(format!(
                            "column {:?} already exists",
                            new
                        )));
                    }
                }
                if pk_ids.contains(&id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot rename PRIMARY KEY column {col_name:?} (keyed ALTERs that move key columns are refused; see USER-GUIDE)"
                    )));
                }
                working[idx].name = new.clone();
                // Stored CHECK/generated expression text follows the
                // rename (volatile defaults cannot reference columns).
                for check in enforcement.checks.iter_mut() {
                    check.expr_sql = super::super::constraints::rename_ident_in_expr(
                        &check.expr_sql,
                        &col_name,
                        &new,
                    );
                    for c in check.columns.iter_mut() {
                        if *c == col_name {
                            *c = new.clone();
                        }
                    }
                }
                for (_, sql) in enforcement.generated.iter_mut() {
                    *sql = super::super::constraints::rename_ident_in_expr(sql, &col_name, &new);
                }
                for u in enforcement.uniques.iter_mut() {
                    for c in u.columns.iter_mut() {
                        if *c == col_name {
                            *c = new.clone();
                        }
                    }
                }
                actions.push(AlterAction::RenameColumn {
                    column: col_name,
                    column_id: id,
                    new_name: new,
                });
            }
            RawAlterAction::RetypeColumn {
                name,
                new_ty,
                new_typmod,
                using,
            } => {
                let idx = resolve_working(&working, &name)?;
                let (id, old_ty, old_typmod, col_name) = (
                    working[idx].id,
                    working[idx].ty,
                    working[idx].typmod,
                    working[idx].name.clone(),
                );
                if designated_col_id(&working) == Some(id) {
                    // Designated id is immutable (design §4.7):
                    // identity without USING is a noop; anything
                    // else (different type, or USING at all) is
                    // Unsupported.
                    if new_ty != ColumnType::Timestamp || using.is_some() {
                        return unsupported(format!(
                            "retyping the designated timestamp column {col_name:?}"
                        ));
                    }
                    continue;
                }
                if pk_ids.contains(&id) {
                    // Identity retype without USING is a noop (same
                    // shape as the clustered-column rule below);
                    // anything else would silently change key
                    // encoding/equality, so it is refused.
                    let identity = using.is_none()
                        && new_ty == old_ty
                        && (new_ty != ColumnType::Numeric || old_typmod == new_typmod);
                    if identity {
                        continue;
                    }
                    return Err(Error::DependentColumn(format!(
                        "cannot retype PRIMARY KEY column {col_name:?} (key columns keep their type on keyed tables; see USER-GUIDE)"
                    )));
                }
                if enforcement.generated.iter().any(|(gid, _)| *gid == id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot retype GENERATED column {col_name:?} (drop and re-add the column instead)"
                    )));
                }
                // PostgreSQL refuses to change the type of a column that
                // a GENERATED expression depends on (0A000): the stored
                // expression's result type would otherwise go stale.
                // Resolve each generated expression against the working
                // schema and test whether it reads this column id (F3).
                for (_, expr_sql) in &enforcement.generated {
                    if let Ok(ast) = parse_alter_using_text(expr_sql) {
                        if let Ok(planned) = plan_generated_expr(engine, &working, &ast) {
                            let reads_this =
                                super::super::constraints::distinct_column_exprs(&planned)
                                    .iter()
                                    .any(|c| {
                                        matches!(c, Expr::Column { idx, .. }
                                        if working.get(*idx).is_some_and(|d| d.id == id))
                                    });
                            if reads_this {
                                return unsupported(format!(
                                    "cannot alter type of a column used by a generated column: {col_name:?}"
                                ));
                            }
                        }
                    }
                }
                if cluster_id == Some(id) && new_ty != ColumnType::Symbol {
                    return Err(Error::DependentColumn(format!(
                        "cannot retype clustered column {col_name:?} away from SYMBOL"
                    )));
                }
                if cluster_id == Some(id)
                    && new_ty == ColumnType::Symbol
                    && matches!(
                        crate::types::decode_symbol_typmod(new_typmod),
                        crate::types::DeclaredSymbolType::Text
                            | crate::types::DeclaredSymbolType::Varchar(_)
                            | crate::types::DeclaredSymbolType::Bpchar(_)
                            | crate::types::DeclaredSymbolType::Json
                            | crate::types::DeclaredSymbolType::Jsonb
                            | crate::types::DeclaredSymbolType::Name
                    )
                {
                    return Err(Error::DependentColumn(format!(
                        "cannot retype clustered column {col_name:?} to TEXT/VARCHAR \
                         (issue #226): drop the clustering first"
                    )));
                }
                let using_sql = match &using {
                    Some(expr) => {
                        let planned = validate_alter_using(engine, &working, expr)?;
                        if !using_result_pushable(planned.ty(), new_ty) {
                            return type_error(format!(
                                "USING expression result type {:?} cannot be stored in column {col_name:?}",
                                planned.ty()
                            ));
                        }
                        Some(expr.to_string())
                    }
                    None => {
                        if old_ty == new_ty
                            && (new_ty != ColumnType::Numeric || old_typmod == new_typmod)
                        {
                            continue; // identity retype without USING: noop
                        }
                        if !implicit_retype_ok(old_ty, new_ty) {
                            return type_error(format!(
                                "cannot retype column {col_name:?} from {old_ty:?} to {new_ty:?} without USING"
                            ));
                        }
                        None
                    }
                };
                working[idx].ty = new_ty;
                // Only numeric columns carry a typmod
                // (`validate_schema` rejects it elsewhere); a retype
                // to numeric installs the new typmod (a typmod-only
                // change is a real retype, not a noop).
                working[idx].typmod = if new_ty == ColumnType::Numeric {
                    new_typmod
                } else {
                    NUMERIC_UNCONSTRAINED
                };
                if old_ty != new_ty || old_typmod != working[idx].typmod {
                    // Defaults are typed values and no cast rule is
                    // specified for them: a type (or typmod) change
                    // drops the column default (constant and
                    // expression alike).
                    working[idx].default = None;
                    enforcement.expr_defaults.retain(|(i, _)| *i != id);
                }
                ops.push(AlterOp::RetypeColumn {
                    id,
                    using_sql: using_sql.clone(),
                });
                actions.push(AlterAction::RetypeColumn {
                    column: col_name,
                    column_id: id,
                    from: old_ty,
                    to: new_ty,
                    using_sql,
                });
            }
            RawAlterAction::SetDefault { name, expr } => {
                let idx = resolve_working(&working, &name)?;
                let (id, ty, typmod, col_name) = (
                    working[idx].id,
                    working[idx].ty,
                    working[idx].typmod,
                    working[idx].name.clone(),
                );
                let (default, expr_default_sql) = match &expr {
                    Some(e) => match classify_default(engine, ty, typmod, e, &dict, now_ns)? {
                        ClassifiedDefault::Const(d) => (d, None),
                        ClassifiedDefault::Expr(sql) => (None, Some(sql)),
                    },
                    None => (None, None),
                };
                working[idx].default = default.clone();
                enforcement.expr_defaults.retain(|(i, _)| *i != id);
                if let Some(sql) = expr_default_sql {
                    enforcement.expr_defaults.push((id, sql));
                }
                // Schema-only change: no WAL op; rides in final_schema.
                actions.push(AlterAction::SetDefault {
                    column: col_name,
                    column_id: id,
                    default,
                });
            }
            RawAlterAction::DropDefault { name } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                working[idx].default = None;
                enforcement.expr_defaults.retain(|(i, _)| *i != id);
                actions.push(AlterAction::DropDefault {
                    column: col_name,
                    column_id: id,
                });
            }
            RawAlterAction::SetNotNull { name } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                if !enforcement.not_null.contains(&id) {
                    enforcement.not_null.push(id);
                    // Existing data must be validated before apply
                    // (executor scans; 23502 on any NULL).
                    validation.not_null.push(id);
                }
                actions.push(AlterAction::SetNotNull {
                    column: col_name,
                    column_id: id,
                });
            }
            RawAlterAction::DropNotNull { name } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                enforcement.not_null.retain(|x| *x != id);
                actions.push(AlterAction::DropNotNull {
                    column: col_name,
                    column_id: id,
                });
            }
            RawAlterAction::AddCheck { name, expr } => {
                let mut taken: Vec<String> =
                    enforcement.checks.iter().map(|c| c.name.clone()).collect();
                taken.extend(enforcement.uniques.iter().map(|u| u.name.clone()));
                if handle.is_keyed() {
                    taken.push(
                        enforcement
                            .pk_name
                            .clone()
                            .unwrap_or_else(|| format!("{table}_pkey")),
                    );
                }
                let defn = plan_check_def(engine, &working, table, name, &expr, None, &taken)?;
                let constraint_name = defn.name.clone();
                enforcement.checks.push(defn.clone());
                validation.checks.push(defn);
                actions.push(AlterAction::AddConstraint {
                    name: constraint_name,
                });
            }
            RawAlterAction::DropConstraint {
                name,
                if_exists,
                cascade: _,
            } => {
                if let Some(pos) = enforcement.checks.iter().position(|c| c.name == name) {
                    enforcement.checks.remove(pos);
                    actions.push(AlterAction::DropConstraint { name });
                } else if let Some(pos) = enforcement.uniques.iter().position(|u| u.name == name) {
                    // Dropping a UNIQUE constraint drops its backing
                    // unique index at publish time (see
                    // `publish_enforcement` reconciliation).
                    enforcement.uniques.remove(pos);
                    actions.push(AlterAction::DropConstraint { name });
                } else if handle.is_keyed()
                    && (name == format!("{table}_pkey")
                        || enforcement.pk_name.as_deref() == Some(name.as_str()))
                {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop PRIMARY KEY constraint {name:?} (keyed-table DROP CONSTRAINT is not supported; see USER-GUIDE)"
                    )));
                } else if if_exists {
                    continue;
                } else {
                    return Err(Error::UndefinedObject(format!(
                        "constraint {name:?} of relation {table:?} does not exist"
                    )));
                }
            }
            RawAlterAction::SetClustered { name, on } => {
                let idx = resolve_working(&working, &name)?;
                let (id, ty, col_name) =
                    (working[idx].id, working[idx].ty, working[idx].name.clone());
                if on {
                    if working[idx].is_text_var_column() {
                        return Err(Error::Unsupported(format!(
                            "SET CLUSTERED requires an interned SYMBOL column, \
                             {col_name:?} is TEXT/VARCHAR (issue #226)"
                        )));
                    }
                    if ty != ColumnType::Symbol {
                        return Err(Error::InvalidName(format!(
                            "SET CLUSTERED requires a symbol column, {col_name:?} is {ty:?}"
                        )));
                    }
                    cluster_id = Some(id);
                    ops.push(AlterOp::SetClustered { col_id: Some(id) });
                    actions.push(AlterAction::SetClustered {
                        column: col_name,
                        column_id: id,
                    });
                } else {
                    if cluster_id != Some(id) {
                        return unsupported(format!(
                            "DROP CLUSTERED: column {col_name:?} is not the clustered column"
                        ));
                    }
                    cluster_id = None;
                    ops.push(AlterOp::SetClustered { col_id: None });
                    actions.push(AlterAction::ClearClustered {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::SetSorted { name, on } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                // SORTED only ever applies to the designated
                // timestamp column; the data scan deferred to B5
                // (design §4.5) never gets a chance to run on
                // anything else (design §4.7).
                if designated_col_id(&working) != Some(id) {
                    return unsupported(format!(
                        "SET SORTED is only supported on the designated timestamp column, not {col_name:?}"
                    ));
                }
                if on {
                    ops.push(AlterOp::SetSortedCol { id });
                    actions.push(AlterAction::SetSorted {
                        column: col_name,
                        column_id: id,
                    });
                } else {
                    ops.push(AlterOp::ClearSortedCol { id });
                    actions.push(AlterAction::ClearSorted {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::SetGrouped { name, on } => {
                let idx = resolve_working(&working, &name)?;
                let (id, ty, col_name) =
                    (working[idx].id, working[idx].ty, working[idx].name.clone());
                if working[idx].is_text_var_column() {
                    return Err(Error::Unsupported(format!(
                        "{} GROUPED requires an interned SYMBOL column, \
                         {col_name:?} is TEXT/VARCHAR (issue #226)",
                        if on { "SET" } else { "DROP" }
                    )));
                }
                if ty != ColumnType::Symbol {
                    return Err(Error::InvalidName(format!(
                        "{} GROUPED requires a symbol column, {col_name:?} is {ty:?}",
                        if on { "SET" } else { "DROP" }
                    )));
                }
                if on {
                    ops.push(AlterOp::SetGrouped { id });
                    actions.push(AlterAction::SetGrouped {
                        column: col_name,
                        column_id: id,
                    });
                } else {
                    ops.push(AlterOp::ClearGrouped { id });
                    actions.push(AlterAction::ClearGrouped {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::ReorderColumns { names } => {
                if names.len() != working.len() {
                    return Err(Error::InvalidName(format!(
                        "REORDER COLUMNS must list every column exactly once ({} given, {} columns)",
                        names.len(),
                        working.len()
                    )));
                }
                let mut order: Vec<usize> = Vec::with_capacity(names.len());
                for n in &names {
                    let Some(idx) = find_working(&working, n) else {
                        return Err(Error::InvalidName(format!(
                            "REORDER COLUMNS: unknown column {n:?}"
                        )));
                    };
                    if order.contains(&idx) {
                        return Err(Error::InvalidName(format!(
                            "REORDER COLUMNS: duplicate column {n:?}"
                        )));
                    }
                    order.push(idx);
                }
                // The designated column must keep its position
                // (design §4.7); other columns move freely.
                if let Some(old_pos) = working.iter().position(|c| c.is_timestamp_column()) {
                    let new_pos = order
                        .iter()
                        .position(|&i| i == old_pos)
                        .unwrap_or(usize::MAX);
                    if new_pos != old_pos {
                        return Err(Error::InvalidName(
                            "REORDER COLUMNS must not move the designated timestamp column"
                                .to_string(),
                        ));
                    }
                }
                let old = std::mem::take(&mut working);
                working = order.iter().map(|&i| old[i].clone()).collect();
                let cols: Vec<String> = working.iter().map(|c| c.name.clone()).collect();
                actions.push(AlterAction::ReorderColumns { columns: cols });
            }
            RawAlterAction::RepairPartitions => {
                repair_only = true;
                actions.push(AlterAction::RepairPartitions);
            }
        }
    }

    // A DROP COLUMN... CASCADE that removes every column would leave a
    // zero-column table. The columnar partitioned storage requires at
    // least one column, so refuse cleanly at plan time (0A000) instead
    // of letting `validate_schema` fail late with XX000 "empty schema"
    // and risking a torn catalog (F4). No op has been applied at this
    // point, so the existing table and its data stay intact.
    if working.is_empty() {
        return unsupported(
            "cannot drop all columns of a table: zero-column tables are unsupported",
        );
    }
    validate_schema(&working)?;
    // Final designated sanity (defensive; the per-action checks
    // should already guarantee it).
    if designated_col_id(&working) != initial_designated {
        return Err(Error::DependentColumn(
            "ALTER would change the designated timestamp column".to_string(),
        ));
    }
    let final_cluster_idx: Option<u32> = match cluster_id {
        Some(id) => {
            let pos = working.iter().position(|c| c.id == id).ok_or_else(|| {
                Error::DependentColumn("ALTER would drop the clustered column".to_string())
            })?;
            if working[pos].ty != ColumnType::Symbol {
                return Err(Error::DependentColumn(format!(
                    "clustered column {:?} is no longer a symbol column",
                    working[pos].name
                )));
            }
            Some(pos as u32)
        }
        None => None,
    };
    let cluster_unchanged = final_cluster_idx.map(|i| i as usize) == initial_cluster_idx;
    let enforcement_unchanged = enforcement == initial_enforcement;
    let noop = ops.is_empty()
        && working == initial
        && cluster_unchanged
        && enforcement_unchanged
        && !repair_only;
    Ok(AlterPlan {
        table: table.to_string(),
        table_id: handle.table_id(),
        expected_version: handle.schema_version(),
        final_schema: working,
        final_cluster_by: final_cluster_idx,
        ops,
        actions,
        if_table_exists,
        noop,
        repair_only,
        enforcement,
        validation,
    })
}

/// Re-parse a USING expression text stripped by the pre-parser
/// (design §4.4) via a synthetic `SELECT <expr>` projection.
pub(crate) fn parse_alter_using_text(text: &str) -> Result<AstExpr> {
    let sql = format!("SELECT {text}");
    let stmts = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, &sql)
        .map_err(|e| Error::Parse(e.to_string()))?;
    let bad = || {
        Error::Parse(format!(
            "USING expression {text:?} is not a single expression"
        ))
    };
    match stmts.into_iter().next() {
        Some(sast::Statement::Query(q)) => match &*q.body {
            sast::SetExpr::Select(sel) => match sel.projection.as_slice() {
                [sast::SelectItem::UnnamedExpr(e)] => Ok(e.clone()),
                _ => Err(bad()),
            },
            _ => Err(bad()),
        },
        _ => Err(bad()),
    }
}

/// Evaluate a constant `DEFAULT` expression (design §4.4) into a
/// typed [`ColumnDefault`]. The cast rules are INSERT's exactly:
/// the evaluated value round-trips through
/// [`super::exec::push_typed`] and the stored default is read back
/// out of the typed column, so `ALTER... SET DEFAULT` and INSERT
/// can never disagree. `NULL` evaluates to no default.
pub(super) fn eval_alter_default(
    engine: &crate::Engine,
    ty: ColumnType,
    typmod: i32,
    expr_ast: &AstExpr,
    dict: &super::super::SymSnapshot,
    now_ns: i64,
) -> Result<Option<ColumnDefault>> {
    let ctx = PlanCtx::default();
    let planned = plan_value_expr(engine, expr_ast, &ctx)?;
    reject_nonconstant_expr(&planned, false, "DEFAULT")?;
    let value = match super::super::exec::const_value(&planned, dict, now_ns) {
        Some(v) => v,
        None => {
            // Surface the evaluation error (division by zero, overflow…)
            // instead of silently dropping the default.
            let _ = super::super::expr::eval_group_expr(&planned, &[], &[], &[], dict, now_ns)?;
            return Ok(None);
        }
    };
    if value == Value::Null {
        return Ok(None);
    }
    let template = ColumnDef {
        name: String::new(),
        ty,
        id: 0,
        default: None,
        typmod,
    };
    let mut col = super::super::exec::empty_column_for_def(&template);
    // tag by the planned type (a TIMESTAMPTZ default may travel
    // as `Value::Timestamp` instant ns).
    let raw = super::super::exec::RawScalar::from_value_typed(&value, planned.ty());
    super::super::exec::push_typed(&mut col, &template, &raw)?;
    // Note: `DEFAULT ''` on a symbol column stores `Symbol("")`,
    // which the v2 wire codec encodes as "no default" (empty) —
    // B1 behaviour, accepted there.
    Ok(match col {
        ColumnData::Bool(v) => crate::types::bool_from_stored(v[0]).map(ColumnDefault::Bool),
        ColumnData::Short(v) => Some(ColumnDefault::Short(v[0])),
        ColumnData::Int(v) => Some(ColumnDefault::Int(v[0])),
        ColumnData::Long(v) => Some(ColumnDefault::Long(v[0])),
        ColumnData::Real(v) => Some(ColumnDefault::Real(v[0])),
        ColumnData::Float(v) => Some(ColumnDefault::Float(v[0])),
        ColumnData::SymbolStr(v) => v[0].as_ref().map(|s| ColumnDefault::Symbol(s.clone())),
        ColumnData::Timestamp(v) => Some(ColumnDefault::Timestamp(v[0])),
        ColumnData::Symbol(_) => None,
        ColumnData::Numeric8(v) => Some(ColumnDefault::Numeric(Decimal::from_coeff8(
            v[0],
            i32::from(numeric_scale(typmod)),
        ))),
        ColumnData::Numeric16(v) => Some(ColumnDefault::Numeric(Decimal::from_coeff16(
            v[0],
            i32::from(numeric_scale(typmod)),
        ))),
        ColumnData::NumericVar(v) => v[0].as_ref().cloned().map(ColumnDefault::Numeric),
        ColumnData::Uuid(v) => (!v[0].is_null()).then_some(ColumnDefault::Uuid(v[0])),
    })
}

/// Plan and validate a USING expression carried as text in an
/// [`AlterOp::RetypeColumn`] (design §4.4/§5.2): parse the text and
/// validate it against `schema`, so apply on every node plans the
/// identical expression the leader validated.
pub(crate) fn plan_alter_using_sql(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    text: &str,
) -> Result<Expr> {
    let ast = parse_alter_using_text(text)?;
    validate_alter_using(engine, schema, &ast)
}

/// Plan and validate a USING expression against the working schema
/// (columns allowed; aggregates/windows/subqueries/volatiles not).
pub(crate) fn validate_alter_using(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
) -> Result<Expr> {
    validate_alter_expr_mode(engine, schema, ast, false, "USING")
}

/// Plan a CHECK expression: columns and volatile functions (`now()`,
/// `random()`) are allowed; aggregates, windows and subqueries are
/// rejected with PostgreSQL's `42803`/`0A000`.
pub(crate) fn plan_check_expr(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
) -> Result<Expr> {
    validate_alter_expr_mode(engine, schema, ast, true, "CHECK")
}

/// Plan a GENERATED ALWAYS AS (...) STORED expression: columns are
/// allowed, volatile functions are rejected with PostgreSQL `42P17`
/// (`invalid_object_definition`, "generation expression is not
/// immutable").
pub(crate) fn plan_generated_expr(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
) -> Result<Expr> {
    let planned = validate_alter_expr_mode(engine, schema, ast, true, "GENERATED")?;
    if planned_has_volatile(&planned) {
        return Err(Error::InvalidObjectDefinition(
            "generation expression is not immutable: volatile functions are not allowed in GENERATED expressions"
                .to_string(),
        ));
    }
    Ok(planned)
}

fn validate_alter_expr_mode(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
    allow_volatile: bool,
    context: &str,
) -> Result<Expr> {
    let combined = columns_from_schema(schema, "", None);
    let mut aggregates = Vec::new();
    let mut windows = Vec::new();
    let aliases: HashMap<String, Expr> = HashMap::new();
    let ctx = PlanCtx::default();
    // CHECK and GENERATED expressions must let aggregate/window calls
    // through a literal-count walk so they are rejected with
    // PostgreSQL's 42803 (grouping_error) rather than a generic
    // "aggregate function is not allowed here" type error; USING
    // keeps the strict planner rejection.
    let allow_agg_window = context != "USING";
    let mut planner = ExprPlanner {
        depth: 0,
        columns: &combined,
        engine,
        ctx: &ctx,
        aliases: &aliases,
        alias_mode: false,
        aggregates: &mut aggregates,
        windows: &mut windows,
        allow_window: allow_agg_window,
        in_agg_arg: false,
        named_windows: &[],
    };
    let planned = planner.plan(ast, allow_agg_window)?;
    reject_nonconstant_expr_opts(&planned, true, allow_volatile, context)?;
    Ok(planned)
}
