//! Table constraint enforcement: NOT NULL, CHECK, volatile DEFAULT
//! expressions and GENERATED ALWAYS AS (…) STORED columns.
//!
//! The enforcement state lives in
//! [`super::catalog_meta::EnforcementState`] on the table handle,
//! persists in `<root>/<table>.constraints`, and replicates as WAL
//! kind 37 (`SetTableConstraints`). Enforcement happens at the
//! statement seams (materialised insert partitions, the COPY
//! early-validation block, and UPDATE post-rows): a table with an
//! empty state pays one empty check and keeps the exact pre-existing
//! fast paths. CHECK/generated/default expressions are compiled
//! once per statement ([`compile_enforcement`]) and evaluated over
//! the batch. FOREIGN KEY is not enforced: DDL naming it is refused
//! with `0A000` at plan time rather than silently accepted.

use std::path::{Path, PathBuf};

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::types::{
    ColumnData, ColumnDef, ColumnDefault, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL,
    REAL_NULL_BITS, SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
};

use super::catalog::TableHandle;
use super::catalog_meta::{CheckDef, EnforcementState};
use super::expr::{eval_group_expr, Expr};
use super::value::{SqlType, Value};

/// Path of a table's constraint sidecar (`<root>/<table>.constraints`).
pub(crate) fn constraints_path(root: &Path, table: &str) -> PathBuf {
    root.join(format!(
        "{}.constraints",
        crate::types::column_file_name(table)
    ))
}

/// Persist `state` for `table` (atomic temp-file + rename + fsync,
/// like `.primarykey`). An empty state removes the file.
pub(crate) fn write_constraints_file(
    root: &Path,
    table: &str,
    state: &EnforcementState,
) -> Result<()> {
    let path = constraints_path(root, table);
    if state.is_empty() {
        let _ = std::fs::remove_file(&path);
        crate::partition::sync_dir_best_effort(root);
        return Ok(());
    }
    use std::io::Write as _;
    let mut tmp_os = path.as_os_str().to_owned();
    tmp_os.push(".tmp");
    let tmp = PathBuf::from(tmp_os);
    {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(state.to_text().as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &path)?;
    crate::partition::sync_dir_best_effort(root);
    Ok(())
}

/// Read the persisted enforcement state for `table`, if a readable
/// sidecar exists. A malformed file degrades to the empty state
/// (discovery must not brick on it, like `.primarykey`).
pub(crate) fn read_constraints_file(root: &Path, table: &str) -> Option<EnforcementState> {
    let text = std::fs::read_to_string(constraints_path(root, table)).ok()?;
    Some(EnforcementState::from_text(&text))
}

/// Rename a table's constraint sidecar alongside the table (best
/// effort, like `rename_primary_key_file`).
pub(crate) fn rename_constraints_file(root: &Path, old: &str, new: &str) -> std::io::Result<()> {
    let old_path = constraints_path(root, old);
    let new_path = constraints_path(root, new);
    if old_path.exists() && !new_path.exists() {
        std::fs::rename(old_path, new_path)?;
        crate::partition::sync_dir_best_effort(root);
    }
    Ok(())
}

/// Remove a table's constraint sidecar (DROP TABLE / rename-away).
pub(crate) fn remove_constraints_file(root: &Path, table: &str) {
    let _ = std::fs::remove_file(constraints_path(root, table));
    let _ = std::fs::remove_file(root.join(format!(
        "{}.constraints.tmp",
        crate::types::column_file_name(table)
    )));
    crate::partition::sync_dir_best_effort(root);
}

/// Publish `state` on the live handle and (on disk engines) its
/// sidecar file. Used by standalone CREATE/ALTER execution and by
/// WAL apply of kind 37 on every node.
pub(crate) fn publish_enforcement(
    engine: &crate::Engine,
    table: &str,
    state: EnforcementState,
) -> Result<()> {
    let handle = engine.lookup_table(table)?;
    let name = handle.name().to_string();
    // UNIQUE constraints removed from the state (ALTER ... DROP
    // CONSTRAINT, or DROP COLUMN ... CASCADE) lose their backing
    // secondary unique index. Removal is by name+table only, so a
    // user-created index that merely shares a dropped constraint's
    // name on another table is never touched.
    let dropped_uniques: Vec<String> = handle
        .enforcement()
        .uniques
        .iter()
        .filter(|u| !state.uniques.iter().any(|n| n.name == u.name))
        .map(|u| u.name.clone())
        .collect();
    if let Some(root) = engine.root() {
        write_constraints_file(root, &name, &state)?;
    }
    handle.set_enforcement_state(state);
    for uname in dropped_uniques {
        let owned = engine
            .indexes_for_table(&name)
            .iter()
            .any(|i| i.def.unique && i.def.name.eq_ignore_ascii_case(&uname));
        if owned {
            engine.remove_index(&uname);
        }
    }
    Ok(())
}

/// Distinct `Expr::Column` nodes of a planned expression, in
/// first-appearance order (the `eval_group_expr` key shape).
pub(crate) fn distinct_column_exprs(expr: &Expr) -> Vec<Expr> {
    let mut out: Vec<Expr> = Vec::new();
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Column { .. } => {
                if !out.contains(e) {
                    out.push(e.clone());
                }
            }
            Expr::Literal(_)
            | Expr::Default
            | Expr::Aggregate { .. }
            | Expr::Window { .. }
            | Expr::ScalarSubquery { .. }
            | Expr::Exists { .. } => {}
            Expr::Function { args, .. } => stack.extend(args.iter()),
            Expr::InSubquery { expr, .. } | Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
            Expr::Unary { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Extract { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                stack.extend(list.iter());
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (cond, val) in whens {
                    stack.push(cond);
                    stack.push(val);
                }
                if let Some(els) = else_result {
                    stack.push(els);
                }
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    out
}

/// Plan a stored volatile DEFAULT expression text (no column
/// references allowed: PostgreSQL defaults cannot reference other
/// columns).
pub(crate) fn plan_default_expr(engine: &crate::Engine, expr_sql: &str) -> Result<Expr> {
    let ast = super::plan::parse_alter_using_text(expr_sql)?;
    let planned =
        super::plan::plan_expr_over_columns(engine, &super::plan::PlanCtx::default(), &[], &ast)?;
    if !distinct_column_exprs(&planned).is_empty() {
        return Err(Error::TypeError(
            "DEFAULT expressions may not reference columns".to_string(),
        ));
    }
    Ok(planned)
}

/// One statement's compiled view of a table's enforcement state:
/// expressions planned once, then evaluated per batch/row.
pub(crate) struct CompiledEnforcement {
    /// `(definition, planned expression, distinct column nodes)`.
    pub checks: Vec<(CheckDef, Expr, Vec<Expr>)>,
    /// Per-schema-index volatile default expressions.
    pub expr_defaults: Vec<Option<Expr>>,
    /// Per-schema-index generated expressions with their distinct
    /// column nodes.
    pub generated: Vec<Option<(Expr, Vec<Expr>)>>,
}

/// Compile every expression in `state` against `schema` (once per
/// statement). Tables without expressions compile to empty vecs.
pub(crate) fn compile_enforcement(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    state: &EnforcementState,
) -> Result<CompiledEnforcement> {
    let mut checks = Vec::with_capacity(state.checks.len());
    for def in &state.checks {
        let ast = super::plan::parse_alter_using_text(&def.expr_sql)?;
        let planned = super::plan::plan_check_expr(engine, schema, &ast)?;
        let cols = distinct_column_exprs(&planned);
        checks.push((def.clone(), planned, cols));
    }
    let mut expr_defaults: Vec<Option<Expr>> = vec![None; schema.len()];
    for (id, expr_sql) in &state.expr_defaults {
        if let Some(idx) = schema.iter().position(|c| c.id == *id) {
            expr_defaults[idx] = Some(plan_default_expr(engine, expr_sql)?);
        }
    }
    let mut generated: Vec<Option<(Expr, Vec<Expr>)>> = vec![None; schema.len()];
    for (id, expr_sql) in &state.generated {
        if let Some(idx) = schema.iter().position(|c| c.id == *id) {
            let ast = super::plan::parse_alter_using_text(expr_sql)?;
            let planned = super::plan::plan_generated_expr(engine, schema, &ast)?;
            let cols = distinct_column_exprs(&planned);
            generated[idx] = Some((planned, cols));
        }
    }
    Ok(CompiledEnforcement {
        checks,
        expr_defaults,
        generated,
    })
}

/// Schema indexes that are effectively NOT NULL for `handle`:
/// declared ids, PRIMARY KEY columns, and serial columns.
pub(crate) fn effective_not_null_indexes(
    schema: &[ColumnDef],
    handle: &TableHandle,
    state: &EnforcementState,
) -> Vec<usize> {
    let mut out: Vec<usize> = Vec::new();
    let pk = handle.primary_key_indexes();
    for (idx, def) in schema.iter().enumerate() {
        let serial = matches!(def.default, Some(ColumnDefault::NextVal(_)));
        if state.not_null.contains(&def.id) || serial || pk.contains(&idx) {
            out.push(idx);
        }
    }
    out
}

fn not_null_error(table: &str, column: &str) -> Error {
    Error::NotNull(format!(
        "null value in column \"{column}\" of relation \"{table}\" violates not-null constraint"
    ))
}

fn check_error(table: &str, name: &str) -> Error {
    Error::CheckViolation(format!(
        "new row for relation \"{table}\" violates check constraint \"{name}\""
    ))
}

/// Evaluate one compiled CHECK over one row of `Value`s. TRUE and
/// NULL pass (PostgreSQL semantics); FALSE violates.
pub(crate) fn eval_check_row(
    planned: &Expr,
    group_cols: &[Expr],
    row: &[Value],
    table: &str,
    name: &str,
    dict: &super::SymSnapshot,
    now_ns: i64,
) -> Result<()> {
    let key_values: Vec<Value> = group_cols
        .iter()
        .map(|c| match c {
            Expr::Column { idx, .. } => row.get(*idx).cloned().unwrap_or(Value::Null),
            _ => Value::Null,
        })
        .collect();
    let verdict = eval_group_expr(planned, group_cols, &key_values, &[], dict, now_ns)?;
    match verdict {
        Value::Bool(true) | Value::Null => Ok(()),
        Value::Bool(false) => Err(check_error(table, name)),
        other => Err(Error::TypeError(format!(
            "CHECK constraint \"{name}\" on relation \"{table}\" evaluated to {other:?}, PostgreSQL requires a boolean result"
        ))),
    }
}

/// Whether a materialised column vector holds any NULL sentinel.
fn column_has_null(col: &ColumnData) -> bool {
    match col {
        ColumnData::Bool(_) => false,
        ColumnData::Short(v) => v.contains(&SHORT_NULL),
        ColumnData::Int(v) => v.contains(&INT_NULL),
        ColumnData::Long(v) => v.contains(&LONG_NULL),
        ColumnData::Real(v) => v.iter().any(|f| f.to_bits() == REAL_NULL_BITS),
        ColumnData::Float(v) => v.iter().any(|f| f.is_nan()),
        ColumnData::Symbol(v) => v.contains(&SYMBOL_NULL),
        ColumnData::SymbolStr(v) => v.iter().any(|x| x.is_none()),
        ColumnData::Timestamp(v) => v.contains(&TIMESTAMP_NULL),
        ColumnData::Numeric8(v) => v.contains(&NUMERIC8_NULL),
        ColumnData::Numeric16(v) => v.contains(&NUMERIC16_NULL),
        ColumnData::NumericVar(v) => v.iter().any(|x| x.is_none()),
        ColumnData::Uuid(v) => v.iter().any(|u| u.is_null()),
    }
}

/// Validate materialised insert partitions (`(date, columns)` in
/// schema order) against the handle's enforcement state. NOT NULL
/// scans the typed vectors directly (no per-row allocation); CHECK
/// materialises rows only on tables that declare one. Generated
/// columns must already be computed by the builder.
pub(crate) fn validate_partitions(
    engine: &crate::Engine,
    handle: &TableHandle,
    partitions: &[(crate::types::Date, Vec<ColumnData>)],
    dict: &super::SymSnapshot,
    now_ns: i64,
) -> Result<()> {
    let state = handle.enforcement();
    if state.is_empty() {
        return Ok(());
    }
    let schema = handle.schema();
    for &idx in &effective_not_null_indexes(schema, handle, &state) {
        for (_, columns) in partitions {
            if let Some(col) = columns.get(idx) {
                if column_has_null(col) {
                    return Err(not_null_error(handle.name(), &schema[idx].name));
                }
            }
        }
    }
    if !state.checks.is_empty() {
        let compiled = compile_enforcement(engine, schema, &state)?;
        // Materialise through the CALLER's snapshot (`dict`), the
        // same one CHECK evaluation below uses: on a replicated
        // explicit-tx path that is the block's merged snapshot, so
        // any `Symbol(ids)` cells resolve in the id space they were
        // built in — a fresh live snapshot would alias detached
        // arena ids to unrelated live symbols.
        // Insert partitions normally carry `SymbolStr` (immune),
        // but the two must never disagree when they do not.
        for (_, columns) in partitions {
            let rows = super::keyed::column_data_rows(schema, columns, dict)?;
            for (def, planned, cols) in &compiled.checks {
                for row in &rows {
                    eval_check_row(planned, cols, row, handle.name(), &def.name, dict, now_ns)?;
                }
            }
        }
    }
    Ok(())
}

fn wall_now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Validate EXISTING table data against an ALTER's newly added
/// constraints (SET NOT NULL / ADD CHECK / ADD COLUMN CHECK / NOT
/// NULL), using the post-ALTER schema and the values the fill step
/// will produce for newly added columns (constant defaults,
/// expression defaults, GENERATED expressions, COPY COLUMN). This
/// makes `ADD COLUMN c DEFAULT 5 CHECK (c > 0)` validate the new
/// column instead of failing to resolve it against the pre-ALTER
/// schema.
pub(crate) fn validate_existing_alter(
    engine: &crate::Engine,
    handle: &TableHandle,
    plan: &super::plan::AlterPlan,
) -> Result<()> {
    let subset = &plan.validation;
    if subset.is_empty() {
        return Ok(());
    }
    let old_schema = handle.schema().to_vec();
    let final_schema = &plan.final_schema;
    let col_names: Vec<String> = old_schema.iter().map(|c| c.name.clone()).collect();
    let rows = super::keyed::scan_rows(engine, handle.name(), &col_names)?;
    if rows.is_empty() {
        return Ok(());
    }
    let compiled = compile_enforcement(engine, final_schema, subset)?;
    let dict = engine.symbol_snapshot();
    let now_ns = wall_now_ns();
    // Per new-column fill information from the op list.
    let mut expr_defaults: std::collections::HashMap<u32, Expr> = std::collections::HashMap::new();
    let mut generated: std::collections::HashMap<u32, Expr> = std::collections::HashMap::new();
    let mut copy_src: std::collections::HashMap<u32, u32> = std::collections::HashMap::new();
    for op in &plan.ops {
        match op {
            crate::repl::record::AlterOp::AddColumnExprDefault { id, expr } => {
                expr_defaults.insert(*id, plan_default_expr(engine, expr)?);
            }
            crate::repl::record::AlterOp::AddColumnGenerated { id, expr } => {
                let ast = super::plan::parse_alter_using_text(expr)?;
                generated.insert(
                    *id,
                    super::plan::plan_generated_expr(engine, final_schema, &ast)?,
                );
            }
            crate::repl::record::AlterOp::CopyColumn { dst_id, src_id } => {
                copy_src.insert(*dst_id, *src_id);
            }
            _ => {}
        }
    }
    let mut synthetic_rows: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
    for old_row in &rows {
        let mut row: Vec<Value> = Vec::with_capacity(final_schema.len());
        for (fidx, fdef) in final_schema.iter().enumerate() {
            let val = if let Some(oidx) = old_schema.iter().position(|c| c.id == fdef.id) {
                old_row.get(oidx).cloned().unwrap_or(Value::Null)
            } else if let Some(src_id) = copy_src.get(&fdef.id) {
                old_schema
                    .iter()
                    .position(|c| c.id == *src_id)
                    .and_then(|oidx| old_row.get(oidx).cloned())
                    .unwrap_or(Value::Null)
            } else if let Some(planned) = expr_defaults.get(&fdef.id) {
                eval_group_expr(planned, &[], &[], &[], &dict, now_ns)?
            } else if let Some(planned) = generated.get(&fdef.id) {
                let cols = distinct_column_exprs(planned);
                let key_values: Vec<Value> = cols
                    .iter()
                    .map(|c| match c {
                        Expr::Column { idx, .. } => row.get(*idx).cloned().unwrap_or(Value::Null),
                        _ => Value::Null,
                    })
                    .collect();
                eval_group_expr(planned, &cols, &key_values, &[], &dict, now_ns)?
            } else {
                default_to_value(&fdef.default)
            };
            row.push(val);
            let _ = fidx;
        }
        synthetic_rows.push(row);
    }
    for id in &subset.not_null {
        if let Some(idx) = final_schema.iter().position(|c| c.id == *id) {
            if synthetic_rows
                .iter()
                .any(|r| matches!(r.get(idx), Some(Value::Null) | None))
            {
                return Err(not_null_error(handle.name(), &final_schema[idx].name));
            }
        }
    }
    for (def, planned, cols) in &compiled.checks {
        for row in &synthetic_rows {
            eval_check_row(planned, cols, row, handle.name(), &def.name, &dict, now_ns)?;
        }
    }
    Ok(())
}

fn default_to_value(default: &Option<ColumnDefault>) -> Value {
    match default {
        None => Value::Null,
        Some(ColumnDefault::Bool(b)) => Value::Bool(*b),
        Some(ColumnDefault::Short(v)) => Value::Long(i64::from(*v)),
        Some(ColumnDefault::Int(v)) => Value::Long(i64::from(*v)),
        Some(ColumnDefault::Long(v)) => Value::Long(*v),
        Some(ColumnDefault::Real(f)) => Value::Float(f64::from(*f)),
        Some(ColumnDefault::Float(f)) => Value::Float(*f),
        Some(ColumnDefault::Symbol(s)) => Value::Text(s.clone()),
        Some(ColumnDefault::Timestamp(v)) => Value::Timestamp(*v),
        Some(ColumnDefault::Numeric(d)) => Value::Numeric(d.clone()),
        Some(ColumnDefault::Uuid(u)) => Value::Uuid(*u),
        Some(ColumnDefault::NextVal(_)) => Value::Null,
    }
}

/// Validate fully materialised post-UPDATE rows against `handle`'s
/// declared NOT NULL and CHECK constraints. PK/serial NOT NULL is
/// already enforced by the assignment path; only declared ids are
/// checked here.
pub(crate) fn validate_post_update(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    handle: &TableHandle,
    rows: &[Vec<Value>],
    dict: &super::SymSnapshot,
    now_ns: i64,
) -> Result<()> {
    let state = handle.enforcement();
    if state.is_empty() || rows.is_empty() {
        return Ok(());
    }
    let compiled = compile_enforcement(engine, schema, &state)?;
    for id in &state.not_null {
        if let Some(idx) = schema.iter().position(|c| c.id == *id) {
            if rows
                .iter()
                .any(|r| matches!(r.get(idx), Some(Value::Null) | None))
            {
                return Err(not_null_error(handle.name(), &schema[idx].name));
            }
        }
    }
    for (def, planned, cols) in &compiled.checks {
        for row in rows {
            eval_check_row(planned, cols, row, handle.name(), &def.name, dict, now_ns)?;
        }
    }
    Ok(())
}

/// Replace identifier tokens equal (case-insensitively, or exactly
/// inside double quotes) to `old` with `new` in expression text —
/// the RENAME COLUMN rewrite for stored CHECK/generated SQL.
pub(crate) fn rename_ident_in_expr(expr_sql: &str, old: &str, new: &str) -> String {
    let bytes = expr_sql.as_bytes();
    let mut out = String::with_capacity(expr_sql.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            // String literal: copy verbatim ('' escape included).
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&expr_sql[start..i]);
        } else if b == b'"' {
            let start = i;
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            if i < bytes.len() {
                i += 1;
            }
            let inner = &expr_sql[start + 1..i.saturating_sub(1)];
            if inner == old {
                out.push('"');
                out.push_str(new);
                out.push('"');
            } else {
                out.push_str(&expr_sql[start..i]);
            }
        } else if b == b'$' {
            // Dollar-quoted string: copy through the closing tag.
            let mut j = i + 1;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'$' {
                let tag = &expr_sql[i..=j];
                let rest = &expr_sql[j + 1..];
                match rest.find(tag) {
                    Some(end) => {
                        out.push_str(&expr_sql[i..j + 1 + end + tag.len()]);
                        i = j + 1 + end + tag.len();
                    }
                    None => {
                        out.push_str(&expr_sql[i..]);
                        break;
                    }
                }
            } else {
                out.push('$');
                i += 1;
            }
        } else if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let tok = &expr_sql[start..i];
            if tok.eq_ignore_ascii_case(old) {
                out.push_str(new);
            } else {
                out.push_str(tok);
            }
        } else {
            let ch = expr_sql[i..].chars().next().unwrap_or('?');
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

/// One materialised cell as a [`Value`], mirroring
/// `keyed::column_data_rows` arm-for-arm (used by the INSERT
/// builder's GENERATED post-pass, where only the just-pushed row is
/// needed — typically the last cell of each column).
pub(crate) fn column_data_value_at(
    col: &ColumnData,
    def: &ColumnDef,
    i: usize,
    dict: &super::SymSnapshot,
) -> Value {
    let scale = crate::types::numeric_scale(def.typmod) as i32;
    match (def.ty, col) {
        (crate::types::ColumnType::Bool, ColumnData::Bool(v)) => match v.get(i) {
            Some(b) => Value::Bool(*b != 0),
            None => Value::Null,
        },
        (crate::types::ColumnType::Short, ColumnData::Short(v)) => match v.get(i) {
            Some(x) if *x != SHORT_NULL => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Int, ColumnData::Int(v)) => match v.get(i) {
            Some(x) if *x != INT_NULL => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Long, ColumnData::Long(v)) => match v.get(i) {
            Some(x) if *x != LONG_NULL => Value::Long(*x),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Real, ColumnData::Real(v)) => match v.get(i) {
            Some(x) if !x.is_nan() => Value::Float(f64::from(*x)),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Float, ColumnData::Float(v)) => match v.get(i) {
            Some(x) if *x != crate::types::FLOAT_NULL => Value::Float(*x),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Symbol, ColumnData::SymbolStr(v)) => match v.get(i) {
            Some(Some(s)) => Value::Text(s.clone()),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Symbol, ColumnData::Symbol(v)) => {
            let idx = v.get(i).copied().unwrap_or(SYMBOL_NULL);
            if idx == SYMBOL_NULL {
                Value::Null
            } else {
                match dict.get_str(idx) {
                    Some(s) => Value::Text(s.to_string()),
                    None => Value::Null,
                }
            }
        }
        (crate::types::ColumnType::Timestamp, ColumnData::Timestamp(v)) => match v.get(i) {
            Some(x) if *x != TIMESTAMP_NULL => Value::Timestamp(*x),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Numeric, ColumnData::Numeric8(v)) => match v.get(i) {
            Some(c) if *c != NUMERIC8_NULL => Value::Numeric(Decimal::from_coeff8(*c, scale)),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Numeric, ColumnData::Numeric16(v)) => match v.get(i) {
            Some(c) if *c != NUMERIC16_NULL => Value::Numeric(Decimal::from_coeff16(*c, scale)),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Numeric, ColumnData::NumericVar(v)) => match v.get(i) {
            Some(Some(d)) => Value::Numeric(d.clone()),
            _ => Value::Null,
        },
        (crate::types::ColumnType::Uuid, ColumnData::Uuid(v)) => match v.get(i) {
            Some(u) if *u != crate::types::UUID_NULL => Value::Uuid(*u),
            _ => Value::Null,
        },
        _ => Value::Null,
    }
}

/// Recompute every GENERATED column of one materialised row (in
/// schema order, so a generated column may read an earlier generated
/// column's fresh value). The row is updated in place.
pub(crate) fn compute_generated_row(
    generated: &[Option<(Expr, Vec<Expr>)>],
    row: &mut [Value],
    dict: &super::SymSnapshot,
    now_ns: i64,
) -> Result<()> {
    for (idx, gen) in generated.iter().enumerate() {
        let Some((planned, cols)) = gen else { continue };
        let key_values: Vec<Value> = cols
            .iter()
            .map(|c| match c {
                Expr::Column { idx: ci, .. } => row.get(*ci).cloned().unwrap_or(Value::Null),
                _ => Value::Null,
            })
            .collect();
        let v = eval_group_expr(planned, cols, &key_values, &[], dict, now_ns)?;
        if idx < row.len() {
            row[idx] = v;
        }
    }
    Ok(())
}

/// Ensure a CHECK expression is boolean-typed (PostgreSQL: the
/// CHECK expression must return boolean).
pub(crate) fn require_bool_expr(expr: &Expr, what: &str) -> Result<()> {
    if expr.ty() == SqlType::Bool || expr.ty() == SqlType::Null {
        Ok(())
    } else {
        Err(Error::TypeError(format!(
            "{what} must return boolean, got {}",
            expr.ty()
        )))
    }
}
