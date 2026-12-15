//! Keyed tables: PRIMARY KEY persistence, canonical key encoding,
//! existing/proposed row scans, and expression transforms shared by
//! plain keyed INSERTs, `INSERT … ON CONFLICT`, `UPDATE … FROM`, and
//! `DELETE … USING` (see `docs/USER-GUIDE.md`, "Keyed tables").
//!
//! Persistence mirrors the `CLUSTER BY` config file: the stable
//! column ids of the PRIMARY KEY (one decimal id per line) live in
//! `<root>/<table>.primarykey`, written atomically (temp file +
//! rename + fsync) at CREATE/apply and removed by DROP. The WAL
//! `CreateTable` payload carries the same ids as a trailing block
//! that is written ONLY for keyed tables (see `repl::record`), and
//! discovery reads the `.primarykey` file, so a keyed table survives
//! restart, snapshot install (whole-root tree copy), and WAL replay
//! identically on every node. Tables without a key have no file and
//! pay only an empty-vec check on the append seam.
//!
//! Enforcement lives at the single append seam
//! (`exec::append_partitioned`, plus the ON CONFLICT path in
//! `exec::execute_insert`): while holding the table's commit lock,
//! the live keys are scanned through the ordinary SELECT executor
//! (tombstones/patches already applied) and each proposed key is
//! compared in canonical form against them and against the rest of
//! its batch. Unkeyed tables never scan.

use std::collections::HashSet;
use std::path::Path;

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::types::{
    numeric_scale, ColumnData, ColumnDef, ColumnType, FLOAT_NULL, INT_NULL, LONG_NULL,
    NUMERIC16_NULL, NUMERIC8_NULL, SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL, UUID_NULL,
};

use super::catalog::SymSnapshot;
use super::expr::{BinaryOp, Expr};
use super::value::{QueryResult, SqlType, Value};

// ---------------------------------------------------------------------------
// `.primarykey` file IO
// ---------------------------------------------------------------------------

/// Path of a table's PRIMARY KEY config file (`<root>/<table>.primarykey`).
pub(crate) fn primary_key_path(root: &Path, table: &str) -> std::path::PathBuf {
    root.join(format!("{table}.primarykey"))
}

/// Persist `ids` (stable column ids, key order) atomically: temp file
/// in the same directory + fsync + rename + directory sync, the same
/// discipline as the `.cluster` config file. An empty key removes any
/// stale file (a re-CREATE without a key must not resurrect one).
pub(crate) fn write_primary_key_file(root: &Path, table: &str, ids: &[u32]) -> Result<()> {
    let path = primary_key_path(root, table);
    if ids.is_empty() {
        let _ = std::fs::remove_file(&path);
        crate::partition::sync_dir_best_effort(root);
        return Ok(());
    }
    use std::io::Write as _;
    let mut tmp_os = path.as_os_str().to_owned();
    tmp_os.push(".tmp");
    let tmp = std::path::PathBuf::from(tmp_os);
    let mut body = String::new();
    for id in ids {
        body.push_str(&id.to_string());
        body.push('\n');
    }
    {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &path)?;
    crate::partition::sync_dir_best_effort(root);
    Ok(())
}

/// Read the PRIMARY KEY ids persisted for `table`, if a readable,
/// well-formed file exists. A missing/unreadable/malformed file is
/// treated as "unkeyed" by callers (discovery must not brick on a
/// stray file); [`primary_key_names`] then resolves ids to names.
pub(crate) fn read_primary_key_ids(root: &Path, table: &str) -> Option<Vec<u32>> {
    let text = std::fs::read_to_string(primary_key_path(root, table)).ok()?;
    let mut ids = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let id: u32 = line.parse().ok()?;
        if id == 0 || ids.contains(&id) {
            return None;
        }
        ids.push(id);
    }
    (!ids.is_empty()).then_some(ids)
}

/// Remove a table's `.primarykey` file (DROP TABLE / rename-away).
#[allow(dead_code)] // DROP removes it via `remove_disk_partitions`
pub(crate) fn remove_primary_key_file(root: &Path, table: &str) {
    let _ = std::fs::remove_file(primary_key_path(root, table));
    let _ = std::fs::remove_file(format!(
        "{}.primarykey.tmp",
        primary_key_path(root, table).display()
    ));
}

/// Resolve stable column ids to column names in key order. Ids with
/// no matching column are skipped (a stale file against an ALTERed
/// schema must never panic discovery; keyed ALTERs that would orphan
/// an id are refused at plan time instead).
pub(crate) fn primary_key_names(schema: &[ColumnDef], ids: &[u32]) -> Vec<String> {
    ids.iter()
        .filter_map(|id| schema.iter().find(|c| c.id == *id))
        .map(|c| c.name.clone())
        .collect()
}

/// Stable column ids for `names`, in order. `None` when any name is
/// not in the schema (callers validate first with a precise error).
pub(crate) fn primary_key_ids(schema: &[ColumnDef], names: &[String]) -> Option<Vec<u32>> {
    let mut ids = Vec::with_capacity(names.len());
    for name in names {
        let def = schema.iter().find(|c| &c.name == name)?;
        ids.push(def.id);
    }
    Some(ids)
}

/// The constraint name PostgreSQL would use for this table's PRIMARY
/// KEY (`{table}_pkey`), used in error messages and to resolve
/// `ON CONFLICT ON CONSTRAINT …`.
pub(crate) fn pk_constraint_name(table: &str) -> String {
    format!("{table}_pkey")
}

/// The `UniqueViolation` error for a duplicate key, PostgreSQL-shaped:
/// `duplicate key value violates unique constraint "{table}_pkey"`.
pub(crate) fn unique_violation(table: &str, pk_names: &[String]) -> Error {
    let detail = if pk_names.len() == 1 {
        format!(
            " ({}) already exists",
            pk_names.first().map_or("", String::as_str)
        )
    } else {
        format!(" ({}) already exists", pk_names.join(", "))
    };
    Error::UniqueViolation(format!("{:?}{detail}", pk_constraint_name(table)))
}

// ---------------------------------------------------------------------------
// Canonical key encoding and null-safe equality
// ---------------------------------------------------------------------------

fn push_tagged(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    out.push(tag);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
}

/// Canonical decimal spelling for keys: `Decimal` equality is by
/// value, but `to_display_string` keeps the declared scale's trailing
/// zeros (`1.0` vs `1.00`), so trim them (and normalise `-0` to `0`).
fn decimal_key_string(d: &Decimal) -> String {
    let s = d.to_display_string();
    if !s.contains('.') {
        return if s == "-0" { "0".to_string() } else { s };
    }
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed == "-0" || trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Append one value's canonical component to `out`. Tag bytes:
/// 0 NULL, 1 bool, 2 long, 3 float (bits; -0.0 → 0.0, NaN canonical),
/// 4 text, 5 timestamp, 6 numeric (trimmed display), 7 uuid bytes.
fn encode_component(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => push_tagged(out, 0, &[]),
        Value::Bool(b) => push_tagged(out, 1, &[*b as u8]),
        Value::Long(n) => push_tagged(out, 2, &n.to_le_bytes()),
        Value::Float(f) => {
            let bits = if *f == 0.0 {
                0.0f64.to_bits()
            } else if f.is_nan() {
                f64::from_bits(0x7ff8_0000_0000_0000).to_bits()
            } else {
                f.to_bits()
            };
            push_tagged(out, 3, &bits.to_le_bytes());
        }
        Value::Text(s) => push_tagged(out, 4, s.as_bytes()),
        Value::Timestamp(ns) => push_tagged(out, 5, &ns.to_le_bytes()),
        Value::Numeric(d) => push_tagged(out, 6, decimal_key_string(d).as_bytes()),
        Value::Uuid(u) => push_tagged(out, 7, u.as_bytes()),
    }
}

/// Canonical encoding of the key columns of one row (schema indexes
/// `indexes`, in order). Length-prefixed components make composite
/// keys unambiguous; equality of encodings is key equality.
pub(crate) fn encode_key(row: &[Value], indexes: &[usize]) -> Vec<u8> {
    let mut out = Vec::new();
    for &idx in indexes {
        let v = row.get(idx).unwrap_or(&Value::Null);
        encode_component(&mut out, v);
    }
    out
}

/// Null-safe value equality with PostgreSQL semantics for the types
/// this engine stores: NULL = NULL, `-0.0 = 0.0`, `NaN = NaN` for
/// floats, decimals by value. Cross-type numeric spellings (Long vs
/// Numeric) are NOT unified here: both operands of a key comparison
/// are typed by the same target schema, so they agree already.
#[allow(dead_code)] // exercised by unit tests; kept as the canonical equality
pub(crate) fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Long(x), Value::Long(y)) => x == y,
        (Value::Float(x), Value::Float(y)) => x == y || (x.is_nan() && y.is_nan()),
        (Value::Text(x), Value::Text(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y)) => x == y,
        (Value::Numeric(x), Value::Numeric(y)) => x == y,
        (Value::Uuid(x), Value::Uuid(y)) => x == y,
        _ => false,
    }
}

/// Null-safe whole-row equality (all columns, schema order) — the
/// identity test for unkeyed tables in `UPDATE … FROM` /
/// `DELETE … USING` transforms.
#[allow(dead_code)]
pub(crate) fn rows_equal(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| values_equal(x, y))
}

// ---------------------------------------------------------------------------
// Row materialisation
// ---------------------------------------------------------------------------

/// Quote one identifier for interpolation into a scan query built by
/// this module. Column/table names are validated identifiers, so this
/// is belt-and-braces (embedded quotes are doubled, per SQL).
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Scan `cols` of `table` through the ordinary SELECT executor and
/// return the live rows as [`Value`] rows. Tombstones and UPDATE
/// patches are already applied by the executor, so the result is the
/// statement-snapshot truth. Takes no write locks (publish-gate read
/// only), so it is safe while the caller holds the table commit lock.
pub(crate) fn scan_rows(
    engine: &crate::Engine,
    table: &str,
    cols: &[String],
) -> Result<Vec<Vec<Value>>> {
    let col_sql: Vec<String> = cols.iter().map(|c| quote_ident(c)).collect();
    let sql = format!("SELECT {} FROM {}", col_sql.join(", "), quote_ident(table));
    match engine.execute(&sql)? {
        QueryResult::Rows(rs) => Ok(rs.rows()),
        other => Err(Error::TypeError(format!(
            "internal: key scan of {table:?} returned {other:?}"
        ))),
    }
}

/// Convert one partition's typed [`ColumnData`] (schema order) to
/// [`Value`] rows. Symbol indexes resolve through `symbols` (the
/// engine dictionary is append-only, so a fresh snapshot resolves
/// every index a query snapshot could have produced); the all-zero
/// UUID and per-type NULL sentinels become [`Value::Null`].
pub(crate) fn column_data_rows(
    schema: &[ColumnDef],
    columns: &[ColumnData],
    symbols: &SymSnapshot,
) -> Result<Vec<Vec<Value>>> {
    let nrows = columns.first().map_or(0, ColumnData::len);
    if columns.len() != schema.len() {
        return Err(Error::TypeError(format!(
            "internal: keyed append has {} column vectors for {} schema columns",
            columns.len(),
            schema.len()
        )));
    }
    let mut rows: Vec<Vec<Value>> = vec![Vec::with_capacity(schema.len()); nrows];
    for (def, col) in schema.iter().zip(columns.iter()) {
        let scale = numeric_scale(def.typmod) as i32;
        match (def.ty, col) {
            (ColumnType::Bool, ColumnData::Bool(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(b) => Value::Bool(*b != 0),
                        None => Value::Null,
                    });
                }
            }
            (ColumnType::Short, ColumnData::Short(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(x) if *x != SHORT_NULL => Value::Long(i64::from(*x)),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Int, ColumnData::Int(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(x) if *x != INT_NULL => Value::Long(i64::from(*x)),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Long, ColumnData::Long(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(x) if *x != LONG_NULL => Value::Long(*x),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Real, ColumnData::Real(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(x) if !x.is_nan() => Value::Float(f64::from(*x)),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Float, ColumnData::Float(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(x) if *x != FLOAT_NULL => Value::Float(*x),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Symbol, ColumnData::SymbolStr(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(Some(s)) => Value::Text(s.clone()),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Symbol, ColumnData::Symbol(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    let idx = v.get(r).copied().unwrap_or(SYMBOL_NULL);
                    if idx == SYMBOL_NULL {
                        row.push(Value::Null);
                    } else {
                        match symbols.get_str(idx) {
                            Some(s) => row.push(Value::Text(s.to_string())),
                            None => {
                                return Err(Error::TypeError(format!(
                                    "internal: symbol index {idx} in keyed append is unresolvable"
                                )))
                            }
                        }
                    }
                }
            }
            (ColumnType::Timestamp, ColumnData::Timestamp(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(x) if *x != TIMESTAMP_NULL => Value::Timestamp(*x),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Numeric, ColumnData::Numeric8(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(c) if *c != NUMERIC8_NULL => {
                            Value::Numeric(Decimal::from_coeff8(*c, scale))
                        }
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Numeric, ColumnData::Numeric16(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(c) if *c != NUMERIC16_NULL => {
                            Value::Numeric(Decimal::from_coeff16(*c, scale))
                        }
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Numeric, ColumnData::NumericVar(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(Some(d)) => Value::Numeric(d.clone()),
                        _ => Value::Null,
                    });
                }
            }
            (ColumnType::Uuid, ColumnData::Uuid(v)) => {
                for (r, row) in rows.iter_mut().enumerate() {
                    row.push(match v.get(r) {
                        Some(u) if *u != UUID_NULL => Value::Uuid(*u),
                        _ => Value::Null,
                    });
                }
            }
            _ => {
                return Err(Error::TypeError(format!(
                    "internal: column {:?} type mismatch in keyed append",
                    def.name
                )));
            }
        }
    }
    Ok(rows)
}

/// The set of live keys already present in `table` (canonical
/// encodings), scanned over all partitions through the executor.
/// The scan projects only the key columns, in key order, so rows
/// are encoded by scan positions `0..pk_names.len()` — NOT by
/// schema indexes (the caller encodes proposed full-width rows by
/// schema index; both encodings agree component-wise).
pub(crate) fn existing_key_set(
    engine: &crate::Engine,
    table: &str,
    pk_names: &[String],
) -> Result<HashSet<Vec<u8>>> {
    let rows = scan_rows(engine, table, pk_names)?;
    let positions: Vec<usize> = (0..pk_names.len()).collect();
    Ok(rows.iter().map(|r| encode_key(r, &positions)).collect())
}

// ---------------------------------------------------------------------------
// Expression transforms (ON CONFLICT / UPDATE … FROM / DELETE … USING)
// ---------------------------------------------------------------------------

/// Rebuild `expr` with every `Expr::Column { idx >= offset }`
/// replaced by the literal `replacement[idx - offset]` — the
/// `EXCLUDED` (proposed-row) half of a combined target+excluded
/// scope. Columns below `offset` (the existing target row) are kept,
/// so the result can be handed to the ordinary UPDATE/DELETE
/// machinery, which evaluates it against the stored row. Subquery
/// plans are uncorrelated in this engine and are left untouched.
pub(crate) fn substitute_excluded(expr: &Expr, offset: usize, replacement: &[Value]) -> Expr {
    match expr {
        Expr::Literal(_) | Expr::Default | Expr::Aggregate { .. } | Expr::Window { .. } => {
            expr.clone()
        }
        Expr::Column { idx, .. } => {
            if *idx >= offset {
                let v = replacement
                    .get(idx - offset)
                    .cloned()
                    .unwrap_or(Value::Null);
                Expr::Literal(v)
            } else {
                expr.clone()
            }
        }
        Expr::Unary { op, expr, ty } => Expr::Unary {
            op: *op,
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(substitute_excluded(left, offset, replacement)),
            right: Box::new(substitute_excluded(right, offset, replacement)),
            ty: *ty,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            list: list
                .iter()
                .map(|e| substitute_excluded(e, offset, replacement))
                .collect(),
            negated: *negated,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            low: Box::new(substitute_excluded(low, offset, replacement)),
            high: Box::new(substitute_excluded(high, offset, replacement)),
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            pattern: Box::new(substitute_excluded(pattern, offset, replacement)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => Expr::Case {
            operand: operand
                .as_ref()
                .map(|e| Box::new(substitute_excluded(e, offset, replacement))),
            whens: whens
                .iter()
                .map(|(c, r)| {
                    (
                        substitute_excluded(c, offset, replacement),
                        substitute_excluded(r, offset, replacement),
                    )
                })
                .collect(),
            else_result: else_result
                .as_ref()
                .map(|e| Box::new(substitute_excluded(e, offset, replacement))),
            ty: *ty,
        },
        Expr::Cast { expr, target } => Expr::Cast {
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            target: *target,
        },
        Expr::Function { name, args, ty } => Expr::Function {
            name: name.clone(),
            args: args
                .iter()
                .map(|a| substitute_excluded(a, offset, replacement))
                .collect(),
            ty: *ty,
        },
        Expr::Extract { field, expr } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(substitute_excluded(left, offset, replacement)),
            right: Box::new(substitute_excluded(right, offset, replacement)),
            negated: *negated,
        },
        Expr::ScalarSubquery { .. } | Expr::Exists { .. } => expr.clone(),
        Expr::InSubquery {
            expr,
            plan,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            plan: plan.clone(),
            negated: *negated,
        },
    }
}

/// `col = literal` (or `col IS NOT DISTINCT FROM literal` when
/// `null_safe`) for one schema column — the building block of the
/// PK-equality / full-row identity WHERE transforms.
fn column_equals(schema: &[ColumnDef], idx: usize, value: &Value, null_safe: bool) -> Option<Expr> {
    let def = schema.get(idx)?;
    let col = Expr::Column {
        idx,
        name: def.name.clone(),
        ty: SqlType::from_column_def(def),
    };
    let lit = Expr::Literal(value.clone());
    if null_safe {
        Some(Expr::IsDistinctFrom {
            left: Box::new(col),
            right: Box::new(lit),
            negated: true,
        })
    } else {
        Some(Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(col),
            right: Box::new(lit),
            ty: SqlType::Bool,
        })
    }
}

fn and_chain(parts: Vec<Expr>) -> Option<Expr> {
    let mut iter = parts.into_iter();
    let mut acc = iter.next()?;
    for part in iter {
        acc = Expr::Binary {
            op: BinaryOp::And,
            left: Box::new(acc),
            right: Box::new(part),
            ty: SqlType::Bool,
        };
    }
    Some(acc)
}

/// WHERE expression matching exactly the stored row whose PRIMARY KEY
/// equals `key_row`'s key columns (`=`, never NULL-safe: key columns
/// are NOT NULL by enforcement). `None` for an empty key (unkeyed
/// tables use [`full_row_where`] instead).
pub(crate) fn pk_equality_where(
    schema: &[ColumnDef],
    pk_indexes: &[usize],
    key_row: &[Value],
) -> Option<Expr> {
    if pk_indexes.is_empty() {
        return None;
    }
    let parts: Vec<Expr> = pk_indexes
        .iter()
        .filter_map(|&idx| column_equals(schema, idx, key_row.get(idx)?, false))
        .collect();
    if parts.len() != pk_indexes.len() {
        return None;
    }
    and_chain(parts)
}

/// WHERE expression matching exactly the stored row equal to
/// `full_row` over every column, null-safely (`IS NOT DISTINCT FROM`
/// per column) — the identity transform for unkeyed tables.
pub(crate) fn full_row_where(schema: &[ColumnDef], full_row: &[Value]) -> Option<Expr> {
    let parts: Vec<Expr> = (0..schema.len())
        .filter_map(|idx| column_equals(schema, idx, full_row.get(idx)?, true))
        .collect();
    if parts.len() != schema.len() || parts.is_empty() {
        return None;
    }
    and_chain(parts)
}

/// RETURNING-shaped projection of one materialised row into the
/// target's `RETURNING` output expressions is the executor's job;
/// this helper only keeps `rows_equal`/`encode_key` honest in tests.
#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &str) -> Value {
        Value::Text(s.to_string())
    }

    #[test]
    fn decimal_keys_ignore_scale_spelling() {
        let a = vec![Value::Numeric(
            Decimal::from_coeff8(100, 2), // 1.00
        )];
        let b = vec![Value::Numeric(Decimal::from_coeff8(10, 1))]; // 1.0
        assert_eq!(encode_key(&a, &[0]), encode_key(&b, &[0]));
        let neg_zero = vec![Value::Numeric(Decimal::from_coeff8(0, 2))];
        let zero = vec![Value::Numeric(Decimal::from_coeff8(0, 0))];
        assert_eq!(encode_key(&neg_zero, &[0]), encode_key(&zero, &[0]));
    }

    #[test]
    fn composite_keys_are_unambiguous() {
        let a = vec![v("ab"), v("c")];
        let b = vec![v("a"), v("bc")];
        assert_ne!(encode_key(&a, &[0, 1]), encode_key(&b, &[0, 1]));
        assert!(values_equal(&Value::Null, &Value::Null));
        assert!(values_equal(&Value::Float(-0.0), &Value::Float(0.0)));
        assert!(rows_equal(&[Value::Null, v("x")], &[Value::Null, v("x")]));
        assert!(!rows_equal(&[Value::Null], &[v("")]));
    }

    #[test]
    fn substitute_excluded_replaces_only_upper_half() {
        let expr = Expr::Binary {
            op: BinaryOp::Plus,
            ty: SqlType::Long,
            left: Box::new(Expr::Column {
                idx: 0,
                name: "a".into(),
                ty: SqlType::Long,
            }),
            right: Box::new(Expr::Column {
                idx: 1,
                name: "a".into(),
                ty: SqlType::Long,
            }),
        };
        let out = substitute_excluded(&expr, 1, &[Value::Long(41)]);
        match out {
            Expr::Binary { left, right, .. } => {
                assert!(matches!(*left, Expr::Column { idx: 0, .. }));
                assert!(matches!(*right, Expr::Literal(Value::Long(41))));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
