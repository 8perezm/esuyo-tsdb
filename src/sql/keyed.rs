//! Keyed tables: PRIMARY KEY persistence, canonical key encoding,
//! existing/proposed row scans, and expression transforms shared by
//! plain keyed INSERTs, `INSERT … ON CONFLICT`, `UPDATE … FROM`, and
//! `DELETE … USING` (see <https://tsdb.esuyo.com/docs/model/keys-and-constraints/>, "Keyed tables").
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
    root.join(format!(
        "{}.primarykey",
        crate::types::column_file_name(table)
    ))
}

/// Persist `ids` (stable column ids, key order) atomically: temp file
/// in the same directory + fsync + rename + directory sync, the same
/// discipline as the `.cluster` config file. An empty key removes any
/// stale file (a re-CREATE without a key must not resurrect one).
pub(crate) fn write_primary_key_file(root: &Path, table: &str, ids: &[u32]) -> Result<()> {
    let path = primary_key_path(root, table);
    if ids.is_empty() {
        let _ = std::fs::remove_file(&path);
        // F5: strict — a lost unlink resurrects a stale primary key.
        crate::partition::sync_dir(root)?;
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
    crate::partition::sync_dir(root)?;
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
/// `duplicate key value violates unique constraint "<name>"`, where
/// `<name>` is the declared PRIMARY KEY constraint name or the
/// `{table}_pkey` default.
pub(crate) fn unique_violation_named(constraint_name: &str, pk_names: &[String]) -> Error {
    let detail = if pk_names.len() == 1 {
        format!(
            " ({}) already exists",
            pk_names.first().map_or("", String::as_str)
        )
    } else {
        format!(" ({}) already exists", pk_names.join(", "))
    };
    Error::UniqueViolation(format!("{:?}{detail}", constraint_name))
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
pub(crate) fn decimal_key_string(d: &Decimal) -> String {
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
        Value::Date(ns) => push_tagged(out, 8, &ns.to_le_bytes()),
        Value::Time(ns) => push_tagged(out, 9, &ns.to_le_bytes()),
        Value::TimestampTz(ns) => push_tagged(out, 10, &ns.to_le_bytes()),
        // Normalised total (1 month = 30 days, 1 day = 24 hours),
        // never styled text: key bytes must not depend on the
        // building session's `intervalstyle` (#271) and must agree
        // with `=` (#282).
        Value::Interval(iv) => push_tagged(out, 11, &iv.canonical_key_bytes()),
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
        (Value::Date(x), Value::Date(y)) => x == y,
        (Value::Time(x), Value::Time(y)) => x == y,
        (Value::TimestampTz(x), Value::TimestampTz(y)) => x == y,
        (Value::Numeric(x), Value::Numeric(y)) => x == y,
        (Value::Interval(x), Value::Interval(y)) => x.total_ns_pg() == y.total_ns_pg(),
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
                        Some(b) => crate::types::bool_from_stored(*b)
                            .map(Value::Bool)
                            .unwrap_or(Value::Null),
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

/// Retag a storage-ns temporal value by its column type: row
/// values read back from storage travel as `Value::Timestamp`, but a
/// TIMESTAMPTZ/DATE/TIME column's ns is an instant / day / time-of-day,
/// not naive wall time — synthetic `col = literal` predicates built
/// from such values must carry the matching variant or mixed temporal
/// compares will zone-convert them a second time.
fn tag_temporal_value(v: Value, ty: SqlType) -> Value {
    match (ty, &v) {
        (SqlType::TimestampTz, Value::Timestamp(ns)) => Value::TimestampTz(*ns),
        (SqlType::Date, Value::Timestamp(ns)) => Value::Date(*ns),
        (SqlType::Time, Value::Timestamp(ns)) => Value::Time(*ns),
        _ => v,
    }
}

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
        Expr::Column { idx, ty, .. } => {
            if *idx >= offset {
                let v = replacement
                    .get(idx - offset)
                    .cloned()
                    .unwrap_or(Value::Null);
                // row values travel as plain `Value::Timestamp`
                // storage ns; retag by the column type so a
                // TIMESTAMPTZ/DATE/TIME column's literal does not read
                // as naive wall time in mixed temporal compares.
                Expr::Literal(tag_temporal_value(v, *ty))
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
        Expr::StrictNull { args, body, ty } => Expr::StrictNull {
            args: args
                .iter()
                .map(|a| substitute_excluded(a, offset, replacement))
                .collect(),
            body: Box::new(substitute_excluded(body, offset, replacement)),
            ty: *ty,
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
        Expr::AnyAllSubquery {
            expr,
            op,
            all,
            plan,
            elem_ty,
        } => Expr::AnyAllSubquery {
            expr: Box::new(substitute_excluded(expr, offset, replacement)),
            op: *op,
            all: *all,
            plan: plan.clone(),
            elem_ty: *elem_ty,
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
    // retag the literal by the column type (see
    // `tag_temporal_value`): storage ns for a TIMESTAMPTZ/DATE/TIME
    // column must not read as naive wall time.
    let lit = Expr::Literal(tag_temporal_value(value.clone(), col.ty()));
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

// ---------------------------------------------------------------------------
// In-memory PRIMARY KEY index (per keyed table)
// ---------------------------------------------------------------------------
//
// The index holds the canonical encoding of every live key of one
// keyed table, so a keyed INSERT/UPSERT costs O(batch), independent
// of table size (previously each statement scanned every live key).
// It lives on the `TableHandle` and is maintained at every mutation
// seam: leader appends and replication Append apply add keys,
// DELETE commits and COPY commits rebuild it, TRUNCATE clears it,
// ALTER/RENAME hand the same `Arc` to the successor handle, and
// discovery / snapshot install rebuild it from the live rows before
// WAL replay resumes incremental maintenance. UPDATE never touches
// it (PRIMARY KEY columns are immutable: assignment is refused).
//
// Memory is bounded by key count AND encoded key bytes. Exceeding
// the bound on the INSERT path is a clear `PkIndexLimit` error
// (`53400`) raised before anything is logged; exceeding it during a
// rebuild (open/snapshot) degrades the table to scan enforcement
// (`existing_key_set`, still exact) instead of bricking the node.

/// Hard cap on indexed keys per keyed table.
pub(crate) const PK_INDEX_MAX_KEYS: usize = 4_000_000;
/// Hard cap on total encoded key bytes per keyed table (256 MiB).
pub(crate) const PK_INDEX_MAX_BYTES: usize = 256 * 1024 * 1024;

#[derive(Default)]
struct PkIndexInner {
    set: std::collections::HashSet<Vec<u8>>,
    bytes: usize,
    /// Set when a rebuild exceeded the bound: the set is empty and
    /// enforcement falls back to a full scan (exact, just slower).
    overflowed: bool,
}

/// Per-table live-key index. Lock order: the table's delete lock,
/// then its commit lock, then this mutex — and the mutex is never
/// held across I/O, scans, or replication waits (rebuilds scan
/// unlocked and swap under the lock), so apply paths that run on the
/// same thread as a submitting statement cannot deadlock with it.
pub(crate) struct PkIndex {
    inner: parking_lot::Mutex<PkIndexInner>,
    max_keys: usize,
    max_bytes: usize,
}

impl PkIndex {
    pub(crate) fn new() -> std::sync::Arc<Self> {
        Self::with_limits(PK_INDEX_MAX_KEYS, PK_INDEX_MAX_BYTES)
    }

    pub(crate) fn with_limits(max_keys: usize, max_bytes: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            inner: parking_lot::Mutex::new(PkIndexInner::default()),
            max_keys,
            max_bytes,
        })
    }

    pub(crate) fn is_overflowed(&self) -> bool {
        self.inner.lock().overflowed
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner.lock().set.len()
    }

    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        self.inner.lock().set.contains(key)
    }

    /// Pre-append gate: every key must be new (not in the index, not
    /// repeated inside `keys`) and the index must stay within its
    /// bound after adding the batch. Errors leave the index
    /// untouched. `keys` are the batch's distinct proposed keys in
    /// encounter order (duplicates inside the batch are detected
    /// here, so callers may pass raw per-row keys).
    pub(crate) fn check_batch(
        &self,
        keys: &[Vec<u8>],
        table: &str,
        pk_names: &[String],
        constraint_name: &str,
    ) -> Result<()> {
        let inner = self.inner.lock();
        if inner.overflowed {
            return Ok(()); // caller falls back to scan enforcement
        }
        let mut fresh: std::collections::HashSet<&[u8]> = std::collections::HashSet::new();
        let mut fresh_bytes: usize = 0;
        for key in keys {
            if inner.set.contains(key.as_slice()) || !fresh.insert(key.as_slice()) {
                return Err(unique_violation_named(constraint_name, pk_names));
            }
            fresh_bytes += key.len();
        }
        if inner.set.len() + fresh.len() > self.max_keys
            || inner.bytes + fresh_bytes > self.max_bytes
        {
            return Err(Error::PkIndexLimit(format!(
                "table {table:?} PRIMARY KEY index bound exceeded \
                 ({} keys / {} bytes; limits {} keys / {} bytes)",
                inner.set.len() + fresh.len(),
                inner.bytes + fresh_bytes,
                self.max_keys,
                self.max_bytes
            )));
        }
        Ok(())
    }

    /// Record successfully appended keys. Idempotent per key (a
    /// replayed Append re-adds the same keys). If a concurrent
    /// mutation pushed the index over its bound since `check_batch`,
    /// the index degrades to overflow (scan enforcement) instead of
    /// silently losing keys.
    pub(crate) fn insert_keys(&self, keys: &[Vec<u8>]) {
        let mut inner = self.inner.lock();
        if inner.overflowed {
            return;
        }
        for key in keys {
            if inner.set.insert(key.clone()) {
                inner.bytes += key.len();
            }
        }
        if inner.set.len() > self.max_keys || inner.bytes > self.max_bytes {
            inner.set.clear();
            inner.bytes = 0;
            inner.overflowed = true;
        }
    }

    /// Forget keys of rows a statement deleted (standalone DELETE
    /// path; replicated deletes rebuild instead — see
    /// [`rebuild_pk_index`]).
    #[allow(dead_code)] // unit-tested; standalone paths rebuild instead
    pub(crate) fn remove_keys(&self, keys: &[Vec<u8>]) {
        let mut inner = self.inner.lock();
        if inner.overflowed {
            return;
        }
        for key in keys {
            if inner.set.remove(key) {
                inner.bytes -= key.len();
            }
        }
    }

    /// Degrade to scan enforcement (empty set, overflow flag set) —
    /// used when a rebuild scan itself fails.
    pub(crate) fn mark_overflowed(&self) {
        let mut inner = self.inner.lock();
        inner.set.clear();
        inner.bytes = 0;
        inner.overflowed = true;
    }

    /// Swap in a rebuilt set (discovery, snapshot install, DELETE /
    /// TxCommit apply). Over-bound sets degrade to overflow.
    pub(crate) fn replace(&self, set: std::collections::HashSet<Vec<u8>>) {
        let mut inner = self.inner.lock();
        let bytes: usize = set.iter().map(|k| k.len()).sum();
        if set.len() > self.max_keys || bytes > self.max_bytes {
            inner.set.clear();
            inner.bytes = 0;
            inner.overflowed = true;
            return;
        }
        inner.bytes = bytes;
        inner.set = set;
        inner.overflowed = false;
    }
}

/// Rebuild `handle`'s index from the live rows (SELECT executor, so
/// tombstones/patches already applied). No-op for unkeyed tables.
/// The scan runs WITHOUT the index lock; only the swap takes it.
pub(crate) fn rebuild_pk_index(engine: &crate::Engine, handle: &super::catalog::TableHandle) {
    if !handle.is_keyed() {
        return;
    }
    let pk_names = handle.primary_key().to_vec();
    // The scan must not take the Raft leader-read gate: rebuilds run
    // inside SM apply, where ReadIndex confirmation would wait on
    // the very apply that is blocked scanning (see sql/mod.rs).
    match super::with_raft_read_gate_skipped(|| existing_key_set(engine, handle.name(), &pk_names))
    {
        Ok(set) => handle.pk_index().replace(set),
        Err(e) => {
            // Never brick on index maintenance: degrade to scan.
            crate::log_line!(
                "warning: PRIMARY KEY index rebuild for {:?} failed ({e}); \
                 falling back to scan enforcement",
                handle.name()
            );
            handle.pk_index().mark_overflowed();
        }
    }
}

/// Reserved name prefix for CREATE TABLE AS staging tables
/// (created, loaded, then renamed into place so the statement is
/// atomic under a crash). Discovery deletes any table with this
/// prefix: a visible staging table can only be a crash orphan —
/// the rename publish is the commit point. User tables must not
/// use the prefix (documented in USER-GUIDE).
pub(crate) const CTAS_STAGING_PREFIX: &str = "__ctas_";

pub(crate) fn is_ctas_staging(name: &str) -> bool {
    name.starts_with(CTAS_STAGING_PREFIX)
}

/// SQL literal for one value (for the PK-equality lookup SELECTs this
/// module builds; never applied to floats in practice — REAL/DOUBLE
/// PRIMARY KEYs are refused at CREATE).
pub(crate) fn value_sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Value::Long(n) => n.to_string(),
        Value::Float(f) => format!("{f}"),
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        Value::Timestamp(ns) => {
            format!("'{}'", crate::sql::value::format_timestamp_ns(*ns))
        }
        Value::Date(ns) => {
            format!("DATE '{}'", crate::sql::value::format_date_ns(*ns))
        }
        Value::Time(ns) => {
            format!(
                "TIME '{}'",
                crate::sql::value::format_time_ns_precision(*ns, 9)
            )
        }
        Value::TimestampTz(ns) => format!(
            "TIMESTAMPTZ '{}'",
            crate::sql::value::format_timestamptz_ns_precision(*ns, crate::sql::tz::Zone::utc(), 9)
        ),
        Value::Interval(iv) => format!(
            "INTERVAL '{}'",
            crate::sql::tz::format_interval_postgres(*iv)
        ),
        Value::Numeric(d) => d.to_display_string(),
        Value::Uuid(u) => format!("'{u}'"),
    }
}

/// SQL literal for a PK lookup value, typed by the target column.
/// `column_data_rows` materialises every temporal column as
/// `Value::Timestamp`, whose plain literal `'<wall>'` would re-parse
/// offset-less in the *session* zone and miss the stored instant in
/// any non-UTC session. TIMESTAMPTZ keys render with
/// their UTC offset; DATE/TIME keys keep their type keywords.
fn value_sql_literal_for(def: &ColumnDef, v: &Value) -> String {
    if let Value::Timestamp(ns) = v {
        if def.is_timestamptz() {
            return format!(
                "TIMESTAMPTZ '{}'",
                crate::sql::value::format_timestamptz_ns_precision(
                    *ns,
                    crate::sql::tz::Zone::utc(),
                    9
                )
            );
        }
        if def.is_date() {
            return format!("DATE '{}'", crate::sql::value::format_date_ns(*ns));
        }
        if def.is_time() {
            return format!(
                "TIME '{}'",
                crate::sql::value::format_time_ns_precision(*ns, 9)
            );
        }
    }
    value_sql_literal(v)
}

/// `SELECT <all cols> FROM <table> WHERE <pk col> = <literal> AND …`
/// fetching the stored row for one key (ON CONFLICT pre-evaluation).
pub(crate) fn pk_lookup_sql(
    schema: &[ColumnDef],
    pk_indexes: &[usize],
    table: &str,
    key_row: &[Value],
) -> String {
    let cols: Vec<String> = schema.iter().map(|c| quote_ident(&c.name)).collect();
    let conds: Vec<String> = pk_indexes
        .iter()
        .map(|&idx| {
            format!(
                "{} = {}",
                quote_ident(&schema[idx].name),
                value_sql_literal_for(&schema[idx], key_row.get(idx).unwrap_or(&Value::Null))
            )
        })
        .collect();
    format!(
        "SELECT {} FROM {} WHERE {}",
        cols.join(", "),
        quote_ident(table),
        conds.join(" AND ")
    )
}

// ---------------------------------------------------------------------------
// Statement record capture (atomic multi-record statements)
// ---------------------------------------------------------------------------
//
// `INSERT … ON CONFLICT DO UPDATE` (updates + appends) and
// `CREATE TABLE AS` (create + appends) must reach the WAL/Raft log as
// ONE `Batch` frame/entry so a crash cannot split the statement
// (all-or-nothing on leader, restart replay, and every follower).
// While capture is active on this thread, the leader record seams
// (`log_and_apply_locked`, the pipelined INSERT submit/finish, Raft
// `pipeline_submit`/`propose_blocking`) push their `RecordKind` s
// into the capture buffer INSTEAD of logging/applying them. The
// statement then flushes once ([`crate::sql::exec`] `flush_capture`):
// one Batch frame logged and applied under the repl write lock
// (manual) or one Raft entry (Raft). On any error before the flush
// the buffer is discarded and nothing was applied or logged — the
// pre-flush state is the atomic abort point; after the flush the
// frame is the atomic commit point. Same-table concurrent writers
// cannot interleave a split either way: keyed inserts/upserts hold
// the target table's delete+commit guards across the whole
// statement, and different-table appends reserve positions in their
// own partitions.

/// One undo entry for a local-only effect applied while capturing
/// (currently: a disk UPDATE successor overlay published into the
/// handle's seeded map so later statements-within-the-statement see
/// their predecessor — see `exec::commit_update_replicated`). The
/// WAL records themselves are buffered, not applied, until flush;
/// restoring these entries makes discard/pre-log abort exact again.
pub(crate) enum CaptureUndo {
    Updated {
        handle: std::sync::Arc<super::catalog::TableHandle>,
        date: crate::types::Date,
        prev: Option<Option<std::sync::Arc<crate::partition::UpdatedState>>>,
    },
}

/// One capture frame: buffered records plus undo entries for
/// local-only effects published while capturing.
pub(crate) struct CaptureFrame {
    pub records: Vec<crate::repl::record::RecordKind>,
    pub undo: Vec<CaptureUndo>,
    /// Statement-wide detached overlay:
    /// ONE append-only dual snapshot carried across a whole
    /// multi-inner-update statement. `publish_captured_successors`
    /// encodes every inner patch through it and the next inner
    /// update decodes predecessors through the identical snapshot,
    /// so a tagged id can never silently change meaning between
    /// inner updates (per-call overlays could). Strings are appended
    /// in first-seen order; existing tagged ids never move.
    pub overlay_base: Option<(std::sync::Arc<crate::symbol::SharedSymbols>, usize)>,
    pub overlay_strings: Vec<String>,
    pub overlay_snap: Option<std::sync::Arc<super::catalog::SymSnapshot>>,
}

impl CaptureFrame {
    fn restore_undo(&self) {
        capture_restore_undo(&self.undo);
    }
}

/// Restore undo entries in reverse publication order.
pub(crate) fn capture_restore_undo(undo: &[CaptureUndo]) {
    for undo in undo.iter().rev() {
        match undo {
            CaptureUndo::Updated { handle, date, prev } => {
                handle.restore_updated_entry(*date, prev.clone())
            }
        }
    }
}

thread_local! {
    static RECORD_CAPTURE: std::cell::RefCell<Vec<CaptureFrame>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Begin capturing leader records on this thread. Returns nothing;
/// pair with [`capture_take`] (flush) or [`capture_discard`] (abort).
/// Nesting is supported (a stack); only the innermost buffer collects.
pub(crate) fn capture_begin() {
    RECORD_CAPTURE.with(|c| {
        c.borrow_mut().push(CaptureFrame {
            records: Vec::new(),
            undo: Vec::new(),
            overlay_base: None,
            overlay_strings: Vec::new(),
            overlay_snap: None,
        })
    });
}

pub(crate) fn capture_active() -> bool {
    RECORD_CAPTURE.with(|c| !c.borrow().is_empty())
}

/// Push one record into the innermost capture buffer (`Batch`
/// entries are flattened, matching how the pipeline seams would
/// have flattened them into the statement batch). No-op when capture
/// is inactive — callers check [`capture_active`] first anyway.
pub(crate) fn capture_push(kind: crate::repl::record::RecordKind) {
    RECORD_CAPTURE.with(|c| {
        let mut stack = c.borrow_mut();
        if let Some(frame) = stack.last_mut() {
            match kind {
                crate::repl::record::RecordKind::Batch { entries } => frame.records.extend(entries),
                other => frame.records.push(other),
            }
        }
    });
}

/// Record an undo entry in the innermost capture frame (no-op when
/// capture is inactive). Callers invoke this immediately BEFORE
/// publishing the local-only effect it undoes.
pub(crate) fn capture_note_undo(undo: CaptureUndo) {
    RECORD_CAPTURE.with(|c| {
        if let Some(frame) = c.borrow_mut().last_mut() {
            frame.undo.push(undo);
        }
    });
}

/// Pop the innermost capture frame (flush path). The caller owns
/// undo restoration: restore on any pre-commit-point error, drop
/// once the flushed frame is durable.
pub(crate) fn capture_take() -> CaptureFrame {
    RECORD_CAPTURE.with(|c| {
        c.borrow_mut().pop().unwrap_or(CaptureFrame {
            records: Vec::new(),
            undo: Vec::new(),
            overlay_base: None,
            overlay_strings: Vec::new(),
            overlay_snap: None,
        })
    })
}

/// Intern `strings` into the innermost capture frame's statement
/// overlay (append-only; see [`CaptureFrame`]) and return its dual
/// snapshot. Strings already resolvable (live at the frame's frozen
/// live watermark, or already overlay-appended) keep their ids.
pub(crate) fn capture_overlay_intern(
    engine: &crate::Engine,
    strings: &[String],
) -> std::sync::Arc<super::catalog::SymSnapshot> {
    RECORD_CAPTURE.with(|c| {
        let mut stack = c.borrow_mut();
        let frame = stack.last_mut().expect("capture frame");
        if frame.overlay_snap.is_none() {
            frame.overlay_base = Some(engine.symbol_snapshot_parts());
        }
        let (base_shared, base_len) = frame.overlay_base.clone().unwrap();
        if frame.overlay_snap.is_none() {
            let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(
                &frame.overlay_strings,
            ));
            frame.overlay_snap = Some(std::sync::Arc::new(
                super::catalog::SymSnapshot::dual_merged(
                    std::sync::Arc::clone(&base_shared),
                    base_len,
                    overlay,
                ),
            ));
        }
        let mut grew = false;
        for s in strings {
            let snap = frame.overlay_snap.as_ref().unwrap();
            if snap.resolve(s).is_none() && !frame.overlay_strings.iter().any(|x| x == s) {
                frame.overlay_strings.push(s.clone());
                grew = true;
            }
        }
        if grew {
            let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(
                &frame.overlay_strings,
            ));
            frame.overlay_snap = Some(std::sync::Arc::new(
                super::catalog::SymSnapshot::dual_merged(base_shared, base_len, overlay),
            ));
        }
        std::sync::Arc::clone(frame.overlay_snap.as_ref().unwrap())
    })
}

/// The innermost capture frame's statement-overlay snapshot, if one
/// has been built by an earlier inner update of this statement.
pub(crate) fn capture_overlay_snapshot() -> Option<std::sync::Arc<super::catalog::SymSnapshot>> {
    RECORD_CAPTURE.with(|c| c.borrow().last().and_then(|f| f.overlay_snap.clone()))
}

/// Pop the innermost capture frame (abort path): drop its records
/// and restore every local-only effect published while capturing.
pub(crate) fn capture_discard() {
    capture_take().restore_undo();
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
    fn interval_keys_are_style_independent() {
        use crate::sql::tz::{enter_interval_style, IntervalStyle, PgInterval};
        // #271/#282: normalised-total bytes — identical under every
        // session intervalstyle, and equal totals share a key even
        // when the (months, days, ns) triples differ.
        let iv = PgInterval {
            months: 14,
            days: 3,
            ns: 14_706_000_000_000,
        };
        let row = vec![Value::Interval(iv)];
        let mut keys = Vec::new();
        for style in [
            IntervalStyle::Postgres,
            IntervalStyle::SqlStandard,
            IntervalStyle::Iso8601,
            IntervalStyle::PostgresVerbose,
        ] {
            let _g = enter_interval_style(style);
            keys.push(encode_key(&row, &[0]));
        }
        assert!(
            keys.windows(2).all(|w| w[0] == w[1]),
            "interval key bytes must not depend on intervalstyle: {keys:?}"
        );
        let other = vec![Value::Interval(PgInterval {
            months: 1,
            days: 30,
            ns: 0,
        })];
        let mon = vec![Value::Interval(PgInterval {
            months: 1,
            days: 0,
            ns: 0,
        })];
        assert_ne!(encode_key(&other, &[0]), encode_key(&mon, &[0]));
        // Why (changed after #282): '1 mon + 30 days' (60d total) vs
        // '1 mon' (30d) still differ above, but '1 mon' and '30 days'
        // compare equal in PostgreSQL, so their keys must now match
        // (before #282 distinct triples gave distinct keys).
        let days30 = vec![Value::Interval(PgInterval {
            months: 0,
            days: 30,
            ns: 0,
        })];
        assert_eq!(encode_key(&days30, &[0]), encode_key(&mon, &[0]));
        assert!(values_equal(&mon[0], &days30[0]));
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

    #[test]
    fn pk_index_batch_check_insert_remove_and_bounds() {
        let idx = PkIndex::with_limits(3, 1024);
        let names = vec!["id".to_string()];
        let k = |n: i64| encode_key(&[Value::Long(n)], &[0]);
        // Happy path + within-batch duplicate detection.
        idx.check_batch(&[k(1), k(2)], "t", &names, "t_pkey")
            .unwrap();
        assert!(matches!(
            idx.check_batch(&[k(1), k(1)], "t", &names, "t_pkey"),
            Err(Error::UniqueViolation(_))
        ));
        idx.insert_keys(&[k(1), k(2)]);
        assert!(idx.contains(&k(1)) && idx.contains(&k(2)));
        // Existing key check + idempotent re-insert.
        assert!(matches!(
            idx.check_batch(&[k(1)], "t", &names, "my_pk"),
            Err(Error::UniqueViolation(ref m)) if m.contains("my_pk")
        ));
        idx.insert_keys(&[k(1)]);
        assert_eq!(idx.len(), 2);
        // Count bound: 2 present + 2 fresh > 3 → clear error, index unchanged.
        assert!(matches!(
            idx.check_batch(&[k(3), k(4)], "t", &names, "t_pkey"),
            Err(Error::PkIndexLimit(_))
        ));
        assert!(!idx.contains(&k(3)));
        // Remove frees budget.
        idx.remove_keys(&[k(1), k(99)]);
        assert!(!idx.contains(&k(1)));
        idx.check_batch(&[k(3), k(4)], "t", &names, "t_pkey")
            .unwrap();
        // Byte bound.
        let tiny = PkIndex::with_limits(100, 4);
        assert!(matches!(
            tiny.check_batch(&[k(1)], "t", &names, "t_pkey"),
            Err(Error::PkIndexLimit(_))
        ));
        // Rebuild over bound degrades to overflow, never panics.
        let over: std::collections::HashSet<Vec<u8>> = (0..4).map(k).collect();
        idx.replace(over);
        assert!(idx.is_overflowed());
        assert_eq!(idx.len(), 0);
        idx.replace(Default::default());
        assert!(!idx.is_overflowed());
    }

    #[test]
    fn record_capture_buffers_flattens_and_discards() {
        use crate::repl::record::RecordKind;
        assert!(!capture_active());
        capture_begin();
        assert!(capture_active());
        capture_push(RecordKind::Noop);
        capture_push(RecordKind::Batch {
            entries: vec![RecordKind::Noop, RecordKind::Noop],
        });
        let taken = capture_take();
        assert_eq!(taken.records.len(), 3);
        assert!(!capture_active());
        capture_begin();
        capture_push(RecordKind::Noop);
        capture_discard();
        assert!(!capture_active());
        assert!(capture_take().records.is_empty());
    }
}
