//! Task N4b (design the numeric-types design notes §10.6, decision D8): the
//! `nextval` / `currval` / `setval` SQL functions.
//!
//! These functions need engine state (the durable sequence allocator, the
//! leader's WAL lock and a session-local `currval`), which the per-row
//! scalar-expression evaluator does not have. They are therefore resolved
//! *after parsing* and replaced by integer literals with the same
//! post-order AST walker the parameter-substitution path uses
//! (`pg_compat::walk_statement_mut`). Everything else — SELECT projections,
//! INSERT `VALUES` rows, column lists, expressions such as `nextval('s')+1`
//! — then flows through the ordinary planner/executor unchanged, including
//! the leader's locked commit path that logs pending `SeqAlloc`/`SeqSetVal`
//! records in the same batch as the rows that consume them.
//!
//! A sequence call is evaluated once per call *site* (like `now()`), not
//! once per row of a multi-row scan: `SELECT nextval('s')` returns one new
//! value; `SELECT nextval('s') FROM t` returns that value for every row.
//! This is a documented deviation from row-by-row PostgreSQL evaluation.

use sqlparser::ast as sast;

use crate::error::{Error, Result};
use crate::types::ColumnType;
use crate::Engine;

/// Replace every sequence-function call in `stmt` with its computed integer
/// result. Returns whether any call was found (the caller uses this to
/// decide whether a standalone SELECT needs a WAL flush for its pending
/// sequence operations).
pub(crate) fn rewrite(
    engine: &Engine,
    stmt: &mut sast::Statement,
    session_id: u64,
) -> Result<bool> {
    let per_row = match stmt {
        sast::Statement::Query(query) => reads_rows(query),
        sast::Statement::Insert(insert) => insert.source.as_deref().is_some_and(reads_rows),
        _ => false,
    };
    let mut visitor = Visitor {
        per_row,
        engine,
        session_id,
        touched: false,
        leader_checked: false,
    };
    super::pg_compat::walk_statement_mut(stmt, &mut |expr| visitor.visit(expr))?;
    Ok(visitor.touched)
}

/// `CAST(<value> AS BIGINT)`: sequence functions return bigint in
/// PostgreSQL, and the cast pins that type — a bare small integer
/// literal would otherwise be typed `integer`.
fn seq_value_expr(value: i64) -> sast::Expr {
    sast::Expr::Cast {
        kind: sast::CastKind::DoubleColon,
        expr: Box::new(sast::Expr::Value(
            sast::Value::Number(value.to_string(), false).into(),
        )),
        data_type: sast::DataType::BigInt(None),
        format: None,
    }
}

/// Plan-only (`Engine::prepare_typed`, issued by pgwire Describe) must not
/// allocate: replace sequence calls with a Long literal of the right type
/// so the statement plans, leaving `currval` and the allocator untouched.
pub(crate) fn rewrite_plan_only(stmt: &mut sast::Statement) -> Result<()> {
    super::pg_compat::walk_statement_mut(stmt, &mut |expr| {
        let sast::Expr::Function(f) = expr else {
            return Ok(());
        };
        let is_sequence = f
            .name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .is_some_and(|ident| {
                matches!(
                    ident.value.to_ascii_lowercase().as_str(),
                    "nextval" | "currval" | "setval" | "lastval"
                )
            });
        if is_sequence {
            *expr = seq_value_expr(1);
        }
        Ok(())
    })
}

/// Whether the query produces rows from a FROM clause, where a call
/// would have to be evaluated for each row.
fn reads_rows(query: &sast::Query) -> bool {
    fn body(expr: &sast::SetExpr) -> bool {
        match expr {
            sast::SetExpr::Select(select) => !select.from.is_empty(),
            sast::SetExpr::Query(query) => reads_rows(query),
            sast::SetExpr::SetOperation { left, right, .. } => body(left) || body(right),
            _ => false,
        }
    }
    body(&query.body)
}

struct Visitor<'a> {
    per_row: bool,
    engine: &'a Engine,
    session_id: u64,
    touched: bool,
    leader_checked: bool,
}

impl Visitor<'_> {
    fn visit(&mut self, expr: &mut sast::Expr) -> Result<()> {
        let sast::Expr::Function(f) = expr else {
            return Ok(());
        };
        let name = match f.name.0.last().and_then(|part| part.as_ident()) {
            Some(ident) => ident.value.to_ascii_lowercase(),
            None => return Ok(()),
        };
        if !matches!(name.as_str(), "nextval" | "currval" | "setval" | "lastval") {
            return Ok(());
        }
        let args: Vec<&sast::Expr> = match &f.args {
            sast::FunctionArguments::List(list) => {
                let plain: Vec<&sast::Expr> = list
                    .args
                    .iter()
                    .filter_map(|a| match a {
                        sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => Some(e),
                        _ => None,
                    })
                    .collect();
                if plain.len() != list.args.len() {
                    return Err(Error::TypeError(format!(
                        "function {name} expects plain literal arguments"
                    )));
                }
                plain
            }
            _ => {
                return Err(Error::TypeError(format!(
                    "function {name} expects literal arguments"
                )))
            }
        };
        // A call is replaced by one value before the statement runs, which
        // would hand the same number to every row.
        if self.per_row && name != "currval" && name != "lastval" {
            return Err(Error::Unsupported(format!(
                "{name} in a query with a FROM clause is not supported yet"
            )));
        }
        self.touched = true;
        let value = match name.as_str() {
            "nextval" => {
                if args.len() != 1 {
                    return Err(type_error_count("nextval", 1, args.len()));
                }
                self.check_leader()?;
                let (seq_id, ty, def) = resolve_full(self.engine, args[0])?;
                self.check_seq_priv(&def, "nextval")?;
                let raw = self.engine.sequences().next_value(seq_id, ty)?;
                display_value(raw, &def)
            }
            "currval" => {
                if args.len() != 1 {
                    return Err(type_error_count("currval", 1, args.len()));
                }
                let (seq_id, _, def) = resolve_full(self.engine, args[0])?;
                self.check_seq_priv(&def, "currval")?;
                let raw = match self.engine.sequences().currval(seq_id, self.session_id) {
                    Ok(v) => v,
                    Err(Error::SeqUndefined(_)) => {
                        // PostgreSQL names the sequence (quoted) in the
                        // 55000 message; the allocator only knows its id.
                        let display = literal_string(args[0])
                            .map(|raw_name| {
                                raw_name
                                    .trim()
                                    .rsplit('.')
                                    .next()
                                    .unwrap_or(&raw_name)
                                    .trim_matches('"')
                                    .to_ascii_lowercase()
                            })
                            .unwrap_or_else(|| format!("sequence_{seq_id}"));
                        return Err(Error::SeqUndefined(format!("\"{display}\"")));
                    }
                    Err(e) => return Err(e),
                };
                display_value(raw, &def)
            }
            "lastval" => {
                if !args.is_empty() {
                    return Err(type_error_count("lastval", 0, args.len()));
                }
                let (seq_id, raw) = self
                    .engine
                    .sequences()
                    .session_lastval(self.session_id)
                    .ok_or(Error::LastvalUndefined)?;
                // #177 belt-and-braces: a dropped standalone sequence
                // (or a serial sequence whose table is gone) no longer
                // exists in the catalog, so lastval is undefined even
                // if this session's allocator state was not invalidated
                // (e.g. a catalog-only DROP SEQUENCE apply on a
                // follower). PG raises 55000 in both cases.
                if def_for_id(self.engine, seq_id).is_none()
                    && !serial_seq_exists(self.engine, seq_id)
                {
                    return Err(Error::LastvalUndefined);
                }
                display_value(raw, &def_for_id(self.engine, seq_id))
            }
            "setval" => {
                if !(2..=3).contains(&args.len()) {
                    return Err(Error::TypeError(format!(
                        "function setval expects 2..=3 arguments, got {}",
                        args.len()
                    )));
                }
                self.check_leader()?;
                let (seq_id, ty, def) = resolve_full(self.engine, args[0])?;
                self.check_seq_priv(&def, "setval")?;
                let value = literal_i64(args[1]).ok_or_else(|| {
                    Error::TypeError("setval value must be an integer literal".into())
                })?;
                let is_called = match args.get(2) {
                    None => true, // PG default
                    Some(arg) => literal_bool(arg).ok_or_else(|| {
                        Error::TypeError("setval is_called must be a boolean literal".into())
                    })?,
                };
                match &def {
                    Some(d) => {
                        let raw = raw_value(value, d)?;
                        self.engine
                            .sequences()
                            .set_value(seq_id, raw, is_called, ty)?;
                        value
                    }
                    None => self
                        .engine
                        .sequences()
                        .set_value(seq_id, value, is_called, ty)?,
                }
            }
            _ => unreachable!(),
        };
        *expr = seq_value_expr(value);
        Ok(())
    }

    /// `nextval` and `setval` are writes even inside `SELECT`: a follower
    /// must never hand out a value the log did not allocate (design §18).
    /// Raft mode is refused today, as for serial columns; keep that.
    fn check_leader(&mut self) -> Result<()> {
        if self.leader_checked {
            return Ok(());
        }
        if let Some(state) = self.engine.replication() {
            if state.is_raft_mode() {
                return Err(Error::Unsupported(
                    "sequence functions are not supported in Raft mode; use standalone or manual replication".into(),
                ));
            }
            if !state.is_write_allowed() {
                return Err(state.read_only_error());
            }
        }
        self.leader_checked = true;
        Ok(())
    }

    /// Privilege gate for standalone sequences only (serial-column
    /// sequences keep the INSERT-privilege behaviour, where the
    /// default fires inside an authorized INSERT).
    fn check_seq_priv(
        &self,
        def: &Option<crate::sql::roles::SequenceDef>,
        kind: &str,
    ) -> Result<()> {
        if let Some(d) = def {
            let ident = self.engine.identity_for_session(self.session_id);
            self.engine
                .check_sequence_privilege(&ident, &d.name, kind)?;
        }
        Ok(())
    }
}

/// Map an allocator (raw, unit-step) value to the value a standalone
/// sequence with START/INCREMENT displays.
fn display_value(raw: i64, def: &Option<crate::sql::roles::SequenceDef>) -> i64 {
    match def {
        Some(d) if d.increment != 1 => d
            .start
            .saturating_add(raw.saturating_sub(d.start).saturating_mul(d.increment)),
        _ => raw,
    }
}

/// Inverse of [`display_value`] for `setval`: the displayed value
/// must lie on the sequence's arithmetic grid.
fn raw_value(displayed: i64, d: &crate::sql::roles::SequenceDef) -> Result<i64> {
    if d.increment == 1 {
        return Ok(displayed);
    }
    let diff = displayed.checked_sub(d.start).ok_or_else(|| {
        Error::InvalidParameterValue(format!(
            "setval: value {displayed} is out of range for sequence \"{}\"",
            d.name
        ))
    })?;
    if diff % d.increment != 0 {
        return Err(Error::InvalidParameterValue(format!(
            "setval: value {displayed} is not congruent to the start of sequence \"{}\" modulo its increment {}",
            d.name, d.increment
        )));
    }
    Ok(d.start + diff / d.increment)
}

fn type_error_count(name: &str, expected: usize, got: usize) -> Error {
    Error::TypeError(format!(
        "function {name} expects {expected} argument(s), got {got}"
    ))
}

fn literal_i64(expr: &sast::Expr) -> Option<i64> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Number(text, _) => text.trim().parse::<i64>().ok(),
            sast::Value::SingleQuotedString(text) => text.trim().parse::<i64>().ok(),
            _ => None,
        },
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr,
            ..
        } => literal_i64(expr).and_then(|v| v.checked_neg()),
        sast::Expr::Nested(inner) => literal_i64(inner),
        _ => None,
    }
}

fn literal_bool(expr: &sast::Expr) -> Option<bool> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Boolean(b) => Some(*b),
            sast::Value::Number(text, _) => match text.trim() {
                "0" => Some(false),
                "1" => Some(true),
                _ => None,
            },
            sast::Value::SingleQuotedString(text) => {
                match text.trim().to_ascii_lowercase().as_str() {
                    "f" | "false" | "0" => Some(false),
                    "t" | "true" | "1" => Some(true),
                    _ => None,
                }
            }
            _ => None,
        },
        sast::Expr::Nested(inner) => literal_bool(inner),
        _ => None,
    }
}

fn literal_string(expr: &sast::Expr) -> Option<String> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::SingleQuotedString(s) | sast::Value::DoubleQuotedString(s) => {
                Some(s.clone())
            }
            sast::Value::DollarQuotedString(d) => Some(d.value.clone()),
            other => other.clone().into_string(),
        },
        sast::Expr::Nested(inner) => literal_string(inner),
        _ => None,
    }
}

/// Resolve a sequence name to its numeric id and integer width.
///
/// Serial sequences are identified by a stable numeric id; the
/// PostgreSQL-conventional name `<table>_<column>_seq` is derived for
/// display (design §10.2, decision D13). We accept both that name (the one
/// `pg_get_serial_sequence` returns) and the `sequence_<id>` spelling the
/// catalogs render. Schema qualification and casing are normalised as
/// PostgreSQL normalises unquoted identifiers.
fn resolve_full(
    engine: &Engine,
    expr: &sast::Expr,
) -> Result<(u64, ColumnType, Option<crate::sql::roles::SequenceDef>)> {
    let raw = literal_string(expr)
        .ok_or_else(|| Error::TypeError("sequence name must be a string literal".into()))?;
    let name = raw
        .trim()
        .rsplit('.')
        .next()
        .unwrap_or(&raw)
        .trim_matches('"')
        .to_ascii_lowercase();

    // Standalone CREATE SEQUENCE registry (role catalog).
    {
        let cat = engine.roles_snapshot_arc();
        if let Some(def) = cat.sequences.get(&name) {
            return Ok((def.id, ColumnType::Long, Some(def.clone())));
        }
        if let Some(id_text) = name.strip_prefix("sequence_") {
            if let Ok(id) = id_text.parse::<u64>() {
                if let Some(def) = cat.sequences.values().find(|d| d.id == id) {
                    return Ok((def.id, ColumnType::Long, Some(def.clone())));
                }
            }
        }
    }

    if let Some(id_text) = name.strip_prefix("sequence_") {
        if let Ok(id) = id_text.parse::<u64>() {
            return Ok((id, type_for_id(engine, id), None));
        }
    }
    let catalog = engine.catalog();
    let guard = catalog
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for handle in guard.values() {
        for def in handle.schema() {
            let Some(&crate::types::ColumnDefault::NextVal(id)) = def.default.as_ref() else {
                continue;
            };
            if format!("{}_{}_seq", handle.name(), def.name).eq_ignore_ascii_case(&name) {
                return Ok((id, def.ty, None));
            }
        }
    }
    drop(guard);
    Err(Error::TableNotFound(format!("sequence \"{name}\"")))
}

/// Two-tuple sequence resolution for callers that only need the id
/// and width (DEFAULT `nextval('<seq>')` classification in plan.rs).
pub(crate) fn resolve(engine: &Engine, expr: &sast::Expr) -> Result<(u64, ColumnType)> {
    resolve_full(engine, expr).map(|(id, ty, _)| (id, ty))
}

/// Standalone-sequence definition by numeric id (for `lastval`'s
/// display mapping); `None` for serial-column sequences (unit step).
fn def_for_id(engine: &Engine, seq_id: u64) -> Option<crate::sql::roles::SequenceDef> {
    let cat = engine.roles_snapshot_arc();
    cat.sequences.values().find(|d| d.id == seq_id).cloned()
}

/// Whether a live column default still references sequence `id`
/// (a serial column's implicit sequence; standalone sequences are
/// covered by [`def_for_id`]).
fn serial_seq_exists(engine: &Engine, id: u64) -> bool {
    let catalog = engine.catalog();
    let guard = catalog
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.values().any(|handle| {
        handle.schema().iter().any(|def| {
            matches!(
                def.default.as_ref(),
                Some(crate::types::ColumnDefault::NextVal(found)) if *found == id
            )
        })
    })
}

fn type_for_id(engine: &Engine, id: u64) -> ColumnType {
    let catalog = engine.catalog();
    let guard = catalog
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for handle in guard.values() {
        for def in handle.schema() {
            if matches!(
                def.default.as_ref(),
                Some(crate::types::ColumnDefault::NextVal(found)) if *found == id
            ) {
                return def.ty;
            }
        }
    }
    ColumnType::Long
}

/// Flush any sequence operations a standalone SELECT left pending (there is
/// no INSERT commit path to carry them). Standalone engines have no WAL:
/// `.seq` was already fsynced before each value was handed out.
pub(crate) fn flush_pending(engine: &Engine) -> Result<()> {
    if engine.sequences().pending().is_empty() {
        return Ok(());
    }
    if let Some(state) = engine.replication() {
        engine.init_replication()?;
        if state.wal().is_some() {
            engine.log_and_apply(crate::repl::record::RecordKind::Noop)?;
        }
    }
    Ok(())
}
