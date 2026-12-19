//! Table-valued functions, set-returning functions in the SELECT list,
//! correlated-subquery decorrelation, and `ANY`/`ALL` subqueries.
//!
//! Everything here is an AST-to-AST rewrite that runs in
//! [`super::pg_compat::rewrite_statement`] before planning, so the
//! planner, executor, Describe path and the extended protocol all see
//! (and type) the rewritten statement. No planner/executor shapes are
//! added: the rewrites lower onto derived tables, `LEFT JOIN`s,
//! aggregates and uncorrelated scalar subqueries that already exist.
//!
//! # Table-valued functions in FROM
//!
//! `generate_series` (integer and timestamp/date forms) and `unnest`
//! with constant arguments become a derived table of `SELECT` literals
//! (`UNION ALL`, balanced). Date bounds follow PostgreSQL: they are
//! cast to `timestamp`, and the step may be a calendar interval
//! (`1 month` clamps the day exactly as PostgreSQL's timestamp +
//! interval does, applied iteratively). `WITH ORDINALITY` adds the
//! 1-based `bigint` ordinality column. A `LATERAL` marker on a TVF
//! whose arguments are constant is dropped (it cross-joins exactly as
//! PostgreSQL defines it); a `LATERAL` whose arguments reference
//! preceding FROM items is refused by the planner (see below).
//!
//! Memory bound: the row count is computed (with `i128` span math)
//! *before* any row is built. A spine whose estimated size exceeds the
//! statement memory limit, or a hard cap on expansion rows, is refused
//! with [`Error::ResultTooLarge`] (SQLSTATE `53200`) — never allocated.
//! A zero step is a [`Error::TypeError`], as in PostgreSQL. A `NULL`
//! bound yields zero rows of the correctly typed empty result.
//! Non-constant arguments (column references, functions the constant
//! folder does not know) are left untouched: the legacy integer-series
//! rewrite in `pg_compat` may still take them, and anything else is
//! refused by the planner with its usual Unsupported error.
//!
//! # Set-returning functions in the SELECT list
//!
//! A single constant `generate_series(...)` / `unnest(ARRAY[...])` in
//! the projection is moved to a cross-joined derived table and the
//! call is replaced by a column reference. This matches PostgreSQL's
//! row expansion for the (only) sane single-SRF shape. Multiple SRFs,
//! SRFs depending on row columns, and SRFs in grouped queries are
//! refused (explicit errors) rather than expanded incorrectly.
//!
//! # Correlated subqueries (decorrelation)
//!
//! Only shapes that are *exactly* equivalent to a join are rewritten;
//! everything else stays refused (`Unsupported: correlated
//! subqueries`). The correlated conjuncts must be equalities between
//! an inner expression and an outer expression (plus inner-only and
//! outer-only conjuncts; mixed or non-equality outer references bail):
//!
//! * `EXISTS` / `NOT EXISTS`: the derived table is
//!   `SELECT DISTINCT <inner equality exprs>, 1 FROM <inner> WHERE
//!   <inner-only conjuncts>` — at most one derived row can match any
//!   outer row, so the `LEFT JOIN` never multiplies rows, including
//!   with NULL keys (they simply never match, as in PostgreSQL).
//! * Scalar subquery whose projection contains aggregates (e.g.
//!   `(SELECT max(bid) FROM quotes q WHERE q.sym = t.sym)`): the
//!   derived table groups by the equality keys, so there is exactly
//!   one row per key. A bare `count(...)` projection is coalesced to
//!   `0` when no group matches (PostgreSQL's empty-set aggregate).
//!   Non-aggregate scalar subqueries without `LIMIT` are rewritten
//!   with a per-key `count(*)` guard (see `plan_scalar_cardinality`):
//!   zero rows -> NULL, one row -> its value, more -> PostgreSQL's
//!   cardinality error (21000) raised by a `CASE` arm.
//! * `x [NOT] IN (SELECT ...)` and the equivalent `= ANY` /
//!   `<> ALL` forms in a top-level `WHERE` conjunct: `IN` becomes an
//!   existence join whose `ON` also equates the value column (at most
//!   one distinct row can match). `NOT IN` uses two joins (an equality
//!   marker and a per-key `has-null` aggregate) and reproduces
//!   PostgreSQL's three-valued logic for filtering.
//! * `x <op> ANY/ALL (SELECT ...)` with an ordering operator or
//!   `<> ANY` / `= ALL`: the derived table carries per-key
//!   `min`/`max`/`count(*)`/`count(v)` summaries and the comparison
//!   becomes an exactly-equivalent `CASE` (see `any_all_case`).
//!   `= ANY` / `<> ALL` in general positions are refused when
//!   correlated (min/max summaries cannot decide equality membership).
//! * Non-aggregate scalar subqueries with `LIMIT 1` (any offset): a
//!   `row_number()` window partitioned by the correlation keys
//!   (hash-join decorrelation). The as-of shapes become genuine ASOF
//!   joins against a derived table (see `plan_scalar_limit1`):
//!   preceding `q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1` and following
//!   (reverse as-of) `q.ts >= t.ts ORDER BY q.ts ASC LIMIT 1`.
//!   `LIMIT n > 1` is *not* a first-row lookup: as in PostgreSQL a
//!   scalar subquery returning more than one row raises `21000`, so
//!   it is handled by the cardinality planner (`plan_scalar_cardinality`)
//!   with or without an ORDER BY.
//! * `EXISTS` accepts a *single* mixed comparison conjunct
//!   (`q.bid > t.px`, `q.bid <> t.px`): the inner side is aggregated
//!   extremally per key and the comparison moves to the join `ON`.
//!   Two or more non-equality mixed conjuncts cannot be decided from
//!   independent per-column extrema (different inner rows could satisfy
//!   each one), so they are refused with `0A000` rather than answering
//!   wrongly.
//! * Correlated subqueries in `HAVING`, `ORDER BY` and inner
//!   `JOIN ... ON` decorrelate like the SELECT-list/WHERE positions
//!   (grouped outer selects require the correlation keys in
//!   `GROUP BY`). For a `JOIN ON`, the decorrelated conjunct moves
//!   to `WHERE` (exact for inner joins; outer-join ON conditions
//!   keep their refusal).
//! * `LATERAL` derived tables referencing preceding FROM items
//!   become decorrelated joins (comma and `JOIN` laterals are inner
//!   joins on the keys; `LEFT JOIN LATERAL` stays a left join),
//!   including per-row `ORDER BY ... LIMIT` via the same window
//!   ranking (see `plan_lateral_derived`). An ungrouped aggregate
//!   projection is the exception: it always yields exactly one row
//!   even over an empty group, so the decorrelated join is a LEFT join
//!   and a bare `count(...)` is coalesced to `0` on the null-extended
//!   row.
//!
//! The pg_compat catalog-only rewrite that remains after this pass
//! keeps its older, uniqueness-assuming behaviour for virtual-catalog
//! describe queries only.
//!
//! # ANY/ALL without correlation
//!
//! `x = ANY (SELECT ...)` becomes `x IN (SELECT ...)` and
//! `x <> ALL (SELECT ...)` becomes `x NOT IN (SELECT ...)` — exactly
//! PostgreSQL's semantics, executed by the existing uncorrelated
//! subquery machinery. The other operators become the same `CASE`
//! over uncorrelated scalar-subquery summaries
//! (`min`/`max`/`count(*)`/`count(v)`), each evaluated once by the
//! executor's subquery-to-literal rewrite.
//!
//! # `count(DISTINCT (a, b, ...))`
//!
//! In an ungrouped aggregate select this becomes a scalar
//! `(SELECT count(*) FROM (SELECT DISTINCT a, b, ... FROM ...
//! WHERE ... AND NOT (all elements NULL)))`: `DISTINCT` provides
//! PostgreSQL's null-extended tuple dedup and the all-NULL guard
//! reproduces the null-row skip. Grouped selects keep the planner's
//! refusal (a per-group version would need alias-renaming
//! correlation and is deliberately not guessed at).

use std::collections::HashSet;

use sqlparser::ast as sast;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::error::{Error, Result};

use super::expr::AggFunc;
use super::pg_compat::{
    corr_aliases_of_twj, corr_and_of, corr_refs, corr_split_and, parse_interval_ns,
    text_refs_alias, walk_expr_mut, walk_expr_read,
};
use super::value::{
    civil_from_days, days_from_civil, format_date_ns, format_timestamp_ns, format_timestamptz_ns,
    parse_date_ns, parse_timestamp_ns, parse_timestamptz_ns, NS_PER_DAY,
};

/// Hard cap on rows a single TVF/SRF expansion may materialise, on top
/// of the per-statement memory estimate in [`check_points`].
const MAX_TVF_POINTS: u128 = 100_000;
/// Conservative per-row byte estimate for an expansion (AST nodes plus
/// the materialised relation row and its executor overhead).
const TVF_ROW_BYTES: u128 = 256;

/// Rewrite one statement (see module docs). Called from
/// `pg_compat::rewrite_statement` before the legacy rewrites.
pub(crate) fn rewrite(engine: &crate::Engine, stmt: &mut sast::Statement) -> Result<()> {
    // Limits-batch: honour the session override (`SET
    // esuyo_query_memory_limit`, including 0 = unlimited) exactly
    // like the execution guards, instead of always using the engine
    // default. `effective_limit` mirrors `QueryGuard::enter`.
    let rw = Rewriter {
        memory_limit: super::mem_budget::effective_limit(engine.options().query_memory_limit_bytes),
    };
    let result = match stmt {
        sast::Statement::Query(q) => rw.process_query(q, &HashSet::new()),
        sast::Statement::Insert(ins) => match &mut ins.source {
            Some(src) => rw.process_query(src, &HashSet::new()),
            None => Ok(()),
        },
        sast::Statement::CreateTable(ct) => match &mut ct.query {
            Some(q) => rw.process_query(q, &HashSet::new()),
            None => Ok(()),
        },
        _ => Ok(()),
    };
    result.and_then(|()| check_skip_level_stmt(stmt))
}

struct Rewriter {
    memory_limit: u64,
}

// ---------------------------------------------------------------------------
// Small AST constructors
// ---------------------------------------------------------------------------

fn ident(s: &str) -> sast::Ident {
    sast::Ident::new(s.to_string())
}

fn obj_last(name: &sast::ObjectName) -> String {
    match name.0.last() {
        Some(sast::ObjectNamePart::Identifier(id)) => id.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

fn compound(qual: &str, col: &str) -> sast::Expr {
    sast::Expr::CompoundIdentifier(vec![ident(qual), ident(col)])
}

fn mk_call(fname: &str, args: Vec<sast::Expr>) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(fname))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: args
                .into_iter()
                .map(|a| sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

fn binop(l: sast::Expr, op: sast::BinaryOperator, r: sast::Expr) -> sast::Expr {
    sast::Expr::BinaryOp {
        left: Box::new(l),
        op,
        right: Box::new(r),
    }
}

fn bool_lit(b: bool) -> sast::Expr {
    sast::Expr::Value(sast::Value::Boolean(b).into())
}

fn null_lit() -> sast::Expr {
    sast::Expr::Value(sast::Value::Null.into())
}

fn long_lit(v: i64) -> sast::Expr {
    sast::Expr::Value(sast::Value::Number(v.to_string(), false).into())
}

fn is_null(e: sast::Expr) -> sast::Expr {
    sast::Expr::IsNull(Box::new(e))
}

fn is_not_null(e: sast::Expr) -> sast::Expr {
    sast::Expr::IsNotNull(Box::new(e))
}

fn and2(l: sast::Expr, r: sast::Expr) -> sast::Expr {
    binop(l, sast::BinaryOperator::And, r)
}

/// If an `_pg_expandarray` argument is a catalog key vector reference,
/// return `(oid column on the owner, owner alias)`. `indkey` lives on
/// `pg_index` (keyed by `indexrelid`); `conkey` on `pg_constraint` (keyed
/// by `oid`). `_key_columns` stores one row per key column under that oid.
fn expandarray_key_arg(arg: &sast::Expr) -> Option<(String, String)> {
    let parts: Vec<String> = match arg {
        sast::Expr::Nested(inner) => return expandarray_key_arg(inner),
        sast::Expr::CompoundIdentifier(ids) => {
            ids.iter().map(|i| i.value.to_ascii_lowercase()).collect()
        }
        sast::Expr::Identifier(id) => vec![id.value.to_ascii_lowercase()],
        _ => return None,
    };
    let col = parts.last()?;
    let oid_col = match col.as_str() {
        "indkey" => "indexrelid",
        "conkey" => "oid",
        _ => return None,
    };
    if parts.len() < 2 {
        return None;
    }
    Some((oid_col.to_string(), parts[parts.len() - 2].clone()))
}

/// True when `e` is a call to `_pg_expandarray` (possibly wrapped in
/// nested parentheses).
fn is_expandarray_call(e: &sast::Expr) -> bool {
    match e {
        sast::Expr::Nested(inner) => is_expandarray_call(inner),
        sast::Expr::CompoundFieldAccess { root, .. } => is_expandarray_call(root),
        sast::Expr::Function(f) => obj_last(&f.name) == "_pg_expandarray" && f.over.is_none(),
        _ => false,
    }
}

/// Unwrap parentheses so a `Nested(Function(_pg_expandarray))` root can be
/// inspected as a plain call.
fn unwrap_nested(e: &sast::Expr) -> &sast::Expr {
    match e {
        sast::Expr::Nested(inner) => unwrap_nested(inner),
        other => other,
    }
}

fn dot_field(e: &sast::Expr) -> String {
    match e {
        sast::Expr::Nested(inner) => dot_field(inner),
        sast::Expr::Identifier(id) => id.value.to_ascii_lowercase(),
        sast::Expr::Value(v) => v.value.clone().into_string().unwrap_or_default(),
        _ => String::new(),
    }
}

fn or2(l: sast::Expr, r: sast::Expr) -> sast::Expr {
    binop(l, sast::BinaryOperator::Or, r)
}

fn call(name: &str, args: Vec<sast::Expr>) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(name))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: args
                .into_iter()
                .map(|e| sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)))
                .collect(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

fn call_count_star() -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident("count"))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: vec![sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)],
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

fn case_expr(whens: Vec<(sast::Expr, sast::Expr)>, else_expr: sast::Expr) -> sast::Expr {
    sast::Expr::Case {
        case_token: sast::helpers::attached_token::AttachedToken::empty(),
        end_token: sast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: whens
            .into_iter()
            .map(|(condition, result)| sast::CaseWhen { condition, result })
            .collect(),
        else_result: Some(Box::new(else_expr)),
    }
}

fn cast_null(dt: sast::DataType) -> sast::Expr {
    sast::Expr::Cast {
        kind: sast::CastKind::DoubleColon,
        expr: Box::new(null_lit()),
        data_type: dt,
        format: None,
    }
}

fn cast_to(e: sast::Expr, dt: sast::DataType) -> sast::Expr {
    sast::Expr::Cast {
        kind: sast::CastKind::DoubleColon,
        expr: Box::new(e),
        data_type: dt,
        format: None,
    }
}

fn dt_is_int4() -> sast::DataType {
    sast::DataType::Int(None)
}

fn dt_is_int8() -> sast::DataType {
    sast::DataType::Int8(None)
}

fn dt_timestamp() -> sast::DataType {
    sast::DataType::Timestamp(None, sast::TimezoneInfo::None)
}

fn dt_timestamptz() -> sast::DataType {
    sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone)
}

/// A projection item `expr AS alias`.
fn proj_as(expr: sast::Expr, alias: &str) -> sast::SelectItem {
    sast::SelectItem::ExprWithAlias {
        expr,
        alias: ident(alias),
    }
}

/// Strip `(...)` nesting.
fn strip_nested(e: &sast::Expr) -> &sast::Expr {
    match e {
        sast::Expr::Nested(inner) => strip_nested(inner),
        other => other,
    }
}

/// The query inside an `Expr::Subquery` (through `Nested`), if any.
fn as_subquery(e: &sast::Expr) -> Option<&sast::Query> {
    match e {
        sast::Expr::Nested(inner) => as_subquery(inner),
        sast::Expr::Subquery(q) => Some(q.as_ref()),
        _ => None,
    }
}

/// Function arguments of a plain `name(args...)` call, if it has the
/// simple argument-list shape.
fn call_args(e: &sast::Expr) -> Option<(String, Vec<sast::Expr>)> {
    let sast::Expr::Function(f) = e else {
        return None;
    };
    let sast::FunctionArguments::List(list) = &f.args else {
        return None;
    };
    if f.over.is_some() || !f.within_group.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(list.args.len());
    for a in &list.args {
        match a {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(x)) => out.push(x.clone()),
            _ => return None,
        }
    }
    Some((obj_last(&f.name), out))
}

/// Table-function arguments (`TableFunctionArgs`) as plain exprs.
fn table_fn_args(args: &[sast::FunctionArg]) -> Option<Vec<sast::Expr>> {
    let mut out = Vec::with_capacity(args.len());
    for a in args {
        match a {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(x)) => out.push(x.clone()),
            _ => return None,
        }
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// Constant folding (TVF arguments)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
struct IntervalVal {
    months: i64,
    /// Whole days (calendar part for TIMESTAMPTZ series steps:
    /// PostgreSQL adds an interval's day field on the zone wall
    /// clock, while its time part is absolute).
    days: i64,
    ns: i64,
}

#[derive(Debug, Clone, PartialEq)]
enum ConstVal {
    Null,
    /// `int4` marks plain integer literals that fit in `INTEGER`
    /// (PostgreSQL's `generate_series(int, int)` overload); explicit
    /// `::bigint` casts clear it.
    Long(i64, bool),
    Float(f64),
    Text(String),
    Bool(bool),
    Timestamp(i64),
    TimestampTz(i64),
    Date(i64),
    Interval(IntervalVal),
    Array(Vec<ConstVal>),
}

impl ConstVal {
    fn is_null(&self) -> bool {
        matches!(self, ConstVal::Null)
    }
    fn as_long(&self) -> Option<i64> {
        match self {
            ConstVal::Long(v, _) => Some(*v),
            _ => None,
        }
    }
    fn as_ts_ns(&self) -> Option<i64> {
        match self {
            ConstVal::Timestamp(ns) | ConstVal::TimestampTz(ns) | ConstVal::Date(ns) => Some(*ns),
            _ => None,
        }
    }
}

fn number_const(text: &str) -> Option<ConstVal> {
    if let Ok(v) = text.parse::<i64>() {
        return Some(ConstVal::Long(v, i32::try_from(v).is_ok()));
    }
    // Magnitude of i64::MIN (handled by the unary-minus caller) and
    // other out-of-range integers stay unfolded (left to fail later).
    if text.contains('.') || text.contains('e') || text.contains('E') {
        let f: f64 = text.parse().ok()?;
        if f.is_finite() {
            return Some(ConstVal::Float(f));
        }
    }
    None
}

/// Parse a PostgreSQL interval text into calendar months + fixed ns.
/// Month/quarter/year fields are accumulated as months (fractional
/// month fields are refused — PostgreSQL converts the fraction to
/// days, which we do not guess at); everything else delegates to
/// `pg_compat`'s fixed-length parser.
fn parse_interval_full(text: &str) -> Option<IntervalVal> {
    let lowered = text.trim().to_ascii_lowercase();
    let has_month_word = lowered.split(|c: char| !c.is_ascii_alphabetic()).any(|w| {
        matches!(
            w,
            "month" | "months" | "quarter" | "quarters" | "year" | "years"
        )
    });
    if !has_month_word || lowered.contains(':') {
        return parse_interval_ns(text).map(|ns| {
            // Split whole days out so TIMESTAMPTZ series steps add
            // them on the zone wall clock (a '25 hours' step becomes
            // 1 day + 1 hour here — indistinguishable in this path).
            let days = ns / NS_PER_DAY;
            IntervalVal {
                months: 0,
                days,
                ns: ns - days * NS_PER_DAY,
            }
        });
    }
    const SEC: i128 = 1_000_000_000;
    let unit_ns = |unit: &str| -> Option<i128> {
        Some(match unit {
            "us" | "µs" | "microsecond" | "microseconds" => 1_000,
            "ms" | "millisecond" | "milliseconds" => 1_000_000,
            "s" | "sec" | "secs" | "second" | "seconds" => SEC,
            "m" | "min" | "mins" | "minute" | "minutes" => 60 * SEC,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3_600 * SEC,
            "d" | "day" | "days" => 86_400 * SEC,
            "w" | "week" | "weeks" => 7 * 86_400 * SEC,
            _ => return None,
        })
    };
    let bytes = lowered.as_bytes();
    let mut months: i128 = 0;
    let mut days_acc: i128 = 0;
    let mut fixed: i128 = 0;
    let mut saw_any = false;
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let sign: i128 = if bytes[i] == b'-' {
            i += 1;
            -1
        } else if bytes[i] == b'+' {
            i += 1;
            1
        } else {
            1
        };
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let num_start = i;
        let mut seen_dot = false;
        while i < bytes.len() && (bytes[i].is_ascii_digit() || (bytes[i] == b'.' && !seen_dot)) {
            seen_dot = seen_dot || bytes[i] == b'.';
            i += 1;
        }
        if num_start == i {
            return None;
        }
        let num_text = &lowered[num_start..i];
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let unit_start = i;
        while i < bytes.len() {
            let c = lowered[i..].chars().next()?;
            if c.is_ascii_alphabetic() || c == 'µ' {
                i += c.len_utf8();
            } else {
                break;
            }
        }
        let unit = &lowered[unit_start..i];
        match unit {
            "month" | "months" | "quarter" | "quarters" | "year" | "years" => {
                if seen_dot {
                    return None;
                }
                let n: i128 = num_text.parse().ok()?;
                let mult: i128 = match unit {
                    "year" | "years" => 12,
                    "quarter" | "quarters" => 3,
                    _ => 1,
                };
                months += sign * n * mult;
            }
            "" => {
                let n: f64 = num_text.parse().ok()?;
                fixed += sign * (n * SEC as f64) as i128;
            }
            "d" | "day" | "days" | "w" | "week" | "weeks" if !seen_dot => {
                let n: i128 = num_text.parse().ok()?;
                let mult: i128 = if unit == "w" || unit.starts_with("week") {
                    7
                } else {
                    1
                };
                days_acc += sign * n * mult;
            }
            _ => {
                let n: f64 = num_text.parse().ok()?;
                fixed += sign * (n * unit_ns(unit)? as f64) as i128;
            }
        }
        saw_any = true;
    }
    if !saw_any {
        return None;
    }
    Some(IntervalVal {
        months: i64::try_from(months).ok()?,
        days: i64::try_from(days_acc).ok()?,
        ns: i64::try_from(fixed).ok()?,
    })
}

fn interval_const_text(text: &str) -> Option<ConstVal> {
    parse_interval_full(text).map(ConstVal::Interval)
}

fn eval_const(expr: &sast::Expr) -> Option<ConstVal> {
    match expr {
        sast::Expr::Nested(inner) => eval_const(inner),
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Number(text, _) => number_const(text),
            sast::Value::Boolean(b) => Some(ConstVal::Bool(*b)),
            sast::Value::Null => Some(ConstVal::Null),
            _ => v.clone().into_string().map(ConstVal::Text),
        },
        sast::Expr::TypedString(ts) => {
            let text = ts.value.clone().into_string()?;
            eval_typed_text(&ts.data_type.to_string(), &text)
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => eval_cast(eval_const(inner)?, data_type, inner),
        sast::Expr::UnaryOp { op, expr: inner } => {
            // i64::MIN arrives as -(9223372036854775808).
            if matches!(op, sast::UnaryOperator::Minus) {
                if let sast::Expr::Value(v) = strip_nested(inner) {
                    if let sast::Value::Number(text, _) = &v.value {
                        if let Ok(mag) = text.parse::<i128>() {
                            if let Ok(n) = i64::try_from(-mag) {
                                return Some(ConstVal::Long(n, i32::try_from(n).is_ok()));
                            }
                        }
                        // A float magnitude (`-0.5`) falls through to
                        // the generic negation below.
                        if !text.contains(['.', 'e', 'E']) {
                            return None;
                        }
                    }
                }
            }
            let v = eval_const(inner)?;
            match (op, &v) {
                (sast::UnaryOperator::Plus, _) => Some(v),
                (sast::UnaryOperator::Minus, ConstVal::Long(x, i4)) => {
                    x.checked_neg().map(|n| ConstVal::Long(n, *i4))
                }
                (sast::UnaryOperator::Minus, ConstVal::Float(f)) => Some(ConstVal::Float(-f)),
                (sast::UnaryOperator::Minus, ConstVal::Interval(iv)) => {
                    Some(ConstVal::Interval(IntervalVal {
                        months: iv.months.checked_neg()?,
                        days: iv.days.checked_neg()?,
                        ns: iv.ns.checked_neg()?,
                    }))
                }
                _ => None,
            }
        }
        sast::Expr::BinaryOp { left, op, right } => {
            eval_binary(eval_const(left)?, op.clone(), eval_const(right)?)
        }
        sast::Expr::Array(arr) => {
            let mut out = Vec::with_capacity(arr.elem.len());
            for e in &arr.elem {
                out.push(eval_const(e)?);
            }
            Some(ConstVal::Array(out))
        }
        sast::Expr::Interval(_) => {
            let shown = expr.to_string();
            let first = shown.find('\'')?;
            let last = shown.rfind('\'')?;
            if last <= first {
                return None;
            }
            interval_const_text(&shown[first + 1..last].replace("''", "'"))
        }
        _ => None,
    }
}

fn eval_typed_text(data_type: &str, text: &str) -> Option<ConstVal> {
    let head = data_type.to_ascii_uppercase();
    let head = head.rsplit('.').next().unwrap_or(&head).trim();
    if head.starts_with("TIMESTAMPTZ") || head.contains("WITH TIME ZONE") {
        // Offset-less text reads in the session zone.
        parse_timestamptz_ns(text, super::tz::current_zone())
            .ok()
            .map(ConstVal::TimestampTz)
    } else if head.starts_with("TIMESTAMP") {
        parse_timestamp_ns(text).ok().map(ConstVal::Timestamp)
    } else if head.starts_with("DATE") {
        parse_date_ns(text).ok().map(ConstVal::Date)
    } else if head.starts_with("INTERVAL") {
        interval_const_text(text)
    } else if head.starts_with("BIGINT") || head.starts_with("INT8") || head.starts_with("LONG") {
        text.parse::<i64>().ok().map(|v| ConstVal::Long(v, false))
    } else if head.starts_with("INT") || head.starts_with("INTEGER") || head.starts_with("SMALLINT")
    {
        text.parse::<i64>().ok().map(|v| ConstVal::Long(v, true))
    } else if head.starts_with("DOUBLE") || head.starts_with("FLOAT") || head.starts_with("REAL") {
        text.parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(ConstVal::Float)
    } else if head.starts_with("BOOL") {
        match text.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "on" | "1" => Some(ConstVal::Bool(true)),
            "false" | "f" | "no" | "off" | "0" => Some(ConstVal::Bool(false)),
            _ => None,
        }
    } else if head.starts_with("TEXT")
        || head.starts_with("VARCHAR")
        || head.starts_with("CHAR")
        || head.starts_with("CHARACTER")
    {
        Some(ConstVal::Text(text.to_string()))
    } else {
        None
    }
}

fn eval_cast(
    inner: ConstVal,
    data_type: &sast::DataType,
    inner_expr: &sast::Expr,
) -> Option<ConstVal> {
    // A cast of NULL is NULL whatever the target type (the int4/int8
    // flavour of a NULL series bound is recovered separately in
    // `gen_tvf_rows` from the cast spelling).
    if matches!(inner, ConstVal::Null) {
        return Some(ConstVal::Null);
    }
    let head_full = data_type.to_string().to_ascii_uppercase();
    let head = head_full
        .rsplit('.')
        .next()
        .unwrap_or(&head_full)
        .trim()
        .to_string();
    // Array casts: `ARRAY[...]::int[]`, `'{1,2}'::bigint[]`.
    if head.ends_with("[]") {
        return match &inner {
            ConstVal::Array(_) => {
                let _ = inner_expr;
                Some(inner)
            }
            ConstVal::Text(text) => parse_array_text_const(text).map(|elems| {
                // Keep the cast's element flavour: `::bigint[]`
                // elements stay int8 (not int4), `::double
                // precision[]` elements become floats.
                let elems = if head.contains("BIGINT") || head.contains("INT8") {
                    elems
                        .into_iter()
                        .map(|e| match e {
                            ConstVal::Long(v, _) => ConstVal::Long(v, false),
                            other => other,
                        })
                        .collect()
                } else if head.contains("DOUBLE") || head.contains("FLOAT8") {
                    elems
                        .into_iter()
                        .map(|e| match e {
                            ConstVal::Long(v, _) => ConstVal::Float(v as f64),
                            other => other,
                        })
                        .collect()
                } else {
                    elems
                };
                ConstVal::Array(elems)
            }),
            _ => None,
        };
    }
    if head.contains("TIMESTAMPTZ") || head.contains("WITH TIME ZONE") {
        let zone = super::tz::current_zone();
        return match &inner {
            ConstVal::TimestampTz(ns) => Some(ConstVal::TimestampTz(*ns)),
            // Plain timestamp/date -> timestamptz reads the wall
            // time in the session zone.
            ConstVal::Timestamp(ns) | ConstVal::Date(ns) => {
                Some(ConstVal::TimestampTz(zone.wall_to_utc(*ns)))
            }
            ConstVal::Text(t) => parse_timestamptz_ns(t, zone)
                .ok()
                .map(ConstVal::TimestampTz),
            _ => None,
        };
    }
    if head.contains("TIMESTAMP") {
        return match &inner {
            ConstVal::Timestamp(ns) => Some(ConstVal::Timestamp(*ns)),
            ConstVal::TimestampTz(ns) => Some(ConstVal::Timestamp(*ns)),
            ConstVal::Date(ns) => Some(ConstVal::Timestamp(*ns)),
            ConstVal::Text(t) => parse_timestamp_ns(t).ok().map(ConstVal::Timestamp),
            _ => None,
        };
    }
    if head == "DATE" || head.starts_with("DATE(") {
        return match &inner {
            ConstVal::Date(ns) => Some(ConstVal::Date(*ns)),
            ConstVal::TimestampTz(ns) => {
                let wall = super::tz::current_zone().utc_to_wall(*ns);
                Some(ConstVal::Date(wall - wall.rem_euclid(NS_PER_DAY)))
            }
            ConstVal::Timestamp(ns) => Some(ConstVal::Date(ns - ns.rem_euclid(NS_PER_DAY))),
            ConstVal::Text(t) => parse_date_ns(t).ok().map(ConstVal::Date),
            _ => None,
        };
    }
    if head.starts_with("INTERVAL") {
        return match &inner {
            ConstVal::Interval(_) => Some(inner),
            ConstVal::Text(t) => interval_const_text(t),
            _ => None,
        };
    }
    if head.starts_with("BIGINT") || head.starts_with("INT8") {
        return match &inner {
            ConstVal::Long(v, _) => Some(ConstVal::Long(*v, false)),
            ConstVal::Text(t) => t
                .trim()
                .parse::<i64>()
                .ok()
                .map(|v| ConstVal::Long(v, false)),
            _ => None,
        };
    }
    if head.starts_with("INT") || head.starts_with("INTEGER") || head.starts_with("SMALLINT") {
        return match &inner {
            ConstVal::Long(v, _) => Some(ConstVal::Long(*v, true)),
            ConstVal::Text(t) => t
                .trim()
                .parse::<i64>()
                .ok()
                .map(|v| ConstVal::Long(v, true)),
            _ => None,
        };
    }
    if head.starts_with("DOUBLE") || head.starts_with("FLOAT") || head.starts_with("REAL") {
        return match &inner {
            ConstVal::Float(f) => Some(ConstVal::Float(*f)),
            ConstVal::Long(v, _) => Some(ConstVal::Float(*v as f64)),
            ConstVal::Text(t) => t
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(ConstVal::Float),
            _ => None,
        };
    }
    if head.starts_with("BOOL") {
        return match &inner {
            ConstVal::Bool(_) => Some(inner),
            ConstVal::Text(t) => eval_typed_text("boolean", t),
            _ => None,
        };
    }
    if head.starts_with("TEXT")
        || head.starts_with("VARCHAR")
        || head.starts_with("CHAR")
        || head.starts_with("CHARACTER")
        || head.starts_with("NAME")
    {
        return match &inner {
            ConstVal::Text(_) => Some(inner),
            ConstVal::Long(v, _) => Some(ConstVal::Text(v.to_string())),
            ConstVal::Timestamp(ns) => Some(ConstVal::Text(format_timestamp_ns(*ns))),
            ConstVal::Date(ns) => Some(ConstVal::Text(format_date_ns(*ns))),
            ConstVal::Bool(b) => Some(ConstVal::Text(if *b {
                "true".into()
            } else {
                "false".into()
            })),
            _ => None,
        };
    }
    if head.starts_with("NUMERIC") || head.starts_with("DECIMAL") {
        return match &inner {
            ConstVal::Long(v, _) => Some(ConstVal::Float(*v as f64)),
            ConstVal::Float(_) => Some(inner),
            ConstVal::Text(t) => t
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(ConstVal::Float),
            _ => None,
        };
    }
    None
}

fn parse_array_text_const(text: &str) -> Option<Vec<ConstVal>> {
    let inner = text.trim().strip_prefix('{')?.strip_suffix('}')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    for raw in inner.split(',') {
        let tok = raw.trim();
        let quoted = tok.len() >= 2 && tok.starts_with('"') && tok.ends_with('"');
        let tok = if quoted { &tok[1..tok.len() - 1] } else { tok };
        if !quoted && tok.eq_ignore_ascii_case("null") {
            out.push(ConstVal::Null);
        } else if let Ok(v) = tok.parse::<i64>() {
            out.push(ConstVal::Long(v, i32::try_from(v).is_ok()));
        } else if let Ok(f) = tok.parse::<f64>() {
            if !f.is_finite() {
                return None;
            }
            out.push(ConstVal::Float(f));
        } else if tok.eq_ignore_ascii_case("true") {
            out.push(ConstVal::Bool(true));
        } else if tok.eq_ignore_ascii_case("false") {
            out.push(ConstVal::Bool(false));
        } else {
            out.push(ConstVal::Text(tok.to_string()));
        }
    }
    Some(out)
}

fn eval_binary(l: ConstVal, op: sast::BinaryOperator, r: ConstVal) -> Option<ConstVal> {
    use sast::BinaryOperator as B;
    match (op, &l, &r) {
        (B::Plus, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            a.checked_add(*b).map(|v| ConstVal::Long(v, *x && *y))
        }
        (B::Minus, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            a.checked_sub(*b).map(|v| ConstVal::Long(v, *x && *y))
        }
        (B::Multiply, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            a.checked_mul(*b).map(|v| ConstVal::Long(v, *x && *y))
        }
        (B::Divide, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            if *b == 0 {
                None
            } else {
                a.checked_div(*b).map(|v| ConstVal::Long(v, *x && *y))
            }
        }
        (B::Plus, ConstVal::Timestamp(ns), ConstVal::Interval(iv))
        | (B::Plus, ConstVal::Interval(iv), ConstVal::Timestamp(ns)) => {
            add_interval(*ns, iv).map(ConstVal::Timestamp)
        }
        (B::Plus, ConstVal::Date(ns), ConstVal::Interval(iv))
        | (B::Plus, ConstVal::Interval(iv), ConstVal::Date(ns)) => {
            add_interval(*ns, iv).map(ConstVal::Timestamp)
        }
        (B::Minus, ConstVal::Timestamp(ns), ConstVal::Interval(iv)) => {
            let neg = IntervalVal {
                months: iv.months.checked_neg()?,
                days: iv.days.checked_neg()?,
                ns: iv.ns.checked_neg()?,
            };
            add_interval(*ns, &neg).map(ConstVal::Timestamp)
        }
        (B::Minus, ConstVal::Timestamp(a), ConstVal::Timestamp(b)) => a.checked_sub(*b).map(|ns| {
            ConstVal::Interval(IntervalVal {
                months: 0,
                days: 0,
                ns,
            })
        }),
        (B::Minus, ConstVal::Date(a), ConstVal::Date(b)) => a
            .checked_sub(*b)
            .map(|ns| ConstVal::Long(ns / NS_PER_DAY, true)),
        (B::Plus, ConstVal::Interval(a), ConstVal::Interval(b)) => {
            Some(ConstVal::Interval(IntervalVal {
                months: a.months.checked_add(b.months)?,
                days: a.days.checked_add(b.days)?,
                ns: a.ns.checked_add(b.ns)?,
            }))
        }
        (B::Minus, ConstVal::Interval(a), ConstVal::Interval(b)) => {
            Some(ConstVal::Interval(IntervalVal {
                months: a.months.checked_sub(b.months)?,
                days: a.days.checked_sub(b.days)?,
                ns: a.ns.checked_sub(b.ns)?,
            }))
        }
        _ => None,
    }
}

/// PostgreSQL timestamp + interval: calendar months first (day
/// clamped to the target month's length), then the fixed remainder.
fn add_interval(ns: i64, step: &IntervalVal) -> Option<i64> {
    let fixed = step.days.checked_mul(NS_PER_DAY)?.checked_add(step.ns)?;
    if step.months == 0 {
        return ns.checked_add(fixed);
    }
    let days = ns.div_euclid(NS_PER_DAY);
    let tod = ns.rem_euclid(NS_PER_DAY);
    let (y, m, d) = civil_from_days(days);
    let total_months = i128::from(y) * 12 + i128::from(m) - 1 + i128::from(step.months);
    let ny = i64::try_from(total_months.div_euclid(12)).ok()?;
    let nm = i64::try_from(total_months.rem_euclid(12)).ok()? + 1;
    let first_next = days_from_civil(ny, nm + 1, 1);
    let dim = first_next - days_from_civil(ny, nm, 1);
    let nd = i64::from(d).min(dim);
    let base = days_from_civil(ny, nm, nd)
        .checked_mul(NS_PER_DAY)?
        .checked_add(tod)?;
    base.checked_add(fixed)
}

/// Format `ns` preserving sub-microsecond digits (the engine's own
/// formatter stops at microseconds).
fn format_ts_full(ns: i64) -> String {
    let base = format_timestamp_ns(ns);
    let extra = ns.rem_euclid(1_000);
    if extra == 0 {
        base
    } else {
        format!("{base}{extra:03}")
    }
}

fn const_to_expr(v: &ConstVal) -> Option<sast::Expr> {
    Some(match v {
        ConstVal::Null => null_lit(),
        ConstVal::Long(x, int4) => {
            let lit = long_lit(*x);
            if *int4 && i32::try_from(*x).is_ok() {
                cast_to(lit, dt_is_int4())
            } else if i32::try_from(*x).is_ok() {
                // int8-flavoured values stay bigint even when small
                // (a bare literal would be typed `integer`).
                cast_to(lit, dt_is_int8())
            } else {
                lit
            }
        }
        ConstVal::Float(f) => {
            if !f.is_finite() {
                return None;
            }
            sast::Expr::Value(sast::Value::Number(format!("{f}"), false).into())
        }
        ConstVal::Text(s) => {
            sast::Expr::Value(sast::Value::SingleQuotedString(s.replace('\'', "''")).into())
        }
        ConstVal::Bool(b) => bool_lit(*b),
        ConstVal::Timestamp(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: dt_timestamp(),
            value: sast::Value::SingleQuotedString(format_ts_full(*ns)).into(),
            uses_odbc_syntax: false,
        }),
        ConstVal::TimestampTz(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: dt_timestamptz(),
            value: sast::Value::SingleQuotedString(format_timestamptz_ns(
                *ns,
                super::tz::current_zone(),
            ))
            .into(),
            uses_odbc_syntax: false,
        }),
        ConstVal::Date(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: sast::DataType::Date,
            value: sast::Value::SingleQuotedString(format_date_ns(*ns)).into(),
            uses_odbc_syntax: false,
        }),
        ConstVal::Interval(_) | ConstVal::Array(_) => return None,
    })
}

/// Refuse an expansion that would exceed the statement memory budget
/// (or the hard expansion cap) — computed from the row count alone,
/// before any row is built.
fn check_points(count: u128, limit_bytes: u64, what: &str) -> Result<()> {
    // 0 = unlimited, as on every other guard (limits-batch); the
    // hard `MAX_TVF_POINTS` expansion cap below still applies.
    let eff: u128 = if limit_bytes == 0 {
        u128::MAX
    } else {
        u128::from(limit_bytes)
    };
    let est = count.saturating_mul(TVF_ROW_BYTES);
    if count > MAX_TVF_POINTS && est > eff {
        return Err(Error::ResultTooLarge(format!(
            "{what} would produce {count} rows (about {est} bytes), exceeding both \
             the {MAX_TVF_POINTS}-row expansion cap and the per-query memory \
             limit of {eff} bytes"
        )));
    }
    if count > MAX_TVF_POINTS {
        let qualifier = if limit_bytes == 0 {
            String::new()
        } else {
            format!(" (per-query memory limit {eff} bytes was not the binding limit)")
        };
        return Err(Error::ResultTooLarge(format!(
            "{what} would produce {count} rows (about {est} bytes), exceeding the \
             {MAX_TVF_POINTS}-row expansion cap{qualifier}"
        )));
    }
    if est > eff {
        return Err(Error::ResultTooLarge(format!(
            "{what} would produce {count} rows (about {est} bytes), exceeding the \
             per-query memory limit of {eff} bytes"
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Series / unnest row generation
// ---------------------------------------------------------------------------

enum GenOut {
    /// Materialised literal rows (one expr per output column).
    Rows(Vec<Vec<sast::Expr>>),
    /// Zero rows; the single template row types the empty result.
    Empty(Vec<sast::Expr>),
}

fn gen_series(
    args: &[ConstVal],
    limit: u64,
    null_is_int8: bool,
) -> Result<Option<(GenOut, String)>> {
    if args.len() < 2 || args.len() > 3 {
        return Ok(None);
    }
    let any_null = args.iter().any(ConstVal::is_null);
    // Integer overload: every non-null bound is an integer.
    let all_int = args
        .iter()
        .all(|a| matches!(a, ConstVal::Long(..) | ConstVal::Null));
    if all_int {
        if any_null {
            if args.iter().all(ConstVal::is_null) {
                return Ok(None);
            }
            let int4 = !null_is_int8
                && args.iter().all(|a| match a {
                    ConstVal::Null => true,
                    ConstVal::Long(_, i4) => *i4,
                    _ => false,
                });
            let template = cast_null(if int4 { dt_is_int4() } else { dt_is_int8() });
            return Ok(Some((
                GenOut::Empty(vec![template]),
                "generate_series".into(),
            )));
        }
        let lo = args[0].as_long().expect("checked");
        let hi = args[1].as_long().expect("checked");
        let int4 = args.iter().all(|a| matches!(a, ConstVal::Long(_, true)));
        let step: i64 = if args.len() == 3 {
            args[2].as_long().expect("checked")
        } else {
            1
        };
        if step == 0 {
            return Err(Error::TypeError("step size must not be zero".to_string()));
        }
        let span = (i128::from(hi) - i128::from(lo)).unsigned_abs();
        let step_abs = i128::from(step).unsigned_abs();
        let count: u128 = if (step > 0 && lo <= hi) || (step < 0 && lo >= hi) {
            span / step_abs + 1
        } else {
            0
        };
        check_points(count, limit, "generate_series")?;
        if count == 0 {
            // Wrong-direction bounds: typed zero-row result (leaving
            // this as Rows([]) would fall through to the legacy
            // rewrite, which disagrees).
            let template = cast_null(if int4 { dt_is_int4() } else { dt_is_int8() });
            return Ok(Some((
                GenOut::Empty(vec![template]),
                "generate_series".into(),
            )));
        }
        let mut rows = Vec::with_capacity(count as usize);
        for i in 0..count {
            let v = (i128::from(lo) + i128::from(step) * i as i128) as i64;
            rows.push(vec![const_to_expr(&ConstVal::Long(v, int4)).expect("long")]);
        }
        return Ok(Some((GenOut::Rows(rows), "generate_series".into())));
    }
    // Double-precision overload: at least one float argument and every
    // argument numeric (`generate_series(1.0, 2.0, 0.5)`), as
    // PostgreSQL's numeric/double series. Rows are emitted as
    // `value::double precision` literals so Describe reports FLOAT8.
    // The count is computed before any row is built (with a small
    // epsilon so an exactly-reachable endpoint is included despite
    // binary rounding, e.g. span 0.3 by step 0.1).
    let all_numeric = args
        .iter()
        .all(|a| matches!(a, ConstVal::Long(..) | ConstVal::Float(_) | ConstVal::Null));
    let any_float = args.iter().any(|a| matches!(a, ConstVal::Float(_)));
    if all_numeric && any_float {
        let dt_double = sast::DataType::Double(sast::ExactNumberInfo::None);
        if any_null {
            return Ok(Some((
                GenOut::Empty(vec![cast_null(dt_double)]),
                "generate_series".into(),
            )));
        }
        let num = |a: &ConstVal| -> f64 {
            match a {
                ConstVal::Long(v, _) => *v as f64,
                ConstVal::Float(f) => *f,
                _ => 0.0,
            }
        };
        let lo = num(&args[0]);
        let hi = num(&args[1]);
        let step: f64 = if args.len() == 3 { num(&args[2]) } else { 1.0 };
        if step == 0.0 {
            return Err(Error::TypeError("step size must not be zero".to_string()));
        }
        let directed = (step > 0.0 && lo <= hi) || (step < 0.0 && lo >= hi);
        if !directed {
            return Ok(Some((
                GenOut::Empty(vec![cast_null(dt_double)]),
                "generate_series".into(),
            )));
        }
        let ratio = (hi - lo).abs() / step.abs() + 1e-9;
        if !ratio.is_finite() || ratio > MAX_TVF_POINTS as f64 {
            check_points(MAX_TVF_POINTS + 1, limit, "generate_series")?;
        }
        let count = ratio.floor() as u128 + 1;
        check_points(count, limit, "generate_series")?;
        let mut rows = Vec::with_capacity(count as usize);
        for i in 0..count {
            let v = lo + step * i as f64;
            rows.push(vec![cast_to(
                sast::Expr::Value(sast::Value::Number(format!("{v}"), false).into()),
                dt_double.clone(),
            )]);
        }
        return Ok(Some((GenOut::Rows(rows), "generate_series".into())));
    }
    // Timestamp overload (dates cast to timestamp, as in PostgreSQL).
    // PostgreSQL requires the step argument for timestamps. A
    // TIMESTAMPTZ bound selects the timestamptz overload: plain
    // timestamp/date bounds read in the session zone, month/day
    // steps advance the zone wall clock, time-only steps are
    // absolute (so an hourly series includes the repeated fall-back
    // hour), and rows are typed timestamptz.
    if args.len() != 3 {
        return Ok(None);
    }
    let is_tz =
        matches!(args[0], ConstVal::TimestampTz(_)) || matches!(args[1], ConstVal::TimestampTz(_));
    let ts_args_ok = matches!(
        args[0],
        ConstVal::Timestamp(_) | ConstVal::TimestampTz(_) | ConstVal::Date(_) | ConstVal::Null
    ) && matches!(
        args[1],
        ConstVal::Timestamp(_) | ConstVal::TimestampTz(_) | ConstVal::Date(_) | ConstVal::Null
    ) && matches!(args[2], ConstVal::Interval(_) | ConstVal::Null);
    if !ts_args_ok {
        return Ok(None);
    }
    let template = if is_tz {
        dt_timestamptz()
    } else {
        dt_timestamp()
    };
    let mk = |ns: i64| -> ConstVal {
        if is_tz {
            ConstVal::TimestampTz(ns)
        } else {
            ConstVal::Timestamp(ns)
        }
    };
    if any_null {
        return Ok(Some((
            GenOut::Empty(vec![cast_null(template)]),
            "generate_series".into(),
        )));
    }
    let zone = super::tz::current_zone();
    let bound_ns = |a: &ConstVal| -> i64 {
        let ns = a.as_ts_ns().expect("checked");
        if is_tz && !matches!(a, ConstVal::TimestampTz(_)) {
            zone.wall_to_utc(ns)
        } else {
            ns
        }
    };
    let lo = bound_ns(&args[0]);
    let hi = bound_ns(&args[1]);
    let ConstVal::Interval(step) = &args[2] else {
        return Ok(None);
    };
    if step.months == 0 && step.days == 0 && step.ns == 0 {
        return Err(Error::TypeError("step size must not be zero".to_string()));
    }
    if step.months == 0 && step.days == 0 {
        let count: u128 = if step.ns > 0 && lo <= hi {
            ((i128::from(hi) - i128::from(lo)) / i128::from(step.ns) + 1) as u128
        } else if step.ns < 0 && lo >= hi {
            ((i128::from(lo) - i128::from(hi)) / i128::from(-step.ns) + 1) as u128
        } else {
            0
        };
        check_points(count, limit, "generate_series")?;
        if count == 0 {
            return Ok(Some((
                GenOut::Empty(vec![cast_null(template)]),
                "generate_series".into(),
            )));
        }
        let mut rows = Vec::with_capacity(count as usize);
        for i in 0..count {
            let ns = (i128::from(lo) + i128::from(step.ns) * i as i128) as i64;
            rows.push(vec![const_to_expr(&mk(ns)).expect("ts")]);
        }
        return Ok(Some((GenOut::Rows(rows), "generate_series".into())));
    }
    // Calendar step: iterate, capped (the count is not known ahead).
    // TIMESTAMPTZ steps go through the zone-aware addition (months
    // and days on the wall clock, time absolute).
    let step_pg = super::tz::PgInterval {
        months: step.months,
        days: step.days,
        ns: step.ns,
    };
    let advance = |cur: i64| -> Option<i64> {
        if is_tz {
            super::tz::add_interval_to_instant(cur, step_pg, zone).ok()
        } else {
            add_interval(cur, step)
        }
    };
    let first = advance(lo);
    let Some(first) = first else { return Ok(None) };
    if first == lo {
        return Err(Error::TypeError("step size must not be zero".to_string()));
    }
    let positive = first > lo;
    let mut rows: Vec<Vec<sast::Expr>> = Vec::new();
    let mut cur = lo;
    loop {
        if positive && cur > hi {
            break;
        }
        if !positive && cur < hi {
            break;
        }
        if rows.len() as u128 >= MAX_TVF_POINTS {
            check_points(rows.len() as u128 + 1, limit, "generate_series")?;
            return Err(Error::ResultTooLarge(format!(
                "generate_series would produce more than {MAX_TVF_POINTS} rows, \
                 exceeding the {MAX_TVF_POINTS}-row expansion cap"
            )));
        }
        rows.push(vec![const_to_expr(&mk(cur)).expect("ts")]);
        let Some(next) = advance(cur) else {
            return Ok(None);
        };
        if next == cur || (positive && next < cur) || (!positive && next > cur) {
            // Non-progressing calendar step: PostgreSQL would loop;
            // refuse with the memory/termination guard instead.
            return Err(Error::ResultTooLarge(
                "generate_series step does not advance toward the stop value".to_string(),
            ));
        }
        cur = next;
    }
    check_points(rows.len() as u128, limit, "generate_series")?;
    if rows.is_empty() {
        return Ok(Some((
            GenOut::Empty(vec![cast_null(template)]),
            "generate_series".into(),
        )));
    }
    Ok(Some((GenOut::Rows(rows), "generate_series".into())))
}

/// Typed empty template for `unnest(ARRAY[]::int[])` shapes: the cast
/// on the (empty) array argument names the element type.
fn array_cast_template(expr: &sast::Expr) -> Option<sast::Expr> {
    match strip_nested(expr) {
        sast::Expr::Cast { data_type, .. } => {
            let head = data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            let dt = if head.contains("BIGINT") || head.contains("INT8") {
                dt_is_int8()
            } else if head.contains("SMALLINT") {
                sast::DataType::SmallInt(None)
            } else if head.contains("INT") {
                dt_is_int4()
            } else if head.contains("TIMESTAMP") {
                dt_timestamp()
            } else if head.contains("DATE") {
                sast::DataType::Date
            } else if head.contains("DOUBLE") {
                sast::DataType::Double(sast::ExactNumberInfo::None)
            } else if head.contains("REAL") || head.contains("FLOAT") {
                sast::DataType::Float(sast::ExactNumberInfo::None)
            } else if head.contains("BOOL") {
                sast::DataType::Boolean
            } else if head.contains("OID") {
                // pg_dump emits `unnest('{}'::pg_catalog.oid[])` to feed
                // table OIDs to its catalog queries. We model oid as Long.
                dt_is_int8()
            } else if head.contains("TEXT") || head.contains("CHAR") {
                sast::DataType::Varchar(None)
            } else {
                return None;
            };
            Some(cast_null(dt))
        }
        _ => None,
    }
}

fn gen_unnest(
    args: &[ConstVal],
    arg_exprs: &[sast::Expr],
    limit: u64,
) -> Result<Option<(GenOut, Vec<String>)>> {
    if args.is_empty() {
        return Ok(None);
    }
    // A whole-array parameter reaches us as PostgreSQL array text
    // (`'{1,2,3}'`, possibly via a cast the folder already handled);
    // parse it like the cast path does.
    let mut arrays: Vec<Vec<ConstVal>> = Vec::with_capacity(args.len());
    for a in args {
        match a {
            ConstVal::Array(v) => arrays.push(v.clone()),
            ConstVal::Text(t) => match parse_array_text_const(t.trim()) {
                Some(v) => arrays.push(v),
                None => return Ok(None),
            },
            _ => return Ok(None),
        }
    }
    let names: Vec<String> = vec!["unnest".to_string(); args.len()];
    let max_len = arrays.iter().map(|v| v.len()).max().unwrap_or(0);
    if max_len == 0 {
        let mut template = Vec::with_capacity(args.len());
        for e in arg_exprs {
            match array_cast_template(e) {
                Some(t) => template.push(t),
                None => return Ok(None),
            }
        }
        return Ok(Some((GenOut::Empty(template), names)));
    }
    check_points(max_len as u128, limit, "unnest")?;
    let mut rows = Vec::with_capacity(max_len);
    for i in 0..max_len {
        let mut row = Vec::with_capacity(arrays.len());
        for arr in &arrays {
            let v = arr.get(i).cloned().unwrap_or(ConstVal::Null);
            match const_to_expr(&v) {
                Some(e) => row.push(e),
                None => return Ok(None),
            }
        }
        rows.push(row);
    }
    // Array literals are homogeneous in PostgreSQL; our literal rows
    // keep each element's own type, and the planner's UNION type
    // resolution refuses a genuinely mixed array rather than guessing.
    Ok(Some((GenOut::Rows(rows), names)))
}

/// Evaluate constant arguments and dispatch to the series/unnest
/// generators. `None` means "not a constant TVF we expand" (the
/// caller leaves the node for the legacy rewrite / planner).
fn gen_tvf_rows(
    fname: &str,
    arg_exprs: &[sast::Expr],
    limit: u64,
) -> Result<Option<(GenOut, Vec<String>)>> {
    let mut consts: Vec<ConstVal> = Vec::with_capacity(arg_exprs.len());
    for e in arg_exprs {
        match eval_const(e) {
            Some(c) => consts.push(c),
            None => return Ok(None),
        }
    }
    // A `NULL::bigint` bound lost its flavour in constant folding;
    // recover it (PostgreSQL would pick the int8 overload).
    let null_is_int8 = arg_exprs.iter().any(|e| {
        matches!(strip_nested(e), sast::Expr::Cast { data_type, expr: inner, .. }
        if {
            let t = data_type.to_string().to_ascii_uppercase();
            (t.contains("BIGINT") || t.contains("INT8"))
                && matches!(eval_const(inner), Some(ConstVal::Null))
        })
    });
    match fname {
        "generate_series" => match gen_series(&consts, limit, null_is_int8)? {
            Some((out, name)) => Ok(Some((out, vec![name]))),
            None => Ok(None),
        },
        "unnest" => gen_unnest(&consts, arg_exprs, limit),
        _ => Ok(None),
    }
}

/// Build a derived-table query of literal rows (balanced `UNION ALL`
/// of `SELECT`s, like the legacy integer-series rewrite). `col_names`
/// names the output columns; `Empty(template)` builds a typed
/// zero-row query from the template row.
fn build_union_query(gen: &GenOut, col_names: &[String]) -> Option<sast::Query> {
    let (rows, template): (&[Vec<sast::Expr>], Option<&[sast::Expr]>) = match gen {
        GenOut::Rows(r) => (r.as_slice(), None),
        GenOut::Empty(t) => (&[], Some(t.as_slice())),
    };
    let first_row: &[sast::Expr] = if rows.is_empty() { template? } else { &rows[0] };
    if first_row.len() != col_names.len() {
        return None;
    }
    let items: Vec<String> = first_row
        .iter()
        .zip(col_names.iter())
        .map(|(e, c)| format!("{e} AS {c}"))
        .collect();
    let sql = if rows.is_empty() {
        format!("SELECT {} WHERE false", items.join(", "))
    } else {
        format!("SELECT {}", items.join(", "))
    };
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    let template_q = match parsed.into_iter().next()? {
        sast::Statement::Query(q) => *q,
        _ => return None,
    };
    let template_body = template_q.body.clone();
    let mut bodies: Vec<sast::SetExpr> = Vec::new();
    if rows.is_empty() {
        bodies.push(*template_body);
    } else {
        for row in rows {
            let mut body = template_body.clone();
            if let sast::SetExpr::Select(sel) = &mut *body {
                for (item, e) in sel.projection.iter_mut().zip(row.iter()) {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        *expr = e.clone();
                    }
                }
            }
            bodies.push(*body);
        }
    }
    let mut outer = template_q;
    outer.body = combine_union_halving(bodies)?;
    Some(outer)
}

/// Combine row bodies into one `UNION ALL` tree by recursive
/// halving. The tree shape is balanced (depth log2 n) *and*
/// order-preserving: a FIFO queue combine rotates the output
/// (`pop_front` twice, `push_back` the combined node) and scrambles
/// row order for `generate_series` (5..10,1..4 instead of 1..10).
fn combine_union_halving(mut bodies: Vec<sast::SetExpr>) -> Option<Box<sast::SetExpr>> {
    match bodies.len() {
        0 => None,
        1 => bodies.into_iter().next().map(Box::new),
        n => {
            let right = bodies.split_off(n / 2);
            let left = combine_union_halving(bodies)?;
            let right = combine_union_halving(right)?;
            Some(Box::new(sast::SetExpr::SetOperation {
                left,
                right,
                op: sast::SetOperator::Union,
                set_quantifier: sast::SetQuantifier::All,
            }))
        }
    }
}

// ---------------------------------------------------------------------------
// Argument helpers for the traversal
// ---------------------------------------------------------------------------

fn grouped(sel: &sast::Select) -> bool {
    match &sel.group_by {
        sast::GroupByExpr::Expressions(v, _) => !v.is_empty(),
        sast::GroupByExpr::All(_) => true,
    }
}

fn has_wildcard(sel: &sast::Select) -> bool {
    sel.projection.iter().any(|i| {
        matches!(
            i,
            sast::SelectItem::Wildcard(_) | sast::SelectItem::QualifiedWildcard(_, _)
        )
    })
}

fn sel_aliases(sel: &sast::Select) -> HashSet<String> {
    let mut out = HashSet::new();
    for tfj in &sel.from {
        corr_aliases_of_twj(tfj, &mut out);
    }
    out
}

fn contains_subquery(expr: &sast::Expr) -> bool {
    let mut found = false;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if matches!(e, sast::Expr::Subquery(_) | sast::Expr::Exists { .. })
            || matches!(
                e,
                sast::Expr::In {
                    target: sast::InTarget::Subquery(_),
                    ..
                }
            )
        {
            found = true;
        }
        Ok(())
    });
    found
}

/// `(has_aggregate, has_window)` over a function-call walk.
fn agg_window_flags(expr: &sast::Expr) -> (bool, bool) {
    let (mut agg, mut win) = (false, false);
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if let sast::Expr::Function(f) = e {
            if f.over.is_some() {
                win = true;
            }
            let name = obj_last(&f.name);
            if AggFunc::from_name(&name).is_some() {
                agg = true;
            }
        }
        Ok(())
    });
    (agg, win)
}

fn has_outer_qualified(expr: &sast::Expr, outer: &HashSet<String>) -> bool {
    let (qualified, _) = corr_refs(expr);
    qualified.iter().any(|q| outer.contains(q))
}

/// The single projection expression of a select (alias stripped), if
/// the projection is exactly one plain expression.
fn single_proj_expr(sel: &sast::Select) -> Option<sast::Expr> {
    match sel.projection.as_slice() {
        [sast::SelectItem::UnnamedExpr(e)] => Some(e.clone()),
        [sast::SelectItem::ExprWithAlias { expr, .. }] => Some(expr.clone()),
        _ => None,
    }
}

fn inner_select(q: &sast::Query) -> Option<&sast::Select> {
    match q.body.as_ref() {
        sast::SetExpr::Select(sel) => Some(sel.as_ref()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Correlated-subquery analysis (shared by all decorrelations)
// ---------------------------------------------------------------------------

struct CorrInfo {
    pairs: Vec<(sast::Expr, sast::Expr)>, // (inner, outer)
    inner_only: Vec<sast::Expr>,
    outer_only: Vec<sast::Expr>,
    /// Mixed comparison conjuncts `<inner> <op> <outer>` (or the
    /// swapped form): the inner side is projected as `__m{k}` in the
    /// derived table and the comparison moves to the join `ON`.
    /// Only exact for ungrouped derived tables (EXISTS, LIMIT 1
    /// scalars); grouped planners decline when this is non-empty.
    mixed: Vec<MixedCond>,
    inner_grouped: bool,
    inner_having: bool,
}

#[derive(Clone)]
struct MixedCond {
    inner: sast::Expr,
    op: sast::BinaryOperator,
    outer: sast::Expr,
    /// `true` when the original conjunct was `<inner> <op> <outer>`.
    inner_is_left: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum SideClass {
    Inner,
    Outer,
    Const,
    Mixed,
}

fn side_class(e: &sast::Expr, inner: &HashSet<String>, outer: &HashSet<String>) -> SideClass {
    let (qualified, unqual) = corr_refs(e);
    let has_i = qualified.iter().any(|q| inner.contains(q));
    let has_o = qualified.iter().any(|q| outer.contains(q));
    let has_other = qualified
        .iter()
        .any(|q| !inner.contains(q) && !outer.contains(q));
    if has_other || (has_i && has_o) {
        return SideClass::Mixed;
    }
    if has_i {
        return SideClass::Inner;
    }
    if has_o {
        // An unqualified reference next to an outer qualifier is
        // ambiguous (it might be an outer column of the same name).
        return if unqual.is_empty() {
            SideClass::Outer
        } else {
            SideClass::Mixed
        };
    }
    if !unqual.is_empty() {
        SideClass::Inner
    } else {
        SideClass::Const
    }
}

fn tf_is_srf(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::TableFunction { .. } => true,
        sast::TableFactor::Function { .. } => true,
        sast::TableFactor::Table { args, .. } => {
            matches!(args, Some(a) if !a.args.is_empty())
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            tf_is_srf(&table_with_joins.relation)
                || table_with_joins
                    .joins
                    .iter()
                    .any(|j| tf_is_srf(&j.relation))
        }
        sast::TableFactor::UNNEST { .. } => true,
        _ => false,
    }
}

/// Analyse a subquery's WHERE into equality correlation pairs plus
/// inner-only / outer-only conjuncts. Returns `None` for every shape
/// the join decorrelation cannot reproduce exactly (see module docs).
fn analyze_corr(
    q: &sast::Query,
    outer: &HashSet<String>,
    allow_simple_limit: bool,
) -> Option<CorrInfo> {
    if q.order_by.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return None;
    }
    if q.limit_clause.is_some() {
        if !allow_simple_limit {
            return None;
        }
        match &q.limit_clause {
            Some(sast::LimitClause::LimitOffset {
                offset: None,
                limit_by,
                ..
            }) if limit_by.is_empty() => {}
            _ => return None,
        }
    }
    let inner_sel = inner_select(q)?;
    if !inner_sel.lateral_views.is_empty() || inner_sel.prewhere.is_some() {
        return None;
    }
    let mut inner_aliases: HashSet<String> = HashSet::new();
    for tfj in &inner_sel.from {
        corr_aliases_of_twj(tfj, &mut inner_aliases);
    }
    if inner_aliases.is_empty() || inner_aliases.iter().any(|a| outer.contains(a)) {
        return None;
    }
    // Unrewritten SRF factors cannot survive into a derived table.
    if inner_sel
        .from
        .iter()
        .any(|tfj| tf_is_srf(&tfj.relation) || tfj.joins.iter().any(|j| tf_is_srf(&j.relation)))
    {
        return None;
    }
    let mut conjuncts: Vec<sast::Expr> = Vec::new();
    if let Some(sel_e) = &inner_sel.selection {
        corr_split_and(sel_e, &mut conjuncts);
    }
    let mut pairs = Vec::new();
    let mut inner_only = Vec::new();
    let mut outer_only = Vec::new();
    let mut mixed = Vec::new();
    for c in &conjuncts {
        let c = strip_nested(c).clone();
        match &c {
            sast::Expr::BinaryOp {
                left,
                op: sast::BinaryOperator::Eq,
                right,
            } => {
                let lc = side_class(left, &inner_aliases, outer);
                let rc = side_class(right, &inner_aliases, outer);
                use SideClass::{Const, Inner, Outer};
                match (lc, rc) {
                    (Inner, Outer) => pairs.push(((**left).clone(), (**right).clone())),
                    (Outer, Inner) => pairs.push(((**right).clone(), (**left).clone())),
                    (Inner, Inner) | (Inner, Const) | (Const, Inner) | (Const, Const) => {
                        inner_only.push(c.clone())
                    }
                    (Outer, Outer) | (Outer, Const) | (Const, Outer) => outer_only.push(c.clone()),
                    _ => return None,
                }
            }
            sast::Expr::BinaryOp { left, op, right }
                if matches!(
                    op,
                    sast::BinaryOperator::Lt
                        | sast::BinaryOperator::LtEq
                        | sast::BinaryOperator::Gt
                        | sast::BinaryOperator::GtEq
                        | sast::BinaryOperator::NotEq
                ) && !contains_subquery(&c) =>
            {
                use SideClass::{Const, Inner, Outer};
                match (
                    side_class(left, &inner_aliases, outer),
                    side_class(right, &inner_aliases, outer),
                ) {
                    (Inner, Outer) => mixed.push(MixedCond {
                        inner: (**left).clone(),
                        op: op.clone(),
                        outer: (**right).clone(),
                        inner_is_left: true,
                    }),
                    (Outer, Inner) => mixed.push(MixedCond {
                        inner: (**right).clone(),
                        op: op.clone(),
                        outer: (**left).clone(),
                        inner_is_left: false,
                    }),
                    (Inner, Inner) | (Inner, Const) | (Const, Inner) | (Const, Const) => {
                        inner_only.push(c.clone())
                    }
                    (Outer, Outer) | (Outer, Const) | (Const, Outer) => outer_only.push(c.clone()),
                    _ => return None,
                }
            }
            _ => match side_class(&c, &inner_aliases, outer) {
                SideClass::Inner | SideClass::Const => inner_only.push(c.clone()),
                SideClass::Outer => outer_only.push(c.clone()),
                SideClass::Mixed => return None,
            },
        }
    }
    if pairs.is_empty() && outer_only.is_empty() && mixed.is_empty() {
        // Uncorrelated (or correlated only in ways we refuse): the
        // planner's own subquery handling / error stays in charge.
        return None;
    }
    Some(CorrInfo {
        pairs,
        inner_only,
        outer_only,
        mixed,
        inner_grouped: grouped(inner_sel),
        inner_having: inner_sel.having.is_some(),
    })
}

/// Build the decorrelation derived table: a clone of the subquery
/// with a replaced projection/selection, optional `DISTINCT`, an
/// optional `GROUP BY` on the correlation keys, and the original
/// `HAVING` when `keep_having` (scalar aggregates).
fn build_derived(
    q: &sast::Query,
    info: &CorrInfo,
    proj: Vec<sast::SelectItem>,
    distinct: bool,
    group_by_keys: bool,
    keep_having: bool,
) -> sast::Query {
    let mut derived = q.clone();
    derived.order_by = None;
    derived.limit_clause = None;
    derived.fetch = None;
    if let sast::SetExpr::Select(sel) = &mut *derived.body {
        sel.projection = proj;
        sel.selection = corr_and_of(info.inner_only.clone());
        sel.distinct = if distinct {
            Some(sast::Distinct::Distinct)
        } else {
            None
        };
        sel.group_by = if group_by_keys {
            sast::GroupByExpr::Expressions(
                info.pairs.iter().map(|(i, _)| i.clone()).collect(),
                Vec::new(),
            )
        } else {
            sast::GroupByExpr::Expressions(Vec::new(), Vec::new())
        };
        if !keep_having {
            sel.having = None;
        }
    }
    derived
}

struct JoinSpec {
    derived: sast::Query,
    alias: String,
    on: sast::Expr,
    /// Emit an ASOF join (the `on` expression is the match condition:
    /// equality keys plus one `right_ts <= left_ts` comparison) instead
    /// of a LEFT JOIN. Used by the as-of LIMIT 1 scalar planner.
    asof: bool,
}

struct CorrOut {
    joins: Vec<JoinSpec>,
    replacement: sast::Expr,
    /// Extra GROUP BY expressions to append when the replacement is
    /// applied in HAVING / ORDER BY of a grouped outer select (the
    /// derived columns, functionally determined by the group keys).
    group_by_extra: Vec<sast::Expr>,
}

impl CorrOut {
    fn new(joins: Vec<JoinSpec>, replacement: sast::Expr) -> Self {
        CorrOut {
            joins,
            replacement,
            group_by_extra: Vec::new(),
        }
    }
    /// Derived-alias compound columns referenced by `expr`.
    fn derived_refs(expr: &sast::Expr, aliases: &[String]) -> Vec<sast::Expr> {
        let mut out: Vec<sast::Expr> = Vec::new();
        let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
            if let sast::Expr::CompoundIdentifier(parts) = e {
                if parts.len() == 2
                    && aliases
                        .iter()
                        .any(|a| a.eq_ignore_ascii_case(&parts[0].value))
                    && !out.contains(e)
                {
                    out.push(e.clone());
                }
            }
            Ok(())
        });
        out
    }
}

fn fresh_alias(outer: &HashSet<String>, inner: &HashSet<String>) -> String {
    for k in 0..1000 {
        let a = format!("__esq_{k}");
        if !outer.contains(&a) && !inner.contains(&a) {
            return a;
        }
    }
    "__esq_x".to_string()
}

fn inner_aliases_of(q: &sast::Query) -> HashSet<String> {
    let mut out = HashSet::new();
    if let Some(sel) = inner_select(q) {
        for tfj in &sel.from {
            corr_aliases_of_twj(tfj, &mut out);
        }
    }
    out
}

/// `alias.__k{i} = <outer expr>` for every pair, plus outer-only
/// conjuncts, ANDed together.
fn on_for_pairs(alias: &str, info: &CorrInfo) -> sast::Expr {
    let mut parts: Vec<sast::Expr> = Vec::new();
    for (k, (_, outer_e)) in info.pairs.iter().enumerate() {
        parts.push(binop(
            compound(alias, &format!("__k{k}")),
            sast::BinaryOperator::Eq,
            outer_e.clone(),
        ));
    }
    for (k, m) in info.mixed.iter().enumerate() {
        let col = compound(alias, &format!("__m{k}"));
        parts.push(if m.inner_is_left {
            binop(col, m.op.clone(), m.outer.clone())
        } else {
            binop(m.outer.clone(), m.op.clone(), col)
        });
    }
    parts.extend(info.outer_only.iter().cloned());
    corr_and_of(parts).unwrap_or_else(|| bool_lit(true))
}

/// Projection of the mixed inner expressions as `__m{k}` columns.
fn mixed_projection(info: &CorrInfo) -> Vec<sast::SelectItem> {
    info.mixed
        .iter()
        .enumerate()
        .map(|(k, m)| proj_as(m.inner.clone(), &format!("__m{k}")))
        .collect()
}

/// Build a `row_number() OVER (PARTITION BY <parts> ORDER BY <orders>)`
/// call node by parsing a generated fragment (robust across
/// sqlparser shapes). `orders` are `(expr, desc, nulls_first)`.
fn row_number_call(
    partition_by: &[sast::Expr],
    orders: &[(sast::Expr, bool, Option<bool>)],
) -> Option<sast::Expr> {
    let mut spec: Vec<String> = Vec::new();
    if !partition_by.is_empty() {
        spec.push(format!(
            "PARTITION BY {}",
            partition_by
                .iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !orders.is_empty() {
        let items: Vec<String> = orders
            .iter()
            .map(|(e, desc, nf)| {
                let mut s = e.to_string();
                s.push_str(if *desc { " DESC" } else { " ASC" });
                match nf {
                    Some(true) => s.push_str(" NULLS FIRST"),
                    Some(false) => s.push_str(" NULLS LAST"),
                    None => {}
                }
                s
            })
            .collect();
        spec.push(format!("ORDER BY {}", items.join(", ")));
    }
    let sql = format!("SELECT row_number() OVER ({}) AS __rn", spec.join(" "));
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

/// Wrap a derived table carrying a `__rn` row_number column in
/// `SELECT * FROM (...) __rnw WHERE __rnw.__rn = <rank>`, so the
/// *derived side itself* materialises only the ranked row(s)
/// (one per partition). Without the wrapper the outer join's
/// `__rn = <rank>` conjunct is a residual filter evaluated for
/// every same-key candidate pair — O(outer × group-size) probes
/// (measured quadratic at 1M×1M). Same pattern as the LATERAL
/// decorrelation below. `None` declines so callers can fall back
/// to the unfiltered derived + ON-conjunct form.
fn wrap_rank_filter(derived: sast::Query, rank: i64) -> Option<sast::Query> {
    let wrap_alias = "__rnw";
    let mut outer_sel: sast::Select = match Parser::parse_sql(
        &GenericDialect {},
        &format!(
            "SELECT * FROM (SELECT 1 AS __rn) {wrap_alias} \
             WHERE {wrap_alias}.__rn > 0 AND {wrap_alias}.__rn <= 1"
        ),
    )
    .ok()?
    .into_iter()
    .next()?
    {
        sast::Statement::Query(qq) => match *qq.body {
            sast::SetExpr::Select(s) => *s,
            _ => return None,
        },
        _ => return None,
    };
    outer_sel.from = vec![sast::TableWithJoins {
        relation: sast::TableFactor::Derived {
            lateral: false,
            subquery: Box::new(derived),
            alias: Some(sast::TableAlias {
                explicit: false,
                name: ident(wrap_alias),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    outer_sel.selection = Some(binop(
        compound(wrap_alias, "__rn"),
        sast::BinaryOperator::Eq,
        long_lit(rank),
    ));
    Some(sast::Query {
        with: None,
        body: Box::new(sast::SetExpr::Select(Box::new(outer_sel))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    })
}

/// Build a `<NAME>(<arg>)` aggregate call node by parsing a
/// generated fragment (same robust-across-shapes trick as
/// `row_number_call`).
fn agg_call(name: &str, arg: &sast::Expr) -> Option<sast::Expr> {
    let sql = format!("SELECT {name}({arg}) AS __a");
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

/// `count(*)` call node (parse-helper like `agg_call`).
fn count_star_call() -> Option<sast::Expr> {
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, "SELECT count(*) AS __a").ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

/// Zero-argument call node `<name>()` (parse-helper like `agg_call`).
fn zero_arg_call(name: &str) -> Option<sast::Expr> {
    let sql = format!("SELECT {name}() AS __a");
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

fn key_projection(info: &CorrInfo) -> Vec<sast::SelectItem> {
    info.pairs
        .iter()
        .enumerate()
        .map(|(k, (inner_e, _))| proj_as(inner_e.clone(), &format!("__k{k}")))
        .collect()
}

fn join_from_spec(j: JoinSpec) -> sast::Join {
    sast::Join {
        relation: sast::TableFactor::Derived {
            lateral: false,
            subquery: Box::new(j.derived),
            alias: Some(sast::TableAlias {
                explicit: false,
                name: ident(&j.alias),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        global: false,
        join_operator: if j.asof {
            sast::JoinOperator::AsOf {
                match_condition: j.on,
                constraint: sast::JoinConstraint::None,
            }
        } else {
            sast::JoinOperator::Left(sast::JoinConstraint::On(j.on))
        },
    }
}

fn push_joins(sel: &mut sast::Select, joins: Vec<JoinSpec>) {
    if let Some(first) = sel.from.first_mut() {
        for j in joins {
            first.joins.push(join_from_spec(j));
        }
    }
}

/// Append derived-column GROUP BY extras (HAVING / ORDER BY of a
/// grouped select) so grouped validation sees the replacement's
/// columns as group expressions.
fn append_group_extras(sel: &mut sast::Select, extras: Vec<sast::Expr>) {
    if extras.is_empty() {
        return;
    }
    if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
        for e in extras {
            if !exprs.iter().any(|x| x == &e) {
                exprs.push(e);
            }
        }
    }
}

/// Whether the outer select may receive a decorrelation join for a
/// subquery sitting in the projection: the outer query must not be
/// aggregated/grouped (a plain derived column is not a group key).
fn outer_nonagg(sel: &sast::Select) -> bool {
    if grouped(sel) || sel.having.is_some() {
        return false;
    }
    sel.projection.iter().all(|item| {
        let e = match item {
            sast::SelectItem::UnnamedExpr(e) => e,
            sast::SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return true,
        };
        let (agg, win) = agg_window_flags(e);
        !agg && !win
    })
}

// --- ANY/ALL CASE templates -------------------------------------------------

struct SummaryRefs {
    mn: sast::Expr,
    mx: sast::Expr,
    n: sast::Expr,
    nn: sast::Expr,
    empty: sast::Expr,
}

/// The exactly-equivalent `CASE` for `<left> <op> ANY|ALL (summaries)`.
///
/// Let the non-null values of the set have min `mn` and max `mx`,
/// `n = count(*)`, `nn = count(v)`. For ordering operators the
/// quantifier reduces to a single comparison against `mn`/`mx`; the
/// remaining branches reproduce PostgreSQL's three-valued logic
/// (empty set, NULL left operand, NULL elements). `<> ANY` needs
/// "some value differs" (`mn <op> L OR mx <op> L`); `= ALL` needs
/// "not all equal" (some summary differs from `L`).
fn any_all_case(
    op: sast::BinaryOperator,
    quant_any: bool,
    left: &sast::Expr,
    s: &SummaryRefs,
) -> sast::Expr {
    use sast::BinaryOperator as B;
    let l = || left.clone();
    let hasnull = || binop(s.n.clone(), B::Gt, s.nn.clone());
    let null_guard = || or2(is_null(l()), hasnull());
    if quant_any {
        match op {
            B::Gt | B::GtEq | B::Lt | B::LtEq => {
                let (summary, sop) = if matches!(op, B::Gt | B::GtEq) {
                    (s.mn.clone(), op)
                } else {
                    (s.mx.clone(), op)
                };
                case_expr(
                    vec![
                        (s.empty.clone(), bool_lit(false)),
                        (binop(l(), sop, summary), bool_lit(true)),
                        (null_guard(), null_lit()),
                    ],
                    bool_lit(false),
                )
            }
            B::NotEq => case_expr(
                vec![
                    (s.empty.clone(), bool_lit(false)),
                    (
                        or2(
                            binop(s.mn.clone(), B::NotEq, l()),
                            binop(s.mx.clone(), B::NotEq, l()),
                        ),
                        bool_lit(true),
                    ),
                    (null_guard(), null_lit()),
                ],
                bool_lit(false),
            ),
            _ => bool_lit(false),
        }
    } else {
        match op {
            B::Gt | B::GtEq | B::Lt | B::LtEq => {
                // false iff some value violates the comparison.
                let (summary, sop) = match op {
                    B::Gt => (s.mx.clone(), B::GtEq),
                    B::GtEq => (s.mx.clone(), B::Gt),
                    B::Lt => (s.mn.clone(), B::LtEq),
                    _ => (s.mn.clone(), B::Lt),
                };
                case_expr(
                    vec![
                        (s.empty.clone(), bool_lit(true)),
                        (binop(summary, sop, l()), bool_lit(false)),
                        (null_guard(), null_lit()),
                    ],
                    bool_lit(true),
                )
            }
            B::Eq => case_expr(
                vec![
                    (s.empty.clone(), bool_lit(true)),
                    (is_null(l()), null_lit()),
                    (
                        or2(
                            and2(
                                is_not_null(s.mn.clone()),
                                binop(s.mn.clone(), B::NotEq, l()),
                            ),
                            and2(
                                is_not_null(s.mx.clone()),
                                binop(s.mx.clone(), B::NotEq, l()),
                            ),
                        ),
                        bool_lit(false),
                    ),
                    (hasnull(), null_lit()),
                ],
                bool_lit(true),
            ),
            _ => bool_lit(true),
        }
    }
}

// --- Decorrelation planners ---------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Pos {
    Where,
    Proj,
    Having,
    OrderBy,
    JoinOn,
}

impl Pos {
    /// Whether this position may be decorrelated in `sel` at all
    /// (before looking at the correlation info).
    fn allowed(self, sel: &sast::Select) -> bool {
        match self {
            Pos::Proj => outer_nonagg(sel),
            Pos::Where | Pos::JoinOn => true,
            // HAVING / ORDER BY of a grouped select are handled by
            // the group-by-extra mechanism (see `grouped_ok`).
            Pos::Having | Pos::OrderBy => true,
        }
    }
}

/// For HAVING / ORDER BY in a grouped outer select: every equality
/// correlation's outer expression must already be a GROUP BY
/// expression (the PostgreSQL validity condition), so the derived
/// value is functionally determined per group.
fn grouped_ok(sel: &sast::Select, info: &CorrInfo) -> bool {
    if !grouped(sel) {
        return true;
    }
    let texts: Vec<String> = match &sel.group_by {
        sast::GroupByExpr::Expressions(exprs, _) => exprs.iter().map(|e| e.to_string()).collect(),
        _ => return false,
    };
    info.pairs
        .iter()
        .all(|(_, o)| texts.iter().any(|t| t == &o.to_string()))
}

fn plan_exists(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Exists { subquery, negated } = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let info = analyze_corr(subquery, outer, false)?;
    // The extremal per-key summaries below are exact only for ONE
    // non-equality conjunct: `MAX(i) > o` iff some inner row exceeds
    // `o`. Two mixed conjuncts on different inner columns can be met
    // by different inner rows (e.g. `i.v > o.v AND i.d < o.d` where
    // one row has `v = NULL` and another `d = NULL`), so combining
    // independent MIN/MAX summaries would silently answer TRUE where
    // PostgreSQL answers FALSE. Decline instead: the post-pass refuses
    // with 0A000, which is safe.
    if info.mixed.len() > 1 {
        return None;
    }
    if !grouped_ok(sel, &info) {
        return None;
    }
    if info.inner_grouped || info.inner_having {
        return None;
    }
    let inner_aliases = inner_aliases_of(subquery);
    let alias = fresh_alias(outer, &inner_aliases);
    // Mixed conjuncts: the any-match semantics of EXISTS need ONE
    // derived row per key, so the inner side of each mixed
    // comparison is aggregated extremally (MAX for `inner >|>= outer`,
    // MIN for `inner <|<= outer`); `exists i: i > o` iff `MAX(i) > o`.
    // Projecting the raw inner values instead would let several
    // inner rows match and duplicate the outer row. `inner <> outer`
    // is decided by both extrema (`MIN(i) <> o OR MAX(i) <> o` iff
    // some row differs). Equality mixed conjuncts do not arise here
    // (`analyze_corr` routes equalities to key pairs); declined
    // defensively if one ever appears.
    use sast::BinaryOperator as B;
    let eff_of = |m: &MixedCond| -> B {
        if m.inner_is_left {
            m.op.clone()
        } else {
            match m.op {
                B::Gt => B::Lt,
                B::GtEq => B::LtEq,
                B::Lt => B::Gt,
                B::LtEq => B::GtEq,
                ref o => o.clone(),
            }
        }
    };
    let mut mixed_noteq = false;
    let derived = if info.mixed.is_empty() {
        let mut proj = key_projection(&info);
        proj.push(proj_as(long_lit(1), "__m"));
        build_derived(subquery, &info, proj, true, false, false)
    } else {
        let mut proj = key_projection(&info);
        for (k, m) in info.mixed.iter().enumerate() {
            match eff_of(m) {
                B::Gt | B::GtEq => {
                    proj.push(proj_as(agg_call("MAX", &m.inner)?, &format!("__m{k}")));
                }
                B::Lt | B::LtEq => {
                    proj.push(proj_as(agg_call("MIN", &m.inner)?, &format!("__m{k}")));
                }
                B::NotEq => {
                    mixed_noteq = true;
                    proj.push(proj_as(agg_call("MIN", &m.inner)?, &format!("__m{k}")));
                    proj.push(proj_as(agg_call("MAX", &m.inner)?, &format!("__m{k}x")));
                }
                _ => return None,
            }
        }
        proj.push(proj_as(long_lit(1), "__m"));
        build_derived(subquery, &info, proj, false, true, false)
    };
    let on = if mixed_noteq {
        // `on_for_pairs` cannot express the two-column `<>` test, so
        // the ON is built here; other mixed conjuncts keep the
        // single-column form.
        let mut parts: Vec<sast::Expr> = Vec::new();
        for (k, (_, outer_e)) in info.pairs.iter().enumerate() {
            parts.push(binop(
                compound(&alias, &format!("__k{k}")),
                B::Eq,
                outer_e.clone(),
            ));
        }
        for (k, m) in info.mixed.iter().enumerate() {
            if eff_of(m) == B::NotEq {
                let lo = binop(
                    compound(&alias, &format!("__m{k}")),
                    B::NotEq,
                    m.outer.clone(),
                );
                let hi = binop(
                    compound(&alias, &format!("__m{k}x")),
                    B::NotEq,
                    m.outer.clone(),
                );
                parts.push(binop(lo, B::Or, hi));
            } else {
                let col = compound(&alias, &format!("__m{k}"));
                parts.push(if m.inner_is_left {
                    binop(col, m.op.clone(), m.outer.clone())
                } else {
                    binop(m.outer.clone(), m.op.clone(), col)
                });
            }
        }
        parts.extend(info.outer_only.iter().cloned());
        corr_and_of(parts).unwrap_or_else(|| bool_lit(true))
    } else {
        on_for_pairs(&alias, &info)
    };
    let marker = compound(&alias, "__m");
    let replacement = if *negated {
        is_null(marker)
    } else {
        is_not_null(marker)
    };
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

fn plan_scalar(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let info = analyze_corr(q, outer, true)?;
    if !grouped_ok(sel, &info) {
        return None;
    }
    if info.inner_grouped || !info.mixed.is_empty() {
        return None;
    }
    let inner_sel = inner_select(q)?;
    if let Some(having) = &inner_sel.having {
        if has_outer_qualified(having, outer) || contains_subquery(having) {
            return None;
        }
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if win || !agg {
        return None;
    }
    let inner_aliases = inner_aliases_of(q);
    let alias = fresh_alias(outer, &inner_aliases);
    let mut proj = key_projection(&info);
    proj.push(proj_as(projection.clone(), "__o"));
    let derived = build_derived(q, &info, proj, false, true, true);
    let on = on_for_pairs(&alias, &info);
    let out_col = compound(&alias, "__o");
    // `count(*)` has a wildcard argument (call_args declines it), so
    // detect the bare count call by name instead.
    let is_count = matches!(
        strip_nested(&projection),
        sast::Expr::Function(f) if obj_last(&f.name) == "count"
    );
    let replacement = if is_count {
        case_expr(vec![(is_null(out_col.clone()), long_lit(0))], out_col)
    } else {
        out_col
    };
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

/// Two-level correlated scalar decorrelation (review F5): the middle
/// scalar subquery's WHERE holds a conjunct containing a further
/// scalar subquery that is correlated directly to the *outer* query
/// (skipping the middle level), e.g.
/// `(SELECT max(v) FROM it i WHERE i.k = o.k AND i.v >
///   (SELECT min(v) FROM it j WHERE j.k2 = o.k2))`.
/// The innermost aggregate is computed as a derived table grouped by
/// its (outer) correlation keys and CROSS JOINed inside the middle
/// derived table; the middle derived table then groups by its own
/// correlation keys PLUS the innermost keys, and the outer join's ON
/// additionally matches the innermost keys against the outer
/// expressions. For a given outer row the threshold depends only on
/// the outer-correlated keys, so the extra grouping partitions the
/// middle aggregate exactly; a missing innermost group (empty set)
/// leaves no matching middle group, so the scalar is NULL — exactly
/// PostgreSQL (the conjunct is never true against a NULL threshold).
/// Only this exactly-equivalent shape is supported: the innermost
/// subquery must be an aggregate scalar correlated to the outer
/// query by equalities alone, must not reference the middle aliases,
/// and must not be a bare `count` (whose empty-set 0 would need a
/// group row for keys with no inner rows). Anything else is declined
/// here and refused with a clear message by the post-pass in
/// `rewrite` (never a misleading unknown-column error).
/// Non-aggregate correlated scalar subquery without LIMIT:
/// PostgreSQL returns the single row's projected value, NULL on
/// zero rows, and raises 21000 ("more than one row returned by a
/// subquery used as an expression") on more than one. Decorrelated
/// exactly as a per-key grouped derived carrying `count(*)` and
/// the value (via `max`, exact when the count is one) with the
/// replacement `CASE WHEN __cnt > 1 THEN pg_cardinality_error()
/// ELSE __o END` — the error helper only fires for rows whose
/// count exceeds one (CASE per-row fallback gives the short-circuit
/// semantics). Shapes with mixed (non-equality) correlation, inner
/// GROUP BY or aggregates/windows in the projection are declined.
/// `LIMIT 1` (any offset) belongs to `plan_scalar_limit1`; `LIMIT n >
/// 1` with an OFFSET needs a ranked row and is declined, while
/// `LIMIT n > 1` with offset 0 is handled here by counting rows:
/// when at most one row qualifies the limit cannot change the value,
/// and when more qualify PostgreSQL raises 21000 regardless of `n`
/// (with or without ORDER BY).
fn plan_scalar_cardinality(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    if let Some((limit, offset)) = limit_offset_info(q) {
        if limit == 1 || offset != 0 {
            // LIMIT 1 (any offset) is the first-row/as-of shape; a
            // non-zero OFFSET with n > 1 would need the ranked row.
            return None;
        }
        // LIMIT n > 1, offset 0: the LIMIT only matters when more
        // than one row qualifies, which is exactly when PostgreSQL
        // raises 21000. Drop it below so the derived counts all
        // matching rows (with or without ORDER BY).
    } else if q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let mut q_wo = q.clone();
    q_wo.order_by = None;
    q_wo.limit_clause = None;
    q_wo.fetch = None;
    let info = analyze_corr(&q_wo, outer, true)?;
    if !grouped_ok(sel, &info) {
        return None;
    }
    if info.inner_grouped || !info.mixed.is_empty() {
        return None;
    }
    let inner_sel = inner_select(&q_wo)?;
    if let Some(having) = &inner_sel.having {
        if has_outer_qualified(having, outer) || contains_subquery(having) {
            return None;
        }
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if agg || win {
        return None;
    }
    let inner_aliases = inner_aliases_of(&q_wo);
    let alias = fresh_alias(outer, &inner_aliases);
    let mut proj = key_projection(&info);
    proj.push(proj_as(count_star_call()?, "__cnt"));
    proj.push(proj_as(agg_call("max", &projection)?, "__o"));
    let derived = build_derived(&q_wo, &info, proj, false, true, true);
    let on = on_for_pairs(&alias, &info);
    let cnt_col = compound(&alias, "__cnt");
    let out_col = compound(&alias, "__o");
    let replacement = case_expr(
        vec![(
            binop(cnt_col, sast::BinaryOperator::Gt, long_lit(1)),
            zero_arg_call("pg_cardinality_error")?,
        )],
        out_col,
    );
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

fn plan_scalar_skip_level(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q_mid) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let inner_sel = inner_select(q_mid)?;
    if inner_sel.having.is_some() || grouped(inner_sel) {
        return None;
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if win || !agg {
        return None;
    }
    let mid_aliases = inner_aliases_of(q_mid);
    if mid_aliases.is_empty() || mid_aliases.iter().any(|a| outer.contains(a)) {
        return None;
    }
    struct NestedPlan {
        derived_q: sast::Query,
        alias: String,
        key_cols: Vec<String>,
        outer_exprs: Vec<sast::Expr>,
    }
    let mut conjuncts: Vec<sast::Expr> = Vec::new();
    if let Some(sel_e) = &inner_sel.selection {
        corr_split_and(sel_e, &mut conjuncts);
    }
    let mut pairs: Vec<(sast::Expr, sast::Expr)> = Vec::new();
    let mut inner_only: Vec<sast::Expr> = Vec::new();
    let mut outer_only: Vec<sast::Expr> = Vec::new();
    let mut nested: Vec<NestedPlan> = Vec::new();
    let mut used: HashSet<String> = outer.clone();
    used.extend(mid_aliases.iter().cloned());
    for c0 in &conjuncts {
        let c = strip_nested(c0).clone();
        // Classify subquery-bearing conjuncts: exactly one scalar
        // subquery node, and no EXISTS / IN-subquery / ANY / ALL.
        let mut subs: Vec<sast::Expr> = Vec::new();
        let mut bad = false;
        let _ = walk_expr_read(&c, &mut |e: &sast::Expr| {
            match e {
                sast::Expr::Subquery(_) => subs.push(e.clone()),
                sast::Expr::Exists { .. }
                | sast::Expr::In {
                    target: sast::InTarget::Subquery(_),
                    ..
                }
                | sast::Expr::AnyOp { .. }
                | sast::Expr::AllOp { .. } => bad = true,
                _ => {}
            }
            Ok(())
        });
        if bad || subs.len() > 1 {
            return None;
        }
        if subs.len() == 1 {
            let sub_node = subs.into_iter().next().expect("one");
            let sast::Expr::Subquery(s_q) = &sub_node else {
                return None;
            };
            // The innermost subquery must not reference the middle
            // aliases at any depth.
            let s_text = s_q.to_string().to_ascii_lowercase();
            if mid_aliases
                .iter()
                .any(|a| text_refs_alias(&s_text, &a.to_ascii_lowercase()))
            {
                return None;
            }
            let info_s = analyze_corr(s_q, outer, true)?;
            if info_s.inner_grouped
                || info_s.inner_having
                || !info_s.mixed.is_empty()
                || !info_s.outer_only.is_empty()
                || info_s.inner_only.iter().any(contains_subquery)
                || info_s
                    .pairs
                    .iter()
                    .any(|(i_e, o_e)| contains_subquery(i_e) || contains_subquery(o_e))
            {
                return None;
            }
            let s_sel = inner_select(s_q)?;
            let s_proj = single_proj_expr(s_sel)?;
            if has_outer_qualified(&s_proj, outer) || contains_subquery(&s_proj) {
                return None;
            }
            let (s_agg, s_win) = agg_window_flags(&s_proj);
            if s_win || !s_agg {
                return None;
            }
            // A bare count's empty-set 0 cannot be represented by a
            // missing cross-join group (see module note above).
            if matches!(
                strip_nested(&s_proj),
                sast::Expr::Function(f) if obj_last(&f.name) == "count"
            ) {
                return None;
            }
            let s_aliases = inner_aliases_of(s_q);
            let mut taken = used.clone();
            taken.extend(s_aliases.iter().cloned());
            let nalias = fresh_alias(&taken, &HashSet::new());
            used.insert(nalias.clone());
            let j = nested.len();
            let mut proj_s: Vec<sast::SelectItem> = Vec::new();
            let mut key_cols: Vec<String> = Vec::new();
            for (k, (ie, _)) in info_s.pairs.iter().enumerate() {
                let col = format!("__nk{j}_{k}");
                proj_s.push(proj_as(ie.clone(), &col));
                key_cols.push(col);
            }
            proj_s.push(proj_as(s_proj.clone(), "__o"));
            let derived_s = build_derived(s_q, &info_s, proj_s, false, true, false);
            nested.push(NestedPlan {
                derived_q: derived_s,
                alias: nalias.clone(),
                key_cols,
                outer_exprs: info_s.pairs.iter().map(|(_, o)| o.clone()).collect(),
            });
            let mut conj = c.clone();
            if !replace_first_eq(&mut conj, &sub_node, &compound(&nalias, "__o")) {
                return None;
            }
            // After substitution the conjunct may reference only the
            // middle aliases and the innermost derived alias.
            let (qualified, _) = corr_refs(&conj);
            if qualified
                .iter()
                .any(|qq| !mid_aliases.contains(qq) && qq != &nalias)
            {
                return None;
            }
            inner_only.push(conj);
            continue;
        }
        // No subquery: mirror analyze_corr's classification.
        use SideClass::{Const, Inner, Outer};
        match &c {
            sast::Expr::BinaryOp {
                left,
                op: sast::BinaryOperator::Eq,
                right,
            } => {
                let lc = side_class(left, &mid_aliases, outer);
                let rc = side_class(right, &mid_aliases, outer);
                match (lc, rc) {
                    (Inner, Outer) => pairs.push(((**left).clone(), (**right).clone())),
                    (Outer, Inner) => pairs.push(((**right).clone(), (**left).clone())),
                    (Inner, Inner) | (Inner, Const) | (Const, Inner) | (Const, Const) => {
                        inner_only.push(c.clone())
                    }
                    (Outer, Outer) | (Outer, Const) | (Const, Outer) => outer_only.push(c.clone()),
                    _ => return None,
                }
            }
            _ => match side_class(&c, &mid_aliases, outer) {
                SideClass::Inner | SideClass::Const => inner_only.push(c.clone()),
                SideClass::Outer => outer_only.push(c.clone()),
                SideClass::Mixed => return None,
            },
        }
    }
    if nested.is_empty() || (pairs.is_empty() && outer_only.is_empty()) {
        return None;
    }
    let info_mid = CorrInfo {
        pairs,
        inner_only,
        outer_only,
        mixed: Vec::new(),
        inner_grouped: false,
        inner_having: false,
    };
    let mut taken = used.clone();
    taken.extend(mid_aliases.iter().cloned());
    let alias = fresh_alias(&taken, &mid_aliases);
    let mut proj = key_projection(&info_mid);
    for np in &nested {
        for col in &np.key_cols {
            proj.push(proj_as(compound(&np.alias, col), col));
        }
    }
    proj.push(proj_as(projection.clone(), "__o"));
    let mut derived_mid = build_derived(q_mid, &info_mid, proj, false, true, false);
    {
        let sast::SetExpr::Select(sel_m) = &mut *derived_mid.body else {
            return None;
        };
        let first = sel_m.from.first_mut()?;
        for np in &nested {
            first.joins.push(sast::Join {
                relation: sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(np.derived_q.clone()),
                    alias: Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&np.alias),
                        columns: Vec::new(),
                        at: None,
                    }),
                    sample: None,
                },
                global: false,
                join_operator: sast::JoinOperator::CrossJoin(sast::JoinConstraint::None),
            });
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel_m.group_by {
            for np in &nested {
                for col in &np.key_cols {
                    exprs.push(compound(&np.alias, col));
                }
            }
        }
    }
    let mut on = on_for_pairs(&alias, &info_mid);
    for np in &nested {
        for (col, oe) in np.key_cols.iter().zip(np.outer_exprs.iter()) {
            on = and2(
                on,
                binop(compound(&alias, col), sast::BinaryOperator::Eq, oe.clone()),
            );
        }
    }
    let out_col = compound(&alias, "__o");
    let is_count = matches!(
        strip_nested(&projection),
        sast::Expr::Function(f) if obj_last(&f.name) == "count"
    );
    let replacement = if is_count {
        case_expr(vec![(is_null(out_col.clone()), long_lit(0))], out_col)
    } else {
        out_col
    };
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived: derived_mid,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

fn const_int_expr(e: &sast::Expr) -> Option<i64> {
    match strip_nested(e) {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Number(s, _) => s.parse::<i64>().ok(),
            _ => None,
        },
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => const_int_expr(inner).map(|v| -v),
        _ => None,
    }
}

/// `(limit, offset)` when the query has `LIMIT 1` (or FETCH FIRST 1)
/// with a constant offset; `None` otherwise.
fn limit_offset_info(q: &sast::Query) -> Option<(i64, i64)> {
    let mut limit: Option<i64> = None;
    let mut offset: i64 = 0;
    if let Some(fetch) = &q.fetch {
        if fetch.with_ties || fetch.percent {
            return None;
        }
        limit = match &fetch.quantity {
            Some(e) => const_int_expr(e),
            None => Some(1),
        };
    }
    match &q.limit_clause {
        Some(sast::LimitClause::LimitOffset {
            limit: l,
            offset: o,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return None;
            }
            if let Some(le) = l {
                let v = const_int_expr(le)?;
                if limit.is_some() && limit != Some(v) {
                    return None;
                }
                limit = Some(v);
            }
            if let Some(off) = o {
                offset = const_int_expr(&off.value)?;
            }
        }
        Some(_) => return None,
        None => {}
    }
    match limit {
        Some(v) if v >= 1 && offset >= 0 => Some((v, offset)),
        _ => None,
    }
}

/// `(expr, desc, nulls_first)` for each ORDER BY item, or `None` for
/// non-expression orderings.
fn order_items_of(q: &sast::Query) -> Option<Vec<(sast::Expr, bool, Option<bool>)>> {
    let order = q.order_by.as_ref()?;
    match &order.kind {
        sast::OrderByKind::Expressions(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                if item.with_fill.is_some() {
                    return None;
                }
                let desc = matches!(item.options.sort, Some(sast::OrderBySort::Desc));
                if matches!(item.options.sort, Some(sast::OrderBySort::Using(_))) {
                    return None;
                }
                out.push((item.expr.clone(), desc, item.options.nulls_first));
            }
            Some(out)
        }
        _ => None,
    }
}

/// Non-aggregate correlated scalar subquery with `LIMIT 1` (any
/// offset, optionally with `ORDER BY ... LIMIT 1`): decorrelated either
/// by a `row_number()` window partitioned by the correlation keys (the
/// general shape, executed as a hash join over the inner rows), or —
/// for the as-of shape `q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1` —
/// by a genuine ASOF join against a derived table carrying the keys,
/// the value and the bound column, which the executor answers with
/// its sorted as-of lookup rather than a nested loop. `LIMIT n > 1`
/// is declined here (it can return more than one row): PostgreSQL
/// raises 21000 in that case, handled by `plan_scalar_cardinality`.
fn plan_scalar_limit1(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let (limit, offset) = limit_offset_info(q)?;
    // `LIMIT 1` (any offset) keeps the classic first-row/as-of
    // lowering. `LIMIT n > 1` with or without ORDER BY is NOT a
    // first-row lookup: a scalar subquery that would return more
    // than one row must raise PostgreSQL's 21000 (D3). Decline so
    // `plan_scalar_cardinality` owns it; the old "LIMIT n with
    // ORDER BY = first row" behaviour was a wrong answer.
    if limit > 1 {
        return None;
    }
    let inner_sel = inner_select(q)?;
    if grouped(inner_sel) || inner_sel.having.is_some() {
        return None;
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if agg || win {
        return None;
    }
    let orders: Vec<(sast::Expr, bool, Option<bool>)> = match &q.order_by {
        None => Vec::new(),
        Some(_) => order_items_of(q)?,
    };
    for (e, _, _) in &orders {
        if has_outer_qualified(e, outer) || contains_subquery(e) {
            return None;
        }
        let (a, w) = agg_window_flags(e);
        if a || w {
            return None;
        }
    }
    let mut q_wo = q.clone();
    q_wo.order_by = None;
    q_wo.limit_clause = None;
    q_wo.fetch = None;
    let info = analyze_corr(&q_wo, outer, true)?;
    if info.inner_grouped || info.inner_having || !grouped_ok(sel, &info) {
        return None;
    }
    let inner_aliases = inner_aliases_of(&q_wo);
    let alias = fresh_alias(outer, &inner_aliases);
    let alias_req = alias.clone();
    let finish = |mut out: CorrOut| {
        if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
            out.group_by_extra =
                CorrOut::derived_refs(&out.replacement, std::slice::from_ref(&alias_req));
        }
        Some(out)
    };

    if info.mixed.is_empty() {
        // Window shape: one derived row per key carries rank 1.
        let partition: Vec<sast::Expr> = info.pairs.iter().map(|(i, _)| i.clone()).collect();
        let rn = row_number_call(&partition, &orders)?;
        let mut proj = key_projection(&info);
        proj.push(proj_as(projection.clone(), "__o"));
        proj.push(proj_as(rn, "__rn"));
        let inner_derived = build_derived(&q_wo, &info, proj, false, false, false);
        // Filter `__rn = offset+1` inside the derived wrapper so
        // the join probes one row per key (see `wrap_rank_filter`);
        // fall back to the ON-conjunct form if wrapping fails.
        let on_keys = on_for_pairs(&alias, &info);
        let (derived, on) = match wrap_rank_filter(inner_derived.clone(), offset + 1) {
            Some(d) => (d, on_keys),
            None => (
                inner_derived,
                and2(
                    on_keys,
                    binop(
                        compound(&alias, "__rn"),
                        sast::BinaryOperator::Eq,
                        long_lit(offset + 1),
                    ),
                ),
            ),
        };
        let repl = compound(&alias, "__o");
        return finish(CorrOut::new(
            vec![JoinSpec {
                derived,
                alias,
                on,
                asof: false,
            }],
            repl,
        ));
    }

    // As-of shapes: single mixed bound. Preceding = latest row
    // at/before (or strictly before) the outer bound, ORDER BY the
    // bound column DESC; following (reverse as-of) = earliest row
    // at/after (or strictly after), ORDER BY the bound column ASC,
    // served by the executor's following-ASOF search.
    if info.mixed.len() != 1 || offset != 0 {
        return None;
    }
    let m = &info.mixed[0];
    use sast::BinaryOperator as B;
    let (following, strict) = match (m.inner_is_left, &m.op) {
        (true, B::LtEq) => (false, false),
        (true, B::Lt) => (false, true),
        (false, B::GtEq) => (false, false),
        (false, B::Gt) => (false, true),
        (true, B::GtEq) => (true, false),
        (true, B::Gt) => (true, true),
        (false, B::LtEq) => (true, false),
        (false, B::Lt) => (true, true),
        _ => return None,
    };
    if orders.len() > 1 {
        return None;
    }
    if let Some((ord_e, desc, _)) = orders.first() {
        // Preceding needs DESC, following needs ASC.
        if *desc == following
            || strip_nested(ord_e).to_string() != strip_nested(&m.inner).to_string()
        {
            return None;
        }
    }
    // A synthesized ASOF join consumes a ts-cursor slot; decline when
    // the outer select already has ASOF/LT/WINDOW joins whose specs
    // would be misaligned.
    let sel_text = sel.to_string().to_ascii_uppercase();
    if sel_text.contains("ASOF") || sel_text.contains("LT JOIN") || sel_text.contains("WINDOW JOIN")
    {
        return None;
    }
    let mut proj = key_projection(&info);
    proj.push(proj_as(projection.clone(), "__o"));
    proj.push(proj_as(m.inner.clone(), "__b"));
    let derived = build_derived(&q_wo, &info, proj, false, false, false);
    let mut parts: Vec<sast::Expr> = Vec::new();
    for (k, (_, outer_e)) in info.pairs.iter().enumerate() {
        parts.push(binop(
            compound(&alias, &format!("__k{k}")),
            B::Eq,
            outer_e.clone(),
        ));
    }
    let cmp = if strict { B::Gt } else { B::GtEq };
    parts.push(if following {
        // `right_ts >= left_ts` — executor following-ASOF form.
        binop(compound(&alias, "__b"), cmp, m.outer.clone())
    } else {
        // `left_ts >= right_ts` — executor preceding-ASOF form.
        binop(m.outer.clone(), cmp, compound(&alias, "__b"))
    });
    parts.extend(info.outer_only.iter().cloned());
    let on = corr_and_of(parts).unwrap_or_else(|| bool_lit(true));
    let repl = compound(&alias, "__o");
    finish(CorrOut::new(
        vec![JoinSpec {
            derived,
            alias,
            on,
            asof: true,
        }],
        repl,
    ))
}

/// Replace every node structurally equal to `target`.
fn replace_all_eq(expr: &mut sast::Expr, target: &sast::Expr, replacement: &sast::Expr) -> bool {
    let mut done = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if *e == *target {
            *e = replacement.clone();
            done = true;
        }
        Ok(())
    });
    done
}

/// `(limit, offset)` for a constant LIMIT/FETCH clause; `None` when
/// absent or non-constant.
fn const_limit_offset(q: &sast::Query) -> Option<(i64, i64)> {
    let mut limit: Option<i64> = None;
    let mut offset: i64 = 0;
    if let Some(fetch) = &q.fetch {
        if fetch.with_ties || fetch.percent {
            return None;
        }
        limit = match &fetch.quantity {
            Some(e) => const_int_expr(e),
            None => Some(1),
        };
    }
    match &q.limit_clause {
        Some(sast::LimitClause::LimitOffset {
            limit: l,
            offset: o,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return None;
            }
            if let Some(le) = l {
                let v = const_int_expr(le)?;
                if limit.is_some() && limit != Some(v) {
                    return None;
                }
                limit = Some(v);
            }
            if let Some(off) = o {
                offset = const_int_expr(&off.value)?;
            }
        }
        Some(_) => return None,
        None => {}
    }
    let limit = limit?;
    if limit < 0 || offset < 0 {
        return None;
    }
    Some((limit, offset))
}

/// Replace every bare `count(...)` in `expr` with the literal `0`,
/// returning whether anything changed. This yields the value an
/// aggregate projection must take on an empty group (D1): `count(*)+1`
/// becomes `0+1` = 1, a bare `count(*)` becomes 0. `walk_expr_mut` is
/// post-order, so replacements are not visited again.
fn zero_counts_in(expr: &mut sast::Expr) -> bool {
    let mut found = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if let sast::Expr::Function(f) = e {
            if f.over.is_none() && obj_last(&f.name) == "count" {
                *e = long_lit(0);
                found = true;
            }
        }
        Ok(())
    });
    found
}

struct LateralPlan {
    derived: sast::Query,
    on: sast::Expr,
    /// An ungrouped aggregate subquery always produces one row even
    /// for an empty group, so its decorrelated join must be a LEFT join.
    left_join: bool,
    /// Output columns that are bare counts (or contain them) and the
    /// value they take on the null-extended row, e.g. `("c", 0)`.
    count_fixes: Vec<(String, sast::Expr)>,
}

/// Replace structurally equal `target` nodes in this select's own
/// expressions (projection / WHERE / HAVING / GROUP BY / join ON), but
/// not inside derived subqueries. Used to coalesce a LATERAL aggregate's
/// count columns on the null-extended row created by its LEFT join.
fn replace_in_select(sel: &mut sast::Select, target: &sast::Expr, replacement: &sast::Expr) {
    let mut exprs: Vec<&mut sast::Expr> = Vec::new();
    for item in &mut sel.projection {
        match item {
            sast::SelectItem::UnnamedExpr(e) | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                exprs.push(e)
            }
            _ => {}
        }
    }
    if let Some(e) = &mut sel.selection {
        exprs.push(e);
    }
    if let Some(e) = &mut sel.having {
        exprs.push(e);
    }
    if let sast::GroupByExpr::Expressions(v, _) = &mut sel.group_by {
        for e in v {
            exprs.push(e);
        }
    }
    for twj in &mut sel.from {
        for j in &mut twj.joins {
            let c = match &mut j.join_operator {
                sast::JoinOperator::Inner(c)
                | sast::JoinOperator::Join(c)
                | sast::JoinOperator::CrossJoin(c)
                | sast::JoinOperator::Left(c)
                | sast::JoinOperator::LeftOuter(c) => Some(c),
                _ => None,
            };
            if let Some(sast::JoinConstraint::On(e)) = c {
                exprs.push(e);
            }
        }
    }
    for e in exprs {
        replace_all_eq(e, target, replacement);
    }
}

/// Decorrelate one `LATERAL (<subquery>)` factor against the aliases
/// preceding it. On success returns the derived query to join, its ON
/// condition, and the aggregate empty-group information (D1).
/// Uncorrelated laterals return the query unchanged with `ON true`
/// (the caller just drops the LATERAL marker).
fn plan_lateral_derived(
    q: &sast::Query,
    alias: &str,
    preceding: &HashSet<String>,
) -> Option<LateralPlan> {
    let inner_sel = inner_select(q)?;
    if !inner_sel.lateral_views.is_empty() {
        return None;
    }
    // Uncorrelated: not a single outer reference at its own level.
    let mut q_wo = q.clone();
    q_wo.order_by = None;
    q_wo.limit_clause = None;
    q_wo.fetch = None;
    let info = match analyze_corr(&q_wo, preceding, true) {
        Some(info) => info,
        None => {
            // Correlated only in ways analyze_corr refuses (or not at
            // all): if the query has no preceding-alias reference at
            // its own level, it is uncorrelated and safe as-is.
            let text = own_level_refs_query(q);
            if text.iter().any(|a| preceding.contains(a)) {
                return None;
            }
            return Some(LateralPlan {
                derived: q.clone(),
                on: bool_lit(true),
                left_join: false,
                count_fixes: Vec::new(),
            });
        }
    };
    if info.inner_grouped || info.inner_having {
        return None;
    }
    if alias.is_empty() {
        return None;
    }
    // Projection: outer equality expressions become their inner
    // counterparts (equal on every joined row); anything else outer
    // declines.
    let mut proj: Vec<sast::SelectItem> = Vec::new();
    let mut has_agg = false;
    let mut count_fixes: Vec<(String, sast::Expr)> = Vec::new();
    for item in &inner_sel.projection {
        let expr = match item {
            sast::SelectItem::UnnamedExpr(e) => e.clone(),
            sast::SelectItem::ExprWithAlias { expr, .. } => expr.clone(),
            _ => return None,
        };
        if contains_subquery(&expr) {
            return None;
        }
        let (agg, win) = agg_window_flags(&expr);
        if win {
            return None;
        }
        has_agg |= agg;
        let mut e2 = expr;
        for (inner_e, outer_e) in &info.pairs {
            replace_all_eq(&mut e2, outer_e, inner_e);
        }
        if has_outer_qualified(&e2, preceding) {
            return None;
        }
        // Empty-group value of this column: counts become 0, so
        // `count(*)+1` becomes 1. Applied at the outer level because
        // the null-extended row is created by the LEFT join, outside
        // the derived table (D1).
        let mut empty_expr = e2.clone();
        if zero_counts_in(&mut empty_expr) {
            if let sast::SelectItem::ExprWithAlias {
                alias: out_alias, ..
            } = item
            {
                count_fixes.push((out_alias.value.clone(), empty_expr));
            }
        }
        proj.push(match item {
            sast::SelectItem::ExprWithAlias { alias, .. } => sast::SelectItem::ExprWithAlias {
                expr: e2,
                alias: alias.clone(),
            },
            _ => sast::SelectItem::UnnamedExpr(e2),
        });
    }
    if has_agg && !info.mixed.is_empty() {
        return None;
    }
    proj.extend(key_projection(&info));
    proj.extend(mixed_projection(&info));

    // ORDER BY / LIMIT inside the lateral subquery apply per
    // preceding row: a row_number() window partitioned by the keys
    // reproduces the per-group ranking after decorrelation.
    let limit_off = const_limit_offset(q);
    let orders: Vec<(sast::Expr, bool, Option<bool>)> = match &q.order_by {
        None => Vec::new(),
        Some(_) => order_items_of(q)?,
    };
    let mut orders2: Vec<(sast::Expr, bool, Option<bool>)> = Vec::new();
    for (e, desc, nf) in orders {
        if contains_subquery(&e) {
            return None;
        }
        let (a, w) = agg_window_flags(&e);
        if a || w {
            return None;
        }
        let mut e2 = e;
        for (inner_e, outer_e) in &info.pairs {
            replace_all_eq(&mut e2, outer_e, inner_e);
        }
        if has_outer_qualified(&e2, preceding) {
            return None;
        }
        orders2.push((e2, desc, nf));
    }

    let distinct = matches!(inner_sel.distinct, Some(sast::Distinct::Distinct));
    let derived = if let Some((limit, offset)) = limit_off {
        if has_agg {
            return None;
        }
        let partition: Vec<sast::Expr> = info.pairs.iter().map(|(i, _)| i.clone()).collect();
        let rn = row_number_call(&partition, &orders2)?;
        let mut proj_rn = proj.clone();
        proj_rn.push(proj_as(rn, "__rn"));
        let inner_derived = build_derived(&q_wo, &info, proj_rn, distinct, false, false);
        let wrap_alias = "__latw";
        let mut outer_sel: sast::Select = match Parser::parse_sql(
            &GenericDialect {},
            &format!(
                "SELECT * FROM (SELECT 1 AS __rn) {wrap_alias} \
                 WHERE {wrap_alias}.__rn > 0 AND {wrap_alias}.__rn <= 1"
            ),
        )
        .ok()?
        .into_iter()
        .next()?
        {
            sast::Statement::Query(qq) => match *qq.body {
                sast::SetExpr::Select(s) => *s,
                _ => return None,
            },
            _ => return None,
        };
        outer_sel.from = vec![sast::TableWithJoins {
            relation: sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(inner_derived),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: ident(wrap_alias),
                    columns: Vec::new(),
                    at: None,
                }),
                sample: None,
            },
            joins: Vec::new(),
        }];
        outer_sel.selection = Some(and2(
            binop(
                compound(wrap_alias, "__rn"),
                sast::BinaryOperator::Gt,
                long_lit(offset),
            ),
            binop(
                compound(wrap_alias, "__rn"),
                sast::BinaryOperator::LtEq,
                long_lit(offset + limit),
            ),
        ));
        sast::Query {
            with: None,
            body: Box::new(sast::SetExpr::Select(Box::new(outer_sel))),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }
    } else {
        build_derived(&q_wo, &info, proj, distinct, has_agg, false)
    };
    let on = on_for_pairs(alias, &info);
    Some(LateralPlan {
        derived,
        on,
        left_join: has_agg,
        count_fixes,
    })
}

/// Alias names of one table factor (via a synthetic TWJ).
fn factor_aliases(tf: &sast::TableFactor) -> HashSet<String> {
    let mut out = HashSet::new();
    // Note: SRF factors name their column after the function when
    // unaliased; corr_aliases_of_tf handles the aliased case.
    let twj = sast::TableWithJoins {
        relation: tf.clone(),
        joins: Vec::new(),
    };
    corr_aliases_of_twj(&twj, &mut out);
    out
}

fn plan_any_corr(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let (left, op, quant_any) = match cand {
        sast::Expr::AnyOp {
            left, compare_op, ..
        } => (left.as_ref().clone(), compare_op.clone(), true),
        sast::Expr::AllOp {
            left, compare_op, ..
        } => (left.as_ref().clone(), compare_op.clone(), false),
        _ => return None,
    };
    let right = match cand {
        sast::Expr::AnyOp { right, .. } => right.as_ref(),
        sast::Expr::AllOp { right, .. } => right.as_ref(),
        _ => unreachable!(),
    };
    let q = as_subquery(right)?;
    // The CASE template references the left operand repeatedly; a
    // subquery-carrying left must be decorrelated first (next pass).
    if contains_subquery(&left) {
        return None;
    }
    use sast::BinaryOperator as B;
    // `= ANY` / `<> ALL` are decided by membership, not summaries:
    // they are handled by plan_in_like (WHERE conjuncts and general
    // expression positions alike).
    if (quant_any && op == B::Eq) || (!quant_any && op == B::NotEq) {
        return None;
    }
    if !matches!(op, B::Gt | B::GtEq | B::Lt | B::LtEq | B::NotEq | B::Eq) {
        return None;
    }
    if !pos.allowed(sel) {
        return None;
    }
    let info = analyze_corr(q, outer, false)?;
    if info.inner_grouped || info.inner_having {
        return None;
    }
    let inner_sel = inner_select(q)?;
    let v = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&v, outer) || contains_subquery(&v) {
        return None;
    }
    let inner_aliases = inner_aliases_of(q);
    let alias = fresh_alias(outer, &inner_aliases);
    if !info.mixed.is_empty() || !grouped_ok(sel, &info) {
        return None;
    }
    let mut proj = key_projection(&info);
    proj.push(proj_as(call("min", vec![v.clone()]), "__mn"));
    proj.push(proj_as(call("max", vec![v.clone()]), "__mx"));
    proj.push(proj_as(call_count_star(), "__n"));
    proj.push(proj_as(call("count", vec![v]), "__nn"));
    proj.push(proj_as(long_lit(1), "__m"));
    let derived = build_derived(q, &info, proj, false, true, false);
    let on = on_for_pairs(&alias, &info);
    let summaries = SummaryRefs {
        mn: compound(&alias, "__mn"),
        mx: compound(&alias, "__mx"),
        n: compound(&alias, "__n"),
        nn: compound(&alias, "__nn"),
        empty: is_null(compound(&alias, "__m")),
    };
    let replacement = any_all_case(op, quant_any, &left, &summaries);
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

fn plan_in_like(
    left: &sast::Expr,
    q: &sast::Query,
    negated: bool,
    outer: &HashSet<String>,
) -> Option<CorrOut> {
    // The left operand is referenced several times below (join ON plus
    // the CASE); a left operand carrying its own subquery must first
    // be decorrelated by the scalar planner (next loop iteration).
    if contains_subquery(left) {
        return None;
    }
    let info = analyze_corr(q, outer, false)?;
    if info.inner_grouped || info.inner_having {
        return None;
    }
    let inner_sel = inner_select(q)?;
    let v = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&v, outer) || contains_subquery(&v) {
        return None;
    }
    if !info.mixed.is_empty() {
        return None;
    }
    let inner_aliases = inner_aliases_of(q);
    // Both IN and NOT IN use an equality-marker join plus a per-key
    // has-NULL join, and an exactly-three-valued CASE (the earlier
    // boolean replacements were only WHERE-filter-equivalent: they
    // returned FALSE where PostgreSQL returns NULL for a NULL left
    // operand or a NULL element in a non-empty set, which leaks into
    // the SELECT list / CASE / HAVING positions). The CASE checks the
    // empty correlated set (`__m_b IS NULL`, i.e. no group row matched
    // the correlation keys) BEFORE the NULL-left branch, reproducing
    // PostgreSQL's empty-set identity: `x IN (∅)` is FALSE and
    // `x NOT IN (∅)` is TRUE even when `x` is NULL.
    let alias_a = fresh_alias(outer, &inner_aliases);
    let mut outer_a = outer.clone();
    outer_a.insert(alias_a.clone());
    let alias_b = fresh_alias(&outer_a, &inner_aliases);
    let mut proj_a = key_projection(&info);
    proj_a.push(proj_as(v.clone(), "__v"));
    proj_a.push(proj_as(long_lit(1), "__m"));
    let derived_a = build_derived(q, &info, proj_a, true, false, false);
    let on_a = and2(
        on_for_pairs(&alias_a, &info),
        binop(
            compound(&alias_a, "__v"),
            sast::BinaryOperator::Eq,
            left.clone(),
        ),
    );
    let hasnull_agg = call(
        "sum",
        vec![case_expr(
            vec![(is_null(v.clone()), long_lit(1))],
            long_lit(0),
        )],
    );
    let mut proj_b = key_projection(&info);
    proj_b.push(proj_as(long_lit(1), "__m"));
    proj_b.push(proj_as(hasnull_agg, "__hn"));
    let derived_b = build_derived(q, &info, proj_b, false, true, false);
    let on_b = on_for_pairs(&alias_b, &info);
    let (on_match, on_empty) = if negated {
        (false, true)
    } else {
        (true, false)
    };
    let replacement = case_expr(
        vec![
            (is_not_null(compound(&alias_a, "__m")), bool_lit(on_match)),
            (is_null(compound(&alias_b, "__m")), bool_lit(on_empty)),
            (is_null(left.clone()), null_lit()),
            (
                binop(
                    compound(&alias_b, "__hn"),
                    sast::BinaryOperator::Gt,
                    long_lit(0),
                ),
                null_lit(),
            ),
        ],
        bool_lit(on_empty),
    );
    Some(CorrOut::new(
        vec![
            JoinSpec {
                derived: derived_a,
                alias: alias_a,
                on: on_a,
                asof: false,
            },
            JoinSpec {
                derived: derived_b,
                alias: alias_b,
                on: on_b,
                asof: false,
            },
        ],
        replacement,
    ))
}

fn plan_where_in_like(conjunct: &sast::Expr, outer: &HashSet<String>) -> Option<CorrOut> {
    use sast::BinaryOperator as B;
    match strip_nested(conjunct) {
        sast::Expr::In {
            expr,
            target: sast::InTarget::Subquery(q),
            negated,
            global: false,
        } => plan_in_like(expr, q, *negated, outer),
        sast::Expr::AnyOp {
            left,
            compare_op: B::Eq,
            right,
            ..
        } => plan_in_like(left, as_subquery(right)?, false, outer),
        sast::Expr::AllOp {
            left,
            compare_op: B::NotEq,
            right,
        } => plan_in_like(left, as_subquery(right)?, true, outer),
        _ => None,
    }
}

/// Correlated `IN` / `NOT IN` / `= ANY` / `<> ALL` in a general
/// expression position (inside `NOT(...)`, `CASE`, the projection,
/// ...), as opposed to the top-level WHERE conjunct fast path in
/// `plan_where_in_like`. The replacement is the exact three-valued
/// CASE from `plan_in_like`, so NULL-producing positions (SELECT
/// list, CASE results) match PostgreSQL, not just WHERE filtering.
fn plan_in_like_expr(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    use sast::BinaryOperator as B;
    if !pos.allowed(sel) {
        return None;
    }
    match strip_nested(cand) {
        sast::Expr::In {
            expr,
            target: sast::InTarget::Subquery(q),
            negated,
            global: false,
        } => plan_in_like(expr, q, *negated, outer),
        sast::Expr::AnyOp {
            left,
            compare_op: B::Eq,
            right,
            ..
        } => plan_in_like(left, as_subquery(right)?, false, outer),
        sast::Expr::AllOp {
            left,
            compare_op: B::NotEq,
            right,
            ..
        } => plan_in_like(left, as_subquery(right)?, true, outer),
        _ => None,
    }
}

/// Collect candidate nodes of the wanted kinds in `expr` (post-order,
/// clones). Subquery *interiors* are not walked (they are not Expr
/// children), so candidates are exactly this level's nodes.
fn collect_candidates(expr: &sast::Expr, what: u32) -> Vec<sast::Expr> {
    let mut out = Vec::new();
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        let hit = match what {
            0 => matches!(e, sast::Expr::Exists { .. }),
            1 => matches!(e, sast::Expr::AnyOp { .. } | sast::Expr::AllOp { .. }),
            3 => matches!(
                e,
                sast::Expr::In {
                    target: sast::InTarget::Subquery(_),
                    global: false,
                    ..
                }
            ),
            _ => matches!(e, sast::Expr::Subquery(_)),
        };
        if hit {
            out.push(e.clone());
        }
        Ok(())
    });
    out
}

/// Iterative AND-split yielding references (the `pg_compat` version
/// clones each conjunct; used on the untrusted outer `WHERE` here so
/// a 500-deep OR conjunct is never cloned during the scan).
fn split_and_refs<'a>(expr: &'a sast::Expr, out: &mut Vec<&'a sast::Expr>) {
    let mut stack: Vec<&sast::Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            sast::Expr::BinaryOp {
                left,
                op: sast::BinaryOperator::And,
                right,
            } => {
                stack.push(right);
                stack.push(left);
            }
            other => out.push(other),
        }
    }
}

/// Replace the first node structurally equal to `target`. Equality
/// (not `to_string`) so pathological chains do not recurse through
/// `Display` on the whole tree for every visited node.
fn replace_first_eq(expr: &mut sast::Expr, target: &sast::Expr, replacement: &sast::Expr) -> bool {
    let mut done = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if !done && *e == *target {
            *e = replacement.clone();
            done = true;
        }
        Ok(())
    });
    done
}

// --- uncorrelated ANY/ALL -----------------------------------------------------

fn clone_q_with_proj(q: &sast::Query, proj_expr: sast::Expr) -> sast::Query {
    let mut c = q.clone();
    if let sast::SetExpr::Select(sel) = &mut *c.body {
        sel.projection = vec![proj_as(proj_expr, "__s")];
    }
    c
}

fn summary_scalars(q: &sast::Query) -> Option<SummaryRefs> {
    if q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let inner_sel = inner_select(q)?;
    if grouped(inner_sel) || inner_sel.having.is_some() {
        return None;
    }
    let v = single_proj_expr(inner_sel)?;
    if contains_subquery(&v) {
        return None;
    }
    let mn_q = clone_q_with_proj(q, call("min", vec![v.clone()]));
    let mx_q = clone_q_with_proj(q, call("max", vec![v.clone()]));
    let n_q = clone_q_with_proj(q, call_count_star());
    let nn_q = clone_q_with_proj(q, call("count", vec![v]));
    let n_expr = sast::Expr::Subquery(Box::new(n_q));
    Some(SummaryRefs {
        mn: sast::Expr::Subquery(Box::new(mn_q)),
        mx: sast::Expr::Subquery(Box::new(mx_q)),
        nn: sast::Expr::Subquery(Box::new(nn_q)),
        empty: binop(n_expr.clone(), sast::BinaryOperator::Eq, long_lit(0)),
        n: n_expr,
    })
}

/// `(left, op, is_any, elements)` for `<left> <op> ANY|ALL(<array>)`
/// whose right side is an `ARRAY[...]` literal or a constant array
/// (`'{1,2}'::int[]`); `None` for subquery/column right sides.
fn extracted_array_rhs(
    e: &sast::Expr,
) -> Option<(sast::Expr, sast::BinaryOperator, bool, Vec<sast::Expr>)> {
    let (left, op, any, right) = match e {
        sast::Expr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => ((**left).clone(), compare_op.clone(), true, right.as_ref()),
        sast::Expr::AllOp {
            left,
            compare_op,
            right,
        } => ((**left).clone(), compare_op.clone(), false, right.as_ref()),
        _ => return None,
    };
    let elems = match strip_nested(right) {
        sast::Expr::Array(arr) => arr.elem.clone(),
        other => match eval_const(other)? {
            ConstVal::Array(vals) => vals.iter().map(const_to_expr).collect::<Option<Vec<_>>>()?,
            _ => return None,
        },
    };
    Some((left, op, any, elems))
}

fn transform_any_uncorr_in_expr(expr: &mut sast::Expr, corr_aliases: &HashSet<String>) {
    use sast::BinaryOperator as B;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        // Extract owned pieces first so the assignment below cannot
        // conflict with borrows of `e`.
        let extracted = match &*e {
            sast::Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => Some((
                (**left).clone(),
                compare_op.clone(),
                true,
                as_subquery(right).cloned(),
            )),
            sast::Expr::AllOp {
                left,
                compare_op,
                right,
            } => Some((
                (**left).clone(),
                compare_op.clone(),
                false,
                as_subquery(right).cloned(),
            )),
            _ => None,
        };
        let Some((left, op, quant_any, Some(q))) = extracted.clone() else {
            // Not a subquery right side: an ARRAY[...] literal (or a
            // constant array text cast) folds to an OR/AND chain of
            // the comparison, which reproduces PostgreSQL's
            // three-valued ANY/ALL exactly (empty array -> the
            // identity FALSE/TRUE).
            if let Some((l, o, any, elems)) = extracted_array_rhs(&*e) {
                if !matches!(
                    o,
                    sast::BinaryOperator::Eq
                        | sast::BinaryOperator::NotEq
                        | sast::BinaryOperator::Gt
                        | sast::BinaryOperator::GtEq
                        | sast::BinaryOperator::Lt
                        | sast::BinaryOperator::LtEq
                ) {
                    return Ok(());
                }
                if contains_subquery(&l) {
                    return Ok(());
                }
                *e = if elems.is_empty() {
                    bool_lit(!any)
                } else {
                    let joiner = if any { B::Or } else { B::And };
                    let mut it = elems.into_iter();
                    let first = binop(l.clone(), o.clone(), it.next().expect("non-empty"));
                    it.fold(first, |acc, elem| {
                        binop(acc, joiner.clone(), binop(l.clone(), o.clone(), elem))
                    })
                };
            }
            return Ok(());
        };
        // Correlated to this (or an enclosing) select: leave for the
        // decorrelation pass / planner refusal.
        let qtext = q.to_string().to_ascii_lowercase();
        if corr_aliases
            .iter()
            .any(|a| text_refs_alias(&qtext, &a.to_ascii_lowercase()))
        {
            return Ok(());
        }
        // Rewriting duplicates the left operand; refuse shapes with
        // their own subqueries (bounded blow-up, clear refusal).
        if left.to_string().contains("SELECT") {
            return Ok(());
        }
        if quant_any && op == B::Eq {
            *e = sast::Expr::In {
                expr: Box::new(left),
                target: sast::InTarget::Subquery(Box::new(q)),
                negated: false,
                global: false,
            };
            return Ok(());
        }
        if !quant_any && op == B::NotEq {
            *e = sast::Expr::In {
                expr: Box::new(left),
                target: sast::InTarget::Subquery(Box::new(q)),
                negated: true,
                global: false,
            };
            return Ok(());
        }
        if !matches!(op, B::Gt | B::GtEq | B::Lt | B::LtEq | B::NotEq | B::Eq) {
            return Ok(());
        }
        if let Some(summaries) = summary_scalars(&q) {
            *e = any_all_case(op, quant_any, &left, &summaries);
        }
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Traversal
// ---------------------------------------------------------------------------

impl Rewriter {
    fn process_query(&self, q: &mut sast::Query, enclosing: &HashSet<String>) -> Result<()> {
        if let Some(with) = &mut q.with {
            for cte in with.cte_tables.iter_mut() {
                self.process_query(&mut cte.query, enclosing)?;
            }
        }
        self.process_set_expr(&mut q.body, enclosing)?;
        if let sast::SetExpr::Select(sel) = q.body.as_mut() {
            if let Some(order) = &mut q.order_by {
                self.decorrelate_order_by(sel, order)?;
            }
        }
        if let Some(order) = &mut q.order_by {
            let aliases = match q.body.as_ref() {
                sast::SetExpr::Select(sel) => {
                    let mut a = sel_aliases(sel);
                    a.extend(enclosing.iter().cloned());
                    a
                }
                _ => enclosing.clone(),
            };
            if let sast::OrderByKind::Expressions(items) = &mut order.kind {
                for item in items.iter_mut() {
                    let expr = &mut item.expr;
                    transform_any_uncorr_in_expr(expr, &aliases);
                }
            }
        }
        Ok(())
    }

    fn process_set_expr(
        &self,
        body: &mut sast::SetExpr,
        enclosing: &HashSet<String>,
    ) -> Result<()> {
        match body {
            sast::SetExpr::Select(sel) => self.process_select(sel, enclosing),
            sast::SetExpr::Query(q) => self.process_query(q, enclosing),
            sast::SetExpr::SetOperation { left, right, .. } => {
                self.process_set_expr(left, enclosing)?;
                self.process_set_expr(right, enclosing)
            }
            sast::SetExpr::Values(v) => {
                for row in v.rows.iter_mut() {
                    for e in row.iter_mut() {
                        self.process_expr_subqueries(e, enclosing)?;
                        transform_any_uncorr_in_expr(e, enclosing);
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// One LATERAL derived-table decorrelation step; `true` when a
    /// factor was rewritten (indices may have shifted).
    fn lateral_step(&self, sel: &mut sast::Select, enclosing: &HashSet<String>) -> bool {
        fn lateral_derived(tf: &sast::TableFactor) -> Option<(&sast::Query, String)> {
            match tf {
                sast::TableFactor::Derived {
                    lateral: true,
                    subquery,
                    alias,
                    ..
                } => Some((
                    subquery.as_ref(),
                    alias
                        .as_ref()
                        .map(|a| a.name.value.clone())
                        .unwrap_or_default(),
                )),
                _ => None,
            }
        }
        fn derived_factor(q: sast::Query, alias: &Option<sast::TableAlias>) -> sast::TableFactor {
            sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(q),
                alias: alias.clone(),
                sample: None,
            }
        }
        // JOIN-position laterals first (any TWJ), then the
        // second-from-item comma lateral.
        for ti in 0..sel.from.len() {
            let mut preceding = enclosing.clone();
            for prev in &sel.from[..ti] {
                corr_aliases_of_twj(prev, &mut preceding);
            }
            let mut within = {
                let mut w = preceding.clone();
                w.extend(factor_aliases(&sel.from[ti].relation));
                w
            };
            // Relation-position lateral of the second comma item:
            // moved into the first item's join list.
            if ti == 1 {
                if let Some((q, alias_name)) = lateral_derived(&sel.from[ti].relation) {
                    let q = q.clone();
                    if let Some(plan) = plan_lateral_derived(&q, &alias_name, &preceding) {
                        let LateralPlan {
                            derived,
                            on,
                            left_join: needs_left,
                            count_fixes,
                        } = plan;
                        let orig_alias = match &sel.from[ti].relation {
                            sast::TableFactor::Derived { alias, .. } => alias.clone(),
                            _ => None,
                        };
                        let mut twj = sel.from.remove(ti);
                        let moved_joins = std::mem::take(&mut twj.joins);
                        // An ungrouped aggregate lateral yields one row
                        // even on an empty group, so a LEFT join (not an
                        // inner join) keeps the outer row (D1).
                        let join_op = if needs_left {
                            sast::JoinOperator::Left(sast::JoinConstraint::On(on))
                        } else {
                            sast::JoinOperator::Inner(sast::JoinConstraint::On(on))
                        };
                        sel.from[0].joins.push(sast::Join {
                            relation: derived_factor(derived, &orig_alias),
                            global: false,
                            join_operator: join_op,
                        });
                        sel.from[0].joins.extend(moved_joins);
                        for (col, empty) in &count_fixes {
                            let ref_e = compound(&alias_name, col);
                            let repl = case_expr(
                                vec![(is_null(ref_e.clone()), empty.clone())],
                                ref_e.clone(),
                            );
                            replace_in_select(sel, &ref_e, &repl);
                        }
                        return true;
                    }
                }
            }
            for ji in 0..sel.from[ti].joins.len() {
                let join = &sel.from[ti].joins[ji];
                if let Some((q, alias_name)) = lateral_derived(&join.relation) {
                    let q = q.clone();
                    // Operator shapes we can lower.
                    let orig_cond: Option<sast::Expr> = match &join.join_operator {
                        sast::JoinOperator::Inner(c)
                        | sast::JoinOperator::Join(c)
                        | sast::JoinOperator::Left(c)
                        | sast::JoinOperator::LeftOuter(c)
                        | sast::JoinOperator::CrossJoin(c) => match c {
                            sast::JoinConstraint::On(e) => Some(e.clone()),
                            sast::JoinConstraint::None => None,
                            _ => continue,
                        },
                        _ => continue,
                    };
                    let left_side = matches!(
                        join.join_operator,
                        sast::JoinOperator::Left(_) | sast::JoinOperator::LeftOuter(_)
                    );
                    if let Some(plan) = plan_lateral_derived(&q, &alias_name, &within) {
                        let LateralPlan {
                            derived,
                            on,
                            left_join: needs_left,
                            count_fixes,
                        } = plan;
                        let orig_alias = match &sel.from[ti].joins[ji].relation {
                            sast::TableFactor::Derived { alias, .. } => alias.clone(),
                            _ => None,
                        };
                        let combined_on = match &orig_cond {
                            Some(c) => and2(on.clone(), c.clone()),
                            None => on.clone(),
                        };
                        // An aggregate lateral becomes a LEFT join so
                        // an empty inner group still yields the
                        // aggregate's one row (D1). For an inner
                        // `JOIN LATERAL ... ON <cond>` the original ON
                        // must filter *after* that LEFT join (ON ≡
                        // WHERE for an inner join); leaving it in the
                        // LEFT ON would wrongly keep a null-extended
                        // row when <cond> is true on NULLs. A genuine
                        // `LEFT JOIN LATERAL` keeps its ON as-is.
                        let (final_on, where_filter) = if needs_left && !left_side {
                            (on, orig_cond)
                        } else {
                            (combined_on, None)
                        };
                        let join_op = if left_side || needs_left {
                            sast::JoinOperator::Left(sast::JoinConstraint::On(final_on))
                        } else {
                            sast::JoinOperator::Inner(sast::JoinConstraint::On(final_on))
                        };
                        let j = &mut sel.from[ti].joins[ji];
                        j.relation = derived_factor(derived, &orig_alias);
                        j.join_operator = join_op;
                        if let Some(f) = where_filter {
                            sel.selection = Some(match sel.selection.take() {
                                Some(w) => and2(w, f),
                                None => f,
                            });
                        }
                        for (col, empty) in &count_fixes {
                            let ref_e = compound(&alias_name, col);
                            let repl = case_expr(
                                vec![(is_null(ref_e.clone()), empty.clone())],
                                ref_e.clone(),
                            );
                            replace_in_select(sel, &ref_e, &repl);
                        }
                        return true;
                    }
                }
                within.extend(factor_aliases(&sel.from[ti].joins[ji].relation));
            }
            // First-item relation lateral correlated only to the
            // enclosing query: only the uncorrelated lowering (drop
            // the marker) is possible here.
            if ti == 0 {
                if let Some((q, alias_name)) = lateral_derived(&sel.from[0].relation) {
                    let q = q.clone();
                    if let Some(plan) = plan_lateral_derived(&q, &alias_name, enclosing) {
                        if plan.on == bool_lit(true) {
                            let orig_alias = match &sel.from[0].relation {
                                sast::TableFactor::Derived { alias, .. } => alias.clone(),
                                _ => None,
                            };
                            sel.from[0].relation = derived_factor(plan.derived, &orig_alias);
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    fn transform_lateral_select(
        &self,
        sel: &mut sast::Select,
        enclosing: &HashSet<String>,
    ) -> Result<()> {
        if sel.from.is_empty() || has_wildcard(sel) {
            return Ok(());
        }
        for _ in 0..32 {
            if !self.lateral_step(sel, enclosing) {
                break;
            }
        }
        Ok(())
    }

    fn process_select(&self, sel: &mut sast::Select, enclosing: &HashSet<String>) -> Result<()> {
        // 0. LATERAL derived tables referencing preceding FROM items
        //    become decorrelated joins.
        self.transform_lateral_select(sel, enclosing)?;
        // 1. Recurse into existing FROM subqueries / join conditions.
        let pre_aliases = sel_aliases(sel);
        let mut inside = pre_aliases.clone();
        inside.extend(enclosing.iter().cloned());
        for tfj in sel.from.iter_mut() {
            self.recurse_twj(tfj, &inside)?;
        }
        // 2. Constant TVFs in FROM -> derived tables.
        for tfj in sel.from.iter_mut() {
            self.transform_twj(tfj)?;
        }
        // 3. `_pg_expandarray(catalog-key-vector)` SRFs in the projection
        //    -> joins against `_key_columns` producing (attnum, ordinality).
        self.transform_expandarray_srf(sel)?;
        // 3b. SQLAlchemy's zipped unnest(indkey) + generate_subscripts(indkey)
        //     projection SRFs -> one correlated _key_columns join.
        self.transform_catalog_key_proj_srf(sel)?;
        // 3a. Single constant SRF in the projection -> cross join.
        self.transform_proj_srf(sel)?;
        // 4. Recurse into subqueries in this select's expressions.
        let own_aliases = sel_aliases(sel);
        let mut ctx = own_aliases.clone();
        ctx.extend(enclosing.iter().cloned());
        for item in sel.projection.iter_mut() {
            match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                    self.process_expr_subqueries(e, &ctx)?;
                }
                _ => {}
            }
        }
        if let Some(e) = &mut sel.selection {
            self.process_expr_subqueries(e, &ctx)?;
        }
        if let Some(e) = &mut sel.having {
            self.process_expr_subqueries(e, &ctx)?;
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
            for e in exprs.iter_mut() {
                self.process_expr_subqueries(e, &ctx)?;
            }
        }
        // 5. `count(DISTINCT (a, b, ...))` tuple aggregates (ungrouped
        //    selects) become a scalar count over a DISTINCT derived
        //    table; grouped shapes stay planner-refused.
        self.transform_count_distinct_tuple(sel)?;
        // 6. Correlated-subquery decorrelation at this level.
        self.decorrelate_select(sel, &own_aliases)?;
        // 7. Uncorrelated ANY/ALL in this select's expressions.
        transform_any_uncorr_select(self, sel, &ctx);
        Ok(())
    }

    fn recurse_twj(&self, tfj: &mut sast::TableWithJoins, ctx: &HashSet<String>) -> Result<()> {
        self.recurse_factor(&mut tfj.relation, ctx)?;
        for j in tfj.joins.iter_mut() {
            self.recurse_factor(&mut j.relation, ctx)?;
            if let sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Join(sast::JoinConstraint::On(e))
            | sast::JoinOperator::CrossJoin(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) = &mut j.join_operator
            {
                self.process_expr_subqueries(e, ctx)?;
            }
        }
        Ok(())
    }

    fn recurse_factor(&self, tf: &mut sast::TableFactor, ctx: &HashSet<String>) -> Result<()> {
        match tf {
            sast::TableFactor::Derived { subquery, .. } => self.process_query(subquery, ctx),
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.recurse_twj(table_with_joins, ctx),
            sast::TableFactor::TableFunction { expr, .. } => {
                self.process_expr_subqueries(expr, ctx)
            }
            sast::TableFactor::Table {
                args: Some(targs), ..
            } => {
                for a in targs.args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        self.process_expr_subqueries(e, ctx)?;
                    }
                }
                Ok(())
            }
            sast::TableFactor::Function { args, .. } => {
                for a in args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        self.process_expr_subqueries(e, ctx)?;
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn process_expr_subqueries(&self, expr: &mut sast::Expr, ctx: &HashSet<String>) -> Result<()> {
        walk_expr_mut(expr, &mut |e: &mut sast::Expr| match e {
            sast::Expr::Subquery(q) => self.process_query(q, ctx),
            sast::Expr::Exists { subquery, .. } => self.process_query(subquery, ctx),
            sast::Expr::In {
                target: sast::InTarget::Subquery(q),
                ..
            } => self.process_query(q, ctx),
            _ => Ok(()),
        })
    }

    // --- FROM TVFs -----------------------------------------------------------

    fn transform_twj(&self, tfj: &mut sast::TableWithJoins) -> Result<()> {
        self.transform_factor(&mut tfj.relation)?;
        for j in tfj.joins.iter_mut() {
            // SQLAlchemy / pgjdbc index & PK reflection joins
            // `LATERAL unnest(ix.indkey) WITH ORDINALITY` (or
            // `unnest(co.conkey)`). The argument is a row-dependent catalog
            // column, which a FROM TVF cannot express here. Lower it to a
            // plain join against the synthetic `_key_columns` view and add
            // the correlation predicate to the join's ON clause.
            self.rewrite_key_unnest(j);
            self.transform_factor(&mut j.relation)?;
        }
        Ok(())
    }

    /// Rewrite `JOIN LATERAL unnest(<catalog-array-col>) WITH ORDINALITY
    /// AS u(attnum, ordinality) ON ...` into a join against `_key_columns`.
    /// Returns without touching the join for every other shape.
    fn rewrite_key_unnest(&self, join: &mut sast::Join) {
        let (arg, alias) = match &mut join.relation {
            sast::TableFactor::Function {
                lateral: true,
                name,
                args,
                with_ordinality: true,
                alias,
                ..
            } if obj_last(name) == "unnest" && args.len() == 1 => {
                let arg = match &args[0] {
                    sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => e.clone(),
                    _ => return,
                };
                (arg, alias.take())
            }
            sast::TableFactor::UNNEST {
                alias,
                array_exprs,
                with_ordinality: true,
                ..
            } if array_exprs.len() == 1 => (array_exprs[0].clone(), alias.take()),
            _ => return,
        };
        // The array argument must be a (possibly qualified) reference to a
        // catalog key column. `indkey` lives on pg_index (backed by the
        // index oid); `conkey` lives on pg_constraint (the constraint oid).
        let parts: Vec<String> = match &arg {
            sast::Expr::CompoundIdentifier(ids) => {
                ids.iter().map(|i| i.value.to_ascii_lowercase()).collect()
            }
            sast::Expr::Identifier(id) => vec![id.value.to_ascii_lowercase()],
            _ => return,
        };
        let col = parts.last().map(String::as_str).unwrap_or("");
        let oid_col = match col {
            "indkey" => "indexrelid",
            "conkey" => "oid",
            _ => return,
        };
        let outer = if parts.len() >= 2 {
            parts[parts.len() - 2].clone()
        } else {
            return;
        };
        let alias_name = alias
            .as_ref()
            .map(|a| a.name.value.clone())
            .unwrap_or_else(|| "u".to_string());

        join.relation = sast::TableFactor::Table {
            name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(
                "_key_columns",
            ))]),
            alias,
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_directives: Vec::new(),
            inheritance: None,
        };
        let pred = binop(
            compound(&alias_name, "relid"),
            sast::BinaryOperator::Eq,
            compound(&outer, oid_col),
        );
        let constraint = match &mut join.join_operator {
            sast::JoinOperator::Join(c)
            | sast::JoinOperator::Inner(c)
            | sast::JoinOperator::Left(c)
            | sast::JoinOperator::LeftOuter(c)
            | sast::JoinOperator::Right(c)
            | sast::JoinOperator::RightOuter(c)
            | sast::JoinOperator::FullOuter(c)
            | sast::JoinOperator::CrossJoin(c) => Some(c),
            _ => None,
        };
        if let Some(c) = constraint {
            match c {
                sast::JoinConstraint::On(e) => {
                    let old = e.clone();
                    *e = and2(old, pred);
                }
                other => *other = sast::JoinConstraint::On(pred),
            }
        }
    }

    fn tvf_to_derived(
        &self,
        fname: &str,
        arg_exprs: &[sast::Expr],
        with_ordinality: bool,
    ) -> Result<Option<(sast::Query, Vec<String>)>> {
        let Some((gen, mut col_names)) = gen_tvf_rows(fname, arg_exprs, self.memory_limit)? else {
            return Ok(None);
        };
        if with_ordinality {
            match append_ordinality(gen, &mut col_names) {
                Some(q) => Ok(Some((q, col_names))),
                None => Ok(None),
            }
        } else {
            match build_union_query(&gen, &col_names) {
                Some(q) => Ok(Some((q, col_names))),
                None => Ok(None),
            }
        }
    }

    fn transform_factor(&self, tf: &mut sast::TableFactor) -> Result<()> {
        match tf {
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.transform_twj(table_with_joins),
            sast::TableFactor::Table {
                name,
                alias,
                args: Some(targs),
                with_ordinality,
                ..
            } => {
                let fname = obj_last(name);
                if fname != "generate_series" && fname != "unnest" {
                    return Ok(());
                }
                let Some(arg_exprs) = table_fn_args(&targs.args) else {
                    return Ok(());
                };
                let Some((query, _cols)) =
                    self.tvf_to_derived(&fname, &arg_exprs, *with_ordinality)?
                else {
                    return Ok(());
                };
                let final_alias = match alias.take() {
                    // PostgreSQL: a bare alias on a single-output
                    // TVF renames the output column (`FROM
                    // generate_series(1,2) g`); with an explicit
                    // column list the user's names win (M6).
                    Some(mut a) => {
                        if a.columns.is_empty() && _cols.len() == 1 {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                        Some(a)
                    }
                    None => Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&fname),
                        columns: Vec::new(),
                        at: None,
                    }),
                };
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: final_alias,
                    sample: None,
                };
                Ok(())
            }
            sast::TableFactor::TableFunction { expr, alias } => {
                let Some((fname, arg_exprs)) = call_args(expr) else {
                    return Ok(());
                };
                if fname != "generate_series" && fname != "unnest" {
                    return Ok(());
                }
                let Some((query, _cols)) = self.tvf_to_derived(&fname, &arg_exprs, false)? else {
                    return Ok(());
                };
                let final_alias = match alias.take() {
                    // PostgreSQL: a bare alias on a single-output
                    // TVF renames the output column (`FROM
                    // generate_series(1,2) g`); with an explicit
                    // column list the user's names win (M6).
                    Some(mut a) => {
                        if a.columns.is_empty() && _cols.len() == 1 {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                        Some(a)
                    }
                    None => Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&fname),
                        columns: Vec::new(),
                        at: None,
                    }),
                };
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: final_alias,
                    sample: None,
                };
                Ok(())
            }
            sast::TableFactor::Function {
                name,
                args,
                with_ordinality,
                alias,
                ..
            } => {
                let fname = obj_last(name);
                if fname != "generate_series" && fname != "unnest" {
                    return Ok(());
                }
                let Some(arg_exprs) = table_fn_args(args) else {
                    return Ok(());
                };
                let Some((query, _cols)) =
                    self.tvf_to_derived(&fname, &arg_exprs, *with_ordinality)?
                else {
                    return Ok(());
                };
                let final_alias = match alias.take() {
                    // PostgreSQL: a bare alias on a single-output
                    // TVF renames the output column (`FROM
                    // generate_series(1,2) g`); with an explicit
                    // column list the user's names win (M6).
                    Some(mut a) => {
                        if a.columns.is_empty() && _cols.len() == 1 {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                        Some(a)
                    }
                    None => Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&fname),
                        columns: Vec::new(),
                        at: None,
                    }),
                };
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: final_alias,
                    sample: None,
                };
                Ok(())
            }
            sast::TableFactor::UNNEST {
                array_exprs,
                alias,
                with_ordinality,
                with_offset: false,
                ..
            } => {
                let arg_exprs = array_exprs.clone();
                let Some((query, _cols)) =
                    self.tvf_to_derived("unnest", &arg_exprs, *with_ordinality)?
                else {
                    return Ok(());
                };
                let mut taken_alias = alias.take();
                if _cols.len() == 1 {
                    if let Some(a) = &mut taken_alias {
                        if a.columns.is_empty() {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                    }
                }
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: taken_alias,
                    sample: None,
                };
                Ok(())
            }
            _ => Ok(()),
        }
    }

    // --- SELECT-list SRF ------------------------------------------------------

    /// Expand `information_schema._pg_expandarray(<catalog key vector>)`
    /// set-returning functions in the SELECT list into joins against the
    /// synthetic `_key_columns` view. Each call yields `(x, n)` rows: `x`
    /// is a key column's `attnum`, `n` its 1-based ordinality. pgjdbc's
    /// getPrimaryKeys/getIndexInfo use `(...).n` for KEY_SEQ and
    /// ORDINAL_POSITION; SQLAlchemy's multi-column reflection uses the
    /// same vectors. The expansion is correlated to the catalog owner's
    /// oid and, for `pg_attribute` joins, to `attnum` so one row is
    /// produced per key column rather than a cross product.
    fn transform_expandarray_srf(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel) || sel.having.is_some() || !sel.lateral_views.is_empty() {
            return Ok(());
        }
        // One entry per distinct key vector argument: the same vector is
        // referenced bare and through `.n` in pgjdbc's queries, and must
        // expand once.
        let mut args: Vec<(sast::Expr, String, String)> = Vec::new();
        for item in &sel.projection {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            // `walk_expr_read` does not descend into CompoundFieldAccess
            // roots, so inspect those nodes explicitly (the common
            // `(…_pg_expandarray(…)).n` shape).
            let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
                let probe = match x {
                    sast::Expr::CompoundFieldAccess { root, .. } => unwrap_nested(root),
                    other => other,
                };
                if let sast::Expr::Function(f) = probe {
                    if obj_last(&f.name) == "_pg_expandarray" && f.over.is_none() {
                        if let Some((_, a)) = call_args(probe) {
                            if a.len() == 1 {
                                if let Some((oid_col, outer)) = expandarray_key_arg(&a[0]) {
                                    if !args.iter().any(|(old, _, _)| *old == a[0]) {
                                        args.push((a[0].clone(), oid_col, outer));
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        if args.is_empty() {
            return Ok(());
        }
        // Find the pg_attribute alias, if any, to correlate key positions
        // and avoid an attnum x key cross product.
        let attr_alias = sel.from.iter().find_map(|twj| {
            let mut factors =
                std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation));
            factors.find_map(|tf| match tf {
                sast::TableFactor::Table {
                    name,
                    alias: Some(a),
                    ..
                } if obj_last(name) == "pg_attribute" => Some(a.name.value.clone()),
                _ => None,
            })
        });
        let existing = sel_aliases(sel);
        let mut aliases: Vec<String> = Vec::with_capacity(args.len());
        for (idx, (_arg, oid_col, outer)) in args.iter().enumerate() {
            let mut alias = format!("__esuyo_exp{}", idx);
            let mut k = 0usize;
            while existing.contains(&alias) {
                k += 1;
                alias = format!("__esuyo_exp{}_{}", idx, k);
            }
            aliases.push(alias.clone());
            sel.from.push(sast::TableWithJoins {
                relation: sast::TableFactor::Table {
                    name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(
                        "_key_columns",
                    ))]),
                    alias: Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&alias),
                        columns: Vec::new(),
                        at: None,
                    }),
                    args: None,
                    with_hints: Vec::new(),
                    version: None,
                    with_ordinality: false,
                    partitions: Vec::new(),
                    json_path: None,
                    sample: None,
                    index_directives: Vec::new(),
                    inheritance: None,
                },
                joins: Vec::new(),
            });
            let mut pred = binop(
                compound(&alias, "relid"),
                sast::BinaryOperator::Eq,
                compound(outer, oid_col),
            );
            if let Some(a) = &attr_alias {
                pred = and2(
                    pred,
                    binop(
                        compound(a, "attnum"),
                        sast::BinaryOperator::Eq,
                        compound(&alias, "attnum"),
                    ),
                );
            }
            sel.selection = Some(match sel.selection.take() {
                Some(old) => and2(old, pred),
                None => pred,
            });
        }
        // Pass 1: replace `(..._pg_expandarray(...)).x/.n` composites.
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_mut(e, &mut |x: &mut sast::Expr| {
                if let sast::Expr::CompoundFieldAccess { root, access_chain } = x {
                    if is_expandarray_call(root) && access_chain.len() == 1 {
                        if let sast::AccessExpr::Dot(field) = &access_chain[0] {
                            let fname = dot_field(field);
                            if fname.eq_ignore_ascii_case("n") || fname.eq_ignore_ascii_case("x") {
                                if let Some((_, a)) = call_args(unwrap_nested(root)) {
                                    if a.len() == 1 {
                                        if let Some(pos) =
                                            args.iter().position(|(old, _, _)| *old == a[0])
                                        {
                                            let col = if fname.eq_ignore_ascii_case("n") {
                                                "ordinality"
                                            } else {
                                                "attnum"
                                            };
                                            *x = compound(&aliases[pos], col);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        // Pass 2: replace remaining bare calls (the `KEYS` column).
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_mut(e, &mut |x: &mut sast::Expr| {
                if is_expandarray_call(x) {
                    if let Some((_, a)) = call_args(x) {
                        if a.len() == 1 {
                            if let Some(pos) = args.iter().position(|(old, _, _)| *old == a[0]) {
                                // Bare `_pg_expandarray(key)` projection
                                // (pgjdbc's KEYS column): render the
                                // `(attnum, ordinality)` record text rather
                                // than a bare integer.
                                *x = mk_call(
                                    "__expandarray_record",
                                    vec![
                                        compound(&aliases[pos], "attnum"),
                                        compound(&aliases[pos], "ordinality"),
                                    ],
                                );
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        Ok(())
    }

    /// SQLAlchemy's constraint/index reflection issues two *row-dependent*
    /// set-returning functions in the same projection subquery over a catalog
    /// key vector:
    ///
    ///   unnest(pg_index.indkey) AS attnum
    ///   generate_subscripts(pg_index.indkey, 1) AS ord
    ///
    /// PostgreSQL zips these in lockstep. `transform_proj_srf` only handles a
    /// single *constant* SRF, so this shape was left for the planner to
    /// refuse. Rewrite both calls into one join against `_key_columns`
    /// (attnum, ordinality, relid), correlated on the owning index/constraint
    /// oid. This is the same mechanism as `transform_expandarray_srf`, but for
    /// the `unnest`/`generate_subscripts` spelling SQLAlchemy uses.
    fn transform_catalog_key_proj_srf(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel) || sel.having.is_some() || !sel.lateral_views.is_empty() {
            return Ok(());
        }
        // (key-vector arg, oid column on owner, owner alias)
        let mut unnests: Vec<(sast::Expr, String, String)> = Vec::new();
        let mut gsubs: Vec<(sast::Expr, String, String)> = Vec::new();
        for item in &sel.projection {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
                if let sast::Expr::Function(f) = x {
                    let name = obj_last(&f.name);
                    if f.over.is_none() && (name == "unnest" || name == "generate_subscripts") {
                        if let Some((_, a)) = call_args(x) {
                            if let Some(first) = a.first() {
                                if let Some((oid_col, outer)) = expandarray_key_arg(first) {
                                    let entry = (first.clone(), oid_col, outer);
                                    let target = if name == "unnest" {
                                        &mut unnests
                                    } else {
                                        &mut gsubs
                                    };
                                    if !target.iter().any(|(old, _, _)| *old == *first) {
                                        target.push(entry);
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        // Only rewrite vectors that appear in *both* roles (the zipped pair).
        let mut keys: Vec<(sast::Expr, String, String)> = Vec::new();
        for (arg, oid_col, outer) in &unnests {
            if gsubs.iter().any(|(a, _, _)| a == arg) {
                keys.push((arg.clone(), oid_col.clone(), outer.clone()));
            }
        }
        if keys.is_empty() {
            return Ok(());
        }
        let existing = sel_aliases(sel);
        let mut aliases: Vec<String> = Vec::with_capacity(keys.len());
        for (idx, (_arg, oid_col, outer)) in keys.iter().enumerate() {
            let mut alias = format!("__esuyo_kc{}", idx);
            let mut k = 0usize;
            while existing.contains(&alias) {
                k += 1;
                alias = format!("__esuyo_kc{}_{}", idx, k);
            }
            aliases.push(alias.clone());
            sel.from.push(sast::TableWithJoins {
                relation: sast::TableFactor::Table {
                    name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(
                        "_key_columns",
                    ))]),
                    alias: Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&alias),
                        columns: Vec::new(),
                        at: None,
                    }),
                    args: None,
                    with_hints: Vec::new(),
                    version: None,
                    with_ordinality: false,
                    partitions: Vec::new(),
                    json_path: None,
                    sample: None,
                    index_directives: Vec::new(),
                    inheritance: None,
                },
                joins: Vec::new(),
            });
            let pred = binop(
                compound(&alias, "relid"),
                sast::BinaryOperator::Eq,
                compound(outer, oid_col),
            );
            sel.selection = Some(match sel.selection.take() {
                Some(old) => and2(old, pred),
                None => pred,
            });
        }
        // Replace unnest(<keyvec>) -> <alias>.attnum and
        // generate_subscripts(<keyvec>, ...) -> <alias>.ordinality.
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_mut(e, &mut |x: &mut sast::Expr| {
                if let sast::Expr::Function(f) = x {
                    let name = obj_last(&f.name);
                    if f.over.is_none() && (name == "unnest" || name == "generate_subscripts") {
                        if let Some((_, a)) = call_args(x) {
                            if let Some(first) = a.first() {
                                if let Some(pos) = keys.iter().position(|(old, _, _)| old == first)
                                {
                                    let col = if name == "unnest" {
                                        "attnum"
                                    } else {
                                        "ordinality"
                                    };
                                    *x = compound(&aliases[pos], col);
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        Ok(())
    }

    fn transform_proj_srf(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel) || sel.having.is_some() || !sel.lateral_views.is_empty() {
            return Ok(());
        }
        // Find every generate_series/unnest call in the projection.
        let mut calls: Vec<(String, Vec<sast::Expr>, sast::Expr)> = Vec::new();
        for item in sel.projection.iter() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => e,
                sast::SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => continue,
            };
            let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
                if let sast::Expr::Function(f) = x {
                    let name = obj_last(&f.name);
                    if (name == "generate_series" || name == "unnest") && f.over.is_none() {
                        if let Some((_, args)) = call_args(x) {
                            calls.push((name, args, x.clone()));
                        }
                    }
                }
                Ok(())
            });
        }
        if calls.is_empty() {
            return Ok(());
        }
        if calls.len() > 1 {
            // PostgreSQL cycles multiple SRFs (zip with wraparound);
            // a cross join would be silently wrong, so refuse when
            // they are constant (the only shapes we could expand).
            let all_const = calls
                .iter()
                .all(|(_, args, _)| args.iter().all(|a| eval_const(a).is_some()));
            if all_const {
                return Err(Error::Unsupported(
                    "multiple set-returning functions in the SELECT list are not supported \
                     (use a single FROM clause TVF)"
                        .to_string(),
                ));
            }
            return Ok(());
        }
        let (fname, arg_exprs, call_node) = calls.into_iter().next().expect("one");
        let Some((gen, col_names)) = gen_tvf_rows(&fname, &arg_exprs, self.memory_limit)? else {
            return Ok(());
        };
        if col_names.len() != 1 {
            return Err(Error::Unsupported(
                "multi-column unnest() in the SELECT list is not supported \
                 (use FROM unnest(...))"
                    .to_string(),
            ));
        }
        let col_name = col_names[0].clone();
        let Some(query) = build_union_query(&gen, &col_names) else {
            return Ok(());
        };
        let existing = sel_aliases(sel);
        let mut alias = "__esuyo_srf".to_string();
        let mut k = 0usize;
        while existing.contains(&alias) {
            k += 1;
            alias = format!("__esuyo_srf{k}");
        }
        sel.from.push(sast::TableWithJoins {
            relation: sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(query),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: ident(&alias),
                    columns: vec![sast::TableAliasColumnDef::from_name(col_name.clone())],
                    at: None,
                }),
                sample: None,
            },
            joins: Vec::new(),
        });
        let replacement = compound(&alias, &col_name);
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => e,
                sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            replace_first_eq(e, &call_node, &replacement);
        }
        Ok(())
    }

    // --- decorrelation ---------------------------------------------------------

    // --- count(DISTINCT tuple) ------------------------------------------
    //
    // PostgreSQL counts distinct row values: duplicates collapse with
    // NULL-extended equality (NULL components compare equal), and a
    // row value whose fields are *all* NULL is itself NULL, so
    // `count` skips it. For an ungrouped aggregate select this is
    // exactly `(SELECT count(*) FROM (SELECT DISTINCT <elems> FROM
    // <from> WHERE <selection> AND <filter> AND NOT (every elem IS
    // NULL)) __dt)`: the inner FROM/WHERE are replicated verbatim
    // (references resolve to the replicated tables, which are the
    // same rows), DISTINCT provides the null-extended dedup, and the
    // NOT-all-NULL conjunct reproduces the null-row skip. Grouped
    // selects would need per-group correlation with alias renaming;
    // those stay refused by the planner rather than risk a
    // whole-table count leaking into every group.

    fn transform_count_distinct_tuple(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel)
            || sel.top.is_some()
            || sel.prewhere.is_some()
            || !sel.lateral_views.is_empty()
            || sel.qualify.is_some()
            || !sel.connect_by.is_empty()
            || !sel.cluster_by.is_empty()
            || !sel.distribute_by.is_empty()
            || !sel.sort_by.is_empty()
            || sel.into.is_some()
        {
            return Ok(());
        }
        for _ in 0..16 {
            let mut cand: Option<(Vec<sast::Expr>, Option<sast::Expr>, sast::Expr)> = None;
            let mut in_having = false;
            for item in sel.projection.iter() {
                let e = match item {
                    sast::SelectItem::UnnamedExpr(e) => e,
                    sast::SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => continue,
                };
                if let Some(c) = find_tuple_count(e) {
                    cand = Some(c);
                    break;
                }
            }
            if cand.is_none() {
                if let Some(h) = &sel.having {
                    if let Some(c) = find_tuple_count(h) {
                        cand = Some(c);
                        in_having = true;
                    }
                }
            }
            let Some((elems, filter, node)) = cand else {
                break;
            };
            let existing = sel_aliases(sel);
            let mut alias = "__es_dt".to_string();
            let mut k = 0usize;
            while existing.contains(&alias) {
                k += 1;
                alias = format!("__es_dt{k}");
            }
            let repl = tuple_count_subquery(sel, &elems, filter.as_ref(), &alias);
            // Keep the outer select an aggregate query (one row, even
            // when it was the only aggregate): `count(*)` marks it
            // without changing the value (`* 0` and `* 1` are exact
            // for the bigint both sides carry).
            let repl = binop(
                binop(repl, sast::BinaryOperator::Multiply, long_lit(1)),
                sast::BinaryOperator::Plus,
                binop(
                    call_count_star(),
                    sast::BinaryOperator::Multiply,
                    long_lit(0),
                ),
            );
            let done = if in_having {
                match &mut sel.having {
                    Some(h) => replace_first_eq(h, &node, &repl),
                    None => false,
                }
            } else {
                let mut done = false;
                for item in sel.projection.iter_mut() {
                    let e = match item {
                        sast::SelectItem::UnnamedExpr(e) => e,
                        sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                        _ => continue,
                    };
                    if !done {
                        done = replace_first_eq(e, &node, &repl);
                    }
                }
                done
            };
            if !done {
                break;
            }
        }
        Ok(())
    }

    fn decorrelate_select(&self, sel: &mut sast::Select, _own: &HashSet<String>) -> Result<()> {
        if sel.from.is_empty() || has_wildcard(sel) {
            return Ok(());
        }
        for _ in 0..32 {
            let outer = sel_aliases(sel);
            // 1. WHERE-conjunct IN / NOT IN / = ANY / <> ALL. Split
            //    by reference: `corr_split_and` clones each conjunct,
            //    and a single 500-deep OR conjunct recursed in clone
            //    glue and overflowed the stack (Finding 8). Clones
            //    happen only once a conjunct actually plans.
            let mut did = false;
            let planned_in: Option<(Vec<sast::Expr>, CorrOut)> = {
                let mut found: Option<(Vec<sast::Expr>, CorrOut)> = None;
                if let Some(selection) = &sel.selection {
                    let mut conjuncts: Vec<&sast::Expr> = Vec::new();
                    split_and_refs(selection, &mut conjuncts);
                    for (idx, conj) in conjuncts.iter().enumerate() {
                        if let Some(out) = plan_where_in_like(conj, &outer) {
                            let mut new_conjuncts: Vec<sast::Expr> =
                                conjuncts.iter().map(|e| (*e).clone()).collect();
                            new_conjuncts[idx] = out.replacement.clone();
                            found = Some((new_conjuncts, out));
                            break;
                        }
                    }
                }
                found
            };
            if let Some((new_conjuncts, out)) = planned_in {
                sel.selection = corr_and_of(new_conjuncts);
                push_joins(sel, out.joins);
                did = true;
            }
            if did {
                continue;
            }
            // 2. EXISTS / ANY-ALL / scalar candidates in WHERE, then
            //    the projection.
            let mut applied = false;
            for (pos, field_exprs) in [
                (Pos::Where, FieldExprs::Selection),
                (Pos::Having, FieldExprs::Having),
                (Pos::Proj, FieldExprs::Projection),
            ] {
                if applied {
                    break;
                }
                // Plan against borrowed expressions: cloning a
                // 500-deep AND/OR chain here recursed (clone/drop
                // glue over the whole tree) and overflowed the stack
                // on long flat chains (Finding 8 regression).
                let planned: Option<(sast::Expr, CorrOut)> = {
                    let exprs: Vec<&sast::Expr> = match field_exprs {
                        FieldExprs::Selection => match &sel.selection {
                            Some(e) => vec![e],
                            None => Vec::new(),
                        },
                        FieldExprs::Having => match &sel.having {
                            Some(e) => vec![e],
                            None => Vec::new(),
                        },
                        FieldExprs::Projection => sel
                            .projection
                            .iter()
                            .filter_map(|i| match i {
                                sast::SelectItem::UnnamedExpr(e) => Some(e),
                                sast::SelectItem::ExprWithAlias { expr, .. } => Some(expr),
                                _ => None,
                            })
                            .collect(),
                    };
                    let mut found = None;
                    for expr in &exprs {
                        if let Some(p) = try_field_planners(expr, sel, &outer, pos) {
                            found = Some(p);
                            break;
                        }
                    }
                    found
                };
                if let Some((cand, out)) = planned {
                    // Replace in the live field (first structural
                    // match of the candidate, so identical twins are
                    // handled one per iteration).
                    let replaced = match field_exprs {
                        FieldExprs::Selection => match &mut sel.selection {
                            Some(e) => replace_first_eq(e, &cand, &out.replacement),
                            None => false,
                        },
                        FieldExprs::Having => match &mut sel.having {
                            Some(e) => replace_first_eq(e, &cand, &out.replacement),
                            None => false,
                        },
                        FieldExprs::Projection => {
                            let mut done = false;
                            for item in sel.projection.iter_mut() {
                                let e = match item {
                                    sast::SelectItem::UnnamedExpr(e) => e,
                                    sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                                    _ => continue,
                                };
                                if !done {
                                    done = replace_first_eq(e, &cand, &out.replacement);
                                }
                            }
                            done
                        }
                    };
                    if replaced {
                        append_group_extras(sel, out.group_by_extra.clone());
                        push_joins(sel, out.joins);
                        applied = true;
                        break;
                    }
                }
            }
            if applied {
                continue;
            }
            // 3. Correlated subqueries in inner JOIN ... ON
            //    conditions. The derived join is inserted immediately
            //    after the join whose ON it decorrelates (so its ON
            //    can reference everything in scope there), and the
            //    decorrelated conjunct moves from ON to WHERE: a
            //    join's ON is planned before the inserted derived
            //    join exists, and ON -> WHERE is exact for inner
            //    joins. Outer joins keep their refusal (ON filtering
            //    of null-extended rows cannot move to WHERE).
            //    Note: plain `JOIN` parses as `JoinOperator::Join`
            //    (not `Inner`) in sqlparser — include every
            //    inner-family variant or plain JOINs are skipped.
            let mut join_applied = false;
            'joins: for ti in 0..sel.from.len() {
                for ji in 0..sel.from[ti].joins.len() {
                    let is_inner = matches!(
                        sel.from[ti].joins[ji].join_operator,
                        sast::JoinOperator::Inner(_)
                            | sast::JoinOperator::Join(_)
                            | sast::JoinOperator::CrossJoin(_)
                    );
                    if !is_inner {
                        continue;
                    }
                    // Clone the ON expression so the planners can
                    // borrow the whole select while the FROM clause
                    // is only read through indices.
                    let on_clone = match &sel.from[ti].joins[ji].join_operator {
                        sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::Join(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::CrossJoin(sast::JoinConstraint::On(e)) => e.clone(),
                        _ => continue,
                    };
                    let planned_on = try_field_planners(&on_clone, sel, &outer, Pos::JoinOn);
                    if let Some((cand, out)) = planned_on {
                        let mut conjuncts: Vec<sast::Expr> = Vec::new();
                        corr_split_and(&on_clone, &mut conjuncts);
                        let idx = conjuncts.iter().position(|c| {
                            let mut found = false;
                            let _ = walk_expr_read(c, &mut |e: &sast::Expr| {
                                if e == &cand {
                                    found = true;
                                }
                                Ok(())
                            });
                            found
                        });
                        if let Some(idx) = idx {
                            let mut moved = conjuncts.remove(idx);
                            if !replace_first_eq(&mut moved, &cand, &out.replacement) {
                                continue;
                            }
                            let new_constraint = match corr_and_of(conjuncts) {
                                Some(e) => sast::JoinConstraint::On(e),
                                None => sast::JoinConstraint::None,
                            };
                            {
                                let twj = &mut sel.from[ti];
                                match &mut twj.joins[ji].join_operator {
                                    sast::JoinOperator::Inner(c)
                                    | sast::JoinOperator::Join(c)
                                    | sast::JoinOperator::CrossJoin(c) => *c = new_constraint,
                                    _ => unreachable!("inner join checked above"),
                                }
                                for (k, spec) in out.joins.into_iter().enumerate() {
                                    twj.joins.insert(ji + 1 + k, join_from_spec(spec));
                                }
                            }
                            sel.selection = Some(match sel.selection.take() {
                                Some(w) => and2(w, moved),
                                None => moved,
                            });
                            join_applied = true;
                            break 'joins;
                        }
                    }
                }
            }
            if join_applied {
                continue;
            }
            break;
        }
        Ok(())
    }

    /// Decorrelate correlated subqueries in this query's ORDER BY
    /// (the ORDER BY lives on the `Query`, the joins on its body
    /// select).
    fn decorrelate_order_by(
        &self,
        sel: &mut sast::Select,
        order_by: &mut sast::OrderBy,
    ) -> Result<()> {
        if sel.from.is_empty() || has_wildcard(sel) {
            return Ok(());
        }
        for _ in 0..32 {
            let outer = sel_aliases(sel);
            let items: Vec<sast::Expr> = match &order_by.kind {
                sast::OrderByKind::Expressions(items) => {
                    items.iter().map(|i| i.expr.clone()).collect()
                }
                _ => return Ok(()),
            };
            let mut applied = false;
            for cand_expr in &items {
                if let Some((cand, out)) = try_field_planners(cand_expr, sel, &outer, Pos::OrderBy)
                {
                    let done = match &mut order_by.kind {
                        sast::OrderByKind::Expressions(items) => {
                            let mut done = false;
                            for item in items.iter_mut() {
                                if !done {
                                    done =
                                        replace_first_eq(&mut item.expr, &cand, &out.replacement);
                                }
                            }
                            done
                        }
                        _ => false,
                    };
                    if done {
                        append_group_extras(sel, out.group_by_extra.clone());
                        push_joins(sel, out.joins);
                        applied = true;
                        break;
                    }
                }
            }
            if !applied {
                break;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum FieldExprs {
    Selection,
    Projection,
    Having,
}

fn try_field_planners(
    expr: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<(sast::Expr, CorrOut)> {
    // EXISTS candidates first (a scalar candidate inside an EXISTS
    // subquery node is never visited — its interior is not walked).
    for cand in collect_candidates(expr, 0) {
        if let Some(out) = plan_exists(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    for cand in collect_candidates(expr, 1) {
        if let Some(out) = plan_any_corr(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    // Membership forms the summaries cannot decide: correlated
    // `= ANY` / `<> ALL` and `IN` / `NOT IN` in general positions
    // (projection, CASE, NOT(...)). `plan_any_corr` declines the
    // first two; this planner owns them with the exact CASE.
    for cand in collect_candidates(expr, 1) {
        if let Some(out) = plan_in_like_expr(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    for cand in collect_candidates(expr, 3) {
        if let Some(out) = plan_in_like_expr(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    // Scalar candidates that are the right operand of an ANY/ALL are
    // handled by plan_any_corr above; skip them here even when that
    // planner refused (the planner's Unsupported stays, loudly).
    let any_rights: HashSet<String> =
        collect_candidates(expr, 1)
            .iter()
            .filter_map(|c| match c {
                sast::Expr::AnyOp { right, .. } => as_subquery(right)
                    .map(|q| sast::Expr::Subquery(Box::new(q.clone())).to_string()),
                sast::Expr::AllOp { right, .. } => as_subquery(right)
                    .map(|q| sast::Expr::Subquery(Box::new(q.clone())).to_string()),
                _ => None,
            })
            .collect();
    for cand in collect_candidates(expr, 2) {
        if !any_rights.is_empty() && any_rights.contains(&cand.to_string()) {
            continue;
        }
        if let Some(out) = plan_scalar_limit1(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
        // Two-level correlated scalar first: `plan_scalar` would
        // happily decorrelate the middle query alone and strand the
        // innermost subquery (still referencing the outer alias)
        // inside the derived table. The skip-level planner declines
        // every shape without such a conjunct, so this order is safe.
        if let Some(out) = plan_scalar_skip_level(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
        if let Some(out) = plan_scalar(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
        // Non-aggregate scalar without LIMIT: exactly one value or
        // the PostgreSQL cardinality error (21000).
        if let Some(out) = plan_scalar_cardinality(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    None
}

/// First `count(DISTINCT (e1, ..., en))` (n >= 2) in `expr` whose
/// tuple elements contain no aggregates, windows or subqueries.
/// Returns (elements, FILTER expr, the whole node for replacement).
fn find_tuple_count(
    expr: &sast::Expr,
) -> Option<(Vec<sast::Expr>, Option<sast::Expr>, sast::Expr)> {
    let mut found: Option<(Vec<sast::Expr>, Option<sast::Expr>, sast::Expr)> = None;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if found.is_some() {
            return Ok(());
        }
        if let sast::Expr::Function(f) = e {
            if obj_last(&f.name) == "count" && f.over.is_none() && f.within_group.is_empty() {
                if let sast::FunctionArguments::List(list) = &f.args {
                    if matches!(
                        list.duplicate_treatment,
                        Some(sast::DuplicateTreatment::Distinct)
                    ) && list.args.len() == 1
                    {
                        if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(a)) =
                            &list.args[0]
                        {
                            if let sast::Expr::Tuple(elems) = strip_nested(a) {
                                if elems.len() >= 2
                                    && elems.iter().all(|el| {
                                        !contains_subquery(el) && {
                                            let (agg, win) = agg_window_flags(el);
                                            !agg && !win
                                        }
                                    })
                                {
                                    found = Some((
                                        elems.clone(),
                                        f.filter.as_ref().map(|b| (**b).clone()),
                                        e.clone(),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    });
    found
}

/// `(SELECT count(*) FROM (SELECT DISTINCT <elems> FROM <sel.from>
/// WHERE <sel.selection> AND <filter> AND NOT (all elems NULL)) <alias>)`
/// for the select `sel` (which must be ungrouped; see caller).
fn tuple_count_subquery(
    sel: &sast::Select,
    elems: &[sast::Expr],
    filter: Option<&sast::Expr>,
    alias: &str,
) -> sast::Expr {
    let mut inner = sel.clone();
    inner.projection = elems
        .iter()
        .enumerate()
        .map(|(i, e)| proj_as(e.clone(), &format!("__c{i}")))
        .collect();
    let mut parts: Vec<sast::Expr> = Vec::new();
    if let Some(s) = &sel.selection {
        parts.push(s.clone());
    }
    if let Some(fl) = filter {
        parts.push(fl.clone());
    }
    // NOT (every element IS NULL)  ==  OR of IS NOT NULL.
    let not_all_null = elems
        .iter()
        .map(|e| is_not_null(e.clone()))
        .reduce(or2)
        .unwrap_or_else(|| bool_lit(true));
    parts.push(not_all_null);
    inner.selection = corr_and_of(parts);
    inner.distinct = Some(sast::Distinct::Distinct);
    inner.group_by = sast::GroupByExpr::Expressions(Vec::new(), Vec::new());
    inner.having = None;
    inner.qualify = None;
    let inner_q = sast::Query {
        with: None,
        body: Box::new(sast::SetExpr::Select(Box::new(inner))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    let mut outer = sel.clone();
    outer.projection = vec![sast::SelectItem::UnnamedExpr(call_count_star())];
    outer.from = vec![sast::TableWithJoins {
        relation: sast::TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner_q),
            alias: Some(sast::TableAlias {
                explicit: false,
                name: ident(alias),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    outer.selection = None;
    outer.distinct = None;
    outer.group_by = sast::GroupByExpr::Expressions(Vec::new(), Vec::new());
    outer.having = None;
    outer.qualify = None;
    outer.named_window = Vec::new();
    let outer_q = sast::Query {
        with: None,
        body: Box::new(sast::SetExpr::Select(Box::new(outer))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    sast::Expr::Subquery(Box::new(outer_q))
}

fn transform_any_uncorr_select(
    _rw: &Rewriter,
    sel: &mut sast::Select,
    corr_aliases: &HashSet<String>,
) {
    for item in sel.projection.iter_mut() {
        match item {
            sast::SelectItem::UnnamedExpr(e) | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                transform_any_uncorr_in_expr(e, corr_aliases);
            }
            _ => {}
        }
    }
    if let Some(e) = &mut sel.selection {
        transform_any_uncorr_in_expr(e, corr_aliases);
    }
    if let Some(e) = &mut sel.having {
        transform_any_uncorr_in_expr(e, corr_aliases);
    }
    if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
        for e in exprs.iter_mut() {
            transform_any_uncorr_in_expr(e, corr_aliases);
        }
    }
    for tfj in sel.from.iter_mut() {
        for j in tfj.joins.iter_mut() {
            if let sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Join(sast::JoinConstraint::On(e))
            | sast::JoinOperator::CrossJoin(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) = &mut j.join_operator
            {
                transform_any_uncorr_in_expr(e, corr_aliases);
            }
        }
    }
}

// --- Skip-level correlation refusal (review F5) ---------------------------
//
// After decorrelation, any remaining subquery whose own level
// references an alias from an enclosing query *above its immediate
// parent* is a two-or-more-levels-up correlation the rewrites could
// not reproduce exactly (see `plan_scalar_skip_level` for the one
// supported shape). Left alone, the planner reports it as a bare
// `unknown column: "k2"` naming no alias. Refuse it here with a
// message naming the alias and the problem. Catalog-shaped selects
// are exempt: the legacy pg_compat catalog rewrite that runs after
// this pass owns those shapes.

fn check_skip_level_stmt(stmt: &sast::Statement) -> Result<()> {
    let mut stack: Vec<HashSet<String>> = Vec::new();
    match stmt {
        sast::Statement::Query(q) => check_skip_query(q, &mut stack),
        sast::Statement::Insert(ins) => match &ins.source {
            Some(src) => check_skip_query(src, &mut stack),
            None => Ok(()),
        },
        sast::Statement::CreateTable(ct) => match &ct.query {
            Some(q) => check_skip_query(q, &mut stack),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

fn check_skip_query(q: &sast::Query, stack: &mut Vec<HashSet<String>>) -> Result<()> {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            check_skip_query(&cte.query, stack)?;
        }
    }
    check_skip_set_expr(&q.body, stack)?;
    if let Some(order) = &q.order_by {
        if let sast::OrderByKind::Expressions(items) = &order.kind {
            let (parent, touches) = match q.body.as_ref() {
                sast::SetExpr::Select(sel) => (sel_aliases(sel), select_touches_catalog(sel)),
                _ => (HashSet::new(), false),
            };
            for item in items {
                check_skip_expr(&item.expr, stack, &parent, touches)?;
            }
        }
    }
    Ok(())
}

fn check_skip_set_expr(body: &sast::SetExpr, stack: &mut Vec<HashSet<String>>) -> Result<()> {
    match body {
        sast::SetExpr::Select(sel) => check_skip_select(sel, stack),
        sast::SetExpr::Query(q) => check_skip_query(q, stack),
        sast::SetExpr::SetOperation { left, right, .. } => {
            check_skip_set_expr(left, stack)?;
            check_skip_set_expr(right, stack)
        }
        sast::SetExpr::Values(v) => {
            for row in &v.rows {
                for e in &row.content {
                    check_skip_expr(e, stack, &HashSet::new(), false)?;
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_skip_select(sel: &sast::Select, stack: &mut Vec<HashSet<String>>) -> Result<()> {
    let scope = sel_aliases(sel);
    let touches = select_touches_catalog(sel);
    for item in &sel.projection {
        match item {
            sast::SelectItem::UnnamedExpr(e) | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                check_skip_expr(e, stack, &scope, touches)?;
            }
            _ => {}
        }
    }
    if let Some(e) = &sel.selection {
        check_skip_expr(e, stack, &scope, touches)?;
    }
    if let Some(h) = &sel.having {
        check_skip_expr(h, stack, &scope, touches)?;
    }
    if let sast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
        for e in exprs {
            check_skip_expr(e, stack, &scope, touches)?;
        }
    }
    if let Some(e) = &sel.qualify {
        check_skip_expr(e, stack, &scope, touches)?;
    }
    for tfj in &sel.from {
        check_skip_twj(tfj, stack, &scope, touches)?;
    }
    Ok(())
}

fn check_skip_twj(
    tfj: &sast::TableWithJoins,
    stack: &mut Vec<HashSet<String>>,
    parent: &HashSet<String>,
    touches: bool,
) -> Result<()> {
    check_skip_factor(&tfj.relation, stack, parent, touches)?;
    for j in &tfj.joins {
        check_skip_factor(&j.relation, stack, parent, touches)?;
        let on_exprs: Vec<&sast::Expr> = match &j.join_operator {
            sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => vec![e],
            sast::JoinOperator::AsOf {
                match_condition, ..
            } => vec![match_condition],
            _ => Vec::new(),
        };
        for e in on_exprs {
            check_skip_expr(e, stack, parent, touches)?;
        }
    }
    Ok(())
}

fn check_skip_factor(
    tf: &sast::TableFactor,
    stack: &mut Vec<HashSet<String>>,
    parent: &HashSet<String>,
    touches: bool,
) -> Result<()> {
    match tf {
        sast::TableFactor::Derived { subquery, .. } => {
            stack.push(parent.clone());
            let r = check_skip_query(subquery, stack);
            stack.pop();
            r
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => check_skip_twj(table_with_joins, stack, parent, touches),
        sast::TableFactor::TableFunction { expr, .. } => {
            check_skip_expr(expr, stack, parent, touches)
        }
        sast::TableFactor::Function { args, .. } => {
            for a in args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    check_skip_expr(e, stack, parent, touches)?;
                }
            }
            Ok(())
        }
        sast::TableFactor::Table {
            args: Some(targs), ..
        } => {
            for a in &targs.args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    check_skip_expr(e, stack, parent, touches)?;
                }
            }
            Ok(())
        }
        sast::TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                check_skip_expr(e, stack, parent, touches)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_skip_expr(
    expr: &sast::Expr,
    stack: &mut Vec<HashSet<String>>,
    parent: &HashSet<String>,
    parent_touches_catalog: bool,
) -> Result<()> {
    let mut found: Vec<sast::Query> = Vec::new();
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        match e {
            sast::Expr::Subquery(q) => found.push((**q).clone()),
            sast::Expr::Exists { subquery, .. } => found.push((**subquery).clone()),
            sast::Expr::In {
                target: sast::InTarget::Subquery(q),
                ..
            } => found.push((**q).clone()),
            _ => {}
        }
        Ok(())
    });
    if found.is_empty() {
        return Ok(());
    }
    let skip: HashSet<String> = stack.iter().flat_map(|s| s.iter().cloned()).collect();
    for inner_q in &found {
        if !parent_touches_catalog && !query_touches_catalog(inner_q) && !skip.is_empty() {
            let refs = own_level_refs_query(inner_q);
            if let Some(alias) = refs.iter().find(|a| skip.contains(*a)) {
                return Err(Error::Unsupported(format!(
                    "nested correlated subquery references outer alias \"{alias}\" two or more \
                     levels up; correlation to a non-immediate enclosing query is not \
                     supported here (correlate through the middle query, or restructure \
                     the subquery)"
                )));
            }
        }
        stack.push(parent.clone());
        let r = check_skip_query(inner_q, stack);
        stack.pop();
        r?;
    }
    Ok(())
}

fn add_expr_refs(expr: &sast::Expr, out: &mut HashSet<String>) {
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        let (qualified, _) = corr_refs(e);
        out.extend(qualified);
        Ok(())
    });
}

fn own_level_refs_query(q: &sast::Query) -> HashSet<String> {
    let mut out = own_level_refs_set_expr(&q.body);
    if let Some(order) = &q.order_by {
        if let sast::OrderByKind::Expressions(items) = &order.kind {
            for item in items {
                add_expr_refs(&item.expr, &mut out);
            }
        }
    }
    out
}

fn own_level_refs_set_expr(body: &sast::SetExpr) -> HashSet<String> {
    let mut out = HashSet::new();
    match body {
        sast::SetExpr::Select(sel) => {
            for item in &sel.projection {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        add_expr_refs(e, &mut out);
                    }
                    _ => {}
                }
            }
            if let Some(e) = &sel.selection {
                add_expr_refs(e, &mut out);
            }
            if let Some(h) = &sel.having {
                add_expr_refs(h, &mut out);
            }
            if let sast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                for e in exprs {
                    add_expr_refs(e, &mut out);
                }
            }
            if let Some(e) = &sel.qualify {
                add_expr_refs(e, &mut out);
            }
            for tfj in &sel.from {
                own_level_refs_twj(tfj, &mut out);
            }
        }
        sast::SetExpr::Query(q) => out.extend(own_level_refs_query(q)),
        sast::SetExpr::SetOperation { left, right, .. } => {
            out.extend(own_level_refs_set_expr(left));
            out.extend(own_level_refs_set_expr(right));
        }
        sast::SetExpr::Values(v) => {
            for row in &v.rows {
                for e in &row.content {
                    add_expr_refs(e, &mut out);
                }
            }
        }
        _ => {}
    }
    out
}

fn own_level_refs_twj(tfj: &sast::TableWithJoins, out: &mut HashSet<String>) {
    own_level_refs_factor(&tfj.relation, out);
    for j in &tfj.joins {
        own_level_refs_factor(&j.relation, out);
        match &j.join_operator {
            sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => {
                add_expr_refs(e, out);
            }
            sast::JoinOperator::AsOf {
                match_condition, ..
            } => add_expr_refs(match_condition, out),
            _ => {}
        }
    }
}

fn own_level_refs_factor(tf: &sast::TableFactor, out: &mut HashSet<String>) {
    match tf {
        // Derived interiors are a deeper level; not own-level refs.
        sast::TableFactor::Derived { .. } => {}
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => own_level_refs_twj(table_with_joins, out),
        sast::TableFactor::TableFunction { expr, .. } => add_expr_refs(expr, out),
        sast::TableFactor::Function { args, .. } => {
            for a in args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    add_expr_refs(e, out);
                }
            }
        }
        sast::TableFactor::Table {
            args: Some(targs), ..
        } => {
            for a in &targs.args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    add_expr_refs(e, out);
                }
            }
        }
        sast::TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                add_expr_refs(e, out);
            }
        }
        _ => {}
    }
}

fn query_touches_catalog(q: &sast::Query) -> bool {
    match q.body.as_ref() {
        sast::SetExpr::Select(sel) => select_touches_catalog(sel),
        sast::SetExpr::Query(inner) => query_touches_catalog(inner),
        sast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_touches_catalog(left) || set_expr_touches_catalog(right)
        }
        _ => false,
    }
}

fn set_expr_touches_catalog(body: &sast::SetExpr) -> bool {
    match body {
        sast::SetExpr::Select(sel) => select_touches_catalog(sel),
        sast::SetExpr::Query(q) => query_touches_catalog(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_touches_catalog(left) || set_expr_touches_catalog(right)
        }
        _ => false,
    }
}

fn select_touches_catalog(sel: &sast::Select) -> bool {
    sel.from.iter().any(|tfj| {
        tf_touches_catalog(&tfj.relation)
            || tfj.joins.iter().any(|j| tf_touches_catalog(&j.relation))
    })
}

fn tf_touches_catalog(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.iter().any(|part| {
            if let sast::ObjectNamePart::Identifier(id) = part {
                let n = id.value.to_ascii_lowercase();
                n.starts_with("pg_")
                    || matches!(
                        n.as_str(),
                        "pg_catalog"
                            | "information_schema"
                            | "tables"
                            | "columns"
                            | "schemata"
                            | "table_constraints"
                            | "key_column_usage"
                    )
            } else {
                false
            }
        }),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            tf_touches_catalog(&table_with_joins.relation)
                || table_with_joins
                    .joins
                    .iter()
                    .any(|j| tf_touches_catalog(&j.relation))
        }
        _ => false,
    }
}

/// Append the ordinality column to generated TVF rows. The generated
/// query is rebuilt from the row expressions plus a 1-based counter.
/// Returns `None` when the template cannot be built (caller leaves the
/// factor untouched).
fn append_ordinality(gen: GenOut, col_names: &mut Vec<String>) -> Option<sast::Query> {
    col_names.push("ordinality".to_string());
    let mut q = match gen {
        GenOut::Rows(r) => {
            let rows: Vec<Vec<sast::Expr>> = r
                .into_iter()
                .enumerate()
                .map(|(i, mut row)| {
                    // Ordinality is bigint in PostgreSQL; pin the
                    // type (a bare small literal would be `integer`).
                    row.push(cast_to(long_lit(i as i64 + 1), dt_is_int8()));
                    row
                })
                .collect();
            build_union_query(&GenOut::Rows(rows), col_names)
        }
        GenOut::Empty(mut t) => {
            t.push(cast_null(dt_is_int8()));
            build_union_query(&GenOut::Empty(t), col_names)
        }
    }?;
    // N10: a UNION ALL of literal SELECTs has no guaranteed row order, so
    // `unnest(...) WITH ORDINALITY` could emit its rows shuffled. An
    // explicit ORDER BY on the generated column restores PostgreSQL's
    // natural array order (the ordinality values themselves were already
    // correct).
    let parsed = Parser::parse_sql(&GenericDialect {}, "SELECT 1 ORDER BY ordinality").ok()?;
    if let Some(sast::Statement::Query(oq)) = parsed.into_iter().next() {
        q.order_by = oq.order_by;
    }
    Some(q)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interval_months_parse_and_add() {
        let iv = parse_interval_full("1 month").expect("month");
        assert_eq!(
            iv,
            IntervalVal {
                months: 1,
                days: 0,
                ns: 0
            }
        );
        let iv = parse_interval_full("1 year 2 days").expect("year");
        assert_eq!(iv.months, 12);
        let iv = parse_interval_full("-1 month 3 days").expect("neg month");
        assert_eq!(iv.months, -1);
        // Day units are tracked in the separate `days` field (N12:
        // timestamptz series steps need calendar days distinct from
        // the absolute time part).
        assert_eq!(iv.days, 3);
        assert_eq!(iv.ns, 0);
        // 2024-01-31 + 1 month = 2024-02-29 (leap, clamped).
        let start = parse_timestamp_ns("2024-01-31 00:00:00").expect("ts");
        let got = add_interval(
            start,
            &IntervalVal {
                months: 1,
                days: 0,
                ns: 0,
            },
        )
        .expect("add");
        assert_eq!(format_timestamp_ns(got), "2024-02-29 00:00:00");
        let iv = parse_interval_full("1 day 2 hours").expect("fixed");
        assert_eq!(iv.months, 0);
        assert_eq!(iv.days, 1);
        assert_eq!(iv.ns, 7_200_000_000_000);
    }

    #[test]
    fn int_series_count_and_direction() {
        let out = gen_series(
            &[ConstVal::Long(1, true), ConstVal::Long(3, true)],
            u64::MAX / 4,
            false,
        )
        .expect("ok")
        .expect("some");
        match out.0 {
            GenOut::Rows(rows) => assert_eq!(rows.len(), 3),
            GenOut::Empty(_) => panic!("rows expected"),
        }
        // Descending with a step past the stop: 3, 1.
        let out = gen_series(
            &[
                ConstVal::Long(3, true),
                ConstVal::Long(1, true),
                ConstVal::Long(-2, true),
            ],
            u64::MAX / 4,
            false,
        )
        .expect("ok")
        .expect("some");
        match out.0 {
            GenOut::Rows(rows) => assert_eq!(rows.len(), 2),
            GenOut::Empty(_) => panic!("rows expected"),
        }
        // Zero step is refused, oversized spines are refused with the
        // memory error before any row is built.
        assert!(matches!(
            gen_series(
                &[
                    ConstVal::Long(1, true),
                    ConstVal::Long(3, true),
                    ConstVal::Long(0, true),
                ],
                u64::MAX / 4,
                false,
            ),
            Err(Error::TypeError(_))
        ));
        assert!(matches!(
            gen_series(
                &[ConstVal::Long(1, true), ConstVal::Long(1_000_000_000, true)],
                1 << 30,
                false,
            ),
            Err(Error::ResultTooLarge(_))
        ));
    }

    #[test]
    fn float_series_count_direction_and_zero_step() {
        let out = gen_series(
            &[
                ConstVal::Float(1.0),
                ConstVal::Float(2.0),
                ConstVal::Float(0.5),
            ],
            u64::MAX / 4,
            false,
        )
        .expect("ok")
        .expect("some");
        match out.0 {
            GenOut::Rows(rows) => {
                assert_eq!(rows.len(), 3);
                let vals: Vec<String> = rows.iter().map(|r| r[0].to_string()).collect();
                assert!(vals[0].contains("1"), "{vals:?}");
                assert!(vals[1].contains("1.5"), "{vals:?}");
                assert!(vals[2].contains("2"), "{vals:?}");
            }
            GenOut::Empty(_) => panic!("rows expected"),
        }
        // Wrong direction: typed empty result, no rows.
        let out = gen_series(
            &[
                ConstVal::Float(2.0),
                ConstVal::Float(1.0),
                ConstVal::Float(0.5),
            ],
            u64::MAX / 4,
            false,
        )
        .expect("ok")
        .expect("some");
        assert!(matches!(out.0, GenOut::Empty(_)));
        // Zero float step is refused like the integer form.
        assert!(matches!(
            gen_series(
                &[
                    ConstVal::Float(1.0),
                    ConstVal::Float(2.0),
                    ConstVal::Float(0.0),
                ],
                u64::MAX / 4,
                false,
            ),
            Err(Error::TypeError(_))
        ));
        // NULL float bound: typed empty result.
        let out = gen_series(
            &[ConstVal::Null, ConstVal::Float(2.0), ConstVal::Float(0.5)],
            u64::MAX / 4,
            false,
        )
        .expect("ok")
        .expect("some");
        assert!(matches!(out.0, GenOut::Empty(_)));
    }
}
