//! SQL user-defined functions (`CREATE [OR REPLACE] FUNCTION`,
//! `DROP FUNCTION`): definition model, persistence
//! (`<root>/.functions/<name>__<signature>.sql`, mirroring
//! `<root>/.views/`), overload resolution data, AST parameter
//! substitution, planned-expression inlining helpers, and the
//! `pg_proc` row hook used by the virtual catalogs.
//!
//! Semantics follow PostgreSQL:
//! - scalar bodies are a single expression or `SELECT <expr>`
//!   (no `FROM`, no DML, no subqueries) and are *inlined* at plan
//!   time: the body is planned over the parameter types and the
//!   planned argument expressions are substituted for the parameter
//!   columns, so calls vectorise and take the same fast paths as
//!   the equivalent hand-written expression;
//! - parameters are referenced by name or by position (`$1`);
//! - functions are not `STRICT` by default (PostgreSQL's
//!   called-on-null-input default): `STRICT` functions return
//!   NULL without evaluating the body when any argument is NULL;
//! - arguments and the result are cast to the declared types
//!   (assignment casts, as in PostgreSQL);
//! - overloading by argument types is supported; ambiguous calls
//!   are refused;
//! - expansion is depth-capped (recursion is refused with a clear
//!   error) and the substituted tree is node-count capped.
//!
//! Table functions (`RETURNS TABLE(...)` / `RETURNS SETOF type`)
//! are expanded in `FROM` like views: their body query is planned
//! with the arguments substituted as constant expressions.

use sqlparser::ast as sast;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::error::{Error, Result};
use crate::types::validate_name;

use super::expr::Expr;
use super::value::{SqlType, Value};

/// Maximum nesting depth of user-function expansion (scalar
/// inlining and table-function expansion both count here through
/// `PlanCtx::udf_depth` / view depth respectively).
pub(crate) const MAX_UDF_DEPTH: usize = 16;
/// Maximum planned nodes in one function body (checked at CREATE).
pub(crate) const MAX_UDF_BODY_NODES: usize = 1024;
/// Maximum planned nodes after substitution at a call site
/// (argument expressions are duplicated per parameter reference,
/// so this bounds the blow-up a body can cause).
pub(crate) const MAX_UDF_EXPANSION_NODES: usize = 8192;
/// Maximum function-body bytes (mirrors the view-query cap).
pub(crate) const MAX_UDF_BODY_BYTES: usize = 1024 * 1024;

/// One declared function parameter.
#[derive(Debug, Clone, PartialEq)]
pub struct UdfParam {
    /// Parameter name (normalized), `None` for unnamed parameters
    /// (referenced by position only, `$1`, `$2`, ...).
    pub name: Option<String>,
    /// Declared parameter type.
    pub ty: SqlType,
    /// `DEFAULT <expr>` source text, if any.
    pub default_sql: Option<String>,
}

/// Declared return shape.
#[derive(Debug, Clone, PartialEq)]
pub enum UdfReturn {
    /// `RETURNS <type>` (scalar).
    Scalar(SqlType),
    /// `RETURNS SETOF <type>` (single output column named after
    /// the function, as in PostgreSQL).
    SetOf(SqlType),
    /// `RETURNS TABLE(<col> <type>, ...)` (composite output).
    Table(Vec<(String, SqlType)>),
}

/// A stored user-defined function definition.
#[derive(Debug, Clone, PartialEq)]
pub struct UserFunction {
    /// Function name (normalized).
    pub name: String,
    /// Declared parameters, in order.
    pub params: Vec<UdfParam>,
    /// Declared return shape.
    pub ret: UdfReturn,
    /// Body SQL (the text between the dollar quotes).
    pub body_sql: String,
    /// `STRICT` (called-on-null-input = false).
    pub strict: bool,
    /// Canonical `CREATE OR REPLACE FUNCTION ...` statement text
    /// regenerated from the fields above; persisted to
    /// `<root>/.functions/` and shipped in replication records
    /// (kinds 29/30), so replay needs no other context.
    pub definition_sql: String,
}

impl UserFunction {
    /// Declared argument types, in order.
    pub fn arg_types(&self) -> Vec<SqlType> {
        self.params.iter().map(|p| p.ty).collect()
    }

    /// `name(type, type)` identity used in error messages and the
    /// replication signature payload.
    pub fn signature(&self) -> String {
        format!(
            "{}({})",
            self.name,
            self.arg_types()
                .iter()
                .map(|t| sql_type_name(*t))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// Type-only signature (`bigint,double`) used as the drop
    /// target identity in replication records and file names.
    pub fn signature_types(&self) -> String {
        self.arg_types()
            .iter()
            .map(|t| sql_type_name(*t))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Declared output columns `(name, type)`. A scalar function
    /// has one output column named after the function (its
    /// "name" when used in `FROM` is not reachable, but the
    /// `pg_proc` hook reports the declared type).
    pub fn output_columns(&self) -> Vec<(String, SqlType)> {
        match &self.ret {
            UdfReturn::Scalar(ty) | UdfReturn::SetOf(ty) => vec![(self.name.clone(), *ty)],
            UdfReturn::Table(cols) => cols.clone(),
        }
    }

    /// Whether this is a scalar (non-set-returning) function.
    pub fn is_scalar(&self) -> bool {
        matches!(self.ret, UdfReturn::Scalar(_))
    }

    /// Regenerate the canonical definition statement from the
    /// parsed fields (used for persistence and replication, so
    /// every node stores byte-identical definitions).
    pub fn render_definition(
        name: &str,
        params: &[UdfParam],
        ret: &UdfReturn,
        body_sql: &str,
        strict: bool,
    ) -> String {
        let params_sql: Vec<String> = params
            .iter()
            .map(|p| {
                let mut s = match &p.name {
                    Some(n) => format!("{n} "),
                    None => String::new(),
                };
                s.push_str(&sql_type_name(p.ty));
                if let Some(d) = &p.default_sql {
                    s.push_str(" DEFAULT ");
                    s.push_str(d);
                }
                s
            })
            .collect();
        let ret_sql = match ret {
            UdfReturn::Scalar(ty) => sql_type_name(*ty),
            UdfReturn::SetOf(ty) => format!("SETOF {}", sql_type_name(*ty)),
            UdfReturn::Table(cols) => {
                let cols_sql: Vec<String> = cols
                    .iter()
                    .map(|(n, t)| format!("{n} {}", sql_type_name(*t)))
                    .collect();
                format!("TABLE({})", cols_sql.join(", "))
            }
        };
        let tag = pick_dollar_tag(body_sql);
        let strict_sql = if strict { " STRICT" } else { "" };
        format!(
            "CREATE OR REPLACE FUNCTION {name}({}) RETURNS {ret_sql} LANGUAGE sql{strict_sql} \
             AS {tag}{body}{tag}",
            params_sql.join(", "),
            body = body_sql,
            tag = tag,
        )
    }

    /// Build a definition from a parsed `CREATE FUNCTION`
    /// statement, returning `(function, or_replace)`.
    pub fn from_ast(cf: &sast::CreateFunction) -> Result<(Self, bool)> {
        if cf.or_alter {
            return Err(unsupported("CREATE OR ALTER FUNCTION"));
        }
        if cf.temporary {
            return Err(unsupported("CREATE TEMPORARY FUNCTION"));
        }
        if cf.if_not_exists {
            return Err(unsupported("CREATE FUNCTION IF NOT EXISTS"));
        }
        if let Some(lang) = &cf.language {
            if !lang.value.eq_ignore_ascii_case("sql") {
                return Err(Error::Unsupported(format!(
                    "LANGUAGE {} functions (only LANGUAGE sql is supported)",
                    lang.value
                )));
            }
        }
        if cf.security.is_some()
            || cf.parallel.is_some()
            || cf.determinism_specifier.is_some()
            || cf.options.is_some()
            || cf.remote_connection.is_some()
            || cf.using.is_some()
            || !cf.set_params.is_empty()
        {
            return Err(unsupported(
                "CREATE FUNCTION options (SECURITY/PARALLEL/SET/USING/... other than LANGUAGE sql/STRICT)",
            ));
        }
        let strict = matches!(
            cf.called_on_null,
            Some(
                sast::FunctionCalledOnNull::Strict
                    | sast::FunctionCalledOnNull::ReturnsNullOnNullInput
            )
        );
        let name = super::plan::object_name_last(&cf.name)?;
        validate_name(&name)
            .map_err(|e| Error::InvalidName(format!("function name {name:?}: {e}")))?;

        let mut params: Vec<UdfParam> = Vec::new();
        if let Some(args) = &cf.args {
            let mut seen_default = false;
            for arg in args {
                if let Some(mode) = &arg.mode {
                    if !matches!(mode, sast::ArgMode::In) {
                        return Err(unsupported(format!(
                            "function argument mode {mode} (only IN parameters are supported)"
                        )));
                    }
                }
                let ty = super::plan::sql_type_from_data_type(&arg.data_type)?;
                if ty == SqlType::Null {
                    return Err(type_error(format!(
                        "function {name} parameter has unknown type {}",
                        arg.data_type
                    )));
                }
                let pname = arg.name.as_ref().map(super::plan::norm_ident);
                if let Some(n) = &pname {
                    if params.iter().any(|p| p.name.as_deref() == Some(n.as_str())) {
                        return Err(type_error(format!(
                            "function {name} has duplicate parameter name {n:?}"
                        )));
                    }
                }
                let default_sql = arg.default_expr.as_ref().map(|e| e.to_string());
                if default_sql.is_none() && seen_default {
                    return Err(type_error(format!(
                        "function {name}: required parameters cannot follow parameters with defaults"
                    )));
                }
                seen_default |= default_sql.is_some();
                params.push(UdfParam {
                    name: pname,
                    ty,
                    default_sql,
                });
            }
        }

        let ret = match &cf.return_type {
            None => {
                return Err(type_error(format!(
                    "function {name} requires a RETURNS clause"
                )));
            }
            Some(sast::FunctionReturnType::DataType(dt)) => match dt {
                sast::DataType::Table(Some(cols)) => {
                    if cols.is_empty() {
                        return Err(type_error(format!(
                            "function {name}: RETURNS TABLE requires at least one column"
                        )));
                    }
                    let mut out = Vec::with_capacity(cols.len());
                    for col in cols {
                        if !col.options.is_empty() {
                            return Err(unsupported(format!(
                                "RETURNS TABLE column options in function {name}"
                            )));
                        }
                        out.push((
                            super::plan::norm_ident(&col.name),
                            super::plan::sql_type_from_data_type(&col.data_type)?,
                        ));
                    }
                    if out.iter().any(|(n, _)| n.is_empty()) {
                        return Err(type_error(format!(
                            "function {name}: RETURNS TABLE column without a name"
                        )));
                    }
                    UdfReturn::Table(out)
                }
                sast::DataType::Table(None) => {
                    return Err(type_error(format!(
                        "function {name}: RETURNS TABLE requires a column list"
                    )));
                }
                other => UdfReturn::Scalar(super::plan::sql_type_from_data_type(other)?),
            },
            Some(sast::FunctionReturnType::SetOf(dt)) => {
                if matches!(dt, sast::DataType::Table(_)) {
                    return Err(unsupported(format!("function {name}: RETURNS SETOF TABLE")));
                }
                UdfReturn::SetOf(super::plan::sql_type_from_data_type(dt)?)
            }
        };

        let body_expr: Option<&sast::Expr> = match &cf.function_body {
            None => None,
            Some(sast::CreateFunctionBody::AsBeforeOptions { body, .. }) => Some(body),
            Some(sast::CreateFunctionBody::AsAfterOptions(e)) => Some(e),
            Some(sast::CreateFunctionBody::Return(e)) => Some(e),
            Some(sast::CreateFunctionBody::AsReturnExpr(e)) => Some(e),
            Some(_) => None,
        };
        let body_sql = match body_expr {
            None => {
                return Err(type_error(format!(
                    "function {name} requires an AS $$...$$ body"
                )));
            }
            Some(e) => extract_body_text(e).ok_or_else(|| {
                Error::Unsupported(format!(
                    "function {name} body must be a string literal (AS $$...$$)"
                ))
            })?,
        };
        let body_sql = body_sql.trim().to_string();
        if body_sql.is_empty() {
            return Err(type_error(format!("function {name} has an empty body")));
        }
        if body_sql.len() > MAX_UDF_BODY_BYTES {
            return Err(Error::TypeError(format!(
                "function {name} body exceeds the maximum size"
            )));
        }
        let definition_sql = Self::render_definition(&name, &params, &ret, &body_sql, strict);
        Ok((
            UserFunction {
                name,
                params,
                ret,
                body_sql,
                strict,
                definition_sql,
            },
            cf.or_replace,
        ))
    }

    /// Parse a stored definition statement (persistence files and
    /// replication apply) back into a [`UserFunction`]. Bodies are
    /// *not* re-validated against the catalog here (a function may
    /// reference tables that do not exist on this node yet);
    /// validation happens at CREATE on the leader and at every
    /// call site through the planner.
    pub fn parse_definition(sql: &str) -> Result<Self> {
        let mut stmts =
            Parser::parse_sql(&GenericDialect {}, sql).map_err(|e| Error::Parse(e.to_string()))?;
        let first = stmts.drain(..).next();
        match first {
            Some(sast::Statement::CreateFunction(cf)) => Ok(Self::from_ast(&cf)?.0),
            _ => Err(Error::Parse(
                "stored function definition is not a CREATE FUNCTION statement".to_string(),
            )),
        }
    }
}

fn pick_dollar_tag(body: &str) -> String {
    for tag in ["$$", "$udf$", "$udf_body$", "$function$"] {
        if !body.contains(tag) {
            return tag.to_string();
        }
    }
    // No usable tag: the caller (body size/content validation at
    // CREATE) still accepts the text, but re-parsing would break;
    // refuse by falling back to $$ (parse of the rendered form
    // will fail loudly instead of silently truncating).
    "$$".to_string()
}

/// Extract the SQL text from a `CREATE FUNCTION` body expression
/// (dollar-quoted or single-quoted string literal only).
fn extract_body_text(expr: &sast::Expr) -> Option<String> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::DollarQuotedString(d) => Some(d.value.clone()),
            sast::Value::SingleQuotedString(s) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// Stable SQL type name for a [`SqlType`] (used in signatures,
/// rendered definitions and the `pg_proc` hook).
pub fn sql_type_name(ty: SqlType) -> String {
    match ty {
        SqlType::Bool => "boolean".to_string(),
        SqlType::Short => "smallint".to_string(),
        SqlType::Int => "integer".to_string(),
        SqlType::Long => "bigint".to_string(),
        SqlType::Real => "real".to_string(),
        SqlType::Float => "double precision".to_string(),
        SqlType::Symbol => "text".to_string(),
        SqlType::Text => "text".to_string(),
        SqlType::Timestamp => "timestamp".to_string(),
        SqlType::Date => "date".to_string(),
        SqlType::Numeric(tm) => {
            if tm == crate::types::NUMERIC_UNCONSTRAINED {
                "numeric".to_string()
            } else {
                let p = crate::types::numeric_precision(tm).unwrap_or(0);
                let s = crate::types::numeric_scale(tm);
                format!("numeric({p},{s})")
            }
        }
        SqlType::Uuid => "uuid".to_string(),
        SqlType::Null => "text".to_string(),
    }
}

/// PostgreSQL type OID for the `pg_proc` hook (0 for `Null`).
pub fn sql_type_oid(ty: SqlType) -> i64 {
    match ty {
        SqlType::Bool => 16,
        SqlType::Short => 21,
        SqlType::Int => 23,
        SqlType::Long => 20,
        SqlType::Real => 700,
        SqlType::Float => 701,
        SqlType::Text | SqlType::Symbol => 25,
        SqlType::Timestamp => 1114,
        SqlType::Date => 1082,
        SqlType::Numeric(_) => 1700,
        SqlType::Uuid => 2950,
        SqlType::Null => 0,
    }
}

/// Synthetic column name for an unnamed parameter (position-only
/// reference through `$n` after rewriting; see the scalar
/// inlining path in `plan.rs`).
pub fn synthetic_param_name(index: usize) -> String {
    format!("__udf_arg_{}", index + 1)
}

/// Whether a value of type `from` can be assignment-cast to `to`
/// (PostgreSQL function argument/return coercion): identity, any
/// numeric<->numeric pair, text-family pairs, text to
/// numeric/bool/timestamp/date/uuid (parsed at runtime), and the
/// timestamp<->date pair. Anything else is refused at plan time
/// rather than silently producing a wrong value.
pub fn castable(from: SqlType, to: SqlType) -> bool {
    if from == to || from == SqlType::Null {
        return true;
    }
    if from.is_numeric() && to.is_numeric() {
        return true;
    }
    let textish = |t: SqlType| matches!(t, SqlType::Text | SqlType::Symbol);
    if textish(from) && textish(to) {
        return true;
    }
    if textish(from)
        && (to.is_numeric()
            || matches!(
                to,
                SqlType::Bool | SqlType::Timestamp | SqlType::Date | SqlType::Uuid
            ))
    {
        return true;
    }
    if matches!(
        (from, to),
        (SqlType::Timestamp, SqlType::Date) | (SqlType::Date, SqlType::Timestamp)
    ) {
        return true;
    }
    // Assignment cast to text exists for every scalar type in
    // PostgreSQL (via the type's output function).
    to == SqlType::Text
}

fn unsupported(what: impl std::fmt::Display) -> Error {
    Error::Unsupported(what.to_string())
}

fn type_error(what: impl std::fmt::Display) -> Error {
    Error::TypeError(what.to_string())
}

// ---------------------------------------------------------------------------
// Body parsing
// ---------------------------------------------------------------------------

/// Parse SQL text that must be a single expression.
pub fn parse_expr_text(text: &str) -> Result<sast::Expr> {
    let wrapped = format!("SELECT {text}");
    let stmts =
        Parser::parse_sql(&GenericDialect {}, &wrapped).map_err(|e| Error::Parse(e.to_string()))?;
    extract_single_projection(&stmts)
}

/// Parse a scalar-function body: a bare expression or
/// `SELECT <expr>` with no `FROM`/clauses. Returns the expression.
pub fn parse_scalar_body(body: &str) -> Result<sast::Expr> {
    let trimmed = body.trim();
    if starts_with_select(trimmed) {
        let stmts = Parser::parse_sql(&GenericDialect {}, trimmed)
            .map_err(|e| Error::Parse(e.to_string()))?;
        extract_single_projection(&stmts)
    } else {
        parse_expr_text(trimmed)
    }
}

fn starts_with_select(text: &str) -> bool {
    let lower_prefix: String = text
        .chars()
        .take(6)
        .collect::<String>()
        .to_ascii_lowercase();
    if lower_prefix != "select" {
        return false;
    }
    match text.chars().nth(6) {
        None => true,
        Some(c) => !(c.is_ascii_alphanumeric() || c == '_'),
    }
}

fn extract_single_projection(stmts: &[sast::Statement]) -> Result<sast::Expr> {
    let stmt = match stmts {
        [s] => s,
        _ => {
            return Err(Error::Parse(format!(
                "function body must be a single expression, got {} statements",
                stmts.len()
            )));
        }
    };
    let query = match stmt {
        sast::Statement::Query(q) => q,
        other => {
            return Err(Error::Unsupported(format!(
                "function body must be an expression or SELECT, not a {other} statement (no DML inside functions)"
            )));
        }
    };
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
    {
        return Err(Error::Unsupported(
            "scalar function body must be a single expression or SELECT <expr> (no WITH/ORDER BY/LIMIT)"
                .to_string(),
        ));
    }
    let select = match query.body.as_ref() {
        sast::SetExpr::Select(s) => s,
        _ => {
            return Err(Error::Unsupported(
                "scalar function body must be a single expression or SELECT <expr>".to_string(),
            ));
        }
    };
    let group_by_empty = match &select.group_by {
        sast::GroupByExpr::Expressions(exprs, _) => exprs.is_empty(),
        sast::GroupByExpr::All(_) => false,
    };
    if !select.from.is_empty()
        || select.selection.is_some()
        || select.having.is_some()
        || !group_by_empty
        || select.distinct.is_some()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
    {
        return Err(Error::Unsupported(
            "scalar function body must be a single expression or SELECT <expr> without FROM/WHERE/GROUP BY (use RETURNS TABLE for queries)"
                .to_string(),
        ));
    }
    match select.projection.as_slice() {
        [sast::SelectItem::UnnamedExpr(e)] => Ok(e.clone()),
        [sast::SelectItem::ExprWithAlias { expr, .. }] => Ok(expr.clone()),
        [sast::SelectItem::ExprWithAliases { expr, .. }] => Ok(expr.clone()),
        _ => Err(Error::Unsupported(
            "scalar function body must return exactly one expression".to_string(),
        )),
    }
}

/// Parse a table-function body: exactly one `SELECT` query.
/// DML bodies are refused with a clear error.
pub fn parse_query_body(body: &str) -> Result<sast::Query> {
    let stmts =
        Parser::parse_sql(&GenericDialect {}, body).map_err(|e| Error::Parse(e.to_string()))?;
    match stmts.as_slice() {
        [sast::Statement::Query(q)] => Ok((**q).clone()),
        [other] => Err(Error::Unsupported(format!(
            "table function body must be a SELECT query, not a {other} statement (no DML inside functions)"
        ))),
        _ => Err(Error::Parse(format!(
            "table function body must be one SELECT statement, got {} statements",
            stmts.len()
        ))),
    }
}

// ---------------------------------------------------------------------------
// AST parameter substitution (table functions; `$n` rewriting for
// scalar bodies)
// ---------------------------------------------------------------------------

/// Walks a parsed body AST replacing parameter references with
/// argument expressions:
///
/// - `$n` placeholders become argument `n`;
/// - when `names` are enabled (table functions), bare identifiers
///   matching a parameter name (unquoted, case-insensitive) also
///   become arguments. For scalar inlining names are disabled so
///   identifiers keep binding to the parameter columns during
///   body planning; only `$n` is rewritten there.
///
/// String literals are never touched (substitution is AST-level,
/// not textual). Exotic positions not walked below fail planning
/// with an unknown-column/placeholder error instead of silently
/// binding to a same-named table column in the common cases;
/// parameters therefore work in projections, WHERE, GROUP BY,
/// HAVING, ORDER BY, LIMIT and nested function arguments.
pub struct ParamSubstituter {
    /// Parameter names by index (`None` = unnamed).
    names: Vec<Option<String>>,
    /// Replacement expression per index.
    args: Vec<sast::Expr>,
    /// Whether bare identifiers are substituted by name.
    by_name: bool,
    /// First out-of-range `$n` seen (`$0` or `$n` beyond the
    /// parameter list), if any.
    pub bad_placeholder: Option<String>,
    /// Number of substitutions performed.
    pub replacements: usize,
}

impl ParamSubstituter {
    pub fn new(names: Vec<Option<String>>, args: Vec<sast::Expr>, by_name: bool) -> Self {
        debug_assert_eq!(names.len(), args.len());
        ParamSubstituter {
            names,
            args,
            by_name,
            bad_placeholder: None,
            replacements: 0,
        }
    }

    fn placeholder_index(&mut self, text: &str) -> Option<usize> {
        let n: usize = text.strip_prefix('$')?.parse().ok()?;
        if n == 0 || n > self.args.len() {
            if self.bad_placeholder.is_none() {
                self.bad_placeholder = Some(text.to_string());
            }
            return None;
        }
        Some(n - 1)
    }

    fn name_index(&self, ident: &sast::Ident) -> Option<usize> {
        if !self.by_name || ident.quote_style.is_some() {
            return None;
        }
        let wanted = ident.value.to_ascii_lowercase();
        self.names
            .iter()
            .position(|n| n.as_deref().is_some_and(|p| p == wanted))
    }

    pub fn query(&mut self, q: &mut sast::Query) {
        if let Some(with) = &mut q.with {
            for cte in &mut with.cte_tables {
                self.query(&mut cte.query);
            }
        }
        self.set_expr(&mut q.body);
        if let Some(order_by) = &mut q.order_by {
            match &mut order_by.kind {
                sast::OrderByKind::Expressions(exprs) => {
                    for ob in exprs.iter_mut() {
                        self.expr(&mut ob.expr);
                    }
                }
                sast::OrderByKind::All(_) => {}
            }
            if let Some(interpolate) = &mut order_by.interpolate {
                if let Some(exprs) = &mut interpolate.exprs {
                    for e in exprs.iter_mut() {
                        if let Some(ex) = &mut e.expr {
                            self.expr(ex);
                        }
                    }
                }
            }
        }
        match &mut q.limit_clause {
            Some(sast::LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) => {
                if let Some(limit) = limit {
                    self.expr(limit);
                }
                if let Some(offset) = offset {
                    self.expr(&mut offset.value);
                }
                for e in limit_by {
                    self.expr(e);
                }
            }
            Some(sast::LimitClause::OffsetCommaLimit { offset, limit }) => {
                self.expr(offset);
                self.expr(limit);
            }
            None => {}
        }
        if let Some(fetch) = &mut q.fetch {
            if let Some(quantity) = &mut fetch.quantity {
                self.expr(quantity);
            }
        }
        if let Some(settings) = &mut q.settings {
            for setting in settings {
                self.expr(&mut setting.value);
            }
        }
    }

    fn set_expr(&mut self, body: &mut sast::SetExpr) {
        match body {
            sast::SetExpr::Select(select) => self.select(select),
            sast::SetExpr::Query(q) => self.query(q),
            sast::SetExpr::SetOperation { left, right, .. } => {
                self.set_expr(left);
                self.set_expr(right);
            }
            sast::SetExpr::Values(values) => {
                for row in &mut values.rows {
                    for e in row.iter_mut() {
                        self.expr(e);
                    }
                }
            }
            _ => {}
        }
    }

    fn select(&mut self, select: &mut sast::Select) {
        for item in &mut select.projection {
            match item {
                sast::SelectItem::UnnamedExpr(e) => self.expr(e),
                sast::SelectItem::ExprWithAlias { expr, .. } => self.expr(expr),
                sast::SelectItem::ExprWithAliases { expr, .. } => self.expr(expr),
                _ => {}
            }
        }
        for twj in &mut select.from {
            self.table_with_joins(twj);
        }
        for lv in &mut select.lateral_views {
            self.expr(&mut lv.lateral_view);
        }
        if let Some(prewhere) = &mut select.prewhere {
            self.expr(prewhere);
        }
        if let Some(selection) = &mut select.selection {
            self.expr(selection);
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &mut select.group_by {
            for e in exprs {
                self.expr(e);
            }
        }
        for e in &mut select.cluster_by {
            self.expr(e);
        }
        for e in &mut select.distribute_by {
            self.expr(e);
        }
        for ob in &mut select.sort_by {
            self.expr(&mut ob.expr);
        }
        if let Some(having) = &mut select.having {
            self.expr(having);
        }
        for def in &mut select.named_window {
            if let sast::NamedWindowExpr::WindowSpec(spec) = &mut def.1 {
                self.window_spec(spec);
            }
        }
        if let Some(qualify) = &mut select.qualify {
            self.expr(qualify);
        }
    }

    fn table_with_joins(&mut self, twj: &mut sast::TableWithJoins) {
        self.table_factor(&mut twj.relation);
        for join in &mut twj.joins {
            self.table_factor(&mut join.relation);
            self.join_operator(&mut join.join_operator);
        }
    }

    fn join_operator(&mut self, op: &mut sast::JoinOperator) {
        match op {
            sast::JoinOperator::AsOf {
                match_condition,
                constraint,
            } => {
                self.expr(match_condition);
                self.join_constraint(constraint);
            }
            sast::JoinOperator::Inner(c)
            | sast::JoinOperator::Join(c)
            | sast::JoinOperator::Left(c)
            | sast::JoinOperator::LeftOuter(c)
            | sast::JoinOperator::Right(c)
            | sast::JoinOperator::RightOuter(c)
            | sast::JoinOperator::FullOuter(c)
            | sast::JoinOperator::CrossJoin(c)
            | sast::JoinOperator::Semi(c)
            | sast::JoinOperator::LeftSemi(c)
            | sast::JoinOperator::RightSemi(c)
            | sast::JoinOperator::Anti(c)
            | sast::JoinOperator::LeftAnti(c)
            | sast::JoinOperator::RightAnti(c)
            | sast::JoinOperator::StraightJoin(c) => {
                self.join_constraint(c);
            }
            sast::JoinOperator::CrossApply
            | sast::JoinOperator::OuterApply
            | sast::JoinOperator::ArrayJoin
            | sast::JoinOperator::LeftArrayJoin
            | sast::JoinOperator::InnerArrayJoin => {}
        }
    }

    fn join_constraint(&mut self, c: &mut sast::JoinConstraint) {
        if let sast::JoinConstraint::On(e) = c {
            self.expr(e);
        }
    }

    fn table_factor(&mut self, f: &mut sast::TableFactor) {
        match f {
            sast::TableFactor::Table {
                args: Some(args), ..
            } => {
                for arg in &mut args.args {
                    self.function_arg(arg);
                }
                if let Some(settings) = &mut args.settings {
                    for s in settings {
                        self.expr(&mut s.value);
                    }
                }
            }
            sast::TableFactor::Table { .. } => {}
            sast::TableFactor::Derived { subquery, .. } => {
                self.query(subquery);
            }
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                self.table_with_joins(table_with_joins);
            }
            sast::TableFactor::Function { args, .. } => {
                for arg in args {
                    self.function_arg(arg);
                }
            }
            sast::TableFactor::TableFunction { expr, .. } => {
                self.expr(expr);
            }
            sast::TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    self.expr(e);
                }
            }
            _ => {}
        }
    }

    fn window_spec(&mut self, spec: &mut sast::WindowSpec) {
        for e in &mut spec.partition_by {
            self.expr(e);
        }
        for ob in &mut spec.order_by {
            self.expr(&mut ob.expr);
        }
    }

    fn function_arguments(&mut self, args: &mut sast::FunctionArguments) {
        match args {
            sast::FunctionArguments::List(list) => {
                for arg in &mut list.args {
                    self.function_arg(arg);
                }
            }
            sast::FunctionArguments::Subquery(q) => self.query(q),
            sast::FunctionArguments::None => {}
        }
    }

    fn function_arg(&mut self, arg: &mut sast::FunctionArg) {
        match arg {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))
            | sast::FunctionArg::Named {
                arg: sast::FunctionArgExpr::Expr(e),
                ..
            } => self.expr(e),
            _ => {}
        }
    }

    pub fn expr(&mut self, e: &mut sast::Expr) {
        // Replacement checks first (leaf forms).
        match e {
            sast::Expr::Identifier(ident) => {
                if let Some(idx) = self.name_index(ident) {
                    *e = self.args[idx].clone();
                    self.replacements += 1;
                }
                return;
            }
            sast::Expr::Value(v) => {
                if let sast::Value::Placeholder(text) = &v.value {
                    if let Some(idx) = self.placeholder_index(text) {
                        *e = self.args[idx].clone();
                        self.replacements += 1;
                    }
                }
                return;
            }
            _ => {}
        }
        match e {
            sast::Expr::Nested(inner) => self.expr(inner),
            sast::Expr::UnaryOp { expr, .. } => self.expr(expr),
            sast::Expr::BinaryOp { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            sast::Expr::IsNull(inner)
            | sast::Expr::IsNotNull(inner)
            | sast::Expr::IsTrue(inner)
            | sast::Expr::IsNotTrue(inner)
            | sast::Expr::IsFalse(inner)
            | sast::Expr::IsNotFalse(inner)
            | sast::Expr::IsUnknown(inner)
            | sast::Expr::IsNotUnknown(inner) => self.expr(inner),
            sast::Expr::IsDistinctFrom(left, right)
            | sast::Expr::IsNotDistinctFrom(left, right) => {
                self.expr(left);
                self.expr(right);
            }
            sast::Expr::Between {
                expr, low, high, ..
            } => {
                self.expr(expr);
                self.expr(low);
                self.expr(high);
            }
            sast::Expr::In { expr, target, .. } => {
                self.expr(expr);
                match target {
                    sast::InTarget::List(elems) => {
                        for el in elems {
                            self.expr(el);
                        }
                    }
                    sast::InTarget::Subquery(q) => self.query(q),
                    _ => {}
                }
            }
            sast::Expr::Like { expr, pattern, .. }
            | sast::Expr::ILike { expr, pattern, .. }
            | sast::Expr::SimilarTo { expr, pattern, .. } => {
                self.expr(expr);
                self.expr(pattern);
            }
            sast::Expr::AnyOp { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            sast::Expr::AllOp { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            sast::Expr::AtTimeZone {
                timestamp,
                time_zone,
            } => {
                self.expr(timestamp);
                self.expr(time_zone);
            }
            sast::Expr::Collate { expr, .. } => self.expr(expr),
            sast::Expr::Cast { expr, .. } => self.expr(expr),
            sast::Expr::Extract { expr, .. } => self.expr(expr),
            sast::Expr::Ceil { expr, .. } | sast::Expr::Floor { expr, .. } => self.expr(expr),
            sast::Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    self.expr(op);
                }
                for when in conditions {
                    self.expr(&mut when.condition);
                    self.expr(&mut when.result);
                }
                if let Some(els) = else_result {
                    self.expr(els);
                }
            }
            sast::Expr::Function(f) => {
                self.function_arguments(&mut f.args);
                for within in &mut f.within_group {
                    self.expr(&mut within.expr);
                }
                if let Some(filter) = &mut f.filter {
                    self.expr(filter);
                }
                if let Some(over) = &mut f.over {
                    match over {
                        sast::WindowType::WindowSpec(spec) => self.window_spec(spec),
                        sast::WindowType::NamedWindow(_) => {}
                    }
                }
            }
            sast::Expr::Subquery(q) => self.query(q),
            sast::Expr::Exists { subquery, .. } => self.query(subquery),
            sast::Expr::Array(elems) => {
                for el in &mut elems.elem {
                    self.expr(el);
                }
            }
            sast::Expr::Tuple(elems) => {
                for el in elems {
                    self.expr(el);
                }
            }
            sast::Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                self.expr(expr);
                if let Some(from) = substring_from {
                    self.expr(from);
                }
                if let Some(for_e) = substring_for {
                    self.expr(for_e);
                }
            }
            sast::Expr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                self.expr(expr);
                if let Some(what) = trim_what {
                    self.expr(what);
                }
                if let Some(chars) = trim_characters {
                    for c in chars.iter_mut() {
                        self.expr(c);
                    }
                }
            }
            sast::Expr::Position { expr, r#in } => {
                self.expr(expr);
                self.expr(r#in);
            }
            sast::Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                self.expr(expr);
                self.expr(overlay_what);
                self.expr(overlay_from);
                if let Some(for_e) = overlay_for {
                    self.expr(for_e);
                }
            }
            _ => {}
        }
    }

    /// Fail if an out-of-range `$n` placeholder was seen.
    pub fn finish(&self, func_name: &str) -> Result<()> {
        match &self.bad_placeholder {
            Some(p) => Err(Error::TypeError(format!(
                "function {func_name} body references parameter {p} which does not exist ({} parameter(s))",
                self.args.len()
            ))),
            None => Ok(()),
        }
    }
}

// ---------------------------------------------------------------------------
// Planned-expression rewriting / checks (scalar inlining)
// ---------------------------------------------------------------------------

/// Walk a planned expression counting nodes. Refuses the node
/// kinds that must never appear in a scalar body (aggregates,
/// windows, subqueries, the INSERT `DEFAULT` placeholder) and —
/// when `allow_columns` is false — any column reference (used to
/// prove a table-function argument is a constant).
pub fn check_planned_expr(expr: &Expr, allow_columns: bool) -> Result<usize> {
    let mut count = 0usize;
    check_planned_inner(expr, allow_columns, &mut count)?;
    Ok(count)
}

fn check_planned_inner(expr: &Expr, allow_columns: bool, count: &mut usize) -> Result<()> {
    *count += 1;
    if *count > MAX_UDF_EXPANSION_NODES {
        return Err(Error::TypeError(
            "expression exceeds the maximum size after user-defined function expansion".to_string(),
        ));
    }
    match expr {
        Expr::Literal(_) => Ok(()),
        Expr::Default => Err(Error::Unsupported(
            "DEFAULT is not allowed in a user-defined function body".to_string(),
        )),
        Expr::Column { .. } => {
            if allow_columns {
                Ok(())
            } else {
                Err(Error::TypeError(
                    "user-defined function arguments in FROM must be constants".to_string(),
                ))
            }
        }
        Expr::Unary { expr, .. } => check_planned_inner(expr, allow_columns, count),
        Expr::Binary { left, right, .. } => {
            check_planned_inner(left, allow_columns, count)?;
            check_planned_inner(right, allow_columns, count)
        }
        Expr::IsNull { expr, .. } => check_planned_inner(expr, allow_columns, count),
        Expr::InList { expr, list, .. } => {
            check_planned_inner(expr, allow_columns, count)?;
            for item in list {
                check_planned_inner(item, allow_columns, count)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            check_planned_inner(expr, allow_columns, count)?;
            check_planned_inner(low, allow_columns, count)?;
            check_planned_inner(high, allow_columns, count)
        }
        Expr::Like { expr, pattern, .. } => {
            check_planned_inner(expr, allow_columns, count)?;
            check_planned_inner(pattern, allow_columns, count)
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                check_planned_inner(op, allow_columns, count)?;
            }
            for (cond, res) in whens {
                check_planned_inner(cond, allow_columns, count)?;
                check_planned_inner(res, allow_columns, count)?;
            }
            match else_result {
                Some(els) => check_planned_inner(els, allow_columns, count),
                None => Ok(()),
            }
        }
        Expr::Cast { expr, .. } => check_planned_inner(expr, allow_columns, count),
        Expr::Function { args, .. } => {
            for arg in args {
                check_planned_inner(arg, allow_columns, count)?;
            }
            Ok(())
        }
        Expr::Extract { expr, .. } => check_planned_inner(expr, allow_columns, count),
        Expr::Aggregate { .. } => Err(Error::Unsupported(
            "aggregate functions are not allowed in a user-defined function body".to_string(),
        )),
        Expr::Window { .. } => Err(Error::Unsupported(
            "window functions are not allowed in a user-defined function body".to_string(),
        )),
        Expr::IsDistinctFrom { left, right, .. } => {
            check_planned_inner(left, allow_columns, count)?;
            check_planned_inner(right, allow_columns, count)
        }
        Expr::ScalarSubquery { .. } | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            Err(Error::Unsupported(
                "subqueries are not allowed in a scalar user-defined function body".to_string(),
            ))
        }
    }
}

/// Substitute parameter columns (`0..args.len()`) in a planned
/// scalar body with the planned argument expressions, counting
/// nodes against [`MAX_UDF_EXPANSION_NODES`] and refusing the
/// node kinds [`check_planned_expr`] refuses.
pub fn substitute_param_columns(expr: Expr, args: &[Expr]) -> Result<Expr> {
    let mut count = 0usize;
    substitute_inner(expr, args, &mut count)
}

fn substitute_inner(expr: Expr, args: &[Expr], count: &mut usize) -> Result<Expr> {
    *count += 1;
    if *count > MAX_UDF_EXPANSION_NODES {
        return Err(Error::TypeError(
            "expression exceeds the maximum size after user-defined function expansion".to_string(),
        ));
    }
    Ok(match expr {
        Expr::Column { idx, .. } if idx < args.len() => args[idx].clone(),
        Expr::Literal(_) => expr,
        Expr::Default => {
            return Err(Error::Unsupported(
                "DEFAULT is not allowed in a user-defined function body".to_string(),
            ));
        }
        Expr::Column { .. } => expr,
        Expr::Unary { op, expr, ty } => Expr::Unary {
            op,
            expr: Box::new(substitute_inner(*expr, args, count)?),
            ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op,
            left: Box::new(substitute_inner(*left, args, count)?),
            right: Box::new(substitute_inner(*right, args, count)?),
            ty,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(substitute_inner(*expr, args, count)?),
            negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let mut out = Vec::with_capacity(list.len());
            for item in list {
                out.push(substitute_inner(item, args, count)?);
            }
            Expr::InList {
                expr: Box::new(substitute_inner(*expr, args, count)?),
                list: out,
                negated,
            }
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(substitute_inner(*expr, args, count)?),
            low: Box::new(substitute_inner(*low, args, count)?),
            high: Box::new(substitute_inner(*high, args, count)?),
            negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(substitute_inner(*expr, args, count)?),
            pattern: Box::new(substitute_inner(*pattern, args, count)?),
            negated,
            case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            let mut out_whens = Vec::with_capacity(whens.len());
            for (cond, res) in whens {
                out_whens.push((
                    substitute_inner(cond, args, count)?,
                    substitute_inner(res, args, count)?,
                ));
            }
            Expr::Case {
                operand: match operand {
                    Some(op) => Some(Box::new(substitute_inner(*op, args, count)?)),
                    None => None,
                },
                whens: out_whens,
                else_result: match else_result {
                    Some(els) => Some(Box::new(substitute_inner(*els, args, count)?)),
                    None => None,
                },
                ty,
            }
        }
        Expr::Cast { expr, target } => Expr::Cast {
            expr: Box::new(substitute_inner(*expr, args, count)?),
            target,
        },
        Expr::Function {
            name,
            args: fargs,
            ty,
        } => {
            let mut out = Vec::with_capacity(fargs.len());
            for arg in fargs {
                out.push(substitute_inner(arg, args, count)?);
            }
            Expr::Function {
                name,
                args: out,
                ty,
            }
        }
        Expr::Extract { field, expr } => Expr::Extract {
            field,
            expr: Box::new(substitute_inner(*expr, args, count)?),
        },
        Expr::Aggregate { .. } => {
            return Err(Error::Unsupported(
                "aggregate functions are not allowed in a user-defined function body".to_string(),
            ));
        }
        Expr::Window { .. } => {
            return Err(Error::Unsupported(
                "window functions are not allowed in a user-defined function body".to_string(),
            ));
        }
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(substitute_inner(*left, args, count)?),
            right: Box::new(substitute_inner(*right, args, count)?),
            negated,
        },
        Expr::ScalarSubquery { .. } | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            return Err(Error::Unsupported(
                "subqueries are not allowed in a scalar user-defined function body".to_string(),
            ));
        }
    })
}

// ---------------------------------------------------------------------------
// Engine registry + persistence
// ---------------------------------------------------------------------------

impl crate::Engine {
    /// Directory holding persisted function definitions
    /// (`<root>/.functions/`), `None` on in-memory engines.
    pub(crate) fn functions_dir(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".functions"))
    }

    /// Load persisted function definitions from
    /// `<root>/.functions/*.sql` into the registry. Unreadable or
    /// unparsable entries are skipped with a warning (mirrors
    /// view loading: discovery must not brick on a stray file).
    pub(crate) fn load_functions(&self) {
        let Some(dir) = self.functions_dir() else {
            return;
        };
        self.functions
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        let mut paths: Vec<std::path::PathBuf> = entries.flatten().map(|e| e.path()).collect();
        paths.sort();
        let mut loaded: Vec<UserFunction> = Vec::new();
        for path in paths {
            if path.extension().and_then(|s| s.to_str()) != Some("sql") {
                continue;
            }
            match std::fs::read_to_string(&path) {
                Ok(sql) => match UserFunction::parse_definition(&sql) {
                    Ok(func) => loaded.push(func),
                    Err(e) => {
                        eprintln!(
                            "warning: skipping invalid function definition {}: {e}",
                            path.display()
                        );
                    }
                },
                Err(e) => {
                    eprintln!(
                        "warning: skipping unreadable function file {}: {e}",
                        path.display()
                    );
                }
            }
        }
        let mut functions = self.functions.write().unwrap_or_else(|p| p.into_inner());
        for func in loaded {
            let slot = functions.entry(func.name.clone()).or_default();
            slot.retain(|f| f.signature_types() != func.signature_types());
            slot.push(func);
        }
        for overloads in functions.values_mut() {
            overloads.sort_by_key(|f| f.signature_types());
        }
    }

    /// All overloads registered under `name` (normalized).
    pub(crate) fn user_functions_named(&self, name: &str) -> Vec<UserFunction> {
        self.functions
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .cloned()
            .unwrap_or_default()
    }

    /// Every registered user function, sorted by signature.
    pub(crate) fn all_user_functions(&self) -> Vec<UserFunction> {
        let mut out: Vec<UserFunction> = self
            .functions
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .flat_map(|v| v.iter().cloned())
            .collect();
        out.sort_by_key(|f| f.signature());
        out
    }

    /// The overload with exactly these argument types, if any.
    pub(crate) fn user_function_by_signature(
        &self,
        name: &str,
        arg_types: &[SqlType],
    ) -> Option<UserFunction> {
        let wanted: Vec<String> = arg_types.iter().map(|t| sql_type_name(*t)).collect();
        self.user_functions_named(name).into_iter().find(|f| {
            f.arg_types()
                .iter()
                .map(|t| sql_type_name(*t))
                .collect::<Vec<_>>()
                == wanted
        })
    }

    fn function_file_name(func: &UserFunction) -> String {
        let slug: String = func
            .signature_types()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .collect();
        let name_slug: String = func
            .name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        format!("{name_slug}__{slug}.sql")
    }

    /// Store (or replace) a function definition in the registry
    /// and, on disk engines, in `<root>/.functions/` (atomic
    /// temp-file + rename + fsync, like `.views/`).
    pub(crate) fn store_user_function(&self, func: &UserFunction) -> Result<()> {
        if let Some(dir) = self.functions_dir() {
            std::fs::create_dir_all(&dir)?;
            let path = dir.join(Self::function_file_name(func));
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let tmp = std::path::PathBuf::from(tmp_os);
            {
                use std::io::Write as _;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)?;
                f.write_all(func.definition_sql.as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            crate::partition::sync_dir_best_effort(&dir);
        }
        let mut functions = self.functions.write().unwrap_or_else(|p| p.into_inner());
        let slot = functions.entry(func.name.clone()).or_default();
        slot.retain(|f| f.signature_types() != func.signature_types());
        slot.push(func.clone());
        Ok(())
    }

    /// Remove the overload with exactly these argument types.
    /// Returns whether it existed.
    pub(crate) fn remove_user_function(&self, name: &str, arg_types: &[SqlType]) -> bool {
        let wanted: Vec<String> = arg_types.iter().map(|t| sql_type_name(*t)).collect();
        let mut removed: Option<UserFunction> = None;
        {
            let mut functions = self.functions.write().unwrap_or_else(|p| p.into_inner());
            if let Some(slot) = functions.get_mut(name) {
                slot.retain(|f| {
                    let hit = f
                        .arg_types()
                        .iter()
                        .map(|t| sql_type_name(*t))
                        .collect::<Vec<_>>()
                        == wanted;
                    if hit {
                        removed = Some(f.clone());
                    }
                    !hit
                });
                if slot.is_empty() {
                    functions.remove(name);
                }
            }
        }
        let removed = match removed {
            Some(f) => {
                if let Some(dir) = self.functions_dir() {
                    let path = dir.join(Self::function_file_name(&f));
                    let _ = std::fs::remove_file(&path);
                    let mut tmp_os = path.as_os_str().to_owned();
                    tmp_os.push(".tmp");
                    let _ = std::fs::remove_file(std::path::PathBuf::from(tmp_os));
                    crate::partition::sync_dir_best_effort(&dir);
                }
                true
            }
            None => false,
        };
        removed
    }

    /// Remove by the replication payload identity
    /// (`name` + comma-joined type names).
    pub(crate) fn remove_user_function_by_signature_str(&self, name: &str, signature_types: &str) {
        // Resolve the stored types back through the registry: the
        // signature string is produced by `sql_type_name`, and
        // stored overloads render identically.
        let target: Option<UserFunction> = self
            .user_functions_named(name)
            .into_iter()
            .find(|f| f.signature_types() == signature_types);
        if let Some(func) = target {
            self.remove_user_function(&func.name, &func.arg_types());
        }
    }

    /// First object that depends on a function called `name`:
    /// a view whose defining query mentions `name(`, or another
    /// function body that mentions it. Returns a description for
    /// the error message (`view "v"` / `function g(bigint)`).
    /// The function identified by `self_signature` is excluded
    /// (a body mentioning its own name is recursion, handled by
    /// the depth guard, not a drop dependency).
    pub(crate) fn function_dependent(&self, name: &str, self_signature: &str) -> Option<String> {
        let views = self.views.read().unwrap_or_else(|p| p.into_inner()).clone();
        for (view_name, sql) in &views {
            if mentions_call(sql, name) {
                return Some(format!("view {view_name:?}"));
            }
        }
        for func in self.all_user_functions() {
            if func.signature() == self_signature {
                continue;
            }
            if mentions_call(&func.body_sql, name) {
                return Some(format!("function {}", func.signature()));
            }
        }
        None
    }
}

/// Whether SQL text mentions a call `name(` (word-boundary,
/// case-insensitive, whitespace allowed before the parenthesis).
fn mentions_call(sql: &str, name: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    let needle = name.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut start = 0usize;
    while let Some(pos) = lower[start..].find(&needle) {
        let at = start + pos;
        let before_ok = at == 0
            || !(bytes[at - 1].is_ascii_alphanumeric()
                || bytes[at - 1] == b'_'
                || bytes[at - 1] == b'$');
        let mut i = at + needle.len();
        while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t' || bytes[i] == b'\n') {
            i += 1;
        }
        if before_ok && i < bytes.len() && bytes[i] == b'(' {
            return true;
        }
        start = at + needle.len();
    }
    false
}

// ---------------------------------------------------------------------------
// pg_proc hook
// ---------------------------------------------------------------------------

/// `pg_proc` rows for every registered user function (29 columns,
/// in the order of the virtual `pg_proc` schema in `pg_compat`).
/// This is the small catalog hook that makes psql's `\df` list
/// user functions; builtins are not enumerated (as before, the
/// stub is otherwise empty).
pub fn pg_proc_rows(engine: &crate::Engine) -> Vec<Vec<Value>> {
    const NS_PUBLIC: i64 = 2200;
    let oid_of = |ty: SqlType| Value::Long(sql_type_oid(ty));
    engine
        .all_user_functions()
        .into_iter()
        .enumerate()
        .map(|(i, f)| {
            let nargs = f.params.len();
            let typed = f
                .params
                .iter()
                .take_while(|p| p.default_sql.is_none())
                .count();
            let space_oids = |params: &[UdfParam]| -> String {
                params
                    .iter()
                    .map(|p| sql_type_oid(p.ty).to_string())
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            let brace_oids = |params: &[UdfParam]| -> String {
                format!(
                    "{{{}}}",
                    params
                        .iter()
                        .map(|p| sql_type_oid(p.ty).to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                )
            };
            let (prorettype, protrftypes) = match &f.ret {
                UdfReturn::Scalar(ty) | UdfReturn::SetOf(ty) => (oid_of(*ty), Value::Null),
                UdfReturn::Table(cols) => {
                    let inner: Vec<UdfParam> = cols
                        .iter()
                        .map(|(_, t)| UdfParam {
                            name: None,
                            ty: *t,
                            default_sql: None,
                        })
                        .collect();
                    (Value::Long(2249), Value::Text(brace_oids(&inner)))
                }
            };
            let retset = !f.is_scalar();
            let argnames = if nargs == 0 {
                Value::Null
            } else {
                let names: Vec<String> = f
                    .params
                    .iter()
                    .enumerate()
                    .map(|(idx, p)| p.name.clone().unwrap_or_else(|| synthetic_param_name(idx)))
                    .collect();
                Value::Text(format!("{{{}}}", names.join(",")))
            };
            let argmodes = if nargs == 0 {
                Value::Null
            } else {
                Value::Text(format!("{{{}}}", vec!["i"; nargs].join(",")))
            };
            let allargtypes = if nargs == 0 {
                Value::Null
            } else {
                Value::Text(brace_oids(&f.params))
            };
            let defaults: Vec<String> = f
                .params
                .iter()
                .filter_map(|p| p.default_sql.clone())
                .collect();
            let argdefaults = if defaults.is_empty() {
                Value::Null
            } else {
                Value::Text(defaults.join(" "))
            };
            vec![
                Value::Long(600_001 + i as i64),                // oid
                Value::Text(f.name.clone()),                    // proname
                Value::Long(NS_PUBLIC),                         // pronamespace
                Value::Long(10),                                // proowner
                Value::Long(13),                                // prolang (sql)
                Value::Float(100.0),                            // procost
                Value::Float(if retset { 100.0 } else { 0.0 }), // prorows
                Value::Text("u".to_string()),                   // proparallel
                Value::Long(typed as i64),                      // pronargs
                Value::Text(space_oids(&f.params[..typed])),    // pronargtypes
                Value::Text(space_oids(&f.params)),             // proargtypes
                allargtypes,                                    // proallargtypes
                argmodes,                                       // proargmodes
                argnames,                                       // proargnames
                argdefaults,                                    // proargdefaults
                protrftypes,                                    // protrftypes
                prorettype,                                     // prorettype
                Value::Null,                                    // prosupport
                Value::Text("f".to_string()),                   // prokind
                Value::Bool(false),                             // prosecdef
                Value::Bool(false),                             // proleakproof
                Value::Bool(f.strict),                          // proisstrict
                Value::Bool(retset),                            // proretset
                Value::Text("v".to_string()),                   // provolatile
                Value::Text(f.body_sql.clone()),                // prosrc
                Value::Null,                                    // probin
                Value::Null,                                    // proconfig
                Value::Null,                                    // proacl
            ]
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(sql: &str) -> UserFunction {
        UserFunction::parse_definition(sql).expect("definition parses")
    }

    #[test]
    fn definition_render_roundtrips() {
        let f = parse(
            "CREATE FUNCTION add_tax(px double precision, rate double precision DEFAULT 0.1) \
             RETURNS double precision LANGUAGE sql STRICT AS $$ SELECT px * (1 + rate) $$",
        );
        assert_eq!(f.name, "add_tax");
        assert_eq!(f.params.len(), 2);
        assert_eq!(f.params[0].name.as_deref(), Some("px"));
        assert_eq!(f.params[1].default_sql.as_deref(), Some("0.1"));
        assert!(f.strict);
        assert_eq!(f.ret, UdfReturn::Scalar(SqlType::Float));
        assert_eq!(f.signature(), "add_tax(double precision, double precision)");
        // The rendered canonical form re-parses to the same fields.
        let g = parse(&f.definition_sql);
        assert_eq!(g.name, f.name);
        assert_eq!(g.params, f.params);
        assert_eq!(g.ret, f.ret);
        assert_eq!(g.body_sql, f.body_sql);
        assert_eq!(g.strict, f.strict);
    }

    #[test]
    fn table_and_setof_returns_parse() {
        let t = parse("CREATE FUNCTION g() RETURNS TABLE(x bigint, y text) AS $$ SELECT 1, 'a' $$");
        assert_eq!(
            t.ret,
            UdfReturn::Table(vec![
                ("x".to_string(), SqlType::Long),
                ("y".to_string(), SqlType::Text),
            ])
        );
        let s = parse("CREATE FUNCTION h(a bigint) RETURNS SETOF bigint AS $$ SELECT a $$");
        assert_eq!(s.ret, UdfReturn::SetOf(SqlType::Long));
        assert_eq!(s.output_columns(), vec![("h".to_string(), SqlType::Long)]);
    }

    #[test]
    fn required_after_default_is_refused() {
        let err = UserFunction::parse_definition(
            "CREATE FUNCTION bad(a bigint DEFAULT 1, b bigint) RETURNS bigint AS $$ SELECT a $$",
        )
        .expect_err("required parameter after a default must be refused");
        assert!(err.to_string().contains("required parameters"), "{err}");
    }

    #[test]
    fn castable_matrix() {
        assert!(castable(SqlType::Long, SqlType::Float));
        assert!(castable(SqlType::Null, SqlType::Text));
        assert!(castable(SqlType::Text, SqlType::Long));
        assert!(castable(SqlType::Text, SqlType::Timestamp));
        assert!(castable(SqlType::Date, SqlType::Timestamp));
        assert!(!castable(SqlType::Bool, SqlType::Long));
        assert!(!castable(SqlType::Timestamp, SqlType::Long));
        assert!(castable(SqlType::Float, SqlType::Text));
    }

    #[test]
    fn mentions_call_word_boundary() {
        assert!(mentions_call("SELECT myfunc (px)", "myfunc"));
        assert!(mentions_call("select MYFUNC(px)", "myfunc"));
        assert!(!mentions_call("SELECT myfuncx(px)", "myfunc"));
        assert!(!mentions_call("SELECT xmyfunc(px)", "myfunc"));
        assert!(!mentions_call("SELECT myfunc FROM t", "myfunc"));
    }
}
