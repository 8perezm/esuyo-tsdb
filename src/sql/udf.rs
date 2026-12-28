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
/// Maximum declared parameters per function (review N2): CREATE
/// refuses above this cleanly, so every creatable function stays
/// droppable (the replication DROP signature is capped at 1 MiB,
/// far beyond what 100 parameters render to).
pub(crate) const MAX_UDF_PARAMS: usize = 100;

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

impl UdfReturn {
    /// Whether two return shapes are the same identity (review
    /// N6): numeric typmods collapse, so `NUMERIC(10,2)` and
    /// `NUMERIC` do not count as a return-type change for
    /// `OR REPLACE` (the typmod itself still applies rounding).
    pub fn same_identity(&self, other: &UdfReturn) -> bool {
        match (self, other) {
            (UdfReturn::Scalar(a), UdfReturn::Scalar(b))
            | (UdfReturn::SetOf(a), UdfReturn::SetOf(b)) => {
                identity_type_name(*a) == identity_type_name(*b)
            }
            (UdfReturn::Table(a), UdfReturn::Table(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b.iter()).all(|((an, at), (bn, bt))| {
                        an == bn && identity_type_name(*at) == identity_type_name(*bt)
                    })
            }
            _ => false,
        }
    }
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
    /// Numeric typmods are excluded (review N6): in PostgreSQL a
    /// typmod is not part of a function's identity, so
    /// `numeric(10,2)` and `numeric` are the same overload.
    pub fn signature_types(&self) -> String {
        self.arg_types()
            .iter()
            .map(|t| identity_type_name(*t))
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
                    Some(n) => format!("{} ", quote_ident(n)),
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
                    .map(|(n, t)| format!("{} {}", quote_ident(n), sql_type_name(*t)))
                    .collect();
                format!("TABLE({})", cols_sql.join(", "))
            }
        };
        let tag = pick_dollar_tag(body_sql);
        let strict_sql = if strict { " STRICT" } else { "" };
        format!(
            "CREATE OR REPLACE FUNCTION {}({}) RETURNS {ret_sql} LANGUAGE sql{strict_sql} \
             AS {tag}{body}{tag}",
            quote_ident(name),
            params_sql.join(", "),
            body = body_sql,
            tag = tag,
        )
    }

    /// Build a definition from a parsed `CREATE FUNCTION`
    /// statement, returning `(function, or_replace)`. The
    /// rendered canonical definition is verified to round-trip
    /// (re-parse to an identical function) before returning:
    /// a definition that cannot be replayed must never reach a
    /// persistence file or a replication log (review F1 — the
    /// pre-fix behaviour bricked disk-backed nodes at open).
    pub fn from_ast(cf: &sast::CreateFunction) -> Result<(Self, bool)> {
        let (func, or_replace) = Self::from_ast_unchecked(cf)?;
        // Review N2: CREATE refuses oversized parameter lists
        // cleanly here (the checked entry point). The load path
        // ([`parse_definition`]) deliberately bypasses this cap
        // so a pre-existing oversized definition stays loaded —
        // and therefore droppable — instead of vanishing.
        if func.params.len() > MAX_UDF_PARAMS {
            return Err(type_error(format!(
                "function {} has {} parameters, exceeding the maximum of {MAX_UDF_PARAMS} parameters",
                func.name,
                func.params.len()
            )));
        }
        func.check_roundtrip()?;
        Ok((func, or_replace))
    }

    /// Verify that `self.definition_sql` re-parses to a function
    /// identical to `self` and that the persistence file name is
    /// a legal length. Called at CREATE (plan time, before
    /// anything is logged or written) so an un-round-trippable
    /// definition is refused cleanly instead of poisoning the
    /// node when the WAL record is applied/replayed.
    pub fn check_roundtrip(&self) -> Result<()> {
        let back = Self::parse_definition(&self.definition_sql).map_err(|e| {
            Error::TypeError(format!(
                "function {} definition does not round-trip (rendered definition fails to re-parse: {e})",
                self.signature()
            ))
        })?;
        if back != *self {
            return Err(Error::TypeError(format!(
                "function {} definition does not round-trip (re-parsed definition differs: {:?})",
                self.signature(),
                back.signature()
            )));
        }
        let fname = crate::Engine::function_file_name(self);
        if fname.len() > 200 {
            return Err(Error::TypeError(format!(
                "function {} name/signature too long for persistence file naming",
                self.signature()
            )));
        }
        Ok(())
    }

    fn from_ast_unchecked(cf: &sast::CreateFunction) -> Result<(Self, bool)> {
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
        // Single user schema (review F4): CREATE in any schema
        // other than `public` is refused instead of silently
        // landing in `public` (a different name in PostgreSQL).
        super::plan::check_function_schema(&super::plan::object_name_qualifier(&cf.name)?)?;
        let name = super::plan::object_name_last(&cf.name)?;
        validate_name(&name)
            .map_err(|e| Error::InvalidName(format!("function name {name:?}: {e}")))?;
        // PostgreSQL truncates identifiers at NAMEDATALEN (63
        // usable bytes); refuse longer names cleanly instead of
        // risking over-long persistence file names (review F1).
        // The charset check above already limits names to ASCII,
        // so byte length == char count here.
        if name.len() > 63 {
            return Err(Error::InvalidName(format!(
                "function name {name:?} is too long (maximum 63 bytes, as in PostgreSQL)"
            )));
        }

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

        // Body forms (review F14): `AS $$...$$` / `AS '...'` string
        // literals (the classic form), plus the PostgreSQL 16
        // `RETURN <expr>` / `AS RETURN <expr>` /
        // `AS RETURN SELECT …` forms whose expression text becomes
        // the stored body verbatim (re-rendered as a dollar-quoted
        // string literal in the canonical definition).
        let body_sql = match &cf.function_body {
            None => {
                return Err(type_error(format!(
                    "function {name} requires an AS $$...$$ body"
                )));
            }
            Some(
                sast::CreateFunctionBody::Return(e) | sast::CreateFunctionBody::AsReturnExpr(e),
            ) => match e {
                sast::Expr::Subquery(q) => q.to_string(),
                other => other.to_string(),
            },
            Some(sast::CreateFunctionBody::AsReturnSelect(sel)) => sel.to_string(),
            Some(sast::CreateFunctionBody::AsBeforeOptions { body, .. }) => extract_body_text(body)
                .ok_or_else(|| {
                    Error::Unsupported(format!(
                        "function {name} body must be a string literal (AS $$...$$)"
                    ))
                })?,
            Some(sast::CreateFunctionBody::AsAfterOptions(e)) => {
                extract_body_text(e).ok_or_else(|| {
                    Error::Unsupported(format!(
                        "function {name} body must be a string literal (AS $$...$$)"
                    ))
                })?
            }
            Some(_) => {
                return Err(unsupported(format!(
                    "function {name} body form (BEGIN…END bodies are not supported)"
                )));
            }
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
            // Unchecked: `from_ast` itself round-trip-verifies via
            // `parse_definition`; going through the checked entry
            // point here would recurse forever.
            Some(sast::Statement::CreateFunction(cf)) => Ok(Self::from_ast_unchecked(&cf)?.0),
            _ => Err(Error::Parse(
                "stored function definition is not a CREATE FUNCTION statement".to_string(),
            )),
        }
    }
}

/// Quote an identifier for SQL rendering (`"` doubled inside).
/// Always quoting (even plain lowercase names) is what makes the
/// rendered definition round-trip: an unquoted rendering would
/// fold mixed-case quoted names to lowercase and turn dotted
/// names into schema-qualified ones on re-parse (review F1).
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn pick_dollar_tag(body: &str) -> String {
    // Unbounded supply: `$$`, then `$udf0$`, `$udf1$`, ... until a
    // tag that does not occur in the body is found. Any finite
    // candidate list can be defeated by a body containing all of
    // them (review F1); the body's finite length bounds this loop.
    if !body.contains("$$") {
        return "$$".to_string();
    }
    let mut n = 0u64;
    loop {
        let tag = format!("$udf{n}$");
        if !body.contains(&tag) {
            return tag;
        }
        n += 1;
    }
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

/// Identity type name for overload matching (review N6): numeric
/// typmods collapse to bare `numeric`, so typmod twins are the
/// same function identity everywhere (CREATE duplicate check,
/// OR REPLACE lookup, DROP lookup, persistence file names). The
/// declared typmod itself is kept on the stored parameter (and
/// still applies rounding at call time).
pub fn identity_type_name(ty: SqlType) -> String {
    match ty {
        SqlType::Numeric(_) => "numeric".to_string(),
        other => sql_type_name(other),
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
        SqlType::TypedText(oid, _) => match oid {
            25 => "text".to_string(),
            1043 => "character varying".to_string(),
            1042 => "character".to_string(),
            19 => "name".to_string(),
            114 => "json".to_string(),
            3802 => "jsonb".to_string(),
            22 => "int2vector".to_string(),
            30 => "oidvector".to_string(),
            other => crate::types::pg_array_elem_name(other)
                .map(|e| format!("{e}[]"))
                .unwrap_or_else(|| "text".to_string()),
        },
        SqlType::Timestamp => "timestamp".to_string(),
        SqlType::Date => "date".to_string(),
        SqlType::Time => "time".to_string(),
        SqlType::TimestampTz => "timestamptz".to_string(),
        SqlType::Interval => "interval".to_string(),
        SqlType::Json => "json".to_string(),
        SqlType::Jsonb => "jsonb".to_string(),
        SqlType::Array(_) => "text[]".to_string(),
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

/// A typed dummy literal for CREATE-time table-body validation
/// (review F6): unlike `NULL::<type>`, an integer dummy (`0`)
/// satisfies the planner's `LIMIT`/`OFFSET` integer-constant
/// requirement, so `… LIMIT n` / `LIMIT $1` table bodies can be
/// created. Values are neutral (0 / '' / false / epoch).
pub fn dummy_literal_sql(ty: SqlType) -> String {
    match ty {
        SqlType::Bool => "false".to_string(),
        SqlType::Short | SqlType::Int | SqlType::Long => "0".to_string(),
        SqlType::Real | SqlType::Float => "0.0".to_string(),
        SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) | SqlType::Null => {
            "''".to_string()
        }
        SqlType::Timestamp => "'1970-01-01'::timestamp".to_string(),
        SqlType::Date => "'1970-01-01'::date".to_string(),
        SqlType::Time => "'00:00:00'::time".to_string(),
        SqlType::TimestampTz => "'1970-01-01 00:00:00+00'::timestamptz".to_string(),
        SqlType::Interval => "'0'::interval".to_string(),
        SqlType::Json => "'null'::json".to_string(),
        SqlType::Jsonb => "'null'::jsonb".to_string(),
        SqlType::Array(_) => "''".to_string(),
        SqlType::Numeric(tm) => {
            if tm == crate::types::NUMERIC_UNCONSTRAINED {
                "0".to_string()
            } else {
                format!("0::{}", sql_type_name(ty))
            }
        }
        SqlType::Uuid => "'00000000-0000-0000-0000-000000000000'::uuid".to_string(),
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
        SqlType::TypedText(oid, _) => i64::from(oid),
        SqlType::Timestamp => 1114,
        SqlType::Date => 1082,
        SqlType::Time => 1083,
        SqlType::TimestampTz => 1184,
        SqlType::Interval => 1186,
        SqlType::Json => 114,
        SqlType::Jsonb => 3802,
        SqlType::Array(oid) => oid as i64,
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
                SqlType::Bool
                    | SqlType::Timestamp
                    | SqlType::Date
                    | SqlType::Uuid
                    | SqlType::Time
                    | SqlType::TimestampTz
                    | SqlType::Interval
                    | SqlType::Json
                    | SqlType::Jsonb
            ))
    {
        return true;
    }
    if matches!(
        (from, to),
        (SqlType::Timestamp, SqlType::Date)
            | (SqlType::Date, SqlType::Timestamp)
            | (SqlType::Timestamp, SqlType::TimestampTz)
            | (SqlType::TimestampTz, SqlType::Timestamp)
            | (SqlType::Date, SqlType::TimestampTz)
            | (SqlType::TimestampTz, SqlType::Date)
            | (SqlType::TimestampTz, SqlType::Time)
    ) {
        return true;
    }
    // Assignment cast to text exists for every scalar type in
    // PostgreSQL (via the type's output function).
    to == SqlType::Text
}

/// Implicit-cast widening distance for overload resolution
/// (review F7): PostgreSQL function resolution considers only
/// *implicit* casts — assignment casts (e.g. bigint→text,
/// numeric→integer, anything→text) do not make an overload
/// viable. Returns the widening distance when `from` implicitly
/// casts to `to`, else `None`. Exact matches are handled by
/// [`match_score`], not here.
pub fn implicit_widening(from: SqlType, to: SqlType) -> Option<usize> {
    let int_rank = |t: SqlType| match t {
        SqlType::Short => Some(0usize),
        SqlType::Int => Some(1),
        SqlType::Long => Some(2),
        _ => None,
    };
    let both_numeric_typmods = matches!((from, to), (SqlType::Numeric(_), SqlType::Numeric(_)));
    if both_numeric_typmods {
        return None; // exact-equivalent, handled by match_score
    }
    if let (Some(fr), Some(tr)) = (int_rank(from), int_rank(to)) {
        if tr > fr {
            return Some(tr - fr);
        }
        return None;
    }
    if from.is_integer() {
        return Some(match to {
            // int8→double is the shortest path; the preferred
            // type (double) also wins the tie-break in match_score.
            SqlType::Float => 3 - int_rank(from).unwrap(),
            SqlType::Real => 4 - int_rank(from).unwrap(),
            SqlType::Numeric(_) => 4 - int_rank(from).unwrap(),
            _ => return None,
        });
    }
    match (from, to) {
        (SqlType::Real, SqlType::Float) => Some(1),
        (SqlType::Real, SqlType::Numeric(_)) => Some(2),
        (SqlType::Float, SqlType::Numeric(_)) => Some(1),
        (SqlType::Numeric(_), SqlType::Float) => Some(1),
        (SqlType::Numeric(_), SqlType::Real) => Some(2),
        (SqlType::Date, SqlType::Timestamp) => Some(1),
        (SqlType::Timestamp, SqlType::Date) => Some(1),
        // PostgreSQL implicit casts into timestamptz (review N4).
        (SqlType::Date, SqlType::TimestampTz) => Some(1),
        (SqlType::Timestamp, SqlType::TimestampTz) => Some(1),
        _ => None,
    }
}

/// Overload-match score for one argument (review F7), as a
/// lexicographic `(tier, distance, preferred_penalty)` triple
/// summed component-wise over arguments:
/// exact (incl. text/symbol and numeric-typmod equivalence) = 0;
/// NULL literal = 1; implicit widening = 2 (distance = widening
/// steps; penalty 0 when the target is the numeric category's
/// preferred type, `double`, else 1 — PostgreSQL's tie-break);
/// a text *literal* coercible to the parameter = 3 (unknown-type
/// literal resolution). `None` = overload not viable.
pub type MatchScore = (usize, usize, usize);

pub fn match_score(from: SqlType, to: SqlType, text_literal: bool) -> Option<MatchScore> {
    let textish = |t: SqlType| matches!(t, SqlType::Text | SqlType::Symbol);
    if from == to
        || (textish(from) && textish(to))
        || matches!((from, to), (SqlType::Numeric(_), SqlType::Numeric(_)))
    {
        return Some((0, 0, 0));
    }
    if from == SqlType::Null {
        return Some((1, 0, 0));
    }
    if let Some(distance) = implicit_widening(from, to) {
        let preferred_penalty = if to == SqlType::Float && from.is_numeric() {
            0
        } else {
            1
        };
        return Some((2, distance, preferred_penalty));
    }
    if text_literal && textish(from) && castable(from, to) {
        return Some((3, 0, 0));
    }
    None
}

/// Whether a planned expression is a text literal (unknown-type
/// literal resolution in [`match_score`]).
pub fn is_text_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(Value::Text(_)))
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
    // Depth-guard the raw text before building a deep AST: the
    // recursive walks over the parsed body (placeholder
    // substitution, dependency collection) can overflow the
    // stack on a several-hundred-term flat chain before the
    // planner's own depth guard ever runs (the outer CREATE
    // statement hides the body inside a dollar-quoted string,
    // so its text guard never sees the chain).
    super::pg_compat::validate_sql_text_shape(&wrapped)?;
    let stmts =
        Parser::parse_sql(&GenericDialect {}, &wrapped).map_err(|e| Error::Parse(e.to_string()))?;
    extract_single_projection(&stmts)
}

/// Parse a scalar-function body: a bare expression or
/// `SELECT <expr>` with no `FROM`/clauses. Returns the expression.
pub fn parse_scalar_body(body: &str) -> Result<sast::Expr> {
    let trimmed = body.trim();
    // See `parse_expr_text`: refuse over-deep bodies from the
    // raw text, before any recursive AST walk.
    super::pg_compat::validate_sql_text_shape(trimmed)?;
    // Leading `--`/`/* … */` comments must not disguise a SELECT
    // body (review F13): detect on the comment-stripped prefix,
    // but parse the original text (the parser skips comments).
    if starts_with_select(strip_leading_comments(trimmed)) {
        let stmts = Parser::parse_sql(&GenericDialect {}, trimmed)
            .map_err(|e| Error::Parse(e.to_string()))?;
        extract_single_projection(&stmts)
    } else {
        parse_expr_text(trimmed)
    }
}

/// Strip leading whitespace and `--`/`/* … */` comments
/// (block comments nest, as in PostgreSQL). Returns the first
/// non-comment token start.
fn strip_leading_comments(mut text: &str) -> &str {
    loop {
        text = text.trim_start();
        if let Some(rest) = text.strip_prefix("--") {
            match rest.find('\n') {
                Some(i) => text = &rest[i + 1..],
                None => return "",
            }
        } else if text.starts_with("/*") {
            let bytes = text.as_bytes();
            let mut depth = 0usize;
            let mut i = 0usize;
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return "";
            }
            text = &text[i..];
        } else {
            return text;
        }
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
    let expr = match select.projection.as_slice() {
        [sast::SelectItem::UnnamedExpr(e)] => e,
        [sast::SelectItem::ExprWithAlias { expr, .. }] => expr,
        [sast::SelectItem::ExprWithAliases { expr, .. }] => expr,
        _ => {
            return Err(Error::Unsupported(
                "scalar function body must return exactly one expression".to_string(),
            ));
        }
    };
    // Refuse over-deep bodies from the *parsed* AST (iterative
    // walk) before any recursive substituter/planner walk sees
    // them: a flat several-hundred-term chain has AST depth in
    // the hundreds while its text-guard simulation stays shallow.
    super::pg_compat::walk_expr_read(expr, &mut |_| Ok(()))?;
    Ok(expr.clone())
}

/// Collect the (unqualified, normalized) names of every base
/// table named in a parsed query's FROM clauses, recursing into
/// CTEs, derived tables, nested joins and set-operation arms.
/// Used at CREATE to refuse table-function parameters whose name
/// collides with a body column (review F5): the substituter
/// rewrites bare identifiers by name, so such a parameter would
/// silently replace the column everywhere.
pub fn collect_from_table_names(q: &sast::Query) -> Vec<String> {
    fn factor(f: &sast::TableFactor, out: &mut Vec<String>) {
        match f {
            sast::TableFactor::Table { name, .. } => {
                if let Ok(n) = super::plan::object_name_last(name) {
                    out.push(n);
                }
            }
            sast::TableFactor::Derived { subquery, .. } => query(subquery, out),
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => with_joins(table_with_joins, out),
            _ => {}
        }
    }
    fn with_joins(twj: &sast::TableWithJoins, out: &mut Vec<String>) {
        factor(&twj.relation, out);
        for j in &twj.joins {
            factor(&j.relation, out);
        }
    }
    fn set_expr(body: &sast::SetExpr, out: &mut Vec<String>) {
        match body {
            sast::SetExpr::Select(select) => {
                for twj in &select.from {
                    with_joins(twj, out);
                }
            }
            sast::SetExpr::Query(q) => query(q, out),
            sast::SetExpr::SetOperation { left, right, .. } => {
                set_expr(left, out);
                set_expr(right, out);
            }
            _ => {}
        }
    }
    fn query(q: &sast::Query, out: &mut Vec<String>) {
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                query(&cte.query, out);
            }
        }
        set_expr(&q.body, out);
    }
    let mut out = Vec::new();
    query(q, &mut out);
    out
}

/// Parse a table-function body: exactly one `SELECT` query.
/// DML bodies are refused with a clear error.
pub fn parse_query_body(body: &str) -> Result<sast::Query> {
    // See `parse_expr_text`: refuse over-deep bodies from the
    // raw text, before any recursive AST walk.
    super::pg_compat::validate_sql_text_shape(body)?;
    let stmts =
        Parser::parse_sql(&GenericDialect {}, body).map_err(|e| Error::Parse(e.to_string()))?;
    match stmts.as_slice() {
        [sast::Statement::Query(q)] => {
            // Iterative depth validation before the recursive
            // substituter/planner walks (see extract_single_projection).
            super::pg_compat::validate_query_depth(q)?;
            Ok((**q).clone())
        }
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
    /// Per-parameter substitution counts (review F2: a volatile
    /// table-function argument bound to a parameter substituted
    /// more than once would be evaluated that many times).
    pub refs: Vec<usize>,
}

impl ParamSubstituter {
    pub fn new(names: Vec<Option<String>>, args: Vec<sast::Expr>, by_name: bool) -> Self {
        debug_assert_eq!(names.len(), args.len());
        let refs = vec![0usize; args.len()];
        ParamSubstituter {
            names,
            args,
            by_name,
            bad_placeholder: None,
            replacements: 0,
            refs,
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
        if !self.by_name {
            return None;
        }
        // Review N7: quoted identifiers match the stored parameter
        // name verbatim (norm_ident keeps quoted spelling, folds
        // unquoted to lowercase); unquoted fold as before.
        let wanted = if ident.quote_style.is_some() {
            ident.value.clone()
        } else {
            ident.value.to_ascii_lowercase()
        };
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
                    self.refs[idx] += 1;
                }
                return;
            }
            sast::Expr::Value(v) => {
                if let sast::Value::Placeholder(text) = &v.value {
                    if let Some(idx) = self.placeholder_index(text) {
                        *e = self.args[idx].clone();
                        self.replacements += 1;
                        self.refs[idx] += 1;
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
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                check_planned_inner(a, allow_columns, count)?;
            }
            check_planned_inner(body, allow_columns, count)
        }
        Expr::ScalarSubquery { .. }
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. } => Err(Error::Unsupported(
            "subqueries are not allowed in a scalar user-defined function body".to_string(),
        )),
    }
}

/// Child expressions of a planned expression (for read-only
/// walks: volatility detection, parameter-reference counting).
fn planned_children<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Literal(_) | Expr::Default | Expr::Column { .. } => {}
        Expr::Unary { expr, .. } => out.push(expr),
        Expr::Binary { left, right, .. } => {
            out.push(left);
            out.push(right);
        }
        Expr::IsNull { expr, .. } => out.push(expr),
        Expr::InList { expr, list, .. } => {
            out.push(expr);
            out.extend(list.iter());
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            out.push(expr);
            out.push(low);
            out.push(high);
        }
        Expr::Like { expr, pattern, .. } => {
            out.push(expr);
            out.push(pattern);
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                out.push(op);
            }
            for (cond, res) in whens {
                out.push(cond);
                out.push(res);
            }
            if let Some(els) = else_result {
                out.push(els);
            }
        }
        Expr::Cast { expr, .. } => out.push(expr),
        Expr::Function { args, .. } => out.extend(args.iter()),
        Expr::Extract { expr, .. } => out.push(expr),
        Expr::Aggregate { .. } | Expr::Window { .. } => {}
        Expr::IsDistinctFrom { left, right, .. } => {
            out.push(left);
            out.push(right);
        }
        Expr::StrictNull { args, body, .. } => {
            out.extend(args.iter());
            out.push(body);
        }
        Expr::ScalarSubquery { .. } | Expr::Exists { .. } | Expr::InSubquery { .. } => {}
        Expr::AnyAllSubquery { expr, .. } => out.push(expr),
    }
}

/// Whether a planned expression is volatile *for duplication
/// purposes* (review F2): it contains a call whose result differs
/// per evaluation (`random()`, `gen_random_uuid()`, ...), so
/// evaluating it once per parameter *reference* (inlining clones
/// the argument) would change semantics vs PostgreSQL's once-per
/// -call evaluation. `now()`/`statement_timestamp` are
/// statement-constant in this engine and `nextval` is
/// pre-resolved to a literal before planning, so they are safe to
/// duplicate; `currval`/`txid_current` are likewise stable within
/// a statement/transaction. Everything else `is_volatile_function`
/// (plan.rs) flags counts here.
pub fn expr_is_volatile_for_duplication(expr: &Expr) -> bool {
    let mut stack = vec![expr];
    let mut children = Vec::new();
    while let Some(e) = stack.pop() {
        if let Expr::Function { name, .. } = e {
            let lower = name.to_ascii_lowercase();
            if (super::plan::is_volatile_function(&lower) || lower == "gen_random_guid")
                && !matches!(
                    lower.as_str(),
                    "now"
                        | "statement_timestamp"
                        | "txid_current"
                        | "pg_current_xact_id"
                        | "currval"
                        | "lastval"
                )
            {
                return true;
            }
        }
        children.clear();
        planned_children(e, &mut children);
        stack.append(&mut children);
    }
    false
}

/// Per-parameter reference counts in a planned scalar body:
/// `refs[i]` = number of times parameter column `i` occurs.
/// Inlining clones the argument at every occurrence, so a
/// volatile argument may only be bound to a parameter with
/// `refs[i] + (strict guard ? 1 : 0) <= 1` (review F2).
pub fn count_param_refs(expr: &Expr, nparams: usize) -> Vec<usize> {
    let mut refs = vec![0usize; nparams];
    let mut stack = vec![expr];
    let mut children = Vec::new();
    while let Some(e) = stack.pop() {
        if let Expr::Column { idx, .. } = e {
            if *idx < nparams {
                refs[*idx] += 1;
            }
        }
        children.clear();
        planned_children(e, &mut children);
        stack.append(&mut children);
    }
    refs
}

/// Number of nodes in a planned expression tree (iterative,
/// saturating at `MAX_UDF_EXPANSION_NODES + 1`). Aggregate/window
/// registry references and scalar subqueries count as one node
/// (their payloads are not expression subtrees).
pub fn count_planned_nodes(expr: &Expr) -> usize {
    let mut count = 0usize;
    let mut stack = vec![expr];
    let mut children = Vec::new();
    while let Some(e) = stack.pop() {
        count += 1;
        if count > MAX_UDF_EXPANSION_NODES {
            return count;
        }
        children.clear();
        planned_children(e, &mut children);
        stack.append(&mut children);
    }
    count
}

/// Check one bound argument for the F2 duplication hazard and
/// return a clear refusal if evaluating it more than once would
/// change semantics. `evals` is the total number of times the
/// argument expression will be evaluated after inlining
/// (body references + STRICT guard).
pub fn check_volatile_argument(
    func_name: &str,
    param_index: usize,
    arg: &Expr,
    evals: usize,
) -> Result<()> {
    if evals > 1 && expr_is_volatile_for_duplication(arg) {
        return Err(Error::TypeError(format!(
            "function {func_name}: volatile argument for parameter ${} would be evaluated \
             {evals} times after inlining (PostgreSQL evaluates each argument once per call); \
             bind it to a single-use parameter, materialise it in a CTE/subquery, or pass a \
             non-volatile expression",
            param_index + 1
        )));
    }
    Ok(())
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
        Expr::StrictNull {
            args: sargs,
            body,
            ty,
        } => {
            let mut out_args = Vec::with_capacity(sargs.len());
            for a in sargs {
                out_args.push(substitute_inner(a, args, count)?);
            }
            Expr::StrictNull {
                args: out_args,
                body: Box::new(substitute_inner(*body, args, count)?),
                ty,
            }
        }
        Expr::ScalarSubquery { .. }
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. } => {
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
                        crate::log_line!(
                            "warning: skipping invalid function definition {}: {e}",
                            path.display()
                        );
                    }
                },
                Err(e) => {
                    crate::log_line!(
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
        let wanted: Vec<String> = arg_types.iter().map(|t| identity_type_name(*t)).collect();
        self.user_functions_named(name).into_iter().find(|f| {
            f.arg_types()
                .iter()
                .map(|t| identity_type_name(*t))
                .collect::<Vec<_>>()
                == wanted
        })
    }

    fn function_file_name(func: &UserFunction) -> String {
        // Injective byte escaping (the pre-fix `-`/`_` substitution
        // collided e.g. `a.b` with `a_b`): [A-Za-z0-9-] pass
        // through, `_` becomes `__`, every other byte becomes
        // `_XX` (two lowercase hex digits). Decoding is then
        // unambiguous, so distinct (name, signature) identities
        // never share a file name. If the escaped identity would
        // exceed filesystem limits (many-parameter signatures),
        // truncate the escaped form and append a 64-bit FNV-1a
        // hash of the full identity (same algorithm on every
        // node, so leader/follower file names agree).
        fn escape(s: &str) -> String {
            let mut out = String::with_capacity(s.len());
            for &b in s.as_bytes() {
                match b {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' => out.push(b as char),
                    b'_' => out.push_str("__"),
                    _ => {
                        out.push('_');
                        out.push_str(&format!("{b:02x}"));
                    }
                }
            }
            out
        }
        let identity = format!("{}\u{0}{}", func.name, func.signature_types());
        let escaped = format!(
            "{}__{}",
            escape(&func.name),
            escape(&func.signature_types())
        );
        let base = if escaped.len() > 120 {
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for &b in identity.as_bytes() {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            // Escaped output is pure ASCII, so byte-truncation is
            // also char-boundary-safe.
            format!("{}__h{:016x}", &escaped[..120], h)
        } else {
            escaped
        };
        format!("{base}.sql")
    }

    /// Pre-fix file name for `func` (lossy `-`/`_` substitution).
    /// Used only to clean up orphaned files written by older
    /// binaries when a function is dropped/replaced after an
    /// upgrade; never used for new writes.
    fn legacy_function_file_name(func: &UserFunction) -> String {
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
            crate::partition::create_dir_all_synced(&dir)?;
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
            // Remove any pre-fix (lossy-slug) file for the same
            // overload so a later reload cannot resurrect a stale
            // definition next to the canonical one.
            let legacy = dir.join(Self::legacy_function_file_name(func));
            if legacy != path {
                let _ = std::fs::remove_file(&legacy);
            }
            crate::partition::sync_dir(&dir)?;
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
        let wanted: Vec<String> = arg_types.iter().map(|t| identity_type_name(*t)).collect();
        let mut removed: Option<UserFunction> = None;
        {
            let mut functions = self.functions.write().unwrap_or_else(|p| p.into_inner());
            if let Some(slot) = functions.get_mut(name) {
                slot.retain(|f| {
                    let hit = f
                        .arg_types()
                        .iter()
                        .map(|t| identity_type_name(*t))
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
                    // Pre-fix file name for the same overload (see
                    // `legacy_function_file_name`): without this, an
                    // upgraded node's DROP would leave the old file
                    // behind and the function would resurrect on
                    // the next open.
                    let legacy = dir.join(Self::legacy_function_file_name(&f));
                    if legacy != path {
                        let _ = std::fs::remove_file(&legacy);
                        let mut ltmp = legacy.as_os_str().to_owned();
                        ltmp.push(".tmp");
                        let _ = std::fs::remove_file(std::path::PathBuf::from(ltmp));
                    }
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

    /// First object that depends on `target`: a view whose
    /// defining query contains a call that resolves to `target`,
    /// or another function body containing such a call (review
    /// F8 — AST-based, signature-aware; the previous plain-text
    /// scan was bypassable via quoted calls, false-positive on
    /// string literals, and ignored overloads). Functions also
    /// being dropped in the same statement are excluded, so a
    /// mutually-recursive pair created via OR REPLACE can be
    /// dropped together (self-recursion is likewise excluded —
    /// the depth guard handles it).
    pub(crate) fn function_dependent(
        &self,
        target: &UserFunction,
        also_dropping: &[UserFunction],
    ) -> Option<String> {
        let dropping: Vec<String> = also_dropping.iter().map(|f| f.signature()).collect();
        let views = self.views.read().unwrap_or_else(|p| p.into_inner()).clone();
        for (view_name, sql) in &views {
            let mut coll = DepCollector {
                engine: self,
                param_tys: Vec::new(),
                calls: Vec::new(),
            };
            if let Ok(stmts) = Parser::parse_sql(&GenericDialect {}, sql) {
                for stmt in &stmts {
                    if let sast::Statement::Query(q) = stmt {
                        coll.query(q, &DepScope::new());
                    }
                }
            }
            if coll.calls.iter().any(|c| c.matches(target)) {
                return Some(format!("view {view_name:?}"));
            }
        }
        for func in self.all_user_functions() {
            if func.signature() == target.signature() || dropping.contains(&func.signature()) {
                continue;
            }
            let mut coll = DepCollector {
                engine: self,
                param_tys: func.params.iter().map(|p| (p.name.clone(), p.ty)).collect(),
                calls: Vec::new(),
            };
            if func.is_scalar() {
                if let Ok(ast) = parse_scalar_body(&func.body_sql) {
                    coll.expr(&ast, &DepScope::new());
                }
            } else if let Ok(q) = parse_query_body(&func.body_sql) {
                coll.query(&q, &DepScope::new());
            }
            if coll.calls.iter().any(|c| c.matches(target)) {
                return Some(format!("function {}", func.signature()));
            }
        }
        None
    }
}

/// One function-call site found by [`DepCollector`]: the
/// normalized qualifier/name plus, per argument, the parameter
/// name (for named notation) and the statically classified
/// argument type when known (`None` = unknown, assumed to match).
struct CallSite {
    qualifier: Vec<String>,
    name: String,
    args: Vec<(Option<String>, Option<SqlType>, bool)>,
}

impl CallSite {
    /// Whether this call could resolve to `target` under the
    /// same binding + implicit-cast rules as call planning
    /// (review F7/F8): schema qualifier must be absent/`public`,
    /// named arguments must name target parameters, supplied
    /// arity must fill every non-default parameter, and every
    /// statically-known argument type must be matchable.
    fn matches(&self, target: &UserFunction) -> bool {
        if self.name != target.name {
            return false;
        }
        if !self.qualifier.is_empty() && !self.qualifier.iter().map(|s| s.as_str()).eq(["public"]) {
            return false;
        }
        let mut filled: Vec<Option<(Option<SqlType>, bool)>> = vec![None; target.params.len()];
        let mut positional = 0usize;
        for (aname, aty, is_lit) in &self.args {
            let slot = match aname {
                Some(n) => match target
                    .params
                    .iter()
                    .position(|p| p.name.as_deref() == Some(n.as_str()))
                {
                    Some(s) => s,
                    None => return false,
                },
                None => {
                    let s = positional;
                    positional += 1;
                    s
                }
            };
            if slot >= filled.len() || filled[slot].is_some() {
                return false;
            }
            filled[slot] = Some((*aty, *is_lit));
        }
        for (i, p) in target.params.iter().enumerate() {
            match &filled[i] {
                None => {
                    if p.default_sql.is_none() {
                        return false;
                    }
                }
                Some((Some(aty), is_lit)) => {
                    if match_score(*aty, p.ty, *is_lit).is_none() {
                        return false;
                    }
                }
                Some((None, _)) => {}
            }
        }
        true
    }
}

/// Read-only AST walker collecting function-call sites from a
/// view definition or function body (review F8), tracking the
/// FROM scope (base-table columns) and the enclosing function's
/// parameter types so argument types can be classified for
/// signature-aware matching. Mirrors the `ParamSubstituter`
/// walk shapes; exotic expression forms not listed contribute
/// no call sites (a dependent missed there fails soft at call
/// time with an undefined-function error, never silently).
struct DepCollector<'e> {
    engine: &'e crate::Engine,
    param_tys: Vec<(Option<String>, SqlType)>,
    calls: Vec<CallSite>,
}

/// `(qualifier key, [(column name, type)])` per FROM source.
type DepScope = Vec<(String, Vec<(String, SqlType)>)>;

fn dep_ident_parts(name: &sast::ObjectName) -> Option<Vec<String>> {
    let mut out = Vec::with_capacity(name.0.len());
    for part in &name.0 {
        out.push(super::plan::norm_ident(part.as_ident()?));
    }
    Some(out)
}

impl<'e> DepCollector<'e> {
    fn classify(&self, e: &sast::Expr, scope: &DepScope) -> (Option<SqlType>, bool) {
        match e {
            sast::Expr::Value(v) => match &v.value {
                sast::Value::Number(text, _) => {
                    let t = text.trim();
                    let ty = if t.contains('.') || t.contains('e') || t.contains('E') {
                        SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
                    } else {
                        SqlType::Long
                    };
                    (Some(ty), false)
                }
                sast::Value::SingleQuotedString(_) | sast::Value::DoubleQuotedString(_) => {
                    (Some(SqlType::Text), true)
                }
                sast::Value::Boolean(_) => (Some(SqlType::Bool), false),
                sast::Value::Null => (Some(SqlType::Null), false),
                sast::Value::Placeholder(text) => {
                    let ty = text
                        .trim()
                        .strip_prefix('$')
                        .and_then(|n| n.parse::<usize>().ok())
                        .and_then(|n| {
                            if n >= 1 {
                                self.param_tys.get(n - 1)
                            } else {
                                None
                            }
                        })
                        .map(|(_, t)| *t);
                    (ty, false)
                }
                _ => (None, false),
            },
            sast::Expr::Cast { data_type, .. } => {
                (super::plan::sql_type_from_data_type(data_type).ok(), false)
            }
            sast::Expr::Nested(inner) => self.classify(inner, scope),
            sast::Expr::UnaryOp { expr, .. } => self.classify(expr, scope),
            sast::Expr::Identifier(ident) => {
                if ident.quote_style.is_none() {
                    let wanted = ident.value.to_ascii_lowercase();
                    if let Some((_, t)) = self
                        .param_tys
                        .iter()
                        .find(|(n, _)| n.as_deref() == Some(wanted.as_str()))
                    {
                        return (Some(*t), false);
                    }
                }
                (
                    self.scope_lookup(scope, None, &ident.value, ident.quote_style.is_some()),
                    false,
                )
            }
            sast::Expr::CompoundIdentifier(parts) => {
                let (ty, _) = if parts.len() >= 2 {
                    let col = &parts[parts.len() - 1];
                    let qual = &parts[parts.len() - 2];
                    (
                        self.scope_lookup(scope, Some(qual), &col.value, col.quote_style.is_some()),
                        false,
                    )
                } else {
                    (None, false)
                };
                (ty, false)
            }
            _ => (None, false),
        }
    }

    fn scope_lookup(
        &self,
        scope: &DepScope,
        qualifier: Option<&sast::Ident>,
        column: &str,
        quoted: bool,
    ) -> Option<SqlType> {
        let col_matches = |stored: &str| {
            if quoted {
                stored == column
            } else {
                stored.eq_ignore_ascii_case(column)
            }
        };
        match qualifier {
            Some(q) => {
                let qname = super::plan::norm_ident(q);
                for (key, cols) in scope {
                    if *key == qname {
                        for (cname, ty) in cols {
                            if col_matches(cname) {
                                return Some(*ty);
                            }
                        }
                    }
                }
                None
            }
            None => {
                for (_, cols) in scope {
                    for (cname, ty) in cols {
                        if col_matches(cname) {
                            return Some(*ty);
                        }
                    }
                }
                None
            }
        }
    }

    fn record(&mut self, name: &sast::ObjectName, args: &[sast::FunctionArg], scope: &DepScope) {
        let Some(parts) = dep_ident_parts(name) else {
            return;
        };
        let Some((last, qual)) = parts.split_last() else {
            return;
        };
        let classified: Vec<(Option<String>, Option<SqlType>, bool)> = args
            .iter()
            .map(|a| match a {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    let (t, lit) = self.classify(e, scope);
                    (None, t, lit)
                }
                sast::FunctionArg::Named {
                    name,
                    arg: sast::FunctionArgExpr::Expr(e),
                    ..
                } => {
                    let (t, lit) = self.classify(e, scope);
                    (Some(super::plan::norm_ident(name)), t, lit)
                }
                _ => (None, None, false),
            })
            .collect();
        self.calls.push(CallSite {
            qualifier: qual.to_vec(),
            name: last.clone(),
            args: classified,
        });
    }

    fn function_arg(&mut self, arg: &sast::FunctionArg, scope: &DepScope) {
        match arg {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))
            | sast::FunctionArg::Named {
                arg: sast::FunctionArgExpr::Expr(e),
                ..
            } => self.expr(e, scope),
            _ => {}
        }
    }

    fn query(&mut self, q: &sast::Query, outer: &DepScope) {
        let mut scope: DepScope = outer.clone();
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                self.query(&cte.query, outer);
            }
        }
        self.set_expr(&q.body, &mut scope);
        if let Some(order_by) = &q.order_by {
            if let sast::OrderByKind::Expressions(exprs) = &order_by.kind {
                for ob in exprs {
                    self.expr(&ob.expr, &scope);
                }
            }
        }
        if let Some(limit) = &q.limit_clause {
            match limit {
                sast::LimitClause::LimitOffset { limit, offset, .. } => {
                    if let Some(l) = limit {
                        self.expr(l, &scope);
                    }
                    if let Some(o) = offset {
                        self.expr(&o.value, &scope);
                    }
                }
                sast::LimitClause::OffsetCommaLimit { offset, limit } => {
                    self.expr(offset, &scope);
                    self.expr(limit, &scope);
                }
            }
        }
        if let Some(fetch) = &q.fetch {
            if let Some(quantity) = &fetch.quantity {
                self.expr(quantity, &scope);
            }
        }
    }

    fn set_expr(&mut self, body: &sast::SetExpr, scope: &mut DepScope) {
        match body {
            sast::SetExpr::Select(select) => self.select(select, scope),
            sast::SetExpr::Query(q) => self.query(q, scope),
            sast::SetExpr::SetOperation { left, right, .. } => {
                self.set_expr(left, scope);
                self.set_expr(right, scope);
            }
            sast::SetExpr::Values(values) => {
                for row in &values.rows {
                    for e in row.iter() {
                        self.expr(e, scope);
                    }
                }
            }
            _ => {}
        }
    }

    fn select(&mut self, select: &sast::Select, scope: &mut DepScope) {
        // FROM first (calls recorded against the outer scope),
        // building this query's scope for the remaining clauses.
        let base_len = scope.len();
        for twj in &select.from {
            self.table_with_joins(twj, scope);
        }
        for item in &select.projection {
            match item {
                sast::SelectItem::UnnamedExpr(e) => self.expr(e, scope),
                sast::SelectItem::ExprWithAlias { expr, .. } => self.expr(expr, scope),
                sast::SelectItem::ExprWithAliases { expr, .. } => self.expr(expr, scope),
                _ => {}
            }
        }
        if let Some(sast::Distinct::On(exprs)) = &select.distinct {
            for e in exprs {
                self.expr(e, scope);
            }
        }
        for lv in &select.lateral_views {
            self.expr(&lv.lateral_view, scope);
        }
        if let Some(p) = &select.prewhere {
            self.expr(p, scope);
        }
        if let Some(s) = &select.selection {
            self.expr(s, scope);
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &select.group_by {
            for e in exprs {
                self.expr(e, scope);
            }
        }
        for e in &select.cluster_by {
            self.expr(e, scope);
        }
        for e in &select.distribute_by {
            self.expr(e, scope);
        }
        for ob in &select.sort_by {
            self.expr(&ob.expr, scope);
        }
        if let Some(h) = &select.having {
            self.expr(h, scope);
        }
        for def in &select.named_window {
            if let sast::NamedWindowExpr::WindowSpec(spec) = &def.1 {
                self.window_spec(spec, scope);
            }
        }
        if let Some(qualify) = &select.qualify {
            self.expr(qualify, scope);
        }
        scope.truncate(base_len);
    }

    fn join_constraint(&mut self, c: &sast::JoinConstraint, scope: &DepScope) {
        if let sast::JoinConstraint::On(e) = c {
            self.expr(e, scope);
        }
    }

    fn table_with_joins(&mut self, twj: &sast::TableWithJoins, scope: &mut DepScope) {
        self.table_factor(&twj.relation, scope);
        for join in &twj.joins {
            self.table_factor(&join.relation, scope);
            // Review N1: every join constraint expression counts
            // (ON … in all join kinds, ASOF match condition).
            match &join.join_operator {
                sast::JoinOperator::AsOf {
                    match_condition,
                    constraint,
                } => {
                    self.expr(match_condition, scope);
                    self.join_constraint(constraint, scope);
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
                    self.join_constraint(c, scope);
                }
                _ => {}
            }
        }
    }

    fn table_factor(&mut self, f: &sast::TableFactor, scope: &mut DepScope) {
        match f {
            sast::TableFactor::Table {
                name, args, alias, ..
            } => {
                if let Some(args) = args {
                    self.record(name, &args.args, scope);
                    for a in &args.args {
                        self.function_arg(a, scope);
                    }
                }
                // Scope entry from the base table (if resolvable).
                let key = match alias {
                    Some(a) => super::plan::norm_ident(&a.name),
                    None => super::plan::object_name_last(name).unwrap_or_default(),
                };
                let cols = match super::plan::object_name_last(name) {
                    Ok(tname) => match self.engine.lookup_table(&tname) {
                        Ok(h) => h
                            .schema()
                            .iter()
                            .map(|c| (c.name.clone(), SqlType::from_column_def(c)))
                            .collect(),
                        Err(_) => Vec::new(),
                    },
                    Err(_) => Vec::new(),
                };
                scope.push((key, cols));
            }
            sast::TableFactor::Derived { subquery, .. } => self.query(subquery, scope),
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.table_with_joins(table_with_joins, scope),
            sast::TableFactor::Function { name, args, .. } => {
                self.record(name, args, scope);
                for a in args {
                    self.function_arg(a, scope);
                }
            }
            sast::TableFactor::TableFunction { expr, .. } => self.expr(expr, scope),
            sast::TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    self.expr(e, scope);
                }
            }
            _ => {}
        }
    }

    fn window_spec(&mut self, spec: &sast::WindowSpec, scope: &DepScope) {
        for e in &spec.partition_by {
            self.expr(e, scope);
        }
        for ob in &spec.order_by {
            self.expr(&ob.expr, scope);
        }
        if let Some(frame) = &spec.window_frame {
            for bound in [Some(&frame.start_bound), frame.end_bound.as_ref()] {
                match bound {
                    Some(sast::WindowFrameBound::Preceding(Some(e)))
                    | Some(sast::WindowFrameBound::Following(Some(e))) => {
                        self.expr(e, scope);
                    }
                    _ => {}
                }
            }
        }
    }

    fn function_arguments(
        &mut self,
        args: &sast::FunctionArguments,
        name: &sast::ObjectName,
        scope: &DepScope,
    ) {
        match args {
            sast::FunctionArguments::List(list) => {
                self.record(name, &list.args, scope);
                for arg in &list.args {
                    self.function_arg(arg, scope);
                }
                // Review N1: aggregate argument clauses
                // (`array_agg(x ORDER BY depf(x))`, `... FILTER`
                // handled by the caller, `WITHIN GROUP`, overflow
                // filler, HAVING MAX/MIN bounds) are expression
                // positions too.
                for clause in &list.clauses {
                    use sast::FunctionArgumentClause as C;
                    match clause {
                        C::Where(e) | C::Limit(e) => self.expr(e, scope),
                        C::OrderBy(obs) => {
                            for ob in obs {
                                self.expr(&ob.expr, scope);
                            }
                        }
                        C::OnOverflow(sast::ListAggOnOverflow::Truncate {
                            filler: Some(e),
                            ..
                        }) => self.expr(e, scope),
                        C::Having(bound) => self.expr(&bound.1, scope),
                        _ => {}
                    }
                }
            }
            sast::FunctionArguments::Subquery(q) => self.query(q, scope),
            sast::FunctionArguments::None => {
                self.record(name, &[], scope);
            }
        }
    }

    fn expr(&mut self, e: &sast::Expr, scope: &DepScope) {
        match e {
            sast::Expr::Nested(inner) => self.expr(inner, scope),
            sast::Expr::UnaryOp { expr, .. } => self.expr(expr, scope),
            sast::Expr::BinaryOp { left, right, .. } => {
                self.expr(left, scope);
                self.expr(right, scope);
            }
            sast::Expr::IsNull(inner)
            | sast::Expr::IsNotNull(inner)
            | sast::Expr::IsTrue(inner)
            | sast::Expr::IsNotTrue(inner)
            | sast::Expr::IsFalse(inner)
            | sast::Expr::IsNotFalse(inner)
            | sast::Expr::IsUnknown(inner)
            | sast::Expr::IsNotUnknown(inner) => self.expr(inner, scope),
            sast::Expr::IsDistinctFrom(left, right)
            | sast::Expr::IsNotDistinctFrom(left, right) => {
                self.expr(left, scope);
                self.expr(right, scope);
            }
            sast::Expr::Between {
                expr, low, high, ..
            } => {
                self.expr(expr, scope);
                self.expr(low, scope);
                self.expr(high, scope);
            }
            sast::Expr::In { expr, target, .. } => {
                self.expr(expr, scope);
                match target {
                    sast::InTarget::List(elems) => {
                        for el in elems {
                            self.expr(el, scope);
                        }
                    }
                    sast::InTarget::Subquery(q) => self.query(q, scope),
                    _ => {}
                }
            }
            sast::Expr::Like { expr, pattern, .. }
            | sast::Expr::ILike { expr, pattern, .. }
            | sast::Expr::SimilarTo { expr, pattern, .. } => {
                self.expr(expr, scope);
                self.expr(pattern, scope);
            }
            sast::Expr::AnyOp { left, right, .. } => {
                self.expr(left, scope);
                self.expr(right, scope);
            }
            sast::Expr::AllOp { left, right, .. } => {
                self.expr(left, scope);
                self.expr(right, scope);
            }
            sast::Expr::AtTimeZone {
                timestamp,
                time_zone,
            } => {
                self.expr(timestamp, scope);
                self.expr(time_zone, scope);
            }
            sast::Expr::Collate { expr, .. } => self.expr(expr, scope),
            sast::Expr::Cast { expr, .. } => self.expr(expr, scope),
            sast::Expr::Extract { expr, .. } => self.expr(expr, scope),
            sast::Expr::Ceil { expr, .. } | sast::Expr::Floor { expr, .. } => {
                self.expr(expr, scope)
            }
            sast::Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    self.expr(op, scope);
                }
                for when in conditions {
                    self.expr(&when.condition, scope);
                    self.expr(&when.result, scope);
                }
                if let Some(els) = else_result {
                    self.expr(els, scope);
                }
            }
            sast::Expr::Function(f) => {
                self.function_arguments(&f.args, &f.name, scope);
                for within in &f.within_group {
                    self.expr(&within.expr, scope);
                }
                if let Some(filter) = &f.filter {
                    self.expr(filter, scope);
                }
                if let Some(sast::WindowType::WindowSpec(spec)) = &f.over {
                    self.window_spec(spec, scope);
                }
            }
            sast::Expr::Subquery(q) => self.query(q, scope),
            sast::Expr::Exists { subquery, .. } => self.query(subquery, scope),
            sast::Expr::Array(elems) => {
                for el in &elems.elem {
                    self.expr(el, scope);
                }
            }
            sast::Expr::Tuple(elems) => {
                for el in elems {
                    self.expr(el, scope);
                }
            }
            sast::Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                self.expr(expr, scope);
                if let Some(from) = substring_from {
                    self.expr(from, scope);
                }
                if let Some(for_e) = substring_for {
                    self.expr(for_e, scope);
                }
            }
            sast::Expr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                self.expr(expr, scope);
                if let Some(what) = trim_what {
                    self.expr(what, scope);
                }
                if let Some(chars) = trim_characters {
                    for c in chars {
                        self.expr(c, scope);
                    }
                }
            }
            sast::Expr::Position { expr, r#in } => {
                self.expr(expr, scope);
                self.expr(r#in, scope);
            }
            sast::Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                self.expr(expr, scope);
                self.expr(overlay_what, scope);
                self.expr(overlay_from, scope);
                if let Some(for_e) = overlay_for {
                    self.expr(for_e, scope);
                }
            }
            // Review N1: any expression form not enumerated above
            // still contributes its child expressions (JSON access,
            // operators, …), so no call site can hide in an
            // unhandled AST shape.
            other => {
                for child in super::pg_compat::expr_children_read(other) {
                    self.expr(child, scope);
                }
            }
        }
    }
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
    let functions = engine.all_user_functions();
    // Collision-free function OIDs in their own [900k, 1M) class
    // range (the previous positional counter from 600_001 sat
    // inside the secondary-index range and shifted whenever a
    // function was added). Identity is the signature, so the
    // assignment is creation-order independent like every other
    // probed class in `pg_compat`.
    let function_oids: std::collections::HashMap<String, i64> = super::pg_compat::assign_class_oids(
        functions
            .iter()
            .map(|f| {
                let signature = f.signature();
                let primary =
                    super::pg_compat::synthetic_oid(900_000, std::slice::from_ref(&signature));
                (signature, primary)
            })
            .collect(),
        900_000,
        1_000_000,
        super::pg_compat::OID_OVERFLOW_FUNCTIONS.0,
        super::pg_compat::OID_OVERFLOW_FUNCTIONS.1,
    );
    functions
        .into_iter()
        .map(|f| {
            let func_oid = function_oids
                .get(&f.signature())
                .copied()
                .unwrap_or_else(|| super::pg_compat::synthetic_oid(900_000, &[f.signature()]));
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
                Value::Long(func_oid),                          // oid
                Value::Text(f.name.clone()),                    // proname
                Value::Long(NS_PUBLIC),                         // pronamespace
                Value::Long(10),                                // proowner
                Value::Long(13),                                // prolang (sql)
                Value::Float(100.0),                            // procost
                Value::Float(if retset { 100.0 } else { 0.0 }), // prorows
                Value::Text("u".to_string()),                   // proparallel
                Value::Long(nargs as i64), // pronargs (review F15: all parameters)
                Value::Text(space_oids(&f.params[..typed])), // pronargtypes
                Value::Text(space_oids(&f.params)), // proargtypes
                allargtypes,               // proallargtypes
                argmodes,                  // proargmodes
                argnames,                  // proargnames
                argdefaults,               // proargdefaults
                protrftypes,               // protrftypes
                prorettype,                // prorettype
                Value::Null,               // prosupport
                Value::Text("f".to_string()), // prokind
                Value::Bool(false),        // prosecdef
                Value::Bool(false),        // proleakproof
                Value::Bool(f.strict),     // proisstrict
                Value::Bool(retset),       // proretset
                Value::Text("v".to_string()), // provolatile
                Value::Text(f.body_sql.clone()), // prosrc
                Value::Null,               // probin
                Value::Null,               // proconfig
                Value::Null,               // proacl
            ]
            .into_iter()
            .map(|v| match v {
                // Catalog text columns are dictionary symbols,
                // which reject line breaks; a body (or default)
                // containing `\n` (e.g. a leading `--` comment,
                // review F13) would otherwise fail the whole
                // pg_proc scan. Flatten line breaks in the
                // *display* row only — the persisted definition
                // keeps the exact body text.
                Value::Text(s) if s.contains(['\n', '\r']) => {
                    Value::Text(s.replace(['\n', '\r'], " "))
                }
                other => other,
            })
            .collect()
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
    fn match_score_implicit_only() {
        // F7: exact / NULL / widening / text-literal tiers.
        assert_eq!(
            match_score(SqlType::Long, SqlType::Long, false),
            Some((0, 0, 0))
        );
        assert_eq!(
            match_score(SqlType::Null, SqlType::Text, false),
            Some((1, 0, 0))
        );
        // SMALLINT widens to int (dist 1) before bigint (dist 2).
        assert_eq!(
            match_score(SqlType::Short, SqlType::Int, false),
            Some((2, 1, 1))
        );
        assert_eq!(
            match_score(SqlType::Short, SqlType::Long, false),
            Some((2, 2, 1))
        );
        // Numeric literal prefers double (preferred type).
        let num = SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED);
        assert_eq!(match_score(num, SqlType::Float, false), Some((2, 1, 0)));
        assert_eq!(
            match_score(SqlType::Long, SqlType::Float, false),
            Some((2, 1, 0))
        );
        assert!(match_score(num, SqlType::Long, false).is_none());
        // No assignment-to-text hijack.
        assert!(match_score(SqlType::Long, SqlType::Text, false).is_none());
        assert!(match_score(SqlType::Bool, SqlType::Text, false).is_none());
        // Unknown-type text literal still resolves.
        assert_eq!(
            match_score(SqlType::Text, SqlType::Long, true),
            Some((3, 0, 0))
        );
        assert!(match_score(SqlType::Text, SqlType::Long, false).is_none());
    }
}
