//! Typed expressions and vectorised evaluation over column slices.
//!
//! The planner ([`super::plan`]) turns `sqlparser` AST nodes into the
//! typed [`Expr`] tree defined here (resolving columns to schema indexes,
//! checking types, registering aggregates). The executor then calls
//! [`eval_expr`] per 64Ki-row chunk: column references borrow the
//! partition's typed slices directly (`&[i64]`, `&[f64]`, `&[u32]`,...),
//! operators loop over those slices producing one owned vector per
//! intermediate result, and no per-row `Value` boxing or allocation
//! happens on the hot paths (symbol equality resolves its literal to a
//! dictionary index once per chunk and compares `u32` s). Scalar helpers
//! ([`ScalarRef`], [`apply_binary_scalar`], [`apply_function_scalar`])
//! are shared between vector evaluation and grouped-expression
//! evaluation ([`eval_group_expr`]).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::Range;

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::types::{
    checked_int, checked_short, ColumnSlice, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL,
    SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
};

use super::catalog::SymSnapshot;
use super::ext_agg::ExtAggFunc;
use super::scalar_extra::{apply_extra, extract_float_field, extract_int_field};
use super::tz::{self, PgInterval};
use super::value::{
    date_add_days, date_diff_days, date_trunc_ns, days_from_civil, decimal_to_i64_round,
    float_to_i64_round, float_to_i64_trunc, format_date_ns, format_real, format_time_ns,
    format_timestamp_ns, format_timestamptz_ns, parse_date_ns, parse_time_ns, parse_timestamp_ns,
    parse_timestamptz_ns, start_of_day_ns, ExtractPart, SqlType, Value, NS_PER_DAY,
};

/// Unary operators in the typed expression tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnaryOp {
    /// `-x`
    Minus,
    /// `+x`
    Plus,
    /// `NOT x`
    Not,
}

/// Binary operators in the typed expression tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    /// `a + b`
    Plus,
    /// `a - b`
    Minus,
    /// `a * b`
    Multiply,
    /// `a / b` (integer division by zero is an error; floats are IEEE)
    Divide,
    /// `a % b`
    Modulo,
    /// `a || b` (string concatenation; NULL propagates, unlike `concat()`)
    StringConcat,
    /// `a = b`
    Eq,
    /// `a <> b`
    NotEq,
    /// `a < b`
    Lt,
    /// `a <= b`
    LtEq,
    /// `a > b`
    Gt,
    /// `a >= b`
    GtEq,
    /// `a AND b` (three-valued logic)
    And,
    /// `a OR b` (three-valued logic)
    Or,
}

/// Aggregate functions recognised by the planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(private_interfaces)]
pub enum AggFunc {
    /// `count(*)` / `count(col)` / `count(DISTINCT col)`
    Count,
    /// `sum(col)` (numeric only; integer sums accumulate in `i128`)
    Sum,
    /// `min(col)`
    Min,
    /// `max(col)`
    Max,
    /// `avg(col)` (numeric only; carried as (sum, count) for merging)
    Avg,
    /// `first(col)`: value at the earliest (designated-timestamp,
    /// storage order) row of the group; storage order when the
    /// source has no designated timestamp (first non-NULL)
    First,
    /// `last(col)`: value at the latest (designated-timestamp,
    /// storage order) row of the group; storage order when the
    /// source has no designated timestamp (last non-NULL)
    Last,
    /// `stddev_samp(col)` / `stddev(col)` (sample, n-1 denominator)
    StddevSamp,
    /// `stddev_pop(col)` (population, n denominator)
    StddevPop,
    /// `var_samp(col)` / `variance(col)` (sample, n-1 denominator)
    VarSamp,
    /// `var_pop(col)` (population, n denominator)
    VarPop,
    /// `median(col)` (middle value; average of the two middles for even n)
    Median,
    /// `array_agg(col)` (PostgreSQL array literal text, generic path only)
    ArrayAgg,
    /// `string_agg(col, delim)` (literal delimiter only, generic path)
    StringAgg,
    /// `percentile_cont(fraction) WITHIN GROUP (ORDER BY col)`
    /// (continuous percentile, linear interpolation).
    PercentileCont,
    /// `percentile_disc(fraction) WITHIN GROUP (ORDER BY col)`
    /// (discrete percentile: an actual input value).
    PercentileDisc,
    /// `wavg(weight, value)` — weighted average (`sum(w*v)/sum(w)`).
    WAvg,
    /// `vwap(price, size)` — volume-weighted average price
    /// (`sum(price*size)/sum(size)`; the second operand is the weight).
    VWap,
    /// `weighted_sum(weight, value)` — weighted sum (`sum(w*v)`).
    WeightedSum,
    /// `covar_samp(x, y)` — sample covariance (denominator n-1).
    CovarSamp,
    /// `covar_pop(x, y)` — population covariance (denominator n).
    CovarPop,
    /// `corr(x, y)` — Pearson correlation coefficient.
    Corr,
    /// Extension aggregates implemented in `sql::ext_agg` (bool_and/or,
    /// max_by/min_by, mode, product, twap, regr_*, skewness/kurtosis,
    /// bit_and/or, count_if).
    Ext(ExtAggFunc),
}

impl AggFunc {
    /// Canonical function name.
    pub fn as_str(self) -> &'static str {
        match self {
            AggFunc::Count => "count",
            AggFunc::Sum => "sum",
            AggFunc::Min => "min",
            AggFunc::Max => "max",
            AggFunc::Avg => "avg",
            AggFunc::First => "first",
            AggFunc::Last => "last",
            AggFunc::StddevSamp => "stddev_samp",
            AggFunc::StddevPop => "stddev_pop",
            AggFunc::VarSamp => "var_samp",
            AggFunc::VarPop => "var_pop",
            AggFunc::Median => "median",
            AggFunc::ArrayAgg => "array_agg",
            AggFunc::StringAgg => "string_agg",
            AggFunc::PercentileCont => "percentile_cont",
            AggFunc::PercentileDisc => "percentile_disc",
            AggFunc::WAvg => "wavg",
            AggFunc::VWap => "vwap",
            AggFunc::WeightedSum => "weighted_sum",
            AggFunc::CovarSamp => "covar_samp",
            AggFunc::CovarPop => "covar_pop",
            AggFunc::Corr => "corr",
            AggFunc::Ext(ext) => ext.as_str(),
        }
    }

    /// Parse a (lowercased) function name as an aggregate.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "count" => Some(AggFunc::Count),
            "sum" => Some(AggFunc::Sum),
            "min" => Some(AggFunc::Min),
            "max" => Some(AggFunc::Max),
            "avg" => Some(AggFunc::Avg),
            "first" => Some(AggFunc::First),
            "last" => Some(AggFunc::Last),
            "stddev_samp" | "stddev" => Some(AggFunc::StddevSamp),
            "stddev_pop" => Some(AggFunc::StddevPop),
            "var_samp" | "variance" => Some(AggFunc::VarSamp),
            "var_pop" => Some(AggFunc::VarPop),
            "median" => Some(AggFunc::Median),
            "array_agg" => Some(AggFunc::ArrayAgg),
            "string_agg" => Some(AggFunc::StringAgg),
            "percentile_cont" => Some(AggFunc::PercentileCont),
            "percentile_disc" => Some(AggFunc::PercentileDisc),
            "wavg" => Some(AggFunc::WAvg),
            "vwap" => Some(AggFunc::VWap),
            "weighted_sum" | "wsum" => Some(AggFunc::WeightedSum),
            // PostgreSQL spellings first; kdb-style / terse aliases follow.
            "covar_samp" | "covariance" | "cov" => Some(AggFunc::CovarSamp),
            "covar_pop" => Some(AggFunc::CovarPop),
            "corr" | "cor" => Some(AggFunc::Corr),
            // Extension aliases: `weighted_avg` is argument-order
            // compatible with `wavg` (weight, value); `every` is the
            // SQL alias of `bool_and`, `prd` the kdb alias of `product`.
            "weighted_avg" => Some(AggFunc::WAvg),
            name => ExtAggFunc::from_name(name).map(AggFunc::Ext),
        }
    }

    /// Every name (canonical and alias spellings) that
    /// [`AggFunc::from_name`] resolves — the aggregate half of the
    /// builtin registry a user function may not shadow (review N3).
    #[allow(dead_code)] // registry API (review N3); used via plan.rs
    pub fn all_names() -> Vec<&'static str> {
        let mut out = vec![
            "count",
            "sum",
            "min",
            "max",
            "avg",
            "first",
            "last",
            "stddev_samp",
            "stddev",
            "stddev_pop",
            "var_samp",
            "variance",
            "var_pop",
            "median",
            "array_agg",
            "string_agg",
            "percentile_cont",
            "percentile_disc",
            "wavg",
            "vwap",
            "weighted_sum",
            "wsum",
            "covar_samp",
            "covariance",
            "cov",
            "covar_pop",
            "corr",
            "cor",
            "weighted_avg",
        ];
        out.extend(ExtAggFunc::all_names());
        out
    }

    /// Extension aggregate (implemented in `sql::ext_agg`).
    pub fn is_ext(self) -> bool {
        matches!(self, AggFunc::Ext(_))
    }

    /// Ordered-set aggregate (`percentile_*... WITHIN GROUP`): the
    /// primary argument is the `ORDER BY` value and `extra_args[0]`
    /// holds the fraction.
    pub fn is_ordered_set(self) -> bool {
        matches!(self, AggFunc::PercentileCont | AggFunc::PercentileDisc)
    }

    /// Two-argument weighted aggregate: `extra_args[0]` is the second
    /// operand (value / size).
    pub fn is_weighted(self) -> bool {
        matches!(self, AggFunc::WAvg | AggFunc::VWap | AggFunc::WeightedSum)
    }

    /// Two-operand covariance / correlation aggregates. Like the weighted
    /// aggregates, `arg` holds the first operand and `extra_args[0]` the
    /// second; they use the generic collecting kernel.
    pub fn is_moment(self) -> bool {
        matches!(self, AggFunc::CovarSamp | AggFunc::CovarPop | AggFunc::Corr)
    }

    /// Any aggregate implemented by the financial kernels (generic path).
    pub fn is_financial(self) -> bool {
        self.is_ordered_set() || self.is_weighted() || self.is_moment()
    }
}

/// A typed, planned expression. Column references are schema indexes;
/// aggregates are ids into the owning `SelectPlan`'s registry and carry
/// their result type inline so [`Expr::ty`] works without the registry.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// A constant literal.
    Literal(Value),
    /// The SQL `DEFAULT` keyword in an `INSERT... VALUES` cell. Resolved
    /// by the ingest builder from the target column's declared default
    /// (including serial `nextval`); never evaluated as a scalar.
    Default,
    /// A schema column (`idx` into the table schema).
    Column {
        /// Schema column index.
        idx: usize,
        /// Column name (for diagnostics / output naming).
        name: String,
        /// Column type.
        ty: SqlType,
    },
    /// Unary operation.
    Unary {
        /// Operator.
        op: UnaryOp,
        /// Operand.
        expr: Box<Expr>,
        /// Result type.
        ty: SqlType,
    },
    /// Binary operation.
    Binary {
        /// Operator.
        op: BinaryOp,
        /// Left operand.
        left: Box<Expr>,
        /// Right operand.
        right: Box<Expr>,
        /// Result type.
        ty: SqlType,
    },
    /// `expr IS [NOT] NULL`
    IsNull {
        /// Operand.
        expr: Box<Expr>,
        /// Whether `NOT` is present.
        negated: bool,
    },
    /// `expr [NOT] IN (list)`
    InList {
        /// Left-hand expression.
        expr: Box<Expr>,
        /// Candidate values.
        list: Vec<Expr>,
        /// Whether `NOT` is present.
        negated: bool,
    },
    /// `expr [NOT] BETWEEN low AND high`
    Between {
        /// Expression being compared.
        expr: Box<Expr>,
        /// Lower bound.
        low: Box<Expr>,
        /// Upper bound.
        high: Box<Expr>,
        /// Whether `NOT` is present.
        negated: bool,
    },
    /// `expr [NOT] LIKE pattern` (or `ILIKE`)
    Like {
        /// Expression being tested.
        expr: Box<Expr>,
        /// Pattern expression (`%` / `_` wildcards).
        pattern: Box<Expr>,
        /// Whether `NOT` is present.
        negated: bool,
        /// Case-insensitive (`ILIKE`).
        case_insensitive: bool,
    },
    /// `CASE [operand] WHEN... THEN... [ELSE...] END`
    Case {
        /// Optional simple-case operand.
        operand: Option<Box<Expr>>,
        /// (condition, result) pairs.
        whens: Vec<(Expr, Expr)>,
        /// Optional else result.
        else_result: Option<Box<Expr>>,
        /// Unified result type.
        ty: SqlType,
    },
    /// `CAST(expr AS target)`
    Cast {
        /// Operand.
        expr: Box<Expr>,
        /// Target type.
        target: SqlType,
    },
    /// A scalar function call (aggregates are [`Expr::Aggregate`]).
    Function {
        /// Lowercased function name.
        name: String,
        /// Arguments.
        args: Vec<Expr>,
        /// Result type.
        ty: SqlType,
    },
    /// `EXTRACT(field FROM expr)`
    Extract {
        /// Lowercased field name.
        field: String,
        /// Timestamp expression.
        expr: Box<Expr>,
    },
    /// An aggregate reference (id into the plan's aggregate registry).
    Aggregate {
        /// Registry index.
        id: usize,
        /// Result type.
        ty: SqlType,
    },
    /// `left IS [NOT] DISTINCT FROM right` (null-safe inequality).
    IsDistinctFrom {
        /// Left operand.
        left: Box<Expr>,
        /// Right operand.
        right: Box<Expr>,
        /// `true` for `IS NOT DISTINCT FROM` (null-safe equality).
        negated: bool,
    },
    /// `(SELECT...)` scalar subquery (uncorrelated; rewritten to a
    /// literal by the executor before evaluation).
    ScalarSubquery {
        /// Inner query plan.
        plan: Box<super::plan::QueryPlan>,
        /// Result type (first output column of the inner query).
        ty: SqlType,
    },
    /// `expr [NOT] IN (SELECT...)` (uncorrelated; rewritten to an
    /// [`Expr::InList`] of literals by the executor).
    InSubquery {
        /// Left-hand expression.
        expr: Box<Expr>,
        /// Inner query plan.
        plan: Box<super::plan::QueryPlan>,
        /// Whether `NOT` is present.
        negated: bool,
    },
    /// A window-function reference (id into the owning `SelectPlan`'s
    /// window registry). The executor computes window columns over the
    /// base relation and rewrites these to plain column references
    /// before any chunk evaluation, so evaluating one directly is an
    /// error.
    Window {
        /// Registry index.
        id: usize,
        /// Result type.
        ty: SqlType,
    },
    /// `left <op> ANY/ALL (SELECT...)` (uncorrelated; rewritten by
    /// the executor to an OR/AND chain of comparisons against the
    /// materialised rows, preserving NULL three-valued logic).
    AnyAllSubquery {
        /// Left-hand expression.
        expr: Box<Expr>,
        /// Comparison operator.
        op: BinaryOp,
        /// `true` for ALL, `false` for ANY.
        all: bool,
        /// Inner query plan (single output column).
        plan: Box<super::plan::QueryPlan>,
        /// Element type (the subquery's single output column type).
        elem_ty: SqlType,
    },
    /// `[NOT] EXISTS (SELECT...)` (uncorrelated; rewritten to a
    /// boolean literal by the executor).
    Exists {
        /// Inner query plan.
        plan: Box<super::plan::QueryPlan>,
        /// Whether `NOT` is present.
        negated: bool,
    },
    /// STRICT user-function null-propagation guard (review F11):
    /// the result is NULL for every row where any argument in
    /// `args` is NULL, and `body` is not evaluated for such rows.
    /// This replaces the old CASE-wrapped guard (which cloned the
    /// argument expressions and forced a per-row CASE path), so a
    /// STRICT call over plain columns/constants vectorises exactly
    /// like the inlined body.
    StrictNull {
        /// Strict argument expressions (evaluated once each).
        args: Vec<Expr>,
        /// Inlined body (arguments already substituted).
        body: Box<Expr>,
        /// Result type (the body's declared return type).
        ty: SqlType,
    },
}

impl Expr {
    /// The planned result type of this expression.
    pub fn ty(&self) -> SqlType {
        match self {
            Expr::Literal(v) => match v {
                Value::Null => SqlType::Null,
                Value::Bool(_) => SqlType::Bool,
                // PostgreSQL types an unadorned integer literal that
                // fits `int4` as `integer` (larger ones are `bigint`,
                // then `numeric`); the value stays `i64`-carried, so
                // `int_col + 1` types (and range-checks) as `int4`
                // arithmetic exactly like PG, while `bigint_col + 1`
                // stays `bigint`. `i32::MIN` is this engine's INT
                // NULL sentinel, so it keeps the `bigint` type.
                Value::Long(x) => {
                    if *x > i64::from(i32::MIN) && *x <= i64::from(i32::MAX) {
                        SqlType::Int
                    } else {
                        SqlType::Long
                    }
                }
                Value::Float(_) => SqlType::Float,
                Value::Text(_) => SqlType::Text,
                Value::Timestamp(_) => SqlType::Timestamp,
                Value::Date(_) => SqlType::Date,
                Value::Time(_) => SqlType::Time,
                Value::TimestampTz(_) => SqlType::TimestampTz,
                Value::Interval(_) => SqlType::Interval,
                Value::Numeric(_) => SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED),
                Value::Uuid(_) => SqlType::Uuid,
            },
            // DEFAULT takes the type of its target column; no standalone
            // type is known at planning time, so use the unknown type.
            Expr::Default => SqlType::Null,
            Expr::Column { ty, .. } => *ty,
            Expr::Unary { ty, .. } => *ty,
            Expr::Binary { ty, .. } => *ty,
            Expr::IsNull { .. }
            | Expr::InList { .. }
            | Expr::Between { .. }
            | Expr::Like { .. } => SqlType::Bool,
            Expr::Case { ty, .. } => *ty,
            Expr::Cast { target, .. } => *target,
            Expr::Function { ty, .. } => *ty,
            Expr::Extract { .. } => {
                // PostgreSQL 14+: EXTRACT returns `numeric`
                // (date_part() wraps this in a cast to double).
                SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
            }
            Expr::Aggregate { ty, .. } => *ty,
            Expr::Window { ty, .. } => *ty,
            Expr::IsDistinctFrom { .. } | Expr::Exists { .. } => SqlType::Bool,
            Expr::ScalarSubquery { ty, .. } => *ty,
            Expr::InSubquery { .. } | Expr::AnyAllSubquery { .. } => SqlType::Bool,
            Expr::StrictNull { ty, .. } => *ty,
        }
    }

    /// Collect every referenced schema-column index (aggregate arguments
    /// live in the plan registry, so callers also walk those).
    pub fn collect_columns(&self, out: &mut std::collections::BTreeSet<usize>) {
        // Iterative traversal (Finding 8): recursion here overflowed
        // the stack on long AND/OR chains in a WHERE clause.
        let mut stack: Vec<&Expr> = vec![self];
        while let Some(e) = stack.pop() {
            match e {
                Expr::Literal(_) | Expr::Default | Expr::Aggregate { .. } | Expr::Window { .. } => {
                }
                Expr::Column { idx, .. } => {
                    out.insert(*idx);
                }
                Expr::Unary { expr, .. } => stack.push(expr),
                Expr::Binary { left, right, .. } => {
                    stack.push(left);
                    stack.push(right);
                }
                Expr::IsNull { expr, .. } => stack.push(expr),
                Expr::InList { expr, list, .. } => {
                    stack.push(expr);
                    for x in list {
                        stack.push(x);
                    }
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
                    for (cond, res) in whens {
                        stack.push(cond);
                        stack.push(res);
                    }
                    if let Some(x) = else_result {
                        stack.push(x);
                    }
                }
                Expr::Cast { expr, .. } => stack.push(expr),
                Expr::Function { args, .. } => {
                    for a in args {
                        stack.push(a);
                    }
                }
                Expr::Extract { expr, .. } => stack.push(expr),
                Expr::IsDistinctFrom { left, right, .. } => {
                    stack.push(left);
                    stack.push(right);
                }
                // Inner subquery columns index the inner plan's own schema,
                // not this query's; only the outer operand contributes.
                Expr::ScalarSubquery { .. } | Expr::Exists { .. } => {}
                Expr::InSubquery { expr, .. } => stack.push(expr),
                Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
                Expr::StrictNull { args, body, .. } => {
                    for a in args {
                        stack.push(a);
                    }
                    stack.push(body);
                }
            }
        }
    }

    /// Whether this subtree contains an aggregate reference.
    pub fn contains_aggregate(&self) -> bool {
        // Iterative search (Finding 8): same leaf rules as the old
        // recursive form, without recursing over long AND/OR chains.
        let mut stack: Vec<&Expr> = vec![self];
        while let Some(e) = stack.pop() {
            match e {
                Expr::Aggregate { .. } => return true,
                Expr::Literal(_) | Expr::Default | Expr::Column { .. } | Expr::Window { .. } => {}
                Expr::Unary { expr, .. } => stack.push(expr),
                Expr::Binary { left, right, .. } => {
                    stack.push(left);
                    stack.push(right);
                }
                Expr::IsNull { expr, .. } => stack.push(expr),
                Expr::InList { expr, list, .. } => {
                    stack.push(expr);
                    for x in list {
                        stack.push(x);
                    }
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
                    for (cond, res) in whens {
                        stack.push(cond);
                        stack.push(res);
                    }
                    if let Some(x) = else_result {
                        stack.push(x);
                    }
                }
                Expr::Cast { expr, .. } => stack.push(expr),
                Expr::Function { args, .. } => {
                    for a in args {
                        stack.push(a);
                    }
                }
                Expr::Extract { expr, .. } => stack.push(expr),
                Expr::IsDistinctFrom { left, right, .. } => {
                    stack.push(left);
                    stack.push(right);
                }
                // Aggregates inside a subquery belong to the inner query.
                Expr::ScalarSubquery { .. } | Expr::Exists { .. } => {}
                Expr::InSubquery { expr, .. } => stack.push(expr),
                Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
                Expr::StrictNull { args, body, .. } => {
                    for a in args {
                        stack.push(a);
                    }
                    stack.push(body);
                }
            }
        }
        false
    }

    /// Whether this subtree contains a window-function reference
    /// (subquery interiors excluded).
    pub fn contains_window(&self) -> bool {
        // Iterative search (Finding 8), mirroring `contains_aggregate`.
        let mut stack: Vec<&Expr> = vec![self];
        while let Some(e) = stack.pop() {
            match e {
                Expr::Window { .. } => return true,
                Expr::Literal(_) | Expr::Default | Expr::Aggregate { .. } | Expr::Column { .. } => {
                }
                Expr::Unary { expr, .. } => stack.push(expr),
                Expr::Binary { left, right, .. } => {
                    stack.push(left);
                    stack.push(right);
                }
                Expr::IsNull { expr, .. } => stack.push(expr),
                Expr::InList { expr, list, .. } => {
                    stack.push(expr);
                    for x in list {
                        stack.push(x);
                    }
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
                    for (cond, res) in whens {
                        stack.push(cond);
                        stack.push(res);
                    }
                    if let Some(x) = else_result {
                        stack.push(x);
                    }
                }
                Expr::Cast { expr, .. } => stack.push(expr),
                Expr::Function { args, .. } => {
                    for a in args {
                        stack.push(a);
                    }
                }
                Expr::Extract { expr, .. } => stack.push(expr),
                Expr::IsDistinctFrom { left, right, .. } => {
                    stack.push(left);
                    stack.push(right);
                }
                // Window references inside a subquery belong to the
                // inner query (subquery interiors excluded).
                Expr::ScalarSubquery { .. } | Expr::Exists { .. } => {}
                Expr::InSubquery { expr, .. } => stack.push(expr),
                Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
                Expr::StrictNull { args, body, .. } => {
                    for a in args {
                        stack.push(a);
                    }
                    stack.push(body);
                }
            }
        }
        false
    }
}

// ---------------------------------------------------------------------------
// Scalar values (borrowed, no allocation) and scalar operations
// ---------------------------------------------------------------------------

/// A borrowed scalar extracted from a [`Vector`] (or a [`Value`]). Symbols
/// stay as dictionary indexes; text borrows from the vector's storage or
/// the dictionary snapshot.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ScalarRef<'a> {
    /// SQL NULL.
    Null,
    /// Boolean.
    Bool(bool),
    /// Long.
    Long(i64),
    /// Float (never NaN: NaN scalars are normalized to `Null` on extraction).
    Float(f64),
    /// Timestamp ns.
    Timestamp(i64),
    /// Symbol dictionary index (never `SYMBOL_NULL`).
    Symbol(u32),
    /// Text.
    Text(&'a str),
    /// 8-byte-tier numeric coefficient at `scale` (never the NULL
    /// sentinel; extraction maps it to `Null`).
    Numeric8(i64, i32),
    /// 16-byte-tier numeric coefficient at `scale`.
    Numeric16(i128, i32),
    /// Borrowed exact decimal (expression intermediates).
    Decimal(&'a Decimal),
    /// Interval (expression-only; months/days/ns fields).
    Interval(PgInterval),
    /// UUID/GUID (owned copy; 16 bytes).
    Uuid(crate::uuid::Uuid),
}

impl<'a> ScalarRef<'a> {
    /// Whether this scalar is SQL NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, ScalarRef::Null)
    }

    /// Materialize as a [`Value`] (symbols become their dictionary text;
    /// a missing symbol index becomes NULL).
    pub fn to_value(self, dict: &SymSnapshot) -> Value {
        match self {
            ScalarRef::Null => Value::Null,
            ScalarRef::Bool(b) => Value::Bool(b),
            ScalarRef::Long(v) => Value::Long(v),
            // Storage slices map their NaN sentinel to Null before
            // reaching here; a Float scalar NaN is computed and stays.
            ScalarRef::Float(v) => Value::Float(v),
            ScalarRef::Timestamp(v) => Value::Timestamp(v),
            ScalarRef::Symbol(idx) => match dict.get(idx) {
                Some(s) => Value::Text(s),
                None => Value::Null,
            },
            ScalarRef::Text(s) => Value::Text((*s).to_string()),
            ScalarRef::Numeric8(c, scale) => {
                if c == NUMERIC8_NULL {
                    Value::Null
                } else {
                    Value::Numeric(Decimal::from_coeff8(c, scale))
                }
            }
            ScalarRef::Numeric16(c, scale) => {
                if c == NUMERIC16_NULL {
                    Value::Null
                } else {
                    Value::Numeric(Decimal::from_coeff16(c, scale))
                }
            }
            ScalarRef::Decimal(d) => Value::Numeric(d.clone()),
            ScalarRef::Interval(iv) => Value::Interval(iv),
            ScalarRef::Uuid(u) => Value::Uuid(u),
        }
    }
}

/// Borrow a [`Value`] as a [`ScalarRef`].
pub fn value_scalar<'a>(v: &'a Value) -> ScalarRef<'a> {
    match v {
        Value::Null => ScalarRef::Null,
        Value::Bool(b) => ScalarRef::Bool(*b),
        Value::Long(x) => ScalarRef::Long(*x),
        // A NaN Float value is computed (storage NaNs never become
        // Value::Float) and must not collapse to NULL (H7).
        Value::Float(f) => ScalarRef::Float(*f),
        Value::Text(s) => ScalarRef::Text(s),
        Value::Timestamp(ns) => ScalarRef::Timestamp(*ns),
        // A DATE is a midnight timestamp in the type-erased evaluator;
        // the planned result type re-tags it when materialised.
        Value::Date(ns) => ScalarRef::Timestamp(*ns),
        // TIME / TIMESTAMPTZ travel type-erased as Timestamp scalars;
        // the planned result type re-tags them on materialisation.
        Value::Time(ns) => ScalarRef::Timestamp(*ns),
        Value::TimestampTz(ns) => ScalarRef::Timestamp(*ns),
        Value::Interval(iv) => ScalarRef::Interval(*iv),
        Value::Numeric(d) => ScalarRef::Decimal(d),
        Value::Uuid(u) => ScalarRef::Uuid(*u),
    }
}

fn scalar_as_f64(s: ScalarRef<'_>) -> Option<f64> {
    match s {
        ScalarRef::Long(v) => Some(v as f64),
        ScalarRef::Float(v) => Some(v),
        ScalarRef::Numeric8(c, scale) => Some(Decimal::from_coeff8(c, scale).to_f64()),
        ScalarRef::Numeric16(c, scale) => Some(Decimal::from_coeff16(c, scale).to_f64()),
        ScalarRef::Decimal(d) => Some(d.to_f64()),
        _ => None,
    }
}

/// Exact decimal view of a numeric-family scalar (text parses like a
/// PG unknown literal). `Ok(None)` for non-numeric scalars.
pub(crate) fn scalar_to_decimal(s: ScalarRef<'_>) -> Result<Option<Decimal>> {
    Ok(match s {
        ScalarRef::Long(v) => Some(Decimal::from_i64(v)),
        ScalarRef::Float(f) => Some(Decimal::from_f64(f)),
        ScalarRef::Numeric8(c, scale) => {
            (c != NUMERIC8_NULL).then(|| Decimal::from_coeff8(c, scale))
        }
        ScalarRef::Numeric16(c, scale) => {
            (c != NUMERIC16_NULL).then(|| Decimal::from_coeff16(c, scale))
        }
        ScalarRef::Decimal(d) => Some(d.clone()),
        ScalarRef::Text(t) => Some(Decimal::parse(t)?),
        _ => None,
    })
}

/// Decimal view of a numeric-family scalar, erroring otherwise.
pub(crate) fn scalar_decimal_required(s: ScalarRef<'_>) -> Result<Decimal> {
    scalar_to_decimal(s)?.ok_or_else(|| Error::TypeError("expected a numeric operand".into()))
}

/// Whether this scalar is in the exact-decimal family (fixed tiers
/// or a borrowed `Decimal`), as opposed to int/float scalars.
fn scalar_is_decimal_family(s: ScalarRef<'_>) -> bool {
    matches!(
        s,
        ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_)
    )
}

fn scalar_as_i64(s: ScalarRef<'_>) -> Option<i64> {
    match s {
        ScalarRef::Long(v) => Some(v),
        _ => None,
    }
}

fn scalar_as_bool(s: ScalarRef<'_>) -> Option<bool> {
    match s {
        ScalarRef::Bool(b) => Some(b),
        _ => None,
    }
}

/// Text view of a scalar: borrowed for text/symbol scalars, owned
/// (formatted) for everything else.
pub fn scalar_text_cow<'a>(s: ScalarRef<'a>, dict: &'a SymSnapshot) -> Option<Cow<'a, str>> {
    match s {
        ScalarRef::Null => None,
        ScalarRef::Text(t) => Some(Cow::Borrowed(t)),
        ScalarRef::Symbol(idx) => dict.get_str(idx).map(Cow::Borrowed),
        other => other.to_value(dict).to_text().map(Cow::Owned),
    }
}

fn scalar_to_text_string(s: ScalarRef<'_>, dict: &SymSnapshot) -> Option<String> {
    scalar_text_cow(s, dict).map(|cow| cow.into_owned())
}

/// Timestamp-ns view of a scalar (text is parsed; errors on bad input).
pub fn scalar_to_timestamp(s: ScalarRef<'_>) -> Result<Option<i64>> {
    match s {
        ScalarRef::Null => Ok(None),
        ScalarRef::Timestamp(ns) => Ok(Some(ns)),
        ScalarRef::Text(t) => Ok(Some(parse_timestamp_ns(t)?)),
        _ => Err(Error::TypeError(format!(
            "cannot use {} as a timestamp",
            scalar_kind(s)
        ))),
    }
}

fn scalar_kind(s: ScalarRef<'_>) -> &'static str {
    match s {
        ScalarRef::Null => "null",
        ScalarRef::Bool(_) => "boolean",
        ScalarRef::Long(_) => "long",
        ScalarRef::Float(_) => "double",
        ScalarRef::Timestamp(_) => "timestamp",
        ScalarRef::Symbol(_) => "symbol",
        ScalarRef::Text(_) => "text",
        ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_) => "numeric",
        ScalarRef::Interval(_) => "interval",
        ScalarRef::Uuid(_) => "uuid",
    }
}

/// PostgreSQL float ordering (`float8cmp`): NaN is equal to NaN and
/// greater than every non-NaN value (including ±Inf).
pub(crate) fn cmp_f64_pg(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

/// PostgreSQL hit test for `v <op> c` where `c` is a constant,
/// written branch-free (for a non-NaN `c`) so slice kernels classify
/// with plain IEEE compares the compiler can vectorise — the
/// [`cmp_f64_pg`] match + `partial_cmp` per element defeats
/// vectorisation (round-4 filter regression). For non-NaN `c` a NaN
/// `v` is greatest, so `>`/`>=` gain `v != v` and the other
/// operators are plain IEEE (`v < c`/`v <= c` are already false for
/// NaN, `v == c` false, `v != c` true). For NaN `c` every non-NaN
/// `v` is Less and a NaN `v` is Equal. Callers exclude the
/// canonical-NULL-bits `v` themselves (slice kernels map it to
/// NULL); this helper agrees with `cmp_hit(op, cmp_f64_pg(v, c))`
/// for every `v`/`c` pair, NULL bits included.
#[inline(always)]
#[allow(clippy::eq_op)] // `v != v` is the NaN test these arms need
pub(crate) fn cmp_f64_const_hit(v: f64, c: f64, op: BinaryOp) -> bool {
    if c.is_nan() {
        let v_nan = v.is_nan();
        match op {
            BinaryOp::Eq | BinaryOp::GtEq => v_nan,
            BinaryOp::NotEq | BinaryOp::Lt => !v_nan,
            BinaryOp::LtEq => true,
            _ => false,
        }
    } else {
        match op {
            BinaryOp::Eq => v == c,
            BinaryOp::NotEq => v != c,
            BinaryOp::Lt => v < c,
            BinaryOp::LtEq => v <= c,
            BinaryOp::Gt => (v > c) | (v != v),
            BinaryOp::GtEq => (v >= c) | (v != v),
            _ => false,
        }
    }
}

fn compare_long_float(long: i64, f: f64) -> Option<Ordering> {
    if f.is_nan() {
        // PG: NaN is the largest float value.
        return Some(Ordering::Less);
    }
    if f.is_infinite() {
        return Some(if f > 0.0 {
            Ordering::Less
        } else {
            Ordering::Greater
        });
    }
    // Exact path for integral floats inside the i64 range.
    if f == f.trunc() && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f) {
        return Some(long.cmp(&(f as i64)));
    }
    if f >= 9_223_372_036_854_775_808.0 {
        return Some(Ordering::Less);
    }
    if f < -9_223_372_036_854_775_808.0 {
        return Some(Ordering::Greater);
    }
    (long as f64).partial_cmp(&f)
}

fn parse_bool_literal(t: &str) -> Option<bool> {
    match t.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "yes" | "y" | "on" => Some(true),
        "f" | "false" | "0" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

/// Compare two scalars under SQL rules. Returns `None` when either side is
/// NULL (the comparison result is then NULL). Symbol ordering is by
/// dictionary string (lexicographic), equality by index.
pub fn compare_scalars(
    a: ScalarRef<'_>,
    b: ScalarRef<'_>,
    dict: &SymSnapshot,
) -> Result<Option<Ordering>> {
    if a.is_null() || b.is_null() {
        return Ok(None);
    }
    // PostgreSQL float comparisons never yield NULL for NaN: NaN
    // equals NaN and sorts above all non-NaN numbers. Applied when
    // the other side is numeric (a text other side goes through the
    // literal-parse arms below, which use the same ordering).
    {
        let float_nan = |s: ScalarRef<'_>| matches!(s, ScalarRef::Float(f) if f.is_nan());
        let is_numeric = |s: ScalarRef<'_>| {
            matches!(
                s,
                ScalarRef::Long(_)
                    | ScalarRef::Float(_)
                    | ScalarRef::Numeric8(..)
                    | ScalarRef::Numeric16(..)
                    | ScalarRef::Decimal(_)
            )
        };
        if float_nan(a) && is_numeric(b) {
            return Ok(Some(if float_nan(b) {
                Ordering::Equal
            } else {
                Ordering::Greater
            }));
        }
        if float_nan(b) && is_numeric(a) {
            return Ok(Some(Ordering::Less));
        }
    }
    let numeric = |s: ScalarRef<'_>| {
        matches!(
            s,
            ScalarRef::Long(_)
                | ScalarRef::Float(_)
                | ScalarRef::Numeric8(..)
                | ScalarRef::Numeric16(..)
                | ScalarRef::Decimal(_)
        )
    };
    if numeric(a) && numeric(b) {
        // Exact decimal path whenever either side is decimal-family
        // (PG compares numeric exactly; never through f64).
        if scalar_is_decimal_family(a) || scalar_is_decimal_family(b) {
            // Same-scale fixed-tier fast path (§9.3): coefficient
            // order is value order at a shared scale.
            match (a, b) {
                (ScalarRef::Numeric8(x, sa), ScalarRef::Numeric8(y, sb)) if sa == sb => {
                    return Ok(Some(x.cmp(&y)));
                }
                (ScalarRef::Numeric16(x, sa), ScalarRef::Numeric16(y, sb)) if sa == sb => {
                    return Ok(Some(x.cmp(&y)));
                }
                _ => {}
            }
            return Ok(Some(match (scalar_to_decimal(a)?, scalar_to_decimal(b)?) {
                (Some(x), Some(y)) => x.cmp(&y),
                _ => Ordering::Equal,
            }));
        }
        return Ok(Some(match (a, b) {
            (ScalarRef::Long(x), ScalarRef::Long(y)) => x.cmp(&y),
            (ScalarRef::Long(x), ScalarRef::Float(y)) => {
                compare_long_float(x, y).unwrap_or(Ordering::Equal)
            }
            (ScalarRef::Float(x), ScalarRef::Long(y)) => compare_long_float(y, x)
                .map(Ordering::reverse)
                .unwrap_or(Ordering::Equal),
            (ScalarRef::Float(x), ScalarRef::Float(y)) => cmp_f64_pg(x, y),
            _ => Ordering::Equal,
        }));
    }
    match (a, b) {
        (ScalarRef::Interval(x), ScalarRef::Interval(y)) => {
            Ok(Some(x.total_ns_pg().cmp(&y.total_ns_pg())))
        }
        (ScalarRef::Interval(_), ScalarRef::Text(_))
        | (ScalarRef::Text(_), ScalarRef::Interval(_)) => {
            let parse = |s: ScalarRef<'_>| -> Result<Option<PgInterval>> {
                match s {
                    ScalarRef::Interval(iv) => Ok(Some(iv)),
                    ScalarRef::Text(t) => tz::parse_interval_full(t).map(Some).ok_or_else(|| {
                        Error::TypeError(format!("invalid input syntax for type interval: {t:?}"))
                    }),
                    _ => Ok(None),
                }
            };
            match (parse(a)?, parse(b)?) {
                (Some(x), Some(y)) => Ok(Some(x.total_ns_pg().cmp(&y.total_ns_pg()))),
                _ => Ok(None),
            }
        }
        (ScalarRef::Timestamp(x), ScalarRef::Timestamp(y)) => Ok(Some(x.cmp(&y))),
        (ScalarRef::Timestamp(_), ScalarRef::Text(_))
        | (ScalarRef::Text(_), ScalarRef::Timestamp(_)) => {
            let ta = scalar_to_timestamp(a)?;
            let tb = scalar_to_timestamp(b)?;
            match (ta, tb) {
                (Some(x), Some(y)) => Ok(Some(x.cmp(&y))),
                _ => Ok(None),
            }
        }
        (ScalarRef::Bool(x), ScalarRef::Bool(y)) => Ok(Some(x.cmp(&y))),
        (ScalarRef::Uuid(x), ScalarRef::Uuid(y)) => Ok(Some(x.cmp(&y))),
        (ScalarRef::Uuid(u), ScalarRef::Text(t)) => {
            let v = crate::uuid::Uuid::parse(t).map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type uuid: {t:?}"))
            })?;
            Ok(Some(u.cmp(&v)))
        }
        (ScalarRef::Text(t), ScalarRef::Uuid(u)) => {
            let v = crate::uuid::Uuid::parse(t).map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type uuid: {t:?}"))
            })?;
            Ok(Some(v.cmp(&u)))
        }
        (ScalarRef::Text(x), ScalarRef::Text(y)) => Ok(Some(x.cmp(y))),
        (ScalarRef::Symbol(x), ScalarRef::Symbol(y)) => {
            if x == y {
                Ok(Some(Ordering::Equal))
            } else {
                match (dict.get_str(x), dict.get_str(y)) {
                    (Some(sx), Some(sy)) => Ok(Some(sx.cmp(sy))),
                    _ => Ok(Some(x.cmp(&y))),
                }
            }
        }
        (ScalarRef::Symbol(idx), ScalarRef::Text(t)) => match dict.get_str(idx) {
            Some(s) => Ok(Some(s.cmp(t))),
            None => Ok(None),
        },
        (ScalarRef::Text(t), ScalarRef::Symbol(idx)) => match dict.get_str(idx) {
            Some(s) => Ok(Some(t.cmp(s))),
            None => Ok(None),
        },
        // Safety net for comparison paths that bypass the planner's
        // literal coercion: a text value compared against a numeric /
        // bool parses like a PG unknown-typed literal.
        (ScalarRef::Long(x), ScalarRef::Text(t)) => {
            let y: i64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type bigint: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        (ScalarRef::Text(t), ScalarRef::Long(y)) => {
            let x: i64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type bigint: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        (ScalarRef::Float(x), ScalarRef::Text(t)) => {
            let y: f64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!(
                    "invalid input syntax for type double precision: {t:?}"
                ))
            })?;
            Ok(Some(cmp_f64_pg(x, y)))
        }
        (ScalarRef::Text(t), ScalarRef::Float(y)) => {
            let x: f64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!(
                    "invalid input syntax for type double precision: {t:?}"
                ))
            })?;
            Ok(Some(cmp_f64_pg(x, y)))
        }
        (ScalarRef::Bool(x), ScalarRef::Text(t)) => {
            let y = parse_bool_literal(t).ok_or_else(|| {
                Error::TypeError(format!("invalid input syntax for type boolean: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        (ScalarRef::Text(t), ScalarRef::Bool(y)) => {
            let x = parse_bool_literal(t).ok_or_else(|| {
                Error::TypeError(format!("invalid input syntax for type boolean: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        // Decimal-family vs text safety net (PG unknown-literal parse).
        (x, ScalarRef::Text(t))
            if matches!(
                x,
                ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_)
            ) =>
        {
            let dx = scalar_to_decimal(x)?.unwrap_or_else(|| Decimal::zero(0));
            let dy = Decimal::parse(t)?;
            Ok(Some(dx.cmp(&dy)))
        }
        (ScalarRef::Text(t), y)
            if matches!(
                y,
                ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_)
            ) =>
        {
            let dx = Decimal::parse(t)?;
            let dy = scalar_to_decimal(y)?.unwrap_or_else(|| Decimal::zero(0));
            Ok(Some(dx.cmp(&dy)))
        }
        _ => Err(Error::TypeError(format!(
            "cannot compare {} with {}",
            scalar_kind(a),
            scalar_kind(b)
        ))),
    }
}

fn value_kind_rank(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Long(_) => 2,
        Value::Float(_) => 3,
        Value::Text(_) => 4,
        Value::Timestamp(_) | Value::Date(_) | Value::Time(_) | Value::TimestampTz(_) => 5,
        Value::Interval(_) => 8,
        Value::Numeric(_) => 6,
        Value::Uuid(_) => 7,
    }
}

/// Compare two result [`Value`]s (used for ORDER BY and min/max merges).
/// NULLs sort last here; callers apply their own NULLS FIRST/LAST policy
/// before deferring to this. Mixed numeric types compare numerically.
pub fn compare_values(a: &Value, b: &Value, dict: &SymSnapshot) -> Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Greater,
        (_, Value::Null) => Ordering::Less,
        _ => {
            let sa = value_scalar(a);
            let sb = value_scalar(b);
            match compare_scalars(sa, sb, dict) {
                Ok(Some(ord)) => ord,
                Ok(None) => Ordering::Equal,
                Err(_) => value_kind_rank(a).cmp(&value_kind_rank(b)),
            }
        }
    }
}

/// Parse integer input text for a cast to `type_name` (`integer`,
/// `bigint`,...), classifying failures exactly like PostgreSQL: a
/// syntactically valid integer that does not fit `i64` is `22003`
/// ("value... is out of range for type...", via [`Error::Overflow`]);
/// anything else is `22P02` (`invalid input syntax for type...`).
/// Range checks against narrower widths happen in the caller via
/// `checked_int`/`checked_short` (also `22003`).
pub(crate) fn parse_int_input(t: &str, type_name: &str) -> Result<i64> {
    let trimmed = t.trim();
    if let Ok(v) = trimmed.parse::<i64>() {
        return Ok(v);
    }
    let digits = trimmed
        .strip_prefix('+')
        .or_else(|| trimmed.strip_prefix('-'))
        .unwrap_or(trimmed);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Overflow(format!(
            "value {t:?} is out of range for type {type_name}"
        )));
    }
    Err(Error::TypeError(format!(
        "invalid input syntax for type {type_name}: {t:?}"
    )))
}

/// Whether a parsed float literal overflowed/underflowed its target
/// type the way PostgreSQL's `float4in`/`float8in` reject it (22003):
/// a finite literal that parsed to ±Inf, or a nonzero literal that
/// parsed to exactly 0. Infinity/NaN spellings are genuine inputs.
fn float_text_out_of_range(literal: &str, value: f64, is_infinite: bool) -> bool {
    let lower = literal.trim().to_ascii_lowercase();
    let is_inf_word = matches!(
        lower.as_str(),
        "inf" | "+inf" | "-inf" | "infinity" | "+infinity" | "-infinity"
    );
    let is_nan_word = matches!(lower.as_str(), "nan" | "+nan" | "-nan");
    if is_inf_word || is_nan_word {
        return false;
    }
    if is_infinite {
        return true;
    }
    value == 0.0
        && literal
            .trim_start_matches(['+', '-'])
            .chars()
            .take_while(|c| *c != 'e' && *c != 'E')
            .any(|c| ('1'..='9').contains(&c))
}

/// Cast a scalar to `target` (the runtime half of `CAST`, also used for
/// CASE/coalesce unification and INSERT coercion paths in the executor).
pub fn cast_scalar(s: ScalarRef<'_>, target: SqlType, dict: &SymSnapshot) -> Result<Value> {
    if s.is_null() {
        return Ok(Value::Null);
    }
    // PostgreSQL has no boolean->numeric cast except int4 (42846 for
    // int2/int8/float/real/numeric; M3). The planner rejects the
    // invalid explicit CASTs; here bool falls through to the
    // per-target arms, which error for numeric targets (except Int)
    // and render `true`/`false` for text targets.
    if let ScalarRef::Symbol(idx) = s {
        return match dict.get_str(idx) {
            Some(text) => cast_scalar(ScalarRef::Text(text), target, dict),
            None => Ok(Value::Null),
        };
    }
    match target {
        SqlType::Null => Ok(Value::Null),
        SqlType::Bool => match s {
            ScalarRef::Bool(b) => Ok(Value::Bool(b)),
            ScalarRef::Long(v) => Ok(Value::Bool(v != 0)),
            ScalarRef::Text(orig) => {
                let t = orig.trim().to_ascii_lowercase();
                match t.as_str() {
                    "t" | "true" | "1" | "yes" | "y" | "on" => Ok(Value::Bool(true)),
                    "f" | "false" | "0" | "no" | "n" | "off" => Ok(Value::Bool(false)),
                    _ => Err(Error::TypeError(format!(
                        "invalid input syntax for type boolean: {orig:?}"
                    ))),
                }
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to boolean",
                scalar_kind(s)
            ))),
        },
        SqlType::Short => match s {
            ScalarRef::Long(v) => Ok(Value::Long(i64::from(checked_short(v)?))),
            ScalarRef::Float(f) => Ok(Value::Long(i64::from(checked_short(float_to_i64_round(
                f,
            )?)?))),
            ScalarRef::Text(t) => {
                let n = parse_int_input(t, "smallint")?;
                // PG names the offending input value (22003).
                Ok(Value::Long(i64::from(checked_short(n).map_err(|_| {
                    Error::Overflow(format!("value {t:?} is out of range for type smallint"))
                })?)))
            }
            s if scalar_is_decimal_family(s) => Ok(Value::Long(i64::from(checked_short(
                decimal_to_i64_round(&scalar_decimal_required(s)?)?,
            )?))),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to smallint",
                scalar_kind(s)
            ))),
        },
        SqlType::Int => match s {
            // PG: bool -> int4 is the one bool->numeric cast (1/0).
            ScalarRef::Bool(b) => Ok(Value::Long(i64::from(b))),
            ScalarRef::Long(v) => Ok(Value::Long(i64::from(checked_int(v)?))),
            ScalarRef::Float(f) => Ok(Value::Long(i64::from(checked_int(float_to_i64_round(f)?)?))),
            ScalarRef::Text(t) => {
                let n = parse_int_input(t, "integer")?;
                Ok(Value::Long(i64::from(checked_int(n).map_err(|_| {
                    Error::Overflow(format!("value {t:?} is out of range for type integer"))
                })?)))
            }
            s if scalar_is_decimal_family(s) => Ok(Value::Long(i64::from(checked_int(
                decimal_to_i64_round(&scalar_decimal_required(s)?)?,
            )?))),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to integer",
                scalar_kind(s)
            ))),
        },
        SqlType::Long => match s {
            ScalarRef::Long(v) => Ok(Value::Long(v)),
            ScalarRef::Float(f) => Ok(Value::Long(float_to_i64_round(f)?)),
            ScalarRef::Text(t) => Ok(Value::Long(parse_int_input(t, "bigint")?)),
            s if scalar_is_decimal_family(s) => Ok(Value::Long(decimal_to_i64_round(
                &scalar_decimal_required(s)?,
            )?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to long",
                scalar_kind(s)
            ))),
        },
        SqlType::Real => match s {
            ScalarRef::Long(v) => Ok(Value::Float(f64::from(v as f32))),
            ScalarRef::Float(f) => {
                if f.is_finite() && (f as f32).is_infinite() {
                    Err(Error::Overflow("value out of range: overflow".into()))
                } else {
                    Ok(Value::Float(f64::from(f as f32)))
                }
            }
            ScalarRef::Text(t) => {
                let t = t.trim();
                match t.parse::<f32>() {
                    Ok(f) => {
                        if float_text_out_of_range(t, f64::from(f), f.is_infinite()) {
                            Err(Error::Overflow(format!(
                                "\"{t}\" is out of range for type real"
                            )))
                        } else {
                            Ok(Value::Float(f64::from(f)))
                        }
                    }
                    Err(_) => Err(Error::TypeError(format!(
                        "invalid input syntax for type real: {t:?}"
                    ))),
                }
            }
            s if scalar_is_decimal_family(s) => {
                let d = scalar_decimal_required(s)?;
                let f64v = d.to_f64();
                let f = f64v as f32;
                if !d.is_special() && f.is_infinite() {
                    Err(Error::Overflow("value out of range: overflow".into()))
                } else {
                    Ok(Value::Float(f64::from(f)))
                }
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to real",
                scalar_kind(s)
            ))),
        },
        SqlType::Float => match s {
            ScalarRef::Long(v) => Ok(Value::Float(v as f64)),
            ScalarRef::Float(f) => Ok(Value::Float(f)),
            ScalarRef::Text(t) => {
                let t = t.trim();
                match t.parse::<f64>() {
                    Ok(f) => {
                        if float_text_out_of_range(t, f, f.is_infinite()) {
                            Err(Error::Overflow(format!(
                                "\"{t}\" is out of range for type double precision"
                            )))
                        } else {
                            Ok(Value::Float(f))
                        }
                    }
                    Err(_) => Err(Error::TypeError(format!(
                        "invalid input syntax for type double precision: {t:?}"
                    ))),
                }
            }
            s if scalar_is_decimal_family(s) => {
                Ok(Value::Float(scalar_decimal_required(s)?.to_f64()))
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to double",
                scalar_kind(s)
            ))),
        },
        SqlType::Numeric(tm) => {
            // §8.4: convert, then round half-away to the typmod scale
            // and range-check the precision (22003 "numeric field
            // overflow"). Unconstrained (-1) is the identity;
            // specials pass through here and are rejected only by
            // fixed-tier storage writers.
            let d = scalar_decimal_required(s)?;
            // PG: ±Inf into a precision-bearing numeric typmod is
            // 22003 numeric field overflow (NaN passes through).
            if d.is_infinite() && crate::types::numeric_precision(tm).is_some() {
                return Err(Error::Overflow("numeric field overflow".into()));
            }
            let applied = d.apply_precision_scale(
                crate::types::numeric_precision(tm),
                crate::types::numeric_scale(tm),
            )?;
            Ok(Value::Numeric(applied))
        }
        SqlType::Uuid => match s {
            ScalarRef::Uuid(u) => Ok(Value::Uuid(u)),
            ScalarRef::Text(t) => {
                let u = crate::uuid::Uuid::parse(t)?.checked()?;
                Ok(Value::Uuid(u))
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to uuid",
                scalar_kind(s)
            ))),
        },
        // PG: bool -> text renders `true`/`false` (the `t`/`f` form is
        // only bool's output function, not its text cast). TypedText
        // targets (name/int2vector/oidvector catalog columns) render
        // like text too.
        SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _) => match s {
            ScalarRef::Bool(b) => Ok(Value::Text(if b { "true" } else { "false" }.to_string())),
            _ => match scalar_to_text_string(s, dict) {
                Some(text) => Ok(Value::Text(text)),
                None => Ok(Value::Null),
            },
        },
        SqlType::Timestamp => match scalar_to_timestamp(s)? {
            Some(ns) => Ok(Value::Timestamp(ns)),
            None => Ok(Value::Null),
        },
        // PostgreSQL takes the calendar day in a date context: a
        // timestamp keeps its day and loses its time-of-day; a text
        // literal is parsed as a date.
        SqlType::Date => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Date(start_of_day_ns(ns))),
            ScalarRef::Text(t) => Ok(Value::Date(parse_date_ns(t)?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to date",
                scalar_kind(s)
            ))),
        },
        SqlType::Time => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Time(ns.rem_euclid(NS_PER_DAY))),
            // pg_cast: interval -> time is an assignment cast; the
            // time field of the interval becomes the clock reading.
            ScalarRef::Interval(iv) => Ok(Value::Time(iv.ns.rem_euclid(NS_PER_DAY))),
            ScalarRef::Text(t) => Ok(Value::Time(parse_time_ns(t)?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to time",
                scalar_kind(s)
            ))),
        },
        SqlType::TimestampTz => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::TimestampTz(ns)),
            ScalarRef::Text(t) => Ok(Value::TimestampTz(parse_timestamptz_ns(
                t,
                tz::current_zone(),
            )?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to timestamptz",
                scalar_kind(s)
            ))),
        },
        SqlType::Interval => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Interval(iv) => Ok(Value::Interval(iv)),
            // TIME values travel as Timestamp scalars; PG casts
            // time -> interval (date/timestamp sources are rejected
            // by the planner's cast validation).
            ScalarRef::Timestamp(ns) => Ok(Value::Interval(PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            ScalarRef::Text(t) => {
                tz::parse_interval_full(t)
                    .map(Value::Interval)
                    .ok_or_else(|| {
                        Error::TypeError(format!("invalid input syntax for type interval: {t:?}"))
                    })
            }
            ScalarRef::Long(ns) => Ok(Value::Interval(PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            _ => Err(Error::TypeError(format!(
                "cannot cast type {} to interval",
                super::value::pg_temporal_type_name(target)
            ))),
        },
        // A cast to `json`/`jsonb` validates the text and keeps its
        // PostgreSQL text-format representation (canonical for jsonb).
        SqlType::Json | SqlType::Jsonb => match scalar_to_text_string(s, dict) {
            None => Ok(Value::Null),
            Some(text) => Ok(Value::Text(super::json_value::normalize_json_text(
                &text,
                target == SqlType::Jsonb,
            )?)),
        },
        SqlType::Array(oid) => {
            // `'{...}'::elem[]`: parse the PostgreSQL array-literal
            // text, cast every element to the element type, and
            // re-render canonically. A bare scalar (no braces) is a
            // one-element array, which is how folded bare array
            // parameters arrive.
            let elem_ty = SqlType::from_array_oid(oid).ok_or_else(|| {
                Error::Unsupported(format!("cast to array OID {oid} is not supported"))
            })?;
            let rendered = match s {
                ScalarRef::Null => return Ok(Value::Null),
                ScalarRef::Text(t) => cast_array_literal_text(t, elem_ty, dict)?,
                ScalarRef::Symbol(idx) => {
                    let t = dict
                        .get(idx)
                        .ok_or_else(|| Error::TypeError("invalid symbol in array cast".into()))?;
                    cast_array_literal_text(&t, elem_ty, dict)?
                }
                other => {
                    let elem = format_array_element_text(other, elem_ty, elem_ty, dict)?;
                    format_pg_array_literal(&[Some(elem)])
                        .ok_or_else(|| Error::TypeError("cannot render array element".into()))?
                }
            };
            Ok(Value::Text(rendered))
        }
    }
}

/// Parse a PostgreSQL array-literal text (`{a,"b c",NULL}`) into its
/// element texts (`None` for NULL elements). Bare text without braces
/// is a single-element array. Backslash escapes inside quoted
/// elements follow PostgreSQL's input rules.
pub(crate) fn parse_pg_array_literal(text: &str) -> Result<Vec<Option<String>>> {
    let t = text.trim();
    if !t.starts_with('{') {
        return Ok(vec![Some(t.to_string())]);
    }
    let bytes = t.as_bytes();
    let mut pos = 1usize;
    let mut out: Vec<Option<String>> = Vec::new();
    let skip_ws = |pos: &mut usize| {
        while *pos < bytes.len() && bytes[*pos] == b' ' {
            *pos += 1;
        }
    };
    skip_ws(&mut pos);
    if pos < bytes.len() && bytes[pos] == b'}' {
        return Ok(out);
    }
    loop {
        skip_ws(&mut pos);
        if pos >= bytes.len() {
            return Err(Error::TypeError(
                "malformed array literal: missing '}'".into(),
            ));
        }
        if bytes[pos] == b'"' {
            pos += 1;
            let mut elem = String::new();
            loop {
                if pos >= bytes.len() {
                    return Err(Error::TypeError(
                        "malformed array literal: unterminated quoted element".into(),
                    ));
                }
                match bytes[pos] {
                    b'\\' => {
                        pos += 1;
                        if pos < bytes.len() {
                            // Copy the (possibly multi-byte) char.
                            let ch_len = t[pos..].chars().next().map_or(1, |c| c.len_utf8());
                            elem.push_str(&t[pos..pos + ch_len]);
                            pos += ch_len;
                        }
                    }
                    b'"' => {
                        pos += 1;
                        break;
                    }
                    _ => {
                        let ch_len = t[pos..].chars().next().map_or(1, |c| c.len_utf8());
                        elem.push_str(&t[pos..pos + ch_len]);
                        pos += ch_len;
                    }
                }
            }
            out.push(Some(elem));
        } else {
            let start = pos;
            while pos < bytes.len() && bytes[pos] != b',' && bytes[pos] != b'}' {
                pos += 1;
            }
            let raw = t[start..pos].trim();
            if raw.eq_ignore_ascii_case("null") {
                out.push(None);
            } else {
                out.push(Some(raw.to_string()));
            }
        }
        skip_ws(&mut pos);
        if pos >= bytes.len() {
            return Err(Error::TypeError(
                "malformed array literal: missing '}'".into(),
            ));
        }
        match bytes[pos] {
            b',' => pos += 1,
            b'}' => break,
            other => {
                return Err(Error::TypeError(format!(
                    "malformed array literal: unexpected '{}'",
                    other as char
                )))
            }
        }
        skip_ws(&mut pos);
        if pos < bytes.len() && bytes[pos] == b'}' {
            break;
        }
    }
    Ok(out)
}

/// Render element texts as a PostgreSQL array literal, applying
/// PostgreSQL's output quoting (quote when the element is empty,
/// looks like NULL, or contains whitespace, braces, commas, quotes
/// or backslashes).
fn format_pg_array_literal(elements: &[Option<String>]) -> Option<String> {
    let mut out = String::from("{");
    for (i, elem) in elements.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match elem {
            None => out.push_str("NULL"),
            Some(s) => {
                let needs_quote = s.is_empty()
                    || s.eq_ignore_ascii_case("null")
                    || s.bytes().any(|b| {
                        b.is_ascii_whitespace() || matches!(b, b'{' | b'}' | b',' | b'"' | b'\\')
                    });
                if needs_quote {
                    out.push('"');
                    for ch in s.chars() {
                        if ch == '"' || ch == '\\' {
                            out.push('\\');
                        }
                        out.push(ch);
                    }
                    out.push('"');
                } else {
                    out.push_str(s);
                }
            }
        }
    }
    out.push('}');
    Some(out)
}

/// Format one scalar as an array element of type `elem_ty`, casting
/// from its own type first (temporal elements render in their
/// PostgreSQL forms: DATE `YYYY-MM-DD`, TIME `HH:MM:SS`, TIMESTAMPTZ
/// in the session zone, INTERVAL via the PostgreSQL interval text).
fn format_array_element_text(
    s: ScalarRef<'_>,
    source_ty: SqlType,
    elem_ty: SqlType,
    dict: &SymSnapshot,
) -> Result<String> {
    if s.is_null() {
        return Err(Error::TypeError("NULL array element".into()));
    }
    let v = cast_expr_scalar(s, source_ty, elem_ty, dict)?;
    Ok(match (&v, elem_ty) {
        (Value::Date(ns), _) | (Value::Timestamp(ns), SqlType::Date) => format_date_ns(*ns),
        (Value::Time(ns), _) | (Value::Timestamp(ns), SqlType::Time) => format_time_ns(*ns),
        (Value::TimestampTz(ns), _) => format_timestamptz_ns(*ns, tz::current_zone()),
        (Value::Timestamp(ns), SqlType::TimestampTz) => {
            format_timestamptz_ns(*ns, tz::current_zone())
        }
        (Value::Timestamp(ns), _) => format_timestamp_ns(*ns),
        (Value::Interval(iv), _) => tz::format_interval_pg(*iv),
        (Value::Text(t), _) => t.clone(),
        _ => v.to_text().unwrap_or_default(),
    })
}

/// Cast every element of an array-literal text to `elem_ty` and
/// re-render it canonically (the runtime side of `text::elem[]` and
/// of bare whole-array parameters).
fn cast_array_literal_text(text: &str, elem_ty: SqlType, dict: &SymSnapshot) -> Result<String> {
    let elements = parse_pg_array_literal(text)?;
    let mut rendered: Vec<Option<String>> = Vec::with_capacity(elements.len());
    for elem in elements {
        match elem {
            None => rendered.push(None),
            Some(t) => {
                let s = ScalarRef::Text(&t);
                rendered.push(Some(format_array_element_text(
                    s,
                    SqlType::Text,
                    elem_ty,
                    dict,
                )?));
            }
        }
    }
    format_pg_array_literal(&rendered)
        .ok_or_else(|| Error::TypeError("cannot render array literal".into()))
}

/// Cast a scalar to `target`, using the source expression's type to keep
/// DATE's calendar-day text rendering. DATE values travel through the
/// type-erased evaluator as midnight `ScalarRef::Timestamp`, so `cast_scalar`
/// alone cannot tell `date::text` from `timestamp::text`; the planner's
/// source type is the only place that distinction survives.
fn cast_expr_scalar(
    s: ScalarRef<'_>,
    source: SqlType,
    target: SqlType,
    dict: &SymSnapshot,
) -> Result<Value> {
    if source == SqlType::Real && matches!(target, SqlType::Text | SqlType::Symbol) {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Float(f) => Ok(Value::Text(format_real(f as f32))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Date
        && matches!(
            target,
            SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _)
        )
    {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Text(format_date_ns(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    // TIME / TIMESTAMPTZ travel as Timestamp scalars; the source type
    // decides the conversion (session-zone wall clock for TIMESTAMPTZ).
    if matches!(
        target,
        SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _)
    ) {
        if source == SqlType::Time {
            return match s {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Timestamp(ns) => Ok(Value::Text(format_time_ns(ns))),
                _ => cast_scalar(s, target, dict),
            };
        }
        if source == SqlType::TimestampTz {
            return match s {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Timestamp(ns) => {
                    Ok(Value::Text(format_timestamptz_ns(ns, tz::current_zone())))
                }
                _ => cast_scalar(s, target, dict),
            };
        }
        if source == SqlType::Interval {
            return match s {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Interval(iv) => Ok(Value::Text(tz::format_interval_pg(iv))),
                _ => cast_scalar(s, target, dict),
            };
        }
    }
    // pg_cast allows time -> interval (implicit) and interval -> time
    // (assignment). TIME travels as a Timestamp scalar, so the source
    // type is the only place that distinction survives.
    if source == SqlType::Time && target == SqlType::Interval {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Interval(PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Interval && target == SqlType::Time {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Interval(iv) => Ok(Value::Time(iv.ns.rem_euclid(NS_PER_DAY))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::TimestampTz && target == SqlType::Timestamp {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Timestamp(tz::current_zone().utc_to_wall(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Timestamp && target == SqlType::TimestampTz {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::TimestampTz(tz::current_zone().wall_to_utc(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::TimestampTz && target == SqlType::Time {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Time(
                tz::current_zone().utc_to_wall(ns).rem_euclid(NS_PER_DAY),
            )),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::TimestampTz && target == SqlType::Date {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Date(start_of_day_ns(
                tz::current_zone().utc_to_wall(ns),
            ))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Time && target == SqlType::Text {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Text(format_time_ns(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    // DATE -> TIMESTAMPTZ: midnight of that calendar day read in the
    // session zone (PostgreSQL). The stored ns is the zoneless
    // midnight wall reading, so the zone conversion shifts it.
    if source == SqlType::Date && target == SqlType::TimestampTz {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::TimestampTz(tz::current_zone().wall_to_utc(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    // TIME -> TIMESTAMP / TIMESTAMPTZ / DATE: PostgreSQL anchors a
    // bare time at 2000-01-01.
    if source == SqlType::Time
        && matches!(
            target,
            SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
        )
    {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => {
                let anchor = days_from_civil(2000, 1, 1) * NS_PER_DAY;
                let wall = anchor.saturating_add(ns);
                Ok(match target {
                    SqlType::Timestamp => Value::Timestamp(wall),
                    SqlType::TimestampTz => {
                        Value::TimestampTz(tz::current_zone().wall_to_utc(wall))
                    }
                    _ => Value::Date(anchor),
                })
            }
            _ => cast_scalar(s, target, dict),
        };
    }
    cast_scalar(s, target, dict)
}

fn float_value(f: f64) -> Value {
    // Computed results carry genuine NaN (PostgreSQL semantics); only
    // storage slices use NaN as their NULL sentinel.
    Value::Float(f)
}

/// PostgreSQL `float8pl`-family overflow rule: a finite-input
/// operation whose result overflows to ±Inf is a `22003` error, not
/// an infinite result (infinities produced from infinite inputs
/// propagate normally).
pub(crate) fn check_float_overflow(out: f64, a: f64, b: f64) -> Result<f64> {
    if out.is_infinite() && a.is_finite() && b.is_finite() {
        Err(Error::Overflow("value out of range: overflow".into()))
    } else {
        Ok(out)
    }
}

/// PostgreSQL float division-by-zero rule (`22012`), with the
/// `NaN / 0 = NaN` exception (`float8div` checks `isnan(arg1)`
/// first). Applies to `/` and to the engine's float `%` extension.
pub(crate) fn check_float_divisor(a: f64, b: f64) -> Result<()> {
    if b == 0.0 && !a.is_nan() {
        Err(Error::DivisionByZero)
    } else {
        Ok(())
    }
}

/// PostgreSQL EXTRACT returns `numeric` whose display scale depends
/// on the field: epoch/second carry microsecond scale (6), millisecond
/// scale 3, microsecond is integral, and julian carries scale 28
/// (verified on a PostgreSQL 18 oracle, e.g. epoch ->
/// '1704067200.500000', millisecond -> '5500.000').
fn extract_decimal_from_f64(field: &str, f: f64) -> Decimal {
    let t = field.trim();
    let formatted = if t.eq_ignore_ascii_case("epoch")
        || t.eq_ignore_ascii_case("second")
        || t.eq_ignore_ascii_case("seconds")
    {
        Some(format!("{f:.6}"))
    } else if t.eq_ignore_ascii_case("millisecond") || t.eq_ignore_ascii_case("milliseconds") {
        Some(format!("{f:.3}"))
    } else if t.eq_ignore_ascii_case("microsecond") || t.eq_ignore_ascii_case("microseconds") {
        Some(format!("{f:.0}"))
    } else if t.eq_ignore_ascii_case("julian") {
        Some(format!("{f:.28}"))
    } else {
        None
    };
    match formatted {
        Some(s) => Decimal::parse(&s).unwrap_or_else(|_| Decimal::from_f64(f)),
        None => Decimal::from_f64(f),
    }
}

fn extract_value_from_f64(field: &str, f: f64) -> Value {
    if f.is_nan() {
        Value::Null
    } else {
        Value::Numeric(extract_decimal_from_f64(field, f))
    }
}

fn overflow_err(context: &str) -> Error {
    Error::Overflow(context.to_string())
}

/// Apply a binary operator to two scalars (shared by vector loops and
/// grouped evaluation).
pub fn apply_binary_scalar(
    op: BinaryOp,
    l: ScalarRef<'_>,
    r: ScalarRef<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    result_ty: SqlType,
    dict: &SymSnapshot,
) -> Result<Value> {
    match op {
        BinaryOp::And => {
            let a = scalar_as_bool(l);
            let b = scalar_as_bool(r);
            return Ok(match (a, b) {
                (Some(false), _) | (_, Some(false)) => Value::Bool(false),
                (Some(true), Some(true)) => Value::Bool(true),
                _ => Value::Null,
            });
        }
        BinaryOp::Or => {
            let a = scalar_as_bool(l);
            let b = scalar_as_bool(r);
            return Ok(match (a, b) {
                (Some(true), _) | (_, Some(true)) => Value::Bool(true),
                (Some(false), Some(false)) => Value::Bool(false),
                _ => Value::Null,
            });
        }
        BinaryOp::StringConcat => {
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            let left = scalar_to_text_string(l, dict).unwrap_or_default();
            let right = scalar_to_text_string(r, dict).unwrap_or_default();
            return Ok(Value::Text(format!("{left}{right}")));
        }
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::LtEq
        | BinaryOp::Gt
        | BinaryOp::GtEq => {
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            // Mixed TIMESTAMPTZ vs TIMESTAMP/DATE: PostgreSQL reads the
            // plain timestamp (or date midnight) in the session zone
            // before comparing instants.
            let mixed_zone = (left_ty == SqlType::TimestampTz
                && matches!(right_ty, SqlType::Timestamp | SqlType::Date))
                || (right_ty == SqlType::TimestampTz
                    && matches!(left_ty, SqlType::Timestamp | SqlType::Date));
            let ord = if mixed_zone {
                let zone = tz::current_zone();
                let conv = |s: ScalarRef<'_>, t: SqlType| -> Result<i64> {
                    let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                    Ok(if t == SqlType::TimestampTz {
                        ns
                    } else {
                        zone.wall_to_utc(ns)
                    })
                };
                conv(l, left_ty)?.cmp(&conv(r, right_ty)?)
            } else {
                match compare_scalars(l, r, dict)? {
                    Some(o) => o,
                    None => return Ok(Value::Null),
                }
            };
            let hit = match op {
                BinaryOp::Eq => ord == Ordering::Equal,
                BinaryOp::NotEq => ord != Ordering::Equal,
                BinaryOp::Lt => ord == Ordering::Less,
                BinaryOp::LtEq => ord != Ordering::Greater,
                BinaryOp::Gt => ord == Ordering::Greater,
                BinaryOp::GtEq => ord != Ordering::Less,
                _ => {
                    return Err(Error::TypeError(
                        "internal: non-comparison operator in comparison".into(),
                    ))
                }
            };
            return Ok(Value::Bool(hit));
        }
        BinaryOp::Plus
        | BinaryOp::Minus
        | BinaryOp::Multiply
        | BinaryOp::Divide
        | BinaryOp::Modulo => {}
    }
    // Arithmetic.
    if l.is_null() || r.is_null() {
        return Ok(Value::Null);
    }
    // Interval / TIME / TIMESTAMPTZ arithmetic (PostgreSQL rules).
    {
        let iv = |s: ScalarRef<'_>| -> Option<PgInterval> {
            match s {
                ScalarRef::Interval(v) => Some(v),
                _ => None,
            }
        };
        let ts_ns = |s: ScalarRef<'_>| -> Result<i64> {
            scalar_to_timestamp(s)?.ok_or_else(|| overflow_err("timestamp out of range"))
        };
        let cal_ty = |t: SqlType| {
            matches!(
                t,
                SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date | SqlType::Time
            )
        };
        // interval / interval -> double ratio (PostgreSQL 16 has
        // this operator).
        if op == BinaryOp::Divide {
            if let (Some(a), Some(b)) = (iv(l), iv(r)) {
                let total_us = |v: PgInterval| -> f64 {
                    let days = (v.months as i128)
                        .checked_mul(30)
                        .and_then(|m| m.checked_add(v.days as i128))
                        .unwrap_or(0);
                    (days as f64) * 86_400_000_000.0 + (v.ns as f64) / 1_000.0
                };
                let (ta, tb) = (total_us(a), total_us(b));
                if tb == 0.0 {
                    return Err(Error::DivisionByZero);
                }
                return Ok(Value::Float(ta / tb));
            }
        }
        // interval op interval / interval * number / number * interval.
        if result_ty == SqlType::Interval {
            if let (Some(a), Some(b)) = (iv(l), iv(r)) {
                return match op {
                    BinaryOp::Plus => a
                        .add(b)
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed")),
                    BinaryOp::Minus => a
                        .add(b.negated())
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed")),
                    _ => Err(Error::TypeError(format!(
                        "operator {op:?} is not defined for interval and interval"
                    ))),
                };
            }
            if let Some(a) = iv(l) {
                if matches!(op, BinaryOp::Multiply | BinaryOp::Divide) {
                    let f = scalar_as_f64(r)
                        .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
                    let f = if op == BinaryOp::Divide {
                        if f == 0.0 {
                            return Err(Error::DivisionByZero);
                        }
                        1.0 / f
                    } else {
                        f
                    };
                    return a
                        .scale(f)
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed"));
                }
            }
            if let Some(b) = iv(r) {
                if op == BinaryOp::Multiply {
                    let f = scalar_as_f64(l)
                        .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
                    return b
                        .scale(f)
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed"));
                }
            }
            // timestamp/timestamptz differences and time - time ->
            // interval (mixed plain/timestamptz reads the plain side
            // in the session zone, as PostgreSQL does).
            if op == BinaryOp::Minus
                && ((left_ty == SqlType::TimestampTz && right_ty == SqlType::TimestampTz)
                    || (left_ty == SqlType::Time && right_ty == SqlType::Time)
                    || (left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp)
                    || (matches!(left_ty, SqlType::Timestamp | SqlType::TimestampTz)
                        && matches!(right_ty, SqlType::Timestamp | SqlType::TimestampTz)
                        && (left_ty == SqlType::TimestampTz || right_ty == SqlType::TimestampTz)))
            {
                let zone = tz::current_zone();
                let conv = |s: ScalarRef<'_>, t: SqlType| -> Result<i64> {
                    let ns = ts_ns(s)?;
                    Ok(
                        if t == SqlType::Timestamp && left_ty == SqlType::TimestampTz
                            || t == SqlType::Timestamp && right_ty == SqlType::TimestampTz
                        {
                            zone.wall_to_utc(ns)
                        } else {
                            ns
                        },
                    )
                };
                let a = conv(l, left_ty)?;
                let b = conv(r, right_ty)?;
                return a
                    .checked_sub(b)
                    .map(|diff| {
                        // PostgreSQL splits timestamp differences into a
                        // trunc-toward-zero day count plus a same-sign
                        // time remainder; TIME differences (< 24h) stay a
                        // pure time field.
                        let (days, ns) = if left_ty == SqlType::Time {
                            (0, diff)
                        } else {
                            let d = diff / crate::sql::value::NS_PER_DAY;
                            (d, diff - d * crate::sql::value::NS_PER_DAY)
                        };
                        Value::Interval(PgInterval {
                            months: 0,
                            days,
                            ns,
                        })
                    })
                    .ok_or_else(|| overflow_err("interval overflowed"));
            }
            return Err(Error::TypeError(format!(
                "operator {op:?} is not defined for {left_ty} and {right_ty}"
            )));
        }
        // calendar +/- interval (either order for '+').
        if (cal_ty(left_ty) && iv(r).is_some()) || (cal_ty(right_ty) && iv(l).is_some()) {
            let (base_s, base_ty, interval, sign) = if iv(r).is_some() {
                (l, left_ty, iv(r).expect("interval"), 1i64)
            } else {
                (r, right_ty, iv(l).expect("interval"), 1i64)
            };
            if iv(l).is_some() && op == BinaryOp::Minus {
                return Err(Error::TypeError(
                    "operator is not defined for interval and a timestamp type".into(),
                ));
            }
            let iv = if op == BinaryOp::Minus && iv(r).is_some() {
                interval.negated()
            } else {
                let _ = sign;
                interval
            };
            let base = ts_ns(base_s)?;
            let zone = tz::current_zone();
            return match base_ty {
                SqlType::Timestamp => tz::add_interval_to_wall(base, iv).map(Value::Timestamp),
                SqlType::TimestampTz => {
                    tz::add_interval_to_instant(base, iv, zone).map(Value::TimestampTz)
                }
                SqlType::Date => {
                    // PostgreSQL date +/- interval yields a timestamp
                    // (time part kept), not a DATE.
                    tz::add_interval_to_wall(base, iv).map(Value::Timestamp)
                }
                SqlType::Time => Ok(Value::Time(tz::add_interval_to_time(base, iv))),
                _ => Err(Error::TypeError("internal: calendar operand".into())),
            };
        }
        // date +/- interval handled above; tstz must not fall into the
        // plain-timestamp block below with raw-ns semantics for
        // integer operands (no such PG operator) — planner refuses.
    }
    // Date arithmetic: +/- whole days keeps the midnight value (a DATE),
    // date - date yields an integer number of days. Timestamps carrying a
    // time-of-day never take this path: the planner refuses those operators.
    if left_ty == SqlType::Date || right_ty == SqlType::Date || result_ty == SqlType::Date {
        if left_ty == SqlType::Date && right_ty == SqlType::Date && op == BinaryOp::Minus {
            let a = match scalar_to_timestamp(l)? {
                Some(v) => v,
                None => return Ok(Value::Null),
            };
            let b = match scalar_to_timestamp(r)? {
                Some(v) => v,
                None => return Ok(Value::Null),
            };
            return date_diff_days(a, b).map(Value::Long);
        }
        if matches!(op, BinaryOp::Plus | BinaryOp::Minus) {
            let date_on_left = left_ty == SqlType::Date;
            let (base, delta) = if date_on_left { (l, r) } else { (r, l) };
            let base = match scalar_to_timestamp(base)? {
                Some(v) => v,
                None => return Ok(Value::Null),
            };
            let days = match delta {
                ScalarRef::Long(v) => v,
                ScalarRef::Null => return Ok(Value::Null),
                _ => {
                    return Err(Error::UndefinedFunction(format!(
                        "operator {op:?} is not defined for {left_ty} and {right_ty}"
                    )))
                }
            };
            // `date - integer` negates the day count; `integer + date`
            // is addition (the planner rejects `integer - date`).
            let days = if date_on_left && op == BinaryOp::Minus {
                days.checked_neg()
                    .ok_or_else(|| overflow_err("date arithmetic overflowed"))?
            } else {
                days
            };
            return date_add_days(base, days).map(Value::Date);
        }
        return Err(Error::UndefinedFunction(format!(
            "operator {op:?} is not defined for {left_ty} and {right_ty}"
        )));
    }
    // Timestamp arithmetic: ts +/- long -> ts; ts - ts -> long (ns diff).
    if result_ty == SqlType::Timestamp
        || (left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp)
    {
        if left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp && op == BinaryOp::Minus
        {
            let a = scalar_to_timestamp(l)?.unwrap_or(0);
            let b = scalar_to_timestamp(r)?.unwrap_or(0);
            return a
                .checked_sub(b)
                .map(Value::Long)
                .ok_or_else(|| overflow_err("timestamp difference overflowed"));
        }
        if left_ty == SqlType::Timestamp
            && right_ty.is_integer()
            && matches!(op, BinaryOp::Plus | BinaryOp::Minus)
        {
            let a = scalar_to_timestamp(l)?.unwrap_or(0);
            let b = scalar_as_i64(r).unwrap_or(0);
            let out = if op == BinaryOp::Plus {
                a.checked_add(b)
            } else {
                a.checked_sub(b)
            };
            // A result landing exactly on TIMESTAMP_NULL (i64::MIN)
            // would read back as SQL NULL; reject it as out of range.
            return out
                .filter(|v| *v != TIMESTAMP_NULL)
                .map(Value::Timestamp)
                .ok_or_else(|| overflow_err("timestamp arithmetic overflowed"));
        }
        if left_ty.is_integer() && right_ty == SqlType::Timestamp && op == BinaryOp::Plus {
            let a = scalar_as_i64(l).unwrap_or(0);
            let b = scalar_to_timestamp(r)?.unwrap_or(0);
            return a
                .checked_add(b)
                .filter(|v| *v != TIMESTAMP_NULL)
                .map(Value::Timestamp)
                .ok_or_else(|| overflow_err("timestamp arithmetic overflowed"));
        }
        return Err(Error::TypeError(format!(
            "operator {op:?} is not defined for timestamp operands"
        )));
    }
    if let SqlType::Numeric(tm) = result_ty {
        // Exact decimal arithmetic (§8.3): PG scale rules live in
        // `Decimal` (add/sub/rem dscale = max, mul dscale = sum,
        // div = `select_div_scale`); the result typmod computed by
        // the planner is then applied (round + precision check).
        let a = scalar_decimal_required(l)?;
        let b = scalar_decimal_required(r)?;
        let out = match op {
            BinaryOp::Plus => a.add(&b)?,
            BinaryOp::Minus => a.sub(&b)?,
            BinaryOp::Multiply => a.mul(&b)?,
            BinaryOp::Divide => a.div(&b)?,
            BinaryOp::Modulo => a.rem(&b)?,
            _ => {
                return Err(Error::TypeError(
                    "internal: non-arithmetic operator in arithmetic".into(),
                ))
            }
        };
        let applied = out.apply_precision_scale(
            crate::types::numeric_precision(tm),
            crate::types::numeric_scale(tm),
        )?;
        return Ok(Value::Numeric(applied));
    }
    if result_ty == SqlType::Real {
        // Real arithmetic: compute in f64, round the result to f32
        // once (identical rounding in the typed kernel avoids
        // scalar/kernel divergence). Computed NaN is a genuine
        // value; finite overflow (f64 or f32 range) is `22003`.
        let a = scalar_as_f64(l)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        let b = scalar_as_f64(r)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
            check_float_divisor(a, b)?;
        }
        let out = match op {
            BinaryOp::Plus => a + b,
            BinaryOp::Minus => a - b,
            BinaryOp::Multiply => a * b,
            BinaryOp::Divide => a / b,
            BinaryOp::Modulo => a % b,
            _ => {
                return Err(Error::TypeError(
                    "internal: non-arithmetic operator in arithmetic".into(),
                ))
            }
        };
        let out32 = out as f32;
        if a.is_finite() && b.is_finite() && out32.is_infinite() {
            return Err(Error::Overflow("value out of range: overflow".into()));
        }
        return Ok(Value::Float(f64::from(out32)));
    }
    if result_ty == SqlType::Float {
        let a = scalar_as_f64(l)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        let b = scalar_as_f64(r)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
            check_float_divisor(a, b)?;
        }
        let out = match op {
            BinaryOp::Plus => a + b,
            BinaryOp::Minus => a - b,
            BinaryOp::Multiply => a * b,
            BinaryOp::Divide => a / b, // x/0 is a 22012 error (above), not ±Inf
            BinaryOp::Modulo => a % b,
            _ => {
                return Err(Error::TypeError(
                    "internal: non-arithmetic operator in arithmetic".into(),
                ))
            }
        };
        return Ok(float_value(check_float_overflow(out, a, b)?));
    }
    // Integer arithmetic (checked; division by zero is an error).
    let a = scalar_as_i64(l).ok_or_else(|| Error::TypeError("expected a long operand".into()))?;
    let b = scalar_as_i64(r).ok_or_else(|| Error::TypeError("expected a long operand".into()))?;
    let out = match op {
        BinaryOp::Plus => a.checked_add(b),
        BinaryOp::Minus => a.checked_sub(b),
        BinaryOp::Multiply => a.checked_mul(b),
        BinaryOp::Divide => {
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            a.checked_div(b)
        }
        BinaryOp::Modulo => {
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            a.checked_rem(b)
        }
        _ => {
            return Err(Error::TypeError(
                "internal: non-arithmetic operator in arithmetic".into(),
            ))
        }
    };
    let v = out.ok_or_else(|| overflow_err("integer arithmetic overflowed"))?;
    // Width check for integer/real-promoted results: an Int result
    // (e.g. `int4 + int4`, `smallint + smallint`) is checked in i32
    // and overflows as `22003` ("integer out of range"), exactly like
    // PG. Long results keep the i64 checked-arithmetic error above.
    match result_ty {
        SqlType::Int => Ok(Value::Long(i64::from(checked_int(v)?))),
        SqlType::Short => Ok(Value::Long(i64::from(checked_short(v)?))),
        _ => Ok(Value::Long(v)),
    }
}

/// Apply a unary operator to a scalar.
pub fn apply_unary_scalar(op: UnaryOp, s: ScalarRef<'_>) -> Result<Value> {
    match op {
        UnaryOp::Not => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Bool(b) => Ok(Value::Bool(!b)),
            _ => Err(Error::TypeError(format!(
                "NOT requires a boolean operand, got {}",
                scalar_kind(s)
            ))),
        },
        UnaryOp::Plus => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Interval(iv) => Ok(Value::Interval(iv)),
            ScalarRef::Long(v) => Ok(Value::Long(v)),
            ScalarRef::Float(f) => Ok(float_value(f)),
            s if scalar_is_decimal_family(s) => Ok(Value::Numeric(scalar_decimal_required(s)?)),
            _ => Err(Error::TypeError(format!(
                "unary + requires a numeric operand, got {}",
                scalar_kind(s)
            ))),
        },
        UnaryOp::Minus => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Interval(iv) => Ok(Value::Interval(iv.negated())),
            ScalarRef::Long(v) => v
                .checked_neg()
                .map(Value::Long)
                .ok_or_else(|| overflow_err("negation of the minimum long overflowed")),
            ScalarRef::Float(f) => Ok(float_value(-f)),
            s if scalar_is_decimal_family(s) => {
                Ok(Value::Numeric(scalar_decimal_required(s)?.negated()))
            }
            _ => Err(Error::TypeError(format!(
                "unary - requires a numeric operand, got {}",
                scalar_kind(s)
            ))),
        },
    }
}

thread_local! {
    static REGEX_CACHE: std::cell::RefCell<std::collections::HashMap<(String, bool), std::sync::Arc<regex::Regex>>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

fn regex_is_match(pattern: &str, case_insensitive: bool, text: &str) -> Result<bool> {
    let key = (pattern.to_string(), case_insensitive);
    let re = REGEX_CACHE.with(|cache| -> Result<std::sync::Arc<regex::Regex>> {
        if let Some(existing) = cache.borrow().get(&key) {
            return Ok(std::sync::Arc::clone(existing));
        }
        let pat = if case_insensitive {
            format!("(?i){pattern}")
        } else {
            pattern.to_string()
        };
        let compiled = regex::Regex::new(&pat).map_err(|e| {
            Error::TypeError(format!("invalid regular expression {pattern:?}: {e}"))
        })?;
        let arc = std::sync::Arc::new(compiled);
        cache.borrow_mut().insert(key, std::sync::Arc::clone(&arc));
        Ok(arc)
    })?;
    Ok(re.is_match(text))
}

/// PG type name for common catalog OIDs (used by `format_type`).
pub fn format_type_name(oid: i64) -> String {
    match oid {
        16 => "boolean".into(),
        20 => "bigint".into(),
        21 => "smallint".into(),
        23 => "integer".into(),
        25 => "text".into(),
        700 => "real".into(),
        701 => "double precision".into(),
        1042 => "character".into(),
        1043 => "character varying".into(),
        1114 => "timestamp without time zone".into(),
        1184 => "timestamp with time zone".into(),
        19 => "name".into(),
        26 => "oid".into(),
        2950 => "uuid".into(),
        2205 => "regclass".into(),
        1700 => "numeric".into(),
        1082 => "date".into(),
        114 => "json".into(),
        3802 => "jsonb".into(),
        1083 => "time without time zone".into(),
        1266 => "time with time zone".into(),
        1115 => "timestamp without time zone[]".into(),
        1182 => "date[]".into(),
        1183 => "time without time zone[]".into(),
        1185 => "timestamp with time zone[]".into(),
        1186 => "interval".into(),
        1187 => "interval[]".into(),
        1231 => "numeric[]".into(),
        2951 => "uuid[]".into(),
        199 => "json[]".into(),
        3807 => "jsonb[]".into(),
        22 => "int2vector".into(),
        30 => "oidvector".into(),
        1006 => "int2vector[]".into(),
        1013 => "oidvector[]".into(),
        18 => "\"char\"".into(),
        1002 => "\"char\"[]".into(),
        1041 => "inet[]".into(),
        2210 => "regclass[]".into(),
        24 => "regproc".into(),
        2206 => "regtype".into(),
        1000 => "boolean[]".into(),
        1005 => "smallint[]".into(),
        1007 => "integer[]".into(),
        1016 => "bigint[]".into(),
        1021 => "real[]".into(),
        1022 => "double precision[]".into(),
        1009 => "text[]".into(),
        1014 => "character[]".into(),
        1015 => "character varying[]".into(),
        1028 => "oid[]".into(),
        1003 => "name[]".into(),
        0 => "unknown".into(),
        other => match crate::types::pg_array_elem_name(other as u32) {
            Some(elem) => format!("{elem}[]"),
            None => format!("oid {other}"),
        },
    }
}

#[cfg(test)]
mod catalog_type_name_tests {
    use super::*;

    #[test]
    fn type_name_to_oid_common_and_unknown() {
        assert_eq!(type_name_to_oid("text"), Some(25));
        assert_eq!(type_name_to_oid("int4"), Some(23));
        assert_eq!(type_name_to_oid("TIMESTAMP"), Some(1114));
        assert_eq!(type_name_to_oid("pg_catalog.varchar"), Some(1043));
        assert_eq!(type_name_to_oid("no_such_type"), None);
    }

    #[test]
    fn format_type_with_numeric_typmod() {
        let tm = crate::types::encode_numeric_typmod(10, 2);
        assert_eq!(
            format_type_with_typmod(1700, i64::from(tm)),
            "numeric(10,2)"
        );
        let tm0 = crate::types::encode_numeric_typmod(8, 0);
        assert_eq!(format_type_with_typmod(1700, i64::from(tm0)), "numeric(8)");
        assert_eq!(format_type_with_typmod(1700, -1), "numeric");
    }
}

/// `format_type(oid, typmod)` with PostgreSQL typmod formatting. Only the
/// types that carry a meaningful typmod in the catalog are special-cased;
/// everything else falls back to the plain type name.
pub fn format_type_with_typmod(oid: i64, typmod: i64) -> String {
    if typmod < 0 {
        return format_type_name(oid);
    }
    let tm = typmod as i32;
    match oid {
        1700 => {
            let p = crate::types::numeric_precision(tm);
            let s = crate::types::numeric_scale(tm);
            match p {
                None => "numeric".into(),
                Some(p) if s == 0 => format!("numeric({p})"),
                Some(p) => format!("numeric({p},{s})"),
            }
        }
        1043 => format!("character varying({})", typmod - 4),
        1042 => format!("character({})", typmod - 4),
        1083 => format!("time({typmod}) without time zone"),
        1114 => format!("timestamp({typmod}) without time zone"),
        1184 => format!("timestamp({typmod}) with time zone"),
        1266 => format!("time({typmod}) with time zone"),
        _ => format_type_name(oid),
    }
}

/// Reverse of [`format_type_name`] for `to_regtype(name)`: resolve a
/// PostgreSQL type name (as sent by client type-introspection queries such
/// as psycopg/SQLAlchemy's) to its catalog OID. Names are matched case
/// insensitively and with surrounding whitespace/quotes trimmed, accepting
/// both SQL spellings (`integer`, `character varying`) and pg aliases
/// (`int4`, `varchar`). Unknown names resolve to `NULL`, as PostgreSQL's
/// `to_regtype` does for a name that does not exist.
pub fn type_name_to_oid(name: &str) -> Option<i64> {
    let n = name.trim().trim_matches('"').trim().to_ascii_lowercase();
    // Normalise simple typmod suffixes (e.g. `varchar(10)`, `numeric(8,2)`).
    let head = match n.find('(') {
        Some(p) => n[..p].trim_end(),
        None => n.as_str(),
    };
    let oid = match head {
        "bool" | "boolean" => 16,
        "char" | "\"char\"" => 18,
        "name" => 19,
        "int2" | "smallint" | "smallserial" => 21,
        "xid" => 28,
        "int2vector" => 22,
        "int4" | "int" | "integer" | "serial" | "serial4" => 23,
        "oid" => 26,
        "oidvector" => 30,
        "text" => 25,
        "tid" => 27,
        "cid" => 29,
        "json" => 114,
        "point" => 600,
        "float4" | "real" => 700,
        "float8" | "double precision" | "double" | "float" => 701,
        "unknown" => 705,
        "circle" => 718,
        "money" => 790,
        "macaddr" => 829,
        "inet" => 869,
        "cidr" => 650,
        "bpchar" | "character" => 1042,
        "varchar" | "character varying" => 1043,
        "date" => 1082,
        "time" | "time without time zone" => 1083,
        "timestamp" | "timestamp without time zone" => 1114,
        "timestamptz" | "timestamp with time zone" => 1184,
        "interval" => 1186,
        "numeric" | "decimal" | "dec" => 1700,
        "uuid" | "guid" => 2950,
        "jsonb" => 3802,
        "int8" | "bigint" | "bigserial" => 20,
        "int2[]" | "smallint[]" => 1005,
        "int4[]" | "integer[]" => 1007,
        "oid[]" => 1028,
        "text[]" => 1009,
        "bool[]" | "boolean[]" => 1000,
        "int8[]" | "bigint[]" => 1016,
        "float4[]" | "real[]" => 1021,
        "float8[]" | "double precision[]" => 1022,
        "varchar[]" | "character varying[]" => 1015,
        "regclass" => 2205,
        "regtype" => 2206,
        "regproc" => 24,
        _ => {
            // `pg_catalog.<name>` and any remaining alias: try stripping a
            // schema prefix once more before giving up.
            let tail = head.rsplit('.').next().unwrap_or(head).trim();
            if tail != head {
                return type_name_to_oid(tail);
            }
            return None;
        }
    };
    Some(oid)
}

fn pg_size_pretty(mut v: i64) -> String {
    let neg = v < 0;
    let mut n = (v as i128).unsigned_abs();
    const UNITS: [&str; 6] = ["bytes", "kB", "MB", "GB", "TB", "PB"];
    let mut i = 0usize;
    while n >= 10240 && i < UNITS.len() - 1 {
        n = (n + 512) / 1024;
        i += 1;
    }
    if neg {
        v = -1;
    }
    let _ = v;
    format!("{n} {}", UNITS[i.min(UNITS.len() - 1)])
}

// Values installed by `set_config(name, value, is_local)` live in the
// per-session store (`super::session_guc`, #176): keyed by session id
// on the engine and entered thread-locally per statement, so they no
// longer survive DISCARD ALL or leak across connections sharing a
// worker thread. Consulted before the built-in defaults below.

/// The attnum-th (1-based) column/expression of the index whose
/// canonical definition SQL is `def`
/// ("CREATE [UNIQUE] INDEX... ({cols})"), for
/// `pg_get_indexdef(oid, attnum)` — PostgreSQL returns just the
/// indexed column/expression there, not the full CREATE INDEX
/// text (pgjdbc's getIndexInfo on pre-17 servers reads
/// COLUMN_NAME from this form). Top-level comma split with
/// parenthesis/quote awareness; `None` when out of range.
fn index_column_at(def: &str, attnum: usize) -> Option<String> {
    let open = def.find('(')?;
    let close = def.rfind(')')?;
    if close <= open || attnum == 0 {
        return None;
    }
    let inner = &def[open + 1..close];
    let bytes = inner.as_bytes();
    let mut depth = 0i32;
    let mut in_str = false;
    let mut in_ident = false;
    let mut start = 0usize;
    let mut col = 1usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        if in_str {
            if c == b'\'' {
                in_str = false;
            }
        } else if in_ident {
            if c == b'"' {
                in_ident = false;
            }
        } else {
            match c {
                b'\'' => in_str = true,
                b'"' => in_ident = true,
                b'(' => depth += 1,
                b')' => depth -= 1,
                b',' if depth == 0 => {
                    if col == attnum {
                        return Some(inner[start..i].trim().to_string());
                    }
                    col += 1;
                    start = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    if col == attnum {
        Some(inner[start..].trim().to_string())
    } else {
        None
    }
}

/// Bare-column form of one `pg_get_indexdef(oid, attnum)` item:
/// PostgreSQL returns the deparsed column/expression without the
/// index direction (`"a" DESC` -> `a`), and pgjdbc surfaces this
/// text as COLUMN_NAME. Trailing ASC/DESC and NULLS FIRST/LAST
/// modifiers are stripped; a simply-quoted lowercase identifier
/// loses its quotes.
fn pg_index_column_text(item: &str) -> String {
    let mut s = item.trim();
    loop {
        let upper = s.to_ascii_uppercase();
        let stripped = [" NULLS FIRST", " NULLS LAST", " DESC", " ASC"]
            .iter()
            .find_map(|suf| upper.strip_suffix(suf).map(|_| s.len() - suf.len()));
        match stripped {
            Some(cut) => s = s[..cut].trim_end(),
            None => break,
        }
    }
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        let inner = &s[1..s.len() - 1];
        let simple = !inner.is_empty()
            && inner.chars().enumerate().all(|(i, c)| {
                c.is_ascii_lowercase() || c == '_' || (i > 0 && (c.is_ascii_digit() || c == '$'))
            });
        if simple {
            return inner.to_string();
        }
    }
    s.to_string()
}

pub(crate) fn session_setting_value(key: &str) -> String {
    let normalised = key.to_ascii_lowercase();
    let normalised = normalised.trim().to_string();
    // `is_superuser` is a read-only GUC PostgreSQL maintains from
    // the session's current user (frozen at identity switches):
    // never honour a set_config-installed value for it.
    if normalised == "is_superuser" {
        return if super::roles::current_identity().guc_superuser {
            "on".into()
        } else {
            "off".into()
        };
    }
    if let Some(v) = super::session_guc::current_value(&normalised) {
        return v;
    }
    match normalised.as_str() {
        "server_version" => "16.0 (esuyo-tsdb 0.1)".into(),
        "server_encoding" | "client_encoding" => "UTF8".into(),
        "datestyle" => tz::current_datestyle(),
        "intervalstyle" => tz::current_interval_style().canonical().to_string(),
        "timezone" => tz::current_zone_name(),
        "integer_datetimes" => "on".into(),
        "standard_conforming_strings" => "on".into(),
        "search_path" => "\"$user\", public".into(),
        "is_superuser" => "on".into(),
        "transaction_isolation" | "default_transaction_isolation" => "read committed".into(),
        "bytea_output" => "hex".into(),
        "server_version_num" => "160000".into(),
        "max_index_keys" => "32".into(),
        _ => String::new(),
    }
}

/// Parse one array operand of `||`/`array_cat`/`array_append`/
/// `array_prepend`: SQL NULL maps to `None`; malformed text is the
/// PostgreSQL 22P02 invalid-text-representation error.
fn array_node_arg(
    s: ScalarRef<'_>,
    dict: &SymSnapshot,
) -> Result<Option<super::array_value::Node>> {
    if s.is_null() {
        return Ok(None);
    }
    let Some(text) = scalar_to_text_string(s, dict) else {
        return Ok(None);
    };
    super::array_value::parse_nested(&text)
        .map(Some)
        .ok_or_else(|| Error::TypeError(format!("invalid array literal: {text:?}")))
}

/// Render one element operand for append/prepend: cast to the unified
/// element type (canonical PostgreSQL element text); SQL NULL stays a
/// NULL element.
fn array_elem_leaf(
    s: ScalarRef<'_>,
    source_ty: SqlType,
    elem_ty: SqlType,
    dict: &SymSnapshot,
) -> Result<Option<String>> {
    if s.is_null() {
        return Ok(None);
    }
    Ok(Some(format_array_element_text(
        s, source_ty, elem_ty, dict,
    )?))
}

/// Scalar element type of a planned array result type.
fn array_result_elem_ty(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Array(oid) => SqlType::from_array_oid(oid).unwrap_or(SqlType::Text),
        _ => SqlType::Text,
    }
}

/// Apply a scalar function to scalar arguments (shared by vector loops
/// and grouped evaluation). `now_ns` is the query's `now()` timestamp.
pub fn apply_function_scalar(
    name: &str,
    args: &[ScalarRef<'_>],
    arg_tys: &[SqlType],
    ty: SqlType,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Value> {
    match name {
        "now" => Ok(Value::Timestamp(now_ns)),
        // `ARRAY[...]` constructor (planned under this synthetic
        // name): elements are cast to the array's element type and
        // rendered as a PostgreSQL array literal.
        "__array_elem" => {
            // Runtime element access for catalog array/vector columns
            // 1-based index, NULL when out of range or the
            // index/array is NULL. Vector columns like int2vector/oidvector
            // are stored space-separated (`1 2`); true arrays use braces.
            let root_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let idx_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if root_arg.is_null() || idx_arg.is_null() {
                return Ok(Value::Null);
            }
            let idx = match scalar_as_i64(idx_arg) {
                Some(i) if i >= 1 => i,
                _ => return Ok(Value::Null),
            };
            let Some(text) = scalar_to_text_string(root_arg, dict) else {
                return Ok(Value::Null);
            };
            let trimmed = text.trim();
            let elems: Vec<Option<String>> = if trimmed.starts_with('{') {
                parse_pg_array_literal(trimmed)?
            } else {
                trimmed
                    .split_whitespace()
                    .map(|tok| Some(tok.to_string()))
                    .collect()
            };
            match elems.get((idx - 1) as usize) {
                Some(Some(s)) => match s.trim().parse::<i64>() {
                    Ok(v) => Ok(Value::Long(v)),
                    Err(_) => Ok(Value::Text(s.clone())),
                },
                _ => Ok(Value::Null),
            }
        }
        "__expandarray_record" => {
            // pgjdbc's bare `_pg_expandarray(key)` projection:
            // render the `(value, ordinality)` record from the two joined
            // catalog columns.
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let n = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let xs = scalar_to_text_string(x, dict).unwrap_or_default();
            let ns = scalar_to_text_string(n, dict).unwrap_or_default();
            Ok(Value::Text(format!("({xs},{ns})")))
        }
        "__array_ctor" => {
            let elem_ty = match ty {
                SqlType::Array(oid) => SqlType::from_array_oid(oid)
                    .ok_or_else(|| Error::Unsupported(format!("array OID {oid} unsupported")))?,
                _ => SqlType::Text,
            };
            // Multi-dimensional constructor (`ARRAY[[1,2],[3,4]]`):
            // inner ARRAY elements are spliced as sublists instead of
            // being quoted as scalar element texts.
            if arg_tys.iter().any(|t| matches!(t, SqlType::Array(_))) {
                let mut children: Vec<super::array_value::Node> = Vec::with_capacity(args.len());
                for (i, a) in args.iter().enumerate() {
                    let src = arg_tys.get(i).copied().unwrap_or(SqlType::Null);
                    if a.is_null() {
                        children.push(super::array_value::Node::Leaf(None));
                    } else if matches!(src, SqlType::Array(_)) {
                        let text = scalar_to_text_string(*a, dict).ok_or_else(|| {
                            Error::TypeError("invalid array literal: null".to_string())
                        })?;
                        children.push(super::array_value::require_nested(&text, "__array_ctor")?);
                    } else {
                        children.push(super::array_value::Node::Leaf(Some(
                            format_array_element_text(*a, src, elem_ty, dict)?,
                        )));
                    }
                }
                let mut slice_shape: Option<Vec<usize>> = None;
                for child in &children {
                    match child {
                        super::array_value::Node::List(_) => {
                            let shape =
                                super::array_value::uniform_shape(child).ok_or_else(|| {
                                    Error::TypeError(
                                        "multidimensional arrays must have matching dimensions"
                                            .to_string(),
                                    )
                                })?;
                            match &slice_shape {
                                None => slice_shape = Some(shape),
                                Some(prev) if *prev == shape => {}
                                Some(_) => {
                                    return Err(Error::TypeError(
                                        "multidimensional arrays must have matching dimensions"
                                            .to_string(),
                                    ));
                                }
                            }
                        }
                        super::array_value::Node::Leaf(Some(_)) => {
                            if slice_shape.is_some() {
                                return Err(Error::TypeError(
                                    "multidimensional arrays must have matching dimensions"
                                        .to_string(),
                                ));
                            }
                        }
                        super::array_value::Node::Leaf(None) => {}
                    }
                }
                // A scalar element before any slice was collected
                // above is only an error if a slice appears later.
                if children
                    .iter()
                    .any(|c| matches!(c, super::array_value::Node::List(_)))
                    && children
                        .iter()
                        .any(|c| matches!(c, super::array_value::Node::Leaf(Some(_))))
                {
                    return Err(Error::TypeError(
                        "multidimensional arrays must have matching dimensions".to_string(),
                    ));
                }
                return Ok(Value::Text(super::array_value::format_nested(
                    &super::array_value::Node::List(children),
                )));
            }
            let mut rendered: Vec<Option<String>> = Vec::with_capacity(args.len());
            for (i, a) in args.iter().enumerate() {
                if a.is_null() {
                    rendered.push(None);
                } else {
                    let src = arg_tys.get(i).copied().unwrap_or(SqlType::Null);
                    rendered.push(Some(format_array_element_text(*a, src, elem_ty, dict)?));
                }
            }
            Ok(Value::Text(format_pg_array_literal(&rendered).ok_or_else(
                || Error::TypeError("cannot render array literal".into()),
            )?))
        }
        // PostgreSQL client-introspection helpers. They are additive
        // match arms: no existing function evaluation is changed.
        "chr" => match args.first().copied().unwrap_or(ScalarRef::Null) {
            ScalarRef::Null => Ok(Value::Null),
            s => {
                let n = scalar_as_i64(s).ok_or_else(|| {
                    Error::TypeError(format!("chr requires an integer, got {}", scalar_kind(s)))
                })?;
                if n == 0 {
                    return Err(Error::TypeError("chr(0) is not permitted".into()));
                }
                let code = u32::try_from(n)
                    .ok()
                    .and_then(char::from_u32)
                    .ok_or_else(|| Error::TypeError(format!("chr({n}) is out of range")))?;
                Ok(Value::Text(code.to_string()))
            }
        },
        "ascii" => match args.first().copied().unwrap_or(ScalarRef::Null) {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Text(t) => Ok(Value::Long(t.chars().next().map_or(0, |c| c as u64 as i64))),
            ScalarRef::Symbol(idx) => Ok(Value::Long(
                dict.get(idx)
                    .and_then(|t| t.chars().next())
                    .map_or(0, |c| c as u64 as i64),
            )),
            other => Err(Error::TypeError(format!(
                "ascii requires text, got {}",
                scalar_kind(other)
            ))),
        },
        "pg_typeof" => {
            // Report the PostgreSQL spelling of the argument's runtime
            // kind. Integer literals are i64 in this engine, hence
            // `bigint` (truthful for the value actually stored). DATE
            // values share their i64 storage with TIMESTAMP, so the
            // runtime kind cannot tell them apart: use the planned type
            // for that case (make_date and ::date must report `date`).
            if matches!(arg_tys.first().copied(), Some(SqlType::Date)) {
                return Ok(Value::Text("date".to_string()));
            }
            let name = match args.first().copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => "unknown",
                ScalarRef::Bool(_) => "boolean",
                ScalarRef::Long(_) => "bigint",
                ScalarRef::Float(_) => "double precision",
                ScalarRef::Timestamp(_) => "timestamp without time zone",
                ScalarRef::Interval(_) => "interval",
                ScalarRef::Text(_) | ScalarRef::Symbol(_) => "text",
                ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_) => {
                    "numeric"
                }
                ScalarRef::Uuid(_) => "uuid",
            };
            Ok(Value::Text(name.to_string()))
        }
        "pg_is_in_recovery" => Ok(Value::Bool(crate::sql::pg_funcs::in_recovery())),
        "txid_current" | "pg_current_xact_id" => {
            Ok(Value::Long(crate::sql::pg_funcs::next_xact_id()))
        }
        "pg_postmaster_start_time" => {
            Ok(Value::Timestamp(crate::sql::pg_funcs::postmaster_start_ns()))
        }
        "gen_random_uuid" | "gen_random_guid" => crate::uuid::Uuid::gen_random().map(Value::Uuid),
        "abs" => match args.first().copied().unwrap_or(ScalarRef::Null) {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Long(v) => {
                // PG abs() at the argument width: abs(int2/int4 min)
                // is out of range at that width (22003).
                match arg_tys.first().copied() {
                    Some(SqlType::Short) if v == i64::from(i16::MIN) => {
                        return Err(Error::Overflow("smallint out of range".into()))
                    }
                    Some(SqlType::Int) if v == i64::from(i32::MIN) => {
                        return Err(Error::Overflow("integer out of range".into()))
                    }
                    _ => {}
                }
                v.checked_abs()
                    .map(Value::Long)
                    .ok_or_else(|| overflow_err("abs of the minimum long overflowed"))
            }
            ScalarRef::Float(f) => Ok(float_value(f.abs())),
            // N5: decimal literals arrive as `ScalarRef::Decimal`; PG's
            // `abs(numeric)` returns numeric, so keep the exact value.
            s if scalar_is_decimal_family(s) => {
                Ok(Value::Numeric(scalar_decimal_required(s)?.abs()))
            }
            other => Err(Error::TypeError(format!(
                "abs requires a numeric argument, got {}",
                scalar_kind(other)
            ))),
        },
        "round" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let digits = match args.get(1).copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => {
                    if args.len() > 1 {
                        return Ok(Value::Null);
                    }
                    0i64
                }
                ScalarRef::Long(d) => d,
                _ => return Err(Error::TypeError("round digits must be a long".into())),
            };
            if matches!(ty, SqlType::Float | SqlType::Real) {
                let xf = scalar_as_f64(x)
                    .ok_or_else(|| Error::TypeError("round requires a numeric argument".into()))?;
                let d = digits.clamp(-30, 30) as i32;
                let factor = 10f64.powi(d);
                // PostgreSQL `round(float8)` uses `rint` (ties to
                // even), matching the float->int cast rule in
                // `float_to_i64_round`; the long path below keeps
                // ties-away-from-zero like PG `round(numeric,...)`.
                Ok(float_value((xf * factor).round_ties_even() / factor))
            } else if matches!(ty, SqlType::Numeric(_)) || scalar_is_decimal_family(x) {
                // PG `round(numeric[, s])` rounds half away from zero.
                let d = scalar_decimal_required(x)?;
                let scale = digits.clamp(-1000, 1000) as i32;
                Ok(Value::Numeric(d.round(scale)))
            } else {
                let xi = scalar_as_i64(x)
                    .ok_or_else(|| Error::TypeError("round requires a long argument".into()))?;
                if digits >= 0 {
                    Ok(Value::Long(xi))
                } else {
                    let xf = xi as f64;
                    let d = digits.clamp(-30, 0) as i32;
                    let factor = 10f64.powi(d);
                    Ok(Value::Long(float_to_i64_trunc(
                        (xf * factor).round() / factor,
                    )?))
                }
            }
        }
        "floor" | "ceil" | "ceiling" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            if matches!(ty, SqlType::Float | SqlType::Real) {
                let xf = scalar_as_f64(x).ok_or_else(|| {
                    Error::TypeError("floor/ceil require a numeric argument".into())
                })?;
                Ok(float_value(if name == "floor" {
                    xf.floor()
                } else {
                    xf.ceil()
                }))
            } else if matches!(ty, SqlType::Numeric(_)) || scalar_is_decimal_family(x) {
                // PG `floor(numeric)`/`ceil(numeric)` return numeric.
                // Truncating toward zero then adjust by one for the
                // non-integral negative case (toward -inf / +inf).
                let d = scalar_decimal_required(x)?;
                let t = d.trunc(0);
                let inexact = d != t;
                let one = Decimal::from_i64(1);
                let r = if name == "floor" {
                    if d.is_negative() && inexact {
                        t.sub(&one)?
                    } else {
                        t
                    }
                } else if !d.is_negative() && inexact {
                    t.add(&one)?
                } else {
                    t
                };
                Ok(Value::Numeric(r))
            } else {
                match scalar_as_i64(x) {
                    Some(v) => Ok(Value::Long(v)),
                    None => Err(Error::TypeError(
                        "floor/ceil require a numeric argument".into(),
                    )),
                }
            }
        }
        "sqrt" | "ln" | "exp" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let xf = scalar_as_f64(x)
                .ok_or_else(|| Error::TypeError("expected a numeric argument".into()))?;
            // PostgreSQL domain errors (2201F/2201E); NaN inputs
            // propagate NaN (comparisons are false), ±Inf follows
            // the C library (ln(-Inf) is negative -> error).
            match name {
                "sqrt" => {
                    if xf < 0.0 {
                        return Err(Error::FloatDomain(
                            "cannot take square root of a negative number".into(),
                        ));
                    }
                    Ok(float_value(xf.sqrt()))
                }
                "ln" => {
                    if xf < 0.0 {
                        return Err(Error::FloatDomain(
                            "cannot take logarithm of a negative number".into(),
                        ));
                    }
                    if xf == 0.0 {
                        return Err(Error::FloatDomain("cannot take logarithm of zero".into()));
                    }
                    Ok(float_value(xf.ln()))
                }
                _ => {
                    let out = xf.exp();
                    if out.is_infinite() && xf.is_finite() {
                        return Err(Error::Overflow("value out of range: overflow".into()));
                    }
                    if out == 0.0 && xf.is_finite() && xf < 0.0 {
                        return Err(Error::Overflow("value out of range: underflow".into()));
                    }
                    Ok(float_value(out))
                }
            }
        }
        "power" => {
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            let xf = scalar_as_f64(a)
                .ok_or_else(|| Error::TypeError("power requires numeric arguments".into()))?;
            let yf = scalar_as_f64(b)
                .ok_or_else(|| Error::TypeError("power requires numeric arguments".into()))?;
            // PostgreSQL `dpow` domain checks (2201F), then range
            // checks on the result (22003 overflow/underflow).
            // `x^0 = 1` for every x (incl. NaN/±Inf) falls out of
            // the checks below: y == 0 is neither < 0 nor
            // non-integral.
            if xf == 0.0 && yf < 0.0 {
                return Err(Error::FloatDomain(
                    "zero raised to a negative power is undefined".into(),
                ));
            }
            if xf < 0.0 && yf.is_finite() && yf.fract() != 0.0 {
                return Err(Error::FloatDomain(
                    "a negative number raised to a non-integer power yields a complex result"
                        .into(),
                ));
            }
            let out = xf.powf(yf);
            if out.is_infinite() && xf.is_finite() && yf.is_finite() && xf != 0.0 {
                return Err(Error::Overflow("value out of range: overflow".into()));
            }
            if out == 0.0 && xf.is_finite() && yf.is_finite() && xf != 0.0 {
                return Err(Error::Overflow("value out of range: underflow".into()));
            }
            Ok(float_value(out))
        }
        "coalesce" | "ifnull" => {
            for arg in args {
                if !arg.is_null() {
                    return cast_scalar(*arg, ty, dict);
                }
            }
            Ok(Value::Null)
        }
        "nullif" => {
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() {
                return Ok(Value::Null);
            }
            if !b.is_null() {
                if let Ok(Some(Ordering::Equal)) = compare_scalars(a, b, dict) {
                    return Ok(Value::Null);
                }
            }
            cast_scalar(a, ty, dict)
        }
        "lower" | "upper" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_text_cow(x, dict) {
                None => Ok(Value::Null),
                Some(text) => Ok(Value::Text(if name == "lower" {
                    text.to_lowercase()
                } else {
                    text.to_uppercase()
                })),
            }
        }
        "initcap" => {
            // PG (C locale): a "word" is a run of ASCII alphanumerics;
            // its first character is upper-cased and the rest
            // lower-cased. Every other character (including non-ASCII)
            // passes through unchanged and ends the word (M9).
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_text_cow(x, dict) {
                None => Ok(Value::Null),
                Some(text) => {
                    let mut out = String::with_capacity(text.len());
                    let mut in_word = false;
                    for c in text.chars() {
                        if c.is_ascii_alphanumeric() {
                            out.push(if in_word {
                                c.to_ascii_lowercase()
                            } else {
                                c.to_ascii_uppercase()
                            });
                            in_word = true;
                        } else {
                            out.push(c);
                            in_word = false;
                        }
                    }
                    Ok(Value::Text(out))
                }
            }
        }
        "length" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_text_cow(x, dict) {
                None => Ok(Value::Null),
                Some(text) => Ok(Value::Long(text.chars().count() as i64)),
            }
        }
        "concat" => {
            let mut out = String::new();
            for arg in args {
                if let Some(s) = scalar_to_text_string(*arg, dict) {
                    out.push_str(&s);
                }
            }
            Ok(Value::Text(out))
        }
        "concat_ws" => {
            // First arg is the separator (NULL -> NULL); NULL components
            // are skipped, as in PostgreSQL.
            let sep = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(sep, dict) {
                None => Ok(Value::Null),
                Some(d) => {
                    let parts: Vec<String> = args
                        .iter()
                        .skip(1)
                        .filter_map(|a| scalar_to_text_string(*a, dict))
                        .collect();
                    Ok(Value::Text(parts.join(&d)))
                }
            }
        }
        "format" => {
            // Numeric specifiers must fail like an ordinary cast rather
            // than silently emitting an empty string or zero.
            fn bad_format_number(v: ScalarRef<'_>, dict: &SymSnapshot, ty: &str) -> Error {
                let t = scalar_to_text_string(v, dict).unwrap_or_default();
                Error::TypeError(format!("invalid {ty} literal: {t:?}"))
            }
            let fmt = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(fmt, dict) {
                None => Ok(Value::Null),
                Some(f) => {
                    let mut out = String::new();
                    let mut argi = 1usize;
                    let mut chars = f.chars().peekable();
                    while let Some(c) = chars.next() {
                        if c != '%' {
                            out.push(c);
                            continue;
                        }
                        match chars.next() {
                            Some('%') => out.push('%'),
                            Some('.') => {
                                // Precision form `%.Nf` (and `%.Ns`).
                                let mut prec = String::new();
                                while let Some(d) = chars.peek() {
                                    if d.is_ascii_digit() {
                                        prec.push(*d);
                                        chars.next();
                                    } else {
                                        break;
                                    }
                                }
                                let kind = chars.next();
                                let a = args.get(argi).copied().unwrap_or(ScalarRef::Null);
                                argi += 1;
                                let p = prec.parse::<usize>().unwrap_or(6).min(100);
                                match (kind, a) {
                                    (Some('f'), ScalarRef::Null) => out.push_str("NULL"),
                                    (Some('f'), v) => {
                                        let f = scalar_as_f64(v)
                                            .ok_or_else(|| bad_format_number(v, dict, "double"))?;
                                        out.push_str(&format!("{f:.p$}"));
                                    }
                                    (Some('d'), ScalarRef::Null) => out.push_str("NULL"),
                                    (Some('d'), v) => {
                                        let n = scalar_as_i64(v)
                                            .ok_or_else(|| bad_format_number(v, dict, "long"))?;
                                        out.push_str(&n.to_string());
                                    }
                                    (Some('s' | 'I' | 'L'), v) => {
                                        let s = scalar_to_text_string(v, dict).unwrap_or_default();
                                        let s: String = s.chars().take(p).collect();
                                        out.push_str(&s);
                                    }
                                    (other, _) => {
                                        return Err(Error::Unsupported(format!(
                                            "format() specifier %.{prec}{other:?}"
                                        )))
                                    }
                                }
                            }
                            Some(kind @ ('s' | 'I' | 'L' | 'd' | 'f')) => {
                                let a = args.get(argi).copied().unwrap_or(ScalarRef::Null);
                                argi += 1;
                                if kind == 'd' || kind == 'f' {
                                    // PostgreSQL %d / %f format numeric
                                    // arguments; %f uses six decimals.
                                    if a.is_null() {
                                        out.push_str("NULL");
                                    } else if kind == 'd' {
                                        match scalar_as_i64(a) {
                                            Some(n) => out.push_str(&n.to_string()),
                                            None => match scalar_as_f64(a) {
                                                Some(f) => out.push_str(&(f as i64).to_string()),
                                                None => {
                                                    return Err(bad_format_number(a, dict, "long"))
                                                }
                                            },
                                        }
                                    } else {
                                        match scalar_as_f64(a) {
                                            Some(f) => out.push_str(&format!("{f:.6}")),
                                            None => {
                                                return Err(bad_format_number(a, dict, "double"))
                                            }
                                        }
                                    }
                                    continue;
                                }
                                let s = scalar_to_text_string(a, dict);
                                match kind {
                                    's' => out.push_str(&s.unwrap_or_default()),
                                    'I' => {
                                        let s = s.unwrap_or_default();
                                        out.push_str(&format!("\"{}\"", s.replace('"', "\"\"")));
                                    }
                                    _ => match s {
                                        None => out.push_str("NULL"),
                                        Some(s) => {
                                            out.push_str(&format!("'{}'", s.replace('\'', "''")))
                                        }
                                    },
                                }
                            }
                            other => {
                                return Err(Error::Unsupported(format!(
                                "format() specifier %{other:?} (width/position forms unsupported)"
                            )))
                            }
                        }
                    }
                    Ok(Value::Text(out))
                }
            }
        }
        "date_trunc" => {
            let unit = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if unit.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            let unit_text = scalar_to_text_string(unit, dict).unwrap_or_default();
            if let ScalarRef::Interval(iv) = ts {
                return Ok(Value::Interval(tz::date_trunc_interval(&unit_text, iv)?));
            }
            let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
            if ty == SqlType::TimestampTz {
                let zone = match args.get(2).copied() {
                    Some(z) if !z.is_null() => {
                        let name = scalar_to_text_string(z, dict).unwrap_or_default();
                        tz::parse_zone_explicit(&name)?
                    }
                    _ => tz::current_zone(),
                };
                Ok(Value::TimestampTz(tz::date_trunc_in_zone(
                    &unit_text, ns, &zone,
                )?))
            } else if args.len() > 2 && !args[2].is_null() {
                // date_trunc(unit, timestamp, zone): truncating a plain
                // wall time in a zone is the wall truncation itself,
                // but an unrecognized zone is an error (22023), as in
                // PostgreSQL, not silently ignored.
                let name = scalar_to_text_string(args[2], dict).unwrap_or_default();
                tz::parse_zone_explicit(&name)?;
                Ok(Value::Timestamp(date_trunc_ns(&unit_text, ns)?))
            } else {
                Ok(Value::Timestamp(date_trunc_ns(&unit_text, ns)?))
            }
        }
        "age" => {
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            if let (ScalarRef::Interval(ia), ScalarRef::Interval(ib)) = (a, b) {
                // age(interval, interval): symbolic component
                // difference, justified like PostgreSQL.
                let diff = PgInterval {
                    months: ia.months - ib.months,
                    days: ia.days - ib.days,
                    ns: ia.ns - ib.ns,
                };
                return Ok(Value::Interval(tz::justify_interval(diff)));
            }
            let a_ns = scalar_to_timestamp(a)?.unwrap_or(0);
            let b_ns = scalar_to_timestamp(b)?.unwrap_or(0);
            let a_ty = arg_tys.first().copied().unwrap_or(SqlType::Null);
            let b_ty = arg_tys.get(1).copied().unwrap_or(SqlType::Null);
            if a_ty == SqlType::TimestampTz || b_ty == SqlType::TimestampTz {
                // TIMESTAMPTZ age is computed on session-zone wall
                // readings, as in PostgreSQL.
                let zone = tz::current_zone();
                Ok(Value::Interval(tz::age_interval(
                    zone.utc_to_wall(a_ns),
                    zone.utc_to_wall(b_ns),
                )))
            } else {
                Ok(Value::Interval(tz::age_interval(a_ns, b_ns)))
            }
        }
        "timezone" | "__at_time_zone" => {
            let zone_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if zone_arg.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            // Borrowed text view + cached parse: this arm
            // runs per row; `parse_zone` itself caches by name.
            let zone_name = scalar_text_cow(zone_arg, dict).unwrap_or_default();
            let zone = tz::parse_zone_explicit(&zone_name)?;
            let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
            Ok(match ty {
                // plain timestamp -> timestamptz: read wall in zone.
                SqlType::TimestampTz => Value::TimestampTz(zone.wall_to_utc(ns)),
                // timestamptz -> plain timestamp: wall reading.
                SqlType::Timestamp => Value::Timestamp(zone.utc_to_wall(ns)),
                SqlType::Time => Value::Time(ns.rem_euclid(NS_PER_DAY)),
                _ => Value::Timestamp(zone.utc_to_wall(ns)),
            })
        }
        "justify_days" | "justify_hours" | "justify_minutes" | "justify_interval" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let iv = match x {
                ScalarRef::Interval(iv) => iv,
                ScalarRef::Long(ns) => PgInterval {
                    months: 0,
                    days: 0,
                    ns,
                },
                other => {
                    return Err(Error::TypeError(format!(
                        "{name} requires an interval argument, got {}",
                        scalar_kind(other)
                    )))
                }
            };
            Ok(Value::Interval(match name {
                "justify_days" => tz::justify_days(iv),
                "justify_hours" => tz::justify_hours(iv),
                "justify_minutes" => tz::justify_minutes(iv),
                _ => tz::justify_interval(iv),
            }))
        }
        "extract" => {
            let field = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if field.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            let field_text = scalar_to_text_string(field, dict).unwrap_or_default();
            // Reject field×type combinations PostgreSQL rejects.
            super::value::validate_extract_unit(
                &field_text,
                arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                false,
            )?;
            // EXTRACT returns `numeric` in PostgreSQL 14+ (the
            // planned type is Numeric; values must match it).
            if let ScalarRef::Interval(iv) = ts {
                if let Some(f) = tz::extract_interval_float(&field_text, iv) {
                    return Ok(extract_value_from_f64(&field_text, f));
                }
                return tz::extract_interval_int(&field_text, iv)
                    .map(|v| Value::Numeric(Decimal::from_i64(v)))
                    .ok_or_else(|| {
                        Error::Unsupported(format!(
                            "extract part {field_text:?} is not supported for interval"
                        ))
                    });
            }
            let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
            // TIMESTAMPTZ fields (except `epoch`) read the session-zone
            // wall clock, as in PostgreSQL.
            let is_tstz = matches!(arg_tys.get(1).copied(), Some(SqlType::TimestampTz));
            let float_ns = if is_tstz && !field_text.trim().eq_ignore_ascii_case("epoch") {
                tz::current_zone().utc_to_wall(ns)
            } else {
                ns
            };
            if field_text.trim().eq_ignore_ascii_case("julian") {
                let date_only = matches!(arg_tys.get(1).copied(), Some(SqlType::Date));
                Ok(Value::Numeric(super::value::pg_julian_numeric(
                    float_ns, date_only,
                )))
            } else if let Some(f) = extract_float_field(&field_text, float_ns) {
                Ok(extract_value_from_f64(&field_text, f))
            } else if is_tstz {
                // Covers timezone* and the calendar int fields in
                // the session zone (also via const folding).
                Ok(Value::Numeric(Decimal::from_i64(tz::extract_from_instant(
                    &field_text,
                    ns,
                    &tz::current_zone(),
                )?)))
            } else if matches!(
                field_text.trim().to_ascii_lowercase().as_str(),
                "timezone"
                    | "timezone_hour"
                    | "timezone_hours"
                    | "timezone_minute"
                    | "timezone_minutes"
            ) {
                // `extract(timezone_hour FROM tstz)` reaching the
                // scalar path (date_part-style calls and const
                // folding): answer in the session zone, as `numeric`
                // (PostgreSQL 14+).
                Ok(Value::Numeric(Decimal::from_i64(tz::extract_from_instant(
                    &field_text,
                    ns,
                    &tz::current_zone(),
                )?)))
            } else {
                Ok(Value::Numeric(Decimal::from_i64(extract_int_field(
                    &field_text,
                    ns,
                )?)))
            }
        }
        "date_part" => {
            let field = args.first().copied().unwrap_or(ScalarRef::Null);
            let ts = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if field.is_null() || ts.is_null() {
                return Ok(Value::Null);
            }
            let field_text = scalar_to_text_string(field, dict).unwrap_or_default();
            super::value::validate_extract_unit(
                &field_text,
                arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                true,
            )?;
            if let ScalarRef::Interval(iv) = ts {
                if let Some(f) = tz::extract_interval_float(&field_text, iv) {
                    return Ok(float_value(f));
                }
                let part = tz::extract_interval_int(&field_text, iv).ok_or_else(|| {
                    Error::Unsupported(format!(
                        "extract part {field_text:?} is not supported for interval"
                    ))
                })?;
                return Ok(if ty == SqlType::Float {
                    float_value(part as f64)
                } else {
                    Value::Long(part)
                });
            }
            let ns = scalar_to_timestamp(ts)?.unwrap_or(0);
            let is_tstz = matches!(arg_tys.get(1).copied(), Some(SqlType::TimestampTz));
            let float_ns = if is_tstz && !field_text.trim().eq_ignore_ascii_case("epoch") {
                tz::current_zone().utc_to_wall(ns)
            } else {
                ns
            };
            if let Some(f) = extract_float_field(&field_text, float_ns) {
                Ok(float_value(f))
            } else {
                let part = if is_tstz
                    || matches!(
                        field_text.trim().to_ascii_lowercase().as_str(),
                        "timezone"
                            | "timezone_hour"
                            | "timezone_hours"
                            | "timezone_minute"
                            | "timezone_minutes"
                    ) {
                    tz::extract_from_instant(&field_text, ns, &tz::current_zone())?
                } else {
                    extract_int_field(&field_text, ns)?
                };
                if ty == SqlType::Float {
                    Ok(float_value(part as f64))
                } else {
                    Ok(Value::Long(part))
                }
            }
        }
        "to_timestamp" => {
            if args.len() == 2 {
                // The (text, format) form lives with the other format
                // functions in scalar_extra; the numeric epoch form below
                // keeps its original behaviour.
                return Ok(
                    apply_extra("to_timestamp", args, arg_tys, ty, dict, now_ns)?
                        .unwrap_or(Value::Null),
                );
            }
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let secs = scalar_as_f64(x).ok_or_else(|| {
                Error::TypeError("to_timestamp requires a numeric argument".into())
            })?;
            if !secs.is_finite() {
                return Ok(Value::Null);
            }
            let ns_f = secs * 1_000_000_000.0;
            // i64::MAX as f64 is 2^63 and i64::MIN as f64 is -2^63
            // (the TIMESTAMP NULL sentinel), so both ends are exclusive.
            if ns_f >= i64::MAX as f64 || ns_f <= i64::MIN as f64 {
                return Err(Error::Overflow(format!(
                    "to_timestamp({secs}) is out of timestamp range"
                )));
            }
            Ok(Value::TimestampTz(ns_f as i64))
        }
        "regex_match" | "regex_match_ci" | "regex_not_match" | "regex_not_match_ci" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let pattern = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || pattern.is_null() {
                // PG: NULL ~ pattern => NULL, but boolean contexts treat
                // that as false via three-valued logic.
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let pat_str = scalar_to_text_string(pattern, dict).unwrap_or_default();
            let ci = name.ends_with("_ci");
            let matched = regex_is_match(&pat_str, ci, &text_str)?;
            let neg = name.starts_with("regex_not");
            Ok(Value::Bool(matched != neg))
        }
        "format_type" => {
            let oid_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            if oid_arg.is_null() {
                return Ok(Value::Null);
            }
            let oid = scalar_as_i64(oid_arg).unwrap_or(0);
            let typmod = args.get(1).copied().and_then(scalar_as_i64).unwrap_or(-1);
            Ok(Value::Text(format_type_with_typmod(oid, typmod)))
        }
        "to_regtype" => {
            // PostgreSQL `to_regtype(name)` returns NULL for an unknown name
            // (unlike the `::regtype` cast, which errors). Client introspection
            // (psycopg/SQLAlchemy) calls this before issuing its type query.
            let name_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(name_arg, dict) {
                None => Ok(Value::Null),
                Some(s) => Ok(type_name_to_oid(&s).map(Value::Long).unwrap_or(Value::Null)),
            }
        }
        "pg_encoding_to_char" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let _v = scalar_as_i64(x).unwrap_or(0);
            Ok(Value::Text("UTF8".into()))
        }
        "pg_tablespace_location" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let oid = scalar_as_i64(x).unwrap_or(0);
            Ok(Value::Text(format!("base/{oid}")))
        }
        "getdatabaseencoding" => Ok(Value::Text("UTF8".into())),
        "pg_char_to_encoding" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let enc = scalar_to_text_string(x, dict).unwrap_or_default();
            // PG encoding ids: UTF8 = 6 (the only encoding we serve).
            Ok(Value::Long(if enc.eq_ignore_ascii_case("UTF8") {
                6
            } else {
                -1
            }))
        }
        "pg_database_size"
        | "pg_total_relation_size"
        | "pg_relation_size"
        | "pg_table_size"
        | "pg_indexes_size"
        | "pg_tablespace_size" => Ok(Value::Long(8192)),
        "pg_size_pretty" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let v = scalar_as_i64(x).unwrap_or(0);
            Ok(Value::Text(pg_size_pretty(v)))
        }
        "quote_ident" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => Ok(Value::Text(format!("\"{}\"", s.replace('"', "\"\"")))),
            }
        }
        "quote_literal" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => Ok(Value::Text(format!("'{}'", s.replace('\'', "''")))),
            }
        }
        "array_to_string" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let delim = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if x.is_null() || delim.is_null() {
                return Ok(Value::Null);
            }
            let s = scalar_to_text_string(x, dict).unwrap_or_default();
            let d = scalar_to_text_string(delim, dict).unwrap_or_default();
            // Refuse malformed array literals rather than silently returning
            // NULL (which would look like a valid empty result).
            super::array_value::require_array(&s, "array_to_string")?;
            let null_s = args
                .get(2)
                .copied()
                .and_then(|n| scalar_to_text_string(n, dict));
            Ok(
                super::array_value::array_to_string(&s, &d, null_s.as_deref())
                    .map_or(Value::Null, Value::Text),
            )
        }
        "string_to_array" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let delim = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || delim.is_null() {
                return Ok(Value::Null);
            }
            let s = scalar_to_text_string(text, dict).unwrap_or_default();
            let d = scalar_to_text_string(delim, dict).unwrap_or_default();
            let null_s = args
                .get(2)
                .copied()
                .and_then(|n| scalar_to_text_string(n, dict));
            Ok(Value::Text(super::array_value::format(
                &super::array_value::string_to_array(&s, &d, null_s.as_deref()),
            )))
        }
        "cardinality" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => {
                    let node = super::array_value::require_nested(&s, "cardinality")?;
                    Ok(Value::Long(super::array_value::leaf_count(&node) as i64))
                }
            }
        }
        "array_position" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let needle = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if x.is_null() || needle.is_null() {
                return Ok(Value::Null);
            }
            let s = scalar_to_text_string(x, dict).unwrap_or_default();
            let n = scalar_to_text_string(needle, dict).unwrap_or_default();
            let start = args.get(2).copied().and_then(scalar_as_i64).unwrap_or(1);
            let elements = super::array_value::leaves(&super::array_value::require_nested(
                &s,
                "array_position",
            )?);
            Ok(elements
                .iter()
                .skip((start - 1).max(0) as usize)
                .position(|e| e.as_deref() == Some(n.as_str()))
                .map(|i| Value::Long(i as i64 + start.max(1)))
                .unwrap_or(Value::Null))
        }
        "array_cat" | "__array_cat_op" => {
            // PostgreSQL array concatenation: a NULL array operand is
            // the empty array (both NULL stays NULL); incompatible
            // shapes are error 2202E ("cannot concatenate incompatible
            // arrays").
            let a = array_node_arg(args.first().copied().unwrap_or(ScalarRef::Null), dict)?;
            let b = array_node_arg(args.get(1).copied().unwrap_or(ScalarRef::Null), dict)?;
            match (a, b) {
                (None, None) => Ok(Value::Null),
                (Some(n), None) | (None, Some(n)) => {
                    Ok(Value::Text(super::array_value::format_nested(&n)))
                }
                (Some(a), Some(b)) => {
                    let cat = super::array_value::cat(a, b).ok_or_else(|| {
                        Error::TypeError("cannot concatenate incompatible arrays".to_string())
                    })?;
                    Ok(Value::Text(super::array_value::format_nested(&cat)))
                }
            }
        }
        "array_append" | "array_prepend" | "__array_append_op" | "__array_prepend_op" => {
            // PostgreSQL: array_append(anyarray, anyelement) but
            // array_prepend(anyelement, anyarray) — the element comes
            // first. A NULL array operand is the empty array; the
            // (possibly NULL) element is appended/prepended. Only
            // zero/one-dimensional arrays accept an element.
            let prepend = name.contains("prepend");
            let (arr, arr_ty, elem, elem_ty_src) = if prepend {
                (
                    args.get(1).copied().unwrap_or(ScalarRef::Null),
                    arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                    args.first().copied().unwrap_or(ScalarRef::Null),
                    arg_tys.first().copied().unwrap_or(SqlType::Null),
                )
            } else {
                (
                    args.first().copied().unwrap_or(ScalarRef::Null),
                    arg_tys.first().copied().unwrap_or(SqlType::Null),
                    args.get(1).copied().unwrap_or(ScalarRef::Null),
                    arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                )
            };
            let _ = arr_ty;
            let mut node = match array_node_arg(arr, dict)? {
                Some(n) => n,
                None => super::array_value::Node::List(Vec::new()),
            };
            let shape = super::array_value::uniform_shape(&node).unwrap_or_default();
            if shape.len() > 1 {
                return Err(Error::TypeError(
                    "argument must be empty or one-dimensional array".to_string(),
                ));
            }
            let leaf = array_elem_leaf(elem, elem_ty_src, array_result_elem_ty(ty), dict)?;
            match &mut node {
                super::array_value::Node::List(items) => {
                    if prepend {
                        items.insert(0, super::array_value::Node::Leaf(leaf));
                    } else {
                        items.push(super::array_value::Node::Leaf(leaf));
                    }
                }
                super::array_value::Node::Leaf(_) => {
                    return Err(Error::TypeError(
                        "argument must be empty or one-dimensional array".to_string(),
                    ));
                }
            }
            Ok(Value::Text(super::array_value::format_nested(&node)))
        }
        "array_remove" => {
            // array_remove(anyarray, anyelement): drop every
            // element equal to the second argument (pg_dump strips
            // check_option entries from reloptions). NULL array ->
            // NULL; NULL element -> array unchanged.
            let arr = args.first().copied().unwrap_or(ScalarRef::Null);
            let elem = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if arr.is_null() {
                return Ok(Value::Null);
            }
            let mut node = match array_node_arg(arr, dict)? {
                Some(n) => n,
                None => return Ok(Value::Null),
            };
            if elem.is_null() {
                return Ok(Value::Text(super::array_value::format_nested(&node)));
            }
            let leaf = array_elem_leaf(
                elem,
                arg_tys.get(1).copied().unwrap_or(SqlType::Null),
                array_result_elem_ty(ty),
                dict,
            )?;
            let want = super::array_value::format_nested(&super::array_value::Node::Leaf(leaf));
            if let super::array_value::Node::List(items) = &mut node {
                items.retain(|it| super::array_value::format_nested(it) != want);
            }
            Ok(Value::Text(super::array_value::format_nested(&node)))
        }
        "array_upper" | "array_length" => {
            // Over the PG array-literal text form, any dimension:
            // the bound is the shape of that dimension (NULL when
            // the array or dimension is absent). Unlike array_upper
            // (whose empty-array 0 the psql describe rewrites rely
            // on), array_length follows PostgreSQL: NULL for a NULL
            // or empty array. psql 17+ \l and \dp test
            // `array_length(acl, 1) = 0` to print '(none)' for an
            // empty-but-present acl.
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let dim = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if x.is_null() || dim.is_null() {
                return Ok(Value::Null);
            }
            let Some(d) = scalar_as_i64(dim) else {
                return Ok(Value::Null);
            };
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => {
                    let node = super::array_value::require_nested(&s, name)?;
                    let shape = super::array_value::uniform_shape(&node).unwrap_or_default();
                    if shape.as_slice() == [0] {
                        return Ok(if name == "array_upper" && d == 1 {
                            Value::Long(0)
                        } else {
                            Value::Null
                        });
                    }
                    if d < 1 {
                        return Ok(Value::Null);
                    }
                    match shape.get((d - 1) as usize) {
                        Some(&n) => Ok(Value::Long(n as i64)),
                        None => Ok(Value::Null),
                    }
                }
            }
        }
        "current_setting" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(k) => {
                    // PostgreSQL `current_setting(name, true)` returns
                    // NULL (not "") for an undefined parameter.
                    let missing_ok = !args.get(1).copied().unwrap_or(ScalarRef::Null).is_null()
                        && args.get(1).copied().is_some_and(|a| {
                            scalar_as_bool(a).unwrap_or_else(|| {
                                scalar_to_text_string(a, dict).is_some_and(|t| {
                                    matches!(
                                        t.trim().to_ascii_lowercase().as_str(),
                                        "true" | "t" | "on" | "yes" | "1"
                                    )
                                })
                            })
                        });
                    let normalised = k.trim().to_ascii_lowercase();
                    if missing_ok
                        && super::session_guc::current_value(&normalised).is_none()
                        && !matches!(
                            normalised.as_str(),
                            "server_version"
                                | "server_encoding"
                                | "client_encoding"
                                | "datestyle"
                                | "intervalstyle"
                                | "timezone"
                                | "integer_datetimes"
                                | "standard_conforming_strings"
                                | "search_path"
                                | "is_superuser"
                                | "transaction_isolation"
                                | "default_transaction_isolation"
                                | "bytea_output"
                                | "server_version_num"
                                | "max_index_keys"
                                | "application_name"
                        )
                    {
                        return Ok(Value::Null);
                    }
                    Ok(Value::Text(session_setting_value(&k)))
                }
            }
        }
        "set_config" => {
            // set_config(name, value, is_local): install `value` as
            // the session setting `name` (consulted by
            // `session_setting_value`, hence by `current_setting`)
            // and return it, as PostgreSQL does. A NULL value leaves
            // the setting unchanged and returns the current value;
            // a NULL name yields NULL.
            let name_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let value_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let Some(name) = scalar_to_text_string(name_arg, dict) else {
                return Ok(Value::Null);
            };
            let normalised = name.trim().to_ascii_lowercase();
            if normalised == "is_superuser" {
                // PostgreSQL: `parameter "is_superuser" cannot be
                // changed` (55P02), like SET/RESET on it.
                return Err(Error::ParameterCannotBeChanged(
                    "parameter \"is_superuser\" cannot be changed".into(),
                ));
            }
            match scalar_to_text_string(value_arg, dict) {
                None => Ok(Value::Text(session_setting_value(&normalised))),
                Some(value) => {
                    // The per-statement memory budget is an
                    // operator-set safety ceiling: a registered
                    // non-superuser session may not raise or disable
                    // it through set_config either (PostgreSQL SUSET
                    // behaviour, 42501). Compare against the OPERATOR
                    // ceiling entered for this statement (#171), not
                    // the current (possibly session-lowered) statement
                    // guard; absent an entered ceiling, fall back to
                    // the guard limit (0 = no operator limit).
                    if normalised == "esuyo_query_memory_limit" {
                        let ident = super::roles::current_identity();
                        if ident.registered && !ident.superuser {
                            let ceiling = super::session_guc::operator_ceiling()
                                .unwrap_or_else(|| super::mem_budget::current_limit().unwrap_or(0));
                            let raises = ceiling > 0
                                && match super::mem_budget::parse_limit(&value) {
                                    Some(0) => true,
                                    Some(v) => v > ceiling,
                                    None => false,
                                };
                            if raises {
                                return Err(Error::PermissionDenied(format!(
                                    "permission denied to set parameter \"{normalised}\""
                                )));
                            }
                        }
                    }
                    // `is_local` (third argument): transaction-local
                    // in PostgreSQL; honoured by the per-session
                    // store (#176). Text spellings PG accepts for a
                    // bool argument are recognised too.
                    let is_local = match args.get(2).copied().unwrap_or(ScalarRef::Null) {
                        a if a.is_null() => false,
                        a => scalar_as_bool(a).unwrap_or_else(|| {
                            scalar_to_text_string(a, dict).is_some_and(|t| {
                                matches!(
                                    t.trim().to_ascii_lowercase().as_str(),
                                    "true" | "t" | "on" | "yes" | "1"
                                )
                            })
                        }),
                    };
                    super::session_guc::current_set(&normalised, &value, is_local);
                    Ok(Value::Text(value))
                }
            }
        }
        "__bitwise_and" | "__bitwise_or" => {
            // Internal lowering of `a & b` / `a | b` (plan.rs):
            // strict (NULL propagates), integer operands; text
            // forms parse, as catalog int2vector elements can
            // arrive either way.
            let int_arg = |a: ScalarRef<'_>| -> Option<i64> {
                scalar_as_i64(a).or_else(|| {
                    scalar_to_text_string(a, dict).and_then(|t| t.trim().parse::<i64>().ok())
                })
            };
            let a = args.first().copied().unwrap_or(ScalarRef::Null);
            let b = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            match (int_arg(a), int_arg(b)) {
                (Some(x), Some(y)) => Ok(Value::Long(if name == "__bitwise_and" {
                    x & y
                } else {
                    x | y
                })),
                _ => Ok(Value::Null),
            }
        }
        "__array_subscript" => {
            // Internal lowering of `arr[idx]` (plan.rs): arr is an
            // array-text value ("{2,3}" catalog key vectors reach
            // here), idx is 1-based. Out-of-range and NULL inputs
            // yield NULL, as in PostgreSQL. Elements that parse as
            // integers come back as Long (attnums), others as Text.
            let base = args.first().copied().unwrap_or(ScalarRef::Null);
            let idx_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let Some(text) = scalar_to_text_string(base, dict) else {
                return Ok(Value::Null);
            };
            let Some(idx) = scalar_as_i64(idx_arg) else {
                return Ok(Value::Null);
            };
            // int2vector values (pg_index.indkey/indoption) are
            // space-separated integers without braces, and
            // PostgreSQL subscripts them 0-based (pgjdbc reads
            // `indoption[ordinal_position - 1]`). Real arrays reach
            // here in brace form and stay 1-based comma-split.
            let trimmed0 = text.trim();
            // A one-column int2vector ("3") has no separator space,
            // so integer-token text without braces/commas is a
            // vector too (pgjdbc subscripts indoption[0] on
            // single-column indexes).
            let is_vector = !trimmed0.starts_with('{')
                && !trimmed0.contains(',')
                && !trimmed0.is_empty()
                && trimmed0
                    .split_whitespace()
                    .all(|t| t.parse::<i64>().is_ok());
            if idx < 1 && !is_vector {
                return Ok(Value::Null);
            }
            if is_vector {
                let elems: Vec<&str> = trimmed0.split_whitespace().collect();
                return Ok(match elems.get(idx as usize) {
                    None => Value::Null,
                    Some(e) => e
                        .parse::<i64>()
                        .map(Value::Long)
                        .unwrap_or_else(|_| Value::Text((*e).to_string())),
                });
            }
            let inner = text.trim();
            let inner = inner
                .strip_prefix('{')
                .and_then(|s| s.strip_suffix('}'))
                .unwrap_or(inner);
            if inner.is_empty() {
                return Ok(Value::Null);
            }
            // Top-level comma split (quoted elements may contain
            // commas/braces).
            let mut elems: Vec<String> = Vec::new();
            let mut cur = String::new();
            let mut in_str = false;
            let mut depth = 0i32;
            for c in inner.chars() {
                match c {
                    '"' if !in_str => in_str = true,
                    '"' if in_str => in_str = false,
                    '{' if !in_str => {
                        depth += 1;
                        cur.push(c);
                    }
                    '}' if !in_str => {
                        depth -= 1;
                        cur.push(c);
                    }
                    ',' if !in_str && depth == 0 => {
                        elems.push(std::mem::take(&mut cur));
                    }
                    _ => cur.push(c),
                }
            }
            elems.push(cur);
            match elems.get((idx - 1) as usize) {
                None => Ok(Value::Null),
                Some(e) => {
                    let e = e.trim();
                    let e = e
                        .strip_prefix('"')
                        .and_then(|s| s.strip_suffix('"'))
                        .unwrap_or(e);
                    Ok(match e.parse::<i64>() {
                        Ok(n) => Value::Long(n),
                        Err(_) => Value::Text(e.to_string()),
                    })
                }
            }
        }
        "acldefault" => {
            // acldefault(objtype, owner_oid): pg_dump selects this
            // for every object class (namespace, table, …). The
            // value only matters when ACL statements are emitted;
            // return the owner's default-privilege acltext in
            // PostgreSQL shape (constraints4 F6 pg_dump path).
            let owner_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let ident = super::roles::current_identity();
            let owner = scalar_as_i64(owner_arg)
                .and_then(|o| {
                    ident
                        .catalog
                        .roles
                        .values()
                        .find(|d| d.oid as i64 == o)
                        .map(|d| d.name.clone())
                        .or_else(|| {
                            if o == 10 {
                                Some(ident.bootstrap_user.clone())
                            } else {
                                None
                            }
                        })
                })
                .unwrap_or_else(|| ident.bootstrap_user.clone());
            // Per-object-type default letters (PostgreSQL acldefault_sql):
            // relations get the full table privileges, namespaces and
            // types only USAGE+CREATE. Returning the relation set for
            // 'n'/'T' made pg_dump compare unequal against real PG
            // ACLs.
            let objtype = args
                .first()
                .and_then(|a| scalar_to_text_string(*a, dict))
                .unwrap_or_default();
            // sequences grant the
            // owner U ('S'; lowercase 's' gives rwU), functions grant
            // EXECUTE to PUBLIC and the owner ('f'), databases grant
            // CONNECT/TEMPORARY to PUBLIC and CREATE+CONNECT+TEMPORARY to
            // the owner ('d'). Relations keep the PG16-targeted set used
            // by the information_schema fixtures (PG18 adds 'm').
            let body = match objtype.chars().next() {
                Some('n') | Some('T') => format!("{owner}=UC/{owner}"),
                Some('S') => format!("{owner}=U/{owner}"),
                Some('s') => format!("{owner}=rwU/{owner}"),
                Some('f') => format!("=X/{owner},{owner}=X/{owner}"),
                Some('d') => format!("=Tc/{owner},{owner}=CTc/{owner}"),
                _ => format!("{owner}=arwdDxt/{owner}"),
            };
            Ok(Value::Text(format!("{{{body}}}")))
        }
        "tableoid" => {
            // Internal scalar backing the `alias.tableoid`
            // substitution in pg_compat: identity over the
            // substituted oid literal. The call form (vs a bare
            // literal) keeps the output column named `tableoid`,
            // which pg_dump looks up by name.
            let arg = args.first().copied().unwrap_or(ScalarRef::Null);
            Ok(match scalar_as_i64(arg) {
                Some(n) => Value::Long(n),
                None => Value::Null,
            })
        }
        "pg_get_userbyid" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let ident = super::roles::current_identity();
            let oid = scalar_as_i64(x);
            let name = oid.and_then(|o| {
                ident
                    .catalog
                    .roles
                    .values()
                    .find(|d| d.oid as i64 == o)
                    .map(|d| d.name.clone())
                    .or_else(|| {
                        if o == 10 {
                            Some(ident.bootstrap_user.clone())
                        } else {
                            None
                        }
                    })
            });
            Ok(match name {
                Some(n) => Value::Text(n),
                None => Value::Null,
            })
        }
        "pg_table_is_visible" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match scalar_as_i64(x) {
                None => Ok(Value::Null),
                Some(oid) => Ok(Value::Bool(super::pg_compat::relation_oid_is_visible(oid))),
            }
        }
        "has_table_privilege" | "has_any_column_privilege" | "has_column_privilege" => {
            // Forms: (table, priv), (table, column, priv),
            // (user, table, priv), (user, table, column, priv).
            let text_of = |i: usize| -> Option<String> {
                args.get(i).and_then(|a| scalar_to_text_string(*a, dict))
            };
            let priv_bit_of = |s: &str| -> Option<u8> {
                use super::roles::*;
                Some(match s.trim().to_ascii_uppercase().as_str() {
                    "SELECT" => PRIV_SELECT,
                    "INSERT" => PRIV_INSERT,
                    "UPDATE" => PRIV_UPDATE,
                    "DELETE" => PRIV_DELETE,
                    "TRUNCATE" => PRIV_TRUNCATE,
                    "REFERENCES" => PRIV_REFERENCES,
                    "TRIGGER" => PRIV_TRIGGER,
                    "ALL" | "ALL PRIVILEGES" => PRIV_ALL,
                    _ => return None,
                })
            };
            let ident = super::roles::current_identity();
            let cur = ident.current_user.clone();
            let unpacked: Option<(String, String, Option<String>, String)> = match args.len() {
                2 => text_of(0)
                    .zip(text_of(1))
                    .map(|(t, p)| (cur.clone(), t, None, p)),
                3 if name == "has_table_privilege" => {
                    // (user, table, priv): PG overloads are typed;
                    // text forms here treat 3-arg as (user, table, priv).
                    text_of(1)
                        .zip(text_of(2))
                        .map(|(t, p)| (text_of(0).unwrap_or_else(|| cur.clone()), t, None, p))
                }
                3 => text_of(0)
                    .zip(text_of(2))
                    .map(|(t, p)| (cur.clone(), t, text_of(1), p)),
                4 => text_of(1)
                    .zip(text_of(3))
                    .map(|(t, p)| (text_of(0).unwrap_or_else(|| cur.clone()), t, text_of(2), p)),
                _ => None,
            };
            let Some((user, table, column, priv_text)) = unpacked else {
                return Ok(Value::Null);
            };
            let Some(bit) = priv_bit_of(&priv_text) else {
                return Ok(Value::Null);
            };
            let table = table
                .trim_matches('"')
                .rsplit('.')
                .next()
                .unwrap_or(&table)
                .to_string();
            let snap = if user == ident.current_user {
                (*ident).clone()
            } else {
                let (effective, superuser) = ident.catalog.effective_set(&user);
                super::roles::IdentitySnapshot {
                    login_user: user.clone(),
                    session_user: user.clone(),
                    current_user: user.clone(),
                    effective,
                    superuser,
                    guc_superuser: superuser,
                    catalog: ident.catalog.clone(),
                    bootstrap_user: ident.bootstrap_user.clone(),
                    registered: ident.registered,
                }
            };
            let cols: Option<Vec<String>> = column.map(|c| vec![c]);
            let ok = if name == "has_any_column_privilege" && cols.is_none() {
                // Table-level or any column grant of the privilege.
                crate::Engine::snapshot_has_table_priv(&snap, &table, bit, None)
                    || snap
                        .catalog
                        .column_grants
                        .iter()
                        .any(|((t, _, g), (bits, _))| {
                            t == &table && snap.effective.contains(g) && bits & bit != 0
                        })
            } else {
                crate::Engine::snapshot_has_table_priv(&snap, &table, bit, cols.as_deref())
            };
            Ok(Value::Bool(ok))
        }
        "has_schema_privilege" => {
            use super::roles::{SCHEMA_PRIV_ALL, SCHEMA_PRIV_CREATE, SCHEMA_PRIV_USAGE};
            let text_of = |i: usize| -> Option<String> {
                args.get(i).and_then(|a| scalar_to_text_string(*a, dict))
            };
            let ident = super::roles::current_identity();
            let cur = ident.current_user.clone();
            let unpacked: Option<(String, String, String)> = match args.len() {
                2 => text_of(0).zip(text_of(1)).map(|(s, p)| (cur.clone(), s, p)),
                3 => text_of(1)
                    .zip(text_of(2))
                    .map(|(s, p)| (text_of(0).unwrap_or_else(|| cur.clone()), s, p)),
                _ => None,
            };
            let Some((user, schema, priv_text)) = unpacked else {
                return Ok(Value::Null);
            };
            let bit = match priv_text.trim().to_ascii_uppercase().as_str() {
                "CREATE" => SCHEMA_PRIV_CREATE,
                "USAGE" => SCHEMA_PRIV_USAGE,
                "ALL" | "ALL PRIVILEGES" => SCHEMA_PRIV_ALL,
                _ => return Ok(Value::Null),
            };
            let schema = schema
                .trim_matches('"')
                .rsplit('.')
                .next()
                .unwrap_or(&schema)
                .to_ascii_lowercase();
            let snap = if user == ident.current_user {
                (*ident).clone()
            } else {
                let (effective, superuser) = ident.catalog.effective_set(&user);
                super::roles::IdentitySnapshot {
                    login_user: user.clone(),
                    session_user: user.clone(),
                    current_user: user.clone(),
                    effective,
                    superuser,
                    guc_superuser: superuser,
                    catalog: ident.catalog.clone(),
                    bootstrap_user: ident.bootstrap_user.clone(),
                    registered: ident.registered,
                }
            };
            let ok = if bit == SCHEMA_PRIV_ALL {
                crate::Engine::snapshot_has_schema_priv(&snap, &schema, SCHEMA_PRIV_CREATE)
                    && crate::Engine::snapshot_has_schema_priv(&snap, &schema, SCHEMA_PRIV_USAGE)
            } else {
                crate::Engine::snapshot_has_schema_priv(&snap, &schema, bit)
            };
            Ok(Value::Bool(ok))
        }
        "has_database_privilege"
        | "has_type_privilege"
        | "has_sequence_privilege"
        | "pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_operator_is_visible"
        | "pg_opclass_is_visible"
        | "pg_collation_is_visible"
        | "pg_conversion_is_visible"
        | "pg_ts_config_is_visible"
        | "pg_ts_dict_is_visible"
        | "pg_ts_parser_is_visible"
        | "pg_ts_template_is_visible"
        | "pg_opfamily_is_visible"
        | "pg_statistics_obj_is_visible" => Ok(Value::Bool(true)),
        "pg_get_indexdef" => {
            let oid = args.first().copied().and_then(scalar_as_i64);
            let def = oid.and_then(super::catalog_meta::definition);
            let colno = args.get(1).copied().and_then(scalar_as_i64).unwrap_or(0);
            match (def, colno) {
                (None, _) => Ok(Value::Null),
                (Some(def), 0) => Ok(Value::Text(def)),
                (Some(def), n) if n > 0 => {
                    // 3-arg form returns just the n-th key column:
                    // PostgreSQL deparsed bare (direction modifiers
                    // and simple quoting dropped), as pgjdbc reads
                    // COLUMN_NAME from it.
                    let picked =
                        index_column_at(&def, n as usize).map(|c| pg_index_column_text(&c));
                    Ok(picked.map_or(Value::Null, Value::Text))
                }
                (Some(_), _) => Ok(Value::Null),
            }
        }
        "pg_get_constraintdef" | "pg_get_viewdef" => {
            // Definitions are published by the catalog view builder
            // alongside the pg_index / pg_constraint rows, so a client
            // reading those rows gets the matching definition. Objects
            // whose SQL is not retained (e.g. CHECK expressions) stay
            // NULL rather than being guessed.
            let oid = args.first().copied().and_then(scalar_as_i64);
            let def = oid.and_then(super::catalog_meta::definition);
            // pg_get_indexdef(oid, attnum[, pretty]): PostgreSQL
            // returns the attnum-th indexed column/expression, not
            // the full CREATE INDEX text (constraints4 F8).
            if name == "pg_get_indexdef" {
                if let (Some(def_sql), Some(attnum)) =
                    (&def, args.get(1).copied().and_then(scalar_as_i64))
                {
                    if attnum >= 1 {
                        if let Some(col) = index_column_at(def_sql, attnum as usize) {
                            return Ok(Value::Text(col));
                        }
                    }
                }
            }
            Ok(def.map_or(Value::Null, Value::Text))
        }
        "pg_get_expr" => {
            // pg_get_expr(node, relid[, pretty]): our pg_attrdef.adbin
            // carries the expression SQL text directly (defaults and
            // generated expressions), so return it verbatim.
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            Ok(scalar_text_cow(x, dict).map_or(Value::Null, |cow| Value::Text(cow.into_owned())))
        }
        "obj_description"
        | "col_description"
        | "shobj_description"
        | "pg_get_function_result"
        | "pg_get_function_arguments"
        | "pg_get_function_identity_arguments"
        | "pg_get_triggerdef"
        | "pg_get_ruledef"
        | "pg_get_statisticsobjdef"
        | "pg_get_statisticsobjdef_columns"
        | "pg_get_publicationdef"
        | "pg_get_partkeydef"
        | "pg_get_partition_constraintdef"
        | "pg_get_serial_sequence"
        | "pg_describe_object"
        | "pg_partition_ancestors"
        | "pg_partition_tree"
        | "pg_options_to_table"
        | "ts_token_type" => Ok(Value::Null),
        "pg_relation_is_publishable" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            Ok(if x.is_null() {
                Value::Null
            } else {
                Value::Bool(true)
            })
        }
        "pg_has_role" => {
            if args.iter().any(|a| a.is_null()) {
                return Ok(Value::Null);
            }
            let ident = super::roles::current_identity();
            let text_of = |i: usize| -> Option<String> {
                args.get(i).and_then(|a| scalar_to_text_string(*a, dict))
            };
            let resolve_user = |s: &str| -> String {
                if let Ok(oid) = s.trim().parse::<i64>() {
                    if let Some(d) = ident.catalog.roles.values().find(|d| d.oid as i64 == oid) {
                        return d.name.clone();
                    }
                    if oid == 10 {
                        return ident.bootstrap_user.clone();
                    }
                }
                s.trim_matches('"').to_string()
            };
            let (user, role) = match args.len() {
                1 => (
                    ident.current_user.clone(),
                    text_of(0).map(|s| resolve_user(&s)).unwrap_or_default(),
                ),
                _ => (
                    text_of(0)
                        .map(|s| resolve_user(&s))
                        .unwrap_or_else(|| ident.current_user.clone()),
                    text_of(1).map(|s| resolve_user(&s)).unwrap_or_default(),
                ),
            };
            let user_super = ident
                .catalog
                .roles
                .get(&user)
                .map(|d| d.superuser)
                .unwrap_or(
                    user == ident.bootstrap_user && !ident.catalog.roles.contains_key(&user),
                );
            let ok = user_super
                || user == role
                || (user == ident.current_user && ident.effective.contains(&role))
                || ident.catalog.is_member_of(&user, &role);
            Ok(Value::Bool(ok))
        }
        "pg_cardinality_error" => {
            // Internal helper generated by correlated-subquery
            // decorrelation for non-aggregate scalar subqueries
            // without LIMIT: evaluated only when the per-key row
            // count exceeds one, reproducing PostgreSQL's
            // cardinality error (21000).
            Err(Error::TypeError(
                "more than one row returned by a subquery used as an expression".to_string(),
            ))
        }
        "pg_any_array_eq" | "pg_any_all_array" => {
            // `left <op> ANY/ALL(array-as-text)`: parse the PG array
            // literal on the right and compare element-wise (array
            // columns in the catalog stubs are stored as literal
            // text). `pg_any_array_eq` is the legacy `=`/ANY form;
            // `pg_any_all_array` takes the operator text and an
            // ANY(0)/ALL(1) flag as extra literal arguments.
            let all = name == "pg_any_all_array"
                && matches!(
                    args.get(3).copied().unwrap_or(ScalarRef::Null),
                    ScalarRef::Long(1)
                );
            let op_text: &str = if name == "pg_any_all_array" {
                match args.get(2).copied().unwrap_or(ScalarRef::Null) {
                    ScalarRef::Text(t) => t,
                    _ => "=",
                }
            } else {
                "="
            };
            let l = args.first().copied().unwrap_or(ScalarRef::Null);
            let r = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if r.is_null() {
                return Ok(Value::Null);
            }
            let arr = scalar_to_text_string(r, dict).unwrap_or_default();
            let t = arr.trim();
            let inner = t
                .strip_prefix('{')
                .and_then(|s| s.strip_suffix('}'))
                .unwrap_or(t);
            // Empty array identities: ANY -> FALSE, ALL -> TRUE,
            // even when the left side is NULL.
            if inner.trim().is_empty() {
                return Ok(Value::Bool(all));
            }
            let mut saw_null = false;
            // True array literals are comma-separated; catalog key
            // vectors (`'1 2 3'` for int2vector/oidvector) are
            // space-separated without braces.
            let comma_list = t.starts_with('{');
            let tokens: Vec<&str> = if comma_list {
                inner.split(',').collect()
            } else {
                inner.split_whitespace().collect()
            };
            let mut saw_true = false;
            let mut saw_false = false;
            for raw in tokens {
                let tok = raw.trim();
                let (elem, quoted) = if let Some(q) = tok.strip_prefix('"') {
                    (
                        q.trim_end_matches('"')
                            .replace("\\\"", "\"")
                            .replace("\\\\", "\\"),
                        true,
                    )
                } else {
                    (tok.to_string(), false)
                };
                if !quoted && elem.eq_ignore_ascii_case("NULL") {
                    saw_null = true;
                    continue;
                }
                let ord = compare_scalars(l, ScalarRef::Text(&elem), dict)?;
                match ord {
                    None => saw_null = true,
                    Some(o) => {
                        let hit = match op_text {
                            "<>" | "!=" => o != Ordering::Equal,
                            "<" => o == Ordering::Less,
                            "<=" => o != Ordering::Greater,
                            ">" => o == Ordering::Greater,
                            ">=" => o != Ordering::Less,
                            _ => o == Ordering::Equal,
                        };
                        if hit {
                            saw_true = true;
                        } else {
                            saw_false = true;
                        }
                    }
                }
                // Early exits mirror the 3VL fold.
                if all && saw_false {
                    return Ok(Value::Bool(false));
                }
                if !all && saw_true {
                    return Ok(Value::Bool(true));
                }
            }
            if all {
                Ok(if saw_null {
                    Value::Null
                } else {
                    Value::Bool(true)
                })
            } else if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(false))
            }
        }
        "unnest" => {
            // Single-value stub: a set-returning call in SELECT-list
            // position yields its first element (psql only uses
            // `unnest(...)` in FROM clauses, which plan separately).
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            if let ScalarRef::Long(v) = x {
                return Ok(Value::Long(v));
            }
            match scalar_to_text_string(x, dict) {
                None => Ok(Value::Null),
                Some(s) => {
                    let t = s.trim();
                    let first = if let Some(inner) = t.strip_prefix('{') {
                        inner.split(',').next().unwrap_or("")
                    } else {
                        t
                    };
                    let first = first.trim().trim_matches('"');
                    // pg_index.indkey / pg_constraint.conkey are integer
                    // vectors stored as space-separated text; decode numeric
                    // elements as integers so SQLAlchemy's reflection join on
                    // pg_attribute.attnum (= unnest(indkey)) type-checks.
                    if let Ok(n) = first.parse::<i64>() {
                        return Ok(Value::Long(n));
                    }
                    Ok(Value::Text(first.to_string()))
                }
            }
        }
        "generate_subscripts" => {
            // Single-value stub: in SELECT-list position this set-returning
            // function yields its first subscript (1) for a non-NULL array,
            // mirroring `unnest`'s first-element stub. SQLAlchemy's PK/index
            // reflection pairs `generate_subscripts(indkey, 1)` with
            // `unnest(indkey)` in the projection; returning 1 gives a correct
            // single-column key (a multi-column key is degraded to its first
            // column, like the existing unnest stub).
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                Ok(Value::Null)
            } else {
                Ok(Value::Long(1))
            }
        }
        "pg_get_functiondef" => {
            // pg_proc is empty in this engine, so every function lookup
            // misses — the same outcome psql \sf expects for an unknown
            // function name ("function... does not exist").
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            // A text argument (from an unknown `::regproc` literal
            // rewrite) errors like PG's regproc input function:
            //   function "nosuch" does not exist
            if let ScalarRef::Text(t) = x {
                return Err(Error::TypeError(format!("function \"{t}\" does not exist")));
            }
            let oid = scalar_as_i64(x).unwrap_or(0);
            Err(Error::TypeError(format!("function {oid} does not exist")))
        }
        "version" => Ok(Value::Text("PostgreSQL 16.0 on esuyo-tsdb 0.1".into())),
        "current_database" => Ok(Value::Text("esuyo".into())),
        "current_schema" => Ok(Value::Text("public".into())),
        "pg_notify" => {
            // NOTIFY (channel, payload): delivered at COMMIT when
            // inside an explicit block, immediately otherwise;
            // duplicates collapse within the block. A NULL payload
            // is the empty string (PostgreSQL); a NULL channel is
            // an error. Returns empty text (PostgreSQL `void`).
            let ch_arg = args.first().copied().unwrap_or(ScalarRef::Null);
            let pl_arg = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if ch_arg.is_null() {
                return Err(Error::TypeError(
                    "channel name must not be null".to_string(),
                ));
            }
            let channel = scalar_to_text_string(ch_arg, dict)
                .ok_or_else(|| Error::TypeError("pg_notify channel must be text".to_string()))?;
            let payload = if pl_arg.is_null() {
                String::new()
            } else {
                scalar_to_text_string(pl_arg, dict)
                    .ok_or_else(|| Error::TypeError("pg_notify payload must be text".to_string()))?
            };
            super::notify::validate_payload(&payload)?;
            if super::notify::normalize_channel(&channel).is_empty() {
                return Err(Error::TypeError(
                    "channel name must not be empty".to_string(),
                ));
            }
            if let Some(hub) = super::notify::current_hub() {
                let sid = super::sequences::current_session_id();
                if hub.tx_is_active(sid) {
                    hub.tx_stage(sid, &channel, &payload);
                } else {
                    let pid = super::sessions::current_pid();
                    hub.publish(pid, &channel, &payload);
                }
            }
            Ok(Value::Text(String::new()))
        }
        "pg_notification_queue_usage" => {
            // Fraction of the notification queue in use (0..=1).
            let usage = super::notify::current_hub().map_or(0.0, |h| h.queue_usage());
            Ok(float_value(usage))
        }
        "pg_listening_channels" => {
            // Set-returning in PostgreSQL; in scalar position
            // yield the first channel (or NULL when listening to
            // none), mirroring the `unnest` stub. The FROM form
            // is rewritten to a derived table in pg_compat.
            let sid = super::sequences::current_session_id();
            match super::notify::current_hub() {
                Some(hub) => match hub.listening_channels(sid).into_iter().next() {
                    Some(c) => Ok(Value::Text(c)),
                    None => Ok(Value::Null),
                },
                None => Ok(Value::Null),
            }
        }
        "pg_backend_pid" => {
            // Over the wire this is the same synthetic pid the startup
            // handler registered in `pg_stat_activity`, so the standard
            // `pg_cancel_backend(pg_backend_pid())` idiom signals self.
            // Embedded engines have no wire session: report the OS pid.
            let wire_pid = super::sessions::current_pid();
            let pid = if wire_pid == 0 {
                std::process::id() as i64
            } else {
                i64::from(wire_pid)
            };
            Ok(Value::Long(pid))
        }
        // Backend administration. Like PostgreSQL these take a pid and
        // return whether the target was signalled; another user's backend
        // is refused. `current_user` is the single engine role.
        "pg_cancel_backend" | "pg_terminate_backend" => {
            let pid = args.first().copied().unwrap_or(ScalarRef::Null);
            let pid = match scalar_as_i64(pid) {
                Some(p) => p,
                None => return Ok(Value::Null),
            };
            let reg = super::sessions::registry();
            let who = super::roles::current_identity().session_user.clone();
            let ok = if name == "pg_cancel_backend" {
                reg.cancel_as(pid as i32, &who)
            } else {
                reg.terminate_as(pid as i32, &who)
            };
            Ok(Value::Bool(ok))
        }
        "current_user" | "current_role" => Ok(Value::Text(
            super::roles::current_identity().current_user.clone(),
        )),
        "session_user" | "user" => Ok(Value::Text(
            super::roles::current_identity().session_user.clone(),
        )),
        "greatest" | "least" => {
            // Postgres semantics: NULL arguments are ignored; the result
            // is NULL only when every argument is NULL.
            let mut best: Option<ScalarRef<'_>> = None;
            for arg in args {
                if arg.is_null() {
                    continue;
                }
                best = Some(match best {
                    None => *arg,
                    Some(cur) => {
                        let ord = compare_scalars(*arg, cur, dict)?;
                        // `None` ordering (e.g. NaN scalars, already
                        // normalized away) keeps the incumbent.
                        let take = match ord {
                            Some(o) => {
                                if name == "greatest" {
                                    o == Ordering::Greater
                                } else {
                                    o == Ordering::Less
                                }
                            }
                            None => false,
                        };
                        if take {
                            *arg
                        } else {
                            cur
                        }
                    }
                });
            }
            match best {
                Some(v) => cast_scalar(v, ty, dict),
                None => Ok(Value::Null),
            }
        }
        "sign" | "signum" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            match x {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Long(v) => {
                    let s = match v.cmp(&0) {
                        Ordering::Greater => 1,
                        Ordering::Less => -1,
                        Ordering::Equal => 0,
                    };
                    // PG sign(int|real) returns float8; the planned
                    // type (Float) drives the runtime value kind.
                    Ok(if ty == SqlType::Float {
                        Value::Float(s as f64)
                    } else {
                        Value::Long(s)
                    })
                }
                ScalarRef::Float(f) => Ok(float_value(if f > 0.0 {
                    1.0
                } else if f < 0.0 {
                    -1.0
                } else {
                    0.0
                })),
                // PG `sign(numeric)` returns numeric (§8.2 consequence:
                // decimal literals now reach this function as numeric).
                s if scalar_is_decimal_family(s) => {
                    let d = scalar_decimal_required(s)?;
                    if d.is_nan() {
                        return Ok(Value::Numeric(Decimal::nan()));
                    }
                    let sign = if d.is_zero() {
                        0
                    } else if d.is_negative() {
                        -1
                    } else {
                        1
                    };
                    Ok(Value::Numeric(Decimal::from_i64(sign)))
                }
                other => Err(Error::TypeError(format!(
                    "sign requires a numeric argument, got {}",
                    scalar_kind(other)
                ))),
            }
        }
        "trunc" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let digits = match args.get(1).copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => {
                    if args.len() > 1 {
                        return Ok(Value::Null);
                    }
                    0i64
                }
                ScalarRef::Long(d) => d,
                _ => return Err(Error::TypeError("trunc digits must be a long".into())),
            };
            if matches!(ty, SqlType::Float | SqlType::Real) {
                let xf = scalar_as_f64(x)
                    .ok_or_else(|| Error::TypeError("trunc requires a numeric argument".into()))?;
                let d = digits.clamp(-30, 30) as i32;
                let factor = 10f64.powi(d);
                Ok(float_value((xf * factor).trunc() / factor))
            } else if matches!(ty, SqlType::Numeric(_)) || scalar_is_decimal_family(x) {
                let d = scalar_decimal_required(x)?;
                let scale = digits.clamp(-1000, 1000) as i32;
                Ok(Value::Numeric(d.trunc(scale)))
            } else {
                let xi = scalar_as_i64(x)
                    .ok_or_else(|| Error::TypeError("trunc requires a long argument".into()))?;
                if digits >= 0 {
                    Ok(Value::Long(xi))
                } else {
                    let xf = xi as f64;
                    let d = digits.clamp(-30, 0) as i32;
                    let factor = 10f64.powi(d);
                    Ok(Value::Long(float_to_i64_trunc(
                        (xf * factor).trunc() / factor,
                    )?))
                }
            }
        }
        "log10" => {
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            if x.is_null() {
                return Ok(Value::Null);
            }
            let xf = scalar_as_f64(x)
                .ok_or_else(|| Error::TypeError("log10 requires a numeric argument".into()))?;
            if xf < 0.0 {
                return Err(Error::FloatDomain(
                    "cannot take logarithm of a negative number".into(),
                ));
            }
            if xf == 0.0 {
                return Err(Error::FloatDomain("cannot take logarithm of zero".into()));
            }
            Ok(float_value(xf.log10()))
        }
        "substring" | "substr" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let start = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let len_arg = args.get(2).copied();
            if text.is_null() || start.is_null() || matches!(len_arg, Some(s) if s.is_null()) {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let start_n = match start {
                ScalarRef::Long(v) => v,
                _ => return Err(Error::TypeError("substring start must be a long".into())),
            };
            let chars: Vec<char> = text_str.chars().collect();
            let n = chars.len() as i64;
            // 1-based start (Postgres): characters before position 1
            // consume part of the requested length.
            let mut begin = start_n.saturating_sub(1);
            let mut length: Option<i64> = match len_arg {
                None => None,
                Some(ScalarRef::Long(v)) => Some(v),
                Some(_) => return Err(Error::TypeError("substring length must be a long".into())),
            };
            if let Some(l) = length {
                if l < 0 {
                    return Err(Error::TypeError("negative substring length".to_string()));
                }
            }
            if begin < 0 {
                if let Some(l) = length {
                    length = Some((l + begin).max(0));
                }
                begin = 0;
            }
            let end = match length {
                Some(l) => begin.saturating_add(l).min(n),
                None => n,
            };
            let begin = begin.min(n).max(0) as usize;
            let end = end.max(begin as i64).min(n) as usize;
            Ok(Value::Text(chars[begin..end].iter().collect()))
        }
        "replace" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let from = args.get(1).copied().unwrap_or(ScalarRef::Null);
            let to = args.get(2).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || from.is_null() || to.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let from_str = scalar_to_text_string(from, dict).unwrap_or_default();
            let to_str = scalar_to_text_string(to, dict).unwrap_or_default();
            if from_str.is_empty() {
                return Ok(Value::Text(text_str));
            }
            Ok(Value::Text(text_str.replace(&from_str, &to_str)))
        }
        "trim" | "btrim" | "ltrim" | "rtrim" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            if text.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let chars_arg = args.get(1).copied();
            if matches!(chars_arg, Some(s) if s.is_null()) {
                return Ok(Value::Null);
            }
            let set: Vec<char> = match chars_arg {
                None => vec![' '],
                Some(s) => scalar_to_text_string(s, dict)
                    .unwrap_or_default()
                    .chars()
                    .collect(),
            };
            let trimmed = match name {
                "ltrim" => text_str.trim_start_matches(|c: char| set.contains(&c)),
                "rtrim" => text_str.trim_end_matches(|c: char| set.contains(&c)),
                _ => text_str.trim_matches(|c: char| set.contains(&c)),
            };
            Ok(Value::Text(trimmed.to_string()))
        }
        "strpos" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let needle = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || needle.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let needle_str = scalar_to_text_string(needle, dict).unwrap_or_default();
            if needle_str.is_empty() {
                return Ok(Value::Long(1));
            }
            let hay: Vec<char> = text_str.chars().collect();
            let needle_chars: Vec<char> = needle_str.chars().collect();
            if needle_chars.len() > hay.len() {
                return Ok(Value::Long(0));
            }
            for i in 0..=(hay.len() - needle_chars.len()) {
                if hay[i..i + needle_chars.len()] == needle_chars[..] {
                    return Ok(Value::Long(i as i64 + 1));
                }
            }
            Ok(Value::Long(0))
        }
        "left" | "right" => {
            let text = args.first().copied().unwrap_or(ScalarRef::Null);
            let count = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if text.is_null() || count.is_null() {
                return Ok(Value::Null);
            }
            let text_str = scalar_to_text_string(text, dict).unwrap_or_default();
            let n = match count {
                ScalarRef::Long(v) => v,
                _ => return Err(Error::TypeError(format!("{name} count must be a long"))),
            };
            let chars: Vec<char> = text_str.chars().collect();
            let len = chars.len() as i64;
            let slice: &[char] = if name == "left" {
                let take = if n >= 0 { n.min(len) } else { (len + n).max(0) };
                &chars[..take as usize]
            } else if n >= 0 {
                let take = n.min(len);
                &chars[(len - take) as usize..]
            } else {
                let drop = (-n).min(len);
                &chars[drop as usize..]
            };
            Ok(Value::Text(slice.iter().collect()))
        }
        "to_json" | "to_jsonb" => {
            // PostgreSQL `to_json`/`to_jsonb` of a scalar: numbers and
            // booleans stay JSON scalars, everything else (including text)
            // is escaped into a JSON string. A value already typed json or
            // jsonb is inserted verbatim (canonicalised for jsonb).
            let canonical = name == "to_jsonb";
            let x = args.first().copied().unwrap_or(ScalarRef::Null);
            let xt = arg_tys.first().copied().unwrap_or(SqlType::Null);
            let value = x.to_value(dict);
            Ok(Value::Text(super::json_value::sql_to_json(
                &value,
                xt,
                xt == SqlType::Json || xt == SqlType::Jsonb,
                canonical,
            )?))
        }
        "json_build_object" | "jsonb_build_object" => {
            // Variadic alternating key/value pairs. Keys are coerced to text,
            // values converted as per to_json/to_jsonb — except a value
            // already carrying json/jsonb type, which is inserted verbatim.
            let canonical = name == "jsonb_build_object";
            if !args.len().is_multiple_of(2) {
                return Err(Error::TypeError(format!(
                    "{name} requires an even number of arguments"
                )));
            }
            let mut members: Vec<(String, String)> = Vec::with_capacity(args.len() / 2);
            for (i, pair) in args.chunks(2).enumerate() {
                // Object keys may not be NULL (same rule and SQLSTATE as
                // json_object_agg); a NULL value is fine and becomes null.
                let key = scalar_to_text_string(pair[0], dict).ok_or_else(|| {
                    Error::TypeError(format!("null value not allowed as {name} object key"))
                })?;
                let vt = arg_tys.get(2 * i + 1).copied().unwrap_or(SqlType::Null);
                let fragment = super::json_value::sql_to_json(
                    &pair[1].to_value(dict),
                    vt,
                    vt == SqlType::Json || vt == SqlType::Jsonb,
                    canonical,
                )?;
                // Last duplicate key wins, as in PostgreSQL.
                if let Some(existing) = members.iter_mut().find(|(k, _)| *k == key) {
                    existing.1 = fragment;
                } else {
                    members.push((key, fragment));
                }
            }
            if canonical {
                members.sort_by(|a, b| {
                    a.0.len()
                        .cmp(&b.0.len())
                        .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
                });
            }
            let mut out = String::from("{");
            for (i, (key, fragment)) in members.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                super::json_value::escape_json_string(key, &mut out);
                out.push_str(if canonical { ": " } else { " : " });
                out.push_str(fragment);
            }
            out.push('}');
            Ok(Value::Text(out))
        }
        "json_extract_path"
        | "jsonb_extract_path"
        | "json_extract_path_text"
        | "jsonb_extract_path_text" => {
            if args.len() < 2 {
                return Err(Error::TypeError(format!(
                    "{name} requires at least 2 arguments"
                )));
            }
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let mut path: Vec<super::json_value::PathStep> = Vec::new();
            for step in &args[1..] {
                if let Some(i) = scalar_as_i64(*step) {
                    path.push(super::json_value::PathStep::Index(i));
                } else {
                    match scalar_to_text_string(*step, dict) {
                        Some(k) => path.push(super::json_value::PathStep::Key(k)),
                        None => return Ok(Value::Null),
                    }
                }
            }
            let found = super::json_value::extract_from_text(&text, &path)?;
            let as_text = name.ends_with("_text");
            Ok(match found {
                None => Value::Null,
                Some(ref v) if as_text => {
                    super::json_value::as_text(v).map_or(Value::Null, Value::Text)
                }
                Some(v) => Value::Text(if name.starts_with("jsonb") {
                    v.to_jsonb_text()
                } else {
                    v.to_json_text()
                }),
            })
        }
        "__json_get" | "__json_get_text" => {
            // Internal helpers for the `->` / `->>` operators.
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let step = match args.get(1).copied().unwrap_or(ScalarRef::Null) {
                ScalarRef::Null => return Ok(Value::Null),
                ScalarRef::Long(i) => super::json_value::PathStep::Index(i),
                s => match scalar_to_text_string(s, dict) {
                    Some(t) => super::json_value::PathStep::Key(t),
                    None => return Ok(Value::Null),
                },
            };
            let found = super::json_value::extract_from_text(&text, &[step])?;
            let as_text = name == "__json_get_text";
            Ok(match found {
                None => Value::Null,
                Some(ref v) if as_text => {
                    super::json_value::as_text(v).map_or(Value::Null, Value::Text)
                }
                Some(v) => Value::Text(v.to_json_text()),
            })
        }
        "__json_exists" | "__json_exists_any" | "__json_exists_all" => {
            // Internal helpers for the jsonb `?`/`?|`/`?&` operators.
            // NULL on either side yields NULL; NULL array elements in
            // `?|`/`?&` are ignored (PostgreSQL behaviour, probed).
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let rhs = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if rhs.is_null() {
                return Ok(Value::Null);
            }
            let root = super::json_value::parse_json(&text)?;
            if name == "__json_exists" {
                let key = match scalar_to_text_string(rhs, dict) {
                    None => return Ok(Value::Null),
                    Some(k) => k,
                };
                Ok(Value::Bool(super::json_value::jsonb_exists_key(
                    &root, &key,
                )))
            } else {
                let rhs_text = scalar_to_text_string(rhs, dict).unwrap_or_default();
                let elems = super::array_value::parse(&rhs_text).ok_or_else(|| {
                    Error::TypeError(format!("malformed array literal: {rhs_text:?}"))
                })?;
                let keys: Vec<&str> = elems.iter().filter_map(|e| e.as_deref()).collect();
                let hit = if name == "__json_exists_any" {
                    keys.iter()
                        .any(|k| super::json_value::jsonb_exists_key(&root, k))
                } else {
                    keys.iter()
                        .all(|k| super::json_value::jsonb_exists_key(&root, k))
                };
                Ok(Value::Bool(hit))
            }
        }
        "__json_contains" => {
            // Internal helper for the jsonb `@>`/`<@` operators.
            let (Some(lt), Some(rt)) = (
                scalar_to_text_string(args[0], dict),
                scalar_to_text_string(args.get(1).copied().unwrap_or(ScalarRef::Null), dict),
            ) else {
                return Ok(Value::Null);
            };
            let a = super::json_value::parse_json(&lt)?;
            let b = super::json_value::parse_json(&rt)?;
            Ok(Value::Bool(super::json_value::jsonb_contains(&a, &b)))
        }
        "__json_get_path" | "__json_get_path_text" => {
            // Internal helpers for the jsonb `#>`/`#>>` operators: the
            // right operand is a text[] path.
            let text = match scalar_to_text_string(args[0], dict) {
                None => return Ok(Value::Null),
                Some(t) => t,
            };
            let rhs = args.get(1).copied().unwrap_or(ScalarRef::Null);
            if rhs.is_null() {
                return Ok(Value::Null);
            }
            let rhs_text = scalar_to_text_string(rhs, dict).unwrap_or_default();
            let elems = super::array_value::parse(&rhs_text).ok_or_else(|| {
                Error::TypeError(format!("malformed array literal: {rhs_text:?}"))
            })?;
            if elems.iter().any(|e| e.is_none()) {
                return Ok(Value::Null);
            }
            let path: Vec<super::json_value::PathStep> = elems
                .into_iter()
                .map(|e| super::json_value::PathStep::Key(e.expect("checked non-null above")))
                .collect();
            let found = super::json_value::extract_from_text(&text, &path)?;
            Ok(match found {
                None => Value::Null,
                Some(ref v) if name == "__json_get_path_text" => {
                    super::json_value::as_text(v).map_or(Value::Null, Value::Text)
                }
                Some(v) => Value::Text(v.to_jsonb_text()),
            })
        }
        other => match apply_extra(other, args, arg_tys, ty, dict, now_ns)? {
            Some(value) => Ok(value),
            None => Err(Error::Unsupported(format!("function {other}"))),
        },
    }
}

/// SQL `LIKE` matcher over Unicode scalar values (`%` any run, `_` one
/// character), with optional case folding.
pub fn like_match(value: &str, pattern: &str, case_insensitive: bool) -> bool {
    let (value_chars, pattern_chars): (Vec<char>, Vec<char>) = if case_insensitive {
        (
            value.to_lowercase().chars().collect(),
            pattern.to_lowercase().chars().collect(),
        )
    } else {
        (value.chars().collect(), pattern.chars().collect())
    };
    let (mut si, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_si = 0usize;
    while si < value_chars.len() {
        if pi < pattern_chars.len() && pattern_chars[pi] == '%' {
            // Wildcard first (H1): a subject char of '%' must not be
            // consumed as a literal match for the wildcard.
            star_pi = Some(pi);
            star_si = si;
            pi += 1;
        } else if pi < pattern_chars.len()
            && (pattern_chars[pi] == '_' || pattern_chars[pi] == value_chars[si])
        {
            si += 1;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_si += 1;
            si = star_si;
        } else {
            return false;
        }
    }
    while pi < pattern_chars.len() && pattern_chars[pi] == '%' {
        pi += 1;
    }
    pi == pattern_chars.len()
}

// ---------------------------------------------------------------------------
// Vectors over a chunk, and chunk views
// ---------------------------------------------------------------------------

/// Decode every row of a variable numeric offset-pair slice into an
/// owned decimal. Equal consecutive offsets mark NULL (design §5.4).
/// Resolved `&str` for row `i` of a text-var offset-pair (round 2,
/// #226): literal bytes inline, dictionary references resolved
/// against `blob`. `None` for NULL/out-of-range/corrupt. Records are
/// validated at mmap load, so the UTF-8 check here is a cheap guard
/// for in-memory slices only.
pub(crate) fn text_var_scalar_at<'b>(offsets: &[u64], blob: &'b [u8], i: usize) -> Option<&'b str> {
    let lo = *offsets.get(i)? as usize;
    let hi = *offsets.get(i + 1)? as usize;
    let span = blob.get(lo..hi)?;
    crate::types::text_var_decode_ref_at(span, blob)
        .ok()
        .flatten()
}

/// Resolved string bytes for row `i` (no UTF-8 validation; used by
/// the byte-compare fast paths on already-validated mmaps).
pub(crate) fn text_var_bytes_at<'b>(offsets: &[u64], blob: &'b [u8], i: usize) -> Option<&'b [u8]> {
    let lo = *offsets.get(i)? as usize;
    let hi = *offsets.get(i + 1)? as usize;
    let span = blob.get(lo..hi)?;
    crate::types::text_var_resolved_bytes(span, blob)
        .ok()
        .flatten()
}

fn decode_numeric_var(offsets: &[u64], blob: &[u8]) -> Vec<Option<Decimal>> {
    offsets
        .windows(2)
        .map(|w| {
            if w[0] == w[1] {
                None
            } else {
                Decimal::from_var_blob(blob.get(w[0] as usize..w[1] as usize).unwrap_or(&[])).ok()
            }
        })
        .collect()
}

/// A typed column vector over one chunk. Borrowed variants reference the
/// partition's storage slices directly (zero-copy); owned variants are
/// intermediate results. `Const` broadcasts one value over the chunk.
pub enum Vector<'a> {
    /// Broadcast constant.
    Const(Value),
    /// Bool column bytes (0/1) borrowed from storage.
    BoolSlice(&'a [u8]),
    /// Bool values from an expression.
    BoolVec(Vec<Option<bool>>),
    /// Short column borrowed from storage (`i16::MIN` is NULL);
    /// scalars widen to `Long` on extraction (task N2).
    ShortSlice(&'a [i16]),
    /// Int column borrowed from storage (`i32::MIN` is NULL);
    /// scalars widen to `Long` on extraction.
    IntSlice(&'a [i32]),
    /// Long column borrowed from storage (`i64::MIN` is NULL).
    LongSlice(&'a [i64]),
    /// Long values from an expression.
    LongVec(Vec<Option<i64>>),
    /// Real column borrowed from storage (NaN is NULL); scalars widen
    /// to `Float(f64)` on extraction.
    RealSlice(&'a [f32]),
    /// Float column borrowed from storage (NaN is NULL).
    FloatSlice(&'a [f64]),
    /// Float values from an expression.
    FloatVec(Vec<Option<f64>>),
    /// Timestamp column borrowed from storage (`i64::MIN` is NULL).
    TimestampSlice(&'a [i64]),
    /// Timestamp values from an expression.
    TimestampVec(Vec<Option<i64>>),
    /// Symbol column borrowed from storage (`u32::MAX` is NULL).
    SymbolSlice(&'a [u32]),
    /// Text values (materialized).
    TextVec(Vec<Option<String>>),
    /// Boolean values borrowed from a materialised relation (Phase 2b:
    /// joined/derived bool columns can be NULL, unlike storage bytes).
    BoolOptSlice(&'a [Option<bool>]),
    /// Text values borrowed from a materialised relation.
    TextSlice(&'a [Option<String>]),
    /// 8-byte-tier numeric coefficients borrowed from storage at
    /// `scale` ([`NUMERIC8_NULL`] is NULL).
    Numeric8Slice { coeff: &'a [i64], scale: i32 },
    /// 16-byte-tier numeric coefficients borrowed from storage at
    /// `scale` ([`NUMERIC16_NULL`] is NULL).
    Numeric16Slice { coeff: &'a [i128], scale: i32 },
    /// Exact decimal values from an expression.
    NumericVec(Vec<Option<Decimal>>),
    /// Exact decimal values borrowed from a materialised relation.
    NumericOptSlice(&'a [Option<Decimal>]),
    /// Variable-tier numeric values from the offset-pair blob. Each
    /// record is decoded on first access and cached in `decoded` so
    /// `get_scalar` can borrow it as `ScalarRef::Decimal` (design
    /// §5.4, the documented slow path).
    NumericVar {
        offsets: &'a [u64],
        blob: &'a [u8],
        decoded: std::sync::OnceLock<Vec<Option<Decimal>>>,
    },
    /// Declared TEXT/VARCHAR storage borrowed from the partition
    /// offset-pair (round 2, #226): literals inline, dictionary
    /// references resolved against `blob` on access — no per-row
    /// `String` materialisation (records were validated at mmap load).
    /// `dense` (round 3) is the partition's cached dense-id view when
    /// available; fast kernels scan it exactly like a symbol column.
    TextVarSlice {
        offsets: &'a [u64],
        blob: &'a [u8],
        dense: Option<crate::types::TextVarDense<'a>>,
    },
    /// UUID column borrowed from storage (16 bytes each; the all-zero
    /// GUID is NULL).
    UuidSlice(&'a [crate::uuid::Uuid]),
    /// UUID values from an expression / materialised relation.
    UuidVec(Vec<Option<crate::uuid::Uuid>>),
    /// UUID values borrowed from a materialised relation.
    UuidOptSlice(&'a [Option<crate::uuid::Uuid>]),
    /// Interval values from an expression (expression-only type).
    IntervalVec(Vec<Option<PgInterval>>),
}

impl<'a> Vector<'a> {
    /// Borrowed symbol indexes, if this vector is a symbol column/vector.
    pub fn as_symbol_slice(&self) -> Option<&[u32]> {
        match self {
            Vector::SymbolSlice(v) => Some(v),
            _ => None,
        }
    }

    /// The constant scalar, if this is a broadcast vector.
    pub fn const_scalar(&self) -> Option<ScalarRef<'_>> {
        match self {
            Vector::Const(v) => Some(value_scalar(v)),
            _ => None,
        }
    }

    /// Extract row `i` as a borrowed scalar (NULL outside the vector's
    /// storage range — defensive; chunk vectors are length-checked).
    pub fn get_scalar<'s>(&'s self, i: usize, _dict: &'s SymSnapshot) -> ScalarRef<'s> {
        match self {
            Vector::Const(v) => value_scalar(v),
            Vector::BoolSlice(v) => match v.get(i) {
                Some(b) => {
                    crate::types::bool_from_stored(*b).map_or(ScalarRef::Null, ScalarRef::Bool)
                }
                None => ScalarRef::Null,
            },
            Vector::BoolVec(v) => match v.get(i) {
                Some(Some(b)) => ScalarRef::Bool(*b),
                _ => ScalarRef::Null,
            },
            Vector::ShortSlice(v) => match v.get(i) {
                Some(x) if *x != SHORT_NULL => ScalarRef::Long(i64::from(*x)),
                _ => ScalarRef::Null,
            },
            Vector::IntSlice(v) => match v.get(i) {
                Some(x) if *x != INT_NULL => ScalarRef::Long(i64::from(*x)),
                _ => ScalarRef::Null,
            },
            Vector::LongSlice(v) => match v.get(i) {
                Some(x) if *x != LONG_NULL => ScalarRef::Long(*x),
                _ => ScalarRef::Null,
            },
            Vector::LongVec(v) => match v.get(i) {
                Some(Some(x)) => ScalarRef::Long(*x),
                _ => ScalarRef::Null,
            },
            Vector::RealSlice(v) => match v.get(i) {
                Some(x) if !x.is_nan() => ScalarRef::Float(f64::from(*x)),
                _ => ScalarRef::Null,
            },
            Vector::FloatSlice(v) => match v.get(i) {
                // Canonical bits = storage NULL; an escaped payload
                // is a computed NaN in a relation chunk (see
                // `F64Col::get`).
                Some(x) if x.to_bits() != crate::types::FLOAT_NULL_BITS => ScalarRef::Float(*x),
                _ => ScalarRef::Null,
            },
            Vector::FloatVec(v) => match v.get(i) {
                // Computed vector: NaN is a genuine value (H7).
                Some(Some(x)) => ScalarRef::Float(*x),
                _ => ScalarRef::Null,
            },
            Vector::TimestampSlice(v) => match v.get(i) {
                Some(x) if *x != TIMESTAMP_NULL => ScalarRef::Timestamp(*x),
                _ => ScalarRef::Null,
            },
            Vector::TimestampVec(v) => match v.get(i) {
                Some(Some(x)) => ScalarRef::Timestamp(*x),
                _ => ScalarRef::Null,
            },
            Vector::SymbolSlice(v) => match v.get(i) {
                Some(x) if *x != SYMBOL_NULL => ScalarRef::Symbol(*x),
                _ => ScalarRef::Null,
            },
            Vector::TextVec(v) => match v.get(i) {
                Some(Some(s)) => ScalarRef::Text(s),
                _ => ScalarRef::Null,
            },
            Vector::BoolOptSlice(v) => match v.get(i) {
                Some(Some(b)) => ScalarRef::Bool(*b),
                _ => ScalarRef::Null,
            },
            Vector::TextSlice(v) => match v.get(i) {
                Some(Some(s)) => ScalarRef::Text(s),
                _ => ScalarRef::Null,
            },
            Vector::Numeric8Slice { coeff, scale } => match coeff.get(i) {
                Some(c) if *c != NUMERIC8_NULL => ScalarRef::Numeric8(*c, *scale),
                _ => ScalarRef::Null,
            },
            Vector::Numeric16Slice { coeff, scale } => match coeff.get(i) {
                Some(c) if *c != NUMERIC16_NULL => ScalarRef::Numeric16(*c, *scale),
                _ => ScalarRef::Null,
            },
            Vector::NumericVec(v) => match v.get(i) {
                Some(Some(d)) => ScalarRef::Decimal(d),
                _ => ScalarRef::Null,
            },
            Vector::NumericOptSlice(v) => match v.get(i) {
                Some(Some(d)) => ScalarRef::Decimal(d),
                _ => ScalarRef::Null,
            },
            Vector::NumericVar {
                offsets,
                blob,
                decoded,
            } => {
                let values = decoded.get_or_init(|| decode_numeric_var(offsets, blob));
                match values.get(i) {
                    Some(Some(d)) => ScalarRef::Decimal(d),
                    _ => ScalarRef::Null,
                }
            }
            Vector::TextVarSlice { offsets, blob, .. } => {
                match text_var_scalar_at(offsets, blob, i) {
                    Some(s) => ScalarRef::Text(s),
                    None => ScalarRef::Null,
                }
            }
            Vector::UuidSlice(v) => match v.get(i) {
                Some(u) if !u.is_null() => ScalarRef::Uuid(*u),
                _ => ScalarRef::Null,
            },
            Vector::UuidVec(v) => match v.get(i) {
                Some(Some(u)) => ScalarRef::Uuid(*u),
                _ => ScalarRef::Null,
            },
            Vector::UuidOptSlice(v) => match v.get(i) {
                Some(Some(u)) => ScalarRef::Uuid(*u),
                _ => ScalarRef::Null,
            },
            Vector::IntervalVec(v) => match v.get(i) {
                Some(Some(iv)) => ScalarRef::Interval(*iv),
                _ => ScalarRef::Null,
            },
        }
    }

    /// Materialize row `i` as a [`Value`].
    pub fn get_value(&self, i: usize, dict: &SymSnapshot) -> Value {
        self.get_scalar(i, dict).to_value(dict)
    }

    /// Whether any of the first `len` rows is NULL, mirroring
    /// [`Vector::get_scalar`] exactly (sentinels, NaN-as-NULL for
    /// float slices, out-of-range reads as NULL). Slice/vector
    /// variants scan their storage directly — no per-row
    /// `ScalarRef` materialisation — which keeps the STRICT
    /// guard's no-NULL fast path (review F11) at typed-kernel
    /// speed. Exotic variants fall back to the `get_scalar` loop.
    pub fn any_null_in(&self, len: usize, dict: &SymSnapshot) -> bool {
        let n = len;
        match self {
            Vector::Const(v) => n > 0 && v.is_null(),
            Vector::BoolSlice(v) => v.len() < n,
            Vector::BoolVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::ShortSlice(v) => v.len() < n || v[..n].contains(&SHORT_NULL),
            Vector::IntSlice(v) => v.len() < n || v[..n].contains(&INT_NULL),
            Vector::LongSlice(v) => v.len() < n || v[..n].contains(&LONG_NULL),
            Vector::LongVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::RealSlice(v) => v.len() < n || v[..n].iter().any(|x| x.is_nan()),
            Vector::FloatSlice(v) => {
                v.len() < n
                    || v[..n]
                        .iter()
                        .any(|x| x.to_bits() == crate::types::FLOAT_NULL_BITS)
            }
            Vector::FloatVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::TimestampSlice(v) => v.len() < n || v[..n].contains(&TIMESTAMP_NULL),
            Vector::TimestampVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::SymbolSlice(v) => v.len() < n || v[..n].contains(&SYMBOL_NULL),
            Vector::TextVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            _ => (0..n).any(|i| self.get_scalar(i, dict).is_null()),
        }
    }
}

/// One column available to a [`ChunkView`]: either a storage slice
/// (base tables) or a borrowed optional vector from a materialised
/// relation (joins / derived tables, where bool and text columns can
/// be NULL and text has no storage slice form).
pub enum ChunkCol<'a> {
    /// Storage slice borrowed from a partition.
    Storage(ColumnSlice<'a>),
    /// Optional bools borrowed from a materialised relation.
    BoolOpt(&'a [Option<bool>]),
    /// Optional text borrowed from a materialised relation.
    Text(&'a [Option<String>]),
    /// Optional exact decimals borrowed from a materialised relation.
    Numeric(&'a [Option<Decimal>]),
    /// Optional UUIDs borrowed from a materialised relation.
    Uuid(&'a [Option<crate::uuid::Uuid>]),
}

/// A view of one chunk (≤64Ki rows) of one partition: the referenced
/// columns pre-sliced to the chunk range, plus the query's symbol
/// snapshot and `now()` value.
pub struct ChunkView<'a> {
    /// Per-schema-index column slices sub-sliced to this chunk
    /// (`None` for unreferenced columns).
    pub slices: Vec<Option<ChunkCol<'a>>>,
    /// Rows in this chunk.
    pub len: usize,
    /// Tombstone state for the owning partition (§10.1), when the
    /// chunk comes from a disk partition with a live `.deleted`
    /// pointer. `None` = no tombstones (every pre-DELETE path).
    /// Owned `Arc` (one refcount bump per 64Ki-row chunk) so the
    /// borrowed chunk view needs no extra lifetime.
    pub deleted: Option<std::sync::Arc<crate::partition::DeletedState>>,
    /// Physical row index of this chunk's first row in its
    /// partition (0 for materialised relations). Tombstone bits are
    /// addressed `base_row + i`.
    pub base_row: usize,
    /// Symbol dictionary snapshot for the query.
    pub dict: &'a SymSnapshot,
    /// Query-wide `now()` (ns since epoch).
    pub now_ns: i64,
}

impl<'a> ChunkView<'a> {
    /// Whether local row `i` is tombstoned (always false without a
    /// tombstone state).
    pub fn deleted_at(&self, i: usize) -> bool {
        match &self.deleted {
            Some(state) => state.is_deleted(self.base_row + i),
            None => false,
        }
    }

    /// Whether any row in this chunk is tombstoned (the §10.2 gate
    /// for the chunk's physical range).
    pub fn any_deleted(&self) -> bool {
        match &self.deleted {
            Some(state) => state.any_deleted_in(self.base_row..self.base_row + self.len),
            None => false,
        }
    }

    /// Borrow schema column `idx` as a vector over this chunk.
    pub fn column_vector(&self, idx: usize) -> Result<Vector<'a>> {
        let slice = self
            .slices
            .get(idx)
            .and_then(|s| s.as_ref())
            .ok_or_else(|| Error::UnknownColumn(format!("column index {idx}")))?;
        Ok(match slice {
            ChunkCol::Storage(ColumnSlice::Bool(v)) => Vector::BoolSlice(v),
            ChunkCol::Storage(ColumnSlice::Short(v)) => Vector::ShortSlice(v),
            ChunkCol::Storage(ColumnSlice::Int(v)) => Vector::IntSlice(v),
            ChunkCol::Storage(ColumnSlice::Long(v)) => Vector::LongSlice(v),
            ChunkCol::Storage(ColumnSlice::Real(v)) => Vector::RealSlice(v),
            ChunkCol::Storage(ColumnSlice::Float(v)) => Vector::FloatSlice(v),
            ChunkCol::Storage(ColumnSlice::Symbol(v)) => Vector::SymbolSlice(v),
            ChunkCol::Storage(ColumnSlice::Timestamp(v)) => Vector::TimestampSlice(v),
            ChunkCol::Storage(ColumnSlice::Numeric8 { coeff, scale }) => Vector::Numeric8Slice {
                coeff,
                scale: *scale,
            },
            ChunkCol::Storage(ColumnSlice::Numeric16 { coeff, scale }) => Vector::Numeric16Slice {
                coeff,
                scale: *scale,
            },
            ChunkCol::Storage(ColumnSlice::NumericVar { offsets, blob }) => Vector::NumericVar {
                offsets,
                blob,
                decoded: std::sync::OnceLock::new(),
            },
            ChunkCol::Storage(ColumnSlice::TextVar {
                offsets,
                blob,
                dense,
            }) => {
                // Round 2 (#226): borrow the offset-pair instead of
                // materialising owned strings per chunk; generic
                // paths resolve spans via `get_scalar`, fast paths
                // compare/hash resolved bytes directly. Round 3
                // carries the dense-id view into the fast kernels.
                Vector::TextVarSlice {
                    offsets,
                    blob,
                    dense: *dense,
                }
            }
            ChunkCol::Storage(ColumnSlice::Uuid(v)) => Vector::UuidSlice(v),
            ChunkCol::BoolOpt(v) => Vector::BoolOptSlice(v),
            ChunkCol::Text(v) => Vector::TextSlice(v),
            ChunkCol::Numeric(v) => Vector::NumericOptSlice(v),
            ChunkCol::Uuid(v) => Vector::UuidOptSlice(v),
        })
    }
}

/// Sub-slice a column slice to `range`, clamping to the slice length
/// (never panics on a short/corrupt column: out-of-range reads yield
/// short slices whose missing rows extract as NULL).
pub fn sub_slice<'a>(slice: ColumnSlice<'a>, range: Range<usize>) -> ColumnSlice<'a> {
    fn clamp<'a, T>(v: &'a [T], range: &Range<usize>) -> &'a [T] {
        let start = range.start.min(v.len());
        let end = range.end.min(v.len()).max(start);
        v.get(start..end).unwrap_or(&[])
    }
    match slice {
        ColumnSlice::Bool(v) => ColumnSlice::Bool(clamp(v, &range)),
        ColumnSlice::Short(v) => ColumnSlice::Short(clamp(v, &range)),
        ColumnSlice::Int(v) => ColumnSlice::Int(clamp(v, &range)),
        ColumnSlice::Long(v) => ColumnSlice::Long(clamp(v, &range)),
        ColumnSlice::Real(v) => ColumnSlice::Real(clamp(v, &range)),
        ColumnSlice::Float(v) => ColumnSlice::Float(clamp(v, &range)),
        ColumnSlice::Symbol(v) => ColumnSlice::Symbol(clamp(v, &range)),
        ColumnSlice::Timestamp(v) => ColumnSlice::Timestamp(clamp(v, &range)),
        ColumnSlice::Numeric8 { coeff, scale } => ColumnSlice::Numeric8 {
            coeff: clamp(coeff, &range),
            scale,
        },
        ColumnSlice::Numeric16 { coeff, scale } => ColumnSlice::Numeric16 {
            coeff: clamp(coeff, &range),
            scale,
        },
        ColumnSlice::NumericVar { offsets, blob } => {
            // Offsets are absolute into `blob`, so keep the whole blob
            // and sub-slice only the offset boundary list (rows + 1).
            let start = range.start.min(offsets.len().saturating_sub(1));
            let end = range.end.min(offsets.len().saturating_sub(1)).max(start);
            ColumnSlice::NumericVar {
                offsets: &offsets[start..=end],
                blob,
            }
        }
        ColumnSlice::TextVar {
            offsets,
            blob,
            dense,
        } => {
            let start = range.start.min(offsets.len().saturating_sub(1));
            let end = range.end.min(offsets.len().saturating_sub(1)).max(start);
            ColumnSlice::TextVar {
                offsets: &offsets[start..=end],
                blob,
                dense: dense.map(|d| crate::types::TextVarDense {
                    ids: &d.ids[start..end.min(d.ids.len())],
                    dict: d.dict,
                    index: d.index,
                    dict_bytes: d.dict_bytes,
                }),
            }
        }
        ColumnSlice::Uuid(v) => ColumnSlice::Uuid(clamp(v, &range)),
    }
}

/// Build a typed vector from per-row values (normalizing sentinels).
pub fn build_typed_vector(values: Vec<Value>, ty: SqlType) -> Result<Vector<'static>> {
    Ok(match ty {
        SqlType::Bool => Vector::BoolVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Bool(b) => Some(b),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Short => Vector::LongVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<i64>> {
                    Ok(match v {
                        Value::Long(x) => Some(i64::from(checked_short(x)?)),
                        Value::Float(f) => Some(i64::from(checked_short(float_to_i64_round(f)?)?)),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<i64>>>>()?,
        ),
        SqlType::Int => Vector::LongVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<i64>> {
                    Ok(match v {
                        Value::Long(x) => Some(i64::from(checked_int(x)?)),
                        Value::Float(f) => Some(i64::from(checked_int(float_to_i64_round(f)?)?)),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<i64>>>>()?,
        ),
        SqlType::Long => Vector::LongVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<i64>> {
                    Ok(match v {
                        Value::Long(x) => Some(x),
                        Value::Float(f) => Some(float_to_i64_round(f)?),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<i64>>>>()?,
        ),
        // Computed NaN is a genuine FloatVec value (Some), distinct
        // from NULL (None) — H7. Storage NaNs never arrive as
        // Value::Float.
        SqlType::Real => Vector::FloatVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Float(f) => Some(f64::from(f as f32)),
                    Value::Long(x) => Some(f64::from(x as f32)),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Float => Vector::FloatVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Float(f) => Some(f),
                    Value::Long(x) => Some(x as f64),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Numeric(tm) => Vector::NumericVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<Decimal>> {
                    Ok(match v {
                        Value::Null => None,
                        Value::Numeric(d) => Some(d.apply_precision_scale(
                            crate::types::numeric_precision(tm),
                            crate::types::numeric_scale(tm),
                        )?),
                        Value::Long(x) => Some(Decimal::from_i64(x).apply_precision_scale(
                            crate::types::numeric_precision(tm),
                            crate::types::numeric_scale(tm),
                        )?),
                        Value::Float(f) => Some(Decimal::from_f64(f).apply_precision_scale(
                            crate::types::numeric_precision(tm),
                            crate::types::numeric_scale(tm),
                        )?),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<Decimal>>>>()?,
        ),
        SqlType::Timestamp => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Timestamp(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else {
                            Some(ns)
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Date => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Date(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else {
                            Some(ns)
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Time => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Time(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else if ns == NS_PER_DAY {
                            // Preserve the distinct parsed 24:00:00
                            // maximum (PG); only arithmetic wraps it.
                            // Genuine timestamp->time casts already
                            // wrapped at the scalar cast stage.
                            Some(ns)
                        } else {
                            Some(ns.rem_euclid(NS_PER_DAY))
                        }
                    }
                    // `TimestampVec` erases the TIME tag, so a
                    // `Timestamp(NS_PER_DAY)` reaching this TIME-typed
                    // builder via a tag-erasing carrier is the
                    // preserved 24:00 case; scalar timestamp->time
                    // casts produce `Value::Time(0)` above instead.
                    Value::Timestamp(ns) => {
                        if ns == NS_PER_DAY {
                            Some(ns)
                        } else {
                            Some(ns.rem_euclid(NS_PER_DAY))
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::TimestampTz => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::TimestampTz(ns) | Value::Timestamp(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else {
                            Some(ns)
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Interval => Vector::IntervalVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Interval(iv) => Some(iv),
                    Value::Long(ns) => Some(PgInterval {
                        months: 0,
                        days: 0,
                        ns,
                    }),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Text
        | SqlType::Symbol
        | SqlType::TypedText(_, _)
        | SqlType::Json
        | SqlType::Jsonb
        | SqlType::Array(_) => Vector::TextVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Text(s) => Some(s),
                    other => other.to_text(),
                })
                .collect(),
        ),
        SqlType::Null => Vector::TextVec(values.into_iter().map(|_| None).collect()),
        SqlType::Uuid => Vector::UuidVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Uuid(u) => (!u.is_null()).then_some(u),
                    Value::Text(s) => crate::uuid::Uuid::parse(&s).and_then(|u| u.checked()).ok(),
                    _ => None,
                })
                .collect(),
        ),
    })
}

// ---------------------------------------------------------------------------
// Typed column views and fast kernels (comparisons, arithmetic, tri-state
// predicate evaluation). These mirror `get_scalar` null semantics per
// vector variant exactly: storage sentinels are NULL for slices, `None`
// is NULL for owned vectors.
// ---------------------------------------------------------------------------

/// Integer/timestamp column view for typed kernels.
pub(crate) enum I64Col<'a> {
    /// Borrowed storage slice (`i64::MIN` is NULL).
    Slice(&'a [i64]),
    /// Borrowed smallint slice (`i16::MIN` is NULL), widened on read.
    Short(&'a [i16]),
    /// Borrowed integer slice (`i32::MIN` is NULL), widened on read.
    Int(&'a [i32]),
    /// Owned values (`None` is NULL).
    Opt(&'a [Option<i64>]),
    /// Broadcast constant.
    Const(Option<i64>),
}

impl I64Col<'_> {
    #[inline(always)]
    pub(crate) fn get(&self, i: usize) -> Option<i64> {
        match self {
            I64Col::Slice(s) => {
                let v = s[i];
                (v != LONG_NULL).then_some(v)
            }
            I64Col::Short(s) => {
                let v = s[i];
                (v != SHORT_NULL).then_some(i64::from(v))
            }
            I64Col::Int(s) => {
                let v = s[i];
                (v != INT_NULL).then_some(i64::from(v))
            }
            I64Col::Opt(s) => s[i],
            I64Col::Const(c) => *c,
        }
    }
}

/// Float column view for typed kernels (NaN is NULL).
pub(crate) enum F64Col<'a> {
    /// Borrowed storage slice.
    Slice(&'a [f64]),
    /// Borrowed real slice, widened to `f64` on read (exact).
    Real(&'a [f32]),
    /// Owned values.
    Opt(&'a [Option<f64>]),
    /// Broadcast constant.
    Const(Option<f64>),
}

impl F64Col<'_> {
    #[inline(always)]
    pub(crate) fn get(&self, i: usize) -> Option<f64> {
        match self {
            F64Col::Slice(s) => {
                let v = s[i];
                // Only the canonical quiet-NaN pattern is the NULL
                // sentinel. Storage slices carry nothing else (any
                // stored NaN is written canonical), and executor
                // relation chunks mark a *computed* NaN with an
                // escaped payload (see FLOAT_NULL_BITS), which must
                // read here as a genuine value — this is what lets
                // `stddev`/`avg` over a VALUES/derived column see a
                // computed NaN instead of skipping it as NULL.
                (v.to_bits() != crate::types::FLOAT_NULL_BITS).then_some(v)
            }
            F64Col::Real(s) => {
                let v = s[i];
                (!v.is_nan()).then_some(f64::from(v))
            }
            F64Col::Opt(s) => s[i],
            F64Col::Const(c) => *c,
        }
    }
}

/// Boolean column view for typed kernels.
pub(crate) enum BoolCol<'a> {
    /// Borrowed storage bytes (0=false, 1=true, 2=NULL sentinel).
    Slice(&'a [u8]),
    /// Owned values.
    Opt(&'a [Option<bool>]),
    /// Broadcast constant.
    Const(Option<bool>),
}

impl BoolCol<'_> {
    #[inline(always)]
    pub(crate) fn get(&self, i: usize) -> Option<bool> {
        match self {
            BoolCol::Slice(s) => crate::types::bool_from_stored(s[i]),
            BoolCol::Opt(s) => s[i],
            BoolCol::Const(c) => *c,
        }
    }
}

/// Numeric column view (either integer or float flavour).
pub(crate) enum NumCol<'a> {
    /// Integer flavour.
    I(I64Col<'a>),
    /// Float flavour.
    F(F64Col<'a>),
}

impl NumCol<'_> {
    #[inline(always)]
    pub(crate) fn get_f64(&self, i: usize) -> Option<f64> {
        match self {
            NumCol::I(c) => c.get(i).map(|v| v as f64),
            NumCol::F(c) => c.get(i),
        }
    }
}

/// View a vector as an integer column, if it is one of the integer
/// flavours (long/timestamp slices and vecs, integer/NULL constants).
pub(crate) fn i64_col<'a>(v: &'a Vector<'a>) -> Option<I64Col<'a>> {
    match v {
        Vector::LongSlice(s) | Vector::TimestampSlice(s) => Some(I64Col::Slice(s)),
        Vector::ShortSlice(s) => Some(I64Col::Short(s)),
        Vector::IntSlice(s) => Some(I64Col::Int(s)),
        Vector::LongVec(s) | Vector::TimestampVec(s) => Some(I64Col::Opt(s)),
        Vector::Const(Value::Long(x)) | Vector::Const(Value::Timestamp(x)) => {
            Some(I64Col::Const(Some(*x)))
        }
        Vector::Const(Value::Null) => Some(I64Col::Const(None)),
        _ => None,
    }
}

/// View a vector as a float column, if it is one of the float flavours.
pub(crate) fn f64_col<'a>(v: &'a Vector<'a>) -> Option<F64Col<'a>> {
    match v {
        Vector::FloatSlice(s) => Some(F64Col::Slice(s)),
        Vector::RealSlice(s) => Some(F64Col::Real(s)),
        Vector::FloatVec(s) => Some(F64Col::Opt(s)),
        Vector::Const(Value::Float(f)) => Some(F64Col::Const(Some(*f))),
        Vector::Const(Value::Null) => Some(F64Col::Const(None)),
        _ => None,
    }
}

/// View a vector as a boolean column, if it is one.
pub(crate) fn bool_col<'a>(v: &'a Vector<'a>) -> Option<BoolCol<'a>> {
    match v {
        Vector::BoolSlice(s) => Some(BoolCol::Slice(s)),
        Vector::BoolVec(s) => Some(BoolCol::Opt(s)),
        Vector::BoolOptSlice(s) => Some(BoolCol::Opt(s)),
        Vector::Const(Value::Bool(b)) => Some(BoolCol::Const(Some(*b))),
        Vector::Const(Value::Null) => Some(BoolCol::Const(None)),
        _ => None,
    }
}

/// View a vector as a numeric column (integer or float flavour).
pub(crate) fn num_col<'a>(v: &'a Vector<'a>) -> Option<NumCol<'a>> {
    i64_col(v)
        .map(NumCol::I)
        .or_else(|| f64_col(v).map(NumCol::F))
}

/// `f64` operand source for the Float/Real typed kernels: the plain
/// integer/float column views, or any exact-decimal vector read
/// through `Decimal::to_f64` (the same conversion `scalar_as_f64`
/// applies per row — fixed-tier coefficients and materialised
/// decimals included). Without the decimal arm, a PG-float result
/// over a numeric operand (`px * 1.0`, `bsz * 1.0 / (bsz + asz)`)
/// declined the typed kernel and fell back to per-row scalar
/// `Decimal` arithmetic.
enum F64Src<'a> {
    Num(NumCol<'a>),
    Dec(&'a Vector<'a>),
}

impl F64Src<'_> {
    #[inline]
    fn get(&self, i: usize) -> Option<f64> {
        match self {
            F64Src::Num(c) => c.get_f64(i),
            F64Src::Dec(v) => vector_decimal_at(v, i).and_then(|d| {
                let f = d.to_f64();
                (!f.is_nan()).then_some(f)
            }),
        }
    }
}

fn f64_src<'a>(v: &'a Vector<'a>) -> Option<F64Src<'a>> {
    if let Some(c) = num_col(v) {
        Some(F64Src::Num(c))
    } else if vector_decimal_capable(v) {
        Some(F64Src::Dec(v))
    } else {
        None
    }
}

/// Exact decimal at row `i` of a numeric-family vector (`None` for
/// SQL NULL and for non-numeric vectors; callers gate on
/// [`vector_decimal_capable`] when falling back matters).
pub(crate) fn vector_decimal_at(v: &Vector<'_>, i: usize) -> Option<Decimal> {
    match v {
        Vector::Const(value) => scalar_to_decimal(value_scalar(value)).ok().flatten(),
        Vector::Numeric8Slice { coeff, scale } => coeff
            .get(i)
            .and_then(|c| (*c != NUMERIC8_NULL).then(|| Decimal::from_coeff8(*c, *scale))),
        Vector::Numeric16Slice { coeff, scale } => coeff
            .get(i)
            .and_then(|c| (*c != NUMERIC16_NULL).then(|| Decimal::from_coeff16(*c, *scale))),
        Vector::NumericVec(v) => v.get(i).cloned().flatten(),
        Vector::NumericOptSlice(v) => v.get(i).cloned().flatten(),
        Vector::NumericVar {
            offsets,
            blob,
            decoded,
        } => decoded
            .get_or_init(|| decode_numeric_var(offsets, blob))
            .get(i)
            .cloned()
            .flatten(),
        Vector::LongSlice(s) => s
            .get(i)
            .and_then(|x| (*x != LONG_NULL).then(|| Decimal::from_i64(*x))),
        Vector::ShortSlice(s) => s
            .get(i)
            .and_then(|x| (*x != SHORT_NULL).then(|| Decimal::from_i64(i64::from(*x)))),
        Vector::IntSlice(s) => s
            .get(i)
            .and_then(|x| (*x != INT_NULL).then(|| Decimal::from_i64(i64::from(*x)))),
        Vector::LongVec(s) => s.get(i).copied().flatten().map(Decimal::from_i64),
        Vector::FloatSlice(s) => s
            .get(i)
            .filter(|x| x.to_bits() != crate::types::FLOAT_NULL_BITS)
            .map(|x| Decimal::from_f64(*x)),
        Vector::RealSlice(s) => s
            .get(i)
            .filter(|x| !x.is_nan())
            .map(|x| Decimal::from_f32(*x)),
        Vector::FloatVec(s) => s
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(Decimal::from_f64),
        _ => None,
    }
}

/// Whether [`vector_decimal_at`] can read every flavour of this
/// vector (used to decide typed-kernel applicability).
pub(crate) fn vector_decimal_capable(v: &Vector<'_>) -> bool {
    match v {
        Vector::Const(value) => scalar_to_decimal(value_scalar(value)).is_ok(),
        Vector::Numeric8Slice { .. }
        | Vector::Numeric16Slice { .. }
        | Vector::NumericVec(_)
        | Vector::NumericOptSlice(_)
        | Vector::NumericVar { .. }
        | Vector::LongSlice(_)
        | Vector::ShortSlice(_)
        | Vector::IntSlice(_)
        | Vector::LongVec(_)
        | Vector::FloatSlice(_)
        | Vector::RealSlice(_)
        | Vector::FloatVec(_) => true,
        _ => false,
    }
}

fn cmp_hit(op: BinaryOp, ord: Ordering) -> bool {
    match op {
        BinaryOp::Eq => ord == Ordering::Equal,
        BinaryOp::NotEq => ord != Ordering::Equal,
        BinaryOp::Lt => ord == Ordering::Less,
        BinaryOp::LtEq => ord != Ordering::Greater,
        BinaryOp::Gt => ord == Ordering::Greater,
        BinaryOp::GtEq => ord != Ordering::Less,
        _ => false,
    }
}

fn rev_cmp(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::GtEq => BinaryOp::LtEq,
        other => other,
    }
}

/// Map a boolean hit to the tri-state encoding (1 = true, 0 = false).
fn tri_hit(hit: bool) -> i8 {
    if hit {
        1
    } else {
        0
    }
}

fn cmp_i64_tri(op: BinaryOp, a: &I64Col<'_>, b: &I64Col<'_>, len: usize) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(x), Some(y)) => tri_hit(cmp_hit(op, x.cmp(&y))),
            _ => -1,
        });
    }
    out
}

fn cmp_f64_tri(op: BinaryOp, a: &F64Col<'_>, b: &F64Col<'_>, len: usize) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(x), Some(y)) => tri_hit(cmp_hit(op, cmp_f64_pg(x, y))),
            _ => -1,
        });
    }
    out
}

fn cmp_bool_tri(op: BinaryOp, a: &BoolCol<'_>, b: &BoolCol<'_>, len: usize) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(x), Some(y)) => tri_hit(cmp_hit(op, x.cmp(&y))),
            _ => -1,
        });
    }
    out
}

/// Exact `i64 -> f64` conversion check (round-trips through `i64`).
fn i64_exact_as_f64(x: i64) -> bool {
    let f = x as f64;
    (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f) && f as i64 == x
}

/// Constant as `f64` for the float fast path: outer `None` means "not
/// convertible here" (caller falls back to the generic path); inner
/// `None` means SQL NULL.
pub(crate) fn const_f64_of(v: &Value) -> Option<Option<f64>> {
    match v {
        Value::Float(f) => Some(Some(*f)),
        Value::Long(x) if i64_exact_as_f64(*x) => Some(Some(*x as f64)),
        Value::Null => Some(None),
        _ => None,
    }
}

/// Constant as `i64` for the integer fast path (integral floats in range
/// convert exactly, mirroring `compare_long_float`).
pub(crate) fn const_i64_of(v: &Value) -> Option<Option<i64>> {
    match v {
        Value::Long(x) | Value::Timestamp(x) => Some(Some(*x)),
        Value::Float(f) => {
            if f.is_nan() {
                // A NaN constant is a genuine value (PG ordering), not
                // NULL: decline so the caller uses the generic path.
                None
            } else if *f == f.trunc()
                && *f >= -9_223_372_036_854_775_808.0
                && *f < 9_223_372_036_854_775_808.0
            {
                Some(Some(*f as i64))
            } else {
                None
            }
        }
        Value::Null => Some(None),
        _ => None,
    }
}

/// Float slice vs constant comparison kernel: the operator is matched
/// once, outside the row loop. Only the canonical quiet-NaN bits are
/// NULL (storage sentinel); a genuine NaN (escaped payload in a
/// relation chunk, or any payload in a computed slice) compares under
/// PostgreSQL ordering: NaN equals NaN and is greater than every
/// non-NaN value, including ±Inf. The per-element form is the
/// branch-free equivalent of `cmp_hit(op, cmp_f64_pg(v, c))` (see
/// [`cmp_f64_const_hit`]); a NaN constant is dispatched once above.
#[inline]
#[allow(clippy::eq_op)] // `v != v` is the NaN test the `>`/`>=` arms need
fn cmp_f64_slice_const(s: &[f64], c: f64, op: BinaryOp) -> Vec<i8> {
    let is_null = |v: f64| v.to_bits() == crate::types::FLOAT_NULL_BITS;
    // A NaN constant is dispatched once, outside the loop: every
    // non-NaN `v` is Less than it and a genuine NaN `v` is Equal
    // (see `cmp_f64_const_hit`). The hot non-NaN-`c` arms below use
    // plain IEEE compares (plus `v != v` for `>`/`>=`, where a NaN
    // `v` wins under PG ordering) so the loop vectorises exactly
    // like the pre-round-4 kernel; semantics are unchanged.
    if c.is_nan() {
        return match op {
            BinaryOp::Eq | BinaryOp::GtEq => s
                .iter()
                .map(|&v| if is_null(v) { -1 } else { tri_hit(v.is_nan()) })
                .collect(),
            BinaryOp::NotEq | BinaryOp::Lt => s
                .iter()
                .map(|&v| if is_null(v) { -1 } else { tri_hit(!v.is_nan()) })
                .collect(),
            BinaryOp::LtEq => s.iter().map(|&v| if is_null(v) { -1 } else { 1 }).collect(),
            BinaryOp::Gt => s.iter().map(|&v| if is_null(v) { -1 } else { 0 }).collect(),
            _ => s
                .iter()
                .map(|&v| if !is_null(v) { 0 } else { -1 })
                .collect(),
        };
    }
    match op {
        BinaryOp::Eq => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v == c) })
            .collect(),
        BinaryOp::NotEq => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v != c) })
            .collect(),
        BinaryOp::Lt => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v < c) })
            .collect(),
        BinaryOp::LtEq => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v <= c) })
            .collect(),
        BinaryOp::Gt => s
            .iter()
            .map(|&v| {
                if is_null(v) {
                    -1
                } else {
                    tri_hit((v > c) | (v != v))
                }
            })
            .collect(),
        BinaryOp::GtEq => s
            .iter()
            .map(|&v| {
                if is_null(v) {
                    -1
                } else {
                    tri_hit((v >= c) | (v != v))
                }
            })
            .collect(),
        _ => s
            .iter()
            .map(|&v| if !is_null(v) { 0 } else { -1 })
            .collect(),
    }
}

/// Integer/timestamp slice vs constant comparison kernel (operator
/// matched once). The NULL sentinel is NULL.
#[inline]
/// Text-var slice vs constant bytes (round 2, #226): resolve each
/// row's span (literal inline, dictionary reference via target) and
/// compare bytes — no `String` allocation per row, NULL rows tri -1.
/// Round 3 (#226): when the partition carries dense ids, scan those
/// exactly like main's dictionary-id path — `=`/`<>` resolve the
/// constant to one dense id and compare ids; ordering operators
/// evaluate the comparison once per distinct id.
fn cmp_text_var_const(
    offsets: &[u64],
    blob: &[u8],
    dense: Option<&crate::types::TextVarDense<'_>>,
    c: &[u8],
    op: BinaryOp,
    len: usize,
) -> Vec<i8> {
    use std::cmp::Ordering;
    let tri_of = |b: &[u8]| -> i8 {
        let ord = b.cmp(c);
        let hit = match op {
            BinaryOp::Eq => ord == Ordering::Equal,
            BinaryOp::NotEq => ord != Ordering::Equal,
            BinaryOp::Lt => ord == Ordering::Less,
            BinaryOp::LtEq => ord != Ordering::Greater,
            BinaryOp::Gt => ord == Ordering::Greater,
            BinaryOp::GtEq => ord != Ordering::Less,
            _ => false,
        };
        tri_hit(hit)
    };
    if let Some(dense) = dense.filter(|d| d.ids.len() >= len) {
        let ids = &dense.ids[..len];
        if matches!(op, BinaryOp::Eq | BinaryOp::NotEq) {
            let negated = op == BinaryOp::NotEq;
            // Round 4 (#226): branch-free arithmetic select (hit /
            // null terms) so the loop vectorizes like the symbol
            // kernel; the branchy map form measured ~7x the
            // scan-over-baseline of pristine on warm decomps.
            let hit_tri: i32 = tri_hit(!negated) as i32;
            let miss_tri: i32 = tri_hit(negated) as i32;
            let mut out = vec![0i8; len];
            match dense.id_of(blob, c) {
                Some(target) => {
                    for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                        let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                        let hit = i32::from(id == target);
                        *slot = (miss_tri + (hit_tri - miss_tri) * hit + (-1 - miss_tri) * is_null)
                            as i8;
                    }
                }
                None => {
                    for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                        let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                        *slot = (miss_tri + (-1 - miss_tri) * is_null) as i8;
                    }
                }
            }
            return out;
        }
        // Ordering operators: one comparison per distinct value,
        // mapped over the dense ids (sentinel 2 = uncomputed).
        let mut by_id = vec![2i8; dense.dict.len()];
        let mut out = Vec::with_capacity(len);
        for &id in ids {
            if id == crate::types::TEXT_DENSE_NULL {
                out.push(-1);
                continue;
            }
            let slot = &mut by_id[id as usize];
            if *slot == 2 {
                *slot = match dense.bytes_at(blob, id) {
                    Some(b) => tri_of(b),
                    None => -1,
                };
            }
            out.push(*slot);
        }
        return out;
    }
    // Round 2 (#226): dictionary references memo by target offset in
    // a direct-mapped cache (tri-state per distinct value), so a
    // low-cardinality scan degrades to the u32-id compare shape.
    const CCACHE: usize = 8192;
    let mut cache: Vec<(u32, i8)> = vec![(u32::MAX, 0); CCACHE];
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let (Some(&lo), Some(&hi)) = (offsets.get(i), offsets.get(i + 1)) else {
            out.push(-1);
            continue;
        };
        if lo == hi {
            out.push(-1);
            continue;
        }
        let Some(span) = blob.get(lo as usize..hi as usize) else {
            out.push(-1);
            continue;
        };
        if let Some((target, _)) = crate::types::text_var_ref_parts(span) {
            let slot = (target.wrapping_mul(2654435761) >> 19) as usize & (CCACHE - 1);
            if cache[slot].0 == target {
                out.push(cache[slot].1);
                continue;
            }
            let t = match text_var_bytes_at(offsets, blob, i) {
                Some(b) => tri_of(b),
                None => -1,
            };
            cache[slot] = (target, t);
            out.push(t);
        } else {
            match text_var_bytes_at(offsets, blob, i) {
                Some(b) => out.push(tri_of(b)),
                None => out.push(-1),
            }
        }
    }
    out
}

fn cmp_i64_slice_const(s: &[i64], c: i64, op: BinaryOp) -> Vec<i8> {
    match op {
        BinaryOp::Eq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v == c) } else { -1 })
            .collect(),
        BinaryOp::NotEq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v != c) } else { -1 })
            .collect(),
        BinaryOp::Lt => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v < c) } else { -1 })
            .collect(),
        BinaryOp::LtEq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v <= c) } else { -1 })
            .collect(),
        BinaryOp::Gt => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v > c) } else { -1 })
            .collect(),
        BinaryOp::GtEq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v >= c) } else { -1 })
            .collect(),
        _ => s
            .iter()
            .map(|&v| if v != LONG_NULL { 0 } else { -1 })
            .collect(),
    }
}

/// Same-scale fixed-tier comparison kernel (§9.3): at a shared
/// scale, coefficient order is value order, so the typed loop is a
/// plain integer compare (the NULL sentinel reads as NULL).
fn cmp_num_slice_tri<T: Ord + Copy>(
    op: BinaryOp,
    a: &[T],
    b: &[T],
    null: T,
    len: usize,
) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(&x), Some(&y)) if x != null && y != null => tri_hit(cmp_hit(op, x.cmp(&y))),
            _ => -1,
        });
    }
    out
}

/// 16-byte-tier slice vs constant comparison kernel (operator
/// matched once).
#[inline]
fn cmp_i128_slice_const(s: &[i128], c: i128, op: BinaryOp) -> Vec<i8> {
    match op {
        BinaryOp::Eq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v == c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::NotEq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v != c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::Lt => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v < c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::LtEq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v <= c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::Gt => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v > c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::GtEq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v >= c)
                } else {
                    -1
                }
            })
            .collect(),
        _ => s
            .iter()
            .map(|&v| if v != NUMERIC16_NULL { 0 } else { -1 })
            .collect(),
    }
}

/// A constant's coefficient at `scale` for the same-scale kernels:
/// `Null` is an SQL NULL constant, `Exact` fits exactly, `Fallback`
/// defers to the generic scalar path.
pub(crate) enum ConstCoeff {
    Null,
    Exact(i128),
    Fallback,
}

pub(crate) fn const_coeff_at_scale(v: &Value, scale: i32) -> ConstCoeff {
    match v {
        Value::Null => ConstCoeff::Null,
        Value::Numeric(d) => match d.coeff_i128_at_scale(scale) {
            Some(c) => ConstCoeff::Exact(c),
            None => ConstCoeff::Fallback,
        },
        Value::Long(x) => match Decimal::from_i64(*x).coeff_i128_at_scale(scale) {
            Some(c) => ConstCoeff::Exact(c),
            None => ConstCoeff::Fallback,
        },
        Value::Float(f) if !f.is_nan() => match Decimal::from_f64(*f).coeff_i128_at_scale(scale) {
            Some(c) => ConstCoeff::Exact(c),
            None => ConstCoeff::Fallback,
        },
        _ => ConstCoeff::Fallback,
    }
}

/// Typed comparison producing a tri-state mask (1 = true, 0 = false,
/// -1 = NULL). Returns `Ok(None)` when no typed kernel applies and the
/// caller should use the generic scalar path (mixed column-vs-column
/// numeric types, timestamp-vs-text, symbol ordering,...).
pub(crate) fn cmp_tri(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    chunk: &ChunkView<'_>,
) -> Result<Option<Vec<i8>>> {
    let len = chunk.len;
    // Hot direct loops: slice vs broadcast constant.
    match (lv, rv) {
        (Vector::FloatSlice(s), Vector::Const(cv)) => {
            if let Some(c) = const_f64_of(cv) {
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_f64_slice_const(s, c, op),
                }));
            }
        }
        (Vector::Const(cv), Vector::FloatSlice(s)) => {
            if let Some(c) = const_f64_of(cv) {
                let rop = rev_cmp(op);
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_f64_slice_const(s, c, rop),
                }));
            }
        }
        (Vector::TimestampSlice(s), Vector::Const(Value::Text(t))) => {
            // Timestamp literal: parse once per chunk (the generic
            // scalar path would re-parse it for every row).
            if let Ok(c) = parse_timestamp_ns(t) {
                return Ok(Some(cmp_i64_slice_const(s, c, op)));
            }
        }
        (Vector::Const(Value::Text(t)), Vector::TimestampSlice(s)) => {
            if let Ok(c) = parse_timestamp_ns(t) {
                let rop = rev_cmp(op);
                return Ok(Some(cmp_i64_slice_const(s, c, rop)));
            }
        }
        (Vector::LongSlice(s) | Vector::TimestampSlice(s), Vector::Const(cv)) => {
            if let Some(c) = const_i64_of(cv) {
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_i64_slice_const(s, c, op),
                }));
            }
        }
        (Vector::Const(cv), Vector::LongSlice(s) | Vector::TimestampSlice(s)) => {
            if let Some(c) = const_i64_of(cv) {
                let rop = rev_cmp(op);
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_i64_slice_const(s, c, rop),
                }));
            }
        }
        (
            Vector::TextVarSlice {
                offsets,
                blob,
                dense,
            },
            Vector::Const(cv),
        ) => match cv {
            Value::Null => return Ok(Some(vec![-1; len])),
            Value::Text(t) => {
                return Ok(Some(cmp_text_var_const(
                    offsets,
                    blob,
                    dense.as_ref(),
                    t.as_bytes(),
                    op,
                    len,
                )));
            }
            _ => {}
        },
        (
            Vector::Const(cv),
            Vector::TextVarSlice {
                offsets,
                blob,
                dense,
            },
        ) => match cv {
            Value::Null => return Ok(Some(vec![-1; len])),
            Value::Text(t) => {
                let rop = rev_cmp(op);
                return Ok(Some(cmp_text_var_const(
                    offsets,
                    blob,
                    dense.as_ref(),
                    t.as_bytes(),
                    rop,
                    len,
                )));
            }
            _ => {}
        },
        (Vector::SymbolSlice(s), Vector::Const(cv))
        | (Vector::Const(cv), Vector::SymbolSlice(s)) => {
            if matches!(op, BinaryOp::Eq | BinaryOp::NotEq) {
                // Resolve the constant once per chunk; unknown symbols
                // never equal (without scanning strings), mirroring the
                // generic scalar semantics.
                enum Resolved {
                    NullConst,
                    Known(u32),
                    Unknown,
                }
                let resolved = match cv {
                    Value::Null => Some(Resolved::NullConst),
                    Value::Text(t) => Some(match chunk.dict.resolve(t) {
                        Some(idx) => Resolved::Known(idx),
                        None => Resolved::Unknown,
                    }),
                    _ => None,
                };
                if let Some(resolved) = resolved {
                    let negated = op == BinaryOp::NotEq;
                    return Ok(Some(match resolved {
                        Resolved::NullConst => vec![-1; len],
                        Resolved::Known(r) => s
                            .iter()
                            .map(|&idx| {
                                if idx == SYMBOL_NULL {
                                    -1
                                } else {
                                    tri_hit((idx == r) != negated)
                                }
                            })
                            .collect(),
                        Resolved::Unknown => s
                            .iter()
                            .map(|&idx| {
                                if idx == SYMBOL_NULL {
                                    -1
                                } else {
                                    tri_hit(negated)
                                }
                            })
                            .collect(),
                    }));
                }
            }
        }
        _ => {}
    }
    // Same-scale fixed-tier numeric kernels (§9.3).
    match (lv, rv) {
        (
            Vector::Numeric8Slice {
                coeff: a,
                scale: sa,
            },
            Vector::Numeric8Slice {
                coeff: b,
                scale: sb,
            },
        ) if sa == sb => {
            return Ok(Some(cmp_num_slice_tri(op, a, b, NUMERIC8_NULL, len)));
        }
        (
            Vector::Numeric16Slice {
                coeff: a,
                scale: sa,
            },
            Vector::Numeric16Slice {
                coeff: b,
                scale: sb,
            },
        ) if sa == sb => {
            return Ok(Some(cmp_num_slice_tri(op, a, b, NUMERIC16_NULL, len)));
        }
        (Vector::Numeric8Slice { coeff: a, scale }, Vector::Const(cv)) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    if let Ok(c) = i64::try_from(c) {
                        return Ok(Some(cmp_i64_slice_const(a, c, op)));
                    }
                }
                ConstCoeff::Fallback => {}
            }
        }
        (Vector::Const(cv), Vector::Numeric8Slice { coeff: a, scale }) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    if let Ok(c) = i64::try_from(c) {
                        return Ok(Some(cmp_i64_slice_const(a, c, rev_cmp(op))));
                    }
                }
                ConstCoeff::Fallback => {}
            }
        }
        (Vector::Numeric16Slice { coeff: a, scale }, Vector::Const(cv)) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    return Ok(Some(cmp_i128_slice_const(a, c, op)));
                }
                ConstCoeff::Fallback => {}
            }
        }
        (Vector::Const(cv), Vector::Numeric16Slice { coeff: a, scale }) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    return Ok(Some(cmp_i128_slice_const(a, c, rev_cmp(op))));
                }
                ConstCoeff::Fallback => {}
            }
        }
        _ => {}
    }
    // Generic typed-pair kernels.
    if let (Some(a), Some(b)) = (i64_col(lv), i64_col(rv)) {
        return Ok(Some(cmp_i64_tri(op, &a, &b, len)));
    }
    if let (Some(a), Some(b)) = (f64_col(lv), f64_col(rv)) {
        return Ok(Some(cmp_f64_tri(op, &a, &b, len)));
    }
    // A float column against an exactly-representable integer constant
    // (and vice versa for integral float constants) stays typed.
    if let Some(a) = f64_col(lv) {
        if let Vector::Const(Value::Long(x)) = rv {
            if i64_exact_as_f64(*x) {
                let b = F64Col::Const(Some(*x as f64));
                return Ok(Some(cmp_f64_tri(op, &a, &b, len)));
            }
        }
    }
    if let Some(b) = f64_col(rv) {
        if let Vector::Const(Value::Long(x)) = lv {
            if i64_exact_as_f64(*x) {
                let a = F64Col::Const(Some(*x as f64));
                return Ok(Some(cmp_f64_tri(op, &a, &b, len)));
            }
        }
    }
    if let Some(a) = i64_col(lv) {
        if let Vector::Const(cv) = rv {
            if let Some(c) = const_i64_of(cv) {
                return Ok(Some(cmp_i64_tri(op, &a, &I64Col::Const(c), len)));
            }
        }
    }
    if let Some(b) = i64_col(rv) {
        if let Vector::Const(cv) = lv {
            if let Some(c) = const_i64_of(cv) {
                return Ok(Some(cmp_i64_tri(op, &I64Col::Const(c), &b, len)));
            }
        }
    }
    if let (Some(a), Some(b)) = (bool_col(lv), bool_col(rv)) {
        return Ok(Some(cmp_bool_tri(op, &a, &b, len)));
    }
    Ok(None)
}

/// Convert a tri-state mask to a boolean vector.
fn tri_to_boolvec(tri: Vec<i8>) -> Vector<'static> {
    Vector::BoolVec(
        tri.into_iter()
            .map(|t| match t {
                1 => Some(true),
                0 => Some(false),
                _ => None,
            })
            .collect(),
    )
}

/// Typed arithmetic over numeric columns. Mirrors `apply_binary_scalar`
/// exactly (NULL propagation first, then checked integer ops with
/// division-by-zero errors; float division-by-zero and finite-input
/// overflow are errors too; computed NaN stays a value).
/// Returns `Ok(None)` when no typed kernel applies.
fn typed_arith(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    result_ty: SqlType,
    len: usize,
) -> Option<Result<Vector<'static>>> {
    // DATE operands are carried type-erased as midnight `TimestampVec` s, so
    // `i64_col` would happily feed their nanoseconds to the integer kernel.
    // `date - date` is typed `Int` but means whole *days* (see
    // `apply_binary_scalar`'s `date_diff_days` arm); raw subtraction not
    // only overflows i32 for any gap, it returns the wrong unit.
    // `DATE '…'` literals escape this kernel only because they stay a
    // `Vector::Const(Value::Date)` that `i64_col` refuses — casts and
    // columns do not. Route every DATE arithmetic expression through the
    // scalar kernel so both forms agree.
    if left_ty == SqlType::Date || right_ty == SqlType::Date {
        return None;
    }
    match result_ty {
        SqlType::Float => {
            let a = f64_src(lv)?;
            let b = f64_src(rv)?;
            // Slice×slice fast path (the common gathered/storage
            // shape): zip directly instead of per-row enum dispatch,
            // with the operator selected once outside the loop.
            // Storage NaN inputs are NULL (None); computed NaN
            // results are genuine values (Some(NaN)). Division by
            // zero is a 22012 error and finite-input overflow a
            // 22003 error, mirroring `apply_binary_scalar`.
            fn zip_arith<F: Fn(f64, f64) -> f64>(
                x: &[f64],
                y: &[f64],
                len: usize,
                is_div_op: bool,
                f: F,
            ) -> Result<Vec<Option<f64>>> {
                let n = x.len().min(y.len()).min(len);
                let mut out: Vec<Option<f64>> = Vec::with_capacity(len);
                for (&p, &q) in x[..n].iter().zip(y[..n].iter()) {
                    // Only the canonical quiet-NaN bits are the storage
                    // NULL sentinel; a genuine NaN (escaped payload)
                    // propagates through the arithmetic like PG.
                    if p.to_bits() == crate::types::FLOAT_NULL_BITS
                        || q.to_bits() == crate::types::FLOAT_NULL_BITS
                    {
                        out.push(None);
                        continue;
                    }
                    if is_div_op && q == 0.0 && !p.is_nan() {
                        return Err(Error::DivisionByZero);
                    }
                    let v = f(p, q);
                    check_float_overflow(v, p, q)?;
                    out.push(Some(v));
                }
                out.resize(len, None);
                Ok(out)
            }
            if let (
                F64Src::Num(NumCol::F(F64Col::Slice(x))),
                F64Src::Num(NumCol::F(F64Col::Slice(y))),
            ) = (&a, &b)
            {
                let is_div_op = matches!(op, BinaryOp::Divide | BinaryOp::Modulo);
                let out = match op {
                    BinaryOp::Plus => zip_arith(x, y, len, is_div_op, |p, q| p + q),
                    BinaryOp::Minus => zip_arith(x, y, len, is_div_op, |p, q| p - q),
                    BinaryOp::Multiply => zip_arith(x, y, len, is_div_op, |p, q| p * q),
                    BinaryOp::Divide => zip_arith(x, y, len, is_div_op, |p, q| p / q),
                    BinaryOp::Modulo => zip_arith(x, y, len, is_div_op, |p, q| p % q),
                    _ => return None,
                };
                return Some(out.map(Vector::FloatVec));
            }
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
                                check_float_divisor(x, y)?;
                            }
                            let v = match op {
                                BinaryOp::Plus => x + y,
                                BinaryOp::Minus => x - y,
                                BinaryOp::Multiply => x * y,
                                BinaryOp::Divide => x / y,
                                BinaryOp::Modulo => x % y,
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            Some(check_float_overflow(v, x, y)?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::FloatVec(out))
            })())
        }
        SqlType::Long => {
            // Timestamp difference: ts - ts -> long nanoseconds.
            if left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp {
                if op != BinaryOp::Minus {
                    return None;
                }
                let a = i64_col(lv)?;
                let b = i64_col(rv)?;
                return Some((|| {
                    let mut out = Vec::with_capacity(len);
                    for i in 0..len {
                        out.push(match (a.get(i), b.get(i)) {
                            (Some(x), Some(y)) => {
                                Some(x.checked_sub(y).ok_or_else(|| {
                                    overflow_err("timestamp difference overflowed")
                                })?)
                            }
                            _ => None,
                        });
                    }
                    Ok(Vector::LongVec(out))
                })());
            }
            let a = i64_col(lv)?;
            let b = i64_col(rv)?;
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            let v = match op {
                                BinaryOp::Plus => x.checked_add(y),
                                BinaryOp::Minus => x.checked_sub(y),
                                BinaryOp::Multiply => x.checked_mul(y),
                                BinaryOp::Divide => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_div(y)
                                }
                                BinaryOp::Modulo => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_rem(y)
                                }
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            Some(v.ok_or_else(|| overflow_err("integer arithmetic overflowed"))?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::LongVec(out))
            })())
        }
        SqlType::Real => {
            // Mirror `apply_binary_scalar`'s Real arm exactly: f64
            // compute, one f32 rounding of the result.
            let a = f64_src(lv)?;
            let b = f64_src(rv)?;
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
                                check_float_divisor(x, y)?;
                            }
                            let v = match op {
                                BinaryOp::Plus => x + y,
                                BinaryOp::Minus => x - y,
                                BinaryOp::Multiply => x * y,
                                BinaryOp::Divide => x / y,
                                BinaryOp::Modulo => x % y,
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            let v32 = v as f32;
                            if x.is_finite() && y.is_finite() && v32.is_infinite() {
                                return Err(Error::Overflow("value out of range: overflow".into()));
                            }
                            Some(f64::from(v32))
                        }
                        _ => None,
                    });
                }
                Ok(Vector::FloatVec(out))
            })())
        }
        SqlType::Int | SqlType::Short => {
            // Integer arithmetic checked in i64, then range-checked
            // at the result width (Int -> i32; Short results do not
            // arise from `arith_result` but are checked anyway).
            let a = i64_col(lv)?;
            let b = i64_col(rv)?;
            let check = |v: i64| -> Result<i64> {
                Ok(match result_ty {
                    SqlType::Short => i64::from(checked_short(v)?),
                    _ => i64::from(checked_int(v)?),
                })
            };
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            let v = match op {
                                BinaryOp::Plus => x.checked_add(y),
                                BinaryOp::Minus => x.checked_sub(y),
                                BinaryOp::Multiply => x.checked_mul(y),
                                BinaryOp::Divide => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_div(y)
                                }
                                BinaryOp::Modulo => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_rem(y)
                                }
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            let v =
                                v.ok_or_else(|| overflow_err("integer arithmetic overflowed"))?;
                            Some(check(v)?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::LongVec(out))
            })())
        }
        SqlType::Timestamp => {
            let a = i64_col(lv)?;
            let b = i64_col(rv)?;
            let valid = (left_ty == SqlType::Timestamp
                && right_ty.is_integer()
                && matches!(op, BinaryOp::Plus | BinaryOp::Minus))
                || (left_ty.is_integer() && right_ty == SqlType::Timestamp && op == BinaryOp::Plus);
            if !valid {
                return None;
            }
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            let v = if op == BinaryOp::Plus {
                                x.checked_add(y)
                            } else {
                                x.checked_sub(y)
                            };
                            let v =
                                v.ok_or_else(|| overflow_err("timestamp arithmetic overflowed"))?;
                            if v == TIMESTAMP_NULL {
                                return Err(overflow_err("timestamp arithmetic overflowed"));
                            }
                            Some(v)
                        }
                        _ => None,
                    });
                }
                // Timestamp arithmetic yields a TimestampVec whose NULL
                // sentinel semantics match storage (i64::MIN = NULL);
                // a result landing on the sentinel is rejected above
                // instead of silently reading back as NULL.
                Ok(Vector::TimestampVec(out))
            })())
        }
        SqlType::Numeric(tm) => {
            // Exact decimal kernel: per-row `Decimal` ops (§8.3
            // scale rules), then the planner's result typmod.
            if !vector_decimal_capable(lv) || !vector_decimal_capable(rv) {
                return None;
            }
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (vector_decimal_at(lv, i), vector_decimal_at(rv, i)) {
                        (Some(a), Some(b)) => {
                            let v = match op {
                                BinaryOp::Plus => a.add(&b)?,
                                BinaryOp::Minus => a.sub(&b)?,
                                BinaryOp::Multiply => a.mul(&b)?,
                                BinaryOp::Divide => a.div(&b)?,
                                BinaryOp::Modulo => a.rem(&b)?,
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            Some(v.apply_precision_scale(
                                crate::types::numeric_precision(tm),
                                crate::types::numeric_scale(tm),
                            )?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::NumericVec(out))
            })())
        }
        _ => None,
    }
}

/// Typed unary minus/plus/not over typed columns (see `typed_arith` for
/// the semantic contract). Returns `Ok(None)` to fall back.
fn typed_unary(
    op: UnaryOp,
    arg: &Vector<'_>,
    ty: SqlType,
    len: usize,
) -> Option<Result<Vector<'static>>> {
    match op {
        UnaryOp::Minus if ty == SqlType::Long => {
            let c = i64_col(arg)?;
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match c.get(i) {
                        Some(v) => Some(v.checked_neg().ok_or_else(|| {
                            overflow_err("negation of the minimum long overflowed")
                        })?),
                        None => None,
                    });
                }
                Ok(Vector::LongVec(out))
            })())
        }
        UnaryOp::Minus if ty == SqlType::Int || ty == SqlType::Short => {
            // Planner promotes Short/Int unary minus to Int; the
            // widened i64 negation cannot overflow for stored values
            // (their minima are NULL sentinels), and the Int check
            // below guards expression-built values.
            let c = i64_col(arg)?;
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match c.get(i) {
                        Some(v) => {
                            let n = v.checked_neg().ok_or_else(|| {
                                overflow_err("negation of the minimum integer overflowed")
                            })?;
                            Some(if ty == SqlType::Short {
                                i64::from(checked_short(n)?)
                            } else {
                                i64::from(checked_int(n)?)
                            })
                        }
                        None => None,
                    });
                }
                Ok(Vector::LongVec(out))
            })())
        }
        UnaryOp::Minus if ty == SqlType::Float || ty == SqlType::Real => {
            let c = f64_col(arg)?;
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(c.get(i).map(|v| {
                    if ty == SqlType::Real {
                        f64::from((-v) as f32)
                    } else {
                        -v
                    }
                }));
            }
            Some(Ok(Vector::FloatVec(out)))
        }
        UnaryOp::Plus if ty == SqlType::Long => {
            let c = i64_col(arg)?;
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(c.get(i));
            }
            Some(Ok(Vector::LongVec(out)))
        }
        UnaryOp::Plus if ty == SqlType::Float || ty == SqlType::Real => {
            let c = f64_col(arg)?;
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(c.get(i));
            }
            Some(Ok(Vector::FloatVec(out)))
        }
        UnaryOp::Plus if ty.is_integer() => {
            let c = i64_col(arg)?;
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(c.get(i));
            }
            Some(Ok(Vector::LongVec(out)))
        }
        UnaryOp::Minus if matches!(ty, SqlType::Numeric(_)) => {
            if !vector_decimal_capable(arg) {
                return None;
            }
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(vector_decimal_at(arg, i).map(|d| d.negated()));
            }
            Some(Ok(Vector::NumericVec(out)))
        }
        UnaryOp::Plus if matches!(ty, SqlType::Numeric(_)) => {
            if !vector_decimal_capable(arg) {
                return None;
            }
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(vector_decimal_at(arg, i));
            }
            Some(Ok(Vector::NumericVec(out)))
        }
        UnaryOp::Not => {
            let c = bool_col(arg)?;
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(c.get(i).map(|b| !b));
            }
            Some(Ok(Vector::BoolVec(out)))
        }
        _ => None,
    }
}

/// Materialize a boolean vector as a tri-state mask (fallback path).
fn vector_to_tri(v: &Vector<'_>, chunk: &ChunkView<'_>) -> Vec<i8> {
    match v {
        Vector::BoolSlice(s) => s
            .iter()
            .map(|&b| crate::types::bool_from_stored(b).map_or(-1, tri_hit))
            .collect(),
        Vector::BoolVec(s) => s
            .iter()
            .map(|o| match o {
                Some(true) => 1,
                Some(false) => 0,
                None => -1,
            })
            .collect(),
        Vector::BoolOptSlice(s) => s
            .iter()
            .map(|o| match o {
                Some(true) => 1,
                Some(false) => 0,
                None => -1,
            })
            .collect(),
        Vector::Const(cv) => match cv {
            Value::Bool(true) => vec![1; chunk.len],
            Value::Bool(false) => vec![0; chunk.len],
            _ => vec![-1; chunk.len],
        },
        _ => (0..chunk.len)
            .map(|i| match v.get_scalar(i, chunk.dict) {
                ScalarRef::Bool(true) => 1,
                ScalarRef::Bool(false) => 0,
                _ => -1,
            })
            .collect(),
    }
}

/// `IS [NOT] NULL` over any vector, as a tri-state mask (never NULL).
fn is_null_tri(v: &Vector<'_>, negated: bool, len: usize) -> Vec<i8> {
    let hit = |is_null: bool| tri_hit(is_null != negated);
    match v {
        Vector::Const(cv) => vec![hit(cv.is_null()); len],
        Vector::BoolSlice(s) => s
            .iter()
            .map(|&b| hit(crate::types::bool_from_stored(b).is_none()))
            .collect(),
        Vector::BoolVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::LongSlice(s) | Vector::TimestampSlice(s) => {
            s.iter().map(|&x| hit(x == LONG_NULL)).collect()
        }
        Vector::ShortSlice(s) => s.iter().map(|&x| hit(x == SHORT_NULL)).collect(),
        Vector::IntSlice(s) => s.iter().map(|&x| hit(x == INT_NULL)).collect(),
        Vector::LongVec(s) | Vector::TimestampVec(s) => {
            s.iter().map(|o| hit(o.is_none())).collect()
        }
        Vector::RealSlice(s) => s.iter().map(|&x| hit(x.is_nan())).collect(),
        Vector::FloatSlice(s) => s
            .iter()
            .map(|&x| hit(x.to_bits() == crate::types::FLOAT_NULL_BITS))
            .collect(),
        Vector::FloatVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::SymbolSlice(s) => s.iter().map(|&x| hit(x == SYMBOL_NULL)).collect(),
        Vector::TextVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::BoolOptSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::TextSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::Numeric8Slice { coeff, .. } => {
            coeff.iter().map(|&x| hit(x == NUMERIC8_NULL)).collect()
        }
        Vector::Numeric16Slice { coeff, .. } => {
            coeff.iter().map(|&x| hit(x == NUMERIC16_NULL)).collect()
        }
        Vector::NumericVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::NumericOptSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::NumericVar { offsets, blob, .. } => decode_numeric_var(offsets, blob)
            .iter()
            .map(|o| hit(o.is_none()))
            .collect(),
        Vector::TextVarSlice {
            offsets,
            dense: Some(dense),
            ..
        } if dense.ids.len() >= len => dense
            .ids
            .iter()
            .take(len)
            .map(|&id| hit(id == crate::types::TEXT_DENSE_NULL))
            .collect(),
        Vector::TextVarSlice { offsets, .. } => {
            offsets.windows(2).map(|w| hit(w[0] == w[1])).collect()
        }
        Vector::UuidSlice(s) => s.iter().map(|u| hit(u.is_null())).collect(),
        Vector::UuidVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::UuidOptSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::IntervalVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
    }
}

/// Three-valued negation (NULL stays NULL).
fn tri_not(t: Vec<i8>) -> Vec<i8> {
    t.into_iter()
        .map(|x| match x {
            1 => 0,
            0 => 1,
            _ => -1,
        })
        .collect()
}

fn tri_and(a: Vec<i8>, b: Vec<i8>) -> Vec<i8> {
    a.into_iter()
        .zip(b)
        .map(|(x, y)| {
            if x == 0 || y == 0 {
                0
            } else if x == 1 && y == 1 {
                1
            } else {
                -1
            }
        })
        .collect()
}

fn tri_or(a: Vec<i8>, b: Vec<i8>) -> Vec<i8> {
    a.into_iter()
        .zip(b)
        .map(|(x, y)| {
            if x == 1 || y == 1 {
                1
            } else if x == 0 && y == 0 {
                0
            } else {
                -1
            }
        })
        .collect()
}

/// Generic per-scalar comparison fallback (used when no typed kernel
/// applies), producing a tri-state mask.
fn generic_cmp_tri(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    chunk: &ChunkView<'_>,
) -> Result<Vec<i8>> {
    let mut out = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let v = apply_binary_scalar(
            op,
            lv.get_scalar(i, chunk.dict),
            rv.get_scalar(i, chunk.dict),
            left_ty,
            right_ty,
            SqlType::Bool,
            chunk.dict,
        )?;
        out.push(match v {
            Value::Bool(true) => 1,
            Value::Bool(false) => 0,
            _ => -1,
        });
    }
    Ok(out)
}

/// Typed `IN` list evaluation (constant elements only), mirroring
/// `eval_in_list` semantics: a match wins over NULL elements, otherwise
/// a NULL element (or NULL left operand) yields NULL. Returns `None`
/// to fall back to the generic path.
fn typed_in_tri(
    lv: &Vector<'_>,
    elems: &[Vector<'_>],
    negated: bool,
    chunk: &ChunkView<'_>,
) -> Option<Vec<i8>> {
    let len = chunk.len;
    // Empty list: PostgreSQL's quantified-comparison identity decides
    // before the NULL left operand matters (`x IN (∅)` is FALSE and
    // `x NOT IN (∅)` is TRUE even when `x` is NULL).
    let empty_list = elems.is_empty();
    let finish = |found: bool, saw_null_elem: bool, is_null_left: bool| -> i8 {
        if empty_list {
            tri_hit(negated)
        } else if is_null_left {
            -1
        } else if found {
            tri_hit(!negated)
        } else if saw_null_elem {
            -1
        } else {
            tri_hit(negated)
        }
    };
    // Symbol left operand with constant text/symbol/NULL elements.
    if let Vector::SymbolSlice(s) = lv {
        let mut set: Vec<u32> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Text(t)) => {
                    if let Some(idx) = chunk.dict.resolve(t) {
                        set.push(idx);
                    }
                }
                _ => return None,
            }
        }
        return Some(
            s.iter()
                .map(|&idx| {
                    if idx == SYMBOL_NULL {
                        finish(false, saw_null_elem, true)
                    } else {
                        finish(set.contains(&idx), saw_null_elem, false)
                    }
                })
                .collect(),
        );
    }
    // Text-var left operand (round 2, #226): constant text/NULL
    // elements resolved once; per-row resolved-span membership, no
    // allocation.
    if let Vector::TextVarSlice {
        offsets,
        blob,
        dense,
    } = lv
    {
        let mut set: Vec<&[u8]> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Text(t)) => set.push(t.as_bytes()),
                _ => return None,
            }
        }
        // Round 3 (#226): resolve constants to dense ids once and
        // scan ids like the symbol arm above, with the tri-state
        // outcomes hoisted out of the per-row closure.
        if !empty_list {
            if let Some(dense) = dense.as_ref().filter(|d| d.ids.len() >= len) {
                let mut id_set: Vec<u32> = Vec::with_capacity(set.len());
                for b in &set {
                    if let Some(id) = dense.id_of(blob, b) {
                        id_set.push(id);
                    }
                }
                let found_tri = finish(true, saw_null_elem, false);
                let missed_tri = finish(false, saw_null_elem, false);
                let ids = &dense.ids[..len];
                if id_set.len() == 1 {
                    let target = id_set[0];
                    return Some(
                        ids.iter()
                            .map(|&id| {
                                if id == crate::types::TEXT_DENSE_NULL {
                                    -1
                                } else if id == target {
                                    found_tri
                                } else {
                                    missed_tri
                                }
                            })
                            .collect(),
                    );
                }
                // Round 4 (#226): for short lists scan the resolved
                // ids directly (the symbol arm's shape: a handful of
                // u32 compares in registers) instead of loading a
                // mark byte per row from a dict-sized array; for
                // long lists fold the mark array into a per-id
                // tri-state table so the per-row work is one load of
                // the final i8, with no found/missed select branch.
                if id_set.len() <= 16 {
                    // Round 4 (#226): explicit compares for the
                    // common short lists + arithmetic select, so
                    // the loop vectorizes (warm decomp: the map /
                    // contains form scanned ~8x slower than the
                    // pristine symbol arm).
                    let found = found_tri as i32;
                    let missed = missed_tri as i32;
                    let mut out = vec![0i8; len];
                    match id_set.len() {
                        0 => {
                            for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                                let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                                *slot = (missed + (-1 - missed) * is_null) as i8;
                            }
                        }
                        1..=4 => {
                            let (t0, t1, t2, t3) = (
                                id_set[0],
                                id_set.get(1).copied().unwrap_or(u32::MAX),
                                id_set.get(2).copied().unwrap_or(u32::MAX),
                                id_set.get(3).copied().unwrap_or(u32::MAX),
                            );
                            for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                                let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                                // Pad targets are u32::MAX, the
                                // NULL sentinel: mask them out.
                                let hit =
                                    i32::from((id == t0) | (id == t1) | (id == t2) | (id == t3))
                                        & (1 - is_null);
                                *slot = (missed + (found - missed) * hit + (-1 - missed) * is_null)
                                    as i8;
                            }
                        }
                        _ => {
                            for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                                *slot = if id == crate::types::TEXT_DENSE_NULL {
                                    -1
                                } else if id_set.contains(&id) {
                                    found_tri
                                } else {
                                    missed_tri
                                };
                            }
                        }
                    }
                    return Some(out);
                }
                let mut by_id = vec![missed_tri; dense.dict.len()];
                for &id in &id_set {
                    by_id[id as usize] = found_tri;
                }
                let mut out = Vec::with_capacity(len);
                for &id in ids {
                    out.push(if id == crate::types::TEXT_DENSE_NULL {
                        -1
                    } else {
                        by_id[id as usize]
                    });
                }
                return Some(out);
            }
        }
        // Direct-mapped memo by reference target (round 2, #226).
        const ICACHE: usize = 8192;
        let mut cache: Vec<(u32, bool)> = vec![(u32::MAX, false); ICACHE];
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let (Some(&lo), Some(&hi)) = (offsets.get(i), offsets.get(i + 1)) else {
                out.push(finish(false, saw_null_elem, true));
                continue;
            };
            if lo == hi {
                out.push(finish(false, saw_null_elem, true));
                continue;
            }
            let Some(span) = blob.get(lo as usize..hi as usize) else {
                out.push(finish(false, saw_null_elem, true));
                continue;
            };
            if let Some((target, _)) = crate::types::text_var_ref_parts(span) {
                let slot = (target.wrapping_mul(2654435761) >> 19) as usize & (ICACHE - 1);
                if cache[slot].0 == target {
                    out.push(finish(cache[slot].1, saw_null_elem, false));
                    continue;
                }
                let found = match text_var_bytes_at(offsets, blob, i) {
                    Some(b) => set.contains(&b),
                    None => false,
                };
                cache[slot] = (target, found);
                out.push(finish(found, saw_null_elem, false));
            } else {
                out.push(match text_var_bytes_at(offsets, blob, i) {
                    None => finish(false, saw_null_elem, true),
                    Some(b) => finish(set.contains(&b), saw_null_elem, false),
                });
            }
        }
        return Some(out);
    }
    // Integer left operand with constant integer/NULL elements.
    if let Some(col) = i64_col(lv) {
        let mut set: Vec<i64> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Long(x)) | Vector::Const(Value::Timestamp(x)) => set.push(*x),
                _ => return None,
            }
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(match col.get(i) {
                None => finish(false, saw_null_elem, true),
                Some(x) => finish(set.contains(&x), saw_null_elem, false),
            });
        }
        return Some(out);
    }
    // Float left operand with constant float/NULL elements (integer
    // constants only when exactly representable, matching comparison
    // semantics).
    if let Some(col) = f64_col(lv) {
        let mut set: Vec<f64> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        // A NaN element is a genuine value under PG ordering (NaN =
        // NaN), never a NULL element: track it separately because
        // `f64` equality in `set.contains` can never match it.
        let mut saw_nan_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Float(f)) => {
                    if f.is_nan() {
                        saw_nan_elem = true;
                    } else {
                        set.push(*f);
                    }
                }
                Vector::Const(Value::Long(x)) if i64_exact_as_f64(*x) => set.push(*x as f64),
                _ => return None,
            }
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(match col.get(i) {
                None => finish(false, saw_null_elem, true),
                Some(x) => finish(
                    set.contains(&x) || (saw_nan_elem && x.is_nan()),
                    saw_null_elem,
                    false,
                ),
            });
        }
        return Some(out);
    }
    // Boolean left operand with constant boolean/NULL elements.
    if let Some(col) = bool_col(lv) {
        let mut set: Vec<bool> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Bool(b)) => set.push(*b),
                _ => return None,
            }
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(match col.get(i) {
                None => finish(false, saw_null_elem, true),
                Some(x) => finish(set.contains(&x), saw_null_elem, false),
            });
        }
        return Some(out);
    }
    None
}

/// Evaluate a boolean-typed expression to a tri-state mask
/// (1 = true, 0 = false, -1 = NULL) over `chunk`, using typed kernels
/// wherever possible. This is the `WHERE`-clause fast path; the
/// executor keeps only the `true` rows.
/// Evaluate a flat AND/OR chain iteratively along its left spine
/// (Finding 8): operands evaluate in order, with the same error
/// short-circuiting as the recursive form.
fn eval_tri_bool_chain(expr: &Expr, chunk: &ChunkView<'_>, is_and: bool) -> Result<Vec<i8>> {
    let mut operands: Vec<&Expr> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op, left, right, ..
    } = cur
    {
        let same =
            (is_and && matches!(op, BinaryOp::And)) || (!is_and && matches!(op, BinaryOp::Or));
        if !same {
            break;
        }
        operands.push(right.as_ref());
        cur = left.as_ref();
    }
    operands.push(cur);
    operands.reverse();
    let mut iter = operands.into_iter();
    let first = match iter.next() {
        Some(f) => f,
        None => return Ok(vec![-1; chunk.len]),
    };
    let mut acc = eval_tri(first, chunk)?;
    for operand in iter {
        let t = eval_tri(operand, chunk)?;
        acc = if is_and {
            tri_and(acc, t)
        } else {
            tri_or(acc, t)
        };
    }
    Ok(acc)
}

pub fn eval_tri(expr: &Expr, chunk: &ChunkView<'_>) -> Result<Vec<i8>> {
    match expr {
        Expr::Literal(v) => Ok(match v {
            Value::Bool(true) => vec![1; chunk.len],
            Value::Bool(false) => vec![0; chunk.len],
            _ => vec![-1; chunk.len],
        }),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
            ..
        } => {
            let t = eval_tri(expr, chunk)?;
            Ok(tri_not(t))
        }
        Expr::Binary {
            op: BinaryOp::And, ..
        } => eval_tri_bool_chain(expr, chunk, true),
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => eval_tri_bool_chain(expr, chunk, false),
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        ) =>
        {
            let lv = eval_expr(left, chunk)?;
            let rv = eval_expr(right, chunk)?;
            // the typed kernel compares raw ns, which is only
            // sound when both sides share a temporal kind. A mixed
            // TIMESTAMPTZ vs TIMESTAMP/DATE compare must go through
            // the scalar path, which applies the session-zone
            // conversion (mirrors `eval_binary`'s zoned skip).
            let mixed_temporal = (left.ty() == SqlType::TimestampTz
                && matches!(right.ty(), SqlType::Timestamp | SqlType::Date))
                || (right.ty() == SqlType::TimestampTz
                    && matches!(left.ty(), SqlType::Timestamp | SqlType::Date));
            if mixed_temporal {
                return generic_cmp_tri(*op, &lv, &rv, left.ty(), right.ty(), chunk);
            }
            match cmp_tri(*op, &lv, &rv, chunk)? {
                Some(t) => Ok(t),
                None => generic_cmp_tri(*op, &lv, &rv, left.ty(), right.ty(), chunk),
            }
        }
        Expr::IsNull { expr, negated } => {
            let v = eval_expr(expr, chunk)?;
            Ok(is_null_tri(&v, *negated, chunk.len))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let lv = eval_expr(expr, chunk)?;
            let mut elems = Vec::with_capacity(list.len());
            for e in list {
                elems.push(eval_expr(e, chunk)?);
            }
            // mixed TIMESTAMPTZ vs TIMESTAMP/DATE IN lists compare
            // through the session zone, not raw ns.
            let mixed_temporal = (expr.ty() == SqlType::TimestampTz
                && list
                    .iter()
                    .any(|e| matches!(e.ty(), SqlType::Timestamp | SqlType::Date)))
                || (matches!(expr.ty(), SqlType::Timestamp | SqlType::Date)
                    && list.iter().any(|e| e.ty() == SqlType::TimestampTz));
            if mixed_temporal {
                let mut out = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let x = lv.get_scalar(i, chunk.dict);
                    if x.is_null() {
                        out.push(-1);
                        continue;
                    }
                    let mut found = false;
                    let mut saw_null = false;
                    for (e, ev) in list.iter().zip(elems.iter()) {
                        let s = ev.get_scalar(i, chunk.dict);
                        if s.is_null() {
                            saw_null = true;
                            continue;
                        }
                        if matches!(
                            apply_binary_scalar(
                                BinaryOp::Eq,
                                x,
                                s,
                                expr.ty(),
                                e.ty(),
                                SqlType::Bool,
                                chunk.dict,
                            )?,
                            Value::Bool(true)
                        ) {
                            found = true;
                            break;
                        }
                    }
                    out.push(if found {
                        tri_hit(!*negated)
                    } else if saw_null {
                        -1
                    } else {
                        tri_hit(*negated)
                    });
                }
                return Ok(out);
            }
            match typed_in_tri(&lv, &elems, *negated, chunk) {
                Some(t) => Ok(t),
                None => Ok(vector_to_tri(
                    &eval_in_list(&lv, &elems, *negated, chunk)?,
                    chunk,
                )),
            }
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let lov = eval_expr(low, chunk)?;
            let hiv = eval_expr(high, chunk)?;
            // mixed TIMESTAMPTZ vs TIMESTAMP/DATE bounds must not
            // take the raw-ns kernel; force the scalar fallback below
            // (which converts through the session zone).
            let mixed_temporal = (expr.ty() == SqlType::TimestampTz
                && matches!(low.ty(), SqlType::Timestamp | SqlType::Date))
                || (expr.ty() == SqlType::TimestampTz
                    && matches!(high.ty(), SqlType::Timestamp | SqlType::Date))
                || (low.ty() == SqlType::TimestampTz
                    && matches!(expr.ty(), SqlType::Timestamp | SqlType::Date))
                || (high.ty() == SqlType::TimestampTz
                    && matches!(expr.ty(), SqlType::Timestamp | SqlType::Date));
            let ge = if mixed_temporal {
                None
            } else {
                cmp_tri(BinaryOp::GtEq, &xv, &lov, chunk)?
            };
            let le = if mixed_temporal {
                None
            } else {
                cmp_tri(BinaryOp::LtEq, &xv, &hiv, chunk)?
            };
            match (ge, le) {
                (Some(ge), Some(le)) => {
                    let combined = tri_and(ge, le);
                    Ok(if *negated {
                        tri_not(combined)
                    } else {
                        combined
                    })
                }
                _ => {
                    // Scalar fallback over the three operand vectors
                    // (mirrors the `eval_expr` BETWEEN arm).
                    let mut out = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let x = xv.get_scalar(i, chunk.dict);
                        let lo = lov.get_scalar(i, chunk.dict);
                        let hi = hiv.get_scalar(i, chunk.dict);
                        let ge = if x.is_null() || lo.is_null() {
                            None
                        } else if mixed_temporal {
                            match apply_binary_scalar(
                                BinaryOp::GtEq,
                                x,
                                lo,
                                expr.ty(),
                                low.ty(),
                                SqlType::Bool,
                                chunk.dict,
                            )? {
                                Value::Bool(b) => Some(b),
                                _ => None,
                            }
                        } else {
                            compare_scalars(x, lo, chunk.dict)?.map(|o| o != Ordering::Less)
                        };
                        let le = if x.is_null() || hi.is_null() {
                            None
                        } else if mixed_temporal {
                            match apply_binary_scalar(
                                BinaryOp::LtEq,
                                x,
                                hi,
                                expr.ty(),
                                high.ty(),
                                SqlType::Bool,
                                chunk.dict,
                            )? {
                                Value::Bool(b) => Some(b),
                                _ => None,
                            }
                        } else {
                            compare_scalars(x, hi, chunk.dict)?.map(|o| o != Ordering::Greater)
                        };
                        out.push(match and3(ge, le) {
                            Some(b) => tri_hit(b != *negated),
                            None => -1,
                        });
                    }
                    Ok(out)
                }
            }
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let pv = eval_expr(pattern, chunk)?;
            // Fast path: symbol/text column against a constant pattern
            // (dictionary strings are looked up in place, no copies).
            let fast = match (&xv, &pv) {
                (Vector::SymbolSlice(s), Vector::Const(Value::Text(pat))) => {
                    // A symbol column has at most a few thousand distinct
                    // strings but can span tens of millions of rows. Evaluate
                    // LIKE once per dictionary entry (including NULL/invalid
                    // slots) instead of resolving a string and running the
                    // pattern matcher on every row. The id -> tri-state array
                    // is tiny and built once per chunk.
                    let dict_len = chunk.dict.len();
                    let mut by_id = vec![-1i8; dict_len];
                    for (idx, cell) in by_id.iter_mut().enumerate() {
                        if let Some(t) = chunk.dict.get_str(idx as u32) {
                            *cell = tri_hit(like_match(t, pat, *case_insensitive) != *negated);
                        }
                    }
                    Some(
                        s.iter()
                            .map(|&idx| {
                                if idx == SYMBOL_NULL || idx as usize >= dict_len {
                                    -1
                                } else {
                                    by_id[idx as usize]
                                }
                            })
                            .collect::<Vec<i8>>(),
                    )
                }
                (Vector::TextVec(s), Vector::Const(Value::Text(pat))) => Some(
                    s.iter()
                        .map(|o| match o {
                            Some(t) => tri_hit(like_match(t, pat, *case_insensitive) != *negated),
                            None => -1,
                        })
                        .collect::<Vec<i8>>(),
                ),
                (
                    Vector::TextVarSlice {
                        offsets,
                        blob,
                        dense,
                    },
                    Vector::Const(Value::Text(pat)),
                ) => {
                    // Round 2 (#226): evaluate the pattern once per
                    // distinct value in the chunk — dictionary
                    // references memo by target offset in a direct-
                    // mapped cache, literals by resolved bytes — then
                    // map rows through the memo (mirrors the
                    // SymbolSlice arm). Prefix/suffix/contains shapes
                    // evaluate on raw bytes (like_match allocates two
                    // Vec<char> per call).
                    let eval_bytes = |bytes: &[u8]| -> i8 {
                        if !*case_insensitive {
                            let plain = |s: &str| !s.contains(['%', '_', '\\']);
                            if let Some(pre) = pat.strip_suffix('%') {
                                if plain(pre) {
                                    return tri_hit(bytes.starts_with(pre.as_bytes()) != *negated);
                                }
                            }
                            if let Some(suf) = pat.strip_prefix('%') {
                                if plain(suf) {
                                    return tri_hit(bytes.ends_with(suf.as_bytes()) != *negated);
                                }
                            }
                            if pat.len() >= 2 && pat.starts_with('%') && pat.ends_with('%') {
                                let inner = &pat[1..pat.len() - 1];
                                if plain(inner) {
                                    let hit = bytes
                                        .windows(inner.len().max(1))
                                        .any(|w| w == inner.as_bytes())
                                        || inner.is_empty();
                                    return tri_hit(hit != *negated);
                                }
                            }
                        }
                        match std::str::from_utf8(bytes) {
                            Ok(s) => tri_hit(like_match(s, pat, *case_insensitive) != *negated),
                            Err(_) => -1,
                        }
                    };
                    // Round 3 (#226): dense ids — evaluate the
                    // pattern once per distinct id (lazily, sentinel
                    // 2 = uncomputed), mirroring the SymbolSlice arm.
                    if let Some(dense) = dense.as_ref().filter(|d| d.ids.len() >= chunk.len) {
                        let mut by_id = vec![2i8; dense.dict.len()];
                        let out: Vec<i8> = dense.ids[..chunk.len]
                            .iter()
                            .map(|&id| {
                                if id == crate::types::TEXT_DENSE_NULL {
                                    return -1;
                                }
                                let slot = &mut by_id[id as usize];
                                if *slot == 2 {
                                    *slot = match dense.bytes_at(blob, id) {
                                        Some(b) => eval_bytes(b),
                                        None => -1,
                                    };
                                }
                                *slot
                            })
                            .collect();
                        Some(out)
                    } else {
                        const LCACHE: usize = 16384;
                        let mut cache: Vec<(u32, i8)> = vec![(u32::MAX, 0); LCACHE];
                        let mut by_bytes = crate::sql::exec::fx_map_with_capacity::<&[u8], i8>(256);
                        let mut out = Vec::with_capacity(chunk.len);
                        for i in 0..chunk.len {
                            let (Some(&lo), Some(&hi)) = (offsets.get(i), offsets.get(i + 1))
                            else {
                                out.push(-1);
                                continue;
                            };
                            if lo == hi {
                                out.push(-1);
                                continue;
                            }
                            let span = match blob.get(lo as usize..hi as usize) {
                                Some(s) => s,
                                None => {
                                    out.push(-1);
                                    continue;
                                }
                            };
                            let key = match crate::types::text_var_ref_parts(span) {
                                Some((target, _)) => target,
                                None => lo as u32,
                            };
                            let slot = (key.wrapping_mul(2654435761) >> 16) as usize & (LCACHE - 1);
                            if cache[slot].0 == key {
                                out.push(cache[slot].1);
                                continue;
                            }
                            let bytes = match text_var_bytes_at(offsets, blob, i) {
                                Some(b) => b,
                                None => {
                                    out.push(-1);
                                    continue;
                                }
                            };
                            let t = *by_bytes.entry(bytes).or_insert_with(|| eval_bytes(bytes));
                            cache[slot] = (key, t);
                            out.push(t);
                        }
                        Some(out)
                    }
                }
                (Vector::TextSlice(s), Vector::Const(Value::Text(pat))) => Some(
                    s.iter()
                        .map(|o| match o {
                            Some(t) => tri_hit(like_match(t, pat, *case_insensitive) != *negated),
                            None => -1,
                        })
                        .collect::<Vec<i8>>(),
                ),
                _ => None,
            };
            match fast {
                Some(t) => Ok(t),
                None => {
                    // Scalar fallback over the operand vectors
                    // (mirrors the `eval_expr` LIKE arm).
                    let mut out = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let x = xv.get_scalar(i, chunk.dict);
                        let p = pv.get_scalar(i, chunk.dict);
                        if x.is_null() || p.is_null() {
                            out.push(-1);
                            continue;
                        }
                        let xs = text_of(x, chunk.dict)?;
                        let ps = text_of(p, chunk.dict)?;
                        out.push(match (xs, ps) {
                            (Some(xs), Some(ps)) => {
                                tri_hit(like_match(&xs, &ps, *case_insensitive) != *negated)
                            }
                            _ => -1,
                        });
                    }
                    Ok(out)
                }
            }
        }
        _ => {
            let v = eval_expr(expr, chunk)?;
            Ok(vector_to_tri(&v, chunk))
        }
    }
}

/// Evaluate `expr` over `chunk`, producing a typed vector. Hot paths stay
/// on borrowed slices (comparisons, arithmetic over a column, grouping
/// keys); general expressions materialize one vector per node.
/// Evaluate a flat AND/OR chain iteratively along its left spine
/// (Finding 8), folding `eval_binary` operand by operand.
fn eval_bool_chain_expr<'a>(expr: &Expr, chunk: &ChunkView<'a>) -> Result<Vector<'a>> {
    let (target_op, ty) = match expr {
        Expr::Binary { op, ty, .. } => (*op, *ty),
        _ => return eval_expr(expr, chunk),
    };
    let is_and = matches!(target_op, BinaryOp::And);
    let mut operands: Vec<&Expr> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op, left, right, ..
    } = cur
    {
        let same =
            (is_and && matches!(op, BinaryOp::And)) || (!is_and && matches!(op, BinaryOp::Or));
        if !same {
            break;
        }
        operands.push(right.as_ref());
        cur = left.as_ref();
    }
    operands.push(cur);
    operands.reverse();
    let mut iter = operands.into_iter();
    let first = match iter.next() {
        Some(f) => f,
        None => return Ok(Vector::Const(Value::Bool(is_and))),
    };
    let mut acc = eval_expr(first, chunk)?;
    let mut acc_ty = first.ty();
    for operand in iter {
        let rv = eval_expr(operand, chunk)?;
        acc = eval_binary(target_op, &acc, &rv, acc_ty, operand.ty(), ty, chunk)?;
        acc_ty = ty;
    }
    Ok(acc)
}

/// One-row sub-view of `chunk` at row `i` (for the CASE per-row
/// fallback; tombstone addressing shifts by `i`).
fn row_chunk<'a>(chunk: &ChunkView<'a>, i: usize) -> ChunkView<'a> {
    let slices = chunk
        .slices
        .iter()
        .map(|s| {
            s.as_ref().map(|c| match c {
                ChunkCol::Storage(slice) => ChunkCol::Storage(sub_slice(*slice, i..i + 1)),
                ChunkCol::BoolOpt(v) => ChunkCol::BoolOpt(&v[i..i + 1]),
                ChunkCol::Text(v) => ChunkCol::Text(&v[i..i + 1]),
                ChunkCol::Numeric(v) => ChunkCol::Numeric(&v[i..i + 1]),
                ChunkCol::Uuid(v) => ChunkCol::Uuid(&v[i..i + 1]),
            })
        })
        .collect();
    ChunkView {
        slices,
        len: 1,
        deleted: chunk.deleted.clone(),
        base_row: chunk.base_row + i,
        dict: chunk.dict,
        now_ns: chunk.now_ns,
    }
}

/// Vectorised CASE evaluation (all branches evaluated eagerly).
/// See the `Expr::Case` arm in `eval_expr` for the per-row
/// short-circuit fallback used when this errors.
fn eval_case_vector<'a>(
    operand: &Option<Box<Expr>>,
    whens: &[(Expr, Expr)],
    else_result: &Option<Box<Expr>>,
    ty: SqlType,
    chunk: &ChunkView<'a>,
) -> Result<Vector<'a>> {
    let operand_vec = match operand {
        Some(o) => Some(eval_expr(o, chunk)?),
        None => None,
    };
    let mut cond_vecs = Vec::with_capacity(whens.len());
    let mut result_vecs = Vec::with_capacity(whens.len());
    for (cond, res) in whens {
        cond_vecs.push(eval_expr(cond, chunk)?);
        result_vecs.push(eval_expr(res, chunk)?);
    }
    let else_vec = match else_result {
        Some(e) => Some(eval_expr(e, chunk)?),
        None => None,
    };
    let mut values = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let mut chosen: Option<ScalarRef<'_>> = None;
        match &operand_vec {
            Some(ov) => {
                let op_scalar = ov.get_scalar(i, chunk.dict);
                if !op_scalar.is_null() {
                    for (idx, cv) in cond_vecs.iter().enumerate() {
                        let cs = cv.get_scalar(i, chunk.dict);
                        if cs.is_null() {
                            continue;
                        }
                        if let Ok(Some(Ordering::Equal)) =
                            compare_scalars(op_scalar, cs, chunk.dict)
                        {
                            chosen = Some(result_vecs[idx].get_scalar(i, chunk.dict));
                            break;
                        }
                    }
                }
            }
            None => {
                for (idx, cv) in cond_vecs.iter().enumerate() {
                    if matches!(cv.get_scalar(i, chunk.dict), ScalarRef::Bool(true)) {
                        chosen = Some(result_vecs[idx].get_scalar(i, chunk.dict));
                        break;
                    }
                }
            }
        }
        let scalar = match chosen {
            Some(s) => s,
            None => match &else_vec {
                Some(ev) => ev.get_scalar(i, chunk.dict),
                None => ScalarRef::Null,
            },
        };
        values.push(cast_scalar(scalar, ty, chunk.dict)?);
    }
    build_typed_vector(values, ty)
}

/// Per-row CASE evaluation with PostgreSQL short-circuit
/// semantics (review F3 fallback): each row evaluates its operand
/// and WHENs in order, stopping at the first match, then only
/// the selected result (or ELSE). Errors from branches a row
/// selects propagate; errors in unselected branches never occur
/// because those branches are not evaluated for that row.
fn eval_case_per_row<'a>(
    operand: &Option<Box<Expr>>,
    whens: &[(Expr, Expr)],
    else_result: &Option<Box<Expr>>,
    ty: SqlType,
    chunk: &ChunkView<'a>,
) -> Result<Vector<'a>> {
    let mut values = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let row = row_chunk(chunk, i);
        // Values borrow from vectors produced by evaluating on the
        // one-row chunk; keep the owning vectors alive until the
        // scalar is consumed below by scoping the whole row body.
        let scalar = {
            let operand_vec = match operand {
                Some(o) => Some(eval_expr(o, &row)?),
                None => None,
            };
            let mut chosen_expr: Option<&Expr> = None;
            match &operand_vec {
                Some(ov) => {
                    let op_scalar = ov.get_scalar(0, row.dict);
                    if !op_scalar.is_null() {
                        for (cond, res) in whens {
                            let cv = eval_expr(cond, &row)?;
                            let cs = cv.get_scalar(0, row.dict);
                            if cs.is_null() {
                                continue;
                            }
                            if let Ok(Some(Ordering::Equal)) =
                                compare_scalars(op_scalar, cs, row.dict)
                            {
                                chosen_expr = Some(res);
                                break;
                            }
                        }
                    }
                }
                None => {
                    for (cond, res) in whens {
                        let cv = eval_expr(cond, &row)?;
                        if matches!(cv.get_scalar(0, row.dict), ScalarRef::Bool(true)) {
                            chosen_expr = Some(res);
                            break;
                        }
                    }
                }
            }
            let selected = match chosen_expr {
                Some(e) => Some(e),
                None => else_result.as_deref(),
            };
            // Materialise into an owned Value via a one-shot
            // evaluation; cast_scalar below needs a ScalarRef, so
            // evaluate eagerly into a Value and wrap it.
            match selected {
                Some(e) => {
                    let v = eval_expr(e, &row)?;
                    v.get_scalar(0, row.dict).to_value(row.dict)
                }
                None => Value::Null,
            }
        };
        values.push(cast_scalar(value_scalar(&scalar), ty, chunk.dict)?);
    }
    build_typed_vector(values, ty)
}

pub fn eval_expr<'a>(expr: &Expr, chunk: &ChunkView<'a>) -> Result<Vector<'a>> {
    match expr {
        Expr::Literal(v) => Ok(Vector::Const(v.clone())),
        // DEFAULT is resolved by the ingest builder, never evaluated as a
        // scalar expression. Reaching evaluation means an internal caller
        // used it outside INSERT VALUES.
        Expr::Default => Err(Error::Unsupported(
            "DEFAULT is only valid in INSERT VALUES".into(),
        )),
        Expr::Column { idx, .. } => chunk.column_vector(*idx),
        Expr::Aggregate { .. } => Err(Error::Unsupported(
            "aggregate evaluated in a row context".into(),
        )),
        Expr::Window { .. } => Err(Error::Unsupported(
            "window function evaluated before window computation".into(),
        )),
        Expr::Unary { op, expr, ty } => {
            let arg = eval_expr(expr, chunk)?;
            if let Some(r) = typed_unary(*op, &arg, *ty, chunk.len) {
                return r;
            }
            let mut values = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                values.push(apply_unary_scalar(*op, arg.get_scalar(i, chunk.dict))?);
            }
            build_typed_vector(values, *ty)
        }
        Expr::Binary {
            op: BinaryOp::And | BinaryOp::Or,
            ..
        } => eval_bool_chain_expr(expr, chunk),
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let lv = eval_expr(left, chunk)?;
            let rv = eval_expr(right, chunk)?;
            eval_binary(*op, &lv, &rv, left.ty(), right.ty(), *ty, chunk)
        }
        Expr::IsNull { expr, negated } => {
            let arg = eval_expr(expr, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let is_null = arg.get_scalar(i, chunk.dict).is_null();
                out.push(Some(is_null != *negated));
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let lv = eval_expr(expr, chunk)?;
            let mut elems = Vec::with_capacity(list.len());
            for e in list {
                elems.push(eval_expr(e, chunk)?);
            }
            eval_in_list(&lv, &elems, *negated, chunk)
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let lov = eval_expr(low, chunk)?;
            let hiv = eval_expr(high, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let x = xv.get_scalar(i, chunk.dict);
                let lo = lov.get_scalar(i, chunk.dict);
                let hi = hiv.get_scalar(i, chunk.dict);
                let ge = if x.is_null() || lo.is_null() {
                    None
                } else {
                    compare_scalars(x, lo, chunk.dict)?.map(|o| o != Ordering::Less)
                };
                let le = if x.is_null() || hi.is_null() {
                    None
                } else {
                    compare_scalars(x, hi, chunk.dict)?.map(|o| o != Ordering::Greater)
                };
                let combined = and3(ge, le);
                out.push(combined.map(|b| b != *negated));
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let pv = eval_expr(pattern, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let x = xv.get_scalar(i, chunk.dict);
                let p = pv.get_scalar(i, chunk.dict);
                if x.is_null() || p.is_null() {
                    out.push(None);
                    continue;
                }
                let xs = text_of(x, chunk.dict)?;
                let ps = text_of(p, chunk.dict)?;
                match (xs, ps) {
                    (Some(xs), Some(ps)) => {
                        out.push(Some(like_match(&xs, &ps, *case_insensitive) != *negated))
                    }
                    _ => out.push(None),
                }
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            // Fast path evaluates every branch vectorised. If any
            // branch (including one no row selects) errors — the
            // classic `CASE WHEN x <> 0 THEN 100 / x ELSE 0 END`
            // guard, review F3 — fall back to per-row evaluation
            // with PostgreSQL short-circuit semantics: each row
            // evaluates only its operand, WHENs in order up to the
            // first match, and the selected result. Errors in
            // branches a row actually selects still propagate.
            match eval_case_vector(operand, whens, else_result, *ty, chunk) {
                Ok(v) => Ok(v),
                Err(_) => eval_case_per_row(operand, whens, else_result, *ty, chunk),
            }
        }
        Expr::Cast { expr, target } => {
            let arg = eval_expr(expr, chunk)?;
            let source = expr.ty();
            let mut values = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                values.push(cast_expr_scalar(
                    arg.get_scalar(i, chunk.dict),
                    source,
                    *target,
                    chunk.dict,
                )?);
            }
            build_typed_vector(values, *target)
        }
        Expr::Function { name, args, ty } => {
            if name == "now" {
                return Ok(Vector::Const(Value::Timestamp(chunk.now_ns)));
            }
            // pg_typeof reports the *planned* argument type: the
            // scalar carriers erase TIME/DATE/TIMESTAMPTZ into plain
            // timestamps, so answer from `args[0].ty()` when known.
            if name == "pg_typeof" {
                if let Some(arg) = args.first() {
                    if arg.ty() != SqlType::Null {
                        let name = arg.ty().pg_typeof_name();
                        return Ok(Vector::Const(Value::Text(name.to_string())));
                    }
                }
            }
            let arg_result: Result<Vec<Vector<'a>>> =
                args.iter().map(|a| eval_expr(a, chunk)).collect();
            let arg_vecs = match arg_result {
                Ok(v) => v,
                Err(e)
                    if is_division_by_zero(&e)
                        && matches!(name.as_str(), "coalesce" | "ifnull") =>
                {
                    // PostgreSQL evaluates COALESCE arguments lazily, in
                    // order, and stops at the first non-NULL result: a
                    // division by zero in a later argument must not error
                    // for a row an earlier argument already satisfies
                    // (and a division by zero in the argument that *is*
                    // evaluated still errors, via the per-row eval).
                    let mut values = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let row = row_chunk(chunk, i);
                        let mut chosen = Value::Null;
                        for a in args {
                            let v = eval_expr(a, &row)?;
                            let s = v.get_scalar(0, row.dict);
                            if !s.is_null() {
                                chosen = s.to_value(row.dict);
                                break;
                            }
                        }
                        values.push(cast_scalar(value_scalar(&chosen), *ty, chunk.dict)?);
                    }
                    return build_typed_vector(values, *ty);
                }
                Err(e) => return Err(e),
            };
            // Vectorised AT TIME ZONE / timezone(zone, ts) with a
            // constant zone and a timestamp column: parse the zone once
            // per chunk and convert the slice directly (perf:
            // keep per-row AT TIME ZONE within the per-row budget).
            if (name == "__at_time_zone" || name == "timezone")
                && arg_vecs.len() == 2
                && matches!(*ty, SqlType::Timestamp | SqlType::TimestampTz)
            {
                if let Vector::Const(Value::Text(zone_name)) = &arg_vecs[0] {
                    let ts_vec = &arg_vecs[1];
                    let non_null = match ts_vec {
                        Vector::TimestampSlice(s) => s.iter().any(|&ns| ns != TIMESTAMP_NULL),
                        Vector::TimestampVec(v) => v.iter().any(|v| v.is_some()),
                        Vector::Const(v) => !v.is_null(),
                        _ => false,
                    };
                    if non_null {
                        let zone = tz::parse_zone_explicit(zone_name)?;
                        let convert = |ns: i64| -> i64 {
                            if *ty == SqlType::TimestampTz {
                                zone.wall_to_utc(ns)
                            } else {
                                zone.utc_to_wall(ns)
                            }
                        };
                        match ts_vec {
                            Vector::TimestampSlice(slice) => {
                                if *ty == SqlType::Timestamp {
                                    return Ok(Vector::TimestampVec(
                                        zone.utc_to_wall_slice(slice, TIMESTAMP_NULL),
                                    ));
                                }
                                let mut out: Vec<Option<i64>> = Vec::with_capacity(chunk.len);
                                for &ns in *slice {
                                    if ns == TIMESTAMP_NULL {
                                        out.push(None);
                                    } else {
                                        out.push(Some(convert(ns)));
                                    }
                                }
                                return Ok(Vector::TimestampVec(out));
                            }
                            Vector::TimestampVec(vec) => {
                                let mut out: Vec<Option<i64>> = Vec::with_capacity(chunk.len);
                                for &ns in vec.iter().take(chunk.len) {
                                    out.push(ns.map(convert));
                                }
                                while out.len() < chunk.len {
                                    out.push(None);
                                }
                                return Ok(Vector::TimestampVec(out));
                            }
                            Vector::Const(Value::Timestamp(ns) | Value::TimestampTz(ns)) => {
                                let converted = convert(*ns);
                                let out = vec![Some(converted); chunk.len];
                                return Ok(Vector::TimestampVec(out));
                            }
                            _ => {}
                        }
                    } else if matches!(ts_vec, Vector::TimestampSlice(_) | Vector::TimestampVec(_))
                    {
                        return Ok(Vector::TimestampVec(vec![None; chunk.len]));
                    }
                }
            }
            // Bucket functions with a constant interval argument
            // (#283): parse the interval ONCE per chunk into a
            // `BucketSpec` and bucket every row with pure integer
            // arithmetic — no per-row string parsing or allocation.
            // A parse error is only raised by a row whose arguments
            // are both non-NULL, matching the scalar path's strict
            // NULL short-circuit. Non-constant intervals fall
            // through to the generic per-row path, where
            // `apply_extra` parses from one borrowed text view and
            // only consults the week spelling for whole-week strides.
            if chunk.len > 0 && arg_vecs.len() == 2 {
                if let Some(const_arg0) = arg_vecs[0].const_scalar() {
                    if !const_arg0.is_null() {
                        let arg_tys: Vec<SqlType> = args.iter().map(|a| a.ty()).collect();
                        if let Some(spec_result) = super::scalar_extra::const_bucket_spec(
                            name, *ty, const_arg0, chunk.dict,
                        ) {
                            let is_tstz = matches!(arg_tys.get(1), Some(SqlType::TimestampTz));
                            match spec_result {
                                Ok(spec) => {
                                    let mut values = Vec::with_capacity(chunk.len);
                                    for i in 0..chunk.len {
                                        let ts = arg_vecs[1].get_scalar(i, chunk.dict);
                                        if ts.is_null() {
                                            values.push(Value::Null);
                                        } else {
                                            values.push(super::scalar_extra::bucket_from_scalar(
                                                name, spec, ts, is_tstz,
                                            )?);
                                        }
                                    }
                                    return build_typed_vector(values, *ty);
                                }
                                Err(e) => {
                                    // Only a row with a non-NULL
                                    // timestamp reaches the parse in
                                    // the scalar path; preserve that.
                                    let any_live = (0..chunk.len)
                                        .any(|i| !arg_vecs[1].get_scalar(i, chunk.dict).is_null());
                                    if any_live {
                                        return Err(e);
                                    }
                                    // All timestamps NULL: fall
                                    // through to the generic loop,
                                    // which yields NULLs without
                                    // touching the interval.
                                }
                            }
                        }
                    }
                }
            }
            let mut values = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let mut scalars: Vec<ScalarRef<'_>> = Vec::with_capacity(arg_vecs.len());
                for v in &arg_vecs {
                    scalars.push(v.get_scalar(i, chunk.dict));
                }
                values.push(apply_function_scalar(
                    name,
                    &scalars,
                    &args.iter().map(|a| a.ty()).collect::<Vec<_>>(),
                    *ty,
                    chunk.dict,
                    chunk.now_ns,
                )?);
            }
            build_typed_vector(values, *ty)
        }
        Expr::Extract { field, expr } => {
            let child_ty = expr.ty();
            let arg = eval_expr(expr, chunk)?;
            // Interval and TIMESTAMPTZ extraction are type-aware.
            if child_ty == SqlType::Interval {
                let is_float = tz::extract_interval_float(field, PgInterval::ZERO).is_some();
                if is_float {
                    let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        match arg.get_scalar(i, chunk.dict) {
                            ScalarRef::Interval(iv) => out.push(
                                tz::extract_interval_float(field, iv)
                                    .map(|f| extract_decimal_from_f64(field, f)),
                            ),
                            _ => out.push(None),
                        }
                    }
                    return Ok(Vector::NumericVec(out));
                }
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    match arg.get_scalar(i, chunk.dict) {
                        ScalarRef::Interval(iv) => match tz::extract_interval_int(field, iv) {
                            Some(v) => out.push(Some(Decimal::from_i64(v))),
                            None => {
                                return Err(Error::Unsupported(format!(
                                    "extract part {field:?} is not supported for interval"
                                )))
                            }
                        },
                        _ => out.push(None),
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            if child_ty == SqlType::TimestampTz {
                let zone = tz::current_zone();
                if field.trim().eq_ignore_ascii_case("julian") {
                    let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let s = arg.get_scalar(i, chunk.dict);
                        if s.is_null() {
                            out.push(None);
                        } else {
                            let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                            let wall = zone.utc_to_wall(ns);
                            out.push(Some(super::value::pg_julian_numeric(wall, false)));
                        }
                    }
                    return Ok(Vector::NumericVec(out));
                }
                if extract_float_field(field, 0).is_some()
                    && !field.trim().eq_ignore_ascii_case("timezone")
                {
                    // `epoch` is the true instant; julian/second/ms/us
                    // read the session-zone wall clock.
                    let use_wall = !field.trim().eq_ignore_ascii_case("epoch");
                    let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let s = arg.get_scalar(i, chunk.dict);
                        if s.is_null() {
                            out.push(None);
                        } else {
                            let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                            let eff = if use_wall { zone.utc_to_wall(ns) } else { ns };
                            out.push(
                                extract_float_field(field, eff)
                                    .map(|f| extract_decimal_from_f64(field, f)),
                            );
                        }
                    }
                    return Ok(Vector::NumericVec(out));
                }
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let s = arg.get_scalar(i, chunk.dict);
                    if s.is_null() {
                        out.push(None);
                    } else {
                        let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                        out.push(Some(Decimal::from_i64(tz::extract_from_instant(
                            field, ns, &zone,
                        )?)));
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            if field.trim().eq_ignore_ascii_case("julian") {
                let date_only = child_ty == SqlType::Date;
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let s = arg.get_scalar(i, chunk.dict);
                    if s.is_null() {
                        out.push(None);
                    } else {
                        let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                        out.push(Some(super::value::pg_julian_numeric(ns, date_only)));
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            if extract_float_field(field, 0).is_some() {
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let s = arg.get_scalar(i, chunk.dict);
                    if s.is_null() {
                        out.push(None);
                    } else {
                        let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                        out.push(
                            extract_float_field(field, ns)
                                .map(|f| extract_decimal_from_f64(field, f)),
                        );
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            // Resolve the field once per chunk, not once per row. The
            // old per-row `extract_part_ns` lowercased (and allocated)
            // the field and fully decomposed every timestamp — a
            // measured ~20 s over a 1B-row `GROUP BY hour` scan.
            // Keep the exact error timing: an invalid field only errors
            // when a non-NULL row is actually extracted; an all-NULL
            // chunk still returns all NULLs, as before.
            let parsed = ExtractPart::parse(field);
            let mut out = Vec::with_capacity(chunk.len);

            // Typed fast path for the common `extract(... FROM ts)`
            // where the argument is a plain timestamp column: no
            // `get_scalar` enum dispatch, no `scalar_to_timestamp`, and
            // time-of-day parts are pure arithmetic on the ns remainder.
            if let Vector::TimestampSlice(ts) = &arg {
                match &parsed {
                    Ok(part) => {
                        for &ns in ts.iter() {
                            if ns == TIMESTAMP_NULL {
                                out.push(None);
                            } else if child_ty == SqlType::Time {
                                out.push(Some(part.apply_time(ns)));
                            } else {
                                out.push(Some(part.apply(ns)));
                            }
                        }
                    }
                    Err(msg) => {
                        if ts.iter().any(|&ns| ns != TIMESTAMP_NULL) {
                            return Err(Error::Unsupported(msg.clone()));
                        }
                        // All NULL: legacy returned one NULL per row.
                        out.resize(chunk.len, None);
                    }
                }
                return Ok(Vector::NumericVec(
                    out.into_iter().map(|o| o.map(Decimal::from_i64)).collect(),
                ));
            }

            // Generic path (non-column arguments, text timestamps,
            // constants): identical semantics, no per-row field parse.
            for i in 0..chunk.len {
                let s = arg.get_scalar(i, chunk.dict);
                if s.is_null() {
                    out.push(None);
                } else {
                    let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                    match &parsed {
                        Ok(part) => out.push(Some(if child_ty == SqlType::Time {
                            part.apply_time(ns)
                        } else {
                            part.apply(ns)
                        })),
                        Err(msg) => return Err(Error::Unsupported(msg.clone())),
                    }
                }
            }
            Ok(Vector::NumericVec(
                out.into_iter().map(|o| o.map(Decimal::from_i64)).collect(),
            ))
        }
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => {
            let lv = eval_expr(left, chunk)?;
            let rv = eval_expr(right, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let l = lv.get_scalar(i, chunk.dict);
                let r = rv.get_scalar(i, chunk.dict);
                let distinct = is_distinct_scalars(l, r, chunk.dict)?;
                out.push(Some(distinct != *negated));
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::StrictNull { args, body, ty } => {
            // Review F11: evaluate each strict argument once
            // (plain columns/constants are borrowed/const vectors,
            // so this is free on the hot path) and the body once,
            // vectorised — no CASE, no per-row materialisation
            // when no argument row is NULL.
            let mut arg_vecs = Vec::with_capacity(args.len());
            for a in args {
                arg_vecs.push(eval_expr(a, chunk)?);
            }
            let null_row = |i: usize| {
                arg_vecs
                    .iter()
                    .any(|v| v.get_scalar(i, chunk.dict).is_null())
            };
            if !arg_vecs
                .iter()
                .any(|v| v.any_null_in(chunk.len, chunk.dict))
            {
                return eval_expr(body, chunk);
            }
            match eval_expr(body, chunk) {
                Ok(body_vec) => {
                    let mut values = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        if null_row(i) {
                            values.push(Value::Null);
                        } else {
                            values.push(cast_scalar(
                                body_vec.get_scalar(i, chunk.dict),
                                *ty,
                                chunk.dict,
                            )?);
                        }
                    }
                    build_typed_vector(values, *ty)
                }
                Err(_) => {
                    // The body errors somewhere (possibly on a
                    // NULL-argument row the guard must skip, as
                    // in the CASE fallback): evaluate the body
                    // per row only where every strict argument
                    // is non-NULL.
                    let mut values = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        if null_row(i) {
                            values.push(Value::Null);
                            continue;
                        }
                        let row = row_chunk(chunk, i);
                        let value = {
                            let v = eval_expr(body, &row)?;
                            cast_scalar(v.get_scalar(0, row.dict), *ty, row.dict)?
                        };
                        values.push(value);
                    }
                    build_typed_vector(values, *ty)
                }
            }
        }
        // Uncorrelated subqueries are rewritten to literals / IN lists by
        // the executor (`execute_query`) before any chunk evaluation;
        // reaching here means an internal call site skipped rewriting.
        Expr::ScalarSubquery { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. }
        | Expr::Exists { .. } => Err(Error::Unsupported(
            "subquery was not rewritten before evaluation (internal)".into(),
        )),
    }
}

/// Whether `e` is the deferrable division-by-zero error (`22012`).
/// PostgreSQL raises it only when the division actually executes for
/// a row that reaches the result; the vectorised kernels evaluate a
/// whole chunk before the executor applies its WHERE mask, so the
/// mask-aware entry points below re-evaluate per surviving row instead
/// of propagating the chunk-wide error (review F-5-1).
pub(crate) fn is_division_by_zero(e: &Error) -> bool {
    matches!(e, Error::DivisionByZero)
}

/// Evaluate `expr` over `chunk`, but only *commit* rows for which
/// `keep(i)` holds: when the vectorised evaluation fails with division
/// by zero, fall back to per-row evaluation of the surviving rows
/// (exactly PostgreSQL's row-at-a-time semantics for the rows that
/// reach the result) and leave the other lanes NULL. Used by the
/// executor choke points that compute a WHERE mask before evaluating
/// projections, group keys, aggregate arguments and ORDER BY keys, so
/// `SELECT a/b FROM p WHERE b <> 0` no longer errors on a discarded
/// row. The fast path is untouched when no division by zero occurs.
pub fn eval_expr_for_rows<'a>(
    expr: &Expr,
    chunk: &ChunkView<'a>,
    keep: &dyn Fn(usize) -> bool,
) -> Result<Vector<'a>> {
    match eval_expr(expr, chunk) {
        Ok(v) => Ok(v),
        Err(e) if is_division_by_zero(&e) => {
            let mut values = vec![Value::Null; chunk.len];
            for (i, slot) in values.iter_mut().enumerate() {
                if !keep(i) {
                    continue;
                }
                let row = row_chunk(chunk, i);
                let v = eval_expr(expr, &row)?;
                *slot = v.get_scalar(0, row.dict).to_value(row.dict);
            }
            build_typed_vector(values, expr.ty())
        }
        Err(e) => Err(e),
    }
}

/// One-row tri-state evaluation with PostgreSQL AND/OR short-circuit:
/// the right operand of `AND` is not evaluated for a row the left
/// operand already rejects (and symmetrically for `OR`), so a guarded
/// division (`b <> 0 AND a/b > 1`) only errors on rows that reach it.
/// Only used as the division-by-zero fallback of [`eval_tri_for_rows`].
fn tri_eval_row(expr: &Expr, row: &ChunkView<'_>) -> Result<i8> {
    match expr {
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
            ..
        } => {
            let l = tri_eval_row(left, row)?;
            if l == 0 {
                return Ok(0);
            }
            let r = tri_eval_row(right, row)?;
            Ok(match and3(tri_bool(l), tri_bool(r)) {
                Some(true) => 1,
                Some(false) => 0,
                None => -1,
            })
        }
        Expr::Binary {
            op: BinaryOp::Or,
            left,
            right,
            ..
        } => {
            let l = tri_eval_row(left, row)?;
            if l == 1 {
                return Ok(1);
            }
            let r = tri_eval_row(right, row)?;
            Ok(match (l, r) {
                (1, _) | (_, 1) => 1,
                (0, 0) => 0,
                _ => -1,
            })
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
            ..
        } => Ok(match tri_eval_row(expr, row)? {
            1 => 0,
            0 => 1,
            _ => -1,
        }),
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        ) =>
        {
            let lv = eval_expr(left, row)?;
            let rv = eval_expr(right, row)?;
            let t = generic_cmp_tri(*op, &lv, &rv, left.ty(), right.ty(), row)?;
            Ok(t.first().copied().unwrap_or(-1))
        }
        _ => {
            let t = eval_tri(expr, row)?;
            Ok(t.first().copied().unwrap_or(-1))
        }
    }
}

fn tri_bool(t: i8) -> Option<bool> {
    match t {
        1 => Some(true),
        0 => Some(false),
        _ => None,
    }
}

/// [`eval_tri`] with the division-by-zero deferral of
/// [`eval_expr_for_rows`]: rows `keep(i)` rejects are never evaluated
/// (their lanes read NULL, which the WHERE mask treats as dropped),
/// and AND/OR short-circuit per evaluated row. Used for WHERE masks,
/// where the predicate itself executes for every scanned row that is
/// not tombstoned.
pub fn eval_tri_for_rows(
    expr: &Expr,
    chunk: &ChunkView<'_>,
    keep: &dyn Fn(usize) -> bool,
) -> Result<Vec<i8>> {
    match eval_tri(expr, chunk) {
        Ok(t) => Ok(t),
        Err(e) if is_division_by_zero(&e) => {
            let mut out = vec![-1i8; chunk.len];
            for (i, slot) in out.iter_mut().enumerate() {
                if !keep(i) {
                    continue;
                }
                let row = row_chunk(chunk, i);
                *slot = tri_eval_row(expr, &row)?;
            }
            Ok(out)
        }
        Err(e) => Err(e),
    }
}

/// Null-safe distinctness: both NULL => not distinct; exactly one NULL
/// => distinct; otherwise compare for equality.
pub(crate) fn is_distinct_scalars(
    l: ScalarRef<'_>,
    r: ScalarRef<'_>,
    dict: &SymSnapshot,
) -> Result<bool> {
    match (l.is_null(), r.is_null()) {
        (true, true) => Ok(false),
        (true, false) | (false, true) => Ok(true),
        (false, false) => Ok(match compare_scalars(l, r, dict)? {
            Some(Ordering::Equal) => false,
            Some(_) => true,
            None => true,
        }),
    }
}

fn text_of(s: ScalarRef<'_>, dict: &SymSnapshot) -> Result<Option<String>> {
    match s {
        ScalarRef::Text(_) | ScalarRef::Symbol(_) => Ok(scalar_to_text_string(s, dict)),
        ScalarRef::Null => Ok(None),
        other => Err(Error::TypeError(format!(
            "LIKE requires text operands, got {}",
            scalar_kind(other)
        ))),
    }
}

pub(crate) fn and3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn eval_binary(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    result_ty: SqlType,
    chunk: &ChunkView<'_>,
) -> Result<Vector<'static>> {
    // Typed kernels first: comparisons and arithmetic over typed
    // columns never build per-row `Value` s. Zoned/interval types skip
    // the kernels (they compare/convert through the session zone);
    // the scalar path below implements their semantics exactly.
    let zoned = matches!(
        (left_ty, right_ty, result_ty),
        (
            SqlType::Time | SqlType::TimestampTz | SqlType::Interval,
            _,
            _
        ) | (
            _,
            SqlType::Time | SqlType::TimestampTz | SqlType::Interval,
            _
        ) | (
            _,
            _,
            SqlType::Time | SqlType::TimestampTz | SqlType::Interval
        )
    );
    if zoned {
        let mut values = Vec::with_capacity(chunk.len);
        for i in 0..chunk.len {
            values.push(apply_binary_scalar(
                op,
                lv.get_scalar(i, chunk.dict),
                rv.get_scalar(i, chunk.dict),
                left_ty,
                right_ty,
                result_ty,
                chunk.dict,
            )?);
        }
        return build_typed_vector(values, result_ty);
    }
    if matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
    ) {
        if let Some(tri) = cmp_tri(op, lv, rv, chunk)? {
            return Ok(tri_to_boolvec(tri));
        }
    } else if matches!(
        op,
        BinaryOp::Plus | BinaryOp::Minus | BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo
    ) {
        if let Some(r) = typed_arith(op, lv, rv, left_ty, right_ty, result_ty, chunk.len) {
            return r;
        }
    }
    let mut values = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        values.push(apply_binary_scalar(
            op,
            lv.get_scalar(i, chunk.dict),
            rv.get_scalar(i, chunk.dict),
            left_ty,
            right_ty,
            result_ty,
            chunk.dict,
        )?);
    }
    build_typed_vector(values, result_ty)
}

fn eval_in_list(
    lv: &Vector<'_>,
    elems: &[Vector<'_>],
    negated: bool,
    chunk: &ChunkView<'_>,
) -> Result<Vector<'static>> {
    // Symbol IN-list fast path with constant text elements.
    if let Some(sym_slice) = lv.as_symbol_slice() {
        enum Resolved {
            Null,
            Unknown,
            Idx(u32),
        }
        let mut resolved: Vec<Resolved> = Vec::with_capacity(elems.len());
        let mut all_const = true;
        for e in elems {
            match e.const_scalar() {
                Some(ScalarRef::Null) => resolved.push(Resolved::Null),
                Some(ScalarRef::Text(t)) => match chunk.dict.resolve(t) {
                    Some(idx) => resolved.push(Resolved::Idx(idx)),
                    None => resolved.push(Resolved::Unknown),
                },
                Some(ScalarRef::Symbol(idx)) => resolved.push(Resolved::Idx(idx)),
                _ => {
                    all_const = false;
                    break;
                }
            }
        }
        if all_const {
            let saw_null_elem = resolved.iter().any(|r| matches!(r, Resolved::Null));
            let mut out = Vec::with_capacity(sym_slice.len());
            for &idx in sym_slice {
                if idx == SYMBOL_NULL {
                    // Empty list: identity (FALSE / TRUE) wins over the
                    // NULL left operand, as in PostgreSQL.
                    out.push(if elems.is_empty() {
                        Some(negated)
                    } else {
                        None
                    });
                    continue;
                }
                let found = resolved
                    .iter()
                    .any(|r| matches!(r, Resolved::Idx(x) if *x == idx));
                // SQL: no match + a NULL element in the list => NULL
                // (for both IN and NOT IN).
                out.push(if found {
                    Some(!negated)
                } else if saw_null_elem {
                    None
                } else {
                    Some(negated)
                });
            }
            return Ok(Vector::BoolVec(out));
        }
    }
    let mut out = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let left = lv.get_scalar(i, chunk.dict);
        if left.is_null() {
            // Empty list: `x IN (∅)` is FALSE / `x NOT IN (∅)` TRUE
            // even for NULL x (PostgreSQL empty-set identity).
            out.push(if elems.is_empty() {
                Some(negated)
            } else {
                None
            });
            continue;
        }
        let mut found = false;
        let mut saw_null = false;
        for e in elems {
            let cand = e.get_scalar(i, chunk.dict);
            if cand.is_null() {
                saw_null = true;
                continue;
            }
            if let Ok(Some(Ordering::Equal)) = compare_scalars(left, cand, chunk.dict) {
                found = true;
                break;
            }
        }
        out.push(if found {
            Some(!negated)
        } else if saw_null {
            None
        } else {
            Some(negated)
        });
    }
    Ok(Vector::BoolVec(out))
}

/// Evaluate `expr` over a group (one row): group-key subexpressions come
/// from `key_values`, aggregates from `agg_values` (indexed by id).
/// Used for HAVING / projection / ORDER BY in aggregate queries.
/// Evaluate a flat AND/OR chain iteratively (Finding 8) in the
/// scalar group context, folding `apply_binary_scalar` in order. A
/// left-spine subchain that is itself a group-by expression is
/// evaluated as a single operand (matching the recursive form's
/// group-position check).
fn eval_group_bool_chain(
    expr: &Expr,
    group_exprs: &[Expr],
    key_values: &[Value],
    agg_values: &[Value],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Value> {
    let (target_op, ty) = match expr {
        Expr::Binary { op, ty, .. } => (*op, *ty),
        _ => {
            return eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns);
        }
    };
    let is_and = matches!(target_op, BinaryOp::And);
    let mut operands: Vec<&Expr> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op, left, right, ..
    } = cur
    {
        if !std::ptr::eq(cur, expr) && group_exprs.iter().any(|g| g == cur) {
            break;
        }
        let same =
            (is_and && matches!(op, BinaryOp::And)) || (!is_and && matches!(op, BinaryOp::Or));
        if !same {
            break;
        }
        operands.push(right.as_ref());
        cur = left.as_ref();
    }
    operands.push(cur);
    operands.reverse();
    let mut iter = operands.into_iter();
    let first = match iter.next() {
        Some(f) => f,
        None => return Ok(Value::Bool(is_and)),
    };
    let mut acc = eval_group_expr(first, group_exprs, key_values, agg_values, dict, now_ns)?;
    let mut acc_ty = first.ty();
    for operand in iter {
        let rv = eval_group_expr(operand, group_exprs, key_values, agg_values, dict, now_ns)?;
        let out = apply_binary_scalar(
            target_op,
            value_scalar(&acc),
            value_scalar(&rv),
            acc_ty,
            operand.ty(),
            ty,
            dict,
        )?;
        acc = cast_scalar(value_scalar(&out), ty, dict)?;
        acc_ty = ty;
    }
    Ok(acc)
}

pub fn eval_group_expr(
    expr: &Expr,
    group_exprs: &[Expr],
    key_values: &[Value],
    agg_values: &[Value],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Value> {
    if let Some(pos) = group_exprs.iter().position(|g| g == expr) {
        return Ok(key_values.get(pos).cloned().unwrap_or(Value::Null));
    }
    match expr {
        Expr::Literal(v) => Ok(v.clone()),
        Expr::Default => Err(Error::Unsupported(
            "DEFAULT is only valid in INSERT VALUES".into(),
        )),
        Expr::Aggregate { id, .. } => Ok(agg_values.get(*id).cloned().unwrap_or(Value::Null)),
        Expr::Window { .. } => Err(Error::Unsupported(
            "window functions are not allowed in an aggregate context".into(),
        )),
        Expr::Column { name, .. } => Err(Error::TypeError(format!(
            "column {name:?} must appear in the GROUP BY clause or be used in an aggregate"
        ))),
        Expr::Unary { op, expr, ty } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let out = apply_unary_scalar(*op, value_scalar(&v))?;
            cast_scalar(value_scalar(&out), *ty, dict)
        }
        Expr::Binary {
            op: BinaryOp::And | BinaryOp::Or,
            ..
        } => eval_group_bool_chain(expr, group_exprs, key_values, agg_values, dict, now_ns),
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let lv = eval_group_expr(left, group_exprs, key_values, agg_values, dict, now_ns)?;
            let rv = eval_group_expr(right, group_exprs, key_values, agg_values, dict, now_ns)?;
            let out = apply_binary_scalar(
                *op,
                value_scalar(&lv),
                value_scalar(&rv),
                left.ty(),
                right.ty(),
                *ty,
                dict,
            )?;
            cast_scalar(value_scalar(&out), *ty, dict)
        }
        Expr::IsNull { expr, negated } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            Ok(Value::Bool(v.is_null() != *negated))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let lv = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let left = value_scalar(&lv);
            // Empty list decides by identity (FALSE / TRUE) before the
            // NULL left operand matters; fall through to the loop.
            if left.is_null() && !list.is_empty() {
                return Ok(Value::Null);
            }
            let mut found = false;
            let mut saw_null = false;
            for e in list {
                let v = eval_group_expr(e, group_exprs, key_values, agg_values, dict, now_ns)?;
                let cand = value_scalar(&v);
                if cand.is_null() {
                    saw_null = true;
                    continue;
                }
                if let Ok(Some(Ordering::Equal)) = compare_scalars(left, cand, dict) {
                    found = true;
                    break;
                }
            }
            Ok(if found {
                Value::Bool(!*negated)
            } else if saw_null {
                Value::Null
            } else {
                Value::Bool(*negated)
            })
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let xv = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let lov = eval_group_expr(low, group_exprs, key_values, agg_values, dict, now_ns)?;
            let hiv = eval_group_expr(high, group_exprs, key_values, agg_values, dict, now_ns)?;
            let (x, lo, hi) = (value_scalar(&xv), value_scalar(&lov), value_scalar(&hiv));
            let ge = if x.is_null() || lo.is_null() {
                None
            } else {
                compare_scalars(x, lo, dict)?.map(|o| o != Ordering::Less)
            };
            let le = if x.is_null() || hi.is_null() {
                None
            } else {
                compare_scalars(x, hi, dict)?.map(|o| o != Ordering::Greater)
            };
            Ok(match and3(ge, le) {
                Some(b) => Value::Bool(b != *negated),
                None => Value::Null,
            })
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let xv = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let pv = eval_group_expr(pattern, group_exprs, key_values, agg_values, dict, now_ns)?;
            let x = value_scalar(&xv);
            let p = value_scalar(&pv);
            if x.is_null() || p.is_null() {
                return Ok(Value::Null);
            }
            let xs = text_of(x, dict)?;
            let ps = text_of(p, dict)?;
            Ok(match (xs, ps) {
                (Some(xs), Some(ps)) => {
                    Value::Bool(like_match(&xs, &ps, *case_insensitive) != *negated)
                }
                _ => Value::Null,
            })
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            let operand_value = match operand {
                Some(o) => Some(eval_group_expr(
                    o,
                    group_exprs,
                    key_values,
                    agg_values,
                    dict,
                    now_ns,
                )?),
                None => None,
            };
            let mut chosen: Option<Value> = None;
            for (cond, res) in whens {
                let cv = eval_group_expr(cond, group_exprs, key_values, agg_values, dict, now_ns)?;
                let hit = match &operand_value {
                    Some(ov) => {
                        let (os, cs) = (value_scalar(ov), value_scalar(&cv));
                        !os.is_null()
                            && !cs.is_null()
                            && matches!(compare_scalars(os, cs, dict), Ok(Some(Ordering::Equal)))
                    }
                    None => matches!(cv, Value::Bool(true)),
                };
                if hit {
                    chosen = Some(eval_group_expr(
                        res,
                        group_exprs,
                        key_values,
                        agg_values,
                        dict,
                        now_ns,
                    )?);
                    break;
                }
            }
            let value = match chosen {
                Some(v) => v,
                None => match else_result {
                    Some(e) => {
                        eval_group_expr(e, group_exprs, key_values, agg_values, dict, now_ns)?
                    }
                    None => Value::Null,
                },
            };
            cast_scalar(value_scalar(&value), *ty, dict)
        }
        Expr::Cast { expr, target } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            cast_expr_scalar(value_scalar(&v), expr.ty(), *target, dict)
        }
        Expr::Function { name, args, ty } => {
            // pg_typeof from the planned argument type (see the
            // vector evaluator): TIME/DATE/TIMESTAMPTZ would
            // otherwise read back as plain timestamps.
            if name == "pg_typeof" {
                if let Some(arg) = args.first() {
                    if arg.ty() != SqlType::Null {
                        return Ok(Value::Text(arg.ty().pg_typeof_name().to_string()));
                    }
                }
            }
            let mut values = Vec::with_capacity(args.len());
            for a in args {
                values.push(eval_group_expr(
                    a,
                    group_exprs,
                    key_values,
                    agg_values,
                    dict,
                    now_ns,
                )?);
            }
            let scalars: Vec<ScalarRef<'_>> = values.iter().map(value_scalar).collect();
            apply_function_scalar(
                name,
                &scalars,
                &args.iter().map(|a| a.ty()).collect::<Vec<_>>(),
                *ty,
                dict,
                now_ns,
            )
        }
        Expr::Extract { field, expr } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            if v == Value::Null {
                return Ok(Value::Null);
            }
            if let Value::Interval(iv) = v {
                if let Some(f) = tz::extract_interval_float(field, iv) {
                    return Ok(extract_value_from_f64(field, f));
                }
                return tz::extract_interval_int(field, iv)
                    .map(|x| Value::Numeric(Decimal::from_i64(x)))
                    .ok_or_else(|| {
                        Error::Unsupported(format!(
                            "extract part {field:?} is not supported for interval"
                        ))
                    });
            }
            if expr.ty() == SqlType::Time
                && field.trim().eq_ignore_ascii_case("hour")
                && matches!(v, Value::Time(ns) if ns == crate::sql::value::NS_PER_DAY)
            {
                return Ok(Value::Numeric(Decimal::from_i64(24)));
            }
            if expr.ty() == SqlType::TimestampTz {
                let ns = scalar_to_timestamp(value_scalar(&v))?.unwrap_or(0);
                if field.trim().eq_ignore_ascii_case("julian") {
                    let wall = tz::current_zone().utc_to_wall(ns);
                    return Ok(Value::Numeric(super::value::pg_julian_numeric(wall, false)));
                }
                if extract_float_field(field, 0).is_some()
                    && !field.trim().eq_ignore_ascii_case("timezone")
                {
                    let eff = if field.trim().eq_ignore_ascii_case("epoch") {
                        ns
                    } else {
                        tz::current_zone().utc_to_wall(ns)
                    };
                    return Ok(match extract_float_field(field, eff) {
                        Some(f) => extract_value_from_f64(field, f),
                        None => Value::Null,
                    });
                }
                return tz::extract_from_instant(field, ns, &tz::current_zone())
                    .map(|x| Value::Numeric(Decimal::from_i64(x)));
            }
            if field.trim().eq_ignore_ascii_case("julian") {
                let ns = scalar_to_timestamp(value_scalar(&v))?.unwrap_or(0);
                let date_only = expr.ty() == SqlType::Date;
                return Ok(Value::Numeric(super::value::pg_julian_numeric(
                    ns, date_only,
                )));
            }
            let scalars = [ScalarRef::Text(field), value_scalar(&v)];
            apply_function_scalar(
                "extract",
                &scalars,
                &[SqlType::Text, SqlType::Timestamp],
                SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED),
                dict,
                now_ns,
            )
        }
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => {
            let lv = eval_group_expr(left, group_exprs, key_values, agg_values, dict, now_ns)?;
            let rv = eval_group_expr(right, group_exprs, key_values, agg_values, dict, now_ns)?;
            let distinct = is_distinct_scalars(value_scalar(&lv), value_scalar(&rv), dict)?;
            Ok(Value::Bool(distinct != *negated))
        }
        Expr::StrictNull { args, body, ty } => {
            // Review F11: any NULL strict argument yields NULL
            // without evaluating the body.
            for a in args {
                let v = eval_group_expr(a, group_exprs, key_values, agg_values, dict, now_ns)?;
                if v.is_null() {
                    // `is_null` on Value: NULL literal only.
                    return Ok(Value::Null);
                }
            }
            let v = eval_group_expr(body, group_exprs, key_values, agg_values, dict, now_ns)?;
            cast_scalar(value_scalar(&v), *ty, dict)
        }
        Expr::ScalarSubquery { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. }
        | Expr::Exists { .. } => Err(Error::Unsupported(
            "subquery was not rewritten before evaluation (internal)".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn like_matching() {
        assert!(like_match("AAPL", "AA%", false));
        assert!(like_match("AAPL", "A_P%", false));
        assert!(like_match("AAPL", "%PL", false));
        assert!(like_match("", "%", false));
        assert!(like_match("abc", "abc", false));
        assert!(!like_match("abc", "abd", false));
        assert!(!like_match("ab", "a_c", false));
        assert!(like_match("AbC", "a_c", true));
        assert!(like_match("aab", "%ab", false));
        assert!(!like_match("aab", "%ac", false));
    }

    /// speed fix: the branch-free constant-comparison forms
    /// must agree with `cmp_hit(op, cmp_f64_pg(v, c))` for every
    /// operator and every (value, constant) pair over finite, ±Inf,
    /// NaN (several payloads, incl. the canonical NULL bits and the
    /// escaped relation payload), ±0.0 and denormals; the slice
    /// kernel must additionally map only the canonical bits to NULL.
    #[test]
    fn cmp_f64_const_hit_matches_pg_ordering() {
        let vals: Vec<f64> = vec![
            0.0,
            -0.0,
            1.0,
            -1.0,
            500.0,
            -500.5,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0001), // escaped genuine NaN
            f64::from_bits(0xfff8_0000_0000_0000), // negative quiet NaN
            f64::from_bits(0x7ff0_0000_0000_0001), // signalling payload
            f64::from_bits(1),                     // denormal
            f64::MAX,
            f64::MIN_POSITIVE,
        ];
        let consts: Vec<f64> = vals.clone();
        let ops = [
            BinaryOp::Eq,
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
        ];
        for &v in &vals {
            for &c in &consts {
                for op in ops {
                    assert_eq!(
                        cmp_f64_const_hit(v, c, op),
                        cmp_hit(op, cmp_f64_pg(v, c)),
                        "v={v:?} ({:#x}) c={c:?} ({:#x}) op={op:?}",
                        v.to_bits(),
                        c.to_bits()
                    );
                }
            }
        }
        // Slice kernel: canonical NULL bits -> -1, everything else
        // follows PG ordering (round-4 semantics, unchanged).
        let slice: Vec<f64> = vals
            .iter()
            .copied()
            .chain(std::iter::once(f64::from_bits(
                crate::types::FLOAT_NULL_BITS,
            )))
            .collect();
        for &c in &consts {
            for op in ops {
                let expect: Vec<i8> = slice
                    .iter()
                    .map(|&v| {
                        if v.to_bits() == crate::types::FLOAT_NULL_BITS {
                            -1
                        } else {
                            tri_hit(cmp_hit(op, cmp_f64_pg(v, c)))
                        }
                    })
                    .collect();
                assert_eq!(
                    cmp_f64_slice_const(&slice, c, op),
                    expect,
                    "c={c:?} op={op:?}"
                );
            }
        }
        // Non-comparison operators keep the round-4 default arm.
        for &c in &consts {
            let out = cmp_f64_slice_const(&slice, c, BinaryOp::Plus);
            for (i, &v) in slice.iter().enumerate() {
                let want = if v.to_bits() == crate::types::FLOAT_NULL_BITS {
                    -1
                } else {
                    0
                };
                assert_eq!(out[i], want, "c={c:?} i={i}");
            }
        }
    }

    #[test]
    fn three_valued_logic() {
        assert_eq!(and3(Some(false), None), Some(false));
        assert_eq!(and3(Some(true), None), None);
        assert_eq!(and3(Some(true), Some(true)), Some(true));
        assert_eq!(and3(None, None), None);
    }

    #[test]
    fn integer_division_rules() {
        let dict = SymSnapshot::from_list(vec![]);
        let err = apply_binary_scalar(
            BinaryOp::Divide,
            ScalarRef::Long(1),
            ScalarRef::Long(0),
            SqlType::Long,
            SqlType::Long,
            SqlType::Long,
            &dict,
        );
        assert!(matches!(err, Err(Error::DivisionByZero)));
        // PG: float division by zero errors (22012) too; only a NaN
        // dividend yields NaN instead of an error.
        let ferr = apply_binary_scalar(
            BinaryOp::Divide,
            ScalarRef::Float(1.0),
            ScalarRef::Float(0.0),
            SqlType::Float,
            SqlType::Float,
            SqlType::Float,
            &dict,
        );
        assert!(matches!(ferr, Err(Error::DivisionByZero)));
        let nan = apply_binary_scalar(
            BinaryOp::Divide,
            ScalarRef::Float(f64::NAN),
            ScalarRef::Float(0.0),
            SqlType::Float,
            SqlType::Float,
            SqlType::Float,
            &dict,
        )
        .expect("NaN/0");
        assert!(
            matches!(nan, Value::Float(v) if v.is_nan()),
            "NaN/0 must be NaN, got {nan:?}"
        );
    }
}
