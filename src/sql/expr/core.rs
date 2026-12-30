use super::*;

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
        plan: Box<super::super::plan::QueryPlan>,
        /// Result type (first output column of the inner query).
        ty: SqlType,
    },
    /// `expr [NOT] IN (SELECT...)` (uncorrelated; rewritten to an
    /// [`Expr::InList`] of literals by the executor).
    InSubquery {
        /// Left-hand expression.
        expr: Box<Expr>,
        /// Inner query plan.
        plan: Box<super::super::plan::QueryPlan>,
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
        plan: Box<super::super::plan::QueryPlan>,
        /// Element type (the subquery's single output column type).
        elem_ty: SqlType,
    },
    /// `[NOT] EXISTS (SELECT...)` (uncorrelated; rewritten to a
    /// boolean literal by the executor).
    Exists {
        /// Inner query plan.
        plan: Box<super::super::plan::QueryPlan>,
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

pub(super) fn scalar_as_f64(s: ScalarRef<'_>) -> Option<f64> {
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
pub(super) fn scalar_is_decimal_family(s: ScalarRef<'_>) -> bool {
    matches!(
        s,
        ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_)
    )
}

pub(super) fn scalar_as_i64(s: ScalarRef<'_>) -> Option<i64> {
    match s {
        ScalarRef::Long(v) => Some(v),
        _ => None,
    }
}

pub(super) fn scalar_as_bool(s: ScalarRef<'_>) -> Option<bool> {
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

pub(super) fn scalar_kind(s: ScalarRef<'_>) -> &'static str {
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

pub(super) fn parse_bool_literal(t: &str) -> Option<bool> {
    match t.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "yes" | "y" | "on" => Some(true),
        "f" | "false" | "0" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

pub(super) fn value_kind_rank(v: &Value) -> u8 {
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
pub(super) fn float_text_out_of_range(literal: &str, value: f64, is_infinite: bool) -> bool {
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
pub(super) fn format_pg_array_literal(elements: &[Option<String>]) -> Option<String> {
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
pub(super) fn format_array_element_text(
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

pub(super) fn float_value(f: f64) -> Value {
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
pub(super) fn extract_decimal_from_f64(field: &str, f: f64) -> Decimal {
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

pub(super) fn extract_value_from_f64(field: &str, f: f64) -> Value {
    if f.is_nan() {
        Value::Null
    } else {
        Value::Numeric(extract_decimal_from_f64(field, f))
    }
}

pub(super) fn overflow_err(context: &str) -> Error {
    Error::Overflow(context.to_string())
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
            ScalarRef::Interval(iv) => iv
                .checked_negated()
                .map(Value::Interval)
                .ok_or_else(|| overflow_err("interval overflowed")),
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

pub(super) fn regex_is_match(pattern: &str, case_insensitive: bool, text: &str) -> Result<bool> {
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

/// PostgreSQL 18 keywords that cannot stand bare as identifiers
/// (`pg_get_keywords` categories R/C/T; category U unreserved
/// keywords stay bare), sorted for binary search. Probed from
/// PostgreSQL 18.7 (`pg-nonunreserved-keywords.txt`, batch-56).
const PG_NON_UNRESERVED_KEYWORDS: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "authorization",
    "between",
    "bigint",
    "binary",
    "bit",
    "boolean",
    "both",
    "case",
    "cast",
    "char",
    "character",
    "check",
    "coalesce",
    "collate",
    "collation",
    "column",
    "concurrently",
    "constraint",
    "create",
    "cross",
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "dec",
    "decimal",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "exists",
    "extract",
    "false",
    "fetch",
    "float",
    "for",
    "foreign",
    "freeze",
    "from",
    "full",
    "grant",
    "greatest",
    "group",
    "grouping",
    "having",
    "ilike",
    "in",
    "initially",
    "inner",
    "inout",
    "int",
    "integer",
    "intersect",
    "interval",
    "into",
    "is",
    "isnull",
    "join",
    "json",
    "json_array",
    "json_arrayagg",
    "json_exists",
    "json_object",
    "json_objectagg",
    "json_query",
    "json_scalar",
    "json_serialize",
    "json_table",
    "json_value",
    "lateral",
    "leading",
    "least",
    "left",
    "like",
    "limit",
    "localtime",
    "localtimestamp",
    "merge_action",
    "national",
    "natural",
    "nchar",
    "none",
    "normalize",
    "not",
    "notnull",
    "null",
    "nullif",
    "numeric",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "out",
    "outer",
    "overlaps",
    "overlay",
    "placing",
    "position",
    "precision",
    "primary",
    "real",
    "references",
    "returning",
    "right",
    "row",
    "select",
    "session_user",
    "setof",
    "similar",
    "smallint",
    "some",
    "substring",
    "symmetric",
    "system_user",
    "table",
    "tablesample",
    "then",
    "time",
    "timestamp",
    "to",
    "trailing",
    "treat",
    "trim",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "values",
    "varchar",
    "variadic",
    "verbose",
    "when",
    "where",
    "window",
    "with",
    "xmlattributes",
    "xmlconcat",
    "xmlelement",
    "xmlexists",
    "xmlforest",
    "xmlnamespaces",
    "xmlparse",
    "xmlpi",
    "xmlroot",
    "xmlserialize",
    "xmltable",
];

/// Packed-u128 keys of [`PG_NON_UNRESERVED_KEYWORDS`], sorted:
/// first 16 bytes little-endian with `(len << 120)` OR-folded in.
/// Keywords are ≤17 bytes and this table has 164 distinct keys,
/// so a hit at len < 16 is an exact keyword match (padding is
/// zero); len ≥ 16 hits are re-verified against the word table.
/// One pass validates the plain pattern and packs the key, then
/// one integer binary search replaces the old two scans + FNV
/// multiply + string search (round-2 speed fix, #295).
const PG_NON_UNRESERVED_KEYWORD_KEYS: &[u128] = &[
    2658455991569831745807614120560717417,
    2658455991569831745807614120560717423,
    2658455991569831745807614120560717668,
    2658455991569831745807614120560717684,
    2658455991569831745807614120560718447,
    2658455991569831745807614120560718689,
    2658455991569831745807614120560718697,
    3987683987354747618711421180847547748,
    3987683987354747618711421180847551329,
    3987683987354747618711421180847615585,
    3987683987354747618711421180847615589,
    3987683987354747618711421180848139361,
    3987683987354747618711421180848533350,
    3987683987354747618711421180848662882,
    3987683987354747618711421180848664169,
    3987683987354747618711421180848664430,
    3987683987354747618711421180848665967,
    3987683987354747618711421180848861042,
    3987683987354747618711421180848991841,
    5316911983139663491615228242789885284,
    5316911983139663491615228242822916460,
    5316911983139663491615228242823047540,
    5316911983139663491615228242823049075,
    5316911983139663491615228242823114606,
    5316911983139663491615228242823438691,
    5316911983139663491615228242823441509,
    5316911983139663491615228242823574132,
    5316911983139663491615228242873837943,
    5316911983139663491615228242873839458,
    5316911983139663491615228242939700594,
    5316911983139663491615228242940425574,
    5316911983139663491615228242940425582,
    5316911983139663491615228242957005428,
    5316911983139663491615228242957398630,
    5316911983139663491615228242973517940,
    5316911983139663491615228242973517943,
    5316911983139663491615228242973781866,
    5316911983139663491615228242974176106,
    5316911983139663491615228242991279721,
    5316911983139663491615228243040364643,
    5316911983139663491615228243040629621,
    5316911983139663491615228243074245996,
    5316911983139663491615228243075096931,
    5316911983139663491615228243158527599,
    6646139978924579364519035736995490921,
    6646139978924579364519035737011806580,
    6646139978924579364519035737112668279,
    6646139978924579364519035737129902438,
    6646139978924579364519035741358286195,
    6646139978924579364519035745635758965,
    6646139978924579364519035749746894182,
    6646139978924579364519035754259443064,
    6646139978924579364519035762630813795,
    6646139978924579364519035775717305973,
    6646139978924579364519035784408298087,
    6646139978924579364519035792662225774,
    6646139978924579364519035792729076335,
    6646139978924579364519035792729730665,
    6646139978924579364519035792730125679,
    6646139978924579364519035797259645539,
    6646139978924579364519035801251967604,
    6646139978924579364519035801252621414,
    6646139978924579364519035801369536882,
    6646139978924579364519035801386707308,
    6646139978924579364519035801469809255,
    6646139978924579364519035801553692012,
    6646139978924579364519035801588166249,
    6646139978924579364519035822727656033,
    7975367974709495237422953912206717539,
    7975367974709495237422953916770381429,
    7975367974709495237422953938043630182,
    7975367974709495237422954964658713966,
    7975367974709495237422956085595496808,
    7975367974709495237422961574764508009,
    7975367974709495237422963778082598755,
    7975367974709495237422969241280995702,
    7975367974709495237422969305671759973,
    7975367974709495237422970331934254451,
    7975367974709495237422970340758677103,
    7975367974709495237422970379245676898,
    7975367974709495237422970387768244325,
    7975367974709495237422973681992100215,
    7975367974709495237422975893849925986,
    9304595970494411110354631384705627502,
    9304595970494411110355205316840416630,
    9304595970494411110355205359956749921,
    9304595970494411110355206356389883747,
    9304595970494411110355213056538144353,
    9304595970494411110355762743481560176,
    9304595970494411110355762743498335596,
    9304595970494411110357155841994614116,
    9304595970494411110357155863403454828,
    9304595970494411110357155863671890286,
    9304595970494411110357167971067260782,
    9304595970494411110357718757639417698,
    9304595970494411110357723155870803298,
    9304595970494411110357725371771809638,
    9304595970494411110358844670280360310,
    9304595970494411110358844687560567155,
    9304595970494411110358849064065592937,
    9304595970494411110359409789444061285,
    9304595970494411110359419770661922148,
    9304595970494411110359423043712609656,
    9304595970494411110360815012548015727,
    9304595970494411110360833656917422704,
    10633823966279326990393823534095950198,
    10633823966279326990536266382215049059,
    10633823966279326990538780948262841720,
    10633823966279326990540768865218751864,
    10633823966279326990683466829932884596,
    10633823966279326990683466847314997863,
    10633823966279326991040101135869567342,
    10633823966279326991040109944780385897,
    10633823966279326991188151497536008048,
    10633823966279326991548712112399677039,
    10633823966279326991617124812541094244,
    10633823966279326991620215552476278131,
    10633823966279326991621618563488772711,
    11963051962064244689960190340072569203,
    11963051962064244727139375618715774828,
    11963051962064244728076115498073485166,
    11963051962064244764104914789209498994,
    11963051962064244764104919195811214707,
    11963051962064244893304186357814751856,
    11963051962064244893304187423118094179,
    11963051962064244930051308659839691124,
    11963051962064244966373665310723106915,
    11963051962064244985900998515661499768,
    11963051962064245002974150161892928888,
    11963051962064245003118833810399325801,
    11963051962064245004271754202625895800,
    11963051962064245096003023020512341609,
    13292279957849628188475330775467258721,
    13292279957849637687390273521712522596,
    13292279957849637687390275639282987882,
    13292279957849637854131550442071487338,
    13292279957849703671469527655862658418,
    13292279957849708560000540876223573368,
    13292279957849708560285407880900669283,
    13292279957849731932963433909872194410,
    13292279957849732245622196457557685098,
    14621507953756688199220149089204330868,
    14621507953772352214192723203302847338,
    14621507953772371234225882607503243635,
    14621507953773650994685077205355033450,
    14621507953774779382085942158293955434,
    15950735980808066747806583461835339107,
    15950735980809247376320789020557866339,
    15950735980817671782978323288266274147,
    15950735980824963264542849971547565432,
    15950735983597030316634989756165547373,
    15950735984822928339551242917592130931,
    15950735984822928339552930650744059235,
    15950735986997790482710709970507034467,
    17279972137699440337002788334339060586,
    17279972694782105810722360961946383713,
    17279973087820725280145362433994419576,
    17279973087841371207437142503220604280,
    18611168001974274407228609283329520995,
    18611250162821567814075003737409024874,
    18611289219839488044748273707348095850,
    18611472236894971553449989368321372012,
    20475486447471123465661779490047685987,
    166659514170535332028586446114874619235,
];

/// PostgreSQL `quote_ident` (#295): return the identifier bare
/// only when it is a plain lower-case name (`[a-z_][a-z0-9_]*`)
/// and not a keyword that cannot stand bare; otherwise return it
/// double-quoted with embedded quotes doubled. Matches PG 18.7
/// (`'hello'` → `hello`, `'Hello'`/`'select'`/`'x$'` → quoted,
/// `'over'` (unreserved) → bare).
pub(super) fn pg_quote_ident(ident: &str) -> String {
    let bytes = ident.as_bytes();
    if bytes.is_empty() {
        return "\"\"".to_string();
    }
    // Single pass: plain-pattern validation + key packing.
    let mut key: u128 = (bytes.len() as u128) << 120;
    let mut plain = bytes[0].is_ascii_lowercase() || bytes[0] == b'_';
    for (i, &b) in bytes.iter().enumerate() {
        if i < 16 {
            key |= u128::from(b) << (i * 8);
        }
        if i > 0 {
            plain &= b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_';
        }
    }
    let keyword = plain
        && PG_NON_UNRESERVED_KEYWORD_KEYS.binary_search(&key).is_ok()
        && (bytes.len() < 16 || PG_NON_UNRESERVED_KEYWORDS.binary_search(&ident).is_ok());
    if plain && !keyword {
        ident.to_string()
    } else {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }
}

pub(super) fn pg_size_pretty(mut v: i64) -> String {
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
pub(super) fn index_column_at(def: &str, attnum: usize) -> Option<String> {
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
pub(super) fn pg_index_column_text(item: &str) -> String {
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
        return if super::super::roles::current_identity().guc_superuser {
            "on".into()
        } else {
            "off".into()
        };
    }
    if let Some(v) = super::super::session_guc::current_value(&normalised) {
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
        // #547: the bound listen port recorded at server start.
        // A session-seeded value (wire login) wins above; this
        // arm answers after RESET ALL and for embedded holders of
        // a started server. No server started: "" as before.
        "port" => super::super::pg_funcs::listen_port()
            .map(|p| p.to_string())
            .unwrap_or_default(),
        _ => String::new(),
    }
}

/// Parse one array operand of `||`/`array_cat`/`array_append`/
/// `array_prepend`: SQL NULL maps to `None`; malformed text is the
/// PostgreSQL 22P02 invalid-text-representation error.
pub(super) fn array_node_arg(
    s: ScalarRef<'_>,
    dict: &SymSnapshot,
) -> Result<Option<super::super::array_value::Node>> {
    if s.is_null() {
        return Ok(None);
    }
    let Some(text) = scalar_to_text_string(s, dict) else {
        return Ok(None);
    };
    super::super::array_value::parse_nested(&text)
        .map(Some)
        .ok_or_else(|| Error::TypeError(format!("invalid array literal: {text:?}")))
}

/// Render one element operand for append/prepend: cast to the unified
/// element type (canonical PostgreSQL element text); SQL NULL stays a
/// NULL element.
pub(super) fn array_elem_leaf(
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
pub(super) fn array_result_elem_ty(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Array(oid) => SqlType::from_array_oid(oid).unwrap_or(SqlType::Text),
        _ => SqlType::Text,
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

pub(super) fn decode_numeric_var(offsets: &[u64], blob: &[u8]) -> Vec<Option<Decimal>> {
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
pub(super) enum F64Src<'a> {
    Num(NumCol<'a>),
    Dec(&'a Vector<'a>),
}

impl F64Src<'_> {
    #[inline]
    pub(super) fn get(&self, i: usize) -> Option<f64> {
        match self {
            F64Src::Num(c) => c.get_f64(i),
            F64Src::Dec(v) => vector_decimal_at(v, i).and_then(|d| {
                let f = d.to_f64();
                (!f.is_nan()).then_some(f)
            }),
        }
    }
}

pub(super) fn f64_src<'a>(v: &'a Vector<'a>) -> Option<F64Src<'a>> {
    if let Some(c) = num_col(v) {
        Some(F64Src::Num(c))
    } else if vector_decimal_capable(v) {
        Some(F64Src::Dec(v))
    } else {
        None
    }
}

pub(super) fn rev_cmp(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::GtEq => BinaryOp::LtEq,
        other => other,
    }
}

/// Exact `i64 -> f64` conversion check (round-trips through `i64`).
pub(super) fn i64_exact_as_f64(x: i64) -> bool {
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

/// Typed unary minus/plus/not over typed columns (see `typed_arith` for
/// the semantic contract). Returns `Ok(None)` to fall back.
pub(super) fn typed_unary(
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

/// One-row sub-view of `chunk` at row `i` (for the CASE per-row
/// fallback; tombstone addressing shifts by `i`).
pub(super) fn row_chunk<'a>(chunk: &ChunkView<'a>, i: usize) -> ChunkView<'a> {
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
                ChunkCol::Interval(v) => ChunkCol::Interval(&v[i..i + 1]),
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

/// Whether `e` is a row-local domain/range error PostgreSQL raises
/// only when the expression actually executes for a row that reaches
/// the result: division by zero (22012), float domain errors
/// (2201E/2201F from sqrt/ln/log/power), and numeric overflow
/// (22003 from trig infinities, exp, casts and arithmetic). The
/// vectorised kernels evaluate a whole chunk before the executor
/// applies its WHERE mask, so the mask-aware entry points below
/// re-evaluate per surviving row instead of propagating the
/// chunk-wide error (review F-5-1 for 22012; the same executed-rows
/// rule covers the other members of this class). Type, name and
/// shape errors are not deferrable: PostgreSQL raises those at
/// analysis time, before any row is considered.
pub(crate) fn is_deferrable_row_error(e: &Error) -> bool {
    matches!(
        e,
        Error::DivisionByZero | Error::Overflow(_) | Error::FloatDomain(_)
    )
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

pub(super) fn text_of(s: ScalarRef<'_>, dict: &SymSnapshot) -> Result<Option<String>> {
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

#[cfg(test)]
mod catalog_type_name_tests {
    use super::super::*;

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
