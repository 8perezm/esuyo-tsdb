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
    corr_aliases_of_twj, corr_and_of, corr_refs, corr_split_and, text_refs_alias, walk_expr_mut,
    walk_expr_read,
};

use super::value::{
    civil_from_days, days_from_civil, format_date_ns, format_timestamp_ns, format_timestamptz_ns,
    parse_date_ns, parse_timestamp_ns, parse_timestamptz_ns, NS_PER_DAY,
};
mod builders;
mod consteval;
mod core;
mod corr;
mod decorrelate;
mod rewrite;
mod scalarplan;
mod series;
#[cfg(test)]
mod tests;
mod tvf_expand;
use self::builders::and2;
use self::builders::as_subquery;
use self::builders::binop;
use self::builders::bool_lit;
use self::builders::call;
use self::builders::call_args;
use self::builders::call_count_star;
use self::builders::case_expr;
use self::builders::cast_null;
use self::builders::cast_to;
use self::builders::compound;
use self::builders::dot_field;
use self::builders::dt_is_int4;
use self::builders::dt_is_int8;
use self::builders::dt_timestamp;
use self::builders::dt_timestamptz;
use self::builders::expandarray_key_arg;
use self::builders::ident;
use self::builders::is_expandarray_call;
use self::builders::is_not_null;
use self::builders::is_null;
use self::builders::long_lit;
use self::builders::mk_call;
use self::builders::null_lit;
use self::builders::obj_last;
use self::builders::or2;
use self::builders::proj_as;
use self::builders::strip_nested;
use self::builders::table_fn_args;
use self::builders::unwrap_nested;
use self::consteval::add_interval;
use self::consteval::check_points;
use self::consteval::check_points_at_least;
use self::consteval::const_to_expr;
use self::consteval::eval_const;
use self::consteval::parse_array_text_const;
#[cfg(test)]
use self::consteval::parse_interval_full;
use self::consteval::ConstVal;
#[cfg(test)]
use self::consteval::IntervalVal;
use self::core::append_ordinality;
use self::core::check_skip_level_stmt;
use self::core::find_tuple_count;
use self::core::own_level_refs_query;
use self::core::transform_any_uncorr_select;
use self::core::try_field_planners;
use self::core::tuple_count_subquery;
use self::core::FieldExprs;
use self::corr::agg_call;
use self::corr::agg_window_flags;
use self::corr::analyze_corr;
use self::corr::any_all_case;
use self::corr::append_group_extras;
use self::corr::build_derived;
use self::corr::contains_subquery;
use self::corr::count_star_call;
use self::corr::fresh_alias;
use self::corr::grouped;
use self::corr::has_outer_qualified;
use self::corr::has_wildcard;
use self::corr::inner_aliases_of;
use self::corr::inner_select;
use self::corr::join_from_spec;
use self::corr::key_projection;
use self::corr::mixed_projection;
use self::corr::on_for_pairs;
use self::corr::outer_nonagg;
use self::corr::push_joins;
use self::corr::row_number_call;
use self::corr::sel_aliases;
use self::corr::side_class;
use self::corr::single_proj_expr;
use self::corr::wrap_rank_filter;
use self::corr::zero_arg_call;
use self::corr::CorrInfo;
use self::corr::CorrOut;
use self::corr::JoinSpec;
use self::corr::MixedCond;
use self::corr::SideClass;
use self::corr::SummaryRefs;
pub(crate) use self::rewrite::rewrite;
use self::rewrite::Rewriter;
use self::scalarplan::collect_candidates;
use self::scalarplan::factor_aliases;
use self::scalarplan::plan_any_corr;
use self::scalarplan::plan_exists;
use self::scalarplan::plan_in_like_expr;
use self::scalarplan::plan_lateral_derived;
use self::scalarplan::plan_scalar;
use self::scalarplan::plan_scalar_cardinality;
use self::scalarplan::plan_scalar_limit1;
use self::scalarplan::plan_scalar_skip_level;
use self::scalarplan::plan_where_in_like;
use self::scalarplan::replace_first_eq;
use self::scalarplan::replace_in_select;
use self::scalarplan::split_and_refs;
use self::scalarplan::transform_any_uncorr_in_expr;
use self::scalarplan::LateralPlan;
use self::scalarplan::Pos;
use self::series::build_union_query;
#[cfg(test)]
use self::series::gen_series;
use self::series::gen_tvf_rows;
use self::series::GenOut;
use self::series::MAX_TVF_POINTS;
use self::series::TVF_ROW_BYTES;
