//! Logical planning: `sqlparser` AST -> [`LogicalPlan`].
//!
//! The planner resolves identifiers against the catalog schema (unquoted
//! names fold to lowercase, quoted names are preserved), checks types,
//! registers aggregates (deduplicated by function/argument/distinctness),
//! resolves `GROUP BY` / `HAVING` / `ORDER BY` output aliases and ordinals
//! by cloning the referenced projection expression, validates grouped
//! queries, and computes the referenced-column set used for column
//! pruning. Anything outside the Phase 2a surface is
//! [`Error::Unsupported`]; type problems are [`Error::TypeError`]; the
//! planner never panics on bad SQL.

use std::collections::{BTreeSet, HashMap};

use sqlparser::ast as sast;

use sqlparser::ast::Expr as AstExpr;

use crate::decimal::Decimal;

use crate::error::{Error, Result};

use crate::repl::record::AlterOp;

use crate::types::{
    encode_numeric_typmod, normalize_column_ids, numeric_precision, numeric_scale, validate_name,
    validate_numeric_typmod, validate_schema, ColumnData, ColumnDef, ColumnDefault, ColumnType,
    Date, NUMERIC_UNCONSTRAINED,
};

use super::catalog_meta::{CheckDef, EnforcementState};

use super::expr::{AggFunc, BinaryOp, Expr, UnaryOp};

use super::ext_agg::ExtAggFunc;

use super::ts_syntax::{AlterSpec, AlterSpecAction, FillSpec, SharedTsCursor, TsCursor};

use super::value::{
    format_timestamp_ns_precision, parse_date_ns, parse_time_ns, parse_timestamp_ns,
    parse_timestamptz_ns, SqlType, Value,
};
mod builtins;
mod core;
mod ddl;
mod dml;
mod expr_plan;
mod expr_types;
mod functions;
mod rewrite;
mod select;
mod setops;
#[cfg(test)]
mod tests;
mod window;
#[cfg(test)]
pub(crate) use self::builtins::builtin_function_names;
use self::builtins::check_table_function_outputs;
use self::builtins::fixup_table_function_outputs;
use self::builtins::is_builtin_function_name;
use self::core::bare_interval_in_literal;
use self::core::build_bare_asof_on;
use self::core::check_binding_syntax;
use self::core::check_no_bare_right_columns;
use self::core::check_wildcard_options;
use self::core::classify_default;
use self::core::columns_from_schema;
use self::core::combined_name_matches;
use self::core::const_u64_literal;
use self::core::constraint_index_columns;
use self::core::count_table_refs_set_expr;
use self::core::declared_symbol_typmod;
use self::core::default_output_name;
pub(crate) use self::core::default_result_pushable;
use self::core::designated_col_id;
use self::core::expand_wildcard;
use self::core::expr_col_set;
use self::core::find_working;
use self::core::implicit_retype_ok;
use self::core::is_default_expr;
pub(crate) use self::core::is_serial_type;
use self::core::join_output_columns;
use self::core::lower_bare_interval_in;
use self::core::matview_auto_refresh_from_options;
pub(crate) use self::core::norm_ident;
pub(crate) use self::core::object_name_last;
pub(crate) use self::core::object_name_qualifier;
use self::core::object_name_single;
use self::core::outer_has;
use self::core::parse_frame_bound_ast;
use self::core::parse_limit_clause;
use self::core::parse_range_bound_ast;
use self::core::parse_single_plain_source;
use self::core::plan_array_concat_op;
use self::core::plan_combined_expr;
pub(crate) use self::core::plan_expr_over_columns;
use self::core::plan_group_or_order_expr;
use self::core::plan_order_by_with;
use self::core::plan_query;
use self::core::plan_query_body;
pub use self::core::plan_statement;
use self::core::plan_synthetic_query;
use self::core::plan_table_sample;
use self::core::plan_value_expr;
use self::core::planned_has_volatile;
use self::core::query_ast_references_table;
use self::core::reject_nonconstant_expr;
use self::core::reject_nonconstant_expr_opts;
use self::core::resolve_combined;
use self::core::resolve_named_column;
use self::core::resolve_working;
pub(crate) use self::core::sample_linear_int_agg_flags;
use self::core::serial_seq_id;
pub(crate) use self::core::sql_type_from_data_type;
use self::core::top_conjuncts;
use self::core::type_error;
use self::core::unique_constraint_parts;
use self::core::unsupported;
pub(crate) use self::core::using_result_pushable;
use self::core::validate_explicit_cast;
use self::core::wall_now_ns;
pub use self::core::AggregateDef;
pub use self::core::AggregateOrder;
use self::core::ClassifiedDefault;
pub use self::core::CombinedColumn;
pub use self::core::FrameBound;
pub use self::core::JoinType;
pub use self::core::LatestPlan;
pub use self::core::LogicalPlan;
pub use self::core::OnConflictActionPlan;
pub use self::core::OnConflictPlan;
pub use self::core::OrderItem;
pub(crate) use self::core::PlanCtx;
pub use self::core::ProjectionItem;
pub use self::core::QueryPlan;
pub use self::core::SamplePlan;
pub use self::core::SetOpKind;
pub use self::core::SetOpPlan;
pub use self::core::TableSamplePlan;
use self::core::MAX_JOIN_CHAIN;
use self::ddl::eval_alter_default;
pub(crate) use self::ddl::parse_alter_using_text;
pub(crate) use self::ddl::plan_alter_spec;
use self::ddl::plan_alter_statement;
pub(crate) use self::ddl::plan_alter_using_sql;
pub(crate) use self::ddl::plan_check_expr;
use self::ddl::plan_create;
use self::ddl::plan_create_function;
use self::ddl::plan_create_index;
use self::ddl::plan_create_view;
use self::ddl::plan_drop_function;
pub(crate) use self::ddl::plan_generated_expr;
use self::ddl::plan_truncate;
#[cfg(test)]
pub use self::ddl::AlterAction;
pub use self::ddl::AlterPlan;
use self::dml::plan_delete;
use self::dml::plan_insert;
use self::dml::plan_update;
pub use self::dml::InsertPlan;
pub use self::dml::InsertSource;
use self::expr_plan::ExprPlanner;
use self::expr_types::arith_result;
use self::expr_types::array_arg_elem_of;
use self::expr_types::array_elem_of;
use self::expr_types::array_oid_for;
use self::expr_types::array_result_ty;
use self::expr_types::avg_result_ty;
use self::expr_types::checked_numeric_typmod;
use self::expr_types::coerce_comparison_pair;
use self::expr_types::coerce_text_literal;
use self::expr_types::comparable;
use self::expr_types::filter_count_arg;
use self::expr_types::fold_float_constants;
use self::expr_types::is_textish;
use self::expr_types::is_timestampish;
use self::expr_types::number_literal;
use self::expr_types::numeric_result_ty;
use self::expr_types::require_bool;
use self::expr_types::require_numeric;
pub(crate) use self::expr_types::resolve_temporal_ty;
use self::expr_types::unify_types;
use self::expr_types::wrap_filter_arg;
use self::expr_types::wrap_temporal_arg;
pub(crate) use self::functions::check_function_schema;
pub(crate) use self::functions::is_volatile_function;
use self::functions::plan_udf_table_factor;
use self::functions::validate_user_function;
use self::rewrite::alias_map;
use self::rewrite::apply_column_aliases;
use self::rewrite::apply_relation_column_aliases;
use self::rewrite::distinct_on_rewrite;
use self::rewrite::flatten_group_by;
use self::rewrite::qualify_unqualified_refs;
use self::rewrite::refresh_referenced;
use self::rewrite::rewrite_tvf_query;
use self::rewrite::rollup_rewrite;
use self::rewrite::shift_expr_columns;
use self::rewrite::transform_grouped_trees;
use self::select::apply_outer_order_limit;
use self::select::attach_lock_specs;
use self::select::count_table_refs_table_with_joins;
use self::select::expr_contains_subquery;
use self::select::finalize_select_plan;
use self::select::parse_plain_table_factor;
use self::select::plan_select;
use self::select::table_with_joins_ast_references_table;
use self::select::ScopeAssigner;
pub use self::select::SelectPlan;
pub use self::select::SourcePlan;
use self::setops::extract_values;
use self::setops::flatten_union_terms;
use self::setops::plan_set_operand;
use self::setops::plan_union_terms;
use self::setops::plan_values_query;
use self::setops::unify_union_types;
pub use self::setops::UnionPlan;
pub use self::setops::ValuesPlan;
pub use self::setops::MAX_VALUES_ROWS;
use self::window::plan_window_time;
use self::window::source_contains_window;
use self::window::validate_window_on_keys;
use self::window::window_exclude_wrapper;
use self::window::window_range_interval_ns;
use self::window::window_root_plan;
pub use self::window::WindowDef;
pub use self::window::WindowExclude;
pub use self::window::WindowFrame;
pub use self::window::WindowFunc;
pub use self::window::WindowJoinPlan;
pub use self::window::WindowOrder;
