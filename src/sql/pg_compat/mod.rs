//! PostgreSQL-compatibility layer for the SQL engine: parameter
//! substitution (`$1..` / `?` placeholders as typed literal AST nodes),
//! PG-ism rewrites (regex operators via planner handling, `COLLATE`
//! unwrapping, `= ANY(array)` to `IN`, `::regclass` resolution,
//! `current_user`-style keywords), plan-only `prepare`/describe, and
//! live virtual `pg_catalog` / `information_schema` tables built from
//! the engine catalog.
//!
//! Parameter values are substituted as typed AST literal nodes — never
//! by SQL string concatenation — so client input cannot change the
//! shape of the parsed statement.

use std::collections::HashSet;

use std::sync::Arc;

use sqlparser::ast as sast;

use crate::error::{Error, Result};

use crate::types::{ColumnDef, ColumnDefault, ColumnType};

use super::catalog::{SymSnapshot, TableHandle};

use super::pg_catalog_schema::{CATALOG_COLUMNS, CATALOG_NAMES};

use super::plan::LogicalPlan;

use super::value::{format_float, format_timestamp_ns, QueryResult, SqlType, Value};
mod asyncpg_intro;
mod asyncpg_intro_texts;
mod core;
mod correlated;
mod expand;
mod literals;
mod oids;
mod params;
mod rewrite;
mod shape;
#[cfg(test)]
mod tests;
mod virtual_defs;
mod virtual_schema;
mod walk;
use self::asyncpg_intro::asyncpg_intro_execute;
use self::asyncpg_intro::asyncpg_intro_result_columns;
use self::asyncpg_intro::is_asyncpg_intro_query;
use self::core::all_constraints;
use self::core::boolean;
use self::core::check_values_row_cap;
use self::core::col;
use self::core::col_t;
use self::core::column_ref_name;
use self::core::constraint_identity_parts;
use self::core::dot_field_name;
use self::core::expr_column_default;
use self::core::expr_generated;
use self::core::first_from_table;
use self::core::flt;
use self::core::fn_arg_ints;
use self::core::fn_arg_slice_ints;
use self::core::from_table_columns;
pub(crate) use self::core::func_last_name;
use self::core::gather_named_users;
pub(crate) use self::core::is_information_schema_relation;
use self::core::is_null_expr;
use self::core::is_sql_word_byte;
use self::core::lng;
use self::core::make_call;
use self::core::make_one_arg_call;
use self::core::make_zero_arg_call;
pub(crate) use self::core::maybe_refresh;
use self::core::named_window_ref_ranges;
use self::core::nul;
use self::core::numeric_long_expr;
use self::core::numeric_precision_scale;
use self::core::object_name_last_lower;
use self::core::pg_data_type;
use self::core::pg_type_name;
use self::core::prescan_starts;
use self::core::query_from_has_unnest;
use self::core::read_sql_word;
use self::core::referenced_table_names;
use self::core::reorder_rows;
use self::core::secondary_index_parts_of;
use self::core::skip_ws_comments;
use self::core::sql_word_lower;
use self::core::statement_top_bases;
use self::core::strip_nested_ref;
use self::core::typlen;
pub(crate) use self::core::user_table_names;
use self::core::utf8_len;
use self::core::value_to_ast_expr;
use self::core::view_output_columns;
pub use self::core::Prepared;
pub use self::core::ResultColumnDesc;
use self::core::UserInfo;
use self::core::VDef;
pub(crate) use self::core::MAX_EXPR_DEPTH;
pub(crate) use self::core::MAX_EXPR_RAW_DEPTH;
pub(crate) use self::core::MAX_SET_LEGS;
pub(crate) use self::core::NS_INFO_SCHEMA;
pub(crate) use self::core::NS_PG_CATALOG;
pub(crate) use self::core::NS_PUBLIC;
use self::core::PG_TYPE_IO;
pub(crate) use self::core::VALUES_AST_BYTES_PER_ATOM;
pub(crate) use self::core::VALUES_AST_BYTES_PER_ROW;
pub(crate) use self::correlated::corr_aliases_of_twj;
pub(crate) use self::correlated::corr_and_of;
pub(crate) use self::correlated::corr_refs;
pub(crate) use self::correlated::corr_split_and;
use self::correlated::corr_walk_query;
pub(crate) use self::correlated::text_refs_alias;
use self::expand::collect_aliases_query;
use self::expand::collect_table_aliases_stmt;
use self::expand::expand_derived_ref;
use self::expand::rewrite_expandarray_stmt;
use self::expand::ExpandMap;
use self::literals::any_array_elems;
use self::literals::array_elem_data_type;
use self::literals::fn_first_array_arg;
use self::literals::fold_any_all_literal;
use self::literals::format_ts_full;
use self::literals::interval_extract_expr;
pub(crate) use self::literals::interval_literal_full;
pub(crate) use self::literals::interval_literal_ns;
use self::literals::literal_array_elems;
use self::literals::literal_int;
use self::literals::literal_string;
use self::literals::long_literal_expr;
pub(crate) use self::literals::parse_interval_ns;
use self::literals::pg_size_literal;
use self::oids::array_oid_of_elem;
pub(crate) use self::oids::assign_class_oids;
use self::oids::assign_user_oids;
use self::oids::column_param_oid;
use self::oids::constraint_index_oid_of;
use self::oids::constraint_oid_of;
use self::oids::data_type_param_oid;
use self::oids::elem_oid_of_array;
use self::oids::fnv1a_oid;
pub(crate) use self::oids::is_array_oid;
use self::oids::is_float_oid;
use self::oids::is_int_oid;
use self::oids::is_text_oid;
use self::oids::is_ts_oid;
use self::oids::name_tableoid_projections_stmt;
use self::oids::pg_regproc_oid;
use self::oids::pg_relation_oid;
use self::oids::pg_type_io_oids;
use self::oids::pg_type_oid;
use self::oids::real_catalog_oid;
pub(crate) use self::oids::relation_oid_is_visible;
use self::oids::secondary_index_oid_of;
use self::oids::secondary_oid_map;
use self::oids::stmt_has_bare_tableoid;
pub(crate) use self::oids::synthetic_oid;
pub use self::oids::table_oid;
use self::oids::view_oid;
use self::oids::virtual_oid;
pub(crate) use self::oids::AUTH_MEMBERS_OID_BASE;
use self::oids::OID_BOOL;
use self::oids::OID_BPCHAR;
use self::oids::OID_DATE;
use self::oids::OID_FLOAT4;
use self::oids::OID_FLOAT8;
use self::oids::OID_INT2;
use self::oids::OID_INT4;
use self::oids::OID_INT8;
use self::oids::OID_INTERVAL;
use self::oids::OID_NUMERIC;
use self::oids::OID_OID;
pub(crate) use self::oids::OID_OVERFLOW_ATTRDEF;
pub(crate) use self::oids::OID_OVERFLOW_BACKING_INDEXES;
pub(crate) use self::oids::OID_OVERFLOW_CONSTRAINTS;
pub(crate) use self::oids::OID_OVERFLOW_FUNCTIONS;
#[cfg(test)]
pub(crate) use self::oids::OID_OVERFLOW_SECONDARY_INDEXES;
pub(crate) use self::oids::OID_OVERFLOW_VIEWS;
use self::oids::OID_TEXT;
use self::oids::OID_TIME;
use self::oids::OID_TIMESTAMP;
use self::oids::OID_TIMESTAMPTZ;
use self::oids::OID_UUID;
use self::oids::OID_VARCHAR;
#[cfg(test)]
pub(crate) use self::oids::USER_OID_BASE;
#[cfg(test)]
use self::oids::USER_OID_RANGE;
use self::params::dummy_value;
use self::params::infer_param_types;
pub(crate) use self::params::parse_one_with_params;
pub(crate) use self::params::placeholder_count;
use self::params::substitute_params;
pub(crate) use self::params::MAX_PLACEHOLDER_PARAMS;
use self::rewrite::generate_series_values;
use self::rewrite::generate_series_values_from_nums;
pub(crate) use self::rewrite::rewrite_fromless_locking_clause;
pub(crate) use self::rewrite::rewrite_generate_series;
pub(crate) use self::rewrite::rewrite_json_existence_ops;
pub(crate) use self::rewrite::rewrite_listening_channels;
pub(crate) use self::rewrite::rewrite_lock_clause_strengths;
pub(crate) use self::rewrite::rewrite_qualified_operators;
#[cfg(test)]
pub(crate) use self::rewrite::rewrite_statement;
pub(crate) use self::rewrite::rewrite_statement_maybe;
pub(crate) use self::rewrite::rewrite_window_exclude;
#[cfg(test)]
pub(crate) use self::rewrite::sql_may_need_rewrite;
pub(crate) use self::rewrite::stmt_mentions_wait_for_seq;
pub(crate) use self::shape::validate_sql_text_shape;
pub(crate) use self::shape::validate_sql_text_shape_estimate;
use self::shape::ShapeTok;
use self::shape::ShapeTokKind;
use self::virtual_defs::build_virtual_defs;
use self::virtual_schema::all_virtual_names;
use self::virtual_schema::build_compat_views;
use self::virtual_schema::compat_view_schema;
use self::virtual_schema::generated_catalog_schema;
pub(crate) use self::virtual_schema::is_virtual_name;
use self::virtual_schema::query_is_catalog_only_or_no_from;
use self::virtual_schema::render_column_default;
use self::virtual_schema::statement_is_catalog_only;
use self::virtual_schema::tainted_cte_names;
use self::virtual_schema::txt;
use self::virtual_schema::virtual_schema;
use self::virtual_schema::VIRTUAL_NAMES;
use self::walk::expr_child_ptrs_mut;
pub(crate) use self::walk::expr_children_read;
use self::walk::parse_query_sql;
use self::walk::tf_walk_query;
pub(crate) use self::walk::validate_expr_depth;
pub(crate) use self::walk::validate_query_depth;
pub(crate) use self::walk::walk_expr_mut;
pub(crate) use self::walk::walk_expr_read;
use self::walk::walk_statement;
pub(in crate::sql) use self::walk::walk_statement_mut;
