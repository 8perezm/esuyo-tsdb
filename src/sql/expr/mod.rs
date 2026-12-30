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

thread_local! {
    static REGEX_CACHE: std::cell::RefCell<std::collections::HashMap<(String, bool), std::sync::Arc<regex::Regex>>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}
mod core;
mod eval;
mod functions;
mod group;
mod scalar;
#[cfg(test)]
mod tests;
mod vector;
pub(crate) use self::core::and3;
pub use self::core::apply_unary_scalar;
use self::core::array_elem_leaf;
use self::core::array_node_arg;
use self::core::array_result_elem_ty;
pub(crate) use self::core::check_float_divisor;
pub(crate) use self::core::check_float_overflow;
pub(crate) use self::core::const_coeff_at_scale;
pub(crate) use self::core::const_f64_of;
pub(crate) use self::core::const_i64_of;
use self::core::decode_numeric_var;
use self::core::extract_decimal_from_f64;
use self::core::extract_value_from_f64;
use self::core::f64_src;
use self::core::float_text_out_of_range;
use self::core::float_value;
use self::core::format_array_element_text;
use self::core::format_pg_array_literal;
pub use self::core::format_type_with_typmod;
use self::core::i64_exact_as_f64;
use self::core::index_column_at;
pub(crate) use self::core::is_deferrable_row_error;
pub(crate) use self::core::is_distinct_scalars;
pub use self::core::like_match;
use self::core::overflow_err;
use self::core::parse_bool_literal;
pub(crate) use self::core::parse_int_input;
pub(crate) use self::core::parse_pg_array_literal;
use self::core::pg_index_column_text;
use self::core::pg_quote_ident;
use self::core::pg_size_pretty;
use self::core::regex_is_match;
use self::core::rev_cmp;
use self::core::row_chunk;
use self::core::scalar_as_bool;
use self::core::scalar_as_f64;
use self::core::scalar_as_i64;
pub(crate) use self::core::scalar_decimal_required;
use self::core::scalar_is_decimal_family;
use self::core::scalar_kind;
pub use self::core::scalar_text_cow;
pub(crate) use self::core::scalar_to_decimal;
pub use self::core::scalar_to_timestamp;
pub(crate) use self::core::session_setting_value;
use self::core::text_of;
pub(crate) use self::core::text_var_bytes_at;
pub(crate) use self::core::text_var_scalar_at;
pub use self::core::type_name_to_oid;
use self::core::typed_unary;
use self::core::value_kind_rank;
pub use self::core::value_scalar;
pub use self::core::AggFunc;
pub(crate) use self::core::BoolCol;
pub(crate) use self::core::ConstCoeff;
pub use self::core::Expr;
pub(crate) use self::core::F64Col;
use self::core::F64Src;
pub(crate) use self::core::I64Col;
pub(crate) use self::core::NumCol;
pub use self::core::ScalarRef;
pub use self::core::UnaryOp;
pub use self::eval::eval_expr;
pub use self::eval::eval_expr_for_rows;
pub use self::eval::eval_tri;
pub use self::eval::eval_tri_for_rows;
pub use self::functions::apply_function_scalar;
pub use self::group::eval_group_expr;
pub use self::scalar::apply_binary_scalar;
use self::scalar::cast_expr_scalar;
pub use self::scalar::cast_scalar;
pub(crate) use self::scalar::cmp_f64_const_hit;
pub(crate) use self::scalar::cmp_f64_pg;
#[cfg(test)]
use self::scalar::cmp_f64_slice_const;
#[cfg(test)]
use self::scalar::cmp_hit;
pub(crate) use self::scalar::cmp_tri;
pub use self::scalar::compare_scalars;
pub use self::scalar::compare_values;
use self::scalar::generic_cmp_tri;
use self::scalar::is_null_tri;
use self::scalar::scalar_to_text_string;
use self::scalar::tri_and;
use self::scalar::tri_bool;
use self::scalar::tri_hit;
use self::scalar::tri_not;
use self::scalar::tri_or;
use self::scalar::tri_to_boolvec;
use self::scalar::typed_arith;
use self::scalar::typed_in_tri;
use self::scalar::vector_to_tri;
pub use self::scalar::BinaryOp;
pub(crate) use self::vector::bool_col;
pub use self::vector::build_typed_vector;
pub(crate) use self::vector::f64_col;
pub(crate) use self::vector::i64_col;
pub use self::vector::sub_slice;
pub(crate) use self::vector::vector_decimal_at;
pub(crate) use self::vector::vector_decimal_capable;
pub use self::vector::ChunkCol;
pub use self::vector::ChunkView;
pub use self::vector::Vector;
