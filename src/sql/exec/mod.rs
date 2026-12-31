//! Execution of planned statements.
//!
//! `SELECT` runs over one table (or a `FROM`-less single row) in
//! 256Ki-row chunk tasks distributed with `rayon`. Partitions are pruned by the
//! designated timestamp column's top-level conjuncts, and only referenced
//! columns are opened (column pruning). Tasks are tagged by
//! (partition, chunk) order and their results collected in that order, so
//! merges are deterministic regardless of scheduling.
//!
//! Row queries materialize per-row entries (projected values plus
//! `ORDER BY` keys). Aggregate queries accumulate per-chunk partial
//! aggregates (avg as sum+count, first/last in storage order) and merge
//! them. Most aggregate queries run a typed kernel path: `WHERE` becomes
//! a tri-state mask ([`eval_tri`]), grouping is reduced to dense group
//! ids (dense dictionary-index mapping for symbol keys, one FxHash
//! lookup per row otherwise), and each aggregate definition reduces over
//! typed column views with no per-row `Value` allocation. Queries the
//! typed path cannot represent (distinct aggregates, text min/max,
//! exotic multi-key grouping) fall back to the generic per-row
//! accumulator path, which shares the same merge/finalize pipeline.

// --- Lock order (must never be inverted) ------------------------------
// `delete_guard -> commit_guard -> seal_publish_guard ->
//  publish_write_gate -> table.writers`.
//
// Background seal/vacuum publishes take `commit_guard`,
// `seal_publish_guard`, `publish_write_gate` and `writers`, never
// `delete_guard`, the replication write lock/gate, or the pipeline
// barriers. Leader commit paths that must wait for in-flight
// layout publishes to settle (`bg_seal::wait_all_settled` /
// `bg_vacuum::wait_all_settled`) therefore never hold
// `commit_guard` while waiting (an upsert releases/reacquires it
// around inner calls and drops it before the append/flush). After
// settling, the layout recheck + log write run under the transport
// serialization (manual: pipeline barrier + repl write lock; Raft:
// write gate + pipeline barrier + applied-through-log), so no new
// seal/vacuum can be logged and applied between the recheck and the
// record becoming durable. `commit_update_replicated`,
// `commit_delete_chunked` and `flush_record_capture` follow this
// discipline — keep new leader paths on it.
// ----------------------------------------------------------------------

use std::collections::hash_map::Entry as MapEntry;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use std::hash::{BuildHasherDefault, Hasher};

use std::sync::Arc;

use rayon::prelude::*;

use crate::decimal::{Decimal, FixedCoeff, MAX_COEFF_DIGITS, MAX_DIGITS_BEFORE_POINT};

use crate::error::{Error, Result};

use crate::types::{
    checked_int, checked_long, checked_short, numeric_precision, numeric_scale, ColumnData,
    ColumnDef, ColumnDefault, ColumnSlice, ColumnType, Date, FLOAT_NULL, FLOAT_NULL_BITS, INT_NULL,
    LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL, SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
    UUID_NULL,
};

use super::cancel::{check_token, CancelToken};

use super::catalog::{MemUpdateChanges, PartitionSource, SymSnapshot, TableHandle};

use super::compensated::CompensatedSum;

use super::expr::{
    bool_col, compare_values, eval_expr, eval_expr_for_rows, eval_group_expr, eval_tri,
    eval_tri_for_rows, f64_col, i64_col, is_division_by_zero, sub_slice, AggFunc, BinaryOp,
    BoolCol, ChunkCol, ChunkView, Expr, F64Col, I64Col, ScalarRef, UnaryOp, Vector,
};

use super::ext_agg::{ExtAggFunc, ExtAggState};

use super::financial::{compute_window_generic, FinAggState};

use super::plan::{
    sample_linear_int_agg_flags, AggregateDef, AlterPlan, CombinedColumn, FrameBound, InsertPlan,
    InsertSource, JoinType, LogicalPlan, OnConflictActionPlan, OrderItem, ProjectionItem,
    QueryPlan, SamplePlan, SelectPlan, SetOpKind, SetOpPlan, SourcePlan, TableSamplePlan,
    UnionPlan, ValuesPlan, WindowDef, WindowExclude, WindowFrame, WindowFunc, WindowJoinPlan,
};

use super::sequences::SequenceAllocator;

use super::ts_syntax::FillSpec;

use super::value::{
    date_of_timestamp_ns, day_start_ns, decimal_to_i64_round, float_to_i64_round, format_date_ns,
    format_float, format_time_ns, format_timestamp_ns, format_timestamptz_ns, parse_date_ns,
    parse_time_ns, parse_timestamp_ns, parse_timestamptz_ns, symbol_text_at, ExecStats,
    QueryResult, ResultColumn, ResultSet, SqlType, Value,
};

// ---------------------------------------------------------------------------
// Atomic COPY frontend (design §3, task A3; owner decision: INSERT
// priority): `CopyTxState` drives the TX substrate
// (`crate::sql::tx`) invisibly per chunk and publishes only at the
// single commit marker. The frontend emits `Segment` placement for
// disk tables only (mem tables keep the substrate's in-memory
// `InPlace` staging, which is likewise invisible until commit):
// streaming COPY writes never touch live files, never hold an
// append token, and never block INSERTs — INSERTs keep flowing
// into the same table+date while a COPY streams. Segment start
// rows are allocated at commit apply (deterministically, under
// the mode's commit serialisation), not by reservation while
// streaming. `NewPartition` is never emitted by the frontend.
// ---------------------------------------------------------------------------

use crate::repl::record::{
    RecordKind, TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose, TX_CHUNK_MAX_PAYLOAD,
};

use crate::sql::tx::{CopyJournal, TxOutcome};

thread_local! {
    static TEMPORAL_CONV_MEMO: TemporalConvMemo =
        const { std::cell::RefCell::new(None) };
}

// Test-only counter (#242): how many in-block keyed upserts on THIS
// thread took the O(table) scan-classification path in
// `execute_insert_on_conflict` instead of the pk-index fast path.
// Thread-local so parallel lib tests cannot pollute each other's
// counts (the upsert executes synchronously on the caller's thread).
#[cfg(test)]
thread_local! {
    static UPSERT_SCAN_PATH_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

mod agg_exec;
/// Streaming typed arithmetic over aggregate arguments (`SUM(a*b)` and
/// friends). Kept in a child module so its kernels can reuse the private
/// accumulator helpers here without growing this file.
mod agg_expr;
mod agg_group;
mod agg_kernel;
mod agg_slice;
mod agg_state;
mod capture;
mod copy;
mod core;
mod cursor;
mod ddl;
mod dml_delete;
mod dml_insert;
mod dml_mutation;
mod dml_update;
mod entry;
mod gather;
mod join;
mod join_asof;
mod join_window;
mod latest_on;
mod maint;
mod matview;
mod project;
mod relation;
mod sample_by;
mod sample_fill;
mod scan;
mod select_filter;
mod set_ops;
mod temporal;
#[cfg(test)]
mod tests;
mod txn;
mod values;
mod window;
mod window_fast;
mod window_state;
use self::agg_exec::finalize_agg;
use self::agg_exec::finalize_from_stats;
use self::agg_exec::finalize_task_outputs;
use self::agg_exec::nk_col;
use self::agg_exec::nk_f;
use self::agg_exec::nk_finalize;
use self::agg_exec::nk_i;
use self::agg_exec::nk_plan;
use self::agg_exec::nk_present;
use self::agg_exec::os_finalize_f64;
use self::agg_exec::os_finalize_i64;
use self::agg_exec::parted_direct_agg;
use self::agg_exec::parted_direct_mul_sum;
use self::agg_exec::try_distinct_symbol_direct;
use self::agg_group::compute_gids;
use self::agg_group::gid_at;
use self::agg_group::gid_runs_capped;
use self::agg_group::group_topk_shape;
use self::agg_group::grouped_symbol_ids;
use self::agg_group::kern_grouped_runs;
use self::agg_group::merge_typed_dense_sym;
use self::agg_group::sym_group_key_values;
use self::agg_group::trim_group_selection;
use self::agg_group::NumGidKey;
use self::agg_group::DENSE_SYMBOL_LIMIT;
use self::agg_kernel::agg_mode;
use self::agg_kernel::apply_distinct;
#[cfg(test)]
use self::agg_kernel::apply_kernel;
use self::agg_kernel::fresh_agg_state;
use self::agg_kernel::fused_agg_eligible;
use self::agg_kernel::generic_synth_agg;
use self::agg_kernel::numeric_agg_scale;
use self::agg_kernel::numeric_typed_ok;
pub(crate) use self::agg_kernel::push_typed;
use self::agg_kernel::run_agg_chunk;
use self::agg_kernel::run_agg_chunk_typed;
use self::agg_kernel::AggChunk;
use self::agg_kernel::AggGroup;
use self::agg_kernel::AggKind;
use self::agg_kernel::AggMode;
use self::agg_kernel::AggState;
use self::agg_kernel::MaskPred;
use self::agg_kernel::NkAggPlan;
use self::agg_kernel::TypedChunk;
use self::agg_kernel::TypedGroupMeta;
use self::agg_slice::kern_fused_float_slice;
use self::agg_slice::kern_fused_long_slice;
use self::agg_slice::kern_sum_float;
use self::agg_slice::kern_sum_float_mul_slice;
use self::agg_slice::kern_sum_float_opt;
use self::agg_slice::kern_sum_float_slice;
use self::agg_slice::kern_sum_long;
use self::agg_slice::kern_sum_long_slice;
use self::agg_slice::kern_sum_narrow_slice;
use self::agg_slice::kern_sum_num16_slice;
use self::agg_slice::kern_sum_num8_slice;
use self::agg_slice::kern_wfloat;
use self::agg_state::acc_at;
use self::agg_state::finalize_acc;
use self::agg_state::fresh_acc;
use self::agg_state::kern_count_first_last;
use self::agg_state::kern_count_first_last_filtered;
use self::agg_state::kern_count_star;
use self::agg_state::kern_minmax_b;
use self::agg_state::kern_minmax_f;
use self::agg_state::kern_minmax_f_values;
use self::agg_state::kern_minmax_i;
use self::agg_state::kern_minmax_i_values;
use self::agg_state::kern_minmax_num16_slice;
use self::agg_state::kern_minmax_num8_slice;
use self::agg_state::kern_minmax_num_cand;
use self::agg_state::kern_sum_num_cand;
use self::agg_state::kern_welford;
use self::agg_state::materialise_first_last;
use self::agg_state::median_f64_slice;
pub(crate) use self::agg_state::median_value;
use self::agg_state::merge_acc;
use self::agg_state::merge_agg;
use self::agg_state::num_dec_at_scale;
use self::agg_state::num_gid_key;
use self::agg_state::num_minmax_push_cand;
use self::agg_state::num_minmax_push_coeff;
use self::agg_state::num_minmax_push_dec;
use self::agg_state::num_sum_add_total;
use self::agg_state::num_sum_push_coeff;
use self::agg_state::num_sum_push_dec;
use self::agg_state::num_sum_state_at;
use self::agg_state::plain_accum_kind;
use self::agg_state::sum_long_f64_const_filtered;
use self::agg_state::welford_finalize;
use self::agg_state::welford_push;
use self::agg_state::Acc;
use self::agg_state::NkAcc;
use self::agg_state::NkColKind;
use self::agg_state::NumSumState;
use self::agg_state::SingleSlot;
use self::agg_state::DENSE_AGG_ACC_CAP;
use self::capture::capture_compress;
use self::capture::capture_seal_entries;
use self::capture::capture_vacuums;
use self::capture::compress_entries_from_captures;
use self::capture::flush_record_capture;
use self::capture::gc_superseded_update_patches;
use self::capture::intern_successor_symbols;
use self::capture::prev_patch_values;
use self::capture::publish_captured_successors;
use self::capture::recheck_compress_captures;
use self::capture::seal_entries_from_captures;
use self::capture::successor_columns;
use self::capture::successor_patches_standalone;
use self::capture::vacuum_entries_from_captures;
#[cfg(test)]
use self::capture::validate_captured_records;
use self::capture::whole_partition_proof;
use self::capture::SealCapture;
pub(crate) use self::copy::commit_copy_txs;
pub(crate) use self::copy::copy_tx_mode;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::copy::fault_copy_commit_pause_arm_for_txid;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::copy::fault_copy_commit_pause_release;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::copy::fault_copy_commit_pause_wait_reached;
pub(crate) use self::copy::reject_generated_copy_targets;
pub use self::copy::CopyOutScanner;
pub(crate) use self::copy::CopyTxMode;
pub(crate) use self::copy::CopyTxState;
use self::core::any_layout_inflight;
use self::core::apply_offset_limit;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_delete_using_pause_after;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_on_conflict_pause_after;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_query_pause_for_token;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_query_pause_next;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_query_pause_next_for_engine;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_query_pause_next_wait_for_seq;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_truncate_pause_after;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::arm_update_from_pause_after;
#[cfg(feature = "fault-inject")]
pub(crate) use self::core::bars_fastpath_enabled;
#[cfg(feature = "fault-inject")]
pub use self::core::bars_fastpath_hits;
pub(crate) use self::core::batch_fault_after_log;
pub(crate) use self::core::batch_fault_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::batch_fault_checkpoint_disarm;
use self::core::batch_key_of;
use self::core::build_slot_index;
use self::core::canon_symbol;
pub(crate) use self::core::check_token_pub;
use self::core::check_unique_constraint_names;
use self::core::clamp_var;
use self::core::collect_bare_left_columns;
use self::core::collect_first_error;
use self::core::collected_state_bytes;
use self::core::const_timestamp;
use self::core::const_timestamp_for;
use self::core::count_filtered;
use self::core::dates_with_physical_rows;
use self::core::decode_symbol_text;
use self::core::def_needs_i128;
pub(crate) use self::core::delete_using_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::delete_using_pause_reached;
use self::core::dense_slot_path_worth_prefix;
use self::core::designated_col_ty;
use self::core::div_round_i128;
use self::core::effective_symbol_id;
pub(crate) use self::core::empty_column;
use self::core::engine_disk_root;
use self::core::ensure_group;
use self::core::entries_to_result_set;
use self::core::entries_to_result_set_par;
use self::core::exec_profile_enabled;
use self::core::explain_index_line;
use self::core::expr_uses_sequence;
use self::core::extract_side_keys;
use self::core::f64_key_word;
use self::core::f64_key_word_bits;
use self::core::format_pg_array_literal;
pub(crate) use self::core::fx_map_with_capacity;
use self::core::i128_to_i64_clamped;
use self::core::identity_where;
use self::core::internal_err;
use self::core::interp_trunc_i128;
use self::core::is_designated_column;
use self::core::is_textish_key;
use self::core::kept;
use self::core::key_mode_for_cols;
use self::core::key_mode_for_tys;
use self::core::kind_table_id;
use self::core::kth_f64;
use self::core::kth_i64;
use self::core::kth_pair_f64;
use self::core::kth_pair_i64;
use self::core::layout_race_identity;
use self::core::layout_race_schema_unchanged;
use self::core::lower_hi;
use self::core::max_recursive_iterations;
use self::core::merge_best_i;
use self::core::mul_pair_shape;
use self::core::name_eq;
use self::core::normalize_cmp;
#[cfg(feature = "fault-inject")]
pub(crate) use self::core::note_bars_fastpath_hit;
use self::core::ns_midpoint;
pub(crate) use self::core::on_conflict_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::on_conflict_pause_reached;
use self::core::os_entry;
use self::core::os_extract;
use self::core::overflow_msg;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::park_at_query_pause;
use self::core::parse_bool_text;
pub(crate) use self::core::per_row_applied_failure;
use self::core::push_numeric16;
use self::core::push_numeric8;
use self::core::push_range_tasks;
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) use self::core::query_pause_at_wait_for_seq;
#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) use self::core::query_pause_at_wait_for_seq;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::query_pause_reached;
use self::core::raise_lo;
pub(crate) use self::core::reject_serial_in_raft;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::release_delete_using_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::release_on_conflict_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::release_query_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::release_truncate_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::release_update_from_pause;
#[cfg(feature = "fault-inject")]
pub use self::core::reset_bars_fastpath_hits;
use self::core::rev_cmp_local;
use self::core::rows_affected_and_rows;
use self::core::schema_changed_is_layout_race;
#[cfg(feature = "fault-inject")]
pub use self::core::set_bars_fastpath_enabled;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::set_batch_fault;
use self::core::settle_layout_partitions;
use self::core::spans_multiple_dates;
use self::core::sql_type_disc;
use self::core::storage_float_to_rel;
use self::core::stream_combine;
use self::core::stream_hash_bytes;
use self::core::stream_hash_raw;
use self::core::sum_long_f64_filtered;
use self::core::sum_long_i64_filtered;
use self::core::sum_long_sym_filtered;
use self::core::sym_rep_slot;
use self::core::symbol_slice_to_column;
pub(crate) use self::core::text_var_at;
#[cfg(feature = "server")]
use self::core::tick_row_estimate;
pub(crate) use self::core::truncate_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::truncate_pause_reached;
use self::core::unique_constraint_index_defs;
pub(crate) use self::core::update_from_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::update_from_pause_reached;
use self::core::value_as_f64;
pub(crate) use self::core::var_decimal_at;
use self::core::widen_int;
use self::core::widen_short;
use self::core::wire_oids_for_query;
use self::core::BatchConflictAction;
use self::core::BuildSlot;
use self::core::DirectKey;
use self::core::Entry;
use self::core::FlOrd;
use self::core::FlVal;
pub(crate) use self::core::FxHashMap;
use self::core::GidResult;
use self::core::GroupKey;
use self::core::KeyMode;
use self::core::KeyVal;
use self::core::NkCol;
use self::core::NumBest;
use self::core::NumCand;
use self::core::NumSum;
use self::core::OsCollector;
use self::core::OsKind;
use self::core::SideSrc;
use self::core::SnapshotIndex;
use self::core::StreamKey;
use self::core::SymRank;
use self::core::TextPart;
use self::core::WGroup;
use self::core::BATCH_CONFLICT_THRESHOLD;
pub use self::core::BATCH_FAULT_AFTER_LOG;
pub use self::core::BATCH_FAULT_BEFORE_LOG;
use self::core::CTAS_STAGING_COUNTER;
use self::core::DISK_DIRTY_KEY_LIMIT;
use self::core::FX_SEED;
use self::core::LAYOUT_RACE_MAX_RETRIES;
use self::core::MAX_RECURSIVE_ROWS;
use self::core::NO_BUILD_ROW;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::QUERY_PAUSE_ENGINE;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::QUERY_PAUSE_NEXT;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::QUERY_PAUSE_TOKEN;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::QUERY_PAUSE_WAIT_SEQ;
use self::core::SINGLE_EMPTY;
use self::core::SINGLE_NULL_BIT;
use self::cursor::FastCursor;
use self::cursor::StreamUnit;
use self::ddl::alter_command;
use self::ddl::ddl_lock_tables;
use self::ddl::execute_alter;
use self::ddl::execute_create;
use self::ddl::execute_create_function;
use self::ddl::execute_create_index;
use self::ddl::execute_create_table_as;
use self::ddl::execute_create_view;
use self::ddl::execute_drop;
use self::ddl::execute_drop_function;
use self::ddl::execute_drop_index;
use self::ddl::execute_drop_view;
use self::ddl::execute_rename;
use self::ddl::execute_truncate;
use self::ddl::rename_output_columns;
use self::ddl::repl_create;
use self::ddl::repl_drop;
pub(crate) use self::ddl::resolve_target_indexes;
pub(crate) use self::ddl::truncate_column;
use self::ddl::unique_index_defs;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::arm_delete_pause_after_journal_for;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::arm_delete_pause_for;
#[cfg(test)]
#[cfg(test)]
use self::dml_delete::arm_delete_pk_pause_for;
#[cfg(test)]
pub(crate) use self::dml_delete::check_delete_returning_limit;
#[cfg(test)]
use self::dml_delete::delete_chunk_pred_bytes;
pub(crate) use self::dml_delete::delete_fault_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::delete_fault_checkpoint_disarm;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::delete_pause_after_journal_reached;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::delete_pause_reached;
#[cfg(test)]
#[cfg(test)]
use self::dml_delete::delete_pk_pause_reached;
#[cfg(test)]
pub use self::dml_delete::delete_returning_max_rows;
use self::dml_delete::delete_scan_pool_for_statement;
use self::dml_delete::deleted_block_mask;
use self::dml_delete::execute_delete;
use self::dml_delete::execute_delete_using;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::release_delete_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::release_delete_pause_after_journal;
#[cfg(test)]
#[cfg(test)]
use self::dml_delete::release_delete_pk_pause;
use self::dml_delete::selection_intersects_deleted;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_delete::set_delete_fault;
use self::dml_delete::DeleteHolds;
pub use self::dml_delete::DELETE_FAULT_AFTER_FLIPS;
pub use self::dml_delete::DELETE_FAULT_AFTER_JOURNAL;
pub use self::dml_delete::DELETE_FAULT_AFTER_LOG;
pub use self::dml_delete::DELETE_FAULT_AFTER_PUBLISH;
pub use self::dml_delete::DELETE_FAULT_AFTER_STAGING;
pub use self::dml_delete::DELETE_FAULT_BEFORE_APPLY_PUBLISH;
pub use self::dml_delete::DELETE_FAULT_BEFORE_JOURNAL_FSYNC;
pub use self::dml_delete::DELETE_FAULT_BEFORE_LOG;
pub use self::dml_delete::DELETE_FAULT_BETWEEN_FLIPS;
pub(crate) use self::dml_insert::append_partitioned;
pub(crate) use self::dml_insert::build_insert_partitions;
use self::dml_insert::execute_insert;
pub(crate) use self::dml_insert::parse_fast_insert;
pub(crate) use self::dml_insert::try_execute_insert_many;
pub(crate) use self::dml_insert::try_fast_insert;
#[cfg(test)]
#[cfg(test)]
pub(crate) use self::dml_insert::upsert_scan_path_count_for_test;
pub(crate) use self::dml_insert::FastInsert;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_insert::{
    arm_insert_many_pause, insert_many_pause_reached, release_insert_many_pause,
};
use self::dml_mutation::batch_returning_rows;
use self::dml_mutation::empty_returning_result;
use self::dml_mutation::merged_returning_result;
use self::dml_mutation::mutation_conjuncts;
use self::dml_mutation::mutation_legacy_scan;
use self::dml_mutation::mutation_selection;
use self::dml_mutation::mutation_tasks;
use self::dml_mutation::returning_columns;
pub(crate) use self::dml_mutation::returning_result;
pub(crate) use self::dml_mutation::returning_result_in;
use self::dml_mutation::with_mutation_chunk;
use self::dml_mutation::MutationTask;
use self::dml_mutation::MutationTaskKind;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::arm_update_pause_after_journal_for;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::arm_update_pause_for;
use self::dml_update::check_update_serial_null;
use self::dml_update::execute_update;
use self::dml_update::execute_update_from;
use self::dml_update::fused_acc_update;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::release_update_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::release_update_pause_after_journal;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::set_update_fault;
use self::dml_update::update_agg;
pub(crate) use self::dml_update::update_fault_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::update_fault_checkpoint_disarm;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::update_pause_after_journal_reached;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::dml_update::update_pause_reached;
use self::dml_update::BatchConflictUpdate;
use self::dml_update::StagedUpdate;
use self::dml_update::UpdateTaskHits;
pub use self::dml_update::UPDATE_FAULT_AFTER_FLIPS;
pub use self::dml_update::UPDATE_FAULT_AFTER_JOURNAL;
pub use self::dml_update::UPDATE_FAULT_AFTER_LOG;
pub use self::dml_update::UPDATE_FAULT_AFTER_PUBLISH;
pub use self::dml_update::UPDATE_FAULT_AFTER_STAGING;
pub use self::dml_update::UPDATE_FAULT_BEFORE_APPLY_PUBLISH;
pub use self::dml_update::UPDATE_FAULT_BEFORE_JOURNAL_FSYNC;
pub use self::dml_update::UPDATE_FAULT_BEFORE_LOG;
pub use self::dml_update::UPDATE_FAULT_BETWEEN_FLIPS;
pub use self::entry::execute_plan;
pub use self::entry::execute_query;
use self::gather::append_gathered_all;
use self::gather::chunk_from_gathered;
use self::gather::gather_column;
use self::gather::gather_for_sources;
use self::gather::gather_probe_slice;
use self::gather::gather_result_columns;
use self::gather::probe_col_for;
use self::gather::push_gathered_at;
use self::gather::GatheredCol;
use self::gather::ProbeCol;
use self::join::execute_join;
use self::join::execute_splice_join;
use self::join::split_join_where;
use self::join::try_execute_join_streaming;
use self::join::JoinKey;
use self::join::RelCol;
use self::join_asof::asof_key_val;
use self::join_asof::decompose_asof;
use self::join_asof::execute_asof_join;
use self::join_asof::source_contains_asof;
use self::join_asof::try_execute_asof_streaming_agg;
use self::join_asof::LeftTopK;
use self::join_asof::RangeKey;
use self::join_window::execute_window_join;
use self::latest_on::execute_latest_on;
use self::maint::compress_fence_state;
use self::maint::execute_backup;
use self::maint::execute_compress;
use self::maint::execute_repair;
use self::maint::execute_seal;
use self::maint::execute_vacuum;
use self::maint::manual_post_append_auto_seal;
use self::maint::manual_post_append_auto_seal_locked;
use self::maint::publish_vacuum_stats;
#[cfg(feature = "server")]
use self::maint::raft_auto_seal_preflight;
#[cfg(feature = "server")]
use self::maint::raft_post_append_auto_seal;
use self::maint::repl_auto_seal_preflight;
use self::maint::repl_compress;
use self::maint::repl_seal;
use self::maint::repl_vacuum;
pub(crate) use self::maint::run_auto_vacuum_sweep;
pub(crate) use self::maint::run_auto_vacuum_sweep_table;
use self::maint::vacuum_targets;
use self::maint::wait_vacuum_before_reserve;
// `wait_layout_settled` (non-cancellable) is retained for the
// #366 test choreography; statement paths use the cancellable form.
#[allow(unused_imports)]
use self::maint::{wait_layout_settled, wait_layout_settled_cancellable};
use self::matview::execute_create_matview;
use self::matview::execute_drop_matview;
use self::matview::execute_refresh_matview;
use self::matview::execute_rename_matview;
pub(crate) use self::matview::matview_collect_sources;
use self::matview::matview_column_typmod;
use self::matview::refuse_matview_write;
use self::project::eval_bool_literal_expr;
use self::project::eval_fast_value;
use self::project::eval_row_default;
use self::project::eval_row_default_for;
use self::project::expr_column_set;
use self::project::expr_contains_special;
use self::project::expr_is_literal;
use self::project::remap_expr_columns;
use self::project::rewrite_expr;
use self::project::rewrite_expr_nodes;
use self::project::rewrite_recursive_ref;
use self::project::rewrite_select_plan;
use self::project::rewrite_sym_time_bucket_group;
use self::project::rewrite_time_bucket_group;
pub(crate) use self::project::FastCast;
pub(crate) use self::project::FastText;
pub(crate) use self::project::FastValue;
use self::relation::append_result_columns;
use self::relation::append_slice_rows;
use self::relation::cmp_direct_key;
use self::relation::compact_result_column;
use self::relation::compare_key;
use self::relation::eval_mask_relation;
use self::relation::eval_over_relation;
use self::relation::extract_col_keys;
use self::relation::filter_relation;
use self::relation::key_col;
use self::relation::materialize_base_relation;
use self::relation::materialize_query_relation;
use self::relation::merge_result_column;
use self::relation::pair_relation;
use self::relation::rel_float_is_null;
use self::relation::rel_float_read;
use self::relation::rel_float_store;
use self::relation::rel_key_str;
use self::relation::relation_chunk;
use self::relation::relation_from_rows;
use self::relation::relcol_from_values;
use self::relation::relcol_get_value;
use self::relation::run_plan_over_relation;
use self::relation::slice_result_columns;
use self::relation::try_plain_relation_result;
use self::relation::vector_to_result_column;
use self::relation::BuildTable;
use self::relation::KeyCol;
use self::relation::PackedKey;
use self::relation::Relation;
use self::relation::TaskOutput;
use self::sample_by::build_sample_column;
use self::sample_by::execute_sample_by;
use self::sample_by::filter_tablesample;
use self::sample_by::sample_from_instant;
use self::sample_by::sample_labels_between;
use self::sample_by::sample_range_labels;
use self::sample_by::sample_to_instant;
use self::sample_fill::finish_sample_by;
use self::scan::batch_chunk_hits;
use self::scan::chunk_ts_slice;
use self::scan::estimate_table_rows;
pub use self::scan::execute_select;
use self::scan::execute_source;
use self::scan::fast_builder;
use self::scan::fast_param_payload_bytes;
use self::scan::fast_write_reject;
use self::scan::finish_with_no_sources;
use self::scan::idx_scan_snapshot;
use self::scan::make_chunk;
use self::scan::materialize_table;
use self::scan::partitions_with_rows;
use self::scan::push_fast_row;
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) use self::scan::query_pause_at_select_start;
#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) use self::scan::query_pause_at_select_start;
use self::scan::resolve_fast_numbers;
use self::scan::run_row_chunk;
use self::scan::run_row_chunk_direct;
use self::scan::run_select;
#[cfg(test)]
use self::scan::select_scan_pool_for_statement;
use self::scan::source_output_columns;
use self::scan::source_parted;
use self::scan::splice_fast_key_component;
use self::scan::splice_fast_time;
use self::scan::sym_bucket_interval;
#[cfg(test)]
use self::scan::writer_scan_pool;
#[cfg(test)]
use self::scan::writer_scan_threads;
use self::scan::DirectChunk;
pub(crate) use self::scan::PartitionedColumns;
pub use self::scan::SelectStreamScanner;
use self::scan::SingleTable;
use self::scan::CHUNK_ROWS;
use self::select_filter::all_conjuncts_enforced;
use self::select_filter::attr_selection;
use self::select_filter::attr_stats_add;
use self::select_filter::cmp_ordered_opt;
use self::select_filter::col_stats_f;
use self::select_filter::col_stats_i;
use self::select_filter::collect_conjuncts;
use self::select_filter::date_in_pruning;
use self::select_filter::direct_topk_k;
use self::select_filter::f64_slice_stats;
use self::select_filter::float_ordered_bits;
use self::select_filter::fused_pred_subslice;
use self::select_filter::i64_slice_stats;
use self::select_filter::identity_ordered_f64;
use self::select_filter::identity_ordered_i64;
use self::select_filter::identity_symbol_segments;
use self::select_filter::merge_sort_cancellable;
use self::select_filter::prune_from_where;
use self::select_filter::prune_partitions;
use self::select_filter::reduce_direct_chunk_topk;
use self::select_filter::selection_skipped;
use self::select_filter::sort_collected;
use self::select_filter::sort_entries;
use self::select_filter::sort_unique_key_refs;
use self::select_filter::source_ts_sorted;
use self::select_filter::topk_shape;
use self::select_filter::topk_trim_ok;
use self::select_filter::trim_selection_topk;
use self::select_filter::try_order_stats_direct;
use self::select_filter::where_conjuncts;
use self::select_filter::where_mask;
use self::select_filter::where_mask_pred;
use self::select_filter::ColStats;
use self::select_filter::FusedPred;
use self::select_filter::Pruning;
use self::select_filter::SourceSelection;
use self::select_filter::SymConst;
use self::select_filter::TOPK_K_CAP;
use self::set_ops::disk_overlay_pk_intersects;
use self::set_ops::execute_setop;
use self::set_ops::execute_union;
use self::set_ops::execute_values;
use self::set_ops::slice_ts_intersect;
use self::set_ops::staged_pk_intersects;
use self::temporal::add_months_clamped_wall;
use self::temporal::anchored_calendar_label_wall;
use self::temporal::anchored_fixed_label_wall;
use self::temporal::append_temporal_slice;
use self::temporal::apply_temporal_plan;
use self::temporal::bucket_start_ns;
use self::temporal::calendar_aligned_label_wall;
use self::temporal::convert_temporal_assignment;
use self::temporal::convert_temporal_ns;
use self::temporal::monday_week_label_wall;
use self::temporal::months_between_walls;
use self::temporal::resolve_wall_instant;
use self::temporal::result_temporal_src;
use self::temporal::temporal_plan;
use self::temporal::wall_label_instants;
use self::temporal::wall_label_to_instant;
pub(crate) use self::temporal::wall_now_ns;
use self::temporal::weeks_step_ns;
use self::temporal::zoned_boundaries_between;
use self::temporal::zoned_steps_between;
use self::temporal::BucketSpec;
use self::temporal::TemporalConvMemo;
use self::temporal::TemporalPlan;
pub(crate) use self::txn::commit_role_catalog;
use self::txn::commit_txs_group_manual;
use self::txn::commit_txs_group_raft;
use self::txn::commit_txs_group_standalone;
use self::txn::lock_pipeline_submit_cancellable;
pub(crate) use self::txn::lock_repl_write_cancellable;
use self::txn::manual_abort_tx;
#[cfg(feature = "server")]
use self::txn::raft_abort_tx;
#[cfg(feature = "server")]
use self::txn::raft_propose_one;
use self::txn::repl_wal_ready;
use self::values::chunk_value_at;
use self::values::clone_result_slice;
use self::values::column_data_variant_matches_def;
use self::values::column_len;
pub(crate) use self::values::const_value;
use self::values::convert_slice_checked;
use self::values::empty_column_data;
pub(crate) use self::values::empty_column_for_def;
use self::values::empty_like_column_data;
use self::values::estimated_column_bytes;
pub(crate) use self::values::extend_column_data;
use self::values::filter_column_data_rows;
use self::values::float_value;
use self::values::float_value_to_i128;
use self::values::get_value_run_memo;
use self::values::literal_for_type;
pub(crate) use self::values::param_value_to_raw;
use self::values::push_slice_at;
use self::values::raw_cell_value;
use self::values::raw_scalar_to_value;
use self::values::raw_to_decimal;
use self::values::rep_key_values;
use self::values::resolve_default_scalar;
use self::values::resolve_fast_value;
use self::values::slice_columns_range;
pub(crate) use self::values::slice_value_at;
use self::values::sym_slot_key_values;
use self::values::touch_slice_at;
use self::values::value_to_decimal;
use self::values::value_to_owned_scalar;
use self::values::value_to_ts;
pub(crate) use self::values::RawScalar;
use self::values::COLLECTED_VALUE_BYTES;
use self::window::compute_financial_window_typed;
use self::window::execute_with_windows;
use self::window::sum_long_fused_window;
use self::window::sweep_window_group;
use self::window::window_plain_nonfinite;
use self::window::window_plain_risky;
use self::window::window_sliding_rows_sum;
use self::window::WindowIdentityCache;
use self::window::WindowPermCache;
use self::window::WINDOW_PLAIN_MIN_SEGMENT;
use self::window::WINDOW_RISK_RATIO;
use self::window_fast::compute_window_column_fast;
use self::window_state::arg_col;
use self::window_state::as_f64_wval;
use self::window_state::eval_warg;
use self::window_state::kern_wnum;
use self::window_state::ntile_bucket;
use self::window_state::wf_val;
use self::window_state::win_plain_column;
use self::window_state::win_set;
use self::window_state::wnum_dec;
use self::window_state::wstate_add;
use self::window_state::wstate_finalize;
use self::window_state::wstate_new;
use self::window_state::wstate_remove;
use self::window_state::wval_cmp;
use self::window_state::ArgCol;
use self::window_state::WArg;
use self::window_state::WState;
use self::window_state::WVal;
use self::window_state::WinCol;
