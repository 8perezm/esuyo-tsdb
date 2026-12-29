//! ALTER TABLE disk build / publish, RENAME and REPAIR
//! (design §§4.3–4.8, 5.2, tasks B4/B5).
//!
//! Disk ALTER rewrites each partition into a new generation
//! ([`crate::partition`] `gen-*` dirs + `CURRENT` flip) so the
//! pre-ALTER generation stays readable until the flip. The build
//! itself runs WITHOUT `commit_lock` (INSERTs keep flowing/data
//! priority: new rows append to the live generation beyond the
//! snapshot row count `R0`): unchanged columns are hardlinked
//! (shared inode — live appends extend the tmp file for free),
//! added/copied/retyped columns are materialised for `[0, R0)`.
//! Publish (under `commit_lock`, plus `repl_write_lock` via the
//! apply layer) flushes+drops writers, delta-copies `[R0, R1)` for
//! the materialised columns, writes the `.alter-complete` marker,
//! renames tmp → generation, flips `CURRENT`, then rewrites
//! `.schema`/`.attrs` (in that order per partition, partitions in
//! ascending date order so discovery — first readable `.schema` —
//! sees the new schema as soon as any prefix has flipped).
//!
//! Idempotence (replay/recovery, §5.2) is per-partition, keyed on
//! that partition's `.schema` `#version`: already-final partitions
//! redo only `.attrs`; expected-version partitions build+publish;
//! a flipped generation carrying `.alter-complete` with a pending
//! `.schema` redoes the schema/attrs writes. The durable marker
//! for a standalone ALTER is a framed journal record in
//! `<root>/.tx/alter-<txid>` (payload = kind byte + encoded kind
//! 14/15); replicated modes use the WAL/Raft record itself.
//!
//! `.layout` hook (see the DELETE design notes): the descriptor
//! epoch bump must ride the single generation-flip path — here
//! that is the `flip_current` call site in
//! [`publish_partition`] (plus the flip writer it should become).
//! Not implemented (the delete design notes is a separate design); the hook
//! point is that one call.

use std::collections::{BTreeMap, HashMap, HashSet};

use std::fs::{self, File, OpenOptions};

use std::io::{Read, Seek, SeekFrom, Write};

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use std::sync::Arc;

use crate::attributes::{self, GroupIndex};

use crate::database::Database;

use crate::decimal::{Decimal, FixedCoeff};

use crate::error::{Error, Result};

use crate::partition::{
    flip_current, journal_append_record, next_generation_name, resolve_storage_dir,
    sync_dir_best_effort,
};

use crate::repl::record::{decode_payload, encode_payload, kind_byte_of, AlterOp, RecordKind};

use crate::sql::catalog::{Backend, MemColumn, MemSymbols, MemTable, SymSnapshot, TableHandle};

use crate::sql::exec::{empty_column_for_def, push_typed, RawScalar};

use crate::sql::expr::{eval_expr, ChunkCol, ChunkView};

use crate::sql::value::decimal_to_i64_round;

use crate::types::{
    checked_int, checked_long, checked_short, format_schema, format_schema_with_header,
    parse_schema_text, read_schema_file_full, stable_table_id, write_schema_file_with_header,
    ColumnData, ColumnDef, ColumnDefault, ColumnSlice, ColumnType, Date, ParsedSchema, FLOAT_NULL,
    INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL, SHORT_NULL, SYMBOL_NULL,
    TIMESTAMP_NULL,
};
mod apply;
mod build;
mod classify;
mod core;
mod repair;
mod rollback;
mod symbols;
mod typed;
pub(crate) use self::apply::alter_partitions_at_version;
use self::apply::alter_timing_enabled;
pub(crate) use self::apply::apply_alter_table_record;
pub(crate) use self::apply::apply_rename_table_record;
pub(crate) use self::apply::leader_prebuild_alter;
use self::apply::publish_fs;
pub(crate) use self::apply::rename_fully_undone;
use self::build::build_partition;
use self::build::publish_partition;
use self::build::rollback_partition;
use self::build::rows_in_storage;
use self::build::scan_partitions;
use self::classify::build_fill_plans;
use self::classify::build_using_plans;
use self::classify::classify;
use self::classify::clear_grouped_ids;
use self::classify::clear_sorted_ids;
use self::classify::fill_expr_statement_constant;
use self::classify::is_metadata_only;
use self::classify::partition_live_gen_names_dropped;
pub(crate) use self::classify::resolved_temporal_fill_literal;
use self::classify::set_grouped_ids;
use self::classify::set_sorted_ids;
use self::classify::using_sql_references_column;
pub(crate) use self::classify::AlterCtx;
use self::classify::ColAction;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::alter_prebuild_pause_hook;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::core::alter_prebuild_pause_hook;
#[cfg(test)]
use self::core::alter_publish_pause_after_gate;
#[cfg(not(test))]
use self::core::alter_publish_pause_after_gate;
#[cfg(any(test, feature = "fault-inject"))]
use self::core::alter_publish_pause_hook;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::core::alter_publish_pause_hook;
#[cfg(test)]
pub(crate) use self::core::alter_publish_pause_reached;
#[cfg(test)]
pub(crate) use self::core::arm_alter_publish_pause_for;
use self::core::fault_checkpoint;
pub(crate) use self::core::next_alter_txid;
#[cfg(test)]
pub(crate) use self::core::release_alter_publish_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::set_alter_fault;
pub use self::core::ALTER_FAULT_AFTER_FLIP;
pub use self::core::ALTER_FAULT_AFTER_MARKER;
pub use self::core::ALTER_FAULT_MID_BUILD;
pub use self::core::ALTER_FAULT_MID_RENAME;
pub use self::core::ALTER_FAULT_MID_SCHEMA;
pub use self::core::ALTER_FAULT_PRE_FLIP;
#[cfg(test)]
pub(crate) use self::core::ALTER_PUBLISH_PAUSE_TEST_LOCK;
use self::core::CHUNK_ROWS;
pub(crate) use self::repair::apply_repair_record;
pub(crate) use self::repair::delete_alter_journal;
pub(crate) use self::repair::heal_interrupted_alter_from_wal;
pub(crate) use self::repair::part_root_is_hot;
pub(crate) use self::repair::recover_alter_and_rename_journals;
pub(crate) use self::repair::refuse_mixed_versions_standalone;
use self::repair::rename_cluster_file;
pub(crate) use self::repair::rename_preflight_fs;
use self::repair::rename_primary_key_file;
pub(crate) use self::repair::rename_table_fs;
pub(crate) use self::repair::repair_partitions_fs;
pub(crate) use self::repair::repair_stale_partitions_fs;
pub(crate) use self::repair::write_alter_journal;
use self::rollback::alter_tmp_dir;
use self::rollback::capture_partition_rollback;
use self::rollback::carry_forward_alter_tombstones;
use self::rollback::carry_forward_alter_updated;
use self::rollback::journal_path;
use self::rollback::remove_new_generations;
use self::rollback::restore_file_bytes;
use self::rollback::restore_gidx_sidecars;
use self::rollback::rollback_all;
use self::rollback::tombstone_live_before_alter;
use self::rollback::updated_live_before_alter;
use self::rollback::validate_alter_against_updated;
use self::rollback::PartitionRollback;
use self::symbols::flush_alter_symbols_from_gen;
use self::symbols::flush_live_generation_alter_symbols;
use self::symbols::read_alter_symbols_marker;
use self::symbols::read_symbol_values;
use self::symbols::write_alter_symbols_marker;
use self::symbols::write_cluster_config;
pub(crate) use self::symbols::AlterSpec;
pub(crate) use self::symbols::Interner;
pub(crate) use self::symbols::ALTER_SYMBOLS_FILE;
use self::typed::append_text_var_pair;
use self::typed::append_var_pair;
use self::typed::column_data_to_bytes;
use self::typed::decimal_for_var_target;
use self::typed::default_row_bytes;
use self::typed::emit_scalar;
use self::typed::mem_column_from_scalars;
use self::typed::null_bytes;
use self::typed::read_typed_range;
use self::typed::require_materialisable_width;
use self::typed::scalar_at;
use self::typed::scalar_at_mem;
use self::typed::scalar_to_decimal_opt;
use self::typed::type_err;
use self::typed::var_default_record;
use self::typed::write_empty_var_pair;
use self::typed::write_filled_text_var_pair;
use self::typed::write_repeated;
use self::typed::write_var_pair;
use self::typed::Scalar;
use self::typed::TypedChunk;
