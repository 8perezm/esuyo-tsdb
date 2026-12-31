//! A single daily partition of a table: `<root>/<YYYY.MM.DD>/<table>/<column>`.
//!
//! Opening a partition mmaps nothing. Each column file is memory-mapped lazily
//! on first access and cached for the lifetime of the partition (column pruning),
//! so a query touching columns A and B never opens the other column files. A
//! partition is a snapshot: rows appended after it was created (and first
//! touched) are only visible through a fresh `partition()` call.
//!
//! Call [`Partition::close`] to seal a partition: it writes a `.closed` marker
//! so later appends to that date fail with [`crate::Error::PartitionClosed`], and
//! drops any cached mappings.

use std::collections::{BTreeMap, HashMap};

use std::fs::{self, File, OpenOptions};

use std::ops::Range;

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicUsize, Ordering};

use std::sync::{Arc, Mutex, OnceLock};

use memmap2::Mmap;

use crate::attributes::{self, GroupIndex, PartedIndex};

use crate::error::{Error, Result};

use crate::types::{ColumnDef, ColumnSlice, ColumnType, Date};

// Test-only fault injection for directory fsyncs (see
// `set_sync_dir_fault`): thread-local like the column-write hook in
// `table.rs`, so parallel tests arming it cannot fail each other's
// directory syncs on other threads.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static SYNC_DIR_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STAGING_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNC_DIR_FAIL_AT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static SYNC_DIR_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// #483/#484 round 3: root-scoped dir-sync fault (see
/// `set_sync_dir_fault_for_root`): process-global but matched by
/// path prefix, so a fault armed for one engine's root reaches the
/// detached certification/background threads of that engine (which
/// a thread-local fault cannot) while parallel tests on other roots
/// stay unaffected.
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) static SYNC_DIR_FAULT_ROOTS: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static DEFERRED_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNC_LIVE_DELAY_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static SLOW_FSYNC_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static SYNC_INTERVAL_RECORDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNC_INTERVALS: std::cell::RefCell<Vec<(std::time::Instant, std::time::Instant)>> =
        const { std::cell::RefCell::new(Vec::new()) };
    static WRITER_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static POST_PRESYNC_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}
mod audit;
mod fanout;
pub(crate) use self::fanout::{fan_out, fan_out_now, FAN_OUT_AFTER, PARTITION_WIDTH};
mod integrity;
mod journal;
mod live;
mod mapping;
mod overlay;
mod partition_impl;
mod recover;
mod segment;
mod store;
#[cfg(test)]
mod tests;
pub(crate) use self::audit::accepted_table_ids_by_table;
pub(crate) use self::audit::cluster_file_issues;
pub(crate) use self::audit::column_length_issues;
use self::audit::column_sidecar_files;
pub(crate) use self::audit::metadata_issues;
pub(crate) use self::audit::partition_root_of_storage;
#[cfg(unix)]
pub(crate) use self::audit::path_birth_time;
pub(crate) use self::audit::read_cluster_config;
use self::audit::read_repl_watermark;
pub(crate) use self::audit::repl_state_issues;
pub(crate) use self::audit::segment_rows_present;
pub(crate) use self::audit::segment_window_matches;
#[cfg(unix)]
pub(crate) use self::audit::storage_dir_identity;
#[cfg(not(unix))]
pub(crate) use self::audit::storage_dir_identity;
pub(crate) use self::audit::storage_superseded;
use self::audit::strict_manifest_issue;
pub(crate) use self::audit::sym_dictionary_audit;
pub(crate) use self::audit::sym_dictionary_len;
use self::audit::ReplStateWatermark;
pub(crate) use self::audit::StorageDirIdentity;
use self::audit::WalPartitionMeta;
pub(crate) use self::integrity::body_content_crc;
pub(crate) use self::integrity::body_crc;
pub(crate) use self::integrity::certified_entries_from_report;
pub(crate) use self::integrity::checksums_staging_path;
pub(crate) use self::integrity::clear_heal_proof_partitions;
pub(crate) use self::integrity::clear_partition_checksum_verdicts;
pub(crate) use self::integrity::crc32c_fast;
pub(crate) use self::integrity::crc32c_full_and_prefix;
pub(crate) use self::integrity::crc32c_of_prefix;
pub(crate) use self::integrity::heal_proof_cached;
pub(crate) use self::integrity::is_checksums_staging_name;
pub(crate) use self::integrity::parse_checksums;
use self::integrity::partition_certified_crcs;
use self::integrity::partition_checksum_error;
pub(crate) use self::integrity::partition_checksums_cover_final_columns;
pub(crate) use self::integrity::read_heal_proof;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::integrity::set_checksums_pause_hook;
pub(crate) use self::integrity::stamp_generation_checksums;
pub(crate) use self::integrity::sweep_orphan_checksums_temps;
pub(crate) use self::integrity::verify_partition_checksums;
pub use self::integrity::verify_partition_checksums_report;
use self::integrity::wal_append_behind_issues;
#[cfg(test)]
pub(crate) use self::integrity::write_all_partition_checksums;
#[cfg(test)]
pub(crate) use self::integrity::write_all_partition_checksums_best_effort;
pub(crate) use self::integrity::write_generation_checksums_best_effort;
pub(crate) use self::integrity::write_heal_proof;
pub(crate) use self::integrity::write_partition_checksums;
pub(crate) use self::integrity::write_partition_checksums_trusted;
pub use self::integrity::ChecksumsSidecarState;
pub use self::integrity::ColumnChecksumStatus;
pub(crate) use self::integrity::Crc32cParallel4;
pub(crate) use self::integrity::Crc32cStream;
pub(crate) use self::integrity::HealProofEntry;
pub use self::integrity::PartitionChecksumReport;
pub use self::integrity::CHECKSUMS_FILE;
pub(crate) use self::integrity::CHECKSUMS_HEADER;
#[cfg(test)]
pub use self::integrity::HEAL_PROOF_FILE;
pub use self::integrity::REPAIR_INTENT_FILE;
pub(crate) use self::journal::journal_append_record;
pub(crate) use self::journal::journal_encode_begin;
pub(crate) use self::journal::journal_encode_commit;
pub(crate) use self::journal::journal_encode_delete_commit;
pub(crate) use self::journal::journal_encode_touch;
pub(crate) use self::journal::journal_encode_update_commit;
pub(crate) use self::journal::journal_first_payload;
#[cfg(test)]
pub(crate) use self::journal::journal_parse;
pub(crate) use self::journal::journal_parse_delete;
pub(crate) use self::journal::journal_parse_update;
#[cfg(test)]
#[cfg(test)]
pub(crate) use self::journal::recover_copy_journals;
pub(crate) use self::journal::recover_copy_journals_with_roots;
use self::journal::validate_delete_journal_bitmap;
use self::journal::validate_update_journal_patch;
#[cfg(test)]
pub(crate) use self::journal::CopyJournalRecord;
pub(crate) use self::journal::DeleteJournalPartition;
pub(crate) use self::journal::UpdateJournalPartition;
pub(crate) use self::live::certify_live_partition;
pub use self::live::cleanup_orphan_partition_skeletons;
pub use self::live::cleanup_tx_staging;
pub(crate) use self::live::copy_tmp_dir_name;
pub(crate) use self::live::delete_tx_staging_in_partition;
use self::live::heal_layout_from_generation_marker;
#[cfg(test)]
pub(crate) use self::live::live_partition_covered;
pub(crate) use self::live::live_partition_rows;
pub(crate) use self::live::missing_columns_have_complete_segments_proof;
pub(crate) use self::live::partition_carries_data_evidence;
pub use self::live::partition_dir_has_rows;
pub(crate) use self::live::partition_has_staging_entries;
pub(crate) use self::live::partition_has_staging_entries_excluding;
pub(crate) use self::live::prepare_live_partition_presynced;
pub(crate) use self::live::presync_live_partition;
use self::live::quarantine_suffix;
pub(crate) use self::live::rollback_new_partition_publish;
pub(crate) use self::live::rollback_segment_rename;
pub(crate) use self::live::schema_less_partition_is_provably_empty;
pub(crate) use self::live::sync_live_partition;
#[cfg(any(test, feature = "fault-inject"))]
#[allow(unused_imports)]
pub(crate) use self::live::sync_live_partition_presynced;
use self::live::transform_text_segment;
pub(crate) use self::live::tx_staging_txid;
use self::live::ColsyncWatermark;
pub(crate) use self::live::SegmentRollbackProof;
use self::live::IMPLAUSIBLE_TORN_ROWS;
use self::mapping::apply_var_effective_rows;
use self::mapping::column_desired_len;
use self::mapping::column_rows_and_partial;
use self::mapping::column_segment_len;
pub(crate) use self::mapping::cut_column_file_to_len;
#[cfg(unix)]
#[cfg(test)]
use self::mapping::end_in_place_cut;
#[cfg(not(unix))]
#[cfg(test)]
use self::mapping::end_in_place_cut;
use self::mapping::is_sorted_i64_file;
use self::mapping::mapping_key;
#[cfg(test)]
#[cfg(test)]
use self::mapping::mapping_pin_count;
#[cfg(unix)]
#[cfg(test)]
use self::mapping::mapping_pinned_beyond;
#[cfg(not(unix))]
#[cfg(test)]
use self::mapping::mapping_pinned_beyond;
use self::mapping::pin_mapping;
#[cfg(unix)]
#[cfg(test)]
use self::mapping::try_begin_in_place_cut;
#[cfg(not(unix))]
#[cfg(test)]
use self::mapping::try_begin_in_place_cut;
pub(crate) use self::mapping::var_blob_len_at;
use self::mapping::var_rows_and_partial;
#[cfg(test)]
use self::mapping::MappingKey;
use self::mapping::PinnedMmap;
use self::overlay::alter_keeps_deleted;
use self::overlay::alter_keeps_updated;
pub(crate) use self::overlay::decode_updated_patches;
pub(crate) use self::overlay::deleted_bitmap_file_name;
pub(crate) use self::overlay::deleted_bitmap_staging_name;
use self::overlay::deleted_corrupt;
pub(crate) use self::overlay::deleted_pointer_deferred;
pub(crate) use self::overlay::encode_updated_patches;
pub(crate) use self::overlay::load_deleted_state;
pub(crate) use self::overlay::load_deleted_state_cached;
pub(crate) use self::overlay::load_updated_state;
pub(crate) use self::overlay::load_updated_state_cached;
pub(crate) use self::overlay::patch_cells_from_values;
pub(crate) use self::overlay::publish_staged_deleted_bitmap;
pub(crate) use self::overlay::publish_staged_updated_patch_file;
#[cfg(test)]
pub(crate) use self::overlay::read_deleted_bitmap;
pub(crate) use self::overlay::remove_deleted_bitmap_if_unreferenced;
pub(crate) use self::overlay::remove_updated_patch_if_unreferenced;
pub(crate) use self::overlay::rename_staged_deleted_bitmap;
pub(crate) use self::overlay::rename_staged_updated_patch_file;
pub(crate) use self::overlay::stage_deleted_bitmap;
pub(crate) use self::overlay::stage_deleted_bitmap_replicated;
pub(crate) use self::overlay::stage_updated_patch_file;
pub(crate) use self::overlay::stage_updated_patch_file_replicated;
use self::overlay::updated_corrupt;
pub(crate) use self::overlay::updated_patch_file_name;
pub(crate) use self::overlay::updated_patch_staging_name;
pub use self::overlay::validate_deleted_pointer;
pub(crate) use self::overlay::validate_updated_patches_against_schema;
pub use self::overlay::validate_updated_pointer;
#[cfg(test)]
pub(crate) use self::overlay::write_deleted_bitmap;
#[cfg(test)]
pub(crate) use self::overlay::write_updated_patch_file;
pub use self::overlay::DeletedBitmap;
pub use self::overlay::DeletedPointer;
pub use self::overlay::DeletedPointerState;
pub use self::overlay::DeletedState;
#[cfg(any(test, feature = "fault-inject"))]
use self::overlay::OverlayGcPauseHook;
#[cfg(any(test, feature = "fault-inject"))]
use self::overlay::OverlayLoadPauseHook;
pub use self::overlay::UpdatedColumnPatch;
use self::overlay::UpdatedFixedCache;
pub use self::overlay::UpdatedPointer;
pub use self::overlay::UpdatedPointerState;
pub use self::overlay::UpdatedState;
use self::overlay::UpdatedVarCache;
pub use self::overlay::DELETED_POINTER_FILE;
pub use self::overlay::UPDATED_POINTER_FILE;
pub use self::partition_impl::Partition;
pub use self::recover::cleanup_partition_generations;
pub(crate) use self::recover::gc_inert_overlay_artifacts;
pub(crate) use self::recover::recover_delete_journals;
pub(crate) use self::recover::recover_deleted_pointers;
pub use self::recover::recover_partition_dir;
pub(crate) use self::recover::recover_partition_dir_deferred_cleanup;
pub(crate) use self::recover::recover_partition_dir_for_boot;
pub(crate) use self::recover::recover_partition_dir_with_sweep;
pub(crate) use self::recover::recover_update_journals;
pub(crate) use self::recover::recover_updated_pointers;
pub use self::recover::verify_data_dir;
pub use self::recover::RecoveryReport;
pub(crate) use self::segment::flip_new_partition;
pub(crate) use self::segment::live_generation_has_copy_marker;
pub(crate) use self::segment::merge_segment_into_live;
pub(crate) use self::segment::prepare_new_partition_publish;
pub(crate) use self::segment::publish_new_partition;
use self::segment::read_var_offsets;
pub(crate) use self::segment::remove_live_marked_generation;
pub(crate) use self::segment::rewrite_merged_ts_sorted;
pub(crate) use self::segment::seg_file_name;
pub(crate) use self::segment::seg_start_file_name;
pub use self::segment::truncate_partition_tail;
#[cfg(test)]
pub(crate) use self::segment::truncate_partition_tail_for_commit_record;
#[cfg(test)]
pub(crate) use self::segment::truncate_partition_tail_for_txid;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::store::arm_sync_dir_fault_on_call;
#[cfg(test)]
#[cfg(test)]
pub(crate) use self::store::clear_decoded_cache_for_tests;
pub(crate) use self::store::clear_entry_unproven;
use self::store::colsync_registry;
use self::store::column_file_snapshot;
pub(crate) use self::store::compression_col_ids;
pub(crate) use self::store::compression_manifest_order;
pub(crate) use self::store::compression_width;
pub(crate) use self::store::create_dir_all_synced;
pub(crate) use self::store::current_layout_desc;
use self::store::decoded_cache_get;
use self::store::decoded_cache_put;
pub(crate) use self::store::derive_layout_desc;
pub(crate) use self::store::dictionary_strings;
pub(crate) use self::store::dictionary_strings_tiered;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::store::disarm_sync_dir_faults;
pub(crate) use self::store::entry_unproven;
pub(crate) use self::store::flip_current;
pub(crate) use self::store::flip_current_no_certify;
pub use self::store::generation_name;
pub use self::store::is_generation_name;
pub(crate) use self::store::is_manifest_staging_name;
pub(crate) use self::store::is_truncate_cow_name;
use self::store::jw_i64;
use self::store::jw_str;
use self::store::jw_u32;
use self::store::jw_u64;
pub(crate) use self::store::live_generation_name;
use self::store::manifest_staging_pid;
pub(crate) use self::store::mark_entry_unproven;
pub(crate) use self::store::next_generation_name;
use self::store::parse_hex_u32;
use self::store::parse_u64_field;
use self::store::pid_alive;
pub(crate) use self::store::prove_entry_unit;
pub(crate) use self::store::remove_current;
use self::store::rename_replace;
pub use self::store::resolve_storage_dir;
#[cfg(any(test, feature = "fault-inject"))]
use self::store::run_overlay_gc_pause_hook;
#[cfg(any(test, feature = "fault-inject"))]
use self::store::run_overlay_load_pause_hook;
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) use self::store::run_post_presync_hook;
pub(crate) use self::store::set_decoded_cache_limit;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::set_deferred_sync_fault;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::store::set_overlay_gc_pause_hook;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::store::set_overlay_load_pause_hook;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::set_post_presync_hook;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::set_staging_sync_fault;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::set_sync_dir_fault;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::set_sync_dir_fault_for_root;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::set_sync_live_delay_ms;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::set_writer_sync_fault;
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) use self::store::slow_fsync_hook;
use self::store::staging_sync_all;
pub(crate) use self::store::sync_dir;
pub(crate) use self::store::sync_dir_best_effort;
pub(crate) use self::store::sync_files_parallel;
#[cfg(any(test, feature = "fault-inject"))]
use self::store::sync_live_delay_hook;
pub(crate) use self::store::sync_tree_dirs;
pub(crate) use self::store::write_closed_marker;
pub(crate) use self::store::writer_guard_entry;
use self::store::writer_guard_key;
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) use self::store::writer_sync_fault_hook;
pub(crate) use self::store::CompressionPlan;
pub(crate) use self::store::CompressionState;
use self::store::HealProofCache;
pub use self::store::LayoutDesc;
pub(crate) use self::store::WriterGuardEntry;
pub use self::store::CURRENT_FILE;
pub use self::store::LAYOUT_FILE;
pub use self::store::LEGACY_GEN_NAME;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::store::{
    max_concurrent_sync_intervals, record_sync_intervals, set_slow_fsync_ms,
    set_sync_interval_recording, take_sync_intervals,
};
