//! A table: a named schema plus, per date, one splayed partition.
//!
//! Appends go through buffered per-column file handles cached by the table;
//! [`Table::flush`] flushes and fsyncs them (and the symbol dictionary). A
//! partition is sealed by [`Table::close_partition`] or [`crate::Partition::close`],
//! after which appends to that date fail with [`crate::Error::PartitionClosed`].
//!
//! Assume a single writing handle per database root: two `Table` objects (or
//! processes) appending interleaved batches to the same partition can interleave
//! column writes and corrupt row alignment. Appends are not transactional — an
//! I/O error mid-batch can leave a partial batch on disk.

use std::collections::{HashMap, HashSet};

use std::fs::{self, File, OpenOptions};

use std::io::{BufWriter, Write};

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use std::sync::{Arc, Mutex, OnceLock};

use crate::cluster::{seal_partition_dir, SealOutcome};

use crate::error::{Error, Result};

use crate::partition::{
    recover_partition_dir, recover_partition_dir_deferred_cleanup, resolve_storage_dir, Partition,
    RecoveryReport,
};

use crate::symbol::SymbolDictionary;

use crate::types::{
    normalize_column_ids, read_schema_file, schema_file_is_empty, stable_table_id,
    write_schema_file_with_header, ColumnData, ColumnDef, ColumnType, Date, SYMBOL_NULL,
};

// Test-only column-write fault injection (see
// `set_column_write_fault`): counts down successful column writes
// on the calling thread and fails the next one, simulating a
// mid-batch `ENOSPC`. `-1` = disabled. Thread-local so parallel
// tests arming the hook cannot fail each other's writes.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static COLUMN_WRITE_FAIL_AFTER: std::cell::Cell<i64> = const { std::cell::Cell::new(-1) };
}

// One-shot flush fault (issue #381): the next
// `PartitionWriter::flush_buffers` call on this thread fails with
// an injected ENOSPC instead of writing the buffered column bytes.
// This reaches the failure mode the write hook cannot: `write_batch`
// has already succeeded (every `BufWriter` accepted its bytes and
// the writer's tracked lengths advanced) when the flush to the OS
// fails — exactly a real disk filling up at flush time. Auto-disarms
// after firing; thread-local like the write hook.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static FLUSH_BUFFERS_FAIL_NEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// Test-only one-shot fault for `Table::truncate_partition_to`:
// the next truncation on this thread fails, so the leader rollback
// path's failure branch (poison + OutcomeUnknown) is deterministically
// reachable. Auto-disarms after firing; thread-local like the
// column-write hook above.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static TRUNCATE_FAIL_NEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// Test-only sync recording: when armed on this thread, every column
// file fsynced through `sync_all` / dirty-evicted sync is appended to
// a per-thread log, so tests can prove `Table::flush` reaches evicted
// partitions. Zero-shaped in production (the recorder is compiled
// out entirely).
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static SYNC_RECORDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNCED_FILES: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

// Test-only counters proving reopen cost: full-ts-column scans vs
// O(1) tail reads in `init_sorted_state`.
#[cfg(test)]
thread_local! {
    static TS_FULL_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TS_TAIL_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
mod core;
mod hooks;
mod table_append;
mod table_seal;
mod table_truncate;
mod table_writer;
#[cfg(test)]
mod tests;
mod writer;
mod writers_state;
pub use self::core::Table;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::append_pause_checkpoint;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::append_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::append_pause_reached;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::arm_append_pause_for;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::arm_layout_pause_for;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::arm_mid_append_pause_for;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::arm_open_writer_pause_for;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::arm_sync_pause_for;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::arm_truncate_pause_for;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::column_write_fault_check;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::flush_buffers_fault_check;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::flush_buffers_fault_check;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::layout_pause_checkpoint;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::layout_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::layout_pause_reached;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::mid_append_pause_checkpoint;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::mid_append_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::mid_append_pause_reached;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::open_writer_pause_checkpoint;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::open_writer_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::open_writer_pause_reached;
pub(crate) use self::hooks::record_synced_file;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::release_append_pause;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::release_layout_pause;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::release_mid_append_pause;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::release_open_writer_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::release_sync_pause;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::release_truncate_pause;
#[cfg(test)]
#[cfg(test)]
use self::hooks::reset_ts_scan_counters;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::set_column_write_fault;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::set_flush_buffers_fault;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::set_partition_truncate_fault;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::set_sync_recording;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::sync_pause_checkpoint;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::sync_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::sync_pause_reached;
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) use self::hooks::sync_recording;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::hooks::take_synced_files;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::truncate_fault_check;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::truncate_fault_check;
#[cfg(any(test, feature = "fault-inject"))]
use self::hooks::truncate_pause_checkpoint;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::hooks::truncate_pause_checkpoint;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::hooks::truncate_pause_reached;
#[cfg(test)]
#[cfg(test)]
use self::hooks::ts_full_scans;
#[cfg(test)]
#[cfg(test)]
use self::hooks::ts_tail_reads;
#[cfg(test)]
#[cfg(test)]
pub(crate) use self::hooks::writer_guard_test_serial;
pub(crate) use self::writer::open_writer_files_total;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub use self::writer::set_writer_file_budget_override;
use self::writer::sync_dir_named;
pub(crate) use self::writer::writer_file_budget;
pub(crate) use self::writer::PartitionWriter;
use self::writer::OPEN_WRITER_FILES;
use self::writers_state::read_ts_file;
use self::writers_state::read_ts_tail;
use self::writers_state::write_column;
pub(crate) use self::writers_state::WritersState;
