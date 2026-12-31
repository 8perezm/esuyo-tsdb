//! esuyo-tsdb — Phase 1 storage engine for a Rust time-series database.
//!
//! Columnar storage: one directory per date, one splayed table per partition,
//! one flat fixed-width little-endian file per column (no header; row count is
//! file length / width), memory-mapped lazily per column so queries only open
//! the files they touch. Symbols are `u32` indexes into a shared append-only
//! dictionary file. Nulls use q-style sentinels (see [`types`]).
//!
//! ```text
//! <root>/sym                          shared symbol dictionary (length-prefixed entries, disk format v5)
//! <root>/<YYYY.MM.DD>/<table>/.schema schema: one `name:type` per line
//! <root>/<YYYY.MM.DD>/<table>/<col>   flat fixed-width little-endian column file
//! ```
//!
//! # Example
//!
//! ```
//! use esuyo_tsdb::{
//!     Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Error,
//! };
//!
//! # fn main() -> Result<(), Error> {
//! let root = std::env::temp_dir().join(format!("esuyo-tsdb-doctest-{}", std::process::id()));
//! let _ = std::fs::remove_dir_all(&root);
//! {
//!     let mut db = Database::open(&root)?;
//!     let mut trades = db.create_table("trades", vec![
//!         ColumnDef::new("ts", ColumnType::Timestamp)?,
//!         ColumnDef::new("sym", ColumnType::Symbol)?,
//!         ColumnDef::new("px", ColumnType::Float)?,
//!     ])?;
//!     let date = Date::new(2026, 12, 11)?;
//!     trades.append(date, Batch::new(vec![
//!         ColumnData::Timestamp(vec![1_700_000_000_000_000_000, 1_700_000_001_000_000_000]),
//!         ColumnData::SymbolStr(vec![Some("AAPL".to_string()), Some("MSFT".to_string())]),
//!         ColumnData::Float(vec![191.5, 402.25]),
//!     ]))?;
//!     trades.flush()?;
//!     let partition = trades.partition(date)?;
//!     assert_eq!(partition.row_count()?, 2);
//!     assert_eq!(partition.float_column("px")?, &[191.5, 402.25]);
//!     assert_eq!(db.symbol(partition.symbol_column("sym")?[1]), Some("MSFT".to_string()));
//! }
//! let _ = std::fs::remove_dir_all(&root);
//! Ok(())
//! # }
//! ```
//! # Durability contract (library mode)
//!
//! Two library surfaces, two explicit contracts:
//!
//! * **Direct table API:** used as a library with no WAL attached,
//!   [`Table::append`] by itself does **not** fsync the column
//!   files: an acknowledged append can still be lost (or torn,
//!   reconciling by length on reopen) on power loss. Call
//!   [`Table::sync`] (an alias for [`Table::flush`]) after appends
//!   whose survival matters — it fsyncs the symbol dictionary and
//!   every column file.
//! * **SQL engine:** [`Engine::open`] on disk with no replication
//!   attached defaults to `sync_on_commit: true`: every autocommit
//!   write statement (and explicit `COMMIT`) fsyncs before it
//!   returns, so an acknowledged write survives power loss. Set
//!   `EngineOptions::sync_on_commit` to `false` to batch writes
//!   and call [`Engine::sync`] at your own durability points
//!   instead. In server mode a WAL is attached instead: acks ride
//!   the WAL fsync and replay reconstructs the column files, so
//!   per-statement column syncs are not added there.
//!
//! Bit rot in checkpointed (closed) partitions is detected via
//! per-partition `.checksums` sidecars (F3): scans refuse with a
//! corruption error instead of serving wrong bytes, and
//! `VERIFY TABLE` / `admin verify-data` report it precisely.
pub mod alloc_tune;
mod attributes;
pub mod auth_throttle;
pub mod bg_compress;
mod bg_latch;
pub mod bg_seal;
pub mod bg_vacuum;
pub mod cluster;
pub mod compress;
pub mod compression;
mod database;
pub(crate) mod decimal;
pub mod delete_sched;
mod error;
#[cfg(feature = "server")]
pub mod gateway;
pub mod logging;
pub mod manifest;
pub(crate) mod manifest_recovery;
pub(crate) mod manifest_writer;
pub mod ops;
mod partition;
#[cfg(feature = "server")]
pub mod pg;
pub mod repl;
#[cfg(feature = "server")]
pub(crate) mod rng;
pub mod rt_watchdog;
pub(crate) mod schema_alter;
pub mod sql;
mod symbol;
mod table;
pub mod tiering;
mod types;
pub mod uuid;
pub mod vacuum;
#[cfg(any(test, feature = "fault-inject"))]
pub use vacuum::set_vacuum_fault;

pub use attributes::{binary_search_range, check_sorted, is_sorted, GroupIndex};
#[cfg(any(test, feature = "fault-inject"))]
pub use database::{arm_dir_lock_unsupported_for, disarm_dir_lock_unsupported_for};
pub use database::{Database, RootLockGuard};
pub use decimal::Decimal;
#[cfg(any(test, feature = "fault-inject"))]
pub use delete_sched::advance_delete_sched_clock_ms;
pub use error::{Error, Result};
pub use manifest::{
    ManifestColumn, ManifestColumnKind, ManifestOverlay, ManifestState, PartitionManifest,
    PartitionRemoval, TableDurableRecord, PARTITION_MANIFEST_FILE,
};
#[cfg(any(test, feature = "fault-inject"))]
pub use ops::set_backup_sync_fault;
pub use ops::{MetricsRegistry, MetricsSnapshot, StatementKind};
pub use partition::Partition;
#[cfg(any(test, feature = "fault-inject"))]
pub use partition::{
    max_concurrent_sync_intervals, record_sync_intervals, set_deferred_sync_fault,
    set_post_presync_hook, set_slow_fsync_ms, set_staging_sync_fault, set_sync_dir_fault,
    set_sync_dir_fault_for_root, set_sync_interval_recording, set_sync_live_delay_ms,
    set_writer_sync_fault, take_sync_intervals,
};
pub use partition::{
    verify_data_dir, verify_partition_checksums_report, ChecksumsSidecarState,
    ColumnChecksumStatus, PartitionChecksumReport, CHECKSUMS_FILE,
};
#[cfg(any(test, feature = "fault-inject"))]
pub use repl::apply::{
    checkpoint_sync_delay_reached, set_checkpoint_sync_delay_ms, set_epoch_marker_fault,
};
pub use repl::{
    AckMode, DeletePartitionCommit, LogRecord, RaftStatusInfo, RecordKind, ReplConfig, ReplMode,
    ReplState, Role, UpdateColumnPatch, UpdatePartitionCommit, Wal, WalConfig, WalSync,
    DEFAULT_WAL_RETAIN_BYTES,
};
#[cfg(any(test, feature = "fault-inject"))]
pub use schema_alter::set_alter_fault;
/// ALTER fault checkpoints (see [`set_alter_fault`]).
#[cfg(any(test, feature = "fault-inject"))]
pub use schema_alter::{
    ALTER_FAULT_AFTER_FLIP, ALTER_FAULT_AFTER_MARKER, ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_MID_RENAME, ALTER_FAULT_MID_SCHEMA, ALTER_FAULT_PRE_FLIP,
};
#[cfg(any(test, feature = "fault-inject"))]
pub use sql::{
    arm_delete_pause_after_journal_for, arm_delete_pause_for, arm_delete_using_pause_after,
    arm_insert_many_pause, arm_on_conflict_pause_after, arm_query_pause_for_token,
    arm_query_pause_next, arm_query_pause_next_for_engine, arm_query_pause_next_wait_for_seq,
    arm_snapshot_pause_for, arm_truncate_pause_after, arm_update_from_pause_after,
    arm_update_pause_after_journal_for, arm_update_pause_for, bars_fastpath_hits,
    batch_fault_checkpoint_disarm, delete_fault_checkpoint_disarm,
    delete_pause_after_journal_reached, delete_pause_reached, delete_using_pause_reached,
    insert_many_pause_reached, matview_auto_refresh_failure_count, on_conflict_pause_reached,
    query_pause_reached, release_delete_pause, release_delete_pause_after_journal,
    release_delete_using_pause, release_insert_many_pause, release_on_conflict_pause,
    release_query_pause, release_snapshot_pause, release_truncate_pause, release_update_from_pause,
    release_update_pause, release_update_pause_after_journal, reset_bars_fastpath_hits,
    set_bars_fastpath_enabled, set_batch_fault, set_delete_fault, set_tx_fault, set_update_fault,
    snapshot_pause_reached, truncate_pause_reached, update_fault_checkpoint_disarm,
    update_from_pause_reached, update_pause_after_journal_reached, update_pause_reached,
};
pub use sql::{
    CancelToken, Engine, EngineOptions, ExecStats, QueryResult, ResultColumn, ResultSet, SqlType,
    SymSnapshot, TxOutcome, Value, BATCH_FAULT_AFTER_LOG, BATCH_FAULT_BEFORE_LOG,
    DELETE_FAULT_AFTER_FLIPS, DELETE_FAULT_AFTER_JOURNAL, DELETE_FAULT_AFTER_LOG,
    DELETE_FAULT_AFTER_PUBLISH, DELETE_FAULT_AFTER_STAGING, DELETE_FAULT_BEFORE_APPLY_PUBLISH,
    DELETE_FAULT_BEFORE_JOURNAL_FSYNC, DELETE_FAULT_BEFORE_LOG, DELETE_FAULT_BETWEEN_FLIPS,
    TX_FAULT_AFTER_CHUNK_LAND, TX_FAULT_AFTER_COMMIT_VERIFY, TX_FAULT_AFTER_PUBLISH_MOVES,
    TX_FAULT_MID_MERGE_COLUMN, TX_FAULT_MID_PUBLISH, TX_FAULT_MID_SEGMENT_RENAME,
    UPDATE_FAULT_AFTER_FLIPS, UPDATE_FAULT_AFTER_JOURNAL, UPDATE_FAULT_AFTER_LOG,
    UPDATE_FAULT_AFTER_PUBLISH, UPDATE_FAULT_AFTER_STAGING, UPDATE_FAULT_BEFORE_APPLY_PUBLISH,
    UPDATE_FAULT_BEFORE_JOURNAL_FSYNC, UPDATE_FAULT_BEFORE_LOG, UPDATE_FAULT_BETWEEN_FLIPS,
};
#[cfg(any(test, feature = "fault-inject"))]
pub use symbol::set_symbol_flush_fault;
pub use symbol::{SharedSymbols, SymbolDictionary};
pub use table::Table;
#[cfg(any(test, feature = "fault-inject"))]
pub use table::{
    append_pause_reached, arm_append_pause_for, arm_sync_pause_for, release_append_pause,
    release_sync_pause, set_column_write_fault, set_flush_buffers_fault,
    set_partition_truncate_fault, set_sync_recording, sync_pause_reached, take_synced_files,
};
#[cfg(any(test, feature = "fault-inject"))]
pub use tiering::{
    set_tier_fault, set_tier_free_space_override, TIER_FAULT_AFTER_BEGIN, TIER_FAULT_AFTER_COMMIT,
    TIER_FAULT_AFTER_COPY, TIER_FAULT_AFTER_DST_RENAME, TIER_FAULT_AFTER_SRC_DELETE,
    TIER_FAULT_AFTER_SWITCH, TIER_FAULT_MID_COPY, TIER_FAULT_MID_COPY_REAL,
    TIER_FAULT_PERSIST_LOCATIONS,
};
pub use tiering::{
    MoveOptions, MoveOutcome, TierPartitionInfo, TierPin, TierRegistry, TierStatement, TierStats,
    HOT_TIER,
};
pub use types::{
    column_file_name, disk_format_marker_line, format_schema, format_schema_with_header,
    parse_schema_file_text, parse_schema_text, Batch, ColumnData, ColumnDef, ColumnDefault,
    ColumnSlice, ColumnType, Date, FileStem, ParsedSchema, Schema, DISK_FORMAT_MARKER_PREFIX,
    DISK_FORMAT_VERSION, FLOAT_NULL, INT_NULL, LONG_NULL, REAL_NULL, REAL_NULL_BITS, SHORT_NULL,
    SYMBOL_NULL, TEXT_DICT_THRESHOLD, TIMESTAMP_NULL,
};
pub use uuid::{Uuid, UUID_NULL};

/// Semantic version of this build (`X.Y.Z`, issues #196/#637):
/// computed by `build.rs` from the latest plain `X.Y.Z` git tag —
/// exactly that tag on the tag, `X.Y.Z-dev.<ahead>+<short sha>`
/// past it, `-dirty` for a dirty tracked tree — falling back to the
/// `Cargo.toml` version when no git metadata is usable. This is the
/// one source of truth for the
/// binaries' `--version`, their startup log line and the admin
/// `status` output. It is deliberately NOT the PostgreSQL-compatible
/// `server_version` / `server_version_num` protocol parameters,
/// which clients parse and which stay fixed.
pub const VERSION: &str = env!("ESUYO_VERSION");

/// Current soft `RLIMIT_NOFILE` (unix), or a conservative fallback
/// off unix. `u64::MAX` means unlimited. The writer-file budget in
/// `table.rs` is derived from this value (after
/// [`raise_open_files_limit`] has run at server startup).
pub(crate) fn soft_open_files_limit() -> u64 {
    #[cfg(unix)]
    unsafe {
        let mut rl: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) == 0 {
            return rl.rlim_cur;
        }
        1024
    }
    #[cfg(not(unix))]
    {
        1024
    }
}

/// Best-effort startup limits hardening (unix): raise the soft
/// `RLIMIT_NOFILE` to the hard limit so a low shell default (commonly
/// 1024) does not cap long-lived servers far below what the host
/// allows. This is an *addition* to the engine's own bounded writer
/// cache, never a substitute: the bound keeps descriptor use flat
/// regardless of partition count (and is itself sized from the raised
/// limit — see `table::writer_file_budget`); this simply avoids
/// inheriting an artificially low ceiling for sockets, tables, and
/// other files. No-op on non-unix targets and when the hard limit is
/// unlimited/already reached.
pub fn raise_open_files_limit() {
    #[cfg(unix)]
    unsafe {
        let mut rl: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) == 0
            && rl.rlim_max != libc::RLIM_INFINITY
            && rl.rlim_cur < rl.rlim_max
        {
            rl.rlim_cur = rl.rlim_max;
            let _ = libc::setrlimit(libc::RLIMIT_NOFILE, &rl);
        }
    }
}

/// Lock a mutex, recovering the guard if a previous holder panicked.
pub(crate) fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// INSERT-path fsync counter: counts
/// successful fsync operations at the INSERT-path sync sites (symbol
/// dictionary flush, partition-writer column `sync_all`, WAL flusher
/// and `Wal::sync`) so tests can prove a change adds no fsync to the
/// INSERT path. Only counted under `feature = "fault-inject"` (or unit
/// tests); a no-op otherwise.
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_FSYNC_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Record one INSERT-path fsync (see [`insert_fsync_count`]).
pub(crate) fn note_insert_fsync() {
    #[cfg(any(test, feature = "fault-inject"))]
    INSERT_FSYNC_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

/// Number of INSERT-path fsyncs recorded (0 unless built with
/// `feature = "fault-inject"`; see [`note_insert_fsync`]).
#[doc(hidden)]
pub fn insert_fsync_count() -> u64 {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        INSERT_FSYNC_COUNT.load(std::sync::atomic::Ordering::SeqCst)
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    {
        0
    }
}

/// `Table::flush` call counter (#382 round 14): proves how often
/// the per-statement durability paths reach a table flush (e.g.
/// standalone autocommit writes via `Engine::sync`).
#[cfg(any(test, feature = "fault-inject"))]
static FLUSH_CALL_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Record one `Table::flush` entry (see [`flush_call_count`]).
pub(crate) fn note_flush_call() {
    #[cfg(any(test, feature = "fault-inject"))]
    FLUSH_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

/// Number of `Table::flush` calls recorded (0 unless built with
/// `feature = "fault-inject"`; see [`note_flush_call`]).
#[doc(hidden)]
pub fn flush_call_count() -> u64 {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        FLUSH_CALL_COUNT.load(std::sync::atomic::Ordering::SeqCst)
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    {
        0
    }
}

/// Writer files cloned by `PartitionWriter::sync_file_clones`
/// (#382 round 14): counts fd clones made for parallel flush syncs,
/// so a probe can prove the fast path clones nothing.
#[cfg(any(test, feature = "fault-inject"))]
static WRITER_FILES_CLONED_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Record `n` writer files cloned for a fanned flush sync.
pub(crate) fn note_writer_files_cloned(n: u64) {
    #[cfg(any(test, feature = "fault-inject"))]
    WRITER_FILES_CLONED_COUNT.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
}

/// Number of writer files cloned for fanned flush syncs (0 unless
/// built with `feature = "fault-inject"`).
#[doc(hidden)]
pub fn writer_files_cloned_count() -> u64 {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        WRITER_FILES_CLONED_COUNT.load(std::sync::atomic::Ordering::SeqCst)
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    {
        0
    }
}

// Checkpoint-path fsync counter (#495): counts successful file
// syncs at the checkpoint chokepoints (the scoped checkpoint sync
// loops and the manifest-certification syncs) on the *calling
// thread*, while the watch is enabled via
// `set_checkpoint_fsync_watch`. Thread-local by design: a boot /
// replay / checkpoint measurement runs on one thread, and parallel
// test threads must not pollute each other's counts. The parallel
// sync helper reports its count to its caller, which records it on
// the caller's thread.
thread_local! {
    static CHECKPOINT_FSYNC_WATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // Per-site counts: 0 = scoped checkpoint sync, 1 = whole-tree
    // sync_filesystem, 2 = manifest-certification sync_file.
    static CHECKPOINT_FSYNC_COUNT: std::cell::Cell<[u64; 3]> = const { std::cell::Cell::new([0; 3]) };
}

/// Record `n` checkpoint-path fsyncs at `site` on this thread
/// (no-op unless the watch is enabled). See
/// [`set_checkpoint_fsync_watch`].
pub(crate) fn note_checkpoint_fsync_at(n: u64, site: usize) {
    if CHECKPOINT_FSYNC_WATCH.with(|w| w.get()) {
        CHECKPOINT_FSYNC_COUNT.with(|c| {
            let mut v = c.get();
            v[site.min(2)] += n;
            c.set(v);
        });
    }
}

/// Record `n` checkpoint-path fsyncs on this thread (site 0).
pub(crate) fn note_checkpoint_fsync(n: u64) {
    note_checkpoint_fsync_at(n, 0);
}

/// Enable (and reset) or disable this thread's checkpoint-path
/// fsync watch. See [`checkpoint_fsync_count`].
#[doc(hidden)]
pub fn set_checkpoint_fsync_watch(on: bool) {
    CHECKPOINT_FSYNC_WATCH.with(|w| w.set(on));
    if on {
        CHECKPOINT_FSYNC_COUNT.with(|c| c.set([0; 3]));
    }
}

/// Checkpoint-path fsyncs recorded on this thread since the watch
/// was enabled. See [`set_checkpoint_fsync_watch`].
#[doc(hidden)]
pub fn checkpoint_fsync_count() -> u64 {
    CHECKPOINT_FSYNC_COUNT.with(|c| c.get().iter().sum())
}

/// Per-site checkpoint-path fsync counts on this thread:
/// `[scoped, sync_filesystem, certify_sync_file]`.
#[doc(hidden)]
pub fn checkpoint_fsync_counts() -> [u64; 3] {
    CHECKPOINT_FSYNC_COUNT.with(|c| c.get())
}
