//! Storage tiering across directories/volumes (hot/warm/cold).
//!
//! A *partition* here is one calendar day (`<root>/<YYYY.MM.DD>/...`,
//! all tables of that day together); it lives in exactly one tier at a
//! time. The hot tier is the main `--data-dir`; extra tiers are named
//! roots (`--tier warm=/data2/esuyo`) persisted in `<hot>/.tiers`, and
//! the durable per-date placement record is `<hot>/.tier-locations`.
//! A restart that references a tier root recorded in `.tiers` but
//! missing on disk is REFUSED (never silently lose data visibility).
//!
//! Moves are node-local (never written to the WAL/log — replicas keep
//! their own tier layout) and crash-safe two-phase:
//!
//! 1. journal `BEGIN` in `<hot>/.tier-move-<date>.journal` (fsynced);
//! 2. copy the whole date tree to `<dst>/.tier-staging/<name>` with
//!    per-file fsync and directory fsyncs (copy, never rename across
//!    filesystems; the rate limiter yields to INSERTs);
//! 3. rename staging to `<dst>/<date>` (same filesystem) + dir fsync;
//! 4. journal `COMMIT` (the commit point);
//! 5. atomically switch the durable location record
//!    (`.tier-locations` temp+fsync+rename+dir fsync) and the
//!    in-memory map — readers resolving before the switch read the
//!    (still complete) source, after it the (complete) target;
//! 6. once no reader pins the source location, delete the source
//!    tree; then drop the journal.
//!
//! Recovery at open rolls a `COMMIT` journal forward (target becomes
//! live, source deleted) and a `BEGIN` journal back (staging/target
//! copy removed, source stays live). Readers pin the location they
//! resolved ([`TierPin`], held inside every tier-aware
//! [`crate::Partition`]) so a move never deletes files under an
//! in-flight snapshot: pins past the wait timeout leave the source in
//! place with the journal intact for the next recovery/cleanup pass.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use std::ffi::OsString;

use std::fs::{self, File, OpenOptions};

use std::io::{Read, Seek, SeekFrom, Write};

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use std::sync::{Arc, Condvar, Mutex};

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::error::{Error, Result};

use crate::types::Date;

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    /// Thread-local like the WAL/table fault hooks: parallel tests
    /// arming the hook cannot fail each other's moves.
    static TIER_FAULT_AT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    /// Simulated free space for the calling thread's moves (u64::MAX
    /// = real statvfs). Thread-local so parallel tests simulating a
    /// full disk cannot fail each other's moves.
    static TIER_FREE_OVERRIDE: std::cell::Cell<u64> = const { std::cell::Cell::new(u64::MAX) };
}

thread_local! {
    /// Reentrant same-thread TierWriteGuard counts keyed by
    /// (registry pointer, date): a nested write on a date the thread
    /// already guards must bypass the finalization fence (otherwise the
    /// MOVE would wait forever on its own thread's `active` count).
    static HELD_WRITE_GUARDS: std::cell::RefCell<HashMap<(usize, Date), usize>> =
        std::cell::RefCell::new(HashMap::new());
    /// Reentrant same-thread TierLayoutGuard counts.
    static HELD_LAYOUTS: std::cell::RefCell<HashMap<(usize, Date), usize>> =
        std::cell::RefCell::new(HashMap::new());
}
mod copy;
mod mover;
mod persist;
mod pins;
mod registry;
mod statement;
#[cfg(test)]
mod tests;
use self::copy::copy_tree_rate_limited;
#[cfg(test)]
use self::copy::is_transient_move_entry;
use self::copy::map_move_permission_error;
use self::copy::path_contains_tab_newline;
#[cfg(test)]
use self::copy::rate_limit_delay;
use self::copy::sync_tree_incremental;
use self::persist::absolute_tier_root;
pub(crate) use self::persist::atomic_write_file;
use self::persist::canonical_or_absolute;
pub use self::persist::date_root_on_disk;
pub use self::persist::dir_bytes;
pub use self::persist::free_bytes;
use self::persist::is_injected_fault;
pub use self::persist::is_schema_stamp_date;
pub use self::persist::is_tier_state_rel;
use self::persist::is_within;
use self::persist::live_date_dirs_from;
pub use self::persist::live_date_dirs_on_disk;
pub use self::persist::live_table_partition_dirs_on_disk;
pub use self::persist::load_persisted_locations;
pub use self::persist::load_persisted_policy;
pub use self::persist::load_persisted_tiers;
use self::persist::normalize_tier_name;
use self::persist::parse_journal_file;
use self::persist::remove_dir_all_if_exists;
use self::persist::remove_file_if_exists;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::persist::set_tier_fault;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::persist::set_tier_free_space_override;
use self::persist::storage_full;
use self::persist::tier_error;
use self::persist::tier_fault_checkpoint;
use self::persist::tier_unavailable;
pub use self::persist::valid_tier_name;
use self::persist::JournalFields;
use self::persist::DISK_TIER_GEN;
pub use self::persist::HOT_TIER;
pub use self::persist::LOCATIONS_FILE;
pub use self::persist::POLICY_FILE;
pub use self::persist::STAGING_DIR;
pub use self::persist::TIERS_FILE;
pub use self::persist::TIER_FAULT_AFTER_BEGIN;
pub use self::persist::TIER_FAULT_AFTER_COMMIT;
pub use self::persist::TIER_FAULT_AFTER_COPY;
pub use self::persist::TIER_FAULT_AFTER_DST_RENAME;
pub use self::persist::TIER_FAULT_AFTER_SRC_DELETE;
pub use self::persist::TIER_FAULT_AFTER_SWITCH;
pub use self::persist::TIER_FAULT_MID_COPY;
pub use self::persist::TIER_FAULT_MID_COPY_REAL;
pub use self::persist::TIER_FAULT_PERSIST_LOCATIONS;
pub use self::pins::FlushHook;
pub use self::pins::MoveBufferHook;
use self::pins::MoveGuard;
pub use self::pins::SnapshotFenceGuard;
pub use self::pins::TierLayoutGuard;
pub use self::pins::TierPin;
pub use self::pins::TierWriteGuard;
pub use self::registry::MoveOptions;
pub use self::registry::MoveOutcome;
pub use self::registry::TierPartitionInfo;
pub use self::registry::TierRegistry;
pub use self::registry::TierStats;
pub use self::statement::date_minus_days;
pub use self::statement::date_to_days;
pub use self::statement::parse_tier_statement;
pub use self::statement::today_date;
pub use self::statement::today_date_local;
pub use self::statement::TierStatement;
