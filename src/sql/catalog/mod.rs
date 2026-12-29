//! Table catalog and storage sources for the SQL engine.
//!
//! One executor serves both backends through [`PartitionSource`], which
//! yields borrowed typed column slices per partition:
//!
//! * on-disk partitions borrow the Phase 1 lazy-mmap [`crate::Partition`]
//!   (only referenced columns are opened — column pruning), and
//! * in-memory partitions borrow owned column vectors.
//!
//! Locking discipline (the [`crate::Engine`] is `Send + Sync` and shared
//! across threads): the catalog is an `RwLock` held only long enough to
//! clone an `Arc<TableHandle>`; each table then synchronizes on its own
//! lock (a `Mutex` for on-disk writers, an `RwLock` for in-memory data),
//! so a long scan of one table never blocks work on another table.

use std::collections::{BTreeMap, HashMap, HashSet};

use std::path::Path;

use std::sync::{Arc, Condvar, Mutex, RwLock};

use crate::database::Database;

use crate::decimal::{Decimal, FixedCoeff};

use crate::error::{Error, Result};

use crate::partition::{DeletedBitmap, DeletedState, Partition, UpdatedState};

use crate::table::Table;

use crate::types::{
    checked_int, checked_long, checked_short, Batch, ColumnData, ColumnDef, ColumnSlice,
    ColumnType, Date, FLOAT_NULL, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL,
    SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
};

use super::catalog_meta::{ConstraintStore, EnforcementState, TableConstraint, TableStats};

use super::value::Value;
mod core;
mod disk;
mod engine;
mod handle_append;
mod handle_publish;
mod handle_seal;
mod mem;
mod sources;
mod symbols;
#[cfg(test)]
mod tests;
pub use self::core::TableHandle;
pub use self::core::TableKind;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::disk::arm_live_count_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::disk::arm_snapshot_pause_for;
pub(crate) use self::disk::build_disk_columns;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::disk::release_live_count_pause;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::disk::release_snapshot_pause;
#[cfg(any(test, feature = "fault-inject"))]
use self::disk::snapshot_pause_after_acquire;
#[cfg(not(any(test, feature = "fault-inject")))]
use self::disk::snapshot_pause_after_acquire;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::disk::snapshot_pause_reached;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::disk::wait_live_count_pause;
use self::disk::watermark_mix;
use self::disk::watermark_mix_bytes;
use self::disk::watermark_mix_schema;
use self::disk::DiskMoveBufferHook;
pub(crate) use self::disk::DiskSnapshot;
pub use self::disk::DiskTable;
use self::disk::PartitionCacheState;
use self::handle_publish::check_live_cut_above_published;
pub(crate) use self::handle_publish::PublishGate;
pub(crate) use self::handle_publish::TrackedGuard;
use self::mem::build_mem_columns;
use self::mem::build_mem_columns_interner;
pub(crate) use self::mem::data_to_mem_columns;
pub use self::mem::MemColumn;
pub use self::mem::MemTable;
pub(crate) use self::mem::MemUpdateChanges;
use self::sources::value_desc;
use self::sources::value_to_decimal;
pub(crate) use self::sources::Backend;
pub use self::sources::PartitionSource;
pub use self::symbols::MemSymbols;
pub use self::symbols::SymSnapshot;
pub(crate) use self::symbols::ARENA_TAG;
