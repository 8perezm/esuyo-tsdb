//! Explicit transaction blocks (`BEGIN` … `COMMIT`/`ROLLBACK`).
//!
//! Design: the TRANSACTIONS design notes. Rows written inside an
//! explicit block are *staged* in memory, keyed by the pgwire
//! session id, and never touch the column store, WAL, or other
//! sessions until `COMMIT`. The commit publishes the whole buffer
//! through the atomic-COPY transaction substrate
//! ([`crate::sql::exec::CopyTxState`]: `TxBegin`/`TxChunk`/
//! `TxCommit` log records, one durable commit marker, one in-memory
//! publish) — the same machinery a COPY FROM uses, so standalone,
//! manual-replication, and Raft modes all get their existing
//! all-or-nothing, crash-recoverable semantics for free, and no new
//! log record kinds are introduced (older binaries replay a
//! transaction commit exactly like a COPY commit).
//!
//! `ROLLBACK`, a dropped connection, and a server crash before the
//! commit marker discard the buffer: nothing was ever landed, so
//! there is nothing to undo.
//!
//! A block may stage writes for several tables; COMMIT publishes
//! them all-or-nothing (one `Batch` decision record in WAL modes, a
//! journal-group decision in standalone mode — see
//! [`crate::sql::exec::commit_copy_txs`]). The owning session reads
//! its own staged rows back through an in-memory overlay appended
//! to its scans; other sessions see nothing until COMMIT.
//!
//! Statements that cannot stage (UPDATE/DELETE/DDL/…) run
//! immediately instead of being refused: any staged rows are
//! published first (preserving statement order), a WARNING says the
//! statement is not covered by the transaction, and the effect is
//! recorded so a later ROLLBACK — or a COMMIT of a failed block —
//! can list exactly which changes remain applied.
//!
//! The autocommit path never touches this module: every entry point
//! first checks the `explicit_tx_any_active` atomic, which is false
//! unless some session is inside an explicit block right now.

use std::cell::RefCell;

use std::collections::{BTreeMap, HashMap};

use std::sync::atomic::Ordering;

use std::sync::Arc;

use crate::error::{Error, Result};

use crate::partition::{DeletedState, LayoutDesc, UpdatedState};

use crate::sql::catalog::{
    Backend, MemColumn, MemSymbols, PartitionSource, SymSnapshot, TableHandle,
};

use crate::sql::exec::{commit_copy_txs, extend_column_data, CopyTxState};

use crate::sql::locks::LockMode;

use crate::sql::mem_budget;

use crate::sql::value::Value;

use crate::types::{ColumnData, ColumnDef, Date, SYMBOL_NULL};

use crate::CancelToken;

// ---------------------------------------------------------------------------
// Fault injection (#249): deferred standalone-journal unlink.
//
// Arm with `arm_txdml_unlink_deferral` to make the NEXT standalone
// commit skip its journal `remove_file` and record the path as a
// pending unlink instead. A pending unlink becomes durable only when
// `finish_txdml_unlink` runs the directory sync that follows the
// unlink in `commit_disk_tx_dml` (it then really removes the pending
// files). If the process "crashes" first (the test clears the pending
// list without finishing), the journal file is still on disk — exactly
// the resurrected directory entry a power loss can leave behind when
// the post-unlink directory sync is missing (#249). Later journal
// creations sync `.tx` for their own entry but, in this model, do not
// retroactively make an earlier deferred unlink durable: the
// regression being pinned is precisely the post-unlink sync point.
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static TXDML_UNLINK_DEFER_NEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static TXDML_DEFERRED_UNLINKS: RefCell<Vec<std::path::PathBuf>> =
        const { RefCell::new(Vec::new()) };
}

thread_local! {
    /// The calling statement's session disk DML overlay map. Installed
    /// around every statement while the session is in an explicit
    /// block; `TableHandle::disk_snapshot*` consults it after pinning
    /// the committed snapshot so reads observe the session's own
    /// staged tombstones and updated cells.
    static DISK_OVERLAY_VIEW: RefCell<Option<DiskOverlayMap>> = const { RefCell::new(None) };
}

thread_local! {
    /// The calling statement's session shadow table map, installed
    /// around every engine statement while the session is in an
    /// explicit block. `lookup_table` consults it first so the
    /// session reads and writes its private in-memory shadow only.
    static SHADOW_VIEW: RefCell<Option<ShadowMap>> = const { RefCell::new(None) };
}
mod commit;
mod core;
mod journal;
mod lifecycle;
mod overlay;
mod shadow;
mod staging;
#[cfg(test)]
mod tests;
pub(crate) use self::core::ExplicitTxState;
pub(crate) use self::core::ExplicitTxViewGuard;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::journal::arm_txdml_unlink_deferral;
#[cfg(any(test, feature = "fault-inject"))]
#[cfg(test)]
pub(crate) use self::journal::clear_txdml_deferred_unlinks;
use self::journal::finish_txdml_unlink;
#[cfg(any(test, feature = "fault-inject"))]
use self::journal::txdml_unlink_should_defer;
use self::journal::write_txdml_journal;
pub(crate) use self::overlay::disk_overlay_lookup;
use self::overlay::install_disk_overlay_map;
use self::overlay::tx_dml_validate_unique;
pub(crate) use self::overlay::DiskDeleteStage;
pub(crate) use self::overlay::DiskDeletedOverlay;
pub(crate) use self::overlay::DiskOverlayDirty;
pub(crate) use self::overlay::DiskOverlayGuard;
use self::overlay::DiskOverlayMap;
pub(crate) use self::overlay::DiskTableOverlay;
pub(crate) use self::overlay::DiskUpdateStage;
pub(crate) use self::overlay::DiskUpdatedOverlay;
pub(crate) use self::shadow::estimate_columns_bytes;
pub(crate) use self::shadow::install_shadow_map;
pub(crate) use self::shadow::merge_partitions;
pub(crate) use self::shadow::normalize_savepoint_name;
pub(crate) use self::shadow::read_own_writes_message;
pub(crate) use self::shadow::shadow_table_lookup;
use self::shadow::SavepointSnapshot;
use self::shadow::ShadowMap;
use self::shadow::ShadowMeta;
pub(crate) use self::shadow::ShadowViewGuard;
use self::shadow::StagedPartitions;
pub(crate) use self::shadow::StagedTable;
