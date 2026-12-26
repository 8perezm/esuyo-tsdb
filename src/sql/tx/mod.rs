//! Atomic-COPY transaction substrate (design §§2–3, 5; task A2).
//!
//! A [`StagingTx`] lands row bytes *invisibly* per placement
//! ([`TxPlacement::InPlace`] beyond the visible watermark,
//! [`TxPlacement::NewPartition`] in a `.copy-tmp-<txid>` staging
//! generation, [`TxPlacement::Segment`] in `.seg-<txid>--*` files,
//! or a staging map for in-memory tables), and exactly one durable
//! commit marker (`TX_COMMIT` in WAL/Raft modes, the standalone
//! journal `COMMIT` record) decides publish-vs-discard at apply:
//! publish per §3.2, or truncate/delete everything and record the
//! client outcome. Apply is positional and redo-safe (§5.2):
//! duplicate chunks skip, gaps fail-stop with `LogGap`, commit redo
//! re-derives state from physical lengths / flips / the segment
//! start meta file.
//!
//! The replicated dispatch (`apply_tx_*`) is driven from
//! `repl::apply` under the engine repl write lock; the standalone
//! COPY frontend (task A3) drives the `*_local` entry points after
//! fsyncing its journal records.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use std::fs::{File, OpenOptions};

use std::io::Write;

use std::path::{Path, PathBuf};

#[cfg(any(test, feature = "fault-inject"))]
use std::sync::atomic::{AtomicU32, Ordering};

use std::sync::Arc;

use crate::error::{Error, Result};

use crate::partition;

use crate::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};

use crate::sql::catalog::TableHandle;

use crate::types::{ColumnData, ColumnType, Date};
mod chunk;
mod commit;
mod core;
mod deferred;
mod delete;
mod discard;
mod journal;
mod recover;
#[cfg(test)]
mod tests;
pub(crate) use self::core::commit_timing_enabled;
#[cfg(any(test, feature = "fault-inject"))]
pub use self::core::set_tx_fault;
use self::core::tx_fault_checkpoint;
use self::core::ChunkPlan;
use self::core::PendingSeal;
pub(crate) use self::core::PublishTarget;
pub(crate) use self::core::StagingTx;
pub use self::core::TxOutcome;
pub(crate) use self::core::TxOutcomes;
pub(crate) use self::core::TxPartitionState;
pub(crate) use self::core::TxRegistry;
use self::core::TxTouchedPart;
use self::core::WalScanOpenTx;
pub use self::core::CURRENT_SCHEMA_VERSION;
pub use self::core::TX_FAULT_AFTER_CHUNK_LAND;
pub use self::core::TX_FAULT_AFTER_COMMIT_VERIFY;
pub use self::core::TX_FAULT_AFTER_PUBLISH_MOVES;
pub use self::core::TX_FAULT_MID_MERGE_COLUMN;
pub use self::core::TX_FAULT_MID_PUBLISH;
pub use self::core::TX_FAULT_MID_SEGMENT_RENAME;
pub(crate) use self::delete::DeleteRegistry;
pub(crate) use self::delete::DeleteStaging;
pub(crate) use self::delete::DeleteStagingPart;
#[cfg(test)]
pub(crate) use self::journal::copy_journal_path;
pub(crate) use self::journal::remove_tx_group_files;
#[cfg(test)]
pub(crate) use self::journal::tx_group_decided_path;
#[cfg(test)]
pub(crate) use self::journal::tx_group_intent_path;
pub(crate) use self::journal::write_tx_group;
pub use self::journal::CopyJournal;
