//! Write-ahead log: segmented, CRC32C-framed, contiguous `seq` from 1.
//!
//! Frame v3 (issue #405): `[len u32 LE][crc32c u32 LE][term u64]
//! [leader u64][seq u64][kind u8][payload]` (33-byte header) where
//! `len` counts bytes after the length field (minimum 29) and the CRC
//! covers `term..payload` (everything after the CRC field). `leader`
//! is the proposing leader's node id (`0` only for manual mode, which
//! has no u64 node id), so a Raft `LogId` reconstructs exactly from
//! the frame alone. Segments live in
//! `<wal_dir>/<first_seq:020>.seg` and rotate at `segment_bytes`.
//!
//! Frame format **version 3** sets bit 6 (`0x40`) of the kind byte on
//! every frame (bit 7, the v2 flag, is also set); frames without the
//! v3 bit are refused loudly — there is no compatibility with
//! pre-v3 formats (no users yet, worker-rules v4.12). The `Batch`
//! kind carries a whole statement in one frame under one CRC
//! (crash-atomic), with sub-entries encoded as
//! `[kind u8][len u32][payload]` (raw kind bytes, no version flag).
//!
//! `--wal-sync batch` is true group commit: the first committer that
//! finds no fsync in flight starts one immediately (no coalescing
//! delay); committers arriving while it runs wait on the wake condvar
//! for the *next* group and are released when their seq is synced.
//! Appends return only once their seq is durable.
//!
//! **Durable WAL base (issue #405 step 2).** The base seq — the last
//! seq no longer retained, with the exact `(term, leader)` of its
//! frame — lives in the checksummed `BASE` header file in the wal
//! dir, never only in memory. Invariant: `first_seq - 1 == base_seq`
//! (an empty WAL has `first_seq == next_seq == base_seq + 1` and
//! `last_seq == base_seq`). Every compaction that drops segments
//! writes the new base header FIRST (term/leader read from the last
//! frame about to be deleted), then unlinks; a crash between the
//! header and the unlink is swept at open. `reset_to` uses a
//! `resetting` header as its commit point, then rewrites `live`.
//! Truncation never moves the base. A missing header with segments
//! present, a CRC mismatch, or an invariant violation refuses the
//! open loudly — the base is never guessed.

use std::collections::BTreeMap;

use std::fs::{self, File, OpenOptions};

use std::io::{Read, Seek, SeekFrom, Write};

use std::path::{Path, PathBuf};

use std::sync::{Arc, Condvar, Mutex};

use std::time::Duration;

use super::log_index::{IndexEntry, WalIndex};

use super::record::{decode_payload, encode_payload, kind_byte_of, LogRecord, RecordKind};

use crate::error::{Error, Result};
mod frame;
mod segment;
#[cfg(test)]
mod tests;
mod wal_append;
mod wal_maintain;
mod wal_open;
mod wal_read;
mod wal_types;
#[cfg(test)]
use self::frame::checked_frame_len;
pub use self::frame::crc32c;
use self::frame::decode_frame;
pub use self::frame::decode_frame_bytes;
use self::frame::encode_frame;
pub use self::frame::encode_frame_bytes;
use self::frame::raw_frame_structurally_valid;
pub(crate) use self::frame::read_base_header;
use self::frame::write_base_header;
pub(crate) use self::frame::write_live_base_header;
pub(crate) use self::frame::WalBase;
#[cfg(test)]
use self::frame::CRC_TABLE;
use self::frame::FRAME_V3_MIN_BODY;
pub use self::frame::FRAME_VERSION_V2_FLAG;
pub use self::frame::FRAME_VERSION_V3_FLAG;
#[cfg(any(test, debug_assertions))]
pub use self::segment::clear_segment_fault;
use self::segment::note_prealloc_failure;
use self::segment::parse_segment_name;
pub use self::segment::prealloc_warn_count;
#[cfg(target_os = "linux")]
use self::segment::preallocate_segment;
#[cfg(not(target_os = "linux"))]
use self::segment::preallocate_segment;
#[cfg(target_os = "linux")]
use self::segment::rollback_tail;
use self::segment::scan_segment;
pub use self::segment::scan_wal_dir_read_only;
#[cfg(any(test, debug_assertions))]
pub use self::segment::segment_fault_hits;
use self::segment::segment_name;
#[cfg(any(test, debug_assertions))]
pub use self::segment::set_segment_fault;
use self::segment::sweep_orphans;
use self::segment::SegmentInfo;
use self::wal_types::corrupt;
#[cfg(any(test, debug_assertions))]
use self::wal_types::fault;
use self::wal_types::next_standby_backoff;
use self::wal_types::standby_retry_delay;
use self::wal_types::unlink_and_sync_dir;
use self::wal_types::wal_sync_mode;
use self::wal_types::StandbyState;
pub use self::wal_types::Wal;
pub use self::wal_types::WalConfig;
use self::wal_types::WalInner;
pub use self::wal_types::WalSync;
pub(crate) use self::wal_types::WAL_BASE_FILE;
