use super::*;

/// Bits valid in a partial final 64-row block.
#[inline]
pub(super) fn deleted_block_mask(block_len: usize) -> u64 {
    if block_len >= 64 {
        u64::MAX
    } else {
        (1u64 << block_len) - 1
    }
}

/// Predicate hits for one DELETE chunk as raw bitmap bytes (row
/// `i` of the chunk = byte `i / 8`, bit `1 << (i % 8)`), built a
/// 64-row word at a time: per-row work is one predicate test plus
/// a register bit-or, and the word is stored once per 64 rows —
/// the scan-side half of the section 19 budget (the SELECT kernel
/// shape, plus bit-setting). `mask` here never carries tombstones
/// (the DELETE chunk view has `deleted: None`), so `Deleted`/
/// `PredDeleted` cannot occur; they map to zero bytes defensively.
pub(super) fn delete_chunk_pred_bytes(mask: &MaskPred<'_>, len: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; len.div_ceil(8)];
    match mask {
        MaskPred::All => {
            bytes.fill(0xFF);
            let rem = len % 8;
            if rem != 0 {
                if let Some(last) = bytes.last_mut() {
                    *last = (1u8 << rem) - 1;
                }
            }
        }
        MaskPred::Tri(m) => {
            // Byte-at-a-time packing (8 independent compares per
            // store; rows past the slice or past `len` are 0).
            let mut it = m.iter().take(len);
            for out in bytes.iter_mut() {
                let mut byte = 0u8;
                for j in 0..8 {
                    if it.next().copied().unwrap_or(0) == 1 {
                        byte |= 1 << j;
                    }
                }
                *out = byte;
            }
        }
        MaskPred::Pred(pred) => {
            // Variant-hoisted scan (section 19): dispatch on the
            // predicate shape once, then stream the column slice
            // through the comparison without per-row `.get()` bounds
            // checks or op re-dispatch. Semantics identical to
            // `FusedPred::test`: NULL/NaN/out-of-slice rows are 0.
            fn pack<I: Iterator<Item = bool>>(bytes: &mut [u8], mut it: I) {
                // Byte-at-a-time: 8 independent predicate results
                // pack into one store (no serial 64-bit accumulator
                // chain); the fixed trip count also lets LLVM turn
                // the compare run into a movemask sequence. `bytes`
                // covers `ceil(len / 8)` rows and the iterator
                // yields `take(len)` items, so trailing bits past
                // the slice stay 0.
                for out in bytes.iter_mut() {
                    let mut byte = 0u8;
                    for j in 0..8 {
                        if it.next().unwrap_or(false) {
                            byte |= 1 << j;
                        }
                    }
                    *out = byte;
                }
            }
            match pred {
                FusedPred::CmpF64(s, c, op) => {
                    let (c, op) = (*c, *op);
                    pack(
                        &mut bytes,
                        s.iter().take(len).map(move |&v| {
                            // PostgreSQL float ordering, branch-free
                            // form, mirroring `FusedPred::test`.
                            !rel_float_is_null(v)
                                && c.is_some_and(|c| {
                                    super::super::expr::cmp_f64_const_hit(v, c, op)
                                })
                        }),
                    );
                }
                FusedPred::CmpI64(s, c, op) => {
                    let (c, op) = (*c, *op);
                    pack(
                        &mut bytes,
                        s.iter().take(len).map(move |&v| {
                            v != LONG_NULL
                                && c.is_some_and(|c| match op {
                                    BinaryOp::Eq => v == c,
                                    BinaryOp::NotEq => v != c,
                                    BinaryOp::Lt => v < c,
                                    BinaryOp::LtEq => v <= c,
                                    BinaryOp::Gt => v > c,
                                    BinaryOp::GtEq => v >= c,
                                    _ => false,
                                })
                        }),
                    );
                }
                // Narrow/numeric variants added by the typed-kernel
                // integration must pack the same keep set as
                // `FusedPred::test` (NULL sentinels never keep, values
                // widened to i64 for the narrow tiers). Missing these
                // arms made the DELETE scan fail to compile after the
                // merge; they also keep `DELETE … WHERE s < …` on the
                // fused word-at-a-time path instead of silently
                // dropping every match.
                FusedPred::CmpI16(s, c, op) => {
                    let (c, op) = (*c, *op);
                    pack(
                        &mut bytes,
                        s.iter().take(len).map(move |&v| {
                            v != SHORT_NULL
                                && c.is_some_and(|c| {
                                    let (v, c) = (i64::from(v), i64::from(c));
                                    match op {
                                        BinaryOp::Eq => v == c,
                                        BinaryOp::NotEq => v != c,
                                        BinaryOp::Lt => v < c,
                                        BinaryOp::LtEq => v <= c,
                                        BinaryOp::Gt => v > c,
                                        BinaryOp::GtEq => v >= c,
                                        _ => false,
                                    }
                                })
                        }),
                    );
                }
                FusedPred::CmpI32(s, c, op) => {
                    let (c, op) = (*c, *op);
                    pack(
                        &mut bytes,
                        s.iter().take(len).map(move |&v| {
                            v != INT_NULL
                                && c.is_some_and(|c| {
                                    let (v, c) = (i64::from(v), i64::from(c));
                                    match op {
                                        BinaryOp::Eq => v == c,
                                        BinaryOp::NotEq => v != c,
                                        BinaryOp::Lt => v < c,
                                        BinaryOp::LtEq => v <= c,
                                        BinaryOp::Gt => v > c,
                                        BinaryOp::GtEq => v >= c,
                                        _ => false,
                                    }
                                })
                        }),
                    );
                }
                FusedPred::CmpNum8(s, c, op) => {
                    let (c, op) = (*c, *op);
                    pack(
                        &mut bytes,
                        s.iter().take(len).map(move |&v| {
                            v != NUMERIC8_NULL
                                && c.is_some_and(|c| match op {
                                    BinaryOp::Eq => v == c,
                                    BinaryOp::NotEq => v != c,
                                    BinaryOp::Lt => v < c,
                                    BinaryOp::LtEq => v <= c,
                                    BinaryOp::Gt => v > c,
                                    BinaryOp::GtEq => v >= c,
                                    _ => false,
                                })
                        }),
                    );
                }
                FusedPred::CmpBool(s, c, op) => {
                    let (c, op) = (*c, *op);
                    pack(
                        &mut bytes,
                        s.iter().take(len).map(move |&raw| {
                            let Some(v) = crate::types::bool_from_stored(raw) else {
                                return false;
                            };
                            c.is_some_and(|c| match op {
                                BinaryOp::Eq => v == c,
                                BinaryOp::NotEq => v != c,
                                BinaryOp::Lt => !v && c,
                                BinaryOp::LtEq => v <= c,
                                BinaryOp::Gt => v && !c,
                                BinaryOp::GtEq => v >= c,
                                _ => false,
                            })
                        }),
                    );
                }
                FusedPred::SymCmp(s, kind, negated) => {
                    let (kind, negated) = (*kind, *negated);
                    pack(
                        &mut bytes,
                        s.iter().take(len).map(move |&idx| {
                            idx != SYMBOL_NULL
                                && match kind {
                                    SymConst::NullConst => false,
                                    SymConst::Known(r) => (idx == r) != negated,
                                    SymConst::Unknown => negated,
                                }
                        }),
                    );
                }
                FusedPred::Arith(p) => {
                    // Same keep set as `FusedPred::test`: evaluate the
                    // compiled expression per row; NULL/NaN/error never keeps.
                    pack(&mut bytes, (0..len).map(|i| p.test(i)));
                }
            }
        }
        MaskPred::Deleted(..) | MaskPred::PredDeleted(..) => {}
    }
    bytes
}

/// Test/fault-inject pause hook (design §11): when armed, the
/// DELETE scan pauses deterministically right after its statement
/// snapshot is captured, so a test can append rows *during* the
/// scan and prove they survive. One-shot: arming is consumed by
/// the next DELETE. The pause polls the cancel token and a
/// release flag, with a 60 s safety timeout so a wedged test
/// cannot hang the suite forever.
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Table the pause is armed for: other concurrent DELETEs (e.g.
/// parallel tests) must never consume or stall on an arm meant
/// for one named statement.
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_TABLE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn arm_delete_pause_for(table: &str) {
    DELETE_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    DELETE_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&DELETE_PAUSE_TABLE) = Some(table.to_string());
    DELETE_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn delete_pause_reached() -> bool {
    DELETE_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn release_delete_pause() {
    DELETE_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn delete_pause_after_snapshot(cancel: Option<&CancelToken>, table: &str) {
    if !DELETE_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&DELETE_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return; // armed for another statement; leave the arm in place
        }
    }
    if !DELETE_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    DELETE_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !DELETE_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if check_token(cancel).is_err() {
            break;
        }
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    DELETE_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn delete_pause_after_snapshot(_cancel: Option<&CancelToken>, _table: &str) {}

// Post-journal pause (#382 round 15): parks a standalone DELETE after
// its journal marker is durable but before any pointer flip, so tests
// can race a loser statement / SEAL / SELECT against the publication
// window. Post-marker the statement is committed: the pause polls
// only the release flag (a cancel token must not abort it).
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_JOURNAL_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_JOURNAL_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_JOURNAL_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_JOURNAL_PAUSE_TABLE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_delete_pause_after_journal_for(table: &str) {
    DELETE_JOURNAL_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    DELETE_JOURNAL_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&DELETE_JOURNAL_PAUSE_TABLE) = Some(table.to_string());
    DELETE_JOURNAL_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn delete_pause_after_journal_reached() -> bool {
    DELETE_JOURNAL_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_delete_pause_after_journal() {
    DELETE_JOURNAL_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn delete_pause_after_journal(table: &str) {
    if !DELETE_JOURNAL_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&DELETE_JOURNAL_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !DELETE_JOURNAL_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    DELETE_JOURNAL_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !DELETE_JOURNAL_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    DELETE_JOURNAL_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn delete_pause_after_journal(_table: &str) {}

// Deterministic pause point for the unit regression proving the
// standalone DELETE rebuilds the PRIMARY KEY index while still
// holding the delete lock (before the rebuild scan swaps its set in).
#[cfg(test)]
static DELETE_PK_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static DELETE_PK_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static DELETE_PK_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static DELETE_PK_PAUSE_TABLE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(super) fn arm_delete_pk_pause_for(table: &str) {
    DELETE_PK_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    DELETE_PK_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&DELETE_PK_PAUSE_TABLE) = Some(table.to_string());
    DELETE_PK_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(test)]
pub(super) fn delete_pk_pause_reached() -> bool {
    DELETE_PK_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(test)]
pub(super) fn release_delete_pk_pause() {
    DELETE_PK_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(test)]
fn delete_pause_before_pk_rebuild(table: &str) {
    if !DELETE_PK_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&DELETE_PK_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !DELETE_PK_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    DELETE_PK_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !DELETE_PK_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    DELETE_PK_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(test))]
fn delete_pause_before_pk_rebuild(_table: &str) {}

// ---------------------------------------------------------------------------
// DELETE crash-injection hooks (design §18; mirrors `set_tx_fault`, §1.2).
// ---------------------------------------------------------------------------

/// Arm point: the replicated DELETE's WAL commit marker is durable, but
/// the apply (bitmap/pointer writes + in-memory publish) has not run. A
/// restart replays the record and the DELETE completes — the marker is
/// the single point of no return (§2.5/§6.2/§18).
pub const DELETE_FAULT_AFTER_LOG: u32 = 1;
/// Arm point: before the replicated DELETE logs anything. A crash here
/// leaves no record and no files: nothing was deleted (§18).
pub const DELETE_FAULT_BEFORE_LOG: u32 = 2;
/// Standalone (§6.2 step 2): staging bitmaps durable, marker not written.
pub const DELETE_FAULT_AFTER_STAGING: u32 = 3;
/// Standalone (§6.2 step 3): journal record written, not yet fsynced.
pub const DELETE_FAULT_BEFORE_JOURNAL_FSYNC: u32 = 4;
/// Standalone (§6.2 step 3): marker fsynced, before any pointer flip.
pub const DELETE_FAULT_AFTER_JOURNAL: u32 = 5;
/// Standalone (§6.2 step 4): the first pointer flipped, others pending.
pub const DELETE_FAULT_BETWEEN_FLIPS: u32 = 6;
/// Standalone (§6.2 step 5): all pointers flipped, in-memory map not swapped.
pub const DELETE_FAULT_AFTER_FLIPS: u32 = 7;
/// Standalone (§6.2 step 6): map swapped, journal not yet deleted.
pub const DELETE_FAULT_AFTER_PUBLISH: u32 = 8;
/// Applied `DeleteCommit` (§8.3): bitmaps/pointers written, publish pending.
pub const DELETE_FAULT_BEFORE_APPLY_PUBLISH: u32 = 9;

#[cfg(any(test, feature = "fault-inject"))]
static DELETE_FAULT_POINT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Arm a one-shot DELETE fault (0 = disarms). Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn set_delete_fault(point: u32) {
    DELETE_FAULT_POINT.store(point, std::sync::atomic::Ordering::SeqCst);
}

/// Disarm any armed DELETE fault. Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn delete_fault_checkpoint_disarm() {
    DELETE_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn delete_fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if DELETE_FAULT_POINT.load(std::sync::atomic::Ordering::SeqCst) == point {
            DELETE_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected DELETE fault at checkpoint {point}"),
            )));
        }
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = point;
    Ok(())
}

/// Post-marker faults must surface as outcome-unknown (§6.3): the marker
/// is durable, so an I/O failure here cannot un-delete the statement.
pub(crate) fn delete_fault_after_marker(point: u32, txid: u64) -> Result<()> {
    delete_fault_checkpoint(point).map_err(|e| {
        Error::OutcomeUnknown(format!(
            "DELETE tx {txid} committed but was interrupted at checkpoint {point} ({e}); \
             recovery will complete the delete on next open"
        ))
    })
}

/// One partition's staged DELETE result, ready for the commit
/// sequence (design §6.2).
struct StagedDelete {
    pub(super) date: Date,
    pub(super) part_root: std::path::PathBuf,
    pub(super) pointer: crate::partition::DeletedPointer,
    /// Successor bitmap bytes (design §5.4); `None` in whole mode.
    bitmap: Option<crate::partition::DeletedBitmap>,
    pub(super) state: crate::partition::DeletedState,
    pub(super) prev_txid: Option<u64>,
    /// Predecessor UpdatedPointer txid at scan time (advice-382b
    /// race A): the commit recheck compares BOTH pointers, so a
    /// concurrent UPDATE flip after our snapshot fails us retryable
    /// instead of letting us delete on stale values.
    prev_updated_txid: Option<u64>,
    prev_had_bitmap: bool,
    /// Pre-delete tombstone state, pinned by the statement snapshot.
    /// Used by RETURNING to exclude rows a previous DELETE had already
    /// removed (re-deleting a tombstoned row is a no-op, §2.4).
    prev_state: Option<Arc<crate::partition::DeletedState>>,
}

/// Best-effort removal of this statement's not-yet-committed
/// bitmap files (pre-marker abort path; recovery GCs leftovers
/// regardless, §18).
fn cleanup_delete_bitmaps(staged: &[StagedDelete], txid: u64) {
    for s in staged {
        if s.pointer.bitmap_len > 0 {
            let _ = std::fs::remove_file(
                s.part_root
                    .join(crate::partition::deleted_bitmap_file_name(txid)),
            );
            let _ = std::fs::remove_file(
                s.part_root
                    .join(crate::partition::deleted_bitmap_staging_name(txid)),
            );
        }
    }
}

/// RAII release of the per-date auto-seal holds taken for a
/// DELETE scan (design §12). Balanced against `set_delete_hold`
/// refcount increments.
pub(super) struct DeleteHolds<'a> {
    pub(super) handle: &'a TableHandle,
    pub(super) dates: Vec<Date>,
}

impl Drop for DeleteHolds<'_> {
    fn drop(&mut self) {
        for date in &self.dates {
            self.handle.set_delete_hold(*date, false);
        }
    }
}

/// Execute a standalone `DELETE` (design §§5-6).
///
/// Flow: per-table delete lock → statement snapshot (visible
/// row counts + pinned tombstone states + gen/layout per
/// partition, one grouped publish-gate read) → auto-seal holds
/// → per-partition whole-proof or chunk scan over referenced
/// columns only (raw predicate eval; existing tombstones are
/// ORed into the successor bitmap and ANDed out of the newly
/// count by hand) → `DELETE 0` fast exit (no files) → write
/// bitmap files → under `_commit_guard`: recheck
/// gen/layout/schema/retired, fsync the DELETE journal (the
/// durable point of no return), flip `.deleted` pointers,
/// publish the deleted map under the publish gate → delete
/// journal, GC superseded bitmaps. INSERTs flow throughout:
/// rows appended after snapshot capture sit at positions
/// `>= snapshot_end` and survive (§2.2/§11). A layout event
/// (explicit SEAL/ALTER) racing the scan changes gen/layout/
/// schema and aborts the statement with `SchemaChanged` (§12).
/// Replicated engines and in-memory tables return `Unsupported`
/// (tasks 6-7 / 11) — never a silent no-op.
/// Scan pool for DELETE chunk tasks: every core but one, so a
/// concurrent INSERT keeps a free core during the scan burst
/// (design section 19 INSERT-interference gate). The global pool
/// (sized to all cores) starves insert threads for the whole scan
/// — p99 latency spikes even though the scan itself is short.
/// Built once per process; `None` on 1–2 core hosts (no spare core
/// to protect) or if pool creation fails (global pool fallback).
///
/// The spare core alone was not enough: on a busy shared host the
/// `cores-1` scan threads still competed with INSERTs for scheduling
/// and pushed the during-DELETE INSERT p99 from 1.04x to ~1.41x of
/// baseline. Scan workers therefore run at a lower OS priority
/// (Unix `nice`; raising nice needs no privileges). CFS gives the
/// nice-0 INSERT thread a large weight advantage, so inserts keep
/// flowing, while an uncontended scan still gets full CPU (nice is
/// only a scheduling tie-break, not a speed cap) — the §19 scan gate
/// is unchanged.
/// Default nice for DELETE scan workers (Unix only). A positive value
/// lowers OS priority without privileges; `0` disables the adjustment
/// (useful for A/B measurement). Overridable with `ESUYO_DELETE_NICE`.
#[cfg(unix)]
const DELETE_SCAN_NICE: i32 = 10;

#[cfg(unix)]
fn delete_scan_nice() -> i32 {
    std::env::var("ESUYO_DELETE_NICE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DELETE_SCAN_NICE)
}

/// Fast scan pool: every core but one, at the default mild nice. Used
/// when no INSERT stream is active so the §19 scan-vs-SELECT gate is
/// unchanged (the gate's benchmark seeds with bulk appends and has no
/// live INSERTs at scan time).
fn delete_scan_pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: std::sync::OnceLock<Option<rayon::ThreadPool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        if cores <= 2 {
            return None;
        }
        // Tuning hooks: allow A/B of the
        // INSERT-interference mitigation without a rebuild. Defaults
        // are the shipped choice; invalid values fall back to defaults.
        let threads = std::env::var("ESUYO_DELETE_THREADS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(cores - 1);
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .start_handler(|_| {
                #[cfg(unix)]
                // SAFETY: `PRIO_PROCESS`/`0` means the calling thread,
                // and a positive nice (lower priority) never needs
                // elevated privileges. The result is advisory: on a
                // platform that ignores it the old behaviour remains.
                unsafe {
                    let nice = delete_scan_nice();
                    if nice != 0 {
                        libc::setpriority(libc::PRIO_PROCESS, 0, nice);
                    }
                }
            })
            .build()
            .ok()
    })
    .as_ref()
}

/// Gentle scan pool for a DELETE that overlaps a live INSERT stream
/// (design §11): two workers at the lowest OS priority, with a yield
/// between chunks. Two workers leave the host's other cores entirely
/// free for INSERTs, so their p99 stays at baseline; the scan itself
/// simply takes a little longer while INSERTs are flowing, which is the
/// right trade-off for the owner's first priority. Overridable for A/B.
const DELETE_GENTLE_THREADS: usize = 2;
#[cfg(unix)]
const DELETE_GENTLE_NICE: i32 = 19;

fn delete_gentle_threads() -> usize {
    std::env::var("ESUYO_DELETE_GENTLE_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DELETE_GENTLE_THREADS)
}

fn delete_scan_gentle_pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: std::sync::OnceLock<Option<rayon::ThreadPool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(delete_gentle_threads())
            .start_handler(|_| {
                #[cfg(unix)]
                // SAFETY: as above; a positive nice never needs privileges.
                unsafe {
                    libc::setpriority(libc::PRIO_PROCESS, 0, DELETE_GENTLE_NICE);
                }
            })
            .build()
            .ok()
    })
    .as_ref()
}

/// Pick the scan pool for one DELETE statement. Returns the pool and
/// whether it is the gentle pool (which forces a yield between chunks).
/// The decision is made once per statement, never mid-scan, so a scan
/// sees a stable scheduling regime from snapshot to publish.
pub(super) fn delete_scan_pool_for_statement() -> (Option<&'static rayon::ThreadPool>, bool) {
    // A/B knob: `ESUYO_DELETE_GENTLE=0` forces the fast pool everywhere
    // (useful when a replicated DELETE's single large commit, not its
    // scan, is the dominant INSERT-stall source).
    let gentle_allowed = !std::env::var("ESUYO_DELETE_GENTLE").is_ok_and(|v| v == "0");
    if gentle_allowed && crate::delete_sched::inserts_active() {
        (delete_scan_gentle_pool().or_else(delete_scan_pool), true)
    } else {
        (delete_scan_pool().or_else(delete_scan_gentle_pool), false)
    }
}

// ---------------------------------------------------------------------------
// DELETE... RETURNING support
// ---------------------------------------------------------------------------

/// Documented hard cap on the rows a single `DELETE... RETURNING` may
/// materialise. The deleted rows are captured column-wise from the
/// statement snapshot before the commit marker so the result is exactly
/// the rows this statement removes; a cap keeps that capture bounded. A
/// statement whose matched-row count exceeds it is rejected *before*
/// anything is deleted (SQLSTATE 53200). Plain `DELETE` never consults it.
pub const DELETE_RETURNING_MAX_ROWS: usize = 1_000_000;

/// Effective limit for this process. `ESUYO_DELETE_RETURNING_MAX_ROWS`
/// (a positive integer) overrides the documented default; operators can
/// lower it for a tighter memory budget or raise it deliberately.
pub fn delete_returning_max_rows() -> usize {
    std::env::var("ESUYO_DELETE_RETURNING_MAX_ROWS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DELETE_RETURNING_MAX_ROWS)
}

fn delete_returning_limit_error(rows: u64) -> Error {
    let limit = delete_returning_max_rows();
    Error::ResultTooLarge(format!(
        "DELETE ... RETURNING would return {rows} rows, above the \
         documented limit of {limit}; nothing was deleted (narrow the \
         WHERE clause or omit RETURNING)"
    ))
}

/// Reject an oversized RETURNING result before any commit happens.
/// Plain DELETE (empty `returning`) is never limited.
pub(crate) fn check_delete_returning_limit(returning: &[ProjectionItem], rows: u64) -> Result<()> {
    if !returning.is_empty() && rows > delete_returning_max_rows() as u64 {
        return Err(delete_returning_limit_error(rows));
    }
    Ok(())
}

/// Final result of a DELETE that actually removed rows: the captured
/// RETURNING rows when there is a clause, otherwise the `DELETE n` tag.
fn delete_final_result(returning_rows: Option<ResultSet>, rows_affected: u64) -> QueryResult {
    match returning_rows {
        Some(rs) => QueryResult::Rows(rs),
        None => QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected,
        },
    }
}

/// The `DELETE 0` fast path: a bare command tag without RETURNING, an
/// empty but correctly-typed row result with it.
fn delete_zero_result(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    returning: &[ProjectionItem],
    now_ns: i64,
) -> Result<QueryResult> {
    if returning.is_empty() {
        Ok(QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: 0,
        })
    } else {
        Ok(QueryResult::Rows(empty_returning_result(
            engine, schema, returning, now_ns,
        )?))
    }
}

/// Physical positions newly deleted by this statement: set in the
/// successor bitmap but not in the predecessor's (whole-mode predecessors
/// cover `[0, snapshot_end)`). Re-deleting an already-tombstoned row is a
/// no-op and is never returned by RETURNING (design §2.4).
fn deleted_positions(
    bm: Option<&crate::partition::DeletedBitmap>,
    prev: Option<&crate::partition::DeletedState>,
    snapshot_end: usize,
) -> Vec<usize> {
    (0..snapshot_end)
        .filter(|&p| {
            let newly = match bm {
                Some(bm) => bm.is_set(p),
                None => true, // whole-partition mode
            };
            newly && !prev.is_some_and(|s| s.is_deleted(p))
        })
        .collect()
}

/// One chunk's predicate hits for DELETE. Contiguous ranges keep the
/// compact bitmap-bytes form (a whole-table DELETE must not materialise
/// a u32 per row); indexed position lists are small by construction.
enum DeleteChunkHits {
    Bytes(usize, Vec<u8>),
    Positions(Vec<u32>),
}

struct StagedDeleteScan {
    pub(super) matched: Vec<usize>,
    pub(super) replacement: Vec<ColumnData>,
    pub(super) captured: Option<Vec<ColumnData>>,
}

fn scan_staged_delete_partition(
    engine: &crate::Engine,
    handle: &TableHandle,
    schema: &[ColumnDef],
    cols: &[ColumnData],
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    capture_cols: &BTreeSet<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Option<StagedDeleteScan>> {
    let n = cols.first().map_or(0, ColumnData::len);
    if n == 0 {
        return Ok(None);
    }
    let mem_cols = engine.staged_columns_to_mem(handle, cols.to_vec())?;
    let source = PartitionSource::Mem {
        columns: &mem_cols,
        row_count: n,
    };
    let mut matched = Vec::new();
    let mut start = 0usize;
    while start < n {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(n);
        let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
        for &idx in referenced_cols {
            let slice = source.column_slice(schema, idx)?;
            slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, start..end)));
        }
        let chunk = ChunkView {
            slices,
            len: end - start,
            deleted: None,
            base_row: start,
            dict,
            now_ns,
        };
        let tri = match where_expr {
            None => vec![1i8; end - start],
            Some(expr) => eval_tri(expr, &chunk)?,
        };
        for (i, t) in tri.iter().enumerate() {
            if *t == 1 {
                matched.push(start + i);
            }
        }
        start = end;
    }
    if matched.is_empty() {
        return Ok(None);
    }
    let keep: Vec<usize> = (0..n)
        .filter(|p| matched.binary_search(p).is_err())
        .collect();
    let replacement = cols
        .iter()
        .map(|col| filter_column_data_rows(col, &keep))
        .collect();
    let captured = if capture_cols.is_empty() {
        None
    } else {
        let mut captured: Vec<ColumnData> =
            schema.iter().map(|d| empty_column_data(d.ty)).collect();
        for &idx in capture_cols {
            let slice = source.column_slice(schema, idx)?;
            captured[idx] = gather_column(Some(slice), &matched, schema[idx].ty);
        }
        Some(captured)
    };
    Ok(Some(StagedDeleteScan {
        matched,
        replacement,
        captured,
    }))
}

pub(super) fn execute_delete(
    engine: &crate::Engine,
    table: &str,
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
    maintain_pk_index: bool,
) -> Result<QueryResult> {
    let before = layout_race_identity(engine, table);
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let stats_before = stats.clone();
        match execute_delete_once(
            engine,
            table,
            where_expr,
            referenced_cols,
            returning,
            dict,
            now_ns,
            stats,
            maintain_pk_index,
        ) {
            Err(Error::SchemaChanged(ref msg))
                if attempt <= LAYOUT_RACE_MAX_RETRIES
                    && schema_changed_is_layout_race(msg)
                    && layout_race_schema_unchanged(engine, table, &before) =>
            {
                *stats = stats_before;
                if let Some(token) = stats.cancel_token.as_deref() {
                    check_token(Some(token))?;
                }
                std::thread::sleep(std::time::Duration::from_millis(u64::from(attempt.min(8))));
                continue;
            }
            other => return other,
        }
    }
}

fn execute_delete_once(
    engine: &crate::Engine,
    table: &str,
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
    maintain_pk_index: bool,
) -> Result<QueryResult> {
    use crate::partition::{
        current_layout_desc, live_generation_name, DeleteJournalPartition, DeletedBitmap,
        DeletedPointer, DeletedState, UpdatedPointer,
    };

    // Standalone, manual WAL and Raft all share this scan (§7); only the
    // commit plumbing forks. Raft proposes the single DeleteCommit through
    // the write gate + pipeline barrier path (task 7), exactly like the
    // other DDL writes; the applier owns the layout fence.
    let handle = engine.lookup_table(table)?;
    let schema = handle.schema();
    // RETURNING capture is computed once, off the hot scan path. For a
    // plain DELETE `capture_cols` is empty and no capture work is done.
    let capture_cols = returning_columns(returning);
    let mut delete_returning_rows: Option<ResultSet> = None;
    // CLUSTER BY tables are supported in cluster mode (design §8.4.3,
    // option O1): layout changes only through the log — the leader
    // proposes `SealPartition` records that every node applies at the
    // same log position — so two nodes applying the same log end with
    // identical layouts and the DELETE's physical positions name the
    // same rows everywhere. A node whose layout nonetheless diverged
    // (pre-upgrade data, offline tool) is fenced at apply instead of
    // having bits applied to the wrong rows (§8.4.5).
    if handle.is_in_memory() {
        // In-memory tables have no bitmap files: the statement snapshot
        // is a clone of the partition vectors, and publish filters them
        // in place under one write hold (design §16). Keep this hunk
        // small; the implementation lives in `execute_delete_mem`.
        return execute_delete_mem(
            engine,
            &handle,
            table,
            where_expr,
            referenced_cols,
            returning,
            dict,
            now_ns,
            stats,
            maintain_pk_index,
        );
    }
    // Own the token so `stats` can be updated with pruning counters
    // after the scan without fighting a borrow of `stats`.
    let cancel_owned = stats.cancel_token.clone();
    let cancel = cancel_owned.as_deref();
    // Layout barrier (#348): settle background seal/vacuum jobs
    // in flight now, BEFORE taking the delete guard. The old
    // unbounded `wait_all_settled` ran under `_delete_lock` and
    // re-gathered jobs scheduled while waiting, so a continuous
    // insert stream could starve this DELETE — and every UPDATE
    // queued on the guard behind it — indefinitely. Jobs
    // scheduled after this snapshot are fenced by the gen/layout
    // commit recheck below, exactly like an explicit SEAL racing
    // the scan (§12).
    if let Some(root) = engine.root() {
        // Cancellable settle (#382 round 8): a cancelled /
        // statement-timed-out DELETE abandons the wait here,
        // before the delete guard, instead of waiting the
        // in-flight publishes out.
        crate::bg_seal::wait_inflight_settled_cancellable(root, &|| check_token(cancel))?;
        crate::bg_vacuum::wait_inflight_settled_cancellable(root, &|| check_token(cancel))?;
    }
    // Serialize DELETE vs DELETE on this table (§6.1). INSERT,
    // COPY and SELECT never take this lock. advice-382b §3: for a
    // non-keyed autocommit standalone DELETE the guard is taken
    // only in the commit closure (try-lock, recheck, journal —
    // a small constant number of syncs under it); scan/stage/sync
    // run unguarded, fenced by the dispatch WriterUpdate lock
    // (held for the whole statement) plus the closure recheck of
    // gen/layout and BOTH predecessor pointers. #382 remainder
    // (a): keyed and unique-indexed tables take the same bounded
    // closure now — the delete guard is held continuously from
    // the closure recheck through the flips AND the PK rebuild
    // (`fence_through_publish` below), which is exactly the
    // window race B fences (a keyed upsert/INSERT's PK check
    // blocks on the guard until the rebuilt index is visible);
    // appends landing in the guard-free scan/stage window are
    // fenced by the both-pointer recheck (an upsert publish
    // flips UpdatedPointer and fails us pre-marker, retryable;
    // a plain append lands in the kept tail and is picked up
    // by the PK rebuild scan under the guard). Raft and
    // explicit-tx executions keep the early guard unchanged.
    let explicit_tx_active_early = engine.explicit_tx_is_active_current();
    // Deferred also on the manual-WAL leader path (advice-382b §3
    // applied to the server's standalone mode): presync runs
    // unguarded, the guard is taken around the chunked commit.
    // Raft cluster leaders keep the early guard (out of scope).
    let is_raft = engine
        .replication()
        .is_some_and(|state| state.is_raft_mode());
    let has_unique_indexes = engine
        .indexes_for_table(handle.name())
        .iter()
        .any(|i| i.def.unique);
    // Keyed / unique-indexed tables: the closure guard is held
    // through flips + PK rebuild (see decl comment); plain
    // tables drop it at the marker as before.
    let fence_through_publish = handle.is_keyed() || has_unique_indexes;
    let deferred_guard = !explicit_tx_active_early && !is_raft;
    // Held (early path: Raft / explicit-tx only now) for the whole
    // statement incl. flips/PK rebuild; `None` on the deferred
    // path, whose closure takes its own try-locked guard at the
    // marker window.
    let _delete_lock = if deferred_guard {
        None
    } else {
        Some(handle.delete_guard(cancel)?)
    };
    check_token(cancel)?;
    let schema_version = handle.schema_version();
    let layout_generation = handle.layout_generation();
    let designated = handle.designated_ts_index();

    // Pruning (§5.2): an unknown-symbol conjunct empties the
    // whole statement without opening anything.
    let pruning = prune_from_where(where_expr, designated, dict, now_ns);
    if pruning.unknown_symbol {
        return delete_zero_result(engine, schema, returning, now_ns);
    }
    let staged_tx_partitions: Vec<(Date, Vec<ColumnData>)> = if explicit_tx_active_early {
        engine
            .explicit_tx_staged_columns_current(handle.name())
            .into_iter()
            .filter(|(d, _)| date_in_pruning(*d, &pruning))
            .collect()
    } else {
        Vec::new()
    };
    let dates: Vec<Date> = handle
        .list_dates()?
        .into_iter()
        .filter(|d| date_in_pruning(*d, &pruning))
        .collect();
    if dates.is_empty() && staged_tx_partitions.is_empty() {
        return delete_zero_result(engine, schema, returning, now_ns);
    }

    // Layout barrier: in-flight-at-call bg seal/vacuum jobs
    // settled above, before `_delete_lock` (#348); jobs scheduled
    // since are fenced by the gen/layout commit recheck, exactly
    // like an explicit SEAL racing the scan.
    // N2: standalone DELETE writes bitmap/pointer/journal files
    // directly into each touched partition. Hold tier write guards for
    // those dates so a MOVE cannot switch tiers/deletes files under the
    // statement. Replicated modes leave the guards to the apply path
    // (never hold them across propose/apply waits). Acquired after the
    // bg-seal/vacuum settle barrier, before any snapshot/write.
    let _tier_guards = if engine.replication().is_none() {
        engine.tier_write_guards(dates.iter().copied())?
    } else {
        Vec::new()
    };

    // Statement snapshot (§5.1): one grouped gate read pins each
    // partition's visible row count (= snapshot_end) together
    // with its tombstone state — the exact pair readers pin.
    let mut parts = Vec::with_capacity(dates.len());
    for (date, snap) in dates.iter().zip(handle.disk_snapshots_grouped(&dates)) {
        parts.push((*date, snap?));
    }

    // Auto-seal deferral (§12): background auto-seal must not
    // permute a partition under the open scan. Explicit SEAL is
    // unaffected — it wins via the gen/layout recheck below.
    let hold_dates: Vec<Date> = parts
        .iter()
        .filter(|(_, s)| s.row_count > 0)
        .map(|(d, _)| *d)
        .collect();
    for date in &hold_dates {
        handle.set_delete_hold(*date, true);
    }
    let _holds = DeleteHolds {
        handle: &handle,
        dates: hold_dates,
    };

    // Deterministic pause point for tests (§11): snapshot and
    // holds are in place, the scan has not started.
    delete_pause_after_snapshot(cancel, table);
    check_token(cancel)?;

    let txid = crate::Engine::new_tx_id();
    let mut staged: Vec<StagedDelete> = Vec::new();
    let mut total_newly: u64 = 0;

    for (date, snap) in &parts {
        let snapshot_end = snap.row_count;
        if snapshot_end == 0 {
            continue; // §5.2: nothing visible to delete
        }
        check_token(cancel)?;
        let part_root = snap.partition.path().to_path_buf();
        // Row positions belong to the generation the snapshot reads,
        // which a seal may already have replaced. The commit recheck
        // compares it with the live one.
        let gen_name = snap.partition.generation_name();
        let layout = current_layout_desc(&part_root)?;
        let prev = snap.deleted.clone();
        let prev_txid = prev.as_ref().map(|s| s.txid);
        let prev_updated_txid = snap.updated.as_ref().map(|s| s.txid);
        let prev_had_bitmap = prev.as_ref().is_some_and(|s| !s.bitmap.is_empty());

        if whole_partition_proof(where_expr, designated, *date, dict, now_ns) {
            let prev_deleted = prev.as_ref().map_or(0, |s| s.deleted_below(snapshot_end));
            let newly = snapshot_end.saturating_sub(prev_deleted) as u64;
            if newly == 0 {
                continue; // already dead — no files (§6.4 spirit)
            }
            let pointer =
                DeletedPointer::for_whole_partition(txid, gen_name, layout, snapshot_end as u64);
            let state = DeletedState::from_validated(&pointer, Vec::new());
            staged.push(StagedDelete {
                date: *date,
                part_root,
                pointer,
                bitmap: None,
                state,
                prev_txid,
                prev_updated_txid,
                prev_had_bitmap,
                prev_state: prev,
            });
            total_newly += newly;
            continue;
        }

        // Successor bitmap (§5.4): old bits extended with zeros
        // to the new snapshot_end; whole-mode predecessors expand
        // to an explicit bitmap over their covered prefix.
        let mut bm = DeletedBitmap::new(snapshot_end);
        if let Some(prev_state) = &prev {
            if prev_state.bitmap.is_empty() {
                let upto = prev_state.snapshot_end.min(snapshot_end);
                bm.fill_below(upto);
            } else {
                let mut bytes = vec![0u8; bm.len()];
                let n = bytes.len().min(prev_state.bitmap.len());
                bytes[..n].copy_from_slice(&prev_state.bitmap[..n]);
                bm = DeletedBitmap::from_bytes(bytes, snapshot_end)?;
            }
        }

        // Index-driven chunk scan (§5.3 + UPDATE/DELETE fast path):
        // `attr_selection` narrows the candidate rows through the same
        // parted/group symbol indexes and sorted-ts search SELECT uses.
        // The full predicate is still evaluated on every candidate, so
        // the selection is only a superset hint — never a correctness
        // input. The ChunkView carries NO tombstone state; already-
        // tombstoned rows are excluded by the merge below (their bits
        // are already set in the successor bitmap).
        let source = PartitionSource::Disk {
            partition: &snap.partition,
            row_count: snapshot_end,
            deleted: None,
        };
        let conjuncts = mutation_conjuncts(where_expr);
        // A sequence-allocating WHERE (nextval/DEFAULT) evaluates
        // per candidate row: index narrowing would change how many
        // values it allocates, and parallel chunks would allocate
        // them in nondeterministic order. Keep the legacy sequential
        // full scan for such predicates.
        let seq_sensitive = where_expr.is_some_and(expr_uses_sequence);
        let use_index = !seq_sensitive && !mutation_legacy_scan() && engine.use_attributes();
        let sel = mutation_selection(
            engine, &handle, *date, schema, &source, designated, &pruning, &conjuncts, dict,
            now_ns, use_index,
        );
        let (skipped_ts, skipped_index) = selection_skipped(snapshot_end, &sel);
        stats.rows_skipped_by_ts_search += skipped_ts;
        stats.rows_skipped_by_group_index += skipped_index;
        let tasks = mutation_tasks(&sel, snapshot_end);
        // A/B hook for the INSERT-interference gate:
        // yield the OS thread between chunk tasks so a concurrent
        // INSERT can run. Always on for the gentle pool (live INSERT
        // stream); for the fast pool it is an optional A/B knob.
        let (scan_pool, gentle_scan) = delete_scan_pool_for_statement();
        let yield_between_chunks =
            gentle_scan || std::env::var("ESUYO_DELETE_YIELD").is_ok_and(|v| v == "1");
        // Capture the statement context HERE, on the executing
        // thread. `scan_chunks` runs under `pool.install` (below) or
        // on rayon workers; a capture inside it would read those
        // threads' default thread-locals and silently evaluate
        // mixed temporal compares (and e.g. `pg_notify` in WHERE)
        // in the wrong session (#252; mirrors the UPDATE scan).
        let stmt_ctx = super::super::stmt_context::StmtContext::capture();
        let scan_chunks = || -> Result<Vec<DeleteChunkHits>> {
            let scan_one = |task: &MutationTask<'_>| -> Result<DeleteChunkHits> {
                check_token(cancel)?;
                // `or_chunk_bytes` needs byte-aligned starts. Only
                // full-scan chunks are guaranteed aligned; an index
                // slice may start mid-byte, so it takes the safe
                // per-position path instead.
                let byte_range = match &task.kind {
                    MutationTaskKind::Range(r) => r.start % 8 == 0,
                    MutationTaskKind::Positions(_) => false,
                };
                with_mutation_chunk(
                    &source,
                    schema,
                    referenced_cols,
                    &task.kind,
                    dict,
                    now_ns,
                    |chunk, phys| {
                        // The fused single-comparison predicate is the
                        // SELECT kernel's: `FusedPred::test` is false
                        // for NULL/NaN, the same keep set as
                        // `eval_tri == 1` (§10.2).
                        let mask = where_mask_pred(where_expr, chunk)?;
                        if byte_range {
                            Ok(DeleteChunkHits::Bytes(
                                phys[0] as usize,
                                delete_chunk_pred_bytes(&mask, chunk.len),
                            ))
                        } else {
                            let mut out = Vec::new();
                            for (i, &p) in phys.iter().enumerate() {
                                // `bm` was seeded from the predecessor
                                // tombstone state, so the merge below
                                // excludes already-deleted rows.
                                if mask.test(i) {
                                    out.push(p);
                                }
                            }
                            Ok(DeleteChunkHits::Positions(out))
                        }
                    },
                )
                .map_err(|e| {
                    // A seal also removes the files of the generation it
                    // replaced, if this column was not mapped yet.
                    if live_generation_name(&part_root) == snap.partition.generation_name() {
                        e
                    } else {
                        Error::SchemaChanged(format!(
                            "table {table:?} partition {date} changed layout during DELETE \
                             (a seal raced the scan); retry the statement"
                        ))
                    }
                })
                .inspect(|_hits| {
                    if yield_between_chunks {
                        std::thread::yield_now();
                    }
                })
            };
            if seq_sensitive {
                tasks.iter().map(scan_one).collect()
            } else {
                tasks
                    .par_iter()
                    .map(|t| {
                        let _ctx_guard = stmt_ctx.enter();
                        scan_one(t)
                    })
                    .collect()
            }
        };
        let chunk_hits = match scan_pool {
            Some(pool) => pool.install(scan_chunks)?,
            None => scan_chunks()?,
        };
        let mut newly: u64 = 0;
        for hits in &chunk_hits {
            match hits {
                DeleteChunkHits::Bytes(start, bytes) => {
                    newly += bm.or_chunk_bytes(*start, bytes) as u64;
                }
                DeleteChunkHits::Positions(positions) => {
                    for &p in positions {
                        let row = p as usize;
                        if row < snapshot_end && !bm.is_set(row) {
                            bm.set(row);
                            newly += 1;
                        }
                    }
                }
            }
        }
        if newly == 0 {
            continue;
        }
        let pointer = DeletedPointer::from_bitmap(txid, gen_name, layout, &bm);
        let state = DeletedState::from_validated(&pointer, bm.as_bytes().to_vec());
        staged.push(StagedDelete {
            date: *date,
            part_root,
            pointer,
            bitmap: Some(bm),
            state,
            prev_txid,
            prev_updated_txid,
            prev_had_bitmap,
            prev_state: prev,
        });
        total_newly += newly;
    }

    // In-block DELETE must also see and act on rows this session staged
    // with INSERT (staged inserts are not in the disk partition files
    // yet). Their deletion removes/changes the staged buffer itself, not
    // the disk tombstone overlay.
    let mut staged_tx_changes: Vec<(Date, Option<Vec<ColumnData>>)> = Vec::new();
    let mut staged_returning: Vec<Vec<ColumnData>> = Vec::new();
    for (date, cols) in &staged_tx_partitions {
        check_token(cancel)?;
        let Some(scan) = scan_staged_delete_partition(
            engine,
            &handle,
            schema,
            cols,
            where_expr,
            referenced_cols,
            &capture_cols,
            dict,
            now_ns,
            cancel,
        )?
        else {
            continue;
        };
        total_newly += scan.matched.len() as u64;
        staged_tx_changes.push((*date, Some(scan.replacement)));
        if let Some(c) = scan.captured {
            staged_returning.push(c);
        }
    }

    // Memory bound (RETURNING only): reject an oversized result BEFORE the
    // commit marker, so the statement deletes nothing and writes no files.
    check_delete_returning_limit(returning, total_newly)?;

    // §6.4 zero-row fast exit: no journal, no files. RETURNING still
    // returns an empty, correctly-typed result set (PostgreSQL `DELETE 0`
    // with a row description but no DataRows).
    if total_newly == 0 {
        return delete_zero_result(engine, schema, returning, now_ns);
    }
    check_token(cancel)?;

    // Capture the rows this statement actually removes, from the pinned
    // statement snapshot (before the commit/publish invalidates it).
    // Rows appended after the snapshot sit beyond `snapshot_end` and are
    // never captured, even if they match the predicate. Concurrent DELETEs
    // are serialized by the delete lock, so their rows are absent from the
    // successor bitmap's newly-set bits. This pass costs nothing for a
    // plain DELETE (the common case) — no I/O, no allocation.
    if !returning.is_empty() {
        let mut captured: Vec<ColumnData> =
            schema.iter().map(|d| empty_column_data(d.ty)).collect();
        for (date, snap) in &parts {
            let Some(s) = staged.iter().find(|s| s.date == *date) else {
                continue;
            };
            let positions = deleted_positions(
                s.bitmap.as_ref(),
                s.prev_state.as_deref(),
                s.pointer.snapshot_end as usize,
            );
            if positions.is_empty() {
                continue;
            }
            check_token(cancel)?;
            let source = PartitionSource::Disk {
                partition: &snap.partition,
                row_count: s.pointer.snapshot_end as usize,
                deleted: None,
            };
            for &idx in &capture_cols {
                let slice = source.column_slice(schema, idx).map_err(|e| {
                    if live_generation_name(&s.part_root) == snap.partition.generation_name() {
                        e
                    } else {
                        Error::SchemaChanged(format!(
                            "table {table:?} partition {date} changed layout during DELETE; \
                             retry the statement"
                        ))
                    }
                })?;
                extend_column_data(
                    &mut captured[idx],
                    &gather_column(Some(slice), &positions, schema[idx].ty),
                );
            }
        }
        for extra in &staged_returning {
            for (idx, src) in extra.iter().enumerate() {
                extend_column_data(&mut captured[idx], src);
            }
        }
        let returned = returning_result(
            engine,
            schema,
            returning,
            &captured,
            total_newly as usize,
            now_ns,
        )?;
        // Everything above is pre-marker; from here the commit owns the
        // statement. The captured rows are exactly the ones the bitmaps
        // will delete, so we can return them after a successful commit.
        delete_returning_rows = Some(returned);
    }

    // Explicit transaction block: stage the absolute tombstone
    // successors in the session's disk overlay; nothing is written to
    // the partition files, journal, or WAL until COMMIT publishes the
    // whole block atomically.
    if engine.explicit_tx_is_active_current() {
        let sid = super::super::sequences::current_session_id();
        let items: Vec<crate::sql::explicit_tx::DiskDeleteStage> = staged
            .iter()
            .map(|s| crate::sql::explicit_tx::DiskDeleteStage {
                date: s.date,
                state: Arc::new(s.state.clone()),
                gen_name: s.pointer.gen_name.clone(),
                layout: s.pointer.layout,
                base_txid: s.prev_txid,
                base_had_bitmap: s.prev_had_bitmap,
            })
            .collect();
        if !items.is_empty() {
            engine.explicit_tx_stage_disk_deletes(
                sid,
                &handle.name().to_ascii_lowercase(),
                schema_version,
                items,
            )?;
        }
        engine.explicit_tx_replace_staged_partitions_current(handle.name(), staged_tx_changes)?;
        return Ok(delete_final_result(delete_returning_rows, total_newly));
    }

    // Replicated commit plumbing (§7/§8): a single WAL `DeleteCommit`
    // is the marker; apply is shared with followers and replay. The
    // scan above is byte-for-byte the standalone scan. No bitmap file
    // is written here — the apply arm owns it on every node.
    if engine.replication().is_some() {
        // The commit helper builds a bare Command tag; RETURNING instead
        // returns the captured rows with the DELETE tag (set in the pg
        // layer). Both transports share the scan and the capture above.
        if deferred_guard {
            // advice-382b §3 on the manual-WAL leader path: presync
            // (the bulk sync waves) runs BEFORE the delete guard;
            // the guard is then taken around the chunked commit
            // (ship + settle + marker + apply). The chunked
            // commit's recheck under barrier+repl lock fences any
            // change presync raced with.
            presync_delete_replicated(engine, &handle, &staged)?;
            // Guard is taken inside the chunked commit around the
            // marker append only (ship/settle/apply stay outside).
            commit_delete_replicated_after_presync(
                engine,
                &handle,
                table,
                &staged,
                txid,
                schema_version,
                layout_generation,
                now_ns,
                total_newly,
                cancel,
                Some(&handle),
            )?;
        } else {
            commit_delete_replicated(
                engine,
                &handle,
                table,
                &staged,
                txid,
                schema_version,
                layout_generation,
                now_ns,
                total_newly,
                cancel,
            )?;
        }
        // Record applied on this leader: committed for the touch
        // epilogue (entry.rs), as at the standalone marker.
        super::entry::note_statement_committed_publish();
        return Ok(delete_final_result(delete_returning_rows, total_newly));
    }

    // §6.2 step 2: stage the bitmap files (`.tmp` + fsync, durable
    // before the marker) OUTSIDE the commit closure (#435 round 2,
    // review #437: INSERTs have priority, so flush/sync/artifact
    // work must not lengthen the commit_guard section). Only the
    // rename -> pointer-flip window runs under the writer guards
    // inside the closure (`publish_staged_deleted_bitmap`); see
    // `gc_inert_overlay_artifacts` for why the sweep then cannot
    // unlink a staged-but-not-yet-flipped artifact.
    // #507: partitions are independent (one staging file + fsync +
    // directory fsync each); stage them side by side instead of one
    // journal-commit wait per partition on a saturated disk. The
    // standalone variant keeps its directory fsync (the journal does
    // not carry the bitmap bytes; see `stage_deleted_bitmap`).
    if let Err(e) = crate::partition::fan_out(
        crate::partition::PARTITION_WIDTH,
        staged
            .iter()
            .filter(|s| s.bitmap.is_some())
            .collect::<Vec<_>>(),
        |s: &StagedDelete| {
            if let Some(bm) = &s.bitmap {
                crate::partition::stage_deleted_bitmap(&s.part_root, txid, bm.as_bytes())?;
            }
            Ok(())
        },
    ) {
        cleanup_delete_bitmaps(&staged, txid);
        return Err(e);
    }
    // F7 ordering: sync live column files before the journal
    // marker below can become durable — a durable tombstone
    // pointer must imply durable columns up to snapshot_end
    // (recovery hard-refuses snapshot_end past physical rows).
    for s in &staged {
        // Flush writer buffers first (userspace bytes are
        // invisible to a path fsync), then sync the files.
        if let Err(e) = handle.flush_disk_date(s.date) {
            cleanup_delete_bitmaps(&staged, txid);
            return Err(e);
        }
    }
    // #382 round 10: partitions are independent; sync them side by
    // side (still all before the journal marker). Every partition is
    // attempted; the first error in staged order is returned.
    if let Err(e) = crate::partition::fan_out(
        crate::partition::PARTITION_WIDTH,
        staged.iter().collect::<Vec<_>>(),
        |s: &StagedDelete| crate::partition::sync_live_partition(&s.part_root, schema),
    ) {
        cleanup_delete_bitmaps(&staged, txid);
        return Err(e);
    }
    delete_fault_checkpoint(DELETE_FAULT_AFTER_STAGING)?;

    // Pre-resolve the staged partitions' writer-guard entries
    // (sorted by part_root) OUTSIDE the commit closure: resolving
    // canonicalizes paths, and that work must not lengthen the
    // commit_guard section (#435 round 2 speed). The closure only
    // locks the pre-resolved entries around rename + flips.
    let mut guard_roots: Vec<std::path::PathBuf> =
        staged.iter().map(|s| s.part_root.clone()).collect();
    guard_roots.sort();
    guard_roots.dedup();
    let guard_entries: Vec<_> = guard_roots
        .iter()
        .map(|r| crate::partition::writer_guard_entry(r))
        .collect();

    let root = engine_disk_root(engine)
        .ok_or_else(|| Error::Unsupported("DELETE requires a disk-backed engine".to_string()))?;
    let table_name = handle.name().to_string();

    // Steps 3-5: the recheck + journal write are serialized
    // against seal/ALTER publishes (which take the same locks),
    // so gen/layout/schema/prev-txid cannot move between the
    // check and the marker.
    //
    // advice-382b §3: on the deferred path the delete/commit
    // guards are taken here by try-lock (retrying empty-handed)
    // and end as soon as the journal marker is durable; on the
    // early-guard path the outer delete lock is already held and
    // stays held through the flips. Two fences carry the
    // publication window on both paths, both taken here (before
    // the recheck) in the documented global order
    // delete -> commit -> seal_publish -> writer_guard:
    // - `seal_publish_guard` fences seal/vacuum publishes, whose
    //   publish-time fence recheck (commit -> seal_publish ->
    //   publish_gate -> writers) must not pass against the
    //   pre-flip pointers and then flip CURRENT under us (the
    //   sealed body would resurrect the deleted rows);
    // - every staged partition's `writer_guard` serializes
    //   publishers recheck->flips (a loser blocks here, then its
    //   prev-txid recheck fails pre-marker) and excludes the
    //   orphan sweep, which holds the same guard across its
    //   pointer read + unlink.
    // Tier write guards and the auto-seal delete holds stay held
    // by the outer scope through publication: they fence MOVE
    // finalization and auto-seal targeting per date and block
    // neither SELECT nor INSERT.
    let mut marker_durable = false;
    let commit_outcome: Result<()> = (|| {
        // advice-382b §3 step 3: the deferred path try-locks every
        // guard (delete -> commit -> seal_pub -> writers); on any
        // miss it drops everything and retries holding nothing, so
        // it never waits on another publisher's fsyncs while
        // holding a watchdog guard (race D). Bounded: cancel token
        // or a 30 s budget, then the retryable SchemaChanged below.
        // The early-guard (keyed/replicated/explicit) path keeps
        // the blocking cancellable acquires.
        let (mut _delete_try, _commit, _seal_pub, _writer_guards) = if deferred_guard {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let attempt = (|| {
                    let d = handle.try_delete_guard()?;
                    let c = handle.try_commit_guard()?;
                    let s = crate::cluster::try_seal_publish_guard()?;
                    let mut ws = Vec::with_capacity(guard_entries.len());
                    for e in &guard_entries {
                        ws.push(e.mutex.try_lock()?);
                    }
                    Some((d, c, s, ws))
                })();
                if let Some((d, c, s, ws)) = attempt {
                    break (Some(d), c, s, ws);
                }
                check_token(cancel)?;
                if std::time::Instant::now() >= deadline {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} changed during DELETE; retry the statement"
                    )));
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        } else {
            // Cancellable commit-guard wait (#382 round 8): a
            // statement cancelled while queued behind a seal/ALTER
            // publish fails here, pre-marker, with nothing published.
            let c = handle.commit_guard_cancellable(cancel)?;
            let s = crate::cluster::seal_publish_guard();
            let ws: Vec<_> = guard_entries.iter().map(|e| e.mutex.lock()).collect();
            (None, c, s, ws)
        };
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, &handle))
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during DELETE; retry the statement"
            )));
        }
        if handle.schema_version() != schema_version {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} is at schema version {} (expected {schema_version}); \
                 retry the statement",
                handle.schema_version()
            )));
        }
        if handle.layout_generation() != layout_generation {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} was truncated during DELETE; retry the statement"
            )));
        }
        for s in &staged {
            let gen_now = live_generation_name(&s.part_root);
            let layout_now = current_layout_desc(&s.part_root)?;
            if gen_now != s.pointer.gen_name || layout_now != s.pointer.layout {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed layout during DELETE \
                     (seal/ALTER raced the scan); retry the statement",
                    s.date
                )));
            }
            // #382 round 15 (UPDATE twin): the predecessor pointer
            // must still name the txid this statement scanned
            // against. Another publisher that flipped first under
            // its writer guards makes this statement the loser:
            // fail pre-marker (staged bitmaps are cleaned up by the
            // caller) instead of overwriting the winner's pointer
            // with a bitmap computed from the older predecessor.
            let current = DeletedPointer::read_from(&s.part_root)?;
            if current.map(|p| p.txid) != s.prev_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during DELETE; retry the statement",
                    s.date
                )));
            }
            // advice-382b race A (both pointers): a concurrent
            // UPDATE flip after our snapshot also fails us here —
            // our bitmap was computed on pre-update values.
            let current_upd = UpdatedPointer::read_from(&s.part_root)?;
            if current_upd.map(|p| p.txid) != s.prev_updated_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during DELETE; retry the statement",
                    s.date
                )));
            }
        }
        // Last pre-marker cancellation point (§2.5): past the
        // fsynced journal the statement commits regardless.
        check_token(cancel)?;

        let tx_dir = root.join(".tx");
        crate::partition::create_dir_all_synced(&tx_dir)?;
        let journal_path = tx_dir.join(format!("delete-{txid}"));
        let journal_parts: Vec<DeleteJournalPartition> = staged
            .iter()
            .map(|s| DeleteJournalPartition {
                date: s.date,
                pointer: s.pointer.clone(),
            })
            .collect();
        {
            let mut f = std::fs::File::create(&journal_path)?;
            crate::partition::journal_append_record(
                &mut f,
                &crate::partition::journal_encode_delete_commit(
                    txid,
                    &table_name,
                    schema_version,
                    now_ns,
                    &journal_parts,
                ),
            )?;
            delete_fault_checkpoint(DELETE_FAULT_BEFORE_JOURNAL_FSYNC)?;
            f.sync_all()?;
        }
        // Point of no return (§6.2 step 3): from here, errors
        // surface as OutcomeUnknown and recovery rolls forward
        // from the journal — bitmaps and journal stay in place.
        marker_durable = true;
        // Point of no return for the touch epilogue (entry.rs):
        // a racing DDL invalidation from here on is serial-after
        // this commit, not a retryable SchemaChanged.
        super::entry::note_statement_committed_publish();
        crate::partition::sync_dir(&tx_dir).map_err(|e| {
            Error::OutcomeUnknown(format!(
                "DELETE tx {txid} committed but syncing its journal directory \
                 failed ({e}); recovery will complete the delete on next open"
            ))
        })?;
        delete_fault_after_marker(DELETE_FAULT_AFTER_JOURNAL, txid)?;

        // The marker is durable. Deferred path: its closure
        // delete+commit holds end here (a small constant number of
        // syncs) — except keyed / unique-indexed tables
        // (`fence_through_publish`, #382 remainder (a)): there the
        // closure delete guard stays held through the flips and
        // the PK rebuild below (advice-382b race B: a keyed
        // append's PK check must block until the rebuilt index is
        // visible), dropping only at the end of this closure.
        // Publication continues under
        // _seal_pub + the per-partition writer guards above (see
        // the fence comment at the top of this closure); tier
        // guards / delete holds fence MOVE and auto-seal in the
        // outer scope. Past the marker a cancel is ignored, as
        // before: the journal owns completion.
        //
        // The dispatch WriterUpdate tuple lock is deliberately NOT
        // released here (advice-382b §3 step 2, reversing round
        // 15): it stays held for the whole statement so overlapping
        // autocommit and explicit-block writers serialize behind
        // our publication window instead of committing on pre-flip
        // pointers (races A and C). The execute_plan epilogue
        // releases it at statement end.
        if !fence_through_publish {
            drop(_delete_try.take());
        }
        drop(_commit);
        delete_pause_after_journal(table);

        // Step 4: rename staged bitmaps + flip pointers (temp +
        // fsync + rename + dir sync), fanned out per partition
        // under its writer guard (held by this thread since the
        // recheck). Partitions are independent; every flip is
        // attempted and the first error in staged order wins, as
        // the fan_out contract. The orphan sweep holds the same
        // guard across its pointer read + unlink, so it can
        // neither observe a renamed bitmap without its pointer
        // nor unlink one between rename and flip; a staging
        // `.tmp` it took earlier is re-staged from memory by
        // `publish_staged_*`.
        let flip_items: Vec<(usize, &StagedDelete)> = staged.iter().enumerate().collect();
        crate::partition::fan_out(
            crate::partition::PARTITION_WIDTH,
            flip_items,
            |(i, s): (usize, &StagedDelete)| {
                if let Some(bm) = &s.bitmap {
                    crate::partition::publish_staged_deleted_bitmap(
                        &s.part_root,
                        txid,
                        bm.as_bytes(),
                    )
                    .map_err(|e| {
                        Error::OutcomeUnknown(format!(
                            "DELETE tx {txid} committed but publishing bitmap for \
                                 partition {} failed ({e}); recovery will complete the \
                                 delete on next open",
                            s.date
                        ))
                    })?;
                }
                s.pointer.write_atomic(&s.part_root).map_err(|e| {
                    Error::OutcomeUnknown(format!(
                        "DELETE tx {txid} committed but publishing tombstones for \
                         partition {} failed ({e}); recovery will complete the \
                         delete on next open",
                        s.date
                    ))
                })?;
                if i == 0 && staged.len() > 1 {
                    delete_fault_after_marker(DELETE_FAULT_BETWEEN_FLIPS, txid)?;
                }
                Ok(())
            },
        )?;
        delete_fault_after_marker(DELETE_FAULT_AFTER_FLIPS, txid)?;

        // Writer guards are innermost: drop them BEFORE the
        // publish-gate hold below (seal publishes take
        // publish_gate -> writer_guard, so holding both here
        // would invert that order).
        drop(_writer_guards);

        // Step 5: publish all partitions under one gate hold.
        let targets: Vec<(Date, Arc<DeletedState>)> = staged
            .iter()
            .map(|s| (s.date, Arc::new(s.state.clone())))
            .collect();
        handle.publish_deleted_batch(&targets);
        #[cfg(feature = "server")]
        handle.publish_live_kind(crate::sql::subscription::TickKind::Delete, Vec::new());
        delete_fault_after_marker(DELETE_FAULT_AFTER_PUBLISH, txid)?;
        drop(_seal_pub);

        // Keyed path (#382 remainder (a)): rebuild the PK index
        // from the post-flip live rows while the closure delete
        // guard is still held, then drop it. Keyed appends take
        // that guard across their PK check and append, so they
        // either landed before this scan (included) or block
        // until the rebuilt index is swapped in (race B).
        if fence_through_publish && maintain_pk_index {
            delete_pause_before_pk_rebuild(table);
            super::super::keyed::rebuild_pk_index(engine, &handle);
        }
        drop(_delete_try.take());

        // Step 6 (journal half): the delete is published; a
        // failure here only leaves roll-forward work for the
        // next open (idempotent no-op flips, then deletion).
        let _ = std::fs::remove_file(&journal_path);
        crate::partition::sync_dir_best_effort(&tx_dir);
        Ok(())
    })();

    if let Err(e) = commit_outcome {
        if !marker_durable {
            // Pre-marker failure: nothing was published; staging
            // bitmaps and any torn journal are removed (recovery
            // GCs leftovers either way, §18).
            cleanup_delete_bitmaps(&staged, txid);
            let journal_path = root.join(".tx").join(format!("delete-{txid}"));
            let _ = std::fs::remove_file(&journal_path);
        }
        return Err(e);
    }

    // GC superseded bitmap files (best effort; §18 orphan GC is
    // the backstop). #676: guarded — never unlink a payload the
    // live pointer still names.
    gc_superseded_delete_bitmaps(&staged, txid);

    // Standalone DELETE maintains the PRIMARY KEY index by rebuilding
    // from the post-commit live rows. The bounded path rebuilt
    // inside the closure above, still under its delete guard
    // (#382 remainder (a)); this tail rebuild remains only for
    // the early-guard path (Raft/explicit shapes that still land
    // here), where the outer delete lock makes the re-acquire
    // reentrant (no cancel token: the delete is committed).
    // Keyed appends take that same guard across their PK check and
    // append, so a rebuild running without it could replace the
    // index with a scan snapshot that missed a concurrent append's
    // newly inserted key, letting a later INSERT duplicate that key.
    if maintain_pk_index && !fence_through_publish {
        let _pk_rebuild_lock = handle.delete_guard(None)?;
        delete_pause_before_pk_rebuild(table);
        super::super::keyed::rebuild_pk_index(engine, &handle);
    }
    Ok(delete_final_result(delete_returning_rows, total_newly))
}

/// Execute `DELETE` on an in-memory table (design §16).
///
/// The statement snapshot is a clone of the affected `MemColumn` vectors
/// taken under one brief read hold; the predicate is evaluated over the
/// clone with no lock held, so INSERT/COPY appends flow throughout. At
/// publish one write hold rechecks the structural-rewrite generation
/// (seal / ALTER / another DELETE moves it; appends do not), filters
/// `[0, snapshot_end)` out of the *current* columns and keeps the append
/// tail verbatim. A moved generation or a swapped table handle yields
/// `SchemaChanged` (40001, retryable) — never a silently half-done delete.
/// Replicated engines log one `DeleteCommit`; the apply path (followers
/// and WAL replay) runs the same filtered publish.
fn execute_delete_mem(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &ExecStats,
    maintain_pk_index: bool,
) -> Result<QueryResult> {
    use crate::partition::DeletedBitmap;
    use crate::sql::catalog::MemColumn;

    let mem = handle
        .mem_table_arc()
        .ok_or_else(|| Error::TypeError("internal: DELETE on a non-mem handle".into()))?;
    let cancel = stats.cancel_token();
    // Serialize DELETE vs DELETE; INSERT, COPY and SELECT never take it.
    let _delete_lock = handle.delete_guard(cancel)?;
    check_token(cancel)?;
    let schema_version = handle.schema_version();
    let layout_generation = handle.layout_generation();
    let designated = handle.designated_ts_index();

    let schema = handle.schema();
    let capture_cols = returning_columns(returning);
    let mut delete_returning_rows: Option<ResultSet> = None;
    let pruning = prune_from_where(where_expr, designated, dict, now_ns);
    if pruning.unknown_symbol {
        return delete_zero_result(engine, schema, returning, now_ns);
    }
    let dates: Vec<Date> = handle
        .list_dates()?
        .into_iter()
        .filter(|d| date_in_pruning(*d, &pruning))
        .collect();
    if dates.is_empty() {
        return delete_zero_result(engine, schema, returning, now_ns);
    }

    // Snapshot: clone under a brief read hold, pin the rewrite gen.
    let gen = mem.rewrite_generation();
    let snapshot = mem.clone_delete_snapshot(&dates);
    delete_pause_after_snapshot(cancel, table);
    check_token(cancel)?;

    let txid = crate::Engine::new_tx_id();
    let mut changes: Vec<(Date, usize, Vec<u8>)> = Vec::with_capacity(dates.len());
    let mut total_newly: u64 = 0;

    for date in &dates {
        let Some(cols) = snapshot.get(date) else {
            continue;
        };
        let snapshot_end = cols.first().map_or(0, MemColumn::len);
        if snapshot_end == 0 {
            continue; // §5.2: nothing visible to delete
        }
        check_token(cancel)?;

        // Whole-partition proof → empty bitmap (delete every row below
        // the snapshot), no vector evaluation needed (§5.5).
        if whole_partition_proof(where_expr, designated, *date, dict, now_ns) {
            changes.push((*date, snapshot_end, Vec::new()));
            total_newly += snapshot_end as u64;
            continue;
        }

        let source = PartitionSource::Mem {
            columns: cols,
            row_count: snapshot_end,
        };
        let mut bm = DeletedBitmap::new(snapshot_end);
        let mut newly = 0u64;
        let mut start = 0usize;
        while start < snapshot_end {
            check_token(cancel)?;
            let end = (start + CHUNK_ROWS).min(snapshot_end);
            let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
            for &idx in referenced_cols {
                let slice = source.column_slice(schema, idx)?;
                slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, start..end)));
            }
            let chunk = ChunkView {
                slices,
                len: end - start,
                deleted: None,
                base_row: start,
                dict,
                now_ns,
            };
            let tri = match where_expr {
                None => vec![1; end - start],
                Some(expr) => eval_tri_for_rows(expr, &chunk, &|_| true)?,
            };
            for (i, t) in tri.iter().enumerate() {
                if *t == 1 {
                    bm.set(start + i);
                    newly += 1;
                }
            }
            start = end;
        }
        if newly == 0 {
            continue;
        }
        total_newly += newly;
        changes.push((*date, snapshot_end, bm.as_bytes().to_vec()));
    }

    // Memory bound (RETURNING only), before any publish/log.
    check_delete_returning_limit(returning, total_newly)?;

    if total_newly == 0 {
        return delete_zero_result(engine, schema, returning, now_ns);
    }
    check_token(cancel)?;

    // Capture the deleted rows from the mem snapshot before the publish
    // physically filters them. Mem tables remove rows in place, so the
    // snapshot already excludes rows a prior DELETE removed: every set
    // bit is newly deleted by this statement (no predecessor bitmap).
    if !returning.is_empty() {
        let mut captured: Vec<ColumnData> =
            schema.iter().map(|d| empty_column_data(d.ty)).collect();
        for (date, snapshot_end, bitmap) in &changes {
            let Some(cols) = snapshot.get(date) else {
                continue;
            };
            let positions = if bitmap.is_empty() {
                (0..*snapshot_end).collect::<Vec<_>>()
            } else {
                let bm = DeletedBitmap::from_bytes(bitmap.clone(), *snapshot_end)?;
                (0..*snapshot_end)
                    .filter(|&p| bm.is_set(p))
                    .collect::<Vec<_>>()
            };
            if positions.is_empty() {
                continue;
            }
            check_token(cancel)?;
            let source = PartitionSource::Mem {
                columns: cols,
                row_count: *snapshot_end,
            };
            for &idx in &capture_cols {
                let slice = source.column_slice(schema, idx)?;
                extend_column_data(
                    &mut captured[idx],
                    &gather_column(Some(slice), &positions, schema[idx].ty),
                );
            }
        }
        delete_returning_rows = Some(returning_result(
            engine,
            schema,
            returning,
            &captured,
            total_newly as usize,
            now_ns,
        )?);
    }

    // Verify, inside the publish lock, that this handle is still the
    // catalog's table and that ALTER did not move the schema version.
    let verify = || -> Result<()> {
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, handle))
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during DELETE; retry the statement"
            )));
        }
        if handle.schema_version() != schema_version {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} is at schema version {} (expected {schema_version}); \
                 retry the statement",
                handle.schema_version()
            )));
        }
        if handle.layout_generation() != layout_generation {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} was truncated during DELETE; retry the statement"
            )));
        }
        Ok(())
    };

    // Replicated modes: one durable DeleteCommit is the marker; the
    // apply path (leader + followers + WAL replay) filters the columns.
    if engine.replication().is_some() {
        commit_delete_mem_replicated(
            engine,
            handle,
            table,
            &changes,
            txid,
            schema_version,
            now_ns,
            total_newly,
            cancel,
            verify,
        )?;
        return Ok(delete_final_result(delete_returning_rows, total_newly));
    }

    // Standalone: one generation-checked write hold publishes all dates.
    if mem.publish_delete(schema, Some(gen), 0, &changes, verify)? {
        #[cfg(feature = "server")]
        handle.publish_live_kind(crate::sql::subscription::TickKind::Delete, Vec::new());
        // Maintain the PK index under the delete lock (still held), for
        // the same reason as the disk standalone path above.
        if maintain_pk_index {
            delete_pause_before_pk_rebuild(table);
            super::super::keyed::rebuild_pk_index(engine, handle);
        }
        Ok(delete_final_result(delete_returning_rows, total_newly))
    } else {
        Err(Error::SchemaChanged(format!(
            "table {table:?} layout changed during DELETE (seal/DELETE raced \
             the scan); retry the statement"
        )))
    }
}

/// Replicated commit for a mem DELETE (design §16). Bitmaps ship
/// chunked off-gate (`DeleteBegin`/`DeleteChunk`), the snapshot's
/// generation and the catalog identity are rechecked under the
/// transport write gate, and only the small commit marker is logged
/// there; apply then filters the current columns under one write
/// hold, preserving any tail appended after each `snapshot_end`.
fn commit_delete_mem_replicated<F>(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    changes: &[(Date, usize, Vec<u8>)],
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    total_newly: u64,
    cancel: Option<&CancelToken>,
    mut verify: F,
) -> Result<QueryResult>
where
    F: FnMut() -> Result<()>,
{
    let mem = handle
        .mem_table_arc()
        .ok_or_else(|| Error::TypeError("internal: mem DELETE without a mem table".into()))?;
    let gen = mem.rewrite_generation();
    let partitions = delete_mem_partitions(changes);
    commit_delete_chunked(
        engine,
        table,
        txid,
        schema_version,
        now_ns,
        &partitions,
        Some(handle),
        None,
        cancel,
        || {
            verify()?;
            if gen != mem.rewrite_generation() {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} layout changed during DELETE; retry the statement"
                )));
            }
            Ok(())
        },
    )?;
    Ok(QueryResult::Command {
        tag: "DELETE".to_string(),
        rows_affected: total_newly,
    })
}

/// Successor bitmaps for a mem DELETE as log partitions (shared by the
/// legacy record builder and the chunked shipper).
fn delete_mem_partitions(
    changes: &[(Date, usize, Vec<u8>)],
) -> Vec<crate::repl::DeletePartitionCommit> {
    use crate::repl::DeletePartitionCommit;
    changes
        .iter()
        .map(|(date, snapshot_end, bitmap)| DeletePartitionCommit {
            date: *date,
            layout: crate::partition::LayoutDesc::default(),
            snapshot_end: *snapshot_end as u64,
            deleted_count: if bitmap.is_empty() {
                *snapshot_end as u64
            } else {
                // The bitmap was just built; popcount validates cheaply.
                crate::partition::DeletedBitmap::from_bytes(bitmap.clone(), *snapshot_end)
                    .map_or(0, |b| b.popcount() as u64)
            },
            bitmap: bitmap.clone(),
        })
        .collect()
}

/// Bitmap bytes per `pipeline_submit`/WAL record when shipping a
/// chunked DELETE off-gate: small enough that one frame's encode +
/// append stays sub-millisecond, large enough to keep record count
/// (and per-record fsync-wave waits) low.
const DELETE_SHIP_CHUNK_BYTES: usize = 32 * 1024;

/// RAII live-frontend registration for a chunked DELETE on this node:
/// the Raft orphan abort must never abort a delete whose statement is
/// still shipping chunks here.
struct DeleteFrontendGuard<'a> {
    engine: &'a crate::Engine,
    pub(super) txid: u64,
}
impl<'a> DeleteFrontendGuard<'a> {
    pub(super) fn new(engine: &'a crate::Engine, txid: u64) -> Self {
        engine.delete_frontend_register(txid);
        Self { engine, txid }
    }
}
impl Drop for DeleteFrontendGuard<'_> {
    fn drop(&mut self) {
        self.engine.delete_frontend_unregister(self.txid);
    }
}

/// Build the off-gate shipping sequence for a chunked DELETE:
/// `DeleteBegin`, then one `DeleteChunk` per 32 KiB bitmap slice
/// (whole-partition partitions ship no chunks). The commit marker is
/// built separately so it can be logged under the gate.
fn delete_ship_records(
    table: &str,
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    partitions: &[crate::repl::DeletePartitionCommit],
) -> (Vec<crate::repl::RecordKind>, crate::repl::RecordKind) {
    use crate::repl::{DeletePartitionMeta, RecordKind};
    let metas: Vec<DeletePartitionMeta> = partitions
        .iter()
        .map(|p| DeletePartitionMeta {
            date: p.date,
            layout: p.layout,
            snapshot_end: p.snapshot_end,
            deleted_count: p.deleted_count,
            bitmap_len: p.bitmap.len() as u64,
        })
        .collect();
    let mut records = vec![RecordKind::DeleteBegin {
        txid,
        table: table.to_string(),
        schema_version,
        now_ns,
        partitions: metas.clone(),
    }];
    for part in partitions {
        let mut offset = 0usize;
        while offset < part.bitmap.len() {
            let end = (offset + DELETE_SHIP_CHUNK_BYTES).min(part.bitmap.len());
            records.push(RecordKind::DeleteChunk {
                txid,
                date: part.date,
                offset: offset as u64,
                bytes: part.bitmap[offset..end].to_vec(),
            });
            offset = end;
        }
    }
    let marker = RecordKind::DeleteCommitMarker {
        txid,
        table: table.to_string(),
        schema_version,
        now_ns,
        partitions: metas,
    };
    (records, marker)
}

/// Ship Begin/Chunks on the manual pipeline WITHOUT holding the
/// barrier or the repl write lock: submit each record under the submit
/// lock (briefly), then finish (group-fsync wait + ordered apply)
/// off-lock, exactly like a pipelined INSERT. INSERTs keep flowing
/// between and during chunk finishes; the only locks taken are the
/// same short ones the INSERT path itself takes.
///
/// Returns `Ok(())` when every record applied locally. On a
/// submit-phase error (clean append failure or cancellation before a
/// record indexed) every already-submitted record is still finished
/// (applied) first — log order is sacred — and then a `DeleteAbort`
/// is shipped best-effort so followers drop staging; the original
/// error is returned. A finish failure is `OutcomeUnknown` (the node
/// is poisoned by the finish path) and no abort is shipped: the
/// retained records may still apply on restart.
fn ship_delete_records_manual(
    engine: &crate::Engine,
    txid: u64,
    records: Vec<crate::repl::RecordKind>,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    use crate::repl::RecordKind;
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    if !state.is_write_allowed() {
        return Err(state.read_only_error());
    }
    let wal = state
        .wal()
        .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
    let mut submitted: Vec<crate::repl::LogRecord> = Vec::with_capacity(records.len());
    let mut submit_err: Option<Error> = None;
    // Hold the submit lock across the WHOLE submit loop (dropped
    // before the finish loop below). A barrier takes the submit
    // lock and drains `in_flight` to zero; if it could interleave
    // between two submissions, this thread would block re-acquiring
    // the submit lock for the next chunk while already-submitted,
    // unfinished tickets — finishable only here — keep the drain
    // waiting: deadlock. Holding the lock throughout means a
    // barrier either runs before any ticket exists or after all are
    // submitted (and then finishes off-lock). The loop body never
    // waits on fsync (`append_no_wait`), so holding it costs
    // pipelined submissions only the appends' own latency.
    let _submit = lock_pipeline_submit_cancellable(&state, cancel)?;
    for kind in records {
        if let Err(e) = check_token(cancel) {
            submit_err = Some(e);
            break;
        }
        // Reserve an in-flight slot (empty specs) so barriers drain us
        // and the finish turn-wait sees the usual pipeline accounting.
        state.pipeline_reserve_slot();
        let prev_last = wal.last_seq();
        match wal.append_no_wait(kind, state.term()) {
            Ok(record) => {
                state.pipeline_note_submitted(record.seq);
                submitted.push(record);
            }
            Err(e) => {
                if wal.last_seq() == prev_last {
                    state.pipeline_rewind(&[]);
                    submit_err = Some(e);
                } else {
                    state.poison_apply(format!(
                        "chunked DELETE wal append failed ({e}) after indexing seq {}; \
                         record retained unapplied",
                        prev_last + 1
                    ));
                    state.pipeline_complete();
                    submit_err = Some(Error::OutcomeUnknown(format!(
                        "wal append failed ({e}); outcome unknown: record seq {} was \
                         indexed but not synced; node poisoned until restart",
                        prev_last + 1
                    )));
                }
                break;
            }
        }
    }
    // All tickets submitted: release the submit lock BEFORE finishing
    // (finishes take no submit lock — see the comment above — and a
    // barrier may now legitimately drain these tickets).
    drop(_submit);
    // Finish everything submitted, in order, whatever the submit phase
    // decided: their applies are ahead of any abort/marker in the log.
    let mut finish_err: Option<Error> = None;
    for record in submitted {
        if let Err(e) = engine.pipeline_finish_insert(record) {
            finish_err = Some(e);
            break;
        }
    }
    if let Some(e) = finish_err {
        return Err(e);
    }
    if let Some(e) = submit_err {
        // Ship the abort off-lock (cancellation no longer honoured:
        // followers must drop the staging this statement created).
        let _ = ship_delete_record_manual(engine, RecordKind::DeleteAbort { txid });
        return Err(e);
    }
    Ok(())
}

/// Submit + finish ONE manual-pipeline record (used for the abort and
/// by the shipper's error paths). Caller holds no locks.
fn ship_delete_record_manual(engine: &crate::Engine, kind: crate::repl::RecordKind) -> Result<u64> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let wal = state
        .wal()
        .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
    let record = {
        let _submit = state.pipeline_submit_lock();
        state.pipeline_reserve_slot();
        let prev_last = wal.last_seq();
        match wal.append_no_wait(kind, state.term()) {
            Ok(record) => {
                state.pipeline_note_submitted(record.seq);
                record
            }
            Err(e) => {
                if wal.last_seq() == prev_last {
                    state.pipeline_rewind(&[]);
                    return Err(e);
                }
                state.poison_apply(format!(
                    "wal append failed ({e}) after indexing seq {}",
                    prev_last + 1
                ));
                state.pipeline_complete();
                return Err(Error::OutcomeUnknown(format!(
                    "wal append failed ({e}); outcome unknown; node poisoned until restart"
                )));
            }
        }
    };
    engine.pipeline_finish_insert(record)
}

/// Ship Begin/Chunks through Raft WITHOUT holding the write gate,
/// as one Batch entry proposed under the pipeline submit lock
/// (briefly) and awaited commit+apply off-lock (see the inline note
/// below). On error a best-effort `DeleteAbort` is proposed so
/// every follower drops staging; the original error is returned.
#[cfg(feature = "server")]
fn ship_delete_records_raft(
    rt: &crate::repl::raft::RaftRuntime,
    txid: u64,
    records: Vec<crate::repl::RecordKind>,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    use crate::repl::RecordKind;
    // Ship Begin+Chunks as ONE Batch entry (one log commit): the
    // bitmap total is the same bytes the legacy single DeleteCommit
    // entry carried. Per-chunk proposals would expose concurrent
    // INSERTs to ~one commit round per 32 KiB slice for the whole
    // shipping window; a single entry confines the queueing to one
    // commit+apply, and SM apply of the slices is a fast staging
    // append with no publish until the marker.
    let ship_err = if let Err(e) = check_token(cancel) {
        Some(e)
    } else {
        let rx = {
            let _submit = rt.lock_pipeline_submit();
            rt.pipeline_submit(records)
        };
        match rx {
            Ok(rx) => rt.await_pipeline_reply(rx).err(),
            Err(e) => Some(e),
        }
    };
    if let Some(e) = ship_err {
        if let Ok(rx) = rt.pipeline_submit(vec![RecordKind::DeleteAbort { txid }]) {
            let _ = rt.await_pipeline_reply(rx);
        }
        return Err(e);
    }
    Ok(())
}

/// Chunked replicated DELETE commit shared by disk and mem tables:
/// ship Begin/Chunks off-gate, recheck under the gate/barrier, then
/// log ONLY the small marker there and await its commit+apply
/// off-gate. For mem tables the marker moment also seeds the
/// pipeline positional counters with the post-shrink physical
/// counts (`mem_handle`): the marker applies (and shrinks the mem
/// columns) ahead of any INSERT that reserved after the barrier
/// dropped but before the marker's finish applied, so those
/// reservations must name post-shrink `start_row` s, not stale
/// pre-shrink ones. A failed recheck/cancel after chunks shipped ships a
/// `DeleteAbort` (off-gate) and returns the recheck error — nothing
/// was published anywhere. A marker that indexed but failed to
/// confirm is `OutcomeUnknown`, never aborted (the marker is durable
/// and may apply on replay, exactly like the legacy single record).
fn commit_delete_chunked<F>(
    engine: &crate::Engine,
    table: &str,
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    partitions: &[crate::repl::DeletePartitionCommit],
    mem_handle: Option<&Arc<TableHandle>>,
    deferred_guard_handle: Option<&Arc<TableHandle>>,
    cancel: Option<&CancelToken>,
    mut recheck: F,
) -> Result<()>
where
    // FnMut (not FnOnce): the #520 marker loop re-runs the recheck
    // after each gate-free settle iteration.
    F: FnMut() -> Result<()>,
{
    use crate::repl::RecordKind;
    let _frontend = DeleteFrontendGuard::new(engine, txid);
    // Mem DELETE only: post-shrink positional seeds for the marker
    // moment. The marker's apply physically shrinks each mem
    // partition by its `deleted_count`, but the marker's
    // fsync/commit+apply finish runs OFF-lock, so a pipelined INSERT
    // reserving in that window would seed its `start_row` from the
    // still-unshrunk physical count and then LogGap-poison at apply
    // (the marker is ahead of it in log order and applies first).
    // Seeding the pipeline counters with the post-shrink counts at
    // marker-append time (barrier held, counters cleared) keeps
    // those reservations exact without holding the barrier through
    // the finish. Evaluated lazily at each marker site so the
    // physical counts are read under the barrier, after the drain.
    let post_shrink_seeds = || -> Vec<(Date, u64)> {
        match mem_handle {
            Some(handle) => partitions
                .iter()
                .filter_map(|p| {
                    handle
                        .physical_row_count_for_date(p.date)
                        .ok()
                        .map(|n| (p.date, (n as u64).saturating_sub(p.deleted_count)))
                })
                .collect(),
            None => Vec::new(),
        }
    };
    let (ship_records, marker) =
        delete_ship_records(table, txid, schema_version, now_ns, partitions);

    // #520: partitions whose layouts the marker fences. A layout job
    // (seal/vacuum/compress) scheduled by an earlier log record
    // flips its partition before this marker applies (apply waits
    // the job out), so the marker may only log once no such job is
    // in flight under the gate — the loop below drops the gate and
    // settles gate-free instead of waiting under it (the #496 /
    // explicit-tx shape). Without the fence a marker computed under
    // the old layout logs behind the seal and fences every node at
    // apply (`layout mismatch ... failed-stop`, #520) or poisons a
    // standalone leader's apply state (#521).
    let layout_table = engine
        .lookup_table(table)
        .map(|h| h.name().to_string())
        .unwrap_or_else(|_| table.to_string());
    let layout_dates: Vec<Date> = partitions.iter().map(|p| p.date).collect();
    let layout_targets: Vec<(String, Date)> = partitions
        .iter()
        .map(|p| (layout_table.clone(), p.date))
        .collect();

    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        ship_delete_records_raft(&rt, txid, ship_records, cancel)?;
        // Marker phase under the gate. Propose (submit only) under
        // gate+barrier, then await commit+apply off-gate so INSERTs
        // resume the moment the marker is in the log.
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        // Settle BEFORE the write gate/barrier (#382 round 8): the
        // snapshot settle only gathers jobs in flight now, and the
        // recheck immediately below (under gate+barrier) fences any
        // publish that lands in between — waiting here instead of
        // under the gate keeps INSERTs flowing during the settle
        // and honours cancellation, while the marker still logs
        // only against a settled layout. A settle error flows into
        // `marker_rx` so the shipped staging is aborted below.
        let marker_rx = loop {
            // Targeted gate-free settle first (seal/vacuum/compress
            // jobs for exactly these partitions, re-gathered; no lock
            // a publish needs is held across it), then the broad
            // snapshot settle, then gate+barrier+recheck below.
            if let Err(e) = settle_layout_partitions(engine, &layout_table, &layout_dates, cancel) {
                break Err(e);
            }
            match wait_layout_settled_cancellable(engine, cancel) {
                Err(e) => break Err(e),
                Ok(()) => {
                    let _gate = rt.lock_write_gate();
                    let _barrier =
                        rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
                    rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
                    match recheck() {
                        Ok(()) => match check_token(cancel) {
                            Ok(()) => {
                                // #520 fence: a layout job scheduled by
                                // an earlier record (applied through the
                                // barrier above) but still in flight
                                // would flip this partition's layout
                                // before the marker applies. Drop the
                                // gate and settle gate-free instead of
                                // logging a stale-layout marker.
                                if any_layout_inflight(engine, &layout_targets) {
                                    continue;
                                }
                                delete_fault_checkpoint(DELETE_FAULT_BEFORE_LOG)?;
                                let rx = rt.pipeline_submit(vec![marker])?;
                                for (date, post) in post_shrink_seeds() {
                                    rt.pipeline_seed_entry(table, date, post);
                                }
                                break Ok(rx);
                            }
                            Err(e) => break Err(e),
                        },
                        Err(e) => break Err(e),
                    }
                }
            }
        };
        let rx = match marker_rx {
            Ok(rx) => rx,
            Err(e) => {
                // Marker never indexed: abort the shipped staging.
                if let Ok(rx) = rt.pipeline_submit(vec![RecordKind::DeleteAbort { txid }]) {
                    let _ = rt.await_pipeline_reply(rx);
                }
                return Err(e);
            }
        };
        rt.await_pipeline_reply(rx)?;
        return Ok(());
    }

    // Manual WAL leader.
    ship_delete_records_manual(engine, txid, ship_records, cancel)?;
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let wal = state
        .wal()
        .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
    // Marker phase: settle BEFORE barrier + repl write lock
    // (#382 round 8, Raft twin above): the snapshot settle gathers
    // only jobs in flight now, and the recheck under barrier+repl
    // fences any publish landing in between, so the marker still
    // appends only against a settled layout while INSERTs keep
    // flowing during the settle. Barrier + repl write lock then
    // serialise the recheck with the marker append (no
    // seal/ALTER can move a descriptor between them). The append
    // itself is `append_no_wait`; the fsync wait + apply
    // (`pipeline_finish_insert`) run off-lock — except on keyed /
    // unique-indexed tables (#382 remainder (a)), where the
    // delete guard is held through the finish (apply flips +
    // PK rebuild) so a keyed append's PK check cannot interleave
    // (race B); presync/ship/settle still ran unguarded, and the
    // apply's own syncs are fanned per partition. A settle error
    // flows into `marker_record` so the shipped staging aborts.
    let hold_guard_through_finish = deferred_guard_handle.is_some_and(|h| {
        h.is_keyed()
            || engine
                .indexes_for_table(h.name())
                .iter()
                .any(|i| i.def.unique)
    });
    let mut finish_guard = None;
    let marker_record = loop {
        // Targeted gate-free settle first (see the Raft arm), then
        // the broad snapshot settle, then barrier+lock+recheck.
        if let Err(e) = settle_layout_partitions(engine, &layout_table, &layout_dates, cancel) {
            break Err(e);
        }
        match wait_layout_settled_cancellable(engine, cancel) {
            Err(e) => break Err(e),
            Ok(()) => {
                // advice-382b §3 (manual-WAL deferred path): the
                // delete guard is taken only for the marker window —
                // barrier + recheck + append (no fsyncs) — and drops
                // with this iteration (including on the #520 fence
                // `continue` below), before the fsync wait + apply in
                // `pipeline_finish_insert`. Ship and settle ran
                // unguarded.
                let _deferred_delete_guard = match deferred_guard_handle {
                    Some(h) => Some(h.delete_guard(cancel)?),
                    None => None,
                };
                let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
                let _lock = lock_repl_write_cancellable(engine, cancel)?;
                let precheck = (|| -> Result<()> {
                    recheck()?;
                    check_token(cancel)?;
                    delete_fault_checkpoint(DELETE_FAULT_BEFORE_LOG)?;
                    Ok(())
                })();
                match precheck {
                    Ok(()) => {
                        // #520 fence (Raft twin above): never append a
                        // stale-layout marker behind an in-flight
                        // layout publish for a fenced partition.
                        if any_layout_inflight(engine, &layout_targets) {
                            continue;
                        }
                        state.pipeline_reserve_slot();
                        let prev_last = wal.last_seq();
                        match wal.append_no_wait(marker, state.term()) {
                            Ok(record) => {
                                state.pipeline_note_submitted(record.seq);
                                for (date, post) in post_shrink_seeds() {
                                    state.pipeline_seed_entry(table, date, post);
                                }
                                // Move the guard out of the iteration
                                // when it must span the finish below;
                                // otherwise it drops with this iteration.
                                if hold_guard_through_finish {
                                    finish_guard = _deferred_delete_guard;
                                }
                                break Ok(Some(record));
                            }
                            Err(e) => {
                                if wal.last_seq() == prev_last {
                                    state.pipeline_rewind(&[]);
                                    break Err(e);
                                } else {
                                    state.poison_apply(format!(
                                        "DELETE marker wal append failed ({e}) after indexing seq {}",
                                        prev_last + 1
                                    ));
                                    state.pipeline_complete();
                                    break Err(Error::OutcomeUnknown(format!(
                                        "wal append failed ({e}); outcome unknown: marker seq {} \
                                 was indexed but not synced; node poisoned until restart",
                                        prev_last + 1
                                    )));
                                }
                            }
                        }
                    }
                    Err(e) => break Err(e),
                }
            }
        }
    };
    let record = match marker_record {
        Ok(Some(record)) => record,
        Ok(None) => {
            return Err(Error::Repl(
                "chunked DELETE marker vanished (internal)".into(),
            ));
        }
        Err(e) => {
            // Marker never indexed (recheck/cancel/clean append
            // failure): abort the shipped staging off-gate. An
            // OutcomeUnknown already indexed — never abort past it.
            if !matches!(e, Error::OutcomeUnknown(_)) {
                let _ = ship_delete_record_manual(engine, RecordKind::DeleteAbort { txid });
            }
            return Err(e);
        }
    };
    let seq = if hold_guard_through_finish {
        // Held across fsync wait + apply (flips + PK rebuild run
        // inside the finish's apply); dropped before the ack wait.
        let _hold = finish_guard;
        engine.pipeline_finish_insert(record)?
    } else {
        drop(finish_guard);
        engine.pipeline_finish_insert(record)?
    };
    engine.wait_ack_mode(seq)?;
    Ok(())
}

/// Best-effort removal of the bitmap files superseded by a committed
/// DELETE (recovery's orphan-GC is the backstop, §18 step 5).
/// #676: each unlink re-reads the live pointer under the partition
/// writer guard and is skipped while the pointer still names the
/// predecessor payload — the executing leader must never assume
/// its apply flipped the pointer (a skipped or not-yet-applied
/// commit leaves the predecessor live, and unlinking its bitmap
/// was the soak-316b node-3 corruption).
fn gc_superseded_delete_bitmaps(staged: &[StagedDelete], txid: u64) {
    for s in staged {
        if s.prev_had_bitmap {
            if let Some(prev_txid) = s.prev_txid {
                if prev_txid != txid {
                    crate::partition::remove_deleted_bitmap_if_unreferenced(
                        &s.part_root,
                        prev_txid,
                    );
                }
            }
        }
    }
}

/// Replicated (manual WAL or Raft) commit for a DELETE (design §§7–8).
/// The per-partition successor bitmaps were computed by the shared scan;
/// they ship chunked off-gate (`DeleteBegin`/`DeleteChunk`) and only the
/// small `DeleteCommitMarker` — the durable point of no return — is
/// logged under the transport write gate after the layout recheck, so
/// no seal/ALTER can move a descriptor between the check and the
/// marker (§8.2 step 4) while INSERTs flow throughout shipping.
/// #382 step 1 presync for the replicated DELETE commit, extracted
/// (advice-382b §3) so the deferred-guard path can run it BEFORE
/// taking the delete guard; the early-guard path calls it from
/// `commit_delete_replicated` exactly as before.
fn presync_delete_replicated(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    staged: &[StagedDelete],
) -> Result<()> {
    let _ = engine;
    for s in staged {
        handle.flush_disk_date(s.date)?;
    }
    // Partitions side by side: the guard hold must not grow with one
    // journal-commit wait per column file on a busy disk (#382).
    crate::partition::fan_out(
        crate::partition::PARTITION_WIDTH,
        staged.iter().collect(),
        |s: &StagedDelete| {
            crate::partition::presync_live_partition(
                &s.part_root,
                handle.schema(),
                &s.pointer.gen_name,
                &s.pointer.layout,
                s.pointer.snapshot_end,
            )
        },
    )?;
    #[cfg(any(test, feature = "fault-inject"))]
    crate::partition::run_post_presync_hook();
    Ok(())
}

fn commit_delete_replicated(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    staged: &[StagedDelete],
    txid: u64,
    schema_version: u64,
    layout_generation: u64,
    now_ns: i64,
    total_newly: u64,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    presync_delete_replicated(engine, handle, staged)?;
    commit_delete_replicated_after_presync(
        engine,
        handle,
        table,
        staged,
        txid,
        schema_version,
        layout_generation,
        now_ns,
        total_newly,
        cancel,
        None,
    )
}

fn commit_delete_replicated_after_presync(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    staged: &[StagedDelete],
    txid: u64,
    schema_version: u64,
    layout_generation: u64,
    now_ns: i64,
    total_newly: u64,
    cancel: Option<&CancelToken>,
    deferred_guard_handle: Option<&Arc<TableHandle>>,
) -> Result<QueryResult> {
    use crate::partition::{current_layout_desc, live_generation_name};
    use crate::repl::DeletePartitionCommit;

    // The layout/schema recheck is identical for both transports; the
    // caller holds whichever gate serialises layout events (Raft write
    // gate, or the manual repl write lock) while it runs.
    let recheck = || -> Result<()> {
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, handle))
            || handle.schema_version() != schema_version
            || handle.layout_generation() != layout_generation
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during DELETE; retry the statement"
            )));
        }
        for s in staged {
            if live_generation_name(&s.part_root) != s.pointer.gen_name
                || current_layout_desc(&s.part_root)? != s.pointer.layout
            {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed layout during DELETE \
                     (seal/ALTER raced the scan); retry the statement",
                    s.date
                )));
            }
            // A commit that landed since the scan would have its
            // tombstones undone by this bitmap.
            let current = crate::partition::DeletedPointer::read_from(&s.part_root)?;
            if current.map(|p| p.txid) != s.prev_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during DELETE; retry the statement",
                    s.date
                )));
            }
            // advice-382b race A (manual-WAL twin): a concurrent
            // UPDATE flip since the scan also fails the recheck.
            let current_upd = crate::partition::UpdatedPointer::read_from(&s.part_root)?;
            if current_upd.map(|p| p.txid) != s.prev_updated_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during DELETE; retry the statement",
                    s.date
                )));
            }
        }
        Ok(())
    };

    let partitions: Vec<DeletePartitionCommit> = staged
        .iter()
        .map(|s| DeletePartitionCommit {
            date: s.date,
            layout: s.pointer.layout,
            snapshot_end: s.pointer.snapshot_end,
            deleted_count: s.pointer.deleted_count,
            bitmap: s
                .bitmap
                .as_ref()
                .map(|b| b.as_bytes().to_vec())
                .unwrap_or_default(),
        })
        .collect();

    // Presync already ran (see presync_delete_replicated): on the
    // early-guard path under the caller's delete guard, on the
    // deferred path before it was taken. Shipping the bitmap chunks
    // and logging the marker happen afterwards; a layout change in
    // between is caught by the recheck inside the chunked commit
    // (and the watermark's generation/layout terms then simply do
    // not cover the retried statement). Followers never pre-sync:
    // they have no watermark and sync at apply as before.
    commit_delete_chunked(
        engine,
        table,
        txid,
        schema_version,
        now_ns,
        &partitions,
        None,
        deferred_guard_handle,
        cancel,
        recheck,
    )?;
    gc_superseded_delete_bitmaps(staged, txid);
    Ok(QueryResult::Command {
        tag: "DELETE".to_string(),
        rows_affected: total_newly,
    })
}

/// DELETE … USING execution: like [`execute_update_from`] but the
/// first matching source row wins per target row (PostgreSQL
/// behaviour) and the ordinary DELETE machinery applies the
/// identity WHERE.
#[allow(unused_assignments)] // _commit_guard release/reacquire around inner calls
pub(super) fn execute_delete_using(
    engine: &crate::Engine,
    table: &str,
    source_table: &str,
    where_expr: Option<&Expr>,
    returning: &[ProjectionItem],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let handle = engine.lookup_table(table)?;
    let schema = handle.schema().to_vec();
    let source_handle = engine.lookup_table(source_table)?;
    let cancel_owned = stats.cancel_token.clone();
    let cancel = cancel_owned.as_deref();
    let mut _delete_lock = Some(handle.delete_guard(cancel)?);
    // Both guards are held across the statement EXCEPT around inner
    // execute_delete calls: those wait for background seals to
    // settle, and a seal publish needs the commit guard — holding it
    // across would deadlock (seal publish <-> settle wait). The
    // delete guard is dropped around inner calls for the same
    // reason commit is (#382 round 15): held across the loop, its
    // watchdog-tracked hold spans every inner row's fsyncs and
    // grows linearly with matched rows (measured: probe blocked
    // 5.4 s at 100 rows, 58.6 s at 1,000 rows under a 5 ms fsync
    // shim). Statement-level writer serialization is unchanged —
    // the dispatch WriterUpdate lock (entry.rs) is held for the
    // whole statement either way — and a seal landing in the gap
    // surfaces from the inner statement's layout recheck (40001
    // before anything applied; 40003 once rows have landed, #688
    // F5). Atomicity contract (unchanged): per-row commits — rows
    // applied before an error stay committed; the statement is NOT
    // all-or-nothing.
    let mut _commit_guard = Some(handle.commit_guard_cancellable(cancel)?);
    let target_names: Vec<String> = schema.iter().map(|c| c.name.clone()).collect();
    let source_names: Vec<String> = source_handle
        .schema()
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let target_rows = super::super::keyed::scan_rows(engine, table, &target_names)?;
    let source_rows = super::super::keyed::scan_rows(engine, source_table, &source_names)?;
    let mut total: u64 = 0;
    let mut returning_rows: Vec<Vec<Value>> = Vec::new();
    for target_row in &target_rows {
        // #688 F5: see execute_update_from — after applied rows a
        // retry-safe failure reports 40003, never a retry code.
        check_token(cancel).map_err(|e| per_row_applied_failure(total, e))?;
        let mut matched = false;
        for source_row in &source_rows {
            let mut combined = target_row.clone();
            combined.extend(source_row.iter().cloned());
            let keep = match where_expr {
                None => true,
                Some(w) => {
                    let literal = super::super::keyed::substitute_excluded(w, 0, &combined);
                    eval_bool_literal_expr(&literal, dict, now_ns)
                        .map_err(|e| per_row_applied_failure(total, e))?
                }
            };
            if keep {
                matched = true;
                break;
            }
        }
        if !matched {
            continue;
        }
        let Some(id_where) = identity_where(&schema, &handle, target_row) else {
            continue;
        };
        let mut referenced_cols = BTreeSet::new();
        id_where.collect_columns(&mut referenced_cols);
        for item in returning {
            item.expr.collect_columns(&mut referenced_cols);
        }
        _commit_guard = None; // seal-settle deadlock — see decl comment
        _delete_lock = None; // per-row watchdog hold bound — see decl comment
        let result = execute_delete(
            engine,
            table,
            Some(&id_where),
            &referenced_cols,
            returning,
            dict,
            now_ns,
            stats,
            false,
        );
        // Guard reacquire failures count the just-applied row (#688
        // F5), as in execute_update_from.
        let mut guard_err: Option<Error> = None;
        match handle.delete_guard(cancel) {
            Ok(g) => _delete_lock = Some(g),
            Err(e) => guard_err = Some(e),
        }
        if guard_err.is_none() {
            match handle.commit_guard_cancellable(cancel) {
                Ok(g) => _commit_guard = Some(g),
                Err(e) => guard_err = Some(e),
            }
        }
        let result = match (guard_err, result) {
            (Some(ge), Ok(qr)) => {
                let (aff, _) =
                    rows_affected_and_rows(qr).map_err(|e| per_row_applied_failure(total, e))?;
                return Err(per_row_applied_failure(total + aff, ge));
            }
            (Some(ge), Err(_)) => return Err(per_row_applied_failure(total, ge)),
            (None, Err(e)) => return Err(per_row_applied_failure(total, e)),
            (None, Ok(qr)) => qr,
        };
        let (affected, rows) =
            rows_affected_and_rows(result).map_err(|e| per_row_applied_failure(total, e))?;
        total += affected;
        delete_using_pause_checkpoint(total);
        returning_rows.extend(rows);
    }
    // Rebuild once for the whole statement while the delete guard is
    // still held (inner execute_delete calls above skipped their own
    // rebuild): a concurrent keyed append can then neither interleave
    // with the scan nor have its key lost when the rebuilt set is
    // swapped in. Replicated deletes rebuild in apply instead.
    if !repl_wal_ready(engine).unwrap_or(false) {
        super::super::keyed::rebuild_pk_index(engine, &handle);
    }
    if returning.is_empty() {
        Ok(QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: total,
        })
    } else if returning_rows.is_empty() {
        delete_zero_result(engine, &schema, returning, now_ns)
    } else {
        merged_returning_result(returning, returning_rows)
    }
}

/// Whether `sel` names any tombstoned row of `source` (design
/// §10.2 gate): range selections popcount the overlapping bitmap
/// bytes; position selections test each named row. Selections that
/// miss every tombstone keep their fast path untouched.
pub(super) fn selection_intersects_deleted(
    source: &PartitionSource<'_>,
    sel: &SourceSelection,
) -> bool {
    let Some(state) = source.deleted_state() else {
        return false;
    };
    match sel {
        SourceSelection::Range(r) => state.any_deleted_in(r.clone()),
        SourceSelection::Ranges(rs) => rs.iter().any(|r| state.any_deleted_in(r.clone())),
        SourceSelection::Positions(ps) => ps.iter().any(|&p| state.is_deleted(p as usize)),
    }
}
