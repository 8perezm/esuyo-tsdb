//! Latched record-job failures (#404 F4, #490).
//!
//! A logged `SealPartition` / `VacuumPartition` / `CompressPartition`
//! record whose background job settled FAILED is a publish this node
//! does not have. That state is terminal for the running process:
//!
//! * the error stays visible (`settled_error`) even when a later job
//!   replaces the slot's done signal;
//! * the record's seal-watermark clamp stays held, so retention keeps
//!   its redo;
//! * later records for the same partition are refused instead of
//!   applying over the unpublished one;
//! * PITR and online backup refuse.
//!
//! Only replacing the in-memory state clears it: reopening the engine
//! (restart replay redoes the record) or installing a snapshot.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use crate::error::{Error, Result};
use crate::repl::record::RecordKind;
use crate::types::Date;

/// Prefix of the snapshot refusal. The Raft builder matches it to
/// defer the build (a snapshot-build error fail-stops the core).
pub(crate) const SNAPSHOT_REFUSED: &str = "snapshot refused: unpublished record";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Worker {
    Seal,
    Vacuum,
    Compress,
}

impl Worker {
    fn name(self) -> &'static str {
        match self {
            Worker::Seal => "seal",
            Worker::Vacuum => "vacuum",
            Worker::Compress => "compress",
        }
    }
}

struct Latch {
    engine_root: PathBuf,
    part_root: PathBuf,
    date: Date,
    seq: u64,
    worker: Worker,
    kind: std::io::ErrorKind,
    msg: String,
}

impl Latch {
    fn under(&self, root: &Path) -> bool {
        self.engine_root == root || self.part_root.starts_with(root)
    }

    fn table(&self) -> &str {
        self.part_root
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
    }

    fn refusal(&self) -> Error {
        Error::Io(std::io::Error::new(
            self.kind,
            format!(
                "refused: {} record seq {} for {} at {} is unpublished (its background job \
                 failed: {:?}: {}); restart the node to replay it",
                self.worker.name(),
                self.seq,
                self.table(),
                self.date,
                self.kind,
                self.msg
            ),
        ))
    }
}

static LATCHES: Mutex<Vec<Latch>> = Mutex::new(Vec::new());
/// Length of `LATCHES`: the apply path pays one load while it is zero.
static COUNT: AtomicUsize = AtomicUsize::new(0);

fn latches() -> std::sync::MutexGuard<'static, Vec<Latch>> {
    LATCHES.lock().unwrap_or_else(|e| e.into_inner())
}

/// Latch the failure of the job that record `seq` scheduled. Call
/// BEFORE marking the job's done signal, so no barrier waiter can
/// wake and miss it. No-op for `seq == 0` (standalone jobs).
pub(crate) fn latch(
    worker: Worker,
    engine_root: PathBuf,
    part_root: &Path,
    date: Date,
    seq: u64,
    err: &(std::io::ErrorKind, String),
) {
    if seq == 0 {
        return;
    }
    crate::log_line!(
        "[repl] bg {} job for {} at {} (record seq {seq}) settled FAILED: {:?}:{}; latched \
         until restart: retention clamp held, later records for this partition, backup and \
         point-in-time recovery refused",
        worker.name(),
        part_root.display(),
        date,
        err.0,
        err.1,
    );
    {
        let mut all = latches();
        all.push(Latch {
            engine_root,
            part_root: part_root.to_path_buf(),
            date,
            seq,
            worker,
            kind: err.0,
            msg: err.1.clone(),
        });
        COUNT.store(all.len(), Ordering::SeqCst);
    }
    // Ensure the clamp: this failed job already registered its
    // own share (#492 counted clamp), which simply never releases.
    // `ensure` (not a second registration) also covers the case
    // where no share remains (e.g. an early release raced ahead of
    // the latch on a panic path): the seq goes back on the clamp.
    crate::bg_seal::ensure_seal_pending_for(part_root, seq);
}

/// Whether a latched failure pins `seq` for the engine holding
/// `part_root`: its clamp must not be released. #498 round 2: a
/// tiered partition's root lives under its TIER root (a sibling
/// of the engine data root), so the engine-root prefix alone
/// misses it and the clamp would release over a publish this
/// node provably does not have; the latch stores the exact
/// partition root, which also matches.
pub(crate) fn holds_seq(part_root: &Path, seq: u64) -> bool {
    COUNT.load(Ordering::SeqCst) != 0
        && latches().iter().any(|l| {
            l.seq == seq && (part_root == l.part_root || part_root.starts_with(&l.engine_root))
        })
}

/// First latched error under `root`, optionally of one worker only.
pub(crate) fn error(root: &Path, worker: Option<Worker>) -> Option<String> {
    if COUNT.load(Ordering::SeqCst) == 0 {
        return None;
    }
    latches()
        .iter()
        .find(|l| l.under(root) && worker.is_none_or(|w| w == l.worker))
        .map(|l| format!("{:?}: {}", l.kind, l.msg))
}

/// Refuse `kind`, at log position `seq` (`u64::MAX` = not logged
/// yet), when it touches a partition with a latched failure from an
/// earlier record.
pub(crate) fn refuse_record(root: &Path, kind: &RecordKind, seq: u64) -> Result<()> {
    if COUNT.load(Ordering::SeqCst) == 0 {
        return Ok(());
    }
    if let RecordKind::Batch { entries } = kind {
        for entry in entries {
            refuse_record(root, entry, seq)?;
        }
        return Ok(());
    }
    let mut targets = Vec::new();
    if crate::repl::apply::collect_apply_barrier_targets(kind, &mut targets) {
        return refuse_targets(root, &targets, seq);
    }
    // Schema records and the rest name tables, not partitions.
    let mut names = Vec::new();
    crate::repl::apply::record_table_names(kind, &mut names);
    match latches()
        .iter()
        .find(|l| seq > l.seq && l.under(root) && names.contains(&l.table()))
    {
        Some(l) => Err(l.refusal()),
        None => Ok(()),
    }
}

/// [`refuse_record`] for an explicit partition list.
pub(crate) fn refuse_targets(root: &Path, targets: &[(String, Date)], seq: u64) -> Result<()> {
    if COUNT.load(Ordering::SeqCst) == 0 {
        return Ok(());
    }
    match latches().iter().find(|l| {
        seq > l.seq
            && l.under(root)
            && targets
                .iter()
                .any(|(table, date)| *date == l.date && table == l.table())
    }) {
        Some(l) => Err(l.refusal()),
        None => Ok(()),
    }
}

/// The engine at `root` is being (re)opened or its tree replaced:
/// drop its latches and the failed slots, so replay schedules the
/// records again.
pub(crate) fn forget(root: &Path) {
    if COUNT.load(Ordering::SeqCst) == 0 {
        return;
    }
    let dropped: Vec<Latch> = {
        let mut all = latches();
        let (gone, keep) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|l| l.under(root));
        *all = keep;
        COUNT.store(all.len(), Ordering::SeqCst);
        gone
    };
    for l in dropped {
        match l.worker {
            Worker::Seal => crate::bg_seal::forget_slot(&l.part_root, l.date),
            Worker::Vacuum => crate::bg_vacuum::forget_slot(&l.part_root, l.date),
            Worker::Compress => crate::bg_compress::forget_slot(&l.part_root, l.date),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #498 round 2: `holds_seq` keyed only on the engine (hot)
    /// root, so a latched failure for a TIERED partition — whose
    /// root lives under the warm tier root, a sibling of the data
    /// root — did not hold its clamp: `note_seal_published_for`
    /// released it and a checkpoint could certify past a publish
    /// this node provably does not have. The latch stores the
    /// exact partition root; matching it must hold the seq.
    #[test]
    fn holds_seq_matches_tiered_part_root_498() {
        let engine_root = PathBuf::from("/tmp/esuyo-latch498/engine");
        let warm_part = PathBuf::from("/tmp/esuyo-latch498/warm/2026.11.10/trades");
        let other_part = PathBuf::from("/tmp/esuyo-latch498/warm/2026.11.10/other");
        let date = Date::new(2026, 11, 10).expect("date");
        let err = (std::io::ErrorKind::Other, "planted failure".to_string());
        latch(
            Worker::Seal,
            engine_root.clone(),
            &warm_part,
            date,
            77001,
            &err,
        );
        assert!(
            holds_seq(&warm_part, 77001),
            "#498: latched tiered partition must hold its seq"
        );
        assert!(
            !holds_seq(&other_part, 77001),
            "a sibling partition must not inherit the latch"
        );
        assert!(
            !holds_seq(&warm_part, 77002),
            "a different seq must not be held"
        );
        // Hot-root partitions keep holding by engine prefix.
        let hot_part = engine_root.join("2026.11.10").join("trades");
        latch(
            Worker::Vacuum,
            engine_root.clone(),
            &hot_part,
            date,
            77003,
            &err,
        );
        assert!(holds_seq(&hot_part, 77003), "hot partition holds by prefix");
        forget(&engine_root);
        assert!(!holds_seq(&warm_part, 77001), "forget drops the latch");
        eprintln!("LATCH498_CASES N=5 case=tiered_holds_seq");
    }
}
