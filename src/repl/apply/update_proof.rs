//! Fused explainer + position-shift proof for degenerate 0/0 update
//! layouts (#485 round 2), split out of `core.rs` so the apply hot
//! path keeps its base code layout (boot-speed limit, #485 round 2).

use super::super::record::RecordKind;

use super::core::OVERLAY_SCAN_CHUNK;

use crate::types::Date;

/// Published epoch when `kind` (a non-Batch entry) is one of the
/// explainer arms pinning `live` as the successor publish for an
/// update recorded under `expected` (#474; see
/// wal_update_superseded). Vacuum arm: `source_desc.epoch + 1`.
/// Seal arm: `live.epoch` (the arm already requires it). Compress
/// arm: `expected_desc.epoch` (== `live.epoch` by the arm).
fn update_explainer_published_epoch(
    kind: &RecordKind,
    table: &str,
    date: Date,
    expected: &crate::partition::LayoutDesc,
    live: &crate::partition::LayoutDesc,
) -> Option<u64> {
    match kind {
        RecordKind::VacuumPartition {
            table: t,
            date: d,
            source_desc,
            updated_txid,
            post_body_rows,
            post_parted_crc,
            ..
        } => {
            // `updated_txid` names only the LAST update the vacuum
            // fenced; several disjoint UPDATE batches may precede
            // one vacuum, so the identity pin is "some live update
            // was fenced" and the content proof at the call site
            // ties THIS txid's values.
            (t == table
                && *d == date
                && updated_txid.is_some()
                && source_desc == expected
                && (*post_body_rows == 0 || live.body_rows == *post_body_rows)
                && (*post_parted_crc == 0 || live.parted_crc == *post_parted_crc))
                .then_some(source_desc.epoch.saturating_add(1))
        }
        RecordKind::SealPartition {
            table: t,
            date: d,
            target_rows,
            expected_epoch,
        } => (t == table
            && *d == date
            && *expected_epoch == Some(live.epoch)
            && *target_rows == Some(live.body_rows))
        .then_some(live.epoch),
        RecordKind::CompressPartition {
            table: t,
            date: d,
            expected_desc,
            ..
        } => {
            // The compress record's expected post-state pins
            // `live` exactly; an intervening close/seal bump
            // between the UPDATE and the COMPRESS means the
            // recorded source need not be the expected layout.
            (t == table
                && *d == date
                && expected_desc == live
                && expected_desc.body_rows == expected.body_rows
                && expected_desc.parted_crc == expected.parted_crc)
                .then_some(expected_desc.epoch)
        }
        _ => None,
    }
}

/// Fused explainer + position-shift scan for degenerate 0/0
/// layouts (#485 round 2): one tail pass decides both whether a
/// later WAL record explains `live` (the wal_update_superseded
/// arms) and whether any later vacuum for (`table`, `date`) can
/// have shifted a patched position. On a 0/0 layout (unsealed:
/// `body_rows`/`parted_crc` are the zero sentinel on both sides)
/// the descriptor pins cannot tie a recorded patch position to
/// the same physical row in the live body, so the content check
/// alone proves only value coincidence at whatever survivor now
/// sits there. The only order-preserving publish that can land
/// back on a 0/0 descriptor while shifting positions is a
/// VACUUM that removes tombstoned rows: a compress refuses a
/// live tombstone, and a seal/close-seal publishes a non-zero
/// `body_rows` that already fails the caller's rows equality.
///
/// Position binding uses the vacuum record's `deleted_min_pos`
/// (lowest tombstoned position in the fenced bitmap, computed at
/// log time): a patched position `p` moves iff some removed
/// tombstone sits at or below the row's current position, which
/// — patched rows only ever move left, and only via removals
/// below them — is equivalent to some later vacuum carrying
/// `deleted_min_pos <= max(patches.positions)`. A vacuum whose
/// lowest tombstone lies strictly above every patched position
/// (review P1) therefore does not fence. `deleted_count > 0`
/// with no recorded minimum (legacy frame) fails closed.
///
/// Early stop: epochs increase by exactly one per publish, so
/// once an explainer has been seen and a publish for this
/// partition has reached `live.epoch`, the live generation is
/// fully accounted for — later records cannot have landed in it
/// (a landed publish would carry a higher epoch than `live`), so
/// the scan stops instead of decoding the whole tail. A publish
/// kind whose epoch this scan does not model (close, alter,
/// repair, rename, legacy seal) disables the early stop.
/// Fail closed on a purged gap or undecodable retained frame.
///
/// `#[inline(never)]` (the wal_vacuum_chain_explains precedent):
/// this runs only on the superseded-replay arm; inlining it into
/// the apply path bloats that function and shifts hot boot-path
/// code layout.
#[inline(never)]
pub(super) fn wal_update_superseded_unshifted(
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    expected: &crate::partition::LayoutDesc,
    live: &crate::partition::LayoutDesc,
    max_patch_pos: Option<u64>,
    record_seq: u64,
) -> bool {
    #[derive(Default)]
    struct Scan {
        explainer_found: bool,
        reached_live_epoch: bool,
        epoch_unknown: bool,
    }
    impl Scan {
        /// Step one record kind. Returns `true` when this record
        /// alone defeats the proof (a shifting vacuum).
        fn step(
            &mut self,
            kind: &RecordKind,
            table: &str,
            date: Date,
            expected: &crate::partition::LayoutDesc,
            live: &crate::partition::LayoutDesc,
            max_patch_pos: Option<u64>,
        ) -> bool {
            match kind {
                RecordKind::Batch { entries } => entries
                    .iter()
                    .any(|e| self.step(e, table, date, expected, live, max_patch_pos)),
                RecordKind::VacuumPartition {
                    table: t,
                    date: d,
                    source_desc,
                    deleted_count,
                    deleted_min_pos,
                    ..
                } if *t == table && *d == date => {
                    if *deleted_count > 0 {
                        if let Some(max_pos) = max_patch_pos {
                            match deleted_min_pos {
                                Some(min_pos) if *min_pos > max_pos => {}
                                _ => return true,
                            }
                        }
                    }
                    if update_explainer_published_epoch(kind, table, date, expected, live).is_some()
                    {
                        self.explainer_found = true;
                    }
                    if source_desc.epoch.saturating_add(1) == live.epoch {
                        self.reached_live_epoch = true;
                    }
                    false
                }
                RecordKind::SealPartition {
                    table: t,
                    date: d,
                    expected_epoch,
                    ..
                } if *t == table && *d == date => {
                    if update_explainer_published_epoch(kind, table, date, expected, live).is_some()
                    {
                        self.explainer_found = true;
                    }
                    match expected_epoch {
                        Some(e) if *e == live.epoch => self.reached_live_epoch = true,
                        Some(_) => {}
                        None => self.epoch_unknown = true,
                    }
                    false
                }
                RecordKind::CompressPartition {
                    table: t,
                    date: d,
                    expected_desc,
                    ..
                } if *t == table && *d == date => {
                    if update_explainer_published_epoch(kind, table, date, expected, live).is_some()
                    {
                        self.explainer_found = true;
                    }
                    if expected_desc.epoch == live.epoch {
                        self.reached_live_epoch = true;
                    }
                    false
                }
                RecordKind::ClosePartition { table: t, date: d } if *t == table && *d == date => {
                    self.epoch_unknown = true;
                    false
                }
                RecordKind::AlterTable { table: t, .. } if *t == table => {
                    self.epoch_unknown = true;
                    false
                }
                RecordKind::RepairPartitions { table: t, .. } if *t == table => {
                    self.epoch_unknown = true;
                    false
                }
                RecordKind::RenameTable { old_name, .. } if *old_name == table => {
                    self.epoch_unknown = true;
                    false
                }
                _ => false,
            }
        }
        fn done(&self) -> bool {
            self.explainer_found && self.reached_live_epoch && !self.epoch_unknown
        }
    }
    let last = wal.last_seq();
    if last <= record_seq {
        return false;
    }
    let mut lo = (record_seq + 1).max(wal.first_seq());
    if lo != record_seq + 1 {
        return false;
    }
    let mut scan = Scan::default();
    while lo <= last {
        let hi = (lo + OVERLAY_SCAN_CHUNK - 1).min(last);
        match wal.read_range_raw(lo, hi) {
            Ok(frames) => {
                let covered = lo + frames.len() as u64;
                for frame in &frames {
                    match crate::repl::log::decode_frame_bytes(frame) {
                        Ok(Some(rec)) => {
                            if scan.step(&rec.kind, table, date, expected, live, max_patch_pos) {
                                return false;
                            }
                            if scan.done() {
                                return true;
                            }
                        }
                        Ok(None) => {}
                        Err(_) => return false,
                    }
                }
                if covered <= hi {
                    for seq in covered..=hi {
                        match wal.read_at(seq) {
                            Ok(Some(rec)) => {
                                if scan.step(&rec.kind, table, date, expected, live, max_patch_pos)
                                {
                                    return false;
                                }
                                if scan.done() {
                                    return true;
                                }
                            }
                            _ => return false,
                        }
                    }
                }
            }
            Err(_) => {
                for seq in lo..=hi {
                    match wal.read_at(seq) {
                        Ok(Some(rec)) => {
                            if scan.step(&rec.kind, table, date, expected, live, max_patch_pos) {
                                return false;
                            }
                            if scan.done() {
                                return true;
                            }
                        }
                        _ => return false,
                    }
                }
            }
        }
        lo = hi + 1;
    }
    scan.explainer_found
}
