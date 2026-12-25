//! Compact in-memory index of the retained WAL records (issue #335).
//!
//! Every retained record used to own a `BTreeMap` entry (about 50 bytes of
//! heap), and with the default retention settings the WAL is never purged,
//! so the server's live heap grew with every write. The retained seqs are
//! always one contiguous range, a segment's frames are back to back and the
//! term changes only at elections, so the same lookups need only each
//! frame's length (a 1-3 byte varint) and one offset per `BLOCK` frames.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;

/// Records per block: a lookup decodes at most this many lengths.
const BLOCK: usize = 128;

// Test-only step counter (#389): counts the work a lookup does -- one per
// frame length decoded (`read_len`) plus, per segment search, an estimate
// of the BTreeMap depth searched. It lets a unit test assert that a
// sequential scan is linear in the number of records instead of timing
// wall-clock, which would be flaky on a loaded host. Compiled out of
// release builds entirely.
#[cfg(test)]
thread_local! {
    static INDEX_STEPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn bump_steps(n: u64) {
    INDEX_STEPS.with(|c| c.set(c.get().saturating_add(n)));
}

#[cfg(test)]
fn reset_steps() {
    INDEX_STEPS.with(|c| c.set(0));
}

#[cfg(test)]
fn step_count() -> u64 {
    INDEX_STEPS.with(|c| c.get())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexEntry {
    pub term: u64,
    /// Proposing leader node id from the frame (frame v3, #405).
    pub leader: u64,
    pub segment_first: u64,
    pub offset: u64,
    /// Including the 4-byte length prefix.
    pub total_len: u64,
}

#[derive(Debug)]
struct Block {
    /// Offset of the block's first frame.
    offset: u32,
    /// LEB128 frame lengths.
    lens: Vec<u8>,
}

/// Decode the length at `*at`, advancing past it.
fn read_len(lens: &[u8], at: &mut usize) -> u64 {
    #[cfg(test)]
    bump_steps(1);
    let (mut value, mut shift) = (0u64, 0);
    loop {
        let byte = lens[*at];
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return value;
        }
        shift += 7;
    }
}

/// The indexed records of one segment: seqs `base..base + len`.
#[derive(Debug)]
struct Run {
    base: u64,
    /// Every block but the last is full. The first `skip` records of the
    /// first block have been compacted away.
    blocks: VecDeque<Block>,
    skip: usize,
    len: usize,
    /// End of the last frame.
    end: u64,
}

impl Run {
    /// `(offset, total_len)` of record `i < len`.
    fn frame(&self, i: usize) -> (u64, u64) {
        let slot = self.skip + i;
        let block = &self.blocks[slot / BLOCK];
        let (mut offset, mut at) = (u64::from(block.offset), 0);
        for _ in 0..slot % BLOCK {
            offset += read_len(&block.lens, &mut at);
        }
        (offset, read_len(&block.lens, &mut at))
    }

    fn push(&mut self, offset: u32, mut total_len: u64) {
        self.end = u64::from(offset) + total_len;
        if (self.skip + self.len).is_multiple_of(BLOCK) {
            self.blocks.push_back(Block {
                offset,
                lens: Vec::new(),
            });
        }
        self.len += 1;
        let full = (self.skip + self.len).is_multiple_of(BLOCK);
        if let Some(block) = self.blocks.back_mut() {
            while total_len >= 0x80 {
                block.lens.push(total_len as u8 | 0x80);
                total_len >>= 7;
            }
            block.lens.push(total_len as u8);
            if full {
                block.lens.shrink_to_fit();
            }
        }
    }

    /// Keep the first `n` records (`0 < n`).
    fn truncate(&mut self, n: usize) {
        if n >= self.len {
            return;
        }
        self.end = self.frame(n).0;
        self.len = n;
        let slots = self.skip + n;
        self.blocks.truncate(slots.div_ceil(BLOCK));
        if let Some(block) = self.blocks.back_mut() {
            let mut at = 0;
            for _ in 0..=(slots - 1) % BLOCK {
                read_len(&block.lens, &mut at);
            }
            block.lens.truncate(at);
        }
    }

    /// Drop the first `n` records (`n < len`).
    fn drop_front(&mut self, n: usize) {
        self.base += n as u64;
        self.len -= n;
        self.skip += n;
        while self.skip >= BLOCK {
            self.blocks.pop_front();
            self.skip -= BLOCK;
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct WalIndex {
    /// Keyed by the segment's first seq (its file name).
    runs: BTreeMap<u64, Run>,
    /// `(first seq of the run, term, leader)`, ascending.
    terms: Vec<(u64, u64, u64)>,
}

impl WalIndex {
    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    fn last_seq(&self) -> Option<u64> {
        self.runs
            .values()
            .next_back()
            .map(|r| r.base + r.len as u64 - 1)
    }

    /// Append the record following the last indexed one. Returns `false`
    /// (index unchanged) if `seq` does not follow it, the frame does not
    /// follow the previous one in its segment, or the offset does not fit;
    /// the WAL never does any of these.
    pub fn push(&mut self, seq: u64, e: IndexEntry) -> bool {
        if self.last_seq().is_some_and(|last| seq != last + 1) {
            return false;
        }
        let Ok(offset) = u32::try_from(e.offset) else {
            return false;
        };
        let run = self.runs.entry(e.segment_first).or_insert_with(|| Run {
            base: seq,
            blocks: VecDeque::new(),
            skip: 0,
            len: 0,
            end: e.offset,
        });
        if run.end != e.offset {
            return false;
        }
        run.push(offset, e.total_len);
        if self
            .terms
            .last()
            .is_none_or(|&(_, t, l)| t != e.term || l != e.leader)
        {
            self.terms.push((seq, e.term, e.leader));
        }
        true
    }

    /// Would [`Self::push`] accept this entry, without mutating the
    /// index? Mirrors `push`'s checks exactly, so the WAL can refuse an
    /// append *before* writing its frame instead of discovering after
    /// the write that the record cannot be indexed (#389).
    pub(crate) fn can_push(&self, seq: u64, e: IndexEntry) -> bool {
        if self.last_seq().is_some_and(|last| seq != last + 1) {
            return false;
        }
        if u32::try_from(e.offset).is_err() {
            return false;
        }
        match self.runs.get(&e.segment_first) {
            Some(run) => run.end == e.offset,
            None => true,
        }
    }

    /// The run containing `seq`, found in O(log #runs): the last run
    /// whose segment starts at or before `seq` (runs partition the
    /// retained seqs in order, and `segment_first <= base` for every
    /// run). The last run is checked first because recent records are
    /// the hot reads.
    fn locate(&self, seq: u64) -> Option<(u64, &Run)> {
        #[cfg(test)]
        self.bump_search();
        if let Some((&segment_first, run)) = self.runs.iter().next_back() {
            if seq >= run.base {
                return (seq - run.base < run.len as u64).then_some((segment_first, run));
            }
        }
        let (&segment_first, run) = self.runs.range(..=seq).next_back()?;
        (seq >= run.base && seq - run.base < run.len as u64).then_some((segment_first, run))
    }

    /// One counted segment search: the depth of the runs tree, as a
    /// stand-in for the O(log #runs) nodes a search actually visits.
    #[cfg(test)]
    fn bump_search(&self) {
        let n = self.runs.len() as u64;
        if n > 0 {
            bump_steps(n.ilog2() as u64 + 1);
        }
    }

    pub fn get(&self, seq: u64) -> Option<IndexEntry> {
        let (segment_first, run) = self.locate(seq)?;
        let i = usize::try_from(seq - run.base).ok()?;
        let (offset, total_len) = run.frame(i);
        let t = self.terms.partition_point(|&(start, _, _)| start <= seq);
        let &(_, term, leader) = self.terms.get(t.checked_sub(1)?)?;
        Some(IndexEntry {
            term,
            leader,
            segment_first,
            offset,
            total_len,
        })
    }

    /// A cursor over the present entries with seq in `from..=to`,
    /// starting at the first present seq >= `from` (so a `from` below
    /// the retained range, or in a purged gap, seeks forward to the
    /// next retained record). Stepping is O(1) amortized per record --
    /// one length decoded per record, one tree search per segment --
    /// where repeated [`Self::get`] calls re-search the segment tree
    /// and re-decode up to a whole block per record (#389).
    pub fn cursor(&self, from: u64, to: u64) -> WalCursor<'_> {
        let mut cursor = WalCursor {
            index: self,
            run: None,
            segment_first: 0,
            run_end: 0,
            seq: from,
            end: to,
            offset: 0,
            total_len: 0,
            block_idx: 0,
            byte_pos: 0,
            slot_in_block: 0,
            term_idx: 0,
            done: true,
        };
        if from > to || self.runs.is_empty() {
            return cursor;
        }
        #[cfg(test)]
        self.bump_search();
        // The run containing `from`, the next run after it, or the
        // first run when `from` precedes every segment.
        let found = match self.runs.range(..=from).next_back() {
            Some((&segment_first, run)) if from < run.base + run.len as u64 => {
                Some((segment_first, run, from.max(run.base)))
            }
            Some((&segment_first, _)) => {
                #[cfg(test)]
                self.bump_search();
                self.runs
                    .range((Bound::Excluded(segment_first), Bound::Unbounded))
                    .next()
                    .map(|(&f, r)| (f, r, r.base))
            }
            None => self.runs.iter().next().map(|(&f, r)| (f, r, r.base)),
        };
        let Some((segment_first, run, start)) = found else {
            return cursor;
        };
        if start > to || run.len == 0 {
            return cursor;
        }
        let term_idx = match self.terms.partition_point(|&(s, _, _)| s <= start) {
            0 => return cursor,
            t => t - 1,
        };
        let i = usize::try_from(start - run.base).unwrap_or(usize::MAX);
        if i >= run.len {
            return cursor;
        }
        cursor.seek_in_run(segment_first, run, i);
        cursor.seq = start;
        cursor.term_idx = term_idx;
        cursor.done = false;
        cursor
    }

    /// Forget every record after `seq`.
    pub fn truncate_after(&mut self, seq: u64) {
        self.runs.retain(|_, r| r.base <= seq);
        if let Some(r) = self.runs.values_mut().next_back() {
            r.truncate(usize::try_from(seq - r.base + 1).unwrap_or(usize::MAX));
        }
        if self.runs.is_empty() {
            self.terms.clear();
        } else {
            self.terms.retain(|&(start, _, _)| start <= seq);
        }
    }

    /// Forget every record before `seq`.
    pub fn remove_before(&mut self, seq: u64) {
        self.runs.retain(|_, r| r.base + r.len as u64 > seq);
        let Some(r) = self.runs.values_mut().next() else {
            self.terms.clear();
            return;
        };
        if r.base < seq {
            r.drop_front((seq - r.base) as usize);
        }
        let first = r.base;
        let covering = self.terms.partition_point(|&(start, _, _)| start <= first);
        self.terms.drain(..covering.saturating_sub(1));
    }

    pub fn clear(&mut self) {
        self.runs.clear();
        self.terms.clear();
    }

    /// Heap bytes held for the frame lengths and terms.
    #[cfg(test)]
    fn heap_bytes(&self) -> usize {
        self.runs
            .values()
            .map(|r| {
                r.blocks.capacity() * std::mem::size_of::<Block>()
                    + r.blocks.iter().map(|b| b.lens.capacity()).sum::<usize>()
            })
            .sum::<usize>()
            + self.terms.capacity() * 16
    }
}

/// Sequential scan over a [`WalIndex`] (see [`WalIndex::cursor`]).
/// Holds the position inside the current run's block of lengths, so
/// each step decodes exactly one length instead of re-decoding the
/// block from its start. The index is borrowed for the cursor's
/// lifetime, so it cannot change under the scan.
#[derive(Debug)]
pub(crate) struct WalCursor<'a> {
    index: &'a WalIndex,
    run: Option<&'a Run>,
    segment_first: u64,
    /// Exclusive end seq of the current run.
    run_end: u64,
    /// Next seq to yield.
    seq: u64,
    /// Last seq to yield (inclusive).
    end: u64,
    /// Offset and length of `seq`'s frame.
    offset: u64,
    total_len: u64,
    block_idx: usize,
    /// Byte position in the block's lengths just past `seq`'s length.
    byte_pos: usize,
    slot_in_block: usize,
    term_idx: usize,
    done: bool,
}

impl<'a> WalCursor<'a> {
    /// Position at record `i` of `run`, decoding the lengths before it
    /// in its block (at most `BLOCK - 1`, once per seek).
    fn seek_in_run(&mut self, segment_first: u64, run: &'a Run, i: usize) {
        let slot = run.skip + i;
        let block_idx = slot / BLOCK;
        let slot_in_block = slot % BLOCK;
        let block = &run.blocks[block_idx];
        let mut offset = u64::from(block.offset);
        let mut at = 0;
        for _ in 0..slot_in_block {
            offset += read_len(&block.lens, &mut at);
        }
        self.segment_first = segment_first;
        self.run = Some(run);
        self.run_end = run.base + run.len as u64;
        self.offset = offset;
        self.total_len = read_len(&block.lens, &mut at);
        self.block_idx = block_idx;
        self.byte_pos = at;
        self.slot_in_block = slot_in_block;
    }
}

impl Iterator for WalCursor<'_> {
    type Item = (u64, IndexEntry);

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let run = self.run?;
        while self.term_idx + 1 < self.index.terms.len()
            && self.index.terms[self.term_idx + 1].0 <= self.seq
        {
            self.term_idx += 1;
        }
        let entry = IndexEntry {
            term: self.index.terms[self.term_idx].1,
            leader: self.index.terms[self.term_idx].2,
            segment_first: self.segment_first,
            offset: self.offset,
            total_len: self.total_len,
        };
        let seq = self.seq;
        if seq == u64::MAX {
            self.done = true;
            return Some((seq, entry));
        }
        self.seq += 1;
        if self.seq > self.end {
            self.done = true;
            return Some((seq, entry));
        }
        if self.seq == self.run_end {
            // Cross into the next run: one tree search per segment,
            // not per record. A missing or non-contiguous next run
            // is a hole, which stops the scan (callers that must
            // distinguish a hole from the end compare against the
            // last retained seq, as `read_range_raw` does).
            let index: &WalIndex = self.index;
            #[cfg(test)]
            index.bump_search();
            match index
                .runs
                .range((Bound::Excluded(self.segment_first), Bound::Unbounded))
                .next()
            {
                Some((&segment_first, next_run))
                    if next_run.base == self.seq && next_run.len > 0 =>
                {
                    self.seek_in_run(segment_first, next_run, 0);
                }
                _ => {
                    self.done = true;
                }
            }
        } else {
            self.offset += self.total_len;
            if self.slot_in_block + 1 == BLOCK {
                self.block_idx += 1;
                self.slot_in_block = 0;
                self.byte_pos = 0;
                self.offset = u64::from(run.blocks[self.block_idx].offset);
            } else {
                self.slot_in_block += 1;
            }
            self.total_len = read_len(&run.blocks[self.block_idx].lens, &mut self.byte_pos);
        }
        Some((seq, entry))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pre-#335 index, as the reference.
    type Model = BTreeMap<u64, IndexEntry>;

    fn check(index: &WalIndex, model: &Model, upto: u64) {
        assert_eq!(index.is_empty(), model.is_empty());
        for seq in 0..=upto {
            assert_eq!(index.get(seq), model.get(&seq).copied(), "seq {seq}");
        }
        // The sequential cursor must yield exactly the model's present
        // entries up to `upto`, in order, seeking past any purged
        // prefix (a cursor from 0 starts at the first retained seq).
        let via_cursor: Vec<(u64, IndexEntry)> = index.cursor(0, upto).collect();
        let want: Vec<(u64, IndexEntry)> = model
            .iter()
            .filter(|(&seq, _)| seq <= upto)
            .map(|(&seq, &e)| (seq, e))
            .collect();
        assert_eq!(via_cursor, want, "cursor up to {upto}");
    }

    #[test]
    fn matches_map_index_under_random_append_truncate_compact() {
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let (mut index, mut model) = (WalIndex::default(), Model::new());
        let (mut seq, mut term, mut segment, mut offset) = (1u64, 1u64, 1u64, 0u64);
        for step in 0..400 {
            match next(10) {
                0 => {
                    let cut = seq.saturating_sub(1 + next(3000));
                    index.truncate_after(cut);
                    model.retain(|&k, _| k <= cut);
                    seq = cut + 1;
                    // The WAL resumes inside the kept segment, or starts anew.
                    match model.values().next_back() {
                        Some(e) => (segment, offset) = (e.segment_first, e.offset + e.total_len),
                        None => (segment, offset) = (seq, 0),
                    }
                }
                1 => {
                    let cut = seq.saturating_sub(next(5000));
                    index.remove_before(cut);
                    model.retain(|&k, _| k >= cut);
                    if model.is_empty() {
                        (segment, offset) = (seq, 0);
                    }
                }
                2 => term += 1,
                3 => (segment, offset) = (seq, 0),
                4 if step % 50 == 0 => {
                    index.clear();
                    model.clear();
                    (segment, offset) = (seq, 0);
                }
                _ => {
                    for _ in 0..next(1500) {
                        let e = IndexEntry {
                            term,
                            leader: term,
                            segment_first: segment,
                            offset,
                            // Mostly short frames, some with 3-byte lengths.
                            total_len: 25 + next(200) + next(50) / 49 * 40_000,
                        };
                        assert!(index.push(seq, e));
                        model.insert(seq, e);
                        offset += e.total_len;
                        seq += 1;
                    }
                }
            }
            if step % 20 == 0 {
                check(&index, &model, seq + 2);
            }
        }
        check(&index, &model, seq + 2);
    }

    #[test]
    fn refuses_a_gap_and_stays_compact() {
        let mut index = WalIndex::default();
        let n = 100_000u64;
        for seq in 1..=n {
            let e = IndexEntry {
                term: 7,
                leader: 3,
                segment_first: 1,
                offset: (seq - 1) * 64,
                total_len: 64,
            };
            assert!(index.push(seq, e));
        }
        let gap = IndexEntry {
            term: 7,
            leader: 3,
            segment_first: 1,
            offset: n * 64,
            total_len: 64,
        };
        assert!(!index.push(n + 2, gap));
        assert!(index.get(n + 2).is_none());
        let per_record = index.heap_bytes() as f64 / n as f64;
        assert!(per_record < 2.0, "{per_record} bytes per record");
    }

    /// Append `count` records at `seq..seq + count` in `segment` at
    /// file offset `*offset`, with frame lengths cycling through
    /// `lens` (1-, 2- and 3-byte varints) at `term`, mirroring them
    /// into `model`.
    #[allow(clippy::too_many_arguments)]
    fn append_records(
        index: &mut WalIndex,
        model: &mut Model,
        seq: &mut u64,
        offset: &mut u64,
        segment: u64,
        term: u64,
        count: u64,
        lens: &[u64],
    ) {
        for k in 0..count {
            let e = IndexEntry {
                term,
                leader: term,
                segment_first: segment,
                offset: *offset,
                total_len: lens[(k as usize) % lens.len()],
            };
            assert!(index.can_push(*seq, e), "can_push seq {}", *seq);
            assert!(index.push(*seq, e), "push seq {}", *seq);
            model.insert(*seq, e);
            *offset += e.total_len;
            *seq += 1;
        }
    }

    #[test]
    fn cursor_matches_model_across_blocks_segments_terms_and_compaction() {
        let lens = [30, 300, 20_000];
        let (mut index, mut model) = (WalIndex::default(), Model::new());
        let mut seq = 1u64;
        // Segment 1: crosses several 128-record blocks. Segment 2
        // takes a term change mid-segment partway through segment 3.
        let mut off = 0;
        append_records(&mut index, &mut model, &mut seq, &mut off, 1, 1, 300, &lens);
        let mut off = 0;
        append_records(
            &mut index, &mut model, &mut seq, &mut off, 301, 1, 130, &lens,
        );
        let mut off = 0;
        append_records(
            &mut index, &mut model, &mut seq, &mut off, 431, 9, 200, &lens,
        );
        append_records(
            &mut index, &mut model, &mut seq, &mut off, 431, 10, 60, &lens,
        );
        check(&index, &model, seq + 2);

        // Purge a prefix ending mid-block inside segment 1 (skip > 0),
        // then a whole segment and mid-block in the next.
        index.remove_before(150);
        model.retain(|&k, _| k >= 150);
        check(&index, &model, seq + 2);
        index.remove_before(305);
        model.retain(|&k, _| k >= 305);
        check(&index, &model, seq + 2);

        // Sub-ranges: seek inside blocks, across segment boundaries,
        // past the end, inverted, and starting before the retained
        // range (seeks forward to the first retained seq).
        let want: Vec<(u64, IndexEntry)> = model.range(400..=500).map(|(&s, &e)| (s, e)).collect();
        let got: Vec<(u64, IndexEntry)> = index.cursor(400, 500).collect();
        assert_eq!(got, want);
        assert_eq!(index.cursor(500, 400).count(), 0);
        assert_eq!(index.cursor(seq, seq + 100).count(), 0);
        let first = *model.keys().next().unwrap();
        let got: Vec<(u64, IndexEntry)> = index.cursor(1, first + 3).collect();
        assert_eq!(got.len(), 4);
        assert_eq!(got[0].0, first);

        // Truncate mid-block, then resume with a conflicting term in
        // the same segment at the truncated offset.
        index.truncate_after(500);
        model.retain(|&k, _| k <= 500);
        let mut off = model[&500].offset + model[&500].total_len;
        seq = 501;
        append_records(
            &mut index, &mut model, &mut seq, &mut off, 431, 11, 150, &lens,
        );
        check(&index, &model, seq + 2);
    }

    /// #389 regression guard, by step counting rather than wall time:
    /// a sequential scan over many segments must decode O(1) lengths
    /// per record (the cursor), and a point lookup of an old record
    /// must not walk every segment (the pre-#389 `get` scanned runs
    /// linearly and re-decoded up to a block per record). On the old
    /// algorithm this same workload counts millions of steps.
    #[test]
    fn cursor_and_segment_search_steps_are_not_quadratic() {
        const SEGMENTS: u64 = 256;
        const PER_SEGMENT: u64 = 256;
        const TOTAL: u64 = SEGMENTS * PER_SEGMENT;
        let (mut index, mut model) = (WalIndex::default(), Model::new());
        let mut seq = 1u64;
        for s in 0..SEGMENTS {
            let mut off = 0;
            append_records(
                &mut index,
                &mut model,
                &mut seq,
                &mut off,
                s * PER_SEGMENT + 1,
                3,
                PER_SEGMENT,
                &[64],
            );
        }
        assert_eq!(seq, TOTAL + 1);

        reset_steps();
        let mut n = 0u64;
        for (got_seq, e) in index.cursor(1, TOTAL) {
            assert_eq!(Some(&e), model.get(&got_seq), "seq {got_seq}");
            assert_eq!(got_seq, n + 1);
            n += 1;
        }
        let cursor_steps = step_count();
        println!("cursor scan N={n} steps={cursor_steps}");
        assert_eq!(n, TOTAL);
        // One length per record, plus one tree search per segment;
        // the old per-record `get` re-decoded ~64 lengths and scanned
        // ~128 runs per record on this shape (~4M steps).
        assert!(
            cursor_steps < TOTAL + SEGMENTS * 64 + BLOCK as u64 * 2,
            "cursor steps {cursor_steps} for N={n} records"
        );

        reset_steps();
        for s in 0..SEGMENTS {
            let first = s * PER_SEGMENT + 1;
            let e = index.get(first).expect("segment start indexed");
            assert_eq!(e.segment_first, first);
            assert_eq!(e.offset, 0);
        }
        let get_steps = step_count();
        println!("point gets at segment starts N={SEGMENTS} steps={get_steps}");
        assert!(
            get_steps < SEGMENTS * 32,
            "point-get steps {get_steps} for N={SEGMENTS} segments"
        );
    }
}
