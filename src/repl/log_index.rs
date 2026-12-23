//! Compact in-memory index of the retained WAL records (issue #335).
//!
//! Every retained record used to own a `BTreeMap` entry (about 50 bytes of
//! heap), and with the default retention settings the WAL is never purged,
//! so the server's live heap grew with every write. The retained seqs are
//! always one contiguous range, a segment's frames are back to back and the
//! term changes only at elections, so the same lookups need only each
//! frame's length (a 1-3 byte varint) and one offset per `BLOCK` frames.

use std::collections::{BTreeMap, VecDeque};

/// Records per block: a lookup decodes at most this many lengths.
const BLOCK: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexEntry {
    pub term: u64,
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
    /// `(first seq of the run, term)`, ascending.
    terms: Vec<(u64, u64)>,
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
        if self.terms.last().is_none_or(|&(_, t)| t != e.term) {
            self.terms.push((seq, e.term));
        }
        true
    }

    pub fn get(&self, seq: u64) -> Option<IndexEntry> {
        // Recent records (the hot reads) live in the last run.
        let (&segment_first, run) = match self.runs.iter().next_back() {
            Some((f, r)) if seq >= r.base => (f, r),
            _ => self.runs.iter().rev().find(|(_, r)| r.base <= seq)?,
        };
        let i = usize::try_from(seq - run.base).ok()?;
        if i >= run.len {
            return None;
        }
        let (offset, total_len) = run.frame(i);
        let t = self.terms.partition_point(|&(start, _)| start <= seq);
        Some(IndexEntry {
            term: self.terms.get(t.checked_sub(1)?)?.1,
            segment_first,
            offset,
            total_len,
        })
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
            self.terms.retain(|&(start, _)| start <= seq);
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
        let covering = self.terms.partition_point(|&(start, _)| start <= first);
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
                segment_first: 1,
                offset: (seq - 1) * 64,
                total_len: 64,
            };
            assert!(index.push(seq, e));
        }
        let gap = IndexEntry {
            term: 7,
            segment_first: 1,
            offset: n * 64,
            total_len: 64,
        };
        assert!(!index.push(n + 2, gap));
        assert!(index.get(n + 2).is_none());
        let per_record = index.heap_bytes() as f64 / n as f64;
        assert!(per_record < 2.0, "{per_record} bytes per record");
    }
}
