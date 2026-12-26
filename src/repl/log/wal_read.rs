use super::*;

impl Wal {
    pub fn read_at(&self, seq: u64) -> Result<Option<LogRecord>> {
        // Hold the lock across the file read, not just the index
        // lookup: a concurrent truncate_after (e.g. a Raft follower
        // healing a divergent tail) shortens segment files under the
        // lock, and a lock-free read_exact at the old offset would
        // fail with EOF ("failed to fill whole buffer") — which Raft
        // storage surfaces as a fatal error.
        let g = self.lock();
        let (seg_first, offset, total_len) = match g.index.get(seq) {
            Some(e) => (e.segment_first, e.offset, e.total_len),
            None => {
                if seq < g.first_seq || seq > g.last_seq {
                    return Ok(None);
                }
                return Err(Error::LogGap(format!("seq {seq} missing from wal index")));
            }
        };
        let path = g.dir.join(segment_name(seg_first));
        let mut file = File::open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; total_len as usize];
        file.read_exact(&mut buf)?;
        drop(g);
        decode_frame(&buf)
    }

    /// Raw stored frame bytes for seqs in `from_seq..=to_seq_inclusive`,
    /// present seqs only: stops at the first missing seq (like
    /// [`Self::read_from`]), and is empty when `from_seq` is outside the
    /// retained range. One file open per segment run and one span read
    /// per run (frames of a run are contiguous on disk, in seq order),
    /// instead of an open+seek+read per record in [`Self::read_at`].
    /// The WAL lock is held across the reads for the same
    /// truncate-race protection as `read_at`, so the bytes returned are
    /// exactly the frames the decode path would have decoded — callers
    /// that only need the payload bytes (Raft replication fetch, the
    /// manual streamer shipping frames verbatim) skip the
    /// decode+re-encode round trip entirely. Every frame's length and
    /// CRC32C are still validated here (the cheap part of
    /// `decode_frame`): a torn/bit-rotted frame indexed before a write
    /// failure must not ship verbatim to a follower, which would
    /// poison it on an undecodable record that the old per-record
    /// decode path simply refused. Payload decoding stays with the
    /// caller (`decode_frame`/`entry_to_record`).
    pub fn read_range_raw(&self, from_seq: u64, to_seq_inclusive: u64) -> Result<Vec<Vec<u8>>> {
        let g = self.lock();
        if from_seq > to_seq_inclusive {
            return Ok(Vec::new());
        }
        match g.index.get(from_seq) {
            Some(_) => {}
            None => {
                if from_seq < g.first_seq || from_seq > g.last_seq {
                    return Ok(Vec::new());
                }
                return Err(Error::LogGap(format!(
                    "seq {from_seq} missing from wal index"
                )));
            }
        }
        // Collect the contiguous present prefix, grouped into runs of
        // one segment in file order, walking the index cursor so each
        // record costs one length decode instead of a fresh segment
        // search plus a whole-block re-decode per record (#389).
        let mut runs: Vec<(u64, Vec<(u64, usize)>)> = Vec::new();
        let mut last_yielded: Option<u64> = None;
        for (seq, e) in g.index.cursor(from_seq, to_seq_inclusive) {
            let total_len = usize::try_from(e.total_len)
                .map_err(|_| corrupt(format!("seq {seq} frame length overflow")))?;
            match runs.last_mut() {
                Some((seg, items)) if *seg == e.segment_first => {
                    items.push((e.offset, total_len));
                }
                _ => runs.push((e.segment_first, vec![(e.offset, total_len)])),
            }
            last_yielded = Some(seq);
        }
        // The cursor stops at `to_seq_inclusive`, past the last seq,
        // or at a hole. Past the last seq is a normal stop; a hole
        // inside the retained range is the same LogGap `read_at`
        // raises. (The initial `get(from_seq)` above guarantees at
        // least the first record is present.)
        if let Some(last) = last_yielded {
            if last < to_seq_inclusive && last < g.last_seq {
                return Err(Error::LogGap(format!(
                    "seq {} missing from wal index",
                    last + 1
                )));
            }
        }
        let mut out: Vec<Vec<u8>> = Vec::new();
        for (seg_first, items) in &runs {
            // Span from the first frame's offset to the last frame's
            // end (frames are appended contiguously, so this is also
            // the sum of the run's frame lengths).
            let first_off = items[0].0;
            let (last_off, last_len) = items[items.len() - 1];
            let span_len = usize::try_from(last_off + last_len as u64 - first_off)
                .map_err(|_| corrupt("wal raw read span overflow"))?;
            let path = g.dir.join(segment_name(*seg_first));
            let mut file = File::open(&path)?;
            file.seek(SeekFrom::Start(first_off))?;
            let mut buf = vec![0u8; span_len];
            file.read_exact(&mut buf)?;
            for &(offset, len) in items {
                let rel = (offset - first_off) as usize;
                let frame = &buf[rel..rel + len];
                if !raw_frame_structurally_valid(frame) {
                    return Err(corrupt(format!(
                        "seq {} raw frame failed length/CRC validation",
                        from_seq + out.len() as u64
                    )));
                }
                out.push(frame.to_vec());
            }
        }
        Ok(out)
    }

    /// Visit every record with seq in `[from, to]` by reading each WAL
    /// segment once and decoding the indexed frames in place.
    ///
    /// `read_at` deliberately reopens the segment file per record so it
    /// never holds a stale handle across a concurrent truncate; that is
    /// correct for point reads but disastrous for a startup scan: a node
    /// whose WAL was never compacted can have tens of thousands of
    /// records in one segment (measured on a killed node: ~12.7k), and
    /// 12.7k `open`+`seek`+`read` calls took ~129 s on a loaded host —
    /// far past the harness' 40 s "did not listen" timeout. Here the WAL
    /// lock is held for the whole visit, so no truncate can race and a
    /// single `fs::read` per segment is equally safe and ~1000x fewer
    /// syscalls.
    pub fn for_each_in_range<F>(&self, from: u64, to: u64, mut visit: F) -> Result<()>
    where
        F: FnMut(LogRecord),
    {
        let g = self.lock();
        // Walk the index cursor (one length decode per record, one
        // segment search per segment) instead of a `get` per record,
        // and read each segment file once, as before (#389). A hole
        // or the end of the retained range stops the scan quietly,
        // exactly as the per-record `get` loop did.
        let mut cur_seg: Option<u64> = None;
        let mut path = PathBuf::new();
        let mut bytes: Vec<u8> = Vec::new();
        for (seq, entry) in g.index.cursor(from.max(g.first_seq), to) {
            if cur_seg != Some(entry.segment_first) {
                path = g.dir.join(segment_name(entry.segment_first));
                bytes = fs::read(&path)?;
                cur_seg = Some(entry.segment_first);
            }
            let start = entry.offset as usize;
            let end = start.saturating_add(entry.total_len as usize);
            if end > bytes.len() {
                return Err(corrupt(format!(
                    "wal segment {} truncated at seq {seq}",
                    path.display()
                )));
            }
            if let Some(rec) = decode_frame(&bytes[start..end])? {
                visit(rec);
            }
        }
        Ok(())
    }

    /// Records with seq in `(after, ..]` up to `max`, stopping at the first
    /// missing seq. `after = 0` reads from the first retained seq if the
    /// caller asks with `from_first` semantics handled by caller choice:
    /// pass `after = first_seq-1`.
    pub fn read_from(&self, after: u64, max: usize) -> Result<Vec<LogRecord>> {
        let mut out = Vec::new();
        let mut seq = after.saturating_add(1);
        loop {
            if out.len() >= max {
                break;
            }
            match self.read_at(seq)? {
                Some(r) => {
                    out.push(r);
                    seq += 1;
                }
                None => break,
            }
        }
        Ok(out)
    }

    pub fn read_range(&self, from_seq: u64, to_seq_inclusive: u64) -> Result<Vec<LogRecord>> {
        let mut out = Vec::new();
        let mut seq = from_seq;
        while seq <= to_seq_inclusive {
            match self.read_at(seq)? {
                Some(r) => {
                    out.push(r);
                    seq += 1;
                }
                None => {
                    return Err(Error::LogGap(format!(
                        "seq {seq} missing in range {from_seq}..={to_seq_inclusive}"
                    )))
                }
            }
        }
        Ok(out)
    }
}
