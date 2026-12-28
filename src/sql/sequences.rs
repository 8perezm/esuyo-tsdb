//! Leader-side serial sequence allocation (design the numeric-types design notes §10).
//!
//! A serial column's `ColumnDefault::NextVal(seq_id)` is materialised into a
//! concrete value on the leader *before* rows are built. The allocator keeps
//! one durable high-water mark per sequence — the next value never handed
//! out — and a live in-memory block of values. Block sizes adapt per
//! sequence: they start at `SEQ_BLOCK` and double on each reservation up
//! to `SEQ_BLOCK_MAX`, so the steady-state `.seq` fsync (temp + fsync +
//! rename + dir sync) runs at most once per `SEQ_BLOCK_MAX` values handed
//! out instead of once per `SEQ_BLOCK` — the fixed 1024 block cost ~27%
//! of serial INSERT throughput against plain integer INSERT (N8 gate).
//! Reserving a block advances the high-water, persists it before the
//! first value is returned, and records it as pending.
//! The leader's locked log+apply path drains the pending high-water into the
//! *same* batch as the rows that consume the block: no direct `wal.append`
//! from here (which would sit outside the repl write lock and could
//! interleave with a failed write's tail truncation). Apply/replay is
//! absolute max-set and persists `.seq` on every observer, so a replica
//! promoted after a restart cannot reissue ids; gaps are expected (D7/D8).
//!
//! The durable file is engine-global (`<root>/.seq`) rather than per-table:
//! this engine stores a table across many date-partition directories, so a
//! single atomically-rewritten file is the faithful adaptation of the
//! design's "`<table_root>/.seq`". It is a plain file at the root (like
//! `<table>.cluster`), so whole-root snapshots carry it and table discovery
//! (which only scans subdirectories) never treats it as a table.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::error::{Error, Result};
use crate::types::ColumnType;

/// Initial block size for leader-side sequence allocation (decision D7;
/// see the module doc for the adaptive growth to [`SEQ_BLOCK_MAX`]).
pub(crate) const SEQ_BLOCK: i64 = 1024;

/// Steady-state ceiling for adaptive sequence blocks. Once a sequence's
/// blocks reach this size the `.seq` persist before hand-out costs one
/// fsync per 64K values — negligible against the WAL group-commit cost
/// every statement already pays — while gaps after a crash stay bounded
/// by the same 64K (accepted per D7/D8).
pub(crate) const SEQ_BLOCK_MAX: i64 = 64 * 1024;

/// The session id used by callers that have no session concept (the plain
/// `Engine::execute` entry points). pgwire gives every connection its own id.
pub(crate) const DEFAULT_SESSION_ID: u64 = 0;

/// Bound the per-session `currval` state. pgwire assigns a fresh session id
/// to every connection, so without a cap a server that sees many short-lived
/// clients accumulates one entry per connection forever (design §10.6 keeps
/// `currval` session-local; a disconnected session can never query it again).
/// The cap is far above any realistic number of concurrent sessions, so a
/// live session's `currval` is never evicted; only long-gone ones are.
const CURRVAL_SESSION_CAP: usize = 4096;

thread_local! {
    /// Session id of the statement currently executing on this thread. Set
    /// and restored by `Engine::execute_in_session` around the whole
    /// statement, so serial-default allocations (which happen deep inside
    /// the ingest builder) land in the same session's `currval` slot as
    /// explicit `nextval(...)` calls. Statements run on their own thread
    /// (pgwire's blocking wrapper / one thread per client in tests); rayon
    /// workers never allocate — sequence calls are evaluated while planning.
    static CURRENT_SESSION: Cell<u64> = const { Cell::new(DEFAULT_SESSION_ID) };
}

/// Install `session_id` as this thread's currval owner until the returned
/// guard is dropped (restoring the previous id).
pub(crate) fn enter_session(session_id: u64) -> SessionGuard {
    let previous = CURRENT_SESSION.with(|c| c.replace(session_id));
    SessionGuard(previous)
}

pub(crate) struct SessionGuard(u64);

impl Drop for SessionGuard {
    fn drop(&mut self) {
        CURRENT_SESSION.with(|c| c.set(self.0));
    }
}

pub(crate) fn current_session_id() -> u64 {
    CURRENT_SESSION.with(|c| c.get())
}

/// One sequence operation waiting to be logged by the leader's locked
/// log+apply path. `Alloc` is absolute max-set on apply; `SetVal` is an
/// absolute set replayed in log order (design §10.6, decision D8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SeqOp {
    Alloc {
        seq_id: u64,
        high_water: i64,
    },
    SetVal {
        seq_id: u64,
        value: i64,
        is_called: bool,
    },
}

impl SeqOp {
    pub(crate) fn into_record(self) -> crate::repl::record::RecordKind {
        match self {
            SeqOp::Alloc { seq_id, high_water } => {
                crate::repl::record::RecordKind::SeqAlloc { seq_id, high_water }
            }
            SeqOp::SetVal {
                seq_id,
                value,
                is_called,
            } => crate::repl::record::RecordKind::SeqSetVal {
                seq_id,
                value,
                is_called,
            },
        }
    }
}

/// Per-sequence allocator state. `next` is the durable high-water (the next
/// never-allocated value); `blocks` is the leader's live `[cursor, hi)` range.
#[derive(Default)]
struct SequenceState {
    next: BTreeMap<u64, i64>,
    blocks: BTreeMap<u64, (i64, i64)>,
    /// Next block size per sequence (adaptive growth, see module doc).
    /// Absent = start at `SEQ_BLOCK`.
    block_sizes: BTreeMap<u64, i64>,
    /// Operations reserved but not yet carried by a logged WAL record.
    /// Drained by the leader's locked log+apply path in call order into the
    /// same batch as the rows that consume the block, so a direct
    /// `wal.append` outside the lock is never needed (review #4) and a
    /// `setval` cannot be reordered past a concurrent `nextval`.
    pending: Vec<SeqOp>,
    /// Last value each session obtained via `nextval` (explicit call or a
    /// serial column default), keyed `(session_id, seq_id)`. This is the
    /// session-local `currval` of design §10.6. Bounded by
    /// [`CURRVAL_SESSION_CAP`]: entries are FIFO-evicted by first use so a
    /// connection-churn soak cannot grow this without limit.
    currvals: BTreeMap<u64, BTreeMap<u64, i64>>,
    /// Session ids in order of first `nextval` use, for LRU eviction above.
    currval_order: VecDeque<u64>,
    /// Most recent `nextval` result per session as `(seq_id, raw value)`
    /// — the session-local state behind `lastval()` (design §10.6).
    /// Bounded alongside `currvals` (same eviction), and cleared with
    /// it by `DISCARD ALL` / `DISCARD SEQUENCES`.
    lastvals: BTreeMap<u64, (u64, i64)>,
    /// Sequences whose maximum value has already been handed out. The
    /// high-water of an exhausted BIGINT sequence is `i64::MAX`, which
    /// is indistinguishable from "MAX still available" without this
    /// flag; it is persisted as a third `.seq` field so a restart can
    /// never reissue the final value.
    exhausted: BTreeSet<u64>,
    /// `.seq` may be behind `next` because a write of it failed.
    dirty: bool,
}

/// The engine's sequence allocator. Shared by the ingest builder (which
/// materialises defaults) and by WAL apply/replay (which observes committed
/// high-water marks with max-set semantics).
pub(crate) struct SequenceAllocator {
    state: Mutex<SequenceState>,
    /// Data root for `.seq` persistence. `None` for in-memory engines.
    root: Option<PathBuf>,
    /// Test-only diagnostics: number of `wal.append` calls made directly
    /// by `next_value` (outside the leader's locked log+apply path). Always
    /// zero now; kept to pin the invariant (review issue 4).
    #[cfg(any(test, feature = "fault-inject"))]
    direct_wal_appends: std::sync::atomic::AtomicU64,
}

impl SequenceAllocator {
    pub(crate) fn new(root: Option<PathBuf>) -> Self {
        SequenceAllocator {
            state: Mutex::new(SequenceState::default()),
            root,
            #[cfg(any(test, feature = "fault-inject"))]
            direct_wal_appends: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Load durable high-water marks from `<root>/.seq` at open. Missing or
    /// empty file means no sequence has allocated yet. A malformed line is a
    /// hard error at open (never silently reset to 1, which could reuse).
    pub(crate) fn load(&self) -> Result<()> {
        let Some(root) = &self.root else {
            return Ok(());
        };
        let path = seq_file_path(root);
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(Error::Io(e)),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let (id, rest) = line.split_once('\t').ok_or_else(|| {
                Error::InvalidSchemaFile(format!(".seq: malformed line {line:?}"))
            })?;
            let id: u64 = id
                .parse()
                .map_err(|_| Error::InvalidSchemaFile(format!(".seq: bad id in {line:?}")))?;
            let mut parts = rest.split('\t');
            let hi_s = parts.next().unwrap_or("");
            let hi: i64 = hi_s.parse().map_err(|_| {
                Error::InvalidSchemaFile(format!(".seq: bad high-water in {line:?}"))
            })?;
            if hi < 1 {
                return Err(Error::InvalidSchemaFile(format!(
                    ".seq: non-positive high-water in {line:?}"
                )));
            }
            // Optional third field: `1` means the sequence's maximum has
            // been handed out (only reachable for a BIGINT sequence).
            if parts.next() == Some("1") {
                guard.exhausted.insert(id);
            }
            guard
                .next
                .entry(id)
                .and_modify(|v| *v = (*v).max(hi))
                .or_insert(hi);
        }
        // A reload (notably after a snapshot root swap) must not keep
        // handing out values from a block reserved against the old tree:
        // every live block's ceiling is at or below its durable high-water.
        let SequenceState {
            next,
            blocks,
            block_sizes,
            pending,
            currvals,
            currval_order,
            lastvals,
            ..
        } = &mut *guard;
        block_sizes.clear();
        pending.clear();
        // A reopened/resnapshotted engine has no live sessions, so no
        // `currval` is defined until this session calls `nextval` again.
        currvals.clear();
        currval_order.clear();
        lastvals.clear();
        blocks.retain(|id, v| next.get(id).is_none_or(|&n| v.1 > n));
        Ok(())
    }

    /// Type-specific maximum value for a serial column (design §10.5).
    fn type_max(ty: ColumnType) -> Result<i64> {
        match ty {
            ColumnType::Short => Ok(i16::MAX as i64),
            ColumnType::Int => Ok(i32::MAX as i64),
            ColumnType::Long => Ok(i64::MAX),
            other => Err(Error::Unsupported(format!(
                "serial default on non-integer column type {other}"
            ))),
        }
    }

    /// Allocate the next value for `seq_id`. On a fresh block: advance the
    /// durable high-water, persist `.seq`, and record the high-water as
    /// pending — the leader's locked log+apply path drains it into the same
    /// batch as the rows that consume the block (review issue 4). No WAL
    /// append happens here: a direct append would be outside the repl write
    /// lock, could interleave with a failed write's tail truncation, and
    /// would leave a record `applied_seq` does not yet cover.
    pub(crate) fn next_value(&self, seq_id: u64, ty: ColumnType) -> Result<i64> {
        let max = Self::type_max(ty)?;
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let hi_now = guard.next.get(&seq_id).copied().unwrap_or(1);
        if hi_now > max || guard.exhausted.contains(&seq_id) {
            return Err(Error::Overflow(format!(
                "nextval: reached maximum value for sequence {seq_id}"
            )));
        }
        let cursor_now = guard.blocks.get(&seq_id).map(|(c, _)| *c).unwrap_or(hi_now);
        let block_hi = guard.blocks.get(&seq_id).map(|(_, h)| *h).unwrap_or(hi_now);
        if cursor_now >= block_hi {
            // Reserve [hi_now, hi_now + size), clamped to the type's
            // maximum. A block never hands out a value above `max`.
            // Sizes double per reservation up to `SEQ_BLOCK_MAX`
            // (see the module doc): the first block is exactly
            // `SEQ_BLOCK`, so restart gaps after light use stay small.
            // A SMALLINT sequence has only 32767 values, and a crash
            // discards the unused rest of a block: never grow it.
            let cap = if max <= i64::from(i16::MAX) {
                SEQ_BLOCK
            } else {
                SEQ_BLOCK_MAX
            };
            let size = guard
                .block_sizes
                .get(&seq_id)
                .copied()
                .unwrap_or(SEQ_BLOCK)
                .clamp(1, cap);
            let new_hi = hi_now.saturating_add(size).min(max.saturating_add(1));
            // Durability before hand-out: persist `.seq` so a crash before
            // the batch is logged still cannot reissue a handed-out value
            // (review issue 5). The WAL record is logged later, under the
            // same lock as the rows that use this block. The block exists
            // only once that has succeeded.
            let mut next = guard.next.clone();
            next.insert(seq_id, new_hi);
            self.persist_locked(&next, &guard.exhausted)?;
            guard.next = next;
            guard.dirty = false;
            guard
                .block_sizes
                .insert(seq_id, size.saturating_mul(2).min(cap));
            guard.blocks.insert(seq_id, (hi_now, new_hi));
            guard.pending.push(SeqOp::Alloc {
                seq_id,
                high_water: new_hi,
            });
        }
        let value = guard
            .blocks
            .get(&seq_id)
            .map(|(c, _)| *c)
            .expect("block reserved above");
        if value == max {
            // `max` is the final value. Its high-water (`max + 1`) is not
            // representable for BIGINT, so record exhaustion explicitly
            // and persist *before* returning the value: a crash or a
            // promoted follower must never hand out `max` twice.
            guard.blocks.remove(&seq_id);
            guard.exhausted.insert(seq_id);
            self.persist_locked(&guard.next, &guard.exhausted)?;
            guard.dirty = false;
        } else {
            let (cursor, _) = guard.blocks.get_mut(&seq_id).expect("block reserved above");
            *cursor = cursor.saturating_add(1);
        }
        // currval is session-local (design §10.6): both an explicit
        // nextval() and a serial default on INSERT land in the same slot.
        // Bound the number of tracked sessions: pgwire gives every
        // connection a fresh id, so an unbounded map grows once per client
        // forever. Evict the oldest first-use session beyond the cap; a
        // live session's id cannot be evicted while fewer than the cap of
        // other sessions have touched a sequence since.
        let sid = current_session_id();
        if !guard.currvals.contains_key(&sid) {
            guard.currval_order.push_back(sid);
            while guard.currval_order.len() > CURRVAL_SESSION_CAP {
                if let Some(old) = guard.currval_order.pop_front() {
                    guard.currvals.remove(&old);
                    guard.lastvals.remove(&old);
                }
            }
        }
        guard.currvals.entry(sid).or_default().insert(seq_id, value);
        guard.lastvals.insert(sid, (seq_id, value));
        Ok(value)
    }

    /// Greatest value any session has obtained from `seq_id` via
    /// `nextval` — the truthful `last_value` for `pg_sequences`.
    /// `None` when the sequence has never been advanced. Unlike the
    /// durable high-water this never reports a reserved-but-unused block
    /// value as if it had been handed out.
    pub(crate) fn last_value(&self, seq_id: u64) -> Option<i64> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .currvals
            .values()
            .filter_map(|m| m.get(&seq_id).copied())
            .max()
    }

    /// Last value this session obtained from `seq_id` via `nextval`.
    /// PG's `55000` ("currval of sequence ... is not yet defined") is
    /// surfaced as [`Error::SeqUndefined`].
    pub(crate) fn currval(&self, seq_id: u64, session_id: u64) -> Result<i64> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .currvals
            .get(&session_id)
            .and_then(|by_seq| by_seq.get(&seq_id))
            .copied()
            .ok_or_else(|| Error::SeqUndefined(format!("sequence {seq_id}")))
    }

    /// Most recent `(seq_id, raw value)` this session obtained via
    /// `nextval` — the state behind `lastval()`. `None` when the
    /// session has not called `nextval`, or after its sequence state
    /// was cleared (`DISCARD ALL` / `DISCARD SEQUENCES`).
    pub(crate) fn session_lastval(&self, session_id: u64) -> Option<(u64, i64)> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.lastvals.get(&session_id).copied()
    }

    /// Forget one session's `currval`/`lastval` state (the sequence
    /// component of `DISCARD ALL` / `DISCARD SEQUENCES`): afterwards
    /// `currval` and `lastval()` report "not yet defined" (55000) in
    /// this session until it calls `nextval` again, exactly as
    /// PostgreSQL. The sequences' durable high-waters are untouched —
    /// other sessions' state is not affected either.
    pub(crate) fn clear_session_state(&self, session_id: u64) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.currvals.remove(&session_id);
        guard.lastvals.remove(&session_id);
        guard.currval_order.retain(|&sid| sid != session_id);
    }

    /// Forget every session's `currval`/`lastval` state for `seq_id`
    /// (issue #177): when a sequence is dropped, PostgreSQL 18.7
    /// invalidates the state in the dropping session AND in every
    /// other session whose last value came from it — the next
    /// `lastval()` there raises 55000. The durable high-water is
    /// untouched (a recreated sequence gets a fresh id).
    pub(crate) fn forget_sequence(&self, seq_id: u64) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.currvals.retain(|_, by_seq| {
            by_seq.remove(&seq_id);
            !by_seq.is_empty()
        });
        guard.lastvals.retain(|_, v| v.0 != seq_id);
        let live: std::collections::BTreeSet<u64> = guard.currvals.keys().copied().collect();
        guard.currval_order.retain(|sid| live.contains(sid));
    }

    /// Explicit `setval(seq, value, is_called)`. Sets the high-water to
    /// `value + is_called` (so the next `nextval` returns exactly the value
    /// PG specifies), discards the leader's live block, and persists `.seq`
    /// before returning. Unlike an `Alloc` mark this is an absolute set
    /// replayed in log order (never behind the max rule), because it is an
    /// explicit operator action (design §10.6).
    pub(crate) fn set_value(
        &self,
        seq_id: u64,
        value: i64,
        is_called: bool,
        ty: ColumnType,
    ) -> Result<i64> {
        let max = Self::type_max(ty)?;
        if value < 1 || value > max {
            return Err(Error::Overflow(format!(
                "setval: value {value} is out of bounds for sequence {seq_id} (1..{max})"
            )));
        }
        let high_water = if is_called {
            value.saturating_add(1).min(max.saturating_add(1))
        } else {
            value
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // A setval that cannot be persisted changes nothing.
        let mut next = guard.next.clone();
        next.insert(seq_id, high_water);
        let mut exhausted = guard.exhausted.clone();
        // `setval(max, true)` means the maximum is already consumed;
        // every other setval reopens the sequence for hand-out.
        if is_called && value == max {
            exhausted.insert(seq_id);
        } else {
            exhausted.remove(&seq_id);
        }
        self.persist_locked(&next, &exhausted)?;
        guard.next = next;
        guard.exhausted = exhausted;
        guard.dirty = false;
        guard.blocks.remove(&seq_id);
        // An explicit setval restarts adaptive growth from the base size.
        guard.block_sizes.remove(&seq_id);
        guard.pending.push(SeqOp::SetVal {
            seq_id,
            value,
            is_called,
        });
        Ok(value)
    }

    /// Apply/replay side of `setval`: absolute set, may lower the high-water.
    pub(crate) fn observe_setval(&self, seq_id: u64, value: i64, is_called: bool) -> Result<()> {
        let high_water = if is_called {
            value.saturating_add(1)
        } else {
            value
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.next.insert(seq_id, high_water);
        guard.blocks.remove(&seq_id);
        // Match the leader's setval: growth restarts at the base size, and
        // `setval(i64::MAX, true)` marks the sequence exhausted on the
        // observer too (its `max + 1` high-water is not representable).
        guard.block_sizes.remove(&seq_id);
        if is_called && value == i64::MAX {
            guard.exhausted.insert(seq_id);
        } else {
            guard.exhausted.remove(&seq_id);
        }
        // Durable before `set_applied`: a follower promoted after replaying
        // a setval must not allocate from an older in-memory block.
        self.persist_locked(&guard.next, &guard.exhausted)?;
        // An explicit setval does not define currval (PG rule).
        Ok(())
    }

    /// Pending operations for the locked leader log+apply path, in call
    /// order. They stay pending until [`Self::mark_logged`]: a statement
    /// that fails must not lose a mark that later rows of the same block
    /// depend on.
    pub(crate) fn pending(&self) -> Vec<SeqOp> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.pending.clone()
    }

    /// These operations are now in the log.
    pub(crate) fn mark_logged(&self, ops: &[SeqOp]) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Only remove the prefix we logged: a concurrent statement may have
        // appended another op after `pending()` was sampled under the repl
        // lock (which holds for all callers).
        let mut n = 0;
        for op in ops {
            if guard.pending.get(n) == Some(op) {
                n += 1;
            } else {
                break;
            }
        }
        if n > 0 {
            guard.pending.drain(..n);
        }
    }

    /// Absolute max-set observation of a committed high-water mark, used by
    /// WAL apply and replay (leaders and followers alike). Never decreases.
    ///
    /// The durable `.seq` is written **before the caller counts the record
    /// as applied** (apply calls this from `apply_kind_locked`, ahead of
    /// `set_applied`). Replay does not revisit records below the on-disk
    /// replay floor — `ReplState::is_on_disk` skips every non-transaction
    /// record there — so a replica that only kept the mark in memory would
    /// lose it on restart and could reissue ids after promotion. Persisting
    /// here makes `.seq` the authority on every node, not just the allocator.
    pub(crate) fn observe(&self, seq_id: u64, high_water: i64) -> Result<()> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = guard.next.entry(seq_id).or_insert(1);
        let raised = high_water > *entry;
        if raised {
            *entry = high_water;
        }
        // An observed high-water invalidates a live block only when it
        // reaches *beyond* the block's ceiling. An observation equal to the
        // ceiling is our own just-logged reservation (the SeqAlloc is in the
        // same batch as its rows): the block is still valid and must keep
        // handing out its remaining values, not skip a whole block.
        if guard
            .blocks
            .get(&seq_id)
            .is_some_and(|&(_, hi)| hi < high_water)
        {
            guard.blocks.remove(&seq_id);
        }
        // Durable before `set_applied`; on a follower this is the only
        // write of `.seq` (it never allocates a block itself). A failed
        // write is retried even when the mark no longer raises anything.
        if raised || guard.dirty {
            guard.dirty = true;
            self.persist_locked(&guard.next, &guard.exhausted)?;
            guard.dirty = false;
        }
        Ok(())
    }

    /// Whole-file rewrite of `.seq`, temp + fsync + rename + parent dir sync
    /// (the `.schema` writing discipline), so a crash mid-write leaves either
    /// the old file or the new one, never a torn line.
    fn persist_locked(&self, next: &BTreeMap<u64, i64>, exhausted: &BTreeSet<u64>) -> Result<()> {
        let Some(root) = &self.root else {
            return Ok(());
        };
        let path = seq_file_path(root);
        let mut text = String::new();
        for (id, hi) in next {
            if exhausted.contains(id) {
                text.push_str(&format!("{id}\t{hi}\t1\n"));
            } else {
                text.push_str(&format!("{id}\t{hi}\n"));
            }
        }
        let mut tmp_os = path.as_os_str().to_owned();
        tmp_os.push(".tmp");
        let tmp = PathBuf::from(tmp_os);
        {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(text.as_bytes())?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &path)?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                crate::partition::sync_dir(parent)?;
            }
        }
        Ok(())
    }

    /// Test hook: force a sequence's durable high-water (used to exercise
    /// exhaustion without inserting thousands of rows). Only available with
    /// the fault-injection feature / in unit tests.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_next_for_test(&self, seq_id: u64, high_water: i64) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.next.insert(seq_id, high_water);
        guard.blocks.remove(&seq_id);
        guard.exhausted.remove(&seq_id);
    }

    /// Test hook: number of `wal.append` calls `next_value` made directly,
    /// bypassing the locked leader log+apply path. Must stay at zero once
    /// `SeqAlloc` records are emitted from the locked commit path.
    #[cfg(any(test, feature = "fault-inject"))]
    pub(crate) fn direct_wal_appends(&self) -> u64 {
        self.direct_wal_appends
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

fn seq_file_path(root: &Path) -> PathBuf {
    root.join(".seq")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression for the connection-churn soak: pgwire assigns a new
    /// session id per connection, and every INSERT into a serial column
    /// calls `next_value`. Before the cap, `currvals` grew one entry per
    /// connection forever. Churn more sessions than the cap and assert the
    /// map stays bounded while a still-recent session keeps its currval.
    #[test]
    fn currval_state_is_bounded_across_connection_churn() {
        let alloc = SequenceAllocator::new(None);
        {
            let _g = enter_session(1);
            assert_eq!(alloc.next_value(7, ColumnType::Int).unwrap(), 1);
        }
        assert_eq!(alloc.currval(7, 1).unwrap(), 1);

        let last = CURRVAL_SESSION_CAP as u64 + 19;
        for session in 2..=last {
            let _g = enter_session(session);
            assert_eq!(
                alloc.next_value(7, ColumnType::Int).unwrap(),
                session as i64
            );
        }

        {
            let g = alloc.state.lock().unwrap_or_else(|e| e.into_inner());
            assert!(
                g.currvals.len() <= CURRVAL_SESSION_CAP,
                "currvals grew unbounded: {}",
                g.currvals.len()
            );
            assert!(g.currval_order.len() <= CURRVAL_SESSION_CAP);
        }
        // Oldest sessions were evicted; the most recent survives intact.
        assert!(alloc.currval(7, 1).is_err());
        assert_eq!(alloc.currval(7, last).unwrap(), last as i64);
    }

    /// #167: clearing one session's currval/lastval state (DISCARD
    /// ALL / DISCARD SEQUENCES) makes both undefined for that
    /// session only; the other session and the sequence itself are
    /// unaffected.
    #[test]
    fn clear_session_state_forgets_currval_and_lastval_per_session() {
        let alloc = SequenceAllocator::new(None);
        {
            let _g = enter_session(1);
            assert_eq!(alloc.next_value(7, ColumnType::Int).unwrap(), 1);
            assert_eq!(alloc.next_value(8, ColumnType::Int).unwrap(), 1);
        }
        {
            let _g = enter_session(2);
            assert_eq!(alloc.next_value(7, ColumnType::Int).unwrap(), 2);
        }
        assert_eq!(alloc.session_lastval(1), Some((8, 1)));
        assert_eq!(alloc.currval(7, 1).unwrap(), 1);

        alloc.clear_session_state(1);
        assert!(alloc.currval(7, 1).is_err(), "currval cleared");
        assert!(alloc.currval(8, 1).is_err(), "currval cleared (seq 8)");
        assert_eq!(alloc.session_lastval(1), None, "lastval cleared");
        // Session 2 untouched; the sequence continues where it left off.
        assert_eq!(alloc.currval(7, 2).unwrap(), 2);
        assert_eq!(alloc.session_lastval(2), Some((7, 2)));
        {
            let _g = enter_session(1);
            assert_eq!(alloc.next_value(7, ColumnType::Int).unwrap(), 3);
        }
        assert_eq!(alloc.session_lastval(1), Some((7, 3)));
    }

    fn seq_text(root: &std::path::Path) -> String {
        std::fs::read_to_string(root.join(".seq")).expect("read .seq")
    }

    #[test]
    fn smallint_blocks_do_not_grow() {
        let dir = tempfile::tempdir().expect("tempdir");
        let alloc = SequenceAllocator::new(Some(dir.path().to_path_buf()));
        for expected in 1..=(3 * SEQ_BLOCK + 1) {
            assert_eq!(alloc.next_value(7, ColumnType::Short).unwrap(), expected);
        }
        assert_eq!(seq_text(dir.path()).trim(), "7\t4097");
    }

    /// Adaptive blocks: the first reservation is exactly the base block,
    /// the next doubles, a crash (drop + reload from `.seq`) never
    /// reissues values from a reserved-but-unhanded block, and `setval`
    /// restarts growth at the base size.
    #[test]
    fn adaptive_blocks_grow_and_never_reissue_after_crash() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let alloc = SequenceAllocator::new(Some(root.clone()));
        assert_eq!(alloc.next_value(42, ColumnType::Long).unwrap(), 1);
        assert_eq!(seq_text(&root).trim(), "42\t1025");

        for expected in 2..=1024 {
            assert_eq!(
                alloc.next_value(42, ColumnType::Long).unwrap(),
                expected,
                "first block hand-out"
            );
        }
        // Second reservation doubles: block [1025, 3073).
        assert_eq!(alloc.next_value(42, ColumnType::Long).unwrap(), 1025);
        assert_eq!(seq_text(&root).trim(), "42\t3073");

        // Crash simulation: drop the allocator (the reserved remainder
        // 1026..3073 is lost) and reload purely from `.seq`.
        drop(alloc);
        let alloc = SequenceAllocator::new(Some(root.clone()));
        alloc.load().expect("reload .seq");
        assert_eq!(
            alloc.next_value(42, ColumnType::Long).unwrap(),
            3073,
            "post-crash allocation must skip the whole reserved block"
        );
        // Reload reset growth to the base block: [3073, 4097).
        assert_eq!(seq_text(&root).trim(), "42\t4097");

        // Explicit setval also resets growth to the base block.
        alloc.set_value(42, 5000, true, ColumnType::Long).unwrap();
        assert_eq!(alloc.next_value(42, ColumnType::Long).unwrap(), 5001);
        assert_eq!(seq_text(&root).trim(), "42\t6025");
    }
}

#[cfg(test)]
mod adversarial_tests {
    use super::*;

    /// A BIGINT sequence whose high-water reaches i64::MAX is exhausted:
    /// the last valid value may be handed out once, but the allocator
    /// must never wrap the cursor to i64::MIN (or panic in debug builds)
    /// and must report overflow on every subsequent call. This holds
    /// both on the leader (`set_value`) and on replay (`observe_setval`,
    /// from a promoted follower's point of view).
    #[test]
    fn bigint_exhaustion_never_wraps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let alloc = SequenceAllocator::new(Some(root.clone()));
        alloc
            .set_value(9, i64::MAX, false, ColumnType::Long)
            .unwrap();
        assert_eq!(
            alloc.next_value(9, ColumnType::Long).unwrap(),
            i64::MAX,
            "the maximum value itself is valid"
        );
        assert!(
            alloc.next_value(9, ColumnType::Long).is_err(),
            "exhausted sequence must error, not wrap"
        );
        // A promoted follower observes the same absolute set and must
        // behave identically.
        drop(alloc);
        let follow = SequenceAllocator::new(Some(root.clone()));
        follow.load().unwrap();
        follow.observe_setval(9, i64::MAX, false).unwrap();
        assert_eq!(follow.next_value(9, ColumnType::Long).unwrap(), i64::MAX);
        assert!(follow.next_value(9, ColumnType::Long).is_err());
    }
}
