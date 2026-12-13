# Storage Durability Audit

Read-only audit of whether the storage layer can lose or corrupt data.
Scope: `src/table.rs`, `src/partition.rs`, `src/database.rs`,
`src/cluster.rs`, `src/sql/catalog.rs`, `src/symbol.rs`, `src/types.rs`,
`src/attributes.rs`, `src/repl/log.rs` (the WAL implementation; there are
no `src/repl/wal*.rs` files), `src/repl/state.rs`, `src/repl/raft.rs`,
`src/repl/snapshot.rs`, `src/repl/apply.rs`, `src/repl/net.rs`,
`src/sql/tx.rs`, `src/repl/record.rs`. Every finding below was verified
against its callers before inclusion; unverified candidates are listed
under "Checked and found safe" instead.

Conventions: **Severity** = impact if the sequence occurs.
**Confidence** = confidence in the code path (power-loss manifestations
additionally depend on filesystem journaling behaviour, noted per
finding). Line numbers were re-checked against the tree at audit time.

## Summary

| ID | Finding | Severity | Confidence |
|----|---------|----------|------------|
| F-01 | WAL rotation sync errors swallowed; group-commit `synced_seq` advances across segments | High | High (code), Medium (power-loss) |
| F-02 | WAL segment/wal-dir creation never dir-synced before records are acked durable | High | Medium |
| F-03 | Snapshot install root swap has no parent-dir sync and no startup reconciliation | High | Medium |
| F-04 | `.repl_state`/Raft-meta renames and WAL segment deletions lack dir fsync; purge ordering is kill-safe but not power-loss-safe | High | Medium |
| F-05 | `publish_new_partition` swallows staging fsync errors, then recovery hard-fails | Medium-High | Medium |
| F-06 | Recovery truncations/`set_len` unsynced → stale `.attrs` sorted flag can survive and be trusted | Medium | Medium |
| F-07 | ENOSPC mid-batch leaves column files misaligned; writer stays cached | Medium-High | Medium-High |
| F-08 | mmap readers escape the publish gate; concurrent truncate can invalidate live mappings | Medium | Medium-High |
| F-09 | Standalone partition/schema/symbol creation not dir-synced at ack points | Medium | Medium |
| F-10 | `CURRENT` flip dir fsync is best-effort; recovery deletes the orphaned new generation | Medium | Low-Medium |
| F-11 | `.closed` seal marker created without file/dir sync | Low | Medium |
| F-12 | `Wal::close` swallows flush/sync failure and returns `Ok` | Low | High (code) |
| F-13 | Silent `u32` truncation of row positions / record row counts | Low | High (code), Low (reachability) |

Out of scope by design: `WalSync::None` sets `synced_seq` without any
fsync (`src/repl/log.rs:788-791`). That is a documented operator opt-out
of durability, not a bug; everything below assumes `Batch`/`Always`.

## Findings

### F-01 — WAL rotation sync swallowed; `synced_seq` advances past a possibly-torn sealed segment

- **Severity:** High (acknowledged-committed records lost; node may fail startup)
- **Confidence:** High on the code path, Medium on power-loss manifestation
- **Location:** `src/repl/log.rs:699-705` (rotation), `src/repl/log.rs:441-473`
  (group-commit flusher), `src/repl/log.rs:284-290` (sealed-segment scan)

**Sequence**

1. Record R lands at the tail of segment A; flusher is busy elsewhere, so
   R is dirty but not yet synced.
2. The next append needs rotation. `append_locked` closes A with
   `let _ = w.flush(); let _ = w.sync_all();` (`log.rs:702-703`) — a sync
   failure here (EIO, failing device) is silently ignored, and B is opened.
3. The flusher clones the *current* writer (now B), syncs B successfully,
   and sets `synced_seq = target` (`log.rs:441-469`) where target now
   covers R. `wait_synced(R)` returns Ok (`log.rs:605-607`); the commit is
   acked and may be replicated/finalized.
4. Power loss: A's unsynced tail is lost/torn. On restart A is a sealed
   (non-last) segment, and `scan_segment` treats a torn sealed segment as
   hard corruption (`log.rs:284-290`), so `Wal::open` fails — the node
   bricks, and records acked via step 3 are gone from this node.

The flusher correctly refuses to advance `synced_seq` on its own sync
failure (`log.rs:475-479`), but it cannot see the swallowed rotation
failure, and it syncs only the current segment's handle.

**Fix:** Propagate the rotation flush/sync error: on failure, mark the WAL
broken (same pattern as the write-error rollback at `log.rs:734-738`) and
fail the append instead of opening the new segment. Longer term, track
per-segment synced state so `synced_seq` never advances past an unsynced
sealed segment.

**Test:** With `fault_fsync` armed (or a fault-injecting file wrapper),
force a sync failure during rotation-close specifically, append past the
rotation boundary, assert the append/commit errors rather than acking,
then reopen the WAL and assert it either opens cleanly or stops before
the acked seq — never `CorruptLog` on a sealed segment.

### F-02 — New WAL segment (and wal dir) directory entries never synced before acks

- **Severity:** High (acked records can vanish with the segment file)
- **Confidence:** Medium (depends on fs journal lifetime)
- **Location:** `src/repl/log.rs:558-578` (`open_segment_locked`),
  `src/repl/log.rs:312` (wal dir creation)

**Sequence**

1. Rotation creates segment B (`OpenOptions::create` at `log.rs:560`).
   Nothing fsyncs the wal directory.
2. Records in B are fsynced (file-level) and acked via group commit.
3. Power loss before the directory entry is journaled to stable storage:
   B's directory entry is lost; A becomes the last segment and scans
   cleanly, so the node restarts *without* records it already acked —
   in legacy leader mode, acknowledged commits silently disappear; in
   Raft mode it must re-acquire them from quorum.

Same shape at first start: `Wal::open` does `create_dir_all` (`log.rs:312`)
with no parent sync, so a brand-new node's entire WAL directory can be
lost while its first records were already acked.

**Fix:** After creating a segment file (and after creating the wal dir),
fsync the parent directory before any record in it can be acked. The
helpers exist (`partition::sync_dir_best_effort`, but see F-10 on making
errors fatal at commit points).

**Test:** Fault-inject a power-loss simulator that drops unsynced
directory entries (or run under a crash-consistency harness); ack records
in a fresh segment, crash, reopen, assert all acked seqs are present.

### F-03 — Snapshot install: root swap unsynced, with no startup reconciliation of sibling trees

- **Severity:** High (empty-database boot / orphaned live data)
- **Confidence:** Medium
- **Location:** `src/repl/snapshot.rs:309,324,329,343,366-370`;
  `src/database.rs:249`

**Sequence**

1. Install renames `<root>` → `<root>.old-<ts>` (or `.diverged-`), then
   `<root>.incoming-<ts>` → `<root>` (`snapshot.rs:324,329`). No parent
   directory is fsynced at any point in `install_snapshot`.
2. Power loss after the first rename is persisted but before the second:
   `<root>` does not exist.
3. Restart: `Database::open` unconditionally `create_dir_all(&root)`
   (`database.rs:249`), creating a fresh empty root. Nothing anywhere
   scans for `.old-*`/`.diverged-*`/`.incoming-*`/`.rejected-*` siblings
   (the only references are the skip filter at `snapshot.rs:62`), so the
   node boots on an empty catalog with all real data orphaned beside it —
   and can accept new writes under the same identity, diverging from the
   orphaned tree. The old WAL and `.repl_state` are inside the orphaned
   tree, so applied state is lost with it.

Secondary issues in the same function: the pre-swap `wal.close()` error is
discarded (`snapshot.rs:309`, see F-12); receiver files are individually
synced (`snapshot.rs:429`) but their subdirectories are not dir-synced, so
installed partition directory entries share the same window; and
`create_snapshot` writes files and the manifest with bare `fs::write`
(`snapshot.rs:143,162`) — that path fails safe because installation
verifies CRC/length against the manifest (`snapshot.rs:291`), so it is an
availability wart, not corruption.

**Fix:** fsync the parent directory after each rename in the swap (and on
the rollback path). Add startup reconciliation in `Database::open` /
replication init: if the root is missing/empty and a `.old-*`/`.diverged-*`
sibling exists, recover it (rename back or refuse to boot with a loud
error) instead of silently creating an empty root.

**Test:** Simulate power loss between the two renames (fault injection at
the rename points) and assert restart either restores the old root or
fails loudly — never boots empty while a sibling tree exists.

### F-04 — Durable-marker renames and WAL segment deletions are not dir-synced; purge ordering only defends process kill

- **Severity:** High (the documented permanent-startup-failure window reopens under power loss)
- **Confidence:** Medium
- **Location:** `src/repl/state.rs:380-407` (`.repl_state`, rename at :405),
  `src/repl/raft.rs:421-440` (Raft meta, rename at :438),
  `src/repl/log.rs:986-1017` (`compact_before`, `remove_file` at :999),
  `src/repl/log.rs:1020-1049` (`reset_to`), `src/repl/raft.rs:1115-1170` (purge)

**Sequence**

`purge()` carefully persists the applied watermark and `meta.purged`
*before* `wal.compact_before` deletes segments, because the reverse order
left a killed node unable to restart (`raft.rs:1115-1136` documents the
observed brick). But persistence here is temp-file `sync_all` + rename with
**no parent-dir fsync** for either marker file, and segment deletion is a
bare `remove_file` with its error swallowed (`log.rs:999`). Under power
loss the three operations become independently revertible:

- marker rename reverts + deletions persist → exactly the documented
  brick: persisted `meta.purged`/applied lag a WAL whose floor has moved,
  and startup fails with "expected log entries …, got [None, None)".
  Existing clamps (`applied_state`, `purged_log_id_of`) cover the cases
  where *some* marker survived; with both renames reverted there is no
  surviving proof of coverage.
- deletions revert + markers persist → segments resurrect; mostly benign
  (a later purge reclaims them), which is why marker-ahead is the safe
  direction — but only if the markers actually persist.

The same pattern applies to `.repl_state` (applied_seq can revert below
the WAL floor after retention compaction in `state.rs:806-867` or the
admin `compact` in `net.rs:1103-1107`), and to `truncate_after` segment
deletions (`log.rs:956,962`).

**Fix:** fsync the parent directory after each marker rename and after
segment deletions in `compact_before`/`truncate_after`/`reset_to`, and
propagate (don't swallow) deletion failures where the deletion is
load-bearing for the ordering argument. This makes the kill-safe ordering
also power-loss-safe.

**Test:** Extend the existing purge regression tests
(`raft.rs:3539,3589`) with a crash-consistency harness that can revert
unsynced renames/deletions independently, then assert cold restart reaches
a consistent applied state instead of the "got [None, None)" failure.

### F-05 — `publish_new_partition` swallows staging fsyncs; recovery then hard-fails the partition

- **Severity:** Medium-High (partition becomes unreadable; replay can brick)
- **Confidence:** Medium (needs an fsync error, which is exactly what's swallowed)
- **Location:** `src/partition.rs:240-253`, error at `src/partition.rs:292-298`

**Sequence**

1. `publish_new_partition` fsyncs each staging column file with
   `let _ = f.sync_all();` (`partition.rs:242`) and a best-effort dir sync,
   then renames staging into place and flips `CURRENT`.
2. If a staging `sync_all` fails with EIO, execution continues: the rename
   and flip are metadata operations that can succeed while the file data
   is not stable.
3. Power loss: the flipped generation is short/torn. Recovery re-runs
   publish, finds staging gone and the live generation short, and returns
   `CorruptColumnFile` asserting "fsynced staging lost — external damage,
   not a crash window" (`partition.rs:292-298`) — the diagnosis is wrong
   (the fsync error was swallowed at step 1), and the partition is now
   hard-corrupt instead of retryable.

**Fix:** Propagate staging fsync errors before the rename (fail the
publish; staging stays in place for redo). If the rename already happened,
a short generation should be treated as redo-able damage, not "external
damage".

**Test:** Inject an fsync failure on staging files during
`publish_new_partition`; assert the publish errors, staging is retained,
and a subsequent retry (or crash + recovery) completes the commit.

### F-06 — Recovery truncations are unsynced, decoupling them from the `.attrs` repair they justify

- **Severity:** Medium (wrong query results via stale sorted flag; no crash symptom)
- **Confidence:** Medium
- **Location:** `src/partition.rs:1091-1099` (`set_len` without sync),
  `src/partition.rs:1190-1196` (attrs remove/write), `src/attributes.rs:141-150`
  (attrs: file fsynced, rename not dir-synced), trust rule at
  `src/partition.rs:1179-1180`

**Sequence**

1. Torn append: columns disagree. Recovery truncates every column to the
   common row count with bare `set_len` (`partition.rs:1096-1098`, no
   `sync_all`), sees `truncated_anything`, recomputes the ts sorted flag
   by scanning, and persists the corrected `.attrs` (temp file fsynced at
   `attributes.rs:146`, renamed, no dir sync; the stale-flag discard path
   at `partition.rs:1190` is a bare `remove_file`).
2. Power loss where the attrs rename/removal persists but the `set_len`s
   revert (or vice versa). On the next open, if the truncations persisted
   but the attrs repair reverted: columns now agree, so
   `truncated_anything == false`, and recovery *trusts the stored flag*
   (`partition.rs:1179-1180`) — a stale `sorted=1` on a column that is no
   longer sorted.
3. Queries binary-search/prune on that flag and silently miss rows.

The quarantine copy is synced (`partition.rs:941`) but its directory entry
is not; same class, lower impact (evidence files only).

**Fix:** `sync_all` after each recovery `set_len` (compare
`truncate_partition_tail` at `partition.rs:170-172`, which does), and
dir-sync after the `.attrs` write/remove, so the truncation and its flag
repair become durable as a unit. The symbol-dictionary analogue
(`src/symbol.rs:271-272`) is idempotent and lower risk.

**Test:** Fault-inject a crash between recovery truncation and attrs
repair (fail/reorder the two persistence points), reopen twice, and assert
the sorted flag always matches a scan of the recovered column.

### F-07 — ENOSPC mid-batch misaligns column files permanently (until reopen)

- **Severity:** Medium-High (silent column misalignment = corrupted rows)
- **Confidence:** Medium-High
- **Location:** `src/table.rs:44-50` (per-column writes),
  `src/table.rs:1021` (no rollback), `src/table.rs:1016` (state advanced
  before the write), `write_column` at `src/table.rs:269-298`

**Sequence**

1. `Table::append` updates writer bookkeeping (`last_ts`, sorted flag at
   `table.rs:992-1020`) *before* writing, then `write_batch` writes column
   by column. Each column goes through a 64 KiB `BufWriter`, so a large
   batch physically spills column 1 (and column 2…) to disk.
2. ENOSPC hits mid-batch: column 1 has the new rows, columns 3..N do not.
   The error propagates from `table.rs:1021` with **no rollback** — the
   already-written prefix stays in the files, and the writer stays cached
   with its pre-advanced `last_ts`.
3. The caller frees space and appends again (or retries the statement):
   the new batch is appended to *all* columns, so row *i* now combines
   values from the failed batch (early columns) with values from the retry
   (late columns). Every subsequent read returns Franken-rows, with no
   error, until the process restarts and recovery truncates to the common
   minimum (discarding the retry's late-column rows too).

Note the asymmetry: the WAL write path handles exactly this case carefully
(partial-frame rollback + broken marking, `log.rs:716-740`); the table
path does not. The replicated path is partly protected because WAL replay
reproduces batches positionally after a restart, but the live misalignment
window above (retry without restart) applies to standalone and replicated
nodes alike. Errors surfacing only at flush/sync time (small batches still
in `BufWriter`s) are less harmful, since nothing has spilled yet.

**Fix:** On `write_batch` error, truncate every column of that partition
back to its pre-batch length (writer lengths are known before the write)
or drop the writer and run `recover_partition_dir`, and re-derive
`last_ts`/sorted state from the truncated files (the machinery exists:
`truncate_partition_to`, `table.rs:893-934`).

**Test:** Use the existing `column_write_fault_check` hook
(`table.rs:270-271`) or a small quota/tmpfs to fail the write of column 3
of 5 mid-batch, then append a good batch without reopening and assert row
alignment (all columns agree row-for-row with the good batch only).

### F-08 — mmap readers escape the publish gate, so truncate can invalidate live mappings

- **Severity:** Medium (crash / SIGBUS-class fault on some platforms; corrupted reads elsewhere)
- **Confidence:** Medium-High
- **Location:** `src/sql/catalog.rs:1261-1266` (gate released on return),
  `src/sql/catalog.rs:1578-1592` (truncate), `src/table.rs:893-934`,
  acknowledged at `src/partition.rs:1809-1812`

**Sequence**

1. `disk_snapshot` acquires `publish_gate.read()`, builds a snapshot, and
   returns it; the read guard drops at function end. The returned
   `DiskSnapshot` (holding `Arc<Mmap>`s) is then used for the whole query
   *without* the gate.
2. Concurrently, leader rollback calls `truncate_partition_date`, which
   takes `publish_gate.write()` (uncontended — the reader no longer holds
   it), truncates the column files under the live mappings
   (`table.rs:920-923`), and only then invalidates the cache
   (`catalog.rs:1591`), which cannot retract `Arc<Mmap>`s already handed
   out.
3. The in-flight query touches pages beyond the new EOF: on Unix this is a
   SIGBUS; on Windows the truncate itself may fail or access-violate.
   The code even documents the assumption being violated ("A concurrent
   truncating writer could still invalidate the mapping; partitions are
   immutable once written", `partition.rs:1810-1812`) — but rollback
   truncation is precisely a truncating writer on a written partition.

**Fix:** Hold the publish read gate for the snapshot's lifetime (return it
inside `DiskSnapshot`), or make truncation copy-on-write (truncate a new
generation and flip, as seals do). Holding the gate is the smaller change
but serializes rollback against long queries — which is the point.

**Test:** Acquire a disk snapshot, start a scan that materializes slices,
concurrently truncate the partition via the catalog path, and assert the
scan either completes on the old view or errors cleanly — never faults.
(Run under the existing test suite; on Windows this may currently surface
as a truncate error instead.)

### F-09 — Standalone partition creation: files acked durable without directory syncs

- **Severity:** Medium (first append to a new partition can vanish on power loss)
- **Confidence:** Medium
- **Location:** `src/table.rs:733-768` (`open_writer`),
  `src/types.rs:320-335` (`write_schema_file`, rename at :333),
  `src/symbol.rs:294-298`

**Sequence**

1. First append to a date creates the partition dir, generation dir, and
   `.schema` (temp+fsync+rename, `types.rs:331-333`), then creates every
   column file empty (`table.rs:765`). No directory is ever fsynced.
2. `flush`/`sync_all` fsyncs the column *files* and returns success — the
   rows are acknowledged durable.
3. Power loss inside the journal window: the `.schema` rename or the
   column-file entries revert. Best case recovery sees an empty/partial
   partition; the common case is a damaged partition that recovery skips
   with a warning (`database.rs:271-281`) while reads of that date error
   thereafter. The acked rows are gone.

On a replicated node, WAL replay recreates the partition — *if* the WAL
survived, which is subject to F-02. The dictionary analogue is narrower:
`sym` is created unsynced at `symbol.rs:295`, but per-append ordering
(symbol flush before column writes, `table.rs:976`, `symbol.rs:405`) means
only the creation window is exposed.

**Fix:** fsync the parent directory after creating the partition/generation
dirs, after the `.schema` rename, and after creating the column files —
once per partition creation, not per append.

**Test:** Crash-consistency harness: create a partition, append + flush,
simulate power loss dropping unsynced dir entries, reopen, assert the
partition reads back the flushed rows (or that flush cannot return Ok
before they are durable).

### F-10 — `CURRENT` flip durability is best-effort, and recovery deletes the orphaned new generation

- **Severity:** Medium
- **Confidence:** Low-Medium (needs dir-fsync failure or rename reversion)
- **Location:** `src/partition.rs:65-69,101-113` (`sync_dir_best_effort`,
  `flip_current`), `src/cluster.rs:397-414,550,581` (`fsync_dir` swallows),
  `src/partition.rs:809-832` (`cleanup_partition_generations`)

**Sequence**

1. Seal (or TX publish) builds generation gen-2, renames it into place,
   flips `CURRENT` via `atomic_write_current`/`flip_current`. The flip's
   directory fsync goes through best-effort helpers that swallow all
   errors (`partition.rs:67`, `cluster.rs:399`) and return Ok regardless.
2. Appends land in gen-2 (the live generation) and are flushed/acked.
3. Power loss reverts the `CURRENT` rename (the dir fsync error was
   swallowed, or the platform treats it as a no-op): `CURRENT` names gen-1
   again, gen-2 is an orphan.
4. Recovery's `cleanup_partition_generations` deletes every non-live
   generation (`partition.rs:827-830`) — including the whole, fsynced
   gen-2 with the post-seal rows. Standalone, those acked rows are
   destroyed by recovery itself. (Replicated replay may restore them
   positionally, which is recovery-dependent and not guaranteed.)

Even without an fsync *error*, "best-effort" means the code never learns
that the flip isn't durable, at exactly the commit points (seal commit,
TX publish, segment-start persistence at `src/sql/tx.rs:824,1353`) where
durability is the contract.

**Fix:** Make dir fsync errors fatal at flip/commit points (keep
best-effort only where the operation is advisory), and/or teach recovery
to adopt a strictly-newer complete orphan generation instead of deleting
it when `CURRENT` may have reverted. At minimum, don't delete a gen-*
directory that recovery cannot prove superseded.

**Test:** Inject a dir-fsync failure at the seal flip, append + flush,
simulate rename reversion, run recovery, assert the post-seal rows survive
(or the seal reported failure up front).

### F-11 — `.closed` seal marker is created without any sync

- **Severity:** Low (sealed partition silently becomes writable again)
- **Confidence:** Medium
- **Location:** `src/table.rs:1272-1276`, `src/partition.rs:1450`

`close_partition`/`Partition::close` create the `.closed` marker and drop
the handle — no file sync, no dir sync. A power loss can silently unseal
the partition. The damage is bounded because the engine tolerates
post-seal tails (recovery recomputes flags over the tail,
`partition.rs:1149-1157`, and resealing merges body+tail), so this is
primarily "immutability was not durable" plus a window where slice-based
reads over a `.parted` body can miss tail rows until reseal. Fix: fsync
the marker file and its directory before `close` returns Ok. Test: inject
power loss after close, assert the partition is still closed on reopen.

### F-12 — `Wal::close` reports success when its final sync failed

- **Severity:** Low
- **Confidence:** High (code path); impact bounded to unacked tail
- **Location:** `src/repl/log.rs:1051-1070` (swallow at :1058-1059),
  caller at `src/repl/snapshot.rs:309` (`let _ = wal.close()`)

`close()` ignores flush/sync errors and returns `Ok(())`. Acked records are
already durable via group commit, so the exposure is the unacked tail at
shutdown being silently dropped while callers believe a clean close
happened; snapshot install additionally discards even the `Ok`. Fix:
propagate the first sync error (record it, still mark closed and join the
flusher). Test: arm a sync failure, close with a dirty tail, assert `Err`
is returned. (This is the close-time sibling of F-01; fix both together.)

### F-13 — Silent `u32` truncation of row positions and WAL record row counts

- **Severity:** Low (needs >4×10⁹ rows in one partition/record)
- **Confidence:** High (code), Low (reachability)
- **Location:** `src/attributes.rs:309,413` (`pos as u32`; positions are
  `u32` per the format at `src/attributes.rs:172`),
  `src/cluster.rs:152,175,318`, `src/repl/record.rs:344` (`rows as u32`),
  `src/repl/log.rs:187` (`(4 + body.len()) as u32`)

Row positions in group indexes and cluster permutations are stored as
`u32` via truncating casts with no guard: a partition exceeding 4 billion
rows would wrap positions and return wrong rows from grouped/clustered
reads. Likewise a single WAL record claiming >4G rows or a >4 GiB frame
truncates its length/count fields on encode (decode-side checks do catch
mismatches). Speculative byte-length arithmetic elsewhere was checked and
is safe (`saturating_mul` at `partition.rs:167,322,1085,1094`,
`table.rs:919`; `checked_mul` in index *load* validation at
`attributes.rs:538-539,769` and record decode at `record.rs:600,617`).
Fix: `checked` casts that error (or widen positions to `u64`) at build
time in `GroupIndex`/`compute_perm`. Test: unit test the cast/conversion
helper at the 2³² boundary rather than building a 4B-row partition.

## Recently fixed: CreateTable replay mismatch

Verified: `src/repl/apply.rs:116-184` now reconciles a schema/cluster
mismatch during replay by replacing the existing table generation
wholesale (disk partitions + catalog entry, like `DropTable`) instead of
returning `CorruptLog` and bricking the data dir. This is correct for its
intended case (startup replay from a lagging persisted `applied_seq`
reaching an old `CreateTable` while disk holds a later generation):
replay continues positionally and the later Drop+Create reproduces the
final generation, and retention keeps WAL from the durable applied point
(`src/repl/state.rs:853`), so the records needed to rebuild are retained.

Residual risk, Low: the same code path fires on a *live* divergent stream,
where a mismatched `CreateTable` deletes the table's on-disk partitions
(`apply.rs:151-156`) before any corrective record arrives. The comment at
`apply.rs:137-140` acknowledges this tradeoff explicitly (losing one
table's local state vs. bricking the node). A crash between the deletion
and replay completion is safe: replay restarts from the lagging persisted
applied seq, finds the (recreated, same-schema) table, and re-applies
positionally. No change recommended beyond noting the tradeoff is
deliberate; if it ever becomes unintended, gate the destructive path on
"during startup replay" vs "live stream".

## Checked and found safe (no finding)

- **WAL ENOSPC partial writes:** partial frames are rolled back via
  `set_len` + `sync_all`, and if rollback fails the WAL is marked broken
  and stops acking (`src/repl/log.rs:716-740`). Torn *last* segments are
  truncated on open with a sync (`log.rs:291-295`); torn sealed segments
  correctly hard-fail (which is why F-01 matters).
- **Raft purge vs. process kill:** marker-before-compaction ordering plus
  the `applied_state` clamp (`raft.rs:1115-1159,1224-1236`) handles SIGKILL
  windows; existing regression tests cover it (`raft.rs:3539,3589`).
  F-04 is specifically the power-loss remainder.
- **Raft snapshot builder swallowed persists** (`raft.rs:1523-1524`):
  defended — `purge` re-persists and returns an error before compacting
  (`raft.rs:1143-1151`), and `applied_state` clamps as a third line.
- **Snapshot transfer integrity:** receiver fsyncs each file and install
  verifies length+CRC against the manifest before swapping
  (`snapshot.rs:291,414-430`); `create_snapshot` aborts on flush failure
  (`snapshot.rs:119-124`). Torn snapshots fail verification rather than
  installing corrupt.
- **`.gidx`/`.parted` torn saves:** `.gidx` save has no fsync
  (`attributes.rs:490`), but load validation (length vs. header, row-count
  match, monotone offsets) plus `validate_positions` before positions are
  trusted (`attributes.rs:495-542`) rebuilds rather than misreads;
  `.parted` fsyncs its temp file (`attributes.rs:729`). Worst case is a
  rebuild, not corruption. (Hardening: fsync `.gidx` too, cheap to add.)
- **Truncate helpers:** `truncate_partition_tail` syncs after `set_len`
  (`partition.rs:170-172`) and `truncate_partition_to` syncs shortened
  files (`table.rs:921-923`) — the unsynced outliers are the recovery
  path (F-06) and the old-generation deletes in `truncate_after`
  (folded into F-04).
- **Integer arithmetic:** byte-length computations are saturating and
  load/decode-side length math is checked (see F-13 for the remaining
  encode-side casts). WAL seq increments (`log.rs:756`) would need 2⁶⁴
  appends to matter.

## Method / coverage notes

- Durability primitives (`sync_all`/`sync_data`/rename/`set_len`) and
  error-swallowing sites (`let _ =`, `.ok()`) were grepped across the
  storage tree and each hit traced to its callers.
- WAL retention/compaction callers verified: `state.rs:806-867` (retention
  keeps segments reaching `applied_seq` and respects the blocked-TX
  clamp), `net.rs:1103-1107` (admin compact at durable applied),
  `raft.rs:1103-1170` (purge, snapshot-gated + blocked-TX clamp).
- GC-style deletes were checked for "delete the only copy before the
  replacement is durable" orderings: seal cleanup (`cluster.rs:603-614`)
  runs after the flip and after attrs rewrite — safe under kill, subject
  to F-10 under power loss; generation cleanup (`partition.rs:809-832`)
  is F-10's trigger.
- No live power-loss testing was performed (read-only audit); power-loss
  sequences are filesystem-dependent and stated as such per finding.
  Recommended harness for the proposed tests: a crash-consistency
  simulator that reverts unsynced renames/deletes independently, plus the
  existing `fault-inject` hooks (`fault_fsync`, `column_write_fault_check`).

## Resolution status (storage-fix pass)

All 13 findings were re-checked against the code before changing anything;
none was found to be wrong. "Verified" below means the cited code path was
read and matches the finding. None of the power-loss sequences was actually
reproduced: the tests use fault-injection hooks at the commit points and
assert that the operation fails loudly instead of acking. A test can prove
"the failure is surfaced, so the unsafe state is never reported durable";
it cannot prove that the underlying filesystem would really have reverted a
rename/`set_len` on power loss. Those parts remain argued from the code and
filesystem semantics, not measured.

- **F-01 (verified, fixed):** rotation's flush/sync error is propagated; the
  appending call fails before the new segment is opened and the WAL is
  marked broken. A rotation-only fault hook keeps group commit healthy so
  the regression test cannot pass for the wrong reason.
  *Residual:* the flusher still tracks one `synced_seq` for the current
  writer; the audit's longer-term per-segment synced floor is not done. It
  is safe only because a segment is synced before it is sealed/rotated, and
  a failed seal now fail-stops. This is argued, not power-loss tested.
- **F-02 (verified, fixed):** strict `partition::sync_dir` after wal-dir
  creation and after each new segment's creation; a failure fails the
  append and marks the WAL broken. Zero-length trailing segments are now
  removed with error propagation on open.
- **F-03 (verified, fixed):** `install_snapshot` syncs every incoming
  subdirectory, syncs the parent after each swap rename, and rolls back on
  a sync failure; `Database::open` / `lock_data_dir` reconcile a missing or
  empty root against `.old-*`/`.diverged-*` siblings instead of booting
  empty. The swap-rollback test injects the failure at the second parent
  sync so the rollback itself is exercised.
- **F-04 (verified, fixed):** strict parent-dir sync after `.repl_state` and
  Raft-meta marker renames; WAL segment deletions in `compact_before`,
  `truncate_after` and `reset_to` now propagate errors and sync the WAL dir.
  The kill-safe marker-before-delete ordering is thus intended to be
  power-loss safe; the "power loss reverts both markers" branch cannot be
  simulated by a fault hook and is argued from the code.
- **F-05 (verified, fixed):** staging file and directory syncs are
  propagated before the rename; staging is retained for redo and the old
  "external damage" diagnosis was removed.
- **F-06 (verified, fixed):** recovery `set_len`s are followed by
  `sync_all`, attrs writes/removals by a dir sync (also in
  `write_attrs_atomic_cluster`, quarantine, `.gidx`/`.parted` saves), and
  errors propagate, so truncation and flag repair are committed as a unit.
- **F-07 (verified, fixed):** a failed `write_batch` restores the writer's
  ts state, evicts the writer, truncates every column to the pre-batch
  byte length and syncs, so an in-process retry cannot produce
  Franken-rows. Only in-memory bookkeeping was added to the successful
  batch path; no fsync was added there.
- **F-08 (verified, NOT fixed — deliberate):** holding `publish_gate.read()`
  for a `DiskSnapshot`'s lifetime would serialize every rollback and
  publish behind long scans, which breaks the live-INSERT priority. The
  correct fix is copy-on-write truncation: have `truncate_partition_date`
  build a new generation, flip `CURRENT` (with a synced dir), and let old
  mmaps live out their `Arc`s rather than truncating files in place. That
  requires a new generation-write path for rollback plus watermark
  reconciliation against the new generation, which is too large for this
  pass. The window is documented on `TableHandle::publish_gate` and at
  the truncate site; it is not silently ignored. Not tested (no fix).
- **F-09 (verified, fixed):** parent dirs are synced once when a partition,
  generation, column files, `.schema` or the initial dictionary file are
  created — never on the per-append path.
- **F-10 (verified, fixed):** seal/CURRENT flips use strict dir syncs;
  recovery adopts a strictly newer *complete* orphan generation instead of
  deleting it, and passes the schema into generation cleanup. The
  flip-reversion itself is simulated by constructing the on-disk layout,
  not by crashing a live process.
- **F-11 (verified, fixed):** `write_closed_marker` fsyncs the marker and
  its directory before `Partition::close` / `Table::close_partition` return
  Ok.
- **F-12 (verified, fixed):** `Wal::close` records and returns the first
  final-sync failure while still marking closed and joining the flusher;
  snapshot install aborts on it before swapping roots.
- **F-13 (verified, fixed):** `checked_position`, `checked_frame_len` and
  `checked_rows_u32` replace the truncating casts, with boundary unit
  tests. Reachability (>2^32 rows) is not testable here, so only the
  conversion helpers are tested at the boundary.
