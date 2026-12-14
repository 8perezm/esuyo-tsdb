# Background day-rollover sealing — design, correctness, and measurement

A clustered table (`CLUSTER BY (sym)`) keeps each sealed daily partition sorted by
`(sym, ts, old_pos)` with a `.parted` slice index. Historically the seal was a
single synchronous rewrite: the first INSERT into the next day performed the
whole permutation inline, under the partition/write lock, so every INSERT in a
rollover burst queued behind a multi-second rewrite. This document records the
background-seal design that removes that rewrite from the INSERT and apply
paths, its correctness model, and the before/after latency measurements.

Implementation lives in `src/bg_seal.rs` (one global coordinator/worker) with
thin call sites in `src/cluster.rs`, `src/table.rs`, `src/sql/catalog.rs`,
`src/sql/exec.rs`, `src/repl/apply.rs`, `src/repl/snapshot.rs`, and `src/lib.rs`.

## 1. Split: cheap fence + enqueue, expensive build, short publish

An INSERT that rolls the day now does only two cheap things:

1. **Capture a fence** (no lock held): current generation name, physical row
   count, `LayoutDesc`, tombstone state, schema version.
2. **Enqueue a job** on a single background worker (`std::sync::mpsc`, bounded
   by one worker; no blocking send). Duplicate auto-seal triggers for the same
   `(root, date)` while a job is still queued **coalesce** into that job — at
   most one queued (hence one in-flight) temp generation per partition, so a
   late-row burst after rollover cannot queue unbounded duplicate builds.
   Explicit `SEAL TABLE` (`fail_fast`) jobs never coalesce.

The worker:

3. **Builds** a new generation in a `.seal-tmp-*` directory by streaming the
   source columns into `(sym, ts, old_pos)` order and writing a fresh `.parted`.
   This holds **no** lock that INSERT, COPY, or SELECT need. Worker panics are
   caught (`catch_unwind`): the job settles with an error instead of stranding
   every later barrier waiter forever.
4. **Publishes** in two phases. The bulk of any late-row tail is merged into
   the built generation *before* any guard is taken; only rows appended during
   that copy merge under the guard, so the guarded section stays short even
   with a large tail. For a handle-targeted publish the guard order is
   `commit_guard` → `seal_publish` → `writers` (the same order snapshot
   creation uses). Measured worst publish time is 69 ms at 50 M rows
   (standalone; 0 ms in the manual/Raft benches) — see §4.

`cluster::build_sealed_generation` and `cluster::publish_built_generation` are
shared by the background path and explicit `SEAL TABLE`, so they produce
byte-identical files; `cluster::seal_partition_dir` remains for offline/generic
paths.

## 2. Correctness model

- **Fence / late rows.** At publish the worker re-reads the partition. If only
  the physical row count grew (plain late appends), the new rows are merged as
  a tail after the built body — **including when the fence carries tombstones**:
  the body already filters them (their bits address only pre-fence rows; no
  DELETE can apply before the publish), and tail rows carry no tombstone bits.
  Rebuilding over fence+tail instead would sort the tail into the body on a
  node that published late while a peer that published first keeps it as tail —
  timing-dependent bytes. Any other change (new tombstones, generation flip,
  layout/schema change, truncation) forces a **rebuild** from the current
  state. Late rows are never dropped
  (`late_rows_during_build_are_merged_as_tail`,
  `tombstone_fence_late_row_tail_merges_byte_identical_to_sync_seal` compares
  the published generation byte-for-byte against the synchronous seal + tail).
  The bulk of a large tail is merged before any guard is taken; only rows
  appended during that copy merge under the writers guard, keeping the
  publish itself short. Variable-numeric columns tail-merge as rebased
  offset/blob pairs (`varnum_column_background_build_and_late_tail`).
- **DELETE / layout barriers.** A DELETE computes successor-bitmap positions
  against a settled layout. Standalone `execute_delete` and replicated
  `apply_log_record_inner` call `bg_seal::wait_all_settled` before a
  layout-sensitive DELETE so the post-seal generation is settled first.
  *Settled* waits have **no timeout escape**: an earlier 30 s timeout that
  proceeded against the pre-seal layout on expiry was a correctness hole
  (wrong bitmap positions, divergence) — waiting longer is slow but correct,
  proceeding is neither. DELETE holds a refcounted auto-seal hold on its date,
  so a background decision never discards an in-flight DELETE.
- **ALTER / DROP / RENAME / COPY.** Auto-seal defers a partition whose
  in-place transaction tail is open, and COPY preflight excludes the dates it
  is landing; seals for those dates happen at commit once rows are live.
  Rename/drop retire the `TableHandle`; a scheduled job whose handle is stale
  is a no-op. All catalog state changes run under the same commit gate the
  publish uses.
- **Snapshots.** `SEAL_PUBLISH` (`cluster::seal_publish_guard`) serialises the
  generation flip with snapshot file walks. Order is fixed everywhere:
  `seal_publish` **before** `writers` (create_snapshot and the background
  publish both follow it) so the two cannot deadlock. Two further rules make
  the manifest seq honest under asynchronous seals: `create_snapshot` first
  **settles all in-flight seals** (after draining the pipeline and taking the
  repl write lock, before taking `seal_publish`) — `applied_seq` advances when
  a `SealPartition` record is *applied* (scheduled), so capturing seq with a
  publish pending would copy pre-publish files under a seq that already
  includes the record and replay would miss that publish forever (generation
  numbers and layout epochs permanently one publish behind). And the publish
  itself holds the handle's **publish gate** (write) across flip + cache
  invalidation + watermark adjustment
  (`commit → seal_publish → publish_gate → writers`), so a snapshot
  acquisition (gate read) either pins the whole pre-flip state — old
  generation, live tombstone pointer, pre-vacuum watermark — or starts only
  after the adjustment. A straddle would leak tombstones (old generation,
  pointer already removed) or read as `visible > physical` corruption (new
  generation, stale watermark); both were observed before this rule
  (`delete_equivalence` clustered shape). A snapshot never copies a
  half-published generation (`backup_snapshot` 7/7, `raft_chaos` byte-identity
  across all nodes).
- **Deterministic publish counts.** Generation numbers and layout epochs are
  derived from the publish count, so the count must be a function of the log,
  not of timing: record-driven seals **never coalesce and never skip**
  (`already_sealed` de-dup and queued-job coalescing apply only to standalone
  `Target::Table` triggers, which have no log record). Re-delivery of the
  same `SealPartition` record (restart replay with a lagging persisted
  `applied_seq`, Raft re-delivery) is deduped by log seq per partition
  (`Slot::last_record_seq`) — scheduling it twice would bump epoch/generation
  past every peer and fence later DeleteCommits.
- **Post-vacuum checkpoint.** The integration apply path checkpoints
  `applied_seq` after a filtering seal so restart replay never replays
  pre-seal appends into the compacted tree. With asynchronous seals the
  checkpoint moves to the publish: after a vacuum flip is durable, the worker
  fsyncs and marks the applied seq synced (via the engine's registered
  `ReplState`) *before* waking barrier waiters. Without it, restart replay
  false-diverges on the first pre-seal overlapping Append
  (`group_commit` vacuum/restart tests).
- **Explicit `SEAL TABLE`.** Always rewrites (no `already_sealed` shortcut) so it
  remains the synchronisation point that invalidates pinned DELETE/SELECT
  snapshots. It schedules a `fail_fast` job and waits for its result; a build
  error is propagated to the caller (fault-inject checkpoints 1–3). This is a
  user command, not the INSERT path.
- **Shutdown / crash.** The build writes only to a temp generation; a crash
  before publish leaves the old `CURRENT` intact and the temp dir is cleaned on
  next open (`cleanup_partition_generations` removes `.seal-tmp-*` dirs). A
  `SealPartition` record is durable in the WAL before ACK, so a replay after
  crash re-schedules the seal. One worker, one temp generation per
  `(root, date)` (queued duplicates coalesce), `already_sealed` de-dup for
  auto-seals (re-checked in the worker before building). Coordinator slots are
  retained per distinct sealed partition — bounded by the number of distinct
  partitions ever sealed in the process, not by row volume or trigger rate.
- **Disk full / failure.** A failed build leaves the day **unsealed**; auto-seal
  retries up to 5 with bounded backoff (`failed_build_leaves_day_unsealed_and_is_retried`,
  `diskfull_paths` 7/7). A failed explicit seal returns the error; the caller
  may retry. No partial generation is ever published.

## 3. Replicated apply and the partition-scoped barrier

`SealPartition` is unchanged on the wire. On apply (leader and followers) it
only validates and enqueues a background build — applying the record is short
on every node. Followers therefore **do not stall applying seal records**.

Determinism needs one invariant, stated in **canonical WAL coordinates**:
`Append.start_row` means *the post-seal physical count of the partition at
that record's log position* (synchronous-seal semantics). A publish that
**vacuums tombstones** shrinks the physical count, so it must never fall
between a same-partition INSERT's `start_row` reservation and its apply —
on either side. A non-vacuum publish only permutes the body (count
unchanged), so appends never need to wait for the build. The barrier is
exactly that split:

- **INSERT path** (`Append`, or a `Batch` of only `Append`s — `SeqAlloc` /
  `Noop` marks group-commit prepends are layout-neutral pass-throughs):
  wait **only** for pending **VACUUMING** seals of the exact
  `(table, date)` partitions the record touches
  (`bg_seal::wait_pending_vacuum`). An Append into day 11 does not wait on
  a seal of day 10 at all, and a late Append into a day whose seal is
  building *without* tombstones does not wait either — it lands as tail
  and the publish tail-merges it.
- **Group-commit reservation (leader).** The manual-INSERT reserve sites
  and the pipeline submit path likewise wait out pending vacuum seals of
  the touched partitions *before* seeding `start_row`s (a seal scheduled
  between the early pre-wait and the reservation would otherwise seed
  pre-vacuum positions that the post-vacuum partition LogGaps on apply).
  `bg_vacuum_publish_never_splits_reservation_and_apply`
  (`tests/group_commit.rs`) pins this interleaving deterministically.
- **All other layout-sensitive records** (DELETE, ALTER, DROP, RENAME,
  COPY, transactions, mixed batches): `bg_seal::wait_all_settled` — no
  timeout escape (see §2). `collect_insert_targets` returning `None`
  (anything beyond Append/SeqAlloc/Noop) takes this path.
- **Explicit `SEAL TABLE`** waits its own job settled
  (`wait_seal_result_settled`) rather than an arbitrary deadline.

An early implementation used `wait_all` for *every* record; the first burst
INSERT into day 11 then waited for the whole day-10 build
(manual 50M: 12 153 ms, Raft 50M: 6 183 ms, author's bench). The
vacuum-scoped barrier is what keeps INSERTs flowing.

**Follower apply stall estimate.** Steady-state rollover apply adds no wait
beyond the publish itself (measured ≤69 ms worst case at 50 M rows, §4). The cases that wait for a build are: a late
Append to a partition whose **vacuum** seal is still in flight (blocks at
apply until the publish — up to the ~5 s a 50 M-row seal takes — then
applies with the canonical post-vacuum `start_row`), and any non-INSERT
layout-sensitive record while *any* seal is building. These are
rare/cold paths, not the rollover burst, and are reported here rather
than hidden. A failed vacuum seal on one node still diverges that node's
layout until the layout-fence resync — the same failure mode as a failed
synchronous seal, now asynchronous (see §6).

## 4. Measurements — longest INSERT latency at day rollover

`examples/rollover_bench.rs` fills one day with `rows` rows, then issues a
burst of 20 × 1 000-row INSERTs into the next day and reports the maximum
statement latency. Both builds were produced on the Linux bench host
(release, exclusive `flock`): "before" is the pre-change integration tip
(synchronous inline seal), rebuilt for this measurement with the same bench
harness minus its `bg_seal` stats tail; "after" is this worktree. Latencies
are wall-clock milliseconds.

| rows/day | standalone before → after | manual before → after | Raft before → after |
|---|---|---|---|
| 1 M  | 52 → **0** ms | 66 → **0** ms | 61 → **1** ms |
| 10 M | 648 → **0** ms | 664 → **0** ms | 692 → **2** ms |
| 50 M | 4 347 → **1** ms | 4 705 → **1** ms | 3 648 → **2** ms |

The longest INSERT latency is now independent of partition size (0–2 ms),
whereas before it was the inline seal duration and grew linearly with the
day's row count. Each after-run also confirms the build really ran after the
latencies were captured: `bg_seal::stats()` shows `builds ≥ publishes ≥ 2`
(replicated modes: `builds = publishes = 2`, `rebuilds = 0`), `retries = 0`
everywhere, and worst `max_publish_ms` of 69 ms (standalone, 50 M) — a 0 ms
result is not a skipped seal.

**Steady-state fill throughput (same runs, 50 M rows).** Removing the seal
from the INSERT path does not tax the fills that pay for it: standalone
35.62 s → 32.26 s (1.40 → 1.55 M rows/s), manual 50.67 s → 49.75 s
(0.99 → 1.00 M rows/s), Raft 66.41 s → 65.58 s (0.75 → 0.76 M rows/s; the
first after-run measured a 103.29 s outlier that a same-conditions rerun —
after 65.58 s vs baseline 68.02 s back-to-back — did not reproduce). The 1 M
and 10 M fills are likewise within noise before/after in all three modes.

## 5. Verification

All commands run on the Linux bench host (shared target dir, `flock` on the
bench lock for every build/test run).

- Gates (group-commit tree, §4): `cargo fmt --check` ✅,
  `cargo clippy --all-features --all-targets -- -D warnings` ✅, full
  `cargo test --all-features --no-fail-fast` ✅ (**1154 passed, 0 failed,
  18 ignored**). Focused suites: `bg_seal` 6/6, `bg_debug` 1/1, `auto_seal`
  1/1, `group_commit` 18/18, `backup_snapshot` 7/7, `replica_consistency`
  11/11, `raft_cluster` 61 passed / 3 ignored, `cluster_storage` 7/7,
  `diskfull_paths` 7/7, `delete_equivalence` 18/18 (three consecutive runs
  after the publish-gate fix in §2).
- Gates (pub/sub-integration merge tree, §6): fmt ✅, clippy ✅, full suite
  ✅ (**1293 passed, 0 failed, 19 ignored**). Focused: `pubsub_replay` 21/21,
  `pubsub_wire` 6/6, `pubsub_throughput` 3/3, `bg_seal` 7/7, `group_commit`
  18/18, `backup_snapshot` 7/7, `diskfull_paths` 7/7, `replica_consistency`
  11/11, `auto_seal` 1/1, `cluster_storage` 7/7, `window_join` 10/10,
  `delete_equivalence` 18/18, `raft_cluster` 63 passed / 3 ignored. One
  10 M rollover re-check post-merge (`flock -x`): standalone max INSERT
  **0 ms**, Raft **1 ms** (builds/publishes confirmed, retries 0).
- `scripts/raft_chaos.py --seed 1|2|3`: all **PASSED** on both trees —
  leader kill, network partition, rolling kill, and full-cluster cold
  restart; final data dirs byte-identical across all three nodes.
- `scripts/crash_torture.py --mode standalone --seed 7`: on the
  group-commit tree it completed all five kill/restart cycles and all
  three `SEAL TABLE` + kill phases with acked counts intact; its 25 284
  reported failures were **all** in the then-stale `.schema` audit (zero
  non-schema failures). On the pub/sub-merge tree the harness audit was
  updated upstream and seeds 7 and 11 both report **PASSED** outright.

## 6. Limitations / follow-ups

- The chaos harnesses are Windows-oriented (`.exe` names, `taskkill`); on
  Linux they were driven via symlinks and a `taskkill`→`kill -9` PATH shim. The
  repo scripts were not modified.
- `select_stream` timing tests (statement_timeout / cancel) are flaky under
  load: in this session different members of the pair failed in isolated
  runs (`cancel_request_aborts_stalled_stream`,
  `stalled_stream_statement_timeout_frees_blocking_thread` — stall-timing
  races), while the final full-suite run was clean (1154/0). They do not
  touch the seal paths.
- **Publish/subscribe interaction (fixed in the pub/sub merge).** A
  background seal is not a data commit: it advances no subscription
  cursor and feeds no hub entries, and the WAL-seq feed is unaffected
  by generation flips (incl. vacuum) — covered by
  `seal_rollover_and_delete_during_subscription`. Three merge bugs
  were found and fixed: (1) handle swaps (ALTER/RENAME) and restarts
  at the checkpoint head left the new handle's `publish_seq` at 0, so
  a LIVE resubscribe replayed retained WAL history and then hit the
  already-passed alter record (duplicates + spurious end) — the
  horizon now seeds from the old handle, advances to each meta
  record's seq in the apply path, and floors at `applied_seq` for
  LIVE starts; (2) in-memory subscriptions never noticed
  ALTER/DROP/RENAME (no WAL invalidation records exist there) and
  hung forever — the producer now checks handle identity after
  draining the ring and ends with the usual X control row;
  (3) a disk table on a WAL-less embedded engine hung silently —
  `SUBSCRIBE` now fails fast with `0A000`. ASOF/WINDOW JOIN across a
  parked seal publish read coherent generations
  (`asof_and_window_join_across_paused_seal_publish`).
- `scripts/crash_torture.py`'s `.schema` audit was updated upstream
  for the `#table`/`#version` header format in the pub/sub merge;
  seeds 7/11 pass outright there.
- A single global worker serialises all background seals. That bounds memory
  and disk (one temp generation at a time) but means many simultaneous day
  rolls queue; this was not a bottleneck at the measured loads.
- **Failed vacuum seal divergence.** If a background build that would vacuum
  tombstones fails (disk full) on one node but succeeds on peers, that node's
  layout diverges until a layout-fence resync — the asynchronous form of the
  old synchronous-seal failure mode, retained knowingly. Auto-seal retries
  (5×, bounded backoff) cover the transient case; a persistently failing node
  needs operator attention exactly as a persistently failing sync seal did.
- Coordinator slots are retained per distinct partition for the process
  lifetime (bounded by distinct partitions sealed, not by triggers or rows).
- A crash in the narrow window between the `CURRENT` flip and the
  `.layout` write can epoch-mismatch on reopen and take the pre-existing
  fence/resync path — the same window the inline seal always had; this
  change neither widens nor narrows it.
- Non-vacuum late appends never wait, so under a sustained late-row stream
  to a sealing partition the publish tail-merge (bulk pre-merged outside
  guards, remainder under the writers guard) is the only added cost; a
  DELETE/ALTER arriving mid-build invalidates the fence and forces one
  rebuild from live state (bounded by the 5-attempt retry loop).
- An explicit `SEAL TABLE` racing an ALTER/RENAME swap settles as a no-op
  (retired-handle check in the worker): the swap's own rewrite produces the
  sealed generations, so the partition is sealed when the command returns,
  but the seal job did not run. Holding the commit lock across the explicit
  wait instead would deadlock against the worker's publish (waiter holds
  commit, publish wants commit) — the guard is now held only while
  scheduling, and the publish re-takes it.
