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
   by one worker; no blocking send).

The worker:

3. **Builds** a new generation in a `.seal-tmp-*` directory by streaming the
   source columns into `(sym, ts, old_pos)` order and writing a fresh `.parted`.
   This holds **no** lock that INSERT, COPY, or SELECT need.
4. **Publishes** under a short guard: `Table::with_writers_for_seal` takes the
   `writers` mutex only to drop/flush this date's cached writer, flip `CURRENT`,
   and drop the old generation. Measured publish time is **~1 ms** at all sizes.

`cluster::build_sealed_generation` and `cluster::publish_built_generation` are
shared by the background path and explicit `SEAL TABLE`, so they produce
byte-identical files; `cluster::seal_partition_dir` remains for offline/generic
paths.

## 2. Correctness model

- **Fence / late rows.** At publish the worker re-reads the partition. If only
  the physical row count grew (plain late appends), the new rows are merged as
  a sorted tail into the built generation. Any other change (generation flip,
  layout/schema/tombstone change) forces a **rebuild** from the current state.
  Late rows are never dropped (`late_rows_during_build_are_merged_as_tail`,
  `delete_during_build_triggers_redo_not_row_loss`).
- **DELETE / layout barriers.** A DELETE computes successor-bitmap positions
  against a settled layout. Standalone `execute_delete` and replicated
  `apply_log_record_inner` call `bg_seal::wait_all` before a layout-sensitive
  DELETE so the post-seal generation is settled first. DELETE holds a
  refcounted auto-seal hold on its date, so a background decision never
  discards an in-flight DELETE.
- **ALTER / DROP / RENAME / COPY.** Auto-seal defers a partition whose
  in-place transaction tail is open, and COPY preflight excludes the dates it
  is landing; seals for those dates happen at commit once rows are live.
  Rename/drop retire the `TableHandle`; a scheduled job whose handle is stale
  is a no-op. All catalog state changes run under the same commit gate the
  publish uses.
- **Snapshots.** `SEAL_PUBLISH` (`cluster::seal_publish_guard`) serialises the
  generation flip with snapshot file walks. Order is fixed everywhere:
  `seal_publish` **before** `writers` (create_snapshot and the background
  publish both follow it) so the two cannot deadlock. A snapshot never copies
  a half-published generation (`backup_snapshot` 6/6, `raft_chaos` byte-identity
  across all nodes).
- **Explicit `SEAL TABLE`.** Always rewrites (no `already_sealed` shortcut) so it
  remains the synchronisation point that invalidates pinned DELETE/SELECT
  snapshots. It schedules a `fail_fast` job and waits for its result; a build
  error is propagated to the caller (fault-inject checkpoints 1–3). This is a
  user command, not the INSERT path.
- **Shutdown / crash.** The build writes only to a temp generation; a crash
  before publish leaves the old `CURRENT` intact and the temp dir is cleaned on
  next open. A `SealPartition` record is durable in the WAL before ACK, so a
  replay after crash re-schedules the seal. One worker, one temp generation per
  `(root, date)`, `already_sealed` de-dup for auto-seals.
- **Disk full / failure.** A failed build leaves the day **unsealed**; auto-seal
  retries up to 5 with bounded backoff (`failed_build_leaves_day_unsealed_and_is_retried`,
  `diskfull_paths` 7/7). A failed explicit seal returns the error; the caller
  may retry. No partial generation is ever published.

## 3. Replicated apply and the partition-scoped barrier

`SealPartition` is unchanged on the wire. On apply (leader and followers) it
only validates and enqueues a background build — applying the record is short
on every node. Followers therefore **do not stall applying seal records**.

Determinism needs one invariant: a record whose row positions address a
partition P must be applied after a prior `SealPartition(P)` has published, so
the leader and every follower see the same physical layout at the same log
position. The barrier is deliberately scoped:

- **INSERT path** (`Append` or a `Batch` of only `Append`s):
  `bg_seal::wait_partitions(root, targets, 30s)` waits **only** for seals of the
  exact `(table, date)` partitions the record touches. An Append into day 11
  does **not** wait on a seal of day 10 (different physical rows).
- **All other layout-sensitive records** (DELETE, transactions, schema
  changes, mixed batches): `bg_seal::wait_all(root, 30s)`.

An early implementation used `wait_all` for *every* record; the first burst
INSERT into day 11 then waited for the whole day-10 build
(manual 50M: 12 153 ms, Raft 50M: 6 183 ms). The partition-scoped barrier is
what keeps INSERTs flowing; it is validated by `backup_snapshot` (oracle WAL
replay) and `raft_cluster` (58/58).

**Follower apply stall estimate.** Steady-state rollover apply adds no wait
beyond the ~1 ms publish. The only case that waits for a build is a *late*
Append to a partition whose seal is still in flight — then that one apply
blocks for the remainder of that partition's build (up to the ~5 s a 50 M-row
seal takes). This is a rare late-arrival path, not the rollover burst, and is
reported here rather than hidden.

## 4. Measurements — longest INSERT latency at day rollover

`examples/rollover_bench.rs` fills one day with `rows` rows, then issues a
burst of 20 × 1 000-row INSERTs into the next day and reports the maximum
statement latency. Built with `cargo build --release --features server
--example rollover_bench` on the Linux bench host (shared target dir). Baseline
is the pre-change server; "after" is this worktree, with the partition-scoped
barrier. Latencies are wall-clock milliseconds (release build).

| rows/day | standalone before → after | manual before → after | Raft before → after |
|---|---|---|---|
| 1 M  | 65 → **0** ms  | 62 → **1** ms  | 78 → **1** ms  |
| 10 M | 1 410 → **0** ms | 586 → **1** ms | 723 → **2** ms  |
| 50 M | 5 538 → **0** ms | 4 013 → **1** ms | 5 101 → **2** ms  |

The longest INSERT latency is now independent of partition size (0–2 ms).
Each run also confirms the build really ran after the latencies were captured:
`bg_seal::stats()` shows `builds = publishes ≥ 1`, `rebuilds = 0`,
`retries = 0`, `max_publish_ms = 1` — a 0 ms result is not a skipped seal.

## 5. Verification

- Gates: `cargo fmt --check` ✅, `cargo clippy --all-features --all-targets --
  -D warnings` ✅, full `cargo test --all-features --no-fail-fast` ✅
  (**1046 passed, 0 failed**). Focused suites: `bg_seal` 4/4, `bg_debug` 1/1,
  `auto_seal` 1/1, `backup_snapshot` 6/6, `replica_consistency` 11/11,
  `raft_cluster` 58/58, `cluster_storage` 7/7, `diskfull_paths` 7/7.
- `scripts/raft_chaos.py --seed 1|2|3`: all **PASSED** — leader kill, network
  partition, rolling kill, and full-cluster cold restart; final data dirs
  byte-identical across all three nodes at 4 400 / 5 150 / 4 500 rows.
- `scripts/crash_torture.py --mode standalone --seed 7`: cannot be used as a
  pass/fail gate because its `.schema` audit only accepts `name:type` lines,
  while the codebase writes design-§4.1 `#table`/`#version` header lines. The
  **baseline** binary fails identically (21 856 "bad .schema line" reports),
  and both builds fail only in that one category — no new invariant is broken
  by this work. This is a stale harness, not a regression.

## 6. Limitations / follow-ups

- The chaos harnesses are Windows-oriented (`.exe` names, `taskkill`); on
  Linux they were driven via symlinks and a `taskkill`→`kill -9` PATH shim. The
  repo scripts were not modified.
- `select_stream` timing tests (statement_timeout / cancel) are flaky under
  full-suite parallel load: different members failed in two runs, all passed
  repeatedly in isolation, and a later full run was clean (1046/0). They do
  not touch the seal paths.
- `scripts/crash_torture.py`'s `.schema` audit should be updated for the
  `#table`/`#version` header format before it can gate future changes.
- A single global worker serialises all background seals. That bounds memory
  and disk (one temp generation at a time) but means many simultaneous day
  rolls queue; this was not a bottleneck at the measured loads.
