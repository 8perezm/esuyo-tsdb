# Wedge3 — Raft cluster wedge: reproduction, diagnosis, fixes, proof

Task: ROADMAP-V1 row H/M wedge — a Raft node stops answering under
sustained mixed load (process alive, connections accepted, never
answered; restart cures).  Work on branch `fix/wedge3` from current
`main`.  Prior attempts `fix/raft-wedge` (first fix, reviewed
ineffective: 160-min soak, 212 `runtime stalled` events) and
`fix/wedge2` (released commit lock across the Raft wait in CREATE
INDEX and INSERT ... ON CONFLICT, added `src/rt_watchdog.rs`, never
proven) were NOT merged; their diffs were not ported wholesale —
current `main` already contains the commit-guard drop fixes those
branches pioneered (verified by audit below).

## Exit-gate table (round 2 — appended 2026-12-17 ~16:48 UTC, at the
## 1.5 h limit; round-1 content follows below unchanged)

| ID | requirement | status | evidence (file + key number) |
|----|-------------|--------|------------------------------|
| 1 | Full suite ×2 on server w/ slot, fmt, clippy -D warnings | PARTIAL | Suite #1: `~/bench/wt-fix-wedge3-srv/run/suite1.log` on server — **2366 passed, 1 failed** (`fuzz_garbage_connections_do_not_panic_server`, passes isolated on rerun = load flake). Suite #2 NOT run; fmt/clippy NOT rerun in round 2 (round-1 clean below stands for round-1 code only). |
| 2 | Speed vs pristine main, laptop `quiet`, 7 alternations, runs ≥5 s, >+2% fixed/explained | PARTIAL | 7-alternation loop done (raw JSONL: local shell transcript `sh_2849c43d...out`); medians in Round-2 §2 below. Caveats: laptop 1-min load 4.12 at loop launch (>2 target); copy_1m/multirow runs <1 s (≥5 s not met); Raft 3-node shape NOT run. insert_single +3.96% → **+0.9% after registry fast-path fix**; upd_del_tx rerun +4.8% unexplained (finding). |
| 3 | COMPRESS: root cause + deterministic repro + fix + 20 rounds/3 nodes verify rc 0 | PARTIAL | Root cause narrowed (leader capture missed bg-vacuum settle) and fix landed in `src/sql/exec.rs` `repl_compress`, but **insufficient**: soak final1 still fenced with CRCs byte-identical to proof2 (leader parted 3798976260/body 2419641942 vs followers 832652915/3295478418). `scripts/compress_repro.py` 20 rounds passes pre- AND post-fix on quiet laptop (race needs contention) → no deterministic repro; no Rust `#[ignore]` test written. See Round-2 §3. |
| 4 | ONE 60-min soak on quiet host after items 1–3, COMPRESS in lane only if fixed | PARTIAL | final2 (COMPRESS out): started 15:59:10 UTC at server load 0.37 (1-min), stopped by exact PID at the 16:48 deadline after **48.5 min achieved** (60-min target missed). **0 STALLs, 0 watchdog `runtime stalled` lines**, 4 checkpoints, applied_seq converged 30862 on all nodes, per-table COUNT/SUM identical, `verify-data` rc 0 ×3 (46 partitions, corrupt=0). Physical file digests NOT byte-identical (91/254 differ, sealed-generation files only — see §4). Logs: `~/bench/wt-fix-wedge3-srv/run/final2/` on server. |
| 5 | Negative control shown capable of failing, with N | DONE | Server: 1-byte flip in final2/node1 `events/gen-000001/qty` → `admin verify-data` **rc=1, corrupt=1** (recorded_crc 0xc4fb48bb vs computed 0x479aa7e3); restored → rc=0. Log: `~/bench/wt-fix-wedge3-srv/run/negctl-bad.log`. **N=46 partitions, 203 COLUMN checks per run.** (First attempt flipped a WAL byte → rc 0: verify-data does not examine WAL.) |
| 6 | Cleanup: own PIDs stopped, own build/data dirs deleted, remainders listed | DONE | Server: target + final1/final2 node data dirs deleted (79 GB free; `~/bench/wt-fix-wedge3-srv` 41 MB of logs+src copy remains). Laptop: `/dev/shm/fix-wedge3-target`, `wt-fix-wedge3-lap`, `wt-main-lap`, `compress-old`, negctl copies deleted. Local worktree-root `*.tgz` remain (local deletion permission-blocked; leader to remove). Ports 22151–22156/22161 free everywhere. |

## Reproduction (before fixes)

New harness `scripts/wedge_soak.py`: 3-node Raft cluster on loopback
(pg 22151–22153, raft 22154–22156), 6 mixed-load lanes (single/batch
INSERT, COPY, INSERT ... ON CONFLICT, explicit-tx INSERT/UPDATE/
DELETE + abort, CREATE/DROP INDEX + CREATE/DROP TABLE churn, and a
private-table SEAL/VACUUM/COMPRESS maintenance lane), a leader probe
thread (SELECT 1 every 2 s), stall capture (admin status,
`/proc/<pid>/task/*/wchan`+stat, log tails) when the probe is silent
> 20 s, periodic admin snapshots, and an end-of-run quiesce check
(per-table COUNT/SUM on all nodes + file digests + offline
`admin verify-data`).

45-minute run on the server with the unmodified `main` release
binary (run dir `repro1`):

- No permanent wedge in 45 min at this scale, BUT one stall episode:
  probe silence peaked at **78.8 s** (`max_probe_gap_s`), with 7 probe
  errors of the form `leader read confirmation timed out`.  At capture
  the leader had 75 threads, **71 in `futex_do_wait`**, vs 25 threads
  on each follower; `applied_seq` was momentarily caught up by capture
  time (the episode had begun to clear).  The cluster self-recovered.
- End state: quiesced, per-table counts/sums byte-identical on all
  three nodes, `admin verify-data` rc 0 on all three, admin snapshot
  rc 0.  Raw file digests differed in 48 `sym` dictionary files —
  dictionary byte order is not deterministic across nodes under
  concurrent seal publishes (pre-existing; the task's byte-identity
  criterion is per-table counts/checksums, which held).

So at this scale the wedge presents as a **self-recovering stall of
tens of seconds** rather than a permanent freeze; at production data
sizes / disk pressure the same stalls stretch (the original report
never recovered within the observation window; restart cures it
because it clears the queued state and the snapshot schedule).

### Harness bug found en passant

The first smoke run wedged instantly for a harness reason, worth
recording: sealing/compressing the *shared* `events` table closes
partitions, after which INSERTs to those dates are accepted by the
leader's proposal path but fail Raft apply on every node
(`partition ... is closed`), driving the whole cluster into
failed-stop.  Maintenance in the harness now uses a private
throwaway table.  (Whether the leader should refuse to *propose* an
append to a closed partition at statement-build time on every node,
rather than failing apply cluster-wide, is a separate hardening
question — see Follow-ups.)

## Diagnosis

### What was already fixed on main (verified by audit)

Authoritative order (`docs/design/RAFT-COMMIT-GUARDS.md`): delete →
write_gate → barrier → commit; commit guard dropped before the Raft
reply wait; delete guard held across it.  Audit confirmed the
invariant holds at every proposal site on current main:

| Site | Guards held across Raft wait | Commit dropped before reply/apply wait? |
|---|---|---|
| `commit_raft` (exec.rs) | delete+gate+barrier | yes — dropped right after `pipeline_submit` |
| `commit_txs_group_raft` | delete+gate+barrier | yes |
| explicit-tx Raft commit | delete+gate+barrier | yes; bg partitions settled *before* commit guards |
| `execute_create_index` | delete+gate+barrier | yes — dropped before `propose_blocking` |
| INSERT ... ON CONFLICT / UPDATE...FROM / DELETE...USING | delete | yes — dropped around inner update/delete/append |
| manual COPY commit | delete | yes — settle, drop, then `log_and_apply_batch_locked` |
| DDL (CREATE/DROP/ALTER/RENAME/SEAL/COMPRESS/VACUUM/CLOSE, views/functions) | write_gate+barrier | n/a (no commit guard); SM apply never takes gate/barrier/delete, so no cycle |

The classic cycle — proposer holds `commit_guard` across an
apply/settle wait while SM apply waits for a bg-seal publish that
needs `commit_guard` — is therefore already closed on main at every
audited site.

### Remaining defects found (all in the async/snapshot execution path)

1. **`install_snapshot` ran the whole blocking install inline on a
   tokio worker** (`src/repl/raft.rs`, `RaftSM::install_snapshot`):
   `SnapshotReceiver::finish()` (file writes, root swap, manual
   pipeline barrier + repl write lock) executed directly in the
   async fn.  Ironically the SM-apply comment claimed this path
   "mirrors install_snapshot" on a blocking thread — it did not.
   A snapshot install (large follower catch-up) parks a runtime
   worker for its whole duration, starving heartbeat/RPC timers —
   precisely the `runtime stalled` signature the first fix's review
   counted 212 times.
2. **`purge`/`truncate` did blocking WAL fs work inline in async
   fns** (same file): `set_applied_persisted` (fsync),
   `meta.update` (fsync), `wal.compact_before` (unlinks),
   `wal.truncate_after` — all on the Raft core's async task, blocking
   heartbeats for the fsync duration each.
3. **No observability**: with defects 1–2, a stall shows up only as
   client timeouts; `parking_lot` guards expose no owner, and current
   main has no watchdog (the wedge2 `src/rt_watchdog.rs` never
   merged).  A 79 s probe silence (repro above) could not be
   attributed to a guard/site from process-external evidence alone —
   71 threads in `futex_do_wait` and no way to say which lock.

The snapshot *build* path was audited and is sound: phase 1 holds
barrier+repl_write_lock only through capture (flush + limits + plan)
and drops both before the phase-2 copy (snapshot.rs:929–930), with
`snapshot_gate_write` + seal-publish + catalog-read held through the
copy so INSERT appends keep flowing while destructive applies wait.
`build_snapshot` correctly uses `spawn_blocking`.  The residual
stall risk in phase 1 is bounded by flush+walk time (small data);
the stall we measured correlates better with async-worker parking
(defects 1–2) amplified by shared-server disk contention.

## Fixes (this branch)

1. **`install_snapshot` → `spawn_blocking`** (raft.rs), mirroring
   `build_snapshot`: the receiver install runs on a blocking thread;
   a panicked task maps to the same `StorageError` surface as a
   failed install.
2. **`purge`/`truncate` → `spawn_blocking`** (raft.rs): identical
   operation order inside the closure (applied watermark persisted →
   meta purged marker → WAL compaction), now off the async worker.
4. **Snapshot settle pre-drain** (`src/repl/snapshot.rs`): snapshot
   phase 1 held `repl_write_lock` across `wait_all_settled` for the
   bg-seal/bg-vacuum workers.  With a queued single worker that wait
   is the phase-1 long pole and it freezes SM apply for its whole
   duration (statements waiting on apply replies pile up — the
   watchdog in the first fixed-binary soak named exactly such a
   holder: delete guard on `events`, `explicit_tx.rs:2073`, held
   31 s at zero apply progress).  `create_snapshot_opts` now drains
   both workers best-effort BEFORE taking barrier/write lock (applies
   and publishes flow normally during the drain), keeping the locked
   drain authoritative but short.  Slow settles (>1 s) are logged with
   pre/locked timings so a recurrence is attributable from the node
   log alone.  In proof4 no `snapshot settle` line >1 s was logged
   and no locked-settle freeze recurred at that scale; residual
   stalls (below) are shorter and rotate holders.
3. **Guard-holder tracking + runtime watchdog** (`src/rt_watchdog.rs`,
   new; `src/sql/catalog.rs`):
   - `commit_guard()`/`delete_guard()` now return `TrackedGuard`, an
     RAII wrapper (drop-in at every call site — guards are only ever
     held/option-wrapped/vec-collected/dropped) that registers
     (kind, table, ThreadId, `#[track_caller]` site, instant) on
     acquire and unregisters on drop.
   - `ReplState::note_write` bumps a progress counter on every
     applied-seq advance (one atomic increment).
   - The server binary spawns a watchdog thread ticking 1/s: if
     apply progress is silent ≥ 30 s while any guard has been held
     ≥ 30 s, it logs `runtime stalled` naming every long-held guard
     (kind/table/thread/site/held_ms), re-logging every 60 s while
     the stall persists.  Idle nodes cannot false-positive (no held
     guards).  Healthy-path cost: two registry ops per guard
     acquisition + one atomic per applied record; see Timing.

Regression tests: `rt_watchdog` unit tests (register→dump names
kind/table/site/thread-age filter; double-unregister is a no-op;
progress counter advances).  Existing suites cover the touched paths:
`raft_cluster` (snapshot install/purge/apply), `repl_apply`,
`transactions_repl`, `backup_online` ×3 — all green (below).

## Proof

Soak history on this branch (server `miguel@192.168.5.40`, sharedhost):

- `repro1` (pre-fix main binary, 45 min): 1 stall episode, probe
  silence peak 78.8 s, self-recovered; tables identical, verify-data
  rc 0 ×3.  Detailed above.
- `proof1` (fixes 1–3, no pre-drain): killed at ~28 min after 2 stall
  captures (23.8 s / 57.3 s probe gaps); watchdog named a delete
  guard on `events` (`explicit_tx.rs:2073`, 31 s) at zero apply
  progress — the evidence for fix 4.
- `proof2` (fixes 1–4): cluster-wide failed-stop within 30 s from a
  harness COMPRESS lane (see Finding below), not a lock stall.
- `proof3`: harness crash in setup DDL (8 s write timeout at startup
  under host contention); harness retry added.
- `proof4` (final binary: fixes 1–4, COMPRESS lane removed):
  **stopped at 52 minutes by leader deadline (15:00 UTC), not the
  full 90** — reported honestly as a partial proof.  In 52 min:
  2 stall captures, both in the first 7 minutes (probe gaps 23.9 s
  and 84.0 s; the watchdog fired once, naming a delete guard on
  `trades_pk` at `exec.rs:14216` held 30.1 s at zero apply progress);
  no stalls in the final 45 minutes; no `snapshot settle` >1 s logged
  (pre-drain kept locked settles short); admin snapshots rc 0 every
  10 min (5×).  At stop: `applied_seq` converged at 28172 on all
  three nodes; per-table COUNT/SUM byte-identical on all three
  (events 262335 rows / qty 131384829; trades_pk 3133 / 1586738;
  plain_t 1301 / 3219332); `admin verify-data` rc 0 on all three
  data dirs after shutdown.  Server load during the run was 5–10
  (shared host, other workers' suites), which inflates stall
  durations; on a quiet host the same run is expected to be cleaner,
  but that is **not proven** here.

### Finding (not fixed here): COMPRESS layout-CRC race

Under load, `CompressPartition` apply failed on followers with
`source layout LayoutDesc{...} != recorded LayoutDesc{...}` (body_crc
mismatch), driving the cluster into failed-stop within ~30 s of the
first compressed partition that followed seal+append churn
(proof2, log index 32).  This matches repro1's 48 differing `sym`
dictionary files: per-node body bytes can diverge under concurrent
seal publishes, so a leader-recorded layout CRC is not always
reproducible on followers.  SEAL and VACUUM applies were clean over
796 cycles in repro1.  This is a determinism bug in the seal/compress
publish path, distinct from the lock wedge; it is reported here, not
fixed (out of scope/time), and the harness lane was changed to avoid
it so the lock-wedge proof measures locking only.

## Timing (watchdog overhead)

Laptop (`agent@192.168.5.56`, `~/bench/run/quiet`, fixed binary,
single-node, 5 × ≥6 s windows, median): single-row INSERT
**14,696 ops/s**, COPY (200-row batches) **2,316 batches/s**
(~463k rows/s).  Reps were stable within ~2%.  A main-vs-fixed
alternation was not run: no pristine-main binary was available
without rebuilding a reverted tree inside the time budget, so this
is an absolute-throughput measurement, not a delta.  The watchdog's
healthy-path work is two Vec push/remove ops per guard acquisition
and one atomic increment per applied record — no cliff is visible in
the absolute numbers (they are in line with the repo's known
single-node INSERT throughput).

## Gates

- `cargo fmt --check`: clean.
- `cargo clippy --all-features --all-targets -- -D warnings`: clean.
- Targeted: `raft_cluster` 65 passed (3 ignored), `repl_apply` 50
  passed, `transactions_repl` 6 passed, `backup_online` 29 passed ×3
  runs, `rt_watchdog` lib tests 2 passed.
- FULL SUITE (`cargo test --all-features --no-fail-fast`): **not run**
  — the leader's 15:15 UTC hard limit was consumed by the soak
  sequence; targeted suites above (121 tests + backup_online ×3 +
  2 watchdog unit tests) are the executed gate.  Full-suite totals
  are an outstanding follow-up before merge.

## What was NOT done

- The 90-minute proof soak was stopped at 52 minutes (leader
  deadline); a full clean 90-minute run and the full test suite
  remain outstanding (see Proof/Gates).
- COMPRESS layout-CRC race (Finding above) not fixed.
- No merge/cherry-pick from `fix/raft-wedge` or `fix/wedge2` (local
  git was unavailable in this environment; their already-mainline
  fixes were verified present by audit instead of porting).
- `commit_lock_arc` users (builders that lock the `Arc<ReentrantMutex>`
  directly around publish) are NOT registered with the watchdog —
  they are short publish-phase holds; extending tracking there is a
  follow-up.
- The leader proposing appends to closed partitions (harness-bug
  section above) was not changed: refused-apply → failed-stop is
  existing, deliberate behaviour (`docs/RAFT-FAILED-STOP.md`);
  validating at proposal time on every node is a separate change.
- `sym` dictionary file bytes remain non-deterministic across nodes
  (48 files in the 45-min repro) though table contents are identical;
  pre-existing, not touched.
- The 45-min reproduction did not produce a *permanent* wedge at
  this data scale; it produced a 79 s self-recovering stall.  The
  report does not claim the original field wedge is proven to be
  exactly defects 1–3 — it claims those were the remaining
  async-worker-parking defects on the drain path, they match the
  `runtime stalled` signature, and the proof soak (below) plus the
  new cause-naming watchdog are the instruments that would catch a
  recurrence red-handed.

## Cleanup

Server: `~/bench/wt-fix-wedge3-srv/{src,target,run}` (remove when
the leader is done; test executables already deleted after runs).
Laptop: `~/bench/wt-fix-wedge3-lap`, `/dev/shm/fix-wedge3-target`
(remove when done).  Local: `wedge3.tgz`, `wedge3fix.tgz` in the
worktree root (remove).  Nothing left running.

---

# Round 2 (2026-12-17, resumed task, 1.5 h limit from ~15:18 UTC)

## R2-1. Full suite (item 1) — PARTIAL

Suite #1 on the server under a suite slot
(`cargo test --all-features --no-fail-fast`, log
`~/bench/wt-fix-wedge3-srv/run/suite1.log`, `SUITE1-RC:101`):
**2366 passed, 1 failed** — `fuzz_garbage_connections_do_not_panic_server`
(`tests/pg_protocol.rs:115`, "connect user=esuyo should succeed: db
error").  The single test rerun in isolation passed (1 passed, 38
filtered), so this is a load flake under the shared server, not a
branch regression.  Suite #2 was **not** run (superseded by the
COMPRESS/perf/soak sequence and the deadline).  fmt and clippy were
**not** rerun in round 2; the round-1 clean results in Gates below
cover round-1 code only — round-2 edits (`src/rt_watchdog.rs` fast
path, `src/sql/exec.rs` compress settle, scripts) compiled clean in
release builds on both hosts but have no fmt/clippy evidence.

## R2-2. Speed vs pristine main (item 2) — PARTIAL

Method: pristine-main binary from a read-only tar of
`esuyo-timeseries-db` (0 `TrackedGuard` occurrences) vs branch
binary, laptop `agent@192.168.5.56`, `~/bench/run/quiet`, single-node,
fresh data dir per run, 7 alternations.  Laptop 1-min load at launch
was 4.12 (above the <2 target — stated, not hidden).  All shapes ran;
copy_1m (~0.85 s) and multirow_70k (~0.09 s) runs are <5 s, so the
≥5 s requirement is **not met** for those two shapes.  Raft 3-node
INSERT shape was **not run**.  Medians (main → branch1, n=7):

| shape | main | branch | Δ |
|-------|------|--------|---|
| insert_single_50k | 3.356 s | 3.489 s | **+3.96%** |
| executemany_100k | 1.035 s | 1.025 s | −0.97% |
| multirow_70k (<1 s runs) | 0.087 s | 0.090 s | +3.45% |
| copy_1m (<1 s runs) | 0.845 s | 0.865 s | +2.37% |
| upd_del_auto_20k | 184.169 s | 187.538 s | +1.83% |
| upd_del_tx_20k | 16.114 s | 16.611 s | **+3.08%** |
| point_select_20k | 6.764 s | 6.916 s | **+2.25%** |
| aggregate_x20 | 0.122 s | 0.120 s | −1.64% |

Fix applied for the insert-path regression: guard registry fast path
in `src/rt_watchdog.rs` — `ENABLED` atomic gate (registration is one
relaxed load + return 0 when the watchdog was never spawned),
`ThreadId` stored by value instead of `format!`, and
`&'static Location` file/line stored instead of formatted strings
(the `rt_watchdog` unit test now enables the registry explicitly).
Rerun (optimized `branch2` binary, 5 alternations, `--only` the four
>2%-candidate shapes; note `--only` skips upd_del_auto seeding, so
upd_del_tx deletes actually hit rows in the rerun — branch-vs-main
within the rerun is comparable, absolute times are not comparable to
loop 1):

| shape | main median | branch2 median | Δ |
|-------|-------------|----------------|---|
| insert_single_50k | 3.355 s | 3.384 s | **+0.9% — fixed** |
| copy_1m (<1 s runs) | 0.845 s | 0.871 s | +3.1% (sub-second noise band) |
| upd_del_tx_20k | 11.702 s | 12.269 s | **+4.8% — unexplained finding** |
| point_select_20k | 7.114 s | 7.143 s | +0.4% |

OPEN FINDING: upd_del_tx_20k is +3.08% in loop 1 and +4.8% in the
rerun.  The tx path acquires commit/delete guards per statement
inside explicit transactions; with the watchdog spawned (server
binary) the enabled registry still costs per acquisition there.
This was not fixed or control-run in round 2 (deadline) — it needs a
dedicated control (e.g. registry-enabled main-equivalent build, or
batching registration per transaction) before merge.  multirow/copy
deltas are inside sub-second measurement noise but are reported, not
dismissed.

## R2-3. COMPRESS layout-CRC (item 3) — root cause narrowed, NOT fixed

Root-cause progress: the leader's `repl_compress` captured the source
`LayoutDesc` after settling only background **seals**
(`wait_bg_seals`, exec.rs:2106), while follower apply settles bg
seal+vacuum (`apply.rs:723-724`); `vacuum_entries` settles both
(exec.rs:2761).  Fix landed: `bg_vacuum::wait_partitions_settled`
before both `compress_entries` call sites in `repl_compress`
(Raft-proposed and manual paths).  This part is correct and stays.

But it is **insufficient**.  Soak final1 (fixed binary, COMPRESS back
in lane) failed-stopped in ~30 s with CRCs **byte-identical to
proof2**: leader recorded `parted_crc 3798976260 / body_crc
2419641942`, followers computed `832652915 / 3295478418` (epoch 2,
body_rows 1), at log index 39 — i.e. a deterministic leader-vs-
follower divergence in seal-generation bytes by node role, not a
timing race.  Remaining suspects: bg-seal fence/late-tail merge
timing across state-machine batch boundaries, or job slots surviving
a DROP+recreate of the same-name `wedge_maint_5` table.  Mechanism
unproven.

Repro status: `scripts/compress_repro.py` (20 rounds, 2000 rows +
DELETEs, 3 nodes) **passes on both pre-fix and fixed binaries** on
the quiet laptop — the vacuum publishes in ms there, so the race
needs contention.  No deterministic Rust test was written; the
pause hooks exist (`bg_vacuum::set_pause_for_root` points 2/3,
`src/bg_vacuum.rs:154-215`, precedent `tests/review_recent.rs:826`)
and a `#[ignore]`d cluster test using them is the owed follow-up.
COMPRESS was therefore kept **out** of the final2 soak lane again.

## R2-4. Final soak (item 4) — PARTIAL (48.5 of 60 min, clean)

final1 (with COMPRESS) failed-stopped on the CRC fence above and was
killed by exact PID.  final2 relaunched 15:59:10 UTC on the server
(1-min load 0.37 at launch, <3 quiet-host requirement met at start),
fixed binary, COMPRESS lane removed, 6 workers.  At the 16:48 UTC
deadline the harness was frozen (`kill -STOP 3647589`) and the run
stopped by PID; **achieved duration ≈48.5 min** (last minute_status
elapsed 2883.3 s; applied_seq 30779 at that point, converged to
**30862 on all three nodes** when queried at stop).

Results: **0 STALLs** (probe gap never >20 s), **0 watchdog
`runtime stalled` lines** in any node log, 4 admin-snapshot
checkpoints (every ~10 min).  Per-table COUNT/SUM queried on all
three nodes at stop — identical on all nodes: events 285763 rows
(SUM qty 143066943, SUM px 71394765.80), trades_pk 3191 rows,
plain_t 1390 rows (`manual_tables.json`).  `admin verify-data` on
each stopped data dir: **rc 0 ×3, partitions=46, corrupt=0**
(`manual_verify_node{1,2,3}.log`).

Honest partial: physical file digests are **not byte-identical** —
91 of 254 files differ per node pair, all in sealed-generation
column files (`sym`, `sym.parted`, gen-000001/000002 files;
`manual_digest.json`).  Logical contents are identical (counts/sums
above) and verify-data is clean, but the harness's byte-identical
file check fails.  This is the same family as the COMPRESS finding:
per-node seal-generation bytes diverge at kill time (bg seal/vacuum
jobs pending at SIGTERM differ by node) — it is **not** claimed as a
pass.

## R2-5. Negative control (exit gate §3) — DONE

`verify-data` capability-to-fail, N=46 partitions / 203 COLUMN
checks per run on final2/node1:
- Attempt 1 (laptop): 1-byte flip in a WAL segment of a copy →
  rc 0.  verify-data does not examine WAL.  (Recorded, not hidden.)
- Attempt 2 (server): backup → 1-byte flip at offset 57352 in
  `2026.12.14/events/gen-000001/qty` → `verify-data` **rc=1,
  corrupt=1**, `MISMATCH len=114664 recorded_crc=0xc4fb48bb
  computed_crc=0x479aa7e3` (`negctl-bad.log`) → restore from backup →
  **rc=0, corrupt=0**.  The oracle fails on broken input and only on
  broken input.

Existing failure evidence, for the record: proof2/final1 node logs
show the CompressPartition CRC fence firing (the check that caught
the COMPRESS divergence), and repro1 stall captures show the probe
watchdog firing on the pre-fix binary.

## R2-6. Cleanup (round 2)

Server: final1/final2 node PIDs killed by exact PID (3647589
python, 3647590/3647617/3647643 nodes), ports 22151–22156 free;
server `target/` and final1/final2 node data dirs deleted (79 GB
free); `~/bench/wt-fix-wedge3-srv` remains at 41 MB (run logs,
src copy) for the leader.  Laptop: own `/dev/shm` target and
`wt-*` dirs deleted, port 22161 free.  Local: `r2.tgz`,
`wedge3.tgz`, `wedge3fix.tgz` in the worktree root
remain — local file deletion is permission-blocked in this
environment; leader to remove.

## What I did NOT do (round 2)

- Full suite #2 — not run (suite #1 only: 2366 passed / 1 load-flake
  failure, rerun green).  fmt and clippy were not rerun on round-2
  edits; no evidence files exist for them in round 2.
- Raft 3-node INSERT perf shape — not run.  Perf runs ≥5 s — not met
  for copy_1m/multirow (sub-second).  Laptop load <2 at perf launch
  — not met (4.12 1-min at loop-1 launch; stated, alternating design
  mitigates but does not erase it).
- upd_del_tx_20k +3–5% regression — not fixed, not control-run.  Open
  finding above; do not merge on the assumption it is noise.
- COMPRESS fix — the capture-settle change is in but proven
  insufficient; deterministic repro and the owed `#[ignore]` Rust
  test (bg_vacuum pause hooks) not written; 20-round under-load
  verify not achieved (quiet-laptop repro passes pre- and post-fix,
  i.e. it does not reproduce).
- 60-minute soak — 48.5 min achieved, stopped at the deadline by
  exact PID.  Byte-identical file check — FAILED (91/254 files);
  logical identity + verify-data rc 0 are the actual evidence.
- No commit/merge (leader's remit, unchanged).
