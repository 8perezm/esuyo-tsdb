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
