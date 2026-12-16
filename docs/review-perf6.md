# Independent review — perf6 (COPY/INSERT deadlock, unique index, Raft commit guards)

Reviewer: Hy4 flash. Branch `review/perf6` = `fix/perf5` head `7ec7204` (merge of `main`).
Product source (`src/`) was **not** modified. My harnesses/logs are under
`scripts/review_perf6/`; remote work dirs `~/bench/wt-review-perf6-srv` (server
192.168.5.40) and `~/bench/wt-review-perf6` (laptop 192.168.5.56), ports
19850–19899 only. Started 14:30 UTC; written 15:45 UTC.

## Verdict

**NO-GO for an unconditional merge at this point.** I found **no correctness
violation in the Raft guard change** in everything that completed: unique
violations were enforced once, no duplicate keys, no acked row lost in the
completed races, and the 100k-key delete/reseed + restart index behaves
exactly like a rebuilt index. But two of the explicitly required stress items
were **not completed** (30 rounds of scenario (a) and of the leader kill-9
scenario (e)), and a reproducible **MED** reliability problem (Raft DDL/
write `40001` timeouts at ~4 s under concurrent load) aborted several runs.
The merge itself looks correct; fmt/clippy are clean; the two full suites
are 2198/0 and 2197/1 (the single failure is a proven test-only flake).

Blockers before final sign-off:
1. Finish 30 rounds of (a) and (e) with the harness fixed for `40001`
   retry and node-set comparison (my runs reached 7 and 2 rounds).
2. Explain/fix the recurring `40001 "write timed out after 4s; outcome
   unknown"` on DDL under a multi-cluster load; determine whether the guard
   change widens this window.
3. Decide on the memory-limit privilege issue (finding M-1 below).

If the owner accepts (1)–(2) as environment/test-harness limitations, the
code evidence I have supports merging; I cannot certify the untested rounds.

## What changed and why (as reviewed)

* `src/sql/exec.rs`: global lock order delete → commit → write gate →
  pipeline barrier in all COPY commit/abort paths; table guards dropped
  immediately after `pipeline_submit`, before `await_pipeline_reply`
  (`commit_raft`, `commit_txs_group_raft`, `raft_abort_tx`); manual abort
  takes table guards before `log_and_apply`; `abort_open_txs_on_leader`
  collects log indices and waits after dropping gate+barrier.
* `src/sql/indexes.rs`: cache fingerprints hold strong `Arc`s of
  deleted/updated state (no address ABA); `encode_range` skips tombstones;
  write-path tail is a sorted prefix + bounded unsorted suffix; sort-merge /
  galloping membership.
* `src/sql/mem_budget.rs`: `LIMIT_OVERRIDE` is `Option<u64>` so `SET ... = 0`
  disables instead of falling back to the engine default.
* Merge `7ec7204`: two conflict hunks in `src/sql/exec.rs` (comment +
  test blocks). I verified **both parents' test blocks are present** in HEAD:
  from `main`, `delete_pk_index_rebuilds_under_delete_lock`,
  `captured_records_validation_accepts_live_and_rejects_stale_or_bad`,
  `flush_capture_restores_undo_and_aborts_on_stale_layout` (lines 49312,
  50531, 50722); from `fix/perf5`, `copy_commit_race_paused_first_committer_loses_under_guard`,
  `concurrent_copy_commits_same_unique_keys_one_winner`,
  `concurrent_copy_vs_insert_unique_no_deadlock`,
  `concurrent_manual_copy_abort_vs_insert_no_deadlock` (lines 50102–50322).
  The resolved comment describes the combined delete+commit ordering. Full
  suite compiles and passes, so no parent's code was lost at compile level.

## Gates (actual output)

Server (flock + timeout wrappers, `CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`):

* `cargo fmt --check` → `FMT_EXIT=0`.
* `cargo clippy --all-features --all-targets -- -D warnings` → `CLIPPY_EXIT=0`,
  `Finished dev profile in 49.98s`, 0 `error` lines.

Full `cargo test --all-features --no-fail-fast` (laptop, cached target):

* Run 1 `SUITE_R1_EXIT=0`: **2198 passed, 0 failed** across 185 targets.
* Run 2 `SUITE_R2_EXIT=101`: **2197 passed, 1 failed** (`--test
  delete_equivalence`). Raft targets green in **both** runs:
  `raft_cluster.rs 65/0`, `replica_consistency.rs 11/0`,
  `transactions_repl.rs 3/0` (also `indexes.rs 44/0`, `memlimit.rs 7/0`,
  `cancel.rs 22/0`).
* The single failure `mem_insert_during_scan_survives` panicked at
  `tests/delete_equivalence.rs:410` "timed out waiting for the DELETE pause
  lock". The test file documents a process-global one-shot `PAUSE_BUSY`
  guard that must not be used by concurrently running tests; the sibling
  `mem_copy_during_scan_survives` was in flight at the same time. Isolated
  rerun (`--test delete_equivalence mem_insert_during_scan_survives --exact
  --test-threads=1`): **1 passed, 0 failed**. Classified as a test-harness
  flake, not a product defect.

## Findings

### M-1 (MED) — any client can disable an operator-set memory limit; no role gate exists

Operator limit is set with `--query-memory-limit-bytes N`; any session can
override it with `SET esuyo_query_memory_limit = 0`. `resolve_query_memory_limit`
(`src/pg/mod.rs:3702`) reads the session param with no privilege check, and
`mem_budget::LimitOverride::new(0)` now means "disabled". `is_superuser` is
hardcoded `on` (`src/pg/mod.rs:435`) and `CREATE ROLE ordinary LOGIN` returns
`42601` on this branch, so an "ordinary user" cannot be created here — the
requirement that an ordinary user not bypass the operator's limit is therefore
**not enforceable today**, and if roles are added without a GUC privilege
check, any login will be able to bypass it.

Repro (`scripts/review_perf6/mem_probe.py`, server with
`--query-memory-limit-bytes 1048576`):
```
COPY 100k rows into a UNIQUE table        -> err 53200
SET esuyo_query_memory_limit = 0; SHOW    -> "0"
same COPY                                 -> ok
fresh session, same big COPY               -> err 53200   (SET is session-scoped)
SET esuyo_query_memory_limit = 1048576     -> 53200 again
CLI flag 0                                 -> unlimited, SHOW "0"
```
Positive: session scoping and CLI `0` match the documented "0 = off" meaning.

### M-2 (MED) — Raft DDL/write `40001` timeouts under concurrent load

Repeated under a shared-node load (3-node clusters plus several harnesses):
`CREATE TABLE ...` / `INSERT ...` return `40001 outcome unknown: write timed
out after 4s` or `leader state machine lagging (applied_seq=94 <
wal_last_seq=95); statement not proposed`. This aborted `race_harness.py`
raft kind2 at round 5 (after 4 clean rounds), the parallel raft kind3 at
round 4, and my Raft COPY/INSERT probe at round 9 (after 9 clean rounds).
The race harness at a 90 s join deadline recorded one "hang" whose threads
were blocked on `INSERT ... ON CONFLICT` while the server answered
`SELECT 1` in 4 ms — re-running the same round with a 160 s deadline passed
in 67 s, so that particular hang was deadline pressure, not a wedge.
I could not determine whether the guard change contributes to the 4 s
timeout window; no such timeouts appeared in the standalone/manual 60-round
runs.

### L-1 (LOW) — full-suite flake in delete_equivalence pause hook

See Gates: `mem_insert_during_scan_survives` fails only when run concurrently
with `mem_copy_during_scan_survives` (process-global `PAUSE_BUSY`); isolated
rerun passes. Test-only; no product change needed, but the suite is not
deterministic under default parallelism.

## Original races (independent re-runs)

Using a port-patched copy of the author's `scripts/review_perf4/race_harness.py`
(`scripts/review_perf6/race_harness.py`), server debug binary:

* standalone kind 2, 60 rounds, N=20000: **60/60 passed, 0 fails**
  (`SUMMARY ... rounds_passed=60/60 fails=0`). EXACTLY one winner per round,
  count == expected, no duplicates.
* manual kind 3, 60 rounds, N=2000 after fixing the join deadline:
  **60/60 passed, 0 fails**. A first attempt at JOIN_DEADLINE=90/N=20000
  recorded hangs; a single full-N round completed in 66.64 s with a 160 s
  deadline, so the 90 s deadline was too short. The 0A000 "ON CONFLICT DO
  UPDATE requires a conflict target" responses are the documented perf4
  MED-2a behaviour, not a hang.
* kind 4 under CPU load (12 busy-loop processes, own PIDs, killed after):
  **20/20 passed, 0 fails**.
* Raft kind 3, 3 nodes, 30 rounds, N=500: **30/30 passed, 0 fails**
  (`SUMMARY mode=raft rounds_passed=30/30 fails=0`, 15:47 UTC).
* Raft kind 2, 3 nodes: **incomplete**. A DDL-retry-patched run (`r2c`,
  N=200) completed 4 clean rounds before I stopped it to meet the time
  limit; earlier `r2-30b` completed 4 rounds then hit the M-2 DDL timeout;
  an earlier attempt at N=2000 recorded one hang at a 90 s join deadline
  with 40001 lagging errors. **I cannot claim 30/30 for kind2.**

## Raft commit-guard ordering probes (my own)

`scripts/review_perf6/raft_order_probe*.py`, three nodes, debug binary,
`--raft-read-mode none` for cross-node comparison.

* (a) two concurrent COPYs/INSERTs of the same 2000 keys through the leader:
  **7 completed rounds clean** (`succ=1/8`, rows==expected, no dups, values
  correct), plus 9 rounds from an earlier run whose oracle flag had a
  tuple/key comparison bug but whose rows/expectation counts matched.
  Two later runs (N=500, N=100) reached 7 and 3 clean rounds before I
  stopped them; one earlier run stalled at round 7 with all three nodes
  showing the committed 500 rows (not diagnosed). **30 rounds not achieved.**
* (b) DELETE/UPDATE vs COPY commit, (c) explicit-tx conflicting UPDATEs,
  (d) rollback/cancel racing a COPY commit: implemented in the same harness
  but **not run** (time limit).
* (e) leader kill -9 during a COPY/INSERT stream, then restart and compare
  all three nodes to the acked set: **2 rounds attempted, both harness-
  inconclusive** — the nodes themselves were queryable and had equal counts
  (220/260 vs acked 180/220, i.e. extra committed-but-unacked rows, no
  missing acked row in manual spot checks), but my converge function failed
  on row ordering / read-mode behaviour. **30 rounds not achieved.**
* (f) group-commit path (16 parallel 2-table explicit-tx COPY commits):
  one run stalled/hung; a manual query showed one node refusing reads with
  "not leader: leader read confirmation timed out" while two nodes had the
  expected 20 rows each. Inconclusive, not attributed to the patch.

Static review of the change: `pipeline_barrier_begin` holds the pipeline
submit lock and drains in-flight writers; the INSERT path takes
delete → submit (`src/sql/exec.rs:10431`, `10863`), and COPY commit takes
delete → commit → write gate → submit (`12631–12635`), so there is no new
ABBA cycle. Guards are dropped only after `pipeline_submit`, so the SM apply
of `TxCommit` can take the commit guard; the log order remains the
serialization point. `abort_open_txs_on_leader` and `raft_abort_tx` now wait
for `wait_for_seq` off-lock. I did not find a lost ordering guarantee by
code reading; the incomplete dynamic tests are the limitation.

## Original stale-index / delete-reseed fix

`scripts/review_perf6/delete_reseed_probe.py`, standalone, **100000 keys**,
8 concurrent clients (4 COPY + 4 batched INSERT into a UNIQUE-indexed
unkeyed table; a keyed table used for INSERT-only, COPY correctly returns
0A000). Six DELETE-all + reseed cycles: every cycle had 100000 rows, a fresh
key accepted, a real duplicate rejected `23505`, no false `23505`, zero
hangs. Mid-cycle server restart: recovered row count matched, fresh-key and
duplicate probes gave the **same results after dropping and rebuilding the
index**. `SUMMARY delete-reseed fails=0` on the corrected run.

## Memory limit '0' and roles

See M-1. No SQL role support exists on this branch (`CREATE ROLE` → 42601),
so the "ordinary user" part of the check could not be exercised; this is
reported plainly rather than claimed as passing.

## Speed (old vs new, laptop `~/bench/run/quiet`, 3 alternations)

Old: `~/bench/review-int14/esuyo-server`; new: release build of this worktree.
Timings via `scripts/review_perf6/bench_perf6.py`, medians of old/new:

| case | old | new | delta |
|---|---:|---:|---:|
| 100k single-row INSERT | 5084 rows/s | 5057 rows/s | -0.5% |
| COPY 5M rows | 1.559 M rows/s | 1.549 M rows/s | -0.6% |
| COPY 1M into UNIQUE table | 600601 rows/s | 930233 rows/s | +55% |
| 100k INSERT into UNIQUE-index table | 2568 rows/s | 3742 rows/s | +46% |
| 8-client mixed load (30 s) | 11849 rows/s | 11810 rows/s | -0.3% |

All non-improved cases are inside the 3% threshold; unique-index paths are
substantially faster. Each measurement ran with `quiet`; no `flock -x` was
used. Release build finished in 3m32s (`BUILD_REL_EXIT=0`).

## What I did not do / limitations

* Did not complete 30 rounds of Raft scenario (a) or the kill-9 scenario (e);
  did not run scenarios (b), (c), (d) standalone; group-commit (f) is
  inconclusive. These are the main gaps and are why the verdict is NO-GO.
* Did not attribute the `40001` timeouts to a specific commit (no bisect, no
  gdb/perf/ptrace on this shared machine).
* Did not test with an ordinary SQL role (feature absent).
* No builds/tests ran on Windows; only the two permitted Linux machines were
  used, no `/mnt`, no sudo, no other hosts, no `~/.ssh`.
* Target/data directories of my runs were deleted at the end; every server
  process I started was terminated.

## Cleanup

All processes I started on both machines were terminated (verified no
remaining `esuyo-server`, `cargo`, `race_harness` or `raft_order_probe`
processes for my worktrees). On the server I removed my `target/` and
`runs/` (`rm -rf target runs`), leaving 23 MB of logs/scripts and 71 GB
free on `~/bench`. On the laptop I removed
`/dev/shm/review-perf6-target`, `/dev/shm/review-perf6-rel-target` and
`~/bench/bench-perf6`; `/dev/shm` is back to 173 MB used of 32 GB and no
`review-perf6` target remains. No logs over 100 MB existed. Product source
was not edited; only `docs/review-perf6.md` and `scripts/review_perf6/*`
were added in the worktree.
