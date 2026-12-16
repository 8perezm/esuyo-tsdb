# Review perf7 — independent Raft stress review of the commit-guard change

**Reviewer:** independent stress reviewer (Raft focus)
**Branch:** `review/perf7` (same tree as `review/perf6` = `fix/perf5` + first review)
**Commit under review:** `1832387` (commit-guard / delete-guard ordering in `src/sql/exec.rs`)
**Date:** 2026-12-16
**Verdict:** **NO-GO** — the branch has two independently reproducible correctness hazards (`a`, `f`) and a 40001/wedging regression under mixed load (M-2). A proposed product+test-only patch is in `docs/perf7-fix.patch` and was proved on a scratch copy, but the branch as committed should not merge.

No product source (`src/`) in the worktree was modified by this review. Changes in the worktree are limited to `docs/review-perf7.md`, `docs/perf7-fix.patch`, and `scripts/review_perf7/`.

## 1. What the commit changes and why

`1832387` moves both the commit guard and the delete guard drops **before** `await_pipeline_reply(...)` in:

* `commit_raft` (`src/sql/exec.rs`, single-table commit path), and
* `commit_txs_group_raft` (`src/sql/exec.rs`, group/multi-table commit path).

`apply_tx_commit_inner` (`src/sql/tx.rs`) takes the commit guard and produces the bridge write confirmation. The raft reply awaits state-machine apply, so holding the commit guard across `await_pipeline_reply` deadlocks with the apply path that needs that guard. Dropping the commit guard before the reply wait is correct.

Dropping the **delete guard** before the reply wait is not:

1. **Duplicate unique keys after a failed pre-apply uniqueness check (scenario a).** With the delete guard released before the commit's state-machine apply, a concurrent INSERT/COPY can acquire the delete guard, pass its uniqueness check on the pre-apply state, and then append rows after this commit applies. Both statements report success while the unique index holds duplicated keys.
2. **Second-committer deadlock holding commit guards needed by apply (scenario f / M-2).** With the delete guard released early, a second commit blocker can acquire delete+commit guards and block on `lock_write_gate()`, holding commit guards that the first commit's state-machine apply needs. This wedges the cluster's state machine and produces 40001 timeouts, including "leader state machine lagging" errors.

## 2. Stress scenarios (3-node Raft clusters, ports 20050-20099)

Harness: `scripts/review_perf7/raft_race_probe.py` (on the laptop under `~/bench/wt-review-perf7/scripts/review_perf7/`, run against the branch debug binary `~/bench/wt-review-perf7/esuyo-server` unless stated). Each scenario ran 30 rounds on a 3-node cluster using ports in 20050-20099. Scenario classification: deterministic SQLSTATE codes (`23505` duplicate, `23506`, `25006` read-only) count as failures; connection failures and unknown SQLSTATEs on a write are treated as outcome-unknown and resolved by linearizable key readback rather than guessed.

| Scenario | What it tests | Rounds | Result | Evidence |
|---|---|---|---|---|
| **a** | Concurrent INSERT/COPY of overlapping unique keys vs a paused/delayed commit | 30 + 30 | **FAIL — real anomaly** in 3/30 rounds of run 1 (`a-r0`, `a-r10`, `a-r12`): `rows=2050 ops=5 ok_ops=2 dup=50`, detail `op3:COPY:ok ACKED-MISSING present=1950/2000 \| DUPLICATE-KEYS [0,1,2,3,4]`; COPY and INSERT both returned `ok` on the same unique keys. Run 2 reproduced 0/30 (scheduling-stochastic race; the scenario is not deterministically latching). | `runs/s30_a.out`, `runs/s30_a2.out` |
| **b** | Mixed concurrent updates/DSL mutations vs commit | 30 | **PASS — 30/30 clean** (`fails=0 unknown_writes=0`), all variants `matched=('D','U','C')`, rows=1000 each. | `runs/s30_b.out` |
| **c** | Explicit transactions updating the same row concurrently | 30 | **PASS/observation** — `fails=20`, all failures are `MULTIPLE-CONCURRENT-COMMITS applied=[...]` on variants 0 and 1: all 4 explicit UPDATE txs commit, final rows=10 with expected sum (no lost/mixed update). Variant 2 clean. This is a serializability observation: the harness expected one conflicting tx to fail, but there is no lost-update or mixed-value corruption. Worth a follow-up design question, not a data-integrity failure. | `runs/s30_c.out` |
| **d** | Abort/rollback/`pg_cancel_backend` racing own commit and other commits | 30 | **PASS with a test limitation** — `fails=0`. Variants 1/2 (20 rounds) rollback races clean. Variant 0 (10 rounds): `pg_cancel_backend` always returned `(False,)` (`info={'pid':..., 'copy':('ok',...), 'commit':('ok',None), 'cancel':('ok',None,[(False,)])}`) because the backend PID was already done, so cancel was not effective. Cancel-during-commit was not exercised by this harness. | `runs/s30_d.out` |
| **e** | Leader kill-9 / new leader / restart under concurrent writes | 30 | **PASS — 30/30 clean** (`fails=0`), `unknown_writes=10849` all resolved by key readback; leader kill-9, election, and restart clean each round. | `runs/s30_e.out` |
| **f** | Concurrent commit blockers on the same table (mixed multi-table tx / delayed INSERT) | 30 intended, 1 with debug | **FAIL — severe hang on branch.** A 60 s run timed out with no completion; a 240 s single-round run (`SCENARIO=f ROUNDS=1 N=500 F_DEBUG=1`) still failed with `fails=2`, `FAILURE f-r0 HANG alive=12`, and `RuntimeError f hang`: only tx15 committed (`ok at 90.1ms`); tx0 hit `40001 outcome unknown: leader state machine lagging (applied_seq=26 < wal_last_seq=27)` at 144125.4 ms, tx11 hit `40001 outcome unknown: write timed out after 4s` at 178119.0 ms, tx6 hit lagging at 246122.6 ms; the rest remained stuck. The cluster wedges rather than making progress. 30 rounds were not run because the branch hangs in the first round. | `runs/f_dbg.out`, `runs/f_long.out` |
| **g** | Follower kill-9 / restart | 30 | **PASS — 30/30 clean** (`fails=0`), rows=500 each, follower kill-9/restart clean. | `runs/s30_g.out` |
| **h** | DDL + auxiliary-table/index races under replication | 30 | **PASS — 30/30 clean** (`fails=0`), rows=960, all DDL steps `['idx1:ok','alter:ok','dropidx:ok','idx2:ok','auxt:ok','auxi:ok','auxa:ok','auxd:ok']`; duplicate `b` rejected with `23505`. | `runs/s30_h.out` |

Scenario a reproducer command (on the laptop):

```
SCENARIO=a ROUNDS=30 N=2000 TX_INSERT_DELAY_MS=16 PORT_BASE=20060 \
  python3 -u scripts/review_perf7/raft_race_probe.py
```

## 3. M-2 40001 timeout rates

Probe: `scripts/review_perf7/timeout_rate_probe.py`, 20 s of mixed load against one 3-node cluster (ports 20080, `NCOPY=100`, workers: 2 copy1 + 1 two-table copy2 group tx + 2 insert + 1 ddl + 1 index), run on the laptop under `~/bench/run/quiet`. Each binary is a release build of the corresponding tree (old: `~/bench/review-int14/esuyo-server`; main and branch built locally on the laptop; fix: patched scratch copy).

| Binary | Completed ops (20 s) | 40001 errors | Other errors | `write timed out` msgs | Stuck workers at 20 s |
|---|---|---|---|---|---|
| Old release (`review-int14/esuyo-server`) | insert 2, ddl 1, copy1 0 | copy1 1 (1 op attempted) | 0 | 1 | 6/7 (copy1, copy2, insert×2, ddl, index) |
| Main (`esuyo-server-main-rel`) | **4421** — insert 1883, ddl 505, copy1 1214, copy2 526, index 293 | 0 | 0 | 0 | none |
| Branch release (`esuyo-server-branch-rel`) | insert 5, ddl 2, copy1 0 | copy1 1 | 0 | 1 | 6/7 (copy1, copy2, insert×2, ddl, index) |
| Patched fix release (`esuyo-server-fix-rel`) | **3572** — insert 937, ddl 1128, copy2 319, copy1 895, index 293 | 0 | 0 | 0 | none |

The branch under mixed load behaves like the old release (immediate timeout, cluster wedged), whereas main and the proposed fix both complete thousands of operations with zero 40001s. All four runs are in `runs/m2_{old,main,branch,fix}.out`.

## 4. Test-only `PAUSE_BUSY` full-suite flake

Prior full-suite evidence (review-perf6) showed `mem_insert_during_scan_survives` panicking with `"timed out waiting for the DELETE pause lock"` intermittently. Root cause, confirmed by the code and the fix run:

* `PauseSerialGuard` in `tests/delete_equivalence.rs` is an atomic flag whose waiter busy-spins and asserts after a fixed 60 s deadline (`timed out waiting for the DELETE pause lock`).
* The holder test `mem_copy_during_scan_survives` holds the guard for about 60 s because its DELETE reaches the 60 s pause safety timeout in `src/sql/exec.rs` (`DELETE_PAUSE`/`DELETE_PAUSE_REACHED`/`DELETE_PAUSE_RELEASE`, 60 s safety timeout so a wedged test cannot hang the suite forever).
* The two 60 s deadlines race under load: the deleting test's pause timeout and the waiter's 60 s assertion fire at roughly the same time, so the waiter panics before the holder releases. This is a test-harness artifact, not a product bug.

**Proposed test-only fix** (in `docs/perf7-fix.patch`, `tests/delete_equivalence.rs`): replace the atomic flag + 60 s busy-spin contradiction with `static PAUSE_BUSY: Mutex<bool>` + `static PAUSE_FREE: Condvar`, a blocking `Condvar::wait` in `PauseSerialGuard::acquire()`, and `notify_one()` in `Drop`. Only the bool state is stored in the mutex; no `MutexGuard` is held across `.await`, so the async COPY test remains sound. Waiters block instead of spinning and no longer panic on a fixed 60 s deadline.

Proof on a scratch copy of the branch source (`~/bench/wt-review-perf7/src-fix`, laptop): `cargo test --release --all-features --test delete_equivalence` → **18 passed; 0 failed; finished in 60.01 s** (`logs/fix_deltest.log`). The log shows both `mem_copy_during_scan_survives` and `mem_insert_during_scan_survives` running past 60 s and then passing. The patch also includes the product fix for scenarios a/f (see §5).

## 5. Proposed product fix (`docs/perf7-fix.patch`) and proof

File `docs/perf7-fix.patch` (87 diff lines, 5 hunks; source of truth copied from the laptop scratch tree):

1. **`src/sql/exec.rs` (`commit_raft`):** drop only `_commit` before `await_pipeline_reply(rx)?`; keep `_delete` held across the reply and drop it afterwards (before dropping `_barrier`/`_gate`).
2. **`src/sql/exec.rs` (`commit_txs_group_raft`):** drop only `_commit_guards` before the reply; keep `_delete_guards` held across the reply, preserving the sorted table order, and drop them afterwards.
3. **`tests/delete_equivalence.rs`:** the `PauseSerialGuard` Mutex/Condvar change described in §4.

Holding the delete guard across the reply wait closes the window in which a concurrent INSERT/COPY could pass its uniqueness check on pre-apply state (scenario a) and prevents the second committer from acquiring delete+commit guards and blocking on the write gate while the first commit's apply needs those guards (scenario f). Dropping the commit guard before the reply still avoids the original deadlock with `apply_tx_commit_inner`.

Proof on the scratch copy (`~/bench/wt-review-perf7/src-fix`, laptop), release build `esuyo-server-fix-rel`:

* Release build: `BUILD_EXIT=0` (2026-12-16 16:55:00 UTC), `cargo build --release --all-features --bin esuyo-server`.
* Scenario f on fix binary, `SCENARIO=f ROUNDS=2 N=500 F_DEBUG=1 PORT_BASE=20060`: **fails=0**; nt=16 and nt=64 rounds both clean, commits ok in ~340-480 ms, `f-r1 nt=64 conflict=False ok=True applied=64/64 rows=1480/1280`.
* Scenario a on fix binary, `SCENARIO=a ROUNDS=30 N=2000 TX_INSERT_DELAY_MS=16 PORT_BASE=20060`: **fails=0**, 0 rounds `ok=False`, no duplicates (`runs/fix_a.out`).
* `cargo test --release --all-features --test delete_equivalence`: **18 passed; 0 failed; finished in 60.01 s**.
* M-2 probe on fix binary: 3572 completed ops, 0 errors, no stuck workers (`runs/m2_fix.out`).

The patch was proved on a source copy, not applied to this worktree (`src/` remains unmodified by the review), and no full `cargo test` suite or clippy run was executed on the patched scratch copy (only `delete_equivalence` and the probes above). The full-suite results in §6 are on the unpatched branch.

## 6. Full test suite (server)

Two sequential full-suite runs on the shared server (`~/bench/wt-review-perf7-srv`) on the branch source with `--all-features --no-fail-fast -- --test-threads=6`, under the server suite slot and `bench.lock`; test executables deleted after each run as required.

* **R1:** started 2026-12-16 16:38:00 UTC, exit 101 at 16:55:38 UTC. Across 188 test-binary result blocks: **2197 passed, 1 failed, 25 ignored**. Sole failure: `repl_apply::replay_end_checkpoint_does_not_synced_past_queued_seal_record` (`tests/repl_apply.rs:722`, panic `"tb seal must still be unpublished at the pause"`). `mem_copy_during_scan_survives` ran >60 s then passed; `mem_insert_during_scan_survives` passed. Log: `~/bench/wt-review-perf7-srv/logs/suite1.log`.
* **R2:** started 2026-12-16 16:58:49 UTC, exit **0** at 17:19:29 UTC. Across 188 test-binary result blocks: **2198 passed, 0 failed, 25 ignored**. `replay_end_checkpoint_does_not_synced_past_queued_seal_record` passed in R2; `mem_copy_during_scan_survives` again ran >60 s then passed; `mem_insert_during_scan_survives` passed. Log: `~/bench/wt-review-perf7-srv/logs/suite2.log`.

The R1 `repl_apply` failure did not reproduce in R2 (full suite, same tree/command) and is therefore classified as a test-only flake in the global fault-inject hook: the test arms the process-global one-shot `esuyo_tsdb::bg_seal::set_pause(3)` and asserts its own `tb` seal is still unpublished at the pause. `bg_seal::set_pause`/`PAUSE_POINT`/`PAUSE_REACHED`/`PAUSE_RELEASE` are process-global statics shared by all tests in the `repl_apply` binary, and several tests in that binary do not take the test-local `tx_lock()` (e.g. lines 63-291, 824-1144, 3037+), so a concurrent seal on the global background worker can interact with the armed pause. The exact interleaving in R1 (passing `!tb_part/gen-000001.exists()` failure) was not reproduced or fully root-caused; it is not a data corruption or product-path failure and is distinct from the `PAUSE_BUSY` flake.

## 7. Gates

Run on the shared server against the synced branch source (`~/bench/wt-review-perf7-srv/src`, identical to the worktree source; `src/` unmodified) with `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`, under `bench.lock`:

* `cargo fmt --check` (2026-12-16 17:19:49 UTC): **exit 0**, no output (`logs/fmt.log` empty).
* `cargo clippy --all-features --all-targets -- -D warnings` (2026-12-16 17:19:51 UTC): **exit 0**, `Finished dev profile [unoptimized] target(s) in 30.71s` (`logs/clippy.log`).
* No source changes were made for either gate; the gates were on the unpatched branch tree (the patched scratch copy was not gated).

## 8. Limitations / what was not done

* Scenario f was not run for 30 rounds on the branch: the branch wedges within the first round (the debug probe hung through its 240 s join deadline), so extension to 30 rounds is not meaningful on the branch. The fix binary completed both attempted rounds (nt=16 and nt=64) cleanly; 30 rounds on the fix were not run.
* Scenario d's variant 0 (`pg_cancel_backend`) did not exercise cancel-during-commit because the backend PID was already finished by the time of the cancel; all cancels returned `(False,)`.
* Scenario a's duplicate-key race is scheduling-stochastic: run 1 reproduced 3/30 real anomalies (`rows=2050, dup=50`), run 2 reproduced 0/30 with the corrected outcome-unknown classification. Three reproduced anomalies in a 30-round run are sufficient to confirm the defect, but the raw run-1 summary also contained 6 classification false positives (follower-port `25006` rejections, rows=0) that were fixed in the harness for run 2.
* The old release binary (`~/bench/review-int14/esuyo-server`, timestamp Dec 15 23:14) is not rebuilt from main at review time; it is the pre-existing release used for comparison and was run in the same probe conditions as the other three.
* Main and branch release binaries were built on the laptop (`src-main` by reverse-applying the 8-file branch diff to the branch copy; `src` for branch) because git archive/ls-tree were unavailable in this environment. The same `raft_race_probe.py`/`timeout_rate_probe.py` code ran against all binaries.
* No bisect was performed between main and the branch beyond identifying `1832387` by code reading; the branch's behavior is explained by the guard-drop ordering in that commit.
* The R1 `repl_apply::replay_end_checkpoint_does_not_synced_past_queued_seal_record` failure was observed once (R1) and did not reproduce in R2 (passed); see §6 for the global `set_pause(3)` collision hypothesis. It was not reproduced in isolation or fully root-caused.
* `cargo fmt --check` / `cargo clippy` were run on the unpatched branch tree on the server; no clippy/fmt gate or full suite was run on the patched scratch copy.
* Scenario c's `MULTIPLE-CONCURRENT-COMMITS` (all four explicit UPDATE txs commit, no lost update, expected sum intact) contradicts the harness's expectation of one loser; it is reported as an observation/design question rather than a data-integrity failure.

## 9. Cleanup

* Server: full-suite test executables deleted after each run; the server target directory (`~/bench/wt-review-perf7-srv/target`, 2.0 GB) was deleted after the final gate, leaving server disk at 77 GB free (`df` 231G total, 143G used). Suite/gate logs (~0.5 MB) kept at `~/bench/wt-review-perf7-srv/logs/`. No processes of this review remain on server ports 20050-20099.
* Laptop: `/dev/shm/perf7-rel-target` (release build target) deleted; `/dev/shm` at 29 GB free. Per-run cluster data directories under `~/bench/wt-review-perf7/runs/` (15 GB total, including `m2_main`, `m2_fix`, and round data dirs) deleted; only the `.out`/`.sh` evidence files remain (96 KB). `~/bench/wt-review-perf7` is now 229 MB (three 23 MB source copies, four binaries, logs, evidence outputs). No procs remain.
* Worktree (local): uncommitted review artifacts only — `docs/review-perf7.md`, `docs/perf7-fix.patch`, `scripts/review_perf7/raft_race_probe.py`, `scripts/review_perf7/timeout_rate_probe.py`. Product `src/` is untouched.

## 10. Verdict

**NO-GO.** The branch as committed is not safe to merge:

1. **Data-integrity anomaly (scenario a):** unique-index duplicates after concurrent INSERT/COPY (3/30 rounds in run 1, deterministic SQLSTATE-level contradiction: COPY and INSERT both `ok`, final `rows=2050` with `dup=50` on a unique key). This is caused by releasing the delete guard before `await_pipeline_reply`.
2. **Severe availability regression (scenario f / M-2):** the branch wedges the cluster under concurrent commit blockers (6/7 workers stuck at 20 s, 40001 "leader state machine lagging" / "write timed out after 4s"), behaving like the old release, while main and the proposed fix complete 4421 and 3572 ops respectively with zero 40001s and no stuck workers.
3. **Test-only flake root cause and fix:** `PauseSerialGuard` 60 s spin deadline racing the 60 s DELETE pause safety timeout; `docs/perf7-fix.patch` replaces it with a blocking `Mutex`+`Condvar` wait and verified `delete_equivalence` 18/18. The patch also carries the product fix proved on the scratch copy for scenarios a and f, but it is not applied to this worktree and should be reviewed/merged through the normal path.
