# Review perf8 — independent adversarial review of the Raft commit-guard ordering fix

**Reviewer:** independent reviewer (Hy4), adversarial — author's report and design doc treated as claims to re-derive, not facts.
**Branch / tree:** `review/perf8` = `fix/perf8` (author DeepSeek), HEAD `9937ea5` (merge of `main` into `fix/perf8`); product commit under review `3651308`; `main` = `fe270b3`.
**Date started:** 2026-12-16 19:33 UTC. **Verdict:** pending (see §9).

No product source (`src/`) was modified by this review. Review-owned artifacts: this document and `scripts/review_perf8/`.

## 1. Scope and method

The perf8 commit (`git diff 3651308^ 3651308 -- src/sql/exec.rs`) changes exactly two functions:
`CopyTxState::commit_raft` and `commit_txs_group_raft`. `docs/design/RAFT-COMMIT-GUARDS.md`
claims the new global order is

```
per-table delete_guard -> Raft write_gate -> pipeline barrier (submit lock ->
    wait_applied_through_log) -> per-table commit_guard (sorted) -> precheck ->
    pipeline_submit -> DROP commit_guard -> await_pipeline_reply ->
    DROP delete_guard -> DROP barrier -> DROP gate
```

and that this closes both perf7 findings: scenario (a) duplicate unique keys (delete guard
must stay held across the reply wait) and scenario (f) apply<->proposer deadlock (commit guard
must not be held across `pipeline_barrier_begin`'s apply wait).

I read the diff line by line and then audited every path that takes a delete guard, a commit
guard, the write gate, or the pipeline barrier (both the Raft runtime in `src/repl/raft.rs` and
the manual variant in `src/repl/state.rs`), plus the state-machine apply paths in `src/sql/tx.rs`
and `src/repl/apply.rs`, the DDL path in `src/sql/exec.rs`, the abort paths, and the new
regression test.

## 2. Lock graph derived from the code

**Legend:** `D` = per-table `delete_guard` (reentrant); `C` = per-table `commit_guard`
(reentrant); `G` = Raft `write_gate`; `B` = pipeline barrier (holds the submit lock, drains
in-flight reservations, runs `wait_applied_through_log`, sets `barrier=true`); `W` = manual
`ReplState` write lock; `P` = publish tier (`seal_publish_guard -> publish_write_gate ->
table.writers`). Multi-table paths acquire table guards in ascending table-name order.

| Path | Acquisition order | Held across reply/apply wait? |
|---|---|---|
| `commit_raft` (exec.rs:12657) | `D -> G -> B -> C`, verify+submit, **drop C**, await reply, drop D/B/G | D, G, B (C dropped first) |
| `commit_txs_group_raft` (exec.rs:13250) | all `D` (sorted) `-> G -> B` `->` all `C` (sorted), precheck+submit, **drop C**, await reply, drop D/B/G | D(all), G, B |
| `commit_standalone` (12336) | `D -> C`, inline apply, drop C before fsync | none (same-thread apply) |
| `commit_manual` (12595) | `D -> C -> B -> W`, inline apply/ack | guards held, no cross-thread apply wait |
| `commit_txs_group_standalone/manual` (12976/13194) | all `D -> C` sorted, inline apply | none |
| `create_index` / DDL (9081) | `D -> C` validate, **drop C**, `G -> B -> wait_applied -> propose` | D |
| `raft_abort_tx` (11153) | `G -> B`, submit, await reply inside block, drop G/B | G, B (no table guards) |
| `manual_abort_tx` (11353) | `D -> C -> B/W` | D, C before barrier |
| `raft_manual_abort_tx` (11351) | comment: TX_ABORT apply takes `C` via `tx_discard_registered` | n/a |
| `apply_tx_commit_inner` (tx.rs:1528) | `C -> tx_registry_lock` (+ publish tier) | SM thread, serial |
| `apply_tx_abort` / `tx_discard_registered` (tx.rs:1405) | `C` only | SM thread, serial |
| background seal/vacuum publish (bg_seal.rs:1454, bg_vacuum.rs:749) | `C -> P`, never D/G/B | n/a |
| ALTER publish (schema_alter.rs:3237,4015,4337) | `C -> P` | n/a |
| INSERT / COPY land / DELETE / UPDATE | `D -> C` (C released before `wait_all_settled` where needed, e.g. 9093, 9267-9433) | no cross-thread wait under C |

**Edges:** `D -> G -> B -> C -> P`. The only tiers that wait on another thread's apply are the
Raft commit paths (await reply, barrier's `wait_applied_through_log`) and `raft_abort_tx`. They
hold only `D/G/B` while waiting, never `C`. The apply side (`apply_tx_commit_inner`,
`apply_tx_abort`, `tx_discard_registered`) takes only `C` (+ publish tier) and never `D/G/B`.
Background publishes take only `C -> P` and never wait on `D/G/B`. Manual paths hold `C` before
`B` but apply on the same thread, so no proposer/applier cross-wait exists. Multi-table paths
sort both the delete-guard and commit-guard acquisitions by table name, matching the single-table
order (one table). I found **no ABBA cycle** introduced by this change.

## 3. Code-review findings

* **F1 (informational, correct):** moving `C` acquisition after `pipeline_barrier_begin`
  (exec.rs:12710 and 13290) is necessary and sufficient to remove the scenario (f) cycle. The
  barrier's `wait_applied_through_log` can no longer run while any table commit guard is held
  by that proposer. `C` is still held across `verify_unique_prepared`/`precheck_tx_group` and
  `pipeline_submit`, so log order remains the serialization point.
* **F2 (informational, correct):** keeping `D` held from before the precheck until after
  `await_pipeline_reply` closes the scenario (a) window. The apply side provably never takes
  `D` (`apply_tx_commit_inner` and `tx_discard_registered` take `C` only), so holding `D`
  across the apply wait cannot deadlock.
* **F3 (low, documentation only):** the comment in `raft_abort_tx` (exec.rs:11166-11170) says
  the gate+barrier are released "BEFORE waiting for SM apply", but `_gate`/`_barrier` are scoped
  around `await_pipeline_reply` (which the design doc correctly states waits for SM apply) and
  are dropped only after it. The code is safe (apply takes `C`, which is not held), but the
  comment contradicts the design doc. No behavioral fix needed.
* **F4 (low, test gap):** the new regression test ignores the `COMMIT` result of every
  transaction (`let _ = cc.simple_query("COMMIT")`), so it does not directly assert that
  exactly one of the k=0/k=1 pair fails with `23505`; it relies on the final row count. The
  final count does catch duplicate/missing commits, so this is a weak assertion, not a
  correctness hole.
* **F5 (observation):** `capture_active()` makes `pipeline_submit` return a preloaded dummy
  index 0 (raft.rs:2655-2659), so `await_pipeline_reply` returns immediately without waiting
  for apply. Unique-key COPY correctness in that mode relies on the keyed-capture machinery,
  not on the delete guard held here. This behavior predates perf8; unchanged by the patch.

No duplicate-key/lost-update window was found between precheck and submit on the changed paths:
a competing INSERT/COPY/UPDATE/DELETE must take `D` on the same table and is fenced for the
whole precheck-submit-apply window; pipelined INSERTs are additionally fenced by the barrier.
The multi-table sorted-guard order cannot form a pairwise cycle with the single-table paths.

## 4. Author scenarios a–h + 100-round scenario f

Harness: `scripts/review_perf7/raft_race_probe.py` (my copy in `scripts/review_perf8/`),
3-node Raft, debug binary `/dev/shm/perf8-dbg-target/debug/esuyo-server` copied to
`~/bench/wt-review-perf8/esuyo-server-dbg`, ports 20060–20280 on the laptop, data dirs under
`/dev/shm/perf8-runs/` deleted after each scenario. Driver `scripts/review_perf8/run_scenarios.sh`.
My first e/g/h attempt used invalid port bases (20100/20110/20120) and was rerun correctly;
those three rc=1 results are harness-argument errors, not product failures.

| Scenario | Command | Result |
|---|---|---|
| a | `SCENARIO=a ROUNDS=30 N=2000 TX_INSERT_DELAY_MS=16 PORT_BASE=20060` | **fails=0, unknown_writes=0**; per-round rows either 2000 or 50 (one winner), no `dup`, no 40001 |
| b | `ROUNDS=30 N=1000 PORT_BASE=20070` | **fails=0, unknown_writes=0** |
| c | `ROUNDS=30 N=1000 PORT_BASE=20080` | **fails=0, unknown_writes=0** |
| d | `ROUNDS=30 N=1000 PORT_BASE=20090` | **fails=0, unknown_writes=0** |
| e (leader kill -9) | `ROUNDS=30 N=500 PORT_BASE=20260` | **fails=0**, unknown_writes=11856 (all resolved by key readback), 30/30 leader kill/election/restart |
| f (100 rounds) | `SCENARIO=f ROUNDS=100 N=500 PORT_BASE=20260` | **fails=0, unknown_writes=0** — 100 rounds of the commit-guard-after-barrier shape clean; no wedge >20 s, no E40001 |
| g (follower kill -9) | `ROUNDS=30 N=500 PORT_BASE=20270` | **fails=0, unknown_writes=0** |
| h (DDL/index) | `ROUNDS=30 N=1000 PORT_BASE=20280` | **fails=0, unknown_writes=0** |

Every round checks full-table convergence across all 3 nodes, no duplicate unique key, acked
rows present, and SQLSTATE classification; scenario a/f are the two where perf7 found the
duplicate-key anomaly and the wedged cluster respectively. Both are now clean.

## 5. Harder adversarial probes

`scripts/review_perf8/unique_race_hard.py`: 200 concurrent clients split across INSERT,
COPY, UPDATE-of-key (`a = a + 500000`) and explicit-tx INSERT of the same 100-key range,
with `--max-connections 300` on each node, full-table dumps compared byte-for-byte on all 3
nodes, duplicate-key detection, E40001 count and stuck-worker detection. Run on the server
(debug binary, ports 20050–20065, data dirs under `~/bench/wt-review-perf8-srv/runs/` and
deleted afterwards).

* **No-kill, 10 rounds: `fails=0`.** Typical round: `rows=300` (= 100 keys + the ~1-3 winning
  updkey/tx variants), losers rejected with `23505`, `e40001=0`, no anomalies, all 3 node dumps
  identical, no duplicate key, no acked tag missing. This directly re-tests the perf7
  duplicate-key anomaly with 4× more writers than the author's probe.
* **Leader kill -9 variant, 10 rounds: harness limitation — NOT a valid correctness result.**
  The killer thread SIGKILLs the leader ~50 ms after the barrier while all 200 workers hold
  connections to that port; most then get `server closed the connection` / `NoneType` errors
  and never re-connect, so the post-kill convergence check sees `rows=0`. It reports
  `fails=0` only because connection errors are not counted as anomalies. Leader kill -9 is
  covered instead by author scenario **e** (30/30 clean, 11856 outcome-unknown writes resolved
  by key readback). I am not counting my kill variant as evidence of correctness.

Earlier laptop attempts of this probe were invalid: one collided with the timeout probe on
port 20260, and one exceeded the server's default `max_connections=100` (fixed with
`--max-connections 300`). Those invalid runs are discarded.

## 6. `raft fatal on write (channel closed)` — branch vs main (OPEN ITEM)

The reported run-2 death is **not caused by this patch; it reproduces on `main`'s binary**.
Method: `scripts/review_perf8/timeout_rate_probe.py`, `SECONDS=600 NCOPY=100 NCONFLICT=450`,
4 sequential runs on the shared server (load 0.7–4.1, effectively idle, suite slot free),
server disk 59–68 GB free throughout, binaries built from this tree and from a reverse-patch
reconstruction of `main` (both release, `--all-features`). Full 600 s each; data dirs under
`~/bench/wt-review-perf8-srv/timeout/` deleted after each run. Driver
`scripts/review_perf8/run_timeout_ab_srv.sh`.

| Run | Binary | 40001 ("write timed out" / other) | `raft fatal on write (channel closed)` | `failed-stop` / 25006 | Stuck workers |
|---|---|---|---|---|---|
| branch1 | branch | 5 / 0 | **0** | 0 / 25,760 (ordinary "not leader" after leadership moved to node 3) | 0 |
| main1 | main | 14 / 2 ("leader state machine lagging") | **0** | 0 / 7,370 ("not leader") | 6 |
| branch2 | branch | **0 / 0** | **0** | 0 / 0 | 0 |
| main2 | main | 4 / 1 | **1,119,846** | 1,119,845 / 2,316,775 | 0 (failed-stop loops fail fast) |

The fatal string appears in **main2 only** (1/2 main runs, 0/2 branch runs). Once it fires,
`failed.store(true)` in the bridge (raft.rs:3331-3337) puts every node into a permanent
`raft failed-stop state`, so all later writes return 25006 — exactly the author's described
symptom. The guard ordering does not touch the bridge loop, snapshot writes, or the `failed`
flag, so this is a **pre-existing bug on main**, not a blocker for perf8. The author's own
"run 2 died; cause not examined" is consistent with this.

Two earlier attempts of mine were discarded and are not evidence: (1) a laptop branch1 run
collided on port 20260 with my own first hard probe; (2) a laptop rerun filled the shared
`/dev/shm` (16 GB of probe data per run) and the server reported `No space left on device`,
which itself drove a raft failed-stop — a storage-exhaustion artifact, not the channel-close bug.
The valid A/B above used the server's cheap SSD and isolated port blocks 20070/20080/20090/20250.

Note: both binaries show ordinary `25006 "not leader"` when the probe keeps writing to the
initially elected leader after leadership moves; the probe does not re-find the leader. These
counts are a harness property, not a data-integrity or availability regression of the patch.

## 7. Gates on the final tree

Run once on the shared server (`~/bench/wt-review-perf8-srv/src`, identical to the worktree
source) with `CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`, `CARGO_PROFILE_*_DEBUG=0`,
`CARGO_INCREMENTAL=0`, each wrapped in `flock -s -w 3600 ~/bench/bench.lock timeout <secs>`,
full suite additionally under `suite-slot-1.lock`. Driver
`scripts/review_perf8/run_gates_srv.sh`; logs in `~/bench/wt-review-perf8-srv/logs/`.
Test executables deleted after every run.

| Gate | Result |
|---|---|
| `cargo fmt --check` | **rc=0**, no output |
| `cargo clippy --all-features --all-targets -- -D warnings` | **rc=0**, `Finished dev profile in 39.07s` |
| Raft targets ×3 (`raft_cluster`, `replica_consistency`, `transactions_repl`) | **3/3 rc=0**. Each run: 65 passed / 0 failed / 3 ignored; 11/0/0; 4/0/0 (new test `raft_concurrent_multitable_tx_abort_does_not_deadlock ... ok` in all 3 runs) |
| `cargo test --all-features --no-fail-fast -- --test-threads=6` | **rc=0**; 188 result blocks, **2228 passed, 0 failed, 25 ignored** (includes the new test) |

Server disk stayed at 67–70 GB free throughout; no "no space" events.

## 8. Speed A/B

Laptop, every measurement under `~/bench/run/quiet`, 3 alternations old/new/old/new/old/new.
Old = `~/bench/review-int14/esuyo-server` (the pre-existing release named in the task);
new = this branch's release build. Medians of the 3 runs:

| Case | old | new | Δ (new vs old) |
|---|---|---|---|
| 100k single-row INSERT, plain table | 6.259 s | 6.199 s | −1.0 % (faster) |
| 100k single-row INSERT, UNIQUE table | 24.97 s | 14.26 s | −43 % (faster) |
| 5M COPY, plain table | 1.4933 s | 1.5076 s | +0.96 % (slower; within 3 %) |
| 5M COPY, UNIQUE-key table | 6.3481 s | 3.0479 s | −52 % (faster; matches the author's +54 % throughput claim) |
| 3-node Raft leader COPY 1M rows | 0.839 s | 0.807 s | −3.8 % (faster; per-alternation throughput +3.96/+3.34/+0.48 %) |
| 3-node Raft leader COPY 200k into UNIQUE table | 0.310 s | 0.256 s | −17 % (faster) |

No regression beyond 3 % in any case; the only case that moved against the branch is plain
5M COPY at +0.96 %. All six `quiet` runs returned rc=0. Note the comparison baseline is the
pre-existing `review-int14` binary, not a fresh build of `main`; the unique-path gains come
from the whole perf5–8 series, not only this guard change.

## 9. Verdict

**GO — merge `fix/perf8` into `main`.**

No correctness or availability defect was found in the change. The two perf7 blockers are
closed and independently reproduced as fixed:

1. **Duplicate unique keys (scenario a / perf7 finding 1): fixed.** Author scenario a 30/30
   clean; my 200-client mixed INSERT/COPY/UPDATE-of-key/tx probe 10/10 clean with identical
   full-table dumps, `23505` on all losers, zero duplicates, zero E40001. The deciding probe:
   `scripts/review_perf8/unique_race_hard.py` (no-kill variant).
2. **Commit-guard/apply deadlock (scenario f / perf7 finding 2): fixed.** 100 rounds of
   scenario f clean, no wedge >20 s; new regression test passes in all 3 targeted runs and
   in the full suite. Deciding test: `tests/transactions_repl.rs::raft_concurrent_multitable_tx_abort_does_not_deadlock`.
3. **Open item (`raft fatal on write (channel closed)`): not a blocker.** It occurred on main
   (1/2 runs), never on the branch (0/2). Deciding probe: `scripts/review_perf8/run_timeout_ab_srv.sh`
   (4 × 600 s). Recommend a separate issue on main for the permanent failed-stop state.
4. **Gates:** fmt, clippy `-D warnings`, 3× the three Raft targets, and the full suite
   (2228 passed / 0 failed / 25 ignored) all green on the final tree.
5. **Speed:** no regression >3 %; unique-key paths substantially faster.

Findings F1–F5 have severity at most "low / documentation / test-gap"; none blocks the merge.
I did not find a second writer slipping between precheck and submit on either changed path,
nor a lock cycle in the derived graph.

## 10. Cleanup

* Laptop: `/dev/shm/perf8-{dbg,rel,main-rel}-target`, `/dev/shm/perf8-runs`,
  `/dev/shm/perf8-timeout` and `/dev/shm/perf8-speed` deleted; no processes of this review
  remain (the remaining `esuyo-server` processes on 19771/20549 belong to other workers).
  `~/bench/wt-review-perf8` retains only logs, scripts and the three copied binaries (~243 MB).
* Server: full-suite executables deleted after every run; hard-probe and timeout data dirs
  deleted by the drivers; `~/bench/wt-review-perf8-srv/timeout-*.out` logs deleted after their
  summaries were copied into this document (the 324 MB `main2` log in particular). The 8.7 GB
  `~/bench/wt-review-perf8-srv/src/target` (cargo's default target dir for the gates) was also
  deleted; the remaining server workdir is 185 MB. Free disk was 59–69 GB throughout (well
  above the 20 GB floor).
* Worktree: only `docs/review-perf8.md` and `scripts/review_perf8/` added; no product source
  touched, no git state mutation.

## 11. What I did not do / limitations

* The hard probe's **leader-kill variant is not valid evidence** (connections pinned to the
  killed leader; not reconnected) — leader kill-9 is covered by author scenario e instead.
* The 600 s A/B used two runs per binary, not more; a rarer main-only or branch-only failure
  could still exist. The server was shared (though load was 0.7–4.1), not a dedicated idle box.
* The timeout probe does not re-find the leader after a leadership change, so large `25006`
  counts are expected in both binaries and are not interpreted as a regression.
* I did not bisect the pre-existing main `channel closed` failure beyond locating the
  `failed`-flag path in `src/repl/raft.rs`.
* The "old" speed baseline is the pre-existing `review-int14` release, not a fresh `main`
  build; unique-path speedups are attributable to the whole perf5–8 series.
* I did not run the full suite on the laptop (server slot rules), nor cargo on the Windows
  machine; all builds/tests ran on the two allowed Linux machines.
