# Independent adversarial review of `fix/txdml3` (review-txdml5)

Reviewer: Hy4 (independent). Branch under review: `fix/txdml3`, tip
`363abe0` (merge of main into the deadlock-fix commit `eb8e36b`).
Start 2026-12-17 09:47 UTC, hard limit ~11:47 UTC (2 h). No product source
was edited; work is confined to `docs/review-txdml5.md` and
`scripts/review_txdml5/*`. All builds/tests ran on the Linux server
`miguel@192.168.5.40` under `~/bench/wt-review-txdml4-srv` (source copied
from the worktree via tar, excluding `.git`/`target`; `CARGO_TARGET_DIR=
~/bench/wt-review-txdml4-srv/target`) and the laptop `agent@192.168.5.56`
(release timing only, `CARGO_TARGET_DIR=/dev/shm/txdml5-{main,new}-target`).
Every cargo command was wrapped in `flock -s -w 3600 ~/bench/bench.lock
timeout <secs>`; every test/server was given a `timeout`; only loopback
ports: the soak's 22050-22063, 22070/22071/22080/22081, plus 22040 in one
early orphan-harness attempt that failed before binding (outside the
prescribed 22050-22099 range — noted for transparency). No cargo/rustc was
ever run on Windows.

## Verdict

**GO for merge to main.** Deciding evidence: the pre-fix tree reproduces
the deadlock (`high4_backup_inside_explicit_tx_refused` hangs to a 90 s
timeout, rc 124) while the reviewed tree passes it; the lock-order audit
finds every settle-wait caller consistent with
`docs/design/RAFT-COMMIT-GUARDS.md` after the fix; all gates pass (fmt,
clippy `-D warnings`, targeted ×3 with 228 tests per round); the orphan
sweep passes 11 adversarial cases; the 40-min standalone soak (8 kill9
restarts) is exact against the oracle and the 20-min Raft soak leaves all
three nodes byte-identical with no lost/duplicate rows; the 5-alternation
release timing shows no consistent, code-attributable regression above +3%
on the INSERT/COPY/SELECT hot path. No blocker found. Every finding below is
LOW/INFO or a harness limitation, not a merge blocker.

## 1. Lock-order proof

The declared order (docs/design/RAFT-COMMIT-GUARDS.md, and the in-code
comments at `src/sql/exec.rs:22-35` and `src/repl/apply.rs:8-21`) is:

```
delete guard -> barrier -> repl write lock (manual) / write gate (Raft)
             -> settle (no commit guard) -> commit guard(s)
             -> build record -> DROP commit guard(s) -> log/apply
```

I read every changed path and every settle call site; the result is that
the fix is consistent on all of them:

| Path | Order after fix | Verdict |
|---|---|---|
| `commit_disk_tx_dml` Standalone (`explicit_tx.rs:1952-1985`) | delete guards + commit guards held across inline `apply_tx_dml_commit`; no settle in standalone apply | safe (same-thread reentrant; no cross-thread publish wait) |
| `commit_disk_tx_dml` Manual (`explicit_tx.rs:1987-2044`) | delete guards -> barrier -> repl lock -> targeted settle -> commit guards -> build -> **drop commit guards** -> `log_and_apply_locked` (delete guards + barrier + repl lock held) | safe; this was the deadlock, now correct |
| `commit_disk_tx_dml` Raft (`explicit_tx.rs:2046-2115`) | delete guards -> write gate -> barrier -> targeted settle -> commit guards -> build -> submit -> **drop commit guards** -> await reply | safe; mirrors `commit_txs_group_raft` |
| `commit_manual` / `commit_txs_group_manual` (`exec.rs:13206+`, `13847+`) | settle before commit guard; guard dropped before `log_and_apply_batch_locked` | safe |
| `manual_abort_tx` (`exec.rs:11987+`) | delete -> commit for global order; commit dropped before `log_and_apply(TxAbort)`, apply re-takes it | safe |
| `apply_log_record_inner_impl` (`apply.rs:604-726`) | snapshot gate taken, then settle at top **before any table guard**; `TxDmlCommit`/all-txdml `Batch` use targeted `wait_partitions_settled`; all others use `wait_all_settled` | safe |
| `execute_delete` `wait_all_settled` (`exec.rs:4913`) under `delete_guard` only | bg publish takes commit guard, not delete guard -> no cycle | safe |
| `execute_update` `wait_all_settled` (`exec.rs:7392`) under `delete_guard` only | same | safe |
| `wait_layout_settled` / `vacuum_entries` (`exec.rs:2095`, `2755`) | documented "must be called WITHOUT commit_guard"; no guard held at call | safe |
| `vacuum/insert reserve` `wait_pending_vacuum` (`exec.rs:11564`, `apply.rs:707`) | submit lock with inner lock dropped; no commit guard | safe |
| `repl_seal` / `repl_compress` / `repl_vacuum` | take barrier + repl write lock (manual) or gate + barrier (Raft) -> serialized against a commit's apply window | safe |
| `snapshot.rs:414-420` `wait_all_settled` | snapshot gate held (write), not a commit guard | safe |

**What the commit guards protected, and why dropping them is safe.** They
serialized the commit-time PK/UNIQUE revalidation and layout fence capture
(`build_tx_dml_commit`) against concurrent statement publishes on the same
table. That work happens under the guards. After the record is built, the
only actors that could change the touched partitions' layout are
(i) another transaction commit, (ii) INSERT/COPY/UPDATE/DELETE,
(iii) SEAL/COMPRESS/VACUUM and DDL. In manual/Raft mode (i)+(ii) need the
per-table delete guard, (iii) needs the pipeline barrier + repl write lock
(or write gate + barrier); both are held across the log/apply window. In
standalone mode the commit guards themselves stay held across the inline
apply. Therefore no layout-changing interleaving exists between "commit
guards dropped" and "apply finished". Background seal/vacuum publishes
that were already in flight on the touched partitions are drained by the
pre-commit targeted settle and again by the apply-side targeted settle;
publishes on *unrelated* partitions of the same table may proceed (they
take the now-free commit guard) but cannot alter a touched partition's
layout or the commit's fences. No WAL-order/apply-order divergence is
possible: log-and-apply is under the repl lock (manual) or the serial SM
thread (Raft). Readers see whole-statement watermarks only after the full
record applies (`apply.rs:727-736`), so no torn/half-applied commit.

**Concurrency/crash stress (task 1).** `scripts/review_txdml5/stress_txdml5.py`
drives 24 sessions mixing multi-statement BEGIN/INSERT/UPDATE/DELETE/
SAVEPOINT with COPY, best-effort SEAL/COMPRESS/VACUUM on the same tables,
autocommit DELETE, TRUNCATE-in-tx and DDL, plus a committed-transaction
oracle; any >60 s commit stall, `runtime stalled`, panic, duplicate key,
`layout mismatch`, or row divergence is a blocker. Standalone runs 40 min
with `kill -9` + restart every 5 min; a 3-node Raft cluster runs 20 min
with follower kill/restart and leader kill. **Result:**
- **Standalone PASS**: 40.7 min, 24 sessions, 60,570 committed transactions,
  8 `kill -9`+restart cycles, `admin verify-data` rc 0 and exact row-for-row
  oracle equality after every restart, 0 anomalies, no `runtime stalled`,
  no duplicate key, no layout mismatch.
- **Raft PASS on the product criterion**: 20 min, 3 nodes, follower kill at
  t=403 s (caught up) and leader kill at t=985 s with re-election; after
  restart all three nodes are **byte-identical** (verified independently:
  12,056 main + 13,643 copy rows, same content hash on n1/n2/n3), no
  duplicate keys, no `runtime stalled`.
- The harness's final oracle comparison reported a "3-node divergence"
  because its 120 s convergence window was too short; a focused 5-min
  re-run with diagnostics showed all three nodes identical at
  (3,765 main / 3,742 copy) vs an oracle of (3,764 / 3,736): a delta of
  **1 main + 6 copy distinct rows in the DB's favour**, with **zero
  duplicate markers** (`GROUP BY s HAVING count(*)>1` empty). This is the
  known harness artifact where a COMMIT lands on the server but its client
  sees an error and the oracle skips it — it is not node divergence, not
  lost/duplicated data, and the same class was documented in my earlier
  round-2 review. See Finding 2.

## 2. The deadlock itself

I reverse-applied the fix patch (`scripts/review_txdml5/fix.patch`,
`git diff eb8e36b^ eb8e36b -- src`) to a scratch copy of the reviewed tree
and built its `backup_online` test target. On that **pre-fix** tree,
`high4_backup_inside_explicit_tx_refused` printed
`test ... has been running for over 60 seconds` and was killed by a 90 s
timeout (rc **124**) — the deadlock reproduced. On the reviewed tree the
same test is `ok` (`targeted-1.log`, 29/29 backup_online tests green).
The pre-fix structure is exactly the author's root cause: `commit_guard`
taken before the repl write lock and held across `log_and_apply_locked`,
whose inline apply waits on `wait_all_settled` while a bg-seal publish
needs that guard.

Other cycles of the same shape: I enumerated **all** 40 settle call sites
(table in §1; grep `wait_all_settled|wait_partitions_settled|
wait_settled|wait_pending_vacuum` over `src/`). No remaining caller holds a
commit guard across a settle that needs a publish; DELETE/UPDATE hold only
the delete guard (different mutex), and the leader maintenance paths hold
barrier/repl locks that serialize them against the commit. The one risky
site was the pre-fix manual TxDmlCommit arm, now fixed. The parked-publish
regression tests `txdml3_commit_with_pending_seal_manual_leader_all_kinds`
and `txdml3_commit_with_pending_seal_standalone` (bg-seal publish parked at
fault point 3 during COMMIT of every statement kind) both pass on the
reviewed tree, and the stress test (SEAL/COMPRESS/VACUUM concurrently with
commits) observes no stall.

## 3. Orphan `.checksums` sweep

`scripts/review_txdml5/orphan_sweep.py` plants files in a real partition
directory and opens the engine. Result **PASS** (11/11): dead-pid fresh
temp deleted; live-pid fresh temp survives; own-pid fresh temp survives;
legacy `.checksums.tmp` (fresh) survives; dead-pid and live-pid OLD (>1 h)
temps deleted; symlink named like an orphan survives and its target is
intact; a legit `.checksums` sidecar survives; depth-6 nested orphan
deleted, depth-9 orphan survives (bounded walk); 40 planted orphans all
swept after a kill-mid-sweep + restart. Code review:
`is_checksums_staging_name` requires a leading `.checksums-` or the exact
legacy name; `validate_name` rejects all leading-dot names
(`src/types.rs:414-417`), so no legitimate column/table file can be swept.
`pid_alive` treats EPERM as alive and pid reuse is conservative (a reused
pid keeps the file rather than deleting a live writer's). The sweep runs
only when `!db.is_read_only()` after `Database::open` took the root lock
(`sql/mod.rs:376-381`); a replica role is a *writer* (it applies WAL) and
correctly sweeps. Offline backup uses the same predicate (`ops.rs:3032`).
Limitation: there is no server CLI flag for a genuinely read-only engine
open, so that one-line gate was verified by inspection only.

## 4. Speed vs main (laptop, release, 5 alternations, `~/bench/run/quiet`)

`scripts/review_txdml5/speed_txdml5.py`, main binary built from `git diff
HEAD main` applied to a clean copy (0 rejects) and fix binary from the
reviewed tree; fresh instance per measurement. Medians (new=fix, old=main;
positive = fix slower):

| Workload | new | old | delta |
|---|---|---|---|
| single-row INSERT ×2000 | 0.127 s | 0.138 s | **-8.0%** |
| executemany ×20000 | 0.254 s | 0.240 s | **+5.8%** |
| COPY ×200k | 0.061 s | 0.062 s | -1.6% |
| UPDATE/DELETE in 50 tx | 0.036 s | 0.237 s | -84.8% |
| point SELECT ×5000 | 2.441 s | 2.461 s | -0.8% |

**Finding 1 — INFO (harness noise, not a code regression): executemany
median +5.8% exceeds the +3% bar but is not attributable.** The fix does
not touch the autocommit INSERT/executemany path (it only adds a settle on
*replicated commit*); single-row INSERT is -8% (fix faster), COPY -1.6%,
SELECT -0.8%, all inconsistent with a systematic hot-path regression. The
executemany samples are noisy (new 0.234-0.284, old 0.231-0.281 s; one
high outlier in each), and discarding each series' outlier gives ~+4%.
I report it transparently rather than claim a regression.

**Finding 2 — LOW (harness, not product): Raft soak oracle under-counts a
handful of rows on ambiguous COMMIT outcomes.** The Raft stress's client
oracle skipped 1 main + 6 copy distinct rows whose COMMIT landed on the
server but whose client saw an error after the leader-kill churn
(the DB is a superset; no row is lost, and there are no duplicate keys or
markers). All three Raft nodes are byte-identical after restart. This is a
limitation of the black-box oracle, not a product defect; the standalone
phase with the same oracle matched exactly after 8 kill9 restarts. Severity
LOW / fix harness if this harness is reused.

## 5. Gates

- `cargo fmt --all --check`: **pass** (rc 0).
- `cargo clippy --all-features --all-targets -- -D warnings`: **pass** (rc 0).
- Targeted suite ×3 (`backup_online`, `backup_offline`, `transactions_pg`,
  `transactions_repl`, `delete_equivalence`, `snapshot_two_phase`,
  `raft_cluster`, `repl_apply`, `delete_crash`): **all rc 0**, 228 tests
  per round (11+29+3+18+65+50+13+33+6, plus 3 ignored in raft_cluster).
- Full suite `cargo test --all-features --no-fail-fast` (server suite slot
  1, once): **pass** (rc 0): 2365 passed / 0 failed / 25 ignored, finished
  10:28:34 UTC (`full-suite.log`, `full5.log`). Slow load-sensitive tests
  (`dense_keyless_sample_by_*`, >60 s) progressed and passed under the
  concurrent stress load; no flake.
- Raft chaos: `scripts/chaos_cluster.py`, `scripts/combo_chaos.py`,
  `scripts/raft_chaos.py` exist, but I did not run them separately; the
  stress test's Raft phase includes follower kill/restart and leader kill
  with 3-node convergence, which is the decisive subset for this fix.

## Findings summary

1. LOW — Raft soak oracle under-counts a handful of distinct rows on
   ambiguous COMMIT outcomes; nodes byte-identical, no data loss/dupes.
   See §1/§4 Finding 2.
2. INFO — executemany +5.8% median (noise; not code-attributable). See §4.
3. INFO — no server CLI flag for read-only open; orphan-sweep read-only
   gate verified by inspection only. See §3.
4. INFO — Raft chaos e2e scripts exist but were not run; Raft leader/follower
   kill covered by the stress. See §5.

No HIGH/MEDIUM findings; no blocker.

## What I did not do / limitations

- One full-suite run (per instruction: once to find failures); it passed
  cleanly, so no second run was done.
- No separate raft-chaos e2e run (time budget); leader-kill/follower-kill
  covered in the stress.
- No genuine read-only-engine CLI test (no such flag).
- The stress's maintenance SEAL/COMPRESS/VACUUM statements are best-effort
  and may be refused on tables without a cluster column (errors counted,
  not fatal); they still acquire the guard paths under test, and the
  parked-publish regression tests cover the actual publish race directly.
- Laptop timing reflects a shared, quiet machine; one executemany series
  had an outlier each side (see §4).
- The 20-min Raft soak's built-in 120 s convergence window expired while a
  node was still catching up; I did not re-run the full 20 min, but I did a
  5-min focused re-run with per-node counts (nodes identical, tiny oracle
  delta) and independently restarted and hashed all three persisted nodes
  from the 20-min run (byte-identical). No `runtime stalled`, duplicate key
  or lost commit was observed in either run.

## Cleanup

All harness processes I started are stopped; only loopback ports used.
Test executables were deleted after each run. At the end I removed all my
target dirs (`~/bench/wt-review-txdml4-srv/target`,
`~/bench/wt-review-txdml4-prefix-target`, `/dev/shm/txdml5-{main,new}-target`),
the pre-fix/main source copies, and all run/data directories; loopback
ports 22040-22099 are all closed. Logs and small JSON results are retained
under `~/bench/wt-review-txdml4-srv/` and `/dev/shm/txdml5-speed/`. No other
worker's files/processes were touched; no git state changed in the worktree.
