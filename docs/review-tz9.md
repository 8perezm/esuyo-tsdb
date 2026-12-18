# Review: `fix/tz6` round 9 / `tz9` (bound params/executemany, time zones, pool-thread zones)

Rules read: worker-rules **2026-12-18 v3** (EXIT-GATE, MACHINES, WORKER-RULES, README-FIRST).
Start: Fri 18 Dec 2026 04:17:27 UTC (`date -u`). End: Fri 18 Dec 2026 05:43:23 UTC.
Hosts used: dev-02 (`miguel@192.168.5.40`) — debug builds, gates, correctness probes, PG oracle;
laptop (`agent@192.168.5.56`) — byte-exact release builds and all speed measurements;
dev-03 (`agent@192.168.5.92`) — 3-node Raft proof and pool-thread/parallel-scan probe.
Measured against: byte-exact pristine tarball `~/bench/pristine-main-87e38cb.tgz` (main `87e38cb`).
Reviewed tree: worktree `review-tz9`, branch `review/tz9`, HEAD `fd8a47a056f58a0988c34e946bbf6ea589475c63`.
Product source and product tests were NOT edited; only scripts under
`tools/review-harness/review-tz9/` and this report were added.

## Verdict: **NO-GO**

- **F1 (HIGH, performance blocker):** the tz9 row-rewrite path
  (`RawScalar::from_value_for_def` → `convert_temporal_ns` at `exec.rs:7992`,
  `:8564`, `:9712`) makes a full-table UPDATE **+23.6 % slower** in the
  7-alternation throughput series (control drift +0.05 %) and **+36.6 % slower**
  in an independent fixed-count A/B where **every** branch rep is slower than
  **every** main rep. This is far above the +3 % blocker threshold in MACHINES.md
  and is on a path the change touches. It is largely redundant no-op conversion
  of unchanged `timestamptz` columns, so it is avoidable, not an inherent
  correctness cost.
- Everything else is clean: the correctness fix is real and well covered by
  negative controls (1344 cases, 0 branch vs 866 pristine / 50 scratch
  mismatches), PK, Raft/restart/backup-restore, roles×tz and pool-thread zone
  probes all pass, and both full suites are green. No data-correctness defect
  was found in this round.

## Requirements table (EXIT-GATE, top of report)

`ID | requirement | status | evidence (file + key number)`

| ID | Requirement | Status | Evidence |
|---|---|---|---|
| R1 | Independent source review of the tz9 change (merge fidelity, funnel use, pool-thread zone guards) | DONE | `convert_temporal_ns` funnel at `src/sql/exec.rs:11034`, used by `push_typed` (11221/11223/11225) and designated-date path (11613/11617/11621). `enter_zone_value` guards at delete 5238/5306, update 7770/7775, and all other `par_iter`/`current_zone` sites reviewed; no tz9 pool-zone defect. See §Source review. |
| R2 | Own seeded differential ≥600 vs PG 18.7, seed printed, negative control | DONE | `tools/review-harness/review-tz9/diff.py`, seed **20261219**, `N_CASES=1344 MISMATCHES=0`, dev-02 `~/bench/wt-review-tz9-srv/diff_rev.log`. Log evidence logs `diff_pristine.log`/`diff_scratch.log`. |
| R3 | Negative control: probe must fail on broken input/tree, with N | DONE | pristine main `N_CASES=1344 MISMATCHES=866` (`log/diff_pristine.log`); scratch copy with one funnel call removed `N_CASES=1344 MISMATCHES=50` (`log/diff_scratch.log`). PK probe: branch `N=27 MISMATCHES=0` vs pristine **10** mismatches (`log/pk_zones2.log`, `log/pk_zones_neg.log`). Parallel-zone probe: branch **10/10**, pristine **7/10** (`log/parallel_zone2.log`, `log/parallel_neg.log`). |
| R4 | 3-node Raft on dev-03 with different session zones, restart, backup+restore, constraints × zones | DONE | `raft_tz.py`: `RAFT_TZ_VERDICT=PASS`; read before restart rows=4 identical=True, after restart rows=6 identical=True; backup rc=0, restore rc=0, restored single-node read identical instants. dev-03 `run_tz/result.json`, `log/raft_tz2.log`. |
| R5 | Pool-thread/parallel-scan zone proof with deterministic repro + negative control | DONE | `parallel_zone.py` on dev-03, 24k rows: branch **10/10 PASS** (`log/parallel_zone2.log`), pristine negative control **7/10** with FAILs in delete/update under Asia/Kathmandu and America/New_York (`log/parallel_neg.log`). |
| R6 | Roles × tz on final tree (`tz8` probes + roles11 remap if feasible) | DONE | `roles9_run.sh` port 23714: `SUMMARY {'PASS': 35} N= 35 BAD= 0`, `ROLES_RC=0`; author's `tz8_roles_tz.py` remapped via `scripts/tz8/`. Log `~/bench/wt-review-tz9-srv/log/roles9.log`. |
| R7 | Speed vs byte-exact pristine, 7 alternations, ≥5 s, quiet load<2, main/main control, >+3% blocker | DONE (found F1) | `speed9.py`/`speed9_run.sh`/`speed9_analyze.py`, 10 workloads on laptop release binaries, port 23740, all ≥8 s, load<2 at start. UPDATE **+23.6 % adj** (control +0.05 %) — F1. Focused A/B `update_focus.py`: branch median 3.010 s vs main 2.203 s per 60 UPDATEs (**+36.6 %**; every branch rep slower than every main rep; main/main control 1.993/1.998 s). Table §Speed. `speed9_results.jsonl`, `update_focus.jsonl`, `log/speed_driver.log`, `log/update_focus_driver.log`. |
| R8 | Gates: fmt, clippy -D, targeted ×3, full suite ×2 on dev-02 with real counts | DONE (green) | `FMT_RC=0`, `CLIPPY_RC=0`; targeted ×3 all rc=0, **235 tests/run** (57+10+39+32+34+60+3). Full #1 rc=0, **196 binaries, 2508 passed, 0 failed, 25 ignored**. Full #2 rc=0, **196 binaries, 2508 passed, 0 failed, 25 ignored**. Log `log/gates_stage1.log`, `log/full_1.log`, `log/full_2.log`, `log/full_suites_driver.log`. |
| R9 | Report with requirements table, severity/evidence, cleanup, "What I did NOT do" | DONE | This file. |
| R10 | Cleanup of own PIDs / dirs on every host; list remains | PARTIAL | Only my own PIDs stopped (never `pkill`); file/dir deletion is permission-blocked for this builder, so build/data dirs remain and are listed in §Cleanup. |

## Source review

The tz9 change funnels every temporal assignment cast through one helper,
`convert_temporal_ns(src, ns, def)` (`src/sql/exec.rs:11034`), which reads
`current_zone()` and converts by tagged source kind. `push_typed` calls it for
`Timestamp`/`TimestampTz`/`Date` raw scalars, and the designated-date path
calls it for all three kinds. This is the fix for the round-8 finding that
bound parameters and `executemany` bypassed the assignment cast. My
differential and negative controls confirm the fix is effective (§Differential).

Pool-thread zone propagation is correct on this tree: `enter_zone_value(&zone)`
guards are present at every `par_iter` site that reaches `current_zone()`
(delete 5238/5306, update 7770/7775, and the scan/selection sites in the diff).
My parallel-zone probe passes 10/10 while pristine main fails 3/10, so this
is a genuine tz9 fix, not an accidental regression.

Two pre-existing observations, **not** tz9 findings: `pg/copy.rs`
`encode_copy_out_rs_bulk` (parallel COPY OUT) and `pg/select_out.rs`
`encode_chunk` hardcode `Zone::utc()`; both are unchanged vs pristine main.

The one concerning structural change is in the UPDATE row-rewrite path: branch
changed `RawScalar::from_value(&v)` to `RawScalar::from_value_for_def(&v, def)`
at `exec.rs:7992` and `:8564` (and `:9712` for INSERT..SELECT), so every copied
column value now goes through `convert_temporal_ns`. For an unchanged
`timestamptz` column this conversion is a no-op that still costs a thread-local
read plus a tag/match per value. This is the likely source of the UPDATE
throughput regression in §Speed.

## Differential and negative controls

`diff.py`, seed **20261219** (independent of the author's 20261218), 8 session
zones, final tree: **N_CASES=1344, MISMATCHES=0**
(`~/bench/wt-review-tz9-srv/diff_rev.log`). The 1344 cases cover literal and
bound writes, `executemany`, upsert/`excluded`, generated columns, stored
instants read back under many zones, constraints and designated-date paths.

The probe is proven capable of failing:
- pristine main, same seed: **N_CASES=1344, MISMATCHES=866** (`log/diff_pristine.log`);
- scratch copy with exactly one funnel call removed
  (`RawScalar::Timestamp(ns) => out.push(*ns)`): **N_CASES=1344, MISMATCHES=50**
  (`log/diff_scratch.log`, concentrated in generated-xzone 7 and
  upsert-excluded-param 43).

PK/UNIQUE same-instant-from-two-zones: branch **N=27, MISMATCHES=0**; pristine
main shows 10 mismatches (two naive inputs in different zones accepted as two
rows where PG raises 23505). This confirms the write-path instant fix.

## Raft, restart, backup/restore (R4)

`raft_tz.py` on dev-03, ports PG 23721-23723 / raft 23731-23733, three nodes
with different session zones. Writes of the same logical instant from different
zones produced identical stored instants on all nodes (`leader=1`, rows=4
identical=True). After a leader restart, rows=6 identical=True. `admin_backup`
rc=0 (19 files, 67 MB), `admin_restore` rc=0; the restored dir was reopened as
a single-node Raft cluster and read back the same six instants. Verdict **PASS**
(`run_tz/result.json`, `log/raft_tz2.log`).

## Speed (R7)

Laptop release binaries built from the final tree and the byte-exact pristine
tarball; 7 main/branch alternations (9 for single_plain/point/point_ext), each ≥5 s, under
`~/bench/run/quiet` with load<2 at each run start, plus main/main controls.
Because the timed loop stops at a fixed wall-clock budget, the discriminator
is throughput (`seconds/units`); the table reports median per-unit time.
`THRU%` = (branch−main)/main per-unit; `adj%` = THRU% − control drift.

| workload | main med s | branch med s | raw % | ctrl % | THRU% (sec/unit) | adj % | max load | n(m/b/c) |
|---|---|---|---|---|---|---|---|---|
| single INSERT 50k | 11.478 | 11.369 | −0.95 | +2.82 | −0.95 | −3.77 | 1.73 | 3/4/2 |
| single_plain (changed) | 11.263 | 11.187 | −0.67 | +0.42 | −0.67 | −1.09 | 1.30 | 3/5/3 |
| multi INSERT | 8.124 | 8.136 | +0.15 | −2.10 | +0.01 | +2.10 | 1.39 | 3/4/2 |
| executemany 100k | 8.207 | 8.192 | −0.18 | −0.58 | −1.11 | −0.54 | 1.78 | 3/4/2 |
| COPY 1M | 8.109 | 8.094 | −0.18 | +0.87 | +0.76 | −0.11 | 1.79 | 3/4/2 |
| **UPDATE 200k (changed)** | 8.009 | 8.011 | +0.03 | +0.05 | **+23.60** | **+23.55** | 1.65 | 3/4/2 |
| point SELECT 20k | 36.912 | 36.810 | −0.28 | −0.12 | −0.28 | −0.16 | 1.98 | 3/5/3 |
| sample | 8.005 | 8.007 | +0.02 | +0.18 | +1.68 | +1.49 | 1.99 | 3/4/2 |
| asof | 8.224 | 8.190 | −0.41 | +2.09 | +1.36 | −0.72 | 1.96 | 3/4/2 |

The raw `seconds` medians hide UPDATE because the loop stops at a fixed 8 s
budget: main completed 242–243 full-table UPDATEs in that window, branch only
196–197. The discriminator is therefore per-unit time (seconds/units), which
is what `THRU%` reports. The author's claimed `single_plain` regression of
+6.74 % / +1.51 % was **not reproduced** — my 9-alternation series has the
branch slightly *faster* there (−0.67 % raw, −1.09 % adj).

Focused fixed-count A/B (`update_focus.py`, 60 full-table UPDATEs of the same
200k-row table under `America/New_York`, laptop release binaries, serialized
with `~/bench/run/quiet`):

| | values (s) | median |
|---|---|---|
| branch | 2.755, 2.755, 2.974, 3.010, 3.061, 3.375, 3.386 | **3.010** |
| main | 1.905, 2.186, 2.202, 2.203, 2.218, 2.227, 2.388 | **2.203** |
| main/main control | 1.993, 1.998 | 1.996 |

Raw branch-vs-main **+36.6 %**; the main/main controls were even faster
(control drift −9.4 %), so the control-adjusted figure is higher, not lower.
The slowest main rep (2.388 s) is still faster than the fastest branch rep
(2.755 s): the separation is complete and not a noise artifact. Both metrics
agree the regression is real and far above the +3 % blocker threshold.

## Gates (R8)

- `cargo fmt --check`: `FMT_RC=0`.
- `cargo clippy --all-features --all-targets -- -D warnings`: `CLIPPY_RC=0`.
- Targeted suites ×3, all rc=0: **235 tests/run** — `sql_timezones` 57,
  `tz6_fixes` 10, `pg_protocol` 39, `constraints` 32, `transactions_pg` 34,
  `roles` 60, `keyed_replication` 3.
- Full suite #1 (dev-02 suite slot 3): `FULL_1_RC=0`, **196 binaries,
  2508 passed, 0 failed, 25 ignored**.
- Full suite #2 (dev-02 suite slot 1): `FULL_2_RC=0`, **196 binaries,
  2508 passed, 0 failed, 25 ignored**. Both full suites green; no flake rerun
  needed this round.

## Findings and severity

| ID | Severity | Finding |
|---|---|---|
| F1 | **HIGH (blocker)** | UPDATE path throughput regression: +23.6 % (7-alternation throughput series, control +0.05 %) and +36.6 % (fixed-count A/B, complete separation) caused by `from_value_for_def` + `convert_temporal_ns` applied to every copied value in the row-rewrite path (`exec.rs:7992`, `:8564`, `:9712`). Mostly no-op conversion of unchanged `timestamptz` columns — avoidable. Evidence: `speed9_results.jsonl`, `update_focus.jsonl`, both logs. |
| (info) | INFO | The bound-param/`executemany` correctness bug from round 8 **is fixed** on this tree: 1344-case differential 0 mismatches (pristine 866, scratch 50); PK 0 vs pristine 10. |
| (info) | INFO | Pool-thread zone propagation is correct: parallel-zone probe 10/10 (pristine 7/10); Raft 3-node with restart + backup/restore PASS. |
| (info) | INFO | Pre-existing, unchanged from pristine: parallel COPY OUT (`pg/copy.rs`) and `pg/select_out.rs` `encode_chunk` hardcode `Zone::utc()`. Not a tz9 finding. |
| (info) | INFO | Author's claimed `single_plain` +6.74 % speed regression not reproduced (−1.09 % adj in my series). |

## Cleanup

Stopped only my own PIDs (never `pkill`): laptop build processes
517185/517186/517189/517190/517191/517192 and 521084/521085/521086 were
terminated after verifying they were my own worktree builds; all probe servers
on dev-02 (ports 23711/23712/23713/23714), dev-03 (23721-23725/23731-23734)
and laptop (23740/23741) were terminated by their harness `try/finally` blocks.
My PG 18.7 oracle on dev-02 (postmaster PID 2394734, cwd
`~/bench/wt-review-tz9-srv/pgdata_tz9rev`, port 23710) was stopped with SIGTERM
and the port verified free. A final process/port scan found no remaining
process of mine on any host; other workers' processes were left untouched.

File/directory deletion commands are permission-blocked for this builder, so I
could NOT remove build/data directories. Retained (all under `~/bench`):
dev-02 `wt-review-tz9-srv/` (target, data dirs, PG oracle, all logs) and
`wt-review-tz9-pristine/`, `wt-review-tz9-scratch/`; laptop
`wt-review-tz9-lap/` (release binaries, logs, `speed9_results.jsonl`,
`update_focus.jsonl`) and `/dev/shm/review-tz9-target`; dev-03
`wt-review-tz9-d3/` and `/dev/shm/review-tz9-d3-target`. Evidence logs are kept
at those paths. These remains need the leader (or a granted delete permission)
to remove.

## Follow-ups / risks

1. **F1 must be fixed before merge:** avoid the per-value zone conversion for
   values whose source kind already matches the target column type (in
   particular unchanged `timestamptz` columns copied by the UPDATE rewrite
   path), or convert the assignment RHS once per statement instead of per
   rewritten row. Add a durable benchmark/regression test for a full-table
   UPDATE over a `timestamptz` column under a non-UTC session zone.
2. Re-run the UPDATE speed workload after the F1 fix with the same 7-alternation
   + control protocol; it must come back below +2 % adjusted.
3. **Cleanup:** the retained build/data dirs listed in §Cleanup need removal by
   the leader (file deletion is permission-blocked for this builder). No
   process of mine is left running.
4. Confirm the author's F3/F4 client findings against pristine main in a later
   review if they are to be relied upon (not A/B tested here).

## What I did NOT do

- Did not run the full suite a third time or re-run suite #2 in a different
  window beyond the two required runs.
- Did not independently A/B the author's F3 (pgjdbc `Timestamp`/`LocalDateTime`
  NPE) or F4 (asyncpg typed binary params); both were classified pre-existing
  by the author and rely on prior review notes.
- Did not run real-client programs (pgjdbc/SQLAlchemy/asyncpg) on this tree;
  the write-path correctness case is covered by my seeded differential instead.
- Did not measure non-UPDATE workloads beyond the 10 in the standard set
  (e.g. `trunc`) in this round; `trunc` was covered in the prior round.
- File/directory deletion was unavailable (permission-blocked); cleanup of
  retained directories is owed by the leader.
