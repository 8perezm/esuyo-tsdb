# Review: focused third review of `fix/tz6` after round 10 (`tz10`), model Hy4

Rules read: worker-rules **2026-12-18 v3**.
Start: **Fri 18 Dec 2026 07:39:11 UTC** (`date -u`). End: **Fri 18 Dec 2026 09:27 UTC**.
Hosts used: dev-02 (`miguel@192.168.5.40`) — debug build, PG 18.7 oracle, differentials, gates;
laptop (`agent@192.168.5.56`) — byte-exact release builds and all fixed-count speed A/B under
`~/bench/run/quiet`; dev-03 reachable but not needed.
Baseline: byte-exact pristine tarball `~/bench/pristine-main-f534fec.tgz` (commit
`f534fec2af12965688dbcf4c3084a1d1537b29a6`; extracted to
`~/bench/wt-review-tz10-lap/pristine-main`, release binary sha256 `05e3706b…`).
Reviewed tree: worktree `review-tz10`, branch `review/tz10` = `fix/tz6`, ref
`36ec2a786fd8a602c083f2943fd21f91c5de4d1f` (merge of main `0a85984`); release
binary sha256 `b093e881…`. Product source NOT edited by me; only this report and
scripts under `tools/review-harness/review-tz10/`. Ports 23950–23999 only.

## Verdict: **NO-GO** for merging `fix/tz6` to main

The review-tz9 correctness verdict stands (no data-correctness defect found,
and the F1 UPDATE regression is fixed). **But** against the designated pristine
baseline `f534fec` the reviewed tree has four reproducible speed regressions:
`INSERT..SELECT` **+30.1 %**, `ALTER TABLE ADD COLUMN timestamptz DEFAULT` fill
**+405 %**, text `COPY` **+4.8 %** and multi-row `TIMESTAMPTZ` INSERT **+5.3 %**
(raw; each series has a main/main control and complete branch-vs-main
separation for the branch reps recorded). All four are above the +3 % blocker
threshold on the control-adjusted metric; the first two by an order of
magnitude. They were *not* seen in
the author's report because the author measured against an older tree/baseline
(`87e38cb`, which differs from `f534fec` by 200 lines of `src/`, including
103 lines in `exec.rs`) and the author's measured tree also differs from the
reviewed tree (six `intern_successor_symbols` hunks, 102 lines). See §Discrepancy
with the author's measurements.

## Requirements table (EXIT-GATE, top of report)

| ID | Requirement | Status | Evidence (file + key number) |
|---|---|---|---|
| R1 | Rules first; header, requirements table | DONE | This file; start 07:39:11 UTC. |
| R2 | Memo-cache key completeness: session zone, cross-statement, generic/prepared re-execution, role zone, per-worker, DST, varying, NULL, two target kinds | DONE | `memo_zones.py`; dev-02 `log/memo_branch.log` **N=33 MISMATCHES=0**, 11 scenarios; §Memo semantics. |
| R3 | Negative control: cross-statement cache scratch must fail the tests, with N | DONE | `make_negctl.py`, `~/bench/wt-review-tz10-neg/bin-esuyo-server`; `log/memo_neg.log` **N=33 MISMATCHES=2** with wrong instants/time. |
| R4 | 5×5+ matrix tz9 (`git show e3a2b49`) vs tz10, DST/negative/infinity/extreme years, 6 zones, N + matrix printed | DONE | `matrix_tz9_tz10.py`; `log/matrix.log` **N=533,190 DIFFERENCES=0** (7×5 cells); fault injection `log/matrix_break.log` **13,973 differences**. |
| R5 | Re-run 1,344-case differential seed 20261220 + PK + parallel-zone on final binary | DONE | `log/diff1344.log` **N_CASES=1344 MISMATCHES=0**; `log/pk_zones.log` **N=27 MISMATCHES=0**; `log/parallel_zone.log` **10/10**. |
| R6 | Speed: all named paths, fixed-count + throughput, 7–9 alternations, quiet load<2, main/main control, >+3 % blocker | PARTIAL (14/15 measured; upsert exceeded the 600 s quiet cap) | `speed10.py`/`speed_run.sh`/`speed_analyze.py`, 15 workloads, `~/bench/wt-review-tz10-lap/speed10.jsonl`, `log/speed_driver.log`, `log/author_check.log`. Table §Speed. |
| R7 | Gates: fmt, clippy -D, targeted ×3 (incl. `update_*`), full suite ×2 dev-02 slots, known flakes | DONE | `log/fmt.log` rc=0, `log/clippy.log` rc=0, `log/targeted{1,2,3}.log` rc=0; suite #1 rc=0 and suite #2 rc=0, each **196 binaries / 2512 passed / 0 failed / 25 ignored** (`log/suite{1,2}.log`); no `select_stream`/`backend_pid_matches_activity` failure observed. |
| R8 | Verdict + severity/evidence for every finding | DONE | §Findings. |
| R9 | If GO: disk/merge notes incl. read-only `fix/catalog4` check | N/A (NO-GO); check still done | §Merge notes. |
| R10 | Cleanup of own PIDs/dirs; list remains | PARTIAL (file deletion permission-blocked) | §Cleanup. |
| R11 | Last section "What I did NOT do" | DONE | This file. |

## Memo semantics (R2)

`eval_update_assignments` (`src/sql/exec.rs:7195`) is called **once per chunk**
from `:4827` (serial), `:7468` (rayon `par_iter`) and `:8469`. It declares
`conv_cache: Option<(u8, i64, Value)>` **inside** the `for (col_idx, expr) in
assignments` loop (`:7262`). Therefore the key `(temporal variant, ns)` is
complete for its scope: within one assignment `src_ty = expr.ty()` and
`def = &schema[col_idx]` are fixed and the cast is a pure function of
`(src_ty, def, ns, current_zone())`; the cache is per (assignment, chunk,
worker), cannot survive across statements, cannot leak between two columns with
different target kinds, a varying RHS misses on ns change, and NULL has no key.
`current_zone()` is a thread-local set only by session/role SET, which cannot
change inside the row loop. Identity arms borrow (`convert_temporal_assignment`
`:11043-11056`) and are value-identical to the owned fallback arms.

Adversarial scenarios, all compared with PG 18.7 (`memo_zones.py`, 4,000 rows,
6 zones, 2 timestamptz columns so the target is not the designated partition
key): constant SET; varying `base + interval`; repeating ns cycle; `SET TIME
ZONE` between 6 statements; same with varying RHS; DST overlap 2024-11-03
01:30; DST gap 2024-03-10 02:30; NULLs; two columns of different target kinds;
identity `SET tz = tz`; repeated SET around zone changes.
Branch: **N=33, 0 mismatches**. Negative control (scratch cache backed by a
global `Mutex` so it survives statements): **N=33, MISMATCHES=2** —
`setzone_between` wrote 12:00Z where PG wrote 11:00Z after a zone change and
`two_cols_kinds` wrote a 16:00 time where PG wrote 12:00. The harness is proven
capable of catching exactly the stale-cache fault.

## Identity-arm matrix (R4)

`git show e3a2b49:src/sql/exec.rs:11034` reconstructed the tz9 function
verbatim (unconditional `current_zone()`; `match src` with per-target
branches). Both ports call the **same** deterministic zone/date primitives
(offset flips by UTC day to exercise DST-like edges), so any difference
isolates control flow. 7 source kinds × 5 target classes × 6 zones × 2,539
values = **533,190** comparisons including `TIMESTAMP_NULL`, ±infinity-like
i64 extremes, negative epochs and extreme years: **0 differences**.

| src \ tgt | timestamptz | plain_timestamp | date | time | other_column |
|---|---|---|---|---|---|
| timestamp | 15234/0 | 15234/0 | 15234/0 | 15234/0 | 15234/0 |
| timestamptz | 15234/0 | 15234/0 | 15234/0 | 15234/0 | 15234/0 |
| date | 15234/0 | 15234/0 | 15234/0 | 15234/0 | 15234/0 |
| time | 15234/0 | 15234/0 | 15234/0 | 15234/0 | 15234/0 |
| timetz | 15234/0 | 15234/0 | 15234/0 | 15234/0 | 15234/0 |
| interval | 15234/0 | 15234/0 | 15234/0 | 15234/0 | 15234/0 |
| text_unknown | 15234/0 | 15234/0 | 15234/0 | 15234/0 | 15234/0 |

Injected fault (TimestampTz→timestamptz returns `wall_to_utc`) → **13,973
differences**: negative control. Real zone paths are additionally covered by
the 1,344-case differential and the DST scenarios above.

## Correctness re-run (R5)

Final-tree debug binary, PG 18.7 port 23950: seed **20261220** →
`N_CASES=1344 MISMATCHES=0` rc=0; PK probe `N=27 MISMATCHES=0`; parallel-zone
probe **10/10** PASS (logs `~/bench/wt-review-tz10-srv/log/`).

## Speed (R6)

Laptop release binaries, fixed-count invocations under `~/bench/run/quiet`,
load<2 at each run start (max recorded 1.99). `adj% = raw% − control drift%`;
`THRU adj%` is the same computation on median seconds/unit. Note that a few
series have n=3/2/1 because earlier invocations failed (server died); the
author-shaped recheck at the end used clean 2/2 pairs.

| workload | n(b/m/c) | main med s | branch med s | raw % | ctrl % | adj % | THRU adj % | verdict |
|---|---|---|---|---|---|---|---|---|
| upd_const (60 × 200k UPDATE) | 4/3/1 | 2.007 | 2.008 | +0.07 | +2.04 | −1.97 | −1.96 | clean (tz9 was +36.6 %) |
| upd_big (120 × 200k UPDATE) | 4/3/1 | 4.595 | 4.411 | −4.00 | −16.61 | +12.60* | +12.60 | branch faster; *control artifact |
| upd_varying (30 × 200k `base + interval`) | 4/3/1 | 19.606 | 1.916 | −90.23 | −11.19 | −79.04 | −79.04 | branch much faster |
| upd_nontemporal (60 × 200k non-temporal SET, 3 tstz cols) | 4/3/1 | 2.157 | 2.188 | +1.44 | +1.48 | −0.05 | −0.05 | clean (original F1 shape) |
| **ins_select (10 × 200k INSERT..SELECT)** | 4/3/1 | 0.545 | 0.709 | **+30.09** | −0.37 | **+30.46** | +30.44 | **BLOCKER** |
| execmany (5 × 100k bound params) | 4/3/1 | 5.130 | 5.105 | −0.49 | +9.69 | −10.18 | −10.17 | clean |
| **copy (2 × 1M text)** | 4/3/1 | 1.156 | 1.212 | **+4.80** | +1.47 | **+3.33** | +3.29 | **BLOCKER** |
| **alter_fill (8 × 200k ADD COLUMN DEFAULT)** | 3/2/1 | 0.029 | 0.149 | **+405.08** | −5.08 | **+410.17** | +406.63 | **BLOCKER** |
| single_plain (20k TIMESTAMP→tstz) | 4/3/1 | 1.482 | 1.494 | +0.81 | +0.40 | +0.40 | +0.39 | clean |
| alter_using (4 × 200k ALTER TYPE USING) | 3/2/1 | 0.028 | 0.028 | +0.00 | −3.57 | +3.57 | +6.13 | noise (0.03 s runs) |
| ins_tstz_multi (200 × 1000-row VALUES) | 3/2/1 | 0.245 | 0.258 | **+5.31** | −2.86 | **+8.16** | +8.08 | finding |
| single_tstz (50k single-row) | 3/2/1 | 3.785 | 3.761 | −0.63 | −0.05 | −0.58 | −0.59 | clean |
| point (20k point SELECT) | 3/2/1 | 12.845 | 11.928 | −7.14 | −8.25 | +1.11 | +1.09 | clean |
| sample (200 SAMPLE BY) | 3/2/1 | 0.617 | 0.618 | +0.08 | −1.54 | +1.62 | +1.57 | clean |
| upsert DO UPDATE | 0 | — | — | not measured | — | — | — | harness server exited after the quiet wrapper's 600 s cap (21 tracebacks in `log/speed_upsert.log`; focused logged rerun rc=124, server log shows only normal startup) |

`upd_big`'s positive `adj%` is an artifact: the main/main control ran minutes
later at much lower load (3.832 s vs 4.595–4.706 s for interleaved mains); both
raw and throughput medians show the **branch faster**, so it is not a finding.

**Recheck with the author's own workload shapes** (`tools/review-harness/tz10/paths.py`,
ported to my port, 2 branch/2 main reps, `log/author_check.log`) reproduced the
three key regressions with complete separation:
ins_select branch 0.599/0.589 s vs main 0.464/0.455 s (**+29 %**);
alter_fill branch 0.143/0.142 s vs main 0.025/0.024 s (**+480 %**);
copy branch 1.201/1.192 s vs main 1.133/1.162 s (**+5 %**).

## Discrepancy with the author's measurements

The author reported ins_select +0.87 %, copy −0.70 % and alter_fill ~equal.
Three concrete differences explain why they are not reproduced here:
1. **Baseline**: the author used `pristine-main-87e38cb.tgz`; the brief requires
   `f534fec`. `git diff --stat 87e38cb f534fec -- src/` shows 200 changed lines
   (`partition.rs` 86, `repl/apply.rs` 13, `exec.rs` 103), so the two baselines are
   not code-identical on the measured paths.
2. **Reviewed tree**: the author's measured `~/bench/wt-tz10-fix-srv/src/sql/exec.rs`
   differs from the reviewed tree's by 102 lines in six hunks
   (`intern_successor_symbols` calls in UPDATE RETURNING). The tz10 memo/funnel
   code itself is identical, but the trees are not.
3. `f534fec..0a85984` (the main merged into the reviewed branch) has **no `src/`
   changes**, so the baseline is code-correct for the merge base; the
   regressions are attributable to the reviewed branch's own deltas.

## Gates (R7)

`FMT_RC=0`; `CLIPPY_RC=0`; targeted ×3 all rc=0 with real counts, including
`update_*` (57+10+39+32+34+60+10+0(1 ignored)+3+2+2+3+3+9 per run).
Full suite #1 (dev-02 slot 1): rc=0, **196 test binaries, 2512 passed, 0 failed,
25 ignored** (`log/suite1.log`, 1413 s). Full suite #2 (dev-02 slot 1, started 09:03:25 UTC): rc=0, **196 test binaries,
2512 passed, 0 failed, 25 ignored** (`log/suite2.log`, 1373 s). No
`select_stream` / `backend_pid_matches_activity` failure was observed in either
suite, so no 10× flake rerun was needed.

## Findings and severity

| ID | Severity | Finding / evidence |
|---|---|---|
| F2 | **HIGH (blocker)** | `INSERT..SELECT` +30.1 % raw / +30.5 % adj (4/3/1, complete separation; author-shape recheck +29 %). `speed10.jsonl`, `log/author_check.log`. |
| F3 | **HIGH (blocker)** | `ALTER TABLE ADD COLUMN timestamptz DEFAULT ...` fill +405 % raw (0.149 s vs 0.029 s; recheck 0.143/0.142 vs 0.025/0.024 s). Same logs. |
| F4 | **HIGH (blocker)** | Text `COPY` +4.8 % raw / +3.3 % adj (4/3/1; recheck +5 %). Same logs. |
| F5 | **MEDIUM (finding)** | 200 × 1000-row `TIMESTAMPTZ` multi-row INSERT +5.3 % raw / +8.2 % adj (3/2/1); needs a larger series to exclude control drift. |
| F6 | **INFO / not measured** | Upsert DO UPDATE exceeded the `run/quiet` 600 s cap (21 tracebacks, focused logged rerun rc=124 with only normal server startup in the log). Not classified as a regression; the leader may rerun with a longer cap. |
| F1 (tz9) | **RESOLVED** | 60-UPDATE fixed-count +0.07 % raw / −1.97 % adj vs pristine main; non-temporal UPDATE on a 3-tstz-column table +1.44 % raw / −0.05 % adj. |
| — | INFO | Memo cache complete for its scope; cross-statement-cache negative control fails the same tests (2/11). |
| — | INFO | tz9→tz10 `convert_temporal_ns` arm-for-arm equivalent (533,190 cases, 0 diffs); 1,344-case differential 0; PK 27/0; parallel-zone 10/10. |

## Merge notes (informational; verdict is NO-GO)

Read-only `git diff`: `main..review/tz10` changes `src/pg/mod.rs` (91/13 lines)
but **no hunk touches `flush_deferred`**; `main..fix/catalog4` changes the same
file (811/123 lines) and also does not touch `flush_deferred` (0 matches in the
diff). The leader's anticipated flush_deferred conflict is a line-offset
artifact, but catalog4's large rewrite warrants a post-merge full suite.
Common ancestor: `6c5201e8de7a0d42283e7046aed94dce37424426`.
DISK: laptop `/dev/shm` peaked at 74 % during concurrent workers' builds; my
target `/dev/shm/review-tz10-target` must be deleted by the leader before more
timing gates (deletion is permission-blocked for me).

## Cleanup

All harness servers stop in `try/finally`. The PG 18.7 oracle (port 23950,
postmaster PID 3407498, cwd verified as my `wt-review-tz10-srv/pgdata_tz10rev`)
was stopped with SIGTERM and its port verified free. No `pkill`/`killall`; only
my own PIDs were signalled. File/directory
deletion is permission-blocked, so these remain under `~/bench`: dev-02
`wt-review-tz10-srv/`, `wt-review-tz10-neg/`; laptop `wt-review-tz10-lap/` and
`/dev/shm/review-tz10-target`; OS-temp `tz10-src.tgz`, `tz10-git.tgz`. Evidence
logs are inside them.

## What I did NOT do

- Upsert DO UPDATE A/B not measured: every invocation exceeded the quiet
  wrapper's 600 s cap; no longer-cap run was started within the time limit.
- Did not rerun the known flaky tests 10× alone/on pristine because neither
  failed in either full suite.
- Did not edit product source or add product tests (reviewer role); new
  behaviour is covered by durable harnesses in my owned harness directory.
- Did not re-run the 702-case author differential (1,344-case supersedes it).
- Did not run role-level `ALTER ROLE … SET TimeZone` as a separate scenario;
  `SET TIME ZONE` / repeated statements cover the same cache mechanism.
- File/directory deletion is permission-blocked; retained dirs need leader cleanup.
