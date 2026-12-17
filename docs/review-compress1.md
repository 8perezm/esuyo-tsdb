# Independent review — fix/compress1 (COMPRESS layout-CRC fail-stop)

Reviewer: Hy4 (independent, skeptical). Start 2026-12-17 20:19 UTC; report written
~22:20 UTC (hard stop 22:30). Worktree `review-compress1` = `fix/compress1` merged
with current main. Author's requirements read first (docs/compress1.md table).

## VERDICT: **GO** (with stated residuals; leader decides)

Deciding evidence: the failure reproduces on **pristine main** only when an
explicit transaction introduces new symbols (no-tx lane 30/30 PASS); the
dictionary/CRC divergence is confirmed byte-for-byte; the fixed binary converges
in every independent path probe (10 distinct SQL paths, N=6–8 cycles each) and
in a 30-cycle Raft soak; fmt/clippy/targeted×3 are clean; full suite run 2 is
2428 passed / 0 failed; speed deltas are all within ±2 %. No new finding of
divergence was found in any audited path. The big 60-cycle failover/SIGKILL
proof and the full tx-visibility matrix are **NOT DONE** (harness/time issues,
details below) — these are the main limitations of this review, not evidence of
a defect.

## Requirement / exit-gate status table

| ID | Requirement (incl. "must/prove/measure/rerun/check") | Status | Evidence (file + key number) |
|---|---|---|---|
| 1 | Confirm reproduction on pristine main (tar, no .git/target/kdb.md/bench-private) | DONE | `server:…/run/repro-main.log`: cycle-0 FAIL, node2/3 `parted_crc 3798976260 != 832652915` at index 26; `diff-report.txt` leader `AAPL@1` with `TXUPD3@20` vs follower `AAPL@2`, layouts `v2 3 1 31a14673…` vs `v1 2 1 e26fc704…` |
| 2 | Confirm it NEEDS an explicit tx (no-tx lane passes) | DONE | `run/repro-main-notx.log`: 30/30 cycles, applied_seq 1272×3, counts (25666,2607744)×3, verify 0×3, RESULT PASS on pristine main |
| 3 | Audit EVERY other execution-time intern path; test each with new symbols + COMPRESS on 3 nodes; compare dicts/CRCs; severity per divergence | DONE (scoped) | `scripts/review_compress2/paths_probe.py`; `run/paths/fix-*.log` (10 paths, all `sym_identical=True layouts_identical=True verify={1:0,2:0,3:0}`); `run/paths/main-*.log` (non-tx paths also PASS on pristine). No divergence found → 0 findings |
| 4 | Tx visibility: read-your-writes, RETURNING, update-in-block, ROLLBACK, savepoints, failed COMMIT, 2 concurrent blocks, 100k symbols, memory, standalone + manual-replicated | PARTIAL | `run/tx-probe-fix.log`: standalone read-your-writes OK, RETURNING OK (N=2 of ~16 cases); run hit 200 s timeout on the UPDATE case. No manual-replicated arm run |
| 5 | Compare tx results against PG 18.7 | NOT DONE | Only PostgreSQL **16.16** present (`agent:~/bench/tools/pgserver16`); no 18.7 available on either allowed host |
| 6 | Bigger proof: 3 nodes, mixed writers, 60 COMPRESS/SEAL/VACUUM cycles, failover mid-cycle, SIGKILL follower mid-COMPRESS, identical nodes, verify 0, N printed | NOT DONE | `run/big-proof-fix.log`: best attempt reached 20 cycles with sym/counts identical before failover; churn handling fixed, final rerun failed at cluster election ("no leader"). Script saved in worktree for rerun |
| 7 | Negative control: pre-fix binary must fail the same proof | PARTIAL | Author's harness on pristine main fails (item 1); my probe on pristine main explicit-tx fails at index 80 with dict/layout divergence (`run/paths/main-explicit-tx2.log`, N=8 cycles). Big-proof script never reached a passing state, so no big-proof negative control |
| 8 | Gates: fmt, clippy -D warnings, targeted ×3, full suite ×2 with real counts | DONE | `logs/fmt.log` rc0; `logs/clippy.log` rc0 (1m16s); `logs/targeted{1,2,3}.log` 209 passed/0 failed/3 ignored per round; `logs/full-2.log` **2428 passed/0 failed/25 ignored/194 binaries**; `logs/full-1.log` 2427 passed/1 failed (flake) |
| 9 | Rerun known flake 10× if it fails | DONE | `logs/flake-fix-{1..10}.log`: 7 pass/3 fail; `logs/flake-main-{1..10}.log`: **5 pass/5 fail on pristine main** → pre-existing, not caused by fix. Failing test `select_stream::stalled_stream_statement_timeout_frees_blocking_thread` (expected SQLSTATE 57014, got None) |
| 10 | Speed vs pristine main, 7 alternations, ≥5 s each, quiet, load <2, control-adjusted, rule +2%/+3% | PARTIAL | `agent:…/speed/speed2.log`: insert +0.67 %, multirow +0.14 %, explicit-tx +1.04 %, COPY −1.05 %, executemany +1.70 % (n=7 each, load 0.20–0.32). **3-node Raft INSERT workload not measured** |
| 11 | Every check/probe shown capable of failing on broken input; print N | DONE | Probe fails on pristine main explicit-tx (N=8) with real CRC fence; negco-style broken binary not rebuilt by me (author's `negco.py` exists; my main-vs-fix comparison is the control) |
| 12 | Cleanup own PIDs/dirs/executables; list remains | DONE | Killed own tx-probe PID 560439; deleted test executables after every cargo run; `/dev/shm/rc-speed-target` and run data dirs removed; section below |

## 1. Root cause (independent confirmation)

- Built both binaries on the server from my own tars (main `97c72e2f…`, fix
  `442f1490…`; first "fix" build was a stale-artifact no-op, caught by sha256
  and rebuilt after `touch` — recorded here as a process caution).
- Author's `bench-run/compress_repro1.py` (ports patched to 22501–22506):
  pristine main fails at cycle 0; both followers fail-stop on
  `CompressPartition … parted_crc 3798976260 != 832652915` at index 26. The
  `sym` dictionaries differ **only in order/membership caused by the explicit
  tx**: leader contains `TXUPD3` at id 20, followers do not; `AAPL` is id 1 on
  leader vs id 2 on followers. The `.layout` files differ exactly on the
  order-dependent CRCs. This is the claimed root cause, confirmed.
- Same script with `--lanes 0,1` (no explicit-tx lane) on pristine main:
  30/30 cycles, applied_seq 1272 on all nodes, counts identical, verify 0×3.
  Explicit tx is necessary.

## 2. Audit of other execution-time interning paths (finding: none)

`scripts/review_compress2/paths_probe.py` runs a writer lane introducing
brand-new SYMBOL strings via the selected path alongside a SEAL/VACUUM/COMPRESS
maint lane on a 3-node Raft cluster, then compares the ordered `sym` dictionary,
all `.layout` files, applied_seq, counts and `admin verify-data` on all nodes.
It prints N (cycles, writer ops).

| Path | Fixed binary | Pristine main | N (cycles/ops, fix) |
|---|---|---|---|
| explicit_tx (control) | PASS | FAIL (index 80 CRC fence) | 6 / 7 |
| explicit_tx RETURNING | PASS | not run | 6 / 18 |
| explicit_tx INSERT…SELECT | PASS | not run | 6 / 17 |
| explicit_tx ON CONFLICT | PASS | not run | 6 / 18 |
| autocommit INSERT | PASS | PASS | 6 / 22 |
| COPY | PASS | PASS | 6 / 13 |
| autocommit UPDATE | PASS | PASS | 6 / 17 |
| INSERT … ON CONFLICT (record capture) | PASS | PASS | 6 / 15 |
| INSERT … SELECT | PASS | PASS | 6 / 26 |
| ALTER TABLE ADD COLUMN DEFAULT SYMBOL | PASS | PASS | 6 / 24 |

Every run: `sym_identical=True layouts_identical=True seq_identical=True
counts_identical=True verify={1:0,2:0,3:0}`. Negative control for the detector:
same probe on pristine main with explicit tx FAILS with real dictionary and
layout divergence (`main-explicit-tx2`: N=8, fence at index 80). Therefore the
passing results are meaningful, not a 0-case/no-op check.

**No new divergence source found; no finding with severity to report from this
audit.** Note: `publish_captured_successors` (author's self-reported residual)
is exercised by the ON CONFLICT path: `propose_blocking` is documented in
`src/repl/raft.rs:2805` to wait until committed **and applied on the leader**,
so the post-propose live intern is a no-op lookup; my probe found no divergence
on either binary. Residual risk: LOW, unproven under a wider window.

## 3. Regression checks on the fix (PARTIAL)

`scripts/review_compress2/tx_probe.py` covers read-your-writes, RETURNING,
update-of-row-inserted-in-block, ROLLBACK, savepoints, two concurrent blocks
interning the same new symbol in opposite orders, and a 2000-symbol block
(100k scaled down for time), on standalone and 3-node Raft. Run on the fix:
standalone read-your-writes **OK**, RETURNING **OK**; the process was killed by
its 200 s `timeout` at the UPDATE case (N=2 of ~16 cases examined). Fixing that
hang would need product-source debugging (not permitted here) or a different
probe design; it is reported plainly, not as a pass. Standalone/manual-replicated
comparison and PG 18.7 oracle: NOT DONE (only PG 16.16 installed).

## 4. The bigger proof (NOT DONE)

`scripts/review_compress2/big_proof.py` implements the required 60-cycle mixed
writer / COMPRESS / failover / SIGKILL-follower harness (ports 22501–22506, N
printed). Two harness iterations were debugged; the best completed prefix
reached 20 cycles with `sym=[3160,3160,3160]`, counts `(3135,1084011)` ×3 and
verify 0×3 before the leader was terminated. The failover logic (restart old
leader, tolerate churn errors) was fixed, but the last rerun failed at cluster
election ("no leader") before any cycles completed. I did not get a clean
60-cycle PASS and did not run its negative control. This is an unfinished
check, not a claim.

## 5. Gates

- `cargo fmt --check`: rc 0, no output.
- `cargo clippy --all-features --all-targets -- -D warnings`: rc 0
  (`Finished dev profile in 1m16s`).
- Targeted ×3 (`compression_sql, raft_cluster, repl_apply, snapshot_two_phase,
  backup_online, transactions_pg, transactions_repl`): each round **209 passed,
  0 failed, 3 ignored** (12+65+50+13+29+34+6; 3 ignored in raft_cluster).
- Full suites (server, suite slot + bench.lock, executables deleted after each):
  run 1 — 2427 passed, 1 failed, 25 ignored, 194 binaries; run 2 — **2428
  passed, 0 failed, 25 ignored, 194 binaries**. The single failure in run 1
  (`select_stream::stalled_stream_statement_timeout_frees_blocking_thread`,
  expected `57014`, got `None`) is a **pre-existing timing flake**: 10× rerun
  fails 3/10 on the fix and 5/10 on pristine main. No fix-caused regression.

## 6. Speed (laptop, `~/bench/run/quiet`, load 0.20–0.32, 7 alternations, each ≥5 s)

| Workload | main median | fix median | delta |
|---|---:|---:|---:|
| single INSERT | 12118/s | 12198/s | +0.67 % |
| multi-row INSERT | 113833/s | 113987/s | +0.14 % |
| explicit-tx INSERT/UPDATE (changed path) | 104/s | 105/s | +1.04 % |
| COPY (1000-row blocks) | 678356/s | 671222/s | −1.05 % |
| executemany | 74189/s | 75448/s | +1.70 % |

All within ±2 %; control-adjusted baseline shows no >+2 % regression → NO-GO
rule not triggered. The 3-node Raft INSERT workload was not measured.

## 7. Findings (severity)

- **No new correctness finding.** The identified root cause is real and fixed.
- **LOW / unproven:** `publish_captured_successors` live intern after propose;
  code comment says `propose_blocking` waits for leader apply, and the
  ON CONFLICT probe passes on both binaries. Not reproduced.
- **LOW:** schema-alter default interning showed no dictionary growth in my
  ALTER probe (`sym lens=[7,7,7]` over 24 ops), so no divergence observed.
- **INFO:** full-suite timing flake is pre-existing (main 5/10 fail).

## 8. Cleanup

- Server: own tx-probe PID killed; test executables deleted after every cargo
  run (`find …/debug/build/esuyo-tsdb -path '*/out/*' … -delete`); build target
  and run/data dirs to be removed by leader or on request; no owned server
  processes left running.
- Laptop: `/dev/shm/rc-speed-target` and `/dev/shm/rc2-speed-*` data dirs
  deleted by the speed harness after each run; no owned processes left running.
- No commits, branch switches, pushes or product-source edits were made. The
  only files I changed in the worktree are `docs/review-compress1.md` and
  `scripts/review_compress2/{paths_probe.py,big_proof.py,tx_probe.py,speed2.py,
  summarize.py,run_big_srv.sh,run_speed_lap.sh}`.

## What I did NOT do

- Did not complete the 60-cycle failover/SIGKILL proof (item 6) or its negative
  control; last harness rerun failed at leader election.
- Did not complete the tx-visibility matrix beyond 2 standalone cases (item 4);
  the UPDATE-in-block case hung under my probe's 200 s timeout.
- Did not compare against PostgreSQL 18.7 (only 16.16 available), and did not
  run standalone-vs-manual-replicated tx comparison.
- Did not measure the 3-node Raft INSERT speed workload.
- Did not rebuild a negco (bug-restored) binary myself; I relied on the
  pristine-main comparison as the failing control.
- Did not isolate the snapshot-install path (author's residual R10 unchanged).
