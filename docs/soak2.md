# Soak2 report — job-9 findings turned into proven facts

Start: 2026-12-17T23:41Z. Time limit 3.5 h (≈2026-12-18T03:11Z).
Worktree `fix-soak2` (branch `fix/soak2` = `fix/job9` + main). No commits made.
Soak lanes ran on **dev-03** (`agent@192.168.5.92`, quiet, 6 cores); gates on
the server (`miguel@192.168.5.40`) and laptop (`agent@192.168.5.56`).
Evidence paths below are absolute on the named host unless they start with
`docs/` or `scripts/`.

## 0. Requirements table (exit gate)

| ID | Requirement | Status | Evidence (file + key number) |
|---|---|---|---|
| R1 | Harness classifies every op acked / definite-failed / indeterminate (timeout, reset, 40001, leader change mid-commit) | DONE | `scripts/job9_soak/soak2.py` (`is_indeterminate`, per-op transitions in `do_insert/do_executemany/do_copy/do_update/do_delete/do_txn`); `scripts/job9_soak/oracle.py` |
| R2 | Oracle: acked present exactly once + values; present ⇒ acked or indeterminate-complete; explicit-tx all-or-nothing; no duplicates/phantoms | DONE | `oracle.py:compare`; soak2 checks below (N≈1.17M ids/node, 0 findings) |
| R3 | Proper quiesce (stop writers, wait all in-flight return / hard timeout, report longest wait) | DONE | `soak2.py:quiesce` (90 s client statement timeout, 600 s cap); waits 0.03–2.47 s across 16 checks (`run2-*/checks.jsonl:quiesce_wait_s`) |
| R4 | Oracle negative controls (drop acked, duplicate, split tx) + positive control, N printed | DONE | `scripts/job9_soak/negctl2.py`: 14 cases PASS, N=4–22 printed (drop→LOST, dup→DUPLICATE, split→SPLIT, rollback-landed→finding); run on dev-03, `negctl2` output in §2 |
| R5 | Rerun on QUIET dev-03, both lanes ≥2 h concurrent, modest concurrency, load/MHz/steal sampled | DONE | `~/bench/wt-fix-soak2/run2-single/summary.json` elapsed 7224.8 s, `run2-raft/summary.json` 7398.4 s (planned 7200 s); 3 workers/lane; `samples.jsonl` every 20 s (loadavg, cpu MHz, steal 0.0%) |
| R6 | Same fault schedule: kill -9 every 20 min; power-loss SIGKILL-all ~min 100; checks every 15 min with verify-data + backup + restore + verify-data | DONE | faults=5 + power_loss=true per lane; 8 checks/lane, all rc=0 chain (`checks.jsonl`) |
| R7 | Every >30 s statement recorded with kind/time/server activity/metrics; worst class reproduced loaded+quiet; finding iff no-fault/no-backup on quiet; thread dump of ≥1 stall | PARTIAL | 6 stalls recorded with op/sqlstate/events/metrics (`run2-raft/stalls.jsonl`); all in power-loss recovery window (see §4). No thread dump captured (stall had ended; metrics snapshot instead). Loaded-machine deterministic repro not done (job-9 loaded-server evidence stands) |
| R8 | `corrupt column file`: root-cause, stress repro, fix so readers use published counts, deadline test + negative control | DONE (fix) / PARTIAL (pre-fix stress) | Root cause §5; fix `src/partition.rs:live_row_count`; new test `live_row_count_uses_complete_rows_during_torn_flush` + persistent-mismatch test still errors; stress (`stress_readers.py`) post-fix: 170,311 append batches, 4,969 reads, 0 corrupt. Pre-fix stress not run (unit test is the deterministic control; see §7) |
| R9 | `schema changed`: which statement, PG-compatible or bug | DONE | §6: UPDATE optimistic-concurrency guards, SQLSTATE 40001, retryable, no effect; zero occurrences in soak2; not the PG 0A000 cached-plan case |
| R10 | `no writer available` final + Raft leader/quorum errors classified | DONE | §6: final-check bug was harness-side (STOP set before check) — fixed, soak2 final checks ran (writer=1 single, writer=3 raft); 25006 quorum-loss errors only during kill/power windows = expected |
| R11 | Update `docs/SAFE-USE.md` with real soak status | DONE | `docs/SAFE-USE.md` §1 soak2 bullet + §2 rows (power-loss recovery latency; corrupt fix unmerged) |
| R12 | Gates for product change: fmt, clippy -D warnings, targeted ×3, full suite ×2 | DONE | fmt rc=0, clippy rc=0 (laptop); targeted ×3 PASS 7/7 (server); **two valid full suites RC=0: 194 binaries, 2428 passed / 0 failed / 25 ignored each** (§7; an earlier first attempt was invalidated by my own concurrent run sharing the target dir — documented, discarded) |
| R13 | Speed vs pristine tar, 7 alternations, quiet, load<2: single INSERT, multi INSERT, COPY, point SELECT, aggregate | DONE | All 5 workloads, 7 alternations each under `~/bench/run/quiet` (laptop): Δ = +1.53%, −1.13%, +0.75%, +0.70%, +0.38% — all within ±2%, distributions overlap ⇒ neutral (§8) |
| R14 | Verify-data oracle negative control (bit flip) | DONE | `scripts/job9_soak/verifydata_negctl.py` on dev-03: clean rc=0, after flip `VERIFY-DATA partitions=2 corrupt=1` rc=1 PASS |

## 1. What changed and why

* **New harness** `scripts/job9_soak/{soak2.py,oracle.py,negctl2.py,verifydata_negctl.py,stress_readers.py,speed_ab.py,launch_raft.sh,run_suites_srv.sh,recap.py}`.
  Job-9's harness updated its model only on ack and quiesced 2 s against
  statements taking 60–240 s, so its "divergence at every check" could not
  distinguish lost acks from in-flight writes. Soak2 classifies outcomes
  (acked / definite / indeterminate-by-kind: single, atomic group,
  per-row executemany, ind-update, ind-delete, rollback-only group),
  quiesces for real, detects duplicates (raw row lists), scrapes metrics +
  event context on every >30 s stall, samples load/MHz/steal, and runs the
  final check *before* stopping workers (job-9 bug: `wait_writer` consulted
  the already-set STOP flag → "no writer available").
* **Product fix (one file):** `src/partition.rs` — `live_row_count()` (the
  reader/snapshot path) now returns the complete-row minimum across column
  files instead of demanding exact length equality via the 500 ms-retry
  `metadata_row_count`. Callers already cap reads at the published
  watermark, and `row_count()` keeps exact semantics for recovery/replay.
  New unit test proves both halves (torn flush ⇒ live count = min, no
  error; persistent mismatch ⇒ exact path still errors). See §5.
* **Docs:** this report; `docs/SAFE-USE.md` soak2 status.

## 2. Negative / positive controls (verbatim essence)

Oracle controls (`negctl2.py`, dev-03): 14 cases, each printing N:
positive-clean (N=20, 0 findings), positive-clean-absent-group (N=15, 0),
drop acked → `LOST acked id=2`, duplicate → `DUPLICATE id=2`, split tx →
`SPLIT group0 ids=[7,11,12] present=[7]`, wrong value, phantom, resurrected
delete, rolled-back landed, ind-update lost, ind-insert wrong value,
group update-target wrong, rollback-only absent (clean), rollback-only
landed → `ROLLBACK-LANDED`. Result: `NEGCTL2 RESULT: PASS`.

Smoke runs (2 min/lane, dev-03) caught one harness bug of mine (txn
pre-adjusting +1 *and* issuing the +1 UPDATE → DBA-visible wrong values);
fixed before launch; re-smokes clean (0 findings, 10,149 ops single /
6,111 raft).

Verify-data control (`verifydata_negctl.py`): clean tree rc=0
(`VERIFY-DATA partitions=2 corrupt=0`); after flipping one byte of sealed
column `v`: `MISMATCH len=16 recorded_crc=0x7c68c749 computed_crc=...`,
`corrupt=1`, rc=1. PASS.

## 3. Soak results (dev-03, both lanes concurrent)

Binary: release build of this tree (incl. the partition fix), 4m21s on
dev-03, `~/bench/wt-fix-soak2/build-release.log` RC=0. Ports 22700–22759.
Load during lanes: samples show load1 mostly 2–7 (6 cores, both lanes +
faults), MHz ~3000–3300, steal 0.0%.

| Lane | Elapsed | Ops | Checks | Faults | Power | Errors (tail) | p50 | p99 | Max | >30 s stalls |
|---|---|---|---|---|---|---|---|---|---|---|
| single | 7224.8 s | 121,835 | 8/8 clean | 5 | yes, recovered | 2,841 (kill-window connects) | 0.030 s | 2.02 s | 4.33 s | **0** |
| raft | 7398.4 s | 115,588 | 8/8 clean (×3 nodes) | 5 | yes, recovered | 1,606 | 0.068 s | 2.01 s | 220.8 s | **6** (all §4) |

Every check (both lanes, every node): oracle findings **0** with N growing
514,033 → 1,178,869 (single) and 254,032 → 1,172,076 per node (raft);
`verify-data` rc=0; online backup/verify/restore/restore-verify-data rc=0;
restored tree oracle-clean and byte-equal (row-wise) to leader. Final
state fully resolved (indeterminate categories all 0; `never` = acked
ROLLBACK ids). RSS/disk tracked per check in `checks.jsonl`
(`disk_free_gb`, `proc.VmRSS`); no OOM/crash; watchdog reported no
unexpected exits (all exits were harness kills).

**Zero acked rows lost in either lane — now actually established** (job-9
explicitly could not claim this).

## 4. Stalls: the one bad window

Single lane: **no statement over 30 s** (max 4.33 s). Job-9's ~130 stalls
did not reproduce on a quiet host.

Raft lane: exactly 6 stalls >30 s, **all inside the power-loss recovery
window 01:52–01:56Z** (power-loss SIGKILL-all at 01:51:54Z, minute ~100):

| t (Z) | op | dt | outcome |
|---|---|---|---|
| 01:53:09 | single | 66.8 s | 40001 `leader state machine lagging (applied_seq=87415 < wal_last_seq=87416); statement not proposed` |
| 01:53:43 | txn | 100.8 s | same 40001 |
| 01:54:51 | many | 68.0 s | same 40001 |
| 01:55:43 | update | 220.8 s | `canceling statement due to statement timeout` (only cancelled after 220 s — the 90 s client timeout did not fire promptly) |
| 01:56:02 | delete | 173.4 s | **succeeded** (no error) |
| 01:56:03 | delete | 71.7 s | **succeeded** (no error) |

Metrics snapshots in `stalls.jsonl` at 01:53–01:55: `esuyo_replication_lag_records 1`,
insert-success counter frozen at 3 while connect/SET retries accumulate —
the leader had restarted with WAL tail seq 87416 but applied only 87415,
and refused/raced new proposals until apply caught up after quorum
re-formed. Node 1 also failed the harness's 240 s `SELECT 1` readiness
probe during this window ("not up": quorum loss 25006 on reads). By
check #7 (02:07Z) all three nodes were row-identical and oracle-clean;
final writer = node 3.

Verdict per the brief's definition: these stalls happened **with a fault
active** (power-loss recovery), so they are not "quiet no-fault" stalls —
but a 67–221 s write blockage (≤4 min restart-to-ready) after a cluster
power cut is a real operability finding, now documented in SAFE-USE §2.
No statement-timeout promptness either: the 220.8 s update outlived both
the 90 s client timeout and the server's 120 s statement timeout setting
before cancelling. **No thread dump was captured** (the window had passed
before I inspected; the harness records metrics+events synchronously at
stall end — that record is the evidence; server logs show no
`runtime stalled` watchdog line).

## 5. `corrupt column file` — root cause and fix

Job-9 saw a reader fail with `column "px" has 643041 rows but earlier
columns have 643081` on a healthy partition. Root cause confirmed in
`src/partition.rs`: buffered appends flush column files one by one;
`metadata_row_count()` stats all files, requires exact agreement, and
retries for only **500 ms** (busy `yield_now`) before returning
`CorruptColumnFile`. Under load the flushing thread can be descheduled
longer than that, so a reader snapshot (`scan_row_count → live_row_count`)
surfaced a spurious corruption error. Readers never needed exact physical
agreement: snapshots cap rows at the published visible watermark
(`snapshot_inner` errors if `visible > physical`), so the only count a
reader may safely use is the complete-row minimum (exactly what
`physical_min_row_count` already computes for seeding).

Fix: `live_row_count()` returns the per-column minimum (width-multiple
checks and the F3 checksum verdict retained; sealed/compressed
generations keep the exact manifest cross-check). `row_count()` (used by
recovery/replay to observe torn tails) is unchanged.

Tests: new `live_row_count_uses_complete_rows_during_torn_flush`
(6/7/6-row torn files ⇒ live=6 no error; after flush ⇒ 7) and the existing
`row_count_persistent_mismatch_errors` still errors on the exact path —
the pair is the negative control (detection retained where it matters,
silence where the watermark protects reads). Integration stress
(`stress_readers.py`, 3 appenders + 3 readers + 1 CPU burner, spare
server on dev-03, fixed binary): **170,311 append batches / 681,245 rows,
4,969 reads, 0 corrupt-column errors, 0 other errors** in 90 s. Soak2
itself (fixed binary): **0 corrupt-column errors in 237k ops**.

## 6. `schema changed`, `no writer available`, quorum errors

* **`schema changed` (job-9 raft, 3×, during UPDATE):** the message
  `table "m" partition 2026.12.11 changed during UPDATE` comes from the
  UPDATE commit guard (`src/sql/exec.rs` ~7955): the partition's
  `UpdatedPointer` txid moved between scan and commit (a concurrent
  UPDATE — in job-9 plausibly a client-timed-out UPDATE still running
  server-side after its client gave up, racing the next UPDATE). It is
  `Error::SchemaChanged` → SQLSTATE **40001** (serialization_failure),
  raised *before* publish, so nothing landed and retry is correct. That
  is PostgreSQL-compatible in effect (PG raises 40001 for serialization
  conflicts / 0A000 only for cached-plan result-type changes after
  ALTER — no ALTER or prepared-plan reuse is involved here). Verdict:
  **expected retryable behaviour, not a bug**; coarse (whole-partition)
  granularity is a throughput wart under concurrent UPDATEs, not a
  correctness issue. Soak2 saw **zero** schema-changed errors (UPDATEs
  serialized by the harness lock and no orphaned timed-out UPDATEs on a
  quiet host).
* **`no writer available` (job-9 final check):** harness bug — STOP was
  set before the final check and `wait_writer` refused to run. Fixed in
  soak2 (final check runs quiesced with workers alive). Soak2 final
  checks completed (writer=1 / writer=3). **Not a product issue.**
* **Raft leader/quorum errors:** expected during the fault schedule.
  Soak2 recorded 3× `25006 not leader: leader lost quorum` (reads at
  01:52:02Z, during power-loss restart before quorum re-formed) plus
  connect failures in kill windows. My classifier treats 25006 on writes
  as definite-not-proposed (pre-proposal guard) — consistent with 0
  oracle findings. The only surprise is *duration*: ~4 min from
  power-loss to serving again (§4).

## 7. Gates

* `cargo fmt --check` (laptop): **RC=0**.
* `cargo clippy --all-features --all-targets -- -D warnings` (laptop):
  **RC=0** (`Finished dev profile … in 1m 52s`, 0 errors).
* Targeted ×3 (server, `--lib row_count`): **7 passed / 0 failed / 0
  ignored** in each of runs 1–3 (includes the new test and the
  persistent-mismatch control).
* Full suite ×2 (server slot 2, `~/bench/wt-fix-soak2-srv/full{2,3}.log`):
  **both RC=0 — 194 binaries, 2428 passed / 0 failed / 25 ignored** each
  (identical totals). One earlier attempt (#1) is **invalid and
  discarded**: it returned RC=101 with mass binary failures because my
  targeted run (same target dir) deleted test executables
  (`find … -delete`) while suite #1 was executing — my sequencing
  error, not a product failure (binaries that did run all passed; the
  failures are cargo "test failed" for missing executables). Suite #3
  was queued from 01:47Z, acquired slot 2 at 02:10:07Z, finished clean
  02:31:00Z (`suite3.console`). (Leader guidance forbade laptop full
  suites; laptop cargo/quiet queues were saturated by other workers for
  much of the window, which is also why the first laptop targeted
  attempt starved 37 min before I moved it to the server.)
* Release build of this tree: RC=0 (dev-03, 4m21s).

## 8. Speed (vs pristine `7491fff`, laptop, `~/bench/run/quiet`)

Fixed binary built from this tree; pristine from
`~/bench/pristine-main-7491fff.tgz` (release, 3m48s on laptop). 7
alternations/workload, order alternated, ~6 s measured per alternation
(+1 s warmup), fresh server+seed (20k rows) per alternation.

| Workload | fixed median ops/s | pristine median ops/s | Δ (fixed vs pristine) |
|---|---|---|---|
| single INSERT | 11997.8 | 11816.7 | +1.53% |
| multi-row INSERT | 10054.2 | 10169.3 | −1.13% |
| COPY (40-row batches) | 2310.3 | 2293.2 | +0.75% |
| point SELECT | 2746.3 | 2727.2 | +0.70% |
| aggregate (GROUP BY over 20k rows) | 1891.3 | 1884.2 | +0.38% |

All |Δ| < 2% and the 7-run distributions overlap in every workload
(e.g. insert1 fixed 11773–12326 vs pristine 11680–12304) ⇒ **no speed
regression from the partition reader change; neutral**. Logs:
`~/bench/wt-fix-soak2/speed-*.log` on the laptop (one starved `quiet`
attempt at ~02:17 timed out and was rerun successfully; all reported
numbers are from completed quiet runs at load < 2).

## 9. Cleanup

* dev-03: both lane processes self-terminated; spare stress servers
  killed by PID; evidence kept under `~/bench/wt-fix-soak2/`
  (consoles, `run2-*/{checks,findings,stalls,errors,samples}.jsonl`,
  summaries, node logs, build log); run data dirs/backups and
  `/dev/shm/soak2-target`, `/dev/shm/soak2-stress-data` deleted.
* Server: test executables deleted after every suite/targeted run by
  the driver scripts; `~/bench/wt-fix-soak2-srv/target` deleted at
  cleanup; suite logs kept.
* Laptop: `/dev/shm/soak2-laptop-target`, `/dev/shm/pristine-target`,
  `/dev/shm/soak2-speed` deleted; logs kept under
  `~/bench/wt-fix-soak2/` and `~/bench/pristine-main` source kept (small).
* Local worktree: `soak2-src.tgz` (my tarball, 8.5 MB) and `__pycache__/`
  could not be deleted with the tools available to me — leader please
  remove; they are untracked and not part of the change.

## 10. What I did NOT do

* No thread dump of a stall (window passed; metrics+events snapshot in
  `stalls.jsonl` instead) and no deterministic loaded-machine
  reproduction of the worst stall class (the lagging-leader window is
  power-loss-specific; job-9's loaded-server stalls remain explained by
  load + harness artefacts, with the quiet rerun as the control).
* Pre-fix binary stress run for `corrupt column file` (the deterministic
  unit-level control was used instead; a pristine-tree run of the new
  test was not done).
* (The known load-sensitive flake
  `stalled_stream_statement_timeout_frees_blocking_thread`, which failed
  job-9 suite #1 under load, passed in both valid soak2 suites.)
* Fix for the §4 power-loss recovery latency (report-only; needs its
  own investigation into leader apply catch-up after restart).
* No fix attempted for `schema changed` granularity (by design retryable).
* (Speed: all five workloads completed, §8.)
* Nothing committed (leader commits); no Windows builds; no other hosts
  beyond dev-03/server/laptop as assigned.
