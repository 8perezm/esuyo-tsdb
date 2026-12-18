# Independent review of fix/powerloss3 — ROUND 2 (reviewer Hy4, worktree review-powerloss4)

Branch under review: `review/powerloss4` = `fix/powerloss3` merged with current
`main` (author Ember, `docs/powerloss3.md`). Start 18:17 UTC, 2026-12-17;
time budget 2.5 h. All builds/tests ran on the two Linux bench machines;
nothing was built or tested on Windows. Product source was NOT edited in the
review worktree; all new files are under `docs/` and `scripts/review_powerloss5/`.
Scratch source copies (`fault-src`, `control-src`) were made only under
`~/bench/wt-review-powerloss4-srv/` and the laptop `~/bench/wt-review-powerloss4/`.

## Verdict: **NO-GO**

Every safety property the author claimed for the *acknowledged-write /
convergence / verify-data-after-convergence* path reproduced cleanly under my
own independent harness runs: the model is now per-inode, the oracle is
non-vacuous (N=15–1041 aged acks per run, never 0), the entire wide matrix on
the final binary is green, real SIGKILLs at the main heal phases recover,
snapshot INSTALL was forced and proven, and gates + speed are clean.

The merge is nevertheless blocked by one **HIGH** finding that is itself a
mandated negative control (item 5): **the `.healproof` marker disables the
`verify-data` WAL cross-check for the healed partition permanently, so a
genuinely truncated/flipped column is NOT detected**. On three real healed
data dirs, zeroing every column gave `verify-data` rc=0 *with* the marker and
rc=1 (`corrupt=23/27/28`) with the same marker removed. The author's
requirement row F3 explicitly claims "no weakening for real corruption";
this disproves it. This is a verification-integrity regression introduced by
the fix, independent of the (passing) acked-write oracle.

---

## Mandatory requirements table

| ID | requirement | status | evidence (file / key number) |
|---|---|---|---|
| R1a | Read repaired `powerloss.py`/`shim.c`: fsync semantics — fd aliasing, dup, reopen, rename, dir fsync, O_DSYNC, `sync_file_range`, fdatasync vs fsync, metadata | DONE (with INFO gap) | code read; `powerloss.py:115-261`, `shim.c:163-214,302-320,416-425,455-501`; O_DSYNC/SFR not recorded — product never uses them (grep: 0 uses in `src/`) |
| R1b | Run author's model selftest | DONE | `~/bench/wt-review-powerloss4/selftest.log`: 8/8 PASS, `self-test failures: 0` |
| R1c | Add 3 adversarial synthetic traces incl. a negative that must lose data | DONE | `scripts/review_powerloss5/my_model_tests.py`, `~/bench/wt-review-powerloss4/model_tests2.log`: N=91 cases, FAILURES=0 (A1 dup+close+alias fsync, A2 rename+dir fsync, A3 negative fsync-of-other-inode, A4 unlogged alias) |
| R1d | Re-run first-review failing case: non-vacuous, `--inter-write-ms 100`, cut 24 and reordered cut 9; must converge with all aged acks; print N (N=0 invalid) | DONE | `~/bench/wt-review-powerloss4-srv/runs/seed1234x30.log`: `cut 24 phase 1: converged rows=240 oracle_checked=19`, verify-data rc=0 ×3; `.../nonmono.log`: `cut 9 phase 1: converged rows=100 oracle_checked=5`, verify-data rc=0 ×3 |
| R2 | Final-binary wide matrix: seeds 1-5 ×30 + 1234 ×100; all variants; leader/follower/two-node/double cuts; acked oracle; byte-identical all 3; verify-data rc 0 on every node; no duplicates | DONE | `~/bench/wt-review-powerloss4-srv/runs/summary.txt`: 10 final-binary runs, all rc=0, N=275–1041, FAILURES=0; per-cut lines all `verify-data rc=0`; seed1234×100 N=1041 |
| R2b | Any lost acked write / divergence / failing verify-data is a blocker | DONE (none found) | same logs; `grep '^FAIL:'` = 0 in every matrix log |
| R3 | SIGKILL during heal at every phase; after kill: idempotent, equal columns, verify rc 0, rejoin/converge, no acked row lost; two nodes at once | PARTIAL | `~/bench/wt-review-powerloss4-srv/runs/kills/summary.txt`: pre_marker/post_marker/between_columns (1 & 2 nodes)/pre_truncate → rc=0, N=15 aged acks each, verify rc=0, equal column row-counts. `pre_sidecar` NOT reached (no `.checksums` exists — conditional rewrite is a no-op); not every individual column cut separately |
| R4 | Force snapshot INSTALL, cut during/after, converge + verify | DONE | `~/bench/wt-review-powerloss4-srv/runs/snapinst.log`: leader purged=9899, n3 `snapshot_installed=9999`, rows=11000/11000, cut→converge 22000×3, verify-data rc=0 ×3, FAILURES=0 |
| R5 | Re-read heal + fold + marker; heal-then-tamper → verify-data MUST fail; marker lifecycle | DONE — **negative control FAILED (finding F1)** | `heal_tamper.py` N=4: TAMP/NOMK rc=0 (expected !=0); `heal_tamper2.py` N=8: marker dirs rc=0 vs marker-removed rc=1 (`corrupt=23/27/28`); code read `apply.rs:4693-4943`, `partition.rs:3806-3896,4132-4307` |
| R6a | Gates: fmt, clippy -D warnings, targeted ×3, full suite ≥1 (exit gate: ×2) | DONE | `~/bench/wt-review-powerloss4-srv/gates.log`: FMT_RC=0, CLIPPY_RC=0, TARGETED_1/2/3_RC=0; `full1.log` AND `full2.log` each rc=0, 193 test-result lines / 2369 passed / 0 failed / 25 ignored |
| R6b | Speed vs pristine main: 7 alternations, runs ≥5 s, quiet, load <2; raft INSERT, standalone INSERT/COPY/UPDATE, startup 2000 partitions | DONE (with control caveat) | `~/bench/wt-review-powerloss4/timing.jsonl` (56 results, 7/case) + `timing-startup.jsonl` (6 results): Δ +1.47% / +1.75% / −3.64% / −2.42% / +0.03%; all statement runs ≥6.1 s; load ≤1.6 at start |
| EG1 | Requirements table at top of report | DONE | this section |
| EG2 | Finish open PARTIAL/NOT-DONE items if >20 min left | DONE (attempted) | R3 phase gaps exercised as far as the scratch binary allowed; R5 negative control completed (it failed); startup timing fixed and rerun |
| EG3 | Negative control for every oracle/probe; shown capable of failing; print N | DONE | `oracle_negctl.py`: good N=10 failures=0, broken N=10 failures=1; my own first model-trace version FAILED 36/91 (missing dir fsync) — model correctly drops unsynced names; `heal_tamper2.py`: check fails with marker removed (rc=1, corrupt=23-28) |
| EG4 | Speed table vs main; any >+2% is a finding | DONE | Speed section: max +1.75% (no finding); control is pre-fix-equivalent, not byte-exact main (stated) |
| EG5 | Full suite twice with real counts | DONE | `full1.log` = 2369 passed / 0 failed / 25 ignored across 193 test-result lines; `full2.log` = identical 2369 / 0 / 25 across 193 lines; both rc=0 |
| EG6 | Cleanup: own PIDs only, delete build/data dirs, list remains | DONE | Cleanup section |
| EG7 | Last section "What I did NOT do" | DONE | final section |

---

## Findings (severity ordered)

### F1 — HIGH (blocker): heal marker blinds `verify-data` to real column corruption

`wal_append_behind_issues` (`partition.rs:4209-4213`) skips **every** append
with `seq > floor` for a partition carrying a `.healproof` marker. The heal
writes `floor = applied_floor = applied_seq.max(coverage_seq)`
(`apply.rs:4711,4843`), which in every real cut I examined was `3` — the
`CreateTable` seq. All real appends have `seq >= 4`, so the WAL cross-check is
disabled for the healed partition for its entire later life; the marker is
never advanced or cleared by later writes.

The only other corruption detector is the `.checksums` sidecar, but the heal
deliberately creates none (`apply.rs:4870-4884`, conditional rewrite only if a
sidecar already exists), and this workload/checkpoint pattern has none.

Empirical negative control on three REAL healed dirs from a preserved
power-loss reconstruction (`~/bench/.../runs/healkeep/KEEP-recon*`), all
columns of a partition zeroed out:

| data dir | marker | rc with marker | rc with marker removed |
|---|---|---|---|
| KEEP-recon24-p1/n1 | floor=3,end=0 | **0** | 1 (`corrupt=23`) |
| KEEP-recon28-p1/n3 | floor=3,end=0 | **0** | 1 (`corrupt=27`) |
| KEEP-recon29-p1/n1 | floor=3,end=0 | **0** | 1 (`corrupt=28`) |

(`heal_tamper2.py`, N=8 cases, `~/bench/.../runs/` output; also `heal_tamper.py`
N=4: truncate+flip and no-marker variants both rc=0 on a dir whose WAL had no
appends). A genuinely corrupt (externally truncated/flipped) column is
therefore hidden by the marker — exactly the case item 5 requires to fail.
The author's own F3 row ("no weakening for real corruption") is not met.

Suggested fix direction (not implemented — I do not own product source):
bound the skip by the heal's provenance window (e.g. skip only appends whose
`start_row <= proven_end` or that the heal actually cut), clear/raise the
marker once the SM has re-applied past `floor`, or always publish a sidecar on
the healed partition so byte-level corruption is detected independently.

### F2 — MEDIUM (limitation): SIGKILL phases not fully enumerated

Real SIGKILL fault injection (scratch binary `fault-src`, env hook at each
phase, `heal_kill_test.py`) passed for `pre_marker`, `post_marker`,
`between_columns` (single node and two nodes cut simultaneously) and
`pre_truncate`: after kill and normal-binary restart each node converged to
the full 200 rows, N=15 aged acks present, `verify-data` rc=0 on all nodes,
column row-counts equal, marker present when expected. The `pre_sidecar` hook
never fired because no `.checksums` sidecar exists on these nodes (the
rewrite is conditional), and I did not kill between every individual column.
The author's "simulated unit-test phases" gap is thus mostly (not entirely)
closed; the sidecar-rewrite kill phase remains unproven in a live process.

### F3 — LOW / INFO (model fidelity, not exercised by this product)

The shim records only `O_CREAT`/`O_TRUNC` in the open "pack" field and logs
`sync_file_range` as a no-op; the model therefore cannot credit `O_DSYNC`
writes as durable-on-write or honour `sync_file_range`. `grep` found no use of
either in `src/`, so this does not affect the product under test. The model
does treat `fsync` and `fdatasync` identically for data (correct) and resolves
durability per inode via dup/reopen/rename/path (verified by the selftest and
my A1/A2/A4 traces). My A3 trace is a positive negative control: fsync of a
different inode does not persist the unsynced file.

### F4 — INFO (control fidelity for speed)

The "pristine main" control is a pre-fix-equivalent scratch build (the two
startup hooks and the fully-overlapping publish target reverted), not a
byte-exact `main` checkout: I could not run `git` against the main repo without
touching a forbidden path. All fix-specific code is startup-only or an O(1)
publish-target choice, so the control is representative; the raw medians are
reported with this caveat.

---

## Evidence details

### Model validity and the first-review failing case

* Author selftest: `scripts/review_durability/powerloss_selftest.py` 8/8 PASS.
* My `my_model_tests.py`: N=91 cases, 0 failures. A1 (write fd10 → dup fd30 →
  close original → fdatasync alias + dir fsync) keeps the synced prefix on all
  20 seeds; A2 (rename + parent dir fsync) keeps the name on all 20 seeds; A3
  (negative) loses the unsynced file in ≥1/40 seeds while the fsynced file is
  always present; A4 (unlogged alias + fsync, nonmonotonic) passes 10 seeds.
  When I first wrote these traces WITHOUT the final directory fsync, 36/91
  checks failed because the model correctly dropped the unsynced directory
  entries — I kept that run (`model_tests.log`) as evidence the check can fail.
* First review's cut 24 (seed 1234, 30 cuts, `--inter-write-ms 100`): previously
  "19 aged acks lost, cluster converged to 0 rows"; now
  `converged rows=240 oracle_checked=19`, verify-data rc=0 on all 3 nodes.
* Reordered-fsync variant (`--nonmonotonic`) cut 9: previously "22 aged
  statements lost"; now `converged rows=100 oracle_checked=5`, verify-data
  rc=0 on all 3 nodes. Both are non-vacuous (N>0) and all aged acks present.

### Wide matrix (final binary, server)

All runs used `ESUYO_BIN=~/bench/wt-review-powerloss4-srv/target/debug/esuyo-server`,
`PYTHONPATH=$HOME/bench/pyclient`, `PORT_OFF=250` (ports 22450-22499), strict
convergence (byte-identical rows + applied==commit==last_log under one leader,
3 stable polls), aged-ack oracle, `admin verify-data` per node after stop.
Full log: `~/bench/wt-review-powerloss4-srv/runs/summary.txt` and per-run
`*.log`.

| run | cuts | aged-ack checks N | FAILURES |
|---|---|---|---|
| seed 1 (×2) | 30 | 313, 315 | 0 |
| seed 2 | 30 | 311 | 0 |
| seed 3 | 30 | 315 | 0 |
| seed 4 | 30 | 318 | 0 |
| seed 5 | 30 | 317 | 0 |
| seed 1234 | 30 | 312 | 0 |
| seed 1234 | 100 | 1041 | 0 |
| double cut (×2 phases) | 10 | 275 | 0 |
| two-node cut 1,2 | 30 | 310 | 0 |
| nonmonotonic (reordered fsync) | 30 | 315 | 0 |
| single-node cut 1 | 30 | 315 | 0 |
| single-node cut 3 | 30 | 312 | 0 |

The model's per-cut variants (lost-after-fsync bytes, torn last record,
zeroed tail, partial 512-byte sector) occur across the 30/100 cut fractions
(`powerloss.py:280-326`); leader/follower identities vary by cut. `recon logs
mentioning snapshot install: 0` in these runs because the workload never
reaches 5000 logs — see R4 for the forced-install test.

### Snapshot install (forced)

`scripts/review_powerloss5/snapshot_install_test.py`: stop follower 3, write
11000 single-row statements through the leader (hard-coded
`SnapshotPolicy::LogsSinceLast(5000)`, `raft.rs:4306` — no env/CLI knob), then
restart the follower. Leader meta: `purged.index=9899`, `snapshot.index=9999`.
Follower 3 meta: `snapshot_installed={"index":9999}` — direct proof of an
install, which the author could not demonstrate. A second install was cut
(SIGKILL 0.7 s after restart) and recovered: all 3 nodes converged to 22000
rows, `verify-data` rc=0 on each, FAILURES=0
(`~/bench/.../runs/snapinst.log`). I cannot prove the 0.7 s kill landed inside
the install transfer itself rather than just after it.

### SIGKILL during heal

`fault-src` (scratch copy) adds `ESUYO_HEAL_HOOK` pauses via
`make_fault_build.py`; `heal_kill_test.py` rebuilds a fresh pre-heal
reconstruction at cut 20, arms the fault binary on node 2 (or nodes 2,3),
SIGKILLs on the hook flag, restarts with the normal binary, and runs the
harness oracle + verify-data + structural checks. Result: all exercised phases
rc=0, N=15 aged acks per run, no acked row lost, verify-data rc=0, equal
column row-counts (`~/bench/.../runs/kills/summary.txt`).

### Gates

Server, final code, test executables deleted after every run
(`find <target>/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete`):

| gate | result |
|---|---|
| `cargo fmt --all -- --check` | rc=0 (`gates.log`) |
| `cargo clippy --all-features --all-targets -- -D warnings` | rc=0 (`gates.log`) |
| targeted `raft_cluster,repl_apply,repl_wal,snapshot_two_phase,delete_crash,transactions_repl` ×3 | 3× rc=0; each 6 binaries, 151 passed / 0 failed / 3 ignored (`gates.log`) |
| full suite 1 `cargo test --all-features --no-fail-fast` | rc=0; 193 test-result lines, 2369 passed / 0 failed / 25 ignored (`full1.log`) |
| full suite 2 (final) | rc=0; 193 test-result lines, 2369 passed / 0 failed / 25 ignored (`full2.log`, finished 19:38:35 UTC) |

### Speed (laptop, `~/bench/run/quiet`, load ≤1.6 at start, ≥5 s statement runs)

Release binaries built on the laptop; 7 alternations, order swapped on even
rounds. Raw: `~/bench/wt-review-powerloss4/timing.jsonl` (56 results) and
`timing-startup.jsonl` (6 results).

| workload | control median | fixed median | Δ | min run |
|---|---|---|---|---|
| 3-node Raft INSERT (20k) | 6.8577 s | 6.9587 s | +1.47% | 6.12 s |
| standalone INSERT (100k) | 7.1149 s | 7.2397 s | +1.75% | 6.89 s |
| standalone COPY (20M) | 6.5907 s | 6.3511 s | −3.64% | 5.91 s |
| standalone UPDATE (20M) | 6.3500 s | 6.1962 s | −2.42% | 6.15 s |
| startup, 2000 days ×3 tables | 2.2133 s | 2.2140 s | +0.03% | — (sub-10 s by construction) |

No workload exceeds +2%; no speed finding. Startup medians are identical at
millisecond resolution. Control caveat in F4.

---

## Cleanup state

* All harness processes, servers, builds and suites were joined before this
  report; no process of mine is left running.
* Server: test executables deleted after every cargo run; my build target
  `~/bench/wt-review-powerloss4-srv/target` (1.8 GB) deleted after full suite 2
  — free disk 68→70 GB (floor 20 GB, always stayed above 22 GB). Run/data dirs
  under `~/bench/wt-review-powerloss4-srv/runs/` and `full1.log`, `full2.log`,
  `gates.log` retained as small evidence. A `cargo build --release` PID seen
  after cleanup belongs to another worker (my server work was `cargo test`,
  finished 19:38:35 UTC).
* Laptop: `/dev/shm` timing data dirs (`wt4-speed`, `wt4-speed-val`,
  `wt4-speed-startup`) deleted after the runs; `/dev/shm/wt4-rel-target`
  (698 MB) deleted in final cleanup; free shm back to 30 GB. Release binaries,
  timing/model logs retained as evidence.
* I did not run `rm -rf` on any other worker's directory.

## What I did NOT do

* Did not edit product source in the reviewed worktree (only scratch copies on
  the bench machines); no commit/merge/rebase/push.
* `pre_sidecar` SIGKILL phase and kill between every individual column were
  not exercised (no sidecar exists on the cut nodes; phase hook never fired).
* Marker lifecycle cases not exercised end-to-end: explicit backup restore,
  a later VACUUM, and snapshot install *on a node carrying a heal marker*. The
  marker-merge (highest floor) unit case D and the "copy of a data dir" case
  (MKC, rc=0) were checked; a stale marker was observed to stay at floor=3
  while applied stayed at 3 (no further appends landed in that probe), so the
  "stale marker after later writes" consequence is argued from code + the F1
  tamper result rather than a separate long-running test.
* Speed control is pre-fix-equivalent, not a byte-exact `main` build (F4).
* The second-install SIGKILL timing (0.7 s) is best-effort; I did not prove the
  kill landed strictly inside the snapshot transfer.
* No `psql`/JDBC/SQLAlchemy client install was needed; all client traffic used
  the existing `PYTHONPATH=$HOME/bench/pyclient` psycopg driver.
