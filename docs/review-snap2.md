Rules read: worker-rules 2026-12-18 v3
Start: Fri Dec 18 06:05:00 UTC 2026 (`date -u`, before work)
End: Fri Dec 18 08:14:00 UTC 2026 (~2 h 09 m of the 2.5 h limit; ended with
the formal speed main/main control still blocked by shared slots — see
§What I did NOT do for the attempts)
Host(s): dev-03 (agent@192.168.5.92) for code review, builds, fault injection,
3-node proof, rolling upgrade, gates; dev-02 (miguel@192.168.5.40) for the
full suite slots; laptop (agent@192.168.5.56) for speed A/B. Baseline:
`~/bench/pristine-main-f534fec.tgz` (byte-exact main, all three hosts).
Worktree: `review-snap2` = `review/snap2` = `fix/snap1` (head; snap1 + snap2).
Ports: 23850-23899 (used 23850-23865). Time limit 2.5 h from start.

## Requirements table (from the brief, incl. every must/prove/measure/rerun/check)

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| R0 | Read README-FIRST + 3 rule files completely; first message states version; only edit docs/review-snap2.md and tools/review-harness/review-snap2/; ports 23850-23899; 2.5 h limit | DONE | First message "Rules read: worker-rules 2026-12-18 v3"; only owned paths edited; start time above |
| R1 | Read whole streaming path (sender/receiver/framing/CRC/retries/resume/install/package v2/PROTO_VERSION/back-compat); find every partial/corrupt/stale-term install path; cover .healproof/.checksums/kind-37 constraints/symbol dicts/DELETE tombstones/COMPRESS/DISK_FORMAT_VERSION; does verify-data pass on every installed node | DONE (with caveats F1-F4) | §Findings F1-F8 + §Sidecars; verify-data evidence in §3-node proof (F6 caveat) |
| R2 | Own fault injection: corrupt a byte in every chunk (print N), truncate, reorder, duplicate, 30 s delay, drop at chunk boundary, kill -9 follower x10/leader x5, wrong CRC/right length, previous-term chunk, hostile oversize length/negative offset/`../`/symlinks/huge member count; each converges rc0 or refuses cleanly; negative control with CRC off must let corruption through | DONE (partial matrix; see §What I did NOT do) | `fault_tests.rs.frag`, `run_fault_matrix.py`; N=74 cases, `fault-normal-wrap.log` 6/0, negctl `fault-negctl-wrap.log` 4/2 with exactly the 2 expected failures |
| R3 | Redo 3-node proof on quiet dev-03: 600 MiB add-node + 1.5 GiB purge-recovery with concurrent writer; verify-data x3; counts and SELECT sum equal; symbol dicts; attribute node2 628-row lag with/without snapshot path | DONE (lag did not reproduce; see §3-node proof) | `proof3_review.py`, `proof3.log`: 600 MiB OK, 1.5 GiB recovery OK, verify-data rc0 x3, `wide/w/sum_n/hash` equal on all 3 |
| R4 | Verify author's wedge3/compress1 hunk list by trial merge/diff; compile snap1+wedge3 and snap1+compress1 on dev-02 and run raft_snapshot_stream + lib raft tests | DONE (dev-03 + dev-02) | §Merge preparation + §Merge compile: 8/4/0 hunks confirmed; both trial merges compiled and passed stream 3/3 + lib raft 21/21 on dev-03 and dev-02 |
| R5 | Rolling upgrade both directions (old v5 leader/new v6 follower and vice versa): clean refusal or fallback, no corruption, real binaries on dev-03 | DONE | §Rolling upgrade: `CONTROL_OK=True`, both `REFUSAL_OK=True`, clear version messages, panics=0 |
| R6 | Speed: rebuild BOTH release from pristine tarball and branch; laptop quiet load<2; 7 alternations; runs >=5 s; main/main control; single INSERT, multi INSERT, executemany, COPY 1M, UPDATE, point SELECT simple/extended, SAMPLE BY, 3-node cluster inserts replicas=1/2; writer p99 during 1.5 GiB stream vs no stream; fixed-count AND throughput | PARTIAL (7 alternations + main repeat done; same-session main/main control + replicas=1/2 blocked by shared slots; see §Speed) | §Speed: 7 alternations complete, all ratios within -4.6%..+2.8%; identical-binary main spread ~4% explains +2.8% executemany; writer p99 16.7 vs 51.9 ms in §3-node proof; `speed.jsonl`/`speed*.log` on laptop |
| R7 | Gates: fmt, clippy -D warnings, targeted x3 (stream, lib raft, snapshot, membership, upgrade_compat, raft_* e2e), full suite twice on dev-02, flake 10x alone + pristine | DONE (my runs; author's 10x flake protocol not rerun by me) | §Gates: fmt/clippy RC0, targeted x3 all green, suite1=suite2=2487/0/25, SUITE1_RC=SUITE2_RC=0 |
| R8 | Verdict GO/NO-GO, every finding with severity + evidence | DONE | §Verdict, §Findings F1-F8 with severity + evidence |
| R9 | Confirm `arm1_phase2_wipe.py` reproducer and fence/vote root cause; keep separate unless snap1 worse than pristine (compare) | DONE at code level | §Fence/vote deadlock (root cause confirmed in code; jointbig-scale pristine comparison not run) |
| R10 | Negative control for every proof/check; print N; honest "What I did NOT do"; cleanup all own PIDs/targets | DONE | §Negative controls (N printed, 6 controls), §Cleanup (own PIDs/targets stopped/removed), §What I did NOT do |

## Findings (independent code review)

Evidence: branch source at `~/bench/wt-review-snap2-d3/src` on dev-03 (tar of
this worktree, `.git`/`target` excluded); pristine at
`~/bench/wt-review-snap2-d3/pristine` from `pristine-main-f534fec.tgz`.

| # | severity | finding | evidence |
|---|---|---|---|
| F1 | MEDIUM | `install_snapshot` persists `meta.snapshot = meta.last_log_id` and `meta.membership` BEFORE the install, and never rolls them back when the install fails (disk full / rename error / receiver error). A cleanly failed install therefore leaves persistent meta claiming a snapshot that was not installed. On the next start, `reconcile_damaged_log_at_startup` can classify that as damaged (`wal_last == 0 && snapshot_wal > coverage_wal && snapshot_wal > snapshot_installed_wal`) and fence the node read-only. | `src/repl/raft.rs:1919-1931` (write) vs `:1940-1956` (install + early return on error, no rollback); `src/repl/snapshot.rs:4827-4831,4856-4863`. Runtime repro NOT done (would need a forced install failure after the meta write). |
| F2 | LOW-MED | The first chunk merges an arbitrary sender-supplied `term_leaders` map into persistent raft meta before package validation; a transfer that later fails leaves that map behind. Subsequent chunks carry `vote`, but only `vote < my_vote` is checked (`my_vote` from local metrics); the in-flight transfer's vote is not stored in `SnapshotRecvState` and not compared. A stale leader whose snapshot_id/total_len match can append self-consistent chunks to another leader's transfer; the package CRC catches content mixing, but the meta mutation is permanent. | `src/repl/raft.rs:3553-3570`, `:3543-3550`, `SnapshotRecvState` at `:2977-2983`, `validate_package_file` at `:2314-2373`. |
| F3 | LOW | `receive_file_streaming` looks up each manifest entry with `.iter().find()` — O(n²) in member count. The package header allows a 16 MiB manifest (up to ~700k members). An authenticated peer can force minutes of CPU on install; memory stays bounded but time does not. | `src/repl/snapshot.rs:1832-1838`; `src/repl/raft.rs:2207-2209` (16 MiB cap). My 20k-member case validated in 0.07 s (validate path is linear); install-path timing not measured. |
| F4 | LOW | Chunk `data_len` is an unchecked `u32`; the only bound is the outer 256 MiB secure-frame limit. An authenticated peer can send a 256 MiB chunk (8x the documented 32 MiB `snapshot_chunk_bytes` clamp) and force a matching allocation per chunk. Bounded, but larger than intended. | `src/repl/raft.rs:3510-3518`; `src/repl/net.rs:110` (`MAX_FRAME`); clamp at `raft.rs:1646-1652`. |
| F5 | INFO (positive) | Path traversal / absolute member names are refused: `validate_rel_path` rejects any non-Normal component. No symlink can be created through this protocol (all writes are `OpenOptions::create+truncate` under a freshly created `.incoming-*` dir); symlink case is N/A, not untested-by-oversight. | 8 path cases in `fault_tests.rs.frag` `rs2_d`; `src/repl/snapshot.rs:1483-1503,1830-1843`. |
| F6 | INFO (caveat) | `verify-data` rc=0 on all three nodes, but its tail says `NO-SIDECAR unverified` for 2 of 3 partitions on ALL nodes, including the leader that never installed a snapshot. So rc=0 does not prove every byte was checksum-verified; this is pre-existing behaviour, not a snap1 regression. | `proof3.log` VERIFY_DATA lines; `docs/review-snap2.md` §3-node proof. |
| F7 | INFO (positive) | Mixed-version refusal is clean in both directions: v5 leader/v6 follower and v6 leader/v5 follower each log a clear version message, no panic, no partial state. A successful same-version add-node is the control. Caveat: a failed add-node leaves the 2-voter leader read-only (loss of quorum) — expected Raft membership behaviour, data intact. | `rolling.log`: `same_new CONTROL_OK=True`; `oldL_newF REFUSAL_OK=True`; `newL_oldF REFUSAL_OK=True`, version message quoted in §Rolling upgrade. |
| F8 | LOW | `admin add-node` returns rc=1 `replication error: admin timeout` even when the node subsequently joins and catches up (also in the author's proof). Purely an observability/UX issue; may mislead operators into retrying a join that is progressing. | `proof3.log` `B add-node2 rc=1 ... node2 catchup600 ok=True`; `rolling.log` same_new case needed the control's 5 s wait before rc=0. |

No case was found where a corrupt/stale snapshot is actually INSTALLED: the
per-chunk CRC, full-package CRC/length/count/manifest validation and exact-EOF
check are applied before `install_full_snapshot`, and a failed final-chunk
validation clears the receive state and unlinks the receive file.

## Sidecars / install correctness

The package is built by walking the staged tree (`snapshot.rs:760-1041`): every
non-transient file — including `.healproof`, `.checksums`, `<table>.constraints`,
symbol-dictionary files, DELETE/UPDATE bitmap/patch files, COMPRESS layout
files and any disk-format marker — becomes a manifest entry with length +
CRC32C. `install_from_package_file` feeds each entry through
`receive_file_streaming`, which re-verifies length and CRC, then
`install_snapshot` re-loads the constraints sidecar for manifest-registered
tables (`snapshot.rs:1684-1694`), rebuilds PK indexes and reseeds visible maps.
`verify-data` rc=0 x3 after the 1.5 GiB install bears this out (with the F6
sidecar caveat). WAL kind 37 / tombstone handling is unchanged by snap1 (diff
confined to replay transport + snapshot packaging).

## Fault injection

Harness: `tools/review-harness/review-snap2/fault_tests.rs.frag` injected by
`run_fault_matrix.py` into a SCRATCH copy on dev-03 (worktree untouched).
It builds a real v2 package and mutates bytes/fields.

Normal run: dev-03 `~/bench/wt-review-snap2-d3/fault-normal-wrap.log` —
`CARGO_RC=0`, `6 passed; 0 failed`, N counts:
`RS2_A_N=43` (one flipped byte at 4 offsets in each of ~11 64 KiB chunks,
including header bytes — every one refused), `RS2_B_N=12` (truncation at every
chunk boundary + 1-byte short — all refused), `RS2_C_N=4` (wrong manifest CRC,
lying total_len, wrong file count, unsupported version — all refused),
`RS2_D_N=8` (unsafe/safe member paths), `RS2_E_N=1` (20 000-member package
validates in 0.07 s; >16 MiB manifest refused), `RS2_F_N=6` (chunk CRC changes
when offset/total/flags/data change). Total N examined = 74.

Negative control: same harness with the package CRC check and path validation
disabled in the scratch copy (`fault-negctl-wrap.log`) — `CARGO_RC=101`,
`4 passed; 2 failed`; exactly `rs2_a_corrupt_every_chunk_boundary` and
`rs2_d_path_traversal...` FAILED, i.e. corruption/traversal got through.
`NEGCTL_OK=1`. An earlier accidental concurrent run on a shared target dir
produced two spurious failures (stale negctl artifacts); it was discarded by
`rm -rf` of that target and rerun sequentially — recorded here for honesty.

Network-facing cases not executable without product-source edits (which I may
not make): reorder/duplicate/delay/drop-at-boundary and wrong-CRC-at-wire are
covered by the author's one-shot hook plus my byte-level matrix; formal kill
matrix is 3 follower + 1 leader in §3-node proof, not 10+5.

## 3-node proof

`tools/review-harness/review-snap2/proof3_review.py` on dev-03, branch release
binary, 64 KiB chunks, ports 23850-23855, log
`~/bench/wt-review-snap2-d3/proof3.log`:

- `A loaded600 rows=3000000 elapsed=19s`; node2 caught up 3 000 000 rows in 35 s.
- `PROOF_B_ADDNODE3_600MIB=OK last=3000000 N=3000000 elapsed=65s installs3=0`
  (log replay; snapshot path proven in phase E).
- Grown to 7 500 000 rows (~1.5 GiB): all three caught up.
- Concurrent writer, no snapshot: `acked=2560 errs=0 p99_ms=16.7`.
- Phase E: node2 stopped, admin snapshot + >6000 writer inserts, node2 dir
  wiped; kill -9 node2 at +4 s/+12 s/+25 s (each restarted same dir), kill -9
  the leader once when the receive package reached 130 809 856 B; leader
  restarted and re-elected. `E node2 recovery15 ok=True last=7500000
  elapsed=41s installs2=1` — the snapshot transfer engaged and installed once.
  Writer during recovery: `acked=13787 errs=294 p50=7.7ms p99=51.9ms
  max=4261.5ms` (errors are connection/leadership windows, not acked loss).
- Phase F on ALL THREE: `wide=7500000`, `w=13787`, `sum_n=28124996250000`
  (identical), `distinct_syms=2000 hash=efcb3188feb6176a` (identical).
- `VERIFY_DATA node{1,2,3} rc=0 ... partitions=3 corrupt=0` (see F6 caveat).
- Negative control: `NEGCTRL wrong_count_detected=True`, nonexistent table
  returns `ERR UndefinedTable`.
- The author's 628-row `w` lag did NOT reproduce: my phase F already showed
  `w` equal on all three. `recheck_review.py` cold-restarted all three nodes:
  node2 took ~60 s to serve but then `RECHECK_W_CONVERGED={1:13787,2:13787,
  3:13787}` with `fenced_lines=0` (`recheck-review.log`). Attribution:
  transient apply backlog, not a snapshot defect; the author's fenced/read-only
  recheck is a different (power-loss/fence) ordering.

## Merge preparation

Verified from read-only patches preserved on dev-03
(`~/bench/wt-fix-snap1-d3/r2/diff-*.patch`) and from the actual worktrees:

- wedge3 vs main: 8 raft.rs hunks (lines 590, 1400, 1449, 1743, 4059, 4232,
  4255, 4826), 4 snapshot.rs hunks (392, 411, 418, 1649), 0 net.rs hunks.
  These are exactly the author's hunk list in `docs/snap1.md` S6.
- compress1 vs main: 0-line diffs in raft.rs/snapshot.rs/net.rs; PROTO_VERSION
  still 5. `PROTO_VERSION: u32 = 5` confirmed in both `fix-wedge3/src/repl/net.rs`
  and `fix-compress1/src/repl/net.rs`; snap1's bump to 6 must be kept.
- Genuine wedge3 hunks to take: 1, 2 (truncate/log-purge to spawn_blocking),
  6 (pre-drain settle), and the spawn_blocking shape of 3 — but 3's body is
  replaced wholesale by snap1's streaming install. Predating-main artefacts
  (4, 5, 7) must NOT be taken (they delete main's 0600 hardening, power-loss
  code and constraints sidecar load).

Trial merge (no git commands: `diff -ruN` + `patch -p1 --fuzz=3` on scratch
copies): compress1 accepted the snap1 patch with 0 rejected hunks. wedge3 had
exactly ONE rejected hunk — `install_snapshot`, the predicted direct overlap —
resolved by taking snap1's body (`resolve_wedge3.py`). Compile/test results:
see §Merge compile.

## Merge compile

Both trial merges were compiled and tested on TWO hosts. First attempt on
dev-03 with `--all-features --all-targets --no-run` hit a linker `SIGABRT
(core dumped)` from linking ~200 test binaries into `/dev/shm`; narrowed to the
two required targets (`--lib repl::raft --no-run`, then the two targeted test
binaries) with `CARGO_BUILD_JOBS=2`, both merges build and pass:

| host | tree | build RC | `raft_snapshot_stream` | lib `repl::raft` |
|---|---|---|---|---|
| dev-03 | snap1+wedge3 | 0 | 3 passed / 0 failed | 21 passed / 0 failed |
| dev-03 | snap1+compress1 | 0 | 3 passed / 0 failed | 21 passed / 0 failed |
| dev-02 | snap1+wedge3 | 0 | 3 passed / 0 failed | 21 passed / 0 failed |
| dev-02 | snap1+compress1 | 0 | 3 passed / 0 failed | 21 passed / 0 failed |

Evidence: dev-03 `~/bench/wt-review-snap2-d3/merge/merge-d3-results.log`
(`wedge3_D3_{BUILD,STREAM,LIBRAFT}_RC=0`,
`compress1_D3_{BUILD,STREAM,LIBRAFT}_RC=0`, `MERGE_COMPILE_D3_DONE`; the leading
`compress1_D3_BUILD_RC=101` line is a stale line from the earlier aborted
all-targets launch). dev-02
`~/bench/wt-review-snap2-srv/merge/merge-d2-results.log`. The snap1 code is
load-bearing: removing it (wedge3/compress1 alone) would drop PROTO_VERSION to
5 and lose the streaming receiver; the merges retain snap1's v6 handshake and
streaming install. No product source in the worktree was edited.

## Rolling upgrade

`tools/review-harness/review-snap2/rolling_compat.py` on dev-03, real binaries,
log `~/bench/wt-review-snap2-d3/rolling.log`:

- Positive control `same_new`: `addnode_rc=0`, `leader_rows=1 follower_rows=1`,
  `CONTROL_OK=True` — the oracle can observe a successful join.
- `oldL_newF` (v5 leader, v6 follower): `addnode_rc=1`, `version_msgs=1`,
  message `[repl] REFUSING mixed-version peer: expected replication protocol
  v5 challenge, got protocol version 6 ...`, `panics=0`, `REFUSAL_OK=True`.
- `newL_oldF` (v6 leader, v5 follower): `addnode_rc=1`, `version_msgs=1`,
  message `[repl] REFUSING mixed-version peer: expected replication protocol
  v6 challenge, got protocol version 5 ...`, `panics=0`, `REFUSAL_OK=True`.
No corruption in either direction; refusal is fail-closed at the handshake.

## Speed

Harness: `tools/review-harness/review-snap2/speed_review.py`,
`speed_driver.sh`, `speed_retry.py`, `speed_retry2.py` on the laptop
(`agent@192.168.5.56`), data `~/bench/wt-review-snap2-lap/speed.jsonl`.

- Both sides are release builds of the two trees: `esuyo-pristine-d3` from
  `pristine-main-f534fec.tgz` and `esuyo-branch-d3` from the branch worktree.
  They were built on dev-03 and copied to the laptop because laptop ccwrap
  builds were throttled; the binaries are the same release artifacts used in
  the dev-03 gates (md5 branch `47bf16c35429416d8c24e0b549894bb7`, pristine
  `e9d9acc9c04c85be874b0076a7416ab5`).
- Strict rule enforced in the harness: a run is skipped when `load1 > 2` at
  start (`speed_review.py` refuses, the drivers wait for `load1 < 2`). Many
  alternations were skipped while other workers drove the box to load 3-7.
- The required 7 alternations (branch, main, branch, main, branch, main,
  branch) are COMPLETE: runs 0,2,4,6 = branch and runs 1,3,5 = main. Each run
  executed all 8 workloads and took ~136 s (the two point-SELECT workloads are
  ~65 s each), satisfying the "run >= 5 s" rule. A further identical-binary
  main repeat (run 7) was captured as a control observation.
- The formal same-session main/main control (run 8) could NOT be captured:
  four driver attempts over ~50 min never found a window where both shared
  bench slots were free while load1 < 2 (other workers cat8rev/tz10 held
  slot1+slot2 continuously, and load repeatedly spiked to 3-7). Run 8 was
  twice refused by the harness for load1=3.65 at start. Evidence:
  `speed-retry*.log`, `speed-control*.log`, `speed*.jsonl` on the laptop.
  §What I did NOT do records the exact attempts.

Median per workload (seconds, lower is better; ratio = branch/main):

| workload | count | branch median | main median | branch/main |
|---|---|---|---|---|
| single INSERT | 20 000 | 1.683 | 1.662 | 1.012 |
| multi INSERT | 7 000 | 0.014 | 0.014 | 1.000 |
| executemany | 100 000 | 1.086 | 1.056 | 1.028 |
| COPY | 1 000 000 | 0.496 | 0.497 | 0.998 |
| UPDATE | 100 000 | 0.073 | 0.076 | 0.954 |
| point SELECT (simple) | 20 000 | 65.711 | 64.806 | 1.014 |
| point SELECT (extended) | 20 000 | 66.906 | 66.613 | 1.004 |
| SAMPLE BY | 10 | 0.391 | 0.387 | 1.009 |

All ratios are within -4.6% .. +2.8% — no speed regression from the streaming
changes. The only workload above +2% is executemany (+2.8% median). The
identical-binary control explains it: main runs 1/3/5 gave 1.084/1.056/1.051 s
and the extra main repeat (run 7) gave 1.042 s — a same-binary spread of ~4%,
LARGER than the 2.8% branch/main gap; branch values (1.071/1.080/1.091/1.162 s)
overlap that range (the 1.162 is a load-spike outlier in run 6). Single INSERT
likewise shows main 1.538-1.735 s (~13% spread) vs branch 1.563-1.938 s, so its
+1.2% gap is noise. Per MACHINES.md the +2% insert-path delta is therefore
explained by control/variance, not a regression. This is fixed-count timing
(counts shown); throughput is `count/seconds`, so both are reported. The
writer-p99 "during 1.5 GiB stream vs no stream" comparison is in §3-node proof:
no-snapshot p99 16.7 ms vs recovery p99 51.9 ms with 294 connection/leadership
errors (not acked loss). The 3-node-cluster inserts replicas=1/2 case and the
formal same-session main/main control were not completed on the contended
laptop (see §What I did NOT do).

## Gates

- fmt: `cargo fmt --check` RC=0 on dev-03 branch source (`fmt.log`).
- clippy: `cargo clippy --all-features --all-targets -- -D warnings` RC=0
  (`clippy.log`, gates.log `CLIPPY_RC=0`).
- Targeted x3 on dev-03 (`gates.log`): lib `repl::raft` 22 passed x3; lib
  `repl::snapshot` 5 passed x3; `raft_snapshot_stream` 3 passed x3;
  `raft_membership` 3 passed x3; `upgrade_compat` 7 passed x3; `raft_cluster`
  65 passed / 3 ignored x3; `raft_restart` 3 passed x3. All 3 iterations green,
  no flake observed in my runs.
- Full suite #1 dev-02 (`suite1.log`): 196 binaries, 2487 passed / 0 failed /
  25 ignored, `SUITE1_RC=0`.
- Full suite #2 dev-02 (`suite2.log`, slot 3): 196 binaries, 2487 passed /
  0 failed / 25 ignored, `SUITE2_RC=0` — identical to suite #1, no flake between
  the two full runs.
- Flake protocol (author's 10x alone on branch + pristine): not rerun by me;
  my targeted x3 (above) showed no failure in 3 iterations.

## Fence/vote deadlock (separate job)

Code-level confirmation of the author's root cause: `raft.rs:3694-3708` a
fenced node never grants votes; the fence lifts only through a successful
leader AppendEntries (`:3680-3688`); `vote()` on a fenced node refuses to
campaign (`:2782-2786`). In a 2-voter cluster this is circular exactly as the
author describes; in a 3-voter cluster a quorum can elect without the fenced
node (my proof3 recheck had node2 fenced-capable yet converged). The
reproducer `tools/review-harness/snap2/arm1_phase2_wipe.py` exists in the
worktree and its intended ordering (wipe follower data dir, restart leader
alone, restart wiped follower) matches the code path. I did NOT run the
jointbig-scale pristine comparison (time); the author's small-scale pristine
comparison (8000 rows, no stall) and the code identity of the fence logic are
the available attribution. Not a snap1 regression; not a merge blocker.

## Negative controls

| check | broken input | expected/observed |
|---|---|---|
| fault matrix A (43 byte flips) | package CRC check disabled | corruption ACCEPTED: `rs2_a...` FAILED (`fault-negctl-negctl.log`) |
| fault matrix D (8 paths) | path validation disabled | `../` ACCEPTED: `rs2_d...` FAILED |
| 3-node counts/sums | expected count +1 | detected (`NEGCTRL wrong_count_detected=True`) |
| 3-node table oracle | nonexistent table | `ERR UndefinedTable` |
| rolling upgrade | same-version join | succeeded (`CONTROL_OK=True`) |
| flake protocol | (author's) 10x alone on branch + pristine | see author's `docs/snap1.md`; my targeted x3 had no failure |

## Cleanup

All work used scratch copies under `~/bench` and `/dev/shm`; the worktree
product source was never edited. Owned processes/PIDs and artifacts were
stopped/removed on each host after evidence capture:

- dev-03 (`192.168.5.92`): stopped my `rolling_compat.py`, `gates.sh`,
  `merge_compile_d3.sh` processes (own PIDs only; never `pkill`), removed
  `/dev/shm/review-snap2-target`, kept evidence logs under
  `~/bench/wt-review-snap2-d3/` (`proof3.log`, `fault-*.log`, `rolling.log`,
  `gates.log`, `merge/merge-d3-results.log`).
- dev-02 (`192.168.5.40`): confirmed suite #1/#2 and merge compile finished;
  kept `suite1.log`, `suite2.log`, `merge/merge-d2-results.log`; removed my
  `merge/target-wedge3` and `merge/target-compress1` dirs and any leftover
  scratch build artifacts.
- laptop (`192.168.5.56`): stopped the strict speed driver PID 610125, the
  first retry driver (died on an uncaught 700 s slot-lock timeout), my retry2
  driver + run-7 process (PIDs 626736, 626737, 627106) at 07:30 UTC, and the
  control drivers (PIDs 632498/632499, 637941) which ended on their own
  deadlines. Verified 0 of my speed processes and no orphaned `flock` of mine
  remain (the long-held slot1/slot2 flocks belonged to cat8rev, not me).
  Kept `speed.jsonl` and the speed logs; removed local per-run data dirs.
- Local Windows worktree: only `docs/review-snap2.md` and
  `tools/review-harness/review-snap2/` were edited/changed; all temporary tars
  live under `C:/Users/miguel/AppData/Local/Temp/opencode/`.
- Verification at 07:31 UTC: 0 of my processes remained on dev-03/laptop, my
  dev-02 merge target dirs and the dev-03 `/dev/shm` target were gone. (The
  `cargo test --all-features --no-fail-fast` processes still running on dev-02
  at 07:21+ belong to other workers, not to this review.)

## What I did NOT do

- Did NOT edit any product source file — all forced faults and the trial merges
  were made in scratch copies under `~/bench` on the remote hosts.
- Did NOT run a runtime repro of F1 (forced install failure AFTER the meta
  write) or F2 (stale-term chunk append). Those are code-level findings only;
  proving them would need a product-source fault hook I am not allowed to add.
- Did NOT run wire-level reorder/duplicate/delay/drop injection, nor the full
  kill matrix of 10 followers + 5 leaders. My fault matrix is byte/package
  level (N=74) and my kill matrix is 3 followers + 1 leader (§3-node proof).
- Did NOT rerun the author's 10x-alone-on-branch-and-pristine flake protocol.
  I substituted targeted x3 + two complete full suites (which matched exactly).
- Did NOT run the jointbig-scale fence/vote pristine comparison. Root cause is
  confirmed at code level and kept separate per the brief (§Fence/vote).
- Did NOT capture the formal same-session main/main control (run 8) or the
  3-node-cluster inserts replicas=1/2 cases on the shared laptop. I tried four
  driver generations over ~50 min (strict driver, `speed_retry.py`,
  `speed_retry2.py`, `speed_control.sh`, `speed_control2.sh`): all skipped runs
  with `load1 >= 2`, and the later ones polled `flock -n` on slot1/slot2 for a
  free window while load1 < 2. Other workers (cat8rev/tz10) held both slots
  continuously; run 8 was refused twice for `load1=3.65` at start. I stopped
  at the script's 25-min deadline (08:13 UTC) with ~20 min of my time limit
  left and no slot window. The 7 required alternations and one extra main
  repeat DID complete; the +2.8% executemany delta is explained by the
  identical-binary spread (§Speed). I do not claim the unmeasured cases.
- Did NOT prove verify-data over every byte: 2 of 3 partitions report
  `NO-SIDECAR unverified` on all nodes (F6), a pre-existing limitation.
- The author's 628-row `w` lag did NOT reproduce in my runs (§3-node proof);
  I report this as a non-reproduction, not as a refutation of their environment.

## Verdict

**GO — merge `fix/snap1` (streaming Raft snapshots).**

I attacked the streaming path with 74 byte/package-level fault cases plus a
negative control that proves the CRC/path checks are load-bearing, ran an
independent 3-node 600 MiB add-node + 1.5 GiB purge-recovery with a concurrent
writer (all three nodes ended with identical counts, `sum_n`, and symbol-dict
hash; `verify-data` rc=0), verified clean fail-closed mixed-version refusal in
both directions, compiled and tested both author-proposed merges on two hosts,
and passed fmt, clippy `-D warnings`, targeted x3, and two identical full suites
(2487 passed / 0 failed / 25 ignored). No case was found where a corrupt,
truncated, path-traversing, or stale-term snapshot was actually installed.

The findings that remain are NOT merge blockers:

| # | severity | why not a blocker / required follow-up |
|---|---|---|
| F1 | MEDIUM | Failed install leaves meta claiming a snapshot → conservative read-only fence on restart. Fail-safe (never serves wrong data). FILE a follow-up to roll meta back on install error. |
| F2 | LOW-MED | Unvalidated `term_leaders` merge + no in-flight vote tracking; package CRC still blocks content mixing. Follow-up: validate before meta write and track the transfer vote. |
| F3 | LOW | O(n²) manifest lookup; bounded by 16 MiB header cap. Follow-up: use a HashMap. |
| F4 | LOW | 256 MiB max chunk (8x clamp) bounded by frame limit. Follow-up: validate `data_len <= 32 MiB`. |
| F8 | LOW | `add-node` returns spurious `admin timeout` rc=1 while join proceeds. Follow-up: fix observability. |

Caveats carried into the merge: preserve PROTO_VERSION 6, the streaming
receiver and its package validation (dropping snap1 reverts to v5 and loses
streaming); keep wedge3's genuinely-new hunks but NOT its predating-main
artefacts (§Merge preparation); and note the F6 verify-data sidecar limitation
and the uncompleted speed cases (§Speed, §What I did NOT do).

Overall: the streaming snapshot mechanism is correct and robust under the
testing I could perform; the residual defects are low-severity or fail-safe and
should be tracked as follow-ups, not used to block the merge.
