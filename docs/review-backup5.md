# Independent review — backup round 5 (`fix/backup4`), model Hy4

Branch under review: `review/backup5` = `fix/backup4` merged with `main`
(`a10ce93`, fix commit `b94c50f`). Prior review: `docs/review-backup4.md`;
prior harness: `scripts/review_backup4/`. Reviewer: Hy4. Started
2026-12-17 00:30 UTC; report window 00:30–~02:xx UTC.

Method: my worktree was copied (tar over ssh, excluding `.git`/`target`) to
`agent@192.168.5.56:~/bench/wt-review-backup5/src` (laptop; release binaries
in `~/bench/wt-review-backup5/bin`, timing under `~/bench/run/quiet`, data
under `/dev/shm/review-backup5-run`, `CARGO_TARGET_DIR=/dev/shm/review-backup5-target`)
and to `miguel@192.168.5.40:~/bench/wt-review-backup5-srv` (server; all cargo
under `flock -s ~/bench/bench.lock`, gates in suite slot 2,
`CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`). Three binaries were built from
source and used as oracles:

* `esuyo-server-new` — branch (`a10ce93`).
* `esuyo-server-old` — the fix commit reversed (`b94c50f^`), i.e. **round 4**
  (slow software CRC, online backup present). Built by reverse-applying
  `scripts/review_backup5/fix.patch` to a copy of the branch source.
* `esuyo-server-main` — true `main` (`22d4b1d`, ops.rs last changed at
  `2d36ebf`): pre-online-backup, no `--online` flag. Built by applying
  `scripts/review_backup5/to_main.patch` (`git diff HEAD main -- src Cargo.toml`)
  to a copy of the branch source.

No product source was changed by this review; only `docs/review-backup5.md`
and `scripts/review_backup5/*`. This is the final report; all seven task areas
were reproduced and are reported below.

## Verdict (final): **GO**

Round-4's two acceptance blockers are fixed: the online snapshot now refuses
a tree whose sealed/keyed/open column file is missing or zeroed, naming the
file, and the offline backup is no longer slower than `main` (it is faster on
every paired run). Every corruption/allow/marker/CLI/grammar case passed
except one diagnostic gap (a missing *variable-numeric offsets* file refuses
with a generic IO error instead of naming the file). Gates are clean, the
full suite is 2295/0, the 30-round Raft matrix is 30/30, the flake test is
clean on an idle host for both branch and `main`, and the 6th SQL result
column works with psycopg and JDBC by position. All seven task areas were
reproduced. Four findings remain, none a blocker: LOW diagnostic gap (F1),
LOW uncapped rayon pool (F2), MED operational apply-poison race that fails
*closed* — no corrupt backup ever produced (F3), INFO pre-existing `main`
v3-manifest incompatibility (F4). One acknowledged all-zero-column offline
gap (declared by the author) is reproduced and recorded separately.

## Gates (server, exactly once)

| Gate | Result |
|---|---|
| `cargo fmt --check` | PASS rc=0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | PASS rc=0 |
| targeted `backup_offline`+`backup_online`+`ops`, run 1/2/3 | 43 passed / 0 failed each run (10+26+7), rc=0 all three |
| feature matrix `cargo check`: no-default, +server, +pg-client, --all-features | all four rc=0 |
| `cargo test --all-features --no-fail-fast` (slot 2, 00:37:51–00:57:47 UTC) | rc=0, **2295 passed, 0 failed, 3 ignored**; `stalled_stream_statement_timeout_frees_blocking_thread ... ok` |

Test executables were deleted after each run (`find .../out/* -type f -executable -delete`);
server free disk was 61–64 GB throughout (floor 20 GB).

## Finding 1 (LOW) — missing variable-numeric offsets file refuses but does not name it

`corrupt5.py online varoffsets-delete`: deleting `1970.01.01/vn/n` (the
variable-numeric offsets file of a table with 12 visible rows) makes the
online SQL backup fail with `io error: No such file or directory (os error 2)`
— rc=1, no destination, server alive — but the error does **not** name the
file. Cause: `create_snapshot_opts` computes `var_blob_len_at(&root.join(offsets_rel), ...)`
with `?` before the `required_files` capture check
(`src/repl/snapshot.rs:545`), so the missing offsets file surfaces as a plain
IO error before the "naming the file" guard at the end of phase 1. The same
case zeroed (0-byte offsets) is caught as `corrupt column file: ... numeric-var
offsets file (0 bytes) has no entry for row 12` (names the file), and the
offline path names it in all variants. Not a silent ship; diagnostic gap
against the stated "naming the file" claim.

## Finding 2 (LOW / operational) — rayon worker count is uncapped

`scan_tree_source`, offline `backup_data_dir_allow_corrupt` and `verify_tree`
use `par_iter()` on rayon's global pool (default = all cores; 20 on the
server). No `ThreadPoolBuilder::num_threads`, no `RAYON_NUM_THREADS` handling,
and no nice value, unlike the delete scan in `src/sql/exec.rs` which uses
explicit 2-thread low-priority pools. A concurrent backup on a shared server
can saturate all cores. The task explicitly asks about this; acceptability
is an owner decision. No false result or data corruption observed.

## Finding 3 (MED, operational) — apply-state poisoning under DDL churn + online backup

The author's own `stress_nasty.py 200` harness (200 rounds of
DELETE/UPDATE/SEAL/CREATE-DROP on a replicated table with a concurrent SQL
`BACKUP TO ... ALLOW CORRUPT`) intermittently poisons the replica's apply
state on the branch and not on round 4:

| binary | runs with `apply state poisoned` | backup failures | corrupt log lines |
|---|---|---|---|
| branch (`new`) | **2 of 7** (one extra repeated run: 2 of 5) | 0 every run | 0 every run |
| round 4 (`old`) | 0 of 6 | 0 | 0 |
| `main` | n/a (no SQL BACKUP) | 200/200 parse errors | 0 |

When it fires, the sealer gets
`sealer: read-only replica: writes rejected: apply state poisoned (apply
failed (io error: No such file or directory (os error 2)))` and the server
requires a restart (`src/repl/state.rs:910` returns `ReadOnlyReplica`). The
same DDL churn with **no backups at all** (`nasty_nobk5.py`) passes 3/3 on
both branch and round 4 with zero errors, so the race needs the
backup/snapshot path; it is newly reachable on the branch. Crucially the
backups themselves **never ship corrupt data**: `fail=0` and
`corrupt_log_lines=[]` in every poisoned run — poisoning strikes the writer
after the backup completed. Severity MED: a live replica can be knocked
read-only by this workload, but it fails closed (no bad backup produced) and
is not a backup-integrity regression. I could not capture the server log
around the first poison event (an 8-run loop with cleanup disabled failed to
reproduce it and emitted no report line), so the exact faulting file/line in
the apply path is not pinned down; the two observations above are the extent
of the evidence. This is worth an owner follow-up, not a GO blocker.

## Finding 4 (INFO) — `main` cannot read v3 manifests at all (pre-existing)

`compat5.py new-online-to-old`: a healthy v3 backup made by the branch is
refused by the true `main` binary with `bad manifest header "esuyo-backup\t3"`
(rc=1, target untouched) — loud, not silent. This is pre-existing (round-3/4
introduced v3); the fix does not introduce a new manifest version or field.
Backward direction passes: a `main` offline backup verifies deep and restores
on the branch. A corrupt-marked branch backup is also refused loudly by
`main`, never silently accepted.

## What passed (evidence)

### HIGH A — missing / zero / truncated column files (28/29 cases)

`corrupt5.py` (release branch binary, ports 21101–21149): built a tree with
sealed clustered `t` (plus UPDATE/DELETE deletion files), sealed clustered
`p`, keyed `k`, variable-numeric `vn`, open `o`, and never-written `empty_t`.
For each of `sealed-{delete,zero,short}`, `keyed-{delete,zero}`,
`open-{delete,zero}`, `varoffsets-{delete,zero}`, `delpart-delete` and
`symlink`, online SQL `BACKUP TO` and offline `admin backup` both refused:

* rc=1, no destination, server still alive;
* error text names the file, e.g.
  `snapshot capture: column file(s) missing from the live tree (2026.12.11/t/gen-000001/qty): partition publishes visible rows but the file is absent; refusing to ship a snapshot missing a column`,
  and for a short file
  `backup refused: 1 source column file(s) failed their .checksums sidecar check (... shorter than recorded in .checksums: 16 < 232 bytes)`;
* all offline counterparts PASS with the same naming.

Healthy-tree controls (including the empty partitions and sidecar siblings):
online and offline backup both rc=0, plain verify and deep verify PASS.
Symlinks are refused online (`symlink ... is not supported in a snapshot/backup
source`) and offline, closing the round-4 LOW-1 asymmetry.

`unmarked5.py`: a self-consistent pre-fix-style v3 backup with one sealed
column removed from both `data/` and the manifest (manifest CRC recomputed),
and a second variant with that column zeroed in `data/` and the manifest entry
rewritten to 0 bytes, are both refused by plain `verify`, `verify --deep`
and `restore` (target untouched), with
`verify refused: backup is missing 1 schema column file(s) (... (missing from
backup; listed in .schema))` / `(zero-length in backup; ...)`. Healthy control
passes. This confirms the effective-set scan does not depend on a
`source_corrupt` mark.

`churn5.py`: **500/500 online SQL backups under churn** (2 writers doing
INSERT/UPDATE/DELETE, a churner doing SEAL, CREATE/DROP TABLE and ALTER ADD
COLUMN) — 0 refusals, 0 corrupt log lines (`corrupt_files=[1-9]`), 0 writer
errors, server alive, duration 6.4 s. No false refusal under races between
capture and check; no destination ever shipped from a damaged source.

### ALLOW CORRUPT, grammar, and client compatibility

* `corrupt5.py allow sql-allow-corrupt` PASS: `BACKUP TO '...' ALLOW CORRUPT`
  on a flipped column ships with manifest `source_corrupt` line, the **6th**
  result column carries
  `source_corrupt:1:2026.12.11/t/gen-000001/qty (prefix CRC mismatch ...)`,
  plain and deep verify refuse with `VERIFY-SOURCE-CORRUPT`, strict restore
  refuses with target untouched, allow restore succeeds and `verify-data`
  names the file after restore.
* `syntax`: `BACKUP TO '...' ALLOW` and `... ALLOW BLAH` are parse errors
  (`BACKUP ... ALLOW must be followed by CORRUPT`), no destination;
  `ALLOW CORRUPT` on a healthy source succeeds with an empty marker.
* `cli error-detail`: `admin backup --online` on a corrupt source now prints
  `online backup failed (sqlstate XX002): corrupt replication log: backup refused: ...`
  with the full message; no bare `db error`.
* `client5.py`: psycopg sees `["dest","wal_seq","term","files","bytes",
  "source_corrupt"]` and the marker in position 6; JDBC 4.2.7.4
  (`getString(6)` by position) reports `JDBC_COLS=6 name6=source_corrupt` and
  the same marker. Both PASS.

### Speed (laptop, `~/bench/run/quiet`, one measurement at a time)

Tree: synthetic 5.36 GiB / 33 LONG columns / 20,300,001 rows, `.checksums`
written by a real server checkpoint (33 entries confirmed), 5,426,310,750
manifest bytes. Five alternating pairs, destination deleted after each run:

| Binary | run 1 | run 2 | run 3 | run 4 | run 5 | mean |
|---|---:|---:|---:|---:|---:|---:|
| branch offline backup | 14.41 | 14.35 | 14.42 | 14.27 | 14.39 | **14.37 s** |
| round-4 offline backup | 81.60 | 81.61 | 81.72 | 81.69 | 81.80 | **81.68 s** |

vs true `main`, clean five-pair run (load average 1.23 at start, 2.96 at
end; no other harness running):

| Binary | run 1 | run 2 | run 3 | run 4 | run 5 | mean |
|---|---:|---:|---:|---:|---:|---:|
| branch offline backup | 14.53 | 14.30 | 14.38 | 14.26 | 14.48 | **14.39 s** |
| `main` offline backup | 23.26 | 23.13 | 23.17 | 23.26 | 23.12 | **23.19 s** |

Branch/`main` = **0.62x** — the author's 0.64x claim reproduces (their
15.7/14.5 s vs 23.3/23.5 s). Round-4's 3.50x regression is gone: the branch
is 5.7x faster than round 4 (81.68 s). Both satisfy "must not more than
double main" with wide margin.

Two earlier `main`-comparison runs were discarded and are not reported: one
overlapped the compatibility harness, the other was taken during a 14–16
load spike caused by another reviewer's CPU burners (leader note 01:16 UTC).
The table above is the clean rerun with load recorded.

`verify` of the same 5.36 GiB tree, five alternating pairs, clean run
(load 1.79 at start): branch mean **6.96 s**, `main` mean **11.11 s**
(0.63x); all ten verifications rc=0. The parallel hashing in `verify_tree`
is therefore also faster than `main`, not a regression.

Online backup wall time on the same 5.36 GiB tree (branch only — `main` has
no online backup), under quiet, load 1.77 at start (load rose to 7.37 during
the two runs due to another worker on the shared laptop, so treat these as
upper bounds): **1 writer 44.82 s** (119.6 MB/s), **8 writers 64.37 s**
(84.7 MB/s), both rc=0 with the expected manifest. The author's 98–106 s
and round-4's 148 s are not reproduced; this binary is faster.

SQL workload vs `main`, three alternating pairs under quiet (load 1.62 at
start): INSERT 100k single-row autocommit statements — branch
6.477/6.331/6.324 s (mean 6.377) vs `main` 6.187/6.281/6.452 s (mean
6.307): **+1.1%**. COPY 5M two-column rows — branch 1.126/1.106/1.099 s
(mean 1.110) vs `main` 1.141/1.131/1.136 s (mean 1.136): **−2.3% (branch
faster)**. Both within the ±3% acceptance band.

p99 INSERT latency on a live server while an online backup runs (2000
single-row inserts, quiet, load 1.48 at start): branch idle p50/p99
0.066/0.112 ms, during backup 0.066/**0.280** ms (max 1.56 ms); `main`
idle 0.064/0.094 ms, during backup 0.061/0.214 ms. The parallel verify
does raise p99 ~2.5x but keeps it sub-millisecond; no round-4 comparison
was measured, so idle is the baseline. Caveat: this used a small data dir,
so the parallel verify/scan phase was short; it measures the interference
of the backup process, not a 5 GiB verify under load.

### Diff review (static)

* No new `unwrap`/`expect`/`panic!` in product code added by `b94c50f` (the
  only `+...unwrap()` line is in a unit test).
* `src/partition.rs` change is only `#[derive(Debug, Clone)]` on
  `Crc32cStream`; no semantics.
* `src/repl/mod.rs` drops the `server` gate from `pub mod snapshot`;
  `src/repl/net.rs` adds `missing_columns: Vec::new()` to the parsed
  manifest; consistent with all four feature combinations compiling.
* `BACKUP` gains a 6th text column in both `sql/exec.rs` (rows) and
  `sql/pg_compat.rs` (result-column description); the CLI handles 5-column
  responses from older servers by defaulting the marker to empty.
* `docs/OPERATIONS.md` accurately describes the 6-column row, live-generation
  verdicts, effective-set scan, partial-coverage counters and the four
  verified feature sets.
* Symlink capture check uses `symlink_metadata` (no follow) after the walk
  uses `file_type()` (no follow); no TOCTOU window is introduced beyond the
  pre-existing lock discipline, and the refusal is enforced at capture under
  the same locks as the snapshot cut.
* `ALLOW` without `CORRUPT` is now a parse error in `ts_syntax.rs` rather
  than being silently absorbed as a query alias.

### Raft

`cluster_rounds.py 30 1` (reused round-4 harness, branch release binary):
**30/30 PASS, 0 FAIL** — alternating online backup from a follower restored
into a fresh-id 3-node cluster and offline backup of a stopped follower
restored into its same slot; each round checks leader election, convergence
of all three nodes, a post-restore replicated write, and kill -9 + restart of
each node. `ROUNDS-DONE rounds=30 start=1 fails=0`.

### `stalled_stream_statement_timeout_frees_blocking_thread`

The single full-suite run passed this test once. Repeating it as a standalone
test (100x alone and 50x under 8 CPU burners, **on the server**, load 12–25
from other workers' suites) gives:

| binary | alone (100) | under 8 burners (50) |
|---|---|---|
| branch | 29 pass / 71 fail | 38 pass / 12 fail |
| `main` | 46 pass / 54 fail | 26 pass / 24 fail |

All failures are the same assertion, `left: None right: Some("57014")` — the
reader drain does not always observe the statement-timeout error. The
failure also occurs on `main` at a comparable (or higher) rate, so it is a
pre-existing, load-sensitive test flake, **not a branch regression**.

Clean repeat of the same 100-alone + 50-under-8-burners loop on the idle
laptop (load 0.08 at start; test executables copied from the server build):

| binary | alone (100) | under 8 burners (50) |
|---|---|---|
| branch | **100 pass / 0 fail** | **50 pass / 0 fail** |
| `main` | **100 pass / 0 fail** | **50 pass / 0 fail** |

`FLAKE5-DONE total_fail=0`. This confirms the author's classification: the
server failures were caused by the 12–25 load from other workers' suites,
not by this branch.

### Restore / verify / PITR / incremental

Reused base harness `scripts/review_backup/rb.py` with the branch binary.

* `incremental`: **21 PASS, 0 FAIL** (`PHASE-DONE ... results=21 fails=0`).
  A 10-link incremental chain: every link verifies deep (`kind=online` for
  link0, `kind=incremental` for link1–9); dumps taken at links 1/4/7/9 equal
  the live source; a user function defined mid-chain survives to the tip.
  Attacks all fail closed: deleting the parent → `broken incremental chain`,
  swapping in a different backup as parent → refused, a chain cycle → rc=1;
  a relocated/copied chain repoints correctly. One INFO (parent byte-flip
  skipped: no victim file >4096).
* `pitr`: **11 PASS / 3 FAIL / 4 INFO** (`PHASE-DONE ... results=18 fails=3`),
  and the **3 failures are identical on the round-4 binary** (same output,
  `results=18 fails=3`), so they are pre-existing, not caused by this fix.
  `main` cannot run the phase at all (`dur=0, results=1 fails=1`: no SQL
  BACKUP / online base). What passes: base standalone role, all six
  DDL-replay probe points (create/drop function, create/drop index), missing
  segment, duplicate segment, foreign-timeline archive, and all `until`
  boundary refusals (before base, beyond archive, missing archive dir).
  The three pre-existing failures: (a) `boundary-sweep` 223/224 — at seq 176
  the keyed table `k` replays empty instead of `[('1','10'),('2','20')]`;
  (b) `archive-corrupt-segment` and (c) `archive-truncated-last` — flipping a
  byte at the segment midpoint / truncating the last segment at its midpoint
  is *accepted* by restore (`ok=True`, target left). All three reproduce
  byte-for-byte on round 4. The last two may be harness artifacts (a flipped
  or cut byte in preallocated padding, not a live WAL record), but they are
  recorded as observed; none is a branch regression, and none implicates the
  column-file fix.

### Other stressors

* `cluster_special.py` (reused round-4 harness, branch binary): **9 PASS**,
  0 FAIL — special restore topologies (into empty dir, over an existing dir,
  id conflicts, etc.).
* `stress_nasty.py` (author's harness): branch **0 backup failures** in every
  poisoned run, but 2/7 runs hit the apply-poison race of Finding 3; round-4
  0/6. See Finding 3 for the no-backup control (`nasty_nobk5.py`, 3/3 PASS
  on both branch and round 4).

### Acknowledged gap reproduced — all-zero-column offline backup ships

`zeroall5.py` exercises the case the author explicitly flagged as unhandled:
a sealed partition where **every** column file is zeroed and the `.checksums`
sidecar is removed. The offline `admin backup` **silently ships** it:
rc=0, destination created, and both plain `verify` and `verify --deep`
return 0. Result line: `RESULT zeroall offline GAP-SHIPPED`. This is the
known, declared gap (no column has a recorded checksum left to contradict the
all-zero tree), not a new regression; acceptability is an owner decision.
It does not contradict HIGH A, which is about a *subset* of columns being
missing/zero/truncated relative to visible rows on a live tree.

## Limitations / not done
* PITR has 3 pre-existing failures (boundary seq 176 keyed-table replay;
  corrupt/truncated archive segment accepted) reproducing identically on
  round 4 — outside this fix's scope; `main` has no PITR base to compare.
* No 20 GB/100 GB stream, disk-full, kill-during-5GB-backup or cross-host
  restore test.
* `main` has no online backup, so online-vs-`main` A/B is impossible; the
  online phase reports branch (and round-4) wall times only, as in round 4.
* Client tests used psycopg 3.3.10 and JDBC 4.2.7.4 (OpenJDK 25) on the
  laptop; no other drivers were installed.

## Files changed by this review

* `docs/review-backup5.md` (this report)
* `scripts/review_backup5/{README.md,fix.patch,to_main.patch,rb5_util.py,
  corrupt5.py,churn5.py,unmarked5.py,speed5.py,flake5.py,client5.py,
  compat5.py,JdbcBackup5.java,zeroall5.py,nasty_nobk5.py}`

## Cleanup

All review-owned temporary build/data directories were deleted (only my own
paths were touched; other workers' processes and directories were left alone):
laptop `/dev/shm/review-backup5-run`, `/dev/shm/review-backup5-target`, and
`~/bench/wt-review-backup5/bin`; server
`~/bench/wt-review-backup5-srv/target` and `~/bench/wt-review-main5-srv`.
Test executables were deleted after each cargo run. Final state: laptop
`/dev/shm` 1.5 G / 32 G used (5%), server `~/bench` **57 GB free** (above the
20 GB floor). No `esuyo-server`, `select_stream` or harness process of mine
was left running (remaining processes seen were other workers'). Logs (small
text files) were kept under `~/bench/wt-review-backup5*/logs` and
`~/bench/wt-review-backup5/*.log` for audit.
