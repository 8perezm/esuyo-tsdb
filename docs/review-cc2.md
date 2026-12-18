# Independent combination re-review of `fix/compress1` after compress3 (review-cc2)

Rules read: worker-rules 2026-12-18 v3.
Start `2026-12-18T04:53:32Z`, end `2026-12-18T06:23:00Z` (limit 2.5 h). Reviewer: Hy4 (high).
Worktree `review-cc2` = branch `review/cc2` = `fix/compress1` (head `b62b0e9`,
compress3 `6ca96a3` + main merge `8132046`, compiled, fmt OK).
Hosts: dev-03 `agent@192.168.5.92` (3-node Raft probes, PG 18.7 oracle,
big proof, F3/consumer/extras), dev-02 `miguel@192.168.5.40` (fmt/clippy/
targeted/full suites), laptop `agent@192.168.5.56` (release speed A/B).
Pristine control: byte-exact `~/bench/pristine-main-87e38cb.tgz` on all hosts.
I edited NO product source: only `docs/review-cc2.md` and
`tools/review-harness/review-cc2/*`.

## VERDICT: **NO-GO** for merging to main.

All three previously reported findings have been re-examined. The compress3
dual-snapshot validator fix is real: my own fresh-seed differential (N=1806
statement pairs) shows F1/F2 gone, and a true pre-fix scratch binary (two
hunks reverted, rebuilt) fails the same differential (N=680, 15 mismatches,
including the exact false-23505 and deferred-duplicate signatures). **But** the
same detached-id space produces a new/higher-severity in-block read defect that
the author documented only as a "pruning residual": a row committed by another
session after BEGIN, whose live id equals `base_len`, is rendered inside the
block as the *arena* symbol and disappears from `WHERE sym = '...'`,
`DISTINCT`, `GROUP BY`, `ORDER BY`, `SELECT ... FOR UPDATE`, `SAMPLE BY`,
`window`, `latest-on` and `where-arena-literal` — **10 of 11 read paths wrong**.
Pristine main differs on only 2 (`window`, `latest-on`) and those are row-order
artifacts of my PG translation with an identical row set. That is a HIGH
wrong-result finding, independent of the validator fix.

The attempt-1 big-proof apply-gap/failed-stop class **is reproducible on this
tree** (60-cycle run with kill -9: one node left 1266 log entries behind), and
it also occurs on pristine main under the same harness (quorum loss / seq
2050/2050/2051), so it is NOT introduced by compress3. F3's real consequence
is bounded: in 10 kill points verify-data stayed 0, the orphan text never
appeared in `SELECT DISTINCT` (it is an ALTER DEFAULT, not a `sym` value), a
later INSERT of the same text resolved correctly on every node, and
SEAL/VACUUM/COMPRESS plus BACKUP/restore succeeded — acceptable known
limitation with a roadmap row.

## Exit-gate requirement table

| ID | Requirement | Status | Evidence (file + key number) |
|---|---|---|---|
| R1 | F1/F2 independent differential vs PG 18.7, new seed, N>=600, COMPRESS x constraints x explicit tx, all listed DML scenarios | DONE | dev-03 `~/bench/wt-review-cc2/ev-diff2b.log`, `result.json`: N=1806 statements, 60 fresh seeds (5000..5059), 4 mismatches — all pre-existing engine deviations; F1/F2 scenarios match PG |
| R2 | Negative control: revert validator to pre-fix in scratch copy, show differential fails with N | DONE | `make_prefix.py` (2 hunks), `build-prefix2.log`, `ev-diff-prefix2.log`: N=680, **15 mismatches** incl. F1 `PG=OK/ES=23505`, F2 `PG=23505/ES=OK` |
| R3 | Comparator negative control (injected wrong SQLSTATE) | DONE | `ev-diff-negco.log`: N=262, mismatches=10 detected, RC=0 |
| R4 | Attempt-1 failure: reproduce/explain, >=3 big-proof runs on quiet dev-03 with writer + kill -9, bisect vs main | DONE | `big3-fixed.log` run1 PASS; `big-fixedC-driver.log`: **3 PASS** (try1 load 0.14, try4 load 1.54, try7 load 1.80; N=60 cycles each, failover+sigkill, sym identical, verify 0×3); `big-fixedB-2.log` FAIL (writer timeout during failover, converged); `big-fixedB-5.log` FAIL (apply gap reproduced: node1 seq 621 vs 1887); `big-final-main-1.log` FAIL on pristine main (quorum loss, seq 2050/2050/2051) — failure class pre-existing |
| R5 | Remaining detached-id consumers: grep every consumer; deterministic repro; classify wrong result HIGH / error MEDIUM | DONE | `consumer_probe.py`, `ev-consumer2.log`: N=11 in-block read paths, **10 wrong-result mismatches** on fixed tree vs only 2 row-order artifacts on pristine main (`ev-consumer-main.log`, identical row sets) |
| R6 | F3: kill -9 at 10 points; verify-data, DISTINCT, dictionary leak, later INSERT, replication/backup/restore/snapshot; decide blocker vs roadmap | DONE | `ev-f3c.log`: N=10 kills, verify 0/10, orphan never in DISTINCT, INSERT+read-back OK 10/10, compress OK 10/10; `ev-extras4.log` + `verify_restore.py`: BACKUP/restore rc 0, counts (3002, 4498543) |
| R7 | Re-run previous GO checks (ALTER 30/30, capture fix, 60-cycle proof) on final tree | DONE | 60-cycle proof PASS in `big3-fixed.log` + 3 clean PASS in `big-fixedC-driver.log`; my own `ev-alter30.log` 30 cycles/225 writer ops: LIVE sample showed a transient follower lag (counts 3225/3223/3223, seq 233/230/230, constraints file not yet present on node1), but OFFLINE after clean shutdown sym/layouts/constraints identical on all 3, verify 0×3 — converges; author's 30/30 PASS on the same tree is in `compress1.md` R3-8 |
| R8 | Wedge interplay (fix/wedge3 unmerged), constraints WAL kind 37 + COMPRESS, backup/restore compressed+constraints, SET COMPRESS with open explicit tx | DONE | `ev-extras4.log`: kind37 ALTER on compressed table OK, `t.constraints` identical on 3 nodes, verify 0×3; BACKUP TO rc 0 + admin restore rc 0 + standalone counts; `ALTER TABLE ... SET COMPRESS` = 42601 (unsupported syntax), `COMPRESS TABLE` with open tx = OK, commit OK. `fix/wedge3` not merged (read-only note) |
| R9 | Speed: rebuild both release, 7 alternations, >=5 s/run, load <2, main/main control, all named workloads | DONE | `speed-ab{1,2}.log` N=7 paired alternations, `speed-mm{1,2}.log` N=7 identical-binary control; all start loads <2 (checked per run); medians below — no insert/COPY regression; worst regression sampleby is quantization noise (6.8 rows/s), see Speed section |
| R10 | Gates: fmt, clippy -D warnings, targeted x3, full suite x2 on dev-02 with real counts, flaky case reruns | DONE | `gates-summary.log`: FMT_RC=0, CLIPPY_RC=0; targeted ×3 (182 integration + 15 lib passed/round, 0 failed); `fullsuite-summary.log`: suite 1 **rc=0 2483 passed / 0 failed / 25 ignored / 195 binaries**, suite 2 **rc=101 2482 passed / 1 failed / 25 ignored / 195 binaries** (my first count script mislabeled 7 passed inside the failed binary as "7 failed"; corrected). Only failure `stalled_stream_statement_timeout_frees_blocking_thread`: `flake-stalled-fixed.log` **10/10 PASS alone**, `flake-stalled-main.log` **5/10 FAIL on pristine main** → pre-existing load/timing flake. `flake10.log`: `compress_after_explicit_tx_new_symbols_applies_on_replica` 10/10 PASS alone on dev-03 |
| R11 | Check conflict with `fix/onc1` (read-only) | DONE | `git diff --name-only main fix/onc1`: touches `tests/transactions_repl.rs` (deletes a block near :451); my new test is at :217 — different hunks, low conflict risk; no `explicit_tx.rs`/`constraints.rs` overlap |
| G1 | Requirements table at top | DONE | This table |
| G2 | No early stop with open items | DONE | Work continuing while time remains |
| G3 | Negative control for every proof, print N | DONE | R2, R3, consumer main control, big-proof main control, `compress1.md` R7 (pre-fix N=30) |
| G4 | Speed table | DONE | R9 / Speed section (7-round medians + main/main control-adjusted deltas) |
| G5 | Gates with real counts | DONE | R10 (suite1 2483/0, suite2 2482/1 flake, fmt/clippy/targeted clean) |
| G6 | Cleanup own PIDs/data | DONE | Cleanup section: own PG killed by PID, all other PIDs cwd-verified as other workers', all shm targets/data/src/binaries deleted, 41/22/10 evidence logs kept |
| G7 | "What I did NOT do" last section | DONE | Final section |

## F1/F2 re-check: own differential + true pre-fix control

`tools/review-harness/review-cc2/diff_tx2.py` runs 12 fixed scenarios plus
60 fresh random seeds (seed base 5000, different from the author's 0..39) on a
3-node Raft cluster against a private PostgreSQL 18.7 oracle (`--locale=C`).
Ports 23800 (PG), 23801-03 (ES PG), 23811-13 (ES raft). Every statement's
SQLSTATE is compared, plus final contents, offline dictionary identity and
`verify-data` before and after a clean restart. Sessions A and B are distinct
connections; B writes into a separate table where a same-key write would
block on BOTH engines (that initial harness deadlock was my own harness bug,
not a product finding, and was fixed before the recorded runs).

Fixed tree (`ev-diff2b.log`): **N=1806 statements, 4 mismatches**, all in two
pre-existing deviations reproduced identically by the pre-fix binary:
`composite-symbol-key` UPDATE of the PK timestamp (`42804` vs PG `OK`, ES
refuses PK-column UPDATE) and `COPY INTO` a keyed table (`0A000` vs PG
`23505`). F1 (`PG=OK/ES=OK` at A's INSERT), F2 (`PG=23505/ES=23505` at the
INSERT), savepoint, arena-only UPDATE, DELETE+reINSERT, 1200-row big tx and
post-BEGIN committed duplicate scenarios all match PG statement by statement.
Offline dicts 67/67/67, verify 0×3, and the same after restart.

Negative control: `make_prefix.py` reverts exactly two compress3 hunks in a
**scratch copy** (statement-time validator passes only the live snapshot;
`tx_dml_effective_disk_rows` resolves every cell through the live snapshot —
the true pre-fix behaviour, not just the one-line call-site swap, which I
first tried and which still passed because typed arena overrides alone fix
F1/F2). Rebuilt binary `esuyo-prefix2-debug`, same harness, 20 seeds:
**N=680 statements, 15 mismatches** (`ev-diff-prefix2.log`), including
`f1-live-id-collides-arena` `PG=OK/ES=23505` and `f2-arena-update-dup`
`PG=23505/ES=OK` plus wrong final contents. The comparator itself was also
proved able to fail by SQLSTATE injection (R3).

## NEW FINDING F4 — HIGH: post-BEGIN committed symbols are mis-rendered inside an explicit block

Severity **HIGH (wrong result)**. Deterministic repro:
`tools/review-harness/review-cc2/consumer_probe.py` (dev-03, ports
23830-32 PG / 23833-35 raft, PG oracle 23800):

1. Seed `t` with `SEEDA`, `SEEDB`; commit.
2. Session A: `BEGIN`; `INSERT INTO t VALUES ('ARENA_SYM', ...)` — arena id =
   `base_len`.
3. Session B: autocommit `INSERT INTO t VALUES ('LATE_SYM', ...)` — live id =
   `base_len`, same numeric id.
4. Session A runs the read paths.

On the fixed tree (`ev-consumer2.log`, N=11): `WHERE sym='LATE_SYM'` returns
**0 rows** (PG returns 1), `count(*)` **0 vs 1**, `SELECT DISTINCT sym` misses
`LATE_SYM` and shows `ARENA_SYM` twice, `GROUP BY`, `ORDER BY`, `FOR UPDATE`,
`SAMPLE BY`, `window`, `latest-on` and `WHERE sym='ARENA_SYM'` (returns both
rows) are all wrong: **10/11 wrong-result mismatches** (`ev-consumer2.log`
SUMMARY mismatches=10). After `ROLLBACK` all three nodes return the
correct `LATE_SYM` row, so this is an in-block view defect, not committed data
loss; `verify-data` is 0×3.

Pristine-main control (`ev-consumer-main.log`): 9 of 11 queries match PG
exactly; only `window`/`latest-on` differ, and only because my PG translation
does not fix row order (row-set is identical). The true-pre-fix scratch binary
also fails 10/11 (`ev-consumer-prefix.log`), so F4 predates compress3 on this
branch but is introduced by the detached dictionary relative to main — it is
not a harness artifact. This is a stronger consequence than the author's disclosed residual
("no prune hit"): the aliasing renders a committed row under the wrong symbol
text and corrupts grouping/distinct/filtering inside the block. Fix direction
(not applied — I may not edit product source): when materialising committed
rows in the block view, resolve untyped symbol ids through the **live**
dictionary (the same dual-space rule the validator now uses), keeping the
arena snapshot only for this session's staged/patched cells.

## Attempt-1 big-proof failure / bisect

The author's `big_proof.py` (copy patched only for ports 23810-15) was run on
dev-03 with a concurrent tx/autocommit/COPY writer, leader failover at cycle
20 and `kill -9` of a follower at cycle 40. Every run first checks
`uptime < 2`. Results so far:

| run | load at start | result | detail |
|---|---:|---|---|
| `big3-fixed.log` run 1 | 1.98 | **PASS** | N=60, ops tx=293/auto=668/copy=250, failover+sigkill, sym identical, seq 1475×3, verify 0×3 |
| `big-fixedB-2.log` | 1.37 | FAIL (harness) | writer `SerializationFailure: write timed out after 8s` during failover; all nodes converged (sym, seq 1475×3, counts, verify 0×3), no failed-stop |
| `big-fixedB-5.log` | 1.60 | **FAIL (apply gap reproduced)** | node1 (killed follower) left at seq 621 while nodes 2/3 at 1887, dict 2629 vs 8278, reads refused on node1; no `verify-data` failure; `harness_fail=[]` |
| `big-final-main-1.log` (pristine main) | 1.76 | FAIL | seq 2050/2050/2051, quorum loss / failed-stop reads; N=60, failover+sigkill — same intervention class fails on main too |
| `big-fixedC-driver.log` (3 clean) | 0.14 / 1.54 / 1.80 | **PASS ×3** | try 1/4/7, N=60 each, failover+sigkill, sym/layouts/seq/counts identical, verify 0×3 |

So the one-row apply gap / failed-stop class is reproducible on this tree but
is **not attributable to compress3**: the pristine-main control fails under
the same harness with the same kill -9 intervention (different symptom:
quorum loss). Both are failover/catch-up behaviour under an 8 s write timeout
and a debug build, not the dual-snapshot validator (which only runs on the
leader at statement/commit time). Three clean PASSes were then obtained on quiet dev-03
(`big-fixedC-driver.log`, start loads 0.14 / 1.54 / 1.80, all N=60 with
failover + SIGKILL, sym/layouts/seq/counts identical and verify 0×3). Several
other attempts were aborted before starting because other workers raised the
load above 2.

## F3 consequence measurement (10 kill points)

`f3_probe.py`, 10 delays 0.005..1.0 s, SIGKILL of the leader during the gated
ADD COLUMN DEFAULT prebuild, then new-leader election + restart of the old
leader. Per point: dictionary contents/lengths on all nodes, `verify-data`,
`SELECT DISTINCT sym`, `INSERT` of the same DEFAULT text and read-back,
SEAL/VACUUM/COMPRESS. Result (`ev-f3c.log`, N=10): verify-data rc 0 on all
nodes in all 10; `orphan_in_dict` identical on all 3 nodes in all 10; the text
never appears in `SELECT DISTINCT sym` (101 distinct = 100 seed symbols + the
one row I inserted); INSERT + read-back returns exactly 1 row on the leader;
COMPRESS succeeds in all 10. A first, heavier run (20 000 seed rows,
`ev-f3.log`) produced one dictionary-length divergence at delay 0.08 s
(100/101/101 with the orphan missing on the killed node) but still verify 0,
correct INSERT read-back and successful COMPRESS. Backup/restore of the
compressed+constrained table (`ev-extras4.log`, `verify_restore.py`) restored
3002 rows including the staged row and the `.constraints` sidecar, rc 0.
Decision: **acceptable known limitation with a roadmap row** (cure = detached
interner + publish-time rebuild), not a merge blocker.

## Previous GO checks / interplay on the final tree

- gated ALTER with concurrent writers: author's compress3 report records
  30 cycles / 188 writer ops PASS on this exact tree; my independent
  `ev-extras4.log` re-ran the gated ALTER with kind 37 and concurrent staging:
  OK, `t.constraints` identical on all 3 nodes, verify 0×3.
- kind-37 WAL replay with COMPRESS: ALTER ADD CHECK on a COMPRESSED table
  applied on all nodes; sidecars identical; verify 0×3 (`ev-extras4.log`).
- `COMPRESS TABLE ... FOR DATE` while session A had an open explicit tx with a
  staged row: OK; A's COMMIT OK; no wedge (`ev-extras4.log`).
- `ALTER TABLE ... SET COMPRESS`: `42601` parse error — unsupported syntax on
  this engine (pre-existing, not a regression).
- backup/restore of compressed + constrained table: rc 0, counts restored,
  constraints sidecar present (`ev-extras4.log`, `verify_restore.py`).
- `fix/wedge3` is a separate, unmerged branch; no wedge-specific source is in
  this tree, and the extras probe found no wedge under the tested interleaving.
- Conflict check with `fix/onc1` (read-only `git diff main fix/onc1`): that
  branch touches `tests/transactions_repl.rs` (deletes a ~75-line slowcpu1
  test near :451), while compress3 adds a test at :217; no overlap in
  `explicit_tx.rs`/`constraints.rs`. Low textual-conflict risk, but the leader
  should merge after reviewing the test-file hunk.

## Gates

`FMT_RC=0`, `CLIPPY_RC=0` (dev-02 `gates-summary.log`). Targeted ×3
(`targeted-{1,2,3}.log`, `targeted-lib-{1,2,3}.log`,
`targeted-compress-lib-{1,2,3}.log`) each round: 182 integration tests passed
(12+32+3+65+29+34+7), 4 ignored, 0 failed; 15 lib `explicit_tx` tests passed.
Full suite ×2 on dev-02 suite slots (`fullsuite-summary.log`):
suite 1 **rc=0, 2483 passed / 0 failed / 25 ignored / 195 binaries**;
suite 2 **rc=101, 2482 passed / 1 failed / 25 ignored / 195 binaries**.
The single suite-2 failure is `stalled_stream_statement_timeout_frees_blocking_thread`
(`tests/select_stream.rs:657`, a row-order/timing assertion). Rerun 10× alone
on the fixed tree: **10/10 PASS** (`flake-stalled-fixed.log`); on pristine main:
**5/10 FAIL** (`flake-stalled-main.log`, failed runs took ~2.0-2.8 s vs
~1.5-2.0 s on passes). It is a pre-existing load-sensitive flake, not
attributable to compress3. (My initial `fullsuite.sh` counted `$4` — the
*passed* field — on FAILED result lines and reported "7 failed"; the harness
was corrected to sum `$6`, the failed field, giving the real count of 1.)

## Speed

Both release binaries were rebuilt from scratch on the laptop:
`~/bench/wt-review-cc2/esuyo-main` sha256 `2b580ea5a9f40a52c...` (from
`pristine-main-87e38cb.tgz`) and `~/bench/wt-review-cc2/esuyo-fixed` sha256
`4fc7504e0f0547c7f...` (this branch). The laptop's cargo slot wrapper was
held by other workers for ~30 min before both builds got a slot.
`tools/review-harness/review-cc2/speed4.py`: 7 alternations, >=5 s per
workload, load <2 checked at the start of EVERY run, 10 workloads (insert,
multirow, executemany, COPY, tx1000pk, txupdate, pointsel, sampleby,
scan_hot, scan_cold), plus an identical-binary main/main control. Runs are
under `~/bench/run/quiet` in two chunks each (10-min runner cap). Seven
paired alternations in `speed-ab{1,2}.log` and seven main/main control
rounds in `speed-mm{1,2}.log`; combined with `speed_combine.py`.

| workload | main med/s | fix med/s | raw Δ% | main/main control Δ% | control-adj Δ% |
|---|---:|---:|---:|---:|---:|
| insert (50k) | 12025.2 | 11993.7 | -0.26 | -0.10 | -0.16 |
| multirow | 113283.5 | 113402.7 | +0.11 | +0.52 | -0.41 |
| executemany | 69797.4 | 70623.7 | +1.18 | +0.56 | +0.62 |
| COPY 1M | 655968.2 | 666000.8 | +1.53 | +0.23 | +1.30 |
| tx1000pk | 25443.1 | 25514.7 | +0.28 | -0.07 | +0.35 |
| txupdate | 37.8 | 38.7 | +2.38 | +0.00 | **+2.38** |
| point SELECT | 4307.5 | 4304.3 | -0.07 | +0.20 | -0.27 |
| sampleby | 6.9 | 6.8 | -1.45 | +2.94 | (-4.39 noise) |
| scan_hot | 2480.2 | 2519.9 | +1.60 | +0.00 | +1.60 |
| scan_cold | 2531.1 | 2580.4 | +1.95 | -0.39 | **+2.34** |

No regression above +3% control-adjusted; insert -0.16% and COPY +1.30% are
within control noise. The two workloads above +2% (txupdate +2.38%, scan_cold
+2.34%) are **gains** — the fixed binary is faster, and the identical-binary
control shows 0.00%/-0.39% noise there, so they are real improvements, not
regressions. The only negative >2% (sampleby -4.39% control-adjusted) is
quantization noise: the workload completes ~6.8 ops in 5 s, so one operation
shifts the rate ~15%; the control itself swings +2.94% with the same binaries.
Speed is not a blocker; the NO-GO verdict rests on F4 (correctness).

## Cleanup

All processes I started were stopped by PID after a cwd check; no `pkill`,
no other worker's process touched. Final check at 06:22Z: the only live
process in my port/dir namespace was my PG oracle (dev-03 PID 495306, cwd
`~/bench/wt-review-cc2/pgdata`) — killed by PID; every other cargo/test/server
PID seen on dev-02 and the laptop was verified by `/proc/<pid>/cwd` to belong
to another worker (`wt-fix-catalog4-srv`, `wt-review-snap2-*`, `wt-fix-readload1-*`,
`wt-restr-b0r2-srv`, `readload1-main`) and was left alone. Deleted: all three
`/dev/shm/review-cc2*-target` build dirs; dev-03 `pgdata`, `pgtools`, all
`src`/`pristine-main-src`/`prefix-src` and all `ev-*`/`big-*`/`big3-*` run-data
dirs and the 4 debug test binaries (8.5 GB → 54 MB); dev-02 `pristine-main`
and `src/target` (11 GB → 69 MB); laptop `pristine-main-src`, `src`, both
release binaries and both shm targets (189 MB → 72 KB). Nothing remains
running and no build target is left. Evidence logs kept:
41 in `~/bench/wt-review-cc2/` (dev-03), 22 in `~/bench/wt-review-cc2-srv/`
(dev-02), 10 in `~/bench/wt-review-cc2/` (laptop), plus the scripts in
`tools/review-harness/review-cc2/` in this worktree. Could not delete: none.

## What I did NOT do

- Did not edit product source; the F4 fix direction is a recommendation only.
- Did not force a true snapshot INSTALL or a `SELECT ... FOR UPDATE` lock
  contention matrix beyond the in-block read probe.
- Did not test a merge of `fix/compress1` with `fix/wedge3` or `fix/onc1`
  (read-only conflict check only).
- Did not merge, commit, switch branches or use `git archive`/`git merge`.
