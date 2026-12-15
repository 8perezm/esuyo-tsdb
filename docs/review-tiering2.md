# Independent re-review: storage tiering fix round (`fix/tiering`, d0448bf)

Scope: re-run the first reviewer's harness (`scripts/review_tiering/`) against
the fix branch, re-test every H/M/L item with harder repros, and attack the
new code (crash safety, TierWriteGuard fence, replication/paths, performance).
Product source/tests were **not** modified. All server runs were on
`agent@192.168.5.56` under `~/bench`, ports 19400-19449, debug
`fault-inject` server for deterministic crash injection and release server for
stress/latency. Harness: `scripts/review_tiering2/` (`old_tiering_review.py`
= first reviewer's harness with only PORT_BASE changed, `review2.py`,
`diag*.py`).

## HIGH

### N1 (new). `ALTER TABLE ADD COLUMN` on a table with a moved partition leaves stale `.schema` in the moved tier; every query on the table then fails

**Repro:** `scripts/review_tiering2/diag` sequence (also hit by the old
harness `--case concurrency` after the DDL block):

```
CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG);
INSERT dates 2026-12-11 and 2026-12-12;
MOVE PARTITION '2026-12-12' TO TIER warm;
ALTER TABLE trades ADD COLUMN extra LONG DEFAULT 3;   -- reports ok
SELECT COUNT(*) FROM trades;
-- schema mismatch: table "trades" schema on disk at
--   .../warm/2026.12.12/trades does not match this handle's schema
```

Observed on disk: hot `2026.12.11/trades/.schema` was rewritten with
`extra:long#5:default=l3`, but `warm/2026.12.12/trades/.schema` still has
`#version 1` (old 4 columns). Immediately after ALTER every query on the
table fails; **restarting the server then refuses to open at all**:

```
warning: skipping damaged partition 2026.12.12 ... schema mismatch ...
[repl] discarding Append to "trades" at 2026.12.11 start_row=0:
  4 columns vs schema v2 with 5 columns (ALTER superseded it; 100 rows already on disk)
esuyo-server: cannot open data dir ...: schema mismatch: table "trades"
  schema on disk at .../warm/2026.12.12/trades does not match this handle's schema
```

The node is unavailable and rows in the WAL replay are discarded; manual
on-disk repair is required. ALTER must rewrite schemas/column defaults for
partitions in every tier, or refuse while tiered partitions exist.

### N2 (new). Explicit SQL transactions are not covered by `TierWriteGuard`: concurrent MOVE fails with ENOENT and can poison the WAL apply state

**Repro:** `scripts/review_tiering2/diag4.py` (`16` explicit-transaction
workers doing `BEGIN; INSERT; SAVEPOINT sp; UPDATE; ROLLBACK TO sp; COMMIT`
while another connection loops `MOVE PARTITION '2026-12-11' TO TIER warm/hot`):

```
tx16 tx ok 6 errs 26 ['M:io error: No such file or directory (os error 2)', ...]
tx16 ins ok 4010 errs 0 []
```

The same workload with 16 plain autocommit INSERT workers had zero errors;
only the explicit-transaction path breaks. In the 64-worker run
(`diag2.py tx16`) the node became permanently poisoned until restart:

```
read-only replica: writes rejected: apply state poisoned (apply failed
(corrupt column file: TxCommit tx ... segment .../warm/2026.12.11/trades/
.seg-...--ts missing: No such file or directory (os error 2)); kind 12 is
not rollback-able); restart required
outcome unknown: apply failed ... WAL record seq 45 retained unshipped;
node poisoned until restart
```

Cause (code-reasoned): `Table::append`/`append_borrowed` take
`registry.begin_write(date)`, but transaction chunk/commit/apply paths do
not take the same writer/move fence (M10 only fixed fsync/abort path
selection, not serialization with MOVE). `tx_partition_root`
(`src/sql/tx.rs`) resolves `tiering::date_root_on_disk(root, date)` from the
persisted `.tier-locations` file on each call, while the MOVE copy snapshot
copies the old tier and then switches the location. A tx can create/write
`.seg-*` files into `hot` after the copy passed them and before the switch;
commit/apply then resolves `warm` and fails with `segment ... missing`, or
`remove_dir_all_if_exists` races the copy with an ENOENT. Needs the writer
fence around transaction staging/commit/apply (or move must wait for active
transactions and reject/drain them).

## MEDIUM

### R1 (new). MOVE holds the writer fence for the entire copy: INSERTs on the moving partition are blocked for the whole move (starvation)

**Repro:** `review2.py --case starve` (`--tier-move-rate-bytes-per-sec 100000`,
40k rows, ~1.12 MB partition; 8 writers + mover diagnostic):

```
starvation: part=1120187B move=[('ok', 1.417s)]
insert_same_date=1.22s err=None insert_other_date=0.003s
```

`begin_move` sets `moving` before `copy_tree_rate_limited` and only releases
it after source deletion/journal removal; every INSERT/UPDATE on that date
waits in `begin_write` until the whole copy finishes. On a 5 GB partition
(seconds to minutes depending on storage/rate) inserts to that partition are
blocked for the full copy, violating the "INSERTs must keep flowing"
requirement. It also creates starvation under rapid MOVE ping-pong: an
insert waiter has to win the race against the next mover re-taking `moving`
(`begin_move` does not queue behind waiters). Suggest fencing only the
location switch + flush/copy snapshot (or queue waiters fairly / allow append
to a new tier after switch while copying from an immutable snapshot).

### R2 (new, LOW/MED). Rate limiter is ineffective below its 200 ms-per-chunk floor

`copy_tree_rate_limited` sleeps `min(needed, 200ms)` after every 256 KiB
buffer; `--tier-move-rate-bytes-per-sec 100000` moved 1.12 MB in 1.42 s
(~0.8 MB/s), and a tiny rate still moves at least ~1 s per partition (five
files × 200 ms). The configured cap is not honoured when the required sleep
exceeds 200 ms; it only works for rates above ~1.25 MB/s. Use a deadline
loop / smaller chunks if the rate cap is a contract.

### R3 (new, LOW). `MOVE` on read-only destination reports raw `io error: Permission denied (os error 13)` instead of a tier-unavailable/storage-permission error

Observed in `review2.py --case path` (chmod 0555 warm root): move fails
cleanly with no leftovers and data intact, but the error text is a bare
`io error: Permission denied (os error 13)`; acceptable fail-closed, wording
only.

### T1 (new, MEDIUM gate failure / flaky test). `tests/tiering.rs::h1_move_waits_for_in_flight_append` fails in the full parallel suite due to a process-global pause hook

`cargo test --all-features --no-fail-fast` failed only this test:

```
thread 'h1_move_waits_for_in_flight_append' panicked at tests/tiering.rs:1097:5:
MOVE must wait for the in-flight append's TierWriteGuard
test result: FAILED. 22 passed; 1 failed
```

Re-running that test alone passes 3/3 in 0.18 s. Cause: the test/fault hook
`APPEND_PAUSE_ARMED/REACHED/RELEASE` in `src/table.rs` is process-global and
table-name scoped (`"trades"`); `cargo test` runs all 23 tiering tests in
parallel and every tiering test creates a table named `trades`. Another
test's append can consume `APPEND_PAUSE_ARMED`/set `REACHED`, so the H1 test's
own inserter is not paused and its MOVE finishes inside the 150 ms window.
Fix the hook to be engine/thread-scoped or serialize the tests; the product
H1 fence itself still passed the old concurrency harness (`lost=0`).

## First reviewer harness re-run (all cases)

`old_tiering_review.py --case all` against the branch debug build (only
`PORT_BASE` changed to 19400):

- PASS: `crash` (all 7 old phases), `enospc` (`journal_left=False
  staging_files=0`), `missing`, `stale`, `policy`, `reads` (18 queries, 0
  diffs), `stale_pin`, `replication` (digests equal), `pingpong` (0 errors).
- `concurrency`: the H1 concurrent-insert section passed (`acked=1713
  final=4763 lost=0 ins_err=0`, no torn columns); the later DDL block then
  failed with **N1** (`schema mismatch ... warm/2026.12.12/trades`) after
  `ALTER TABLE trades ADD COLUMN extra` on the moved partition.
- `path`: failed only because the old harness expects `--tier
  warm=relwarm` to be accepted (old M1 bug); the fix now refuses it with
  `tier root relwarm must be an absolute path` (expected fix, verified in the
  new `path` case).

## Re-test of first review H/M/L items

| Item | Result | Evidence |
|---|---|---|
| H1 INSERT during MOVE corrupts columns | **Fixed** | old `--case concurrency`: concurrent inserts acked 1713, final 4763, lost=0, no torn columns; new fence stress/invariants no lost rows |
| H2 replication DELETE/UPDATE hot-root | **Fixed** | old `--case replication`: leader/follower digests equal (428 rows), follower query ok; `review2 --case repl`: leader warm/follower hot and follower cold both exact match, COPY replicated |
| H3 pgwire SET TIER POLICY / SHOW TIERS | **Fixed** | old `--case policy` passed over pgwire (`SHOW TIERS` works; policy moved dates; unknown tier rejected) |
| H4 missing tier root recreated / free_bytes open | **Fixed** | old `--case missing` passed: boot refused, runtime query clear `tier unavailable`, move missing dest refused without recreating (`recreated=False`) |
| M1 relative tier roots | **Fixed** | old `--case path` now fails at startup: `tier root relwarm must be an absolute path` (rc=1) |
| M2 symlink escape | **Fixed** | old/new path case: symlink root + symlinked ancestor into hot refused, nothing created in hot |
| M3 permissions | **Fixed** | files 0o600 before/after (`perms_equal=True`) |
| M4 ping-pong ENOENT | **Fixed** | old `--case pingpong`: 0 read errors, 0 move errors, digest ok, no stray |
| M5 failed copy leaves journal/staging | **Fixed** | old `--case enospc` + new RLIMIT test: `journal_left=False staging_files=0`, retry same server clean, move after restart works |
| M6 move journal identity/overwrite | **Code-reviewed fixed** (unique `.tier-move-<date>-<pid>-<ms>-<seq>.journal`; per-date settle under fence); stale-pin deferred delete not re-triggered (old case move1 completed in 0.03 s with no pin held) |
| M7 switch_location failure restore | **Code-reviewed fixed** (`previous` restored on persist error); fault hook not triggered dynamically |
| M8 path/pin atomicity | **Code-reviewed fixed** (`resolve_and_pin` holds locations lock across path + pin); reader stress saw no bad reads |
| M9 snapshot/backup tier state | **Code-reviewed fixed** (`begin_snapshot` fence + `.tier-staging` excluded); backup/restore and tiered snapshot bootstrap **not executed** |
| M10 tier-unaware COPY fsync / tx abort | **Partially**: copy fsync path fixed by code; transaction writes still miss the move fence (see N2) |
| M11 bg_seal handle lookup | **Not executed** |
| M12 `1970.01.01` sentinel | **Fixed** | old policy: `1970.01.01: None` (excluded); explicit MOVE rejects sentinel |
| M13 unknown tier empty move | **Fixed** | `unknown tier "nosuch" (configured: cold, hot, warm)` |
| M14 policy timezone / rate yield / cleanup | **Partially**: copy now yields to active inserts; rate cap bug R2; cleanup is journal-verified; UTC policy date unchanged |
| L1 symlink inside partition | Still refused cleanly (old path case) |
| L2 deleted source errors | Improved: `partition directory ... is missing (... tier root missing/unmounted or data removed externally)`; move gives clear no-directory error; restart after graceful stop still recreates from cache (not crash safety) |

## Crash safety (deterministic + random)

Deterministic crash injection (`review2.py --case crash`, instrumented debug
build patched in scratch copy with env `ESUYO_TEST_KILL_AT` at every
`tier_fault_checkpoint`): **all 8 checkpoints passed**:

- `after_begin` -> hot; `mid_copy` -> hot; `after_copy` -> hot;
  `after_dst_rename` -> hot; `after_commit` -> warm; `persist_locations` ->
  warm; `after_switch` -> warm; `after_src_delete` -> warm.
- For each: killed with rc=-9, exactly one `.tier-move-*.journal` existed at
  crash; after restart full-table digests of two tables unchanged, tier as
  expected, journal removed, no `.tier-staging`/stray, exactly one copy of
  the date across hot+warm, append after recovery succeeds, move-back works,
  and a second reopen preserves placement/rows.
- RLIMIT_FSIZE (EFBIG, no root needed) mid-copy at two consecutive attempts:
  move fails cleanly, location stays hot, data digest unchanged, journal/
  staging/dst cleaned synchronously (M5), then a normal restart moves OK.

Random kill -9 (`review2.py --case random`, release server, 300 iterations
with a concurrent loader INSERT stream on the moving date plus deterministic
INSERT/UPDATE/DELETE ops before each move; kill at a uniformly random
0-350 ms after launching `MOVE`): **300/300 PASS**:
`random kills: 300 OK (extras from crashed-before-ack commits: 257)`.
Each iteration restarted the server and verified the deterministic model
digest exactly (no lost/duplicated/corrupted rows), every acknowledged loader
INSERT present exactly once (unacknowledged rows whose commit preceded the
kill were allowed and counted as extras, never duplicated), exactly one copy
of the date, expected tier, journal removed, no `.tier-staging`, and queries
worked. (A tester note: the moving date has a 120 KB/s rate cap so kills land
in all phases, including before/after copy and around the switch.)

## Fence / concurrency / replication / paths

- `review2.py --case repl` (leader & follower with different tier layouts;
  leader warm/follower hot then follower cold; DELETE/UPDATE/INSERT/COPY):
  digests equal in both layouts, COPY replicated.
- Snapshot bootstrap while tiered (`diag6.py`): leader partition moved to
  warm, fresh `--role replica --follow` follower bootstrapped from snapshot;
  follower got 500/500 rows, digests equal, tier collapsed to hot, no stray
  state, follower log clean. (Restore onto a node without the tier root is
  covered by the missing-root boot-refusal test: `.tier-locations` pointing
  at an unconfigured/missing tier root refuses open with a clear error.)
- Backup/restore of tiered data, Raft failover mid-move, and M11 bg-seal lookup
  were not executed.
- `review2.py --case path`: relative rejected rc=1; symlink root rc=1;
  symlink ancestor into hot rc=1 and not created; overlaps refused;
  permissions preserved; read-only destination fails closed with no
  leftovers; 50 rows still readable.
- `review2.py --case starve`: starvation R1, other-date latency 3 ms.
- 8-client release diagnostic (`diag_fence.py`, 8 persistent writers +
  rapid MOVE hot/warm for 10 s): 0 errors, 2670 inserts, 475 moves, count
  consistent. 64-client stress with 5-15 s statement timeouts on the shared
  4-core host (while cargo test compiled/ran) produced statement timeouts for
  both plain INSERT and SELECT workers (`diag5.py`); this was not reproduced
  with 8 workers and is reported as an inconclusive load/timeout observation,
  not a proven product deadlock. Explicit-transaction concurrency is the
  reproducible defect (N2).

## Gates

- `cargo fmt --check`: **PASS** (exit 0).
- `cargo clippy --all-features --all-targets -- -D warnings`: **PASS**
  (exit 0, `Finished dev profile`).
- `cargo test --all-features --no-fail-fast`: **FAIL, exit 101** —
  `PASSED=2157 FAILED=1 IGNORED=25` across 187 test-result lines (183
  integration binaries + unit tests). The single failure is
  `tests/tiering.rs::h1_move_waits_for_in_flight_append`, which passes 3/3
  when run alone and is caused by the global pause hook race described in
  **T1** (test isolation, not the H1 product fence).

## Limitations / not completed

- Time-boxed (90 min shared-slot budget); did not run the full 10-minute
  64-writer soak (ran 8-worker 10 s clean + shared-host 64-worker short
  stress), 5 GB move latency measurement (scaled via ~1.1 MB move: fence is
  held across the entire copy), 5M-row aggregate, or old-vs-branch release
  performance comparison (`~/bench/review-int14/esuyo-server` does not exist
  on agent@192.168.5.56; release build of branch succeeded and was used for
  stress, no old-binary timing was possible; no perf claim made).
- Backup/restore onto a node without the tier root, snapshot bootstrap while
  tiered, and Raft failover mid-move were not executed (code paths M9/M11
  inspected only).
- Deterministic crash tests with concurrent INSERT/UPDATE load at each
  checkpoint were covered by random kills + loader, not by combining
  `ESUYO_TEST_KILL_AT` with concurrent load.
- `M7` persist_locations fault, `M11` bg seal, and deferred-pin deletion
  (old `stale_pin` completed without holding a pin) were not dynamically
  reproduced.
