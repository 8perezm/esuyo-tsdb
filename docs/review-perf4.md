# Independent review — performance round 4 (fix/perf4 merged with main)

Reviewer worktree `review-perf4` (branched from the merge of fix/perf4 with
main). Product source was **not** modified. Harness: `scripts/review_perf4/`
(`race_harness.py`, `mem_harness.py`, `mem_debug.py`, `setlimit_probe.py`,
`onconflict_diff.py`, `oc_minrepro.py`, `oc_cycle.py`, `window_diff.py`,
`window_seq_probe.py`, `kill9_cancel_probe.py`, `perf_ab.py`,
`run_mixed_bg.sh`, `run_gates.sh`).

Binaries: this branch's release build (built on the server and on the laptop,
identical source). Old baselines for timing: `~/bench/review-int14/esuyo-server`
(pre-perf3) and `~/bench/wt-perf-round3/target/release/esuyo-server` (perf3)
on the laptop. Oracle: PostgreSQL 18.7 (`~/bench/tools/pgserver` on
192.168.5.40, port 19964 from the harness).

## Headline verdicts on the author's claims

* **HIGH-1 (perf3 COPY race) is fixed for COPY-vs-COPY**: in every completed
  COPY-vs-COPY round below exactly one winner committed, zero duplicate keys
  were ever observed by the model oracle, in standalone, manual
  (replicas=1) and 3-node Raft modes. The prepare/verify split works.
* **But the new commit serialisation deadlocks** under concurrent
  COPY + multi-row INSERT (and, at 24 sessions, concurrent
  INSERT ... ON CONFLICT): HIGH-1 below. The server wedges with all
  writer threads in futex waits and never recovers without kill -9.
* **MED-1 memory charging mostly holds end-to-end** (COPY, index build,
  dense SAMPLE BY all fail 53200 under 32MB and succeed after raising the
  limit to a positive value), with one inconsistency: `SET '0'` (disable)
  is not honoured on the SELECT-side charging paths.
* **MED-2 secondary arbiters work** for the targeted cases (author tests
  plus MATCH cases in the differential), but the differential found a
  **pre-existing stale-index-tail false-23505 bug** (HIGH-2) and a
  **DO UPDATE intra-statement duplicate precheck divergence** (MED-2a).
* Window tiebreak: sequential-path probe passes 12/12; one clustered
  row_number shape still disagrees plain-vs-expression (LOW-3).

## Findings

### HIGH-1 — Deadlock: concurrent COPY vs multi-row INSERT wedges the server (manual/local-WAL path; Raft mostly spared)

Minimal repro (`scripts/review_perf4/race_harness.py`, kind 2):
fresh table with `CREATE UNIQUE INDEX uq_t_a ON t(a)`; 8 barrier-started
sessions, 4 COPYing the same 20,000 keys, 4 INSERTing the same keys in
5,000-row VALUES batches. In hung runs the 3–4 INSERT workers that finished
got 23505, and the remaining COPY workers plus one INSERT worker never
returned (verified >180s in the first repro, server threads all in futex
waits, zero CPU progress).

Rates (JOIN_DEADLINE 45–60s per round, server restarted after each hang):

| Mode / kind | Rounds | Hangs | Completed clean |
|---|---|---|---|
| standalone (local WAL) COPY-vs-COPY (k0) | 20 | 0 | 20/20 exactly-one-winner |
| standalone keyed INSERT race (k1) | 16 | 0 | 16/16 |
| standalone COPY-vs-INSERT batches (k2) | 20 | 6 recorded (+restart budget) | 9 passed |
| standalone ON CONFLICT race (k3) | 12 | 2 (both 24-session rounds) | 10/12 |
| standalone UPDATE-key vs COPY (k4) | 16 | 0 | 16/16 |
| standalone COPY + SEAL/DDL threads (k5) | 16 | 0 | 16/16 |
| standalone explicit-tx COPY (k7) | 16 | 0 | 16/16 |
| manual replicas=1 COPY-vs-COPY (k0) | 12 | 0 | 12/12 |
| manual replicas=1 COPY-vs-INSERT (k2) | 12 | 7 | 5/12 |
| raft 3-node COPY-vs-COPY (k0) | 10 | 0 | 10/10 |
| raft 3-node COPY-vs-INSERT (k2) | 10 | 0 | 10/10 |
| mixed rotation, laptop (all modes) | 43 attempted | 8 (k2/k3 in every mode) | 35 passed |
| mixed rotation, server standalone | 36 attempted | 12 (see Race totals) | 24 passed |
| mixed rotation, server manual/raft | 4 + 0 | 1 (k3) + harness setup crashes | 3 passed |

Mix2 server rotation detail (standalone, rounds 0–35 before the
restart budget stopped the loop; `SUMMARY ... rounds_passed=24/64
fails=12`): hangs by kind were k2×1, k3×5 (every k3 round attempted:
3, 11, 19, 27, 35), k4×4 (**every** k4 round attempted: 4, 12, 20,
28), k5×1, k6×1. The k4 result contrasts with the laptop per-kind
batch (16/16 clean, idle host, 60s deadline): on the loaded server
(load 20–30, 45s deadline) the UPDATE-vs-COPY race hung 4/4 — either
load widens the same lock-order window, or kind4 joins the deadlock
class under contention. Manual section then recorded rounds 0–3
(3 ok, k3 hang) and crashed on a setup assert (`CREATE TABLE r4`:
replication ack timeout, replicas=1, 10s); the Raft section crashed
immediately on a setup assert (`not leader` on round 0). Those two
crashes are harness/environment failures under server load, not
counted as product hangs, but they mean mix2 produced no usable
manual (beyond 4 rounds) or Raft rounds.

Corroborating evidence:

* With `ESUYO_COMMIT_TIMING=1` the wedged server's log shows COPY commits
  reaching `manual tx ... repl-lock wait` (i.e. after pipeline barrier +
  repl write lock, before verify/log+apply) and **never** the following
  `lock-held log+apply` line — the holder is stuck inside
  `verify_unique_prepared` or `log_and_apply_batch_locked` while holding
  barrier+repl lock (src/sql/exec.rs commit_manual).
* Lock-order hypothesis (code inspection): INSERT takes delete→commit
  guards first and holds them across its unique check **and** its
  pipeline submit (`append_partitioned`, exec.rs:9964ff, 10096ff), while
  COPY commit takes barrier→repl-write-lock first and then, inside
  `verify_unique_prepared`, may run `existing_ordered_keys` →
  `scan_rows` → a nested SELECT `engine.execute`, and/or apply the
  TxCommit merge which needs table-level locks the INSERT holds. That is
  an ABBA cycle between the new verification-under-serialisation and the
  INSERT guard order. (Exact mutex pair not captured: perf/gdb unavailable
  on the shared host; client stacks show COPYs stuck in copy-end and one
  INSERT stuck in execute.)
* The same wedge appears for concurrent single-row
  `INSERT ... ON CONFLICT (a) DO UPDATE` (8 threads × 200 keys, differential
  harness concurrent section): PostgreSQL completes with 200 rows; Esuyo
  left **all 8 threads alive**, count stuck at 69. And race kind3 hung in
  both 24-session rounds in standalone and in raft mixed rounds.
* No duplicate keys were ever observed in any completed round (model
  oracle compares full contents); the failure mode is loss of liveness,
  not loss of uniqueness.

Note the standalone server exercises the manual/local-WAL code path
(`repl_wal_ready` is true for the server binary), so "standalone" above is
the Manual commit path with local ack; Raft's write-gate path did not hang
for kind2 in 10 rounds (small sample).

### HIGH-2 — Stale unique-index tail: legitimate keys falsely rejected 23505 after insert → delete → delete-all → reseed (pre-existing)

Minimal repro (`scripts/review_perf4/oc_cycle.py`, reproduced on a fresh
server in 2 cycles):

```sql
CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG);
CREATE UNIQUE INDEX uq_t_a ON t (a);
INSERT INTO t VALUES (7,80,'x',999) ON CONFLICT DO NOTHING;  -- ok (cycle 0)
DELETE FROM t WHERE id = 7;
DELETE FROM t;
INSERT INTO t VALUES (1,10,'x',100),(2,20,'y',200),...;      -- seed (ok)
INSERT INTO t VALUES (7,80,'x',999) ON CONFLICT DO NOTHING;  -- 23505 uq_t_a "already exists" (WRONG; 80 is absent)
INSERT INTO t VALUES (20,80,'plain',1);                      -- also 23505 (plain INSERT affected too)
```

In the same state fresh keys 70 and −10 inserted fine. The differential
harness's reset pattern (DELETE-all + reseed per case) surfaced this as
most of its 39 WRONG cases (fresh keys 70/80/−10 reported as existing on
`uq_t_a`).

Attribution: perf4's `indexes.rs` diff vs the perf3 merge
(`git diff 1db63af aaf400b -- src/sql/indexes.rs`) only threads
cancellation through `contains_in_sorted_run`/`contains_keys`; the tail
cache logic is unchanged. This is therefore a **pre-existing** bug in the
perf3-era sorted-tail index cache (tail entries for a key inserted after
the last build apparently survive a delete-all+reseed cycle that changes
the fingerprint), not introduced by perf4 — but perf4's differential
surface (ON CONFLICT secondary arbiters probing the same cache) makes it
more visible. Author tests apparently do not cover
insert-tail-key → delete-all → reseed → reinsert-same-key.

### MED-1 — Memory limits: charging holds, `SET '0'` disable does not (SELECT-side paths)

End-to-end over pgwire with `--query-memory-limit-bytes 33554432`
(`mem_harness.py`, `setlimit_probe.py`):

* COPY 2M unique keys: **53200** in 0.4s ("requires at least 39978835
  bytes"), count 0; after `SET esuyo_query_memory_limit='0'` the same
  COPY succeeds (2,000,000 rows). PASS.
* CREATE UNIQUE INDEX over 2M rows: **53200** at 32MB (nested validation
  SELECT upfront-charges 64,000,000 bytes = 2M×32), index absent,
  table intact; succeeds after `SET ... = '536870912'`. PASS for raise.
* Dense SAMPLE BY 25ms: **53200** (141,696,041 bytes estimated) at 32MB;
  1s buckets fit and answer; succeeds after raising to a positive limit. PASS for raise.
* **FAIL (inconsistency):** `SET esuyo_query_memory_limit='0'` does **not**
  disable the guard for the SELECT-side paths (dense SAMPLE BY and the
  CREATE INDEX validation scan still fail 53200 citing the CLI 32MB
  limit, even though `SHOW` reports `0`). Root cause in code:
  `QueryGuard::enter` (src/sql/mem_budget.rs:254) treats an override of
  0 as "no override" and falls back to the default, while the COPY path
  resolves 0 as disabled. The author's own memlimit test uses `SET '0'`
  successfully for an ORDER BY shape, so behaviour differs by shape.
  Severity MED: the documented way to turn the limit off silently does
  not work for these shapes; raising to a positive number does.
* `validate_existing_unique` itself adds no charge; the 53200 for index
  builds comes from the nested SELECT's upfront estimate. Net effect is
  bounded, but the estimate (32B/row) is not the validation's real
  footprint (~65B+/row of encoded keys) — under a limit between the two
  the build could exceed the budget while "charging" passes. Minor.

Cancels (`mem_harness.py` D-cases, `kill9_cancel_probe.py`):

* `statement_timeout=100ms` during 3M-row UNIQUE COPY: 57014 in 0.16s,
  count 0, key reusable. PASS.
* `pg_cancel_backend(pid)` mid-COPY (victim limit raised so 53200 cannot
  mask it): returns true, victim gets 57014 "canceling statement due to
  user request", count 0. PASS — the pgwire COPY cancel plumbing the
  author did not exercise end-to-end works.
* `statement_timeout=50ms` during CREATE UNIQUE INDEX: fails 53200
  upfront (before the deadline is observed), index absent, count exact. Atomic. PASS.
* Kill -9 mid-COPY (0.15s/0.6s/1.1s into a 3M-row COPY, 3 rounds):
  after restart count is 0 every time (all kills landed mid-stream),
  zero duplicates, keys reusable, index consistent. PASS (no
  kill-at-commit-decision sample was obtained).

### MED-2 — ON CONFLICT differential vs PostgreSQL 18.7 (1,560 statements)

`onconflict_diff.py`: 6 schemas × 260 generated statements (PK only,
PK+secondary, two secondaries, secondary-only, composite, NULLs;
partial/expression schemas refused at CREATE, see below), each case
reset to the same seed on both engines, comparing outcome, sqlstate,
RETURNING/rowcount and final contents.

Totals: **MATCH 305, WRONG 39, LOUD 199, ERRDIFF-as-counted 1,017,
SETUP-DIFF 2** (schemas). Caveat: my ERRDIFF bucket counts *all*
both-error cases regardless of sqlstate equality — the stored examples
show identical sqlstates (`42P10` vs `42P10`, `42601` vs `42601`) with
identical final state, i.e. most of the 1,017 are actually matches in
everything except message text. The true different-sqlstate count
cannot be recovered from this run; WRONG/LOUD counts are unaffected by
the classifier bug.

* **WRONG (≈39):** dominated by HIGH-2's stale-tail false 23505s under
  the harness's delete-all+reseed reset pattern (fresh key reported as
  existing on `uq_t_a`), plus one genuine class:
* **MED-2a — DO UPDATE intra-statement duplicates prechecked too early:**
  `INSERT ... VALUES (1,…,0),(1,…,222) ON CONFLICT (id) DO UPDATE ...`
  `WHERE EXCLUDED.v > 150` — PostgreSQL arbitrates per proposed row
  (first row skipped by WHERE, second updates; statement succeeds).
  Esuyo raises 23505 `t_pkey` before arbitration (its batch duplicate
  precheck). Minimal repro in `oc_minrepro.py`. Single-row
  WHERE-false DO UPDATE works correctly (ok, 0 rows). The
  two-rows-no-WHERE variant: PG 21000 vs Esuyo 23505 (both error, same
  final state — sqlstate-only divergence).
* **LOUD (199):** mostly `ON CONFLICT DO UPDATE` without a target —
  PG 42601, Esuyo loud **0A000** "requires a conflict target". Loud and
  safe, wrong code. (PostgreSQL likewise requires inference for
  DO UPDATE, so no silent divergence.)
* **Partial / expression unique indexes:** Esuyo refuses CREATE with
  loud 0A000 (`unsupported SQL: partial CREATE INDEX ... WHERE`,
  `unsupported SQL: expression indexes`) — acceptable per brief, no
  wrong results (schemas skipped).
* Author's MED-2 fixes (secondary arbiter, no-target DO NOTHING catching
  secondary conflicts, PG precedence) are confirmed in the MATCH set and
  by the author's own tests; no silent wrong-result case was found in
  targeted-arbitration shapes beyond HIGH-2/MED-2a.
* Concurrent `ON CONFLICT (a) DO UPDATE`: see HIGH-1 (Esuyo wedged).

### LOW-1 — COPY into a keyed (PRIMARY KEY) table is loud-unsupported

`COPY` into a PK table fails 0A000 for every session
("COPY into keyed table … is not supported (PRIMARY KEY enforcement…)").
Loud, pre-existing, but it means the keyed-table race surface is
INSERT-only (harness kind1 adjusted accordingly; 16/16 clean).

### LOW-2 — Window: sequential tiebreak fix verified; one clustered row_number shape still path-dependent

* `window_seq_probe.py` (4000-row sequential + 20000-row parallel,
  clustered and plain, heavy ties/NULLs): row_number/lag/first_value
  plain == expression-forced-generic in **12/12** cases, deterministic
  across repeats. The perf3 LOW-3 sequential-skip tiebreak fix holds in
  these shapes.
* `window_diff.py` (60k shuffled rows, 13 shapes incl. ROWS/RANGE
  frames): 12/13 identical plain-vs-expr (GROUPS frame declines loudly
  0A000 on **both** paths). On the clustered 20k shape, `row_number()`
  over heavy ties differed plain-vs-expr (e.g. id 0 → 1103 vs 1286);
  rank/cumulative/frame shapes matched. Tie order for row_number is
  SQL-unspecified, so this is path inconsistency, not a wrong answer,
  but plain and generic paths still do not share one tie order in
  every shape.

### LOW-3 — Cancellation can be swallowed by index-probe `None` (code-read)

`index_contains_any` returns `None` both for "index not ready" and for
"cancelled mid-probe" (contains_keys sets a cancelled flag → `None`;
list loop break on cancel → `None`). Callers verify-under-guard then
fall back to the scan check; `sorted_sets_intersect_cancel` checks the
token only inside its loop, so if the existing key set is empty the
cancel is never observed and verification passes. Impact is bounded
(statement eventually observes timeout at the next token check in
most paths), but the MED-1/LOW-4 claim "cancellable sorts and probes"
has this hole for empty-existing sets. No live repro was constructed;
flagged from code reading (`verify_unique_prepared`, indexes.rs
`index_contains_any`).

## Race totals (HIGH-1 re-run)

All runs used the model oracle in `race_harness.py` (full expected-key
set, exactly-one-winner where applicable). **Zero duplicate keys and
zero content mismatches were observed in any completed round** — the
HIGH-1 failure mode is purely loss of liveness (hang), never loss of
uniqueness.

Per-kind batches (laptop, idle host; 45–60s join deadline/round;
server restarted after each hang):

* standalone: k0 20/20, k1 16/16, k2 9 passed + 6 hangs of 20 entered,
  k3 10 passed + 2 hangs (both 24-session) of 12, k4 16/16, k5 16/16,
  k7 16/16.
* manual (replicas=1): k0 12/12, k2 5 passed + 7 hangs of 12.
* raft 3-node: k0 10/10, k2 10/10.

Mixed rotations (kinds rotate round-robin):

* laptop (first mixed run, aborted early by a harness restart-budget
  bug after 43 attempted rounds): standalone 11 passed/3 fails,
  manual 11/3, raft 13/2 — fails were k2×3 and k3×5 across modes.
* server top-up (mix2; loaded host, 45s deadline): standalone 24
  passed/12 fails in 36 attempted rounds (k3 and k4 hung in every
  attempted round of their kind); manual 3 passed/1 fail then harness
  setup crash; raft harness setup crash at round 0 (see HIGH-1).

Grand total: **243 rounds entered, 202 passed clean (oracle), 36
recorded hangs**, plus 5 entered standalone k2 rounds that ended via
the restart-budget abort with neither outcome recorded. Hang tally by
kind across all runs: k2 COPY-vs-INSERT 17 (standalone 9, manual 8,
raft 0), k3 ON CONFLICT 13 (all modes incl. raft), k4 UPDATE-vs-COPY 4
(server mix2 only), k5 1, k6 1; k0/k1/k7 never hung. The ≥300-round
target was **not** met (slot contention and the mix2 manual/raft
setup crashes); 202 clean oracle-verified rounds is what the evidence
supports.

Exact rerun commands for a future worker (laptop, from the synced
tree): per-kind batches are `ONLY_KIND=<k> ROUNDS=<n> N=<n>
JOIN_DEADLINE=60 python3 -u scripts/review_perf4/race_harness.py
<standalone|manual|raft> <workdir>`; rotations are the same without
`ONLY_KIND` (driver: `scripts/review_perf4/run_mixed_bg.sh`).

## Perf (laptop, quiet)

`scripts/review_perf4/perf_ab.py`, run under `~/bench/run/quiet` on the
laptop (both cargo slots held, load 1.3–2.4), binaries in interleaved
order new, old (pre-perf3 `review-int14`), perf3, new, old, perf3. Each
run: COPY 5,000,000 rows into a `UNIQUE(a)` table, 100,000 single-row
autocommit INSERTs (fresh keys), then a Q15-style dense
`SAMPLE BY 1s` over 1.5M rows (min of 2). All counts verified
(5,000,000 rows each run).

| Binary | COPY 5M rows/s (2 runs) | Median | INSERT 100k rows/s | Median | Q15 s | Median |
|---|---|---|---|---|---|---|
| new (perf4) | 1,734,452 / 1,323,311 | **1,528,882** | 5,568 / 5,711 | 5,640 | 0.642 / 0.536 | 0.589 |
| old (pre-perf3) | 661,128 / 740,579 | 700,854 | 3,937 / 4,053 | 3,995 | 0.461 / 0.433 | 0.447 |
| perf3 | 1,677,448 / 1,685,458 | 1,681,453 | 6,707 / 7,410 | 7,059 | 0.409 / 0.439 | 0.424 |

* COPY+UNIQUE: the ≥1.5M rows/s target is only **marginally** met —
  the median (1.53M) sits just above it and the two runs straddle it
  (1.73M, 1.32M). It is ~2.2× the pre-perf3 baseline and within
  run-to-run variance of perf3 (1.68M, notably stable across both
  runs). "Comfortably above 1.5M" is not demonstrated.
* Single-row INSERT+UNIQUE: **~20% slower than perf3** (5,640 vs
  7,059 rows/s median; ranges do not overlap: 17.5–18.0s vs
  13.5–14.9s for 100k), though ~41% faster than pre-perf3. Part of
  the absolute rate is python-client-bound, but the new-vs-perf3 gap
  is consistent in both rotations.
* Q15-style dense SAMPLE BY: **new is slowest in both rotations**
  (0.589s median vs 0.447 old, 0.424 perf3; ~+39% vs perf3, ranges
  non-overlapping). Consistent with added per-row/per-batch memory
  charging on this path, but n=2 per binary and order effects cannot
  be fully excluded (new ran first in each rotation). Worth a
  follow-up profile before calling it a confirmed regression.

## Gates

Driver `scripts/review_perf4/run_gates.sh` on the laptop
(`CARGO_TARGET_DIR=/dev/shm/wt-review-perf4-target`, log
`/dev/shm/perf4-work/gates.log` at cut-off, since deleted with the
target dir):

* `cargo fmt --check`: **PASS** (`FMT_RC=0`, both the first attempt
  at 06:04 UTC and the relaunch at 06:27 UTC; fmt does not take a
  cargo slot).
* `cargo clippy --all-features --all-targets -- -D warnings`:
  **PASS** (`CLIPPY_RC=0` on the relaunched run). Disclosure: the
  first clippy attempt sat in the cargo-slot queue for ~15 minutes
  without acquiring a slot (two-slot contention with other workers'
  builds/tests); the reviewer killed that queued copy to run the
  quiet timing, then relaunched the gates script, which completed
  fmt + clippy cleanly.
* `cargo test --all-features --no-fail-fast` run 1: **INCOMPLETE in
  both attempts — not a pass.**
  *Attempt 1 (06:04 UTC):* 16 `test result: ok` lines, 0 FAILED,
  then no output advance for >7 minutes (mid-line at
  `seal_during_delete_scan_reports_corruption_instead_of_...`);
  reviewer killed the tree at cut-off.
  *Attempt 2 (06:55 UTC relaunch, both cargo slots free):* fmt and
  clippy passed again within ~2 minutes; test run 1 compiled and
  ran to **80 `test result: ok` lines (78 `Running tests` binaries),
  0 FAILED**, reaching `tests/n5_literals.rs`, where 2 of 11 tests
  printed ok (`fast_insert_decimal_literals_keep_numeric_exactness`,
  `fast_insert_overflowing_decimal_literal_is_an_error`) and the
  next test never completed. The log's mtime froze at 07:06 UTC;
  by 07:21 UTC the gates/test processes were gone with **no
  `TEST1_RC` recorded** (cause undetermined — `/dev/shm` hit 100%
  in the same window, so OOM/ENOSPC/session teardown are all
  candidates; what is certain is that no failure was reported and
  run 1 never completed). The reviewer then deleted the target's
  test executables/incremental dirs and the whole target at
  07:22 UTC per the leader's urgent `/dev/shm` instruction.
  Run 2 never started in either attempt. The watch-listed flake
  `raft_alter_after_delete_carries_tombstones` was not reached;
  no test failure of any kind was observed in the portions that
  ran (80 ok binaries in attempt 2).

So: fmt ✓, clippy ✓, full test ×2 ✗ (run 1 incomplete in both
attempts — stalled at a different test each time, then lost
without a result in attempt 2; run 2 not started). Do not cite
this review as a green full-suite gate. Exact rerun command
(laptop): `bash scripts/review_perf4/run_gates.sh` from the synced
tree (logs to `/dev/shm/perf4-work/gates.log`); suggested
diagnosis for the stalls: run the `n5_literals` and delete/seal
test binaries directly under `timeout -s ABRT` with `--nocapture`
on an otherwise idle laptop and capture the hung test's name
(libtest only prints a test name on completion).

## Not covered / limitations

* Deadlock attribution to perf4 vs pre-existing manual-path lock order:
  no perf3/manual binary was built for A/B (slot contention); attribution
  rests on the timing-log stage (stuck after the new verify-under-lock
  point) and lock-order reading. Either way it reproduces on this branch.
* Exact mutex pair in HIGH-1 not captured (no gdb/perf/ptrace permission
  on the shared hosts); client-side stacks + timing lines + futex state
  are the evidence.
* Kill-at-commit-decision (vs mid-stream) not sampled; 50M-row COPY
  memory bound not run; statement_timeout targeted exactly at the commit
  sort not isolated (streaming aborts first at tested sizes).
* ON CONFLICT differential ERRDIFF bucket is classifier-inflated (see
  MED-2 caveat); a recount with a fixed classifier was not finished.
* Raft race sample is small (10+10 per-kind rounds + laptop mixed);
  Raft kind3 hangs were recorded in mixed rotation, so Raft is not
  proven immune. The server mix2 Raft/manual sections crashed in
  harness setup (leader/ack asserts under load) and produced no
  rounds.
* Full cargo test ×2 gate incomplete (see Gates): fmt and clippy
  pass (twice); test run 1 stalled at a different test in each of
  two attempts (delete/seal, then `n5_literals`) and in attempt 2
  the processes vanished without a result during the `/dev/shm`-full
  window; run 2 never started. ≠300 race rounds (202 clean) for the
  slot/clock reasons in Race totals.
