# Performance round 2/3 - UNIQUE-index write path and read outliers (2026-12-15/16)

## Setup

* Host: a benchmark laptop (8 threads, 62 GiB, NVMe).
  Read timings used `<bench-dir>/run/quiet` and `scripts/perf_hunt.py`
  (3 runs each; min/median reported; SHA-256 digest of the canonical
  result rows). The host was shared with other workers' non-slot
  processes throughout round 3 (loadavg ~6.2-8.3); noise caveats are
  stated with the affected numbers. No system settings changed; no
  other host contacted.
* Datasets: private copies of the 50M-row trades + 25M-row quotes
  dataset at `<bench-dir>/wt-perf-round3/data/before` and `data/after`
  (6.6 GiB each, 100 symbols, five days). The shared source data was
  not modified. Release build outputs are under
  `<bench-dir>/wt-perf-round3/target/release`.
* Writes (Part A): `bench/unique_write_bench.py` on a fresh data dir
  per binary, 5M rows COPY into `t(a LONG, v DOUBLE)` with one UNIQUE
  index on `a` created on the empty table; 100k single-row INSERT
  statements per case; five duplicate probes against key 12345.
  Before = `<bench-dir>/perf-sanity/old-server` (verified to support
  `CREATE UNIQUE INDEX`; earlier `<bench-dir>/review/esuyo-server` and
  `<bench-dir>/wt-perf-hunt/before-bin` lack that statement and were not
  used). After = `target/release/esuyo-server` built from the final
  worktree code.
* Reads (Part B): same `scripts/perf_hunt.py` suite filtered to
  Q23,Q18,Q15,Q19,Q17 on the private datasets; before and after passes
  used identical SQL and digest code.

## Part A: UNIQUE-index write path

Final interleaved measurements (`benchwork/partA_final.jsonl`, single
interleaved A/B pair under `quiet`; host loadavg ~6.6; other workers'
  servers were running):

| Case | before | after | note |
|---|---:|---:|---|
| COPY 5M, no index | 2.0648 s (2,421,539 rows/s) | 2.1633 s (2,311,246 rows/s) | unchanged fast path; 4.8% difference is host noise/load (baseline reference ~3.09M rows/s on an idle host) |
| COPY 5M, 1 UNIQUE index | 8.3596 s (598,115 rows/s) | **3.3848 s (1,477,208 rows/s)** | **2.47x** throughput; index overhead (unique - no-index) fell from 6.2948 s to 1.2215 s (**5.15x lower**) |
| INSERT 100k rows, no index | 29.4796 s (3,392 rows/s) | 21.1216 s (4,734 rows/s) | unchanged fast path |
| INSERT 100k rows, UNIQUE | 59.1528 s (1,691 rows/s) | 28.9021 s (3,460 rows/s) | **2.05x** |
| Duplicate probe median of 5 | 0.0001 s (cold 1.6898 s) | 0.0002 s (cold 0.9383 s) | cold includes index cache build; 1.80x lower cold |
| In-file duplicate COPY | 23505, 0 rows landed | 23505, 0 rows landed | atomicity check |

Earlier quick control pair (200 inserts, same bench script;
`benchwork/quick*`): no-index COPY 1.6517 s -> 2.0212 s, UNIQUE COPY
6.3828 s (783,351 rows/s) -> 3.8886 s (1,285,799 rows/s, 1.64x);
duplicate cold probe 1.581 s -> 1.0244 s; INSERT no-index
3,670/3,681 rows/s; INSERT UNIQUE 3,033/2,536 rows/s; duplicate COPY
atomic in both. The host load varied between pairs and is reflected in
the no-index controls.

The final code measured here is the single-encoding ordered-key path:
one hash insert per key in `CheckUnique`/`land` and one sort at commit,
a sorted-prefix + bounded unsorted-suffix cache for probes, and a
fast skip in `check_unique_vs_existing` when the table has no rows yet.
The 1.5M rows/s COPY target was **narrowly missed on this loaded host**:
measured 1,477,208 rows/s while the same run's no-index control was
~25% below the earlier idle-host reference; the durable measured
result is 2.47x faster COPY (5.15x lower index overhead), not a claim
of 1.5M. The first-variant 1.43M number in the earlier round-2 draft
is superseded by this final-code measurement.

## Part B: read outliers Q23/Q18/Q15/Q19/Q17

Before/after passes on the private dataset copies
(`benchwork/partB_before.jsonl`, `benchwork/partB_after*.jsonl`),
3 runs each. Before measured at loadavg ~6.2-6.6; after measured at
loadavg ~8.3 with another worker's `cargo test`/`rustc` competing, so
the non-improved queries cannot be compared as clean speedups.

| Query | before min / med (s) | after min / med (s) | speedup (med) | rows / digest | note |
|---|---:|---:|---:|---|---|
| Q15 OHLC `SAMPLE BY 1s` | 5.3641 / 5.7751 | **0.6995 / 0.7443** | **7.76x** | 94390 / `042f19e8...` equal | dense keyless SAMPLE BY kernel |
| Q17 moving avg 20 by sym | 4.8139 / 4.8143 | 6.2458 / 7.0210 | 0.69x measured | 1 / `c735227c...` equal | no faster; measured under higher host load (see text) |
| Q18 cumulative sum by sym | 8.4098 / 8.5079 | 11.9504 / 12.1309 | 0.70x measured | 1 / `12baa83a...` equal | same load caveat |
| Q19 rank by sym | 5.6418 / 5.6508 | 7.2390 / 7.9396 | 0.71x measured | 1 / `f2fbaf72...` equal | same load caveat |
| Q23 WINDOW JOIN full day | 22.3475 / 22.4281 | 20.5795 / 21.0399 | ~1.06x (noise) | 10,000,000 / `67d74ec6...` equal | unchanged server path; client streaming dominates |

Details:

* **Q15** — new dense keyless `SAMPLE BY` kernel in `src/sql/exec.rs`
  (typed `NkCol`/`NkAggPlan`/`NkAcc` scalar aggregation for
  CountStar/CountArg/First/Last/Min/Max over DOUBLE/REAL/BIGINT/
  INTEGER/SMALLINT/TIMESTAMP, NULL/NaN handling, dense 1s/1m/15m
  buckets, no per-row `Value` allocation). Wired into
  `try_sample_by_parted_nokey`; unsupported aggregates (SUM/AVG),
  filtered queries and empty tables fall back/behave correctly.
  `tests/sample_nokey_dense_differential.rs` compares the dense path
  against the serial tautological-`WHERE` reference across bucket
  sizes, all supported aggregates/types, NULLs, ties, multiple symbols
  and two disk days; also covers unsupported-aggregate fallback,
  filtered path and empty table.
* **Q17/Q18/Q19** — added already-ordered detection in
  `compute_window_column_fast` (skip per-segment key sort when the
  partition permutation is already nondecreasing in the order key;
  exact stable-by-row-id tie check) and tested it against the
  differential window tests. An in-place cycle-decomposition scatter
  experiment caused a large regression (Q17/Q18/Q19 roughly 2x slower
  on the first after pass due to random-access cache misses); it was
  **reverted** to the original contiguous second-buffer scatter before
  the final rebuild. The remaining final-code after pass for Q17/Q18/
  Q19 ran while another worker's cargo test kept loadavg at 8.3 and
  showed a uniform ~40-46% slowdown across all three query shapes
  (including Q19, whose ORDER BY size DESC does not take the skip-sort
  path), which matches host contention rather than an algorithmic
  change; no improvement is claimed for Q17/Q18/Q19 and a clean
  quiet-slot re-measure is needed.
* **Q23** — full-day WINDOW JOIN returns 10M rows; the measured 20.8 s
  is dominated by streaming/rendering 10M rows to the Python client
  and digesting them, not server computation. `ESUYO_EXEC_PROFILE=1`
  on the after binary (`benchwork/srv-profile.log`) reported:
  `materialize_table gather_ms=164.0`, `wj_direct setup_ms=32.8`,
  `scatter_ms=135.7`, `transpose_ms=135.7`, `sweep_ms=576.2`,
  `wj_finish total_ms=690.1`, `wj_entry total_ms=1507.3` (all ms,
  single profiling repetition). The direct window-join path was
  therefore already ~1.5 s of server work; no Q23 server rewrite was
  made and the before/after difference is noise. The digest is equal
  across passes.
* Cancellation: the Q15 dense kernel checks the cancel token every
  `CHUNK_ROWS` rows in its scan/aggregation loops; `tests/cancel.rs`
  keeps all existing family queries (including `sample-by`) and adds a
  dedicated `dense_sample_by_ohlc_cancel_aborts_promptly` test
  (pre-cancelled, 1 ms deadline, mid-run cancel) plus the keyless OHLC
  family query at the end of `FAMILY_QUERIES` (existing indices
  unchanged). The window fast path retains its per-chunk cancel checks
  and the cancellable merge sort; no new loop lacks a token check.

## Correctness and tests

Part A differential/correctness coverage added to `tests/indexes.rs`:

* `unique_differential_random_batches_and_null_exempt` — random batches
  with duplicates, NULL exemption, cross-batch and existing-key
  duplicates compared with the generic path.
* `unique_differential_types_float_text_numeric_timestamp_composite` —
  FLOAT/DOUBLE incl. -0.0 and NaN-as-NULL, TEXT/SYMBOL, TIMESTAMP,
  numeric and composite keys.
* `unique_secondary_with_on_conflict_do_nothing_and_update` —
  secondary UNIQUE index with `ON CONFLICT DO NOTHING/UPDATE`.
* `concurrent_32_sessions_overlapping_keys_200_rounds` — 32 sessions
  racing overlapping keys for 200 rounds, exactly one winner per key.
* `kill9_mid_copy_unique_consistent` — kill -9 during COPY UNIQUE and
  restart leaves data and index consistent.
* `copy_unique_replicates_identically_to_replica` — replica/Raft
  convergence with UNIQUE index writes.
* `copy_unique_across_chunks_atomic` (extended) — failed COPY leaves
  index/data unchanged, 0 rows landed.

Gate results on the laptop:

* `cargo fmt`: applied and `cargo fmt --check` exited 0 before the
  final build (formatted copies synced back to the worktree).
* Release build: `cargo build --release --bin esuyo-server` succeeded
  (`BUILD_EXIT=0`, 3m59s, only pre-existing warnings in unowned files
  `src/bg_seal.rs`, `src/bg_vacuum.rs`, `src/repl/apply.rs`,
  `src/vacuum.rs`). This is the binary used for the Part B after and
  Part A final measurements.
* Scoped tests on the final tree (logs on laptop):
  * `tests/cancel.rs`: **22 passed, 0 failed** (107.92 s), including
    `dense_sample_by_ohlc_cancel_aborts_promptly` and all family
    deadline/mid-run cancellation cases.
  * `tests/indexes.rs`: first run had **40 passed, 1 failed** — my new
    `copy_unique_replicates_identically_to_replica` asserted
    `UniqueViolation` for an INSERT issued directly on the read-only
    replica engine, which correctly returns `ReadOnlyReplica` instead.
    Fixed the test (leader duplicate still asserts 23505; replica
    verification checks replicated count and unique-index catalog
    presence), resynced, and reran: **41 passed, 0 failed** (3.58 s).
  * `tests/sample_nokey_dense_differential.rs`: **2 passed, 0 failed**
    (133.29 s); `tests/window_fast.rs`: **6 passed, 0 failed**
    (36.75 s); `tests/window_join.rs`: **12 passed, 0 failed**
    (9.47 s); log `tests_extra.log`, `TEST_EXIT=0`.
* `cargo test --all-features --no-fail-fast` (full gate) and `cargo
  clippy --all-features --all-targets -- -D warnings` were launched
  under `flock`/slot wrappers but **did not complete**: the shared
  cargo slots stayed held by other workers and both wrappers hit their
  timeout (`FULLTEST_EXIT=124`, `CLIPPY_EXIT=124`) before running.
  Clippy on this final tree is therefore unverified; the earlier
  29-index-test/clippy-green claim applied to the previous variant, not
  to this final tree. `cargo fmt --check` is the only completed
  formatting gate on the final tree.

## Not done / limitations

* Final Q17/Q18/Q19 after numbers were measured without an exclusive
  `quiet` slot (another worker's `cargo test` held slot2 and blocked
  `run_after2.sh`/`run_after.sh` beyond the time budget), at loadavg
  ~8.3 vs ~6.6 for the before pass; all digests match, but speedup for
  those three queries is not established. Q23 is client-streaming
  bound; only Q15 measured a clear speedup (7.76x).
* Full `cargo test --all-features --no-fail-fast` and
  `cargo clippy --all-features --all-targets -- -D warnings` on the
  final tree did not run within the 90-minute budget because the shared
  slots were held by other workers' soak/clippy/test jobs; only the
  scoped affected test targets and `cargo fmt --check` completed.
* Part A's 1.5M rows/s COPY target was narrowly missed (1,477,208
  rows/s) on the loaded host; the measured index overhead reduction is
  5.15x and unique COPY throughput improved 2.47x.
* Cleanup: own timing/test processes were stopped/killed by their own
  PIDs; remote `run_final.sh`, `run_after*.sh`, logs and the private
  `data/{before,after}` copies/target dir remain under
  `<bench-dir>/wt-perf-round3` (directory removal is blocked by tool
  permissions); the remote-only b2f/a2f skip patch in
  `<bench-dir>/wt-perf-round3/src/bench/unique_write_bench.py` is not in
  the local worktree. No commits were made.
