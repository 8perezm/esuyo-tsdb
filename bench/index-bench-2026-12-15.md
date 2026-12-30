# Secondary-index benchmark — 50M-trade dataset (2026-12-15)

Server: release build (`cargo build --release --all-features --bin esuyo-server`),
a bench host. Dataset: copy of `<bench-dir>/wt-perf-hunt/data/before`
(50M trades, 100 symbols, 6.6G) at `<bench-dir>/wt-feat-indexes/bench-data`;
the source dataset was not modified. Schema: `trades(ts, sym, price, size,
exchange)`; `sym` is clustered (`sym.parted` per-partition slices), `size` is
the unclustered integer column. Probe values: `sym = 'SYM042'` (446,200 rows),
`size = 832` (39,378 rows — the rarest integer value). Timings are through
pgwire with psycopg: cold = first execution after server start / index
creation, warm = median of 7 repeats. OS page cache was warm.

## Results

| Query | Before (no index) | After CREATE INDEX | Notes |
|---|---|---|---|
| `sym = 'SYM042'` (all) | cold 43.7 ms, warm 1.4 ms | cold 1.5 ms, warm 1.4 ms | Clustered slices already serve this; no change. |
| `sym` + one-day `ts` range | warm 0.6 ms | warm 0.6 ms | One partition; unchanged. |
| `size = 832` (all) | cold 20.1 ms, warm 18.9 ms | cold 26,294 ms, warm 1.1 ms | ~17× warm. Cold = lazy per-partition entry-cache build over all 8 partitions. |
| `size = 832` + one-day `ts` | warm 15.4 ms | warm 15.4 ms | ts-range path already limits to one partition; secondary index not used. |

- `CREATE INDEX idx_bench_int ON trades (size)`: 17.7 ms (registration only;
  entry caches build lazily per partition on first use).
- `CREATE INDEX idx_bench_sym ON trades (sym)`: 1.8 ms (eager `.gidx` build
  is a no-op here: no `.gidx` files existed and the clustered layout already
  answers by slice).
- EXPLAIN (text) shows `Index Scan using idx_bench_int on trades` /
  `idx_bench_sym` for the indexed predicates.
- `CREATE UNIQUE INDEX uq_bench_int ON trades (size)` over the 50M rows:
  rejected with SQLSTATE 23505 in 4.43 s (duplicates exist), nothing
  registered.

## Caveats

- The integer index's first all-partitions query pays a 26.3 s cold build
  (encode + sort 50M entries, held in memory). A background-thread builder
  would move this off the query path; see "Indexes" in <https://tsdb.esuyo.com/docs/model/indexes/>.
- Baseline full scans are fast on this host (warm page cache, columnar
  predicate evaluation): 50M-row equality scan ≈ 19 ms warm. The index win
  is 17× warm, not orders of magnitude, on this dataset/machine.
- `sym` results are not an unclustered test: `trades` ships clustered by
  `sym`. The unclustered integer column is the meaningful before/after.

## Round 2 (same day, persisted background-built sidecars)

Same dataset, fresh copy at `<bench-dir>/wt-feat-indexes/bench-data-r2`;
release binary, measured under `<bench-dir>/run/quiet`. `CREATE INDEX`
now returns in milliseconds and the entry build runs on background
threads into per-partition sidecar files (`<index>.sidx`); the harness
polls `EXPLAIN` until the plan reports `(ready)`.

| Query | Before | After (ready) | Notes |
|---|---|---|---|
| `size = 832` (all) | warm 10.9–12 ms | warm 0.9 ms, cold 3.1 ms | ~12× warm |
| `size = 832` + one-day `ts` | warm 8.2 ms | warm 2.2 ms | ts window ∩ index candidates |
| `sym = 'SYM042'` (all) | warm 1.0 ms | warm 0.9 ms | Unchanged (clustered slices) |
| `sym` + one-day `ts` | warm 0.5 ms | warm 0.8 ms | Unchanged |

- `CREATE INDEX idx_bench_int ON trades (size)`: returns in 5.2 ms;
  background build ready 8.3 s later (8 partitions, 50M entries,
  persisted to sidecars) — vs. round 1's 26.3 s first-query stall.
  The table stays readable/writable throughout; queries scan until
  ready and `EXPLAIN` says `(index … building)`.
- `CREATE INDEX idx_bench_sym ON trades (sym)`: returns in 3.1 ms,
  ready 0.25 s (`EXPLAIN` probe).
- `CREATE UNIQUE INDEX uq_bench_int ON trades (size)` over 50M rows:
  rejected 23505 in 3.0 s (duplicate validation), nothing registered.

### Write-path cost of maintaining indexes (fresh data dir)

Single-row autocommit `INSERT` (5,000 rows; WAL fsync + round-trip
dominate) and `COPY` (50,000 rows):

| Indexes on table | INSERT rows/s | COPY rows/s |
|---|---|---|
| 0 | 2,836 | 1,135,799 |
| 1 (UNIQUE) | 2,066 | 759,755 |
| 3 (1 UNIQUE + 2 plain) | 2,009 | 756,367 |

Appends never rebuild or merge the sorted run (unsorted tail only);
the measurable cost is the per-statement uniqueness probe plus tail
bookkeeping, not index rebuilds.

### UNIQUE enforcement at scale

- `COPY` 10M rows into `big(a, v)`: 2.80 s.
- `CREATE UNIQUE INDEX uq_big_a ON big (a)`: returns in 4.56 s
  (validation), background build persisted a sidecar, ready at first
  `EXPLAIN` poll thereafter.
- `INSERT` 100,000 fresh keys (10×10k-row statements) into the
  UNIQUE-indexed 10M table: 1.64 s total (~61,000 rows/s) — the
  per-key check is an O(log n) entry probe batched per statement,
  not a table scan.
- Duplicate single-row probe: rejected 23505 (0.16 s wall including
  statement/tail handling on that path).
