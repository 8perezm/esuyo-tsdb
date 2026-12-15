# Secondary-index benchmark — 50M-trade dataset (2026-12-15)

Server: release build (`cargo build --release --all-features --bin esuyo-server`),
bench host 192.168.5.56. Dataset: copy of `~/bench/wt-perf-hunt/data/before`
(50M trades, 100 symbols, 6.6G) at `~/bench/wt-feat-indexes/bench-data`;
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
  would move this off the query path; see "Indexes" in `docs/USER-GUIDE.md`.
- Baseline full scans are fast on this host (warm page cache, columnar
  predicate evaluation): 50M-row equality scan ≈ 19 ms warm. The index win
  is 17× warm, not orders of magnitude, on this dataset/machine.
- `sym` results are not an unclustered test: `trades` ships clustered by
  `sym`. The unclustered integer column is the meaningful before/after.
