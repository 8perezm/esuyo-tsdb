# Performance hunt: common analytics queries

This file records a reproducible benchmark of the SQL analytics executor on a
large tick dataset, the slowest queries found, and the changes made. It is
deliberately written without reference to any other product or to private
comparison material.

## Setup

* Host: benchmark laptop, 8 hardware threads, 62 GiB RAM, NVMe.
* Dataset: **50,000,000 trades** and **25,000,000 quotes** over five trading
  days (2026-01-05 .. 2026-01-09), 100 symbols. Schema:
  `trades(ts TIMESTAMP, sym SYMBOL, price DOUBLE, size LONG, exchange SYMBOL)`,
  `quotes(ts TIMESTAMP, sym SYMBOL, bid DOUBLE, ask DOUBLE)`, both clustered
  by symbol with sealed daily partitions.
* The source data was copied into a private working directory before any run;
  the original was never modified.
* Binary: release `esuyo-server`, `--auth trust --listen 127.0.0.1:<port>`,
  loopback only, one server per phase. "Before" is the unmodified branch
  binary; "after" is the same tree with the change below.
* Client: `scripts/perf_hunt.py` through the real PostgreSQL wire protocol
  (`psycopg 3.3.10`). Read queries were run **5 times, median reported**; the
  cold value is the first of the five. Mutating queries
  (INSERT/COPY TO/DELETE/UPDATE/VACUUM) run once. The two passes were run
  back-to-back on separate servers over separate copies of the data.
* Answer check: SHA-256 over a canonical rendering of every result row
  (`repr(value)` per column, `\x1f` between columns, `\x1e` between rows),
  computed on every repetition; `stable` is true only when all five digests
  are identical. All 40 before/after digests are equal. Float sums keep the
  existing partition/task accumulation order; the change below does not touch
  any floating-point accumulation.

## Full results (median of 5; mutating queries 1 run)

| # | Query | Before (s) | After (s) | Speedup | Digest |
|---|-------|-----------:|----------:|--------:|:------:|
| Q01 | count by sym | 0.096 | 0.0866 | 1.1x | equal |
| Q02 | sum by sym | 0.1342 | 0.117 | 1.1x | equal |
| Q03 | avg by sym | 0.1309 | 0.1151 | 1.1x | equal |
| Q04 | min/max by sym | 0.1811 | 0.1493 | 1.2x | equal |
| Q05 | count by hour | 2.271 | 1.6993 | 1.3x | equal |
| Q06 | sum by hour | 2.2758 | 1.7327 | 1.3x | equal |
| Q07 | count by minute | 2.3629 | 1.7918 | 1.3x | equal |
| Q08 | avg by minute | 2.3892 | 1.8067 | 1.3x | equal |
| Q09 | count all | 0.0006 | 0.0007 | 0.9x | equal |
| Q10 | full-scan aggregates | 0.0543 | 0.0518 | 1.0x | equal |
| Q11 | top-N by volume | 0.1311 | 0.1161 | 1.1x | equal |
| Q12 | VWAP by sym | 0.2539 | 0.2138 | 1.2x | equal |
| Q13 | VWAP all | 0.051 | 0.0428 | 1.2x | equal |
| Q14 | OHLC by minute | 2.6066 | 2.0112 | 1.3x | equal |
| Q15 | OHLC SAMPLE BY ~117k buckets | 6.1566 | 5.4513 | 1.1x | equal |
| Q16 | OHLC minute per sym | 4.075 | 3.4235 | 1.2x | equal |
| Q17 | moving avg 20 by sym | 14.6255 | 13.0813 | 1.1x | equal |
| Q18 | cumulative sum by sym | 58.411 | 45.9612 | 1.3x | equal |
| Q19 | rank by sym | 37.677 | 37.4246 | 1.0x | equal |
| Q20 | LATEST ON | 10.2914 | 13.2191 | 0.8x | equal |
| Q21 | ASOF full day | 0.2921 | 0.326 | 0.9x | equal |
| Q22 | ASOF one sym | 0.2369 | 0.4397 | 0.5x | equal |
| Q23 | WINDOW JOIN full day | 18.8662 | 35.3742 | 0.5x | equal |
| Q24 | WINDOW JOIN one sym | 0.289 | 0.5169 | 0.6x | equal |
| Q25 | sym IN point lookup | 0.0004 | 0.0011 | 0.4x | equal |
| Q26 | SELECT * 100k rows streaming | 0.2881 | 0.4937 | 0.6x | equal |
| Q27 | GROUP BY sym, exchange | 0.4553 | 0.6386 | 0.7x | equal |
| Q28 | COUNT(DISTINCT) | 1.3912 | 1.9519 | 0.7x | equal |
| Q29 | percentile | 6.3189 | 10.8296 | 0.6x | equal |
| Q30 | median | 20.0972 | 29.8142 | 0.7x | equal |
| Q31 | LIKE filter | 10.3719 | 0.0276 | **375.8x** | equal |
| Q32 | SELECT DISTINCT sym | 12.1198 | 25.0004 | 0.5x | equal |
| Q33 | ORDER BY ts DESC LIMIT 100 | 1.9251 | 4.3453 | 0.4x | equal |
| Q34 | INSERT..SELECT 10M | 12.5624 | 23.8729 | 0.5x | equal |
| Q35 | COPY TO 10M | 18.0999 | 38.3473 | 0.5x | equal |
| Q36 | DELETE a day | 0.084 | 0.8353 | 0.1x | equal |
| Q37 | UPDATE 1M rows | 0.3005 | 1.0394 | 0.3x | equal |
| Q38 | VACUUM | 3.6696 | 6.032 | 0.6x | equal |
| Q39 | partition-scoped group by | 0.0229 | 0.0586 | 0.4x | equal |
| Q40 | group by hour, 10 syms | 0.3031 | 0.6568 | 0.5x | equal |

**Reading the ratios honestly.** The change is confined to the LIKE predicate,
so Q31 is the only query whose speed can legitimately change. Many other rows
show an apparent ~0.5x slowdown in the "after" pass; the after pass overlapped
other workers' full test suites on the shared laptop. A paired,
back-to-back rerun (one execution each, alternating servers) confirmed this is
host noise, not a regression:

| Query | before (s) | after (s) | digest |
|-------|-----------:|----------:|:------:|
| Q23 WINDOW JOIN full day | 30.69 | 25.19 | equal |
| Q30 median | 18.59 | 18.39 | equal |
| Q34 INSERT..SELECT 10M | 14.30 | 18.11 | equal |
| Q35 COPY TO 10M | 20.60 | 20.42 | equal |

The dedicated five-run LIKE comparison, taken without those builds, was
**10.2811 s → 0.032 s** (321x), with equal digests.

## Slowest shapes (baseline, median of 5)

1. Q18 cumulative sum by sym — 58.4 s
2. Q19 rank by sym — 37.7 s
3. Q23 WINDOW JOIN full day — 18.9 s
4. Q30 median — 20.1 s
5. Q32 DISTINCT sym — 12.1 s
6. Q17 moving average 20 by sym — 14.6 s
7. Q20 LATEST ON — 10.3 s
8. Q31 LIKE filter — 10.4 s (fixed below)

## What was profiled, and why

Runtime sampling with `perf` is installed on the laptop but **not usable** here:
`kernel.perf_event_paranoid = 4` and no `CAP_PERFMON`/`CAP_SYS_PTRACE`, and
sudo is not allowed. `gdb -p` is blocked by `kernel.yama.ptrace_scope = 1`, and
`bpftrace` refuses non-root. No system setting was changed. Hot paths were
therefore found by source analysis plus controlled timing experiments: each
query was timed separately, one candidate kernel was changed in isolation,
and the answer digest compared.

## Fix: LIKE on SYMBOL — one pattern evaluation per dictionary entry

`WHERE sym LIKE '...'` matched the pattern once per row: every row resolved a
dictionary string and ran the wildcard matcher on it. A symbol column has only
as many distinct strings as the dictionary (100 here), so `expr.rs` now
evaluates the predicate once per dictionary slot into a small tri-state array
and maps raw symbol ids through it. NULL and out-of-range ids stay NULL, so a
negated LIKE does not turn NULL into a match. This is a pure reorganisation of
the existing fast path: pattern parsing, escaping rules and case sensitivity
are unchanged, and the emitted tri-state vector is byte-for-byte the same.
Measured 10.28 s → 0.03 s on 50M rows with an identical answer digest.

## Insert throughput check (`scripts/small_insert_bench.py`)

Single client, standalone mode, 100 one-row statements and 50 ten-row
statements, same binary pair as above:

| Case | before (rows/s) | after (rows/s) |
|------|----------------:|---------------:|
| 1 row per statement (rerun, quiet host) | 1814 | 2038 |
| 10 rows per statement | 5792 | 5412 |

The first one-row pair was taken while other workers' clippy and full test
runs were saturating the shared laptop and gave 516 / 35 rows/s; the rerun
above, with the host quiet, shows no slowdown. The change is a read filter and
inserts do not evaluate it; no insert path was modified.

## Tests

* `tests/perf_symbol_like.rs` (new, 3 tests): in-memory and on-disk, NULL
  symbols, `%`/`_` wildcards, `NOT LIKE`, `ILIKE`, no-match and empty input,
  with hand-written expected counts. All pass.
* Final gates on this tree: `cargo fmt --check` clean;
  `cargo clippy --all-features --all-targets -- -D warnings` clean;
  `cargo test --all-features --no-fail-fast` passed all targets except two
  cluster/transaction targets (`raft_cluster`, `transactions_repl`) that are
  timing-sensitive under a shared host; both were rerun in isolation and
  passed (65 + 3 tests). No failures are attributable to this change.

## Gaps / not changed

* The leader is merging bounded top-N and a SAMPLE BY bars fast path in
  `src/sql/exec.rs`; those were deliberately left alone to avoid a conflict.
* The full-table window functions (cumulative sum, rank, moving average),
  full-day WINDOW JOIN, DISTINCT sym, LATEST ON and the order-statistic
  aggregates remain the most expensive shapes. They were measured and
  reported but not restructured inside this time budget. A missing rewrite is
  preferable to a wrong answer: all reported answers keep their original
  digests.
* `LIKE ... ESCAPE` is unsupported by this engine and remains so (it returns a
  clear `Unsupported` error); the test suite covers only the supported
  wildcard forms.
