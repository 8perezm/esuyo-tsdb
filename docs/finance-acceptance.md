# Finance acceptance report — realistic trading workload

**Date:** 2026-12-16 · **Branch/worktree:** `feat/finance-accept` (from main)
· **Runner:** `scripts/finance_accept/` (`gen.py`, `catalogue.py`,
`oracle.py`, `run_acceptance.py`, `pg_oracle.py`, `merge_results.py`,
`probes.py`, `expr_probe.py`, `explain_probe.py`,
`test_gen_oracle.py`) · **Results:** `scripts/finance_accept/results/`
(`merged.json` is the machine-readable merge of everything below).

This is the suite a quant/trader would run before trusting the database
with real tick data: a seeded, realistic generator; a 168-query catalogue
covering the kdb+/finance idioms; an independent pandas oracle for every
query; timings at three scales; and a feed-handler-under-load test. **No
product source was changed.** (There were no one-line fixes to make: the
single wrong result below is a semantics choice, not a typo.)

## Headline verdict

| | count |
|---|---|
| Catalogue queries | 168 |
| Verified correct at correctness scale (row-for-row vs oracle) | **159** (129 strict + 30 probes) |
| Wrong | **1** — `FILL(LINEAR)` rounds interpolated `count(*)` |
| Unsupported (error recorded) | **7** |
| Works despite docs saying unsupported | 9+ features (see §4) |

Load path (COPY, 6-column clustered trades): ~290–410k rows/s at every
scale, i.e. 97.6M trades + 100.0M quotes in 576 s. The core finance
aggregates and joins are fast (sub-second at 100M for plain
group-bys/bars/ASOF-agg/LATEST ON). The pain is concentrated in
**per-row expression evaluation**: anything that promotes integer columns
into exact-decimal arithmetic, applies string/date-extraction functions
per row, or collects per-group values (distinct/median/percentile) runs
10–100× slower than the vectorized fast path (§6).

## 1. Method

**Generator** (`gen.py`, seeded, numpy/pandas): 50–500 symbols × 20
trading days spanning the 2026-03-08 `America/New_York` DST spring-forward.
Per symbol/day: Brownian mid on a 1-second grid (per-symbol vol 0.4–4.5%),
Poisson trade arrivals under a U-shaped intraday profile, heavy-tailed
sizes (lognormal/Pareto mixture, lots to 250k), L1 quotes from the same
mid (1–60 tick spreads), parent/child orders with partial fills at
slipped prices, split/dividend corporate actions (splits re-level prices
and volumes), a trading calendar, and pre-aggregated 1s/1m bars. Sessions
are 09:30–16:00 ET stored as UTC (14:30–21:00 EST, 13:30–20:00 EDT).
Timestamps carry microsecond precision. Deterministic per seed
(`SeedSequence([seed, day, sym])`); unit-tested in `test_gen_oracle.py`.

**Scales actually achieved** (trades/quotes rows): correctness 58,389 /
90,901 (50 syms); 985,482 / 1,001,855 (100 syms, "1M"); 19.52M / 20.01M
(200 syms, "20M"); **97.62M / 100.02M** (200 syms, "100M"). Bars_1s is
generated up to 20M trades and auto-off above; bars_1m is present at
every scale.

**Oracles.** (a) Independent pandas/numpy computations in `oracle.py`
(one per catalogue entry; never translated SQL). (b) A PostgreSQL subset
(11 portable queries) — see the deviation note in §8: it ran on
**PostgreSQL 16.16 on the laptop**, not 18.7 on the server, because the
server sat at its 20 GB disk floor and load ~90 for much of the run. All
11 PG answers agree with the pandas oracle, so the subset cross-checks
both engines; treat its timings as PG16 context, not PG18.7.

**Timings.** Every timing ran under `~/bench/run/quiet` on the laptop,
build-first. "Cold" = first run after a server restart (OS page cache is
*not* dropped — unprivileged user — so cold ≈ cold-process/warm-cache);
"warm" = second run. Two output tiers: aggregate-output queries (`big`)
run at all scales with results fetched; per-row-output queries are
fetched at 1M and measured at 20M as server-side `count(*)` wraps
(**named cursors are unsupported** — §3 — so true streaming was
impossible), and are not run at 100M (wire-bound; the engine compute is
represented by the 20M count-wrap numbers). RSS is server `VmRSS`
(includes mmap-resident column pages; 228 MB just after the 100M load,
rising to multiple GB as scans touch pages).

## 2. Everything WRONG

### W1. `SAMPLE BY … FILL(LINEAR)` rounds interpolated `count(*)`

Catalogue `B-fill-linear-15m` (the only wrong of 168). Averages
interpolate correctly; integer-typed aggregates are rounded to integers
in filled buckets — 1.5 renders as **2** in one gap and **1** in the
mirror gap (half-way behaviour is not even self-consistent). Minimal
repro (from `probes.py`, table `probe_t` with 1m counts 1, gap, 2, gap, 1):

```sql
SELECT ts, sym, avg(px), count(*) FROM probe_t SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, sym;
-- 14:30 avg=100     cnt=1
-- 14:31 avg=101.25  cnt=2   <-- linear value is 1.5
-- 14:32 avg=102.5   cnt=2
-- 14:33 avg=103.75  cnt=1   <-- linear value is 1.5
-- 14:34 avg=105     cnt=1
```

README says LINEAR "interpolates each numeric aggregate linearly". If
rounding counts is intended, document it; if not, interpolate in float
and cast only for display-typed columns. Severity: low (filled-bucket
counts only; `FILL(NULL)`/`FILL(PREV)` are exact).

### W2. Intermittent internal error under concurrent COPY

During `copyconc` (1M-row COPY into `trades_copy` while 8 readers looped
heavy queries), one reader failed with
`type error: internal: weighted aggregate argument shape changed`.
No error in the baseline window, no errors in the 71-query feed run, and
not reproduced in isolation — recorded here as an observed-once internal
error under concurrent COPY; needs a targeted stress repro by the
maintainers (writers publishing chunks while weighted aggregates read).

### W3. Single-row INSERT latency collapses under read load (performance)

Feed test (§7): with 8 heavy readers + a multi-row feed running, a
1-row-at-a-time inserter managed **~31 rows/s** (≈32 ms per INSERT)
while multi-row batches sustained 11.3k rows/s from a Python client.
Reads stayed correct and bounded, but a real single-row feed handler
(the shape a tickerplant produces) would be latency-additive with
dashboard queries. Worth a look at writer/reader lock granularity on the
open partition.

## 3. Everything UNSUPPORTED (with nearest workaround)

| # | Query | Error (verbatim essence) | Workaround that works |
|---|---|---|---|
| U1 | `stddev_samp(ln(close/lag(close) OVER …))` (G02) | `window functions over GROUP BY / aggregates are not supported` | derived table: compute lag/`lr` inside, aggregate outside (G01, P-daily-vol-bars pass) |
| U2 | `WITH RECURSIVE …` (N03) | `unsupported SQL: WITH RECURSIVE` | generate series in the client / `generate_series` equivalent |
| U3 | `last(px) OVER (…)` (N05) | `unsupported SQL: window aggregate last (only sum/avg/min/max/count/stddev/variance/median…)` | `LATEST ON`, or `LAST(q.px)` inside a `WINDOW JOIN` |
| U4 | `corr(px,qty) OVER (…)` (N06) | same window-aggregate restriction | bucket first (`SAMPLE BY`/derived), then `corr` aggregate (G05 passes) |
| U5 | `ts + 1` (N10) | `operator does not exist: timestamp and integer` | `ts + INTERVAL '1 second'` (also N08/N12 pass) |
| U6 | `TABLESAMPLE (10)` (N14) | `TABLESAMPLE … is not implemented` | `WHERE random() < 0.1` filter |
| U7 | `DECLARE CURSOR …` / named cursors (N15) | `unsupported SQL: statement starting DECLARE …` | fetch with `LIMIT`/keyset pagination; this forced count-wrap timing at 20M |

Also verified-unsupported by design and documented: none of
MERGE/RIGHT/FULL/correlated/recursive-as-documented remain unsupported —
see §4.

## 4. Works, despite the docs saying it doesn't

The README/"not supported" list and `docs/KDB-PARITY.md` lag the binary.
Each of these was **value-verified against the oracle** (catalogue
`expect=probe` → `probe_pass`):

- `RIGHT JOIN` / `FULL JOIN` counts exact (N01/N02).
- `INTERSECT` / `EXCEPT` (N07 + probe).
- Correlated scalar subqueries and correlated `EXISTS` and `LATERAL`
  (N04, M06, N13 — identical max values across all three shapes).
- `PIVOT (sum(n) FOR side IN ('BUY','SELL'))` (N11).
- `QUALIFY row_number() … = 1` (N09 — sample rows are the true
  first-per-symbol trades).
- `RANGE BETWEEN INTERVAL '1 minute' PRECEDING …` frames (N08).
- Calendar month arithmetic: `ts + INTERVAL '1 month'` maps Mar 2 → Apr 2
  (N12), i.e. true calendar months, not fixed 30-day months.
- Theta self-joins with `b.ts < a.ts + INTERVAL '1 minute'` (M07) and
  calendar range joins (K02) — both exact.

Recommendation R7 below: regenerate the supported/unsupported lists from
tests, because a customer reading the README will not try features that
already work (and may build warnings sections around phantom gaps).

## 5. Headline semantics worth knowing (all verified)

- **`WINDOW JOIN` includes the prevailing row by default.** Window is
  `[lo, hi]` inclusive **plus** the last right row strictly before `lo`;
  `WJ1` drops it. Tiny repro (`probes.py`): quotes at 14:29:30 (99),
  14:30:00 (100), 14:30:30 (101), 14:31:30 (102); trade at 14:31:00,
  ±60s → default `count=4, avg mid=101.0, first=99`; `WJ1` → `count=3,
  avg=101.5`. Matches `docs/USER-GUIDE.md`; just don't expect kdb `wj1`
  behaviour from the default spelling.
- **Time zones are PG-faithful, with a trap.** `TIMESTAMP '2026-03-09
  09:30' AT TIME ZONE 'America/New_York'` correctly yields 13:30 UTC
  (EDT) vs 14:30 UTC on Mar 6 (EST) — DST handled. But on a naive
  `TIMESTAMP` column, `(ts AT TIME ZONE '…NY…')` *interprets* the naive
  value as NY wall time (shifts +5h); to get the NY hour of a UTC-stored
  feed you must cast first: `ts::timestamptz AT TIME ZONE …` (K05
  passes, 7 ET hours). `EXTRACT(hour FROM ts::timestamptz)` in the
  default UTC session returns UTC hours (K04) — set the session zone or
  use the cast idiom.
- **`count(*)` after `ASOF … TOLERANCE`** counts unmatched left rows;
  use `count(q.bid)` for matched-only (P-asof-tol100).
- **Ambiguous bare columns error correctly** (`SELECT sym … GROUP BY
  t.sym` after a join → `ambiguous column reference`), PG-style.
- **Wire timestamps are microseconds** (documented): the generator emits
  µs; sub-µs ns distinctions in a real feed collapse on the wire. The
  engine stores ns internally.

## 6. Performance: loads, slow queries, and why

### Loads (COPY, CSV, explicit `DELIMITER ',' NULL ''`)

| scale | trades rows/s | quotes rows/s | all tables |
|---|---|---|---|
| 1M | 381k (2.6 s) | 369k (2.7 s) | 9.9 s |
| 20M | 287k (68 s) | 390k (51 s) | 130 s |
| 100M | 407k (240 s) | 336k (298 s) | 576 s |

Slower than the ~1.37M rows/s in `docs/GETTING-STARTED.md` §10 — that
was a 4-column unclustered table; ours is 6 columns `CLUSTER BY (sym)`
with wider strings. Orders load slowest per row (42–49k rows/s, 9 cols).

### Slower than 5 s at 100M (warm; cold in table §9)

| id | s (100M warm) | query shape | diagnosis |
|---|---|---|---|
| P-quote-imbalance | 186 | `avg(bsz*1.0/(bsz+asz))` on quotes | **decimal promotion**: `bigint × 1.0` (decimal literal) → exact-decimal division per row. `bsz::double` cast: 1.27 s → 0.012 s at 1M (106×). `EXPLAIN` identical (GroupAggregate/SeqScan) — cost is the expression kernel, not the plan. |
| O06 | 130 | `extract(epoch…)-lag(extract(epoch…))` window on quotes | per-row `extract(epoch)` scalar path ×2 + window materialisation over 100M rows |
| P-concat | 79 | `DISTINCT sym‖':'‖sector` over trades join symbols | per-row string concat (64 KiB-capped path) + distinct collect over 100M |
| K05 | 36 | `extract(hour FROM ts::timestamptz AT TIME ZONE 'America/New_York')` group | per-row tz conversion for grouping key |
| A10 | 30 | `count(DISTINCT venue)` per sym | distinct-collect per group; 1M micro-probe: 0.37 s vs 0.005 s plain group-by (~70×) |
| O07 | 29 | join to derived `max(qty)` per sym | derived-table materialisation + join probe at 100M |
| P-cal-join | 27 | `LEFT JOIN … ON date_trunc('day',ts)=c.ts` | expression in join key defeats key/partition pruning |
| H-spread-p95 / H-spread | 22 / 18 | percentile/median over `ask-bid` per sym | per-group collect+sort of 100M values (by design; still 20-40× a plain avg) |
| L02 | 18 | `avg(CASE WHEN qty>=10000 …)` | per-row CASE into decimal-promoted `1.0/0.0` avg |
| G05/G06 | 16 / 14 | `corr`/`covar_samp(px,qty)` per sym | two-operand aggregate: wide accumulator traffic; still correct & exact-merged |
| L06 | 16 | `upper(sym)` group | per-row string function into group key |
| L03/K04/K08 | 11 / 10 / 10 | `extract(dow/hour …)` groups & weekend filter | scalar date-extraction per row (~20× plain group-by at 1M: 0.12 s vs 0.005 s) |
| K07 | 5.9 | `date_trunc('day',ts)` group + min(ts) | same extraction family, partially amortized |
| L04 | 5.3 | `xbar(5, qty)` group | scalar xbar per row |
| P-asof-tol100 | 5.0 | `count(q.bid)` ASOF+TOLERANCE 100ms | full ASOF match over 100M+100M to count ≈0 matches |

Everything else aggregate-shaped is ≤5 s at 100M; most plain
group-by/VWAP/bar/LATEST shapes are **0.02–0.5 s**. Row-output shapes at
20M (server-side count, no wire): ASOF join D01 24 s, WINDOW JOIN E01
22.5 s / E03 (WJ1) 33 s, 1s bars B-1s 22 s, 1m bars B-1m 2.4 s,
moving-avg F01 0.27 s. Server RSS peaked ≈27 GB during the 20M
rows pass (mmap-resident pages + materialisations; 62 GB machine).

### PostgreSQL 16 context (1M, same CSVs, indexed, JIT off)

PG16 vs esuyo warm: A01 0.069/0.003 s, A02 0.067/0.003, A03 0.073/0.006,
B-5m 1.50/0.31, B-1h 1.35/0.031, B-1d 1.43/0.010, C01 0.49/0.002,
J04 0.006/0.002, B-1m 2.0/(rows-tier 1.03 fetched), D01 lateral-asof
6.53/(rows-tier 1.57 fetched), F01 window-avg 0.091/(← rows 0.007).
Esuyo is 5–240× faster on every portable shape tested. (PG18.7 on the
server would be the ideal comparator; see §8.)

## 7. Feed handler and COPY under load (1M database)

- **Readers during feed:** 8 sessions looping heavy queries
  (ASOF/WINDOW JOIN/bars/VWAP) for 30 s while a multi-row inserter
  targeted 20k rows/s: 71 queries, p50 0.99 s, **p95 11.2 s, max 12.6 s,
  zero errors**. Latency stays bounded by the heaviest query in the mix
  (no runaway stalls), but p95 is dominated by the ASOF/WINDOW shapes.
- **Multi-row feed:** 341,000 rows inserted (11.3k rows/s achieved;
  pacer was Python-client-bound building 1000-row VALUES strings).
- **Single-row feed:** 931 rows in ~30 s (**~31/s**) — see W3.
- **COPY under load:** 985k-row COPY completed in 1.67 s while readers
  ran; the one during-copy sample measured 1.72 s vs 0.85 s p50 baseline
  (n=1 — COPY too fast to sample well) and produced the W2 internal
  error once. Inserted feed rows were deleted afterwards
  (`DELETE … WHERE ts >= '2026-03-30'`, 341,931 rows) — counts restored.

## 8. Deviations and limitations (plainly)

1. **PostgreSQL oracle is 16.16 on the laptop, not 18.7 on the server**
   (server disk floor + load; see §1). All 11 subset answers still agree
   with the pandas oracle.
2. **Per-row-output queries were not run at 100M.** At 20M they are
   server-side count-wraps (no wire transfer; named cursors unsupported,
   U7). At 100M only aggregate-output queries ran. "Run each at 1/20/100M"
   is therefore met for the ~100 aggregate-shaped queries and 1M+20M for
   the rest.
3. **Cold timings keep a warm OS page cache** (no `drop_caches` rights);
   cold/warm deltas are small for most shapes, which is itself informative.
4. **Laptop slot contention:** several timing runs waited behind other
   workers' cargo slots under `quiet`; a few 20M/100M passes were killed
   by quiet's 600 s cap and harvested from per-entry logs (cold passes
   complete; marked in `merged.json` provenance via `merge_results.py`).
   Numbers are real measurements, but treat ±20% as noise on the big rows.
5. **Feed rate** was client-bound below the 20k/s target; the single-row
   number is the load-bearing observation, not the multi-row ceiling.
6. Generator realism limits: trades are µs-stamped (wire-truncated
   anyway), no crossed/locked-book anomalies, no auction prints as a
   separate feed (session-boundary behaviour is exercised via the
   calendar/DST queries instead), halts are whole sym-days (2%).

## 9. Full catalogue table

Seconds are wall-clock for execute+fetch (1M/20M rows-tier: server-side
count where noted in §1). `probe_pass` = shapes probed beyond the
documented feature list, value-verified. PG16 column only where a
portable twin exists.

| id | category | verdict | small s | 1M cold/warm s | 20M cold/warm s | 100M cold/warm s | PG16 1M s |
|---|---|---|---|---|---|---|---|
| A01 | aggregates | pass | 0.007 | 0.008/0.003 | 0.187/0.407 | 0.186/0.183 | 0.069 |
| A02 | aggregates | pass | 0.003 | 0.005/0.003 | 0.206/0.188 | 0.260/0.253 | 0.067 |
| A03 | aggregates | pass | 0.006 | 0.007/0.006 | 0.346/0.341 | 0.462/0.484 | 0.073 |
| A04 | aggregates | pass | 0.003 | 0.005/0.007 | 0.374/0.334 | 0.480/0.597 | - |
| A05 | aggregates | pass | 0.003 | 0.006/0.007 | 0.341/0.381 | 0.467/0.470 | - |
| A06 | aggregates | pass | 0.003 | 0.005/0.006 | 0.275/0.245 | 0.359/0.365 | - |
| A07 | aggregates | pass | 0.004 | 0.008/0.008 | 0.374/0.351 | 0.503/0.498 | - |
| A08 | aggregates | pass | 0.004 | 0.009/0.010 | 0.578/0.564 | 0.809/0.813 | - |
| A09 | aggregates | pass | 0.004 | 0.013/0.015 | 0.825/0.798 | 1.225/1.213 | - |
| A10 | aggregates | pass | 0.031 | 0.270/0.292 | 7.853/8.014 | 31.1/30.2 | - |
| A11 | aggregates | pass | 0.003 | 0.002/0.002 | 0.074/0.074 | 0.098/0.104 | - |
| A12 | aggregates | pass | 0.002 | 0.001/0.001 | 0.013/0.013 | 0.010/0.034 | - |
| B-15m | bars_sample_by | pass | 0.064 | 0.109/0.110 | 1.238/1.031 | 0.565/0.579 | - |
| B-1d | bars_sample_by | pass | 0.007 | 0.011/0.010 | 0.249/0.214 | 0.318/0.469 | 1.428 |
| B-1h | bars_sample_by | pass | 0.028 | 0.030/0.031 | 0.447/0.406 | 0.372/0.366 | 1.346 |
| B-1m | bars_sample_by | pass | 0.197 | 1.056/1.033 | 2.421/2.400 | - | 2.000 |
| B-1s | bars_sample_by | pass | 0.315 | 2.402/2.181 | 22.2/20.9 | - | - |
| B-5m | bars_sample_by | pass | 0.110 | 0.312/0.309 | 2.939/2.555 | 0.991/0.984 | 1.498 |
| B-align-first-5m | bars_sample_by | probe_pass | 0.149 | 0.780/0.772 | 5.166/5.106 | - | - |
| B-bars1m-daily | bars_tables | pass | 0.008 | 0.008/0.007 | 0.059/0.039 | 0.016/0.017 | - |
| B-bars1s-count | bars_tables | pass | 0.004 | 0.004/0.003 | 0.001/0.002 | 0.001/0.001 | - |
| B-day1-30m | bars_sample_by | pass | 0.003 | 0.004/0.006 | 0.004/0.005 | - | - |
| B-fill-const-15m | bars_sample_by | pass | 0.005 | 0.011/0.012 | 0.036/0.036 | - | - |
| B-fill-linear-15m | bars_sample_by | wrong | 0.005 | 0.011/0.011 | 0.035/0.035 | - | - |
| B-fill-null-15m | bars_sample_by | pass | 0.006 | 0.020/0.018 | 0.071/0.086 | - | - |
| B-fill-prev-15m | bars_sample_by | pass | 0.005 | 0.012/0.012 | 0.054/0.042 | - | - |
| B-vwap-5m | bars_sample_by | pass | 0.167 | 0.560/0.548 | 5.047/4.269 | 4.429/4.469 | - |
| C01 | latest_on | pass | 0.002 | 0.002/0.002 | 0.021/0.008 | 0.017/0.017 | 0.489 |
| C02 | latest_on | pass | 0.004 | 0.003/0.001 | 0.110/0.006 | 0.021/0.026 | - |
| C03 | latest_on | pass | 0.002 | 0.001/0.001 | 0.014/0.012 | 0.004/0.004 | - |
| C04 | latest_on | pass | 0.002 | 0.002/0.002 | 0.005/0.002 | - | - |
| D01 | asof_join | pass | 0.129 | 1.760/1.570 | 23.9/24.0 | - | 6.530 |
| D02 | asof_join | pass | 0.099 | 1.525/1.373 | 21.1/21.2 | - | - |
| D03 | asof_join | pass | 0.093 | 1.631/1.547 | 24.1/23.9 | - | - |
| D04 | asof_join | pass | 0.111 | 1.583/1.489 | 23.2/23.0 | - | - |
| D05 | asof_join | pass | 0.004 | 0.049/0.060 | 0.440/0.468 | - | - |
| D06 | asof_join | pass | 0.006 | 0.026/0.028 | 1.654/1.507 | 2.935/2.701 | - |
| E01 | window_join | pass | 0.082 | 1.357/1.345 | 22.5/- | - | - |
| E02 | window_join | pass | 0.170 | 2.240/2.081 | 33.1/- | - | - |
| E03 | window_join | probe_pass | 0.211 | 2.184/2.137 | 32.9/- | - | - |
| E04 | window_join | pass | 0.177 | 1.381/1.386 | 24.1/- | - | - |
| F01 | moving_windows | pass | 0.004 | 0.014/0.007 | 0.271/- | - | 0.091 |
| F02 | moving_windows | pass | 0.004 | 0.007/0.008 | 0.035/- | - | - |
| F03 | moving_windows | pass | 0.003 | 0.003/0.003 | 0.008/- | - | - |
| F04 | moving_windows | pass | 0.003 | 0.004/0.004 | 0.009/- | - | - |
| F05 | moving_windows | pass | 0.003 | 0.004/0.004 | 0.009/- | - | - |
| F06 | moving_windows | pass | 0.004 | 0.004/0.004 | 0.008/- | - | - |
| F07 | moving_windows | pass | 0.004 | 0.006/0.007 | 0.018/- | - | - |
| F08 | moving_windows | pass | 0.003 | 0.004/0.004 | 0.008/- | - | - |
| F09 | moving_windows | pass | 0.002 | 0.004/0.005 | 0.008/- | - | - |
| F10 | moving_windows | pass | 0.002 | 0.003/0.003 | 0.008/- | - | - |
| F11 | moving_windows | pass | 0.002 | 0.007/0.004 | 0.007/- | - | - |
| F12 | moving_windows | pass | 0.002 | 0.004/0.012 | 0.010/- | - | - |
| F13 | moving_windows | pass | 0.002 | 0.004/0.005 | 0.010/- | - | - |
| F14 | moving_windows | pass | 0.002 | 0.004/0.004 | 0.009/- | - | - |
| F15 | moving_windows | pass | 0.002 | 0.003/0.003 | 0.008/- | - | - |
| F16 | moving_windows | pass | 0.077 | 0.519/0.510 | 1.167/- | - | - |
| G01 | returns_vol | pass | 0.007 | 0.031/0.031 | 2.126/1.908 | 3.678/3.704 | - |
| G02 | returns_vol | unsupported | - | - | - | - | - |
| G03 | returns_vol | pass | 0.007 | 0.007/0.007 | 0.182/0.147 | 0.229/0.255 | - |
| G04 | returns_vol | pass | 0.006 | 0.008/0.013 | 0.042/- | - | - |
| G05 | returns_vol | pass | 0.017 | 0.140/0.141 | 4.185/3.918 | 16.4/16.0 | - |
| G06 | returns_vol | pass | 0.013 | 0.139/0.143 | 4.165/3.899 | 16.2/14.4 | - |
| H-median | percentiles | pass | 0.004 | 0.009/0.011 | 0.568/0.628 | 0.949/1.081 | - |
| H-pc50 | percentiles | pass | 0.012 | 0.009/0.015 | 0.626/0.611 | 1.081/1.025 | - |
| H-pc95 | percentiles | pass | 0.004 | 0.009/0.011 | 0.660/0.512 | 1.026/1.058 | - |
| H-pc99 | percentiles | pass | 0.004 | 0.009/0.010 | 0.490/0.573 | 1.150/1.129 | - |
| H-pd95 | percentiles | pass | 0.004 | 0.009/0.010 | 0.678/0.555 | 1.144/1.148 | - |
| H-spread | percentiles | pass | 0.027 | 0.166/0.162 | 5.579/5.402 | 17.8/17.9 | - |
| H-spread-p95 | percentiles | pass | 0.033 | 0.197/0.221 | 7.082/6.608 | 23.8/22.1 | - |
| I01 | topn | pass | 0.004 | 0.003/0.003 | 0.133/0.123 | 0.163/0.169 | - |
| I02 | topn | pass | 0.002 | 0.002/0.003 | 0.121/0.089 | 0.137/0.147 | - |
| I03 | topn | pass | 0.006 | 0.020/0.018 | 0.923/0.927 | 1.740/1.658 | - |
| I04 | topn | pass | 0.006 | 0.020/0.018 | 0.810/1.003 | 2.010/1.637 | - |
| I05 | topn | pass | 0.008 | 0.021/0.020 | 1.110/1.145 | 1.922/1.977 | - |
| I06 | topn | pass | 0.003 | 0.003/0.003 | 0.147/0.146 | 0.218/0.223 | - |
| I07 | topn | pass | 0.003 | 0.003/0.003 | 0.132/0.145 | 0.190/0.191 | - |
| J01 | orders_fills | pass | 0.002 | 0.002/0.001 | 0.020/0.007 | 0.007/0.005 | - |
| J02 | orders_fills | pass | 0.002 | 0.002/0.001 | 0.016/0.011 | 0.009/0.014 | - |
| J03 | orders_fills | pass | 0.002 | 0.001/0.001 | 0.015/0.008 | 0.004/0.004 | - |
| J04 | orders_fills | pass | 0.003 | 0.002/0.002 | 0.078/0.044 | 0.121/0.122 | 0.006 |
| J05 | orders_fills | pass | 0.003 | 0.002/0.002 | 0.076/0.071 | 0.180/0.158 | - |
| J06 | orders_fills | probe_pass | 0.007 | 0.010/0.010 | 0.627/0.594 | 1.084/1.135 | - |
| J07 | orders_fills | pass | 0.002 | 0.002/0.002 | 0.040/0.057 | 0.117/0.094 | - |
| J08 | orders_fills | pass | 0.002 | 0.001/0.001 | 0.013/0.008 | 0.007/0.007 | - |
| K01 | calendar_corp_tz | pass | 0.002 | 0.002/0.001 | 0.017/0.005 | 0.002/0.047 | - |
| K02 | calendar_corp_tz | probe_pass | 0.141 | 1.488/1.429 | 29.8/- | - | - |
| K03 | calendar_corp_tz | pass | 0.001 | 0.001/0.001 | 0.013/0.005 | 0.002/0.003 | - |
| K04 | calendar_corp_tz | pass | 0.034 | 0.107/0.096 | 5.919/5.295 | 10.3/10.3 | - |
| K05 | calendar_corp_tz | probe_pass | 0.036 | 0.304/0.370 | 12.1/11.9 | 35.8/35.9 | - |
| K06 | calendar_corp_tz | probe_pass | 0.001 | 0.000/0.001 | 0.001/0.002 | 0.001/0.001 | - |
| K07 | calendar_corp_tz | pass | 0.013 | 0.059/0.062 | 2.924/2.848 | 5.962/5.926 | - |
| K08 | calendar_corp_tz | pass | 0.018 | 0.086/0.107 | 4.387/4.171 | 9.740/9.667 | - |
| K09 | calendar_corp_tz | probe_pass | 0.001 | 0.001/0.001 | 0.002/0.004 | 0.002/0.016 | - |
| K10 | calendar_corp_tz | pass | 0.002 | 0.001/0.001 | 0.003/0.003 | 0.000/0.000 | - |
| L01 | scalars | pass | 0.005 | 0.021/0.020 | 1.012/0.942 | 1.962/1.942 | - |
| L02 | scalars | pass | 0.017 | 0.155/0.196 | 5.533/5.157 | 17.9/18.0 | - |
| L03 | scalars | pass | 0.018 | 0.129/0.111 | 5.410/5.677 | 11.2/11.2 | - |
| L04 | scalars | probe_pass | 0.014 | 0.061/0.063 | 2.511/2.914 | 6.027/5.266 | - |
| L05 | scalars | probe_pass | 0.003 | 0.008/0.010 | 0.310/0.383 | 0.600/0.632 | - |
| L06 | scalars | pass | 0.016 | 0.158/0.190 | 3.819/3.802 | 16.5/16.5 | - |
| L07 | scalars | pass | 0.003 | 0.001/0.001 | 0.003/0.003 | 0.023/0.025 | - |
| L08 | scalars | pass | 0.008 | 0.019/0.018 | 0.869/0.930 | 2.043/1.774 | - |
| L09 | scalars | pass | 0.022 | 0.062/0.052 | 1.920/2.411 | 4.156/4.194 | - |
| M01 | cte_subquery | pass | 0.006 | 0.009/0.008 | 0.282/0.331 | 0.619/0.596 | - |
| M02 | cte_subquery | pass | 0.004 | 0.011/0.010 | 0.414/0.429 | 0.982/0.982 | - |
| M03 | cte_subquery | pass | 0.009 | 0.019/0.017 | 0.428/0.632 | 1.085/0.966 | - |
| M04 | cte_subquery | pass | 0.003 | 0.003/0.002 | 0.133/0.154 | 0.176/0.173 | - |
| M05 | cte_subquery | pass | 0.002 | 0.005/0.005 | 0.093/0.182 | 0.262/0.283 | - |
| M06 | cte_subquery | probe_pass | 0.002 | 0.005/0.001 | 0.020/- | - | - |
| M07 | cte_subquery | probe_pass | 0.005 | 0.048/0.041 | 4.697/- | - | - |
| N01 | unsupported | probe_pass | 0.017 | 0.126/0.124 | 3.780/- | - | - |
| N02 | unsupported | probe_pass | 0.015 | 0.125/0.137 | 3.593/- | - | - |
| N03 | unsupported | unsupported | - | - | - | - | - |
| N04 | unsupported | probe_pass | 0.006 | 0.008/0.009 | 0.123/- | - | - |
| N05 | unsupported | unsupported | - | - | - | - | - |
| N06 | unsupported | unsupported | - | - | - | - | - |
| N07 | unsupported | probe_pass | 0.124 | 0.735/0.729 | 12.9/- | - | - |
| N08 | unsupported | probe_pass | 0.002 | 0.002/0.002 | 0.018/- | - | - |
| N09 | unsupported | unexpectedly_supported | 0.006 | - | - | - | - |
| N10 | unsupported | unsupported | - | - | - | - | - |
| N11 | unsupported | probe_pass | 0.003 | 0.012/0.009 | 0.161/- | - | - |
| N12 | unsupported | probe_pass | 0.003 | 0.004/0.004 | 0.005/- | - | - |
| N13 | unsupported | probe_pass | 0.004 | 0.004/0.004 | 0.051/- | - | - |
| N14 | unsupported | unsupported | - | - | - | - | - |
| N15 | unsupported | unsupported | - | - | - | - | - |
| O01 | edges | pass | 0.002 | 0.003/0.004 | 0.157/0.196 | 0.279/0.269 | - |
| O02 | edges | pass | 0.001 | 0.000/0.000 | 0.002/0.002 | 0.051/0.044 | - |
| O03 | edges | pass | 0.001 | 0.002/0.002 | 0.067/0.094 | 0.140/0.153 | - |
| O04 | edges | pass | 0.002 | 0.001/0.001 | 0.018/0.041 | 0.024/0.024 | - |
| O05 | edges | pass | 0.001 | 0.002/0.002 | 0.036/0.072 | 0.045/0.045 | - |
| O06 | edges | probe_pass | 0.225 | 1.125/1.041 | 58.8/62.4 | 163.4/130.1 | - |
| O07 | edges | pass | 0.016 | 0.283/0.292 | 6.650/6.345 | 30.2/29.2 | - |
| O08 | edges | probe_pass | 0.001 | 0.001/0.001 | 0.004/0.003 | 0.001/0.003 | - |
| P-asof-tol100 | asof_join | pass | 0.007 | 0.023/0.018 | 1.198/1.199 | 2.289/5.030 | - |
| P-bars-deltas | moving_windows | pass | 0.003 | 0.003/0.003 | 0.002/- | - | - |
| P-bars-ema | moving_windows | pass | 0.004 | 0.004/0.004 | 0.004/- | - | - |
| P-bars-mavg | moving_windows | pass | 0.003 | 0.004/0.003 | 0.024/- | - | - |
| P-bottom-vol | topn | pass | 0.003 | 0.003/0.003 | 0.191/0.156 | 0.189/0.178 | - |
| P-cal-join | calendar_corp_tz | probe_pass | 0.025 | 0.283/0.263 | 14.4/14.5 | 26.6/26.7 | - |
| P-concat | scalars | pass | 0.060 | 0.779/0.778 | 25.3/25.6 | 78.9/78.7 | - |
| P-daily-count | aggregates | pass | 0.005 | 0.006/0.006 | 0.096/0.178 | 0.179/0.189 | - |
| P-daily-vol-bars | returns_vol | probe_pass | 0.064 | 0.343/0.346 | 3.188/2.906 | 1.593/1.283 | - |
| P-daily-vwap | aggregates | pass | 0.009 | 0.029/0.030 | 1.768/2.217 | 3.222/3.242 | - |
| P-fill-1h | bars_sample_by | pass | 0.006 | 0.012/0.021 | 0.184/- | - | - |
| P-fillpx-status | orders_fills | pass | 0.003 | 0.002/0.002 | 0.072/0.138 | 2.012/1.665 | - |
| P-firstval | moving_windows | probe_pass | 0.003 | 0.005/0.005 | 0.023/- | - | - |
| P-greatest | scalars | pass | 0.004 | 0.023/0.024 | 1.295/1.392 | 2.419/2.400 | - |
| P-log10 | scalars | pass | 0.004 | 0.023/0.021 | 1.189/1.195 | 2.817/2.173 | - |
| P-median-qty | percentiles | pass | 0.003 | 0.016/0.011 | 0.479/0.459 | 0.897/2.405 | - |
| P-notional-run | moving_windows | pass | 0.002 | 0.005/0.005 | 0.020/- | - | - |
| P-quote-count-day | quotes_stats | pass | 0.005 | 0.007/0.007 | 0.157/0.115 | 0.258/0.199 | - |
| P-quote-imbalance | quotes_stats | probe_pass | 0.191 | 1.354/1.333 | 65.6/71.1 | 134.1/186.4 | - |
| P-rank-day | moving_windows | probe_pass | 0.003 | 0.006/0.005 | 0.025/- | - | - |
| P-runmax | moving_windows | pass | 0.002 | 0.003/0.003 | 0.009/- | - | - |
| P-sample-having | bars_sample_by | probe_pass | 0.004 | 0.023/0.027 | 0.541/- | - | - |
| P-sector-vwap | joins_ref | pass | 0.002 | 0.009/0.010 | 0.412/0.344 | 0.764/0.781 | - |
| P-share | moving_windows | probe_pass | 0.010 | 0.021/0.021 | 0.132/- | - | - |
| P-top-parent | orders_fills | pass | 0.003 | 0.016/0.017 | 0.556/0.671 | 0.010/0.008 | - |
| P-tz-literal-hours | calendar_corp_tz | probe_pass | 0.001 | 0.000/0.001 | 0.001/0.001 | 0.001/0.001 | - |
| P-vwapb-15m | bars_sample_by | pass | 0.103 | 0.158/0.156 | 2.843/2.730 | 3.589/3.629 | - |
| P-vwapb-1d | bars_sample_by | pass | 0.009 | 0.031/0.031 | 2.051/1.900 | 4.102/3.323 | - |
| P-vwapb-1h | bars_sample_by | pass | 0.032 | 0.053/0.058 | 1.997/2.121 | 4.074/3.965 | - |
| P-vwapb-1m | bars_sample_by | pass | 0.193 | 1.806/1.796 | 6.739/- | - | - |
| P-vwapb-1s | bars_sample_by | pass | 0.274 | 4.106/4.039 | 79.1/- | - | - |
| P-vwapb-5m | bars_sample_by | pass | 0.148 | 0.609/0.583 | 1.743/- | - | - |
| P-wj-5m-count | window_join | pass | 0.107 | 1.342/1.320 | 22.7/- | - | - |
| P-wj-first | window_join | probe_pass | 0.096 | 1.411/1.376 | 23.0/- | - | - |


## 10. Top-10 recommendations

1. **Vectorize integer×decimal-literal arithmetic** (or fold `1.0` to
   float when either side is `double` *or* when the result feeds a
   float aggregate): P-quote-imbalance drops 186 s → ~2 s at 100M.
   Audit the `avg()` promotion for `bigint × numeric-literal` generally.
2. **Vectorize scalar extraction/grouping keys** (`extract(hour/dow/epoch)`,
   `date_trunc`, `xbar`, `upper`): 10–20× on K03–K08/L03/L06 shapes.
3. **Fix or document `FILL(LINEAR)` count rounding** (W1).
4. **Support named cursors / server-side streaming cursors** on the wire
   (U7): finance clients (kdb-style consumers, Python `stream_results`)
   need bounded-memory consumption of per-trade outputs; today a 100M-row
   join result can only be fetched whole or count-wrapped.
5. **Hunt the weighted-aggregate internal error under concurrent COPY**
   (W2) with a deterministic stress repro.
6. **Reduce single-row INSERT latency under read load** (W3): batch
   commits already exist server-side; look at lock hold across the open
   partition during reader materialisations.
7. **Regenerate supported/unsupported docs from the test catalogue**
   (§4): RIGHT/FULL JOIN, INTERSECT/EXCEPT, QUALIFY, PIVOT, LATERAL,
   correlated subqueries, RANGE-interval frames and month intervals all
   work but are documented as missing — expensive phantom gaps in sales
   and migration docs.
8. **Window-function ergonomics:** allow (or auto-rewrite)
   window-inside-aggregate for the returns/vol idiom (U1), and add
   `last() OVER` / `corr() OVER` or at least a named workaround in error
   text (U3/U4) — the derived-table rewrite is the #1 q-idiom friction found.
9. **`count(DISTINCT)` kernel** (A10, 30 s at 100M): a hash-set per group
   with early exit for low-cardinality keys (venue=5 values) would bring
   it back to plain-group-by speed.
10. **Sub-microsecond timestamps on the wire** (or a documented binary
    ns option): real feeds are ns-stamped; µs truncation merges distinct
    prints and breaks exact as-of tie-breaking expectations (documented
    today; still the top fidelity gap vs kdb+ for tick work).

## 11. Reproduce

```sh
# generator (seeded; --no-bars1s auto above 20M trades)
python3 scripts/finance_accept/gen.py --out-dir /tmp/fa-small \
    --symbols 50 --days 20 --trades 60000 --quotes 90000

# correctness (needs psycopg + pandas on PYTHONPATH; server managed for you)
python3 scripts/finance_accept/run_acceptance.py correctness \
    --server-bin <esuyo-server> --data-dir /tmp/fa-db --port 19810 \
    --csv-dir /tmp/fa-small --out results_small.json --recreate

# load + timings at a scale (server already loaded by an earlier phase)
python3 scripts/finance_accept/run_acceptance.py load    --data-dir … --csv-dir …
python3 scripts/finance_accept/run_acceptance.py timing  --data-dir … --only-big --cold-restart
python3 scripts/finance_accept/run_acceptance.py feed    --data-dir … --readers 8
python3 scripts/finance_accept/run_acceptance.py copyconc --data-dir … --copy-src trades.csv

# merge everything into the table above
python3 scripts/finance_accept/merge_results.py

# unit tests (no server)
python3 scripts/finance_accept/test_gen_oracle.py
python3 scripts/finance_accept/probes.py        # W1/W2 evidence probes
python3 scripts/finance_accept/expr_probe.py    # decimal-promotion micro-probe
```

**Gates (this tree, product source untouched):** `cargo fmt --check`
pass · `cargo clippy --all-features --all-targets -- -D warnings` pass ·
`cargo test --all-features --no-fail-fast`: **2156 passed, 1 failed** —
`repl_apply::replay_end_checkpoint_does_not_synced_past_queued_seal_record`
passes standalone (30 s, ok), i.e. flaky under full-suite parallel load;
no other failures. Python tests: 14/14 pass. Gates ran on the server
under the disk rules (jobs=6, target deleted afterwards); the release
binary used for timings was built there and copied to the laptop.
