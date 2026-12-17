# Independent review of the differential-fuzz fixes (branch `review/fuzz-sql2`)

Date: 2026-12-16 (UTC). Reviewer model: Hy4. Scope: review only — no `src/` was edited.
All builds/tests ran on `miguel@192.168.5.40` (server) or `agent@192.168.5.56`
(laptop); PostgreSQL 18.7 oracle was started user-space on the server, loopback,
`--auth=trust`, port **19451**, esuyo probes on **19452**.

## 1. What was done

- Built the final tree's release `esuyo-server` (`cargo build --release --locked`)
  on the server and on the laptop.
- Re-ran the author's campaign with the **same generator and seeds 0–449**
  (mem+disk phases, binary every 7th, raw every 5th).
- Ran **300 brand-new seeds 450–749** the author never used.
- Wrote independent probe suites (`bench/probe_all.py`, `probe2.py`, `probe3.py`,
  transfers in `bench/`) covering H1–H7, every M/L fix, residuals, finance SQL,
  binary wire format, error precedence, and DST.
- Ran the three code gates on the final tree.
- Speed A/B on the laptop vs `~/bench/review-int14/esuyo-server` under
  `~/bench/run/quiet` (3 alternations, LIKE scan / 100k single-row INSERT /
  5M-row aggregate / window query).

## 2. Campaign results (final tree)

| Run | Queries | A | B | C | D | CRASH | OK | KNOWN | raw-only | binary-only |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| seeds 0–449 (author's seeds) | 44,775 | **737** | **203** | **0** | **17** | 0 | 35,225 | 8,910 | 17 | **0** |
| seeds 450–749 (new) | 29,829 | **481** | **144** | **0** | **5** | 0 | 23,471 | 5,933 | 5 | **0** |

Per-query rates are stable across the two sets (A 1.65% vs 1.61%, B 0.45% vs
0.48%). **No new class, no crash, no binary-format difference** in 74,604 query
pairs. The 450-seed result matches the author's §8 prediction (`A≈737 / B≈203`)
exactly; his reported before/after numbers are honest.

### Every remaining bucket, classified (450-seed run)

| Bucket | Occ. | Minimal repro (PG → esuyo) | Kind |
|---|---:|---|---|
| A `extension/mavg` | 525 | `SELECT id, mavg(f8,2) OVER w FROM t WINDOW w AS (ORDER BY id)` on ±Inf data → PG `nan`, ES `NULL` | **HIGH wrong answer** (residual 1) |
| A `window/win0/win1` | 100 | `avg(f8) OVER (ORDER BY ts,id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)` / `GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW` → PG `nan`, ES `NULL` | **HIGH wrong answer** (residual 1) |
| A `expr` real widening | 67 | `SELECT f4 + 0 FROM t` where `f4=0.1::real` → PG `0.1`, ES `0.10000000149011612` (and the mirror in `coalesce(f4,0.1)`) | wrong answer vs 1e-9 tolerance; same f32 bits (residual 4) |
| A `func/str` | 45 | `SELECT upper(s)` on `'CAFé ☃'` → PG `CAFé ☃`, ES `CAFÉ ☃` | wrong answer, documented Unicode deviation (residual 3) |
| B `error/dateoverflow` | 197 | `SELECT date '2262-04-11' + interval '10 days'` → PG `2262-04-21`, ES `22003 timestamp out of range` | wrong error (residual 2) |
| B `case`/`where` eagerness | 6 | `SELECT id FROM t WHERE i4 <> (i4 - 1)` over an `i4=INT_MIN` row → PG skips row, ES `22003` | wrong error; vector evaluator computes dead/overflowing arms (residual 6, broader than CASE) |
| C | 0 | — | — |
| D `agg` raw text | 12 | `avg(f8)` / `stddev(f8)` text `…73336` vs `…73333`, `…463245` vs `…463244` | formatting only (last ulp, residual 5) |
| D `expr/arith` | 3 | `abs(f8) * -0.0` text `0` vs `-0` | formatting/sign-of-zero only |
| D `expr/arithlit1` | 2 | `2.25e-06` vs `2.2500000000000005e-06` | formatting only (last ulp) |
| binary | 0 | — | — |

The 300 new seeds contained the same families only (mavg 350, window 61, real
widening ~27, Unicode 43, date overflow 136, eagerness 6, last-ulp D 5).

## 3. Independent adversarial probes (fresh, hand-written)

Comparison is NaN-aware with 1e-9 relative tolerance; SQLSTATE classes and type
OIDs were also compared. Full output is in `bench/probe_all3.out`, `probe2.out`,
`probe3.out` on the server.

### Verified fixed (all PASS)
- **H1** LIKE/ILIKE with `%`/`_` in every position, escaped `%`, `_`, `ILIKE`, `[!x]` — 12/12.
- **H2** `age()` across month ends, leap days, Jan31→Mar01, Feb29→Mar01, 2000 — 8/8.
- **H3 (±Inf)** `stddev_samp/pop`, `var_samp/pop` with `Infinity` → `nan` — 4/4.
- **H4** sliding-window `avg` after an `Inf` exits the frame — PASS.
- **H5** `ARRAY||ARRAY`, `ARRAY||elem`, nested arrays, NULL elements, dims — 8/8.
- **H6** psycopg **binary** cursors: int2/int4/int8, float4/float8, bool, text,
  numeric, date, time, timestamp, timestamptz, interval, uuid, multidim,
  array with NULL, `array_agg`, bare `ARRAY[1,2]` — **all PASS**.
- **H7** `Inf + -Inf`, `Inf*0`, `avg`/`sum` of ±Inf, `NaN=NaN`, `sign(NaN)` — 6/6.
- **M1/M2** float `/0`→`22012`, `sqrt(-1)`→`2201F`, `ln(-1)`→`2201E`, `power`,
  `NaN/0`→NaN, float→int of Inf/NaN→`22003` — all PASS.
- **M4/M5** `GROUPS` frames, inline `EXCLUDE TIES/CURRENT ROW/GROUP` — PASS.
- **M6** bare TVF alias in comma join — PASS.
- **M7** jsonb `? ?| ?& <@ #> #>>` — 6/6.
- **M8** `to_char(float)` with Inf/−Inf/NaN — 4/4.
- **M9** `initcap` ASCII + non-ASCII — 3/3.
- **L1** `round/trunc(numeric, n)`, 1-arg `round/trunc(float)`, no 2-arg float
  overload, int `ceil/floor/sign` OIDs, `abs(int2)` overflow — all PASS.
- **L2** raw wire text: `-0`, `1e20`, `1.73e-18`, `9.22e18`, `0.1::real::float8`,
  `round(2.75::float8)` — all byte-identical to PG.
- **L3** `least/greatest` numeric scale — PASS.
- **Determinism** 200× each of two conflicting-error queries: ES always returned
  the same SQLSTATE — deterministic (author's claim holds).

### New findings NOT in the author's residual list

**F1 — MED (wrong error). `EXCLUDE NO OTHERS` is a parse error on valid SQL.**
Inline `EXCLUDE NO OTHERS` fails with `42601` for ROWS, RANGE and GROUPS frames;
`EXCLUDE TIES`, `EXCLUDE CURRENT ROW` and `EXCLUDE GROUP` work. The author's
residual 10 only mentions *named* `WINDOW w AS (… EXCLUDE …)`; the gap is wider.
Minimal repro:
```sql
SELECT id, sum(val) OVER (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS) FROM w ORDER BY id;
-- PG: ok; esuyo: 42601 parse error: Expected: ), found: EXCLUDE
```
Named `WINDOW … EXCLUDE TIES` also fails (author's residual 10, confirmed).

**F2 — HIGH/MED (wrong answer). `stddev/var_samp/pop` ignore computed NaN input.**
```sql
SELECT stddev_samp(x) FROM (VALUES ('NaN'::float8),(1.0::float8),(2.0::float8)) v(x);
-- PG: nan; esuyo: 0.7071067811865476
SELECT var_samp(x) FROM (VALUES ('NaN'::float8),(1.0::float8),(2.0::float8)) v(x);
-- PG: nan; esuyo: 0.5
```
The author's H3 fix covers ±Inf poisoning but not NaN *inputs*. A finance
pipeline with an accidental NaN gets a plausible-looking finite number.

**F3 — MED (missing error). Variance overflow returns NaN instead of `22003`.**
```sql
SELECT stddev_samp(x) FROM (VALUES (1e308::float8),(-1e308::float8),(0.1::float8)) v(x);
-- PG: ERROR 22003 value out of range: overflow; esuyo: nan (succeeds)
```
This is a class-C shape; the campaign's C=0 did not reach it.

**F4 — MED/LOW (type/text drift). `SAMPLE BY` on `timestamptz` loses the type and zone.**
With `SET timezone='America/New_York'`:
```sql
SELECT ts, sum(v) FROM dst SAMPLE BY 1d ORDER BY ts;
-- PG (date_bin translation): OID 1184, 2024-03-09 19:00-05 (= 2024-03-10 00:00Z)
-- esuyo:                     OID 1114, 2024-03-10 00:00 (naive)
```
Same instant and same sums, but OID `timestamp` vs `timestamptz` (class D) and
loss of timezone; `date_bin`/`date_trunc` on timestamptz match exactly (OID 1184).
`SAMPLE BY 1h` shows the same drift.

**F5 — LOW (formatting). Extra `-0` sign.**
`SELECT 0.1::float8 * -0.0` → PG raw `0`, esuyo raw `-0` (a bare `-0.0::float8`
matches). This is the mirror of the author's `-0` text fix.

**F6 — documented extension (informational).** `SELECT 1.0::float8 % 0` → PG
`42883` (no such operator), esuyo `22012`. The author lists float `%` as a
retained non-PG extension (residual 7); no valid-PG SQL is affected.

### Confirmed author residuals (with finance rating)
1. **NaN→NULL in window/subquery results** (~625 campaign cases; shapes:
   `mavg(f8,2) OVER w`, `avg(f8) OVER (ROWS CURRENT..UNBOUNDED FOLLOWING)`,
   `GROUPS BETWEEN 1 PRECEDING…`). PG `nan`, ES `NULL`. **HIGH for any float
   series that can contain ±Inf**; ordinary price data has no Inf, so exposure
   is low. Root cause is `RelCol::Float(Vec<f64>)`'s NaN sentinel (author's plan:
   `Vec<Option<f64>>`).
2. **Date overflow** (197 B) — valid PG date arithmetic rejected; **MED** for
   far-future dates, irrelevant to typical trading dates.
3. **Unicode `upper`/`lower`** (45 A) — documented C-locale deviation; **LOW/MED**
   only for non-ASCII symbols.
4. **Real widening** (67 A) — same f32 bits, different f64 render; **LOW** unless
   `real` columns are used for money (they should not be).
5. **Last-ulp float text** (17 D) — **LOW**.
6. **Eager overflow** (6 B) — **MED**: a dead branch with `INT_MIN - 1` aborts a
   query PG accepts; can appear in defensive SQL.
7. **`sum(float8)` overflow** — confirmed: `sum(1e308,1e308)` PG `22003`, ES
   `inf`. **MED** (documented).
8. Storage NaN sentinel — by design; **LOW** (do not store NaN as money).
9. Binary `jsonb[]`/COPY — untested; **informational**.
10. Named `WINDOW EXCLUDE` — **MED**; plus F1 above.
11. `ArithPred` fusion declined on erroring expressions — perf-only; **LOW**.

## 4. Finance-focused probes

All PASS against PG 18.7 (typed values, 1e-9 tolerance): VWAP `sum(price*qty)/sum(qty)`
globally and per symbol with `numeric(18,4)`, `round(...,4)`, notional sums,
rolling `avg(price) OVER (PARTITION BY sym ORDER BY ts ROWS 2 PRECEDING…)`,
returns `price/lag(price)-1`, NULL handling in `count/sum/min/max`, OHLC
`min/max/count` groups, `SAMPLE BY 1h` OHLC, `SAMPLE BY 1h FILL(NULL)`,
`ASOF JOIN` (incl. `TOLERANCE`), `LATEST ON` with **numeric** projection,
`date_bin`/`date_trunc` day buckets across the 2024-03-10 and 2024-11-03 DST
transitions. Only F4 (timestamptz SAMPLE BY type drift) failed in this area.

`WINDOW JOIN` VWAP cannot be certified: there is no PG translation (author's
documented gap). My naive point-in-window PG translation differed because
`WINDOW JOIN` uses *prevailing-row* semantics (a quote is valid until the next
quote); that difference is expected from its documentation, not a proven bug.

## 5. Code gates (final tree, server)

| Gate | Result |
|---|---|
| `cargo fmt --check` | **clean** (rc 0) |
| `cargo clippy --all-features --all-targets -- -D warnings` | **clean** (rc 0) |
| `cargo test --all-features --no-fail-fast` | **2182 passed / 0 failed / 25 ignored** (rc 0, 187 result lines), 1 full run |

Test executables under `target/debug/build/esuyo-tsdb/*/out/` were deleted after
the run as required.

## 6. Speed A/B (laptop, `~/bench/run/quiet`, 3 alternations)

Harness: `bench/bench_once.py` (fresh 1M-row and 5M-row tables per binary,
built with 100k-row `INSERT … SELECT generate_series(1e5) AS g(i)` batches
because the engine rejects a single >1M-row `generate_series` statement).
A = fixed release `/dev/shm/review-fuzz-sql2-target/release/esuyo-server`,
B = `/home/agent/bench/review-int14/esuyo-server`. Sequence A,B,A,B,A,B.
Values are seconds (median of 3 rounds), ratio A/B (>1 = fixed slower):

| Workload | A median | B median | A/B | Result |
|---|---:|---:|---:|---|
| LIKE scan (`count(*) WHERE s LIKE '%abc%'`, 1M rows) | 2.5804 | 2.5896 | 0.996 | no regression |
| 100k single-row INSERT (psycopg, autocommit) | 6.4055 | 6.5506 | 0.978 | no regression |
| 5M-row aggregate (`count/sum/avg(v)`, 5M rows) | 0.0067 | 0.0070 | 0.957 | fixed slightly faster (ms-level noise) |
| Window (`avg(v) OVER (ORDER BY id ROWS 10 PRECEDING…)`, 1M rows, fetch 200k) | 0.0877 | 0.0724 | **1.211** | **~15–21% SLOWDOWN** |

Per-round window values (A vs B): 0.0851/0.0749, 0.0953/0.0724, 0.0877/0.0712.
A focused 12-repetition confirmation (`bench/bench_win.py`) gave A median 0.0793
vs B 0.0687 (warm last-8 medians 0.0783 vs 0.0657), i.e. **+15.4% to +19.2%**.
The slowdown is consistent and exceeds the 3% limit. It is plausibly the
`CompensatedSum`/NaN-tracking change in the window kernel (author's residual 11
mentions a related `ArithPred` fusion trade-off, but not this window cost).

## 7. Verdict

**Do not merge to `main` as-is.** The fix round is a large net improvement and
the author's reported numbers are reproducible and honest (A 2396→737, B
2376→203, C 635→0, D 937→17, binary 26→0, no crashes in 74,604 pairs), and all
code gates are green. But a reviewer-owned fresh-probe pass found three
correctness defects outside the author's residual list and one performance
regression:

**Blocking for merge:**
1. **F2 (HIGH, wrong answer):** `stddev/var` over a NaN input returns a finite
   number instead of NaN (author's residual 8 claims computed NaN is genuine —
   it is not for this path). Minimal repro in §3.
2. **F1 (MED, valid SQL rejected):** inline `EXCLUDE NO OTHERS` gives `42601`
   for ROWS/RANGE/GROUPS frames (and named-window EXCLUDE, already residual 10).
3. **F3 (MED, missing error):** variance overflow returns NaN instead of `22003`.
4. **Perf (MED):** window aggregate ~15–21% slower than the old release; above
   the 3% limit.

**Should be explicitly accepted or fixed before finance use:**
- Residual 1 (window/subquery NaN→NULL, ~625 cases) is the largest remaining
  wrong-answer surface. Typical price/qty data has no ±Inf, but any computed
  NaN in a window silently becomes NULL.
- F4 (`timestamptz SAMPLE BY` OID/zone drift) matters if the owner buckets
  timestamps across DST with `SAMPLE BY` instead of `date_bin`.
- Residuals 2, 3, 4, 6, 7 as rated in §3.

If the owner accepts residuals 1–11 in writing and F1–F3 are fixed (and the
window regression is either fixed or accepted), the tree is suitable for
finance use; on the correctness evidence alone, the remaining documented window
NaN behavior is the main caveat.

## 8. Cleanup / limitations

- PostgreSQL oracle (server pgdata/pgsock) and every esuyo probe/benchmark
  server were stopped. The server workdir target (`src/target`, 2.4 GB) and
  pgdata were deleted (workdir now 27 MB); the laptop `/dev/shm` target and both
  benchmark data dirs were deleted (`/dev/shm` back to 8.9 GB used / 23 GB free);
  no listeners remain on any port I used. Test executables under
  `src/target/debug/build/esuyo-tsdb/*/out/` were deleted immediately after the
  full suite. Only probe scripts under `bench/`, the patched harness, and this
  report remain in the worktree.
- asyncpg and JDBC binary clients were not installed (no `pip`/network path in
  user space within the time budget); psycopg3 **binary** cursors covered every
  array element type, so H6 is verified for at least one binary client.
- `FILL(PREV/LINEAR/const)` and `WINDOW JOIN` remain without PG translations;
  they cannot be certified by this review.
- The two temp probe test files the author left (`tests/zz_debug.rs`,
  `tests/zz_probe_ops.rs`) were not deleted by me (deletion is blocked for the
  worker); they compiled cleanly under clippy/full test.
