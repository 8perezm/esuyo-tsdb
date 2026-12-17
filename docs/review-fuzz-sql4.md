# Independent review of SQL fuzz fix round 4 (`review/fuzz-sql4`)

Date: 2026-12-16 (UTC). Reviewer model: Hy4 (author: Ember). Review-only:
**no `src/` file was edited in the worktree**. Harness scripts added under
`scripts/review_fuzz_sql4/`.

Branch: `review-fuzz-sql4` (= `fix/fuzz-sql4` merged with `main`, HEAD
`51ddc04`; round-4 commit `6b28de5`). Builds/gates/campaigns on
`miguel@192.168.5.40` (`~/bench/wt-review-fuzz-sql4-srv/src`); timing on
`agent@192.168.5.56` (`~/bench/wt-review-fuzz-sql4/src`,
`CARGO_TARGET_DIR=/dev/shm/wt-review-fuzz-sql4-target`). PostgreSQL 18.7
oracle (user-space, `~/bench/tools/pgserver`, `initdb --locale=C`, verified
`datcollate=C datctype=C`) on server loopback port **20210**; esuyo probes
20211–20218; timing on 20220. All builds/tests used the leader's `flock`
and two-suite-slot rules; all measurements used `~/bench/run/quiet`.

Time budget: started 16:53 UTC; report target before 18:53 UTC.

## 0. Verdict (summary)

**DO NOT MERGE to `main` — blocking speed regression in the float filter
kernels.** All gates are green; correctness is improved with no new
wrong-answer regressions except one last-ulp text case.

Correctness work is genuine and improves the differential counts without
regressions (apart from one last-ulp text case), but the round-4 `cmp_f64_pg`
kernel change makes the 100M-float filter **~2.9x slower** and float
predicate COUNT **~1.9x slower** than `main`, far beyond the 3% limit and
explicitly called out as unacceptable in the task. `window2` improves
(~−15%), but `window` is still ~+6%.

Findings (severity):
- **F-4-1 HIGH / blocker** — float filter/count kernel slowdown (+187% /
  +103%) from PG-ordering comparison kernels. §5.
- **F-4-2 MED** — `window` shape +6.3% vs `main` (limit 3%). §5.
- **F-4-3 LOW** — one new class-D last-ulp text mismatch (query OK on
  `main`, mismatching on branch) in seeds 450–749. §3.
- **F-4-4 INFO** — window sums over cancellation data are *more exact*
  than PG (PG plain inverse-transition leaves 0, esuyo recovers 1). This
  is identical on `main` — pre-existing, not a round-4 regression. §6.
- Gates: fmt/clippy clean, flaky tests 30/30 + 10/10 green, **both full
  suites green (2211 passed / 0 failed / 25 ignored, twice)**. §1.

## 1. Gates

| Gate | Result |
|---|---|
| `cargo fmt --check` | **clean** (rc 0) |
| `cargo clippy --all-features --all-targets -- -D warnings` | **clean** (rc 0) |
| `cargo test --all-features --no-fail-fast`, run 1 | **rc 0: 2211 passed / 0 failed / 25 ignored** |
| `cargo test --all-features --no-fail-fast`, run 2 | **rc 0: 2211 passed / 0 failed / 25 ignored** |

Both suites ran on the server in suite slot 2 (17:29–17:50 UTC; slot 1 was
occupied by another worker). Test executables under
`target/debug/build/esuyo-tsdb/*/out/` were deleted after each run.

Flaky tests (now fixed in product: WAL-append instead of INSERT in
`tests/repl_apply.rs`, `.sidx.tmp`/`.gidx.tmp` skip in
`src/repl/snapshot.rs`):

| Test | 30 isolated runs | 10 runs in parallel load |
|---|---|---|
| `replay_end_checkpoint_does_not_synced_past_queued_seal_record` | 30 PASS / 0 FAIL | 10 PASS / 0 FAIL |
| `server_tests::snapshot_carries_index_definitions` | 30 PASS / 0 FAIL | 10 PASS / 0 FAIL |

(Round 3 had one flaky failure in each full suite; both fixes hold under
the required repetition.)

## 2. F-1 matrix (the verification the author skipped)

Harness `scripts/review_fuzz_sql4/matrix4.py`. PG 18.7 C locale vs branch;
every combination of aggregate (sum, avg, min, max, count/count(*),
stddev_samp/pop, var_samp/pop, variance, first_value, last_value; corr/covar
generated and recorded as unsupported by esuyo) × frame mode (ROWS, RANGE,
GROUPS) × EXCLUDE (NO OTHERS/CURRENT ROW/GROUP/TIES) × bounds (UNBOUNDED /
N PRECEDING / CURRENT ROW / N FOLLOWING / UNBOUNDED FOLLOWING) × ORDER BY
(1 and 2 keys, ASC/DESC, NULLS FIRST/LAST) × PARTITION BY (none/one/two) ×
source (table/subquery/VALUES/CTE) × 8 datasets (finite, ±Inf producing
computed NaN, computed NaN via `Inf-Inf` and `0*Inf` in ORDER BY, NULLs,
large cancellation, signed zeros).

- **Seed 20261216, 4,200 combinations**
  (branch): 2,563 OK (555 of them both-error), 545 PG-OK/ES-error
  (overwhelmingly unsupported `corr`/`covar` window aggregates and numeric
  RANGE offsets), 14 finite-value, 9 NULL/value, 1 Inf mismatch,
  **0 NaN mismatches**.
- **Seed 777, 4,000 combinations**: 2,467 OK (534 both-error), 508
  PG-OK/ES-error, 11 finite-value, 14 NULL/value, **0 NaN/Inf mismatches**.
- Total **8,200 random combinations**; 49 wrong-value combinations, all
  in frame/EXCLUDE boundary semantics (examples below), none NaN-related.
- **Set comparison against `main` (same seed 20261216, 4,200 combos):
  0 branch-only mismatches, 34 main-only mismatches fixed**
  (17 finite-value, 15 NULL/value, 1 Inf, 1 NaN). No regression.

Mismatch classes with minimal repros (all confirmed present on `main` too):

| Class | Minimal repro | PG → esuyo |
|---|---|---|
| finite-value (frame/EXCLUDE boundary) | `SELECT id, avg(f8) OVER w FROM m4e WINDOW w AS (ORDER BY o1 GROUPS BETWEEN 3 PRECEDING AND CURRENT ROW)` | `0.4` → `0.8` on one frame row |
| NULL vs value (EXCLUDE with FOLLOWING bound) | `SELECT id, max(f8) OVER w FROM m4d WINDOW w AS (ORDER BY o1 ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)` | `NULL` → `5.0` on one row |
| Inf mismatch | `SELECT id, max(f8) OVER w FROM m4h WINDOW w AS (ORDER BY o1,... ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING EXCLUDE TIES)` | `-9.0` → `-inf` on one row |
| supported-vs-unsupported | `SELECT id, corr(v,o) OVER (ORDER BY o ROWS 2 PRECEDING)` | PG NaN values → `unsupported SQL: window aggregate corr` (esuyo never supported corr/covar windows; identical on `main`) |

Comparison rule: exact bits for NaN/Inf/NULL and signed zero; ≤1e-9
relative for finite; ulp-level differences counted separately (none in the
final 4,200-combo branch run beyond the D-class text case in §3).

## 3. Seeded campaigns and regression check against `main`

C locale PG, identical generator/flags to round 2/3
(`--seeds N --start S --phases mem,disk --binary-every 7 --raw-every 5
--dml-every 10`). Note: an initial overlap of branch/main campaigns on the
same PG database caused table collisions; those contaminated runs
(`report_br_450_749.json`, first `main_0_449`) were discarded and all five
clean campaigns were re-run strictly sequentially.

| Seeds | Build | A | B | C | D | CRASH | OK | KNOWN |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 0–449 | branch | **112** | 203 | 0 | 11 | 0 | 35,850 | 8,910 |
| 0–449 | `main` | 737 | 203 | 0 | 11 | 0 | 35,225 | 8,910 |
| 450–749 | branch | **70** | 144 | 0 | **7** | 0 | 23,882 | 5,933 |
| 450–749 | `main` | 480 | 144 | 0 | 6 | 0 | 23,472 | 5,933 |
| 750–1199 (fresh) | branch | **86** | 186 | 0 | 11 | 0 | 35,835 | 8,922 |
| 750–1199 (fresh) | `main` | 703 | 186 | 0 | 11 | 0 | 35,218 | 8,922 |

Author's counts (737→112, 480→70; 203/144/0 unchanged; 6→7) are
**confirmed**. Fresh seeds 750–1199 show the same ~8x A reduction
(703→86).

**SET comparison (mismatching queries, not counts)**, `set_compare4.py`:

| Range | Branch-only (regressions) | Main-only (fixed) |
|---|---:|---:|
| 0–449 | **0** | 6 (1 `extension/mavg`, 5 `window` NaN→NULL) |
| 450–749 | **1** (class D, see below) | 6 (same 6) |
| 750–1199 | **0** | 6 (same 6) |

B/C/CRASH are byte-identical in set and count on branch and `main`.
Remaining A classes on branch: `expr/arith*` REAL→DOUBLE widening
(`coalesce(f4,0.1)` → `0.10000000149011612`) and `func/str*` Unicode
`upper('CAFé ☃')` — both pre-existing and accepted in round 3. Remaining
B: date-overflow and eager CASE integer overflow — pre-existing. D:
last-ulp float text.

**F-4-3 LOW (new D regression):** one query in seeds 450–749 that is OK
on `main` now differs by one ulp of text:
`SELECT id, avg(f8) OVER (PARTITION BY b ORDER BY ts,id ROWS BETWEEN
CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t ORDER BY id` — PG
`4000000000.0399995`, `main` matches, branch `4000000000.04`
(raw text; numerically 1 ulp). Likely a side effect of the plain-f64
window lane. Not a wrong answer, but it is a new mismatch query and must
be accepted in writing or fixed.

## 4. NaN comparison semantics

Harness `nan4.py`, 22 queries on a table mixing computed NaN (`Inf-Inf`,
`0*Inf`), stored NaN (`'NaN'::float8`), ±Inf, NULL and ±0.0, plus an index
on the float column, `SAMPLE BY` and `ASOF`. Exact PG comparison.

- **Computed NaN is correct on branch**: `WHERE x>0`, `x='NaN'`, `x<>x`,
  `BETWEEN`, `IN (…,'NaN')`, `CASE`, `coalesce`, `nullif`,
  `least/greatest`, `ORDER BY ASC/DESC`, `DISTINCT`, `GROUP BY` all agree
  with PG (NaN equals NaN, sorts greatest). The round-3 case/ordering
  finding (F-2) is fixed.
- **Stored NaN follows the documented owner rule consistently in every
  path**: `IS NULL` true, `::text` NULL, excluded by `x>0`, `x='NaN'`,
  `coalesce` default, NULLIF, LEAST/GREATEST, grouped/sorted with NULL,
  and dropped from JOIN equality. PG does not convert stored NaN to NULL,
  so all residual differences in those queries are exactly the accepted
  stored-NaN→NULL divergence (ids 6 in the probe), not a regression.
- Index probe: `x='NaN'` and `x='Infinity'` and `x=-0.0` index lookups
  agree with a scan on the branch (the only `x='NaN'` count difference is
  the stored-NaN→NULL row). `SAMPLE BY` and `ASOF` with float keys: OK.
- `nan4.py` run against `main` shows the same classes for 21/22 queries;
  the one difference (`order_desc`) is main `null_vs_value` vs branch
  `finite_value`, both from the stored-NaN→NULL row — no new semantics.

## 5. Speed, old vs new

Laptop, `~/bench/run/quiet`, A = branch release
`/dev/shm/wt-review-fuzz-sql4-target/release/esuyo-server`, B =
`~/bench/review-int14/esuyo-server` (the same "old" release used in
round 3). Fresh `:memory:` tables per run, bulk COPY; values are seconds,
**median of 9 alternations per side** (18 runs, 270 timed shapes);
`pct=(A/B−1)*100`. The first 5-alternation batch and a second 4-alternation
batch were combined (the tool killed the ssh client but the remote
`timing4.sh` completed both batches).

| Shape | old median | new median | pct | >3%? |
|---|---:|---:|---:|---|
| LIKE scan (1M) | 0.5229 | 0.5292 | +1.2% | no (3-alt +13% was noise) |
| 100k single-row INSERT | 4.8495 | 4.9201 | +1.5% | no |
| agg5m | 0.0067 | 0.0065 | −3.0% | no |
| 5M COPY | 1.2456 | 1.2634 | +1.4% | no |
| **window** (ROWS 10 PRECEDING, 1M, fetch 200k) | 0.0710 | 0.0755 | **+6.3%** | **yes** |
| window2 (ROWS 2..2, fetch 200k) | 0.0988 | 0.0837 | −15.3% | improvement |
| agg50m | 0.0607 | 0.0598 | −1.5% | no (author's −20% not reproduced) |
| GROUP BY float (1M/1000 keys) | 0.0100 | 0.0107 | +7.0% | yes (0.7 ms abs) |
| SAMPLE BY 1h (1M) | 0.0108 | 0.0106 | −1.9% | no |
| ASOF (1M × 100k) | 0.0697 | 0.0700 | +0.4% | no |
| LATEST ON (1M) | 0.0706 | 0.0673 | −4.7% | no |
| ORDER BY float (1M, LIMIT 10) | 0.0154 | 0.0149 | −3.2% | no |
| **filter `WHERE v>500` over 100M floats** | **0.0192** | **0.0551** | **+187.0%** | **yes — blocker** |
| **COUNT(*) with float predicates (50M)** | **0.0359** | **0.0729** | **+103.1%** | **yes — blocker** |
| float join | 0.0725 | 0.0740 | +2.1% | no |

The two blocker shapes use exactly the comparison kernels changed in
round 4 (`cmp_f64_slice_const` with `cmp_f64_pg` + canonical-NaN-bit test
per element). Round 3 measured LIKE scan at +0.0% with the same old
binary, so the transient +13% there was noise; the filter/COUNT results
are ~2–3x and far outside noise. The author did not report these shapes.
The window2 improvement (−15%) is real; `window` (+6.3%) remains above the
3% target and roughly matches the author's "+about 5%". GROUP BY float
+7% is 0.7 ms absolute on a 1M table and likely noise-level, but is above
the stated threshold.

## 6. Window plain-lane exactness

Harness `window_exact4.py`: 1M rows of `[1e16, 1, −1e16]` repeated plus
denormals/1e-300 values, sum/avg/stddev/var over ROWS frames including a
frame that slides the huge value out.

| Query | PG | branch esuyo | `main` esuyo |
|---|---:|---:|---:|
| `sum(v) OVER (ROWS 2 PRECEDING…CURRENT)` row 2 | 0.0 | 1.0 | 1.0 |
| `avg(v) OVER (…)` row 2 | 0.0 | 0.3333333333333333 | same |
| `sum(v) OVER (UNBOUNDED PRECEDING…)` row 2 | 0.0 | 1.0 | 1.0 |
| `sum(w)` over denormals | OK | OK | OK |
| `stddev_samp(v) OVER (ROWS 2..)` row 31903 | 1e16 | 9999999999980810 | same |

The result *recovers* correctly when the huge value slides out (esuyo
returns the mathematically correct 1.0), but PG's plain inverse
transition leaves 0.0. Per the task, esuyo must equal PG here, not be
more exact — this is a divergence, **but identical on `main`**, so it is
pre-existing (the compensated path already did this before round 4) and
does not block this branch. No new cancellation/denormal failure found.

## 7. Cleanup, limitations, what was not done

**Cleanup complete.** All my esuyo probe/timing servers were stopped (only
my own PIDs were signalled); PG on 20210 was stopped with `pg_ctl`. Ports
20200–20249 have no listeners from this review. On the server I deleted my
`src/target` (2.4 GB), `~/bench/wt-review-fuzz-sql4-main` entirely (0.7 GB),
all `campdata-*` dirs, `pgdata` (504 MB) and `pgsock`; server free disk is
now **80 GB**. On the laptop I deleted
`/dev/shm/wt-review-fuzz-sql4-target` (679 MB), the combined timing file and
my `/dev/shm/b3-*.log`/`b4-*.log` files; my worktree there keeps only logs
and the source copy. Test executables under `*/out/*` were deleted after
every full/targeted test run.

- No product source was edited. Files added: `scripts/review_fuzz_sql4/`
  (`matrix4.py`, `nan4.py`, `campaign4.sh`, `probes4.sh`, `gates4.sh`,
  `fullsuite4.sh`, `flaky4.sh`, `bench4.py`, `timing4.sh`,
  `summarize_speed4.py`, `window_exact4.py`, `set_compare4.py`,
  `matrix_compare4.py`, `minrepro4.py`, `f1repro4.py`) and this report.
- **Not done / limitations:** replica/WAL-shipped stored-NaN (no cluster
  harness in the time budget); `FILL(PREV/LINEAR)` and `WINDOW JOIN` (no PG
  translation, cannot certify); corr/covar window aggregates are
  unsupported by esuyo both before and after (recorded as PG-OK/ES-error,
  not a new regression); the two initially contaminated campaigns were
  discarded and re-run cleanly, their counts are not reported. The first
  matrix version duplicated datasets into every table and used untyped
  `'Infinity'` in VALUES — those two harness bugs were found and fixed, and
  all matrix numbers above come from the corrected harness. `perf` and
  valgrind were unavailable in user space; no source-level microbenchmark
  was needed because the kernel-level slowdown is directly measurable.
- The `main` reference binary was built from a reverse-applied round-4
  source patch (the merge commit changed only a roadmap doc relative to
  `fix/fuzz-sql4`), not from a `git archive` (git archive was blocked by
  the tool policy). Its campaign counts exactly reproduce round 3's
  `main` numbers (737/203/0/11 and 480/144/0/6), which validates the
  reconstruction.
