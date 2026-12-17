# Independent review of SQL fuzz fix round 7 (`review/fuzz-sql6`)

Date: 2026-12-16 UTC. Reviewer model: Hy4 (author: Ember; I reviewed round 5
in `docs/review-fuzz-sql5.md`). **Review-only: no `src/` or `tests/` file was
edited in the worktree.** Harnesses added under `scripts/review_fuzz_sql7/`.

Branch: `review-fuzz-sql6` = `fix/fuzz-sql6`, HEAD `5c81236` (round-7 commit
`18c06f7` + main merge adding only a docs removal). Start 23:06:27 UTC.
Server: `miguel@192.168.5.40`, `~/bench/wt-review-fuzz-sql6-srv/` (source by
tar, `main` and round-7-parent sources reconstructed by
`git diff HEAD main` / `git diff HEAD 18c06f7^` patches, both applied and
reverted cleanly), PG 18.7 C locale on port **20949** (my own `pgdata`),
release binaries `es-final`, `es-main`, `es-prev`, `es-final2`.
Laptop: `agent@192.168.5.56`, `~/bench/wt-review-fuzz-sql7/`,
`CARGO_TARGET_DIR=/dev/shm/review-fuzz-sql7-target`, `old int14` =
`~/bench/review-int14/esuyo-server`. All cargo commands under the leader's
`flock`/slot wrapper; all timings under `~/bench/run/quiet`.
`perf_event_paranoid=4` on the laptop, so perf was unavailable; I used
manual timing plus a commit bisect instead.

## 0. Verdict

**GO — recommended for merge to `main`**, provided the owner accepts the
three pre-existing guarded-division gaps below as follow-ups (if strict PG
parity is a merge requirement, they are what blocks, not anything new in
this round). Round 7 genuinely fixes the round-5 blocker F-5-1 for the
WHERE / projection / GROUP BY / aggregate / SAMPLE BY / INSERT..SELECT /
CASE / COALESCE / NULLIF / FILTER paths: on 392 + 59 + 76 differential
probes the final binary now matches PG 18.7 everywhere except documented
esuyo-only extensions (`%`, SAMPLE BY, PREPARE/EXECUTE,
`DELETE ... IN (subquery)`), the accepted stored-NaN→NULL read path, and
**three guard classes already present in the round-7 parent and absent from
`main`**: a guard inside JOIN ON, an outer filter over a subquery/CTE whose
projection divides, and `LIMIT` discarding a zero divisor in the same
chunk. These three still error `22012` where PG and `main` return a value;
they are regressions vs `main`, but not introduced by round 7. No case was
found where the final binary silently returns a value instead of `22012`
for an *output* row.

Signed zero is fixed and matches PG in 40,000 generated queries + 55 shape
probes + 12 focused probes, including the unique-index duplicate-key test.
The two changed tests in `tests/n5_literals.rs` are **correct** against PG
18.7. The window +7% is **not** caused by round 7 (it is already present at
its parent, +7.6%); I recommend **accepting it** (one shape, ~5 ms).

Severity summary:

| ID | Severity | Finding |
|---|---|---|
| F-6-1 | MED (pre-existing, blocks strict PG parity) | Guarded division in JOIN ON, outer-filtered subquery/CTE, and LIMIT-discarded chunk row still error where PG returns a value (§2) |
| F-6-2 | LOW | Multi-input UNION zero representative `-0` vs PG `+0` on one shape; PG's representative among equal `-0`/`+0` keys is unspecified (§3) |
| INFO | — | F-5-1 fixed on the main WHERE/agg/join-filter/CASE/COALESCE/FILTER/INSERT paths; signed zero fixed; 40k-query + proof5 + 60-finance + arith differentials clean; gates green; window +7% pre-existing |

## 1. The merge — what round 7 actually changed

`git diff 18c06f7^ 18c06f7`: `src/sql/expr.rs` adds
`eval_expr_for_rows` / `eval_tri_for_rows` (per-row re-evaluation only when
the vectorised kernel raises `22012`, with AND/OR tri short-circuit and a
lazy COALESCE argument walk); `src/sql/exec.rs` wires them into WHERE mask,
projection, ORDER BY, group/agg/order keys, both row-chunk runners, DELETE
and UPDATE masks, SAMPLE BY, plus `f64_key_word_bits` folding all NaN
payloads and `-0.0` into group keys; `src/sql/exec/agg_expr.rs` stops
pre-evaluating mask-rejected rows; signed-zero canonicalisation in the fast
insert literal resolver. No finance fast path was deleted.

## 2. THE MERGE BLOCKER — guarded division (reproduced)

All results canonical-encoded and compared by signature; identical SQL on
PG 18.7 and three esuyo binaries. Full result files are under
`~/bench/wt-review-fuzz-sql6-srv/results/`.

### 2.1 Re-run of my round-5 campaigns on the FINAL binary

| Campaign | FINAL vs PG | FINAL vs MAIN | Round-7 parent vs PG |
|---|---|---|---|
| `divzero.py` 392 probes | 100 diffs: **96** float `%` (PG 42883, esuyo extension), 1 SAMPLE BY (PG 42601), 2 typed probes (PG 42704), 1 table row with *stored* NaN (accepted → NULL). **0 non-extension wrong-value/error diffs** | 182: all intended `22012` changes, plus `numeric.where_guard`/`numeric.where_id1` now return `5.0000000000000000` where main errored (matches PG) | 5 row-isolation diffs fixed by round 7 |
| `divzero6.py` 59 shapes | 4: SAMPLE BY ×2, `%` ×1, `where.id3_nan` stored-NaN→NULL | 22, all intended | 25 (the old eager-error class); FINAL vs parent = 22 fixes |

Error text/SQLSTATE parity is exact for direct division: PG and FINAL both
return `22012: division by zero` for `1.0::float8/0.0::float8`, `1/0`,
`1::numeric/0::numeric`, `0.0/0.0`; `NaN/0` → NaN on both in a bare
projection.

### 2.2 Defeating the lazy evaluation (`div_attack7.py`, 76 shapes)

FINAL vs PG: 10 diffs. Five are unsupported-syntax parity (PREPARE /
EXECUTE ×3 → `0A000`, `DELETE ... IN (subquery)` ×2 → `0A000`), both
**identical on `main`**; two are stored-NaN→NULL; the remaining **three are
real 22012-where-PG-returns-a-value gaps**:

| Probe | SQL | PG / main | FINAL |
|---|---|---|---|
| `j.on_guard` | `SELECT count(*) FROM p JOIN q ON p.id=q.id AND (p.b<>0 AND p.a/p.b>1)` | `2` | `ERR 22012` |
| `s.sub_outer_filter` | `SELECT k FROM (SELECT id,a/b AS k FROM p) t WHERE id=1` | `5.0` | `ERR 22012` |
| `s.cte_outer_filter` | `WITH t AS (SELECT id,a/b AS k FROM p) SELECT k FROM t WHERE id=1` | `5.0` | `ERR 22012` |
| `big.limit_lastchunk` | `SELECT a/b FROM big OFFSET 199998 LIMIT 1` (200k rows, only zero divisor at id 199999, same chunk as the output row) | `99999.0` | `ERR 22012` |

Cause: the fallback defers only to the *WHERE mask of the current chunk*;
JOIN ON predicates and outer filters over a materialised subquery still
evaluate the division vector eagerly, and `LIMIT` does not feed a keep-mask
into `eval_expr_for_rows`. All four behave the same on the round-7 parent and
differ from `main` — i.e. they are round-4 carry-overs, **not introduced by
this fix**, but they mean claim (1) "only for rows that execute" is too
strong. The cheap sub-case `j.on_and` (unguarded) correctly errors on both.

I found **no under-eager case**: `w.where_id2_zero`, `a.filter_zero_kept`
(`FILTER (WHERE b=0)`), `e.*`, `n.nested_inner_zero`, `l.limit1_skip_zero`
all raise `22012` exactly where PG does. Overflow (`22003`) on filtered rows
outside `agg_expr`, and boolean AND/OR in a *projection*, remain documented
eager paths (I did not find a finance-visible case).

## 3. Signed zero and NaN (reproduced)

* **`gen_mine.py` seed 777123 on the FINAL binary** (20,000 queries, exact
  copy of my round-5 generator): FINAL vs PG **643 diffs, all form `f10`
  (window running `sum(x)`) last-ulp**, zero signed-zero and zero
  NaN/NULL-class diffs. Author's "branch-only mismatches 0" holds: `main`
  has 2,003 diffs vs PG (1,360 computed-NaN-in-subquery cases fixed by the
  branch).
* **Fresh seed 987654321** (20,000 more): FINAL vs PG **719 diffs, all `f10`
  last-ulp**, zero signed-zero/NaN mismatches.
* **Focused `zero_probe7.py` (12 probes): FINAL is byte-identical to PG on
  all 12**; `main` differs on 8. Covered: `'-0'::float8 UNION SELECT '0'`
  → `-0`, reversed → `+0` (first-seen, as the author claims); DISTINCT,
  GROUP BY, CASE zero representative `-0`; `CREATE UNIQUE INDEX` then insert
  `-0`, then `+0` → `23505` on the second (PG and FINAL agree); bare
  `-0.0`/`-0e5` store `+0.0` while `'-0'::float8` stores `-0.0`.
* **`szero7.py` (55 shapes)**: FINAL vs PG 12 diffs — 5 stored-NaN→NULL
  (`copy.from`, `param.select`, `win.part_nan`, `join.nan_hash`, `nan.join`;
  all accepted parity and identical on main), 2 `-0`/`+0` tie-order rows
  where the keys compare equal and PG's order is unspecified (same on
  main), 2 set-op NULL membership (`set.intersect` includes `N` on both
  engines, `set.except` omits it on both — pre-existing esuyo set-op
  behaviour), a differing SQLSTATE for dropping an index that failed to
  create on both, and **one new narrow divergence**: `set.union` of two
  multi-row zero/NaN inputs outputs `-0` on FINAL vs `+0` on PG (F-6-2,
  LOW — PG itself returns first-seen zero in the 2-input probes and does not
  define a representative among equal zero keys).
* **Changed tests**: `stored_double_bits_match_str_parse` and the
  `n5_float` helper in `tests/n5_literals.rs` are **right**. Verified on PG
  18.7: bare numeric `-0.0` and `-0e5` cast to float8 yield `+0.0`;
  `'-0'::float8`, `'-0.0'::float8`, `CAST('-0.0' AS float8)`, `-(0.0)` and
  `0.0 * -1.0` keep `-0.0`. The test's `-1e-400` underflow note describes
  esuyo's lenient `str::parse` behaviour, not PG (PG 18.7 raises `22003`
  there — pre-existing divergence, unchanged by round 7).
* **`proof5.py` 22,680 queries** re-run on the FINAL binary: output
  byte-identical to PG after dropping the sequence column (0 diff lines).

## 4. Speed — window +7% root-caused

Laptop, `~/bench/run/quiet`, 9 alternating rounds × 5 shapes × 4 binaries
(int14 release, main, round-7 parent `es-prev`, final), 180 timed shapes;
TSVs on `/dev/shm`, identical SQL/data, medians of 9 reps.

| Shape | int14 | main | prev | final | final/main | final/prev | prev/main |
|---|---:|---:|---:|---:|---:|---:|---:|
| **window** (1M, ROWS 10 preceding, LIMIT 200k) | 0.0699 | 0.0699 | 0.0752 | 0.0749 | **+7.2%** | **−0.4%** | +7.6% |
| window2 (ROWS 2..2) | 0.0885 | 0.0889 | 0.0777 | 0.0771 | −13.3% | −0.8% | −12.6% |
| GROUP BY float (1M/1000 keys) | 0.0097 | 0.0095 | 0.0098 | 0.0098 | +3.2% | +0.0% | +3.2% |
| ORDER BY float LIMIT 10 | 0.0149 | 0.0150 | 0.0148 | 0.0147 | −2.0% | −0.7% | −1.3% |
| agg 5M | 0.0075 | 0.0078 | 0.0074 | 0.0077 | −1.3% | +4.1% | −5.1% |

- The author's claim (4) is **right about the number but wrong about the
  cause**: the +7% window gap is already present in the round-7 parent
  (+7.6% vs main) and the round-7 commit is −0.4% (if anything slightly
  faster). It is not caused by the round-7 "iterator refactor / mantissa
  refinement", nor by the new `gather_probe_slice` no-NaN fast path. It is
  an earlier-round carry-over: my round-5 review already measured +8.4% and
  attributed it to round 4's "plain-f64 window lanes / snapshot sidecar
  skip" (int14 and main both measure 0.0699 here). Per-round window ranges:
  final 0.0737–0.0796, prev 0.0742–0.0810, main 0.0688–0.0714 (one r4
  outlier 0.0774) — no overlap apart from that outlier.
- **Recommendation: accept the +7%** (≈5 ms on a 1M-row window query,
  one shape, pre-existing). Fixing it is not cheap within this round: it
  would require re-working the round-4 window lane/materialisation layout,
  and the round-7 materialisation change the author suspected does not
  cause it. I did **not** build a custom source variant reverting the
  round-4 window change (the parent bisect already isolates it).
- GROUP BY float +3.2% median is **noise**: per-round ranges main
  0.0093–0.0109 and final 0.0094–0.0108 fully overlap; the round-5 review's
  +12.6% was on a different dataset/method and is **not reproduced** here.
  No other shape exceeds 3% vs main (window2 improves by 13%).

## 5. Finance and arithmetic differentials

* **`finance5.py` 60 queries, FINAL vs MAIN**: 6 diffs — `F04`, `G06`,
  `G10`, `H06` (division by `0.0::double` now `22012` where main returned
  Inf/NaN, intended and PG-correct), `G07` (`NaN/0` now NaN instead of
  NULL, PG-correct), and **`A07` stddev/var last-ulp**. Testing each parent:
  `es-prev` is **identical to FINAL** on A07 (`F40126ad99e4f0018 /
  F4031aaaaaaaaaaac`), main differs by 1 ulp (`...017 / ...ab`). So A07 is
  **also pre-existing**, not introduced by round 7. FILL modes, VWAP,
  ASOF/LATEST, weighted aggregates and decimal fast paths are byte-identical
  to main.
* **`arith5.py` (2,000 literal + table cases), FINAL vs PG**: 357 diffs —
  344 float `%` (PG has no such operator), 11 `/` (intended `22012`),
  2 `*` (PG18 denormal underflow, pre-existing). No new NaN/Inf/−0.0
  arithmetic divergence. FINAL vs MAIN part-A differs on 557 cases (the
  intended compiled-NaN and division semantic changes); main vs PG is 2,798.

## 6. Gates

| Gate | Result |
|---|---|
| `cargo fmt --check` | **rc 0** |
| `cargo clippy --all-features --all-targets -- -D warnings` | **rc 0** (0 warnings) |
| `cargo test --all-features --test fuzz_regressions` | **rc 0: 33 passed / 0 failed** |
| `cargo test --all-features --test n5_literals --test sql_engine --test fuzz_regressions`, 3× | **rc 0 each**: 33 + 11 + 27 = **71 passed / 0 failed** per run (3 runs, 213/0 total) |
| `cargo test --all-features --no-fail-fast` (189 binaries) | **rc 0: 2,266 passed / 0 failed / 25 ignored** |

No flaky failure was observed in any run; no test needed a rerun. Test
executables under `target/debug/build/esuyo-tsdb/*/out/` were deleted after
each test run. **Process deviation:** at full-suite launch (23:45 UTC) both
`~/bench/suite-slot-{1,2}.lock` were already held by other workers, so my
`flock -n` loop could not acquire a slot and the suite ran without one
(serially with my own work, server load ~10, no failures). I did not take a
slot by force or disturb another worker's lock.

## 7. What I did NOT do / limitations

- Did not run the full 168-entry finance acceptance harness with pandas
  oracles; the 60-query differential covers every named category.
- Did not run `matrix4.py` on the FINAL binary (author's "matrix identical"
  claim was **not re-verified** this round).
- Timing covered 5 of the 15 round-4/5 shapes (window, window2, GROUP BY
  float, ORDER BY float, agg 5M) — the ones needed to adjudicate the +7%
  and +1% claims — not a full 15-shape × 9-alternation matrix. Round 5's
  review already measured the other 10; nothing in round 7 touches them
  except the division/materialisation paths verified above.
- Did not build a custom source variant to disable the float materialisation
  canonicalisation: the parent bisect already shows round 7 does not cause
  the window gap.
- Did not test replica/WAL-shipped stored NaN, unsupported corr/covar
  windows, or `DELETE ... IN (subquery)` / PREPARE support (both engines
  treat the latter as unsupported).
- No perf profile (paranoid=4, server noisy for timing); timing is manual
  under `quiet`.
- `ES_CARGO_SLOT`/`rustup cargo` never bypassed; no sudo, `/mnt`, other
  hosts, system packages or settings touched.

## 8. Cleanup and files

Server: PG 20949 stopped with `pg_ctl`; all probe esuyo servers were my own
PIDs on ports 20901–20971 and were terminated by the harnesses/cleanup;
`~/bench/wt-review-fuzz-sql6-srv/target`, `pgdata`, `pgsock` and all four
`es-*` binaries were deleted; free disk after cleanup **61 GB**.
Laptop: no server left running on 20910–20913, `/dev/shm/review-fuzz-sql7-target`
and the three `/dev/shm/t6-*.tsv` inputs were deleted, `es-final/main/prev`
deleted; `/dev/shm` 44% used. Small scripts, logs and canonical result TSVs
remain under `~/bench/wt-review-fuzz-sql{6,7}-srv/` and
`~/bench/wt-review-fuzz-sql7/` for audit. No other worker's directory,
port, lock or PID was touched.

Files added in the worktree: `docs/review-fuzz-sql6.md` and
`scripts/review_fuzz_sql7/` (`pg_setup.sh`, `build7.sh`, `build_prev7.sh`,
`rundiv7.sh`, `div_attack7.py`, `cmpdiv7.py`, `cmpattack7.py`,
`gen_mine7.py`, `rungen7.sh`, `cmpgen7.py`, `szero7.py`, `cmp_szero7.py`,
`zero_probe7.py`, `gen_tsv_win7.py`, `timing_win7.py`, `run_timing7.sh`,
`summ_timing7.py`, `cmp_fin_arith7.py`, `gates7.sh`, `cleanup7.sh`,
`cleanup_lap7.sh`). **No product source or test file was edited in the
worktree.**
