# Independent review of SQL fuzz fix round 5 (`review/fuzz-sql5`)

Date: 2026-12-16 UTC. Reviewer model: Hy4 (author: Ember; I reviewed round 4
in `docs/review-fuzz-sql4.md`). **Review-only: no `src/` or `tests/` file was
edited in the worktree.** Harnesses added under `scripts/review_fuzz_sql6/`.

Branch: `review-fuzz-sql5` = `fix/fuzz-sql5`, HEAD `53818fd` (merge of
`b8eca9f` round-5 commit with main parent `2866faa`). Start 20:08:49 UTC,
report written before 22:08 UTC. Builds/gates/campaigns on
`miguel@192.168.5.40` in `~/bench/wt-review-fuzz-sql5-srv/` (source copied by
tar; `main` and round-4 sources reconstructed from `git diff HEAD main` /
`git diff HEAD 51ddc04` patches, each applied cleanly with RC 0). Timing on
`agent@192.168.5.56` in `~/bench/wt-review-fuzz-sql5/`, TSVs on `/dev/shm`.
PostgreSQL 18.7 (C locale, `datcollate=C datctype=C`) on server port **20550**.
All cargo commands used the leader's `flock`/slot rules; all measurements
used `~/bench/run/quiet`.

## 0. Verdict

**NO-GO as-is.** The round-4 speed blocker is genuinely fixed: the 100M-float
filter and 50M predicate COUNT are within ~2% of `main` and the old binary
(was +187%/+103% on round 4). Gates are green and no *new* wrong-value class
appeared in 42,680 comparison queries or the window matrix. However, the
deliberate float division-by-zero change introduces a **new HIGH regression
against both PostgreSQL and `main`**: because the typed/slice kernels raise
`22012` eagerly while building a vector, any query with a zero divisor in a
row that is later *filtered out* now errors, where PG and `main` return a
value (§2). This is a real wrong-answer/error class on ordinary finance
queries (`SELECT a/b FROM p WHERE b<>0`, `avg(bsz*1.0/(bsz+asz))` with a
filtered zero), not an accepted NaN/NULL spelling difference. It should be
fixed (check the divisor only on surviving rows, or document that the
semantic change is accepted by the owner) before merge.

Other findings: `window` +8.4% and `GROUP BY float` +12.6% vs `main` (both
pre-existing from round 4, not new in round 5); `COPY 5M` +4.2% is likely
noise (§3). Signed-zero GROUP BY/DISTINCT key (`-0` vs PG `+0`) is also
pre-existing from round 4 (§4).

Severity summary:

| ID | Severity | Finding |
|---|---|---|
| F-5-1 | **HIGH / merge blocker** | Eager `22012` on rows eliminated by WHERE/filters: errors where PG and `main` return values (§2) |
| F-5-2 | MED | `window` +8.4% vs `main` (pre-existing round-4, confirmed real, not only vs int14) (§3) |
| F-5-3 | MED | `GROUP BY float` +12.6% vs `main` (pre-existing round-4) (§3) |
| F-5-4 | LOW | `COPY 5M` +4.2% vs `main`; high variance, likely noise (§3) |
| F-5-5 | LOW | `-0.0` used as GROUP BY / DISTINCT zero key (round-4, carried forward) (§4) |
| INFO | — | Round-4 filter/COUNT blocker fixed; gates green; computed-NaN and window-combo coverage improved |

## 1. THE MERGE — is any finance behaviour of `main` lost?

Source inspection of the resolved merge region (`git diff b8eca9f 53818fd --
src/sql/expr.rs`): the hand reconciliation **added** `F64Src` (Num/Dec) to
the Float/Real typed kernels, replacing `num_col(lv)?`/`num_col(rv)?` and
`a.get_f64(i)` with `f64_src()`/`a.get(i)` so exact-decimal vectors
(`px*1.0`, `bsz*1.0/(bsz+asz)`) take the fast float kernel instead of
per-row `Decimal`. `check_float_overflow` (22003) is present in the scalar
path (`expr.rs:1963`), the generic typed loop (`expr.rs:6278`) and
`zip_arith` (`expr.rs:6236`). All four named kernels exist in HEAD:
`cmp_f64_const_hit` (988), `cmp_f64_slice_const` (5715),
`count_star_pred` (`exec.rs:18762`), `sum_long_f64_const_filtered`
(`exec.rs:19746`). No finance fast path was deleted.

**60-query finance differential** (`finance5.py`, branch vs `main`,
byte-for-byte canonical results; SAMPLE BY with FILL NULL/PREV/LINEAR/CONST,
LATEST ON, ASOF JOIN ± TOLERANCE, window VWAP and running sums, decimal sums
`sum(qty*1.0)` and `avg(bsz*1.0/(bsz+asz))`, float sums, weighted aggregates,
empty groups, division with zeros/NULL/NaN/Inf/-0.0): **54/60 identical**.
The 6 differences are exactly: `A07` stddev/var last-ulp (both finite,
1-bit), and `F04`, `G06`, `G10`, `H06` (division by `0.0::double` now errors
instead of returning `+Inf`) plus `G07` (`NaN/0` now returns NaN instead of
NULL) — all the intended division semantics of §2. **FILL(LINEAR) counts,
weighted aggregates, decimal fast paths, ASOF/LATEST/window VWAP are
byte-identical to `main`.** I did not separately run `main`'s finance unit
test binaries; the branch's full suite (§5) includes them and is green.

## 2. THE DIVISION-BY-ZERO DECISION — every path vs PG 18.7 and `main`

I enumerated 392 queries (`divzero.py`) across: scalar literals (16×16 float
`/`, plus 100 float `%`), spelling distinctions (`x/0`, `x/0.0`, bare numeric,
`::numeric`, `::double`), slice-kernel table scans, `sum(a/b)`, `WHERE a/b>1`,
`GROUP BY`/`ORDER BY`/`DISTINCT a/b`, `INSERT..SELECT`, window sums, SAMPLE
BY, and the typed float-over-numeric kernel; operands include ±0.0, NULL,
NaN, ±Inf. Results were run on branch (`es-new`), `main`, round-4 (`es-r4`)
and PG 18.7.

PG 18.7 behaviour (verified directly): `1/0.0::float8`, `-1/0`,
`0.0/0.0` → `ERROR 22012`; `NULL/0` → NULL; `NaN/0` → NaN; finite nonzero
divisor → IEEE value. `x%y` on float8 is **unsupported** by PG (42883) —
esuyo's `%` is a documented extension.

| Path | `main` | branch (= round 4) | PG 18.7 | Branch vs PG |
|---|---|---|---|---|
| `SELECT 1.0::double/0.0::double`, `x/0`, `0.0/0`, `Inf/0` | ±Inf or NULL | **ERR 22012** | ERR 22012 | **matches** |
| `SELECT 'NaN'::double/0.0::double` | NULL | **NaN** | NaN | **matches** |
| `SELECT NULL::double/0.0::double` | NULL | NULL | NULL | matches |
| slice scan `SELECT a/b FROM p` (zero divisor anywhere) | per-row Inf/NaN→NULL | ERR 22012 | ERR 22012 | matches |
| `sum(a/b)`, `WHERE a/b>1`, `GROUP BY`/`ORDER BY`/`DISTINCT a/b`, window, SAMPLE BY, `INSERT..SELECT` with a zero divisor in the input | value/NULL rows | ERR 22012 | ERR 22012 | matches |
| **filtered query with zero divisor in a discarded row** (`SELECT a/b FROM p WHERE id=1`, `WHERE b<>0`) | **5.0 / Inf** | **ERR 22012** | **5.0 / Inf** | **F-5-1: errors where PG returns a value** |
| typed kernel `0/0` over numeric operands | NULL (NaN→NULL) | ERR 22012 | ERR 22012 | matches |
| float `%` extension | value/NULL | value/NULL / ERR 22012 on zero | unsupported 42883 | pre-existing extension |
| denormal underflow `5e-324/500`, `5e-324*5e-324` | 0 | 0 | ERR 22003 (PG18 underflow) | pre-existing (arith5) |

Counts: branch vs PG 104 differing signatures = 96 `%` extension + 8
table/typed `ERR` cases (5 of which are F-5-1; the other 3 are SAMPLE BY /
typed probes where the PG twin was itself invalid or esuyo-only). `main` vs
PG 223 differences, i.e. the branch **fixes** 119 direct-division cases and
keeps all non-error cases identical. `es-new` and `es-r4` are byte-identical
on all 392 div probes, so F-5-1 was introduced in round 4, carried unchanged
through the merge — but it is new **relative to `main`**, which is the merge
target.

Minimal repro (all three engines, `CREATE TABLE p(id int,a float8,b float8)`
with rows `(1,10,2),(2,9,0),(3,NaN,0),(4,NULL,0),(5,Inf,3)`):
`SELECT a/b FROM p WHERE id=1` → branch `ERR 22012`, `main` `[(5.0,)]`, PG
`[(5.0,)]`; `SELECT a/b FROM p WHERE id=3` (NaN/0) → branch ERR, PG NaN.
Cause: `zip_arith` (`expr.rs:6232`) and the generic typed loop
(`check_float_divisor`, `expr.rs:1974`) raise on `q==0.0` for *every* element
of the gathered vector before the filter mask is applied; `main` produced
Inf/NaN values and filtered afterwards, so no error surfaced. Workaround in
user SQL is `NULLIF(b,0)`, which works on the branch, but existing finance
queries with `WHERE divisor<>0` or `CASE WHEN divisor=0` now break.

**Owner-facing paragraph:** The branch intentionally makes float division by
zero an error (`22012`) instead of returning infinity/NaN-as-NULL, matching
PostgreSQL for a *direct* `x/0.0` (`NaN/0` still returns NaN, `NULL/0` still
NULL). That part is correct and fixes a real divergence on `main`. But the
engine evaluates the whole vector of `a/b` before applying a WHERE mask, so a
zero divisor in any *non-output* row now aborts the whole query. PostgreSQL
(and `main`) evaluate only surviving rows: `SELECT a/b FROM t WHERE b<>0`
returns values on both, and errors on the branch. So the change trades one
divergence for another, and the new one is an error on a very common finance
idiom. Fix by deferring the divisor check to the surviving rows (or by only
erroring when the row reaches the result), or have the owner explicitly
accept the behaviour.

Typed and scalar paths now agree everywhere I tested (both use
`check_float_divisor`; `zip_arith` inlines the same test), and direct
division matches PG. The only residual "errors where PG returns a value" is
F-5-1 (and PG18 denormal underflow, which is the opposite: PG errors where
esuyo returns 0, pre-existing). No path was found that returns NULL where PG
errors for division.

## 3. SPEED — old / round-4 / new / `main`, 9 alternations × 15 shapes

Laptop, `~/bench/run/quiet`, 9 alternating rounds (odd: new→main→r4→old;
even reversed), 4 binaries × 15 shapes × 9 = 540 timed shapes. `A =
~/bench/review-int14/esuyo-server` (round-3 old), r4 = rebuilt `51ddc04`,
new = this HEAD, main = reconstructed `main`. Identical SQL/data to the
round-4 table; TSVs on `/dev/shm`, `:memory:` tables, medians of per-shape
repetitions. Separators: `pct=(new/main−1)*100`.

| Shape | old med | r4 med | main med | new med | new/main | new/old | r4/main |
|---|---:|---:|---:|---:|---:|---:|---:|
| LIKE scan 1M | 0.6370 | 0.6067 | 0.6439 | 0.6220 | −3.4% | −2.4% | −5.8% |
| INSERT 100k | 4.8327 | 4.9067 | 4.9012 | 4.7849 | −2.4% | −1.0% | +0.1% |
| agg 5M | 0.0075 | 0.0071 | 0.0074 | 0.0067 | −9.5% | −10.7% | −4.1% |
| COPY 5M | 1.2711 | 1.2643 | 1.2480 | 1.2998 | **+4.2%** | +2.3% | +1.3% |
| **window** (1M, ROWS 10 preceding) | 0.0776 | 0.0821 | 0.0758 | 0.0822 | **+8.4%** | +5.9% | +8.3% |
| window2 (ROWS 2..2) | 0.0958 | 0.0825 | 0.0918 | 0.0818 | −10.9% | −14.6% | −10.1% |
| agg 50M | 0.0614 | 0.0613 | 0.0615 | 0.0600 | −2.4% | −2.3% | −0.3% |
| **GROUP BY float** 1M/1000 keys | 0.0121 | 0.0131 | 0.0119 | 0.0134 | **+12.6%** | +10.7% | +10.1% |
| SAMPLE BY 1h 1M | 0.0110 | 0.0111 | 0.0108 | 0.0111 | +2.8% | +0.9% | +2.8% |
| ASOF 1M×100k | 0.0242 | 0.0253 | 0.0221 | 0.0226 | +2.3% | −6.6% | +14.5% |
| LATEST ON 1M | 0.0206 | 0.0206 | 0.0202 | 0.0207 | +2.5% | +0.5% | +2.0% |
| ORDER BY float LIMIT 10 | 0.0149 | 0.0147 | 0.0147 | 0.0146 | −0.7% | −2.0% | +0.0% |
| **filter 100M floats** | 0.0189 | 0.0610 | 0.0189 | 0.0193 | +2.1% | +2.1% | +222.8% |
| **COUNT predicate 50M** | 0.0375 | 0.0768 | 0.0371 | 0.0380 | +2.4% | +1.3% | +107.0% |
| float join | 0.0707 | 0.0726 | 0.0704 | 0.0715 | +1.6% | +1.1% | +3.1% |

- The round-4 blocker is **fixed**: filter and COUNT are +2.1%/+2.4% vs
  `main` and +2.1%/+1.3% vs `old`, with very tight per-round variance
  (filter new 0.0192–0.0194). Round 4 was +187%/+103% vs `old`. The
  branch-free `cmp_f64_const_hit`/`cmp_f64_slice_const`/`count_star_pred`
  kernels deliver the claimed restoration.
- **window +8.4% vs `main` is real and not just vs int14** (new range
  0.0810–0.0839, main 0.0735–0.0776; no overlap). r4 is +8.3% vs main, so
  it is pre-existing from round 4, not introduced by the merge.
- **GROUP BY float +12.6% vs `main`** is also real (new median 0.0134,
  main 0.0119; r4 +10.1%, old +0.7%) — pre-existing from round 4. Absolute
  cost is ~1.5 ms on a 1M table.
- The author's **ASOF +15%** sighting is **not** a new-vs-main finding: new
  is +2.3% vs main; the +14.5% is r4-vs-main and is gone in the merged
  branch. Author's "window +6–8%" is confirmed (+8.4%).
- COPY 5M +4.2% exceeds 3% but is a single-rep mutating shape with high
  variance (new 1.264–1.379, main 1.199–1.359, r4 and old also >main);
  treat as noise, not a regression.

All numbers collected with binaries built before/independently of each other
from the same target dir; no timing run was killed by the 10-minute quiet
cap; laptop load was ≤2 and `/dev/shm` stayed below 6 GB during timing.

## 4. CORRECTNESS

- **`proof5.py` (author's 22,680 queries), rerun on my own build**: 15
  variants × 18 constants × 6 ops × 2 orientations × 7 forms, branch vs PG
  18.7. After dropping the sequence column the two files are **byte-identical
  (0 diff lines)**.
- **Fresh 20,000-query set, different seed** (`gen_mine.py`, seed 777123 vs
  author's 20261216): comparisons with NaN/Inf/NULL/−0.0 constants in both
  orientations, BETWEEN, IN, CASE, COALESCE, GROUP BY float, ORDER BY float,
  DISTINCT, window sums, and a computed-NaN subquery. Branch vs PG: 2,189
  differing queries; `main` vs PG: 2,003. Set comparison: **1,426 branch-only
  mismatches — all signed-zero (`-0` vs PG `+0`) GROUP BY/DISTINCT keys**,
  confirmed present in `es-r4` but absent in `main` (so F-5-5 is a round-4
  carry-over, not new); **1,240 `main`-only mismatches fixed** (computed NaN
  in the subquery comparison path, now matching PG); remainder last-ulp
  window-sum text. No new NaN/NULL wrong-answer class.
- **`matrix4.py`, different seed 424242, 4,200 combinations** (fragment
  modes/bounds/EXCLUDE/partitions/sources/datasets): branch 2,616 OK (627
  both-error), 512 PG-OK/ES-error (unsupported corr/covar windows, numeric
  RANGE offsets), 17 wrong-value (2 NaN, 2 Inf, 9 finite, 4 NULL/value).
  `es-r4` is **identical** on all counts, so none of these are round-5
  regressions; `main` reports 2,518 unsupported but 0 wrong-value, i.e. the
  branch adds wide EXCLUDE/GROUPS window support and the 17 boundary
  mismatches are the known round-4 frame/EXCLUDE class.
- **Float arithmetic differential** (`arith5.py`, 2,000 literal + 400 table
  rows × 5 ops): branch vs PG 357 differing keys = 344 float `%` (PG has no
  such operator, pre-existing extension) + 11 `/` and 2 `*` PG18 denormal
  underflow errors (PG errors, esuyo returns 0; pre-existing). `main` vs PG
  1,198 — dominated by computed NaN reported as NULL, which the branch
  fixes. No new NaN/Inf/-0.0 arithmetic regression.
- Division enumeration is in §2; finance differential in §1.

## 5. GATES (once each, server)

| Gate | Result |
|---|---|
| `cargo fmt --check` | **rc 0** |
| `cargo clippy --all-features --all-targets -- -D warnings` | **rc 0**, 0 warnings |
| `cargo test --all-features --test fuzz_regressions` | **rc 0: 31 passed / 0 failed** |
| `cargo test --all-features --no-fail-fast` (suite slot 1) | **rc 0: 2,241 passed / 0 failed / 25 ignored** (188 test binaries) |

No flaky failure observed; no re-run needed. Test executables under
`target/debug/build/esuyo-tsdb/*/out/` were deleted after each run.

## 6. What I did NOT do / limitations

- Did not run `main`'s finance **unit-test binaries** separately (behavior
  was compared with 60 live SQL queries on both binaries instead).
- Did not run the full 168-entry finance acceptance harness with pandas
  oracles (pandas is unavailable on the server user-space Python); the
  60-query set covers every category named in the task.
- Did not test replica/WAL-shipped stored NaN, WINDOW JOIN value parity, or
  `FILL(PREV/LINEAR)` against a PG translation — esuyo-only syntax.
- PG `%` on float and PG18 denormal underflow are accepted pre-existing
  divergences; corr/covar window aggregates remain unsupported on both.
- `ES_CARGO_SLOT`/`rustup cargo` were never bypassed; no system packages,
  sudo, `/mnt`, or other hosts were touched.

## 7. Cleanup and files

Server: PG 20550 stopped with `pg_ctl`; all probe servers (ports
20561, 20562, 20571–20573) were my own PIDs and were terminated; all seven
of my ports verified closed. `~/bench/wt-review-fuzz-sql5-srv/target`
(the only target dir, 2.4 GB), the four binary files (`es-new`, `es-main`,
`es-r4`, `es-newfinal`), and the `pgdata`/`pgsock` dirs were deleted; only
small logs/results and the reconstructed `src*` trees remain under
`~/bench/wt-review-fuzz-sql5-srv/`. Laptop: no server or harness process
left running, TSVs on `/dev/shm` and the `bins/` executables deleted,
small scripts/logs in `~/bench/wt-review-fuzz-sql5/` retained. Test
executables deleted after every test run. Disk free after cleanup: server
75 GB, laptop `/dev/shm` 27 GB.

Files added in the worktree: `docs/review-fuzz-sql5.md` and
`scripts/review_fuzz_sql6/` (`build_all.sh`, `gates6.sh`, `gen_mine.py`,
`divzero.py`, `finance5.py`, `gen_tsv6.py`, `timing7.py`, `timing6.sh`,
`timingr6.sh`, `matrix4m.py` is a generated port-patched copy on the server
only). No product source or test file was edited in the worktree.
