# Differential SQL fuzzing vs PostgreSQL 18.7 — findings

**Campaign:** grammar-based seeded generator (`scripts/fuzz_sql/`) running
the same randomized dataset and the same generated queries on
`esuyo-server` (release build of this branch) and on a user-space
**PostgreSQL 18.7** oracle, comparing typed results (values, NULLs,
per-column type OIDs), raw wire text (simple protocol, exact strings),
and binary-format results (extended protocol, psycopg3 binary cursors).
Floats are compared with relative tolerance `1e-9`; rows are compared
in order only when the query has a total `ORDER BY`, otherwise sorted.

**Volume:** 40,942 generated query pairs in the bulk campaign
(450 datasets × ~85 queries, seeds 0–449; every query run on both
engines = 81,884 typed executions), plus a 2,551-pair storage-state
rerun. Binary-format checks ran on every 7th typed-OK query and
raw-text checks on every 5th (by query index). **No crashes or hangs
were observed** in 43,493 query pairs (8 s per-query alarm; a server
death would have been recorded as class CRASH — count 0).

**Bulk class counts** (typed-text comparison; KNOWN = matches already
tagged documented deviations, see §4):

| Class | Meaning | Count |
|---|---|---:|
| OK | canonical match | 26,618 |
| A | wrong answer | 2,396 |
| B | esuyo errors, PG succeeds (incl. SQLSTATE-class diffs) | 2,376 |
| C | esuyo succeeds, PG errors (missing error) | 635 |
| D | values equal, type OID / raw text differs | 937 |
| KNOWN | documented deviation (tagged) | 8,445 |
| CRASH | server/connection death | 0 |

Raw-text-only differences: 139 (on the typed-OK subset).
Binary-format-only differences: 26. Distinct finding records after
pattern dedup: 1,198 (bulk) — these collapse to the root-cause
clusters in §2. Occurrence counts below are bulk-campaign executions
showing the cluster (a query can appear in two clusters only where
noted).

No product source was changed in this task (see §5). All minimal
repros below were verified by hand against both live servers with
psycopg (typed and, where stated, binary/raw) in addition to the
bulk generator.

---

## 1. How to re-run

```sh
# PostgreSQL 18.7 oracle (user space, loopback; server host)
export PGBIN=$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin
export LD_LIBRARY_PATH=$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu
$PGBIN/initdb -D ~/bench/wt-fuzz-sql-srv/pgdata --encoding=UTF8 --no-locale --auth=trust --no-instructions
$PGBIN/pg_ctl -D ~/bench/wt-fuzz-sql-srv/pgdata -l ~/bench/wt-fuzz-sql-srv/pg.log \
  -o "-p 19751 -h 127.0.0.1 -k $HOME/bench/wt-fuzz-sql-srv/pgsock \
      -c shared_buffers=32MB -c jit=off -c fsync=off \
      -c synchronous_commit=off -c timezone=UTC -c io_method=sync" start -w

# esuyo-server release build (Linux host, flock -s, CC wrapper on PATH)
cd ~/bench/wt-fuzz-sql-srv/src
flock -s -w 1800 ~/bench/bench.lock timeout 1700 \
  cargo build --release --locked --bin esuyo-server

# campaign (the harness starts/stops only its own esuyo-server on 19760)
cd scripts
PYTHONPATH=$HOME/bench/pyclient:$PWD \
python3 -m fuzz_sql.harness \
  --esuyo-bin ~/bench/wt-fuzz-sql-srv/target/release/esuyo-server \
  --pg-port 19751 --esuyo-port 19760 \
  --seeds 450 --phases mem,disk \
  --binary-every 7 --raw-every 5 --dml-every 10 \
  --minimize --minimize-max 30 \
  --out ~/bench/wt-fuzz-sql-srv/report.json
```

Unit tests (no servers needed): `python3 -m unittest fuzz_sql.test_fuzz_sql`
(from `scripts/`; 23 tests).

Generator coverage (`gen.py`, deterministic per seed): expressions over
`int2/int4/int8`, `real`, `double`, `numeric(18,4)` + unconstrained
`numeric`, `text`, `bool`, `date`, `time`, `timestamp`, `timestamptz`,
`uuid` (interval/json/array are expression-only types in this engine);
operators and scalar functions with NULLs and edge values (0, −1,
min/max-ish, ±Inf, empty string, unicode — NaN stored to a float column
is the documented sentinel case, probed separately); CASE /
COALESCE / NULLIF / GREATEST / LEAST; casts incl. typmods; LIKE / ILIKE /
regex / SIMILAR TO; string and date functions (`date_trunc`, `extract`,
`age`, `to_char`, `date_bin`); WHERE three-valued logic; GROUP BY /
HAVING with aggregates incl. `FILTER`, `DISTINCT`, `string_agg` /
`array_agg … ORDER BY`, `percentile_cont/disc WITHIN GROUP`, `median`
(via the PG `percentile_cont` translation), GROUPING SETS; window
functions with ROWS/RANGE/GROUPS frames and EXCLUDE; joins (inner/left/
cross/comma/USING/NATURAL/self/RIGHT/FULL); subqueries (scalar, IN,
EXISTS, ANY/ALL, equality-correlated, lateral probe); CTEs; set
operations; ORDER BY NULLS FIRST/LAST + LIMIT/OFFSET/FETCH; DISTINCT /
DISTINCT ON; VALUES; `generate_series` / `unnest`; JSON/array
expressions; interval arithmetic; error cases (SQLSTATE class compared);
DML `RETURNING` probes on a reset `dml` table (all matched).

Extensions with hand-written PG translations: `SAMPLE BY` vs
`date_bin` + GROUP BY; `SAMPLE BY … FILL(NULL)` vs `generate_series`
per-key span + LEFT JOIN; `LATEST ON` vs `DISTINCT ON … ORDER BY ts DESC,
id DESC`; `ASOF JOIN` (incl. `TOLERANCE`) vs `LEFT JOIN LATERAL …
ORDER BY q.ts DESC, q.qid DESC LIMIT 1`; `mavg(x,2)` vs trailing
`ROWS BETWEEN 1 PRECEDING AND CURRENT ROW` window avg (finite-case
semantics verified by hand probe).

**Not generated** (explicit gaps): `FILL(PREV)`, `FILL(LINEAR)`,
`FILL(<const>)` (only `FILL(NULL)` has a translation), and
`WINDOW JOIN` (no PG translation was implemented; ASOF/LATEST/SAMPLE/
FILL/mavg cover the other extensions). Correlated subqueries beyond
equality, LATERAL, and `WITH RECURSIVE` are generated but tagged
known-unsupported by the harness (they return `0A000`).

Storage states: the bulk ran in-memory; the disk rerun (30 datasets,
seeds ≡ 0 mod 6 of 0–179, fixed after a first attempt — see §3) rotated
**plain-disk, sealed, compressed, clustered (`CLUSTER BY (s)` + seal),
mutated (DELETE/UPDATE + VACUUM)** with identical logical data on both
sides (SEAL/COMPRESS run only on esuyo; the newest day's partition stays
open under `COMPRESS TABLE t`). The class profile was the same in
every state and no storage-specific cluster appeared (§3).

---

## 2. Root-cause clusters (ranked)

Severity: **HIGH** = wrong answer or client-visible failure on valid
SQL; **MED** = wrong/missing error or rejected valid SQL with a clean
error; **LOW** = type/text-format drift with equal values.

### HIGH — wrong answers

| # | Cluster | Occ. | Minimal repro (PG → esuyo) |
|---|---|---:|---|
| H1 | `LIKE`/`ILIKE` pattern `"%"` fails on subjects starting with `%` | ~293¹ | `SELECT '%_' LIKE '%'` → PG `true`, esuyo `false` (also ILIKE; `'%_' ILIKE '%%'` is `true`, `'%' ILIKE '%'` is `true`, `'abc' ILIKE '%'` is `true`) |
| H2 | `age()` borrows the wrong month's length (off-by-one days; negative day components possible) | 480 | `SELECT age(timestamp '2024-03-01', timestamp '2024-01-31')::text` → PG `1 mon 1 day`, esuyo **`1 mon -1 day`**; also `age('2024-01-01','2023-06-15')` → PG `6 mons 16 days`, esuyo `6 mons 17 days` |
| H3 | `stddev`/`var_*` over floats containing ±Inf returns finite garbage instead of NaN | ~236² | `SELECT stddev(f8) FROM t GROUP BY b` on a group containing `1e10`, `Inf`, `0.1` → PG `nan`, esuyo `5000000000.358334` / `0.0` / `0.0547…` depending on group |
| H4 | Window/moving aggregates: a finite frame returns NULL when an earlier prefix contained ±Inf (prefix-subtraction NaN poison) | 480 (mavg) + window-A rows | `avg(f8) OVER (… ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)` partitioned by bool: PG row `0.1`, esuyo `NULL` for the finite suffix frame. Moving-average form: after an `Inf, -Inf` pair, later finite `mavg` windows return `NULL` instead of finite values |
| H5 | `ARRAY \|\| ARRAY` (and `ARRAY \|\| elem`) concatenates as **text**: `'{1,2}{3}'` (OID 25) instead of an array | 480 | `SELECT ARRAY[1,2] \|\| ARRAY[3]` → PG `[1,2,3]` (int4[], 1007), esuyo `'{1,2}{3}'` (text, 25); `ARRAY[1] \|\| 9` → `'{1}9'` |
| H6 | Binary-format `array_agg` results are undecodable by psycopg (text bytes sent under a binary format) | 26 binary-only | `SELECT b, array_agg(i4 ORDER BY id) FROM t GROUP BY b` with a **binary** cursor → psycopg error `unexpected number of dimensions 2068731212 exceeding the maximum allowed 6` (the first text bytes `'{1,…'` read as ndims). Text format returns correct lists |
| H7 | Aggregate/expression float NaN results become NULL (`Inf + -Inf`, `Inf * 0`, `avg`/`sum` over mixed infinities) | ~200³ | `SELECT avg(f8) FROM t` over a group with `Inf` and `-Inf` → PG `nan`, esuyo `NULL`; `SELECT 'Infinity'::double precision * 0.0` → PG `nan`, esuyo `NULL` |

¹ `like` 194 + `where` 44 + the LIKE-driven share of `case` A (55).
² All agg-A queries whose SQL contains stddev/var (includes H7-shaped
rows where esuyo returns 0.0). ³ agg non-stddev float-A + window NaN
rows + expression `Inf*0` cases; overlaps H3/H4 by construction of the
generator templates.

Notes per cluster:

- **H1** — mechanism found in source: `like_match`
  (`src/sql/expr.rs:4240`) tests literal equality
  (`pattern[pi] == value[si]`) *before* the `'%'` wildcard branch
  (lines 4253–4261), so a subject whose current char is `%` matches the
  wildcard *literally* and consumes it, after which the rest of the
  subject cannot match. Any pattern starting with `%` is affected when
  the subject starts with `%`. Fix direction: check `pattern[pi] == '%'
  && pattern[pi] != escape` before literal equality.
- **H2** — `age_interval` (`src/sql/tz.rs:2345`) borrows
  `days_in_month` of the month *preceding the later date* (lines
  2375–2381). PostgreSQL borrows the length of the *earlier* date's
  month, which also keeps the day component non-negative for
  month-end cases. Esuyo can emit negative days (`1 mon -1 day`).
- **H3** — Welford accumulator (`src/sql/exec.rs:15734`,
  `welford_push`): with ±Inf inputs the running mean/M2 go NaN and the
  finalizer apparently maps that to a finite value (0.0 in several
  groups, a plausible-looking stddev in others) instead of NaN.
- **H4** — window aggregate kernels (`src/sql/exec.rs`, window frame
  evaluation) appear to compute frames after the current row as
  (total − prefix), so a NaN prefix (from an earlier `Inf + -Inf`)
  poisons finite suffix frames that a direct frame sum gets right.
  The plain cumulative-frame cases degrade to H7 (NaN → NULL).
- **H5** — the `||` operator has no array–array overload in expression
  planning/evaluation (`src/sql/plan.rs` / `expr.rs`): both operands
  are rendered to text and concatenated. `cardinality(ARRAY[…])` also
  returns `bigint` (OID 20) where PG returns `int` (23) — class D,
  same area.
- **H6** — `src/pg/mod.rs:1953` (`field_format_for_type`) documents the
  intent to report array/jsonb fields as text so clients use text
  loaders; on the path serving `array_agg` results under a binary
  Bind the payload is still sent with a binary format code (the
  observed ndims garbage `2068731212` = `0x7B31…`, i.e. `"{1…"`).
  Text-format clients are unaffected; binary clients (psycopg binary
  cursors, asyncpg-style) fail hard. Worth checking every
  `Array(_)`-typed result path, not just literals
  (`SELECT ARRAY[1,2]` under binary was not separately probed).
- **H7** — engine-wide float-NaN→NULL sentinel semantics applied to
  *computed* results. Storage NaN→NULL is the documented deviation
  (§4); whether aggregate/expression NaN should also collapse is the
  open design question already flagged P0 in
  `docs/review-pgoracle.md`. Grouped here because it accounts for the
  bulk of remaining float-A rows once H3/H4 are separated: PG `nan`
  vs esuyo `NULL` in `avg`/`sum`/window-avg/`Inf*0`.

### MED — missing errors (class C) and rejected valid SQL (class B)

| # | Cluster | Occ. | Detail |
|---|---|---:|---|
| M1 | Float division by zero silently returns ±Inf/`NaN`→NULL instead of `22012` | 186 + ~6 expr | `SELECT 1.0::double precision / 0` → PG `22012`, esuyo `inf`. (Numeric literal `1.0/0.0` does error in esuyo; the float8-typed form does not.) |
| M2 | `sqrt(-1)`, `ln(-1)` return NULL instead of `2201F`/`2201E` | 181 / 175 | `SELECT sqrt(-1.0)` → PG `2201F cannot take square root…`, esuyo `NULL` (NaN→NULL again, but PG *errors*). |
| M3 | Invalid casts accepted: `bool→int/numeric/float`, `int→bool`, `time→timestamp/date`, `date→time` (42846 in PG) | 86 (11 patterns) | e.g. `CAST(b AS bigint)` → PG `42846`, esuyo returns 0/1 per row. Also `CAST('Infinity'::float8 AS numeric(18,4))`: PG `22003`, esuyo succeeds (3 occ). |
| M4 | Window `EXCLUDE …` frame clause is a **parse error** (`42601`) | 480 | `… GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES` → PG ok; esuyo `42601 parse error … found: EXCLUDE` (not even `0A000` unsupported). |
| M5 | Window `GROUPS` frame unit unsupported (`0A000 … only ROWS/RANGE`, `src/sql/plan.rs:10074`) | 135 | Valid PG rejected cleanly. |
| M6 | Bare TVF alias in comma join rejected: `generate_series(1,2) g` → `42703 unknown column "g"` | 480 | `… FROM t, generate_series(1,2) g ORDER BY id, g` fails; `AS g(v)` works. Alias handling for comma-join TVFs. |
| M7 | JSON existence operators `?`, `?\|`, `?&` are parse errors (`42601 … found: ?`) | 480 | `'{"a":1}'::jsonb ? 'a'` → PG `true`, esuyo parse error. (`->`, `->>`, `@>`, `jsonb_build_object`, `jsonb_extract_path_text` all matched.) |
| M8 | `to_char(float, …)` refuses *any* non-finite value in the column (`0A000 numeric special values are not supported`, `src/sql/scalar_extra.rs:632`) | 480 | PG renders `'###.##'` for Inf; esuyo rejects the whole query if one row is special. `to_char(numeric/timestamp)` matched. |
| M9 | `initcap(text)` unsupported (`0A000`) | 54 | PG returns ASCII-folded title case under the C-locale oracle. |

### LOW — type OID / text-format drift (class D, values equal)

| # | Cluster | Occ. | Detail |
|---|---|---:|---|
| L1 | `sign(int)`, `floor(int)`, `ceil(int)` return `bigint` where PG returns `double precision` | ~798 | e.g. `ceil(i4)` → PG `2147483647.0` (701), esuyo `2147483647` (20). Propagates through CASE/GREATEST result typing (the bulk of `case` D). Also `cardinality(ARRAY[…])` bigint-vs-int (in `arr1`, masked by H5 there). |
| L2 | Raw text float formatting: PG scientific notation vs esuyo full decimal | 139 raw-only | `1e+20` vs `100000000000000000000`; `1.734723475976807e-18` vs `0.000000000000000001734723475976807`; `9.223372036854776e+18` vs `9223372036854776000`. Same doubles, different text. Typed (binary/text-decoded) values agree. |
| L3 | Numeric scale in `least`/`greatest` text: `0.0000` vs PG `0` | (in L2 subset) | `least(i2, n)` typed-equal Decimals, text differs by trailing zeros from typmod propagation. |
| L4 | Float→int cast of ±Inf: both error, SQLSTATE class differs | 20 | PG `22003`, esuyo `42804 cannot cast non-finite…`. Clients branching on class 22 mis-handle. |
| L5 | `real` widening in float8 arithmetic differs at ~1.5e-8 relative | ~10 | `f4 + 0` where `f4=0.1::real`: PG `0.10000000149011612`, esuyo `0.1`; conversely `coalesce(f4, 0.1)` shows the mirror image. Float4→float8 conversion goes through shortest-text in one direction here. Above the 1e-9 tolerance, flagged A by the harness; arguably formatting-class. |

### Extensions verdict

`SAMPLE BY` (1h/1d/30m) matched `date_bin`+GROUP BY except where the
bucket `avg(f8)` hit H7; `FILL(NULL)` matched the per-key series
translation under the same caveat; `LATEST ON` matched `DISTINCT ON`
(incl. no regression of the LATEST-ON-numeric-NULL bug from
OWN-DATA-ROUGH-EDGES #14 in these templates — `f8` was projected;
numeric projection under LATEST ON was not specifically templated, a
gap); `ASOF JOIN`/`TOLERANCE` matched the LATERAL translation on all
generated cases; `mavg` matched on finite data (H4 covers the
special-value failures).

---

## 3. Storage states

First disk attempt errored at setup for sealed/compressed/clustered
datasets (45 setup errors, harness bug: it tried to `SEAL` unclustered
tables — this engine requires `CLUSTER BY` for sealing,
USER-GUIDE §Clustering; no product defect). The corrected rerun
(30 datasets, 2,551 queries, setup_errors 0) rotated all five states:

| Storage | Queries | OK | A | B | C | D | KNOWN |
|---|---:|---:|---:|---:|---:|---:|---:|
| plain (disk) | ~510 | 352 | 23 | 29 | 6 | 10 | rest |
| sealed | ~510 | 327 | 32 | 31 | 8 | 10 | rest |
| compressed | ~510 | 327 | 31 | 29 | 9 | 5 | rest |
| clustered | ~510 | 332 | 31 | 29 | 9 | 8 | rest |
| mutated (DELETE/UPDATE/VACUUM) | ~510 | 327 | 32 | 30 | 6 | 10 | rest |

Same clusters in every state (spot-checked finding-by-finding); no
sealed/compressed/clustered-only wrong answers surfaced in this
subset. Mutated-state DML (delete/update rows, vacuum) did not change
any result class. Caveat: `COMPRESS TABLE t` leaves the newest day
open, and only table `t` was clustered/sealed/compressed (`u`/`q`
plain) — storage-state coverage of join-partner tables is a gap.

## 4. Known / documented deviations confirmed (not counted as defects)

Tagged KNOWN in the bulk (8,445 executions): TEXT columns reporting
`varchar` OID 1043 vs PG `text` 25 (4,883); `stddev`/`var` over
int/numeric returning `double` vs PG `numeric` (682; values within
tolerance); correlated subqueries beyond decorrelated shapes, LATERAL,
`WITH RECURSIVE` → `0A000` (480 each, tagged by generator);
expression-level NaN/UUID-zero/int-minima sentinel probes (480 each:
`'NaN'::float8` → NULL, all-zero UUID cast → `22003`, `(-32768)::smallint`
→ `22003`); BOOL columns storing no NULL (`42804` on insert — probed,
not in bulk dataset); `upper`/`lower` Unicode folding vs C-locale PG
(45 occ, counted A by the harness but documented deviation #14);
`date '2262-04-11' + interval` exceeding the nanosecond range
(179 occ B, documented #15).

## 5. Regressions vs the earlier PG-oracle review — now fixed

Re-checked live and **not reproduced** (were in
`docs/review-pgoracle.md`): integer overflow now errors `22003`
instead of widening; `extract` returns `numeric`; `sum(DISTINCT …)`
works; `ANY`/`ALL(ARRAY…)` works; `RIGHT`/`FULL` joins work;
`INTERSECT`/`EXCEPT` work; `to_char(numeric,…)` works; numeric
division scale matches PG (`1::numeric/3`); `avg(bigint)` over a
bigint column is exact numeric (large-value probe:
`avg` of `9223372036854775807/…805` = `…806`); `timestamp::text` has
no spurious `.000000`; `FILTER`, ordered `string_agg`, `DISTINCT ON`,
`generate_series` (int/timestamp), window ROWS/RANGE frames, `age`
except H2, interval/date arithmetic all matched on generated cases.

## 6. Minimization and artefacts

Row-level delta debugging (greedy `t`-row removal, both engines
reloaded per trial) ran for the first 30 distinct A/B/C findings;
minimal row sets are stored in the report JSON (`minimal.row_sql`).
Top clusters above were additionally hand-minimized to the one-line
SQL repros in §2 (daily-driver probes kept with the campaign notes).
The full machine-readable report (`report.json`, findings with
seed/SQL/PG-vs-esuyo rows) and the rerun report were produced by the
harness runs in §1; the harness itself is the durable artefact:

- `scripts/fuzz_sql/gen.py` — dataset + grammar generator (seeded)
- `scripts/fuzz_sql/compare.py` — canonical comparison / classification
- `scripts/fuzz_sql/harness.py` — drivers, raw-text client, storage
  states, minimizer
- `scripts/fuzz_sql/test_fuzz_sql.py` — 23 unit tests

**Product source changes: none.** Every cluster above is left for a
fix round; the closest to a one-liner (H1 `like_match` branch order,
H2 `age_interval` borrow month) are documented with their likely
sites in §2 but were deliberately not patched here (task rule:
report, don't fix, except trivial fixes with regression tests — the
age fix in particular changes a shared interval helper whose
name-only justification above should be validated against PG's
algorithm for month-end/leap cases before landing).

## 7. Limitations

- Generated `FILL(PREV/LINEAR/const)` and `WINDOW JOIN` cases are
  absent (no PG translation implemented) — extension coverage is
  SAMPLE BY / FILL(NULL) / ASOF / LATEST ON / mavg only.
- LATEST ON with NUMERIC projection (OWN-DATA #14 shape) not templated.
- Binary/raw checks only ran on typed-OK queries (by design, to avoid
  double-counting); binary coverage is therefore a subset (~1/7 of
  queries) and only psycopg binary cursors were used (no asyncpg/JDBC).
- Query-level delta debugging is manual (row-level is automated);
  a few A clusters may share one root cause the generator templates
  blur (noted where suspected, e.g. H7).
- Oracle locale is C (`initdb --no-locale`): `upper`/`lower`/`initcap`
  differences for non-ASCII are partly locale artifacts (but documented
  as engine behaviour regardless).
- Sealed/compressed rerun: `t` only, newest partition uncompressed,
  6 datasets per state — storage-state sampling is thin.
- Timings/loads from the shared machines were not used for any
  conclusion.
