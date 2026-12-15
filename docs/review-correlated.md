# Differential review: correlated subqueries, LATERAL, ANY/ALL

**Scope.** `feat/correlated` rounds 1+2 (not on main). Reviewed against a
real **PostgreSQL 18.7** oracle. No product source was changed.

**Set-up.** Private, user-space PG18 on `miguel@192.168.5.40:19900`
(loopback, `~/bench/wt-review-correlated/pgdata`), and the unmodified
`~/bench/review-int13/esuyo-server` copied to
`~/bench/wt-review-correlated/esuyo-server`, listening on `127.0.0.1:19910`
(`--data-dir :memory: --auth trust --user esuyo`). Both were stopped at the
end of the run. Disk use stayed far below the 10 GB cap; ~43 GB remained free.
Harness: `scripts/review_correlated/` (Python + psycopg), results under
`~/bench/wt-review-correlated/runs/` on the benchmark host.

## Method

1. Identical DDL and identical INSERTs are sent to both servers for every
   (random seed, query) case. Four tables `o`, `i`, `o2`, `i2` share a schema
   with `INT`, `TEXT`, `DOUBLE PRECISION`, `NUMERIC(18,4)`, `TIMESTAMP`,
   `TIMESTAMPTZ` columns. Data contains NULLs in every nullable column,
   duplicate correlation keys and values, empty / single-row tables, and ties
   on every ORDER BY key. `tv` is a function of `ts` alone, so a tie on `ts`
   cannot change a projected value (avoids false positives from PG's
   unspecified tie-breaking).
2. 132 queries from `scripts/review_correlated/queries.py` were run on both
   sides with a SIGALRM bound (8 s query, 20 s setup). Result sets are compared
   canonically (sorted unless the query has a unique-key ORDER BY), errors by
   SQLSTATE **class**, and per-column type codes separately.
3. Classes: **A** wrong answer; **B** we error where PG succeeds; **C** we
   succeed where PG errors; **D** type/OID difference with equal values;
   `REFUSED_OK` = clean `0A000` on a documented-refused shape. Wrong answers
   were greedily minimised by deleting rows while the difference persists.
   Findings were appended to JSONL after every comparison.

## Bottom line

| class | count (60 seeds x 132 queries = 7,920) |
|---|---|
| OK | 6,807 |
| D (type/OID) | 360 |
| `REFUSED_OK` | 600 |
| A (wrong answer) | 48 |
| C (we succeed, PG errors) | 105 |
| B | 0 |

All A/C results reduce to **three defects** (plus one precision issue and one
tie-breaking observation). Everything else in the grammar — scalar aggregates
in every position, three-valued `IN`/`NOT IN`, all 12 `op ANY/ALL` subquery
combinations, array ANY/ALL, single mixed EXISTS, LIMIT 1 / reverse-as-of /
timestamp-as-of, LATERAL (comma, CROSS, LEFT, JOIN ON, LIMIT n with ORDER BY),
two-level documented correlation, derived table / CTE / view / join
correlation — matched PostgreSQL on all 60 random datasets.

---

## Defects

### D1 — HIGH, wrong answer: comma/CROSS `LATERAL` aggregate drops the outer row on an empty group

**Minimal repro** (`repros.py` case R1). 1 outer row with no matching inner row:

```sql
CREATE TABLE lo2 (id INT, k INT);
CREATE TABLE li2 (k INT, v INT);
INSERT INTO lo2 VALUES (2, 2);            -- no li2 row with k = 2
SELECT lo2.id, s.m
FROM lo2, LATERAL (SELECT max(li2.v) AS m FROM li2 WHERE li2.k = lo2.k) s
ORDER BY lo2.id;
```

* Expected (PG): `[(2, NULL)]` — an aggregate subquery always produces exactly
  one row, even over an empty group; `count(*)` gives `0`.
* Actual (esuyo): `[]` — the outer row disappears.
* Also wrong for `count(*)`, `count(v)`, `sum`, and any aggregate projection.
  `LEFT JOIN LATERAL ... ON true` is correct; only the comma/CROSS form is
  affected. Minimised from 60 seeds to a single outer row and zero inner rows
  (40 failing cases).
* Cause: the LATERAL derived table is joined on the correlation keys as an
  inner join, so an empty group yields no derived row; the aggregate's
  one-row-per-key guarantee is lost. The scalar-subquery version
  `(SELECT max(...) FROM li2 WHERE ...)` is correct.

### D2 — HIGH, wrong answer: `EXISTS` with two mixed comparisons silently uses different inner rows

**Minimal repro** (`repros.py` case R2):

```sql
CREATE TABLE xo (id INT, k INT, v INT, d DOUBLE PRECISION);
CREATE TABLE xi (id INT, k INT, v INT, d DOUBLE PRECISION);
INSERT INTO xo VALUES (1, 1, 5, 1.5);
INSERT INTO xi VALUES (1, 1, NULL, -2.0), (2, 1, 9, NULL);

SELECT xo.id FROM xo
WHERE EXISTS (SELECT 1 FROM xi
              WHERE xi.k = xo.k AND xi.v > xo.v AND xi.d < xo.d);
```

* Expected (PG): `[]`. Inner row 1 has `v = NULL` (`NULL > 5` is unknown);
  inner row 2 has `d = NULL` (`NULL < 1.5` is unknown). No row satisfies both.
* Actual (esuyo): `[(1,)]`. In the SELECT list it returns `true`; `NOT EXISTS`
  returns `false`.
* One mixed conjunct is correct (`xi.v > xo.v` alone → true, `xi.d < xo.d`
  alone → true). A NULL-free, inner-only second conjunct is also correct.
  Two mixed conjuncts on the **same** column (`xi.v > xo.v AND
  xi.v < xo.v + 10`) happen to work. The failure is specific to **two mixed
  conjuncts on different inner columns**: the rewrite appears to decide each
  comparison independently from per-key MIN/MAX summaries (`max(v) > 5` and
  `min(d) < 1.5`) and combine them, although no single inner row satisfies
  both. The USER-GUIDE documents only *single* mixed comparisons as supported,
  but an unsupported shape must refuse with `0A000`, never return a wrong row.
  Minimised to 1 outer + 2 inner rows (2 failing cases in 60 seeds).

### D3 — HIGH, we succeed where PG raises 21000: scalar subquery with `LIMIT n > 1`

**Minimal repro** (`repros.py` case R5):

```sql
CREATE TABLE sqo (id INT, sym TEXT);
CREATE TABLE sqi (sym TEXT, ts TIMESTAMP, bid DOUBLE PRECISION);
INSERT INTO sqo VALUES (1, 'A'), (2, 'B');
INSERT INTO sqi VALUES ('A', '2024-01-01 01:00:00', 10),
                       ('A', '2024-01-01 02:00:00', 20);

SELECT sqo.id, (SELECT sqi.bid FROM sqi WHERE sqi.sym = sqo.sym
                ORDER BY sqi.ts DESC LIMIT 2) FROM sqo ORDER BY sqo.id;
```

* Expected (PG): SQLSTATE `21000`, "more than one row returned by a subquery
  used as an expression" (for `id = 1`).
* Actual (esuyo): `[(1, 20.0), (2, None)]` — silently returns the **first**
  row of the `LIMIT 2` set.
* Affects the SELECT list, WHERE and inside an aggregate, with both a unique
  and a tied ORDER BY key: 105 class-C results over 5 query shapes (21 seeds
  each). Plain `LIMIT 2` without ORDER BY is refused with a clean `0A000`,
  which is inconsistent with the ORDER BY variant.
* The USER-GUIDE explicitly documents `LIMIT n > 1` with ORDER BY as a
  supported "first row" shape, and `tests/sql_correlated.rs`
  (`limit_n_with_order_by`) asserts the first row. **That test expectation is
  not PostgreSQL semantics** (see "Test-expectation sanity check").

### D4 — LOW, value precision: `avg(int)` renders 19 decimal places, PG renders 20

```sql
CREATE TABLE ai2 (v INT);
INSERT INTO ai2 VALUES (1), (-3), (1);
SELECT avg(v)::text FROM ai2;
-- PG: '-0.33333333333333333333'   esuyo: '-0.3333333333333333333'
```

Reproducible **without correlation**, so this is a general numeric-formatting
difference, not a decorrelation bug. OIDs match (`1700`); the Decimal values
differ by ~3e-20. It surfaced once in the random pass (`scalar_avg`, seed 9).
Other aggregates (`sum`, `min`, `max`, `count`, `array_agg`, `string_agg`) had
identical values.

### Observation O1 — informational: ASOF tie-breaking differs when the tied rows project different values

`... WHERE i.ts <= o.ts ORDER BY i.ts DESC LIMIT 1` with two inner rows tied
on `ts` and different projected `v`: PG returns the first inserted row's
value, esuyo the other one (6 cases in 60 seeds, all `asof_tz` because the
dataset's `tv` is tied to `ts` but not to `atz`). Both choices satisfy SQL,
which leaves tie order unspecified. When tied rows project the **same** value
the engines agree, and a unique second ORDER BY key
(`ORDER BY i.ts DESC, i.v DESC LIMIT 1`) is cleanly refused by esuyo
(`0A000`), so this is not a silently wrong answer. Worth knowing for users
who expect PG's physical tie order; a deterministic tie-break would need to be
added to the ASOF rewrite to make it fully PG-compatible.

### Type/OID differences (class D, not wrong answers)

Values compare equal; only type codes differ. 6 shapes x 60 seeds:

| query shapes | PG | esuyo |
|---|---|---|
| `scalar_case`, `scalar_nested_case`, `not_in_case`, `limit1_no_order`, `limit1_offset` | `23` int4 | `20` int8 |
| `scalar_string_agg` | `25` text | `1043` varchar |

These are deterministic, not data-dependent. Clients binding `int4` may see
`int8` descriptors for CASE/literal subquery results; `string_agg` is reported
as varchar rather than text.

---

## Documented refusals: all clean

10 shapes, 60 seeds each = 600 cases; every one produced a clean `0A000` in
esuyo while PG succeeded (no wrong rows, no hang):

* `UPDATE` / `DELETE` with a correlated scalar, EXISTS, or IN subquery (4);
* row-dependent `LATERAL generate_series(o.lo, o.hi)` (documented refused);
* non-equality correlation in scalar / EXISTS / IN without LIMIT (3);
* `LIMIT n > 1` scalar without ORDER BY;
* correlated subquery in outer-join `ON`;
* skip-level nested correlation that also references the middle alias.

Two notes on the documented support matrix:

* `LATERAL (SELECT ... WHERE i.k = o.k LIMIT 2)` **without** ORDER BY is
  accepted and matched PG on all 60 seeds, even though the USER-GUIDE lists
  "LIMIT inside LATERAL" among refusals. This is a documentation/implementation
  mismatch in the permissive direction; no wrong answer was observed.
* A scalar subquery with a **multi-key** ORDER BY and LIMIT 1
  (`ORDER BY i.ts DESC, i.v DESC LIMIT 1`) is refused with a clean `0A000`;
  acceptable under "everything else stays refused", but it is a useful
  deterministic tie-break users cannot express.

## Test-expectation sanity check

`scripts/review_correlated/sanity.py` rebuilds the TRADES/QUOTES/levels/o2/i2/
o3/i3/kq/tzq constants from `tests/sql_correlated.rs` in Python, runs the same
SQL against PG18, and checks PG against an independent brute-force model
(mirroring the Rust models): **77 / 77 checks passed** (all ANY/ALL array
operator/quantifier/position combinations, as-of and reverse-as-of, EXISTS
mixed, LATERAL fan-out/aggregates/LIMIT 2, HAVING and JOIN ON, NOT IN 3VL,
cardinality 21000, keyed table, timestamptz as-of, derived outer table). Two
portability adjustments were needed in the *harness* only: `ARRAY[NULL]` must
be written `ARRAY[NULL]::bigint[]` for PG, and the `vals` column must be
`TEXT[]`.

**One test expectation is wrong.** `limit_n_with_order_by` in
`tests/sql_correlated.rs` asserts that
`(SELECT q.bid FROM quotes q WHERE q.sym = t.sym ORDER BY q.ts DESC LIMIT 2)`
returns the first of the two quotes; PG raises `21000` instead. The test
encodes esuyo's non-PostgreSQL behaviour (defect D3), so it is not a valid
expectation for a PG-compatibility claim.

## Speed / scaling claims

* **20k x 20k, 40k x 40k, 80k x 80k** (`scaling.py`, esuyo in-memory, 50 keys,
  warm run, ms):

  | shape | 20k | 40k | 80k | 20k→80k |
  |---|---:|---:|---:|---:|
  | `EXISTS` correlated count | 11.7 | 31.2 | 86.0 | 7.3x |
  | scalar aggregate per key (`max`) | 6.7 | 21.3 | 48.3 | 7.2x |
  | as-of scalar (`ts <= ts ORDER BY ts DESC LIMIT 1`) | 7.0 | 21.5 | 44.9 | 6.4x |
  | LATERAL `ORDER BY ... LIMIT 2` | 8.7 | 33.2 | 70.7 | 8.1x |
  | correlated `IN` count | 17.2 | 55.1 | 111.3 | 6.5x |

  4x the rows costs 6.4–8.1x the time (about n^1.3–1.5): clearly
  sub-quadratic, so the documented "not a nested scan" claim holds at these
  sizes. Checksums scaled exactly with row count.
* **Unsupported shapes fail fast** at 20k: non-equality correlation scalar
  0.5 ms (`0A000`), row-dependent LATERAL TVF 0.5 ms (`0A000`) — no hanging.
* **1M x 1M `examples/corr_bench.rs`** (`asof_scalar`, `asof_hand_join`,
  `rev_asof_scalar`, `limit1_window`, `exists_mixed_count`, etc.) was **not
  run**: the timing host `agent@192.168.5.56` has no prebuilt benchmark binary
  under `~/bench/run/quiet`, and building one would require cargo, which is
  forbidden for this review. That speed claim remains unverified.

## Reproducing

On the benchmark host, with PG on 19900 and the server on 19910:

```bash
export PYTHONPATH=$HOME/bench/pyclient:$HOME/bench/wt-review-correlated
python3 -m review_correlated.harness --cases 60 --minimise --out runs/main60b.jsonl
python3 -m review_correlated.repros          # exact minimal repros D1–D4, O1
python3 -m review_correlated.sanity          # 77 PG checks
python3 -m review_correlated.scaling --out runs/scaling.json
```

The local `setup_remote.sh` documents the user-space PG/server set-up; stop
both processes when finished.

## Follow-ups / risks

* D1, D2 and D3 need product fixes; D2 in particular is a silent wrong answer
  outside the documented single-mixed-comparison shape and should refuse
  rather than combine per-column extrema.
* `tests/sql_correlated.rs::limit_n_with_order_by` should be changed to expect
  `21000`, or the implementation/USER-GUIDE "first row" semantics should be
  explicitly labelled as a deliberate, non-PG extension.
* The 1M x 1M benchmark claim is unverified (no binary, no cargo).
* Tie order (O1) is unspecified in SQL; reported for awareness, not as a
  correctness defect.
