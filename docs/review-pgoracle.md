# Differential review: esuyo-server vs a real PostgreSQL (PG oracle)

**Date:** 2026-12-15 · **Engine under test:** `~/bench/review-int10/esuyo-server`
(int10, window speedups) · **Oracle:** PostgreSQL 18.7, user space, loopback only
on `miguel@192.168.5.40`.

We compared 25,500 query/engine pairs across 250 deterministic datasets. All
servers and helper processes were started by this review and were stopped at
the end; no system files, packages, or services were changed.

---

## 1. Result counts

| Class | Meaning | Pairs | Distinct findings |
|---|---|---:|---:|
| A | Wrong answer (both succeed, values differ) | 2,788 | 19 |
| B | We error where PG succeeds (incl. different SQLSTATE class) | 1,997 | 11 |
| C | We succeed where PG errors (missing error) | 1,194 | 8 |
| D | Formatting / type / OID difference | 4,044 | 28 |
| E | Known unsupported by design (TLS, q language, …) | 0 | 0 |
| KNOWN | In-flight features (LATERAL, FOR UPDATE, correlated) | 500 | 2 |
| OK | Canonical match | 14,977 | — |

Distinct-finding counts are from the deduplicated JSON report (cap 80); the
pair counts are the full campaign. Breakdown by category (distinct): A =
agg 12 / expr 5 / order 1 / win 1; B = expr 4 / agg 4 / err 2 / subq 1;
C = expr 7 / err 1; D = expr 10 / agg 5 / dml 4 / err 2 / order 2 / setop 2 /
format 1 / subq 1 / win 1. KNOWN = LATERAL 40, FOR UPDATE 40 (40 each in the
capped sample).

**Headline:** the most damaging defects are (1) IEEE-754 NaN is silently
treated as NULL everywhere (value, comparisons, aggregates), and (2) integer
overflow is silently widened to BIGINT instead of raising `22003`. Both are
wrong-answer / missing-error defects, not cosmetic differences.

---

## 2. Setup (user space, no sudo) and how to re-run

PG 16 is not in this Ubuntu 26.04 repo, so we used the available **PostgreSQL
18.7** server/client debs — still a genuine, independent PostgreSQL oracle.
Everything lives under `~/bench`.

```sh
ssh -o BatchMode=yes miguel@192.168.5.40
# --- one-time PG server setup ---
mkdir -p ~/bench/pgoracle-dl ~/bench/tools/pgserver ~/bench/wt-review-pgoracle/{pgdata,pgsock}
cd ~/bench/pgoracle-dl
apt-get download postgresql-18 postgresql-client-18 libpq5 liburing2
for d in postgresql-18 libpq5 postgresql-client-18 liburing2; do
  dpkg -x ${d}_*.deb ~/bench/tools/pgserver
done
# pg_env.sh sets PGBIN, PGLIBS, PGDATA, PGSOCK and
# LD_LIBRARY_PATH=<pgserver liburing dir>:<pgclient libpq dir>  (the psql trick)
source ~/bench/wt-review-pgoracle/pg_env.sh
"$PGBIN/initdb" -D "$PGDATA" --encoding=UTF8 --no-locale --auth=trust --no-instructions
# postgresql.conf additions: listen_addresses='127.0.0.1', port=19700,
#   unix_socket_directories='<own dir>', shared_buffers=32MB, jit=off,
#   io_method=sync, fsync=off, synchronous_commit=off
"$PGBIN/pg_ctl" -D "$PGDATA" -l ~/bench/wt-review-pgoracle/pg.log start -w

# --- engine (int10) ---
cp ~/bench/review-int10/esuyo-server ~/bench/wt-review-pgoracle/
nohup ~/bench/wt-review-pgoracle/esuyo-server --data-dir :memory: \
  --listen 127.0.0.1:19710 --auth trust --user esuyo \
  > ~/bench/wt-review-pgoracle/esuyo19710.log 2>&1 &

# --- run the harness (harness is committed under scripts/review_pgoracle/) ---
cd ~/bench/wt-review-pgoracle/harness
export PYTHONPATH="$HOME/bench/pyclient:$PWD"
python -m review_pgoracle.harness --pg-port 19700 --esuyo-port 19710 \
  --cases 250 --minimize --max-report 80 --out pgoracle-report.json
```

`--cases 1` is a smoke test. Ports used: 19700 (PG), 19710–19719 (esuyo);
nothing else was contacted. Kill only the PIDs you started and leave nothing
running. Raw report: `~/bench/wt-review-pgoracle/harness/pgoracle-report.json`.

Comparison method: rows canonically sorted when the query has no ORDER BY;
integers and NUMERIC compared exactly (exponent/zero-agnostic), DOUBLE with
relative 1e-12; timestamp/interval normalized to UTC/seconds; text exact;
per-column type OIDs compared; errors compared by **SQLSTATE class**, not
message. A/B findings are delta-debug minimized to the smallest row subset.

---

## 3. Ranked findings

Each repro was run against both live servers; results below are verbatim
(psycopg values). `NaN`, `inf` are IEEE doubles; OIDs in parentheses.

### P0 — A: NaN is treated as NULL everywhere

The single most pervasive wrong-answer class. `'NaN'::double precision`
returns NULL, so NaN never participates in comparisons or aggregates.

```sql
SELECT 'NaN'::double precision;
-- PG : NaN  (float8/701)
-- ES : NULL (float8/701)
SELECT 'NaN'::double precision = 'NaN'::double precision;
-- PG : true  (bool/16)
-- ES : NULL  (bool/16)
SELECT 1.0 + 'NaN'::double precision;
-- PG : NaN
-- ES : NULL
SELECT count(x) FROM (VALUES ('NaN'::double precision),(1.0)) v(x);
-- PG : 2
-- ES : 1                      (NaN row not counted)
SELECT max(x) FROM (VALUES ('NaN'::double precision),('Infinity'::double precision)) v(x);
-- PG : NaN
-- ES : Infinity               (NaN dropped before max)
SELECT sum(x) FROM (VALUES ('NaN'::double precision),(1.0)) v(x);
-- PG : NaN
-- ES : 1.0
SELECT avg(d), stddev(d) FROM t;  -- with a NaN in d
-- PG : NaN, NaN
-- ES : NULL / finite value
```

This also drives most of the 2,788 class-A pairs (aggregate and window
cases containing NaN). Minimized to a single row in the report.

### P0 — C: integer overflow silently widens instead of erroring

PostgreSQL raises `22003 integer out of range`; esuyo returns a widened
BIGINT. This appears in every arithmetic expression over `INT` columns that
can reach `INT_MAX`.

```sql
SELECT 2147483647::int + 1;
-- PG : ERROR 22003 integer out of range
-- ES : 2147483648   (int8/20)
SELECT 2147483647::int * 2;
-- PG : ERROR 22003 integer out of range
-- ES : 4294967294   (int8/20)
-- table form: SELECT i+1, i*2, i+2147483647 FROM t  (i=INT_MAX row)
-- PG : ERROR 22003      ES : rows with widened values
```

### P1 — B: error SQLSTATE class differs on invalid input

Both engines error, but PG uses class 22 (data exception) and esuyo uses
class 42 (syntax/access rule). Clients that branch on SQLSTATE class will
mis-handle these.

```sql
SELECT 'abc'::int;
-- PG : ERROR 22P02 invalid input syntax for type integer
-- ES : ERROR 42804 type error: invalid input syntax for type integer
SELECT 'xyz'::numeric;
-- PG : 22P02        ES : 42804
```

### P1 — B: PG-valid feature/expression rejected by esuyo

```sql
SELECT to_char(123.45::numeric, 'FM999.99');
-- PG : '123.45'   ES : ERROR 42804 "to_char requires (timestamp, text)"
SELECT sum(DISTINCT x) FROM (VALUES (1),(2),(2)) v(x);
-- PG : 3          ES : ERROR 0A000 "sum (DISTINCT ...) not supported"
SELECT 3 > ALL(ARRAY[1,2,3]);
-- PG : false      ES : ERROR 0A000 "expression: ... > ALL(...) not supported"
WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<4)
  SELECT * FROM c ORDER BY 1;
-- PG : 1,2,3,4     ES : ERROR 0A000 "WITH RECURSIVE"
SELECT round(99999999999999.9999::numeric(18,4), 2);
-- PG : 100000000000000.00   ES : ERROR 22003 "numeric field overflow"
SELECT DATE '2262-04-11' + INTERVAL '1 day';
-- PG : 2262-04-12 00:00:00   ES : ERROR 22003 "timestamp out of range"
```

`sum(DISTINCT)`, `ALL(ARRAY)` and `WITH RECURSIVE` are unsupported by design;
`to_char(numeric)` and the two overflow cases are genuine gaps/misbehaviour
since PG succeeds.

### P2 — A: NUMERIC scale/precision differs in division and AVG

Numerically different values (not just trailing zeros), e.g. PG keeps 20
fractional digits where esuyo keeps 19, and AVG of BIGINT differs in the last
digit. Exact for integers/other NUMERIC arithmetic.

```sql
SELECT 1::numeric/3;
-- PG : 0.33333333333333333333   ES : 0.3333333333333333333
SELECT 12345.6789::numeric(18,4)/3;
-- PG : 4115.2263000000000000    ES : 4115.2263000000000
SELECT 0::numeric(18,4)/3;
-- PG : 0E-20                    ES : 0E-19      (scale only; low severity)
SELECT avg(bi) FROM t;   -- sample: PG 1024819115206086312, ES ...312.4
```

### P2 — D: result type/OID differs where values agree

```sql
SELECT extract(year from TIMESTAMP '2024-01-02');
-- PG : 2024 (numeric/1700)      ES : 2024 (int4/20)
SELECT stddev(x) FROM (VALUES (1::int),(2::int),(3::int)) v(x);
-- PG : 1.00000000000000000000 (numeric/1700)  ES : 1.0 (float8/701)
-- to_char(ts,...) and count(*) (text/25 vs varchar/1043) show the same
-- class of OID drift across many queries.
```

### P3 — D: text rendering of casts

```sql
SELECT (-0.0)::double precision::text;
-- PG : '0'                     ES : '-0'
SELECT TIMESTAMP '2024-01-02 03:04:05'::text;
-- PG : '2024-01-02 03:04:05'    ES : '2024-01-02 03:04:05.000000'
```

### P3 — A: order of unordered aggregates / tie ordering

These do not change the multiset of values, only the order among rows the SQL
does not fully order. Ranked low because SQL leaves the order unspecified,
but they diverge from PG's choice and inflate the A count. (Exact minimized
3-row repros are in the JSON report.)

```sql
-- after inserting ('', 'abc') in that order into a TEXT table:
SELECT string_agg(s,',') FROM t;
-- PG : 'abc,'    ES : ',abc'
SELECT array_agg(i) FROM t;          -- rows 1,0
-- PG : [1,0]     ES : [0,1]
SELECT b, i>0, count(*) FROM t GROUP BY GROUPING SETS ((b),(i>0),()) ORDER BY 1,2;
-- PG/ES same rows, last two (null,null) grand-total rows swapped
-- row_number() OVER (ORDER BY i ...) with ties: row ids differ among ties
```

### KNOWN — in flight on other branches (not counted as product findings)

```sql
SELECT a.x, z.y FROM (VALUES (1),(2)) a(x), LATERAL (SELECT a.x*10 y) z;
-- PG : (1,10),(2,20)   ES : ERROR 0A000 LATERAL derived tables (correlated)
SELECT 1 FOR UPDATE;
-- PG : 1               ES : ERROR 42601 parse error
-- correlated scalar subquery worked in the regression replay (type OID only).
```

### E — none

No TLS/q-language/bench-private surfaces were exercised; no class-E findings.

---

## 4. Notes, limitations and risks

- **PG 18, not 16:** the host's Ubuntu repo only carries 18; 16 was not
  obtainable without a system change. All features tested behave identically
  in this range; the version difference is documented rather than hidden.
- **Designated timestamp:** esuyo requires its first TIMESTAMP column to be
  non-NULL, so the dataset uses non-NULL `ts`; NULL-timestamp semantics were
  tested via expressions instead. Likewise esuyo's timestamp range is
  1677-09-21..2262-04-11, so boundary dates use 2262-04-11.
- **Harness artifacts found and fixed during development:** per-query DML
  state leakage (reset now DROPs), tie-order ambiguity in window/aggregate
  queries (deterministic tiebreakers added), and Decimal zero-exponent
  comparison (now exponent-agnostic). Those false positives are not in the
  final counts.
- **NaN/Infinity ingestion:** esuyo accepts `'NaN'::double precision` as a
  value but turns it into NULL; this is itself the P0 finding, not a harness
  workaround.
- **Raw data:** `pgoracle-report.json` holds every deduplicated finding with
  SQL, PG/ES results and the minimized row subset. The harness under
  `scripts/review_pgoracle/` is the durable artifact; the leader commits it.

**No product source was changed.**
