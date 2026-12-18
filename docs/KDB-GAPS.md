# kdb+ replacement — what a trading/market-data user still misses

Investigation date: 2026-12-15. Scope: **probe the built server, do not trust
the docs**. Read `docs/KDB-PARITY.md` and `docs/ROADMAP-V2.md` for leads only;
every claim below is backed by a query run against the binary.

## Method

- Binary: `~/bench/next/target/release/esuyo-server` copied to
  `~/bench/wt-kdb-gaps/esuyo-server`, run **loopback only** on
  `127.0.0.1:15432`, `--auth trust`, disk-backed data dir
  `~/bench/wt-kdb-gaps/data`. No builds, no installs, no other hosts.
- Client: `PYTHONPATH=$HOME/bench/pyclient` (psycopg 3.3.10), all SQL sent
  as text through psycopg cursors; timing via `time.perf_counter()`.
- Small deterministic dataset: `trades(ts,sym,px,qty,side,venue)` 10 rows,
  `quotes(ts,sym,bid,ask,bsz,asz)` 6 rows, 2024-01-01/02, including one
  NULL `px` and one NULL-matching symbol. Every expected aggregate was
  recomputed independently in Python (e.g. `stddev_samp(px)` Python
  63.792110274965296 vs SQL 63.792110274965296; `percentile_cont(0.5)`
  expected (103+110)/2 = 106.5, SQL 106.5).
- 10M-row dataset: `perf(ts,sym,px,qty)` loaded with 10,000,000 rows via
  `COPY ... FROM STDIN WITH (FORMAT csv)` in 23.9 s (583 MB data dir),
  timestamp range 2024-02-01 09:30:00 – 12:16:39.999, 50 symbols.
- Nothing left running; only my PID 1527507 was killed at the end.

**Exclusions (already assigned to other workers or queued — not counted
here):** window functions (RANGE frames, ranking, rolling stddev/median),
PRIMARY KEY/upsert/views/CTAS/TRUNCATE/UPDATE FROM, FILTER/DISTINCT ON/
QUALIFY/INTERSECT/EXCEPT/outer joins/ROLLUP/CUBE/EXPLAIN, scalar maths/
string/time functions, aggregates max_by/mode/twap/regr/product/bool/
skew/kurtosis, time zones, TIME/duration types, SQL stored functions.
Where a gap may touch one of those lanes it is marked **check ownership**
and is not ranked as a fresh gap.

---

## Re-verification note (2026-12-15, follow-up pass)

The body below is a historical probe and is **partly stale**. The
following entries are no longer accurate; they were confirmed against
the current source and tests (a fresh binary re-probe of every row was
out of scope for this pass):

- **0.1 "Transactions are not transactions" — IMPLEMENTED (DML on
  in-memory and disk tables).** Explicit transactions stage
  `INSERT`/`COPY FROM` invisibly and `ROLLBACK` discards them.
  In-memory tables run `INSERT`/`UPDATE`/`DELETE`/`UPDATE … FROM`/
  `DELETE … USING` against a private per-session shadow table with
  full commit, rollback, savepoint and read-your-own-writes semantics;
  concurrent committed changes make `COMMIT` fail `40001`. Disk tables
  run `INSERT`/`UPDATE`/`DELETE`/`UPDATE … FROM`/`DELETE … USING`/
  `TRUNCATE` through a sparse per-session overlay (tombstones, update
  patches, staged inserts — no whole-table copy) and publish on
  `COMMIT` as ONE atomic `TxDmlCommit` WAL record (kind 38,
  `docs/WAL-KINDS.md`; standalone `.tx/txdml-<txid>` journal), applied
  identically by manual replication, Raft and crash recovery; a second
  writer touching staged rows waits and rechecks, and commit-time
  PK/UNIQUE validation returns `40001`/`23505` on conflict. DDL inside
  a block still runs immediately after a loud *publish-first* `WARNING`
  and a *not covered by this transaction* `WARNING`; `ROLLBACK` then
  recaps those immediate changes — Phase 2 transactional DDL remains
  open. In-memory shadow commits are node-local (not
  WAL-logged/replicated yet). Design: `docs/design/TRANSACTIONS.md`.
  Wire tests pin this: `tests/transactions_pg.rs`,
  `tests/transactions_repl.rs`, and `scripts/txdml/` proof harnesses;
  unit tests: `src/sql/explicit_tx.rs`. See also
  `docs/reviews/DELETE-IN-TRANSACTION.md`. The original two-connection
  "uncommitted writes are visible" claim does not hold for staged
  INSERTs or in-memory shadow DML.
- **Window functions** (listed under "Exclusions" as missing) are
  IMPLEMENTED: `OVER (…)` frames, ranking, named windows, moving/
  financial functions and typed fast kernels. See `docs/USER-GUIDE.md`,
  `tests/window_fast.rs`, `tests/q11_window.rs`,
  `tests/financial_aggregates.rs`, `tests/financial_moments.rs`.
- **0.3 `SELECT … FOR UPDATE`** is IMPLEMENTED (the inline
  "Status: implemented" note below is correct): table-granularity locks
  with `NOWAIT`/`SKIP LOCKED`/deadlock semantics and `pg_locks` rows;
  `tests/notify_lock_wire.rs`.

Priority/severity rankings in the body were written for the historical
snapshot and should not be reused without re-probing.

---

## Priority 0 — WRONG ANSWERS and CRASH-level correctness

### 0.1 Transactions are not transactions: ROLLBACK is a no-op, uncommitted writes are visible (STALE — see re-verification note above; DML transactional on in-memory and disk tables, Phase 2 DDL still immediate)

**Evidence.** Default psycopg connection (autocommit=False):

```sql
SELECT count(*) FROM trades WHERE sym='RB2';      -- 0
INSERT INTO trades VALUES ('2024-01-05 09:00:00','RB2',5.0,5,'B','Z');
-- driver rollback()  → server ROLLBACK
SELECT count(*) FROM trades WHERE sym='RB2';      -- 1   (expected 0)
```

Two-connection test:

```sql
-- conn A
BEGIN;
INSERT INTO trades VALUES ('2024-01-06 09:00:00','TC',5.0,5,'B','Z');
SELECT count(*) FROM trades WHERE sym='TC';       -- 1 (expected 1)
-- conn B, before A commits
SELECT count(*) FROM trades WHERE sym='TC';       -- 1 (expected 0)
-- conn A
ROLLBACK;
SELECT count(*) FROM trades WHERE sym='TC';       -- 1 (expected 0)
```

`SAVEPOINT s1` / `ROLLBACK TO s1` also fail to undo (`SP` rows = 1 after
rollback to savepoint, expected 0). Explicit `BEGIN`/`ROLLBACK` via SQL
text behave the same.

**Who it hurts.** Every ORM and client: SQLAlchemy sessions, pandas
`read_sql` in a transaction, JDBC, Grafana, and any ingest/ETL that relies
on atomic batches. A failed batch cannot be rolled back, so bad ticks are
committed. This is the single most damaging gap for a trading team.
`docs/ROADMAP-V2.md` §2 admits "ROLLBACK does not undo writes" — the docs
understate it: writes are **visible to other connections before commit**.

**Size.** 40–80 h. Needs undo/MVCC or write buffering, savepoints, isolation,
and replication/WAL determinism.

**Files.** `src/pg/mod.rs`, `src/sql/exec.rs`, `src/sql/mod.rs`,
`src/repl/{apply,log,record}.rs`, `src/wal*`, `tests/` (new transaction
matrix). **<3 h safe: NO — high risk.**

### 0.2 Date/time arithmetic and casts silently return the wrong value

Four independent wrong answers, all on non-empty input:

```sql
SELECT DATE '2024-01-01' + 5 AS d;   -- 2024-01-01 00:00:00  (expected 2024-01-06)
SELECT DATE '2024-01-01' + 1 AS d;   -- 2024-01-01 00:00:00  (expected 2024-01-02)
SELECT TIMESTAMP '2024-01-01' + 5;   -- 2024-01-01 00:00:00  (PG: no such operator)
SELECT ts + 5 FROM trades LIMIT 1;  -- ts unchanged          (silent no-op)
SELECT DATE '2024-01-10' - DATE '2024-01-01';  -- 777600000000000 (ns), expected 9 days
SELECT ts::date FROM trades LIMIT 1;  -- 2024-01-01 09:30:00 (datetime), expected DATE 2024-01-01
```

`CAST(ts AS DATE)` has the same defect. `ts + INTERVAL '1 hour'` does work
(returns 10:30), so the bug is specifically integer arithmetic on
date/timestamp and the `::date` cast — contradicting `KDB-PARITY.md` §2
("TIMESTAMP ± integer is implemented").

**Who it hurts.** Any daily rollup, settlement date, `date - date` day
count, or `ts::date` bucket key. Wrong values are returned with SQLSTATE
success, so downstream systems ingest corrupt dates silently.

**Size.** 3–6 h for these four forms (binary-op evaluator + cast evaluator
+ tests). Borderline; must not disturb working `timestamp ± interval`.

**Files.** `src/sql/expr.rs`, `src/sql/plan.rs` (literal folding),
`src/sql/pg_compat.rs`, `tests/sql/` temporal tests.
**<3 h safe: only for a narrow fix of `date+n`, `date-date`, `::date` with
regression tests; leave timestamp±interval untouched. Otherwise NO.**

### 0.3 `SELECT ... FOR UPDATE` / locking clauses rejected (silently inconsistent with transactional claims)

> **Status: implemented** — table-granularity locks with
> `NOWAIT` (55P03) / `SKIP LOCKED` / deadlock (40P01) semantics and
> `pg_locks` rows; `FOR NO KEY UPDATE`/`FOR KEY SHARE` collapse to
> the stronger modes (documented). See `docs/USER-GUIDE.md`
> ("LISTEN/NOTIFY and SELECT locking clauses") and
> `tests/notify_lock_wire.rs`. The rejection below is historical.

```sql
SELECT * FROM trades FOR UPDATE;
-- FeatureNotSupported: unsupported SQL: locking clauses (FOR UPDATE/SHARE/XML/JSON)
```

**Who it hurts.** ORM row-level locking, concurrency-sensitive order/
position updates. Given 0.1, there is no meaningful locking story at all.

**Size.** 4–8 h surface, but real semantics require 0.1 (40+ h).
**Files.** `src/sql/plan.rs`, `src/sql/exec.rs`, `src/pg/mod.rs`.
**<3 h safe: NO** (rejecting is safe; implementing real locks is not).

---

## Priority 1 — features a kdb+ trader reaches for daily (errors)

### 1.1 Table-valued functions in `FROM` are entirely unsupported

```sql
SELECT * FROM generate_series(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-05', INTERVAL '1 day');
-- FeatureNotSupported: unsupported SQL: table-valued functions in FROM
SELECT * FROM generate_series(1,5);  -- OK: 1..5 (row source only for integer form)
SELECT generate_series(1,3) AS n;    -- FeatureNotSupported: function generate_series
SELECT * FROM unnest(ARRAY[1,2,3]);  -- FeatureNotSupported: FROM item: UNNEST(...)
SELECT * FROM unnest(ARRAY['a','b']) WITH ORDINALITY AS t(x,ord);  -- same
SELECT * FROM crosstab('SELECT ...'); -- table-valued functions in FROM
```

**Who it hurts.** Building calendar/trading-day grids, gap-filling with a
generated spine, `til`-style synthetic series, expanding arrays — all
standard kdb+ patterns. Users must materialise grids client-side.

**Size.** 8–16 h (planner row-source, executor, type inference, tests).
**Files.** `src/sql/plan.rs`, `src/sql/exec.rs`, `src/sql/expr.rs`, tests.
**<3 h safe: NO.**

### 1.2 Correlated subqueries, LATERAL, NATURAL join, ANY/ALL (non-equality)

```sql
SELECT t.ts, (SELECT max(bid) FROM quotes q WHERE q.sym=t.sym) FROM trades t;
-- FeatureNotSupported: correlated subqueries
SELECT ... FROM trades t, LATERAL (SELECT ...) q;
-- FeatureNotSupported: LATERAL derived tables (correlated)
SELECT * FROM trades NATURAL JOIN quotes;  -- NATURAL joins
SELECT ... WHERE px > ANY (SELECT bid FROM quotes);
-- FeatureNotSupported: ANY with an operator other than =
SELECT ... WHERE px > ALL (SELECT bid FROM quotes);  -- expression: px > ALL(...)
```

Plain `IN`/`EXISTS` subqueries, comma joins, `JOIN ... USING` work
(`JOIN USING (sym)` count = 32, verified). `KDB-PARITY.md` already lists
correlated subqueries and `NATURAL` as missing; the **ANY/ALL** limitation
is new here.

**Who it hurts.** "last quote per trade" written as a correlated scalar
subquery instead of `ASOF JOIN`; cross-sectional comparisons.

**Size.** 12–24 h. **Files.** `src/sql/plan.rs`, `src/sql/exec.rs`, tests.
**<3 h safe: NO.** (check ownership: outer joins are a worker's lane)

### 1.3 Catalog objects used by SQLAlchemy reflection and Grafana/JDBC are missing

Sent as SQL text through psycopg:

```sql
SELECT table_name FROM information_schema.tables WHERE table_schema='public';
-- OK: quotes, trades
SELECT table_name, column_name, data_type FROM information_schema.columns ...
-- OK (full 37-column row present)
SELECT * FROM pg_catalog.pg_class/pg_namespace/pg_attribute/pg_type/pg_index/
            pg_constraint/pg_proc/pg_attrdef/pg_description/pg_am/pg_roles/
            pg_database/pg_settings/pg_tables  -- all OK
```

Failures (exact issue shapes from SQLAlchemy/Grafana/JDBC):

```sql
SELECT tc.constraint_name, kcu.column_name
FROM information_schema.table_constraints tc
JOIN information_schema.key_column_usage kcu ON tc.constraint_name=kcu.constraint_name
WHERE tc.constraint_type='PRIMARY KEY' AND tc.table_name='trades';
-- UndefinedTable: table not found: "table_constraints"
SELECT pid, usename, state FROM pg_stat_activity;  -- table not found: "pg_stat_activity"
SELECT pg_is_in_recovery();          -- function pg_is_in_recovery not supported
SELECT txid_current();               -- function txid_current not supported
SELECT pg_current_xact_id();         -- function pg_current_xact_id not supported
SELECT pg_postmaster_start_time();   -- function pg_postmaster_start_time not supported
SELECT pg_typeof(1);                 -- function pg_typeof not supported
```

Whole `information_schema` view family absent: `table_constraints`,
`key_column_usage`, `constraint_column_usage`, `referential_constraints`,
`statistics`, `views`, `sequences`, `domains`, `routines`, `parameters`,
`element_types`. (`pg_locks` now lists held locking-clause locks —
see §0.3 status note.) `pg_catalog.pg_get_expr`,
`pg_get_constraintdef`, `pg_get_indexdef`, `pg_get_userbyid`,
`pg_get_serial_sequence`, `obj_description`, `has_table_privilege`,
`pg_size_pretty`/`pg_relation_size`/`pg_total_relation_size` all work.

**Who it hurts.** SQLAlchemy reflection paths that use `information_schema`
for PK/unique/check constraints; Grafana and JDBC health/monitoring queries;
`pg_typeof` used by generic drivers and code generators. Table/column
listing (the most common path) works, so dashboards still discover tables.

**Size.** 4–8 h for the constraint views; 8–16 h with monitoring views.
**Files.** `src/sql/pg_compat.rs`, `src/sql/catalog.rs`, `src/sql/plan.rs`,
`src/sql/expr.rs`, tests. **<3 h safe: NO.** (check ownership: `pg_typeof`
may be covered by the scalar-functions worker — exclude it if so.)

### 1.4 Window frames: `EXCLUDE`, `GROUPS`, named `WINDOW`, `nth_value`

```sql
SELECT ts, sum(qty) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
       EXCLUDE CURRENT ROW) FROM trades;   -- parse error ... found: EXCLUDE
... OVER (ORDER BY sym GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)  -- window frame units GROUPS
SELECT ... OVER w FROM trades WINDOW w AS (...)  -- named WINDOW definitions
SELECT nth_value(px,2) OVER (...) FROM trades    -- window function nth_value
```

`ROWS BETWEEN` frames, `first_value`/`last_value` work (verified).

**Who it hurts.** Standard SQL analytics written by analysts moving from
PostgreSQL; `EXCLUDE CURRENT ROW` for centred moving averages.
**Size.** 6–12 h. **Files.** `src/sql/plan.rs`, `src/sql/exec.rs`, tests.
**<3 h safe: NO.** **Check ownership: window-functions worker — may already
be in flight; do not duplicate.**

### 1.5 Server-side file loading is refused

```sql
COPY trades FROM '/tmp/data.csv' WITH (FORMAT csv);
-- FeatureNotSupported: COPY to/from a server-side file is not supported; use STDIN/STDOUT
```

**Who it hurts.** kdb+ users used to `0:` / `csv` loading on the server;
batch jobs that stage files on the DB host. Client-side `COPY FROM STDIN`
works well (10M rows in 23.9 s).
**Size.** 4–8 h (path validation, security, atomicity).
**Files.** `src/pg/copy.rs`, `src/sql/exec.rs`, `src/sql/plan.rs`, docs.
**<3 h safe: NO — path-traversal/security risk.**

### 1.6 Aggregates still missing (outside the assigned aggregate lane)

```sql
SELECT bit_and(qty), bit_or(qty) FROM trades;  -- function bit_and
SELECT every(px > 100) FROM trades;            -- function every
SELECT json_agg(sym) FROM trades;              -- function json_agg
SELECT count(DISTINCT (sym,venue)) FROM trades;-- expression: (sym, venue)
SELECT array_agg(sym) FROM trades;  -- OK but returns TEXT literal '{AAPL,...}', not array
```

**Who it hurts.** Cross-sectional distinct counts on (symbol, venue); JSON
export to Grafana/Excel/microservices; array-valued results.
**Size.** 4–8 h (true array type is much larger).
**Files.** `src/sql/expr.rs`, `src/sql/exec.rs`, `src/sql/value.rs`,
`src/types.rs`, `src/pg/`. **<3 h safe: NO.** **Check ownership: `bool`
aggregate worker may cover `every`.**

---

## Priority 2 — performance on 10M rows (measured, 30 s statement timeout)

Most common queries are fast: full count 0.8 ms, 50-symbol grouped
aggregation 31 ms, time-range + group 5.8 ms, VWAP 21 ms, `LATEST ON`
33 ms, `SAMPLE BY 1m` 15 ms, ASOF join 149 ms (10M × 10M, 50 keys),
`count(DISTINCT px)` 49 ms, `percentile_cont(0.5)` 617 ms, `stddev_samp`
by symbol 11 ms. **No common analytics query was unreasonably slow.**

Two outliers:

```sql
SELECT ts, count(*) FROM perf GROUP BY ts ORDER BY ts LIMIT 3;  -- 9983.9 ms
SELECT ts, sym, px FROM perf ORDER BY px DESC LIMIT 10;         -- 5132.4 ms
```

**Who it hurts.** High-cardinality bucket-by-timestamp and unsorted top-N
queries (rare in kdb+ workloads, which use `xbar`/`SAMPLE BY` instead).
**Size.** 4–8 h (top-N heap, streaming hash-agg tuning).
**Files.** `src/sql/exec.rs`. **<3 h safe: possibly for a top-N heap only;
group-by path is riskier.**

---

## Priority 3 — lower-value / already-documented gaps re-confirmed

| Gap | Evidence (actual output) | Who / size / files | <3 h safe |
|---|---|---|---|
| `PIVOT` / `crosstab` | `unsupported SQL: FROM item: trades PIVOT(sum(qty) FOR sym IN (...))` | Cross-sectional reports; 8–16 h; `plan.rs`, `exec.rs` | NO (**check ownership**: query-forms worker has ROLLUP/CUBE, not PIVOT) |
| `CREATE [UNIQUE] INDEX` | `unsupported SQL: statement starting CREATE UNIQUE INDEX ...` | kdb+ `u` attribute / lookup acceleration; 6–12 h; `plan.rs`, `exec.rs`, catalog | NO (PRIMARY KEY worker may cover uniqueness) |
| `SAMPLE BY ... FILL` emits full inter-bucket range | `FILL(0)` on 3 symbols over 2 days → 51 rows (e.g. AAPL 11:00 Jan1–08:00 Jan2 all `0`) | Matches docs ("between a key's first and last bucket"), so **not a bug**; large result sets on wide time ranges; N/A | N/A |
| `mod()` scalar | `unsupported SQL: function mod` | Minor; ~1 h; `expr.rs` | YES, but scalar-functions worker likely owns it |

## What works (verified, so the docs are right about these)

`ASOF JOIN` (ties → later-stored row wins), `LT JOIN`, `TOLERANCE 1m`,
`WINDOW JOIN`/`WJ1` with `RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING`,
`LATEST ON ... PARTITION BY ... WHERE`, `SAMPLE BY` / `ALIGN TO FIRST
OBSERVATION`, `VACUUM`, `CLUSTER BY`, `ALTER TABLE ... SET/DROP SORTED ts`
and `SET GROUPED sym` (correct syntax is without parentheses — the
`KDB-PARITY.md`/`USER-GUIDE` style with `(col)` gives a parse error),
`COPY` STDIN/STDOUT, `wavg`/VWAP, `percentile_cont`, `stddev`/`var`,
`covar`/`corr`, `ema`, basic windows, `ILIKE`, regex `~`, `COALESCE`,
`NULLIF`, `IS DISTINCT FROM`, `NULLS LAST`, `version()`/`current_user`,
Grafana table/column listing, SQLAlchemy `get_columns`/`get_indexes`
(pg_catalog forms), pandas `read_sql_query`.

## Bottom line for "best possible kdb+ replacement by tomorrow"

Within 3 h and low risk, the only safe additions are narrow additive
ones: a handful of client-introspection functions (`pg_is_in_recovery`,
`txid_current`/`pg_current_xact_id`, `pg_postmaster_start_time`,
`pg_typeof`), provided they are not already in the scalar-functions
worker's patch. Everything a trading desk would notice most —
**rollback/atomicity (0.1), date arithmetic correctness (0.2),
table-valued functions (1.1), and SQLAlchemy constraint reflection
(1.3)** — is multi-hour, multi-file work and cannot be done safely by
tomorrow. Fix 0.2 first if only one thing fits: it returns wrong data
silently on every date-bucketing query.
