# Independent review: `feat/constraints` against PostgreSQL 18.7

Date: 2026-12-15
Worktree: `review-constraints` (branch `feat/constraints`)
Oracle: PostgreSQL 18.7 on `192.168.5.40:19650`
Engine under test: `esuyo-server` debug build (`cargo build --features server`) on `192.168.5.40:19651`; release build for timing on `192.168.5.56`.

No product source or product tests were modified. The review harness lives in
`scripts/review_constraints/` (`common.py`, `targeted.py`, `copy_probes.py`,
`race_probe.py`, `crash_probe.py`, `seeded_diff.py`).

## Gate results on the branch

| Gate | Result |
|---|---|
| `cargo fmt --all -- --check` | PASS (exit 0) |
| `cargo clippy --all-features --all-targets -- -D warnings` | PASS (exit 0) |
| `cargo test --all-features --no-fail-fast` | **FAIL (exit 101)** |

Only one test failed:

```
test alter_validation_errors ... FAILED
thread 'alter_validation_errors' panicked at tests/schema_alter.rs:424:18:
expected error for "ALTER TABLE t ALTER COLUMN n SET DEFAULT now()", got Command { tag: "ALTER TABLE", rows_affected: 0 }
test result: FAILED. 28 passed; 1 failed; 1 ignored
```

This is a real bug: volatile default expressions are accepted without checking that
they convert to the column type. PostgreSQL rejects the DDL with `42804`; esuyo accepts
the `ALTER`/`ADD COLUMN` and only fails later on the first `INSERT` that uses the default.

```sql
CREATE TABLE sd (ts TIMESTAMP, n LONG);
ALTER TABLE sd ALTER COLUMN n SET DEFAULT now();   -- PG: ERROR 42804; esuyo: ALTER TABLE
INSERT INTO sd (ts) VALUES ('2020-01-01 00:00:00'); -- esuyo: ERROR 42804 at INSERT time
```

Same for `ALTER TABLE t ADD COLUMN c LONG DEFAULT now()`. A matching type
(`TIMESTAMP DEFAULT now()`) works; the check is simply missing for expression defaults.

## Findings (highest severity first)

### H1. Concurrent INSERT can commit a row that violates a newly added CHECK / NOT NULL

`execute_alter` runs `constraints::validate_existing` before taking the replication
write lock/barrier/publish path (`src/sql/exec.rs:7366` vs `:7446`). Writes are not
blocked while validation scans the table, and the new enforcement state is published
only after validation/apply. A row committed in that window survives after the ALTER
reports success.

Repro: `scripts/review_constraints/race_probe.py` on a 150,000-row table, inserting a
violating row from a second connection while `ALTER TABLE ... ADD CONSTRAINT ck CHECK (v > 0)`
or `ALTER TABLE ... ALTER COLUMN v SET NOT NULL` runs.

Actual (repeatable, delays 5–60 ms):

```text
{"trial": 1, "kind": "check", ... "alter": {"ok": true}, "insert_during": {"ok": true},
 "violating_rows_after": 1,
 "probe_after": {"ok": false, "sqlstate": "23514",
                 "message": "new row for relation \"race_check_1_c770\" violates check constraint \"ck\""}}
```

Same for `SET NOT NULL` (`race_setnn.out`: `violating_rows_after: 1`, subsequent
INSERT rejected `23502`). At delay 0 the INSERT landed before validation and the ALTER
correctly failed with `23514`/`23502`; at delays 5–60 ms the ALTER succeeded while a
violating row was committed before enforcement became visible.

Expected (PG 18): the DDL cannot publish with a violating row present; concurrent INSERT
either passes validation (impossible for this row) or is rejected once the constraint
commits. Result: a table with a published CHECK/NOT NULL that already contains violating
rows, and a backup/restore or snapshot then carries the bad data forward.

Evidence: `race_check.out`, `race_setnn.out`.

### H2. `UPDATE ... SET <generated_col> = DEFAULT` writes NULL instead of recomputing

For a generated column, `eval_update_assignments` first builds an assignment output for
the explicit `DEFAULT` expression (`Value::Null` at `src/sql/exec.rs:5772-5781`), then
the generated-recompute block appends the recomputed values to the *already present*
output vector (`:5820-5830`). The vector becomes `[NULL, computed...]`, so matched rows
receive NULL/misaligned values.

Repro:

```sql
CREATE TABLE ug (ts TIMESTAMP, a LONG, g LONG GENERATED ALWAYS AS (a * 2) STORED);
INSERT INTO ug (ts, a) VALUES ('2020-01-01 00:00:00', 3), ('2020-01-01 00:00:00', 4);
UPDATE ug SET g = DEFAULT;
SELECT a, g FROM ug ORDER BY a;
```

PG: `(3,6), (4,8)`. Esuyo: `(3,NULL), (4,NULL)` (`targeted3.out` case
`update_generated_default`). The same bug appears in the COPY/INSERT probe's
`update_gen_set_default` step (`copy_probes2.out`, row id=1 `g NULL`). Normal updates
that change source columns do recompute generated columns correctly.

### H3. `ALTER TABLE ... RENAME TO` drops constraint enforcement from the live handle

`apply_rename_table_record` constructs the renamed `TableHandle` from schema, cluster,
PK, version and visible map, but never carries over `EnforcementState`
(`src/schema_alter.rs:4020-4051`). The sidecar `<table>.constraints` is renamed on disk
(`rename_table_fs`, `:4253`), so a clean restart/reopen restores enforcement — until then
the renamed table accepts every invalid row and returns NULL generated values.

Repro (`targeted3.out` `rename_table_enforcement`):

```sql
CREATE TABLE rt (ts TIMESTAMP, id LONG NOT NULL, a LONG CHECK (a > 0),
                 g LONG GENERATED ALWAYS AS (a * 2) STORED);
INSERT INTO rt (ts, id, a) VALUES ('2020-01-01 00:00:00', 1, 3);
ALTER TABLE rt RENAME TO rt_r;
INSERT INTO rt_r (ts, id, a) VALUES ('2020-01-02 00:00:00', 2, -1);  -- PG 23514; esuyo accepted
INSERT INTO rt_r (ts, id, a) VALUES ('2020-01-02 00:00:00', NULL, 2); -- PG 23502; esuyo accepted
INSERT INTO rt_r (ts, id, a) VALUES ('2020-01-03 00:00:00', 3, 4);   -- esuyo stored g=NULL
```

The same defect is visible in `rename_column_expr_updates` after the table rename step:
the post-rename row `(x=6, b=7)` has `g NULL` instead of `13`
(`targeted3.out`). Because `RenameTable` replay also builds a fresh handle without
enforcement state, followers/replicas applying a rename suffer the same live loss until
restart. Severity: HIGH (silent constraint bypass after a routine DDL).

### H4. `ADD COLUMN` with a non-constant default on a non-empty table violates the new column's own constraints

`ALTER TABLE t ADD COLUMN c TIMESTAMP NOT NULL DEFAULT now()` succeeds on existing rows
but fills existing rows with NULL, even though the new column is NOT NULL; PG evaluates
the default for each existing row. `ADD COLUMN r LONG DEFAULT random()` likewise leaves
existing rows NULL on esuyo while PG fills each row with a value.

Repro (`targeted3.out` `add_column_volatile_not_null`):

```sql
CREATE TABLE av (ts TIMESTAMP, id LONG);
INSERT INTO av VALUES ('2020-01-01 00:00:00', 1), ('2020-01-02 00:00:00', 2);
ALTER TABLE av ADD COLUMN c TIMESTAMP NOT NULL DEFAULT now();
SELECT id, c IS NULL FROM av ORDER BY id;
-- PG: (1,f),(2,f); esuyo: (1,t),(2,t)
```

After the ALTER the table metadata carries NOT NULL (`c` is not nullable in
`information_schema.columns`) yet existing rows have `c IS NULL`; a subsequent
`INSERT` omitting `c` fills now() correctly. A constant default
(`ADD COLUMN c LONG NOT NULL DEFAULT 7`) behaves correctly and matches PG
(`add_column_not_null_const_default` passes), so the failure is specific to
expression/volatile defaults during the existing-row rewrite.

### H5. `ADD COLUMN ... CHECK (new_column)` fails on a non-empty table

`ALTER TABLE ac ADD COLUMN c LONG DEFAULT 5 CHECK (c > 0)` returns `42703 unknown column: "c"`
on a table with rows (PG succeeds and validates/fills rows). On an empty table the same
statement succeeds (both `add_column_check_new_col` and `add_column_check_empty_table` in
`targeted3.out`). The likely cause is `validate_existing` compiling the newly added
CHECK against the old schema (`src/sql/exec.rs:7366`).

### H6. NaN is treated as NULL for REAL / DOUBLE PRECISION

Engine `REAL`/`DOUBLE PRECISION` uses NaN as the NULL sentinel. Consequently
`INSERT ... 'NaN'` into a nullable column stores NULL (PG stores NaN), and a NOT NULL
column rejects `'NaN'` with `23502` (PG accepts and stores NaN).

Repro (`targeted3.out` `types_boundaries`):

```sql
CREATE TABLE tb2 (x DOUBLE PRECISION NOT NULL, y REAL NOT NULL);
INSERT INTO tb2 VALUES ('NaN', 'NaN');
-- PG: INSERT 0 1, SELECT x::text,y::text => ('NaN','NaN')
-- esuyo: ERROR 23502 not-null constraint
```

Nullable `r`/`f` columns in the same test also converted both `'NaN'` values to NULL.
Infinity, -0.0, numeric overflow, empty/unicode text matched PG. This is a pre-existing
storage-format semantic, but it directly breaks NOT NULL/CHECK behavior for NaN and
should be documented or fixed before claiming PG parity.

### H7. `INSERT ... ON CONFLICT` on a generated-column table fails `428C9`

`execute_insert_on_conflict` re-submits materialised proposed rows including the
generated column with an explicit value, so the generated-column DML guard rejects the
statement. PG accepts the upsert and computes the generated value.

Repro (`targeted3.out` `upsert_proposed_invalid`):

```sql
CREATE TABLE up_g (k LONG PRIMARY KEY, a LONG, b LONG GENERATED ALWAYS AS (a * 2) STORED);
INSERT INTO up_g (k, a) VALUES (1, 3);
INSERT INTO up_g (k, a) VALUES (2, 4) ON CONFLICT (k) DO UPDATE SET a = 5;
-- PG: INSERT 0 1 (row k=2,a=4,b=8); esuyo: ERROR 428C9
--   "cannot insert a non-DEFAULT value into generated column \"b\""
```

`copy_probes2.out` `keyed_upsert_generated` shows the same statement class fails and the
new row is absent. Upserts without a generated column matched PG (including invalid
proposed update rows being rejected `23514`).

### H8. `DROP COLUMN ... CASCADE` does not drop dependent generated columns

`CREATE TABLE dg (ts TIMESTAMP, a LONG, b LONG GENERATED ALWAYS AS (a + 1) STORED)`;
`ALTER TABLE dg DROP COLUMN a CASCADE`:
PG drops both columns (table ends with 0 user columns); esuyo leaves `b` as an ordinary
column holding the stale value `6` while only stripping the generated expression
(`targeted3.out` `drop_column_generated_cascade`, `cols_after` returns `b` on esuyo vs
empty on PG). `DROP COLUMN a` without CASCADE correctly fails `2BP01`. This leaves a
phantom data column whose dependencies/values are no longer valid.

### H9. Catalog and client-visible metadata for constraints / defaults / generated columns is incomplete

Tested with SQL, psql 18 client (`\d`/`\d+`) and pgJDBC 42.7.4 `DatabaseMetaData`.
None of these affect enforcement directly, but they break real clients (psql, JDBC,
information_schema/ORM reflection). Concrete observations:

* `pg_class.relchecks` is always `0` (PG `1`), so **psql `\d` omits the CHECK constraints
  section completely**.
* `pg_attrdef` returns no `pg_get_constraintdef` text for defaults (`pg_get_expr(adbin)`
  is NULL for `b DEFAULT 5` and `d DEFAULT now()`), and has no row for the generated
  column `g` in the tested setup. psql `\d` prints an empty Default column for b/d/g.
* `pg_attribute.attgenerated` is `""` for generated columns (PG `"s"`), and
  `atthasdef` is false for generated/expression defaults.
* `information_schema.columns` hardcodes `is_generated = NEVER`,
  `generation_expression = NULL` for generated columns (PG `ALWAYS`, `(a * 2)`);
  `column_default` for `now()`/constant defaults does appear.
* `information_schema.table_constraints` / `pg_constraint` omit PostgreSQL 18's NOT NULL
  constraints (`contype='n'`); `pg_constraint.conkey` is emitted scalar (`"2"`) instead
  of an array (`{2}`), causing psycopg to raise `malformed array: hit the end of the
  buffer` when selecting `conkey`; `connoinherit` is `t` vs PG `f`;
  `pg_get_constraintdef` omits extra parentheses (`CHECK (a > 0)` vs PG
  `CHECK ((a > 0))`).
* `information_schema.check_constraints` returns duplicated rows for an unnamed CHECK
  when the table has several columns (`pos` appeared 3× in `catalog_rich`) and does not
  line up with the missing NOT NULL rows; `information_schema.key_column_usage` includes
  CHECK constraint columns (PG lists only PK/unique/FK columns).
* psql `\d` output for a table with all features:
  PG shows `b | 5`, `d | now()`, `g | generated always as (a * 2) stored`, and
  `Check constraints: ... CHECK (a > 0)`. Engine shows only columns/types, `not null`
  flags, and the PK index — no defaults, no generated expression, no CHECK section.
* pgJDBC `DatabaseMetaData.getColumns`:
  PG → `b` `COLUMN_DEF=5`, `d` `COLUMN_DEF=now()`, `g` `IS_GENERATEDCOLUMN=YES`,
  `COLUMN_DEF=(a * 2)`; engine → all `COLUMN_DEF=null`, `g IS_GENERATEDCOLUMN=NO`.
  `getPrimaryKeys` returned no rows on engine in this test while PG returned
  `id|cat_..._pkey` (may be an older pgjdbc catalog-query divergence, noted separately).

Evidence: saved `psql_es_d.txt`, JDBC `CatalogProbe.java` output, and
`targeted3.out` cases `catalog_rich`, `check_constraints_rows_direct`.

### H10. Unsupported/inconsistent DDL surface for generated and CHECK expressions

* `ALTER TABLE t ADD COLUMN g LONG GENERATED ALWAYS AS (v * 2) STORED` → esuyo
  `0A000 "not supported yet (CREATE TABLE supports it)"`; PG supports it and computes
  existing rows (`crash_probe.out` `addcol_gen`).
* CHECK constraints: PG 18 accepts volatile `now()`/`random()` in CHECK; esuyo refuses
  `0A000` (`check_expr_restrictions`). Aggregate CHECK: PG `42803`, esuyo `42804`
  (same wording mismatch but wrong SQLSTATE class).
* Generated columns: PG rejects a generated column referencing an earlier generated
  column with `42P17`; esuyo allows and computes chains (`generated_chain_and_volatile`).
  Volatile generation expression: PG `42P17`, esuyo `0A000`.
* Constraint naming/collisions (`default_naming_collisions`): PG default names are
  `t_a_check`, `t_a_check1`, `t_a_check2`; esuyo uses `t_a_check`, `t_check`,
  `t_check_1`. `ALTER TABLE t ADD CONSTRAINT t_pkey CHECK (...)` on a table whose PK is
  named `t_pkey` is accepted by esuyo but rejected by PG with `42710`.
* `ALTER TABLE t ADD CONSTRAINT ck CHECK (v > 0) NOT VALID` and
  `ALTER TABLE t VALIDATE CONSTRAINT ck` are rejected by esuyo with `0A000
  "unsupported SQL: ADD CONSTRAINT ... CHECK NOT VALID is not supported"` /
  `"unsupported SQL: VALIDATE CONSTRAINT ck"`. PG 18 accepts `NOT VALID` with existing
  bad rows (rejecting only new violating rows `23514`) and `VALIDATE CONSTRAINT` then
  fails `23514` if bad rows remain.

### H11. SQLSTATE / error-mapping divergences

* `ALTER TABLE t DROP CONSTRAINT nope`: PG `42704`; esuyo `42804` with a `type error:`
  message (`targeted3.out` `alter_add_constraint_validation_errors`, also hit by 2 of
  the first 15 seeds and 2 of seeds 16–100 in `seeded_diff.py`).
* `ALTER TABLE ... ALTER COLUMN ts SET DEFAULT 'zz'` (invalid TIMESTAMP literal): PG
  `22007`; esuyo `42804` (`seeded_diff.py` seeds 19/33/38/56/87/88/92).
* `COPY t (ts, a, g) FROM STDIN` naming a generated column: PG `42P10` ("column g is a
  generated column"); esuyo `428C9` (`copy_probes2.out` `cgen`).
* `ALTER TABLE t ALTER COLUMN b TYPE TEXT` (LONG→TEXT without USING): PG succeeds;
  esuyo `42804` "cannot retype ... without USING" (`alter_type_constrained`; pre-existing
  retype limitation). ADD COLUMN / CHECK changes elsewhere on retype behaved consistently.

### H12. Standalone ALTER journal does not include constraint state (crash-window risk; code inspection)

On the embedded/standalone `Engine::open` path (no replication WAL), a schema-changing
ALTER writes the standalone journal with only the `AlterTable` record
(`src/sql/exec.rs:7458`), applies the schema change, and only then calls
`publish_enforcement` (`:7474-7476`), which writes `<table>.constraints`.
`recover_alter_and_rename_journals` (`src/schema_alter.rs:4564-4622`) knows only
`AlterTable` and `RenameTable`; it never replays a `SetTableConstraints` record (the
journal never carried one). Therefore a process crash or power loss after the journal
write/apply and before the sidecar write leaves schema updated but constraints absent or
stale after recovery; it also returns `CorruptColumnFile` if a future journal carries
another record kind. The existing fault-injection test matrix
(`alter_publish_fault_rolls_back_standalone`, `tests/schema_alter.rs:1288`) only injects
inside `publish_fs`, not in the window between final apply and `publish_enforcement`.
The server binary runs manual WAL mode, where ALTER and SetTableConstraints share one
`Batch` frame (`src/sql/exec.rs:7405-7411`), so the live server path does not use this
journal. Note: empirical kill -9 timing on the server could not hit the standalone
branch because the server uses WAL; this finding is from the code path.

Empirical WAL kill -9 probe (`wal_crash_probe.py`, `wal_crash.out`): starting
`ALTER TABLE c1 ADD COLUMN c LONG NOT NULL DEFAULT 7` on a 4,000-row / 200-partition
table and `kill -9` at 0, 2, 5, 10, 20, 40 ms, then restarting, every trial left the
clean pre-ALTER schema (no column `c`, no partial enforcement) with existing data
intact — no inconsistent state was observed in this window.

## Areas verified without divergence (or with only noted gaps)

* **COPY semantics**: text/CSV quoted values and NULLs, text `\N`/empty fields,
  100k-row partial failure (zero rows landed), explicit column lists, defaults and
  generated columns, explicit transaction COPY and savepoint rollback all matched PG
  (`copy_probes2.out`; only `cgen` SQLSTATE differed as noted in H11). `COPY ... FROM
  STDIN` with a partial failing chunk rolled back atomically on both.
* **INSERT/UPDATE/DELETE seams**: parameterized inserts, multi-row inserts with
  `DEFAULT` for generated columns, `INSERT ... SELECT` violating/valid, delete+reinsert,
  update CHECK/NOT NULL rejection, constant defaults, generated column recompute on
  source-column UPDATE all matched PG (except H2).
* **Transactions/savepoints**: explicit transaction + SAVEPOINT + ROLLBACK TO around
  invalid COPY/INSERT matched PG; no bypass found in those probes.
* **Standalone restart/clean reopen**: constraints sidecar reload restores NOT NULL,
  CHECK, generated and defaults for non-renamed tables.
* **Backup/restore** (`esuyo-server admin backup/verify/restore`): sidecars are backed up
  and restored; after restore, enforcement of NOT NULL/CHECK/generated/default matched
  before backup (`backup_probe.out`, including an empty table with constraints).
* **Manual replication + snapshot catch-up**: compacted leader → new replica received
  snapshot containing constraint sidecars; promoting the replica and testing writes
  enforced NOT NULL and CHECK on both a populated and an empty constrained table
  (`repl_snap.out`, `repl_promote_probe`). One unrelated observation: immediately after
  `admin promote`, inserts succeeded but were not visible to subsequent SELECTs in that
  probe — needs separate replication investigation; not specific to constraints.
* **Seeded random differential (`seeded_diff.py`)**: 100 seeds (seeds 1–100), random
  tables over LONG/TEXT/TIMESTAMP with NOT NULL, DEFAULT, CHECK, generated columns and
  random INSERT/UPDATE/DELETE/ALTER operations. No new functional (allow/deny or row)
  divergence beyond the known H11 SQLSTATE mappings (DROP missing constraint,
  invalid TIMESTAMP default). Seeds 5/12 were the DROP-missing-constraint SQLSTATE;
  seeds 19/33/38/56/87/88/92 were the invalid-timestamp-default SQLSTATE.
* **Isolated known divergences reproduced by targeted probes**: H2, H3, H4, H5, H6, H7,
  H8, H10, H11; constant-default ADD COLUMN (`AN_dd596e` etc.) matched PG exactly.

## Performance measurements

Environment: laptop `agent@192.168.5.56`, loopback `psql` (libpq 16 client) against a
fresh release `esuyo-server` on port 19670, every timed command wrapped in
`~/bench/run/quiet` (slot lock, no `flock -x`). Old = pre-change release binary
`~/bench/wt-review-constraints/esuyo-server-old`; New = branch release build
`~/bench/wt-review-constraints/target/release/esuyo-server`. Dataset: `copy5m.tsv`
(5,000,000 rows, 158 MB) and `copy_tsid.tsv` (5,000,000 `ts,id` rows, 139 MB);
`inserts100k.sql` is 100,000 single-row `INSERT`s through one psql `-f` session.
All row-count checks returned 5000000 / 100000 as expected in both runs.

Run 1 (quiet host):

| Workload | Old ms | New ms | New ms / Old ms |
|---|---:|---:|---:|
| COPY 5M rows into `(ts,id,v)` | 1870 | 1901 | 1.017 |
| `SELECT count(*)` on 5M | 5 | 5 | 1.00 |
| `SELECT sum,avg,min,max(v)` | 7 | 7 | 1.00 |
| `GROUP BY id % 10` 5M rows | 115 | 116 | 1.01 |
| 100k single-row INSERT (`psql -f`) | 19680 | 20227 | 1.028 |

New-engine constrained COPY 5M (run 1), all 5,000,000 rows loaded:

| Workload | ms | rows/s | vs plain new COPY (1.901 s) |
|---|---:|---:|---:|
| plain `(ts,id,v)` COPY | 1901 | 2.63 M/s | 1.00× |
| `NOT NULL` on `v` | 1860 | 2.69 M/s | 0.98× |
| `CHECK (v >= 0)` on `v` | 2977 | 1.68 M/s | 1.57× |
| `DEFAULT now()` on `d` (2 cols, 139 MB) | 2111 | 2.37 M/s | 1.11× |
| 1 generated column `g = id * 2` STORED | 3057 | 1.64 M/s | 1.61× |

Run 2 (same scripts, re-run on a loaded host — other agents' cargo builds were active):

| Workload | Old ms | New ms |
|---|---:|---:|
| COPY 5M | 1836 | 1865 |
| aggregates | 5 / 7 / 126 | 5 / 7 / 115 |
| 100k INSERT | 20119 | 25097 |
| constrained COPY new: NN / CHECK / DEFAULT / GENERATED | — | 2809 / 4049 / 2856 / 4313 |

Interpretation / caveats: single-run timings with no confidence intervals; run 2 was
clearly CPU/IO-contended (the new `inserts100k` and all four constrained COPY phases
slowed together while plain COPY stayed flat), so the run-1 numbers are the more
representative pair. Plain COPY and all aggregate paths are within ~2% (aggregates
identical at ms resolution). The 100k single-row INSERT path measured +2.8% in run 1
but +24.7% in the noisy run 2, so a sub-2% regression claim for that client-bound path
is **not** established by these measurements; a dedicated repeat on an idle host is
needed if the 2% gate matters. Constrained COPY costs roughly 1.0× (NOT NULL), 1.1×
(volatile DEFAULT), 1.6× (CHECK and generated column) versus plain COPY in run 1.

## Harness artifacts

On server `192.168.5.40:~/bench/wt-review-constraints-srv/work/`:
`targeted3.out`, `copy_probes2.out`, `race_check.out`, `race_setnn.out`,
`crash_probe.out`, `wal_crash.out`, `backup_probe.out`, `repl_snap.out`,
`seeded_1_15.out`, `seeded_16_100.out`, `psql_es_d.txt`, `CatalogProbe.java`/`.class`;
gate logs `gate_fmt.log`, `gate_clippy.log`, `gate_test.log` under
`~/bench/wt-review-constraints-srv/`. Perf scripts and raw outputs for runs 1–2 are
copied into `scripts/review_constraints/perf/` (`bench_old.sh`, `bench_new.sh`,
`psql.sh`, `gen.py`, `old.out`, `new.out`, `old3.out`, `new3.out`).

## Follow-ups / risks

1. Fix and add tests for the race (H1) — validation must be serialized with writes or
   revalidated under the write lock/gate before publish; add a concurrency test.
2. Fix UPDATE generated `= DEFAULT` (H2), RENAME handle enforcement carry-over (H3),
   ADD COLUMN expression defaults for existing rows (H4), ADD COLUMN CHECK validation
   schema (H5), DROP COLUMN CASCADE dependency removal (H8), ON CONFLICT generated
   proposal (H7).
3. Complete catalog views (`relchecks`, attrdef/generated/attgenerated, NOT NULL
   constraints, arrays for conkey, key_column_usage/check_constraints joins) and test
   through psql/JDBC.
4. Type-check expression defaults at DDL time (H10/H11 + failing gate test).
5. Add standalone-journal recovery coverage for constraints (H12) and the snapshot
   manifest-table branch (register handle from unpersisted constructor should load
   `.constraints` if a table has no partition files).
