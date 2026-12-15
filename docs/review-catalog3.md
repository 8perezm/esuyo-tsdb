# Independent real-client review — catalog / reflection round 2 fixes

Branch reviewed: `fix/catalog-review` at `88111df` (merge of `main` into
`fix/catalog-review`; round-2 commit `7b53776`).
Worktree: `review-catalog3` (no product source or tests modified).
Host: `miguel@192.168.5.40`, all clients user-space under `~/bench/tools`:
psql 18.7 + 16, PostgreSQL 18.7 oracle (port 19955, own data dir),
pgjdbc 42.7.4 + OpenJDK 21, SQLAlchemy 2.1.10, asyncpg 0.32.0,
psycopg 3.3.10.  esuyo-server built from this worktree and run on port 19966
with `--auth trust --user esuyo`.  Harness is under
`scripts/review_catalog3/`; raw logs are in
`~/bench/wt-review-catalog3-srv/out/` on the Linux host.

## Summary

The round-2 fixes that were re-verified all pass at the narrow level:
2- and 3-column PRIMARY KEY reflection in SQLAlchemy (`get_pk_constraint`
returns `a,b` and `x,z,y` in key order), `Table(..., autoload_with=)`
column order, quoted mixed-case names, tables without a PK, ORM CRUD,
executemany, `create_all`/`drop_all`, psql `\d` composite PK display,
psql `\copy`/`\gset`/`\gwatch`, pgjdbc batch inserts/getGeneratedKeys,
psycopg extended params, copy and pipeline, and asyncpg `connect()` (its
startup type-introspection query succeeds).

However real-client testing finds several HIGH-severity catalog/type
defects that break clients or make them return wrong answers, plus a
compile regression at the branch tip.

---

## HIGH findings

### R0 — Branch HEAD does not compile (blocker)

`cargo build --bin esuyo-server` on `88111df` fails:

```
error[E0061]: this function takes 2 arguments but 1 argument was supplied
  --> src/sql/exec.rs:28435:49
   | Value::Text(format_pg_array_literal(&vals))
   |             ^^^^^^^^^^^^^^^^^^^^^^^------- argument #2 of type `SqlType` is missing
```

The merge of `main` brought a new window `ArrayAgg` fast path that still
calls the old 1-argument `format_pg_array_literal`; the 2-argument signature
came from the round-2 commit.  Minimal repro: `cargo build` at HEAD.
All real-client results below were obtained with the server-only patch in
`scripts/review_catalog3/reviewer-build-fix.patch` (adding the missing
`elem_ty` from `def.arg`); the repository worktree was not modified.

### R1 — Column type identity is wrong for TEXT/CHAR/JSON/JSONB/ARRAY columns

`CREATE TABLE rv_types (...)` stores these columns with the wrong
`pg_attribute.atttypid` (and `RowDescription` type OID), so every metadata
consumer maps them to the wrong type.

Minimal repro (same DDL on both servers):

```sql
CREATE TABLE rv_types (
  c_text TEXT, c_varchar VARCHAR(20), c_char CHAR(3),
  c_json JSON, c_jsonb JSONB, c_arr TEXT[], c_iarr BIGINT[],
  c_time TIME, c_tstz TIMESTAMPTZ
);
SELECT attname, atttypid, atttypmod, format_type(atttypid, atttypmod)
FROM pg_attribute WHERE attrelid = 'rv_types'::regclass AND attnum > 0;
```

Observed on esuyo:
`c_text`=1043 varchar, `c_varchar`=1043 (typmod -1, length lost),
`c_char`=1043 (instead of 1042 bpchar, length lost),
`c_json`=1043, `c_jsonb`=1043, `c_arr`=1043, `c_iarr`=1043,
`c_time` atttypid=1114 with atttypmod=-1083,
`c_tstz` atttypid=1114 with atttypmod=-1184.
PostgreSQL 18 returns 25, 1043/24, 1042/7, 114, 3802, 1009, 1016,
1083/-1, 1184/-1 respectively.

Client impact:
* SQLAlchemy `get_columns` / `Table` autoload / `MetaData.reflect()`:
  `TEXT`→`VARCHAR()`, `VARCHAR(20)`→`VARCHAR()` (length lost),
  `CHAR(3)`→`VARCHAR()`, `JSON`/`JSONB`/`TEXT[]`/`BIGINT[]`→`VARCHAR()`,
  `TIME`→`TIMESTAMP()`, `TIMESTAMPTZ`→`TIMESTAMP()` (timezone lost).
  PG oracle maps them to `TEXT`, `VARCHAR(20)`, `CHAR(3)`, `JSON`,
  `JSONB`, `ARRAY(TEXT())`, `ARRAY(BIGINT())`, `TIME`, `TIMESTAMP(timezone=True)`.
* psycopg 3 `cursor.description.type_code`: `c_text`=1043 (PG 25),
  `c_char`=1043 (PG 1042), `c_json`=1043 (PG 114), `c_jsonb`=1043 (PG 3802),
  `c_arr`=1043 (PG 1009), `c_iarr`=1043 (PG 1016); `display_size` missing
  for varchar(20)/char(3).
* pgjdbc `getColumns`/`ResultSetMetaData`: TYPE_NAME/DATA_TYPE become
  `varchar`/12 instead of `text`/12, `bpchar`/1, `json`, `jsonb`,
  `_text`/2003, `_int8`/2003; JDBC array getters fail
  (`No results were returned by the query`); `getColumns` for `c_time`
  reports `timestamp` with COLUMN_SIZE -1060, DECIMAL_DIGITS -1083, and
  `c_tstz` reports `timestamp` with COLUMN_SIZE -1161, DECIMAL_DIGITS -1184.
* psql `\d rv_types` shows `character varying` for text/char/json/arrays
  and `timestamp without time zone` for TIME/TIMESTAMPTZ.

### R2 — Extended-protocol inferred parameter type is OID 705 (`unknown`) for almost all types

The round-2 claim "inferred parameter types for the extended protocol" is
only true for temporal types.  Minimal repro using libpq prepare/describe
(psycopg `conn.pgconn`):

```sql
SELECT $1::int4; SELECT $1::int8; SELECT $1::bool; SELECT $1::numeric;
SELECT $1::uuid; SELECT $1::float8; SELECT $1::text; SELECT $1::varchar;
SELECT $1::text[]; SELECT $1::jsonb; SELECT $1::int2;
```

Observed ParameterDescription OIDs on esuyo: **705** for every one of those.
PostgreSQL 18: 23, 20, 16, 1700, 2950, 701, 25, 1043, 1009, 3802, 21.
Only `timestamp`/`timestamptz`/`date`/`time` return 1114/1184/1082/1083.

Client impact:
* asyncpg injects its `str` codec for OID 705 and rejects normal Python
  values: `SELECT $1::int4` with `42` →
  `DataError: invalid input for query argument $1: 42 (expected str, got int)`;
  same for int8, float8, numeric, bool, uuid, text[] (list); only str,
  date/time/timestamp work.  Passing `"42"` happens to work.
* This also makes `conn.set_type_codec("jsonb", ...)` useless for query
  parameters (`expected str, got dict`) because the parameter OID is 705.

### R3 — FOREIGN KEY DDL is accepted and silently dropped

```sql
CREATE TABLE rv_parent (id BIGINT PRIMARY KEY, code TEXT, n INT);
CREATE TABLE rv_child (cid BIGINT PRIMARY KEY, pid BIGINT REFERENCES rv_parent(id), note TEXT);
```

`CREATE TABLE rv_child` succeeds, but:
* `pg_constraint` has no `rv_child_pid_fkey` row (only the two PKs);
  PostgreSQL has contype `f`, conkey `{2}`, confrelid, confkey `{1}`.
* `INSERT INTO rv_child (cid,pid,note) VALUES (999,999,'orphan')` succeeds
  on esuyo (`INSERT 0 1`); PostgreSQL rejects with
  `violates foreign key constraint "rv_child_pid_fkey"`.
* SQLAlchemy `get_foreign_keys('rv_child')` returns `[]` (PG returns the FK).
* psql `\d rv_child` shows no "Foreign-key constraints" section.
* `information_schema.table_constraints`/`key_column_usage`/`constraint_column_usage`/`referential_constraints`
  have no FK rows; pgjdbc `getImportedKeys`/`getExportedKeys` return empty
  (PG returns a row).

### R4 — `information_schema._pg_expandarray` composite and `pg_index.indkey` type broken; pgjdbc `getPrimaryKeys` returns zero rows

`indkey` is reported as `text` rather than `int2vector`:
`SELECT pg_typeof(indkey) FROM pg_index ...` → `text` on esuyo (`int2vector`
on PG); subscripting `indkey[1]` returns NULL; `a.attnum = ANY(i.indkey)`
fails with `type error: invalid input syntax for type bigint: "2 3"` (PG
returns boolean rows).

The 2-column form of `information_schema._pg_expandarray(i.indkey)`
returns a scalar x instead of a record:
`SELECT information_schema._pg_expandarray(i.indkey) AS keys ...` gives
`2`, `3` on esuyo vs `(2,1)`, `(3,2)` on PG (its `.n` field happens to
return 1,2).

Observable client break: pgjdbc 42.7.4 `DatabaseMetaData.getPrimaryKeys(null,null,"rv_pk2")`
and `"rv_pk3"` and `"RvMixed"` return **zero rows** (PG returns
a/KEY_SEQ 1, b/2; x/z/y with 1/2/3).  SQLAlchemy's own PK query still works
(see passing section), and psql `\d` still prints composite PKs.

### R5 — `pg_table_is_visible` ignores schema; SQLAlchemy reflection includes `information_schema` tables as user tables

```sql
SELECT pg_table_is_visible('information_schema.tables'::regclass);
```

esuyo returns `true`; PostgreSQL returns `false` (information_schema is not
in search_path).  As a result SQLAlchemy `inspect(engine).get_table_names()`
returns `['...', 'tables', 'columns', 'schemata']` in addition to the real
tables, and `MetaData.reflect()` creates phantom `Table` objects for
`tables`, `columns`, `schemata` (PG reflects only the public tables).
Related: those information_schema relations have `relkind='r'` on esuyo
(PG `'v'`), and `SELECT * FROM information_schema.tables WHERE table_schema='information_schema'`
returns 0 rows on esuyo (PG has system views).

### R6 — `pg_constraint.conkey` (int2[]) cannot be decoded in binary; text form is not an array literal

psycopg `SELECT conname, conkey, contype FROM pg_constraint` →
`DataError: malformed array: hit the end of the buffer` (PG returns
e.g. `('...', [1], 'n')`).  `SELECT conkey::text` on esuyo outputs `1`
instead of `{1}`.  asyncpg fails the equivalent catalog query on some
paths as well.  This breaks tools that read `pg_constraint` with binary
results (psycopg default, pgjdbc binary) and any consumer parsing conkey.

### R7 — `pg_type` catalog is incomplete/wrong; type-info clients break

Minimal repro:

```sql
SELECT typname, oid, typarray, typelem, typinput, typoutput
FROM pg_type WHERE typname IN ('bool','int4','int8','text','varchar','numeric','uuid','int2','_int2','_oid');
```

Observed esuyo:
* `typarray` is `0` for bool, int2/int4/int8, text, varchar, bpchar,
  numeric, float4/8, uuid, `_text`, `_int8` (only json/jsonb/temporal/uuid
  etc. have a non-zero array OID when present).  PG has 1000/1005/1007/1016/
  1009/1015/1014/1231/1021/1022/2951 and array types point back with typarray 0.
* `typinput`/`typoutput` are `0` for almost all rows (PG has `int4in`,
  `textout`, ...), `typinput=-1` for `_text`/`_int8`; missing rows `_int2`
  (1005) and `_oid` (1028) entirely.
* `oid::regtype::text` returns `'25'` for text instead of `'text'`
  (psycopg typeinfo query `SELECT typname, oid, typarray, oid::regtype::text ...`
  returns `('text', 25, 0, '25', ',')` vs PG `('text', 25, 1009, 'text', ',')`).
* `pg_type` has 46 rows vs PG 649; `pg_proc` has 0 rows vs 3414;
  `pg_operator` 0 vs many; `pg_am` only `heap` (no btree/hash); `pg_language`
  0, `pg_collation` 0, `pg_range` 0, `pg_extension` 0 (plpgsql missing).

Client impact:
* psycopg `_typeinfo.py`-style query gets `array_oid=0` and wrong `regtype`.
* asyncpg's first non-builtin/array introspection fails:
  `SELECT ' {1,2} '::int8[]` →
  `FeatureNotSupportedError: unsupported SQL: function set_config`
  (asyncpg runs `SELECT current_setting('jit'), set_config('jit','off',false)`
  because it sees a >=11 server, and esuyo has no `set_config`).
* psql `\dT`/`\df`/`\dx`/`\db`/`\dC` largely empty/missing entries;
  format_type() returns `oid 1083`, `oid 1009`, `oid 1016` for valid OIDs
  (`format_type(1043,-1)='character varying'` is fine, but
  `format_type(1083,-1)` in PG is `time without time zone`, esuyo says
  `oid 1083`; `format_type(1184,0)` lacks precision `(0)`).

### R8 — `pg_get_indexdef(oid, colno, pretty)` ignores colno

```sql
SELECT pg_get_indexdef(indexrelid), pg_get_indexdef(indexrelid,1,false),
       pg_get_indexdef(indexrelid,2,false)
FROM pg_index ... WHERE relname='rv_pk2';
```

esuyo returns the full `CREATE UNIQUE INDEX rv_pk2_pkey ...` for all three
calls; PG returns full DDL then `a` then `b`.

Client impact: pgjdbc `getIndexInfo` uses the 3-arg form for `COLUMN_NAME`,
so esuyo returns `COLUMN_NAME = 'CREATE UNIQUE INDEX rv_child_pkey ...'`,
`ASC_OR_DESC = null` (PG `cid`, `A`), `TYPE` as `Long:3` instead of
`Integer:3`, `PAGES` as Long.  Also tools showing per-column index
definitions get wrong output.

### R9 — `pg_dump -s` and `pg_dumpall --globals-only` fail immediately

Both real pg_dump/pg_dumpall 18.7 exit 1 on esuyo:

```
pg_dump: error: query failed: ERROR:  unsupported SQL: function set_config
pg_dump: detail: Query was: SELECT pg_catalog.set_config('search_path', '', false);
```

Same failure for `pg_dumpall --globals-only`.  PG 18 completes both and
dumps the schema/globals.  This makes backup, schema export and
migration tools unusable against the server.

### R10 — Nullable BOOLEAN columns reject NULL (and omitted columns)

```sql
CREATE TABLE rv_types (... c_bool BOOLEAN ...); -- nullable
INSERT INTO rv_types (id, c_ts) VALUES (901, '2026-12-15 10:11:12');
```

esuyo: `type error: cannot insert NULL into BOOLEAN column "c_bool"`.
Explicit `c_bool NULL` fails the same way.  PG inserts NULL and returns 1
row.  (Nullable INT/TEXT succeed: `INSERT INTO rv_nopk (id) VALUES (777)`
works.)  This breaks any client INSERT that omits or NULLs a boolean
column and contradicts the catalog's `attnotnull=false`.

### R11 — SQLAlchemy streaming / psycopg named cursors refused (DECLARE unsupported)

SQLAlchemy `stream_results=True`/`yield_per` and psycopg `conn.cursor(name=...)`
fail on esuyo:

```
NotSupportedError: (psycopg.errors.FeatureNotSupported) unsupported SQL:
statement starting DECLARE "c_..._1" CURSOR FOR SELECT id, seq, name FROM rv_orm ORDER BY id, seq
```

PG executes and returns rows.  The exact psycopg named-cursor error is
`FeatureNotSupported: unsupported SQL: statement starting DECLARE "rv_named" CURSOR FOR SELECT a, b FROM rv_copy ORDER BY a`.
(Note: in autocommit mode PostgreSQL itself rejects DECLARE with
`NoActiveSqlTransaction`; inside a transaction PG succeeds while esuyo
still refuses.)

---

## MED findings

### M1 — asyncpg JSONB query fails with `ValueError: unexpected JSONB format: 123`

`await conn.fetchval("SELECT '{\"b\":2}'::jsonb")` (also with a parameter
and with `set_type_codec('jsonb', ...)`) → `ValueError: unexpected JSONB format: 123`
(0x7b = `{`, i.e. text bytes received where asyncpg's binary JSONB decoder
expects the 0x01 version byte).  PG returns `'{"b": 2}'` / `{'b': 2}`.
psycopg binary cursor on the same expression works, so the defect is in
the interaction of esuyo's result format handling with asyncpg's requested
format.  Likewise asyncpg `SELECT '{1,2}'::int8[]` fails on missing
`set_config` (R7), and `SELECT a.attname,... FROM pg_attribute a JOIN pg_class c ...`
fails with `BufferError: unexpected trailing 4 bytes in buffer`.

### M2 — DDL features commonly reflected by clients are refused outright

Same DDL on both servers; errors on esuyo:
* `CREATE TABLE ... code TEXT UNIQUE` → `unsupported SQL: column options on "code" in CREATE TABLE`
* `CREATE TABLE ... n INT CHECK (n > 0)` → `unsupported SQL: column options on "n" in CREATE TABLE`
* table-level `UNIQUE (b)` / `CHECK (b > 0)` → `unsupported SQL: table constraints in CREATE TABLE`
* `CREATE INDEX ...` / `CREATE UNIQUE INDEX ...` → `unsupported SQL: statement starting CREATE INDEX ...`
* column types `INTERVAL` and `BYTEA` → `unsupported SQL: column type INTERVAL` / `BYTEA`
* `DROP TYPE` → `unsupported SQL: DROP of non-table/view objects`
  (CREATE TYPE itself succeeded; composite select/record still needs work)
* `SELECT ... FROM pg_table_is_visible(oid)` table-valued function → `table-valued functions in FROM`

Consequences for clients: SQLAlchemy `get_indexes` returns `[]`
(PG returns indexes), `get_unique_constraints`/`get_check_constraints` are
empty, `create_all` cannot create boolean/string defaults? (create_all with
the simple Integer/String/Numeric/Boolean table passed), psql `\d` cannot
show unique/check/index/FK sections, pgjdbc `getIndexInfo` has only PK
entries, and `INTERVAL`/`BYTEA` parameters are unsupported (psycopg
`%s::bytea`, `?::bytea`, asyncpg bytea).

### M3 — Query result column names for expressions/casts differ

asyncpg sees `SELECT 42::int4` column label `42::INT4` and
`SELECT $1::int4` label `NULL::INT4`; PostgreSQL derives `int4`.
Low-level cosmetic for many tools, but breaks asyncpg's named-record
ergonomics and tools that key by column alias; report as MED because it is
observable metadata.  (Related `SELECT pg_class.oid::regclass::text` and
`pg_get_constraintdef` etc. are otherwise mostly correct.)

### M4 — `information_schema` views missing/broken for common introspection

Tested startup queries (typical DBeaver/DataGrip/pgAdmin/Metabase/Grafana):
* `information_schema.check_constraints` and `.triggers` → `UndefinedTable: table not found` (PG views exist).
* `information_schema.parameters` → `UndefinedColumn: unknown column: "parameter_name"` (PG has it).
* `information_schema.views` returns 0 rows (PG has 145 system views; public views none in both).
* `information_schema.table_constraints` returns only 3 PK rows (PG has PK + FK + NOT NULL CHECK rows); `key_column_usage` misses FK rows; `constraint_column_usage` 0 vs 3; `referential_constraints` 0 vs 1.
* `pg_views` 0 rows (PG 145); `pg_indexes` 0 rows (PG 14) because view depends on `pg_am`/functions; `pg_tables.hasindexes` false for tables with PK (PG true).
* `pg_settings` 15 rows vs 400; `SHOW server_version_num` works; `TimeZone` returns UTC vs GMT (different default timezone; values initialized).

### M5 — Catalog column types in system views are wrong/inconsistent

Examples from psycopg `cursor.description` and pgjdbc `getColumns`:
* `pg_class.relkind` description type_code 1043 varchar (PG 18 "char");
  `pg_class.relname` is 19 name on unqualified query but 1043 on alias-joined
  `pg_attr_types` query; `pg_attribute.attname` 1043 vs PG 19;
  `pg_attribute.atttypid` 20 vs PG 26 in the joined query;
  `pg_attribute.atttypmod`/`attndims`/`attnum` are int8 (OID 20) vs PG
  int4/int2 (23/21); `pg_attribute.attndims` 23 vs PG 21; `pg_constraint.conkey`
  described 1005 but binary decoding fails (R6); `current_schema()`,
  `current_database()`, `current_user` are varchar (1043) vs PG name (19);
  `version()` is varchar (1043) vs PG text (25); `now()` returns timestamp
  1114 without timezone vs PG timestamptz 1184; `current_schemas(false)`
  returns `['pg_catalog','public']` vs PG `['public']`.
* JDBC `ResultSetMetaData.isNullable` returns 2 (unknown) for every column
  of a `SELECT`, even NOT NULL/PK columns, while `getColumns` returns
  IS_NULLABLE NO/YES correctly.  This misleads ORMs/tools doing nullability
  checks on result sets.

### M6 — pgjdbc `PreparedStatement` with timestamptz parameter fails

With the prepared statement from `ReviewJdbc.java` (15 typed params),
esuyo fails at execution:
`org.postgresql.util.PSQLException: ERROR: type error: invalid timestamp literal: "2026-12-15 +00" (expected YYYY-MM-DD[ HH:MM:SS[.ffffff]])`.
PG executes and returns the row; `ParameterMetaData` itself is correct on
both (count 15, int2/int4/int8/float4/float8/numeric/bool/varchar/date/
time/timestamp/timestamptz/uuid/varchar/_text classes match PG).  Also
`SELECT '2026-12-15 10:11:12 UTC'::timestamptz` is rejected by esuyo's
parser while PG accepts it (MED).

---

## LOW findings

* psql `\dn`/`\dn+`: public schema owner is `esuyo` and description/ACL
  empty on esuyo; PG oracle shows `pg_database_owner` + standard public
  schema ACL.
* psql `\l`: locale columns are `C.UTF-8`/`C.UTF-8` on esuyo vs `C`/`C` on
  the PG oracle (environment-dependent), and only the esuyo DB is visible
  (expected separate instance).
* `\du`/`\dg` list only esuyo (expected separate instance).
* `\dx` shows no installed extensions (`plpgsql` is absent from
  `pg_extension`/`pg_language` on esuyo; PG shows plpgsql 1.0).
* `\dT` on esuyo shows no user types; `\dT+ text` matches.
* `\dS pg_class` prints character varying for columns PG types as `name`/
  `"char"` consistently with M5.
* `pg_roles` returns 0 rows on esuyo via direct `SELECT ... FROM pg_authid`
  (esuyo's `pg_roles` view returns the expected esuyo row; `pg_authid` is
  absent/empty — tools selecting `pg_authid` get no roles), and
  `information_schema.schemata` works; `pg_roles_view` works.
* JDBC `getCatalogs` only lists `esuyo` (PG lists esuyo/postgres/template1;
  instance-specific, not a bug).
* JSONB text formatting differs slightly (`{"b":2}` vs `{"b": 2}` in JDBC
  getter; PG's jsonb output adds a space) — cosmetic.
* `format_type(1184,0)` loses typmod precision `(0)` (cosmetic/metadata).
* `SELECT pg_catalog.set_config(...)` unsupported is also root cause of
  psql startup introspection fallback issues and pg_dump (see R9).

---

## What passed (round-2 claims verified against PG 18)

* SQLAlchemy 2.1.10 + psycopg:
  * `get_pk_constraint('rv_pk2')` → `constrained_columns=['a','b']` with name
    `rv_pk2_pkey`; `get_pk_constraint('rv_pk3')` → `['x','z','y']` in key
    order; `rv_nopk` → empty; `"RvMixed"` → `['Id']`, name `RvMixed_pkey`.
  * `Table('rv_pk2', autoload_with=engine)` column order `['ts','a','b','val']`,
    PK `['a','b']`; `rv_pk3` `['x','y','z','note']`, PK `['x','z','y']`;
    `"RvMixed"` columns `['Id','MixedCol','Select']` (quoted mixed case).
  * `inspect.get_table_comment` returns `{'text': None}` like PG;
    `get_schema_names` matches; `has_table` works; `get_table_names`/
    `get_view_names` include only the expected real tables apart from R5
    phantom information_schema tables.
  * ORM insert/select/update/delete, composite PK `Session.get((1,2))`,
    Core executemany/update/delete, `create_all`/`drop_all` all produce the
    same results as PG (ORM/Numeric/Decimal path verified).
* psql 18: `\dt`, `\dv`, `\di`, `\ds`, `\dn`, `\dT`, `\df`, `\du`, `\l`,
  `\dx`, `\dp`, `\z`, `\dt+ rv_*`, `\d+ rv_*`, `\d rv_pk2/rv_pk3/rv_orm`,
  `\d` on quoted mixed-case table, `\d` on keyed (2-column PK) and
  clustered (`CLUSTER BY`) esuyo tables all complete without error and
  display composite PKs/order correctly; `-E` query capture works;
  `\gdesc`, `\gset`, `\copy FROM/TO` and `\watch` work.
* pgjdbc 42.7.4: getCatalogs/getSchemas/getTableTypes/getTables/getColumns
  (except types in R1) work; batch inserts return `[1,1,1]`;
  `getGeneratedKeys` returns inserted id; `PreparedStatement`
  ParameterMetaData types match (15 params); `getTypeInfo` returns 49 rows
  vs PG 427 (missing types, see M2/R1); JDBC timestamp/date/time/numeric
  getters and simple SELECT behavior match except M6/R1.  `getPrimaryKeys`
  is broken on composite PKs (R4); `getIndexInfo` wrong (R8).
* psycopg 3: extended params for int2/int4/int8/float8/text/bool/decimal/
  date/time/timestamp/timestamptz/interval/uuid/text[]/int8[]/None work;
  executemany, COPY, pipeline, binary cursor, `conn.info` (dbname/user/host/
  port/status/transaction_status/pipeline_status/server_version/timezone/
  encoding) work; `DECLARE` refusal recorded in R11.
* asyncpg: `connect()` startup introspection succeeds (server_version 16.0),
  `copy_records_to_table` works, `LANGUAGE`/prepared fetch for text/temporal
  types works, `set_type_codec` path reached (fails later due R2/M1).
* esuyo-specific `SYMBOL`/`LONG` columns compare to PG `varchar`/`int8` at
  the SQL level (psql \d).

## Harness / reproducibility

All scripts are under `scripts/review_catalog3/`; run on the Linux host as
described in its `README.md`.  Logs are kept on the host under
`~/bench/wt-review-catalog3-srv/out/`.  No product source or tests in this
worktree were modified.  The only build-side change was the reviewer patch
applied to the server copy (documented above and in `reviewer-build-fix.patch`).

## Limitations / not run

* Branch HEAD does not compile; all client runs used the reviewer patch
  (R0).  No cargo fmt/clippy/full test suite gates were run because the
  source is unmodified and HEAD fails the build; no claim is made about
  those gates.
* psql tab-completion was not driven interactively (no pty); the completion
  helper queries were approximated via `-E` captured psql queries and the
  startup introspection queries in `extra_introspection.py`.
* GUI tools DBeaver/DataGrip/pgAdmin 4/Metabase/Grafana were not installed;
  their startup queries were written from memory in `extra_introspection.py`.
* Some harness assertions are permissive because the goal was differential
  observation; raw logs should be consulted for exact rows.
