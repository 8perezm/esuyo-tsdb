# review_catalog3 — real-client differential harness for catalog round 3

Runs the SAME scripts against esuyo-server and a real PostgreSQL 18.7 oracle
and saves logs for diffing. User-space tools only (all under `~/bench/tools`
on `miguel@192.168.5.40`).

## Files

- `common.py` — shared schema/DDL fixtures and error formatting.
- `review_sqlalchemy.py` — SQLAlchemy 2.x Inspector, Table autoload,
  MetaData.reflect, ORM/Core CRUD, executemany, stream cursor, create_all.
- `review_psycopg.py` — psycopg 3 extended protocol params, named/binary
  cursors, copy, pipeline, description type codes, dynamic typeinfo query.
- `review_asyncpg.py` — asyncpg connect (startup introspection), prepare,
  fetch, executemany, copy, codecs/round trips, composite, set_type_codec.
- `ReviewJdbc.java` — pgjdbc 42.7.4 DatabaseMetaData, PreparedStatement
  setXxx + ParameterMetaData, batch, generated keys, ResultSetMetaData,
  getters.
- `JdbcSqlLog.java` — small pgjdbc diagnostic used while investigating
  getPrimaryKeys/getIndexInfo.
- `review_psql.sh` — psql 18 (and psql 16 subset) meta-commands, `-E`,
  `\gdesc`, `\gset`, `\copy`, `\watch`, `pg_dump -s`,
  `pg_dumpall --globals-only`.
- `extra_introspection.py` — startup/catalog queries typical of DBeaver,
  DataGrip, pgAdmin, Metabase and Grafana (written from memory).
- `reviewer-build-fix.patch` — the one-line build patch that had to be
  applied ONLY to the server build copy because branch HEAD does not compile.

## Build note (HIGH finding R0)

Branch HEAD (`88111df`) fails `cargo build`:

```
src/sql/exec.rs:28435:49: error[E0061]: this function takes 2 arguments but 1 argument was supplied
Value::Text(format_pg_array_literal(&vals))
```

This is a merge-resolution regression in the window `ArrayAgg` fast path.
For the client runs only, the server copy under
`~/bench/wt-review-catalog3-srv/src` was patched with
`reviewer-build-fix.patch`; the repository worktree was not modified.

## Run (on the Linux host)

```bash
# 1. extract worktree into ~/bench/wt-review-catalog3-srv/src, patch build copy
#    (see reviewer-build-fix.patch), build with CARGO_TARGET_DIR=.../target
# 2. start PostgreSQL 18 oracle on 19955 (own pgdata/socket)
# 3. start esuyo-server on 19966:
#    esuyo-server --data-dir .../dd --listen 127.0.0.1:19966 --auth trust --user esuyo
# 4. compile ReviewJdbc.java with ~/bench/tools/jdk21/bin/javac
cd ~/bench/wt-review-catalog3-srv
bash src/scripts/review_catalog3/run_all.sh 19966 19955 out
```

All processes are loopback-only and bounded by `timeout`; kill only PIDs you
started. Captured logs from this review round live in
`~/bench/wt-review-catalog3-srv/out/`.
