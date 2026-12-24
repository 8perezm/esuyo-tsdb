# PostgreSQL wire protocol

`esuyo-server` speaks just enough of the PostgreSQL frontend/backend
protocol (3.0) for psql, JDBC (pgjdbc), psycopg 3 and Grafana's
PostgreSQL data source to work against the existing storage/SQL engine.
The server layer lives in `src/pg/mod.rs` (built on `pgwire` 0.43 +
tokio) and runs the synchronous engine via `tokio::task::spawn_blocking`
on a shared `Arc<Engine>`. The library API is also usable in-process:

```rust
let engine = std::sync::Arc::new(esuyo_tsdb::Engine::open("db")?);
let handle = esuyo_tsdb::pg::start(engine, config).await?; // port 0 ok
let addr = handle.local_addr();
handle.shutdown().await;
```

## Running the server

```sh
cargo build --release --bin esuyo-server
ESUYO_PASSWORD=my-secret ./target/release/esuyo-server \
    --data-dir ./db --listen 127.0.0.1:5432
```

| flag | default | notes |
|---|---|---|
| `--data-dir <path>` | *(required)* | engine data root; `:memory:` for an in-memory engine |
| `--listen <addr>` | `127.0.0.1:5432` | `IP:port` |
| `--user <name>` | `esuyo` | the single accepted user name |
| `--password-file <path>` / `ESUYO_PASSWORD` | — | required unless `--auth trust` |
| `--auth scram\|md5\|cleartext\|trust` | `scram` | SCRAM-SHA-256 (4096 iterations), MD5, cleartext, or trust; trust is refused on non-loopback listen addresses |
| `--max-connections <n>` | `100` | excess connections get FATAL `53300` |
| `--idle-timeout-secs <n>` | `0` (off) | closes idle connections |
| `--statement-timeout-ms <n>` | `0` (off) | best effort (see deviations) |
| `--max-message-bytes <n>` | `16777216` (16 MiB) | handler-level query/parse size cap (`54000` on excess) |
| `--copy-chunk-rows <n>` | `100000` | rows per COPY chunk (see COPY commit semantics below) |
| `--result-memory-limit-bytes <n>` | `0` (off) | rejects a materialised result over the limit with `53200` *after* building it (does not bound memory); `SET esuyo_result_memory_limit` overrides per session (non-superusers may only lower an operator-set positive limit; raising it or `0` needs a superuser session, else `42501`) |
| `--query-memory-limit-bytes <n>` | min(1/8 of physical memory, 4 GiB) | per-statement materialisation budget: oversized sorts / GROUP BY / windows / joins fail with `53200` *while* being built; env `ESUYO_QUERY_MEMORY_LIMIT_BYTES`, session `SET esuyo_query_memory_limit` (`0` disables for superuser sessions; non-superusers may only lower an operator-set positive limit, else `42501`) |
| `--total-memory-limit-bytes <n>` | min(1/4 of physical memory, 4 GiB) | process-wide budget across active statements; env `ESUYO_TOTAL_MEMORY_LIMIT_BYTES`. See `docs/MEMORY.md` |
| `--log-queries` | off | one stderr line per statement (for capturing real-client SQL, e.g. what `psql -E` sends for a meta-command) |
| `--metrics-listen <addr\|off>` | `off` | HTTP `/health`/`/ready`/`/metrics` listen address (see `docs/OPERATIONS.md`) |
| `--metrics-allow-non-loopback` | off | explicit opt-in for a non-loopback `--metrics-listen` address |
| `-h` / `--help` | | |

Graceful shutdown on Ctrl-C. `SSLRequest` and `GSSENCRequest` are
answered `N` (no TLS — see deviations).

## Protocol support

- Startup 3.0, ParameterStatus (`server_version` = `16.0 (esuyo-tsdb 0.1)`,
  `server_encoding`/`client_encoding` = UTF8, `DateStyle=ISO, MDY`,
  `integer_datetimes=on`, `standard_conforming_strings=on`,
  `TimeZone=UTC`, `application_name` echoed, `port`), BackendKeyData,
  ReadyForQuery with transaction status byte (`I`/`T`/`E`).
- Simple query protocol: multiple `;`-separated statements in one `Q`
  message each produce their own result (splitting respects strings,
  quoted identifiers, line/block comments and dollar-quoting) and run
  as one implicit transaction block, as in PostgreSQL — see the
  implicit-transaction deviation note below for the exact rules;
  `EmptyQueryResponse` for empty queries; errors carry SQLSTATEs
  (syntax `42601`, undefined table `42P01`, undefined column `42703`,
  division by zero `22012`, overflow `22003`, type mismatch `42804`,
  unsupported `0A000`, read-only replica `25006`, outcome unknown /
  schema changed `40001`, cancel `57014`, disk full (`ENOSPC`/`EDQUOT`)
  `53100`, result-memory limit `53200`, internal `XX000`, …) and the
  connection stays usable afterwards.
- Extended protocol: Parse/Bind/Describe (statement and portal)/
  Execute/Close/Sync/Flush, named and unnamed statements, portal
  suspension honoured (`max_rows`), and errors discard pending input
  until Sync. Describe-before-Bind returns ParameterDescription /
  RowDescription from a plan-only engine prepare and never executes.
- Parameters `$1..$n` are substituted as typed AST literal nodes
  (never string concatenation). Text and binary formats are accepted
  for int2/int4/int8, float4/float8, numeric (OID 1700), bool,
  text/varchar and timestamp/timestamptz; OID 0 (unspecified)
  parameters are inferred from their text (integer → numeric for
  decimal-point/exponent text → bool → timestamp → text). Explicitly
  typed float4/float8/numeric parameters keep their own decoders.
- Session statements answered in the server layer: `SET` (any parameter;
  known ones are remembered per connection), `RESET`, `SHOW <param>`
  (unknown parameter → `42704`), `SHOW ALL`, `DISCARD ALL`,
  `DEALLOCATE [ALL]`, `version()`, `current_database()`,
  `current_schema()`, `current_user`/`session_user`, `pg_backend_pid()`,
  `SELECT 1`, `LISTEN`/`UNLISTEN`/`NOTIFY` (async `NotificationResponse`
  delivery at protocol sync points and while idle; commit-time
  semantics in `docs/USER-GUIDE.md`). `DECLARE`/`FETCH`/`CLOSE` work
  inside a transaction block (outside one: `25P01`, as in PostgreSQL),
  so psycopg server-side cursors work.
- `COPY t [(cols)] FROM STDIN|TO STDOUT`: text, CSV and
  binary formats, both `WITH (FORMAT …, DELIMITER, NULL, QUOTE,
  ESCAPE, HEADER …, ENCODING …)` and old-style `WITH CSV HEADER`
  syntaxes. Rows stream in chunks of `--copy-chunk-rows` (default
  100,000). **`COPY FROM` is all-or-nothing**, as in PostgreSQL: chunks
  stay invisible until the whole load commits, a failing row or a
  cancel leaves none of it, and the error is reported at CopyDone.
  `ENCODING` accepts only `UTF8`/`SQLASCII` (anything else is
  `0A000`); `HEADER MATCH` is supported for `COPY FROM` only
  (`0A000` for `TO`), and `HEADER` with binary format is a syntax
  error (`42601`). Unsupported (`0A000`): server-side files,
  `FORCE_NULL`/`FORCE_NOT_NULL` and other options. Details and
  chunking limits as described in [USER-GUIDE.md](USER-GUIDE.md).
- `COPY … TO STDOUT WITH (…, SUBSCRIBE [, FROM_SEQ n [, FROM_ORDINAL k]])`
  (pub/sub v1): a long-lived live feed. Each row is a binary/text COPY row
  whose first four columns are `esuyo_seq` (i64), `esuyo_ordinal` (i64),
  `esuyo_kind` (`I`/`D`/`X`) and `esuyo_payload` (nullable text), followed by
  the projected table columns. Resume with `FROM_SEQ`/`FROM_ORDINAL` using the
  last `(esuyo_seq, esuyo_ordinal+1)` pair. A lagging subscriber gets one
  in-band `X` control row and a clean CopyDone, then reconnects. `D` asks the
  client to rebaseline after a DELETE. Leader-bound; `SUBSCRIBE` on `COPY FROM
  STDIN` is rejected (`42601`). Config knobs: `subscription_lag_seq` (default
  100000), `subscription_lag_secs` (30), `subscription_max_producers` (16).
  The feed itself does not use out-of-band `NoticeResponse` or
  `LISTEN`/`NOTIFY` delivery (those exist as a separate feature);
  see the publish/subscribe description in [USER-GUIDE.md](USER-GUIDE.md).
- Pipelined `executemany`: consecutive Bind/Execute pairs
  for one fast INSERT on the unnamed portal are deferred and
  coalesced into a single append at Flush/Sync, then answered in
  order. An error at execute *s* commits the prefix `< s` and
  discards the rest of the pipeline until Sync. See
  the COPY section of [USER-GUIDE.md](USER-GUIDE.md) for the exact wire-order semantics.
- Engine SQL extensions pass through unchanged on both protocols,
  including clustering DDL: `CREATE TABLE t (...) CLUSTER BY
  (sym)` and `SEAL TABLE t [FOR DATE 'YYYY-MM-DD']` (see
  `docs/CLUSTERING.md`). `SEAL` on a replicated leader is logged and
  applied like any other statement (record kind 9).
- `CancelRequest` cooperatively cancels the in-flight statement:
  the engine checks a per-statement token at chunk granularity, so
  the blocking thread stops promptly, the client gets `57014`, and
  the connection stays usable (see deviations).
- Bounded-memory streaming: simple single-table `SELECT`s over disk
  tables and `COPY ... TO STDOUT` push encoded rows through a bounded
  channel to pgwire; a slow reader applies backpressure without any
  catalog/publish lock held by the producer, and cancel/timeout still
  end a stalled stream. Queries that must materialise (sorts,
  aggregates, derived tables) and in-memory tables use the ordinary
  buffered engine path. Both protocols get byte-identical wire results.
- Robustness: startup slow-loris timeout (30s), connection limit with
  `53300`, idle timeout, message-size cap, and a fuzz test (200 abrupt
  garbage/truncated connections) proving the server keeps serving.

### Type mapping

| engine type | wire OID (text format) | binary result |
|---|---|---|
| `bool` | 16 bool | 1 byte |
| `smallint` | 21 int2 | i16 big-endian |
| `integer` | 23 int4 | i32 big-endian |
| `long` / `bigint` | 20 int8 | i64 big-endian |
| `real` | 700 float4 | f32 big-endian |
| `float` / `double` | 701 float8 | f64 big-endian |
| `numeric(p,s)` | 1700 numeric (typmod reported) | PG numeric binary |
| `symbol` / `varchar` / `text` | 1043 varchar / 25 text | UTF-8 bytes |
| `timestamp` | 1114 timestamp | i64 µs since 2000-01-01 |

NULL is length −1 in both formats. Timestamps render in text format as
`YYYY-MM-DD HH:MM:SS.ffffff` (always six fractional digits, UTC;
nanoseconds are truncated toward −∞ to microseconds). Binary results
are offered for int2/int4/int8/float4/float8/numeric/bool/text/varchar/
timestamp; other types are always sent as text. Command tags: `SELECT n`,
`INSERT 0 n`, `DELETE n` (even at zero rows), `COPY n` (rows copied, for
both `COPY FROM` and `COPY TO`), `CREATE TABLE`,
`DROP TABLE`, `ALTER TABLE`, `SEAL TABLE`, `SET`,
`BEGIN`/`COMMIT`/`ROLLBACK`.

### Catalog stubs

Virtual, read-only catalogs are built live from the engine catalog and
resolve as `pg_catalog.x`, `information_schema.x` or bare `x`:
`pg_namespace`, `pg_class`, `pg_attribute`, `pg_type`, `pg_database`
(including the psql 16 `daticulocale`/`daticurules` columns),
`pg_roles`/`pg_user` (including `rolbypassrls`), `pg_settings`, empty
`pg_proc`/`pg_index`/`pg_constraint`/`pg_description`/`pg_attrdef`
(with the usual columns), basic `pg_am`/`pg_tablespace`, and
`information_schema.tables` / `.columns` / `.schemata`. User table
`oid`s are a stable FNV-1a hash of the table name into
20000..100000 (collision-probed within the current table set), so a
table's oid stays fixed while it exists and always fits unsigned
32 bits; virtual catalog oids are 100000+. `public` is namespace
2200, `information_schema` 16385, `pg_catalog` 11. All virtual relations live in `pg_catalog` — none is
listed as a `public` user object (`\dt` shows only real user tables);
virtuals are reachable only by qualified/bare catalog name.

**Catalog schemas are generated, not hand-written.** Every PG16
system catalog (`CATALOG(...)` blocks in the upstream headers under
`tests/fixtures/pg16_src/catalog/pg_*.h` — 64 catalogs, 597 columns)
is registered as a virtual table (populated where the engine has
rows, empty otherwise) with the exact header column order and engine
types mapped from the C types (`Oid`/`reg*`/`int*` → `Long`,
`float*` → `Float`, `bool` → `Bool`, `timestamptz` → `Timestamp`,
everything else including array/vector/`pg_node_tree` types →
text). The checked-in generator is
`scripts/generate_pg_catalog.py` →
`src/sql/pg_catalog_schema.rs`; regenerate after updating the
fixtures with:

```sh
python3 scripts/generate_pg_catalog.py
```

Populated catalogs keep a superset schema in header order (rows are
remapped by column name; header-only columns get type-zero defaults,
e.g. `false` for bool). Views psql references are empty stubs with
the `system_views.sql` column sets unless populated above
(`pg_tables`, `pg_roles`, `pg_user`, `pg_settings`): `pg_views`,
`pg_indexes`, `pg_matviews`, `pg_shadow`, `pg_group`, `pg_policies`,
`pg_rules`, `pg_user_mappings` (`pg_stat_*` views are not provided).
`tests/pg_catalog_coverage.rs` proves this from source: it parses
the headers itself and probes every column, scans `describe.c` for
every referenced relation/function, and checks `<alias>.<column>`
references block by block.
PG-isms needed by real clients are rewritten in the compatibility
layer: regex operators (`~`, `~*`, `!~`, `!~*`, `OPERATOR(pg_catalog.~)`),
`COLLATE pg_catalog.default` (ignored), casts to `regclass`/`oid`/
`name`/`text`/`int4` (including schema-qualified spellings such as
`::pg_catalog.oid` and `::pg_catalog.regclass`),
`pg_table_is_visible`/`pg_type_is_visible`/`pg_function_is_visible`/
`pg_operator_is_visible`/`has_*_privilege` = true,
`pg_get_userbyid`, `format_type`, `array_to_string`, `current_setting`,
`obj_description`/`col_description`/`shobj_description` = NULL,
`quote_ident`/`quote_literal`, `format(...)` (`%s`/`%I`/`%L`/`%%`),
`concat_ws(...)` (NULL components skipped), `btrim`/`lower`/`upper`,
`pg_relation_is_publishable`/`pg_has_role` (true for non-NULL),
`pg_describe_object`/`pg_partition_ancestors` (NULL scalar stubs),
`= ANY(ARRAY[...])` and `= ANY(array_column)` (elementwise over the
PG array-literal text stored in array-valued catalog columns, e.g.
psql's `'d' = any(stxkind)`), `array_agg` (real aggregate returning a
PG array literal; NULL over empty input), `string_agg` (real
aggregate, literal delimiter), `array_upper` (dimension 1 over the
array-literal text), `current_schemas(...)` /
`(current_schemas(...))[1]`, `array_upper`, `generate_series(lo, hi)`
with literal bounds, correlated scalar/`EXISTS` subqueries of the
narrow psql-describe shape (inner-only conjuncts plus `inner = outer`
equalities) rewritten to `LEFT JOIN` derived tables, `nullif`, and
`version()`/`current_database()`/`current_schema()`/`pg_backend_pid()`.
Unknown-typed text literals coerce in comparisons against
numeric/bool operands (`oid = '16385'`, `qty = '5'` — psql passes
oids as quoted literals; unparseable literals error with
`invalid input syntax for type bigint: "abc"`, and column-vs-column
typed mismatches stay strict). The system column `alias.tableoid`
resolves to the base table's catalog oid, `ARRAY(SELECT ...)`
degrades to NULL (blank in `array_to_string` describe listings),
and correlated subqueries over catalog tables whose shape the JOIN
rewrite cannot handle degrade to NULL/empty-`EXISTS`.
`pg_get_functiondef` on an unknown oid errors informatively, and an
unknown bare `::regproc` literal errors as
`function "nosuch" does not exist` (`\sf nosuch`);
`pg_get_function_result`/`pg_get_function_arguments`/
`pg_get_function_identity_arguments`/`pg_get_triggerdef`/
`pg_get_ruledef`/`pg_get_viewdef`/`pg_get_statisticsobjdef_columns`/
`pg_get_partkeydef`/`pg_get_partition_constraintdef`/
`pg_get_serial_sequence` (all three-argument `pg_get_expr` and
two-argument `pg_relation_size` forms included) return NULL, as PG
does for objects that have none of the described property. A
`psql16_describe_function_coverage` test probes every helper
describe.c calls with plausible arguments and fails on any
`unsupported function` result.

The Time-series extensions (`SAMPLE BY`, `LATEST ON`, `ASOF JOIN`,
window functions) and the Grafana query shapes both work over simple
and extended protocols, including through parameter binding:
`extract(epoch from ts)` / `date_part('epoch', ts)` return float8
seconds, `to_timestamp(double)` converts back, `floor(...) * 60` is
float8, and `::timestamp` / `::timestamptz` casts are accepted
(timestamptz is treated as UTC).

## Verified clients

`tests/pg_protocol.rs` (31 tests) runs the server in-process on port 0
and covers auth modes, simple/extended protocols, typed parameters
(text+binary, NULL), portal suspension, transaction status bytes,
catalog joins, psql-16 introspection SQL (`\l`/`\dt`/`\d t`/`\dn`/
`\conninfo` equivalents), time-series SQL, Grafana shapes, 16
concurrent SCRAM clients, a 1M+ row streamed result, the connection
limit, idle timeout, and fuzzing. `tests/pg_psql16_meta.rs` (8 tests)
sends the verbatim psql 16.16 fixture queries (see the
meta-command coverage list below). `tests/pg_catalog_coverage.rs`
(4 tests) derives its expectations from the PG16.16 sources in
`tests/fixtures/pg16_src/` (headers + `psql/describe.c`) rather than
captured transcripts.

Real-client scripts in `scripts/` were run against a live
`esuyo-server` (SCRAM, `--log-queries`). The block below is a
template: start that server on port 5433 first, and the JDBC half
also needs a JDK and `postgresql-42.7.4.jar` on your machine.

```sh template
# psycopg 3 (python3 -m pip install "psycopg[binary]" in a venv; start
# esuyo-server listening on port 5433 first — the script's default DSN
# targets 127.0.0.1:5433, and any port works if passed in the DSN)
ESUYO_PASSWORD=esuyo-test-pw python3 scripts/check_psycopg.py \
  "host=127.0.0.1 port=5433 dbname=esuyo user=esuyo password=esuyo-test-pw"
# -> all checks PASS, ending "ALL PSYCOPG CHECKS PASSED"
# covers: typed %s params, cur.description OIDs (varchar 1043, float8 701),
# fetchmany, executemany, COPY IN (text + CSV/HEADER), COPY OUT, COPY
# bad-row recovery (nothing from a failed COPY is kept), SAMPLE BY / LATEST ON /
# ASOF JOIN, Grafana epoch query [(1796983200.0, 191.75), ...], SET/SHOW,
# pg_class, information_schema, 42P01 recovery, tx commit/rollback
# deviation, DECLARE rejected 0A000, sql.Identifier quoting.

# pgjdbc 42.7.4 (port argument: the script's default is 5433)
javac -cp postgresql-42.7.4.jar -d classes scripts/JdbcCheck.java
java -cp postgresql-42.7.4.jar:classes JdbcCheck 127.0.0.1 5433 esuyo esuyo-test-pw
# -> all checks PASS, ending "ALL JDBC CHECKS PASSED"
# covers: PreparedStatement typed params, executeBatch, CopyManager
# copyIn (text + CSV), copyOut, COPY bad-row recovery, DatabaseMetaData
# getTables/getColumns/getSchemas/getTypeInfo, ResultSet getters + column
# types (DOUBLE/BIGINT), autocommit=false + commit, rollback deviation,
# SAMPLE BY, Grafana query, 42P01 via getSQLState, recovery.
```

`scripts/check_psql.sh` runs the psql test fixtures
`tests/fixtures/psql16/session.sql` + `meta.sql` + `meta2.sql` +
`meta3.sql` verbatim under real psql 16 (`-f`, no `ON_ERROR_STOP`),
asserts the key rendered lines (`List of relations`,
`Table "public.trades"`, `Access method: heap`,
`Did not find any relation named "nosuch"`, …) and fails on any
unexpected `ERROR:` (allowlisting only the fixtures' intentional
errors: `session.sql` lines 20/21/23 and `\sf nosuch` at
`meta.sql` line 15; `meta2.sql` and `meta3.sql` must produce no
errors). It was not run during development because psql exists only
inside WSL on the development machine, where reaching the
Windows-hosted server is blocked; the identical SQL is covered
in-process by `tests/pg_psql16_meta.rs` (fixture queries extracted to
`tests/fixtures/psql16/q_*.sql`, ground truth in
`meta_commands_with_E.txt`, `meta_commands_stage2_with_E.txt`,
`meta2_commands_with_E.txt` and `describe_stage3_with_E.txt`,
replayed in order with live-oid substitution). Run it from WSL
against a live server started with `--log-queries` if you also want
the captured SQL.

### psql meta-command coverage

Verified against real psql 16.16 SQL (test fixtures in
`tests/fixtures/psql16/`, replayed in order with live-oid
substitution by `tests/pg_psql16_meta.rs`):
from `meta_commands_with_E.txt` + `meta_commands_stage2_with_E.txt`:
`\l`, `\dn`, `\dt`, `\dt+`, `\d`, `\d trades` (stages 1–2: lookup +
rel-info by quoted oid), `\d+ quotes` (stages 1–2), `\dT`, `\du`,
`\di`, `\dv`, `\df`, `\dx`, `\d nosuch` (zero rows, so psql prints
`Did not find any relation named "nosuch".`), and `\sf nosuch`
(`'nosuch'::regproc` errors `function "nosuch" does not exist`).
From `meta2_commands_with_E.txt`: `\dS`, `\d+ trades` (stages 1–2),
`\dp`, `\db`, `\dD`, `\dC`, `\dd`, `\dg`, `\dL`, `\do`, `\dF`, `\dFd`,
`\dc`, `\des`, `\det`, `\drds`, `\dRp`, `\dO`, `\dy`, `\dP`, `\da`,
`\d trades` (stages 1–2), `\d quotes` (stages 1–2), `\dt trade*`,
`\dt+ public.*`, `\d+ pg_class` (stages 1–2).
From `describe_stage3_with_E.txt`: `\d trades`, `\d+ trades`,
`\d quotes`, `\d+ quotes` through the columns, policies and
extended-statistics stages (all 20 blocks). The column rows are
asserted exactly in `psql16_describe_columns_exact_shape` (ts/sym/
px/qty with types `timestamp without time zone` / `character
varying` / `double precision` / `bigint`, blank Default/Collation,
nullable; `\d+` storage `p`/`x`/`p`/`p` (`x` = extended, per
describe.c's attstorage mapping), blank stats target and
description). The stages *after* extended statistics (indexes,
check/FK constraints, referenced-by, policies, rules, publications,
inheritance/child tables) were never reached by psql in that
transcript — it died at the statistics stage — so the exact
describe.c queries for them are exercised in-process in
`psql16_describe_later_stages` (empty results, NULL helper stubs),
together with `psql16_describe_function_coverage` and the
source-derived `tests/pg_catalog_coverage.rs` (header-column probes
for all 64 catalogs, describe.c relation/function scan, alias.column
extraction, and replay of the main `\dt`/`\dS`/`\di`/`\dv`/`\ds`/
`\df`/`\dn`/`\du`/`\dp`/`\l`/`\dT`/`\dx` listing queries). Two
describe.c forms are gated off for ordinary heap tables and are
therefore not reconstructed: the exact trigger query (its
`pg_partition_ancestors(...) WITH ORDINALITY` parent subquery is
only sent when `hastriggers`, and the `pg_partition_*`/`ts_token_type`/
`pg_options_to_table` SRFs have scalar NULL stubs only, no
FROM-position evaluation) and the sequence "Owned by" query
(relkind `S` only). The publications query's correlated
column-list subquery (over `generate_series` + subscript) degrades
to NULL over the empty publication stubs, which is the correct
result when no publications exist.

Best-effort (describe.c-shaped queries written from psql knowledge,
NOT captured from a live psql 16.16 run; exercised only as
no-error/no-panic smoke shapes in `psql16_broader_describe_shapes`):
`\dFp`, `\dFt`, `\dew`, `\deu`, `\dRs`, `\sv`, `\dAc`, `\dAf`,
`\dAo`, `\dAp`, and the later `\d <table>` detail stages noted
above. These rely on the empty/system catalog stubs above; any
shape outside the supported rewrite set returns an informative SQL
error (connection stays usable) rather than panicking. Treat this
list as unverified until re-captured with `psql -E` the same way as
the fixture set.

## Deviations / limitations

- **No TLS**: `SSLRequest`/`GSSENCRequest` are refused (`N`).
- A zero-row `COPY … TO STDOUT` with header/binary framing can
  report a tag count off by one (pgwire counts the CopyData
  framing messages).
- **Cursors**: `DECLARE`/`FETCH`/`CLOSE` inside a transaction block
  (`LISTEN`/`NOTIFY` are supported too — see above). Sequence calls
  (`nextval`/`setval`) in a `FROM`-producing query are also `0A000`;
  `INSERT ... RETURNING` and `DELETE ... RETURNING` are both supported
  (column lists, `*`, expressions and aliases) over the simple and
  extended protocols, each keeping its DML command tag.
- **Explicit transactions are real for `INSERT`/`COPY FROM`/
  `INSERT … SELECT`**: inside
  `BEGIN`, writes stage in the session buffer (several tables per
  block), invisible to others — visible to the owning session's own
  reads — until `COMMIT` publishes them all-or-nothing through the
  COPY transaction records (one `Batch` decision in WAL modes, a
  journal-group decision standalone; no new log kinds);
  `ROLLBACK`/disconnect/crash discard them. `SAVEPOINT` /
  `RELEASE` / `ROLLBACK TO` operate on the buffer correctly
  (`3B001` for unknown names); a statement error puts the block in
  the aborted state (`25P02` until rollback, cleared by
  `ROLLBACK TO`), and `COMMIT` of a failed block discards the whole
  buffer and answers with the `ROLLBACK` tag. `UPDATE`/`DELETE`/DDL
  inside a block run immediately after publishing staged rows first
  (statement order preserved), each with a `WARNING` (SQLSTATE
  `01000`) that it is not covered by the transaction; `ROLLBACK`
  and failed `COMMIT` repeat a warning listing what remains
  applied. `COPY TO`/`SUBSCRIBE` by the owning session while rows
  are staged is refused `0A000`. Staged bytes are bounded by the
  query memory limit (`53200`). Autocommit statements take the
  unchanged fast path.
- **Simple Query strings are implicit transactions** (issue #378):
  a `Query` message holding two or more statements runs them in one
  implicit transaction built on the explicit-transaction machinery
  above, so a failure midway rolls the whole string back and the
  connection reports idle, exactly as in PostgreSQL. Dividing
  pieces behave as in PostgreSQL: `BEGIN` converts the implicit
  block into an explicit one (rows staged before it belong to the
  block), `COMMIT`/`ROLLBACK` end the current block, and statements
  after them start a fresh implicit block; a string that arrives
  inside an explicit block runs inside it unchanged (an error
  leaves it aborted). `SAVEPOINT`/`RELEASE`/`ROLLBACK TO` inside an
  implicit block are refused `25P01` (rolling the block back), and
  `VACUUM` inside an implicit block is refused `25001`, both as in
  PostgreSQL. The whole string is parsed before anything executes
  (as in PostgreSQL), so a syntax error anywhere in it runs
  nothing. A single-statement `Query` takes the unchanged
  autocommit path. **Deviation:** statements the explicit
  transaction cannot hold end the implicit segment instead —
  `CREATE`/`DROP`/`ALTER`/`REFRESH` (including `CREATE INDEX` and
  materialized-view DDL), `GRANT`/`REVOKE`/`COMMENT`/`CALL`/`DO`/
  `CHECKPOINT`/`ANALYZE`/`CLUSTER`/`REINDEX`, `SEAL`, `COMPRESS`,
  `BACKUP`, `EXPLAIN`, `COPY TO`, `SET ROLE`/`SET SESSION
  AUTHORIZATION`, `VERIFY TABLE` and the `SET/SHOW TIER*` /
  `MOVE PARTITION*` statements: the segment before such a statement
  commits, the statement runs as before, and following statements
  form a new segment, so atomicity does not span them (PostgreSQL
  would roll them back with the string). Unrecognized statements
  are not boundaries: they run inside the segment and roll it back
  on error. Inside an explicit `BEGIN` block these statements keep
  the publish-first behaviour described above; in-memory
  `TRUNCATE` likewise keeps its publish-first fallback inside any
  block. Staged bytes in an implicit segment are bounded by
  `esuyo_query_memory_limit` as in an explicit block; a statement
  that would exceed the bound against a non-empty segment flushes
  the segment staged so far as its own commit and retries in a
  fresh segment, so a batch that succeeded statement-by-statement
  in autocommit still succeeds — with the same chunking caveat for
  a later failure in an over-limit batch.
- **Microsecond timestamps**: engine nanoseconds are truncated toward
  −∞ to µs on the wire (text always shows six fractional digits;
  binary is µs since 2000-01-01).
- **`SET`/`SHOW` vs `current_setting()`**: server-layer `SET` values
  are remembered per connection for `SHOW`, but the SQL function
  `current_setting()` reads a static default table — the two do not
  share state.
- **`::timestamptz` is treated as UTC**; numeric timezone offsets in
  timestamp literals (`+00:00`, `+0000`, `Z`, …) are converted to UTC.
  timestamp ± interval arithmetic (e.g. `ts + interval '1 day'`) **is**
  supported (literal intervals only, folded to ns; no interval column
  type). A bare `INTERVAL '1 day'` expression is `0A000`.
- **Statement timeout / CancelRequest (cooperative `57014`)**: both
  cancel the statement for real. Each statement runs under a
  per-statement token (atomic flag + deadline) that the engine
  checks per partition/chunk (never per row on hot paths) across
  scans, aggregation, SAMPLE BY, ASOF JOIN, window functions,
  LATEST ON, sorting, joins, and COPY, and in Raft mode the leader's
  wait for its state machine to apply the log before planning a
  write; the blocking thread is
  awaited until it observes the cancellation, then the client gets
  SQLSTATE `57014` ("canceling statement due to user request" /
  "…statement timeout") and the connection remains usable. The
  timeout comes from `--statement-timeout-ms` (default `0` = off),
  overridable per session with `SET statement_timeout` (including
  `0` to disable; `SHOW statement_timeout` reports it). Caveats:
  checks happen at chunk granularity (262144 rows), so very long
  uninterruptible segments (one huge sort chunk, an append already
  past its log/propose point) finish before `57014` is sent; a
  write already logged/proposed is past the point of cancellation
  and always applies in full — a cancelled write that never reached
  that point applies nothing (this includes COPY IN, which is
  all-or-nothing). As a last resort, if
  the engine thread has not stopped 30s after cancellation, the
  `57014` is sent and the thread detached.
- **Idle timeouts**: `idle_in_transaction_session_timeout` (PostgreSQL
  semantics) terminates a session that sits idle inside a transaction
  block — waiting for the next message, including the
  failed-transaction state — longer than the limit: the client gets
  FATAL `25P03` ("terminating connection due to idle-in-transaction
  timeout"), the transaction is rolled back (every lock released,
  every staged write discarded, exactly as on disconnect) and the
  connection closes. `idle_session_timeout` does the same for a
  session idle *outside* a transaction block, with FATAL `57P05`.
  Neither timer runs during a query or a COPY. Both default to `0`
  (off) via the server flags `--idle-in-transaction-timeout-ms` /
  `--idle-session-timeout-ms`, and are overridable per session with
  `SET` (millisecond integers or unit strings such as `'150ms'`,
  `'2s'`; `0` disables), `RESET`, or a startup `-c name=value`
  option; `SHOW` reports the effective value. When both are `0` no
  timer runs.
- **Message-size cap is handler-level**: pgwire's codec allows ~1 GiB
  frames; `--max-message-bytes` is enforced when the query/parse
  message is handled (`54000` statement-too-complex).
- **Virtual catalog quirks**: bool catalog columns are never NULL;
  a user table named `tables`/`columns`/`schemata` shadows the bare
  information-schema aliases; `generate_series` rewrites only support
  literal integer bounds (≤10,000 rows) — non-literal bounds in FROM
  position (e.g. psql's publications query) degrade the enclosing
  correlated catalog subquery to NULL instead of evaluating; the
  correlated
  `relkind`-on-`typrelid` subquery in pgjdbc's `getTypeInfo` is
  rewritten to `false` (every virtual `pg_type` row has
  `typrelid = 0`, so the outcome is unchanged).
