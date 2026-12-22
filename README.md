# esuyo-tsdb

A Rust time-series database: memory-mapped column files in daily
partitions, an embedded SQL engine, a PostgreSQL wire protocol server,
and optional replication (manual leader/replica or Raft), a read
gateway, and offline backup/restore. It speaks enough of the
PostgreSQL frontend/backend protocol (3.0) for clients such as psql,
psycopg 3, JDBC (pgjdbc) and Grafana's PostgreSQL data source to
connect. Detailed references are in [`docs/`](docs/); this file is an
overview and quickstart.

**Bringing your own tick data?** Follow
[`docs/GETTING-STARTED.md`](docs/GETTING-STARTED.md) (install, load CSV/COPY,
ten queries, operations and limits), or run the verified 10M-row example in
[`examples/`](examples/). q users can start with
[`docs/MIGRATING-FROM-KDB.md`](docs/MIGRATING-FROM-KDB.md).

## Build and run

v1 supports **Linux only**: the server and gateway are built and
tested on Linux (see `packaging/` for the Linux container/systemd
deployment). Windows and macOS are not supported for v1, although
some Windows code paths remain in the source.

```sh
cargo build --release --bin esuyo-server
cargo build --release --bin esuyo-gateway   # optional, see Gateway below
```

Quickstart (SCRAM authentication is the default, so a password is
required unless `--auth trust` is used):

```sh
# terminal 1
export ESUYO_PASSWORD='change-me'
./target/release/esuyo-server --data-dir ./db --listen 127.0.0.1:5432

# terminal 2 (psql is one client; any PostgreSQL client works)
psql -h 127.0.0.1 -p 5432 -U esuyo -d esuyo
```

```sql
CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG);
INSERT INTO trades VALUES
  ('2026-12-11 10:00:00', 'AAPL', 191.5, 100),
  ('2026-12-11 10:00:30', 'AAPL', 192.0, 50),
  ('2026-12-11 10:01:00', 'MSFT', 402.25, 25);
SELECT sym, avg(px) FROM trades GROUP BY sym;
SELECT ts, sym, avg(px) FROM trades SAMPLE BY 1h ORDER BY ts, sym;
```

Server defaults: listen `127.0.0.1:5432`, user `esuyo`, auth `scram`
(SCRAM-SHA-256, 4096 iterations), `--max-connections 100`,
`--idle-timeout-secs 0` (off), `--statement-timeout-ms 0` (off),
`--max-message-bytes 16777216`, `--copy-chunk-rows 100000`,
`--result-memory-limit-bytes 0` (off), plus the materialisation budgets
`--query-memory-limit-bytes` (default min(1/8 of physical memory, 4 GiB)) and
`--total-memory-limit-bytes` (default min(1/4 of physical memory, 4 GiB), process-wide). Run
`esuyo-server --help` for the full flag list;
[`docs/PROTOCOL.md`](docs/PROTOCOL.md) documents the wire protocol,
type mapping and catalog stubs.

## SQL

One statement per `Engine::execute` call in the library API; the wire
server also handles multiple `;`-separated statements in a simple
query message. Supported:

- `CREATE TABLE` (including `IF NOT EXISTS` / `OR REPLACE` and
  `CLUSTER BY (symcol)`, see [`docs/CLUSTERING.md`](docs/CLUSTERING.md)),
  `DROP TABLE` (including `IF EXISTS`), `SEAL TABLE t [FOR DATE '...']`,
  `ALTER TABLE` (`ADD COLUMN [IF NOT EXISTS] <name> <type>
  [DEFAULT <literal>]`, `DROP COLUMN`, `RENAME TO`,
  `RENAME [COLUMN] <col> TO <col>`, `ALTER COLUMN <col> TYPE <type>`,
  `ALTER COLUMN <col> SET/DROP DEFAULT`, `ALTER TABLE t SET/DROP SORTED <ts-col>`
  / `SET/DROP GROUPED <sym-col>`; multiple comma-separated
  actions in one statement are applied together),
  `COMPRESS TABLE <t> [FOR DATE '...']` (see below)
- `INSERT ... VALUES` (single- or multi-row, optional column list,
  bare `DEFAULT` cells and `DEFAULT VALUES`), `INSERT ... SELECT`, and
  `INSERT ... RETURNING`; `DELETE ... RETURNING` is supported too
  (column lists, `*`, expressions, aliases; see below)
- `SELECT` with `WHERE`, `GROUP BY` (including `ROLLUP`, `CUBE` and
  `GROUPING SETS`), `HAVING`, `ORDER BY`,
  `LIMIT`/`OFFSET`, `FETCH FIRST n ROWS ONLY`, `DISTINCT [ON]`;
  joins (`INNER`/`JOIN`, `LEFT [OUTER] JOIN`, `RIGHT [OUTER] JOIN`,
  `FULL OUTER JOIN`, `NATURAL` joins, `CROSS JOIN`, comma joins,
  `ON`, `USING`); scalar subqueries, `IN`/`NOT IN (SELECT ...)`,
  `EXISTS`/`NOT EXISTS`, derived tables including decorrelated
  `LATERAL` derived tables and correlated scalar/`EXISTS`/`IN`/
  `ANY`/`ALL` subqueries of the shapes listed in the user guide,
  non-recursive `WITH` CTEs; `UNION` / `UNION ALL`,
  `INTERSECT` / `EXCEPT` (each optionally `ALL`); `QUALIFY` filters
  rows after window functions; `PIVOT` / `UNPIVOT` reshape rows and
  columns (explicit value lists only); aggregate `FILTER (WHERE ...)`
- Expressions: arithmetic (`+ - * / %`, `||`, `^`), comparisons,
  `AND`/`OR`/`NOT` with three-valued NULL logic, `IS [NOT] NULL`,
  `IS DISTINCT FROM`, `IN`, `[NOT] BETWEEN`, `LIKE`/`ILIKE`, `CASE`,
  `CAST`
- Scalar functions include `abs`, `round`, `floor`, `ceil`, `sqrt`,
  `ln`, `exp`, `power`, `coalesce`, `nullif`, `lower`, `upper`,
  `length`, `concat`, `now`, `date_trunc`, `extract`, `greatest`,
  `least`, `sign`, `trunc`, `log10`, `substring`/`substr`, `replace`,
  `trim`, `strpos`/`position`, `left`, `right`
- Aggregates: `count`, `sum`, `min`, `max`, `avg`, `first`, `last`,
  `count(DISTINCT x)`, `stddev_samp`/`stddev`, `stddev_pop`,
  `var_samp`/`variance`, `var_pop`, `median`, `array_agg`, `string_agg`,
  plus `corr`, `covar_pop`/`covar_samp` and the `regr_*` family — all of
  these also work as window functions (`OVER`), as do `first`/`last`;
  `WITH RECURSIVE` and base-table `TABLESAMPLE BERNOULLI`/`SYSTEM`
  (with optional `REPEATABLE`) are supported.
  Result types follow PostgreSQL: `sum` of `smallint`/`integer` is
  `bigint`, of `bigint` is `numeric`, and of `numeric(p,s)` keeps
  `(p,s)`; `avg` of any integer or numeric input is `numeric` (exact
  decimal division), of `real`/`double` it is `double`
- Time-series extensions: `SAMPLE BY <n><unit>` with units
  `us|ms|s|m|h|d|w` (plus `FILL(...)` and `ALIGN TO ...`),
  `LATEST ON <ts> PARTITION BY ...`, `ASOF JOIN` / `LT JOIN` /
  `SPLICE JOIN` (with optional `TOLERANCE`), `WINDOW JOIN ... RANGE BETWEEN ... [WJ1]`
  (with `FIRST`/`LAST`/weighted aggregates over the right-hand table),
  financial aggregates `vwap(px, size)` / `wavg(weight, value)` /
  `weighted_sum`, `percentile_cont|disc(p) WITHIN GROUP (ORDER BY x)`,
  and moving/row-to-row functions `mavg|msum|mcount|mmin|mmax|mdev(x, n)`,
  `deltas`, `ratios`, `fills` over named windows
- Window functions (`row_number()`, `rank()`, `dense_rank()`, `lag(...)`,
  `lead(...)`, `first_value`, `last_value`, and `sum`/`avg`/`min`/`max`/`count`
  over `ROWS` and `RANGE` frames (offset, `UNBOUNDED` and `CURRENT ROW`
  bounds)). `last(x) OVER (...)` is not a supported window
  aggregate; use `LATEST ON` or `LAST(right.x)` inside a `WINDOW JOIN`.
- Keyed tables: `PRIMARY KEY (...)` with `INSERT ... ON CONFLICT (<key>) DO
  UPDATE SET ... = excluded.<col>` (the conflict target is mandatory). Do not
  combine `PRIMARY KEY` with `CLUSTER BY` on one table in this build — see
  [`docs/LOADING-CSV.md`](docs/LOADING-CSV.md).
- Live feed: `COPY <table> TO STDOUT WITH (FORMAT binary, SUBSCRIBE
  [, FROM_SEQ n [, FROM_ORDINAL n]])` — see [`docs/KDB-PARITY.md`](docs/KDB-PARITY.md).

`FILL` generates the missing buckets between a key's first and last
observed bucket (never outside them; check the emitted range when combining
it with a `WHERE` filter — see [LOADING-CSV.md](docs/LOADING-CSV.md)): `NULL` fills counts with 0
and other aggregates with NULL, a numeric literal does the same
with that constant, `PREV` carries the previous bucket's values,
and `LINEAR` interpolates each numeric aggregate linearly (by
bucket distance) between the nearest observed *non-NULL* values
of that aggregate — a NULL aggregate (e.g. `avg` over an
all-NULL bucket) counts as "no measurement" and is skipped as an
interpolation endpoint; on a side with no non-NULL value the
nearest one is held constant, and an aggregate that is NULL at
every observed bucket stays NULL. Observed buckets are never
altered. (`LINEAR` with a NULL endpoint in older versions carried
the previous value, NULL included, which made it degrade to
`PREV` whenever an endpoint was NULL.)

**Literal types (PostgreSQL parity).** An integer literal that fits in
`bigint` is typed `bigint`; integers that overflow `bigint` and any
literal containing a decimal point or exponent (for example `1.5`
or `2e3`) are typed `numeric` (PG OID 1700). So `SELECT 1.5` reports
`numeric` to clients, `2.5::bigint` rounds half away from zero, and
`0.1 + 0.2` is exactly `0.3` rather than `0.30000000000000004`.
When a decimal literal is used with a `DOUBLE`/`REAL` column it is
folded to a float at planning time, so float predicates, arithmetic,
partition pruning and sorted/parted-column searches keep their
existing vectorised fast path; the fast `INSERT ... VALUES` path
resolves decimal literals once against the target column type before
appending rows. Untyped (OID 0) text parameters with a
decimal point or exponent follow the same rule; explicitly typed
`float4`/`float8`/`numeric` parameters are decoded by their OID as
before. `SAMPLE BY FILL(...)` and `ASOF`/`SAMPLE BY` literal syntax
is unchanged.

Not supported (reported as `Error::Unsupported`, SQLSTATE `0A000` over
the wire): `MERGE`, recursive CTEs, correlated subquery shapes outside
the decorrelated forms listed in the user guide, and other statements
outside the list above.

`DELETE FROM t [WHERE ...] [RETURNING ...]` is supported on disk and
in-memory tables (standalone, manual replication and Raft): it masks the
rows that matched when the statement started, so it is all-or-nothing
and `INSERT`/`COPY`/`SELECT` keep running; the tag is `DELETE n`
(`n` = rows newly deleted). Rows appended after the scan began survive.
`RETURNING` returns exactly the rows the statement deleted, with the
projected expressions' result types; it uses the same simple/extended
protocol path as `INSERT ... RETURNING` and keeps the `DELETE n` tag.
To bound memory a RETURNING result over 1,000,000 rows is rejected with
SQLSTATE `53200` before anything is deleted (`ESUYO_DELETE_RETURNING_MAX_ROWS`
overrides the limit); plain `DELETE` is not limited. On disk, deleted
rows keep their space until vacuumed — `VACUUM TABLE t` (or bare
`VACUUM` for all tables), a seal, or an `ALTER` rewrite (the threshold
auto-vacuum sweep is opt-in and off by default); on in-memory tables the rows are filtered from the
vectors in place. `CLUSTER BY` tables work in Raft mode too, where every layout
change is logged. Details are in
[`docs/USER-GUIDE.md`](docs/USER-GUIDE.md#deleting-rows).

`UPDATE t SET col = expr [, ...] [WHERE ...] [RETURNING ...]` is
supported on disk and in-memory tables (standalone, manual replication
and Raft): it takes the statement-start snapshot, so every `SET` and
`WHERE` expression reads the old row image (`SET a = b, b = a` swaps
the two columns); the statement is all-or-nothing and
`INSERT`/`COPY`/`SELECT` keep running during the scan — rows appended
after it began are outside the snapshot, survive untouched, and never
appear in `RETURNING`; the tag is `UPDATE n` (always counted, so
`UPDATE 0` prints too). `RETURNING` reports the post-update row image
over both the simple and extended protocols (with `$n` parameters),
keeping the `UPDATE n` tag; a result over 1,000,000 rows is rejected
with SQLSTATE `53200` before anything changes
(`ESUYO_UPDATE_RETURNING_MAX_ROWS` overrides the cap; plain `UPDATE` is
not limited). Assigning the designated timestamp column — the one that
keys the daily partitions — is rejected with a clear error. On disk an
update commits as a sparse per-partition patch overlay (positions never
move), baked into the base columns by a later `SEAL`, `VACUUM` or
`COMPRESS TABLE` rewrite (or carried forward by an unrelated
`ALTER`); an `ALTER` that drops, retypes, renames, copies over,
copies from, or reads a patched column in a retype `USING`
expression refuses until the partition is sealed.
Updates replicate as one WAL record (kind 22) in manual mode and Raft;
older binaries reject that kind and fence cleanly. Live subscribers are
not sent updated rows as new ticks — they receive the same
`rebase:<table>:<seq>` control event as for `DELETE`. Semantics are
summarised in [`docs/USER-GUIDE.md`](docs/USER-GUIDE.md).

Not supported (reported as `Error::Unsupported`, SQLSTATE `0A000` over
the wire): `MERGE`, recursive CTEs, correlated subquery shapes outside
the decorrelated forms listed in the user guide, and other statements
outside the list above.

Column types, with the SQL spellings accepted, are `BOOLEAN` (1 B, no
NULL); `SMALLINT`/`INT2` (2 B), `INTEGER`/`INT`/`INT4` (4 B),
`BIGINT`/`LONG`/`INT8` (8 B); `REAL`/`FLOAT4` (4 B),
`DOUBLE`/`DOUBLE PRECISION`/`FLOAT`/`FLOAT8` (8 B);
`NUMERIC`/`DECIMAL(p,s)` (exact decimal: 8 B for `p ≤ 18`, 16 B for
`19 ≤ p ≤ 38`, variable-length for `p > 38` or unconstrained);
`TIMESTAMP` (8 B); and `SYMBOL`/`VARCHAR`/`TEXT`
(4 B dictionary-encoded symbols surfaced as text). Values may contain
any character except NUL — including `\n` and `\r`, so quoted embedded
newlines in CSV load fine; a NUL byte is rejected (SQLSTATE `22023`),
as in PostgreSQL. Writing a type's
minimum value into a column is an overflow error (`22003`), not a
silent NULL. Every legal PostgreSQL typmod is accepted:
`1 ≤ p ≤ 1000` and `-1000 ≤ s ≤ 1000`; out-of-range typmods are
`InvalidColumnType`. A bare `CAST(... AS NUMERIC)` in a query is
exact and unconstrained. `SMALLSERIAL`/`SERIAL`/`BIGSERIAL` are
pseudo-types expanding to the matching integer column plus a
server-side sequence (next value on omitted columns, explicit values
do not advance it, implicitly `NOT NULL`); they are refused in Raft
mode and cannot be added with `ALTER TABLE`.

**`COMPRESS TABLE`** encodes a partition's columns into an immutable
compressed generation (see [`docs/USER-GUIDE.md`](docs/USER-GUIDE.md)). It requires a
*closed* partition (`SEAL TABLE` is not enough), and the statement closes
older-than-newest open partitions itself as part of the command (a logged
`ClosePartition` on a leader, ahead of the `CompressPartition` record),
while the newest open day is refused/skipped — it may still receive rows.
Unqualified `COMPRESS TABLE t` compresses every eligible older day and
reports the newly-compressed count. Late rows for a closed/compressed
date are refused (`55000`, “late rows for a closed/compressed date are
refused”; send them to a newer date/a separate table, or restore a
pre-close backup and re-apply there). Compressed reads are transparent
and survive a restart; repeated `COMPRESS TABLE` is a no-op.

The first `TIMESTAMP` column is the designated time column:
rows are routed to daily partitions by its date, and a `NULL` there is
rejected. A table without a `TIMESTAMP` column uses the 1970-01-01
partition. Timestamps are nanoseconds since the Unix epoch (UTC) in
the engine; over the wire they are truncated to microseconds.

## Transactions, COPY, timeouts and cancels

- **No real transactions.** Statements autocommit. `BEGIN`/`COMMIT`/
  `ROLLBACK` are accepted and the transaction-status byte is tracked,
  but `ROLLBACK` does not undo writes that were already applied; it
  sends a `WARNING` notice when the transaction wrote. A failed
  transaction rejects further statements with `25P02` until
  `ROLLBACK`.
- **COPY is all-or-nothing, as in PostgreSQL.** `COPY ... FROM STDIN`
  (text, CSV and binary) streams in chunks of `--copy-chunk-rows` rows
  (default 100000) that stay invisible until the whole load commits.
  If a row fails, no row of that `COPY` is kept; the error is reported
  at `CopyDone`. See [`docs/LOADING-CSV.md`](docs/LOADING-CSV.md)
  for supported options and limits (including `ENCODING` accepting
  only UTF8/SQLASCII and `HEADER MATCH` for `COPY FROM` only).
- **Results stream in bounded memory.** Simple single-table `SELECT`s
  over disk tables and `COPY ... TO STDOUT` push encoded rows through
  a bounded channel to the client, with backpressure from a slow
  reader. Queries that must materialise (sorts, aggregates, derived
  tables) and in-memory tables keep the normal buffered path; the
  wire bytes are identical either way.
- **Big queries are bounded.** Materialising shapes — a whole-table
   `ORDER BY`, a `GROUP BY` with many keys, a window function, a
   materialised join — charge retained bytes to a per-statement budget
   (default min(1/8 of physical memory, 4 GiB), `--query-memory-limit-bytes`, env
   `ESUYO_QUERY_MEMORY_LIMIT_BYTES`) and to a process-wide budget
   (default min(1/4 of physical memory, 4 GiB), `--total-memory-limit-bytes`, env
   `ESUYO_TOTAL_MEMORY_LIMIT_BYTES`). Exceeding either aborts only that
   statement with SQLSTATE `53200` and a message naming the limit; the
   connection stays usable, other queries and `INSERT`s keep running.
   A wire session can override its per-query budget with
   `SET esuyo_query_memory_limit = '256mb'` (suffixes
   `kb`/`mb`/`gb` accepted; `0` disables it for superuser sessions —
   non-superuser sessions may only lower an operator-set limit, else
   SQLSTATE `42501`). `SET esuyo_result_memory_limit` remains a
   separate *post*-build guard. The budgets apply only to shapes that
   materialise; fast INSERTs and streamed SELECT/COPY TO never charge,
   so their latency is unchanged. See
   [`docs/MEMORY.md`](docs/MEMORY.md) for the measured baseline, the
   enforcement points and the trade-offs.
- **Statement timeout and cancel are cooperative.** `--statement-timeout-ms`
  (default `0` = off; also settable per session with
  `SET statement_timeout`) and PostgreSQL `CancelRequest` cancel the
  running statement at chunk granularity and return SQLSTATE `57014`;
  the connection stays usable. A write already past its log/propose
  point finishes applying in full. If the engine thread has not
  stopped 30 s after cancellation, the error is sent and the thread
  is detached. Details in [`docs/PROTOCOL.md`](docs/PROTOCOL.md).

## Security model

- **No TLS.** `SSLRequest`/`GSSENCRequest` are answered `N`; the
  PostgreSQL listener is plaintext. Put it behind a trusted network
  or tunnel if the traffic needs protection in transit.
- **Bootstrap user plus roles.** `--user` (default `esuyo`) is the
  bootstrap superuser; additional login and group roles with table
  and column privileges can be created in SQL (see
  [`docs/USER-GUIDE.md`](docs/USER-GUIDE.md) §Users, roles and
  privileges). The password
  comes from `--password-file` or `$ESUYO_PASSWORD` and is required
  unless `--auth trust`. Auth modes: `scram` (default), `md5`,
  `cleartext`, `trust`. `trust` is refused on non-loopback listen
  addresses.
- **Replication authentication.** With `--cluster-secret-file`, the
  replication protocol (version 3) authenticates both sides with
  mutual HMAC-SHA256 proofs and then MACs and sequences every frame.
  Protocol v3 is a **stop-all upgrade from v2** (which was itself a
  stop-all upgrade from v1): there is no rolling compatibility or
  downgrade, so upgrade every node, gateway and admin client together.
  Data directories written by older builds still open unchanged; only
  mixed-version *live* replication is refused. Without a secret, replication binds and
  accepts loopback peers only (and refuses a non-loopback listener);
  that mode detects corruption but is not authentication, and a node
  with a secret never accepts a no-secret peer. The secret file has
  one trailing newline stripped; an empty file is rejected.
- **Metrics endpoint.** `--metrics-listen` is off by default, binds
  loopback only unless `--metrics-allow-non-loopback` is given, and
  has no authentication. Treat a non-loopback metrics port as
  trusted-internal only. See [`docs/OPERATIONS.md`](docs/OPERATIONS.md).

## Replication, Raft and gateway

All three share the write-ahead log in `<data-dir>/wal/` (segment
rotation `--wal-segment-bytes`, default 67108864; `--wal-sync
always|batch|none`, default `batch`; ack modes `--ack-mode
local|replicas=N`, default `local`, and `--ack-timeout-ms`, default
5000). See [`docs/REPLICATION.md`](docs/REPLICATION.md) for WAL and
transport formats, snapshot behaviour and manual failover.

- **Manual replication:** one leader, read-only replicas (writes fail
  with SQLSTATE `25006`), manual `promote`/`demote` failover.
- **Raft:** opt in with `--raft-id <n>` and one
  `--raft-peer <id>=<pg>@<raft>` per node (omit peers for a 1-node
  cluster; defaults `--raft-election-timeout-ms 500-1000`,
  `--raft-heartbeat-ms 150`, `--raft-read-mode readindex`). Writes are
  acked only after majority commit and apply; unconfirmable writes
  fail with `40001`. Raft and manual modes are never mixable on one
  data directory. See [`docs/RAFT.md`](docs/RAFT.md).
- **Gateway:** `esuyo-gateway` is a message-level PostgreSQL proxy in
  front of a cluster. It terminates client auth, discovers the leader
  by polling replication status, routes writes to the leader and
  reads to lag-eligible replicas under a per-session consistency mode
  (`eventual|read_your_writes|leader|seq:<n>`, default
  `read_your_writes`). See [`docs/GATEWAY.md`](docs/GATEWAY.md).

Example (manual leader/replica on one host):

```sh
printf '%s\n' 'replace-with-a-long-random-secret' > secret.txt

# leader (terminal 1)
ESUYO_PASSWORD='change-me' ./target/release/esuyo-server \
  --data-dir ./db-leader --listen 127.0.0.1:5432 --role leader \
  --repl-listen 127.0.0.1:5433 --cluster-secret-file secret.txt --node-id leader1

# replica (terminal 2)
ESUYO_PASSWORD='change-me' ./target/release/esuyo-server \
  --data-dir ./db-replica --listen 127.0.0.1:5442 --role replica \
  --repl-listen 127.0.0.1:5443 \
  --follow 127.0.0.1:5433 --cluster-secret-file secret.txt --node-id replica1
```

Admin commands run over the replication listener:

```sh
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt status
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt compact
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt promote
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt demote 127.0.0.1:5433
```

In manual mode `snapshot` is not handled; in Raft mode `promote`/
`demote` are refused and `snapshot`, `add-node <id>=<addr>` and
`remove-node <id>` are available (`compact` maps to `snapshot`).
Offline admin subcommands that do not use the replication listener:
`admin cluster <data-dir> --table <name> [--column <sym-col>]`,
`admin backup`, `admin restore` and `admin verify` (below).

## Backup, restore, metrics and the data-directory lock

- **Data-directory lock.** Opening a data directory takes an
  exclusive writer lock on `<data-dir>/.lock`. A second process
  opening the same directory gets a read-only database in the library
  (writes fail, recovery is skipped); `esuyo-server` instead refuses
  to start on a locked directory. When the exclusive lock is held,
  opening runs torn-append recovery over the partitions in all modes
  (standalone included) before any WAL replay.
- **Backup/restore are offline.** Stop the server, then:

  ```sh
  ./target/release/esuyo-server admin backup <data-dir> <dest>
  ./target/release/esuyo-server admin verify <dest>
  ./target/release/esuyo-server admin restore <dest> <data-dir>
  ```

  `backup`/`restore` hold the data-directory lock for the whole run
  and refuse a locked directory; destinations/targets must not exist
  or be empty. There is no online file-copy backup. See
  [`docs/OPERATIONS.md`](docs/OPERATIONS.md).
- **Health/metrics.** With `--metrics-listen <addr>`,
  `esuyo-server` and `esuyo-gateway` serve `GET /health`, `GET /ready`
  and `GET /metrics` (Prometheus text). See
  [`docs/OPERATIONS.md`](docs/OPERATIONS.md) for the endpoint
  semantics and metric inventory.

## On-disk layout

```text
<root>/sym                          shared symbol dictionary (length-prefixed entries)
<root>/<YYYY.MM.DD>/<table>/.schema schema: one `name:type` per line
<root>/<YYYY.MM.DD>/<table>/<col>   flat fixed-width little-endian column file
<root>/.lock                        data-directory writer lock (operation, not data)
<root>/wal/<first_seq:020>.seg      write-ahead log segments
<root>/.repl_state                   persisted replication role/term/seqs
```

Clustered (`CLUSTER BY`) tables additionally keep a persisted
`<root>/<table>.cluster` file and, in sealed partitions, a `CURRENT`
generation pointer with `gen-NNNNNN/` directories holding the column
files and `<col>.parted` slice indexes; see
[`docs/CLUSTERING.md`](docs/CLUSTERING.md).

| Type                        | Width | Null sentinel                        |
|-----------------------------|-------|--------------------------------------|
| `bool`                      | 1 B   | — (always 0/1; no NULL)              |
| `smallint`                  | 2 B   | `i16::MIN`                           |
| `integer`                   | 4 B   | `i32::MIN`                           |
| `long`                      | 8 B   | `i64::MIN` (`0N`)                    |
| `real`                      | 4 B   | NaN                                  |
| `float`                     | 8 B   | `f64::NAN` (`0n`)                    |
| `numeric(p,s)`, `p ≤ 18`    | 8 B   | `i64::MIN` coefficient               |
| `numeric(p,s)`, `19 ≤ p ≤ 38` | 16 B | `i128::MIN` coefficient            |
| `numeric`, `p > 38` / unconstrained | variable | zero-length blob (NULL)       |
| `symbol`                    | 4 B   | `u32::MAX` (dictionary index)        |
| `timestamp`                 | 8 B   | `i64::MIN` (nanoseconds since epoch) |

## Library use

```rust
use esuyo_tsdb::{Engine, QueryResult};

let engine = Engine::in_memory();
engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)").unwrap();
engine.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5, 100)").unwrap();
match engine.execute("SELECT sym, AVG(px) FROM trades GROUP BY sym").unwrap() {
    QueryResult::Rows(rs) => println!("{:?}", rs.to_text_rows()),
    QueryResult::Command { tag, .. } => println!("{tag}"),
}
```

`Engine::open(root)` opens an on-disk database;
`Engine::in_memory()` creates an in-memory one. The low-level storage
API (`Database`, `Batch`, partitions) is documented in the crate
docs; see `src/lib.rs`. The server can also run in-process via
`esuyo_tsdb::pg::start(engine, config)`.

## Development

```sh
cargo build
cargo test --all-features --no-fail-fast
cargo clippy --all-features --all-targets -- -D warnings
cargo fmt --check

cargo run --release --example bench -- --quick   # 1M rows
cargo run --release --example bench              # 50M rows
cargo run --release --example ingest_bench       # ingest shapes over the wire protocol
```

CI (`azure-pipelines.yml`, Azure DevOps) runs on Linux (Ubuntu)
agents only: fmt, clippy (`--all-features --all-targets
-D warnings`), full tests (`--all-features --no-fail-fast`) plus an
engine-only compile check, `cargo audit`, a psycopg real-client
check, and a benchmark regression gate.
Container/systemd packaging files (not installed by the build) live
in `packaging/`; see the headers there for build/install notes.

Dependencies: core `file-id`, `memmap2`, `rayon`, `sqlparser`,
`thiserror`, `regex` (for the PostgreSQL `~` operators); the default
`server` feature adds `pgwire`, `tokio`, `async-trait`, `futures`,
`bytes`, `sha2`, `hmac`, `md-5`, `pbkdf2`, `digest`, `getrandom`,
`openraft`, `serde` and `serde_json` (`libc` on Unix). `--no-default-features`
builds the engine alone; `tempfile` is a dev-dependency. There is a
single writer per database root.

## Documentation

- [`docs/USER-GUIDE.md`](docs/USER-GUIDE.md) — start here if you have
  never seen this project: install on Linux from source, run the server,
  connect with psql/Python, load data, the time-series query features
  (each with an example), replication/Raft/gateway setup, backup, and
  limits/differences from PostgreSQL
- [`docs/PROTOCOL.md`](docs/PROTOCOL.md) — PostgreSQL wire protocol,
  configuration flags, type mapping, catalog stubs, deviations
- [`docs/REPLICATION.md`](docs/REPLICATION.md) — WAL, manual
  replication transport (protocol v5), snapshots, admin commands
- [`docs/RAFT.md`](docs/RAFT.md) — Raft mode, membership changes,
  failure behaviour, known limitations
- [`docs/GATEWAY.md`](docs/GATEWAY.md) — `esuyo-gateway` routing and
  consistency modes
- [`docs/CLUSTERING.md`](docs/CLUSTERING.md) — symbol-clustered
  ("parted") sealed partitions
- [`docs/LOADING-CSV.md`](docs/LOADING-CSV.md) — loading your own CSV:
  COPY traps, timestamp precision, and type-inference limits
- [`docs/OPERATIONS.md`](docs/OPERATIONS.md) — `/health`/`/ready`/
  `/metrics` endpoints and offline backup/restore

## License

Apache License 2.0. See [LICENSE](LICENSE).
