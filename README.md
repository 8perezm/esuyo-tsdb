# esuyo-tsdb

Phase 1 **storage engine** of a Rust time-series database (see
`Rust time-series database project plan.md` in this directory): memory-mapped
column files, daily partitions, a shared symbol dictionary, and append-only
ingest. Phase 2a adds an in-process **SQL engine** (`Engine`, see below),
Phase 2b extends it with joins, subqueries/CTEs/`UNION`, and more
functions/operators, and Phase 3 adds time-series extensions (`SAMPLE BY`,
`LATEST ON`, `ASOF JOIN`/`LT JOIN`, window functions) plus storage
attributes (a persisted `sorted` flag and per-symbol grouped indexes) used
for fast-path scans.
Phase 4 adds a PostgreSQL wire protocol server (see **Server** below),
Phase 5a adds a write-ahead log, single-leader replication, snapshots,
and manual failover (see **Replication** below), and Phase 5b hardens
the WAL/ack path (one record per statement, true group commit) and adds
a PostgreSQL read gateway (see **Gateway** below). Phase 7a adds
symbol-clustered ("parted") sealed partitions plus read-path fixes
(mmap-backed grouped indexes, dense group-by, gallop ASOF, seek-based
`LATEST ON`/top-k) — see **Clustered partitions** below and
`docs/CLUSTERING.md`.

## On-disk layout

```text
<root>/sym                          shared symbol dictionary, one symbol per line
<root>/<YYYY.MM.DD>/<table>/.schema schema: one `name:type` per line
<root>/<YYYY.MM.DD>/<table>/<col>   flat fixed-width little-endian column file
<root>/<YYYY.MM.DD>/<table>/.closed present iff the partition is sealed
<root>/<YYYY.MM.DD>/<table>/.attrs  storage attributes (see below)
<root>/<YYYY.MM.DD>/<table>/<col>.gidx grouped index for a symbol column (closed partitions)
<root>/<table>.cluster       persisted CLUSTER BY column (Phase 7a; optional)
<root>/<YYYY.MM.DD>/<table>/CURRENT        live storage generation for sealed/clustered partitions (Phase 7a)
<root>/<YYYY.MM.DD>/<table>/gen-NNNNNN/    generation dir: column files, .gidx, <col>.parted (Phase 7a)
<root>/<YYYY.MM.DD>/<table>/gen-NNNNNN/<col>.parted  symbol-slice index of a clustered partition (Phase 7a)
<root>/wal/<first_seq:020>.seg       write-ahead log segments (Phase 5a)
<root>/.repl_state                   persisted replication role/term/seqs (Phase 5a)
```

Example: `db/2026.12.11/trades/px` holds the `px` column of `trades` for
2026-12-11 as a headerless sequence of 8-byte doubles, so the row count is
`file_len / width` and queries read the file in place through `memmap2` —
data larger than RAM works, with the OS paging in only what a scan touches.

Column types and q-style null sentinels:

| Type        | Width | Null sentinel                          |
|-------------|-------|----------------------------------------|
| `bool`      | 1 B   | — (always 0/1)                         |
| `long`      | 8 B   | `i64::MIN` (`0N`)                      |
| `float`     | 8 B   | `f64::NAN` (`0n`)                      |
| `symbol`    | 4 B   | `u32::MAX` (dictionary index)          |
| `timestamp` | 8 B   | `i64::MIN` (nanoseconds since epoch)   |

Symbols are stored as `u32` indexes into `<root>/sym` (index = line number,
append-only, deduplicated), keeping symbol columns fixed-width. Opening a
partition maps nothing: each column file is mmap'd lazily on first access and
cached, so a query touching columns A and B only opens those two files
(column pruning; see `Partition::opened_columns`). A `sorted` check and
`binary_search_range` helper are provided for sorted timestamp columns.

Writes are append-only into the current day's partition via buffered file
appends; `flush()` fsyncs. Closing a partition (`Table::close_partition` or
`Partition::close`) writes a `.closed` marker making it immutable — later
appends fail, including after reopen. Batches are column-wise typed vectors
validated against the schema (column count, types, equal lengths, known
symbol indexes) before anything is written.

## Usage

```rust
use esuyo_tsdb::{Batch, ColumnData, ColumnDef, ColumnType, Database, Date};

fn main() -> Result<(), esuyo_tsdb::Error> {
    let mut db = Database::open("db")?;
    let mut trades = db.create_table("trades", vec![
        ColumnDef::new("ts", ColumnType::Timestamp)?,
        ColumnDef::new("sym", ColumnType::Symbol)?,
        ColumnDef::new("px", ColumnType::Float)?,
        ColumnDef::new("qty", ColumnType::Long)?,
    ])?;

    let today = Date::new(2026, 12, 11)?;
    trades.append(today, Batch::new(vec![
        ColumnData::Timestamp(vec![1_700_000_000_000_000_000, 1_700_000_001_000_000_000]),
        ColumnData::SymbolStr(vec![Some("AAPL".into()), Some("MSFT".into())]), // interned on append
        ColumnData::Float(vec![191.5, 402.25]),
        ColumnData::Long(vec![100, 250]),
    ]))?;
    trades.flush()?; // fsync

    // Reads are lazy mmap slices; only `px` and `ts` get opened here.
    let partition = trades.partition(today)?;
    let px_sum: f64 = partition.float_column("px")?.iter().sum();
    let rows = partition.binary_search_range("ts", 0, i64::MAX)?;
    println!("{px_sum} over rows {rows:?}");

    trades.close_partition(today)?; // seal: no more appends to 2026.12.11
    Ok(())
}
```

A table is discoverable after reopen (`Database::table("trades")`) once a
partition exists, because its schema is recovered from the on-disk `.schema`
file. Raw symbol indexes can also be appended directly:
`db.intern_symbol("AAPL")` returns the `u32` index used in
`ColumnData::Symbol`.

## SQL engine (Phases 2a–3)

`Engine` (in `src/sql/`) parses SQL with `sqlparser`, plans it into a small
logical plan, and executes it over column slices from either in-memory
tables or the on-disk partitions above. An engine is single-backend:
`Engine::in_memory()` or `Engine::open(root)` (which discovers existing
on-disk tables). `Engine` is `Send + Sync`; every query works on its own
symbol-dictionary snapshot and `now()` value.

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

`execute` accepts exactly one statement and returns `QueryResult::Rows`
(column-wise `ResultSet`, with Postgres-style text rendering via
`to_text_rows`: `t`/`f` booleans, `YYYY-MM-DD HH:MM:SS.ffffff` timestamps,
NULL as `None`) or `QueryResult::Command { tag, rows_affected }` for
DDL/DML. `execute_with_stats` also returns `ExecStats` (partitions
total/scanned after pruning, rows scanned, columns opened).

Supported SQL:

- `CREATE TABLE` (with `IF NOT EXISTS` / `OR REPLACE`), `DROP TABLE`
  (with `IF EXISTS`)
- `INSERT ... VALUES` (single- or multi-row, optional column list) and
  `INSERT ... SELECT`
- `SELECT` with `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY` (incl. ordinal
  and alias references), `LIMIT`/`OFFSET`, `DISTINCT`, and `*`
- Joins: `INNER`/`JOIN`, `LEFT [OUTER] JOIN`, `CROSS JOIN` and comma
  joins, chained joins, `ON` conditions (equi-key hash join plus residual
  filters; NULL keys never match) and `USING`; qualified (`t.col`) and
  unqualified column references (ambiguous names are an error), and
  `SELECT *` over joins (duplicate names are output qualified as
  `qualifier.name`). Single-side `WHERE` conjuncts are pushed below
  joins where that is safe (e.g. not right-side predicates of a
  `LEFT JOIN`), and base-table scans keep column/partition pruning.
- Subqueries: scalar subqueries (error if more than one row),
  `IN`/`NOT IN (SELECT ...)`, uncorrelated `EXISTS`/`NOT EXISTS`,
  derived tables in `FROM`, and non-recursive `WITH` CTEs (later CTEs
  may reference earlier ones; a CTE name shadows a real table).
  Correlated subqueries are reported as `Error::Unsupported`.
- Set operations: `UNION` and `UNION ALL` with a whole-result
  `ORDER BY`/`LIMIT`; select lists must have matching column counts
  (and compatible types, checked at runtime).
- Expressions: arithmetic (`+ - * / %`, `||` concat, `^` exponentiation),
  comparisons, `AND`/`OR`/`NOT` (three-valued NULL logic), `IS [NOT]
  NULL`, `IS DISTINCT FROM` / `IS NOT DISTINCT FROM`, `IN`/`NOT IN`,
  `[NOT] BETWEEN`, `LIKE`/`ILIKE`/`NOT ILIKE`, `CASE`, `CAST`
- Scalar functions: `abs, round, floor, ceil, sqrt, ln, exp, power,
  coalesce, nullif, lower, upper, length, concat, now, date_trunc,
  extract`, plus `greatest`, `least` (NULLs ignored unless all NULL),
  `sign`, `trunc`, `log10`, `substring`/`substr`, `replace`, `trim`
  (incl. `TRIM(BOTH/LEADING/TRAILING ... FROM ...)`), `strpos`/
  `position`, `left`, `right`
- Aggregates: `count, sum, min, max, avg, first, last`, plus
  `count(DISTINCT x)` (DISTINCT is only supported for `count`),
  `stddev_samp`/`stddev`, `stddev_pop`, `var_samp`/`variance`,
  `var_pop` (numerically stable Welford/Chan merging, shifted by the
  first sample so large-offset data keeps precision), and `median`
- Time-series clause extensions (Phase 3), recognised by a lexer-aware
  pre-parser (`src/sql/ts_syntax.rs`) that respects string literals,
  quoted identifiers and comments, then rewritten into forms the core
  planner understands:
  - `SAMPLE BY <n><unit>` with units `us|ms|s|m|h|d` (and `w`):
    buckets rows by the designated timestamp (calendar-aligned to the
    epoch by default, or `ALIGN TO FIRST OBSERVATION` per group). The
    bucket-start timestamp replaces the timestamp column in the select
    list; other non-aggregate select columns become extra group keys;
    output is ordered by bucket then keys unless `ORDER BY` is given.
    `FILL(NONE|NULL|PREV|LINEAR|<constant>)` generates missing buckets
    between the first and last observed bucket of each key group:
    `NULL` sets non-count aggregates to NULL and counts to 0, a constant
    sets non-count aggregates to the constant (counts stay 0), `PREV`
    carries the previous aggregate values, and `LINEAR` interpolates
    numeric aggregates by bucket steps (non-numeric values use `PREV`).
    `HAVING` applies to observed buckets before filling. `SAMPLE BY`
    requires a designated timestamp and does not combine with an
    explicit `GROUP BY`.
  - `LATEST ON <ts> PARTITION BY <col>[, ...]`: the latest row per key
    after `WHERE` (ties: last in storage order wins). `<ts>` must be
    the designated timestamp column. Without `ORDER BY` the output
    order is unspecified. Sorted partitions use a fast path that scans
    newest-to-oldest partitions backward and stops once every key
    (known from the grouped indexes for a single symbol key) is found.
  - `ASOF JOIN` / `LT JOIN`: `FROM trades t ASOF JOIN quotes q
    ON (t.sym = q.sym) [TOLERANCE <n><unit>]` (also time-only and
    multi-key forms; `LT JOIN` is the strict `q.ts < t.ts` variant).
    Each left row matches the right row with the greatest ts `<=`
    (or `<`) its ts among rows with equal keys — ties go to the last
    row in storage order — or NULL right columns when there is no
    match or the match is older than the tolerance. NULL keys/times
    never match. Unsorted inputs are sorted stably by (key, ts) first.
    A direct on-disk path binary-searches the right side's grouped
    index (or whole sorted partition) without materialising it
    (`ExecStats::asof_right_rows_examined` counts probed right rows);
    otherwise the right side is grouped by key and probed in parallel.
    Aggregate-over-ASOF uses the materialised path.
  - Window functions `f(...) OVER ([PARTITION BY ...] [ORDER BY ...]
    [ROWS frame])`: `row_number()`, `rank()`, `dense_rank()`,
    `lag(x[,n[,default]])`, `lead(...)`, `first_value`, `last_value`,
    and `sum/avg/min/max/count` with `ROWS BETWEEN` frames (offset or
    `UNBOUNDED` bounds) computed in O(n) per partition (prefix sums /
    monotone deque). With `ORDER BY` and no frame the default is
    `RANGE UNBOUNDED PRECEDING .. CURRENT ROW` (peers included); other
    `RANGE` frames and `GROUPS` frames are `Error::Unsupported`.
    NULLs follow aggregate semantics (ignored; all-NULL frame → NULL).
    Windows are allowed in the select list and `ORDER BY`, and are
    errors in `WHERE`/`GROUP BY`/`HAVING`, over aggregates, and combined
    with `SAMPLE BY`/`LATEST ON`.

Anything else (`RIGHT`/`FULL` joins, correlated or
recursive subqueries/CTEs, `UPDATE`/`DELETE`, ...) is reported as
`Error::Unsupported` — the engine never panics on bad SQL.

Type mapping: `BOOLEAN`, `LONG`/`BIGINT`/`INT`/`INTEGER`,
`DOUBLE`/`FLOAT`/`REAL`, `TIMESTAMP`, and `SYMBOL`/`VARCHAR`/`TEXT`
(all stored as dictionary-encoded symbols, surfaced as text). Null
semantics follow the storage sentinels: `LONG`/`TIMESTAMP` NULL is
`i64::MIN`, `DOUBLE` NULL is NaN, symbol NULL is `u32::MAX`; `BOOLEAN`
columns have no NULL representation, so inserting NULL there is a type
error. Aggregates ignore NULLs; `sum`/`avg` over zero non-NULL values is
NULL; integer sums accumulate in `i128` and error on `i64` overflow;
integer division/modulo by zero errors (float division is IEEE).
Timestamps are nanoseconds since the epoch (UTC); the first `TIMESTAMP`
column of a table is its designated time column — inserts are routed to
daily partitions by its date (NULL designated timestamps are rejected;
tables without a `TIMESTAMP` column use the 1970-01-01 epoch partition),
and range predicates on it prune partitions before scanning. A predicate
`sym = '...'` on a symbol that is not in the dictionary short-circuits
the scan entirely (`partitions_scanned == 0`).

Execution is column-pruned (only referenced column files are opened,
visible via `ExecStats::columns_opened`) and parallel: partitions are
split into 256Ki-row chunk tasks run on a rayon pool, with partial
aggregates merged deterministically in storage order (so `first`/`last`
are well-defined). A binary `INNER`/`LEFT` join with at least one
equi-key conjunct on plain columns runs through a bounded-memory
streaming pipeline: the probe side (the preserved left side for
`LEFT JOIN`, otherwise the larger side) is scanned chunk-by-chunk, the
build side is materialised once into a typed open-addressing hash
table (raw `u32` symbol ids compared directly when both sides share
the query dictionary snapshot, with a dense direct-index lookup for
small dictionaries), and only columns referenced by the query are
gathered per chunk into typed vectors feeding the same chunk
aggregate/row kernels — so aggregate-over-join memory is bounded by
chunk size plus the build side, never by the full join output
(`ExecStats::materialised_join_rows` stays 0 on this path; see
`BENCHMARKS.md`). Shapes the streaming pipeline does not cover (cross
joins, non-equi-only `ON`, non-column key expressions, and
derived/CTE/join probe sides) fall back to the materialised-relation
executor (typed relation columns, smaller side as build side — left
side preserved for `LEFT JOIN` — probed in parallel), which also backs
derived tables, CTEs and `UNION`; the legacy single-table scan path
is unchanged. See `BENCHMARKS.md` for measured numbers.

Phase 3 storage attributes never change results, only speed, and can be
disabled with `EngineOptions { use_attributes: false }` (via
`Engine::in_memory_with_options` / `Engine::open_with_options`):

- **Sorted attribute** (`.attrs`): each partition directory holds an
  `.attrs` text file next to `.schema` with lines `sorted <column> <0|1>`
  recording whether the designated timestamp column is non-decreasing.
  It is maintained in O(batch) on append (written atomically via
  temp+rename), restored on reopen, and computed lazily (then persisted
  on close) for partitions written before attributes existed. When a
  query's `WHERE` bounds the designated timestamp, a sorted partition
  is narrowed with `binary_search_range` before scanning
  (`ExecStats::rows_skipped_by_ts_search` counts the skipped rows;
  `rows_scanned` counts only rows actually scanned).
- **Grouped index** (`<col>.gidx`): per symbol column, an index
  `symbol -> sorted row positions` (positions within the `offsets`
  groups in storage order; NULL symbols have their own trailing group).
  Closed partitions persist it next to the column files: a 64-byte
  header (`ESUYOGI1` magic, version, row count, symbol span), then
  `num_symbols + 2` little-endian `u64` offsets, then `row_count`
  little-endian `u32` positions. It is validated on load (magic,
  version, exact length, row-count match, monotone offsets) and rebuilt
  when corrupt; open partitions build it lazily in memory (in-memory
  tables cache it per partition). A selective `sym = 'X'` or
  `sym IN (...)` predicate (≤10% of a partition's rows, combined with
  any timestamp narrowing by intersecting the position list) scans only
  the indexed positions (`ExecStats::rows_skipped_by_group_index`),
  with the remaining predicates still applied. The Phase 1 API exposes
  `Partition::sorted_attr(column)` and `Partition::group_index(column)`
  (with `positions(symbol)` / `null_positions()` / `count(symbol)`).

The query-time symbol dictionary snapshot is O(1) regardless of
dictionary size: symbols live in a chunked append-only shared arena
(`SharedSymbols` in `src/symbol.rs`) and a snapshot is the arena plus a
length watermark, so interning new symbols never disturbs in-flight
queries. See `examples/dict_probe.rs` (1k vs 1M dictionary tiny-query
timing). Module layout: `src/sql/mod.rs` (`Engine`),
`plan.rs` (sqlparser → logical plan), `expr.rs` (typed expressions and
vector evaluation), `exec.rs` (executor, pruning, parallel aggregates),
`catalog.rs` (in-memory/on-disk table backends), `value.rs` (result
types). Sqllogictest-style suites live in `tests/sql/*.test` and run
against both backends via `tests/sql_suite.rs`.

## Clustered partitions (Phase 7a)

`CREATE TABLE t (...) CLUSTER BY (sym)` marks a table whose sealed
daily partitions are rewritten sorted by `(sym, ts)` with a
`.parted` slice index, so per-symbol queries seek into one slice
instead of gathering scattered rows. The open partition stays
ts-ordered/append-only; older partitions auto-seal when a newer date
starts, and `SEAL TABLE t [FOR DATE 'YYYY-MM-DD']` seals on demand.
Late appends after a seal land in a tail segment that readers union
with the slices. Sealing is crash-safe (atomic `CURRENT` flip),
deterministic (byte-identical across replicas), replicated (record
kind 9), and available offline via
`./target/release/esuyo-server admin cluster <data-dir> --table trades`
(after `cargo build --release --bin esuyo-server`). Full design:
`docs/CLUSTERING.md`. Before/after numbers (this engine only):
`BENCHMARKS.md`, Phase 7a section (`examples/bench_gaps.rs`).

## Server (Phase 4: PostgreSQL wire protocol)

`esuyo-server` serves the engine over the PostgreSQL frontend/backend
protocol, so psql, JDBC (pgjdbc), psycopg 3 and Grafana's PostgreSQL
data source can query and write to it. Both simple and extended query
protocols are supported (typed parameters, portal suspension,
Describe-before-Bind), with SCRAM-SHA-256/MD5/cleartext/trust auth,
virtual `pg_catalog`/`information_schema` stubs for client
introspection, and the Phase 3 time-series SQL (`SAMPLE BY`,
`LATEST ON`, `ASOF JOIN`) over the wire.

```sh
cargo build --release --bin esuyo-server
ESUYO_PASSWORD=my-secret ./target/release/esuyo-server \
    --data-dir ./db --listen 127.0.0.1:5432
# flags: --user, --auth scram|md5|cleartext|trust,
# --max-connections, --idle-timeout-secs, --statement-timeout-ms,
# --max-message-bytes, --log-queries, --copy-chunk-rows
# (see docs/PROTOCOL.md)
```

(On Windows the binary is `target\release\esuyo-server.exe`, and the
env assignment becomes `$env:ESUYO_PASSWORD = 'my-secret'` in
PowerShell.)

The same server can be started in-process via
`esuyo_tsdb::pg::start(engine, config)` (port 0 supported). Phase 7b
adds `COPY` (text/CSV/binary, `--copy-chunk-rows` chunking),
fast multi-row/prepared INSERT, and pipelined executemany
coalescing — see [`docs/INGEST.md`](docs/INGEST.md). Notable
deviations from a real PostgreSQL: no TLS, COPY commits are
chunk-prefix rather than atomic, transactions are
fake (autocommit underneath — `ROLLBACK` does not undo writes), and
wire timestamps are microsecond-precision UTC. Full details, type
mapping table and verified-client notes are in
[`docs/PROTOCOL.md`](docs/PROTOCOL.md); client smoke scripts live in
`scripts/` (`check_psycopg.py`, `JdbcCheck.java`, `check_psql.sh`).

## Replication (Phase 5a: WAL, snapshots, manual failover)

With replication configured, writes are logged first: the engine appends
one record **per statement** (`CreateTable`/`DropTable`/`Append`/
`ClosePartition`/`Noop`/`TermStart`, or a `Batch` of them under a single
CRC, so a torn tail truncates the whole statement — Phase 5b) to the
segmented, CRC32C-framed WAL in `<root>/wal/` (frame v2 flag bit;
Phase 5a v1 segments stay readable; contiguous `seq` from 1,
`(term, seq)`, torn-tail truncation on recovery), then applies it
positionally — exact-position appends apply, fully overlapping
redeliveries skip, gaps return `LogGap`. `--wal-sync batch` is true
group commit (immediate fsync, appends return once durable). A leader
streams records to replicas over a Tokio TCP transport (versioned
handshake, HMAC-SHA256 cluster-secret auth, subscribe/entries/
heartbeat/ack). Replicas are read-only for clients (writes fail with
SQLSTATE `25006`); a follower that falls behind the retained WAL (or
whose log diverged) catches up from a verified snapshot whose directory
is swapped in Windows-safely, with the old data kept as
`<root>.diverged-<ts>` when it had diverged. Failover is manual —
`admin promote|demote|status|compact` on the repl listener (automatic
Raft election is opt-in via `--raft-id`; see Raft below).

```sh
cargo build --release --bin esuyo-server
printf '%s\n' 'replace-with-a-long-random-secret' > secret.txt

# leader (terminal 1)
ESUYO_PASSWORD=my-secret ./target/release/esuyo-server \
    --data-dir ./db-leader --listen 127.0.0.1:5432 --role leader \
    --repl-listen 127.0.0.1:5433 --cluster-secret-file secret.txt --node-id leader1
# replica (terminal 2; distinct PG/repl ports so both fit on one host)
ESUYO_PASSWORD=my-secret ./target/release/esuyo-server \
    --data-dir ./db-replica --listen 127.0.0.1:5442 --role replica \
    --repl-listen 127.0.0.1:5443 \
    --follow 127.0.0.1:5433 --cluster-secret-file secret.txt --node-id replica1
# inspect / manage (terminal 3)
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt status
```

Observability: `SHOW esuyo_status` / `SELECT * FROM esuyo_replication`,
`SHOW esuyo_applied_seq`, `SELECT esuyo_wait_for_seq(seq, timeout_ms)`,
and `esuyo_last_write_seq` via PostgreSQL `ParameterStatus`. Ack modes
(`--ack-mode local|replicas=N`) control whether the leader waits for
replica acks before answering the client; WAL durability is controlled
by `--wal-sync always|batch|none`. Full wire/WAL formats, snapshot
install semantics and all CLI flags are in
[`docs/REPLICATION.md`](docs/REPLICATION.md).

## Raft consensus (Phase 6a: automatic election)

Opt-in via `--raft-id <n>` (repeat `--raft-peer <id>=<pg>@<raft>` per
node; omit peers for a 1-node cluster). Consensus is
[`openraft`](https://crates.io/crates/openraft) 0.9.26 over the same
WAL (WAL seq = raft index + 1), sibling meta file for hard
state/vote, and the existing HMAC TCP transport (new frame types
20–25) — no hand-rolled consensus, no operator `promote`. Writes are
acked only after majority-durable commit + apply; followers reject
writes with SQLSTATE `25006` naming the leader, unconfirmable writes
return `40001` (never acked as committed), leader reads are
linearisable via ReadIndex by default (`--raft-read-mode
readindex|lease|none`). Raft and manual modes are never mixable on one
data directory. Append writes are pipelined since Phase 7b
(positional counters reserved + enqueued atomically under a submit
lock; DDL drains the pipeline through a barrier): 4 clients now run
~2.4× faster per statement than 1 client instead of ~1.0×. Verified
by `tests/raft_cluster.rs` (in-process
3/5-node, incl. pipelining kill/step-down/restart safety tests),
`scripts/raft_chaos.py` (real processes + network nemesis,
seeds 1–4) and unchanged manual/gateway suites. Architecture, exact
3-node + gateway commands, failure table and known gaps (DDL still
serialises on the write gate; openraft 0.9.26 has no check-quorum
step-down) are in [`docs/RAFT.md`](docs/RAFT.md).

## Gateway (Phase 5b: PostgreSQL read gateway)

`esuyo-gateway` is a message-level PostgreSQL proxy in front of the
cluster: it terminates client auth (SCRAM/MD5/cleartext/trust),
connects to backends with its own SCRAM-SHA-256 client, discovers the
leader by polling repl admin status (healthy `Leader`, highest term —
fenced/stale nodes never chosen), and routes writes/DDL/admin to the
leader and reads to lag-eligible replicas under a per-session
consistency mode (`eventual|read_your_writes|leader|seq:<n>` via
`SET/SHOW esuyo.consistency`, startup `options`, or `/*+ leader */` /
`/*+ eventual */` hints; default `read_your_writes`, verified via
`esuyo_wait_for_seq` with fallback to the leader). Prepared statements
are replayed across backends, suspended portals and transactions pin
to one backend, cancels are forwarded, COPY is pumped through to
the leader (Phase 7b), and writes fail `57P03` when no
leader is available. Clients (psycopg 3, pgjdbc) pass unchanged.

Against the leader/replica pair above (`backend-pw.txt` holds the
backends' password; the gateway's own client password comes from
`ESUYO_PASSWORD`):

```sh
cargo build --release --features server --bin esuyo-gateway
printf '%s\n' 'my-secret' > backend-pw.txt
ESUYO_PASSWORD=my-secret ./target/release/esuyo-gateway --listen 127.0.0.1:6543 \
    --node 127.0.0.1:5432@127.0.0.1:5433 --node 127.0.0.1:5442@127.0.0.1:5443 \
    --cluster-secret-file secret.txt --auth scram \
    --backend-auth scram --backend-password-file backend-pw.txt
# inspect: SHOW esuyo_gateway  /  SELECT * FROM esuyo_gateway_nodes
```

Routing, consistency semantics, failure behaviour, limits and the
test/chaos harnesses (`tests/gateway.rs`, `scripts/chaos_cluster.py`,
`scripts/real_client_gateway_check.py`, `scripts/gateway_bench.py`)
are documented in [`docs/GATEWAY.md`](docs/GATEWAY.md).

## Development

```sh
cargo build
cargo test            # includes a 1M-row write/reopen/scan test
cargo clippy --all-targets -- -D warnings
cargo fmt --check

# Phase 1 done-check: 100M rows (~2.8 GB), release mode only
cargo test --release --test scale hundred_million_rows -- --ignored --exact

# Benchmarks (see BENCHMARKS.md)
cargo run --release --example bench -- --quick   # 1M rows
cargo run --release --example bench              # 50M rows
cargo run --release --example ingest_bench       # Phase 7b ingest (COPY/INSERT)
```

CI (`.github/workflows/ci.yml`) runs fmt/clippy/test on Linux and
Windows, `cargo audit`, a psycopg real-client check, and a
median-based benchmark regression gate (threshold documented in the
workflow and in `BENCHMARKS.md`). Container/systemd packaging lives
in `packaging/` (`packaging/Dockerfile`, `packaging/esuyo-server.service`
— files only; see the headers there for build/install notes).

Dependencies are deliberately minimal: `memmap2`, `thiserror`, `sqlparser`
and `rayon` (`tempfile` for tests). The server adds `pgwire`, `tokio`,
`async-trait`, `futures`, `bytes`, `sha2` and `hmac` (replication auth)
behind the default `server` feature
(`--no-default-features` builds the engine alone; `regex` supports the
PostgreSQL `~` operators). No new `unsafe` in the SQL engine;
beyond that, only a small, checked mmap cast and the partition cache
lifetime documented in `src/partition.rs`, plus one documented `unsafe`
in the shared symbol arena (`SharedSymbols::get_str_within` in
`src/symbol.rs`): interned strings are append-only and never mutated,
and the chunks outlive every snapshot borrow, so handing out `&str`
views into the arena is sound. Assumes a little-endian target
for zero-copy typed slices (all common x86-64/ARM64 Windows and Linux
targets qualify) and a single writer per database root.

## License

Apache License 2.0. See [LICENSE](LICENSE).
