# Rust time-series database: project plan

Dec 11, 2026 · @Miguel

## Goals and scope

Build an open-source time-series database in Rust that matches kdb+ on core scan speed, queries on-disk data in place, speaks SQL and the PostgreSQL protocol, and replicates across nodes.

- Columnar storage, memory-mapped and partitioned by time, so queries run on disk data without loading it into RAM
- SQL with time-series extensions: `SAMPLE BY`, `ASOF JOIN`, `LATEST ON` and window functions
- Clients such as psql, JDBC, psycopg and Grafana connect through the PostgreSQL wire protocol
- Log-based replication, with every node storing a full copy of the data

Out of scope for v1: cross-table transactions, foreign keys, stored procedures, sharding and a q-language front end.

## Architecture overview

The system is five layers over one storage engine, and the same executor serves in-memory and on-disk tables by working on column slices.

| Layer | Responsibility | Planned choice |
| --- | --- | --- |
| Wire protocol | Accept PostgreSQL clients (simple and extended query) | `pgwire` crate |
| Parser | SQL text to syntax tree | `sqlparser` crate |
| Planner and executor | Partition and column pruning, parallel scans, partial-aggregate merge | Own code, `rayon` for threads |
| Storage | Memory-mapped column files, daily partitions, symbol dictionary | `memmap2` crate |
| Ingest and replication | Ordered append-only log, shipped to replicas | Own code |

## Storage engine

Each column is a flat binary file that is memory-mapped, so the OS pages in only what a query touches and tables can exceed RAM.

- **Layout:** one directory per date, one splayed table per partition, one file per column, for example `db/2026.12.11/trades/px`
- **Types:** bool, long, float, symbol, timestamp; nulls use sentinel values as in q (`0N` for long, `0n` for float)
- **Symbols:** stored as integer indexes into a shared dictionary file, so the column stays fixed-width
- **Column pruning:** a query opens only the files for the columns it references
- **Partition pruning:** `WHERE` clauses on the date or timestamp skip whole partitions before reading data
- **Attributes:** a sorted attribute on the timestamp column enables binary search on disk; a grouped attribute on symbol adds an index so `WHERE sym = 'AAPL'` avoids a full scan
- **Writes:** append-only ingest into the current day's partition, flushed to disk; closed partitions are immutable

## Query layer: SQL executor

SQL is the only query language in v1, because far more people know it than q.

- Parse with the `sqlparser` crate and build a logical plan: scan, filter, project, aggregate, join, sort, limit
- Execute over column slices with vectorised kernels for filters and aggregates
- Run partitions in parallel and merge partial results; `avg` carries a sum and a count per partition, never an average of averages
- Group by with hash-based grouping that avoids copying rows, since per-group row copies are the main slowdown to avoid
- Support `SELECT`, `INSERT`, `CREATE TABLE`, `DROP TABLE`, joins, subqueries and common aggregate and scalar functions

## Time-series extensions

The kdb+ features map onto SQL extensions, similar to QuestDB's.

| SQL feature | What it does | kdb+ equivalent |
| --- | --- | --- |
| `SAMPLE BY 1m` | Bucket rows into time intervals and aggregate | `xbar` with `by` |
| `ASOF JOIN` | Match each row to the latest earlier row on another table, per key | `aj` |
| `LATEST ON ts PARTITION BY sym` | Latest row per symbol | `last by` |
| Window functions (`lag`, moving average) | Compute over neighbouring rows | `prev`, `mavg`, `deltas` |

On sorted data, `ASOF JOIN` uses binary search per symbol group, so it reads only a few pages from disk.

## PostgreSQL wire protocol

Implementing the PostgreSQL protocol lets standard clients connect without custom drivers, which is the main adoption lever.

- Startup handshake and password authentication; TLS as a later addition
- Simple query protocol first (psql), then the extended protocol (parse, bind, execute) that JDBC and psycopg use by default
- Text-format results first, binary format later for speed
- Stub enough of `pg_catalog` and `information_schema` for target tools (psql, Grafana, one JDBC client) to list tables and types on connect
- Type mapping: symbol appears as `varchar`, timestamp as `timestamp`, nulls as SQL `NULL`
- Not full Postgres: no extensions, no cross-table transactions

## Replication and high availability

Time-series writes are append-only, so replication can be a single ordered log applied identically on every node.

- **Leader and log:** one ingest node appends all writes to an ordered log with sequence numbers
- **Replicas:** each subscribes to the log and applies writes in order, storing a full copy of the data
- **Catch-up:** a new or lagging replica restores a snapshot of the partitions, then replays the log from its last sequence number
- **Read scaling:** a gateway spreads queries across replicas; closed daily partitions are immutable and can be copied as-is
- **Consistency:** replicas lag slightly; a query can be routed to the leader or wait for a sequence number
- **Failover:** manual promotion first; automatic leader election with Raft is a later phase
- **Sharding:** deferred; it would require queries to fan out and merge across nodes

## Phases and milestones

Six phases, each ending with a check that must pass before the next starts. Dates are not set yet.

1. **Storage engine:** mmap column files, daily partitions, symbol dictionary, append-only ingest. Done when a 100M-row table is written, reopened and scanned from disk.
2. **SQL executor:** parser integration, logical plan, partition and column pruning, parallel aggregates, joins. Done when a standard SQL test set passes on in-memory and on-disk tables.
3. **Time-series extensions:** `SAMPLE BY`, `ASOF JOIN`, `LATEST ON`, window functions, sorted and grouped attributes. Done when results match a reference implementation on sample tick data.
4. **PostgreSQL protocol:** simple then extended protocol, catalog stubs. Done when psql, one JDBC client and psycopg connect and run queries.
5. **Replication:** write log, snapshot restore, log replay, read gateway, manual failover. Done when a replica killed mid-ingest catches up with identical data.
6. **High availability and hardening:** Raft leader election, crash recovery tests, benchmarks. Done when the leader can be killed with no acknowledged writes lost.

## Performance targets and benchmarking

Proposed target: within 2x of kdb+ on simple scans and aggregates on the same hardware. This is a starting goal to revise after the first measurements.

| Benchmark | What it measures | Compare against |
| --- | --- | --- |
| Single-column sum and average | Scan speed, memory bandwidth | kdb+, QuestDB |
| Filtered scan on symbol and time range | Pruning and attribute use | kdb+, QuestDB |
| Group by symbol, high cardinality | Hash grouping cost | kdb+, ClickHouse |
| As-of join of trades against quotes | Binary-search join | kdb+, QuestDB |
| Ingest rows per second | Append and flush path | QuestDB |
| Query on data larger than RAM | mmap and page-cache behaviour | kdb+ HDB |

Benchmarks run in CI from phase 2 onwards so regressions show up early.

## Risks and open questions

| Risk | Mitigation |
| --- | --- |
| Postgres catalog compatibility takes longer than expected | Target three named clients first; add others by demand |
| Raft is complex and easy to get wrong | Use a proven Rust Raft library; ship manual failover first |
| Group-by performance trails kdb+ | Hash grouping without row copies; benchmark from phase 2 |
| mmap behaves differently across operating systems | v1 is Linux-only: support Linux only; test crash recovery early |
| Scope grows beyond v1 | Hold the out-of-scope list in the first section |

Open questions:

- Which licence: Apache 2.0, AGPL or another? (Resolved: Apache-2.0.)
- Should a q-style front end be added later for existing kdb+ users?
- Is Linux-only acceptable for v1? (Resolved: yes — v1 is Linux-only.)
- What is the project name?

## Additions (13 Dec 2026)

Requested by the owner after the first plan. Each is designed before it is built.

### DELETE

`DELETE FROM t [WHERE ...]` with PostgreSQL behaviour: atomic, reports the number of rows removed, replicated in manual and Raft modes, and crash-safe. Live `INSERT`s keep flowing while it runs.

### Numeric types

Match the types and storage sizes of [PostgreSQL Table 8.2](https://www.postgresql.org/docs/current/datatype-numeric.html).

| Type | Storage | Range | Today |
| --- | --- | --- | --- |
| `smallint` | 2 bytes | -32768 to +32767 | missing |
| `integer` | 4 bytes | -2147483648 to +2147483647 | missing |
| `bigint` | 8 bytes | -9223372036854775808 to +9223372036854775807 | `LONG` |
| `decimal` / `numeric` | variable | up to 131072 digits before the decimal point, 16383 after | missing |
| `real` | 4 bytes | 6 decimal digits precision | missing |
| `double precision` | 8 bytes | 15 decimal digits precision | `DOUBLE` |
| `smallserial` | 2 bytes | 1 to 32767 | missing |
| `serial` | 4 bytes | 1 to 2147483647 | missing |
| `bigserial` | 8 bytes | 1 to 9223372036854775807 | missing |

NULL is currently a reserved value inside the column (as in kdb+), so the lowest value of each signed integer type cannot be stored unless that changes.

#### Decisions (13 Dec 2026, settled; do not reopen without the owner)

The owner left these to the lead.

1. **NULL stays a reserved value inside the column**, as in kdb+. No separate NULL map. So `smallint` holds -32767 to 32767, `integer` -2147483647 to 2147483647 and `bigint` -9223372036854775807 to 9223372036854775807: one value fewer than PostgreSQL at the bottom of each range. Storing that value is an out-of-range error, never a silent NULL.
2. **`numeric(p,s)` with p up to 38 is stored fixed-width:** 8 bytes for p up to 18, 16 bytes for p up to 38. Larger or unspecified precision uses variable-length storage.
3. **Each declared type gets its own width** (`smallint` 2 bytes, `integer` and `real` 4 bytes) and its range is enforced. Today `SMALLINT` and `INTEGER` are stored as 64-bit and `REAL` as `DOUBLE`, without range checks. Existing tables keep their current types.
