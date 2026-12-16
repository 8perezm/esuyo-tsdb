# Version 1 roadmap

What version 1 is, what is already on `main`, what is built but not yet
merged, and what stands between today and a release. Work deliberately left
for later is in `ROADMAP-V2.md`.

Status as of 2026-12-16. Update this file whenever a branch merges.

## 1. What version 1 is

Owner's definition: a finished, general-purpose time-series database that
matches kdb+ capabilities **with clustering**, aimed at financial workloads
(ticks, quotes, orders, bars, as-of and window joins, intraday plus
historical, real-time feeds).

Decided by the owner:

- `DELETE` and `UPDATE` are standard commands and must work.
- Reads and writes both matter. Single-row `INSERT`s take priority over
  `COPY` and must keep flowing.
- `COPY` is all-or-nothing, like PostgreSQL.
- The interface is PostgreSQL SQL over the PostgreSQL wire protocol. The q
  language is not implemented.
- Schema changes follow kdb+ parity.
- Apache 2.0 licence. Linux only for version 1. TLS comes later.
- Cluster speed is best effort; cluster correctness and availability are not.
- Inside `BEGIN` … `COMMIT`, `UPDATE`, `DELETE` and DDL behave like
  PostgreSQL 18 (decided 2026-12-16; section 4).

## 2. How a feature reaches `main`

A feature is merged only after all of these:

1. It is implemented on its own branch with tests that fail before and pass
   after.
2. An independent review, by someone who did not write it, has tried to break
   it, using real PostgreSQL 18 as the oracle wherever behaviour is defined by
   PostgreSQL. Every high finding is fixed and the fixed branch is reviewed
   again.
3. The full gate passes on the integration branch: `cargo fmt --check`,
   `cargo clippy -D warnings`, the full `cargo test --all-features`.
4. The end-to-end run passes: cluster chaos (two seeds), Raft chaos (two
   seeds) and the real client programs (psql, SQLAlchemy, asyncpg, pgjdbc)
   against a single node and against a Raft cluster.
5. Speed on the unchanged paths has not regressed (budget: 2%, measured old
   against new on a quiet machine).
6. New WAL record kinds are registered in `WAL-KINDS.md` and do not clash with
   another branch.

## 3. On `main` now

Storage and ingest

- Columnar day partitions, memory-mapped; write-ahead log with group commit
  and preallocation; background sealing and clustering; compression;
  `VACUUM`.
- `INSERT`, `COPY` (all-or-nothing), server-side file `COPY`, `COPY … TO`,
  `COPY … SUBSCRIBE`.
- `DELETE` (including `RETURNING`) and `UPDATE` with tombstones and overlays;
  keyed tables with upsert; explicit transactions for staged `INSERT`s.
- Numeric types, `UUID`, arrays, `JSON` aggregates, symbols.
- User-defined functions, secondary indexes, embedded time-zone database.

Queries

- `SAMPLE BY` with `FILL`, `ASOF JOIN`, `WINDOW JOIN`, `LATEST ON`, window
  functions with frames and named windows, `PIVOT`, financial aggregates and
  moving functions, order statistics, table-valued functions, `LATERAL` and
  correlated subqueries, `ANY`/`ALL`.
- Statement timeouts and cancel, memory limits per query.

Cluster and operations

- Replication, Raft consensus, membership changes, snapshot bootstrap, the
  gateway with read routing and failover, replication authentication.
- Offline backup and restore, `UPGRADING.md`, packaging, operations guide.

Protocol and clients

- PostgreSQL wire protocol (simple and extended), catalogs for psql, pgjdbc,
  SQLAlchemy and Grafana.
- `LISTEN`/`NOTIFY` and `SELECT … FOR UPDATE`. **Known flaws:** the first
  version is on `main`; the fix round is in review (section 4).

Documentation

- Getting started, user guide, migrating from kdb+, kdb+ parity and gaps,
  design notes, examples.

## 4. Built, not merged yet

Each of these has a finished first implementation and is somewhere in the
review and fix cycle described in section 2. None is on `main` unless
stated.

| Feature | Branch | State |
|---|---|---|
| Roles, privileges, authentication (SCRAM, SASLprep) | `feat/roles`, `fix/roles2` | Three review rounds so far; fourth running. New dependency `stringprep` to be accepted by the owner. |
| Materialized views | `feat/matviews`, `fix/matviews2` | Review found incremental refresh going stale and ten other high findings; fix round running. |
| Table constraints (`NOT NULL`, `DEFAULT`, `CHECK`, generated columns) | `feat/constraints`, `fix/constraints2` | Review found a race that lets a violating row commit and eleven more; fix round running. `FOREIGN KEY` is refused. |
| Storage tiering (hot, warm, cold) | `feat/tiering`, `fix/tiering`, `fix/tiering2` | Full gate and end-to-end run green on the first fix round. Second review found a stale schema after `ADD COLUMN` on a moved partition and unprotected transactions; second fix round running. |
| `LISTEN`/`NOTIFY` and row locks, fix round 3 | `fix/notify3` | Fix round done, full suite green; independent re-review running. |
| Time zones, round 5 | `fix/tz5` | Fix round done; merge with `main` being resolved, then gate and re-review. |
| Keyed and clustered tables, numeric paths | `fix/own-data-bugs`, `fix/owndata2` | Review found a duplicate-key race in the hang fix; fix running. |
| Real-client catalog fixes | `fix/catalog-review` | Review running with the real client programs. |
| Performance round 3 (`UNIQUE` write path, slow read queries) | `perf/round3` | Running. Target: `COPY` with a `UNIQUE` index at 1.5M rows per second. |

## 5. In progress: transactional `UPDATE`, `DELETE` and DDL

Branch `feat/txdml`. Owner decision, 2026-12-16: do what PostgreSQL 18 does.

Phase 1, `UPDATE` and `DELETE`:

- `ROLLBACK` and `ROLLBACK TO SAVEPOINT` undo them.
- The session reads its own changes; other sessions see them only at
  `COMMIT`.
- A second writer on the same rows waits and re-checks; inserts keep flowing.
- `COMMIT` is one atomic log record that replicates as a unit and survives a
  crash at any step.
- Proof: at least 2,000 generated scenarios compared with PostgreSQL 18, a
  concurrency stress, 200 kills during commit, a three-node Raft test.

Phase 2, DDL (`CREATE TABLE`, `DROP TABLE`, `TRUNCATE`, `ALTER TABLE ADD/DROP
COLUMN`, `CREATE`/`DROP INDEX`): transactional like PostgreSQL. Anything that
cannot be made transactional in time is refused with a clear error rather than
run immediately.

Replaces the publish-first behaviour in `design/TRANSACTIONS.md` section 1.5.

## 6. Still to do before a release

- Merge everything in sections 4 and 5 through the process in section 2.
- Long soak on `main` with a model of expected contents: three-node cluster
  under mixed load and random failures, a single node watched for leaks, kill
  and restart cycles (running).
- Cluster-wide performance work, best effort.
- Documentation sweep after the merges: user guide, kdb+ gap list, migration
  guide, upgrade notes, WAL kind registry.
- The owner tries it with their own data.

## 7. Known limits that stay in version 1

- Linux only; no TLS on client, gateway or replication connections.
- Offline backup only; no rolling upgrades; the gateway does not split one
  query over several nodes.
- Values are stored in nanosecond timestamps, so dates outside roughly
  1677 to 2262 are refused.
- `NaN` is stored as `NULL` for floating-point columns (kdb+ parity).
- `FOREIGN KEY` is not supported.

Everything else deliberately left out is listed in `ROADMAP-V2.md`.
