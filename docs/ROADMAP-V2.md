# Version 2 roadmap

What is deliberately left out of version 1. Work still owed to version 1 is
not listed here.

**Source** says where an item came from:

- **Owner**: the owner asked for it, or chose to postpone it.
- **Gap**: kdb+ can do it and version 1 cannot (see `KDB-PARITY.md`).
- **Limit**: a known limitation recorded in this repository's documents.

Items marked **Owner** are decided. The rest are proposals and have not been
prioritised by the owner.

## 1. Already decided

| Item | Detail | Source |
|---|---|---|
| TLS | Encrypted client, gateway and replication connections. Passwords other than `trust` currently travel in the clear. | Owner |
| Faster cluster mode | Version 1 is best effort. Waiting for the disk on a majority of nodes dominates each write today. | Owner |
| Transactional `UPDATE`, `DELETE` and DDL | Inside `BEGIN` … `COMMIT`, behave like PostgreSQL 18 (owner decision 2026-12-16: "Do the same as postgres 18 does"). Phase 1: `UPDATE` and `DELETE` are staged per session; `ROLLBACK` and `ROLLBACK TO SAVEPOINT` undo them; the session reads its own changes; other sessions see them only at `COMMIT`; a second writer on the same rows waits and re-checks; `COMMIT` is one atomic WAL record that replicates as a unit; autocommit and insert-only transactions must not slow down. Phase 2: `CREATE TABLE`, `DROP TABLE`, `TRUNCATE`, `ALTER TABLE ADD/DROP COLUMN` and `CREATE`/`DROP INDEX` become transactional; anything that cannot is refused with a clear error rather than run immediately. Replaces the publish-first behaviour in `docs/design/TRANSACTIONS.md` §1.5 and `docs/reviews/DELETE-IN-TRANSACTION.md`. Status: in progress on branch `feat/txdml`; to be differentially tested against PostgreSQL 18 and independently reviewed before it is merged. | Owner |

## 2. Proposed first

These are the gaps most likely to be noticed by a financial user.

| Item | Detail | Source |
|---|---|---|
| Real transactions | **Partly delivered:** staged `INSERT`s are invisible until `COMMIT` and discarded by `ROLLBACK`. `UPDATE`/`DELETE`/DDL inside a block still run immediately after a loud *publish-first* / *not covered* `WARNING` (design `docs/design/TRANSACTIONS.md` §1.5; tests `tests/transactions_pg.rs`, `tests/transactions_repl.rs`). The owner has decided this must behave like PostgreSQL 18; see section 1, *Transactional UPDATE, DELETE and DDL*. | Owner (decided 2026-12-16) |
| User accounts and privileges | One configured user, no per-table permissions, no separate admin credential. | Gap |
| Online backup | **Delivered (branch `feat/online-backup`):** consistent backup of a running server at a recorded WAL seq (`admin backup --online`, SQL `BACKUP TO`, admin-only), incremental chains, copy throttling, deep verify, WAL archiving (`--archive-wal`) with `--until <wal_seq>` point-in-time restore, and the cluster single-node restore runbook in `docs/OPERATIONS.md`. Still owed: backup encryption, timestamp-form PITR (WAL records carry no commit timestamp). | Gap (encryption/timestamp PITR remain) |
| Rolling upgrades | A cluster must be stopped and upgraded together. New record types have no version gate. | Limit |
| Query fan-out across nodes | The gateway routes reads but does not split one query over several nodes. | Gap |
| In-memory view of recent ticks | Like kdb+'s real-time database: keep only the last few minutes pinned in memory, fed by the subscription stream. Today's data is already queryable as soon as it is inserted. | Gap |

## 3. Query language

| Item | Detail | Source |
|---|---|---|
| Stored functions and views | **Partly delivered (re-verified 2026-12-15):** `CREATE FUNCTION … LANGUAGE sql` (scalar/SET OF/TABLE returns, defaults, `STRICT`, nesting limits) and `CREATE [OR REPLACE] VIEW`/`DROP VIEW` are implemented (`src/sql/udf.rs`, `src/sql/exec.rs`, `src/sql/plan.rs`; tests `tests/sql_udf.rs`, `tests/indexes.rs`). `CREATE PROCEDURE` is still absent. | Gap (procedure only) |
| Nested arrays and dictionaries | All columns hold single values. | Gap |
| Pivots, `fby`, `uj`/`pj`/`ej` | Possible today only with grouping and joins written by hand. | Gap |
| `RIGHT`, `FULL` and `NATURAL` joins | | Gap |
| Correlated subqueries, recursive CTEs | | Gap |
| `MERGE`, `CREATE TABLE AS`, temporary tables | | Limit |
| Constraints and column options | `PRIMARY KEY`, `NOT NULL`, `UNIQUE`, `CHECK`, foreign keys, `DEFAULT` in `CREATE TABLE`. | Limit |
| Interval type | Timestamp plus or minus an interval works; there is no interval column or value on its own. | Limit |
| Server-side cursors, `LISTEN`/`NOTIFY` | | Limit |
| More than one `WINDOW JOIN` per query | Also window bounds that vary by row. | Limit |

## 4. Live subscriptions

| Item | Detail | Source |
|---|---|---|
| Aggregate subscriptions | A live `SELECT sum(...) GROUP BY ...`, not only raw rows. | Limit |
| Joins or several tables in one feed | One table per subscription. | Limit |
| Per-row delete events | A feed says that a delete happened, not which rows went. | Limit |
| Starting snapshot inside the feed | A new subscriber fetches existing rows separately, then subscribes. | Limit |

## 5. Performance and storage

| Item | Detail | Source |
|---|---|---|
| Window join speed | Skip partitions outside the query's time range; read from disk without building both sides in memory. | Limit |
| Compressed lookups | Unpack only the blocks a narrow query needs, not the whole column. | Limit |
| More compression methods | For example Zstandard for rarely read data, and a method suited to prices. | Limit |
| Moving old data to cheaper disks | Hot, warm and cold tiers. | Gap |
| Reclaiming unused symbols | Deleted rows' space is reclaimed; unused symbol dictionary entries are not. | Limit |
| Parallel day sealing | One background worker seals all tables in turn. | Limit |
| More than one cluster column | `CLUSTER BY` takes exactly one `SYMBOL` column. | Limit |

## 6. Cluster behaviour

| Item | Detail | Source |
|---|---|---|
| Serial columns in Raft mode | Refused there; they work in standalone and manual replication. | Limit |
| Leader step-down and pre-vote | A cut-off leader does not step down by itself, and a node isolated for a long time can force an election on return. Both depend on a newer Raft library. | Limit |

## 7. Platforms

| Item | Detail | Source |
|---|---|---|
| Windows and macOS | Version 1 supports Linux only. | Owner |

## Not planned

The q language and q's network protocol. The interface stays PostgreSQL SQL
and the PostgreSQL wire protocol unless the owner decides otherwise.

Things beyond version 2 are proposed in `ROADMAP-V3.md`.
