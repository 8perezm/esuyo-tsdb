# Adversarial review: LISTEN/NOTIFY and `SELECT ... FOR UPDATE/SHARE` (feat/notify-lock)

Build under review: `~/bench/review-int11/esuyo-server` copied to
`~/bench/wt-review-notify/` (loopback `127.0.0.1:19811`, `--auth trust`,
`--max-connections 1200`). Control: `review-int10/esuyo-server` on
`127.0.0.1:19812`. Oracle: real PostgreSQL 18 on `127.0.0.1:19821`.
Harness: `scripts/review_notify/` (copied into the remote work dir); all
runs were time-bounded and every server I started is stopped at the end.

Source read: `docs/USER-GUIDE.md` § "LISTEN/NOTIFY and SELECT locking
clauses", `src/sql/notify.rs`, `src/sql/locks.rs`, `src/sql/explicit_tx.rs`,
the pump/transaction arms of `src/pg/mod.rs`, `tests/notify_lock_wire.rs`.

## Findings

### N1 (HIGH) — An SQL error inside an explicit transaction keeps row locks held until ROLLBACK; PostgreSQL releases them at error time

**Repro** (two sessions, table `t` with rows):

```sql
-- A
BEGIN;
SELECT * FROM t FOR UPDATE;
SELECT * FROM no_such_table;      -- 42P01, transaction now (aborted)
-- A sends nothing more
-- B
SELECT * FROM t FOR UPDATE NOWAIT;  -- engine: 55P03 (still locked)
```

**Expected** (PG18 oracle): after the error, `pg_locks` is empty and B's
`NOWAIT` succeeds — an ERROR aborts the transaction and releases all
locks; the wire status stays `idle in transaction (aborted)` only until
`ROLLBACK`.
**Actual**: `pg_locks` still shows A's `UpdateLock`; B gets `55P03` and
stays blocked (a plain `SELECT ... FOR UPDATE` waits until A finally sends
`ROLLBACK` or the connection dies).
**Cause**: `src/pg/mod.rs` `handle_sql` only calls
`explicit_tx_mark_aborted()` on error; `src/sql/locks.rs::release_all()`
is called only from `explicit_tx_commit`/`explicit_tx_rollback`/teardown.
A client that errors and goes quiet can block writers forever.
**Repro script**: `scripts/review_notify/lock_tests.py::t_aborted_tx_release`
(lock visible while aborted), `lock_probe4.py` (NOWAIT after error),
`oracle_probe.py::t_error_releases` (PG18 contrast).

### N2 (HIGH) — Deadlock detection reports 40P01 to the detector but does not abort the victim or release its locks; the other waiter stays blocked

**Repro**:

```sql
-- A                                -- B
BEGIN;                              BEGIN;
SELECT * FROM ta FOR UPDATE;        SELECT * FROM tb FOR UPDATE;
SELECT * FROM tb FOR UPDATE;  -- waits
                                    SELECT * FROM ta FOR UPDATE; -- 40P01
-- A remains blocked on tb indefinitely
```

**Expected** (PG18): one session gets `40P01`, its transaction is aborted
and its locks released, and the *other* waiter immediately completes.
**Actual**: B gets `40P01` but its transaction (and `UpdateLock` on `tb`)
survives until B sends `ROLLBACK`; A's wait never resolves (observed >8 s,
no timeout configured). Same shape with three sessions produces one
`40P01`, and the two co-waiters remain blocked.
**Cause**: `LockManager::closes_cycle` (`src/sql/locks.rs:168`) only
returns `Err(DeadlockDetected)` to the caller; there is no victim-abort /
lock-release step. Verified against PG18 with `oracle_probe.py::t_deadlock`
and `deadlock_more.py::t_three_way`.

### N3 (MEDIUM) — A lock upgrade after `SAVEPOINT` is not downgraded by `ROLLBACK TO SAVEPOINT`

**Repro**:

```sql
BEGIN;
SELECT * FROM t FOR SHARE;    -- pg_locks: ShareLock
SAVEPOINT s1;
SELECT * FROM t FOR UPDATE;   -- pg_locks: UpdateLock
ROLLBACK TO s1;               -- pg_locks: still UpdateLock
```

**Expected**: rollback to the savepoint restores `ShareLock` (PG tuple
locks are per-row and re-lockable; the documented table-granularity
approximation does not license keeping an *upgraded* strength after a
savepoint rollback).
**Actual**: `UpdateLock` persists, so writers stay blocked after the
savepoint rollback.
**Cause**: `LockManager::acquire` upgrades an existing `(table, mode)`
entry in place (`src/sql/locks.rs:216-228`), while `release_after` (`:299`)
truncates by *entry count*. The savepoint records the count, not the modes.
**Repro script**: `final_probes.py::t_upgrade_savepoint`.

### N4 (MEDIUM) — Notification `A` messages are sent *after* ReadyForQuery, not before it

**Repro** (raw wire): `LISTEN ch; NOTIFY ch, 'x'` on one connection.
Engine message sequence: `C`, `Z`, then `A` (from the 10 ms idle pump).
PG18: `C`, `A`, `Z`.
**Expected**: PostgreSQL delivers `NotificationResponse` before the
sync point's `ReadyForQuery`, so a client that reads exactly one response
cycle sees the notification with that cycle.
**Actual**: `src/pg/mod.rs:8083` calls `pump_pending_notifications` *after*
`process_message` has already emitted `ReadyForQuery`. A client that stops
reading at `Z` sees the notification only on the next idle tick/query.
Mitigated in practice: checked psycopg3 `notifies()`, asyncpg
`add_listener`, pgjdbc `getNotifications()` — all eventually receive it.
**Repro script**: `notify_tests.py::t_wire_order` (engine and oracle).
Tested for simple Query; extended-protocol delivery position was checked
indirectly via psycopg/asyncpg (both work).

### N5 (MEDIUM) — `FOR UPDATE` on aggregate / `DISTINCT` / `GROUP BY` is silently accepted; PG rejects it with `0A000`

**Repro**: `SELECT count(*) FROM t FOR UPDATE`, `SELECT DISTINCT id FROM t
FOR UPDATE`, `SELECT id, count(*) FROM t GROUP BY id FOR UPDATE` all
succeed in the build. PG18 returns `0A000` for all three. The guide only
documents `UNION`/`INTERSECT`/`EXCEPT` as refused; this is an undocumented
semantic difference (a lock is taken on a query that PostgreSQL would not
execute, so it can block writers for a statement that should never run).
`SELECT 1 FOR UPDATE` is `42601` here vs accepted by PG18 (LOW).
**Repro script**: `sql_shapes.py`.

### N6 (MEDIUM) — `DROP TABLE` (and `TRUNCATE`/`ALTER`/`VACUUM`) proceed while a `FOR UPDATE` lock is held; `DROP` leaves an orphan `pg_locks` row

**Repro**: session A `BEGIN; SELECT * FROM t FOR UPDATE;` then session B
`DROP TABLE t;` succeeds. `pg_locks` then contains
`(pid, relation='0', mode='UpdateLock', granted=true)` until A ends its
transaction.
**Expected**: PostgreSQL's row locks also acquire `ROW SHARE` on the
relation, which conflicts with `ACCESS EXCLUSIVE` (DROP/TRUNCATE), so DDL
blocks. The guide documents only the *writer* conflict matrix, not DDL
immunity, so this is a further undocumented deviation. The dangling lock
row with `relation = 0` is a monitoring-visible artifact; no writer is
blocked by it once the table is gone.
**Repro script**: `lock_probe2.py::t_ddl_short`.

## What passed (no defect found)

- **Lock release paths**: autocommit `SELECT ... FOR UPDATE` with runtime
  errors (`1/0`, bad casts, oversized `pg_notify`) leaves no lock; `NOWAIT`
  conflict on the first or second table of a join leaks no lock (both
  orders tested); disconnect, `pg_terminate_backend`, `pg_cancel_backend`,
  statement timeout, `ROLLBACK`, and `COMMIT` of an aborted block all
  release locks.
- **Lock semantics**: plain `SELECT`/`INSERT` never blocked; `UPDATE`/
  `DELETE` block until commit/rollback; `NOWAIT` → `55P03`, `SKIP LOCKED`
  yields zero rows (documented table granularity); 2-session and 3-session
  cycles emit `40P01` to the detector; `OF <table>` resolves aliases;
  compatible `FOR SHARE`s coexist.
- **NOTIFY semantics**: commit-only delivery; `ROLLBACK` and
  `ROLLBACK TO SAVEPOINT` drop staged notifications and staged
  `LISTEN`/`UNLISTEN`; duplicate `(channel, payload)` collapse within a
  transaction; unquoted identifier folding and quoted-case preservation;
  63-byte channel truncation; `NULL` payload → empty string; empty/NULL
  channel → error; 8000-byte limit is byte-correct for UTF-8 (`é`×4000
  passes, ×4001 → `54000`); NOTIFY in an aborted transaction → `25P02`;
  `DISCARD ALL` and disconnect drop subscriptions; committed notification
  reports the real backend pid; ordering across channels/sessions stable
  for pipelined NOTIFYs.
- **Scale/robustness**: 1000 concurrent `LISTEN` sessions all receive a
  NOTIFY; the NOTIFY returns in <1 ms and does not block notifiers or the
  server. A slow/idle listener does not block other sessions. Notifications
  sent during `COPY` are delivered after the copy's sync point.
- **Real clients**: psycopg3 `notifies()`, asyncpg `add_listener`, pgjdbc
  `getNotifications()`, SQLAlchemy connect/query all work (LISTEN/NOTIFY
  delivered). psql `LISTEN` works.
- **Performance**: 5M-row `SELECT count(*), sum(v)` aggregate: int10
  0.0020 s vs int11 0.0020 s (ratio 1.015). 100k single-row inserts
  alternating 10k-chunk int10/int11: 54.90 s vs 51.64 s (ratio 0.941,
  int11 slightly faster). No measurable hook overhead.
- **Cross-check against PostgreSQL 18**: join `FOR UPDATE OF`, views,
  CTEs, derived tables, `UNION` refusal, channel folding, payload limits,
  and error/deadlock behaviour were run on the oracle where relevant.

## Not tested / explicitly out of scope

- **Replica/follower and gateway LISTEN**: the review server was started as
  standalone (no repl listener), so no replica was attached; the
  documented node-local semantics were verified by code reading only.
  No gateway run was performed.
- **psql `\watch`/async display**: my non-interactive piped-stdin harness
  produced no output on *both* the build and PG18, so it cannot
  distinguish a defect; treated as inconclusive, not a finding.
- **Suspended portals with a real `max_rows`** (Execute leaving a portal
  open and then re-Executing) — only unnamed-portal extended protocol via
  psycopg/asyncpg was exercised.
- **8 MiB per-listener queue cap / socket-buffer saturation**: `pending`
  is drained as soon as bytes are written to the socket, so
  `pg_notification_queue_usage()` stayed 0 in all runs; no slow listener
  could be driven into the drop path. Memory ceiling with many saturated
  listeners not measured.
- **NOTIFY inside user-defined functions/UDFs**: this branch documents no
  user-defined routines; N/A.
- **Lock leaks via a kill -9 of the server mid-transaction** (only client
  disconnect/terminate were tested); crash recovery of staged NOTIFYs was
  not tested.
- Performance numbers are single-run medians; no statistical repetition
  beyond the alternating chunk schedule.

## Harness contents (`scripts/review_notify/`)

`rn_common.py`, `lock_tests.py`, `lock_probe2.py`, `lock_probe3.py`,
`lock_probe4.py`, `deadlock_more.py`, `notify_tests.py`, `stress_tests.py`,
`client_tests.py`, `psql_watch.py`, `JdbcNotify.java`, `oracle_probe.py`,
`sql_shapes.py`, `final_probes.py`, `perf_tests.py`.
