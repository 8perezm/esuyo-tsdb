# Version 1 roadmap

This is the working plan and progress record for version 1: what version 1
is, what is on `main`, what is built but not merged, what stands between today
and a release, and every open bug. Work deliberately left for later is in
`ROADMAP-V2.md`.

Status as of 2026-12-17 02:00 UTC. **Keep this file current:** update it
whenever a branch merges, a review or fix round finishes, or a problem turns
up, including problems found while testing something else (section 8.6 is the
inbox for those). Nothing found should live only in a chat or a report.

## Now: the road to a first try with your own data

Goal: a single node that is safe to load your own data into, query with
finance SQL, back up and restore. Cluster mode stays experimental until the
Raft wedge is proven fixed. "Safe" means: no known way to lose or corrupt
data, no known client-triggered crash or hang, no known wrong answer in common
finance SQL, a proven backup and restore, working access control and login
throttling, a short safe-use guide, and a soak of `main` with no errors.

| # | Job | State |
|---|---|---|
| 1 | `COPY` and `INSERT` deadlock on unique tables, and the false duplicate-key error after delete and reseed (`fix/perf5`, `fix/perf8`) | Done (2026-12-16, `45ba08a`): guard order proven, both races fixed, full suite 2,228/0, speed no regression. The permanent Raft failed-stop was a separate bug, closed 2026-12-17 (`032bd53`). |
| 2 | One safe checkpoint: merge durability fixes with single-row `INSERT` speed fixes (`integ/safety1`) | Done (2026-12-16, `eac19b1`): boot-after-power-cut, crash-atomic `DROP`, chunked `DELETE` recovery and finance fixes; two full suites 2,205/0. |
| 3 | Independent review of the network hardening | Done (2026-12-16, `a82d0e2`): `fix/wirefuzz6` merged after Hy4 GO; early-disconnect oracle accepted; role password policy tracked in job 7. |
| 4 | Independent review of the differential-fuzz fixes | Done (2026-12-17, `032bd53`): round 7 on `fix/fuzz-sql6` reviewed GO; guarded-division and window follow-ups remain in section 8. |
| 5 | Independent review of the online backup fixes | In review: round 5 on `fix/backup4` done, Hy4 review (`review/backup5`) running; round 4 was NO-GO. |
| 6 | Gate and merge to `main` everything that passed 1 to 5 | Done for jobs 1 to 4 (commits above); waiting on job 5 and the unmerged feature branches in section 4. |
| 7 | Review of transactional `UPDATE` and `DELETE` (`feat/txdml`); reviews of constraints, real-client catalog and roles fixes | In progress, branches unmerged. Owner decision 2026-12-16: role password policy of at least 12 characters, letters, one digit and one symbol on CREATE ROLE and password change (with a startup warning for a weak configured password), tracked on `fix/roles6`, not yet enforced; merge the open feature branches before the file split (job 11). |
| 8 | Raft torn-WAL heal and a proven wedge fix (cluster mode) | Open: torn-WAL power-loss non-convergence and the wedge remain in section 8; cluster mode only. |
| 9 | Safe-use guide (`docs/SAFE-USE.md`) and a long soak of `main` | Queued. |
| 10 | Materialized views, time zones, rolling upgrades, cluster speed, tiering | Queued, nice to have for the first try. |
| 11 | Split every Rust file over 4,000 lines into modules (soft limit about 2,000 lines; start with `src/sql/exec.rs`, 49,149 lines); pure moves, proven by identical suite, PostgreSQL diff and speed; then a size check in the gates. Owner decided scope and limit 2026-12-16; timing is the orchestrator's. | NOT STARTED on purpose: starting would make every open branch touching `exec.rs` conflict. Owner decision 19:40: merge the open feature branches (`feat/txdml`, `fix/matviews3`, `fix/constraints3`, `fix/catalog4`, `fix/tiering2`, roles) into main first, then split; job 7 comes before this job. |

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

The full rulebook for the leader and the workers (limits, reviews, gates, machines, batches, lessons) is `docs/AGENT-ORCHESTRATION.md`.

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
- `LISTEN`/`NOTIFY` and `SELECT … FOR UPDATE` (fix round 3 merged). Two
  accepted limits are listed in section 8.1.

Documentation

- Getting started, user guide, migrating from kdb+, kdb+ parity and gaps,
  design notes, examples.

## 4. Built, not merged yet

Each of these has a finished first implementation and is somewhere in the
review and fix cycle described in section 2. None is on `main` unless
stated.

| Feature | Branch | State (2026-12-16 11:30) |
|---|---|---|
| Keyed and clustered tables, numeric paths | `fix/owndata2` | **Merged to `main` 08:10.** Gates: full suite 2,176 passed, chaos and Raft chaos, real clients. |
| Durability fixes (F1 to F7) and the single-row `INSERT` speed fixes | `fix/durability`, `fix/finance1`, `integ/safety1` | Both done separately (power-loss harness 0 of 322 failures, bit-rot 64 probes; single-row `INSERT` median 0.46 to 0.06 ms). Merged into `integ/safety1` with exactly one checkpoint implementation (12:40); independent review running (job 2). |
| `COPY` and `INSERT` lock order, unique-key cache | `fix/perf4`, `fix/perf5`, `review/raft-bisect` | Fixes written and proven by the harness; Raft test targets fail in the full suite, bisect running (job 1). Needs a merge with `main` (2 hunks) and an independent review. |
| Network security fixes | `fix/wirefuzz`, `fix/wirefuzz2`, `review/wirefuzz3` | Round 1 verified. Round 2 fixed the long `VALUES` crash, parser panic, login throttle bursts, SCRAM salts; suite 2,173 passed with 1 suspected flake. Independent review round 3 (12:20): fixes verified (no crash on 1,000,001-row `VALUES`, bursts staggered, SCRAM salts alike, 1.89 billion fuzz runs clean, suite 2,174 passed, speed within noise) but NOT mergeable: four stalled 64 MiB frames still starve the 256 MiB frame budget (default idle timeout is off), and a 1M-row `VALUES` pins 1.5 to 3.4 GB of memory (a rejected 1,000,001-row one allocates that much first). Replication handshake still check-then-record (low). Fix round 3 running. |
| SQL wrong answers found by differential fuzzing | `fix/fuzz-sql`, `review/fuzz-sql2` | All 7 high wrong answers fixed; mismatches against PostgreSQL 18.7 down from about 6,300 to about 980 in 450 seeds; suite 2,184 passed twice. Independent review (12:30): author's numbers reproduced exactly, 300 fresh seeds similar (A 481, B 144, C 0, D 5), 0 crashes, finance probes pass, suite 2,182 passed, but NOT mergeable: `stddev`/`variance` over a NaN return a finite number (high), a window query is 15 to 21% slower, inline `EXCLUDE NO OTHERS` gives a syntax error, variance overflow gives NaN instead of 22003, `SAMPLE BY` on `timestamptz` loses the type. |
| Online backup, incremental backup, point-in-time restore | `feat/online-backup`, `fix/backup2` | All 7 high findings fixed, suite green twice, 21 tests; harness repros not rerun; needs independent review (job 5). Optional runtime dependency `tokio-postgres` awaits your decision. |
| Transactional `UPDATE`, `DELETE`, `TRUNCATE` | `feat/txdml` | Merged with current `main`, suite green twice; the PostgreSQL comparison, kill -9 and Raft proofs must be rerun after the merge; needs independent review (job 7). |
| Roles, privileges, authentication | `fix/roles4`, `review/roles6` | Round 6 review found and fixed a column-alias privilege hole; attack run 0 security findings; suite 2,208 passed. The fixes were written by the reviewer: one more independent look. Depends on `stringprep` (your decision). |
| Table constraints and generated columns | `fix/constraints3` | Round 3 fixed three findings; F6 to F10 open; needs independent re-review. |
| Real-client catalog fixes, named cursors | `fix/catalog4` | Part 3 done (cursors, nullable `BOOLEAN` storage, format version 3). One fuzz test fails (join threshold). Needs review. Shares format version 3 with matviews. |
| Materialized views | `fix/matviews3` | Fixed; re-review not run. |
| Time zones and date/time | `fix/tz6` | 7 of 13 findings fixed; the rest and a re-review pending. |
| Storage tiering | `fix/tiering2` | Partial. Its checkpoint change duplicates the durability branch's; take only the tiering-specific parts. Needs review. |
| Raft node wedge | `fix/raft-wedge`, `fix/wedge2` | NOT fixed: a 160-minute soak still stalled 212 times. Compile error fixed and two more lock paths changed on `fix/wedge2`, unproven. |
| Rolling upgrades | `feat/version-gate` | Needs independent review. |
| Cluster-mode speed | `perf/cluster` | Three safe changes done; needs review, `raft_chaos` and a quiet speed comparison. |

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

- The ordered job list at the top of this file (jobs 1 to 10).
- Merge everything in sections 4 and 5 through the process in section 2.
- Long soak on `main` with a model of expected contents: three-node cluster
  under mixed load and random failures, a single node watched for leaks, kill
  and restart cycles.
- Cluster-wide performance work, best effort.
- Documentation sweep after the merges: user guide, kdb+ gap list, migration
  guide, upgrade notes, WAL kind registry, and the safe-use guide.
- The owner tries it with their own data.

## 7. Known limits that stay in version 1

- Linux only; no TLS on client, gateway or replication connections.
- Offline backup and no rolling upgrades, unless the online backup and
  rolling-upgrade branches in section 4 merge; the gateway does not split one
  query over several nodes.
- Values are stored in nanosecond timestamps, so dates outside roughly
  1677 to 2262 are refused.
- `NaN` is stored as `NULL` for floating-point columns (kdb+ parity).
- `FOREIGN KEY` is not supported.

Everything else deliberately left out is listed in `ROADMAP-V2.md`.

## 7a. Bug batches (owner request 2026-12-16: group the open bugs by type, one worker session takes several)

This table only groups section 8; it never removes a finding. A batch is one
branch from `main`, one author, one independent review, one gate. Every bug in a
batch gets its own commit and a test that fails on `main` and passes on the
branch; the reviewer checks that for each one. High-severity items keep a
dedicated lead place in their batch and are never squeezed. A batch is closed
only when every item is fixed, or moved to "decision" with the reason.

| Batch | Type | Items (short names; details in section 8) | Status |
|---|---|---|---|
| A | Raft cluster resilience (cluster mode) | Raft fatal-stop (CLOSED, `032bd53`); open: torn-WAL power-loss non-convergence, the wedge with its `fix/wedge2` commit-lock fix, 256 MiB snapshot catch-up, whole-database snapshots in RAM, 200 ms snapshot limit, other commit-lock paths, `40001` DDL timeouts, soak verdict, DROP/CREATE torn-column follow-up | Partly closed: fatal-stop fixed; rest open, `fix/wedge2` in review |
| B | SQL correctness against PostgreSQL | expression differences, float underflow, NaN in windows, time zones and `date_trunc`, SQLSTATE classes, catalog OIDs, `ON CONFLICT` and secondary unique indexes, generated columns, unsupported finance idioms, window/`EXCLUDE` boundaries, join/clause documentation | Partly merged (`032bd53`, `a82d0e2`); residuals open in 8.1/8.2 |
| C | Security and limits hardening | SCRAM salt oracle, `VACUUM` parse panic, `SET` unknown names, memory-limit `0` bypass, `VALUES` and frame budgets, `pg_backend_pid()`, `admin snapshot`, password policy | Partly merged (`a82d0e2`); residuals open; password policy on `fix/roles6` |
| D | Performance regressions | single-row `INSERT` under read load, integer times decimal literal, `executemany`, tiering writer fence, fuzz window +7% (accepted as pre-existing) | Open; fuzz window +7% accepted (`docs/review-fuzz-sql6.md`) |
| E | Flaky and slow tests, test infrastructure | checkpoint and bit-rot flakes, `sql_robust_fuzz` 10 s threshold, seal-during-delete stall, `pg_protocol` binary time, merging about 190 test binaries into about 10 | Fix on `fix/flaky-tests2` reviewed GO (2026-12-17), not merged; other flakes open in 8.4 |
| F | Already fixed on a branch, waiting for review or merge (merge work, not bug work) | merged: `fix/fuzz-sql6` (`032bd53`), `fix/wirefuzz6` (`a82d0e2`), `fix/perf8` (`45ba08a`), `integ/safety1` (`eac19b1`), own-data (08:10); in review: `fix/backup4`, `fix/flaky-tests2`; unmerged: `feat/txdml`, `fix/roles6`, `fix/constraints3`, `fix/catalog4`, `fix/matviews3`, `fix/tiering2`, `fix/tz6` | In the job table |
| G | Owner decisions, not work | `NUMERIC 'NaN'`, `stringprep`, format version 3 vs 4, test-binary merge vs disk, memory-limit privilege | `tokio-postgres`, early-disconnect oracle and stored NaN decided and logged in `ROADMAP-V1-CLOSED.md`; rest still open |

Order: E first (test-only, fast, makes every later gate less noisy), then C
and B in parallel (different files), then D, with A running next to them
because it is the one that decides cluster safety. Batches that touch
`src/sql/exec.rs` run before the file split (job 11), as the owner decided.

## 8. Open bugs and findings

Open: 61 (H 12, M 37, L 12) - Fixed on branch: 33 - Closed so far: 52 (see ROADMAP-V1-CLOSED.md)

Everything known and not yet fixed, so nothing is forgotten. Severity: H =
wrong answer, data loss, crash or security hole; M = wrong behaviour with a
workaround or a narrow trigger; L = cosmetic or rare; ? = unclassified. The
Status column is the current state: `Open`, `Owner decision` (DECIDED / waiting
for the owner), or `Fixed on <branch>` with its review state (`In review`,
`Reviewed GO`, `Reviewed NO-GO`). A row is REMOVED from this file and logged as
one line in `docs/ROADMAP-V1-CLOSED.md` (date, short title, severity, commit and
test or decision) when its fix is on `main`, the owner accepted it, or it was
proven not a bug. Owner-decision rows are counted under Open above. New findings
go here with the evidence document named on their branch; keep each row's
CURRENT state in one or two sentences, not a log of dated updates.

### 8.1 On `main` today

| Sev | Problem | Fix | Evidence | Status |
|---|---|---|---|---|
| H | A Raft node stops answering under sustained mixed load: alive, no log error, connections accepted but never answered; restart cures it (two nodes). Probable commit-lock cycle with a seal; fault-injection test written, soak and independent review still owed. | `fix/raft-wedge`, `fix/wedge2` | `docs/soak3.md` finding 1 | Open |
| M | Other paths hold the table commit lock across a Raft proposal (`CREATE INDEX`, some `ALTER`/`DROP`); the same lock cycle may be possible. Fix written on `fix/wedge2`, unproven. | `fix/wedge2` | wedge fix report | Fixed on fix/wedge2 (In review) |
| L | `NUMERIC 'NaN'` gives 22003 and is undocumented; decide whether to document the deviation or implement PostgreSQL NaN. | open, owner decision | `docs/review-owndata3.md` F1 | Owner decision |
| M | Open: `DO UPDATE` duplicate pre-check differs from PostgreSQL for multi-row same-key with a false-then-true `WHERE`; a delete/seal gate test stalled over 7 minutes. Fixed on main: `SET ... =0` disables the SELECT-side guard (`docs/MEMORY.md`); perf speed within 3% (`docs/review-perf8.md`). | open | review-perf4 | Open |
| H | The wedge was not fixed by `fix/raft-wedge`: a 160-minute soak logged 212 `runtime stalled` events and every quiesced checkpoint failed. `fix/wedge2` releases the commit lock across the Raft wait in `CREATE INDEX` and `INSERT ... ON CONFLICT`, but its two churn tests failed and were removed; no full suite, no soak. | `fix/wedge2` | `docs/review-wedge.md` | Fixed on fix/wedge2 (In review) |
| H | The wedge-fix commit did not compile under the test build (`src/rt_watchdog.rs:111`) and failed fmt; fixed on `fix/wedge2` (watchdog compile fix, fmt, clippy clean, two unit tests pass). | `fix/wedge2` | `docs/review-wedge.md` | Fixed on fix/wedge2 (In review) |
| M | `sql_robust_fuzz::seeded_generated_and_mutated_statements` fails its 10 s threshold on an 8-way SYMBOL join (also alone); present before the catalog changes. | open | catalog fix log | Open |
| M | `DISK_FORMAT_VERSION` 3 is claimed by both `fix/matviews3` and `fix/catalog4`; the second to merge must take version 4 and update the upgrade test and marker texts. | open | queue | Open |
| M | Transactional DML (`feat/txdml`) merged with main, two full suites green; PostgreSQL scenarios, kill -9 and 3-node Raft proofs not re-run after the merge, no independent review. Unsupported in a transaction: keyed-table `COPY`, `ON CONFLICT` on keyed disk tables, shadow-commit replication. | `feat/txdml` | `docs/merge-txdml.md` | Fixed on feat/txdml (In review) |
| M | Open from round 2: four stalled 64 MiB frames can still hold the 256 MiB frame budget (default idle timeout 0). Fixed on main: check-then-record throttle, empty-user bypass and the `update_concurrency` flake. | `fix/wirefuzz2` | worker report | Open |
| M | Online backup round 2 (all 7 high, 3 medium, low 2 and 3; two green suites) had no re-review and no rerun of the load/PITR/Raft repros. Rounds 3-5 on `fix/backup4` fixed the review findings; round 5 review running. Known limit: client disconnect does not cancel a backup. | `fix/backup4` | worker report | Fixed on fix/backup4 (In review) |
| H | `fix/durability`: the reported standalone slowdown was a dev-vs-release measurement error (release -1%/-2.6%). Open (accepted cost): one-replica synchronous clients 3,543 to 2,413 rows/s (-32%), 8 sessions -51%; follower frame coalescing designed, not written. | `fix/durability` | `docs/durability-perf.md` | Open |
| H | Raft torn-WAL recovery: 8 to 9 of 30 power cuts do not converge; the heal fixed phantom rows but one node resumed as leader with the shortest log and was removed. Single node is proven (542 cuts, 0 failures). Cluster mode only. | open (job 8) | `docs/merge-safety1.md`, `docs/durability-perf.md` section 4 | Open |
| M | Differential fuzz: 7 high wrong answers fixed and merged on round 7; mismatches fell from about 2,400 to 700 in class A. Open residuals: computed NaN in windows, date overflow, Unicode upper/lower, real widening, float text, `sum(float)` overflow, `WINDOW` `EXCLUDE`, fractional frame offsets; generator gaps (`FILL`, `WINDOW JOIN`, `LATEST ON`, binary clients). | `fix/fuzz-sql6` merged | `docs/fuzz-sql.md` section 8 | Open |
| M | Constraints round 3 fixed INSERT without a column list on generated columns, `ALTER TYPE` of a generated expression and `DROP COLUMN` that empties the table. Open: F6 to F10, timestamp NULL refused (deliberate), `catalog_reports_constraints_defaults_and_generated_columns` flake, clean back-to-back suite, speed. | `fix/constraints3` | `docs/review-constraints3.md` | Fixed on fix/constraints3 (In review) |
| H | Roles round 6 fixed the column-alias privilege hole, `ARRAY(SELECT ...)` privilege skip, public `pg_stat_statements` and `ALTER ROLE SET/RESET`; 94-probe attack 0 findings, suite 2,208. Fixes written by the reviewer need one more independent look. Open: public-schema object creation, 100-round race, 300 kill -9 during role DDL, Raft failover, SCRAM wire spoofing, speed; code notes in 8.6. | `fix/roles6` | `docs/review-roles6.md` | Fixed on fix/roles6 (In review) |
| M | Open from round 3: four stalled frames starve the frame budget with the default idle timeout off. Fixed on main: 1M-row `VALUES` pre-allocation (1 MiB budget) and replication handshake parallel bypass. | `fix/wirefuzz3` | `docs/review-wirefuzz3.md` | Open |
| H | A computed NaN inside a window result (about 625 cases in 750 seeds) is stored as NULL; owner rule: computed NaN must stay NaN. Stored NaN to NULL is the documented stored-value choice. | open, design decision | review-fuzz-sql2 | Open |
| M | Open residuals: typed window `STDDEV_SAMP`/`mdev` and last-ulp expression differences from PostgreSQL (row below), fractional frame offsets; the window +7% is pre-existing and accepted (`docs/review-fuzz-sql6.md` section 4). Fixed on main: inline `EXCLUDE NO OTHERS`, `SAMPLE BY` on `timestamptz`, signed zero, PG-model variance. | `fix/fuzz-sql3` (merged) | review-fuzz-sql2 F1 F3 F4 F5 | Open |
| H | Raft torn WAL after power cut: 8 to 9 of 30 cuts in `raft_powerloss.py` do not converge; the heal was removed; deeper resume/election problem. Cluster mode only; single node proven. | open (job 8) | `docs/merge-safety1.md`, `docs/durability-perf.md` section 4 | Open |
| M | 48 of 2,500 expressions still differ from PostgreSQL 18.7 (mostly 1-ulp text, 4 overflow cases, some window precision); typed window kernels use shifted prefix sums; quoted window names not covered by the `EXCLUDE` rewrite. | open | fuzz-sql3 report | Open |
| M | Raft power loss on the unfixed base binary: 9 of 30 cuts do not converge in 45 s. Current fixed-binary result is in the row below; cluster mode only. | open (job 8) | safety2 report | Open |
| M | Any client can run `SET esuyo_query_memory_limit = 0` to disable an operator-set per-session limit; no role check. Owner decision needed: gate it for non-superusers (roles are on `fix/roles6`). | open (decision) | review-perf6 | Owner decision |
| L | `mem_insert_during_scan_survives` collides with a sibling test through the process-global `PAUSE_BUSY` hook (passes alone). Fixed on `fix/flaky-tests2` (root-scoped pause, serial lock); review GO. | `fix/flaky-tests2` | review-perf6 | Fixed on fix/flaky-tests2 (Reviewed GO) |
| M | Raft DDL and writes sometimes fail `40001 write timed out; outcome unknown` under concurrent multi-cluster load; not attributed to a commit; being measured against main. | `review/perf7` | review-perf6 | Open |
| L | A single 1M-row `VALUES` query peaks 3.3 to 3.8 GB RSS by design on hosts with enough memory (`docs/MEMORY.md`); `INSERT ... VALUES` literals bypass the parser budget. | open | wirefuzz4 report | Open |
| M | Raft power loss on the fixed binary: 4 of 30 cuts did not converge (nodes hold consistent row prefixes); old binary 8 of 30. Cluster mode only. | open (job 8) | review-safety2 | Open |
| L | Two flaky lib tests at the integration gate (`checkpoint_worker_certifies_only_sampled_prefix`, `checkpointed_bit_rot_detected_by_verify_table_and_reopen`); process-global checkpoint hook collision likely. Fixed on `fix/flaky-tests2` with a serial lock; review GO. | `fix/flaky-tests2` | integration gate log | Fixed on fix/flaky-tests2 (Reviewed GO) |
| H | Backup: a new Raft cluster bootstrapped from an online backup never elected a leader; round 4 fixed seeding (30/30 rounds), round 5 reworked capture-time refusal. | `fix/backup4` | `docs/review-backup3.md` | Fixed on fix/backup4 (In review) |
| H | Backup regression: restoring a follower backup into a new follower or live node froze at the backup's seq; round 4 fixed the WAL floor. | `fix/backup4` | review-backup3 | Fixed on fix/backup4 (In review) |
| M | Backup copied a truncated or zeroed column file silently and `verify --deep` passed; round 4 added source checksums, round 5 refuses missing/zero column files at capture. | `fix/backup4` | review-backup3 | Fixed on fix/backup4 (In review) |
| L | Client disconnect does not cancel a running server-side backup (acknowledged design limit). | open | review-backup3 | Open |
| M | Window frame/`EXCLUDE` boundaries differ from PostgreSQL in about 0.6% of random combinations (49 of 8,200; present on main); `corr` and `covar` window aggregates unsupported. | open (job 10) | `docs/review-fuzz-sql4.md` | Open |
| L | Float arithmetic does not raise PostgreSQL's underflow error (13 of 2,000 random expressions); `%` on float8 is an engine extension. | open | fuzz merge report | Open |
| M | Two flaky lib tests at the network-branch integration gate (`chunked_delete_marker_replay_survives_split_watermark`, `checkpoint_worker_certifies_only_sampled_prefix`): a sibling armed a process-global epoch-marker fault. Fixed on `fix/flaky-tests2` with a serial lock; 0/200 failures; review GO. | `fix/flaky-tests2` | `docs/review-flaky-tests2.md` | Fixed on fix/flaky-tests2 (Reviewed GO) |
| M | Guarded division still raises `22012` for rows the result discards: a division inside `JOIN ... ON`, an outer filter over a subquery/CTE, and `LIMIT` discarding a zero divisor in the same chunk. Pre-existing vs main, not introduced by round 7; owner accepted as a follow-up at the GO merge. | `fix/fuzz-sql6` (merged) | `docs/review-fuzz-sql6.md` F-6-1, F-6-2 | Open |
| M | cluster batch A | Raft chaos (seed 61) fails about 1 run in 3 on plain main: after a leader kill the resumed gateway ingest sees one client error at several steps. Needs a look at writes in flight during a leader change and at the harness expectation. | e2e gate 2026-12-17 | Open |
| L | `tests/select_stream.rs` `stalled_stream_statement_timeout_frees_blocking_thread` and `cancel_request_aborts_stalled_stream` fail under CPU load (19 of 30 runs on plain `main` at 8 burners; pass at normal load): the test assumes the loopback buffer fills so the stream stalls; a fast CPU lets the whole stream complete before the 200 ms timeout. Make the test independent of buffer size (larger result or a smaller socket buffer). | next flaky-tests batch | `docs/review-flaky-tests2.md` (branch `review/flaky-tests2`) | Open |
| L | `repl::apply::tests::throttled_checkpoint_runs_detached_and_advances_watermark` failed 1 of 20 on `fix/flaky-tests2` at load 24 on its unchanged 15 s deadline; `tests/ops.rs` metrics-port test fails only under artificial load. | next flaky-tests batch | `docs/review-flaky-tests2.md` | Open |
| M | Three branches changed the same periodic-checkpoint code in `src/repl/apply.rs` (`fix/finance1`, `fix/tiering2`, `fix/durability`; 2, 1 and 7 conflict hunks). finance1 and durability merged in `eac19b1`; `fix/tiering2` still unmerged and must rerun the checkpoint unit tests and insert A/B. | open | queue | Open |
| M | Finance fixes still open: `count(DISTINCT)` typed kernel, `first()/last()/corr() OVER`, window inside aggregate, `TABLESAMPLE`, on-disk size of the `syncfs` stall, second full gate. | `fix/finance1` (merged) | finance fix report | Open |
| M | Open: SCRAM salt oracle (known user's salt varies per connection, unknown user's is deterministic, two connections tell them apart, `docs/review-wirefuzz2.md` M2-1) and four stalled 64 MiB frames holding the 256 MiB budget with idle timeout off by default (M2-2). Fixed on main: parallel-burst and empty-user throttle bypass. | `fix/wirefuzz2` | H2 review M2-1 to M2-3 | Open |
| L | Open: `SET <any-name>` silently accepted and `admin snapshot` advertised but rejected (also 8.6). Fixed on main: `VACUUM`+newline+`(` panic guard, clean 128-leg set cap (`54001`), unknown-user SCRAM text parity. | `fix/wirefuzz2` | L2-1 to L2-6 | Open |
| H | A Raft follower with a torn WAL tail fails stop when the leader sends catch-up entries (3 of 10 simulated power cuts, identical on the old binary); the other nodes carry on. | `fix/durability` round 2 | `raft_powerloss` | Open |
| H | Original seven fuzz wrong answers (`LIKE '%_'`, `age()` over a month end, infinite-float stddev/variance, window aggregates after infinity, array concatenation, binary `array_agg`, computed NaN). Most fixed across rounds; computed NaN in windows remains open (row above). | `fix/fuzz-sql` (merged) | `docs/fuzz-sql.md` H1 to H7 | Open |
| M | Open fuzz residuals: `sqrt(-1)` and invalid casts, `EXCLUDE`/`GROUPS` frames, jsonb `?`, `FROM generate_series(...) g` alias, `initcap`, wrong integer type for `sign`/`floor`/`ceil`, float text format and float-to-int SQLSTATE. Float division by zero now errors like PostgreSQL. | `fix/fuzz-sql` (merged) | `docs/fuzz-sql.md` | Open |
| M | Standalone journal `COPY` returns an error when its deferred sync fails but rows survive; journal discard result ignored (code-derived, no-WAL mode). Not empirically probed. | `fix/durability` | `review-durability.md` F2 | Open |
| M | Library mode with no WAL acknowledges an insert without syncing column files (code-derived); server disk mode always attaches a WAL. Needs a documented contract or an fsync on the commit path. | `fix/durability`, documentation | F6 | Open |
| L | One simulated Raft power-loss cut did not converge in 45 s; probably a model artifact. Current fixed-binary result is in row 274 above. | `fix/durability` | F7 | Open |
| M | `CSV` `COPY` rejects timestamps containing a space ("missing data for column ts"); code-derived from the durability review. | `fix/durability` | review-durability.md | Open |
| M | `pg_backend_pid()` disagrees with the session registry, so `pg_cancel_backend(pg_backend_pid())` is always false. | `fix/tz6` | `review-tz6.md` F10 | Fixed on fix/tz6 (In review) |
| M | Catalogs/clients: wrong column type OIDs, unknown parameter types, `FOREIGN KEY` accepted and silently dropped, named cursors and `WITH RECURSIVE` refused, `pg_dump -s` restore blocked by `ALTER ... OWNER TO`. Fixed on the branch: `pg_dump`, `pg_dumpall`, nullable `BOOLEAN`. | `fix/catalog4` | `review-catalog3.md` | Fixed on fix/catalog4 (In review) |
| M | `ON CONFLICT DO NOTHING` without a target ignores conflicts on secondary unique indexes; `ON CONFLICT (a)` using a secondary index is rejected. Loud errors, older than this work. | `fix/perf4` | `review-perf3.md` MED-2 | Open |
| M | Autocommit `INSERT ... SELECT` racing DDL can fail with 42804 or 42P01; a retry after `DROP`/`CREATE` inserts into the replacement table. Accepted for now. | none yet | `review-notify3.md` | Open |
| L | `TRUNCATE` bumps the layout generation early, so a timed-out `TRUNCATE` can give a spurious 40001. Accepted for now. | none yet | `review-notify3.md` | Open |
| M | The soak has not produced a verdict on exact-once and byte-identical contents across nodes (40 minutes, not 2.5 hours; the wedge blocked checkpoints). | rerun after the wedge fix | `docs/soak3.md` | Open |
| H | Single-row `INSERT` rate collapses under read load: about 31 rows/s with 8 heavy readers versus 11,300 rows/s for batches. | `fix/finance1` (merged) | `finance-acceptance.md` W3 | Open |
| M | Integer times a decimal literal (`price * 1.0`) about 106 times slower than float; scalar extraction and grouping keys 10 to 20 times slower; `count(DISTINCT)` 30 s at 100M; 19 of 100 aggregates over 5 s at 100M. | `fix/finance1` (merged) | `finance-acceptance.md` section 6 | Open |
| M | An internal "weighted aggregate argument shape changed" error appeared once for a reader during a concurrent `COPY`; not reproduced alone. | `fix/finance1` (merged) | W2 | Open |
| M | Unsupported and worked around: window function inside an aggregate, `last() OVER`, `corr() OVER`, `TABLESAMPLE`, `WITH RECURSIVE`, named cursors. Cursors and `WITH RECURSIVE` are on `fix/catalog4`. | `fix/finance1` | U1 to U7 | Open |
| L | Documentation says `RIGHT`/`FULL JOIN`, `INTERSECT`/`EXCEPT`, `QUALIFY`, `PIVOT`, `LATERAL`, correlated subqueries and `RANGE` frames are missing; they all work. Real feeds stamp ns but clients see us. Documentation sweep queued. | `fix/finance1` | sections 4 and 10 | Open |
| L | `repl_apply::replay_end_checkpoint_does_not_synced_past_queued_seal_record` failed once under full-suite load (passes alone). Fixed on `fix/flaky-tests2` with a serial lock; review GO. | `fix/flaky-tests2` | gate run | Fixed on fix/flaky-tests2 (Reviewed GO) |
| M | Follow-up from the closed DROP/CREATE power-cut finding: build a purpose-built fsync-frontier-aware durability test and make `verify-data` flag a column set of unequal length. | job 7 follow-up | `docs/review-safety2.md` section 4 | Open |
| L | Follow-up from the closed Raft fatal-stop: consolidate the duplicated `.sidx.tmp`/`.gidx.tmp`/`.parted.tmp` skip lists in `fix/backup3`, `feat/txdml` and `fix/fuzz-sql4`; add `.sql.tmp` to the plan-time list; close the 1 s `core_fatal_cause` poll gap. | open | `docs/review-raft-fatal.md` section 9 | Open |

### 8.2 On unmerged branches

Rows written before 2026-12-16 08:00 may say a fix round is "running": all of those rounds have ended; section 4 has the current state of each branch.

| Sev | Branch | Problem | Status |
|---|---|---|---|
| H | roles | A role with `SELECT` on one column could read other columns through a subquery in the select list (seven variants; PostgreSQL 42501); fixed on `fix/roles4`, re-attacked in round 6. | Fixed on fix/roles6 (In review) |
| M | roles | Open: SQL `PREPARE`/`EXECUTE`, materialized views and cursors with privileges; 100-round race, 300 kill tests and Raft failover during role DDL not rerun. Round-6 fixes (global lock, OWNER TO, view column lists, racing logins) on the branch. | Open |
| H | tiering | `ADD COLUMN` on a moved partition leaves a stale schema and the server refuses to restart; explicit transactions are not covered by the move guard, so a move can poison log replay. | Open |
| M | tiering | Writer fence held for the whole copy, so inserts stall for the whole move; rate limiter floor and raw permission error need fixing. | Open |
| H | own-data | Duplicate primary key on a replicated keyed clustered table with a unique index under 24 sessions plus `SEAL` and DDL; one run poisoned the node (`UpdateCommit layout mismatch`). Review found it reliably reproducible on the fixed branch; the own-data merge did not close it. | Open |
| M | perf round 3 | Memory limits not charged for unique-index builds or dense `SAMPLE BY` buffers; window "already ordered" skip lacks the row-id tiebreak the parallel path has. | Open |
| H | time zones | `date_trunc('millennium')` NULL before 2000; `extract(epoch FROM interval)` uses a 360-day year; `date_part`/`extract` accept combinations PostgreSQL rejects; temporal casts too permissive; `infinity` literals rejected. | Fixed on fix/tz6 (In review) |
| M | time zones | `make_time` missing; SQLSTATE classes; `justify_*` form; `AT TIME ZONE 'localtime'`; boundary timestamps; pgjdbc `getObject()` on interval; untyped parameter inferred as `timestamptz`. | Fixed on fix/tz6 (In review) |
| M | constraints | INSERT without a column list on a generated-column table, retyping a generated expression, `DROP COLUMN ... CASCADE` that empties a table (round 3 fixed these); open: NULL into timestamp (42804), `pg_dump` blocked by `set_config`, named not-null constraints, `getPrimaryKeys`, system columns. | Fixed on fix/constraints3 (In review) |
| H | matviews | After a refresh every `SELECT` on the view failed forever with 40001; fixed on `fix/matviews3` (publish removes only the name, not the live handle). | Fixed on fix/matviews3 (In review) |
| M | matviews | Fixed on `fix/matviews3`: old binary opening a directory with a matview said "table not found" instead of refusing to start; round 1's ten high findings verified fixed. Format version 3 conflicts with `fix/catalog4` (8.1). | Fixed on fix/matviews3 (In review) |
| H | online backup | `BACKUP` failed in 69% of first attempts under mixed load (manifest entries missing from staging); fixed in rounds 2-5. | Fixed on fix/backup4 (In review) |
| H | online backup | After `ALTER ... ADD COLUMN` on a `CLUSTER BY` table every `BACKUP` failed until restart; fixed in rounds 2-5. | Fixed on fix/backup4 (In review) |
| H | online backup | An incremental backup resurrected files deleted between links; only deep verify noticed. | Fixed on fix/backup4 (In review) |
| H | online backup | `BACKUP` inside an explicit transaction shipped staged rows that restore as committed after `ROLLBACK`. | Fixed on fix/backup4 (In review) |
| H | online backup | The WAL archiver froze the active segment at its first copy, so PITR beyond about sequence 152 always refused. | Fixed on fix/backup4 (In review) |
| H | online backup | PITR replayed a foreign timeline's WAL without a lineage check. | Fixed on fix/backup4 (In review) |
| H | online backup | A new Raft cluster bootstrapped from a backup never converged (restored node led and acked writes followers never received); round 4 fixed seeding. | Fixed on fix/backup4 (In review) |
| M | online backup | Open: concurrent backups to one destination can delete a successful one; plain verify trusts CRC32C alone; restored backups report `applied_seq=0`. Round 5 fixed missing-column refusal, coverage accounting, symlink refusal and source-corrupt markers. | Open |
| ? | online backup | Clippy, targeted backup tests and the full suite were not run by the round-2 reviewer; rounds 4-5 ran gates (suite 2,261/0 on run 2), round 5 review still running. | Fixed on fix/backup4 (In review) |
| M | transactional DML | Phase 1 (UPDATE, DELETE, TRUNCATE in explicit transactions, WAL kind 38): 2,000/2,000 scenarios, 200 kill -9 and a 3-node Raft proof. Open: phase 2 DDL, keyed `COPY`, `ON CONFLICT` on keyed disk tables, shadow-commit replication, main merge conflicts; independent review not started. | Fixed on feat/txdml (In review) |
| ? | version gate | Needs independent review. | Fixed on feat/version-gate (In review) |

### 8.3 Decisions waiting for the owner

All items below have Status `Owner decision` unless noted.

- Accept the `stringprep` dependency (roles) - still open.
- `tokio-postgres` as an optional runtime dependency: DECIDED 2026-12-16
  (allowed, stays default-on); removed from this roadmap and logged in
  `ROADMAP-V1-CLOSED.md`.
- `NaN` stored as `NULL` for floats: decided as the documented stored-value choice;
  computed `NaN` results in queries must still be `NaN` (implementation of
  computed NaN in windows remains open in 8.1).
- `NOT VALID` and `VALIDATE CONSTRAINT`, `LONG` to `TEXT` retype,
  timestamp-form point-in-time restore, `WITH RECURSIVE`: unsupported in
  version 1 unless you say otherwise.
- A larger replacement drive for the benchmark server (see 8.5).

### 8.4 Flaky tests

All entries below have Status `Open`; each passes alone and fails occasionally
under heavy load. Decide for each whether it is a real race before release.
Flakes fixed on a branch are in 8.1/8.6.

- `tests/pg_stat_activity.rs::activity_lists_real_sessions_and_backends_can_be_terminated`
- `repl::log::tests::failed_segment_creation_leaves_no_orphan_and_recovers_after_truncate`
- `tests/pg_protocol.rs::fuzz_garbage_connections_do_not_panic_server`
- `drop_recreate_generation_guard`
- `tests/clustered_delete_probe.rs::clustered_mutation_differential_subset`
- `indexes::drop_table_removes_its_indexes` ("Directory not empty" under load)
- `tests/indexes.rs::server_tests::snapshot_carries_index_definitions` ("create snapshot: NotFound"; 22 passes in 26 runs alone)

### 8.5 Not yet tested, and environment risks

Status `Open` for both bullets.

- The round-1 network audit document was truncated at its low-severity section
  in the tree; round 2 rederived those items. Coverage-guided fuzzing ran once
  (`docs/review-wirefuzz2.md`: 497M decoder executions clean, 6.4M parser
  executions before the contained `VACUUM (` panic, now guarded); a rerun
  after that guard is still owed.
- Not run: Raft failover during role DDL; 200 concurrent logins during role DDL;
  SCRAM client spoofing; scalar-versus-vectorised time-zone equality over 10
  million instants; `ENOSPC` and compressed or index bit rot; the online-backup
  proofs in 8.2; performance comparisons on a quiet machine for several
  branches (the laptop was overloaded, so the numbers are noisy).

### 8.6 Found while testing something else (inbox)

Anything noticed in passing, by a worker or by hand, goes here the moment it is
seen, with the date and what was being tested. Triage it into 8.1 or 8.2 once
it has been reproduced.

| Date | Found while | Problem | Sev | Status |
|---|---|---|---|---|
| 2026-12-16 | catalog fix, full suite | `sql_robust_fuzz::seeded_generated_and_mutated_statements` fails its 10 s threshold on an 8-way text-column join, also alone at low load: a slow planner or join path for many symbol joins | M | Open |
| 2026-12-16 | roles review 6 | Code notes: optimistic role-catalog install rollback can chain; `.roles` persist errors are swallowed; the equal-version install guard versus `object_created_record` | M | Open, unreproduced |
| 2026-12-16 | perf review 4 | A delete and seal test (`seal_during_delete_scan_reports_corruption...`) stalled over 7 minutes in a full suite run | M | Open, unexplained |
| 2026-12-16 | transactional DML merge | Background index builds renamed `.sidx.tmp` and `.sql.tmp` files during a snapshot copy and made it fail (about 1 in 6); skipped on `feat/txdml` with a regression test | M | Fixed on feat/txdml (In review) |
| 2026-12-16 | wirefuzz review 2 | `admin snapshot` is advertised in the help but rejected; `SET` accepts any parameter name silently | L | Open |
| 2026-12-16 | clustering walkthrough (code reading) | **A Raft node cannot be caught up by snapshot once the data passes about 256 MiB.** `package_snapshot`/`full_snapshot` pack the whole data directory into one frame and frames are capped at 256 MiB (`MAX_FRAME`); after log purge both `add-node` and follower recovery need that snapshot. Likely fix: stream snapshots from disk in chunks. | H | Open, from code, not reproduced |
| 2026-12-16 | clustering walkthrough (code reading) | **Raft snapshots hold the whole database in RAM.** `build_snapshot` reads every file into one `Vec`, clones it and caches a copy until the next snapshot; a data set larger than free memory could get a node killed. Likely fix: keep the snapshot on disk (same job as the row above). | H | Open, from code, not reproduced, memory use not measured |
| 2026-12-16 | clustering walkthrough (code reading) | The Raft snapshot time limit is openraft's default 200 ms (`install_snapshot_timeout` unset); a follower slower to install looks failed to the leader, which drops and resends. Whether a retry succeeds is unknown. | M | Open, from code, effect unverified |
