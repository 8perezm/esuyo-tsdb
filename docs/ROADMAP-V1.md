# Version 1 roadmap

This is the working plan and progress record for version 1: what version 1
is, what is on `main`, what is built but not merged, what stands between today
and a release, and every open bug. Work deliberately left for later is in
`ROADMAP-V2.md`.

Status as of 2026-12-16 11:30 UTC. **Keep this file current:** update it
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

| # | Job | State (11:30) |
|---|---|---|
| 1 | `COPY` and `INSERT` deadlock on unique tables, and the false duplicate-key error after delete and reseed (`fix/perf5`) | the Raft guard patch from the bisect was wrong: the stress review (17:22, DeepSeek) found duplicate unique keys (3 of 30 rounds) and a group-commit wedge; a better patch (keep the delete guards across the reply wait, drop only the commit guards) is being proven on `fix/perf8` (DeepSeek, 3 h, started 17:27: all eight scenarios x 30 rounds, three Raft test targets, gates, speed); then an independent review by a different model | **19:35: `fix/perf8` done (DeepSeek): both guard fixes plus a second deadlock found and fixed (group commit vs TxAbort apply, also on main), scenarios a-h 30 rounds clean, Raft test targets green 3 times, suites 2198/0 twice, speed within 3%; open: its 600 s probe run 2 died with `raft fatal on write (channel closed)` (cause unknown). Independent review by Hy4 (`review/perf8`) running, decides the merge.** **20:55: independent review (Hy4) = GO for `fix/perf8` (guard order proven, no cycle; scenarios a-h clean, f 100 rounds; suite 2,228 passed; speed no regression; the 600 s Raft write error is PRE-EXISTING on main, not caused by the patch). Gates on the integration tree running (`8e0546e`); merge to main after they pass.** **21:20: MERGED to main and pushed (`45ba08a`): `fix/perf8`. Gates on the merged tree: fmt, clippy clean; full suite 2,228 passed 0 failed; chaos seeds 61/62 standalone and Raft 0 failures; real psycopg standalone and Raft all pass. Job 1 done except the permanent Raft failed-stop (`fix/raft-fatal` running).**
| 2 | One safe checkpoint: merge the durability fixes with the single-row `INSERT` speed fixes (`integ/safety1`), run the power-cut and bit-rot harnesses | DONE: MERGED TO `main` 2026-12-16 17:22 (`eac19b1`, pushed). Includes the boot-failure-after-power-cut fix, crash-atomic `DROP TABLE`, chunked `DELETE` recovery, `verify-data` hardening, finance fixes. Gates: fmt, clippy, full suite 2,203 passed with 2 checkpoint-test flakes (rerun 8 of 8 lib runs green, reviewer's two full suites 2,205/0), chaos seeds 61 and 62 standalone and Raft, real psycopg standalone and Raft all rc 0. Open follow-ups: the `DROP` power-cut torn-column finding and the checkpoint test flake (section 8) |
| 3 | Independent review of the network hardening (`fix/wirefuzz2` to `fix/wirefuzz5`) | round 6 review (DeepSeek, 20:20): **NO-GO** for `fix/wirefuzz5`. HIGH: an immediate refusal (53300) after the password check tells the attacker the guess was wrong, so guessing still runs at 1,100 to 5,400 per second (6,167 per second spraying 1,000 usernames); HIGH: sleeping failures use `max_connections` permits, so 20 source addresses lock out every correct login (0 of 36 succeeded); MEDIUM: integer halving 1/2=0 defeats the success-reset fix, replication throttle keyed on a rotatable unauthenticated node id; LOW: env value truncation; intermittent hang (1 of 3) in `pg_protocol::pgwire_binary_copy_date_and_interval`. Good: correct logins 2 to 3 ms, no enumeration oracle, suite 2,239 passed, speed within 3% of main. Fix round 6 (`fix/wirefuzz6`, DeepSeek, 2 h) launching: parked failures hold no connection permit and no thread, queue horizon instead of immediate refusal, separate global caps, replication keyed on source address, real halving, clamped env, root-cause the hang | **22:10: fix round 6 done (`fix/wirefuzz6`, DeepSeek): failures are parked (no immediate refusal), parked budgets separate from `max_connections` (correct logins 36/36 and 30/30 while 20 attacker addresses fill their budget), answers bounded to 10 burst + 20 per second per username (21 in 1 s from 100 addresses), no enumeration oracle, suites twice clean, speed +1.9%/+1.7%, the `pg_protocol` hang was a TEST bug (fixed, 200/200 + 4x50). **OWNER DECISION NEEDED: an early-disconnect oracle remains (any design that never delays a correct password leaks that a guess failed by the absence of an immediate success; an attacker who drops the connection early can test about 160 guesses per second per 64 connections).** Independent review (Hy4, `review/wirefuzz7`) launching.** **22:55: independent review of round 6 (Hy4, `review/wirefuzz7`): GO CONDITIONAL on the owner accepting the early-disconnect oracle: verified wrong guesses run at about 3,000 per second on loopback (385/s with 8 connections; 2.9k/s with 64; 3.7k/s with 512), sustained about 447/s once the 13,412-socket ceiling fills; an 8-character lowercase password falls in about 806 days, a 12-character random one never; a dictionary of 10 million common passwords in about an hour. All other round-6 checks clean, suite 2,262 passed, speed within 3%. Design doc must say the 20/s limit is an answer bound, not a guess bound.** **OWNER DECISION 22:58: option A accepted (document the early-disconnect guessing limit, no pre-verification counting); NO allowlist documentation; role password policy YES: at least 12 characters, letters, at least one digit and one symbol, on CREATE ROLE and password change (tracked in job 7 with the roles branch, not yet enforced). Docs updated on `fix/wirefuzz6`; gates on the integration tree (`ce6776f`) running, then merge.** **MERGED to main 2026-12-16 23:35 (`a82d0e2`, pushed): `fix/wirefuzz6` after Hy4 review GO; gates on the merged tree: fmt and clippy clean; full suite 2,261 passed, 1 flaky failure not caused by the branch (see section 8); chaos seeds 61/62 standalone and Raft 0 failures; real psycopg standalone and Raft pass. Accepted by the owner: early-disconnect guessing limit (documented); role password policy comes with the roles branch.**
| 4 | Independent review of the differential-fuzz fixes (`fix/fuzz-sql`) | reviewed 12:30: do not merge yet; fix round 3 queued (NaN variance, window speed) |
| 5 | Independent review of the online backup fixes (`fix/backup2`) | reviewed 17:42: DO NOT MERGE. Round 2 genuinely fixed HIGH-1 to HIGH-6, MED-1 to MED-3, LOW-2, LOW-3 (30 of 30 backups under load, point-in-time recovery 223 of 224 exact, tamper caught). Still broken: a new Raft cluster bootstrapped from a backup elects no leader (HIGH-7); restoring a follower backup into a new follower or live node freezes (regression); a corrupt column file is backed up silently and passes `verify --deep`. Fix round 3 running on `fix/backup3` (Ember, 3 h, started 17:55; `main` merged in) | **20:50: fix round 4 done (`fix/backup3`, Ember, head `5bf0803`): Raft bootstrap from backup fixed (10/10 rounds), follower restore regression fixed (WAL floor), corrupt source columns detected via checksums and refused unless `ALLOW CORRUPT`, snapshot tmp-index skip, optional `pg-client` feature. One clean full suite; later runs fail only on the known `replay_end_checkpoint` flake. Independent review (DeepSeek, `review/backup4`) launching.** **22:00: round 4 independent review (DeepSeek) = NO-GO for `fix/backup3`: HIGH online backup silently ships a missing column file (restored server then fails), HIGH checksum pass makes offline backup 3.5x slower (81.9 s vs 23.4 s on 5 GiB); MED online CLI hides the server's error, prefix-only checksum check under-reports stale tails. Confirmed fixed: Raft seeding 30/30 rounds, follower regression, 200/200 online backups under load with no false refusal. Fix round 5 `fix/backup4` (Ember) launching.** **00:40: fix round 5 (`fix/backup4`, Ember) done: missing/zero column files refused at capture (no false refusals in 400 churn rounds), offline backup 0.64x main (was 3.5x slower), online 99-106 s; suites 2,261/0 on run 2 (run 1 one timing flake `stalled_stream_statement_timeout_frees_blocking_thread`, to be checked in review). Independent review round 5 (Hy4, `review/backup5`, 2.5 h) running.**
| 6 | Gate and merge to `main` everything that passed 1 to 5 | in progress: `fix/owndata2` merged 08:10, durability + finance + power-loss fix (`fix/safety2`) merged 17:22; waiting for review verdicts on perf (`review/perf7`), network (`review/wirefuzz5`), fuzz-sql (`review/fuzz-sql4`), backup (`review/backup3`) |
| 7 | Review of transactional `UPDATE` and `DELETE` (`feat/txdml`); reviews of constraints, real-client catalog and roles fixes | queued | **Includes (owner decision 2026-12-16): role password policy: at least 12 characters, letters, at least one digit and one symbol, enforced on CREATE ROLE and password change (and a startup warning for a weak configured password).**
| 8 | Raft torn-WAL heal and a proven wedge fix (cluster mode) | queued, not needed for a single node |
| 9 | Safe-use guide (`docs/SAFE-USE.md`) and a long soak of `main` | queued |
| 10 | Materialized views, time zones, rolling upgrades, cluster speed, tiering | queued, nice to have for the first try |
| 11 | Split every Rust file over 4,000 lines into modules (soft limit about 2,000 lines; start with `src/sql/exec.rs`, 49,149 lines); pure moves, proven by identical suite, PostgreSQL diff and speed; then a size check in the gates. Owner decided scope and limit 2026-12-16; timing is the orchestrator's. | NOT STARTED on purpose: starting would make every open branch touching `exec.rs` conflict. Start when the safe-to-use branches are merged and few remain open; tell the owner first | **Owner decision 19:40: merge the open feature branches (`feat/txdml`, `fix/matviews3`, `fix/constraints3`, `fix/catalog4`, `fix/tiering2`, roles) into main FIRST, then split; do not park and rebase them. So job 7 (review, prove and merge those branches) comes before this job.**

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

Nothing is removed from section 8: this table only groups it. A batch is one
branch from `main`, one author, one independent review, one gate. Every bug in
a batch gets its own commit and its own test that fails on `main` and passes on
the branch; the reviewer checks that for each one. High-severity items keep a
dedicated lead place in their batch and are never squeezed. A batch is closed
only when every item is fixed, or moved to "decision" with the reason.

| Batch | Type | Items (short names; details in section 8) | Status |
|---|---|---|---|
| A | Raft cluster resilience (cluster mode) | permanent failed-stop after `raft fatal on write (channel closed)` (in progress, `fix/raft-fatal`); power-loss non-convergence (4 to 9 of 30 cuts); torn-WAL follower failed-stop; snapshot over about 256 MiB cannot catch a node up; snapshots held whole in RAM; snapshot time limit 200 ms; other paths holding the commit lock across a Raft proposal (`CREATE INDEX`, some `ALTER`/`DROP`); `40001` DDL timeouts under multi-cluster load; soak verdict after the wedge fix; `DROP`/`CREATE` power-cut torn column set | A1 running (`fix/raft-fatal`); rest queued, Ember first, DeepSeek for the hardest from 10:00 UTC |
| B | SQL correctness against PostgreSQL | window frame/`EXCLUDE` boundaries (0.6%); float underflow error; 48 of 2,500 expression differences; time zone and `date_trunc` items; SQLSTATE classes; catalog column type OIDs; `ON CONFLICT` and secondary unique indexes; `INSERT ... SELECT` racing DDL; generated columns; unsupported finance idioms (`count(DISTINCT)` kernel, `first/last/corr OVER`, window inside aggregate, `TABLESAMPLE`); the documentation of unsupported joins and clauses | queued (the fuzz branch `fix/fuzz-sql6` and `fix/tz6` carry part of it) |
| C | Security and limits hardening | `SCRAM` salt oracle; `VACUUM` plus newline plus `(` parse panic; `SET` accepts unknown parameter names; `esuyo_query_memory_limit = 0` bypass; `VALUES` memory estimates and the 16 GiB default; memory charges for unique-index builds and `SAMPLE BY` buffers; `pg_backend_pid()` mismatch; `admin snapshot` advertised but rejected; client disconnect does not cancel a backup; role password policy (owner decision, 12 characters with letters, a digit and a symbol) | queued |
| D | Performance regressions | single-row `INSERT` rate under read load; integer times decimal literal 106 times slower than float; `executemany` 4.4% slower; tiering writer fence stalls inserts for a whole move; window and GROUP BY float vs `main` (in `fix/fuzz-sql6`) | queued |
| E | Flaky and slow tests, test infrastructure | `replay_end_checkpoint_does_not_synced_past_queued_seal_record`; `snapshot_carries_index_definitions`; `mem_insert_during_scan_survives` (`PAUSE_BUSY`); checkpoint certify and bit-rot tests; `sql_robust_fuzz` 10 s threshold; `seal_during_delete_scan_reports_corruption` stall; `pg_protocol` binary time under load; merge about 190 test binaries into about 10 (owner decision pending on the disk question) | queued: test-only changes, lowest risk, good first batch |
| F | Already fixed on a branch, waiting for review or merge (merge work, not bug work) | `fix/fuzz-sql6`, `fix/backup4`, `fix/wirefuzz6`; reviews and merges of `feat/txdml`, `fix/constraints3`, `fix/catalog4`, `fix/roles6`, `fix/matviews3`, `fix/tiering2`, `fix/tz6`, version gate (job 7 and job 10) | in the job table |
| G | Owner decisions, not work | `NUMERIC 'NaN'`; `tokio-postgres` default; `stringprep`; format version 3 vs 4; test binary merge vs bigger disk; memory-limit privilege | to ask when relevant |

Order: E first (test-only, fast, makes every later gate less noisy), then C
and B in parallel (different files), then D, with A running next to them
because it is the one that decides cluster safety. Batches that touch
`src/sql/exec.rs` run before the file split (job 11), as the owner decided.

## 8. Open bugs and findings

Everything known and not yet fixed, so nothing is forgotten. Severity: H =
wrong answer, data loss, crash or security hole; M = wrong behaviour with a
workaround or a narrow trigger; L = cosmetic or rare. Add new findings here as
they appear and move them out when the fix merges. The evidence for each lives
in the named document on its branch.

### 8.1 On `main` today

| Sev | Problem | Fix | Evidence |
|---|---|---|---|
| H | A Raft node stops answering under sustained mixed load: alive, no log error, connections accepted but never answered, restart cures it. Reproduced on two nodes. Probable cause (from code, no live thread dump): a keyed `INSERT` holds the table commit lock across the Raft wait while applying a seal needs the same lock. Fix written and tested by a fault-injection test; independent review plus a 2.5-hour soak running. | `fix/raft-wedge` | `docs/soak3.md` finding 1 |
| M | Other paths still hold the table commit lock across a Raft proposal (`CREATE INDEX`, some `ALTER` and `DROP` paths): the same kind of lock cycle may be possible. The review audits them. | `review/wedge` | wedge fix report |
| H | A 1,000-term `UNION ALL` overflows the stack and aborts the whole server process. | fixed on `fix/wirefuzz` (limit 128 set legs, `54001`); under review | `docs/review-wirefuzz.md` H-1 |
| H | A `VALUES` list of about 30,000 rows used as a table (`SELECT * FROM (VALUES ...)`, also in a CTE, a `UNION` operand, `INSERT ... SELECT` and through the gateway) overflows the stack and aborts the server (20,000 rows is fine). The fix for the `UNION` case counted `UNION` keywords, but a `VALUES` list is planned as a left-deep chain with no cap. `INSERT ... VALUES` is unaffected (100,000 rows fine). | fixed in `fix/wirefuzz2` (VALUES is one flat plan node, 1,000,000-row cap); wire-level probes not rerun | `docs/review-wirefuzz2.md` H2-1 |
| L | `NUMERIC 'NaN'` gives error 22003 and is undocumented (PostgreSQL has NaN); decide: document as a deviation or implement. | open, owner decision | `docs/review-owndata3.md` F1 |
| - | Own-data fix (`fix/owndata2`) independently reviewed: root cause confirmed, full suite 2176 passed. Ready for the gate; second suite run, kill -9, Raft and speed comparison were not done. | review/owndata3 | review-owndata3 |
| H | Deadlock: concurrent `COPY` and multi-row `INSERT` (also concurrent `INSERT ... ON CONFLICT DO UPDATE`) into a unique-key table wedges the server; all writer threads wait and never recover (36 hangs in 243 race rounds; found in `fix/perf4`'s new verify-under-commit path, lock-order cycle inferred, not proven). `UPDATE` racing `COPY` hung 4 of 4 under load. | fix in `fix/perf5`: one lock order (table guards before barrier and repl lock) in every COPY commit path; new regression test passes; harness rerun, clippy and full suite NOT run; small Raft window remains (INSERT unique check between log assignment and apply can miss COPY keys) | `docs/review-perf4.md` HIGH-1 |
| H | After insert, delete, delete-all and reseed of a unique key table, a different legitimate insert of the old key falsely fails with 23505 (stale unique-index tail; predates perf4). | root cause found: `IndexCache::with_entries` pure-append fast path (`src/sql/indexes.rs` ~1119) trusts cached prefix entries after delete-all and reseed; fix not written | `docs/review-perf4.md` HIGH-2 |
| M | `SET esuyo_query_memory_limit='0'` does not disable the SELECT-side memory guard; `DO UPDATE` duplicate pre-check differs from PostgreSQL for multi-row same-key with a false-then-true `WHERE`; perf4 single-row INSERT about 20% and `SAMPLE BY` about 39% slower than perf3 (n=2); a delete/seal gate test stalled over 7 minutes (unresolved). | open | review-perf4 |
| H | The Raft wedge is NOT fixed by `fix/raft-wedge`: a 160-minute soak logged 212 `runtime stalled` events across three nodes (all tasks waiting on a futex) and every quiesced checkpoint failed, so no cross-node verdict. `CREATE INDEX` holds the commit lock across the Raft wait and `INSERT ... ON CONFLICT` across record capture. Pre-fix repro was not reproducible under load (no stack dump tool on the shared hosts). | `fix/wedge2`: commit lock now released across the Raft wait in `CREATE INDEX` and `INSERT ... ON CONFLICT`; UNPROVEN: the worker's own two Raft churn tests failed (leader change / unknown outcome, cause not found) and were removed, no full suite, no soak | `docs/review-wedge.md` |
| H | The wedge-fix commit does not compile under the test build (`src/rt_watchdog.rs:111`, backtrace type) and fails `cargo fmt`: no Rust test ever ran against it, including its own regression test. | fixed in `fix/wedge2` (watchdog compile fix + fmt; clippy clean; its two unit tests pass) | `docs/review-wedge.md` |
| M | `sql_robust_fuzz::seeded_generated_and_mutated_statements` fails the 10 s threshold on an 8-way SYMBOL join (also in isolation); present before the catalog changes. | open | catalog fix log |
| M | `DISK_FORMAT_VERSION` 3 is claimed by both `fix/matviews3` and `fix/catalog4` (bool NULL storage); the second to merge must take version 4 and the upgrade test and marker texts updated. | open | queue |
| M | Transactional DML (`feat/txdml`) merged with current main and green (2 full suites), but its proofs against PostgreSQL (2,000 scenarios), kill -9 and 3-node Raft were not re-run after the merge and it has had no independent review. Not supported inside a transaction: keyed-table `COPY`, `INSERT ... ON CONFLICT` on keyed disk tables, replication of the in-memory shadow commit. | `feat/txdml` | `docs/merge-txdml.md` |
| M | Network fix round 2 left open: the 256 MiB frame budget can still be held by four stalled 64 MiB frames (idle timeout default is off, M2-2); the gateway and replication handshakes still use the check-then-record throttle (parallel burst bypass); SQL parser fuzzing after the `VACUUM (` fix was not rerun; `update_concurrency::concurrent_delete_sees_fully_applied_update` failed once in the full suite (suspected load flake, not rerun). | `fix/wirefuzz2` | worker report |
| M | Online backup fix round 2 (`fix/backup2`) addresses all 7 high findings, 3 medium and low 2 and 3, full suite green twice, but has had no independent re-review; harness repros (backup under load, PITR boundary sweep, new Raft node from a backup) and the speed comparison were not rerun. Known limit: a client disconnect does not cancel a running server-side backup. Decision pending: `tokio-postgres` as an optional runtime dependency of the `server` feature. | `fix/backup2` | worker report |
| H | `fix/durability` round 2: the reported single-row INSERT slowdown was mostly a measurement error (dev build against release build). Release against release: standalone -1%, 3-node Raft -2.6%. Still open (inherent to follower fsync): one-replica synchronous client 3,543 to 2,413 rows/s (-32%), 8 sessions with one replica 10,393 to 5,133 (-51%); follower frame coalescing designed, not written. | `fix/durability` | `docs/durability-perf.md` |
| H | Raft node fail-stops after a torn WAL (`Append start_row=200 ahead of current rows=150`): root cause found (rows below the synced floor are skipped at replay, leaving the state machine with gaps and the leader never backtracks). The designed heal (truncate the partition to the append's start row and reset applied/synced below it) is documented, not implemented. | `fix/durability` | `docs/durability-perf.md` section 4 |
| M | Differential fuzzing fix round (`fix/fuzz-sql`): all 7 high wrong answers and most medium/low fixed; mismatches against PostgreSQL in 450 seeds fell from 2,396 to 745 (class A), 2,376 to 212 (B), 635 to 0 (C), 937 to 23 (D); suite green twice (2,184). Open: a computed NaN inside a window result becomes NULL (about 637 cases, the main remaining class), date overflow range, Unicode `upper`/`lower`, `real` widening, last-digit float text, `sum(float)` overflow, `WINDOW`-clause `EXCLUDE`, fractional frame offsets; speed comparison and independent review not done; generator does not yet cover `FILL`, `WINDOW JOIN`, `LATEST ON`, sealed join partners or asyncpg/pgjdbc binary clients. | `fix/fuzz-sql` | `docs/fuzz-sql.md` section 8 |
| M | Constraints round 3 (`fix/constraints3`): fixed INSERT without a column list on tables with generated columns, `ALTER TYPE` of a column used by a generated expression (now refused), and `DROP COLUMN` that empties the table (refused); flaky protocol fuzz test fixed. Open: F6 to F10 (low and coordination items), storing NULL in the designated timestamp column stays refused (deliberate deviation from PostgreSQL), `catalog_reports_constraints_defaults_and_generated_columns` is a flake (global OID-keyed map in `src/sql/catalog_meta.rs`), no clean back-to-back full suite (other workers deleted its test executables mid-run), no speed comparison. | `fix/constraints3` | `docs/review-constraints3.md` |
| H | Roles round 6 (`review/roles6`, built on `fix/roles4`): a column alias rename in a `FROM` clause could disguise an ungranted column as a granted one (fixed by attributing privileges to physical columns); `ARRAY(SELECT ...)` over user tables skipped privilege checks (fixed); `pg_stat_statements` was readable by any login (now superuser only); `ALTER ROLE SET/RESET` was accepted for any role (now self, superuser or role admin). After the fixes the 94-probe attack run shows 0 security findings and the 3,230-probe matrix shows 8 non-escalation divergences; full suite 2,208 passed. The fixes were written by the reviewer, so they need one more independent look. Open: any login may create objects in the public schema (single-schema model), 100-round race, 300x kill -9 during role DDL, Raft failover during role DDL, SCRAM wire spoofing, speed comparison; code notes: optimistic-install rollback chaining, swallowed `.roles` persist errors, equal-version install guard. | `review/roles6` | `docs/review-roles6.md` |
| - | MERGED to main 2026-12-16 08:10: `fix/owndata2` (vacuum checksum root cause, keyed `TRUNCATE`, numeric fixes). Gates: fmt, clippy, full suite 2,176 passed, 2 chaos seeds standalone and 2 Raft, real-client checks through the gateway standalone and Raft. All other branches in this section are NOT merged. | main | gate log |
| M | Network hardening round 3 blockers (`review/wirefuzz3`): frame-budget starvation by stalled frames with the default idle timeout off (B1); 1M-row `VALUES` memory 1.5 to 3.4 GB and a rejected 1,000,001-row statement allocates it before refusing, needs a per-statement memory budget (B2); replication handshake parallel bypass, 40 wrong proofs in 1 s (low). | `fix/wirefuzz3` (running) | `docs/review-wirefuzz3.md` |
| H | `stddev` and `variance` over input containing NaN return a finite number instead of NaN (fix round 2's variance clamp). | `fix/fuzz-sql3` | `docs/review-fuzz-sql2.md` F2 |
| H | A computed NaN inside a window result (moving averages and similar, about 625 cases in 750 seeds) is stored as NULL: the owner rule is that computed NaN must stay NaN. | open, design decision on the float column sentinel | review-fuzz-sql2 |
| M | A window query is 15 to 21% slower than the old release (probably the compensated-sum and NaN tracking added by the fix round); `EXCLUDE NO OTHERS` written inline gives 42601; variance overflow returns NaN instead of 22003; `SAMPLE BY` on `timestamptz` loses its type and zone; `-0` sign text; also residuals: real widening (67 cases), Unicode upper/lower (45), date overflow (197), eager `CASE` branches (6). | `fix/fuzz-sql3` for the first four | review-fuzz-sql2 F1 F3 F4 F5 |
| H | Raft torn-WAL recovery: after a power cut, 8 to 9 of 30 cuts in `raft_powerloss.py` do not converge. A heal for the torn tail (truncate, reset watermark) fixed phantom rows but one node still resumed as leader with the SHORTEST log while followers held an extra uncommitted entry: a deeper resume and election problem. The heal was removed again. Single node power loss is proven (542 cuts, 0 failures). Cluster mode only. | open (job 8) | `docs/merge-safety1.md`, `docs/durability-perf.md` section 4 |
| H | On `fix/perf5` three Raft test targets fail: `tests/raft_cluster.rs` 10 of 65 (for example `raft_copy_commit_durable_survives_leader_kill`, deterministic 10.16 s timeout), `replica_consistency::raft_three_node_convergence_through_failover`, `transactions_repl::raft_cluster_converges_on_committed_block_only`; all `E40001 outcome unknown: write timed out after 10s`. Unknown whether caused by the COPY commit lock-order change (guards released between log assignment and state-machine apply) or older. | FIXED on `fix/perf5` 14:30 (patch from `review/raft-bisect`; cause: commit guard held across the reply wait while the apply needs it); review running in `review/perf6` | worker report, `docs/raft-bisect.md` |
| M | `fix/perf5` does not merge cleanly with `main` after the own-data merge (2 conflict hunks in `src/sql/exec.rs`). | resolved 14:30 (merged main, 2 hunks) | merge-tree |
| H | **Power-loss recovery can refuse to boot on a single node** (`esuyo-server: cannot open data dir: replication log gap: Append to "t2" ... start_row=3 ahead of current rows=0`, rc 1): 11 of 800 simulated power cuts on seeds the author did not use, 4 of 204 on the author's own seed, 1 of 300 on the old release (so it is on `main` today). The persisted watermark and checksum sidecar certify a prefix (applied_seq=synced_seq=53, sidecar length 0) while the column files are empty and the WAL holds appends above it. No acknowledged data is lost (it stays in the WAL) but the database is unavailable until an operator intervenes. The author's claimed 204 of 204 was not reproducible. | FIXED 15:55 on `fix/safety2`, awaiting independent review | `docs/review-safety1.md` F-R1 |
| M | `esuyo-server admin verify-data` reports corrupt=0 on the unbootable directory above (it trusts the sidecar's recorded length 0). | FIXED 15:55 on `fix/safety2` (reports columns behind WAL, rc 1), awaiting review | review-safety1 |
| L | Durability + finance merge: `executemany` 50k about 4.4% slower than the old release (2 of 3 pairs over 3%); the single-row insert is flat. | `fix/safety2` (if time) | review-safety1 F-R2 |
| M | Within the 1,000,000-row cap a `VALUES` query still materialises about 2.9 GB (per-row charge estimate is far below the real 3 kB per row; default per-query budget is half the RAM). Several concurrent large `VALUES` queries can exhaust memory on a small host. Options: realistic charge, lower cap, streaming. | open | `fix/wirefuzz3` report |
| M | Second full-suite run of `fix/wirefuzz3` timed out: the `pg_protocol` test binary ran over 33 minutes under heavy shared load (0 failures up to the cutoff; suspect test passes alone in 0.02 s; first full run 2,179 passed). Treat as a possible hang until the verification review has run it twice. | `review/wirefuzz4` | wirefuzz3 report |
| H | `fix/fuzz-sql5` independent review 21:37 (Hy4): **NO-GO as is.** Merge blocker: float division by zero now raises 22012 on every gathered row before WHERE is applied (`SELECT a/b FROM p WHERE id=1` errors if another row has b=0; main and PostgreSQL return the value; `WHERE b<>0` guard also errors). Also real vs main: GROUP BY float +12.6%, window +8.4%; 1,426 signed-zero GROUP BY/DISTINCT mismatches vs PostgreSQL that main did not have. Speed blockers of round 4 are fixed (filter +2.1%, COUNT +2.4%); suite 2,241 passed. Fix round 6 on `fix/fuzz-sql6` (Ember, 2.5 h, main with perf8 merged in cleanly): lazy division error (or fall back to main's behaviour), speed, signed zero | `fix/fuzz-sql6` | `docs/review-fuzz-sql5.md` | **23:10: fix round 7 done (`fix/fuzz-sql6`, Ember): division by zero raises only for rows that execute; signed zero fixed; GROUP BY float +1% vs main; 20,000-query branch-only mismatches 0; suite clean on the second run. Open: window trailing average +7% vs main (cause not found, perf blocked on the laptop). Independent review (Hy4, `review/fuzz-sql6`, 2 h) running.**
| M | 48 of 2,500 compared expressions still differ from PostgreSQL 18.7 after the fuzz round 3 fixes (mostly 1-ulp text differences, 4 overflow cases where PostgreSQL gives 22003 and esuyo returns a finite number, some window precision cases); typed window `STDDEV_SAMP` / `mdev` kernels use shifted prefix sums that diverge on huge frames; quoted window names are not covered by the `EXCLUDE` rewrite. | open | fuzz-sql3 report |
| M | Flaky tests found by the fuzz review: `repl_apply::replay_end_checkpoint_does_not_synced_past_queued_seal_record` (test race with an auto-seal job: fixed deterministic on `fix/fuzz-sql4`) and `indexes::server_tests::snapshot_carries_index_definitions` (real product bug: derived index sidecar temp files `.sidx.tmp`/`.gidx.tmp` vanished during `create_snapshot`; fixed in `src/repl/snapshot.rs`). | FIXED 16:52 on `fix/fuzz-sql4`, in review | review-fuzz-sql3 |
| H | **Login throttle regression** on `fix/wirefuzz3` (not on `main`): `AuthThrottle::reserve_for` queues correct-password logins behind wrong ones (legitimate login 90 s+ after a burst of 40 wrong ones; per-user delay accumulates so a remote attacker can lock out a named user from any IP; causes the `pg_protocol::concurrent_clients` hang). | FIXED 16:38 on `fix/wirefuzz4`, in review `review/wirefuzz5` | `docs/review-wirefuzz4.md` |
| M | A 1,000,000-row `VALUES` allocates 3.3 GB of parser memory before refusal even with a 1 MiB query limit (AST uncharged); the default per-query budget is half of RAM. | FIXED 16:38 on `fix/wirefuzz4` (1 MiB budget: 138 MB), in review | review-wirefuzz4 |
| H | Chunked DELETE after `kill -9`: `.repl_state` could persist `applied_seq` at the delete marker while `synced_seq` was at the last chunk, so replay started at the marker with no staged `DeleteBegin` and failed with `LogGap` (database refused to boot). Fixed on `fix/safety2` (staging pinned through the marker checkpoint; legacy directories recover by rebuilding staging from the WAL). Found by the fix worker, not yet independently reviewed. | `fix/safety2` | safety2 report |
| M | Raft power loss: 9 of 30 cuts end without the three nodes converging within 45 s (the unfixed base binary: 8 of 30). Cluster mode only; deeper election/resume issue, not yet investigated. | open (job 8) | safety2 report |
| M | Any client can run `SET esuyo_query_memory_limit = 0` and disable an operator-set per-query memory limit; there is no role or privilege check on that setting on this branch. Owner decision needed: gate it for non-superusers (roles are on `fix/roles6`, not on `main`). | open (decision) | review-perf6 |
| L | Full suite flaky under default parallelism: `mem_insert_during_scan_survives` collides with a sibling test through the process-global `PAUSE_BUSY` delete pause hook (passes alone). | `review/perf7` | review-perf6 |
| M | Raft DDL and writes sometimes fail with `40001 write timed out after 4s; outcome unknown` under concurrent multi-cluster load; not attributed to a commit; being measured on one quiet cluster against `main` and the old release. | `review/perf7` | review-perf6 |
| M | After the login throttle redesign (`fix/wirefuzz4`) a distributed brute-force attack against ONE username from many source addresses is no longer slowed (the global per-username delay was removed to stop remote lockouts). To be measured and judged by the round 5 review; a sound fix is a delay on the failure response only, never on a correct credential. | `review/wirefuzz5` | wirefuzz4 report |
| L | Single 1,000,000-row `VALUES` queries still peak 3.3 to 3.8 GB RSS by design; `INSERT ... VALUES` literals bypass the parser memory budget. | open | wirefuzz4 report |
| H | **Unexplained torn column set after a power cut in a fast `DROP`/`CREATE` churn**: the reviewer's own power-cut harness (not the standard one) leaves a directory that boots but `SELECT` fails with `corrupt column file: column "ts" has 0 rows but earlier columns have 20` while `admin verify-data` says rc 0 (952 and 934 failure lines in 50 cuts). The same harness fails identically on the old binary, so it is not a regression of `fix/safety2`; the reviewer attributes it to its harness's wall-clock ack model, but that is not proven. Needs a purpose-built `DROP`/`CREATE` durability test that tracks the fsync frontier, and `verify-data` should flag a column set of unequal length. | job 7 follow-up (not yet assigned) | `docs/review-safety2.md` finding 3 |
| M | Raft power loss on the fixed binary: 4 of 30 cuts did not converge (nodes hold consistent prefixes of the same rows); the old binary 8 of 30. Cluster mode only. | open (job 8) | review-safety2 |
| L | Flaky lib tests seen once in the integration gate (16:58) of `fix/safety2` merged into `main`: `repl::apply::tests::checkpoint_worker_certifies_only_sampled_prefix` ("checkpoint worker must sample then park at the hook: Timeout") and `checkpointed_bit_rot_detected_by_verify_table_and_reopen` (`CorruptColumnFile` at open), both in the same run; 8 of 8 further full lib runs under load 29 and 5 isolated runs each passed, and the reviewer's two full suites were green. Both use the process-global checkpoint hook, so a collision between tests is the likely cause; needs a test-only lock. | open (job 7, flaky tests) | integration gate log |
| H | **Duplicate unique keys on a Raft cluster** when the delete guard was dropped before the commit applied (`fix/perf5` as of the bisect patch; NOT on `main`): a concurrent `INSERT`/`COPY` passed its uniqueness check against the pre-apply state and appended duplicates (3 of 30 rounds, 50 duplicate keys). Fixed in the proposed patch (`docs/perf7-fix.patch`), being proven on `fix/perf8`. | `fix/perf8` | `docs/review-perf7.md` |
| H | Group commit on Raft wedged (`40001`, `leader state machine lagging`) with the early guard drop; same mixed-load wedge as the old release; `main` is clean (4,421 operations, 0 errors in 20 s). | `fix/perf8` | review-perf7 |
| M | Scenario c: four concurrent explicit transactions updating the same row all commit; final value not yet classified as PostgreSQL READ COMMITTED behaviour or a lost update. | `fix/perf8` | review-perf7 |
| H | **Backup**: a new Raft cluster bootstrapped from an online backup never elects a leader (node 21 applied_seq 60, nodes 22 and 23 at 0, no leader after 45 s); a documented-runbook case that must work. | `fix/backup3` | `docs/review-backup3.md` |
| H | **Backup regression vs round 1**: restoring a follower backup into a new follower or onto a live cluster node freezes at the backup's seq (`wal_last_seq=0`) and never receives the leader's tail; suspected cause is seeding `.repl_state` at `wal_seq` (MED-3 fix). | `fix/backup3` | review-backup3 |
| M | **Backup copies damage silently**: a backup of a tree with a truncated or zeroed column file succeeds and `verify --deep` passes, because the manifest CRCs come from the damaged source; the `.checksums` sidecars are not checked while copying. | `fix/backup3` | review-backup3 |
| M | `tokio-postgres` is a default-on runtime dependency of the backup feature (owner decision pending: accept it or make it optional). | open (decision) | review-backup3 | **DECIDED by the owner 2026-12-16 23:50: `tokio-postgres` is allowed (stays default-on). Closed.**
| L | Client disconnect does not cancel a server-side backup (acknowledged limitation in the design doc). | open | review-backup3 |
| M | Window frame/`EXCLUDE` boundary semantics differ from PostgreSQL in about 0.6% of random combinations (49 of 8,200; present on `main` too): `GROUPS BETWEEN 3 PRECEDING AND CURRENT ROW` average, `ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW` max gives a value where PostgreSQL gives NULL, `EXCLUDE TIES` with `FOLLOWING` bounds max. `corr` and `covar` as window aggregates are unsupported. | open (job 10) | `docs/review-fuzz-sql4.md` |
| L | One new last-ulp text difference (class D) on the fuzz branch that is clean on `main`. | `fix/fuzz-sql5` | review-fuzz-sql4 |
| M | **Distributed brute force**: after the throttle redesign on `fix/wirefuzz4` one account can be guessed at 4,377 per second from 100 source addresses (single address: 120 per second at the accelerated test setting; `fix/wirefuzz3`: 17.7 per second). Sound fix: a global per-username failure counter whose delay applies only to the failure response, never to a correct password. | `fix/wirefuzz5` | `docs/review-wirefuzz5.md` F1 |
| L | A successful login by any valid account resets the whole per-address failure counter (30 s delay becomes 2 s per guess against another account from the same address); the failure table is bounded by a one-hour TTL but has no hard cap (100,000 keys held 42 MB). | `fix/wirefuzz5` | review-wirefuzz5 F2, F3 |
| L | On a 16 GiB host the new default per-query budget (RAM/8 = 2 GiB) refuses a 1,000,000-row `VALUES` query that works on a large host; document in `docs/MEMORY.md`. | `fix/wirefuzz5` | review-wirefuzz5 |
| L | Whole-file line-ending churn: round 3 of the fuzz branch converted `src/sql/mod.rs` from LF to CRLF, which makes every later merge conflict on every line. Rule for workers: keep each file's existing line ending (check `git show main:<file> | grep -c $'\r$'`). Check all branches before merging (`git diff --stat` huge with `--ignore-space-at-eol` small). | open (ongoing) | merge of `fix/fuzz-sql5` |
| H | **Raft leader stops permanently after `raft fatal on write (channel closed)`** (then every write returns 25006 until restart): reproduced on MAIN's binary, 1 of 2 600-second mixed-load runs (1.1 million occurrences); never on `fix/perf8` (0 of 2). A permanent failed-stop that needs restart is a safe-use blocker even if rare. Root cause unknown. | open: next Raft job | `docs/review-perf8.md` | **23:15: ROOT CAUSE FOUND and fixed on `fix/raft-fatal` (Ember): the Raft core died on a transient ENOENT in snapshot build (index builders rename `.sidx.tmp`/`.gidx.tmp`/`.parted.tmp` outside the snapshot locks; the snapshot listed then read them); reproduced 2 of 2 on the unfixed build with the snapshot policy lowered; fix = exclude staging files + tolerant read + 3 retries; the real fatal is now recorded instead of `channel closed`. Suite 2,229 passed. Overlaps with the same skip on `feat/txdml` and `fix/backup3`: merge once. Independent review (Hy4, `review/raft-fatal`) running.** **00:30: independent review (Hy4) GO: reproduced on main 1 of 6 amplified, fixed 10 of 10 clean; suite 2,229/0; speed within 3%; Low follow-ups: consolidate the duplicate tmp skips with `fix/backup3`/`feat/txdml`, add `.sql.tmp` to the plan-time list. Gates next.**
| L | Float arithmetic does not raise PostgreSQL's underflow error (13 of 2,000 random expressions, e.g. `5e-324::float8 / 500.0::float8`: PostgreSQL errors, we return 0 or a denormal); `check_float_overflow` on main checks overflow only. `%` on float8 is an engine extension (PostgreSQL has no float8 `%` operator). | open | fuzz merge report 2026-12-16 |
| H | **Login throttle design leak (review round 6)**: answering a wrong password immediately with 53300 (refusal) reveals the guess failed; the guess rate is the answer rate (1,118/s one address, 5,442/s 1,000 addresses). Only delays (parked, no thread) bound the rate; refusals must not carry information. | `fix/wirefuzz6` | `docs/review-wirefuzz6.md` |
| H | Sleeping login failures use `max_connections` permits: 20 source addresses (8 each) lock out all new correct logins (PG 0/36, gateway 0/30). | `fix/wirefuzz6` | review-wirefuzz6 |
| M | `pg_protocol::pgwire_binary_copy_date_and_interval` hung once in 3 runs on the server (killed at 900 s, `tests/pg_protocol.rs:2764`); passed in the full suite and in the other 2 runs. Possibly a product hang. | `fix/wirefuzz6` | review-wirefuzz6 |
| M | Success reset halves counters with truncating division (1/2=0): interleaving a valid login with one wrong guess keeps delay at 0.1 to 0.3 ms; replication throttle key is the unauthenticated `node_id`. | `fix/wirefuzz6` | review-wirefuzz6 |
| L | `ESUYO_AUTH_THROTTLE_*` values truncated with `as u32` (2^32 becomes 0). | `fix/wirefuzz6` | review-wirefuzz6 |
| M | **OpenCode provider outage 20:57**: `server_error: Account authentication is unavailable` (503): `ses_dsfixwf6` (network fix round 6) and `ses_emrf` (Raft fatal) failed after 11 retries; `ses_dsrbk4` and `ses_hy4rfz5` still answering at 20:58 (may fail too). Server gates of `fix/perf8` keep running (not dependent on OpenCode). When service returns: resume every failed session with `brief-resume-generic.md` (no model change). | waiting | owner message 20:58 |
| M | **Login throttle residual: early-disconnect oracle: ACCEPTED by the owner 2026-12-16 (option A)**; measured about 3,000 verified guesses per second per username (docs/review-wirefuzz7.md); documented in docs/SECURITY.md M-4b; mitigation is the role password policy (job 7). | accepted | wirefuzz6 / wirefuzz7 reports |
| L | Server disk fell to 24.6 GB (floor 20 GB) at 22:48: one worker's full suite ran without the `CARGO_PROFILE_*_DEBUG=0` environment and grew its target to 43 GB (normal ~15 GB). The leader stopped that suite, deleted its executables and incremental data (64 GB free again) and told the worker to rerun once with the standard environment. Process: every brief's server note must carry the full env line; the disk monitor fired at 27 GB and worked. | closed | leader, 2026-12-16 |
| M | `fix/flaky-tests2` (batch E) | Two more flaky lib tests at the integration gate of the network branch (which does not touch `src/repl/apply.rs`): `repl::apply::tests::chunked_delete_marker_replay_survives_split_watermark` (the `.repl_state` read shows `applied_seq=0 synced_seq=0`, assertion at `apply.rs:6414`) and `checkpoint_worker_certifies_only_sampled_prefix`. The lib target failed 1 of 1 gate run and 1 of 3 reruns (both together once); each passes alone 6 of 6. Probably the test reads the state file before the checkpoint worker writes it; the worker must say whether it is a test race or a product race. | gate 2026-12-16 23:20 | **00:55: FIXED on `fix/flaky-tests2` (Ember): the cause is a sibling test arming a process-global epoch-marker fault; one serial lock over 6 checkpoint tests; 0 of 200 failures after. Independent review (Hy4, `review/flaky-tests2`) running.**
| M | `fix/fuzz-sql6` review | Guarded division still raises for rows the result discards in three places (also on the parent branch, not on `main`): a division inside a `JOIN ... ON`, an outer filter over a subquery or CTE that divides, and a `LIMIT` that discards a zero in the same chunk. Also a LOW multi-input `UNION` zero representative (PostgreSQL unspecified). | `docs/review-fuzz-sql6.md` F-6-1, F-6-2 |
| M | cluster batch A | **Raft chaos (seed 61) fails about 1 run in 3 on `main` too**: after the leader is killed the resumed ingest through the gateway sees one client error (assertion `(errors 1, acked N)`), at several steps (after the kill, after the partition). Measured 2026-12-17 on plain `main`: 3 of 8 runs failed at server load 12 to 18; the same tree with the Raft snapshot fix and fuzz changes: 2 failed of 8 and 6 passed. Needs a look at what the gateway does with writes in flight during a leader change (retry, or a clean error code the client can retry) and whether the harness expects too much. | e2e gate 2026-12-17 01:50 |
| M | Three branches change the same periodic-checkpoint code in `src/repl/apply.rs` (`fix/finance1`, `fix/tiering2`, `fix/durability`; merge conflicts 2, 1 and 7 hunks). All three move the whole-tree `syncfs` off the writer path. Merge order: finance1, then tiering2, then durability; one worker resolves, reruns the checkpoint unit tests and the insert A/B. | open | queue |
| M | Finance fixes not done: `count(DISTINCT)` typed kernel, `first()/last()/corr() OVER`, window inside aggregate, `TABLESAMPLE`, the server-disk size of the `syncfs` stall after the fix (only measured on RAM disk); second full gate. | `fix/finance1` | finance fix report |
| M | The `SCRAM` salt oracle remains: a known user's salt differs per connection, an unknown user's is deterministic, so two connections tell them apart. Login throttling can be bypassed by a parallel burst (40 attempts in 2 s) and for empty usernames. Four stalled 64 MiB frames from one authenticated client hold the whole 256 MiB frame budget (default idle timeout is off). | `fix/wirefuzz2` | H2 review M2-1 to M2-3 |
| L | A parse of `VACUUM` followed by a newline and `(` panics (found by fuzzing; contained as `XX000` over the wire but the build uses abort-on-panic); union legs refused from 130; `SET <any-name>` accepted silently; `admin snapshot` advertised but rejected; unknown-user SCRAM error leaks the configured username. | `fix/wirefuzz2` | L2-1 to L2-6 |
| H | A replica acknowledges a write under `--wal-sync batch` before syncing it: fixed on `fix/durability` (fsync before ack, appends refused after a sync error). The same branch fixes the other durability findings (checksum sidecars and `VERIFY TABLE`, torn-tail heal, strict directory syncs, pointer sync order) but **slows single-row `INSERT` badly**: standalone 4,889 to 2,139 per second, one replica 3,546 to 1,045, Raft 1,533 to 475 (sync client, 100k rows). It cannot merge until that is fixed; the fix round is running. | `fix/durability` | `docs/review-durability.md`, branch report |
| H | A Raft follower whose log has a torn tail enters failed-stop when the leader sends catch-up entries and never rejoins (3 of 10 simulated power cuts, identical on the old binary); the other two nodes carry on. Repro trees kept on the laptop. | `fix/durability` round 2 | `raft_powerloss` |
| H | Seven wrong answers found by comparing 40,942 queries with PostgreSQL 18.7: `LIKE '%_'` against `'%'`; `age()` gives `-1 day` across a month end; `stddev`/`variance` over infinite floats; window and moving aggregates return NULL after an infinite value; `ARRAY || ARRAY` returns text; binary-format `array_agg` cannot be decoded by psycopg; a computed `NaN` becomes NULL. | `fix/fuzz-sql` running | `docs/fuzz-sql.md` H1 to H7 |
| M | Also from the fuzzing: float division by zero and `sqrt(-1)` raise no error; invalid casts are accepted; `EXCLUDE` and `GROUPS` window frames missing; jsonb `?` operators do not parse; `FROM generate_series(...) g` alias form rejected; `initcap` missing; `sign`, `floor`, `ceil` return the wrong integer type; float text output format differs from PostgreSQL; float-to-int of infinity gives the wrong SQLSTATE. | `fix/fuzz-sql` | `docs/fuzz-sql.md` |
| M | Standalone `COPY` returns an error when its deferred sync fails but the rows survive; the journal discard result is ignored, so a discarded `COMMIT` could return after a power loss. | `fix/durability` | `review-durability.md` F2 |
| M | A flipped bit in a checkpointed column file or deletion file is served as a wrong value, persistently, with no read-time check. | `fix/durability` | F3 |
| M | Recovery refuses to start when a column file has a torn tail (12 of 50 simulated tears). | `fix/durability` | F4 |
| M | Directory syncs are best effort at some publish points. | `fix/durability` | F5 |
| M | Library mode with no log acknowledges an insert without syncing the column files. | `fix/durability`, documentation | F6 |
| L | One simulated Raft power-loss cut did not converge in 45 seconds; probably a model artifact, needs an ordering-aware rerun. | `fix/durability` | F7 |
| M | `CSV` `COPY` rejects timestamps containing a space ("missing data for column ts"). | `fix/durability` | review-durability.md |
| M | Replication without a secret gives any local process full replication read and cluster admin (promote, demote, add and remove node). Fixed on `fix/wirefuzz` (refused unless `--repl-insecure-loopback`); under review. | `fix/wirefuzz` | `review-wirefuzz.md` M-1 |
| M | Replication frames allocate up to 256 MiB before the message check. Post-login frames can also pin large buffers. | `fix/wirefuzz` | M-2, M-5 |
| M | Fixed on `fix/wirefuzz`, under review: login oracles: SCRAM refuses an unknown user before the challenge and about 8 times faster; the gateway answers `28000` for an unknown role but `28P01` for a wrong password. | `fix/wirefuzz` | M-3 |
| M | No login throttling: 177 to 2,700 password guesses per second. Fixed on `fix/wirefuzz` (0.3 per second per address); under review. | `fix/wirefuzz` | M-4 |
| M | `pg_backend_pid()` disagrees with the session registry, so `pg_cancel_backend(pg_backend_pid())` is always false. | `fix/tz6` | `review-tz6.md` F10 |
| M | Catalogs and clients: wrong column type OIDs; unknown parameter types; `FOREIGN KEY` accepted and silently dropped on the catalog branch (check whether `main` does the same); `DECLARE`, `FETCH` and `CLOSE` cursors refused (named cursors unsupported); `WITH RECURSIVE` unsupported; a dump from `pg_dump -s` cannot be restored with `psql` because `ALTER ... OWNER TO` is unsupported. Fixed on the branch: `pg_dump`, `pg_dumpall`, nullable `BOOLEAN`. | `fix/catalog4` | `review-catalog3.md` |
| M | `ON CONFLICT DO NOTHING` without a target ignores conflicts on secondary unique indexes; `ON CONFLICT (a)` using a secondary index is rejected. Loud errors, older than this work. | `fix/perf4` | `review-perf3.md` MED-2 |
| M | An autocommit `INSERT ... SELECT` racing a DDL statement can fail with 42804 or 42P01, and a retry after a `DROP` and `CREATE` of the same shape inserts into the replacement table. Accepted for now. | none yet | `review-notify3.md` |
| L | `TRUNCATE` bumps the layout generation early, so a timed-out `TRUNCATE` can give a spurious 40001. Accepted for now. | none yet | `review-notify3.md` |
| ? | The soak has not yet produced a verdict on exact-once and byte-identical contents across nodes: it ran 40 minutes, not 2.5 hours, and the wedge blocked the checkpoints. | rerun after the wedge fix | `docs/soak3.md` |
| H | Single-row `INSERT` rate collapses under read load: with 8 heavy readers and a batch feed running, a one-row-at-a-time inserter managed about 31 rows/s (32 ms each) against 11,300 rows/s for batches. Breaks the rule that inserts keep flowing. | `fix/finance1` running | `finance-acceptance.md` W3 |
| M | Integer times a decimal literal (`price * 1.0`) is about 106 times slower than float (1.27 s against 0.012 s at 1M rows; one query takes 186 s at 100M). Scalar extraction and grouping keys (`extract`, `date_trunc`, `xbar`, `upper`) are 10 to 20 times slower than they could be. `count(DISTINCT)` takes 30 s at 100M. 19 of the 100 aggregate queries take over 5 s at 100M rows. | `fix/finance1` | `finance-acceptance.md` section 6 |
| M | An internal error ("weighted aggregate argument shape changed") appeared once for a reader during a concurrent `COPY`; not reproduced alone. | `fix/finance1` | W2 |
| L | `FILL(LINEAR)` rounds interpolated `count(*)` values to integers (1.5 becomes 2 or 1). | `fix/finance1` | W1 |
| M | Unsupported and worked around: a window function inside an aggregate (the returns and volatility idiom), `last() OVER`, `corr() OVER`, `TABLESAMPLE`, `WITH RECURSIVE`, named cursors. Cursors and `WITH RECURSIVE` are on `fix/catalog4`. | `fix/finance1` | U1 to U7 |
| L | Documentation says `RIGHT`/`FULL JOIN`, `INTERSECT`/`EXCEPT`, `QUALIFY`, `PIVOT`, `LATERAL`, correlated subqueries and `RANGE` interval frames are missing; they all work. Real feeds stamp nanoseconds, but PostgreSQL clients see microseconds. | `fix/finance1` | sections 4 and 10 |
| L | `repl_apply::replay_end_checkpoint_does_not_synced_past_queued_seal_record` failed once under full-suite load (passes alone in 30 s). | `fix/finance1` | gate run |

### 8.2 On unmerged branches

Rows written before 2026-12-16 08:00 may say a fix round is "running": all of those rounds have ended; section 4 has the current state of each branch.

| Sev | Branch | Problem |
|---|---|---|
| H | roles | A role with `SELECT` on one column can read other columns through a subquery in the select list (seven variants). PostgreSQL gives 42501. Fixed on `fix/roles4` (exhaustive walk, 3,436 shapes); review round 6 attacking it. |
| M | roles | Fixed on `fix/roles4`: the global lock on role changes, `ALTER VIEW/SEQUENCE/FUNCTION ... OWNER TO`, view column lists, correlated subqueries in views, racing logins exceeding `CONNECTION LIMIT`. Still open: SQL `PREPARE`/`EXECUTE`, materialized views and cursors with privileges; the 100-round race, 300 kill tests and Raft failover during role DDL were not rerun by the author. |
| H | tiering | `ADD COLUMN` on a moved partition leaves a stale schema in the tier and the server refuses to restart. Explicit transactions are not covered by the move guard, so a move can fail and poison log replay. |
| M | tiering | The writer fence is held for the whole copy, so inserts stall for the whole move. The rate limiter floor and a raw permission error need fixing (L). |
| H | own-data | Duplicate primary key on a replicated, keyed, clustered table with a unique index under 24 sessions plus `SEAL` and DDL. One run poisoned the node (`UpdateCommit layout mismatch`). Also stale test expectations, a flaky `repl_process` test and `NUMERIC` probe handling (M, L). |
| H | perf round 3 | Two concurrent `COPY`s of the same keys can both commit (1 in 22 rounds): the uniqueness check runs outside the commit guard. Fix round 4 done and tested in standalone only (manual and Raft commit paths not exercised); independent review running. |
| M | perf round 3 | Memory limits are not charged for the unique-index build or the dense `SAMPLE BY` buffers. The window "already ordered" skip lacks the row-id tiebreak the parallel path has: correct today, fragile (L). |
| H | time zones | `date_trunc('millennium')` returns NULL before 2000; `extract(epoch FROM interval)` uses a 360-day year; `date_part` and `extract` accept combinations PostgreSQL rejects; temporal casts are too permissive; `infinity` literals are rejected. |
| M | time zones | `make_time` missing; SQLSTATE classes; `justify_*` form; `AT TIME ZONE 'localtime'`; boundary timestamps; pgjdbc `getObject()` on an interval; untyped parameter inferred as `timestamptz`. |
| M | constraints | `INSERT` without a column list fails on a table with a generated column; retyping a column used by a generated column is allowed (PostgreSQL gives 0A000); `DROP COLUMN ... CASCADE` that empties a table fails; `NULL` into a timestamp column gives 42804; `pg_dump` blocked by `set_config`. Catalog gaps (L): named not-null constraints, `getPrimaryKeys`, system columns. |
| H | matviews | Regression in fix round 2: after a refresh, every `SELECT` on the view fails forever with 40001 (stale handle). Fixed on `fix/matviews3` (the publish removes only the name, not the live handle). |
| M | matviews | Fixed on `fix/matviews3` (format version 3): an old binary opening a data directory that contains a matview said "table not found" instead of refusing to start. Round 1's ten high findings are otherwise verified fixed (1,450 PostgreSQL scenarios, 300 kill points clean). |
| H | online backup | `BACKUP` fails in 69% of first attempts under mixed load (47% after one retry): manifest entries for published segment files are missing from staging. Loud failure, never a bad backup. |
| H | online backup | After `ALTER ... ADD COLUMN` on a `CLUSTER BY` table every `BACKUP` fails until restart. |
| H | online backup | An incremental backup resurrects files deleted between links (130 rows restored against 30 live after a `DROP` and `CREATE`); only deep verify notices. |
| H | online backup | `BACKUP` inside an explicit transaction ships staged rows that restore as committed even after `ROLLBACK`. |
| H | online backup | The WAL archiver freezes the active segment at its first copy (394 valid bytes of 64 MiB), so point-in-time restore beyond about sequence 152 always refuses. |
| H | online backup | Point-in-time restore replays a foreign timeline's WAL without any lineage check. |
| H | online backup | A new Raft cluster bootstrapped from a backup never converges: the restored node leads and acknowledges writes the followers never receive. Restoring into a live cluster slot does converge. |
| M | online backup | Concurrent backups to one destination can delete a successful one; plain verify trusts CRC32C alone (a collision passes); restored backups report `applied_seq=0` against the runbook. Low: client kill does not cancel the backup, `kill -9` leaks staging trees, file modes follow the umask. |
| ? | online backup | Clippy, the targeted backup tests and the full suite were not run by the reviewer (cargo slots starved); fix round 2 runs them. Verified good: 53 backups under load all coherent, `kill -9` matrix never gave a silently bad backup, non-admin refused everywhere, disk-full and I/O errors loud and clean. |
| M | transactional DML | Phase 1 (`UPDATE`, `DELETE`, `TRUNCATE` in explicit transactions, WAL kind 38) is implemented: 2,000 of 2,000 generated scenarios match PostgreSQL 18.7, 200 kill -9 rounds and a 3-node Raft proof pass. Still open: phase 2 (`CREATE`, `DROP`, `ALTER` in a transaction run immediately), `COPY` into keyed tables inside a transaction (0A000), `ON CONFLICT` on keyed disk tables inside a transaction is rejected, the in-memory shadow commit is not replicated through kind 38, and `main` needs merging in (conflicts in three files). Independent review not started. |
| ? | version gate | Needs independent review. |

### 8.3 Decisions waiting for the owner

- Accept the `stringprep` dependency (roles).
- Accept `tokio-postgres` as an optional runtime dependency (online backup).
- `NaN` stored as `NULL` for floats: kept as the documented kdb+-parity choice;
  computed `NaN` results in queries must still be `NaN`.
- `NOT VALID` and `VALIDATE CONSTRAINT`, `LONG` to `TEXT` retype, timestamp-form
  point-in-time restore, `WITH RECURSIVE`: unsupported in version 1 unless you say
  otherwise.
- A larger replacement drive for the benchmark server (see 8.5).

### 8.4 Flaky tests

- `tests/pg_stat_activity.rs::activity_lists_real_sessions_and_backends_can_be_terminated`
- `repl::log::tests::failed_segment_creation_leaves_no_orphan_and_recovers_after_truncate`
- `tests/pg_protocol.rs::fuzz_garbage_connections_do_not_panic_server`
- `drop_recreate_generation_guard`
- `tests/clustered_delete_probe.rs::clustered_mutation_differential_subset`
- `indexes::drop_table_removes_its_indexes` ("Directory not empty" under load)
- `tests/indexes.rs::server_tests::snapshot_carries_index_definitions` ("create snapshot: NotFound"; 22 passes in 26 runs alone)

Each passes alone and fails occasionally under heavy load. Decide for each
whether it is a real race before release.

### 8.5 Not yet tested, and environment risks

- The round-1 network audit document is truncated at its low-severity section in the tree; the round-2 review redoes those items. Coverage-guided fuzzing (`cargo fuzz`) has never run: the round-2 review installs it and writes targets for the SQL parser, the wire decoder, the replication frame decoder and the WAL decoder.
- Not run: Raft failover during role DDL; 200 concurrent logins during role DDL; SCRAM client spoofing; coverage-guided fuzzing of the parser and decoders; scalar-versus-vectorised time-zone equality over 10 million instants; `ENOSPC` and compressed or index bit rot; the online-backup proofs in 8.2; performance comparisons on a quiet machine for several branches (the laptop was overloaded, so the numbers are noisy).

### 8.6 Found while testing something else (inbox)

Anything noticed in passing, by a worker or by hand, goes here the moment it is
seen, with the date and what was being tested. Triage it into 8.1 or 8.2 once
it has been reproduced.

| Date | Found while | Problem | Sev | Status |
|---|---|---|---|---|
| 2026-12-16 | catalog fix, full suite | `sql_robust_fuzz::seeded_generated_and_mutated_statements` fails its 10 s threshold on an 8-way text-column join, also alone at low load: a slow planner or join path for many symbol joins | M | open |
| 2026-12-16 | roles review 6 | Code notes: optimistic role-catalog install rollback can chain; `.roles` persist errors are swallowed; the equal-version install guard versus `object_created_record` | M | open, unreproduced |
| 2026-12-16 | perf review 4 | A delete and seal test (`seal_during_delete_scan_reports_corruption...`) stalled over 7 minutes in a full suite run | M | open, unexplained |
| 2026-12-16 | transactional DML merge | Background index builds renamed `.sidx.tmp` and `.sql.tmp` files during a snapshot copy and made it fail (about 1 in 6) | M | fixed on `feat/txdml` (temp files skipped), regression test added |
| 2026-12-16 | finance fix | `weighted` aggregates with `WHERE false` errored even before the change; `avg(a*1.0/(a+b))` was 80 times slower than the `::double` form | M | fixed on `fix/finance1` |
| 2026-12-16 | wirefuzz review 2 | `admin snapshot` is advertised in the help but rejected; `SET` accepts any parameter name silently | L | open |
| 2026-12-16 | durability fix round 2 | The reported 56% single-row `INSERT` slowdown was a debug binary compared with a release binary; always compare release with release | process | closed |
| 2026-12-16 | all workers | Other workers deleting test executables mid-run corrupt each other's suite runs (two incidents); disk full on the server five times | process | mitigated: suite slots, one target per worker |
| 2026-12-16 | clustering walkthrough (code reading) | **A Raft node cannot be caught up by snapshot once the data passes about 256 MiB.** The snapshot is the whole data directory packed into one buffer and sent as a single replication frame (`package_snapshot` and `full_snapshot` in `src/repl/raft.rs`), and frames are capped at 256 MiB (`MAX_FRAME`, `src/repl/net.rs`). Once the log has been purged (snapshot every 5,000 entries, 100 kept), `add-node` and the recovery of a lagging or damaged follower both need that snapshot, so both should fail every time. Manual mode sends one frame per file, so there any single file over 256 MiB should fail the same way. `tests/raft_membership.rs` uses a tiny cluster that catches up from the log. Likely fix: send snapshots in chunks, streamed from disk | H | open, from code, not reproduced |
| 2026-12-16 | clustering walkthrough (code reading) | **Raft snapshots hold the whole database in RAM.** `build_snapshot` in `src/repl/raft.rs` reads every snapshot file into one `Vec`, clones it, and keeps a copy cached until the next snapshot replaces it; sending copies it again. It is triggered by the log count whether or not any node needs a snapshot, so data larger than the free memory could get a node killed. Likely fix: keep the snapshot on disk (same job as the row above) | H | open, from code, not reproduced, memory use not measured |
| 2026-12-16 | clustering walkthrough (code reading) | The Raft snapshot time limit is openraft's default of 200 ms (`install_snapshot_timeout` is not set in the Raft config) and is used as the wait for the follower's reply after the send. A follower that takes longer to install would look failed to the leader, which would drop the connection and send the whole snapshot again. Whether a retry then succeeds is unknown | M | open, from code, effect unverified |
