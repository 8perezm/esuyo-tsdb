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
| 5 | Independent review of the online backup fixes | Done (2026-12-17, `7a1a45d`): round 6 reviewed GO (`docs/review-backup6.md`), gates 2,346/0, e2e clean. |
| 6 | Gate and merge to `main` everything that passed 1 to 5 | Done for jobs 1 to 4 (commits above); waiting on job 5 and the unmerged feature branches in section 4. |
| 7 | Review of transactional `UPDATE` and `DELETE`; reviews of constraints, real-client catalog and roles fixes | In progress. Transactional DML MERGED 2026-12-17 (`1983d3b`). Roles MERGED 2026-12-17 (`de40a24`, 4th review GO, suite 2,427/0, e2e clean). Constraints MERGED 2026-12-18 (`7a5d283`, 2 reviews GO, suite 2,475/0, e2e clean). Power-loss merged `ef08f1e`. Catalog (round 7), time zones (review), COMPRESS (gates next), tiering, materialized views still unmerged. Owner decision 2026-12-16: role password policy (12 characters, letters, digit, symbol) is implemented on `fix/roles7`; merge the open feature branches before the file split (job 11). | 11:50: `feat/txdml2` + `fix/txdml3` (merge deadlock fix) reviewed GO twice, gates fmt/clippy clean, suite 2,364/1 (known `fuzz_garbage_connections` load flake, 49/49 alone), e2e clean, merged. `fix/roles7` round 8 (critical bootstrap-superuser takeover fixed) under Hy4 review. |
| 8 | Raft torn-WAL heal and a proven wedge fix (cluster mode) | Torn-WAL power-loss heal MERGED 2026-12-18 (`ef08f1e`, three reviews, matrix on the final binary 0 failures, suite 2,431/0, e2e clean). The wedge fix (`fix/wedge3`) remains open (round 3 owed). |
| 9 | Safe-use guide (`docs/SAFE-USE.md`) and a long soak of `main` | Guide and soak harness MERGED 2026-12-18 (`66a374f`, review GO); the long soak of `main` runs after the remaining merges. |
| 10 | Materialized views, time zones, rolling upgrades, cluster speed, tiering | Queued, nice to have for the first try. |
| 11 | Split every Rust file over 4,000 lines into modules (soft limit about 2,000 lines; start with `src/sql/exec.rs`, 49,149 lines); pure moves, proven by identical suite, PostgreSQL diff and speed; then a size check in the gates. Owner decided scope and limit 2026-12-16; timing is the orchestrator's. **Full restructure plan (files, module groups, dependency cuts, workspace split, tests): `docs/RESTRUCTURE-PLAN.md`** (written 2026-12-17; the file split is its phase B, the rest are optional follow-ups pending owner approval). | DRAIN STARTED 2026-12-18 (owner: do it sooner, trusts the leader's timing and may be refined: `docs/RESTRUCTURE-PLAN.md` rev. 2026-12-18). No new author jobs on the big files until `fix/slowcpu1`+`fix/soak2`, `fix/onc1`, `fix/snap1`, `fix/compress1`, `fix/tz6`, `fix/catalog4` have merged; B0 DONE 2026-12-18 (`a66150b`: splitter `tools/restructure/split_rs.py` with mechanical proofs; dry runs on 8 big files all compile and pass the proofs; exec.rs becomes 32 modules, 27.7 s); B0 review (Hy4) said NO-GO as is (two HIGH proof holes, round 2 fixing); then a second review, then Phase A and B1/B2 after the drain. Stale branches (tiering, matviews, version-gate) are ported after the split. |

## 1. What version 1 is

Owner's definition: a finished, general-purpose time-series database that
matches kdb+ capabilities **with clustering**, aimed at financial workloads
(ticks, quotes, orders, bars, as-of and window joins, intraday plus
historical, real-time feeds).

Decided by the owner:

- `DELETE` and `UPDATE` are standard commands and must work.
- Reads and writes both matter. Single-row `INSE 
branch from `main`, one author, one independent review, one gate. Every bug in a
batch gets its own commit and a test that fails on `main` and passes on the
branch; the reviewer checks that for each one. High-severity items keep a
dedicated lead place in their batch and are never squeezed. A batch is closed
only when every item is fixed, or moved to "decision" with the reason.

| Batch | Type | Items (short names; details in section 8) | Status |
|---|---|---|---|
| A | Raft cluster resilience (cluster mode) | Raft fatal-stop (CLOSED, `032bd53`); open: the wedge with its `fix/wedge2` commit-lock fix, 256 MiB snapshot catch-up, whole-database snapshots in RAM, 200 ms snapshot limit, other commit-lock paths, `40001` DDL timeouts, soak verdict, DROP/CREATE torn-column follow-up | Partly closed: fatal-stop fixed; rest open, `fix/wedge2` in review |
| B | SQL correctness against PostgreSQL | expression differences, float underflow, NaN in windows, time zones and `date_trunc`, SQLSTATE classes, catalog OIDs, `ON CONFLICT` and secondary unique indexes, generated columns, unsupported finance idioms, window/`EXCLUDE` boundaries, join/clause documentation | Partly merged (`032bd53`, `a82d0e2`); residuals open in 8.1/8.2 |
| C | Security and limits hardening | merged `f945194`: SCRAM salt oracle (already fixed), `VACUUM` panic guard, `SET` unknown names (all 201 PostgreSQL user-settable names accepted), memory-limit `0`, `INSERT ... VALUES` and bound-parameter charges, unique-index key charge; open: `pg_backend_pid()`, password policy (on `fix/roles6`), memory-limit privilege (owner decision), stalled-frame starvation | Mostly merged (`a82d0e2`, `f945194`); residuals open |
| D | Performance regressions | single-row `INSERT` under read load, integer times decimal literal, `executemany`, tiering writer fence, fuzz window +7% (accepted as pre-existing) | Open; fuzz window +7% accepted (`docs/review-fuzz-sql6.md`) |
| E | Flaky and slow tests, test infrastructure | merged `f945194`: checkpoint, bit-rot, seal-pause and snapshot-index flakes; open: `sql_robust_fuzz` 10 s threshold (not reproduced), seal-during-delete stall (not reproduced), `select_stream` load sensitivity, `throttled_checkpoint` under extreme load, merging about 190 test binaries into about 10 | Mostly merged (`f945194`); residuals open in 8.4 |
| F | Already fixed on a branch, waiting for review or merge (merge work, not bug work) | merged: `fix/fuzz-sql6` (`032bd53`), `fix/wirefuzz6` (`a82d0e2`), `fix/perf8` (`45ba08a`), `integ/safety1` (`eac19b1`), own-data (08:10); merged 2026-12-17 `f945194`: `fix/limits-batch`, `fix/flaky-tests2`; merged 2026-12-17 `7a1a45d`: `fix/backup4` + `fix/backup5` (backup rounds 1-6); merged 2026-12-17 `1983d3b`: `feat/txdml2` + `fix/txdml3`; merged 2026-12-17 `de40a24`: `fix/roles7` (roles, rounds 7-10); unmerged:  `fix/constraints3`, `fix/catalog4`, `fix/matviews3`, `fix/tiering2`, `fix/tz6` | In the job table |
| G | Owner decisions, not work | `NUMERIC 'NaN'`, format version 3 vs 4, test-binary merge vs disk, memory-limit privilege | `tokio-postgres`, early-disconnect oracle and stored NaN decided and logged in `ROADMAP-V1-CLOSED.md`; rest still open |

Order: E first (test-only, fast, makes every later gate less noisy), then C
and B in parallel (different files), then D, with A running next to them
because it is the one that decides cluster safety. Batches that touch
`src/sql/exec.rs` run before the file split (job 11), as the owner decided.

## 8. Open bugs and findings

Open: 70 (H 16, M 41, L 13; recounted from the section 8 rows) - Fixed on branch: 6 - Closed so far: 87 (see ROADMAP-V1-CLOSED.md)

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
| M | `sql_robust_fuzz::seeded_generated_and_mutated_statements` fails its 10 s threshold on an 8-way SYMBOL join (also alone); present before the catalog changes; NOT reproduced on `main` (worst statement 274 ms, 13 seeds; the planner is left-deep with no join-order search): keep open as unreproduced. | open | catalog fix log | Open |
| M | `DISK_FORMAT_VERSION` 3 is claimed by both `fix/matviews3` and `fix/catalog4`; the second to merge must take version 4 and update the upgrade test and marker texts. | open | queue | Open |
| M | Open from round 2: four stalled 64 MiB frames can still hold the 256 MiB frame budget (default idle timeout 0). Fixed on main: check-then-record throttle, empty-user bypass and the `update_concurrency` flake. | `fix/wirefuzz2` | worker report | Open |
| L | Online backup: a client disconnect does not cancel a running backup (known limit, `docs/OPERATIONS.md`). Rounds 2-6 fixed the rest (merged `7a1a45d`). | open | worker report | Open |
| H | `fix/durability`: the reported standalone slowdown was a dev-vs-release measurement error (release -1%/-2.6%). Open (accepted cost): one-replica synchronous clients 3,543 to 2,413 rows/s (-32%), 8 sessions -51%; follower frame coalescing designed, not written. | `fix/durability` | `docs/durability-perf.md` | Open |
| H | Raft torn-WAL recovery: 8 to 9 of 30 power cuts do not converge; the heal fixed phantom rows but one node resumed as leader with the shortest log and was removed. Single node is proven (542 cuts, 0 failures). Cluster mode only. | open (job 8) | `docs/merge-safety1.md`, `docs/durability-perf.md` section 4 | Open |
| M | Differential fuzz: 7 high wrong answers fixed and merged on round 7; mismatches fell from about 2,400 to 700 in class A. Open residuals: computed NaN in windows, date overflow, Unicode upper/lower, real widening, float text, `sum(float)` overflow, `WINDOW` `EXCLUDE`, fractional frame offsets; generator gaps (`FILL`, `WINDOW JOIN`, `LATEST ON`, binary clients). | `fix/fuzz-sql6` merged | `docs/fuzz-sql.md` section 8 | Open |
| M | Open from round 3: four stalled frames starve the frame budget with the default idle timeout off. Fixed on main: 1M-row `VALUES` pre-allocation (1 MiB budget) and replication handshake parallel bypass. | `fix/wirefuzz3` | `docs/review-wirefuzz3.md` | Open |
| H | A computed NaN inside a window result (about 625 cases in 750 seeds) is stored as NULL; owner rule: computed NaN must stay NaN. Stored NaN to NULL is the documented stored-value choice. | open, design decision | review-fuzz-sql2 | Open |
| M | Open residuals: typed window `STDDEV_SAMP`/`mdev` and last-ulp expression differences from PostgreSQL (row below), fractional frame offsets; the window +7% is pre-existing and accepted (`docs/review-fuzz-sql6.md` section 4). Fixed on main: inline `EXCLUDE NO OTHERS`, `SAMPLE BY` on `timestamptz`, signed zero, PG-model variance. | `fix/fuzz-sql3` (merged) | review-fuzz-sql2 F1 F3 F4 F5 | Open |
| M | 48 of 2,500 expressions still differ from PostgreSQL 18.7 (mostly 1-ulp text, 4 overflow cases, some window precision); typed window kernels use shifted prefix sums; quoted window names not covered by the `EXCLUDE` rewrite. | open | fuzz-sql3 report | Open |
| M | Any client can run `SET esuyo_query_memory_limit = 0` to disable an operator-set per-session limit; no role check. Owner decision needed: gate it for non-superusers (roles are on `fix/roles6`). | open (decision) | review-perf6 | Owner decision |
| M | Raft DDL and writes sometimes fail `40001 write timed out; outcome unknown` under concurrent multi-cluster load; not attributed to a commit; being measured against main. | `review/perf7` | review-perf6 | Open |
| L | Client disconnect does not cancel a running server-side backup (acknowledged design limit). | open | review-backup3 | Open |
| M | Window frame/`EXCLUDE` boundaries differ from PostgreSQL in about 0.6% of random combinations (49 of 8,200; present on main); `corr` and `covar` window aggregates unsupported. | open (job 10) | `docs/review-fuzz-sql4.md` | Open |
| L | Float arithmetic does not raise PostgreSQL's underflow error (13 of 2,000 random expressions); `%` on float8 is an engine extension. | open | fuzz merge report | Open |
| M | Guarded division still raises `22012` for rows the result discards: a division inside `JOIN ... ON`, an outer filter over a subquery/CTE, and `LIMIT` discarding a zero divisor in the same chunk. Pre-existing vs main, not introduced by round 7; owner accepted as a follow-up at the GO merge. | `fix/fuzz-sql6` (merged) | `docs/review-fuzz-sql6.md` F-6-1, F-6-2 | Open |
| L | backup / durability | Orphan `.checksums-<pid>-<n>.tmp` files left by a crash mid-write are never swept at startup and offline backup copies them (1,000 orphans: 1,014 files shipped instead of 14); the source comment claiming the next writer sweeps them is wrong. No corruption. Add a startup sweep and skip them in offline backup. | open | `docs/review-backup6.md` | Open |
| M | transactional DML | ORM flow differs from PostgreSQL for duplicate keys inside a block: the duplicate is reported at COMMIT (`23505`) not at the INSERT, and the connection then sits in `25P02` until an explicit `ROLLBACK`; PostgreSQL raises at the INSERT and the client can continue (`SAVEPOINT`/retry patterns). Final state is identical. Rated MEDIUM. Constraints MERGED 2026-12-18 (`7a5d283`) checks UNIQUE/PK at statement time in explicit transactions (reviewer: tx matrix 12/12, race loser gets 23505 at COMMIT); the ORM SAVEPOINT-retry flow itself is not yet probed with a real ORM. | `feat/txdml2` | `docs/review-txdml3.md` task 5 | Open (verify with SQLAlchemy/Hibernate flow)
| H | cluster batch A | `COMPRESS` on a 3-node cluster under write load: `CompressPartition` apply fails with a layout-CRC mismatch and the cluster failed-stops within about 30 s (found by the wedge soak, `docs/wedge3.md`). A follower disagreeing with the leader on a layout. The wedge branch's capture-settle attempt was proven insufficient; own job `fix/compress1` (Ember) running: deterministic repro, root cause, fix, 30-round proof. | `fix/compress1` | `docs/wedge3.md` | Fixed on fix/compress1 (root cause: leader interned staged symbols live in explicit-tx blocks; reviewed GO with residuals; round 2 done (60-cycle proof PASS, UPDATE-in-block regression fixed, ALTER divergence fixed), round-2 review running) |
| H | cluster batch A | Raft wedge: on current `main` a 45-minute mixed-load soak showed a self-recovering 78.8 s silence of the leader; the commit-guard cycle is already closed, remaining defects were blocking calls on the async runtime (snapshot install, WAL purge) and a snapshot phase-1 settle under the replication lock. Fixed on `fix/wedge3` with a guard-holder watchdog; full suite, speed vs main and a clean 60-minute soak still owed (round 2 running). | `fix/wedge3` | `docs/wedge3.md` | Fixed on fix/wedge3 (round 2 done; owed: suite x2, tx UPDATE/DELETE +3-5%, COMPRESS, 60-min soak) |
| M | cluster batch A | Raft chaos (seed 61) fails about 1 run in 3 on plain main: after a leader kill the resumed gateway ingest sees one client error at several steps. Needs a look at writes in flight during a leader change and at the harness expectation. | e2e gate 2026-12-17 | Open |
| L | `tests/select_stream.rs` `stalled_stream_statement_timeout_frees_blocking_thread` and `cancel_request_aborts_stalled_stream` fail under CPU load (19 of 30 runs on plain `main` at 8 burners; pass at normal load): the test assumes the loopback buffer fills so the stream stalls; a fast CPU lets the whole stream complete before the 200 ms timeout. Make the test independent of buffer size (larger result or a smaller socket buffer). | next flaky-tests batch | `docs/review-flaky-tests2.md` (branch `review/flaky-tests2`) | Open Test races fixed on `fix/slowcpu1` (RowDescription-anchored waits, 1 MiB SO_RCVBUF, wide seeds; 20/20 under load 20-25). |
| L | `repl::apply::tests::throttled_checkpoint_runs_detached_and_advances_watermark` failed 1 of 20 on `fix/flaky-tests2` at load 24 on its unchanged 15 s deadline; `tests/ops.rs` metrics-port test fails only under artificial load. | next flaky-tests batch | `docs/review-flaky-tests2.md` | Open |
| M | Three branches changed the same periodic-checkpoint code in `src/repl/apply.rs` (`fix/finance1`, `fix/tiering2`, `fix/durability`; 2, 1 and 7 conflict hunks). finance1 and durability merged in `eac19b1`; `fix/tiering2` still unmerged and must rerun the checkpoint unit tests and insert A/B. | open | queue | Open |
| M | Finance fixes still open: `count(DISTINCT)` typed kernel, `first()/last()/corr() OVER`, window inside aggregate, `TABLESAMPLE`, on-disk size of the `syncfs` stall, second full gate. | `fix/finance1` (merged) | finance fix report | Open |
| M | Open: four stalled 64 MiB frames holding the 256 MiB budget with idle timeout off by default (`docs/review-wirefuzz2.md` M2-2). Fixed on main: parallel-burst and empty-user throttle bypass. | `fix/wirefuzz2` | H2 review M2-1 to M2-3 | Open |
| H | Original seven fuzz wrong answers (`LIKE '%_'`, `age()` over a month end, infinite-float stddev/variance, window aggregates after infinity, array concatenation, binary `array_agg`, computed NaN). Most fixed across rounds; computed NaN in windows remains open (row above). | `fix/fuzz-sql` (merged) | `docs/fuzz-sql.md` H1 to H7 | Open |
| M | Open fuzz residuals: `sqrt(-1)` and invalid casts, `EXCLUDE`/`GROUPS` frames, jsonb `?`, `FROM generate_series(...) g` alias, `initcap`, wrong integer type for `sign`/`floor`/`ceil`, float text format and float-to-int SQLSTATE. Float division by zero now errors like PostgreSQL. | `fix/fuzz-sql` (merged) | `docs/fuzz-sql.md` | Open |
| M | Standalone journal `COPY` returns an error when its deferred sync fails but rows survive; journal discard result ignored (code-derived, no-WAL mode). Not empirically probed. | `fix/durability` | `review-durability.md` F2 | Open |
| M | Library mode with no WAL acknowledges an insert without syncing column files (code-derived); server disk mode always attaches a WAL. Needs a documented contract or an fsync on the commit path. | `fix/durability`, documentation | F6 | Open |
| M | `CSV` `COPY` rejects timestamps containing a space ("missing data for column ts"); code-derived from the durability review. | `fix/durability` | review-durability.md | Open | 
| M | `pg_backend_pid()` disagrees with the session registry, so `pg_cancel_backend(pg_backend_pid())` is always false. | `fix/tz6` | `review-tz6.md` F10 | Fixed on fix/tz6 (In review) |
| M | Catalogs/clients: wrong column type OIDs, unknown parameter types, `FOREIGN KEY` accepted and silently dropped, named cursors and `WITH RECURSIVE` refused, `pg_dump -s` restore blocked by `ALTER ... OWNER TO`. Fixed on the branch: `pg_dump`, `pg_dumpall`, nullable `BOOLEAN`. | `fix/catalog4` | `review-catalog3.md` | Fixed on fix/catalog4 (In review) |
| M | `ON CONFLICT DO NOTHING` without a target ignores conflicts on secondary unique indexes; `ON CONFLICT (a)` using a secondary index is rejected. Loud errors, older than this work. | `fix/perf4` | `review-perf3.md` MED-2 | Open |
| M | Autocommit `INSERT ... SELECT` racing DDL can fail with 42804 or 42P01; a retry after `DROP`/`CREATE` inserts into the replacement table. Accepted for now. | none yet | `review-notify3.md` | Open | 
| L | `TRUNCATE` bumps the layout generation early, so a timed-out `TRUNCATE` can give a spurious 40001. Accepted for now. | none yet | `review-notify3.md` | Open |
| M | The soak has not produced a verdict on exact-once and byte-identical contents across nodes (40 minutes, not 2.5 hours; the wedge blocked checkpoints). | rerun after the wedge fix | `docs/soak3.md` | Open |
| H | Single-row `INSERT` rate collapses under read load: about 31 rows/s with 8 heavy readers versus 11,300 rows/s for batches. | `fix/finance1` (merged) | `finance-acceptance.md` W3 | Open Round 1 (`fix/readload1`, 2026-12-18): root cause measured = global CPU/rayon starvation plus a snapshot spin-retry convoy under the cache lock; fix = niced global read pool + no-retry probe; writer up 1.4-5.5x with 8 heavy readers (31 rows/s was measured in a heavier setup; on dev-03 5,921 to 1,672 rows/s). Round 2: separate niced scan-only pool (ingest keeps the default pool; measured), point SELECT regression found and fixed in-round, quiet A/B within noise; BLOCKER: the full `sql_engine` test binary HANGS on `concurrent_readers_and_writer` (passes alone): possible deadlock of the scan-pool install, root-cause owed (round 3 `ses_emrl1` running; fall back to a simpler design if not removable). Point readers x8 remain host-saturating (~1 ms snapshot rebuild per query): read admission control proposed. | Open (second review running) |
| M | Integer times a decimal literal (`price * 1.0`) about 106 times slower than float; scalar extraction and grouping keys 10 to 20 times slower; `count(DISTINCT)` 30 s at 100M; 19 of 100 aggregates over 5 s at 100M. | `fix/finance1` (merged) | `finance-acceptance.md` section 6 | Open |
| M | An internal "weighted aggregate argument shape changed" error appeared once for a reader during a concurrent `COPY`; not reproduced alone. | `fix/finance1` (merged) | W2 | Open | 
| M | Unsupported and worked around: window function inside an aggregate, `last() OVER`, `corr() OVER`, `TABLESAMPLE`, `WITH RECURSIVE`, named cursors. Cursors and `WITH RECURSIVE` are on `fix/catalog4`. | `fix/finance1` | U1 to U7 | Open |
| L | Documentation says `RIGHT`/`FULL JOIN`, `INTERSECT`/`EXCEPT`, `QUALIFY`, `PIVOT`, `LATERAL`, correlated subqueries and `RANGE` frames are missing; they all work. Real feeds stamp ns but clients see us. Documentation sweep queued. | `fix/finance1` | sections 4 and 10 | Open | 
| M | Follow-up from the closed DROP/CREATE power-cut finding: build a purpose-built fsync-frontier-aware durability test and make `verify-data` flag a column set of unequal length. | job 7 follow-up | `docs/review-safety2.md` section 4 | Open |
| L | Follow-up from the closed Raft fatal-stop: consolidate the duplicated `.sidx.tmp`/`.gidx.tmp`/`.parted.tmp`/`.sql.tmp`/`.checksums*.tmp` skip lists (now spread over snapshot and backup code) into one helper; close the 1 s `core_fatal_cause` poll gap. | open | `docs/review-raft-fatal.md` section 9 | Open |

### 8.2 On unmerged branches
 
Rows written before 2026-12-16 08:00 may say a fix round is "running": all of those rounds have ended; section 4 has the current state of each branch.

| Sev | Branch | Problem | Status |
|---|---|---|---|
| M | roles | Open: SQL `PREPARE`/`EXECUTE`, materialized views and cursors with privileges; 100-round race, 300 kill tests and Raft failover during role DDL not rerun. Round-6 fixes (global lock, OWNER TO, view column lists, racing logins) on the branch. | Open |
| H | tiering | `ADD COLUMN` on a moved partition leaves a stale schema and the server refuses to restart; explicit transactions are not covered by the move guard, so a move can poison log replay. | Open |
| M | tiering | Writer fence held for the whole copy, so inserts stall for the whole move; rate limiter floor and raw permission error need fixing. | Open |
| H | own-data | Duplicate primary key on a replicated keyed clustered table with a unique index under 24 sessions plus `SEAL` and DDL; one run  poisoned the node (`UpdateCommit layout mismatch`). Review found it reliably reproducible on the fixed branch; the own-data merge did not close it. | Open |
| M | perf round 3 | Window "already ordered" skip lacks the row-id tiebreak the parallel path has. | Open |
| H | time zones | `date_trunc('millennium')` NULL before 2000; `extract(epoch FROM interval)` uses a 360-day year; `date_part`/`extract` accept combinations PostgreSQL rejects; temporal casts too permissive; `infinity` literals rejected. | Fixed on fix/tz6 (In review) |
| M | time zones | `make_time` missing; SQLSTATE classes; `justify_*` form; `AT TIME ZONE 'localtime'`; boundary timestamps; pgjdbc `getObject()` on interval; untyped parameter inferred as `timestamptz`. | Fixed on fix/tz6 (In review) |
| H | matviews | After a refresh every `SELECT` on the view failed forever with 40001; fixed on `fix/matviews3` (publish removes only the name, not the live handle). | Fixed on fix/matviews3 (In review) |
| M | matviews | Fixed on `fix/matviews3`: old binary opening a directory with a matview said "table not found" instead of refusing to start; round  1's ten high findings verified fixed. Format version 3 conflicts with `fix/catalog4` (8.1). | Fixed on fix/matviews3 (In review) |
| M | online backup | Open: concurrent backups to one destination can delete a successful one; plain verify trusts CRC32C alone; restored backups report `applied_seq=0`. Round 5 fixed missing-column refusal, coverage accounting, symlink refusal and source-corrupt markers. | Open |
| M | transactional DML | Phase 1 (UPDATE, DELETE, TRUNCATE in explicit transactions, WAL kind 38) is on `main` (`1983d3b`). Open: phase 2 DDL inside transactions, keyed `COPY`, `ON CONFLICT` on keyed disk tables, shadow-commit replication. | Open |
| ? | version gate | Needs independent review. | Fixed on feat/version-gate (In review) |
| H | speed | The catalog branch (`fix/catalog4` merged with main) makes the seeded fuzz test's iteration 561, an 8-way self-join, take 13-14 s; the same test passes on pristine main in 22 s in total. Deterministic on dev-02, dev-03 and a targeted rerun. A planner/executor regression; blocks the catalog merge. Round 6 (Ember) running. | `fix/catalog4` | `docs/catalog5.md` | Open (job running) |
| H | replication | `ALTER TABLE ... ADD COLUMN ... DEFAULT '<new symbol>'` interned the default on the leader before propose: leader dictionary `@52` vs followers `@56`, then SEAL/COMPRESS diverges (found by the COMPRESS round-2 worker, confirmed on pristine `main`). Fixed on `fix/compress1` (leader prebuild inside the gate+barrier); residual: leader step-down during the gated prebuild can orphan-intern one dictionary entry. | `fix/compress1` | `docs/compress1.md` round 2 | Fixed on fix/compress1 (round-2 review running) |
| L | durability | A same-length byte flip inside an uncheckpointed (no `.checksums` sidecar yet) partition is not detected by `verify-data`, with or without the heal marker; it is detected at the next checkpoint/seal. Pre-existing blind spot found by the power-loss round-3 review; accepted and documented, fix only if sidecars can be written earlier. | `src/partition.rs` | `docs/review-powerloss6.md` | Open |
| L | replication | Leader step-down during the gated ALTER ... ADD COLUMN DEFAULT 'new symbol' prebuild leaves one orphan dictionary entry on the restarted old leader (92 vs 91 symbols); no committed data or layout divergence. Full cure is a detached interner plus publish-time rebuild. | `fix/compress1` | `docs/review-compress2.md` | Open (accepted residual) |
| L | testing | `src/repl/record.rs`/`apply.rs`: stale `// Kind 33:` comment on the WAL kind 37 handler (constraints branch). | `src/repl/apply.rs` | `docs/review-constraints4.md` F2 | Open |
| M | catalog | pgjdbc `DatabaseMetaData.getIndexInfo` omits secondary UNIQUE indexes (PG control returns them). | `src/pg/catalog*` | `docs/review-constraints4.md` F1 | Open (catalog branch) |
| H | replication | `fix/compress1` combined with constraints: the statement-time PK/UNIQUE check resolves detached arena symbol ids against the LIVE dictionary: false `23505` (6/6 trials with a concurrent autocommit writer) and a missed duplicate until COMMIT (PG rejects at the statement). Found by the combination review; NOT on main (compress1 unmerged). Fix: round 3 `ses_emcmp3` (fix/compress1). | `src/sql/explicit_tx.rs:1635` | `docs/review-cc.md` F1, F2 | Open (compress3 in progress) |
| H | time zones | Bound parameters and `executemany` bypass the TIMESTAMP-to-TIMESTAMPTZ session-zone assignment cast: under a non-UTC zone the stored instant is wrong (5.5 h in the probe). Fixed on `fix/tz6` round 9 (702-case differential, 0 mismatches), second Hy4 review `ses_hy4rtz9` running; unmerged. | `fix/tz6` | `docs/review-tz8.md` F1, `docs/tz7.md` | Fixed on fix/tz6 (review running) |
| M | cluster | Raft power-loss recovery: after a power cut the leader had `applied_seq=87415 < wal_last_seq=87416` and writes returned 40001 for 67-101 s (one update 220.8 s, ~4 min restart-to-ready) in 6 stalls on the quiet soak. Documented in SAFE-USE as retry-with-backoff; needs its own investigation. | `src/repl` recovery | `docs/soak2.md` | Open |
| L | clients | FIXED on `fix/catalog4` (catalog8, review `ses_hy4rct8` running): pgjdbc NPE (pg_type 705/17/1001 rows), `setDate` (OID-0 inference), getIndexInfo secondary UNIQUE; still open: asyncpg typed Describe params (`int2[]`/`oid[]` pg_type) and a date off-by-one via the +01 timestamp-text path into DATE. Was: pgjdbc `setTimestamp`/bare `SELECT ?` throws an NPE (`TypeInfoCache.getSQLType:336`): ES reports parameter OID 705 (unknown) but virtual `pg_type` has no 705 row; likely a one-line fix (add `(705,'unknown')`). asyncpg typed temporal parameters rejected: Describe returns OID 705 for ALL parameters (`get_parameter_types` in `src/pg/mod.rs`) instead of PostgreSQL's contextual inference (a real feature). pgjdbc `setDate` into a DATE column also fails (`invalid input syntax for type timestamp: "2024-06-15 +00"`). Reproducers in `scripts/tz9/`. Assigned to catalog round 8. | `src/pg/mod.rs`, virtual pg_type | `docs/tz7.md` tz9 | Open |
| L | sql | Duplicate arbiter key inside ONE `ON CONFLICT DO UPDATE` statement returns SQLSTATE 23505 here, PostgreSQL returns 21000 ("cannot affect row a second time"); outcome class and final state match. | `src/sql/exec.rs` | `docs/onc1.md` | Open |
| M | speed | `fix/catalog4` extended-protocol point SELECT is still 2.5-3.1% slower than main after round 7 (ext_param -3.1%, ext_prepared -2.5%, simple +0.3%); two per-Parse costs removed, residual about 8 us/execute not isolated. Hard rule: above +2% must be fixed or explained; reproducible > +3% blocks the merge. Round 8 (hunk bisect, negative controls, conflicts with main) pending. | `src/pg/mod.rs`, `src/sql/pg_compat.rs` | `docs/catalog5.md` catalog7 | Open (catalog8 owed) |
| M | testing | The regression test added by slowcpu1 for the follower symbol-flush bug (`transactions_repl`) passes 10/10 even with the flush REMOVED from the merged tree (it only fails against the older 7491fff build): it is not a guard. Strengthen it (force the BufWriter-not-yet-flushed window or assert on the sym file before restart) and show it fails with the flush removed. | `tests/transactions_repl.rs`, `src/repl/apply.rs` | `docs/review-ss1.md` F1 | Open |
| L | testing | The soak integration checker cannot tell `min` from `max` in `live_row_count` (the read watermark caps reads); only the unit negative control is valid. | `scripts/job9_soak` | `docs/review-ss1.md` F3 | Open |
| L | compress | (bisected by review-cc2: the apply-gap class is PRE-EXISTING on main: FAIL runs on both branch and pristine) Big 60-cycle proof attempt 1 on the COMPRESS branch FAILED once (one-row apply gap at index 1242, node1 failed-stop) while another harness ran on dev-03; the rerun passed. Not bisected. Re-review (`ses_hy4rcc2`) must reproduce or explain, and bisect against pristine if it recurs. | `fix/compress1` | `docs/compress1.md` compress3 | Open (review running) |
| H | cluster / symbols | PRE-EXISTING on main and `fix/onc1`: rolling back an explicit-tx statement that interned new symbols leaves Raft node dictionaries diverged (leader 20 B vs followers 14 B). `fix/compress1` (detached arena) is the fix; verify after its merge. | `fix/compress1` | `docs/review-onc1.md` F2 | Open (fix on fix/compress1) |
| M | transactional DML | SAVEPOINT + upsert interplay differs from PostgreSQL in some rollback shapes (onc1 F3); duplicate-key class for multi-row same-key `ON CONFLICT` is `23505` where PostgreSQL gives `21000` on both trees. | `fix/onc1` | `docs/review-onc1.md` F3 | Open |
| M | merge | MERGE CONDITION: when `fix/compress1` lands after `fix/onc1`, the Phase-2 symbol snapshot refresh in the upsert path must use the stable detached/overlay snapshot (`docs/review-onc1.md` section 3.2: four hunks: stable snapshot across the Phase-2 loop; `explicit_tx_dict_ids` + `returning_result_in` for disk UPDATE RETURNING; drop duplicate live interning in upsert RETURNING; mem twin). A plain textual merge can resolve the wrong symbol. | `fix/compress1` | `docs/review-onc1.md` 3.2 | Open (blocker for compress merge) |
| L | flaky test | `review_catalog::backend_pid_matches_activity` failed once under load in the slowcpu1+soak2 gate run (passes 10/10 alone); probably registry registration races the first `pg_stat_activity` read. | `tests/review_catalog.rs` | gate 2026-12-18 | Open |
| H | speed | `fix/tz6` tz9: UPDATE row-rewrite applies `from_value_for_def` + `convert_temporal_ns` to every copied value: +23.6% throughput regression, +36.6% fixed-count (60 UPDATEs 3.010 s vs 2.203 s). The author's speed table (+0.18%) missed it (time-based metric): add a fixed-count metric to the standard speed method. Round 10 fixed it (+24.2% to -0.11%; identity arms skip the zone lookup, constant SET memoised); third review: F1 RESOLVED (+0.07%), correctness clean, NEW write-path regressions (next row). | `src/sql/exec.rs` | `docs/review-tz9.md` F1, `docs/tz7.md` tz10 | Fixed on fix/tz6 (see next row) |
| H | restructure | The B0 splitter tool is NOT yet safe to use on real files: two mutations pass every proof (generic impl body swap; `#[cfg]` line re-attached to another item), parser crashes on 9 real files, 29 clippy unused-import errors, feature-off gate is a no-op and `--lib --no-default-features` fails on main (`roles.rs:1488`), speed neutrality unproven. Round 2 DONE (all findings fixed, 12/12 + 6 mutations caught, 8 big files split clean on dev-02, one-line `roles.rs` cfg fix); second review NO-GO for unattended use (`docs/restructure/review-B0r2.md`): the crate scan ignores `#[path]`/include-only callers and prunes a needed `pub(crate)` re-export while ALL built-in proofs pass (caught only by `cargo check`), the feature matrix checks 6 of 8 combinations, the proofs trust the manifest `edits` (visibility widening invisible), one-line inline `#[cfg(test)] mod` breaks a proof, exec split took ~9.5 min under load; everything else proven (12/12, 11/12 new attacks, all eight maps compose, suite 2,479/0/25). Round 3 `ses_emb0` running (compile proof inside the tool, all feature subsets, derived edits, indexed scan), then the exec.rs split steps. | `tools/restructure/` | `docs/restructure/review-B0.md`, `review-B0r2.md` | Open (round 3 running) |
| H | cluster | Raft fence/vote circular deadlock in a 2-node cluster: a node whose log was wiped but whose `.raft_meta.json` survives (`committed=5145`) is FENCED and never votes (`src/repl/raft.rs:~3694`); the fence lifts only via the leader's AppendEntries (`:~3680`) but the leader (after restart) campaigns forever (vote term 245) because the fenced follower will not vote: stall > 5 min, 0 syscalls on the follower. From main's power-loss heal, NOT snap1; wedge3 avoids it only because it predates the fence. Fix sketch: a fenced node may vote for a candidate whose log covers the fence commit point. Workaround: wipe the sibling `.raft_meta.json` with the data dir. Reproducer `tools/review-harness/snap2/arm1_phase2_wipe.py`. FIXED on `fix/fence1` (persisted fence point, component-wise vote coverage, durable 2-node e2e, matrix 30/30); safety review GO (`docs/review-fence1.md`: 3 unsafe variants caught, 60 power-loss cuts 0 failures, 5-node/partition/torn meta clean, speed +0.4%); gates running. | `src/repl/raft.rs` | `docs/snap1.md` snap2 S1, `docs/fence1.md` | Fixed on fix/fence1 (gates running) |
| H | replication / reads | `fix/compress1` F4: 10 of 11 in-block read paths (SELECT/WHERE pruning/GROUP BY/ORDER BY/JOIN/etc. inside an explicit tx with the detached dictionary active) mis-render a post-BEGIN committed row whose live symbol id aliases the first arena id (wrong results; absent on main; PG-oracle confirmed). Fix: one tagged/resolver design for all block reads, a test per path. Round 4 DONE (tagged dual snapshot, onc1 section 3.2 hunks applied, diff_f4 N=1,140 0 mismatches; found and fixed its own SAMPLE BY 4x regression, not re-measured): third review `ses_hy4rcc3` running (speed first). | `src/sql/explicit_tx.rs`, `src/sql/exec.rs`, `src/sql/catalog.rs` | `docs/review-cc2.md` F4 | Fixed on fix/compress1 (review running; blocks the COMPRESS merge until GO) |
| L | cluster / symbols | F3 (orphan symbol after kill -9 during the gated ALTER prebuild) measured at 10 kill points: verify-data 0/10, no dictionary or DISTINCT leak, INSERT read-back OK: ACCEPTED limitation (dictionary space only). | `fix/compress1` | `docs/review-cc2.md` F3 | Accepted limitation |
| H | speed | (FIXED on fix/catalog4, review running) `fix/catalog4` extended-protocol point SELECT was REPRODUCIBLY slower: fixed-count N=20,000 +5.04% / +4.75% (ext_param / ext_prepared), throughput -4.66% / -3.10%, 9 of 9 alternations, main/main control within +-1% (`docs/review-cat8.md` F1, NO-GO). Catalog9 isolated it (bare-`tableoid` catalog snapshot per statement = 84%) and fixed it lazily: fixed_param_20k +0.02% with the reviewer's method; final focused review `ses_hy4rcat9` running. | `src/pg/mod.rs`, `src/sql/pg_compat.rs` | `docs/catalog5.md` catalog8 | Open (review running) |
| M | cluster | Snapshot streaming review follow-ups (not blockers): F1 the snapshot install writes meta before the install finishes and does not roll the meta back on failure (fail-safe today); F2 `term_leaders` merge not validated and no in-flight vote tracking before the meta write; F3 manifest lookup is linear (use a HashMap); F4 bound a chunk `data_len` to 32 MiB; F8 spurious `admin timeout` on a healthy add-node. Runtime repros for F1/F2 and wire-level reorder/duplicate/delay/drop injection not done. | `src/repl/raft.rs`, snapshot code | `docs/review-snap2.md` | Open |
| L | speed | Snapshot branch: no 3-node steady-state insert A/B (replicas=1 and 2) and no formal same-session main/main control (laptop slots held by other workers); the +2.8% executemany reading is within the identical-binary spread (~4%). | `fix/snap1` | `docs/review-snap2.md` R6 | Open |
| M | catalog | Table-level constraints in CREATE TABLE are refused with `0A000 unsupported SQL: table constraints in CREATE TABLE` (`PRIMARY KEY(a,b)`, `UNIQUE(c)`, `CHECK(c>0)`; PG 18.7 accepts); column-level forms work. To be classified (constraints area?) by catalog9: pre-existing on main? | `src/sql/plan.rs` CREATE TABLE | `docs/review-cat8.md` F2 | Open |
| L | catalog | `information_schema.columns.data_type` for `numeric(12,2)` renders `numeric(786434)` (typmod decode; `atttypmod` itself matches PG). | `src/sql/pg_compat.rs` | `docs/review-cat8.md` F2a | Open (catalog9) |
| L | catalog | `acldefault` returns the relation letters `arwdDxt` for object types `S`, `f`, `d` (only `n`/`T` return `UC`); PG18 differs per type. | `src/sql/expr.rs` | `docs/review-cat8.md` F3 | Open (catalog9) |
| M | roles | Role alice can `CREATE TABLE` in `public` (PG 18 restricts CREATE in `public` to the schema owner by default); to confirm against the oracle and classify with the roles area. | `src/sql/roles.rs` | `docs/review-cat8.md` F4 | Open (needs PG comparison) |
| M | compress | Accepted edge on `fix/compress1` round 4: a same-text staged+committed symbol twin may MISS on raw-id paths (never aliases to a wrong string). Review cc3 must find a wrong-answer case or accept. | `src/sql/catalog.rs` | `docs/compress1.md` compress4 | Open (review cc3) |
| H | speed | `fix/tz6` after tz10 (NO-GO `docs/review-tz10.md`): write-path regressions vs byte-exact main: `INSERT ... SELECT` +30.1% (F2), `ALTER ADD COLUMN timestamptz DEFAULT` fill +405% (F3; zone-sensitive DEFAULT became a per-row Expr), text `COPY` +4.8% (F4), 200x1000-row multi-row INSERT +5.3% (F5); the UPDATE F1 is resolved. Fix plan: per-column conversion plan hoisted out of per-value loops; statement-constant defaults evaluated once. Round 11 result: ALTER fill 0.00%, multi-row INSERT -4.9%, UPDATE varying 10x faster, two REAL replication/typing bugs found and fixed (`now()` typed timestamptz; follower ALTER fill replay uses leader-resolved instants); STILL OVER: INSERT..SELECT +5.2%, text COPY +5.7% (N=9). Round 12 `ses_emtz9` running (chunk-level constant hoist, single-pass timestamp parse, 200k-string parser fuzz). Upsert DO UPDATE speed still unmeasured. | `src/sql/exec.rs`, `src/sql/plan.rs`, `src/pg/copy.rs` | `docs/review-tz10.md` F2-F5 | Open (tz11 running; blocks the tz6 merge) |
| H | cluster | After the fence fix the big purge/snapshot shape (1.5 GiB COPY + DELETE, 2-node, resumed leader) STILL stalls in the snapshot-transfer layer (vote term stable, fence point preserved, no campaigns). Classified by the author as pre-existing snap1/wedge3 territory, NOT verified on pristine before snap1: the fence review must check main before/after snap1. | `src/repl/raft.rs` snapshot transfer | `docs/fence1.md` R4b | Open (review checks) |
| L | cluster | Legacy fenced nodes (no recorded `fenced_committed`) still never vote: operator must reset in a 2-node cluster; both-fenced = deadlock by design (operator action). To document in OPERATIONS. | `docs/OPERATIONS.md` | `docs/fence1.md` | Open |
| M | speed | `fix/compress1` after compress4 (review cc3 NO-GO on speed ONLY, `docs/review-cc3.md`): in-block explicit-transaction symbol reads (`GROUP BY sym` / window by sym inside `BEGIN`) are 25.4% slower than main (7/7 rounds, control 1.9%): the dual symbol snapshot sets `has_overlay()` and disables dictionary-encoded result columns. Everything else passes (differential N=1360, 20 of 22 workloads parity or faster, ops, suites 2,503/0/25). Round 5 `ses_emcmp3` running. | `src/sql/catalog.rs`, `src/sql/exec.rs` | `docs/review-cc3.md` F-1 | Open (compress5 running) |
| L | cluster | Snapshot install does not lift the fence: with no new writes a node can stay fenced-but-voting (no committed data loss) (review fence1). | `src/repl/raft.rs` | `docs/review-fence1.md` | Open |

### 8.3 Decisions waiting for the owner 

All items below have Status `Owner decision` unless noted.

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
| 2026-12-16 | clustering walkthrough (code reading) | **Raft snapshots hold the whole database in RAM.** `build_snapshot` reads every file into one `Vec`, clones it and caches a copy until the next snapshot; a data set larger than free memory could get a node killed. Likely fix: keep the snapshot  on disk (same job as the row above). | H | Open, from code, not reproduced, memory use not measured |
| 2026-12-16 | clustering walkthrough (code reading) | The Raft snapshot time limit is openraft's default 200 ms (`install_snapshot_timeout` unset); a follower slower to install looks failed to the leader, which drops and resends. Whether a retry succeeds is unknown. | M | Open, from code, effect unverified |
                                                            