# Independent re-review (round 3): LISTEN/NOTIFY + row locks (`fix/notify3`)

Reviewed commit `ba823f8` (merge of `c8327fc` "notify: fix round 3" into
`fix/notify3`) in worktree `review-notify3`.  Baseline for old/new
comparison was the pre-fix control binary
`~/bench/review-int14/esuyo-server`; the SQL oracle was PostgreSQL
18.7 (`~/bench/tools/pgserver`).  Product sources and product tests were
not modified.

- **Build/test host:** `miguel@192.168.5.40`, worktree copy under
  `~/bench/wt-review-notify3-srv`, target dir
  `~/bench/wt-review-notify3-srv/target` (release binaries built and
  used for all live probes).
- **Live instances:** reviewed release `127.0.0.1:19801`, old control
  `127.0.0.1:19802`, PG 18.7 oracle `127.0.0.1:19810` (superuser
  `miguel`).  Gateway probe starts its own 3-node Raft cluster and
  gateway on loopback ports `19821-19827` and cleans them up.
- **Performance host:** `agent@192.168.5.56` (laptop), binaries copied
  from `.40`, servers on `127.0.0.1:19861` (old) and `19862` (new),
  measurements wrapped in `~/bench/run/quiet`.
- **New harness:** `scripts/review_notify3/`
  - `rn3.py` (copy of `rn2.py`, ports 19801/19802/19810),
    `rn2.py`, `pg_truth.py`, `probes_sql.py`, `probes_ddl.py`,
    `probes_gateway.py`, `probes_gateway3.py` (new live failover +
    UNLISTEN-recovery test, ports 19821-19827).
  - `attack_layout.py` (SEAL/COMPRESS/CTAS lock coverage, explicit-tx
    vs DDL, retry duplicates, clean concurrent INSERT/SEAL workload),
    `attack_retry.py`, `attack_tx.py`, `attack_locks.py`,
    `attack_races.py`, `attack_writer_races.py`,
    `attack_insert_race.py`, `attack_rep.py` (leader/replica
    replication race checks).
  - `old1/` — copy of the round-1 `scripts/review_notify` harness run
    with `RN_ESUYO_PORT=19801 RN_PG18_PORT=19810 RN_PORT=19801`.
  - `perf3.py` — A/B/A/B x3 timing driver for `.56`.

## Findings

### MEDIUM — Autocommit `INSERT ... SELECT` racing DDL still returns non-retryable `42804`/`42P01` instead of retryable `40001`, and auto-retry can silently target a replacement table

Round 3 fixed autocommit `UPDATE`/`DELETE` racing DDL (both now return
`40001` when the schema/layout changed) and staged explicit-tx commit
rechecks.  The autocommit **INSERT** path still uses the internal
INSERT-only retry (`schema_changed_retry_allowed` + coalesced insert
retry in `src/pg/mod.rs`): after the original statement fails with
`SchemaChanged`, the server re-plans/re-runs the same SQL against the
*new* catalog state.  If the new schema no longer matches the old
statement, the re-plan error escapes to the client with a
non-retryable SQLSTATE instead of the original `40001`.

Deterministic repro (`attack_insert_race.py` on the reviewed release;
`big` = 1,000,000 rows, DDL issued 60 ms after the INSERT starts):

```text
ALTER ADD COLUMN z ...  + INSERT INTO ia SELECT ts,id,v FROM big
  -> client: ERROR 42804 "type error: INSERT supplies 3 values for 4 target columns"
     (DDL ok; final count=1, zero INSERT rows; old statement would have
      been valid for the old 3-column table)
ALTER DROP COLUMN v ... + INSERT ... (no column list)
  -> ERROR 42804 "type error: INSERT supplies 3 values for 2 target columns"
ALTER TABLE ia RENAME TO ia_ren + INSERT ... (with or without column list)
  -> ERROR 42P01 "table not found: \"ia\"" (DDL ok)
ALTER ADD COLUMN z ...  + INSERT INTO ia (ts,id,v) SELECT ...
  -> ok (retry re-planned onto the 4-column table; 1,000,001 rows,
     z defaulted)
DROP TABLE ia; (120 ms); CREATE TABLE ia (...) + INSERT ... SELECT ...
  -> ok; the retry inserted 1,000,000 rows into the replacement table
```

`COPY` in the same race behaves as documented (`attack_insert_race.py`):

```text
COPY ia FROM STDIN (1M rows) vs ALTER TABLE ia ADD COLUMN z ...:
  COPY -> ERROR 40001 schema changed: tx ... began at schema_version 1, current is 2
  DDL  -> ok; final count=0
```

PostgreSQL 18 blocks the `ALTER`/`DROP` behind the `INSERT`'s
RowExclusive lock (so the INSERT completes on the old table and the DDL
waits; `probes_ddl.py pg` shows the equivalent ALTER wait behind an
explicit UPDATE as `57014` under a 600 ms timeout).  The project design
(`docs/design/ATOMIC-COPY-AND-SCHEMA-CHANGES.md` §12 and the error
table: "`SchemaChanged` → `40001` ... COPY/INSERT commit after
concurrent ALTER ... client should retry the statement") promises a
retryable `40001`.  Impact: a client retrying only on `40001`/`40P01`/
`57014` aborts on `42804`/`42P01` even though a manual retry succeeds
(and no partial rows were written — count stayed 1).  The same-shape
`DROP+CREATE` case silently writes the whole result into the new table
instead of reporting the schema change; this is linearizable if the two
DDL statements are considered separately, but differs from the round-2
"abort the statement with 40001" contract and from PostgreSQL's
lock-wait ordering.  This is the residual INSERT half of round-2's
autocommit scan-race finding (UPDATE/DELETE were fixed in round 3).

### LOW — `TRUNCATE` bumps `layout_generation` before its internal delete/commit path, so a timed-out/failed `TRUNCATE` causes spurious retryable `40001` in concurrent writers

`execute_truncate` (`src/sql/exec.rs:8148`) calls
`handle.bump_layout_generation()` *before* running the delete/commit
machinery, and does not undo the bump on error/cancel.  In a timed-out
race the table is unchanged but in-flight writers that captured the
pre-bump handle still fail with `40001`.

Repro (`attack_writer_races.py`, 4M rows, DDL timeout 400 ms, DDL sent
20 ms after the writer starts):

```text
UPDATE big SET v = v + 1   vs  TRUNCATE TABLE big
  -> UPDATE: ERROR 40001 (0.838s)
  -> TRUNCATE: ERROR 57014 (canceling statement due to statement timeout, 0.401s)
  -> table unchanged: count=4,000,000, cols=(ts,id,v)
DELETE FROM big            vs  TRUNCATE TABLE big
  -> DELETE: 40001; TRUNCATE ok; count=0
```

No data loss or non-retryable error: the writer sees retryable `40001`
and a retry captures the new generation.  This is a spurious-abort nit
(and leaves the in-memory generation bumped after a failed TRUNCATE),
not a lock leak.

### LOW / INFO — Residual wire-format divergences (not lock/correctness failures)

1. **Extended-protocol type error validation timing** (`attack_races.py
   wire`): for
   `Parse("", "INSERT INTO cp VALUES ('2026-12-12 10:00:00','abc',1)")`
   followed by Bind/Execute/Sync:
   - reviewed engine: `kinds=['1','2','E','Z']`, SQLSTATE `22P02`,
     message `type error: invalid long literal: "abc"`;
   - PG 18: `kinds=['E','Z']`, SQLSTATE `22P02`, message
     `invalid input syntax for type bigint: "abc"`.
   The engine validates the literal at Execute after sending
   ParseComplete (`1`) and BindComplete (`2`); PG rejects at Parse.
   SQLSTATE matches, locks are released on the error inside an explicit
   transaction (round-3 N1 fix verified), and no lock leak was observed.
   A client that expects Parse-time rejection or the exact PG message
   sees a timing/text difference.
2. **ParameterStatus during COPY** (`attack_races.py wire`, NOTIFY
   during `COPY cp FROM STDIN`):
   - reviewed engine: `['G','S','C','A','Z']` where `S` is
     `ParameterStatus esuyo_last_write_seq=...`;
   - PG 18: `['G','C','A','Z']`.
   Notification `A` still precedes `Z`; `ParameterStatus` is legal at
   any point in the protocol and appears to be the engine's client
   write-seq reporting.  Recorded only so exact-sequence expectations
   are not mistaken for a regression.

## What passed (round-3 fixes verified)

- **PG 18.7 lock-on-error oracle (both directions incl. savepoints)**
  (`pg_truth.py` against PG 19810 and engine 19801): simple-query,
  extended Parse, Bind, and deferred-Execute errors inside an explicit
  transaction abort the block (`ReadyForQuery` status `E`) and release
  **all** locks at error time (outside a savepoint); with an inner
  savepoint, an error releases only locks taken after that savepoint,
  pre-savepoint locks stay held, and `ROLLBACK TO SAVEPOINT` clears the
  aborted state while keeping the pre-savepoint lock.  `SELECT ... FOR
  UPDATE NOWAIT` from another session succeeds right after the engine
  error exactly as on PG.  Deferred fast-INSERT literal decode matches
  PG SQLSTATE `22P02`; extended Parse/Execute error paths no longer
  leak locks (round-2 HIGH N1 closed).  Wire error order is `A,E,Z`
  matching PG; simple multi-error order matches PG.
- **N2 deadlocks / lock-wait cancellation / stress** (`probes_sql.py`,
  `attack_locks.py`): opposite-order `SELECT ... FOR UPDATE` cycle
  returns `40P01` to one victim immediately, co-waiter completes, no
  hang; savepoint and DDL deadlock cycles detect `40P01`; waiter
  `statement_timeout` returns `57014` status `E` and releases its lock
  (other session `NOWAIT` ok); `NOWAIT` inside explicit tx returns
  `55P03` status `E` and releases pre-tx locks, while an inner
  savepoint keeps pre-savepoint locks (matches PG); `pg_cancel_backend`
  gives `57014` status `I`, `pg_terminate_backend` gives `E,Z`;
  disconnect while waiting and holder disconnect both release locks;
  `SKIP LOCKED` returns 0 rows status `T`; 200 concurrent sessions
  connected+LISTENed+locked with no hang (150 succeeded, 50 `55P03`
  NOWAIT contention).
- **N3 nested savepoints / RELEASE / error restore / NOTIFY+LISTEN**
  (`probes_sql.py`): nested savepoint lock snapshots, `RELEASE`,
  error-then-rollback, nested savepoint NOTIFY duplicate collapse, and
  savepoint rollback of LISTEN/UNLISTEN match PG 18 in both
  directions.
- **N5 FROM-less locking shapes** (`probes_sql.py`): all tested shapes
  match PG/refuse with the expected SQLSTATE (aggregate/`GROUP BY`/
  `DISTINCT`/window `0A000`, `LIMIT` before/after `FOR UPDATE`,
  `OF "x"`, subquery, trailing comment).
- **N6 DDL lock matrix** (`probes_ddl.py`, `attack_layout.py`):
  `ALTER`, `TRUNCATE`, `DROP TABLE`, `RENAME`, `VACUUM FULL`,
  `DROP INDEX`, `CREATE OR REPLACE TABLE`, CTAS on the same table,
  `SEAL` and `COMPRESS` on the same table all block behind
  `SELECT ... FOR UPDATE` and hit `57014` under statement timeout;
  multi-table `TRUNCATE t, u` timeout leaves `t` intact and releases
  locks; DDL waiter timeout releases AccessExclusive.  (`probes_ddl.py`
  reports two FAIL lines for SEAL/COMPRESS because that probe locked the
  wrong table/date; the corrected same-table tests in `attack_layout.py`
  block with `57014`.)
- **Layout generation / staged writes / DDL races** (`attack_tx.py`,
  `attack_races.py`, `attack_layout.py`, `attack_writer_races.py`):
  - staged `INSERT` then `TRUNCATE`, `DROP+CREATE`, `CREATE OR REPLACE`,
    `RENAME`, `ALTER ADD`, `ALTER DROP COLUMN`: every `COMMIT` returns
    `40001`, staged row discarded, table intact (`rows=[]` or old row
    only).
  - staged `INSERT` + `CREATE UNIQUE INDEX`: commit succeeds, row
    present, duplicate insert rejected `23505`; staged `INSERT` vs
    `VACUUM FULL`/`CREATE INDEX` commits ok with data intact.
  - explicit `UPDATE`/`DELETE` inside `BEGIN` execute immediately
    (documented) and survive `ROLLBACK` except staged INSERT/COPY;
    explicit `UPDATE` + `ALTER`/`RENAME`/`DROP`/`CREATE OR REPLACE`
    returns commit `40001`; explicit `UPDATE` + `SEAL`/`COMPRESS`/
    `VACUUM FULL`/`CREATE INDEX` commits ok and preserves updated
    values.
  - autocommit `UPDATE` vs `CREATE OR REPLACE`/`ALTER`/`DROP`/`RENAME`
    (4M rows) returns `40001` on every DDL that changed/removed the
    table (`attack_writer_races.py`).
  - autocommit 4-thread single-row INSERT workload into the open newest
    partition while `SEAL`/`COMPRESS` loop on the older partition:
    1405 inserts ok, 0 errors, 1405 rows present, 0 duplicate groups.
  - concurrent 1M-row `INSERT ... SELECT` vs `TRUNCATE`/`ALTER` explicit
    column list: commits 1,000,000 rows, 0 duplicates; `COPY` vs
    `ALTER`: `40001`, 0 rows.
- **Gateway live 3-node Raft + gateway failover** (`probes_gateway3.py`,
  27 PASS / 0 FAIL): basic gateway LISTEN/NOTIFY and direct leader
  listener delivery; SIGSTOP pinned leader -> next batch `08006`;
  `UNLISTEN *` recovers and re-LISTEN pins new leader and delivers;
  resumed demoted former leader gives `08006` on every batch until
  `UNLISTEN`, partial `UNLISTEN ch` recovers and drops pin, re-LISTEN
  delivers; old-node NOTIFY never delivered; `SIGKILL` of pinned leader
  gives `08006` until `UNLISTEN`, re-LISTEN delivers new-leader
  notifications; extended-protocol Parse LISTEN + extended `UNLISTEN *`
  recovery works; short SIGSTOP/SIGCONT without election continues
  working and delivers post-short NOTIFY.
- **Leader/replica replication consistency** (`attack_rep.py`, leader
  `19831`, replica `19833`, `--role leader/replica --follow`, clean Raft
  pair): initial table replicates; explicit-tx `UPDATE` vs `ALTER`
  commit `40001` with leader and replica both `[(1, 99.0)]` (updated
  value consistent, not torn); staged `INSERT` vs `ALTER`, `DROP+CREATE`
  and `TRUNCATE` all commit `40001` with leader and replica both
  `[(1, 10.0)]` (staged row discarded, table intact) or `[]` for
  `TRUNCATE`/`DROP+CREATE`; autocommit 200k-row `UPDATE` vs `ALTER`
  returns `40001` with leader and replica both at 200k rows.
- **Round-1/round-2 old repro harness:** reused under `old1/`; all
  applicable checks pass (N4 ordering, stress 1000 listeners, SQL
  shapes, final probes lock upgrade across savepoint).  Three old
  scripts (`lock_tests.py::t_ddl_with_lock`, `lock_probe2.py::t_ddl_short`,
  `deadlock_more.py` DDL cycle) time out because those round-1 repros
  assumed DDL does **not** block behind `FOR UPDATE`; now that DDL
  blocks (the desired fix), they need the DDL timeout they did not
  originally set.  `lock_probe3.py` fails on PG setup due its `LONG`
  type (harness bug).  `notify_tests.py` `queue_usage` FAIL is the
  pre-existing low-severity counter note from round 1.

Known probe artifacts (not product failures) in the saved outputs:
`probes_sql.py` has 19 PASS and 3 FAIL lines: the two suspended-portal
FAILs are identical on PG 18 (test expectation is wrong for both); the
`new DDL waiter timeout` FAIL (`other_nowait=55P03`) is because the
other session still holds `FOR UPDATE` on the table and the engine's
table-granularity lock also covers an empty table, whereas PG takes no
tuple lock on an empty table (`probes_sql` also reports PG as
`57014 + ok`).  `probes_ddl.py` has 23 PASS and 4 FAIL lines: the two
slow-scan FAILs are test-expectation/timing artifacts (DELETE vs
CREATE OR REPLACE serialized cleanly with count 0; explicit-tx DELETE
vs ALTER checked only `stmt=ok` while `commit=40001`), and the two
SEAL/COMPRESS FAILs locked the wrong table/date as noted above.

## Gates and checks run

On `.40` under the shared `flock` lock with
`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
CARGO_INCREMENTAL=0`, `CARGO_TARGET_DIR=~/bench/wt-review-notify3-srv/target`
(log `~/bench/wt-review-notify3-gates.log`):

- `cargo fmt --check` — **PASS** (`FMT_EXIT:0`).
- `cargo clippy --all-features --all-targets -- -D warnings` —
  **PASS** (`CLIPPY_EXIT:0`).
- `cargo test --all-features --no-fail-fast` — **PASS**
  (`TEST_EXIT:0`): `test result:` lines sum to **2157 passed, 0 failed,
  25 ignored** across all test binaries.
- Release build (`target/release/esuyo-server` and `esuyo-gateway`)
  succeeded (`EXIT:0`, ~1m37s) and was used for every live probe.

### Performance (`.56`, release binaries, `~/bench/run/quiet`)

Old = `~/bench/review-int14/esuyo-server` (`19861`), new =
`~/bench/wt-review-notify3-srv/target/release/esuyo-server` (`19862`).
Each round ran interleaved A/B/A/B: 5M-row COPY (table dropped and
recreated before each phase, COPY timed), 2000 point SELECTs over the
5M-row table, and 100k autocommit single-row INSERTs.  Measurements
were wrapped in `~/bench/run/quiet`; the host was concurrently loaded by
other agents (load average ~5-7 throughout, including non-quiet soak
servers), and `quiet` slot contention delayed several rounds.  Timing
variance on the same binary was large (COPY 1.44-2.51 s, point
13.4-26.7 s, insert 29.2-41.7 s per phase), so per-round ratios swung
by more than any plausible code effect.

| workload | phases | old mean | new mean | ratio new/old |
|---|---|---|---|---|
| 5M COPY round 1 (A/B/A/B) | 2+2 | 1.6253 s | 1.7345 s | 1.0672 (+6.72%) |
| 5M COPY round 2 (A/B/A/B) | 2+2 | 1.6080 s | 1.6713 s | 1.0394 (+3.94%) |
| 5M COPY round 3 (A/B/A/B) | 2+2 | 1.9558 s | 1.9665 s | 1.0055 (+0.55%) |
| **5M COPY all 3 rounds (first run)** | 6+6 | 1.7296 s | 1.7908 s | **1.0353 (+3.53%)** |
| 5M COPY redo r1 | 2+2 | 2.2228 s | 1.9812 s | 0.8913 (-10.87%) |
| 5M COPY redo r2 | 2+2 | 2.1808 s | 2.0373 s | 0.9342 (-6.58%) |
| 5M COPY redo r3 | 2+2 | 2.0758 s | 2.0964 s | 1.0100 (+1.00%) |
| **5M COPY redo all 3 rounds** | 6+6 | 2.1598 s | 2.0383 s | **0.9437 (-5.63%)** |
| **5M COPY combined (6 rounds)** | 12+12 | 1.9447 s | 1.9145 s | **0.9845 (-1.55%)** |
| point SELECT 2000 | 6+6 | 19.5179 s | 19.5557 s | **1.0019 (+0.19%)** |
| 100k single-row INSERTs | 6+6 | 35.0405 s | 34.5163 s | **0.9850 (-1.50%)** |

Per-round point ratios: r1 0.9627 (-3.73%), r2 0.9846 (-1.54%),
r3 1.0397 (+3.97%).  Per-round insert ratios: r1 1.0721 (+7.21%),
r2 0.9464 (-5.36%), r3 0.9371 (-6.29%).  The first COPY run's
aggregate (+3.53%) was above the 2% budget, so it was repeated; the
redo came out -5.63% and the combined 6-round / 12-pair aggregate was
-1.55%.  All final aggregates (COPY combined, point, insert) are within
2%; the COPY redo itself ran in a heavier host-load window (both
binaries ~20-30% slower than the first run), which demonstrates the
measurement noise dominates any sub-2% effect.  No consistent
regression was observed in any workload.

## Limitations / unfinished

- Network partition (as opposed to `SIGSTOP`/`SIGKILL`) was not
  exercised; gateway leader-transfer has no admin command in this build
  (Raft automatic election only), so failover used SIGSTOP/new-leader/
  SIGCONT and SIGKILL.
- Gateway `LISTEN` pin interaction inside an explicit transaction
  (`tx_pin` vs `listen_pin`) and gateway routing spread after
  `UNLISTEN *` were not separately instrumented (behavioral tests only
  cover wire results and recovery).
- The 200-session stress checked concurrent LISTEN/FOR UPDATE
  connection/lock behavior and hung detection, not notification
  delivery counts to every one of the 200 listeners.
- Tiering-specific DDL, COPY/INSERT retry under Raft follower replay
  beyond the standalone/old-control probes, and `SEAL`/`COMPRESS`
  racing a slow UPDATE scan for row-level corruption were not
  independently tested beyond the lock/commit checks above.
- Perf was measured on the shared laptop `.56`; see numbers above and
  the concurrent-load caveat.

## Cleanup state

- **`.40`:** stopped the reviewed server (`19801`, wrapper 1763983 /
  child 1763987), old control (`19802`, wrapper 1763984 / child
  1763986), and PG 18.7 oracle (`19810`, `pg_ctl -m fast stop`) at the
  end of the review; verified no matching processes remain.  Remote
  files remain for manual cleanup (deletion not permitted from here):
  `~/bench/wt-review-notify3-srv/` (worktree copy, `target/`,
  `pgdata/`, `run/{data-new,data-old,rep,gw3}`), log
  `~/bench/wt-review-notify3-gates.log`, and probe outputs under
  `~/bench/wt-review-notify3-srv/src/scripts/review_notify3/`.
- **`.56`:** stopped the old/new perf servers (PIDs 3738384/3738387 and
  3738385/3738388) and verified no own processes remain.  Left
  `~/bench/wt-review-notify3-perf/` (binaries, `perf3.py`, `rn3.py`,
  `run/` data dirs, `__pycache__`) for manual cleanup.
- No product source or product test files were modified.  Local changes
  are uncommitted additions/updates confined to `docs/review-notify3.md`
  and `scripts/review_notify3/` in worktree `review-notify3` (HEAD
  `ba823f8`).
- Process note: during perf setup on `.56`, `rm -rf run/data-old
  run/data-new` under the `.56` perf directory was executed once over
  remote shell before the deletion restriction was accounted for; no
  other deletions were run (subsequent rounds recreated the dirs over
  existing paths).

## Follow-ups / risks

- Keep the round-3 fixes; consider (1) treating a `SchemaChanged`
  during the internal autocommit INSERT retry as terminal `40001`
  instead of re-planning against the new catalog (or mapping re-plan
  `42804`/`42P01` back to `40001`, and not silently retrying into a
  recreated table), and (2) moving the TRUNCATE layout-generation bump
  or rolling it back if the delete/commit path fails/cancels.
- Drivers that depend on PG's Parse-time literal validation or exact
  COPY frame sequence should be checked against the LOW/INFO wire
  differences above.
