# Independent re-review: LISTEN/NOTIFY + locking (`feat/notify-lock`)

Reviewed commit `e32728e` (HEAD `4720676`) in worktree
`review-notify2`, against the pre-fix control binary
(`~/bench/review-int13/esuyo-server`) and a local PostgreSQL 18.7
oracle. Product sources/tests were not modified.

- **Build/test host:** `miguel@192.168.5.40`, worktree copy under
  `~/bench/wt-review-notify2-srv`, release binaries
  `target/release/esuyo-server` and `target/release/esuyo-gateway`.
- **Live instances used for probes:** old control `127.0.0.1:19850`,
  reviewed build `127.0.0.1:19851`, PG 18 oracle `127.0.0.1:19852`.
  The gateway probe starts its own 3-node Raft cluster + gateway on
  loopback ports `19871-19877` and cleans them up.
- **New harness:** `scripts/review_notify2/`
  - `rn2.py` — raw PostgreSQL wire client (simple + extended frames,
    notification/row/error decoding) and psycopg helpers.
  - `probes_sql.py` — N1/N2/N3/N4/N5 re-tests and FROM-less shapes.
  - `probes_ddl.py` — N6 DDL lock matrix, WriterUpdate/DDL races,
    multi-table TRUNCATE atomicity.
  - `probes_gateway.py` — live 3-node Raft + gateway LISTEN pinning
    across SIGSTOP/SIGCONT failover and pinned-node SIGKILL.
  - `perf_check.py` — 5M aggregate + 100k delayed inserts old vs new.

## Findings

### HIGH — Residual N1: extended-protocol Parse and deferred-execute errors abort the transaction but keep its locks

`handle_sql` calls `explicit_tx_mark_aborted` on a `Response::Error`,
and simple-query errors therefore release locks (matching PG18).
Extended-protocol errors raised before/around execution in the
`on_parse` / deferred-execute paths return `PgWireError` directly and
do not run that cleanup. The wire status is `ReadyForQuery('E')` (the
transaction looks aborted), yet the earlier `FOR UPDATE` lock stays
held and keeps blocking writers until the client finally sends
`ROLLBACK` or disconnects.

Minimal raw repro (inside an explicit transaction that already holds
`SELECT * FROM q FOR UPDATE`):

```text
-- A (raw protocol)
BEGIN;
SELECT * FROM q FOR UPDATE;
Parse("", "SELECT * FROM") + Sync          -- E 42601, ReadyForQuery E
-- B, right after the error (A is still "idle in transaction (aborted)")
SELECT * FROM q FOR UPDATE NOWAIT;         -- esuyo: 55P03; PG18: succeeds
```

Same with a deferred parameter decode error:

```text
Parse("", "INSERT INTO q(id,v) VALUES ($1,$2)")
Bind("", "", ["abc", "1.5"]) + Execute + Sync
-- esuyo: E 42804, lock still held (B gets 55P03)
-- PG18:  E 22P02, B succeeds
```

Observed (`probes_sql.py n1`):

| path | esuyo status/code | esuyo B NOWAIT | PG18 status/code | PG18 B NOWAIT |
|---|---|---|---|---|
| runtime `SELECT 1/0` | E / 22012 | ok | E / 22012 | ok |
| extended Parse syntax error | E / 42601 | **55P03** | E / 42601 | ok |
| extended deferred INSERT decode | E / 42804 | **55P03** | E / 22P02 | ok |

The 42804 vs 22P02 difference is minor on its own; the lock leak is the
regression. This reopens the original N1 symptom for clients that use
extended protocol and leave an aborted transaction idle (common with
connection pools/proxies).

### HIGH — Explicit-transaction staged writes can be silently lost when DDL drops/recreates or truncates the table; commit reports success

`LockMode::conflicts` deliberately makes `WriterUpdate` (the internal
`UPDATE`/`DELETE` lock) compatible with `AccessExclusive` so DDL never
waits for an in-flight writer statement. For an explicit transaction
the update lock is held until commit, and `pg_locks` shows
`UpdateLock`, but DDL still runs immediately. The optimistic
schema-generation check catches a staged `INSERT` against `ALTER`
(commit returns 40001), but **not** against `DROP TABLE` + re-`CREATE`
of the same name, `CREATE OR REPLACE TABLE`, or `TRUNCATE`. Commit then
returns success while the staged write disappears.

Minimal repro:

```text
-- A
BEGIN;
UPDATE t SET v = 99 WHERE id = 1;      -- pg_locks: UpdateLock on t
-- B
DROP TABLE t; CREATE TABLE t (...);
INSERT INTO t VALUES (..., 2, 200);    -- both succeed immediately
-- A
COMMIT;                                 -- esuyo: success, no 40001
SELECT id, v FROM t;                    -- only (2, 200); update lost
```

Confirmed for `UPDATE`/`DELETE`/`INSERT` followed by `DROP+CREATE`
same name, and for `UPDATE` followed by `TRUNCATE` or
`CREATE OR REPLACE TABLE` (commit succeeds; table empty/new row only).
PG18 oracle: B's `ALTER TABLE` (and equivalently `DROP`/`TRUNCATE`)
blocks behind A's `UPDATE` and hits `57014` under a 600 ms statement
timeout (`probes_ddl.py pg`).

The same non-conflict affects autocommit scan races vs the documented
40001 contract ("a racing `SEAL`/`ALTER`/`DROP` aborts the statement
with a retryable `40001`"). With a 2M-row table and DDL started during
the scan:

- autocommit `UPDATE` vs `ALTER ADD COLUMN` / `SEAL`: statement
  returns **ok** (fully applied, no 40001).
- `UPDATE` vs `DROP COLUMN`: `42804`; vs `RENAME`: `42P01`;
  vs `DROP TABLE`: `42P01` — not retryable `40001`.
- `DELETE` vs `ALTER`/`TRUNCATE`/`CREATE OR REPLACE`: returns **ok**.

No row corruption was observed in these scan cases (the update landed
or the table was replaced), but the documented abort/retryable-error
guarantee is not met and the silent explicit-tx commit loss is a real
data-loss bug.

### MEDIUM — DDL ACCESS EXCLUSIVE choke misses `CREATE OR REPLACE TABLE` (and `SEAL`/`COMPRESS`)

`ddl_lock_tables` only lists `Drop`, `Truncate`, `Alter`, `RenameTable`,
`Vacuum { full: true }`, and `DropIndex`. The following all ran
successfully while session A held `BEGIN; SELECT * FROM t FOR UPDATE;`
under a 400 ms statement timeout (`probes_ddl.py n6`):

| DDL on table held `FOR UPDATE` | esuyo result |
|---|---|
| `ALTER TABLE`, `TRUNCATE`, `DROP TABLE`, `RENAME`, `VACUUM FULL`, `DROP INDEX` | blocked (57014) — good |
| `CREATE OR REPLACE TABLE` | **ok (0.01s)** |
| `SEAL TABLE` (clustered) | **ok** |
| `COMPRESS TABLE` (older partition) | **ok** |

`CREATE OR REPLACE TABLE` replaces/drops an existing table, the same
effect as `DROP TABLE` which correctly blocks, so its absence from the
lock list is a clear bypass of the N6 fix. `SEAL`/`COMPRESS` are online
partition rewrites and may have been intentionally left outside the
AccessExclusive set, but they too mutate the table layout while an
explicit `FOR UPDATE` contract is active; at minimum this should be an
explicit documented exception.

### HIGH — Gateway `LISTEN` pin survives a leader failover when the old leader stays alive (demoted follower), silently losing all notifications from the new leader

`session.rs` chooses the pinned node (`listen_pin`) before consulting
the current leader, and clears the pin only on transport failure or a
not-leader refusal outside a transaction. If the old leader is paused
and then resumes as a Raft follower (not killed), its backend session
still holds the `LISTEN` registration, and its node-local notification
queue is no longer fed by writes on the new leader.

Live repro (`probes_gateway.py`, 3-node Raft with election timeout
800–1600 ms):

1. Gateway listener runs `LISTEN gch`; pinned to leader `node1`.
2. `SIGSTOP node1` until `node2` is elected leader, then `SIGCONT
   node1`; `node1` status becomes `role=replica`, `raft_state=follower`.
3. Listener runs `SELECT 1` through the gateway: **succeeds**, gateway
   log shows `ReadRoute ... pinned=Some(0) -> node 0 (leader Some(1))`
   (still routed to old leader/now follower).
4. `NOTIFY gch, 'from-new-leader'` on new leader `node2`; listener's
   next query returns **no notification**.
5. `NOTIFY gch, 'from-old-node'` on demoted `node1`; listener's next
   query **delivers `from-old-node`**, proving it is still pinned to the
   old node.

This contradicts the guide ("The pin ... does not survive a leader
failover"): a read-only gateway listener is permanently attached to the
demoted follower and misses every notification from the actual leader
until it issues a write (which hits not-leader and clears the pin) or
reconnects. Suggested fix: invalidate `listen_pin` when polling shows
the pinned node is no longer the leader (or force pinned batches onto
the leader once a new term/leader is observed), surfacing a clear
SQLSTATE if the subscription was lost.

### LOW — Gateway pinned-node kill clears the pin with `08006`, then the connection stays usable with LISTEN silently gone

With a listener pinned to the current leader, `SIGKILL` of that leader
gives the first post-kill query `ERROR 08006 connection to backend lost
during batch execution` (pin cleared). The next query on the same
client connection succeeds through a different node, but the
`LISTEN gch2` registration is gone: a subsequent `NOTIFY gch2` on the
new leader is never delivered and there is no further error. The
`08006` signals backend loss, and the guide says the pin lasts until a
backend failure, so this is arguably documented; however a client that
treats the transient error as retryable without re-issuing `LISTEN`
stays open and deaf. Worth documenting or returning a hint that
subscriptions were dropped.

### LOW — N4 residual wire-order differences

The original N4 (`A` after `Z`) is fixed for normal simple and extended
self-NOTIFY (`A` now precedes `Z`). Remaining divergences vs PG18
(`probes_sql.py n4`):

- queued notification + extended Parse error: esuyo `E, A, Z`; PG18
  `A, E, Z`.
- queued notification + simple multi-statement error: esuyo
  `T, D, C, E, A, Z`; PG18 `A, T, D, C, E, Z` (`A` still before `Z`).
- suspended portal + `Flush` without `Sync`: esuyo withholds `A` until
  `Sync` (`T,D,C,s` ... `A,Z`); PG18 emits `A` at `Flush`. This matches
  esuyo's own guide ("never in the middle of an extended-protocol
  exchange") but not PG18.
- `COPY FROM STDIN` pause: esuyo pumps `A` while COPY is still in
  progress (`G`, pause `A`, then `S,C,Z`); PG18 defers it until after
  `CopyDone` (`G`, then `C,A,Z`). The guide says notifications arrive
  "after each query completes", so the mid-COPY frame is a
  documentation/behavior mismatch; drivers that are strict about the
  COPY-in state could be surprised.

### LOW — FROM-less locking-clause rewrite still has shape gaps (N5 residual)

The N5 core shapes (aggregate / `GROUP BY` / `DISTINCT` / window locks)
now return `0A000` matching PG18. `rewrite_fromless_locking_clause`
handles `SELECT 1 FOR UPDATE [OF name] [NOWAIT|SKIP LOCKED]`, but:

| statement | esuyo | PG18 |
|---|---|---|
| `SELECT 1 FOR UPDATE LIMIT 1` | 42601 | 1 row |
| `SELECT 1 LIMIT 1 FOR UPDATE` | 42601 (`found: FROM`) | 1 row |
| `SELECT 1 FOR UPDATE OF "x"` | 42601 | 42P01 (relation not found) |
| `SELECT 1 FOR UPDATE OF x` | 42804 (message: relation x does not exist) | 42P01 |
| `SELECT (SELECT 1 FOR UPDATE)` | 42601 | 1 row |

Cause: the scanner only collects unquoted ASCII words (quoted `OF`
identifiers are invisible), the rewrite only accepts whitespace/
comments/semicolon after the locking clause (rejects trailing LIMIT),
and it inserts the dummy `FROM` immediately before `FOR UPDATE`, which
places it after `LIMIT` for `SELECT 1 LIMIT 1 FOR UPDATE`. These are
narrow parser-compatibility residuals, not regressions of the lock
semantics.

Out-of-scope pre-existing note: `SELECT 1; -- trailing comment` returns
`42601 expected exactly one SQL statement, got 0` on both the old
control and the reviewed build (PG18 returns the row). This is not
caused by `feat/notify-lock`; it surfaced while testing trailing
comments after a locking clause.

## What passed

- **N2 deadlocks (savepoint + DDL):** two-session locking cycles
  including one inside a `SAVEPOINT` and one involving `ALTER TABLE`
  waiters return `40P01` to exactly one victim, abort it, and let the
  co-waiter complete (`probes_sql.py n2`). DDL waiter
  `statement_timeout` returns `57014` and releases its AccessExclusive
  lock once the holder ends the transaction (`probes_ddl.py timeout`).
- **N3 savepoints:** nested savepoints, `RELEASE`, error-then-rollback,
  nested notification duplicate collapse, and savepoint rollback of
  `LISTEN`/`UNLISTEN` all match PG18 (`probes_sql.py n3`).
- **N6 core DDL matrix:** `ALTER`, `TRUNCATE`, `DROP TABLE`,
  `RENAME`, `VACUUM FULL`, `DROP INDEX` all block behind an explicit
  `FOR UPDATE`; multi-table `TRUNCATE t, u` timeout leaves `t` intact
  and no residual lock (`probes_ddl.py n6/truncate`).
- **N4 normal ordering:** simple and extended self-NOTIFY deliver `A`
  before `Z`; suspended portal does not push `A` before `Sync` (matches
  the guide).
- **N5 refusal shapes:** aggregate, `GROUP BY`, `DISTINCT`, window and
  derived aggregate locking clauses all reject with `0A000` like PG18;
  quoted strings/comments/dollar-quoted `FOR UPDATE` and `AS "for
  update"` are not mis-rewritten.
- **Gateway basic LISTEN/NOTIFY:** `LISTEN` via gateway pins to the
  leader and a gateway `NOTIFY` is delivered at the listener's next
  query (`C,Z` + `T,D,C,A,Z`); UNLISTEN/close behavior unchanged.
- **Performance:** no aggregate regression and ~1–2% insert overhead
  after the test suite finished (see below).

## Gates and checks run

All required gates were run on the server copy under the shared
`flock` lock (`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
CARGO_INCREMENTAL=0`, `CARGO_TARGET_DIR=~/bench/wt-review-notify2-srv/target`):

- `cargo fmt --check` — **PASS** (`FMT_EXIT:0`).
- `cargo clippy --all-features --all-targets -- -D warnings` —
  **PASS** (`CLIPPY_EXIT:0`).
- `cargo test --all-features --no-fail-fast` — **PASS**
  (`TEST_EXIT:0`); 183 test-result lines, **2101 passed, 0 failed,
  25 ignored** (3 ignored in the lib suite and 2 less on some
  integration binaries; no failures).

Probes (commands run from `~/bench/wt-review-notify2-srv/scripts/review_notify2`,
`PYTHONPATH=$HOME/bench/pyclient`):

- `timeout 180 python3 probes_sql.py` — N1–N5 + 34 shapes vs PG18.
- `timeout 180 python3 probes_ddl.py` — N6 DDL matrix, TRUNCATE
  atomicity, WriterUpdate races, PG18 oracle.
- `timeout 130 python3 probes_gateway.py` — live Raft + gateway
  failover/pin test.
- `timeout 200 python3 perf_check.py` — old vs new plain paths.

Performance (quiet server, after cargo test finished; same result value
`count=5000000, sum=242498879` on both):

| phase | old (`19850`) | new (`19851`) | ratio (new/old) |
|---|---|---|---|
| 5M-row COPY load | 1.22 s | 1.22 s | 1.00x |
| 5M aggregate (best of 5) | 0.0065 s | 0.0052 s | 0.80x |
| 100k alternating single-row inserts | 51.89 s | 52.63 s | **1.014x** |

An earlier run while `cargo test` was still running on the same host
showed insert ratio 1.111x (56.14 s vs 62.39 s) due to contention; the
quiet rerun is the reported number, both within the 1.20x threshold.
Timing was done on the server rather than the laptop quiet environment
because the task text conflicted on host placement and the server was
reachable/quiet after gates; this is a limitation of the measurement,
not a claim about cross-host jitter.

## Follow-ups / risks

- Fix focus order: (1) release/abort locks on extended Parse/Bind/
  deferred-execute error paths in an explicit transaction (mirror
  `handle_sql`'s `explicit_tx_mark_aborted`), and normalize the
  deferred decode SQLSTATE; (2) validate staged-write target table
  identity/schema generation at explicit commit, and make DDL vs
  `WriterUpdate` either wait or always fail racing statements with
  retryable `40001` (currently `DROP+CREATE` same name loses staged
  writes silently); (3) add `CREATE OR REPLACE TABLE` (and decide
  explicitly on `SEAL`/`COMPRESS`) to `ddl_lock_tables`; (4) in the
  gateway invalidate/rebind `listen_pin` when its node stops being the
  leader, not only on transport/not-leader errors.
- Not covered by these probes: network partition (as opposed to
  SIGSTOP/SIGKILL), LISTEN through the gateway using extended protocol
  exclusively, notification cap-drop counter under many sessions,
  tiering-specific DDL, and `SEAL`/`COMPRESS` racing a slow UPDATE scan
  for row-level corruption (only lock bypass and clean scan outcomes
  were checked). The old-server control for `SELECT 1; -- comment` was
  checked and is pre-existing, not introduced here.
- Cleanup state: probe scripts terminated their own cluster/gateway
  processes; local worktree files (`docs/review-notify2.md`,
  `scripts/review_notify2/*`) are uncommitted as required. The server
  test instances (`19850`, `19851`, PG `19852`) and
  `~/bench/wt-review-notify2-srv/target` plus `run/gw-*` directories
  remain on the build host; deletion commands are permission-blocked in
  this environment and need manual cleanup if required.
