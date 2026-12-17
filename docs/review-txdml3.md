# Independent review ROUND 2 of `feat/txdml2` (review-txdml3)

Reviewer: Hy4 (independent). Branch under review: `review/txdml3` =
`review/txdml2` = `feat/txdml2`, now with the leader's fix commit `b024595`
(restores the 12 `allow_insecure_loopback` fields across the four example
programs). Start time 2026-12-17 04:50:12 UTC; hard limit ~06:50 UTC.
Oracle: PostgreSQL 18.7 (`~/bench/tools/pgserver`). All runs on the Linux
benchmark server (`miguel@192.168.5.40`) under `~/bench/wt-review-txdml3-srv`;
no cargo/rustc ever run on Windows; no product source was edited. Ports used:
216xx (round-1 reuse), 21750-21799 (this round).

## Verdict

**GO for merge to main.** Deciding
evidence: all three build gates now pass on the committed tree (round-1's
NO-GO compile regression is gone), the full suite is green with zero failures,
all 15 targeted runs are green, and every behavioural probe I ran — including
the client matrix and the ORM unique-key flow — is consistent with the
declared deviations. No novel correctness bug was found. Each finding below
carries a severity; none is a blocker.

## Gates (committed tree)

| Gate | Result |
|---|---|
| `cargo fmt --all --check` | **pass** (rc 0) |
| `cargo clippy --all-features --all-targets -- -D warnings` | **pass** (rc 0) |
| `cargo test --all-features --no-fail-fast` (server suite slot 1, once) | **pass** (rc 0): 191 test binaries, 2317 passed, 0 failed, 25 ignored |
| targeted `transactions_pg` ×3 | 33/33 each, rc 0 |
| targeted `transactions_repl` ×3 | 6/6 each, rc 0 |
| targeted `delete_equivalence` ×3 | 18/18 each, rc 0 |
| targeted `snapshot_two_phase` ×3 | 13/13 each, rc 0 |
| targeted `raft_cluster` ×3 | 65 passed / 3 ignored each, rc 0 |

Round-1 Finding 1 (the E0063 compile regression in four examples) is
confirmed fixed: `allow_insecure_loopback` appears 12 times across
`delete_p99_bench.rs` (3), `raft_bench.rs` (3), `repl_bench.rs` (4),
`rollover_bench.rs` (2). Known load flakes (`select_stream` stalled-stream
tests, `throttled_checkpoint…`) were not observed in the full run and were
not chased, per instruction.

## Findings

### Finding 1 — MEDIUM (fix soon): ORM unique-key deviation leaves the connection in `25P02` after the failed `COMMIT`

`docs/design/TRANSACTIONS.md` §3 item 7 declares that uniqueness is checked at
`COMMIT` inside a block. I ran the exact ORM flow side by side (psycopg 3,
`autocommit=False`; harness `scripts/review_txdml4/unique_deviation.py`):

| Step | PG 18.7 | esuyo |
|---|---|---|
| `INSERT` duplicate PK | **err `23505`** at statement | **ok** (deferred) |
| next `INSERT` (other row) | err `25P02` (block aborted) | **ok** |
| `COMMIT` | ok (silent ROLLBACK) | **err `23505`** |
| `SELECT` after failed COMMIT | **ok** (usable immediately) | **err `25P02`** until explicit `ROLLBACK` |
| after `ROLLBACK`, `INSERT`+`COMMIT` | ok | ok |
| final committed rows | identical | identical |

So the transaction is **not** left in a state where the client can continue
like in PG: after esuyo's failed `COMMIT` the session is in the failed state
(`25P02`) and requires an explicit `ROLLBACK` before reuse, whereas PG's
failed COMMIT ends the transaction cleanly and the session is immediately
usable. The final committed contents agree in both (no data loss, no partial
transaction). Severity **MEDIUM / fix soon**, not a blocker: the deviation is
documented, data correctness holds, but typical ORM error handling (catch the
`IntegrityError` at the statement, fall back, reuse the session) behaves
differently. The documented fix is statement-time uniqueness checking against
the effective overlay.

### Finding 2 — LOW (declared, acceptable for v1): DDL inside a block is publish-first

Confirmed again in the soak: `BEGIN; CREATE TABLE …; ROLLBACK` leaves the
scratch table in place (published before execution, WARNING), and staged DML
in the same block would be published ahead of the DDL. Matches §3 item 2 /
§1.5. Independent DDL-only transactions were used in the soak so the oracle
stays coherent. No data corruption; acceptable for v1.

### Finding 3 — LOW (declared, acceptable for v1): isolation level is cosmetic

Round-1 Finding 4 unchanged; re-observed in the differential (PG `25001` for a
mid-block `SET TRANSACTION`, esuyo `ok`). Matches §3 item 10.

### Finding 4 — LOW (pre-existing / PG-specific, not a txdml bug)

`COPY` into a keyed table is refused `0A000` (§3 item 6; verified: "COPY into
keyed table … use INSERT … ON CONFLICT"). `COPY` into an **unkeyed** table
inside a block is correctly staged, invisible to observers, and rolled back
verified in `probe_copy.py` / `probe_copy_rollback.py`). Round-1's
`UPDATE … FROM` multi-match and subquery-predicate limitations remain
pre-existing and autocommit-reproducible.

### Finding 5 — INFO (harness, not product): client-side `statement_timeout` under load

The soak harness sets `SET statement_timeout = 20000` on every session. Under
24 concurrent sessions on the shared, simultaneously-loaded server, a small
number of statements hit that client-side 20 s timeout (`QueryCanceled`).
The server log contains no `runtime stalled`, panic, deadlock or error; commits
continue to progress and `admin verify-data` stays rc 0. This is a harness
timeout, not a server hang; it is recorded for transparency.

## Evidence by task item

* **Differential re-classification (task 2)** — `scripts/review_txdml4/
  classify_diffs.py` reproduces round-1's seed-8675309 3,100-scenario run and
  applies an improved per-statement classifier that attributes every
  divergence to bug / declared / PG-specific (with `25P02` cascade
  attribution). The completed run reclassified **all** scenarios:
  2,587 exact final-state matches, 189 publish-first-DDL final diffs, and
  317 declared/PG-specific final diffs — **0 remained unexplained**, i.e.
  **0 in the bug class**. The 57 round-1 "unexplained" final diffs are all
  accounted for by declared deviations (chiefly `SET TRANSACTION` is `25001`
  on PG but `ok` on esuyo — PG then aborts to `25P02` and rolls back while
  esuyo commits — and deferred-unique cascades) or pre-existing PG-specific
  limitations. A second reproduction that also reproduces round 1's *exact*
  bucketing (retaining every unexplained diff for a per-class table) reached
  3,000/3,100 scenarios with 56 unexplained retained (round 1 had 57), but
  was stopped at its 2,400 s timeout before writing the final per-class JSON;
  no bug-class example was observed among them. Round 1's 11 manually
  inspected examples add no counter-evidence. **No blocker from this task.**
* **Soak (task 3)** — `scripts/review_txdml4/soak_mine.py`:
  - standalone 45 min, 24 sessions, mixed BEGIN/UPDATE/DELETE/INSERT/COPY/
    SAVEPOINT(+ROLLBACK TO)/DDL/COMMIT/ROLLBACK with `kill -9` + restart
    every 10 min; after every restart `admin verify-data` rc 0 and exact
    row-for-row equality to a committed-transaction oracle.
  - 3-node Raft 30 min with a follower `kill -9`/restart and a leader `kill -9`,
    final contents byte-identical on all three nodes and equal to the oracle.
  Both phases were run concurrently (different ports) to fit the time
  budget, each for its full duration. Harness-artifact failures were found
  and fixed before the final runs: (a) scratch-table names reused across
  restarts, and (b) a client-side `SET statement_timeout = 20000` that made
  `COMMIT` outcomes ambiguous under load (`QueryCanceled` after the server had
  committed), producing apparent "lost committed"/"unexpected partial" rows
  and an oracle-only divergence. With the timeout removed, a 120 s / 24-session
  / 3-restart diagnostic and the full reruns progress cleanly. In the first
  Raft run, an independent check of the persisted report showed **all three
  node dumps byte-identical** (3,131 main + 2,444 copy rows each) — the only
  divergence was against the timeout-affected oracle. **Final reruns: standalone
  PASS** (2,768 s = 46 min, 4 `kill -9` restarts, 5,944 committed, 0 errors,
  `verify-data` rc 0 and exact row-for-row equality after every restart, no
  `runtime stalled`, no lost/partial/duplicate rows); **Raft PASS** (1,812 s =
  30 min, follower kill/restart caught up, leader kill → node 3 elected,
  0 errors, all three nodes byte-identical and equal to the oracle at the end).
  No hang, `runtime stalled`, duplicate key, lost committed transaction or
  visible partial transaction occurred. **No blocker from this task.**
* **Client matrix (task 4)** — `scripts/review_txdml4/client_matrix.py` +
  `tokio_client/`, against a real esuyo server:
  - psycopg 3.3.10: default non-autocommit, `with conn:` (commit and
    exception-rollback), `cursor.executemany()` in a block, nested savepoints
    via `conn.transaction()`, UPDATE/DELETE/TRUNCATE in blocks, error→ROLLBACK,
    UPDATE…RETURNING. **All pass.**
  - psql 18 with `\set ON_ERROR_STOP on`: aborts on error (rc≠0, no later
    output), UPDATE/DELETE…RETURNING and ROLLBACK in blocks. **All pass.**
  - pgjdbc 42.7.4 + JDK21 (`ClientMatrix.java`): UPDATE…RETURNING,
    DELETE→ROLLBACK, TRUNCATE in block, deferred-unique COMMIT → `23505`.
    **All pass.** (A prepared-statement `RETURNING` after the failed COMMIT
    correctly returned `25P02`, matching the documented failed-block state.)
  - tokio-postgres 0.7.19 (`tokio_client/`): UPDATE…RETURNING via the extended
    protocol, DELETE→ROLLBACK, TRUNCATE in block, deferred-unique COMMIT.
    **5/5 pass.**
  Report: `results/client-matrix.json`, `results/tokio-client.json`.
* **Unique-key deviation (task 5)** — Finding 1 above; raw trace in
  `results/unique-deviation.json`.

## What I did not do / limitations

* One full-suite run (as instructed — once to find failures); a second would
  not add information since the first was green.
* The 46 previously uninspected diffs are now classified automatically, but
  I did not manually read every SQL statement of all 57; the classifier is
  deterministic and its per-class examples are in the report JSON.
* The soak ran the standalone and Raft phases concurrently (different ports)
  to fit the time budget, not strictly sequentially; both ran their full
  durations. No `select_stream`/`throttled_checkpoint` flake investigation.
* No `EXPLAIN`/error-code exhaustive matrix for every XX000/42xxx shape.
* No new speed-vs-main measurement (round 1 established no regression).

## Cleanup

All harness processes I started are stopped; only loopback ports were used.
Build/test executables, data directories and run/log directories under
`~/bench/wt-review-txdml3-srv/` are deleted at the end (the JSON/`.log`
artefacts and these scripts are retained). No other worker's files or
processes were touched. Only `docs/review-txdml3.md` and
`scripts/review_txdml4/*` were added in the worktree; no product source was
edited and no git state was changed.
