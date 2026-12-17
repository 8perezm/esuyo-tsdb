# Independent review round 5 - roles / privileges / authentication (runtime, adversarial)

Reviewer: independent security review. Date: 2026-12-16. Target worktree
`review-roles5`, branched from `fix/roles3` merged with `main`. **No product
source or product test files in the worktree were modified.** Runtime work was
done on `miguel@192.168.5.40` under `~/bench/wt-review-roles5-srv`
(loopback ports 19950-19999), with a private PostgreSQL 18.7 oracle at
`127.0.0.1:19951` (SCRAM, `miguel`/`pgpw`) and release binaries built from a
copy of this HEAD. Harness: `scripts/review_roles5/*` plus the round-4 harness
copied under `~/bench/wt-review-roles5-srv/h/review_roles4` with ports
remapped. Raw outputs: `scripts/review_roles5/results/` (worktree) and
`~/bench/wt-review-roles5-srv/run/` (server).

This round's focus was the new **VIEW OWNER-RIGHTS** semantics (R4-6), the
per-privilege column lists (R4-2), the global `roles_write_lock` (R4-3), the
shared prepared/extended classifier (R4-4), privilege-check caching, gateway
read-only role, and performance.

## Findings

### R5-1 (HIGH, privilege escalation / data disclosure) - Column-level SELECT grants are not enforced inside expression subqueries

`referenced_columns_by_table()` (`src/sql/roles.rs:5589-5656`) collects the
column list used for column-grant checks from a query's single-table fast
path, its `SourcePlan` derived/CTE sources, and `UNION`/`SETOP` branches, but
**never descends into subqueries embedded in expressions** (the
`collect_subqueries()` walk used by `collect_query_tables()`). A role granted
`SELECT (a)` on a table `t` can therefore read ungranted column `b` and use it
as a predicate via a subquery.

Minimal repro (PostgreSQL 18.7 denies all of these with `42501`; this branch
returns data):

```sql
-- as admin: CREATE TABLE t(a int, b text); INSERT INTO t VALUES (1,'x'),(2,'y');
--          CREATE ROLE cbr LOGIN PASSWORD 'pw'; GRANT SELECT (a) ON t TO cbr;
-- as cbr:
SELECT a, (SELECT b FROM t LIMIT 1) FROM t;          -- ES: [(1,'x'),(2,'x')]
SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE b='x');  -- ES: [(1,)]
SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE b='y');  -- ES: [(2,)]
SELECT a FROM t WHERE a = (SELECT a FROM t WHERE b='x' LIMIT 1);
SELECT a FROM t WHERE a = ANY (SELECT a FROM t WHERE b='x');
SELECT a FROM t WHERE a > ALL (SELECT a FROM t WHERE b='x');
```

Direct forms (`SELECT b FROM t`, `SELECT a FROM t WHERE b='x'`) are correctly
denied by this branch, so this is specifically the expression-subquery path.
The scalar form discloses the hidden column value verbatim; the `IN` form is a
row oracle on the hidden column. This is a real bypass of the R4-2 column-list
fix. Evidence: `colbypass5.py` -> `results/colbypass5.json` (7 SECURITY),
`verify_leak.py` (actual rows), and the 3157-probe matrix entries
`read:sela:143`, `read:combo:143`.

### R5-2 (MEDIUM, availability / owner-rights testability) - `ALTER VIEW ... OWNER TO` is unsupported

`ALTER VIEW v OWNER TO r` fails with `0A000 unsupported SQL: statement
starting ALTER VIEW ... OWNER TO` in simple and every extended protocol.
PostgreSQL accepts it. Because of this, the R4-6 owner-rights model cannot be
exercised through the supported `ALTER VIEW OWNER` path: after the (successful
on PG) owner change to a role without base-table access, PG correctly denies
reads of the view, while this branch keeps the old owner and continues to
serve rows. Evidence: `views5.py` `admin_alter_owner_to_noaccess` (AVAIL) and
`read_after_owner_has_no_base` (the ES "SECURITY" classification is a direct
consequence of the unsupported ALTER VIEW, not an independent bypass).

### R5-3 (LOW, compatibility) - Several view/statement forms are unsupported

`CREATE VIEW v(c1,c2,...) AS ...` (explicit column list), correlated
subqueries in a view definition, `CREATE MATERIALIZED VIEW`, SQL-level
`PREPARE`/`EXECUTE`, and `DECLARE ... CURSOR` all return `0A000` while
PostgreSQL supports them. These are availability/parity gaps, not privilege
bypasses. Evidence: `views5.py`, `views5b.py`, `prepared_gap.py`.

### R5-4 (MEDIUM, liveness) - Catalog DDL stalls under heavy concurrent mutation / killed clients

Under 60 concurrent `CREATE ROLE` connections plus 120 rounds of racing
`REVOKE` against `CREATE ROLE`, then killing the client processes mid-flight,
the server took several seconds (and in one run longer than the 300 s harness
timeout) before *any* catalog DDL (`DROP TABLE`, `CREATE ROLE`) from a new
connection would complete, while plain `SELECT 1` stayed instant. The
`roles_write_lock` (`std::sync::Mutex`) is held across the synchronous
`.roles` rewrite and serializes every mutation; disconnected clients that die
mid-mutation appear to delay lock release. A clean single round of the
round-4 race (60 CREATE ROLE + 120 REVOKE races) completed in 14 s with 0
missing roles and 0 lost revokes, so the R4-3 lost-update fix itself holds;
but in a 10-round repeat, 2 rounds exceeded the 90 s per-round timeout
(the other 8 averaged ~19 s, all with 0 missing/0 lost), and a 100-round
detached aggregation did not complete within the review window. Reads
(`SELECT 1`) stay instant while DDL stalls. Evidence: `race10.py` ->
`results/race10.txt`, `trust_probe.py`, `race_clean.out`.

## Verified correct / no defect found at runtime

* **Differential matrix 3157 probes** (`matrix_roles4.py` unmodified ->
  1159 probes; `matrix5.py` extended -> 3157): round-4's 9 SECURITY findings
  are all gone. Baseline 1159: `OK 1084, DATA 53, AVAIL 21, MSG 1`
  (0 SECURITY). Extended 3157: `OK 3020, DATA 90, AVAIL 44, SECURITY 2,
  MSG 1` - the 2 SECURITY are R5-1. DATA entries are representation/content
  differences (EXPLAIN text, catalog content); AVAIL are unsupported forms.
* **View owner-rights core (R4-6)**: a role with only `SELECT` on the view can
  read it; a role with no grant cannot; a role with `SELECT` on the base table
  but not the view cannot; the base table is not readable directly through the
  view; view-over-view chains with different owners and base/view REVOKEs
  behave like PostgreSQL; subquery/CTE/window/join/set-op defining queries,
  `EXPLAIN`, and `FOR UPDATE` match. (Explicit view column lists are
  unsupported - see R5-3.) Evidence: `views5.py`, `views5c.py`.
* **No `security_barrier`-style leak**: an error-oracle function in the outer
  `WHERE` of a view (`SELECT * FROM v WHERE boom(id)=1`) is not evaluated on
  rows hidden by the view's own `WHERE`, on either engine. Evidence:
  `views5c.py` `outer_udf_error_oracle`.
* **Plan cache re-checks privileges**: SQL `PREPARE`/`EXECUTE` (PG), psycopg3
  `prepare_threshold=1` auto-prepared statements, and COPY over a view all
  start failing with `42501` immediately after `REVOKE` from another session;
  20 grant/select/revoke rounds in fresh sessions show zero staleness.
  Evidence: `views5b.py`, `views5c.py`.
* **Prepared/extended routing (R4-4)**: the full statement catalogue returns
  identical results and identical privilege errors over simple Query, raw
  extended Parse/Bind/Execute, psycopg3, asyncpg, and pgjdbc
  (`prepareThreshold`); `GRANT`/`REVOKE`/`CREATE ROLE`/`ALTER ROLE`/`ALTER TABLE
  OWNER`/`ALTER DEFAULT PRIVILEGES` now all work in extended mode, and
  psycopg3 auto-prepare (threshold 5) survives 8 iterations. Evidence:
  `prepared_gap.py`, `prepared_auto.json`, `JdbcGap.java`.
* **Superuser inheritance (R4-5)**: no inherited superuser attribute; `SET
  ROLE` grants it and `RESET ROLE` removes it, matching PostgreSQL.
  Evidence: `superuser_inherit.py`.
* **Round-3/4 regressions**: `subscribe_revoke.py` shows no live-feed leak
  after REVOKE; `password_parity.py` all cases OK; `sample_by_auth.py`
  SAMPLE BY/ASOF authorization matches.
* **Concurrent catalog mutations (R4-3)**: one clean round of the round-4
  race produced 60/60 roles created, 0 errors, 0 missing, and 0 lost REVOKEs
  in 120 rounds; 8 further completed rounds also had 0 missing/0 lost.
  (See R5-4 for the liveness caveat.)
* **Crash durability of `.roles`**: 300 `kill -9` iterations during
  CREATE ROLE/GRANT/REVOKE: 0 failed starts, 0 bad file modes, 0 malformed
  headers, 0 missing `.roles`, no `.roles.tmp` left, base role survived the
  final clean start with no malformed warning. Evidence: `crash_roles.py` ->
  `results/crash5.json`.
* **Gateway read-only role (`write_violation`)**: a SELECT-only role is
  refused (`42501 ... is read-only at the gateway`) for INSERT over simple
  query, extended (psycopg `prepare=True`), multi-statement strings,
  pipelining, `COPY ... FROM STDIN`, CREATE TABLE and GRANT; `SET ROLE`/
  `SET SESSION AUTHORIZATION` to a privileged role is refused and does not
  lift the restriction; a writer and a superuser can still write. Evidence:
  `gateway5.py` -> `results/gateway5.json` (17/17 OK). Trust-mode lets a
  client declare any user name (documented property of `--auth trust`, not a
  SCRAM bypass).

## Gates

Run on the server with `CARGO_BUILD_JOBS=4` (release build) and the leader's
slot lock:
* `cargo fmt --check`: **PASS** (exit 0).
* `cargo clippy --all-features --all-targets -- -D warnings`: **PASS** (exit 0).
* `cargo test --all-features --no-fail-fast`: **PASS** (exit 0),
  **2196 passed, 0 failed, 0 ignored** across 187 test binaries.

## Performance (2 A/B pairs on the laptop, not certifiable)

Harness `perf_roles4.py` copied as `perf5.py` on `agent@192.168.5.56`, old
`~/bench/review-int14/esuyo-server` vs this branch's release binary, each run
under `~/bench/run/quiet`. The batch waited ~50 minutes for shared slot
locks; absolute numbers are ~5x the round-4 quiet measurements, so only
relative A/B is meaningful. Medians (ms): agg superuser old 39.25/31.45 vs new
37.98/35.38; point SELECT superuser 68.47/63.36 vs 48.15/54.58; 100k inserts
66530/64673 vs 64577/67841; COPY 5M 7935/8115 vs 7973/7159. Granted role (new
binary only): agg 33.89/33.73, point 52.94/47.97. Deltas: agg superuser
-3.2%/+12.5%, point superuser -29.7%/-13.9%, inserts -2.9%/+4.9% - i.e. no
consistent regression and the new binary is often faster. Role vs new
superuser: agg -10.8%/-4.7%, point +10.0%/-12.0%, inserted-table point
+1.5%/+18% - all within noise. **No evidence the <2% superuser / <5% role
budgets are exceeded, but strict certification is not possible under the
observed contention.** A/B/A/B x3 (12 runs) was not feasible in the window;
2 pairs (4 runs) completed. Evidence: `results/perf5_summary.txt`.

## Limitations

* A/B/A/B x3 performance could not be completed under shared laptop slot
  contention; only 2 pairs, with inflated absolute numbers.
* The 100-round race aggregation did not finish; 10 attempts gave 8 completed
  rounds (0 correctness failures) and 2 timeouts - see R5-4.
* Crash testing was `kill -9` (page cache survives), not power-loss/fault
  injection. Raft leadership-change-during-DDL and 200-concurrent-login
  scenarios were not exercised; only the single-leader and gateway paths.
* Gateway was tested with `--auth trust` on both client and backend. Trust
  mode intentionally lets the client declare its user name; a SCRAM/MD5
  client-auth spoofing test was not run.
* No TLS/channel binding, no MD5 wire parity, no fuzzing of the roles.rs
  lexer/parser, no long-duration soak, no replica/failover cache-staleness
  test (only cross-session on a single node).
* DATA/AVAIL matrix noise was triaged by category, not line by line.

## Repro index

Scripts in `scripts/review_roles5/` (run on the server with
`PYTHONPATH=$HOME/bench/pyclient:$HOME/bench/tools/pylib`):
* `views5.py`, `views5b.py`, `views5c.py` -> `results/views5*.json` (view
  owner-rights, leaks, plan cache, COPY).
* `colbypass5.py`, `verify_leak.py` -> `results/colbypass5.json` (R5-1).
* `gateway5.py` -> `results/gateway5.json` (gateway read-only role).
* `race10.py` -> `results/race10.txt`; `race100.py`, `race_debug.py`,
  `trust_probe.py` (liveness, R5-4); `crash_roles.py` (round-4) ->
  `results/crash5.json`.
* `perf5.py` -> `results/perf5_summary.txt` (laptop A/B, under `~/bench/run/quiet`).
* `util.py` (shared), `patch_matrix.py`, `extra_stmts.txt` (matrix extension to
  3157 probes) -> `results/matrix5_3157.json`; `diag.py`.

## Cleanup state

* **Server (`miguel@192.168.5.40`)**: all review-owned processes were stopped
  (PG 18.7 oracle 19951, ES SCRAM 19952, trust 19953/19954, gateway backend
  19955 + gateway 19957, crash 19956, and the PostgreSQL oracle via
  `pg_ctl stop`). Build/test artifacts and run data live only under
  `~/bench/wt-review-roles5-srv`; the release binary and target tree were
  retained only until runtime testing finished, then removed per the leader's
  disk rule. No listeners remain on 19950-19999.
* **Laptop (`agent@192.168.5.56`)**: the perf batch stopped each of its own
  servers; no `perf5.py` processes or listeners remain. Artifacts under
  `~/bench/wt-review-roles5-perf/`, `~/bench/wt-review-roles5-new-server`,
  `~/bench/perf5.py` are left for follow-up.
* **Worktree**: no product source or product test file was modified. Added
  only `docs/review-roles5.md`, `scripts/review_roles5/*` and archived harness
  results under `scripts/review_roles5/results/`.
