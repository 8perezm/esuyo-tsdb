# Independent re-review (round 2): CHECK / NOT NULL / generated columns / DDL constraint enforcement

Date: 2026-12-16
Worktree: `review-constraints2` (branch `fix/constraints2` merged with `main`, HEAD `ebc9ac4`).
Oracle: PostgreSQL 18.7 (`server_version_num=180007`) on `192.168.5.40:19660`, own initdb data dir.
Engine under test: debug build of this branch on the server (own ports 19650–19699); release A/B on the laptop.
No product source or product tests were modified in the worktree. Harness: `scripts/review_constraints2/`.

## Build note (important caveat on all functional results)

The branch **as merged does not compile**: `Expr::AnyAllSubquery` (introduced by the
`main` side of the merge) is not covered by two exhaustive matches,
`src/sql/constraints.rs:116` (`distinct_column_exprs`) and `src/sql/plan.rs:5337`
(`planned_has_volatile`). `cargo build --features server`, `cargo clippy
--all-features --all-targets -- -D warnings` and `cargo test --all-features`
all fail with `E0004 non-exhaustive patterns` (2 errors). This is a merge
regression. The leader has since fixed it on `fix/constraints2` in commit
`353781e` (adds the two match arms); I did not merge it.

To run any functional test at all I applied the same two-arm patch **only to the
throwaway source copies** on the server (`~/bench/wt-review-constraints2-srv/src`)
and laptop (`~/bench/wt-review-constraints2/src`). Product source in the
worktree is untouched. All functional results below are from that locally
compile-patched copy. Gate results below are reported both on pristine and
patched source.

## Gate results

| Gate | Pristine branch | Compile-patched copy |
|---|---|---|
| `cargo fmt --all -- --check` | **PASS** (exit 0) | — |
| `cargo clippy --all-features --all-targets -- -D warnings` | **FAIL** (exit 101, E0004 x2) | not re-run (see note) |
| `cargo test --all-features --no-fail-fast` (run 1) | **FAIL** (exit 101, E0004 x2) | 2183 passed / 1 failed / 26 ignored — `fuzz_garbage_connections_do_not_panic_server` (`--test pg_protocol`) FAILED |
| `cargo test --all-features --no-fail-fast` (run 2) | — | 2183 passed / 1 failed / 26 ignored — `drop_recreate_generation_guard` (`--test pubsub_stress`) FAILED |

The two patched-suite failures are different tests on the two runs and are
outside the constraints feature (a fuzz/connection test and a
drop/recreate/generation-guard test); they look load/flake related, not
constraint regressions. `alter_validation_errors` (the round-1 gate failure)
is no longer in the failure list. Server load rules (CARGO_BUILD_JOBS, one
cargo process at a time) were followed; test executables were cleaned after the
runs.

## Round-1 findings: confirm/fix status

Re-ran the entire round-1 harness (`scripts/review_constraints/` unchanged) with
`PG_PORT=19660 ES_PORT=19661` against the patched build. `scripts/review_constraints2/confirm.py`
maps each case to a finding; raw output is `confirm.out` on the server.

| Finding | Status | Evidence |
|---|---|---|
| H1 concurrent INSERT vs ALTER CHECK/NOT NULL | **FIXED** (see race section) | 300 rounds/mode + precision window + kills |
| H2 `UPDATE SET generated = DEFAULT` | **FIXED** | `update_generated_default`: 0 divergences |
| H3 `RENAME TABLE` drops enforcement | **FIXED** | `rename_table_enforcement`, `rename_column_expr_updates`: 0 divergences |
| H4 `ADD COLUMN` volatile DEFAULT on existing rows | **FIXED** | `add_column_volatile_not_null`: 0 divergences |
| H5 `ADD COLUMN ... CHECK (new col)` | **FIXED** | `add_column_check_new_col`: 0 divergences |
| H6 NaN as NULL | **DOCUMENTED, not PG-parity** | `types_boundaries` still diverges: NOT NULL rejects `'NaN'` 23502; nullable stores NULL. Matches the fix's stated policy; doc claim verified. |
| H7 UPSERT with generated columns | **FIXED** | `upsert_proposed_invalid`, `keyed_upsert_generated`: 0 divergences |
| H8 `DROP COLUMN ... CASCADE` | **PARTIALLY FIXED — new failure mode (F4 below)** | ordinary cases now match; the zero-column case fails XX000 `empty schema` |
| H9 catalogs | **MOSTLY FIXED** (F6/F7/F8 below) | `catalog_rich` only diverges on `pg_attribute` system columns |
| H10 DDL surface / volatility rules | **FIXED** | `generated_chain_and_volatile`, `check_expr_restrictions`, `default_naming_collisions`: 0 divergences |
| H11 SQLSTATE mappings | **FIXED for claimed cases** (F5/F9 below) | `alter_add_constraint_validation_errors`, `copy_generated_explicit_column`: 0 divergences |
| H12 standalone ALTER journal | **FIXED** | kill -9 + reopen keeps CHECK + generated + rename enforcement (`compat.out`) |

## Differential probes (1559 PG-vs-esuyo)

`scripts/review_constraints2/gen_diff.py` generated **1559** deterministic
probes across CHECK operators/three-valued logic, NOT NULL, constant and
volatile DEFAULT, generated STORED columns (chains, volatility rules),
ALTER ADD/DROP/RENAME/SET NOT NULL/ALTER TYPE with existing violating rows,
COPY, INSERT..SELECT, UPSERT, UPDATE, mid-statement multi-row failure, explicit
transactions + savepoints, TRUNCATE, type boundaries, a seeded random family
(900 probes, seed 20261216) and focused INSERT-column-list / DROP-CASCADE /
retype-generated families. Each probe compares allow/deny, SQLSTATE and
SELECT rows. Output: `gendiff.out` (18 divergences). After excluding the
documented NaN semantics and downstream rows-state consequences, the real new
divergences are F2–F5 below. The 60 three-valued divergences from an earlier
run were a harness bug (tuple literal used as a value); corrected to two
separate columns and now 0.

## New findings

### F1 (HIGH, merge regression; fixed by leader) branch does not compile
Two non-exhaustive matches on `Expr::AnyAllSubquery` after the main merge:
`src/sql/constraints.rs:116` and `src/sql/plan.rs:5337`. Repro: any
`cargo build/test/clippy` on the pristine branch → E0004. Fixed by leader in
commit `353781e`; I did not merge. My functional testing used a local-only
compile patch.

### F2 (MED) `INSERT` without a column list fails on a table with a generated column
```sql
CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT CHECK (v > 0),
                g BIGINT GENERATED ALWAYS AS (v * 2) STORED);
INSERT INTO t VALUES (1, 3);   -- PG: INSERT 0 1, g=6
                              -- esuyo: ERROR 42804 "INSERT supplies 2 values for 3 target columns"
```
The generated column is not treated as having an implicit default when the
column list is omitted. Repro: `gen_diff` family `no_collist` (`gendiff.out`).
Note H7 fixed the *UPSERT*/explicit-column-list path; this seam remains.

### F3 (MED) ALTER TYPE of a column referenced by a generated column is allowed
```sql
CREATE TABLE t (id BIGINT, a BIGINT, g BIGINT GENERATED ALWAYS AS (a * 2) STORED);
INSERT INTO t (id,a) VALUES (1,3);
ALTER TABLE t ALTER COLUMN a SET DATA TYPE DOUBLE PRECISION;
-- PG: ERROR 0A000 "cannot alter type of a column used by a generated column"
-- esuyo: ALTER TABLE succeeds; g stays stale (6) until a is next updated
```
Repro: `gen_diff` family `retype_gen`. Potential stale generated data and a
divergent DDL surface.

### F4 (MED) `DROP COLUMN ... CASCADE` that would empty the table fails
```sql
CREATE TABLE t (a BIGINT, b BIGINT GENERATED ALWAYS AS (a * 2) STORED);
ALTER TABLE t DROP COLUMN a CASCADE;
-- PG: OK, table ends with zero user columns
-- esuyo: ERROR XX000 "empty schema"; both columns remain
```
Round-1 H8's exact repro still diverges (7 divergence markers in
`confirm.out`); my extra cases where another ordinary column survives
(`ts`, `z`) now match PG, so the fix works except for the zero-column result.

### F5 (LOW) NULL cannot be inserted into a TIMESTAMP column
```sql
CREATE TABLE t (id BIGINT, ts TIMESTAMP);
INSERT INTO t VALUES (0, NULL);
-- PG: INSERT 0 1 (NULL stored)  / esuyo: ERROR 42804 "cannot insert NULL into the designated timestamp column"
-- with NOT NULL: PG 23502, esuyo 42804
```
Obvious design consequence of the designated-timestamp storage, but a
SQLSTATE/allow-deny divergence for a routine NULL insert. Repro: `gendiff.out`
families `nn_default`, `types`.

### F6 (MED) `pg_dump` cannot dump from esuyo
`pg_dump -h 127.0.0.1 -p 19661 -U esuyo -d esuyo -t <table>` fails immediately:
```
pg_dump: error: query failed: ERROR:  unsupported SQL: function set_config
pg_dump: detail: SELECT pg_catalog.set_config('search_path', '', false);
```
So the required pg_dump → restore-into-real-PG → compare round-trip could not
be performed. This is a standard-client catalog/function gap (LOW–MED: blocks
backups/migration tooling through the PG wire). Repro: `catalog2.out` `pgdump`.

### F7 (LOW) `psql \d+` fidelity gaps
With all features in one table, `\d+` on esuyo now shows DEFAULTs, generated
expressions and a `Check constraints:` section (round-1 H9 substantially
fixed), but:
* PG 18's `Not-null constraints:` section (named NOT NULL constraints) is absent on esuyo.
* Generated expression printed `generated always as ((a * 2)) stored` and CHECK as `CHECK ((a > 0))` (extra parentheses) vs PG `(a * 2)` / `(a > 0)` — cosmetic.
Repro: `catalog2.out` `psql_pg` / `psql_es`.

### F8 (LOW) pgjdbc DatabaseMetaData gaps
`getColumns` now matches PG (defaults, `IS_GENERATEDCOLUMN=YES`, nullability).
Remaining: `getPrimaryKeys` returns **no rows** on esuyo (PG returns
`id|cat2_..._pkey`), and `getIndexInfo` reports `COLUMN_NAME` as the full
`CREATE UNIQUE INDEX ...` text instead of `id`. Repro: `catalog2.out`
`jdbc_pg` / `jdbc_es` (pgjdbc 42.7.4, JDK 21).

### F9 (LOW, pre-existing) ALTER TYPE LONG→TEXT without USING
`ALTER TABLE t ALTER COLUMN b SET DATA TYPE TEXT` (LONG→SYMBOL) succeeds on PG
but esuyo returns 42804 "cannot retype ... without USING". This is the
pre-existing retype limitation noted in round-1 H11, not part of the fix's
claimed SQLSTATE mappings (which are confirmed fixed). Repro:
`confirm.out` `alter_type_constrained`.

### F10 (LOW) `pg_attribute` omits system columns
The only remaining `catalog_rich` divergence: PG lists system columns
(`ctid`, `xmin`, `cmin`, `xmax`, `cmax`, `tableoid`), esuyo does not. Real
clients normally filter `attnum > 0`, so impact is low.

## H1 race attack

Harness `scripts/review_constraints2/race2.py`; raw output
`race_{standalone,manual,raft}.out`. For every round a fresh table is
preloaded, 24 writer connections mix single/multi INSERT, COPY-style batched
insert, UPSERT and UPDATE (including deliberately violating rows) while an
ALTER (ADD CONSTRAINT CHECK / SET NOT NULL / ADD COLUMN generated) runs. The
invariant is: **if the ALTER reports success, a full scan on every node must
show zero violating rows, and data (count/distinct/checksum) must be identical
on all nodes after convergence.** A separate precision window attack starts a
clean ALTER then injects a single violating row at delays 0–80 ms (the exact
round-1 H1 window). Kill -9 of a node at random points during the ALTER is
followed by restart, convergence and a full scan.

| Mode | Rounds (24 writers) | BAD rounds | Violating rows after a SUCCESSFUL ALTER | Non-converged | kill -9 | BAD kills |
|---|---:|---:|---:|---:|---:|---:|
| standalone | 300 | 0 | 0 | 0 | 100 | 0 |
| manual (`--ack-mode replicas=1` + follower) | 300 | 0 | 0 | 0 | see note | 0 |
| 3-node Raft | 120 | 0 | 0 | 0 | 40 | 0 |

Precision window attack: standalone smoke 24 windows (0 BAD) and Raft 24
windows (0 BAD); the full standalone run's window phase lost its node after
the kill phase (connection refused), so those specific window numbers are from
the smoke run. In every round where writers committed violating rows before
validation, the ALTER correctly failed (23514 / 23502) rather than publishing
with bad data; rounds where the ALTER succeeded always had zero violating rows.

**Raft leader change mid-ALTER:** an initial harness attempt wrote the preload
to a node that was already a follower (`not leader: node 1 is not the raft
leader ... current leader 3`), so it did not exercise the intended path; after
fixing the harness to pick the current leader, a focused rerun is reported in
the raw `raft_lc.log`. This is a harness issue, not an engine finding.

## Recovery / compatibility

`scripts/review_constraints2/compat2.py`, output `compat.out`:
* **DDL journal (H12) FIXED**: standalone ADD CONSTRAINT CHECK + RENAME TABLE +
  ADD COLUMN generated, then `kill -9` and reopen: data intact, CHECK enforced
  (23514 on violating INSERT), generated value present (10).
* **New AlterOp tags 9/10 → old follower refuses cleanly**: manual replication,
  new leader, old follower (`~/bench/review-int14/esuyo-server`). After the
  leader issues `ADD COLUMN d TIMESTAMP DEFAULT now()` (tag 9) and
  `ADD COLUMN g ... GENERATED ...` (tag 10), the old follower logs
  `REFUSING incompatible leader: cannot decode a replication record ... corrupt
  replication log: unknown AlterOp tag 9`, stays alive and readable with its
  pre-ALTER data intact. No corruption. Tags 9/10 do not collide with main's
  WAL kinds 29–37 or txdml's 38+ (they are AlterOp sub-tags, not record kinds;
  record kind registry in `docs/WAL-KINDS.md` unchanged: `SET_TABLE_CONSTRAINTS=37`).
* **New data dir opened by old binary**: readable, data intact; old binary
  cannot maintain the generated column (new rows get `g=NULL`) — expected, no corruption.
* **Old data dir opened by new binary**: schema/data preserved. The old binary
  predates constraints DDL (`ADD CONSTRAINT ... CHECK` → 0A000) and never wrote
  a `<table>.constraints` sidecar, so the new build does not reconstruct
  enforcement for those legacy tables (no sidecar to read). This is a limit of
  the compatibility scenario, not a new regression.

## Snapshot / replication / catalog clients

* Snapshot bootstrap of a follower while constraints are added, promotion and
  `\d` output: not run as a dedicated scenario in this round. The manual
  replication race does bootstrap a follower and checks full-scan identity on
  every node after ALTERs and kill/restart (`race_manual.out`, 300 rounds), and
  `compat.out` shows the old/new follower refusal and journal replay paths.
  Round 1 had covered snapshot catch-up/promotion; this round relied on that
  plus the H3/RENAME fix confirmation rather than repeating it.
* psql `\d+`, pgjdbc, psycopg catalogs: see F6–F10. SQLAlchemy reflection could
  not be run: the driver is not installed and `pip --user` install failed
  (network blocked) on the server.

## Performance

**Not completed — no valid numbers to report.** A release binary of this build
was produced on the server (`target/release/esuyo-server`, local compile patch)
and copied to the laptop; the old baseline is
`~/bench/wt-review-constraints/esuyo-server-old`. The 5M-row datasets and the
100k-INSERT script from round 1 are present. Measurements under
`~/bench/run/quiet` could not be trusted: the two cargo slots on the laptop are
continuously occupied by other workers, so `quiet`'s slot wait dominated the
wall-clock measurements (a 5M COPY measured ~320 s versus ~2 s in round 1), and
one attempt used the wrong PG port. A first attempt also had `PORT` unexported.
I am not claiming any A/B/A/B result or any sub-2% gate outcome. A dedicated
idle-window rerun is required; the round-1 performance section remains the only
credible data (and even there the 100k INSERT path was not established).

## Harness files (all under `scripts/review_constraints2/`)

`common.py`, `confirm.py`, `gen_diff.py`, `race2.py`, `compat2.py`,
`catalog2.py`, `CatalogProbe2.java`. Server artifacts under
`~/bench/wt-review-constraints2-srv/`: `confirm.out`, `gendiff.out`,
`race_{standalone,manual,raft}.out`, `compat.out`, `catalog2.out`, gate logs.

## Limitations / not finished

* Torn-frame-at-every-byte-offset replay, double replay (idempotency) and
  recovery on read-only open were not exercised directly; only clean reopen
  and kill -9 reopen after each DDL frame kind were tested (H12 evidence).
* SQLAlchemy reflection not run (driver/network).
* The two patched-suite flaky failures were not individually re-run.
* Manual-mode kill -9 phase: the 300 concurrent-writer rounds completed with
  zero BAD rounds; the dedicated kill loop was not completed successfully
  (the earlier attempt lost the leader connection), so the 200-kill manual
  target is unfinished. Standalone reached 100 kills with zero BAD and Raft
  reached 40 kills with zero BAD.
* The full standalone precision-window run lost its node after the kill phase,
  so its window counts come from the 24-window smoke run.
* `git add` was permission-blocked in my environment, so the new docs/scripts
  are left unstaged in the worktree for the leader to commit.
