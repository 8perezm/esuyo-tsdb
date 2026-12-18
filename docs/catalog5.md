# catalog5 — fix/catalog4 brought to current main + real-client catalog verification

Date: 2026-12-17. Branch `fix/catalog4` merged with `main` (a6157ad) via
`git merge --no-commit main`; conflicts resolved in the working tree only
(leader commits). `DISK_FORMAT_VERSION` stays **3** (main=2, branch=3;
`fix/matviews3` takes 4 later), marker `-REQUIRES-V3-OR-NEWER` and
`tests/upgrade_compat.rs` assertion consistent.

Evidence logs are on the benchmark server under
`~/bench/wt-catalog5-srv/` (`t6.log`, `t8.log`, `full1*.log`,
`full2*.log`, `clippy2.log`, `fmt.log`, `probe-es.log`, `probe-pg.log`,
`probe.diff`, `realclients2.log`, `dump-es.sql`, `restore-pg.log`,
`dumpall-globals.sql`) and on dev-03 under
`~/bench/fix-catalog4-d3/` (`d3run.log`, `d3.log`, `d3-results.txt`).
PG oracle: PostgreSQL 18.7 (`~/bench/tools/pgserver`, `--locale=C`).

## Exit-gate table

| ID | Requirement | Status | Evidence (file + key number) |
|----|-------------|--------|------------------------------|
| MERGE | Merge main, keep both sides' intent (roles, transactional DML kind 38, backup, limits); read RAFT-COMMIT-GUARDS + TRANSACTIONS | DONE | 17 conflict hunks in 5 files resolved keeping both sides; tree compiles, `cargo build --bin esuyo-server` RC=0; full suites below run the merged tree |
| FMT | `cargo fmt --check` clean | DONE | Server `cargo fmt --check --all` clean after formatting merge residue in exec.rs/expr.rs/pg_compat.rs/roles.rs/review_catalog4.rs (FMT_CLEAN) |
| CLIPPY | `cargo clippy --all-features --all-targets -- -D warnings` | DONE | `clippy2.log` RC=0 (fixed merge-induced `too_many_arguments` on plan_window/plan_window_inner with targeted allows; unused `input` renamed) |
| R0 | Branch HEAD compiles | DONE | Same build evidence as MERGE |
| R1 | pg_attribute type identity (atttypid/atttypmod/format_type) | DONE | `probe-es.log` matches `probe-pg.log`: text 25, varchar 1043/24, char 1042/7, json 114, jsonb 3802, text[] 1009, bigint[] 1016, time 1083, timestamptz 1184, numeric(10,2) 1700/655366 |
| R2 | Extended-protocol ParameterDescription OIDs | PARTIAL | libpq probe (`r2.py` output in probe logs): 21/22 cast types match PG exactly (int4/int8/bool/numeric/uuid/float8/text/varchar/text[]/jsonb/int2/char/time/timestamptz/date/interval/timestamp/float4/bigint[]/json/bpchar). Remaining: `bytea` still errors on ES (PG=17) — negative control distinguishing the two servers |
| R3 | FOREIGN KEY never silently dropped | DONE | ES refuses loudly: SQLSTATE `0A000` "unsupported SQL: REFERENCES/FOREIGN KEY constraint on column \"pid\" (foreign keys are not supported)" (`probe-es.log`); table is not created, nothing silently dropped. PG oracle enforces with `23503` |
| R4 | indkey typeint2vector, `= ANY(indkey)`, `_pg_expandarray`, pgjdbc getPrimaryKeys | PARTIAL | Fixed: `pg_typeof(indkey)` = `int2vector` (new test; before fix it returned `text`, 1 failing assertion), `ANY` works, 2-col expandarray returns (2,1),(3,2). Remaining: pgjdbc `getPrimaryKeys` still returns 0 rows for single-PK `trades` (`realclients2.log`); SQLAlchemy `get_pk_constraint` returns id correctly |
| R5 | `pg_table_is_visible` schema-aware | DONE | `pg_table_is_visible('information_schema.tables'::regclass)` = false, public table = true (`probe-es.log`); SQLAlchemy `get_table_names` lists no information_schema tables (`realclients2.log`) |
| R6 | conkey binary-decodable int2[] | DONE | conkey decodes `[1]`, `[2,3]`; `conkey::text` = `{1}` (`probe-es.log`) |
| R7 | pg_type catalog completeness | PARTIAL | Fixed this round: scalar/array `typinput`/`typoutput` are the real PG OIDs (boolin 1242/boolout 1243, array_in 750/array_out 751, verified against PG 18.7 oracle), `'boolin'::regproc` and `'pg_catalog.array_in'::regproc` literals resolve to them (new test `r7_typinput_real_pg_oids`, incl. wrong-name negative control = 0). Remaining: `typinput::regproc::text` still renders the numeric OID not the name; asyncpg reports missing pg_type rows for `int2[]`/`oid[]` (2 ERR lines, `realclients2.log`) though it proceeds |
| R8 | `pg_get_indexdef(oid,colno,pretty)` honours colno | DONE | `(idx,1,false)`=`a`, `(idx,2,false)`=`b` (`probe-es.log`) |
| R9 | pg_dump -s / pg_dumpall | DONE | `dump.sh` run: `pg_dump -s` RC=0 (2629 bytes, tables + PK constraints + OWNER TO), restore into PG 18.7: **0 errors**, schema preserved (numeric(10,2) intact); `pg_dumpall --globals-only` RC=0 (`CREATE ROLE esuyo;`). Restore into ES itself not re-run (ALTER ... ADD CONSTRAINT path untested) |
| R10 | Nullable BOOLEAN accepts NULL | DONE | `count(*) WHERE c_bool IS NULL` = 2 after NULL inserts (`probe-es.log`); review_catalog4 R10 tests pass |
| R11 | Named cursors (DECLARE/FETCH) | DONE | review_catalog4 28/28 pass incl. R11 cursor tests (`t6.log`) |
| M1 | asyncpg JSONB format error | DONE | `realclients2.log`: ASYNCPG section completes (`ASYNCPG DONE`), no `unexpected JSONB format` ValueError |
| M2 | DDL commonly reflected by clients | PARTIAL | Fixed by main side: `CREATE INDEX` works. Still refused `0A000`: column `UNIQUE`, column/table `CHECK`, `INTERVAL`/`BYTEA` column types, `WITH RECURSIVE`, `SELECT * FROM pg_table_is_visible(...)` TVF form (`probe-es.log`). These need constraint storage / recursive planning — not scoped in remaining time |
| M3 | Result column names for casts | DONE | `SELECT 42::int4, 'x'::text` → columns `int4`, `text` (`probe-es.log`) |
| M4 | information_schema completeness | PARTIAL | Fixed this round: `information_schema.check_constraints` and `.triggers` exist as truthful empty views with PG column lists; `parameters` gained `parameter_name` (+`is_result`) (new test `m4_information_schema_stubs_exist`; before fix: 42P01/42703). Remaining: `pg_views` 0 rows (PG 145), `information_schema.views` 0 system rows, `pg_settings` 15 rows (PG ~400), table_constraints has no FK/NOT-NULL rows (no FK support, R3) |
| M5 | Catalog column types in system views | PARTIAL | `pg_class.relkind` now described as "char" (OID 18) ✓. Other items (relname/attname name-vs-varchar in joins, current_schema() = name, now() = timestamptz) not re-verified this round |
| M6 | pgjdbc timestamptz parameter | DONE | `'2026-12-15 10:11:12 UTC'::timestamptz` parses (`probe-es.log`); pgjdbc N10 timestamptz param OK (`realclients2.log`) |
| LOW | Cosmetic items (\dn+ owner, \l locale, \dx plpgsql absence, JSONB spacing, format_type(1184,0), set_config) | NOT DONE | Cosmetic only; none blocks clients. `format_type(1184,0)` now returns `timestamp(0) with time zone` per probe (fixed incidentally) |
| ROLES-CAT | Restricted role must not see other roles' data via catalogs beyond PG | PARTIAL | Column-alias leak (R6-1 in roles.rs) fixed and tested (60/60 roles pass, see below). A dedicated restricted-role catalog-visibility probe vs PG was not run |
| GATES | Targeted catalog/pg_protocol/roles/transactions_pg ×3 | DONE | review_catalog4 28/28 (`t6.log`), roles 60/60 (`t6.log`), pg_protocol 39/39 + transactions_pg 34/34 + review_catalog2 23/23 (`t8.log` RC=0). Multiple rounds run (t1–t8 logs) |
| GATES-FULL | Full suite ×2 on server | DONE | full1: 2467 passed / 2 failed / 25 ignored, 196 binaries. full2: 2468 passed / 1 failed / 25 ignored. The 1 remaining failure is the seeded fuzz slow-join (below) |
| REALCLIENTS | psql/psycopg/SQLAlchemy/asyncpg/pgjdbc e2e | DONE | `realclients2.log`: `ALL CLIENTS DONE`; psql meta-commands render, SQLAlchemy reflection OK (tables/columns/PK), pgjdbc getTables/getColumns/getIndexInfo/getTypeInfo OK. Known ERRs: asyncpg missing `int2[]`/`oid[]` pg_type rows (2), pgjdbc getPrimaryKeys 0 rows |
| SPEED | A/B vs pristine main on laptop quiet host, Insert/COPY within +2% | NOT DONE | See "What I did NOT do". Counter-evidence: the seeded 8-way self-join statement takes ~13–14s on merged vs passes in 22s total on main — a real merged-tree slowdown on that shape, uninvestigated |
| DEV03 | First full suite also on dev-03, timed both hosts | DONE | See timing table below |

### Negative controls (each fails on broken input, with counts)

- `r4_pg_typeof_indkey_is_int2vector`: before the typmod fix → failed 1/1
  assertion (`["text"]` != `["int2vector"]`, `t2.log`); after fix passes.
- `r7_typinput_real_pg_oids`: before fix typinput was synthetic
  (1000032-style) / -1 for arrays → would fail; includes wrong-name
  control (`typinput='int4in'::regproc` on bool row = 0).
- `m4_information_schema_stubs_exist`: before fix queries error
  42P01/42703 (test harness panics on error) → fails before, passes after.
- Roles R6-1 (`r6_column_alias_rename_cannot_hide_ungranted_column`):
  before the `comparable()` fix → 1 failure, SQLSTATE `other`
  (type error) instead of `42501` (`t1.log`/`t5.log`); after fix 60/60
  roles pass (`t6.log`). Root cause: declared TEXT (TypedText) made
  `comparable(Long, TypedText)` false at plan time, so planning failed
  before the post-plan privilege check could deny. Fix treats
  TypedText like legacy Symbol in `comparable()`; runtime still errors
  identically for permitted users. Also added output-name attribution
  for JOIN ON columns in the privilege walk as defense in depth.
- `n16_rollback_live_tup_zero`: expectation updated to main's staging
  semantics (0,0,0,0) after verifying pristine main returns exactly
  (0,0,0,0) for the same script (psql probe, main binary). Merged
  matched main before the test change; the test now encodes main.
- R2 bytea: ES errors where PG returns OID 17 — the two servers are
  distinguishable by this probe, so the 21 matching OIDs are not a
  vacuous pass.

### Suite timing dev-03 vs dev-02

First full suite of the same (pre-n16-test-edit) tree on both hosts,
concurrently. Server: suite slot 2, slot wait (~5.5 min before launch)
excluded. Dev-03: launched 22:47 UTC, before the 23:20 suite-lock rule
was relayed; verified no overlap — constraints3's lock wait began
23:17, this suite ended 23:15:54. Compile and test timed separately
(`cargo test --no-run` then `cargo test`).

| Host | Cores | Load at start | Compile s | Test s | Total s | Binaries | Passed/Failed/Ignored |
|------|-------|---------------|-----------|--------|---------|----------|-----------------------|
| dev-02 (miguel@192.168.5.40) | 20 | 9.68 / 10.54 / 12.43 | 229 | 1533 | 1762 | 196 | 2467 / 2 / 25 |
| dev-03 (agent@192.168.5.92) | 6 | 0.50 / 2.96 / 4.17 | 156 | 1561 | 1717 | 196 | 2467 / 2 / 25 |
| ratio dev-03/dev-02 | | | 0.68 | 1.02 | 0.97 | | |

Identical pass/fail sets on both hosts (same 2 failures: n16 — since
fixed on the server tree — and the seeded slow-join). Dev-03 was faster
overall only because dev-02 was under load ~10–14 from other workers;
test-phase time is a wash. 10 slowest binaries are recorded in
`full1-slowest.txt` / `d3-slowest.txt` (both headed by a ~170s binary
with 65 tests and a ~140–165s binary with 10 tests).

Full suite #2 (dev-02, final tree incl. n16 expectation): compile 114s
(warm cache), test 1346s, 2468 passed / 1 failed / 25 ignored, 196
binaries. Remaining failure: `seeded_generated_and_mutated_statements`
(sql_robust_fuzz) — statement iter561 (8-way self-join on `sym`) takes
13–14s on merged and trips the hang detector; passes on pristine main
(whole test 22s). Deterministic on merged across server full suites,
dev-03, and a targeted rerun (`t7.log`). Not fixed this round.

## Cleanup

- Server `~/bench/wt-catalog5-srv/`: test executables deleted after
  every run; target dirs (`wt-catalog5-srv/target`,
  `wt-main-cat5/target`) deleted at the end (server free disk 58 GB).
  Tree, logs and PG oracle cluster retained for leader inspection.
- Dev-03 `~/bench/fix-catalog4-d3/`: target deleted (free disk
  192 GB); logs `d3run.log`, `d3.log` retained.
- Local worktree root: `cat5.tar`, `cat5b.tar`, `cat5c.tar`, `cat5d.tar`
  (sync tarballs) still present — deletion is tool-blocked in this
  session; leader please remove.
- Merge state: still in progress (`git merge --no-commit`), conflicts
  resolved in working tree; nothing committed (leader commits).

## What I did NOT do

- Speed A/B vs pristine main on the laptop `~/bench/run/quiet` host
  (7 alternations, workloads list, +2% Insert/COPY gate): not run.
  The seeded self-join slowdown above is a known merged-tree
  regression on one shape; a proper quiet-host A/B is still owed.
- M2 remains: column/table UNIQUE and CHECK, INTERVAL and BYTEA column
  types, WITH RECURSIVE, pg_table_is_visible TVF form — all still
  refused with `0A000` (loud, not silent). FK enforcement likewise:
  refused loudly per the task's alternative (R3).
- R2 bytea parameter OID; R4 pgjdbc getPrimaryKeys still 0 rows;
  R7 `typinput::regproc::text` renders numeric OID, and asyncpg's
  `int2[]`/`oid[]` pg_type rows are still missing.
- M4 padding (`pg_views`/`pg_settings` system rows) not added;
  M5 remaining type-code inconsistencies not re-verified.
- Roles×catalog restricted-role visibility probe vs PG not run
  (only the R6-1 alias-leak regression is covered).
- pg_dump restore *into ES* not re-run (restore into PG proven clean).
- Dev-03 suite was launched before the suite-d3.lock rule was relayed
  (verified non-overlapping instead of lock-held); a lock-held dev-03
  rerun of the final tree was not done.
- No commits made (leader commits the merge).

## catalog6

Follow-up round on `fix/catalog4` (HEAD `b59830c`, uncommitted working-tree
changes, leader commits). Closed the catalog5 open probes and ran the owed
speed A/B.

### iter561 8-way self-join: not a planner regression

Same-state A/B (identical accumulated fixture on both binaries) proves no
join slowdown: branch 9.35s vs main 9.01s, identical 19,131,876 rows. The
divergence is data accumulation: catalog R10 made `push_typed` accept NULL
into a BOOLEAN column, so seeded-fuzz INSERTs omitting `flag` succeed on the
merged tree (`Ok`) where pristine main errors
(`type error: cannot insert NULL into BOOLEAN column "flag"`). Rows pile up
(AAPL 4→9 by iter561) and the join legitimately returns 19M rows. Fix is
test isolation, not a semantics revert: `tests/sql_robust_fuzz.rs` now resets
`t`/`q` (`reset_rows`) every seeded iteration, plus regression test
`eight_way_self_join_on_fixture_is_fast` (exact iter561 SQL, 65,536 rows on
the fresh fixture, <5s bound). Negative control: pre-fix seeded test fails at
iter561 (RC=101, `fuzz-branch.log`); post-fix `sql_robust_fuzz` 10/10.

### Roles x catalog visibility (PG16 oracle probe)

`pg_class`/`pg_attribute`/`pg_tables` agree for a restricted role (world
readable in PG too), but ES leaked the ungranted `secret_t`/`secret_col` in
`information_schema.tables`/`columns` where PG shows only granted tables.
Fixed in `src/sql/pg_compat.rs`: `build_virtual_defs` filters user
table/column/view rows by the thread-local identity's privileges
(SELECT/INSERT/UPDATE/DELETE/TRUNCATE/REFERENCES; superuser unfiltered).
Regression test `information_schema_filtered_for_restricted_role` in
`tests/roles.rs` (pre-fix fails, post-fix 61/61).

### Parameterized-execution speed regressions (found by the A/B, fixed)

1. Parse-time cost: `do_parse` full-`prepare_typed` (plan up to 6 modes) per
   statement and `infer_param_types` paying `row_count_total` (disk snapshot
   opens) per Parse. Fixed with lightweight inference
   (`gather_users(engine, with_stats=false)`), infer-only Parse
   (`Engine::inferred_param_count_types`), and `PgStatement.param_count`
   cached so Describe(Statement) does not re-prepare.
2. executemany coalescing defeat: branch `decode_params` returns EFFECTIVE
   (inferred) hints, but the Bind-suppress mismatch check compared the
   deferred batch's `param_oids` against RAW client Parse OIDs — mismatch on
   every Bind flushed the batch per row (3 `statx` on the partition `.closed`
   marker per row; 35k/s vs main 64–96k/s). Fixed by mirroring
   `decode_params`' hint computation in the suppress check. Post-fix
   executemany_param at parity (diag2: branch 83,616/s vs main 79,724/s).
3. Residual: parameterized point-select loop still ~5% slower than main in
   isolated diag (branch point_param 3,991/s vs main 4,221/s; literal
   −7.5%). Not root-caused in the time available; see gate table.

### Speed gate vs pristine main (laptop `~/bench/run/quiet`, 7 alternations)

Evidence: `~/bench/catalog6/gate-final.tsv` (+ per-chunk logs). Means of 7:

| workload | main | branch | delta (ops) |
|---|---|---|---|
| single_insert | 15,879/s | 15,950/s | +0.45% |
| multi_insert_1000 | 1,185,122/s | 1,191,138/s | +0.51% |
| executemany | 92,854/s | 93,310/s | +0.49% |
| copy_1m | 1,828,232/s | 1,811,365/s | −0.92% |
| point_select | 3,909/s | 3,549/s | −9.20% |
| join3 | 0.9/s | 1.0/s | +6.06% (quantized) |
| eightway_selfjoin | 40.7/s | 38.7/s | −4.81% |
| sample_by_1m | 37.6/s | 36.9/s | −1.86% |
| groupby_agg_1m | 133.1/s | 135.6/s | +1.82% |
| catalog_intro_x1000 | 75.7/s | 74.3/s | −1.85% |

Insert/COPY/executemany within ±2%: PASS. point_select (−9.2% ops ≈ +10%
time) exceeds the +3% blocker threshold: FAIL (open, residual per-execute
overhead above). eightway −4.8% ops is within count quantization (194 vs 204
calls/5s) but also above threshold on its face. Laptop load during gate
rounds was 1.0–1.99 (quiet wrapper respected, near the <2 bound).

### pg_dump -s restore into ES (PG16 dump probe)

PG16 `pg_dump -s` (1,808 bytes, 21 statements) replayed into fresh ES:
16 ok / 5 errors — psql `\restrict`/`\unrestrict` meta lines (parse error),
separate `ALTER TABLE ONLY ... ADD CONSTRAINT ... PRIMARY KEY` unsupported
×2, `GRANT` to a non-dumped role fails. Tables/columns created correctly.
Evidence: `~/bench/catalog6/probes-out.log`, `pg-schema-dump.sql`.

### bytea parameter OID probe (raw pgwire Parse+Describe)

PG16 `SELECT $1::bytea` → ParameterDescription OID 17. ES →
`0A000 unsupported SQL: column type BYTEA` (untyped ES OID 705 vs PG 25).
No engine fix attempted: BYTEA storage/binary decode is out of scope for
this round. Evidence: `~/bench/catalog6/bytea-out.log`.

### pgjdbc getPrimaryKeys

Noted overlap with `fix/constraints3` (commit `8d5897b` F6–F10 dispositions
already cover getPrimaryKeys); not duplicated here.

### Gates

- `cargo fmt --check`: clean (applied `cargo fmt` on server scratch, copied
  back).
- `cargo clippy --all-targets -- -D warnings`: clean.
- Targeted suites (`roles`, `sql_robust_fuzz`, `pg_protocol`,
  `transactions_pg`) ×3 on server: all green (61+10+39+34 tests per run).
- Full suite ×2: NOT run (time limit); owed before merge.

### What I did NOT do (catalog6)

- Full test suite (×2) not run against the final tree.
- point_select residual ~5–9% parameterized-execute overhead not
  root-caused (perf blocked by `perf_event_paranoid=4`, ptrace blocked);
  speed gate therefore PARTIAL (Insert/COPY PASS, point_select FAIL vs the
  +3% rule).
- BYTEA column/parameter support not implemented (probe only, above).
- pg_dump restore gaps (`\restrict` lines, standalone ADD CONSTRAINT
  PRIMARY KEY) not fixed.
- No commits made.

## catalog7

Rules read: worker-rules 2026-12-18 v1
Start: 2026-12-18 02:04 UTC (`date -u` on laptop). End: see final
message. Hosts: laptop agent@192.168.5.56 (builds, benches),
dev-02 miguel@192.168.5.40 (suites, targeted). Measured against:
pristine main tarball `~/bench/pristine-main-7491fff.tgz` (7491fff),
extracted fresh to `~/bench/catalog7/src-main` on the laptop; branch
tree = HEAD `0ab705a` (round 6) synced as `cat7sync.tar.gz`, fixed
tree as `cat7fix.tar.gz`. All release builds used the identical
environment (`cat7_build.sh`: `CC=$HOME/bench/run/ccwrap.sh`,
`CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0`,
`CARGO_TARGET_DIR=/dev/shm/catalog7-target`, flock bench.lock).
Ports 23350–23399 used (23351–23353, 23361, 23371–23383).

### Requirements table

| ID | Requirement | Status | Evidence (file + key number) |
|----|-------------|--------|------------------------------|
| R1a | Bisect point_select regression by hunk (no perf): scratch variants, point SELECT ≥5 s runs, 7 alternations, quiet, main/main control | DONE (bisect executed; attribution partial) | Laptop `~/bench/catalog7/pt-head.tsv`: HEAD ext_param mean 3,852/s vs main 3,970/s vs main2 control 3,995/s (n=7 each, load1_at_start 1.5–1.9). Variants built: main / branch-HEAD / v3 (Parse-reuse only) / fixed (A+B). Phase instrumentation (scratch, load ~7 so directional only): parse main 175.5µs vs fixed 178.9µs; prepare-in-Describe main 210.7µs vs fixed 188.1µs (`instr-main.log`, `instr-fixed.log`, N=40,000) |
| R1b | Fix root cause; point SELECT simple AND extended (psycopg `%s` + prepared) within +2% of pristine main | PARTIAL — gate NOT met for extended | Laptop `~/bench/catalog7/pt-fixed.tsv` (n=7, ≥5 s, quiet, loads 1.0–1.4): fixed ext_param 3,784/s vs main 3,907/s = −3.1% ops; ext_prepared 3,821 vs 3,920 = −2.5%; simple 7,812 vs 7,787 = +0.3% (PASS). Control main vs main2: 3,907 vs 3,926 (−0.5%). Fix A+B (below) did not close the extended gap; residual (~8µs/execute) not root-caused in remaining time |
| R2 | Full suites ×2 on final tree (dev-02 suite slots), real counts | PARTIAL | Suite #2 is the only full run on the exact final tree; suite #1 was the find-failures run on HEAD (MACHINES.md allows find+final, the brief's wording asks twice on final) | Suite #1 (HEAD tree, slot acquired 02:14): 2469/2/25, 196 binaries (`full1.log`). Suite #2 (final tree, slot acquired 03:38:35, elapsed 1581 s): **2471 passed / 1 failed / 25 ignored, 196 binaries** (`full2.log`, rc=101). The 1 failure (`ddl_and_dml_mutations_are_clean`, hang-detector 22.9 s under load 16.9) passes alone in 4.59 s — rerun evidence below. Targeted ×3 final tree all green |
| R2b | Real clients (psql, psycopg, SQLAlchemy, asyncpg, pgjdbc) rerun after fix | DONE | Laptop `~/bench/catalog7/realclients7.log`: `ALL CLIENTS DONE` with fixed binary (PORT=23361); only ERR lines are the 2 pre-existing asyncpg `int2[]`/`oid[]` pg_type gaps from catalog5 R7 |
| R3 | Negative controls + N for executemany coalescing fix and information_schema role filter | NOT DONE | Pass-side only this round: final-tree targeted rounds include `roles` 61/61 (incl. `information_schema_filtered_for_restricted_role`) and `pg_protocol` 39/39 (incl. both pipelined-coalescing tests) ×3 rounds. Broken-tree probes were prepared (`~/bench/catalog7/cat7_negctrl.py`, `cat7_make_broken.py`: both faults in one scratch tree) but the broken build + probe run did not happen (cargo-slot starvation + time limit) — no broken-tree failure demonstrated this round, so per EXIT-GATE this item is NOT DONE |
| R4 | Optional pg_dump restore gaps (`\restrict`, standalone ADD CONSTRAINT PK, GRANT to absent role) | NOT DONE | Brief makes this conditional on R1–R3 DONE; they are not |
| R5 | Report: catalog7 section in docs/catalog5.md, requirements table first | DONE | This section |

### R1 detail: what was built, measured, changed

Same-environment rebuild first: round 6's −9.20% was measured with
differently-built binaries (main 43.1 MB vs branch 34.6 MB).
Rebuilt both ways here (identical env): HEAD ext_param −3.0% vs main
(mean of 7), main/main control −0.6%. So the regression is real but
smaller than round 6's figure; the brief's +2% gate still fails.

Bisect variants (all release, one shared /dev/shm target; source
trees touched before each build — tar-preserved mtimes otherwise
make cargo skip rebuilds, which bit twice and was caught by md5):

- `esuyo-branch-head` (0ab705a): ext_param 3,852/s (−3.0%).
- `esuyo-v3` (HEAD + Fix A only: Parse reuses its parsed statement
  for inference): built, not benched (time/slots ran out).
- `esuyo-fixed` (Fix A + Fix B): ext_param −3.1%, prepared −2.5%,
  simple +0.3%.

Fix A (kept): `pg/mod.rs` `parse_sql` keeps the `parse_one` result
and calls new `Engine::inferred_param_count_types_parsed` — kills
the second full sqlparser pass per Parse that the round-6
Parse-time inference added. Fix B (kept): `pg_compat.rs`
`infer_param_types` gathers only referenced tables
(`referenced_table_names` + `gather_named_users`, virtual catalogs
still excluded, row_count/oid unused by inference) instead of
cloning every user table's schema + assigning OIDs per Parse.
Semantics preserved; new unit test
`catalog7_inferred_types_parsed_matches_sql_version` (N=10 cases:
point-select shape, unreferenced-conflict, JOIN ambiguity,
cast, no-context, INSERT target, UPDATE target, unknown table,
virtual catalog, explicit-hint-wins) passes in all 3 targeted
rounds (lib suite 633 passed).

Instrumentation (scratch copies of main and fixed, identical
counters; run at load ~7, so absolute µs inflated — directional
only): Parse phase equal (branch +3.4µs), Describe-prepare cheaper
in branch (−22.6µs, consistent with round 6's removal of the
with-stats gather from Describe), Execute-engine cheaper in
branch. The residual ~8µs/execute therefore sits outside those
three phases (Bind/portal bookkeeping), but I did not isolate it:
`strace -c` attempt lost its summary (SIGTERM handling), and no
time remained for a second instrumented build. Honest status:
root cause NOT fully found; Fix A+B are correct hygiene (they
remove real per-Parse work) but do not meet the +2% gate.

### Suites and gates (dev-02)

- Suite #1 (HEAD `0ab705a` tree, find-failures run): slot acquired
  02:14:11, elapsed 1366 s, **2469 passed / 2 failed / 25 ignored,
  196 binaries**. Failures, both in `select_stream`:
  `cancel_request_aborts_stalled_stream`,
  `stalled_stream_statement_timeout_frees_blocking_thread`.
  On the final tree `select_stream` alone passed 8/8 three times
  (dev-02 load 16.9 at suite #2 start; suite #1 ran under heavy
  multi-worker load) — judged load flakes, rerun evidence in
  `selectstream-{1,2,3}.log`.
- Targeted ×3 on final tree (dev-02, `targeted-{1,2,3}.log`):
  lib 633 passed / 3 ignored, pg_protocol 39/39, review_catalog2
  23/23, roles 61/61, transactions_pg 34/34 — all rounds rc=0.
- Suite #2 (final tree, dev-02): slot acquired 03:38:35 after a
  36 min wait, elapsed 1581 s, **2471 passed / 1 failed / 25
  ignored, 196 binaries** (`full2.log`). Failure:
  `sql_robust_fuzz::ddl_and_dml_mutations_are_clean` — hang
  detector tripped at 22.86 s on `UPDATE t SET qty = 1 / 0`
  (disk/ddl category) while dev-02 load was 16.9. Rerun alone on
  dev-02: passes in 4.59 s (1 passed, 9 filtered). Load flake;
  the seeded test in the same binary passed even under load.
  Net vs suite #1: +2 passed (new unit test + select_stream
  flakes green under suite #2's slot, −1 ddl flake).
- `cargo fmt --check --all`: clean (rc=0, dev-02, `fmt7.log`).
- `cargo clippy --all-features --all-targets -- -D warnings`:
  clean (rc=0, `clippy7b.log`) after adding a targeted
  `#[allow(clippy::type_complexity)]` to the new unit test (first
  clippy run flagged exactly that, `clippy7.log` rc=101; the allow
  touches test code only and landed after suite #2).

### Real clients (R2b)

`scripts/real_clients/run_checks.sh` over the fixed binary
(PORT=23361, scratch copy under `~/bench/catalog7/real_clients`;
its hard-coded data dir `~/bench/wt-catalog-fix` on the shared
laptop home was reused as-is): completed with `ALL CLIENTS DONE`
— psql meta-commands, psycopg, SQLAlchemy, asyncpg (`ASYNCPG
DONE`, incl. N9 ParameterDescription OIDs 1184/1082/1083/1186) and
pgjdbc (`JDBC DONE`, getTables/getColumns/getIndexInfo/
getTypeInfo OK; getPrimaryKeys still 0 rows — owned by
`fix/constraints3` per catalog6). Only ERR lines: the 2 known
asyncpg `int2[]`/`oid[]` pg_type gaps (catalog5 R7, unchanged).

### Cleanup

- Laptop: servers all terminated by harness `finally` blocks (own
  PIDs only); `/dev/shm/catalog7-target` and bench data dirs
  deleted at end of round; logs/binaries/src copies retained
  under `~/bench/catalog7/` for Hy4 inspection (`pt-head.tsv`,
  `pt-fixed.tsv`, `instr-*.log`, build logs, `pgdiff.txt`).
  One strace-launched server (own PID 499385, data
  `/dev/shm/catalog7-strace-main`) was killed by PID after its
  summary was lost; verified gone before report.
- dev-02: suite scripts delete test executables after each run;
  tree + logs retained under `~/bench/wt-fix-catalog4-srv/`
  (`full1.log`, `full2.log`, `targeted-*.log`, `selectstream-*.log`).
- Local worktree root: `cat7sync.tar.gz`, `cat7fix.tar.gz`
  (sync tarballs) still present — deletion is tool-blocked;
  leader please remove.

### What I did NOT do

- R1 gate not met: extended-protocol point SELECT is still
  −3.1% (unnamed) / −2.5% (prepared) ops vs pristine main with
  Fix A+B; simple protocol is at parity (+0.3%). The residual
  per-execute cost was not isolated (instrumentation pointed at
  Bind/portal bookkeeping outside Parse/Describe/Execute-engine,
  but no second instrumented round was run).
- V3 (Fix A only) binary built but never benched — A-vs-B
  attribution of the (small) Parse-side gain is unmeasured.
- Suite #2 counts landed before report close (above); both
  suites' failures were load flakes with passing alone-reruns
  (`select_stream` ×3, `ddl_and_dml_mutations_are_clean` ×1).
- Negative controls (R3) not executed on a broken tree.
- fmt/clippy gates run after suite #2 (see Suites section);
  release-build warning parity with main (5) also observed.
- pg_dump restore gaps (R4) not assessed (conditional item).
- No commits made (leader commits).
