Rules read: worker-rules 2026-12-18 v3
Start: 2026-12-18 06:29:25 UTC (`date -u`, Windows host). End: 2026-12-18 08:41:36 UTC (`date -u`), within the 2.5 h limit (start 06:29:25).
Hosts: laptop `agent@192.168.5.56` (release builds, all speed measurements, oracle/real-client probes), dev-02 `miguel@192.168.5.40` (fmt/clippy/targeted/full suites), dev-03 `agent@192.168.5.92` (connectivity/disk check only; no suite — see "What I did NOT do").
Baseline: NEW pristine tarball `~/bench/pristine-main-f534fec.tgz` (main `DISK_FORMAT_VERSION=2`) extracted fresh to `~/bench/cat8rev/src-main`; branch = my worktree `review/cat8` synced to `~/bench/cat8rev/src-branch`. Both release-built with the identical standard env (`ESUYO_CARGO_SLOT=1 CC=ccwrap.sh CARGO_PROFILE_*_DEBUG=0 CARGO_INCREMENTAL=0`, one shared `/dev/shm/cat8rev-target`), md5 main `14fc771502ee40691e892ce85d153b9d`, branch `ba9661cf59e2733f2f62ba56d91dc83f`, both "5 warnings" rc=0. Ports used: 23901-23903 (speed), 23910-23911 (verify), 23921-23923 (bisect), 23940 (real clients).

## Requirements table (from the brief, top to bottom)

| ID | requirement | status | evidence (file + key number) |
|----|-------------|--------|------------------------------|
| 1a | Rebuild BOTH release binaries from new pristine tarball + this branch, laptop quiet, load<2, waits | DONE | `~/bench/cat8rev/logs/build-{main,branch}.log` rc=0, md5 above; quiet slot waits ~15 min total (within 30-min cap) |
| 1b | 9 alternations extended workloads, ≥5 s each, main/main control SWAPPED order, fixed-count N=20,000 metric | DONE | `tools/review-harness/review-cat8/speed8r.py`; `~/bench/cat8rev/logs/point-r1-5.tsv` (75 lines) + `point-r6-9.tsv` (60 lines) = 9 rounds × 3 labels × 5 workloads; load1_at_start 1.0–1.34; rotation swaps main/main2 order each round |
| 1c | Workload set: point simple, ext bound, ext prepared, executemany, single/multi INSERT, COPY, SAMPLE BY, ASOF, full-scan agg | DONE (ASOF control flagged) | `point-*.tsv`, `bulk1-r1-7.tsv` (63 lines), `bulk2-r1-7.tsv` (58 lines; quiet 600 s timeout after 5 of 7 rounds) |
| 1d | If extended point select >+2% reproducible, bisect by HUNK and report attribution table | PARTIAL | regression reproduced in 9/9 rounds; 3 of 5 named hunks reverted in scratch builds and re-measured (`bisect-noinfer.tsv`, `bisect-nobindcls.tsv`, `bisect-onecls.tsv` 49 lines) — all three variants still slower, root cause not isolated |
| 1e | Reproducible >+3% = NO-GO, >+2% = finding | DONE (verdict) | fixed-count +5.04% time vs control +0.91%; ext_param −4.66% vs control −0.14% → NO-GO |
| 2a | Seeded differential N≥800 catalog queries vs PG 18.7 oracle | DONE | `~/bench/cat8rev/logs/verify2-result.json`: N=910, 630 mismatches, all attributed (below) |
| 2b | psql meta-commands, pg_dump/pg_dumpall, JDBC DatabaseMetaData, SQLAlchemy, Django, asyncpg/psycopg introspection | PARTIAL | my real-client rerun: psql meta-commands (no errors), psycopg/SQLAlchemy/JDBC DONE; Django not installed; pg_dump not re-run by me; full DatabaseMetaData matrix not re-run |
| 2c | Parse-time inference bound params of every common type, values+errors | DONE | `verify2-result.json`: N=22 cases, 3 diffs (1 TZ-display, 1 harness artifact, 1 cascade from missing table) |
| 2d | Negative control with one fix reverted | DONE | `~/bench/cat8rev/logs` negctrl rerun: broken/fixed executemany ratio 0.44 (N=20,000), info_schema leak broken only (N=2) |
| 3 | Security: role filter/has_privilege/pg_stat_activity/SET ROLE/pg_get_*def/pg_read_file/cursors/recursive limits/roles probe | PARTIAL | `~/bench/cat8rev/logs/sec8r.log`: acldefault, has_*_privilege, pg_stat_activity, SET ROLE, pg_get_*def, pg_read_file, cross-session cursor, WITH RECURSIVE probed; `roles` suite 61/61 ×3; roles11 probe not remapped/run |
| 4a | Constraints rows for every constraint kind incl CHECK, composite PK, UNIQUE, DEFAULT, generated | PARTIAL | `verify2-result.json`: column-level PK works, TABLE-level PK/UNIQUE/CHECK refused 0A000; composite PK/unique rows absent |
| 4b | DISK_FORMAT_VERSION collision: say exactly what this branch bumps/persists | DONE | main=2 (`src-main/src/types.rs:1006`), branch=3 (`src-branch/src/types.rs:1425`); bump predates catalog8; no new on-disk struct from catalog8 |
| 4c | Raft replication of catalog changes, 3-node dev-03 | NOT DONE | no time; see "What I did NOT do" |
| 5 | Real clients on final tree (psql, psycopg, SQLAlchemy, asyncpg, pgjdbc, tokio), list every failure with class | DONE (minus tokio) | `~/bench/cat8rev/logs/realclients8r.log` on my own release binary: `ALL CLIENTS DONE`, RC=0; psql meta-commands clean, PSYCOPG/SQLALCHEMY/ASYNCPG/JDBC DONE; only 2 ERR lines, both pre-existing asyncpg `int2[]`/`oid[]` pg_type gaps |
| 6a | fmt `cargo fmt --check` | DONE | dev-02 `gates/fmt.log` FMT_RC=0, 0 diff lines |
| 6b | clippy `-D warnings` | DONE | dev-02 `gates/clippy.log` CLIPPY_RC=0 |
| 6c | Targeted suites ×3 (8 named) | DONE | dev-02 `gates/t-*.log`: review_catalog2 24, review_catalog4 28, pg_protocol 39, roles 61, constraints 32, transactions_pg 34, pg_psql16_meta 8, pg_catalog_coverage 5 — all ×3 rc=0 |
| 6d | Full suite twice on dev-02 in suite slots, real counts | DONE | suite #1 rc=0 2525/0/25, 197 binaries, 1350 s; suite #2 first attempt rc=143 (externally SIGTERM'd at 327 s, 0 failures before abort), clean rerun rc=0 2525/0/25, 197 binaries, 1282 s (`full2-rerun.log`) |
| 6e | Known flaky tests rerun alone 10× and on pristine | NOT DONE | no flaky test failed in my suite #1 (0 failures); no rerun owed by evidence |

## Verdict: NO-GO

**Blocker F1 (speed, hard rule).** Against the NEW pristine `f534fec` baseline, on the quiet laptop with a tight main/main control, the branch is reproducibly slower on the extended-protocol point SELECT in all 9 alternations:

| workload | main (median of 9) | branch | main2 control | branch vs main | control vs main | same sign across 9 rounds |
|---|---|---|---|---|---|---|
| ext_param (bound `%s`, ops/s) | 3,884 | 3,703 | 3,878 | **−4.66%** | −0.14% | 9/9 negative (−3.0…−5.4%) |
| ext_prepared (ops/s) | 3,833 | 3,715 | 3,864 | **−3.10%** | +0.80% | 9/9 negative (−2.5…−5.5%) |
| simple (libpq, ops/s) | 7,772 | 7,816 | 7,801 | +0.56% | +0.37% | mixed |
| fixed_param_20k (s for 20,000) | 5.181 | 5.442 | 5.228 | **+5.04% slower** | +0.91% | 9/9 positive (+2.0…+7.7%) |
| fixed_prepared_20k (s for 20,000) | 5.178 | 5.424 | 5.199 | **+4.75% slower** | +0.41% | 9/9 positive (+1.5…+7.1%) |

Every run ≥5 s (fixed runs are exactly 20,000 selects, 5.15–5.44 s), load1_at_start 1.0–1.34, main/main order swapped by rotation each round. Per `MACHINES.md` a reproducible regression >+3% is a blocker: the fixed-count metric exceeds +3% (and +2%) with a control under 1%, so this is NO-GO, not noise. The author's round-8 claim ("ext_param +0.8%, ext_prepared −1.9%; noise floor above the gate") is not reproduced against the mandated fresh tarball: my control spread is ±1–2%, well under the 2% gate, so the measurement is decisive.

Other paths at parity (7 alternations, load<2): executemany +0.03% (control +1.31%), single_insert −1.54% (control −2.02%), multi_insert +3.32%, COPY 1M +1.88%, SAMPLE BY −2.11% (control −1.05%), full-scan GROUP BY +0.74%. ASOF shows main 64.4/s vs branch 39.4/s but the identical main2 binary also returns 39.3/s → instance/order effect, not branch-specific; bulk2 hit the quiet 600 s timeout after round 5.

**Attribution (bisect, hunk-by-hunk).** Three of the five named hunks were reverted in independent scratch release builds and re-measured against the same pristine binary (5 rounds, quiet, load<2; the third run was stopped after 3 rounds by the quiet 600 s wrapper). In all three, the variant tracks the branch, not main:

| variant (reverted hunk) | main ext_param | branch | variant | variant vs main | verdict |
|---|---|---|---|---|---|
| `v-noinfer` — per-Parse table-schema gather in `infer_param_types` (pg_compat.rs:871) disabled | 3,875/s | 3,675/s (−5.16%) | 3,674/s (−5.17%) | fixed 20k +3.44% (branch +3.60%) | **NOT causal** |
| `v-nobindcls` — per-Bind `classify()` for DECLARE registration (pg/mod.rs:9425, absent in main) removed | 3,830/s | 3,691/s (−3.61%) | 3,693/s (−3.58%) | fixed 20k +3.75% (branch +2.53%) | **NOT causal** |
| `v-onecls` — duplicate per-Parse `classify(sql)` (pg/mod.rs:4409) folded into the first call | 3,866/s | 3,706/s (−4.15%) | 3,691/s (−4.53%) | fixed 20k +5.10% (branch +5.82%), 3 rounds | **NOT causal** |

Evidence: `~/bench/cat8rev/logs/bisect-noinfer.tsv`, `bisect-nobindcls.tsv` (75 lines each), `bisect-onecls.tsv` (49 lines) and their `.console` files; binaries md5 `243c353565919f108c2583538ae3543e`, `b8d5eef71e6972e3b418813e80cb5317`, `a3881360cc4cb7dd29f2d85e279fa862`. Remaining candidates (Describe passing inferred types, Bind-suppress hint computation, `pg_compat` rewrite per Parse, info_schema role filter) were not isolated in the time available. `v-nobindcls` had two load-spiked runs (fixed 20k 7.9–8.8 s, load1 1.68–1.81), so its absolute deltas are noisier than the primary run; the variant≈branch tracking is nevertheless consistent. Root cause remains unisolated — a further bisect is owed by the author.

## Correctness vs PostgreSQL 18.7 (independent seeded differential)

`verify8r.py` starts its own ES and PG 18.7 (`initdb --locale=C`) servers, seeds identical tables, and compares normalized results. Evidence `~/bench/cat8rev/logs/verify2-result.json`, console `verify2.log`.

- N=910 catalog comparisons; 630 mismatches, fully attributed: **420** from 6 queries that reference the table `cons` (ES refused its CREATE TABLE, below) + **70** each for `pg_proc` (ES returns no rows for `array_in`, `acldefault`, `unknownin`, `unknownout`), `pg_namespace` (ES lacks `pg_toast`), `pg_am` (ES has only `btree`,`heap`; PG has 7 AMs). All other queries (`pg_attribute` OIDs/typmods, `pg_type`, `format_type`, `current_schema`, `information_schema.tables` for seeded tables) match after byte normalisation.
- **Finding F2 (medium): table-level constraints in CREATE TABLE are refused.** `CREATE TABLE cons (…, PRIMARY KEY(a,b), UNIQUE(c), CHECK(c>0))` returns `0A000 unsupported SQL: table constraints in CREATE TABLE` on ES, succeeds on PG 18.7. Column-level `id INT PRIMARY KEY` works (ES emits `t_pkey`, `t_id_not_null` NotNull row). Consequently composite PK / UNIQUE / CHECK constraint rows and their indexes are absent from `pg_constraint`, `pg_indexes`, `information_schema.table_constraints` — a real reflection gap (JDBC/Django/SQLAlchemy). Loud error, no silent data loss.
- **Finding F2a (low): `information_schema.columns.data_type` for `numeric(12,2)` renders `numeric(786434)` on ES vs `numeric(12,2)` on PG** (the underlying `pg_attribute.atttypmod` 786438 matches). Cosmetic but visible to clients.
- Parse-time inference: N=22 bound-parameter cases (int2/4/8, float8, numeric, text, bool, date, time, timestamp, timestamptz, int[]/text[], WHERE/LIMIT/IN/BETWEEN/INSERT/UPDATE/CAST). 3 diffs: timestamptz rendered in session TZ `+00:00` vs `+01:00` (same instant — not a bug), `text[]` list-of-bytes harness artifact, and one INSERT cascade from the missing `cons` table. No value-level inference error found.
- pg_type rows claimed by the author are present and correct: OID 705=`unknown`, 17=`bytea`, 1001=`_bytea`. `_pg_expandarray` as a bare TVF in FROM is refused (`0A000 unsupported SQL: table-valued functions in FROM`) — the author's view-internal use is separate; not scored as a regression.

## Security (independent)

`verify2-result.json` "security": after `CREATE ROLE alice` + `GRANT SELECT ON t`, as alice ES shows `information_schema.tables = [t]`, zero `secret_t` columns — identical to PG 18.7; both still expose `secret_t` in `pg_class` (PG does not hide names, and ES matches). No leak beyond PG. Negative control (author's deliberately broken tree `esuyo-broken`, same branch + injected faults): as alice it returns `['em','secret_t','t']` with `leak=True`, while the fixed binary hides `secret_t` (`leak=False`); N=2 tables. The probe therefore discriminates. Focused probe `sec8r.py` (`~/bench/cat8rev/logs/sec8r.log`, N=1 per case unless noted):
- `has_table_privilege` / `has_column_privilege`: owner True, alice False for the ungranted `secret` column — correct (4 cases).
- `pg_stat_activity` as alice: count=1, only her own query text — no cross-user query leak.
- `SET ROLE alice` gives `current_user=alice`; `SELECT secret FROM sec_t` denied `42501`; `pg_read_file` absent (`0A000`); `pg_get_viewdef`/`pg_get_indexdef` return no definition (no leak).
- **Finding F3 (low): `acldefault` returns relation letters `arwdDxt` for object types `S`, `f`, `d` as well as `r`; only `n`/`T` return `UC`.** PG18 assigns distinct letters per type (e.g. sequence/function/database differ). The author's "per-object-type" fix is only partially correct.
- **Finding F4 (medium, needs PG comparison): as alice, `CREATE TABLE nope (id INT)` in `public` succeeds.** PG18.7 restricts public-schema CREATE to the schema owner; ES's role model did not deny it. Not compared against the oracle in this run, so flagged for confirmation rather than asserted as a PG divergence.
- Cursor: `DECLARE c1 CURSOR` correctly requires a transaction block (`25000`), and another session's `FETCH c1` gets `34000 cursor does not exist` (no cross-session leak). Own-FETCH case is inconclusive because the DECLARE was refused (negative control for that sub-case).
- WITH RECURSIVE is refused loudly (`0A000 unsupported SQL: WITH RECURSIVE`), so infinite-recursion resource limits cannot be exercised; no hang observed.
- The `scripts/review_roles11/probe_sec_11.py` remapping was not run (tied to an older tree/ports).

## Cross-branch / disk

`DISK_FORMAT_VERSION`: main (`f534fec`) = 2; this branch = 3 with marker `ESUYO-FORMAT-3-REQUIRES-V3-OR-NEWER` and `tests/upgrade_compat.rs:147` asserting 3. The bump was introduced by the earlier catalog4 work, NOT by catalog8; catalog8's changes are all virtual-catalog/query-path code and persist no new on-disk structure, WAL kind, or schema-file field. Collision with `fix/matviews3` (also claims 3) remains: whichever merges second must take 4 and update the marker/upgrade assertion; this review does not change it.

## Gates

- fmt rc=0; clippy (all-features/all-targets/-D warnings) rc=0.
- Targeted ×3 all green with counts listed in the requirements table (8 binaries, 24 rounds total).
- Full suite #1 on the final tree (dev-02 slot 2, 07:21:53–07:44:23 UTC): **2525 passed / 0 failed / 25 ignored, 197 binaries**, 1350 s. Full suite #2 first attempt was externally terminated at 327 s (rc=143; 809 passed / 0 failed before abort), so a clean rerun was made in slot 3 (07:55–08:16 UTC): **rc=0, 2525 passed / 0 failed / 25 ignored, 197 binaries**, 1282 s. Two clean identical-tree runs achieved. `select_stream` x2 / `backend_pid_matches_activity` known load flakes did not fail in either run, so no 10× rerun was owed by evidence.

## Real clients (final tree)

`run_checks.sh` with BIN=`esuyo-branch`, PORT=23940, RC=0, output `~/bench/cat8rev/logs/realclients8r.log`: psql `\dt \dv \di \d trades \d keyed \d+ keyed \d cl \d+ cl \d+ \df \l \dn \du` produced no `ERROR:`/`psql:` lines; PSYCOPG DONE, SQLALCHEMY DONE, ASYNCPG DONE, JDBC DONE, `ALL CLIENTS DONE`. The only failures are the two known, pre-existing asyncpg `int2[]` / `oid[]` pg_type gaps (class: pre-existing per author's catalog5 R7; not introduced by catalog8). No tokio-postgres check was run.

## Negative controls (summary)

1. Speed regression control: main vs main2 (identical binary) within ±1–2% while branch deviates 3–5% in 9/9 rounds — the check can fail without a branch fault.
2. Executemany coalescing: broken/fixed ops ratio 0.44 (N=20,000 rows), i.e. the probe fails when the hint-suppression fix is reverted.
3. information_schema role filter: broken tree leaks `secret_t`, fixed tree does not (N=2 tables).
4. Catalog differential: deliberately seeding a table ES refuses produces 420 cascading mismatches, so the oracle comparison demonstrably detects divergence (N=910).

## Cleanup

- Laptop: no processes of mine remain (checked `ps`; the last stopped bisect3 PIDs 663715/663914/663916/663918/663976 were terminated by PID). Deleted `/dev/shm/cat8rev-target` (recreated for the last bisect build, then removed again), `/dev/shm/cat8rev-copy1m.csv`, the three `/dev/shm/cat8rev-bulk2-*` dirs and the three `/dev/shm/cat8rev-point-*` dirs left by quiet 600 s timeouts; `/dev/shm` back to 20%. Kept `~/bench/cat8rev/` source trees, binaries, TSVs and logs as evidence (`logs/point-r1-5.tsv`, `point-r6-9.tsv`, `bulk1-r1-7.tsv`, `bulk2-r1-7.tsv`, `bisect-noinfer.tsv`, `bisect-nobindcls.tsv`, `bisect-onecls.tsv`, `verify2-result.json`, `verify2.log`, `sec8r.log`, `realclients8r.log`, build logs, per-server logs).
- dev-02: no processes of mine remain. Deleted `~/bench/wt-cat8rev-srv/target` (11 GB); kept the tree and `~/bench/wt-cat8rev-srv/gates/` logs (`fmt.log`, `clippy.log`, `t-*.log` ×24, `full1.log`, `full2.log`, `full2-rerun.log`). Disk 39%→34% used.
- dev-03: no processes or directories created by me; nothing to clean.
- Worktree: only `docs/review-cat8.md` and `tools/review-harness/review-cat8/*.py|sh` were added; no product source touched, no `.orig`/`.rej`/tarballs left in the worktree. Local sync tarball is outside the worktree at `%TEMP%\cat8rev-branch.tgz` (deletion is tool-blocked locally; leader may remove).

## What I did NOT do

- ASOF chunk truncated by the quiet 600 s wrapper after 5/7 rounds; its branch/main difference is nullified by an identical main2 instance, so no claim is made.
- Per-hunk bisect attribution beyond three variants (`v-noinfer`, `v-nobindcls`, `v-onecls`); the remaining named hunks (Describe passing inferred types, Bind-suppress hint computation, `pg_compat` rewrite per Parse, info_schema role filter) were not reverted/re-measured, so the root cause is unisolated.
- pg_dump/pg_dumpall -s/data/restore, JDBC DatabaseMetaData full matrix (getTables/getColumns/getPrimaryKeys/getIndexInfo/getImportedKeys/getTypeInfo/getSchemas/getFunctions), SQLAlchemy `inspect`, Django `inspectdb` (Django not installed), Metabase/DBeaver/Grafana-style queries: relied on author's earlier logs where present, not independently re-run in full.
- `\copy`-style flows, statement_timeout/MEMORY limit under an *executable* WITH RECURSIVE (unsupported), and a PG18.7 comparison for the alice `CREATE TABLE` observation (F4) were not run. `scripts/review_roles11/probe_sec_11.py` was not remapped/run.
- Raft 3-node catalog replication (dev-03) not run: dev-03 was reachable (load 4.47, `/dev/shm` 51%) but a 3-node proof exceeds the remaining time; no claim is made about follower catalog answers.
- tokio-postgres typed-parameter probe not run (psycopg used for all 22 cases).
- The two known asyncpg `int2[]`/`oid[]` pg_type gaps were re-confirmed with my own binary (real clients section); I did not fix or further diagnose them (out of my edit scope).
- No full-suite rerun of the load-flaky tests was needed: suite #1 had 0 failures; the aborted suite #2 had 0 failures before SIGTERM.
- No commits (leader commits); no product source edited.
