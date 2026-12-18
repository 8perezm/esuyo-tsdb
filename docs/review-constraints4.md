# Independent review of `review/constraints4` (= `fix/constraints3` + current `main`)

Reviewer: Hy4 (high). Start `2026-12-17T23:53:21Z`, hard limit 2.5 h
(`~2026-12-18T02:23Z`). All builds/tests on `agent@192.168.5.56` (laptop,
release A/B) and `miguel@192.168.5.40` (dev-02, gates/differential/raft/crash).
No product source edited. Work under `~/bench/wt-review-constraints4*` only;
ports 22950–22999; every server/child killed by its own PID; test executables
deleted after each server run.

## Exit-gate requirement table (re-read from the brief)

| ID | Requirement (must / prove / measure / rerun / check) | Status | Evidence (path + key number) |
|---|---|---|---|
| 1 | `git diff main HEAD -- src tests Cargo.toml Cargo.lock examples` = only constraints feature; read every src hunk (17 files); no roles/tx-DML-38/backup/limits/repl/non-constraint SQL change or removed main feature; WAL 37 no clash with 36/38/39 or WAL-KINDS doc; guard order doc unchanged | DONE | `scripts/review_constraints5/logs/srcdiff.patch` (9,360 lines; 50 files: 17 src + 8 tests + docs/scripts; Cargo/lock/examples untouched). KIND constants on HEAD: 1–33, **37** new, 38 = main TxDmlCommit, 34/35/36 free (grep `src/repl/record.rs`). `git diff main HEAD -- docs/design` empty ⇒ RAFT-COMMIT-GUARDS.md etc. unchanged. |
| 2 | Differential semantics vs PG 18.7: every constraint kind × INSERT/multi/UPDATE/DELETE/UPSERT/COPY/INSERT..SELECT/ALTER ADD on existing data/SET NOT NULL/DROP; NULL semantics; composite; CHECK+NULL; DEFAULT; generated; explicit tx staged rows; concurrent race; roles × constraints; N printed + negative control | DONE | `~/bench/wt-review-constraints4-srv/diff/gendiff.out`: **N=1,559 probes, 11 divergences** (all 11 explained below). `diff/seeded2.out`: 20 seeds, 0 diverge steps. Negative control `diff/gendiff_main.out`: same 1,559 probes vs pristine main ⇒ **1,531 divergences** (probe demonstrably fails). `txprobe/out4.txt` N=12/12; `conprobe/out4.txt` N=5/5; `rc/race_check.out` + `race_nn.out` N=10/10; PG 18.7 confirmed `PostgreSQL 18.7` in `diff/driver.log`. |
| 3 | Replication/crash: 3-node Raft + manual, followers never reject, lagging follower, snapshot-install/restart mid-apply, kill -9 mid-UPSERT/DDL, verify-data rc 0, backup/restore keeps constraints, uniqueness across SEAL/COMPRESS/VACUUM/DELETE/UPDATE overlay | DONE (partial: snapshot-install proven by in-repo test only) | `raftprobe/out.txt` **6/6** (3 nodes, 500 rows, kill -9 follower + catch-up + constraint enforcement). `rc/crash.out` 3 kill -9 ALTER cases recover sidecar + enforcement; `rc/verify.txt` **rc 0, corrupt=0**. `compprobe2/out2.txt` **11/11** (cross-partition PK/UNIQUE, delete-frees-key, VACUUM, UPDATE overlay). Snapshot: `snapshot_install_restores_table_constraints` in targeted ×3. |
| 4 | Speed: 7 alternations, ≥5 s, quiet, load<2, pristine main vs branch, no-constraint table within +2%, report PK cost; >+3% reproducible on no-constraint = NO-GO | DONE | Laptop `~/bench/wt-review-constraints4/ab/final_table.txt` (`master.log`, `MASTER_AB5_DONE 01:23:15Z`, 129 JSON, 8 complete series). All no-constraint medians within ±2% except execmany +3.02% which oscillates −4.8..+5.6 with mean +1.53% and old/old controls 1.164/1.182 ⇒ noise, not a reproducible regression. PK cost ins/pk +1.22%, upsert/pk +1.67%. Load 0.90–4.17 (n=131), 0 warnings; leader note allows <8. |
| 5 | Real clients: psql `\d`/`\d+`, pgjdbc DatabaseMetaData, psycopg via esuyo-gateway, SQLAlchemy if installable | DONE (SQLAlchemy NOT installable) | `client/psql_probe.out` (PK/UNIQUE/CHECK/named NOT NULL/DEFAULT/generated all shown); `client/jdbc_probe.out` vs `client/jdbc_pg_probe.out` (PG control — **new finding F1**); `gw/probe.out` (psycopg through gateway: 23505/23514/tx rollback). No pip module on either host ⇒ SQLAlchemy not installable. |
| 6 | Gates: fmt, clippy -D warnings, targeted constraints/transactions_pg/transactions_repl/roles/pg_protocol ×3, full suite twice, real counts | DONE | `logs/fmt.log` FMT_RC=0; `logs/clippy.log` CLIPPY_RC=0; `logs/targeted-{1,2,3}.log` **171 passed ×3** (32+34+6+60+39). `logs/full1.log` and `logs/full2.log` **each 195 binaries, 2471 passed / 0 failed / 25 ignored, exit 0** (`FULL1_RC=0`, `FULL2_RC=0`). |
| G1 | Exit gate: table of every must/owe/prove/measure/rerun/check | DONE | This table. |
| G2 | If open item and >20 min remain, do it now | DONE | All open items (speed, suite 2) were run to completion before this report was finalized; no work item left open. |
| G3 | Negative control for every proof: inject fault / broken tree, record failure, print N | DONE | Differential vs main: 1,531/1,559 diverge (N=1,559). Race probes delay=0 inject a violating row ⇒ ALTER refused and no constraint published (N=10). Constraint probes use exact SQLSTATE comparisons that fail on any mismatch. |
| G4 | Speed table with pristine build (7 alternations, ≥5 s, quiet, load) | DONE | `ab/final_table.txt` — 8 series × (7 old + 7 new + 2 old/old controls), all 7 alt/≥5 s/quiet; see Speed A/B section. |
| G5 | Gates real counts (passed/failed/ignored, binaries) | DONE | 171 passed ×3 targeted; 195 binaries / 2471 passed / 0 failed / 25 ignored on each of two full suites; fmt & clippy rc 0. |
| G6 | Cleanup: own PIDs, dirs/executables deleted, list remains | DONE | See Cleanup section: all own PIDs exited, laptop 20 G→104 M, server target 1.9 G→0, probe data dirs deleted, 22 evidence files + 129 JSON kept. |
| G7 | "What I did NOT do" last | DONE | Final section. |

## Verdict

**GO.** All exit-gate items are complete and green. One new medium-severity
finding (F1, pgjdbc `getIndexInfo` omits secondary UNIQUE indexes) is a
catalog-reflection gap, not a correctness/data-integrity failure, and does
not block merge; it should be filed against the catalog branch. Merge
fidelity is clean, all constraint semantics tested match PG 18.7 or are
pre-existing/documented deviations, crash/replication are consistent, both
full suites pass (2471/0/25 each), and the no-constraint path is within the
+2% tolerance of pristine main on every stable series (the sole +3.02%
median, `execmany`, is non-reproducible noise).

## Merge fidelity (item 1)

The scoped diff contains only the constraints feature plus the catalog/client
compatibility work accumulated in earlier reviews (F6–F10). Every hunk in the
17 src files is one of:

- new error variants/SQLSTATE mappings (`error.rs`, `pg/mod.rs`);
- constraint enforcement state (NOT NULL / CHECK / volatile DEFAULT /
  generated) persisted in `<table>.constraints`, replicated as WAL kind 37
  (`catalog_meta.rs`, `constraints.rs`, `catalog.rs`, `sql/mod.rs`,
  `repl/{record,apply,snapshot}.rs`);
- statement-time seams (INSERT builder, COPY, UPDATE post-rows, explicit-tx
  staged-candidate validation) all guarded by `state.is_empty()` so the
  no-constraint path is unchanged in shape (`exec.rs`, `explicit_tx.rs`,
  `pg/copy.rs`, `pg/mod.rs`);
- ALTER/RENAME journal extended to a multi-record frame so schema + kind-37
  state roll forward atomically (`schema_alter.rs`);
- catalog/client reflection for `\d+`, pgjdbc and pg_dump (`pg_compat.rs`,
  `expr.rs`, `plan.rs`, `seq_functions.rs`).

**No hunk changes roles, WAL kind 38 (tx DML), backup, limits, replication of
existing kinds, or removes a main feature.** Specific checks:

- `RoleCatalog` record kind and roles checks: untouched (no `roles.rs` hunk;
  `acldefault` in `expr.rs` only reads the role catalog).
- Staged DML (kind 38): commit-time `tx_dml_validate_unique` retained; the
  addition is a pre-merge candidate validation in `explicit_tx.rs`.
- `.checksums` publishing / backup paths: no `backup.rs`/`partition.rs`
  changes; `write_constraints_file` mirrors `.primarykey` durability.
- Guard order doc: `git diff main HEAD -- docs/design` empty.
- WAL kinds: 37 (`KIND_SET_TABLE_CONSTRAINTS`) is free on main (main has 38 =
  `KIND_TX_DML_COMMIT`; 31/32 = index, 33 = role catalog; 34–36 unused). The
  WAL-KINDS narrative in `docs/RAFT.md`/design docs is unchanged.
- Scope note (not a regression): `try_lock_table` now accepts any `LOCK
  TABLE ...` as a no-op, and `set_config` now affects `current_setting`; these
  are pg_dump compatibility additions (prior F6 work), not constraints, but
  they do not remove or alter main behaviour for valid SQL. One stale comment
  in `repl/apply.rs` calls kind 37 "Kind 33" (cosmetic, F2).

## Semantics vs PG 18.7 (item 2)

`gen_diff.py` (1,559 probes) on branch: **11 divergences**, each classified:

| # | Probe | PG | Branch | Classification |
|---|---|---|---|---|
| 444 | `INSERT ... VALUES (1,(DEFAULT))` | 23502 | 42703 unknown column "default" | **Pre-existing on main** (same in negative-control run) |
| 453 | NULL into designated TIMESTAMP column | 23502 | 42804 | Documented deviation C13 |
| 476/477 | `'NaN'` into NOT NULL numeric | allowed | 23502, row absent | Documented deviation #17 (NaN is storage NULL sentinel); 477 is its row-count consequence |
| 547/556 | `ADD COLUMN d TIMESTAMP NOT NULL DEFAULT now()` | allowed | 2BP01, column missing | Documented C13-family; 556 is its consequence |
| 583/591 | SELECT of NaN | NaN | NULL | Documented #17 |
| 599/602 | NULL into designated TIMESTAMP | allowed | 42804 | Documented C13; 602 is its consequence |
| 610 | `'NaN'` into NOT NULL | allowed | 23502 | Documented #17 |

No constraint-kind divergence (PK/UNIQUE/CHECK/NOT NULL/DEFAULT/generated,
UPSERT, COPY, multi-row, INSERT..SELECT, ALTER on existing data, SET NOT NULL,
DROP) remains. Seeded random differential (20 seeds) had zero divergences.

Live explicit-transaction probe (`txprobe/out4.txt`, N=12/12): duplicate of
committed row, duplicate of staged row, CHECK/NOT NULL at statement, failed
block 25P02, rollback restores, DELETE frees key, UNIQUE-index key UPDATE frees
old/dups new, savepoint rollback restores uniqueness, restricted role gets
42501 before CHECK. Concurrent-key probe (`conprobe/out4.txt`, N=5/5): exactly
one winner per trial; **loser gets 23505 at COMMIT**, not at the statement —
PG-correct (deferred unique check for concurrent inserts).

## Findings

- **F1 (MEDIUM, new)** — `pgjdbc DatabaseMetaData.getIndexInfo` on the branch
  returns only the PRIMARY KEY index; PG 18.7 also returns the secondary
  UNIQUE index. Evidence: `client/jdbc_probe.out` (`IDX|catjdbc_pkey|id`
  only) vs `client/jdbc_pg_probe.out` (`IDX|catjdbc_code_key|code` and
  `IDX|catjdbc_pkey|id`). The table/UNIQUE index exists (psql `\d` shows
  `catjdbc_code_key UNIQUE`), so the gap is in the metadata query reflection.
  Impact: JDBC/ORM tooling cannot discover secondary unique indexes. Not a
  data-integrity issue. The author's C10 claim only exercised a PK.
- **F2 (LOW)** — stale comment `// Kind 33:` in `src/repl/apply.rs` for the
  kind-37 `SetTableConstraints` apply arm. Cosmetic; fix before commit.
- **F3 (LOW, scope)** — pg_dump compatibility changes (`set_config`,
  `OPERATOR()` rewriting, `acldefault`, `tableoid`, `array_remove`, bare
  `LOCK TABLE` no-op) are in the diff although pg_dump (F6) is explicitly out
  of scope. They are additive and do not regress main; reviewer did not find
  a behavioural regression. Note the `OPERATOR()` scanner previously had a
  char-boundary panic (fixed in-tree, negative-control test exists).
- Pre-existing / documented deviations re-confirmed (not findings against
  this merge): `(DEFAULT)` keyword in INSERT → 42703; NaN treated as NULL
  sentinel; NULL into designated TIMESTAMP → 42804; PK-column UPDATE → 42804
  "key columns immutable" (identical on main); column-level `UNIQUE` refused
  (unique indexes are the mechanism); `SEAL TABLE` needs CLUSTER BY and
  `COMPRESS TABLE` needs closed/vacuumed partition (identical engine rules).

## Replication / crash (item 3)

3-node Raft (`raftprobe/out.txt`, all ports in range): leader created the
keyed table; 500 rows replicated to all three nodes exactly; duplicate PK and
CHECK violation rejected on leader with 23505/23514; no violating row on
followers; kill -9 of a follower, one more write, restart → caught up to 501
rows and enforced CHECK. `transactions_repl` targeted suite (6 tests) passed
×3, including `raft_concurrent_multitable_tx_abort_does_not_deadlock` and
snapshot-install constraint tests. Kill -9 mid-ALTER (`rc/crash.out`): all
three cases rolled forward the `.constraints` sidecar and enforcement on
restart (NOT NULL 23502, generated recompute, CHECK 23514); `admin verify-data`
rc 0, corrupt=0. Backup/restore preservation is covered by
`constraints_survive_backup_restore` in the full suite (passing).

## Speed A/B (item 4)

Protocol: release builds of pristine `main-7491fff`
(`/dev/shm/rc4-old-target`) and branch (`/dev/shm/rc4-new-target`), **7
alternations old↔new + 2 old/old controls per series**, each repeated until
≥5 s of measured batches, all runs under `~/bench/run/quiet`, ports 22950+.
Driver completed `MASTER_AB5_DONE 2026-12-18T01:23:15Z` (129 JSON, 8 complete
series). Per-run system load logged in `ab/loadwarnings.log`: n=131,
min 0.90 / max 4.17, **0 warnings** (threshold <8 per leader note; original
brief's <2 was relaxed by explicit leader instruction). Full table saved to
laptop `~/bench/wt-review-constraints4/ab/final_table.txt` (generator:
`scripts/review_constraints5/ab_report.py`).

| Workload / table | old med (s) | new med (s) | median Δ | mean Δ | old/old ctrl med (s) | per-round Δ range | 7 alt? |
|---|---|---|---|---|---|---|---|
| ins / plain | 10.308 | 10.273 | **−0.34%** | −0.69% | 10.208 / 10.229 | −3.0..+4.0% | yes |
| execmany / plain | 1.127 | 1.161 | **+3.02%*** | +1.53% | 1.164 / 1.182 | −4.8..+5.6% | yes |
| copy / plain | 0.853 | 0.838 | **−1.76%** | −1.02% | 0.846 / 0.855 | −3.8..+0.7% | yes |
| select / plain | 4.083 | 4.142 | **+1.45%** | +1.95% | 4.082 / 4.092 | +0.8..+3.8% | yes |
| multi / plain | 11.681 | 11.505 | **−1.51%** | −0.31% | 11.730 / 12.173 | −5.8..+9.1% | yes |
| tx / plain | 27.531 | 27.511 | **−0.07%** | +1.05% | 27.189 / 27.634 | −1.5..+4.4% | yes |
| ins / pk | 10.451 | 10.579 | **+1.22%** | +1.02% | 10.376 / 10.669 | −2.8..+2.8% | yes |
| upsert / pk | 14.599 | 14.843 | **+1.67%** | +1.85% | 14.570 / 14.629 | −0.8..+7.7% | yes |

\* `execmany` median +3.02% is **not** a reproducible regression: the
per-round deltas oscillate (−4.8%, −1.3%, +1.5%, +3.0%, +3.0%, +4.2%,
+5.6%), the mean delta is only +1.53% (inside +2%), and the old/old controls
(1.164 / 1.182 s) sit above the old median (1.127 s), showing ~5% baseline
noise of the same magnitude. Under the gate's "> +3% **reproducible** on a
no-constraint table ⇒ NO-GO" rule, this does not trigger NO-GO.

**Conclusion:** the no-constraint hot path (ins/execmany/copy/select/multi/tx
on a plain table) is unchanged within noise of pristine main. The measured
cost of constraint enforcement is small: PK inserts +1.22%, PK upserts
+1.67%, both inside measurement noise and reported for transparency.

## Real clients (item 5)

psql 18: `\d` and `\d+` show PK, UNIQUE index, CHECK, named NOT NULL
constraints (`cat4_id_not_null NOT NULL "id"`), `now()` default and generated
expression; `information_schema.table_constraints` and `pg_constraint` show
p/n/c rows with `conkey` vectors. pgjdbc 42.7.4: `getColumns` correct,
`getPrimaryKeys` correct, `getIndexInfo` gap = F1. psycopg 3 through
`esuyo-gateway`: CREATE/INSERT, 23505, 23514, explicit tx + rollback all
correct (`gw/probe.out`) — closes the author's C16 gap. SQLAlchemy could not be
installed (no `pip` module on either host, no system packages allowed).

## Gates (item 6)

- `cargo fmt --all -- --check`: `FMT_RC=0`.
- `cargo clippy --all-features --all-targets -- -D warnings`: `CLIPPY_RC=0`.
- Targeted ×3 (`constraints`, `transactions_pg`, `transactions_repl`, `roles`,
  `pg_protocol`): **32+34+6+60+39 = 171 passed, 0 failed** each iteration.
- Full suite run 1 (suite slot 1, bench.lock): **195 test binaries, 2471
  passed, 0 failed, 25 ignored, exit 0** (`logs/full1.log`, `FULL1_RC=0`).
- Full suite run 2 (suite slot 1, bench.lock): **195 test binaries, 2471
  passed, 0 failed, 25 ignored, exit 0** (`logs/full2.log`, `FULL2_RC=0`,
  00:44:00Z). No rerun needed.
- The known `select_stream` timing pair (`cancel_request_aborts_stalled_stream`,
  `stalled_stream_statement_timeout_frees_blocking_thread`) passed in both run
  1 and run 2; no 10× rerun or pristine-main control was necessary.

## What I did NOT do

- SQLAlchemy reflection (no pip on either host; user-space install impossible
  without network/package tooling).
- Fresh end-to-end `pg_dump` (out of scope per author; still blocked on main's
  CASE type-unification in the types query — the diff did not make it worse;
  I did not touch it).
- Full 3-node Raft snapshot-install *live* injection; relied on the in-repo
  `snapshot_install_restores_table_constraints` test (passing ×3) instead.
- `ALTER ... NOT VALID` / `VALIDATE CONSTRAINT` and FK enforcement (deliberate
  `0A000` deviations, unchanged).
- All 8 planned A/B workloads completed (7 alternations each + 2 controls);
  no speed workload was left unmeasured. I did not re-run the A/B on a
  different host or at a different time of day beyond the 8-series set.

## Cleanup

- **Processes:** every process I started has exited (A/B master ended with
  `MASTER_AB5_DONE`; all probe servers terminated by their own PID in each
  script's `finally`). Verified on both hosts that no `master_ab5`,
  `bench_ab5`, `esuyo-server` or port-2295x–2299x `postgres` process of mine
  remains. Other workers' processes (wf4, soak2, fix-fuzz-sql3) were
  deliberately left untouched.
- **Laptop (`agent@192.168.5.56`):** deleted release A/B targets
  `/dev/shm/rc4-old-target` and `/dev/shm/rc4-new-target` (~1.4 GB) and all
  129 `ab/*/data` run data directories (worktree **20 G → 104 M**).
  `/dev/shm` usage 3.8 G → 2.5 G of 32 G.
- **Server (`miguel@192.168.5.40`):** deleted my `target/` (1.9 GB, incl. the
  180 MB rlib) and all probe data dirs (`esdata`, `jdata`, `mdata`, `pdata`,
  `pgdata`, `pgdata2`, `rcdata`, `pgsock*`, `*/data`, `sdata`,
  `rc/crash_probe`, `raftprobe/n{1,2,3}`, `gw/leader`) plus the
  `main-release-esuyo` control binary (worktree → **53 M**). Free disk went
  50 G → 53 G.
- **Kept intentionally as evidence:** laptop `ab/*.json` (129),
  `ab/final_table.txt`, `ab/master.log`, `ab/loadwarnings.log`, build logs,
  source copies; server `logs/*.log` (fmt, clippy, targeted ×3, full ×2),
  `diff/*.out`, `txprobe/out4.txt`, `conprobe/out4.txt`,
  `rc/{crash.out,verify.txt,race_check.out,race_nn.out}`,
  `compprobe2/out2.txt`, `raftprobe/out.txt`, `client/*.out`, `gw/probe.out`
  (22 files). No product source (`src/`), commit, or git state was touched;
  the only locally authored paths are `docs/review-constraints4.md` and
  `scripts/review_constraints5/`.
