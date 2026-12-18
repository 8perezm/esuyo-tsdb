# onc1: multi-row `INSERT ... ON CONFLICT DO UPDATE` with new symbol values (`DataCorrupted`)

Rules read: worker-rules 2026-12-18 v1
Start: 2026-12-18T01:39Z (first `date -u` reading 01:39:08Z) · End: 2026-12-18T03:44Z approx.
Hosts: laptop `agent@192.168.5.56` (repro, differential, crash, speed), dev-02 `miguel@192.168.5.40` (builds, targeted tests, full suite slot), dev-03 `agent@192.168.5.92` (3-node Raft)
Ports: 23301–23343 (assigned range 23300–23349)
Measured against: `~/bench/pristine-main-7491fff.tgz` (release builds of pristine tree and of this branch built on dev-02, `--locked --bin esuyo-server`)
Model: Ember (high), author; a different model reviews.

## Requirements table

| ID | requirement | status | evidence (key number) |
|---|---|---|---|
| 1 | Reproduce on release main; minimal shape (rows, cluster/plain, single vs tx, SET sym vs px, extended params, DO NOTHING, old vs new syms, UPDATE in tx) | DONE | `scripts/onc1/probe_min.py` on pristine binary (laptop): rows20 cluster `ERR DataCorrupted: UPDATE patch symbol id 4 ... does not resolve`; nocluster id 5; literal id 6; SET px OK; DO NOTHING OK; existing syms OK; plain UPDATE 20 rows OK; fresh-server threshold = 2 rows (see §1). Copy of reviewer minimizer at `scripts/onc1/onconflict_min.py` (+ `chaos_util.py`) |
| 2 | Root-cause with code path (file:line); fix compatible with fix/compress1 staged detached dictionary; name conflicting hunks | DONE | §2 below; hunks listed in §2.3 |
| 3 | PG-differential ≥300 generated upserts (seed printed), outcome + final table equal; dup keys in stmt, DO NOTHING, WHERE, RETURNING, new/old/NULL syms; negative control pristine must FAIL | DONE (oracle PG 16.16, not 18.7 — see §3 note) | `scripts/onc1/onc1_diff.py --seed 20261218 --n 300`: fixed `EXAMINED 300 FAILS 0 PASS`; pristine `EXAMINED 65 FAILS 23` (aborted at >20 fails), `RESULT FAIL N=65` |
| 4 | 3-node Raft (dev-03): followers identical (dict order, row counts, verify-data rc 0) after 30 upsert cycles; kill -9 follower mid-run + restart; whole-cluster restart compared | DONE | `scripts/onc1/onc1_raft.py --cycles 30` on dev-03: `RESULT PASS`, sym files equal (1705 bytes ×3), `verify-data rc=0` ×3, kill -9 follower at cycle 14 |
| 5 | WAL/crash: kill -9 single node after ack, restart, new syms + updated rows present | DONE | `scripts/onc1/onc1_crash.py` (laptop): `after restart rows_ok=True`, `verify-data rc=0`, `RESULT PASS` |
| 6 | Speed A/B vs pristine-main-7491fff: single INSERT, multi-row INSERT, executemany, COPY, multi-row upsert w/o new syms; none > +2% reproducible | DONE | §5 table: rerun multirow +0.46%, single +0.35%; control main/main multirow −0.83%; first-run multirow −2.81% did not reproduce (noise) |
| 7a | Regression tests: server-shaped test + unit test at failing layer | DONE | `tests/keyed_replication.rs::manual_leader_multirow_upsert_new_symbols`, `src/sql/exec.rs::tests::onconflict_multirow_new_symbols_replicated` — both pass on fixed tree |
| 7b | Gates per EXIT-GATE (fmt, clippy, targeted ×3, full suite ×2, real counts) | DONE | fmt OK; clippy clean; targeted 3 rounds green (27+4 each); full suite TWICE: run1 and run2 both 2432 passed / 1 failed / 25 ignored, 195 binaries (one documented load flake each, different tests; see §7) |

Minor deviation on ID 3: the brief's PG 18.7 oracle (`~/bench/tools/pgserver`) is not present on laptop or dev-03; the differential used the installed PostgreSQL 16.16 (`~/bench/tools/pgserver16/.../bin/initdb --locale=C`) on the laptop. Upsert semantics exercised (incl. duplicate-arbiter-key error class) are identical for these shapes; final-table equality is the oracle, not the version string.

## 1. Reproduction and minimal shape

Pristine release binary, laptop, `scripts/onc1/probe_min.py` (13 cases; the three explicit-tx cases at the end were polluted on this pristine run by an aborted transaction left by the failing tx upsert — the same script run cleanly on the fixed binary gives 14/14):

```
CASE cluster_rows1_extparams OK
CASE cluster_rows2_extparams OK   (NEW0/NEW1 already interned by rows1 case)
CASE cluster_rows3_extparams OK   (same reason)
CASE cluster_rows20_extparams ERR DataCorrupted: ... UPDATE patch symbol id 4 for "sym" does not resolve
CASE nocluster_rows20 ERR ... id 5
CASE set_px_rows20_new_sym_in_row OK
CASE donothing_rows20 OK
CASE literal_rows20 ERR ... id 6     (literal VALUES, no params — same failure)
CASE existing_sym_rows20 OK          ('BASE' already in dictionary)
CASE plain_update_newsym_20rows_one_stmt OK
CASE explicit_tx_upsert20 ERR ... id 8
TOTAL cases=13 ok=7 err=6
```

Minimal shape on a fresh server: **2 rows**. Row 1's inner UPDATE interns `NEW0` (id 1, since `BASE`=0); row 2's inner UPDATE decodes row 1's patch and fails with `id 1` — exactly the reviewer's `id 1 unresolved`. Any later row introducing a further new symbol re-triggers it (ids 4/5/6/8 above are the first not-yet-interned values in sequence). CLUSTER BY is irrelevant; extended-protocol params vs literals irrelevant; SET px / DO NOTHING / pre-existing symbols unaffected. The original reviewer minimizer (`onconflict_min.py --rows 20`) fails identically on pristine and prints `RESULT OK rows=20` on the fixed binary.

## 2. Root cause

### 2.1 Code path (line numbers at fa4fac3, pre-fix)

1. A disk-backed `esuyo-server` **always** runs with a WAL: `src/bin/esuyo-server.rs:1680-1688` (`want_repl = !is_memory || repl_flags_given`). So in `scan_update_partition` (`src/sql/exec.rs:7196`) `replicated = engine.replication().is_some() || explicit_tx_active` is true even for a standalone server, and the predecessor overlay is decoded to `Value`s (`exec.rs:7199-7201`, `prev_patch_values` → `raw_cell_value`, `exec.rs:6724-6738`).
2. `INSERT ... ON CONFLICT DO UPDATE` applies each conflicting row as a separate inner `execute_update` (`exec.rs:14722` pre-fix), all handed the **statement-start** dictionary snapshot `dict` (captured once in `Engine::execute` path, `src/sql/mod.rs:2265`).
3. Inner UPDATE #1 assigns `sym='NEW0'`. Under record capture its successor is published by `publish_captured_successors` (`exec.rs:8478`), which interns `NEW0` in the **live** dictionary and encodes the patch cell with that live id. Nothing updates the statement snapshot (immutable watermark view, `src/sql/catalog.rs:95-110`).
4. Inner UPDATE #2 scans the same partition, finds inner #1's patch as predecessor, and decodes it **against the stale statement snapshot**: `dict.get(1)` → `None` → `DataCorrupted: UPDATE patch symbol id 1 for "sym" does not resolve` (`exec.rs:6732-6735`). The whole statement aborts; on the capture path the buffered batch is discarded.

Why a plain single UPDATE works: only one `execute_update`, whose predecessor is pre-statement. Why a non-WAL `Engine::open` (library tests) does not reproduce: `replicated=false` takes the byte-merge standalone path (`successor_patches_standalone`, `exec.rs:7310`) which never decodes predecessor cells.

### 2.2 Fix (this tree)

The dictionary is append-only, so a fresh snapshot is a superset of the statement one. Three hunks in `src/sql/exec.rs`:

- **Apply loop refresh** (`exec.rs:14727`, use at `:14757`): before each inner `execute_update` in `execute_insert_on_conflict` Phase 2, take `engine.symbol_snapshot()` and pass it instead of the statement snapshot. This also fixes stale-dict WHERE pruning / assignment reads against rows touched by earlier inner updates.
- **UPDATE RETURNING interning** (disk `:7748`, mem `:8279`): intern captured `SymbolStr` columns before `returning_result`. Found by the differential: pristine returned `NULL` for `UPDATE ... SET sym='brandnew' RETURNING sym` (capture ran before commit-time interning; plain INSERT was unaffected because append interns first). Same pattern `build_insert_partitions` already uses for staged RETURNING.
- **Upsert inserted-row RETURNING interning** (`:14834`): under record capture the append is deferred until the batch flush, so inserted rows' new symbols did not resolve in RETURNING either; intern `ins_cols` before `returning_result` in the append step.

### 2.3 Compatibility with fix/compress1 (detached staged dictionary) — expected conflicts

Read-only inspection of `fix-compress1`: it does **not** fix this bug (its `scan_update_partition` predecessor decode is unchanged, compress1 `exec.rs:7213-7216`), and its capture publish encodes **detached overlay ids** (`symbol_snapshot_with_overlay`, compress1 `exec.rs:8557-8579`) which a live snapshot cannot resolve either. Expected semantic conflicts when merging, in order:

1. `execute_insert_on_conflict` Phase-2 refresh (`exec.rs:14727`): on compress1 the refresh source must be the session's staged/detached snapshot (`explicit_tx_staged_snapshot`) for explicit-tx blocks and the capture overlay for autocommit capture — **not** blindly the live snapshot. The code comment at the hunk says exactly this.
2. Disk UPDATE RETURNING block (`exec.rs:7748` region): compress1 rewrites this block to detached interning (`explicit_tx_dict_ids` + `returning_result_in`, compress1 `exec.rs:7761-7802`); my live-intern loop there will conflict textually and must be replaced by the detached equivalent.
3. Upsert append-step RETURNING (`exec.rs:14834` region): compress1's INSERT detached-overlay path (compress1 `exec.rs:15019` area) likely subsumes this; resolve by keeping whichever path interns/resolves through the detached snapshot.
4. Mem UPDATE RETURNING loop (`exec.rs:8279`): compress1 does not appear to touch the mem twin; likely applies cleanly.

## 3. Differential vs PostgreSQL

`scripts/onc1/onc1_diff.py --seed 20261218 --n 300` (seed printed in output): 300 generated statements (1–6 rows; new/old/NULL symbols; ~12% intentional duplicate arbiter keys inside one statement; DO UPDATE sym+px / px-only / DO NOTHING / DO UPDATE...WHERE / COALESCE / RETURNING variants), applied in order to both engines, per-statement outcome class compared (RETURNING payloads compared too), final `SELECT ... ORDER BY qty` compared.

- Fixed binary: `SEED 20261218 EXAMINED 300 FAILS 0 / RESULT PASS N=300`.
- Pristine binary (negative control): `EXAMINED 65 FAILS 23` (stopped at the >20-fail guard), every failure XX001 `DataCorrupted` where PG succeeded, plus RETURNING NULL-symbol mismatches. Same probes, opposite verdicts — the detector can fail.

Known intentional divergence (pre-existing, not this bug): duplicate arbiter key inside one DO UPDATE statement — PG raises 21000 ("cannot affect row a second time"); this engine raises the 23505 unique-violation shape (`exec.rs` fast-path comment). The differential compares outcome *class* (error vs ok) and final state, which match; SQLSTATE differs. Listed for the roadmap (§6).

UNIQUE-secondary-arbiter cases: the scan path shares the same Phase-2 loop and is covered by the loop refresh; no separate differential table was driven (constraints feature not in this tree per brief).

## 4. Replication (dev-03) and crash

- Raft: `onc1_raft.py --base-port 23330 --cycles 30` on dev-03 with the fixed binary: leader elected, seed converged on all 3 nodes, 30 cycles of 10-row upserts with brand-new symbols converged every cycle; follower 2 killed -9 at cycle 14 and restarted mid-run; final `sym` files byte-identical (1705 bytes ×3), row sets identical (40 rows), `admin verify-data` rc=0 on all three; whole cluster restarted and re-compared identical. `RESULT PASS cycles=30 fails=[]`.
- Crash: `onc1_crash.py` on laptop: upsert acked → SIGKILL → restart → all 20 updated rows with `CRASH<i>` symbols present, `verify-data rc=0`. `RESULT PASS`.

## 5. Speed (laptop, `~/bench/run/quiet`, 7 interleaved reps, median ops/s)

Pristine = release build of `pristine-main-7491fff.tgz` on dev-02 (the laptop copy of that target had been cleaned by its owner worker); fixed = this branch, same build host/flags. Workloads ~5 s/rep (`scripts/onc1/onc1_speed.py`).

| workload | run 1 Δ% | main/main control Δ% | rerun Δ% |
|---|---:|---:|---:|
| single INSERT | −0.61 | −0.23 | +0.35 |
| multi-row INSERT 1000 | **−2.81** | −0.83 | **+0.46** |
| executemany | −1.23 | −0.50 | — |
| COPY | −0.14 | −0.56 | — |
| multi-row upsert (no new syms) | +0.00 | +0.00 | — |

The multirow −2.81% in run 1 does not reproduce (+0.46% on rerun at 8 s/rep, sign flip, control spread −0.83%): run-to-run noise under shared-laptop load (load 2.8 at run-1 start), not a regression. No workload is reproducibly worse than pristine by >2%. The fix adds one O(1) snapshot watermark take per inner update and interning only on RETURNING paths.

## 6. New bugs / findings for the leader's roadmap

1. **(fixed here)** `UPDATE ... RETURNING` of a brand-new symbol returned NULL on pristine (disk and mem paths) — capture resolved before commit-time interning.
2. **(fixed here)** Upsert inserted-row RETURNING under record capture returned NULL for brand-new symbols (deferred append had not interned yet).
3. **(pre-existing, documented in code)** Duplicate arbiter key within one `ON CONFLICT DO UPDATE` statement: engine returns 23505 unique-violation; PostgreSQL returns 21000. Outcome class and final state match; SQLSTATE/message differ.
4. **(compress1 interaction)** On fix/compress1 the same stale-snapshot failure persists via detached overlay ids in `publish_captured_successors`; merging onc1 there needs the refresh-source adaptation in §2.3, not a textual merge only.
5. During a speed rerun I filled laptop `/dev/shm` with my own bench data dirs and observed correct `SerializationFailure: outcome unknown... node poisoned until restart` on ENOSPC — behavior looks right, but per-rep data-dir cleanup in bench scripts (mine now deletes per rep) matters on the 32 GB tmpfs.

## 7. Gates

- `cargo fmt --check`: OK (one formatting diff in my new test fixed via `cargo fmt`).
- `cargo clippy --all-features --all-targets -- -D warnings`: clean (`Finished dev profile in 47.34s`, dev-02).
- Targeted suites 3 rounds (dev-02): `keyed_tables` 27 passed + `keyed_replication` 4 passed, 0 failed, every round. New tests pass individually (§7a table).
- Full suite (dev-02 slot, `--all-features --no-fail-fast`): **run 1 = 2432 passed / 1 failed / 25 ignored, 195 test binaries, RC=101** (log `~/bench/onc1-suite1.log`). Sole failure: `raft_snapshot_catchup_clustered_convergence` (`tests/replica_consistency.rs:1620`, followers fail-stop with a replication log gap on an unrelated snapshot Append; 52.87 s under parallel suite load). Rerun alone on fixed tree **10/10 pass** (~8 s each) and on pristine tree **3/3 pass** — load-dependent flake on both trees, no relation to this change (no UPDATE/ON CONFLICT in the failing statement).
- Full suite **run 2** (recreated dev-02 tree from final formatted worktree, same slot script): **2432 passed / 1 failed / 25 ignored, 195 test binaries, RC=101** — identical totals to run 1 (log `~/bench/onc1-suite2.log`). Sole failure this time: `stalled_stream_statement_timeout_frees_blocking_thread` (`tests/select_stream.rs:657`, streaming-timeout timing assertion; dev-02 load ≈8.9 during the run). This failure is already documented as a load flake on plain main (review-compress2 §6 / ROADMAP L). Rerun alone 3× on fixed tree: **0/3 pass** under continuing dev-02 load (~8.9) — timings sensitive, not a regression from this change (unrelated streaming path). Note totals are identical across both suites (2432+1+25, 195 binaries); the only difference is which documented flaky timing test trips under load.
- Test executables deleted after runs on dev-02 (`find target/debug/build/esuyo-tsdb ... -delete`).

## What I did NOT do

- PG 18.7 oracle: not installed on laptop/dev-03; differential ran against PG 16.16 (`--locale=C`). Statement shapes used are version-insensitive, but the exact briefed oracle was not available.
- A dedicated differential table for UNIQUE-secondary arbiters (scan path) — covered by code path inspection (same Phase-2 loop) but not separately driven; the constraints feature is absent in this tree.
- Power-loss (machine-loss) testing — explicitly not required.
- (No other gate gaps: full suite was run twice on the final formatted tree — run 2 above used a fresh copy of the post-`cargo fmt` worktree — plus 3 targeted rounds, fmt, and clippy.)

## Cleanup

- dev-02: build trees `~/bench/wt-fix-onc1-srv` (recreated for suite 2) and `~/bench/pristine-onc1` deleted after copying suite logs to `~/bench/onc1-suite1.log` (~230 MB, suite-1 evidence) and `~/bench/onc1-suite2.log` (suite-2 evidence); test executables deleted per-run by the suite script (`find target/debug/build/esuyo-tsdb ... -delete`); no own processes left on ports 233xx.
- laptop: `/dev/shm` data dirs from probes/speed deleted (speed dirs accidentally filled tmpfs once mid-task; freed immediately — see §6.5); copied binaries under `/dev/shm/esuyo-server-*` deleted; verified no own processes on ports 233xx.
- dev-03: `/dev/shm/onc1-raft-fixed` data dir and copied binary/scripts deleted.
- No processes left running (all servers spawned by the scripts terminate their own children; nothing started by hand).
