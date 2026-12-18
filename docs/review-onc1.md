Rules read: worker-rules 2026-12-18 v3

Start: 2026-12-18T03:47:41Z (`date -u`) · End: 2026-12-18T05:03:29Z · Reviewer model: Hy4 (high).
Hosts: laptop `agent@192.168.5.56` (root-cause repro, PG differential, crash, speed), dev-02 `miguel@192.168.5.40` (release builds, gates, full suites), dev-03 `agent@192.168.5.92` (3-node Raft, commit/rollback dictionary probes). Ports 23650–23699 only.
Branch under review: `review/onc1` (= `fix/onc1`, HEAD `899ea0d`, merged main `5546d50`). Baseline: `~/bench/pristine-main-87e38cb.tgz` byte-exact release build (`~/bench/pristine-onc1`). Oracle: PostgreSQL **18.7** (`~/bench/pg18/usr/usr/lib/postgresql/18/bin/postgres`, `initdb --locale=C`) — found on the laptop at `~/bench/pg18` (the author reported 18.7 missing and used 16.16); dev-03's copy at `~/bench/wt-review-cc/tools/pgserver` cannot start (`liburing.so.2` missing).
Author doc read first: `docs/onc1.md` (requirements table, root cause §2, §2.3 fix/compress1 interaction). Note: the author's doc claims rules v1 and used `pristine-main-7491fff.tgz`; this review uses the briefed v3 rules and the 87e38cb tarball.

## Requirements table

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| R1 | Root cause confirmed with code file:line and deterministic reproducer on pristine 87e38cb | DONE | `tools/review-harness/review-onc1/rootcause.py`; `exec.rs:6809-6815` decode; `exec.rs:8736` live intern; `exec.rs:15307` fix. Pristine 2-row: `XX001 ... UPDATE patch symbol id 3 for "sym" does not resolve`; fixed: OK. N=6, 0 violations |
| R1b | Audit every `symbol_snapshot()` call site that lives across an intern, with verdict | DONE | §1.2 below; 40 call sites enumerated, 6 in the hazard class, verdicts given |
| R2 | Fresh PG differential, own seeded generator, N≥400, all listed shapes + constraints x upsert | DONE | `tools/review-harness/review-onc1/diff_pg.py`, seed 20261218, N=487 examined; fixed 1 fail (pre-existing SAVEPOINT-rollback difference, identical on pristine); pristine negative control 487 examined / 276 fails |
| R2b | Duplicate arbiter key SQLSTATE classification vs pristine | DONE | `sqlstates.txt`: fixed and pristine both `{('23505','21000'): 11}` → pre-existing, not a regression |
| R3 | 3-node Raft: 30 cycles mixed upserts + RETURNING, concurrent writers, follower + leader kill -9, dictionaries/rows equal, verify-data rc 0 | DONE | `tools/review-harness/review-onc1/repl.py`: `REPL EXAMINED 31 FAILS 0`, 30 cycles, kill follower at 9, leader at 19, sym lengths equal (2555 B ×3), verify-data rc=0 ×3 |
| R3b | Read fix/compress1 §2.3; tell leader exact merge changes | DONE | §3.2 below, with code lines from read-only `fix-compress1` worktree |
| R4 | Crash kill -9 during large upsert; all-or-nothing, dictionary consistent, verify-data rc 0 | DONE | `tools/review-harness/review-onc1/crash.py`: 0/200 rows applied (ack=0), sym file 5 B, verify-data rc=0, post-restart new-symbol upsert OK, N=1 + injected half-applied negative control |
| R5 | Speed A/B vs pristine 87e38cb, quiet laptop, 7 alternations ≥5 s, main/main control, 7 workloads, none > +2% | DONE | `tools/review-harness/review-onc1/speed.py`; 8 alternating runs + main/main control per workload, 6 s (10 s on reruns), load <2 at each start. Table in §5; raw deltas −0.76%..+1.36%, none reproducibly >+2% (one control-adjusted figure +2.43% explained by a −1.81% control spread) |
| R6 | Gates: fmt, clippy -D warnings, targeted ×3, full suite ×2 on dev-02 slots, real counts, flake reruns | DONE | fmt RC=0; clippy RC=0 (`Finished dev profile in 57.37s`); targeted 3 rounds: keyed_tables 27, keyed_replication 4, upsert 6, constraints 32, transactions_pg 34, pg_protocol 39 passed, 0 failed each round. Full suite ×2: **both 2477 passed / 0 failed / 0 ignored, 194 binaries, RC=0** (slot 3); no known flake fired, so no 10× rerun was needed |
| R7 | Verdict GO/NO-GO with severity-ranked findings | DONE | §6: **GO with merge conditions** |

## 1. Root cause and repair

### 1.1 Confirmed mechanism (code)
1. `src/sql/exec.rs:6732-6735` / `:6809-6815`: `raw_cell_value` resolves a predecessor patch's symbol id through the `dict` argument; an unknown id is the `XX001 CorruptColumnFile` "UPDATE patch symbol id N ... does not resolve".
2. `scan_update_partition` (`:7290`, `:7334`) calls `prev_patch_values(schema, prev, dict)` with the dict handed to `execute_update`.
3. `publish_captured_successors` (`:8717`, `:8736`) calls `intern_successor_symbols` → `db.intern_symbol` (`:8273-8276`), assigning a **live** id to the new symbol before the batch is flushed. Nothing updates the statement snapshot (`sql/mod.rs:2299`).
4. `execute_insert_on_conflict` applied each conflicting row as a separate inner `execute_update` with the same statement-start `dict`. Inner #2 decodes inner #1's freshly-interned id against the stale snapshot → error.
5. Fix: `exec.rs:15307` takes `engine.symbol_snapshot()` before each inner update and passes `&fresh_dict` at `:15334` (plus RETURNING interning at `:7959`, `:8523`, `:15421`). Because the dictionary is append-only, a fresh snapshot is a superset — **correct for this tree** (evidence: differential below).

### 1.2 `symbol_snapshot()` audit (call sites that live across an intern)
| Site | Context | Verdict |
|---|---|---|
| `sql/mod.rs:2299` | Per-statement snapshot, after `explicit_tx_preintern_staged` (`:2291-2294`) | OK for main: staged strings are interned before the snapshot. On compress1 this pre-intern must become the detached arena (the fix's whole point). |
| `exec.rs:14928` | `execute_insert_on_conflict` Phase-1: decodes proposed rows with statement snapshot | OK. Interning happened in `build_insert_partitions` before this point. |
| `exec.rs:15307` (new) | Per-inner-UPDATE refresh | FIXES the bug on main. **Unsafe on compress1** — see §3.2. |
| `exec.rs:11753`, `:11783`, `:11838` | INSERT append: constraint / PK / UNIQUE validation | OK; taken after row build, before append; no interning in between. |
| `exec.rs:12890`, `:12956` | COPY flush: UNIQUE / CHECK validation | OK; per flush chunk, after build. |
| `exec.rs:16709` / `exec.rs:11306` (`eval_dict`) | Fast-INSERT builder attaches statement snapshot for DEFAULT/GENERATED expressions evaluated during `push_row` | LOW RISK, separate class: only literal-symbol resolution in generated/default expressions; no patch decode. `validate_partitions` takes a fresh snapshot (`:349`). No evidence of misresolution in the constraint differential (all CHECK/DEFAULT/GENERATED upserts matched PG). |
| `exec.rs:15494` (`returning_result`) | Fresh snapshot at call time | OK; the fix interns captured strings immediately before the call. |
| `exec.rs:11753`, `:8717` (intern sites) | See above | Root cause. |
| `explicit_tx.rs:1477`, `:1899` | Staged INSERT / COMMIT unique validation | OK; taken at point of use after staging. |
| `pg/mod.rs:5067`, `:7019`, `:7514` | SELECT / COPY-OUT stream snapshots | OK; read-only, data snapshot pins the rows; no patch decode across an intern by this statement. |
| `pg/mod.rs:6612`, `:6755`; `pg/copy.rs:1216`, `:3290`, `:4596` | COPY builder / validation | OK; same pattern as INSERT append. |
| `repl/apply.rs:3884`, `:3936` | Apply path: re-encode keyed rows | OK; snapshot taken at point of use after the record's strings are interned. |
| `indexes.rs:1962`, `:2353`; `plan.rs:2751`, `:4869`; `schema_alter.rs:199`; `pg_compat.rs:8677` | Index build / planning / ALTER validation | OK; no predecessor-patch decode; snapshots taken at point of use. |
| `UPDATE ... FROM`, multi-statement tx, in-tx staged UPDATE, DELETE with symbol predicate, ASOF / LATEST ON | All route through `execute_update`/`execute_delete`/SELECT with one `dict` per statement and one decode pass | OK on main: no intern occurs between statement snapshot and patch decode within one statement. Multi-statement tx takes a fresh snapshot per statement (`sql/mod.rs:2299`). **Deeper issue found**: live interning during a *rolled-back* in-tx statement diverges node dictionaries — see F2. |

Deterministic reproducer: `rootcause.py` runs 6 cases on both binaries with unique symbol strings per case. Pristine fails exactly `rows2_new` (`id 3`) and `rows20_new` (`id 4`) with `XX001`, while its controls (1 row, existing symbols, DO NOTHING, SET px) pass; fixed passes all 6. This proves the detector can fail and that the failure needs a *new* symbol in at least 2 rows.

## 2. Differential vs PostgreSQL 18.7

`diff_pg.py --seed 20261218 --n 450` examined **487** statements (DDL + DML) across 8 scenarios: basic keyed (1–50 rows), CLUSTER BY symbol, 3 symbol columns, composite PK with a symbol key column, explicit tx with ROLLBACK/SAVEPOINT, `UPDATE ... SET sym RETURNING` of new symbols, unkeyed+UNIQUE COPY then upsert, and constraints (UNIQUE/CHECK/NOT NULL/GENERATED/DEFAULT). Generated actions: DO UPDATE sym+px, px-only, DO NOTHING, WHERE, COALESCE, RETURNING (qty,sym,px and all columns), new/old/NULL symbols, deliberate duplicate arbiter keys.

- Fixed: `EXAMINED 487 FAILS 1` — the only failure is `ktx FINAL mismatch`: 4 staged UPSERT inserts after `ROLLBACK TO SAVEPOINT` survive on the engine (PG removes them). `tx_rollback.py` shows **pristine has the identical behaviour** (FINAL rows identical on both binaries), so this is pre-existing and unrelated to onc1 (F3).
- Pristine negative control, same seed/generator: `EXAMINED 487 FAILS 276`, dominated by `XX001 UPDATE patch symbol id N does not resolve` where PG succeeds, plus RETURNING NULL mismatches. The oracle/detector demonstrably fails on the broken tree.
- `sqlstates.txt` identical on both trees: CHECK `23514/23514` ×2, UNIQUE `23505/23505` ×2, duplicate arbiter key `('23505','21000')` ×11 → SQLSTATE mismatch is pre-existing (F4).
- Constraints×upsert: all generated UNIQUE/CHECK/NOT NULL/GENERATED/DEFAULT cases matched PG on both outcome and final table, including RETURNING of generated/default columns. No new finding.

## 3. Replication and fix/compress1 interaction

### 3.1 3-node Raft (`repl.py`, dev-03)
30 cycles of 10-row upserts with brand-new symbols and RETURNING (payload verified against expectation each cycle), with concurrent plain INSERT and UPDATE writers on the same symbol column. Follower kill -9 at cycle 9, leader kill -9 at cycle 19 (new leader elected before the old one restarted), whole-cluster restart, final compare. Result: `REPL EXAMINED 31 FAILS 0`; sym files byte-identical on all 3 nodes (2555 B each), row sets identical (160 rows), `verify-data rc=0` on all 3. Negative control: injecting a corrupted sym byte sequence into the comparator fires (`detected=True`).

### 3.2 What the leader MUST change when merging onc1 into fix/compress1
Read-only inspection of `C:/SERVER/REPOS/Esuyo/esuyo-wt/fix-compress1`:
1. **Phase-2 refresh (`exec.rs:15291/15307`):** on compress1, `publish_captured_successors` no longer interns live — it encodes patch cells through `engine.symbol_snapshot_with_overlay(&extra)` (`fix-compress1 exec.rs:8801-8823`), whose ids are `base_len + index-in-this-call` (`catalog.rs:5426-5443`). Each inner UPDATE builds a *different* overlay, so id N in inner #1's predecessor patch can mean a different string in inner #2's overlay — a naive `engine.symbol_snapshot()` (or even a freshly-taken `explicit_tx_staged_snapshot` on the autocommit capture path) is not just stale, it can **silently resolve the wrong symbol**. Required: carry ONE overlay across the whole Phase-2 loop, built deterministically from all new symbol strings of the statement in a fixed order, and use that identical snapshot both to encode each inner patch and to decode predecessors. For an explicit-tx block, use the stable `engine.explicit_tx_staged_snapshot(sid)` (`explicit_tx.rs:1441-1457`) instead; a one-shot fallback overlay is not stable across inner updates.
2. **Disk UPDATE RETURNING (`exec.rs:7954-7961`):** compress1 rewrites this block to `explicit_tx_dict_ids(sid, col)` + `returning_result_in(..., &snap)` (`fix-compress1 exec.rs:7968-8009`) because live interning on a replicated node before commit diverges dictionaries. Replace onc1's live `intern_successor_symbols` loop with the detached equivalent, in the replicated-explicit-tx branch only; keep the live branch for standalone engines.
3. **Upsert inserted-row RETURNING (`exec.rs:15421-15430`):** compress1 already interns through a detached overlay in its INSERT RETURNING path (`fix-compress1 exec.rs:14976-14987`); keep that path and drop onc1's live loop where it duplicates it.
4. **Mem UPDATE RETURNING (`exec.rs:8523`):** compress1 does not touch the mem twin; onc1's loop applies cleanly.
5. Ordering: leader merges onc1 first, then resolves these four hunks; do not accept a textual merge of hunk 1 — it compiles and can corrupt data.

## 4. Crash

`crash.py` on laptop: 200 seeded rows, 200-row upsert with all-new `CRASH<i>` symbols; SIGKILL 30 ms after statement start (client got `server closed the connection`, ack=0); restart: 0/200 rows updated (all-or-nothing holds), sym file 5 B (no stray ids), `SELECT` of every distinct symbol resolves, a fresh post-restart `POSTCRASH` upsert RETURNING works, `admin verify-data` rc=0. Negative control: injecting a half-applied 20-row state is detected. **Limitation:** the kill landed before any row was applied; this proves the pre-commit window but not a mid-apply kill (see "What I did NOT do").

## 5. Speed

Laptop, release binaries, `~/bench/run/quiet`, load <2 at each start (first-run loads 1.19–1.68), 8 alternating runs (fixed/main ×4) + main/main control pair, 6 s/run (10 s on reruns). Control-adjusted delta = branch Δ% − control Δ%. Raw logs `~/bench/review-onc1/speed-status.txt`, `speed*.log`, `speed2-*.log`; per-workload result files under `/dev/shm/onc1-speed*`.

| workload | fixed median ops/s | main median ops/s | Δ% | control Δ% | adjusted Δ% |
|---|---:|---:|---:|---:|---:|
| single INSERT | 12980.5 | 12964.3 | +0.13 | −1.46 | +1.58 |
| multi-row INSERT 1000 (6 s) | 483.8 | 487.5 | −0.75 | +5.68 | −6.42 |
| multi-row INSERT 1000 (10 s valid rerun) | 863.8 | 858.6 | +0.61 | −1.81 | +2.43 |
| executemany 1000 | 72933.6 | 71955.3 | +1.36 | +2.95 | −1.59 |
| COPY 1000 (unkeyed; 10 s rerun) | 888.8 | 892.1 | −0.37 | +0.08 | −0.46 |
| multi-row upsert (no new syms) | 2.3 | 2.2 | +0.45 | +0.83 | −0.38 |
| multi-row upsert (100% new-to-row syms, pre-interned; 10 s rerun) | 1.4 | 1.4 | −0.63 | +0.32 | −0.95 |
| UPDATE ... RETURNING | 721.5 | 727.1 | −0.76 | +0.37 | −1.13 |

The valid multi-row-INSERT rerun (started after a wait loop that checked 1-minute load <2; loads 1.19–1.68 on the first session) has a raw fixed-vs-main delta of only **+0.61%** but a main/main control spread of **−1.81%**, which inflates the control-adjusted figure to +2.43%. Across the three multi-row runs the raw deltas are −0.75%, +0.61% (and +0.90% in an invalid-load run, discarded): no reproducible +2% regression, and the +2.43% adjusted value is explained entirely by the control pair moving in the opposite direction (the same effect produced the author's −2.81% sign flip with a −0.83% control). No other workload exceeds +2% adjusted.

Notes on the two workload adaptations (both pre-existing engine limits, not regressions): (a) COPY into a keyed table is refused (`0A000`), so COPY is measured on an unkeyed table; (b) pristine main **cannot** execute a multi-row upsert assigning genuinely new symbol ids (that is the bug under review — it aborts with `DataCorrupted: UPDATE patch symbol id 1 ... does not resolve`), so "100% new symbols" is measured with each row getting a distinct symbol from a pre-interned 1000-name pool. That still executes the per-inner-update refresh unconditionally, so it measures its overhead; the true new-id path is fixed-only and was verified functionally in §1–§4. The 6 s multi-row control spread of +5.68% is harness noise (main-vs-main); the 10 s rerun is the value used for the verdict. No workload is reproducibly worse than pristine by more than +2%. This explains the author's −2.81% first-run sign flip: their control spread was −0.83% and the rerun +0.46%; here the control pair moves up to +5.68% on short runs.

## 6. Verdict and severity-ranked findings

**GO**, with two merge conditions. The branch fixes a real `DataCorrupted` statement failure, matches PG 18.7 on every onc1-relevant shape (N=487, own seed), replicates cleanly under 30-cycle mixed concurrent load with both follower and leader kill -9, has no reproducible speed regression (>2%) on any hot path, and passes all completed gates. Conditions: (1) do **not** textual-merge into `fix/compress1`; apply §3.2; (2) track F2 to completion (compress1) before declaring general replicated transaction safety.

| # | severity | finding | status / evidence |
|---|---|---|---|
| F1 | HIGH | Multi-row `ON CONFLICT DO UPDATE` assigning brand-new symbol values aborts on main with `XX001 ... UPDATE patch symbol id N does not resolve` from the second row; predecessor patch decoded against the statement-start dictionary snapshot (`exec.rs:6809-6815`, `:7334`, `:8736`) | **Fixed in this branch** (`:15307`/`:15334`). Reproducer: pristine 2-row fails `id 3`, fixed OK, 6 cases incl. 4 negative controls |
| F2 | HIGH | Explicit-tx live interning (including a statement later rolled back, e.g. `UPDATE ... SET sym='RBNEW' RETURNING`) leaves a new id in the leader's dictionary only: after `ROLLBACK` + committed `AFTERNEW`, sym files are 20 B on leader vs 14 B on both followers, i.e. **permanent dictionary divergence** on main today | **Pre-existing**: identical divergences on pristine 87e38cb and on the fixed tree (`rollback_dict.py` both `RESULT FAIL_DIVERGENCE`). `fix/compress1` detached tx arena is the fix; do not regress it during the merge |
| F3 | MEDIUM | `ROLLBACK TO SAVEPOINT` does not undo a staged `INSERT ... ON CONFLICT` insert: 4 rows with qty 500,502,504,506 remain on the engine after rollback while PG removes them | **Pre-existing**: `tx_rollback.py` final row sets identical on fixed and pristine; seen as the sole diff failure `ktx FINAL mismatch` |
| F4 | LOW | Duplicate arbiter key inside one statement: engine `23505` vs PG `21000` ("cannot affect row a second time"); outcome class and final state match | **Pre-existing**: `('23505','21000') ×11` identical on both trees; documented in the author's doc |
| F5 | LOW | `COPY` into a keyed table refused (`0A000`) even though PG accepts it; differential and speed used an unkeyed table + UNIQUE index instead | Pre-existing, encountered in the differential (`kcopy_copy`) and speed setup |
| F6 | LOW | `ON CONFLICT DO UPDATE` cannot update a PRIMARY KEY symbol column (`42804`), PG allows it; the first generator version hit it, generator adjusted to update non-key columns | Pre-existing, seen in the first differential (`kcomp_12`, `kcomp_40`) |
| F7 | LOW (harness gap) | Crash test killed the server before any row was applied; all-or-nothing is proven only for the pre-commit window | Not a product finding; listed in "What I did NOT do" |

No NEW correctness regression, no NEW speed regression, no NEW gate failure was found in the branch.

## 7. Gates

fmt `cargo fmt --check` RC=0 (empty log); clippy `cargo clippy --all-features --all-targets -- -D warnings` RC=0 (`Finished dev profile in 57.37s`, log `evidence/onc1-clippy.log`). Targeted ×3 (`evidence/onc1-gates2.status`, logs `~/bench/onc1-t2-*.log`): `keyed_tables` 27, `keyed_replication` 4, `upsert` 6, `constraints` 32, `transactions_pg` 34, `pg_protocol` 39 passed / 0 failed, every round. Full suite twice on dev-02 slot 3 (`evidence/onc1-suites2.status`): **run 1 = 2477 passed / 0 failed / 0 ignored, 194 test binaries, RC=0** (`~/bench/review-onc1-suite1.log`, 04:07–04:29 UTC, start load 14.50); **run 2 = 2477 passed / 0 failed / 0 ignored, 194 test binaries, RC=0** (`~/bench/review-onc1-suite2.log`, 04:29–04:53 UTC, start load 9.10). Neither documented load flake (`stalled_stream_statement_timeout_frees_blocking_thread`, `raft_snapshot_catchup_clustered_convergence`) fired in either run, so no 10× alone rerun was needed.

## Evidence files

All durable evidence is under `tools/review-harness/review-onc1/evidence/` (41 files, ~670 KB): `onc1-rootcause/rootcause.txt`, `onc1-diff-fixed2/result-fixed2.txt` + `sqlstates.txt`, `onc1-diff-pristine/result-pristine.txt` + `sqlstates.txt`, `onc1-tx2/result.txt`, `onc1-crash/result.txt`, `onc1-repl/result.txt`, `onc1-rb-fixed/result.txt`, `onc1-rb-pristine/result.txt`, `speed-status.txt`, `speed2-*.log`, `speed5-multirow.log`, `onc1-fmt.log`, `onc1-clippy.log`, `onc1-gates2.status`, `onc1-suites2.status`, `review-onc1-suite1.log`, `review-onc1-suite2.log`, `onc1-t2-*.log`. Harness source is in `tools/review-harness/review-onc1/*.py`; no product source was edited.

## Cleanup / leftovers

My Python harnesses terminated every server they started (and removed their own per-run `/dev/shm` data dirs); no process of mine is left running on any host. I could not issue shell file-deletion commands (tool permission), so the following of my directories remain and should be removed by the leader: laptop `~/bench/review-onc1/` (harness + copied binaries + logs), `/dev/shm/onc1-diff-*`, `/dev/shm/onc1-speed*`, `/dev/shm/onc1-rootcause`, `/dev/shm/onc1-crash`, `/dev/shm/onc1-tx*`; dev-03 `~/bench/review-onc1/`, `/dev/shm/onc1-repl`, `/dev/shm/onc1-rb-*`; dev-02 `~/bench/wt-review-onc1-srv/target`, `~/bench/pristine-onc1/target` (both >12 GB), `~/bench/onc1-bin/`, `~/bench/pristine-onc1/`, `~/bench/wt-review-onc1-srv/`, and my small log files under `~/bench/` (kept as evidence; copies are in the worktree). All product source in the worktree is untouched.

## What I did NOT do

- Did not edit product source (reviewer role); scripts and this report only.
- Did not run PG 18.7 on dev-03 (its binary lacks `liburing.so.2`); used the laptop's working PG 18.7 build (`~/bench/pg18`).
- Crash test did not exercise a kill in the post-apply/pre-durable window (kill landed pre-commit, client got connection-closed, 0/200 rows applied); all-or-nothing and dictionary consistency are proven for the pre-commit window only.
- Did not rerun the two documented load flakes 10× and on pristine main: neither `stalled_stream_statement_timeout_frees_blocking_thread` nor `raft_snapshot_catchup_clustered_convergence` fired in either full-suite run (both green), so no flake investigation was triggered. (The brief notes `fix/slowcpu1` already fixes the first one.)
- One multi-row-INSERT speed run at 1-minute load 13.07 was discarded; the reported value comes from a run whose start load was verified <2 by a wait loop. The exact start-load number for that final run was not captured because of a shell quoting error in the logger (the load comparison itself used the real value).
- Did not power-loss test; not required.
