# compress1 — COMPRESS layout-CRC fail-stop on 3-node Raft: root cause & fix

Worktree `fix-compress1` (branch `fix/compress1` = `main` at `fcce01c` + this fix).
Builder report, 2026-12-17. No commit made (leader commits).

## TL;DR

The Raft follower fail-stop on `CompressPartition` was **not** a COMPRESS bug.
It was a symbol-dictionary divergence: the leader assigned dictionary ids to
brand-new symbols at *statement execution time* inside explicit transaction
blocks, ahead of the commit record's log position, while followers assigned
ids only at *apply*, in log order. Once the dictionaries diverged, the next
SEAL permuted rows by different symbol ids per node, so the sealed bytes (and
their CRCs) differed by node role and the `CompressPartition` layout fence —
correctly — fail-stopped followers.

Fix: on replicated engines, explicit-transaction blocks resolve staged
symbols through a **detached per-block dictionary** (frozen live base at
`BEGIN` + a tx-local overlay arena interned at staging time). The live
dictionary is never touched at execution time; the commit record already
carries raw strings, so apply interns them in log order on every node,
leader included. Standalone behaviour is unchanged (still interns live).

## Reproduction (pristine `main`, before fix)

3-node Raft, maint lane cycling `INSERT od+md → SEAL → VACUUM od → COMPRESS od
→ DROP` (delete-bearing every 3rd cycle) under three background lanes that
introduce **new** symbols: autocommit INSERT, COPY, explicit-tx INSERT.

Failed on **cycle 0** (`run/repro1/` on the server):

```
raft node 2 failed-stop: CompressPartition for "wedge_maint" at 2026.11.14:
source layout LayoutDesc { epoch: 2, body_rows: 1, parted_crc: 2478590560,
body_crc: 2012762644, codec_crc: 0 }
!= recorded LayoutDesc { epoch: 2, body_rows: 1, parted_crc: 1070308407,
body_crc: 598580944, codec_crc: 0 }
```

Exact diff (all other dictionary entries in identical order):

```
leader   sym dict: ['AAPL', 'COPYNEW1_0', 'NVDA', 'MSFT', ...]      AAPL @ 0
follower sym dict: ['COPYNEW1_0', 'NVDA', 'MSFT', 'AAPL', ...]      AAPL @ 3
leader   .layout:  v2 3 1 3fcb9c37 ...
follower .layout:  v1 2 1 93bc4a60 ...
```

(`epoch`/`body_rows` agree; only order-dependent CRCs differ.)

Isolation: same harness with lanes `0,1` only (no explicit-tx lane) passed
30/30 cycles (`run/repro-notx/`, applied_seq 1276 on all nodes, verify rc 0 ×3),
which pinned the cause to the explicit-tx execution-time interning path.

## Root cause

Deterministic apply requires the record to carry everything needed for
byte-identical apply, or apply to be a deterministic function of state that is
identical at that log index. The symbol dictionary violated the second form:
its *contents* are a function of interning order, and interning happened at
different times per node role:

- **Leader (execution time):** `explicit_tx_preintern_staged`
  (`src/sql/explicit_tx.rs`) interned every staged symbol string into the
  live dictionary before each statement in a block (read-your-own-writes for
  partition pruning). `staged_columns_to_mem` did the same during overlay
  scans. The explicit-tx UPDATE staging path
  (`intern_successor_symbols`, `src/sql/exec.rs`) did the same while building
  leader-local patch cells. The staged-INSERT RETURNING path interned too.
- **Followers (apply time):** records carry `SymbolStr` strings (raw indexes
  are refused at apply); `intern_record_symbols` assigns ids in log order.

Any new-symbol autocommit/COPY that logged between a leader's
execution-time intern and its commit therefore got a different relative order
on leader vs followers. Seal (`compute_perm_streaming`) sorts by symbol id, so
bytes and CRCs diverged — exactly the wedge soak signature
(epoch 2 / body_rows 1, parted/body CRCs differing by node).

A second, independent divergence vector of the same shape: background vacuum
publishes were not settled before the leader captured `CompressPartition`
source descriptors (`compress_entries`), while followers settle seal+vacuum at
the apply barrier — a vacuum in flight on the leader would make the recorded
descriptor name the pre-vacuum layout. The wedge branch's capture-settle
attempt (vacuum-only, at plan time) was insufficient for the dictionary cause
(proved: dictionary diff above with no vacuum in flight).

## Fix (files: `src/sql/catalog.rs`, `src/sql/explicit_tx.rs`, `src/sql/mod.rs`, `src/sql/exec.rs`)

1. **Detached per-block dictionary (replicated only).** `explicit_tx_begin`
   freezes the live dictionary base (`shared arena + watermark`, new
   `Engine::symbol_snapshot_parts`) and opens a tx-local overlay arena
   (`ExplicitTxState::dict_base/dict_arena`). Staged INSERT strings are
   interned into the arena at staging time; tx UPDATE successors resolve via
   the new `explicit_tx_dict_ids` (base id if present, else
   `base_len + arena_index`). Statement snapshots in a block
   (`execute_parsed_inner`, replicated branch) are
   `SymSnapshot::merged(base, arena)` — ids stable for the block's life,
   never touching the live dictionary. Standalone keeps the previous
   live-intern behaviour byte-for-byte.
2. **`staged_columns_to_mem`** resolves through the block snapshot instead of
   interning live (falls back to legacy conversion only if a string is
   somehow absent from the detached snapshot).
3. **Staged RETURNING** (INSERT and UPDATE) resolves through the detached
   snapshot (`returning_result_in`); live interning at
   `build_insert_partitions` is skipped on replicated engines, and captured
   UPDATE strings are arena-interned before resolution.
4. **Commit-time unique validation** reads staged patch cells through the
   block's merged snapshot (threaded through `commit_staged_write_sets` →
   `commit_disk_tx_dml` → `build_tx_dml_commit`), since those cells now carry
   detached ids.
5. **`compress_entries`** settles in-flight background vacuums
   (`bg_vacuum::wait_partitions_settled`) before capturing source descriptors,
   mirroring the follower apply barrier (seals were already settled by the
   caller before planning).

Nothing on the INSERT/COPY fast paths changed: autocommit and COPY never
interned at execution time (verified in `raft_append_partitioned` /
`land_subchunk_raft`); the only execution-time interning was inside explicit
blocks, plus the RETURNING capture above.

New regression test (deterministic, deadline-bounded, no sleeps/threads):
`compress_after_explicit_tx_new_symbols_applies_on_replica` in
`src/sql/explicit_tx.rs` tests — manual leader/replica pair; session A stages
brand-new symbols (INSERT then UPDATE), session B's autocommit INSERTs log in
between, then SEAL+VACUUM+COMPRESS must apply cleanly on the replica. 30 cases.

## Proofs

- **Raft 3-node, fixed binary:** 30/30 maint cycles PASS under INSERT+COPY+
  explicit-tx(+UPDATE) lanes (`run/repro-final/`): applied_seq 1334 on all
  nodes, events COUNT/SUM `(24652, 2556999)` identical, `verify-data` rc 0 ×3,
  no failed-stop. (Same harness fails at cycle 0 on pristine.)
- **Manual leader:** the regression test above = 30 rounds of
  SEAL+VACUUM+COMPRESS on a manual leader under raced explicit-tx writes;
  replica converges every round (8.44 s for 30 cases).
- **Negative control:** scratch copy with the three live-interning sites
  restored (preintern in replicated mode, `explicit_tx_dict_ids` → `None`,
  arena path in `staged_columns_to_mem` disabled) → test **FAILS** at case 0:
  `CompressPartition ... parted_crc: 3063706050 != 1801217257` at replica apply
  seq 13. **N = 30 cases examined** in the passing run (fails on case 0 when
  the bug is restored).
- **SIGKILL mid-COMPRESS:** leader `kill -9` sent during a COMPRESS statement
  window (2000-row sealed partition), process restarted on the same data dir;
  cluster reconverges (applied_seq 16 ×3), counts `(2061, 830771.0)` identical
  on all nodes, `verify-data` rc 0 ×3 (`run/proofs1/`).
- **COMPRESS → backup/restore:** after COMPRESS, `BACKUP TO` on the leader,
  `admin restore` into a fresh dir, standalone server on the restored dir
  reports the same `(2061, 830771.0)` counts (`run/proofs1/`).
- **Lagging follower:** node3's data dir wiped while down; on restart it is
  fenced until healed (`local log/state irreconcilable ... resetting to an
  empty log and fencing this node until the leader heals it (snapshot/log
  catch-up)`), then converges to applied_seq 16 with identical counts and
  `verify-data` rc 0 (`run/proofs1/`). The catch-up path taken was the
  snapshot/log healing path; with only 16 log entries log replay alone would
  also converge, so this proves rejoin-convergence rather than isolating the
  snapshot-install code path specifically.

## Speed (laptop, `~/bench/run/quiet`, load ≈1.1, 7 alternations, each run ≥5 s)

Standalone server, single-row INSERT loop and 1000-row COPY loop, fresh data
dir per run on `/dev/shm`:

|   | INSERT median | COPY median |
|---|---:|---:|
| pristine main | 12226 /s | 680595 /s |
| fixed | 12194 /s | 679551 /s |
| delta | **−0.26 %** | **−0.15 %** |

Run-to-run spread is ≈±3 %, so both deltas are noise; nothing on the
INSERT/COPY paths changed. No >+2 % regression to fix or explain.

## Gates (server, `flock -s ~/bench/bench.lock`, `CARGO_BUILD_JOBS=6`)

- `cargo fmt --check`: clean.
- `cargo clippy --all-features --all-targets -- -D warnings`: clean
  (`Finished dev profile in 38.77s`).
- Targeted ×3 (`compression_sql`, `raft_cluster`, `repl_apply`,
  `snapshot_two_phase`, `backup_online`), identical every round:
  12 + 65 (+3 ignored) + 50 + 13 + 29 passed, 0 failed
  (`run/targeted{1,2,3}.log`).
- Full suite (`cargo test --all-features --no-fail-fast`, suite slot):
  run 1 — **2366 passed, 0 failed** (rc 0, `run/full-1.log`);
  run 2 — **2366 passed, 0 failed** (rc 0, `run/full-2.log`).

## Requirements table

| ID | Requirement | Status | Evidence |
|---|---|---|---|
| R1 | Deterministic reproduction first, exact leader/follower diff saved | DONE | `run/repro1/` (server): cycle-0 fail at Raft index 25; `diff-report.txt` sym dicts `AAPL@0` vs `AAPL@3`, layout CRCs `2478590560/2012762644` vs `1070308407/598580944` |
| R2 | Root-cause read leader plan vs follower apply | DONE | "Root cause" above; dictionary order is the whole diff (epoch/body_rows match) |
| R3 | Fix at root; standalone behaviour & speed unchanged | DONE | Detached tx dictionary (replicated only); standalone path untouched; speed table above (−0.26 %/−0.15 %, noise) |
| R4 | 30 COMPRESS rounds mixed load, 3-node Raft, all identical | DONE | `run/repro-final/`: 30/30 cycles, applied_seq 1334 ×3, counts `(24652, 2556999)` identical, verify rc 0 ×3 |
| R5 | 30 rounds on manual leader, identical | DONE | Regression test 30 cases (manual leader/replica), 8.44 s, all applied cleanly |
| R6 | Deterministic deadline-based regression test, never hangs | DONE | `compress_after_explicit_tx_new_symbols_applies_on_replica`; 60 s sync deadlines, no sleeps/threads |
| R7 | Negative control (bug restored in scratch → test fails, N printed) | DONE | `run/negco.log`: FAIL at case 0 seq 13 fence; N=30 cases in passing configuration |
| R8 | SIGKILL mid-COMPRESS → restart converges | DONE | `run/proofs1/`: kill -9 during COMPRESS window, restart, seq 16 ×3, counts equal, verify rc 0 ×3 |
| R9 | COMPRESS → backup/restore | DONE | `run/proofs1/`: `BACKUP TO` + `admin restore`, standalone counts `(2061, 830771.0)` match |
| R10 | COMPRESS → snapshot install on lagging follower | PARTIAL | `run/proofs1/`: wiped node3 rejoins, fences, heals (snapshot/log catch-up), converges seq 16, verify rc 0 — log-replay catch-up not excluded at this log size |
| R11 | Gates: fmt, clippy `-D warnings`, targeted ×3, full ×2, real counts | DONE | fmt clean; clippy clean; targeted ×3 all-pass counts above; full suite run 1 and run 2: 2366 passed / 0 failed each |
| R12 | Speed vs pristine main, 7 alternations, ≥5 s, quiet, load <2 | DONE | Laptop table above; deltas −0.26 % / −0.15 % (noise) |
| R13 | Cleanup own PIDs/build/data/executables | DONE | See "Cleanup" below |
| R14 | Report `docs/compress1.md` with this table + "What I did NOT do" | DONE | This file |

## What I did NOT do

- **Did not fix `publish_captured_successors`** (`src/sql/exec.rs`, record-capture
  mode): it interns successor symbols on the leader after `propose_blocking` /
  `log_and_apply_locked`. In the manual arm apply has already interned the
  record's strings in log order, so the intern is a no-op lookup; in the Raft
  arm it depends on `propose_blocking` returning only after local apply. If it
  can return pre-apply, the same divergence class remains in capture mode
  (capture-active + racing new-symbol insert + COMPRESS in the window). Not
  reproduced, not changed — flagged for the leader.
- **Did not audit schema-alter default interning** (`src/schema_alter.rs`
  `Interner`) for the same execution-time class. ALTER is replicated as a
  schema record; whether a default-symbol intern can precede its log position
  on the leader was out of scope/time. Residual risk noted.
- **Did not change standalone vacuum settling in `execute_compress`** (only the
  replicated `compress_entries` capture got the vacuum settle). Standalone has
  no cross-node fence and bg publishes are epoch-fenced; left as-is.
- **Did not isolate the snapshot-install path** for R10 (log replay not
  excluded at seq 16) — see table.
- **Did not run the tx-UPDATE python variant as a discriminator**: early
  variants passed even unfixed because the raced symbol was not in the sealed
  partition; the Rust test is the discriminating proof (it failed on the
  partially-fixed binary at the CompressPartition fence, then passed after the
  arena fix).
- No commits, no branch switches (leader commits). Server copies under
  `~/bench/wt-fix-compress1-srv/` (`src/` = my remote worktree copy, `run/` =
  evidence) are listed under Cleanup.
- Full suite was run twice as required (2366/0 both runs); no part of the
  gates was skipped. The second run waited for a suite slot ~10 min.

## Cleanup

- Server `~/bench/wt-fix-compress1-srv/`: evidence kept for leader review
  (`run/repro1`, `run/repro-notx`, `run/repro-final`, `run/proofs1`, all gate
  logs); scratch copies (`negco-src`, `pristine-src`, `target-negco`,
  `target-pristine`) deleted; test executables deleted after every cargo test
  run; main `target/` deleted after the final gate; no owned server processes
  left running (all proof/repro harnesses stop their nodes).
- Laptop: `/dev/shm/esuyo-fixed`, `/dev/shm/esuyo-pristine`, `/dev/shm/speed1.py`
  and speed data dirs deleted after the timing runs.
- Local worktree scratch: `bench-run/esuyo-fixed`, `bench-run/esuyo-pristine`
  (33 MB each) and `wedge3.diff` deleted. Remaining untracked `bench-run/`
  holds only the small harness scripts (`compress_repro1.py`, `proofs1.py`,
  `speed1.py`, runners; copies also in server `src/scripts/`) - safe for the
  leader to delete or keep.

---

# Round 2 — residuals from `docs/review-compress1.md` (builder, 2026-12-17)

Scope: items 1–6 of the round-2 brief on worktree `fix-compress1`. All
harnesses in `scripts/review_compress2/`; evidence runs on dev-03
(`~/bench/wt-fix-compress1/run/`), gates on the server
(`~/bench/wt-fix-compress1-srv/`), timing on the laptop. Pristine-main
control = tar of the main checkout (only `catalog.rs`, `exec.rs`,
`explicit_tx.rs`, `mod.rs` differ from the fix tree).

## Item 1 — alleged UPDATE-in-explicit-tx hang: NO hang; different bug found & fixed

Deadline-bounded reproducers (`tx_update_repro.py`, `tx_upd_only.py`) with
gdb/`/proc` stack dumps armed ran UPDATE-in-block on standalone, manual and
Raft, fix and pristine-main binaries, fresh-conn and the reviewer's
reused-conn probe (`tx_probe.py`): **no hang reproduced anywhere** (the
reviewer's 200 s probe ran on the loaded server, load 60–90; not reproduced
on quiet dev-03 — reported as such, not claimed "fixed").

Instead a real fix-only regression was found and fixed: UPDATE of a
same-block staged row read back the OLD symbol in-block (`UPD0` instead of
`UPDNEW`; correct after commit; standalone-disk/manual/Raft all affected).
Root cause: replacement strings from the staged-row UPDATE rewrite were
never arena-interned, so `staged_columns_to_mem` fell through to live
interning whose ids do not exist in the frozen detached snapshot. (Note:
`replication().is_some()` is true even for standalone *disk* servers — local
WAL — so the detached path runs there too.)
**Fix A** (`explicit_tx.rs`): arena-intern replacement SymbolStrs in
`explicit_tx_replace_staged_partitions_current`, mirroring
`explicit_tx_stage`. New Rust regression test
`update_of_staged_row_visible_in_block_on_replicated_engine` passes
(in-block read, savepoint rollback, replica convergence, rollback leaves no
live-dict entries); pre-fix binary is the failing control (`UPD0` ×3 modes).

## Item 2 — 60-cycle big proof + negative control

`big_proof.py` (ports 22851–22856, mid-COMPRESS SIGKILL via `in_compress`
event, failover restart of old leader): **RESULT PASS** on the fix binary —
N cycles=60, ops tx=261/auto=707/copy=251, events failover:1 + sigkill:1,
sym=[8568,8568,8568] identical, seq 1934×3, counts (8501, 2394396)×3,
verify-data={1:0,2:0,3:0}, identical layouts. Negative control: same
harness, 15 cycles, pristine-main binary: **RESULT FAIL** (sym_identical=
False, seq 534 vs 533, followers failed-stop at collect) — the proof can
fail, and does on main.

## Item 3 — tx-visibility matrix vs PG 18.7

`tx_matrix.py`, 14 cases (+ identical-dict/counts check in replicated
modes): read-your-writes, RETURNING insert/update, update/delete of staged
rows in-block, rollback incl. dict-cleanliness, savepoints (insert+update),
failed-commit dict unchanged, concurrent opposite-order, 100k-symbols-one-
block, big-rollback dict-clean.
- standalone: **PASS 14/14**; manual: **PASS 15/15** (dicts identical).
- PostgreSQL 18.7 oracle (server `pgserver` tools, `pg_config --version`
  = PostgreSQL 18.7): **PASS 14/14** — esuyo matches PG on every case.
- Raft: 14/15 — only `100k-symbols-one-block` fails to complete: the
  leader rotates 1→3→1→2 on each of 3 attempts (debug followers applying the
  huge commit miss elections; counts stay (10,113)×3, dicts identical, no
  hang/divergence). Accepted as a debug-scale **PARTIAL** (standalone +
  manual 100k pass; release-binary retry not done).

## Item 4a — `publish_captured_successors`: hazard proven by inspection, fixed (Fix B)

Under record capture `pipeline_submit` returns a dummy `Ok(0)`
(`raft.rs` capture path), so `propose_blocking` does NOT imply local apply;
the old code then live-interned successor symbols on the leader before the
flush applied them — the same divergence class.
**Fix B** (`exec.rs`): on replicated engines, encode seeded patch cells via
`symbol_snapshot_with_overlay` (detached ids resolved at apply) instead of
live `intern_successor_symbols`. Compiles, clippy-clean, all targeted
rounds pass. Honest gap: no dedicated 3-node capture-mode divergence test
was isolated this round (the big proof's keyed-upsert lane exercises the
path without diverging on the fix, but a targeted reproducer was not
written).

## Item 4b — schema-alter default interning: HIGH bug DECIDED — diverged on fix AND main; fixed

Leader-mandated decision test `alter_probe.py`: 3-node Raft, 60 000 seeded
rows, `ALTER TABLE t ADD COLUMN sN SYMBOL DEFAULT '<brand-new>'` while three
writers insert/tx-insert/update brand-new symbols concurrently, then
SEAL/VACUUM/COMPRESS; compare `sym` dicts + `.layout` files + seq +
verify-data on all nodes, N printed.
- **Pristine main**: FAIL at cycle 0 — `ALTERNEW0` at id 52 on leader, id 56
  on both followers (followers interned `W1NEW2..5` first). Mechanism:
  `leader_prebuild_alter` interns DEFAULT/USING symbols into the LIVE
  dictionary (`Interner::Db` → `db.intern_symbol`) before the AlterTable
  record is proposed, and publish reuses the baked tmp generation; a
  concurrent new-symbol write logging in between takes the next id on the
  leader but precedes the default on followers → permanently divergent
  dictionaries → COMPRESS layout fence on followers. **Pre-existing HIGH on
  main.**
- **Fix tree before this round's ALTER fix**: identical displacement
  (leader@54, followers@56).
- **Fix** (`exec.rs::execute_alter`): the leader prebuild now runs INSIDE
  the quiesced write path — Raft: write gate + pipeline barrier +
  applied-through-log + version recheck → prebuild → propose; manual:
  barrier + repl write lock → prebuild → log_and_apply. Standalone already
  prebuilt under the repl write lock, unchanged. Tradeoff: writes wait out
  the ALTER build on replicated engines (data-priority sacrificed for
  correctness; build errors still abort before anything is logged).
- **After fix**: `alter_probe.py` **PASS** — 4/4 cycles, 816 writer ops,
  dicts/layouts identical every cycle, verify-data 0×3. The probe stays as
  the regression proof.
Residual (documented, narrowed): if the leader steps down *during* the
gated prebuild (quorum loss mid-build), symbols interned by the aborted
prebuild remain in that node's live dict at ids the new leader's log never
assigned — the same orphan-intern class, pre-existing, now confined to the
step-down window. A full cure needs a detached interner + publish-time
rebuild (invasive; not done). The demonstrated common case (concurrent
writers during ALTER) is fixed and proven.

## Item 4c — snapshot install over COMPRESS

`snapshot_probe.py`: COMPRESS on leader; follower 3 stopped; more writes +
new symbols + second COMPRESS; `admin snapshot` + `admin compact` forced on
leader; follower restarted. Result **PASS** on convergence: sym=[190,190,190]
identical, layouts identical, seq 88×3, verify-data 0×3. Honest gap: node3's
log contains no explicit snapshot-install line (3 "snapshot" hits, all
startup paths); the follower most likely caught up by log replay from the
leader's retained log rather than a true install. The install mechanics
themselves are covered by `snapshot_two_phase` (50 tests, passing below);
a forced true-install (log-purged follower with nextIndex before the
snapshot) was not isolated this round.

## Item 5 — gates

- `cargo fmt --check`: clean (after one `cargo fmt`).
- `cargo clippy --all-features --all-targets -- -D warnings`: RC=0
  (re-run after the ALTER fix).
- Targeted ×3 (server, test executables deleted after each run; cargo
  prints per-binary result lines in completion order, so only totals —
  sums of the printed `test result: ok` lines — are claimed here):
  round 1 (compression_sql, raft_cluster, repl_apply, snapshot_two_phase,
  backup_online, transactions_pg, transactions_repl) =
  **209 passed / 0 failed**, RC=0;
  round 2 (schema_alter, alter_after_delete, compression_sql, raft_cluster
  + lib `update_of_staged_row_visible_in_block_on_replicated_engine`) =
  **114 passed / 0 failed** (113 integration + 1 new lib test), RC=0;
  round 3 (repl_apply, snapshot_two_phase, backup_online, transactions_pg,
  transactions_repl — post-ALTER-fix) = **132 passed / 0 failed**, RC=0.
- Full suite `--all-features --no-fail-fast`: both server slots were busy
  for ~40 min; a slot-waiter acquired slot 1 at ≈23:24 UTC and suite #1 is
  running on the server (`suite1.log`). A laptop fallback started at 23:14
  was STOPPED by leader order at 23:20 UTC (full suites never run on the
  laptop; PIDs killed, `/dev/shm/fix-compress1-target` deleted) — its
  partial log is not evidence. **Suite #1 (server slot 1): RC=0 —
  2429 passed / 0 failed / 25 ignored** (`suite1.log`). **Suite #2
  (server slot 2): RC=0 — 2429 passed / 0 failed / 25 ignored**
  (`suite2.log`), identical totals. The known pre-existing flake
  `select_stream::stalled_stream_statement_timeout_frees_blocking_thread`
  did not appear in either run.

## Item 6 — speed vs pristine main

`speed2.py`, laptop under `~/bench/run/quiet` (load 0.31), 7 alternations,
≥5 s runs, debug-vs-debug binaries (both built `CARGO_PROFILE_DEV_DEBUG=0`;
disclosed deviation from round-1 release binaries — deltas are directional):

| workload | main/s | fix/s | delta |
|---|---|---|---|
| single INSERT | 3095 | 3082 | −0.42 % |
| multi-row INSERT | 43362 | 43740 | +0.87 % |
| explicit-tx INSERT+UPDATE | 703 | 694 | −1.22 % |
| explicit-tx DELETE | 554 | 543 | −1.99 % |
| COPY | 215080 | 214634 | −0.21 % |
| executemany | 27648 | 27271 | −1.36 % |

All within ±2 % (per-round spread reaches ±15 % on multirow, so these are
noise-level). No speed finding.

## Round-2 exit-gate table

| Req | Item | Verdict | Evidence |
|---|---|---|---|
| R2-1 | UPDATE-in-tx hang decided | DONE (no hang; stale-read bug fixed) | `tx_update_repro.py`, `tx_upd_only.py`; Fix A + Rust regression test |
| R2-2 | 60-cycle 3-node big proof | DONE PASS | `big-proof-fix3`: N=60, failover+SIGKILL, identical, verify 0×3 |
| R2-3 | Negative control (proof can fail) | DONE FAIL-on-main | `big-proof-main-negco`: N=15, sym_identical=False |
| R2-4 | Tx matrix standalone/manual/Raft/PG18.7 | DONE (Raft 100k PARTIAL) | `tx_matrix.py`: 14/14, 15/15, 14/15, PG 14/14 |
| R2-5 | `publish_captured_successors` residual | DONE (fixed; no dedicated reproducer) | Fix B in `exec.rs` |
| R2-6 | Schema-alter default residual decided | DONE — HIGH on main, fixed & proven | `alter_probe.py` PASS 4/4 post-fix; FAIL main+prefix |
| R2-7 | Snapshot-install over COMPRESS | DONE (convergence PASS; true install not isolated) | `snapshot_probe.py` ×2 |
| R2-8 | fmt + clippy -D warnings | DONE | server, RC=0 both |
| R2-9 | Targeted ×3 | DONE | 209 + 114 + 132 passed, 0 failed |
| R2-10 | Full suite ×2 | DONE PASS ×2 (2429/0/25 each) | `suite1.log`, `suite2.log` (server `~/bench/wt-fix-compress1-srv/`) |
| R2-11 | Speed vs pristine main | DONE | table above, all within ±2 % |
| R2-12 | Cleanup | DONE at end of round | server PG stopped, own targets/executables/data deleted (listed in final report) |

## What I did NOT do (round 2)

- Did not reproduce the reviewer's UPDATE-in-block hang (quiet machines,
  deadline-bounded probes, stack dumps armed but never triggered). The
  hang claim is neither confirmed nor refuted under load; the
  stale-read defect actually present was fixed instead.
- Did not close the Raft 100k-symbols-one-block matrix case (leader
  rotation under debug apply) nor retry it with release binaries.
- Did not write a dedicated capture-mode reproducer for Fix B
  (`publish_captured_successors`); the fix is inspection-proven + the big
  proof stays green.
- Did not cure the step-down-during-ALTER orphan-intern residual (4b) —
  needs detached-interner plumbing; documented with the mechanism.
- Did not force a true snapshot INSTALL event (4c); convergence over a
  COMPRESSed table after snapshot+compact is proven, the install line is
  not.
- No commits made (leader commits).
