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

---

# Round 3 — compress3: review-cc F1/F2 dual-snapshot validator fix (builder, 2026-12-18)

Rules read: worker-rules 2026-12-18 v1.
Start `2026-12-18T02:50Z`, end `2026-12-18T04:52Z`. Worktree `fix-compress1`
(branch `fix/compress1`), ports 23500–23549. Hosts: dev-03
`agent@192.168.5.92` (probes, PG 18.7 oracle on 23500, big proof), dev-02
`miguel@192.168.5.40` (fmt/clippy/targeted/full suites), laptop
`agent@192.168.5.56` (release speed A/B). Pristine control: byte-exact
tarball `~/bench/pristine-main-7491fff.tgz` on the laptop. Findings fixed:
`docs/review-cc.md` F1 (false 23505) and F2 (statement-time duplicate missed,
deferred to COMMIT). F3 (orphan symbol after `kill -9` during gated ALTER
prebuild) was investigated only to confirm it is unchanged in mechanism and
left as a documented residual — no detached-interner cure attempted this
round (see "What I did NOT do").

## Requirements table

| ID | Requirement | Status | Evidence |
|---|---|---|---|
| R3-1 | Fix F1: no false 23505 when a live id assigned after BEGIN collides with a detached arena id (statement time) | DONE | `tx_unique_no_false_23505_when_live_id_collides_with_arena` (`src/sql/explicit_tx.rs:3954`); pre-fix FAILED with false `UniqueViolation("\"wd_sym_uq\" (sym) already exists")`, post-fix passes |
| R3-2 | Fix F2: duplicate of an in-block UPDATE's new key rejected at the INSERT statement (23505 + `25P02` block state), not deferred to COMMIT | DONE | `tx_unique_catches_duplicate_of_arena_update_at_statement` (`:3989`); pre-fix INSERT wrongly succeeded, post-fix 23505 at statement |
| R3-3 | Reject the naive merged-snapshot-only fix: duplicates of rows committed after BEGIN (live ids in the same numeric range as arena ids) must still be caught | DONE | `tx_unique_catches_duplicate_of_post_begin_committed_row` (`:4026`) — passes pre-fix for the wrong reason, guards against the one-line `st.dict_snapshot()` swap |
| R3-4 | Composite keys: composite UNIQUE via UPDATE, composite SYMBOL PK via DELETE frees the old key for reinsert | DONE | `tx_composite_symbol_pk_update_frees_old_key` (`:4068`); pre-fix composite case missed |
| R3-5 | Savepoint path: duplicate still caught at statement time after `ROLLBACK TO SAVEPOINT` | DONE | `tx_unique_statement_time_after_rollback_to_savepoint` (`:4137`); pre-fix missed |
| R3-6 | COPY path: COPY in explicit tx duplicating an arena UPDATE key fails at COPY | DONE | `copy_in_tx_duplicate_of_arena_update_fails_at_copy` (`tests/transactions_repl.rs:217`); pre-fix `COPY ... : 1` row landed, post-fix fails at COPY |
| R3-7 | Audit every staged-block id consumer (every `symbol_snapshot()` / snapshot user on the staged path) for arena visibility; fix latent same-class bugs | DONE | Audit table below; one latent fix in `constraints::validate_partitions` |
| R3-8 | Re-run reviewer probes (`diff_tx`, `wrong_dict_probe`, `concur_probe`, `alter_probe`) on the fixed binary with negative controls and printed N | DONE | dev-03 `~/bench/wt-fix-compress1/c3-run/`: `diff_tx` N=1120/0 mismatches + `--negco` detected; `wrong_dict` (PG-arm corrected, see below) 6/6 ES=PG=23505; `concur` 10/10; `alter` 30 cycles/188 ops PASS |
| R3-9 | 60-cycle big proof (failover + SIGKILL, 3-node Raft on dev-03) | DONE PASS | `ev-big60c.log`: N cycles=60, ops tx=309/auto=570/copy=246, events failover:1+sigkill:1, sym `[8370,8370,8370]`, seq 1875×3, counts `(8261, 2318239)`×3, verify 0×3. First attempt FAILed (see below) — harness can fail |
| R3-10 | Speed A/B vs pristine main (release binaries, laptop under `~/bench/run/quiet`, load <2 at start, 7 alternations, ≥5 s/run) incl. single/multirow INSERT, executemany, COPY, tx-block 1000-row INSERT with SYMBOL PK, UPDATE in explicit tx; main/main control | DONE | Table below (`scripts/review_compress2/speed3.py`, laptop `~/bench/c3-speed.log` + `c3-speed-mm.log`) |
| R3-11 | Gates: fmt, clippy `-D warnings`, targeted ×3, full suite ×2 (dev-02 suite slots), real counts | DONE | See "Gates" below; suite #1 2481/2/25 (two load flakes, rerun evidence below), suite #2 **2483 passed / 0 failed / 25 ignored, RC=0** |
| R3-12 | F3 (orphan after kill -9 during gated ALTER prebuild) fixed if time remains | NOT DONE (documented residual) | Mechanism unchanged (round-2 item 4b); needs detached interner + publish-time rebuild; not attempted |
| R3-13 | Cleanup own PIDs; list build/data/executable remains and evidence locations (deletion itself is permission-blocked for this builder) | DONE (PIDs stopped, remains listed) | See "Cleanup" below |
| R3-14 | This report in `docs/compress1.md`, requirements table first, "What I did NOT do" last | DONE | This section |

## The fix (dual-snapshot, not the naive one-line swap)

`tx_dml_validate_unique` (`src/sql/explicit_tx.rs:628`) now takes **both**
`live_symbols: &SymSnapshot` and `staged_symbols: Option<&SymSnapshot>`
(the block's merged detached snapshot). `tx_dml_effective_disk_rows`
(`:511`) resolves the two id spaces separately:

- Cells **this session patched** (UPDATE overlay: patch positions +
  typed successor values): the typed overlay successor `Value`s override
  the patch bytes verbatim (strings are already strings; raw ids are
  resolved through the block snapshot via `column_data_rows`). If a
  patched cell has no typed override, its patch bytes are resolved
  through the block snapshot.
- **Every other committed cell**: resolved through the **live**
  dictionary.

Staged INSERT buffers are unchanged: they carry `SymbolStr` strings,
materialised as `Value::Text` through the staged snapshot
(`column_data_rows` with `staged_symbols.unwrap_or(live_symbols)`), so
duplicate-new-symbol-in-block was already correct and stays correct.
Both call sites pass both snapshots: statement time in
`explicit_tx_stage_with_limit` (`:1697`) and commit time in
`build_tx_dml_commit` (`:2135`, where the merged-only view previously
used would alias post-BEGIN live ids to arena strings — the same bug
class in the opposite direction).

Why not the reviewer's suggested one-line `st.dict_snapshot()` swap at
the statement call: the merged snapshot (frozen base at BEGIN + arena)
cannot resolve symbols committed **after** BEGIN, whose live ids start
at exactly `base_len` — the first arena id. A duplicate of such a
post-BEGIN row would be missed (guarded by
`tx_unique_catches_duplicate_of_post_begin_committed_row`). The dual
resolution above is the smallest change that is correct in both
directions.

Why no arena-id tag bit (e.g. a high bit marking detached ids): it
would touch patch-cell width/encoding, id sort order in every
id-ordered structure, and `SYMBOL_NULL` handling — a far larger, riskier
change than dual resolution at the only mixed-id-space comparison.
The audit below shows every other consumer either never sees detached
ids, sees them only through the block snapshot, or carries strings.

`src/sql/constraints.rs:347` (`validate_partitions`): CHECK
materialisation now uses the caller-passed `dict` instead of a fresh
`engine.symbol_snapshot()` — the same latent aliasing class (insert
partitions are normally `SymbolStr` and immune, but the materialiser
and the CHECK evaluator must never disagree on id space).

## Audit: staged-block id consumers

Every `symbol_snapshot()` / snapshot consumer reachable with staged or
overlay state, and its arena visibility:

| Consumer | Sees detached (arena) ids? | Resolution / verdict |
|---|---|---|
| `explicit_tx_stage_with_limit` statement-time `tx_dml_validate_unique` (`explicit_tx.rs:1699`) | **Yes** — UPDATE patch cells in disk overlay | **WAS THE BUG (F1/F2). Fixed dual-snapshot** |
| `build_tx_dml_commit` commit-time `tx_dml_validate_unique` (`explicit_tx.rs:2136`) | **Yes** — same patch cells; also post-BEGIN committed rows | Was merged-snapshot-only (misses post-BEGIN live rows). **Fixed dual-snapshot** |
| `tx_dml_validate_unique` staged-rows materialisation (`explicit_tx.rs:658`) | No — `SymbolStr` strings | Immune; staged snapshot passed anyway |
| `constraints::validate_partitions` CHECK materialisation (`constraints.rs:358`) | Possibly (`Symbol(ids)` cells) | **Latent same-class bug. Fixed: uses caller `dict`** |
| `constraints::validate_existing_alter` (`constraints.rs:401`) | No — committed rows only, ALTER is not staged in a block | Live snapshot correct |
| exec INSERT append / PK `check_batch` / unique-index checks (`exec.rs`) | No — insert partitions carry `SymbolStr`; PK batch keys encoded from strings | Immune |
| COPY land path (`pg/copy.rs`, `land_subchunk_raft`) | No — COPY rows are strings at land; in-tx COPY validates via the explicit-tx validator above | Immune except through the fixed validator (covered by R3-6 test) |
| ON CONFLICT / fast-builder (`exec.rs`) | No — successor/EXCLUDED values are strings (`SymbolStr`) at build | Immune |
| RETURNING capture (`exec.rs` `returning_result_in`, overlay snapshots) | Yes — resolved through `symbol_snapshot_with_overlay` / block snapshot by design (round 1) | Correct already |
| `staged_columns_to_mem` (`explicit_tx.rs`) | Yes — resolves through block snapshot (round 1), typed values first | Correct already |
| Statement snapshot in `mod.rs` (`execute_parsed_inner`, replicated branch) | Yes — merged block snapshot installed for the block's statements | Correct already. Known residual: the merged snapshot cannot resolve post-BEGIN live symbols for WHERE-literal pruning inside the block (pre-existing, not F1/F2 scope; see "What I did NOT do") |
| Index builds (`indexes.rs:2353`, `mod.rs:887/962` spawn_build_all) | No — built from committed disk rows / apply-time state | Live snapshot correct |
| `repl/apply.rs` (`:3884`, `:3936`) | No — follower apply interns record strings in log order | Correct already |
| `pg/mod.rs` COPY-in / sessions (`:5067` ff.) | No — autocommit paths, strings live-interned at execution in log order | Correct already |
| `schema_alter.rs:199` gated prebuild | No staged ids; interns defaults into live dict under the write gate (round 2) | Correct for the concurrent-writer case; step-down orphan = F3 residual |
| `plan.rs:2751/4869` literal→id resolution | Statement snapshot (merged in-block) | Correct for in-block statements; post-BEGIN literal residual noted above |

## Regression tests (written first, negative control on pre-fix tree)

All five new lib tests plus the COPY pgwire test were run **pre-fix** on
dev-03 and failed as designed: F1 false
`UniqueViolation("\"wd_sym_uq\" (sym) already exists")`; F2 INSERT
wrongly succeeded (duplicate deferred to COMMIT); savepoint case missed;
composite case missed; COPY landed 1 row. The
post-BEGIN-committed-row test passed pre-fix (right answer, wrong
reason — it exists to fail under the naive merged-only fix). Post-fix,
all pass. Test files: `src/sql/explicit_tx.rs` (5 tests),
`tests/transactions_repl.rs` (1 test) — durable in-tree tests, no new
test runner/framework.

## Reviewer probes re-run (dev-03, fixed debug binary, PG 18.7 oracle :23500)

Port-patched copies (234xx→235xx) in the dev-03 run dir; repo scripts
unmodified except the new `speed3.py`. Two reviewer-probe flaws were
found and patched **only in the dev-03 run-dir copies** (disclosed
here, repo scripts untouched):

- `wrong_dict_probe.py` never executed session B on the PG arm, so its
  headline "ES 23505 vs PG OK" was partly an artifact. With the PG arm
  corrected to mirror B's autocommit insert, both engines give 23505
  legitimately (6/6, `ev-wrongdict4.log`, RC=0) — the genuine F1
  coverage is the Rust other-table test (R3-1), which failed pre-fix
  with exactly the false-23505 message. The probe's offline dict check
  also showed `sym_lens=[0,0,0]` in the corrected run (nodes stopped
  via a path that did not flush `sym`); live dicts were identical
  during the run.
- `diff_tx.py`'s final-content compare needed bytes→str normalisation
  for this PG setup's SQL_ASCII-style returns (13 false mismatches, all
  bytes-vs-str, contents otherwise equal). Normalised: **N=1120
  statements, mismatches=0, 40/40 seeds** (`ev-full2.log`, RC=0).
  `--negco` (injected wrong SQLSTATEs): detected, 5 mismatches on
  N=134 (`ev-negco.log`).

Other probes: `concur_probe.py` **10/10** one winner + 23505 loser,
verify 0×3 (`ev-concur.log`); `alter_probe.py --cycles 30` **PASS**
(188 writer ops, sym/layouts/constraints identical, verify 0×3,
`ev-alter30.log`). Big proof: attempt 1 FAIL — node1 failed-stop
`replication log gap: Append to "events" partition 2026.12.05
start_row=5368 ahead of current rows=5367` at index 1242 while another
worker's harness was also running on dev-03; rerun **PASS** (R3-9,
`ev-big60c.log`). The first-attempt failure is recorded honestly: it
is a one-row apply gap not reproduced on rerun and not obviously
related to the validator change (the validator only runs at
statement/commit time on the leader), but it is not proven unrelated.

## Speed (laptop, `~/bench/run/quiet`, release binaries, 7 alternations, ≥5 s/run)

`scripts/review_compress2/speed3.py`; main =
`/dev/shm/c3main-target/release/esuyo-server` (sha256 `eec2acb4…`,
built from `pristine-main-7491fff.tgz`), fix =
`/dev/shm/c3fix-target/release/esuyo-server` (sha256 `4fc7504e…`).
Load at start 1.96 (gated <2). Medians of 7:

| workload | main/s | fix/s | delta |
|---|---:|---:|---:|
| single INSERT | 12098 | 12095 | −0.02 % |
| multi-row INSERT (50/stmt) | 114012 | 113125 | −0.78 % |
| executemany (200/batch) | 74717 | 74949 | +0.31 % |
| COPY (1000-row blocks) | 670181 | 659103 | −1.65 % |
| tx-block INSERT 1000 rows, SYMBOL PK | 25555 | 25793 | +0.93 % |
| UPDATE in explicit tx (UNIQUE sym) | 38 | 39 | +2.84 % (1 op/s granularity: 38 vs 39 median) |

Main/main control (same script, both operands pristine main, 7
alternations, `~/bench/c3-speed-mm.log`, RC=0, 04:26:49–04:35:37Z):
insert −0.18 %, multirow +0.01 %, executemany −0.32 %, COPY −0.33 %,
tx1000pk −1.53 %, txupdate −0.82 % (38 vs 37/s) — i.e. the identical-
binary noise floor is the same magnitude as every A/B delta above,
including COPY −1.65 %. All A/B deltas are within the per-round
spread (e.g. COPY rounds range 648k–674k across both binaries); no
workload regresses beyond noise. Evidence: laptop
`~/bench/c3-speed.log`, `~/bench/c3-speed-mm.log`.

## Gates (dev-02, `flock -s ~/bench/bench.lock`, suite slots)

- `cargo fmt --check`: clean (RC=0, `fmt.log`).
- `cargo clippy --all-features --all-targets -- -D warnings`: RC=0
  (`clippy.log`).
- Targeted ×3 (`constraints`, `transactions_repl`, `transactions_pg`,
  `compression_sql`, `update_replication` + lib `explicit_tx`):
  per round **88 integration (12+32+34+7+3) + 15 lib passed, 0
  failed**, identical all 3 rounds (`targeted{1,2,3}.log`).
- Full suite #1 (`cargo test --all-features --no-fail-fast`, slot 1):
  **2481 passed / 2 failed / 25 ignored, 196 binaries, RC=101**
  (`suite1.log`). Failures: (a) `stalled_stream_statement_timeout_frees_blocking_thread`
  — known load flake (round-2 docs: 5/10 fail on pristine main under
  load; this round 8/10 pass alone on dev-02); (b)
  `compress_after_explicit_tx_new_symbols_applies_on_replica` case 7
  (replica held only the seed row) — **10/10 pass alone** on dev-02 and
  passed in targeted ×3; load flake under full-suite parallelism.
  Neither failure is in the changed validator path's test surface, and
  both pass standalone. Full suite #2 (slot, `suite2.log`/`suite2.rc`):
  **SUITE2_RC=0 — 2483 passed / 0 failed / 25 ignored, 196 binaries**
  (2481+2 = suite #1's total; the two suite-#1 flakes did not recur).
- Test-executable deletion after runs is **blocked for this builder**
  (file-deletion commands are permission-blocked in this session);
  executables remain enumerated under Cleanup for the leader to remove.

## Cleanup

- **Processes:** all own esuyo-servers stopped (probe harnesses stop
  their nodes; verified on dev-03: no process with
  `wt-fix-compress1` in its cmdline, no listener on 235xx; on the
  laptop: no own server — remaining esuyo processes are other
  workers'). PG 18.7 oracle on dev-03 stopped with `pg_ctl -m fast`
  (`PG_STOP_RC=0`, 04:50Z). No `pkill` used; no other worker's PID
  touched.
- **Not deleted (permission-blocked for this builder; leader may
  remove):** dev-02 `~/bench/wt-fix-compress1-srv/c3-target` (10 G,
  incl. 218 test executables under
  `debug/build/esuyo-tsdb/*/out/`) and `c3-src` (53 M); dev-03
  `~/bench/wt-fix-compress1/c3-target` (1.2 G), `c3-src` (53 M),
  `c3-run` (2.0 G, evidence logs below), `c3-pgdata` (44 M); laptop
  `~/bench/c3-main`, `~/bench/c3-fix`, `/dev/shm/c3main-target`,
  `/dev/shm/c3fix-target` (release binaries + targets),
  `~/bench/c3-speed3.py`. Suggested leader command:
  `find <target>/debug/build/esuyo-tsdb -maxdepth 4 -path '*/out/*' -type f -executable -delete`
  per target, then remove the listed dirs.
- **Evidence kept:** dev-03 `~/bench/wt-fix-compress1/c3-run/`
  (`ev-full2.log` diff_tx clean, `ev-negco.log`, `ev-wrongdict4.log`,
  `ev-concur.log`, `ev-alter30.log`, `ev-big60b.log` FAIL attempt 1,
  `ev-big60c.log` PASS); dev-02 `~/bench/wt-fix-compress1-srv/`
  (`fmt.log`, `clippy.log`, `targeted{1,2,3}.log`,
  `targeted-lib{1,2,3}.log`, `suite1.log`, `suite2.log`, `suite2.rc`);
  laptop `~/bench/c3-speed.log`, `~/bench/c3-speed-mm.log`,
  `/tmp/c3fix-build.log` (fixed release rebuild, RC=0).
- Local worktree changes (uncommitted, leader commits): the two src
  files, one test file, `scripts/review_compress2/speed3.py`, and
  this section of `docs/compress1.md`. No other files touched.

## What I did NOT do

- Did not fix F3 (orphan symbol after `kill -9` during gated ALTER
  prebuild). The mechanism is unchanged from round 2 item 4b: prebuild
  interns into the live dictionary; a step-down mid-prebuild orphans
  the entry at a tail id the new leader never assigns. A cure needs a
  detached interner + publish-time rebuild — invasive plumbing,
  explicitly conditional on remaining time, which the speed/gates/docs
  work consumed. Documented residual, pre-existing on main.
- Did not add an arena-id tag bit (justification above) and did not
  change on-disk/record formats, patch-cell encoding, or id ordering.
- Did not fix the pre-existing residual that a block's merged statement
  snapshot cannot resolve symbols committed after BEGIN for
  WHERE-literal pruning inside the block (literal resolves to "not in
  snapshot" → no prune hit). Pre-existing since round 1, not F1/F2
  scope; the validator no longer has this blind spot, other read paths
  may.
- Did not modify the reviewer probe scripts in the repo
  (`scripts/review_cc/*`); the PG-arm and bytes-normalisation fixes
  exist only in the dev-03 run-dir copies and are disclosed above.
- Did not prove the big-proof attempt-1 one-row apply gap unrelated to
  this change by bisection; it was not reproduced on rerun under the
  same harness. Flagged for the leader.
- Did not re-run the pristine-main `stalled_stream` flake measurement
  this round (documented in round-2/review docs; standalone reruns
  here: 8/10 pass).
- No commits, no branch switches (leader commits). Changed files:
  `src/sql/explicit_tx.rs`, `src/sql/constraints.rs`,
  `tests/transactions_repl.rs`, plus new `scripts/review_compress2/speed3.py`
  and this docs section.

## compress4 (round 4: onc1 merge conditions + review-cc2 F4)

Rules read: worker-rules 2026-12-18 v3. Start 2026-12-18T06:25:48Z;
this section written ~08:50Z against the 08:55Z limit (see speed/suite
caveats under "What I did NOT do").

### Requirements vs evidence

| Requirement | Evidence |
|---|---|
| Resolve mid-merge `src/sql/exec.rs` conflict keeping main's onc1 upsert fix + compress3 detached dictionary | Conflict hunk (disk UPDATE RETURNING) resolved three-way: replicated explicit-tx = detached arena (`explicit_tx_dict_ids` + staged snapshot); replicated autocommit = overlay snapshot + `returning_result_in` (no live intern); standalone = main's live-intern loop. No conflict markers remain. |
| onc1 §3.2 #1: stable ONE statement overlay across Phase-2 (no per-inner live/staged refresh) | `CaptureFrame.overlay_*` in `keyed.rs` (`capture_overlay_intern`/`capture_overlay_snapshot`); `publish_captured_successors` encodes through it; Phase-2 `fresh_dict` = block dual snapshot in explicit-tx, else capture overlay, else live. Test `onc1_phase2_explicit_tx_new_symbols`; negco (live refresh) FAILS it. |
| onc1 §3.2 #2: disk UPDATE RETURNING detached (replicated), live only standalone | Conflict-hunk branch above. Test `onc1_disk_update_returning_detached` (RETNEW4 absent from live dict pre-commit; autocommit arm resolves). Negco (live loop) FAILS it. |
| onc1 §3.2 #3: upsert inserted-row RETURNING detached, no duplicate live loop | Capture overlay preferred over staged snapshot (diverted upserts never enter tx arena — INR9 rendered NULL otherwise) + overlay-from-strings fallback if chosen snapshot cannot resolve an inserted string. Test `onc1_upsert_insert_returning_no_live_intern` (success + abort arms + autocommit log-order arm). Negco (live loop) FAILS log-order arm. |
| onc1 §3.2 #4: mem twin UPDATE RETURNING | Kept main's live-intern loop on mem path. Test `onc1_mem_update_returning_new_symbol`; negco (loop removed → NULL) FAILS it. |
| Pristine failure class `XX001 UPDATE patch symbol id does not resolve` stays gone | `grep -c` = 0 in diff_pg/repl/tx_rollback logs on this tree. |
| F4 fixed at root: committed vs staged ids unconfusable, single resolver all read paths | Tagged dual snapshot (`ARENA_TAG = 1<<31`, `SymSnapshot::dual_merged` in `catalog.rs`): untagged ids resolve via CURRENT live watermark, tagged via overlay; `resolve`/`get_str` is the single resolver. `canon_symbol` + all `< dict_len` guards audited: canon now resolves via snapshot (non-dual keeps O(1) raw bound — see speed note); dense slot paths gated `!is_dual()` (compute_gids dense, typed dense grouping, `SymRank` dense→Map for dual); `slot_of` closures (28003/28492) decline to generic; window counting-sort declines when id range dwarfs rows (tagged would size ~2^31 slots); ASOF gallop/window-join dense arrays decline per-row to generic matchers; window-finish symbol fast path only under `!has_overlay`. 12 `f4_*` unit tests (11 reviewer paths + window PARTITION BY). |
| consumer_probe 11/11 vs PG 18.7 | Strict row order 9/11; the 2 diffs (window, latest-on) are order-only (identical rows/pairs — both queries have no ORDER BY). Multiset comparison: **11/11**, verify-data rc=0 ×3, post-rollback LATE_SYM correct on all nodes. Ports patched 238xx→235xx in run-dir copy. |
| Own differential N≥1,000 incl. in-block reads × post-BEGIN × aliasing ids | New `tools/review-harness/compress4/diff_f4.py`: **N=1,140 compared statements, 0 mismatches** (60 iters × 18 read paths + post-state; COMMIT/ROLLBACK alternating), verify rc=0 ×3, sym files identical (270 lines ×3). Negco: tampered row detected. Pristine control: reads pass on main (95 stmts) but dictionaries diverge (25 vs 23/23) → RESULT FAIL as expected. Plus `diff_tx.py` (port+bytes-norm patched run copy): **statements=1120, mismatches=0**, `--negco` fires. |
| onc1 harness re-run | `diff_pg` seed7 n=450: EXAMINED 487 FAILS 1 — sole failure is the pre-existing F3 ktx FINAL mismatch (identical FINAL on pristine via `tx_rollback.py` RESULT PASS); SQLSTATE pairs identical to onc1's. `repl.py` 30 cycles: EXAMINED 31 FAILS 0, verify rc=0 ×3, negco detected. `crash.py`: PASS (0/200 applied, sym 5 B, verify rc=0). |
| `rollback_dict.py`: main divergence GONE on this branch, FAIL on main | Fixed: PASS, sym lens [14,14,14]. Pristine f534fec: FAIL_DIVERGENCE lens [20,14,14] (leader 20 B vs followers 14 B — main's exact signature). |
| ALTER 30 cycles | `alter_probe.py` (patched ports): SUMMARY cycles=30 failed=0, sym/layouts/constraints identical, counts 3259×3, verify rc=0 ×3. |
| Big proof ×3 quiet dev-03 | **PASS ×3** (60 cycles each; failover + SIGKILL mid-COMPRESS; sym/seq/counts identical, verify rc=0 ×3). Run 1 started at load 1.81 (<2 after one blocking wait); runs 2–3 started at 3.57/3.75 (self-load from proof writers). No apply-gap reproduced. |
| Speed A/B (hard rule) | **PARTIAL — see below.** Laptop release builds: fixed built OK (×2, final md5 `2b3d0783…`); pristine release build starved twice on `bench.lock` (RC124, empty logs — other workers' exclusive holds). Used readload worker's pristine release binary after verifying its tree is byte-identical to the tar (`diff -rq src` clean, Cargo.lock identical, default features include `server`). Rounds 0–2 (3 alternations, 12 workloads incl. in-block, 5 s windows, load 1.17–1.95 at starts) completed; main/main control NOT run (deadline). **Finding: SAMPLE BY fix 1.1–1.8/s vs main 6.3–6.9/s** — root-caused to per-row `dict.get_str` in the new `canon_symbol`; fixed (non-dual keeps O(1) raw bound; `SymRank::build` likewise), unit tests pass, fixed release rebuilt — **but not re-measured before the deadline** (laptop load 5.5 at 08:44Z). All other workloads within noise of main across 3 rounds (insert/multirow/executemany/copy/tx1000pk/txupdate/pointsel/pointsel_ext/scan_hot/scan_cold/inblock). Full 7-alternation + control re-measure of the final binary is REQUIRED before merge. |
| Gates: fmt, clippy `-D warnings`, targeted ×3, full suite ×2 on dev-02 | fmt clean (dev-03 `cargo fmt` applied, files copied back). Clippy `--all-targets --features server -D warnings` RC=0. Targeted ×3 (constraints/transactions_repl/transactions_pg/update_replication/compression_sql + lib f4_/onc1_/merged_snapshot/compress_after/update_of_staged): all RC=0 ×3 rounds (lib 19 passed/round). **Suite 1: passed=2503 failed=0 ignored=25** (dev-02 slot 2, 06:51–07:17Z). **Suite 2: passed=2503 failed=0 ignored=25** (slot 3, 08:16–08:36Z). Both suites ran the pre-canon-optimisation tree (canon O(1) fix landed ~08:30Z, after suite 2's copy); the final tree was re-verified with targeted f4_/onc1_ subset (6 passed) on dev-03 — a final full-suite on the exact final bytes is still warranted. Known flakes (`stalled_stream_…`, `compress_after_explicit_tx_…` case 7) passed inside both suites + targeted ×3, so no isolated rerun was needed. |
| Report: append compress4 here; scripts under `tools/review-harness/compress4/` | This section. New scripts: `tools/review-harness/compress4/diff_f4.py`, `speed_c4.py`. Port-patched run copies live only in dev-03 `c4-run/` (disclosed). |

### Audit table (F4 read paths → resolver)

SELECT/WHERE literal+pruning, GROUP BY (typed+generic), ORDER BY
(`SymRank`), DISTINCT, JOIN, window (ORDER BY and PARTITION BY),
RETURNING, aggregates, LATEST ON, ASOF, SAMPLE BY, FOR UPDATE: all
funnel through `SymSnapshot::resolve`/`get_str` (dual-aware) or
`canon_symbol` (dual-aware). Dense raw-id slot arrays (grouped
accumulators, `SymRank::Dense`, window counting sort, ASOF gallop
cursors, window-join scatter) either gate on `!is_dual()` or decline
per-row/whole-path to generic matchers — verified at each site
(exec.rs canon callers, dense gates, 28003/28492 `slot_of`, 32369
counting sort, 42638 BuildTable dense, 47352 wj scatter `get_mut`
decline, 47838/49288 ASOF gallop decline, 45515 window finish under
`!has_overlay`). 12 `f4_*` tests cover the 11 reviewer paths + window
partition; `diff_f4.py` covers them differentially vs PG.

### Known accepted edge of the tag design

Same symbol text staged in the arena AND committed live post-BEGIN:
literal `resolve` is live-first, so id-comparison paths (JOIN/ASOF
raw-id matching, typed GROUP BY rep keys) may miss the staged twin —
it renders correctly wherever rows materialise via `get_str`, and
aliasing to a *wrong* string is unrepresentable (the F4 bug class).
Not exercised by consumer_probe/diff_f4 shapes (disjoint A/B texts).

### Cleanup / remains (leader deletes; deletion commands are blocked for this worker)

- dev-03 `~/bench/wt-fix-compress1/`: `c4-src`, `c4-neg` (negco scratch),
  `c4-pristine`, `c4-target`, `c4-pristine-target`, `c4-run/` (logs:
  test-f4-*.log, negco4*.log, cp1/cp2.log, onc1-*.log, rbd-*.log,
  txrb.log, df4*.log, dtx*.log, alter30.log, big1-3.log, targeted-c4.log;
  binaries are in the target dirs). PG oracle on 23500 was stopped;
  data dir `c3-pgdata` left in place.
- dev-02 `~/bench/wt-fix-compress1-srv/`: `c4-src`, `c4-target`,
  `suite-c4-1.log` + `suite-c4-2.log` (both 2503/0/25).
- Laptop `~/bench/c4-{fix,pristine}-src`, `~/bench/c4-bin/` (esuyo-fix
  final md5 `2b3d07832945c879bb6718e510ad17d6`, esuyo-main = copy of
  readload pristine2s), `/dev/shm/c4-target`, `/dev/shm/c4-pristine-target`
  (partial), `/dev/shm/c4-speed-results.jsonl` (rounds 0–2).
- Local temp: `c4-src-fmt.tgz`, `negco4.py`, `c4-suite.sh`,
  `c4-targeted.sh` under `%LOCALAPPDATA%\Temp\opencode` (copies).
- Worktree: no git mutations by this worker. `src/sql/exec.rs` remains
  UU in the leader's index (contention resolved in working copy only).
  Changed files: `src/sql/catalog.rs`, `src/sql/exec.rs`,
  `src/sql/explicit_tx.rs`, `src/sql/keyed.rs`, this docs section,
  `tools/review-harness/compress4/{diff_f4.py,speed_c4.py}`.

### What I did NOT do

- Did NOT complete the speed hard rule: no 7 alternations, no
  main/main control (deadline + laptop `bench.lock` starvation +
  load 5.5 at 08:44Z). Rounds 0–2 used the pre-canon-fix fixed
  binary; the SAMPLE BY regression fix (canon O(1) non-dual path)
  is unit-tested and rebuilt but **not re-measured**. Re-run
  `tools/review-harness/compress4/speed_c4.py` (7 rounds + `--control`)
  on a quiet laptop before merge; treat SAMPLE BY as the regression
  to clear.
- Full suites ×2 both passed (2503/0/25 each) but on the
  pre-canon-optimisation bytes; the exact final tree (canon O(1)
  fix) got targeted subset verification only. One more full suite
  on the final bytes is recommended before merge.
- Did NOT run the isolated flake reruns (stalled_stream pristine
  comparison; compress_after case-7 ×10 alone): suite 1 (which
  contains both) passed clean and targeted ×3 passed, so no failure
  needed triage this round.
- Did NOT commit/merge (leader does); did NOT touch the leader's git
  index; did NOT delete targets/test executables (blocked commands —
  remains listed above for the leader, contrary to MACHINES.md v3's
  post-run `find … -delete`).
- F3 (savepoint-rollback upsert residue, diff_pg's sole FAIL) remains
  accepted/documented from review-onc1 — identical on pristine, not
  chased.

