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
  `speed1.py`, runners; copies also in server `src/scripts/`) — safe for the
  leader to delete or keep.
