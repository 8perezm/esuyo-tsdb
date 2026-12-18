# Review of the COMBINATION `fix/compress1` + constraints (`main` @ `7a5d283`)

Rules read: worker-rules 2026-12-18 v1.
Start `2026-12-18T02:21:58Z`, end `2026-12-18T02:46Z` (limit 1.5 h).
Reviewer: Hy4 (high). Worktree `review-cc` = `review/cc` = `fix/compress1` after
merge commit `919abe9` (4 conflicts resolved by the leader).
Hosts: dev-03 `agent@192.168.5.92` (3-node Raft, probes, targeted tests), dev-02
`miguel@192.168.5.40` only for the PG oracle binaries (copied to dev-03).
Compared against: no pristine binary build; attribution of findings to the
combination is by code inspection plus a `--skip-b` control (see F1).
No product source edited; only `docs/review-cc.md` and `scripts/review_cc/*`.

## VERDICT: **NO-GO** for merging `fix/compress1` into `main` as-is.

The two individually-GO branches interact in `src/sql/explicit_tx.rs`: the new
constraints statement-time PRIMARY KEY/UNIQUE check calls `self.symbol_snapshot()`
(the **live** dictionary) while the compress branch stages symbols in a
**detached per-block arena**. This produces both failure modes the brief
anticipated: a valid INSERT is rejected with a **false 23505** (6/6 trials, HIGH),
and a duplicate that PG rejects at the INSERT statement is only rejected at
**COMMIT** (MEDIUM). Both are combination-specific: on `main` alone the staged
symbols are live-interned, so the live snapshot is correct; on `fix/compress1`
alone there is no statement-time check. A third, pre-existing but in-scope
finding: `kill -9` of the leader during the gated ALTER prebuild leaves an
orphan symbol in that node's dictionary (910 vs 911 entries, MEDIUM).
A one-line fix (use `st.dict_snapshot()` at `explicit_tx.rs:1635`, as the
commit-time path already does at `:2067`) plus regression tests should precede
merge. The leader still needs its own gates.

## Exit-gate requirement table

| ID | Requirement (must / prove / measure / rerun / check) | Status | Evidence (path + key number) |
|---|---|---|---|
| R1 | Read the two merge hunks and every touched line; read `compress1.md`, `review-compress1.md` (the named `review-compress2.md` does not exist; round 2 is the second half of `compress1.md`), `review-constraints4.md`; document arena ids at statement time and the wrong-dictionary path | DONE | Analysis below; `src/sql/explicit_tx.rs:1592-1654`, `:580-701`, `:2062-2070`; `src/sql/exec.rs` ALTER hunks `:9061-9180` |
| R2 | 3-node Raft on dev-03, PG 18.7 `--locale=C` oracle; SYMBOL PK, composite PK, UNIQUE, CLUSTER BY cases; 40 seeded scripts; same SQLSTATE at same statement + same final contents; identical dicts/counts/verify-data, also after restart | DONE (one scenario divergence found, F2) | `~/bench/wt-review-cc/ev-full.log` (N=1120 statements, 40 seeds, 3 mismatches — all one scenario), `ev-full/result.json` (offline sym 28×3 identical, verify 0×3; after restart 28×3, verify 0×3) |
| R3 | ALTER ADD CONSTRAINT UNIQUE/PK/CHECK + ADD COLUMN DEFAULT new symbol with concurrent writers, 30 cycles; kill -9 leader at 3 prebuild points; followers identical (dict order, layouts, constraints, verify-data) | DONE (kill divergence found) | `ev-alter-30b.log` N=30 cycles/236 writer ops, sym 425×3 identical, verify 0×3; `ev-alter-smoke3/result.json` kills=3, sym lens 910/910/911, extra `KILLNEW_120` on the killed ex-leader |
| R4 | Two sessions same new symbol in a replicated block; exactly one winner; commit-guard order still holds; identify locks held by the new validate step | DONE | `ev-concur2.log` 10/10 trials, one 23505 + one COMMIT, dicts identical, verify 0×3; lock analysis below |
| R5 | Targeted ×3: `constraints`, `transactions_repl`, `transactions_pg`, `update_replication`, `explicit_tx*`, `compress*`; list compress-added tests from `git diff main HEAD --stat -- tests` | DONE | `git diff main HEAD --stat -- tests` = **empty** (no `tests/` file added; compress added unit tests inside `src/sql/explicit_tx.rs`). `~/bench/wt-review-cc/targeted.log`: each of 3 rounds 12+32+34+6+3 = **87 integration tests + 3 lib unit tests passed, 0 failed** |
| G1 | Requirements table | DONE | This table |
| G2 | Do not stop early with open items | DONE | All probes run to completion; remaining gates running |
| G3 | Negative control for every proof, print N | DONE | `ev-negco.log` (injected wrong SQLSTATE detected, N=2 seeds); `ev-wrongdict-negco/` (skip concurrent writer ⇒ 0/4 divergences); `ddl_probe.py` shows 0A000 forms |
| G4 | Speed vs pristine main | NOT APPLICABLE | Review-only task; no statement-path change authored here. The compress and constraints reviews already measured their own deltas (all within ±2 %). |
| G5 | Gates: fmt, clippy, targeted ×3, full ×2 real counts | DONE for my scope | `fmt.log` FMT_RC=0; `clippy.log` CLIPPY_RC=0 (`--all-features --all-targets -- -D warnings`, Finished in 1m09s); targeted ×3: 3 rounds, 90/90 each, 0 failed (`targeted.log`). Full ×2 are the leader's (explicitly excluded by the brief). |
| G6 | Cleanup own PIDs/data | DONE (processes); dirs listed | All own esuyo PIDs stopped, both private PG oracles stopped; build/data dirs remain (file deletion not permitted to reviewers) — see Cleanup |
| G7 | "What I did NOT do" last | DONE | Final section |

## Findings (severity)

### F1 — HIGH: false 23505 from a detached arena id resolved against the live dictionary

`explicit_tx.rs:1635` in `explicit_tx_stage` takes `self.symbol_snapshot()` (live)
and passes it to `tx_dml_validate_unique`, which resolves committed disk rows
through `slice_value_at` → `dict.get(id)`. An in-block UPDATE of a committed
row's SYMBOL key encodes the successor with a **detached arena id**
`base_len + arena_index`. If a concurrent autocommit writer interns a different
symbol into the live dictionary at that same id, the validation reads the
**wrong string** and reports a duplicate that does not exist.

Reproduction (`scripts/review_cc/wrong_dict_probe.py`, N=6, all ports in range):
seed `sym='BASE'` (live id 0); session A `BEGIN; UPDATE sym='ARENA_X'` (arena id
1); session B autocommit `INSERT sym='LIVE_X'` (live id 1); A `INSERT sym='LIVE_X'`.
Result: **ES 23505 / PG 18.7 OK in 6/6 trials**; COMMIT then succeeds (ES) —
a valid statement is rejected. Negative control `--skip-b` (no live interning):
**0/4 divergences**, proving the collision is the cause.
`ev-wrongdict/result.json`, `ev-wrongdict-negco/result.json`.

### F2 — MEDIUM: statement-time duplicate missed; error deferred to COMMIT

Same call site: with no concurrent writer, the detached id is beyond the live
watermark and `slice_value_at` returns `Value::Null`, so the in-block UPDATE's
new key is invisible to the statement-time check. Scenario
`insert-update-key-then-insert` (table with UNIQUE index on SYMBOL, seed
`OLDKEY` + ` OTHER`, A `UPDATE id=1 → UNIQNEW_W`, `INSERT sym=UNIQNEW_W`):
**PG 23505 at the INSERT; ES OK at the INSERT and 23505 at COMMIT**
(`ev-full.log` line 6). This is PG-incorrect error timing: PG rejects the
statement and puts the block in `25P02`, ES stages the row and fails at COMMIT.
The commit-time guard (`:2067`, using `st.dict_snapshot()`) prevents committed
duplicates, so this is a semantics/timing bug, not data loss.

### F3 — MEDIUM: `kill -9` during gated ALTER prebuild leaves an orphan symbol

`alter_probe.py --kill` (N=3 kills at 0.005/0.03/0.12 s into the prebuild):
each ALTER's connection is killed with the leader; a new leader is elected and
the old leader restarts on its data dir. Layouts and `.constraints` catalogs are
identical on all nodes and `verify-data` rc 0×3, **but** dictionaries are
910/910/911: the killed leader retains `KILLNEW_120`, the DEFAULT symbol its
aborted prebuild interned into the live dictionary before the step-down
(`ev-alter-smoke3/result.json`). This is the residual documented in
`docs/compress1.md` round 2 item 4b; it is pre-existing but explicitly in
scope here and can reintroduce the COMPRESS layout-CRC fail-stop on later
writes (the orphan is at the tail, so the next new symbol gets a different id
on that node).

### F4 — LOW / INFO: supported DDL surface (not a regression)

`ddl_probe.py`: `ALTER TABLE … ADD CONSTRAINT … UNIQUE/PRIMARY KEY` returns
`0A000` on this engine (use `CREATE UNIQUE INDEX`); `ADD CONSTRAINT … CHECK`
and `ALTER TABLE … ADD COLUMN … SYMBOL DEFAULT 'brand_new' NOT NULL` work.
`COPY` into a keyed table in a transaction returns `0A000` ("PRIMARY KEY
enforcement does not cover COPY"), so the requested COPY-with-duplicate-new-
symbols case cannot be exercised here; PG gives 23505 on the same input. Both
are pre-existing documented deviations, not caused by the merge.
`ON CONFLICT DO UPDATE SET sym=EXCLUDED.sym` with new symbols did **not** hit
the known `DataCorrupted` bug (single-row case passed; the brief's pre-existing
multi-row bug was not exercised).

## Static analysis: arena ids and the validation path

- `explicit_tx_begin` (`:1137`) freezes `(SharedSymbols, watermark)` as
  `dict_base` and opens `dict_arena` (replicated engines only). Staged symbol
  strings are interned into the arena at staging time (`:1650`) and UPDATE
  replacements at `:3018`. A block's statement snapshot is
  `SymSnapshot::merged(base, watermark, arena)`, where a new symbol gets id
  `base_len + arena_index`; the live dictionary is never touched.
- `explicit_tx_stage` builds a `candidate` of previously staged rows plus this
  statement's rows and validates it **before merging**. Staged INSERT buffers
  hold `ColumnData::SymbolStr` (raw strings), which `keyed::column_data_rows`
  (`keyed.rs:360`) reads as `Value::Text` **without consulting `symbols`**. So
  duplicate-new-symbol-in-a-block and duplicate-of-committed-symbol are
  correctly caught with the live snapshot (both matched PG in `ev-full.log`).
- The wrong-dictionary exposure is the **disk side**: `tx_dml_effective_disk_rows`
  (`explicit_tx.rs:511`) applies the session UPDATE overlay and reads patched
  symbol ids through `slice_value_at`, which resolves them via the `symbols`
  argument. With the live snapshot, a detached id either falls outside the
  live watermark (`Value::Null` ⇒ missed duplicate, F2) or aliases a different
  live symbol (`Value::Text<wrong>` ⇒ false 23505, F1). The commit-time call
  (`:2067`) correctly uses `dict_snapshot().unwrap_or_else(symbol_snapshot)`.
- Fix direction (not applied — reviewer may not edit product source): at
  `:1635` use `st.dict_snapshot().unwrap_or_else(|| self.symbol_snapshot())`,
  matching the commit-time path, and add regression tests for both
  interleavings above. Deeper follow-up for the leader: the detached arena id
  space starts at `base_len`, which is also where the **live** dictionary
  continues for symbols autocommitted after `BEGIN`; a single snapshot cannot
  correctly resolve both staged/patched ids and post-BEGIN committed ids. A
  disjoint arena id space or dual-snapshot resolution should be considered;
  I did not isolate that as a separate reproducible finding here.

## ALTER batch order / atomicity / follower apply / guard order

- `execute_alter` (`exec.rs:9098-9160`) builds `entries = [AlterTable,
  SetTableConstraints]` when enforcement changed, then either
  `rt.propose_blocking(entries)` (Raft, under write gate + pipeline barrier +
  applied-through-log + version recheck + `validate_existing_alter` + gated
  `prebuild`) or `log_and_apply_batch_locked(entries)` (manual twin). Both
  records are in **one batch / one log position**, so follower apply is atomic;
  `fold_proven_rows` treats `SetTableConstraints` as a **no-op** for physical
  rows (`repl/apply.rs:373-374`), and the apply arm (`:1838`) installs
  enforcement from the payload after the AlterTable entry. Confirmed by the
  30-cycle probe: all nodes' `.constraints`, layouts and dicts identical.
- Build errors still abort before anything is logged; the step-down window of
  F3 is the residual, not a half-applied ALTER (constraints catalogs matched).
- Commit-guard order: the merge diff does **not** touch `commit_raft`,
  `commit_txs_group_raft`, `commit_manual` or `commit_standalone`, so
  `docs/design/RAFT-COMMIT-GUARDS.md` (`delete_guard → write_gate → barrier →
  commit_guard`, commit guard dropped before the reply wait) still holds; the
  concurrency probe found no deadlock or double winner (10/10). The **new**
  statement-time validation runs inside `explicit_tx_stage` while holding the
  engine-wide `explicit_txs_lock` (`explicit_tx.rs:1527`), **not** the table
  delete guard; concurrent sessions are serialized there, and the commit-time
  guard still performs the authoritative under-lock check.

## Test / probe inventory (N printed in every log)

| Probe | N | Result | Evidence |
|---|---:|---|---|
| Differential scenarios + 40 seeds vs PG 18.7 | 1120 statements | 3 mismatches, all one scenario (F2); 40/40 seeds matched | `ev-full.log`, `ev-full/result.json` |
| Comparator negative control (injected SQLSTATE) | 2 seeds | injected mismatches detected (RC 0) | `ev-negco.log` |
| Wrong-dictionary false 23505 | 6 trials | 6/6 false 23505 (F1) | `ev-wrongdict/result.json` |
| Wrong-dictionary control (no concurrent writer) | 4 trials | 0/4 divergences | `ev-wrongdict-negco/result.json` |
| ALTER 30 cycles, concurrent writers | 30 cycles / 236 ops | all identical, verify 0×3 | `ev-alter-30b.log` |
| ALTER kill -9 during prebuild | 3 kills | dict divergence 910/910/911 (F3) | `ev-alter-smoke3/result.json` |
| Concurrent same-key inserts | 10 trials | 10/10 one winner, 23505 loser, verify 0×3 | `ev-concur2.log` |
| Targeted tests ×3 | 3 rounds × (87 integration + 3 lib) | all pass, 0 failed | `targeted.log`, `targeted-summary.log` |

## Cleanup

- **Processes:** every esuyo-server started by this review was stopped by its
  own PID (`scripts/review_cc/cleanup.sh`, run on dev-03); `ps` afterwards showed
  none of mine (other workers' processes on dev-03 were untouched). Both private
  PostgreSQL 18.7 oracles were stopped with `pg_ctl -m fast`: dev-03
  `~/bench/wt-review-cc/pgdata` and the temporary dev-02
  `~/bench/wt-review-cc/pgdata` (only used to source/copy the oracle binaries).
- **Remaining directories (not deleted — file-deletion commands are not
  permitted to me; leader may remove):** dev-03 `/dev/shm/review-cc-target`
  (1.2 G build target) and `~/bench/wt-review-cc` (2.4 G, including the copied
  PG tools under `tools/` and cluster data dirs). Test executables were removed
  from the target by `targeted.sh` per MACHINES.md. All evidence logs and
  `result.json` files listed above are kept under `~/bench/wt-review-cc/`.
  Windows temp copies `review-cc-src.tgz` and `pgtools.tgz` remain under
  `C:/Users/miguel/AppData/Local/Temp/opencode/`.
- No commits, branch switches, merges or git-state changes were made. Worktree
  changes are only `docs/review-cc.md` and `scripts/review_cc/*`
  (`git status --short` confirms those two untracked paths).

## What I did NOT do

- Did not build a pristine-`main` (or compress1-only) binary for an A/B
  attribution of F1/F2; attribution to the combination is by code inspection
  (on `main` the staged symbols are live-interned; on compress1 alone there is
  no statement-time check) plus the `--skip-b` control that removes F1.
- Did not run full test suites (the leader is running them on this exact tree,
  explicitly excluded by the brief) and did not measure speed against a pristine
  tarball (review-only; no statement-path change authored here).
- The named `docs/review-compress2.md` does not exist; I used
  `docs/review-compress1.md` plus the round-2 half of `docs/compress1.md`.
- Did not exercise `ALTER TABLE ADD CONSTRAINT UNIQUE/PRIMARY KEY` (unsupported,
  `0A000`; used `CREATE UNIQUE INDEX`) or `COPY` into a keyed table in an
  explicit transaction (unsupported, `0A000`), or the pre-existing multi-row
  `ON CONFLICT DO UPDATE SET sym=EXCLUDED.sym` `DataCorrupted` case.
- Did not isolate the post-`BEGIN` live-id/detached-arena id-space overlap as a
  separate reproducible finding (noted as a follow-up in the static analysis).
- Did not re-run the known `select_stream` timing flake (never appeared in my
  targeted rounds; the leader's full suites cover it).
