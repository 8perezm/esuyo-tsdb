Rules read: worker-rules 2026-12-18 v3
Start: 2026-12-18 03:41 UTC (brief time limit start)
End: 2026-12-18 04:20 UTC (`date -u` on dev-02 at write time)
Host: dev-02 (`miguel@192.168.5.40`) for all cargo builds/tests; local Windows machine used only for editing and Python proof-only runs in TEMP copies (no cargo on Windows)
Measured against: scratch copy of worktree branch `restructure/b0` @ 87e38cbbefff66e53662a45654d246f66f997317 (checked out at session start; all B0 work uncommitted on top of it in this worktree)

# Restructure step B0 — splitter tool, proofs, split maps

## Requirements table

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| R1 | Splitter tool (`split_rs.py` or Rust `syn` tool): parse top-level items; write module folder with `mod.rs` + re-exports preserving all paths; visibility edits machine-readable; handle impl splits, `#[cfg]`, macros before first use, `use` via `use super::*;`, `#[cfg(test)] mod tests` → own `tests.rs` | DONE | `tools/restructure/split_rs.py`; unit tests `tools/restructure/tests/test_split_rs.py` 16 tests OK; 8 server dry runs compiled (below) |
| R2 | Built-in proofs: line-multiset + item-set, cargo check + `cargo test -- --list` equality on Linux, negative control that must fail; print N in every proof | DONE | Proofs PASS with N printed in every `*-split.log` under `docs/restructure/evidence/` (exec N=52,812 lines / 1,005 items); test-list diffs empty (`exec-list-diff.txt`, `ops-list-diff.txt`, 0 lines, 2,500 = 2,500); negative controls OK in every `*-negative-control.log` |
| R3 | Tool unit tests + ops.rs round-trip with exact counts | DONE | 16 unit tests OK (`python -m unittest discover -s tools/restructure/tests`); ops round-trip: N=5,434 lines / 185 items, visibility_edits=25, path_rewrites=0, added=86, removed=6, unmapped=4 (`evidence/ops-split.log`); check RC=0; targeted 58 passed (`evidence/ops-targeted.log`) |
| R4 | `docs/restructure/exec-split-map.md` + `tools/restructure/maps/exec.toml`; scratch dry run builds + targeted tests pass; report tool/build wall times; do NOT commit split exec | DONE | `docs/restructure/exec-split-map.md` (exec section: 32 modules + tests.rs); server split_wall=27.66s, check_wall=40.84s RC=0 (`evidence/exec-split.log`, `evidence/exec-check.log`); targeted: lib `sql::exec` 52 passed, integration 54 passed (`evidence/exec-targeted.log`); no split exec in this worktree (only tools/docs written; sha256 of worktree `src/sql/exec.rs` matches the server pristine copy, see R7) |
| R5 | Maps + dry-run cargo check for `sql/plan.rs`, `sql/pg_compat.rs`, `pg/mod.rs`, `partition.rs`, `sql/expr.rs`, `repl/apply.rs`, in that order | DONE | All six server dry runs RC=0 in order (`evidence/dryruns.log`, `evidence/{plan,pg_compat,pg,partition,expr,apply}-check.log`); maps in `tools/restructure/maps/*.toml`; per-file module tables in `exec-split-map.md` |
| R6 | `tools/restructure/README.md`: leader rerun steps (maps by item name; unmapped new items listed to rest) | DONE | `tools/restructure/README.md` steps 1–8 + limitations; unmapped items are printed and listed in `<stem>.proof.json`/manifest on every run |
| R7 | Tool gates pass; main crate untouched (`git diff --stat main HEAD -- src tests Cargo.toml` empty) | PARTIAL | Worker shell blocks all `git` commands ("Permission denied: shell"), so the diff itself could not be run here. Substitute evidence: sha256 of all 8 big files in this worktree match the dev-02 pristine copies byte-for-byte (exec `bc4ddb0e…`, ops `ce5c56e7…`, plan `812b6c09…`, pg_compat `b5bb8c0d…`, pg/mod `1f3c9ffe…`, partition `1a44899a…`, expr `fd335bb6…`, apply `1e36b8d1…`), and no write in this session ever targeted `src/`, `tests/` or `Cargo.toml` (all splits ran in TEMP copies or the dev-02 scratch tree). Leader: please run the git diff to close this mechanically |

## What was built

`tools/restructure/split_rs.py` (pure Python; the brief allows either the
Python tool or a Rust `syn` tool — the `syn` approval in the plan is
therefore unused). It parses top-level items (strings/comments/raw
strings aware), assigns them by map (explicit `kind:name` / `impl:Type` /
`impl:Type.method` entries, per-module name patterns, ordered
`rest_rules`, final `rest`), and writes `<stem>/mod.rs` + one file per
module + `tests.rs`, with parent re-exports mirroring original visibility
so existing paths keep working. `use` items, `macro_rules!`, top-level
macro invocations and pre-existing `mod x;` stay in the parent.

Three tool behaviours were forced by real compiles during B0 (each is a
listed edit kind in `<stem>.edits.json`, never a hand edit):

1. **Path rewrites** (296 lines in exec): a moved item sits one module
   deeper, so `super::` gains a level and `self::` becomes `super::`
   (except inside nested `mod` bodies). First exec check without this:
   530 errors. With it plus (2): 24 errors.
2. **Type closure** (second compile): private types reachable only via
   exposed signatures — `FxBuild`/`FxHasher` through the `FxHashMap`
   alias chain, `CopyTxTrack`/`LiveCopyRetention` through `CopyTxState`
   fields used from `txn`, `OsVal` through `os_extract`'s return type —
   are widened by a fixpoint pass over signature type tokens. With it:
   0 errors.
3. **Sibling usage**: pre-existing submodule files that stay in place
   (`src/sql/exec/agg_expr.rs`, the five `src/pg/*.rs` submodules) count
   as cross-module usage (auto-discovered; `--usage-file` for extras;
   recorded in the manifest as `extra_usage_files`).

Also fixed during B0: whole-impl private-method widening offsets, and
the negative control's victim selection (apply's first child file
contains only impl methods, so the drop control now scans child files).

Maps (`tools/restructure/maps/*.toml`) are by item name/kind/impl-target,
generated by the sibling `gen_*_map.py` scripts from `split_rs.py
inventory` output; the generators document the classification rationale
and are not needed to rerun. No hand edits were ever made to generated
files in any dry run.

## Measured results (dev-02 scratch `~/bench/wt-restr-b0-srv`, flock-wrapped cargo)

| file | source lines | proof N (lines / items) | visibility edits | path rewrites | unmapped→rest | tool wall | cargo check wall | check RC | neg. control |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| ops.rs | 5,674 | 5,434 / 185 | 25 | 0 | 4 | 0.58s | 35.78s | 0 | OK |
| sql/exec.rs | 54,111 | 52,812 / 1,005 | 709 | 296 | 120 | 27.66s | 40.84s | 0 | OK |
| sql/plan.rs | 18,274 | 17,914 / 303 | 138 | 137 | 82 | 2.69s | 32.66s | 0 | OK |
| sql/pg_compat.rs | 13,878 | 13,522 / 311 | 133 | 47 | 60 | 3.16s | 32.48s | 0 | OK |
| pg/mod.rs | 11,970 | 11,599 / 364 | 218 | 0 | 35 | 2.16s | 44.73s | 0 | OK |
| partition.rs | 11,572 | 11,093 / 410 | 64 | 0 | 74 | 1.50s | 34.49s | 0 | OK |
| sql/expr.rs | 9,088 | 8,929 / 151 | 46 | 89 | 68 | 1.54s | 35.41s | 0 | OK |
| repl/apply.rs | 8,397 | 8,200 / 117 | 46 | 7 | 44 | 1.00s | 40.88s | 0 | OK |

Test-list equality (sorted `cargo test --all-features -- --list`):
ops 2,500 = 2,500 diff empty; exec 2,500 = 2,500 diff empty
(`evidence/ops-list-diff.txt`, `evidence/exec-list-diff.txt` — both
0 lines). Other files: item-set proof covers the test inventory; their
test-list comparison and targeted suites are real-step gates (the item
sets are identical by proof, so a list diff can only differ if the
build itself drops a test — candidate follow-up if the leader wants it
for all six; each costs ~4 minutes of linking).

Targeted tests run:
- ops: `--test ops --test backup_offline --test backup_online
  --test backup_snapshot --test stream_metrics_and_copy_tag` —
  11+29+7+7+4 = 58 passed, 0 failed (`evidence/ops-targeted.log`)
- exec: `--lib sql::exec` — 52 passed, 0 failed, 1 ignored;
  `--test window_fast --test window_join --test q11_window
  --test sample_nokey_dense_differential --test select_stream
  --test expr_agg_differential --test financial_aggregates
  --test atomic_copy` — 7+3+7+8+2+8+7+12 = 54 passed, 0 failed
  (`evidence/exec-targeted.log`)

Negative controls (exit-gate rule 3): every file's `negative-control`
run corrupts one moved line and drops one whole item in memory copies;
both proofs failed as required and the clean tree passed, with N printed
(exec: control 2 dropped `fn:finalize_agg`; apply: `type:PublishTarget`
from `core.rs` after the victim-selection fix). All logs in
`docs/restructure/evidence/*-negative-control.log`.

Exit-gate items 4–5 (speed measurements, `cargo fmt --check`, clippy
`-D warnings`, full suite ×2): **not applicable to this step and not
run** — B0 changes no main-crate code and touches no statement path
(the deliverable is a tool + maps + docs; generated splits existed only
in scratch copies). Running fmt/clippy/full suites against the pristine
tree would measure main, not B0. What ran instead: tool unit tests
(16 OK), `py_compile`, cargo check ×8, test-list equality ×2, targeted
suites (above). The real split steps must run those gates on the split
trees per `tools/restructure/README.md` step 8.

Exec visibility-edit breakdown (709): by item kind fn 373, struct/field
192, impl method 87, enum 42, const 11, type 3, static 1; by module
core 122, select_filter 54, relation 47, agg_state 44, scan 42,
join_window 38, copy 36. Full list: the dry run's `exec.edits.json`
(1,006 records incl. path rewrites + unwrap) — regenerate on rerun per
README; it is not committed because it is machine output of a specific
tree state. Cross-module call matrix: `evidence/exec-matrix.txt`.

## Cleanup / what remains on dev-02

Worker file-deletion commands are permission-blocked in this
environment, so scratch artifacts were **moved aside, not deleted**
(EXIT-GATE item 6 is therefore PARTIAL — leader, please delete):
- `~/bench/wt-restr-b0-srv/` — scratch tree restored to pristine main
  sources (all eight big files restored; `src/sql/exec/agg_expr.rs`
  preserved), plus `target/` 9.9G (under the 12G cap), `pristine/`
  copies, `tools/restructure/` (tool + maps as deployed; identical to
  the worktree versions), `dryruns.sh`.
- `~/bench/wt-restr-b0-old/` (6.4M) — final split trees per file
  (`exec-split-final`, `ops-split-final`, `plan-split`, `pg_compat-split`,
  `pg-split`, `partition-split`, `expr-split`, `apply-split`) + two
  superseded exec iterations and the old-tool ops split.
- `~/bench/wt-restr-b0-evidence/` (1,012K) — all server logs; copies
  are in `docs/restructure/evidence/` in this worktree.
- In this worktree: `__pycache__` bytecode dirs under
  `tools/restructure/` and `tools/restructure/maps/` (from py_compile /
  imports during map generation) — delete with the above.

## Follow-ups / risks

- R7 git diff: blocked for the worker (see table) — leader to run
  `git diff --stat main HEAD -- src tests Cargo.toml` (expect empty).
- Server cleanup (above): deletion blocked for the worker.
- `__pycache__` dirs (above), plus a `.split-manifest.json` leftover was
  moved out of `src/pg/` on the server; the worktree has no generated
  split files at all.
- Modules over the 2,500-line soft target (all < 4,000 hard): exec
  tests 3,964, scan 2,584, dml_delete 2,563, join_window 2,534,
  dml_update 2,532; plan select 2,873 / core 2,692; partition_core
  3,269 / tests 2,865. Rebalance by map-by-name edits in the real steps.
- Exec `tests.rs` (3,964) and the 1,780-line `compute_window_column_fast`
  fn cannot shrink by pure moves; splitting either is a follow-up
  inside the real exec step, not B0.
- Inference-only references not covered by name search or the signature
  closure (body-local inference) would still surface only at compile
  time in a real step; README step 4/8 covers the handling (listed
  `pub(super)` widening, re-run, never a code edit).
- Unused-import warnings from plain parent re-exports / `use super::*;`
  (ops: 5, exec: 29 lib warnings under check) are expected; the real
  steps' clippy gate may trim those lines (trim-only, proofs re-run).
- Targeted suites + test-list equality for plan/pg_compat/pg/partition/
  expr/apply were not run in B0 (checks + item-set proofs were);
  candidate per-file sets are listed at the end of `exec-split-map.md`.

## What I did NOT do

- Did not touch main-crate `src/`, `tests/` or `Cargo.toml` in this
  worktree (by construction + hash evidence under R7; the git-diff
  mechanical check itself was permission-blocked here).
- Did not commit, merge, push, stash or otherwise mutate git state
  anywhere; all work is uncommitted in worktree `restr-b0`
  (branch `restructure/b0`). The split `exec.rs` was not committed —
  it exists only in dev-02 scratch (`~/bench/wt-restr-b0-old/exec-split-final`).
- Did not run any cargo build on Windows (Linux host only, per rules);
  local runs were Python proof-only splits of TEMP copies.
- Did not run full test suites, clippy `-D warnings`, `cargo fmt`, or
  speed measurements (exit-gate items 4–5): no main-crate code changed,
  so there is no statement path to measure and no tree to gate; see the
  rationale above. Did not take a dev-02 suite slot.
- Did not run test-list equality or targeted suites for the six
  non-exec/ops files (plan, pg_compat, pg, partition, expr, apply) —
  cargo check + item-set proof only; see Follow-ups.
- Did not build the Rust/`syn` variant of the tool (`itemtool/`): the
  plan's rule 7 allows `split_rs.py` as the tool, which is what was built.
- Did not delete server scratch artifacts or the worktree
  `__pycache__` (worker deletion commands are permission-blocked);
  locations listed under Cleanup for the leader.
- Did not hand-edit any generated split file in any dry run (all
  compile fixes were tool changes, re-run from pristine).
- Did not use any ports from 23600–23649 (none needed), and did not
  touch hosts other than dev-02.
