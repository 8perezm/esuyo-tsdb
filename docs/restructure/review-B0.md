Rules read: worker-rules 2026-12-18 v3
Start: 2026-12-18 04:30:25 UTC (`date -u`)
End: 2026-12-18 05:56 UTC (`date -u` on the laptop at write time)
Hosts used: local Windows worktree (Python proof-only, no cargo); dev-02 `miguel@192.168.5.40` (all cargo checks/doc/list/clippy, scratch trees); laptop `agent@192.168.5.56` (release builds + speed A/B).
Measured against: `~/bench/pristine-main-87e38cb.tgz` on the laptop; dev-02 scratch copies of worktree `review-b0` (branch `review/b0`, tool merged, `src/` untouched). Author's exec map `tools/restructure/maps/exec.toml`, `module_path=crate::sql::exec`.

# Independent review of the restructure splitter (step B0) — reviewer Ember, model Hy4 (high)

## Requirements table

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| R1 | Read plan rules 6/7, tool README, B0 report first | DONE | this report's setup; `docs/RESTRUCTURE-PLAN.md` 31-48, `tools/restructure/README.md`, `docs/restructure/B0-report.md` |
| R2 | Read essentially all of `split_rs.py` with the listed parser questions | DONE | 1,845 lines read; findings F4/F5 below |
| R3 | Identity round-trip on every `*.rs` in `src/`, `tests/`, `examples/`; report N and every difference | DONE | `tools/review-harness/review-b0/evidence/identity-roundtrip.json`: **N=306**, rebuild byte-exact failures 0, identity proof failures 6, distinct crashing files 9 (7 `parse:`, 2 `split:`) |
| R4 | Mutation testing (a)-(j); for each, which proof caught it or NOT CAUGHT; HIGH finding with exact reproducer | DONE | `evidence/mutation-proofs-ops.json`, `evidence/mutation-proofs-synthetic.json`, `evidence/remote/verify-results.json` (minicase M0-M4), `evidence/remote/minicases-driver4.log`; 12 mutations attempted |
| R5 | Feature combinations from Cargo.toml/CI/Dockerfile; `cargo check --all-targets` per combo on a split `exec.rs`; report a split that compiles all-features but not another combo | DONE | `evidence/remote/checks-driver.log` (7 combos rc=0); `evidence/remote/nd_lib_split.log`, `nd_lib_pristine2.log` (both fail identically, pre-existing) |
| R6 | `cargo doc --no-deps --document-private-items`, doctest, public-path before/after identical, `cargo test -- --list` equality, clippy `-D warnings` | DONE | `evidence/remote/{split,pristine}_doc.log`, `split_pub-paths.txt`/`pristine_pub-paths.txt` (**528 = 528, diff empty**), `split_doctest.log` (2 passed), `split-tests.txt`/`pristine-tests.txt` (**2,500 = 2,500, diff empty**), `split_clippy.log` (**29 unused-import errors**) |
| R7 | Visibility edits: behaviour/public API change, glob clash, `tests/*.rs` still compile | DONE | public-path diff empty (R6); `cargo check --all-targets` rc=0 and 2,500 test list from split tree; 709 visibility edits are private→`pub(super)`/`pub(in …)` only, never plain `pub` |
| R8 | Performance neutrality, 7 alternations, ≥5 s, quiet, main/main control, binary sizes | PARTIAL | `evidence/perf/speed-driver2.log`, `evidence/perf/speed/*.json`: 7 alternations + 7-run control for 4 shapes, all runs 5.5 s; raw deltas −0.51% / −0.09% / +0.20% / −2.36% (none > +2%), but control drift 38.9% and start load 4.21 (>2) make the ±2% claim **unproven** — see Step 5 |
| R9 | Readiness: follow README exactly on fresh main HEAD, time it, changed-file behaviour, merge/history considerations | DONE | `evidence/remote/ready-split.log`: split_wall 26.74 s, proofs PASS N=52,812/1,005; `readiness-driver.log`: check 72.45 s rc=0, list 2,500; `change-split.log`: N=52,813/1,006, unmapped 120→121, new items not dropped; README/manifest mismatch found (F8) |
| R10 | Tool unit tests; code review for crashes; plan rule-6 negative control by reviewer | DONE | 16 tests OK locally in 2.586 s; 9 identity crashes (F4); `evidence/remote/exec-negative-control.log` (both corruptions FAIL as required, N=52,812/1,005) |
| R11 | GO/NO-GO, findings ranked, exact reproducer per NOT CAUGHT | DONE | this report |
| E1 | Requirements table at top | DONE | above |
| E2 | Do not stop early with >20 min left | DONE | all items attempted; R8 partial only for machine-contention reasons |
| E3 | Negative control for every proof, N printed | DONE | line/item negative control N=52,812/1,005; feature-check negative control (`cargo check --lib --no-default-features` fails, R5); mutation controls N=12 |
| E4 | Speed table, control, +2% rule | PARTIAL | table in Step 5; control drift 38.9% violates the precision precondition, so no +2% finding can be asserted either way |
| E5 | Gates fmt/clippy/targeted×3/full suite×2 | PARTIAL | clippy run (fails, 29); this review changes no product source, so no product gates are owed; no full suite taken (reviewer, disjoint files) |
| E6 | Cleanup, stop own PIDs, list remains | PARTIAL | worker deletion commands blocked; all scratch locations listed in "What I did NOT do" |
| E7 | Last section "What I did NOT do" | DONE | final section |

## Verdict: **NO-GO** for using the tool on the real files as-is.

Reason: a semantically wrong split can pass **all four** of the tool's proofs (line-multiset, item-set, `cargo check`, `cargo test -- --list`) **and** a passing full unit-test run. Exact reproducer `M4` below. This is a HIGH finding: the belt-and-braces proof chain the whole 200k-line restructure rests on is not sufficient. A second HIGH finding: moving one `#[cfg(feature=…)]` line to a different item passes both built-in proofs and the author's `--all-features` check and is detected only by a build with the feature actually off (which CI's own `--all-targets` command masks through feature unification).

## Findings (ranked)

### F1 — HIGH: a semantically wrong split passes every proof, including a green test suite
The proofs are a **line multiset** (`verify_texts`) and an **item set** whose key for impl methods is `f"{impl_target}.{method_name}"` with `impl_target` = the *last path segment, generics stripped* (`item_keys`, `_last_segment_ident`). Consequences:
- line order and file placement are invisible (a `Counter` comparison);
- `impl Foo<u32>::val` and `impl Foo<i64>::val` are the **same item key** `Foo.val`.

Exact reproducer (`tools/review-harness/review-b0/minicase/`, evidence `evidence/remote/cases3/case_M4_peek_swap_untested/`, logs `mini-case_M4_peek_swap_untested-*.log`):
1. Source has `impl Bar<u8> { pub fn peek(&self)->u32 { 7 } }` and `impl Bar<i8> { pub fn peek(&self)->u32 { 8 } }`, no test references either.
2. Split with the shown map; then swap the two `pub fn peek` **lines** in `src/impls.rs`. `Bar<u8>::peek` now returns 8, `Bar<i8>::peek` returns 7.
3. `split_rs.py verify`: **LINE-MULTISET PASS N=31 lines / 41 after**, **ITEM-SET PASS N=16 / 16** (`rc=0`).
4. `cargo check --all-features` **rc=0**; `cargo check` (default) **rc=0**; `cargo test -- --list` **3 tests**, identical to pristine; `cargo test --all-features` **3 passed, 0 failed**.
Every proof is green; the behaviour is wrong. With the same reproducer but adding tests that assert the two values (case M3), the behaviour change is caught **only by the test run** (`mini-case_M3_method_swap-test.log`: `val_u32`/`val_i64` FAILED, 2 failed), **not** by line-multiset, item-set, `cargo check`, or test-list equality. On a 54k-line file nobody reads moved code line by line, and a wrong map or tool bug of this shape is undetectable by the proposed proof chain.

Fix direction: include the *enclosing impl head* (full generics/target, not last segment) and the *module path/file* in the item-set key, and compare ordered line sequences per item (not a global multiset), or at minimum require a full behavioural suite after every split. Neither is present today.

### F2 — HIGH: a `#[cfg]` attribute can be re-attached to a different item; only a build with the feature OFF catches it
Case M1 (`evidence/remote/cases3/case_M1_cfg_move/`, `mini-case_M1_cfg_move-default.log`):
- Split is correct; then move the single line `#[cfg(feature = "f1")]` from `gated()` to `plain()` in the child file. The line is *re-added*, so the multiset does not change.
- `verify`: **LINE-MULTISET PASS N=24 / 33**, **ITEM-SET PASS N=13 / 13** (`rc=0`).
- `cargo check --all-features`: **rc=0** (feature on: both items exist; the author's only compile proof passes).
- `cargo test -- --list`: **3 tests**, identical.
- `cargo check` with default features (f1 off): **rc=101**, `error[E0432]: unresolved import 'self::api::plain'` — the parent re-export created at split time is now unconditional.
Local output mutation `C-move-cfg` on the real `ops.rs` split also passes both built-in proofs (line_extra=0, item_extra=0 in `mutation-proofs-ops.json`). The author checked only `--all-features --all-targets`; this mutation is invisible there. The CI's `--no-default-features --all-targets` check is also ineffective for this purpose (F3).

Fix direction: prove each `#[cfg(...)]` attribute stays attached to the same item (include attributes in the item-set key, or compare attribute→item mapping explicitly); add a build with every feature off **without** `--all-targets`.

### F3 — MEDIUM: the CI/author `--no-default-features --all-targets` check is a no-op on this crate
All seven feature combinations returned rc=0 on the split tree (`checks-driver.log`), but the logs for `default`, `nodefault`, `nd_server`, `nd_server_fault` are byte-identical (md5 `a7e10dac…`) and each reports "Finished in 0.09s". Reason: the self dev-dependency `esuyo-tsdb = { path = ".", features = ["fault-inject"] }` in `Cargo.toml` keeps default features unified for `--all-targets`, so `--no-default-features` has no effect. A build that *can* fail — `cargo check --no-default-features --lib` — fails on both the split tree **and** pristine main with the same pre-existing `error[E0433]: cannot find 'rng' in the crate root` at `src/sql/roles.rs:1488` (`nd_lib_split.log`, `nd_lib_pristine2.log`). So this is not caused by the split, but the feature-dependent compile proof the brief asks for does not currently exist in a usable form. Fix direction: fix the pre-existing `roles.rs` gating and add a `--lib` no-default check to the CI/split gates.

### F4 — MEDIUM: the tool crashes (`IndexError`) on 9 real `.rs` files in this tree
`clean_segment()` is called on a 600-character *slice* (`_first_keyword`, `_make_item`). `_skip_string`/`_skip_raw_string` can return an index **past the end of that slice** (an unterminated string ending in `\`, or a raw-string closer straddling the slice boundary); `for k in range(i, skipped): seg[k]` then raises `IndexError: string index out of range`. Observed on `src/sql/constraints.rs` (line ~244), `src/sql/keyed.rs`, `tests/catalog_meta.rs` (line ~268), `tests/json_agg.rs`, `tests/phase3.rs`, `tests/sql_window_ext.rs`, `tests/symresult.rs` (parse stage) and `tests/hostile_fuzz.rs`, `tests/ops.rs` (split stage) — exact rows in `identity-roundtrip.json`. `cmd_split`/`inventory` do not catch `IndexError` (only `ParseError`, `ValueError`, `KeyError`), so the tool dies with a traceback. None of the eight intended big files triggers it today, but adding one such line to a target file on the real day aborts an unattended run. Fix direction: clamp skip indices to `len(seg)` and catch `IndexError` in `main()`.

### F5 — MEDIUM: trailing comments on the same line as a `;`/`}` item break the line-multiset proof (tool refuses the split)
`_item_end` returns at the top-level `;` (const/static/use/type) or `}` *before* a same-line `// comment`; the comment becomes the next chunk's leading trivia and `join_pieces` inserts a newline, splitting one source line into two. Identity proof then fails with e.g. `missing 'const DAY0_SECS: i64 = 1767225600; // 2026-01-01T00:00:00Z'` and `extra 'const …;'` + `' // 2026-…'` (`diagnose.py` output; `examples/bench_1b.rs`, `examples/wj_bench.rs`, `tests/ts_reference.rs`, `tests/window_join.rs`). The same effect occurs with `} // trailing comment`. **This is caught** (non-zero exit, proofs FAIL), so it is a robustness/loud-failure limitation, not a silent bypass. Multiple items on one line (`struct A; struct B;`, `#[test] fn t() {}` in one line) fail the same way.

### F6 — MEDIUM: `clippy -D warnings` fails on the split tree (29 unused-import errors)
`split_clippy.log`: 29 `error: unused import: 'self::<module>::<name>'` in `src/sql/exec/mod.rs` (e.g. `self::window::WindowIdentityKey`, `self::copy::CopyTxTrack`, `self::core::FxBuild/FxHasher/OsVal`, `self::dml_delete::DELETE_RETURNING_MAX_ROWS`, …), from plain parent re-exports of items that are only used inside their own module. The tool does **not** trim them; README step 8 says the leader may delete those lines "only, re-run proofs" — a manual post-processing step that is itself a move of lines out of the re-export set and is not mechanically re-proved as a designed edit. This is an accepted-warning class only if the tool cleans it; today it fails the gate.

### F7 — LOW: README step 4 points at the wrong file for `unmapped`
README line 78 says "Read `unmapped` in `src/sql/exec.proof.json`", but that file's keys are only `pass`, `line_multiset`, `item_set` (checked on `wt-review-b0-change`). The unmapped list lives in the hidden `.split-manifest.json`; stdout prints only `unmapped items -> rest: 121`. Also, a *renamed* mapped item can be silently re-captured by a `name_prefixes`/`name_suffixes` rule and land in a family module without appearing in `unmapped` (in the changed-file test, `finalize_agg_renamed` was not listed as unmapped). The tool never drops items (proof N=52,813→52,813, unmapped 120→121; both new names present in output), which is good.

### F8 — informational: parser constructs that are handled correctly
On the synthetic edge-case source (`evidence/edge-cases.json`; 12 items, including `r#"…{ // … }"#`, nested `/* /* */ */`, `'{'`, `'}'`, `'\''`, `b'}'`, lifetimes `<'a>`, `macro_rules!` with nested braces, `#[doc = "a ] bracket"]`, `#[cfg_attr(...)]`, `unsafe impl Send`, `impl Tr for X where Self: Sized`, `pub const fn`, `#[cfg(test)] mod tests`) every item was classified with the expected kind/name/impl target/trait, `#[cfg(test)] mod tests` was extracted to `tests.rs`, and comments/strings were left intact. The parse failure in that synthetic run was the F5 trailing-comment case only. `#[cfg]`, `#[cfg_attr]`, `extern`, doc/`//!` and inner `#![...]` handling were exercised by the 306-file run.

## Step 2 — mutation ledger (which proof caught what)

| # | mutation | built-in line-multiset | built-in item-set | cargo check (all/default) | test-list | behaviour / full suite | verdict |
|---|---|---|---|---|---|---|---|
| C0 | unmutated `ops.rs` split | PASS | PASS | — | — | — | control |
| (c) | duplicate a `fn` in another child | **FAIL** | **FAIL** | — | — | — | caught |
| (e) | `pub(super)` → `pub` (output only) | **FAIL** | pass | — | — | public API unchanged (no plain-`pub` widening) | caught by line proof |
| (i) | drop `#[derive]`/`#[inline]`/`#[must_use]` line | **FAIL** | pass | — | — | — | caught |
| (b) | drop `#[cfg(...)]` line | **FAIL** | pass | — | — | — | caught |
| (b) | **move** `#[cfg(...)]` to a different item (line re-added) | **pass** | **pass** | all-features PASS / default **FAIL** | same | — | **NOT CAUGHT by built-in proofs** (F2) |
| (g) | swap two `static` lines | **pass** | **pass** | compiles | — | order-only in this case | NOT CAUGHT by built-in proofs |
| (a) | swap two `macro_rules!` definition lines | **pass** | **pass** | PASS / PASS (tool hoists all macros into parent before every `mod`, so no call site lies between them) | same | no semantic change in this architecture | NOT CAUGHT, but not semantically wrong here |
| (j) | drop `#[cfg(test)]` from the tests wrapper | **FAIL** | pass | — | — | — | caught (drop only; re-adding the line elsewhere would pass — same gap as F2) |
| M3 | swap bodies of same-named methods in different generics (tested) | **pass** | **pass** | PASS / PASS | same | **FAIL**: 2 tests fail | **NOT CAUGHT by any of the four proofs** |
| M4 | same swap, methods with no tests | **pass** | **pass** | PASS / PASS | same | **PASS** — wrong behaviour, all green | **HIGH — NOT CAUGHT AT ALL** (F1) |
| (f) | delete a `use` / glob-shadow a name | — | — | — | — | — | **not demonstrated**: the tool never deletes a `use` (all stay in parent; every child gets `use super::*`), so no output-only mutation of this kind is simultaneously resolvable and semantically different; no valid original file contains the conflicting bindings. NOT TESTED as a standalone case. |
| (h) | move `impl Trait for X` where another same-named trait is in scope | — | — | — | — | — | **not demonstrated** for the same reason (all `use` items stay in the parent and are inherited); no standalone case run. |

N = 12 output mutations actually executed (6 local on the real `ops.rs` split, 2 synthetic, 4 compiled minicases), plus 2 built-in negative controls and 306 identity files.

## Step 3 — feature / doc / test-list / clippy evidence

| check | result |
|---|---|
| `cargo check --all-features --all-targets` (split) | rc=0, 31 warnings, 54.71 s |
| `cargo check --all-targets` (default) | rc=0 |
| `cargo check --no-default-features --all-targets` (CI) | rc=0 (no-op — F3) |
| `--no-default-features` + `server` / `pg-client` / `fault-inject` / `server,fault-inject` | all rc=0 (same logs) |
| `cargo check --no-default-features --lib` | rc=101 on split **and** pristine, identical pre-existing `roles.rs:1488` error |
| `cargo doc --no-deps --document-private-items --all-features` | split rc=0, pristine rc=0; private-item paths differ by design (new module names) |
| `cargo doc --no-deps --all-features` (public API) | **528 paths split = 528 pristine, diff empty** |
| `cargo test --all-features --doc` | 2 passed, 0 failed |
| `cargo test --all-features -- --list` | **2,500 = 2,500, diff empty** |
| `cargo clippy --all-features --all-targets -- -D warnings` | **rc=101, 29 unused-import errors** (F6) |

## Step 5 — performance (laptop, release, same tarball)

Both trees were extracted from `~/bench/pristine-main-87e38cb.tgz`; the split tree got the author's exec map applied (`LINE-MULTISET PASS`, `ITEM-SET PASS`). Builds were flock-wrapped, `CARGO_TARGET_DIR=/dev/shm/review-b0-target`. Pristine 43,753,176 bytes (build 1,196.98 s under contention), split 43,558,168 bytes (build 138.79 s warm): **−195,008 bytes / −0.45%**, no size regression.

Harness `tools/review-harness/review-b0/speed_ab.py` + `remote_speed.sh`: one shape per invocation, data in `/dev/shm/review-b0-run/`, ports 23750-23799, `--auth trust --wal-sync batch`, each timed phase loops until ≥5 s (all measured 5.5 s). 7 alternations split/main/split/…, plus a 7-run main/main control.

| shape | split median (rows/s) | main median (rows/s) | raw delta | control-adjusted |
|---|---:|---:|---:|---:|
| single INSERT | 10,438.6 | 10,492.5 | −0.51% | n/a (control invalid) |
| COPY (200k blocks, repeated) | 100,310.7 | 100,405.4 | −0.09% | n/a |
| point SELECT simple | 1,090.1 | 1,087.9 | +0.20% | n/a |
| full-scan aggregate | 161.1 | 165.0 | −2.36% (split faster) | n/a |

**No workload shows a +2% regression**, but this A/B cannot *prove* neutrality: load at start was **4.21** (rule requires <2), a competing worker's release build was running during the early alternations, and the main/main control median was 14,573 rows/s versus 10,492 rows/s for the main alternations of the same shape — a **38.9% control drift**. The last split run (`s-insert1-7` = 14,165 rows/s) jumps to the control level once the machine quiets, confirming the drift is environmental, not a binary difference. A clean 7-alternation rerun on a quiet laptop is required before asserting the +2% gate. I attempted one: after waiting one blocking 9-minute interval for a competing worker's release build to finish (it did, at 05:55 UTC; sha256 of its binary matches the leader's pristine tarball build), the 1-minute load was still **3.43**, above the required `<2`, so I did not start a second A/B rather than produce another invalid control. Shapes not run: multi-row INSERT, executemany, point SELECT extended, SAMPLE BY, ASOF JOIN (time budget; no result claimed).

## Step 6 — readiness

Following `tools/restructure/README.md` literally on a fresh copy of pristine main (dev-02):
1. `inventory` — 823 top-level items / 993 rows (README step 2).
2. `split` — **26.74 s**; proofs PASS, N=52,812 lines / 1,005 items; 120 unmapped.
3. `negative-control` — both corruptions FAILED as required; clean tree PASS.
4. `cargo check --all-features --all-targets` — **72.45 s**, rc=0; `cargo test -- --list` — 2,500 tests.
Total observed README steps 3-6 ≈ 100 s on a warm dev-02 (excluding queue time). The run is unattended-capable *provided* the input file contains none of the F4/F5 patterns.

Changed-file test (fresh tree, appended `b0_review_new_item`, renamed `finalize_agg`):
- Inventory 823 → 824 items; split proof PASS, N=52,813 / 1,006; unmapped 120 → 121.
- Both new names are present in the generated `src/sql/exec/*.rs`; **nothing was dropped**. The new exact-name item appears in the manifest's `unmapped` list; the renamed item was silently captured by a name pattern (F7).

Merge/history: the tool deletes `exec.rs` and writes 32 new child files plus a new `mod.rs`; it does not run `git mv`. Plan rule 2 requires the move to be a separate commit from the visibility edits; README step 7 asks the leader to split the single generated output into commits (a) move and (b) edits by hand. `git log --follow` usefulness depends on git rename similarity across the 32 children, which this reviewer could not verify (git commands are permission-blocked here). This is an untested readiness gap, not a claim of breakage.

## Follow-ups / risks

1. Fix F1 before any real split: enrich the item-set key and add a per-item ordered line comparison, or make the full behavioural suite a mandatory gate (not just `--list`).
2. Fix F2: attributes part of the item-set key; add a real feature-off build.
3. Fix F3 (pre-existing `roles.rs` gating) so `--lib --no-default-features` is a usable gate.
4. Clamp the 600-char slice overshoot (F4) and catch `IndexError`.
5. Decide the trailing-comment policy (F5); README must state that such files cannot be split.
6. Trim the 29 unused parent re-export imports in the tool (F6), or automate README step 8's manual trim and re-prove it.
7. Correct README step 4's `unmapped` path (F7).
8. Machine cleanup is blocked for this worker; see below.

## What I did NOT do

- Did not edit product source, the tool, or any other worker's files; all tool runs were on scratch copies/temp dirs on dev-02, laptop, or local TEMP. Scripts/evidence are only under `tools/review-harness/review-b0/` and this report under `docs/restructure/`.
- Did not commit, merge, rebase, switch branches, push, stash, or run any git state command (permission-blocked). Did not verify git-rename/blame behaviour (see Step 6).
- Did not run any cargo/rustc command on Windows; all builds/tests on dev-02/laptop only, flock-wrapped with the standard environment line.
- Did not take a dev-02 full-suite slot and did not run a full 2,500-test suite on the split tree (this review changes no product source; the minicase suites are the behavioural oracles for the mutation cases).
- Did not run mutations (f) and (h) as standalone compiled cases (no resolvable semantically-different output-only mutation could be constructed, as explained in the ledger).
- Worker deletion commands are permission-blocked, so nothing was deleted. Remaining scratch, to be removed by the leader: on dev-02 `~/bench/wt-review-b0-srv/` (~11 G target), `~/bench/wt-review-b0-pristine/`, `~/bench/wt-review-b0-pristine2/` (~11 G target), `~/bench/wt-review-b0-ready/`, `~/bench/wt-review-b0-change/`, `~/bench/review-b0-evidence/`; on laptop `~/bench/review-b0/perf/` (trees, binaries, `/dev/shm/review-b0-target` ~8 GB, `/dev/shm/review-b0-run/` speed data); locally `__pycache__` dirs under `tools/restructure/` and `tools/review-harness/review-b0/`. No ports outside 23750-23799 were used. Verified at 05:56 UTC that none of my processes remain on either host.
