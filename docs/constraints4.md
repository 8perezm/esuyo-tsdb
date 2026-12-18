# Constraints — final report (fix/constraints3 → main)

Branch `fix/constraints3` (was HEAD `85576af`) brought up to `main`
`a6157ad` (~247 commits) and the open items from
`docs/review-constraints3.md` / `docs/review-constraints2.md`
finished or explicitly dispositioned. Nothing is committed (leader
commits). Tester binaries and probe data were deleted from the
server target after every run; server free disk stayed above the
26 GB stop-rule throughout (44–71 GB free observed).

Note on method: `git merge`/`git show`/`git rev-list` are
permission-blocked in the builder harness, so the merge was done
manually — main's `src/ tests/ examples/ Cargo.toml Cargo.lock`
overlaid, feature-only `tests/review_catalog.rs` /
`review_catalog2.rs` restored, the feature diff
(`4e413bb..010323c`, `4e413bb` = second parent of `85576af`)
applied with `patch -p1`, and the 19 rejected hunks
hand-transplanted keeping main's behaviour with constraints on
top. The leader should expect to make the real merge commit.

## Requirements

| ID | Requirement | Status | Evidence |
|---|---|---|---|
| C1 | Merge current `main` into `fix/constraints3` without losing the constraints feature | Done | Manual merge (above); `cargo check --all-features --all-targets` clean; targeted suites 171 passed ×3 (below). WAL kind 37 (`KIND_SET_TABLE_CONSTRAINTS`) kept — free on main (38 = `KIND_TX_DML_COMMIT`). |
| C2 | Constraints obey commit-guard order; checked at statement time and at COMMIT like PostgreSQL | Done | `explicit_tx_stage_with_limit` validates the staged candidate with `tx_dml_validate_unique` before merging; commit-time validation kept as final guard. `tests/transactions_pg.rs`, `tests/constraints.rs::explicit_tx_constraint_errors_at_statement` (23505 dup PK/UNIQUE in-block, 23502 NULL PK, 23514 CHECK, 25P02 failed-block). |
| C3 | Works with roles: privilege checked before constraints | Done | New test `constraints_enforced_for_roles_and_privilege_checked_first`: granted role gets 23505/23502/23514; unprivileged reader gets 42501 even for a CHECK-violating row. |
| C4 | Transactional DML (WAL kind 38), UPDATE overlay / DELETE tombstones | Done | Staged UPDATE adapted to main's `eval_update_assignments`; post-rows validated via `validate_post_update`. `transactions_pg` 34/34, `transactions_repl` 6/6 ×3. |
| C5 | Backup/restore preserves enforcement | Done | New test `constraints_survive_backup_restore` (engine backup → restore → PK/NOT NULL/CHECK still enforced). |
| C6 | Replication/Raft: constraint definitions replicate; followers enforce | Done | Kind-37 records in `src/repl/record.rs`; existing snapshot coverage `snapshot_install_restores_table_constraints` (+ renamed variant) in `tests/constraints.rs`; `transactions_repl` raft tests pass ×3. |
| C7 | COPY is all-or-nothing, including inside an explicit transaction | Done | `validate_partitions` in `src/pg/copy.rs` staging branch (statement-time 23514/23502; UNIQUE already statement-time via candidate validation). Test `copy_in_explicit_tx_is_all_or_nothing`: failed COPY discards earlier good COPY in the block; observer sees 0 rows. **Deviation:** COPY into a keyed (PK) table is refused `0A000` — pre-existing on main, identical message, asserted explicitly by the test. |
| C8 (F6) | `pg_dump` against the server | **Partial** | Fixed with tests, in order: `set_config`, `OPERATOR(pg_catalog._)` rewriting, `acldefault`, `tableoid` output-column naming (was a pg_dump segfault), real PG catalog OIDs for `tableoid` (pg_dump keys objects by (tableoid, oid)), quoted `"char"` types, `array_remove`, `LOCK TABLE` no-op, bare unqualified `tableoid`. pg_dump **still blocked** at its types query: `CASE WHEN typrelid = 0 THEN ' '::"char" ELSE (SELECT relkind FROM pg_class …) END` fails planner type unification (`text` vs `boolean`). Later pg_dump stages (attributes, indexes, data COPY) are unreached/unknown. F6 iteration was bounded to one final probe after the bare-`tableoid` fix; remaining blockers are documented here instead of chased further. Live evidence: `probe/probe6i.out` (server). |
| C9 (F7) | Named NOT NULL constraints visible in `psql \d+` | Done | `c.conkey[1]` subscript executes (qualified and bare forms, plus numeric `'oid'::regclass` cast). Live: psql `\d+` shows *Not-null constraints:* `"cat6_…_id_not_null" NOT NULL "id"` (probe6c). Oracle check confirms PG 18.7 also catalogues a separate `n` row for PK columns. Tests: `catalog_key_vector_subscript_executes`, `metadata_expandarray_and_subscript_degrade`. |
| C10 (F8) | pgjdbc `getPrimaryKeys` / `getIndexInfo` | Done | `_pg_expandarray` metadata shapes rewritten onto `_key_columns` joins (same-select `.n`/`.x`, derived `(i.keys).x`, getPrimaryKeys wrapper). Live (probe6): `PK\|id\|cat6_…_pkey`, `IDX\|cat6_…_pkey\|id`. Cosmetic: `unique=false` for the PK index in getIndexInfo (`indisunique` false for the backing index). Tests: `expandarray_metadata_shapes_execute`, `pg_get_indexdef_with_attnum_returns_column`. |
| C11 (F9) | `LONG` → `TEXT` retype | Documented deviation | Refused `42804` without `USING` — pre-existing, unchanged. Recorded in USER-GUIDE. |
| C12 (F10) | `pg_attribute` system columns | Done | Six rows per relation (`ctid` −1/27, `xmin` −2/28, `cmin` −3/29, `xmax` −4/28, `cmax` −5/29, `tableoid` −6/26) emitted before user columns, oracle-verified vs PG 18.7. Live probe5/probe6: 12 rows for the 6-column probe table. Test: `pg_attribute_lists_system_columns`. Stale counts updated in `tests/pg_protocol.rs` (5→11 rows) and `virtual_catalog_tables` (2→8). |
| C13 | NULL into designated TIMESTAMP column | Deliberate deviation (decided) | Kept `42804` refusal (F5 decision in review-constraints3): the designated timestamp is the partition key. Documented in USER-GUIDE *Constraints and column defaults*. Five existing tests assert it. |
| C14 | Flaky `catalog_reports_constraints_defaults_and_generated_columns` | Fixed | Positional synthetic OIDs replaced by stable identity-hashed OIDs (`synthetic_oid` FNV-1a; constraint 400k, index 500k, secondary-index 600k ranges) in `src/sql/pg_compat.rs`. Root cause was the global `DEFINITIONS` map keyed by positional OID shared across engines. |
| C15 | PG 18.7 differential on constraint SQLSTATE/messages | Done (live) | probe4 (server, PG 18.7 `--locale=C` oracle vs esuyo-server, psycopg): dup PK 23505, NULL PK 23502, NULL into NOT NULL 23502, CHECK 23514 (INSERT and UPDATE), explicit generated value 428C9 — all match PG. Message text near-identical; esuyo appends `(id) already exists`, prefixes `not-null constraint:`, says `generated column` (cosmetic). FK create: PG ok, esuyo `0A000` (known deviation, C11-family). |
| C16 | Real psycopg through the gateway | Partial | psycopg ran against esuyo-server's pgwire frontend live (probes 4–6). A separate run through the `esuyo-gateway` binary was **not** done. |
| C17 | Speed vs pristine `main` on the laptop (no-constraint table within +2%) | Not run | See *Speed*. The earlier ignored probe (`tests/constraint_perf.rs`, COPY 5M rows + single-row INSERT) existed on the pre-merge feature branch; `main` no longer carries that file and the merge overlay dropped it, so USER-GUIDE's historical probe claim now points at `docs/constraints4.md` instead. No fresh A/B was measured this session. |
| C18 | Gates: fmt, clippy `-D warnings`, targeted ×3, full suite ×2 | Done | See *Gates* below. |

## Negative controls

Every new/changed behaviour has a test that fails on the broken
input (N = 16 named cases):

1. Dup committed PK in explicit tx → 23505 at INSERT (23505 was
   previously COMMIT-time).
2. Dup PK within the same block → 23505 at second INSERT.
3. NULL into PK column → 23502 at statement.
4. Dup UNIQUE in explicit tx → 23505 at statement.
5. CHECK violation in explicit tx → 23514; later statements 25P02.
6. COPY with CHECK-violating row in explicit tx → 23514 at COPY,
   COMMIT discards the earlier good COPY (observer count 0).
7. Unprivileged role INSERT violating CHECK → 42501
   (PermissionDenied), not 23514 — privilege first.
8. Granted role INSERT violating PK/NOT NULL/CHECK → 23505/23502/23514.
9. After backup/restore: dup PK → 23505, NULL → 23502, CHECK → 23514.
10. `REFERENCES` in CREATE TABLE → refused, error names REFERENCES
    (0A000) instead of silently succeeding.
11. Unicode garbage SQL (`😀` …) → must not panic
    (`garbage_new_syntax_never_panics`; this caught and fixed a
    char-boundary panic in the new `OPERATOR()` scanner).
12. `x[1]` on an ordinary table column → still
    `unsupported("field access / subscript expression")`
    (subscript lowering restricted to key-vector column names).
13. `set_config(name, NULL, …)` returns the current value;
    `array_remove(NULL, 'a')` → NULL.
14. Bare `tableoid` on a multi-relation top-level FROM → not
    substituted (stays an error), only the single-relation form is.
15. DELETE frees a UNIQUE key for re-INSERT in the same transaction
    (positive control inside `explicit_tx_constraint_errors_at_statement`).
16. Two concurrent raft writers on the same PK: exactly one wins;
    the loser gets 23505 at statement or COMMIT (both PG-correct)
    and neither deadlocks (`raft_concurrent_multitable_tx_abort_does_not_deadlock`).

## Gates

- `cargo fmt --all -- --check`: clean (fmt-final4.log).
- `cargo clippy --all-features --all-targets -- -D warnings`: clean
  (clippy-final2.log).
- Targeted (`constraints`, `transactions_pg`, `transactions_repl`,
  `roles`, `pg_protocol`) ×3 on the final tree: 32 + 34 + 6 + 60 + 39
  = **171 passed, 0 failed** each iteration (t-targeted-g1/g2/g3.log).
- Full suite ×2 on dev-02 (final tree):
  - Run 1 (suite slot 2, logs `final-test-d2.log`): **2471 passed,
    0 failed, 26 ignored**, exit 0. Compile (`--no-run`) 165 s,
    test 1459 s, total 1624 s.
  - Run 2 (logs `final-test2-d2.log`): 2469 passed, **2 failed**,
    26 ignored, exit 101, test 1737 s. Both failures are the
    `select_stream` timing pair
    (`cancel_request_aborts_stalled_stream`,
    `stalled_stream_statement_timeout_frees_blocking_thread`);
    re-run targeted they pass 2/2 (`t-stream-recheck.log`), and
    they also passed in run 1 — load-sensitive flakes under the
    shared server's load (9–23 during these runs), not constraint
    regressions. Disclosure: run 2 was launched at a moment when
    both suite slots were busy and the launch script proceeded
    without a slot (bench.lock still held; free disk stayed
    ≥ 41 GB). Run 1 held slot 2 for the whole run.
- New/changed unit tests (lib): `set_config_roundtrip_through_current_setting`
  (engine), `qualified_operator_spelling_executes`,
  `pg_attribute_lists_system_columns`,
  `pg_get_indexdef_with_attnum_returns_column`,
  `acldefault_returns_owner_acl`,
  `catalog_key_vector_subscript_executes`,
  `metadata_expandarray_and_subscript_degrade`,
  `expandarray_metadata_shapes_execute`,
  `tableoid_substitution_keeps_column_name` (qualified + bare +
  scalar-subquery shapes),
  `array_remove_drops_matching_elements`,
  `lock_table_is_accepted_noop`,
  `virtual_catalog_tables` (expectation updated for F10).
  All pass. Integration tests added/updated in `tests/constraints.rs`
  (32 total), `tests/review_catalog.rs`,
  `tests/review_catalog2.rs`, `tests/pg_protocol.rs`,
  `tests/transactions_pg.rs`, `tests/transactions_repl.rs`.

An earlier full-suite attempt (full1.log, pre-fix tree) timed out
at 1600 s under server load 15 with 7 failures: 4 stale test
expectations (fixed here: `virtual_catalog_tables`,
`index_and_constraint_definitions`, `pk_backing_index_visible_in_pg_class`,
`n13_column_constraints_accepted`), 1 real panic
(`garbage_new_syntax_never_panics`, fixed), and 2 `select_stream`
timing failures that pass when re-run targeted (load flake under
load ≈15). The timed final runs below supersede it.

## Suite timing dev-03 vs dev-02

Owner-requested measurement: same final tree, full
`cargo test --all-features --no-fail-fast` on dev-02
(miguel@192.168.5.40, 20 cores) and dev-03 (agent@192.168.5.92,
i5-8500T, 6 cores, 30 GB), launched concurrently. Compile time is
`cargo test --all-features --no-run`; test time is the subsequent
full run (binaries cached). Suite-slot wait on dev-02 is excluded
(slot 2 acquired immediately). Tree copied to dev-03 without
`.git`/`kdb.md` (manual tar; `git archive` is harness-blocked),
target under `~/bench/wt-fix-constraints3-d3/target`, deleted
afterwards.

| Host | Cores | Load at start (1/5/15 min) | Compile s | Test s | Total s | Binaries | Passed / Failed / Ignored | Ratio vs dev-02 |
|---|---|---|---|---|---|---|---|---|
| dev-02 miguel@192.168.5.40 | 20 | 22.78 / 18.54 / 15.79 | 165 | 1459 | 1624 | 195 | 2471 / 0 / 26 | 1.00 |
| dev-03 agent@192.168.5.92 (alone, `suite-d3.lock`) | 6 | 0.64 / 1.24 / 2.16 at lock start; 7.07 / 3.24 / 2.76 just before test phase | 131 | 1569 | 1700 | 194 | 2471 / 0 / 25 | compile 0.79×, test 1.08×, total 1.05× |

Dev-02's numbers were measured under heavy shared load (load
≈15–23 from many concurrent workers; only 6 build jobs allowed
per worker), dev-03's clean run essentially alone — so the
near-parity ratios flatter dev-03's smaller CPU. On an idle
dev-02 the compile/test times would be expected to drop
substantially.

First dev-03 attempt (contaminated, superseded): compile 190 s,
test 1627 s, total 1817 s, 2469/2/25. Another worker's full
suite was running on dev-03 at the same time. Its 2 failures,
neither of which failed on dev-02, were:

- `tests/raft_membership.rs::membership_snapshot_and_compact_admin`
  — `Address already in use (127.0.0.1:45685)`: port collision
  with the concurrent suite.
- `tests/update_concurrency.rs::insert_during_update_scan_is_untouched_and_not_returned`
  — timing race under contention (a concurrent INSERT landed
  inside the scan snapshot: RETURNING had row 103 extra).

Per the leader rule (one suite at a time on dev-03), the suite
was rerun alone under `flock -x -w 7200 ~/bench/suite-d3.lock`;
the table above is that clean rerun (2471/0/25, exit 0). The
contaminated attempt's logs (`final-test-d3.log` on dev-03) and
the clean run's (`final2-test-d3.log`, compile
`final2-compile-d3.log`, timing `final2-timing-d3.txt`) are kept
on dev-03; its target directory was deleted after each attempt
(200 GB free afterwards).

Slowest test binaries, dev-02 run 1 (seconds): raft_cluster
175.04, sql_differential 105.37, sample_nokey_dense_differential
102.30, clustered_delete_probe 86.17, bars_time_bucket_differential
81.92, cancel 76.37, bars_sym_bucket_differential 69.58,
delete_matrix_concurrency 62.80, delete_concurrency 60.09,
delete_equivalence 60.02.

Slowest test binaries, dev-03 clean rerun (seconds):
raft_cluster 175.49, sql_differential 140.32,
sample_nokey_dense_differential 129.40,
bars_time_bucket_differential 93.37, clustered_delete_probe
88.19, bars_sym_bucket_differential 85.49, cancel 72.24,
delete_matrix_concurrency 63.13, transactions_repl 60.32,
delete_concurrency 60.06.

The ignored-count difference (26 vs 25) and one-binary
difference (195 vs 194 `Running` lines) were consistent across
both dev-03 attempts; no test failed on dev-03 that passed on
dev-02 in the clean runs (both clean runs: 2471 passed, 0 failed).

## Speed

Not run this session (C17). The specified protocol — pristine
`main` vs this tree, release builds on the laptop under
`~/bench/run/quiet`, runs ≥ 5 s, 7 alternations, no-constraint
table within +2% — was not executed: during the available
windows the laptop's 1-minute load was at/above the <8 timing
threshold (8.11 observed) with other workers' builds queued on
its shared RAM disk, and the remaining session time went to the
full-suite gates and the dev-03 timing rerun. The in-tree probe
claim carried in USER-GUIDE (COPY 5M rows + single-row INSERT on
a constraint-free table) is from earlier work on this feature
branch — its probe file is not present in the merged tree
(`main` dropped `tests/constraint_perf.rs`) — and is **not**
re-verified here. This remains an open
gate item for whoever picks the branch up next; the
empty-enforcement fast path (one empty-state check per
statement + cached guard, no expression evaluation) is unchanged
in shape from that probe.

## What I did NOT do

- **pg_dump end-to-end (F6) is not finished.** It now gets past
  `set_config`, `OPERATOR()`, `acldefault`, schema-OID lookup,
  `LOCK TABLE` and the `tableoid` columns, and stops at the types
  query's CASE type unification (`text` vs `boolean`, likely the
  scalar-subquery `relkind` branch). Attribute/index/data stages
  were never reached. Bounded stop per plan; documented above (C8).
- **No fresh speed A/B vs pristine `main`** on the laptop this
  session (C17). The USER-GUIDE's existing probe claim
  (`tests/constraint_perf.rs`) is carried over, not re-measured.
- **No separate gateway-binary psycopg run** (C16) — psycopg ran
  against esuyo-server directly.
- **FK enforcement**: REFERENCES/FOREIGN KEY remain refused `0A000`
  (deliberate; PG enforces). `ADD CONSTRAINT … NOT VALID` /
  `VALIDATE CONSTRAINT` remain `0A000`.
- **COPY into keyed tables** remains refused `0A000` (pre-existing
  on main). Constraint validation inside explicit transactions was
  added for the COPY paths that do run.
- **Deliberate deviations kept**: NULL into the designated
  TIMESTAMP column → `42804`; `LONG`→`TEXT` retype without
  `USING` → `42804`. Error-message wording differs cosmetically
  from PG in a few places (C15).
- **Git state**: no commits, no merge commit (harness-blocked and
  leader-owned). `.rej`/`.orig` files from the manual patch
  transplant remain in the worktree (deletion is permission-blocked
  in this harness; the copy script excludes them from trees) —
  leader please delete `src/**/*.rej`, `src/**/*.orig`,
  `tests/*.orig`.
- Raft follower determinism beyond the existing snapshot-install
  constraint tests was not separately added; existing coverage in
  `tests/constraints.rs` (snapshot mod) and `transactions_repl.rs`
  was judged sufficient and passes ×3 targeted.

## Cleanup

- Server test executables deleted after every run
  (`find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4
  -type f -executable -delete`).
- Probe servers stopped; probe data dirs under
  `~/bench/wt-fix-constraints3-srv/probe/` (`esdata4/5/6`,
  `pgdata4`) and dev-03's `wt-fix-constraints3-d3/target` removed
  after the timed runs (see timing section).
