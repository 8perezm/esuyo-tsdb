# Round-3 fixes (F2–F5, flaky tests) and documented deviations

Worktree: `fix-constraints3` (= `fix/constraints2` plus the independent
re-review, with the `AnyAllSubquery` compile arms from the leader's
`353781e` already present). Oracle: PostgreSQL 18.7.

> Merge note: `git` is permission-blocked in this worker's environment,
> so `git merge main` / `git add` / `git commit` could not be run here.
> The leader must merge `main` and check that any new `Expr` variants on
> `main` are covered by the exhaustive matches in `src/sql/constraints.rs`
> (`distinct_column_exprs`) and `src/sql/plan.rs` (`planned_has_volatile`).
> Both currently carry the `AnyAllSubquery` arm. See the final report.

## Fixes (each has a regression test in `tests/constraints.rs`)

### F2 (MED) `INSERT` without a column list on a table with a generated column

PostgreSQL's rule (verified on the 18.7 oracle): with no column list the
value tuple maps to the **first N declared columns**; trailing columns
(including a GENERATED column) take their defaults, and a value supplied
in a generated column's position must be `DEFAULT` (else 428C9).

Implementation: `PartitionedColumns` gained `allow_fewer_values`, set by
the two INSERT builders **only when the column list is omitted AND the
table has a GENERATED column** (`builder.has_generated`, populated by
`attach_enforcement`). `push_row` maps the supplied cells to a prefix and
treats an absent trailing cell as an explicit `DEFAULT`; generated columns
are recomputed by the post-pass. Restricting the relaxation to generated
tables is essential: an early, too-broad version broke `suite_ddl`
(`tests/sql/ddl.test`: `INSERT INTO t VALUES ('2026-12-11 10:00:00')` on a
2-column table without generated columns must still error).

Tests: `insert_without_column_list_skips_generated_columns` — 2 values
(fast path), `INSERT..SELECT` (planned path), 3 values with `DEFAULT`,
explicit column list, and a negative assertion that an ordinary table
still rejects a short tuple. The pre-existing wire SQLSTATE test
(`INSERT INTO t VALUES (NULL, 1, DEFAULT)` → 23502) still passes.

### F3 (MED) ALTER COLUMN TYPE of a column used by a generated column

`plan.rs` `RetypeColumn` now resolves each stored GENERATED expression
against the working schema and refuses (0A000, `Error::Unsupported`)
when it reads the column being retyped. Message matches PostgreSQL:
"cannot alter type of a column used by a generated column". The
existing "cannot retype the generated column itself" (42809-family)
check is unchanged.

Test: `alter_type_of_column_used_by_generated_is_refused` (also checks
the table/generated value remain intact and an unrelated column can
still be retyped).

### F4 (MED) DROP COLUMN ... CASCADE that empties the table

`plan.rs` refuses a final empty working schema at plan time with a clear
0A000 (no op applied, so no torn catalog and no delayed XX000
"empty schema"). PostgreSQL actually permits zero-column tables; this
columnar partitioned engine cannot represent them, so it takes PG's
"refuse" alternative deterministically instead of corrupting the
catalog. Documented deviation.

Test: `drop_all_columns_is_refused_cleanly` (both columns and all rows
survive; a later INSERT works).

### F5 (LOW) NULL into the designated TIMESTAMP column — NOT changed (design deviation)

An initial patch made `partition_date` store NULL (route to the epoch
partition, rely on `validate_partitions` for 23502 on NOT NULL). The
full gate showed this breaks five existing tests (`ingest_fast`,
`perf_reads_differential`, `repl_apply`, `sql_engine`, `sql_suite`) that
assert the engine's documented invariant: the designated timestamp is
the daily partition key and a NULL key is rejected (42804). PostgreSQL
allows NULL here, but honouring that would invalidate the partition-key
design and the tests that enforce it (same class of decision as the H6
NaN policy, which was documented rather than changed). The patch was
**reverted**; F5 is documented as a deliberate deviation.

## Flaky tests

* `fuzz_garbage_connections_do_not_panic_server` (`tests/pg_protocol.rs`):
  the test opened 200 concurrent connections while the server's default
  `max_connections` is 100; the final verification connect raced the
  release of the rejected connections' permits (53300 "too many
  connections"). Fixed the **test assumption**: this test now starts the
  server with `max_connections: 512`, so all 200 garbage payloads are
  actually parsed. Before: 49/50 (1 failure). After: 50/50.
* `drop_recreate_generation_guard` (`tests/pubsub_stress.rs`):
  reproduced **none** in 150 isolated runs (50 + 50 + 50, 6 parallel) or
  10 full-binary runs under 6-way parallelism. No code change: the
  round-2 single failure is a rare load flake, most likely the
  best-effort WAL generation-interval scan in
  `src/pg/subscription.rs:582` falling back to name matching when a
  concurrent compaction makes `generation_intervals` fail. Left
  unchanged rather than guess at a risky engine change; flagged as a
  residual risk.

## Not done here

* F6 `pg_dump`/`set_config`: no `set_config` in this tree and `git log
  fix/catalog4` is unreachable (git permission-blocked). Left to the
  worker doing R9 pg_dump there to avoid duplicating work.
* F7/F8/F10 (LOW catalog gaps), F9 LONG→TEXT: not changed; see the final
  report. F9 is a pre-existing retype limitation (42804 "cannot retype
  without USING"); PostgreSQL allows it, so this remains a documented
  deviation.

## Validation (final code) and honest status

Verified on the server `miguel@192.168.5.40` in
`~/bench/wt-fix-constraints3-srv` (CARGO_BUILD_JOBS=6,
RUST_TEST_THREADS=6):

* `cargo fmt --all -- --check` → exit 0 (`~/bench/c3-final` / `c3-g2` logs).
* `cargo clippy --all-features --all-targets -- -D warnings` → exit 0
  (`~/bench/c3-g2/clippy.log`), on the F5-reverted + F2-narrowed source.
* Targeted `cargo test --all-features --no-fail-fast --test constraints
  --test sql_suite` → **39 passed / 0 failed** (`~/bench/c3-tgt/summary`,
  `test exit=0`). This covers all new regression tests AND the previously
  failing `suite_ddl`.
* Full `cargo test --all-features --no-fail-fast` (2nd of the final pair,
  `~/bench/c3-final/test2.log`) → **2186 passed / 1 failed**. The single
  failure is the pre-existing flaky
  `catalog_reports_constraints_defaults_and_generated_columns`
  (global `DEFINITIONS` map keyed by positional OID in
  `src/sql/catalog_meta.rs`); it passed in the targeted run above and on
  earlier reruns, and is unrelated to these changes.
* Full run #1 of that pair (`test1.log`) is **invalid**: concurrent cleanup
  deleted test executables mid-run (`could not execute process ...
  (never executed)`), so its totals are meaningless. An earlier full run
  of the near-final code (before the F2 narrowing) was 2186/1, the one
  failure being `suite_ddl`, which the F2 narrowing then fixed.

Not completed (infrastructure, not code): a clean back-to-back pair of
full-suite runs of the final code. The shared server repeatedly had test
executables removed mid-run by concurrent workers' cleanup, and the
laptop cargo slot wrapper was monopolised by other workers' `quiet`
processes (release build timed out, exit 124). A later worker can obtain
the clean pair with, on the server (one suite at a time, no cleanup until
both finish):

```
cd ~/bench/wt-fix-constraints3-srv
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$HOME/bench/wt-fix-constraints3-srv/target"
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
flock -s -w 3600 ~/bench/bench.lock cargo test --all-features --no-fail-fast   # run twice
```

Perf A/B/A/B×3 under `~/bench/run/quiet` was **not** measured: the laptop
release binary never built (slot starvation, exit 124) and the server is
not a valid timing environment. No before/after perf numbers are claimed.
