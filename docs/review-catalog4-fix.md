# review-catalog4 fix — progress log

Branch `fix/catalog4`, worktree `fix-catalog4`. Ports 19450-19499 reserved.
All builds/tests run on the benchmark machines, never on the Windows host.

## PART 1 — merge `main` into `fix/catalog4` (DONE)

### State
- In-progress `git merge main` had conflicts in 5 files. All conflict
  markers resolved (see `docs/merge-catalog4.md` for each hunk and how both
  sides were preserved). Merge state (index / MERGE_HEAD) left untouched;
  the leader commits.
- Additional correctness fix found while running the target tests:
  `decode_text` parameter errors returned SQLSTATE 22023 for malformed text
  (e.g. `INSERT ... VALUES ($1)` with `"abc"` into an `int4`), while
  PostgreSQL and main's own `tests/notify_lock_wire.rs` require 22P02
  (22007 for the datetime family). Added a type-aware classifier plus a
  durable regression test `decode_text_param_sqlstate_classification` in
  `src/pg/mod.rs`.

### Verification (server `miguel@192.168.5.40`, 2026-12-16, ~03:05 UTC)
Environment: `CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6 CARGO_TARGET_DIR=
~/bench/wt-fix-catalog4/target`, `flock -s ~/bench/bench.lock`.

- `cargo fmt -- --check` → **0** (clean)
- `cargo clippy --all-features --all-targets -- -D warnings` → **0** (clean)
- Targeted `cargo test --all-features --no-fail-fast` over
  `--lib`, review_catalog4, review_catalog2, catalog_meta,
  pg_catalog_coverage, pg_protocol, transactions_pg, uuid_types,
  report_sql, select_stream, sql_suite, notify_lock_wire, sql_correlated:
  **752 passed, 0 failed, 3 ignored**
  (first run: 1 failure — `notify_lock_wire::extended_errors_abort_block_and_release_locks`
   expected 22P02 got 22023; fixed as above; second run all green).

### Machine notes
- Laptop `agent@192.168.5.56` was at load ~40 with a stuck cargo queue; per
  leader update (02:50) moved cargo work to the server (load ~13, 38 GB
  free). Laptop target copy left for timing only; server target dir to be
  deleted at the end.

## PART 2 — unimplemented review findings (IN PROGRESS)

To be filled as each finding is implemented and verified: R9 pg_dump /
pg_dumpall, R10 nullable BOOLEAN, R11 DECLARE/FETCH/MOVE/CLOSE cursors,
M2 (UNIQUE/CHECK/CREATE INDEX/INTERVAL/BYTEA/DROP TYPE/pg_table_is_visible),
M4 information_schema gaps, M5 column types/wire OIDs, asyncpg leftovers
(WITH RECURSIVE, BufferError trailing bytes, composite DROP TYPE), cheap LOW
findings. Regression tests + real-client A/B comparisons against PostgreSQL.

### R10 — nullable BOOLEAN (DONE, earlier in this worktree)

Storage NULL sentinel `BOOL_NULL = 2` in `src/types.rs` with
`bool_from_stored` / `bool_to_stored`; every bool interpretation site
(`src/sql/exec.rs`, `src/repl/record.rs`, `src/table.rs`) updated.
`tests/review_catalog4.rs::r10_nullable_boolean_accepts_null_and_omitted`
covers omitted, explicit NULL and NULL-parameter inserts, reads back NULL,
checks `IS NULL` predicates and confirms `pg_index` (nullable bool columns)
is readable. Verified green together with the R9 tests below.

### R9 — `pg_dump -s` / `pg_dumpall --globals-only` (DONE)

Real pg_dump/pg_dumpall 18.7 (bundled under `~/bench/tools/pgserver`) now
complete against the server. Progression of the `pg_dump -s` failures, each
fixed in the rewrite/catalog layer:

1. `function set_config` unsupported → implemented as a session no-op
   (already present from earlier work).
2. segfault on `PQfnumber(res, "tableoid")` → `name_tableoid_projections_stmt`
   names unaliased `<qual>.tableoid` projections `tableoid`.
3. quoted `"char"` cast unsupported → `sql_type_from_printed` maps
   `"CHAR"` to `SqlType::Text`.
4. `array_remove` unsupported → evaluator + registry + return-type arms;
   NULL array returns NULL and empty/NULL input no longer errors.
5. `schema with OID 2200 does not exist` → pg_dump hashes catalog objects
   by hardcoded relation OIDs; `tableoid` on virtual catalogs now carries
   the real PostgreSQL OID (`pg_relation_oid`, e.g. `pg_namespace`=2615,
   `pg_type`=1247) instead of the internal 100000+ virtual OID.
6. `LOCK TABLE ... IN ACCESS SHARE MODE` unsupported → `SessionCmd::LockTable`
   no-op returning `Tag::new("LOCK TABLE")`.
7. bare `tableoid` (pg_type query) → `first_from_table` resolves the primary
   FROM relation and folds a bare `tableoid` identifier to its real OID;
   `is_tableoid_ref` also matches the bare spelling for output naming.
8. pg_type query CASE `text`/`boolean` mismatch → the `relkind` correlated
   subquery rewrite is now type-aware: a boolean comparison (`relkind='c'`,
   pgjdbc) folds to `false`, while pg_dump's bare `relkind` (text) folds to
   a text placeholder. `typname[0]` (0-based `name` subscript) folds to
   `substring(typname,1,1)` so `= '_'` stays text-to-text.
9. pg_attribute query `FROM unnest(a.attoptions)` → correlated
   `unnest`-in-FROM subqueries on catalog queries degrade to NULL;
   `TableFactor::UNNEST` is recognised as catalog-only and as an unnest
   factor.
10. `pg_trigger` query `unnest('{}'::oid[])` → `array_cast_template` maps
    `oid[]` to bigint so the empty-array TVF builds a typed zero-row derived
    table.
11. `table not found: pg_seclabels` → registered as an empty view stub with
    the columns pg_dump selects (`label`, `provider`, `classoid`, `objoid`,
    `objsubid`).

Repro on server (`dumpp.sh`, 2026-12-16, ~04:15 UTC):
`pg_dump -s` → **RC 0**, 77-line schema dump containing `CREATE TABLE
public.dt`, its `dt_pkey` PRIMARY KEY and schema owner; `pg_dumpall
--globals-only` → **RC 0**. Real PG 18 oracle (`cmpdump.sh`) produces the
same table/constraint DDL; only benign extra schema owner/comment/ACL and
storage statements differ. A filtered restore creates `dt` successfully;
full restore still needs `OWNER TO` support (pre-existing ALTER gap, noted
as a follow-up).

Regression tests added to `tests/review_catalog4.rs` (all 17 in the file
green): `r9_tableoid_name_and_real_relation_oid` (qualified + bare naming
and OID 2615/1247), `r9_quoted_char_and_array_remove_nulls`
(`"char"` multi-char, array_remove NULL/empty/populated),
`r9_acldefault_returns_aclitem_array` ('T'/'n'/'r' object types),
`r9_lock_table_access_share_is_noop` (autocommit + in-transaction edge,
DML after lock), and `r9_pg_dump_catalog_queries_execute` (replays the exact
getNamespaces / getTypes / getAttributes / getTriggers / getSecLabels query
shapes that previously failed).

Server machine notes: all cargo work under `flock -s ~/bench/bench.lock`,
`CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`; crate root on the server is
`~/bench/wt-fix-catalog4/src` (integration tests must be synced into
`~/bench/wt-fix-catalog4/src/tests`, and sources into
`~/bench/wt-fix-catalog4/src/src`); `touch` source files after tar sync so
cargo does not reuse a stale test binary.
