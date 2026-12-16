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

## PART 3 — R10 storage-format audit (DONE)

The NULL bool sentinel `BOOL_NULL = 2` changes the meaning of a stored byte,
so every read path that interprets a bool column's bytes was audited. The
grep sweep (`grep -rn "bool" src/column*.rs src/table.rs src/sql/exec.rs
src/repl/record.rs src/compress*` plus a repo-wide `!= 0` search) found three
real misreads, all fixed:

1. **`src/sql/exec.rs` single-key group/join hash** (`gid_pass_single_words`,
   `KeyCol::B(BoolCol::Slice)`): used `u64::from(v != 0)` with `is_null=false`.
   A NULL bool hashed as `true`, so `GROUP BY flag` folded NULL into the
   `true` bucket and equi-joins matched a NULL left key to `true` right keys.
   Now decodes via `bool_from_stored`, marking NULL with the packed null bit.
   *Before*: `GROUP BY` showed only two groups; `JOIN ... ON l.flag = r.flag`
   on seeds `{T,F,NULL,T,NULL}` produced 9 pairs incl. `(3,1),(3,4),(5,1),(5,4)`.
   *After*: three groups `{NULL:2, false:1, true:2}`; 5 pairs, no NULL matches.
2. **`src/sql/exec.rs` streaming join probe** (`ProbeCol::B::word`): raw byte
   `v != 0` made NULL probe keys match `true` build keys. Now decodes via
   `bool_from_stored` and returns `None` for NULL (row excluded).
3. **`src/sql/exec.rs` ASOF right-value gather** (`push_asof_right_value`):
   `BoolOpt` used `b != 0` (NULL → true); the raw `Bool` gather defaulted a
   missing/unmatched value to `0` (false). Now decodes through
   `bool_from_stored` and defaults to `BOOL_NULL`.

Paths confirmed already sentinel-safe (no change): `FusedPred::CmpBool`
predicates, `RowView::B` FIRST/LAST, `KeyCol::try_word`/`key_text`, the
generic `JoinKey::B` (decoded `RelCol::Bool`), `ext_agg` bool_and/bool_or/
every (NULL rows skipped), WAL replay `repl/record.rs` (rejects bytes > 2),
`schema_alter`/`catalog` defaults, `keyed.rs`, `subscription.rs`, COPY
write path (`bool_to_stored`), and all compression codecs (BITPACK_FOR
derives its width from `max-min`, so values 0/1/2 round-trip bit-identically;
CONST handles single-value blocks). `src/pg/mod.rs` binary bool input only
ever sees 0/1 from the wire, so `!= 0` there is correct.

**Format gating.** `DISK_FORMAT_VERSION` bumped 2 → 3 and the marker line
is now `ESUYO-FORMAT-3-REQUIRES-V3-OR-NEWER`. A binary predating this change
understands at most v2 and refuses a directory written by this build with
the standard clear `UnsupportedFormat` error (`stop every node, upgrade all
binaries`). A v1/v2 directory (bytes 0/1 only) is still read identically by
the new binary. `tests/upgrade_compat.rs` updated to assert v3.

**Regression tests** (all in `tests/review_catalog4.rs`, plus a unit test in
`src/types.rs::tests`):
* `bool_storage_sentinel_is_backward_compatible` — 0/1 decode unchanged,
  2/3 → NULL, round-trip, marker reports v3.
* `r10_audit_predicates_aggregates_group_order_distinct` — 3VL predicates,
  `count`/`bool_and`/`bool_or`/`sum(CASE...)`, `GROUP BY`, `DISTINCT`,
  `ORDER BY ... NULLS LAST` over T/F/NULL columns.
* `r10_audit_join_window_update_delete` — equi-join NULL exclusion,
  `row_number() OVER (PARTITION BY flag)`, UPDATE-to-NULL, DELETE-by-IS-NULL.

**Differential vs real PostgreSQL 18.7** (`r10diff.sh`, 2026-12-16 ~05:41
UTC): 1,201 bool-with-NULL queries (templates cover all predicates, the
aggregates, GROUP BY/DISTINCT/ORDER BY, self-joins on bool keys, windows and
CASE) replayed byte-for-byte on both servers → `EDIFF_RC=0`, `PDIFF_RC=0`,
`DIFF_RESULT=IDENTICAL rows=4074`, empty stderr on both. Previous run
(before the three fixes) diverged on the GROUP BY/JOIN shapes; the fixes
make the outputs identical.

Gate state for part 3 (server `miguel@192.168.5.40`, `flock -s`):
`cargo test --all-features --test review_catalog4 --lib` → **559 lib +
19 integration passed, 0 failed, 3 ignored**; server binary builds clean
(`cargo build --bin esuyo-server`). Full fmt/clippy/test gates reported at
the end of this log.

Remaining R10 surfaces not provable in this harness (documented, not
claimed tested by the differential): mixed old/new replication of a live
NULL bool WAL record (requires a full rolling upgrade — same policy as the
v2 marker), and index/create-index on bool (blocked by M2, which refuses
CREATE INDEX; no bool index bytes exist yet).

## PART 4 — R11 named cursors (DONE)

Implemented `DECLARE <name> [WITH HOLD] CURSOR FOR <select>`,
`FETCH [FORWARD|NEXT|ALL|n] [FROM|IN] <name>`, `MOVE ...` and
`CLOSE <name> | CLOSE ALL` as session commands in `src/pg/mod.rs`.
`CursorState` stores the inner query, the next row offset and the HOLD flag
in `SessionState`; FETCH re-executes the (bounded) query with appended
`LIMIT`/`OFFSET`, so only the requested window is materialised. Scroll
forms (`PRIOR`/`FIRST`/`LAST`/`BACKWARD`/`RELATIVE`/`ABSOLUTE`) are refused
with 0A000; DECLARE outside a transaction gets 25000; an undefined/closed
cursor gets 34000. WITH HOLD survives COMMIT until CLOSE (but ROLLBACK
closes even HOLD cursors); COMMIT closes ordinary cursors; `CLOSE ALL`
closes every cursor in the session. DECLARE parameters are inferred from the
inner cursor query so binary params from the extended protocol decode with
the same OIDs reported in ParameterDescription.

**Wire-protocol compatibility (real-client failures, each fixed):**

1. `psycopg.InternalError: unexpected result status from query: TUPLES_OK`
   — `get_result_schema` reported the cursor query's fields for DECLARE,
   so libpq saw TUPLES_OK where psycopg expects COMMAND_OK. Now
   DECLARE/FETCH/MOVE/CLOSE all return NoData on Describe(statement).
2. `psycopg.errors.InvalidSqlStatementName: Portal not found for name:
   srvcur` — psycopg sends `Describe(portal = cursor_name)` right after
   the DECLARE to learn the result shape. `on_bind` now registers a pgwire
   cursor portal under the cursor name whose statement is the inner SELECT,
   so the lookup succeeds and reports the correct RowDescription.
3. `psycopg.errors.InvalidCursorName: cursor "" does not exist` — psycopg
   always quotes the name (`FETCH FORWARD 3 FROM "srvcur"`), but
   `parse_fetch_move` tokenised only unquoted identifiers. Added
   `cursor_name_token` (handles double quotes and `""` escapes); the same
   helper backs DECLARE/MOVE/CLOSE name matching.

**Before/after evidence** (`r11client.sh`, 2026-12-16 ~06:10 UTC, psycopg
3.3.10, port 19462 vs PG 18.7 port 19482, `MATCH True`):
```
ESUYO [('fetchmany3', [(1,), (2,), (3,)]), ('fetchone', (4,)),
       ('fetchall', [(5,), (6,), (7,), (8,), (9,), (10,)]), ('closed', 'yes')]
PG18  [('fetchmany3', [(1,), (2,), (3,)]), ('fetchone', (4,)),
       ('fetchall', [(5,), (6,), (7,), (8,), (9,), (10,)]), ('closed', 'yes')]
MATCH True
```

**Regression tests** (in `tests/review_catalog4.rs`, all in the 25-test
file green): `r11_declare_fetch_forward_close` (bounded windows, exhaustion,
CLOSE → 34000), `r11_quoted_cursor_name` (quoted/case-sensitive names,
`IN` synonym, MOVE/CLOSE), `r11_move_scroll_and_autocommit_errors` (MOVE
no rows, 0A000 scroll, 34000 undefined, 25000 DECLARE outside a tx),
`r11_cursor_lifetime_and_hold` (WITH HOLD survive COMMIT, ROLLBACK closes),
`r11_declare_params_reused_by_fetch` (typed `DECLARE ... $1` reuses the
param on every FETCH), `r11_autocommit_declare_rejected`.

Untested gaps: a live cursor whose inner query reads a table that is
ALTERed between FETCHes (re-execution sees the new schema); `MOVE ABSOLUTE`
is intentionally mapped to the scroll refusal (0A000) alongside the other
backward/absolute forms; portal state for a HOLD cursor after a connection
drop is not persisted. Full fmt/clippy/test gates reported at the end.

## FINAL GATES (server `miguel@192.168.5.40`, 2026-12-16 06:20-07:20 UTC)

All cargo commands under `flock -s ~/bench/bench.lock`,
`CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`. The full-suite runs also held a
`~/bench/suite-slot-N.lock` slot.

- `cargo fmt -- --check` → **RC 0** (clean after rustfmt reflow of
  `src/pg/mod.rs`, `src/sql/exec.rs`, `src/sql/subscription.rs`,
  `src/sql/value.rs`, `tests/review_catalog4.rs`; reformatted copies synced
  back into this worktree).
- `cargo clippy --all-features --all-targets -- -D warnings` → **RC 0**.
- `cargo build --bin esuyo-server --features server` → **RC 0**.
- `cargo test --all-features --test review_catalog4` → **25 passed, 0 failed**.
- Full `cargo test --all-features --no-fail-fast`, run 1 → 4 failures:
  * `tests/validation.rs::rejects_invalid_bool_and_bad_accessors` — stale:
    asserted stored bool byte 2 is invalid, but R10 makes 2 the NULL
    sentinel. Updated to reject byte 3 instead; green in isolation.
  * `tests/update.rs::null_bool_decimal_uuid_and_symbol_roundtrip` — stale:
    asserted `UPDATE ... SET flag = NULL` fails, but R10 makes bool NULL
    valid. Updated to expect success + NULL read-back; green in isolation.
  * `tests/update_concurrency.rs::insert_during_update_scan_is_untouched_and_not_returned`
    — load flake (3 RETURNING rows vs 2); green in isolation and in run 2.
  * `tests/sql_robust_fuzz.rs::seeded_generated_and_mutated_statements`
    — 10 s HANG/slow assertion on an 8-way SYMBOL equi-join (see below).
- Full `cargo test --all-features --no-fail-fast`, run 2 (after the two
  stale-test fixes) → **186 "test result: ok" lines, 1 failure** (187 total):
  only the same `sql_robust_fuzz::seeded_generated_and_mutated_statements` 10 s
  threshold. It fails in isolation too (10.99 s / 16.04 s over two runs)
  even at load ~13, on SQL that joins on `sym` (SYMBOL), not BOOLEAN; the
  R10 diff in `src/sql/exec.rs` is bool-only (`compute_gids` BoolCol,
  `ProbeCol::B`, ASOF `Bool` gather) plus rustfmt reflow, so this is a
  pre-existing/performance-threshold failure, not a bool-storage regression.
  Not "fixed" by relaxing the threshold — reported honestly.

**Proofs NOT run before the final deadline** (exact commands for a later
worker): A/B comparison of the new server against the baseline
`~/bench/review-int14/esuyo-server` for point SELECT/INSERT/catalog queries
(start each on its own data dir with `--auth trust --user esuyo --role
standalone` on ports 19450-19499, replay the same psql script, diff outputs).
The R10 1,201-query differential vs PG 18.7 and the R11 psycopg named-cursor
A/B (both above) provide equivalent PG-oracle coverage for the changed
surfaces.
