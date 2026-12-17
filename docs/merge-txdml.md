# Merge of `main` into `feat/txdml` (transactional DML) — conflict resolutions

This branch adds transactional UPDATE/DELETE/TRUNCATE inside explicit
transactions (per-session disk overlay, one atomic `TxDmlCommit` WAL
record, kind 38, replicated and crash-recovered; see
`docs/design/TRANSACTIONS.md`). While it was in flight, `main` gained
correlated subqueries, notify/row locks with review-round fixes,
indexes, and timezone changes. Every hunk below keeps both behaviours:
main's lock/DDL-race hardening and this branch's transactional disk
DML. WAL kind 38 was re-checked against `docs/WAL-KINDS.md` and
`src/repl/record.rs`: main uses 29–32, kinds 33–37 and 90/91 belong to
unmerged branches, so 38 remains free and unclashed.

## `src/sql/mod.rs` — 1 hunk (statement dispatch after the explicit-tx pre-pass)

This branch wraps statement execution in a closure so a per-statement
in-memory shadow snapshot can be finished/aborted around it
(`explicit_tx_shadow_stmt_finish/abort`), while main independently
fixed the SELECT lock release to run on both paths (review N1: an
execution error must not leak autocommit row locks) and restructured
the same match without the closure. The merge keeps this branch's
closure + shadow finish/abort wrapper and its `_ => execute_plan`
arm, and applies main's N1 fix inside the pre-existing SELECT arm
above the hunk (release the lock guard before propagating the
`execute_query` result with `?`); main's side of the hunk was a
duplicate copy of that SELECT/EXPLAIN arms and is dropped as a
duplicate, not as a behaviour.

## `src/sql/exec.rs` hunk 1 — writer-lock target declaration (plural vs singular)

Main narrowed the writer target to a single `writer_table: Option`
with the `WriterUpdate` mode rationale comment, while this branch
generalised it to `writer_tables: Vec<&str>` so a multi-table
TRUNCATE locks every target. The merge keeps the plural form (the
singular is its one-table case) and takes main's comment explaining
that ACCESS EXCLUSIVE DDL does not wait behind `WriterUpdate` and is
reconciled by optimistic schema-generation checks instead. One
post-merge correction: TRUNCATE is not a `WriterUpdate` target at
all (main's choice) — taking the writer lock for it blocks a
TRUNCATE behind an open block's writer lock until block end, which
deadlocks sequential clients (main's
`explicit_writes_fail_commit_after_replacing_ddl` hangs); staged
disk TRUNCATE instead takes the ACCESS EXCLUSIVE ddl lock and is
reconciled optimistically at COMMIT by layout-generation bumps and
base-txid/layout revalidation.

## `src/sql/exec.rs` hunk 2 — touch capture before writer-lock acquisition

Main adds review-round-2 N2 capture of the target handle identity
and layout generation before execution (so racing ALTER/DROP/RENAME
is detected and an explicit block records the touch for COMMIT
re-validation), releasing a single boolean `writer_new`; this branch
loops over all writer tables collecting newly acquired locks into a
`Vec`. The merge keeps main's capture (adapted: `touch_table` is the
UPDATE/DELETE target or the INSERT table, and TRUNCATE is excluded
from touch tracking because inside a block it is staged in the disk
overlay and validated by layout/base-txid checks at COMMIT, and
`execute_truncate` bumps the layout generation itself, so recording
a pre-truncate touch would spuriously fail its own transaction).
Two further adaptations the compiler/tests forced: touch identity
is the REAL catalog handle (`lookup_table_real`), with capture
skipped entirely when the statement resolved to a private
in-memory shadow — the shadow commit precheck (base handle +
rewrite generation + row counts) already fails COMMIT with 40001
if the real table changed under the block, and recording the real
generation for shadow statements spuriously failed same-session
publish-first ALTERs (`alter_inside_block_then_staged_rows_commit`);
and COMMIT validation likewise compares against the real handle.
Main also added `layout_generation` to `TableHandle`, missed by the
auto-merge in this branch's shadow-clone initializer — added there
inheriting the base table's generation at clone time — and
`explicit_tx_validate_touched` is invoked at the head of this
branch's commit closure (see hunk 7). The merge also
keeps this branch's per-table acquisition loop over `writer_tables`
into a `Vec<&str>` named `writer_new`, which the shared loop body
already pushes into.

## `src/sql/exec.rs` hunk 3 — post-execution invalidation, touch recording, lock release

Main converts a raced writer statement's result to a retryable
`SchemaChanged` (40001, preserving cancellation's 57014), records the
touch on success inside an explicit block, and releases its single
writer lock; this branch released every newly acquired writer lock
from its vector. The merge takes main's invalidation and
`explicit_tx_record_touched` recording verbatim (in that order, so a
touch is recorded only for a still-valid, successful statement) and
then releases each table in `writer_new` — main's singular release
is the one-element case of that loop, and multi-table TRUNCATE
needs the plural form.

## `src/sql/exec.rs` hunk 4 — TRUNCATE keyed-index clear vs layout-generation bump

Main unconditionally clears the keyed PK index and bumps the layout
generation after the whole-table delete, so an explicit block that
wrote the table before a TRUNCATE cannot COMMIT silently against the
truncated state; this branch deliberately does not clear the live
index when the deletes are staged inside an explicit block on a disk
table, because other sessions must keep seeing the committed rows
and ROLLBACK must restore them (COMMIT rebuilds the index after
publishing the tombstones). The merge makes the clear conditional
(this branch's staged-delete rule) and keeps main's bump
unconditional (in addition to the pre-delete bump main also added),
preserving both the staged-index invariant and main's invalidation
signal to concurrent writers/blocks.

## `src/sql/explicit_tx.rs` hunk 1 — imports

Almost a pure union: this branch needs `DeletedState`, `LayoutDesc`,
`UpdatedState` (disk overlay states), `PartitionSource`/`SymSnapshot`
(shadow/snapshot plumbing) and `extend_column_data`; main needs
`LockMode` (full lock snapshots). Main's `truncate_column` import
was dropped again after the merge: with this branch's full-buffer
savepoint snapshots it has no caller here (compiler warning, caught
by clippy -D warnings).

## `src/sql/explicit_tx.rs` hunk 2 — savepoint creation snapshot

Main snapshots the session's full row-lock set
(`row_locks.locks_snapshot`, `(table, mode)` pairs) so ROLLBACK TO
can restore upgraded modes and the immediate subtransaction abort
works per review N3; this branch snapshots the in-memory shadow
partition images and the disk DML overlays so ROLLBACK TO can undo
transactional UPDATE/DELETE. The merged `SavepointSnapshot` (already
auto-merged) carries all three, so the merge takes main's `locks`
snapshot (dropping this branch's now-superseded bare `lock_count`,
whose field no longer exists) plus this branch's `shadow_snaps` and
`disk_snaps` capture.

## `src/sql/explicit_tx.rs` hunk 3 — ROLLBACK TO savepoint, staged/shadow/disk restore (first part)

This branch restores `shadow_meta` and the disk overlay map from the
snapshot and collects the restored shadow handles for PK-index
rebuilds; main recomputes each staged table's row count from the
restored partitions and clears the block's aborted flag
(PostgreSQL semantics, mirrored by the wire layer). Both operate on
disjoint state, so the merge keeps all of it: shadow-meta/disk
restore first, then main's row-count recomputation and
`aborted = false`.

## `src/sql/explicit_tx.rs` hunk 4 — ROLLBACK TO savepoint, post-restore fixups (second part)

After dropping the tx-map lock, this branch reinstalls the shadow
view and rebuilds keyed PK indexes for restored shadows (their
contents were rewound to the savepoint image); main filters the
lock snapshot being restored to tables that still exist, so a table
dropped after the savepoint cannot resurrect as an orphan
`pg_locks` row. The merge keeps both, in that order — shadow/PK
rebuild, then the existence filter feeding
`row_locks.restore_snapshot` — since they touch disjoint state.

## `src/sql/explicit_tx.rs` hunk 5 — disk-commit machinery vs immediate-statement touch validation

This branch adds the whole disk DML commit pipeline
(`resolve_tx_dml_handles`, `build_tx_dml_commit` with
schema/layout/base-txid revalidation and unique-index checks,
`commit_disk_tx_dml` for standalone-journal/manual-WAL/Raft modes,
and `recover_txdml_journals` crash replay); main adds
`explicit_tx_record_touched`/`explicit_tx_validate_touched` for
review N2. These are entirely disjoint functions that happen to sit
back-to-back, and the conflict boundary cut through
`recover_txdml_journals`' shared tail (`if changed { sync } Ok(())`),
so the merge keeps every function from both sides and splices the
shared tail after closing the `if changed` block and the recovery
function, followed by main's two functions complete.

## `src/sql/explicit_tx.rs` hunk 6 — PK-index rebuild, staged-table split, combined commit vs (nothing)

Main's side is empty here — these helpers simply do not exist on
main. This branch's `rebuild_tx_dml_pk_indexes` (standalone
apply/recovery deletes free keys and key-column patches need an
index rebuild), `split_staged_tables` (disk tables go through the
atomic `TxDmlCommit`, in-memory through the legacy atomic-COPY
path), and `commit_staged_write_sets` (publishes both write sets
under one decision per mode) are all kept verbatim; main's shared
`explicit_tx_commit_tables` below them is the in-memory leg they
call, so nothing is lost from either side.

## `src/sql/explicit_tx.rs` hunk 7 — transaction COMMIT entry point

Main's COMMIT validates touched tables first, then publishes staged
inserts via the atomic-COPY substrate (with a `st.rows == 0`
shortcut); this branch prechecks in-memory shadow conflicts before
landing anything, publishes disk staged rows/overlays and disk
inserts as one `TxDmlCommit`, then publishes the shadows. The merge
runs main's `explicit_tx_validate_touched` first inside this
branch's commit closure (so a block invalidated by racing DDL fails
40001 before any landing), keeps this branch's shadow precheck and
combined disk/shadow publish, routes in-memory staged tables through
the existing `explicit_tx_commit_tables` leg via
`commit_staged_write_sets`, and drops main's `st.rows == 0`
shortcut because shadows and disk overlays can carry effects with
zero staged insert rows.

## Snapshot/index race (`indexes::snapshot_carries_index_definitions` flake) — fixed

The known ~1-in-6 `create snapshot: Io(NotFound)` failure is a real
race in snapshot phase 1, not test noise: `create_snapshot`
(`src/repl/snapshot.rs`) walks the data tree, then reads every
non-append-only file's bytes under the repl-write/catalog locks —
but background index builds write `<index>.sidx.tmp` beside the
partition data and rename it to `<index>.sidx` without taking any
of those locks (and definition publishes do the same with
`<index>.sql.tmp`), so a temp listed by the walk can vanish before
`fs::read`, failing the whole snapshot. The fix excludes
`.sidx.tmp`/`.sql.tmp` from the copy plan alongside the existing
staging temps (`.bm.tmp`, `.bin.tmp`, …): temps are never snapshot
data — the definition rides `.indexes/<name>.sql` and derived
sidecars are rebuilt from it on the follower. Covered by the new
deterministic regression test
`indexes::snapshot_skips_index_temp_files`, and the original test
passes in both full-suite runs.

## Known interactions left as-is (documented, not silently dropped)

Same-session UPDATE-then-TRUNCATE inside one explicit block: the
earlier UPDATE's recorded touch sees the generation bump from the
(staged) TRUNCATE, so COMMIT fails with retryable `SchemaChanged`
instead of committing the truncated state — this is main's N2
"must not COMMIT silently" behaviour applied to the staged case,
and is preferable to silently losing the UPDATE. Keyed-table COPY
inside an explicit transaction (0A000) and `INSERT ... ON CONFLICT`
on keyed disk tables inside an explicit transaction (rejected,
publish-first WARNING path) remain open limits from this branch's
first run, as does the node-local (non-replicated) in-memory shadow
commit; none of these were introduced by the merge.

## Second merge (2026-12-17): `main@16bbde2` into `feat/txdml2`

`main` had moved on (perf8 Raft commit-guard ordering, durability/
safety rounds, backup, fuzz fixes, network hardening, DELETE
tombstones, depth limits, auth throttling). The merge produced
exactly two content conflicts; everything else auto-merged and was
verified by `cargo check`, clippy and two full suites plus the
`scripts/txdml_proof/` runs. WAL kind 38 (`TxDmlCommit`) is still
free on main (`docs/WAL-KINDS.md` ends at 38+ free), and
`DISK_FORMAT_VERSION` stays at **2**: this branch neither bumps nor
consumes a version number, and adds no new on-disk structure beyond
the kind-38 record / `.tx/txdml-<txid>` journal from the first
implementation. (Two unmerged branches want version 3; that
allocation is untouched.)

1. **`src/sql/exec.rs` — TRUNCATE pk-index clear.** Main now rebuilds
   the keyed PK index inside `execute_delete` under the delete lock
   (standalone) or in the delete apply path (replicated), and dropped
   the post-return `pk_index().clear()` because clearing after the
   rebuild races concurrent keyed appends. Txdml's conditional clear
   (skip while a disk delete is staged in an explicit block) is
   subsumed: the staged path returns from `execute_delete` before the
   rebuild, so the live index is untouched while staged, and COMMIT
   rebuilds it. Resolution: take main's side (no clear); the
   unconditional post-delete layout-generation bump is kept (it is
   outside the conflict). Covered by
   `disk_tx_dml_truncate_commit_rollback_preserves_pk_index` and
   main's `delete_pk_index_rebuilds_under_delete_lock`.

2. **`tests/transactions_repl.rs` — additive test conflict.** Both
   branches appended a Raft test at EOF (`raft_cluster_applies_disk_tx_dml_atomically`
   here, `raft_concurrent_multitable_tx_abort_does_not_deadlock` on
   main). Resolution: keep **both** tests verbatim (spliced in full);
   both pass.

3. **`src/sql/explicit_tx.rs` — Raft/manual/standalone `TxDmlCommit`
   guard order brought up to `docs/design/RAFT-COMMIT-GUARDS.md`**
   (auto-merge had kept the pre-perf8 shape: write gate → barrier →
   `propose_blocking`, with no table guards, so the commit-time
   PK/UNIQUE revalidation raced concurrent check-then-append
   writers). `commit_disk_tx_dml` now follows, in all three modes:
   per-table **delete guards (sorted by table name) → write gate /
   pipeline barrier → per-table commit guards (sorted) →
   precheck (`build_tx_dml_commit`) + submit → drop commit guards →
   await reply → drop delete guards, barrier, gate** (Raft uses
   `pipeline_submit` + `await_pipeline_reply` + `wait_for_seq`
   instead of `propose_blocking`, mirroring `commit_txs_group_raft`;
   manual/standalone apply inline on the same thread). This is the
   order the guard document mandates for explicit-transaction DML.

4. **`src/sql/indexes.rs` — `canonical_keys` restored.** The one
   compile break from auto-merge: main removed `canonical_keys`
   (its callers migrated to ordered keys), but the txdml commit-time
   unique validation still uses it for its internal equality set
   over effective disk rows + staged inserts. Restored verbatim
   (skip NULL-component rows, `keyed::encode_key`) with a comment
   saying why it is back.

Known interactions are unchanged from the list above; the
2026-12-17 proofs (`scripts/txdml_proof/`) additionally documented
deferred unique enforcement inside a block and the staged-TRUNCATE
reader-lock difference — see `docs/design/TRANSACTIONS.md` §3
items 7–10.
