# PostgreSQL-style `DELETE FROM t [WHERE ...] [RETURNING ...]`

Status: **IMPLEMENTED.** The design below is the contract the code
follows; it is no longer design-only. `DELETE` works in standalone,
manual-WAL, Raft and in-memory modes. `DELETE ... RETURNING` (column
lists, `*`, expressions and aliases) is supported over both the simple
and extended query protocols with the projected expressions' result
types; the returned rows are exactly the rows the statement removed,
captured from its statement snapshot before the commit marker. To bound
memory, a RETURNING result above `1,000,000` rows (override with
`ESUYO_DELETE_RETURNING_MAX_ROWS`) is rejected with SQLSTATE `53200`
*before* any row is deleted — plain `DELETE` is not limited and its
performance is unchanged. Measured gates are in §19. Space reclamation
(§9) is likewise implemented: vacuum-on-seal/close (pre-existing),
explicit `VACUUM` SQL, threshold auto-vacuum sweeps, and a logged
`VacuumPartition` layout event (kind 21) covering every partition kind
— open (tail-merge), closed, plain/CLUSTER BY, compressed
(decode→filter→re-compress), standalone, manual replication and Raft.
In-memory DELETE already reclaims at publish, so `VACUUM` there is a
successful no-op. Decisions D2b and D9 below are superseded by §9's
implementation notes.

It builds directly on `docs/design/ATOMIC-COPY-AND-SCHEMA-CHANGES.md`
(cited below as **ATOMIC**). That document's shared mechanism — bytes
land invisibly, **one durable commit marker decides**, then a single
in-memory publish makes the change visible everywhere at once — is the
mechanism DELETE reuses, with the direction of the watermark inverted:
COPY publishes by *advancing* a visible-row watermark; DELETE publishes
by *installing a tombstone map* that masks physical rows. Everything
else (transaction registry, blocked watermark, journal framing, seal
deferral, outcome map) is inherited, not reinvented.

**The one-sentence design:** a DELETE scans the rows visible at
statement start, writes the matching row positions into a per-partition
tombstone bitmap (1 bit/row) in staging files, durably commits a single
marker (standalone journal / WAL-and-Raft log records), then publishes
the bitmaps by flipping one small pointer file per affected partition
and swapping one in-memory map under the existing publish gate. Rows
inserted after the statement snapshot are never scanned, never marked,
and survive untouched — which is precisely what lets live INSERTs keep
flowing while a long DELETE runs. Rewriting partitions to reclaim the
space is demoted to a background job (vacuum-on-seal/close and
threshold auto-vacuum), never to the statement path.

**The load-bearing correction (review flaw, §1.7/§8.4):** physical row
positions are *node-local* in today's engine — auto-seal fires from
process-local writer-cache state, seals can be deferred-and-lost or
skipped with a log line, and seal output depends on local symbol ids.
A bitmap computed on the leader can therefore name *different rows* on
a follower. No node's layout can be trusted to match another's by
accident, so this design makes layout a **replicated state**: in
replicated mode, every layout-changing event (seal, close-seal,
vacuum, ALTER rewrite) happens only through the log, followers never
seal on their own, and every `DeleteCommit` carries a per-partition
**layout descriptor** the applier must match before applying. On
mismatch the node **fences and resyncs from snapshot — it never
applies the bitmap**. A DELETE can therefore never delete the wrong
rows on any node; worst case it fences a diverged node into a
snapshot resync (§8.4).

---

## 1. Grounding: the pre-implementation baseline (historical)

This section records the code state the design was written against;
DELETE has since landed, so statements here describing it as absent are
intentionally historical. Line numbers are anchors, not contracts;
function names are the contract.

### 1.1 There was no DELETE before this feature — anywhere

- `LogicalPlan` (`src/sql/plan.rs:31`) has `Create`/`Seal`/`Drop`/
  `Insert`/`Select` variants only, and `plan_statement`
  (`src/sql/plan.rs:1443`) has no `Statement::Delete` arm. The
  referenced-column walker already walks `SetExpr::Delete(_)`
  (`src/sql/plan.rs:798`) purely so nested DML in a set expression is
  visited before being rejected.
- The gateway already classifies a leading `DELETE` as `Class::Write`
  (`src/gateway/classify.rs:237`), and the `WITH … DELETE` word check
  (`src/gateway/classify.rs:204`) already routes CTE-wrapped deletes to
  the write class. **No gateway-classify change is needed.**
- `command_tag` (`src/pg/mod.rs:1443`) special-cases only `INSERT` to
  always print the row count; every other tag with `rows_affected == 0`
  prints the bare tag. PostgreSQL prints `DELETE 0`, so DELETE joins
  INSERT in the always-count branch (§15).
- `Error::SchemaChanged(String)` already exists (`src/error.rs:188`)
  and already maps to SQLSTATE `40001` (`src/pg/mod.rs:1187`). DELETE
  reuses it for exactly the race ATOMIC §12.3 prescribes for COPY:
  discard the whole statement, return a retryable `40001`, never apply
  a prefix. No new error variant is needed in v1.

### 1.2 The visible-watermark substrate DELETE inherits (ATOMIC A1/A2 — landed)

These are implemented on this branch and are load-bearing for DELETE:

- `DiskTable.visible` (`src/sql/catalog.rs:566-581`): a per-partition
  map of *published (visible) physical row counts*, seeded from
  `.schema`-adjacent checkpoint state at open and refreshed for
  read-only second-process opens (`src/sql/catalog.rs:649` region —
  the `visible_count` refresh). Statement snapshots in SELECT take
  their row bound from this map, so appends after a snapshot are
  invisible to that query. **`visible` stays the *physical* watermark
  under DELETE** (§4.4); DELETE adds a sibling map, it does not move
  this one.
- `PublishGate` + `publish_visible_batch` (`src/sql/catalog.rs`):
  the brief gate-held batch publish that makes a multi-partition
  statement appear all-at-once. DELETE publishes its tombstone map
  through the same gate discipline (§4.3), at the same cost class
  (one short in-memory swap per table, no I/O under the gate).
- `commit_guard` (`src/sql/catalog.rs:1227`): the per-table writer
  mutex held by standalone appends (`src/sql/exec.rs:1341`), by seal
  (`src/sql/catalog.rs:1171`), by close (`src/sql/catalog.rs:1656`),
  and by TX publish (`src/sql/tx.rs:746, 882, 1287`). DELETE takes it
  **only** for the final publish (§5.3) — never during the scan.
- The TX substrate (`src/sql/tx.rs`): `StagingTx`/`TxRegistry` with a
  blocked-applied watermark (`blocked_before`, `tx_rebuild_blocked`
  `src/sql/tx.rs:236`), `apply_tx_chunk`/`apply_tx_commit`/
  `apply_tx_abort` (`src/sql/tx.rs:561, 828, ~790`), deferred
  seal/close draining (`tx_drain_pending` `src/sql/tx.rs:1122`,
  `tx_must_defer_seal` `src/sql/tx.rs:1101`), the `TxOutcome` map
  (`Engine.tx_outcomes`, `src/sql/tx.rs:45`), and the
  `set_tx_fault` injection hook (`src/sql/tx.rs:80`) that DELETE's
  fault hook mirrors (§24, task 12). `CURRENT_SCHEMA_VERSION = 1`
  (`src/sql/tx.rs:38`).
- WAL record kinds: `KIND_TX_BEGIN = 10` … TX_COMMIT/ABORT = 10–13
  (`src/repl/record.rs:36`), `TX_CHUNK_MAX_PAYLOAD = 64 KiB`
  (`src/repl/record.rs:48`), `TxPurpose` today has only `Copy`
  (`src/repl/record.rs:89`). DELETE adds its own kinds (§8.1) and a
  `Delete` purpose (or a generalised registry — implementer's choice,
  §22).

### 1.3 What is **not** landed on this branch (dependencies, stated explicitly)

- **A3 (atomic COPY frontend) is not landed.** `src/pg/copy.rs:4-9`
  still documents chunk-commit semantics ("If a later chunk fails,
  earlier chunks stay committed"). DELETE does not depend on A3 for
  correctness — a COPY in flight is just an appender whose rows land
  beyond any DELETE snapshot (§11) — but the *statement-snapshot*
  wording in §2 must be read with whichever COPY semantics is live
  when DELETE ships. Prefer landing DELETE after A3 so both features
  share the "one statement, one publish" story; nothing in this design
  breaks if it lands before.
- **A4 (snapshot manifest `visible`/`open_tx`) is not landed.**
  `is_skipped_rel` in `src/repl/snapshot.rs` has no staging-skip logic
  yet. DELETE's snapshot rules (§14) are written to be safe *without*
  A4 (interim unconditional staging skip) and correct *with* A4
  (manifest lists the open DELETE tx so its staging is excluded by
  name). Task 11 does the A4-shaped integration.
- **Phase B (ALTER TABLE) is not landed.** `ColumnDef` is
  `{ name, ty }` only (`src/types.rs:229`); there are no column
  ids/defaults, no `.schema` v2, no per-handle `schema_version`.
  DELETE is designed to work at schema v1 today, and §22 specifies the
  two Phase-B obligations (generation-pointer carry-forward and WAL
  kind-number coordination) that ALTER must honour when it lands.
- ATOMIC reserves WAL kinds 14–16 for ALTER. If DELETE lands first it
  takes 14–17 and ALTER shifts; if ALTER lands first DELETE takes
  17–20. **The numbering is a merge-order decision for the owner**
  (§23, decision D11); this document names kinds symbolically and
  assigns numbers at implementation time by whoever lands second.

### 1.4 Partition storage facts DELETE relies on

- **Generations.** A partition's columns live either in the partition
  root (legacy generation 0) or in a `gen-<n>` subdirectory named by
  the `CURRENT` marker file. `resolve_storage_dir`
  (`src/partition.rs:45`) finds the live generation;
  `flip_current` (`src/partition.rs:101`) atomically repoints it
  (temp file + fsync + rename + dir fsync, `atomic_write_current`
  `src/cluster.rs:403`). Seal (§1.5) is the only in-tree writer that
  flips generations today. **A DELETE pointer binds to a generation
  name** (§4.2) — this binding is load-bearing *locally* (§4.5): it
  detects a flip on the same node. It is **not** a cross-node identity:
  generation numbers come from local state (`next_generation`,
  `src/cluster.rs:417-427` counts up from whatever `CURRENT` names
  *here*), so two nodes routinely hold the same layout as `gen-1` vs
  `gen-3` or not at all. Cross-node fencing uses the layout descriptor
  of §4.6, never the generation name.
- **Recovery truncation.** `recover_partition_dir_inner`
  (`src/partition.rs:1023`) truncates every column file to the
  min-length row count on open, validates `.parted`/`.gidx`, and is
  run read-only-first (a corrupt partition is left byte-for-byte
  intact). DELETE adds its validation *after* this pass (§18) and
  never weakens it.
- **COPY journals.** `<root>/.tx/` holds length+CRC-framed journal
  records (`JOURNAL_FRAME_MAX` `src/partition.rs:431`), rolled forward
  by `recover_copy_journals` (`src/partition.rs:679`) from
  `Database::recover_all` (`src/database.rs:716`), with orphan staging
  GC in `cleanup_tx_staging` (`src/partition.rs:387`). Standalone
  DELETE reuses this framing and recovery slot (§7), it does not
  invent a second journal format.
- **Snapshot clones.** `Partition::snapshot_clone`
  (`src/partition.rs:1371`) shares mmaps/caches but carries a fresh
  row-count watermark. DELETE's per-query deleted state rides the same
  snapshot (§10.1): a query that started before the DELETE publish
  finishes against the pre-delete map, exactly as it finishes against
  the pre-append watermark.

### 1.5 Seal, `.parted`, `.gidx`, `.attrs` facts

- `seal_partition_dir` (`src/cluster.rs:453`) rewrites a partition
  into a new generation sorted by `(sym_id, ts, old_pos)`
  (`compute_perm`, `src/cluster.rs:98-102`), writes `.parted`
  (`PARTED_MAGIC = b"ESUYOPD1"`, `src/attributes.rs:626`) describing
  per-symbol contiguous slices `[offsets[s], offsets[s+1])` over body
  rows `[0, body_rows)` with an unclustered tail
  `[body_rows, total)`, fsyncs, then flips `CURRENT`. The permutation
  is a total order *over its inputs* — same input position order,
  same local symbol-id assignment, same seal timing ⇒ same output.
  None of the three inputs is replicated state today (§1.7), so seal
  output is **not** byte-identical across nodes in general. DELETE
  therefore neither re-derives layouts on followers nor assumes them:
  layout is made replicated (§8.4.3) and verified by descriptor
  (§4.6/§8.4.5).
- Streaming seal (`compute_perm_streaming`) is peak-memory-bounded and
  measured at 8.15M rows/s @100M rows, peak RSS 1,158 MB
  (`docs/CLUSTERING.md:100-102`). That number is DELETE's rewrite-cost
  yardstick in §3.
- `.gidx` grouped indexes (`GroupIndex::save/load`,
  `src/attributes.rs:473, 508`) map symbol → sorted *physical* row
  positions; they are validated on load and rebuilt, never trusted
  blindly. `.attrs` persists the `sorted` flag (designated timestamp
  non-decreasing; maintained incrementally on append, sticky-false).
  Both are **positional** structures — the fact that tombstones never
  move rows (§4.5) is what keeps them valid.
- Sealing a partition holds `commit_guard` for its whole duration
  (`src/sql/catalog.rs:1171`). That is a pre-existing stall class for
  INSERTs; DELETE's design goal is to not add a second one (§3.4).

### 1.6 Dictionary, types, scan primitives

- `SymbolDictionary::intern` (`src/symbol.rs:377`) appends monotonically;
  ids are never renumbered. `SymSnapshot` is the immutable read view
  used by planning/pruning. DELETE interns nothing and deletes nothing
  from the dictionary (§13).
- Column widths (`ColumnType::width`, `src/types.rs`): Bool 1 B,
  Symbol 4 B, everything else 8 B. These fix the §3 cost model.
- Scan primitives DELETE reuses verbatim: `CHUNK_ROWS = 262_144`
  (`src/sql/exec.rs:54`), `where_mask`/`eval_tri` over `ChunkView`
  (`src/sql/exec.rs:128`), referenced-column pruning, and
  `prune_from_where` (`src/sql/exec.rs:2650`) for partition pruning
  (including its unknown-symbol shortcut: equality/IN on a symbol the
  dictionary has never seen prunes every partition).
- Raft `pipeline_reserve` (`src/sql/exec.rs:1417`) reserves positional
  `start_row`s from **physical** counts. Tombstones never change
  physical counts, so INSERT reservation is untouched by DELETE — the
  mechanical core of §11. Note the limit of count-based reasoning,
  central to §1.7: counts are layout-*independent* (seal permutes,
  never adds/removes), so count agreement between nodes proves
  nothing about position agreement. Every positional mechanism below
  is audited against that distinction.

### 1.7 Physical layout is node-local today (verified — the review flaw)

This is the fact the rest of the design is bent around. Verified in
code on this branch:

1. **Auto-seal is process-local and best-effort.** `Table::append`
   (`src/table.rs:947`) calls `maybe_auto_seal_older` when the date is
   not in *this process's* writer cache (`first_for_date`,
   `src/table.rs:961-966`). The writer cache is LRU-evicted
   (`evict_writers_locked`, `src/table.rs:831`) and empty after
   restart, so identical append histories seal at different
   `body_rows` — or not at all — on different nodes.
   `maybe_auto_seal_older` (`src/table.rs:1038-1071`) then seals
   every older unsealed, unclosed partition via `seal_partition_dir`
   and **discards the result** (`let _ =`, `src/table.rs:1069`): a
   failed seal leaves that node unsealed, silently. Replicated apply
   reaches the same code: `apply_append` → `append_columns_data`
   (`src/sql/catalog.rs:1516`) → `Table::append`, so *followers
   auto-seal locally during apply*, unlogged.
2. **Logged seals can be deferred, lost, or skipped.** In
   `apply_kind_locked` (`src/repl/apply.rs:236-267`) a
   `SealPartition` arriving while an in-place TX tail is open is
   deferred to an in-memory list (`pending_seals`,
   `src/sql/tx.rs:147-148, 1105-1109`); an invalid seal is skipped
   with an `eprintln!` (`src/repl/apply.rs:262-264`), as is a
   deferred seal at drain time (`src/sql/tx.rs:1165-1167`). The
   blocked-watermark clamp (`durable()`, `src/repl/state.rs:587-592`,
   persisted at `src/repl/state.rs:392`) keeps persisted
   `applied_seq` below an open TX, so replay usually re-derives the
   deferral — but the drain-time skip is permanent once persisted
   past, and a snapshot whose manifest seq is the in-memory
   `applied_seq` (`src/repl/snapshot.rs:108`) can include a deferred
   seal's seq over a still-unsealed tree, stranding it. `ClosePartition`
   has the same skip shape, worse: an invalid seal there skips the
   *whole close* (`src/repl/apply.rs:222-232`), while a valid close
   *seals* the partition (`src/table.rs:1238-1245`) — so one logged
   record is a layout event whose application is node-optional.
3. **Seal output depends on local dictionary ids.** The permutation
   sorts by `(sym_id, ts, old_pos)` (`src/cluster.rs:99-102`): symbol
   *ids*, interned node-locally, plus old position as tiebreak. Two
   nodes sealing the same nominal rows at the same nominal time can
   still produce different physical orders if their dictionaries
   assign ids differently (pre-replication histories, snapshot mixing,
   replay healing at `src/repl/apply.rs:393-396` all permit it).
4. **Generation names are local counters** (`next_generation`,
   `src/cluster.rs:417-427`) — see §1.4. The existing `.deleted`
   binding idea (generation name) therefore cannot fence cross-node.

**Consequence:** any mechanism that ships leader-computed *physical
positions* to followers — the original §8 draft — can delete wrong
rows on a diverged follower, and after failover that is the
authoritative data. §8.4 replaces it.

**Pre-existing positional hazards found while verifying** (not caused
by DELETE; reported here because the layout regime of §8.4.3 must fix
or fence each, and task 5b owns the fixes):

- **TX abort truncation vs auto-seal — wrong today.**
  `tx_discard_registered` truncates an in-place tail to the recorded
  `start_row` (`src/sql/tx.rs:740-750`); startup recovery does the
  same (`src/sql/tx.rs:1285-1291`). Both assume nothing permuted the
  partition since. Logged seals defer correctly
  (`tx_must_defer_seal`, `src/sql/tx.rs:1101-1103`, consulted at
  `src/repl/apply.rs:211, 245`), but **auto-seal bypasses the registry
  entirely** (`Table` has no engine/TX reference; `src/table.rs:1038`)
  and standalone `seal_partition_date` (`src/sql/catalog.rs:1125`)
  checks no TX either. Sequence: in-place COPY tail lands in older
  partition D → INSERT to newer date first-for-date seals D (any
  node, incl. a follower mid-COPY) → COPY abort cuts the *sealed*
  file at the old `start_row`, keeping/discarding the wrong rows
  silently (watermark follows actual count, `src/sql/catalog.rs:1590`).
  Commit instead survives *logically* (seal preserves the row set;
  count checks at `src/sql/tx.rs:906-918` pass) — abort is the
  corrupting path. Leader layer-3 rollback truncation
  (`src/repl/apply.rs:1164-1167`) has the same shape for
  multi-date batches on clustered tables.
- **Segment merge truncation — same class.**
  `merge_segment_into_live` truncates live files to the allocated
  `start_row` (`src/partition.rs:341`, allocation persisted at
  `src/sql/tx.rs:1008`). A seal between allocation and merge redo
  makes that cut land in permuted order; with post-seal tail appends
  in the body, the kept prefix can be the wrong row set at commit.
- **Replay overlap verification — robust, by design.**
  `verify_overlapping_prefix` (`src/repl/apply.rs:459-506`) already
  handles local seal divergence: sealed-local partitions multiset-
  verify the body via `.parted` slices (`verify_sealed_overlap`,
  `src/repl/apply.rs:548-577` split at local `body_rows`, tail
  positional). Sealed-earlier/later/unsealed followers all verify
  legitimate replays correctly, because appends are count-positional
  and seal preserves counts. Its residual dependence is *detection*:
  `sealed_parted_index` (`src/repl/apply.rs:512-541`) must find the
  local `.parted` (config cluster col or persisted `.attrs` line);
  a sealed partition neither source describes falls into the
  positional branch and false-rejects as `CorruptLog`. Not a
  wrong-rows hazard; a wedged-replay hazard. DELETE's fence (§8.4.5)
  must not reuse that skip logic — layout mismatch is a fence, never
  a positional guess.

---

## 2. PostgreSQL semantics contract (normative)

### 2.1 Syntax v1

Supported, exactly:

```sql
DELETE FROM <table> [AS <alias>] [WHERE <condition>] [RETURNING <select-items>]
```

- `DELETE FROM t`, `DELETE FROM ONLY t` is **rejected** (no inheritance
  in this engine); a bare `DELETE t …` (MySQL form, `FromTable::
  WithoutKeyword`) is accepted and treated identically — sqlparser
  gives us both for free (`FromTable` `ast/mod.rs:3333`, `Delete`
  struct `ast/dml.rs:333`: `delete_token`, `tables`, `from`,
  `using`, `selection`, `returning`, `output`, `order_by`, `limit`,
  `settings`, `on_cluster`, `optimizer_hints`).
- The `WHERE` condition is planned with the same rules as a SELECT
  `WHERE` over the target table: same expression surface, same
  parameter (`$n`) support, same rejections (aggregates, window
  functions, subqueries over other tables are `Error::Unsupported` at
  plan time, exactly as in `plan_query`). No `JOIN`/`USING`, no
  multi-table delete (`Delete.tables` non-empty → unsupported).
- `RETURNING` projects over the deleted rows with the same surface as
  `INSERT ... RETURNING`: column lists, `*`, `t.*`, arbitrary expressions
  and aliases. It is planned against the target table's (possibly
  aliased) columns, and result types come from the planned expressions.
  Aggregates/windows in RETURNING are `Error::Unsupported` (no per-row
  meaning). The rows returned are the rows this statement newly deleted
  — never rows inserted after the statement snapshot, never rows a
  previous DELETE had already tombstoned (§2.4).
  A result above the documented memory cap is rejected before the commit
  marker (§19), so nothing is deleted.
- **Rejected in v1** (`Error::Unsupported`, never a silent no-op):
  `USING`, `ORDER BY`/`LIMIT` (MySQL forms), `OUTPUT`,
  hints. These are owner decision D10 (§23) — the recommendation is to
  reject loudly rather than approximate.
- One target table only. `DELETE FROM t AS x WHERE x.col = …` works:
  the alias from `TableFactor` is registered in the plan scope the
  same way SELECT aliases are, and column references may use it.
  Unqualified and table-qualified (`t.col`) references work as in
  SELECT.

### 2.2 Statement snapshot — the semantic centre of the design

> **A DELETE deletes rows that (a) were visible when the statement
> started, and (b) satisfy the predicate. Rows inserted after the
> statement started survive the DELETE even if they match the
> predicate. Re-running the DELETE catches them.**

Mechanically: at statement start the executor captures, per partition,
`snapshot_end` = the partition's published *physical* visible count
(`DiskTable.visible`, §1.2). The scan considers only physical rows
`[0, snapshot_end)`. Rows at positions `≥ snapshot_end` — whenever they
were appended, by INSERT, COPY, or WAL replay — are outside the
statement's universe.

This matches PostgreSQL's read-committed semantics closely enough for
this engine: in PostgreSQL a concurrent INSERT's rows are not visible
to the DELETE's snapshot and survive; a concurrent UPDATE of a matched
row would re-check the predicate (EvalPlanQual), but this engine has
no UPDATE, so there is nothing to re-check. It also matches the
engine's existing INSERT story symmetrically: every statement sees a
watermark, never a moving target.

Consequences, all intended:

1. **No lock coupling to INSERT.** The scan holds no lock INSERT needs
   (§11). The snapshot is a number per partition, captured in O(P)
   time under one brief gate hold / one `visible` map clone.
2. **Replicated determinism.** The leader captures `snapshot_end`s,
   scans, and ships bitmaps. Followers never reconstruct the snapshot
   from their own (possibly behind) watermarks (§8.4).
3. **Idempotent retry.** `DELETE FROM t WHERE p` run twice: the second
   run deletes only rows inserted between the runs (plus any rows the
   first run's snapshot missed). This is the documented operator idiom
   for "delete until gone": `DELETE …` in a loop until `DELETE 0`.
4. **COPY is just an appender.** Whether COPY is chunk-commit (pre-A3)
   or atomic (post-A3), its rows land at positions beyond any
   concurrent DELETE's `snapshot_end` and survive (§12 matrix).

### 2.3 Atomic visibility

No reader — local SELECT, follower, gateway client, another Raft
node — ever observes a *prefix* of a DELETE. Before the publish moment
the statement has deleted nothing; after it, it has deleted everything
it will ever delete. This is the same all-at-once guarantee ATOMIC §2
gives COPY/ALTER, implemented by the same trick: all per-partition
effects are staged invisibly (bitmap files / in-memory staging), one
durable marker commits, then one gate-held map swap publishes all
partitions together (§5.3, §6, §8.3).

A SELECT whose snapshot was taken before the publish keeps seeing the
pre-delete rows for its whole duration (§10.1) — snapshot isolation
for readers, statement atomicity for the writer. There is no
read-committed "see some partitions deleted, some not" window.

Replicated application is additionally conditional on layout identity
(§4.6, §8.4.5): a node whose physical layout descriptor does not match
the commit's **fences and resyncs from snapshot instead of applying** —
it never exposes a half-applied or wrongly-applied DELETE, and it
converges to the leader's logical state via the snapshot. The
statement's logical effect is identical on every node; only the
*timing* of a diverged node's convergence differs.

### 2.4 The command tag: always `DELETE n`

`DELETE n` where `n` = rows **newly** deleted by this statement:
matched rows below `snapshot_end` that were not already tombstoned by
a previous DELETE. (Re-deleting an already-tombstoned row is a no-op
and does not inflate the count — PostgreSQL counts rows removed from
the visible table, and a tombstoned row was already removed from it.)
`DELETE 0` prints the count (§1.1, §15). A DELETE that matches nothing
writes **no files and no log records beyond Begin/Abort** (§6.4) and
still returns `DELETE 0`.

### 2.5 Errors and cancellation

| Situation | Result |
|---|---|
| Unknown table / column, type error in predicate | Existing planner errors, before any staging |
| `RETURNING`/`USING`/`LIMIT`/joins/hints | `Error::Unsupported` at plan time |
| Cancelled (pgwire cancel / `CancelToken`) during scan | Statement aborted, **zero rows deleted**, staging cleaned up; cancel checked between chunks (the `CHUNK_ROWS` cadence the SELECT kernels already use, `src/sql/exec.rs:9197` et seq.) |
| Cancelled after the commit marker is durable | Statement **commits** and reports `DELETE n` — the marker is the point of no return, exactly as in ATOMIC's COPY (a cancel racing the publish cannot un-publish) |
| Schema change (ALTER) races an in-flight DELETE | Whole DELETE discarded, `SchemaChanged` → SQLSTATE `40001`, retryable (§12) |
| Table dropped mid-DELETE (replicated) | Commit applies as a poison-skip no-op per the TX outcome discipline (§8.3); standalone, the drop cannot interleave with the delete lock (§12) |
| Crash at any point | §18 crash matrix: either pre-marker (nothing deleted, orphans GC'd) or post-marker (roll-forward completes the DELETE) |
| DELETE on a `.closed` partition | **Allowed** — `.closed` blocks appends only (§13.3) |

Transactions: the engine is autocommit-only today (`BEGIN` sets status,
`ROLLBACK` undoes nothing — ATOMIC §1.3, `src/pg/mod.rs:1871-1902`). A
DELETE inside an explicit `BEGIN` is therefore just an atomic
statement that has already happened if `ROLLBACK` follows; this design
does not change transaction semantics and claims no rollback support.
The statement's own atomicity (§2.3) is unconditional.

---

## 3. Mechanism decision: tombstone bitmap + background vacuum

Two pure mechanisms were considered, plus the hybrid that is
recommended. The owner priority — **read and write performance matter
equally, live INSERTs must keep flowing, engine target is kdb+** —
decides this section; §3.5 then prices the read degradation the
recommendation accepts and the vacuum policy that bounds it.

### 3.1 Candidate A — rewrite affected partitions into a new generation

Scan survivors, write them to a fresh generation directory, flip
`CURRENT`. This is the seal machinery (`seal_partition_dir`) minus the
permutation, and it is also exactly what kdb+ on-disk practice does
offline (§21).

Costs and problems:

- **Write amplification is total.** Every affected partition is read
  fully and rewritten (minus deleted fraction) on the statement path.
- **+28 GB transient disk per 1B-row table** (§3.3): old generation,
  new generation, and the staging copy coexist until the flip and
  cleanup. On a disk-bounded host this is the binding constraint.
- **The live-INSERT tail problem (fatal in v1 form).** While the
  rewrite runs, INSERTs append to the *old* generation's tail (§1.6:
  appends are positional at the physical end). The rewrite copied rows
  `[0, snapshot_end)`; rows appended during the rewrite live only in
  the old generation. Flipping `CURRENT` to the new generation would
  silently drop them. The fix — copy the tail
  `[snapshot_end, current)` into the new generation under
  `commit_guard` at flip time — reintroduces exactly the long
  gate-held merge this design exists to avoid, now on the INSERT path:
  a DELETE of a 100M-row partition stalls INSERTs for the tail-copy
  duration, and every follower must either recompute the survivors
  (CPU ×N nodes, minutes of apply lag) or receive ~35 GB of survivor
  columns through the WAL (§3.3). **Rewrite-at-statement-time is
  rejected primarily on this**: it makes a DELETE's cost land on
  concurrent INSERTs and on replication, violating the owner's first
  priority.
- Partial mitigation exists (restricting rewrite to *closed/sealed*
  partitions, where no tail can grow) — that mitigation is exactly the
  vacuum path of the hybrid, where it belongs (§9).

### 3.2 Candidate B — tombstone bitmap (recommended commit mechanism)

Scan only the predicate's referenced columns, record matching
*physical positions* as bits, publish the bitmap. No column file is
touched; physical layout, `.gidx`, `.parted`, `.attrs`, ribbon of
`CURRENT` generations all stay exactly as they are (§4.5).

- **Commit cost is O(P) pointer flips + one map swap** (§3.3),
  independent of table size. The expensive part (the scan) is
  read-only, lock-free, chunked, and cancellable.
- **Replication cost is 1 bit/deleted-candidate row** (§8): the
  follower applies bytes, never re-evaluates, and chunked applies let
  INSERT records interleave (§8.2). There is no tail-merge problem
  because rows never move *within a layout* (§4.5). **Condition:** positions are only
  meaningful under the commit's layout descriptor (§4.6). Making
  physical layout itself replicated state (§8.4.3) plus fencing on
  descriptor mismatch (§8.4.5) is mandatory, not optional — without
  it this candidate silently deletes wrong rows on diverged followers
  (§1.7). The descriptor check is O(1) metadata per partition; the
  fence path (snapshot resync) is the priced exception, compared
  against alternatives in §8.4.2.
- **The debt is read-side and space-side, both bounded and both
  owned by vacuum (§9):** tombstoned rows occupy disk until vacuum
  rewrites them away, and selective reads must filter them until
  then. §3.5 prices this honestly; it is the price of the write path
  staying free, and the owner's "read = write importance" is honoured
  by making vacuum aggressive (§9.3 thresholds), not by making DELETE
  slow.

### 3.3 Cost model at 1 billion rows

Assumed shape (state assumptions, argue with them): one table,
`ts` timestamp (8 B) + `sym` symbol (4 B) + `px` float (8 B) + `qty`
long (8 B) = **28 B/row → 28 GB** at 1B rows; daily partitions,
P = 3650 partitions for 10 years, ~274k rows/partition. Predicate:
`px > 100` (one referenced column) unless stated. Speeds are this
engine's measured ones: warm full `px` scan 1.35 s @1B
(`BENCHMARKS.md`), streaming seal 8.15M rows/s @100M (§1.5).

| Cost | A: rewrite per statement | B: tombstone (recommended) |
|---|---|---|
| Bytes read | 28 GB (all columns) ≈ 122 s @ seal speed over 1B rows; 1.35 s lower bound if only streamed, but generation write forces column-at-a-time full passes | Predicate columns only: `px` 8 GB warm ≈ **1.35 s** @1B; with a symbol predicate, dictionary resolves the symbol set first and most partitions prune without touching data (§5.2) |
| Bytes written | (1−f)·28 GB survivors (f = fraction deleted) | Bitmap total 1B bits = **125 MB** (whole table); ~34 KB/partition. Plus P small pointer files |
| Replication bytes | Survivors through WAL ≈ (1−f)·28 GB — **infeasible**; or per-node recompute: minutes of follower apply lag, N× CPU | Bitmap chunks **125 MB** total through the log; followers write files, no scan. Descriptor mismatch (diverged layout, §1.7) ⇒ fence + snapshot resync instead — exception path, priced in §8.4.2 |
| Commit latency (publish moment) | Generation flip O(1) per partition, **but** tail-merge under `commit_guard` before it (§3.1) — unbounded INSERT stall | O(P) pointer renames (~3650 × ~50 µs ≈ 0.2 s of I/O, **no locks held**) + one gate-held map swap (µs) |
| INSERT stall | Tail-merge duration (seconds–minutes on hot partitions) | **Zero.** Scan holds no lock INSERT needs; publish swap is O(P) pointer-sized entries |
| Transient disk | Old + new generation + staging ≈ **+28 GB** | Staging bitmaps ≤125 MB; old bitmap orphaned by a successor ≤ previous size |
| Space after | 0 waste immediately | f·28 GB waste until vacuum (§9); vacuum reclaims partition-at-a-time (274 MB rows per daily partition) |
| Read cost after | Baseline immediately | Degraded until vacuum (§3.5); kernels decline to the masked generic path on bitmap-intersecting ranges |
| Failure surface | Half-written generation, flip races with appends | Orphan bitmaps (GC'd); pointer/gen/layout mismatch (validated, §18); diverged follower fences to snapshot, never mis-applies (§8.4.5) |

For a symbol-equality predicate the gap widens further in B's favour:
`prune_from_where` (§1.6) already skips partitions where the symbol
cannot occur, and `PartedIndex::slices_for` narrows the scan to the
symbol's slice in sealed partitions (§10.2) — the scan touches a
fraction of the `px` bytes A would rewrite.

### 3.4 Why the hybrid: tombstone commit + vacuum rewrite

Candidate B alone leaks space and degrades reads forever; candidate A
alone stalls INSERTs and replication today. The hybrid assigns each
cost to the path that can bear it:

- **Statement path (latency-critical, user-visible): tombstone.**
  Scan predicate columns, ship bits, flip pointers. Nothing an
  INSERT, a follower, or a reader waits behind except the µs publish
  swap.
- **Background path (throughput, nobody waiting): rewrite.** Vacuum
  performs exactly candidate A's rewrite — but partition-at-a-time,
  off the statement path, on partitions where it is provably safe
  (sealed/closed: no tail can grow), and **for free at seal time**,
  because seal already rewrites the partition (§9.1). This is the
  online version of kdb+'s offline two-phase practice (§21): mark,
  then rewrite later, except esuyo never needs downtime for it.

### 3.5 The read-degradation debt, priced (and the vacuum policy that bounds it)

Honesty about B's cost: until vacuum runs, a partition with a
tombstone bitmap forces selective queries off their fastest kernels
onto the masked generic path (§10.2), and `count(*)` needs the live-count
computation (§4.4). Estimates to validate in task 13, anchored on
`BENCHMARKS.md` (grouped-index on/off on a selective query: 0.5 ms vs
2.9 ms — a ~6× kernel-speed ratio on index-assisted paths):

- Selective point/range queries on a tombstoned partition: **3–10×**
  slower than the same query post-vacuum, scaling with tombstone
  density in the scanned range (a bitmap whose bits are all outside
  the range is free — the `any_deleted_in(range)` gate, §10.2).
- Full-scan aggregates (`sum(px)` over everything): mask-check is one
  bitmap test per row against a sequential scan already memory-bound;
  expect **≤1.2×**. The bitmap is cache-resident (34 KB/partition).
- Space: f·28 GB until vacuum. At f = 10% that is 2.8 GB — noticeable,
  not dangerous; at f = 90% on a closed partition it is 25 GB of
  corpses and vacuum-on-close (§9.2) should already have fired.

Vacuum policy (§9.3): auto-vacuum when a partition's tombstone waste
exceeds **both** 20% of its physical size **and** 10 MB absolute
(recommended defaults, owner decision D2); vacuum-on-seal and
vacuum-on-close unconditionally (the rewrite there is already paid
for). Read degradation is therefore bounded in *time* by the vacuum
sweep cadence and in *space* by the thresholds — the same posture as
PostgreSQL's autovacuum, which this engine's operators will recognise.

---

## 4. On-disk layout and in-memory state

### 4.1 Files (all in the partition root, never in the generation dir)

Per partition `<root>/<date>/<table>/` (the partition *root* — the
directory holding `.schema`, `.closed`, `CURRENT`, and the generation
subdirectories):

| File | Meaning |
|---|---|
| `.del-<txid>.bm.tmp` | Staging bitmap while the scan runs. Never visible, never referenced by a pointer, excluded from snapshots (§14), GC'd on recovery if unreferenced (§18). |
| `.del-<txid>.bm` | Published-candidate bitmap (fully written + fsynced, ready for the pointer flip). Raw bit-packed bytes, **no header**: length and CRC live in the pointer (§4.2), so the file is mmap-able directly as bits. |
| `.deleted` | The pointer: one line of text (§4.2). The **only** file that makes a bitmap live. Rewritten by temp-write + fsync + rename + dir fsync, the `atomic_write_current` discipline (`src/cluster.rs:403`). |
| `.layout` | The partition's layout descriptor (§4.6): epoch, `body_rows`, `.parted` CRC, dictionary CRC at seal. Written by the *single* generation-flip path (§4.6) in the same publish as `CURRENT`; read at open/Begin/Commit validation. Absent on pre-upgrade partitions (bootstrap derives it, §8.4.7). |

Why the partition root and not the generation directory: the pointer
must survive the scan/write phases regardless of which generation
`CURRENT` names, and its *generation binding* (§4.2) is what makes it
safely ignorable when a seal/vacuum flip supersedes it (§4.5). Putting
bitmaps in the generation dir would give them the generation's
lifetime for free but would force successor DELETEs (which OR into the
bitmap, §5.4) and read-only opens to resolve generations before they
can even find the bitmap — rejected.

Fsync discipline: staging `.bm.tmp` is written chunk-wise during the
scan (no fsync per chunk — a crash loses only uncommitted staging,
which is GC'd), then `fsync` + rename to `.del-<txid>.bm` + dir fsync
**before** the commit marker (§6.2/§8.3). The marker is the durable
authority; flips after it are roll-forward redo (§18). cleanup of
superseded `.bm` files happens after publish and is best-effort
(their loss is never corruption — the pointer names the live one).

### 4.2 Pointer format (`v1`)

One line, space-separated, newline-terminated — deliberately the same
textual style as `CURRENT` and `.attrs`, hex CRC included:

```
v1 <txid> <gen_name> <layout_epoch> <body_rows> <parted_crc> <dict_crc> <snapshot_end> <deleted_count> <bitmap_len> <crc32c_hex>
```

- `txid`: the DELETE transaction that produced this bitmap
  (audit + orphan GC identity).
- `gen_name`: basename of the storage directory the bitmap's
  positions refer to (`gen-3`, …) or `-` for legacy generation 0
  (columns in the partition root). This is the **local binding**
  (§4.5) — a same-node flip guard only, never a cross-node identity
  (§1.4).
- `layout_epoch`, `body_rows`, `parted_crc`, `dict_crc`: the layout
  descriptor (§4.6) under which the bitmap's positions are defined.
  A pointer is live only if the full descriptor still matches the
  partition's `.layout`; mismatch ⇒ inert (locally) / fence
  (replicated apply, §8.4.5).
- `snapshot_end`: rows `[0, snapshot_end)` were scannable; bits at
  positions `≥ snapshot_end` are always 0 (successor ORs preserve
  this, §5.4).
- `deleted_count`: total bits set below `snapshot_end` (popcount —
  stored so `count(*)` and vacuum thresholds are O(1), and validated
  against the bitmap on load, §18).
- `bitmap_len`: byte length of `.del-<txid>.bm`, or **0 for
  whole-partition mode** (§5.5): no bitmap file exists, every row
  below `snapshot_end` is deleted by definition. `deleted_count ==
  snapshot_end` in this mode.
- `crc32c_hex`: CRC-32C of the bitmap bytes (`0` when `bitmap_len ==
  0`), the same checksum family the WAL/journal framing uses.

Bitmap bit order (normative): physical row `i` ⇒ byte `i / 8`, bit
`1 << (i % 8)` (LSB-first). Length `ceil(snapshot_end / 8)`, except
that a successor DELETE with a larger `snapshot_end` extends the
bitmap with zero bytes beyond the old length (§5.4) — positions never
shift, so extension is always safe.

### 4.3 In-memory state: the deleted map

`DiskTable` gains a sibling to `visible` (§1.2):

```rust
/// date -> live tombstone state for that partition
deleted: RwLock<BTreeMap<Date, Arc<DeletedState>>>

struct DeletedState {
    txid: u64,
    gen_name: String,          // "-" = legacy gen 0 (local guard only)
    layout: LayoutDesc,        // §4.6 descriptor the positions refer to
    snapshot_end: usize,
    deleted_count: usize,      // bits set below snapshot_end (or snapshot_end in whole mode)
    bitmap: Arc<[u8]>,         // empty in whole-partition mode
}
```

- **Seeding:** at `DiskTable` open, pointers are read per partition
  (the same pass that seeds `visible`), bitmaps are mmap'd/read into
  `Arc<[u8]>` and validated (§18). A pointer whose `gen_name` ≠ the
  live generation **or whose layout descriptor ≠ `.layout`** is
  **inert**: seeded as absent, file GC'd (§4.5). `DiskTable` also
  caches the current `LayoutDesc` per partition (refreshed by the
  seal/vacuum/ALTER flip paths, §4.6), so Begin/Commit validation is
  an in-memory tuple compare, never a file read on the hot path.
- **Publish:** the executor builds the new per-partition entries
  (successor = OR of old bitmap extended to the new `snapshot_end`,
  §5.4) off-lock, flips the pointer files (§6.2), then swaps the map
  entries under one brief publish-gate hold — the `publish_visible_batch`
  pattern with a different payload. Readers never see a torn map:
  `DeletedState` is immutable behind `Arc`, so a query snapshot (§10.1)
  pins the exact map it started with.
- **Read-only second processes:** the refresh that already re-reads
  `visible` for read-only opens (`src/sql/catalog.rs:649` region) is
  extended to re-stat `.deleted` files and reload changed bitmaps.
  A read-only process therefore observes DELETEs without a restart,
  with the same freshness caveat `visible` already carries (§14.3).
- Cost: one pointer-file + bitmap read per partition **at open/refresh
  only**; steady-state queries touch only the in-memory `Arc`.

### 4.4 Physical vs live counts

- `DiskTable.visible` remains the **physical** published watermark —
  appends, `pipeline_reserve`, and WAL replay keep reasoning about
  physical positions exactly as today. DELETE never moves it.
- Live rows visible to a snapshot ending at `end` in a partition with
  state `D`:
  `live = end − popcount(bitmap[0..min(end, D.snapshot_end)))`
  (whole mode: `live = max(0, end − D.snapshot_end)`).
  `count(*)`'s fast path and pgwire stats use this; task 4
  audit every `row_count_for_date`-style caller and classify it
  physical (keep) vs live (adjust). The audit is a named deliverable,
  not a hope.
- The command-tag count (§2.4) is computed during the scan as newly-set
  bits, never derived by diffing totals after the fact.

### 4.5 Positions never move (within a layout) — why structures stay valid

Tombstoning marks rows *in place*; physical position `i` keeps meaning
"the i-th row of *this layout*" — the ordering established by the last
layout event (seal/vacuum/ALTER rewrite) plus appends since. The
qualifier matters: positions are **per-node physical**, not logical
row identities (§1.7). A bitmap is meaningless except relative to a
layout descriptor, which is why every pointer and every
`DeleteCommit` carries one (§4.6). Within one layout on one node:

- `.gidx` position lists remain correct **supersets** (they may name
  tombstoned rows; readers intersect, §10.2).
- `.parted` slices remain correct **ranges** (a slice may contain
  tombstoned rows; kernels decline or filter within the slice, §10.2).
  `body_rows` is unchanged.
- `.attrs` `sorted` is unchanged (deleting rows from a non-decreasing
  sequence leaves it non-decreasing).
- `CURRENT` generations are untouched by the statement itself.

**Generation binding is the safety valve.** Seal and vacuum rewrite
rows into a *new* generation where positions change (survivors
compacted, possibly permuted). A pointer naming the old generation
would be garbage after the flip — so the pointer's `gen_name` makes
it **inert** the moment `CURRENT` moves: readers resolve the pointer
against the live generation on every load and ignore (then GC) a
mismatch. Correctness then depends on seal/vacuum honouring one rule:

> **Anything that flips `CURRENT` to a generation with different row
> positions must either (a) filter tombstoned rows during the rewrite
> (seal/vacuum do, §9) so the old pointer is simply obsolete, or
> (b) explicitly carry the bitmap forward (§22, ALTER). There is no
> third option, and (a) is the default.**

Inert-pointer GC runs in recovery (§18) and opportunistically after
seal/vacuum publish.

The generation name alone is **not** sufficient cross-node (§1.4):
two nodes can share a generation name with different orders, or hold
identical orders under different names. Hence the descriptor:

### 4.6 Layout descriptor and epoch

Per partition, `LayoutDesc { epoch: u64, body_rows: u64,
parted_crc: u32, dict_crc: u32 }`, persisted in `.layout` (partition
root, one line, written temp+fsync+rename like `.deleted`):

- `epoch`: per-partition counter incremented by **every** layout
  event, incremented *only* by the single generation-flip writer
  path (below). In replicated mode layout events arrive only via log
  records (§8.4.3), so epochs advance in lockstep on converged nodes;
  a local unlogged seal (bug, offline tool, pre-upgrade auto-seal)
  increments only that node's epoch — divergence becomes *visible*
  as descriptor mismatch instead of silent wrong-row deletes.
- `body_rows`: `.parted` body size (0/unsealed marker when no
  `.parted`). Encodes seal *timing*: sealing at 50 vs 100 rows —
  the common auto-seal divergence §1.7.1 — cannot match.
- `parted_crc`: CRC-32C over the `.parted` offsets table
  (`PartedIndex::offsets`, `src/attributes.rs:677`). Encodes per-
  symbol slice boundaries *in symbol-id order* — catches different
  seal permutations from dictionary-id divergence (§1.7.3) whenever
  they change any slice.
- `dict_crc`: CRC-32C over the symbol dictionary's ordered contents
  *frozen at seal time* (0 for unsealed partitions, whose order is
  append order and id-independent). Belt-and-braces with
  `parted_crc`: identical offsets with different id assignments of
  absent symbols are the same layout and may match; different
  assignments for *present* symbols change `parted_crc` (and
  `dict_crc`) — either field fencing is safe (false fence ⇒ resync,
  never wrong rows).

**Single-writer rule (the instrumentation that makes the descriptor
trustworthy):** every code path that flips `CURRENT` to a generation
with different row positions — `seal_partition_dir`
(`src/cluster.rs:453`), vacuum rewrite (§9), ALTER publish (§22),
close-seal (`src/table.rs:1243`) — must, in the same publish, bump
`.layout`'s epoch and rewrite `body_rows`/`parted_crc`/`dict_crc`
from the new generation. There is exactly one such flip helper
(`flip_current` family, `src/partition.rs:101` /
`src/cluster.rs:403`); the descriptor update lives beside it so no
caller can forget. Appends, truncations of invisible tails (§1.7
hazards notwithstanding), and DELETE publishes themselves do **not**
change the descriptor — the descriptor describes the ordering of
positions `< body_rows` (sealed body) and append order beyond it,
both fixed between layout events.

**Soundness scope, stated precisely:** descriptor equality proves
identical ordering for positions `[0, snapshot_end)` *given* (a) a
common bootstrap base (§8.4.7 — same snapshot/log prefix), (b) every
layout event since the base went through the log *and* the flip
writer (enforced §8.4.3; violations change epoch/body/crcs and fence),
and (c) appends applied in log order (existing replication
invariant). Outside (a)–(c) — pre-upgrade diverged clusters — the
descriptor is a heuristic, which is exactly why bootstrap exists and
why mismatch always fences rather than guesses.

---

## 5. Statement execution — the scan (leader / standalone)

### 5.1 Executor flow

```
plan (LogicalPlan::Delete { table, where_expr, referenced_cols })
→ take per-table delete lock (§12)            [leader/standalone only]
→ capture snapshot: clone visible map under brief gate hold
      snapshot_end[date] = visible[date]   (0 if absent)
→ per partition (pruned, §5.2):
      whole-partition proof?  → emit len-0 entry            (§5.5)
      else scan [0, snapshot_end) in CHUNK_ROWS chunks     (§5.3)
            over referenced columns only → staging bitmap  (§5.4)
            cancel check between chunks
→ if nothing newly deleted anywhere: release lock, return DELETE 0
→ commit: marker durable (§6.2 standalone / §8 replicated)
→ flip pointers → publish deleted map (§4.3)
→ release delete lock, return DELETE n
```

The snapshot capture is the **only** moment the statement reads shared
state under a lock, and it holds the publish gate for one map clone —
O(P) small integers. Everything after it is lock-free against INSERT,
COPY, SELECT, seal-deferral and replication alike (§11, §12).

The capture also clones each affected partition's `LayoutDesc`
(§4.6, in-memory cached — §4.3). The descriptor is part of the
statement's snapshot: the scan's positions are defined under it, the
commit rechecks it (§8.2 step 4), and it travels in `DeleteBegin`/
`DeleteCommit` (§8.1). A layout event on the leader mid-scan (seal,
close-seal, vacuum, ALTER) changes the descriptor and aborts the
statement at recheck — the scan never publishes bits computed under a
stale layout, locally or remotely.

### 5.2 Pruning: partitions the predicate cannot match are never opened

Reuses `prune_from_where` (§1.6) verbatim, with the DELETE predicate as
the `where_expr`:

- Timestamp conjuncts restrict the date range (a `WHERE ts >= …`
  DELETE never opens earlier partitions — including never *reading*
  them to discover they are empty).
- Unknown-symbol equality/IN prunes **every** partition: DELETE
  returns `DELETE 0` having opened nothing (§13).
- `WHERE false`-equivalent constant folding is the planner's existing
  business; the executor additionally short-circuits an empty
  surviving partition set to `DELETE 0` with no files written.

Snapshot-0 partitions (`snapshot_end == 0`, e.g. a date whose rows are
all still behind an unpublished COPY watermark) are skipped: there is
nothing visible to delete, and rows that become visible later are
post-snapshot survivors by §2.2.

### 5.3 The scan

- Chunked at `CHUNK_ROWS` (256Ki rows, §1.6), `rayon`-parallel across
  chunks within a partition exactly as SELECT materialises
  (`src/sql/exec.rs:7763` region), tasks tagged (partition, chunk) and
  collected in order — determinism of the *bitmap* does not depend on
  scheduling because bits are positional, but ordered collection keeps
  the per-chunk WAL batching (§8.2) and progress reporting trivial.
- Each chunk evaluates `where_mask` (§1.6) over a `ChunkView` opened
  on **referenced columns only** (column pruning is the plan's
  referenced-column set, as for SELECT). A `px > 100` DELETE at 1B
  rows reads 8 GB warm ≈ 1.35 s (§3.3) — the same kernel speed as the
  equivalent SELECT, because it *is* the equivalent SELECT's scan.
- **No `commit_lock`, no repl locks, no gate** during the scan. The
  partition data read is a `snapshot_clone` (§1.4) bounded at
  `snapshot_end`; concurrent appends extend files beyond it unread.
- Existing tombstones are ANDed out of the newly-set bits (a row
  already deleted is not re-counted, §2.4) and ORed into the successor
  bitmap (§5.4).
- Cancellation: `CancelToken` checked between chunks; on cancel the
  staging bitmaps are abandoned (files GC'd, §18) and zero rows are
  deleted (§2.5).

### 5.4 Successive DELETEs OR into a new bitmap

A partition that already has a bitmap is never patched in place (the
published file is the recovery anchor). The new scan produces a fresh
`.del-<new_txid>.bm`: old bits (extended with zeros to the new
`snapshot_end` if it grew) OR newly matched bits. The pointer flips
to the new txid at publish; the old bitmap file becomes an orphan and
is deleted after the publish (best-effort; recovery GCs leftovers,
§18). Popcount validation ties `deleted_count` to the actual bits
(§4.2).

### 5.5 Whole-partition fast path (no scan, no bitmap)

When the predicate is provably true for **every** row in
`[0, snapshot_end)` of a partition, the scan is skipped and the
pointer is written in whole mode (`bitmap_len = 0`, §4.2). Proof rules
v1 — deliberately narrow, each one sound:

1. **No WHERE at all.** `DELETE FROM t` — every partition whole.
2. **Timestamp coverage.** The conjuncts prove the designated-ts
   range covers the partition's whole date interval
   `[date 00:00, date+1 00:00)`. Sound because (a) a row lands in a
   daily partition only via `partition_date`
   (`src/sql/exec.rs:1066`), which **rejects NULL designated
   timestamps** — so every row in the partition has a real ts inside
   the date; and (b) tables with no designated ts all land in the
   epoch partition (`1970.01.01`), for which this rule **does not
   apply** (no date semantics to cover) — rule 1 only. Any additional
   non-ts conjunct (`sym = 'A' AND ts ∈ …`) disqualifies the proof:
   the ts part matching says nothing about the sym part.

Whole mode is **not** exempt from layout identity: it deletes a
*row set* ("everything below `snapshot_end`"), and on a node with a
diverged layout that set differs. The descriptor check (§8.4.5)
applies unchanged; whole mode merely skips the scan, not the fence.

Note what whole mode does *not* do in v1: it does **not** delete the
partition directory or its generation. The zero-length pointer is
O(1) work, atomic with the rest of the statement, crash-safe by the
same roll-forward, and leaves the door open to a later
`DROP`-partition optimisation once tail-insert and recovery
interactions are priced. It also composes with §2.2: rows appended
after `snapshot_end` in a "whole-deleted" partition are live rows
above the tombstone ceiling — the formula in §4.4 handles them, and
re-running the DELETE catches them.

Newly-deleted count in whole mode: `snapshot_end − previously
deleted below snapshot_end` (§2.4).

### 5.6 What the scan never does

- Never interns symbols (§13: the predicate's literals resolve against
  a `SymSnapshot`; unknown ⇒ prune, §5.2).
- Never evaluates the predicate on followers (§8.4).
- Never holds `commit_guard`, the publish gate (beyond §5.1 capture
  and §5.3 publish), or any repl lock.
- Never writes column files, `.attrs`, `.gidx`, `.parted`, or `sym`.

---

## 6. Standalone execution (no WAL)

Standalone = `Database` without manual replication or Raft. The
executor of §5 is shared; only the commit plumbing differs.

### 6.1 Locking

The per-table **delete lock** (§12: one `Mutex` per `DiskTable`,
taken by the executing thread) serialises DELETE vs DELETE on the
same table. INSERT/COPY/SELECT take no part in it. A second DELETE on
the same table waits; DELETEs on different tables proceed in parallel.

### 6.2 Commit sequence (normative order)

1. Scan writes `.del-<txid>.bm.tmp` staging per affected partition
   (whole-mode partitions write nothing).
2. Per partition: fsync staging → rename to `.del-<txid>.bm` →
   fsync partition dir. (Whole-mode: nothing to do here.)
3. Write the COMMIT journal `<root>/.tx/delete-<txid>` in the existing
   COPY-journal framing (§1.4): one length+CRC frame listing, per
   partition, `(date, gen_name, layout_desc, snapshot_end,
   deleted_count, bitmap_len, crc)` plus the table name and schema
   version. Before writing it, recheck every descriptor against
   `.layout` — a layout event during the scan (standalone seal/close
   raced the deferral, §12) aborts here with `SchemaChanged` instead
   of committing bits under a stale layout. fsync
   file + fsync `<root>/.tx` dir. **This fsynced marker is the point
   of no return** (§2.5).
4. Flip each `.deleted` pointer (temp + fsync + rename + dir fsync,
   §4.1). Whole-mode partitions flip pointer only.
5. Publish: swap the in-memory deleted-map entries under one brief
   gate hold (§4.3). From here the DELETE is visible — atomically,
   all partitions (§2.3).
6. Delete the journal file (dir fsync). Release the delete lock.
   Return `DELETE n`.

Crash before step 3 completes ⇒ nothing was deleted (staging GC'd at
recovery, §18). Crash at/after step 3 ⇒ recovery rolls forward from
the journal (§18 step 3): pointers re-flipped from the journal's
contents (idempotent — a pointer already naming the right txid/gen/
crc is left alone), then seeded to memory at open. Because the journal
is deleted only at step 6, after every pointer rename has been
dir-fsynced at step 4, there is no window where both the journal and a
pointer are lost.

### 6.3 Errors mid-commit

An I/O error at steps 2–3 (before the marker) aborts cleanly: staging
removed, nothing published, error returned. An I/O error at step 4/5
(after the marker) cannot abort — the statement has committed by
§2.5's definition — so the error surfaces as a failure to *publish*
(error returned) while recovery guarantees the deletion completes on
next open; the operator-facing message must say the DELETE committed
but publish failed, mirroring ATOMIC's COPY "outcome unknown" surface
(`Error::OutcomeUnknown` precedent). Step 5 failure is near-impossible
(pure memory swap) and listed for completeness.

### 6.4 The zero-row fast exit

If the scan finds nothing newly-deletable in any partition (including
all-pruned and all-whole-but-already-dead cases), steps 2–6 are skipped
entirely: no journal, no files, `DELETE 0`. A no-op DELETE is free —
important because operators loop `DELETE` until `DELETE 0` (§2.2
consequence 3) and the final iteration must be cheap.

---

## 7. One executor, two commit plumbings

§5's scan and §2's semantics are transport-independent. The *only*
fork is the commit plumbing of §6.2 (standalone journal) vs §8.2/§8.5
(WAL records / Raft proposals), and even there the marker payload is
identical (Appendix A). Recovery for both transports is §18; there is
no standalone-specific recovery design beyond the journal step. Any
implementation that forks the scan per transport is wrong by this
design.

## 8. Replicated execution (manual WAL and Raft)

### 8.1 New WAL record kinds

Proposed after the TX kinds 10–13; final numbers per §1.3 (owner
decision D11):

| Kind | Payload | Role |
|---|---|---|
| `DeleteBegin` | `txid, table, schema_version, now_ns, partitions: [(date, snapshot_end, layout_desc)]` | Opens the registry entry (shared TX machinery, §1.2) **and fences early**: the follower compares each `layout_desc` (§4.6) at Begin — mismatch ⇒ fence/resync before staging a single chunk (§8.4.5). `now_ns` records the leader's statement timestamp for audit; followers never re-evaluate (§8.4). |
| `DeleteChunk` | `txid, chunk_seq, date, start_row, bitmap_bytes` | One chunk's bits for `[start_row, start_row + 8·len)` **under the Begin descriptor**. Batch ~16 records per `Batch` frame (256Ki rows/chunk ⇒ 32 KiB bitmap fits `TX_CHUNK_MAX_PAYLOAD` 64 KiB, §1.2). |
| `DeleteCommit` | `txid, table, schema_version, partitions: [(date, gen_name, layout_desc, snapshot_end, deleted_count, bitmap_len, crc)]` | **The commit marker.** Per-partition summary identical in spirit to the standalone journal (§6.2 step 3); `layout_desc` is rechecked at apply (§8.4.5) because a layout event *could* have been logged between Begin and Commit (canonical flow aborts instead — §8.4.6). |
| `DeleteAbort` | `txid` | Discard staging; zero rows. Also the zero-row exit (§8.2). |

Whole-mode partitions appear **only** in `DeleteCommit` (no chunks) —
a 3650-partition `DELETE FROM t` is one Begin + one Commit. Mixed
statements (some partitions scanned, some whole) carry chunks for the
former and summary entries for both.

The registry generalisation: `TxPurpose::Delete` joins `Copy`
(`src/repl/record.rs:89`) or the registry grows a purpose-tagged entry
shape — implementer's choice, but the blocked watermark, outcome map,
duplicate/gap handling (`LogGap` on out-of-order `chunk_seq`),
poison-skip on missing table, and seal deferral (§12) **must** be the
shared machinery of `src/sql/tx.rs`, not a second copy. The precedent
is `apply_tx_begin`'s duplicate-Begin no-op and outcome-peek
(`src/sql/tx.rs:263`).

Two existing/new kinds are *layout events* and gain descriptor
discipline in §8.4.3: `SealPartition` (payload extended with the
expected post-seal descriptor; mismatch after local seal ⇒ fence, not
the current log-and-skip) and a new `VacuumPartition { table, date,
layout_desc, expected_desc }` for leader-proposed vacuum (§9).
Kind numbering for `VacuumPartition` follows D11 like the DELETE
kinds.

### 8.2 Leader flow (manual WAL)

1. Take the per-table delete lock (§12). Capture `snapshot_end`s
   **and layout descriptors** (§5.1) — on the leader these are
   leader-visible watermarks/descriptors; they are then **carried in
   the records**, so follower watermark lag is irrelevant and layout
   divergence is detectable at Begin (§8.4.5).
2. Log `DeleteBegin` (with the per-partition descriptors). (If the table is empty/pruned to nothing by a
   cheap pre-check, skip logging entirely and return `DELETE 0` —
   the §6.4 exit, replicated form is Begin+Abort only if Begin was
   already logged; prefer the pre-check.)
3. Scan chunk-by-chunk (§5.3); as each chunk's bitmap is ready, append
   a `Batch` of `DeleteChunk` records under the per-record WAL lock.
   **The lock is released between batches**, so INSERT records
   interleave freely in the log (§11) — a 1B-row DELETE's 125 MB of
   bitmap chunks never monopolises the WAL writer.
4. **Recheck every descriptor** against the in-memory layout cache:
   any layout event on this leader during the scan (logged seal
   §8.4.6, close-seal, vacuum, ALTER, or a leaked local auto-seal)
   changed one ⇒ log `DeleteAbort`, discard staging, return
   `SchemaChanged` (40001, retryable). Only if all match: log
   `DeleteCommit` with the per-partition summary. This is the
   point of no return (§2.5). Leader applies locally exactly as a
   follower does (§8.3) — including the descriptor check, which
   fences the leader itself if its own apply path diverged —
   publishes, releases the delete lock, returns `DELETE n` from its
   own scan counts.
5. Cancel/abort before step 4 ⇒ log `DeleteAbort`, discard staging,
   return the cancel error. Zero rows deleted (§2.5).

Chunk-size note: `DeleteChunk` carries raw bits, so WAL volume is
`rows_scanned/8` bytes **regardless of match density** — a DELETE
matching nothing still ships bitmaps of zeros for scanned partitions
(125 MB at 1B rows) before the leader knows the predicate matched
nothing everywhere. Optimisation (v2, not v1): suppress all-zero
chunks in flight (followers treat a missing chunk_seq range as zeros
recorded at Commit per partition) — listed as a follow-up, not
designed here, because correctness first: v1 ships the zeros and the
cost is bounded, known, and still 200× cheaper than shipping
survivors (§3.3).

### 8.3 Follower apply

`apply_kind_locked` (`src/repl/apply.rs`) gains the four kinds,
deferred-publish discipline unchanged (collect targets during apply,
publish once the record — here the **Commit** — succeeds,
`src/repl/apply.rs:42-78`):

- `DeleteBegin`: register (table, schema_version, descriptors). If
  the registry already resolved this txid, no-op (replay). **Fence
  check #1:** for each listed partition compare `layout_desc` to the
  local `.layout` cache — mismatch ⇒ diverged node: do not stage,
  do not advance past this record, fence for snapshot resync
  (§8.4.5). (A merely *behind* follower still matches: it has applied
  every pre-Begin record in seq order, seals included, so its
  descriptor at Begin-apply time is the leader's at capture iff
  histories converged.) If the recorded schema_version ≠ the
  handle's current version at **Commit** time, the whole commit is
  discarded (§12, ALTER race).
- `DeleteChunk`: append `bitmap_bytes` at `start_row` in the staging
  `.del-<txid>.bm` (gap ⇒ `LogGap`, never guessed across — the
  positional-apply rule, `src/repl/apply.rs:1-6` doc). Duplicate
  chunk (replay overlap) ⇒ skip, per `verify_overlapping_prefix`
  discipline.
- `DeleteCommit`: **fence check #2 first** — re-compare every
  `layout_desc` (a layout record logged between Begin and Commit
  changes the local descriptor; canonical leaders abort instead,
  §8.4.6, but check anyway). Mismatch ⇒ fence/resync, apply nothing,
  discard staging. Match ⇒ per partition: fsync staging bitmap,
  rename to `.del-<txid>.bm`, flip `.deleted` (pointer now also
  records the descriptor, §4.2), then (after the whole record)
  publish the deleted-map entries under the gate. Missing table at
  commit ⇒ poison-skip the txid (record outcome, apply nothing) —
  the TX substrate's existing rule, §1.2. Record
  `TxOutcome::Committed` in the outcome map. (Missing table is the
  *only* poison-skip: a present table with a wrong layout is never
  skipped-and-continued, §8.4.5.)
- `DeleteAbort`: discard staging, record `TxOutcome::Aborted`,
  unblock the watermark (`tx_rebuild_blocked`, §1.2).

A follower that crashes after applying Commit but before the pointer
dir-fsyncs are durable is healed by WAL replay: the Commit record is
the authority (§4.1), replay re-flips pointers whose gen/len/crc do
not match the record, §18. If the log has since been snapshotted away,
the snapshot contains pointer+bitmap as ordinary files (§14) and
recovery validation (§18) is the check.

### 8.4 Physical layout is replicated state; the descriptor is the fence

> **Retraction.** The previous draft of this section claimed bitmaps
> make divergence "impossible by construction". That is false (§1.7):
> bitmaps ship *positions*, and positions are node-local. Concrete
> failure: leader auto-seals partition D at `body_rows=100` (permuted);
> follower's writer cache never evicted, so it never auto-sealed
> (append order). Leader's `DELETE … WHERE px > 100` sets bit 37 =
> its 38th physical row; follower's bit 37 is a different row.
> Follower applies faithfully, deletes the wrong row, both nodes
> report success — and after failover the wrong deletion is
> authoritative. Everything below exists to make that sequence
> impossible, not merely unlikely.

#### 8.4.1 Options compared

| Option | Wrong-row safety | Steady-state cost | Divergence cost | Verdict |
|---|---|---|---|---|
| **O1. Replicated layout + descriptor fence (chosen)** | Layout changes only via log; descriptor mismatch ⇒ never apply (§8.4.5). Safe even if a node misbehaves. | Descriptor compare O(1)/partition. Seals/vacuums apply on followers (already paid today for explicit seals; auto-seal becomes logged, §8.4.3). | Rare fence ⇒ snapshot resync (one tree transfer/node affected). | **Chosen.** Costs land where the work already is; safety does not depend on nodes behaving. |
| O2. Descriptor fence only (local seals/vacuum continue) | Safe (fence ⇒ resync, never mis-apply). | O(1) checks. | **Routine, not rare:** any auto-seal timing/cache divergence (§1.7.1 — the common case on CLUSTER BY tables) fences the *next* DELETE touching that partition ⇒ snapshot resync per delete-cluster-epoch. DELETE effectively unavailable replicated until layouts reconverge, then diverges again at next date roll. | Rejected as sole mechanism. Retained as O1's backstop. |
| O3. Content-hash matching (ship deleted rows' hashes; follower scans own layout, tombstones by content multiset) | Layout-independent by construction; duplicates interchangeable under multiset counts. | Follower full scan per DELETE in the apply path (seconds @1B warm, worse cold) behind `blocked_before` — stalls the log; WAL 8–16 B × deleted rows (f=1%: 80–160 MB ok; f=100%: 8–16 GB vs bitmap 125 MB). | None (layout-agnostic). | Rejected for v1: moves the scan — the cost §8 exists to avoid — onto every follower's apply path, with worst-case WAL 64–128× the bitmap. Documented fallback if O1 proves infeasible. |
| O4. Append-ordinal bits + ship seal permutations | Sound only if permutation inputs identical — the very thing in doubt (§1.7.3). | Perm = u32/row in log (4 GB per 1B-row seal) or recompute (circular). | — | Rejected: infeasible size, circular determinism. |
| O5. Predicate re-evaluation per follower | Logically layout-independent, but `now()`/order-dependent predicates and dictionary divergence select different row *sets* per node (§1.2 clocks). | N× full scans in apply path. | Silent logical divergence (worse than fence). | Rejected (unchanged from previous draft). |

#### 8.4.2 Why followers still never run the predicate

With layout replicated (O1), determinism is restored for the
*positional* mechanism: same log prefix + same layout events ⇒ same
physical order (§4.6 soundness scope), and the descriptor verifies it
before a single bit lands. Re-evaluation (O5) remains rejected for its
own reasons — `now()`-relative predicates are evaluated at
different statement timestamps per node, cost symmetry (§3.3 × N
nodes in apply), and schema drift during ALTER (Phase B). The one
cost accepted: WAL bytes for zero-match scans (§8.2 note).

#### 8.4.3 Layout becomes replicated state (rules)

In replicated mode (manual WAL or Raft), from bootstrap (§8.4.7)
onward:

1. **Followers never change layout on their own.** `Table::append`'s
   auto-seal (`src/table.rs:961-966`) is disabled when replication is
   configured — an injected gate on `Table` beside the existing
   `read_only: Arc<AtomicBool>` (`src/table.rs:450`). Apply-path
   appends therefore cannot seal. (Standalone mode: unchanged.)
2. **Leader auto-seal becomes logged.** Date-roll detection moves to
   the leader's exec/catalog append preflight (the layer with engine
   access auto-seal lacks today): before logging an Append batch
   that first touches a newer date, the leader proposes
   `SealPartition` records for older unsealed partitions — log-first,
   applied locally through the existing apply path like `repl_seal`
   (`src/sql/exec.rs:641` manual; Raft: write gate + pipeline barrier
   + wait-applied, `src/sql/exec.rs:602-622`), and the append flow
   does not proceed until the seal is applied locally, so there is
   no leader-ahead window. If a
   DELETE/TX is open on a target partition the proposal is *skipped
   this round* (retried at the next date roll), never forced (§12).
   Fallback if exec-layer detection proves invasive: disable
   auto-seal in replicated mode entirely and require explicit
   `SEAL` (owner decision D17; logged auto-seal is the recommendation
   because it preserves today's operator-visible behaviour).
3. **Every layout event is one logged record, applied
   deterministically, and self-verifying.** `SealPartition` gains
   `expected_desc` (post-seal descriptor): the applier seals, computes
   the local descriptor, compares — mismatch (e.g. dictionary-id
   divergence, §1.7.3) ⇒ fence (§8.4.5), not the current
   skip-with-log-line (`src/repl/apply.rs:262-264`). Leader-side
   pre-log validation already exists (`src/sql/exec.rs:606-622,
   635-641`); an invalid seal *in the log* after bootstrap therefore
   means divergence or bug ⇒ fence. (Pre-bootstrap records keep the
   legacy skip, §8.4.7 rule 5.) `ClosePartition` needs no expected
   descriptor: its seal part (`src/table.rs:1243`) goes through the
   same flip writer (§4.6) and any divergence is caught at the next
   fence check before a DELETE can mis-apply. Deferred seals against
   open COPY TXs keep the existing mechanism — durability argument:
   the blocked clamp keeps persisted `applied_seq` below the open TX
   (`src/repl/state.rs:587-592`), so crash replay re-derives the
   deferral — but drain-time invalid seals fence instead of skipping
   (`src/sql/tx.rs:1165-1167` today). Deferral against open DELETEs
   does **not** exist — §8.4.6.
4. **Vacuum is leader-proposed.** Replicated auto-vacuum (§9.3) and
   any standalone-triggered rewrite run only as logged
   `VacuumPartition { table, date, layout_desc, expected_desc }`
   records proposed by the leader; followers rewrite deterministically
   and verify `expected_desc`, fence on mismatch. Vacuum-on-seal
   piggybacks the logged seal; vacuum-on-close piggybacks the logged
   close. Followers never sweep. Standalone vacuum/auto-seal:
   unchanged, local.
5. **Offline layout tools are operator actions with consequences.**
   `admin cluster`-style sealing or direct `seal_partition_dir` on a
   replicated node's tree bumps that node's epoch via the flip writer
   (§4.6) ⇒ descriptor divergence ⇒ next DELETE/`SealPartition`
   fences it to snapshot resync. Documented rule: in replicated
   clusters, seal through SQL; offline conversion means stopped
   cluster or a bootstrap resync (§8.4.7).

#### 8.4.4 Descriptor

§4.6 is normative (tuple, `.layout`, single-writer flip rule,
soundness scope (a)–(c)). `DeleteBegin`/`DeleteCommit` carry it per
partition; `SealPartition`/`VacuumPartition` carry expected
post-event descriptors. The generation name in `DeleteCommit` is
retained only as the local flip guard (§4.2) — appliers must not
compare it across nodes.

#### 8.4.5 Fence semantics (mismatch ⇒ never apply)

On descriptor mismatch at Begin, at Commit, after a seal/vacuum
apply, or at recovery validation (§18):

- Apply nothing from the offending record; discard DELETE staging.
- Do **not** advance `applied_seq` past it, and do not skip-and-
  continue (later appends are count-positional and *could* apply,
  but a node that continues past a known layout divergence is
  operating on unverified state; snapshot resync is the only exit).
- Poison the apply path (`apply_poison` precedent,
  `src/repl/state.rs`) with a `LayoutMismatch` reason naming
  table/date/expected/actual descriptors; halt streaming apply for
  this node. Leader/quorum unaffected.
- Recovery is snapshot install (Raft: existing catch-up; manual:
  operator-triggered resync, §14): the snapshot tree carries the
  leader's exact column files, dictionaries, `.layout` descriptors
  and any published pointers, at a seq ≥ the offending record —
  convergence by construction. Replay then resumes after the
  snapshot seq; a DeleteCommit at/below it is already reflected in
  the installed pointers (§14.4) and replays as validated no-op.
- The DELETE client on the leader is unaffected (its statement
  committed on the leader; the fenced follower converges logically
  via snapshot, §2.3). Repeated fences on the same node ⇒ operator
  investigation (bug or offline tampering), never automatic
  skip-tricks.

#### 8.4.6 Explicit replicated SEAL between DeleteBegin and DeleteCommit

Canonical rule: **the seal wins; the DELETE aborts** (mirrors
standalone D7, §12). Timeline in seq order:

```
DeleteBegin … DeleteChunk… DeleteAbort SealPartition
```

- Leader: `repl_seal` (manual write lock / Raft write gate +
  pipeline barrier) checks the open-delete registry before logging.
  Affected partition ⇒ abort first, atomically with the seal under
  that same lock/gate: mark the TX aborted in the registry, log
  `[DeleteAbort, SealPartition]` as one batch, apply locally. The
  scanning executor observes the aborted outcome (checked between
  chunks and at the §8.2 recheck, which runs under the same
  lock/gate — so Commit-vs-Abort is serialised: whichever acquires
  first wins, never both) and returns `SchemaChanged` 40001 to the
  DELETE client (retryable; retry after seal succeeds). If the
  DELETE already logged `DeleteCommit` before the seal arrives, seq
  order is Begin…Commit, Seal: the delete applied under its
  descriptor, the seal then filters tombstones (§9.1) — the normal
  welcome path.
- Follower: applies `DeleteAbort` (staging discarded, outcome
  Aborted), then `SealPartition` (epoch++ via flip writer, expected
  descriptor verified). No deferral behind DELETEs exists to lose.
- Bug/legacy path (seal logged between Begin and Commit anyway —
  mixed-version cluster, leader crash between seal-log and
  abort-log): follower applies the seal, Commit fence check #2
  (§8.3) mismatches ⇒ fence+resync (§8.4.5); never wrong rows. New
  leader recovery: an open DELETE whose Begin descriptor no longer
  matches `.layout` ⇒ abort the TX during startup scan (staging GC,
  outcome Aborted — §18), extending the `recover_open_txs_from_wal`
  pattern (`src/sql/tx.rs:1218`).
- Auto-seal cannot interleave: followers disabled (rule 1), leader
  proposals skip while a DELETE is open (rule 2). Belt-and-braces,
  the §12 deferred-dates set is also populated from any node's
  open-DELETE registry (standalone executor or follower Begin), so
  even a hypothetical local auto-seal path defers rather than flips.

#### 8.4.7 Upgrade bootstrap for already-diverged clusters

Pre-upgrade clusters may already violate §4.6(a): no `.layout` files,
diverged seals/dictionaries (§1.7). Descriptor tuples *derived* from
such trees are not proof of equality — counterexample: two histories
appending `(sym=X, ts=1, px=10)`, `(X, 1, 20)` in opposite orders with
equal dictionaries seal to identical `.parted` offsets and
`body_rows`, yet bit 0 denotes different rows. Bootstrap therefore
establishes base equality *before* the first `DeleteBegin` is
accepted (leader rejects DELETEs with a replication-state error until
bootstrap completes cluster-wide):

1. **Derive** `.layout` per partition on each node from disk
   (epoch 0; `body_rows`/`parted_crc` from `.parted`; `dict_crc` from
   the dictionary file). Local only.
2. **Fingerprint** per partition: streaming CRC-32C chain over
   (dictionary bytes, live-generation column files in schema order,
   `.parted` bytes) — physical-order content hash. One-time cost:
   sequential read of the column bytes (at 28 GB ≈ tens of seconds
   per node; no writes).
3. **Compare:** leader collects per-node fingerprint vectors
   (transport: Raft snapshot/hello metadata or manual-net state
   exchange — implementer's choice; the requirement is only that the
   leader learns match/mismatch per node). Match ⇒ node certified at
   the current `layout_base` (recorded in repl state; §4.6(a)
   satisfied by fingerprint equality over full content).
   Mismatch/absent/unreachable ⇒ **snapshot resync**: leader
   snapshot installs its exact tree (files, dictionaries, `.layout`)
   ⇒ fingerprint equal by construction ⇒ certified.
4. **Simpler v1 alternative (D15):** skip fingerprint exchange;
   mandatory snapshot resync of every follower at upgrade. Sound,
   one full tree transfer per follower. Fingerprint is the
   optimisation for the (expected common) already-converged case;
   note CLUSTER BY clusters with historical auto-seal divergence will
   mismatch and resync either way — correctly.
5. **Record-numbering compat:** layout records with seq <
   `layout_base` keep legacy apply semantics (invalid-seal skip,
   deferred-loss windows) — history is not rewritten. From
   `layout_base` onward, §8.4.3 rules apply with fencing. Mixed
   versions: upgrade **all** voters to the new binary and bootstrap
   before enabling DELETE (old binaries must not receive DELETE
   kinds); the DELETE gate opens only at `layout_base`.
6. **Standalone:** no bootstrap — one node, descriptor derived at
   open (epoch 0), §4.6(a) trivially holds.

The one cost accepted besides §8.2's zero-match WAL bytes: bootstrap
at upgrade (fingerprint reads, or one snapshot per diverged
follower), and the §1.7 hazard fixes riding along in task 5b.

### 8.5 Raft flow

Identical record flow, transport changed: the leader proposes
Begin/Chunks/Commit through the pipeline (`src/repl/raft.rs`
`pipeline_submit` `src/repl/raft.rs:2255`); entries apply in seq order
on every node via the shared apply path, layout regime (§8.4.3)
included — Raft nodes never auto-seal locally either. Properties to
preserve and test (task 7):

- **Interleaving:** INSERT proposals between DeleteChunks apply
  normally; their rows sit at physical positions ≥ the DELETE's
  captured `snapshot_end`s (the leader reserved positions from
  physical counts, §1.6) and survive by §2.2 — on every converged
  node, identically, because `snapshot_end` **and the layout
  descriptor** travelled in the records, and no layout event can
  interleave unlogged (§8.4.3 rules 1–2). A diverged node fences at
  Begin instead (§8.4.5) — it does not apply a shifted-by-layout
  version of the statement.
- **Leader loss mid-scan:** uncommitted chunks have no Commit ⇒
  staging GC'd on the new leader's recovery/open; the DELETE never
  happened. The client sees an error/timeout and retries — safe by
  §2.2 consequence 3. If a seal was logged after Begin before the
  loss, recovery additionally aborts the open DELETE (§8.4.6).
- **Leader loss after Commit is quorum-durable:** the new leader
  applies the Commit (§8.3) — including fence check #2 against its
  own descriptor; bootstrap (§8.4.7) guarantees the quorum converged
  before DELETE was enabled, so this is a bug-catcher, not an
  expected path. The client's reply may be lost ⇒
  `OutcomeUnknown` surface (§6.3 precedent), and a retrying client
  observes the rows already gone and `DELETE 0` — the count it learns
  may be wrong, the *state* is never wrong. Documented, not hidden.
- **Leader loss between Commit-commit and local apply** is the
  ordinary Raft apply-lag case; §18 roll-forward covers the window.

### 8.6 Manual vs Raft differences (complete list)

Transport (file append vs proposal), durability of the marker
(WAL fsync vs quorum commit), and who may be leader. Apply (§8.3),
records (§8.1), snapshot semantics (§2.2), and recovery (§18) are
shared. Any implementation that forks apply logic per transport is
wrong by this design.

---

## 9. Vacuum: the rewrite path (background, partition-at-a-time)

Vacuum performs candidate A's rewrite (§3.1) where it is safe and
nobody waits: survivors-only into a fresh generation, `CURRENT` flip,
old generation cleanup. As implemented it is reachable three ways:
vacuum-on-seal/close (§9.1/§9.2, pre-existing), explicit SQL
`VACUUM [(ANALYZE|VERBOSE)] [TABLE] t[, ...] [FOR DATE 'YYYY-MM-DD']`
(bare `VACUUM` = all tables; PG-consistent tag, `FOR DATE` is this
engine's extension), and threshold auto-vacuum sweeps (§9.3). D9's
"no SQL surface" deferral is superseded. What vacuum does **not**
reclaim: dictionary entries (the shared symbol dictionary is
append-only — a symbol whose rows all died keeps its dictionary slot;
this matches PostgreSQL not shrinking the toast/catalog either), and
in-memory tables need none (mem DELETE filters vectors at publish).
In replicated mode vacuum is a **layout event** (§8.4.3 rule 4): it
runs only as a leader-proposed logged `VacuumPartition` (kind 21,
`[table][date][source_desc][expected_desc]`, mirroring
`CompressPartition`), or piggybacked on a logged seal/close — never
as a follower-local rewrite, which would diverge layouts exactly as
local auto-seal does (§1.7). Apply verifies the source descriptor and
deterministically predicts the expected descriptor before scheduling
the background build (`src/bg_vacuum.rs`, mirroring `bg_seal`); the
publish must reproduce the expected descriptor exactly or the build
is discarded — nodes stay byte-identical by construction. Every
vacuum flip bumps the layout epoch via the single flip writer (§4.6).
Storage order is preserved (no re-sort): a sealed body's cluster
order survives with `.parted` recomputed over body survivors keeping
the old symbol span; `.gidx` sidecars are not copied (rebuilt lazily);
`.attrs` is untouched (filtering preserves sortedness). Compressed
sources (always closed, so no tail) are materialised decoded,
filtered, and re-compressed with the default suite; the leader
predicts `codec_crc` for the expected descriptor. Open/raw
partitions tail-merge rows appended after the fence (§9.4, landed).

### 9.1 Vacuum-on-seal (nearly free)

`seal_partition_dir` already rewrites every survivor candidate into a
new generation. When the partition carries a tombstone pointer bound
to the pre-seal generation, seal filters tombstoned rows out of the
permutation input, i.e. seals **survivors only**; the new `.parted`
is computed over survivors; the flip makes the pointer inert (§4.5)
and it is GC'd with the old generation. Marginal cost over plain
seal: the permute input shrinks. This is the single most valuable
vacuum trigger — CLUSTER BY tables (the kdb+ shape this engine
targets) reclaim space at seal with zero extra passes.

Re-sealing an already-sealed partition: today
`seal_partition_dir` early-outs when `body_rows == rows`
(`src/cluster.rs:484`). With a live tombstone pointer the early-out
is **wrong** (the partition is sealed but full of corpses): the
condition becomes "already sealed **and** no live pointer", else
rewrite survivors (clustered order preserved — survivors of a
`(sym, ts)` order are already in that order; the rewrite is a filter,
not a re-sort, though reusing the permute path is acceptable in v1).

### 9.2 Vacuum-on-close (cheap trigger, no permute)

Note closing a *clustered* partition already seals it today
(`close_partition` → `seal_partition_dir`, `src/table.rs:1238-1245`),
so vacuum-on-close there *is* §9.1's survivor-filtering seal, driven
by the (logged, in replication) close record. For unclustered
partitions: `CLOSE PARTITION` today only flushes + writes `.closed`
(`src/sql/catalog.rs:1652`). Vacuum-on-close additionally rewrites
survivors into a fresh generation **in storage order** (no cluster
permute — close must stay O(survivors) streaming copy, distinct from
seal's sort), flips `CURRENT`, carries `.closed` semantics on the
partition root (unchanged — `.closed` lives at the root, §4.1), and
drops the now-inert pointer. A closed partition can never grow a tail
(§13.3), so no tail-merge question arises — vacuum-on-close is safe
by the same argument as vacuum-on-seal.

### 9.3 Background auto-vacuum (closed/sealed partitions, v1)

A periodic sweep (existing background-task precedents in the codebase;
exact driver is task 9's choice) selects partitions where: in
replicated mode only the leader sweeps, and each selection becomes a
proposed `VacuumPartition` record (§8.4.3 rule 4) — followers never
sweep, and a follower-local vacuum would fence itself at the next
DELETE (by design, §8.4.5):

- a live tombstone pointer exists bound to the current generation,
- waste = `deleted_count × row_width(schema)` exceeds **both**
  thresholds (recommended defaults, D2): **>20%** of the partition's
  physical bytes **and >10 MB** absolute,
- any partition kind (open partitions included via the §9.4
  tail-merge, which landed with this implementation superseding
  D2b; the original v1 sealed/closed-only scope is history),

and rewrites it per §9.2's streaming survivor copy (storage order
preserved; if the partition was `.parted`-sealed, the rewrite is the
§9.1 filter-rewrite preserving cluster order and recomputing
`.parted`). One partition at a time per sweep step; `commit_guard`
held only for the flip+publish (§9.5), never for the copy.

### 9.4 Open-partition vacuum — implemented (the tail-merge)

**Status: implemented** (`src/vacuum.rs` build/publish +
`src/bg_vacuum.rs` worker, mirroring bg_seal's fence/tail-merge).
D2b's deferral is superseded: open partitions vacuum like any other
kind — the build filters the fenced rows, rows appended after the
fence are tail-merged verbatim at publish (they carry no tombstone
bits: `snapshot_end` ≤ fence rows), and any other fence change
(new DELETE, seal, ALTER) discards and rebuilds. The deferred
design below is kept as the record of the reasoning:

For completeness, the deferred design: copy survivors of
`[0, vac_end)` (vacuum's own snapshot, ≥ the DELETE's `snapshot_end`)
to a new generation, then under `commit_guard` append the tail
`[vac_end, current_physical)` verbatim (ids copied, no interning —
dictionaries are append-only and ids are stable, §13) and flip.
Abort conditions: the deleted pointer changed (txid/gen/snapshot)
during the copy, or `CURRENT` moved, or schema changed ⇒ discard the
new generation, retry next sweep. This is sound but is the most
machinery-heavy piece in the document, and v1's seal/close triggers
cover the space-reclamation story for the targeted workloads
(kdb+-style: hot open partition, long tail of sealed history).
Owner decision D2b: revisit open-partition vacuum when a workload
profile demands it. **Including it in v1 by default is explicitly
not recommended.**

### 9.5 Vacuum commit discipline

- Build new generation off-lock (streaming, bounded memory — the
  `compute_perm_streaming` posture, §1.5).
- Under `commit_guard`: re-validate (pointer txid/gen **and layout
  descriptor** unchanged, `CURRENT` unchanged, schema version
  unchanged) → flip `CURRENT` (epoch++ in `.layout`, §4.6)
  (`flip_current`, §1.4) → swap in-memory deleted map (entry removed —
  survivors need no bitmap) → invalidate cached partition templates
  (the existing seal path's `invalidate_date`).
- Old generation + inert pointer + orphan bitmaps deleted after the
  flip by the existing generation cleanup; crash anywhere in the copy
  leaves the old generation authoritative (§18).
- A DELETE that commits during a vacuum copy targets the **old**
  generation; vacuum's re-validation sees the pointer txid change and
  discards its copy. No lost deletes, no resurrected rows, ever:
  the generation binding (§4.5) makes the race decidable by string
  comparison.

---

## 10. Readers: queries over tombstoned partitions

### 10.1 Snapshot-consistent deleted state

`DiskSnapshot`/`Partition::snapshot_clone` (§1.4) gains the partition's
`Arc<DeletedState>` (or its absence) captured at snapshot time, next to
the row-count watermark. A query pins *both* watermarks: rows
`[0, visible)` **and** the bitmap as of snapshot acquisition. A DELETE
publishing mid-query does not affect the in-flight query (§2.3); the
next query sees the tombstones. There is no per-row locking and no
reader ever waits for a writer.

### 10.2 Kernel discipline: decline fast paths, never approximate

The rule is **decline-or-filter, never ignore**: any kernel that
assumes every row in `[0, visible)` is live must either intersect the
bitmap or refuse (fall back to the generic masked path) when the
bitmap has bits inside its scanned range. The gate is
`any_deleted_in(range)` = popcount of bitmap bytes overlapping the
range > 0 — cheap (the bitmap is cache-resident, §3.5) and exact.

| Path | With tombstones in range |
|---|---|
| Generic row/mask path (`where_mask`, `eval_tri`) | AND `!deleted[i]` into the mask. The reference implementation — everything else declines to here. |
| Typed aggregate kernels | Same AND into the tri-state mask; `first`/`last`/`min`/`max` evaluated over live rows only (endpoint shortcuts decline). |
| `.gidx` grouped-index kernels | Index positions are a superset (§4.5): intersect each position list with `!deleted` before use, or decline to generic when the gate fires on the symbol's positions. Intersecting is O(positions) and usually wins; task 4 decides per kernel by benchmark. |
| `.parted` slice kernels (`slices_for`) | Slice ranges are physical (§4.5): filter positions within the slice, or decline when the gate fires in the slice. Slices with no tombstones (common: DELETE on one symbol, query another) keep full speed — the gate is per-range, not per-partition. |
| Sorted-ts range kernels | Bisect bounds unchanged (positions stable); live-filter within, or decline. |
| `count(*)` fast path | Live-count formula §4.4. Never physical count. |
| JOIN leaf scans (pushed conjuncts) | Same mask discipline at the leaf; no join-level change. |

`ORDER BY … LIMIT` needs no special case: the generic path already
materialises; tombstones are filtered before ordering. EXPLAIN's
`partitions_scanned` counts partitions *considered* (§5.2 pruning
applies identically); a partition pruned by the predicate is not
"scanned" by a DELETE either — stats honesty is task 4's checklist.

### 10.3 What readers never see

Tombstoned rows are invisible to every reader class — SQL SELECT,
gateway, follower queries, `count(*)`, aggregates — from the publish
moment (§2.3) onward, in this process's snapshot terms (§10.1) and in
read-only processes after their next refresh (§4.3).

---

## 11. Live INSERTs during a DELETE (the owner's first priority, proven)

The claim "an INSERT must not wait for a long DELETE" rests on four
mechanical facts, each citable in code review:

1. **Standalone:** `append_partitioned` holds `commit_guard`
   (`src/sql/exec.rs:1341`) only for its own statement's append+publish.
   The DELETE scan (§5.3) holds no lock at all; the snapshot capture
   (§5.1) and publish (§4.3) hold the gate for µs-scale map work.
   During a 100 s scan, INSERTs interleave at full speed; their rows
   land at positions `≥ snapshot_end` and survive (§2.2).
2. **Manual WAL:** the repl write lock is per-record; §8.2 releases it
   between `DeleteChunk` batches. INSERT `Batch` frames slot between
   DELETE chunks in seq order; apply order = seq order; survivors by
   positional reasoning identical to (1). Append *positions* are
   count-based and layout-independent (§1.6); the DELETE's bitmap
   application is descriptor-checked (§8.4.5), and since followers
   never auto-seal in replicated mode (§8.4.3 rule 1) the layout
   cannot shift under the in-flight statement on any node.
3. **Raft:** `pipeline_reserve` (§1.6) reads **physical** counts,
   which tombstones never change; INSERT proposals reserve positions
   unaffected by an in-flight DELETE and apply in seq order
   interleaved with `DeleteChunk` proposals (§8.5). Same layout
   stability argument as (2).
4. **COPY:** pre-A3 chunk-commits and post-A3 segment merges alike
   append at/after the physical end — beyond every concurrent DELETE
   snapshot. (Post-A3 segment merge is positional at a recorded
   `start_row` ≥ pre-merge end ≥ snapshot ⇒ survivor, §2.2
   consequence 4.)

The one deliberate stall class retained: the µs publish swap (§4.3)
and O(P) pointer flips *outside* any lock (§6.2 step 4 — flips are
I/O but hold nothing INSERT needs; INSERTs append to column files,
flips touch `.deleted` files). Contrast seal's whole-duration
`commit_guard` (§1.5) — pre-existing, unchanged by this design, and
the reason vacuum-on-seal (§9.1) must not be misread as "DELETE holds
the guard": it does not; seal does, as it already did before DELETE
existed.

Acceptance metric (task 13): INSERT p99 latency during a synthetic
1B-row-equivalent DELETE scan must be statistically unchanged from the
no-DELETE baseline; the DELETE commit moment may add ≤ the O(P)
publish cost and nothing scan-proportional.

---

## 12. Concurrency matrix

| Pair | Rule | Mechanism |
|---|---|---|
| DELETE ↔ DELETE (same table) | **Serialise.** Second waits for the first's lock release; then snapshots fresh state (it will typically delete what the first missed, §2.2). | Per-table delete lock (§6.1). Leader-only: followers serialise by log order and never take it. |
| DELETE ↔ DELETE (different tables) | Parallel, independent. | Lock is per-table. |
| DELETE ↔ INSERT / COPY | INSERT/COPY flow freely; their concurrent rows survive (§11). | §2.2 snapshot + positional append. |
| DELETE ↔ SELECT | Snapshot-consistent (§10.1). | Pinned `Arc<DeletedState>` + watermark. |
| DELETE ↔ ALTER (Phase B, future) | **Discard the DELETE whole**, `SchemaChanged` 40001, retryable. Committed bitmaps from *earlier* DELETEs are carried forward by ALTER (§22). | Schema-version check at Commit (§8.3); ATOMIC §12.3 precedent. Owner decision D6. |
| DELETE ↔ explicit SEAL (standalone) | Explicit SEAL of a partition with an open DELETE **discards the DELETE** (40001) — seal's generation flip would orphan the in-flight bitmap's binding (§4.5). SEAL after the DELETE commits is vacuum-on-seal (§9.1) and welcome. | Seal checks the open-delete registry before starting; mismatch ⇒ delete aborted. Owner decision D7. |
| DELETE ↔ auto-seal (`Table::maybe_auto_seal_older`, `src/table.rs:1038`) | Standalone: auto-seal **defers** partitions with an open DELETE (never discards a DELETE for a background decision); seals on a later pass. Replicated: followers never auto-seal (§8.4.3 rule 1); leader's logged auto-seal proposals skip partitions with an open DELETE this round. On **all** nodes the shared deferred-dates set is populated from any open-DELETE registry (executor or follower Begin) — belt-and-braces behind the replicated disable. | Deferred-dates set injected into `Table` (precedent: `read_only: Arc<AtomicBool>`, `src/table.rs:450`), consulted per partition by `maybe_auto_seal_older`; replicated gate per §8.4.3. |
| DELETE ↔ explicit SEAL (replicated) | **Seal wins; DELETE aborts** — leader logs `DeleteAbort` before `SealPartition` (§8.4.6). Seal-after-Commit is the normal path (seal filters tombstones, §9.1). A seal record between Begin and Commit (bug/legacy) ⇒ follower Commit fences (§8.4.5), never mis-applies. | Open-delete check in `repl_seal` before logging; descriptor recheck at Commit (§8.2 step 4). |
| DELETE ↔ CLOSE (standalone) | Unclustered: close flushes + marks only ⇒ DELETE proceeds. **Clustered: close seals first** (`src/table.rs:1238-1245`) ⇒ same rule as SEAL (discard DELETE, unless the seal early-outs with no flip — `body_rows == rows`, `src/cluster.rs:484` — in which case layout is unchanged and the DELETE proceeds). Descriptor recheck (§6.2) is the arbiter either way. | §4.6 descriptor compare at publish. |
| DELETE ↔ any layout event (vacuum, ALTER rewrite, offline seal) | Descriptor changed since snapshot ⇒ DELETE discards (leader recheck) or fences (follower Commit check). No timing assumption is load-bearing. | §4.6/§8.4.5. |
| DELETE ↔ DROP TABLE | Standalone: drop cannot interleave (table-handle lifetime + delete lock checked at lookup; a DROP after snapshot capture races as "statement on a dropped table" ⇒ poison-skip outcome, §8.3 replicated rule applied uniformly). Replicated: commit on missing table = poison-skip no-op. | §8.3. |
| DELETE ↔ vacuum (§9) | Whichever commits second re-validates and discards (vacuum discards its copy if the pointer moved; DELETE discards if the layout descriptor changed under its snapshot — §9.5). Replicated vacuum is logged (§8.4.3 rule 4), so the follower-visible ordering is seq-defined. | §4.5/§4.6 binding comparison. |
| DELETE ↔ backup/snapshot | §14. | Manifest/open_tx + interim skip. |

Deadlock-freedom sketch: lock order is always
delete_lock → (briefly) publish gate / `commit_guard`; the scan holds
nothing; INSERT takes `commit_guard` without ever taking delete_lock;
seal takes `commit_guard` and *checks* (never blocks on) the delete
registry. No cycle exists. Task 12 includes a lock-order assertion
test under stress.

---

## 13. Dictionary, closed partitions, sealed/parted partitions

### 13.1 Symbol dictionary: untouched, by design

- DELETE **never** interns (predicate literals resolve read-only
  against `SymSnapshot`; an unknown literal prunes, §5.2), **never**
  deletes entries, **never** renumbers. Reasons: ids are referenced
  by `.gidx` positions and `.parted` slice boundaries of *surviving*
  rows; renumbering would invalidate every persisted index in the
  table to reclaim a few integers' worth of dead symbols. Note the
  sharpened consequence since §1.7.3: dictionary-id divergence is now
  a *layout* divergence source (seal sorts by id). It is contained,
  not by unifying dictionaries (snapshot copies already do when
  resyncing), but by `dict_crc` in the descriptor (§4.6) and
  seal-apply verification (§8.4.3 rule 3): divergence fences to
  snapshot — which copies the dictionary file too — instead of
  silently sealing differently.
- Vacuum copies symbol ids verbatim into the new generation — no
  re-interning, hence no new dictionary-before-columns fsync hazard
  (the storage-correctness ordering ATOMIC §1 relies on is simply not
  engaged; DELETE adds no symbols anywhere, ever).
- Dictionary compaction (the kdb+ `sym` rewrite, §21) is out of scope:
  it is an offline maintenance operation with whole-table index
  rebuild implications, and DELETE neither needs it nor should smuggle
  it in. Dead symbols after mass deletes are a documented, accepted
  cost (decision D12).

### 13.2 Sealed / `CLUSTER BY` (`.parted`) partitions

- DELETE on a sealed partition tombstones in place: `.parted` slices
  and `body_rows` unchanged (§4.5); the scan of a sealed partition
  may scan **only the relevant slices** when the predicate is an
  equality/IN on the cluster column (`slices_for` + §5.3) — a pure
  optimisation, identical bitmap output.
- Reads over a sealed+tombstoned partition follow §10.2's slice row.
- The first subsequent SEAL rewrites survivors (§9.1) — for CLUSTER BY
  tables this is the expected lifecycle: delete marks, seal (which
  operators already run routinely) reclaims. In replicated mode that
  seal is a layout event (§8.4.3 rule 3): logged, epoch-bumping,
  descriptor-verified on every applier; if it arrives mid-DELETE the
  DELETE aborts first (§8.4.6).

### 13.3 Closed partitions

`.closed` blocks **appends** (`Error::PartitionClosed` in
`append_partitioned`, `src/sql/exec.rs:1257`) and nothing else. A
DELETE may tombstone a closed partition (the pointer file is writable
in the partition root regardless of `.closed`; column files are never
touched). This is owner decision D8 (recommended default: allow) —
the alternative (rejecting DELETEs over closed partitions) would make
correction-of-record deletes (the most common DELETE use case against
historical data) impossible exactly where they matter. Vacuum-on-close
and auto-vacuum (§9.2/§9.3) treat closed partitions as first-class
rewrite targets. INSERTs into a closed partition still fail
`PartitionClosed`, DELETE or no DELETE.

---

## 14. Snapshots, backup, followers, and WAL replay

### 14.1 Published state is ordinary files

A committed DELETE's persistent state — `.deleted` pointer +
`.del-<txid>.bm` bitmap — sits in the partition root as regular data
files. Everything that already copies the tree therefore copies
deletes correctly with **no format change**:

- `create_snapshot` (`src/repl/snapshot.rs`) walks the whole tree
  except its skip list; published pointers/bitmaps **and `.layout`
  descriptors** are included whenever `manifest.seq ≥
  DeleteCommit.seq` because apply fsyncs bitmap+pointer *before*
  advancing the applied seq (§8.3) and snapshot creation holds the
  repl lock + gate as today — a snapshot can never straddle the flip
  unconsciously: it sees either the pre-commit tree (seq < commit) or
  the post-commit tree (seq ≥ commit), each internally consistent.
  The manifest additionally records the cluster `layout_base`
  (§8.4.7) so an installed snapshot certifies its descriptors as the
  bootstrap base. (Snapshot seq vs deferred seals: §1.7.2's residual
  window — a snapshot stranding a deferred seal — is closed for
  DELETE by §8.4.6's no-deferral rule and caught by fence checks
  otherwise; A4's `open_tx` manifest work, task 11, covers the COPY
  case.)
- `install_snapshot` restores the tree; §18 validation + seeding at
  open reconstructs the deleted map from the restored pointers.
- `backup_data_dir`/`collect_tree` (`src/ops.rs:1694, 1845`) copy the
  whole tree including pointers/bitmaps; a restored backup recovers
  through the ordinary open path (§18).

### 14.2 Staging exclusion (the A4-shaped hole, interim-safe)

Staging files (`.del-<txid>.bm.tmp`, and `.del-<txid>.bm` not yet
referenced by any pointer) must not be snapshotted as if data:

- **With A4** (manifest `open_tx` list, §1.3): the snapshot manifest
  records the open DELETE txid; `is_skipped_rel` excludes its staging
  by name. Clean.
- **Interim (no A4):** skip `*.bm.tmp` unconditionally, and skip
  `.del-*.bm` files not referenced by a `.deleted` pointer present in
  the same tree walk. Referenced bitmaps are **never** skipped (a
  pointer without its bitmap is the one forbidden state, §18). The
  interim rule is safe-lossy in exactly ATOMIC A3's interim sense: it
  may exclude a staging file a later Commit would have wanted, but
  such a Commit is *after* the snapshot seq, so the follower replays
  it from the log after install (§14.4) — no loss, just replay.

### 14.3 Read-only opens

A second process opening the tree read-only seeds deleted state from
pointers at open and refreshes on the existing refresh cadence
(§4.3). It never writes pointers/bitmaps and never GCs. Its snapshot
consistency is the same contract `visible` already gives read-only
opens — documented, not upgraded.

### 14.4 WAL replay and snapshot install interplay

- Replay of `DeleteChunk`/`DeleteCommit` after a snapshot install:
  the TX outcome discipline (§8.3) makes replays idempotent —
  already-resolved txids no-op, duplicate chunks skip, gaps are
  `LogGap` (never silent zero-fill: a missing chunk must fail loudly
  or the follower would publish a bitmap with a hole).
- Replay must never resurrect: a Commit whose pointers already match
  (snapshot taken post-commit) re-validates and no-ops (§18 step 4).
- Replay after fence: a node fenced by §8.4.5 resumes only via
  snapshot install; records at/below the snapshot seq are not
  re-applied, records above replay against the installed (leader-
  identical) layout, descriptor checks included.
- Torn staging healed by replay: if a snapshot somehow carried a
  partial `.bm` (non-A4 race the interim rule in §14.2 exists to
  prevent), replay truncates staging to the pre-tx state and redoes —
  the same truncate-to-prior healing ATOMIC specifies for COPY
  segments. With §14.2 in place this is belt-and-braces.

---

## 15. Gateway / pgwire surface

- **Classification:** no change (§1.1).
- **Command tag:** `command_tag` gains DELETE in the always-count
  branch (§1.1): `DELETE 0`, `DELETE 17`, … `INSERT`'s existing
  three-field form is untouched. `DELETE ... RETURNING` produces rows
  but keeps the `DELETE n` tag over both the simple and extended
  protocols, exactly as `INSERT ... RETURNING` keeps `INSERT 0 n`.
- **Extended query protocol:** a parameterised
  `DELETE FROM t WHERE ts < $1` plans and executes through the same
  binding path as SELECT (§2.1).
- **Cancellation:** pgwire cancel ⇒ `CancelToken` ⇒ §2.5/§5.3
  semantics (abort pre-marker, commit post-marker). Client disconnect
  mid-scan = cancel; disconnect mid-commit = the marker decides and
  the outcome surfaces per §6.3/§8.5 (documented in `docs/GATEWAY.md`
  update, task 13).
- **Errors:** `SchemaChanged` → `40001` already wired (§1.1). No new
  SQLSTATEs in v1.
- **Transactions:** unchanged (§2.5 — autocommit engine; `BEGIN`/
  `ROLLBACK` semantics are not DELETE's problem to fix).

---

## 16. In-memory tables

MemTables (`MemTable`, `src/sql/catalog.rs` — `Vec<MemColumn>` per
partition date, no files) cannot use bitmap files; the mechanism
degenerates to its local equivalent:

- **Standalone scan:** clone the affected `MemPartition`s **outside**
  the write lock (the clone is the snapshot; `snapshot_end` = clone
  lengths). Evaluate the predicate per chunk over the clone, producing
  a bitmask in memory. No lock is held during evaluation — MemTable
  INSERTs append concurrently.
- **Publish:** take the write lock *once*. Verify a rewrite-generation
  counter (bumped by any structural rewrite — seal, vacuum, another
  DELETE's publish; **not** bumped by appends) is unchanged since the
  clone. If changed ⇒ discard, `SchemaChanged` 40001 (retryable) —
  the mem analogue of §12's ALTER row. If unchanged: take the
  *current* columns (which may have grown a tail — appends only
  extend, §2.2), filter rows `[0, snapshot_end)` by the bitmask, keep
  the tail verbatim, swap. One write-lock hold, proportional to the
  filtered prefix copy the lock *must* pay (memtables have no files to
  avoid copying — see kdb+ divergence below).
- **Replicated mem apply:** the leader's `DeleteChunk` bitmaps apply
  at Commit by filtering the current mem columns under one write-lock
  hold (tail beyond each `snapshot_end` preserved identically).
  **Layout check applies to mem too:** mem sealed partitions reorder
  vectors, so the descriptor's mem analogue (`body_rows` + parted
  offsets CRC over the mem parted index; epoch = mem rewrite counter)
  is carried and checked exactly as on disk (§8.4.5 fence on
  mismatch). Mem auto-seal does not exist in the append path, and mem
  seals arrive only via logged `SealPartition`, so divergence here
  means pre-bootstrap state — bootstrap resync (snapshot carries mem
  state) is the cure, same as disk.
- **Attributes:** filtering preserves order, so `sorted` (ts
  non-decreasing) remains true if it was — esuyo **keeps** it. Grouped/
  parted mem caches are dropped/rebuilt on publish (positions changed;
  unlike disk, there is no superset trick available once vectors are
  rebuilt). Divergence from kdb+ documented in §21: q's in-memory
  `delete` drops **all** column attributes; esuyo keeps `sorted`
  deliberately because it is provably preserved, and drops only the
  positional caches.
- Mem sealed partitions (`CLUSTER BY` in-memory seal): same lifecycle
  — DELETE tombstones logically via the filter-on-publish above;
  seal re-clusters survivors. There is no persistent bitmap to carry.

Task 11 (§24) owns all of this; it is deliberately late in the order
because it is the only piece with no shared code path to reuse.

---

## 17. Implementation ordering constraints

§9 (vacuum) sits before readers (§10) in this document because the
read-degradation bound (§3.5) is part of the mechanism decision — but
the *implementation* order in §24 deliberately lands plumbing,
planner, recovery-reading, and readers (tasks 1–4) **before** the
standalone executor can actually delete anything (task 5), so no
intermediate build on the feature branch can execute a DELETE whose
results readers cannot yet honour. The replicated layout regime
(task 5b — §8.4.3 rules, descriptor plumbing, bootstrap) likewise
lands **before** replicated DELETE (tasks 6–7): no build may ship
bitmap replication on top of node-local layout. Vacuum (tasks 8–9)
likewise lands only after committed tombstones exist to reclaim.

---

## 18. Recovery (normative order) and crash matrix

Recovery extends `Database::recover_all` (`src/database.rs:655`) —
the pass that already runs on every open behind the writer lock —
with DELETE steps slotted after COPY-journal roll-forward
(`src/database.rs:716`). Order matters: column truncation determines
physical row counts, and every DELETE validation is stated against
*recovered* counts.

1. **Partition recovery** (existing): `recover_partition_dir_inner`
   truncates torn column tails to min-length; validates `.parted`/
   `.gidx`. Physical counts now trusted.
2. **COPY journals** (existing): `recover_copy_journals` rolls forward
   or discards per ATOMIC §2.4.
3. **DELETE journals (standalone)**: `recover_delete_journals`
   (new, `src/partition.rs` family beside `recover_copy_journals`):
   for each `<root>/.tx/delete-<txid>` COMMIT journal, flip pointers
   per its partition list (idempotent — correct pointer already
   present ⇒ skip), then delete the journal. Staging bitmaps with no
   journal and no pointer ⇒ delete (orphans). Bitmaps referenced by
   existing pointers are never touched here.
4. **Pointer validation (all modes)**: for every partition, if
   `.deleted` exists: parse; if `gen_name` ≠ live generation **or the
   pointer's layout descriptor ≠ `.layout`** ⇒ inert
   — delete pointer + its bitmap (GC), seed nothing. (Replicated
   mode: an inert-at-open pointer whose journal/log record claimed
   it live means a layout event intervened — the §8.4.6 abort/resync
   paths own that case; recovery here must not resurrect its rows,
   and GC is correct because the intervening seal either filtered
   them (§9.1) or the DELETE was aborted.) Else validate:
   `snapshot_end ≤ recovered physical rows`; `bitmap_len` matches the
   `.del-<txid>.bm` file length (or 0-mode consistency); CRC matches;
   popcount == `deleted_count` (or `== snapshot_end` in 0-mode).
   **Any mismatch on a live-generation pointer is a hard open error**
   (`Error::CorruptColumnFile`-family, naming table/date/txid):
   silently dropping the pointer would resurrect acked deletions —
   the one unforgivable failure. Operator remedy is documented
   (restore bitmap from a replica/snapshot; removing `.deleted` by
   hand is a deliberate, logged act of un-deleting).
5. **Orphan GC**: `.del-*.bm(.tmp)` files not referenced by any live
   pointer and not named by a rolled-forward journal ⇒ delete.
   (Concurrent-process safety: this runs only under the open-time
   writer lock, like `cleanup_tx_staging` §1.4.)
6. **Replicated roll-forward**: WAL replay (§14.4) re-flips any
   pointer disagreeing with an applied `DeleteCommit` (§8.3) before
   step 4's validation is trusted — *subject to fence check #2*: a
   Commit whose descriptor ≠ `.layout` at replay is **not** re-flipped;
   the node fences for snapshot (§8.4.5) instead. Open DELETE txs at
   startup whose Begin descriptor ≠ current `.layout` (a seal was
   logged after Begin, §8.4.6) are aborted during the startup scan:
   staging GC'd, outcome Aborted, then step 4 audits the final tree.

### Crash matrix (standalone; replicated adds "marker in log" at the same rows)

| Crash point | On-disk state | Recovery result |
|---|---|---|
| During scan | `.bm.tmp` partial staging, no journal | Step 5 GC. Nothing deleted. |
| After bitmap rename, before journal fsync | `.del-<txid>.bm` orphaned, no pointer | Step 5 GC. Nothing deleted. |
| Journal fsynced, before any flip | Journal + bitmaps, no/stale pointers | Step 3 flips all. DELETE complete. |
| Between pointer flips | Some partitions new pointer, some old | Step 3 flips the rest (idempotent). Readers saw nothing yet (publish is in-memory, process died) ⇒ atomic. |
| After flips, before publish | All pointers new, journal present | Step 3 no-ops flips, deletes journal; open seeds new state. DELETE complete. |
| After publish, before journal delete | Journal + correct pointers | Step 3 deletes journal. DELETE complete. |
| During vacuum copy | New generation partial, old `CURRENT` | Existing generation cleanup. Tombstones intact, vacuum retries later. |
| During vacuum flip window | `CURRENT` atomic rename is the divider | Before: old gen + pointer live. After: new gen (survivors), pointer inert ⇒ GC'd (steps 4–5). No torn in-between observable. |
| Torn bitmap in a *committed* pointer (power loss during step 2 without fsync discipline — i.e. a bug) | CRC/length/popcount mismatch | **Hard open error** (step 4). Loud, never silent resurrection. |
| Seal logged between DeleteBegin and DeleteCommit (leader crash / legacy path) | Layout epoch advanced; staging bits stale | Recovery aborts the open DELETE (step 6), staging GC'd. Zero rows deleted (§8.4.6). |
| Diverged follower replays DeleteCommit | Descriptor ≠ `.layout` | **Fence** (§8.4.5): nothing applied, snapshot resync converges node. Wrong rows deleted: **none, ever**. |

The invariant the matrix exists to prove: **the durable marker
(journal / log Commit) and the pointer flips are never both lost**,
because the marker is fsynced before flips begin and deleted only
after flips are dir-fsynced (§6.2) — *and* a marker is only ever
honoured under its layout descriptor (§4.6): recovery and replay
recheck descriptor before bitmap, every time. Task 12 turns every row
of this table into a fault-injection test (`set_delete_fault`, §1.2),
including the two layout rows.

---

## 19. Performance budgets and acceptance gates

Budgets (validate/adjust in task 13; these are the design's promises):

- **Scan:** within 1.25× of the equivalent SELECT's scan time (same
  kernels, extra work = bit-setting + staging writes ≈ 1 bit/row).
  Concretely at 1B rows / `px` predicate: ~1.7 s warm vs SELECT's 1.35 s.
- **Commit/publish:** O(P) pointer flips + O(P) map entries; target
  ≤0.5 s at P=3650, and — the real gate — **zero scan-proportional
  latency under any lock**.
- **INSERT interference:** p99 unchanged within noise during scan
  (§11 metric, task 13's benchmark).
- **WAL volume:** `rows_scanned/8` bytes + O(P) Commit summary
  (§8.2). At 1B rows: 125 MB. Asserted in task 6/7 tests by record
  counting, not by timing.
- **Layout identity:** descriptor compare is O(1) in-memory per
  partition at Begin/Commit (§4.3 cache); `.layout` maintenance is
  O(offsets) at seal time only. Fence ⇒ snapshot resync is an
  exception path with no steady-state budget — task 13 asserts fences
  do not occur in converged-cluster benchmarks (any fence in the
  benchmark harness = test failure with descriptors printed).
- **Bootstrap (one-time, §8.4.7):** fingerprint = one sequential read
  of column bytes per node (≈28 GB @1B rows, tens of seconds); resync
  fallback = one snapshot per diverged follower (existing machinery,
  existing costs).
- **Read degradation pre-vacuum:** measured and recorded (§3.5 ranges:
  full-scan ≤1.2×; selective 3–10× kernel-dependent) with the vacuum
  thresholds (§9.3) chosen so the *steady-state* posture (post-sweep)
  is baseline. Task 13 publishes the numbers into `BENCHMARKS.md`
  DELETE sections; thresholds get revisited with data (D2).
- **Memory:** bitmaps are `rows/8` per partition resident (34 KB at
  274k rows); scan staging bounded by one partition's bitmap plus
  chunk workspace. Vacuum streaming bounded like seal (§1.5).

**Measured** (`examples/bench_delete.rs`, 20M rows / 4 days on the
Linux bench node; full tables in `BENCHMARKS.md`):

| gate | budget | before | after |
|---|---|---:|---:|
| DELETE scan vs SELECT-equivalent | ≤1.25x | 9.72x | **1.01x** |
| Full-scan read at 50% deleted | ≤1.20x | 1.26x | **0.78x** |
| INSERT p99 during DELETE | ≤1.50x | 1.04x | **1.41x** |

How the budgets are met: filtered scans keep the fused predicate and
apply the tombstone bitmap a 64-row word at a time (`MaskPred::
PredDeleted`; tombstone-free words run the unmodified kernel, fully
tombstoned words are skipped) instead of materialising a per-row
tri-state mask; the DELETE scan is chunk-parallel on all cores but
one (the spare core protects INSERT p99) with a word-at-a-time
successor merge; pointer CRC32C over the bitmap is hardware-
accelerated where available (bit-identical to the software loop).
Reads with no tombstones are unchanged (the 0% column moved within
run-to-run noise). Differential tests over filtered/grouped/
SAMPLE BY/ASOF/LATEST ON/window/COPY TO shapes with random
tombstones assert identical results to the pre-change semantics.

---

## 20. kdb+ comparison (what the target system actually does)

Researched from KX's own documentation (delete reference page; the
data-management paper). Three behaviours matter:

1. **In-memory tables (q `delete`):** `delete from t where pw` (and
   `delete pw from t` functionally, returning a modified copy)
   evaluates the predicate and **rebuilds every column from the
   survivors**. Side effect: deleting rows **removes all column
   attributes** (`s`/`g`/`p`/`u` — sorted, grouped, parted, unique)
   from the rebuilt table, because q does not attempt to prove which
   attributes survive filtering. Esuyo mem DELETE (§16) is the same
   rebuild, with one deliberate improvement: `sorted` is provably
   preserved by filtering (§16) and is kept; positional caches are
   dropped as q drops everything.
2. **On-disk (splayed / partitioned HDB):** there is **no in-place row
   delete**. Practice (documented in the data-management paper and
   the `dbmaint`-style utilities it describes) is the offline
   two-phase dance: load the affected partitions, filter in memory,
   rewrite the column files, restart/reload. The `sym` dictionary
   file is append-only in place; compacting it is a separate offline
   operation. Esuyo's design is recognisably this practice with the
   downtime removed: tombstone = the "mark" phase, made online and
   atomic; vacuum-on-seal/close/sweep = the "rewrite" phase, made
   background. The one structural difference that matters: kdb+ has
   no replication log carrying the mark, so there is nothing like
   §8's bitmap shipping to compare — esuyo's WAL is strictly more
   capable here, and the design uses it.
3. **Predicate evaluation:** q evaluates single-threaded over the
   in-memory table. Esuyo evaluates with the same chunk-parallel
   kernels as SELECT (§5.3) — at 1B rows this is the difference
   between a `px > 100` delete being a coffee break and being 1.35 s.
   For a kdb+-targeted engine this is table stakes, not gold-plating.

What esuyo deliberately does **not** copy: deleting a whole partition
by removing its directory (kdb+ offline practice can, because the
database is down; §5.5 explains why the zero-length pointer is the
right online equivalent), and attribute-stripping on disk tables
(positions never move *within a layout*, §4.5, so attributes remain
*true*). The honest price of online operation: kdb+'s downtime rewrite
never faces cross-node layout divergence, while esuyo must replicate
layout itself (§8.4) — a cost explicit seals already mostly paid, now
made complete (auto-seal, vacuum, fence-on-mismatch) instead of
accidental.

---

## 21. Alternatives considered and rejected

- **Rewrite-at-statement-time (candidate A alone).** Rejected §3.1:
  tail-merge stall on INSERTs, +28 GB transient, infeasible WAL
  volume / follower recompute. (It survives as vacuum, §9.)
- **Delete the partition directory for whole-partition deletes.**
  Rejected v1 (§5.5): breaks multi-partition atomicity (directories
  vanish one rename at a time with no single marker discipline as
  clean as pointer flips), destroys post-snapshot tail rows appended
  during the statement, and complicates roll-forward (un-delete =
  un-rename, racing GC). Revisit only with a workload case.
- **Per-node predicate re-evaluation replication.** Rejected §8.4.1
  (O5): non-determinism (`now()`, dictionary divergence), N× scan
  cost in the apply path.
- **Descriptor fence only, local layouts continue (O2).** Rejected as
  sole mechanism §8.4.1: safe but fences routinely on auto-seal
  divergence — snapshot-per-DELETE economics on CLUSTER BY clusters.
  Retained as O1's backstop.
- **Content-hash row matching (O3).** Rejected for v1 §8.4.1: layout-
  independent and fence-free, but follower full scans in apply +
  8–16 B/deleted-row WAL (worst case 64–128× bitmap). Fallback if
  replicated layout proves infeasible in practice.
- **Append-ordinal bits + shipped seal permutations (O4).** Rejected:
  perm size infeasible, determinism circular (§1.7.3).
- **A `deleted` boolean column / row-version column in schema.**
  Rejected: pollutes user schema, interacts with ALTER (Phase B)
  add/drop/reorder, breaks `SELECT *` shape, and still needs a
  positional bitmap's worth of machinery underneath. Tombstones are
  storage metadata, not data.
- **In-place compaction (shuffle survivors down within the same
  files).** Rejected: live mmaps of column files make in-place
  rewrite unsafe for concurrent readers (the engine's snapshot-clone
  model §1.4 depends on files being append-only between generation
  flips), and a crash mid-shuffle has no clean redo. Generation
  rewrite (§9) is the safe form of the same idea.
- **Logical `DELETE` via `visible` watermark regression** (rewind the
  watermark to exclude tail rows). Rejected: only ever correct for
  suffix deletes; general predicates delete interior rows. (Worth
  stating because it is the first idea every reader has.)

---

## 22. Schema-change (ALTER) dependencies — explicit contract

DELETE ships at schema v1 (§1.3) and must not paint Phase B into a
corner. The contract, binding on whichever lands second:

1. **ALTER discards in-flight DELETEs.** A schema version change
   between `DeleteBegin` and `DeleteCommit` ⇒ commit discarded,
   `SchemaChanged` 40001 (§8.3, §12). Mirrors ATOMIC §12.3 for COPY.
2. **ALTER carries committed bitmaps forward.** Every Phase B
   operation in ATOMIC's list (add/drop/rename/copy/reorder column,
   type change, rename table, repair missing column) preserves row
   count and row order. When ALTER publishes a new generation, it
   must rewrite each affected `.deleted` pointer's `gen_name` **and
   layout descriptor** (epoch bumped by the flip writer, §4.6;
   `body_rows`/`parted_crc`/`dict_crc` recomputed — unchanged values
   if order is truly preserved, which ALTER should assert) **as part
   of the same publish** (temp+rename, under the same gate
   discipline) — bitmap bytes and `snapshot_end` unchanged, since
   positions are unchanged. ALTER is a logged layout event under
   §8.4.3 rule 3 on every node identically; a node whose descriptor
   disagrees post-ALTER fences at the next check. If a future ALTER
   operation ever breaks order/count preservation, it must instead
   vacuum-then-alter (filter tombstones during its rewrite, §4.5
   rule (a)) — and say so in its design update.
3. **WAL kind numbers** are allocated by landing order (§1.3, D11).
4. **Registry sharing:** `TxPurpose::Delete` (or the generalised
   registry) and the blocked watermark are shared with COPY (§8.1);
   ALTER's own records (kinds 14–16 per ATOMIC) slot into the same
   apply deferral pattern DELETE uses. No component assumes it is the
   only multi-record transaction in the log.

---

## 23. Owner decisions (recommended default for each)

| # | Decision | Recommendation (default if undecided) |
|---|---|---|
| D1 | Commit mechanism: bitmap-in-WAL vs per-node predicate re-eval | **Bitmap-in-WAL under layout identity** (§8.4.1 O1). Bitmaps alone (previous draft) could delete wrong rows on diverged followers (§1.7) — layout replication + descriptor fence is mandatory accompaniment. |
| D2 | Vacuum thresholds | Auto-vacuum at **>20% waste AND >10 MB** (`EngineOptions::vacuum_min_waste_ratio` / `vacuum_min_waste_bytes`, env `ESUYO_VACUUM_MIN_RATIO` / `ESUYO_VACUUM_MIN_BYTES`); vacuum-on-seal and vacuum-on-close always (§9.3). Revisit with task-13 numbers. |
| D2b | Open-partition vacuum (tail-merge, §9.4) | **Superseded — implemented** with the tail-merge (fence + verbatim tail append at publish); all partition kinds sweep. |
| D3 | Space reclamation timing | Space is **not** reclaimed by the DELETE statement; documented in `OPERATIONS.md` (task 13) so operators are never surprised. |
| D4 | Rows inserted during DELETE | **Survive** (§2.2). Re-run catches them. This is the load-bearing semantic; the alternative (wait/retry internally) reintroduces the INSERT stall. |
| D5 | Concurrent DELETEs on one table | **Serialise** via per-table delete lock (§12). Different tables parallel. |
| D6 | ALTER racing an in-flight DELETE | **Discard DELETE**, 40001 retryable (§22.1). |
| D7 | Explicit standalone SEAL during a DELETE | **Discard DELETE**, 40001 (§12). Auto-seal instead *defers* (§12) — the asymmetry is deliberate: explicit operator action wins, background action waits. |
| D8 | DELETE on `.closed` partitions | **Allow** (§13.3). |
| D9 | `VACUUM TABLE` SQL surface | **Superseded — implemented**: `VACUUM [(ANALYZE\|VERBOSE)] [TABLE] t[, ...] [FOR DATE '…']`, bare `VACUUM` = all tables, PG command tag (§9). |
| D10 | `RETURNING` / `USING` / `LIMIT` / hints | **Reject** with `Unsupported` in v1 (§2.1). |
| D11 | WAL kind numbering vs ALTER's 14–16 | **Whichever lands second takes the next free numbers** (§1.3). DELETE symbolically: Begin/Chunk/Commit/Abort. |
| D12 | Dead symbol dictionary entries after mass deletes | **Accept** (append-only dictionary, §13.1). Offline compaction is a separate future design. |
| D13 | Read-only second-process refresh of delete state | **Extend the existing `visible` refresh** to pointers/bitmaps (§4.3); same freshness contract, no new mechanism. |
| D14 | Zero-match chunk suppression in WAL (§8.2 note) | **Ship zeros in v1** (bounded, simple); suppression as a measured follow-up. |
| D15 | Upgrade bootstrap: fingerprint fast-path vs always-resync (§8.4.7) | **Fingerprint compare, resync on mismatch** (recommended; saves a full snapshot per follower when layouts already match). Always-resync is the simpler acceptable v1. |
| D16 | Seal/vacuum apply mismatch handling | **Fence, never log-and-skip** (post-bootstrap; §8.4.3 rule 3). Behaviour change from today (`src/repl/apply.rs:262-264`): an invalid/diverged layout event poisons the node to snapshot resync instead of silently diverging. Legacy pre-bootstrap records keep the skip. |
| D17 | Auto-seal in replicated mode | **Leader-logged auto-seal, followers never** (§8.4.3 rule 2). Fallback: disable auto-seal replicated, explicit `SEAL` only (documented behaviour change). |

---

## 24. Implementation tasks (ordered; each leaves the tree green)

Rules for every task: existing test suite stays green; new tests land
with the task (happy path + at least one failure/edge case); no task
exposes a half-correct DELETE to users — the planner task (2) ships
with the executor returning `Unsupported` until task 5, and readers
(task 4) land before the executor can succeed (§17).
Dependencies on ATOMIC phases are stated per task.

**Task 1 — Bitmap & pointer plumbing.**
Scope: `src/partition.rs` — `DeletedBitmap` read/write (bit order
§4.2), pointer parse/write (`v1` line incl. layout descriptor,
temp+rename), validation
(len/CRC/popcount/gen/layout_desc, §18 step 4 as pure functions); `Partition`/
snapshot struct gains a deleted-state slot defaulting to *absent*
(back-compat: every existing constructor unaffected).
Tests: round-trip write/read at boundary sizes (0, 1, 7, 8, 9,
262144 rows); corrupt-CRC and truncated-bitmap rejection; popcount
mismatch rejection; whole-mode (len 0) parse; gen `-` legacy handling.

**Task 2 — Planner + command tag.**
Scope: `src/sql/plan.rs` — `LogicalPlan::Delete { table, where_expr,
referenced_cols }`, `plan_statement` arm for `Statement::Delete`
(§2.1 surface: exactly one `TableFactor::Table`, alias registration,
reject `tables`/`using`/`returning`/`limit`/`order_by`/`output`/
hints/`on_cluster`); `src/pg/mod.rs` `command_tag` always-count for
DELETE. Executor arm returns `Error::Unsupported` for
`LogicalPlan::Delete` until task 5.
Tests: `DELETE FROM t`, `DELETE t`, alias + qualified refs,
parameterised predicate plan OK; each rejected clause errors;
`DELETE 0` tag formatting unit test; gateway classify unchanged
(covered by existing classify tests + one DELETE case).

**Task 3 — Recovery step + read-only seeding.**
Scope: `src/database.rs` `recover_all` gains `recover_delete_journals`
call after COPY journals (§18 step 3; journal *writing* arrives in
task 5, reader-of-journals is trivially testable standalone);
pointer validation + inert-pointer GC + orphan GC (§18 steps 4–5);
`DiskTable` deleted-map seeding at open + refresh extension (§4.3).
Tests: fixture trees with pre-built pointer+bitmap ⇒ seeded map
correct; inert (gen-mismatch **or descriptor-mismatch**) pointer
GC'd and ignored; corrupt
committed bitmap ⇒ hard open error; orphan `.bm.tmp` GC'd; read-only
open sees a pointer flipped by a simulated second writer after
refresh.

**Task 4 — Reader integration.**
Scope: `src/sql/exec.rs` + `src/sql/catalog.rs` — `DiskSnapshot`
carries `Arc<DeletedState>` (§10.1); generic mask path ANDs
`!deleted`; kernel decline/filter gates per §10.2 table (grouped,
parted, sorted-range, first/last/min/max endpoints); live `count(*)`
(§4.4) with full `row_count_for_date` caller audit; `any_deleted_in`
gate helper. Empty bitmaps everywhere ⇒ behaviour identical to today
(the safety property that lets this precede the executor).
Tests: hand-built tombstoned fixtures ⇒ SELECT/aggregate/count/join-
leaf correctness across group-indexed, parted-sealed, and plain
partitions; query snapshot taken pre-publish unaffected by a
simulated publish; `count(*)` fast path vs generic count agreement
under random bitmaps (property-style loop).

**Task 5 — Standalone executor.**
Scope: `src/sql/exec.rs` DELETE execution (§5 scan, §5.2 pruning,
§5.5 whole-partition proof, §5.4 successor OR); `src/sql/catalog.rs`
publish (gate-held map swap, §4.3) + per-table delete lock;
`src/partition.rs` journal write in COPY framing (§6.2);
`Table::maybe_auto_seal_older` deferral hook + injected deferred-set
(§12); cancel checks (§5.3). Replace task 2's `Unsupported` stub.
Tests: basic predicate delete + tag counts; whole-table delete;
ts-range whole-partition proof (and its disqualifiers); successive
DELETE OR-merge + counts; rows inserted **during** scan survive
(pause-via-fault-hook test, §11); cancel mid-scan ⇒ zero deleted;
`DELETE 0` writes no files (§6.4); closed-partition delete allowed,
append after still `PartitionClosed`; concurrent DELETE+INSERT stress
smoke.

**Task 5b — Replicated layout regime (prerequisite for tasks 6–7).**
Scope: §4.6/§8.4.3 in full — `.layout` file + `LayoutDesc`, updated
*only* by the single generation-flip writer (seal/close-seal/vacuum
paths in `src/cluster.rs`/`src/partition.rs`); derive-at-open for
missing files; `DiskTable` descriptor cache; replicated auto-seal
gate on `Table` (injected beside `read_only`, `src/table.rs:450`:
replication configured ⇒ `Table::append` never seals) + leader
logged auto-seal in exec preflight (D17 fallback: disable, documented);
`SealPartition.expected_desc` + fence-on-mismatch replacing
log-and-skip (`src/repl/apply.rs:262-264`, drain skip
`src/sql/tx.rs:1165-1167`), gated to seq ≥ `layout_base`;
bootstrap (§8.4.7 steps 1–3: derive, fingerprint, leader compare,
snapshot-resync fallback, `layout_base` in repl state);
§1.7 hazard fixes: auto-seal/standalone-seal deferral vs open
InPlace TX tails (deferred-set consulted by `maybe_auto_seal_older`
+ `seal_partition_date` checks `tx_must_defer_seal`).
Tests: diverged follower (locally sealed at different `body_rows`)
detected at bootstrap → snapshot resync certifies equality;
follower restart + newer-date append ⇒ **no local seal** (epoch
unchanged), leader's logged auto-seal seals both nodes to identical
descriptor; tampered follower descriptor + valid seal ⇒ fence (seq
halted, poisoned), snapshot heals; deferred-seal crash-replay drains
with matching descriptor; TX-abort-after-auto-seal-attempt regression
(§1.7 sequence) keeps exactly the pre-TX rows; segment-merge
seal-between-allocation-and-merge defers/aborts safely.

**Task 6 — Manual WAL records + apply + leader flow.**
Scope: `src/repl/record.rs` four kinds (§8.1, numbers per D11);
`src/sql/tx.rs` registry purpose `Delete` (shared machinery, §8.1);
`src/repl/apply.rs` apply arms (§8.3) incl. mem-table no-file path
deferred to task 11 (disk only here); leader flow §8.2 in the
replicated executor branch. *Depends on nothing unlanded; if A3 has
landed, COPY-interleave test uses atomic COPY, else chunk COPY —
either way §11 fact 4.*
Tests: two-node manual replication — follower bitmap-applies without
scanning (assert via fault hook on follower predicate eval = never
called); INSERT interleaved between chunks survives on both nodes;
Abort ⇒ zero deleted both nodes; duplicate-chunk replay skip; chunk
gap ⇒ `LogGap`; missing-table commit ⇒ poison-skip; WAL-bytes bound
assert (§19). **Diverged-follower test (required):** follower layout
differs when the DELETE arrives (sealed at different `body_rows` /
planted descriptor mismatch post-bootstrap) ⇒ follower fences at
Begin, **zero rows deleted locally** (live set byte-identical),
`applied_seq` halted, no `.deleted` flip; snapshot resync ⇒
converges; retry deletes the correct rows on both nodes. **Seal
between Begin and Commit:** pause leader scan (fault hook), issue
replicated `SEAL` ⇒ DELETE aborts 40001, zero deleted everywhere,
seal applied with identical descriptors; retry succeeds. Crafted-log
variant (Seal record hand-inserted between Begin and Commit) ⇒
follower fences at Commit check #2, applies nothing.

**Task 7 — Raft pipeline flow.**
Scope: `src/repl/raft.rs` + replicated executor Raft branch (§8.5);
outcome surfacing (§6.3/§8.5). *Depends on ATOMIC A2 Raft-TX plumbing
as landed.*
Tests: 3-node DELETE completes with identical live sets; leader
killed mid-scan ⇒ no deletion anywhere, retry succeeds; leader killed
post-commit ⇒ new leader applies, state converged, client outcome
error is `OutcomeUnknown`-shaped (asserted, not swallowed); INSERTs
proposed during DELETE apply and survive on all nodes.

**Task 8 — Vacuum-on-seal / vacuum-on-close + seal-deferral completion.**
Scope: `src/cluster.rs` survivor-filtering seal (§9.1 incl. early-out
fix, epoch++ via flip writer §4.6); `src/sql/catalog.rs`
vacuum-on-close (§9.2; clustered close-seal piggybacks logged close)
+ explicit-SEAL-discards-DELETE check (§12/§8.4.6, both modes);
replicated Seal/Close deferral *removed* for DELETEs (abort-on-seal),
retained for COPY TXs with fence-on-drain-failure (§8.4.3 rule 3).
*If Phase B has landed, include the §22.2 pointer gen+descriptor
rewrite in ALTER publish; if not, add a `#[ignore]`-guarded
placeholder test naming the obligation.*
Tests: DELETE then SEAL ⇒ corpses gone, `.parted` recomputed over
survivors, pointer GC'd, queries identical, epoch incremented
identically on all nodes; sealed-then-deleted-then-
resealed (early-out fix) covered; explicit SEAL mid-DELETE ⇒ 40001 +
zero deleted, retry after seal succeeds; auto-seal defers (assert no
seal generation flip while DELETE open, seals after abort/commit);
clustered CLOSE mid-DELETE discards like SEAL, unclustered CLOSE
proceeds (§12); DELETE-then-CLOSE vacuum (§9.2).

**Task 9 — Background auto-vacuum. Status: implemented** (sweep at
engine open, post-DELETE, and a periodic timer over registered
engines, `ESUYO_VACUUM_SWEEP_SECS` default 60; leader-only and
log-driven when replicated; open partitions included per §9.4's
revision — the "open-partition **not** vacuumed" test line below is
superseded by the tail-merge tests in `tests/vacuum_sql.rs`).
Scope: sweep driver + thresholds (§9.3, `EngineOptions` knobs with D2
defaults); sealed/closed scope only (§9.4 deferred — code carries the
abort-condition checks so §9.4 can slot in later); one-partition-at-a-
time budgeting; **replicated form = leader-proposed `VacuumPartition`
records with expected-descriptor verification (§8.4.3 rule 4),
followers never sweep**.
Tests: threshold boundaries (19%/21%, 9 MB/11 MB waste) select
correctly; open-partition-with-pointer **not** vacuumed in v1;
vacuum racing a concurrent DELETE ⇒ vacuum discards its copy, DELETE
lands intact (§9.5); crash-injected vacuum restart ⇒ old generation
authoritative; sweep is a no-op when no pointers exist; follower
with thresholds exceeded does **not** rewrite locally (epoch
unchanged until leader's `VacuumPartition` arrives; both nodes'
descriptors equal after).

**Task 10 — Snapshot/backup integration.**
Scope: `src/repl/snapshot.rs` staging exclusion (§14.2 — A4 manifest
`open_tx` name if A4 landed, interim rule otherwise) + manifest
`layout_base`/descriptor certification (§14.1, §8.4.7 step 3 resync
path); `src/ops.rs` backup round-trip test.
Tests: snapshot at seq < DeleteCommit installs pre-delete state and
replays to post-delete; snapshot ≥ commit carries pointer+bitmap and
opens validated; staging `.bm.tmp` never in a manifest; backup →
restore → open ⇒ deletes intact, `count(*)` live; fenced follower
installs snapshot ⇒ descriptors certified equal to leader's, replay
resumes, next DELETE applies cleanly.

**Task 11 — In-memory tables.**
Scope: §16 in full (clone-scan, rewrite-gen publish, replicated mem
apply at Commit). *Independent of tasks 6–7's disk apply; depends on
tasks 4–5 for reader/export semantics on mem partitions.*
Tests: mem DELETE basic + tag; INSERT during mem scan survives;
concurrent mem seal publish ⇒ 40001 discard + retry succeeds;
replicated mem DELETE converges; `sorted` retained assertion;
grouped mem cache invalidated correctly (query after delete).

**Task 12 — Concurrency hardening + fault-injection crash matrix.**
Scope: `set_delete_fault` hook mirroring `set_tx_fault` (§1.2) at
every §6.2/§8.3/§9.5 step; lock-order assertion (§12 sketch);
DELETE×{INSERT, COPY, SEAL, CLOSE, DROP, ALTER-if-present, vacuum,
cancel, second DELETE} pairwise stress.
Tests: every row of the §18 crash matrix as an automated case
(crash point ⇒ exact post-recovery state, byte-level where the
matrix promises it); hard-error case (torn committed bitmap) asserts
no resurrection; lock-order stress runs clean under the harness
timeout; two-DELETE same-table serialisation (second sees first's
snapshot effect); layout rows: seal-between-Begin-and-Commit crash
⇒ DELETE aborted on recovery, diverged-follower Commit ⇒ fence with
zero rows deleted (§18 matrix, §8.4.5); §1.7 regression variants
under fault injection (auto-seal attempt during TX tail, seal
between seg allocation and merge) assert exact row sets.

**Task 13 — Performance gates + operator documentation.**
Scope: benchmark DELETE shapes into `BENCHMARKS.md` (full-scan
predicate, symbol predicate with pruning, whole-table, sealed-slice,
pre/post-vacuum reads, INSERT-p99-during-scan §11 metric); tune D2
thresholds if data demands; docs: `docs/OPERATIONS.md` (space not
reclaimed until vacuum, D3; hand-removing `.deleted` warning §18;
**upgrade bootstrap runbook** §8.4.7 incl. "seal via SQL only in
replicated clusters" §8.4.3 rule 5), `docs/REPLICATION.md` (bitmap
shipping §8, layout regime + fence §8.4), `docs/GATEWAY.md`
(cancel/outcome semantics §15), `docs/PROTOCOL.md` if pgwire-visible
bits changed.
Tests: benchmark script assertions are the §19 budgets (scan ≤1.25×
SELECT-equivalent; commit ≤0.5 s @P=3650 synthetic; WAL bytes bound);
docs examples executed by the existing docs-test harness where one
exists.

---

## Appendix A — Record payload sketches (normative fields, encoding per `src/repl/record.rs` conventions)

```
DeleteBegin   { txid: u64, table: String, schema_version: u64, now_ns: i64,
                partitions: Vec<{ date, snapshot_end: u64, layout_desc }> }
DeleteChunk   { txid: u64, chunk_seq: u32, date: Date, start_row: u64, bitmap: Vec<u8> }
DeleteCommit  { txid: u64, table: String, schema_version: u64,
                partitions: Vec<{ date, gen_name: String (local guard only),
                                  layout_desc, snapshot_end: u64,
                                  deleted_count: u64, bitmap_len: u64, crc: u32 }> }
DeleteAbort   { txid: u64 }
SealPartition (extended)  { table, date, expected_desc: LayoutDesc }
VacuumPartition (new)     { table, date, layout_desc, expected_desc }
LayoutDesc    { epoch: u64, body_rows: u64, parted_crc: u32, dict_crc: u32 }
```

`chunk_seq` is per-(txid, partition) monotonic from 0;
`start_row = chunk_seq × CHUNK_ROWS` is redundant-but-explicit so
apply needs no scan-state arithmetic (and a mismatch is a `LogGap`).
Whole-mode partitions have `bitmap_len = 0, crc = 0` and no chunks.
The standalone journal (§6.2 step 3) is exactly `DeleteCommit`'s
payload in the COPY journal framing.

## Appendix B — Pointer & bitmap formats (normative)

Pointer file `.deleted`, one line (§4.2):

```
v1 <txid> <gen_name|-> <layout_epoch> <body_rows> <parted_crc:8hex> <dict_crc:8hex> <snapshot_end> <deleted_count> <bitmap_len> <crc32c as 8 lowercase hex digits>\n
```

`.layout` (same partition root): `v1 <layout_epoch> <body_rows> <parted_crc:8hex> <dict_crc:8hex>\n` — updated only by the generation-flip writer (§4.6).

Bitmap file `.del-<txid>.bm`: raw bytes, row `i` → byte `i>>3`, bit
`1 << (i & 7)`; length `ceil(snapshot_end/8)` (0-mode: file absent);
CRC-32C over the whole file. Successor bitmaps extend with zero bytes
only (§5.4) — bit positions of existing rows never change *within a
layout* (§4.5), which is what makes OR-merging and follower
chunk-append (§8.3) well-defined under a matching descriptor.

## Appendix C — Glossary

- **Physical row / position**: the i-th row ever appended to a
  generation; immutable, tombstone-addressable (§4.5).
- **`snapshot_end`**: per-partition visible-physical count captured at
  DELETE start; the statement's universe bound (§2.2).
- **Tombstone**: a set bit in a published bitmap (or whole-mode below
  `snapshot_end`). "Deleted" from every reader's view; present on disk
  until vacuum.
- **Vacuum**: generation rewrite keeping survivors only (§9). Seal and
  close are vacuum triggers, not synonyms.
- **Inert pointer**: `.deleted` whose `gen_name` ≠ live generation —
  defined to mean "no tombstones" and GC'd (§4.5).
- **Marker**: standalone journal COMMIT / WAL `DeleteCommit` — the
  single durable point of no return (§6.2, §8.1).
- **Layout descriptor (`LayoutDesc`)**: `(epoch, body_rows,
  parted_crc, dict_crc)` (§4.6) — the identity of a partition's
  physical ordering. Positions are meaningless except under one.
- **Layout event**: seal / close-seal / vacuum / ALTER rewrite —
  anything flipping `CURRENT` to a differently-ordered generation.
  In replicated mode layout events exist only as log records (§8.4.3).
- **Fence**: a node's refusal to apply a record whose descriptor
  mismatches, halting apply until snapshot resync (§8.4.5). The
  mechanism that makes wrong-row deletes impossible.
- **Bootstrap / `layout_base`**: upgrade-time establishment of a
  common layout base (fingerprint compare or snapshot resync,
  §8.4.7); records before it keep legacy seal semantics.

---

*End of design. Implementation order and obligations: §24. Open
choices for the owner: §23 (D1–D17). Dependencies on ATOMIC phases
A3/A4/Phase B: §1.3 and §22. Layout-divergence flaw and fix: §1.7,
§4.6, §8.4.*
