# PostgreSQL-style `UPDATE t SET col = expr [, ...] [WHERE ...] [RETURNING ...]`

Status: **IMPLEMENTED** (this document is the contract the code follows).

It mirrors `docs/design/DELETE.md` — statement snapshot (§2.2 there), all-or-nothing
visibility (§2.3), command tag (§2.4) — with the publish direction inverted: DELETE
*installs a tombstone map*; UPDATE *installs a sparse patch overlay*. Everything else
(delete lock, layout-descriptor fence, single durable commit marker, grouped publish
gate, fault injection) is inherited, not reinvented.

**The one-sentence design:** an UPDATE scans the rows visible at statement start,
evaluates `WHERE` and every `SET` expression over the *old* row image, writes the
changed cells into a per-partition sparse patch file (position + new value, per
column), durably commits a single marker (standalone journal / WAL kind 22 / Raft
proposal), then publishes the patch maps by flipping one small `.updated` pointer
per affected partition and swapping one in-memory map under the existing publish
gate. Physical row positions never move, open partitions keep accepting appends
during the scan, and a later seal/ALTER rewrite bakes the patches into the new
generation's column files. Reads apply the overlay at the single funnel
`Partition::column()`/`typed_slice()`, so every query shape (row, aggregate,
`SAMPLE BY`, ASOF/WINDOW joins, `LATEST ON`, grouped/parted paths) sees exactly
one consistent image: old values before the publish, new values after it.

---

## 1. Mechanism choice

Three candidate mechanisms were compared on **correctness first, then INSERT
impact, then UPDATE cost/disk**.

### 1.1 Delete + re-append (rejected)

Mark matched rows deleted (DELETE machinery) and append their new images at the
tail of the open partition.

- *Correctness:* positions change. Tombstones/gidx/parted indexes and, critically,
  positional replication all assume stable physical row order; a re-appended row
  lands at a different position on every node only if append order is identical —
  it is not (local seal timing, concurrent INSERT interleaving). Closed/sealed and
  compressed partitions refuse appends outright, so UPDATE could not work on
  sealed/compressed data at all. Row identity (and `RETURNING` old-vs-new) becomes
  murky. **Rejected on correctness.**
- It also resurrects rows into the *live* tail, where a concurrent DELETE snapshot
  taken between tombstone and re-append could miss or double-count them.

### 1.2 Rewrite affected columns into a new generation (rejected for v1)

Copy each touched partition's affected columns (patched) into a fresh generation
and flip `CURRENT`, like seal/ALTER do.

- *Correctness:* sound (same fence machinery as seal), and positions are preserved
  when the rewrite is order-preserving.
- *INSERT impact:* the copy is O(partition size) per UPDATE statement. Holding the
  commit guard across it stalls INSERT/COPY for the whole copy (seconds at
  millions of rows); releasing it reintroduces the seal race machine (tail merge,
  gen recheck, discarded builds) for every UPDATE. The §11 gate (INSERT p99 ≤ 1.1×
  during a large UPDATE) cannot be met by an O(N) copy under any lock that
  serialises with appends.
- *Cost/disk:* a 1-row UPDATE pays a full partition rewrite (~2× transient disk,
  then GC of the old generation). Followers must replay the whole rewrite.
  **Rejected on INSERT impact, then cost.**

### 1.3 Sparse patch overlay + bake-on-rewrite (chosen)

Commit cost is O(matched rows × SET columns); reads pay only when an overlay
touches the column being read (materialised patched column, cached in the
immutable `Arc<UpdatedState>`, exactly like the decoded-compression cache);
INSERT/COPY/SELECT never take the update lock and never wait for the scan.

- Positions never move ⇒ DELETE tombstones, `.gidx`, parted indexes and positional
  replication keep working unchanged; the layout-descriptor fence applies verbatim.
- Closed, sealed, clustered and compressed partitions are updated *above* their
  decoded values — no appends are needed anywhere.
- The overlay is a *cache-shaped* structure: every existing rewrite (seal, ALTER,
  compress-after-seal) already materialises column values through paths that can
  apply patches while rewriting, turning the overlay into baked-in bytes and
  dropping the pointers. Worst case (never rewritten) the overlay costs
  O(patched cells) extra disk — acceptable and GC-able by the same rewrite jobs
  that reclaim tombstones.

## 2. Semantics (mirrors DELETE §2 unless stated)

### 2.1 Syntax

`UPDATE t [AS alias] SET col = expr [, ...] [WHERE ...] [RETURNING ...]`.
One target table; no `FROM`/joins/`ORDER BY`/`LIMIT`/`ONLY`. `WHERE` is planned
with exactly the rules of a SELECT/DELETE predicate (no aggregates, windows or
subqueries). `RETURNING` is planned exactly like `INSERT ... RETURNING`
(columns, `*`, expressions, aliases) and returns the **new** row image
(post-update values, including earlier `SET` assignments as seen through the
projection). Duplicate `SET` targets are rejected at plan time. Assigning the
designated timestamp column is rejected with a clear error at plan time
(22P02-style `TypeError`: *"cannot update designated timestamp column"*); every
other timestamp column is updatable.

### 2.2 Statement snapshot

The scan universe is fixed at statement start (§DELETE 2.2): per partition, the
visible physical row count (`snapshot_end`) plus the pinned tombstone state and
the pinned prior update overlay. Rows appended after the snapshot — by INSERT,
COPY commit, or replication apply — are never scanned, never patched, and survive
untouched. All `SET` expressions (and `WHERE`) read the row image *as of the
snapshot*: `SET a = b, b = a` swaps, and a later assignment never sees an earlier
assignment's result. The disk scan is chunked: partitions at or above
131,072 snapshot rows scan in 65,536-row chunks on the DELETE scan pools
(fast pool, or the gentle 2-thread/yield pool while an INSERT stream is
active), merged serially in range order so matched positions, `RETURNING`
order and the first error are identical to the sequential scan; statements
assigning `DEFAULT` (serial allocation must stay in row order) always scan
sequentially. (Side-effecting `nextval()` calls may allocate in
chunk-interleaved order on the parallel path — the same allowance DELETE's
parallel predicate scan already makes.)

### 2.3 Atomic visibility

The commit is a single durable marker (§4). Before it, readers see the old image;
after the grouped publish, they see the new image — all partitions, all columns,
at once. Type/overflow/constraint errors discovered while evaluating any `SET`
expression abort the statement *before* the marker (§3), so no partial update is
ever visible. A crash before the marker leaves nothing; after it, recovery
rolls forward idempotently (§6). Readers with an older snapshot keep the old
image for their whole duration (the overlay is pinned by `Arc`, like tombstones).

### 2.4 Tag and RETURNING bound

The command tag is `UPDATE n` (always counted, like `INSERT`/`DELETE`). A
`RETURNING` result above 1,000,000 rows (override `ESUYO_UPDATE_RETURNING_MAX_ROWS`)
is rejected with SQLSTATE `53200` before any row changes; plain `UPDATE` is not
limited.

## 3. Evaluation and conversion

`SET` values are converted with the exact INSERT path (`push_typed` over
`RawScalar::from_value` in `src/sql/exec.rs`), so overflow (`22003`), type errors
and the BOOLEAN-NULL rejection behave identically to INSERT. Conversion happens
during the scan, before any file is written: the first bad cell aborts the whole
statement with nothing published. Symbol patches travel as `SymbolStr` in the WAL
and are interned locally on every node (append-only dictionary; extra entries from
an aborted statement are harmless, exactly as on INSERT).

## 4. Storage and commit

### 4.1 Patch files and pointer

Per affected partition, one successor patch file `.upd-<txid>.bin` (merged
predecessor patches + this statement's cells, last writer wins per cell) and one
`.updated` pointer line naming it, its generation/layout binding, `snapshot_end`,
patch count, file length and CRC-32C — the `DeletedPointer` shape, one field
wider. File format: for each patched column `[name][count][positions u32[]][cells]`
(cells are raw fixed-width bytes; variable numerics are length-prefixed blob
records; symbol cells are local dictionary ids). The pointer flips by
temp+fsync+rename+dir-fsync, strictly after the patch file is durable.

### 4.2 Standalone commit

Under `commit_guard` (after gen/layout/schema recheck): fsync the
`.tx/update-<txid>` journal (kind 2, the point of no return), flip all `.updated`
pointers, publish all states under one publish-gate hold, publish the live
`TickKind::Update` control event, delete the journal, GC superseded patch files.
Pre-marker failures remove staging files; post-marker failures surface as
`OutcomeUnknown` and recovery rolls forward (§6). Fault-injection points
`UPDATE_FAULT_*` (1–9) mirror `DELETE_FAULT_*` one-for-one.

### 4.3 Updated state and the read funnel

`UpdatedState` (immutable behind `Arc`) holds, per patched column, sorted
positions + raw cells, plus a lazily materialised full patched column cache.
`Partition::typed_slice` returns the materialised slice when this handle's pinned
state patches the column (variable numerics materialise their offset/blob pair in
`column()`); `PartitionSource` truncation to the snapshot row count then applies
as usual, so rows appended after `snapshot_end` still read their own (unpatched)
values. Guards while an overlay touches a column:

- `parted_index` returns `None` for a patched column (the persisted index assumes
  raw symbol values; callers fall back to the scan path).
- `group_index` is rebuilt from the patched slice and never persisted while the
  overlay is live.
- `sorted_attr` is recomputed live for a patched timestamp column instead of
  trusting `.attrs` (the designated column is immutable, so its flag is
  unaffected).

### 4.4 Baking

Seal and ALTER rewrites apply the pinned overlay while copying columns (symbol
ids remapped per the overlay; raw values read through the same funnel where the
rewrite uses `Partition` handles), then drop the `.updated` pointer + patch files
in the new generation. VACUUM and COMPRESS bake the same way: both fence on the
live overlay's identity (`VacuumFence.updated` / the compress publish
revalidation), encode/write from a patched image, and GC the pointer + patch
file at publish — a concurrent UPDATE publishing a new overlay mid-build
discards the build (`SchemaChanged`, retryable) instead of being dropped by the
flip. One bake subtlety: when the overlay patches the partition's cluster
column, the baked body's symbol slices change membership, so the old parted
index (even deletion-adjusted) no longer describes the body — VACUUM drops it
(publishing a plain, unsealed generation; a later SEAL re-clusters) and
COMPRESS likewise does not carry it over, instead of serving stale slices
after the pointer is GC'd. COMPRESS baking is the way forward for partitions that cannot be sealed
(unclustered tables, or the newest open day once closed): close the partition,
then `COMPRESS TABLE`. (An already-compressed partition stays an idempotent
COMPRESS no-op with the overlay on top; VACUUM bakes that form.)
Backup/snapshot copies include `.updated` + `.upd-*.bin` like `.deleted` +
`.del-*.bm`.

## 5. Concurrency

- UPDATE vs UPDATE/DELETE on one table: serialised by the existing per-table
  `delete_guard` for the whole statement (no lost updates, no torn overlays).
  INSERT/COPY/SELECT never take it.
- Auto-seal is deferred via the existing delete holds; `bg_seal::wait_all_settled`
  and `bg_vacuum::wait_all_settled` run before the snapshot, exactly as DELETE
  (a background vacuum flip would otherwise spuriously fence the statement).
- Explicit SEAL/ALTER/DROP racing the scan moves gen/layout/schema and aborts the
  statement with retryable `SchemaChanged` (SQLSTATE `40001`) at the commit
  recheck — never a prefix.
- Day rollover races are invisible: new partitions are outside the snapshot.

## 6. Crash and recovery

Journal kind 2 (`update-<txid>`) rolls forward on open exactly like DELETE:
verify every referenced patch file (length/CRC/parse) before flipping any pointer,
flip idempotently, delete the journal last. `recover_updated_pointers` then
validates live pointers (gen/layout mismatch ⇒ inert GC; live mismatch ⇒ hard
`CorruptColumnFile`) and GCs orphan `.upd-*` files. Torn journals parse as absent.

## 7. Replication (WAL kind 22)

`UpdateCommit` (kind **22**; 21 is taken by VACUUM on the unmerged branch) carries
the whole statement: txid, table, schema version, now_ns, and per partition the
layout descriptor, `snapshot_end`, and successor patches as sparse `ColumnData`
with symbol values as strings (`SymbolStr`) so every node interns locally.
One record = one marker, on manual WAL and Raft alike (Raft proposes it under the
write gate + pipeline barrier, like `DeleteCommit`). Apply validates **all**
partitions first (layout fence via `layout_mismatch` — mismatch fences to snapshot
resync, never mis-applies patches; schema-version mismatch poison-skips whole,
like TX/Delete), then writes patch files + pointers and publishes once. Re-apply
of the same txid is a positional no-op. **Older binaries reject kind 22 as
`CorruptLog`** (unknown-kind decode), which fences them cleanly instead of
silently diverging.

Live subscribers never receive updated rows as ticks: apply/commit publish a
`TickKind::Update` control entry (like `TickKind::Delete`), and the subscription
producer treats `UpdateCommit` as a control row, not as rows.

## 8. In-memory tables

Mem tables patch in place: the snapshot clones the `MemColumn` vectors, the scan
evaluates over the clone with no lock held (INSERT/COPY appends flow), and publish
writes the cells into the *current* vectors below each `snapshot_end` under one
write hold, preserving the append tail verbatim. The rewrite generation +
last-update-txid make races `SchemaChanged` and replay idempotent, mirroring
`publish_delete`.

## 9. Proof obligations (implemented as tests)

- Reference-model random tests: UPDATE/DELETE/INSERT/COMPRESS/ALTER interleavings
  against a `Vec`-model oracle, over disk and mem backends.
- Crash injection at every `UPDATE_FAULT_*` point (standalone + replicated):
  all-or-nothing after reopen/replay.
- Manual-WAL and Raft convergence: byte-identical query results (and identical
  `.updated` application) after kills at the marker.
- INSERT latency during a large UPDATE (release bench, ignored-by-default test):
  p99 ≤ 1.1× baseline; 1-row vs millions-row UPDATE timings recorded.
  Measured on the bench server (1M-row disk table, `UPDATE t SET px = px + 1`):
  baseline single-row INSERT p50 11.0µs / p99 22.3µs (2,000 samples);
  during the UPDATE scan (31,404 samples collected until the UPDATE
  completed) p50 13.8µs / p99 22.0µs — p99 ratio 0.99×, max 1.12ms: the
  §11 gate (≤1.1×) is met and INSERT is never stalled behind the scan.
  The full 1M-row UPDATE took 195ms (exclusive-host run) / 446ms
  (shared-host run); a 1-row-matching UPDATE on the 1M-row table took
  67ms / 148ms on the same runs (v1 scans sequentially — no index fast
  path), versus 67µs / 167µs for the same statement on a 1-row table.
  Follow-up measurement (same bench server, `one_row_update_cost_breakdown`
  in `tests/review_recent.rs`): the disk scan now parallelises like
  DELETE's (§2.2), which cut a first-touch 1-row UPDATE on 1M rows from
  22.6ms (sequential) to 15.6ms (parallel) on exclusive-lock runs;
  repeats with a 1-cell predecessor overlay floor at ~9ms (journal /
  patch / pointer fsyncs). The previously dominant cost — a 1-row
  UPDATE after a full-table UPDATE paying a `Value` decode/re-encode
  of the whole 1M-cell predecessor (~100ms) — is removed on the
  standalone path by merging predecessor patch bytes verbatim
  (`successor_patches_standalone`); what remains is the overlay
  design's inherent whole-successor rewrite (patch-file write +
  patched-slice materialisation in the scan): best-of-5 86ms on a
  heavily loaded shared-host run (load ~9), versus 112ms for the
  pre-merge exclusive run at load ~5.
- pgwire: simple + extended protocol (`$n` params — psycopg and tokio-postgres
  test clients), `UPDATE n` tags, RETURNING types.
- Gates: `cargo fmt --check`, `cargo clippy --all-features --all-targets -- -D
  warnings`, full `cargo test --all-features --no-fail-fast`.
