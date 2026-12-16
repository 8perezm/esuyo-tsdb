# Float NULL sentinel vs computed NaN

Status: implemented (round-3 differential-fuzz fix, contained executor
change). This note records the design, what was rejected, and the
residual risks deliberately left in place.

## The collision

Columnar float storage has no separate NULL bitmap for the fast
paths: a stored NULL float is the canonical quiet NaN
(`FLOAT_NULL`, bits `0x7ff8_0000_0000_0000`), and readers recover
NULLness with `is_nan`. That is sound for data that came *from*
storage, but round-2 differential fuzzing (class A ≈ 625 cases)
showed every *computed* NaN that passed through a relation chunk
also collapsed to NULL — `Inf * 0.0` in a VALUES subquery, window
`avg`/`mavg` over ±Inf frames, aggregates over derived tables —
while the same expressions in a bare projection correctly returned
NaN. PostgreSQL distinguishes the two everywhere except that a
NaN *stored* in a float column is, by long-standing esuyo parity
decision, read back as NULL.

## Options considered

1. **Column-format change** (true NULL bitmaps / payload tagging in
   storage). Correct but a storage-format break: every slice
   kernel, the wire layer and on-disk compatibility are in scope.
   Rejected for this round; it remains the long-term answer if
   stored-NaN parity is ever dropped.
2. **Escaped sentinel in executor relations only** (chosen).
   Storage keeps canonical-NaN = NULL. Executor `RelCol::Float`
   chunks use the canonical bits for NULL and one escaped payload,
   `0x7ff8_0000_0000_0001`, for a genuine computed NaN. Every
   write into a relation passes through `rel_float_store`
   (canonicalises NULL, escapes NaN) and every read through
   `rel_float_read`; every storage→relation load normalises via
   `storage_float_to_rel`, so stored NaN still arrives as NULL
   (the accepted parity). Cost: a handful of bit tests on
   float-relation boundaries; no storage change, no wire change.

## Behaviour after the fix

- Computed NaN stays NaN through subqueries/VALUES, window
  aggregates (`mavg`, `avg`, …), GROUP BY keys (NaN groups with
  NaN, sorts greatest), join keys, and result materialisation.
- Stored NaN is still NULL on read (documented deviation, kept).
- Arithmetic on a genuine NaN read back from a relation yields
  canonical NaN again; only the escaped form is special, and it
  never reaches storage (loads normalise; there is no
  un-escaping writer into slices).

## Residual risks (accepted, documented)

- **Payload collision.** A computed NaN whose payload happens to
  be exactly `...0001` is indistinguishable from the escape. In
  practice hardware propagates payloads of operands; the only
  producers are storage values (canonicalised on load) and
  arithmetic on already-genuine NaNs (which read back canonical).
  Text-parsed `NaN` is canonical. So the escape is only ever
  produced by `rel_float_store` itself.
- **Manual `is_nan` kernels on storage slices** (fused aggregate
  kernels, SAMPLE BY run-view kernels, `slice_value_at` patch
  paths) still treat any NaN as NULL. Those operate on storage
  slices where NaN *is* the sentinel, except when a relation
  chunk over a derived table is gathered into slice form —
  gathers normalise on the way in, but a computed NaN that
  reaches such a kernel becomes NULL there. This is the known
  remaining gap; closing it needs the Option-1 format change or
  auditing each kernel to the canonical-bits test.
- Comparisons (`relcol_key_cmp`, ordered-bit keys) now treat the
  escaped payload as NaN (greatest, equal to itself) rather than
  by raw bit order; any future raw-bit ordering of `RelCol::Float`
  must canonicalise first (the window `packed` path does).

## Round 6 addendum: deferred division-by-zero, signed zero

Status: implemented (round-6 fix of review F-5-1/F-5-5).

**Deferred `22012`.** The float kernels raise division-by-zero for a
whole chunk before the executor applies its WHERE mask, which errored
guarded divisions (`SELECT a/b FROM p WHERE b <> 0`) that PostgreSQL
answers normally. The preferred carrier design — a per-lane poison
bitmap on `Vector::FloatVec` — was rejected for this round: `Vector`
has no side channel (every consumer matches the enum, and a new
variant forks dozens of fast paths), and a poison *payload* cannot
survive the relation boundary, where `rel_float_read` canonicalises
every NaN payload to `f64::NAN`. Instead the mask-aware choke points
(`run_row_chunk`, `run_row_chunk_direct`, both aggregate chunk
runners, the SAMPLE BY runners, and the WHERE mask builders) call
`eval_expr_for_rows` / `eval_tri_for_rows`: the vectorised evaluation
runs unchanged, and only on a `22012` error is the expression
re-evaluated per surviving row (with AND/OR short-circuit in the
tri-state fallback, CASE's existing per-row fallback, and a lazy
COALESCE argument walk). The compiled aggregate-argument kernels
(`agg_expr`) already checked the mask per row and now simply never
evaluate rejected rows. Observable semantics match PostgreSQL on the
59-shape differential (`scripts/divzero6.py`); the fast path pays
nothing when no division by zero occurs. Remaining eager paths are
documented there by construction: overflow (`22003`) on filtered
rows still errors outside `agg_expr`, and a boolean AND/OR chain in
a *projection* (not WHERE) evaluates both sides before the mask.

**Signed zero.** PostgreSQL treats a bare numeric `-0.0` literal as
unsigned zero (numeric has no negative zero), so
`INSERT ... VALUES (-0.0)` into a float8 column stores `+0.0`, while
`'-0'::float8` and float8 arithmetic keep the sign. The fast-insert
literal resolver now canonicalises the zero sign for bare numeric
literals (matching `Decimal::to_f64`), so GROUP BY / DISTINCT /
UNION output the first-seen zero exactly as PostgreSQL does.
Grouping keys already folded `-0.0` into `0.0` and all NaN payloads
into one group (`KeyVal::of`, `f64_key_word`); the multi-key text
fallback now folds the same way instead of splitting on the `Debug`
spelling.
