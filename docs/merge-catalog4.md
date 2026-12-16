# Merge resolution log: `main` into `fix/catalog4`

`git merge main` was in progress in worktree `fix-catalog4` and stopped with
conflicts in five files. Every hunk was resolved by keeping **both** sides'
intentions; no side was discarded wholesale. The merge state (index / MERGE_HEAD)
was left untouched — the leader commits.

The "ours"/HEAD side is the real-client catalog work (R2 parameter typing,
R3 FOREIGN KEY refusal, R6/R7 `pg_type`/`pg_constraint`/regtype, M1 binary
encoders, `SqlType::TypedText` typmods). The "theirs"/`main` side added
correlated subqueries + ANY/ALL, LISTEN/NOTIFY + row locks, window numeric
parity, time-zone work, SQLSTATE mappings, and `explicit_tx` savepoint/lock
work.

## Hunk list

### 1. `src/pg/mod.rs` — `fields_from_result_set` declared-type match (was 2056-2070)

- HEAD added a `SqlType::TypedText(oid, _) => (Type::from_oid(..), typlen)`
  arm (wire OID + fixed width for `name`/`int2vector`/`oidvector`).
- `main` added a `SqlType::Text => (Type::TEXT, -1)` arm (plain text is PG
  `text`, not `varchar`).
- **Resolution:** both arms are distinct match patterns; kept both in the
  same order (TypedText then Text). No behaviour lost.

### 2. `src/sql/explicit_tx.rs` — `ExplicitTxState` fields (was 118-130)

- HEAD added `live_at_begin: BTreeMap<String, usize>` (N16 live-count
  correction on ROLLBACK).
- `main` added `touched: Vec<(String, Arc<TableHandle>, u64)>` (round-2 N2
  layout-generation validation at COMMIT).
- **Resolution:** both fields kept; both are consumed by separate,
  non-conflicting code paths later in the file (`explicit_tx_rollback` and
  `explicit_tx_record_touched` / `explicit_tx_validate_touched`).

### 3. `src/sql/explicit_tx.rs` — `explicit_tx_begin` (was 243-252)

- HEAD initialised `live_at_begin` from a catalog snapshot on entry
  (`if st.live_at_begin.is_empty() { st.live_at_begin = live_at_begin; }`).
- `main` created the entry, dropped the map lock and called
  `self.notify_hub.tx_begin(session_id)`.
- **Resolution:** combined — entry created, HEAD's `live_at_begin`
  initialisation applied while the map is held, then `drop(map)` and main's
  `notify_hub.tx_begin`. The `explicit_tx_any_active` store is shared and kept
  once.

### 4. `src/sql/explicit_tx.rs` — `explicit_tx_rollback` (was 716-754)

- HEAD removed the state, then applied the N16 logical `n_live_tup`
  correction from `live_at_begin`, returning `non_tx_effects`.
- `main` removed the state under the lock, then called
  `notify_hub.tx_discard(session_id)` and `row_locks.release_all(session_id)`.
- **Resolution:** combined — removal happens under the lock with the atomic
  cleared; then main's staged-NOTIFY/lock release runs unconditionally (so a
  rollback with no state still releases anything staged); then HEAD's N16
  live-count correction runs on the removed state; finally `non_tx_effects`
  is returned. `drop(map)` happens before `lookup_table` to avoid holding two
  locks at once.

### 5. `src/sql/expr.rs` — ANY/ALL array element loop (was 3771-3836)

- HEAD added catalog-key-vector support (R4): `'1 2 3'` (no braces) is
  space-separated while real array literals are comma-separated, and quoted
  elements are unescaped; it compared with simple equality.
- `main` added operator-aware ANY/ALL (`op_text`: `<>`, `<`, `<=`, `>`, `>=`)
  with 3VL tracking via `saw_true`/`saw_false` and early exits.
- **Resolution:** kept main's `saw_true`/`saw_false` + operator handling and
  3VL fold, and swapped its `inner.split(',')` for HEAD's comma-vs-space
  `tokens` selection. HEAD's redundant `if !inner.trim().is_empty()` wrapper
  was dropped because the empty case already returns just above (keeps
  behaviour, avoids an unbalanced brace). Result handles both catalog key
  vectors and relational ANY/ALL operators.

### 6. `src/sql/pg_compat.rs` — `pg_data_type` / `crop_typmod` (was 7139-7229)

- HEAD rewrote `pg_data_type` around `col.pg_type_typmod()` (OID + typmod):
  `VARCHAR(n)`/`CHAR(n)`/`NUMERIC` decoration, `text`, `json`, `jsonb`,
  `name`, `int2vector`, `oidvector`, array OIDs; added `crop_typmod`.
  HEAD's OID-based `pg_type_name` was already outside the conflict.
- `main` had the older `&'static str` variants with explicit
  `is_date()` / `is_timestamptz()` / `is_time()` early returns.
- **Resolution:** kept HEAD's `String`-returning `pg_data_type` +
  `crop_typmod`. This fully preserves main's temporal behaviour because
  `ColumnDef::pg_type_typmod()` (non-conflicted) already maps DATE(1082),
  TIME(1083) and TIMESTAMPTZ(1184) through the same `is_*` helpers, and HEAD's
  match already emits the same SQL type strings (`date`, `time without time
  zone`, `timestamp with time zone`). The `String` return is required by the
  merged call sites, which all use `txt(&pg_data_type(cdef))`.

### 7. `src/sql/exec.rs` — `relcol_to_result_column` arms (was 26257-26435)

- HEAD's arm set carried `SqlType::TypedText(_, _)` patterns for Symbol/Text
  columns (R6/R7), a `SqlType::Real` (f32) arm, and used the
  `symbol_slice_to_column` helper.
- `main` rewrote the function to take `cancel: Option<&CancelToken>` and
  return `Result<Option<ResultColumn>>`, routing every conversion through
  `convert_slice_checked` / `check_token` per chunk; it also had a
  `SqlType::Float` (f64) arm and cancel-checked narrowing arms for Short/Int.
- **Resolution:** kept main's cancel-checked structure and signature (the
  shared prefix before the conflict already used `cancel`/`?`), and merged in
  HEAD's distinct `SqlType::Real` arm plus `SqlType::TypedText(_, _)` in the
  Symbol and Text patterns. HEAD's `symbol_slice_to_column` is a thin wrapper
  over `ResultColumn::from_symbol_ids`, so main's equivalent (with cancel)
  was retained. Result: both f32 `Real` and f64 `Float` are handled, TypedText
  columns convert like Symbol/Text, and every conversion still observes the
  cancel token.

## Verification

- `grep -rn '^<<<<<<<\|^=======\|^>>>>>>>' src tests docs` → no matches.
- `git diff --name-only --diff-filter=U` still lists the five files (index
  state untouched; leader will `git add`/commit).
- Build / fmt / clippy / tests: see `docs/review-catalog4-fix.md`.
