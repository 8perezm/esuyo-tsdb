# Window join (`wj` / `wj1`) — design

Status: implemented (this change). Companion user documentation:
`docs/USER-GUIDE.md` §"WINDOW JOIN — aggregates over a time window around
each left row". Gap addressed: `docs/KDB-PARITY.md` item 1.

## 1. What it computes

For each left row `l` (one output row per left row, like `ASOF JOIN`):
let `ts = time(l)`, and let the window be

```text
[ts + lo, ts + hi]        (both ends inclusive, lo <= hi)
```

The window set `S(l)` is the right-side rows `r` with

* every key equality in `ON (...)` true (`l.key = r.key`; NULL keys
  never match), and
* `time(r)` in the window.

Two modes:

* **`WJ1`** — the set is exactly the rows inside the window.
* **`WJ`** (the default) — additionally the *prevailing* row: the single
  last right row (same keys, after the right-side `WHERE` filter) whose
  time is **strictly before the window start** (greatest such time; ties
  at that time resolved to the later-stored row, and only that one row
  is taken). A right row exactly at the window start is inside the
  window, so it is never double-counted. When the window starts at
  −∞ (`UNBOUNDED PRECEDING`) there is no prevailing row.

Aggregates in the select list are evaluated over `S(l)` with the
engine's existing aggregate semantics (NULL arguments skipped except
by `count(*)`; empty set → `count` 0, everything else NULL). Weighted
averages are ordinary expressions over window aggregates, e.g.
`SUM(q.px * q.qty) / SUM(q.qty)` — the numerator and denominator are
two window aggregates, divided per left row.

`S(l)` is always a contiguous range of the key's right rows sorted by
`(time, storage order)`: `[first_inside, first_after]` for `WJ1`, and
`[first_inside − 1, first_after]` for `WJ` when a predecessor exists.

## 2. Syntax

Close to QuestDB's `WINDOW JOIN … RANGE BETWEEN … PRECEDING AND …
FOLLOWING`, plus the kdb+ mode word:

```sql
SELECT t.ts, t.sym,
       SUM(q.px * q.qty) / SUM(q.qty) AS vwap,
       COUNT(*)                     AS n,
       AVG(q.px)                    AS avg_px,
       FIRST(q.px)                  AS first_px,
       LAST(q.px)                   AS last_px
FROM trades t
WINDOW JOIN quotes q
  ON (t.sym = q.sym)
  RANGE BETWEEN 30s PRECEDING AND 30s FOLLOWING
  WJ
WHERE t.ts >= '2026-12-11 09:30:00'   -- optional, see §4
ORDER BY t.ts, t.sym;
```

Grammar (in the `FROM` clause, at most one per `SELECT`, and it must be
the outermost join of that `SELECT` — wrap in a derived table to join
the result further, or to `GROUP BY` over it):

```text
WINDOW JOIN <relation> [WJ | WJ1]            (mode word may also
  [ON (<equality keys>)]                       appear before ON)
  [TIME (<left time expr>, <right time expr>)]
  RANGE BETWEEN <bound> AND <bound>
  [WJ | WJ1 | PREVAILING]
```

* `<bound>` is `<interval> PRECEDING`, `<interval> FOLLOWING`,
  `CURRENT ROW`, `UNBOUNDED PRECEDING`, or `UNBOUNDED FOLLOWING`, with
  the existing interval units (`us`, `ms`, `s`, `m`, `h`, `d`, `w`,
  compounds like `1m30s`). A bound's *offset* is `−interval` for
  `PRECEDING`, `+interval` for `FOLLOWING`, `0` for `CURRENT ROW`.
  `lo_offset <= hi_offset` is required. Intervals are non-negative
  constants; there is no per-row bound expression in v1.
* `ON (...)` holds equality keys only (`t.sym = q.sym AND …`). No `ON`
  (or `ON (TRUE)`) means one global group. Non-equality conjuncts are
  rejected with a pointer to `TIME`/`RANGE` (v1 deliberately does not
  inherit ASOF's residual-predicate machinery: a residual that depends
  on the left row cannot be pre-filtered on the right side, and
  silently evaluating it per candidate pair would be
  O(left × window)).
* `TIME (left_expr, right_expr)` is optional. Without it, each side's
  time is its first `TIMESTAMP` column (the designated timestamp,
  matching ASOF/SAMPLE BY resolution). The expressions must reference
  only their own side and be `TIMESTAMP` (or integer `LONG`) typed.
* Mode: `WJ` = prevailing included (default when no mode word is
  given), `WJ1` = window only. `PREVAILING` is accepted as a synonym
  for `WJ`. (Names follow kdb+ `wj`/`wj1`.)

Parsing reuses the existing pre-parser (`src/sql/ts_syntax.rs`):
`WINDOW JOIN q ON (…) TIME (… ) RANGE BETWEEN … WJ1` is scanned like
`ASOF JOIN … TOLERANCE …`, the non-sqlparser parts are lifted into a
`WindowSpec` carried in `TsExtras`, and the join is rewritten to the
`ASOF JOIN q MATCH_CONDITION (<keys>)` shape sqlparser already parses.
The planner (`src/sql/plan.rs`) turns that node into
`JoinType::Window` with the bounds/mode/times stored on the join node
when its window spec is present; everything downstream (column
resolution, qualifiers, derived tables, CTEs) is the ordinary join
machinery. Misplaced/malformed clauses are parse errors from the
pre-parser (its lexer is total; string literals and comments are never
mistaken for keywords).

## 3. Semantic rules and edge cases

| Case | Rule |
|---|---|
| Empty window (WJ1, or WJ with no predecessor) | `count(*)`/`count(x)` = 0, all other aggregates NULL, output row kept (left-join style). |
| Window start at −∞ | No prevailing row can exist; `WJ` ≡ `WJ1`. |
| Right row exactly at window start/end | Inside (inclusive bounds); never also the prevailing row. |
| Ties inside the window | All tied rows are in the set. `first`/`last` order by `(time, storage order)`; `first` is the earliest non-NULL argument, `last` the latest. |
| Prevailing tie | Only the later-stored row at the greatest pre-window time is taken — one row, not every row at that time. |
| NULL left time or NULL left key (any component) | Empty set; row still emitted with empty-set aggregates. |
| NULL right time | Row is in no set and is never the prevailing row. |
| NULL right key | Row excluded from grouping. |
| Timestamp overflow (`ts + offset` past `i64`) | Saturates to the extreme; comparisons stay monotone. |
| Left rows on several days / window crossing midnight | The right side is scanned across all day partitions (subject only to the right-side `WHERE`), so windows and prevailing rows freely cross midnight. |
| `WJ` with `lo > hi` | Rejected at parse time. |

Aggregate arguments may reference **right-side columns only** (plus
literals). Bare right columns outside an aggregate (`SELECT q.px …`,
including `SELECT *` / `q.*`) are a planning error: with many right
rows per left row there is no single value to show. Left columns may
appear anywhere outside aggregates. This is validated in the planner
for the projection, `HAVING`, and `ORDER BY`.

`GROUP BY` in the same `SELECT` as a `WINDOW JOIN` is rejected (the
window aggregate would be ambiguous with the outer grouping); wrap the
window-join query in a derived table and group there. Window
functions (`OVER`), `SAMPLE BY`, and `LATEST ON` in the same `SELECT`
are likewise rejected. `HAVING` is allowed and acts as a per-left-row
post-filter over the window aggregates. `DISTINCT` applies to the
per-left output rows as usual. `ORDER BY`/`LIMIT`/`OFFSET` apply after
per-left evaluation.

## 4. WHERE placement

`WHERE` conjuncts (top-level `AND` conjuncts) are classified by the
columns they reference:

* left-only → filters left rows before the join (and may prune left
  partitions through the usual machinery);
* right-only → filters right rows before grouping, window membership,
  *and* prevailing-row determination (the prevailing row is the last
  surviving right row before the window);
* constant → treated as left-side;
* mixed (both sides in one conjunct) → unsupported error. A left×right
  condition cannot be evaluated before a specific right row exists, and
  every right row in the set would have to satisfy it per left row —
  express such filters as an aggregate argument instead (e.g.
  `SUM(CASE WHEN q.qty > 0 THEN q.px END)`), or filter in an outer
  derived table.

## 5. Execution strategy (no O(left × window))

`execute_query` dispatches a WINDOW JOIN select (like `SAMPLE BY`) to
a dedicated executor before the generic paths.

1. **Materialise both sides** with the existing columnar relation
   executor (`execute_source`), opening only referenced columns
   (keys, times, aggregate arguments, pushed `WHERE` conjuncts).
   This inherits, for free: in-memory and on-disk tables, daily
   partitions, `CLUSTER BY` parted/sorted layouts and their indexes,
   DELETE tombstones, sealed tails, and snapshot consistency. The
   right side is not ordered by the executor; grouping below sorts.
2. **Evaluate** key and time expressions per side over the relations
   (the ASOF materialised path's method), remapping right-side
   aggregate arguments to right-local column indexes.
3. **Group by key** (`HashMap<Vec<KeyVal>, _>`; `KeyVal` nulls excluded
   on the right, short-circuit-empty on the left). Groups with no left
   rows are dropped. Parallelism is by key group (`rayon`), so results
   are thread-count independent; a single dominant symbol is one group
   (handled in step 5 in linear time).
4. **Sort** each group's right rows by `(time, storage index)` and its
   left rows by `(time, storage index)`. Because both are sorted, the
   window ranges `[segL, segR)` sweep monotonically (step 5) — total
   O(R log R + L log L) per group, dominated by the sorts.
5. **Sliding window.** As left rows advance in time order, `segL`/`segR`
   only move forward. Each right row enters and leaves the maintained
   window at most once:
   * `count(*)`, `count(x)`: segment length / non-NULL counter;
   * `sum(x)`, `avg(x)`: running `i128` (integers), `f64`, or exact
     `Decimal` sum + count, added on entry and subtracted on exit
     (integer/decimal subtraction is exact; float sums may differ from
     a naive re-summing in the last bits, as with other float
     aggregates after a layout change — documented in the user guide);
   * `min(x)` / `max(x)`: monotone-index deque over the segment —
     amortised O(1) per entry/exit;
   * `first(x)` / `last(x)`: queue of the segment's non-NULL argument
     positions — front/back are the answers.
   Segment references are to per-aggregate typed argument vectors
   evaluated once over the right relation (long/float/timestamp/
   symbol/bool/text/numeric, chosen by the argument's planned type),
   not per-row `Value` materialisation per window.
6. **Fallback aggregates.** `median`, `stddev_*`/`var_*`,
   `array_agg`, `string_agg`, and any `DISTINCT` aggregate have no
   sliding maintenance; they are evaluated per left row by scanning
   its segment with the generic aggregate state machine. Correct but
   O(left × window) for those aggregates only (fast aggregates in the
   same query stay sliding). This keeps every aggregate the engine
   has usable in a window join without pretending a deque exists for
   it.
7. **Project** per left row: left columns come from the left relation,
   aggregates from the just-computed values, via the existing
   group-expression evaluator with a synthetic group key of the
   referenced left columns. `HAVING`, `ORDER BY`, `DISTINCT`,
   `OFFSET`/`LIMIT` then apply through the shared entry machinery.

Cancellation is checked per chunk while materialising/evaluating and
periodically inside group sweeps.

### Known v1 limits / future work

* Right-side partition pruning by the *global* window range
  (min/max over left rows) is not done: the right side scans every
  partition its `WHERE` allows. Correct across midnight; pruning is a
  pure optimisation once a per-key prevailing-row prefetch exists.
* One `WINDOW JOIN` per `SELECT`, outermost join only (see §2).
* `RANGE` bounds are constants (no per-left-row bound expressions).
* No direct disk-streaming path yet: both sides materialise (bounded
  by referenced columns). The prefix/sliding core is independent of
  where the columns came from, so a streaming right side can be
  adopted later without changing semantics.

## 6. Testing plan

* `tests/sql/window_join.test` — sqllogictest-style pinned outputs
  (WJ vs WJ1, inclusive bounds, ties, empty windows, cross-midnight,
  weighted average, no-key join, multi-key join, errors).
* `tests/window_join.rs` — differential test against a naive nested-loop
  reference on seeded random data (duplicate timestamps, NULL
  keys/prices, symbols present on one side only, empty windows,
  wider-than-data windows), run on in-memory, on-disk partitioned,
  and `CLUSTER BY` sealed layouts, before/after `DELETE` and
  `ALTER … ADD COLUMN`, with the same queries executed under rayon
  pools of 1, 2, and 4 threads.
* Benchmark (see the change report): tens of millions of quote rows /
  millions of trade rows on the Linux bench host, checking that
  wall time grows ~linearly in right rows + left rows, not in
  left × window.

## 7. Alternatives considered

* **Exploded join + `GROUP BY` left rowid** (repeat the left row per
  right row in its window, then aggregate): simplest to bolt onto the
  generic executor, but the intermediate relation is exactly
  O(left × window) rows — the cost this design exists to avoid.
* **Prefix sums per aggregate** (O(1) sum/count/avg per window after
  an O(R) prefix build): excellent for sums, but `min`/`max`/`first`/
  `last` need a segment tree or sparse table for the same guarantee,
  and float prefix subtraction (`prefix[R] − prefix[L]`) accumulates
  cancellation over the whole key history rather than over one window
  width. The sliding sweep gives the same asymptotics for every
  supported aggregate with one mechanism, at the price of sorting the
  group's left rows (already needed for binary search) — chosen.
* **A new `JoinType` returning one row per right row** (QuestDB-like
  row-expanding window join): rejected; kdb+ `wj`/`wj1` and the task's
  "aggregate the right table's rows" are per-left-row aggregates, and
  an expanding join cannot express `SUM(a*b)/SUM(b)` without a second,
  outer aggregation the user would have to write by hand.
