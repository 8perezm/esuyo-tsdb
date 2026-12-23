# Memory limits for large queries

A single query must not be able to take down the server. This document
records what happened before the guard existed, what the guard does, how
to configure it, and what it deliberately does not do.

## Baseline: what happened before

Measured on Linux with `examples/memlimit_probe.rs`, an in-memory table
and the process capped by `ulimit -v 8388608` (8 GiB) so the host was
never at risk. `VmHWM` is Linux's peak resident set size.

| Query | Rows | Peak RSS before query | Peak RSS after query | Delta |
|---|---:|---:|---:|---:|
| `SELECT k, v FROM probe ORDER BY v` | 4,000,000 | 77 MB | 479 MB | ~402 MB |
| same | 30,000,000 | 483 MB | 3,422 MB | ~2.94 GB |
| `SELECT k % 1000000, count(*) ... GROUP BY 1` | 4,000,000 | 77 MB | 1,472 MB | ~1.40 GB |
| `SELECT k, row_number() OVER (ORDER BY v) ...` | 4,000,000 | 77 MB | 296 MB | ~219 MB |

Memory grows linearly with the input. Extrapolated to the 1,000,000,000
rows from the problem statement, the `ORDER BY` needs tens of GB and the
high-cardinality `GROUP BY` far more — an ordinary process OOM, taking
down every other connection including the `INSERT` producers. There was
no engine-level limit: `--result-memory-limit-bytes` (default `0`) only
*estimated* the finished `ResultSet` in the wire layer and rejected it
**after** it had been built, which is too late to prevent the OOM.

Reproduce (Linux only). Build the probe example first — a plain
`cargo build --release --bin esuyo-server` does not build it — then run
the current build:

```sh
cargo build --release --locked --example memlimit_probe
```

```sh
(ulimit -v 8388608; \
  ./target/release/examples/memlimit_probe --rows 30000000 --query order)
```

On the current build the 30M-row `ORDER BY` no longer runs to the
pre-guard baseline above: the guard refuses it before it builds the
relation. Current output (30M rows loaded, `peak_rss_kb` after load
and at the refusal):

```text
loaded rows=30000000 load_ms=66352 peak_rss_kb=487152
query=order error=result would exceed the per-statement memory limit: query needs at least 2880000000 more bytes, exceeding the server total memory limit of 4294967296 bytes query_ms=712 peak_rss_kb=2367540
```

(Timings and the exact refusal point vary by host and by the memory
limits in effect; the byte counts in the error are the guard's
estimate for this query shape. The table at the top is the
historical pre-guard baseline, kept to show why the guard exists.)

## What the guard does now

`src/sql/mem_budget.rs` implements a cooperative budget, analogous to
statement cancellation:

- A `QueryGuard` is installed for the duration of every statement in
  `Engine::execute_parsed`. It is thread-local because each wire
  statement executes on one `spawn_blocking` thread.
- Executors call `mem_budget::charge(bytes)` at the points where they
  are about to retain large buffers:
  - `run_select`: once up front for plain row queries (the selected row
    count and output width are known before any output is built), and
    per produced chunk for aggregate queries (where the number of
    groups, not the number of scanned rows, determines memory — so
    `count(*)` over a billion rows stays cheap).
  - `finalize_task_outputs` / `finalize_direct_chunks`: before the group
    entries and the ORDER BY key matrix are allocated.
  - `execute_select_complex`: after a materialised join/CTE relation and
    before window columns are added.
  - `execute_with_windows`: after the base relation and after the window
    column vectors.
  - `INSERT ... VALUES` literals: the fast-INSERT path
    checks its parsed literal rows against the effective budget before
    appending (`fast_insert_estimate` in `src/sql/exec.rs`), and the
    planner path charges the same AST cost model as query-shape
    `VALUES` (`plan_insert` in `src/sql/plan.rs`). Previously literals
    bypassed every guard. The fast path genuinely builds no AST, so
    its estimate is its real retained size (row vectors + cells +
    owned text), not the AST model.
  - `CREATE UNIQUE INDEX`: `validate_existing_unique`
    charges its materialised encoded key set (key bytes + per-key
    overhead) like `existing_ordered_keys` already did.
  - TVF/SRF expansion (`generate_series`, `unnest`): the pre-expansion
    check now reads the *effective* limit (session `SET` included)
    instead of always the engine default.
- Charges are recorded against the statement and against a global
  total, with compare-and-exchange loops so concurrent statements cannot
  race past either limit. Reservations are released when the statement
  ends. A rejected charge is rolled back.
- Exceeding a limit returns `Error::ResultTooLarge` with a message that
  names the limit and the byte count; over the PostgreSQL wire that is
  SQLSTATE `53200`. Only the offending statement fails: the connection
  stays usable, other sessions continue, and writes are unaffected
  because they never charge.
- The byte estimates are deliberately conservative (roughly 32 bytes per
  retained projected/order cell, 512 bytes per aggregate group, split
  across typed metas/accumulators). They are calibrated against the
  baseline above: the 30M-row `ORDER BY` that peaked at 3.4 GB is refused
  under a 1 GiB limit *before* it builds its relation, and a
  1M-group aggregate over 4M rows (1.4 GB peak) is refused, while the
  same 1M groups over 1M rows (~745 MB peak) still succeeds.

The existing bounded paths stay bounded and unchanged: simple
single-table `SELECT`s over disk tables and `COPY ... TO STDOUT` stream
through a bounded channel and never enter `execute_parsed`; fast
`INSERT`s bypass parsing entirely. Neither path calls `charge`, so their
latency is unchanged.

## Configuration

| Knob | Default | Where |
|---|---|---|
| Per-statement budget | min(1/8 of physical memory, 4 GiB) | `--query-memory-limit-bytes`, `ESUYO_QUERY_MEMORY_LIMIT_BYTES`, `EngineOptions::query_memory_limit_bytes`, `SET esuyo_query_memory_limit` |
| Process-wide total | min(1/4 of physical memory, 4 GiB) | `--total-memory-limit-bytes`, `ESUYO_TOTAL_MEMORY_LIMIT_BYTES`, `EngineOptions::total_memory_limit_bytes` |

Values are bytes; `SET` and environment values also accept `kb`, `mb`
and `gb` suffixes (e.g. `'256mb'`, `2gb`). `0` disables the guard —
on *every* guard, uniformly: the SELECT-side
materialisation charge, the pre-parse VALUES estimate, the
`plan_values_query`/`plan_insert` charges, the fast-INSERT check,
the TVF expansion estimate and the COPY/unique-key staging bounds
all treat `0` as unlimited (the TVF hard row cap of 100,000 rows
and the 1,000,000-row VALUES cap still apply; they are shape caps,
not memory budgets). The engine constructor sets the process-wide total (last engine
opened wins, as with the decoded-column cache); the wire server also
sets it from `PgConfig` when it starts. Per session,
`SET esuyo_query_memory_limit` installs an override for subsequent
statements on that connection; `RESET esuyo_query_memory_limit` or
`SET ... = DEFAULT` restores the server default. When the operator
value is positive it is a safety ceiling: a superuser session may
raise or disable it, any other role may only lower it or reset it to
the operator value (raising it or setting `0` fails with SQLSTATE
`42501`). When the operator value is `0`, any session value is
allowed.

`--result-memory-limit-bytes` / `SET esuyo_result_memory_limit` are a
separate, older guard: they still reject a *finished* result over the
given size and are off by default. They are not a substitute for the
budgets described here. The same operator-ceiling rule applies to
`esuyo_result_memory_limit` when the operator sets a positive value.

## What the defaults do on a 16 GiB host

The defaults above are `min(RAM/8, 4 GiB)` per query and
`min(RAM/4, 4 GiB)` in total. On a 16 GiB host those evaluate to
**2 GiB per query** and 4 GiB total. Refactored constants below
apply on every host size.

The pre-parse VALUES estimate for a 1,000,000-row single-column
list is `rows*512 + atoms*4096 + atom bytes` ≈ **4.61 GB**
(cost model, `pg_compat::check_values_row_cap`; the per-atom
constant is chosen so the estimate covers the full AST + plan +
execution peak). That estimate exceeds **both** the 16 GiB host's
2 GiB per-query default **and** the 4 GiB cap that larger hosts
hit, so a 1M-row VALUES query is **refused with `53200`**
before the AST is built (fast, no large allocation) on every
host size. On a 16 GiB host roughly **465,000**
narrow rows (~2 GiB estimate) still fit the default; a 100,000-row
VALUES list (~460 MB estimate) passes with
default settings on any host. This is a deliberate, documented
behaviour change: operators who legitimately need 1M-row VALUES
lists raise `--query-memory-limit-bytes` /
`ESUYO_QUERY_MEMORY_LIMIT_BYTES` (and the total, if several such
queries run concurrently) accordingly; the estimate is
conservative, so a refused query may in reality have fitted.
A superuser session can disable the guard for the session with
`SET esuyo_query_memory_limit = 0`; non-superuser sessions cannot
raise or disable an operator-set limit (see above).

## Trade-offs and limitations

- The guard counts retained bytes at allocation checkpoints, not real
  allocator usage. It is a bound with a safety margin, not an exact RSS
  measurement; a query with several free/rebuild phases may be charged
  for both phases.
- Enforcement is cooperative. A single checkpoint can allocate up to
  one chunk (`CHUNK_ROWS = 262144` rows) before the next check, and a
  parallel chunk may already be in flight when a sibling trips the
  limit. Overshoot is therefore bounded by a few chunks times the
  number of chunks running in parallel.
- The total is per process. Several engines in one process share it;
  opening another engine resets its limit to that engine's option value.
- Streaming and top-k paths already avoid materialisation, but they are
  shape-dependent; a query that falls back from streaming is charged as
  a normal materialising query.
- Only a superuser session can raise or disable its own session limit
  with `SET esuyo_query_memory_limit` when the operator set a
  positive limit; other roles can only lower it or reset it to the
  operator value. With an operator value of `0` (no limit) any
  session may set any value. The process-wide total budget
  (`--total-memory-limit-bytes`) still applies to every session.
- `tests/memlimit.rs` covers the per-query and wire behaviour (including
  53200, connection reuse and continuing writes); unit tests in
  `src/sql/mem_budget.rs` cover limit parsing, rollback on rejection,
  release after a statement, the cross-query total and the session
  override.
