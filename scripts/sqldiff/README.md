# SQL differential harness (`sqldiff`)

Randomized differential testing of the whole esuyo SQL surface against an
**independent reference written in Python**. The reference (`oracle.py`,
`queries.py`) computes every expected answer from PostgreSQL / kdb+ semantics
documented in `docs/`; it never calls the engine and never uses the engine to
check itself.

## What it covers

* Schemas with **all supported types**: `bool, short, int, long, real, float,
  symbol, timestamp, numeric(18,2), uuid`, with NULLs (including the kdb+
  sentinels), negative and extreme values, ties.
* Several day partitions (with a gap day), few and many symbols, shuffled /
  ts-sorted / symbol-sorted storage.
* Physical variants: **in-memory tables**, clustered (`CLUSTER BY`), sealed
  (`SEAL TABLE`), compressed (`COMPRESS TABLE`, disk only), plus deterministic
  **UPDATE** and **DELETE** partition variants.
* Random queries: `WHERE` (three-valued logic, AND/OR/NOT, IN/NOT IN/BETWEEN,
  IS NULL), `GROUP BY` + `HAVING`, `ORDER BY` + `LIMIT/OFFSET`, aggregates,
  window functions (`row_number`, `rank`/`dense_rank`, `lag`/`lead`, moving
  `ROWS BETWEEN` frames for `sum/avg/count/min/max/first_value/last_value`),
  `SAMPLE BY` with **every FILL** (`NULL`, `PREV`, `LINEAR`, constant `0`,
  `NONE`) and `ALIGN TO FIRST OBSERVATION`, `ASOF JOIN` / `LT JOIN` (with
  tolerance), `WINDOW JOIN` (`WJ` and `WJ1`), `LATEST ON`, inner and left joins,
  expressions and casts, and `UPDATE`/`DELETE ... RETURNING`.
* **Both wire protocols**: each case runs twice — once through a text cursor
  (psycopg's *simple* query protocol) and once through a binary cursor (the
  *extended* protocol with binary result formats).

Every mismatch/error can be shrunk with a delta-debugging reducer to the
smallest reproduction (fewest rows, fewest storage flags) and is recorded in a
JSON report.

## Running (Linux benchmark host only)

Build the server first:

```sh
cd ~/bench/wt-query-check/src
export PATH="$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh \
  CARGO_TARGET_DIR=$HOME/bench/wt-query-check/target \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo build --bin esuyo-server
```

Then run the harness (small smoke test first, then thousands of cases):

```sh
export PYTHONPATH="$HOME/bench/pyclient:$PWD/scripts"
flock -s -w 3600 ~/bench/bench.lock timeout 3500 \
  python -m sqldiff.harness \
    --server $HOME/bench/wt-query-check/target/debug/esuyo-server \
    --cases 3000 --shrink --out sqldiff-report.json
```

Use `--protocol simple|extended` to run one protocol only, `--start N` to
resume, `--max-report N` to cap recorded mismatches. The process starts its
own loopback servers with `--auth trust`, waits for readiness, recreates
tables per case, and terminates **only** the PIDs it started. All builds and
runs must be under `flock -s ~/bench/bench.lock` and a `timeout`.

Each disk case gets a **fresh server/data dir**: a single long-lived disk
server accumulates WAL apply state across the per-case DML + DROP/CREATE
cycles and can hit a `replication log gap` that poisons every later case
(a separate durability defect, not a SQL-result mismatch). The report is
also checkpointed every 250 cases so a killed long run still leaves partial
results.

## Interpreting a report

`counts.checked` counts query/protocol executions that returned rows;
`counts.mismatch` counts mismatches plus engine errors. For each mismatch the
report stores the case, mode (`mem`/`disk`), protocol, query name, SQL, and the
actual vs expected rows; with `--shrink`, a `shrunk` object holds the minimal
row set and query. Fix the product where it is wrong (using the documented
PostgreSQL/kdb+ semantics as the arbiter) and add a durable Rust test.
