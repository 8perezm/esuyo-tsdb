# Moving from q-style tasks to SQL

This is a short orientation for someone who already thinks in q and wants to
do the same work in esuyo-tsdb. It maps familiar task names to the SQL in this
repository; it is not a language reference and makes no performance claims.
The time-series and maintenance statements below were exercised against this
build on 2026-12-15; rows that are conceptual storage mappings are marked as
such in Notes. See [`examples/`](../examples/) for runnable versions and
[GETTING-STARTED.md](GETTING-STARTED.md) for the setup and the exact list of
commands that were run. For capability status, see [KDB-PARITY.md](KDB-PARITY.md).

## Query mapping

| Familiar q task | SQL here | Notes |
|---|---|---|
| `select ... by sym from t` | `SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym` | Ordinary `GROUP BY`; aggregate result types follow PostgreSQL (`sum(bigint)` → `numeric`). |
| `xbar`/time buckets | `SAMPLE BY 30m` with `avg`, `count`, `vwap`; `FILL(NULL|PREV|LINEAR|<const>)` for empty buckets | Buckets align to the epoch unless `ALIGN TO FIRST OBSERVATION`; no separate `GROUP BY`. |
| `aj` (as-of join, last quote ≤ trade) | `ASOF JOIN quotes q ON (t.sym = q.sym)` | Left-join semantics, one implicit time comparison; `LT JOIN` is strict `<`; `TOLERANCE` drops stale matches. |
| `wj`/`wj1` (window join) | `WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING` | Aggregate arguments may reference only the right-hand table; `WJ1` selects prevailing-row semantics. |
| `lj` (left join on equality) | `LEFT JOIN quotes q ON t.sym = q.sym` | Standard SQL left join. |
| `wavg`/VWAP | `wavg(qty, px)` / `vwap(px, qty)` | Weighted aggregates; exact-decimal accumulators for `NUMERIC` inputs. |
| `mavg`/`msum`/`mcount` | `mavg(px, 20) OVER (PARTITION BY sym ORDER BY ts)` | Named moving window functions; `ROWS n PRECEDING` frames also work. |
| Running `sums`/`deltas`/`fills` | `sum(px) OVER (ORDER BY ts)`, `deltas(px) OVER (...)`, `fills(px) OVER (...)` | Window functions over the designated timestamp order. |
| `select last ... by sym` | `LATEST ON ts PARTITION BY sym` | `WHERE` goes after the clause. Use `DOUBLE` prices: NUMERIC columns currently project as NULL (see [OWN-DATA-ROUGH-EDGES.md](OWN-DATA-ROUGH-EDGES.md) #14). |
| `percentile` | `percentile_cont(0.95) WITHIN GROUP (ORDER BY px)` | `percentile_disc` returns an actual stored value. |
| `piv` | `GROUP BY` plus conditional aggregation | No pivot operator. |

## Storage and ingest mapping

| Familiar q concept | Here | Notes |
|---|---|---|
| Splayed / date-partitioned table | daily `YYYY.MM.DD/<table>/` directories with one flat file per column | The first `TIMESTAMP` column routes rows to a partition. |
| `.Q.dpft` (partitioned save) | `CREATE TABLE ... CLUSTER BY (sym)` + daily partitions; `SEAL TABLE t FOR DATE '...'` | `CLUSTER BY` keeps sealed partitions sorted by symbol with a slice index. |
| `s#`/`g#`/`u#` attributes | `CLUSTER BY (sym)` and engine-maintained indexes: `ALTER TABLE t SET GROUPED sym`, `ALTER TABLE t SET SORTED ts` | Attributes are not user-visible q-style tokens; the planner uses them automatically. `SET SORTED` validates that the ts column is already sorted and errors if it is not. |
| Upsert with a key | `CREATE TABLE t (... PRIMARY KEY (sym, ts))` + `INSERT ... ON CONFLICT (sym, ts) DO UPDATE SET px = excluded.px` | A keyed table keeps an in-memory key index; the conflict target is **mandatory** (`ON CONFLICT DO UPDATE` alone is rejected). Do not combine `PRIMARY KEY` with `CLUSTER BY` on one table in this build — see [OWN-DATA-ROUGH-EDGES.md](OWN-DATA-ROUGH-EDGES.md) #15. |
| `update`/`delete` on ticks | `UPDATE t SET px = ... WHERE ...` / `DELETE FROM t WHERE ...` | Both take a statement-start snapshot; `UPDATE`/`DELETE ... RETURNING` is available. |
| Reclaiming space | `VACUUM [TABLE] t` or `VACUUM TABLE t FOR DATE '...'` | Deleted/updated rows keep their space until a vacuum, seal, or compress rewrite; threshold auto-vacuum is opt-in. |
| On-disk compression | `SEAL TABLE t FOR DATE '...'` then `COMPRESS TABLE t [FOR DATE '...']` | SEAL needs a `CLUSTER BY` column and COMPRESS needs a closed partition; SQL closes older-than-newest open days itself; the newest open day is refused. Late rows for a closed/compressed date are refused (`55000`). Both were verified on a plain `CLUSTER BY` table with rows. |
| Tickerplant subscription | `COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)` | A durable, leader-bound live feed with an exactly-once resume cursor; not a q IPC publisher. The table form is the exercised shape; add `FROM_SEQ`/`FROM_ORDINAL` to resume. |
| RDB (hot in-memory) | `--data-dir :memory:` for a throwaway engine; the open daily partition for a persistent one | No rolling in-memory window driven by a feed. |
| HDB / gateway | on-disk daily partitions + `esuyo-gateway` read/write routing | The gateway is a PostgreSQL proxy, not q IPC. |

## What does not map directly

- q language itself: stored functions, lambdas, `peach` as a user primitive,
  q IPC, and `x`-style attribute syntax are not exposed. The engine exposes
  PostgreSQL SQL and wire protocol instead.
- Nested lists/dicts and table-in-cell columns: columns are scalar and
  fixed-width; `array_agg` yields array *literal text*, not an array value.
- Time zones: timestamps are UTC wall-clock values; a value with an offset
  is normalised to UTC, and there is no `TIMESTAMPTZ` column type. The CSV
  loader refuses offset-bearing values unless you opt in.

## Where to go next

- [GETTING-STARTED.md](GETTING-STARTED.md) — install, load your own CSV, ten queries.
- [examples/](../examples/) — generator, loader and query scripts to run end to end.
- [USER-GUIDE.md](USER-GUIDE.md) — full SQL reference and time-series features.
- [KDB-PARITY.md](KDB-PARITY.md) · [KDB-GAPS.md](KDB-GAPS.md) — detailed capability status.
