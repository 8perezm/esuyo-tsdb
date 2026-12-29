# kdb+ capability parity

This document states, capability by capability, what esuyo-tsdb supports
compared with kdb+: **present**, **partial** or **missing**. It is the
compatibility statement for users migrating financial workloads (ticks,
quotes, orders, bars) to this database: use it to see what works, what
works with limits, and what does not work yet.

`DELETE` works. Cluster *speed* is best effort; correctness and
availability are the priorities.

## How to read this document

- **Status** is `present`, `partial`, or `missing` against the kdb+
  capability.
- Evidence notes point at the user-facing documentation for each
  capability.
- "kdb+" below means the publicly documented product: columnar splayed and
  partitioned tables, q language, `s`/`g`/`p`/`u` attributes, ns timestamps,
  `aj`/`wj`/`xbar`/`fby` keywords, tickerplant/RDB/HDB/gateway
  tick architecture, IPC pub/sub with log replay, q scripts/stored functions,
  `peach` parallelism, and multi-machine gateway/TP fan-out.

### Architecture mapping (why the inventory is shaped this way)

| kdb+ component | Closest thing here | Verdict |
|---|---|---|
| Tickerplant (live feed, pub/sub, log) | WAL + replication stream; `COPY … WITH (SUBSCRIBE)` live feed + batch `COPY`/`INSERT` ingest | **Partial** — durable WAL/replay plus a leader-bound live COPY feed with exactly-once cursor replay; not yet a multi-client q-style tickerplant with fan-out to caught-up replicas |
| RDB (in-memory hot, recent ticks, subscriptions) | `--data-dir :memory:` engine + open daily partition | **Partial** — in-memory mode exists; no rolling real-time window or feed-driven RDB |
| HDB (historical splayed/partitioned on disk) | splayed column files, daily partitions, `.attrs`, `CLUSTER BY` parted slices | **Present** |
| Gateway (query routing) | `esuyo-gateway` PostgreSQL proxy with read/write routing and consistency modes | **Present** (different protocol, same role) |

The product deliberately exposes PostgreSQL SQL/wire rather than q. This is a
capability comparison, not a language comparison; anything that needs q
syntax itself is called out as missing.

---

## 1. Query capabilities

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| `aj` (as-of join, last quote ≤ trade) | **present** | `ASOF JOIN` + `LT JOIN` (strict `<`) with `TOLERANCE`, equality keys plus one implicit time comparison. Executed in `src/sql/exec.rs` (`execute_asof_join`, `try_asof_direct`, `asof_cursor_*`, `AsofDecomp`/`decompose_asof`, parallel match/gather); planned via `JoinType::Asof` in `src/sql/plan.rs:4073`. Tests: `tests/sql/timeseries.test`, `tests/ts_reference.rs`, `tests/layout_differential.rs`. Single time comparison only; kdb+ `aj`/`aj0` allow more general key/time forms. |
| full as-of join (extension: no single kdb+ primitive; equivalent to `aj` in both directions with mutual pairs kept once) | **present (extension)** | `SPLICE JOIN`: every row of both sides paired with the latest preceding row of the other side (mutual pairs once), `TOLERANCE` in both directions, bare-column `ON (sym)` keys. Merge executor `execute_splice_join` reusing `decompose_asof`, planned via `JoinType::Splice`. Tests: `tests/splice_join_255.rs` (incl. a nested-loop oracle at N=10k). |
| `wj` / `wj1` (window/interval join) | **present** | `WINDOW JOIN … RANGE BETWEEN … [WJ1]` with per-key time-interval aggregation, prevailing-row semantics, `TIME(...)`, `HAVING` and first/last tie ordering; planned in `src/sql/plan.rs`, executed in `src/sql/exec.rs`, documented in `docs/USER-GUIDE.md` §WINDOW JOIN. Tests: `tests/window_join.rs`, `tests/q11_window.rs`. `OVER (ROWS ...)` frames are still row-based and are a different feature. |
| `xbar` (time bucketing / bars) | **present** | `SAMPLE BY <n><unit>` with `FILL(NONE|NULL|PREV|LINEAR|<const>)`, `ALIGN TO FIRST OBSERVATION`, compound intervals. `src/sql/plan.rs` (`SampleByPlan`), executor in `src/sql/exec.rs`; tests `tests/sql/timeseries.test`, `tests/ts_reference.rs`. |
| Moving functions (`mavg`, `msum`, `mcount`, `mdev`, `mmin`, `mmax`, `mmed`) | **present** | Named `mavg/msum/mmin/mmax/mcount/mdev/mmed(x, n) OVER (...)` windows with typed slice kernels over the partition permutation (`WindowFunc::Moving`, `compute_financial_window_typed`), plus `ROWS n PRECEDING` frames and `mcount(*)`. Differential reference test: `tests/financial_aggregates.rs`. |
| Running/accumulating functions (`sums`, `avgs`, `maxs`, `mins`, `deltas`, `ratios`, `fills`, `prds`) | **partial** | Running forms via default/`UNBOUNDED PRECEDING` window frames and `lag`/`lead`; `deltas(x)`, `ratios(x)`, `fills(x)` and `prds(x)` are first-class window functions (typed kernels + generic fallback, tested in `tests/financial_aggregates.rs`). The `sums`/`avgs`/`maxs`/`mins` names are not supported as window functions (use `sum(x) OVER (...)` and plain aggregates instead). |
| Grouped/vector aggregates: `wavg`/VWAP | **present** | `wavg(weight, value)`, `vwap(price, size)`, `weighted_sum`/`wsum` in `AggFunc` / `sql::financial` with exact-decimal accumulators for numeric inputs; work in plain, grouped, filtered and `SAMPLE BY` shapes. Tests: `tests/financial_aggregates.rs`. |
| Percentiles (`percentile`, `percentile_cont`/`disc`) | **present** | `percentile_cont(p) WITHIN GROUP (ORDER BY x)` (continuous interpolation, numeric-exact for `NUMERIC` inputs) and `percentile_disc(p)` returning an actual sorted value; NULLs skipped, parallel-safe collecting kernel. `median` remains available. Tests: `tests/financial_aggregates.rs`. |
| Covariance / correlation (`covar_samp`, `covar_pop`, `corr`) | **present** | Two-operand `double precision` aggregates (aliases `cov`, `covariance`, `cor`). Pairwise NULL skipping, too-few-pairs / zero-variance → NULL, shifted cross-product accumulators merged in task order. Plain, grouped, filtered, `SAMPLE BY`, tombstoned and `UPDATE`d data in memory and on disk (clustered/sealed/compressed). Tests: `tests/financial_moments.rs`. No `OVER (...)` form (bucket via `SAMPLE BY`/`GROUP BY` in a derived table). |
| Exponential moving average (`ema(x, n)`) | **present** | Span-`n` recursive EMA window (`alpha = 2/(n+1)`, first non-NULL seed, NULLs carried over), `OVER (PARTITION BY … ORDER BY …)`; no frame. Generic window kernel, any numeric argument, byte-identical across rayon thread counts. Tests: `tests/financial_moments.rs`. |
| Pivots (`piv`, `crosstab`, `PIVOT`) | **present** (no `crosstab()` function) | SQL-standard `PIVOT (agg FOR col IN (values))` as a table factor, plus the statement form `PIVOT t ON col IN (...) USING agg GROUP BY ...` (see [USER-GUIDE.md](USER-GUIDE.md) §PIVOT). Explicit value lists only: `IN (ANY)` / `IN (SELECT ...)` are refused with `0A000`, and PostgreSQL's `crosstab()` table function is unsupported. |
| `fby` (group-then-apply vector op) | **partial** (composable) | `GROUP BY` and window `PARTITION BY` cover most uses; no `fby` syntax. `tests/sql/aggregates.test`, `tests/sql/windows.test`. |
| Joins of each kind | **partial** | `INNER`/`JOIN`, `LEFT [OUTER]`, `RIGHT [OUTER]`, `FULL OUTER`, `NATURAL`, `CROSS`, comma joins, `ON`/`USING`, chained joins, `ASOF`/`LT`, derived tables; planned in `src/sql/plan.rs` (`JoinType`), tested in `tests/sql/joins.test`. Missing: the `pj`/`uj`/`ej` q-join variants. |
| Subqueries | **partial** | Scalar, `IN`/`NOT IN (SELECT …)`, `EXISTS`/`NOT EXISTS`, derived tables present (`tests/sql/subqueries.test`); correlated forms work for the decorrelated shapes listed in [USER-GUIDE.md](USER-GUIDE.md) (equality-correlated scalar/`EXISTS`/`IN`/`ANY`/`ALL`, `LATERAL` derived tables) and are refused with `0A000` outside them. |
| CTEs | **partial** | Non-recursive `WITH` present (`tests/sql/subqueries.test`); recursive CTEs unsupported (`README.md` §SQL). |
| Views (user-defined) | **present** | `CREATE [OR REPLACE] VIEW` / `DROP VIEW` are planned and executed (`src/sql/plan.rs::plan_create_view`, `src/sql/exec.rs::execute_create_view`); definitions persist and are queryable. `CREATE PROCEDURE` remains absent. |

## 2. Data types

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Nanosecond timestamps | **present (internal) / partial (wire)** | `ColumnType::Timestamp` is 8-byte ns since epoch (`src/types.rs:119-120`, `TIMESTAMP_NULL` at `:35`); over the wire timestamps are truncated to microseconds (`README.md` line 176-177; `docs/PROTOCOL.md` type mapping). |
| Time/date arithmetic | **partial** | `date_trunc`, `extract`/`date_part`, `now` exist. `DATE` is a distinct SQL type (stored as midnight ns in a TIMESTAMP column): `date ± integer` → date, `date - date` → integer days, `::date` truncates to midnight. `TIMESTAMP ± integer` is **refused** with `42883` (PostgreSQL has no such operator); TIMESTAMP ± interval remains supported via ns folding. No interval/date/time storage column types; fixed-width "day" is 86400 s, so calendar-aware month arithmetic, `age`, and tz types are absent. See `docs/USER-GUIDE.md` and `tests/date_arithmetic.rs`. |
| Strings | **present (kdb+ model)** | `SYMBOL` is an interned enumeration (4-byte dictionary index, as in kdb+ symbols); declared `TEXT`/`VARCHAR` (and `CHAR`/`JSON`/`JSONB`/`NAME`) are per-partition char-vector storage (8-byte offsets + blob, never the global dictionary; a per-partition in-blob dictionary covers repeats while distinct values stay under 16,384, plain literals beyond), matching kdb+ strings (`src/types.rs`, `src/symbol.rs`, issue #226). Values may contain `\n`/`\r` (any character except NUL, as in PostgreSQL). See [USER-GUIDE.md](USER-GUIDE.md) "TEXT vs SYMBOL" for when to use which. |
| GUIDs | **present** | First-class `ColumnType::Uuid` / `SqlType::Uuid` (16 fixed bytes, `src/uuid.rs`, `src/types.rs`), PostgreSQL OID 2950 on the wire and in `pg_type`, canonical `8-4-4-4-12` text and raw-16-byte binary forms, `gen_random_uuid()`/`gen_random_guid()`, comparisons/ordering/GROUP BY/joins/DISTINCT, both COPY directions, ALTER ADD/DROP, and WAL replication. NULL sentinel is the all-zero GUID (kdb+ convention; the one documented deviation from PostgreSQL, see the GUID notes in [USER-GUIDE.md](USER-GUIDE.md)). `GUID` is accepted as a parse alias for `uuid`. |
| Nested arrays (lists, dicts, tables-in-cells) | **missing** | All column types are scalar/fixed-width (`src/types.rs:97-128`); `array_agg` returns PostgreSQL array *literal text*, not an array value (`src/sql/expr.rs:104`). No list/dict column representation. |

## 3. Storage

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Splayed / partitioned tables | **present** | One directory per UTC day per table, one flat little-endian file per column, mmap per column (`src/lib.rs:1-13`, `README.md` §On-disk layout, `src/partition.rs`). This is the HDB shape. |
| Attributes (`s`, `g`, `p`, `u`) | **partial** | Persisted `sorted` flag (`.attrs`), `grouped` symbol index (`.gidx`), and `parted` slice index (`.parted`) in `src/attributes.rs:1-14`; SQL `ALTER TABLE SET/DROP SORTED|GROUPED` in `src/sql/plan.rs:206-227`, `CLUSTER BY` in `plan.rs`; exercised by `tests/schema_alter.rs:357` and `tests/cluster_sql.rs`. Attribute-aware scans in `src/sql/catalog.rs`. No user-visible `u`nique attribute; attributes are engine-maintained, not q-style `x` syntax. |
| Compression (on-disk block compression) | **present** | `src/compress/` (bit-pack, delta, dictionary, LZ4 blocks) and `src/compression.rs` encode closed partitions into an immutable `.compression` generation; `COMPRESS TABLE [t] [FOR DATE '…']` is a SQL statement, covered by the compression section of [USER-GUIDE.md](USER-GUIDE.md). Encoding requires a `.closed` marker; SQL `COMPRESS TABLE` closes older-than-newest open partitions itself (a logged `ClosePartition` on a leader) and refuses/skips the newest open day. Late rows for a closed/compressed date are refused (55000). |
| Tiering (hot/warm/cold across devices) | **missing** | No storage-tier policy; "tier" hits in `src/` are numeric precision tiers and snapshot state. Only daily partitions plus `SEAL`/`CLOSE` (library API) exist — `docs/USER-GUIDE.md` §CLUSTER BY. |

## 4. Ingest and real-time subscription

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Bulk ingest | **present** | `COPY FROM STDIN` text/CSV/binary, all-or-nothing chunked load (`src/pg/copy.rs`, `tests/ingest_copy.rs`), `INSERT ... VALUES`/`SELECT`/`RETURNING`, fast paths (`tests/ingest_fast.rs`). Server-side file paths are available to superuser sessions when the server is started with `--copy-dir` (refused with `42501` otherwise, as in PostgreSQL). |
| Publish/subscribe (tickerplant → subscribers), streaming feed | **partial (v1)** | `COPY (SELECT …) TO STDOUT WITH (FORMAT binary, SUBSCRIBE [, FROM_SEQ n [, FROM_ORDINAL k]])` streams committed rows in WAL-seq order from a durable cursor, with exactly-once replay across disconnect and listener restart, lag cut-off, DELETE `D` control rows and in-memory live-only mode (`tests/pubsub_wire.rs`, `tests/pubsub_replay.rs`, `tests/pubsub_throughput.rs`). Leader-bound only; no continuous-query engine or replica fan-out yet. `LISTEN`/`UNLISTEN`/`NOTIFY` + `pg_notify()` are implemented separately with PostgreSQL commit-time semantics (`src/sql/notify.rs`, `tests/notify_lock_wire.rs`), node-local only (not replicated); the feed does not use them. |
| Streaming results to a client | **partial** | Bounded-memory `SELECT` streaming and `COPY ... TO STDOUT` streaming with backpressure (`tests/select_stream.rs`, `tests/copy_out_stream.rs`, `src/pg/select_out.rs`, `src/sql/exec.rs` streaming batches). This is *query result* streaming, not a live subscription. Queries that must materialise (sorts/aggregates) still buffer. |
| Log replay / recovery | **present** | WAL append/flush, snapshot catch-up, `replay_wal` (`src/repl/apply.rs:1579`), manual replication and Raft apply (`src/repl/log.rs`, `src/repl/raft.rs`), `docs/REPLICATION.md`, `tests/repl_wal.rs`, `tests/repl_replication.rs`, `tests/raft_cluster.rs`. |

## 5. Scripting / stored functions

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| q scripts, stored functions, lambdas | **partial** | SQL stored functions are implemented: `CREATE FUNCTION … LANGUAGE sql` with scalar/`SETOF`/`TABLE` returns, defaults, `STRICT`, and bounded nesting (`src/sql/udf.rs`, tests `tests/sql_udf.rs`). `CREATE PROCEDURE`, `DO`, `CALL` and q-script lambdas remain unavailable. PostgreSQL `PREPARE`/`DEALLOCATE` exist as session prepared statements (`src/pg/mod.rs:1088-1099`), which are not stored functions. |

## 6. Parallelism

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Parallel scan/aggregate/sort/join (`peach`) | **present (intra-node)** | `rayon` dependency (`Cargo.toml:18`); `par_iter`/`into_par_iter` across scans, grouped aggregation, stable parallel sort, hash-join probe and ASOF matching (`src/sql/exec.rs:13169, 13443, 17110, 21528, 23274`, plus chunked execution designed around 256Ki-row tasks in `exec.rs:4-57`). No cross-node query parallelism (that is a "later" item under scaling). |

## 7. Scaling across machines

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Clustering, replication, automatic failover | **present** | Manual leader/replica with WAL and HMAC-v3 auth (`docs/REPLICATION.md`, `src/repl/*`, `tests/repl_auth_mitm.rs`); Raft quorum-committed writes, membership and snapshots (`docs/RAFT.md`, `src/repl/raft.rs`, `tests/raft_cluster.rs`, `tests/raft_membership.rs`, `tests/raft_restart.rs`). Known gaps: no pre-vote/check-quorum step-down (`docs/RAFT.md` §Known gaps). Cluster speed is best-effort. |
| Read gateway / query fan-out | **partial** | `esuyo-gateway` leader discovery, read/write routing, per-session consistency modes (`docs/GATEWAY.md`, `src/gateway/*`, `tests/gateway.rs`, `tests/gateway_write_routing.rs`, `tests/replica_consistency.rs`). Fan-out of one query across nodes (kdb+ gateway parallelism) is not implemented. |

## 8. Operations and security

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Authentication | **partial** | SCRAM-SHA-256 (default), md5, cleartext, trust; the configured `--user` is a bootstrap superuser and SQL-created roles carry table/column privileges (`README.md` §Security model, [USER-GUIDE.md](USER-GUIDE.md) §Users, roles and privileges, `docs/PROTOCOL.md`). Cluster replication uses mutual HMAC-SHA256 + per-frame MAC (`src/repl/*`, `tests/repl_auth_mitm.rs`). |
| Transport security | **missing** | `SSLRequest`/`GSSENCRequest` answered `N`; plaintext listener. TLS is out of scope for v1; use an encrypted transport you provide or keep the listener on loopback. |
| Backup/restore | **partial** | Offline `admin backup`/`verify`/`restore` with CRC32C+SHA-256 manifest digests and destination/data-directory locks, plus online backups while the server runs (SQL `BACKUP TO`, incremental chains, point-in-time restore from archived WAL) — see `docs/OPERATIONS.md`. No backup encryption. |
| Health/metrics | **present** | `/health`, `/ready`, `/metrics` with opt-in, loopback-only-by-default listener (`src/ops.rs:1203-1302`, `docs/OPERATIONS.md`). |
| `DELETE` (owner hard requirement) | **present** | `Statement::Delete` planned (`src/sql/plan.rs`, `plan_delete`), executed on disk and in memory (`execute_delete`/`execute_delete_mem` in `src/sql/exec.rs`), tombstone bitmaps carried across ALTER/SEAL and replicated (`tests/delete_equivalence.rs`, `tests/delete_replication.rs`, `tests/delete_matrix_*`, `tests/alter_after_delete.rs`). `DELETE ... RETURNING` (columns, `*`, expressions, aliases) is supported over both query protocols with the projected result types, bounded by a 1,000,000-row cap (`ESUYO_DELETE_RETURNING_MAX_ROWS`) that rejects before deleting; see `tests/delete_returning*.rs`. |
