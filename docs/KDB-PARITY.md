# kdb+ capability parity — gap analysis for v1

Scope: this repository (`esuyo-tsdb`), read-only source; the only new file is
this one. No builds were run and no benchmark numbers appear here.

Owner's v1 target (as stated): a finished general-purpose time-series database
matching kdb+ capabilities **with clustering**, aimed at the financial workloads
kdb+ is used for (ticks, quotes, orders, bars, as-of and window joins, intraday
plus historical, real-time feeds). `DELETE` must work. Cluster *speed* is best
effort for now; correctness and availability are not.

## How to read this document

- **Status** is `present`, `partial`, or `missing` against the kdb+ capability,
  not against the project's own roadmap.
- Evidence is a code path or test in this tree. Doubtful claims were verified
  against code and, for the financial aggregates, against independent
  reference calculations (see **Verification notes** below). Four stale
  documentation claims have been corrected: `docs/design/DELETE.md` now opens
  as IMPLEMENTED and documents `DELETE ... RETURNING`; the timestamp ±
  interval claim is stated accurately; `wj`/`wj1` is `present` (not
  `missing`); and reclaimed deleted space is DONE via `VACUUM`, not just
  `SEAL`/`ALTER`.
- "kdb+" below means the publicly documented product: columnar splayed and
  partitioned tables, q language, `s`/`g`/`p`/`u` attributes, ns timestamps,
  `aj`/`wj`/`xbar`/`fby`/`wavg`/`percentile`/`piv`, tickerplant/RDB/HDB/gateway
  tick architecture, IPC pub/sub with log replay, q scripts/stored functions,
  `peach` parallelism, and multi-machine gateway/TP fan-out. No private or
  local kdb+ material was consulted.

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
| `wj` / `wj1` (window/interval join) | **present** | `WINDOW JOIN … RANGE BETWEEN … [WJ1]` with per-key time-interval aggregation, prevailing-row semantics, `TIME(...)`, `HAVING` and first/last tie ordering; planned in `src/sql/plan.rs`, executed in `src/sql/exec.rs`, documented in `docs/USER-GUIDE.md` §WINDOW JOIN. Tests: `tests/window_join.rs`, `tests/q11_window.rs`. The earlier "missing" verdict was stale (see Verification note 5). `OVER (ROWS ...)` frames are still row-based and are a different feature. |
| `xbar` (time bucketing / bars) | **present** | `SAMPLE BY <n><unit>` with `FILL(NONE|NULL|PREV|LINEAR|<const>)`, `ALIGN TO FIRST OBSERVATION`, compound intervals. `src/sql/plan.rs` (`SampleByPlan`), executor in `src/sql/exec.rs`; tests `tests/sql/timeseries.test`, `tests/ts_reference.rs`. |
| Moving functions (`mavg`, `msum`, `mcount`, `mdev`, `mmin`, `mmax`, `mmed`) | **present** (except `mmed`) | Named `mavg/msum/mmin/mmax/mcount/mdev(x, n) OVER (...)` windows with typed slice kernels over the partition permutation (`WindowFunc::Moving`, `compute_financial_window_typed`), plus `ROWS n PRECEDING` frames and `mcount(*)`. Differential reference test: `tests/financial_aggregates.rs`. |
| Running/accumulating functions (`sums`, `avgs`, `maxs`, `mins`, `deltas`, `ratios`, `fills`, `prds`) | **partial** | Running forms via default/`UNBOUNDED PRECEDING` window frames and `lag`/`lead`; `deltas(x)`, `ratios(x)` and `fills(x)` are now first-class window functions (typed kernels + generic fallback, tested in `tests/financial_aggregates.rs`). `prds` has no named form. |
| Grouped/vector aggregates: `wavg`/VWAP | **present** | `wavg(weight, value)`, `vwap(price, size)`, `weighted_sum`/`wsum` in `AggFunc` / `sql::financial` with exact-decimal accumulators for numeric inputs; work in plain, grouped, filtered and `SAMPLE BY` shapes. Tests: `tests/financial_aggregates.rs`. |
| Percentiles (`percentile`, `percentile_cont`/`disc`) | **present** | `percentile_cont(p) WITHIN GROUP (ORDER BY x)` (continuous interpolation, numeric-exact for `NUMERIC` inputs) and `percentile_disc(p)` returning an actual sorted value; NULLs skipped, parallel-safe collecting kernel. `median` remains available. Tests: `tests/financial_aggregates.rs`. |
| Covariance / correlation (`covar_samp`, `covar_pop`, `corr`) | **present** | Two-operand `double precision` aggregates (aliases `cov`, `covariance`, `cor`). Pairwise NULL skipping, too-few-pairs / zero-variance → NULL, shifted cross-product accumulators merged in task order. Plain, grouped, filtered, `SAMPLE BY`, tombstoned and `UPDATE`d data in memory and on disk (clustered/sealed/compressed). Tests: `tests/financial_moments.rs`. No `OVER (...)` form (bucket via `SAMPLE BY`/`GROUP BY` in a derived table). |
| Exponential moving average (`ema(x, n)`) | **present** | Span-`n` recursive EMA window (`alpha = 2/(n+1)`, first non-NULL seed, NULLs carried over), `OVER (PARTITION BY … ORDER BY …)`; no frame. Generic window kernel, any numeric argument, byte-identical across rayon thread counts. Tests: `tests/financial_moments.rs`. |
| Pivots (`piv`, `crosstab`, `PIVOT`) | **missing** | No pivot/crosstab planner support; grouping + conditional aggregation is the only workaround. |
| `fby` (group-then-apply vector op) | **partial** (composable) | `GROUP BY` and window `PARTITION BY` cover most uses; no `fby` syntax. `tests/sql/aggregates.test`, `tests/sql/windows.test`. |
| Joins of each kind | **partial** | `INNER`/`JOIN`, `LEFT [OUTER]`, `CROSS`, comma joins, `ON`/`USING`, chained joins, `ASOF`/`LT`, derived tables; planned in `src/sql/plan.rs` (`JoinType`), tested in `tests/sql/joins.test`. Missing: `RIGHT`/`FULL`, `NATURAL`, `pj`/`uj`/`ej` q-join variants, correlated subqueries. Explicitly unsupported in `README.md` §SQL. |
| Subqueries | **partial** | Scalar, `IN`/`NOT IN (SELECT …)`, `EXISTS`/`NOT EXISTS`, derived tables present (`tests/sql/subqueries.test`); correlated subqueries unsupported. |
| CTEs | **partial** | Non-recursive `WITH` present (`tests/sql/subqueries.test`); recursive CTEs unsupported (`README.md` §SQL). |
| Views (user-defined) | **present** (re-verified 2026-12-15) | `CREATE [OR REPLACE] VIEW` / `DROP VIEW` are planned and executed (`src/sql/plan.rs::plan_create_view`, `src/sql/exec.rs::execute_create_view`); definitions persist and are queryable. The earlier "missing" verdict (no `CreateView` arm) is stale. `CREATE PROCEDURE` remains absent. |

## 2. Data types

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Nanosecond timestamps | **present (internal) / partial (wire)** | `ColumnType::Timestamp` is 8-byte ns since epoch (`src/types.rs:119-120`, `TIMESTAMP_NULL` at `:35`); over the wire timestamps are truncated to microseconds (`README.md` line 176-177; `docs/PROTOCOL.md` type mapping). |
| Time/date arithmetic | **partial** | `date_trunc`, `extract`/`date_part`, `now` exist. `DATE` is a distinct SQL type (stored as midnight ns in a TIMESTAMP column): `date ± integer` → date, `date - date` → integer days, `::date` truncates to midnight. `TIMESTAMP ± integer` is **refused** with `42883` (PostgreSQL has no such operator); TIMESTAMP ± interval remains supported via ns folding. No interval/date/time storage column types; fixed-width "day" is 86400 s, so calendar-aware month arithmetic, `age`, and tz types are absent. See `docs/USER-GUIDE.md` and `tests/date_arithmetic.rs`. |
| Strings | **present (different model)** | `SYMBOL`/`VARCHAR`/`TEXT` are 4-byte dictionary-encoded symbols (`src/types.rs:117-118`, `src/symbol.rs`, `tests/symresult.rs`), with string functions (`\|\|`, `lower`, `substring`, …). kdb+ char lists/byte lists/symbol atoms are not modelled; symbols share one append-only dictionary. |
| GUIDs | **present** | First-class `ColumnType::Uuid` / `SqlType::Uuid` (16 fixed bytes, `src/uuid.rs`, `src/types.rs`), PostgreSQL OID 2950 on the wire and in `pg_type`, canonical `8-4-4-4-12` text and raw-16-byte binary forms, `gen_random_uuid()`/`gen_random_guid()`, comparisons/ordering/GROUP BY/joins/DISTINCT, both COPY directions, ALTER ADD/DROP, and WAL replication. NULL sentinel is the all-zero GUID (kdb+ convention; the one documented deviation from PostgreSQL, see `docs/design/UUID.md`). `GUID` is accepted as a parse alias for `uuid`. |
| Nested arrays (lists, dicts, tables-in-cells) | **missing** | All column types are scalar/fixed-width (`src/types.rs:97-128`); `array_agg` returns PostgreSQL array *literal text*, not an array value (`src/sql/expr.rs:104`). No list/dict column representation. |

## 3. Storage

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Splayed / partitioned tables | **present** | One directory per UTC day per table, one flat little-endian file per column, mmap per column (`src/lib.rs:1-13`, `README.md` §On-disk layout, `src/partition.rs`). This is the HDB shape. |
| Attributes (`s`, `g`, `p`, `u`) | **partial** | Persisted `sorted` flag (`.attrs`), `grouped` symbol index (`.gidx`), and `parted` slice index (`.parted`) in `src/attributes.rs:1-14`; SQL `ALTER TABLE SET/DROP SORTED|GROUPED` in `src/sql/plan.rs:206-227`, `CLUSTER BY` in `plan.rs`; exercised by `tests/schema_alter.rs:357` and `tests/cluster_sql.rs`. Attribute-aware scans in `src/sql/catalog.rs`. No user-visible `u`nique attribute; attributes are engine-maintained, not q-style `x` syntax. |
| Compression (on-disk block compression) | **present** | `src/compress/` (bit-pack, delta, dictionary, LZ4 blocks) and `src/compression.rs` encode closed partitions into an immutable `.compression` generation; `COMPRESS TABLE [t] [FOR DATE '…']` is a SQL statement (`src/sql/ts_syntax.rs`, `src/sql/exec.rs`), covered by `tests/compression_sql.rs`, `scripts/check_compress_sql.py` and `docs/design/COMPRESSION.md`. Encoding requires a `.closed` marker; SQL `COMPRESS TABLE` closes older-than-newest open partitions itself (a logged `ClosePartition` on a leader) and refuses/skips the newest open day. Late rows for a closed/compressed date are refused (55000). |
| Tiering (hot/warm/cold across devices) | **missing** | No storage-tier policy; "tier" hits in `src/` are numeric precision tiers and snapshot state. Only daily partitions plus `SEAL`/`CLOSE` (library API) exist — `docs/USER-GUIDE.md` §CLUSTER BY. |

## 4. Ingest and real-time subscription

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Bulk ingest | **present** | `COPY FROM STDIN` text/CSV/binary, all-or-nothing chunked load (`src/pg/copy.rs`, `docs/INGEST.md`, `tests/ingest_copy.rs`), `INSERT ... VALUES`/`SELECT`/`RETURNING`, fast paths (`tests/ingest_fast.rs`). No server-side file paths. |
| Publish/subscribe (tickerplant → subscribers), streaming feed | **partial (v1)** | `COPY (SELECT …) TO STDOUT WITH (FORMAT binary, SUBSCRIBE [, FROM_SEQ n [, FROM_ORDINAL k]])` streams committed rows in WAL-seq order from a durable cursor, with exactly-once replay across disconnect and listener restart, lag cut-off, DELETE `D` control rows and in-memory live-only mode (`docs/design/PUBSUB.md`, `tests/pubsub_wire.rs`, `tests/pubsub_replay.rs`, `tests/pubsub_throughput.rs`). Leader-bound only; no continuous-query engine or replica fan-out yet. `LISTEN`/`UNLISTEN`/`NOTIFY` + `pg_notify()` are implemented separately with PostgreSQL commit-time semantics (`src/sql/notify.rs`, `tests/notify_lock_wire.rs`), node-local only (not replicated); the feed does not use them. |
| Streaming results to a client | **partial** | Bounded-memory `SELECT` streaming and `COPY ... TO STDOUT` streaming with backpressure (`tests/select_stream.rs`, `tests/copy_out_stream.rs`, `src/pg/select_out.rs`, `src/sql/exec.rs` streaming batches). This is *query result* streaming, not a live subscription. Queries that must materialise (sorts/aggregates) still buffer. |
| Log replay / recovery | **present** | WAL append/flush, snapshot catch-up, `replay_wal` (`src/repl/apply.rs:1579`), manual replication and Raft apply (`src/repl/log.rs`, `src/repl/raft.rs`), `docs/REPLICATION.md`, `tests/repl_wal.rs`, `tests/repl_replication.rs`, `tests/raft_cluster.rs`. |

## 5. Scripting / stored functions

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| q scripts, stored functions, lambdas | **partial** (re-verified 2026-12-15) | SQL stored functions are implemented: `CREATE FUNCTION … LANGUAGE sql` with scalar/`SETOF`/`TABLE` returns, defaults, `STRICT`, and bounded nesting (`src/sql/udf.rs`, tests `tests/sql_udf.rs`). `CREATE PROCEDURE`, `DO`, `CALL` and q-script lambdas remain unavailable. PostgreSQL `PREPARE`/`DEALLOCATE` exist as session prepared statements (`src/pg/mod.rs:1088-1099`), which are not stored functions. |

## 6. Parallelism

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Parallel scan/aggregate/sort/join (`peach`) | **present (intra-node)** | `rayon` dependency (`Cargo.toml:18`); `par_iter`/`into_par_iter` across scans, grouped aggregation, stable parallel sort, hash-join probe and ASOF matching (`src/sql/exec.rs:13169, 13443, 17110, 21528, 23274`, plus chunked execution designed around 256Ki-row tasks in `exec.rs:4-57`). No cross-node query parallelism (that is a "later" item under scaling). |

## 7. Scaling across machines

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Clustering, replication, automatic failover | **present** | Manual leader/replica with WAL and HMAC-v3 auth (`docs/REPLICATION.md`, `src/repl/*`, `tests/repl_auth_mitm.rs`); Raft quorum-committed writes, membership and snapshots (`docs/RAFT.md`, `src/repl/raft.rs`, `tests/raft_cluster.rs`, `tests/raft_membership.rs`, `tests/raft_restart.rs`). Known gaps: no pre-vote/check-quorum step-down (`docs/RAFT.md` §Known gaps). Best-effort speed per owner. |
| Read gateway / query fan-out | **partial** | `esuyo-gateway` leader discovery, read/write routing, per-session consistency modes (`docs/GATEWAY.md`, `src/gateway/*`, `tests/gateway.rs`, `tests/gateway_write_routing.rs`, `tests/replica_consistency.rs`). Fan-out of one query across nodes (kdb+ gateway parallelism) is not implemented. |

## 8. Operations and security

| kdb+ capability | Status | Evidence / gap |
|---|---|---|
| Authentication | **partial** | SCRAM-SHA-256 (default), md5, cleartext, trust; single configured user, no per-table privileges (`README.md` §Security model, `docs/PROTOCOL.md`). Cluster replication uses mutual HMAC-SHA256 + per-frame MAC (`src/repl/*`, `tests/repl_auth_mitm.rs`). |
| Transport security | **missing** | `SSLRequest`/`GSSENCRequest` answered `N`; plaintext listener. Explicitly out of scope for v1 in `docs/SECURITY.md:11-17`. |
| Backup/restore | **partial** | Offline `admin backup`/`verify`/`restore` with CRC32C manifest and data-directory lock (`docs/OPERATIONS.md`, `src/ops.rs`, `tests/backup_offline.rs`, `tests/backup_snapshot.rs`). No online/hot backup and no backup encryption. |
| Health/metrics | **present** | `/health`, `/ready`, `/metrics` with opt-in, loopback-only-by-default listener (`src/ops.rs:1203-1302`, `docs/OPERATIONS.md`). |
| `DELETE` (owner hard requirement) | **present** | `Statement::Delete` planned (`src/sql/plan.rs`, `plan_delete`), executed on disk and in memory (`execute_delete`/`execute_delete_mem` in `src/sql/exec.rs`), tombstone bitmaps carried across ALTER/SEAL and replicated (`tests/delete_equivalence.rs`, `tests/delete_replication.rs`, `tests/delete_matrix_*`, `tests/alter_after_delete.rs`). `DELETE ... RETURNING` (columns, `*`, expressions, aliases) is supported over both query protocols with the projected result types, bounded by a 1,000,000-row cap (`ESUYO_DELETE_RETURNING_MAX_ROWS`) that rejects before deleting; see `tests/delete_returning*.rs`. |

---

## Verification notes (docs contradicted by code)

1. **`docs/design/DELETE.md` said "DESIGN ONLY" / "There is no DELETE today".** False in this tree: `plan_delete` and both executors exist and are heavily tested (see above). Now corrected — the doc opens as IMPLEMENTED and covers `DELETE ... RETURNING`.
2. **Docs said `ts + interval '1 day'` is unsupported.** Literal-interval folding to ns and `Timestamp ± integer` arithmetic are implemented. Now corrected: timestamp ± interval is documented as supported (verified on a non-empty column with psycopg); the real limits are literal intervals only, no interval column type, fixed-length day (86400 s), and bare `INTERVAL` expressions unsupported. Classified above as **partial**.
3. **Compression is implemented**, contrary to earlier notes that it was only the `attcompression` catalog stub. `src/compress/`, `src/compression.rs`, `COMPRESS TABLE` and `tests/compression_sql.rs` are all present, and SQL `COMPRESS TABLE` now auto-closes older-than-newest open partitions (logged `ClosePartition` when replicated), so SQL-only clients can compress; the newest open day is refused/skipped and late rows for a closed/compressed date are refused (55000).
4. **`gen_random_uuid`/`uuid` are now fully implemented** (task #5 below): first-class type, evaluator, wire OID, sentinel and tests. Treat the old "name list only" observation as historical.
5. **Window joins (`WINDOW JOIN` / `WJ1`) are implemented**, contrary to earlier notes that only unrelated `twj` walkers existed; see `tests/window_join.rs`, `tests/q11_window.rs` and `docs/USER-GUIDE.md`. The §1 status row above was corrected from `missing` to `present` accordingly.
6. **Financial aggregate rows re-verified against independent calculations.** `tests/financial_aggregates.rs` (wavg/VWAP, percentiles, moving/fill windows) and the new `tests/financial_moments.rs` (covar/corr, EMA, first/last, stddev/variance) compute every expected value with a self-contained reference that never calls the engine, across in-memory and on-disk data, two insertion layouts, NULLs and tombstones. The other `present` rows were checked against their code paths and the repository's own test suites (not a fresh independent calculation here). No overstatement was found in the aggregate rows; the stale wj and VACUUM claims were the corrections made.

---

## Prioritised work items — **needed for v1**

Ranked by value to financial users, then dependency/logic order. "Lane" is a
set of items that can proceed in parallel because they touch disjoint primary
files; items in the same lane must be sequenced or owned by one engineer.
Cluster throughput tuning is explicitly **not** in this list (owner: best effort).

| # | Item | Why it matters (value) | Size | Risk | Dependencies | Primary files / lane |
|---|---|---|---|---|---|---|
| 1 | **Window join (`wj`/`wj1`)** — per-key time-interval joins over quotes/trades — **DONE** | Owner requirement met: `WINDOW JOIN … RANGE BETWEEN …` with `WJ1`, prevailing rows, `TIME(...)`, `HAVING`; see `docs/USER-GUIDE.md` and `tests/window_join.rs` | M–L | M | — | Delivered in `src/sql/plan.rs`, `src/sql/exec.rs`, `tests/window_join.rs`, `tests/q11_window.rs` |
| 2 | **Named financial aggregates**: `wavg`/VWAP, `percentile_cont`/`disc`, `covar_*`/`corr`, `ema` — **DONE** | `vwap`, `wavg`, `weighted_sum`/`wsum`, `percentile_cont`/`percentile_disc`, `covar_samp`/`covar_pop`/`corr` and the `ema` window, all with independent-reference differential tests; see `docs/USER-GUIDE.md`, `tests/financial_aggregates.rs`, `tests/financial_moments.rs` | S–M | L–M | — | Delivered in `src/sql/{expr,plan,exec,financial}.rs` |
| 3 | **Live feed / pub-sub**: `COPY … WITH (SUBSCRIBE)` over WAL seq cursors | Owner explicitly requires real-time feeds; closes the tickerplant/RDB gap | L | **H** — concurrency, backpressure, replay semantics, wire protocol | WAL/repl stream, bounded channel used by streaming SELECT | **v1 delivered**: `src/sql/subscription.rs`, `src/pg/subscription.rs`, `src/pg/copy.rs`, `src/pg/mod.rs`, `src/sql/catalog.rs`, `src/repl/apply.rs`, `src/gateway/session.rs`, `tests/pubsub_*.rs`. Follow-ups: replica fan-out, in-band baseline rows, continuous queries. Wire `LISTEN`/`NOTIFY` are implemented separately (node-local, commit-time delivery, `tests/notify_lock_wire.rs`); the feed itself stays in-band COPY. |
| 4 | **RDB-like rolling in-memory view** tied to the subscription feed | Makes "recent ticks" a first-class query target rather than a whole-DB in-memory mode | M | M | Depends on #3 | `src/sql/catalog.rs`, `src/sql/exec.rs`, `tests/` — **Lane C** |
| 5 | **GUID/UUID column type** (+ wire OID, sentinel) — **DONE** | Order/trade IDs are GUIDs in many venues; small but blocks realistic schemas | S–M | M — sentinel/wire/client parity | None | Delivered: `src/uuid.rs`, `src/types.rs`, `src/sql/{plan,expr,exec,value,catalog,pg_compat}.rs`, `src/pg/{mod,copy}.rs`, `src/repl/{record,net}.rs`, `tests/uuid_types.rs`, `docs/design/UUID.md` — **Lane B** |
| 6 | **DELETE parity polish**: `DELETE ... RETURNING`, docs correction for `docs/design/DELETE.md` — **DONE** | Owner hard requirement is met; remaining rough edge and stale-doc trap removed | S | L | None | Delivered: `src/sql/{plan,exec,pg_compat}.rs`, `src/pg/mod.rs`, `src/error.rs`, `tests/delete_returning*.rs`, `docs/{design/DELETE,USER-GUIDE,PROTOCOL}.md`, `README.md` — **Lane A** |
| 7 | **Moving and fill functions**: `mavg`/`msum`-style moving aggregates, `deltas`, `ratios`, `fills` (forward fill), `ema` — **DONE** | Documented in `docs/USER-GUIDE.md` ("Moving and row-to-row window functions"); typed slice kernels in `src/sql/exec.rs`, EMA in `src/sql/financial.rs`; differential tests in `tests/financial_aggregates.rs` and `tests/financial_moments.rs` | S–M | L | — | Delivered |
| 8 | **Reclaim deleted space** (DELETE design tasks 8/9, vacuum) — **DONE** | Deleted rows otherwise occupy disk and slow reads for good | M | M — crash safety, replication determinism | Background day sealing | Delivered: `src/vacuum.rs`, `src/bg_vacuum.rs`, `src/repl/record.rs` (kind 21), `src/sql/{ts_syntax,mod,exec,catalog}.rs`, `tests/vacuum_sql.rs`, `docs/{design/DELETE,OPERATIONS}.md` — explicit `VACUUM` SQL + threshold sweep + vacuum-on-seal, leader-logged and byte-identical on followers, every partition kind (open tail-merge, clustered, compressed). Not reclaimed: dictionary entries. — **Lane D** |
| 9 | **Column compression** for closed partitions — **DONE** | `src/compress/`, `src/compression.rs`, `COMPRESS TABLE` SQL (auto-closes older-than-newest open partitions; newest open day refused/skipped), `tests/compression_sql.rs`, `scripts/check_compress_sql.py`. | L | **H** — on-disk format, mmap read path | — | Delivered |

Notes on "needed for v1" (historical): items 1, 2, 3, 5, 6, 7 and 9 are all
delivered in this tree — the table above is kept as a record of what was
prioritised, not a to-do list. The remaining open item from this plan is #4
(RDB-like rolling in-memory view). Item #8 (reclaiming deleted space) is DONE
via the `VACUUM` SQL statement plus vacuum-on-seal, not merely `SEAL`/`ALTER`
— the earlier note was stale and is corrected here.

DELETE statements are present and broadly tested, including
`RETURNING` (#6) and space reclamation (#8, DONE). What remains is
read speed with tombstones.

### Parallel lanes (v1, historical)

The lanes below describe how the delivered work was partitioned; they are no
longer active scheduling constraints.

- **Lane A — query semantics:** items 1, 2, 6 (`plan.rs`/`exec.rs`/`expr.rs`).
- **Lane B — type & wire surface:** item 5 (`types.rs`, `pg/`, catalog stubs).
- **Lane C — real-time feed:** items 3, 4 (`sql/mod.rs`, `pg/mod.rs`, `repl/net.rs`, `catalog.rs`).
- **Lane D — storage:** items 8, 9.

---

## Later (not required for v1, listed so they are not mistaken for gaps)

| Item | Status | Why later |
|---|---|---|
| Storage tiering (hot/warm/cold) | missing | Needs placement policy and ops tooling; daily partitions already give cheap range scans. |
| Nested arrays / lists / dicts | missing | New `ColumnType` + `Value` + wire encoding; large blast radius (`types.rs`, `sql/value.rs`, `exec.rs`, `pg/`). |
| Stored functions and user views | partly delivered | `CREATE FUNCTION … LANGUAGE sql` and `CREATE VIEW` are implemented (see §rows above); `CREATE PROCEDURE`/q-script lambdas remain open. Re-verified 2026-12-15. |
| `fby`, `piv`, `uj`/`pj`/`ej` sugar | partial/missing | Mostly planner sugar over `GROUP BY` + joins/conditional aggregation; low marginal value until core joins land. |
| Correlated subqueries, recursive CTEs, `RIGHT`/`FULL` joins | missing | Substantial planner/executor work; not in the owner's named workload list. |
| Cross-node query fan-out | missing | Depends on cluster speed investment, explicitly best effort for now. |
| TLS, multi-user/privileges, separate admin credential | missing/partial | `docs/SECURITY.md` marks TLS out of scope for v1; trusted-network deployment assumed. |

---

## Working assumptions

Used unless the owner says otherwise:

- The interface stays PostgreSQL SQL and wire protocol; no q or q IPC.
- Subscriptions are delivered over a PostgreSQL connection (`LISTEN`-style),
  not by a separate tickerplant process.
- Window joins follow kdb+ `wj` and `wj1` semantics.
- The open partition and `:memory:` mode serve recent data; no separate RDB
  tier in v1 (item 4 waits for need).
- GUID is in v1; nested arrays are later. TLS was already deferred by the owner.
