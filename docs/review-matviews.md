# Adversarial review: materialized views (`review/matviews`)

Reviewer: independent adversarial review (builder workflow; product source and tests untouched).
Branch/worktree: `review/matviews` at `2c25301` (`matviews: WAL kinds 34-36 (33 is the role catalog)`), local worktree `C:/SERVER/REPOS/Esuyo/esuyo-wt/review-matviews`.
Server under test: debug `esuyo-server` built from this worktree on `miguel@192.168.5.40` (remote scratch copy `~/bench/wt-review-matviews-srv`), compared where applicable against PostgreSQL 18.7 on the same host.
Artifacts: this report + runnable probes under `scripts/review_matviews/` (not committed).

## Gate results (remote, all-features debug)

| Gate | Result |
|---|---|
| `cargo fmt --check` | exit 0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | exit 0 |
| `cargo test --all-features --no-fail-fast` | exit 0; 185 test-result lines: **2095 passed, 0 failed, 25 ignored** |
| `tests/matviews.rs` | 15 passed |
| `tests/matview_crash.rs` | 1 passed |

Commands used on the remote host (via a shared `flock` lock):

```sh
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo clippy --all-features --all-targets -- -D warnings
flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo test --all-features --no-fail-fast
```

## Findings summary

| # | Severity | Finding |
|---|---|---|
| 1 | **HIGH** | Incremental refresh stays stale after a second (or later) UPDATE/DELETE, and after TRUNCATE that follows a DELETE |
| 2 | **HIGH** | Incremental refresh no-ops/diverges when GROUP BY puts a non-bucket key before the time bucket |
| 3 | **HIGH** | Incremental refresh over another materialized view misses in-place bucket changes (same row count) |
| 4 | **HIGH** | Materialized views lose DATE / TIME / TIMESTAMPTZ column types (stored as `timestamp without time zone`) |
| 5 | **HIGH** | Incremental `date_trunc` over TIMESTAMPTZ with a non-UTC session zone mixes/corrupts buckets |
| 6 | **HIGH** | A reader during REFRESH can get `XX000 corrupt column file ... visible rows exceed physical rows` |
| 7 | **HIGH** | Quoted/mixed-case materialized view names cannot be REFRESHed or DROPPed; catalogs disagree |
| 8 | **HIGH** | In Raft mode, restarting a node leaves reads failing with `40001 stale handle` until REFRESH |
| 9 | **HIGH** | DROP dependency protection is absent for matviews; `CASCADE` is ignored and leaves dependents alive |
| 10 | **HIGH** | REFRESH inside an explicit transaction makes a later ROLLBACK ineffective (prior writes and refresh persist) |
| 11 | **MED** | AUTO_REFRESH hook is bypassed on common pgwire paths (parameterized/prepared statements, streaming `SELECT * FROM mv`, coalesced inserts); failed attempts have no backoff; replicas attempt it |
| 12 | **MED** | Source table RENAME breaks a matview when a column has the same name as the table |
| 13 | **MED** | Crash-restart leaves staging directories/files on disk despite orphan-cleanup warning; psql `\dt` can expose staging name |
| 14 | **MED** | Catalog mismatches: `pg_class.relispopulated=true` for unpopulated views, empty `pg_depend`, blank `\d+` definition, quoted-name catalog gaps |
| 15 | **LOW** | Unpopulated-view read error message is doubled (`materialized view "materialized view \"mv\" has not been populated" has not been populated`) |
| 16 | **LOW** | Documented/minor SQLSTATE/feature deviations (CONCURRENTLY without unique index, plain-table REFRESH code, SET SCHEMA, upgrade-downgrade on-disk behavior) |

---

## HIGH findings

### 1. Incremental refresh is stale after repeated UPDATE / DELETE / TRUNCATE-after-DELETE

**Minimal repro** (`scripts/review_matviews/repeat_ops.py`, fresh server per case):

```sql
CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG);
INSERT INTO t VALUES
  ('2026-12-11 10:05:00','AAA',5),('2026-12-11 10:15:00','AAA',6),
  ('2026-12-11 11:05:00','AAA',7),('2026-12-11 11:15:00','BBB',8);
CREATE MATERIALIZED VIEW mv AS
  SELECT ts, sym, SUM(qty) AS s, COUNT(*) AS c FROM t SAMPLE BY 1h;

-- first update: falls back to full refresh (matches)
UPDATE t SET qty = qty + 100 WHERE ts = '2026-12-11 10:05:00';
REFRESH MATERIALIZED VIEW mv;

-- second update: REFRESH succeeds but leaves the old aggregate in place
UPDATE t SET qty = 1 WHERE ts = '2026-12-11 10:05:00';
REFRESH MATERIALIZED VIEW mv;
```

Observed after the second REFRESH (`rep_upd`):

```text
live: [(10:00, AAA, 7, 2), (11:00, AAA, 7, 1), (11:00, BBB, 8, 1)]
mv  : [(10:00, AAA, 111, 2), (11:00, AAA, 7, 1), (11:00, BBB, 8, 1)]
watermarks=t|1970.01.01|0|675314989977394636;t|2026.12.11|4|6366138808203708193
```

The watermark is identical before and after the second update/refresh; further REFRESH calls never repair it.

Repeated DELETE (`rep_del`): after the first delete + refresh matches; a second delete + refresh leaves the deleted `BBB` row in the MV permanently (`mv` still contains `(11:00, BBB, 8)` while live has only the remaining rows). A third delete likewise leaves all tombstoned rows.

TRUNCATE after a delete (`trunc_after_del`): delete one row, refresh (match), `TRUNCATE t`, insert one new row, refresh → live has only `(10:00, AAA, 9)` but MV still contains the pre-truncate `(11:00, AAA, 7)`. (TRUNCATE without a preceding DELETE fell back correctly in the isolated test; TRUNCATE after UPDATE happened to change the fingerprint and matched.)

An update followed by an append in another bucket (`ins_after_upd`): only the appended bucket is recomputed; the earlier updated bucket keeps the old sum (`105` vs live `7`).

A seeded random differential test (`scripts/review_matviews/fuzz.py`, seed `20261215`) hit this at step 47 (second update after an earlier update/delete cycle) — the MV sum was wrong for every updated AAA bucket while AVG/MIN/MAX (px) and COUNT matched.

**Expected:** REFRESH always makes the MV equal the defining query (incremental is only an optimization, per the docs).

**Root cause:** `Engine::matview_watermark` (`src/sql/catalog.rs:2722-2765`) hashes only the *presence* of the `updated`/`deleted` overlays (`if snap.deleted.is_some() { mix(0xdcc1_0001) }`, `if snap.updated.is_some() { mix(0xdcc1_0002) }`), plus layout fields and `snap.row_count`. The row count is the physical base row count (it does **not** drop after DELETE: watermark stays `rows=4` after deleting a row). Therefore:
- First UPDATE changes `updated: None -> Some`, changing the fingerprint → full refresh.
- Every later UPDATE keeps `updated: Some`, with unchanged row count/fingerprint → `matview_try_incremental` (`src/sql/exec.rs:8737-8786`) accepts it as append-only and, with no tail rows, returns `IncrementalOutcome::Unchanged`.
- First DELETE changes `deleted: None -> Some`; later DELETEs keep the same fingerprint and same row count → stale rows are kept.
- TRUNCATE leaves `deleted` set; a new append looks like a tail row, so only the new bucket is merged and pre-truncate buckets are retained.

**Suggested fix direction:** the append-only proof must cover overlay *content/version*, not just presence (e.g. include delete/update tombstones or a per-partition mutation epoch in the fingerprint, or shrink row-count semantics to visible rows and force full fallback whenever `updated`/`deleted` overlays exist or change).

---

### 2. GROUP BY key order breaks incremental refresh

**Repro** (`scripts/review_matviews/findings_repro.py` section 1; also `incremental_checks.py grporder`):

```sql
CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG);
INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5),('2026-12-11 10:45:00','BBB',7);
CREATE MATERIALIZED VIEW mv AS
  SELECT sym, date_trunc('hour', ts) AS b, SUM(qty) AS s
  FROM t GROUP BY sym, date_trunc('hour', ts);
INSERT INTO t VALUES ('2026-12-11 10:20:00','AAA',11);
REFRESH MATERIALIZED VIEW mv;
```

Observed:

```text
DIVERGED
live: [('AAA', 2026-12-11 10:00, 16), ('BBB', 2026-12-11 10:00, 7)]
mv  : [('AAA', 2026-12-11 10:00, 5),  ('BBB', 2026-12-11 10:00, 7)]
```

REFRESH returns OK but leaves the stale aggregate. **Expected:** equal live query.

**Root cause:** `matview_bucket_spec` / the incremental merge path assume the bucket column is the first key column (`def.key_columns.first()` is used as the bucket-removal key in `matview_try_incremental` around `src/sql/exec.rs:8856-8877` and in bucket-derivation)); with `sym` first, the bucket key lookup/affected-bucket merge does not replace the old row. The documented incremental form works only when the time bucket is the first output/key column.

---

### 3. Incremental refresh over another materialized view misses in-place changes

**Repro** (`scripts/review_matviews/recheck2.py mom`):

```sql
CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG);
INSERT INTO t VALUES
  ('2026-12-11 10:15:00','AAA',5),
  ('2026-12-11 10:30:00','BBB',7),
  ('2026-12-11 11:20:00','AAA',9);
CREATE MATERIALIZED VIEW m1 AS
  SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h;
CREATE MATERIALIZED VIEW m2 AS
  SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n
  FROM m1 GROUP BY date_trunc('day', ts);
INSERT INTO t VALUES ('2026-12-11 10:45:00','BBB',13);
REFRESH MATERIALIZED VIEW m1;  -- 10:00 BBB changes 7 -> 20, m1 row count unchanged (3)
REFRESH MATERIALIZED VIEW m2;
```

Observed:

```text
m1 after: [(10:00, AAA, 5), (10:00, BBB, 20), (11:00, AAA, 9)]
DIVERGED live (over m1): [(2026-12-11, 34, 3)]
         m2             : [(2026-12-11, 21, 3)]
```

**Expected:** `m2` total 34. Because `m1` was republished with the same row count and a watermark fingerprint that does not change for a same-shape in-place update, `m2`'s incremental check treats `m1` as unchanged and skips the affected day bucket.

---

### 4. Materialized views lose DATE / TIME / TIMESTAMPTZ column types

**Repro** (`scripts/review_matviews/types_check.py`, `findings_repro.py` section 3):

```sql
CREATE TABLE t (ts TIMESTAMPTZ, d DATE, tm TIME, tsn TIMESTAMP, qty LONG);
INSERT INTO t VALUES
  ('2026-03-08 06:30:00+00','2026-03-08','10:20:30','2026-03-08 06:30:00',5);
CREATE MATERIALIZED VIEW mv AS SELECT ts, d, tm, tsn, qty FROM t;
```

Observed:

```text
live desc: [('ts', 1184), ('d', 1082), ('tm', 1083), ('tsn', 1114), ...]
mv desc  : [('ts', 1114), ('d', 1114), ('tm', 1114), ('tsn', 1114), ...]
mv row   : (2026-03-08 06:30:00, 2026-03-08 00:00:00, 1970-01-01 10:20:30, ...)
information_schema.columns (mv):
  ts/d/tm/tsn all "timestamp without time zone"
```

All three non-plain-timestamp temporal types are stored/read back as naive `timestamp without time zone`; DATE gains a midnight time, TIME is anchored to 1970-01-01, TIMESTAMPTZ loses its zone and PG-visible type. PostgreSQL preserves `timestamptz`, `date`, `time without time zone`, `timestamp without time zone` respectively.

**Root cause:** `matview_schema_from_result` / `matview_schema_from_plan` (`src/sql/exec.rs:8169-8200+`) convert result types via `ty.to_column_type()` and only preserve typmod for `Numeric`; the storage `ColumnType` mapping collapses Date/Time/TimestampTz to `Timestamp` (OID 1114), so the stored schema cannot distinguish them.

---

### 5. Incremental `date_trunc` over TIMESTAMPTZ ignores the session time zone

**Repro** (`scripts/review_matviews/findings_repro.py` section 4, `tz_dst.py`):

```sql
CREATE TABLE t (ts TIMESTAMPTZ, sym SYMBOL, qty LONG);
INSERT INTO t VALUES ('2026-03-08 06:30:00+00','AAA',5),('2026-03-08 07:30:00+00','AAA',7);
SET TIME ZONE 'Asia/Kolkata';
CREATE MATERIALIZED VIEW mv AS
  SELECT date_trunc('hour', ts) AS b, SUM(qty) AS s
  FROM t GROUP BY date_trunc('hour', ts);
INSERT INTO t VALUES ('2026-03-08 06:45:00+00','BBB',11);
REFRESH MATERIALIZED VIEW mv;
```

Observed: live buckets are `12:00+05:30` (sum 16) and `13:00+05:30` (sum 7); the MV contains naive UTC-ish keys `06:30` (5) and `07:30` (7) — stale and in the wrong zone. The initial CREATE under `Asia/Kolkata` already diverged from the live query (`tz_dst.py`), and a DST test under `America/New_York` also diverged after refresh.

**Expected:** MV contents equal the defining query's result in the session zone (or the matview should reject/freeze zone-dependent definitions); in particular an incremental refresh must not mix stored rows keyed in one zone with recomputed rows keyed in another.

**Root cause:** `matview_bucket_spec` / `BucketSpec` compute buckets using the UTC nanosecond helper (`date_trunc_ns`-style) and ignore the active session zone (`tz::enter_zone`), while query execution buckets TIMESTAMPTZ in the session zone. Combined with finding 4 (TIMESTAMPTZ stored as naive TIMESTAMP), both the stored key and affected-bucket comparison disagree with the live query.

---

### 6. A reader during REFRESH can hit a corrupt-column-file error

**Repro** (`scripts/review_matviews/readers_orphans.py readers`): 3 threads continuously `SELECT COUNT(*), SUM(qty) FROM mv` while 20 `REFRESH MATERIALIZED VIEW mv` calls run; source has 3,000 old rows then 15,000 appended rows.

Observed:

```text
reads=73058 distinct snapshots: [(3000, 3000), (18000, 33000)]
errors=1:
  XX000 corrupt column file: visible rows 18000 exceed physical rows 0 for partition 2026.12.11
  (column files truncated outside the publish path?)
```

Separately, concurrent REFRESH + refresh/writer stress (`readers_orphans.py concref` / `crash_conc.py conc`) produced a transient `XX000 io error: No such file or directory` from one refresh thread.

The docs promise: "readers always see either the whole old generation or the whole new one, including *during* a refresh". A client-visible corruption/IO error violates that atomicity/visibility contract (even if the contents eventually settle to old or new). The failure is probabilistic (1 in ~73k reads here) and is consistent with old-generation physical cleanup/unlink racing in-flight readers of the superseded handle. (Replica readers during a leader full refresh did not see this in our manual replication test — 867 reads, only old/new states — so the race is local to standalone publication/cleanup.)

---

### 7. Quoted / mixed-case materialized view names are broken

**Repro** (`scripts/review_matviews/findings_repro.py` section 5, `semantics.py`):

```sql
CREATE MATERIALIZED VIEW "MyMV" AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h;
SELECT COUNT(*) FROM "MyMV";   -- works
SELECT COUNT(*) FROM mymv;     -- also works (PG: 42P01, quoted name should be distinct)
REFRESH MATERIALIZED VIEW "MyMV";  -- 42809 wrong object type: "MyMV" is not a materialized view
DROP MATERIALIZED VIEW "MyMV";     -- 42809 wrong object type: "MyMV" is not a materialized view
```

Catalog behavior for `"MyMV"`: `pg_matviews` includes it, but `pg_class` (and `information_schema.tables`/psql `\dm`) omit it; lowercase `SELECT * FROM mymv` resolves to it instead of failing like PostgreSQL.

**Root cause:** registry key normalization is inconsistent. `store_matview_def`/`apply_matview_publish` insert using `def.name` as written (mixed-case `MyMV`), while lookups (`matview_def`, `matview_exists`, `remove_matview_def`) lowercase the lookup name (`src/sql/matview.rs:458-468`, `remove_matview_def`). A quoted name is therefore stored under a key the matview DDL/lookup paths cannot find, while the generic table/catalog fallback resolves the lowercase name. A rename or refresh on the quoted name fails as if it were a plain table. (CREATE/SELECT happened to replicate to a follower in the manual replication test, but the leader itself cannot REFRESH/DROP it.)

**Expected:** quoted identifiers are case-sensitive, round-trip through persistence/replication/catalog, and REFRESH/DROP work on the exact name.

---

### 8. Raft node restart leaves matview reads failing with `40001 stale handle`

**Repro** (`scripts/review_matviews/snapshot_check.py`, single-node Raft cluster `--raft-id 1 --raft-listen ...`):

1. Start node, `CREATE TABLE t ...`, insert a row, create a materialized view `mv`.
2. Stop and restart the node (same data dir).
3. `SELECT * FROM mv` fails repeatedly (even after engine's 8 internal stale-handle retries and repeated client SELECTs):

```text
40001 SerializationFailure:
schema changed: table "__mvstage_src_<pid>_0" schema changed (stale handle); retry the statement
```

4. `REFRESH MATERIALIZED VIEW mv` succeeds and subsequent reads work (new rows included).

After `admin snapshot` completed (we waited 0.5 s after "snapshot triggered"), a restart served reads correctly; when the restart happened immediately after triggering the (asynchronous) snapshot, reads failed with the same stale-handle error for the new `__mvstage_src_<pid>_1` physical. Standalone (non-Raft) server restart works (`scripts/review_matviews/restart_check.py`), as does offline restore and manual-leader/replica catch-up. So the failure is Raft startup/WAL-replay/catalog-handle wiring specific.

**Expected:** matview reads work after a Raft node restart (the user guide says definitions persist and restart maps `current_physical` onto the logical name). Leaving the view unreadable until a manual REFRESH is a service outage for Raft deployments.

---

### 9. DROP dependency protection is absent; `CASCADE` ignored

**Repro** (`scripts/review_matviews/recheck2.py cascade`, `findings_repro.py` section 6):

```sql
CREATE MATERIALIZED VIEW parent AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h;
CREATE MATERIALIZED VIEW child  AS SELECT SUM(s) AS tot FROM parent;

DROP MATERIALIZED VIEW parent;            -- succeeds; PG: 2BP01 cannot drop ... other objects depend on it
SELECT COUNT(*) FROM child;               -- still returns rows (stale)
REFRESH MATERIALIZED VIEW child;          -- fails stale/invalid: unknown/absent table "parent"
```

On a fresh pair:

```text
DROP MATERIALIZED VIEW parent CASCADE;    -- OK
SELECT COUNT(*) FROM parent;              -- 42P01 (parent gone)
SELECT COUNT(*) FROM child;               -- still exists/readable (expected: dropped by CASCADE)
```

Also observed earlier: `DROP TABLE base CASCADE` drops direct dependent matviews, but leaves downstream regular views and matviews over them alive/stale/broken. `SELECT COUNT(*) FROM pg_depend` is always 0 (no dependency rows for any object).

**Root cause:** `execute_drop_matview(..., _cascade: bool, ...)` (`src/sql/exec.rs:9017-9022`) ignores `_cascade` and performs no dependent-object check at all; the dependency tracking used for `DROP TABLE` is not transitive through views/matviews. The user guide promises dependency refusal (`2BP01`) unless `CASCADE`, with `CASCADE` dropping dependent views.

---

### 10. REFRESH inside an explicit transaction makes ROLLBACK ineffective

**Repro** (`scripts/review_matviews/tx_simple.py`):

```sql
CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG);
INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5);
CREATE MATERIALIZED VIEW mv AS
  SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h;
```

In a psycopg connection with `autocommit=False`:

```sql
BEGIN;
INSERT INTO t VALUES ('2026-12-11 11:05:00','BBB',7);
REFRESH MATERIALIZED VIEW mv;
ROLLBACK;
```

Observed after `ROLLBACK`:

```text
base t: [(10:15, 5), (11:05, 7)]          -- the INSERT that was inside the rolled-back tx survived!
mv    : [(10:00, AAA, 5), (11:00, BBB, 7)]
```

Control without REFRESH (`BEGIN; INSERT ...; ROLLBACK`) correctly leaves only `(10:15, 5)`. So executing REFRESH inside the transaction made the earlier INSERT (and the refresh) durable despite ROLLBACK — the transaction was effectively committed/its staging bypassed. Similarly, `BEGIN; CREATE MATERIALIZED VIEW txmv AS ...; ROLLBACK; SELECT * FROM txmv` succeeds (the object persists). The user guide warns not to issue CREATE/REFRESH inside explicit transaction blocks, but silently accepting them and breaking ROLLBACK durability is dangerous. **Expected:** refuse CREATE/REFRESH inside an explicit transaction (clean error), or make them fully transactional; at minimum ROLLBACK must never leave prior writes committed.

---

## MED / LOW findings

### 11. AUTO_REFRESH hook bypasses common pgwire paths; no backoff; replica noise

**Observation** (`scripts/review_matviews/auto_shapes.py`, `auto_params.py`, `auto_prep.py`, `auto_valid.py`):

- The opportunistic check (`Engine::maybe_matview_auto_refresh`, `src/sql/mod.rs:1358-1395`, called only from `execute_with_stats_inner` at line 1409) is skipped for:
  - **pgwire streaming/simple-SELECT path**: on a fresh psycopg connection (`prepare_threshold=None`), with an invalid due auto-refresh view, `SELECT * FROM amv`, `SELECT ts FROM amv`, `SELECT * FROM amv WHERE sym='AAA'` produced **0** refresh attempts/warnings; `SELECT * FROM amv ORDER BY 1` and `SELECT COUNT(*) FROM amv` each produced 1 attempt. On a valid due view, `SELECT * FROM amv ORDER BY 1,2` triggered the refresh (new row appeared), while the plain streaming `SELECT * FROM amv` path does not call the engine hook.
  - **parameterized/prepared execution**: `SELECT %s` with a parameter never triggered auto-refresh (0 attempts). pgwire routes bound parameters and named prepared statements through `execute_params_typed_cancel_in_session` (`src/pg/mod.rs:5196-5213`) instead of `execute_with_cancel_in_session`/`execute_with_stats_inner`. In a default psycopg connection, the first 5 executions of the same SQL went through the hook (5 warnings on an invalid view), then psycopg auto-prepared the statement and executions 6+ bypassed it silently; with `prepare_threshold=None` every execution triggered a warning. Deferred coalesced INSERT batches also bypass the hook (`try_execute_insert_many`, `src/pg/mod.rs:6862`).
- **No failure backoff:** when the hook does run and REFRESH fails (e.g. stale/invalid definition), every qualifying statement retries synchronously and logs a warning; there is no per-view failure timeout/backoff. Under a high-QPS client sending unparameterized statements, this becomes log spam and repeated failing work; on a read-only replica, `SELECT 1` after the interval logs `warning: AUTO_REFRESH of materialized view "amv" failed: read-only replica: writes rejected: role=replica leader=...` instead of skipping auto-refresh by role.
- Overhead of a successful/empty check itself looked negligible in debug: 300 sequential `SELECT 1` calls with 0 / 1 / 20 / 100 matviews took 200 / 242 / 223 / 187 ms total (0.62–0.81 ms/stmt, within noise; no monotonic growth). One failed refresh attempt added up to ~20 ms to a statement in the invalid-view test.

**Expected:** the documented "check runs at statement entry on that engine" should cover the pgwire paths used by real clients (bound parameters, prepared statements, streaming SELECTs, coalesced inserts), or the docs should narrow the guarantee; replicas should skip auto-refresh; failed auto-refresh should be rate-limited/backed off.

---

### 12. Source table RENAME breaks matview when a column shares the table's name

**Repro** (`scripts/review_matviews/findings_repro.py` section 7):

```sql
CREATE TABLE tt (tt TIMESTAMP, sym SYMBOL, qty LONG);
INSERT INTO tt VALUES ('2026-12-11 10:15:00','AAA',5);
CREATE MATERIALIZED VIEW mvt AS SELECT tt, sym, SUM(qty) FROM tt SAMPLE BY 1h;
ALTER TABLE tt RENAME TO tt2;
INSERT INTO tt2 VALUES ('2026-12-11 10:20:00','AAA',9);
REFRESH MATERIALIZED VIEW mvt;
```

Observed: REFRESH fails

```text
type error: materialized view "mvt" is stale/invalid: defining query no longer plans
(unknown column: "tt2"); drop and recreate the view, or fix the source schema
```

while live `SELECT tt, sym, SUM(qty) FROM tt2 SAMPLE BY 1h` works and returns `14`; the MV keeps old `5`. **Expected:** only the table reference is retargeted; column `tt` stays `tt`.

**Root cause:** `replace_table_token` (`src/sql/matview.rs:124+`) rewrites every identifier token matching the old source table name, including select-list column references/aliases. Normal source rename without same-named columns works.

---

### 13. Crash-restart leaves staging directories/files on disk; psql `\dt` exposes staging

**Evidence** (`scripts/review_matviews/crash_conc.py`, `readers_orphans.py`, `inspect_orphan.py`):

- 12 random `kill -9` during REFRESH: content was always complete old or new (atomicity held), but every run left `__mvstage_src_<pid>_<n>` entries. Example `orph4`:

```text
/home/miguel/.../orph4/1970.01.01/__mvstage_src_1506261_0/{.schema,px,qty,sym,ts}  (columns 0 bytes)
/home/miguel/.../orph4/2026.12.11/__mvstage_src_1506261_0/{.schema,.attrs,ts,px,qty,sym}  (columns 64000 bytes)
```

- The log printed `warning: removing orphaned materialized-view staging table "__mvstage_src_1506261_0"` once, yet the filesystem entries remained. `inspect_orphan.py` on a fresh restart of that data dir showed the directory still on disk (not queryable, not in `pg_class`/`information_schema` after cleanup in that run). In some immediate post-restart checks (`orphan_create` runs), `pg_class` still listed `__mvstage_src_...` right after restart before settling.
- On a live server, psql `\dt` listed `__mvstage_src_<pid>_<n>` as a user table. Direct `SELECT/INSERT/DELETE/DROP` on that exact physical name via SQL returns `42P01 table not found`, so the planner hides it, but the catalog/psql leak is confusing and exposes internal names.

**Expected:** startup orphan cleanup removes the staging directories and their column files (disk leak otherwise grows with every crash during CREATE/REFRESH); internal staging names should be hidden consistently from `psql \dt` / catalog listings.

---

### 14. Catalog mismatches

From `scripts/review_matviews/misc_checks.py cat`, `staging_leak.py`, `findings_repro.py`:

- **`pg_class.relispopulated` wrong for `WITH NO DATA`:** `CREATE MATERIALIZED VIEW unpop AS SELECT * FROM t WITH NO DATA` gives `pg_matviews.ispopulated = false` but `pg_class.relispopulated = true` (row: `('unpop','m',True,False,0.0)`). PostgreSQL sets `relispopulated=false` for an unpopulated matview. Expected false.
- **`pg_depend` is empty** for all relations/views/indexes (`SELECT COUNT(*) FROM pg_depend` = 0), so clients cannot discover dependencies and psql dependency-aware drops are unsupported (see finding 9).
- **psql `\d+ mv` prints an empty `View definition:`** (the defining query is present in `pg_matviews.definition`; `\dm`, `\dt`, pg_class `relkind='m'`, `pg_indexes`, `pg_matviews` otherwise list/populate the view). Minor client-reflection gap.
- **quoted mixed-case name gap:** `pg_matviews` lists `"MyMV"` but `pg_class`/`information_schema.tables`/`\dm` omit it (finding 7).
- Internal staging name leak in `\dt` (finding 13).
- `information_schema.tables` exposing matviews with `table_type='MATERIALIZED VIEW'` and `is_insertable_into='NO'` is an intentional documented deviation from PostgreSQL, not counted as a bug.

---

### 15. Unpopulated-view error message is doubled (LOW)

Observed (`scripts/review_matviews/nomv.py`, `findings_repro.py` section 8) for any `SELECT` on a `WITH [NO] DATA` unpopulated matview:

```text
55000 materialized view "materialized view \"mv\" has not been populated" has not been populated
```

**Root cause:** `plan.rs:8155-8159` constructs the payload string `"materialized view {table:?} has not been populated"` and returns `Error::MatViewNotPopulated(...)`, whose `thiserror` Display in `src/error.rs:292` is also `#[error("materialized view {0:?} has not been populated")]`; the formatter wraps the message twice. SQLSTATE 55000 is correct; expected the single standard message `materialized view "mv" has not been populated` (as PostgreSQL does).

---

### 16. Minor/documented deviations and other observations (LOW)

- `REFRESH MATERIALIZED VIEW CONCURRENTLY mv` succeeds without a unique index (PostgreSQL: `55000 cannot refresh materialized view ... concurrently`). The docs explicitly say CONCURRENTLY is accepted and ignored, so this is a documented deviation.
- `REFRESH MATERIALIZED VIEW t` on a plain table reports `42809 wrong object type: "t" is not a materialized view`; PostgreSQL reports `0A000 "... is not a materialized view"`. Documentation mentions 42809 for wrong-object-type writes/drops; minor SQLSTATE difference for this statement.
- `ALTER MATERIALIZED VIEW ... SET SCHEMA` is unsupported (only rename is documented).
- `CREATE VIEW v AS SELECT ... SAMPLE BY ...` is refused (`42804`), not matview-specific but noteworthy when composing views over time-series queries.
- Upgrade fence: WAL kinds are 34 (`KIND_MATVIEW_PUBLISH`), 35 (`KIND_DROP_MATVIEW`), 36 (`KIND_RENAME_MATVIEW`) in `src/repl/record.rs`; 29/30 functions, 31/32 indexes, 33 not used in this branch (roles separate) — no collision found. Old binary (`~/bench/review-int14/esuyo-server`) as a **replica** of the new leader refuses cleanly:
  `[repl] REFUSING incompatible leader: cannot decode a replication record (next seq 5) ... corrupt replication log: unknown record kind 34; ... mixed-version replication is unsupported`.
  However, starting the **old binary standalone** on a data directory produced by the new build with a matview did *not* refuse that directory: it started, `SELECT * FROM mv` returned `42P01 table not found`, and no CorruptLog error was logged (we terminated it after checking). On-disk downgrade fencing is therefore not demonstrated for standalone open, even though streaming replication fencing works.
- Replication/apply and backup notes (working behaviors): manual leader→replica CREATE/REFRESH (incremental and full), same-count in-place? (not tested), DROP, and catch-up after replica downtime all converged; follower writes/REFRESH are refused read-only; followers during leader refresh only saw consistent old/new contents. Offline CLI backup includes `.matviews` under the backup payload's `data/.matviews`, `admin verify` passes, `admin restore` preserves definition/data/watermarks, and post-restore REFRESH works. Standalone restart works (no Raft).

---

## Areas verified matching / no additional defect found

- Basic lifecycle: `CREATE ... AS`, `WITH NO DATA` read refusal (55000), `REFRESH ... WITH NO DATA`, `IF NOT EXISTS`, `DROP IF EXISTS`, `ALTER MATERIALIZED VIEW ... RENAME TO`, `ALTER TABLE <mv> RENAME`, `DROP MATERIALIZED VIEW` missing → 42P01 vs plain table → 42809; `public.mv` qualified names; `CREATE INDEX` on matview exposed in `pg_indexes`; `pg_matviews` rows/`ispopulated`/definition; `pg_class relkind='m'`; psql `\dm`.
- Write protection: INSERT/UPDATE/DELETE/TRUNCATE on matview → 42809 (source code also refuses COPY), `DROP TABLE` on matview → 42809; source `DROP TABLE` refused 2BP01 unless direct `CASCADE`; direct `ALTER TABLE` on matview refused (rename only); source `ALTER` invalidates (reads keep last good contents, REFRESH fails with stale/invalid, fixes when schema restored).
- Query shapes: joins, LIMIT/ORDER BY, window functions, `COUNT(DISTINCT)`, NULL/NaN aggregates, `FIRST/LAST/MIN/MAX/AVG`, float sums, empty base, NULL symbol keys, month-spanning buckets, bulk `ALTER TABLE ADD COLUMN` matched live; many SQL semantics compared directly against PostgreSQL 18.7 (SQLSTATEs, WITH NO DATA, duplicates, missing objects, etc.).
- Crash content atomicity: 12 random `kill -9` during REFRESH always left old-or-new complete contents; crash DDL create/rename/drop did not surface partial views; concurrent refresh threads did not produce corrupted persistent contents (though finding 6's reader/refresh race produced transient errors).
- Author tests: `tests/matviews.rs` (15) and `tests/matview_crash.rs` (1) pass; full workspace tests pass (2095 passed / 0 failed / 25 ignored) under the gates above.
- Performance smoke (debug, shared host, noisy): all-features server build ~43.6 s; 25k-row full refresh ~0.061 s; 155k-row refresh ~1.07 s; 300 `SELECT 1` with 0/1/20/100 matviews 200/242/223/187 ms total. Author incremental perf sanity test passes. No release-mode or multi-million-row benchmark was run (the host was busy with other reviewers' processes; treat these as smoke numbers only).

## Harness

All probes live in `scripts/review_matviews/` (Python; use `PYTHONPATH=$HOME/bench/pylib ~/bench/tools/venv/bin/python` on the remote host; `lib.py` starts/stops its own server processes on ephemeral ports under `~/bench/wt-review-matviews-srv/work`):

- `findings_repro.py` — consolidated minimal repros for findings 2, 4, 5, 7, 9, 12, 15, 10 (plus crash leftover probe).
- `repeat_ops.py`, `update_repro.py`, `update_repro2.py`, `fuzz.py`, `fuzz_dbg.py` — incremental UPDATE/DELETE/TRUNCATE correctness and seeded differential fuzz.
- `incremental_checks.py`, `shapes.py`, `semantics.py` — incremental shapes, aggregates, PG 18.7 semantic comparisons.
- `types_check.py`, `tz_dst.py` — type preservation and session-zone/DST.
- `readers_orphans.py`, `crash_conc.py`, `inspect_orphan.py`, `staging_leak.py` — crash/concurrency/readers/staging cleanup.
- `auto_shapes.py`, `auto_params.py`, `auto_prep.py`, `auto_valid.py`, `auto_guard.py`, `auto_pattern.py`, `auto_diag.py`, `auto_diag2.py`, `misc_checks.py` — AUTO_REFRESH hook/bypass/overhead and catalog/psql checks.
- `repl_fence.py` — manual leader/replica, backup/restore CLI, old-binary fence, single-node Raft.
- `snapshot_check.py`, `restart_check.py`, `recheck2.py`, `tx_simple.py`, `nomv.py` — Raft/snapshot restart, standalone restart, matview-over-matview, CASCADE, transaction, unpopulated error.

## Untested gaps / risks

- Full multi-node Raft failover/leader election during refresh and snapshot-install carrying `.matviews` to a new member were not exercised; only single-node Raft create/refresh/snapshot/restart (which found finding 8) and manual leader/replica replication were tested.
- Replication of the incremental-corruption scenarios across nodes, replica crash during staging apply, and backup taken while a matview is invalid/unpopulated were not exhaustively tested.
- `AUTO_REFRESH` cancel/timeout behaviour during a long synchronous auto-refresh inside a statement and high-concurrency auto-refresh interactions were not stress-tested; finding 11 documents the bypass/backoff issues but not a full latency/throughput benchmark.
- Security/roles interaction for matviews was not tested on this branch (roles catalog is a separate branch; note kind 33 absent here).
- Release-mode performance at 5M+ rows / many matviews and disk-space growth of crash-orphaned staging directories over many crashes were not measured.
- `COPY ... TO`/`COPY ... FROM` interactions with matviews beyond source-code/KNOWN write refusal were not exhaustively re-run in this pass.

## Cleanup state

Own remote processes started for this review were stopped: PG 18.7 test cluster (`~/bench/wt-review-matviews-srv/pgdata`, port 19720) stopped via `pg_ctl stop -m fast`; remaining own `esuyo-server` processes were terminated. Verified no `wt-review-matviews-srv` processes remain on the remote host; disk free after cleanup was 53 GB (>= 20 GB requirement). Only local changes are `docs/review-matviews.md` and the untracked `scripts/review_matviews/` harness (product source/tests untouched; no commits made).
