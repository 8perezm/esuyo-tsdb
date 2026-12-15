# Adversarial review — CREATE INDEX / UNIQUE (feat/indexes round 2)

Reviewer worktree: `review-indexes` (no product source changed). Harness:
`scripts/review_indexes/`. Remote work: `~/bench/wt-review-indexes/` on
`miguel@192.168.5.40`, loopback only, binary copied from
`~/bench/review-int11/esuyo-server`; int10 control from
`~/bench/review-int10/esuyo-server`. All ports allocated at run time; only
processes started by the harness were killed; no servers left running.
Disk stayed at 56 GB free (floor 20 GB); review working set 4.0 GB (<10 GB).

Method: real esuyo-server processes driven with psycopg 3. Differential
workloads ran the same mutations against an indexed table and an
unindexed twin, comparing full row sets and query answers after each step.
Crash/sidecar tests used hard `SIGKILL` of the harness-owned server plus
restart on the same data directory.

## Findings

### F1 (Medium) — EXPLAIN claims `Index Scan` for queries that execute as a `Seq Scan`

EXPLAIN ignores the executor's ≤10% selectivity gate. It reports an index
seek whenever a bound exists and the index is "ready", even when execution
declines the seek and scans. This is exactly the "EXPLAIN must not claim an
index it did not use" failure.

Minimal repro (100 rows; `a = 1` in 50 of them, `a = 2` in one):

```sql
CREATE TABLE t (a LONG, v LONG);
-- insert 100 rows: a=1 x50, a=2 x1, remaining a values unique
CREATE INDEX ix_a ON t (a);
-- wait until EXPLAIN says (ready)
EXPLAIN SELECT v FROM t WHERE a = 1;
SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 'ix_a';
SELECT v FROM t WHERE a = 1;
SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 'ix_a';
```

Expected: plan says `Seq Scan` (or explicitly that the index was declined);
`idx_scan` does not change because no index seek happened.

Actual:

```text
Seq Scan on t
  Filter: a op Long(1)
Index Scan using ix_a on t (ready)     <-- claimed
idx_scan before = 0; after running the query = 0   <-- not used
```

Also fails for `a IN (1,2,3)` (56% of rows) and `a >= 1` (100% of rows):
plan claims `ix_a`, `idx_scan` unchanged. Selective predicates
(`a = 2`, `a = 999`) do increment `idx_scan`, so the counterexample is
clean.

Root cause: `src/sql/exec.rs:8185-8214` `explain_index_line` calls
`def_usable_for_explain` (`src/sql/indexes.rs:1748-1774`), which checks only
bound presence and readiness. Execution `secondary_positions`
(`src/sql/indexes.rs:1710-1743`) applies the gate at line 1735
(`positions.len() * 10 <= rows`) and falls back to a scan otherwise.
`src/sql/explain_json.rs:240` uses the same test, so FORMAT JSON inherits
the defect.

Severity: Medium — correct answers, but misleading observability/planning;
operators tuning or verifying index use will be lied to. Harness:
`scripts/review_indexes/explain_gate.py`.

### F2 (Low/Medium) — With multiple indexes EXPLAIN names the wrong index

EXPLAIN picks the first *usable* index in registration order; execution
picks the first index that passes the selectivity gate. When those differ,
the plan names an index that was never touched.

Minimal repro (same 100-row `t`; `a = 1` in 50 rows, `v` unique):

```sql
CREATE INDEX ix_a2 ON t (a);
CREATE INDEX ix_v2 ON t (v);
-- wait for both to report ready
EXPLAIN SELECT a FROM t WHERE a = 1 AND v = 7;
SELECT indexrelname, idx_scan FROM pg_stat_user_indexes; -- before
SELECT a FROM t WHERE a = 1 AND v = 7;
SELECT indexrelname, idx_scan FROM pg_stat_user_indexes; -- after
```

Expected: plan names `ix_v2`, the index whose `idx_scan` increments.

Actual:

```text
Index Scan using ix_a2 on t (ready)
idx_scan: ix_a2 1 -> 1 (unchanged), ix_v2 1 -> 2 (the one actually used)
```

Same root cause as F1: `explain_index_line` returns the first usable index
without mirroring `secondary_positions`' gate-and-continue loop. Harness:
`scripts/review_indexes/explain_gate.py`.

### No correctness/durability defects found in the following tested areas

These are negative results (tests passed), not findings. Full harness logs
are on the remote host under `~/bench/wt-review-indexes/work/`.

* **Differential correctness** — `diff.py` seeds 1–4, 120–150 steps each:
  INSERT single/batch, UPDATE of indexed and non-indexed columns, DELETE,
  VACUUM, TRUNCATE, ALTER ADD/RENAME/DROP COLUMN, DROP/CREATE INDEX,
  explicit BEGIN/ROLLBACK/SAVEPOINT; LONG/SYMBOL/DOUBLE/TIMESTAMP/NUMERIC
  keys, NULL-heavy columns, composite and ts-range+equality probes. Indexed
  and twin tables matched after every step; no lost or duplicate rows.
  `deepdiff.py` added TEXT keys, 3-column composite equality+range,
  NUMERIC keys, clustered+sealed partitions and UPDATE/DELETE overlays —
  all 14 probe shapes and post-overlay/post-TRUNCATE checks matched.
  `edges.py` covered `0.0`/`-0.0`/NaN/NULL float keys: indexed answers
  matched the unindexed twin for equality, IN, ranges and IS NULL.
* **UNIQUE semantics** — `unique.py`: NULLS DISTINCT (single and composite),
  case-sensitive TEXT/SYMBOL keys, `0.0` vs `-0.0` treated as duplicates,
  NaN spellings, UPDATE onto an existing key (23505, zero partial effect),
  legal in-statement key swap, batch atomicity, COPY partial failure
  (all-or-nothing), ON CONFLICT rejected with 42P10 as documented,
  explicit transaction/savepoint handling, 8-way concurrent writers on one
  key (exactly one winner), enforcement while the background build runs.
* **Sidecar corruption** — `sidecar.py`: byte flip, truncation, garbage,
  deletion, trailing junk, inflated row count, bad generation, and a fully
  valid but stale old-generation sidecar (after `SEAL`). After each restart
  the sidecar was rebuilt/ignored: correct answers, UNIQUE enforced, index
  reported ready, row count intact.
* **Crash durability** — `crash.py`, 6 seeds: 40k-row COPY, CREATE UNIQUE
  INDEX with background build, concurrent acknowledged single-row inserts,
  hard kill at random delays, restart. No torn rows (`v == 2a`), no
  duplicate keys, no lost acknowledged writes, index definition survived,
  UNIQUE enforced after restart, indexed queries correct.
* **Background build races** — `build_race.py`: 3,000 concurrent inserts
  during a 200k-row build all landed and were found by index seeks;
  DROP INDEX / DROP TABLE / RENAME COLUMN / ALTER TYPE during build left no
  stale definition or enforcement; multi-index tables behaved correctly.
* **Replication** — `repl.py`: leader→replica CREATE/DROP/UNIQUE index DDL
  replication, follower restart, operator promote (failover) with UNIQUE
  still enforced, offline `admin backup`/`admin restore` carrying index
  definitions and enforcement. `raft.py`: 3-node Raft cluster, UNIQUE
  CREATE/DROP replicated to all 3 nodes, automatic leader election after
  hard kill, UNIQUE enforced after failover, old leader restart caught up,
  `admin snapshot` accepted.
* **Memory** — `memory.py`: 1M-row indexed table under
  `--query-memory-limit-bytes 2000000`; indexed equality, 5,000-element IN
  list and ORDER BY succeeded; oversized GROUP BY failed cleanly with
  53200; server stayed alive throughout. `edges.py` verified all documented
  unsupported index modifiers (partial, expression, INCLUDE, CONCURRENTLY,
  NULLS NOT DISTINCT, `USING hash`) are refused with 0A000 and register
  nothing.

## Honest write-path cost (5M rows, alternating runs, shared host)

`perf.py`, 3 alternating repetitions, 5,000,000-row COPY then 4,000
autocommit single-row INSERTs. Figures are rows/s (higher is better):

| Config | COPY r0/r1/r2 | median | INSERT median |
|---|---|---|---|
| int10, no indexes | 2.95M / 2.53M / 1.54M | 2.53M | 1,941 |
| int11, no indexes | 2.75M / 2.15M / 1.84M | 2.15M | 2,405 |
| int11, 1 UNIQUE | 0.88M / 0.73M / 0.70M | 0.73M | 1,420 |
| int11, 3 indexes | 0.63M / 0.77M / 0.57M | 0.63M | 1,520 |

* No clear regression for tables **without** indexes vs int10: the ranges
  overlap heavily (int10's slowest run was slower than int11's), and the
  shared host shows ~2× run-to-run variance. I cannot claim a regression,
  nor prove none exists, from these runs.
* With one UNIQUE index, COPY throughput is ~3.5× worse and single-row
  INSERT ~1.4× worse; with three indexes COPY is ~4× worse. This is the
  real, expected write cost of the per-statement uniqueness probe plus
  tail bookkeeping, and is disclosed honestly here rather than hidden.

## What I did not test / residual risk

* No 10M-row cardinality run with `esuyo_query_memory_limit` (I used 1M
  rows) and no direct measurement of peak background-build RSS at that
  scale; sidecar builds were observed but not memory-profiled.
* No gateway-driven workload, no 3-node Raft *chaos* (network partitions /
  nemesis proxies), and no snapshot-install of index definitions into a
  follower that missed the DDL while down (I verified snapshot creation only
  via `admin snapshot` and the offline backup/restore path).
* No concurrent `CREATE INDEX` on the same table from two sessions, no
  `COPY` into a table whose UNIQUE index is created concurrently, and no
  extremely wide composite indexes (>3 columns).
* Kill -9 points were random wall-clock delays (0.04–0.9 s) during a 40k-row
  build; I did not instrument an exact mid-`write_sidecar()` byte-level
  interruption, though the corruption matrix covers its on-disk aftermath.
* I did not test PostgreSQL as an oracle for UNIQUE/NaN corner semantics;
  comparisons were against the unindexed twin of the same build and the
  documented PostgreSQL semantics.
* No `cargo`, no product source edits, no commits/merges/pushes were made.
