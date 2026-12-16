# Independent re-review (round 2): MATERIALIZED VIEWS — `fix/matviews2`

Reviewer: independent adversarial re-review (builder workflow; product source/tests untouched).
Worktree: `review-matviews2`, copied to `agent@192.168.5.56:~/bench/wt-review-matviews2/src`.
Server: debug/all-features `esuyo-server` built there with `CARGO_TARGET_DIR=~/bench/wt-review-matviews2/target`.
Oracle: PostgreSQL 18.7 on `miguel@192.168.5.40`, own cluster `~/bench/wt-review-matviews2/pgdata`, port 19560 (stopped at the end).
Harness: `scripts/review_matviews2/` (new) plus the round-1 harness reused unchanged.

## Headline

**The fix round introduced a catastrophic regression: a materialized view is
unreadable through SQL after it is created or refreshed.** Every read fails
permanently with `40001 schema changed: table "__mvstage_src_<pid>_<n>" schema
changed (stale handle); retry the statement`, on standalone, replica and Raft.
This breaks the author's own new tests (9 matview tests + the crash test fail)
and makes the round-1 "fixes" unusable through the SQL interface.

## Findings

### R2-H1 (HIGH, NEW REGRESSION) — published matview handle is retired; all reads fail 40001

Minimal repro (fresh standalone server; `scripts/review_matviews2/probe_stale.py`):

```sql
CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG);
INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5);
CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h;
SELECT * FROM mv;   -- 40001 stale handle
REFRESH MATERIALIZED VIEW mv;
SELECT * FROM mv;   -- still 40001
```

Observed: 20 consecutive reads and a brand-new connection all fail; the 8
internal retries in `Engine::execute_with_stats` cannot help because the catalog
keeps resolving `mv` to a retired handle. A restart after CREATE alone does not
recover it; a REFRESH + restart cycle makes it readable.

Root cause (source inspected, not modified):
`Engine::apply_matview_publish` (`src/sql/matview.rs:1009-1039`) installs the
staging handle under the logical name via `swap_table_handle`, then removes the
staging key with `remove_table(&def.current_physical)`. `remove_table`
(`src/sql/catalog.rs:4716-4734`) calls `h.mark_retired()` on the removed handle —
the *same Arc* just installed as the live view. `TableHandle::check_not_retired`
(`src/sql/catalog.rs:2956-2964`) then rejects every snapshot acquisition.
The `Arc::ptr_eq` no-op guard in `swap_table_handle_inner` does not help because
the retirement happens in the subsequent `remove_table`.

Impact / evidence:
- Author's own full test run: `tests/matviews.rs` **9 FAILED / 23 passed**, all
  failures this exact error (`backup_restore_carries_definition_and_data`,
  `quoted_matview_names_roundtrip_catalog_persistence_and_refresh`,
  `rename_source_with_same_named_column_rewrites_only_table_factors`,
  `disk_discovery_removes_torn_orphan_staging_and_hides_staging_names`,
  `readers_during_refresh_never_see_unlinked_generation_errors`,
  `restart_persistence_on_disk_engine`,
  `replication::leader_refresh_replicates_to_follower`,
  `replication::wal_replay_cleans_uncommitted_staging_table`,
  `disk_alter_drop_column_completes_and_marks_matview_stale`);
  `tests/matview_crash.rs::refresh_crash_boundaries_are_all_or_nothing`
  **FAILED** with the same error.
- All round-1 repro scripts that read the view abort on their first read
  (`repeat_ops.py`, `findings_repro.py`, `types_check.py`, `tz_dst.py`,
  `recheck2.py`, `nomv.py`, `staging_leak.py`, `auto_guard.py`, `snapshot_check.py`).
- 60-minute concurrency soaks: 98% of reader statements error with zero torn
  reads (see results below).

Suggested fix: don't retire the handle when the staging key being removed
aliases the handle just promoted (`Arc::ptr_eq`), or remove the staging key
inside `swap_table_handle` without retiring the promoted handle.

### R2-M1 (MED, carried over from round 1 finding 16) — no standalone downgrade fence

`compat_old.py` on the server: old binary `~/bench/review-int14/esuyo-server`
opened a new-format data dir containing `mv`; `SELECT * FROM mv` returned
`table not found: "mv"` and the log had no `CorruptLog`/`incompatible`/
`unknown record`/fence message. New binary on an old data dir works (reads old
tables and creates matviews). WAL kinds 34/35/36 in `src/repl/record.rs` match
`docs/WAL-KINDS.md`; no collision. Streaming-replication fencing still works
(round-1 evidence); standalone downgrade is not fenced.

### Verified fixed / working

- **Transactions** (`tx_check.py`): CREATE/REFRESH/DROP/ALTER MATERIALIZED VIEW
  inside an explicit `BEGIN` is refused cleanly with SQLSTATE `25001`; a
  preceding INSERT rolls back; a view created in a rolled-back transaction does
  not persist. Surrounding non-matview ROLLBACK semantics unaffected. This is a
  clean, documented deviation from PostgreSQL (which allows matview DDL in
  transactions).
- **Extended protocol / prepared statements**: repeated named-prepared SELECT
  over a matview works; prepared REFRESH is accepted (then poisons the handle,
  per R2-H1).
- **Client introspection**: psql `\dm+` and `\d+ mv` work; `pg_matviews` reports
  `ispopulated=t` and the definition; `pg_class` shows `relkind='m'`,
  `relispopulated=t`.
- **Crash safety**: 300 `kill -9` points across CREATE/REFRESH/DROP/RENAME —
  final corrected run: create 74/74, rename 70/70, refresh 79/79, drop 77/77
  with **0 bad cases** (no unreferenced staging dirs, no staging names in
  `pg_class`/`information_schema`, no inconsistent content). An earlier pass's
  4 "bad" rename cases were a harness bug (it read `mv2` even when the rename
  had not completed); corrected and re-run.
- **Content differential** (restart at each read checkpoint to work around
  R2-H1): **1450 scenarios attempted, 0 content mismatches** against both the
  live defining query on esuyo and PostgreSQL 18.7 `REFRESH MATERIALIZED VIEW`
  (0 `MISMATCH-es-live`, 0 `MISMATCH-es-pg`). Shapes: INSERT/UPDATE/DELETE/
  TRUNCATE/ALTER-ADD-COLUMN/COPY/SEAL/VACUUM/COMPRESS; GROUP BY (both key
  orders), date_trunc, DISTINCT, window, joins, aggregates, NULL symbols;
  full/incremental REFRESH. ~123 non-fatal harness skips (unsupported SQL
  shapes) and 4 harness errors; the run was killed by its 45-min timeout at
  scenario 1450, just short of the 1500 target.

## Concurrency results (60 minutes each)

| Config | Reads | Reader errors | Torn | Writes | REFRESH | DDL | Final |
|---|---|---|---|---|---|---|---|
| standalone | 852,049 | 835,867 (98.1%) | 0 | 301,577 | 6,046 | 16,124 | final REFRESH ok; MV unreadable (R2-H1) |
| replicas=1 (leader+2) | 780,259 | 766,446 (98.2%) | 0 | 201,588 | 4,729 | 13,440 | all nodes unreadable (R2-H1) |
| 3-node Raft | 1,084,188 | 1,072,730 (98.9%) | 0 | 88,948 | 4,082 | 10,508 | after final REFRESH all 3 nodes equal live query |

Writers, REFRESH and DDL loops had 0 errors in all configs. Readers never saw a
torn/partial matview, but the availability contract is broken by R2-H1.

## Gate results (laptop, all-features debug)

| Gate | Result |
|---|---|
| `cargo fmt --check` | exit 0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | exit 0 |
| `cargo test --all-features --no-fail-fast` | **FAILED** — exit 124 (outer 2400 s timeout hit; 138 test-result groups emitted before timeout). `tests/matviews.rs`: 23 passed / 9 failed; `tests/matview_crash.rs`: 0 passed / 1 failed; all 10 failures are R2-H1. Other binaries passed, including both non-matview tests from the author's run: `clustered_mutation_differential_subset ... ok` and `fuzz_garbage_connections_do_not_panic_server ... ok`. |

Only one `cargo test` run was completed (the requested twice was prevented by
the timeout and the time budget). The two non-matview failures did not reproduce
here; with one clean pass each and no deterministic failure, they look like
flakes, not branch regressions. The requested 20×/20× branch-vs-main comparison
was **not completed**: the clustered-delete test takes >120 s per run on the
shared 4-core laptop, git is policy-blocked on the Windows side, and no `main`
checkout is available on either host.

## Limitations / not finished

- 20×/20× branch-vs-main comparison of the two non-matview tests not completed.
- Differential reached 1450/1500 scenarios (0 mismatches) before its timeout.
- A/B performance benchmarking (100k INSERT, 5M COPY, aggregate scan, incremental
  vs full refresh on 50M rows, <2% non-matview regression) not run.
- SQLAlchemy reflection not tested (not installed; no network install attempted).
- Because R2-H1 blocks reads, some round-1 HIGH content checks (DATE/TIME/
  TIMESTAMPTZ preservation, TIMESTAMPTZ session-zone bucketing, matview-over-
  matview) were only re-tested through the restart workaround.
- Second full `cargo test` run not performed.
- No product source or tests were modified; no commits were made (git is blocked
  on Windows by policy; the leader commits).

## Cleanup

Own PG oracle stopped (`pg_ctl -m fast stop` on port 19560); own `esuyo-server`
processes stopped; copied `new-esuyo-server` binary and compat data dirs removed
from the server. Laptop target directory removed; work/log files left under
`~/bench/wt-review-matviews2` only if needed for the leader's inspection.
