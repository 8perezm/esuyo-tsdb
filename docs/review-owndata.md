# Independent adversarial review — fix/own-data-bugs (own-data rough edges)

Reviewer worktree: `review/owndata` (branched from `fix/own-data-bugs`, merge `2a78027`).
Reviewed diff: fix commit `2de600e` (`git diff 2de600e^ 2de600e`), i.e. the
`main...HEAD` delta relevant to `src/sql/exec.rs` and `tests/rough_edges_fixes.rs`.
Date: 2026-12-15. Harnesses: `scripts/review_owndata/`.

## Scope / environment note

The task text contained two mutually exclusive remote-machine rules. My working
rules state the laptop `agent@192.168.5.56` is the **only** remote machine I may
connect to ("never any other host"); I therefore did not connect to
`miguel@192.168.5.40`. The referenced server-side artifacts
`~/bench/review-int14/esuyo-server` (old binary) and `~/bench/tools/pgserver`
(PG18) are not present on the laptop. To get an old/new comparison I rebuilt the
pre-fix tree from the local git history: the fix diff was reverse-applied to the
reviewed tree on the laptop (`patch -R`, verified `_pk_commit_guard` present) and
both binaries were built from source. PostgreSQL 16 (`~/bench/tools/pgserver16`)
is available on the laptop; PG18 specifically was not reachable.

## Findings

### F1 — HIGH (test gate): the branch's own new tests fail `cargo test --all-features`

`cargo test --all-features --no-fail-fast` (laptop, full suite) ends with
`TEST_EXIT=101`. Two of the *newly added* tests in `tests/rough_edges_fixes.rs`
assert the pre-oracle timestamp text and fail against the merged code:

```
---- sample_by_fill_range_is_per_key_within_filtered_rows stdout ----
assertion `left == right` failed: mem: FILL range must be per key over filtered rows
  left: ... Some("2026-01-05 07:00:00") ...
 right: ... Some("2026-01-05 07:00:00.000000") ...

---- sample_by_parted_direct_aggs_variable_numeric stdout ----
assertion `left == right` failed: bucket ts row 0
  left: Some("2026-01-05 00:00:00")
 right: Some("2026-01-05 00:00:00.000000")
test result: FAILED. 7 passed; 2 failed; ...
```

The branch merged `main` (`2a78027`), which includes `ba22bd0`
("timestamp text without a zero fraction (PostgreSQL output, after the oracle
fix)"); the new tests were written against the old format and are now stale.
A third, unrelated test `repl_process::process_standalone_copy_kill_midstream_zero_rows`
failed with `pg connect ... Connection refused` under shared-node load (looks
environmental/flaky; rerun needed to classify).

`cargo fmt -- --check` = 0, `cargo clippy --all-features --all-targets -- -D warnings` = 0.

### F2 — HIGH (candidate): replicated keyed+clustered table poisoned by
### layout mismatch under concurrent writes + SEAL/DDL noise

Harness `scripts/review_owndata/stress_pk.py`: 24 sessions mixing plain INSERT,
`ON CONFLICT DO NOTHING`, `ON CONFLICT DO UPDATE`, UPDATE of key columns, plus a
noise thread issuing SEAL / VACUUM / CREATE INDEX / DROP INDEX / DELETE, against
a **replicated leader** with `PRIMARY KEY (k)`, `CLUSTER BY (sym)` and a UNIQUE
secondary index on `v`.

Observed on the fixed binary (`esuyo-fixed`, seed 3):
- one run ended with `count(*) = 49`, `count(DISTINCT k) = 48`,
  `dup_groups = [[9, 2]]` — a **duplicate primary key**;
- a repeat run left the node permanently poisoned:
  `apply failed (corrupt replication log: UpdateCommit layout mismatch on table
  "kc" date 2026.01.05: expected LayoutDesc { epoch: 15, body_rows: 47,
  parted_crc: 2424129200, body_crc: 3822711555, ... }, found LayoutDesc {
  epoch: 16, body_rows: 47, parted_crc: 2424129200, body_crc: 3818554944, ...
  }; refusing to apply positions from a different layout (snapshot resync
  required)); kind 22 is not rollback-able); restart required` — every later
  write is rejected with `read-only replica: writes rejected: apply state
  poisoned ... restart required`.

This directly contradicts the fix's new comment in `append_partitioned` /
`execute_insert_on_conflict` that "a seal landing in the gap surfaces as a
retryable SchemaChanged from the statement's layout check": with the commit
guard released, the seal can land between a statement's snapshot and its
UpdateCommit apply, and the result is a **non-retryable apply failure that
poisons the node** (and, in one run, a duplicate key), not a clean retry.

Reproduced on a **fresh** fixed replicated leader (fresh data dir, seed 3, 24
sessions, cluster+unique, same noise):

```
RESULT {"total": 49, "distinct": 48, "dup_groups": [[10, 2]], "ok": false,
        "errors": {"noise: schema changed: table \"kc\" partition 2026.01.05
                    changed during DELETE; retry the statement": 1, ...}}
```

So a duplicate PK is reliably produced under this workload. One noise thread
did get the expected retryable `SchemaChanged` (on DELETE), but the writes that
actually create the duplicate got no such protection.

Comparison with the rebuilt pre-fix binary (`esuyo-prefix`, identical config and
seed, fresh data dir): the harness **hangs** (100 s and 160 s timeouts, zero
output) — the pre-fix binary deadlocks on this exact workload. So the fix does
remove the deadlock, but replaces it with a duplicate-key / node-poisoning race;
there is no clean "old binary never duplicated" baseline because the old binary
cannot finish the workload. Plain (no SEAL/DDL noise) replicated upsert-counter
runs are clean on both binaries.

Standalone mode (24-32 sessions, seeds 1-8, with and without CLUSTER BY / UNIQUE,
including `ON CONFLICT DO UPDATE SET v = v + 1` counters) produced **no**
duplicates and no lost updates: final counter = successes in all runs. So the
delete-guard substitution is adequate for serialising keyed writers against
each other; the exposure is the seal/DDL race.

### F3 — LOW/MED (#14): remaining non-exhaustive `ColumnSlice` matches

Static survey of every `ColumnSlice` match with a `_ =>` fallback that can
silently drop a value (all in `src/sql/exec.rs` unless noted):

| Site | Fallback | Assessment |
| --- | --- | --- |
| `probe_col_for` ~37618-37644 | `_ => ProbeCol::None` | **Real hole of the same class the fix addressed for Short/Int/Real**: NUMERIC slices (all three tiers) fall through and silently drop every probe row in the streaming hash-join path. The neighbouring comment explicitly says this fallback "silently dropped every probe row" for narrow types. Reachability for a NUMERIC *join key* was not established (`KeyMode` has no numeric variant), so LOW. |
| `wj_mem_slice` / `wj_disk_slice` ~41178-41202 | `_ => None` | Declines the direct WINDOW JOIN kernel and falls back to the materialised path; no silent NULL. Safe. |
| `touch_slice_at` ~33542-33573 | `NumericVar => (0, dangling, 1)` | Prefetch-only no-op; no results affected. Safe. |
| `parted_direct_agg` view ~30979-30992 | `NumericVar | Uuid => RunView::None` | Now unreachable for NumericVar because the new early-return branch handles it first. Safe. |
| `column_data_to_chunkcol` ~12595-12618, `gather_probe_slice` ~37219-37315, `push_slice_at` ~35123-35234 & ~38042-38079 | exhaustive / NumericVar present | Safe (NumericVar handled). |

Empirical #14 check (`scripts/review_owndata/numeric_paths.py`, fixed server,
fresh / sealed / tombstoned / overlaid states, 38-digit negative and NULL
NUMERIC, 1e-6 scale): LATEST ON, SAMPLE BY COUNT/SUM/MIN/MAX and top-N all
matched the generic ORDER BY / GROUP BY path in every state (`ok: true`, 12/12
checks). No new #14 defect found in the tested shapes; PG18 was unavailable,
so numeric formatting was not checked against a real PostgreSQL 18 oracle.

### F4 — performance: NOT RUN

The requested 100k keyed upserts / COPY 5M old-vs-new release-build comparison
was not performed. Both debug binaries were built and used for correctness; the
shared 4-core laptop was saturated by the two-at-a-time cargo wrapper and the
full test suite, and the remaining time was spent on F2. No performance claim
is made (in either direction).

## Cleanup

All servers started for this review were stopped by PID
(`srv-fixed.pid`, `srv-repl*.pid`); loopback ports 19560-19562 are free.
Logs and binaries remain under `~/bench/wt-review-owndata/` for reproduction;
the large `target/` / `prefix-target/` dirs can be removed by the leader.

## Gate results (verbatim)

- `cargo fmt -- --check`: exit 0
- `cargo clippy --all-features --all-targets -- -D warnings`: exit 0
- `cargo test --all-features --no-fail-fast`: exit 101; many suites green,
  `tests/rough_edges_fixes` 7 passed / 2 failed, `tests/repl_process` 4 passed /
  1 failed / 1 ignored. Full log: `~/bench/wt-review-owndata/gates.log`.
