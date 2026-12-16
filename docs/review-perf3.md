# Independent review — performance round 3 (perf/round3 merged with main)

Reviewer worktree `review/perf3` (branched from the merge). Product source and
tests were **not** modified. Harness: `scripts/review_perf3/`
(`diff_harness.py`, `sample_firstlast_repro*.py`, `sample_path_id.py`,
`cancel_mem_probe*.py`, `probe3.py`, `kill9_probe.py`, `adversarial_probe.py`,
`pg_oracle.py`, `perf_reads.py`, `race_probe.py`). Everything ran on the benchmark laptop
(`agent@192.168.5.56`) under `~/bench/wt-review-perf3/`; servers were started
only on loopback ports 19261–19284 and stopped afterwards.

Binaries used for the differential/probe runs: the author's own release build
`~/bench/wt-perf-round3/target/release/esuyo-server` (built 23:55 from the
final perf3 tree, pre-main-merge) as "new", and
`~/bench/review-int14/esuyo-server` as "old". My own HEAD build and the
clippy/full-test gates were queued behind the shared cargo slots for the whole
session (see Gates) — the same contention the author reported — so the
harness results are against the author's binary, with `cargo fmt --check`
run on HEAD sources. Oracle for SQL semantics: PostgreSQL 16.16 on the laptop
(PG 18.7 on 192.168.5.40 was not used; the laptop PG18 tree lacks libpq).

## Baseline gates

* `cargo fmt --check`: **PASS** (exit 0, on the synced HEAD tree).
* `cargo clippy --all-features --all-targets -- -D warnings` and full
  `cargo test --all-features --no-fail-fast`: launched under the
  flock/slot wrappers at 00:14:51 and **never acquired a slot** in 44+
  minutes (other workers held both slots continuously; loadavg 3–8). The
  queued gate process was stopped by the reviewer at 00:59 to leave nothing
  running. Clippy and the full suite therefore remain **unverified** by
  this review — the same slot-contention outcome the author reported for
  the original round.

## Findings

### HIGH-1 — Concurrent COPYs can both land the same UNIQUE keys (check outside the commit guard; empty-table skip widens the observable window)

`CopyTxState::commit` runs `check_unique_vs_existing` (src/sql/exec.rs:11371,
11390) **before** `commit_standalone` takes the table commit guard
(exec.rs:11489), and the single-transaction caller in src/pg/copy.rs:1216
holds no guard either. The new comment at exec.rs:11409-11411 ("commit runs
under the table's commit guard at both call sites") is true for group commit
(`precheck_tx_group`, exec.rs:12029) but not for the single-COPY path. Between
the check and publish sits `flush_disk` + segment fsync (exec.rs:11466-11472),
and there is no re-check under the guard. Two consequences:

* COPY vs COPY on a fresh table: both commit checks observe
  `table_empty` (`list_dates_with_rows().is_empty()`, exec.rs:11399 — the new
  perf3 skip) or "no existing key", both publish. Reproduced with
  `diff_harness.py` concurrent-copy race: 2 sessions barrier-started COPY of
  the same 60,000 keys into a fresh UNIQUE table; **1 of 22 rounds across
  three batches (60k×16, 400k×6) landed both copies**
  (`results={0:'ok',1:'ok'} count=120000`, duplicate keys present). The
  remaining rounds correctly produced exactly one winner. The window is
  the flush+fsync between check and publish, so the hit rate is
  timing-dependent; the code defect (no re-check under the guard) is
  unconditional.
* COPY vs INSERT has the same window (INSERT check+append is under the guard;
  the COPY check is not), so an INSERT publishing during a COPY's
  flush/fsync phase is likewise overwritten by a duplicate COPY publish.

The check placement predates perf3, but perf3 kept it, added the
empty-table skip on top, and the comment now asserts an atomicity the code
does not have. Fix direction: re-run (or run) `check_unique_vs_existing`
under the commit guard in the standalone path, exactly as group commit does.

### MED-1 — New hash/accumulator structures are not charged to the query memory limit

`src/sql/indexes.rs` contains no `mem_budget::charge` at all, and neither do
the dense SAMPLE BY kernel allocations (exec.rs:33765+) or the COPY
`unique_seen` accumulation (exec.rs:10853-10875).

* COPY 2M rows into a UNIQUE-indexed table under
  `--query-memory-limit-bytes 33554432` (32MB): **succeeded** in 1.9s
  (the landed-key HashSet alone is well over 100MB).
* Dense SAMPLE BY 25ms (3.456M buckets × 5 accumulators ≈ 138MB of slot
  arrays in one partition) under the same 32MB limit: **succeeded**.

The documented contract (docs/PROTOCOL.md, MEMORY.md) is that oversized
per-statement materialisations fail with 53200 while being built. COPY and
the dense kernel bypass it. Not a wrong-answer bug, but the memory bounds
the task asked about do not hold for the new structures; a 50M-row UNIQUE
COPY's `unique_seen` (multiple GB of owned `Vec<u8>` keys) is bounded only by
RAM, not by the configured limits.

### MED-2 — ON CONFLICT divergences from PostgreSQL (loud errors, verified vs PG oracle)

Verified against PostgreSQL (16.16; semantics identical in 18):
`scripts/review_perf3/pg_oracle.py` vs `probe3.py` / harness U-oc cases.

* `INSERT ... ON CONFLICT DO NOTHING` (no target) with a conflict only on a
  **secondary** UNIQUE index: PG skips the row; Esuyo raises 23505.
* `ON CONFLICT (a) DO UPDATE ...` where `a` is a secondary UNIQUE index
  (not the PK): PG accepts it as arbiter and updates; Esuyo rejects with
  "there is no unique or exclusion constraint matching the ON CONFLICT
  specification".
* `ON CONFLICT (id) DO NOTHING/UPDATE` (PK target) including secondary-key
  collision rejection and `RETURNING` behave correctly (also covered by the
  author's `unique_secondary_with_on_conflict_do_nothing_and_update`).

These predate perf3 (the diff does not touch ON CONFLICT machinery) and fail
loudly rather than silently, hence MED not HIGH.

### LOW-1 — NaN / nil-UUID semantics differ from PG (consistent within Esuyo)

* DOUBLE unique: two `NaN` inserts both succeed in Esuyo (NaN is the storage
  NULL sentinel, exempt); PG raises 23505 on the second. The new fast paths
  are consistent with the generic path here (`ordered_keys_of_columns`
  exempts NaN exactly as the Value path does) — documented Esuyo semantics,
  but a real PG-compat delta.
* All-zero UUID insert is rejected outright in Esuyo ("uuid all-zero value
  is reserved for NULL"); PG accepts the first and rejects the duplicate.
  Exemption is unreachable for nil UUIDs either way.

### LOW-2 — Pre-existing SAMPLE BY first()/last() visit-order inconsistency; dense kernel is faithful to the plain path

One harness mismatch (SAMPLE BY 1s, bucket 2024-03-01 00:00:11, rows
`.820299`/`BBB` and `.018780`/`BBB`): plain query (dense kernel) and the old
pre-perf3 binary both answer `first(ts)=.820299, last(ts)=.018780`
(storage order); the harness's WHERE-tautology-forced serial reference (and
a SUM-augmented query) answer the reverse. The dense kernel matches the
established plain-SAMPLE-BY semantics of the previous binary bit-for-bit
(verified with `sample_path_id.py` on both binaries), so this is **not** a
perf3 regression — but Esuyo's first/last under SAMPLE BY are path-dependent
when storage order ≠ ts order, which the kernel doc's "exact sequential
semantics" claim glosses over. Crafted minimal cases
(`sample_firstlast_repro*.py`: multi-segment, multi-slice, NULL-sym) all
agree between dense and serial.

### LOW-3 — Sequential window already-ordered check omits the row-id tiebreak the parallel path has (sound today, fragile invariant)

In the parallel branch the skip requires
`cur == prev && seg[pos] < seg[pos-1]` to decline (exec.rs:28382); the
sequential branch (exec.rs:28605-28614) only checks the oriented key. This
is sound **only** because every perm segment is row-id-ascending by
construction (stable counting sort for SYMBOL partitions exec.rs:28253,
identity for no-partition, `(key,row)` total-order sort otherwise
exec.rs:28275-28296, and the cached perm is the pristine pre-sort copy).
Nothing enforces that invariant at the check site; a future perm source
that is merely key-sorted would silently change tie order for
row_number/lag/first_value. Recommend mirroring the parallel check.

### LOW-4 — Commit-time unique sort has no cancellation check

`check_unique_vs_existing` sorts the landed key set with
`sort_unstable` (exec.rs:11408) and `index_contains_any` gallops without
token checks. A statement_timeout firing during that sort is only observed
afterwards. At 5M keys the sort itself is sub-second, so the 1s abort bound
was not breached in probes (statement_timeout during a 3M-row UNIQUE COPY
aborted in 0.37s wall, during streaming), but the loop is formally
uninterruptible. The dense kernel and window skip loops do check per
`CHUNK_ROWS` (verified empirically: 50ms timeout on a 4M-row single-partition
dense SAMPLE BY aborted at 0.06s wall; moving-window query aborted at 0.15s
for a 150ms deadline).

## What was verified clean

* **UNIQUE (harness, 129 passes)**: every scalar type (LONG/INT/SMALLINT/
  DOUBLE/FLOAT incl. −0.0=+0.0 and ±inf, TEXT incl. empty and 300-char keys,
  SYMBOL, TIMESTAMP, DATE, NUMERIC incl. 1.0=1.00 and −0=0, UUID, BOOLEAN)
  duplicate detection; NULL exemption (except TIMESTAMP-designated and
  BOOLEAN columns, where Esuyo rejects NULL inserts outright — engine
  restriction, observed and recorded); composite keys with NULL components;
  in-batch duplicates; duplicates against existing rows in other day
  partitions; COPY ascending/descending/random at 1k and 100k; in-file
  duplicate COPY (incl. duplicate at row 100001) lands 0 rows and leaves
  the index usable; DELETE frees a key, UPDATE frees the old value and a
  failing UPDATE-to-taken-key leaves data unchanged; CREATE UNIQUE INDEX
  over duplicates fails 23505 and leaves no index behind; SEAL → COMPRESS →
  VACUUM sequences keep dup detection and key reuse correct; explicit-tx
  INSERT and COPY rollback leave keys reusable and counts correct;
  kill-9 mid-COPY (3M rows) restarts with count=0 and a consistent index.
* **Adversarial sizes**: 1M distinct 200-char-shared-prefix TEXT keys COPY
  in 2.2–3.4s both directions (no quadratic blow-up); dup probes correct.
* **SAMPLE BY dense kernel**: buckets 1s/15s/1m/1h/1d over 6,000 shuffled
  rows × 2 days × `CLUSTER BY (sym)` with NULLs, −0.0/0.0, NaN, ties —
  identical to the serial kernel (modulo LOW-2's reference-path artifact at
  1s); identical after UPDATE overlays (incl. ts moved across midnight),
  after DELETE, filtered, single-row, empty, NULL-ts, and dedicated
  −0.0/+0.0 min/max/first/last bit patterns. Interval eligibility
  (divides-a-day etc.) is guarded in caller and kernel.
* **Window fast paths**: 21 expressions × small (3,000 rows, sequential
  path) and 14 × large (30,000 rows, parallel path), plain-column vs
  expression-forced generic — all identical; plus the identity-order path
  on clustered ts-sorted storage with heavy ties
  (`window_identity_probe.py`, 7/7 identical). Covers rank/dense_rank/
  row_number, cumulative SUM (RANGE peers), ROWS-frame sum/avg/min/max,
  lag/lead, first/last_value, PARTITION BY sym (incl. NULL group) and
  no-partition, ORDER BY LONG/DOUBLE/TIMESTAMP, ASC/DESC, NULLS FIRST/LAST,
  heavy ties, shuffled/interleaved input. "Already ordered" is established
  by an adjacent-pair scan over the partition perm — sound given the
  perm invariant (LOW-3). Multi-column ORDER BY and non-numeric order
  columns decline the fast path entirely.
* **Cancellation**: dense SAMPLE BY, window moving aggregate, and COPY
  streaming all abort promptly under `statement_timeout` (LOW-4 caveat for
  the commit sort).

## Perf claims — verdicts

Measured **without** `run/quiet` (slots were held by other workers for the
whole session; the quiet run queued >15min and was cancelled — deviation
recorded here as instructed). A/B/A/B interleaved on the loaded host
(loadavg ~6–8), so absolute numbers run below the author's; ratios are the
signal. Read digests identical old-vs-new for every query.

| Claim | Author | This review (median ratios) | Verdict |
|---|---|---|---|
| COPY 5M + 1 UNIQUE index | 598k → 1.477M rows/s (2.47×) | old 419k/657k → new 1.35M/1.21M rows/s (**≈2.4×**) | holds (absolute rates lower on this loaded host, as the author already caveats) |
| COPY 5M no index | unchanged | old 2.07M/1.66M vs new 2.63M/2.35M rows/s | unchanged within noise |
| 100k single-row INSERT + UNIQUE | 2.05× | old 1235/1259 vs new 2367/2182 rows/s (**≈1.8×**) | holds approximately |
| 100k INSERT no index | unchanged fast path | old 2342/2542 vs new 2707/2852 rows/s | unchanged within noise |
| Q15 OHLC SAMPLE BY 1s | 7.76× | old 6.32s/5.80s → new 0.42s/0.42s (**≈14×**), digest equal | holds (exceeds claim) |
| Q17/Q18/Q19 window skip | no improvement claimed | old 5.16/5.53, 7.98/8.05, 5.34/6.51 vs new 5.45/5.38, 8.41/8.47, 5.47/5.76 s | neutral (±5%), digest equal — skip is perf-neutral on clustered data |
| 10 unrelated reads (Q01,Q02,Q04,Q09–Q12,Q14,Q20,Q28) | <2% regression | within ±10% noise band, digests equal | no regression detected at this noise level |

## Not covered / limitations

* Own HEAD release build, clippy and full test suite: blocked by cargo-slot
  contention (see Gates). Harness used the author's release binary.
* PostgreSQL oracle: PG 16.16 on the laptop (PG 18.7 tree on the laptop is
  missing libpq; the 192.168.5.40 cluster was not used). Spot-checks used
  only semantics that are identical across 16/18.
* Replica/Raft failover with UNIQUE indexes, kill-9 mid-commit (only
  mid-COPY), 50M-row COPY memory bound, and a statement_timeout targeted
  exactly at the commit-sort loop were not executed.
* The concurrent-COPY race (HIGH-1) is timing-dependent: 1/22 rounds in
  this harness (60k and 400k rows).
