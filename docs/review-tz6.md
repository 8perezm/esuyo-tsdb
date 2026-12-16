# Independent review — time zones round 6 (`fix/tz5` + main merge)

Reviewer worktree: `review-tz6` (branched from the merge commit `54db705` /
`acf5157`). Reviewed diff: `git diff main...HEAD`, concentrating on the merge
risk areas `expr.rs`, `plan.rs`, `scalar_extra.rs`, `tz.rs`, `value.rs`, `tvf.rs`
and the new vectorized `AT TIME ZONE` path.

Oracle: a private PostgreSQL **18.7** (`server_version_num=180007`, 600 zone
names) started in user space on the benchmark laptop (`agent@192.168.5.56`,
loopback port **19350**, user `agent`). Reviewed build: this worktree's debug
and release `esuyo-server`. Harnesses: `scripts/review_tz6/`. All SQL was
executed on both engines with identical session settings and compared after
trimming PG's all-zero fractional part; error comparisons use the SQLSTATE
class. Everything below is reproduced against the live PG18 instance, not
inferred from docs.

## Build / gate results (required gates, laptop, this branch)

* `cargo fmt --check` → **exit 0**.
* `cargo clippy --all-features --all-targets -- -D warnings` → **exit 0**.
* `cargo test --all-features --no-fail-fast` → **exit 0**;
  **2149 passed, 0 failed, 25 ignored** (integration test binaries + lib unit
  tests + doc tests). Raw logs: `~/bench/wt-review-tz6/{fmt,clippy,test}.log`,
  status `~/bench/wt-review-tz6/gates_status.log`.

## Re-run of the round-5 harness (`probe.py`)

2,136 comparisons → **150 mismatches**:
`bc-extract=72`, `bc-tochar=72` (all BC / out-of-range years — the known tz5
F5 gap, unchanged), `vec-datepart=4`, `posix-set=2`.
The 2 `posix-set` entries are **harness false positives**: both engines reject
`-0500` and `Z` with SQLSTATE 22023 and `SHOW TIME ZONE` is identical on both;
the harness compares raw error text for that category. The 4 `vec-datepart`
entries are a genuine divergence (finding F3 below).

All previously claimed round-5 fixes that this probe covers are confirmed:
fixed-offset `CET/EET/WET/MET` abbreviations, all tzdata aliases (incl.
`Zulu`/`Universal`), `to_timestamp(double) -> timestamptz`, 6/7-arg
`make_timestamptz`, `22008` for out-of-range, `to_char FX/FM`, `extract(julian)`
value, `'24 hours'` vs `'1 day'` in `generate_series`, and the vectorized
per-row `extract`/`date_part`/`to_char`/`AT TIME ZONE` path.

## Large differential (50,000 random expressions)

`scripts/review_tz6/diff_large.py` (seed 20261216) generated exactly **50,000**
expressions over `date/time/timestamp/timestamptz/timetz/interval` and all the
named functions: `AT TIME ZONE` (all ~600 embedded zone names, every sampled
transition ±1 s, 1900–2100 instants and wall times), `date_trunc`
(all fields, 2- and 3-arg), `extract`/`date_part` (all fields, all types),
`to_char`/`to_date`/`to_timestamp` (random format codes incl. FM/FX/TH/SP,
quoted text and escapes), `make_*`, interval arithmetic/`justify_*`/`age`,
`generate_series` over DST, `date_bin`, casts under 5 zones × 2 DateStyles ×
4 IntervalStyles, epoch conversions, infinity/NULL/overflow.

Result: **12,125 mismatches** (elapsed 80.5 s). Grouped by root cause:
`value-vs-error=6004`, `sqlstate 0A000/22007=1854`, `sqlstate 42804/42883=1368`,
`wrong-answer=860`, `error-vs-value=527`, `sqlstate 0A000/42846=472`,
`sqlstate 42804/42846=372`, plus smaller classes. The large majority is
generator noise: esuyo does not implement the `timetz` type at all (2,771
`timetz-atz` mismatches) and rejects random `to_date`/`to_timestamp` format
codes that PG happens to accept (≈2,850 `todate`/`totimestamp` mismatches),
both pre-existing gaps outside the merge. The genuine new root causes are the
findings below, each reduced to a minimal repro with `focus.py`/`focus2.py`.

## Findings

### F1 (HIGH) — `date_trunc('millennium', …, zone)` returns NULL/clamped for years < 2000

```sql
SELECT date_trunc('millennium', TIMESTAMPTZ '1902-04-23 13:22:22+00','UTC')::text;
```
* esuyo: `NULL`. PG18: `1001-01-01 00:00:00+00`.
With session `America/New_York` esuyo returns the clamped minimum
`1677-09-21 00:12:43.145224-04:56:02` instead of `1001-01-01 00:00:00-04:56:02`.
All other `date_trunc` fields (century, decade, year, …), both 2- and 3-arg,
matched for 1850/1902/2024 in UTC, New_York and US/Alaska. Root cause: the
truncated year 1001 falls below esuyo's representable timestamp range and the
result is null/clamped rather than rendered, unlike PG.

### F2 (HIGH) — `extract(epoch FROM interval …)` uses a 360-day year

```sql
SELECT extract(epoch FROM interval '1 year')::text;            -- esuyo 31104000, PG 31557600
SELECT extract(epoch FROM interval '1 year 2 mons')::text;     -- esuyo 36288000, PG 36741600
SELECT extract(epoch FROM interval '1 mon')::text;             -- both 2592000 (matches)
```
PG counts 1 year = 365.25 days (`31557600 s`); esuyo counts 12 × 30 = 360 days
(`31104000 s`). The month and day conversions match; only the year differs.
Affects `extract`/`date_part` epoch of every interval containing a year.

### F3 (HIGH) — `date_part`/`extract` accept field/type combinations PG rejects

With session `America/New_York`:
```sql
SELECT date_part('timezone', TIMESTAMP '2024-06-15 12:00:00')::text; -- esuyo -14400, PG 0A000
SELECT date_part('timezone', DATE '2024-06-15')::text;               -- esuyo -14400, PG 0A000
SELECT date_part('year', TIME '12:34:56')::text;                    -- esuyo 1970,    PG 0A000
SELECT date_part('julian', TIME '12:34:56')::text;                  -- esuyo 2440588.52, PG 0A000
SELECT extract(hour FROM DATE '2024-06-15')::text;                  -- esuyo 0,       PG 0A000
```
About 40 such field×type combinations diverge: esuyo computes a value (often
by applying the session-zone offset to a `timestamp without time zone`) where
PG raises `0A000 unit "…" not supported for type …`. Conversely
`extract(week FROM interval …)` is unsupported in esuyo (`0A000`) but PG
returns `0`. This is the cause of the 4 `vec-datepart` mismatches in `probe.py`.

### F4 (HIGH) — casts between temporal types are more permissive than PG

```sql
SELECT (TIME '12:34:56')::date::text;        -- esuyo 2000-01-01, PG 42846
SELECT (TIME '12:34:56')::timestamptz::text; -- esuyo 2000-01-01 12:34:56-05, PG 42846
SELECT (DATE '2024-06-15')::time::text;      -- esuyo 00:00:00, PG 42846
SELECT (interval '1 day')::time::text;       -- esuyo 42804 error, PG 00:00:00
```
Casts PG forbids (`42846 cannot cast type …`) are silently allowed by esuyo,
and one cast PG allows (`interval -> time`) is rejected by esuyo. A related
SQLSTATE-only difference: disallowed casts report `42804` in esuyo vs `42846`
in PG (MEDIUM).

### F5 (HIGH) — `infinity` / `-infinity` literals rejected

```sql
SELECT ('infinity'::timestamptz)::text;               -- esuyo 22007 invalid input syntax, PG 'infinity'
SELECT extract(year FROM 'infinity'::timestamptz);   -- esuyo 22007, PG Infinity
```
Both signs fail for `timestamp` and `timestamptz` in esuyo; PG supports them.
The task explicitly lists infinity handling.

### F6 (MEDIUM) — `make_time` missing; `make_interval` named-arg parser leaks internals

```sql
SELECT make_time(13,45,30.5);                    -- esuyo 0A000 unsupported SQL: function make_time
SELECT make_interval(years=>1,mons=>2);          -- esuyo 42804 … has no parameter Ident { value: "mons", quote_style: None, span: Span(...) }
```
`make_date`, `make_timestamp`, `make_timestamptz` and `make_interval(secs=>…)`
work. The `make_interval` error message exposes a raw Rust AST `Ident`/`Span`
debug dump to the client (formatting/quality, LOW).

### F7 (MEDIUM) — SQLSTATE classes for unsupported units/fields

`date_trunc('epoch'|'julian'|'isoyear', …)` → esuyo `0A000`, PG `22023`;
`extract`/`date_part` with an unsupported field for a type → esuyo `42804`,
PG `0A000`. `age(interval)` → esuyo `42804 function age expects 2 arguments,
got 1`, PG `42883 function age(interval) does not exist`. Both engines reject,
only the SQLSTATE class differs.

### F8 (MEDIUM) — `justify_days` / `justify_hours` canonical form

```sql
SELECT justify_days(interval '1 year -6 mons -22 days 84:28:56')::text;
-- esuyo '6 mons -22 days +84:28:56', PG '5 mons 8 days 84:28:56'
SELECT justify_hours(interval '1 year -6 mons -22 days 84:28:56')::text;
-- esuyo '6 mons -19 days +12:28:56', PG '6 mons -18 days -11:31:04'
```
`justify_days` does not fold negative days into months; `justify_hours` leaves
negative-day/positive-time form where PG normalizes by borrowing a day (the
two strings denote the same interval, so the second is arguably formatting-only
/ LOW).

### F9 (MEDIUM, narrow) — `AT TIME ZONE 'localtime'`

```sql
SET TIME ZONE 'UTC';
SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE 'localtime')::text;
-- esuyo 2024-06-15 12:00:00, PG 2024-06-15 13:00:00
```
PG resolves `localtime` (case-insensitively) to the OS/environment zone
(Europe/London → BST +1 in June); esuyo resolves it to UTC. All ~600 other
zone names matched exactly, including every DST transition sampled.

### F10 (MEDIUM) — `pg_backend_pid()` disagrees with the session registry; `pg_cancel_backend(pg_backend_pid())` always false

```
conn A: SELECT pg_backend_pid() -> 100000
conn B: SELECT pid FROM pg_stat_activity -> [0]  (only its own entry)
conn B: SELECT pg_cancel_backend(100000) -> false
```
`pg_cancel_backend` returns false for a live sibling (and for self), unlike PG
where `pg_backend_pid()` is the PID accepted by `pg_cancel_backend`. Root cause
is in `src/sql/sessions.rs` (`cancel_as` looks up a pid that `pg_backend_pid()`
does not report). Positive: `SET statement_timeout='5ms'` on the same 8-way
`AT TIME ZONE` query returns `57014 canceling statement due to statement timeout`
after 5 ms, so the timeout-driven cancel inside the vectorized loop works.

### F11 (LOW) — boundary timestamps at the stated range start are rejected

```sql
SELECT extract(day FROM TIMESTAMP '1677-09-21 00:00:00')::text;
-- esuyo 22008 out of range (range stated as 1677-09-21 .. 2262-04-11), PG 21
```
Continuation of tz5 F5 (out-of-range years), noted because the message claims
to support the exact lower bound it rejects.

### F12 (LOW) — pgjdbc `getObject()` on `interval` throws

With pgjdbc 42.7.4 against esuyo, `SELECT interval '1 day 02:03:04'` →
`getObject(2)` raises `Cannot invoke "String.endsWith(String)" because
"pgTypeName" is null`; `getString(2)` returns `1 day 02:03:04`. psycopg3 and
asyncpg decode the same binary value correctly. RowDescription OIDs are correct
(timestamptz 1184, interval 1186, date 1082, time 1083, to_timestamp 1184), so
this is client-specific binary decoding, root cause not further verified.

### F13 (LOW) — untyped string parameter inferred as `timestamptz`

`SELECT pg_typeof(%s)::text` with a Python `str` parameter → esuyo
`timestamp with time zone`, PG infers `text`. Properly typed psycopg3 parameters
(`datetime.date`, `timedelta`) round-trip with the correct OIDs.

## What matched PG18 (no finding)

* `AT TIME ZONE` across **all ~600 zone names** at a fixed instant and across
  the sampled transitions (1900–2100): only `localtime` differs (F9).
* DST gap/overlap resolution, forward/reverse transition ±1 s, literal offsets
  (`+05:30`, `-0500`, `+05`, `Z`, named zones), POSIX zone spellings, `SET LOCAL`,
  `SHOW TIME ZONE`, and startup `-c timezone=…`.
* `timestamp/timestamptz ± interval`, `date_trunc` 2-arg for all supported
  fields in 1850/1902/2024, `date_bin`, `generate_series` (including the
  `'24 hours'` vs `'1 day'` fix), timestamptz→date casts.
* All documented temporal `to_char` tokens and FM/FX/TH rules except the
  previously reported ones; interval styles in all four styles.
* `make_timestamptz` (6/7 args), `to_timestamp(double) -> timestamptz`.
* `to_timestamp(0)` client decoding: psycopg3 → aware `datetime` in the session
  zone; asyncpg → UTC-aware `datetime`; pgjdbc → `java.sql.Timestamp`; psql →
  `timestamptz` text. All consistent with the new return type.

## Vectorized `AT TIME ZONE` path

* Correctness: the 50k differential and the dedicated ~600-zone sweep found no
  divergence attributable to the vectorized path (only F9, a name-resolution
  issue that is identical on the scalar path). NULLs, DST boundaries, unsorted
  and mixed inputs were exercised through the random generator.
* Cancellation: `statement_timeout` interrupts an 8-way `AT TIME ZONE` scan in
  ~5 ms (SQLSTATE 57014), so cancellation inside the new loop is intact.
  `pg_cancel_backend` has the pre-existing PID mismatch of F10.
* Performance (release build, `~/bench/run/quiet`, A/B/A/B×3, 200k rows,
  medians): plain timestamp scan (no zones) old `0.0570 s` → new `0.0560 s`
  (**−1.71 %**, within the <2 % no-regression bound); `AT TIME ZONE` scan old
  `0.0460 s` → new `0.0222 s` (**−51.6 %**, ≈2× faster).

## Bounded POSIX parser (memory / CPU)

`posix_stress.py`: 200,000 distinct hostile zone names (very long ASCII,
unicode, huge offsets, nested `<…>` forms, malformed POSIX TZ rules) from
16 concurrent connections. Server RSS started at 34.6 MB, rose once to ~39 MB
and then **plateaued** (samples at 5 s intervals: 38.8 → 39.5 MB), throughput
stayed steady (~5.1k names/s), no panic, server alive at exit, no SQLSTATE
other than the expected rejection of invalid names. This is the opposite of
tz5 F10 (unbounded O(n²) registry); the bound holds for rejected names.

## Limitations / not completed

* No full **10M-instant** scalar-vs-vectorized equality run; the differential
  used 50k expressions and the zone sweep used one instant per zone plus
  sampled transition boundaries. Clustered/sealed/compressed partitions,
  SAMPLE BY, GROUP BY and window functions over zone-converted columns, and
  symbol/timestamp mixes were not exhaustively compared (spot-checked only).
* The POSIX stress exercised **rejected** names, so the accepted-name interning
  path (the exact path of tz5 F10) was not directly driven to 1M distinct
  accepted spellings — PG accepts only a small finite set of distinct offset
  spellings, making that impractical within the time limit.
* `pg_cancel_backend` was tested via sibling/self PID; a targeted cancel of a
  still-running query before its natural completion could not be timed
  reliably (query completed at ~20 ms). F10 is inferred from the source-level
  PID mismatch plus the observed `false` return.
* The perf dataset (200k rows, 2-day span) is modest; measurements ran under
  `quiet` while other agents' cargo jobs were active on the 4-core box.
* asyncpg 0.32.0, psycopg3 3.3.10, pgjdbc 42.7.4 and psql 16 were used as
  installed under `~/bench/tools`; asyncpg and pgjdbc interval decoding differ
  as noted (F12). No `node-postgres`/SQLAlchemy check.
* Memory/CPU stress was on the debug build (release would be similar); RSS
  measured from `/proc/<pid>/status` of the server process only.
* The 21 merge-conflict hunks (`expr.rs`, `plan.rs`, `scalar_extra.rs`, `tz.rs`,
  `value.rs`, `tvf.rs`) were reviewed behaviourally through the differential
  and by targeted source reads (e.g. `sessions.rs`), **not** line-by-line;
  a semantic conflict that only fires on an untested input combination may
  have been missed. No product source or tests were modified.

## Reproducibility / cleanup

Harnesses: `scripts/review_tz6/{pg_start.sh,build.sh,gates.sh,probe_run.sh,
diff_large.py,diff_run.sh,focus.py,focus2.py,posix_stress.py,wire.py,Wire.java,
wire_run.sh,oids.py,perf.py,cancel_test.py}`. Raw logs under
`~/bench/wt-review-tz6/` on the laptop (`probe_run.log`, `diff_large_run.log`,
`diff_large_report.txt`, `focus_run.log`, `focus2_run.log`, `posix_stress.log`,
`wire_*.log`, `perf_run.log`, `cancel_test.log`, `fmt.log`, `clippy.log`,
`test.log`). PG18 used loopback port 19350; esuyo probes used 19351–19363.
All probe servers terminate on exit. PG18 and any remaining owned processes
are stopped by PID at the end of the review; the private `target/` directory
is removed after the final check. No product source or tests were modified.
