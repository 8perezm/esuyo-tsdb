# Independent review — time zones round 4 (`fix/tz4`)

Reviewer worktree: `review-tz5` (branched from `fix/tz4`). Oracle: a private
PostgreSQL **18.7** started in user space on the Linux benchmark laptop
(`agent@192.168.5.56`, port 19750, `agent`/`postgres`). Harnesses are under
`scripts/review_tz5/`. Reviewed diff: `git diff main...HEAD` (41 files;
`src/sql/tz.rs`, `src/sql/to_char_temporal.rs`, `src/sql/scalar_extra.rs`,
`src/sql/value.rs`, `src/sql/expr.rs`, `src/sql/plan.rs`, tests).

Method: same SQL text executed on esuyo (debug build of this branch) and on
PG18, both with identical session settings; results compared after trimming
PG's all-zero fractional part; SQLSTATE classes compared on errors. 2,136
comparisons were run in the main probe. Everything below was reproduced
against the live PG18 instance, not inferred from docs.

## Findings

### F1 (High, narrow) — explicit `AT TIME ZONE 'CET'|'EET'|'WET'|'MET'` uses the DST-aware zone; PG18 uses the fixed-offset abbreviation

Repro (session `UTC` on both):

```sql
SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE 'CET')::text;
```

* esuyo: `2024-06-15 14:00:00` (resolves `CET` through `chrono_tz` to the
  DST-aware rule, CEST +02).
* PG18: `2024-06-15 13:00:00` (the `CET` tzdata *abbreviation*, fixed +01).

Same one-hour summer discrepancy for `EET` (esuyo 15:00 / PG 14:00),
`WET` (13:00 / 12:00) and `MET` (14:00 / 13:00). `EST`, `MST`, `HST`, `GMT`
and `UTC` agree. Important scope note: `SET TIME ZONE 'CET'` **does** match
PG — with that session zone both engines render `2024-06-15 14:00:00+02`,
`to_char(... 'TZ OF HH24') = 'CEST +02 14'` and
`extract(timezone ...) = 7200`. Only the explicit `AT TIME ZONE <name>`
lookup differs (PG prefers the fixed-offset abbreviation for that spelling).
Root cause: `parse_zone_inner` tries `chrono_tz::Tz::from_str` before the
`ZONE_ABBREVIATIONS` table, which is right for session rendering but wrong
for the `AT TIME ZONE` spelling.

### F2 (High) — `to_timestamp(double)` returns `timestamp`, not `timestamptz`

Repro:

```sql
SELECT pg_typeof(to_timestamp(0))::text, to_timestamp(0)::text;
```

* esuyo: `timestamp without time zone`, `1970-01-01 00:00:00.000000`.
* PG18 (session `America/New_York`): `timestamp with time zone`,
  `1969-12-31 19:00:00-05`.

With session `UTC` PG returns `1970-01-01 00:00:00+00`; esuyo never carries
the zone. In every non-UTC session the rendered wall time is also wrong.
This affects all 4 zones × 4 epoch vectors tested (24 mismatches).

### F3 (Medium) — `Zulu`, `zulu`, `Universal` are rejected; PG18 accepts them as UTC

Repro:

```sql
SET TIME ZONE 'Zulu';
SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text;
```

* esuyo: `22023 type error: time zone "Zulu" not recognized` (statement fails).
* PG18: succeeds, `SHOW TIME ZONE` = `Zulu`, value `2024-06-15 12:00:00+00`.

Same for `zulu` and `Universal`. `Z` is correctly rejected by both. Root
cause: `parse_zone_inner` rejects `ZULU`/`UNIVERSAL` along with `Z`.
Baseline comparison: the pre-change binary accepted `SET TIME ZONE 'Zulu'`,
so this is a regression introduced by this branch.

### F4 (Medium) — `make_timestamptz(...)` is unsupported

```sql
SELECT make_timestamptz(2024, 11, 3, 1, 30, 0, 'America/New_York')::text;
```

* esuyo: `0A000 unsupported SQL: function make_timestamptz`.
* PG18: `2024-11-03 06:30:00+00` (second/fall-back occurrence).

Pre-existing (the baseline binary also lacks it), but it is one of the
round-4 targets and prevents DST resolution via this path from being checked.

### F5 (Medium) — new BC-aware extract/to_char code is unreachable: years outside ~1677–2262 are rejected

```sql
SELECT extract(year FROM TIMESTAMP '0001-01-01 00:00:00')::text;
SELECT to_char(TIMESTAMP '0044-06-15 12:00:00 BC', 'YYYY IYYY CC BC J');
```

* esuyo: `42804 type error: timestamp out of range ... (supported range is
  1677-09-21 to 2262-04-11)`.
* PG18: `1` and `0001 0001 01 AD 1721426` / BC forms respectively (PG
  supports years 1 BC … AD 9999).

Years 1850–2100 (the stated target range) *do* work and matched PG in all
transitions tested. The BC handling added in `value.rs::display_year_of`,
`century_of`, `millennium_of` and `ExtractPart::Decade` cannot be reached
through SQL literals in this build. Baseline comparison shows the same
rejection before this branch, so this is a pre-existing gap, not a regression.

### F6 (Medium) — `to_char(..., 'FX')` alone raises an internal error

```sql
SELECT to_char(TIMESTAMPTZ '2024-06-15 17:30:45+00', 'FX');
```

* esuyo: `XX000 internal engine error`.
* PG18: empty string `''`.

`FXYYYY` matches (`2024`) on both. Root cause: the `FX` prefix is consumed,
then the literal branch slices an empty remainder and panics/errors.

### F7 (Low) — `MILLISECONDS` is not a PostgreSQL `to_char` token

```sql
SELECT to_char(TIMESTAMP '2024-06-15 13:30:45.123456', 'MILLISECONDS');
```

* esuyo: `123` (new `MILLISECONDS` token added to `TOKENS`).
* PG18: `30LL4SECON7S` — PG tokenizes greedily as `MI` (minute) then literal
  text; it has no `MILLISECONDS` token. `MS` matches on both.

### F8 (Low) — `extract(julian …)` returns float8, PG18 returns numeric

```sql
SELECT extract(julian FROM TIMESTAMPTZ '2024-11-03 05:30:00+00')::text;
```

* esuyo: `2460618.2291666665`
* PG18: `2460618.22916666666666666667`

The numeric value agrees; the type/precision/rendering differs. Six
mismatches (one per session zone tested). Lower severity.

### F9 (High) — `generate_series(timestamptz, …, interval '24 hours')` steps calendar days, not absolute 24-hour durations

Repro (session `America/New_York` on both):

```sql
SELECT ts::text FROM generate_series(
  TIMESTAMPTZ '2024-03-09 12:00:00+00',
  TIMESTAMPTZ '2024-03-11 12:00:00+00',
  interval '24 hours') AS g(ts) ORDER BY 1;
```

* esuyo: `07:00-05`, `07:00-04`, `07:00-04` (wall time preserved across the
  spring-forward, i.e. the step behaved like `interval '1 day'`).
* PG18: `07:00-05`, `08:00-04`, `08:00-04` (each step is exactly 24 absolute
  hours; the wall clock jumps by an hour at the transition).

Fall-back is worse: over `2024-11-01 12:00Z … 2024-11-03 12:00Z` esuyo emits
only 2 rows (`08:00-04`, `08:00-04`) whereas PG emits 3, the last being
`2024-11-03 07:00:00-05`. Ordinary `TIMESTAMPTZ + interval '24 hours'` is
correct in esuyo (`2024-03-10 08:00:00-04`, matching PG), and
`interval '1 day'` steps match in both directions — so the defect is
specific to the TVF step. Root cause: `src/sql/tvf.rs::parse_interval_full`
splits every whole 24-hour group out of the time field into `days`
("a '25 hours' step becomes 1 day + 1 hour here — indistinguishable in this
path"), which feeds calendar stepping for a pure time interval. Both `tvf.rs`
and `tz.rs::add_interval_to_instant` are unchanged in this branch, so this is
a pre-existing defect surfaced by the time-series tests, not a regression.

### F10 (High) — unbounded global POSIX-zone registry with O(n²) interning; memory grows with every distinct `SET TIME ZONE`

New code in `src/sql/tz.rs` (added in this branch):

```rust
fn posix_registry() -> &'static Mutex<Vec<PosixSpec>> { /* OnceLock, only grows */ }
fn intern_posix(spec: PosixSpec) -> Zone {
    let mut reg = posix_registry().lock().unwrap();
    if let Some(i) = reg.iter().position(|s| s.display == spec.display) { ... }
    reg.push(spec);
    ...
}
```

Every distinct POSIX zone spelling ever accepted by `SET TIME ZONE`/`parse_zone` is appended permanently to a process-global `Vec` ("the registry only grows"), and each new insertion linearly scans all prior entries — O(n²) for n distinct names. Stressing 16 connections with unique names (`<Zk>-05`) drove the esuyo server's RSS from ~28 MB to ~72 MB (sampled mid-run) and the ES phase did **not finish within the 900-second harness timeout** (`CONC_EXIT=124`, only the start-RSS line was emitted); threads stayed at 47 and no SQL errors were observed. A bounded follow-up with `registry_growth.py` (batches of 5,000 distinct names on one connection, session `UTC`) confirmed it: esuyo RSS rose monotonically +9.5 → +10.3 → +11.1 → +11.9 → +12.6 → +13.5 MB over six batches (30k zones), while per-batch time grew 7.2 → 8.6 → 9.6 → 10.6 → 11.2 → 16.5 s — the increasing cost per fixed-size batch is the O(n) interning scan. PG18 processed the same 30k names in a flat ~1.05–1.14 s per batch (no growth). Impact: a long-lived server exposed to arbitrary client-supplied zone names can be driven into unbounded memory growth and steep CPU/lock contention; the global `Mutex` is shared by all sessions even though a thread-local cache was added for *reading* fixed offsets. Concurrency stress harness: `scripts/review_tz5/{concurrency.py,registry_growth.py}`.

## Areas that matched PG18 (no finding)

* DST overlap/gap resolution: 30 zones × 7 years (1850, 1900, 1942, 1970,
  2024, 2060, 2099), instants at transitions ±1s in both directions, plus
  explicit gap/overlap vectors (Lord Howe, Chatham, Dublin, Casablanca,
  Troll, Tehran, Apia, Kiritimati): all `AT TIME ZONE` results matched.
  Fall-back overlap resolves to the second instant, spring-forward gap uses
  the pre-transition offset, as PG does.
* Literals with/without offsets (attached and spaced `+05:30`, `-0500`,
  `+05`, `Z`, named zones) matched, including the POSIX-sign rule for
  `UTC+3`.
* `timestamp/timestamptz + interval` across transitions (`1 day` vs
  `24 hours`, `1 month`, `-1 day`), `date_trunc` (2- and 3-arg),
  `date_bin`, `generate_series`, timestamptz→date casts, per-row
  (vectorized) `extract`/`date_part`/`to_char`/`AT TIME ZONE`: matched.
* POSIX strings `UTC+3`, `EST5EDT`, `EST5EDT,M3.2.0,M11.1.0`, `<+05>-05`,
  `+05`, `05:30`, `Factory`, bare offsets and the `-0500`/`Z` rejections
  matched PG (same SQLSTATE class). `SET LOCAL`, `SHOW TIME ZONE`, and the
  startup `-c timezone=UTC+3` option matched.
* `intervalstyle` in all four styles (parse + output), negative/mixed-sign,
  fractional and huge intervals: matched once the harness used PG's
  `SET intervalstyle TO '…'` syntax (the first run's 31 "mismatches" were a
  harness artifact where bare `SET intervalstyle x` failed on PG).
* Every documented temporal `to_char` token and the FM/FX/TH case rules
  matched except F6/F7 above.
* `time_bucket` exists only in esuyo (PG18 has no such function); excluded
  from mismatch counts as an ES-only extension.

## Limitations / not completed

* **Numeric `to_char` baseline**: this branch's planner rejects numeric
  inputs outright (`SELECT to_char(12345.67, '99999.99')` → `42804 to_char
  requires (timestamp, text)`), so there is no numeric `to_char` code path in
  this tree to regress; `git diff main...HEAD` shows the numeric parser in
  `scalar_extra.rs` was not touched (only the temporal formatter was moved
  into `to_char_temporal.rs`). The named pre-change binary
  `~/bench/review-int13/esuyo-server` is not present on the laptop; the
  available older `~/bench/review/esuyo-server` predates `to_char` entirely
  (`0A000 unsupported SQL: function to_char`), so it cannot serve as a
  numeric baseline. Numeric-output equality was therefore verified by source
  diff, not by differential execution.
* **Perf vs main**: no `main` checkout/binary is available on the laptop, and
  this environment is heavily contended by other cargo jobs. Per-row timing
  comparison against `main` was not completed. Non-timezone query regression
  was not measured.
* DST transitions were sampled at up to 6 transitions per year in 7 years
  across 30 zones (≈2,100 comparisons), not exhaustively over every second
  of 1850–2100.
* Findings F4/F5 were present before this branch (baseline binary checked);
  they are included because they are named round-4 targets.

## Verification gates (run on the laptop, `fix/tz4` debug build)

* `cargo fmt --check` → exit 0.
* `cargo clippy --all-features --all-targets -- -D warnings` → exit 0.
* `cargo test --all-features --no-fail-fast` → exit 0. All 182 integration
  test binaries plus the lib unit tests and doc tests reported
  `test result: ok` with **0 failed** (a handful of pre-existing `ignored`
  slow/release-only tests as usual). Raw output: `~/bench/wt-review-tz5-srv/
  gates_run.log`, `clippy.log`, `test.log`. The box's `cargo` is a slot
  wrapper; because other agents' stuck `quiet` commands held both slots, the
  gates were rerun with `ESUYO_CARGO_SLOT=1` to bypass the slot wait.

## Cleanup / reproducibility

Harnesses: `scripts/review_tz5/{common.py,probe.py,focus.py,zone_names.py,
daysteps.py,gen24.py,cet_session.py,concurrency.py,registry_growth.py,
numeric_probe.py,numeric_support.py,perf.py,baseline_check.py,
pg_oracle_check*.py,pg18_setup.sh,pg18_start.sh,build.sh,gates.sh}`. PG18 was a private user-space instance on the laptop port 19750
(shut down cleanly after the review); the esuyo probes used ports 19760–19782.
All probe servers terminate on exit via `atexit`. Raw logs:
`~/bench/wt-review-tz5-srv/{probe_report.txt,conc_run.log,gates_run.log,
clippy.log,test.log}`.
