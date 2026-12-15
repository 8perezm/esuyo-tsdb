# Time zones / `timestamptz` / `INTERVAL` — fourth adversarial review (round 3 of fixes)

Review date: 2026-12-15. Worktree `esuyo-wt/review-tz4` (no product source changed; nothing committed).

Engine under test: `~/bench/review-int11/esuyo-server` copied to
`miguel@192.168.5.40:~/bench/wt-review-tz4/esuyo-server` (SHA256 `086419dc760c4972f7175a439f5871aa`, 30,725,424 B, built 2026-12-15 18:57).
Loopback use only (ports 19600–19629). Before/after control: `~/bench/review-int10/esuyo-server`.

**Independent oracles**
- Python `zoneinfo` / system tzdata: `/usr/share/zoneinfo/tzdata.zi` = **`# version 2026f`**, CPython 3.14.4.
- Embedded engine tables: `scripts/gen_tzdata.py` documents the blob as generated from Ubuntu tzdata **2026f**; `src/sql/tz.rs` uses `include_bytes!("tzdata.bin")` (427,123 B) for named-zone offsets (explicit TZif transitions + POSIX footer) with chrono-tz fallback.
- Real **PostgreSQL 18.7** (`18.7-0ubuntu0.26.04.1`, 487 `pg_timezone_names`) started privately on 127.0.0.1:19600 from `~/bench/tools/pgserver`. A stock install here does not expose a tzdata release string (`tzdata.zi` is not present in the extracted prefix), but on **every** one of the 1,940 all-zone grid points and every transition instant tested, PG agreed with 2026f/embedded tables. **No tzdata-release-only difference was observed**; all remaining differences are semantic/formatting, not version skew.

Harness: `scripts/review_tz4/` (copied from `review-tz3` and extended). Remote logs: `~/bench/wt-review-tz4/logs/`.

---

## Summary

Round-3 fixes are real and substantial. **T1 is fixed** (all-zone grid went from 62/2910 failures to **0/2910** vs zoneinfo, and **0/1940** vs real PostgreSQL; all 25 previously-"NEITHER" sampled cases now match both 2025b and 2026f). **T2–T11 and T13 are fixed or materially fixed**; T12 remains open. Most tz2 leftovers (N9, N10, N11, N5, N8, N22) are unchanged.

Using a live PG oracle surfaced **six new findings** (R1–R6), the most important being that the documented fall-back ambiguity rule is the *opposite* of PostgreSQL's, and that POSIX-signed zone strings (`UTC+3`, `+05:30`) use inverted signs vs PG.

| # | Finding | Severity |
|---|---------|----------|
| R1 | Ambiguous (fall-back) wall times resolve to the **first/DST** instant; PostgreSQL uses the **second/standard** instant — 285/573 transition wall checks differ. USER-GUIDE explicitly (and wrongly) claims PG semantics. | **Medium** |
| R2 | POSIX-signed zone strings use inverted sign vs PG: `UTC+3` → `+03:00` (ES) vs `-03:00` (PG); `+05:30` → `+05:30` vs `-05:30`; 6–11 h silent error. `-0500` accepted by ES, rejected by PG. | **Medium** |
| R3 | `to_char` still incomplete vs PG: 19/60 documented patterns mismatch (`Y`, `YYY`, `Y,YYY`, `Y3`–`Y5`, `ID`, `J`, `A.M.`/`P.M.`, `S`, `FX` unsupported; `OF` renders `-04:00` vs PG `-04`; `RM`/`rm` not blank-padded). | Medium/Low |
| R4 | `intervalstyle` output differs for `sql_standard` (always full `Y-M D H:M:S`, no PG `+` signs/compact forms), `iso_8601` mixed sign (`-P1DT12H` vs `P-1DT-12H`), `postgres` (`-1 day` vs `-1 days`). | Low |
| R5 | `extract(julian)` is exactly **0.5 day lower** than PG for `timestamptz`, `timestamp` and `date` (PG day starts at midnight for this field; ES uses astronomical noon-based JD). | Low/Medium |
| R6 | Per-row `AT TIME ZONE` is ~8.5× slower than the int10 build (1.98 s vs 0.23 s / 5M rows); likely the cost of correct conversion. Not a correctness defect but a perf regression. | Low (perf) |

Still open from earlier rounds: **N5** (binary COPY interval field order — documented), **N8** (`pg_type` rows missing), **N9** (asyncpg params OID 705 / temporal binds), **N10** (pgjdbc interval/`Timestamp` NPE), **N11** (`set_config` unsupported; async SQLAlchemy blocked by missing `greenlet`), **N22** (interval `YEAR`/`MONTH` typmod masking and `SECOND(p)` rounding), **T12** (`pg_timezone_names` / `ALTER … SET timezone` absent).

---

## 1. Fix verification (T1–T13, N1–N23)

`probe_verify.log`: 78 PASS / 18 raw FAIL — the raw FAILs are the same known set as round 3 (N5 ×1, N8 ×8, N22 ×4 incl. one harness false alarm, N7 ×3 and N12 ×1 harness false alarms, N18 ×1 harness expectation error). `probe_new2.log`: 51 PASS / 11 raw FAIL, all 11 previously classified false alarms (interval hours not justified into days, `extract(epoch FROM interval '1 year')` = 31,104,000, etc.).

| # | Status in this build | Evidence |
|---|----------------------|----------|
| T1 | **Fixed** | `probe_grid.log`: `GRID total=2910 fails=0 unknown_engine=0 casablanca=0`, `SPECIAL fails=0`. `probe_tz2025b.log`: 25/25 `BOTH`, `only2025b=0 only2026f=0 neither=0`. `probe_controls.log`: Vancouver 2027/2028/2078 = −07 both Jan and Jul. `probe_pgoracle_tz.log` §A: 0/1940 vs PG. |
| T2 | **Fixed** | `probe_mini.log` / `probe_controls.log`: NY PK upsert of offset-less `12:00` against `17:00+00` now produces `px=3` (both orders; UTC control works). |
| T3 | **Fixed** | `probe_follow.log`: `to_char(tstz,'yyyy-mm-dd hh24:mi:ss tz')` → `2024-01-15 12:00:00 est`; `TZ`, `OF`, `TZH`, `TZM`, `AM`, `PM`, `Day`, `Mon`, `Q`, `W`, `J` etc. mostly now work. Remaining pattern gaps = R3. |
| T4 | **Fixed** (rendering now real) | `probe_new2.log`: invalid `intervalstyle`/`datestyle` rejected `22023`; valid values accepted and `SHOW` echoes lower-case; `postgres_verbose` and `iso_8601` rendering now matches PG exactly for most inputs (R4 for edge forms). |
| T5 | **Fixed** | `probe_follow.log`: `DATE + interval '1 day 12h'` → `2024-03-10 12:00:00.000000`, `pg_typeof` = `timestamp without time zone`. |
| T6 | **Fixed** (by explicit rejection) | `TIMETZ` now `0A000 unsupported SQL: type timetz is not supported (it carries a UTC offset this engine cannot store…)`; no silent offset loss, no bogus DDL/catalog. |
| T7 | **Fixed** | `percentile_cont(0.5) … (ORDER BY tz)` → typed `1184` value `2024-01-15 13:00:00+00`; `ts` → `1114`. |
| T8 | **Fixed** | `probe_clients.log`: asyncpg `server_settings`, pgjdbc `?options=…`, `PGTZ` all yield `America/New_York`; startup ParameterStatus now includes lowercase `timezone` and `TimeZone`, and tracks `SET`. |
| T9 | **Fixed** | `probe_follow.log`: `time_bucket('1 day', 04:30Z)` in NY → `2024-11-03 00:00:00-04` = `date_trunc('day', …)`; `xbar('1 day', …)` → `2024-11-03 00:00:00` (naive, documented QuestDB-style). |
| T10 | **Fixed** | `probe_mini.log`: `interval '1-2 -3 -04:05:06'` → `-04:05:06`, epoch `36014094` (PG-correct); all 9 sign variants correct. |
| T11 | **Fixed** | `probe_follow.log`: `BEGIN; SET LOCAL Kolkata; SET NY; COMMIT;` → `America/New_York` in both orders. |
| T12 | **Not fixed** | `pg_timezone_names`/`pg_timezone_abbrevs` still `42P01`; `ALTER DATABASE/ROLE/USER … SET timezone` unsupported (`42601`/`0A000`). |
| T13 | **Fixed** | `interval '12:34'` / `'1 day 12:34'` accepted; `interval / interval` → `24.0`. |
| N1–N4, N6, N12–N21, N23 | **Fixed** (as round 3) | `probe_verify.log` + `probe_mini.log` + `probe_follow.log`; incl. clustered/sealed designated tables, file/binary COPY, `to_json`, `generate_series`, `date_trunc('hour')` fall-back split, `extract` fields, `age()`, window RANGE, array constructors. |
| N5 | **Unchanged** | 16-byte binary COPY interval field order `(us,days,months)` vs PG `(months,days,us)`; documented in USER-GUIDE 451–452. |
| N8 | **Unchanged** | `pg_type` still only `(1114,timestamp),(1184,timestamptz)`; 1082/1083/1182/1183/1185/1186/1187/1266 absent (`to_regtype` works). |
| N9 | **Unchanged** | asyncpg `ParameterDescription` OIDs all 705; every temporal bind rejected `DataError: expected str, got datetime/date/time/timedelta/list`. |
| N10 | **Unchanged** | pgjdbc interval `getString`/`setObject(Timestamp)`/`setTimestamp` → NPE `pgTypeName is null`. |
| N11 | **Partial** | `to_regtype('interval')`=1186 works; `set_config('timezone',…)` still `0A000`; async SQLAlchemy untestable (missing `greenlet`). |
| N21/T11 | **Fixed** | see T11 above; `SET LOCAL` reverts at COMMIT/ROLLBACK. |
| N22 | **Partial** | `YEAR`/`MONTH` typmods do not mask; `SECOND(2)` does not round. |

---

## 2. New defects (with live PostgreSQL 18 oracle)

### R1. Fall-back ambiguity chooses the opposite instant from PostgreSQL — Medium

```sql
SET TIME ZONE 'UTC';
SELECT TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York';
-- actual (esuyo):   2024-11-03 05:30:00+00   (EDT, first occurrence)
-- expected (PG 18): 2024-11-03 06:30:00+00   (EST, second/standard occurrence)
```
Direct PG output: `2024-11-03 06:30:00+00`. Same class: `Europe/London 2094-2099-10-31 01:xx` (ES `00:xxZ` BST vs PG `01:xxZ` GMT), `Europe/Dublin`, `Africa/Casablanca` Ramadan fall-backs (ES `01:xxZ` vs PG `02:xxZ`), `Antarctica/Troll`, `Pacific/Apia` DST ends, `Australia/Lord_Howe 2024-04-07 01:45` (ES `14:45Z` vs PG `15:15Z`). **285 of 573** transition wall→instant probes disagree; all 573 instant→wall probes agree. Spring-forward gaps agree (`TIMESTAMP '2024-03-10 02:30' AT TIME ZONE 'America/New_York'` → `07:30Z` on both).

USER-GUIDE lines 358–374 state: *"an ambiguous wall time … resolves to its first occurrence (the pre-transition offset)"* and *"DST edges follow PostgreSQL"* — the first clause is a deliberate deviation, but the PG-compatibility claim is false. Severity Medium because it silently maps a wall time to the wrong instant for one hour per year in every DST zone, and affects `AT TIME ZONE`, session-zone offset-less input, and `time_bucket`/`SAMPLE BY` boundaries that use wall resolution. `src/sql/tz.rs` module docs make the same incorrect PG claim.

### R2. POSIX-signed zone names have inverted sign vs PostgreSQL — Medium

```sql
SET TIME ZONE 'UTC+3';
SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text;
-- actual (esuyo):   2024-06-15 15:00:00+03   (east, abbrev '+03')
-- expected (PG 18): 2024-06-15 09:00:00-03   (POSIX sign inverted, abbrev 'UTC')
SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE 'UTC+3')::text;
-- esuyo 15:00:00  vs  PG 09:00:00
```
`+05:30` likewise: ES `17:30+05:30`, PG `06:30-05:30`; `-0500`: ES accepts `-05:00`, PG rejects `22023`. `CET`, `EST`, `Europe/Kiev` are accepted by ES but rejected by PG 18 (`22023`); harmless legacy-link permissiveness. `EST5EDT`, `PST8PDT`, `GMT`, `Factory`, `Etc/GMT+5`, `Europe/Kyiv` agree on instants (only `to_char` abbrev/offset rendering differs, see R3). 14/15 `SET` and 14/15 render checks and 5 ATZ checks differ, almost entirely sign/formatting.

### R3. `to_char` pattern coverage and rendering vs PG — Medium/Low

Session `America/New_York`, instant `2024-06-15 17:30:45.123456+00`; 19/60 PG-doc patterns mismatch:

```sql
SELECT to_char(TIMESTAMPTZ '2024-06-15 17:30:45.123456+00','YYYY');  -- OK
SELECT to_char(TIMESTAMPTZ '2024-06-15 17:30:45.123456+00','Y,YYY');
-- actual:   0A000 unsupported SQL: to_char format code 'Y' is not supported
-- expected: 2,024
SELECT to_char(…,'J');     -- actual 0A000 ('J'), expected 2460477
SELECT to_char(…,'ID');    -- actual 0A000 ('I'), expected 6
SELECT to_char(…,'A.M.');  -- actual 0A000 ('A'), expected P.M.
SELECT to_char(…,'OF');    -- actual '-04:00', PG '-04'
SELECT to_char(…,'RM');    -- actual 'VI',     PG 'VI  ' (blank-padded to 3)
```
Unsupported: `Y`, `YYY`, `Y,YYY`, `Y3`, `Y4`, `Y5`, `I`/`ID`, `J`, `A`/`A.M.`, `P`/`P.M.`, `S`, `FX`; `Epoch`, `EX`, `EX,EPOCH` are literal in PG 18 but error in ES. `Y5/Y4/Y3` appear to be mis-tokenised as `Y` (wrong year-digit count). Severity Low–Medium: silent format gaps plus an offset-format difference (`OF`, `TZH:TZM`) that affects generated reports.

### R4. `intervalstyle` edge formats differ from PG — Low

`SET intervalstyle = 'iso_8601'` now works (postgres_verbose matches PG exactly for all 6 sampled intervals). Remaining:

```sql
SET intervalstyle = 'sql_standard';
SELECT interval '1 year 2 mons 3 days 04:05:06';
-- actual:   '1-2 3 4:05:06'        PG: '+1-2 +3 +4:05:06'
SELECT interval '1 year';            -- actual '1-0 0 0:00:00'  PG '1-0'
SET intervalstyle = 'iso_8601';
SELECT interval '-1 day -12:00:00';  -- actual '-P1DT12H'        PG 'P-1DT-12H'
SET intervalstyle = 'postgres';
SELECT interval '-1 day -12:00:00';  -- actual '-1 day'          PG '-1 days'
```
Fully documented output styles are implemented; these are compact-form/sign/plural details.

### R5. `extract(julian)` off by 0.5 day vs PostgreSQL — Low/Medium

```sql
SELECT extract(julian from TIMESTAMP '2024-11-03 01:30:00');
-- actual (esuyo): '2460617.5625'                 PG: '2460618.06250000000000000000'
SELECT extract(julian from TIMESTAMPTZ '2024-11-03 05:30:00+00');  -- UTC session
-- actual: '2460617.7291666665'                   PG: '2460618.22916666666666666667'
```
The difference is a constant **+0.5** in PG for date, naive timestamp, and timestamptz in every session zone tested (UTC, NY, Kolkata, Shanghai, London). Round 3 accepted the engine value as correct from docs alone; a live PG shows it is not PG-compatible.

### R6. Per-row `AT TIME ZONE` performance regression vs int10 — Low (perf)

5M rows, `SELECT COUNT(*) FROM (SELECT (tz AT TIME ZONE 'America/New_York') AS w FROM p_tz) q WHERE w IS NOT NULL`: new build **1.979 s** (~396 ns/row) vs int10 **0.233 s** (~47 ns/row), ~8.5× slower. The int10 speed came from wrong answers (`probe_int10_atz.log`: 1902 Amsterdam `12:53:33` with no LMT, Vancouver 2078 `04:00` seasonal), so this is the cost of correctness, not a regression against a correct baseline. `to_char` on tstz: 2.592 s vs ts 1.304 s (2× per-row). `GROUP BY sym, date_trunc('day', tstz)` improved to 0.064 s vs int10 0.109 s (1.7× faster); `GROUP BY date_trunc('day')` only: 0.061 s vs 0.105 s (1.7× faster); `GROUP BY sym` parity (0.011 s vs 0.012 s). The round-3 "parity" claim holds for grouped truncation (and vs int10), not for per-row `AT TIME ZONE`.

---

## 3. Verified passes and non-defects

- **Runtime independence**: with `TZDIR` pointing at an empty directory and `TZ=Bogus/Zone`, and with a minimal `env`-style setting (`TZDIR` empty, `LC_ALL=C`, `LANG=C`), all conversions, `AT TIME ZONE` and `to_char … TZ OF` render **identically** to the normal environment (LMT 1902 Amsterdam `13:13:05`, Vancouver 2078 `05:00:00`, NY `12:00 EST -05:00`). Two independent nodes with the same binary produced byte-identical results.
- **Restart**: same data dir, stop/start, `1902` Amsterdam conversion and stored tstz identical; session zone is per-connection (default UTC on a fresh connection, as designed) — embedded tzdata makes the zone data deterministic across nodes.
- **to_char session zone, intervalstyle, DATE+interval, extract (all fields except R5), date_trunc 2-/3-arg, `time_bucket`, `generate_series` over spring/fall, `date_bin`, `SAMPLE BY 1d/1h TIME ZONE`, PK upsert, clients** — all passed as detailed in §1.
- Harness artefacts re-confirmed as **not defects**: N7 element repr commas, N12 `pg_typeof` column OID, N18 `age()` PG-correct output, 25:00:00/100:00:00 hour rendering, `extract(epoch FROM interval '1 year')` = 31,104,000, `YEAR`/`MONTH` epoch models, `SECOND` trailing-zero trimming. The 1,940+573 initial "mismatches" against PG were entirely psycopg/PG rendering of a zero fractional part (`.000000`), normalised away; **after normalisation 0 grid and 0 instant→wall transition mismatches remain**.

---

## 4. What was NOT tested / caveats

- **Full replication/cluster failover** was not exercised; only two independent nodes and a restart were checked for determinism. Session zone is per-connection, so "zone setting across nodes" is a non-issue by design.
- **Async SQLAlchemy** remains untestable on the host (`greenlet` missing). Gateway session reuse not tested. `psql \d` meta-commands not exercised.
- **YEAR/MONTH typmod and SECOND(p) rounding (N22)**, N5/N8/N9/N10 were re-observed, not re-investigated in depth.
- PG's exact bundled tzdata release string could not be read from the extracted prefix; equivalence to 2026f is asserted empirically over the tested grid, not from a version marker.
- Performance is loopback, one host, warm+timed, shared with other workers; smoke-level, not a benchmark.
- No product source was modified; no cargo was run; all servers started by this review were stopped and the private PG on 19600 was shut down at the end.

## 5. Harness index (`scripts/review_tz4/`)

| File | Purpose | Log |
|------|---------|-----|
| `common.py`, `remote_setup.sh`, `pg_setup.sh`, `pg_probe.sh`, `direct_pg.sh` | Server lifecycle (ports 196xx), private PG18 oracle, version checks | — |
| `probe_verify.py`, `probe_new2.py`, `probe_mini.py`, `probe_follow.py`, `probe_controls.py`, `probe_grid.py`, `probe_tz2025b.py`, `probe_clients.py` (+ client_*.py, JdbcTz.java) | Copied from tz3, re-run against int11 | `probe_*.log` |
| `probe_pgoracle_tz.py` | All-zone grid, transitions ±1 s, gaps/overlaps, POSIX strings, all `to_char` patterns, intervalstyle, extract, date_trunc, DST series/bins, binary protocol vs PG | `probe_pgoracle_tz.log` |
| `probe_style_julian.py` | Correct-syntax intervalstyle + julian across zones | `probe_style_julian.log` |
| `probe_env_restart.py` | Empty TZDIR / minimal env / restart / 2-node determinism | `probe_env_restart.log` |
| `probe_perf5m.py` (+ `run_env_perf.sh`) | 5M row perf, new build and int10 control | `probe_perf5m.log`, `probe_perf5m_int10.log` |
