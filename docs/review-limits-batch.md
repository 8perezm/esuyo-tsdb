# Independent review — fix/limits-batch (bug batch C)

Reviewer: Hy4 (model `hy4-flash`). Worktree `review-limits-batch`
(`review/limits-batch` = `fix/limits-batch`, merged with current `main`).
Started 2026-12-17 02:17 UTC; finished 2026-12-17 02:59 UTC (limit 2.5 h).
Leader commits; this document and `scripts/review_limits7/` are the only
files I changed.

Verdict: **NO-GO (conditional)** — all functional claims (items 1, 2, 4, 5
and the memory parts of 3) reproduce, all gates are green and there is no
measured speed regression, but the new `SET` allowlist introduces a real
PostgreSQL-compatibility regression (standard `SET NAMES` / `SET ROLE` /
`SET SESSION AUTHORIZATION` syntax, plus 38 PG user-settable GUCs, now
return `42704`). Expanding the allowlist and handling those three statements
should be enough to convert this to GO; the rest of the batch is sound.

## 0. Method / machines

- Linux server `miguel@192.168.5.40` (release binaries for probes; full
  suite with suite slot 1; all gates). Load at build start 2.49, disk 73 GB
  free, never below 50 GB. `CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`,
  every cargo under `flock -s -w 3600 ~/bench/bench.lock`, test executables
  deleted after every run.
- Laptop `agent@192.168.5.56` (timing only, `~/bench/run/quiet`,
  `CARGO_TARGET_DIR=/dev/shm/limits-review-target`, load 0.08–1.61 for every
  measurement, recorded next to each result below).
- Fixed and main release binaries were built from this worktree and from a
  `patch -R` copy of the same tree (verified different SHA256: fixed
  `96a7918…`, main `5fd9a62…` on the server; `a9db7e0…` / `70c2093…` on the
  laptop). Main binary had to be rebuilt with `touch` on all sources: cargo
  reused the fixed artifact because the reverse-patched sources had older
  mtimes than the already-built binary.
- PostgreSQL 18.7 oracle: `~/bench/tools/pgserver`, `--locale=C`, loopback
  port 21310, own data dir. All esuyo probes: trust auth, loopback ports
  21300 (fixed) / 21301 (main), `ESUYO_AUTH_THROTTLE=off` where relevant.
- Scripts: `scripts/review_limits7/*`. Raw logs: `~/bench/lb-*.{log,txt,jsonl}`
  on the server, `~/bench/limits-*.log` on the laptop.

## 1. SET validation — the deciding finding (Medium, blocks merge)

`accepted_set_name` is a hand-maintained allowlist. I ran a 457-case matrix
(76 names × `SET =`, `SET TO`, `SET LOCAL`, `SET SESSION`, `RESET`,
`SET … TO DEFAULT`, plus 13 special forms) against fixed, main and PG 18.7
(`scripts/review_limits7/set_matrix.py`, `analyze_set.py`). Every result is
in `~/bench/lb-set-{fixed,main,pg}.jsonl`.

**Newly refused on fixed, accepted on main and on PG 18.7** (all five
syntax forms each):

```
synchronous_commit, work_mem, maintenance_work_mem, temp_buffers,
enable_seqscan, enable_indexscan, enable_bitmapscan, enable_hashagg,
enable_nestloop, enable_mergejoin, enable_material, jit, jit_above_cost,
plan_cache_mode, row_security, random_page_cost, seq_page_cost,
cpu_tuple_cost, effective_cache_size, max_parallel_workers_per_gather,
force_parallel_mode, parallel_setup_cost, array_nulls, backslash_quote,
client_min_messages, log_min_messages, log_statement, xmloption,
session_authorization, role
```

plus the dedicated syntaxes (main accepted, fixed 42704):

```
SET NAMES 'UTF8'                 -> 42704 unrecognized configuration parameter "names"
SET ROLE esuyo                   -> 42704 unrecognized configuration parameter "role"
SET SESSION AUTHORIZATION esuyo  -> 42704 ... "authorization"
```

Verified with real clients, not just raw SQL:

- `psql` 18.7 against fixed: `SET TIME ZONE 'UTC'` → SET, then
  `SET NAMES` / `SET ROLE` / `SET SESSION AUTHORIZATION` / `work_mem` /
  `synchronous_commit` all → `ERROR: unrecognized configuration parameter
  "…"`; the identical session against main returns `SET` for all six.
- psycopg 3 `check_psycopg.py`: 45 checks PASS on both fixed and main;
  `check_pipeline.py`: `FAILURES= 0` on both. pgjdbc 42.7.4 `JdbcCheck`:
  one pre-existing documented failure (`savepoint cycle`) on **both**;
  `JdbcExtra`: all pass. So the *default* startup flows of psycopg/JDBC/psql
  are unaffected — these settings are not sent by them.
- Startup packet `options='-c work_mem=4096 -c synchronous_commit=off'`
  (and even `-c nosuchparam_xyz=1`) connects on both fixed and main: startup
  options bypass `validate_set_names`, so pools that configure this way
  keep working (silently ignored, as on main).
- `PREPARE`/`EXECUTE` are `0A000` on both (pre-existing).
- Correctly handled: mixed-case (`SET DateStyle`, quoted `"DateStyle"`),
  dotted custom names (`myapp.x`, `esuyo.consistency`), `SET … TO DEFAULT`,
  `RESET`, `SET SESSION`, `SET TIME ZONE`, `SET SESSION CHARACTERISTICS`,
  `SHOW application_name`, and `SET LOCAL`-of-unknown (42704 before the
  outside-transaction warning, as PG does). `SHOW nosuchparam_xyz` → 42704
  on both fixed and PG. `set_config()` and `ALTER ROLE … SET` are `0A000` /
  `42601` on both fixed and main (pre-existing, not part of this batch).
- Intended refusals confirmed: `esuyo_repl_insecure_loopback`, unknown
  `esuyo_*`, `nosuchparam_xyz`, `date_style`.

Recommendation: build the allowlist from PG's own `pg_settings`
(`context IN ('user','superuser')`, see
`scripts/review_limits7/pg_settings_dump.py`), and give `NAMES`, `ROLE`,
`SESSION AUTHORIZATION` dedicated handling (or at minimum accept the names
as no-ops as main did). Refusing unknown dotted-free names is fine; refusing
PG-valid names is not.

Documentation bug (Low): `docs/SECURITY.md` line 162 still says "all
`esuyo_*`" are accepted; the code and `docs/limits-batch.md` say only three
`settable` knobs are. Fix the SECURITY.md row.

## 2. Items 1, 2, 4, 6 — reproduced

- **SCRAM salt oracle / VACUUM panic (already fixed on main):** cargo wire
  tests (`auth_hardening`, `vacuum_sql`) pass 3/3; `VACUUM\n(`, `VACUUM (`,
  `VACUUM (FULL` → clean 42601, server alive. The raw-socket salt probe in
  `docs/limits-batch.md` is acknowledged there as unreliable; I did not
  re-run it, and rely on the wire tests as the author does.
- **`esuyo_query_memory_limit = 0`**: fixed refuses 50k-row literal INSERT
  and 100k-row `generate_series` under 1 MiB and accepts both after `SET …=0`
  (`~/bench/lb-mem-fixed.txt`). The TVF path is the actual residual: under
  1 MiB, fixed refuses `generate_series(1,100000)` with the 25.6 MB TVF
  estimate, main refuses later with a 1,048,592-byte result charge. Both
  end in 53200; the refusal moved earlier, as claimed.
- **No privilege gate:** confirmed — any trust client can set 0. Non-numeric
  / negative values (`abc`, `-1`, huge int, `NULL`) are stored verbatim and
  fall back to the **server default** via `resolve_query_memory_limit`, not
  to "unlimited" (I initially suspected a bypass; `SHOW` returning `'abc'`
  is display-only). Pre-existing on main, identical behaviour. Owner
  decision unchanged.
- **Docs** updated as claimed (MEMORY.md / SECURITY.md / limits-batch.md),
  except the SECURITY.md `esuyo_*` discrepancy above.

## 3. Item 5 — memory charges: reproduced, one residual gap

- Fast-path literal INSERT: 50k rows under 1 MiB → `53200` in 0.02 s on
  fixed, OK on main. `ON CONFLICT`/CTE/planner VALUES paths → 53200 on both
  (already charged on main). `CREATE UNIQUE INDEX` 20k rows under 1 MiB →
  `53200` (1,300,000-byte key-set charge) on fixed, OK on main. Author's
  numbers reproduce.
- 16 GiB-host simulation (server started with
  `--query-memory-limit-bytes 2147483648 --total-memory-limit-bytes 4294967296`):
  COPY 20M rows 6.74 s, `CREATE UNIQUE INDEX` on 20M rows **OK in 2.80 s,
  VmHWM 2,868,904 kB** (main: OK 3.08 s, VmHWM 2,826,496 kB) — no false
  refusal at default settings. 1M-row query VALUES → `53200` in **0.62 s,
  VmHWM unchanged** (estimate 4,613,888,890 bytes); on main under the same
  2 GiB limit it is refused too (3,589,888,890-byte estimate), so the
  "refused on every host size" property comes from raising the constant to
  4096 B/atom, as documented.
- Legitimate loads at defaults: 50k×20 multi-row INSERT, 50k executemany,
  5M COPY and 5M scans all pass (timing section).
- Leak test: 10,000 refused 20k-row statements, then a small INSERT and a
  SELECT both succeed (0.00 s) — per-statement reservations are released on
  error.
- **Residual gap (Medium, not a regression):** extended-protocol parameter
  values are not counted by `fast_insert_estimate` (it is called before
  `push_fast_row` resolves `params`). A single Bind with 20,000 × 3 bound
  120-byte strings (~7 MB of parameter payload) is admitted under a 1 MiB
  session limit, while the equivalent SQL literals are refused. Main also
  admits it, so this is not caused by this batch, but it defeats the new
  guard's purpose for clients that use `execute(..., params)` (psycopg/JDBC
  normally do). Recommend charging the Bind payload in
  `try_fast_insert`/`try_execute_insert_many`. (100k placeholders cannot be
  sent in one Bind: libpq/psycopg cap at 65535 parameters.)

## 4. Speed — no regression (laptop, `~/bench/run/quiet`)

Alternations F2/M1/F3/M2/F4; fixed = F2, F3, F4, main = M1, M2. Load shown
by each `quiet` run was 0.42–0.91 (all < 2). Full numbers in
`~/bench/limits-*.log`; fixed vs main averages:

| Workload | fixed avg | main avg | delta |
|---|---:|---:|---:|
| single-row autocommit INSERT 100k | 6.828 s | 6.790 s | +0.6% |
| multi-row INSERT 50k × 20 cols | 0.174 s | 0.176 s | −1.1% |
| executemany 50k | 0.511 s | 0.542 s | −5.7% |
| COPY 5M | 2.053 s | 2.052 s | +0.0% |
| scan count 5M | 0.001 s | 0.001 s | 0 |
| scan filter 1M | 0.015 s | 0.014 s | ~0 |
| SAMPLE BY 1M | 0.030 s | 0.031 s | −3.2% |

Nothing exceeds the 3% trigger. SAMPLE BY setup COPY 1M 0.894 s (fixed) vs
0.910 s (main); SAMPLE BY load 1.61 / 1.56.

## 5. Diff review (Low / informational)

- No new `unwrap`/`expect` in the diff. Estimators use `saturating_*`
  consistently (`fast_insert_estimate`, `plan_insert`, `try_execute_insert_many`);
  the only plain `sum()` is over `Vec<Vec<u8>>` key lengths in
  `validate_existing_unique`, which cannot overflow u64 with any realistic
  row count. `check_points` uses `u128::MAX` for `0`, with the 100k hard row
  cap still applied. No integer-overflow finding.
- `default_setting` additions match PG 18.7 defaults: `application_name=''`
  (verified on PG 18.7: default `b''`, `SET 'myapp'`, `DISCARD ALL` → `b''`),
  `lock_timeout=0`, `idle_in_transaction_session_timeout=0`,
  `extra_float_digits=1`, `transaction_read_only=off`,
  `default_transaction_deferrable=off`. The author's changed
  `tests/pg_protocol.rs` expectation (SHOW application_name after DISCARD
  ALL is `""`) is **correct** against PG 18.7.
- `tests/depth_safety.rs`: the at-cap 1M-row VALUES test now permits
  `ResultTooLarge` as well as success because the raised estimate crosses
  the 4 GiB default. The over-cap case still pins the `StackDepthExceeded`
  row-cap message. Reasonable; the engine-specific row cap has no PG
  analogue, so PG 18.7 cannot arbitrate it.
- SCRAM password-file psycopg empty-user message: reproduced on **both**
  fixed and main (`Password authentication failed for user ""` for a wrong
  password, `fe_sendauth: no password supplied` for an empty user). It is a
  pre-existing main behaviour / harness naming issue, not introduced here.
- `admin snapshot/add-node/remove-node` manual-mode messages are present as
  claimed (code review; not exercised over the repl listener).

## 6. Gates (all green)

On the server, final code, `~/bench/wt-review-limits-batch-srv/src`:

- `cargo fmt --check`: **RC 0**.
- `cargo clippy --all-features --all-targets -- -D warnings`: **RC 0**
  (`Finished dev profile in 36.84s`).
- Touched targets ×3 (`memlimit`, `set_validation`, `auth_hardening`,
  `vacuum_sql`, `depth_safety`, `pg_protocol`): **RC 0** each round,
  69 tests per round (4+2+12+39+1+11), 0 failures.
- Full suite once, suite slot 1: **`cargo test --all-features
  --no-fail-fast`, RC 0; 2306 passed, 0 failed, 25 ignored**. The known
  `select_stream` flakes all passed (`cancel_request_aborts_stalled_stream`,
  `stalled_stream_statement_timeout_frees_blocking_thread`,
  `many_stalled_streams_do_not_stall_writers`); server load during the run
  3.7–7.1, so no load flake was observed.

## 7. What I did not do / limitations

- SQLAlchemy, Django, DBeaver and pgAdmin were not installed; pgjdbc was
  tested direct only, not through the gateway. psycopg 2 was not available
  (only psycopg 3.3.10). tokio-postgres was covered only by the author's
  cargo tests, not a standalone program. I therefore cannot prove that no
  *other* standard client sends one of the 38 newly refused GUCs — this is
  why the SET finding is a conditional blocker rather than a proven one for
  every named client.
- I did not run the full suite on main (only targeted binaries); no need
  arose since fixed is green.
- 100k-row `executemany` and a 100k-row multi-row INSERT were not run (50k
  each was); the 10k refusal loop was sequential on one connection, not
  10k concurrent sessions.
- Raw SCRAM salt comparisons and the replication admin protocol were not
  independently re-probed (wire tests + code review only).
- All logs and probe outputs were kept under `~/bench/lb-*`, laptop logs
  under `~/bench/limits-*`; build targets, data dirs and probe binaries were
  deleted at the end (see final message for cleanup state).
