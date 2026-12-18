# Independent re-review — fix/limits-batch round 2

Reviewer: Hy4 (`hy4-flash`). Worktree `review-limits-batch2`
(`review/limits-batch2` = `fix/limits-batch`, merged with current `main`).
Started 2026-12-17 04:06 UTC. Leader commits; this document and
`scripts/review_limits8/` are the only files I changed.

**Verdict: GO.** Round 1's conditional NO-GO blocker (SET allowlist) is fixed:
an independent 457-case matrix and a second exhaustive sweep over all 201
oracle GUCs found **zero** names that PostgreSQL 18.7 accepts and round 2
refuses with `42704`. The newly charged bound-parameter payload and the
`flush_deferred` `LimitOverride` install both behave correctly under a
deliberate breakage campaign (text/bytea/array/NULL, limit 0, two concurrent
sessions, errors, COPY, explicit transactions, 10k alternating statements):
no false refusals at defaults and no leak. No speed regression beyond the
3% median trigger. All gates green.

## 0. Method / machines

- Server `miguel@192.168.5.40`: release probes + all gates + full suite.
  `CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`, every cargo under
  `flock -s -w 3600 ~/bench/bench.lock`, test executables deleted after every
  run, disk 68 GB free throughout (well above the 22 GB floor), load 2.15 at
  gate start.
- Laptop `agent@192.168.5.56`: release binaries and timing only, target
  `/dev/shm/limits-review-target` (21 GB free), `~/bench/run/quiet` for every
  measurement; `pgrep -f bench/run/quiet` checked before every run; load
  0.37–1.01 at the start of each run (all < 2), recorded below.
- Binaries: round 2 `bd5fca1f…`, main `70c2093b…` (identical SHA256 on laptop
  and server; main equals round 1's main binary). Main source is the
  round-1 reverse-patched tree (`~/bench/wt-review-limits-batch-main-src`),
  verified free of `accepted_set_name` / `PG_USER_SETTABLE_NAMES` /
  `fast_param_payload_bytes`.
- PostgreSQL 18.7 oracle: `~/bench/tools/pgserver`, locale C, port 21710.
  esuyo round 2 port 21700, main 21701, both trust auth, `--repl-listen off`.

## 1. SET validation — round-1 blocker resolved

- 457-case matrix (`set_matrix.py`, 76 names × 6 forms + 13 special forms)
  against round 2, main and PG 18.7 (`~/bench/lb8-set-{r2,main,pg}.jsonl`):
  **0 names where PG accepts `SET name=value` and round 2 returns 42704**.
  All 38 round-1 GUC gaps (`work_mem`, `jit`, `enable_*`, `synchronous_commit`,
  …) and `SET NAMES` / `SET ROLE` / `SET SESSION AUTHORIZATION` now succeed
  on round 2. `session_authorization`, `role`, `authorization` also accepted.
- Independent oracle regeneration (`pg_settings_dump.py`, `diff_settings.py`):
  `pg_settings WHERE context IN ('user','superuser')` returned **201 names**;
  `tests/pg_user_settable.txt` has **201 names**; the two sets are **identical**
  (no additions/removals; `TimeZone`, `search_path`, `transaction_*` and
  `default_transaction_*` are present; `role`/`session_authorization` are not
  GUCs in that view and are covered by the dedicated `matches!` arm, which I
  verified accepts them).
- Exhaustive sweep (`set_oracle_all.py` / `analyze_oracle.py`): all 201 oracle
  names × {`SET … TO DEFAULT`, `SET … = sample`} plus 15 special forms on
  each server: **0 blockers**. Specials all OK on round 2: `RESET ALL`,
  bare `RESET`, `RESET work_mem`, quoted `"DateStyle"`/`"client_encoding"`,
  `SET TIME ZONE`, `SET SESSION CHARACTERISTICS`, `SET NAMES/ROLE/SESSION
  AUTHORIZATION`. `SET LOCAL` of an unknown name gives 42704 (before the
  out-of-transaction warning, as PG does); quoted and mixed-case names work.
- Intended refusals preserved: `esuyo_repl_insecure_loopback`, unknown
  `esuyo_*`, `nosuchparam_xyz`, `date_style`. `force_parallel_mode` is refused
  on round 2 **and PG 18.7** (removed from PG in 18); main still accepts it —
  round 2 is more PG-accurate, not less compatible.
- Real clients (`real_clients.sh`, `startup_probe8.py`): psql `SET TIME ZONE`,
  `SET NAMES`, `SET ROLE`, `SET SESSION AUTHORIZATION`, `work_mem`,
  `synchronous_commit`, `client_encoding` all `SET` on round 2 and main;
  psycopg 3 checks all PASS and pipeline `FAILURES= 0` on both; pgjdbc 42.7.4
  has the same single pre-existing failure on both. `options=-c`
  (including `-c nosuchparam_xyz=1`) connects on round 2 and main as on
  round 1; `PREPARE`/`EXECUTE` → `0A000` and `set_config()` → `0A000`,
  `ALTER ROLE … SET` → `42601` are pre-existing on main (identical).

## 2. Bound-parameter charge and `flush_deferred` override — no breakage found

`bound_leak_probe.py` against round 2 (full log `lb8-bound-r2.txt`):

- **False refusals at default limits:** `executemany` 100k single rows OK
  (0.68 s), 50k × 20 multi-row OK (0.20 s), COPY 5M OK (7.64 s).
- **Charge at 1 MiB:** a single Bind of 20k × 3 × 120-byte text → `53200`
  (estimate 8,180,000 B), `executemany` 20k → `53200` (3,350,528 B), 20k ×
  120-byte bytea-as-hex → `53200` (10,620,000 B), 20k × ~120 B arrays →
  `53200` (8,400,000 B), even 20k × 3 NULLs → `53200` (5,760,000 B, per-cell
  overhead). All variants are represented as `Value::Text`/cells in this
  engine, so none escapes the charge. `SET …=0` → the same Bind succeeds
  (20k rows, 0.14 s).
- **No cross-session leak:** session A at 1 MiB refused 20k-row literal INSERT
  on all 3 rounds; session B at 0 admitted the same INSERT each round; SHOW
  values remained 1048576 / 0.
- **No leak after error/COPY/other SQL:** after a refusal a small INSERT and a
  SELECT succeed (0.00 s); a COPY then small INSERT succeeds; the big INSERT
  is still correctly refused (override stays installed *within* the session,
  as intended). A fresh connection shows the default 4294967296 and admits
  the big INSERT — no inherited override.
- **Stress:** 5,000 alternating-limit statements on one connection → 0
  unexpected admits (40.9 s), final big INSERT still refused; 50 connections
  × 100 alternations → 0 unexpected admits (26.1 s).
- **Explicit transaction** (`explicit_tx_probe.py`, the sequential fallback
  path at `src/pg/mod.rs:7800`): big Bind refused `53200`; after ROLLBACK a
  small INSERT succeeds and the big INSERT is still refused; SHOW stays
  1048576. (The intermediate `25P02` is normal PG transaction-abort
  behaviour.)

## 3. Speed — laptop, `~/bench/run/quiet`, 5 F/M alternations

F = round 2 (`bd5fca1f`), M = main (`70c2093b`), release vs release. Each
run's `load_start` was < 2 (0.37–1.01). Full numbers in `~/bench/lb8-timing.txt`.

| Workload | F mean | M mean | mean Δ | F median | M median | median Δ |
|---|---:|---:|---:|---:|---:|---:|
| single-row autocommit INSERT 100k | 6.721 s | 6.727 s | −0.1% | 6.644 s | 6.655 s | −0.2% |
| multi-row INSERT 50k × 20 | 0.171 s | 0.173 s | −1.2% | 0.171 s | 0.171 s | 0.0% |
| executemany 50k | 0.500 s | 0.522 s | −4.2% | 0.498 s | 0.531 s | −6.2% |
| COPY 5M | 2.077 s | 2.045 s | +1.6% | 2.076 s | 2.039 s | +1.8% |

No workload exceeds the +3% median trigger. Note the executemany direction is
the *opposite* of the author's round-2 report (+3.8% raw avg): in my 5
alternations round 2 is consistently slightly faster, and main's 0.513–0.534 s
runs are the noisy ones (the author also flagged these 0.5 s runs as noisy).
I therefore do not reproduce a `fast_param_payload_bytes` slowdown; if
anything the extra pass over parameter headers is lost in the noise of this
workload. No diagnosis of a regression is warranted.

## 4. Gates — all green (server, final code)

- `cargo fmt --check`: **RC 0**.
- `cargo clippy --all-features --all-targets -- -D warnings`: **RC 0**
  (`Finished dev profile in 42.20s`).
- Touched targets ×3 (`memlimit`, `set_validation`, `auth_hardening`,
  `depth_safety`, `pg_protocol`): **RC 0** every round; 4+2+13+39+2 = 60 tests
  per round, 0 failures (note: round 1 counted 69 including `vacuum_sql`,
  which is not among round 2's assigned touched targets; excluded here).
- Full suite once, suite slot: see section 5.

## 5. Full suite (server, suite slot 2)

`cargo test --all-features --no-fail-fast`: **RC 0; 192 test binaries,
2309 passed, 0 failed, 25 ignored.** Load 3.51 at start; disk 68 GB before /
67 GB after; test executables deleted immediately after the run (0 remain).
This matches the author's 2309/0 claim.

## 6. What I did not do / limitations

- Did not install SQLAlchemy/Django/DBeaver/pgAdmin; pgjdbc was exercised
  direct only. The 201-name GUC set and the SET syntaxes were verified with
  psql/psycopg/JDBC/raw SQL, so the "any standard client sends a refused name"
  condition is well covered but not exhaustive over every GUI client.
- Did not run the full suite on main (not needed; round 2 is green).
- Did not re-run the raw SCRAM salt or replication-admin probes (round-1 wire
  tests + code review stand); no changes there in round 2.
- No 100k-row multi-row or 1M-row executemany (100k single-row executemany,
  50k × 20 multi-row and 5M COPY were run).
- All probe logs under `~/bench/lb8-*`; build/data dirs and executables
  deleted at the end (see final message for cleanup state).
