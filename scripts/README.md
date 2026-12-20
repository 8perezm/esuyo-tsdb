# scripts/

Maintained check harnesses, benchmarks, generators and chaos/soak drivers for
esuyo-tsdb. Most need a built server (`esuyo-server` / `esuyo-gateway`) and
run on a Linux host with the tools under `~/bench`; the `test_*.py` unit
tests are server-free. One line per entry in this directory:

- `JdbcCheck.java` — pgjdbc real-client check (metadata, prepared statements, batches, generated keys, CopyManager, savepoints). Run: compile with `javac -cp <pgjdbc.jar> -d classes scripts/JdbcCheck.java`, then run against a live server (see `check_clients.py`).
- `JdbcExtra.java` — pgjdbc extra check (DatabaseMetaData, fetchSize cursors). Run: compile and run like `JdbcCheck.java`.
- `README.md` — this file.
- `bars_bench.py` — Median-of-N warm timings for the daily-bars / VWAP benchmark queries. Run: `python3 scripts/bars_bench.py <port> <label> [n]` against a running server.
- `bars_float_exact.py` — Exact-arithmetic (rational) validation of the daily-bars fast path float results. Run: `python3 scripts/bars_float_exact.py <port>`.
- `chaos_cluster.py` — Cluster chaos harness: real server + replica + gateway processes, seeded ingest/fault phases through the gateway. Run: `python3 scripts/chaos_cluster.py --seed <n>`.
- `chaos_util.py` — Shared helpers for the chaos harnesses (binary lookup, free ports, process handling); imported by the chaos/soak scripts, no server needed to import.
- `check_clients.py` — Runs the full real-client check set (psql, psycopg, pgjdbc) directly and through the gateway. Run: `python3 scripts/check_clients.py [--direct|--gateway]`.
- `check_compress_sql.py` — Wire-level check of `COMPRESS TABLE` SQL in standalone and manual-replication modes. Run: `python3 scripts/check_compress_sql.py --mode <standalone|manual>`.
- `check_copy_out_bytes.py` — Real-client check of `COPY TO STDOUT` framing bytes and command tags (text/CSV/binary, zero and non-zero rows). Run: `python3 scripts/check_copy_out_bytes.py <port>`.
- `check_doc_examples.py` — Runs every SQL example from `README.md` and `docs/*.md` against a live server and fails on unannounced errors. Run: `python3 scripts/check_doc_examples.py --host 127.0.0.1 --port <port>`.
- `check_doc_examples_test.py` — Unit tests for `check_doc_examples.py` (no server). Run: `python3 scripts/check_doc_examples_test.py`.
- `check_grafana.py` — Checks the dashboard datasource query shapes (expanded time macros). Run: `python3 scripts/check_grafana.py [port]`.
- `check_pipeline.py` — psycopg3 pipeline-mode, transaction and aborted-state recovery check. Run: `python3 scripts/check_pipeline.py [port]`.
- `check_psql.sh` — psql end-to-end check: runs the psql fixture files under `tests/fixtures/psql16/` against a running server. Run: `bash scripts/check_psql.sh` (see header for env).
- `check_psycopg.py` — Real-client psycopg3 check (DDL, typed parameters, RETURNING, savepoints) against a running server. Run: `ESUYO_PASSWORD=... python3 scripts/check_psycopg.py [dsn]`.
- `combo_chaos.py` — Combined chaos + soak driver exercising the cluster, failover and soak surfaces in one run. Run: `python3 scripts/combo_chaos.py ...` (see header).
- `crash_features.py` — Deterministic crash-consistency models (pure functions) used by `crash_torture.py`; unit-tested by `test_crash_features.py`. Imported, not run directly.
- `crash_torture.py` — Crash-consistency torture harness over real server processes (standalone / manual replication / Raft). Run: `python3 scripts/crash_torture.py --mode standalone --seed 7 --cycles 6`.
- `delete_p99_bench.py` — INSERT latency (p50/p99/max) while a large DELETE runs. Run: `python3 scripts/delete_p99_bench.py ...` (see header).
- `delete_p99_bench.sh` — Reproducible build + measurement wrapper for `delete_p99_bench.py` on the Linux bench host. Run: `bash scripts/delete_p99_bench.sh <label>`.
- `delivery_bench.py` — Large-result delivery benchmark (stdlib only, synthetic table loaded via COPY). Run: `python3 scripts/delivery_bench.py ...` (see header).
- `doc_checks/` — Deterministic doc-claim checkers (CLI flags, cluster and ops claims vs the binaries; no server). Run: `python3 scripts/doc_checks/check_cli_claims.py` (and siblings).
- `failover_chaos.py` — Real-process cluster failover chaos under a mixed statement workload with seeded faults. Run: `python3 scripts/failover_chaos.py ...` (see header).
- `finance_accept/` — Finance acceptance suite: query catalogue with independent oracles, correctness and scale-timing phases. Run: `python3 scripts/finance_accept/run_acceptance.py ...` (see header).
- `fuzz_repl_gw.py` — Hostile-input fuzz driver for the replication and gateway ports (loopback only). Run: `python3 scripts/fuzz_repl_gw.py --iters 1500 --seed 1`.
- `fuzz_sql/` — Differential SQL fuzzer: seeded grammar-based campaigns against a reference server, with unit tests. Run: `python3 -m fuzz_sql.harness ...` with `PYTHONPATH=$PWD/scripts` (see `harness.py` header); tests: `python3 scripts/fuzz_sql/test_fuzz_sql.py`.
- `fuzz_wire.py` — Re-runnable hostile-input fuzz driver for the PostgreSQL-wire port (loopback only). Run: `ESUYO_BIN=<server> python3 scripts/fuzz_wire.py ...` (see header).
- `gateway_bench.py` — Gateway benchmarks with real processes (direct-to-leader vs through-gateway throughput). Run: `python3 scripts/gateway_bench.py ...` (see header).
- `gateway_failover_load.py` — Sustained psycopg load through the gateway during cluster failover. Run: `python3 scripts/gateway_failover_load.py --mode raft --duration 60 --clients 4`.
- `gen_tz_vectors.py` — Generates expected IANA transition vectors from `zoneinfo` (output consumed by the tz tests). Run: `python3 scripts/gen_tz_vectors.py > tests/tz_transitions.txt`.
- `gen_tzdata.py` — Generates `src/sql/tzdata.bin` (IANA transition tables) from the system zoneinfo database. Run: `python3 scripts/gen_tzdata.py`.
- `generate_pg_catalog.py` — Generates `src/sql/pg_catalog_schema.rs` from the catalog headers under `tests/fixtures/pg16_src/catalog/`. Run: `python3 scripts/generate_pg_catalog.py`.
- `ingest_throughput_bench.py` — Bulk-ingest throughput benchmark (COPY text/CSV/binary and multi-row INSERT) against a loopback server. Run: `python3 scripts/ingest_throughput_bench.py ...` (see header).
- `insert_path_bench.py` — Row-by-row ingest benchmark comparing five client shapes. Run: `python3 scripts/insert_path_bench.py ...` (see header).
- `keyed_insert_bench.py` — Keyed vs unkeyed single-row INSERT/upsert cost as tables grow. Run: `python3 scripts/keyed_insert_bench.py ...` (see header).
- `load_csv.py` — Loads a CSV (optionally `.gz`) into a running server with psycopg3 only, no silent value changes. Run: `python3 scripts/load_csv.py trades.csv --dsn ...` (see `docs/LOADING-CSV.md`).
- `perf_hunt.py` — Analytics query hunt over a large trades/quotes dataset; records cold/warm timings as JSONL. Run: `python3 scripts/perf_hunt.py --port <port> --repeat 5`.
- `perf_hunt_report.py` — Renders a before/after markdown table from two `perf_hunt.py` JSONL files. Run: `python3 scripts/perf_hunt_report.py before.jsonl after.jsonl > table.md`.
- `ph_gates.sh` — Build/check gate wrapper for the perf-hunt tree on the bench host. Run: `bash scripts/ph_gates.sh`.
- `ph_probe.py` — Syntax probe: seeds a tiny dataset and tries every `perf_hunt.py` query once. Run: `python3 scripts/ph_probe.py <server-binary>`.
- `ph_profile.sh` — Profiles one query against a running server pid with a timeout. Run: `bash scripts/ph_profile.sh <pid> <Qnn> <port> [timeout_s]`.
- `ph_run_all.sh` — Runs the full perf-hunt measurement sequence against a built tree. Run: `bash scripts/ph_run_all.sh <label> <port>`.
- `psycopg_tx_check.py` — psycopg3 autocommit-off transaction usage check end to end. Run: `python3 scripts/psycopg_tx_check.py [dsn]` (see header).
- `raft_chaos.py` — Real-process 3-node Raft chaos harness (plus gateway and nemesis proxy). Run: `python3 scripts/raft_chaos.py --seed <n>`.
- `raft_nemesis.py` — Asyncio TCP nemesis proxy used by the Raft chaos/soak harnesses to delay/drop/delay traffic per directed edge. Imported by `raft_chaos.py` / `failover_chaos.py`.
- `raft_soak.py` — Long-run mixed-load soak for a 3-node Raft cluster plus gateway. Run: `python3 scripts/raft_soak.py --minutes 65 ...` (see header).
- `real_client_gateway_check.py` — Runs the unchanged real-client scripts through the gateway against a 3-node cluster. Run: `python3 scripts/real_client_gateway_check.py [--raft]`.
- `real_clients/` — Real-client catalog/wire-type checks with actual client programs (asyncpg, psycopg, SQLAlchemy, pgjdbc). Run: `bash scripts/real_clients/run_checks.sh` (see its README for tool paths).
- `small_insert_bench.py` — Small-INSERT throughput matrix (standalone/Replication shapes) through the real wire protocol. Run: `python3 scripts/small_insert_bench.py ...` (see header).
- `soak_load.py` — Sustained mixed-load soak driver (single-node / manual replication companion). Run: `python3 scripts/soak_load.py ...` (see header).
- `sqldiff/` — Randomized differential SQL harness against an independent pure-Python reference (see its README). Run: `python3 -m sqldiff.harness --server <esuyo-server> --cases 2000 --out report.json` with `PYTHONPATH=$PWD/scripts`.
- `test_chaos_harness.py` — Server-free unit tests for `chaos_util.py`. Run: `python3 scripts/test_chaos_harness.py`.
- `test_combo_chaos.py` — Server-free unit tests for `combo_chaos.py` helpers. Run: `python3 scripts/test_combo_chaos.py`.
- `test_crash_features.py` — Server-free unit tests for `crash_features.py`. Run: `python3 scripts/test_crash_features.py`.
- `test_gateway_failover_load.py` — Server-free unit tests for `gateway_failover_load.py` helpers. Run: `python3 scripts/test_gateway_failover_load.py`.
- `test_load_csv.py` — Durable unit tests for `load_csv.py` (pure tests run without a server; DSN tests optional). Run: `python3 scripts/test_load_csv.py`.
- `test_raft_soak.py` — Server-free unit tests for `raft_soak.py` helpers. Run: `python3 scripts/test_raft_soak.py`.
- `wedge_perf.py` — Main-vs-branch throughput alternation bench for the standalone insert paths. Run: `python3 scripts/wedge_perf.py ...` (see header).
- `wedge_soak.py` — 3-node Raft cluster soak under sustained mixed load (watchdog/stall hunting companion to `raft_soak.py`). Run: `python3 scripts/wedge_soak.py ...` (see header).
- `wedge_timing.py` — Single-node INSERT/COPY throughput timing over >=5s windows. Run: `python3 scripts/wedge_timing.py ...` (see header).
- `write_perf_check.py` — Repeatable write-speed regression gate wrapping `small_insert_bench.py` RESULT lines. Run: `python3 scripts/write_perf_check.py ...` (see header).
