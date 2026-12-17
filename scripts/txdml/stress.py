#!/usr/bin/env python3
"""Concurrency stress + deterministic reference model for disk tx DML.

Checks:
  1. A second UPDATE writer waits for the first open transaction, then
     rechecks committed state; an INSERT-only transaction keeps flowing
     while the first writer holds its table lock.
  2. Parallel workers run random explicit transactions (UPDATE / DELETE /
     INSERT / savepoint rollback / COMMIT or ROLLBACK / shared-row
     increment).  Every worker owns disjoint row ids so the expected final
     state is deterministic; the shared row counts committed increments.
     A concurrent INSERT-only transaction thread keeps committing unique
     rows throughout.  The final table must match the reference model
     exactly and no statement may fail unexpectedly (serialization errors
     are retried by rolling the block back).

Run on the Linux benchmark host:
  PYTHONPATH=$HOME/bench/pyclient $HOME/bench/tools/venv/bin/python3 \
    scripts/txdml/stress.py --work-dir /tmp/txdml-stress
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import random
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import (  # noqa: E402
    ESUYO_BIN,
    deadline,
    exec_sql,
    norm_rows,
    start_esuyo,
)

TS = "'2026-12-11 10:00:00'::timestamp"
SHARED_ID = 1
OWN_BASE = 10
INSERT_BASE = 1_000_000
WORKER_INSERT_BASE = 100_000
RETRYABLE_SQLSTATES = {"40001", "40P01"}


def sql_lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def check_wait_and_insert_flow(port: int) -> int:
    """Return shared increments committed by the two-wait test."""
    import psycopg

    def conn():
        return psycopg.connect(
            host="127.0.0.1", port=port, user="esuyo", dbname="esuyo",
            autocommit=True, connect_timeout=5,
        )

    c0, c1, c2 = conn(), conn(), conn()
    try:
        c0.execute("DROP TABLE IF EXISTS flow")
        c0.execute(
            "CREATE TABLE flow (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)"
        )
        c0.execute(f"INSERT INTO flow VALUES (1, {TS}, 0)")
        c1.execute("BEGIN")
        c1.execute("UPDATE flow SET v = v + 1 WHERE id = 1")

        done = threading.Event()
        errs: list[BaseException] = []

        def waiter():
            try:
                c2.execute("BEGIN")
                c2.execute("UPDATE flow SET v = v + 1 WHERE id = 1")
                c2.execute("COMMIT")
            except BaseException as exc:  # noqa: BLE001
                errs.append(exc)
            finally:
                done.set()

        t = threading.Thread(target=waiter, daemon=True)
        t.start()
        if done.wait(0.4):
            raise AssertionError("second UPDATE writer did not wait")
        # INSERT-only transaction must complete while c1 holds the table
        # UPDATE lock.
        c3 = conn()
        try:
            t0 = time.time()
            with deadline(5.0, "insert-only flow while UPDATE open"):
                c3.execute("BEGIN")
                c3.execute(f"INSERT INTO flow VALUES (2, {TS}, 7)")
                c3.execute("COMMIT")
            insert_latency = time.time() - t0
        finally:
            c3.close()
        if done.is_set():
            raise AssertionError("second writer finished before first commit")
        c1.execute("COMMIT")
        t.join(timeout=10)
        if t.is_alive() or errs:
            raise AssertionError(f"waiting writer failed: {errs!r}")
        rows = norm_rows(exec_sql(c1, "SELECT id, v FROM flow ORDER BY id")[0])
        if rows != [(1, 2), (2, 7)]:
            raise AssertionError(f"wait/recheck final flow rows: {rows!r}")
        print(
            f"PASS: second writer waited, INSERT-only tx flowed "
            f"({insert_latency * 1000:.1f} ms)",
            flush=True,
        )
        return 2
    finally:
        for c in (c0, c1, c2):
            try:
                c.close()
            except Exception:
                pass


def simulate_op(state: dict[int, tuple[int, int]], op: dict) -> None:
    kind = op["op"]
    if kind == "update_plus":
        rid, d = op["id"], op["d"]
        if rid in state:
            k, v = state[rid]
            state[rid] = (k, v + d)
    elif kind == "update_set":
        rid, k, v = op["id"], op["k"], op["v"]
        if rid in state:
            state[rid] = (k, v)
    elif kind == "delete":
        state.pop(op["id"], None)
    elif kind == "insert":
        state[op["id"]] = (op["k"], op["v"])


def build_tx(
    rng: random.Random,
    wid: int,
    tx_no: int,
    next_ins: list[int],
    own_present: bool,
) -> dict:
    own_id = OWN_BASE + wid
    ops: list[dict] = []
    # 1. Optionally insert a new row and then mutate/delete the staged row.
    if rng.random() < 0.6:
        ins_id = next_ins[0]
        next_ins[0] += 1
        k = rng.randint(1, 5)
        v = rng.randint(-50, 50)
        ops.append({"op": "insert", "id": ins_id, "k": k, "v": v})
        if rng.random() < 0.5:
            ops.append({"op": "update_plus", "id": ins_id, "d": rng.randint(1, 9)})
        elif rng.random() < 0.4:
            ops.append({"op": "delete", "id": ins_id})
    # 2. Mutate a worker-owned row (or re-insert it if deleted).
    choice = rng.randrange(4)
    if choice == 0:
        ops.append({"op": "update_plus", "id": own_id, "d": rng.randint(-20, 20)})
    elif choice == 1:
        ops.append(
            {
                "op": "update_set",
                "id": own_id,
                "k": rng.randint(1, 9),
                "v": rng.randint(-100, 100),
            }
        )
    elif choice == 2:
        ops.append({"op": "delete", "id": own_id})
    elif not own_present:
        ops.append(
            {
                "op": "insert",
                "id": own_id,
                "k": rng.randint(1, 9),
                "v": rng.randint(-100, 100),
            }
        )
    else:
        ops.append({"op": "update_plus", "id": own_id, "d": rng.randint(-20, 20)})
    # 3. Optional savepoint with a mutation that is rolled back.
    if rng.random() < 0.35:
        ops.append({"op": "savepoint", "name": f"sp{tx_no}"})
        ops.append({"op": "update_plus", "id": own_id, "d": 999})
        ops.append({"op": "rollback_to", "name": f"sp{tx_no}"})
        ops.append({"op": "release", "name": f"sp{tx_no}"})
    # 4. Every transaction increments the shared row to force table-lock
    # serialization across workers.
    ops.append({"op": "shared_inc"})
    return {
        "ops": ops,
        "commit": rng.random() < 0.8,
        "sleep": rng.choice([0.0, 0.0, 0.01, 0.02]),
        "own_id": own_id,
    }


def op_sql(op: dict) -> str:
    kind = op["op"]
    if kind == "update_plus":
        return f"UPDATE acct SET v = v + {op['d']} WHERE id = {op['id']}"
    if kind == "update_set":
        return (
            f"UPDATE acct SET k = {op['k']}, v = {op['v']} "
            f"WHERE id = {op['id']}"
        )
    if kind == "delete":
        return f"DELETE FROM acct WHERE id = {op['id']}"
    if kind == "insert":
        return (
            f"INSERT INTO acct VALUES ({op['id']}, {TS}, {op['k']}, {op['v']})"
        )
    if kind == "savepoint":
        return f"SAVEPOINT {op['name']}"
    if kind == "rollback_to":
        return f"ROLLBACK TO SAVEPOINT {op['name']}"
    if kind == "release":
        return f"RELEASE SAVEPOINT {op['name']}"
    if kind == "shared_inc":
        return f"UPDATE acct SET v = v + 1 WHERE id = {SHARED_ID}"
    raise ValueError(op)


def run_worker(
    port: int,
    wid: int,
    tx_count: int,
    seed: int,
    barrier: threading.Barrier,
    results: list,
    stop_insert: threading.Event,
) -> None:
    import psycopg

    rng = random.Random(seed * 1_000_003 + wid)
    conn = psycopg.connect(
        host="127.0.0.1", port=port, user="esuyo", dbname="esuyo",
        autocommit=True, connect_timeout=5,
    )
    own_id = OWN_BASE + wid
    # Worker-owned model rows only.
    model: dict[int, tuple[int, int]] = {own_id: (wid + 1, 100 + wid)}
    next_ins = [WORKER_INSERT_BASE + wid * 10_000]
    committed_shared = 0
    retries = 0
    failures: list[str] = []
    try:
        barrier.wait(timeout=30)
        for tx_no in range(tx_count):
            tx = build_tx(rng, wid, tx_no, next_ins, own_id in model)
            # Expected model for this tx if it commits.
            tx_model = copy.deepcopy(model)
            saved: dict[str, dict[int, tuple[int, int]]] = {}
            shared_delta = 0
            for op in tx["ops"]:
                if op["op"] == "savepoint":
                    saved[op["name"]] = copy.deepcopy(tx_model)
                elif op["op"] == "rollback_to":
                    tx_model = copy.deepcopy(saved[op["name"]])
                elif op["op"] == "shared_inc":
                    shared_delta += 1
                else:
                    simulate_op(tx_model, op)
            attempt = 0
            while True:
                attempt += 1
                try:
                    conn.execute("BEGIN")
                    for op in tx["ops"]:
                        conn.execute(op_sql(op))
                    if tx["sleep"]:
                        time.sleep(tx["sleep"])
                    if tx["commit"]:
                        conn.execute("COMMIT")
                        model = tx_model
                        committed_shared += shared_delta
                    else:
                        conn.execute("ROLLBACK")
                    break
                except Exception as exc:  # noqa: BLE001
                    sqlstate = getattr(exc, "sqlstate", None)
                    try:
                        conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    if sqlstate in RETRYABLE_SQLSTATES and attempt < 20:
                        retries += 1
                        continue
                    failures.append(f"tx {tx_no} attempt {attempt}: {sqlstate} {exc}")
                    break
            if failures:
                break
    except BaseException as exc:  # noqa: BLE001
        failures.append(f"worker {wid}: {exc!r}")
    finally:
        results[wid] = {
            "model": model,
            "committed_shared": committed_shared,
            "retries": retries,
            "failures": failures,
        }
        conn.close()


def run_insert_thread(
    port: int,
    stop: threading.Event,
    results: dict,
) -> None:
    import psycopg

    conn = psycopg.connect(
        host="127.0.0.1", port=port, user="esuyo", dbname="esuyo",
        autocommit=True, connect_timeout=5,
    )
    inserted: dict[int, int] = {}
    max_latency = 0.0
    errors: list[str] = []
    seq = 0
    try:
        while not stop.is_set() or seq < 20:
            seq += 1
            rid = INSERT_BASE + seq
            k = seq % 7
            v = 1000 + seq
            t0 = time.time()
            try:
                conn.execute("BEGIN")
                conn.execute(
                    f"INSERT INTO acct VALUES ({rid}, {TS}, {k}, {v})"
                )
                conn.execute("COMMIT")
                inserted[rid] = (k, v)
                max_latency = max(max_latency, time.time() - t0)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"insert-only id {rid}: {exc!r}")
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
                break
            time.sleep(0.003)
    finally:
        results["inserted"] = inserted
        results["max_latency"] = max_latency
        results["errors"] = errors
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--tx-per-worker", type=int, default=30)
    ap.add_argument("--seed", type=int, default=20261216)
    ap.add_argument("--work-dir", type=Path, default=Path("/tmp/txdml-stress"))
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args()

    run_dir = args.work_dir / f"run-{os.getpid()}-{int(time.time())}"
    run_dir.mkdir(parents=True, exist_ok=True)
    srv = start_esuyo(run_dir / "es")
    started = time.time()
    try:
        check_wait_and_insert_flow(srv.port)

        import psycopg

        setup = psycopg.connect(
            host="127.0.0.1", port=srv.port, user="esuyo", dbname="esuyo",
            autocommit=True, connect_timeout=5,
        )
        setup.execute("DROP TABLE IF EXISTS acct")
        setup.execute(
            "CREATE TABLE acct (id BIGINT PRIMARY KEY, ts TIMESTAMP, "
            "k BIGINT, v BIGINT)"
        )
        seed_vals = [f"({SHARED_ID}, {TS}, 0, 0)"]
        for wid in range(args.workers):
            seed_vals.append(
                f"({OWN_BASE + wid}, {TS}, {wid + 1}, {100 + wid})"
            )
        setup.execute("INSERT INTO acct VALUES " + ", ".join(seed_vals))

        results: list = [None] * args.workers
        barrier = threading.Barrier(args.workers + 1)
        stop_insert = threading.Event()
        ins_result: dict = {}
        ins_thread = threading.Thread(
            target=run_insert_thread, args=(srv.port, stop_insert, ins_result),
            daemon=True,
        )
        ins_thread.start()
        threads = []
        for wid in range(args.workers):
            t = threading.Thread(
                target=run_worker,
                args=(
                    srv.port, wid, args.tx_per_worker, args.seed,
                    barrier, results, stop_insert,
                ),
                daemon=True,
            )
            t.start()
            threads.append(t)
        barrier.wait(timeout=30)
        # Wait for all workers with a generous overall deadline.
        for t in threads:
            t.join(timeout=180)
            if t.is_alive():
                stop_insert.set()
                raise AssertionError("stress worker did not finish in 180s")
        stop_insert.set()
        ins_thread.join(timeout=30)
        if ins_thread.is_alive():
            raise AssertionError("insert-only thread did not finish")

        failures = []
        expected: dict[int, tuple[int, int]] = {}
        total_shared = 0
        total_retries = 0
        for wid, r in enumerate(results):
            if r is None:
                failures.append(f"worker {wid} did not record a result")
                continue
            failures.extend(r["failures"])
            total_shared += r["committed_shared"]
            total_retries += r["retries"]
            for rid, row in r["model"].items():
                if rid in expected:
                    failures.append(f"duplicate expected id {rid}")
                expected[rid] = row
        expected[SHARED_ID] = (0, total_shared)
        if ins_result.get("errors"):
            failures.extend(ins_result["errors"])
        for rid, kv in ins_result.get("inserted", {}).items():
            expected[rid] = kv

        actual_rows = exec_sql(
            setup, "SELECT id, k, v FROM acct ORDER BY id", 30
        )[0]
        actual = {int(r[0]): (int(r[1]), int(r[2])) for r in actual_rows}
        if actual != expected:
            missing = {k: expected[k] for k in set(expected) - set(actual)}
            extra = {k: actual[k] for k in set(actual) - set(expected)}
            diff = {
                k: (expected[k], actual[k])
                for k in set(expected) & set(actual)
                if expected[k] != actual[k]
            }
            failures.append(
                f"model mismatch: missing={missing} extra={extra} diff={diff}"
            )
        if failures:
            print("FAIL:", failures[:10], flush=True)
            return 1
        report = {
            "status": "passed",
            "workers": args.workers,
            "tx_per_worker": args.tx_per_worker,
            "committed_shared_increments": total_shared,
            "retries": total_retries,
            "insert_only_committed": len(ins_result.get("inserted", {})),
            "insert_only_max_latency_ms": round(
                ins_result.get("max_latency", 0.0) * 1000, 2
            ),
            "elapsed_sec": round(time.time() - started, 2),
            "final_rows": len(actual),
        }
        print(
            f"PASS: concurrency stress model matched ({len(actual)} rows, "
            f"{total_shared} shared increments, {total_retries} retries, "
            f"{report['insert_only_committed']} insert-only tx, "
            f"max insert latency {report['insert_only_max_latency_ms']} ms)",
            flush=True,
        )
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(report, indent=2))
        return 0
    finally:
        srv.stop()


if __name__ == "__main__":
    raise SystemExit(main())
