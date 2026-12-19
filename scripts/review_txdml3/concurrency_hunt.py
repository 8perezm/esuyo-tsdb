#!/usr/bin/env python3
"""Focused concurrency hunt for staged UPDATE/DELETE/TRUNCATE (review-txdml3).

16 client threads x 20 iterations, each running a mixed explicit transaction
against a shared keyed table. We do not assert an exact final state (concurrent
delete/update legitimately races); we assert:
  - the server survives and stays queryable,
  - `admin verify-data` returns rc 0 (no WAL/state corruption),
  - no staged journal (.tx/txdml-*) is left behind,
  - every error is one of the expected concurrency/shape codes.

Usage (server):
  PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts \
  TXDML_ESUYO_BIN=<esuyo-server> python3 scripts/review_txdml3/concurrency_hunt.py \
    --port 21617 --host 127.0.0.1 --clients 16 --iters 20 \
    --data ~/bench/wt-review-txdml2-srv/concurrency-hunt \
    --out results/concurrency_hunt.json
"""
from __future__ import annotations

import argparse
import collections
import json
import random
import shutil
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from txdml.common import start_esuyo, exec_sql, ESUYO_BIN  # noqa: E402

EXPECTED = {"40001", "23505", "25P02", "53200", "0A000", "42804"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=21617)
    ap.add_argument("--clients", type=int, default=16)
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--seed", type=int, default=271828)
    ap.add_argument("--data", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    data = Path(a.data).expanduser()
    if data.exists():
        shutil.rmtree(data)
    es = start_esuyo(data, a.port, ready_timeout=90)
    errors = collections.Counter()
    first_errors = []
    commits = [0]
    rollbacks = [0]
    lock = threading.Lock()
    rng_master = random.Random(a.seed)
    seeds = [rng_master.randrange(1 << 30) for _ in range(a.clients)]
    barrier = threading.Barrier(a.clients)

    def sql(c, statement):
        # exec_sql() uses signal.alarm, which is unavailable off the main
        # thread; issue statements directly (outer `timeout` bounds the run).
        cur = c.execute(statement)
        if cur.description is None:
            return None
        return cur.fetchall()

    def worker(idx: int) -> None:
        rng = random.Random(seeds[idx])
        try:
            c = es.connect(autocommit=True)
            barrier.wait(timeout=60)
            for _ in range(a.iters):
                op = rng.randrange(4)
                commit = rng.random() < 0.8
                try:
                    sql(c, "BEGIN")
                    if op == 0:
                        sql(c, "UPDATE hunt SET v = v + 1 WHERE g = %d" % rng.randrange(10))
                    elif op == 1:
                        sql(c, "DELETE FROM hunt WHERE id = %d" % rng.randrange(1, 501))
                    elif op == 2:
                        sql(c, "UPDATE hunt SET v = v + 2 WHERE id IN (%d,%d,%d)" %
                            (rng.randrange(1, 501), rng.randrange(1, 501), rng.randrange(1, 501)))
                    else:
                        sql(c, "TRUNCATE TABLE hunt")
                        sql(c, "INSERT INTO hunt SELECT i, 0, 0 FROM generate_series(1,500) i")
                    sql(c, "COMMIT" if commit else "ROLLBACK")
                    with lock:
                        (commits if commit else rollbacks)[0] += 1
                except Exception as exc:  # noqa: BLE001
                    code = getattr(exc, "sqlstate", type(exc).__name__)
                    with lock:
                        errors[str(code)] += 1
                        if len(first_errors) < 5:
                            first_errors.append(repr(exc))
                    try:
                        sql(c, "ROLLBACK")
                    except Exception:
                        pass
            c.close()
        except Exception as exc:  # noqa: BLE001
            with lock:
                errors["WORKER:" + type(exc).__name__] += 1

    setup = es.connect(autocommit=True)
    exec_sql(setup, "CREATE TABLE hunt (id BIGINT PRIMARY KEY, v BIGINT, g BIGINT)", 30)
    for base in range(0, 500, 50):
        vals = ",".join("(%d,0,%d)" % (i, i % 10) for i in range(base + 1, base + 51))
        exec_sql(setup, "INSERT INTO hunt VALUES " + vals, 60)
    setup.close()

    t0 = time.time()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(a.clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=300)
    alive = all(t.is_alive() is False for t in threads)

    check = es.connect(autocommit=True)
    tail = exec_sql(check, "SELECT COUNT(*) FROM hunt", 60)
    check.close()
    import subprocess
    v = subprocess.run([str(ESUYO_BIN), "admin", "verify-data", str(data / "esuyo-data")],
                       capture_output=True, text=True, timeout=120)
    leftover = list((data / "esuyo-data" / ".tx").glob("txdml-*")) if (data / "esuyo-data" / ".tx").exists() else []
    unexpected = {k: n for k, n in errors.items() if k not in EXPECTED and not k.startswith("WORKER:")}
    report = {"seed": a.seed, "clients": a.clients, "iters": a.iters,
              "elapsed_s": round(time.time() - t0, 2), "threads_finished": alive,
              "commits": commits[0], "rollbacks": rollbacks[0],
              "errors": dict(errors), "unexpected_errors": unexpected,
              "first_errors": first_errors,
              "final_rowcount": tail[0][0] if tail and tail[0] else None,
              "verify_data_rc": v.returncode, "verify_data_tail": (v.stdout + v.stderr)[-300:],
              "leftover_journals": len(leftover)}
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    es.stop()


if __name__ == "__main__":
    main()
