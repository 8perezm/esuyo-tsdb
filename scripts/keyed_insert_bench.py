#!/usr/bin/env python3
"""Keyed vs unkeyed single-row INSERT / upsert cost vs table size.

Spawns one real ``esuyo-server`` process (loopback, trust auth) in
``--mode memory`` (``--data-dir :memory:``, diagnostic) or
``--mode disk`` (temp data dir, default WAL). For each table size
it preloads a keyed table (``id LONG PRIMARY KEY``) and an unkeyed
table with the same shape, then times:

* ``keyed_insert``   -- single-row INSERT of a fresh key
* ``keyed_upsert``   -- single-row INSERT ... ON CONFLICT DO UPDATE
                        against an existing key
* ``unkeyed_insert`` -- single-row INSERT into the unkeyed table

Expectation after the in-memory PK index: keyed_insert/keyed_upsert
per-row cost is flat in table size (batch-size only); before the
index each statement scanned every live key, so cost grew linearly.
Unkeyed insert must be unchanged (flat) in both builds.

Usage (Linux bench host):
    PYTHONPATH=~/bench/pyclient python3 scripts/keyed_insert_bench.py \
        --bin ~/bench/wt-sql-keyed/target/debug/esuyo-server \
        --work-dir ~/bench/wt-sql-keyed/bench-keyed \
        --mode memory --label before
"""

import argparse
import os
import shutil
import subprocess
import sys
import time

PRELOAD_BATCH = 5000


def connect(port):
    import psycopg

    return psycopg.connect(
        "host=127.0.0.1 port={} user=esuyo dbname=esuyo connect_timeout=5".format(port),
        autocommit=True,
    )


def wait_pg(port, proc, timeout_s=60.0):
    deadline = time.time() + timeout_s
    last_exc = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("server exited rc={}".format(proc.returncode))
        try:
            c = connect(port)
            try:
                c.execute("SELECT 1").fetchone()
            finally:
                c.close()
            return
        except Exception as e:  # server not up yet
            last_exc = e
            time.sleep(0.1)
    raise RuntimeError("server did not come up: {}".format(last_exc))


def timed_count(size):
    if size <= 1000:
        return 200
    if size <= 100000:
        return 100
    return 30


def preload(cur, table, n):
    base = 0
    while base < n:
        rows = min(PRELOAD_BATCH, n - base)
        vals = ",".join("({},{})".format(base + i, base + i) for i in range(rows))
        cur.execute("INSERT INTO {} VALUES {}".format(table, vals))
        base += rows


def time_loop(fn, count):
    t0 = time.perf_counter()
    for i in range(count):
        fn(i)
    dt = time.perf_counter() - t0
    return dt / count * 1000.0  # ms per statement


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--work-dir", required=True)
    ap.add_argument("--port", type=int, default=28741)
    ap.add_argument("--mode", choices=["memory", "disk"], default="memory")
    ap.add_argument("--label", default="run")
    ap.add_argument("--sizes", default="1000,100000,1000000")
    args = ap.parse_args()

    os.makedirs(args.work_dir, exist_ok=True)
    log_path = os.path.join(args.work_dir, "server-{}.log".format(args.label))
    data_dir = ":memory:" if args.mode == "memory" else os.path.join(
        args.work_dir, "data-{}".format(args.label)
    )
    if args.mode == "disk" and os.path.isdir(data_dir):
        shutil.rmtree(data_dir)
    log = open(log_path, "ab")
    proc = subprocess.Popen(
        [
            args.bin,
            "--data-dir",
            data_dir,
            "--listen",
            "127.0.0.1:{}".format(args.port),
            "--auth",
            "trust",
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    try:
        wait_pg(args.port, proc)
        conn = connect(args.port)
        cur = conn.cursor()
        for size in [int(s) for s in args.sizes.split(",")]:
            count = timed_count(size)
            for tname, ddl in [
                ("k", "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)"),
                ("u", "CREATE TABLE u (id LONG, v LONG)"),
            ]:
                cur.execute("DROP TABLE IF EXISTS {}".format(tname))
                cur.execute(ddl)
                t0 = time.perf_counter()
                preload(cur, tname, size)
                preload_s = time.perf_counter() - t0

                def keyed_insert(i, base=size):
                    cur.execute("INSERT INTO k VALUES ({},{})".format(base + i, i))

                def keyed_upsert(i):
                    cur.execute(
                        "INSERT INTO k VALUES ({},{}) "
                        "ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v".format(i % size, 1000000 + i)
                    )

                def unkeyed_insert(i, base=size):
                    cur.execute("INSERT INTO u VALUES ({},{})".format(base + i, i))

                measured = {}
                if tname == "k":
                    measured["keyed_insert"] = time_loop(keyed_insert, count)
                    measured["keyed_upsert"] = time_loop(keyed_upsert, count)
                else:
                    measured["unkeyed_insert"] = time_loop(unkeyed_insert, count)
                for metric, ms in measured.items():
                    print(
                        "RESULT label={} mode={} size={} metric={} ms_per_stmt={:.3f} count={} preload_s={:.2f}".format(
                            args.label, args.mode, size, metric, ms, count, preload_s
                        ),
                        flush=True,
                    )
        conn.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
