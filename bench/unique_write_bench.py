#!/usr/bin/env python3
"""UNIQUE-index write-path bench (Part B).

Usage (on bench laptop):
  PYTHONPATH=~/bench/pyclient python3 bench/unique_write_bench.py \
      --bin <esuyo-server> --work <dir> --label before [--rows 5000000]

Spawns its own server on a fresh data dir under --work, measures:
  * COPY 5M rows into plain table vs UNIQUE-indexed table (index on empty table)
  * single-row INSERT throughput (fresh keys) with/without index
  * single duplicate-probe latency (5 probes, min/median)
  * COPY with an in-file duplicate must fail and land 0 rows (correctness spot-check)
Prints one JSON object per measurement.
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import time

import psycopg


def wait_port(port, proc, tries=60):
    import socket
    for _ in range(tries):
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early rc={proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(1)
    raise RuntimeError("server did not listen")


def timeit(fn):
    t = time.perf_counter()
    r = fn()
    return time.perf_counter() - t, r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--label", default="run")
    ap.add_argument("--rows", type=int, default=5_000_000)
    ap.add_argument("--inserts", type=int, default=200,
                    help="single-row INSERT statements per case")
    ap.add_argument("--port", type=int, default=28731)
    a = ap.parse_args()

    os.makedirs(a.work, exist_ok=True)
    data = os.path.join(a.work, f"data-{a.label}")
    csv_path = os.path.join(a.work, "rows.csv")
    dup_csv = os.path.join(a.work, "rows_dup.csv")
    n = a.rows
    if not os.path.exists(csv_path):
        with open(csv_path, "w") as f:
            for i in range(n):
                f.write(f"{i},{i}.5\n")
    if not os.path.exists(dup_csv):
        with open(dup_csv, "w") as f:
            for i in range(200_000):
                f.write(f"{i},{i}.5\n")
            f.write("199999,1.5\n")  # duplicate of last key

    proc = subprocess.Popen(
        [a.bin, "--data-dir", data, "--auth", "trust",
         "--listen", f"127.0.0.1:{a.port}"],
        stdout=open(os.path.join(a.work, f"srv-{a.label}.log"), "w"),
        stderr=subprocess.STDOUT,
    )
    try:
        wait_port(a.port, proc)
        conn = psycopg.connect(
            f"host=127.0.0.1 port={a.port} user=esuyo dbname=postgres",
            autocommit=True)
        cur = conn.cursor()

        def copy_file(table, path):
            with open(path, "rb") as f, cur.copy(
                    f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                while chunk := f.read(1 << 20):
                    cp.write(chunk)

        def emit(name, secs, extra=None):
            rec = {"label": a.label, "name": name, "secs": round(secs, 4)}
            if extra:
                rec.update(extra)
            print(json.dumps(rec), flush=True)

        # No-index COPY
        cur.execute("CREATE TABLE t_plain (a LONG, v DOUBLE)")
        s, _ = timeit(lambda: copy_file("t_plain", csv_path))
        emit("copy_no_index", s, {"rows": n, "rows_per_s": round(n / s)})

        # UNIQUE-index COPY (index created on empty table)
        cur.execute("CREATE TABLE t_uq (a LONG, v DOUBLE)")
        cur.execute("CREATE UNIQUE INDEX uq_t_uq_a ON t_uq (a)")
        s, _ = timeit(lambda: copy_file("t_uq", csv_path))
        emit("copy_unique", s, {"rows": n, "rows_per_s": round(n / s)})

        # Duplicate probes against the indexed table (key 12345 exists)
        probes = []
        for _ in range(5):
            t = time.perf_counter()
            try:
                cur.execute("INSERT INTO t_uq VALUES (12345, 1.0)")
                probes.append(-1)  # unexpected success marker
            except Exception:
                probes.append(time.perf_counter() - t)
        emit("dup_probe_unique", statistics.median(probes),
             {"min": round(min(probes), 4), "all": [round(p, 4) for p in probes]})

        # Single-row INSERT rate, fresh keys, both tables
        # (`--inserts` statements, default 200; the round-3 target is
        # 100k for the UNIQUE case).
        nin = a.inserts
        for tbl, nm in (("t_plain", "insert1_plain"), ("t_uq", "insert1_unique")):
            base = n + (7_000_000 if tbl == "t_uq" else 0)
            t = time.perf_counter()
            for k in range(nin):
                cur.execute(f"INSERT INTO {tbl} VALUES ({base + k}, 1.0)")
            dt = time.perf_counter() - t
            emit(nm, dt, {"rows": nin, "rows_per_s": round(nin / dt)})

        # In-file duplicate COPY must fail atomically (0 rows landed)
        cur.execute("CREATE TABLE t_dup (a LONG, v DOUBLE)")
        cur.execute("CREATE UNIQUE INDEX uq_t_dup_a ON t_dup (a)")
        failed = False
        try:
            copy_file("t_dup", dup_csv)
        except Exception:
            failed = True
        cur.execute("SELECT count(*) FROM t_dup")
        cnt = cur.fetchone()[0]
        print(json.dumps({"label": a.label, "name": "copy_dup_atomic",
                          "failed": failed, "rows_landed": cnt}), flush=True)
        conn.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    main()
