#!/usr/bin/env python3
"""Snap1 speed A/B (standalone insert paths must not regress).

Usage (laptop, under `quiet`):
  PYTHONPATH=~/bench/pyclient python3 speed_ab.py \
      --branch-bin <path> --main-bin <path> --out results.jsonl [--rounds 7]

Sequence: branch, main alternating for `rounds` runs (7 = branch x4, main x3),
then a main/main identical-binary control pair. Each run starts a fresh
standalone server on a fresh data dir in /dev/shm and times single-row
INSERT, multi-row INSERT, executemany and COPY, each for >=5s (rate reported).
Load (uptime) is recorded at the start of every run; runs refuse to start
above load 2 (the caller wraps us in `quiet`, which also waits).
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

PG = 23240


def load1():
    return float(os.getloadavg()[0])


def start_server(binpath, datadir):
    if os.path.exists(datadir):
        shutil.rmtree(datadir)
    os.makedirs(datadir)
    log = open(datadir + ".log", "ab")
    p = subprocess.Popen([binpath, "--data-dir", datadir, "--listen", f"127.0.0.1:{PG}",
                          "--auth", "trust"], stdout=log, stderr=subprocess.STDOUT,
                         start_new_session=True)
    t0 = time.time()
    while time.time() - t0 < 60:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={PG} user=esuyo dbname=esuyo",
                                 connect_timeout=2) as c:
                c.execute("SELECT 1")
            return p
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("server did not come up")


def stop_server(p):
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        p.wait(timeout=15)
    except Exception:
        try:
            p.kill()
        except Exception:
            pass


def bench_workloads(conn):
    results = {}
    conn.execute("CREATE TABLE t1 (ts TIMESTAMP, sym VARCHAR, px DOUBLE, qty BIGINT)")
    conn.execute("CREATE TABLE t2 (ts TIMESTAMP, sym VARCHAR, px DOUBLE, qty BIGINT)")
    conn.execute("CREATE TABLE t3 (ts TIMESTAMP, sym VARCHAR, px DOUBLE, qty BIGINT)")
    conn.execute("CREATE TABLE t4 (ts TIMESTAMP, sym VARCHAR, px DOUBLE, qty BIGINT)")

    # single-row INSERT loop, >=5s
    n = 0
    t0 = time.time()
    while True:
        for i in range(200):
            conn.execute("INSERT INTO t1 VALUES ('2026-12-11 10:00:00', %s, 1.5, %s)",
                         (f"S{i % 1000}", i))
            n += 1
        if time.time() - t0 >= 5.0:
            break
    results["single"] = (n, time.time() - t0)

    # multi-row INSERT (1000-row statements), >=5s
    n = 0
    t0 = time.time()
    while True:
        vals = ",".join(f"('2026-12-11 10:00:00','S{j}',1.5,{j})" for j in range(1000))
        conn.execute(f"INSERT INTO t2 VALUES {vals}")
        n += 1000
        if time.time() - t0 >= 5.0:
            break
    results["multi"] = (n, time.time() - t0)

    # executemany, >=5s
    rows = [("2026-12-11 10:00:00", f"S{i % 1000}", 1.5, i) for i in range(20000)]
    n = 0
    t0 = time.time()
    with conn.cursor() as cur:
        while True:
            cur.executemany("INSERT INTO t3 VALUES (%s,%s,%s,%s)", rows)
            n += len(rows)
            if time.time() - t0 >= 5.0:
                break
    results["executemany"] = (n, time.time() - t0)

    # COPY, >=5s
    block = "".join(f"2026-12-11 10:00:00\tS{i % 1000}\t1.5\t{i}\n" for i in range(50000))
    n = 0
    t0 = time.time()
    with conn.cursor() as cur:
        while True:
            with cur.copy("COPY t4 FROM STDIN") as cp:
                cp.write(block)
            n += 50000
            if time.time() - t0 >= 5.0:
                break
    results["copy"] = (n, time.time() - t0)
    return results


def one_run(label, binpath, idx, out_f):
    ld = load1()
    rec = {"run": idx, "label": label, "bin": binpath, "load1_start": round(ld, 2)}
    print(f"RUN {idx} {label} load1={ld:.2f}", flush=True)
    if ld > 2.0:
        rec["error"] = "load above 2 at run start"
        out_f.write(json.dumps(rec) + "\n")
        out_f.flush()
        return rec
    datadir = f"/dev/shm/snap1-ab-{label}-{idx}"
    p = start_server(binpath, datadir)
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG} user=esuyo dbname=esuyo",
                             autocommit=True, connect_timeout=10) as conn:
            res = bench_workloads(conn)
    finally:
        stop_server(p)
    for wl, (rows, secs) in res.items():
        r = dict(rec)
        r.update({"workload": wl, "rows": rows, "seconds": round(secs, 3),
                  "rows_per_sec": round(rows / secs, 1)})
        out_f.write(json.dumps(r) + "\n")
        out_f.flush()
        print(f"  {wl}: {rows} rows in {secs:.2f}s = {rows/secs:.0f}/s", flush=True)
    if os.path.exists(datadir):
        shutil.rmtree(datadir)
    try:
        os.remove(datadir + ".log")
    except OSError:
        pass
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--branch-bin", required=True)
    ap.add_argument("--main-bin", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--rounds", type=int, default=7)
    a = ap.parse_args()
    bins = {"branch": a.branch_bin, "main": a.main_bin}
    seq = []
    for i in range(a.rounds):
        seq.append("branch" if i % 2 == 0 else "main")
    seq += ["main", "main"]  # identical-binary control pair
    with open(a.out, "a") as out_f:
        for idx, label in enumerate(seq):
            one_run(label, bins[label], idx, out_f)
    print("SPEED_AB_DONE", flush=True)


if __name__ == "__main__":
    main()
