#!/usr/bin/env python3
"""Snap2 speed A/B vs pristine-main-87e38cb: COPY + multi-row INSERT
only (the round-1 COPY -2.16% question), 9 alternations + main/main
control. Usage (laptop, under `quiet`):
  PYTHONPATH=~/bench/pyclient python3 speed_ab2.py \
      --branch-bin <path> --main-bin <path> --out results2.jsonl
Runs refuse to start above load 2 (recorded per run).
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


def bench(conn):
    results = {}
    conn.execute("CREATE TABLE t2 (ts TIMESTAMP, sym VARCHAR, px DOUBLE, qty BIGINT)")
    conn.execute("CREATE TABLE t4 (ts TIMESTAMP, sym VARCHAR, px DOUBLE, qty BIGINT)")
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
    datadir = f"/dev/shm/snap2-ab-{label}-{idx}"
    p = start_server(binpath, datadir)
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG} user=esuyo dbname=esuyo",
                             autocommit=True, connect_timeout=10) as conn:
            res = bench(conn)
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
    ap.add_argument("--rounds", type=int, default=9)
    a = ap.parse_args()
    bins = {"branch": a.branch_bin, "main": a.main_bin}
    seq = ["branch" if i % 2 == 0 else "main" for i in range(a.rounds)]
    seq += ["main", "main"]
    with open(a.out, "a") as out_f:
        for idx, label in enumerate(seq):
            one_run(label, bins[label], idx, out_f)
    print("SPEED_AB2_DONE", flush=True)


if __name__ == "__main__":
    main()
