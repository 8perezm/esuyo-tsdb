"""Performance comparison old vs new release binary on the quiet laptop.

Each invocation runs one round of A/B/A/B for the requested workload:
  copy   : 5M-row COPY load (drop+create table each phase)
  point  : N point SELECTs over the 5M-row table
  insert : 100k single-row INSERTs
  pilot  : quick calibration (loads 5M if needed, 5k inserts, 200 point selects)
Ports: old 19861, new 19862.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
import psycopg
from rn3 import sql

OLD = int(os.environ.get("RN3_PERF_OLD", "19861"))
NEW = int(os.environ.get("RN3_PERF_NEW", "19862"))
N_ROWS = int(os.environ.get("RN3_PERF_ROWS", "5000000"))
N_INS = int(os.environ.get("RN3_PERF_INS", "100000"))
N_POINT = int(os.environ.get("RN3_PERF_POINT", "2000"))


def conn(port):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",
        autocommit=True, connect_timeout=5)


def seed(port):
    with conn(port) as c:
        sql(c, "DROP TABLE IF EXISTS perf_t")
        sql(c, "CREATE TABLE perf_t(id LONG, v DOUBLE)")


def do_copy(port, n=N_ROWS):
    seed(port)
    t0 = time.time()
    with conn(port) as c:
        with c.cursor() as cur:
            with cur.copy("COPY perf_t FROM STDIN") as cp:
                buf = []
                for i in range(n):
                    buf.append(f"{i}\t{i % 97}.5\n")
                    if len(buf) >= 10000:
                        cp.write("".join(buf)); buf = []
                if buf:
                    cp.write("".join(buf))
    return time.time() - t0


def do_inserts(port, base, n):
    t0 = time.time()
    with conn(port) as c:
        with c.cursor() as cur:
            for i in range(base, base + n):
                cur.execute("INSERT INTO perf_t(id,v) VALUES (%s,%s)",
                            (i, 1.5))
    return time.time() - t0


def do_point(port, n):
    t0 = time.time()
    with conn(port) as c:
        with c.cursor() as cur:
            for i in range(n):
                cur.execute("SELECT v FROM perf_t WHERE id = %s",
                            (i * 7919 % N_ROWS,))
                cur.fetchall()
    return time.time() - t0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["copy", "point", "insert", "pilot"])
    ap.add_argument("--round", type=int, default=1)
    args = ap.parse_args()
    mode = args.mode
    if mode == "pilot":
        for tag, port in (("A", OLD), ("B", NEW)):
            t = do_copy(port, N_ROWS)
            print(f"[PILOT-COPY] {tag} {t:.3f}s", flush=True)
        for rep in range(2):
            for tag, port in (("A", OLD), ("B", NEW)):
                t = do_inserts(port, 10_000_000 + rep * 100000, 5000)
                print(f"[PILOT-INS] {tag} {t:.3f}s", flush=True)
            for tag, port in (("A", OLD), ("B", NEW)):
                t = do_point(port, 200)
                print(f"[PILOT-POINT] {tag} {t:.4f}s", flush=True)
        return
    rnd = args.round
    results = {"A": [], "B": []}
    base = rnd * 1_000_000_000
    for idx, (tag, port) in enumerate((("A", OLD), ("B", NEW),
                                        ("A", OLD), ("B", NEW))):
        if mode == "copy":
            t = do_copy(port, N_ROWS)
            unit = "COPY"
        elif mode == "point":
            t = do_point(port, N_POINT)
            unit = "POINT"
        else:
            t = do_inserts(port, base + idx * 200000, N_INS)
            unit = "INS"
        results[tag].append(t)
        print(f"[{unit}] r{rnd} {tag} port={port} {t:.4f}s", flush=True)
    for tag in ("A", "B"):
        v = results[tag]
        print(f"SUMMARY {mode} r{rnd} {tag}: mean={sum(v)/len(v):.4f}s "
              f"vals={[round(x,4) for x in v]}", flush=True)
    ma = sum(results["A"]) / len(results["A"])
    mb = sum(results["B"]) / len(results["B"])
    print(f"RATIO {mode} r{rnd} B/A = {mb/ma:.4f} ({(mb/ma-1)*100:+.2f}%)",
          flush=True)


if __name__ == "__main__":
    main()
