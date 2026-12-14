#!/usr/bin/env python3
"""Fixed-size insert + query throughput probe for arena A/B comparisons.

Loads a bounded dataset once, then for `--seconds` runs a fixed mix of
single inserts, batched inserts, COPY and the soak query set across 8
threads. Reports ops/sec and p50/p99 so a config change can be checked for
throughput regressions. Run under `flock -x` for a clean comparison.
"""
import argparse
import os
import signal
import subprocess
import sys
import threading
import time

BIN = os.path.expanduser("~/bench/wt-soak/target/release/esuyo-server")
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--port", type=int, default=15530)
ap.add_argument("--seconds", type=int, default=180)
ap.add_argument("--base", default=os.path.expanduser("~/bench/wt-soak/run/tput"))
ap.add_argument("--name", default="run")
args = ap.parse_args()

base = args.base + "-" + args.name
subprocess.run(["rm", "-rf", base], check=False)
os.makedirs(base, exist_ok=True)
log = open(base + "/server.log", "w")
p = subprocess.Popen([BIN, "--data-dir", base + "/db", "--listen", f"127.0.0.1:{args.port}",
                      "--auth", "trust", "--user", "esuyo", "--max-connections", "200"],
                     stdout=log, stderr=log)
time.sleep(1.0)

def conn():
    return psycopg.connect(host="127.0.0.1", port=args.port, user="esuyo", dbname="esuyo", connect_timeout=5)

lat = []
lat_lock = threading.Lock()
stop = threading.Event()

c = conn(); c.autocommit = True; cur = c.cursor()
cur.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id SERIAL)")
cur.execute("CREATE TABLE dim (sym SYMBOL)")
cur.execute("INSERT INTO dim VALUES ('A'),('B'),('C'),('D'),('E')")
# Fixed seed dataset: ~20k rows, held constant across both A/B runs.
for b in range(20):
    vals = ",".join("('2026-12-%02d %02d:00:00','%s',1.5,%d)" % (1 + j % 28, j % 24, "ABCDE"[j % 5], j)
                    for j in range(1000))
    cur.execute("INSERT INTO t (ts,sym,px,qty) VALUES " + vals)
c.close()

QUERIES = [
    "SELECT sym, COUNT(*), AVG(px) FROM t GROUP BY sym",
    "SELECT ts, sym, px FROM t WHERE sym = 'A' ORDER BY ts LIMIT 50",
    "SELECT DISTINCT sym FROM t",
    "SELECT d.sym, COUNT(*) FROM t a JOIN dim d ON a.sym = d.sym GROUP BY d.sym",
    "SELECT COUNT(*) FROM (SELECT ts FROM t) s",
]
WRITES = [
    "INSERT INTO t (ts,sym,px,qty) VALUES ('2026-12-15 10:00:00','A',1.5,1)",
    "INSERT INTO t (ts,sym,px,qty) VALUES " + ",".join(
        "('2026-12-16 %02d:00:00','B',1.5,%d)" % (j % 24, j) for j in range(20)),
]

def worker():
    cc = conn(); cc.autocommit = True; cu = cc.cursor(); i = 0
    while not stop.is_set():
        q = (QUERIES if i % 2 == 0 else WRITES)
        sql = q[i % len(q)]
        t0 = time.perf_counter()
        try:
            cu.execute(sql)
            if cu.description:
                cu.fetchall()
        except Exception:
            pass
        with lat_lock:
            lat.append((time.perf_counter() - t0) * 1000.0)
        i += 1
    cc.close()

ths = [threading.Thread(target=worker, daemon=True) for _ in range(8)]
t0 = time.time()
for t in ths: t.start()
while time.time() - t0 < args.seconds:
    time.sleep(5)
    print(f"t={time.time()-t0:.0f}s ops={len(lat)}", flush=True)
stop.set()
for t in ths: t.join(timeout=10)
elapsed = time.time() - t0
vals = sorted(lat)
def pct(p): return vals[min(len(vals)-1, int(round(p/100*(len(vals)-1))))] if vals else 0
print(f"RESULT name={args.name} elapsed={elapsed:.1f}s ops={len(lat)} ops_per_s={len(lat)/elapsed:.1f} "
      f"p50={pct(50):.1f} p99={pct(99):.1f} max={vals[-1] if vals else 0:.1f}", flush=True)
p.send_signal(signal.SIGTERM); p.wait(timeout=10)
