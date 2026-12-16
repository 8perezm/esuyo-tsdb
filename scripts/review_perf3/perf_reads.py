#!/usr/bin/env python3
"""Read-perf A/B: Q15/Q17/Q18/Q19 + 10 unrelated reads, 2 passes per binary.
Usage: perf_reads.py --bin B --data D --label L --port P"""
import argparse, hashlib, json, subprocess, sys, time, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import wait_port
import psycopg

QUERIES = [
    ("Q15", "SELECT ts, first(price), max(price), min(price), last(price), count(*) FROM trades SAMPLE BY 1s ORDER BY ts"),
    ("Q17", "SELECT sum(ma) FROM (SELECT avg(price) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma FROM trades) x"),
    ("Q18", "SELECT sum(cs) FROM (SELECT sum(size) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM trades) x"),
    ("Q19", "SELECT count(*), max(r) FROM (SELECT rank() OVER (PARTITION BY sym ORDER BY size DESC) AS r FROM trades) x"),
    ("Q01", "SELECT sym, count(*) FROM trades GROUP BY sym ORDER BY sym"),
    ("Q02", "SELECT sym, sum(size) FROM trades GROUP BY sym ORDER BY sym"),
    ("Q04", "SELECT sym, min(price), max(price) FROM trades GROUP BY sym ORDER BY sym"),
    ("Q09", "SELECT count(*) FROM trades"),
    ("Q10", "SELECT count(*), sum(size), avg(price), min(price), max(price) FROM trades"),
    ("Q11", "SELECT sym, sum(size) v FROM trades GROUP BY sym ORDER BY v DESC, sym LIMIT 10"),
    ("Q12", "SELECT sym, sum(price*size)/sum(size) FROM trades GROUP BY sym ORDER BY sym"),
    ("Q14", "SELECT date_trunc('minute', ts) m, first(price), max(price), min(price), last(price) FROM trades GROUP BY 1 ORDER BY 1"),
    ("Q20", "SELECT sym, ts, price, size FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"),
    ("Q28", "SELECT count(distinct price) FROM trades"),
]

ap = argparse.ArgumentParser()
ap.add_argument("--bin", required=True); ap.add_argument("--data", required=True)
ap.add_argument("--label", required=True); ap.add_argument("--port", type=int, default=19282)
ap.add_argument("--passes", type=int, default=2)
a = ap.parse_args()

srv = subprocess.Popen([a.bin, "--data-dir", a.data, "--auth", "trust",
                        "--listen", f"127.0.0.1:{a.port}"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    wait_port(a.port, srv)
    c = psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=postgres", autocommit=True)
    cur = c.cursor()
    for p in range(a.passes):
        for name, sql in QUERIES:
            t = time.perf_counter()
            cur.execute(sql)
            rows = cur.fetchall()
            dt = time.perf_counter() - t
            h = hashlib.sha256()
            for row in rows:
                h.update("\x1f".join(repr(v) for v in row).encode("utf-8", "replace")); h.update(b"\x1e")
            print(json.dumps({"label": a.label, "pass": p, "q": name, "secs": round(dt, 3),
                              "rows": len(rows), "digest": h.hexdigest()[:12]}), flush=True)
    c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=15)
    except Exception: srv.kill()
