#!/usr/bin/env python3
"""Identify which SAMPLE BY path produces which first(ts) on the harness
dataset (seed 7, same generation as diff_harness.sample_cases)."""
import subprocess, sys, os, random
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, fresh

BIN = sys.argv[1]; PORT = 19273; WORK = sys.argv[2]
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"],
                       stdout=open(os.path.join(WORK, "srv.log"), "w"), stderr=subprocess.STDOUT)
try:
    wait_port(PORT, srv)
    e = E(PORT)
    fresh(e, "smp", "CREATE TABLE smp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, sh SMALLINT, ii INT, r REAL) CLUSTER BY (sym)")
    rng = random.Random(7)
    rows = []
    base_days = ["2024-03-01", "2024-03-02"]
    for i in range(6000):
        d = base_days[i % 2]
        sec = rng.randrange(0, 7200)
        ts = f"{d} {sec//3600:02d}:{(sec//60)%60:02d}:{sec%60:02d}.{rng.randrange(0,1000000):06d}"
        sym = rng.choice(["AAA", "BBB", "CCC", None])
        px = rng.choice([None, -0.0, 0.0, 1.5, -2.25, 1e9, "NaN"])
        qty = rng.choice([None, 0, 1, -5, 10**12])
        sh = rng.choice([None, 3, -7])
        ii = rng.choice([None, 9, -9])
        r = rng.choice([None, 0.5, -0.0])
        def f(x):
            return "" if x is None else (str(x) if not isinstance(x, float) or x == x else "NaN")
        rows.append(f"{ts},{'' if sym is None else sym},{f(px)},{f(qty)},{f(sh)},{f(ii)},{f(r)}")
    rng.shuffle(rows)
    st = e.copy("smp", "\n".join(rows) + "\n")
    print("load", st, e.q("SELECT count(*) FROM smp"))
    # the two physical rows in bucket 2024-03-01 00:00:11
    print("raw rows in bucket:", e.q("SELECT ts, sym, px FROM smp WHERE ts >= '2024-03-01 00:00:11' AND ts < '2024-03-01 00:00:12'"))
    AGG = "count(*), first(px), last(px), first(ts), last(ts)"
    for label, sql in [
        ("a-nowhere", f"SELECT ts, {AGG} FROM smp SAMPLE BY 1s"),
        ("b-where", f"SELECT ts, {AGG} FROM smp WHERE 1=1 SAMPLE BY 1s"),
        ("c-nowhere-sum", f"SELECT ts, {AGG}, sum(px) FROM smp SAMPLE BY 1s"),
        ("d-where-sum", f"SELECT ts, {AGG}, sum(px) FROM smp WHERE 1=1 SAMPLE BY 1s"),
    ]:
        rows_out = e.q(sql)
        hit = [r for r in rows_out if str(r[0]) == "2024-03-01 00:00:11"]
        print(label, hit)
    e.c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
