#!/usr/bin/env python3
"""Window identity-order path (clustered, ts-sorted storage) vs generic."""
import subprocess, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, fresh, expect

BIN = sys.argv[1]; PORT = 19286; WORK = sys.argv[2]
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"],
                       stdout=open(os.path.join(WORK, "srv.log"), "w"), stderr=subprocess.STDOUT)
try:
    wait_port(PORT, srv)
    e = E(PORT)
    # clustered by sym, rows inserted sym-major ts-ascending (identity path bait),
    # with tied ts inside each sym (storage order = tie order)
    fresh(e, "wi", "CREATE TABLE wi (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
    lines = []
    for sym in ["AAA", "BBB", "CCC"]:
        for i in range(3000):
            sec = i // 500  # heavy ties: 500 rows per second value
            px = i % 89 + 0.5
            lines.append(f"2024-01-01 00:00:{sec:02d}.{(i%500):03d},{sym},{px},{i%7}")
    st = e.copy("wi", "\n".join(lines) + "\n")
    print("load", st, e.q("SELECT count(*) FROM wi"), flush=True)
    exprs = [
        "lag(px) OVER (PARTITION BY sym ORDER BY ts)",
        "lead(px) OVER (PARTITION BY sym ORDER BY ts)",
        "avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)",
        "sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)",
        "row_number() OVER (PARTITION BY sym ORDER BY ts)",
        "lag(px) OVER (PARTITION BY sym ORDER BY ts DESC)",
        "avg(px) OVER (PARTITION BY sym ORDER BY ts DESC ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)",
    ]
    for i, expr in enumerate(exprs):
        plain = f"SELECT ts, sym, px, qty, {expr} FROM wi"
        gen = plain.replace("ORDER BY ts", "ORDER BY ts + INTERVAL '0' SECOND")
        a = e.ex(plain); b = e.ex(gen)
        expect(f"WI[{i}] {expr[:70]}", a, b)
    e.c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
