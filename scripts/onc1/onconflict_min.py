#!/usr/bin/env python3
"""Minimal single-client multi-row ON CONFLICT DO UPDATE reproducer.
Usage: onconflict_min.py --binary B --port P --rows N
No concurrency: any failure is a product bug, not a race artifact."""
import argparse, os, pathlib, shutil, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg
ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True); ap.add_argument("--port", type=int, required=True)
ap.add_argument("--rows", type=int, default=20); ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(a.out); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
p = cu.spawn([a.binary, "--data-dir", str(root / "data"), "--listen", f"127.0.0.1:{a.port}",
              "--auth", "trust", "--user", "esuyo", "--max-connections", "20"], root / "srv.log")
try:
    end = time.time() + 60
    while time.time() < end:
        try:
            psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo connect_timeout=2",
                            autocommit=True).close(); break
        except Exception: time.sleep(0.2)
    with psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo", autocommit=True) as c:
        c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty)) CLUSTER BY (sym)")
        for q in range(40):
            c.execute("INSERT INTO kt VALUES ('2026-12-08 10:00:00','BASE',1.0,%s)", (q,))
        vals = ",".join(["(%s,%s,%s,%s)"] * a.rows)
        sql = "INSERT INTO kt VALUES " + vals + " ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym"
        flat = [v for i in range(a.rows) for v in (f"2026-12-08 11:00:00", f"NEW{i}", 1.0, i)]
        try:
            c.execute(sql, flat)
            print(f"RESULT OK rows={a.rows} port={a.port}", flush=True)
        except Exception as e:
            print(f"RESULT ERR rows={a.rows} port={a.port}: {type(e).__name__}: {e}", flush=True)
finally:
    if p.poll() is None: p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
