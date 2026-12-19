#!/usr/bin/env python3
"""Check UPDATE/UPSERT RETURNING of brand-new symbols (pristine vs fixed)."""
import argparse, pathlib, shutil, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg
ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True); ap.add_argument("--port", type=int, required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(a.out); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
p = cu.spawn([a.binary, "--data-dir", str(root/"data"), "--listen", f"127.0.0.1:{a.port}",
              "--auth", "trust", "--user", "esuyo", "--max-connections", "5"], root/"srv.log")
try:
    end = time.time()+60
    while time.time() < end:
        try:
            psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close(); break
        except Exception: time.sleep(0.2)
    with psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo", autocommit=True) as c:
        c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty)) CLUSTER BY (sym)")
        c.execute("INSERT INTO kt VALUES ('2026-12-08 10:00:00','BASE',1.0,1),('2026-12-08 10:00:00','BASE',1.0,2)")
        r = c.execute("UPDATE kt SET sym='RETNEW' WHERE qty=1 RETURNING qty, sym").fetchall()
        print("plain UPDATE RETURNING new sym:", r, flush=True)
        r = c.execute("INSERT INTO kt VALUES ('2026-12-08 11:00:00','INSNEW',1.0,3) RETURNING qty, sym").fetchall()
        print("plain INSERT RETURNING new sym:", r, flush=True)
        r = c.execute("UPDATE kt SET sym='RETNEW2' WHERE qty=2 RETURNING qty, sym").fetchall()
        print("plain UPDATE RETURNING new sym2:", r, flush=True)
finally:
    cu.terminate(p)
