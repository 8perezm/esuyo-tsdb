#!/usr/bin/env python3
import argparse, os, pathlib, shutil, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import chaos_util as cu
import psycopg
ap = argparse.ArgumentParser(); ap.add_argument("--binary", required=True); ap.add_argument("--out", required=True); ap.add_argument("--port", type=int, default=22870)
a = ap.parse_args()
root = pathlib.Path(os.path.abspath(a.out)); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True)
d = root / "data"
p = cu.spawn([a.binary, "--data-dir", str(d), "--listen", f"127.0.0.1:{a.port}", "--auth", "trust", "--user", "esuyo", "--max-connections", "50"], root / "srv.log")
def conn():
    return psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)
try:
    for _ in range(300):
        try: conn().close(); break
        except Exception: time.sleep(0.2)
    c = conn()
    c.execute("CREATE TABLE txp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
    with c.transaction():
        cur = c.execute("INSERT INTO txp VALUES ('2026-12-01 10:00:00','UPD0',1.0,3)")
        print("insert rowcount", cur.rowcount, flush=True)
        print("in-block select", c.execute("SELECT sym, qty FROM txp").fetchall(), flush=True)
        cur = c.execute("UPDATE txp SET sym='UPDNEW' WHERE qty=3")
        print("update rowcount", cur.rowcount, "status", cur.pgresult.status if cur.pgresult else None, flush=True)
        print("in-block select after update", c.execute("SELECT sym, qty FROM txp").fetchall(), flush=True)
        print("in-block select qty=3", c.execute("SELECT sym FROM txp WHERE qty=3").fetchall(), flush=True)
        print("in-block select sym=UPDNEW", c.execute("SELECT sym, qty FROM txp WHERE sym='UPDNEW'").fetchall(), flush=True)
        print("in-block select sym=UPD0", c.execute("SELECT sym, qty FROM txp WHERE sym='UPD0'").fetchall(), flush=True)
    print("after commit", c.execute("SELECT sym, qty FROM txp ORDER BY qty").fetchall(), flush=True)
finally:
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
