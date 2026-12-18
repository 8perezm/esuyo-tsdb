#!/usr/bin/env python3
"""WAL/crash proof: upsert acks, kill -9 single node, restart, rows and
new symbols present; verify-data rc 0."""
import argparse, pathlib, shutil, signal, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg
ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True); ap.add_argument("--port", type=int, required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(a.out); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
data = root / "data"

def spawn(log):
    return cu.spawn([a.binary, "--data-dir", str(data), "--listen", f"127.0.0.1:{a.port}",
                     "--auth", "trust", "--user", "esuyo", "--max-connections", "20"], log)

def ready():
    end = time.time() + 60
    while time.time() < end:
        try:
            psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close()
            return True
        except Exception: time.sleep(0.2)
    return False

fails = []
p = spawn(root / "srv1.log")
try:
    assert ready()
    with psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo", autocommit=True) as c:
        c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty)) CLUSTER BY (sym)")
        c.execute("INSERT INTO kt VALUES " + ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(40)))
        vals = ",".join(f"('2026-12-08 11:00:00','CRASH{i}',1.0,{i})" for i in range(20))
        c.execute(f"INSERT INTO kt VALUES {vals} ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym")
        got = c.execute("SELECT sym FROM kt WHERE qty=3").fetchone()
        assert got and got[0] == "CRASH3", got
    p.send_signal(signal.SIGKILL); p.wait(timeout=15)
    print("killed -9 after ack", flush=True)
    p = spawn(root / "srv2.log")
    assert ready(), "restart ready"
    with psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo", autocommit=True) as c:
        rows = c.execute("SELECT qty, sym FROM kt WHERE qty < 20 ORDER BY qty").fetchall()
        want = [(i, f"CRASH{i}") for i in range(20)]
        got = [(int(r[0]), r[1]) for r in rows]
        print(f"after restart rows_ok={got == want}", flush=True)
        if got != want: fails.append(f"rows mismatch {got[:3]}")
    p.send_signal(signal.SIGKILL); p.wait(timeout=15)
    r = subprocess.run([a.binary, "admin", "verify-data", str(data)], capture_output=True, text=True, timeout=120)
    print(f"verify-data rc={r.returncode}", flush=True)
    if r.returncode != 0: fails.append(f"verify rc={r.returncode}")
finally:
    cu.terminate(p)
print(f"RESULT {'PASS' if not fails else 'FAIL'} fails={fails}")
sys.exit(0 if not fails else 1)
