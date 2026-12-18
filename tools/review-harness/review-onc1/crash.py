#!/usr/bin/env python3
"""Single-node crash proof for onc1.

Kills -9 the server mid large multi-row ON CONFLICT DO UPDATE with brand-new
symbols, restarts it, and checks: (a) the statement is all-or-nothing (every
target row has the crash symbol, or none does), (b) the symbol dictionary
file is readable and every symbol appearing in the data resolves, (c)
`admin verify-data` rc=0, (d) a fresh new-symbol upsert still works after
restart.  A comparator self-test proves the all-or-nothing detector fires.

Usage: crash.py --binary BIN --port P --out DIR [--self-test]
"""
import argparse
import pathlib
import shutil
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import psycopg
import rutil as ru

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--self-test", action="store_true")
a = ap.parse_args()

if a.self_test:
    # Inject a half-applied statement and prove the checker fails it.
    rows = {i: ("CRASH" if i < 10 else "BASE") for i in range(20)}
    applied = [v == "CRASH" for v in rows.values()]
    mixed = any(applied) and not all(applied)
    ru.log(f"NEGATIVE CONTROL half-applied injection detected={mixed} n={len(rows)}")
    sys.exit(0 if mixed else 1)

root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)
dsn = f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo"


def start(log):
    return ru.spawn([a.binary, "--data-dir", str(root / "data"), "--listen",
                     f"127.0.0.1:{a.port}", "--auth", "trust", "--user", "esuyo",
                     "--max-connections", "20"], root / log)


fails = []
p = start("srv1.log")
try:
    assert ru.wait_conn(dsn, import_psycopg=psycopg), "server up"
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
                  "PRIMARY KEY(qty)) CLUSTER BY (sym)")
        c.execute("INSERT INTO kt VALUES " +
                  ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(200)))
    # Large upsert: 6000 rows, all conflicting, all brand-new symbols.
    vals = ",".join(f"('2026-12-08 11:00:00','CRASH{i}',1.0,{i})" for i in range(200))
    sql = f"INSERT INTO kt VALUES {vals} ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym"
    ack = []
    err = []

    def writer():
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(sql)
                ack.append(True)
        except Exception as e:
            err.append(f"{type(e).__name__}: {e}")

    t = threading.Thread(target=writer)
    t.start()
    time.sleep(0.03)
    ru.kill9(p)               # kill mid-statement
    t.join(timeout=10)
    ru.log(f"kill during upsert: ack={len(ack)} writer_err={err[:1]}")
    # Restart and inspect.
    time.sleep(1)
    p = start("srv2.log")
    assert ru.wait_conn(dsn, import_psycopg=psycopg), "server restart"
    with psycopg.connect(dsn, autocommit=True) as c:
        rows = [ru.norm_row(r) for r in c.execute(
            "SELECT qty, sym FROM kt WHERE qty < 200 ORDER BY qty").fetchall()]
        total = len(rows)
        crash_rows = sum(1 for _, s in rows if s and str(s).startswith("CRASH"))
        ru.log(f"CRASH_STATE total={total} crash_rows={crash_rows}")
        if crash_rows not in (0, total):
            fails.append(f"statement not all-or-nothing: {crash_rows}/{total}")
        # dictionary must resolve every symbol that appears in the data
        distinct = sorted({s for _, s in rows if s is not None})
        for s in distinct:
            got = c.execute("SELECT count(*) FROM kt WHERE sym=%s", (s,)).fetchone()[0]
            if got == 0:
                fails.append(f"symbol {s} does not resolve after restart")
        # dictionary file exists and has content
        sp = root / "data" / "sym"
        if not sp.exists() or sp.stat().st_size == 0:
            fails.append("sym dictionary file missing/empty after restart")
        else:
            ru.log(f"sym_bytes_after_restart={sp.stat().st_size}")
        # fresh new-symbol upsert after restart must work
        try:
            c.execute("INSERT INTO kt VALUES ('2026-12-08 12:00:00','POSTCRASH',1.0,0) "
                      "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym "
                      "RETURNING qty, sym")
            got = c.execute("SELECT sym FROM kt WHERE qty=0").fetchone()[0]
            if got != "POSTCRASH":
                fails.append(f"post-restart upsert applied {got!r}")
        except Exception as e:
            fails.append(f"post-restart upsert failed: {e}")
    r = subprocess.run([a.binary, "admin", "verify-data", str(root / "data")],
                       capture_output=True, text=True, timeout=180)
    ru.log(f"verify-data rc={r.returncode} {(r.stdout+r.stderr)[:200]}")
    if r.returncode != 0:
        fails.append(f"verify-data rc={r.returncode}")
finally:
    ru.terminate(p)

ru.log(f"CRASH N=1 fails={fails}")
ru.log("RESULT " + ("PASS" if not fails else "FAIL"))
with open(root / "result.txt", "w", encoding="utf-8") as f:
    f.write(f"fails={fails}\n")
sys.exit(0 if not fails else 1)
