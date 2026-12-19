#!/usr/bin/env python3
"""Isolate: which writer pattern breaks BACKUP TO mid-flight?"""
import os, sys, threading, time, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, CREATE_T, ins_t, sql1, ROOT  # noqa

def trial(name, writer_kind, rounds=12):
    base = os.path.join(ROOT, f"probe2-{name}"); shutil.rmtree(base, ignore_errors=True)
    srv = Server(f"p2-{name}", data_dir=os.path.join(base, "data")).start()
    c = srv.conn(); cur = c.cursor()
    cur.execute(CREATE_T)
    cur.execute("CREATE TABLE a (id LONG, v LONG)")
    cur.execute("CREATE TABLE b (id LONG, v LONG)")
    stop = threading.Event(); errs = []
    def w():
        try:
            cc = srv.conn(); cu = cc.cursor(); n = 0
            while not stop.is_set():
                n += 1
                if writer_kind == "tx":
                    cu.execute("BEGIN")
                    cu.execute("INSERT INTO a VALUES (%s, %s)", (n, n))
                    cu.execute("INSERT INTO b VALUES (%s, %s)", (n, n))
                    time.sleep(0.002)
                    cu.execute("COMMIT")
                elif writer_kind == "single-t":
                    ins_t(cu, 100000 + n)
                elif writer_kind == "single-a":
                    cu.execute("INSERT INTO a VALUES (%s, %s)", (n, n))
                elif writer_kind == "upsert":
                    cu.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','S',1.0,%s)", (n,))
        except Exception as e:
            if not stop.is_set(): errs.append(repr(e)[:150])
    th = threading.Thread(target=w, daemon=True); th.start()
    time.sleep(0.4)
    outcomes = []
    for r in range(rounds):
        dest = os.path.join(base, f"bk{r}")
        try:
            rows = sql1(cur, f"BACKUP TO '{dest}'")
            outcomes.append(f"OK seq={rows[0][1]}")
        except Exception as e:
            outcomes.append(f"ERR {str(e).splitlines()[0][:130]}")
        time.sleep(0.05)
    stop.set(); th.join(timeout=5); srv.stop()
    print(f"=== {name} ({writer_kind}): {outcomes}")
    if errs: print("writer errs:", errs[:2])

for kind in ["tx", "single-t", "single-a", "upsert"]:
    trial(kind, kind)
