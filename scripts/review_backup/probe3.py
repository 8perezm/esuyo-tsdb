#!/usr/bin/env python3
"""Bisect writer-group combinations that break BACKUP TO."""
import os, sys, threading, time, shutil, io
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, CREATE_T, ins_t, sql1, ROOT  # noqa

def make_writers(srv, stop, errs, kinds):
    def wrap(name, fn):
        def run():
            try:
                cc = srv.conn(); cu = cc.cursor(); n = 0
                while not stop.is_set():
                    n += 1; fn(cu, n)
            except Exception as e:
                if not stop.is_set(): errs.append(f"{name}: {e!r:.120}")
        return run
    W = {}
    def w_single(cur, n): ins_t(cur, 1_000_000 + n)
    def w_multi(cur, n):
        vals = ", ".join(f"('2026-12-11 11:00:00', 'S{(n*10+i)%7}', {float(2_000_000+n*10+i)}, {2_000_000+n*10+i})" for i in range(10))
        cur.execute(f"INSERT INTO t (ts, sym, px, qty) VALUES {vals}")
    def w_copy(cur, n):
        buf = io.StringIO()
        for i in range(30):
            q = 3_000_000 + n * 30 + i
            buf.write(f"2026-12-11 12:00:00\tS{q%7}\t{float(q)}\t{q}\n")
        buf.seek(0)
        with cur.copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
            while chunk := buf.read(8192): cp.write(chunk.encode())
    def w_upsert(cur, n):
        kid = (n % 500) + 1
        cur.execute("INSERT INTO k VALUES (%s, %s) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", (kid, kid * 10))
    def w_update(cur, n): cur.execute("UPDATE t SET px = qty WHERE qty = %s", (1_000_000 + n,))
    def w_delete(cur, n):
        ins_t(cur, -(500_000 + n), sym="TMP")
        cur.execute("DELETE FROM t WHERE qty = %s", (-(500_000 + n),))
    def w_tx(cur, n):
        cur.execute("BEGIN"); cur.execute("INSERT INTO a VALUES (%s, %s)", (n, n))
        cur.execute("INSERT INTO b VALUES (%s, %s)", (n, n)); time.sleep(0.003); cur.execute("COMMIT")
    def w_ddl(cur, n):
        try: cur.execute("TRUNCATE scr")
        except Exception: pass
        cur.execute("INSERT INTO scr VALUES (%s, %s), (%s, %s)", (n, n + 5, n + 100000, n + 100005))
        if n % 3 == 0:
            try: cur.execute("ALTER TABLE ddl ADD COLUMN extra LONG DEFAULT 77")
            except Exception: pass
            try: cur.execute("UPDATE ddl SET extra = 77")
            except Exception: pass
        if n % 3 == 1:
            try: cur.execute("ALTER TABLE ddl DROP COLUMN extra")
            except Exception: pass
    def w_seal(cur, n):
        for s in ["SEAL TABLE t", "VACUUM t", "COMPRESS TABLE t"]:
            try: cur.execute(s)
            except Exception: pass
        time.sleep(0.05)
    W = {"single": w_single, "multi": w_multi, "copy": w_copy, "upsert": w_upsert,
         "update": w_update, "delete": w_delete, "tx": w_tx, "ddl": w_ddl, "seal": w_seal}
    return [threading.Thread(target=wrap(k, W[k]), daemon=True) for k in kinds]

def trial(name, kinds, rounds=10):
    base = os.path.join(ROOT, f"probe3-{name}"); shutil.rmtree(base, ignore_errors=True)
    srv = Server(f"p3-{name}", data_dir=os.path.join(base, "data")).start()
    c = srv.conn(); cur = c.cursor()
    for sql in [CREATE_T, "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)",
                "CREATE TABLE a (id LONG, v LONG)", "CREATE TABLE b (id LONG, v LONG)",
                "CREATE TABLE scr (id LONG, v LONG)", "CREATE TABLE ddl (id LONG, v LONG)",
                "INSERT INTO ddl VALUES (1, 1), (2, 2)"]:
        cur.execute(sql)
    stop = threading.Event(); errs = []
    ths = make_writers(srv, stop, errs, kinds)
    for t in ths: t.start()
    time.sleep(0.5)
    outcomes = []
    for r in range(rounds):
        dest = os.path.join(base, f"bk{r}")
        try:
            rows = sql1(cur, f"BACKUP TO '{dest}'"); outcomes.append(f"OK{rows[0][1]}")
        except Exception as e:
            outcomes.append(f"ERR:{str(e).splitlines()[0][:110]}")
        time.sleep(0.05)
    stop.set()
    for t in ths: t.join(timeout=5)
    srv.stop()
    print(f"=== {name} {kinds}: {outcomes}", flush=True)
    if errs: print("  werr:", errs[:2], flush=True)

ALL = ["single", "multi", "copy", "upsert", "update", "delete", "tx", "ddl", "seal"]
trial("all", ALL)
trial("noddl", [k for k in ALL if k != "ddl"])
trial("noseal", [k for k in ALL if k != "seal"])
trial("txddl", ["tx", "ddl"])
trial("txseal", ["tx", "seal"])
trial("ddlonly", ["ddl"])
