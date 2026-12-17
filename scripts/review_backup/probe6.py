#!/usr/bin/env python3
import os, sys, shutil, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, CREATE_T, sql1, ROOT  # noqa

base = os.path.join(ROOT, "probe6"); shutil.rmtree(base, ignore_errors=True)
srv = Server("p6", data_dir=os.path.join(base, "data")).start()
cur = srv.conn().cursor()
cur.execute(CREATE_T)
cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,1), ('2026-12-11 11:00:00','B',2.0,2)")
cur.execute("SEAL TABLE t")
def bk(tag):
    dest = os.path.join(base, tag)
    try:
        rows = sql1(cur, f"BACKUP TO '{dest}'")
        print(f"{tag}: OK seq={rows[0][1]}")
    except Exception as e:
        print(f"{tag}: ERR {str(e).splitlines()[0][:160]}")
bk("bk0-after-seal")
cur.execute("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77")
bk("bk1-immediately-after-alter")
time.sleep(1.0)
bk("bk2-after-1s")
cur.execute("ALTER TABLE t DROP COLUMN extra")
bk("bk3-after-dropcol")
cur.execute("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 5")
time.sleep(0.2)
bk("bk4-after-alter-0.2s")
srv.stop()
