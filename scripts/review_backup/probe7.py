#!/usr/bin/env python3
import os, sys, shutil, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, CREATE_T, sql1, ROOT  # noqa

def trial(name, setup_sqls, alter_sql):
    base = os.path.join(ROOT, f"probe7-{name}"); shutil.rmtree(base, ignore_errors=True)
    srv = Server(f"p7-{name}", data_dir=os.path.join(base, "data")).start()
    cur = srv.conn().cursor()
    for s in setup_sqls: cur.execute(s)
    def bk(tag):
        dest = os.path.join(base, tag)
        try:
            rows = sql1(cur, f"BACKUP TO '{dest}'"); print(f"  {tag}: OK seq={rows[0][1]}")
        except Exception as e: print(f"  {tag}: ERR {str(e).splitlines()[0][:140]}")
    print(f"=== {name}")
    bk("before")
    cur.execute(alter_sql)
    bk("after-alter")
    srv.stop()
    srv2 = Server(f"p7-{name}r", data_dir=os.path.join(base, "data")).start()
    cur2 = srv2.conn().cursor()
    dest = os.path.join(base, "after-restart")
    try:
        rows = sql1(cur2, f"BACKUP TO '{dest}'"); print(f"  after-restart: OK seq={rows[0][1]}")
    except Exception as e: print(f"  after-restart: ERR {str(e).splitlines()[0][:140]}")
    srv2.stop()

trial("seal-alter", [CREATE_T,
      "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,1)",
      "SEAL TABLE t"], "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77")
trial("noseal-alter", [CREATE_T,
      "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,1)"],
      "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77")
trial("plain-table-alter", ["CREATE TABLE pt (id LONG, v LONG)", "INSERT INTO pt VALUES (1, 1)"],
      "ALTER TABLE pt ADD COLUMN w LONG DEFAULT 3")
trial("seal-only-then-insert", [CREATE_T,
      "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,1)",
      "SEAL TABLE t", "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00','B',2.0,2)"],
      "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77")
