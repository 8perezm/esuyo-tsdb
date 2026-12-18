#!/usr/bin/env python3
import os, sys, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, CREATE_T, sql1, ROOT, dump_table, cli_restore, start_restored  # noqa

base = os.path.join(ROOT, "probe8"); shutil.rmtree(base, ignore_errors=True)
data = os.path.join(base, "data")
srv = Server("p8", data_dir=data).start()
cur = srv.conn().cursor()
cur.execute(CREATE_T)
cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES " +
            ", ".join(f"('2026-12-11 10:00:00','S{v%7}',{float(v)},{v})" for v in range(100)))
cur.execute("SEAL TABLE t")
parent = os.path.join(base, "parent")
sql1(cur, f"BACKUP TO '{parent}'")
print("parent taken")
cur.execute("DROP TABLE t")
cur.execute(CREATE_T)
cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES " +
            ", ".join(f"('2026-12-11 10:00:00','S{v%7}',{float(v)},{v})" for v in range(5000, 5030)))
print("live count after drop+create:", sql1(cur, "SELECT count(*) FROM t")[0][0])
full = os.path.join(base, "full")
sql1(cur, f"BACKUP TO '{full}'")
child = os.path.join(base, "child")
sql1(cur, f"BACKUP TO '{child}' INCREMENTAL FROM '{parent}'")
srv.stop()
# restart on live dir
srv2 = Server("p8r", data_dir=data).start()
cur2 = srv2.conn().cursor()
print("after restart live count:", sql1(cur2, "SELECT count(*) FROM t")[0][0])
srv2.stop()
for name, bk in [("full", full), ("child", child)]:
    rdir = os.path.join(base, f"rest-{name}")
    ok, out = cli_restore(bk, rdir)
    rs = start_restored(f"p8-{name}", rdir)
    rc = rs.conn().cursor()
    rows = sql1(rc, "SELECT qty FROM t ORDER BY qty")
    qtys = [r[0] for r in rows]
    print(f"{name}: ok={ok} rows={len(qtys)} min={min(qtys) if qtys else None} max={max(qtys) if qtys else None} has_old={any(q < 4000 for q in qtys)}")
    rs.stop()
# what files exist in restored full data for t?
for name in ("full", "child"):
    d = os.path.join(base, f"rest-{name}", "2026.12.11", "t")
    print(name, "2026.12.11/t contents:", sorted(os.listdir(d)) if os.path.isdir(d) else "missing")
    curf = os.path.join(d, "CURRENT")
    if os.path.isfile(curf): print("  CURRENT:", open(curf).read().strip())
