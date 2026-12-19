#!/usr/bin/env python3
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, sql1, ROOT  # noqa

B = os.path.join(ROOT, "pitr")
for name in ["arch-trunc", "arch-corrupt"]:
    d = os.path.join(B, name)
    if os.path.isdir(d):
        print(name, [(e, os.path.getsize(os.path.join(d, e))) for e in sorted(os.listdir(d))])
for name, rdir in [("corrupt", os.path.join(B, "atk-corrupt-final")), ("trunc", os.path.join(B, "atk-trunc-final"))]:
    if not os.path.isdir(rdir):
        print(name, "no restored dir"); continue
    s = Server(f"p9-{name}", data_dir=rdir).start()
    cur = s.conn().cursor()
    try:
        n = sql1(cur, "SELECT count(*) FROM t")[0][0]
        incoh = sql1(cur, "SELECT count(*) FROM t WHERE px <> qty::double precision")[0][0]
        bad = sql1(cur, "SELECT qty, px FROM t WHERE px <> qty::double precision LIMIT 5")
        print(f"{name}: t_rows={n} incoherent(px!=qty)={incoh} examples={bad}")
        mx = sql1(cur, "SELECT max(qty) FROM t")[0][0]
        print(f"  max qty={mx} (expect 5049 if complete; update row qty=1005 has px=424242)")
    except Exception as e:
        print(f"{name}: dump failed {e}")
    s.stop()
