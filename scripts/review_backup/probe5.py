#!/usr/bin/env python3
"""Raw-simple auth funnel: alice vs admin controls with fixed startup packet."""
import os, sys, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, CREATE_T, RawSimple, sql_escape, classify_backup, ROOT  # noqa

base = os.path.join(ROOT, "probe5"); shutil.rmtree(base, ignore_errors=True)
srv = Server("p5", data_dir=os.path.join(base, "data")).start()
c = srv.conn(); cur = c.cursor()
cur.execute(CREATE_T)
cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,10)")
cases = [
    ("esuyo", "plain", "BACKUP TO '{d}'"),
    ("esuyo", "multi", "SELECT 1; BACKUP TO '{d}'"),
    ("esuyo", "comment", "/*c*/ BACKUP TO '{d}'"),
    ("alice", "plain", "BACKUP TO '{d}'"),
    ("alice", "multi", "SELECT 1; BACKUP TO '{d}'"),
    ("alice", "select-only", "SELECT 1"),
    ("esuyo", "select-only", "SELECT 1"),
]
for user, name, tmpl in cases:
    dest = os.path.join(base, f"bk-{user}-{name}")
    sql = tmpl.format(d=sql_escape(dest))
    raw = RawSimple(srv.port, user=user)
    r = raw.simple(sql); raw.close()
    e = r["error"] or {}
    cls = classify_backup(dest, deep=False) if os.path.exists(dest) else "ABSENT"
    print(f"RESULT probe5 {user}-{name} INFO code={e.get('C')} msg={(e.get('M') or '')[:80]} tags={r['tags']} rows={r['rows']} dest={cls}", flush=True)
srv.stop()
