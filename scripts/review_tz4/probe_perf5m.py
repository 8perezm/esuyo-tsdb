#!/usr/bin/env python3
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timedelta as TD
N = int(os.environ.get("N","5000000"))
NSYM = 20
s = Server(19628, "perf5m").start()
def timed(label, sql):
    t0=time.time(); r,e,_ = s.q(sql); dt=time.time()-t0
    print(f"PERF {label}: {dt:.3f}s rows={len(r) if isinstance(r,list) else r} err={e}", flush=True)
    return dt, r
s.show("CREATE TABLE p_ts (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
s.show("CREATE TABLE p_tz (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
base = DT(2024,1,1)
def load(table, coltype):
    t0=time.time()
    with s.cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
        buf=[]
        for i in range(N):
            ts = base + TD(seconds=i*7)
            line = (f"{ts.strftime('%Y-%m-%d %H:%M:%S')}+00,S{i%NSYM},1.5\n" if coltype=="tz"
                    else f"{ts.strftime('%Y-%m-%d %H:%M:%S')},S{i%NSYM},1.5\n")
            buf.append(line)
            if len(buf)>=50000: cp.write("".join(buf)); buf=[]
        if buf: cp.write("".join(buf))
    print(f"LOAD {table} n={N} {time.time()-t0:.1f}s", flush=True)
load("p_ts","ts"); load("p_tz","tz")
q = [
 ("group sym", "SELECT sym, COUNT(*), SUM(px) FROM {t} GROUP BY sym ORDER BY sym"),
 ("group sym+day trunc", "SELECT sym, date_trunc('day', {c})::text, COUNT(*) FROM {t} GROUP BY sym, date_trunc('day', {c}) ORDER BY 1,2"),
 ("group day trunc only", "SELECT date_trunc('day', {c})::text, COUNT(*) FROM {t} GROUP BY date_trunc('day', {c}) ORDER BY 1"),
 ("per-row AT TIME ZONE", "SELECT COUNT(*) FROM (SELECT (tz AT TIME ZONE 'America/New_York') AS w FROM p_tz) q WHERE w IS NOT NULL"),
 ("per-row to_char", "SELECT COUNT(*) FROM (SELECT to_char(tz,'YYYY-MM-DD HH24:MI') AS w FROM p_tz) q WHERE w <> ''"),
 ("per-row to_char ts", "SELECT COUNT(*) FROM (SELECT to_char(ts,'YYYY-MM-DD HH24:MI') AS w FROM p_ts) q WHERE w <> ''"),
 ("plain agg", "SELECT COUNT(*), SUM(px), AVG(px) FROM {t}"),
]
times={}
for label,tpl in q:
    for tbl,col,short in [("p_ts","ts","ts"),("p_tz","tz","tz")]:
        if label.startswith("per-row") and ((label.endswith("ts") and short!="ts") or (not label.endswith("ts") and short!="tz")):
            continue
        sql=tpl.format(t=tbl,c=col)
        timed(f"{label} {short} warm",sql)
        dt,_=timed(f"{label} {short}",sql)
        times[(label,short)]=dt
print("=== PERF5M SUMMARY ===")
for k,v in times.items(): print(k, f"{v:.3f}s")
s.stop()
