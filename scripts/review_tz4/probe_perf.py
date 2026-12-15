#!/usr/bin/env python3
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timedelta as TD
N = int(os.environ.get("N","2000000"))
NSYM = 20
s = Server(19619, "perf").start()
def timed(label, sql):
    t0=time.time(); r,e,_ = s.q(sql); dt=time.time()-t0
    n = len(r) if isinstance(r,list) else r
    print(f"PERF {label}: {dt:.3f}s rows={n} err={e} first={r[:2] if isinstance(r,list) else r}", flush=True)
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
            sym = f"S{i%NSYM}"
            line = f"{ts.strftime('%Y-%m-%d %H:%M:%S')}+00,{sym},1.5\n" if coltype=="tz" else f"{ts.strftime('%Y-%m-%d %H:%M:%S')},{sym},1.5\n"
            buf.append(line)
            if len(buf)>=50000: cp.write("".join(buf)); buf=[]
        if buf: cp.write("".join(buf))
    print(f"LOAD {table} n={N} {time.time()-t0:.1f}s", flush=True)
load("p_ts","ts"); load("p_tz","tz")
r,e,_=s.q("SELECT COUNT(*) FROM p_ts"); print("count ts",r,e)
r,e,_=s.q("SELECT COUNT(*) FROM p_tz"); print("count tz",r,e)
queries = [
 ("group sym", "SELECT sym, COUNT(*), SUM(px) FROM {t} GROUP BY sym ORDER BY sym"),
 ("group sym+day trunc", "SELECT sym, date_trunc('day', {c})::text, COUNT(*) FROM {t} GROUP BY sym, date_trunc('day', {c}) ORDER BY 1,2"),
 ("group day trunc only", "SELECT date_trunc('day', {c})::text, COUNT(*) FROM {t} GROUP BY date_trunc('day', {c}) ORDER BY 1"),
 ("group time_bucket day sym", "SELECT sym, time_bucket('1 day', {c})::text, COUNT(*) FROM {t} GROUP BY sym, time_bucket('1 day', {c}) ORDER BY 1,2"),
 ("sample 1h", "SELECT {c}, sym, COUNT(*) FROM {t} SAMPLE BY 1h ORDER BY {c}, sym"),
 ("sample 1d", "SELECT {c}, COUNT(*) FROM {t} SAMPLE BY 1d ORDER BY {c}"),
 ("plain agg", "SELECT COUNT(*), SUM(px), AVG(px) FROM {t}"),
]
times={}
for label, tpl in queries:
    for tbl,col,short in [("p_ts","ts","ts"),("p_tz","tz","tz")]:
        sql = tpl.format(t=tbl,c=col)
        timed(f"{label} {short} warm", sql)
        dt,_ = timed(f"{label} {short}", sql)
        times[(label,short)]=dt
print("=== PERF SUMMARY ===")
for label,_ in queries:
    a=times.get((label,"ts")); b=times.get((label,"tz"))
    print(f"{label}: ts={a:.3f}s tz={b:.3f}s ratio={b/a if a and b else None:.2f}x" if a and b else f"{label}: ts={a} tz={b}")
s.stop()
