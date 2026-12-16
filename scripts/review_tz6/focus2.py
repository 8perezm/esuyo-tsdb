#!/usr/bin/env python3
"""Targeted follow-ups: date_trunc large fields, interval epoch, localtime."""
import os, sys, re
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import Server, pgconn
BASE = os.path.expanduser(os.environ.get("ES_BASE", "~/bench/wt-review-tz6"))
BIN = os.environ.get("ESUYO_BIN", os.path.join(BASE, "target/debug/esuyo-server"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=19350 dbname=postgres user=agent")
s=Server(19355,"focus2").start(); pg=pgconn(); ec,pc=s.cur,pg.cursor()
def run(cur,sql):
    try:
        cur.execute(sql)
        try: return [tuple(str(x) for x in r) for r in cur.fetchall()],None
        except Exception: return [],None
    except Exception as e: return None,"%s %s"%(getattr(e,"sqlstate",None),str(e).splitlines()[0][:90])
def show(label,sql):
    a,ae=run(ec,sql); b,be=run(pc,sql)
    same=(ae==be and a==b)
    print(("OK  " if same else "MIS "),label,"| ES=",(ae or a),"| PG=",(be or b),flush=True)
for z in ["UTC","America/New_York","US/Alaska"]:
    run(ec,"SET TIME ZONE '%s'"%z); run(pc,"SET TIME ZONE '%s'"%z)
    for ts in ["1902-04-23 13:22:22+00","1850-01-01 00:00:00+00","2024-06-15 12:00:00+00"]:
        for f in ["millennium","century","decade"]:
            show("%s %s %s"%(z,f,ts[:10]),"SELECT date_trunc('%s',TIMESTAMPTZ '%s','%s')::text"%(f,ts,z))
run(ec,"SET TIME ZONE 'UTC'"); run(pc,"SET TIME ZONE 'UTC'")
for iv in ["interval '1 year 2 mons 3 days 04:05:06'","interval '1 year'","interval '12 mons'","interval '1 mon'","interval '1 day'","interval '365 days'","interval '1 year 2 mons'"]:
    show("epoch "+iv,"SELECT extract(epoch FROM %s)::text"%iv)
for z in ["localtime","LocalTime","LOCALTIME","localtimestamp"]:
    show("atz "+z,"SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '%s')::text"%z)
    show("show "+z,"SHOW TIME ZONE")
pg.close(); s.stop()
