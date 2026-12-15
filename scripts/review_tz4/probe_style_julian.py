#!/usr/bin/env python3
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
import psycopg
s = Server(19616, "stylejul").start()
pg = psycopg.connect("host=127.0.0.1 port=19600 dbname=postgres user=miguel", autocommit=True)
pc = pg.cursor()
def q(cur, sql):
    try:
        cur.execute(sql)
        return [tuple(str(x) for x in r) for r in cur.fetchall()], None
    except Exception as e:
        return None, f"{getattr(e,'sqlstate',None)} {str(e).splitlines()[0][:120]}"

print("=== intervalstyle with correct PG syntax (SET = 'value') ===")
ivs = ["interval '1 year 2 mons 3 days 04:05:06'","interval '-1 day -12:00:00'",
       "interval '1 mon -3 hours'","interval '14 mons'","interval '25:00:00'","interval '1 year'"]
for st in ["postgres","postgres_verbose","sql_standard","iso_8601"]:
    a=q(s.cur,f"SET intervalstyle = '{st}'"); b=q(pc,f"SET intervalstyle = '{st}'")
    for iv in ivs:
        er,ee=q(s.cur,f"SELECT ({iv})::text"); pr,pe=q(pc,f"SELECT ({iv})::text")
        mark = "OK " if (er==pr and not ee and not pe) else "DIFF"
        print(f"{mark} {st:16s} {iv:48s} ES={er or ee} PG={pr or pe}")
q(s.cur,"RESET intervalstyle"); q(pc,"RESET intervalstyle")

print("=== julian by session zone (instant 2024-11-03 05:30+00) ===")
for z in ["UTC","America/New_York","Asia/Kolkata","Asia/Shanghai","Europe/London"]:
    q(s.cur,f"SET TIME ZONE '{z}'"); q(pc,f"SET TIME ZONE '{z}'")
    er,ee=q(s.cur,"SELECT extract(julian from TIMESTAMPTZ '2024-11-03 05:30:00+00')::text, (TIMESTAMPTZ '2024-11-03 05:30:00+00')::text")
    pr,pe=q(pc,"SELECT extract(julian from TIMESTAMPTZ '2024-11-03 05:30:00+00')::text, (TIMESTAMPTZ '2024-11-03 05:30:00+00')::text")
    print(f"z={z:18s} ES={er or ee} PG={pr or pe}")
    er,ee=q(s.cur,"SELECT extract(julian from TIMESTAMP '2024-11-03 01:30:00')::text")
    pr,pe=q(pc,"SELECT extract(julian from TIMESTAMP '2024-11-03 01:30:00')::text")
    print(f"   naive  ES={er or ee} PG={pr or pe}")
q(s.cur,"RESET TIME ZONE"); q(pc,"RESET TIME ZONE")
pg.close(); s.stop()
