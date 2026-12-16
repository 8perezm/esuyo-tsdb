#!/usr/bin/env python3
"""Wire-format/client decoding checks for review-tz6.

Checks binary and text result formats, parameter OIDs and pg_typeof for
timestamptz/timetz/interval/date via psycopg3 and asyncpg against esuyo.
"""
import os, sys, asyncio
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
sys.path.insert(0, os.environ.get("PYLIB2", os.path.expanduser("~/bench/tools/pylib")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import Server, PWD
import psycopg
import asyncpg

BASE=os.path.expanduser(os.environ.get("ES_BASE","~/bench/wt-review-tz6"))
BIN=os.environ.get("ESUYO_BIN",os.path.join(BASE,"target/debug/esuyo-server"))
PORT=19357
s=None
if not os.environ.get("WIRE_EXTERNAL"):
    s=Server(PORT,"wire").start()

EXPRS=[
 ("timestamptz","SELECT pg_typeof(TIMESTAMPTZ '2024-06-15 12:00:00+00')::text, TIMESTAMPTZ '2024-06-15 12:00:00+00'"),
 ("timestamptz",  "SELECT pg_typeof(to_timestamp(0))::text, to_timestamp(0)"),
 ("timestamptz",  "SELECT pg_typeof(to_timestamp(0.5))::text, to_timestamp(0.5)"),
 ("date","SELECT pg_typeof(DATE '2024-06-15')::text, DATE '2024-06-15'"),
 ("interval","SELECT pg_typeof(interval '1 day 02:03:04')::text, interval '1 day 02:03:04'"),
 ("time","SELECT pg_typeof(TIME '12:34:56')::text, TIME '12:34:56'"),
]
print("=== psycopg3 (extended protocol, binary codecs) ===",flush=True)
with psycopg.connect(host="127.0.0.1",port=PORT,user="esuyo",password=PWD,
                     dbname="esuyo",autocommit=True) as c:
    for label,sql in EXPRS:
        try:
            c.execute("SET TIME ZONE 'America/New_York'")
            r=c.execute(sql).fetchone()
            print("PSY %-12s %r types=%r"%(label,r,[type(x).__name__ for x in r]),flush=True)
        except Exception as e:
            print("PSY %-12s ERR %s %s"%(label,getattr(e,"sqlstate",None),str(e).splitlines()[0][:100]),flush=True)
    # forced text format via simple protocol / text cast
    for label,sql in [("timestamptz-text","SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text"),
                      ("interval-text","SELECT (interval '1 day 02:03:04')::text"),
                      ("date-text","SELECT (DATE '2024-06-15')::text")]:
        try:
            r=c.execute(sql).fetchone()
            print("PSY %s %r"%(label,r),flush=True)
        except Exception as e:
            print("PSY %s ERR %s"%(label,str(e)[:100]),flush=True)
    # parameter OID round-trip (extended protocol typed params)
    for label,val,oid in [("date","2024-06-15",1082),("timestamptz","2024-06-15 12:00:00+00",1184),
                          ("interval","1 day 02:03:04",1186),("time","12:34:56",1083)]:
        try:
            r=c.execute("SELECT pg_typeof(%s)::text, %s::text",(val,val)).fetchone()
            print("PSY PARAM %-12s oid_sent=%d -> %r"%(label,oid,r),flush=True)
        except Exception as e:
            print("PSY PARAM %-12s ERR %s"%(label,str(e)[:100]),flush=True)

async def go():
    print("=== asyncpg (binary codecs) ===",flush=True)
    conn=await asyncpg.connect(host="127.0.0.1",port=PORT,user="esuyo",password=PWD,
                               database="esuyo",server_settings={"timezone":"America/New_York"})
    for label,sql in EXPRS:
        try:
            r=await conn.fetchrow(sql)
            print("ASP %-12s %r types=%r"%(label,tuple(r),[type(x).__name__ for x in r]),flush=True)
        except Exception as e:
            print("ASP %-12s ERR %s"%(label,str(e).splitlines()[0][:100]),flush=True)
    await conn.close()
try:
    asyncio.run(go())
except Exception as e:
    print("ASYNC FAILED:",str(e)[:200],flush=True)
if s: s.stop()
