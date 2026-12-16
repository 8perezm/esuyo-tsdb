#!/usr/bin/env python3
"""Inspect RowDescription type OIDs and typed-parameter handling."""
import os, sys
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import Server, PWD
import psycopg
BASE=os.path.expanduser(os.environ.get("ES_BASE","~/bench/wt-review-tz6"))
BIN=os.environ.get("ESUYO_BIN",os.path.join(BASE,"target/debug/esuyo-server"))
s=Server(19358,"oids").start()
with psycopg.connect(host="127.0.0.1",port=19358,user="esuyo",password=PWD,
                     dbname="esuyo",autocommit=True) as c:
    for label,sql in [("timestamptz","SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00'"),
                      ("interval","SELECT interval '1 day 02:03:04'"),
                      ("date","SELECT DATE '2024-06-15'"),
                      ("time","SELECT TIME '12:34:56'"),
                      ("text","SELECT 'abc'::text"),
                      ("to_timestamp","SELECT to_timestamp(0)")]:
        cur=c.execute(sql)
        d=cur.description[0]
        print("OID %-12s type_code=%s"%(label,d.type_code),flush=True)
    # typed parameter via psycopg with explicit cast (server infers unknown param)
    import datetime as dt
    for label,val,sql in [
       ("date","2024-06-15","SELECT pg_typeof(%s)::text"),
       ("datetime","2024-06-15", "SELECT pg_typeof(%s::date)::text"),
    ]:
        try:
            r=c.execute("SELECT pg_typeof(%s)::text",(val,)).fetchone()
            print("PARAM str %-10s -> %r"%(label,r),flush=True)
        except Exception as e: print("PARAM ERR",e,flush=True)
    # explicit typed parameter using psycopg.sql.Literal
    try:
        r=c.execute("SELECT pg_typeof(%s)::text, pg_typeof(%s)::text",
                    (dt.date(2024,6,15), dt.timedelta(days=1))).fetchone()
        print("PARAM typed date/timedelta ->",r,flush=True)
    except Exception as e: print("PARAM typed ERR",str(e)[:150],flush=True)
s.stop()
