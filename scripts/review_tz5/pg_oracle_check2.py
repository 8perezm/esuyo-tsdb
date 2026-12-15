#!/usr/bin/env python3
import sys
sys.path.insert(0, "/home/agent/bench/pyclient")
import psycopg
c = psycopg.connect("host=127.0.0.1 port=19750 dbname=postgres user=agent", autocommit=True)
cur = c.cursor()
def run(q):
    try:
        cur.execute(q)
        try: return repr(cur.fetchall())
        except Exception: return "cmd"
    except Exception as e:
        return "ERR %s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:100])
def setz(z):
    print("SET", z, "->", run("set timezone='%s'" % z), "SHOW", run("show timezone"))
for q in [
 "select (timestamp '2024-11-03 01:30:00' at time zone 'America/New_York')::text",
 "select (timestamp '2024-03-10 02:30:00' at time zone 'America/New_York')::text",
 "select (timestamp '2024-10-27 01:30:00' at time zone 'Europe/Dublin')::text",
 "select (timestamptz '2024-01-01 00:00:00 UTC+3')::text",
 "select (timestamptz '2024-01-01 00:00:00 +05:30')::text",
 "select (timestamptz '2024-01-01 00:00:00 America/New_York')::text",
 "select (timestamptz '2024-01-01 00:00:00-0500')::text",
 "select (timestamptz '2024-01-01 00:00:00 +0530')::text",
 "select make_timestamptz(2024,11,3,1,30,0,'America/New_York')::text",
 "select to_timestamp(0)::text",
 "select (timestamptz '2024-03-10 06:30:00+00')::date::text",
]:
    print("Q", q, "=>", run(q))
for z in ["UTC+3","<+05>-05","+05","05:30","-0500","EST5EDT,M3.2.0,M11.1.0","Z","Factory","GMT","EST","CET"]:
    setz(z)
c.close()
