#!/usr/bin/env python3
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timezone as TZ, date
s = Server(19618, "mini").start()
def txt(sql):
    r,e,_ = s.q(sql)
    if e: return f"ERR {e}"
    if r and isinstance(r,list) and r and isinstance(r[0],tuple):
        v=r[0][0]
        return v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v,DT) else v
    return r
def rows(sql):
    r,e,_ = s.q(sql); return r,e

print("=== sql_standard Y-M D time parsing variants ===")
for lit in ["1-2 3 04:05:06","1-2 -3 -04:05:06","1-2 3 -04:05:06","1-2 -3 04:05:06","0-1 0 -01:00:00","0-1 1 -01:00:00","-0-1 -1 -01:00:00","1-0 0 12:34","1-0 0 12:34:56","-12:34:56"]:
    print(f" {lit!r} => text={txt('SELECT (interval '+chr(39)+lit+chr(39)+')::text')!r} epoch={txt('SELECT extract(epoch FROM interval '+chr(39)+lit+chr(39)+')')}")
print(" expected epochs: 1-2 3 04:05:06 = (14*30+3)*86400+14706=36561906? compute in head; -04:05:06 with -3d => -(423*86400)-14706")

print("=== to_char on tstz in NY session (session zone?) ===")
s.show("SET TIME ZONE 'America/New_York'")
for fmt in ["YYYY-MM-DD HH24:MI:SS","YYYY-MM-DD HH24:MI:SS TZ","HH24","DD"]:
    print(f" fmt={fmt!r} => {txt('SELECT to_char(TIMESTAMPTZ '+chr(39)+'2024-01-15 17:00:00+00'+chr(39)+', '+chr(39)+fmt+chr(39)+')')!r} (PG expect 2024-01-15 12:00:00 EST)")
print(" ::text control =>",txt("SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text"))
s.show("RESET TIME ZONE")

print("=== PK tstz keyed upsert offsetless (NY) ===")
s.show("CREATE TABLE pktz (tz TIMESTAMPTZ PRIMARY KEY, sym SYMBOL, px DOUBLE)")
s.show("SET TIME ZONE 'America/New_York'")
r,e=rows("INSERT INTO pktz VALUES ('2024-01-15 12:00:00','A',1)"); print("insert offsetless NY",r,e)
r,e=rows("INSERT INTO pktz VALUES (TIMESTAMPTZ '2024-01-15 17:00:00+00','B',2) ON CONFLICT (tz) DO UPDATE SET px = pktz.px + EXCLUDED.px RETURNING sym,px"); print("upsert same instant 17Z (=12NY)",r,e)
r,e=rows("SELECT sym,px,(tz)::text FROM pktz"); print("pktz NY read",r,e)
s.show("RESET TIME ZONE")
r,e=rows("SELECT sym,px,(tz)::text FROM pktz"); print("pktz UTC read",r,e)

print("=== ASOF / LATEST / WINDOW JOIN tstz (NY fall) ===")
s.show("CREATE TABLE lz (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO lz VALUES (TIMESTAMPTZ '2024-11-03 04:30:00+00','A',1),(TIMESTAMPTZ '2024-11-03 05:30:00+00','A',2),(TIMESTAMPTZ '2024-11-03 06:30:00+00','A',3)")
s.show("CREATE TABLE rz (tz TIMESTAMPTZ, sym SYMBOL, bid DOUBLE)")
s.show("INSERT INTO rz VALUES (TIMESTAMPTZ '2024-11-03 05:00:00+00','A',100),(TIMESTAMPTZ '2024-11-03 06:00:00+00','A',200)")
for sql in ["SELECT lz.px, rz.bid FROM lz ASOF JOIN rz ON lz.sym=rz.sym ORDER BY lz.px",
            "SELECT px FROM lz LATEST ON tz PARTITION BY sym",
            "SELECT lz.px, COUNT(*) FROM lz WINDOW JOIN rz ON (lz.sym=rz.sym) RANGE BETWEEN 1h PRECEDING AND 1h FOLLOWING ORDER BY lz.px"]:
    r,e=rows(sql); print(sql[:90],"=>",r,e)

print("=== window RANGE over DATE / TIMESTAMP with interval FOLLOWING etc ===")
s.show("CREATE TABLE wr2 (d DATE, ts TIMESTAMP, px DOUBLE)")
s.show("INSERT INTO wr2 VALUES ('2024-01-01','2024-01-01 00:00:00',1),('2024-01-03','2024-01-03 00:00:00',2),('2024-01-10','2024-01-10 00:00:00',3)")
for sql in ["SELECT px, sum(px) OVER (ORDER BY d RANGE BETWEEN interval '2 days' PRECEDING AND CURRENT ROW) FROM wr2 ORDER BY d",
            "SELECT px, sum(px) OVER (ORDER BY ts RANGE BETWEEN interval '2 days' PRECEDING AND CURRENT ROW) FROM wr2 ORDER BY ts"]:
    r,e=rows(sql); print(sql[:100],"=>",r,e)

print("=== xbar tstz type ===")
s.show("SET TIME ZONE 'America/New_York'")
for sql in ["SELECT pg_typeof(xbar('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00'))",
            "SELECT (xbar('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00'))::text",
            "SELECT (xbar('1 hour', TIMESTAMPTZ '2024-11-03 05:30:00+00'))::text"]:
    r,e,d=s.q(sql); print(sql,"=>",r,e,"desc",[(x.name,x.type_code) for x in d] if d else None)
s.show("RESET TIME ZONE")

print("=== intervalstyle/datestyle invalid + SHOW after ===")
for sql in ["SET intervalstyle='bogus'","SET datestyle='bogus'","SET intervalstyle='ISO_8601'"]:
    r,e=rows(sql); r2,_=rows("SHOW "+("intervalstyle" if "interval" in sql else "datestyle")); print(sql,"=>",e,"SHOW",r2)
    s.q("RESET intervalstyle"); s.q("RESET datestyle")

print("=== extract week/epoch etc interval ===")
for f in ["week","day","days","epoch","timezone_hour"]:
    print(f, txt("SELECT extract("+f+" FROM interval '14 days 02:00:00')"))

print("=== DATE generateseries type (PG promotes date->timestamp?) ===")
r,e,d=s.q("SELECT ts FROM generate_series(DATE '2024-01-01', DATE '2024-01-03', interval '1 day') AS s(ts)")
print("gs date =>",r,e,[(x.name,x.type_code) for x in d] if d else None)

print("=== binary protocol interval months field via psycopg (query protocol, not COPY) ===")
import psycopg as _pg
for binary in [True,False]:
    cc=_pg.connect(host="127.0.0.1",port=s.port,user="esuyo",password=PWD,dbname="esuyo",autocommit=True)
    cu=cc.cursor(binary=binary)
    cu.execute("SELECT interval '1 year 2 mons 3 days 04:05:06.123456'")
    print(f" binary={binary} interval query => {cu.fetchall()} desc={[(x.name,x.type_code) for x in cu.description]}")
    cu.execute("SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00', TIME '06:30:15', DATE '2024-01-15', TIMETZ '06:30:15+05:30'")
    print(f" binary={binary} temporals => {cu.fetchall()} desc={[(x.name,x.type_code) for x in cu.description]}")
    cc.close()
summary("mini")
s.stop()
