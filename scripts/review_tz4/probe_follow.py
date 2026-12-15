#!/usr/bin/env python3
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timezone as TZ, timedelta as TD, date
from zoneinfo import ZoneInfo
s = Server(19614, "follow").start()
def txt(sql):
    r,e,_ = s.q(sql)
    if e: return f"ERR {e}"
    if r and isinstance(r,list) and r and isinstance(r[0],tuple):
        v=r[0][0]
        return v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v,DT) else v
    return r
def rows(sql):
    r,e,_ = s.q(sql); return r,e

print("=== Vancouver 2078 + other modern grid fails recheck ===")
for zn,insts in [
 ("America/Vancouver",[DT(2078,11,30,2,25,20,tzinfo=TZ.utc)]),
 ("America/Santa_Isabel",[DT(1953,5,27,22,12,23,tzinfo=TZ.utc)]),
 ("Europe/Oslo",[DT(1945,11,4,22,8,29,tzinfo=TZ.utc)]),
 ("Atlantic/Reykjavik",[DT(1967,11,13,10,56,8,tzinfo=TZ.utc)]),
 ("America/Coral_Harbour",[]),
]:
    zi=ZoneInfo(zn)
    for inst in insts:
        print(f" {zn} inst {inst} py={inst.astimezone(zi)} off={inst.astimezone(zi).utcoffset()} engine={txt(chr(83)+'ELECT (TIMESTAMPTZ '+chr(39)+inst.strftime('%Y-%m-%d %H:%M:%S')+'+00'+chr(39)+' AT TIME ZONE '+chr(39)+zn+chr(39)+')::text')}")
# Vancouver DST end 2078: first Sunday Nov 2078?
import calendar
print("2078-11 weekdays", [(d, calendar.day_name[date(2078,11,d).weekday()]) for d in range(1,8)])
print("vancouver offsets monthly 2078 py:")
zi=ZoneInfo("America/Vancouver")
for mo in range(1,13):
    inst=DT(2078,mo,15,12,tzinfo=TZ.utc); print(mo, inst.astimezone(zi), txt(f"SELECT (TIMESTAMPTZ '2078-{mo:02d}-15 12:00:00+00' AT TIME ZONE 'America/Vancouver')::text"))
for d in range(1,15):
    inst=DT(2078,11,d,9,0,tzinfo=TZ.utc)  # ~01:00 PST / transition day morning UTC
    qq = "SELECT (TIMESTAMPTZ '2078-11-%02d 09:00:00+00' AT TIME ZONE 'America/Vancouver')::text" % d
    print("2078-11-%02d 09Z py=%s engine=%s" % (d, inst.astimezone(zi), txt(qq)))
# Reykjavik around 1967-68
zi=ZoneInfo("Atlantic/Reykjavik")
for y in [1966,1967,1968,1969]:
    for mo,dd in [(1,15),(6,15),(11,15)]:
        inst=DT(y,mo,dd,12,tzinfo=TZ.utc)
        qq = "SELECT (TIMESTAMPTZ '%04d-%02d-%02d 12:00:00+00' AT TIME ZONE 'Atlantic/Reykjavik')::text" % (y,mo,dd)
        print("Reyk %s py=%s engine=%s" % (inst, inst.astimezone(zi), txt(qq)))
# Oslo 1945
zi=ZoneInfo("Europe/Oslo")
for inststr in ["1945-11-04 22:08:29","1945-06-15 12:00:00","1945-01-15 12:00:00","1944-06-15 12:00:00","1946-06-15 12:00:00"]:
    inst=DT.strptime(inststr,"%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ.utc)
    qq = "SELECT (TIMESTAMPTZ '" + inststr + "+00' AT TIME ZONE 'Europe/Oslo')::text"
    print("Oslo %s py=%s engine=%s" % (inststr, inst.astimezone(zi), txt(qq)))
# LMT examples
for zn,inststr in [("Europe/Amsterdam","1902-06-19 12:53:33"),("America/Port_of_Spain","1906-05-03 07:42:24"),("Asia/Aden","1920-03-08 13:36:51"),("Asia/Kathmandu","1900-06-15 12:00:00"),("Asia/Kolkata","1900-06-15 12:00:00"),("Asia/Kolkata","1906-06-15 12:00:00"),("Africa/Conakry","1900-06-15 12:00:00")]:
    zi=ZoneInfo(zn); inst=DT.strptime(inststr,"%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ.utc)
    qq = "SELECT (TIMESTAMPTZ '" + inststr + "+00' AT TIME ZONE '" + zn + "')::text"
    print("LMT %s %s py=%s off=%s engine=%s" % (zn, inststr, inst.astimezone(zi), inst.astimezone(zi).utcoffset(), txt(qq)))
    wall=inst.replace(tzinfo=None)
    qq2 = "SELECT (TIMESTAMP '" + inststr + "' AT TIME ZONE '" + zn + "')::text"
    print("  wall->inst py=%s engine=%s" % (wall.replace(tzinfo=zi,fold=0).astimezone(TZ.utc), txt(qq2)))

print("=== sql_standard negative time input ===")
for lit in ["-1-2 -3 -04:05:06","-1-2 3 04:05:06","1-2 -3 -04:05:06","-04:05:06","-1 day -12:00:00","1 mon -3 hours"]:
    print(f" {lit!r} => {txt('SELECT (interval '+chr(39)+lit+chr(39)+')::text')}  extract epoch={txt('SELECT extract(epoch FROM interval '+chr(39)+lit+chr(39)+')')}")
s.show("SET intervalstyle='sql_standard'")
for lit in ["-1-2 -3 -04:05:06","1-0 0 00:00:00"]:
    print(f" SS {lit!r} => {txt('SELECT (interval '+chr(39)+lit+chr(39)+')::text')}")
s.show("RESET intervalstyle")
# rendering mixed-sign intervals in pg style
for lit in ["1 mon -3 hours","-1 mon 3 hours","1 day -25 hours","-1 day 25 hours","1 year -14 mons"]:
    print(f" mixed {lit!r} => {txt('SELECT (interval '+chr(39)+lit+chr(39)+')::text')}")

print("=== to_char lowercase / other codes ===")
for fmt in ["yyyy-mm-dd hh24:mi:ss","YYYY-MM-DD TZ","tz","OF","TZ","of","TZH","tzh","HH24:MI:SS.MS","YYYY-MM-DD HH24:MI:SS.US","AM","am","PM","Day","day","DDD","WW","Q","RM","Mon","Month","DD Month YYYY"]:
    v=txt(f"SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', '{fmt}')")
    print(f" to_char fmt={fmt!r} => {v!r}")
s.show("SET TIME ZONE 'America/New_York'")
for fmt in ["yyyy-mm-dd hh24:mi:ss tz","YYYY-MM-DD HH24:MI:SS tz"]:
    print(f" NY to_char {fmt!r} => {txt('SELECT to_char(TIMESTAMPTZ '+chr(39)+'2024-01-15 17:00:00+00'+chr(39)+', '+chr(39)+fmt+chr(39)+')')!r}")
s.show("RESET TIME ZONE")
# to_date/to_timestamp with tz?
for sql in ["SELECT (to_timestamp('2024-01-15 12:00:00', 'YYYY-MM-DD HH24:MI:SS'))::text",
            "SELECT (to_timestamp(0))::text",
            "SELECT (to_date('2024-01-15','YYYY-MM-DD'))::text"]:
    print(sql,"=>",txt(sql))

print("=== DATE+interval type/truncation, DATE arithmetic ===")
for sql in ["SELECT (DATE '2024-03-09' + interval '1 day 12:00:00')::text",
            "SELECT pg_typeof(DATE '2024-03-09' + interval '1 day 12:00:00')",
            "SELECT (DATE '2024-03-09' + interval '12 hours')::text",
            "SELECT (DATE '2024-03-09' + interval '1 month 15 days')::text",
            "SELECT (DATE '2024-01-31' + interval '1 month')::text",
            "SELECT (interval '1 day' + DATE '2024-03-09')::text",
            "SELECT (DATE '2024-03-10' - DATE '2024-03-09')::text",
            "SELECT (DATE '2024-03-09' - interval '1 day 12:00:00')::text",
            "SELECT (DATE '2024-03-09' + 1)::text",
            "SELECT (DATE '2024-03-09' + 1.5)::text"]:
    r,e,d=s.q(sql); print(f"{sql} => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
# date column + interval in table, cast to timestamp?
s.show("CREATE TABLE dtab (d DATE, sym SYMBOL)")
s.show("INSERT INTO dtab VALUES ('2024-03-09','A')")
r,e=rows("SELECT (d + interval '1 day 12:00:00')::text, pg_typeof(d + interval '1 day') FROM dtab"); print("dtab date+iv",r,e)

print("=== TIMETZ column OID / storage ===")
s.show("CREATE TABLE ttz (tm TIMETZ, sym SYMBOL)")
s.show("INSERT INTO ttz VALUES ('06:30:15+05:30','A'),('06:30:15-05:00','B'),('06:30:15+00','C')")
r,e,d=s.q("SELECT tm, sym FROM ttz ORDER BY sym"); print(f"ttz select => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
r,e,d=s.q("SELECT (tm)::text, (tm + interval '1 hour')::text, pg_typeof(tm) FROM ttz ORDER BY sym"); print(f"ttz ops => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
r,e=rows("SELECT column_name,data_type,udt_name FROM information_schema.columns WHERE table_name='ttz'"); print("ttz info_schema",r,e)
r,e=rows("SELECT sym FROM ttz WHERE tm = TIMETZ '06:30:15+05:30'"); print("ttz where timetz +05:30 (PG: A only)",r,e)
r,e=rows("SELECT sym FROM ttz WHERE tm = TIME '06:30:15'"); print("ttz where time (all?)",r,e)

print("=== percentile_cont / percentile_disc over temporal ===")
s.show("CREATE TABLE med (tz TIMESTAMPTZ, ts TIMESTAMP, tm TIME, d DATE, px DOUBLE)")
s.show("INSERT INTO med VALUES (TIMESTAMPTZ '2024-01-15 12:00:00+00','2024-01-15 12:00:00','06:00:00','2024-01-15',1),(TIMESTAMPTZ '2024-01-15 13:00:00+00','2024-01-15 13:00:00','07:00:00','2024-01-16',2),(TIMESTAMPTZ '2024-01-15 14:00:00+00','2024-01-15 14:00:00','08:00:00','2024-01-17',100)")
for agg in ["percentile_cont(0.5) WITHIN GROUP (ORDER BY tz)","percentile_cont(0.5) WITHIN GROUP (ORDER BY ts)","percentile_cont(0.5) WITHIN GROUP (ORDER BY px)","percentile_disc(0.5) WITHIN GROUP (ORDER BY tz)","percentile_disc(0.5) WITHIN GROUP (ORDER BY ts)","mode() WITHIN GROUP (ORDER BY tz)"]:
    r,e,d=s.q(f"SELECT {agg} FROM med"); print(f"{agg} => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
    r,e,d=s.q(f"SELECT ({agg})::text FROM med"); print(f"  ::text => {r} {e}")

print("=== SET LOCAL then SET interaction (PG?) ===")
s.show("SET TIME ZONE 'UTC'")
s.show("BEGIN"); s.q("SET LOCAL TIME ZONE 'Asia/Kolkata'"); print(" in txn LOCAL Kolkata SHOW",rows("SHOW TIME ZONE"))
s.q("SET TIME ZONE 'America/New_York'"); print(" then SET NY SHOW",rows("SHOW TIME ZONE"))
s.q("COMMIT"); print(" after COMMIT (PG expectation unclear - observe)",rows("SHOW TIME ZONE"))
s.show("RESET TIME ZONE")
s.show("BEGIN"); s.q("SET TIME ZONE 'America/New_York'"); s.q("SET LOCAL TIME ZONE 'Asia/Kolkata'"); print(" SET NY then LOCAL Kolkata SHOW",rows("SHOW TIME ZONE"))
s.q("COMMIT"); print(" after COMMIT (PG: NY)",rows("SHOW TIME ZONE"))
s.show("RESET TIME ZONE")
# begin nested? SET LOCAL warning code in autocommit: capture notice?
r,e,d=s.q("SET LOCAL TIME ZONE 'America/New_York'"); print("autocommit SET LOCAL result",r,e,"SHOW",rows("SHOW TIME ZONE"))

print("=== startup ParameterStatus via raw conn info ===")
import psycopg as _pg
cc=_pg.connect(host="127.0.0.1",port=s.port,user="esuyo",password=PWD,dbname="esuyo",autocommit=True,connect_timeout=3, options="-c timezone=America/New_York")
try:
    print(" info attrs:", [a for a in dir(cc.info) if not a.startswith('_')])
    for name in ["timezone","TimeZone","intervalstyle","datestyle","server_encoding","client_encoding"]:
        try: print(f"  param {name} = {cc.info.parameter_status(name)!r}")
        except Exception as ex: print(f"  param {name} err {ex}")
    cu=cc.cursor(); cu.execute("SHOW TIME ZONE"); print(" SHOW",cu.fetchall())
    cu.execute("SET TIME ZONE 'Asia/Kolkata'"); cu.execute("SHOW TIME ZONE"); print(" SHOW after SET",cu.fetchall())
    for name in ["timezone"]:
        try: print(f"  after SET param {name} = {cc.info.parameter_status(name)!r}")
        except Exception as ex: print("  err",ex)
except Exception as ex: print("startup err",ex)
cc.close()

print("=== time_bucket day/week/month on tstz in session zone (NY) detail ===")
s.show("SET TIME ZONE 'America/New_York'")
for qq in ["SELECT (time_bucket('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00'))::text",
           "SELECT (time_bucket('1 day', TIMESTAMPTZ '2024-11-04 04:30:00+00'))::text",
           "SELECT (date_trunc('day', TIMESTAMPTZ '2024-11-04 04:30:00+00'))::text",
           "SELECT (time_bucket('1 week', TIMESTAMPTZ '2024-11-06 12:00:00+00'))::text",
           "SELECT (time_bucket('1 month', TIMESTAMPTZ '2024-11-15 12:00:00+00'))::text",
           "SELECT (time_bucket('1 day', TIMESTAMP '2024-11-03 04:30:00'))::text",
           "SELECT pg_typeof(time_bucket('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00'))",
           "SELECT pg_typeof(time_bucket('1 day', TIMESTAMP '2024-11-03 04:30:00'))"]:
    print(qq,"=>",txt(qq))
s.show("RESET TIME ZONE")
# xbar
for qq in ["SELECT (xbar('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00'))::text"]:
    print(qq,"=>",txt(qq))
summary("follow")
s.stop()
