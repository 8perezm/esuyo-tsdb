#!/usr/bin/env python3
# New-defect hunt round 3. Port 19613.
import os, sys, struct
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timezone as TZ, timedelta as TD, date, time as DTime
from zoneinfo import ZoneInfo

s = Server(19613, "new2").start()
def txt(sql):
    r,e,_ = s.q(sql)
    if e: return f"ERR {e}"
    if r and isinstance(r,list) and r and isinstance(r[0],tuple):
        v=r[0][0]
        return v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v,DT) else v
    return r
def rows(sql):
    r,e,_ = s.q(sql); return r,e
def showq(label, sql):
    r,e,d = s.q(sql)
    print(f"{label}: {sql} => {r} err={e} desc={[(x.name,x.type_code) for x in d] if d else None}", flush=True)
    return r,e,d

print("=== to_char TZ/OF/tz/tzh/tzm ===")
s.show("SET TIME ZONE 'America/New_York'")
for sql in [
 "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'YYYY-MM-DD HH24:MI:SS TZ')",
 "SELECT to_char(TIMESTAMPTZ '2024-06-15 12:00:00+00', 'YYYY-MM-DD HH24:MI:SS TZ')",
 "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'YYYY-MM-DD HH24:MI:SS OF')",
 "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'tz')",
 "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'TZH:TZM')",
 "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:30:00+00', 'HH24:MI TZH TZM')",
 "SELECT to_char(TIMESTAMP '2024-01-15 12:00:00', 'YYYY-MM-DD HH24:MI:SS TZ')",
 "SELECT to_char(DATE '2024-01-15', 'YYYY-MM-DD')",
 "SELECT to_char(TIME '06:30:15', 'HH24:MI:SS')",
 "SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'Day, Month DD YYYY HH24:MI')",
 "SELECT to_char(interval '1 day 2:03:04', 'HH24:MI:SS')",
]:
    print(sql,"=>",txt(sql))
s.show("SET TIME ZONE 'Asia/Kolkata'")
for sql in ["SELECT to_char(TIMESTAMPTZ '2024-01-15 00:00:00+00', 'YYYY-MM-DD HH24:MI TZ OF')",
            "SELECT to_char(TIMESTAMPTZ '2024-01-15 00:00:00+00', 'TZH:TZM')"]:
    print(sql,"=>",txt(sql))
s.show("RESET TIME ZONE")
for sql in ["SELECT to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00', 'TZ OF')",
            "SELECT to_char(TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'America/New_York', 'TZ')"]:
    print(sql,"=>",txt(sql))

print("=== SET intervalstyle / interval output styles ===")
for style in ["postgres","postgres_verbose","sql_standard","iso_8601","bogus"]:
    r,e=rows(f"SET intervalstyle = '{style}'"); print(f"SET intervalstyle {style} => {r} {e}")
    r,e=rows("SHOW intervalstyle"); print(" SHOW intervalstyle =>",r,e)
    for sql in ["SELECT (interval '1 year 2 mons 3 days 04:05:06')::text",
                "SELECT (interval '-1 day -12:00:00')::text",
                "SELECT (interval '1 mon -3 hours')::text",
                "SELECT (interval '14 mons')::text"]:
        print(f"  style={style} {sql} => {txt(sql)}")
    s.show("RESET intervalstyle")
# also Datestyle? SET datestyle
for style in ["ISO","SQL","Postgres","German","ISO, MDY","bogus"]:
    r,e=rows(f"SET datestyle = '{style}'"); print(f"SET datestyle {style} => {r} {e}")
    r,e=rows("SHOW datestyle"); print(" SHOW datestyle =>",r,e)
    print("  tstz::text =>",txt("SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text"))
    print("  date::text =>",txt("SELECT (DATE '2024-01-15')::text"))
    s.show("RESET datestyle")

print("=== interval input spellings ===")
lits = [
 ("1 year 2 mons -3 days","1 year 2 mons -3 days"),
 ("1 year 2 mons 3 days","1 year 2 mons 3 days"),
 ("@ 1 year 2 mons ago","-1 year -2 mons"),
 ("1-2","1 year 2 mons"),
 ("-1-2","-1 year -2 mons"),
 ("1-2 3 04:05:06","1 year 2 mons 3 days 04:05:06"),
 ("P1Y2M3DT4H5M6.789S","1 year 2 mons 3 days 04:05:06.789"),
 ("-P1Y2M","-1 year -2 mons"),  # PG? ISO negative?
 ("P1W","7 days"),
 ("PT0.5S","00:00:00.5"),
 ("1.5 hours ago","-01:30:00"),
 ("2 weeks","14 days"),
 ("25:00:00","1 day 01:00:00"),
 ("100:00:00","4 days 04:00:00"),
 ("1.5 months","1 mon 15 days"),
 ("-0.5 days","-12:00:00"),
 ("0.5 months","15 days"),
 ("1 millennium","1000 years"),
 ("1 century","100 years"),
 ("1 decade 5 years","15 years"),
 ("3 days +04:05:06","3 days 04:05:06"),
 ("1 day 12:34","1 day 12:34:00"),
 ("12:34","12:34:00"),
 ("1h","01:00:00"),
 ("1d","1 day"),
 ("1y2m","ERR"),  # probably not PG
 ("2024-01-15","ERR"), # as interval? PG rejects?
 ("1 year 2 mons 3 days 4 hours 5 minutes 6.789 seconds","1 year 2 mons 3 days 04:05:06.789"),
 ("@ 1 day ago","-1 day"),
 ("1 mon ago","-1 mon"),
 ("2 mons ago","-2 mons"),
]
for lit,exp in lits:
    v=txt(f"SELECT (interval '{lit}')::text"); print(f"INLIT {lit!r} => {v!r} exp~{exp!r}")
    if exp!="ERR": check(f"inlit {lit!r}", v==exp, f"actual={v!r} exp={exp!r}")
# sql_standard style with signs per field: '1-2 +3 +04:05:06' etc via SET then input?
s.show("SET intervalstyle = 'sql_standard'")
for lit in ["1-2","1-2 3 04:05:06","-1-2 -3 -04:05:06","+1-2"]:
    print(f" SSIN {lit!r} => {txt('SELECT (interval '+chr(39)+lit+chr(39)+')::text')}")
s.show("RESET intervalstyle")
# interval input via cast from text param / '...'::interval same?
print(" cast interval =>",txt("SELECT ('1 year 2 mons -3 days'::interval)::text"))

print("=== interval arithmetic/compare/justify/age/make/extract exhaustive ===")
cases=[
 ("SELECT (interval '1 month' + interval '1 day')::text","1 mon 1 day"),
 ("SELECT (interval '1 day' - interval '1 month')::text","-1 mon 1 day"), # PG keeps fields separate: -1 mon +1 day? -1 mon 1 day?? PG: '-1 mon 1 day' yes?
 ("SELECT (interval '1 year' = interval '12 months')","t"),
 ("SELECT (interval '1 month' = interval '30 days')","t"), # PG equality converts month=30d
 ("SELECT (interval '1 month' > interval '30 days 1 second')","f"),
 ("SELECT (interval '1 day' < interval '25 hours')","t"),
 ("SELECT (interval '1 day' / interval '1 hour')","24"),  # PG interval/interval -> double? 1 day / 1h =24
 ("SELECT (interval '2 days' / 4)::text","12:00:00"),
 ("SELECT (4 * interval '1 day 12:00:00')::text","6 days"),
 ("SELECT (interval '1 day' * -1)::text","-1 day"),
 ("SELECT (justify_days(interval '30 days'))::text","1 mon"),
 ("SELECT (justify_days(interval '-30 days'))::text","-1 mon"),
 ("SELECT (justify_hours(interval '24 hours'))::text","1 day"),
 ("SELECT (justify_hours(interval '-24 hours'))::text","-1 day"),
 ("SELECT (justify_minutes(interval '90 seconds'))::text","00:01:30"), # identity-ish?
 ("SELECT (justify_interval(interval '1 mon -1 day'))::text","29 days"), # 30-1?
 ("SELECT (justify_interval(interval '-1 mon 1 day'))::text","-29 days"),
 ("SELECT (justify_interval(interval '400 days 10000 hours'))::text",None),
 ("SELECT extract(epoch FROM interval '1 year')","31536000"), # 12*30d
 ("SELECT extract(epoch FROM interval '1 month')","2592000"),
 ("SELECT extract(epoch FROM interval '-1 day')","-86400"),
 ("SELECT extract(days FROM interval '1 year 2 mons 3 days 04:05:06')","3"),
 ("SELECT extract(year FROM interval '-1 year 2 mons')","-1"), # PG trunc towards? interval fields signed separately: -1yr +2mo => year -1?
 ("SELECT extract(month FROM interval '-1 year 2 mons')","2"),
 ("SELECT extract(quarter FROM interval '1 year 2 mons')",None),
 ("SELECT extract(week FROM interval '14 days')","2"),
 ("SELECT extract(century FROM interval '-150 years')",None),
 ("SELECT (age(TIMESTAMP '2001-04-10', TIMESTAMP '1957-06-13'))::text","43 years 9 mons 28 days"), # PG doc example, with time 0
 ("SELECT (age(TIMESTAMP '2024-03-31', TIMESTAMP '2024-02-29'))::text","1 mon 2 days"),
 ("SELECT (make_interval(weeks=>2, days=>3))::text","17 days"),
 ("SELECT (make_interval(months=>14))::text","1 year 2 mons"),
 ("SELECT (make_interval(hours=>25))::text","1 day 01:00:00"), # PG make_interval does not justify hours? PG: 25:00:00 ? Actually PG make_interval just sets fields: '25:00:00' ? need check
 ("SELECT (make_interval(mins=>90))::text","01:30:00"),
 ("SELECT (make_interval(secs=>1.5))::text","00:00:01.5"),
 ("SELECT (make_interval(years=>1, secs=>3661))::text","1 year 01:01:01"),
]
for sql,exp in cases:
    r,e=rows(sql); v=r[0][0] if r else None
    print(f"INTX {sql} => {v!r} err={e} exp~{exp!r}")
    if exp and exp not in ("t","f"):
        check(f"intx {sql[:60]}", str(v)==exp, f"actual={v!r} exp={exp}")
    elif exp in ("t","f"):
        check(f"intx {sql[:60]}", v==(exp=="t"), f"{v!r}")

print("=== tstz/date/timestamp + interval DST ===")
# PG semantics: months/days calendar in session zone (for tstz) / wall (timestamp,date->timestamp), time absolute.
def dst(sql, zone=None):
    if zone: s.show(f"SET TIME ZONE '{zone}'")
    v=txt(sql); print(f"DST {zone} {sql} => {v}")
    if zone: s.show("RESET TIME ZONE")
    return v
for zone,base,exprs in [
 ("America/New_York","2024-03-09 12:00:00-05",["1 day","24 hours","1 month","2 days","1 day 12:00:00","12:00:00"]),
 ("America/New_York","2024-11-02 12:00:00-04",["1 day","24 hours","1 month"]),
 ("Australia/Lord_Howe","2024-10-05 12:00:00+10:30",["1 day","24 hours"]),
 ("Pacific/Chatham","2024-09-28 12:00:00+12:45",["1 day","24 hours"]),
 ("Pacific/Apia","2011-12-29 12:00:00-10",["1 day","24 hours","2 days"]),
]:
    for expr in exprs:
        dst(f"SELECT (TIMESTAMPTZ '{base}' + interval '{expr}')::text", zone)
# date + interval: returns timestamp; '1 day' vs '24 hours' same for date? PG date+interval -> timestamp midnight + interval (days calendar date, hours absolute on naive) same result?
for zone in ["America/New_York",None]:
    for expr in ["1 day","24 hours","1 month","1 day 12:00:00"]:
        dst(f"SELECT (DATE '2024-03-09' + interval '{expr}')::text", zone)
        dst(f"SELECT pg_typeof(DATE '2024-03-09' + interval '{expr}')", zone)
# timestamp + interval, interval + tstz commutativity
for sql in ["SELECT (interval '1 day' + TIMESTAMPTZ '2024-03-09 12:00:00-05')::text",
            "SELECT (TIMESTAMPTZ '2024-03-09 12:00:00-05' - interval '1 day')::text",
            "SELECT (TIMESTAMPTZ '2024-03-11 12:00:00-04' - TIMESTAMPTZ '2024-03-09 12:00:00-05')::text",
            "SELECT (TIMESTAMPTZ '2024-03-11 12:00:00-04' - TIMESTAMP '2024-03-09 12:00:00')::text"]:
    dst(sql,"America/New_York")

print("=== TIME / TIMETZ ===")
for sql in [
 "SELECT (TIME '23:59:59' + interval '2 seconds')::text",
 "SELECT (TIME '24:00:00' + interval '1 second')::text", # PG wraps to 00:00:01?
 "SELECT (TIME '00:00:00' - interval '1 second')::text", # wraps 23:59:59
 "SELECT (TIME '06:30:15' + interval '1 day')::text", # wraps same time
 "SELECT (TIME '06:30:15' + interval '25 hours')::text",
 "SELECT (TIME '06:30:15' - TIME '07:30:15')::text",
 "SELECT pg_typeof(TIMETZ '06:30:15+05:30')",
 "SELECT (TIMETZ '06:30:15+05:30')::text",
 "SELECT (TIMETZ '06:30:15+05:30')::time::text",
 "SELECT pg_typeof('06:30:15+05:30'::timetz)",
 "SELECT (TIME '06:30:15+05:30')::text",
 "SELECT ('06:30:15+05:30'::time)::text",
 "SELECT extract(hour FROM TIME '24:00:00')",
 "SELECT extract(epoch FROM TIME '06:00:00')",
 "SELECT (TIME '24:00:00')::text",
 "SELECT (TIME '24:00:00' = TIME '00:00:00')",
 "SELECT (TIME '06:00:00' AT TIME ZONE 'America/New_York')::text", # PG timetz at time zone? time AT TIME ZONE zone -> timetz
 "SELECT pg_typeof(TIME '06:00:00' AT TIME ZONE 'America/New_York')",
 "SELECT (timezone('America/New_York', TIME '06:00:00'))::text",
 "SELECT pg_typeof(timezone('America/New_York', TIME '06:00:00'))",
 "SELECT (TIMETZ '06:00:00+00' AT TIME ZONE 'America/New_York')::text",
 "SELECT (TIME '06:00:00' + interval '1 month')::text", # PG: months ignored? time+interval ignores month/day? Actually PG adds days *24h wrap, months ignored?
 "SELECT (TIME '06:00:00' + interval '1 day')::text",
 "SELECT (interval '1 day' + TIME '06:00:00')::text",
]:
    r,e=rows(sql); print(f"TIME {sql} => {r} {e}")
# timetz in table?
for sql in ["CREATE TABLE ttz (tm TIMETZ, sym SYMBOL)","CREATE TABLE ttz2 (tm TIME WITH TIME ZONE, sym SYMBOL)"]:
    r,e=rows(sql); print(f"TIMETZDDL {sql} => {r} {e}")
r,e=rows("SELECT column_name,data_type,udt_name FROM information_schema.columns WHERE table_name='ttz'"); print("ttz cols",r,e)
r,e=rows("INSERT INTO ttz VALUES ('06:30:15+05:30','A')"); print("ttz insert",r,e)
r,e=rows("SELECT (tm)::text,sym FROM ttz"); print("ttz read",r,e)
# TIME arithmetic via table rows, wrap in UPDATE
s.show("SET TIME ZONE 'America/New_York'")
for sql in ["SELECT (TIME '01:30:00' AT TIME ZONE 'America/New_York')::text"]:
    print(sql,txt(sql))
s.show("RESET TIME ZONE")

print("=== generate_series various ===")
for sql in [
 "SELECT ts FROM generate_series(DATE '2024-01-01', DATE '2024-01-05', interval '1 day') AS s(ts)",
 "SELECT pg_typeof(ts) FROM generate_series(DATE '2024-01-01', DATE '2024-01-05', interval '1 day') AS s(ts) LIMIT 1",
 "SELECT ts FROM generate_series(DATE '2024-01-01', DATE '2024-03-01', interval '1 month') AS s(ts)",
 "SELECT ts::text FROM generate_series(TIME '06:00:00', TIME '08:00:00', interval '30 minutes') AS s(ts)",
 "SELECT ts FROM generate_series(TIMESTAMPTZ '2024-01-15 00:00:00+00', TIMESTAMPTZ '2024-01-15 05:00:00+00', interval '0') AS s(ts)",
 "SELECT r FROM generate_series(10,1,-2) AS s(r)",
 "SELECT r FROM generate_series(1,10,0) AS s(r)",
 "SELECT ts FROM generate_series(TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 05:00:00', interval '-1 hour') AS s(ts)",
 "SELECT r, ord FROM generate_series(TIMESTAMPTZ '2024-03-10 05:00:00+00', TIMESTAMPTZ '2024-03-10 08:00:00+00', interval '1 hour') WITH ORDINALITY AS s(r,ord)",
]:
    r,e,d=s.q(sql); print(f"GS {sql} => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
# timestamptz series with month step across DST in NY
s.show("SET TIME ZONE 'America/New_York'")
r,e=rows("SELECT (ts)::text FROM generate_series(TIMESTAMPTZ '2024-01-31 17:00:00+00', TIMESTAMPTZ '2024-05-01 17:00:00+00', interval '1 month') AS s(ts)"); print("GS tstz month NY",r,e)
r,e=rows("SELECT (ts)::text FROM generate_series(TIMESTAMP '2024-03-09 12:00:00', TIMESTAMP '2024-03-12 12:00:00', interval '1 day') AS s(ts)"); print("GS ts 1day (naive)",r,e)
s.show("RESET TIME ZONE")

print("=== SET TIME ZONE forms, invalid preserves, RESET, SHOW, pg_timezone ===")
for form in ["'UTC'","'America/New_York'","'+05:30'","'-0500'","'+05'","'PST8PDT'","'EST5EDT'","'GMT+5'","'UTC+5'","'Etc/GMT+5'","'localtime'","'Factory'","'GMT'","'america/new_york'","'AMERICA/NEW_YORK'","''","'No/Such'","' America/New_York'","INTERVAL '5 hours'","INTERVAL '-5:30'","LOCALTIME","LOCALTIMESTAMP"]:
    # reset first to UTC known
    s.q("RESET TIME ZONE")
    if form.startswith("'"):
        sql=f"SET TIME ZONE {form}"
    else:
        sql=f"SET TIME ZONE {form}"
    r,e=rows(sql); r2,e2=rows("SHOW TIME ZONE")
    print(f"SETFORM {sql} => err={e} SHOW={r2} {e2}")
    # render tstz in that zone
    print("  render =>",txt("SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text"))
    s.show("RESET TIME ZONE")
# invalid after valid: state preserved?
s.show("SET TIME ZONE 'Asia/Kolkata'")
r,e=rows("SET TIME ZONE 'No/Such_Zone'"); print(" invalid SET =>",r,e)
r,e=rows("SHOW TIME ZONE"); print(" SHOW after invalid (expect Asia/Kolkata)",r,e)
check("invalid SET preserves zone", r is not None and r[0][0]=="Asia/Kolkata", f"{r} {e}")
r,e=rows("SET TIME ZONE ' America/New_York'"); print(" whitespace SET =>",r,e); r2,_=rows("SHOW TIME ZONE"); print("  SHOW",r2)
s.show("RESET TIME ZONE")
# SET LOCAL invalid etc handled earlier; SET SESSION, SET timezone TO
for sql in ["SET SESSION TIME ZONE 'Asia/Kolkata'","SET timezone TO 'Asia/Kolkata'","SET TIME ZONE = 'Asia/Kolkata'","SET timezone = 'Asia/Kolkata'","SET \"TIME ZONE\" = 'UTC'"]:
    r,e=rows(sql); r2,_=rows("SHOW TIME ZONE"); print(f"SETVAR2 {sql} => {e} SHOW={r2}"); s.show("RESET TIME ZONE")
# pg_timezone_names / abbrevs
for sql in ["SELECT count(*) FROM pg_timezone_names",
            "SELECT name FROM pg_timezone_names WHERE name IN ('America/New_York','Asia/Kolkata','Pacific/Apia','Factory','localtime') ORDER BY 1",
            "SELECT count(*) FROM pg_timezone_abbrevs",
            "SELECT abbrev, utc_offset FROM pg_timezone_abbrevs WHERE abbrev IN ('EDT','EST','CET','IST','BST') ORDER BY 1",
            "SELECT * FROM pg_timezone_names LIMIT 3",
            "SELECT * FROM pg_timezone_abbrevs LIMIT 3"]:
    r,e=rows(sql); print(f"PGTZ {sql} => {str(r)[:400]} {e}")
# startup option timezone via psycopg options param
import psycopg as _pg
for opts in ["-c timezone=America/New_York","-c TIME ZONE=Asia/Kolkata","-c timezone=No/Such"]:
    try:
        cc=_pg.connect(host="127.0.0.1",port=s.port,user="esuyo",password=PWD,dbname="esuyo",autocommit=True,connect_timeout=3, options=opts)
        cu=cc.cursor(); cu.execute("SHOW TIME ZONE"); print(f"STARTUP opts={opts!r} SHOW={cu.fetchall()} status={cu.pgresult.command_status if cu.pgresult else None}")
        cu.execute("SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text"); print("  render",cu.fetchall())
        # parameter status?
        print("  conn info param?", getattr(cc,'info',None))
        try: print("   parameter_status timezone=", cc.get_parameter_status('timezone'))
        except Exception as ex: print("   paramstatus err",ex)
        cc.close()
    except Exception as ex: print(f"STARTUP opts={opts!r} ERR {ex}")
# ALTER DATABASE / ROLE SET timezone
for sql in ["ALTER DATABASE esuyo SET timezone = 'Asia/Kolkata'","ALTER DATABASE esuyo SET TIME ZONE 'Asia/Kolkata'","ALTER ROLE esuyo SET timezone = 'Asia/Kolkata'","ALTER USER esuyo SET timezone = 'Asia/Kolkata'","ALTER DATABASE esuyo SET intervalstyle = 'iso_8601'"]:
    r,e=rows(sql); print(f"ALTERSET {sql} => {r} {e}")
# new connection after ALTER (if accepted)
try:
    cc=_pg.connect(host="127.0.0.1",port=s.port,user="esuyo",password=PWD,dbname="esuyo",autocommit=True,connect_timeout=3)
    cu=cc.cursor(); cu.execute("SHOW TIME ZONE"); print(" after ALTER newconn SHOW TZ",cu.fetchall()); cc.close()
except Exception as ex: print(" after ALTER conn err",ex)

print("=== median / compensated / window over tstz, UDF ===")
s.show("CREATE TABLE med (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO med VALUES (TIMESTAMPTZ '2024-01-15 12:00:00+00','A',1),(TIMESTAMPTZ '2024-01-15 13:00:00+00','A',2),(TIMESTAMPTZ '2024-01-15 14:00:00+00','A',100)")
for sql in [
 "SELECT median(px) FROM med",
 "SELECT median(tz) FROM med",
 "SELECT (median(tz))::text FROM med",
 "SELECT pg_typeof(median(tz)) FROM med",
 "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY tz) FROM med",
 "SELECT sum(px), avg(px) FROM med",
 "SELECT mmed(px,2) FROM med",
 "SELECT sym, median(px) OVER (PARTITION BY sym ORDER BY tz ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM med ORDER BY tz",
]:
    r,e=rows(sql); print(f"MED {sql} => {r} {e}")
# compensated sum with tstz-derived? sum over extract epoch?
s.show("SET TIME ZONE 'America/New_York'")
for sql in ["SELECT sum(extract(epoch FROM tz)) FROM med",
            "SELECT sum(px) FROM med GROUP BY date_trunc('day', tz)",
            "SELECT date_trunc('day', tz)::text, sum(px) FROM med GROUP BY date_trunc('day', tz)"]:
    r,e=rows(sql); print(f"COMP {sql} => {r} {e}")
s.show("RESET TIME ZONE")
# UDFs?
for sql in ["CREATE FUNCTION f_inc(x TIMESTAMPTZ) RETURNS TIMESTAMPTZ LANGUAGE SQL AS 'SELECT x + interval ''1 day'''",
            "CREATE FUNCTION f_inc2(x double) RETURNS double LANGUAGE sql AS 'SELECT x+1'",
            "SELECT f_inc(TIMESTAMPTZ '2024-01-15 12:00:00+00')",
            "SELECT f_inc2(1.5)"]:
    r,e=rows(sql); print(f"UDF {sql[:80]} => {r} {e}")

print("=== SAMPLE BY ALIGN TO CALENDAR / zoned variants ===")
s.show("CREATE TABLE sbz (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO sbz VALUES ('2024-11-03 04:30:00','A',1),('2024-11-03 05:30:00','A',2),('2024-11-03 06:30:00','A',3),('2024-11-03 07:30:00','A',4)")
for sql in [
 "SELECT ts, COUNT(*) FROM sbz SAMPLE BY 1h TIME ZONE 'America/New_York' ORDER BY ts",
 "SELECT ts, COUNT(*) FROM sbz SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts",
 "SELECT ts, COUNT(*) FROM sbz SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts",
 "SELECT ts, COUNT(*) FROM sbz SAMPLE BY 1h ALIGN TO FIRST OBSERVATION TIME ZONE 'America/New_York' ORDER BY ts",
 "SELECT ts, COUNT(*) FROM sbz SAMPLE BY 1h ALIGN TO CALENDAR ORDER BY ts",
]:
    r,e=rows(sql); print(f"SBZ {sql} => {r} {e}")
# tstz designated sample by with session zone (no explicit TIME ZONE)
s.show("CREATE TABLE sbzt (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO sbzt VALUES (TIMESTAMPTZ '2024-11-03 04:30:00+00','A',1),(TIMESTAMPTZ '2024-11-03 05:30:00+00','A',2),(TIMESTAMPTZ '2024-11-04 04:30:00+00','A',3)")
s.show("SET TIME ZONE 'America/New_York'")
for sql in ["SELECT tz, COUNT(*) FROM sbzt SAMPLE BY 1d ORDER BY tz",
            "SELECT tz, COUNT(*) FROM sbzt SAMPLE BY 1d TIME ZONE 'America/New_York' ORDER BY tz",
            "SELECT tz::text, COUNT(*) FROM sbzt SAMPLE BY 1d ORDER BY 1"]:
    r,e=rows(sql); print(f"SBZT NYsession {sql} => {r} {e}")
s.show("RESET TIME ZONE")

print("=== keyed tables / PK tstz, UPDATE/DELETE designated, COPY text/binary interval via table? ===")
s.show("CREATE TABLE keyz (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE) KEYED BY tz")
r,e=rows("INSERT INTO keyz VALUES (TIMESTAMPTZ '2024-01-15 12:00:00+00','A',1)"); print("keyed insert",r,e)
s.show("SET TIME ZONE 'America/New_York'")
r,e=rows("INSERT INTO keyz VALUES ('2024-01-15 12:00:00','A',2)"); print("keyed insert offsetless same wall NY (=17Z, diff instant)",r,e)
r,e=rows("SELECT sym,(tz)::text,px FROM keyz ORDER BY px"); print("keyz NY read",r,e)
r,e=rows("UPDATE keyz SET px=99 WHERE tz='2024-01-15 12:00:00' RETURNING sym,px"); print("keyz update where offsetless NY",r,e)
s.show("RESET TIME ZONE")
r,e=rows("SELECT sym,(tz)::text,px FROM keyz ORDER BY px"); print("keyz UTC read",r,e)
# binary COPY TO/FROM roundtrip all types in NY (text rendering on re-read should match)
s.show("CREATE TABLE brt (ts TIMESTAMP, tz TIMESTAMPTZ, tm TIME, d DATE, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO brt VALUES ('2024-01-15 12:00:00',TIMESTAMPTZ '2024-01-15 17:00:00+00','06:30:15','2024-01-15','A',1)")
for fmt in ["text","csv","binary"]:
    raw=b""
    try:
        with s.cur.copy(f"COPY brt TO STDOUT WITH (FORMAT {fmt})") as cp:
            for ch in cp: raw+=bytes(ch)
        print(f"CRT TO {fmt} raw={raw!r}")
    except Exception as ex: print(f"CRT TO {fmt} err {ex}")
    # FROM into clone (binary crafted expects BE; engine TO is BE per earlier)
    s.show("DROP TABLE IF EXISTS brt2")
    s.show("CREATE TABLE brt2 (ts TIMESTAMP, tz TIMESTAMPTZ, tm TIME, d DATE, sym SYMBOL, px DOUBLE)")
    try:
        with s.cur.copy(f"COPY brt2 FROM STDIN WITH (FORMAT {fmt})") as cp: cp.write(raw)
        print(f" CRT FROM {fmt} ok")
    except Exception as ex: print(f" CRT FROM {fmt} err {ex}")
    r,e=rows("SELECT (ts)::text,(tz)::text,(tm)::text,(d)::text,sym,px FROM brt2"); print(f"  brt2 {fmt} read {r} {e}")

print("=== bulk / fastpath suspects: GROUP BY date_trunc alone vs sym, sealed/clustered, plain vs tstz ===")
for ddl,label in [("CREATE TABLE b1 (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)","plain-tstz"),
                  ("CREATE TABLE b2 (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)","clustered-tstz")]:
    s.show(f"DROP TABLE IF EXISTS b1"); s.show(f"DROP TABLE IF EXISTS b2")
    s.show(ddl)
    tbl = "b1" if "b1" in ddl else "b2"
    # use gb-like data replicated with 2 syms
    vals=[]
    for sym in ["A","B"]:
        for hh in [4,5,6,7]:
            vals.append(f"(TIMESTAMPTZ '2024-11-03 0{hh}:30:00+00','{sym}',1)")
        vals.append(f"(TIMESTAMPTZ '2024-11-04 04:30:00+00','{sym}',1)")
    s.show(f"INSERT INTO {tbl} VALUES "+",".join(vals))
    if tbl=="b2":
        s.q(f"SEAL TABLE {tbl} FOR DATE '2024-11-03'"); s.q(f"SEAL TABLE {tbl} FOR DATE '2024-11-04'")
    s.show("SET TIME ZONE 'America/New_York'")
    for sqltpl in [
      "SELECT date_trunc('day', tz)::text, sym, COUNT(*) FROM {t} GROUP BY sym, date_trunc('day', tz) ORDER BY 1,2",
      "SELECT time_bucket('1 day', tz)::text, sym, COUNT(*) FROM {t} GROUP BY sym, time_bucket('1 day', tz) ORDER BY 1,2",
      "SELECT time_bucket('1 hour', tz)::text, sym, COUNT(*) FROM {t} GROUP BY sym, time_bucket('1 hour', tz) ORDER BY 1,2",
      "SELECT date_trunc('day', tz)::text, COUNT(*) FROM {t} GROUP BY date_trunc('day', tz) ORDER BY 1",
      "SELECT time_bucket('1 day', tz)::text, COUNT(*) FROM {t} GROUP BY time_bucket('1 day', tz) ORDER BY 1",
      "SELECT (tz)::date::text, sym, COUNT(*) FROM {t} GROUP BY sym, (tz)::date ORDER BY 1,2",
      "SELECT extract(day FROM tz), sym, COUNT(*) FROM {t} GROUP BY sym, extract(day FROM tz) ORDER BY 1,2",
    ]:
        sql=sqltpl.format(t=tbl); r,e=rows(sql); print(f"FAST {label} {sql[:90]} => {r} {e}")
    s.show("RESET TIME ZONE")

summary("new2")
s.stop()
