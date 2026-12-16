#!/usr/bin/env python3
"""Curated minimal-repro focus probes for review-tz6 (esuyo vs PG18.7)."""
import os, sys, re
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import Server, pgconn
from zoneinfo import available_timezones

BASE = os.path.expanduser(os.environ.get("ES_BASE", "~/bench/wt-review-tz6"))
BIN = os.environ.get("ESUYO_BIN", os.path.join(BASE, "target/debug/esuyo-server"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=19350 dbname=postgres user=agent")
s = Server(19353, "focus").start(); pg = pgconn()
ec, pc = s.cur, pg.cursor()

def run(cur, sql):
    try:
        cur.execute(sql)
        try: rows=[tuple(str(x) for x in r) for r in cur.fetchall()]
        except Exception: rows=[]
        return rows,None
    except Exception as e:
        return None,"%s %s"%(getattr(e,"sqlstate",None),str(e).splitlines()[0][:120])
def norm(v):
    return re.sub(r"\.0{1,6}(?=$|[+-])","",str(v))
def cmp(group,label,sql):
    r1,e1=run(ec,sql); r2,e2=run(pc,sql)
    ok=False
    if e1 and e2: ok=(e1.split() or [""])[0].split("-")[0]==(e2.split() or [""])[0].split("-")[0]
    elif not e1 and not e2: ok=[tuple(norm(x) for x in r) for r in r1]==[tuple(norm(x) for x in r) for r in r2]
    if not ok:
        print("MIS %-14s %-45s ES=%s PG=%s"%(group,label[:45],(e1 or r1),(e2 or r2)),flush=True)
        return 1
    return 0

n=0
# 1. make_* support matrix
for sql in [
 "SELECT make_date(2024,2,29)","SELECT make_time(13,45,30.5)",
 "SELECT make_timestamp(2024,2,29,13,45,30.5)",
 "SELECT make_timestamptz(2024,11,3,1,30,0,'America/New_York')",
 "SELECT make_interval(years=>1,mons=>2,days=>3,hours=>4,mins=>5,secs=>6.5)",
 "SELECT make_interval(secs=>90061.5)",
]: n+=cmp("make",sql[:42],sql)

# 2. date_trunc every field, 2 and 3 arg, in a DST zone
for c in ["ec","pc"]:
    run(ec if c=="ec" else pc,"SET TIME ZONE 'America/New_York'")
fields=["millennium","century","decade","year","quarter","month","week","day","hour","minute","second","milliseconds","microseconds","epoch","julian","isoyear"]
for f in fields:
    n+=cmp("trunc2",f+" 2arg","SELECT date_trunc('%s',TIMESTAMPTZ '2024-03-10 06:30:00+00')::text"%f)
    n+=cmp("trunc3",f+" 3arg","SELECT date_trunc('%s',TIMESTAMPTZ '2024-03-10 06:30:00+00','America/New_York')::text"%f)

# 3. extract/date_part field x type (notably timezone on timestamp)
types=["TIMESTAMP '2024-06-15 12:34:56'","TIMESTAMPTZ '2024-06-15 12:34:56+00'","DATE '2024-06-15'","TIME '12:34:56'","interval '1 year 2 mons 3 days 04:05:06'"]
for f in ["year","month","day","hour","minute","second","quarter","week","doy","dow","isodow","isoyear","epoch","julian","century","millennium","decade","timezone","timezone_hour","timezone_minute"]:
    for t in types:
        n+=cmp("extract","%s %s"%(f,t[:16]),"SELECT extract(%s FROM %s)::text"%(f,t))
        n+=cmp("datepart","%s %s"%(f,t[:16]),"SELECT date_part('%s',%s)::text"%(f,t))

# 4. justify_*/age
ivs=["interval '1 year -6 mons -22 days 84:28:56'","interval '25:00:00'","interval '-1 day -12:00:00'","interval '14 mons'","interval '1.5 days'","interval '-1.5 days'"]
for iv in ivs:
    for fn in ["justify_days","justify_hours","justify_interval","age"]:
        n+=cmp("justify","%s %s"%(fn,iv[:22]),"SELECT %s(%s)::text"%(fn,iv))
n+=cmp("age","age2","SELECT age(TIMESTAMPTZ '2024-06-15 12:00:00+00', TIMESTAMPTZ '2020-01-01 00:00:00+00')::text")
n+=cmp("age","ageinterval","SELECT age(interval '1 year')::text")

# 5. boundary timestamps and infinity
for ts in ["1677-09-21 00:00:00","1677-09-21 00:00:01","2262-04-11 23:47:16","2262-04-11 23:47:15"]:
    n+=cmp("boundary",ts,"SELECT extract(day FROM TIMESTAMP '%s')::text"%ts)
for v in ["infinity","-infinity"]:
    n+=cmp("infinity",v,"SELECT extract(year FROM '%s'::timestamptz)::text"%v)
    n+=cmp("infinity",v+" text","SELECT ('%s'::timestamptz)::text"%v)

# 6. cast matrix
vals=["TIME '12:34:56'","DATE '2024-06-15'","interval '1 day'","TIMESTAMP '2024-06-15 12:00:00'","TIMESTAMPTZ '2024-06-15 12:00:00+00'"]
tgts=["text","date","time","timestamp","timestamptz","interval"]
for v in vals:
    for t in tgts:
        n+=cmp("cast","%s -> %s"%(v[:14],t),"SELECT (%s)::%s::text"%(v,t))

# 7. to_char codes on timestamptz
TS="TIMESTAMPTZ '2024-06-15 17:30:45.123456+00'"
for p in ["YYYY-MM-DD HH24:MI:SS","FX","FXYYYY","FMDay Month DD","DDTH","DDth","Month SP","Mon","DC","J","EEEE","OF","TZ","TZH:TZM","MILLISECONDS","MS","US","FF6","Q","W","WW","IW","IYYY","RM","CC","BC","EX,EPOCH","\"quoted\" YYYY","HH24:MI:SS OF"]:
    n+=cmp("tochar",p[:42],"SELECT to_char(%s,'%s')"%(TS,p))

# 8. AT TIME ZONE across all zones at a fixed instant
run(ec,"SET TIME ZONE 'UTC'"); run(pc,"SET TIME ZONE 'UTC'")
for z in sorted(available_timezones()):
    n+=cmp("atz-all",z,"SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '%s')::text"%z)

print("FOCUS_MISMATCHES=%d"%n,flush=True)
pg.close(); s.stop()
