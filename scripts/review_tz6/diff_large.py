#!/usr/bin/env python3
"""Large randomized differential: esuyo (this branch) vs real PostgreSQL 18.7.

Generates >=50,000 random date/time expressions over date, time, timestamp,
timestamptz, timetz, interval and functions:
  AT TIME ZONE (all embedded zone names, DST gap/overlap boundaries,
  1900-2100 instants + wall times at each transition +/-1s),
  date_trunc/extract/date_part (all fields/types), to_char/to_date/to_timestamp
  (random PG format codes incl FM/FX/TH/SP/quotes/escapes), make_* functions,
  interval arithmetic + justify_*/age, generate_series over DST, date_bin,
  timestamp +/- interval, casts under SET TIME ZONE / DateStyle / IntervalStyle,
  epoch conversions, infinity, NULL, overflow.

Each mismatch is classified: wrong ANSWER -> HIGH, wrong SQLSTATE -> MEDIUM,
formatting-only -> LOW.  Grouped by root cause via a signature.

Usage: diff_large.py [es_port] [n_expr]
"""
import os, sys, random, datetime as dt, re, time
from collections import Counter
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import Server, pgconn
from zoneinfo import ZoneInfo, available_timezones

BASE = os.path.expanduser(os.environ.get("ES_BASE", "~/bench/wt-review-tz6"))
BIN = os.environ.get("ESUYO_BIN", os.path.join(BASE, "target/debug/esuyo-server"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=19350 dbname=postgres user=agent")
ES_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19352
N = int(sys.argv[2]) if len(sys.argv) > 2 else 50000
SEED = 20261216
random.seed(SEED)

s = Server(ES_PORT, "diff_large").start()
pg = pgconn()
ec, pc = s.cur, pg.cursor()

# ---- zone catalogue: intersection of embedded tzdata names and system zoneinfo
ALL_ZONES = sorted(z for z in available_timezones() if "/" in z or z in ("UTC","GMT"))
# fixed-offset abbreviations + POSIX spellings also accepted by both engines
EXTRA_ZONES = ["UTC","GMT","EST","MST","HST","CET","EET","WET","MET","Zulu",
               "Universal","UTC+3","UTC-5","<+05>-05","+05","05:30",
               "EST5EDT","PST8PDT","Factory"]
ZONES = list(dict.fromkeys(ALL_ZONES + EXTRA_ZONES))

# ---- transition instants for a representative subset (zone, UTC datetime)
TRANS = []
def build_transitions():
    zs = ["America/New_York","America/St_Johns","Europe/London","Europe/Dublin",
          "Europe/Paris","Asia/Tehran","Africa/Casablanca","Australia/Lord_Howe",
          "Pacific/Chatham","Pacific/Apia","Antarctica/Troll","America/Santiago",
          "Asia/Jerusalem","America/Vancouver","Asia/Gaza","Pacific/Fiji"]
    for z in zs:
        try: zi = ZoneInfo(z)
        except Exception: continue
        for year in (1900,1942,1970,2000,2023,2024,2025,2060,2099):
            t = dt.datetime(year,1,1,tzinfo=dt.timezone.utc)
            end = dt.datetime(year+1,1,1,tzinfo=dt.timezone.utc)
            step = dt.timedelta(days=1)
            prev = t.astimezone(zi).utcoffset()
            while t < end:
                off = t.astimezone(zi).utcoffset()
                if off != prev:
                    lo,hi = t-step,t
                    for _ in range(18):
                        mid = lo+(hi-lo)//2
                        if mid.astimezone(zi).utcoffset()==prev: lo=mid
                        else: hi=mid
                    TRANS.append((z,hi))
                    prev = off
                t += step
build_transitions()

def iso(dt_, off=True):
    base = dt_.strftime("%Y-%m-%d %H:%M:%S")
    return base + ("+00" if off else "")

FIELDS = ["year","month","day","hour","minute","second","quarter","week","dow",
          "doy","isodow","isoyear","epoch","julian","century","millennium",
          "decade","timezone","timezone_hour","timezone_minute"]
TRUNC = ["millennium","century","decade","year","quarter","month","week","day",
         "hour","minute","second","milliseconds","microseconds"]
TOKENS = ["YYYY","YYY","YY","Y","Y,YYY","IYYY","IW","ID","J","Q","W","WW",
          "MM","Month","Mon","mon","DD","DDD","day","Day","dy","DY","D",
          "HH","HH12","HH24","MI","SS","SSSS","MS","US","FF1","FF3","FF6",
          "AM","A.M.","PM","TZ","OF","TZH","TZM","RM","CC","BC","EX",
          "TH","th","SP","FMDay","FMMonth","FX","\"lit\"","\\a"]

def rints(y0=1900,y1=2100):
    y = random.randint(y0,y1); mo=random.randint(1,12)
    d = random.randint(1,28); h=random.randint(0,23); mi=random.randint(0,59); se=random.randint(0,59)
    return "%04d-%02d-%02d %02d:%02d:%02d" % (y,mo,d,h,mi,se)

def rts():
    return "TIMESTAMP '%s'" % rints()

def rtstz():
    offs = ["+00","+05:30","-05:00","+13:45","Z","-08"]
    return "TIMESTAMPTZ '%s%s'" % (rints(), random.choice(offs))

def rdate():
    return "DATE '%04d-%02d-%02d'" % (random.randint(1900,2100),random.randint(1,12),random.randint(1,28))

def rtime():
    return "TIME '%02d:%02d:%02d'" % (random.randint(0,23),random.randint(0,59),random.randint(0,59))

def rtimetz():
    return "TIMETZ '%02d:%02d:%02d%s'" % (random.randint(0,23),random.randint(0,59),random.randint(0,59),random.choice(["+00","+05:30","-05:00"]))

def rinterval():
    return "interval '%d years %d mons %d days %d:%02d:%02d'" % (
        random.randint(-3,3),random.randint(-11,11),random.randint(-40,40),
        random.randint(-100,100),random.randint(0,59),random.randint(0,59))

def rfmt():
    n = random.randint(1,5)
    parts = []
    for _ in range(n):
        t = random.choice(TOKENS)
        parts.append(t)
    return "".join(parts)

def gen_expr():
    """Return (sql, category)."""
    k = random.randrange(18)
    z = random.choice(ZONES)
    if k == 0:  # AT TIME ZONE instant at a transition boundary
        if TRANS and random.random() < 0.6:
            zz,tr = random.choice(TRANS)
            inst = tr + dt.timedelta(seconds=random.choice([-1,0,1]))
            lit = "TIMESTAMPTZ '%s'" % iso(inst)
            return "SELECT (%s AT TIME ZONE '%s')::text" % (lit, zz), "atz-trans"
        return "SELECT (%s AT TIME ZONE '%s')::text" % (rtstz(), z), "atz-rand"
    if k == 1:  # wall time -> timestamptz at transitions
        if TRANS and random.random() < 0.6:
            zz,tr = random.choice(TRANS)
            wall = tr.astimezone(ZoneInfo(zz)).replace(tzinfo=None)
            return "SELECT (%s AT TIME ZONE '%s')::text" % (
                "TIMESTAMP '%s'" % wall.strftime("%Y-%m-%d %H:%M:%S"), zz), "atz-wall"
        return "SELECT (%s AT TIME ZONE '%s')::text" % (rts(), z), "atz-wall-rand"
    if k == 2:  # date_trunc
        u = random.choice(TRUNC)
        if random.random() < 0.4:
            return "SELECT date_trunc('%s', %s, '%s')::text" % (u,rtstz(),z), "trunc3"
        return "SELECT date_trunc('%s', %s)::text" % (u, random.choice([rts(),rtstz()])), "trunc2"
    if k == 3:  # extract / date_part all fields
        f = random.choice(FIELDS)
        val = random.choice([rts(),rtstz(),rdate(),rtime(),rtimetz(),rinterval()])
        fn = "extract(%s FROM %s)" if random.random()<0.5 else "date_part('%s',%s)"
        return "SELECT %s::text" % (fn % (f,val)), "extract"
    if k == 4:  # to_char
        inp = random.choice([rts(),rtstz(),rdate(),rtime(),rinterval()])
        return "SELECT to_char(%s, '%s')" % (inp, rfmt()), "tochar"
    if k == 5:  # to_date / to_timestamp
        if random.random()<0.5:
            return "SELECT to_date('%s','%s')::text" % (rints()[:10], rfmt()), "todate"
        return "SELECT to_timestamp('%s','%s')::text" % (rints(), rfmt()), "totimestamp"
    if k == 6:  # make_*
        y=random.randint(1900,2100); mo=random.randint(1,12); d=random.randint(1,28)
        h=random.randint(0,23); mi=random.randint(0,59); se=random.randint(0,59)
        f=random.choice(["make_date","make_time","make_timestamp","make_timestamptz","make_interval"])
        if f=="make_date": a="%d,%d,%d"%(y,mo,d)
        elif f=="make_time": a="%d,%d,%f"%(h,mi,se+random.random())
        elif f=="make_timestamp": a="%d,%d,%d,%d,%d,%f"%(y,mo,d,h,mi,se+random.random())
        elif f=="make_timestamptz": a="%d,%d,%d,%d,%d,%f,'%s'"%(y,mo,d,h,mi,se+random.random(),z)
        else: a="years=>%d,mons=>%d,days=>%d,hours=>%d"%(random.randint(-2,2),random.randint(-11,11),random.randint(-40,40),random.randint(-48,48))
        return "SELECT %s(%s)::text" % (f,a), "make"
    if k == 7:  # timestamp +/- interval
        op = random.choice(["+","-"])
        return "SELECT (%s %s %s)::text" % (random.choice([rts(),rtstz()]), op, rinterval()), "tsadd"
    if k == 8:  # interval arithmetic / justify / age
        a,b = rinterval(),rinterval()
        c = random.choice(["%s + %s","%s - %s","justify_days(%s)","justify_hours(%s)","justify_interval(%s)","age(%s, TIMESTAMPTZ '2024-01-01 00:00:00+00')","age(%s)"])
        return "SELECT (%s)::text" % (c % (a,b) if "%s + %s" in c or "%s - %s" in c else c % a), "interval"
    if k == 9:  # generate_series over DST
        step = random.choice(["interval '1 hour'","interval '24 hours'","interval '1 day'","interval '1 month'","interval '30 minutes'"])
        return "SELECT string_agg(ts::text,',') FROM generate_series(TIMESTAMPTZ '2024-03-09 00:00:00+00', TIMESTAMPTZ '2024-03-12 00:00:00+00', %s) AS g(ts)" % step, "genseries"
    if k == 10:  # date_bin
        return "SELECT date_bin('%s', %s, %s)::text" % (
            random.choice(["15 minutes","1 hour","1 day","2 hours"]), rtstz(), rtstz()), "datebin"
    if k == 11:  # casts to/from text and between temporal types
        v = random.choice([rts(),rtstz(),rdate(),rtime(),rtimetz(),rinterval()])
        tgt = random.choice(["text","date","timestamp","timestamptz","time","timetz","interval"])
        return "SELECT (%s)::%s::text" % (v,tgt), "cast"
    if k == 12:  # epoch conversions
        return "SELECT to_timestamp(%d)::text, extract(epoch FROM to_timestamp(%d))::text" % (
            random.randint(-3000000000,3000000000), random.randint(-3000000000,3000000000)), "epoch"
    if k == 13:  # infinity / NULL / overflow
        v = random.choice(["'infinity'::timestamp","'-infinity'::timestamp","'infinity'::timestamptz",
                           "NULL::timestamp","NULL::timestamptz","NULL::interval",
                           "TIMESTAMP '9999-12-31 23:59:59'","TIMESTAMP '1677-09-21 00:00:00'",
                           "TIMESTAMP '2262-04-11 23:47:16'"])
        f = random.choice(FIELDS[:14])
        return "SELECT extract(%s FROM %s)::text" % (f,v), "edge"
    if k == 14:  # timetz AT TIME ZONE
        return "SELECT (%s AT TIME ZONE '%s')::text" % (rtimetz(), z), "timetz-atz"
    if k == 15:  # date_part of timestamp with explicit zone truncation
        return "SELECT date_trunc('%s', %s, '%s')::text, date_trunc('%s', %s)::text" % (
            random.choice(TRUNC), rtstz(), z, random.choice(TRUNC), rts()), "truncmix"
    if k == 16:  # interval output under styles
        return "SELECT (%s)::text, (%s + TIMESTAMP '2024-03-10 00:00:00')::text" % (rinterval(), rinterval()), "ivout"
    return "SELECT (%s - %s)::text" % (rtstz(),rtstz()), "tsdiff"

def norm(v):
    v = str(v)
    return re.sub(r"\.0{1,6}(?=$|[+-])", "", v)

def classify(es, pg):
    """Return None if equivalent else (severity, rootcause)."""
    er,ee = es; pr,pe = pg
    if ee and pe:
        ec=(ee.split() or [""])[0].split("-")[0]; pc=(pe.split() or [""])[0].split("-")[0]
        return None if ec==pc else ("MED", "sqlstate:"+ec+"/"+pc)
    if ee or pe:
        return ("HIGH", "error-vs-value" if ee is None else "value-vs-error")
    en=[tuple(norm(x) for x in r) for r in er]
    pn=[tuple(norm(x) for x in r) for r in pr]
    if en==pn: return None
    # formatting-only: same digits after stripping all separators/case
    def squish(rows):
        return re.sub(r"[^0-9A-Za-z]","", "".join("|".join(map(str,r)) for r in rows)).lower()
    if squish(en)==squish(pn): return ("LOW","formatting")
    return ("HIGH","wrong-answer")

def run(cur, sql):
    try:
        cur.execute(sql)
        try: rows=cur.fetchall()
        except Exception: rows=[]
        return rows,None
    except Exception as e:
        return None,"%s %s"%(getattr(e,"sqlstate",None), str(e).splitlines()[0][:160])

# ---- session configurations
CFG=[]
for z in ["UTC","America/New_York","Asia/Kathmandu","Europe/Dublin","Pacific/Chatham"]:
    for ds in ["ISO, MDY","ISO, DMY"]:
        for iv in ["postgres","sql_standard","iso_8601","postgres_verbose"]:
            CFG.append((z,ds,iv))

def setcfg(cur,c):
    z,ds,iv=c
    run(cur,"SET TIME ZONE '%s'"%z)
    run(cur,"SET DateStyle TO '%s'"%ds)
    run(cur,"SET intervalstyle TO '%s'"%iv)

mis=[]
t0=time.time()
per=int(N/len(CFG))+1
done=0
for ci,c in enumerate(CFG):
    setcfg(ec,c); setcfg(pc,c)
    for _ in range(per):
        if done>=N: break
        sql,cat=gen_expr()
        r1=run(ec,sql); r2=run(pc,sql)
        cl=classify(r1,r2)
        if cl:
            sev,root=cl
            mis.append((sev,cat,root,sql,r1,r2,c))
        done+=1
    if (ci+1)%5==0:
        print("progress",ci+1,"/",len(CFG),"expr",done,"mis",len(mis),"elapsed",round(time.time()-t0,1),flush=True)

print("TOTAL=%d MISMATCHES=%d ELAPSED=%.1f"%(done,len(mis),time.time()-t0),flush=True)
print("BY_SEVERITY="+repr(Counter(x[0] for x in mis).most_common()),flush=True)
print("BY_CATEGORY="+repr(Counter(x[1] for x in mis).most_common()),flush=True)
print("BY_ROOT="+repr(Counter(x[2] for x in mis).most_common(40)),flush=True)
with open(os.path.join(BASE,"diff_large_report.txt"),"w") as f:
    f.write("TOTAL=%d MISMATCHES=%d ELAPSED=%.1f SEED=%d\n"%(done,len(mis),time.time()-t0,SEED))
    for line in ["BY_SEVERITY="+repr(Counter(x[0] for x in mis).most_common()),
                 "BY_CATEGORY="+repr(Counter(x[1] for x in mis).most_common()),
                 "BY_ROOT="+repr(Counter(x[2] for x in mis).most_common(60))]:
        f.write(line+"\n")
    seen=Counter()
    for m in mis:
        key=(m[0],m[1],m[2])
        if seen[key]>=6: continue
        seen[key]+=1
        f.write("MIS %s | %s | %s | ES=%s | PG=%s | CFG=%s | SQL=%s\n"%(
            m[0],m[1],m[2],m[4],m[5],m[6],m[3]))
pg.close(); s.stop()
