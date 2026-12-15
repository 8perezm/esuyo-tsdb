#!/usr/bin/env python3
"""Independent differential: esuyo vs REAL PostgreSQL 18 (and Python zoneinfo).

All comparisons use ::text so rendering is compared apples-to-apples.
Session zone is set identically on both engines before each query.
"""
import os, sys, random, re, datetime as dt
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
import psycopg
from zoneinfo import ZoneInfo, available_timezones

ES_PORT = 19618
PG_DSN = "host=127.0.0.1 port=19600 dbname=postgres user=miguel"

s = Server(ES_PORT, "pgoracle").start()
pg = psycopg.connect(PG_DSN, autocommit=True)
pc = pg.cursor()
ec = s.cur

MIS = []          # (category, label, es, pg, extra)
N = [0]
def norm(v):
    v = str(v)
    # PG omits an all-zero fractional part; esuyo prints .000000
    v = re.sub(r"\.0{1,6}(?=$|[+-])", "", v)
    return v

def run(cur, sql):
    try:
        cur.execute(sql)
        rows = [tuple(norm(x) for x in r) for r in cur.fetchall()]
        return rows, None
    except Exception as e:
        return None, f"{getattr(e,'sqlstate',None)} {str(e).splitlines()[0][:160]}"

def setzone(z):
    run(ec, f"SET TIME ZONE '{z}'")
    run(pc, f"SET TIME ZONE '{z}'")

def cmp(cat, label, sql, extra=""):
    N[0] += 1
    er, ee = run(ec, sql)
    pr, pe = run(pc, sql)
    if ee and pe:
        return (ee.split()[0] == pe.split()[0])  # both error same class: ok-ish
    if ee or pe:
        MIS.append((cat, label, ee or er, pe or pr, extra))
        return False
    if er != pr:
        MIS.append((cat, label, er, pr, extra))
        return False
    return True

def fUTC(inst): return inst.strftime("%Y-%m-%d %H:%M:%S") + "+00"
def fW(w): return w.strftime("%Y-%m-%d %H:%M:%S")

# ---------------------------------------------------------------- A: all zones grid
print("=== A: all-zone grid vs PG ===")
random.seed(19618)
zones = sorted(z for z in available_timezones() if z != "localtime")
START = dt.datetime(1900,1,1,tzinfo=dt.timezone.utc)
SPAN = int((dt.datetime(2099,12,31,tzinfo=dt.timezone.utc)-START).total_seconds())
setzone("UTC")
a_fail = 0; a_byz = {}
for z in zones:
    for inst in [START+dt.timedelta(seconds=random.randint(0,SPAN)) for _ in range(2)] + \
                [dt.datetime(2024,6,15,12,tzinfo=dt.timezone.utc)]:
        sql = f"SELECT (TIMESTAMPTZ '{fUTC(inst)}' AT TIME ZONE '{z}')::text"
        if not cmp("grid", z+" "+fUTC(inst), sql):
            a_fail += 1; a_byz[z] = a_byz.get(z,0)+1
    for _ in range(1):
        wall = (START+dt.timedelta(seconds=random.randint(0,SPAN))).replace(tzinfo=None)
        sql = f"SELECT (TIMESTAMP '{fW(wall)}' AT TIME ZONE '{z}')::text"
        if not cmp("grid-fwd", z+" "+fW(wall), sql):
            a_fail += 1; a_byz[z] = a_byz.get(z,0)+1
print(f"A total={N[0]} fail={a_fail} byz={sorted(a_byz.items(),key=lambda x:-x[1])[:15]}")

# ---------------------------------------------------------------- B: transitions +-1s
def transitions(zn):
    zi = ZoneInfo(zn)
    out = []
    prev = None; t = dt.datetime(1900,1,1,tzinfo=dt.timezone.utc)
    step = dt.timedelta(days=1)
    end = dt.datetime(2100,1,1,tzinfo=dt.timezone.utc)
    while t < end:
        off = t.astimezone(zi).utcoffset()
        if prev is not None and off != prev:
            lo = t - step; hi = t
            for _ in range(18):  # binary search to the second
                mid = lo + (hi-lo)//2
                if mid.astimezone(zi).utcoffset() == prev: lo = mid
                else: hi = mid
            out.append(hi)
        prev = off; t += step
    return out

def show_inst(zi, inst):
    return inst.astimezone(zi).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S")

print("=== B: transitions +-1s (both directions) ===")
special = ["America/New_York","Europe/London","Europe/Dublin","Africa/Casablanca",
           "Antarctica/Troll","Pacific/Apia","Pacific/Kiritimati","Asia/Kathmandu",
           "Asia/Kolkata","Pacific/Chatham","Australia/Lord_Howe","America/Santiago",
           "Pacific/Norfolk","Asia/Tehran","America/St_Johns","America/Vancouver",
           "Asia/Gaza","America/Asuncion","Pacific/Marquesas"]
setzone("UTC")
b_fail = 0; b_tot = 0
for z in special:
    zi = ZoneInfo(z)
    trs = transitions(z)
    # sample up to 12 transitions, favour recent ones
    pick = trs[-12:]
    for tr in pick:
        for d in (-1, 0, 1):
            inst = tr + dt.timedelta(seconds=d)
            exp = show_inst(zi, inst)
            sql = f"SELECT (TIMESTAMPTZ '{fUTC(inst)}' AT TIME ZONE '{z}')::text"
            b_tot += 1
            if not cmp("trans-rev", f"{z} {fUTC(inst)} d={d} exp={exp}", sql): b_fail += 1
            # wall -> instant just before/after the transition wall reading
            w = exp
            sql2 = f"SELECT (TIMESTAMP '{w}' AT TIME ZONE '{z}')::text"
            b_tot += 1
            if not cmp("trans-fwd", f"{z} wall {w}", sql2): b_fail += 1
print(f"B total={b_tot} fail={b_fail}")

# ---------------------------------------------------------------- C: gap/overlap semantics
print("=== C: gaps/overlaps both directions ===")
overlap_cases = [
 ("America/New_York","2024-03-10 02:30:00"),("America/New_York","2024-11-03 01:30:00"),
 ("Europe/Dublin","2024-03-31 01:30:00"),("Europe/Dublin","2024-10-27 01:30:00"),
 ("Australia/Lord_Howe","2024-10-06 02:15:00"),("Australia/Lord_Howe","2024-04-07 01:45:00"),
 ("Pacific/Chatham","2024-09-29 02:45:00"),("Pacific/Chatham","2024-04-07 03:45:00"),
 ("Pacific/Apia","2011-12-30 12:00:00"),("Asia/Tehran","2022-09-22 23:30:00"),
]
setzone("UTC")
for z, w in overlap_cases:
    cmp("gap", f"wall {z} {w}", f"SELECT (TIMESTAMP '{w}' AT TIME ZONE '{z}')::text")
    for inst in ["2024-03-10 06:59:59","2024-03-10 07:00:00","2024-03-10 07:00:01",
                 "2024-11-03 05:59:59","2024-11-03 06:00:00","2024-11-03 06:00:01"]:
        cmp("gap-inst", f"{z} {inst}", f"SELECT (TIMESTAMPTZ '{inst}+00' AT TIME ZONE '{z}')::text")

# ---------------------------------------------------------------- D: POSIX strings / abbrev precedence
print("=== D: POSIX names / abbreviation precedence ===")
for z in ["EST5EDT","UTC+3","CET","EST","PST8PDT","Europe/Kyiv","Europe/Kiev",
          "GMT","Factory","Etc/GMT+5","+05:30","-0500","UTC","America/New_York"]:
    er,ee = run(ec, f"SET TIME ZONE '{z}'")
    pr,pe = run(pc, f"SET TIME ZONE '{z}'")
    sr,_ = run(ec, "SHOW TIME ZONE")
    sr2,_ = run(pc, "SHOW TIME ZONE")
    ok = (sr == sr2) and not (ee or pe)
    if not ok: MIS.append(("posix-set", z, f"{ee or sr}", f"{pe or sr2}", ""))
    sql = "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text, to_char(TIMESTAMPTZ '2024-06-15 12:00:00+00','TZ OF')"
    cmp("posix-render", z, sql)
    # AT TIME ZONE with the name
    cmp("posix-atz", z, f"SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '{z}')::text")
setzone("UTC")

# ---------------------------------------------------------------- E: to_char every PG pattern
print("=== E: to_char patterns vs PG (session NY) ===")
setzone("America/New_York")
TS = "TIMESTAMPTZ '2024-06-15 17:30:45.123456+00'"
pats = [
 "YYYY","YYY","YY","Y","Y,YYY","Y5","Y4","Y3","IYYY","IW","ID","J","Q","W","WW",
 "MM","Month","Mon","mon","month","DD","DDD","day","Day","dy","DY","d","dd","D",
 "HH","HH12","HH24","MI","SS","SSSS","MS","US","AM","A.M.","PM","P.M.","TZ","OF",
 "TZH","TZM","TZH:TZM","Epoch","EX","EX,EPOCH","RM","rm","S","SS,SS","FX","FMDay Month DD",
 "YYYY-MM-DD HH24:MI:SS OF","Day, Month DD, YYYY","YYYY","HH24:MI:SS","IW-YYYY",
]
e_fail = 0
for p in pats:
    sql = f"SELECT to_char({TS}, '{p}')"
    if not cmp("tochar", p, sql): e_fail += 1
print(f"E patterns={len(pats)} fail={e_fail}")

# ---------------------------------------------------------------- F: intervalstyle
print("=== F: intervalstyle outputs ===")
ivs = ["interval '1 year 2 mons 3 days 04:05:06'","interval '-1 day -12:00:00'",
       "interval '1 mon -3 hours'","interval '14 mons'","interval '25:00:00'",
       "interval '1 year'","interval '-0-1 -1 -01:00:00'"]
for style in ["postgres","postgres_verbose","sql_standard","iso_8601"]:
    run(ec, f"SET intervalstyle {style}"); run(pc, f"SET intervalstyle {style}")
    for iv in ivs:
        cmp("intervalstyle", f"{style} {iv}", f"SELECT ({iv})::text")
run(ec,"RESET intervalstyle"); run(pc,"RESET intervalstyle")

# ---------------------------------------------------------------- G: extract/date_trunc/date+interval
print("=== G: extract / date_trunc / DATE+interval ===")
setzone("America/New_York")
TSTZ = "TIMESTAMPTZ '2024-11-03 05:30:00+00'"
for f in ["epoch","year","month","day","hour","minute","second","timezone","timezone_hour",
          "timezone_minute","dow","isodow","doy","week","quarter","decade","century",
          "millennium","julian"]:
    cmp("extract", f, f"SELECT extract({f} FROM {TSTZ})::text")
for u in ["second","minute","hour","day","week","month","quarter","year","decade","century","millennium"]:
    cmp("date_trunc", u, f"SELECT date_trunc('{u}', {TSTZ})::text")
# three-arg date_trunc(zone)
for z in ["America/New_York","Asia/Kolkata","Europe/Dublin","Pacific/Chatham"]:
    for u in ["hour","day","month"]:
        cmp("date_trunc_zone", f"{z} {u}",
            f"SELECT date_trunc('{u}', TIMESTAMPTZ '2024-11-03 05:30:00+00', '{z}')::text")
for expr in ["DATE '2024-03-09' + interval '1 day 12:00:00'",
             "DATE '2024-03-09' + interval '12 hours'",
             "DATE '2024-01-31' + interval '1 month'",
             "interval '1 day 12:00:00' + DATE '2024-03-09'"]:
    cmp("date_interval", expr, f"SELECT ({expr})::text, pg_typeof({expr})::text")
setzone("UTC")

# ---------------------------------------------------------------- H: series / bins / bucket / sample-by
print("=== H: DST series / bins / buckets ===")
setzone("America/New_York")
cmp("gen_series_spring", "tstz hourly spring", "SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-03-10 05:00:00+00', TIMESTAMPTZ '2024-03-10 09:00:00+00', interval '1 hour') AS s(ts) ORDER BY 1")
cmp("gen_series_fall", "tstz hourly fall", "SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-11-03 04:00:00+00', TIMESTAMPTZ '2024-11-03 08:00:00+00', interval '1 hour') AS s(ts) ORDER BY 1")
cmp("date_bin_spring", "date_bin 1h across spring", "SELECT date_bin('1 hour', TIMESTAMPTZ '2024-03-10 06:30:00+00', TIMESTAMPTZ '2024-03-10 00:00:00+00')::text")
# time_bucket: PG has no time_bucket; print ES alongside PG date_trunc (ESGAP check)
print("H time_bucket es:", run(ec, "SELECT time_bucket('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00')::text, date_trunc('day', TIMESTAMPTZ '2024-11-03 04:30:00+00')::text"))
print("H date_trunc pg:", run(pc, "SELECT date_trunc('day', TIMESTAMPTZ '2024-11-03 04:30:00+00')::text"))
# SAMPLE BY 1d over a 23h and 25h day (ES only; PG equivalent via date_trunc)
er,ee = run(ec, "DROP TABLE IF EXISTS sbz")
er,ee = run(ec, "CREATE TABLE sb(tz TIMESTAMPTZ, px DOUBLE)")
run(ec, "INSERT INTO sb VALUES (TIMESTAMPTZ '2024-03-10 00:00:00+00',1),(TIMESTAMPTZ '2024-03-10 23:00:00+00',2),(TIMESTAMPTZ '2024-11-03 00:00:00+00',3),(TIMESTAMPTZ '2024-11-03 23:00:00+00',4)")
er,ee = run(ec, "SELECT tz, count(*) FROM sb SAMPLE BY 1d ORDER BY 1")
print("H sampleby es:", er, ee)
pc.execute("SELECT date_trunc('day', tz)::text, count(*) FROM (VALUES (TIMESTAMPTZ '2024-03-10 00:00:00+00'),(TIMESTAMPTZ '2024-03-10 23:00:00+00'),(TIMESTAMPTZ '2024-11-03 00:00:00+00'),(TIMESTAMPTZ '2024-11-03 23:00:00+00')) v(tz) GROUP BY 1 ORDER BY 1")
print("H sampleby pg(equiv):", [tuple(str(x) for x in r) for r in pc.fetchall()])
setzone("UTC")

# ---------------------------------------------------------------- I: binary protocol timestamptz
print("=== I: binary protocol timestamptz ===")
with psycopg.connect("host=127.0.0.1 port=19618 dbname=esuyo user=esuyo password=change-me", autocommit=True) as bc:
    cc = bc.cursor()
    cc.execute("SET TIME ZONE 'Asia/Kolkata'")
    cc.execute("SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'")
    print("I es binary:", cc.fetchall())
with psycopg.connect(PG_DSN, autocommit=True) as bc:
    cc = bc.cursor()
    cc.execute("SET TIME ZONE 'Asia/Kolkata'")
    cc.execute("SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'")
    print("I pg binary:", cc.fetchall())

print(f"=== PGORACLE TOTAL={N[0]} MISMATCHES={len(MIS)} ===")
from collections import Counter
print("MIS by category", Counter(x[0] for x in MIS).most_common())
from collections import Counter as C2
seen = C2()
for m in MIS:
    if m[0] == "trans-fwd":
        continue
    if seen[m[0]] >= 30:
        continue
    seen[m[0]] += 1
    print("MIS", m[0], "|", m[1], "| ES:", m[2], "| PG:", m[3], "|", m[4])
pg.close(); s.stop()
