#!/usr/bin/env python3
"""Broad differential probe: esuyo (fix/tz4 worktree) vs real PostgreSQL 18.

Wrong answers, error/succeed mismatches and SQLSTATE class differences are
findings; formatting differences are recorded too but are lower severity.
Usage: python3 probe.py [es_port]
"""
import os, sys, datetime as dt
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from zoneinfo import ZoneInfo
from collections import Counter

ES_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19760
s = Server(ES_PORT, "probe").start()
pg = pgconn()
ec, pc = s.cur, pg.cursor()
C = Compare(ec, pc)

ZONES = [
 "America/New_York","America/St_Johns","America/Sao_Paulo","America/Santiago",
 "Europe/London","Europe/Dublin","Europe/Paris","Europe/Moscow","Europe/Kyiv",
 "Africa/Casablanca","Africa/Cairo","Asia/Kathmandu","Asia/Kolkata","Asia/Tehran",
 "Asia/Jerusalem","Asia/Gaza","Asia/Shanghai","Pacific/Chatham","Pacific/Apia",
 "Pacific/Kiritimati","Pacific/Marquesas","Pacific/Norfolk","Australia/Lord_Howe",
 "Australia/Sydney","Antarctica/Troll","Etc/GMT+5","Asia/Kathmandu","UTC",
 "America/Vancouver","Asia/Beirut",
]
ZONES = list(dict.fromkeys(ZONES))

def setzone(z):
    run(ec, "SET TIME ZONE '%s'" % z)
    run(pc, "SET TIME ZONE '%s'" % z)

def fUTC(i): return i.strftime("%Y-%m-%d %H:%M:%S") + "+00"
def fW(w): return w.strftime("%Y-%m-%d %H:%M:%S")

def transitions_near(zn, year):
    zi = ZoneInfo(zn)
    out = []
    t = dt.datetime(year, 1, 1, tzinfo=dt.timezone.utc)
    end = dt.datetime(year + 1, 1, 1, tzinfo=dt.timezone.utc)
    step = dt.timedelta(days=1)
    prev = t.astimezone(zi).utcoffset()
    while t < end:
        off = t.astimezone(zi).utcoffset()
        if off != prev:
            lo, hi = t - step, t
            for _ in range(18):
                mid = lo + (hi - lo) // 2
                if mid.astimezone(zi).utcoffset() == prev: lo = mid
                else: hi = mid
            out.append(hi)
            prev = off
        t += step
    return out

print("=== A: DST transitions, both directions, 30 zones x years ===", flush=True)
setzone("UTC")
for z in ZONES:
    for year in [1850, 1900, 1942, 1970, 2024, 2060, 2099]:
        try:
            trs = transitions_near(z, year)
        except Exception:
            continue
        for tr in trs[:6]:
            for d in (-1, 0, 1):
                inst = tr + dt.timedelta(seconds=d)
                C.cmp("trans-rev", "%s %s d=%d" % (z, fUTC(inst), d),
                      "SELECT (TIMESTAMPTZ '%s' AT TIME ZONE '%s')::text" % (fUTC(inst), z))
                wall = tr.astimezone(ZoneInfo(z)).replace(tzinfo=None)
                C.cmp("trans-fwd", "%s wall %s" % (z, fW(wall)),
                      "SELECT (TIMESTAMP '%s' AT TIME ZONE '%s')::text" % (fW(wall), z))

print("=== B: gap/overlap resolution + literals with/without offsets ===", flush=True)
setzone("UTC")
GAPS = [
 ("America/New_York","2024-03-10 02:30:00"),("America/New_York","2024-11-03 01:30:00"),
 ("Europe/Dublin","2024-03-31 01:30:00"),("Europe/Dublin","2024-10-27 01:30:00"),
 ("Australia/Lord_Howe","2024-10-06 02:15:00"),("Australia/Lord_Howe","2024-04-07 01:45:00"),
 ("Pacific/Chatham","2024-09-29 02:45:00"),("Pacific/Kiritimati","1994-12-31 12:00:00"),
 ("Pacific/Apia","2011-12-30 12:00:00"),("Asia/Tehran","2022-09-22 23:30:00"),
 ("Africa/Casablanca","2024-04-14 02:30:00"),("Antarctica/Troll","2024-03-31 01:30:00"),
 ("America/St_Johns","2024-11-03 01:30:00"),
]
for z, wall in GAPS:
    C.cmp("gap-wall", "%s %s" % (z, wall),
          "SELECT (TIMESTAMP '%s' AT TIME ZONE '%s')::text" % (wall, z))
    for tok in ["+05:30", "-0500", "+05", "UTC+3", "Z", "America/New_York"]:
        C.cmp("literal", "spaced %s %s" % (wall, tok),
              "SELECT (TIMESTAMPTZ '%s %s')::text" % (wall, tok))
    for off in ["+05:30", "-05:00", "+00", "Z"]:
        C.cmp("literal-att", "attached %s %s" % (wall, off),
              "SELECT (TIMESTAMPTZ '%s%s')::text" % (wall, off))

print("=== C: timestamp+interval, date_trunc/time_bucket/gen_series across DST ===", flush=True)
for z in ["UTC","America/New_York","Europe/Dublin","Asia/Kolkata","Pacific/Chatham","Australia/Lord_Howe"]:
    setzone(z)
    for t in ["2024-03-09 12:00:00+00","2024-11-02 12:00:00+00",
              "2024-04-06 12:00:00+00","2024-10-05 12:00:00+00"]:
        for iv in ["1 day","24 hours","1 month","7 days","-1 day","1 hour 30 minutes"]:
            C.cmp("tsadd", "%s %s %s" % (z, t, iv),
                  "SELECT (TIMESTAMPTZ '%s' + interval '%s')::text" % (t, iv))
            C.cmp("tsadd3", "%s %s %s" % (z, t, iv),
                  "SELECT (TIMESTAMP '%s' + interval '%s')::text" % (t[:19], iv))
        for u in ["hour","day","week","month"]:
            C.cmp("date_trunc", "%s %s %s" % (z, t, u),
                  "SELECT date_trunc('%s', TIMESTAMPTZ '%s')::text" % (u, t))
            C.cmp("date_trunc3", "%s %s %s" % (z, t, u),
                  "SELECT date_trunc('%s', TIMESTAMPTZ '%s', '%s')::text" % (u, t, z))
        C.cmp("datecast", "%s %s" % (z, t),
              "SELECT (TIMESTAMPTZ '%s')::date::text" % t)
        C.cmp("tsdiff", "%s %s" % (z, t),
              "SELECT (TIMESTAMPTZ '%s' - TIMESTAMPTZ '2024-01-01 00:00:00+00')::text" % t)
    C.cmp("gen_series", z,
          "SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-03-10 04:00:00+00', TIMESTAMPTZ '2024-03-10 09:00:00+00', interval '1 hour') AS s(ts) ORDER BY 1")
    C.cmp("gen_series_f", z,
          "SELECT ts::text FROM generate_series(TIMESTAMPTZ '2024-11-03 04:00:00+00', TIMESTAMPTZ '2024-11-03 09:00:00+00', interval '1 hour') AS s(ts) ORDER BY 1")
    C.cmp("date_bin", z,
          "SELECT date_bin('1 hour', TIMESTAMPTZ '2024-03-10 06:30:00+00', TIMESTAMPTZ '2024-03-10 00:00:00+00')::text")
    print("time_bucket ES-only", z,
          run(ec, "SELECT time_bucket('1 day', TIMESTAMPTZ '2024-11-03 04:30:00+00')::text"), flush=True)
    for f in ["epoch","julian","isodow","isoyear","week","century","millennium","decade",
              "dow","doy","quarter","year","month","day","hour","minute","second",
              "timezone","timezone_hour","timezone_minute"]:
        C.cmp("extract", "%s %s" % (z, f),
              "SELECT extract(%s FROM TIMESTAMPTZ '2024-11-03 05:30:00+00')::text" % f)
    for ts in ["2024-01-01 00:00:00+00","1960-01-01 00:00:00+00",
               "1850-06-15 12:00:00+00","2099-12-31 23:59:59+00"]:
        C.cmp("to_timestamp", "%s %s" % (z, ts),
              "SELECT to_timestamp(%s)::text" % (int(dt.datetime.fromisoformat(ts[:19]).replace(tzinfo=dt.timezone.utc).timestamp()),))
        C.cmp("make_tstz", "%s %s" % (z, ts),
              "SELECT make_timestamptz(2024,3,10,2,30,0,'%s')::text" % z)

print("=== D: POSIX zone strings / session zone ===", flush=True)
for z in ["UTC+3","UTC-3","EST5EDT","EST5EDT,M3.2.0,M11.1.0","<+05>-05","+05",
          "05:30","+05:30","-0500","Z","Zulu","Factory","GMT","EST","CET",
          "PST8PDT","UTC+3:30","ABC-3","XYZ5ABC,M3.2.0/2,M11.1.0/2","America/New_York"]:
    er, ee = run(ec, "SET TIME ZONE '%s'" % z)
    pr, pe = run(pc, "SET TIME ZONE '%s'" % z)
    sr, _ = run(ec, "SHOW TIME ZONE")
    sr2, _ = run(pc, "SHOW TIME ZONE")
    if (ee or pe) or sr != sr2:
        C.mis.append(("posix-set", z, "ERR %s SHOW %s" % (ee, sr), "ERR %s SHOW %s" % (pe, sr2), ""))
    C.cmp("posix-atz", z,
          "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '%s')::text" % z)
    C.cmp("posix-render", z,
          "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text, to_char(TIMESTAMPTZ '2024-06-15 12:00:00+00','TZ OF')")
setzone("UTC")
# SET LOCAL: in an explicit transaction on both engines
for eng in (ec, pc):
    run(eng, "BEGIN")
    run(eng, "SET LOCAL TIME ZONE 'Asia/Kathmandu'")
sr, _ = run(ec, "SHOW TIME ZONE"); sr2, _ = run(pc, "SHOW TIME ZONE")
if sr != sr2: C.mis.append(("setlocal","show",sr,sr2,""))
for eng in (ec, pc): run(eng, "COMMIT")
sr, _ = run(ec, "SHOW TIME ZONE"); sr2, _ = run(pc, "SHOW TIME ZONE")
if sr != sr2: C.mis.append(("setlocal","aftercommit",sr,sr2,""))
# Startup option via connection string (both engines)
for dsn, name in [(None, "es"), (PG_DSN, "pg")]:
    if dsn is None:
        try:
            cc = s.connect(options="-c timezone=UTC+3")
            r, e = run(cc.cursor(), "SHOW TIME ZONE")
            print("ES startup option:", r, e, flush=True)
            cc.close()
        except Exception as ex: print("ES startup option failed:", ex, flush=True)
    else:
        try:
            cc = psycopg.connect(dsn + " options='-c timezone=UTC+3'", autocommit=True)
            r, e = run(cc.cursor(), "SHOW TIME ZONE")
            print("PG startup option:", r, e, flush=True)
            cc.close()
        except Exception as ex: print("PG startup option failed:", ex, flush=True)

print("=== E: to_char temporal tokens / modifiers ===", flush=True)
setzone("America/New_York")
TS = "TIMESTAMPTZ '2024-06-15 17:30:45.123456+00'"
pats = ["YYYY","YYY","YY","Y","Y,YYY","Y5","IYYY","IW","ID","J","Q","W","WW",
 "MM","Month","Mon","mon","month","DD","DDD","day","Day","dy","DY","d","dd","D",
 "HH","HH12","HH24","MI","SS","SSSS","SSSSS","MS","MILLISECONDS","US","FF1","FF3","FF6",
 "AM","A.M.","PM","P.M.","TZ","OF","TZH","TZM","TZM:TZH","RM","CC","BC","EX","EX,EPOCH",
 "FX","FMDay Month DD","YYYY-MM-DD HH24:MI:SS OF","Day, Month DD, YYYY","IW-YYYY",
 "DDTH","DDth","DDTh","MMST","FMMonth","FMFMDD","FMTYYY","mOnTh","hH24","sS",
 "\"quoted\" YYYY","unterminated\" x","Epoch ZX Lorem","DY, DD Mon YYYY","W WW IW Q"]
for p in pats:
    C.cmp("tochar", p, "SELECT to_char(%s, '%s')" % (TS, p))
for inp in ["TIMESTAMP '2024-06-15 17:30:45.123456'","DATE '2024-06-15'",
            "TIME '17:30:45.123456'","interval '1 year 2 mons 3 days 04:05:06.789'",
            "interval '-1 year -2 mons -3 days -04:05:06.789'"]:
    for p in ["YYYY-MM-DD HH24:MI:SS.MS","TZ OF","J","DDD WW","RM","Q","IYYY","SSSSS","FF3"]:
        C.cmp("tochar-kind", "%s %s" % (inp[:20], p),
              "SELECT to_char(%s, '%s')" % (inp, p))
setzone("UTC")

print("=== F: intervalstyle parse/output + BC/edge extract ===", flush=True)
ivs = ["interval '1 year 2 mons 3 days 04:05:06.789'","interval '-1 day -12:00:00'",
       "interval '1 mon -3 hours'","interval '14 mons'","interval '25:00:00'",
       "interval '-0-1 -1 -01:00:00'","interval '1 day'","interval '-1 day'",
       "interval '1.5 days'","interval '60 seconds'","interval '1000000 hours'"]
for style in ["postgres","postgres_verbose","sql_standard","iso_8601"]:
    run(ec, "SET intervalstyle TO '%s'" % style); run(pc, "SET intervalstyle TO '%s'" % style)
    for iv in ivs:
        C.cmp("ivstyle", "%s %s" % (style, iv), "SELECT (%s)::text" % iv)
run(ec,"RESET intervalstyle"); run(pc,"RESET intervalstyle")
setzone("UTC")
for ts in ["0001-01-01 00:00:00","0001-12-31 23:59:59","0044-06-15 12:00:00 BC",
           "0100-01-01 00:00:00 BC","0001-01-01 00:00:00 BC","1900-01-01 00:00:00",
           "2100-06-15 12:00:00","9999-12-31 23:59:59"]:
    for f in ["julian","epoch","isodow","isoyear","week","century","millennium",
              "decade","year","doy","dow","quarter"]:
        C.cmp("bc-extract", "%s %s" % (ts, f),
              "SELECT extract(%s FROM TIMESTAMP '%s')::text" % (f, ts))
        C.cmp("bc-tochar", "%s %s" % (ts, f),
              "SELECT to_char(TIMESTAMP '%s', 'YYYY IYYY CC BC J')" % ts)

print("=== G: per-row (vectorized) extract/to_char over a spanning table ===", flush=True)
for z in ["UTC","America/New_York","Europe/Dublin","Asia/Kathmandu"]:
    setzone(z)
    for eng in (ec, pc):
        run(eng, "DROP TABLE IF EXISTS vtz")
        run(eng, "CREATE TABLE vtz(ts TIMESTAMPTZ, d TIMESTAMP)")
        run(eng, "INSERT INTO vtz VALUES (TIMESTAMPTZ '2024-03-10 00:00:00+00', TIMESTAMP '2024-01-01 00:00:00'),"
                  "(TIMESTAMPTZ '2024-03-10 06:30:00+00', TIMESTAMP '2024-11-03 01:30:00'),"
                  "(TIMESTAMPTZ '2024-11-03 05:30:00+00', TIMESTAMP '2024-06-15 12:00:00')")
    for f in ["julian","epoch","year","hour","isodow","isoyear","week","century","millennium","decade","second","timezone"]:
        C.cmp("vec-extract", "%s %s" % (z, f),
              "SELECT extract(%s FROM ts)::text FROM vtz ORDER BY ts" % f)
        C.cmp("vec-datepart", "%s %s" % (z, f),
              "SELECT date_part('%s', d)::text FROM vtz ORDER BY d" % f)
    C.cmp("vec-tochar", z,
          "SELECT to_char(ts,'YYYY-MM-DD HH24:MI:SS TZ OF') FROM vtz ORDER BY ts")
    C.cmp("vec-atz", z,
          "SELECT (ts AT TIME ZONE '%s')::text FROM vtz ORDER BY ts" % z)
setzone("UTC")

code = C.report(os.path.join(BASE, "probe_report.txt"))
pg.close(); s.stop()
sys.exit(0 if code == 0 else 1)
