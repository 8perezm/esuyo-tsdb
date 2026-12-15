#!/usr/bin/env python3
# Compare engine vs system tzdata 2026f (zoneinfo default) vs compiled tzdata 2025b (engine bundled) for grid-fail cases.
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timezone as TZ
import zoneinfo
from zoneinfo import ZoneInfo

# system (2026f) zones first
CASES = [
 ("America/Vancouver","2078-01-15 12:00:00","2078-11-30 02:25:20","2024-06-15 12:00:00"),
 ("America/Vancouver","2078-06-15 12:00:00",None,None),
 ("Atlantic/Reykjavik","1967-01-15 12:00:00","1967-11-13 10:56:08",None),
 ("Europe/Oslo","1945-06-15 12:00:00","1945-11-04 22:08:29","1946-06-15 12:00:00"),
 ("Europe/Amsterdam","1902-06-19 12:53:33",None,None),
 ("America/Port_of_Spain","1906-05-03 07:42:24",None,None),
 ("Asia/Aden","1920-03-08 13:36:51",None,None),
 ("Africa/Conakry","1900-06-15 12:00:00",None,None),
 ("America/Santa_Isabel","1953-05-27 22:12:23",None,None),
 ("Africa/Casablanca","2035-06-10 17:06:01","2026-06-15 12:00:00",None),
 ("Africa/El_Aaiun","2026-06-15 12:00:00",None,None),
 ("Pacific/Midway","1909-04-26 07:13:52",None,None),
 ("Asia/Kathmandu","1900-06-15 12:00:00",None,None),
 ("America/Nassau","1948-07-05 20:17:04","1919-07-29 04:06:43",None),
 ("Asia/Bahrain","1932-09-14 13:16:28",None,None),
 ("Indian/Kerguelen","1923-05-15 18:08:54",None,None),
 ("Antarctica/McMurdo","1925-06-16 14:55:25","1946-12-16 12:26:11",None),
]
system = {}
for zn, *_ in CASES:
    if zn not in system:
        try: system[zn]=ZoneInfo(zn)
        except Exception as e: print("sys zone fail",zn,e)
# switch TZPATH to 2025b compiled
TZDIR = os.path.expanduser("~/bench/wt-review-tz4/tz2025b-zoneinfo")
zoneinfo.reset_tzpath([TZDIR])
old = {}
for zn in system:
    try: old[zn]=ZoneInfo(zn)
    except Exception as e: print("2025b zone fail",zn,e)
print("2025b TZPATH", zoneinfo.TZPATH)

s = Server(19617, "tz2025").start()
def txt(sql):
    r,e,_ = s.q(sql)
    if e: return f"ERR {e}"
    if r and isinstance(r,list) and r and isinstance(r[0],tuple):
        v=r[0][0]
        return v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v,DT) else str(v)
    return str(r)

match2025=0; match2026=0; matchboth=0; matchneither=0; total=0
for zn, a,b,c in CASES:
    for inststr in [a,b,c]:
        if not inststr: continue
        inst = DT.strptime(inststr, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ.utc)
        eng = txt("SELECT (TIMESTAMPTZ '" + inststr + "+00' AT TIME ZONE '" + zn + "')::text")[:19]
        try: m26 = inst.astimezone(system[zn]).strftime("%Y-%m-%d %H:%M:%S")
        except Exception as e: m26=f"ERR {e}"
        try: m25 = inst.astimezone(old[zn]).strftime("%Y-%m-%d %H:%M:%S")
        except Exception as e: m25=f"ERR {e}"
        total+=1
        is25 = (eng==m25); is26=(eng==m26)
        if is25 and is26: matchboth+=1; cls="BOTH"
        elif is25: match2025+=1; cls="2025b(engine bundled)"
        elif is26: match2026+=1; cls="2026f(system)"
        else: matchneither+=1; cls="NEITHER"
        print(f"{cls:22s} {zn} inst={inststr} engine={eng} tz2025b={m25} tz2026f={m26}")
print(f"TOTAL {total} both={matchboth} only2025b={match2025} only2026f={match2026} neither={matchneither}")
# wall->instant for Amsterdam etc
for zn,wallstr in [("Europe/Amsterdam","1902-06-19 12:53:33"),("America/Port_of_Spain","1906-05-03 03:36:20"),("Asia/Aden","1920-03-08 16:36:45"),("Africa/Conakry","1900-06-15 11:05:08")]:
    wall=DT.strptime(wallstr,"%Y-%m-%d %H:%M:%S")
    eng = txt("SELECT (TIMESTAMP '" + wallstr + "' AT TIME ZONE '" + zn + "')::text")[:19]
    m26 = wall.replace(tzinfo=system[zn],fold=0).astimezone(TZ.utc).strftime("%Y-%m-%d %H:%M:%S")
    m25 = wall.replace(tzinfo=old[zn],fold=0).astimezone(TZ.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"WALL {zn} {wallstr} engine={eng} 2025b={m25} 2026f={m26}")
s.stop()
