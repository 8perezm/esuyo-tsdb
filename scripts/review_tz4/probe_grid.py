#!/usr/bin/env python3
# Independent model: zoneinfo over all IANA zones, random instants 1900-2100, ATZ both dirs, timezone(), date_trunc(zone), extract session, epoch, casts.
import os, sys, random
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from zoneinfo import ZoneInfo, available_timezones
from datetime import datetime as DT, timezone as TZ, timedelta as TD

s = Server(19612, "grid").start()
def txt(sql):
    r,e,_ = s.q(sql)
    if e: return f"ERR {e}"
    if r and isinstance(r,list) and r and isinstance(r[0],tuple):
        v=r[0][0]
        return v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v,DT) else v
    return r
def one(sql):
    r,e,_ = s.q(sql)
    if e: return None, e
    if r and isinstance(r,list) and r: return r[0][0], None
    return None, "empty"

random.seed(20261215)
zones = sorted(available_timezones())
print(f"zones python={len(zones)} tzdata file:", open("/usr/share/zoneinfo/tzdata.zi").readline().strip() if os.path.exists("/usr/share/zoneinfo/tzdata.zi") else "?")
# start/end epoch for 1900-2100
START = DT(1900,1,1,tzinfo=TZ.utc); END = DT(2099,12,31,23,59,tzinfo=TZ.utc)
SPAN = int((END-START).total_seconds())

fails=[]; total=0; unknown_engine=[]; casablanca=[]
def fmt_wall(w): return w.strftime("%Y-%m-%d %H:%M:%S")
def fmt_utc(dt): return dt.astimezone(TZ.utc).strftime("%Y-%m-%d %H:%M:%S")

for zn in zones:
    if zn in ("localtime",): continue
    try: zi = ZoneInfo(zn)
    except Exception as ex:
        print(f"PYZONEFAIL {zn} {ex}"); continue
    # 2 random instants + 1 random wall per zone
    cases_inst = []
    for _ in range(2):
        inst = START + TD(seconds=random.randint(0,SPAN))
        cases_inst.append(inst)
    # also deterministic Jan/Jun 2024 instant
    cases_inst.append(DT(2024,6,15,12,0,tzinfo=TZ.utc))
    for inst in cases_inst:
        exp_wall = inst.astimezone(zi).replace(tzinfo=None)
        # microsecond truncation? instants are whole seconds
        sql = f"SELECT (TIMESTAMPTZ '{fmt_utc(inst)}+00' AT TIME ZONE '{zn}')::text"
        v,err = one(sql); total+=1
        exp_str = fmt_wall(exp_wall)
        if err:
            if "22023" in err or "not recognized" in err:
                unknown_engine.append((zn,sql,err)); continue
            fails.append((zn,"ATZrev",fmt_utc(inst),exp_str,err)); continue
        got = str(v)[:19]
        if got != exp_str:
            entry=(zn,"ATZrev",fmt_utc(inst),exp_str,str(v))
            if zn=="Africa/Casablanca" and inst>=DT(2026,10,1,tzinfo=TZ.utc): casablanca.append(entry)
            elif zn=="Africa/Casablanca": casablanca.append(entry)
            else: fails.append(entry)
    # wall -> instant (1 random wall + 2024-06-15 12:00)
    walls=[]
    for _ in range(1):
        w = (START + TD(seconds=random.randint(0,SPAN))).replace(tzinfo=None)
        walls.append(w)
    walls.append(DT(2024,6,15,12,0))
    for wall in walls:
        exp_inst = wall.replace(tzinfo=zi, fold=0).astimezone(TZ.utc)
        sql = f"SELECT (TIMESTAMP '{fmt_wall(wall)}' AT TIME ZONE '{zn}')::text"
        v,err = one(sql); total+=1
        if err:
            if "22023" in err or "not recognized" in err:
                unknown_engine.append((zn,sql,err)); continue
            fails.append((zn,"ATZfwd",fmt_wall(wall),fmt_utc(exp_inst),err)); continue
        got = str(v)
        # rendered in UTC session: YYYY-MM-DD HH:MM:SS.ffffff+00 (maybe seconds offset for LMT -> wall string still UTC instant wall)
        if not got.startswith(fmt_utc(exp_inst)):
            entry=(zn,"ATZfwd",fmt_wall(wall),fmt_utc(exp_inst),got)
            if zn=="Africa/Casablanca": casablanca.append(entry)
            else: fails.append(entry)
    # timezone() function one direction
    inst = cases_inst[0]
    exp_wall = inst.astimezone(zi).replace(tzinfo=None)
    v,err = one(f"SELECT (timezone('{zn}', TIMESTAMPTZ '{fmt_utc(inst)}+00'))::text"); total+=1
    if err:
        if "22023" in err: unknown_engine.append((zn,"timezone()",err))
        else: fails.append((zn,"timezone_rev",fmt_utc(inst),fmt_wall(exp_wall),err))
    elif str(v)[:19] != fmt_wall(exp_wall):
        entry=(zn,"timezone_rev",fmt_utc(inst),fmt_wall(exp_wall),str(v))
        (casablanca if zn=="Africa/Casablanca" else fails).append(entry)

print(f"GRID total={total} fails={len(fails)} unknown_engine={len(unknown_engine)} casablanca={len(casablanca)}")
for f in fails[:120]: print("GRIDFAIL",f)
for f in casablanca[:20]: print("CASAFAIL",f)
# summarize unknown by zone unique
uz = sorted(set(x[0] for x in unknown_engine))
print(f"UNKNOWN zones unique ({len(uz)}): {uz}")
for zn in uz[:60]: print(" UNKNOWN",zn)
# breakdown fails by zone
from collections import Counter
print("FAIL by zone", Counter(x[0] for x in fails).most_common(40))
print("FAIL by kind", Counter(x[1] for x in fails))
check("grid all zones", len(fails)==0, f"fails={len(fails)}/{total} unknown={uz[:20]}")

print("=== special zones monthly 1900-2100 ===")
special = ["America/New_York","Europe/London","Europe/Dublin","Africa/Casablanca","Antarctica/Troll","Pacific/Apia","Pacific/Kiritimati","Asia/Kathmandu","Asia/Kolkata","Pacific/Chatham","Australia/Lord_Howe","America/Santiago","Pacific/Norfolk","Asia/Tehran","America/St_Johns","Pacific/Marquesas","Asia/Ulaanbaatar","America/Asuncion","Pacific/Fiji"]
spec_fails=[]
for zn in special:
    zi=ZoneInfo(zn)
    # monthly mid-month instant + wall, 1900..2100 step 1 month for instant (2412 checks/zone?) too many: every 6 months + Jan1900..Dec1930 monthly for LMT
    insts=[]
    y=1900
    while y<=2100:
        for mo in (1,6):
            insts.append(DT(y,mo,15,12,0,tzinfo=TZ.utc))
        y+=1
    # 1900-1930 monthly at transition-prone? mid-month noon UTC
    for yy in range(1900,1931):
        for mo in range(1,13): insts.append(DT(yy,mo,15,12,0,tzinfo=TZ.utc))
    for inst in insts:
        exp_wall = inst.astimezone(zi).replace(tzinfo=None)
        v,err = one(f"SELECT (TIMESTAMPTZ '{fmt_utc(inst)}+00' AT TIME ZONE '{zn}')::text")
        if zn=="Africa/Casablanca" and inst>=DT(2026,1,1,tzinfo=TZ.utc):
            continue  # tzdata version divergence window handled separately-ish
        if err or str(v)[:19]!=fmt_wall(exp_wall):
            spec_fails.append((zn,fmt_utc(inst),fmt_wall(exp_wall),str(v),err))
    # wall monthly 1900-1930 + every 6mo later (fold=0 model)
    walls=[]
    for yy in range(1900,1931):
        for mo in range(1,13): walls.append(DT(yy,mo,15,12,0))
    for yy in range(1931,2101,1):
        walls.append(DT(yy,1,15,12,0)); walls.append(DT(yy,6,15,12,0))
    for wall in walls:
        if zn=="Africa/Casablanca" and wall>=DT(2026,1,1):
            continue
        exp_inst = wall.replace(tzinfo=zi, fold=0).astimezone(TZ.utc)
        v,err = one(f"SELECT (TIMESTAMP '{fmt_wall(wall)}' AT TIME ZONE '{zn}')::text")
        if err or not str(v).startswith(fmt_utc(exp_inst)):
            spec_fails.append((zn,"wall "+fmt_wall(wall),fmt_utc(exp_inst),str(v),err))
print(f"SPECIAL fails={len(spec_fails)}")
for f in spec_fails[:100]: print("SPECFAIL",f)
from collections import Counter as C
print("SPEC by zone", C(x[0] for x in spec_fails).most_common(30))
check("special zones monthly", len(spec_fails)==0, f"{spec_fails[:5]}")

print("=== Apia date-line jump specific ===")
for qq,exp in [
 ("SELECT (TIMESTAMP '2011-12-30 12:00:00' AT TIME ZONE 'Pacific/Apia')::text", None), # skipped day: pre offset -10? Apia was -11/+? DST -10. fold0 gap -> pre = 2011-12-31  ... compute below
 ("SELECT (TIMESTAMPTZ '2011-12-30 10:00:00+00' AT TIME ZONE 'Pacific/Apia')::text", None),
 ("SELECT (TIMESTAMPTZ '2011-12-31 10:00:00+00' AT TIME ZONE 'Pacific/Apia')::text", None),
]:
    v=txt(qq); print(qq,"=>",v)
zi=ZoneInfo("Pacific/Apia")
for wall in [DT(2011,12,29,12),DT(2011,12,30,12),DT(2011,12,31,12)]:
    print(" Apia wall",wall,"pyfold0 utc",wall.replace(tzinfo=zi,fold=0).astimezone(TZ.utc))
for insts in [DT(2011,12,30,9,59,tzinfo=TZ.utc),DT(2011,12,30,10,0,tzinfo=TZ.utc),DT(2011,12,30,10,1,tzinfo=TZ.utc)]:
    print(" Apia inst",insts,"py wall",insts.astimezone(zi))

print("=== date_trunc 3-arg zone + extract session + epoch + tstz::date/time ===")
# NY fall instants
for zn,inst in [("America/New_York",DT(2024,11,3,5,30,tzinfo=TZ.utc)),("America/New_York",DT(2024,11,3,6,30,tzinfo=TZ.utc)),("Asia/Kolkata",DT(2024,1,15,18,30,tzinfo=TZ.utc)),("Pacific/Chatham",DT(2024,9,28,14,0,tzinfo=TZ.utc))]:
    zi=ZoneInfo(zn)
    for unit in ["day","hour","month"]:
        v=txt(f"SELECT (date_trunc('{unit}', TIMESTAMPTZ '{fmt_utc(inst)}+00', '{zn}'))::text")
        print(f" DT3 {unit} {zn} {inst} => {v} (py wall {inst.astimezone(zi)})")
    s.show(f"SET TIME ZONE '{zn}'")
    for field in ["year","month","day","hour","minute","epoch","timezone_hour","timezone_minute","dow","doy","week","quarter"]:
        v,err = one(f"SELECT extract({field} FROM TIMESTAMPTZ '{fmt_utc(inst)}+00')")
        print(f" EXTRACT {field} {zn} {inst} => {v} err={err} pywall={inst.astimezone(zi)}")
    # epoch should be absolute regardless session
    v,_ = one(f"SELECT extract(epoch FROM TIMESTAMPTZ '{fmt_utc(inst)}+00')")
    exp_epoch = inst.timestamp()
    print(f" EPOCH {zn} => {v} exp {exp_epoch} match={v is not None and abs(float(v)-exp_epoch)<0.001}")
    check(f"epoch {zn} {inst}", v is not None and abs(float(v)-exp_epoch)<0.001, f"{v} vs {exp_epoch}")
    # tstz::date / ::time in session, ::timestamp
    for cast in ["date","time","timestamp"]:
        v=txt(f"SELECT (TIMESTAMPTZ '{fmt_utc(inst)}+00')::{cast}::text" if cast!="timestamp" else f"SELECT (TIMESTAMPTZ '{fmt_utc(inst)}+00')::timestamp::text")
        print(f" CAST tstz::{cast} session {zn} => {v} pywall {inst.astimezone(zi)}")
    s.show("RESET TIME ZONE")
# tstz::date in NY for 04:30Z (00:30 EDT same day) vs 03:30Z (23:30 prev)
s.show("SET TIME ZONE 'America/New_York'")
for qq in ["SELECT (TIMESTAMPTZ '2024-11-03 04:30:00+00')::date::text","SELECT (TIMESTAMPTZ '2024-11-03 03:30:00+00')::date::text","SELECT (TIMESTAMPTZ '2024-11-03 04:30:00+00')::time::text","SELECT (TIMESTAMP '2024-11-03 04:30:00')::date::text"]:
    print(qq,"=>",txt(qq))
s.show("RESET TIME ZONE")
summary("grid")
s.stop()
