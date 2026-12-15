#!/usr/bin/env python3
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timezone as TZ
from zoneinfo import ZoneInfo
s = Server(19620, "controls").start()
def txt(sql):
    r,e,_ = s.q(sql)
    if e: return f"ERR {e}"
    if r and isinstance(r,list) and r and isinstance(r[0],tuple):
        v=r[0][0]
        return v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v,DT) else v
    return r
def rows(sql):
    r,e,_=s.q(sql); return r,e

print("=== PK tstz upsert UTC control ===")
s.show("CREATE TABLE pkutc (tz TIMESTAMPTZ PRIMARY KEY, sym SYMBOL, px DOUBLE)")
r,e=rows("INSERT INTO pkutc VALUES ('2024-01-15 12:00:00','A',1)"); print("insert offsetless UTC",r,e)
r,e=rows("INSERT INTO pkutc VALUES (TIMESTAMPTZ '2024-01-15 12:00:00+00','B',2) ON CONFLICT (tz) DO UPDATE SET px = pkutc.px + EXCLUDED.px RETURNING sym,px"); print("upsert same instant UTC 12Z",r,e)
r,e=rows("SELECT sym,px,(tz)::text FROM pkutc"); print("pkutc UTC read",r,e)
# also literal same wall time no offset duplicate in UTC
r,e=rows("INSERT INTO pkutc VALUES ('2024-01-15 12:00:00','C',3) ON CONFLICT (tz) DO UPDATE SET px = pkutc.px + EXCLUDED.px RETURNING sym,px"); print("upsert offsetless same UTC",r,e)
r,e=rows("SELECT sym,px,(tz)::text FROM pkutc"); print("pkutc after",r,e)

print("=== PK tstz upsert NY offset-explicit control (both with offset) ===")
s.show("CREATE TABLE pkny (tz TIMESTAMPTZ PRIMARY KEY, sym SYMBOL, px DOUBLE)")
s.show("SET TIME ZONE 'America/New_York'")
r,e=rows("INSERT INTO pkny VALUES (TIMESTAMPTZ '2024-01-15 17:00:00+00','A',1)"); print("insert explicit 17Z NY",r,e)
r,e=rows("INSERT INTO pkny VALUES ('2024-01-15 12:00:00','B',2) ON CONFLICT (tz) DO UPDATE SET px = pkny.px + EXCLUDED.px RETURNING sym,px"); print("upsert offsetless 12 NY (=17Z)",r,e)
r,e=rows("SELECT sym,px,(tz)::text FROM pkny"); print("pkny read NY",r,e)
s.show("RESET TIME ZONE")
was = txt("SELECT (TIMESTAMPTZ '2027-01-15 12:00:00+00' AT TIME ZONE 'America/Vancouver')::text")
wasj = DT(2027,1,15,12,tzinfo=TZ.utc).astimezone(ZoneInfo("America/Vancouver"))
print("Vancouver 2027 Jan15 engine=%s py2026f=%s" % (was, wasj))
for inststr in ["2027-01-15 12:00:00","2027-06-15 12:00:00","2026-01-15 12:00:00","2026-06-15 12:00:00","2028-01-15 12:00:00"]:
    inst=DT.strptime(inststr,"%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ.utc)
    print(inststr, "py=", inst.astimezone(ZoneInfo("America/Vancouver")), "engine=", txt("SELECT (TIMESTAMPTZ '"+inststr+"+00' AT TIME ZONE 'America/Vancouver')::text"))
s.stop()
