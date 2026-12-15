#!/usr/bin/env python3
# Re-verify N1-N23 (tz2) against round-2 build. Port 19611.
import os, sys, struct
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime as DT, timezone as TZ, timedelta as TD, date, time as DTime

s = Server(19611, "verify").start()
def txt(sql):
    r,e,_ = s.q(sql)
    if e: return f"ERR {e}"
    if r and isinstance(r,list) and r and isinstance(r[0],tuple): return r[0][0]
    return r
def rows(sql):
    r,e,_ = s.q(sql); return r,e
def norm_bool(v): return v

print("=== N1 GROUP BY sym,date_trunc(tstz) designated ===")
s.show("DROP TABLE IF EXISTS gb")
s.show("CREATE TABLE gb (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO gb VALUES (TIMESTAMPTZ '2024-11-03 04:30:00+00','A',1),(TIMESTAMPTZ '2024-11-03 05:30:00+00','A',2),(TIMESTAMPTZ '2024-11-03 06:30:00+00','A',3),(TIMESTAMPTZ '2024-11-03 07:30:00+00','A',4),(TIMESTAMPTZ '2024-11-04 04:30:00+00','A',5),(TIMESTAMPTZ '2024-11-04 05:30:00+00','A',6)")
s.show("SET TIME ZONE 'America/New_York'")
r,e,d = s.q("SELECT date_trunc('day', tz)::text, sym, COUNT(*) FROM gb GROUP BY sym, date_trunc('day', tz) ORDER BY 1")
print(f"N1 sym+day NY => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
check("N1 sym+day NY counts 5/1", r is not None and len(r)==2 and r[0][2]==5 and r[1][2]==1, f"{r} {e}")
check("N1 sym+day NY labels zoned", r is not None and "-04" in str(r[0][0]) and "-05" in str(r[1][0]), f"{r}")
r,e,d = s.q("SELECT date_trunc('day', tz), sym, COUNT(*) FROM gb GROUP BY sym, date_trunc('day', tz) ORDER BY 1")
print(f"N1 sym+day NY no-cast => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
check("N1 sym+day OID 1184", d is not None and d[0].type_code==1184, f"{d} {r}")
# clustered sealed variant (bulk bucket rewrite suspect)
s.show("CREATE TABLE gbc (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
s.show("INSERT INTO gbc VALUES (TIMESTAMPTZ '2024-11-03 04:30:00+00','A',1),(TIMESTAMPTZ '2024-11-03 05:30:00+00','A',2),(TIMESTAMPTZ '2024-11-03 06:30:00+00','A',3),(TIMESTAMPTZ '2024-11-03 07:30:00+00','A',4),(TIMESTAMPTZ '2024-11-04 04:30:00+00','A',5),(TIMESTAMPTZ '2024-11-04 05:30:00+00','A',6)")
s.q("SEAL TABLE gbc FOR DATE '2024-11-03'"); s.q("SEAL TABLE gbc FOR DATE '2024-11-04'")
r,e,d = s.q("SELECT date_trunc('day', tz)::text, sym, COUNT(*) FROM gbc GROUP BY sym, date_trunc('day', tz) ORDER BY 1")
print(f"N1 clustered sealed => {r} {e}")
check("N1 clustered sealed 5/1", r is not None and len(r)==2 and r[0][2]==5 and r[1][2]==1, f"{r}")
r,e,d = s.q("SELECT date_trunc('hour', tz)::text, sym, COUNT(*) FROM gbc GROUP BY sym, date_trunc('hour', tz) ORDER BY 1,2")
print(f"N1 clustered hour => {r} {e}")
# hour buckets NY: 00-04,01-04,01-05,02-05,23(Nov3)-05? actually 04:30Z Nov4=23:30EST Nov3 ->23-05, 05:30Z=00:30EST Nov4 ->00-05 : 6 buckets each1
check("N1 clustered hour 6 buckets", r is not None and len(r)==6 and all(x[2]==1 for x in r), f"{r}")
# nondesignated + sym
s.show("CREATE TABLE gbn (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO gbn VALUES ('2024-01-01 00:00:00',TIMESTAMPTZ '2024-11-03 04:30:00+00','A',1),('2024-01-01 00:00:00',TIMESTAMPTZ '2024-11-04 04:30:00+00','A',5),('2024-06-01 00:00:00',TIMESTAMPTZ '2024-11-04 05:30:00+00','A',6)")
r,e=rows("SELECT date_trunc('day', tz)::text, sym, COUNT(*) FROM gbn GROUP BY sym, date_trunc('day', tz) ORDER BY 1")
print(f"N1 nondesig sym+day NY => {r} {e}")
check("N1 nondesig 2/1", r is not None and len(r)==2 and r[0][2]==2 and r[1][2]==1, f"{r}")
# time_bucket sym+tz, xbar?
for qq in ["SELECT time_bucket('1 day', tz)::text, sym, COUNT(*) FROM gb GROUP BY sym, time_bucket('1 day', tz) ORDER BY 1",
           "SELECT date_trunc('day', tz, 'America/New_York')::text, sym, COUNT(*) FROM gb GROUP BY sym, date_trunc('day', tz, 'America/New_York') ORDER BY 1"]:
    r,e=rows(qq); print(f"N1extra {qq} => {r} {e}")
s.show("RESET TIME ZONE")

print("=== N2 designated offset-less INSERT + typed literals/casts ===")
s.show("CREATE TABLE dv (tz TIMESTAMPTZ, sym SYMBOL)")
s.show("SET TIME ZONE 'America/New_York'")
for label,val in [("bare","'2024-01-15 12:00:00'"),("lit","TIMESTAMPTZ '2024-01-15 12:00:00'"),("cast","'2024-01-15 12:00:00'::timestamptz"),("at","TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'America/New_York'")]:
    s.show(f"INSERT INTO dv VALUES ({val},'{label}')")
r,e=rows("SELECT sym,(tz)::text FROM dv ORDER BY sym"); print("N2 NY render",r,e)
check("N2 all 12:00-05 NY", r is not None and all("2024-01-15 12:00:00" in str(x[1]) and "-05" in str(x[1]) for x in r) and len(r)==4, f"{r}")
s.show("RESET TIME ZONE")
r,e=rows("SELECT sym,(tz)::text FROM dv ORDER BY sym"); print("N2 UTC render",r,e)
check("N2 UTC 17:00Z", r is not None and all("17:00:00" in str(x[1]) for x in r), f"{r}")
# UPDATE designated + nondesig offsetless, and param-ish via cast in UPDATE
s.show("CREATE TABLE dv2 (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO dv2 VALUES ('2024-01-01 00:00:00', TIMESTAMPTZ '2024-01-01 00:00:00+00','A',1)")
s.show("SET TIME ZONE 'America/New_York'")
r,e=rows("UPDATE dv2 SET tz='2024-01-15 12:00:00' WHERE sym='A' RETURNING (tz)::text"); print("N2 upd nondesig offsetless NY",r,e)
check("N2 UPDATE offsetless NY 12-05", r is not None and "12:00:00" in str(r[0][0]) and "-05" in str(r[0][0]), f"{r} {e}")
s.show("RESET TIME ZONE")

print("=== N3 file COPY FROM + N4/N5 COPY matrix ===")
cd=s.copy_dir
for label,ddl,fn,line in [
 ("m_desig","CREATE TABLE m_desig (tz TIMESTAMPTZ, sym SYMBOL)","m_desig.csv","2024-01-15 12:00:00,FILED\n"),
 ("m_nondesig","CREATE TABLE m_nondesig (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL)","m_nondesig.csv","2024-01-15 12:00:00,2024-01-15 12:00:00,FILEN\n"),
 ("m_desig_txt","CREATE TABLE m_desig_txt (tz TIMESTAMPTZ, sym SYMBOL)","m_desig.txt","2024-01-15 12:00:00\tFILET\n"),
]:
    s.show(f"DROP TABLE IF EXISTS {label}"); s.show(ddl)
    open(os.path.join(cd,fn),"w").write(line)
s.show("SET TIME ZONE 'America/New_York'")
r,e,_=s.q("COPY m_desig FROM 'm_desig.csv' WITH (FORMAT csv)"); print("N3 file desig csv",r,e)
r,e,_=s.q("COPY m_nondesig FROM 'm_nondesig.csv' WITH (FORMAT csv)"); print("N3 file nondesig csv",r,e)
r,e,_=s.q("COPY m_desig_txt FROM 'm_desig.txt' WITH (FORMAT text)"); print("N3 file desig text",r,e)
for t in ["m_desig","m_nondesig","m_desig_txt"]:
    r,e=rows(f"SELECT sym,(tz)::text FROM {t}"); print(f" N3 {t} NY",r,e)
    check(f"N3 {t} file NY 12-05", r is not None and "12:00:00" in str(r[0][1]) and "-05" in str(r[0][1]), f"{r}")
# STDIN controls
try:
    with s.cur.copy("COPY m_desig FROM STDIN WITH (FORMAT csv)") as cp: cp.write("2024-01-15 12:00:00,STDIN\n")
    print("N3 stdin ok")
except Exception as ex: print("N3 stdin err",ex)
r,e=rows("SELECT sym,(tz)::text FROM m_desig ORDER BY sym"); print("N3 desig stdin+file NY",r,e)
s.show("RESET TIME ZONE")
r,e=rows("SELECT sym,(tz)::text FROM m_nondesig"); check("N3 UTC render 17Z", r is not None and "17:00:00" in str(r[0][1]), f"{r}")
# N4 binary DATE FROM PG format (BE 4-byte) and own TO roundtrip
def us(dt): return int((dt-DT(2000,1,1)).total_seconds()*1_000_000)
hdr=b"PGCOPY\n\xff\r\n\x00"+struct.pack(">ii",0,0)
def field(v): return struct.pack(">i",len(v))+v
def try_bin(label, ddl, vals_list):
    s.show(f"DROP TABLE IF EXISTS {label}"); s.show(ddl)
    payload=hdr
    for vals in vals_list: payload+=struct.pack(">h",len(vals))+b"".join(field(v) for v in vals)+b"\xff\xff"
    try:
        with s.cur.copy(f"COPY {label} FROM STDIN WITH (FORMAT binary)") as cp: cp.write(payload)
        print(f" BINFROM {label} ok"); return True
    except Exception as ex: print(f" BINFROM {label} ERR {ex}"); return False
ok=try_bin("b_date","CREATE TABLE b_date (d DATE, sym SYMBOL)", [[struct.pack(">i",(date(2024,1,15)-date(2000,1,1)).days), b"A"]])
r,e=rows("SELECT (d)::text,sym FROM b_date"); print("N4 b_date read",r,e)
check("N4 binary DATE 4byte FROM", ok and r is not None and "2024-01-15" in str(r[0][0]), f"{r} {e}")
# own TO->FROM binary date + interval TO parse
s.show("CREATE TABLE rt_date (d DATE, sym SYMBOL)")
s.show("INSERT INTO rt_date VALUES ('2024-01-15','A'),('2024-06-15','B')")
raw=b""
try:
    with s.cur.copy("COPY rt_date TO STDOUT WITH (FORMAT binary)") as cp:
        for ch in cp: raw+=bytes(ch)
    print("N4 rt_date TO binary",raw)
except Exception as ex: print("rt TO err",ex); raw=b""
s.show("CREATE TABLE rt_date2 (d DATE, sym SYMBOL)")
try:
    with s.cur.copy("COPY rt_date2 FROM STDIN WITH (FORMAT binary)") as cp: cp.write(raw)
    print("N4 rt FROM own ok")
except Exception as ex: print("N4 rt FROM own ERR",ex)
r,e=rows("SELECT (d)::text,sym FROM rt_date2 ORDER BY sym"); print("N4 rt2 read",r,e)
check("N4 own binary DATE roundtrip", r is not None and len(r)==2, f"{r}")
# N5 binary interval TO: must be 16-byte PG (months i32 BE, days i32, us i64) ; also test time/d/tstz widths
raw=b""
try:
    with s.cur.copy("COPY (SELECT interval '1 mon 2 days 03:04:05.123456' AS iv, DATE '2024-01-15' AS d, TIME '06:30:15' AS tm, TIMESTAMPTZ '2024-01-15 17:00:00+00' AS tz, TIMESTAMP '2024-01-15 12:00:00' AS ts) TO STDOUT WITH (FORMAT binary)") as cp:
        for ch in cp: raw+=bytes(ch)
    print("N5 COPYSEL binary raw",raw)
    if raw[:11]==b"PGCOPY\n\xff\r\n\x00":
        off=19; n,=struct.unpack(">h",raw[off:off+2]); off+=2; print(" nfields",n)
        fields=[]
        for i in range(n):
            ln,=struct.unpack(">i",raw[off:off+4]); off+=4; fields.append(raw[off:off+ln]); print(f"  f{i} len={ln} {raw[off:off+ln]!r} hex={raw[off:off+ln].hex()}"); off+=ln
        # PG interval: months=1,days=2,us=(3*3600+4*60+5)*1e6+123456
        exp_iv = struct.pack(">iiq",1,2,(3*3600+4*60+5)*1000000+123456)
        exp_iv_alt = struct.pack(">qii",(3*3600+4*60+5)*1000000+123456,2,1)  # guide wording (time,days,months)
        check("N5 interval binary PG order months,days,us", len(fields)>=1 and fields[0]==exp_iv, f"got {fields[0].hex() if fields else None} expPG {exp_iv.hex()} expAlt {exp_iv_alt.hex()}")
        check("N5 date binary 4byte", len(fields)>1 and fields[1]==struct.pack(">i",(date(2024,1,15)-date(2000,1,1)).days), f"{fields[1].hex() if len(fields)>1 else None}")
    else:
        check("N5 binary header", False, f"{raw[:20]}")
except Exception as ex: print("copysel err",ex); check("N5 interval binary", False, str(ex))
# binary FROM interval? try crafting into ... no interval column; skip (SELECT copy TO only). Also binary FROM timetz/time/date/tstz/ts via try_bin above tz2
for label,ddl,vals,col in [
 ("b_tstz","CREATE TABLE b_tstz (tz TIMESTAMPTZ, sym SYMBOL)",[[struct.pack(">q",us(DT(2024,1,15,17))),b"A"]],"tz"),
 ("b_time","CREATE TABLE b_time (tm TIME, sym SYMBOL)",[[struct.pack(">q",(6*3600+1800+15)*1000000),b"A"]],"tm"),
 ("b_ts","CREATE TABLE b_ts (ts TIMESTAMP, sym SYMBOL)",[[struct.pack(">q",us(DT(2024,1,15,12))),b"A"]],"ts"),
]:
    ok=try_bin(label,ddl,vals); r,e=rows(f"SELECT ({col})::text,sym FROM {label}"); print(f"BIN {label}",r,e); check(f"binary FROM {label}", ok and r is not None, f"{r}")

print("=== N6 JSON ===")
s.show("SET TIME ZONE 'America/New_York'")
json_cases=[
 ("SELECT to_json(TIMESTAMPTZ '2024-01-15 17:00:00+00')::text", "2024-01-15T12:00:00-05:00"),
 ("SELECT to_json(TIME '06:30:15')::text", "06:30:15"),
 ("SELECT to_json(DATE '2024-01-15')::text", "2024-01-15"),
 ("SELECT to_json(TIMESTAMP '2024-01-15 12:00:00')::text", "2024-01-15T12:00:00"),
]
for sql,exp in json_cases:
    v=txt(sql); print(f"JSON {sql} => {v!r} exp~{exp}"); check(f"N6 {sql[:45]}", isinstance(v,str) and exp in v, f"actual={v!r}")
s.show("CREATE TABLE jt (tz TIMESTAMPTZ, tm TIME, d DATE, sym SYMBOL)")
s.show("INSERT INTO jt VALUES (TIMESTAMPTZ '2024-01-15 17:00:00+00','06:30:15','2024-01-15','A'),(TIMESTAMPTZ '2024-06-15 12:00:00+00','07:00:00','2024-06-15','B')")
for sql in ["SELECT to_jsonb(tz)::text FROM jt WHERE sym='A'","SELECT json_agg(tz)::text FROM jt","SELECT jsonb_agg(tm)::text FROM jt","SELECT json_agg(d)::text FROM jt","SELECT json_build_object('tz',tz,'tm',tm,'d',d)::text FROM jt WHERE sym='A'","SELECT json_object_agg(sym,tz)::text FROM jt"]:
    r,e=rows(sql); print(f"JSONT {sql} => {r} {e}")
s.show("RESET TIME ZONE")

print("=== N7 array_agg OIDs + elements ===")
for sql,expoid,expfrag in [
 ("SELECT array_agg(tz) FROM jt",1185,"2024-01-15"),
 ("SELECT array_agg(tm) FROM jt",1183,"06:30:15"),
 ("SELECT array_agg(d) FROM jt",1182,"2024-01-15"),
]:
    r,e,d=s.q(sql); print(f"ARRAGG {sql} => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
    check(f"N7 {sql} OID", d is not None and d[0].type_code==expoid, f"{d}")
    check(f"N7 {sql} elems", r is not None and expfrag in str(r[0][0]), f"{r}")
r,e,d=s.q("SELECT array_agg(iv) FROM (SELECT interval '1 day' AS iv UNION ALL SELECT interval '2 hours') t")
print(f"ARRAGG interval => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
check("N7 array_agg interval OID1187", d is not None and d[0].type_code==1187, f"{d} {r}")
# ::text of date array must not contain timestamp00
v=txt("SELECT (array_agg(d))::text FROM jt"); print(" array_agg d ::text",v)
check("N7 array_agg date text elems date-only", v is not None and "2024-01-15" in str(v) and "00:00:00" not in str(v), f"{v}")

print("=== N8 pg_type catalog ===")
r,e=rows("SELECT oid, typname FROM pg_type WHERE typname IN ('interval','time','timetz','timestamptz','timestamp','date','_interval','_time','_timestamptz','_date','_text','json','jsonb','_timestamp') ORDER BY oid")
print("N8 pg_type =>",r,e)
need={1082:'date',1083:'time',1114:'timestamp',1182:'_date',1183:'_time',1184:'timestamptz',1185:'_timestamptz',1186:'interval',1187:'_interval',1266:'timetz'}
got={x[0]:x[1] for x in r} if r else {}
for oid,name in need.items():
    check(f"N8 pg_type {oid} {name}", got.get(oid)==name, f"got={got.get(oid)} all={got}")
for oid in [1186,1083,1082,1187,1182,1183,1185]:
    r,e=rows(f"SELECT typname FROM pg_type WHERE oid={oid}"); print(f" N8 oid {oid} => {r} {e}")

print("=== N12 generate_series tstz ===")
s.show("SET TIME ZONE 'America/New_York'")
r,e,d=s.q("SELECT pg_typeof(ts), (ts)::text FROM generate_series(TIMESTAMPTZ '2024-03-09 17:00:00+00', TIMESTAMPTZ '2024-03-12 17:00:00+00', interval '1 day') AS s(ts) ORDER BY ts")
print(f"N12 gs tstz 1day NY => {r} {e} desc={[(x.name,x.type_code) for x in d] if d else None}")
check("N12 gs tstz OID1184", d is not None and d[1].type_code==1184, f"{d}")
check("N12 gs tstz pg_typeof", r is not None and r[0][0]=="timestamp with time zone", f"{r}")
# PG calendar day: 12:00EST Mar9, +1cal=12EDT Mar10, Mar11, Mar12 12EDT (times render -04)
if r: print(" N12 values",[x[1] for x in r])
r,e,d=s.q("SELECT (ts)::text FROM generate_series(TIMESTAMPTZ '2024-11-03 04:00:00+00', TIMESTAMPTZ '2024-11-03 09:00:00+00', interval '1 hour') AS s(ts) ORDER BY ts")
print(f"N12 gs hourly fall NY => {r} {e}")
check("N12 gs hourly fall both 01s", r is not None and len(r)==6, f"{r}")
s.show("RESET TIME ZONE")

print("=== N13 array constructors/casts ===")
for sql,exp in [
 ("SELECT (ARRAY[1,2,3])::text","{1,2,3}"),
 ("SELECT ('{2024-01-15,2024-06-15}'::date[])::text","2024-01-15"),
 ("SELECT ('{06:30:15,07:00:00}'::time[])::text","06:30:15"),
 ("SELECT ('{x,y}'::text[])::text","x"),
 ("SELECT ('{\"1 day\",\"02:00:00\"}'::interval[])::text","1 day"),
]:
    v=txt(sql); print(f"N13 {sql} => {v!r}"); check(f"N13 {sql[:50]}", isinstance(v,str) and exp in v and not v.startswith("ERR"), f"{v!r}")
v=txt("SELECT ('{2024-01-15 17:00:00+00}'::timestamptz[])::text"); print("N13 tstz[] =>",v)
check("N13 tstz[] cast", isinstance(v,str) and "2024-01-15" in v, f"{v}")
for typ in ["date[]","timestamptz[]","time[]","interval[]","text[]","timestamp[]"]:
    r,e,d=s.q(f"SELECT pg_typeof('{{}}'::{typ})"); print(f" pg_typeof empty {typ} => {r} {e} desc={d}")

print("=== N15 date=tstz session ===")
s.show("SET TIME ZONE 'America/New_York'")
r,e=rows("SELECT DATE '2024-01-15' = TIMESTAMPTZ '2024-01-15 05:00:00+00'"); print("N15 date=tstz NY midnight",r,e)
check("N15 date=tstz true", r is not None and r[0][0]==True, f"{r}")
r,e=rows("SELECT (DATE '2024-01-15')::timestamptz"); print("N15 date::tstz (NY midnight=05Z)",r,e)
# also via ::text in UTC session check instant
s.show("RESET TIME ZONE")
v=txt("SELECT (DATE '2024-01-15'::timestamptz)::text"); print("N15 date::tstz UTC render after reset (should be 00Z if NY midnight stored)",v)
s.show("SET TIME ZONE 'America/New_York'")
for qq in ["SELECT DATE '2024-01-15' < TIMESTAMPTZ '2024-01-15 05:00:00+00'","SELECT DATE '2024-01-15' <= TIMESTAMPTZ '2024-01-15 05:00:00+00'","SELECT TIMESTAMPTZ '2024-01-15 05:00:00+00' = DATE '2024-01-15'"]:
    r,e=rows(qq); print(f"N15 {qq} => {r} {e}")
s.show("RESET TIME ZONE")

print("=== N16 date_trunc hour repeated ===")
s.show("SET TIME ZONE 'America/New_York'")
v1=txt("SELECT (date_trunc('hour', TIMESTAMPTZ '2024-11-03 05:30:00+00'))::text")
v2=txt("SELECT (date_trunc('hour', TIMESTAMPTZ '2024-11-03 06:30:00+00'))::text")
print(f"N16 trunc hour EDT={v1} EST={v2}")
check("N16 distinct repeated hour", v1!=v2 and "-04" in str(v1) and "-05" in str(v2), f"{v1} vs {v2}")
s.show("RESET TIME ZONE")

print("=== N17 extract decade/century/millennium/julian ===")
for sql,exp in [
 ("SELECT extract(decade FROM TIMESTAMP '2024-01-15')",202),
 ("SELECT extract(century FROM TIMESTAMP '2024-01-15')",21),
 ("SELECT extract(millennium FROM TIMESTAMP '2024-01-15')",3),
 ("SELECT extract(decade FROM interval '15 years')",1),
 ("SELECT extract(century FROM interval '150 years')",1),
 ("SELECT extract(millennium FROM interval '2500 years')",2),
]:
    r,e=rows(sql); print(f"N17 {sql} => {r} {e}"); check(f"N17 {sql[:55]}", r is not None and float(r[0][0])==exp, f"{r} {e}")
r,e=rows("SELECT extract(julian FROM DATE '2024-01-15')"); print("N17 julian date =>",r,e)
# PG julian day for 2024-01-15 00:00 = 2460324.5 ?
check("N17 julian date ~2460324.5", r is not None and abs(float(r[0][0])-2460324.5)<0.01, f"{r}")
r,e=rows("SELECT extract(julian FROM TIMESTAMP '2024-01-15 12:00:00')"); print("N17 julian ts noon =>",r,e)
check("N17 julian ts noon 2460325.0", r is not None and abs(float(r[0][0])-2460325.0)<0.01, f"{r}")

print("=== N18 date_trunc interval, make_interval named, age ===")
for sql,exp in [
 ("SELECT (date_trunc('day', interval '2 days 03:47:33'))::text","2 days"),
 ("SELECT (date_trunc('month', interval '1 year 2 mons 3 days'))::text","1 year 2 mons"),
 ("SELECT (date_trunc('hour', interval '2 days 03:47:33'))::text","2 days 03:00:00"),
 ("SELECT (make_interval(days => 10))::text","10 days"),
 ("SELECT (make_interval(years => 1, months => 2, days => 3, hours => 4))::text","1 year 2 mons 3 days 04:00:00"),
 ("SELECT (age(TIMESTAMP '2024-03-01', TIMESTAMP '2024-01-15'))::text","1 mon 17 days"),
]:
    v=txt(sql); print(f"N18 {sql} => {v!r} exp {exp!r}"); check(f"N18 {sql[:50]}", v==exp, f"actual={v!r}")
# age tstz, age negative
for sql in ["SELECT (age(TIMESTAMPTZ '2024-03-01 12:00:00+00', TIMESTAMPTZ '2024-01-15 12:00:00+00'))::text",
            "SELECT (age(TIMESTAMP '2024-01-15', TIMESTAMP '2024-03-01'))::text",
            "SELECT (make_interval(1,2,3,4))::text",
            "SELECT (make_interval(secs => 90))::text"]:
    print(f"N18extra {sql} => {txt(sql)}")

print("=== N19 TIME::timestamp 2000 ===")
v=txt("SELECT (TIME '06:30:15'::timestamp)::text"); print("N19 TIME::ts =>",v)
check("N19 TIME::timestamp 2000-01-01", isinstance(v,str) and v.startswith("2000-01-01 06:30:15"), f"{v}")
v=txt("SELECT (TIME '06:30:15'::timestamptz)::text"); print("N19 TIME::tstz UTC =>",v)
v=txt("SELECT (DATE '2024-01-15'::timestamp)::text"); print("date::ts =>",v)

print("=== N20 window RANGE tstz ===")
s.show("CREATE TABLE wr (tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)")
s.show("INSERT INTO wr VALUES (TIMESTAMPTZ '2024-11-03 04:30:00+00','A',1),(TIMESTAMPTZ '2024-11-03 05:30:00+00','A',2),(TIMESTAMPTZ '2024-11-03 06:30:00+00','A',3),(TIMESTAMPTZ '2024-11-03 09:30:00+00','A',4)")
for sql,exp in [
 ("SELECT px, sum(px) OVER (ORDER BY tz RANGE BETWEEN interval '1 hour' PRECEDING AND CURRENT ROW) FROM wr ORDER BY tz", [1,3,5,4]),
 ("SELECT px, count(*) OVER (ORDER BY tz RANGE BETWEEN interval '2 hours' PRECEDING AND CURRENT ROW) FROM wr ORDER BY tz", [1,2,3,1]),
]:
    r,e=rows(sql); print(f"N20 {sql[:80]} => {r} {e}")
    check(f"N20 {sql[:60]}", r is not None and [x[1] for x in r]==exp, f"{r} {e}")
# FOLLOWING, BETWEEN symmetric
r,e=rows("SELECT px, sum(px) OVER (ORDER BY tz RANGE BETWEEN CURRENT ROW AND interval '1 hour' FOLLOWING) FROM wr ORDER BY tz"); print("N20 following",r,e)
r,e=rows("SELECT px, sum(px) OVER (ORDER BY tz RANGE BETWEEN interval '1 hour' PRECEDING AND interval '1 hour' FOLLOWING) FROM wr ORDER BY tz"); print("N20 both",r,e)

print("=== N21 SET LOCAL ===")
s.show("BEGIN"); s.q("SET LOCAL TIME ZONE 'America/New_York'"); r,e=rows("SHOW TIME ZONE"); print(" N21 in txn",r,e)
s.q("COMMIT"); r,e=rows("SHOW TIME ZONE"); print(" N21 after COMMIT expect UTC",r,e)
check("N21 SET LOCAL reverts at COMMIT", r is not None and r[0][0]=="UTC", f"{r} {e}")
s.q("SET LOCAL TIME ZONE 'America/New_York'"); r,e=rows("SHOW TIME ZONE"); print(" N21 autocommit SET LOCAL then SHOW expect UTC",r,e)
check("N21 SET LOCAL autocommit no-op", r is not None and r[0][0]=="UTC", f"{r} {e}")
s.show("BEGIN"); s.q("SET LOCAL TIME ZONE 'America/New_York'"); s.q("ROLLBACK"); r,e=rows("SHOW TIME ZONE"); print(" N21 after rollback",r,e)
check("N21 SET LOCAL rollback UTC", r is not None and r[0][0]=="UTC", f"{r}")
# SET LOCAL in txn then plain SET in same txn? PG: plain SET overrides?
s.show("BEGIN"); s.q("SET LOCAL TIME ZONE 'Asia/Kolkata'"); s.q("SET TIME ZONE 'America/New_York'"); r,e=rows("SHOW TIME ZONE"); print(" local then set in txn",r,e); s.q("COMMIT"); r,e=rows("SHOW TIME ZONE"); print(" after commit (PG: NY persists)",r,e)
s.show("RESET TIME ZONE")

print("=== N22 interval typmod ===")
for sql,exp in [
 ("SELECT (interval '1 day' DAY)::text","1 day"),
 ("SELECT (interval '1 day 2:03:04' HOUR TO MINUTE)::text","1 day 02:03:00"),
 ("SELECT (interval '1' YEAR)::text","1 year"),
 ("SELECT (interval '1 year 2 mons 3 days 4:05:06' YEAR)::text","1 year"),
 ("SELECT (interval '1 year 2 mons 3 days 4:05:06' MONTH)::text","1 year 2 mons"),
 ("SELECT (interval '2 days 3:04:05' DAY TO HOUR)::text","2 days 03:00:00"),
 ("SELECT (interval '1 day 2:03:04.5' SECOND)::text","1 day 02:03:04.500000"),
 ("SELECT (interval '1 day 2:03:04.567890' SECOND(2))::text","1 day 02:03:04.57"),
]:
    v=txt(sql); print(f"N22 {sql} => {v!r} exp {exp!r}"); check(f"N22 {sql[:55]}", v==exp, f"actual={v!r}")

print("=== N23 generate_series order ===")
for trial in range(3):
    r,e=rows("SELECT r FROM generate_series(1,10) AS s(r)"); print(f"N23 trial{trial} => {r} {e}")
    check(f"N23 gs order trial{trial}", r is not None and [x[0] for x in r]==list(range(1,11)), f"{r}")
r,e=rows("SELECT ts FROM generate_series(TIMESTAMP '2024-03-10 00:00:00', TIMESTAMP '2024-03-10 05:00:00', interval '1 hour') AS s(ts)")
print("N23 gs ts unordered =>",r,e)
check("N23 gs ts ascending unordered", r is not None and [str(x[0]) for x in r]==sorted(str(x[0]) for x in r), f"{r}")
r,e=rows("SELECT r, ord FROM generate_series(1,5) WITH ORDINALITY AS s(r,ord)"); print("N23 ordinality =>",r,e)
check("N23 ordinality matched ascending", r is not None and [(x[0],x[1]) for x in r]==[(i,i) for i in range(1,6)], f"{r}")

print("=== N14 bare array params (psycopg) ===")
import psycopg as _pg
for binary in [False,True]:
    cc=_pg.connect(host="127.0.0.1",port=s.port,user="esuyo",password=PWD,dbname="esuyo",autocommit=True,connect_timeout=2)
    cu=cc.cursor(binary=binary)
    for label,val,expoid in [
      ("list aware",[DT(2024,1,15,17,tzinfo=TZ.utc)],1185),
      ("list time",[DTime(6,30)],1183),
      ("list date",[date(2024,1,15)],1182),
      ("list timedelta",[TD(days=1)],1187),
      ("list naive",[DT(2024,1,15,12)],1115),
    ]:
        try:
            cu.execute("SELECT %s",[val]); rr=cu.fetchall(); dd=cu.description
            print(f" N14 binary={binary} {label} => {rr} desc={[(d.name,d.type_code) for d in dd] if dd else None}")
            check(f"N14 {label} binary={binary} OID{expoid}", dd is not None and dd[0].type_code==expoid, f"{dd} {rr}")
        except Exception as ex:
            print(f" N14 binary={binary} {label} ERR {ex}"); check(f"N14 {label} binary={binary}", False, str(ex))
    cc.close()

summary("verify")
s.stop()
