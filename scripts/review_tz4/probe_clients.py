#!/usr/bin/env python3
import os, sys, subprocess, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from datetime import datetime, timezone, timedelta, date, time
import psycopg
PORT=19615
s = Server(PORT, "clients").start()
def rows(sql, params=None, binary=False):
    cur = s.conn.cursor(binary=binary) if binary else s.cur
    try:
        cur.execute(sql, params) if params is not None else cur.execute(sql)
        return cur.fetchall(), [(d.name,d.type_code) for d in cur.description] if cur.description else None, None
    except Exception as e:
        return None, None, f"{getattr(e,'sqlstate',None)} {e}"
print("=== psycopg N9/N14 recheck + binary results ===")
s.show("CREATE TABLE ac (tz TIMESTAMPTZ, tm TIME, d DATE, sym SYMBOL)")
s.show("INSERT INTO ac VALUES (TIMESTAMPTZ '2024-01-15 17:00:00+00','06:30:15','2024-01-15','A')")
for label, sql, params in [
 ("bare aware", "SELECT %s", [datetime(2024,1,15,12,tzinfo=timezone(timedelta(hours=5,minutes=30)))]),
 ("bare time/date/td", "SELECT %s, %s, %s", [time(6,30,15), date(2024,1,15), timedelta(days=1,hours=2)]),
 ("cast tstz aware", "SELECT %s::timestamptz", [datetime(2024,1,15,12,tzinfo=timezone(timedelta(hours=5,minutes=30)))]),
 ("param where tz", "SELECT sym FROM ac WHERE tz = %s", [datetime(2024,1,15,17,tzinfo=timezone.utc)]),
 ("expr interval/time/date/tstz/timetz?", "SELECT interval '1 mon 2 days 03:04:05', TIME '06:30:15', DATE '2024-01-15', TIMESTAMPTZ '2024-01-15 17:00:00+00', TIMETZ '06:30:15+05:30'", None),
 ("array_agg all", "SELECT array_agg(tz), array_agg(tm), array_agg(d) FROM ac", None),
 ("bare list aware/time/date/td/naive", "SELECT %s", [[datetime(2024,1,15,17,tzinfo=timezone.utc)]]),
]:
    for binary in [False, True]:
        r,desc,e = rows(sql, params, binary=binary)
        print(f"PSYCOPG binary={binary} {label} => rows={r} desc={desc} err={e}")
# prepared describe param OIDs (N9 root): use cursor with prepare and inspect? psycopg sends types; asyncpg test covers.
print("=== venv asyncpg subprocess ===")
venv_py = os.path.expanduser("~/bench/tools/venv/bin/python")
here = os.path.dirname(os.path.abspath(__file__))
try:
    env2 = dict(os.environ); env2["PYTHONPATH"] = os.path.expanduser("~/bench/tools/pylib") + ":" + os.path.expanduser("~/bench/pyclient")
    out = subprocess.run([venv_py, os.path.join(here,"client_venv.py"), str(PORT)], capture_output=True, text=True, timeout=180, env=env2)
    print(out.stdout); print(out.stderr[-4000:] if out.stderr else "")
except Exception as ex: print("venv subprocess err", ex)
print("=== sqlalchemy subprocess (psycopg sync + asyncpg async) ===")
try:
    env3 = dict(os.environ); env3["PYTHONPATH"] = os.path.expanduser("~/bench/tools/pylib") + ":" + os.path.expanduser("~/bench/pyclient")
    out = subprocess.run(["python3", os.path.join(here,"client_sqlalchemy.py"), str(PORT)], capture_output=True, text=True, timeout=180, env=env3)
    print(out.stdout); print(out.stderr[-4000:] if out.stderr else "")
except Exception as ex: print("sqlalchemy subprocess err", ex)
try:
    env4 = dict(os.environ); env4["PYTHONPATH"] = os.path.expanduser("~/bench/tools/pylib") + ":" + os.path.expanduser("~/bench/pyclient")
    out = subprocess.run([venv_py, os.path.join(here,"client_sqlalchemy_async.py"), str(PORT)], capture_output=True, text=True, timeout=180, env=env4)
    print("ASYNC SQLA:\n", out.stdout); print(out.stderr[-4000:] if out.stderr else "")
except Exception as ex: print("async sqlalchemy subprocess err", ex)
print("=== pgjdbc subprocess ===")
javac = os.path.expanduser("~/bench/tools/jdk21/bin/javac"); java = os.path.expanduser("~/bench/tools/jre21/bin/java")
jar = os.path.expanduser("~/bench/tools/postgresql-42.7.4.jar")
work = os.path.join(BASE, "jdbcwork"); os.makedirs(work, exist_ok=True)
shutil.copy(os.path.join(here,"JdbcTz.java"), os.path.join(work,"JdbcTz.java"))
try:
    c1 = subprocess.run([javac,"-cp",jar,"-d",work,os.path.join(work,"JdbcTz.java")], capture_output=True, text=True, timeout=180)
    print("javac rc", c1.returncode, c1.stderr[-2000:])
    if c1.returncode==0:
        c2 = subprocess.run([java,"-cp",f"{work}:{jar}","JdbcTz",str(PORT)], capture_output=True, text=True, timeout=180)
        print(c2.stdout); print(c2.stderr[-4000:] if c2.stderr else "")
except Exception as ex: print("jdbc subprocess err", ex)
print("=== psql subprocess ===")
# find psql real binary in pgclient
import glob as _g
cands = _g.glob(os.path.expanduser("~/bench/tools/pgclient/usr/lib/postgresql/*/bin/psql")) + _g.glob(os.path.expanduser("~/bench/tools/pgclient/usr/bin/psql"))
print("psql candidates", cands)
psql = cands[0] if cands else os.path.expanduser("~/bench/tools/pgclient/usr/bin/psql")
envp = dict(os.environ); envp["PGPASSWORD"]=PWD; envp["LD_LIBRARY_PATH"]=os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu:~/bench/tools/pgclient/usr/lib/x86_64-linux-gnu")
for args in [
 [psql,"-h","127.0.0.1","-p",str(PORT),"-U","esuyo","-d","esuyo","-v","ON_ERROR_STOP=1","-c","SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00', TIME '06:30:15', DATE '2024-01-15', interval '1 day 12:00:00';"],
 [psql,"-h","127.0.0.1","-p",str(PORT),"-U","esuyo","-d","esuyo","-c","SET TIME ZONE 'America/New_York'; SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00';"],
 [psql,"-h","127.0.0.1","-p",str(PORT),"-U","esuyo","-d","esuyo","-c","\\gset"],
]:
    try:
        out = subprocess.run(args, capture_output=True, text=True, timeout=60, env=envp)
        print("PSQL",args[-1][:60],"rc",out.returncode,"\n stdout:",out.stdout[:2000],"\n stderr:",out.stderr[:2000])
    except Exception as ex: print("psql subprocess err",ex)
# psql with TZ env / PGTZ?
envtz=dict(envp); envtz["PGTZ"]="America/New_York"; envtz["TZ"]="America/New_York"
try:
    out = subprocess.run([psql,"-h","127.0.0.1","-p",str(PORT),"-U","esuyo","-d","esuyo","-c","SHOW TIME ZONE; SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text;"], capture_output=True, text=True, timeout=60, env=envtz)
    print("PSQL PGTZ=NY rc",out.returncode,"\n",out.stdout[:2000],out.stderr[:2000])
except Exception as ex: print("psql PGTZ err",ex)
summary("clients")
s.stop()
