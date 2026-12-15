#!/usr/bin/env python3
"""Runtime independence from system tzdata + restart determinism + 2-node determinism."""
import os, sys, subprocess, time, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
import psycopg

BASE = os.path.expanduser("~/bench/wt-review-tz4")
EMPTY = os.path.join(BASE, "empty-tzdir")
os.makedirs(EMPTY, exist_ok=True)
# clear any stray files
for f in os.listdir(EMPTY):
    p=os.path.join(EMPTY,f)
    if os.path.isfile(p): os.remove(p)

SQL = ("SET TIME ZONE 'America/New_York';"
       "SELECT (TIMESTAMPTZ '1902-06-19 12:53:33+00' AT TIME ZONE 'Europe/Amsterdam')::text,"
       " (TIMESTAMPTZ '2078-01-15 12:00:00+00' AT TIME ZONE 'America/Vancouver')::text,"
       " to_char(TIMESTAMPTZ '2024-01-15 17:00:00+00','YYYY-MM-DD HH24:MI:SS TZ OF');")
def query(env_extra, port, tag):
    data=os.path.join(BASE,f"data-env-{tag}")
    if os.path.exists(data): shutil.rmtree(data)
    env=dict(os.environ); env["ESUYO_PASSWORD"]=PWD; env.update(env_extra)
    args=[BIN,"--data-dir",data,"--listen",f"127.0.0.1:{port}","--copy-dir",os.path.join(BASE,"copyfiles")]
    p=subprocess.Popen(args,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    out=None
    try:
        c=None
        for _ in range(100):
            time.sleep(0.2)
            if p.poll() is not None:
                print(tag,"DIED",p.stdout.read()[:400]); return None
            try:
                c=psycopg.connect(host="127.0.0.1",port=port,user="esuyo",password=PWD,dbname="esuyo",autocommit=True,connect_timeout=2); break
            except Exception: pass
        if c is None: print(tag,"NOCONNECT"); return None
        cur=c.cursor()
        for stmt in SQL.split(";"):
            if not stmt.strip(): continue
            cur.execute(stmt)
            if stmt.strip().upper().startswith("SELECT"): out=cur.fetchall()
        print(tag,"RESULT",out,flush=True)
        c.close()
    finally:
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()
    return out

base = query({"TZ":"UTC"}, 19621, "normal")
empty = query({"TZDIR":EMPTY,"TZ":"Bogus/Zone","TZNAME":"garbage"}, 19622, "emptytzdir")
mini = query({"TZDIR":EMPTY,"TZ":"UTC","LC_ALL":"C","LANG":"C"}, 19623, "minimalenv")
print("ENV_EQUAL", base==empty==mini)

# restart determinism: same data dir, two starts
data=os.path.join(BASE,"data-restart")
if os.path.exists(data): shutil.rmtree(data)
env=dict(os.environ); env["ESUYO_PASSWORD"]=PWD; env["TZDIR"]=EMPTY; env["TZ"]="Bogus/Zone"
def start(port):
    p=subprocess.Popen([BIN,"--data-dir",data,"--listen",f"127.0.0.1:{port}","--copy-dir",os.path.join(BASE,"copyfiles")],env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    for _ in range(100):
        time.sleep(0.2)
        if p.poll() is not None: print("RESTART DIED",p.stdout.read()[:400]); return p,None
        try:
            c=psycopg.connect(host="127.0.0.1",port=port,user="esuyo",password=PWD,dbname="esuyo",autocommit=True,connect_timeout=2); return p,c
        except Exception: pass
    return p,None
p1,c1=start(19624)
if c1:
    cu=c1.cursor()
    cu.execute("CREATE TABLE rt (tz TIMESTAMPTZ, sym SYMBOL)")
    cu.execute("INSERT INTO rt VALUES (TIMESTAMPTZ '2024-11-03 05:30:00+00','A')")
    cu.execute("SET TIME ZONE 'America/New_York'")
    cur=cu.execute("SELECT (TIMESTAMPTZ '1902-06-19 12:53:33+00' AT TIME ZONE 'Europe/Amsterdam')::text, (tz)::text FROM rt").fetchall()
    print("RESTART before",cur)
    c1.close(); p1.terminate(); p1.wait(timeout=5)
p2,c2=start(19625)
if c2:
    cu=c2.cursor()
    cu.execute("SET TIME ZONE 'America/New_York'")
    after=cu.execute("SELECT (TIMESTAMPTZ '1902-06-19 12:53:33+00' AT TIME ZONE 'Europe/Amsterdam')::text, (tz)::text FROM rt").fetchall()
    print("RESTART after",after,"EQUAL",after==cur if c1 else None)
    cu.execute("SHOW TIME ZONE"); print("RESTART session zone after restart",cu.fetchall())
    c2.close(); p2.terminate(); p2.wait(timeout=5)

# 2-node determinism (independent data dirs, same binary)
a=query({"TZDIR":EMPTY},19626,"nodeA")
b=query({"TZDIR":EMPTY},19627,"nodeB")
print("TWO_NODE_EQUAL", a==b)
print("ENV_RESTART_DONE")
