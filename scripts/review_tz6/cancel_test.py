#!/usr/bin/env python3
"""Cancellation test: statement_timeout + mid-query cancel over AT TIME ZONE."""
import os, sys, time, threading, subprocess
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg
W=os.path.expanduser("~/bench/wt-review-tz6")
BIN=os.path.join(W,"target/release/esuyo-server")
env=dict(os.environ);env["ESUYO_PASSWORD"]="change-me"
p=subprocess.Popen([BIN,"--data-dir",os.path.join(W,"perfdata-B"),
    "--listen","127.0.0.1:19362","--copy-dir",os.path.join(W,"copy-perf")],
    env=env,stdout=subprocess.DEVNULL,stderr=subprocess.STDOUT)
def conn():
    return psycopg.connect(host="127.0.0.1",port=19362,user="esuyo",
        password="change-me",dbname="esuyo",autocommit=True)
for _ in range(100):
    time.sleep(0.15)
    try: c=conn();break
    except Exception: pass
Z=["America/New_York","Europe/Dublin","Asia/Kathmandu","Pacific/Chatham",
   "Australia/Lord_Howe","Antarctica/Troll","America/St_Johns","Asia/Tehran"]
inner=" UNION ALL ".join("SELECT (ts AT TIME ZONE '%s') AS z FROM perf"%z for z in Z)
SQL="SELECT count(*), sum(extract(hour FROM z)) FROM (%s) q"%inner

# 1) statement_timeout
c.execute("SET statement_timeout = '5ms'")
t=time.perf_counter()
try:
    r=c.execute(SQL).fetchall()
    print("TIMEOUT_TEST result=%r elapsed=%.3f"%(r,time.perf_counter()-t),flush=True)
except Exception as e:
    print("TIMEOUT_TEST err=%s %s elapsed=%.3f"%(getattr(e,"sqlstate",None),
        str(e).splitlines()[0][:100],time.perf_counter()-t),flush=True)
c.execute("RESET statement_timeout")

# 2) cancel from a separate connection while a query runs
res={}
query_pid=c.execute("SELECT pg_backend_pid()").fetchone()[0]
print("QUERY backend_pid=%s"%query_pid,flush=True)
def run():
    try:
        res["r"]=c.execute(SQL).fetchall();res["ok"]=True
    except Exception as e:
        res["e"]="%s %s"%(getattr(e,"sqlstate",None),str(e).splitlines()[0][:100]);res["ok"]=False
th=threading.Thread(target=run,daemon=True);th.start()
time.sleep(0.01)
c2=conn()
pid=query_pid
print("CANCEL target backend_pid=%s"%pid,flush=True)
if pid:
    try: print("pg_cancel_backend ->",c2.execute("SELECT pg_cancel_backend(%s)"%(pid)).fetchone(),flush=True)
    except Exception as e: print("pg_cancel_backend err",str(e)[:100],flush=True)
th.join(timeout=30)
print("CANCEL_TEST alive=%s res=%r"%(th.is_alive(),res),flush=True)
c.close();c2.close();p.terminate();p.wait()
