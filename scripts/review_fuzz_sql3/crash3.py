#!/usr/bin/env python3
"""Crash safety + stored-NaN consistency for fuzz-sql3 (single node).

Usage: crash3.py <bin> <datadir> <port>
INSERTs/COPYs NaN into a disk table, records SELECT output, kill -9, restarts
on the same data dir (WAL replay), compares. Also checks stored NaN -> NULL.
"""
import sys, time, subprocess, os, signal, datetime
import psycopg

BIN, DD, PORT = sys.argv[1],(sys.argv[2] if len(sys.argv)>2 else None),int(sys.argv[3])
DSN = f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo"
log = open(f"/dev/shm/crash3-{PORT}.log","ab")

def start():
    p = subprocess.Popen([BIN,"--data-dir",DD,"--listen",f"127.0.0.1:{PORT}",
                          "--auth","trust","--user","esuyo"],
                         stdout=log,stderr=log,stdin=subprocess.DEVNULL)
    for _ in range(150):
        if p.poll() is not None:
            raise RuntimeError(f"server exited rc={p.returncode}")
        try:
            c=psycopg.connect(DSN,autocommit=True,connect_timeout=2)
            c.cursor().execute("SELECT 1")
            return p,c
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("not ready")

def q(c,sql):
    cur=c.cursor()
    try:
        cur.execute(sql)
        return ("ok",[tuple(r) for r in cur.fetchall()],
                tuple(d.type_code for d in cur.description) if cur.description else ())
    except BaseException as e:
        st=getattr(e,"sqlstate",None)
        try: st=e.diag.sqlstate
        except Exception: pass
        return ("err",st,str(e).splitlines()[0][:120])

def select_all(c):
    r={}
    r["t"]=q(c,"SELECT id, v, v IS NULL FROM t ORDER BY id")
    r["t2"]=q(c,"SELECT id, v, v IS NULL FROM t2 ORDER BY id")
    return r

p,c=start()
print("STARTED",flush=True)
for sql in ["DROP TABLE IF EXISTS t","CREATE TABLE t(id int, v float8)",
            "INSERT INTO t VALUES (1,1.0),('2','NaN'::float8),(3,'Infinity'::float8),(4,'-Infinity'::float8)",
            "DROP TABLE IF EXISTS t2","CREATE TABLE t2(id int, v float8)"]:
    print("SETUP",sql,q(c,sql),flush=True)
with c.cursor().copy("COPY t2 FROM STDIN") as cp:
    cp.write("1\t1.0\n2\tNaN\n3\tInfinity\n4\t-Infinity\n")
r_before=select_all(c)
print("BEFORE",r_before,flush=True)
c.close()
os.kill(p.pid,signal.SIGKILL)
p.wait(timeout=10)
print("KILLED -9",flush=True)
p,c=start()
print("RESTARTED",flush=True)
r_after=select_all(c)
print("AFTER",r_after,flush=True)
print("CONSISTENT",r_before==r_after,flush=True)
# check stored-NaN -> NULL explicitly
nulls=[row[2] for row in r_after["t"][1] if row[0]==2]
print("STORED_NAN_IS_NULL",nulls,flush=True)
c.close()
p.terminate()
try: p.wait(timeout=10)
except Exception: p.kill()
log.close()
print("CRASH3_DONE",flush=True)
