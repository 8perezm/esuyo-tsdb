#!/usr/bin/env python3
"""Perf A/B/A/B x3: old review-int14 binary vs this branch release build.

Queries: (1) plain timestamp scan WITHOUT any zone, (2) AT TIME ZONE scan.
Run under ~/bench/run/quiet after the release build completes.
"""
import os, sys, time, shutil, atexit
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import psycopg
from common import PWD

W=os.path.expanduser("~/bench/wt-review-tz6")
OLD=os.path.expanduser("~/bench/review-int14/esuyo-server")
NEW=os.path.join(W,"target/release/esuyo-server")
PORTS={"A":19360,"B":19361}

class Srv:
    def __init__(self,bin,name,port):
        self.bin,self.name,self.port=bin,name,port
        self.data=os.path.join(W,"perfdata-"+name)
        self.p=None;self.c=None
    def start(self):
        os.makedirs(self.data,exist_ok=True)
        os.makedirs(os.path.join(W,"copy-perf"),exist_ok=True)
        env=dict(os.environ);env["ESUYO_PASSWORD"]=PWD
        self.p=__import__("subprocess").Popen([self.bin,"--data-dir",self.data,
            "--listen","127.0.0.1:%d"%self.port,"--copy-dir",os.path.join(W,"copy-perf")],
            env=env,stdout=open(os.path.join(W,"perf-"+self.name+".log"),"w"),stderr=__import__("subprocess").STDOUT)
        atexit.register(self.stop)
        for _ in range(200):
            time.sleep(0.15)
            try:
                self.c=psycopg.connect(host="127.0.0.1",port=self.port,user="esuyo",
                    password=PWD,dbname="esuyo",autocommit=True,connect_timeout=2)
                break
            except Exception: continue
        if not self.c: raise RuntimeError("connect "+self.name)
        return self
    def stop(self):
        try: self.c.close()
        except Exception: pass
        if self.p:
            self.p.terminate()
            try:self.p.wait(timeout=5)
            except Exception:self.p.kill()

A=Srv(OLD,"A",PORTS["A"]).start()
B=Srv(NEW,"B",PORTS["B"]).start()

N=200000
BATCH=5000
for s in (A,B):
    s.c.execute("DROP TABLE IF EXISTS perf")
    s.c.execute("CREATE TABLE perf(ts timestamptz, v double precision)")
    for lo in range(0,N,BATCH):
        hi=min(lo+BATCH-1,N-1)
        s.c.execute("INSERT INTO perf SELECT TIMESTAMPTZ '2024-01-01 00:00:00+00' + make_interval(secs=>x), x*0.00001 FROM generate_series(%d,%d) AS g(x)"%(lo,hi))
    s.c.execute("SET TIME ZONE 'UTC'")

PLAIN="SELECT count(*), sum(v), sum(extract(epoch FROM ts)) FROM perf WHERE ts >= TIMESTAMPTZ '2024-01-01 00:00:00+00' AND ts < TIMESTAMPTZ '2024-01-04 00:00:00+00'"
ATZ="SELECT count(*), sum(extract(hour FROM ts AT TIME ZONE 'America/New_York')) FROM perf WHERE ts >= TIMESTAMPTZ '2024-01-01 00:00:00+00' AND ts < TIMESTAMPTZ '2024-01-04 00:00:00+00'"

def measure(s,sql,reps=5):
    ts=[]
    for _ in range(reps):
        t=time.perf_counter();cur=s.c.execute(sql);cur.fetchall();ts.append(time.perf_counter()-t)
    ts.sort();return ts[len(ts)//2]

seq=[("A",A),("B",B),("B",B),("A",A)]*3
res=[]
for label,s in seq:
    for qn,q in [("plain",PLAIN),("atz",ATZ)]:
        # warm up
        measure(s,q,2)
        t=measure(s,q,7)
        res.append((label,qn,t))
        print("PERF %s %s %.4fs"%(label,qn,t),flush=True)

import statistics
for qn in ("plain","atz"):
    a=[t for l,q,t in res if l=="A" and q==qn]
    b=[t for l,q,t in res if l=="B" and q==qn]
    ma,mb=statistics.median(a),statistics.median(b)
    print("SUMMARY %s A(old)=%.4fs B(new)=%.4fs delta=%+.2f%%"%(qn,ma,mb,(mb-ma)/ma*100),flush=True)
