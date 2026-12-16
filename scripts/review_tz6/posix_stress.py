#!/usr/bin/env python3
"""Bounded POSIX-zone parser stress: 1M distinct hostile names, 16 threads.

Samples esuyo server RSS and checks for panics / non-linear growth.
Usage: posix_stress.py [n_names] [n_threads]
"""
import os, sys, time, threading, subprocess, re
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import Server, PWD
import psycopg

N=int(sys.argv[1]) if len(sys.argv)>1 else 1000000
T=int(sys.argv[2]) if len(sys.argv)>2 else 16
BASE=os.path.expanduser(os.environ.get("ES_BASE","~/bench/wt-review-tz6"))
BIN=os.environ.get("ESUYO_BIN",os.path.join(BASE,"target/debug/esuyo-server"))
s=Server(19356,"posix").start()
pid=s.p.pid
def rss():
    try:
        with open("/proc/%d/status"%pid) as f:
            for l in f:
                if l.startswith("VmRSS:"): return int(l.split()[1])
    except Exception: return -1

def names(tid):
    # hostile spellings: very long, unicode, huge offsets, nested angle forms
    for i in range(tid,N,T):
        k=i%6
        if k==0: yield "X"*400+"-%d"%i
        elif k==1: yield "<+"+"9"*20+"-%d>-%d"%(i,i)
        elif k==2: yield "ZïZone%06d+999"%i
        elif k==3: yield "EST5EDT,M%d.%d.0/2,M%d.%d.0/2"%(i%12+1,i%5+1,i%12+1,i%5+1)
        elif k==4: yield "A"*(i%2000+1)+"+%d:%02d"%(i%99,i%60)
        else: yield "P%07d-25:59:59"%i

r0=rss()
print("RSS_START_KB=%d"%r0,flush=True)
errs=[0]*T; done=[0]*T; t0=time.time(); last=time.time()
def worker(tid):
    try:
        c=psycopg.connect(host="127.0.0.1",port=19356,user="esuyo",password=PWD,
                          dbname="esuyo",autocommit=True,connect_timeout=10)
        cur=c.cursor()
        for nm in names(tid):
            try: cur.execute("SET TIME ZONE %s",(nm,))
            except Exception: errs[tid]+=1
            done[tid]+=1
        c.close()
    except Exception as e:
        errs[tid]+=1
        print("thread %d failed: %s"%(tid,str(e)[:120]),flush=True)
ths=[threading.Thread(target=worker,args=(i,),daemon=True) for i in range(T)]
for t in ths:t.start()
# sample RSS while running
samples=[]
while any(t.is_alive() for t in ths):
    time.sleep(5)
    samples.append((round(time.time()-t0,1),rss(),sum(done)))
    if len(samples)%6==0:
        print("SAMPLE t=%.1f rss=%d done=%d"%(samples[-1][0],samples[-1][1],samples[-1][2]),flush=True)
for t in ths:t.join()
el=time.time()-t0
rf=rss()
print("DONE n=%d threads=%d elapsed=%.1f done=%d errors=%d RSS_START=%d RSS_END=%d DELTA=%d"%(
    N,T,el,sum(done),sum(errs),r0,rf,rf-r0),flush=True)
print("SAMPLES="+repr(samples),flush=True)
print("ALIVE=%s"%s.p.poll(),flush=True)
s.stop()
