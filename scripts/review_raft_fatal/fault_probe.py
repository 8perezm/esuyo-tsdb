#!/usr/bin/env python3
"""Fault injection on a 3-node fixed binary. Args: BIN WORK BASE SECS
Injection: make the leader's .snapshots dir unwritable -> snapshot build
PermissionDenied (non-NotFound). Observe failed-stop, log cause, client text.
Then restore, restart that node, verify writes resume and all nodes converge.
"""
import io, os, signal, socket, subprocess, sys, threading, time
import psycopg

BIN = sys.argv[1]; WORK = sys.argv[2]; BASE = int(sys.argv[3]); SECS = float(sys.argv[4])
PG = [BASE, BASE+1, BASE+2]; RP = [BASE+3, BASE+4, BASE+5]
os.makedirs(WORK, exist_ok=True); os.makedirs(WORK+"/logs", exist_ok=True)
SECRET = WORK+"/secret.txt"
open(SECRET,"wb").write(b"review-fault-secret\n")
PROCS=[None,None,None]

def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres",
                           autocommit=True, connect_timeout=10)
def ex(port,q):
    c=conn(port)
    try:
        with c.cursor() as cur:
            try:
                cur.execute(q)
                return ("ok", None, "")
            except Exception as e:
                return ("err", getattr(e,"sqlstate",None) or "?", str(e)[:400])
    finally:
        c.close()
def start(i):
    a=[BIN,"--data-dir",WORK+f"/node{i}","--auth","trust","--listen",f"127.0.0.1:{PG[i]}",
       "--raft-id",str(i+1),"--raft-listen",f"127.0.0.1:{RP[i]}",
       "--cluster-secret-file",SECRET,"--raft-read-mode","none"]
    for j in (0,1,2):
        a += ["--raft-peer", f"{j+1}=127.0.0.1:{PG[j]}@127.0.0.1:{RP[j]}"]
    log=open(WORK+f"/logs/node{i}.log","ab")
    PROCS[i]=subprocess.Popen(a,stdout=log,stderr=log); log.close()
def wait_tcp(port,to=60,proc=None):
    t0=time.time()
    while time.time()-t0<to:
        if proc and proc.poll() is not None: raise RuntimeError(f"server exited {proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1",port),timeout=1): return
        except OSError: time.sleep(0.1)
    raise RuntimeError(f"port {port} not up")
def find_leader(to=60):
    t0=time.time()
    while time.time()-t0<to:
        for i in (0,1,2):
            try:
                s,_,_=ex(PG[i],"CREATE TABLE fault_t (a LONG)")
                if s=="ok":
                    ex(PG[i],"INSERT INTO fault_t VALUES (1)")
                    return i
            except Exception: pass
        time.sleep(0.3)
    raise RuntimeError("no leader")
def stop(i,sig=signal.SIGTERM):
    p=PROCS[i]
    if p and p.poll() is None:
        p.send_signal(sig)
        try: p.wait(timeout=8)
        except Exception: p.kill()

def main():
    for i in (0,1,2): start(i)
    try:
        for i in (0,1,2): wait_tcp(PG[i],90,PROCS[i])
        lead=find_leader()
        print(f"LEADER=node{lead+1}",flush=True)
        # small stream to make snapshot builds happen under the amplified policy
        stopflag=[False]; errs=[]
        def writer():
            n=0
            while not stopflag[0]:
                n+=1
                s,ss,msg=ex(PG[lead],f"INSERT INTO fault_t VALUES ({1000000+n})")
                if s!="ok" and len(errs)<20: errs.append((ss,msg))
                time.sleep(0.01)
        th=threading.Thread(target=writer,daemon=True); th.start()
        snapdir=WORK+f"/node{lead}/.snapshots"
        t0=time.time()
        while time.time()-t0<30 and not os.path.isdir(snapdir): time.sleep(0.2)
        print(f"SNAPDIR_EXISTS={os.path.isdir(snapdir)}",flush=True)
        # INJECT: unwritable snapshot dir
        os.chmod(snapdir,0o000)
        print(f"INJECT chmod 000 {snapdir} at {time.time()-t0:.1f}s",flush=True)
        # wait for failed-stop signature in writer errors
        Dead=time.time()+min(SECS,90)
        seen=None
        while time.time()<Dead:
            for ss,msg in errs:
                if "failed-stop" in msg or "raft fatal" in msg:
                    seen=(ss,msg); break
            if seen: break
            time.sleep(0.2)
        stopflag[0]=True; th.join(timeout=5)
        print("INJECT_SEEN="+repr(seen),flush=True)
        print("ERR_SAMPLE="+repr(errs[:6]),flush=True)
        # node logs: real cause
        for i in (0,1,2):
            txt=open(WORK+f"/logs/node{i}.log","rb").read().decode("utf8","replace")
            hits=[l for l in txt.splitlines() if any(k in l for k in
                  ("failed-stop","snapshot build failed","apply failed","log append failed","transient NotFound","Permission denied"))]
            print(f"LOG{i}="+repr(hits[:8]),flush=True)
        # RESTORE + restart the failed node
        os.chmod(snapdir,0o755)
        print("RESTORE chmod 755; restarting leader",flush=True)
        stop(lead)
        time.sleep(1)
        start(lead); wait_tcp(PG[lead],90,PROCS[lead])
        time.sleep(8)
        # probe writes on each node to see who is leader now
        for attempt in range(40):
            got=None
            for i in (0,1,2):
                s,ss,msg=ex(PG[i],"INSERT INTO fault_t VALUES (2000000)")
                if s=="ok": got=i; break
            if got is not None: break
            time.sleep(0.5)
        print("POST_RESTART_WRITABLE_NODE="+repr(got),flush=True)
        if got is not None:
            for i in (0,1,2):
                s,ss,msg=ex(PG[i],"SELECT count(*) FROM fault_t")
                print(f"COUNT node{i}={s} {ss} {msg}",flush=True)
        print("DONE",flush=True)
    finally:
        for i in (0,1,2): stop(i)

main()
