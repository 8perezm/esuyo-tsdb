#!/usr/bin/env python3
"""3-node Raft constraint-replication probe. Ports 22980-22985 / raft 22990-22992."""
import os, pathlib, subprocess, sys, time, json
import psycopg

W = pathlib.Path(os.path.expanduser("~/bench/wt-review-constraints4-srv"))
BIN = str(W / "target/debug/esuyo-server")
ROOT = W / "raftprobe"; ROOT.mkdir(exist_ok=True)
SEC = ROOT / "secret.txt"; SEC.write_text("rc4-raft-secret")
PG = {1:22980, 2:22982, 3:22984}
RA = {1:22990, 2:22991, 3:22992}
peers = []
for n in (1,2,3):
    peers += ["--raft-peer", f"{n}=127.0.0.1:{PG[n]}@127.0.0.1:{RA[n]}"]
procs = {}

def start(n):
    lf = open(ROOT / f"n{n}.log", "ab")
    args = [BIN, "--data-dir", str(ROOT / f"n{n}"), "--listen", f"127.0.0.1:{PG[n]}",
            "--auth", "trust", "--user", "esuyo", "--raft-id", str(n),
            "--raft-listen", f"127.0.0.1:{RA[n]}", "--raft-election-timeout-ms", "500-1000",
            "--raft-heartbeat-ms", "150", "--wal-sync", "batch",
            "--cluster-secret-file", str(SEC)] + peers
    procs[n] = subprocess.Popen(args, stdout=lf, stderr=lf, start_new_session=True, close_fds=True)

def conn(n, timeout=1):
    return psycopg.connect(f"host=127.0.0.1 port={PG[n]} dbname=esuyo user=esuyo connect_timeout={timeout}", autocommit=True)

def wait_conn(n, t=40):
    t0=time.time()
    while time.time()-t0<t:
        try: conn(n).close(); return True
        except Exception: time.sleep(0.3)
    return False

def q(c, sql):
    try:
        with c.cursor() as cur: cur.execute(sql); return {"ok":True,"rows":cur.fetchall() if cur.description else None,"st":cur.statusmessage}
    except Exception as e: return {"ok":False,"sqlstate":getattr(e,"sqlstate",None),"msg":str(e).splitlines()[0]}

N=0
def rec(name, got, want):
    global N; N+=1
    ok = got==want
    print(f"{'PASS' if ok else 'FAIL'} {name}: got={got} want={want}", flush=True)

try:
    for n in (1,2,3): start(n)
    for n in (1,2,3): assert wait_conn(n), f"node {n} did not start"
    leader=None
    t0=time.time()
    while time.time()-t0<60 and leader is None:
        for n in (1,2,3):
            try:
                c=conn(n)
                r=q(c,"CREATE TABLE rt (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG CHECK (v > 0))")
                c.close()
                if r["ok"]: leader=n; break
            except Exception: pass
        time.sleep(0.5)
    print("leader", leader, flush=True)
    assert leader is not None
    lc=conn(leader)
    for i in range(500):
        q(lc, f"INSERT INTO rt VALUES ('2026-01-01 00:00:00',{i},{i+1})")
    time.sleep(3)
    counts={}
    for n in (1,2,3):
        c=conn(n); r=q(c,"SELECT count(*) FROM rt"); counts[n]=r["rows"][0][0] if r["ok"] else r; c.close()
    rec("all_nodes_count_500", counts, {1:500,2:500,3:500})
    rec("dup_pk_on_leader", q(lc,"INSERT INTO rt VALUES ('2026-01-01 00:00:00',1,5)")["sqlstate"], "23505")
    rec("check_on_leader", q(lc,"INSERT INTO rt VALUES ('2026-01-01 00:00:00',999,-1)")["sqlstate"], "23514")
    time.sleep(2)
    # follower constraint state: a violating row must never appear on any node
    fol=[n for n in (1,2,3) if n!=leader]
    bad={}
    for n in fol:
        c=conn(n); r=q(c,"SELECT count(*) FROM rt WHERE v<=0"); bad[n]=r["rows"][0][0] if r["ok"] else r; c.close()
    rec("no_bad_rows_on_followers", bad, {n:0 for n in fol})
    # kill -9 a follower mid-stream, restart it, verify catch-up
    victim=fol[0]
    procs[victim].kill(); procs[victim].wait(timeout=10)
    q(lc, f"INSERT INTO rt VALUES ('2026-01-01 00:00:00',1000,1001)")
    time.sleep(1)
    start(victim); assert wait_conn(victim)
    t0=time.time(); caught=False
    while time.time()-t0<40:
        c=conn(victim); r=q(c,"SELECT count(*) FROM rt"); c.close()
        if r["ok"] and r["rows"][0][0]==501: caught=True; break
        time.sleep(0.5)
    rec("restarted_follower_catches_up", caught, True)
    rec("restarted_follower_constraints", q(conn(victim),"INSERT INTO rt VALUES ('2026-01-01 00:00:00',1001,-5)")["sqlstate"], "23514")
    lc.close()
    print(f"RAFT_SUMMARY N={N}", flush=True)
finally:
    for n,p in procs.items():
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=8)
            except Exception: p.kill(); p.wait(timeout=5)
