#!/usr/bin/env python3
"""Uniqueness across SEAL/COMPRESS/VACUUM/DELETE/UPDATE-overlay. Port 22973."""
import os, pathlib, subprocess, sys, time
import psycopg

W = pathlib.Path(os.path.expanduser("~/bench/wt-review-constraints4-srv"))
BIN = str(W / "target/debug/esuyo-server")
ROOT = W / "compprobe2"; ROOT.mkdir(exist_ok=True)
PORT = 22973
out=[]
lf=open(ROOT/"srv.log","ab")
p=subprocess.Popen([BIN,"--data-dir",str(ROOT/"data"),"--listen",f"127.0.0.1:{PORT}",
                    "--auth","trust","--user","esuyo","--max-connections","100"],
                   stdout=lf,stderr=lf,start_new_session=True,close_fds=True)
def rec(n,g,w):
    out.append((n,g==w)); print(f"{'PASS' if g==w else 'FAIL'} {n}: got={g} want={w}",flush=True)
try:
    for _ in range(100):
        try: c=psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo connect_timeout=1",autocommit=True); break
        except Exception: time.sleep(0.2)
    def q(sql):
        try:
            with c.cursor() as cur: cur.execute(sql); return "OK"
        except Exception as e: return getattr(e,"sqlstate","ERR")
    def qd(sql):
        try:
            with c.cursor() as cur: cur.execute(sql); return "OK"
        except Exception as e: return f"{getattr(e,'sqlstate','ERR')}: {str(e).splitlines()[0]}"
    q("CREATE TABLE cp (ts TIMESTAMP, id LONG PRIMARY KEY, k LONG, v LONG)")
    q("CREATE UNIQUE INDEX cp_k ON cp (k)")
    # two partitions, 50 rows each; k = 1000+id, all keys distinct
    for d,lo in (("2026-01-01",1),("2026-01-02",51)):
        for i in range(lo,lo+50):
            q(f"INSERT INTO cp VALUES ('{d} 00:00:00',{i},{1000+i},1)")
    rec("dup_pk_across_partitions", q("INSERT INTO cp VALUES ('2026-01-03 00:00:00',1,9999,1)"), "23505")
    rec("dup_uq_across_partitions", q("INSERT INTO cp VALUES ('2026-01-03 00:00:00',999,1001,1)"), "23505")
    q("DELETE FROM cp WHERE id=1")
    rec("reinsert_deleted_pk_and_key", q("INSERT INTO cp VALUES ('2026-01-01 00:00:00',1,1001,2)"), "OK")
    fresh=900
    for stmt in ("SEAL TABLE cp","COMPRESS TABLE cp","VACUUM TABLE cp"):
        r=qd(stmt); print("INFO",stmt,r,flush=True)
        rec(f"fresh_key_after_{stmt.split()[0]}", q(f"INSERT INTO cp VALUES ('2026-01-03 00:00:00',{fresh},{9000+fresh},1)"), "OK")
        rec(f"dup_pk_after_{stmt.split()[0]}", q("INSERT INTO cp VALUES ('2026-01-03 00:00:00',2,9998,1)"), "23505")
        fresh+=1
    q("BEGIN"); q("UPDATE cp SET k=2000 WHERE id=2")
    rec("update_uq_old_key_free", q("INSERT INTO cp VALUES ('2026-01-03 00:00:00',998,1002,1)"), "OK")
    rec("update_uq_new_key_dup", q("INSERT INTO cp VALUES ('2026-01-03 00:00:00',999,2000,1)"), "23505")
    q("ROLLBACK")
    print(f"COMP_SUMMARY N={len(out)} PASS={sum(1 for x in out if x[1])}",flush=True)
    c.close()
finally:
    if p.poll() is None:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill(); p.wait(timeout=5)
