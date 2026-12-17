#!/usr/bin/env python3
"""Measure bulk-COPY setup time for a 50M-row table (not a benchmark shape)."""
import sys, time, subprocess
import psycopg
BIN, PORT = sys.argv[1], int(sys.argv[2])
log=open("/dev/shm/copytest3.log","ab")
p=subprocess.Popen([BIN,"--data-dir",":memory:","--listen",f"127.0.0.1:{PORT}",
                    "--auth","trust","--user","esuyo"],stdout=log,stderr=log,stdin=subprocess.DEVNULL)
try:
    for _ in range(100):
        try:
            c=psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo",autocommit=True,connect_timeout=2)
            break
        except Exception: time.sleep(0.2)
    cur=c.cursor()
    t=time.perf_counter()
    cur.execute("CREATE TABLE big50(id bigint, v float8)")
    with cur.copy("COPY big50 FROM STDIN") as cp:
        chunk=[]
        for i in range(1,50000001):
            chunk.append(f"{i}\t{i%1000}.0\n")
            if len(chunk)>=500000:
                cp.write("".join(chunk).encode()); chunk=[]
        if chunk: cp.write("".join(chunk).encode())
    print(f"COPY50M_SETUP {time.perf_counter()-t:.1f}s",flush=True)
    cur.execute("SELECT count(*),sum(v) FROM big50")
    print("CHECK",cur.fetchone(),flush=True)
    c.close()
finally:
    p.terminate()
    try:p.wait(timeout=10)
    except Exception:p.kill()
    log.close()
