#!/usr/bin/env python3
"""Independent A/B throughput harness for constraints4 review.

Usage: bench_ab5.py <binary> <port> <table:plain|pk> <workload> <tag>
Workloads: ins (single-row INSERT), multi (1000-row multi INSERT),
execmany, copy, tx, upsert, select. Runs each workload until >=5 s have
elapsed (repeating whole batches), prints one JSON line. Caller runs under
~/bench/run/quiet and guarantees load < 2 at start.
"""
import json, os, pathlib, shutil, subprocess, sys, time
import psycopg

binary, port, table, workload, tag = sys.argv[1:6]
port = int(port)
BASE = pathlib.Path(os.path.expanduser(f"~/bench/wt-review-constraints4/ab/{tag}"))
shutil.rmtree(BASE, ignore_errors=True)
BASE.mkdir(parents=True)
proc = None
try:
    cmd = [binary, "--data-dir", str(BASE / "data"), "--listen", f"127.0.0.1:{port}",
           "--auth", "trust", "--wal-sync", "batch"]
    lf = open(BASE / "server.log", "ab")
    proc = subprocess.Popen(cmd, stdout=lf, stderr=lf, start_new_session=True, close_fds=True)
    dsn = f"host=127.0.0.1 port={port} dbname=postgres user=postgres"
    for _ in range(200):
        try:
            c = psycopg.connect(dsn, connect_timeout=1)
            break
        except Exception:
            time.sleep(0.1)
    else:
        raise RuntimeError("server did not start")
    with c:
        c.autocommit = True
        with c.cursor() as cur:
            ddl = "CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE"
            if table == "pk":
                ddl += ", PRIMARY KEY (id)"
            ddl += ")"
            cur.execute(ddl)
        ts = "'2026-12-11 10:00:00'"
        t0 = time.perf_counter()
        batches = 0
        while True:
            batches += 1
            if workload == "ins":
                with c.cursor() as cur:
                    for i in range(50000):
                        cur.execute(f"INSERT INTO t VALUES ({i},{ts},'S{i%5}',{i}.5)")
            elif workload == "multi":
                with c.cursor() as cur:
                    for b in range(7000):
                        vals = ",".join(f"({b*1000+j},{ts},'S{j%5}',{j}.5)" for j in range(1000))
                        cur.execute(f"INSERT INTO t VALUES {vals}")
            elif workload == "execmany":
                with c.cursor() as cur:
                    cur.executemany(f"INSERT INTO t VALUES (%s,{ts},%s,%s)",
                                    [(i, f"S{i%5}", i + 0.5) for i in range(100000)])
            elif workload == "copy":
                rows = "\n".join(f"{i}\t2026-12-11 10:00:00\tS{i%5}\t{i}.5" for i in range(1000000))
                with c.cursor() as cur:
                    with cur.copy("COPY t (id,ts,sym,px) FROM STDIN") as cp:
                        cp.write(rows)
            elif workload == "tx":
                c.autocommit = False
                with c.cursor() as cur:
                    for i in range(20000):
                        cur.execute(f"INSERT INTO t VALUES ({i},{ts},'S',1.0)")
                    cur.execute("UPDATE t SET px = px + 1 WHERE id < 10000")
                    cur.execute("DELETE FROM t WHERE id >= 19000")
                c.commit()
                c.autocommit = True
            elif workload == "upsert":
                with c.cursor() as cur:
                    for i in range(50000):
                        cur.execute(f"INSERT INTO t VALUES ({i},{ts},'S',1.0) "
                                    "ON CONFLICT (id) DO UPDATE SET px = t.px + 1")
            elif workload == "select":
                with c.cursor() as cur:
                    for i in range(20000):
                        cur.execute("SELECT px FROM t WHERE id = %s", (i % 50000,))
                        cur.fetchone()
            else:
                raise SystemExit(f"bad workload {workload}")
            dt = time.perf_counter() - t0
            if dt >= 5.0:
                break
            # clear rows so repeated batches do not distort the key space
            with c.cursor() as cur:
                cur.execute("DELETE FROM t")
        print(json.dumps(dict(tag=tag, binary=os.path.basename(binary), table=table,
                              workload=workload, batches=batches,
                              seconds=round(dt, 3), per_batch_s=round(dt / batches, 3))),
              flush=True)
finally:
    if proc is not None:
        try:
            proc.terminate(); proc.wait(timeout=15)
        except Exception:
            try: proc.kill(); proc.wait(timeout=5)
            except Exception: pass
