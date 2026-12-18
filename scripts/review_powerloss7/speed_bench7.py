#!/usr/bin/env python3
"""One timing measurement. Usage: speed_bench.py <binary> <case> <tag> <workdir>

Cases: raft_insert, sa_insert, sa_copy, sa_update, startup2000.
Prints RESULT {"case","tag","seconds",...}. Loopback ports 22450-22499 only.
Runs under ~/bench/run/quiet on the laptop, load < 2.
"""
import datetime, json, pathlib, shutil, socket, subprocess, sys, time
import psycopg

BIN, CASE, TAG, WORK = sys.argv[1], sys.argv[2], sys.argv[3], pathlib.Path(sys.argv[4])
BASE = WORK / f"{CASE}-{TAG}"
shutil.rmtree(BASE, ignore_errors=True)
BASE.mkdir(parents=True)
N = {"raft_insert": 20000, "sa_insert": 100000, "sa_copy": 20_000_000,
     "sa_update": 20_000_000, "startup2000": 2000}[CASE]
PROCS = []
PG = [22810, 22811, 22812]
RP = [22813, 22814, 22815]

def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1): return
        except OSError: time.sleep(0.05)
    raise RuntimeError(f"port {port} not up")

def start(args, logname):
    lf = open(BASE / logname, "ab")
    p = subprocess.Popen([BIN] + args, stdout=lf, stderr=lf, start_new_session=True)
    lf.close(); PROCS.append(p); return p

def stop_all():
    for p in PROCS:
        if p is not None and p.poll() is None:
            try: p.terminate(); p.wait(timeout=5)
            except Exception:
                try: p.kill(); p.wait(timeout=3)
                except Exception: pass

def conn(port, db="esuyo"):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname={db}",
                           autocommit=True, connect_timeout=10)

def find_leader(timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for i, p in enumerate(PG):
            try:
                with conn(p) as c:
                    c.execute("CREATE TABLE lp_probe (x LONG)")
                    c.execute("DROP TABLE lp_probe")
                return i
            except Exception: pass
        time.sleep(0.2)
    raise RuntimeError("no leader")

try:
    if CASE == "raft_insert":
        secret = BASE / "secret.txt"; secret.write_text("speed-secret")
        for i in range(3):
            args = ["--data-dir", str(BASE / f"n{i}"), "--auth", "trust",
                    "--listen", f"127.0.0.1:{PG[i]}", "--raft-id", str(i + 1),
                    "--raft-listen", f"127.0.0.1:{RP[i]}",
                    "--cluster-secret-file", str(secret)]
            for j in range(3):
                args += ["--raft-peer", f"{j+1}=127.0.0.1:{PG[j]}@127.0.0.1:{RP[j]}"]
            start(args, f"n{i}.log")
        for p in PG + RP: wait_tcp(p)
        li = find_leader()
        with conn(PG[li]) as c:
            c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            t0 = time.time()
            for s in range(N):
                c.execute(f"INSERT INTO t VALUES ({s},'2026-12-11 10:00:00','S',{s}.5)")
            secs = time.time() - t0
    elif CASE == "sa_insert":
        start(["--data-dir", str(BASE / "n0"), "--auth", "trust",
               "--listen", f"127.0.0.1:{PG[0]}"], "sa.log")
        wait_tcp(PG[0])
        with conn(PG[0]) as c:
            c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            t0 = time.time()
            for s in range(N):
                c.execute(f"INSERT INTO t VALUES ({s},'2026-12-11 10:00:00','S',{s}.5)")
            secs = time.time() - t0
    elif CASE == "sa_copy":
        start(["--data-dir", str(BASE / "n0"), "--auth", "trust",
               "--listen", f"127.0.0.1:{PG[0]}"], "sa.log")
        wait_tcp(PG[0])
        with conn(PG[0]) as c:
            c.execute("CREATE TABLE t (id LONG, v LONG)")
            t0 = time.time()
            with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT csv)") as cp:
                for lo in range(0, N, 100000):
                    hi = min(lo + 100000, N)
                    cp.write("".join(f"{x},{x}\n" for x in range(lo, hi)).encode())
            secs = time.time() - t0
    elif CASE == "sa_update":
        start(["--data-dir", str(BASE / "n0"), "--auth", "trust",
               "--listen", f"127.0.0.1:{PG[0]}"], "sa.log")
        wait_tcp(PG[0])
        with conn(PG[0]) as c:
            c.execute("CREATE TABLE t (id LONG, v LONG)")
            with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT csv)") as cp:
                for lo in range(0, N, 100000):
                    cp.write("".join(f"{x},{x}\n" for x in range(lo, min(lo+100000,N))).encode())
            t0 = time.time()
            c.execute("UPDATE t SET v = v + 1")
            secs = time.time() - t0
    elif CASE == "startup2000":
        # Build a data dir with 2000 day partitions across 3 tables, then
        # measure only the restart-to-listening time.
        d = BASE / "seed"; d.mkdir(exist_ok=True)
        start(["--data-dir", str(d), "--auth", "trust",
               "--listen", f"127.0.0.1:{PG[0]}"], "seed.log")
        wait_tcp(PG[0])
        with conn(PG[0]) as c:
            for tb in range(3):
                c.execute(f"CREATE TABLE t{tb} (ts TIMESTAMP, sym SYMBOL, v LONG)")
                with c.cursor().copy(f"COPY t{tb} FROM STDIN WITH (FORMAT csv)") as cp:
                    d0 = datetime.date(2020, 1, 1)
                    for day in range(2000):
                        ds = (d0 + datetime.timedelta(days=day)).isoformat()
                        cp.write(f"{ds} 10:00:00,S,{day}\n".encode())
        stop_all(); time.sleep(0.5); PROCS.clear()
        t0 = time.time()
        start(["--data-dir", str(d), "--auth", "trust",
               "--listen", f"127.0.0.1:{PG[0]}"], "startup.log")
        wait_tcp(PG[0])
        secs = time.time() - t0
    print("RESULT " + json.dumps({"case": CASE, "tag": TAG, "binary": BIN,
                                 "seconds": round(secs, 4), "n": N}), flush=True)
finally:
    stop_all()
