#!/usr/bin/env python3
"""Round-3 perf spot-check: 100k single-row INSERTs or 5M-row COPY.
Self-starts one trust server on 19440 with a fresh :memory: data dir.
Usage: wf3_bench.py <esuyo-server> insert|copy
Prints one line: MODE elapsed_seconds liveness
"""
import io, os, shutil, signal, socket, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W
import psycopg

BIN = sys.argv[1]
MODE = sys.argv[2]
PORT = 19440
RUN = "/dev/shm/wf3/bench"
shutil.rmtree(RUN, ignore_errors=True)
os.makedirs(RUN, exist_ok=True)
log = open(os.path.join(RUN, "srv.log"), "wb")
p = subprocess.Popen([BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{PORT}",
                      "--auth", "trust", "--repl-listen", "off", "--max-connections", "20"],
                     stdout=log, stderr=log, start_new_session=True)
try:
    for _ in range(120):
        try:
            s = socket.create_connection(("127.0.0.1", PORT), timeout=1); s.close(); break
        except OSError: time.sleep(0.2)
    dsn = f"host=127.0.0.1 port={PORT} dbname=postgres user=esuyo"
    with psycopg.connect(dsn, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE bench (ts TIMESTAMP, x LONG)")
        t0 = time.time()
        if MODE == "insert":
            for i in range(100000):
                cur.execute("INSERT INTO bench VALUES ('2026-12-11 10:00:00', %s)", (i,))
        else:
            with cur.copy("COPY bench FROM STDIN") as cp:
                chunk = []
                for i in range(5000000):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\n")
                    if len(chunk) == 100000:
                        cp.write("".join(chunk))
                        chunk = []
                if chunk:
                    cp.write("".join(chunk))
        el = time.time() - t0
    ok, d = W.health_check("127.0.0.1", PORT, "post-bench")
    print(f"{MODE} elapsed={el:.3f}s alive={ok} rc={p.poll()} {d}", flush=True)
finally:
    try: os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    except Exception: pass
    try: p.wait(timeout=5)
    except Exception:
        try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception: pass
