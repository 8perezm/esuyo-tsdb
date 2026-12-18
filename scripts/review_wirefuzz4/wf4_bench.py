#!/usr/bin/env python3
"""One timing measurement: wf4_bench.py <server-bin> <insert|copy> <port>"""
import os, signal, socket, subprocess, sys, time
import psycopg

BIN, MODE, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
p = subprocess.Popen([BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{PORT}",
                      "--auth", "trust", "--repl-listen", "off", "--max-connections", "20"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
try:
    for _ in range(100):
        try:
            s = socket.create_connection(("127.0.0.1", PORT), timeout=1); s.close(); break
        except OSError:
            time.sleep(0.1)
    dsn = f"host=127.0.0.1 port={PORT} dbname=postgres user=esuyo"
    t0 = time.time()
    with psycopg.connect(dsn, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE bench (ts TIMESTAMP, x LONG)")
        if MODE == "insert":
            for i in range(100000):
                cur.execute("INSERT INTO bench VALUES ('2026-12-11 10:00:00', %s)", (i,))
        else:
            with cur.copy("COPY bench FROM STDIN") as cp:
                chunk = []
                for i in range(5000000):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\n")
                    if len(chunk) == 100000:
                        cp.write("".join(chunk)); chunk = []
                if chunk:
                    cp.write("".join(chunk))
    print(f"{time.time()-t0:.3f}", flush=True)
finally:
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    except Exception:
        pass
    try:
        p.wait(timeout=5)
    except Exception:
        try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception: pass
