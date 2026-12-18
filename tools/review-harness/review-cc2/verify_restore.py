#!/usr/bin/env python3
"""Start a standalone server on a restored data dir and verify counts/constraints."""
import subprocess, sys, time, pathlib
import psycopg
binary, datadir = sys.argv[1], sys.argv[2]
port = int(sys.argv[3]) if len(sys.argv) > 3 else 23845
logf = open(str(pathlib.Path(datadir) / "verify-server.log"), "wb")
p = subprocess.Popen([binary, "--data-dir", datadir, "--listen", f"127.0.0.1:{port}",
                      "--auth", "trust", "--user", "esuyo", "--max-connections", "20"],
                     stdout=logf, stderr=subprocess.STDOUT)
try:
    c = None
    end = time.time() + 60
    while time.time() < end:
        if p.poll() is not None:
            print("SERVER_EXITED", p.returncode); break
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo "
                                f"connect_timeout=2", autocommit=True); break
        except Exception:
            time.sleep(0.3)
    if c:
        print("COUNTS", c.execute("SELECT count(*), sum(qty) FROM t").fetchone())
        print("STAGED_ROW", c.execute("SELECT sym FROM t WHERE id = 40000").fetchall())
        try:
            c.execute("INSERT INTO t VALUES ('2026-12-01 10:00:00', 99998, 'BAD2', -1)")
            print("NEGATIVE_INSERT", "OK (unexpected)")
        except psycopg.Error as e:
            print("NEGATIVE_INSERT", e.sqlstate, str(e).splitlines()[0][:120])
        c.close()
finally:
    p.terminate()
    try: p.wait(timeout=20)
    except Exception: p.kill()
    logf.close()
