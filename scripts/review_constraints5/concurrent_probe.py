#!/usr/bin/env python3
"""Two concurrent explicit tx racing on one key. Port 22974. Prints how each side resolves."""
import os, pathlib, subprocess, sys, time, threading
import psycopg

W = pathlib.Path(os.path.expanduser("~/bench/wt-review-constraints4-srv"))
BIN = str(W / "target/debug/esuyo-server")
ROOT = W / "conprobe"; ROOT.mkdir(exist_ok=True)
PORT = 22974
lf = open(ROOT / "srv.log", "ab")
p = subprocess.Popen([BIN, "--data-dir", str(ROOT / "data"), "--listen", f"127.0.0.1:{PORT}",
                      "--auth", "trust", "--user", "esuyo", "--max-connections", "100"],
                     stdout=lf, stderr=lf, start_new_session=True, close_fds=True)
try:
    for _ in range(100):
        try:
            psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo connect_timeout=1").close(); break
        except Exception: time.sleep(0.2)
    dsn = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo"
    admin = psycopg.connect(dsn, autocommit=True)
    with admin.cursor() as c:
        c.execute("CREATE TABLE race (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)")
    wins = []
    for trial in range(5):
        c1 = psycopg.connect(dsn, autocommit=False)
        c2 = psycopg.connect(dsn, autocommit=False)
        bar = threading.Barrier(2)
        res = {}
        def worker(n, conn):
            bar.wait()
            outcomes = []
            try:
                with conn.cursor() as cur:
                    cur.execute(f"INSERT INTO race VALUES ('2026-01-01 00:00:00',{100+trial},{n})")
                outcomes.append("stmt:OK")
            except Exception as e:
                outcomes.append("stmt:" + str(getattr(e, "sqlstate", "ERR")) + "|" + str(e).splitlines()[0][:80])
            try:
                conn.commit(); outcomes.append("commit:OK")
            except Exception as e:
                outcomes.append("commit:" + str(getattr(e, "sqlstate", "ERR")))
                try: conn.rollback()
                except Exception: pass
            res[n] = outcomes
        ts = [threading.Thread(target=worker, args=(n, c1 if n == 1 else c2)) for n in (1, 2)]
        [t.start() for t in ts]; [t.join() for t in ts]
        with admin.cursor() as c:
            c.execute("SELECT count(*) FROM race")
            nrows = c.fetchone()[0]
        wins.append((res, nrows))
        print(f"trial={trial} res={res} rows={nrows}", flush=True)
        c1.close(); c2.close()
    ok = all(nrows == t + 1 for t, (_, nrows) in enumerate(wins))
    print(f"CONCURRENT_SUMMARY N={len(wins)} exactly_one_winner_each={'PASS' if ok else 'FAIL'}", flush=True)
    admin.close()
finally:
    if p.poll() is None:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill(); p.wait(timeout=5)
