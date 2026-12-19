#!/usr/bin/env python3
"""Check UPDATE of a PRIMARY KEY column on a given binary. argv: <binary> <port> <dir>"""
import os, pathlib, subprocess, sys, time
import psycopg
binary, port, d = sys.argv[1], int(sys.argv[2]), pathlib.Path(sys.argv[3])
d.mkdir(parents=True, exist_ok=True)
lf = open(d / "srv.log", "ab")
p = subprocess.Popen([binary, "--data-dir", str(d / "data"), "--listen", f"127.0.0.1:{port}",
                      "--auth", "trust", "--user", "esuyo", "--max-connections", "50"],
                     stdout=lf, stderr=lf, start_new_session=True, close_fds=True)
try:
    for _ in range(100):
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=1").close(); break
        except Exception: time.sleep(0.2)
    c = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo", autocommit=True)
    def q(sql):
        try:
            with c.cursor() as cur: cur.execute(sql); return "OK " + (cur.statusmessage or "")
        except Exception as e: return f"{getattr(e,'sqlstate','ERR')} {str(e).splitlines()[0]}"
    print("create", q("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)"))
    print("ins1", q("INSERT INTO t VALUES ('2026-01-01 00:00:00',1,10)"))
    print("ins2", q("INSERT INTO t VALUES ('2026-01-01 00:00:00',2,20)"))
    print("upd_pk", q("UPDATE t SET id=3 WHERE id=1"))
    print("sel", q("SELECT id,v FROM t ORDER BY id"))
    c.close()
finally:
    if p.poll() is None:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill(); p.wait(timeout=5)
