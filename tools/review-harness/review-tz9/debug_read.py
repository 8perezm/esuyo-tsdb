#!/usr/bin/env python3
import os, sys, time, subprocess, shutil
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg
BIN = os.environ.get("ESUYO_BIN", "/dev/shm/review-tz9-d3-target/debug/esuyo-server")
D = "/dev/shm/tz9debug"; P = 23726
if os.path.exists(D): shutil.rmtree(D)
p = subprocess.Popen([BIN, "--data-dir", D, "--listen", "127.0.0.1:%d" % P,
                      "--auth", "trust", "--user", "esuyo"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
for _ in range(200):
    time.sleep(0.1)
    try:
        c = psycopg.connect(host="127.0.0.1", port=P, user="esuyo", dbname="esuyo",
                            autocommit=True, connect_timeout=2); break
    except Exception: pass
cur = c.cursor()
stmts = [
    "CREATE TABLE rtz(id int primary key, tz timestamptz, up timestamptz, gen timestamp generated always as (tz) stored)",
    "SET TIME ZONE 'Asia/Kathmandu'",
    "INSERT INTO rtz(id, tz) VALUES (1, TIMESTAMPTZ '2024-06-15 12:00:00+00')",
    "INSERT INTO rtz(id, tz) VALUES (3, %s)",
    "INSERT INTO rtz VALUES (2, TIMESTAMPTZ '2024-06-15 13:00:00+00', NULL, NULL)",
]
for s in stmts:
    try:
        cur.execute(s); print("OK", s)
    except Exception as e:
        print("ERR", s, str(e)[:120])
for s in ["SELECT count(*) FROM rtz", "SELECT * FROM rtz",
          "SELECT id::text, (tz AT TIME ZONE 'UTC')::text FROM rtz ORDER BY id"]:
    try:
        cur.execute(s); print("Q", s, cur.fetchall())
    except Exception as e:
        print("QERR", s, str(e)[:120])
p.terminate()
try: p.wait(timeout=5)
except Exception: p.kill()
