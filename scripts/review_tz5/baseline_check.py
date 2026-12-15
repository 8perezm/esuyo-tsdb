#!/usr/bin/env python3
"""Check whether suspected defects are new vs the pre-change baseline binary."""
import sys, os, importlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common
BASEBIN = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/bench/review/esuyo-server")
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 19768
Q = [
 "select (timestamp '0001-01-01 00:00:00')::text",
 "select extract(year from timestamp '1850-06-15 12:00:00')::text",
 "select pg_typeof(to_timestamp(0))::text",
 "select to_char(timestamp '2024-06-15 13:30:45.123456','MILLISECONDS')",
 "select to_char(timestamp '2024-06-15 13:30:45.123456','FX')",
 "select (timestamptz '2024-06-15 12:00:00+00' at time zone 'CET')::text",
 "set time zone 'Zulu'; select (timestamptz '2024-06-15 12:00:00+00')::text",
 "select make_timestamptz(2024,3,10,2,30,0,'UTC')::text",
]
import subprocess, time, psycopg, os
def collect(bin, tag, p):
    env = dict(os.environ); env["ESUYO_PASSWORD"] = "change-me"
    proc = subprocess.Popen([bin, "--data-dir", ":memory:", "--listen", "127.0.0.1:%d" % p],
                            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    conn = None
    for _ in range(100):
        time.sleep(0.15)
        try:
            conn = psycopg.connect(host="127.0.0.1", port=p, user="esuyo",
                                   password="change-me", dbname="esuyo", autocommit=True)
            break
        except Exception: pass
    if conn is None:
        proc.terminate(); return [("NO CONNECT", None)] * len(Q)
    cur = conn.cursor()
    out = [common.run(cur, q) for q in Q]
    conn.close(); proc.terminate(); proc.wait(timeout=5)
    return out
new = collect(os.path.expanduser("~/bench/wt-review-tz5-srv/esuyo-server"), "new", PORT)
old = collect(BASEBIN, "old", PORT + 1)
for q, a, b in zip(Q, new, old):
    print("Q", q, "\n  NEW", a, "\n  OLD", b, flush=True)
