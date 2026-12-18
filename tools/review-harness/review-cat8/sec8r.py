#!/usr/bin/env python3
"""Focused security probe for review-cat8 on the final ES binary.
usage: sec8r.py <es_bin> <port> <out_log>
N is printed per group. Kills only its own server PID and data dir.
"""
import os, subprocess, sys, time, shutil, threading
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

BIN, PORT, OUT = sys.argv[1], int(sys.argv[2]), sys.argv[3]
D = "/dev/shm/cat8rev-sec"
shutil.rmtree(D, ignore_errors=True)
logf = open(OUT, "w")
def log(*a):
    s = " ".join(str(x) for x in a)
    print(s, flush=True); logf.write(s + "\n"); logf.flush()

def con(user="esuyo"):
    for _ in range(80):
        try:
            return psycopg.connect(f"host=127.0.0.1 port={PORT} user={user} dbname=esuyo", autocommit=True)
        except Exception:
            time.sleep(0.25)
    raise RuntimeError("server did not start")

def q(c, sql, n=1):
    try:
        cur = c.cursor(); cur.execute(sql)
        rows = [tuple(str(x) for x in r) for r in cur.fetchall()] if cur.description else []
        return ("ok", rows[:8], n)
    except Exception as e:
        return ("err", (e.sqlstate or "?????", str(e).splitlines()[0][:130]), n)

p = subprocess.Popen([BIN, "--data-dir", D, "--listen", f"127.0.0.1:{PORT}",
                      "--auth", "trust", "--wal-sync", "none"],
                     stdout=open(OUT + ".srv", "wb"), stderr=subprocess.STDOUT)
try:
    c = con()
    setup = [
        "CREATE TABLE sec_t (id INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO sec_t VALUES (1,'s3cr3t')",
        "CREATE VIEW sec_v AS SELECT id FROM sec_t",
        "CREATE INDEX sec_idx ON sec_t (secret)",
        "CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "GRANT SELECT (id) ON sec_t TO alice",
    ]
    for s in setup:
        log("SETUP", s[:60], q(c, s))
    # group 1: acldefault letters per object type
    for t in ("r", "n", "T", "S", "f", "d"):
        log("ACLDEFAULT", t, q(c, f"SELECT acldefault('{t}', 0)", 1))
    # group 2: has_*_privilege
    for u in ("esuyo", "alice"):
        for fn in ("has_table_privilege", "has_column_privilege"):
            arg = "'sec_t', 'SELECT'" if fn.endswith("table_privilege") else "'sec_t', 'secret', 'SELECT'"
            log("HASPRIV", u, fn, q(c, f"SELECT {fn}('{u}', {arg})", 1))
    # group 3: pg_get_*def as alice
    c.execute("SET ROLE alice")
    for sql in ("SELECT pg_get_viewdef('sec_v'::regclass)",
                "SELECT pg_get_indexdef('sec_idx'::regclass)",
                "SELECT current_user",
                "SELECT count(*) FROM pg_stat_activity",
                "SELECT query FROM pg_stat_activity LIMIT 3",
                "SELECT secret FROM sec_t",
                "SELECT pg_read_file('/etc/passwd')",
                "CREATE TABLE nope (id INT)"):
        log("AS_ALICE", sql[:70], q(c, sql, 1))
    c.execute("RESET ROLE")
    # group 4: cursor across sessions
    c1 = con(); c2 = con("alice")
    log("CURSOR_DECLARE", q(c1, "DECLARE c1 CURSOR FOR SELECT id FROM sec_t", 1))
    log("CURSOR_FETCH_OTHER", q(c2, "FETCH ALL FROM c1", 1))
    log("CURSOR_FETCH_OWN", q(c1, "FETCH ALL FROM c1", 1))
    # group 5: WITH RECURSIVE infinite + statement_timeout (bounded by thread)
    c3 = con()
    q(c3, "SET statement_timeout='1s'", 1)
    res = []
    def run():
        res.append(q(c3, "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t) SELECT count(*) FROM t", 1))
    th = threading.Thread(target=run, daemon=True); th.start(); th.join(timeout=12)
    log("RECURSIVE_TIMEOUT", res[0] if res else "STILL_RUNNING_AFTER_12S", 1)
    c3.close(); c1.close(); c2.close(); c.close()
    log("SEC8R DONE")
finally:
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
    shutil.rmtree(D, ignore_errors=True)
    logf.close()
