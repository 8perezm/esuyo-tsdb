#!/usr/bin/env python3
import subprocess, sys, os, time, socket
import psycopg
BIN = os.environ["ESUYO_BIN"]; WORK = sys.argv[1]; PORT = 19966
os.makedirs(WORK, exist_ok=True)
log = open(os.path.join(WORK, "srv.log"), "wb")
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"], stdout=log, stderr=subprocess.STDOUT)
SEED = "INSERT INTO t VALUES (1,10,'x',100),(2,20,'y',200),(3,NULL,'z',300),(4,40,NULL,400),(5,50,'w',-5),(6,60,'x2',0)"
try:
    for _ in range(300):
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=1): break
        except OSError: time.sleep(0.1)
    time.sleep(0.5)
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True, connect_timeout=10)
    cur = c.cursor()
    def ex(q, quiet=False):
        try:
            cur.execute(q); r = cur.fetchall() if cur.description else cur.rowcount
            if not quiet: print(f"OK {q[:70]} -> {str(r)[:80]}", flush=True)
            return ("ok", r)
        except Exception as e:
            print(f"ERR {q[:90]} -> {getattr(e,'sqlstate',None)} {str(e)[:140]}", flush=True)
            return ("err", getattr(e, "sqlstate", None))
    ex("CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)")
    ex("CREATE UNIQUE INDEX uq_t_a ON t (a)")
    bad = 0
    for i in range(300):
        ex("DELETE FROM t", quiet=True)
        if ex(SEED, quiet=True)[0] != "ok":
            print(f"cycle {i} SEED FAILED", flush=True); bad += 1; break
        st, _ = ex("INSERT INTO t VALUES (7,80,'x',999) ON CONFLICT DO NOTHING", quiet=True)
        if st != "ok":
            print(f"cycle {i} FRESH-80 FALSE POSITIVE", flush=True); bad += 1
            ex("INSERT INTO t VALUES (20,80,'plain',1)")
            ex("INSERT INTO t VALUES (21,80,'dupchk',1)")
            ex("INSERT INTO t VALUES (8,70,'y',-1) ON CONFLICT DO NOTHING", quiet=True)
            ex("INSERT INTO t VALUES (9,-10,'n',1) ON CONFLICT (a) DO NOTHING", quiet=True)
            break
        ex("DELETE FROM t WHERE id = 7", quiet=True)
    print(f"cycles done bad={bad}", flush=True)
    ex("SELECT id,a FROM t ORDER BY id")
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
print("done", flush=True)
