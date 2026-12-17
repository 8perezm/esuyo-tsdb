#!/usr/bin/env python3
import subprocess, sys, os, time, socket
import psycopg
BIN = os.environ["ESUYO_BIN"]; WORK = sys.argv[1]; PORT = 19966
os.makedirs(WORK, exist_ok=True)
log = open(os.path.join(WORK, "srv.log"), "wb")
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"], stdout=log, stderr=subprocess.STDOUT)
try:
    for _ in range(300):
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=1): break
        except OSError: time.sleep(0.1)
    time.sleep(0.5)
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True, connect_timeout=10)
    cur = c.cursor()
    def ex(q):
        try:
            cur.execute(q); r = cur.fetchall() if cur.description else cur.rowcount
            print(f"OK  {q[:90]} -> {str(r)[:100]}", flush=True)
        except Exception as e:
            print(f"ERR {q[:90]} -> {getattr(e,'sqlstate',None)} {str(e)[:150]}", flush=True)
    ex("CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)")
    ex("CREATE UNIQUE INDEX uq_t_a ON t (a)")
    ex("INSERT INTO t VALUES (1,10,'x',100),(2,20,'y',200),(3,NULL,'z',300),(4,40,NULL,400),(5,50,'w',-5),(6,60,'x2',0)")
    print("--- fresh key 80 DO NOTHING (expect ok, insert)", flush=True)
    ex("INSERT INTO t VALUES (7,80,'x',999) ON CONFLICT DO NOTHING")
    ex("SELECT id,a,b,v FROM t ORDER BY id")
    print("--- fresh key 70 (expect ok)", flush=True)
    ex("INSERT INTO t VALUES (8,70,'y',-1) ON CONFLICT DO NOTHING")
    print("--- fresh key -10 ON CONFLICT (a) DO NOTHING (expect ok)", flush=True)
    ex("INSERT INTO t VALUES (9,-10,'n',1) ON CONFLICT (a) DO NOTHING")
    print("--- delete/reinsert cycle then fresh 90", flush=True)
    ex("DELETE FROM t"); ex("INSERT INTO t VALUES (1,10,'x',100),(2,20,'y',200)")
    ex("INSERT INTO t VALUES (7,90,'x',999) ON CONFLICT DO NOTHING")
    ex("SELECT id,a,b,v FROM t ORDER BY id")
    print("--- DO UPDATE WHERE false, single conflict row (PG: ok 0 rows)", flush=True)
    ex("INSERT INTO t VALUES (1,10,'x',5) ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v WHERE t.v > 10000")
    print("--- DO UPDATE multi-row same conflict, WHERE false then true (PG updates once)", flush=True)
    ex("INSERT INTO t VALUES (1,10,'x',0),(1,10,'x',222) ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v WHERE EXCLUDED.v > 150")
    ex("SELECT id,a,b,v FROM t ORDER BY id")
    print("--- two proposed rows same id, no WHERE DO UPDATE (PG: 21000)", flush=True)
    ex("INSERT INTO t VALUES (1,10,'x',1),(1,10,'x',2) ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v")
    print("--- insert/delete cycles for fresh key 80, then ON CONFLICT insert", flush=True)
    for i in range(6):
        ex("INSERT INTO t VALUES (50,80,'cyc',1)")
        ex("DELETE FROM t WHERE a = 80")
    ex("INSERT INTO t VALUES (51,80,'cyc',2) ON CONFLICT DO NOTHING")
    ex("INSERT INTO t VALUES (52,80,'cyc',3)")
    ex("SELECT id,a,b,v FROM t ORDER BY id")
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
print("done", flush=True)
