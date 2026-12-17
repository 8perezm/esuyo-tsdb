#!/usr/bin/env python3
import subprocess, sys, os, time, socket, io
import psycopg
BIN = os.environ["ESUYO_BIN"]; WORK = sys.argv[1]; PORT = 19962
os.makedirs(WORK, exist_ok=True)
log = open(os.path.join(WORK, "srv.log"), "wb")
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}", "--query-memory-limit-bytes", "33554432"],
                       stdout=log, stderr=subprocess.STDOUT)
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
            cur.execute(q)
            r = cur.fetchall() if cur.description else cur.rowcount
            print(f"OK  {q[:70]} -> {str(r)[:120]}", flush=True); return r
        except Exception as e:
            print(f"ERR {q[:70]} -> {getattr(e,'sqlstate',None)} {str(e)[:160]}", flush=True); return None
    ex("CREATE TABLE s (ts TIMESTAMP, px DOUBLE)")
    ex("INSERT INTO s VALUES ('2024-03-01 00:00:00.001',1.0),('2024-03-01 12:00:00.001',2.0)")
    print("--- dense @default limit", flush=True)
    ex("SELECT ts, count(*) FROM s SAMPLE BY 25ms")
    print("--- SET 0", flush=True)
    ex("SET esuyo_query_memory_limit = '0'")
    ex("SHOW esuyo_query_memory_limit")
    ex("SELECT setting FROM pg_settings WHERE name LIKE '%memory%'")
    print("--- dense @SET0 same session", flush=True)
    ex("SELECT ts, count(*) FROM s SAMPLE BY 25ms")
    print("--- create index @SET0 (2 rows, then check limit relevance via big table below)", flush=True)
    ex("DROP TABLE IF EXISTS bx"); ex("CREATE TABLE bx (a LONG, v LONG)")
    txt = "".join(f"{i},{i}\n" for i in range(2_000_000))
    bio = io.BytesIO(txt.encode())
    with cur.copy("COPY bx FROM STDIN WITH (FORMAT csv)") as cp:
        while ch := bio.read(1 << 20): cp.write(ch)
    print("loaded bx 2M @SET0", flush=True)
    ex("CREATE UNIQUE INDEX uq_bx ON bx (a)")   # same session, SET0 active
    c2 = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True, connect_timeout=10)
    cur2 = c2.cursor()
    def ex2(q):
        try:
            cur2.execute(q); r = cur2.fetchall() if cur2.description else cur2.rowcount
            print(f"OK2 {q[:70]} -> {str(r)[:120]}", flush=True)
        except Exception as e:
            print(f"ERR2 {q[:70]} -> {getattr(e,'sqlstate',None)} {str(e)[:160]}", flush=True)
    print("--- fresh session: SET 0 then CREATE INDEX", flush=True)
    ex2("SET esuyo_query_memory_limit = '536870912'")
    ex2("CREATE UNIQUE INDEX uq_bx2 ON bx (a)")
    print("--- fresh session: SET 0 then dense sample", flush=True)
    ex2("SET esuyo_query_memory_limit = '0'")
    ex2("SELECT ts, count(*) FROM s SAMPLE BY 25ms")
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
print("done", flush=True)
