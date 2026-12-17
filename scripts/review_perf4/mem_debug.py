#!/usr/bin/env python3
import subprocess, sys, os, time, socket, io
import psycopg
BIN = os.environ["ESUYO_BIN"]; WORK = sys.argv[1]; PORT = 19962
N = int(os.environ.get("N", "200000"))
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
    print("server up", flush=True)
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True, connect_timeout=10)
    cur = c.cursor()
    def ex(q):
        print(">>", q[:80], flush=True); t=time.time(); cur.execute(q)
        r = cur.fetchall() if cur.description else cur.rowcount
        print(f"<< {time.time()-t:.2f}s {r if not isinstance(r,list) or len(str(r))<120 else str(r)[:120]}", flush=True)
        return r
    ex("CREATE TABLE mu (a LONG, v LONG)")
    ex("CREATE UNIQUE INDEX uq_mu ON mu (a)")
    txt = "".join(f"{i},{i}\n" for i in range(N))
    print(f"copying {N} rows ({len(txt)} bytes)", flush=True)
    t = time.time()
    try:
        bio = io.BytesIO(txt.encode())
        with cur.copy("COPY mu FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := bio.read(1 << 20): cp.write(ch)
        print(f"COPY ok {time.time()-t:.2f}s", flush=True)
    except Exception as e:
        print(f"COPY err {time.time()-t:.2f}s state={getattr(e,'sqlstate',None)} {e}", flush=True)
    ex("SELECT count(*) FROM mu")
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
print("done", flush=True)
