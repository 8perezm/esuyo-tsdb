#!/usr/bin/env python3
"""Kill -9 mid-COPY with UNIQUE index, restart, verify consistency:
row count must be 0 or N (atomic), and index must agree with data."""
import subprocess, sys, os, time, signal, threading
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, fresh
import psycopg

BIN = sys.argv[1]; WORK = sys.argv[2]; PORT = 19279
os.makedirs(WORK, exist_ok=True)
data = os.path.join(WORK, "data")
csv = os.path.join(WORK, "rows.csv")
N = 3_000_000
if not os.path.exists(csv):
    with open(csv, "w") as f:
        for i in range(N):
            f.write(f"{i},{i}\n")

def start():
    p = subprocess.Popen([BIN, "--data-dir", data, "--auth", "trust",
                          "--listen", f"127.0.0.1:{PORT}"],
                         stdout=open(os.path.join(WORK, "srv.log"), "a"), stderr=subprocess.STDOUT)
    wait_port(PORT, p)
    return p

srv = start()
e = E(PORT)
fresh(e, "k9", "CREATE TABLE k9 (a LONG, v LONG)", "CREATE UNIQUE INDEX uq_k9 ON k9 (a)")
e.c.close()

result = {}
def do_copy():
    try:
        c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True)
        cur = c.cursor()
        with open(csv, "rb") as f, cur.copy("COPY k9 FROM STDIN WITH (FORMAT csv)") as cp:
            while chunk := f.read(1 << 20):
                cp.write(chunk)
        result['st'] = 'ok'
        c.close()
    except Exception as ex:
        result['st'] = f"{type(ex).__name__}:{str(ex)[:100]}"

th = threading.Thread(target=do_copy)
th.start()
time.sleep(0.4)
srv.send_signal(signal.SIGKILL)
srv.wait(timeout=30)
th.join(timeout=30)
print(f"K9 copy thread result after kill: {result}", flush=True)

srv = start()
e = E(PORT)
cnt = e.q("SELECT count(*) FROM k9")[0][0]
print(f"K9 after restart count={cnt} (atomic iff 0 or {N})", flush=True)
if cnt == N:
    r = e.ex("INSERT INTO k9 VALUES (12345, 1)")
    print(f"K9 dup-probe on landed key12345: {r[0]} (expect err_uq)", flush=True)
    r2 = e.ex("INSERT INTO k9 VALUES (99999999, 1)")
    print(f"K9 fresh-probe: {r2[0]} (expect ok)", flush=True)
    dups = e.q("SELECT count(*) FROM (SELECT a, count(*) c FROM k9 GROUP BY a HAVING c > 1) s")[0][0]
    print(f"K9 duplicate keys present: {dups} (expect 0)", flush=True)
elif cnt == 0:
    r = e.ex("INSERT INTO k9 VALUES (12345, 1)")
    print(f"K9 count0 insert key12345: {r[0]} (expect ok)", flush=True)
else:
    print("K9 NON-ATOMIC COUNT!", flush=True)
e.c.close()
srv.terminate()
try: srv.wait(timeout=10)
except Exception: srv.kill()
