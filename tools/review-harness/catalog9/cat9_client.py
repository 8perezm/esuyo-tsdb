import os, sys, time, datetime
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

# usage: cat9_client.py <port> <mode: prepared|param|idle> <n>
PORT = int(sys.argv[1]); MODE = sys.argv[2]; N = int(sys.argv[3])
if MODE == "idle":
    time.sleep(N)  # N = seconds to sleep while server idles
    print("idle done")
    sys.exit(0)
conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True)
cur = conn.cursor()
t0 = datetime.datetime(2026, 1, 1)
n = [0]
def nxt():
    n[0] += 1
    i = n[0] % 999_000
    ts = t0 + datetime.timedelta(seconds=i)
    return f"{ts:%Y-%m-%d %H:%M:%S}", f"SYM{i%50:02d}"
# warmup (also triggers Parse for prepared mode)
for _ in range(200):
    ts, sym = nxt()
    if MODE == "prepared":
        cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym), prepare=True)
    else:
        cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym))
    cur.fetchall()
t_start = time.time()
for _ in range(N):
    ts, sym = nxt()
    if MODE == "prepared":
        cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym), prepare=True)
    else:
        cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym))
    cur.fetchall()
el = time.time() - t_start
print(f"CLIENT mode={MODE} N={N} elapsed={el:.3f}s ops={N/el:.0f}/s")
conn.close()
