import os, subprocess, sys, time, shutil, datetime
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

# usage: cat9_bench_d3.py <rounds> <label=binpath>...
# Sequential per-label servers on one port; data dir per label under
# /dev/shm/cat9-bench-<label>, setup (COPY 1M + extra tables) once.
# Each round rotates label order; prints RESULT lines per mode.
PORT = 23371
ROUNDS = int(sys.argv[1])
N = 20000
CSV = "/dev/shm/catalog9-copy1m.csv"
specs = []
for a in sys.argv[2:]:
    lab, path = a.split("=", 1)
    specs.append((lab, path))

def load1():
    return float(open("/proc/loadavg").read().split()[0])

def start(binpath, label, setup):
    data = f"/dev/shm/cat9-bench-{label}"
    if setup:
        shutil.rmtree(data, ignore_errors=True)
    log = open(os.path.expanduser(f"~/bench/catalog9/bench-{label}.log"), "ab")
    p = subprocess.Popen([binpath, "--data-dir", data, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--wal-sync", "none"], stdout=log, stderr=subprocess.STDOUT)
    conn = None
    for _ in range(120):
        try:
            conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True)
            break
        except Exception:
            time.sleep(0.5)
    assert conn, f"{label} did not start"
    if setup:
        cur = conn.cursor()
        cur.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        with open(CSV, "rb") as f:
            with cur.copy("COPY trades FROM STDIN WITH (FORMAT csv)") as cp:
                while chunk := f.read(1 << 20):
                    cp.write(chunk)
        for t in ("ins1", "insm", "insex", "copyt", "aq"):
            cur.execute(f"CREATE TABLE {t} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        cur.execute("SELECT count(*) FROM trades")
        assert cur.fetchone()[0] == 1_000_000
    conn.close()
    return p, data

def stop(p):
    p.terminate()
    try:
        p.wait(timeout=15)
    except Exception:
        p.kill()
        p.wait(timeout=15)

def run_loop(mode, n):
    conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True)
    cur = conn.cursor()
    t0d = datetime.datetime(2026, 1, 1)
    ctr = [0]
    def nxt():
        ctr[0] += 1
        i = ctr[0] % 990_000
        ts = t0d + datetime.timedelta(seconds=i)
        return f"{ts:%Y-%m-%d %H:%M:%S}", f"SYM{i%50:02d}"
    sql = "SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1"
    for _ in range(200):
        ts, sym = nxt()
        if mode == "prepared":
            cur.execute(sql, (ts, sym), prepare=True)
        else:
            cur.execute(sql, (ts, sym))
        cur.fetchall()
    t_start = time.time()
    for _ in range(n):
        ts, sym = nxt()
        if mode == "prepared":
            cur.execute(sql, (ts, sym), prepare=True)
        else:
            cur.execute(sql, (ts, sym))
        cur.fetchall()
    el = time.time() - t_start
    conn.close()
    return el

setup_done = set()
labels = [l for l, _ in specs]
binmap = dict(specs)
for rnd in range(ROUNDS):
    rot = labels[rnd % len(labels):] + labels[:rnd % len(labels)]
    for lab in rot:
        p, data = start(binmap[lab], lab, setup=(lab not in setup_done))
        setup_done.add(lab)
        try:
            for mode in ("prepared", "param"):
                el = run_loop(mode, N)
                print(f"RESULT round={rnd} label={lab} mode={mode} N={N} elapsed={el:.3f} ops={N/el:.0f} load1={load1():.2f}", flush=True)
        finally:
            stop(p)
print("BENCH D3 DONE", flush=True)
