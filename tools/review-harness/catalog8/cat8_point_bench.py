import os, subprocess, sys, time, shutil, ctypes, datetime
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

# usage: cat8_point_bench.py <main_bin> <branch_bin> <branch_label> <out_tsv> <workloads_csv>
MAIN_BIN, BRANCH_BIN, BLABEL, OUT = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
WORKLOADS = sys.argv[5].split(",")
ROUNDS = int(sys.argv[6]) if len(sys.argv) > 6 else 7
PORTS = {"main": 23351, BLABEL: 23352, "main2": 23353}
BINS = {"main": MAIN_BIN, BLABEL: BRANCH_BIN, "main2": MAIN_BIN}
CSV = "/dev/shm/catalog6-copy1m.csv"

def load1():
    return float(open("/proc/loadavg").read().split()[0])

def wait_load(maxwait=180):
    t0 = time.time()
    while time.time() - t0 < maxwait:
        if load1() < 2.0:
            return load1()
        time.sleep(5)
    return load1()

def start(binpath, port, label):
    data = f"/dev/shm/catalog8-pt-{label}"
    shutil.rmtree(data, ignore_errors=True)
    log = open(os.path.expanduser(f"~/bench/catalog8/pt-server-{label}.log"), "wb")
    p = subprocess.Popen([binpath, "--data-dir", data, "--listen", f"127.0.0.1:{port}",
                          "--auth", "trust", "--wal-sync", "none"], stdout=log, stderr=subprocess.STDOUT)
    conn = None
    for _ in range(120):
        try:
            conn = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo", autocommit=True)
            break
        except Exception:
            time.sleep(0.5)
    assert conn, f"{label} server did not start"
    return p, conn, data

def setup(conn):
    cur = conn.cursor()
    cur.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
    with open(CSV, "rb") as f:
        with cur.copy("COPY trades FROM STDIN WITH (FORMAT csv)") as cp:
            while chunk := f.read(1 << 20):
                cp.write(chunk)
    cur.execute("SELECT count(*) FROM trades")
    n = cur.fetchone()[0]
    assert n == 1_000_000, n

LIBPQ = None
def libpq():
    global LIBPQ
    if LIBPQ is None:
        for cand in [os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu/libpq.so.5"),
                     "libpq.so.5"]:
            try:
                LIBPQ = ctypes.CDLL(cand); break
            except OSError:
                continue
        assert LIBPQ, "libpq not found"
        LIBPQ.PQconnectdb.restype = ctypes.c_void_p
        LIBPQ.PQexec.restype = ctypes.c_void_p
        LIBPQ.PQresultStatus.restype = ctypes.c_int
        LIBPQ.PQclear.argtypes = [ctypes.c_void_p]
    return LIBPQ

def make_workloads(conn, port):
    cur = conn.cursor()
    conn.autocommit = True
    t0 = datetime.datetime(2026, 1, 1)
    n = [0]
    def nxt():
        n[0] += 1
        i = n[0] % 999_000
        ts = t0 + datetime.timedelta(seconds=i)
        return i, f"{ts:%Y-%m-%d %H:%M:%S}", f"SYM{i%50:02d}"
    def ext_param():
        for _ in range(100):
            i, ts, sym = nxt()
            cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym))
            cur.fetchall()
        return 100
    def ext_prepared():
        for _ in range(100):
            i, ts, sym = nxt()
            cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym), prepare=True)
            cur.fetchall()
        return 100
    def ext_literal():
        for _ in range(100):
            i, ts, sym = nxt()
            cur.execute(f"SELECT px FROM trades WHERE ts = '{ts}' AND sym = '{sym}' LIMIT 1")
            cur.fetchall()
        return 100
    pq = {}  # per-server libpq conn, created lazily
    def simple():
        if "c" not in pq:
            L = libpq()
            c = L.PQconnectdb(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo".encode())
            assert c, "PQconnectdb null"
            pq["c"] = c
        L = libpq(); c = pq["c"]
        for _ in range(100):
            i, ts, sym = nxt()
            sql = f"SELECT px FROM trades WHERE ts = '{ts}' AND sym = '{sym}' LIMIT 1".encode()
            r = L.PQexec(c, sql)
            st = L.PQresultStatus(r) if r else -1
            L.PQclear(r)
            assert st == 2, f"PQexec status {st} (2=TUPLES_OK in libpq>=15)"
        return 100
    return {"ext_param": ext_param, "ext_prepared": ext_prepared,
            "ext_literal": ext_literal, "simple": simple}

def bench(label, wname, fn):
    fn()  # warmup batch
    ld = wait_load()
    ops = 0
    t0 = time.time()
    while True:
        ops += fn()
        if time.time() - t0 >= 5.0:
            break
    el = time.time() - t0
    line = f"{label}\t{wname}\t{el:.3f}\t{ops}\t{ops/el:.1f}\tops={ops/el:.0f}/s\tload1_at_start={ld:.2f}"
    print(line, flush=True)
    with open(OUT, "a") as f:
        f.write(line + "\n")

procs = []
try:
    servers = {}
    for label in ["main", BLABEL, "main2"]:
        p, conn, data = start(BINS[label], PORTS[label], label)
        procs.append((p, data))
        t0 = time.time(); setup(conn)
        print(f"setup {label} {time.time()-t0:.1f}s load1={load1():.2f}", flush=True)
        servers[label] = make_workloads(conn, PORTS[label])
    labels = ["main", BLABEL, "main2"]
    for rnd in range(1, ROUNDS + 1):
        rot = labels[rnd % 3:] + labels[:rnd % 3]  # rotate starting label each round
        for label in rot:
            for wname in WORKLOADS:
                bench(f"{label}/r{rnd}", wname, servers[label][wname])
    print("POINT BENCH DONE", flush=True)
finally:
    for p, d in procs:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
        shutil.rmtree(d, ignore_errors=True)
