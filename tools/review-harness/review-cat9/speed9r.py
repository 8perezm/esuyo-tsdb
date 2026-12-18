import os, subprocess, sys, time, shutil, ctypes, datetime
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

# reviewer cat9 speed harness (extends review-cat8 speed8r.py).
# usage: speed9r.py <group> <r0> <r1> <out_tsv>
# groups: point | bulk1 | bulk2 | catalog
GROUP, R0, R1, OUT = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
ROOT = os.path.expanduser("~/bench/cat9rev")
BINS = {"main": ROOT + "/bin/esuyo-main", "branch": ROOT + "/bin/esuyo-branch",
        "main2": ROOT + "/bin/esuyo-main"}
PORTS = {"main": 24051, "branch": 24052, "main2": 24053}
CSV = "/dev/shm/cat9rev-copy1m.csv"

LIBPQ = None
def libpq():
    global LIBPQ
    if LIBPQ is None:
        for cand in [os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu/libpq.so.5"), "libpq.so.5"]:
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

def load1():
    return float(open("/proc/loadavg").read().split()[0])

def wait_load(maxwait=240):
    t0 = time.time()
    while time.time() - t0 < maxwait:
        if load1() < 2.0:
            return load1()
        time.sleep(5)
    return load1()

def start(binpath, port, label):
    data = f"/dev/shm/cat9rev-{GROUP}-{label}"
    shutil.rmtree(data, ignore_errors=True)
    log = open(f"{ROOT}/logs/srv-{GROUP}-{label}.log", "wb")
    p = subprocess.Popen([binpath, "--data-dir", data, "--listen", f"127.0.0.1:{port}",
                          "--auth", "trust", "--wal-sync", "none"], stdout=log, stderr=subprocess.STDOUT)
    conn = None
    for _ in range(240):
        try:
            conn = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo", autocommit=True)
            break
        except Exception:
            time.sleep(0.5)
    assert conn, f"{label} server did not start (port {port})"
    return p, conn, data

def setup(conn):
    cur = conn.cursor()
    cur.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
    if not os.path.exists(CSV):
        with open(CSV, "w") as f:
            t0 = datetime.datetime(2026, 1, 1)
            for i in range(1_000_000):
                ts = t0 + datetime.timedelta(seconds=i)
                f.write(f"{ts:%Y-%m-%d %H:%M:%S},SYM{i%50:02d},{(i%1000)/10.0},{i%1000}\n")
    with open(CSV, "rb") as f:
        with cur.copy("COPY trades FROM STDIN WITH (FORMAT csv)") as cp:
            while chunk := f.read(1 << 20):
                cp.write(chunk)
    cur.execute("SELECT count(*) FROM trades")
    n = cur.fetchone()[0]
    assert n == 1_000_000, n
    for t in ("ins1", "insm", "insex", "copyt"):
        cur.execute(f"CREATE TABLE {t} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
    cur.execute("CREATE TABLE aq (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, qty LONG)")
    with open(CSV, "r") as f:
        with cur.copy("COPY aq FROM STDIN WITH (FORMAT csv)") as cp:
            buf = []
            for i, line in enumerate(f):
                if i >= 100_000:
                    break
                buf.append(line)
                if len(buf) >= 20_000:
                    cp.write("".join(buf)); buf = []
            if buf:
                cp.write("".join(buf))
    if GROUP in ("catalog", "catalogq"):
        # ES has no CREATE SCHEMA: use a prefixed table family in public.
        for t in range(200):
            cols = ",".join(f"c{c} INT" for c in range(5))
            cur.execute(f"CREATE TABLE cat9rev_t{t:03d} ({cols})")
        cur.execute("SELECT count(*) FROM information_schema.columns WHERE table_name LIKE 'cat9rev_t%'")
        c = cur.fetchone()[0]
        assert c == 1000, c

def make_workloads(conn, port, group):
    cur = conn.cursor(); conn.autocommit = True
    t0 = datetime.datetime(2026, 1, 1)
    npx = [0]
    def nxt():
        npx[0] += 1
        i = npx[0] % 990_000
        ts = t0 + datetime.timedelta(seconds=i)
        return i, f"{ts:%Y-%m-%d %H:%M:%S}", f"SYM{i%50:02d}"
    def ext_param():
        for _ in range(100):
            _, ts, sym = nxt()
            cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym))
            cur.fetchall()
        return 100
    def ext_prepared():
        for _ in range(100):
            _, ts, sym = nxt()
            cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym), prepare=True)
            cur.fetchall()
        return 100
    def fixed_param_20k():
        for _ in range(20_000):
            _, ts, sym = nxt()
            cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym))
            cur.fetchall()
        return 20_000
    def fixed_prepared_20k():
        for _ in range(20_000):
            _, ts, sym = nxt()
            cur.execute("SELECT px FROM trades WHERE ts = %s AND sym = %s LIMIT 1", (ts, sym), prepare=True)
            cur.fetchall()
        return 20_000
    pq = {}
    def simple():
        if "c" not in pq:
            L = libpq()
            c = L.PQconnectdb(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo".encode())
            assert c, "PQconnectdb null"
            pq["c"] = c
        L = libpq(); c = pq["c"]
        for _ in range(100):
            _, ts, sym = nxt()
            sql = f"SELECT px FROM trades WHERE ts = '{ts}' AND sym = '{sym}' LIMIT 1".encode()
            r = L.PQexec(c, sql)
            st = L.PQresultStatus(r) if r else -1
            L.PQclear(r)
            assert st in (2, 1), f"PQexec status {st}"
        return 100
    def single_insert():
        for _ in range(2000):
            cur.execute("INSERT INTO ins1 VALUES ('2026-01-01 00:00:00','SYM01',1.0,1)")
        return 2000
    multi_sql = "INSERT INTO insm VALUES " + ",".join(
        f"('2026-01-01 00:00:00','SYM{i%50:02d}',1.0,{i%1000})" for i in range(1000))
    def multi_insert():
        cur.execute(multi_sql); return 1000
    def executemany():
        cur.executemany("INSERT INTO insex VALUES (%s,%s,%s,%s)",
                        [("2026-01-01 00:00:00", "SYM01", 1.0, 1)] * 10000)
        return 10000
    def copy1m():
        with open(CSV, "rb") as f:
            with cur.copy("COPY copyt FROM STDIN WITH (FORMAT csv)") as cp:
                while chunk := f.read(1 << 20):
                    cp.write(chunk)
        return 1_000_000
    def sampleby():
        cur.execute("SELECT sym, count(*), avg(px) FROM trades SAMPLE BY 1h"); cur.fetchall(); return 1
    def asof():
        cur.execute("SELECT count(*) FROM trades t ASOF JOIN aq q ON (t.sym = q.sym)"); cur.fetchall(); return 1
    def groupby():
        cur.execute("SELECT sym, count(*), sum(qty), avg(px) FROM trades GROUP BY sym"); cur.fetchall(); return 1
    # catalog-flavoured paths the lazy bare_tableoid path must still handle fast
    def pg_class_where():
        for _ in range(50):
            cur.execute("SELECT oid, relname, relkind FROM pg_class WHERE relname = 'trades'")
            assert cur.fetchall(), "pg_class empty"
        return 50
    def desc_style():
        q = ("SELECT a.attname, format_type(a.atttypid,a.atttypmod), a.attnotnull "
             "FROM pg_attribute a JOIN pg_class c ON a.attrelid=c.oid "
             "JOIN pg_namespace n ON c.relnamespace=n.oid "
             "WHERE n.nspname='public' AND c.relname='trades' AND a.attnum>0 "
             "AND NOT a.attisdropped ORDER BY a.attnum")
        for _ in range(20):
            cur.execute(q)
            assert len(cur.fetchall()) == 4, "desc_style rows"
        return 20
    def tableoid_bare():
        # ES exposes bare tableoid only on virtual catalogs; user-table
        # tableoid is a separate pre-existing gap (see tableoid diff).
        for _ in range(100):
            cur.execute("SELECT tableoid, typname FROM pg_type WHERE typname='int4'")
            assert cur.fetchall(), "bare tableoid on pg_type"
        return 100
    def info_schema_200():
        for _ in range(20):
            cur.execute("SELECT table_name, column_name, data_type FROM information_schema.columns "
                        "WHERE table_name LIKE 'cat9rev_t%'")
            assert len(cur.fetchall()) == 1000, "info_schema rows"
        return 20
    def catalog_fixed_20k():
        for _ in range(20_000):
            cur.execute("SELECT oid FROM pg_class WHERE relname='trades'")
            cur.fetchall()
        return 20_000
    point = [("ext_param", ext_param), ("ext_prepared", ext_prepared), ("simple", simple),
             ("fixed_param_20k", fixed_param_20k), ("fixed_prepared_20k", fixed_prepared_20k)]
    bulk1 = [("single_insert", single_insert), ("multi_insert_1000", multi_insert), ("executemany", executemany)]
    bulk2 = [("copy_1m", copy1m), ("sample_by_1m", sampleby), ("asof", asof), ("groupby_agg_1m", groupby)]
    catalog = [("pg_class_where", pg_class_where), ("desc_style", desc_style),
               ("tableoid_bare", tableoid_bare), ("info_schema_200", info_schema_200),
               ("catalog_fixed_20k", catalog_fixed_20k)]
    catalogq = [("pg_class_where", pg_class_where), ("tableoid_bare", tableoid_bare),
                ("info_schema_200", info_schema_200)]
    return {"point": point, "bulk1": bulk1, "bulk2": bulk2, "catalog": catalog,
            "catalogq": catalogq}[group]

def bench(label, wname, fn):
    ld = wait_load()
    fixed = wname.startswith("fixed_") or wname.startswith("catalog_fixed_")
    if not fixed:
        fn()  # warmup; fixed-count runs are self-timed over exactly N statements
    ops = 0
    t0 = time.time()
    if fixed:
        ops += fn()
    else:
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
    for label in ["main", "branch", "main2"]:
        p, conn, data = start(BINS[label], PORTS[label], label)
        procs.append((p, data))
        t0 = time.time(); setup(conn)
        print(f"setup {label} {time.time()-t0:.1f}s load1={load1():.2f}", flush=True)
        servers[label] = make_workloads(conn, PORTS[label], GROUP)
    labels = ["main", "branch", "main2"]
    for rnd in range(R0, R1 + 1):
        rot = labels[rnd % 3:] + labels[:rnd % 3]   # swap main/main2 order each round
        for label in rot:
            for wname, fn in servers[label]:
                bench(f"{label}/r{rnd}", wname, fn)
    print(f"SPEED9R DONE group={GROUP} rounds={R0}-{R1}", flush=True)
finally:
    for p, d in procs:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
        shutil.rmtree(d, ignore_errors=True)
