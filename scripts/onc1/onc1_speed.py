#!/usr/bin/env python3
"""Speed A/B: fixed vs pristine-main binary, 7 interleaved reps per
workload, ~6 s per rep, median ops/sec ratio. Server spawned per rep
on --port with fresh data dir under --out."""
import argparse, itertools, pathlib, shutil, statistics, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--fixed", required=True)
ap.add_argument("--pristine", required=True)
ap.add_argument("--port", type=int, default=23335)
ap.add_argument("--out", required=True)
ap.add_argument("--reps", type=int, default=7)
ap.add_argument("--secs", type=float, default=6.0)
ap.add_argument("--only", default="")
a = ap.parse_args()
root = pathlib.Path(a.out); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True, exist_ok=True)
DSN = f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo"

def spawn(binary, tag):
    d = root / tag
    shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True)
    p = cu.spawn([binary, "--data-dir", str(d / "data"), "--listen", f"127.0.0.1:{a.port}",
                  "--auth", "trust", "--user", "esuyo", "--max-connections", "20"], d / "srv.log")
    end = time.time() + 60
    while time.time() < end:
        try:
            psycopg.connect(DSN, autocommit=True, connect_timeout=2).close(); break
        except Exception: time.sleep(0.2)
    return p

def workload_single(c):
    n = 0; end = time.time() + a.secs
    while time.time() < end:
        c.execute("INSERT INTO t VALUES ('2026-12-08 10:00:00','BASE',1.0,%s)", (n,)); n += 1
    return n

def workload_multi(c):
    vals = ",".join(["('2026-12-08 10:00:00','BASE',1.0,%s)"] * 1000)
    flat0 = list(range(1000)); n = 0; end = time.time() + a.secs
    base = 0
    while time.time() < end:
        flat = [base + i for i in range(1000)]
        c.execute(f"INSERT INTO t VALUES {vals}", flat)
        base += 1000; n += 1000
    return n

def workload_executemany(c):
    cur = c.cursor()
    rows = [("2026-12-08 10:00:00", "BASE", 1.0, i) for i in range(1000)]
    n = 0; end = time.time() + a.secs; base = 0
    while time.time() < end:
        cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)",
                        [(r[0], r[1], r[2], base + r[3]) for r in rows])
        base += 1000; n += 1000
    return n

def workload_copy(c):
    import io
    n = 0; end = time.time() + a.secs; base = 0
    while time.time() < end:
        buf = io.StringIO()
        for i in range(10000):
            buf.write(f"2026-12-08 10:00:00\tBASE\t1.0\t{base+i}\n")
        buf.seek(0)
        with c.cursor() as cur:
            with cur.copy("COPY t FROM STDIN") as cp:
                cp.write(buf.read())
        base += 10000; n += 10000
    return n

def workload_upsert(c):
    c.execute("DELETE FROM t")
    c.execute("INSERT INTO t VALUES " + ",".join(
        f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(1000)))
    vals = ",".join(["('2026-12-08 10:00:00','BASE',2.0,%s)"] * 100)
    n = 0; end = time.time() + a.secs; q0 = 0
    while time.time() < end:
        flat = [q0 + (i % 100) for i in range(100)]
        c.execute(f"INSERT INTO t VALUES {vals} ON CONFLICT (qty) DO UPDATE SET px=EXCLUDED.px", flat)
        q0 = (q0 + 100) % 900; n += 100
    return n

W = {
    "single_insert": (workload_single, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"),
    "multirow_insert_1000": (workload_multi, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"),
    "executemany": (workload_executemany, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"),
    "copy": (workload_copy, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"),
    "upsert_no_new_sym_keyed": (workload_upsert,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty))"),
}

if a.only:
    W = {k: v for k, v in W.items() if k in a.only.split(",")}
results = {k: {"fixed": [], "pristine": []} for k in W}
# main/main control: one rep pristine-vs-pristine labelled via fixed=pristine first? Keep simple: interleaved F/P.
for rep in range(a.reps):
    for tag, binary in (("fixed", a.fixed), ("pristine", a.pristine)):
        for name, (fn, ddl) in W.items():
            p = spawn(binary, f"{tag}-{name}")
            try:
                with psycopg.connect(DSN, autocommit=True) as c:
                    c.execute(ddl)
                    ops = fn(c)
                rate = ops / a.secs
                results[name][tag].append(rate)
                print(f"rep{rep} {tag} {name}: {ops} ops {rate:.0f}/s", flush=True)
            finally:
                cu.terminate(p)
print("\n=== SUMMARY (median ops/s, fixed/pristine ratio) ===")
for name in W:
    f = statistics.median(results[name]["fixed"]); pr = statistics.median(results[name]["pristine"])
    print(f"{name}: fixed={f:.0f} pristine={pr:.0f} ratio={f/pr:.4f} delta={(f/pr-1)*100:+.2f}% reps={len(results[name]['fixed'])}")
