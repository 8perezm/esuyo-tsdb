#!/usr/bin/env python3
"""A/B speed harness for one onc1 workload (laptop, quiet, release binaries).

Runs alternating fixed/main (4 each = 8 runs) plus a main/main control pair,
each >= 5 s.  Prints per-run ops/s and the median deltas.  Fresh data dir
and process per run; run data lives in /dev/shm.

Usage: speed.py --workload W --fixed BIN --main BIN --port P --out DIR \
                [--seconds 6]
"""
import argparse
import pathlib
import shutil
import statistics
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import psycopg
import rutil as ru

ap = argparse.ArgumentParser()
ap.add_argument("--workload", required=True)
ap.add_argument("--fixed", required=True)
ap.add_argument("--main", required=True)
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--seconds", type=float, default=6.0)
a = ap.parse_args()

root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)
DSN = f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo"


def setup(c, workload, tag):
    if workload in ("copy", "multirow_insert"):
        # COPY into a keyed table is refused by this engine (pre-existing),
        # and 10 s of 1000-row inserts overflows the 4M-key PK index;
        # measure both on an unkeyed table instead.
        c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
    else:
        c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
                  "PRIMARY KEY(qty))")
    if workload in ("upsert_no_new", "upsert_new", "update_returning"):
        c.execute("INSERT INTO t VALUES " +
                  ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(5000)))
    if workload == "upsert_new":
        # Pristine main cannot execute a multi-row upsert assigning truly
        # new symbol ids (that is the bug under review).  Pre-intern a
        # fixed pool so both binaries can run the identical statement shape:
        # symbols are new to every row but already in each node's dictionary.
        c.execute("CREATE TABLE scratch (sym SYMBOL)")
        for b in range(0, 1000, 100):
            c.execute("INSERT INTO scratch VALUES " +
                      ",".join(f"('NEW{i}')" for i in range(b, b + 100)))


def run_workload(c, workload, start, seconds, counter):
    """Run workload until deadline; return (ops, rows)."""
    import random
    rng = random.Random(4242)
    ops = 0
    rows = 0
    batch = 0
    # warmup
    if workload == "single_insert":
        c.execute("INSERT INTO t VALUES ('2026-12-08 11:00:00','W',1.0,99000000)")
    while time.monotonic() - start < seconds:
        batch += 1
        if workload == "single_insert":
            c.execute("INSERT INTO t VALUES ('2026-12-08 11:00:00','BASE',1.0,%d)" % (90000000 + batch))
            ops += 1
            rows += 1
        elif workload == "multirow_insert":
            vals = ",".join(f"('2026-12-08 11:00:00','BASE',1.0,{80000000 + batch * 1000 + i})"
                            for i in range(1000))
            c.execute("INSERT INTO t VALUES " + vals)
            ops += 1
            rows += 1000
        elif workload == "executemany":
            data = [('2026-12-08 11:00:00', 'BASE', 1.0, 70000000 + batch * 1000 + i)
                    for i in range(1000)]
            with c.cursor() as cur:
                cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)", data)
            ops += 1000
            rows += 1000
        elif workload == "copy":
            rows_txt = "".join(
                f"2026-12-08 11:00:00\tBASE\t1.0\t{60000000 + batch * 1000 + i}\n"
                for i in range(1000))
            with c.cursor() as cur:
                with cur.copy("COPY t FROM STDIN") as cp:
                    cp.write(rows_txt)
            ops += 1
            rows += 1000
        elif workload == "upsert_no_new":
            vals = ",".join(f"('2026-12-08 11:00:00','BASE',2.0,{i})" for i in range(1000))
            c.execute("INSERT INTO t VALUES " + vals +
                      " ON CONFLICT (qty) DO UPDATE SET px=EXCLUDED.px")
            ops += 1
            rows += 1000
        elif workload == "upsert_new":
            vals = ",".join(f"('2026-12-08 11:00:00','NEW{(batch * 1000 + i) % 1000}',2.0,{i})"
                            for i in range(1000))
            c.execute("INSERT INTO t VALUES " + vals +
                      " ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym")
            ops += 1
            rows += 1000
        elif workload == "update_returning":
            q = rng.randrange(5000)
            c.execute("UPDATE t SET sym=%s WHERE qty=%s RETURNING sym",
                      (f"U{batch}_{q}", q)).fetchall()
            ops += 1
            rows += 1
        else:
            raise SystemExit(f"unknown workload {workload}")
    return ops, rows


def one_run(binary, label, idx):
    d = root / f"run-{label}-{idx}"
    p = ru.spawn([binary, "--data-dir", str(d), "--listen", f"127.0.0.1:{a.port}",
                  "--auth", "trust", "--user", "esuyo", "--max-connections", "20"],
                 root / f"{label}-{idx}.log")
    try:
        if not ru.wait_conn(DSN, import_psycopg=psycopg, timeout=90):
            raise RuntimeError("server did not start")
        with psycopg.connect(DSN, autocommit=True) as c:
            setup(c, a.workload, label)
            start = time.monotonic()
            ops, rows = run_workload(c, a.workload, start, a.seconds, None)
            elapsed = time.monotonic() - start
        rate = ops / elapsed if elapsed > 0 else 0.0
        ru.log(f"RUN {a.workload} {label} {idx} ops={ops} rows={rows} "
               f"sec={elapsed:.2f} ops_per_s={rate:.1f}")
        return rate
    finally:
        ru.terminate(p)
        shutil.rmtree(d, ignore_errors=True)


seq = [("fixed", a.fixed), ("main", a.main)] * 4
seq += [("main", a.main), ("main", a.main)]   # identical-binary control
rates = {"fixed": [], "main": [], "control": []}
try:
    for i, (label, binary) in enumerate(seq):
        r = one_run(binary, label, i)
        if i < 8:
            rates[label].append(r)
        else:
            rates["control"].append(r)
finally:
    pass

med_f = statistics.median(rates["fixed"])
med_m = statistics.median(rates["main"])
ctl = rates["control"]
ctl_delta = (ctl[1] / ctl[0] - 1) * 100 if ctl[0] else 0.0
delta = (med_f / med_m - 1) * 100 if med_m else 0.0
adj = delta - ctl_delta
ru.log(f"SPEED_SUMMARY workload={a.workload} fixed={med_f:.1f} main={med_m:.1f} "
       f"delta_pct={delta:+.2f} control_main_main_pct={ctl_delta:+.2f} "
       f"control_adjusted_pct={adj:+.2f}")
with open(root / f"{a.workload}.txt", "w", encoding="utf-8") as f:
    f.write(f"rates_fixed={rates['fixed']}\nrates_main={rates['main']}\n"
            f"control={ctl}\nmedian_fixed={med_f} median_main={med_m} "
            f"delta_pct={delta} control_pct={ctl_delta} adjusted_pct={adj}\n")
sys.exit(0)
