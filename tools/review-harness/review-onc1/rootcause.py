#!/usr/bin/env python3
"""Deterministic minimal reproducer for the onc1 stale-dictionary bug.

Runs the same fixed set of cases against two binaries (fixed branch and
byte-exact pristine main).  The 2-row new-symbol upsert must fail on
pristine and succeed on the fix; the negative controls (no new symbols,
DO NOTHING, SET px, single row) must succeed on both, proving the
detector is not vacuous.

Usage: rootcause.py --fixed BIN --pristine BIN --port P --out DIR
"""
import argparse
import os
import pathlib
import shutil
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import psycopg
import rutil as ru

ap = argparse.ArgumentParser()
ap.add_argument("--fixed", required=True)
ap.add_argument("--pristine", required=True)
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()

out = pathlib.Path(a.out)
shutil.rmtree(out, ignore_errors=True)
out.mkdir(parents=True, exist_ok=True)

# Each case uses symbol strings NEVER used by an earlier case: the symbol
# dictionary is append-only, so reusing a name would invalidate the "new
# symbol" precondition (the author's own probe_min hit this).
CASES = [
    ("rows1_new", "INSERT INTO kt VALUES ('2026-12-08 11:00:00','R1NEW0',1.0,0) "
                  "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym"),
    ("rows2_new", "INSERT INTO kt VALUES ('2026-12-08 11:00:00','R2NEW0',1.0,0),"
                  "('2026-12-08 11:00:00','R2NEW1',1.0,1) "
                  "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym"),
    ("rows20_new", "INSERT INTO kt VALUES " +
                   ",".join(f"('2026-12-08 11:00:00','R20NEW{i}',1.0,{i})" for i in range(20)) +
                   " ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym"),
    ("rows2_existing", "INSERT INTO kt VALUES ('2026-12-08 11:00:00','BASE',1.0,0),"
                       "('2026-12-08 11:00:00','S1',1.0,1) "
                       "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym"),
    ("rows2_donothing", "INSERT INTO kt VALUES ('2026-12-08 11:00:00','DNNEW0',1.0,0),"
                        "('2026-12-08 11:00:00','DNNEW1',1.0,1) "
                        "ON CONFLICT (qty) DO NOTHING"),
    ("rows2_setpx", "INSERT INTO kt VALUES ('2026-12-08 11:00:00','PXNEW0',9.0,0),"
                    "('2026-12-08 11:00:00','PXNEW1',9.0,1) "
                    "ON CONFLICT (qty) DO UPDATE SET px=EXCLUDED.px"),
]


def run_binary(tag, binary, port):
    data = out / f"data-{tag}"
    p = ru.spawn([binary, "--data-dir", str(data), "--listen", f"127.0.0.1:{port}",
                  "--auth", "trust", "--user", "esuyo", "--max-connections", "20"],
                 out / f"{tag}.log")
    results = {}
    try:
        dsn = f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo"
        if not ru.wait_conn(dsn, import_psycopg=psycopg):
            return None
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
                      "PRIMARY KEY(qty))")
            c.execute("INSERT INTO kt VALUES ('2026-12-08 10:00:00','BASE',1.0,0),"
                      "('2026-12-08 10:00:00','S1',1.0,1)")
            for name, sql in CASES:
                # reset the two updated rows to existing symbols before each case
                c.execute("UPDATE kt SET sym='BASE', px=1.0 WHERE qty=0")
                c.execute("UPDATE kt SET sym='S1', px=1.0 WHERE qty=1")
                try:
                    cur = c.execute(sql)
                    results[name] = ("OK", cur.rowcount)
                except Exception as e:
                    msg = str(e).replace("\n", " ")[:240]
                    sqlstate = getattr(e, "sqlstate", None)
                    results[name] = ("ERR", sqlstate, msg)
            results["FINAL"] = ru.dump_table(
                c, "SELECT qty, sym, px FROM kt ORDER BY qty")
    finally:
        ru.terminate(p)
    return results


fixed = run_binary("fixed", a.fixed, a.port)
pristine = run_binary("pristine", a.pristine, a.port + 1)
ru.log(f"ROOTCAUSE fixed={fixed}")
ru.log(f"ROOTCAUSE pristine={pristine}")
# Detector must fire on pristine's rows2/rows20 and not on its controls.
need_err = {"rows2_new", "rows20_new"}
need_ok = {"rows1_new", "rows2_existing", "rows2_donothing", "rows2_setpx"}
violations = []
if pristine is None or fixed is None:
    violations.append("server did not start")
else:
    for name in need_err:
        if not (pristine.get(name, ("",))[0] == "ERR"):
            violations.append(f"pristine {name} did not FAIL")
        if not (fixed.get(name, ("",))[0] == "OK"):
            violations.append(f"fixed {name} did not PASS")
    for name in need_ok:
        if pristine.get(name, ("",))[0] != "OK":
            violations.append(f"pristine control {name} FAILED")
        if fixed.get(name, ("",))[0] != "OK":
            violations.append(f"fixed control {name} FAILED")
    pmsg = " ".join(str(pristine.get(n, "")) for n in ("rows2_new", "rows20_new"))
    if "does not resolve" not in pmsg:
        violations.append("pristine error is not the expected 'does not resolve'")
ru.log(f"ROOTCAUSE N={len(CASES)} violations={violations}")
ru.log("RESULT " + ("PASS" if not violations else "FAIL"))
with open(out / "rootcause.txt", "w", encoding="utf-8") as f:
    f.write(f"fixed={fixed}\npristine={pristine}\nviolations={violations}\n")
sys.exit(0 if not violations else 1)
