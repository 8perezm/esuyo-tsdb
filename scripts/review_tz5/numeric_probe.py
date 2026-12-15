#!/usr/bin/env python3
"""Compare numeric to_char output between the reviewed build and a
pre-change baseline binary. Usage: python3 numeric_probe.py [base_bin] [port]
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *

BASE_BIN = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/bench/review/esuyo-server")
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 19764
if not os.path.exists(BASE_BIN):
    print("SKIP: baseline binary missing:", BASE_BIN); sys.exit(0)

QUERIES = [
 "SELECT to_char(1234567.89, '999,999,999.99')",
 "SELECT to_char(-1234.5, 'S9999.9')",
 "SELECT to_char(0, '000000')",
 "SELECT to_char(42, 'FM999')",
 "SELECT to_char(3.14159, '9.99999')",
 "SELECT to_char(1000000000, '9,999,999,999')",
 "SELECT to_char(-0.5, '999.99')",
 "SELECT to_char(1234, 'RM')",
 "SELECT to_char(2024, 'YYYY')",
 "SELECT to_char(1.5e10, '99999999999.9')",
 "SELECT to_char(-123, '00000')",
 "SELECT to_char(987.654, 'FM9990.000')",
]

def collect(binpath, port, name):
    old = os.environ.get("ESUYO_BIN")
    os.environ["ESUYO_BIN"] = binpath
    import importlib
    import common
    importlib.reload(common)
    srv = common.Server(port, "num" + name).start()
    out = []
    for q in QUERIES:
        r, e = common.run(srv.cur, q)
        out.append((q, r, e))
    srv.stop()
    if old: os.environ["ESUYO_BIN"] = old
    return out

new = collect(os.path.join(BASE, "esuyo-server"), PORT, "new")
base = collect(BASE_BIN, PORT + 1, "base")
diffs = 0
for (qn, rn, en), (qb, rb, eb) in zip(new, base):
    if (rn, en) != (rb, eb):
        diffs += 1
        print("DIFF", qn, "NEW", rn, en, "BASE", rb, eb, flush=True)
print("NUMERIC_TO_CHAR_DIFFS=%d of %d" % (diffs, len(QUERIES)), flush=True)
