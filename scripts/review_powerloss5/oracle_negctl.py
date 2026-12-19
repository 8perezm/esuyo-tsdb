#!/usr/bin/env python3
"""Negative control: the acked-write oracle MUST fail on a dropped ack.

Calls the harness oracle() directly with a full row set (expect clean) and
then with one aged acked statement's rows removed (expect FAIL). Prints N.
"""
import pathlib, sys
HDIR = pathlib.Path(__file__).resolve().parents[1] / "review_durability"
sys.path.insert(0, str(HDIR))
import raft_powerloss as rp

def run(rows, label):
    rp.FAIL.clear(); rp.ORA_CHECKED_TOTAL[0] = 0
    acks = [{"name": "insert", "key": i, "ts": 1000 + i} for i in range(10)]
    n = rp.oracle(rows, acks, 5000, 0, 10, 0, label)
    return n, len(rp.FAIL), list(rp.FAIL)

full = [(i,) for i in range(100)]
n1, f1, _ = run(full, "good")
n2, f2, fails = run(full[:-10], "broken")
print(f"GOOD checked N={n1} failures={f1}")
print(f"BROKEN checked N={n2} failures={f2} :: {fails[:2]}")
ok = (n1 == 10 and f1 == 0 and n2 == 10 and f2 >= 1)
print(f"NEGCTL_{'PASS' if ok else 'FAIL'} N_good={n1} N_broken={n2}")
sys.exit(0 if ok else 1)
