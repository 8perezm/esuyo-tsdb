#!/usr/bin/env python3
"""Offline expected-value check of arith5.py esuyo output.

Recomputes every recorded result in Python (IEEE double ops, C libm
fmod for `%`, PostgreSQL rules: div-by-zero ERR unless dividend NaN,
finite-input overflow-to-Inf ERR, NULL propagates, computed NaN is a
value) and compares against arith-es.txt encodings.
Usage: arith_check5.py <arith-es.txt>
"""
import ctypes, math, random, struct, sys

libm = ctypes.CDLL("libm.so.6")
libm.fmod.restype = ctypes.c_double
libm.fmod.argtypes = [ctypes.c_double, ctypes.c_double]

# NOTE: the `(-0.0)::float8` literal converts to +0.0 in BOTH PostgreSQL
# and esuyo (verified: PG `(1.0::float8 * (-0.0)::float8)::text` = '0',
# and the PG differential shows zero diffs on -0.0 cases), so the
# expected operand value here is +0.0.
POOL = [0.0, 0.0, 1.5, -2.25, 500.0, 123456789.0, 1e308, -1e308,
        5e-324, 2.5e-10, math.inf, -math.inf, math.nan, None]
OPS = ["+", "-", "*", "/", "%"]
rng = random.Random(20261216)
CASES_A = [(rng.randrange(len(POOL)), rng.randrange(len(POOL)), rng.randrange(len(OPS)))
           for _ in range(2000)]
CASES_B = [(rng.randrange(len(POOL)), rng.randrange(len(POOL))) for _ in range(400)]


def enc(v):
    if v is None:
        return "NULL"
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "Inf" if v > 0 else "-Inf"
    if v == 0.0:
        return "-0" if math.copysign(1.0, v) < 0 else "0"
    return "bits:" + struct.pack(">d", v).hex()


def expected(x, y, op):
    if x is None or y is None:
        return "NULL"
    if op in ("/", "%") and y == 0.0:
        return "NaN" if math.isnan(x) else "ERR"
    if op == "+":
        v = x + y
    elif op == "-":
        v = x - y
    elif op == "*":
        v = x * y
    elif op == "/":
        v = x / y
    else:
        v = libm.fmod(x, y)
    if math.isinf(v) and math.isfinite(x) and math.isfinite(y):
        return "ERR"
    return enc(v)


def main():
    lines = {}
    for ln in open(sys.argv[1]):
        parts = ln.split()
        if not parts:
            continue
        lines.setdefault(parts[0], []).append(ln.strip())
    bad = 0
    # Part A: A{i} op a b result  (a/b text may contain spaces? no: literals are single tokens)
    recA = {}
    for ln in open(sys.argv[1]):
        if ln.startswith("A"):
            p = ln.split()
            recA[int(p[0][1:])] = p[-1]
    for i, (ai, bi, oi) in enumerate(CASES_A):
        exp = expected(POOL[ai], POOL[bi], OPS[oi])
        got = recA.get(i)
        if exp != got:
            print(f"MISMATCH A{i} op={OPS[oi]} x={POOL[ai]} y={POOL[bi]} exp={exp} got={got}")
            bad += 1
    # Part B: B{i} op result per op block (2000 lines expected: 5 ops x 400)
    recB = {}
    order = []
    for ln in open(sys.argv[1]):
        if ln.startswith("B"):
            p = ln.split()
            if p[-1] == "ALLERR":
                order.append(("ALLERR", p[1], None))
            else:
                order.append((int(p[0][1:]), p[1], p[2]))
    idx = 0
    for op in OPS:
        # whole-query ERR if any row errors (div0 / overflow)
        exps = [expected(POOL[a], POOL[b], op) for a, b in CASES_B]
        if "ERR" in exps:
            kind, rop, _ = order[idx]
            if rop != op or kind not in (0, "ALLERR"):
                print(f"MISMATCH B {op}: expected whole-query ERR, recorded kind={kind} op={rop}")
                bad += 1
            idx += 1
            # recorded also emits a B0 <op> ERR line before ALLERR in arith5.py
            if order[idx][0] == "ALLERR":
                idx += 1
            continue
        for i, exp in enumerate(exps):
            kind, rop, got = order[idx]
            idx += 1
            if kind != i or rop != op or exp != got:
                print(f"MISMATCH B{i} op={op} exp={exp} got={got} kind={kind}")
                bad += 1
    print(f"CHECKED A={len(CASES_A)} B(rowsxops)={len(CASES_B) * len(OPS)} mismatches={bad}")
    print("ARITH_CHECK_OK" if bad == 0 else "ARITH_CHECK_FAIL")


if __name__ == "__main__":
    main()
