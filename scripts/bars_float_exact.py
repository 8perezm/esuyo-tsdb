#!/usr/bin/env python3
"""Exact-arithmetic validation of the daily-bars fast path.

Compares float SUM/AVG/SUM(px*qty)/VWAP results from the engine against a
reference computed with Python's exact rational arithmetic (fractions),
with a bound of one ULP of the exact sum -- never a relative tolerance.
Also checks that a sealed and an unsealed/hybrid copy of the same data
agree within the same bound.

Run on the benchmark laptop with PYTHONPATH=$HOME/bench/pyclient:
    python3 bars_float_exact.py <port>
"""
import sys
import os
import math
import struct
import random
import datetime
from fractions import Fraction

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 17801


def connect():
    return psycopg.connect(
        host="127.0.0.1", port=PORT, dbname="esuyo", user="esuyo",
        autocommit=True, connect_timeout=30,
    )


def sqlval(v):
    if v is None:
        return "NULL"
    if isinstance(v, float):
        if math.isnan(v):
            return "CAST('NaN' AS DOUBLE)"
        if math.isinf(v):
            return "CAST('%s' AS DOUBLE)" % ("Infinity" if v > 0 else "-Infinity")
        return repr(v)
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)


def exact_float(fr):
    """Correctly-rounded f64 of an exact Fraction."""
    return float(fr)


def ulp(a, b):
    """Number of representable f64 steps between two finite floats."""
    def order(x):
        u = struct.unpack(">Q", struct.pack(">d", x))[0]
        return (~u) & ((1 << 64) - 1) if u >> 63 else u | (1 << 63)
    ua, ub = order(a), order(b)
    return max(ua, ub) - min(ua, ub)


def check(got, exact, label, fails):
    ok = got == exact or (
        math.isfinite(got) and math.isfinite(exact) and ulp(got, exact) <= 1
    )
    if not ok:
        fails.append("%s: got %r exact %r (%d ULP)" % (label, got, exact, ulp(got, exact)
                                                       if math.isfinite(got) and math.isfinite(exact) else -1))
        print("FAIL", fails[-1], flush=True)
    return ok


def d1a_rows():
    """The 16-row D1a cancellation repro from docs/review-bars.md."""
    return [
        (8, 6, 43, 831645, 776.8077, 179949),
        (8, 43, 23, 100997, 791.702, 611982),
        (9, 58, 53, 183033, 953.8745, 633907),
        (11, 24, 38, 471257, 579.8354, 980398),
        (11, 42, 51, 829213, 491.42, 783266),
        (12, 38, 47, 959641, 6.571621086723208e-07, 753337),
        (13, 29, 13, 318291, 638.4384, None),
        (15, 13, 50, 421784, -1e300, 317040),
        (15, 52, 56, 248660, 1e300, 528430),
        (15, 57, 1, 801145, 200371.0, 53020),
        (16, 27, 52, 242265, None, None),
        (16, 35, 42, 291790, -8.505096333074036e-08, 981349),
        (17, 18, 0, 781950, 11.4744, 953108),
        (17, 49, 7, 234673, 711.0931, 317581),
        (17, 50, 49, 311772, 5.243495216142628e-07, 442506),
        (12, 58, 14, 536330, None, 128781),
    ]


def adversarial_rows(seed, n):
    r = random.Random(seed)
    rows = []
    for i in range(n):
        day = 1 + (i * 7 // n)
        hour = 8 + (i % 10)
        ts = "2026-01-%02d %02d:%02d:%02d.%06d" % (
            day, hour, r.randint(0, 59), r.randint(0, 59), r.randint(0, 999999))
        sym = "S%d" % r.randint(0, 3)
        mode = r.randint(0, 9)
        if mode == 0:
            px = r.choice([1e16, -1e16, 1e-16, -1e-16, 1e300, -1e300, 1e-300])
        elif mode == 1:
            px = r.uniform(1, 1e6)
        elif mode == 2:
            px = r.uniform(-1e-6, 1e-6)
        elif mode == 3:
            px = float(r.randint(1, 1000000))
        else:
            px = round(r.uniform(1, 1000), 4)
        if r.random() < 0.06:
            px = None
        qty = None if r.random() < 0.06 else r.randint(1, 1000000)
        rows.append((ts, sym, px, qty))
    return rows


def insert(conn, table, rows, seal_last=True):
    vals = ",".join("(%s)" % ",".join(sqlval(v) for v in r) for r in rows)
    conn.execute("CREATE TABLE %s (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)" % table)
    conn.execute("INSERT INTO %s VALUES %s" % (table, vals))
    conn.execute("SEAL TABLE %s FOR DATE '1970-01-01'" % table)
    days = sorted({r[0][:10] for r in rows})
    for d in days[:-1] if seal_last else days:
        conn.execute("SEAL TABLE %s FOR DATE '%s'" % (table, d))


def reference(rows):
    """Exact per-(day,sym) Fraction sums for SUM(px), AVG, px*qty, qty."""
    ref = {}
    for ts, sym, px, qty in rows:
        day = ts[:10]
        k = (day, sym)
        e = ref.setdefault(k, {"sum": Fraction(0), "n": 0,
                               "pq": Fraction(0), "qty": Fraction(0)})
        if px is not None:
            e["sum"] += Fraction(px)
            e["n"] += 1
            if qty is not None:
                # SQL computes the product in f64 first; the reference
                # must sum those rounded products, not exact products.
                prod = px * float(qty)
                if math.isfinite(prod):
                    e["pq"] += Fraction(prod)
        if qty is not None:
            e["qty"] += Fraction(qty)
    return ref


def verify(conn, table, rows, label, fails):
    ref = reference(rows)
    q = ("SELECT sym, date_trunc('day', ts) AS d, SUM(px), AVG(px), "
         "SUM(px*qty), SUM(qty), SUM(px*qty)/SUM(qty) "
         "FROM %s GROUP BY sym, date_trunc('day', ts) ORDER BY d, sym" % table)
    got = conn.execute(q).fetchall()
    if len(got) != len(ref):
        fails.append("%s: row count %d != %d" % (label, len(got), len(ref)))
        print("FAIL", fails[-1], flush=True)
        return
    for sym, day, s, avg, pq, qty, vwap in got:
        d = day.isoformat(sep=" ") if hasattr(day, "isoformat") else str(day)
        d = d[:10]
        e = ref[(d, sym)]
        check(s, exact_float(e["sum"]), "%s %s %s SUM(px)" % (label, d, sym), fails)
        check(avg, exact_float(e["sum"] / e["n"]), "%s %s %s AVG(px)" % (label, d, sym), fails)
        check(pq, exact_float(e["pq"]), "%s %s %s SUM(px*qty)" % (label, d, sym), fails)
        check(qty, exact_float(e["qty"]), "%s %s %s SUM(qty)" % (label, d, sym), fails)
        if e["qty"]:
            check(vwap, exact_float(e["pq"] / e["qty"]), "%s %s %s VWAP" % (label, d, sym), fails)


def verify_filtered(conn, table, rows, label, fails):
    """R1: WHERE-filtered aggregate (generic accumulator) must be exact."""
    q = ("SELECT sym, date_trunc('day', ts) AS d, SUM(px), AVG(px) "
         "FROM %s WHERE px IS NOT NULL "
         "GROUP BY sym, date_trunc('day', ts) ORDER BY d, sym" % table)
    got = conn.execute(q).fetchall()
    ref = reference(rows)  # px IS NOT NULL keeps exactly the rows reference counts
    if len(got) != len(ref):
        fails.append("%s filtered row count %d != %d" % (label, len(got), len(ref)))
        return
    for sym, day, s, avg in got:
        d = day.isoformat(sep=" ") if hasattr(day, "isoformat") else str(day)
        e = ref[(d[:10], sym)]
        check(s, exact_float(e["sum"]), "%s %s %s filtered SUM" % (label, d, sym), fails)
        check(avg, exact_float(e["sum"] / e["n"]), "%s %s %s filtered AVG" % (label, d, sym), fails)


def verify_window(conn, table, rows, n, label, fails):
    """R1: sliding window msum/mavg must use compensated add/remove."""
    q = ("SELECT ts, msum(px, %d) OVER (ORDER BY ts) AS s, "
         "mavg(px, %d) OVER (ORDER BY ts) AS a FROM %s ORDER BY ts" % (n, n, table))
    got = conn.execute(q).fetchall()
    ordered = sorted(rows)
    if len(got) != len(ordered):
        fails.append("%s window row count %d != %d" % (label, len(got), len(ordered)))
        return
    for pos, (_, s, a) in enumerate(got):
        l = max(0, pos - n + 1)
        vals = [r[2] for r in ordered[l:pos + 1] if r[2] is not None]
        exact = float(sum(Fraction(v) for v in vals)) if vals else None
        if exact is None:
            continue
        check(float(s), exact, "%s window pos%d msum" % (label, pos), fails)
        check(float(a), exact / len(vals), "%s window pos%d mavg" % (label, pos), fails)


def nonnull(v, label, fails):
    """F1: the overflow result must be a value, never SQL NULL."""
    if v is None:
        fails.append("%s: got NULL (must never be NULL)" % label)
        print("FAIL", fails[-1], flush=True)
        return False
    return True


def verify_overflow(conn, fails):
    """F1: 1e308 + 1e308 - 1e308 is a finite 1e308 on EVERY path.

    A naive compensated accumulator overflows on the second term and can
    never recover; the plain route then reports NULL while GROUP BY reports
    Infinity. The scaled accumulator must agree on all of them.
    """
    rows = [
        ("2026-01-01 09:00:00", "S0", 1e308, 1),
        ("2026-01-01 09:01:00", "S0", 1e308, 1),
        ("2026-01-01 09:02:00", "S0", -1e308, 1),
    ]
    conn.execute("DROP TABLE IF EXISTS t_ovf")
    insert(conn, "t_ovf", rows, seal_last=False)
    exact_sum = float(sum((Fraction(r[2]) for r in rows), Fraction(0)))
    exact_avg = float(sum((Fraction(r[2]) for r in rows), Fraction(0)) / 3)
    queries = [
        ("SELECT SUM(px), AVG(px) FROM t_ovf", "plain", (exact_sum, exact_avg)),
        ("SELECT SUM(px), AVG(px) FROM t_ovf GROUP BY sym", "group", (exact_sum, exact_avg)),
        ("SELECT SUM(px), AVG(px) FROM t_ovf GROUP BY sym HAVING COUNT(*) >= 0", "having", (exact_sum, exact_avg)),
        ("SELECT SUM(px), AVG(px) FROM t_ovf SAMPLE BY 1d", "sample", (exact_sum, exact_avg)),
    ]
    for q, label, expected in queries:
        got = conn.execute(q).fetchall()
        if len(got) != 1:
            fails.append("%s overflow row count %d != 1" % (label, len(got)))
            continue
        for j, (v, e) in enumerate(zip(got[0], expected)):
            if nonnull(v, "%s overflow c%d" % (label, j), fails):
                check(float(v), e, "%s overflow c%d" % (label, j), fails)
    # The filter drops the -1e308 row: 1e308 + 1e308 genuinely overflows.
    # Every path must report +Infinity, never NULL.
    filtered = conn.execute("SELECT SUM(px) FROM t_ovf WHERE px > -1e308").fetchall()
    if nonnull(filtered[0][0], "filtered overflow", fails):
        fv = float(filtered[0][0])
        if not (math.isinf(fv) and fv > 0):
            fails.append("filtered overflow: got %r, expected +Infinity" % fv)
            print("FAIL", fails[-1], flush=True)
    win = conn.execute(
        "SELECT ts, SUM(px) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING "
        "AND UNBOUNDED FOLLOWING) FROM t_ovf ORDER BY ts"
    ).fetchall()
    for i, r in enumerate(win):
        if nonnull(r[1], "overflow window r%d" % i, fails):
            check(float(r[1]), exact_sum, "overflow window r%d" % i, fails)
    conn.execute("DROP TABLE t_ovf")


def verify_window_over(conn, fails):
    """F2: ordinary SUM/AVG OVER (running/full/moving) vs a Fraction oracle.

    The full frame of 1 + 2 + 1e300 - 1e300 + 3 must be 6, not 3; the
    2-preceding frame at row 4 must be 2, not -1.
    """
    rows = [
        ("2026-01-01 09:00:00", "S0", 1.0, 1),
        ("2026-01-01 09:01:00", "S0", 2.0, 1),
        ("2026-01-01 09:02:00", "S0", 1e300, 1),
        ("2026-01-01 09:03:00", "S0", -1e300, 1),
        ("2026-01-01 09:04:00", "S0", 3.0, 1),
    ]
    conn.execute("DROP TABLE IF EXISTS t_over")
    insert(conn, "t_over", rows, seal_last=False)
    fr = [Fraction(r[2]) for r in rows]
    cum = []
    s = Fraction(0)
    for v in fr:
        s += v
        cum.append(float(s))
    total = float(s)
    moving = []
    for i in range(len(fr)):
        s = sum(fr[max(0, i - 2):i + 1], Fraction(0))
        moving.append(float(s))

    cases = [
        ("SELECT ts, SUM(px) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING), "
         "AVG(px) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) FROM t_over ORDER BY ts",
         cum, [c / (i + 1) for i, c in enumerate(cum)], "running"),
        ("SELECT ts, SUM(px) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING "
         "AND UNBOUNDED FOLLOWING), AVG(px) OVER (ORDER BY ts ROWS BETWEEN "
         "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t_over ORDER BY ts",
         [total] * len(fr), [total / len(fr)] * len(fr), "full"),
        ("SELECT ts, SUM(px) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), "
         "AVG(px) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) "
         "FROM t_over ORDER BY ts",
         moving, [m / min(i + 1, 3) for i, m in enumerate(moving)], "moving"),
    ]
    for q, sums, avgs, label in cases:
        got = conn.execute(q).fetchall()
        if len(got) != len(fr):
            fails.append("%s window row count %d != %d" % (label, len(got), len(fr)))
            continue
        for i, r in enumerate(got):
            if nonnull(r[1], "%s SUM r%d" % (label, i), fails):
                check(float(r[1]), sums[i], "%s SUM r%d" % (label, i), fails)
            if nonnull(r[2], "%s AVG r%d" % (label, i), fails):
                check(float(r[2]), avgs[i], "%s AVG r%d" % (label, i), fails)
    conn.execute("DROP TABLE t_over")


def sealed_vs_hybrid(conn, rows, fails):
    """Same data, fully sealed vs unsealed tail: results must agree to 1 ULP."""
    insert(conn, "t_sealed", rows, seal_last=True)
    insert(conn, "t_hybrid", rows, seal_last=False)
    select = ("SELECT sym, date_trunc('day', ts), SUM(px), AVG(px), "
              "SUM(px*qty), SUM(qty), SUM(px*qty)/SUM(qty) "
              "FROM %s GROUP BY sym, date_trunc('day', ts) ORDER BY 2, 1")
    a = conn.execute(select % "t_sealed").fetchall()
    b = conn.execute(select % "t_hybrid").fetchall()
    if len(a) != len(b):
        fails.append("sealed/hybrid row count differs")
        return
    for ra, rb in zip(a, b):
        for j, (x, y) in enumerate(zip(ra, rb)):
            if isinstance(x, (int, float)) and isinstance(y, (int, float)):
                check(float(y), float(x), "sealed/hybrid c%d" % j, fails)
            elif x != y:
                fails.append("sealed/hybrid c%d: %r != %r" % (j, x, y))
    conn.execute("DROP TABLE t_sealed")
    conn.execute("DROP TABLE t_hybrid")


def main():
    conn = connect()
    fails = []
    try:
        # D1a: the +/-1e300 cancellation repro, exact arithmetic reference.
        a = d1a_rows()
        rows_a = [("2026-01-01 %02d:%02d:%02d.%06d" % (h, m, s, us), "S1", px, q)
                  for (h, m, s, us, px, q) in a]
        conn.execute("DROP TABLE IF EXISTS t_a")
        insert(conn, "t_a", rows_a, seal_last=False)
        verify(conn, "t_a", rows_a, "D1a", fails)
        verify_filtered(conn, "t_a", rows_a, "D1a", fails)
        verify_window(conn, "t_a", rows_a, 5, "D1a", fails)
        conn.execute("DROP TABLE t_a")

        # Adversarial magnitudes across symbols/days.
        for seed in (11, 22, 33, 44, 55):
            rows = adversarial_rows(seed, 2000)
            table = "t_s%d" % seed
            conn.execute("DROP TABLE IF EXISTS %s" % table)
            insert(conn, table, rows, seal_last=False)
            verify(conn, table, rows, "seed%d" % seed, fails)
            conn.execute("DROP TABLE %s" % table)

        # F1/F2: overflow recovery and ordinary SUM/AVG OVER windows.
        verify_overflow(conn, fails)
        verify_window_over(conn, fails)

        sealed_vs_hybrid(conn, adversarial_rows(55, 1000), fails)
    finally:
        conn.close()
    print("exact checks: %d failures" % len(fails), flush=True)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
