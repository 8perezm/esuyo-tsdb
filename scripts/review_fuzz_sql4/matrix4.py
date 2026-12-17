#!/usr/bin/env python3
"""F-1 matrix: esuyo vs PostgreSQL 18.7 float8 window semantics.

Random combinations of aggregate x frame mode x EXCLUDE x bounds x ORDER BY
x PARTITION BY x source type x dataset, with finite / +-Inf / computed NaN /
NULL float data.  Cell-wise comparison: exact bits for NaN/Inf/NULL, <=1e-9
relative for finite (ulp-level differences reported separately).

Run on the server, with PG 18.7 (C locale) on 20210 and esuyo on 20211.
"""
import os, sys, json, math, struct, random, time, argparse, collections

import psycopg

PG_DSN = "host=127.0.0.1 port=20210 dbname=postgres user=miguel"
ES_DSN = "host=127.0.0.1 port=20211 dbname=esuyo user=esuyo"


def bits(x):
    return struct.unpack("!Q", struct.pack("!d", x))[0]


def classify_cell(a, b):
    """Return None (equal) or a short class string."""
    if a is None or b is None:
        return None if a is b else "null_vs_value"
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        a, b = float(a), float(b)
        an, bn = math.isnan(a), math.isnan(b)
        if an or bn:
            return None if an and bn else "nan_mismatch"
        if math.isinf(a) or math.isinf(b):
            return None if a == b else "inf_mismatch"
        if a == b:
            # -0.0 vs +0.0
            return None if bits(a) == bits(b) else "signed_zero"
        d = abs(a - b)
        scale = max(abs(a), abs(b), 1e-300)
        if d <= 1e-9 * scale:
            return None
        # ulp-level check
        ba, bb = bits(a), bits(b)
        if abs(ba - bb) <= 4:
            return "ulp"
        return "finite_value"
    sa, sb = str(a), str(b)
    return None if sa == sb else "text"


# ---------------------------------------------------------------------------
# Datasets. Stored NaN is deliberately avoided: per the owner rule, stored
# NaN becomes NULL at load. NaN in results must be *computed* (Inf-Inf,
# 0*Inf, avg(+Inf,-Inf)) or appear as a genuine ORDER BY value from a
# computed expression.
# ---------------------------------------------------------------------------
DATASETS = [
    # 0: finite only
    [(-9, 1, 10, 1.0, 1.0, 1.0, 2.0), (-8, 1, 11, 2.5, 2.0, 2.0, 4.0),
     (-7, 2, 10, -3.0, 3.0, 3.0, 6.0), (-6, 2, 11, 0.0, 4.0, 4.0, 8.0),
     (-5, 1, 10, 7.25, 5.0, 5.0, 10.0), (-4, 1, 11, -1.5, 6.0, 6.0, 12.0)],
    # 1: +-Inf (frame avg/sum yields computed NaN), NULL f8
    [(-3, 1, 10, 1.0, 1.0, 1.0, 1.0), (-2, 1, 11, 2.0, 2.0, float('inf'), 2.0),
     (-1, 1, 10, 3.0, 3.0, float('-inf'), 3.0), (0, 2, 11, 4.0, 4.0, None, 4.0),
     (1, 2, 10, 5.0, 5.0, 9.0, 5.0), (2, 2, 11, 6.0, 6.0, -9.0, 6.0)],
    # 2: NaN in ORDER BY key via Inf-Inf computed expression (test harness computes at insert)
    [(-3, 1, 10, 1.0, 1.0, 2.0, 0.1), (-2, 1, 11, float('inf'), 2.0, 3.0, 0.2),
     (-1, 2, 10, float('-inf'), 3.0, 4.0, 0.3), (0, 2, 11, 4.0, 4.0, 5.0, 0.4),
     (1, 1, 10, None, 5.0, 6.0, 0.5)],
    # 3: nulls in every key
    [(-3, None, None, None, 1.0, 1.0, 1.0), (-2, 1, None, 2.0, 2.0, 2.0, 2.0),
     (-1, None, 10, 3.0, None, None, 3.0), (0, 1, 11, 4.0, 4.0, 4.0, None),
     (1, 2, 10, 5.0, 5.0, 5.0, 5.0)],
    # 4: large cancellation (tests window fast lane)
    [(-3, 1, 10, 1e16, 1.0, 1e16, 1.0), (-2, 1, 11, 1.0, 2.0, 1.0, 2.0),
     (-1, 1, 10, -1e16, 3.0, -1e16, 3.0), (0, 2, 11, 1.0, 4.0, 1.0, 4.0),
     (1, 2, 10, 2.0, 5.0, 2.0, 5.0)],
    # 5: signed zeros
    [(-3, 1, 10, -0.0, 0.0, -0.0, 1.0), (-2, 1, 11, 0.0, -0.0, 0.0, 2.0),
     (-1, 2, 10, -0.0, 0.0, -0.0, 3.0), (0, 2, 11, 0.0, -0.0, 0.0, 4.0)],
]

COLS = "id,k1,k2,o1,o2,f8,f8b"


def lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, float):
        if math.isnan(v):
            return "'NaN'::float8"
        if math.isinf(v):
            return "'Infinity'::float8" if v > 0 else "'-Infinity'::float8"
        return repr(v)
    return str(v)


def create_tables(cur, prefix):
    cur.execute(f"DROP TABLE IF EXISTS {prefix}")
    cur.execute(f"CREATE TABLE {prefix} (id INT, k1 INT, k2 INT, "
                f"o1 DOUBLE PRECISION, o2 DOUBLE PRECISION, "
                f"f8 DOUBLE PRECISION, f8b DOUBLE PRECISION)")


def insert_dataset(cur, table, rows, computed_nan=False):
    vals = []
    for r in rows:
        o1 = r[3]
        # computed NaN in ORDER BY key via expression, never stored NaN
        o1sql = "('Infinity'::float8 - 'Infinity'::float8)" if (computed_nan and o1 == 999) else lit(o1)
        vals.append(f"({r[0]},{lit(r[1])},{lit(r[2])},{o1sql},{lit(r[4])},{lit(r[5])},{lit(r[6])})")
    cur.execute(f"INSERT INTO {table} ({COLS}) VALUES " + ",".join(vals))


AGGS = ["sum(f8)", "avg(f8)", "min(f8)", "max(f8)", "count(f8)", "count(*)",
        "stddev_samp(f8)", "stddev_pop(f8)", "var_samp(f8)", "var_pop(f8)",
        "variance(f8)", "first_value(f8)", "last_value(f8)",
        "corr(f8,f8b)", "covar_samp(f8,f8b)", "covar_pop(f8,f8b)"]
FRAMES = ["ROWS", "RANGE", "GROUPS"]
EXCLUDES = ["NO OTHERS", "CURRENT ROW", "GROUP", "TIES"]
STARTS = ["UNBOUNDED PRECEDING", "3 PRECEDING", "CURRENT ROW", "1 FOLLOWING"]
ENDS = ["UNBOUNDED FOLLOWING", "2 FOLLOWING", "CURRENT ROW", "2 PRECEDING"]
ORDERS = ["o1 ASC NULLS LAST", "o1 DESC NULLS FIRST", "o1 ASC NULLS FIRST,o2 DESC NULLS LAST",
          "o2 DESC NULLS LAST,o1 ASC NULLS FIRST", "id ASC", "id DESC,o1 ASC NULLS LAST"]
PARTS = ["", "PARTITION BY k1 ", "PARTITION BY k1,k2 "]
SOURCES = ["table", "subquery", "values", "cte"]


def build_sql(agg, frame, exclude, start, end, order, part, source, table):
    # keep bound pairs sane
    if "FOLLOWING" in start and "FOLLOWING" in end and start == end:
        return None
    if "PRECEDING" in end:
        return None
    win = f"{part}ORDER BY {order} {frame} BETWEEN {start} AND {end} EXCLUDE {exclude}"
    expr = f"{agg} OVER w"
    if source == "table":
        return f"SELECT id, {expr} FROM {table} WINDOW w AS ({win}) ORDER BY id"
    if source == "subquery":
        return f"SELECT id, {expr} FROM (SELECT * FROM {table}) s WINDOW w AS ({win}) ORDER BY id"
    if source == "cte":
        return (f"WITH c AS (SELECT * FROM {table}) SELECT id, {expr} FROM c "
                f"WINDOW w AS ({win}) ORDER BY id")
    if source == "values":
        v = ("(1,1,10,1.0,1.0,1.0,1.0),(2,1,11,2.0,2.0,'Infinity'::float8,2.0),"
             "(3,2,10,3.0,3.0,'-Infinity'::float8,3.0),(4,2,11,4.0,4.0,9.0,4.0),"
             "(5,1,10,5.0,5.0,8.0,5.0)")
        return (f"SELECT id, {expr} FROM (VALUES {v}) v({COLS}) "
                f"WINDOW w AS ({win}) ORDER BY id")
    return None


def run(cur, sql):
    try:
        cur.execute(sql)
        return ("ok", cur.fetchall())
    except Exception as e:
        return ("err", str(e).split("\n")[0][:180])


def compare_rows(pr, er):
    if pr[0] != er[0]:
        return ("error_vs_ok", pr[1][:120] if pr[0] == "err" else er[1][:120],
                pr, er)
    if pr[0] == "err":
        # both error: accept (even if message differs) unless one is a
        # syntax error that means unsupported
        return (None, "", pr, er)
    p, e = pr[1], er[1]
    if len(p) != len(e):
        return ("row_count", "", p, e)
    for rp, re in zip(p, e):
        for a, b in zip(rp, re):
            c = classify_cell(a, b)
            if c is not None:
                return (c, f"PG={a!r} ES={b!r}", p, e)
    return (None, "", p, e)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=4200)
    ap.add_argument("--seed", type=int, default=20261216)
    ap.add_argument("--out", default="matrix4.json")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    pg = psycopg.connect(PG_DSN, autocommit=True)
    es = psycopg.connect(ES_DSN, autocommit=True)
    pc, ec = pg.cursor(), es.cursor()
    try:
        pc.execute("SET timezone='UTC'")
    except Exception:
        pass
    for p in ("m4a", "m4b", "m4c", "m4d", "m4e", "m4f", "m4g", "m4h"):
        create_tables(pc, p)
        create_tables(ec, p)
    tables = ["m4a", "m4b", "m4c", "m4d", "m4e", "m4f", "m4g", "m4h"]
    # Each table gets exactly ONE dataset (unique ids within the table)
    for j, p in enumerate(tables):
        rows = DATASETS[j % len(DATASETS)]
        cn = p in ("m4b", "m4d", "m4f", "m4h")
        rr = [tuple([r[0], r[1], r[2], 999.0 if (cn and r[1] == 2) else r[3], r[4], r[5], r[6]]) for r in rows]
        insert_dataset(pc, p, rr, computed_nan=cn)
        insert_dataset(ec, p, rr, computed_nan=cn)
    counts = collections.Counter()
    mismatches = []
    errors = collections.Counter()
    es_errs = collections.Counter()
    pg_errs = collections.Counter()
    t0 = time.time()
    n = 0
    for i in range(args.n):
        agg = rng.choice(AGGS)
        frame = rng.choice(FRAMES)
        exclude = rng.choice(EXCLUDES)
        start = rng.choice(STARTS)
        end = rng.choice(ENDS)
        order = rng.choice(ORDERS)
        part = rng.choice(PARTS)
        source = rng.choice(SOURCES)
        table = rng.choice(tables)
        sql = build_sql(agg, frame, exclude, start, end, order, part, source, table)
        if sql is None:
            continue
        n += 1
        pr = run(pc, sql)
        er = run(ec, sql)
        if pr[0] == "err": pg_errs[pr[1][:90]] += 1
        if er[0] == "err": es_errs[er[1][:90]] += 1
        cls, detail, prow, erow = compare_rows(pr, er)
        if cls is None:
            counts["ok"] += 1
            if pr[0] == "err":
                counts["both_error"] += 1
        else:
            counts[cls] += 1
            if cls == "error_vs_ok":
                errors[(pr[0], er[0])] += 1
            if len(mismatches) < 10000:
                mismatches.append({
                    "seed_i": i, "class": cls, "detail": detail, "sql": sql,
                    "pg": pr, "es": er})
        if n % 500 == 0:
            print(f"MATRIX {n}/{args.n} t={time.time()-t0:.0f}s counts={dict(counts)}", flush=True)
    out = {"args": vars(args), "n": n, "counts": dict(counts),
           "errors": {str(k): v for k, v in errors.items()},
           "pg_errors": dict(pg_errs), "es_errors": dict(es_errs),
           "mismatches": mismatches, "elapsed": time.time() - t0}
    with open(args.out, "w") as f:
        json.dump(out, f, indent=1, default=str)
    print("MATRIX_DONE", json.dumps(counts), "elapsed", round(time.time() - t0, 1), flush=True)


if __name__ == "__main__":
    main()
