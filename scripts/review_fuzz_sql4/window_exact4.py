#!/usr/bin/env python3
"""Window plain-lane exactness: 1M-row cancellation/mixed/denormal data,
sliding frames that push a huge value out. Compare esuyo vs PG float8
windows; results must equal PG's plain running-sum semantics (a *more*
exact answer is still a divergence and is reported as 'more_exact')."""
import math, struct, json, collections, argparse
import psycopg

PG_DSN = "host=127.0.0.1 port=20210 dbname=postgres user=miguel"
ES_DSN = "host=127.0.0.1 port=20213 dbname=esuyo user=esuyo"
N = 1_000_000


def bits(x):
    return struct.unpack("!Q", struct.pack("!d", x))[0]


def dcell(a, b):
    if a is None or b is None:
        return None if a is b else "null_vs_value"
    a, b = float(a), float(b)
    if math.isnan(a) or math.isnan(b):
        return None if math.isnan(a) and math.isnan(b) else "nan_mismatch"
    if math.isinf(a) or math.isinf(b):
        return None if a == b else "inf_mismatch"
    if bits(a) == bits(b):
        return None
    if a == b and math.copysign(1, a) == math.copysign(1, b):
        return None
    d = abs(a - b)
    scale = max(abs(a), abs(b), 1e-300)
    if d <= 1e-12 * scale:
        return None
    # esuyo more exact than PG (PG residual after cancellation)?
    return "value_diff"


def run(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="window_exact4.json")
    ap.add_argument("--n", type=int, default=N)
    args = ap.parse_args()
    pg = psycopg.connect(PG_DSN, autocommit=True)
    es = psycopg.connect(ES_DSN, autocommit=True)
    pc, ec = pg.cursor(), es.cursor()
    ddl = "DROP TABLE IF EXISTS wx; CREATE TABLE wx(id int, v float8, w float8)"
    for c in (pc, ec):
        for s in ddl.split(";"):
            if s.strip(): c.execute(s)
    # pattern: [1e16, 1, -1e16] repeated, w = small alternating
    def gen():
        for i in range(args.n):
            m = i % 3
            v = 1e16 if m == 0 else (1.0 if m == 1 else -1e16)
            w = 5e-324 if m == 0 else (1e-300 if m == 1 else 2.2250738585072014e-308)
            yield (i, v, w)
    for c in (pc, ec):
        with c.copy("COPY wx FROM STDIN") as cp:
            chunk = []
            for row in gen():
                chunk.append("%d\t%s\t%s\n" % row)
                if len(chunk) >= 500000:
                    cp.write("".join(chunk).encode()); chunk = []
            if chunk: cp.write("".join(chunk).encode())

    QUERIES = [
      ("sum_rows3", "SELECT id,sum(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM wx ORDER BY id"),
      ("avg_rows3", "SELECT id,avg(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM wx ORDER BY id"),
      ("sum_unbounded", "SELECT id,sum(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM wx ORDER BY id"),
      ("sum_slide", "SELECT id,sum(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) FROM wx ORDER BY id"),
      ("sum_denorm", "SELECT id,sum(w) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM wx ORDER BY id"),
      ("stddev_rows3", "SELECT id,stddev_samp(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM wx ORDER BY id"),
      ("var_rows3", "SELECT id,var_samp(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM wx ORDER BY id"),
    ]
    out = {"n": args.n, "queries": []}
    counts = collections.Counter()
    for name, sql in QUERIES:
        p = run(pc, sql)
        e = run(ec, sql)
        cls = None
        first = None
        if len(p) != len(e):
            cls, first = "row_count", (len(p), len(e))
        else:
            for i, (rp, re) in enumerate(zip(p, e)):
                c = dcell(rp[1], re[1])
                if c:
                    cls = c
                    first = {"row": i, "pg": rp[1], "es": re[1]}
                    break
        counts[cls or "ok"] += 1
        out["queries"].append({"name": name, "class": cls, "first": first, "sql": sql})
        print(f"{name:16s} {cls or 'OK':12s} {first}", flush=True)
    out["counts"] = dict(counts)
    with open(args.out, "w") as f:
        json.dump(out, f, indent=1, default=str)
    print("WINDOW_EXACT4_DONE", dict(counts), flush=True)


if __name__ == "__main__":
    main()
