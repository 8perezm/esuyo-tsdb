#!/usr/bin/env python3
"""NaN comparison semantics: esuyo vs PostgreSQL 18.7 (C locale).

Every listed query is run against both databases; each result cell is
compared exactly (NaN/Inf/NULL bits, 1e-9 relative for finite).  Covers
stored NaN (owner rule: NaN becomes NULL at load) and computed NaN.
"""
import math, struct, json, collections, argparse
import psycopg

PG_DSN = "host=127.0.0.1 port=20210 dbname=postgres user=miguel"
ES_DSN = "host=127.0.0.1 port=20211 dbname=esuyo user=esuyo"


def bits(x):
    return struct.unpack("!Q", struct.pack("!d", x))[0]


def cell(a, b):
    if a is None or b is None:
        return None if a is b else "null_vs_value"
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        a, b = float(a), float(b)
        an, bn = math.isnan(a), math.isnan(b)
        if an or bn:
            return None if an and bn else "nan_mismatch"
        if math.isinf(a) or math.isinf(b):
            return None if a == b else "inf_mismatch"
        if a == b and bits(a) == bits(b):
            return None
        if abs(a - b) <= 1e-9 * max(abs(a), abs(b), 1e-300):
            return None
        return "finite_value"
    return None if str(a) == str(b) else "text"


def cmp_rows(p, e):
    if p[0] != e[0]:
        return ("error_vs_ok", f"PG={p[1][:90]!r} ES={e[1][:90]!r}")
    if p[0] == "err":
        return (None, "")
    if len(p[1]) != len(e[1]):
        return ("row_count", f"{len(p[1])} vs {len(e[1])}")
    for rp, re in zip(p[1], e[1]):
        for a, b in zip(rp, re):
            c = cell(a, b)
            if c:
                return (c, f"PG={a!r} ES={b!r}")
    return (None, "")


def run(cur, sql):
    try:
        cur.execute(sql)
        return ("ok", cur.fetchall())
    except Exception as ex:
        return ("err", str(ex).split("\n")[0][:160])


SETUP = [
    "DROP TABLE IF EXISTS nn",
    "CREATE TABLE nn (id INT PRIMARY KEY, k INT, x DOUBLE PRECISION, y DOUBLE PRECISION)",
    # computed NaN (Inf-Inf) and stored NaN (owner rule -> NULL at load)
    "INSERT INTO nn VALUES "
    "(1,1,1.0,1.0),(2,1,'Infinity',2.0),(3,1,'-Infinity',3.0),"
    "(4,2,'Infinity'::float8 - 'Infinity'::float8,4.0),"
    "(5,2,0.0*'Infinity'::float8,5.0),(6,2,'NaN'::float8,6.0),"
    "(7,3,NULL,7.0),(8,3,-0.0,8.0),(9,3,0.0,9.0)",
    "DROP TABLE IF EXISTS mm",
    "CREATE TABLE mm (id INT, x DOUBLE PRECISION)",
    "INSERT INTO mm VALUES (1,1.0),(2,'NaN'::float8),(3,'Infinity'),(4,'-Infinity'),(5,NULL)",
    "CREATE INDEX nn_x_idx ON nn(x)",
]

QUERIES = [
    ("where_gt0", "SELECT id,x FROM nn WHERE x > 0 ORDER BY id"),
    ("where_eq_nan", "SELECT id FROM nn WHERE x = 'NaN'::float8 ORDER BY id"),
    ("where_neq_self", "SELECT id FROM nn WHERE x <> x ORDER BY id"),
    ("where_between", "SELECT id FROM nn WHERE x BETWEEN -1 AND 2 ORDER BY id"),
    ("in_list", "SELECT id FROM nn WHERE x IN (1.0,'NaN'::float8,'Infinity') ORDER BY id"),
    ("order_desc", "SELECT id,x FROM nn ORDER BY x DESC NULLS LAST,id"),
    ("order_asc", "SELECT id,x FROM nn ORDER BY x ASC NULLS FIRST,id"),
    ("distinct", "SELECT DISTINCT x FROM nn ORDER BY x NULLS LAST"),
    ("group_by", "SELECT x,count(*) FROM nn GROUP BY x ORDER BY x NULLS LAST"),
    ("join", "SELECT a.id,b.id FROM nn a JOIN mm b ON a.x=b.x ORDER BY a.id,b.id"),
    ("minmax", "SELECT min(x),max(x) FROM nn"),
    ("case", "SELECT id,CASE WHEN x>0 THEN 'pos' WHEN x=x THEN 'notpos' ELSE 'nan/null' END FROM nn ORDER BY id"),
    ("coalesce", "SELECT id,coalesce(x,99.0) FROM nn ORDER BY id"),
    ("nullif", "SELECT id,nullif(x,1.0) FROM nn ORDER BY id"),
    ("least_greatest", "SELECT id,least(x,y),greatest(x,y) FROM nn ORDER BY id"),
    ("sort_mix", "SELECT id,x FROM nn ORDER BY x NULLS LAST"),
    ("stored_is_null", "SELECT id,x IS NULL,x::text FROM nn WHERE id IN (4,6) ORDER BY id"),
    ("index_vs_scan", "SELECT id,x FROM nn WHERE x='NaN'::float8 ORDER BY id"),
    ("index_inf", "SELECT id,x FROM nn WHERE x='Infinity' ORDER BY id"),
    ("index_zero", "SELECT id,x FROM nn WHERE x=-0.0 ORDER BY id"),
    ("sample_by", "SELECT k,avg(x) FROM nn SAMPLE BY 1"),
    ("asof", "SELECT a.id,b.id FROM nn a ASOF JOIN mm b ON a.x=b.x ORDER BY a.id"),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="nan4.json")
    args = ap.parse_args()
    pg = psycopg.connect(PG_DSN, autocommit=True)
    es = psycopg.connect(ES_DSN, autocommit=True)
    pc, ec = pg.cursor(), es.cursor()
    try:
        pc.execute("SET timezone='UTC'")
    except Exception:
        pass
    setup = []
    for sql in SETUP:
        pr, er = run(pc, sql), run(ec, sql)
        if pr[0] == "err" or er[0] == "err":
            setup.append({"sql": sql, "pg": pr, "es": er})
    out = {"setup_errors": setup, "queries": []}
    counts = collections.Counter()
    for name, sql in QUERIES:
        pr, er = run(pc, sql), run(ec, sql)
        cls, detail = cmp_rows(pr, er)
        counts[cls or "ok"] += 1
        out["queries"].append({"name": name, "sql": sql, "class": cls,
                              "detail": detail, "pg": pr, "es": er})
        print(f"{name:18s} {cls or 'OK':14s} {detail[:100]}", flush=True)
    out["counts"] = dict(counts)
    with open(args.out, "w") as f:
        json.dump(out, f, indent=1, default=str)
    print("NAN4_DONE", dict(counts), flush=True)


if __name__ == "__main__":
    main()
