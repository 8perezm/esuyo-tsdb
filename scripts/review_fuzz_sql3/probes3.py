#!/usr/bin/env python3
"""Independent PG-18.7 vs esuyo probe campaign for fuzz-sql3.

Usage: probes3.py <pg_port> <es_port> [outfile]
Runs curated queries over families A (agg/windows), B (expr), C (joins),
D (casts/format), compares NaN-aware with 1e-9 rel tolerance and SQLSTATE.
"""
import json, math, sys, time
import psycopg

PGP, ESP = int(sys.argv[1]), int(sys.argv[2])
OUTF = sys.argv[3] if len(sys.argv) > 3 else "probes3.out"

# (family, name, pg_sql, es_sql, ordered)
Q = []
def add(fam, name, sql, ordered=True, pg=None):
    Q.append((fam, name, pg or sql, sql, ordered))

# ---- Family A: aggregates over NaN / Inf / huge / tiny-n -------------------
for fn in ("stddev_samp", "stddev_pop", "var_samp", "var_pop", "variance"):
    add("A", f"agg_{fn}_nan", f"SELECT {fn}(x) FROM (VALUES ('NaN'::float8),(1.0::float8),(2.0::float8)) v(x)")
    add("A", f"agg_{fn}_inf", f"SELECT {fn}(x) FROM (VALUES ('Infinity'::float8),(1.0::float8),(2.0::float8)) v(x)")
    add("A", f"agg_{fn}_inf_ninf", f"SELECT {fn}(x) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)")
    add("A", f"agg_{fn}_huge", f"SELECT {fn}(x) FROM (VALUES (1e200::float8),(-1e200::float8),(0.1::float8)) v(x)")
    add("A", f"agg_{fn}_mixed", f"SELECT {fn}(x) FROM (VALUES (-1.0::float8),(0.0::float8),(1.0::float8)) v(x)")
    add("A", f"agg_{fn}_n0", f"SELECT {fn}(x) FROM (VALUES (1.0::float8)) v(x) WHERE false")
    add("A", f"agg_{fn}_n1", f"SELECT {fn}(x) FROM (VALUES (1.0::float8)) v(x)")
    add("A", f"agg_{fn}_n2", f"SELECT {fn}(x) FROM (VALUES (1.0::float8),(3.0::float8)) v(x)")
    add("A", f"agg_{fn}_overflow", f"SELECT {fn}(x) FROM (VALUES (1e308::float8),(-1e308::float8),(0.1::float8)) v(x)")
for fn in ("sum", "avg", "min", "max"):
    add("A", f"agg_{fn}_nan", f"SELECT {fn}(x) FROM (VALUES ('NaN'::float8),(1.0::float8),(2.0::float8)) v(x)")
    add("A", f"agg_{fn}_inf", f"SELECT {fn}(x) FROM (VALUES ('Infinity'::float8),(1.0::float8)) v(x)")

# ---- Family A: window frames / EXCLUDE / named windows --------------------
# table w(ord,id,val) with a NaN row
SETUP_W = [
    "DROP TABLE IF EXISTS w",
    "CREATE TABLE w(ord int, id int, val float8)",
    "INSERT INTO w VALUES (1,1,1.0),(2,2,'NaN'::float8),(3,3,3.0),(4,4,4.0),(5,5,5.0)",
]
EXCLUDES = ["EXCLUDE NO OTHERS", "EXCLUDE CURRENT ROW", "EXCLUDE TIES",
            "EXCLUDE GROUP"]
FRAMES = [
    "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
    "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
    "GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
    "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
]
for fr in FRAMES:
    for ex in EXCLUDES:
        add("A", f"win_{fr.split()[0]}_{ex.split()[1]}",
            f"SELECT id, sum(val) OVER (ORDER BY ord {fr} {ex}) AS s FROM w ORDER BY id")
# named window variants
for ex in EXCLUDES:
    add("A", f"named_w_{ex.split()[1]}",
        f"SELECT id, sum(val) OVER w AS s FROM w WINDOW w AS (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING {ex}) ORDER BY id")
add("A", "window_over_w_order", "SELECT id, avg(val) OVER (w ORDER BY ord) FROM w WINDOW w AS (PARTITION BY ord) ORDER BY id")
add("A", "window_mavg_nan", "SELECT id, mavg(val,2) OVER (ORDER BY ord) FROM w ORDER BY id")
add("A", "window_avg_inf", "SELECT id, avg(val) OVER (ORDER BY ord ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM w ORDER BY id")
# sliding frame: does window recover after NaN leaves frame
add("A", "window_slide_recover",
    "SELECT id FROM (SELECT id, sum(val) OVER (ORDER BY ord ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM w) q WHERE id=5")

# ---- Family A: NaN vs NULL semantics -------------------------------------
add("A", "orderby_nan", "SELECT x FROM (VALUES (1.0::float8),('NaN'::float8),(2.0::float8)) v(x) ORDER BY x")
add("A", "groupby_nan", "SELECT x, count(*) FROM (VALUES ('NaN'::float8),('NaN'::float8),(1.0::float8)) v(x) GROUP BY x ORDER BY x")
add("A", "distinct_nan", "SELECT DISTINCT x FROM (VALUES ('NaN'::float8),('NaN'::float8)) v(x) ORDER BY x")
add("A", "isnull_nan", "SELECT x IS NULL FROM (VALUES ('NaN'::float8),(NULL::float8)) v(x)")
add("A", "coalesce_nan", "SELECT coalesce(x, 9.0) FROM (VALUES ('NaN'::float8),(NULL::float8)) v(x)")
add("A", "case_nan", "SELECT CASE WHEN x > 0 THEN 'pos' ELSE 'other' END FROM (VALUES ('NaN'::float8),(1.0::float8)) v(x)")
add("A", "minmax_nan", "SELECT min(x), max(x) FROM (VALUES ('NaN'::float8),(1.0::float8),(2.0::float8)) v(x)")
add("A", "nan_eq", "SELECT 'NaN'::float8 = 'NaN'::float8")
add("A", "sum_nan_frame", "SELECT sum(x) OVER () FROM (VALUES ('NaN'::float8),(1.0::float8)) v(x)")

# ---- Family B: expressions -----------------------------------------------
add("B", "expr_inf_mul_zero", "SELECT 'Infinity'::float8 * 0.0")
add("B", "expr_inf_add_ninf", "SELECT 'Infinity'::float8 + '-Infinity'::float8")
add("B", "expr_sign_nan", "SELECT sign('NaN'::float8)")
add("B", "expr_divzero", "SELECT 1.0::float8 / 0.0")
add("B", "expr_nan_divzero", "SELECT 'NaN'::float8 / 0.0")
add("B", "expr_sqrt_neg", "SELECT sqrt(-1.0::float8)")
add("B", "expr_ln_neg", "SELECT ln(-1.0::float8)")
add("B", "expr_pow", "SELECT power(2.0::float8, 10.0::float8)")
add("B", "expr_float_to_int_inf", "SELECT 'Infinity'::float8::bigint")
add("B", "expr_float_to_int_nan", "SELECT 'NaN'::float8::bigint")
add("B", "expr_real_widen", "SELECT 0.1::real::float8")
add("B", "expr_case_eager", "SELECT CASE WHEN true THEN 1 ELSE (1-(2147483647+1)) END")

# ---- Family C: joins on float keys / ASOF --------------------------------
add("C", "join_nan_key",
    "SELECT a.k, b.v FROM (VALUES ('NaN'::float8)) a(k) JOIN (VALUES ('NaN'::float8, 7)) b(k,v) ON a.k=b.k")
add("C", "join_null_key",
    "SELECT a.k FROM (VALUES (NULL::float8)) a(k) JOIN (VALUES (NULL::float8)) b(k) ON a.k=b.k")
add("C", "asof_basic",
    "SELECT t.id, p.px FROM (VALUES (1,1),(2,2),(3,3)) t(id,ts) ASOF JOIN (VALUES (1,10),(3,30)) p(ts,px) ON t.ts >= p.ts")

# ---- Family D: casts / stored NaN / timestamptz SAMPLE BY / -0 -----------
add("D", "cast_minus_zero", "SELECT 0.1::float8 * -0.0")
add("D", "cast_bare_minus_zero", "SELECT -0.0::float8")
add("D", "cast_exp", "SELECT 2.25e-06::float8")
add("D", "cast_nan_text", "SELECT 'NaN'::float8::text")

def norm(v):
    if v is None:
        return ("null",)
    if isinstance(v, float):
        if math.isnan(v):
            return ("nan",)
        if math.isinf(v):
            return ("inf", 1 if v > 0 else -1)
        if v == 0.0:
            return ("num", 0.0)  # -0 == 0 (formatting-only diff)
        return ("num", v)
    if isinstance(v, (int,)):
        return ("num", float(v))
    return ("str", str(v))

def row_equal(a, b, tol=1e-9):
    if len(a) != len(b):
        return False
    for x, y in zip(a, b):
        nx, ny = norm(x), norm(y)
        if nx[0] != ny[0]:
            return False
        if nx[0] == "num" and not math.isclose(nx[1], ny[1], rel_tol=tol, abs_tol=1e-12):
            return False
        if nx[0] == "str" and nx[1] != ny[1]:
            return False
        if nx[0] == "inf" and nx[1] != ny[1]:
            return False
    return True

def execq(cur, sql):
    try:
        cur.execute(sql)
        rows = [tuple(r) for r in cur.fetchall()]
        oids = tuple(d.type_code for d in cur.description) if cur.description else ()
        return {"ok": True, "rows": rows, "oids": oids}
    except BaseException as e:
        st = getattr(e, "sqlstate", None)
        try:
            st = e.diag.sqlstate
        except Exception:
            pass
        return {"ok": False, "state": st, "err": str(e).splitlines()[0][:200]}

def main():
    pg = psycopg.connect(f"host=127.0.0.1 port={PGP} user=miguel dbname=postgres", autocommit=True)
    es = psycopg.connect(f"host=127.0.0.1 port={ESP} user=esuyo dbname=esuyo", autocommit=True)
    pgc, esc = pg.cursor(), es.cursor()
    try:
        pgc.execute("SET timezone='UTC'")
    except Exception:
        pass
    for s in SETUP_W:
        execq(pgc, s); execq(esc, s)
    out = {"pg_ver": execq(pgc, "select version()")["rows"][0][0], "results": [], "mismatches": []}
    for fam, name, ps, esq, ordered in Q:
        p = execq(pgc, ps)
        e = execq(esc, esq)
        cls = "OK"
        if p["ok"] != e["ok"]:
            cls = "A"  # error vs ok
        elif not p["ok"]:
            if p.get("state") != e.get("state"):
                cls = "B"
        else:
            pa, ea = list(p["rows"]), list(e["rows"])
            if not ordered:
                try:
                    pa = sorted(pa, key=repr); ea = sorted(ea, key=repr)
                except Exception:
                    pass
            if not row_equal(pa, ea):
                # decide A (value) vs D (format/type only)
                if p["oids"] != e["oids"]:
                    cls = "D"
                elif len(pa) == len(ea) and all(row_equal([a], [b]) for a, b in zip(pa, ea)):
                    cls = "D"
                else:
                    cls = "A"
            elif p["oids"] != e["oids"]:
                cls = "D"
        rec = {"fam": fam, "name": name, "cls": cls, "pg": p, "es": e, "sql": esq}
        out["results"].append(rec)
        if cls != "OK":
            out["mismatches"].append(rec)
            print(f"MISMATCH [{cls}] {fam}/{name}: pg={p} es={e}", flush=True)
    pg.close(); es.close()
    counts = {}
    for r in out["results"]:
        counts[r["cls"]] = counts.get(r["cls"], 0) + 1
    out["counts"] = counts
    with open(OUTF, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, default=str)
    print("PROBE_DONE", json.dumps(counts), "queries=", len(Q), flush=True)

if __name__ == "__main__":
    main()
