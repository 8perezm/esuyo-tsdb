#!/usr/bin/env python3
"""Focused computed-NaN / sentinel / SAMPLE BY probes (fuzz-sql3).

Usage: probes3b.py <pg_port> <es_port> [outfile]
"""
import json, sys
import psycopg
from probes3 import norm, row_equal, execq

PGP, ESP = int(sys.argv[1]), int(sys.argv[2])
OUTF = sys.argv[3] if len(sys.argv) > 3 else "probes3b.out"
Q = []
def add(fam, name, sql, ordered=True, pg=None):
    Q.append((fam, name, pg or sql, sql, ordered))

# Computed NaN via Infinity*0 in a VALUES-derived relation (sentinel path).
V = "(VALUES (1,1,1.0::float8),(2,2,'Infinity'::float8*0.0),(3,3,3.0::float8),(4,4,4.0::float8),(5,5,5.0::float8)) v(ord,id,val)"
EXCLUDES = ["EXCLUDE NO OTHERS", "EXCLUDE CURRENT ROW", "EXCLUDE TIES", "EXCLUDE GROUP"]
FRAMES = [
    ("ROWS", "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"),
    ("RANGE", "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING"),
    ("GROUPS", "GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING"),
    ("ROWSFOLLOW", "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"),
]
for frname, fr in FRAMES:
    for ex in EXCLUDES:
        add("A", f"cnan_{frname}_{ex.split()[1]}",
            f"SELECT id, sum(val) OVER (ORDER BY ord {fr} {ex}) AS s FROM {V} ORDER BY id")
# named window
for ex in EXCLUDES:
    add("A", f"cnan_named_{ex.split()[1]}",
        f"SELECT id, sum(val) OVER w AS s FROM {V} WINDOW w AS (ORDER BY ord ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING {ex}) ORDER BY id")
# avg / mavg computed NaN
add("A", "cnan_avg_all", f"SELECT id, avg(val) OVER () FROM {V} ORDER BY id")
add("A", "cnan_sum_all", f"SELECT id, sum(val) OVER () FROM {V} ORDER BY id")
add("A", "cnan_minmax", f"SELECT min(val), max(val) FROM {V}")
add("A", "cnan_groupby", f"SELECT val, count(*) FROM {V} GROUP BY val ORDER BY val")
add("A", "cnan_orderby", f"SELECT id, val FROM {V} ORDER BY val")
# sliding recovery: computed NaN leaves the frame
add("A", "cnan_slide_recover",
    f"SELECT id, sum(val) OVER (ORDER BY ord ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM {V} ORDER BY id")

# CASE / comparison NaN (literal and computed)
add("A", "case_nan_lit", "SELECT CASE WHEN x > 0 THEN 'pos' ELSE 'other' END FROM (VALUES ('NaN'::float8),(1.0::float8)) v(x)")
add("A", "case_nan_computed", "SELECT CASE WHEN x > 0 THEN 'pos' ELSE 'other' END FROM (VALUES ('Infinity'::float8*0.0),(1.0::float8)) v(x)")
add("A", "cmp_nan_gt_lit", "SELECT 'NaN'::float8 > 0.0")
add("A", "cmp_nan_lt_lit", "SELECT 'NaN'::float8 < 0.0")
add("A", "orderby_nan_asc", "SELECT x FROM (VALUES (1.0::float8),('NaN'::float8),(2.0::float8),('-Infinity'::float8)) v(x) ORDER BY x")
add("A", "orderby_nan_desc", "SELECT x FROM (VALUES (1.0::float8),('NaN'::float8),(2.0::float8)) v(x) ORDER BY x DESC")

# SAMPLE BY timestamp / timestamptz / date with FILL
SETUP_S = [
    "DROP TABLE IF EXISTS sb",
    "CREATE TABLE sb(ts TIMESTAMP, v DOUBLE PRECISION)",
    "INSERT INTO sb VALUES ('2026-01-01 00:00:00',1),('2026-01-01 00:00:30',2),('2026-01-01 01:00:00',3)",
    "DROP TABLE IF EXISTS sbtz",
    "CREATE TABLE sbtz(ts TIMESTAMPTZ, v DOUBLE PRECISION)",
    "INSERT INTO sbtz VALUES ('2026-01-01 00:00:00+00',1),('2026-01-01 00:30:00+00',2),('2026-01-01 01:00:00+00',3)",
    "DROP TABLE IF EXISTS sbd",
    "CREATE TABLE sbd(ts DATE, v DOUBLE PRECISION)",
    "INSERT INTO sbd VALUES ('2026-01-01',1),('2026-01-02',2)",
]
add("D", "sampleby_ts", "SELECT ts, sum(v) FROM sb SAMPLE BY 1h ORDER BY ts",
    pg="SELECT date_bin('1 hour', ts, TIMESTAMP '1970-01-01') AS ts, sum(v) FROM sb GROUP BY 1 ORDER BY 1")
add("D", "sampleby_tstz", "SELECT ts, sum(v) FROM sbtz SAMPLE BY 1h ORDER BY ts",
    pg="SELECT date_bin('1 hour', ts, TIMESTAMPTZ '1970-01-01') AS ts, sum(v) FROM sbtz GROUP BY 1 ORDER BY 1")
add("D", "sampleby_date", "SELECT ts, sum(v) FROM sbd SAMPLE BY 1d ORDER BY ts",
    pg="SELECT date_trunc('day', ts::timestamp) AS ts, sum(v) FROM sbd GROUP BY 1 ORDER BY 1")
add("D", "sampleby_tstz_fill", "SELECT ts, sum(v) FROM sbtz SAMPLE BY 30m FILL(NULL) ORDER BY ts",
    pg="SELECT date_bin('30 minutes', ts, TIMESTAMPTZ '1970-01-01') AS ts, sum(v) FROM sbtz GROUP BY 1 ORDER BY 1")

# -0.0 and casts
add("D", "minus_zero_mul", "SELECT 0.1::float8 * -0.0")
add("D", "minus_zero_bare", "SELECT -0.0::float8")
add("D", "minus_zero_sum", "SELECT sum(x) FROM (VALUES (-0.0::float8),(0.0::float8)) v(x)")

def main():
    pg = psycopg.connect(f"host=127.0.0.1 port={PGP} user=miguel dbname=postgres", autocommit=True)
    es = psycopg.connect(f"host=127.0.0.1 port={ESP} user=esuyo dbname=esuyo", autocommit=True)
    pgc, esc = pg.cursor(), es.cursor()
    pgc.execute("SET timezone='UTC'")
    for s in SETUP_S:
        execq(pgc, s); execq(esc, s)
    out = {"results": [], "mismatches": []}
    for fam, name, ps, esq, ordered in Q:
        p = execq(pgc, ps); e = execq(esc, esq)
        cls = "OK"
        if p["ok"] != e["ok"]:
            cls = "A"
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
    print("PROBE3B_DONE", json.dumps(counts), "queries=", len(Q), flush=True)

if __name__ == "__main__":
    main()
