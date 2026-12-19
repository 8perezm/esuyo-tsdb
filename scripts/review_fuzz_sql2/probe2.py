#!/usr/bin/env python3
"""Focused follow-up probes: extensions, EXCLUDE matrix, -0, binary arrays, DST."""
import math, json
import psycopg
import probe_all as A

PG = "host=127.0.0.1 port=19451 dbname=postgres user=miguel"
ES = "host=127.0.0.1 port=19452 dbname=esuyo user=esuyo"

def run(cur, sql, binary=False):
    try:
        cur.execute(sql)
        if cur.description is None: return ("ok", [], [])
        rows = [tuple(r) for r in cur.fetchall()]
        return ("ok", rows, [d.type_code for d in cur.description])
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None), str(e).splitlines()[0][:160] if str(e) else type(e).__name__)

def show(cat, name, p, e, oids=False):
    st, det = A.compare(p, e, oids)
    print(f"{st:10s} | {cat:12s} | {name[:55]}")
    if st != "OK": print("      ", det.replace("\n", " / ")[:320])
    return st

def main():
    pgc = psycopg.connect(PG, autocommit=True); pgc.execute("SET timezone='UTC'")
    esc = psycopg.connect(ES, autocommit=True)
    pc, ec = pgc.cursor(), esc.cursor()

    # rebuild p with clean data
    for sql in A.DDL + A.inserts():
        run(pc, sql); run(ec, sql)

    print("=== EXTENSIONS ===")
    ext = [
      ("latest", "SELECT s, ts, id, f8 FROM p LATEST ON ts PARTITION BY s ORDER BY s NULLS LAST",
       "SELECT DISTINCT ON (s) s, ts, id, f8 FROM p ORDER BY s NULLS LAST, ts DESC, id DESC"),
    ]
    for name, es, pg in ext:
        show("EXT", name, run(pc, pg), run(ec, es))
    # ASOF needs quote table q
    for c in (pc, ec):
        run(c, "DROP TABLE IF EXISTS q")
        run(c, "CREATE TABLE q (qid int, sym text, ts timestamp, px numeric(18,4))")
    qrows = [("a","2024-01-31 10:00:00",100.5),("a","2024-02-01 10:00:00",101.25),
             ("abc","2024-01-01 00:00:00",10.0),("%_","2024-01-01 00:00:00",5.0)]
    for i,(sym,ts,px) in enumerate(qrows,1):
        for c in (pc,ec):
            run(c, f"INSERT INTO q VALUES ({i},'{sym}','{ts}','{px}')")
    for name, es, pg in [
      ("asof", "SELECT t.id, t.s, qq.px FROM p ASOF JOIN q qq ON (t.s = qq.s) ORDER BY t.id",
       "SELECT t.id, t.s, qq.px FROM p LEFT JOIN LATERAL (SELECT px FROM q WHERE q.sym=t.s AND q.ts<=t.ts ORDER BY q.ts DESC, q.qid DESC LIMIT 1) qq ON true ORDER BY t.id"),
      ("asof_tol", "SELECT t.id, qq.px FROM p ASOF JOIN q qq ON (t.s = qq.s) TOLERANCE 2d ORDER BY t.id",
       "SELECT t.id, qq.px FROM p LEFT JOIN LATERAL (SELECT px FROM q WHERE q.sym=t.s AND q.ts<=t.ts AND q.ts>=t.ts-interval '2 days' ORDER BY q.ts DESC, q.qid DESC LIMIT 1) qq ON true ORDER BY t.id"),
      ("sampleby", "SELECT date_bin('1 day', ts, timestamp '1970-01-01') b, avg(f8) FROM p GROUP BY b ORDER BY b",
       "SELECT date_bin(interval '1 day', ts, timestamp '1970-01-01') b, avg(f8) FROM p GROUP BY b ORDER BY b"),
      ("window_join", "SELECT p.id, qq.px FROM p WINDOW JOIN q qq ON (p.s = qq.sym) RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING ORDER BY p.id", None),
    ]:
        pr = run(pc, pg) if pg else ("ok", [], [])
        er = run(ec, es)
        if pg is None:
            print(f"INFO       | EXT | {name}: esuyo={er[0]} {str(er[1] if er[0]=='ok' else er)[:200]}")
        else:
            show("EXT", name, pr, er)

    print("\n=== EXCLUDE MATRIX (table w with ties) ===")
    for c in (pc, ec):
        run(c, "DROP TABLE IF EXISTS w")
        run(c, "CREATE TABLE w (id int, ord int, val int)")
        for i,(o,v) in enumerate([(1,10),(1,20),(2,30),(3,40),(3,50),(4,60)],1):
            run(c, f"INSERT INTO w VALUES ({i},{o},{v})")
    units = ["ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
             "GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW",
             "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
             "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
             "ROWS UNBOUNDED PRECEDING"]
    exs = ["EXCLUDE TIES", "EXCLUDE CURRENT ROW", "EXCLUDE NO OTHERS", "EXCLUDE GROUP"]
    for u in units:
        for ex in exs:
            sql = f"SELECT id, sum(val) OVER (ORDER BY ord {u} {ex}) FROM w ORDER BY id"
            show("EXCLUDE", u[:18]+" "+ex, run(pc, sql), run(ec, sql))
    # named WINDOW
    for ex in ["EXCLUDE TIES", "EXCLUDE NO OTHERS"]:
        sql = f"SELECT id, sum(val) OVER w FROM w WINDOW w AS (ORDER BY ord GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW {ex}) ORDER BY id"
        show("EXCLUDE", "named "+ex, run(pc, sql), run(ec, sql))

    print("\n=== SIGN OF ZERO (raw text) ===")
    for sql in ["SELECT -0.0::float8", "SELECT 0.1::float8 * -0.0", "SELECT -1.0::float8 * 0.0",
                "SELECT abs(0.1::float8) * -0.0", "SELECT (-0.0)::float8 + 0.0",
                "SELECT -0.0::float8 * -1.0"]:
        pr, pe = A.raw_query(19451,"miguel","postgres",sql)
        er, ee = A.raw_query(19452,"esuyo","esuyo",sql)
        st = "OK" if (pr,pe)==(er,ee) else "RAW_DIFF"
        print(f"{st:10s} | ZERO | {sql[:48]}")
        if st!="OK": print("       PG",pr,pe," ES",er,ee)

    print("\n=== VARIANCE NaN/huge minimal ===")
    for sql in [
      "SELECT stddev_samp(x) FROM (VALUES ('NaN'::float8),(1.0::float8),(2.0::float8)) v(x)",
      "SELECT var_samp(x) FROM (VALUES ('NaN'::float8),(1.0::float8),(2.0::float8)) v(x)",
      "SELECT stddev_samp(x) FROM (VALUES (1e308::float8),(-1e308::float8),(0.1::float8)) v(x)",
      "SELECT sum(x) FROM (VALUES (1e308::float8),(1e308::float8)) v(x)",
    ]:
        show("VAR", sql[:50], run(pc,sql), run(ec,sql))

    print("\n=== BINARY ARRAYS (psycopg binary cursors) ===")
    bp = pgc.cursor(binary=True); be = esc.cursor(binary=True)
    arrs = [
      "SELECT ARRAY[1,2]::int2[], ARRAY[1,2]::int4[], ARRAY[1,2]::int8[]",
      "SELECT ARRAY[1.5,2.5]::float4[], ARRAY[1.5,2.5]::float8[]",
      "SELECT ARRAY[true,false], ARRAY['a','b'], ARRAY[1.25,2.5]::numeric[]",
      "SELECT ARRAY['2024-01-01'::date], ARRAY['12:30'::time]",
      "SELECT ARRAY['2024-01-01 12:00'::timestamp], ARRAY['2024-01-01 12:00+00'::timestamptz]",
      "SELECT ARRAY[interval '1 day'], ARRAY['11111111-1111-1111-1111-111111111111'::uuid]",
      "SELECT ARRAY[[1,2],[3,4]], ARRAY[1,NULL], ARRAY[1,2] || ARRAY[3]",
      "SELECT array_agg(id ORDER BY id) FROM p",
      "SELECT ARRAY[1,2]",
    ]
    for sql in arrs:
        show("BIN", sql[:55], run(bp,sql), run(be,sql))

    print("\n=== DST TIMESTAMP BUCKETING ===")
    for c in (pc, ec):
        for sql in ["DROP TABLE IF EXISTS dst", "CREATE TABLE dst (ts timestamptz, v numeric(18,4))"]:
            run(c, sql)
    dst_rows = ["2024-03-09 12:00:00+00|1.5","2024-03-10 06:00:00+00|2.5",
                "2024-03-10 07:30:00+00|3.5","2024-03-10 12:00:00+00|4.5",
                "2024-11-03 05:30:00+00|5.5","2024-11-03 06:30:00+00|6.5"]
    for r in dst_rows:
        ts,v = r.split("|")
        for c in (pc,ec):
            run(c, f"INSERT INTO dst VALUES ('{ts}','{v}')")
    for c in (pc, ec):
        try: c.execute("SET timezone='America/New_York'")
        except Exception as ex: print("SET TZ FAIL", str(ex)[:100])
    for name, es, pg in [
      ("date_bin_day",
       "SELECT date_bin('1 day', ts, timestamptz '1970-01-01 00:00+00') b, sum(v) FROM dst GROUP BY b ORDER BY b",
       "SELECT date_bin(interval '1 day', ts, timestamptz '1970-01-01 00:00+00') b, sum(v) FROM dst GROUP BY b ORDER BY b"),
      ("date_trunc_day",
       "SELECT date_trunc('day', ts) b, sum(v) FROM dst GROUP BY b ORDER BY b",
       "SELECT date_trunc('day', ts) b, sum(v) FROM dst GROUP BY b ORDER BY b"),
      ("sampleby_1d",
       "SELECT ts, sum(v) FROM dst SAMPLE BY 1d ORDER BY ts",
       "SELECT date_bin(interval '1 day', ts, timestamptz '1970-01-01 00:00+00') b, sum(v) FROM dst GROUP BY b ORDER BY b"),
    ]:
        show("DST", name, run(pc,pg), run(ec,es))

    pgc.close(); esc.close()

if __name__ == "__main__":
    main()
