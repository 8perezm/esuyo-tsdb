#!/usr/bin/env python3
"""Independent adversarial probes: esuyo-server vs PostgreSQL 18.7.
Compares typed values (NaN-aware, 1e-9 rel tol), SQLSTATE classes, type OIDs,
and raw wire text. Prints one line per probe + detail for every failure.
"""
import sys, math, socket, struct
from datetime import date, datetime
from decimal import Decimal
import psycopg

PG = "host=127.0.0.1 port=19451 dbname=postgres user=miguel"
ES = "host=127.0.0.1 port=19452 dbname=esuyo user=esuyo"
TOL = 1e-9

# ---------------- comparison helpers ----------------
def norm(v):
    if v is None: return ("null",)
    if isinstance(v, float):
        if math.isnan(v): return ("float", "nan")
        if math.isinf(v): return ("float", "inf" if v > 0 else "-inf")
        return ("float", v)
    if isinstance(v, Decimal): return ("dec", str(v.normalize()))
    if isinstance(v, datetime): return ("dt", v.isoformat())
    if isinstance(v, date): return ("date", v.isoformat())
    if isinstance(v, bool): return ("bool", v)
    if isinstance(v, int): return ("int", v)
    if isinstance(v, (list, tuple)): return ("arr", tuple(norm(x) for x in v))
    return ("str", str(v))

def eq(a, b):
    if a[0] != b[0]: return False
    if a[0] == "float":
        x, y = a[1], b[1]
        if isinstance(x, str) or isinstance(y, str): return x == y
        return abs(x - y) <= TOL * max(1.0, abs(x), abs(y))
    return a[1:] == b[1:]

def run(cur, sql):
    try:
        cur.execute(sql)
        if cur.description is None: return ("ok", [], [])
        rows = [tuple(r) for r in cur.fetchall()]
        oids = [d.type_code for d in cur.description]
        return ("ok", rows, oids)
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None), str(e).splitlines()[0][:160] if str(e) else type(e).__name__)

def compare(p, e, oids=False):
    if p[0] == "err" and e[0] == "err":
        pc, ec = (p[1] or "")[:2], (e[1] or "")[:2]
        return ("OK" if pc == ec else "ERR_DIFF", f"PG {p[1]}:{p[2]} | ES {e[1]}:{e[2]}")
    if p[0] != e[0]: return ("MISMATCH", f"PG {p} | ES {e}")
    pr, er = p[1], e[1]
    if len(pr) != len(er): return ("MISMATCH", f"rowcount {len(pr)} vs {len(er)}: PG={pr[:3]} ES={er[:3]}")
    for i, (a, b) in enumerate(zip(pr, er)):
        if len(a) != len(b): return ("MISMATCH", f"row{i} ncols {len(a)} vs {len(b)}")
        for j, (x, y) in enumerate(zip(a, b)):
            if not eq(norm(x), norm(y)): return ("MISMATCH", f"row{i} col{j}: PG={x!r} ES={y!r}")
    if oids and p[2] != e[2]: return ("OID_DIFF", f"PG oids={p[2]} ES oids={e[2]}")
    return ("OK", "")

# ---------------- raw wire text client ----------------
def raw_query(port, user, db, sql):
    s = socket.create_connection(("127.0.0.1", port), timeout=10)
    body = struct.pack("!I", 196608)
    for k, v in (("user", user), ("database", db)):
        body += k.encode() + b"\0" + v.encode() + b"\0"
    body += b"\0"
    s.sendall(struct.pack("!i", len(body) + 4) + body)
    def recvn(n):
        b = b""
        while len(b) < n:
            c = s.recv(n - len(b))
            if not c: raise ConnectionError("eof")
            b += c
        return b
    def msg():
        h = recvn(5); t = chr(h[0]); ln = struct.unpack("!i", h[1:5])[0]
        return t, recvn(ln - 4) if ln > 4 else b""
    while True:
        t, b = msg()
        if t == "R" and struct.unpack("!i", b[:4])[0] != 0: raise RuntimeError("auth")
        if t == "Z": break
    q = sql.encode() + b"\0"
    s.sendall(b"Q" + struct.pack("!i", len(q) + 4) + q)
    rows, err = [], None
    while True:
        t, b = msg()
        if t == "D":
            nf = struct.unpack("!h", b[:2])[0]; off = 2; row = []
            for _ in range(nf):
                ln = struct.unpack("!i", b[off:off+4])[0]; off += 4
                row.append(None if ln < 0 else b[off:off+ln].decode("utf8", "replace")); off += max(ln,0)
            rows.append(tuple(row))
        elif t == "E":
            f = {}; off = 0
            while off < len(b) and b[off] != 0:
                end = b.index(b"\0", off); f[chr(b[off])] = b[off+1:end].decode("utf8", "replace"); off = end+1
            err = f.get("C")
        elif t == "Z": break
    s.close()
    return rows, err

# ---------------- data ----------------
DDL = [
 "DROP TABLE IF EXISTS p",
 "CREATE TABLE p (id int, k int, i4 int, i8 bigint, f4 real, f8 double precision, n numeric(18,4), s text, b bool, d date, ts timestamp)",
]
ROWS = [
 (1,1,5,100,0.1,0.1,1.2500,'abc',True,'2024-01-31','2024-01-31 12:00:00'),
 (2,1,None,-1,-0.0,'Infinity',-2.5000,'CAFé ☃',False,'2024-02-29','2024-02-29 00:00:00'),
 (3,1,7,9223372036854775807,1.5,'-Infinity',0.0000,'日本',True,'2023-02-28','2023-02-28 06:00:00'),
 (4,2,-1,1,10.0,1e10,Decimal('99999999999999.9999'),'%_',True,'2000-02-29','2000-02-29 01:00:00'),
 (5,2,None,None,None,0.1,12345.6789,'',False,'1970-01-01','1970-01-01 00:00:00'),
 (6,2,42,42,2.25,0.2,0.1000,'a b c',True,'2024-03-01','2024-03-01 23:00:00'),
 (7,3,0,0,-1.0,-1.0,-1.0000,'xyz',False,'2024-12-31','2024-12-31 12:00:00'),
 (8,3,1,1,1e10,10000000000.0,5.0000,'AAA',True,'2024-02-01','2024-02-01 00:00:00'),
]

def lit(v):
    if v is None: return "NULL"
    if isinstance(v, str): return "'" + v.replace("'", "''") + "'"
    if isinstance(v, bool): return "TRUE" if v else "FALSE"
    if isinstance(v, Decimal): return "'" + str(v) + "'"
    if isinstance(v, float):
        if math.isinf(v): return "'Infinity'::float8" if v > 0 else "'-Infinity'::float8"
        return repr(v)
    return str(v)

def inserts():
    out = []
    for r in ROWS:
        out.append("INSERT INTO p VALUES (" + ",".join(lit(v) for v in r) + ")")
    return out

# ---------------- probes: (category, name, es_sql, pg_sql_or_None, oids) ----------------
P = []
def add(cat, name, sql, pg=None, oids=False): P.append((cat, name, sql, pg, oids))

# H1 LIKE / ILIKE wildcards + escapes
for sql in [
 "SELECT '%_' LIKE '%'", "SELECT 'abc%' LIKE '%'", "SELECT '%abc' LIKE '%'",
 "SELECT '%%%' LIKE '%%'", "SELECT 'abc' LIKE '%b%'", "SELECT 'abc' LIKE '_b_'",
 "SELECT '%' LIKE '\\%' ESCAPE '\\'", "SELECT 'a%c' LIKE 'a\\%c' ESCAPE '\\'",
 "SELECT '%_' ILIKE '%'", "SELECT 'AAA%' ILIKE '%a%'", "SELECT 'a_c' LIKE 'a\\_c' ESCAPE '\\'",
 "SELECT 'a]bc' LIKE 'a[!x]%'",
]: add("H1_like", sql, sql)
# H2 age month ends / leap
for sql in [
 "SELECT age(timestamp '2024-03-01', timestamp '2024-01-31')::text",
 "SELECT age(timestamp '2024-01-01', timestamp '2023-06-15')::text",
 "SELECT age(timestamp '2024-03-01', timestamp '2024-02-29')::text",
 "SELECT age(timestamp '2024-02-29', timestamp '2023-02-28')::text",
 "SELECT age(timestamp '2024-04-30', timestamp '2024-03-31')::text",
 "SELECT age(timestamp '2023-03-01', timestamp '2023-02-28')::text",
 "SELECT age(timestamp '2000-03-01', timestamp '2000-02-29')::text",
 "SELECT age(timestamp '2024-01-31', timestamp '2024-01-30')::text",
]: add("H2_age", sql, sql)
# H3 variance/stddev with Inf/NaN/huge
for agg in ["stddev_samp", "stddev_pop", "var_samp", "var_pop"]:
    add("H3_var", agg+" inf", f"SELECT {agg}(x) FROM (VALUES ('Infinity'::float8),(1e10),(0.1)) v(x)")
    add("H3_var", agg+" nan", f"SELECT {agg}(x) FROM (VALUES ('NaN'::float8),(1.0),(2.0)) v(x)")
    add("H3_var", agg+" huge", f"SELECT {agg}(x) FROM (VALUES (1e308::float8),(-1e308::float8),(0.1)) v(x)")
# H4 windows with Inf/NaN removal (frame exit) + mavg
add("H4_window", "suffix avg nan", "SELECT x, avg(x) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM (VALUES (1,0.1),(2,'Infinity'::float8),(3,'-Infinity'::float8),(4,0.2),(5,0.3)) v(i,x) ORDER BY i")
add("H4_window", "sliding avg inf exit", "SELECT x, avg(x) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM (VALUES (1,1.0),(2,'Infinity'::float8),(3,0.1),(4,0.2),(5,0.3)) v(i,x) ORDER BY i")
add("H4_window", "mavg nan", "SELECT id, mavg(f8,2) OVER w FROM p WINDOW w AS (ORDER BY id) ORDER BY id",
    "SELECT id, avg(f8) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p ORDER BY id")
# H5 array || nested / NULL / dims error
for sql in [
 "SELECT ARRAY[1,2] || ARRAY[3]", "SELECT ARRAY[1] || 9", "SELECT 9 || ARRAY[1]",
 "SELECT ARRAY[1,NULL] || ARRAY[NULL,2]", "SELECT ARRAY[[1,2],[3,4]] || ARRAY[[5,6]]",
 "SELECT ARRAY[[1,2],[3,4]] || ARRAY[5,6]",
 "SELECT cardinality(ARRAY[[1,2],[3,4]])", "SELECT array_length(ARRAY[[1,2],[3,4]],1)",
]: add("H5_array", sql, sql)
# H7 computed NaN genuine
for sql in [
 "SELECT 'Infinity'::float8 + '-Infinity'::float8",
 "SELECT 'Infinity'::float8 * 0.0",
 "SELECT avg(x) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)",
 "SELECT sum(x) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)",
 "SELECT 'NaN'::float8 = 'NaN'::float8",
 "SELECT sign('NaN'::float8)",
]: add("H7_nan", sql, sql)
# M1/M2/L4 float error codes
for sql in [
 "SELECT 1.0::double precision / 0", "SELECT 1.0::double precision % 0",
 "SELECT 'NaN'::float8 / 0.0", "SELECT 1.0::float8 / 0.0",
 "SELECT sqrt(-1.0::float8)", "SELECT ln(-1.0::float8)", "SELECT log10(-1.0::float8)",
 "SELECT power(-1.0::float8, 0.5)", "SELECT 1.0::float8 / -0.0",
 "SELECT 'Infinity'::float8::int", "SELECT 'NaN'::float8::int",
]: add("M12_float_err", sql, sql)
# M4/M5 GROUPS / EXCLUDE
for sql in [
 "SELECT id, sum(k) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p ORDER BY id",
 "SELECT id, sum(k) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM p ORDER BY id",
 "SELECT id, sum(k) OVER (ORDER BY id GROUPS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM p ORDER BY id",
 "SELECT id, sum(k) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS) FROM p ORDER BY id",
 "SELECT id, avg(f8) OVER (PARTITION BY b ORDER BY ts, id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p ORDER BY id",
 "SELECT id, avg(f8) OVER w FROM p WINDOW w AS (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) ORDER BY id",
]: add("M45_groups", sql, sql)
# M6 TVF alias
for sql in [
 "SELECT g FROM generate_series(1,3) g",
 "SELECT p.id, g FROM p, generate_series(1,2) g ORDER BY p.id, g",
 "SELECT g.v FROM generate_series(1,3) AS g(v)",
]: add("M6_tvf", sql, sql)
# M7 jsonb operators
for sql in [
 "SELECT '{\"a\":1,\"b\":2}'::jsonb ? 'a'",
 "SELECT '{\"a\":1,\"b\":2}'::jsonb ?| array['a','z']",
 "SELECT '{\"a\":1,\"b\":2}'::jsonb ?& array['a','b']",
 "SELECT '{\"a\":1}'::jsonb <@ '{\"a\":1,\"b\":2}'::jsonb",
 "SELECT '{\"a\":{\"b\":3}}'::jsonb #> array['a','b']",
 "SELECT '{\"a\":{\"b\":3}}'::jsonb #>> array['a','b']",
]: add("M7_jsonb", sql, sql)
# M8 to_char specials
for sql in [
 "SELECT to_char('Infinity'::float8, '999.99')",
 "SELECT to_char('-Infinity'::float8, '999.99')",
 "SELECT to_char('NaN'::float8, '999.99')",
 "SELECT to_char(123.456::float8, 'FM999.99')",
]: add("M8_tochar", sql, sql)
# M9 initcap
for sql in [
 "SELECT initcap('hello world')", "SELECT initcap('CAFÉ ☃')", "SELECT initcap('a-b_c.d')",
]: add("M9_initcap", sql, sql)
# L1 round/trunc overloads, types (oids)
for sql in [
 "SELECT round(2.5::numeric, 2)", "SELECT trunc(2.75::numeric, 1)",
 "SELECT round(2.75::float8)", "SELECT trunc(2.75::float8)",
 "SELECT round(2.75::real, 2)",
 "SELECT ceil(5), floor(5), sign(5)",
 "SELECT ceil(i4) FROM p ORDER BY id LIMIT 1",
 "SELECT sign(i4) FROM p ORDER BY id LIMIT 1",
 "SELECT abs(-32768::int2)",
]: add("L1_round", sql, sql, oids=True)
# L3 least/greatest numeric scale; coalesce typing
for sql in [
 "SELECT least(0.0000::numeric(18,4), 1)::text",
 "SELECT greatest(1, 2.5000::numeric(18,4))::text",
 "SELECT coalesce(f4, 0.1) FROM p ORDER BY id",
 "SELECT coalesce(n, 0) FROM p ORDER BY id",
]: add("L3_types", sql, sql)
# extension finance: SAMPLE BY + FILL(NULL), LATEST ON, ASOF JOIN
add("EXT_sampleby", "sample hour fill null",
    "SELECT ts_bucket, avg(f8) FROM (SELECT date_bin('1 hour', ts, timestamp '1970-01-01') AS ts_bucket, f8 FROM p) g GROUP BY ts_bucket ORDER BY ts_bucket")
add("EXT_latest", "latest on",
    "SELECT DISTINCT ON (k) id, k, f8 FROM p ORDER BY k, ts DESC, id DESC",
    "SELECT id, k, f8 FROM p ORDER BY k, ts DESC, id DESC")
# decimal arithmetic / NULL handling
for sql in [
 "SELECT sum(n * n) FROM p", "SELECT avg(n) FROM p", "SELECT sum(n) FILTER (WHERE b) FROM p",
 "SELECT count(*), count(f8), count(DISTINCT k) FROM p",
 "SELECT k, sum(n), avg(f8), min(i4), max(i8) FROM p GROUP BY k ORDER BY k",
]: add("FIN_decimal", sql, sql)

# ---------------- main ----------------
def main():
    pgc = psycopg.connect(PG, autocommit=True); pgc.execute("SET timezone='UTC'")
    esc = psycopg.connect(ES, autocommit=True)
    pgcur, escur = pgc.cursor(), esc.cursor()
    for sql in DDL + inserts():
        run(pgcur, sql); run(escur, sql)
    results = []
    for cat, name, sql, pgsql, oids in P:
        p = run(pgcur, pgsql or sql)
        e = run(escur, sql)
        st, det = compare(p, e, oids)
        results.append((st, cat, name, det, sql))
        print(f"{st:9s} | {cat:14s} | {name[:60]}")
        if st != "OK": print("      ", det.replace("\n", " / ")[:300])
    # raw text probes
    raws = [
      "SELECT -0.0::float8", "SELECT 1e20::float8", "SELECT 1.734723475976807e-18::float8",
      "SELECT 9.223372036854776e+18::float8", "SELECT 0.1::real::float8",
      "SELECT abs(f8) * -0.0 FROM p ORDER BY id", "SELECT round(2.75::float8)",
      "SELECT 100000000000000000000.0::float8",
    ]
    print("\n--- RAW TEXT (exact wire) ---")
    for sql in raws:
        pr, pe = raw_query(19451, "miguel", "postgres", sql)
        er, ee = raw_query(19452, "esuyo", "esuyo", sql)
        ok = (pr == er and pe == ee)
        print(f"{'OK' if ok else 'RAW_DIFF':9s} | {sql[:60]}")
        if not ok: print("       PG", pr, pe, "ES", er, ee)
    # error precedence determinism (200x)
    print("\n--- ERROR PRECEDENCE (200x) ---")
    run(pgcur, "DROP TABLE IF EXISTS big")
    run(pgcur, "CREATE TABLE big AS SELECT i AS id FROM generate_series(1,20000) i")
    run(escur, "DROP TABLE IF EXISTS big")
    run(escur, "CREATE TABLE big AS SELECT i AS id FROM generate_series(1,20000) i")
    for label, sql in [
      ("div_vs_sqrt", "SELECT CASE WHEN id%2=0 THEN sqrt(-1.0::float8) ELSE 1.0::float8/0 END FROM big"),
      ("two_int_errors", "SELECT CASE WHEN id%3=0 THEN 1/0 ELSE 1.0::float8/0 END FROM big"),
    ]:
        def states(cur):
            ss = []
            for _ in range(200):
                r = run(cur, sql); ss.append(r[1] if r[0] == "err" else "OK")
            return ss
        ps, es = states(pgcur), states(escur)
        pu, eu = sorted(set(ps)), sorted(set(es))
        print(f"{'OK' if pu==eu else 'ERRPREC_DIFF':9s} | {label}: PG={pu} ES={eu}")
    pgc.close(); esc.close()
    from collections import Counter
    print("\n=== TOTALS ===", dict(Counter(r[0] for r in results)))

if __name__ == "__main__":
    main()
