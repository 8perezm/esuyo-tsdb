"""Print exact PG vs esuyo results for the curated findings in the report doc.

    export PYTHONPATH="$HOME/bench/pyclient:$PWD"
    python -m review_pgoracle.verify_findings
"""

from __future__ import annotations

import psycopg

from .harness import dsn_es, dsn_pg

# (id, SQL) -- see docs/review-pgoracle.md section 3.
REPROS = [
    ("A-nan-value", "SELECT 'NaN'::double precision"),
    ("A-nan-eq", "SELECT 'NaN'::double precision = 'NaN'::double precision"),
    ("A-nan-add", "SELECT 1.0 + 'NaN'::double precision"),
    ("A-nan-count", "SELECT count(x) FROM (VALUES ('NaN'::double precision),(1.0)) v(x)"),
    ("A-nan-max", "SELECT max(x) FROM (VALUES ('NaN'::double precision),"
                  "('Infinity'::double precision)) v(x)"),
    ("A-nan-sum", "SELECT sum(x) FROM (VALUES ('NaN'::double precision),(1.0)) v(x)"),
    ("A-num-div", "SELECT 1::numeric/3"),
    ("A-num-div-scale", "SELECT 12345.6789::numeric(18,4)/3"),
    ("A-negzero-cast", "SELECT (-0.0)::double precision::text"),
    ("A-ts-cast", "SELECT TIMESTAMP '2024-01-02 03:04:05'::text"),
    ("B-tochar-num", "SELECT to_char(123.45::numeric, 'FM999.99')"),
    ("B-sum-distinct", "SELECT sum(DISTINCT x) FROM (VALUES (1::int),(2::int),(2::int)) v(x)"),
    ("B-all-array", "SELECT 3 > ALL(ARRAY[1,2,3])"),
    ("B-recursive", "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL "
                    "SELECT x+1 FROM c WHERE x<4) SELECT * FROM c ORDER BY 1"),
    ("B-badcast-state", "SELECT 'abc'::int"),
    ("B-round-field", "SELECT round(99999999999999.9999::numeric(18,4), 2)"),
    ("B-date-interval", "SELECT DATE '2262-04-11' + INTERVAL '1 day'"),
    ("C-overflow-add", "SELECT 2147483647::int + 1"),
    ("C-overflow-mul", "SELECT 2147483647::int * 2"),
    ("D-extract-type", "SELECT extract(year from TIMESTAMP '2024-01-02')"),
    ("D-stddev-type", "SELECT stddev(x) FROM (VALUES (1::int),(2::int),(3::int)) v(x)"),
    ("KNOWN-lateral", "SELECT a.x, z.y FROM (VALUES (1),(2)) a(x), "
                      "LATERAL (SELECT a.x*10 y) z ORDER BY a.x"),
    ("KNOWN-forupdate", "SELECT 1 FOR UPDATE"),
]


def run(dsn: str, sql: str) -> str:
    with psycopg.connect(dsn, autocommit=True) as conn:
        cur = conn.cursor()
        try:
            cur.execute(sql)
            rows = [tuple(r) for r in cur.fetchall()] if cur.description else []
            oids = [d.type_code for d in cur.description] if cur.description else []
            return f"OK {rows} oids={oids}"
        except Exception as e:  # noqa: BLE001
            return f"ERROR {getattr(e, 'sqlstate', None)}: {str(e).splitlines()[0]}"


def main() -> int:
    for name, sql in REPROS:
        print(f"### {name} | {sql}")
        print("   PG:", run(dsn_pg(19700), sql))
        print("   ES:", run(dsn_es(19710), sql))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
