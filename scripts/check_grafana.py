"""Grafana PostgreSQL data-source query shapes (macros expanded).

Exercises the SQL that Grafana's Postgres datasource sends after macro
substitution: $__timeFilter / $__timeFrom / $__timeTo, $__unixEpochFilter,
$__timeGroup (floor(extract(epoch ...)), the interval-epoch variant and
date_trunc), interval arithmetic, and the table/column browser queries
(information_schema.* and pg_catalog.*).

Usage: python3 scripts/check_grafana.py [port]   (default 15432)
Exits non-zero on the first failed check.
"""
import sys
import psycopg

fail = 0


def ck(name, cond, detail=""):
    global fail
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        fail += 1


def q(cur, name, sql, expect=None):
    try:
        cur.execute(sql)
        rows = cur.fetchall() if cur.description else []
        ck(name, expect is None or rows == expect, f"rows={rows}")
        return rows
    except Exception as e:
        ck(name, False, f"{type(e).__name__}: {e} sqlstate={getattr(e, 'sqlstate', None)} sql={sql[:90]}")
        return []


port = sys.argv[1] if len(sys.argv) > 1 else "15432"
conn = psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo password=x", autocommit=True)
cur = conn.cursor()
q(cur, "seed drop", "DROP TABLE IF EXISTS m")
q(cur, "seed create", "CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
q(cur, "seed insert", "INSERT INTO m VALUES "
     "('2026-12-11 10:00:00','AAPL',191.5),('2026-12-11 10:00:30','AAPL',192.0),"
     "('2026-12-11 10:01:00','MSFT',402.25),('2026-12-11 10:02:00','AAPL',193.0)")

# $__timeFilter expanded (Grafana postgres): col BETWEEN 'from' AND 'to'
q(cur, "timeFilter", "SELECT count(*) FROM m WHERE ts BETWEEN "
     "'2026-12-11T10:00:00.000Z' AND '2026-12-11T10:01:00.000Z'", [(3,)])
# $__timeFrom / $__timeTo
q(cur, "timeFrom", "SELECT count(*) FROM m WHERE ts >= '2026-12-11T10:01:00.000Z'", [(2,)])
q(cur, "timeTo", "SELECT count(*) FROM m WHERE ts <= '2026-12-11T10:01:00.000Z'", [(3,)])
# $__unixEpochFilter: extract epoch comparisons / to_timestamp(epoch)
q(cur, "unixEpochFilter extract", "SELECT count(*) FROM m WHERE extract(epoch from ts) >= 1796983200", [(4,)])
# to_timestamp(1796983260) = 2026-12-11 10:01:00Z, so 2 rows qualify
q(cur, "unixEpochFilter to_timestamp", "SELECT count(*) FROM m WHERE ts >= to_timestamp(1796983260)", [(2,)])
# $__timeGroup(ts,'1m') expanded variants
q(cur, "timeGroup floor60", "SELECT floor(extract(epoch from ts)/60)*60 AS time, avg(px) FROM m "
     "WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T10:03:00Z' GROUP BY 1 ORDER BY 1")
q(cur, "timeGroup interval-epoch", "SELECT floor(extract(epoch from ts)/"
     "extract(epoch from interval '60 seconds'))*extract(epoch from interval '60 seconds') "
     "AS time, avg(px) FROM m GROUP BY 1 ORDER BY 1")
q(cur, "date_trunc minute", "SELECT date_trunc('minute', ts) AS time, avg(px) FROM m GROUP BY 1 ORDER BY 1")
# $__interval substitution inside interval literals
q(cur, "interval literal arith", "SELECT count(*) FROM m WHERE ts >= now() - interval '1 day'")
q(cur, "interval cast", "SELECT ts + interval '1 hour' FROM m LIMIT 1")
# Grafana table/column browser (information_schema + pg_catalog)
q(cur, "is.tables", "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1")
q(cur, "is.columns", "SELECT column_name, data_type FROM information_schema.columns "
     "WHERE table_name = 'm' ORDER BY ordinal_position")
q(cur, "is.schemata", "SELECT schema_name FROM information_schema.schemata ORDER BY 1")
q(cur, "pg_tables", "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1")
q(cur, "pg_attribute cols", "SELECT attname FROM pg_attribute WHERE attrelid = 'm'::regclass "
     "AND attnum > 0 ORDER BY attnum")
q(cur, "pg_class relname", "SELECT relname FROM pg_class WHERE relkind = 'r' ORDER BY 1")
# $__timeGroup with numeric $interval_ms division
q(cur, "timeGroup ms numeric", "SELECT floor(extract(epoch from ts)*1000/60000)*60000 AS time_ms, "
     "count(*) FROM m GROUP BY 1 ORDER BY 1")
conn.close()
print("FAILURES=", fail)
sys.exit(1 if fail else 0)
