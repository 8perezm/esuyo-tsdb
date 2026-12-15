import psycopg, sys
PORT = int(sys.argv[1]) if len(sys.argv)>1 else 19710
c = psycopg.connect(host="127.0.0.1", port=PORT, dbname="esuyo", user="esuyo", autocommit=True)
cur = c.cursor()
def q(sql):
    try:
        cur.execute(sql)
        if cur.description:
            return cur.fetchall()
        return None
    except Exception as e:
        return f"ERR {getattr(e,'sqlstate',None)} {e}"
def show(label, v):
    print(label, "=>", v, flush=True)

# 1. GROUP BY order: non-bucket key first
q("DROP TABLE IF EXISTS t")
q("DROP MATERIALIZED VIEW IF EXISTS mv")
show("create t", q("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)"))
q("INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5), ('2026-12-11 10:45:00','BBB',7)")
Q = "SELECT sym, date_trunc('hour', ts) AS bucket, SUM(qty), COUNT(*) FROM t GROUP BY sym, date_trunc('hour', ts)"
show("create mv", q(f"CREATE MATERIALIZED VIEW mv AS {Q}"))
show("live before", q(Q+" ORDER BY 1,2"))
show("mv before", q("SELECT * FROM mv ORDER BY 1,2"))
q("INSERT INTO t VALUES ('2026-12-11 11:15:00','AAA',9), ('2026-12-11 10:20:00','AAA',3)")
show("refresh", q("REFRESH MATERIALIZED VIEW mv"))
show("live after", q(Q+" ORDER BY 1,2"))
show("mv after", q("SELECT * FROM mv ORDER BY 1,2"))

# 2. NULL timestamp bucket in SAMPLE BY
q("DROP TABLE IF EXISTS t2"); q("DROP MATERIALIZED VIEW IF EXISTS mv2")
q("CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL, qty LONG)")
q("INSERT INTO t2 VALUES ('2026-12-11 10:15:00','AAA',5), (NULL,'AAA',10)")
Q2 = "SELECT ts, sym, SUM(qty), COUNT(*) FROM t2 SAMPLE BY 1h"
show("create mv2", q(f"CREATE MATERIALIZED VIEW mv2 AS {Q2}"))
show("mv2 before", q("SELECT * FROM mv2 ORDER BY 1,2"))
q("INSERT INTO t2 VALUES (NULL,'AAA',20)")
show("refresh2", q("REFRESH MATERIALIZED VIEW mv2"))
show("live2 after", q(Q2+" ORDER BY 1,2"))
show("mv2 after", q("SELECT * FROM mv2 ORDER BY 1,2"))

# 3. Drop matview with dependent matview
q("DROP TABLE IF EXISTS base"); q("DROP MATERIALIZED VIEW IF EXISTS parent"); q("DROP MATERIALIZED VIEW IF EXISTS child")
q("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, qty LONG)")
q("INSERT INTO base VALUES ('2026-12-11 10:15:00','AAA',5)")
show("create parent", q("CREATE MATERIALIZED VIEW parent AS SELECT ts, SUM(qty) FROM base SAMPLE BY 1h"))
show("create child", q("CREATE MATERIALIZED VIEW child AS SELECT ts, SUM(sum) FROM parent SAMPLE BY 1h"))
show("drop parent no cascade", q("DROP MATERIALIZED VIEW parent"))
show("select child", q("SELECT * FROM child"))
show("drop parent cascade", q("DROP MATERIALIZED VIEW parent CASCADE"))
show("child exists pg_matviews", q("SELECT matviewname FROM pg_matviews ORDER BY 1"))
show("refresh child", q("REFRESH MATERIALIZED VIEW child"))

# 4. Views over matviews / matviews over views
q("DROP VIEW IF EXISTS v")
q("DROP MATERIALIZED VIEW IF EXISTS mv_over_v")
q("DROP MATERIALIZED VIEW IF EXISTS mv3")
q("CREATE MATERIALIZED VIEW mv3 AS SELECT ts, sym, SUM(qty) s FROM base SAMPLE BY 1h")
show("create view over mv", q("CREATE VIEW v AS SELECT * FROM mv3"))
show("select view", q("SELECT * FROM v"))
show("create mv over view", q("CREATE MATERIALIZED VIEW mv_over_v AS SELECT * FROM v"))
show("select mv_over_v", q("SELECT * FROM mv_over_v"))
show("drop base cascade deps", q("DROP TABLE base CASCADE"))
show("remaining matviews", q("SELECT matviewname FROM pg_matviews ORDER BY 1"))
show("remaining views", q("SELECT table_name FROM information_schema.views ORDER BY 1"))
