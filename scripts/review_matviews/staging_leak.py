#!/usr/bin/env python3
import sys, os, re
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
s = Server("stageleak")
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
    meta = (s.dir/".matviews"/"mv.meta").read_text()
    print("meta:", meta.replace("\n"," | ")[:400], flush=True)
    m = re.search(r"physical=(\S+)", meta)
    phys = m.group(1) if m else None
    print("physical:", phys, flush=True)
    if phys:
        quoted = '"' + phys.replace('"','""') + '"'
        for sql in [
            f"SELECT * FROM {quoted}",
            f"INSERT INTO {quoted} VALUES ('2026-12-11 11:00:00','BBB',99)",
            f"SELECT * FROM mv ORDER BY 1,2",
            f"UPDATE {quoted} SET qty = 100",
            f"DELETE FROM {quoted}",
            f"DROP TABLE {quoted}",
            f"TRUNCATE {quoted}",
        ]:
            ok, r = try_sql(c, sql)
            print("SQL:", sql[:100], "=>", ok, r if ok else (getattr(r,'sqlstate',None), str(r).splitlines()[0]), flush=True)
        print("after attempts mv:", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
    print("catalog staging rows:", try_sql(c, f"SELECT relname, relkind FROM pg_class WHERE relname LIKE '__mvstage%'"), flush=True)
    print("info schema staging:", try_sql(c, f"SELECT table_name, table_type FROM information_schema.tables WHERE table_name LIKE '__mvstage%'"), flush=True)
    # drop matview should drop physical; leftover?
    print("drop mv:", try_sql(c, "DROP MATERIALIZED VIEW mv"), flush=True)
    print("pg_class after drop:", try_sql(c, "SELECT relname, relkind FROM pg_class WHERE relname LIKE '%__mvstage%' OR relname='mv'"), flush=True)
    print("files after drop:", [str(p.relative_to(s.dir)) for p in s.dir.rglob("*__mvstage*")], flush=True)
finally:
    s.stop()
