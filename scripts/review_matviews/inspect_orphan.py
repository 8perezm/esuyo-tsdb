#!/usr/bin/env python3
import sys, os, pathlib
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, WORK
d = WORK / "orph5"
print("exists", d.exists(), flush=True)
for p in sorted(d.rglob("*")):
    print(" ", p.relative_to(d), "dir" if p.is_dir() else p.stat().st_size, flush=True)
s = Server("insp", data_dir=d, fresh=False)
try:
    c = s.conn()
    for sql in [
        "SELECT relname, relkind FROM pg_class WHERE relname LIKE '__mvstage%'",
        "SELECT table_name FROM information_schema.tables WHERE table_name LIKE '__mvstage%'",
        "SELECT COUNT(*) FROM __mvstage_src_1506373_0",
        "SELECT matviewname, ispopulated FROM pg_matviews",
        "SELECT * FROM t LIMIT 1",
    ]:
        print("SQL", sql, "=>", try_sql(c, sql), flush=True)
finally:
    s.stop()
