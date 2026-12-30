#!/usr/bin/env python3
"""Manual tz-semantics probe (scratch tool for the acceptance run)."""
import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_acceptance as R  # noqa: E402

_bench = Path.home() / "bench" / "fa"
s = R.Server(str(_bench / "bin" / "esuyo-server"),
             str(_bench / "data" / "small"), 19810)
s.start()
QUERIES = [
    "SELECT TIMESTAMP '2026-03-06 09:30:00' AT TIME ZONE 'America/New_York'",
    "SELECT TIMESTAMP '2026-03-09 09:30:00' AT TIME ZONE 'America/New_York'",
    "SELECT extract(hour from (TIMESTAMP '2026-03-09 09:30:00' "
    "AT TIME ZONE 'America/New_York'))",
    "SELECT extract(hour from ts) AS h, count(*) FROM trades "
    "GROUP BY h ORDER BY h",
    "SELECT extract(hour from (ts AT TIME ZONE 'America/New_York')) AS h, "
    "count(*) FROM trades GROUP BY h ORDER BY h",
    "SELECT (ts AT TIME ZONE 'America/New_York') AS local_ts, count(*) "
    "FROM trades GROUP BY local_ts ORDER BY local_ts LIMIT 3",
    "SELECT count(*) FROM trades WHERE extract(hour from "
    "(ts AT TIME ZONE 'America/New_York')) BETWEEN 9 AND 16",
]
try:
    c = psycopg.connect(s.dsn, autocommit=True)
    cur = c.cursor()
    for q in QUERIES:
        try:
            cur.execute(q)
            print(q[:80], "=>", cur.fetchall()[:12])
        except Exception as e:  # noqa: BLE001
            print("ERR", q[:80], "=>", str(e)[:300])
finally:
    s.stop()
