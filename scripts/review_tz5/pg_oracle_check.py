#!/usr/bin/env python3
"""Print PostgreSQL 18 ground truth for the behaviours under review."""
import sys
sys.path.insert(0, "/home/agent/bench/pyclient")
import psycopg
c = psycopg.connect("host=127.0.0.1 port=19750 dbname=postgres user=agent", autocommit=True)
cur = c.cursor()
Q = [
 "select extract(julian from timestamp '1970-01-01 00:00:00')",
 "select extract(julian from timestamp '2000-01-01 00:00:00')",
 "select extract(julian from timestamptz '1970-01-01 00:00:00+00')",
 "select to_char(timestamp '1970-01-01 00:00:00','J')",
 "select extract(decade from timestamp '0001-01-01 BC')",
 "select extract(decade from timestamp '0009-01-01 BC')",
 "select extract(decade from timestamp '0044-06-15 12:00:00 BC')",
 "select extract(century from timestamp '0001-01-01 BC')",
 "select extract(century from timestamp '0100-01-01 BC')",
 "select extract(millennium from timestamp '0001-01-01 BC')",
 "select extract(year from timestamp '0044-06-15 BC')",
 "select extract(isoyear from timestamp '0001-01-01 BC')",
 "select extract(year from date '0001-01-01 BC')",
 "select (-interval '1 day')::text",
 "select (-interval '1 month')::text",
 "select (interval '-1 year -2 mons')::text",
 "select (interval '-1.5 days')::text",
 "select (interval '1 day ago')::text",
 "select justify_days(interval '-45 days')::text",
 "select to_char(date '2024-06-15','TZ OF')",
 "select to_char(timestamp '2024-06-15','TZ OF')",
 "set timezone='America/New_York'; select to_char(date '2024-06-15','TZ OF')",
 "set timezone='America/New_York'; select (timestamp '2024-11-03 01:30:00' at time zone 'America/New_York')::text",
 "set timezone='UTC'; select (timestamp '2024-11-03 01:30:00' at time zone 'America/New_York')::text",
 "set timezone='UTC'; select (timestamp '2024-03-10 02:30:00' at time zone 'America/New_York')::text",
 "set timezone='UTC'; select (timestamptz '2024-01-01 00:00:00 UTC+3')::text",
 "set timezone='UTC'; select (timestamptz '2024-01-01 00:00:00 +05:30')::text",
 "set timezone='UTC'; select (timestamptz '2024-01-01 00:00:00 America/New_York')::text",
 "set timezone='UTC+3'; show timezone",
 "set timezone='<+05>-05'; show timezone",
 "set timezone='+05'; show timezone",
 "set timezone='05:30'; show timezone",
 "set timezone='-0500'; show timezone",
 "set timezone='EST5EDT,M3.2.0,M11.1.0'; show timezone",
 "select to_char(timestamp '2024-06-15 13:30:45.123456','YYYY-MM-DD HH24:MI:SS.MS US FF3 SSSS')",
 "select to_char(timestamp '2024-06-15','Y3 Y4 Y,YYY Y5')",
 "select to_char(timestamp '2024-06-15','DDTH DDTh DDtH MMST')",
 "select to_char(interval '1 year 2 mons 3 days 04:05:06.789','YYYY-MM-DD HH24:MI:SS.MS')",
 "select to_char(interval '1 year 2 mons 3 days 04:05:06.789','DDD WW RM J IYYY Q')",
 "select to_char(interval '-1 year','YYYY IYYY CC BC RM Q HH24 MS FF3')",
]
for q in Q:
    try:
        cur.execute(q)
        try: rows = cur.fetchall()
        except Exception: rows = []
        print("OK  ", q, "=>", rows)
    except Exception as e:
        print("ERR ", q, "=>", getattr(e, "sqlstate", None), str(e).splitlines()[0][:120])
c.close()
