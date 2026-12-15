#!/usr/bin/env python3
import sys
from datetime import datetime, timezone, timedelta, date, time
port = int(sys.argv[1]) if len(sys.argv)>1 else 19615
import sqlalchemy
print("sqlalchemy", sqlalchemy.__version__)
from sqlalchemy import create_engine, text
eng = create_engine(f"postgresql+psycopg://esuyo:change-me@127.0.0.1:{port}/esuyo")
tests = [
 ("aware bare", "SELECT :p", {"p": datetime(2024,1,15,12,tzinfo=timezone(timedelta(hours=5,minutes=30)))}),
 ("aware cast", "SELECT :p::timestamptz", {"p": datetime(2024,1,15,12,tzinfo=timezone(timedelta(hours=5,minutes=30)))}),
 ("naive cast tstz", "SELECT :p::timestamptz", {"p": datetime(2024,1,15,12)}),
 ("tstz expr", "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'", {}),
 ("time expr", "SELECT TIME '06:30:15'", {}),
 ("date expr", "SELECT DATE '2024-01-15'", {}),
 ("interval expr", "SELECT interval '1 day 12:00:00'", {}),
 ("timetz expr", "SELECT TIMETZ '06:30:15+05:30'", {}),
 ("timedelta param", "SELECT :p", {"p": timedelta(days=1)}),
 ("time param", "SELECT :p", {"p": time(6,30)}),
 ("date param", "SELECT :p", {"p": date(2024,1,15)}),
 ("array_agg tz", "SELECT array_agg(tz) FROM ac", {}),
 ("array_agg d", "SELECT array_agg(d) FROM ac", {}),
 ("json_agg tz", "SELECT json_agg(tz) FROM ac", {}),
 ("gs tstz", "SELECT ts FROM generate_series(TIMESTAMPTZ '2024-03-10 05:00:00+00', TIMESTAMPTZ '2024-03-10 08:00:00+00', interval '1 hour') AS s(ts)", {}),
 ("to_regtype interval", "SELECT to_regtype('interval')", {}),
 ("set_config", "SELECT set_config('timezone','America/New_York',false)", {}),
]
try:
    with eng.connect() as c:
        print("SQLA sync connect OK")
        for label, sql, params in tests:
            try:
                r = c.execute(text(sql), params)
                rows = r.fetchall()
                try:
                    desc = [(col.name, col.type) for col in r.cursor_description]
                except Exception:
                    try:
                        desc = r.cursor.description
                    except Exception as e2:
                        desc = f"<{e2}> keys={list(r.keys()) if hasattr(r,'keys') else '?'}"
                print(f"SQLA {label} => {rows} desc={desc}")
            except Exception as e:
                print(f"SQLA {label} ERR {type(e).__name__}: {e}")
                c.rollback()
except Exception as e:
    print(f"SQLA sync connect ERR {type(e).__name__}: {e}")
eng.dispose()
print("sqlalchemy sync done")
