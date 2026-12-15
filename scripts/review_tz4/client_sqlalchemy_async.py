#!/usr/bin/env python3
import sys, asyncio
from datetime import datetime, timezone, timedelta, date, time
port = int(sys.argv[1]) if len(sys.argv)>1 else 19615
async def main():
    import sqlalchemy
    print("sqlalchemy async", sqlalchemy.__version__)
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy import text
    eng = create_async_engine(f"postgresql+asyncpg://esuyo:change-me@127.0.0.1:{port}/esuyo")
    try:
        async with eng.connect() as c:
            print("SQLA-async connect OK")
            for label, sql, params in [
                ("aware param", "SELECT :p", {"p": datetime(2024,1,15,12,tzinfo=timezone(timedelta(hours=5,minutes=30)))}),
                ("tstz expr", "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'", {}),
                ("time expr", "SELECT TIME '06:30:15'", {}),
                ("interval expr", "SELECT interval '1 day 12:00:00'", {}),
                ("date expr", "SELECT DATE '2024-01-15'", {}),
                ("timedelta param", "SELECT :p", {"p": timedelta(days=1)}),
                ("array_agg tz", "SELECT array_agg(tz) FROM ac", {}),
                ("json_agg tz", "SELECT json_agg(tz) FROM ac", {}),
            ]:
                try:
                    r = await c.execute(text(sql), params)
                    rows = r.fetchall(); cols = [(col.name, col.type) for col in r.cursor_description] if getattr(r,'cursor_description',None) else None
                    print(f"SQLA-async {label} => {rows} cols={cols}")
                except Exception as e:
                    print(f"SQLA-async {label} ERR {type(e).__name__}: {e}")
    except Exception as e:
        print(f"SQLA-async connect ERR {type(e).__name__}: {e}")
    await eng.dispose()
asyncio.run(main())
