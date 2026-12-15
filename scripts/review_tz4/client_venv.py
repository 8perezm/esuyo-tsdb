#!/usr/bin/env python3
import sys, asyncio
from datetime import datetime, timezone, timedelta, date, time
port = int(sys.argv[1]) if len(sys.argv)>1 else 19615
async def main():
    print("=== asyncpg ===")
    import asyncpg
    print("asyncpg", asyncpg.__version__)
    conn = await asyncpg.connect(host="127.0.0.1", port=port, user="esuyo", password="change-me", database="esuyo")
    await conn.execute("DROP TABLE IF EXISTS ac2")
    await conn.execute("CREATE TABLE ac2 (tz TIMESTAMPTZ, tm TIME, d DATE, sym SYMBOL)")
    await conn.execute("INSERT INTO ac2 VALUES (TIMESTAMPTZ '2024-01-15 17:00:00+00','06:30:15','2024-01-15','A')")
    tests = [
        ("await fetchval aware cast", "SELECT $1::timestamptz", [datetime(2024,1,15,12,tzinfo=timezone(timedelta(hours=5,minutes=30)))]),
        ("fetchval bare aware", "SELECT $1", [datetime(2024,1,15,12,tzinfo=timezone(timedelta(hours=5,minutes=30)))]),
        ("fetchval naive", "SELECT $1", [datetime(2024,1,15,12)]),
        ("fetchval date param", "SELECT $1", [date(2024,1,15)]),
        ("fetchval time param", "SELECT $1", [time(6,30,15)]),
        ("fetchval timedelta param", "SELECT $1", [timedelta(days=1,hours=2)]),
        ("fetchval interval expr", "SELECT interval '1 day 12:00:00'", []),
        ("fetchval tstz expr", "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'", []),
        ("fetchval time expr", "SELECT TIME '06:30:15'", []),
        ("fetchval timetz expr", "SELECT TIMETZ '06:30:15+05:30'", []),
        ("fetchval date expr", "SELECT DATE '2024-01-15'", []),
        ("fetchval list aware", "SELECT $1", [[datetime(2024,1,15,17,tzinfo=timezone.utc)]]),
        ("fetchval list time", "SELECT $1", [[time(6,30)]]),
        ("fetchval list date", "SELECT $1", [[date(2024,1,15)]]),
        ("fetchval list timedelta", "SELECT $1", [[timedelta(days=1)]]),
        ("fetchval array_agg tstz", "SELECT array_agg(tz) FROM ac2", []),
        ("fetchval array_agg tm", "SELECT array_agg(tm) FROM ac2", []),
        ("fetchval array_agg d", "SELECT array_agg(d) FROM ac2", []),
        ("fetchval json_agg tstz", "SELECT json_agg(tz) FROM ac2", []),
        ("fetchval gs tstz", "SELECT ts FROM generate_series(TIMESTAMPTZ '2024-03-10 05:00:00+00', TIMESTAMPTZ '2024-03-10 08:00:00+00', interval '1 hour') AS s(ts)", []),
    ]
    for label, sql, args in tests:
        try:
            v = await conn.fetchval(sql, *args)
            print(f"ASYNCPG {label} => {v!r} type={type(v)}")
        except Exception as e:
            print(f"ASYNCPG {label} ERR {type(e).__name__}: {e}")
    for label, sql, args in [
        ("cast ts param", "SELECT $1::timestamp", [datetime(2024,1,15,12)]),
        ("cast time param", "SELECT $1::time", [time(6,30,15)]),
        ("cast date param", "SELECT $1::date", [date(2024,1,15)]),
        ("cast interval param", "SELECT $1::interval", [timedelta(days=1,hours=2)]),
        ("where tz param", "SELECT sym FROM ac2 WHERE tz = $1", [datetime(2024,1,15,17,tzinfo=timezone.utc)]),
        ("where tm param", "SELECT sym FROM ac2 WHERE tm = $1", [time(6,30,15)]),
        ("where d param", "SELECT sym FROM ac2 WHERE d = $1", [date(2024,1,15)]),
    ]:
        try:
            if sql.startswith("SELECT sym"):
                v = await conn.fetch(sql, *args)
            else:
                v = await conn.fetchval(sql, *args)
            print(f"ASYNCPG2 {label} => {v!r}")
        except Exception as e:
            print(f"ASYNCPG2 {label} ERR {type(e).__name__}: {e}")
    for q in ["SELECT $1, $2, $3, $4", "SELECT $1::timestamptz, $2::time, $3::date, $4::interval", "SELECT tz, tm, d, interval '1 day' FROM ac2", "SELECT array_agg(tz), array_agg(tm), array_agg(d) FROM ac2", "SELECT TIMETZ '06:30:15+05:30'"]:
        try:
            stmt = await conn.prepare(q)
            print(f"ASYNCPG prepare {q!r} params={stmt.get_parameters()} attrs={[(a.name, getattr(a,'type',None)) for a in stmt.get_attributes()]}")
        except Exception as e:
            print(f"ASYNCPG prepare {q!r} ERR {type(e).__name__}: {e}")
    # server_settings timezone via startup? asyncpg server_settings param
    await conn.close()
    try:
        conn2 = await asyncpg.connect(host="127.0.0.1", port=port, user="esuyo", password="change-me", database="esuyo", server_settings={"timezone":"America/New_York"})
        v = await conn2.fetchval("SHOW TIME ZONE")
        print(f"ASYNCPG startup server_settings timezone=NY SHOW => {v!r}")
        v = await conn2.fetchval("SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text")
        print(f"ASYNCPG startup render => {v!r}")
        await conn2.close()
    except Exception as e:
        print(f"ASYNCPG startup timezone ERR {type(e).__name__}: {e}")
asyncio.run(main())
