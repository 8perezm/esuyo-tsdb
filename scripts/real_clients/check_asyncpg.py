"""Real asyncpg 0.32 connect + prepare + fetch + type lookup check.

    PYTHONPATH=$HOME/bench/tools/pylib python3 scripts/real_clients/check_asyncpg.py PORT
"""
import asyncio
import datetime
import sys
import asyncpg

port = int(sys.argv[1])


async def main():
    conn = await asyncpg.connect(host="127.0.0.1", port=port, user="esuyo", database="esuyo")
    print("CONNECTED", await conn.fetchval("SELECT 1"))
    for typ in ("oid", "name", "char", "int2vector", "int2[]", "oidvector", "oid[]", "inet", "text"):
        row = await conn.fetchrow("SELECT oid, typname, typelem, typinput FROM pg_type WHERE typname=$1", typ)
        print("TYPE", typ, dict(row) if row else None)
        if row is None:
            print("ERR  asyncpg introspection missing pg_type row for", typ)
    stmt = await conn.prepare("SELECT oid, relname, relhasindex FROM pg_catalog.pg_class LIMIT 1")
    print("PREPARE attrs", [(a[0], a[1]) for a in stmt.get_attributes()])
    print("FETCH", await stmt.fetch())

    # review-tz2 N8/N9: temporal rows exist and asyncpg gets a typed
    # ParameterDescription (not OID 705) and can bind temporal arguments.
    for typ, oid in [
        ("date", 1082),
        ("time", 1083),
        ("timestamp", 1114),
        ("timestamptz", 1184),
        ("interval", 1186),
        ("_timestamptz", 1185),
        ("_interval", 1187),
    ]:
        row = await conn.fetchrow("SELECT typlen, typcategory, typelem, typarray FROM pg_type WHERE typname=$1", typ)
        if row is None:
            print("ERR  missing pg_type row for", typ)
        else:
            print("N8 TYPE", typ, oid, dict(row))
    for sql, want in [
        ("SELECT $1::timestamptz", 1184),
        ("SELECT $1::date", 1082),
        ("SELECT $1::time", 1083),
        ("SELECT $1::interval", 1186),
    ]:
        ps = await conn.prepare(sql)
        got = [(p.oid) for p in ps.get_parameters()]
        print("N9 PARAMDESC", sql, got)
        if got != [want]:
            print("ERR  N9 paramdesc for", sql, "expected", want, "got", got)
    await conn.execute("DROP TABLE IF EXISTS ap_tz")
    await conn.execute("CREATE TABLE ap_tz (ts TIMESTAMPTZ, d DATE, tm TIME)")
    for label, sql, arg in [
        ("cast-tstz", "SELECT $1::timestamptz", datetime.datetime(2024, 1, 15, 12, 0, tzinfo=datetime.timezone.utc)),
        ("where-tstz", "SELECT count(*) FROM ap_tz WHERE ts >= $1", datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)),
        ("date", "SELECT $1::date", datetime.date(2024, 1, 15)),
        ("time", "SELECT $1::time", datetime.time(6, 30)),
        ("interval", "SELECT $1::interval", datetime.timedelta(days=1)),
    ]:
        try:
            print("N9 BIND", label, await conn.fetchval(sql, arg))
        except Exception as e:
            print("ERR  N9 bind", label, type(e).__name__, str(e)[:160])
    await conn.close()
    print("ASYNCPG DONE")


asyncio.run(main())
