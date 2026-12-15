"""Real asyncpg 0.32 connect + prepare + fetch + type lookup check.

    PYTHONPATH=$HOME/bench/tools/pylib python3 scripts/real_clients/check_asyncpg.py PORT
"""
import asyncio
import sys
import asyncpg

port = int(sys.argv[1])


async def main():
    conn = await asyncpg.connect(host="127.0.0.1", port=port, user="esuyo", database="esuyo")
    print("CONNECTED", await conn.fetchval("SELECT 1"))
    for typ in ("oid", "name", "char", "int2vector", "int2[]", "oidvector", "oid[]", "inet", "text"):
        row = await conn.fetchrow("SELECT oid, typname FROM pg_type WHERE typname=$1", typ)
        print("TYPE", typ, dict(row) if row else None)
    stmt = await conn.prepare("SELECT oid, relname, relhasindex FROM pg_catalog.pg_class LIMIT 1")
    print("PREPARE attrs", [(a[0], a[1]) for a in stmt.get_attributes()])
    print("FETCH", await stmt.fetch())
    await conn.close()
    print("ASYNCPG DONE")


asyncio.run(main())
