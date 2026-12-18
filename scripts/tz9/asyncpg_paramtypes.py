#!/usr/bin/env python3
"""tz9 F4 root-cause probe: parameter types asyncpg sees via Describe,
against esuyo (port from argv[1]) and the PG oracle (port 23460)."""
import asyncio
import sys

sys.path.insert(0, "/home/miguel/bench/tools/pylib")
import asyncpg  # noqa: E402

QUERIES = [
    "INSERT INTO tpt VALUES (1, $1, NULL, NULL, NULL)",
    "INSERT INTO tpt VALUES (1, $1, $2, $3, $4)",
    "SELECT $1::timestamptz",
    "SELECT * FROM tpt WHERE ts = $1",
    "SELECT $1",
]


async def probe(label, **kw):
    conn = await asyncpg.connect(**kw)
    await conn.execute("DROP TABLE IF EXISTS tpt")
    await conn.execute(
        "CREATE TABLE tpt(id int primary key, ts timestamp, "
        "tz timestamptz, d date, tm time)"
    )
    for q in QUERIES:
        try:
            st = await conn.prepare(q)
            print(label, q, "->", [repr(p) for p in st.get_parameters()])
        except Exception as e:  # noqa: BLE001
            print(label, q, "ERR", type(e).__name__, str(e)[:120])
    await conn.close()


async def main():
    es_port = int(sys.argv[1]) if len(sys.argv) > 1 else 23462
    await probe(
        "ES",
        host="127.0.0.1",
        port=es_port,
        user="esuyo",
        password="change-me",
        database="esuyo",
    )
    await probe(
        "PG",
        host="127.0.0.1",
        port=23460,
        user="miguel",
        database="postgres",
    )


if __name__ == "__main__":
    asyncio.run(main())
