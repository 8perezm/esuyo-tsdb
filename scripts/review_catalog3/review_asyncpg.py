"""asyncpg real-client review.

PYTHONPATH=$HOME/bench/tools/pylib:$SCRIPTDIR python3 review_asyncpg.py PORT [LABEL]
"""
import asyncio
import datetime
import decimal
import json
import sys
import uuid
from common import setup_tables, oneline, TYPE_COLS

import asyncpg

port = int(sys.argv[1])
label = sys.argv[2] if len(sys.argv) > 2 else str(port)


async def main():
    print(f"### ASYNCPG {label} port={port}")
    # Connect alone exercises asyncpg's startup type-introspection query.
    try:
        conn = await asyncpg.connect(
            host="127.0.0.1", port=port, user="esuyo", database="esuyo",
            timeout=10, command_timeout=10)
        print("CONNECT ok server_version=", conn.get_server_version())
    except Exception as e:
        print("CONNECT-ERR", oneline(e))
        return

    # Type introspection details asyncpg caches at connect.
    for attr in ("_server_version", "_intro_query", "_type_by_oid", "_types"):
        try:
            v = getattr(conn, attr, "MISSING")
            if isinstance(v, dict):
                print(f"ATTR {attr} len={len(v)}")
            else:
                print(f"ATTR {attr} =", str(v)[:120])
        except Exception as e:
            print(f"ATTR-ERR {attr} => {oneline(e)}")

    async def exec_sql(sql):
        await conn.execute(sql)

    try:
        for sql in [
            'DROP TABLE IF EXISTS rv_child', 'DROP TABLE IF EXISTS rv_parent',
            'DROP TABLE IF EXISTS rv_pk2', 'DROP TABLE IF EXISTS rv_pk3',
            'DROP TABLE IF EXISTS rv_nopk', 'DROP TABLE IF EXISTS rv_types',
            'DROP TABLE IF EXISTS rv_copy', 'DROP TABLE IF EXISTS rv_orm',
            'DROP TABLE IF EXISTS "RvMixed"', 'DROP TABLE IF EXISTS rv_sa',
            'DROP TABLE IF EXISTS rv_sa2',
        ]:
            try:
                await conn.execute(sql)
            except Exception as e:
                print("SETUP-ERR", sql, "=>", oneline(e))
        from common import SETUP_DDL
        for sql in SETUP_DDL:
            try:
                await conn.execute(sql)
            except Exception as e:
                if sql.startswith("DROP"):
                    continue
                print("SETUP-ERR", sql[:50].replace("\n", " "), "=>", oneline(e))
    except Exception as e:
        print("SETUP-FATAL", oneline(e))

    print("--- PREPARE/FETCH ---")
    try:
        st = await conn.prepare("SELECT $1::int4 + $2::int4 AS s, $3::text AS t")
        print("PREPARE ok params=", [(p.name, p.type.name if hasattr(p.type, "name") else str(p.type)) for p in st.get_parameters()])
        print("FETCH", await st.fetch(2, 3, "hi"))
    except Exception as e:
        print("PREPARE-ERR", oneline(e))

    try:
        print("PREPARE-MULTI", await conn.fetch("SELECT a, b FROM rv_copy ORDER BY a"))
        await conn.execute("DELETE FROM rv_copy")
        await conn.executemany("INSERT INTO rv_copy (a, b) VALUES ($1, $2)",
                               [(1, "one"), (2, "two"), (3, None)])
        print("EXECUTEMANY rows=", await conn.fetch("SELECT a, b FROM rv_copy ORDER BY a"))
    except Exception as e:
        print("EXECUTEMANY-ERR", oneline(e))

    print("--- COPY ---")
    try:
        await conn.execute("DELETE FROM rv_copy")
        await conn.copy_records_to_table("rv_copy", records=[(10, "ten"), (11, None)],
                                         columns=["a", "b"])
        print("COPY rows=", await conn.fetch("SELECT a, b FROM rv_copy ORDER BY a"))
    except Exception as e:
        print("COPY-ERR", oneline(e))

    print("--- CODECS/ROUNDTRIP ---")
    rows = [
        ("int4", "SELECT $1::int4", 42),
        ("int8", "SELECT $1::int8", 2**40),
        ("float8", "SELECT $1::float8", 1.5),
        ("numeric", "SELECT $1::numeric", decimal.Decimal("123.450")),
        ("bool", "SELECT $1::bool", True),
        ("text", "SELECT $1::text", "héllo"),
        ("bytea", "SELECT $1::bytea", b"\x00\x01abc"),
        ("date", "SELECT $1::date", datetime.date(2026, 12, 15)),
        ("time", "SELECT $1::time", datetime.time(10, 11, 12)),
        ("ts", "SELECT $1::timestamp", datetime.datetime(2026, 12, 15, 10, 11, 12)),
        ("tstz", "SELECT $1::timestamptz", datetime.datetime(2026, 12, 15, 10, 11, 12, tzinfo=datetime.timezone.utc)),
        ("interval", "SELECT $1::interval", datetime.timedelta(days=2, seconds=3700)),
        ("uuid", "SELECT $1::uuid", uuid.UUID("12345678-1234-5678-1234-567812345678")),
        ("jsonb", "SELECT $1::jsonb", '{"k": [1, 2]}'),
        ("text[]", "SELECT $1::text[]", ["a", "b,c", None]),
        ("int8[]", "SELECT $1::int8[]", [1, 2, None]),
    ]
    for name, sql, val in rows:
        try:
            r = await conn.fetchval(sql, val)
            print(f"RT {name} {val!r} -> {r!r} py={type(r).__name__}")
        except Exception as e:
            print(f"RT-ERR {name} => {oneline(e)}")

    print("--- COMPOSITE ---")
    try:
        await conn.execute("DROP TYPE IF EXISTS rv_comp")
        await conn.execute("CREATE TYPE rv_comp AS (a int, b text)")
        r = await conn.fetchval("SELECT ROW(1, 'x')::rv_comp")
        print("COMPOSITE row=", r, "type=", type(r).__name__)
    except Exception as e:
        print("COMPOSITE-ERR", oneline(e))

    print("--- SET_TYPE_CODEC ---")
    try:
        await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads,
                                  schema="pg_catalog", format="text")
        r = await conn.fetchval("SELECT $1::jsonb", {"k": [1, 2]})
        print("CODEC jsonb=", r, type(r).__name__)
    except Exception as e:
        print("CODEC-ERR", oneline(e))

    print("--- INTROSPECT TYPES (manual asyncpg query) ---")
    try:
        q = """
        SELECT t.oid, t.typname, t.typtype, t.typcategory, t.typelem,
               t.typarray, t.typbasetype, t.typtypmod, t.typnotnull,
               t.typdelim, t.typrelid, t.typinput::text, t.typoutput::text,
               t.typreceive::text, t.typsend::text, t.typmodin::text,
               t.typmodout::text, t.typanalyze::text, t.typalign, t.typstorage,
               t.typndims, t.typcollation, t.typdefault
        FROM pg_type t WHERE t.oid = ANY($1::oid[]) ORDER BY t.oid
        """
        print("TYPES sample=", await conn.fetch(q, [23, 25, 1043, 3802, 2950]))
    except Exception as e:
        print("TYPES-ERR", oneline(e))

    print("--- TYPE BY OID/CATALOG QUERIES ---")
    for sql in [
        "SELECT typname, oid, typarray, typelem, typtype FROM pg_type WHERE typname IN ('int4','text','varchar','jsonb','uuid','numeric') ORDER BY oid",
        "SELECT oid, relname, relnamespace, relkind FROM pg_class WHERE relname = 'rv_pk2'",
        "SELECT a.attname, a.atttypid, a.atttypmod, a.attnotnull FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = 'rv_pk2' ORDER BY a.attnum",
        "SELECT c.conname, c.contype, c.conkey, c.confrelid FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid WHERE r.relname = 'rv_pk2'",
    ]:
        try:
            print("Q", sql[:35], "=>", await conn.fetch(sql))
        except Exception as e:
            print("Q-ERR", sql[:35], "=>", oneline(e))

    await conn.close()
    print("ASYNCPG DONE")


asyncio.run(main())
