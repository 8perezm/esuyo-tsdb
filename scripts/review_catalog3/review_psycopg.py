"""psycopg 3 real-client catalog/protocol review.

PYTHONPATH=$HOME/bench/pyclient:$SCRIPTDIR python3 review_psycopg.py PORT [LABEL]
"""
import sys
import datetime
import decimal
import json
import uuid
from common import setup_tables, oneline, TYPE_COLS

import psycopg

port = int(sys.argv[1])
label = sys.argv[2] if len(sys.argv) > 2 else str(port)
dsn = f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5"
print(f"### PSYCOPG {label} port={port}")
try:
    conn = psycopg.connect(dsn, autocommit=True)
except Exception as e:
    print("CONNECT-ERR", oneline(e))
    sys.exit(0)
cur = conn.cursor()
print("CONNECT server_version=", conn.info.server_version,
      "encoding=", conn.info.encoding,
      "tx_status=", conn.info.transaction_status,
      "parameter_status=", sorted(conn.info.parameter_statuses) if hasattr(conn.info, "parameter_statuses") else "n/a")

try:
    print("VERSION", cur.execute("SELECT version()").fetchone())
except Exception as e:
    print("VERSION-ERR", oneline(e))

try:
    setup_tables(lambda sql: cur.execute(sql))
except Exception as e:
    print("SETUP-ERR", oneline(e))

# Extended protocol with every basic parameter type.
params = [
    ("int", 42, "int4"),
    ("bigint", 2**40, "int8"),
    ("smallint", 7, "int2"),
    ("float", 1.5, "float8"),
    ("str", "héllo", "text"),
    ("bool", True, "bool"),
    ("bytes", b"\x00\x01abc", "bytea"),
    ("decimal", decimal.Decimal("123.450"), "numeric"),
    ("date", datetime.date(2026, 12, 15), "date"),
    ("time", datetime.time(10, 11, 12), "time"),
    ("ts", datetime.datetime(2026, 12, 15, 10, 11, 12), "timestamp"),
    ("tstz", datetime.datetime(2026, 12, 15, 10, 11, 12, tzinfo=datetime.timezone.utc), "timestamptz"),
    ("interval", datetime.timedelta(days=2, seconds=3700), "interval"),
    ("uuid", uuid.UUID("12345678-1234-5678-1234-567812345678"), "uuid"),
    ("textarr", ["a", "b,c", None], "text[]"),
    ("intarr", [1, 2, None], "int8[]"),
    ("jsonb", {"k": [1, 2], "u": "é"}, "jsonb"),
    ("none", None, "text"),
]
print("--- EXTENDED PARAMS ---")
for name, val, cast in params:
    try:
        r = cur.execute(f"SELECT %s::{cast}", (val,)).fetchone()
        print(f"PARAM {name} in={val!r} -> {r!r} py={type(r[0]).__name__ if r else 'NOROW'}")
    except Exception as e:
        print(f"PARAM-ERR {name} => {oneline(e)}")

# executemany
print("--- EXECUTEMANY ---")
try:
    cur.execute("DELETE FROM rv_copy")
    cur.executemany("INSERT INTO rv_copy (a, b) VALUES (%s, %s)",
                    [(1, "one"), (2, "two"), (3, None)])
    print("EXECUTEMANY rows=", cur.execute("SELECT a, b FROM rv_copy ORDER BY a").fetchall())
except Exception as e:
    print("EXECUTEMANY-ERR", oneline(e))

# named server-side cursor (DECLARE)
print("--- NAMED CURSOR ---")
try:
    with conn.transaction():
        ncur = conn.cursor(name="rv_named")
        ncur.execute("SELECT a, b FROM rv_copy ORDER BY a")
        print("NAMED-CURSOR ok rows=", ncur.fetchall())
        ncur.close()
except Exception as e:
    print("NAMED-CURSOR-ERR", oneline(e))

# binary cursor
print("--- BINARY CURSOR ---")
try:
    bcur = conn.cursor(binary=True)
    bcur.execute("SELECT a, b FROM rv_copy ORDER BY a")
    print("BINARY ok rows=", bcur.fetchall(), "desc=",
          [(d.name, d.type_code) for d in bcur.description])
    bcur.close()
except Exception as e:
    print("BINARY-ERR", oneline(e))

# COPY
print("--- COPY ---")
try:
    cur.execute("DELETE FROM rv_copy")
    with cur.copy("COPY rv_copy (a, b) FROM STDIN") as cp:
        cp.write_row((10, "ten"))
        cp.write_row((11, None))
    print("COPY rows=", cur.execute("SELECT a, b FROM rv_copy ORDER BY a").fetchall())
except Exception as e:
    print("COPY-ERR", oneline(e))

# pipeline mode
print("--- PIPELINE ---")
try:
    with conn.pipeline():
        p1 = cur.execute("INSERT INTO rv_copy (a, b) VALUES (%s, %s)", (20, "twenty"))
        p2 = cur.execute("SELECT count(*) FROM rv_copy")
        print("PIPELINE count=", p2.fetchone())
except Exception as e:
    print("PIPELINE-ERR", oneline(e))

# conn.info and register type surface
print("--- CONN.INFO ---")
for attr in ("dbname", "user", "host", "port", "status", "transaction_status",
             "pipeline_status", "server_version", "timezone", "encoding",
             "display_size", "parameter_status"):
    try:
        v = getattr(conn.info, attr)
        if callable(v):
            v = v()
        print("INFO", attr, "=", v)
    except Exception as e:
        print("INFO-ERR", attr, "=>", oneline(e))
try:
    from psycopg.adapt import PyFormat
    from psycopg.types.string import StrDumper
    class UpperStrDumper(StrDumper):
        def dump(self, obj):
            return str(obj).upper().encode()
    conn.adapters.register_dumper(str, UpperStrDumper) if False else None
    # register a type via adapters on a query using the registered custom class
    print("REGISTER-TYPES imported ok; adapter info count=", len(conn.adapters._dumpers) if hasattr(conn.adapters, "_dumpers") else "n/a")
except Exception as e:
    print("REGISTER-ERR", oneline(e))

# cursor.description for every column type
print("--- DESCRIPTION rv_types ---")
try:
    cur.execute("DELETE FROM rv_types")
    cur.execute("""INSERT INTO rv_types (id, c_small, c_int, c_big, c_bool, c_real, c_dbl, c_num, c_num2, c_text, c_varchar, c_char, c_date, c_time, c_ts, c_tstz, c_uuid, c_json, c_jsonb, c_arr, c_iarr)
        VALUES (1, 2, 3, 4, true, 1.5, 2.5, 123.450, 12.345, 't', 'vc', 'abc', '2026-12-15', '10:11:12', '2026-12-15 10:11:12', '2026-12-15 10:11:12+00', '12345678-1234-5678-1234-567812345678', '{"a":1}', '{"b":2}', '{x,"y,z"}', '{1,2}')""")
    cur.execute("SELECT " + ", ".join(TYPE_COLS) + " FROM rv_types")
    for d in cur.description:
        print(f"DESC {d.name} type_code={d.type_code} display={d.display_size} "
              f"internal={d.internal_size} precision={d.precision} scale={d.scale} null_ok={d.null_ok}")
except Exception as e:
    print("DESC-ERR", oneline(e))

# catalog relation description type codes
print("--- DESCRIPTION CATALOG ---")
for sql in [
    "SELECT oid, relname, relnamespace, relkind, relhasindex, reltuples FROM pg_class LIMIT 1",
    "SELECT conname, conkey, contype FROM pg_constraint LIMIT 1",
    "SELECT attname, atttypid, atttypmod, attnotnull, attndims FROM pg_attribute LIMIT 1",
    "SELECT typname, oid, typarray, typelem, typtype, typcategory FROM pg_type LIMIT 1",
    "SELECT indexrelid, indrelid, indkey, indisunique, indkey FROM pg_index LIMIT 1",
    "SELECT nspname, oid FROM pg_namespace LIMIT 1",
    "SELECT rolname, oid FROM pg_roles LIMIT 1",
    "SELECT datname, oid FROM pg_database LIMIT 1",
]:
    try:
        cur.execute(sql)
        print("CATDESC", sql.split("FROM")[1].split("LIMIT")[0].strip(),
              [(d.name, d.type_code) for d in cur.description], "row=", cur.fetchone())
    except Exception as e:
        print("CATDESC-ERR", sql[:40], "=>", oneline(e))

# psycopg's dynamic type-info query (to_regtype) against text and an unknown type
print("--- PSYCOPG TYPEINFO QUERY ---")
try:
    cur.execute(
        "SELECT typname AS name, oid, typarray AS array_oid, "
        "oid::regtype::text AS regtype, typdelim AS delimiter "
        "FROM pg_type t WHERE t.oid = to_regtype(%(name)s) ORDER BY t.oid",
        {"name": "text"})
    print("TYPEINFO text=", cur.fetchall())
except Exception as e:
    print("TYPEINFO-ERR", oneline(e))

try:
    cur.execute("SELECT oid, typname FROM pg_type WHERE typname IN ('int8','symbol','long') ORDER BY oid")
    print("PG_TYPE ES UYO TYPES=", cur.fetchall())
except Exception as e:
    print("TYPES-ERR", oneline(e))

# Binary-format result for jsonb / arrays / timestamp / numeric
print("--- BINARY RESULT TYPES ---")
try:
    b2 = conn.cursor(binary=True)
    for q in ["SELECT '{\"b\": 2}'::jsonb", "SELECT '{1,2}'::int8[]", "SELECT '2026-12-15 10:11:12+00'::timestamptz"]:
        try:
            r = b2.execute(q).fetchone()
            print("BINRT", q, "=>", r)
        except Exception as e:
            print("BINRT-ERR", q, "=>", oneline(e))
    b2.close()
except Exception as e:
    print("BINRT-OPEN-ERR", oneline(e))

conn.close()
print("PSYCOPG DONE")
